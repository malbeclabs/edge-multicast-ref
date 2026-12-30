//! The metrics endpoint's threads are named `dz-metrics`.
//!
//! On Linux an unnamed thread takes its creator's name. The publisher calls
//! `serve` from its loop, so an unnamed accept thread carries the loop's
//! name, and a CPU reading taken per thread name counts the endpoint as the
//! loop. Each test starts the server from a thread with a known name, so an
//! unnamed thread shows up as that name instead of `dz-metrics`.
//!
//! Names are read from `/proc/self/task/<tid>/comm`: that is the name such
//! a reading sees, and `std::thread::current().name()` is not.
#![cfg(target_os = "linux")]

use std::collections::HashSet;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::sync::{Arc, Mutex, PoisonError};

use dz_publisher_metrics::{serve, MetricsServer, PublisherMetrics, PublisherMetricsConfig};
use prometheus::core::{Collector, Desc};
use prometheus::proto::MetricFamily;

/// The name of the thread that calls `serve`, standing in for the loop.
const CREATOR: &str = "the-loop";

/// Held by each test for its whole run. The tests below tell threads apart
/// by when they were created, so no other test in this binary may start a
/// server while one is looking.
static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

fn metrics() -> Arc<PublisherMetrics> {
    Arc::new(PublisherMetrics::new(&PublisherMetricsConfig {
        venue: "test-venue",
        source_ids: &[1],
        port_roles: &[],
        connections: &[],
        channels: &[],
        ingress_message_types: &[],
    }))
}

/// Calls `serve` on a thread named [`CREATOR`] and hands the server back.
fn serve_from_creator(metrics: Arc<PublisherMetrics>) -> MetricsServer {
    std::thread::Builder::new()
        .name(CREATOR.into())
        .spawn(move || serve(metrics, "127.0.0.1:0".parse().unwrap()))
        .expect("spawn the creator thread")
        .join()
        .expect("the creator thread must not panic")
        .expect("metrics server must bind")
}

fn task_ids() -> HashSet<u32> {
    std::fs::read_dir("/proc/self/task")
        .expect("list this process's threads")
        .filter_map(|entry| entry.ok()?.file_name().to_str()?.parse().ok())
        .collect()
}

/// The thread's name, or `None` if it has already exited.
fn thread_name(tid: u32) -> Option<String> {
    let comm = std::fs::read_to_string(format!("/proc/self/task/{tid}/comm")).ok()?;
    Some(comm.trim_end_matches('\n').to_string())
}

/// The calling thread's ID, from the `/proc/thread-self` link, which reads
/// `<pid>/task/<tid>`.
fn current_tid() -> u32 {
    let link = std::fs::read_link("/proc/thread-self").expect("read /proc/thread-self");
    link.file_name()
        .and_then(|name| name.to_str())
        .and_then(|name| name.parse().ok())
        .expect("/proc/thread-self ends in a thread ID")
}

fn send_get(addr: SocketAddr) -> TcpStream {
    let mut stream = TcpStream::connect(addr).expect("connect to metrics server");
    stream
        .write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .expect("write request");
    stream
}

fn read_response(mut stream: TcpStream) -> String {
    let mut response = String::new();
    stream.read_to_string(&mut response).expect("read response");
    response
}

#[test]
fn the_accept_thread_is_named_dz_metrics() {
    let _guard = ONE_AT_A_TIME.lock().unwrap_or_else(PoisonError::into_inner);

    let before = task_ids();
    let server = serve_from_creator(metrics());
    // The accept thread exists once `serve` returns. `tiny_http`'s own
    // threads started inside `serve` are here too, under the creator's name.
    let started_by_serve: Vec<u32> = task_ids().difference(&before).copied().collect();

    // A thread names itself once it starts running, so it may still carry
    // its creator's name here. A scrape answered means the accept loop has
    // run, and so has the naming before it. The request's own thread starts
    // after the list above was taken, so it is not in it.
    let addr = server.local_addr().expect("server must report its address");
    let response = read_response(send_get(addr));
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");

    let names: Vec<String> = started_by_serve
        .iter()
        .filter_map(|&tid| thread_name(tid))
        .collect();
    assert_eq!(
        names.iter().filter(|name| *name == "dz-metrics").count(),
        1,
        "exactly one thread `serve` started, the accept thread, is named \
         dz-metrics; got {names:?}"
    );
}

/// Blocks in `collect` until released, after reporting the thread it runs
/// on. `render` calls `collect`, so that thread is a request's thread.
struct BlockingCollector {
    desc: Desc,
    entered: Mutex<SyncSender<u32>>,
    release: Mutex<Receiver<()>>,
}

impl Collector for BlockingCollector {
    fn desc(&self) -> Vec<&Desc> {
        vec![&self.desc]
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let entered = self.entered.lock().unwrap_or_else(PoisonError::into_inner);
        let _ = entered.send(current_tid());
        let release = self.release.lock().unwrap_or_else(PoisonError::into_inner);
        let _ = release.recv();
        Vec::new()
    }
}

#[test]
fn a_request_thread_is_named_dz_metrics() {
    let _guard = ONE_AT_A_TIME.lock().unwrap_or_else(PoisonError::into_inner);

    let (entered_tx, entered_rx) = mpsc::sync_channel(1);
    let (release_tx, release_rx) = mpsc::sync_channel(1);
    let metrics = metrics();
    metrics
        .venue_registry()
        .register(Box::new(BlockingCollector {
            desc: Desc::new(
                "venue_blocking_total".to_string(),
                "blocks in collect until the test releases it".to_string(),
                vec![],
                std::collections::HashMap::new(),
            )
            .unwrap(),
            entered: Mutex::new(entered_tx),
            release: Mutex::new(release_rx),
        }))
        .expect("register the blocking collector");

    let server = serve_from_creator(Arc::clone(&metrics));
    let addr = server.local_addr().expect("server must report its address");
    let stream = send_get(addr);

    // The request's thread is in `render` now, and stays there until
    // released, so its name can be read while it is alive.
    let tid = entered_rx.recv().expect("render must reach the collector");
    let name = thread_name(tid);
    release_tx.send(()).expect("release the collector");

    let response = read_response(stream);
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert_eq!(name.as_deref(), Some("dz-metrics"));
}
