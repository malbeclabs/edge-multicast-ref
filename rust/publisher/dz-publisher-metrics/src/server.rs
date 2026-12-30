use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::thread::JoinHandle;

use tiny_http::{Method, Response, StatusCode};

use crate::PublisherMetrics;

/// A background HTTP endpoint serving `GET /metrics`.
///
/// Dropping this value stops the server's accept loop and joins its thread.
///
/// This endpoint must be bound to a non-public interface: it describes a
/// live trading data path, including its instrument set and its timing, and
/// exposing it publicly leaks both.
#[must_use = "the endpoint stops serving as soon as this value is dropped"]
pub struct MetricsServer {
    server: Arc<tiny_http::Server>,
    handle: Option<JoinHandle<()>>,
}

impl MetricsServer {
    /// The address the server actually bound to.
    #[must_use]
    pub fn local_addr(&self) -> Option<SocketAddr> {
        self.server.server_addr().to_ip()
    }
}

impl Drop for MetricsServer {
    fn drop(&mut self) {
        self.server.unblock();
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

/// Starts a background thread answering `GET /metrics` with the Prometheus
/// text exposition of `metrics`, and 404 for anything else.
///
/// # Errors
///
/// Returns an error if the address cannot be bound.
///
/// Bind this to a non-public interface. It describes a live trading data
/// path, including its instrument set and its timing.
pub fn serve(metrics: Arc<PublisherMetrics>, addr: SocketAddr) -> io::Result<MetricsServer> {
    let server = tiny_http::Server::http(addr).map_err(io::Error::other)?;
    let server = Arc::new(server);

    let worker_server = Arc::clone(&server);
    // Both threads are named. On Linux an unnamed thread takes its
    // creator's name, and the caller of `serve` is the loop, so an unnamed
    // accept thread would be counted as the loop by any CPU reading taken
    // per thread name. The request threads would take `dz-metrics` from
    // the accept thread anyway; naming them keeps that from resting on
    // who creates them.
    let handle = spawn_named(move || {
        for request in worker_server.incoming_requests() {
            // `url()` carries the query string, so an exact comparison
            // would 404 a scrape config that appends one - a confusing
            // "target is up but returns 404" with nothing to explain it.
            let path = request.url().split('?').next().unwrap_or_default();

            let is_metrics = *request.method() == Method::Get && path == "/metrics";
            let metrics = Arc::clone(&metrics);

            // Every request leaves this thread, and nothing here may drop
            // one. `respond` writes the whole body synchronously, so a peer
            // whose receive window fills and stays full - a scraper killed
            // mid-scrape, a blackholed route, a paused container - would
            // block the accept loop forever and take every later scrape
            // with it. The publisher would keep running and look healthy
            // while its metrics went permanently dark.
            //
            // `render` runs on the spawned thread for the same reason, not
            // for speed: it calls `gather`, which calls `collect` on every
            // venue-registered collector. That is arbitrary code this crate
            // does not control, and a collector that blocks on a contended
            // lock or an I/O call someone put in `collect` would wedge this
            // loop exactly as a stalled peer would.
            //
            // Dropping a request is not an escape either: `tiny_http`'s
            // `Drop for Request` writes a 500 through the same synchronous
            // path, so disposing of one here would block just as
            // responding does. That is why there is no in-flight cap - a
            // cap would have to dispose of the requests past it, on this
            // thread, which is the thing that cannot be done safely. A
            // stalled peer costs one thread until its socket times out,
            // and this endpoint is bound to a non-public interface serving
            // one scraper every few seconds.
            spawn_named(move || {
                let response = if is_metrics {
                    Response::from_string(metrics.render()).boxed()
                } else {
                    Response::empty(StatusCode(404)).boxed()
                };
                let _ = request.respond(response);
            });
        }
    });

    Ok(MetricsServer {
        server,
        handle: Some(handle),
    })
}

/// The name both of this endpoint's threads carry.
const THREAD_NAME: &str = "dz-metrics";

/// `std::thread::spawn` with the thread named [`THREAD_NAME`]. It panics
/// where `std::thread::spawn` would, so naming changes nothing else.
fn spawn_named<F>(f: F) -> JoinHandle<()>
where
    F: FnOnce() + Send + 'static,
{
    std::thread::Builder::new()
        .name(THREAD_NAME.into())
        .spawn(f)
        .expect("failed to spawn thread")
}
