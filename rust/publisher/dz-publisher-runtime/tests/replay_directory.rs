//! The directory replay emits what it emitted before a replay could read a
//! recording of several connections.
//!
//! `[adapter.replay] path` gains a second meaning, a regular file read as an
//! upstream object, and the design keeps the first one exactly: the same
//! substitution, the same name order, the same `ts_ns: None`, the same exit.
//! This test pins that. It drives a [`ReplayInput`] over a fixture directory
//! through the real [`Driver`], logs every adapter call, and compares the log
//! with one committed before any of the new replay was written. A change that
//! alters what a directory replay hands an adapter fails here, byte for byte.
//!
//! The payloads' names are chosen so that string order and numeric order
//! differ, because name order is the assumption the directory replay states,
//! and a reader that "fixed" it to numeric order would change every replay a
//! venue has already proven.

use std::fmt::Write as _;
use std::path::Path;
use std::sync::Mutex;

use dz_adapter_core::{
    Adapter, AdapterError, ConnectionId, DisconnectReason, Event, EventSink, ListingSink,
    ParseError, Payload, UpstreamSink,
};
use dz_ingress_core::{ConnectFailureReason, Driver, IngressConfig, IngressObserver};
use dz_publisher_runtime::{ReplayInput, SystemClock};

/// The committed log. Produced before the replay of several connections
/// changed anything, and never regenerated to make this test pass.
const GOLDEN: &str = include_str!("fixtures/replay-directory.events");

/// The fixture's payloads, in the order they are written to disk. Numeric
/// order, so the order the replay reads them in is visibly the string order
/// and not the order they were created in.
const PAYLOADS: [(&str, &str); 5] = [
    ("1.json", r#"{"n":1}"#),
    ("2.json", r#"{"n":2}"#),
    ("3.json", r#"{"n":3}"#),
    ("10.json", r#"{"n":10}"#),
    ("20.json", r#"{"n":20}"#),
];

/// An adapter that logs every call the driver makes, in order.
///
/// `recv_ts_ns` is left out: a directory replay stamps nothing, so the driver
/// stamps each payload with the host's wall clock, which differs on every run.
struct LogsEveryCall {
    log: Mutex<String>,
}

impl LogsEveryCall {
    fn line(&self, line: &str) {
        let mut log = self.log.lock().expect("the log");
        log.push_str(line);
        log.push('\n');
    }
}

impl Adapter for LogsEveryCall {
    fn message_types(&self) -> &[&'static str] {
        &["quote"]
    }

    fn poll_listings(&mut self, _out: &mut dyn ListingSink) {
        self.line("poll_listings");
    }

    fn on_connected(
        &mut self,
        conn: ConnectionId,
        out: &mut dyn UpstreamSink,
    ) -> Result<(), AdapterError> {
        self.line(&format!("on_connected {conn}"));
        // Written so `ReplayInput::sent` has something to keep.
        out.send_text(r#"{"subscribe":"all"}"#);
        Ok(())
    }

    fn poll_upstream(
        &mut self,
        conn: ConnectionId,
        _out: &mut dyn UpstreamSink,
    ) -> Result<(), AdapterError> {
        self.line(&format!("poll_upstream {conn}"));
        Ok(())
    }

    fn on_disconnected(&mut self, conn: ConnectionId, reason: DisconnectReason) {
        self.line(&format!("on_disconnected {conn} {}", reason.as_str()));
    }

    fn on_payload(
        &mut self,
        payload: &Payload<'_>,
        _out: &mut dyn EventSink,
    ) -> Result<(), ParseError> {
        self.line(&format!(
            "on_payload {} {}",
            payload.connection,
            String::from_utf8_lossy(payload.bytes)
        ));
        Ok(())
    }
}

/// A sink for events the adapter above never emits.
struct NoEvents;

impl EventSink for NoEvents {
    fn upstream_message(&mut self, _message_type: &'static str) {}

    fn event(&mut self, _event: Event<'_>) {}
}

/// An observer with nothing to record: the log is the adapter's calls.
struct NoMetrics;

impl IngressObserver for NoMetrics {
    fn message(&self, _message_type: &'static str, _connection: &'static str) {}
    fn bytes(&self, _count: u64) {}
    fn duplicate(&self) {}
    fn parse_error(&self, _error: ParseError) {}
    fn connection_state(&self, _connection: &'static str, _connected: bool) {}
    fn reconnect(&self, _reason: DisconnectReason) {}
    fn connect_failure(&self, _reason: ConnectFailureReason) {}
    fn rate_limited(&self) {}
    fn adapter_error(&self, _error: AdapterError) {}
}

fn write_fixture(dir: &Path) {
    for (name, bytes) in PAYLOADS {
        std::fs::write(dir.join(name), bytes).expect("the payload is written");
    }
}

/// The log of one directory replay, from the first connect to the error the
/// driver returns.
async fn replay_log() -> String {
    let dir = tempfile::tempdir().expect("a temporary directory");
    write_fixture(dir.path());

    let mut input = ReplayInput::open(ConnectionId::new("primary"), dir.path())
        .expect("the directory holds payloads");
    let mut adapter = LogsEveryCall {
        log: Mutex::new(String::new()),
    };
    let clock = SystemClock::new();
    let policy = IngressConfig::default()
        .policy()
        .expect("the default policy");

    let error = Driver::new(&mut input, &mut adapter, &clock, &NoMetrics, policy)
        .run(&mut NoEvents)
        .await;

    let mut log = adapter.log.into_inner().expect("the log");
    for sent in input.sent() {
        writeln!(log, "sent {sent}").expect("a string takes a line");
    }
    writeln!(log, "driver returned: {error}").expect("a string takes a line");
    log
}

#[tokio::test(start_paused = true)]
async fn a_directory_replay_emits_what_it_emitted_before() {
    let log = replay_log().await;
    assert_eq!(
        log, GOLDEN,
        "the directory replay no longer emits what it emitted before; the log was:\n{log}"
    );
}
