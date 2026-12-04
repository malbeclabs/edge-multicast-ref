//! The yield: a file with a backlog is always ready, and must still let the
//! task it runs on go round.

mod common;

use std::future::Future;
use std::pin::pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use dz_adapter_core::{
    Adapter, AdapterError, ConnectionId, DisconnectReason, EventSink, ListingSink, ParseError,
    Payload,
};
use dz_ingress_core::{BackoffPolicy, ConnectFailureReason, Driver, IngressObserver, Policy};

use common::{connect, recv, Got, Harness, Series, TestClock};

/// `count` lines of 64 bytes, `\n` included.
fn backlog(count: usize) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(count * 64);
    for index in 0..count {
        bytes.extend_from_slice(format!("{index:063}\n").as_bytes());
    }
    bytes
}

#[test]
fn a_backlog_yields_at_least_once_per_budget() {
    // 4 MiB of 64-byte lines. Without the yield the whole backlog drains in
    // one turn of the task, and every other connection and the tick wait for
    // it.
    let series = Series::new();
    series.append("20261203/14", &backlog(65_536));
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(&clock, "start = \"beginning\"");
    connect(&mut harness, &mut input).expect("connects");

    let mut since_pending = 0;
    let mut most_apart = 0;
    for _ in 0..65_536 {
        let before = harness.yields;
        match recv(&mut harness, &mut input, None) {
            Ok(Got::Line(_)) => {}
            other => panic!("expected the backlog, got {other:?}"),
        }
        if harness.yields > before {
            // `block_on` refuses a `Pending` that did not wake itself, so each
            // one counted here was followed by a wake.
            most_apart = most_apart.max(since_pending);
            since_pending = 0;
        }
        since_pending += 1;
    }
    most_apart = most_apart.max(since_pending);
    // A yield comes at the start of the receive after the budget is spent, so
    // 65,536 lines give 63 yields inside the drain, each one two `Pending`s
    // (see `a_long_line_yields_every_mebibyte_while_it_is_assembled`).
    assert!(harness.yields >= 126, "{} pending polls", harness.yields);
    assert!(most_apart <= 1_024, "{most_apart} payloads between yields");
}

#[test]
fn a_long_line_yields_every_mebibyte_while_it_is_assembled() {
    // A 3 MiB line is twelve reads that deliver nothing until the last.
    // Counting delivered bytes would let all twelve run in one turn of the
    // task, and a 64 MiB line 256 of them. These suites poll the transport's
    // own future by hand, because the driver of this layer re-polls a receive
    // straight after its first `Pending`.
    let series = Series::new();
    let mut bytes = vec![b'x'; 3 * 1024 * 1024];
    bytes.extend_from_slice(b"\nnext\n");
    series.append("20261203/14", &bytes);
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(&clock, "start = \"beginning\"\nmax_line_bytes = 4194304");
    connect(&mut harness, &mut input).expect("connects");

    match recv(&mut harness, &mut input, None) {
        Ok(Got::Line(line)) => assert_eq!(line.len(), 3 * 1024 * 1024),
        other => panic!("expected the long line, got {other:?}"),
    }
    // At least two yields before the line, each two `Pending`s: the driver
    // spends the first on learning the input drained, and the second is the
    // one that reaches the task.
    assert!(
        harness.yields >= 4,
        "{} pending polls before the line",
        harness.yields
    );
    assert_eq!(
        recv(&mut harness, &mut input, None).ok(),
        Some(Got::line("next")),
        "the partial line survived every yield"
    );
}

#[test]
fn a_line_passed_over_yields_every_mebibyte_and_counts_in_bytes_read() {
    // Attached one byte into a 3 MiB line, the reader passes over the rest
    // of it without holding it. Those reads deliver nothing, so they must
    // count against the yield as a line being assembled does, and in
    // `bytes_read`, or a discard would hold the task for as long as the line
    // is and read bytes no counter shows.
    let series = Series::new();
    let mut bytes = vec![b'x'; 3 * 1024 * 1024];
    bytes.extend_from_slice(b"\nnext\n");
    series.append("20261203/14", &bytes);
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(
        &clock,
        &format!(
            "start = \"offset\"\nstart_file = \"{}\"\nstart_byte = 1",
            series.file("20261203/14").display()
        ),
    );
    connect(&mut harness, &mut input).expect("connects");

    assert_eq!(
        recv(&mut harness, &mut input, None).ok(),
        Some(Got::line("next"))
    );
    assert!(
        harness.yields >= 4,
        "{} pending polls before the line",
        harness.yields
    );
    assert_eq!(input.stats().read().bytes_read, bytes.len() as u64 - 1);
}

#[test]
fn a_run_of_empty_lines_counts_against_the_yield() {
    // Empty lines deliver nothing, so counting only payloads would pass over
    // any number of them in one turn.
    let series = Series::new();
    let mut bytes = vec![b'\n'; 4_096];
    bytes.extend_from_slice(b"one\n");
    series.append("20261203/14", &bytes);
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(&clock, "start = \"beginning\"");
    connect(&mut harness, &mut input).expect("connects");

    assert_eq!(
        recv(&mut harness, &mut input, None).ok(),
        Some(Got::line("one"))
    );
    assert!(
        harness.yields >= 2,
        "{} pending polls before the line",
        harness.yields
    );
}

// ---------------------------------------------------------------------------
// Beside another future on one task
// ---------------------------------------------------------------------------

struct Counting(Arc<AtomicUsize>);

impl Adapter for Counting {
    fn message_types(&self) -> &[&'static str] {
        &[]
    }

    fn poll_listings(&mut self, _out: &mut dyn ListingSink) {}

    fn on_payload(
        &mut self,
        _payload: &Payload<'_>,
        _out: &mut dyn EventSink,
    ) -> Result<(), ParseError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    fn on_disconnected(&mut self, _conn: ConnectionId, _reason: DisconnectReason) {}
}

struct NoEvents;

impl EventSink for NoEvents {
    fn upstream_message(&mut self, _message_type: &'static str) {}
    fn event(&mut self, _event: dz_adapter_core::Event<'_>) {}
}

struct Quiet;

impl IngressObserver for Quiet {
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

#[test]
fn another_future_on_the_task_is_polled_at_least_once_per_thousand_payloads() {
    // The arrangement of the inline model: every driver polled in turn from
    // one future on one task. The second future here stands for the other
    // drivers and the tick.
    let series = Series::new();
    series.append("20261203/14", &backlog(10_000));
    let clock = TestClock::new();
    let payloads = Arc::new(AtomicUsize::new(0));
    let mut adapter = Counting(Arc::clone(&payloads));
    // `stop` ends the run: the backlog, the end, then a refused reconnect.
    let mut input = series.input(&clock, "start = \"beginning\"\nat_end = \"stop\"");
    let policy = Policy {
        connect_timeout: Duration::from_secs(5),
        backoff: BackoffPolicy::new(Duration::from_millis(500), Duration::from_secs(30))
            .expect("a valid policy"),
        rate_limit_per_second: 0,
        idle_timeout: None,
    };
    let seen = Mutex::new(Vec::new());
    let mut harness = Harness::new();
    {
        let mut driver = Driver::new(&mut input, &mut adapter, clock.as_ref(), &Quiet, policy);
        let mut events = NoEvents;
        let mut run = pin!(driver.run(&mut events));
        let exit = harness.block_on(std::future::poll_fn(|cx| {
            seen.lock()
                .expect("seen")
                .push(payloads.load(Ordering::SeqCst));
            match run.as_mut().poll(cx) {
                Poll::Ready(exit) => Poll::Ready(exit),
                Poll::Pending => Poll::Pending,
            }
        }));
        assert!(exit.is_fatal(), "{exit}");
    }
    let seen = seen.into_inner().expect("seen");
    assert_eq!(payloads.load(Ordering::SeqCst), 10_000);
    let most_apart = seen
        .windows(2)
        .map(|pair| pair[1] - pair[0])
        .max()
        .unwrap_or_default();
    assert!(seen.len() >= 10, "polled {} times", seen.len());
    assert!(most_apart <= 1_024, "{most_apart} payloads between polls");
}
