//! What survives a reconnect, the stall that jumps to the live edge, and the
//! line too long to deliver.

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use dz_adapter_core::{
    Adapter, AdapterError, ConnectionId, DisconnectReason, EventSink, ListingSink, ParseError,
    Payload, UpstreamSink,
};
use dz_ingress_core::{
    BackoffPolicy, BoxFuture, ConnectFailureReason, Driver, IngressError, IngressObserver, Input,
    Policy, Received, UpstreamMessage,
};
use dz_ingress_filetail::FileTailInput;

use common::{connect, next_line, recv, shutdown, Got, Harness, Series, TestClock};

fn from_start_of(series: &Series, below_root: &str, extra: &str) -> String {
    format!(
        "start = \"offset\"\nstart_file = \"{}\"\nstart_byte = 0\n{extra}",
        series.file(below_root).display()
    )
}

/// `count` lines of exactly `width` bytes each, `\n` included.
fn lines_of(count: usize, width: usize, tag: char) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(count * width);
    for _ in 0..count {
        bytes.extend(std::iter::repeat_n(tag as u8, width - 1));
        bytes.push(b'\n');
    }
    bytes
}

#[test]
fn a_stall_longer_than_jump_after_reconnects_at_the_end_of_the_newest_file() {
    // An hour's outage must not be followed by an hour of replay the adapter
    // would publish late and stale. The jump happens at the next connect, so
    // `on_disconnected` and `on_connected` bracket the gap for the adapter.
    let series = Series::new();
    series.append("20261203/14", &lines_of(10, 100, 'a'));
    series.append("20261203/15", &lines_of(20, 100, 'b'));
    series.append("20261203/16", &lines_of(5, 100, 'c'));
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(
        &clock,
        &from_start_of(&series, "20261203/14", "jump_after = \"10s\""),
    );
    connect(&mut harness, &mut input).expect("connects");

    clock.advance(Duration::from_secs(11));
    match recv(&mut harness, &mut input, None) {
        Err(IngressError::Ended {
            reason: DisconnectReason::RemoteClose,
            detail,
        }) => assert!(detail.contains("behind the writer"), "{detail}"),
        other => panic!("expected the stall to end the connection, got {other:?}"),
    }
    shutdown(&mut harness, &mut input);

    connect(&mut harness, &mut input).expect("reconnects");
    series.append("20261203/16", b"x\n");
    assert_eq!(next_line(&mut harness, &mut input), "x");
    let counts = input.stats().read();
    assert_eq!(counts.jumps, 1);
    assert_eq!(counts.skipped_bytes, 3_500);
}

#[test]
fn a_reconnect_after_a_backoff_longer_than_jump_after_resumes_at_the_cursor() {
    // The driver's backoff grows to 30 s by default and `jump_after` is 10 s.
    // Counting the time disconnected toward the stall would jump after any
    // long backoff, and after a quiet writer's idle timeout, and skip lines
    // a resume would have delivered.
    let series = Series::new();
    series.append("20261203/14", b"a\n");
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(&clock, "start = \"beginning\"\njump_after = \"10s\"");
    connect(&mut harness, &mut input).expect("connects");
    assert_eq!(next_line(&mut harness, &mut input), "a");
    shutdown(&mut harness, &mut input);

    clock.advance(Duration::from_secs(21));
    series.append("20261203/14", b"b\nc\n");
    series.append("20261203/15", b"d\n");
    connect(&mut harness, &mut input).expect("reconnects");
    let lines: Vec<String> = (0..3)
        .map(|_| next_line(&mut harness, &mut input))
        .collect();
    assert_eq!(lines, ["b", "c", "d"]);
    let counts = input.stats().read();
    assert_eq!(counts.jumps, 0);
    assert_eq!(counts.skipped_bytes, 0);
}

#[test]
fn short_connections_while_behind_add_up_to_a_jump() {
    // A reader that falls behind and whose connection ends every few seconds
    // never spends `jump_after` in one connection. Counting each connection
    // from zero would replay stale lines for as long as the endings went on.
    // The first connection here ends on a line past `max_line_bytes`, which
    // recv returns; the second on a shutdown alone, as the driver's idle
    // guard ends one. The time between connections does not count. The
    // backlog after the long line is 600 KB, so every read fills and none
    // reaches the writer: a reader within one read of it is at the live
    // edge.
    let series = Series::new();
    let mut bytes = b"a\n".to_vec();
    bytes.extend_from_slice(&[b'x'; 2_000]);
    bytes.push(b'\n');
    bytes.extend_from_slice(&lines_of(600, 1_000, 'b'));
    series.append("20261203/14", &bytes);
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(
        &clock,
        "start = \"beginning\"\nmax_line_bytes = 1024\njump_after = \"10s\"",
    );
    let b_line = "b".repeat(999);

    connect(&mut harness, &mut input).expect("connects");
    assert_eq!(next_line(&mut harness, &mut input), "a");
    clock.advance(Duration::from_secs(4));
    match recv(&mut harness, &mut input, None) {
        Err(IngressError::Ended { detail, .. }) => {
            assert!(detail.contains("max_line_bytes"), "{detail}");
        }
        other => panic!("expected the long line to end the connection, got {other:?}"),
    }
    shutdown(&mut harness, &mut input);
    clock.advance(Duration::from_secs(30));

    connect(&mut harness, &mut input).expect("reconnects");
    assert_eq!(next_line(&mut harness, &mut input), b_line);
    clock.advance(Duration::from_secs(4));
    shutdown(&mut harness, &mut input);
    clock.advance(Duration::from_secs(30));

    connect(&mut harness, &mut input).expect("reconnects");
    assert_eq!(next_line(&mut harness, &mut input), b_line);
    clock.advance(Duration::from_secs(4));
    match recv(&mut harness, &mut input, None) {
        Err(IngressError::Ended { detail, .. }) => {
            assert!(detail.contains("behind the writer"), "{detail}");
        }
        other => panic!("expected 12 s behind over three connections to stall, got {other:?}"),
    }
    shutdown(&mut harness, &mut input);

    connect(&mut harness, &mut input).expect("reconnects");
    series.append("20261203/14", b"x\n");
    assert_eq!(next_line(&mut harness, &mut input), "x");
    let counts = input.stats().read();
    assert_eq!(counts.jumps, 1);
    assert_eq!(
        counts.skipped_bytes, 598_000,
        "the 598 lines after the two read are passed over"
    );
}

#[test]
fn reaching_the_live_edge_clears_the_connected_time_behind() {
    // The time behind adds up across connections only until the reader
    // catches up. Kept past the live edge, it would jump a reader that fell
    // behind twice, briefly, hours apart.
    let series = Series::new();
    series.append("20261203/14", b"a\nb\n");
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(&clock, "start = \"beginning\"\njump_after = \"10s\"");
    connect(&mut harness, &mut input).expect("connects");
    assert_eq!(next_line(&mut harness, &mut input), "a");
    clock.advance(Duration::from_secs(8));
    shutdown(&mut harness, &mut input);

    connect(&mut harness, &mut input).expect("reconnects");
    assert_eq!(next_line(&mut harness, &mut input), "b");
    assert_eq!(
        recv(&mut harness, &mut input, Some(Duration::ZERO)).ok(),
        Some(Got::Idle),
        "the reader is at the live edge"
    );
    series.append("20261203/14", b"c\nd\n");
    assert_eq!(next_line(&mut harness, &mut input), "c");
    clock.advance(Duration::from_secs(8));
    assert_eq!(next_line(&mut harness, &mut input), "d");
    assert_eq!(input.stats().read().jumps, 0);
}

#[test]
fn a_reader_keeping_up_with_a_busy_writer_never_jumps() {
    // On a busy market the writer has appended again by the time the reader
    // reads, so a read that returns nothing never comes. Each read comes
    // back short instead, at the writer, and that is the live edge. Counted
    // as behind, this reader would jump every 10 s and skip lines on exactly
    // the load the transport is for.
    let series = Series::new();
    series.append("20261203/14", b"line 0\n");
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(&clock, "start = \"beginning\"\njump_after = \"10s\"");
    connect(&mut harness, &mut input).expect("connects");
    for n in 0..300 {
        match recv(&mut harness, &mut input, None) {
            Ok(Got::Line(line)) => assert_eq!(line, format!("line {n}")),
            other => panic!("expected line {n} after {} ms, got {other:?}", n * 100),
        }
        series.append("20261203/14", format!("line {}\n", n + 1).as_bytes());
        clock.advance(Duration::from_millis(100));
    }
    assert_eq!(input.stats().read().jumps, 0);
}

#[test]
fn a_reader_whose_reads_all_fill_is_behind_and_jumps() {
    // Only a short read is the live edge. A full one leaves the file holding
    // any amount more, so a reader 2 MiB behind in one file, reading it a
    // full 256 KiB at a time, still stalls.
    let series = Series::new();
    series.append("20261203/14", &lines_of(64, 32 * 1024, 'a'));
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(&clock, "start = \"beginning\"\njump_after = \"10s\"");
    connect(&mut harness, &mut input).expect("connects");
    for n in 0..64 {
        clock.advance(Duration::from_millis(200));
        match recv(&mut harness, &mut input, None) {
            Ok(Got::Line(_)) => {}
            Err(IngressError::Ended { detail, .. }) => {
                assert!(detail.contains("behind the writer"), "{detail}");
                assert_eq!(n, 49, "stalls once 10 s have passed, and not before");
                return;
            }
            other => panic!("expected a line or the stall, got {other:?}"),
        }
    }
    panic!("a reader 2 MiB behind read 64 lines over 12.8 s and never stalled");
}

#[test]
fn a_reconnect_resumes_at_the_cursor_with_no_line_lost_or_repeated() {
    // Every ending saves the cursor the same way, whether a read failed or
    // the driver gave up on the connection. The lines a read brought in and
    // the connection never delivered are not lost, and the lines it delivered
    // are not repeated.
    let series = Series::new();
    series.append("20261203/14", b"a\nb\nc\n");
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(&clock, "start = \"beginning\"");
    connect(&mut harness, &mut input).expect("connects");
    assert_eq!(next_line(&mut harness, &mut input), "a");
    shutdown(&mut harness, &mut input);

    series.append("20261203/14", b"d\n");
    connect(&mut harness, &mut input).expect("reconnects");
    let lines: Vec<String> = (0..3)
        .map(|_| next_line(&mut harness, &mut input))
        .collect();
    assert_eq!(lines, ["b", "c", "d"]);
    assert_eq!(input.stats().read().jumps, 0);
}

#[test]
fn a_line_longer_than_the_maximum_ends_the_connection_and_the_next_connect_resumes_after_it() {
    // Never a truncated line: a payload is a whole line or nothing.
    let series = Series::new();
    let mut bytes = vec![b'x'; 2_000];
    bytes.extend_from_slice(b"\nnext\n");
    series.append("20261203/14", &bytes);
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(&clock, "start = \"beginning\"\nmax_line_bytes = 1024");
    connect(&mut harness, &mut input).expect("connects");

    match recv(&mut harness, &mut input, None) {
        Err(IngressError::Ended {
            reason: DisconnectReason::RemoteClose,
            detail,
        }) => {
            assert!(detail.contains("20261203/14"), "{detail}");
            assert!(detail.contains("at byte 0"), "{detail}");
            assert!(detail.contains("max_line_bytes (1024)"), "{detail}");
        }
        other => panic!("expected the connection to end, got {other:?}"),
    }
    assert_eq!(input.stats().read().oversize_lines, 1);
    shutdown(&mut harness, &mut input);

    connect(&mut harness, &mut input).expect("reconnects");
    assert_eq!(next_line(&mut harness, &mut input), "next");
}

#[test]
fn an_oversize_lines_newline_after_the_reconnect_still_ends_it() {
    // The writer is still writing the long line when the connection ends.
    // The next connect cannot see where that line ends, so it passes over
    // bytes until the `\n` arrives, however late. Starting fresh at the
    // cursor would refuse the same line again, and every reconnect after.
    let series = Series::new();
    series.append("20261203/14", &[b'x'; 2_000]);
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(&clock, "start = \"beginning\"\nmax_line_bytes = 1024");
    connect(&mut harness, &mut input).expect("connects");
    match recv(&mut harness, &mut input, None) {
        Err(IngressError::Ended {
            reason: DisconnectReason::RemoteClose,
            detail,
        }) => assert!(detail.contains("max_line_bytes (1024)"), "{detail}"),
        other => panic!("expected the connection to end, got {other:?}"),
    }
    shutdown(&mut harness, &mut input);

    connect(&mut harness, &mut input).expect("reconnects");
    assert_eq!(
        recv(&mut harness, &mut input, Some(Duration::ZERO)).ok(),
        Some(Got::Idle),
        "the line's first 2,000 bytes are passed over, and nothing else is there yet"
    );
    assert_eq!(
        input.stats().read().bytes_read,
        4_000,
        "bytes passed over are read, and counted"
    );
    let mut rest = vec![b'x'; 500];
    rest.extend_from_slice(b"\nnext\n");
    series.append("20261203/14", &rest);
    assert_eq!(next_line(&mut harness, &mut input), "next");
    assert_eq!(input.stats().read().oversize_lines, 1);
}

#[test]
fn jump_after_off_reads_an_hour_long_backlog_to_the_end() {
    let series = Series::new();
    series.append("20261203/14", &lines_of(100, 50, 'a'));
    series.append("20261203/15", &lines_of(100, 50, 'b'));
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(
        &clock,
        &from_start_of(&series, "20261203/14", "jump_after = \"off\""),
    );
    connect(&mut harness, &mut input).expect("connects");

    clock.advance(Duration::from_secs(3_600));
    for _ in 0..200 {
        match recv(&mut harness, &mut input, None) {
            Ok(Got::Line(_)) => {}
            other => panic!("expected the backlog, got {other:?}"),
        }
    }
    let counts = input.stats().read();
    assert_eq!(counts.lines, 200);
    assert_eq!(counts.jumps, 0);
    assert_eq!(counts.skipped_bytes, 0);
}

// ---------------------------------------------------------------------------
// Through the driver
// ---------------------------------------------------------------------------

/// What the adapter was told, in order.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Told {
    Connected,
    Payload(String),
    Disconnected(DisconnectReason),
}

/// An adapter that records what it is told, and on its first payload makes
/// the publisher fall behind the writer by advancing the clock.
struct SlowAdapter {
    told: Arc<Mutex<Vec<Told>>>,
    clock: Arc<TestClock>,
    stall: Option<Duration>,
}

impl Adapter for SlowAdapter {
    fn message_types(&self) -> &[&'static str] {
        &[]
    }

    fn poll_listings(&mut self, _out: &mut dyn ListingSink) {}

    fn on_connected(
        &mut self,
        _conn: ConnectionId,
        _out: &mut dyn UpstreamSink,
    ) -> Result<(), AdapterError> {
        self.told.lock().expect("told").push(Told::Connected);
        Ok(())
    }

    fn on_disconnected(&mut self, _conn: ConnectionId, reason: DisconnectReason) {
        self.told
            .lock()
            .expect("told")
            .push(Told::Disconnected(reason));
    }

    fn on_payload(
        &mut self,
        payload: &Payload<'_>,
        _out: &mut dyn EventSink,
    ) -> Result<(), ParseError> {
        let line = String::from_utf8_lossy(payload.bytes).into_owned();
        self.told.lock().expect("told").push(Told::Payload(line));
        if let Some(stall) = self.stall.take() {
            self.clock.advance(stall);
        }
        Ok(())
    }
}

struct NoEvents;

impl EventSink for NoEvents {
    fn upstream_message(&mut self, _message_type: &'static str) {}
    fn event(&mut self, _event: dz_adapter_core::Event<'_>) {}
}

#[derive(Default)]
struct Reconnects(Mutex<Vec<DisconnectReason>>);

impl IngressObserver for Reconnects {
    fn message(&self, _message_type: &'static str, _connection: &'static str) {}
    fn bytes(&self, _count: u64) {}
    fn duplicate(&self) {}
    fn parse_error(&self, _error: ParseError) {}
    fn connection_state(&self, _connection: &'static str, _connected: bool) {}
    fn reconnect(&self, reason: DisconnectReason) {
        self.0.lock().expect("reconnects").push(reason);
    }
    fn connect_failure(&self, _reason: ConnectFailureReason) {}
    fn rate_limited(&self) {}
    fn adapter_error(&self, _error: AdapterError) {}
}

/// The transport, refusing for good at its third connect, which is how a
/// driver run ends.
struct ThreeConnects {
    inner: FileTailInput,
    connects: usize,
}

impl Input for ThreeConnects {
    fn connection(&self) -> ConnectionId {
        self.inner.connection()
    }

    fn connect(&mut self, timeout: Duration) -> BoxFuture<'_, Result<(), IngressError>> {
        self.connects += 1;
        if self.connects == 3 {
            return Box::pin(async { Err(IngressError::fatal("the test is over")) });
        }
        self.inner.connect(timeout)
    }

    fn send<'a>(
        &'a mut self,
        message: UpstreamMessage<'a>,
    ) -> BoxFuture<'a, Result<(), IngressError>> {
        self.inner.send(message)
    }

    fn recv<'a>(
        &'a mut self,
        budget: Option<Duration>,
    ) -> BoxFuture<'a, Result<Received<'a>, IngressError>> {
        self.inner.recv(budget)
    }

    fn shutdown(&mut self) -> BoxFuture<'_, ()> {
        self.inner.shutdown()
    }
}

#[test]
fn a_stall_reaches_the_adapter_as_a_disconnect_and_a_connect_and_counts_one_reconnect() {
    let series = Series::new();
    series.append("20261203/14", b"first\nsecond\n");
    series.append("20261203/15", b"newest\n");
    let clock = TestClock::new();
    let told = Arc::new(Mutex::new(Vec::new()));
    let mut adapter = SlowAdapter {
        told: Arc::clone(&told),
        clock: Arc::clone(&clock),
        stall: Some(Duration::from_secs(11)),
    };
    let mut input = ThreeConnects {
        inner: series.input(
            &clock,
            &from_start_of(&series, "20261203/14", "jump_after = \"10s\""),
        ),
        connects: 0,
    };
    let observer = Reconnects::default();
    // The idle guard ends the quiet connection after the jump, so the run
    // reaches its third connect.
    let policy = Policy {
        connect_timeout: Duration::from_secs(5),
        backoff: BackoffPolicy::new(Duration::from_millis(500), Duration::from_secs(30))
            .expect("a valid policy"),
        rate_limit_per_second: 0,
        idle_timeout: Some(Duration::from_secs(5)),
    };
    let mut harness = Harness::new();
    let exit = {
        let mut driver = Driver::new(&mut input, &mut adapter, clock.as_ref(), &observer, policy);
        harness.block_on(driver.run(&mut NoEvents))
    };
    assert!(exit.is_fatal(), "{exit}");

    assert_eq!(
        *told.lock().expect("told"),
        [
            Told::Connected,
            Told::Payload("first".to_string()),
            Told::Disconnected(DisconnectReason::RemoteClose),
            Told::Connected,
            Told::Disconnected(DisconnectReason::Timeout),
        ],
        "`second` and `newest` were behind the live edge and are passed over"
    );
    let reconnects = observer.0.lock().expect("reconnects").clone();
    assert_eq!(
        reconnects
            .iter()
            .filter(|reason| **reason == DisconnectReason::RemoteClose)
            .count(),
        1
    );
    assert_eq!(input.inner.stats().read().jumps, 1);
}
