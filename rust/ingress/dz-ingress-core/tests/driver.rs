//! The driver, against a scripted transport and a clock the test owns.
//!
//! # How this suite stays network-free, and how you can tell
//!
//! Nothing here opens a socket, and nothing here sleeps. Both are structural
//! rather than a convention someone has to remember:
//!
//! - The transport is a [`ScriptedInput`], which answers from a list. A test
//!   that wanted a real socket would have to write a second `Input`, which is
//!   the visible act this arrangement is for.
//! - The clock is a [`TestClock`], which records what it was asked to wait for
//!   and advances itself instead of waiting. So a backoff sequence is a `Vec`
//!   to compare against, and a 30-second ceiling costs the suite nothing.
//! - [`block_on`] **panics on a `Poll::Pending` nothing woke**. Every future
//!   in this suite is therefore proven, by running, to be one that never waits
//!   on anything outside the process: no timer, no socket, no other task. Add
//!   an await on something real and this suite fails rather than hanging in
//!   CI. A `Pending` the future woke itself for is the driver ending its turn,
//!   and is polled again.

use std::collections::VecDeque;
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use dz_adapter_core::{
    Adapter, AdapterError, ConnectionId, Desync, DisconnectReason, Event, EventSink, InstrumentRef,
    ListingSink, ParseError, Payload, Scalar, SideUpdate, UpstreamSink,
};
use dz_ingress_core::{
    BackoffPolicy, BoxFuture, Clock, ConnectFailureReason, Driver, IngressError, IngressObserver,
    Input, Policy, Received, UpstreamMessage, TURN_BUDGET, TURN_PAYLOADS, UPSTREAM_POLL,
};

const CONNECTION: ConnectionId = ConnectionId::new("mktdata");

/// A wall-clock reading distinctive enough that a payload carrying it cannot
/// have got it from anywhere else.
const WALL_NS: u64 = 1_760_000_000_123_456_789;

/// Two transport-supplied receive stamps, far enough apart that an event
/// attributed to the wrong one could not be mistaken for plausible.
const RECV_A: u64 = 1_760_000_000_100_000_000;
const RECV_B: u64 = 1_760_000_000_200_000_000;

/// The venue's own timestamp the scripted adapter puts on its events: 250
/// microseconds before `RECV_A`, so that the interval
/// `dz_publisher_venue_to_recv_latency_seconds` measures is a number a test can
/// state rather than a sign it can only check.
const VENUE_TS_NS: u64 = RECV_A - 250_000;

// ---------------------------------------------------------------------------
// Running a future without a runtime
// ---------------------------------------------------------------------------

/// Counts the wakes of the future it is handed to.
///
/// There is no reactor and no second task, so the only thing that can wake a
/// future here is the future itself: a driver ending its turn.
#[derive(Default)]
struct Wakes(AtomicUsize);

impl Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

impl Wakes {
    /// How many wakes there have been so far.
    fn count(&self) -> usize {
        self.0.load(Ordering::SeqCst)
    }
}

/// Polls a future to completion, refusing to wait.
///
/// The refusal is the point. This crate is meant to name no runtime, and the
/// driver is meant to await nothing but the clock and the transport it was
/// handed. A `Pending` that nothing woke means one of those two claims has
/// stopped being true, and it is better to be told that by a panic than by a
/// suite that hangs on a machine with no network.
///
/// A `Pending` the future woke itself for is polled again: that is the driver
/// ending a turn (see `TURN_BUDGET`), and an executor answers it by polling.
fn block_on<F: Future>(future: F) -> F::Output {
    let wakes = Arc::new(Wakes::default());
    let waker = Waker::from(Arc::clone(&wakes));
    let mut context = Context::from_waker(&waker);
    let mut future = std::pin::pin!(future);
    loop {
        let before = wakes.count();
        match future.as_mut().poll(&mut context) {
            Poll::Ready(output) => return output,
            Poll::Pending if wakes.count() > before => {}
            Poll::Pending => panic!(
                "a future in this suite waited on something outside the process; \
                 the driver may only await the clock and the transport it was given"
            ),
        }
    }
}

// ---------------------------------------------------------------------------
// The clock
// ---------------------------------------------------------------------------

#[derive(Default)]
struct ClockState {
    steady_ns: u64,
    slept: Vec<Duration>,
}

/// A clock that advances when it is asked to wait, and remembers by how much.
struct TestClock {
    state: Mutex<ClockState>,
}

impl TestClock {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(ClockState::default()),
        })
    }

    /// Move time on without a wait, which is what the transport does while it
    /// is holding a receive open.
    fn advance(&self, by: Duration) {
        let mut state = self.state.lock().expect("clock");
        state.steady_ns = state
            .steady_ns
            .saturating_add(u64::try_from(by.as_nanos()).expect("a test-sized duration"));
    }

    /// Every wait the driver asked for, in order.
    fn slept(&self) -> Vec<Duration> {
        self.state.lock().expect("clock").slept.clone()
    }
}

impl Clock for TestClock {
    fn wall_ns(&self) -> u64 {
        WALL_NS
    }

    fn steady_ns(&self) -> u64 {
        self.state.lock().expect("clock").steady_ns
    }

    fn sleep(&self, duration: Duration) -> BoxFuture<'_, ()> {
        self.state.lock().expect("clock").slept.push(duration);
        self.advance(duration);
        Box::pin(std::future::ready(()))
    }
}

// ---------------------------------------------------------------------------
// The transport
// ---------------------------------------------------------------------------

/// One thing a scripted connection does when the driver receives.
enum Read {
    /// A payload, stamped by the driver's own clock.
    Payload(&'static [u8]),
    /// A payload the transport had a better timestamp for, as a kernel receive
    /// timestamp would be.
    Stamped(&'static [u8], u64),
    /// Traffic that keeps the socket alive and says nothing, having taken this
    /// long to arrive.
    Keepalive(Duration),
    /// Nothing arrived within the budget. The transport consumes the whole
    /// budget it was handed, as a real one would.
    Silence,
    /// The connection ended.
    Ended(DisconnectReason),
    /// Something retrying cannot fix.
    Fatal,
    /// Pending on the first poll, then the read it wraps.
    NotYet(Box<Read>),
    /// The read it wraps, after the receive's own poll has spent this much of
    /// the clock, as a file read does: work, not waiting.
    Costs(Duration, Box<Read>),
}

/// Pending once, then ready, waking itself so nothing outside is awaited.
struct YieldOnce(bool);

impl Future for YieldOnce {
    type Output = ();
    fn poll(mut self: std::pin::Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if std::mem::replace(&mut self.0, true) {
            Poll::Ready(())
        } else {
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }
}

/// One scripted connection: what `connect` does, what `send` does, and what the
/// receives yield.
struct Connection {
    /// `None` connects. `Some` is what `connect` returns instead.
    connect: Option<IngressError>,
    /// `None` sends. `Some` is what the first `send` returns instead.
    send: Option<IngressError>,
    reads: VecDeque<Read>,
}

impl Connection {
    fn live(reads: Vec<Read>) -> Self {
        Self {
            connect: None,
            send: None,
            reads: reads.into(),
        }
    }

    fn refused() -> Self {
        Self {
            connect: Some(IngressError::connect(
                ConnectFailureReason::Refused,
                "refused",
            )),
            send: None,
            reads: VecDeque::new(),
        }
    }
}

/// A transport that answers from a script.
struct ScriptedInput {
    /// The name this transport answers with, which is half of what seeds its
    /// driver's delay sequence. A parameter rather than the constant, so that
    /// two connections of one publisher can be run against one script.
    connection: ConnectionId,
    connections: VecDeque<Connection>,
    current: Option<Connection>,
    clock: Arc<TestClock>,
    /// Every receive budget the driver handed over, in order. This is how the
    /// idle guard's arithmetic is asserted.
    budgets: Vec<Option<Duration>>,
    /// Every message the driver sent upstream, in order.
    sent: Vec<String>,
    connects: usize,
    shutdowns: usize,
}

impl ScriptedInput {
    fn new(connection: ConnectionId, clock: Arc<TestClock>, connections: Vec<Connection>) -> Self {
        Self {
            connection,
            connections: connections.into(),
            current: None,
            clock,
            budgets: Vec::new(),
            sent: Vec::new(),
            connects: 0,
            shutdowns: 0,
        }
    }
}

impl Input for ScriptedInput {
    fn connection(&self) -> ConnectionId {
        self.connection
    }

    fn connect(&mut self, _timeout: Duration) -> BoxFuture<'_, Result<(), IngressError>> {
        Box::pin(async move {
            let Some(mut connection) = self.connections.pop_front() else {
                // How every test in this suite terminates: the script runs out,
                // and a fault retrying cannot fix is the one thing that stops
                // the driver.
                return Err(IngressError::fatal("the script has no more connections"));
            };
            if let Some(error) = connection.connect.take() {
                return Err(error);
            }
            self.connects += 1;
            self.current = Some(connection);
            Ok(())
        })
    }

    fn send<'a>(
        &'a mut self,
        message: UpstreamMessage<'a>,
    ) -> BoxFuture<'a, Result<(), IngressError>> {
        Box::pin(async move {
            let rendered = match message {
                UpstreamMessage::Text(text) => text.to_string(),
                UpstreamMessage::Binary(bytes) => format!("binary:{}", bytes.len()),
            };
            self.sent.push(rendered);
            match self.current.as_mut().and_then(|open| open.send.take()) {
                Some(error) => Err(error),
                None => Ok(()),
            }
        })
    }

    fn recv<'a>(
        &'a mut self,
        budget: Option<Duration>,
    ) -> BoxFuture<'a, Result<Received<'a>, IngressError>> {
        Box::pin(async move {
            self.budgets.push(budget);
            let open = self
                .current
                .as_mut()
                .expect("the driver received on a connection it had not opened");
            let mut read = open
                .reads
                .pop_front()
                .expect("the driver received past the end of a scripted connection");
            if let Read::NotYet(inner) = read {
                YieldOnce(false).await;
                read = *inner;
            }
            if let Read::Costs(cost, inner) = read {
                self.clock.advance(cost);
                read = *inner;
            }
            match read {
                Read::Payload(bytes) => Ok(Received::Payload { bytes, ts_ns: None }),
                Read::Stamped(bytes, ts_ns) => Ok(Received::Payload {
                    bytes,
                    ts_ns: Some(ts_ns),
                }),
                Read::Keepalive(after) => {
                    self.clock.advance(after);
                    Ok(Received::Liveness)
                }
                Read::Silence => {
                    self.clock
                        .advance(budget.expect("silence needs a budget to consume"));
                    Ok(Received::Idle)
                }
                Read::Ended(reason) => Err(IngressError::ended(reason, "scripted")),
                Read::Fatal => Err(IngressError::fatal("scripted")),
                Read::NotYet(_) | Read::Costs(..) => unreachable!("unwrapped above"),
            }
        })
    }

    fn shutdown(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            self.shutdowns += 1;
            self.current = None;
        })
    }
}

// ---------------------------------------------------------------------------
// The adapter
// ---------------------------------------------------------------------------

/// The bytes this adapter refuses, so that a parse error is a scripted event
/// rather than a malformed fixture.
const UNREADABLE: &[u8] = b"not-readable";

/// A payload this adapter maps to nothing at all. Ordinary rather than
/// exceptional: a heartbeat, an acknowledgement, or an update for an instrument
/// it holds no handle for.
const SILENT: &[u8] = b"heartbeat";

/// A payload carrying three upstream messages, which is three events out of one
/// receive stamp.
const BATCH: &[u8] = b"batch-of-three";

/// A payload the adapter answers by trying to state a receive stamp of its own.
const FORGED: &[u8] = b"forge-a-stamp";

/// The stamp it tries to state. Nowhere near a real reading, so a test can tell
/// at a glance whether it got anywhere.
const FORGED_STAMP: u64 = 1;

/// A payload after which the adapter no longer trusts its own book.
const DIVERGED: &[u8] = b"upstream-gap";

/// A payload that completes a batch: two quotes, then the batch's boundary.
const BATCH_CLOSED: &[u8] = b"two-quotes-and-a-boundary";

/// A payload after which the adapter no longer trusts any of its book.
const BOOK_GONE: &[u8] = b"whole-book-gone";

/// The venue's number and time for the batch [`BATCH_CLOSED`] closes.
const BATCH_ID: u64 = 9;
const BATCH_TS_NS: u64 = 5;

#[derive(Default)]
struct RecordingAdapter {
    connected: Vec<ConnectionId>,
    disconnected: Vec<(ConnectionId, DisconnectReason)>,
    /// The bytes and the receive timestamp of every payload, in order.
    payloads: Vec<(Vec<u8>, u64)>,
    /// What each successive `on_connected` returns. Exhausted means success.
    connect_results: VecDeque<Result<(), AdapterError>>,
    /// What to write upstream from `on_connected`.
    subscriptions: Vec<&'static str>,
    /// Every `poll_upstream`, as the connection it named and **how many
    /// payloads this adapter had seen by then**.
    ///
    /// The payload count is what makes this an assertion about a write that is
    /// not a connect. Without it the test passes against a driver that asks
    /// once, at logon, beside `on_connected` — which is the publisher this
    /// whole mechanism exists to stop being, and which was caught by running
    /// that revert rather than by reading the test.
    upstream_polls: Vec<(ConnectionId, usize)>,
    /// What to write from each successive `poll_upstream`. Exhausted means the
    /// adapter has nothing outstanding, which is what an adapter answers most
    /// of the time and must be able to answer without writing.
    outstanding: VecDeque<Vec<&'static str>>,
    /// What each successive `poll_upstream` returns. Exhausted means success.
    upstream_results: VecDeque<Result<(), AdapterError>>,
}

impl Adapter for RecordingAdapter {
    fn message_types(&self) -> &[&'static str] {
        &["quote"]
    }

    fn poll_listings(&mut self, _out: &mut dyn ListingSink) {}

    fn on_connected(
        &mut self,
        conn: ConnectionId,
        out: &mut dyn UpstreamSink,
    ) -> Result<(), AdapterError> {
        self.connected.push(conn);
        if let Some(Err(error)) = self.connect_results.pop_front() {
            return Err(error);
        }
        for subscription in &self.subscriptions {
            out.send_text(subscription);
        }
        Ok(())
    }

    fn poll_upstream(
        &mut self,
        conn: ConnectionId,
        out: &mut dyn UpstreamSink,
    ) -> Result<(), AdapterError> {
        self.upstream_polls.push((conn, self.payloads.len()));
        if let Some(Err(error)) = self.upstream_results.pop_front() {
            return Err(error);
        }
        for message in self.outstanding.pop_front().unwrap_or_default() {
            out.send_text(message);
        }
        Ok(())
    }

    fn on_disconnected(&mut self, conn: ConnectionId, reason: DisconnectReason) {
        self.disconnected.push((conn, reason));
    }

    fn on_payload(
        &mut self,
        payload: &Payload<'_>,
        out: &mut dyn EventSink,
    ) -> Result<(), ParseError> {
        self.payloads
            .push((payload.bytes.to_vec(), payload.recv_ts_ns));
        if payload.bytes == UNREADABLE {
            return Err(ParseError::malformed("bid_px"));
        }
        if payload.bytes == SILENT {
            return Ok(());
        }
        if payload.bytes == BOOK_GONE {
            // Every instrument at once, which no instrument can name.
            out.book_lost(Desync::UpstreamGap);
            return Ok(());
        }
        if payload.bytes == DIVERGED {
            // The one thing only the adapter can know. It has to reach the
            // runtime, which is the layer that pauses the instrument and
            // schedules the recovery a subscriber needs.
            out.desynchronised(InstrumentRef::from_admission(0), Desync::UpstreamGap);
            return Ok(());
        }
        if payload.bytes == FORGED {
            // The one thing an adapter must not be able to do. This is the sink
            // the driver handed over, so the call goes to the wrapper and stops
            // there - an adapter's guess at when a payload arrived is never
            // what a latency is measured from.
            out.payload_scope(Some(FORGED_STAMP));
        }
        // A payload carrying a batch is several upstream messages, and the
        // boundary's contract is one `upstream_message` per member.
        let members = match payload.bytes {
            BATCH => 3,
            BATCH_CLOSED => 2,
            _ => 1,
        };
        for member in 0..members {
            out.upstream_message("quote");
            out.event(Event::Quote {
                instrument: InstrumentRef::from_admission(0),
                // Each member of a batch carries its own venue timestamp, so an
                // event attributed to the wrong one is visible rather than
                // merely uncounted.
                source_ts_ns: VENUE_TS_NS + member,
                bid: SideUpdate::Present {
                    px: Scalar::text("1.00"),
                    qty: Scalar::text("5"),
                    source_count: None,
                },
                ask: SideUpdate::Gone,
                venue_update_id: None,
            });
        }
        if payload.bytes == BATCH_CLOSED {
            // After the batch's last event, as the method's contract says.
            out.batch_boundary(Some(BATCH_ID), BATCH_TS_NS);
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// The sinks
// ---------------------------------------------------------------------------

/// The venue's own timestamp on an event, whichever variant carries it.
fn source_ts_ns(event: Event<'_>) -> u64 {
    match event {
        Event::Quote { source_ts_ns, .. }
        | Event::Trade { source_ts_ns, .. }
        | Event::Level { source_ts_ns, .. }
        | Event::Clear { source_ts_ns, .. } => source_ts_ns,
        // `Event` is `#[non_exhaustive]`: a variant added later is one this
        // suite has not been taught to read, and reading it as zero here would
        // be a latency of half a century rather than a test failure.
        _ => panic!("an event variant this suite cannot read"),
    }
}

/// One call the runtime's sink was handed, for a test that asserts the order
/// of calls of different kinds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Call {
    Scope(Option<u64>),
    Event,
    BatchBoundary(Option<u64>, u64),
    BookLost(Desync),
}

/// The runtime's own sink, holding the payload attribution the way a runtime
/// has to hold it.
#[derive(Default)]
struct RecordingEvents {
    /// Every scope, event and boundary, in the order they arrived.
    calls: Vec<Call>,
    message_types: Vec<&'static str>,
    events: usize,
    /// The payload being mapped: `Some` between the two halves of one scope,
    /// `None` outside. This is the whole of what a runtime keeps.
    in_force: Option<u64>,
    /// Every scope transition, in order, so that a test can assert the pairing
    /// and not just the value.
    scopes: Vec<Option<u64>>,
    /// The event count and the scope in force at each `drained`.
    drained: Vec<(usize, Option<u64>)>,
    /// Every instrument the adapter stopped trusting its book for, in order.
    desynchronised: Vec<(InstrumentRef, Desync)>,
    /// One entry per event: the payload receive stamp it was attributable to,
    /// and the venue timestamp it carried itself. Those are the two halves of
    /// `dz_publisher_venue_to_recv_latency_seconds`, and the first half is the
    /// one that could not be reached from here before.
    attributed: Vec<(Option<u64>, u64)>,
}

impl EventSink for RecordingEvents {
    fn upstream_message(&mut self, message_type: &'static str) {
        self.message_types.push(message_type);
    }

    fn event(&mut self, event: Event<'_>) {
        self.events += 1;
        self.calls.push(Call::Event);
        self.attributed.push((self.in_force, source_ts_ns(event)));
    }

    fn batch_boundary(&mut self, batch_id: Option<u64>, batch_ts_ns: u64) {
        self.calls.push(Call::BatchBoundary(batch_id, batch_ts_ns));
    }

    fn book_lost(&mut self, reason: Desync) {
        self.calls.push(Call::BookLost(reason));
    }

    fn desynchronised(&mut self, instrument: InstrumentRef, reason: Desync) {
        self.desynchronised.push((instrument, reason));
    }

    fn payload_scope(&mut self, recv_ts_ns: Option<u64>) {
        self.calls.push(Call::Scope(recv_ts_ns));
        self.scopes.push(recv_ts_ns);
        self.in_force = recv_ts_ns;
    }

    fn drained(&mut self) {
        self.drained.push((self.events, self.in_force));
    }
}

#[derive(Default)]
struct Recorded {
    messages: Vec<(&'static str, &'static str)>,
    bytes: u64,
    duplicates: usize,
    parse_errors: Vec<&'static str>,
    states: Vec<(&'static str, bool)>,
    reconnects: Vec<DisconnectReason>,
    connect_failures: Vec<ConnectFailureReason>,
    rate_limited: usize,
    adapter_errors: usize,
}

#[derive(Default)]
struct TestObserver {
    recorded: Mutex<Recorded>,
}

impl TestObserver {
    fn recorded(&self) -> std::sync::MutexGuard<'_, Recorded> {
        self.recorded.lock().expect("observer")
    }
}

impl IngressObserver for TestObserver {
    fn message(&self, message_type: &'static str, connection: &'static str) {
        self.recorded().messages.push((message_type, connection));
    }

    fn bytes(&self, count: u64) {
        self.recorded().bytes += count;
    }

    fn duplicate(&self) {
        self.recorded().duplicates += 1;
    }

    fn parse_error(&self, error: ParseError) {
        self.recorded().parse_errors.push(error.as_str());
    }

    fn connection_state(&self, connection: &'static str, connected: bool) {
        self.recorded().states.push((connection, connected));
    }

    fn reconnect(&self, reason: DisconnectReason) {
        self.recorded().reconnects.push(reason);
    }

    fn connect_failure(&self, reason: ConnectFailureReason) {
        self.recorded().connect_failures.push(reason);
    }

    fn rate_limited(&self) {
        self.recorded().rate_limited += 1;
    }

    fn adapter_error(&self, _error: AdapterError) {
        self.recorded().adapter_errors += 1;
    }
}

// ---------------------------------------------------------------------------
// Running one
// ---------------------------------------------------------------------------

/// The floor of every reconnect delay, and the bottom of the window the first
/// one is drawn from: under the 30s maximum below, that window is this to twice
/// this, so the first delay is drawn inside it rather than being this value.
const INITIAL_DELAY: Duration = Duration::from_millis(500);

fn policy() -> Policy {
    Policy {
        connect_timeout: Duration::from_secs(5),
        backoff: BackoffPolicy::new(INITIAL_DELAY, Duration::from_secs(30))
            .expect("a valid policy"),
        rate_limit_per_second: 0,
        idle_timeout: None,
    }
}

/// Checks every delay the driver waited against the window its step draws
/// from, given that step's ceiling: half the ceiling - or the configured
/// initial delay, whichever is longer - up to the ceiling itself.
///
/// The tests below assert the delays exactly as well, which they can because
/// the sequence is seeded from the test clock's reading and the connection's
/// name rather than from ambient randomness. That equality is what catches a
/// change in the arithmetic; this is what says which bounds the numbers are
/// supposed to sit inside, so that a reader can check the list rather than take
/// it.
fn within_the_windows(slept: &[Duration], ceilings: &[Duration]) {
    assert_eq!(
        slept.len(),
        ceilings.len(),
        "{} delays against {} windows",
        slept.len(),
        ceilings.len()
    );
    for (step, (delay, ceiling)) in slept.iter().zip(ceilings).enumerate() {
        let floor = (*ceiling - *ceiling / 2).max(INITIAL_DELAY);
        assert!(
            *delay >= floor,
            "delay {step} was {delay:?}, below its window's floor of {floor:?}"
        );
        assert!(
            *delay <= *ceiling,
            "delay {step} was {delay:?}, above its ceiling of {ceiling:?}"
        );
    }
}

/// Everything one run produced, for the assertions to read.
struct Run {
    adapter: RecordingAdapter,
    observer: Arc<TestObserver>,
    clock: Arc<TestClock>,
    events: RecordingEvents,
    sent: Vec<String>,
    connects: usize,
    shutdowns: usize,
    budgets: Vec<Option<Duration>>,
    exit: IngressError,
}

/// Drives one script to its fatal end and hands back what happened.
fn run(policy: Policy, adapter: RecordingAdapter, connections: Vec<Connection>) -> Run {
    run_as(CONNECTION, policy, adapter, connections)
}

/// The same, for a named connection: what separates two drivers' delay
/// sequences is the name they answer with, so a test about two connections has
/// to be able to state them.
fn run_as(
    connection: ConnectionId,
    policy: Policy,
    adapter: RecordingAdapter,
    connections: Vec<Connection>,
) -> Run {
    let clock = TestClock::new();
    let observer = Arc::new(TestObserver::default());
    let mut input = ScriptedInput::new(connection, Arc::clone(&clock), connections);
    let mut adapter = adapter;
    let mut events = RecordingEvents::default();

    let exit = {
        let mut driver = Driver::new(
            &mut input,
            &mut adapter,
            clock.as_ref(),
            observer.as_ref(),
            policy,
        );
        block_on(driver.run(&mut events))
    };

    Run {
        adapter,
        observer,
        clock,
        events,
        sent: input.sent,
        connects: input.connects,
        shutdowns: input.shutdowns,
        budgets: input.budgets,
        exit,
    }
}

// ---------------------------------------------------------------------------
// The tests
// ---------------------------------------------------------------------------

#[test]
fn on_connected_runs_on_every_successful_connect_including_reconnects() {
    // The reason that method exists. A venue's subscriptions live on its
    // session, so a reconnect that does not re-subscribe leaves a publisher
    // with an open socket, a connection gauge at 1, and no data - which is why
    // asserting the *count* is the assertion that matters here.
    let outcome = run(
        policy(),
        RecordingAdapter::default(),
        vec![
            Connection::live(vec![
                Read::Payload(b"a"),
                Read::Ended(DisconnectReason::RemoteClose),
            ]),
            Connection::live(vec![
                Read::Payload(b"b"),
                Read::Ended(DisconnectReason::RemoteClose),
            ]),
            Connection::live(vec![
                Read::Payload(b"c"),
                Read::Ended(DisconnectReason::Timeout),
            ]),
        ],
    );

    assert_eq!(outcome.connects, 3);
    assert_eq!(outcome.adapter.connected, vec![CONNECTION; 3]);
    assert!(outcome.exit.is_fatal());
}

#[test]
fn every_connect_is_paired_with_exactly_one_disconnect() {
    // What lets an adapter reset its per-connection state in one place. An
    // adapter tracking the upstream's own sequence numbering has to reset it
    // somewhere, and a missing pairing makes the first payload of the new
    // connection look like a gap.
    let outcome = run(
        policy(),
        RecordingAdapter::default(),
        vec![
            Connection::live(vec![Read::Ended(DisconnectReason::RemoteClose)]),
            Connection::live(vec![Read::Ended(DisconnectReason::AuthExpired)]),
            // Ends on a fatal read: the pairing has to hold on the way out too.
            Connection::live(vec![Read::Fatal]),
        ],
    );

    assert_eq!(outcome.adapter.connected.len(), 3);
    assert_eq!(
        outcome
            .adapter
            .disconnected
            .iter()
            .map(|(_, reason)| *reason)
            .collect::<Vec<_>>(),
        vec![
            DisconnectReason::RemoteClose,
            DisconnectReason::AuthExpired,
            // A fatal transport fault still ended a connection the adapter was
            // told about, reported as the least specific of the four rather
            // than as an invented fifth.
            DisconnectReason::RemoteClose,
        ]
    );
    assert!(outcome
        .adapter
        .disconnected
        .iter()
        .all(|(conn, _)| *conn == CONNECTION));
    assert_eq!(outcome.shutdowns, 3, "every connection is released");
}

#[test]
fn a_connect_that_never_succeeded_pairs_with_nothing_and_counts_no_reconnect() {
    // `dz_publisher_ingress_reconnects_total` has four label values and all
    // four describe a session that existed and stopped. Folding a refused
    // connect into one of them would make the counter mean two things; the
    // series for this case is the connection-state gauge staying at 0, and
    // `connect_failures_total{reason}`, which is what says why.
    let outcome = run(
        policy(),
        RecordingAdapter::default(),
        vec![Connection::refused(), Connection::refused()],
    );

    assert!(outcome.adapter.connected.is_empty());
    assert!(outcome.adapter.disconnected.is_empty());
    let recorded = outcome.observer.recorded();
    assert!(recorded.reconnects.is_empty());
    assert!(
        !recorded.states.iter().any(|(_, connected)| *connected),
        "nothing may report itself connected"
    );
    // Once per attempt, with the reason the transport classified — the pair of
    // numbers that separates a publisher which never came up from one that is
    // flapping, which no single family could say.
    assert_eq!(
        recorded.connect_failures,
        vec![ConnectFailureReason::Refused, ConnectFailureReason::Refused]
    );
}

#[test]
fn a_payload_reaches_the_adapter_with_its_bytes_and_a_receive_timestamp() {
    let outcome = run(
        policy(),
        RecordingAdapter::default(),
        vec![Connection::live(vec![
            Read::Payload(b"one"),
            // A transport with a kernel receive timestamp has a better reading
            // than the driver's own, taken before every scheduling delay
            // between the packet and the read.
            Read::Stamped(b"two", 42),
            Read::Ended(DisconnectReason::RemoteClose),
        ])],
    );

    assert_eq!(
        outcome.adapter.payloads,
        vec![(b"one".to_vec(), WALL_NS), (b"two".to_vec(), 42)]
    );
    // Bytes are counted as the adapter sees them: payload bytes, not bytes off
    // the socket.
    assert_eq!(outcome.observer.recorded().bytes, 6);
}

#[test]
fn the_runtime_is_told_the_input_drained_only_when_nothing_was_ready() {
    let outcome = run(
        policy(),
        RecordingAdapter::default(),
        vec![Connection::live(vec![
            Read::Payload(b"one"),
            Read::Payload(b"two"),
            Read::NotYet(Box::new(Read::Payload(b"three"))),
            Read::Ended(DisconnectReason::RemoteClose),
        ])],
    );

    assert_eq!(outcome.events.events, 3);
    assert_eq!(
        outcome.events.drained,
        vec![(2, None), (3, None)],
        "after the two waiting payloads and when the connection ended, outside any payload scope"
    );
}

#[test]
fn a_connection_that_ends_while_input_is_ready_still_drains() {
    let outcome = run(
        policy(),
        RecordingAdapter::default(),
        vec![Connection::live(vec![
            Read::Payload(b"one"),
            Read::Ended(DisconnectReason::RemoteClose),
        ])],
    );

    assert_eq!(outcome.events.drained, vec![(1, None)]);
}

#[test]
fn what_the_adapter_names_is_counted_and_forwarded_with_its_events() {
    let outcome = run(
        policy(),
        RecordingAdapter::default(),
        vec![Connection::live(vec![
            Read::Payload(b"one"),
            Read::Payload(b"two"),
            Read::Ended(DisconnectReason::RemoteClose),
        ])],
    );

    // The adapter got the series by naming its message type, which is what the
    // boundary's own docstring promises, and the name reached the runtime's sink
    // as well as the counter.
    assert_eq!(
        outcome.observer.recorded().messages,
        vec![("quote", "mktdata"), ("quote", "mktdata")]
    );
    assert_eq!(outcome.events.message_types, vec!["quote", "quote"]);
    assert_eq!(outcome.events.events, 2);
}

#[test]
fn a_disconnect_reaches_the_adapter_with_each_of_the_four_reasons() {
    // The four are a metric label. An adapter told why a connection went away
    // is told in the vocabulary the dashboard groups by, and a reason that
    // never arrives is a panel that never moves.
    let outcome = run(
        policy(),
        RecordingAdapter::default(),
        DisconnectReason::ALL
            .iter()
            .map(|reason| Connection::live(vec![Read::Ended(*reason)]))
            .collect(),
    );

    assert_eq!(
        outcome
            .adapter
            .disconnected
            .iter()
            .map(|(_, reason)| *reason)
            .collect::<Vec<_>>(),
        DisconnectReason::ALL.to_vec()
    );
    assert_eq!(
        outcome.observer.recorded().reconnects,
        DisconnectReason::ALL.to_vec()
    );
}

#[test]
fn a_rate_limit_disconnect_records_the_series_that_says_the_venue_did_it() {
    let outcome = run(
        policy(),
        RecordingAdapter::default(),
        vec![Connection::live(vec![Read::Ended(
            DisconnectReason::RateLimit,
        )])],
    );

    let recorded = outcome.observer.recorded();
    assert_eq!(recorded.rate_limited, 1);
    assert_eq!(recorded.reconnects, vec![DisconnectReason::RateLimit]);
}

#[test]
fn a_parse_error_ends_the_payload_and_not_the_connection_and_is_not_retried() {
    // The contract the boundary's rustdoc states, kept here. Retrying the same
    // bytes through the same adapter can only produce the same error, and
    // dropping the connection over one unreadable message hands a venue the
    // ability to darken a feed with a typo.
    let outcome = run(
        policy(),
        RecordingAdapter::default(),
        vec![Connection::live(vec![
            Read::Payload(b"before"),
            Read::Payload(UNREADABLE),
            Read::Payload(b"after"),
            Read::Ended(DisconnectReason::RemoteClose),
        ])],
    );

    let seen: Vec<&[u8]> = outcome
        .adapter
        .payloads
        .iter()
        .map(|(bytes, _)| bytes.as_slice())
        .collect();
    // Each payload exactly once, in order: the bad one was not re-offered, and
    // the ones after it still arrived.
    assert_eq!(seen, vec![b"before".as_slice(), UNREADABLE, b"after"]);
    assert_eq!(outcome.observer.recorded().parse_errors, vec!["malformed"]);
    // One connection, and the events either side of the failure both got
    // through.
    assert_eq!(outcome.connects, 1);
    assert_eq!(outcome.events.events, 2);
}

#[test]
fn an_adapter_error_on_connect_is_counted_and_retried_under_the_backoff() {
    let mut adapter = RecordingAdapter::default();
    adapter
        .connect_results
        .push_back(Err(AdapterError::NotReady {
            detail: "credentials",
        }));
    adapter
        .connect_results
        .push_back(Err(AdapterError::NotReady {
            detail: "credentials",
        }));

    let outcome = run(
        policy(),
        adapter,
        vec![
            Connection::live(vec![]),
            Connection::live(vec![]),
            Connection::live(vec![Read::Ended(DisconnectReason::RemoteClose)]),
        ],
    );

    let recorded = outcome.observer.recorded();
    assert_eq!(recorded.adapter_errors, 2);
    // Never announced as connected: a socket that is up and subscribed to
    // nothing is not a connection an alert should call healthy.
    let announced: Vec<bool> = recorded
        .states
        .iter()
        .take(2)
        .map(|(_, connected)| *connected)
        .collect();
    assert_eq!(announced, vec![false, false]);
    // Retried, and each retry drawn under a ceiling twice the last one's
    // rather than at the same delay: an adapter that cannot compose its
    // subscription usually cannot yet read a credential, and hammering does not
    // make it readable.
    within_the_windows(
        &outcome.clock.slept(),
        &[
            Duration::from_secs(1),
            Duration::from_secs(2),
            Duration::from_secs(4),
        ],
    );
    assert_eq!(
        outcome.clock.slept(),
        vec![
            Duration::from_nanos(704_608_578),
            Duration::from_nanos(1_539_881_408),
            Duration::from_nanos(3_075_253_670),
        ]
    );
    drop(recorded);
    assert_eq!(outcome.adapter.connected.len(), 3);
}

#[test]
fn the_ceiling_doubles_across_failures_and_resets_for_a_proven_connection() {
    let outcome = run(
        policy(),
        RecordingAdapter::default(),
        vec![
            Connection::refused(),
            Connection::refused(),
            Connection::refused(),
            // Accepted and immediately closed, having delivered nothing. This
            // is the shape of being throttled or of an expired credential, and
            // it must not reset the sequence.
            Connection::live(vec![Read::Ended(DisconnectReason::RemoteClose)]),
            // Delivered a payload: proven, and the sequence starts over.
            Connection::live(vec![
                Read::Payload(b"a"),
                Read::Ended(DisconnectReason::RemoteClose),
            ]),
            Connection::refused(),
        ],
    );

    within_the_windows(
        &outcome.clock.slept(),
        &[
            Duration::from_secs(1),
            Duration::from_secs(2),
            Duration::from_secs(4),
            Duration::from_secs(8),
            // The reset: the ceiling back at the one a sequence opens with, so
            // this delay is drawn between the configured initial delay and
            // twice it rather than near the ceiling - and never zero. A venue
            // that closes a healthy connection on purpose - a session
            // boundary, a maintenance window - must not be reconnected against
            // instantly.
            Duration::from_secs(1),
            Duration::from_secs(2),
        ],
    );
    assert_eq!(
        outcome.clock.slept(),
        vec![
            Duration::from_nanos(704_608_578),
            Duration::from_nanos(1_539_881_408),
            Duration::from_nanos(3_075_253_670),
            Duration::from_nanos(7_047_270_727),
            // The reset, drawn from the opening window.
            Duration::from_nanos(956_535_681),
            Duration::from_nanos(1_120_891_876),
        ]
    );
}

#[test]
fn a_venue_that_delivers_one_payload_and_closes_is_retried_in_the_opening_window() {
    // The reconnect rate `run`'s rustdoc states, as a number. One delivered
    // payload is all the proof the driver asks for, so a venue that accepts,
    // delivers and closes - a session boundary, or a throttle that lets one
    // payload through - resets the sequence on every cycle and never leaves the
    // window it opens with. The ceiling therefore stays at 1s here however long
    // the venue keeps it up, and the rate to size a per-address budget against
    // is four attempts per three seconds rather than the four per three maxima
    // an outage settles at.
    let script = || {
        Connection::live(vec![
            Read::Payload(b"a"),
            Read::Ended(DisconnectReason::RemoteClose),
        ])
    };
    let outcome = run(
        policy(),
        RecordingAdapter::default(),
        (0..8).map(|_| script()).collect(),
    );

    let slept = outcome.clock.slept();
    // Eight proven connections, eight delays, every one of them drawn under the
    // opening ceiling rather than under a ceiling that doubled.
    within_the_windows(&slept, &[Duration::from_secs(1); 8]);
    assert_eq!(
        slept,
        vec![
            Duration::from_nanos(704_608_578),
            Duration::from_nanos(769_940_704),
            Duration::from_nanos(768_813_418),
            Duration::from_nanos(880_908_841),
            Duration::from_nanos(956_535_681),
            Duration::from_nanos(560_445_938),
            Duration::from_nanos(809_736_297),
            Duration::from_nanos(511_942_275),
        ]
    );
    // And the rate itself: these eight took 5.963s, against the six seconds
    // four attempts per three seconds predicts, with the window's own bounds -
    // 4s and 8s for eight draws - as the check that does not depend on a seed.
    // A sequence that climbed instead would spend more than a minute on the
    // same eight attempts.
    let waited: Duration = slept.iter().sum();
    assert!(
        waited >= Duration::from_secs(4) && waited <= Duration::from_secs(8),
        "eight retries of a venue that proves every connection took {waited:?}"
    );
}

#[test]
fn a_connection_that_delivered_and_was_then_rate_limited_does_not_reset_the_sequence() {
    // The venue has just said we are going too fast. Starting the sequence over
    // because the connection had been productive is how that becomes a ban
    // rather than a delay.
    let outcome = run(
        policy(),
        RecordingAdapter::default(),
        vec![
            Connection::live(vec![
                Read::Payload(b"a"),
                Read::Ended(DisconnectReason::RateLimit),
            ]),
            Connection::live(vec![
                Read::Payload(b"b"),
                Read::Ended(DisconnectReason::RateLimit),
            ]),
            Connection::refused(),
        ],
    );

    // The ceiling went on doubling through both rate-limited connections: a
    // reset would have put the third delay back in the opening window, 500ms
    // to 1s, rather than in the 2s to 4s window it is drawn from here.
    within_the_windows(
        &outcome.clock.slept(),
        &[
            Duration::from_secs(1),
            Duration::from_secs(2),
            Duration::from_secs(4),
        ],
    );
    assert_eq!(
        outcome.clock.slept(),
        vec![
            Duration::from_nanos(704_608_578),
            Duration::from_nanos(1_539_881_408),
            Duration::from_nanos(3_075_253_670),
        ]
    );
}

#[test]
fn two_connections_of_one_publisher_do_not_retry_in_step() {
    // The burst a venue's connection-attempt budget is spent by. Both drivers
    // are built off one clock reading, which is what a publisher starting its
    // connections in a loop produces, and both fail on the same script - so an
    // unjittered sequence has them attempt at the same instants for as long as
    // the outage lasts, which is what a per-address limit counted over a short
    // window sees as one burst of two rather than two attempts.
    let script = || {
        vec![
            Connection::refused(),
            Connection::refused(),
            Connection::refused(),
            Connection::refused(),
        ]
    };
    let primary = run_as(
        ConnectionId::new("mktdata"),
        policy(),
        RecordingAdapter::default(),
        script(),
    );
    let comparison = run_as(
        ConnectionId::new("mktdata-comparison"),
        policy(),
        RecordingAdapter::default(),
        script(),
    );

    let ceilings = [
        Duration::from_secs(1),
        Duration::from_secs(2),
        Duration::from_secs(4),
        Duration::from_secs(8),
    ];
    within_the_windows(&primary.clock.slept(), &ceilings);
    within_the_windows(&comparison.clock.slept(), &ceilings);
    // Every delay, the first one included: two connections that agreed on one
    // of them are two connections that attempted together that time, and the
    // first attempt after a drop is the one a per-address burst limit counts.
    for (step, (one, other)) in primary
        .clock
        .slept()
        .iter()
        .zip(comparison.clock.slept())
        .enumerate()
    {
        assert_ne!(
            *one, other,
            "both connections waited {one:?} before attempt {step}"
        );
    }
}

#[test]
fn what_the_adapter_wrote_on_connect_is_sent_upstream_in_order() {
    let adapter = RecordingAdapter {
        // The order is the difference between a session and a rejection, and
        // the adapter has no other way to express it.
        subscriptions: vec!["auth", "subscribe:quotes"],
        ..RecordingAdapter::default()
    };
    let outcome = run(
        policy(),
        adapter,
        vec![Connection::live(vec![Read::Ended(
            DisconnectReason::RemoteClose,
        )])],
    );

    assert_eq!(outcome.sent, vec!["auth", "subscribe:quotes"]);
    // And announced connected only after both went out.
    assert_eq!(
        outcome.observer.recorded().states.first().copied(),
        Some(("mktdata", true))
    );
}

#[test]
fn a_send_that_fails_reconnects_and_asks_the_adapter_to_subscribe_again() {
    let adapter = RecordingAdapter {
        subscriptions: vec!["subscribe:quotes"],
        ..RecordingAdapter::default()
    };
    let outcome = run(
        policy(),
        adapter,
        vec![
            Connection {
                connect: None,
                send: Some(IngressError::ended(
                    DisconnectReason::RemoteClose,
                    "closed under us",
                )),
                reads: VecDeque::new(),
            },
            Connection::live(vec![Read::Ended(DisconnectReason::RemoteClose)]),
        ],
    );

    assert_eq!(outcome.adapter.connected.len(), 2);
    assert_eq!(outcome.sent, vec!["subscribe:quotes", "subscribe:quotes"]);
    // The failed subscription never counted as a reconnect - there was no
    // established, subscribed connection to end - but the second one did.
    assert_eq!(
        outcome.observer.recorded().reconnects,
        vec![DisconnectReason::RemoteClose]
    );
}

#[test]
fn a_connect_failure_on_the_first_send_is_counted_as_one_and_not_as_a_disconnect() {
    // The revert this test exists for: count a connect failure only in the
    // `connect` branches. A transport whose connection is established by a
    // the *adapter* composed — a session protocol's logon, which is written by
    // the flush below and cannot be written in `connect`, because the adapter
    // has not been asked yet at that point — then reports a refused credential
    // into nothing at all: `Connect` carries no disconnect reason, so the
    // fall back to `remote_close` goes to the adapter, `counted = false` keeps
    // it out of `reconnects_total`, and the value itself is dropped. Every
    // series then says only that the publisher is down, and the label that
    // says *look at the credential* never moves.
    let adapter = RecordingAdapter {
        subscriptions: vec!["logon"],
        ..RecordingAdapter::default()
    };
    let outcome = run(
        policy(),
        adapter,
        vec![Connection {
            connect: None,
            send: Some(IngressError::connect(
                ConnectFailureReason::Unauthorized,
                "the venue refused the logon: 58=invalid credentials",
            )),
            reads: VecDeque::new(),
        }],
    );

    assert_eq!(
        outcome.observer.recorded().connect_failures,
        vec![ConnectFailureReason::Unauthorized],
        "the refusal reached the one series that carries a reason for a \
         connection that never came up"
    );
    // And it is not also a reconnect: nothing was established for one of the
    // four disconnect reasons to describe the ending of.
    assert!(
        outcome.observer.recorded().reconnects.is_empty(),
        "{:?}",
        outcome.observer.recorded().reconnects
    );
    // The connection was never announced up, so the gauge stays at 0 - which
    // is the alert - and the adapter is still owed its pairing.
    assert_eq!(
        outcome.observer.recorded().states,
        vec![("mktdata", false)],
        "a connection subscribed to nothing must not read as connected"
    );
    assert_eq!(
        outcome.adapter.disconnected,
        vec![(CONNECTION, DisconnectReason::RemoteClose)],
        "every on_connected is owed exactly one on_disconnected"
    );
    // And it is retried rather than fatal: a venue outside its session hours
    // refuses a logon it will accept later, and this is the transport's own
    // `Fatal` group's job rather than this one's.
    assert_eq!(outcome.adapter.connected.len(), 1);
    assert!(
        outcome.exit.to_string().contains("no more connections"),
        "the driver stopped on something other than the script running out: {}",
        outcome.exit
    );
}

#[test]
fn the_outbound_rate_limit_defers_a_send_rather_than_dropping_it() {
    let adapter = RecordingAdapter {
        subscriptions: vec!["one", "two", "three"],
        ..RecordingAdapter::default()
    };
    let outcome = run(
        Policy {
            rate_limit_per_second: 5,
            ..policy()
        },
        adapter,
        vec![Connection::live(vec![Read::Ended(
            DisconnectReason::RemoteClose,
        )])],
    );

    // All three sent, spaced at 200ms - not two dropped to stay under the
    // limit. A dropped subscription is a silently missing instrument.
    assert_eq!(outcome.sent, vec!["one", "two", "three"]);
    // The first goes at once and each of the other two waits its 200ms slot,
    // which is the spacing rather than a growing wait: the limiter measures
    // from the previous send, so three sends occupy 400ms and not 600ms.
    assert_eq!(
        outcome.clock.slept(),
        vec![
            Duration::from_millis(200),
            Duration::from_millis(200),
            // The reconnect delay after the scripted close, drawn between the
            // configured initial delay and twice it.
            Duration::from_nanos(704_608_578),
        ]
    );
    // And our own pacing is not the venue rate-limiting us: that series must
    // not move.
    assert_eq!(outcome.observer.recorded().rate_limited, 0);
}

#[test]
fn the_idle_guard_measures_time_since_the_last_payload_and_not_since_any_traffic() {
    // The failure this exists for: a venue quietly drops a subscription and
    // keeps answering keepalives. The socket is healthy, the connection gauge
    // reads 1, and no data arrives - forever, if the guard is satisfied by
    // traffic rather than by payloads.
    let outcome = run(
        Policy {
            idle_timeout: Some(Duration::from_secs(60)),
            ..policy()
        },
        RecordingAdapter::default(),
        vec![
            Connection::live(vec![
                Read::Keepalive(Duration::from_secs(20)),
                Read::Keepalive(Duration::from_secs(20)),
                Read::Keepalive(Duration::from_secs(20)),
                Read::Silence,
            ]),
            Connection::refused(),
        ],
    );

    // The budget handed to each receive is what is left of the guard, so three
    // answered keepalives spend it rather than renewing it.
    assert_eq!(
        outcome.budgets,
        vec![
            Some(Duration::from_secs(60)),
            Some(Duration::from_secs(40)),
            Some(Duration::from_secs(20)),
            Some(Duration::ZERO),
        ]
    );
    assert_eq!(
        outcome.adapter.disconnected,
        vec![(CONNECTION, DisconnectReason::Timeout)]
    );
    assert_eq!(
        outcome.observer.recorded().reconnects,
        vec![DisconnectReason::Timeout]
    );
}

#[test]
fn a_payload_renews_the_idle_budget_in_full() {
    let outcome = run(
        Policy {
            idle_timeout: Some(Duration::from_secs(60)),
            ..policy()
        },
        RecordingAdapter::default(),
        vec![
            Connection::live(vec![
                Read::Keepalive(Duration::from_secs(30)),
                Read::Payload(b"a"),
                Read::Keepalive(Duration::from_secs(30)),
                Read::Silence,
            ]),
            Connection::refused(),
        ],
    );

    assert_eq!(
        outcome.budgets,
        vec![
            Some(Duration::from_secs(60)),
            Some(Duration::from_secs(30)),
            // The payload arrived, so the whole guard is available again.
            Some(Duration::from_secs(60)),
            Some(Duration::from_secs(30)),
        ]
    );
}

#[test]
fn no_idle_timeout_means_no_budget_at_all() {
    // A transport with no guard waits indefinitely rather than being handed a
    // large number that would eventually fire and look like a venue fault.
    let outcome = run(
        policy(),
        RecordingAdapter::default(),
        vec![Connection::live(vec![
            Read::Payload(b"a"),
            Read::Ended(DisconnectReason::RemoteClose),
        ])],
    );

    assert_eq!(outcome.budgets, vec![None, None]);
}

#[test]
fn a_fatal_transport_fault_stops_the_driver_rather_than_retrying_it_forever() {
    // A publisher pointed at an endpoint that does not parse as one would
    // otherwise retry against it every thirty seconds for as long as nobody
    // looks at a dashboard.
    let outcome = run(
        policy(),
        RecordingAdapter::default(),
        vec![
            Connection {
                connect: Some(IngressError::fatal("not an endpoint")),
                send: None,
                reads: VecDeque::new(),
            },
            // Never reached.
            Connection::live(vec![Read::Payload(b"a")]),
        ],
    );

    assert!(outcome.exit.is_fatal());
    assert_eq!(outcome.connects, 0);
    assert!(
        outcome.clock.slept().is_empty(),
        "it did not back off first"
    );
}

#[test]
fn a_fatal_read_stops_the_driver_rather_than_reconnecting_into_it() {
    // The same rule on the other operation, and this is the one that had no
    // test: `Input::recv` states `IngressError::Fatal` for what a read cannot
    // get past by trying again, and the pump stops on it rather than
    // reconnecting, which is the one thing it shares with a fatal `connect`:
    // the teardown asserted below is this path's own, because the connection
    // was established. A driver that reconnected into it would reopen the
    // session for as long as nobody looks at a dashboard, with the connection
    // gauge flapping at 1 and `reconnects_total` climbing on a fault no
    // reconnect reaches.
    let outcome = run(
        policy(),
        RecordingAdapter::default(),
        vec![
            Connection::live(vec![Read::Fatal]),
            // Never reached, and reaching it is what the count below refuses: a
            // reconnect would open this one, and the run would then end on the
            // script running out rather than on the read.
            Connection::live(vec![
                Read::Payload(b"a"),
                Read::Ended(DisconnectReason::RemoteClose),
            ]),
        ],
    );

    assert!(outcome.exit.is_fatal());
    assert_eq!(outcome.connects, 1, "it reconnected into a fatal read");
    assert_eq!(
        outcome.exit.to_string(),
        "upstream connection is not usable as configured: scripted",
        "the run ended on the read and not on the script running out"
    );
    // The connection existed, so the adapter is owed its pairing and the
    // transport its release, on the way out as on any other ending.
    assert_eq!(outcome.adapter.connected.len(), 1);
    assert_eq!(outcome.adapter.disconnected.len(), 1);
    assert_eq!(outcome.shutdowns, 1);
}

#[test]
fn nothing_in_this_crate_can_report_a_duplicate() {
    // Not an aspiration: `dz_publisher_ingress_duplicates_total` exists and the
    // boundary gives an adapter no way to report the upstream's own sequence
    // number or to call a payload a repeat. Until it does, this series cannot
    // move from here, and a test saying so is how that stays visible rather
    // than being read as a driver that forgot.
    let outcome = run(
        policy(),
        RecordingAdapter::default(),
        vec![Connection::live(vec![
            Read::Payload(b"a"),
            Read::Payload(b"a"),
            Read::Ended(DisconnectReason::RemoteClose),
        ])],
    );

    assert_eq!(outcome.observer.recorded().duplicates, 0);
}

// ---------------------------------------------------------------------------
// Attributing an event to the payload that produced it
// ---------------------------------------------------------------------------
//
// The two latency families that measure from a payload's arrival —
// `dz_publisher_venue_to_recv_latency_seconds` and
// `dz_publisher_recv_to_send_latency_seconds` — need the payload's receive
// stamp at the moment an event reaches the runtime's sink. `EventSink` had no
// way to carry it, and asking the adapter to pass it through would have been a
// convention every venue had to remember, whose failure is a silent zero.
//
// So the driver states it, and every test below drives a real
// `Adapter::on_payload` through `Driver::run` rather than constructing the
// driver's wrapper: the wrapper is private, which is itself the guarantee that
// nothing but the driver can open a scope.

#[test]
fn an_event_reaches_the_sink_attributable_to_the_payload_that_produced_it() {
    let outcome = run(
        policy(),
        RecordingAdapter::default(),
        vec![Connection::live(vec![
            Read::Stamped(b"one", RECV_A),
            Read::Ended(DisconnectReason::RemoteClose),
        ])],
    );

    // The scope opened with the payload's own stamp and closed after it, and
    // the one event in between carries both halves of the venue-to-receive
    // interval.
    assert_eq!(outcome.events.scopes, vec![Some(RECV_A), None]);
    assert_eq!(outcome.events.attributed, vec![(Some(RECV_A), VENUE_TS_NS)]);

    // The observation itself, computed the way the runtime will compute it.
    let (recv, source) = outcome.events.attributed[0];
    assert_eq!(
        recv.expect("an event inside a payload scope") - source,
        250_000,
        "the venue-to-receive interval is not derivable from what the sink was given"
    );
}

#[test]
fn several_events_from_one_payload_are_every_one_attributed_to_it() {
    // A payload carrying a batch is one receive stamp and several events. The
    // scope is opened once, not once per event, so an adapter that emits ten
    // events from one payload does not pay ten times for the attribution and
    // cannot attribute the tenth to anything else.
    let outcome = run(
        policy(),
        RecordingAdapter::default(),
        vec![Connection::live(vec![
            Read::Stamped(BATCH, RECV_A),
            Read::Ended(DisconnectReason::RemoteClose),
        ])],
    );

    assert_eq!(outcome.events.events, 3);
    assert_eq!(
        outcome.events.attributed,
        vec![
            (Some(RECV_A), VENUE_TS_NS),
            (Some(RECV_A), VENUE_TS_NS + 1),
            (Some(RECV_A), VENUE_TS_NS + 2),
        ]
    );
    assert_eq!(outcome.events.scopes, vec![Some(RECV_A), None]);
}

#[test]
fn a_payload_that_produces_nothing_attributes_nothing() {
    // Emitting nothing is ordinary — a heartbeat, an acknowledgement — and the
    // scope still opens and closes around it. What must not happen is an
    // observation: no event means no latency to record, and a family that moved
    // on a keepalive would be measuring our own idle time.
    let outcome = run(
        policy(),
        RecordingAdapter::default(),
        vec![Connection::live(vec![
            Read::Stamped(SILENT, RECV_A),
            Read::Ended(DisconnectReason::RemoteClose),
        ])],
    );

    assert_eq!(outcome.events.events, 0);
    assert!(outcome.events.attributed.is_empty());
    assert_eq!(outcome.events.scopes, vec![Some(RECV_A), None]);
}

#[test]
fn two_payloads_in_a_row_do_not_cross_attribute() {
    // The failure this shape exists to make impossible: a stamp left in force
    // after its payload is over, so that the next event is measured against an
    // arrival that is not its own. Every scope is closed before the next opens.
    let outcome = run(
        policy(),
        RecordingAdapter::default(),
        vec![Connection::live(vec![
            Read::Stamped(b"one", RECV_A),
            Read::Stamped(b"two", RECV_B),
            Read::Ended(DisconnectReason::RemoteClose),
        ])],
    );

    assert_eq!(
        outcome.events.attributed,
        vec![(Some(RECV_A), VENUE_TS_NS), (Some(RECV_B), VENUE_TS_NS)]
    );
    assert_eq!(
        outcome.events.scopes,
        vec![Some(RECV_A), None, Some(RECV_B), None]
    );
}

#[test]
fn a_payload_the_adapter_could_not_read_still_closes_its_scope() {
    // The scope is closed from `Drop`, so there is no way out of the mapping
    // that leaves a stamp in force — including the path where the adapter
    // returned a parse error, which is the one an adapter reaches most often.
    let outcome = run(
        policy(),
        RecordingAdapter::default(),
        vec![Connection::live(vec![
            Read::Stamped(UNREADABLE, RECV_A),
            Read::Ended(DisconnectReason::RemoteClose),
        ])],
    );

    assert_eq!(outcome.observer.recorded().parse_errors, vec!["malformed"]);
    assert_eq!(outcome.events.scopes, vec![Some(RECV_A), None]);
    assert!(outcome.events.attributed.is_empty());
}

#[test]
fn an_adapter_cannot_state_a_receive_stamp_of_its_own() {
    // Why an adapter cannot get this wrong, stated as a test rather than as a
    // docstring. The sink an adapter holds is the driver's wrapper, and the
    // wrapper does not forward the scope report: the forged stamp reaches it
    // and stops. What the runtime's sink sees is the transport's reading and
    // nothing else.
    let outcome = run(
        policy(),
        RecordingAdapter::default(),
        vec![Connection::live(vec![
            Read::Stamped(FORGED, RECV_A),
            Read::Ended(DisconnectReason::RemoteClose),
        ])],
    );

    assert_eq!(outcome.events.attributed, vec![(Some(RECV_A), VENUE_TS_NS)]);
    assert_eq!(outcome.events.scopes, vec![Some(RECV_A), None]);
    assert!(
        !outcome.events.scopes.contains(&Some(FORGED_STAMP)),
        "an adapter's own stamp reached the runtime's sink"
    );
}

#[test]
fn the_driver_stamps_a_payload_the_transport_had_no_timestamp_for() {
    // The other half of where a stamp comes from: a transport with no kernel
    // timestamp gets the driver's own wall-clock reading, and the attribution
    // is the same reading the adapter was handed. Two sources, one value —
    // which is what stops the two families disagreeing with each other.
    let outcome = run(
        policy(),
        RecordingAdapter::default(),
        vec![Connection::live(vec![
            Read::Payload(b"one"),
            Read::Ended(DisconnectReason::RemoteClose),
        ])],
    );

    assert_eq!(outcome.events.scopes, vec![Some(WALL_NS), None]);
    assert_eq!(
        outcome.adapter.payloads,
        vec![(b"one".to_vec(), WALL_NS)],
        "the adapter and the sink were told about the same arrival"
    );
}

#[test]
fn a_book_the_adapter_stopped_trusting_reaches_the_runtime_through_the_wrapper() {
    // The sink the adapter writes into is the driver's, so every report on it
    // has to be forwarded or it is lost. This one is the one thing no other
    // layer can know, and the cost of losing it is a subscriber applying deltas
    // to a book the publisher has already given up on.
    let outcome = run(
        policy(),
        RecordingAdapter::default(),
        vec![Connection::live(vec![
            Read::Stamped(DIVERGED, RECV_A),
            Read::Ended(DisconnectReason::RemoteClose),
        ])],
    );

    assert_eq!(
        outcome.events.desynchronised,
        vec![(InstrumentRef::from_admission(0), Desync::UpstreamGap)]
    );
    // Reported from inside the payload's own scope, like every other report the
    // adapter makes about it.
    assert_eq!(outcome.events.scopes, vec![Some(RECV_A), None]);
}

#[test]
fn a_batch_boundary_stated_in_a_payload_reaches_the_runtime_after_its_events() {
    // Every inline payload's events pass through the driver's wrapper, so a
    // boundary the adapter states there is lost unless the wrapper forwards
    // it. It arrives after the batch's events and inside the payload's scope.
    let outcome = run(
        policy(),
        RecordingAdapter::default(),
        vec![Connection::live(vec![
            Read::Stamped(BATCH_CLOSED, RECV_A),
            Read::Ended(DisconnectReason::RemoteClose),
        ])],
    );

    assert_eq!(
        outcome.events.calls,
        vec![
            Call::Scope(Some(RECV_A)),
            Call::Event,
            Call::Event,
            Call::BatchBoundary(Some(BATCH_ID), BATCH_TS_NS),
            Call::Scope(None),
        ]
    );
}

#[test]
fn a_lost_book_stated_in_a_payload_reaches_the_runtime() {
    // The runtime ends the session on it, so a wrapper that dropped it would
    // leave a subscriber applying deltas to a book the venue has given up on.
    let outcome = run(
        policy(),
        RecordingAdapter::default(),
        vec![Connection::live(vec![
            Read::Stamped(BOOK_GONE, RECV_A),
            Read::Ended(DisconnectReason::RemoteClose),
        ])],
    );

    assert_eq!(
        outcome.events.calls,
        vec![
            Call::Scope(Some(RECV_A)),
            Call::BookLost(Desync::UpstreamGap),
            Call::Scope(None),
        ]
    );
}

// ---------------------------------------------------------------------------
// An upstream write that is not a connect
// ---------------------------------------------------------------------------

/// The mechanism, and the failure it exists for.
///
/// Without it an instrument admitted mid-session is never subscribed: the
/// subscription was composed at logon from the set the adapter held then, and
/// nothing reports the difference — the manifest says the instrument is
/// published and no message for it ever arrives.
///
/// The clock is advanced by a keepalive, which is what a live connection does
/// while it is holding a receive open.
#[test]
fn the_adapter_is_asked_while_the_connection_is_up() {
    let adapter = RecordingAdapter {
        outstanding: VecDeque::from(vec![vec!["subscribe:A-B"]]),
        ..RecordingAdapter::default()
    };
    let outcome = run(
        policy(),
        adapter,
        vec![Connection::live(vec![
            Read::Payload(b"a"),
            Read::Keepalive(UPSTREAM_POLL),
            Read::Ended(DisconnectReason::RemoteClose),
        ])],
    );

    assert_eq!(
        outcome.adapter.upstream_polls,
        vec![(CONNECTION, 1)],
        "asked once, on the connection it is asked about, and **after** that \
         connection had delivered a payload — which a driver asking at logon \
         cannot satisfy"
    );
    assert_eq!(
        outcome.sent,
        vec!["subscribe:A-B"],
        "and what it queued left by that connection's transport"
    );
}

/// Pacing our own writes is not the venue going quiet.
///
/// `rate_limit_per_second` makes a flush take time, and the mid-session ask is
/// the first place a flush happens *inside* the idle budget — at logon the
/// subscriptions are paced before `pump` starts measuring. Charged to the
/// guard, an adapter with a large outstanding set ends its own connection with
/// `DisconnectReason::Timeout`, which is the venue's series and the venue's
/// reconnect, for something the venue did not do.
///
/// Asserted on the budgets rather than on the disconnect reason, because the
/// reason only differs once the arithmetic has crossed the guard — the budgets
/// show the charge at the receive after the ask, whatever the guard is set to.
#[test]
fn the_time_spent_pacing_a_mid_session_write_is_not_charged_to_the_idle_guard() {
    let adapter = RecordingAdapter {
        // Three messages at five a second: the first goes at once and the other
        // two wait their 200ms slots, so the ask costs 400ms.
        outstanding: VecDeque::from(vec![vec!["one", "two", "three"]]),
        ..RecordingAdapter::default()
    };
    let outcome = run(
        Policy {
            idle_timeout: Some(Duration::from_secs(10)),
            rate_limit_per_second: 5,
            ..policy()
        },
        adapter,
        vec![Connection::live(vec![
            Read::Keepalive(UPSTREAM_POLL),
            Read::Keepalive(Duration::from_secs(1)),
            Read::Ended(DisconnectReason::RemoteClose),
        ])],
    );

    assert_eq!(
        outcome.sent,
        vec!["one", "two", "three"],
        "the ask went out, which is what makes the pacing real"
    );
    assert_eq!(
        outcome.budgets,
        vec![
            Some(Duration::from_secs(10)),
            // 5s of keepalive spent, and the 400ms of pacing handed back.
            Some(Duration::from_secs(5)),
            Some(Duration::from_secs(4)),
        ],
        "the guard measures upstream silence; the 400ms was ours"
    );
    assert_eq!(
        outcome.observer.recorded().rate_limited,
        0,
        "and our own pacing is still not the venue rate-limiting us"
    );
}

/// A connection that has delivered no payload at all is still asked.
///
/// This is the state `[ingress] idle_timeout` being absent puts the driver in,
/// and `policy()` is that default: `recv` is handed `None`, so nothing but the
/// transport ends the wait. It is also the case the ask exists for. A venue
/// that has just listed an instrument and published nothing on it yet is this
/// connection, and the reason there is no traffic to ride on may be that the
/// subscription has not gone out.
///
/// So what reaches the ask is any receive that returns, not a payload — which
/// is why `Input::recv` states liveness as an obligation on a transport rather
/// than leaving it to each one. Gate the ask on `delivered` and this fails;
/// what only this test pins is the zero beside the connection, which is the
/// assertion that a payload was never a precondition.
#[test]
fn a_connection_that_delivers_only_keepalives_is_still_asked() {
    let adapter = RecordingAdapter {
        outstanding: VecDeque::from(vec![vec!["subscribe:A-B"]]),
        ..RecordingAdapter::default()
    };
    let outcome = run(
        policy(),
        adapter,
        vec![Connection::live(vec![
            Read::Keepalive(UPSTREAM_POLL),
            Read::Ended(DisconnectReason::RemoteClose),
        ])],
    );

    assert_eq!(
        outcome.adapter.upstream_polls,
        vec![(CONNECTION, 0)],
        "asked once, and the payload count beside it is zero: a keepalive \
         proving the connection is up is the whole precondition the ask has"
    );
    assert_eq!(
        outcome.sent,
        vec!["subscribe:A-B"],
        "and what it queued left by that connection's transport"
    );
    assert_eq!(
        outcome.budgets,
        vec![None, None],
        "with no idle guard the transport is handed no budget, so the wait \
         ends when the transport says so and never when the driver does"
    );
}

/// It is not asked before the cadence, however much arrives.
///
/// Asserted as a count of calls rather than as an absence of messages, because
/// an adapter with nothing outstanding writes nothing either way — so a driver
/// asking on every receive would satisfy every other assertion in this section.
/// The cost of asking too often is not this crate's to absorb: what an adapter
/// queues reaches a venue, and nothing here can tell a subscription it has
/// already sent from a new one.
#[test]
fn the_adapter_is_not_asked_before_the_cadence() {
    let outcome = run(
        policy(),
        RecordingAdapter::default(),
        vec![Connection::live(vec![
            Read::Payload(b"a"),
            Read::Payload(b"b"),
            Read::Keepalive(UPSTREAM_POLL / 2),
            Read::Payload(b"c"),
            Read::Ended(DisconnectReason::RemoteClose),
        ])],
    );

    assert!(
        outcome.adapter.upstream_polls.is_empty(),
        "asked {} times before the cadence was due",
        outcome.adapter.upstream_polls.len()
    );
}

/// A refusal costs one counted error and no connection.
///
/// The one place this differs from `on_connected`, where the same refusal tears
/// the connection down. At logon a connection subscribed to nothing is worth
/// nothing; mid-session it is still delivering everything subscribed then, and
/// dropping it would cost those to save the one. The payload after the refusal
/// is what says the connection survived.
#[test]
fn a_refusal_mid_session_is_counted_and_the_connection_survives() {
    let adapter = RecordingAdapter {
        upstream_results: VecDeque::from(vec![Err(AdapterError::NotReady {
            detail: "the session has not authenticated",
        })]),
        ..RecordingAdapter::default()
    };
    let outcome = run(
        policy(),
        adapter,
        vec![Connection::live(vec![
            Read::Keepalive(UPSTREAM_POLL),
            Read::Payload(b"after-the-refusal"),
            Read::Ended(DisconnectReason::RemoteClose),
        ])],
    );

    assert_eq!(outcome.observer.recorded().adapter_errors, 1);
    assert_eq!(
        outcome.adapter.payloads.len(),
        1,
        "the connection carried on delivering after the refusal"
    );
    assert_eq!(outcome.connects, 1, "and was not reconnected");
}

/// A send that fails ends the connection, and the reconnect writes the whole
/// set again.
///
/// Which is why nothing has to be reconciled: the repair for a failed
/// mid-session write is the path that already exists. `subscriptions` is empty
/// so that the scripted `send` failure lands on the mid-session write and not
/// on a logon.
#[test]
fn a_failed_mid_session_send_ends_the_connection_and_the_reconnect_subscribes_again() {
    let adapter = RecordingAdapter {
        outstanding: VecDeque::from(vec![vec!["subscribe:A-B"]]),
        ..RecordingAdapter::default()
    };
    let mut failing = Connection::live(vec![
        Read::Keepalive(UPSTREAM_POLL),
        Read::Payload(b"never-reached"),
    ]);
    failing.send = Some(IngressError::ended(
        DisconnectReason::RemoteClose,
        "the session went away mid-write",
    ));
    let outcome = run(
        policy(),
        adapter,
        vec![
            failing,
            Connection::live(vec![Read::Ended(DisconnectReason::RemoteClose)]),
        ],
    );

    assert_eq!(
        outcome.adapter.payloads.len(),
        0,
        "the read after the failed write never happened"
    );
    assert_eq!(
        outcome.adapter.connected.len(),
        2,
        "the second connection re-ran `on_connected`"
    );
}

#[test]
fn a_fatal_mid_session_write_stops_the_driver_rather_than_reconnecting_into_it() {
    // `Input::send` states `IngressError::Fatal` for a message this transport
    // cannot carry at all, which is the adapter or the document to correct
    // rather than anything a reconnect reaches. So the write that reports it
    // stops the driver, and the reconnect that a *failed* write earns is the
    // one thing it does not get: the same body would be composed again on the
    // next session, and refused again.
    let adapter = RecordingAdapter {
        outstanding: VecDeque::from(vec![vec!["subscribe:A-B"]]),
        ..RecordingAdapter::default()
    };
    let mut refusing = Connection::live(vec![
        Read::Keepalive(UPSTREAM_POLL),
        Read::Payload(b"never-reached"),
    ]);
    refusing.send = Some(IngressError::fatal("this transport cannot carry that"));
    let outcome = run(
        policy(),
        adapter,
        vec![
            refusing,
            // Never reached: opening it is what a reconnect would do.
            Connection::live(vec![Read::Ended(DisconnectReason::RemoteClose)]),
        ],
    );

    assert!(outcome.exit.is_fatal());
    assert_eq!(outcome.connects, 1, "it reconnected into a fatal write");
    assert_eq!(
        outcome.exit.to_string(),
        "upstream connection is not usable as configured: this transport cannot carry that",
        "the run ended on the write and not on the script running out"
    );
    assert_eq!(outcome.adapter.connected.len(), 1);
    assert_eq!(outcome.adapter.disconnected.len(), 1, "the pairing holds");
}

#[test]
fn a_fatal_logon_write_stops_the_driver_rather_than_reconnecting_into_it() {
    // The same refusal on the write `on_connected` composes, which is the one
    // an adapter is most likely to get wrong: a body missing what the protocol
    // requires of it is refused on every session the driver could open, so a
    // driver that backed off and logged on again would compose it for as long
    // as nobody looks at a dashboard.
    let adapter = RecordingAdapter {
        subscriptions: vec!["subscribe:A-B"],
        ..RecordingAdapter::default()
    };
    let mut refusing = Connection::live(vec![Read::Payload(b"never-reached")]);
    refusing.send = Some(IngressError::fatal("this logon is not one"));
    let outcome = run(
        policy(),
        adapter,
        vec![
            refusing,
            // Never reached, for the same reason.
            Connection::live(vec![Read::Ended(DisconnectReason::RemoteClose)]),
        ],
    );

    assert!(outcome.exit.is_fatal());
    assert_eq!(
        outcome.connects, 1,
        "it logged on again after a fatal write"
    );
    assert_eq!(
        outcome.exit.to_string(),
        "upstream connection is not usable as configured: this logon is not one",
        "the run ended on the logon write and not on the script running out"
    );
    // Announced up only after the logon went out, so this connection never
    // reached the gauge at 1.
    assert!(
        outcome
            .observer
            .recorded()
            .states
            .iter()
            .all(|(_, up)| !*up),
        "a connection whose logon was refused was never announced as up"
    );
}

/// What the adapter queues mid-session pays the same rate limit as a logon.
///
/// The limiter is what protects a venue from an adapter that is wrong about
/// what is outstanding, so a mid-session write that bypassed it would be the
/// one write nothing paces.
#[test]
fn a_mid_session_write_is_paced_like_a_subscription_at_logon() {
    let adapter = RecordingAdapter {
        outstanding: VecDeque::from(vec![vec!["one", "two"]]),
        ..RecordingAdapter::default()
    };
    let outcome = run(
        Policy {
            rate_limit_per_second: 5,
            ..policy()
        },
        adapter,
        vec![Connection::live(vec![
            Read::Keepalive(UPSTREAM_POLL),
            Read::Ended(DisconnectReason::RemoteClose),
        ])],
    );

    assert_eq!(outcome.sent, vec!["one", "two"]);
    assert!(
        outcome.clock.slept().contains(&Duration::from_millis(200)),
        "the second message waited its slot: {:?}",
        outcome.clock.slept()
    );
}

#[test]
fn a_driver_handed_a_sink_that_is_send_is_a_future_that_is_send() {
    // What a runtime that drives each connection on a worker thread needs, and
    // a compile-time property: this test fails by not building. The observer
    // is `Sync`, the clock is, and every other field the future holds across
    // an await is `Send`, so the sink is what decides.
    fn spawnable<F: Future + Send>(future: F) -> F {
        future
    }
    let clock = TestClock::new();
    let observer = TestObserver::default();
    let mut input = ScriptedInput::new(
        CONNECTION,
        Arc::clone(&clock),
        vec![Connection::live(vec![
            Read::Payload(b"one"),
            Read::Ended(DisconnectReason::RemoteClose),
        ])],
    );
    let mut adapter = RecordingAdapter::default();
    let mut events = RecordingEvents::default();
    {
        let mut driver = Driver::new(
            &mut input,
            &mut adapter,
            clock.as_ref(),
            &observer,
            policy(),
        );
        let _ = block_on(spawnable(driver.run(&mut events)));
    }
    assert_eq!(adapter.payloads, vec![(b"one".to_vec(), WALL_NS)]);

    // And a sink behind `dyn`, which is what an inline runtime hands in, is
    // still accepted.
    let mut adapter = RecordingAdapter::default();
    let mut input = ScriptedInput::new(CONNECTION, Arc::clone(&clock), vec![]);
    let mut driver = Driver::new(
        &mut input,
        &mut adapter,
        clock.as_ref(),
        &observer,
        policy(),
    );
    let sink: &mut dyn EventSink = &mut events;
    let _ = block_on(driver.run(sink));
}

// ---------------------------------------------------------------------------
// The turn
// ---------------------------------------------------------------------------

/// An adapter each of whose payloads costs a stated amount of the test
/// clock's time, and which counts what it was handed where the test can read
/// it while the driver still holds the adapter.
struct Costly {
    clock: Arc<TestClock>,
    cost: Duration,
    /// What each `poll_upstream` costs. It queues nothing.
    upstream_cost: Duration,
    handled: Arc<AtomicUsize>,
}

impl Adapter for Costly {
    fn message_types(&self) -> &[&'static str] {
        &["quote"]
    }

    fn poll_listings(&mut self, _out: &mut dyn ListingSink) {}

    fn on_payload(
        &mut self,
        _payload: &Payload<'_>,
        _out: &mut dyn EventSink,
    ) -> Result<(), ParseError> {
        self.handled.fetch_add(1, Ordering::SeqCst);
        self.clock.advance(self.cost);
        Ok(())
    }

    fn poll_upstream(
        &mut self,
        _conn: ConnectionId,
        _out: &mut dyn UpstreamSink,
    ) -> Result<(), AdapterError> {
        self.clock.advance(self.upstream_cost);
        Ok(())
    }
}

/// How many payloads each poll of `run` handled, over a connection of
/// `payloads` payloads that are all ready, each costing `cost`. The last entry
/// is the poll that returned `Ready`.
fn turns(cost: Duration, payloads: usize) -> Vec<usize> {
    polls(cost, (0..payloads).map(|_| Read::Payload(b"one")).collect())
}

/// How many payloads each poll of `run` handled, over a connection that reads
/// `reads` and then fails for good, each payload costing `cost`. The last
/// entry is the poll that returned `Ready`.
///
/// Polled by hand rather than through [`block_on`], so each `Pending` is seen
/// and checked to be one that exactly one wake answers: the driver's own at
/// the end of a turn, or the transport's.
fn polls(cost: Duration, reads: Vec<Read>) -> Vec<usize> {
    polls_with(cost, Duration::ZERO, reads)
}

/// [`polls`], with each `poll_upstream` costing `upstream_cost`.
fn polls_with(cost: Duration, upstream_cost: Duration, mut reads: Vec<Read>) -> Vec<usize> {
    let clock = TestClock::new();
    let observer = TestObserver::default();
    reads.push(Read::Fatal);
    let mut input = ScriptedInput::new(
        CONNECTION,
        Arc::clone(&clock),
        vec![Connection::live(reads)],
    );
    let handled = Arc::new(AtomicUsize::new(0));
    let mut adapter = Costly {
        clock: Arc::clone(&clock),
        cost,
        upstream_cost,
        handled: Arc::clone(&handled),
    };
    let mut events = RecordingEvents::default();
    let mut driver = Driver::new(
        &mut input,
        &mut adapter,
        clock.as_ref(),
        &observer,
        policy(),
    );
    let wakes = Arc::new(Wakes::default());
    let waker = Waker::from(Arc::clone(&wakes));
    let mut context = Context::from_waker(&waker);
    let mut run = std::pin::pin!(driver.run(&mut events));
    let mut turns = Vec::new();
    let mut seen = 0;
    loop {
        let before = wakes.count();
        let polled = run.as_mut().poll(&mut context);
        let now = handled.load(Ordering::SeqCst);
        turns.push(now - seen);
        seen = now;
        match polled {
            Poll::Ready(_) => return turns,
            Poll::Pending => assert_eq!(
                wakes.count(),
                before + 1,
                "a poll returned `Pending` with no wake to answer it, which no executor would \
                 poll again, or with a second wake that polls for nothing"
            ),
        }
    }
}

#[test]
fn an_input_that_stays_ready_ends_its_turn_on_the_clock_and_on_the_count() {
    // (a) Each payload costs 200 µs of the driver's clock, so the turn ends on
    // the clock: after five payloads, one millisecond, every time.
    let cost = Duration::from_micros(200);
    let on_the_clock = turns(cost, 1_000);
    let per_turn = usize::try_from(TURN_BUDGET.as_nanos() / cost.as_nanos()).expect("small");
    assert_eq!(per_turn, 5);
    let (last, ended) = on_the_clock.split_last().expect("at least one poll");
    assert!(
        ended.iter().all(|&handled| handled == per_turn),
        "every turn should end after {per_turn} payloads: {on_the_clock:?}"
    );
    assert_eq!(ended.len() * per_turn + last, 1_000);

    // (b) A clock that never moves, as every test clock here: the turn ends on
    // the count instead.
    let on_the_count = turns(Duration::ZERO, 1_000);
    let (last, ended) = on_the_count.split_last().expect("at least one poll");
    assert_eq!(
        ended,
        vec![TURN_PAYLOADS; 1_000 / TURN_PAYLOADS],
        "every turn should end after {TURN_PAYLOADS} payloads"
    );
    assert_eq!(*last, 1_000 % TURN_PAYLOADS);
}

#[test]
fn keepalives_that_stay_ready_end_the_turn_on_the_count() {
    // A transport that answers a keepalive every time it is polled, on a
    // clock that never moves. Only the count can end these turns, so it has
    // to count keepalives as well as payloads, or the driver holds the task
    // for all thousand.
    let reads = (0..1_000)
        .map(|_| Read::Keepalive(Duration::ZERO))
        .collect();
    let polled = polls(Duration::ZERO, reads);
    assert_eq!(
        polled.len(),
        1_000 / TURN_PAYLOADS + 1,
        "a yield every {TURN_PAYLOADS} keepalives, then the poll that ends: {polled:?}"
    );
}

#[test]
fn a_transport_that_yields_on_its_own_hands_the_task_back_every_time() {
    // A transport that yields as the file tail does: it wakes itself and
    // returns `Pending` once, then has the next payload ready. Every one of
    // those yields must reach the caller of `run`, because in the inline model
    // the caller is the loop that checks the tick. A driver that answered the
    // `Pending` by polling the receive again would see `Ready` at once and
    // keep the task for all ten payloads, and it would also start a new turn
    // each time, so its own turn budget would never end one either.
    let reads = (0..10)
        .map(|_| Read::NotYet(Box::new(Read::Payload(b"one"))))
        .collect();
    let handled = polls(Duration::ZERO, reads);
    let (last, yielded) = handled.split_last().expect("at least one poll");
    assert_eq!(
        yielded.len(),
        10,
        "one `Pending` to the caller per transport yield: {handled:?}"
    );
    assert_eq!(
        yielded.iter().sum::<usize>() + last,
        10,
        "and every payload still arrives"
    );
}

#[test]
fn a_turn_after_a_yield_counts_the_receive_that_answered() {
    // The transport yields, then its next receive costs 3 ms of the driver's
    // clock before it hands over a payload: a long file read. That read is
    // work inside the turn, so the turn is spent by the time its payload is
    // handled and the driver yields after that one payload. A turn started
    // after the receive would hand over ten more 100 µs payloads first, 4 ms
    // in one poll of the task.
    let cost = Duration::from_micros(100);
    let mut reads = vec![Read::NotYet(Box::new(Read::Costs(
        Duration::from_millis(3),
        Box::new(Read::Payload(b"one")),
    )))];
    reads.extend((0..20).map(|_| Read::Payload(b"one")));
    let handled = polls(cost, reads);
    assert_eq!(
        handled[..3],
        [0, 1, 10],
        "the yield, then a turn of the slow receive alone, then a full turn: {handled:?}"
    );
}

#[test]
fn a_turn_counts_the_upstream_ask_it_ran() {
    // A keepalive just short of `UPSTREAM_POLL` ends a turn on its own. The
    // next turn's first payload takes the connection past `UPSTREAM_POLL`, so
    // the adapter is asked for its upstream writes, and the ask costs 2 ms.
    // That spends the turn, so the driver yields after the one payload rather
    // than handing over a second on a reading taken before the ask.
    let cost = Duration::from_micros(400);
    let mut reads = vec![Read::Keepalive(UPSTREAM_POLL - Duration::from_micros(200))];
    reads.extend((0..10).map(|_| Read::Payload(b"one")));
    let handled = polls_with(cost, Duration::from_millis(2), reads);
    assert_eq!(
        handled[..3],
        [0, 1, 3],
        "the keepalive's turn, the asking turn, then a full turn: {handled:?}"
    );
}
