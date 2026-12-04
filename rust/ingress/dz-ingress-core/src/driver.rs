//! Where the two halves meet: an [`Input`] driving an
//! [`Adapter`](dz_adapter_core::Adapter).
//!
//! Everything in this module exists so that the boundary can be what it is. The
//! adapter is synchronous, allocation-free on its hot path, and a pure function
//! of its bytes and its own state — which is what lets a venue's mapping be
//! re-run offline over an archive and tested against a committed payload with
//! no network. None of that is free: something has to hold the socket, decide
//! when to reconnect, buffer what the adapter wants sent so that a synchronous
//! sink can be written to and an asynchronous socket written from, and notice
//! that nothing has arrived for a minute. This is that something, once, for
//! every venue.

use std::task::Poll;
use std::time::Duration;

use dz_adapter_core::{
    Adapter, ConnectionId, Desync, DisconnectReason, Event, EventSink, InstrumentRef, Payload,
    UpstreamSink,
};

use crate::backoff::Backoff;
use crate::clock::Clock;
use crate::config::Policy;
use crate::error::IngressError;
use crate::input::{Input, Received, UpstreamMessage};
use crate::limit::RateLimiter;
use crate::observer::IngressObserver;

/// What the adapter asked to be sent upstream, held until it can be.
///
/// # Why this exists at all
///
/// [`UpstreamSink`] is synchronous and sending is not. That mismatch is not an
/// oversight in the boundary; it is the boundary. An adapter that could await a
/// send would need a runtime, and a trait with an `async fn` on it pins every
/// venue to one runtime version and makes the offline replay impossible. So the
/// adapter writes what it wants sent into this, and the driver sends it
/// afterwards — the adapter says *what*, the driver owns *when*.
///
/// Allocating here is allowed for the same reason it is forbidden in
/// `on_payload`: this is built once per *ask* — at logon, and once every
/// [`UPSTREAM_POLL`] on a connection that is up — and a subscription message is
/// a `String` the adapter built anyway. A queue per ask rather than one carried
/// across them, because a message the adapter queued and a flush failed to send
/// belongs to a connection that is now gone.
#[derive(Debug, Default)]
pub struct UpstreamQueue {
    messages: Vec<Queued>,
}

/// How often a driver asks an adapter whether it has anything outstanding to
/// send on a connection that is already open.
///
/// # Why it is a constant, and why it is not the runtime's listing poll
///
/// A constant for the reason the runtime's own poll is one: no design names a
/// key for it, and a key would be a value an operator could set wrong for no
/// benefit. It bounds one thing — how long a newly admitted instrument waits
/// for its subscription — and five seconds against a venue that lists in
/// mid-session batches is nothing.
///
/// It is deliberately **slower** than the listing poll, which runs every
/// second. That one is affordable by construction: re-offering a listing is a
/// hash lookup against a set the runtime owns, and a poll that changes nothing
/// writes nothing. This one is not. What an adapter queues here reaches a
/// venue, and nothing in this crate can tell a subscription it has already sent
/// from a new one — so the cadence is also the blast radius of an adapter that
/// is wrong about what is outstanding.
///
/// # What it does not do
///
/// It does not fire on a silent connection. The driver asks after a receive
/// returns, so an adapter is asked while the connection has something to say —
/// a payload or a keepalive — and a connection with no traffic at all is the
/// idle guard's business rather than this one's. That is the cost of not
/// bounding the receive budget by this cadence: doing so would make an elapsed
/// budget mean two things, and `Received::Idle` means exactly one.
///
/// # It is a floor, and the transport is what makes it a bound
///
/// `recv` is handed `None` whenever `[ingress] idle_timeout` is absent, which
/// is its default, so on a connection carrying no payloads nothing but the
/// transport ends the wait. That is not a corner: a venue that has just listed
/// an instrument and published nothing on it yet is exactly such a connection,
/// and it is the one this ask exists for — the reason there is no traffic to
/// ride on may be that the subscription has not gone out.
///
/// What bounds it is that a transport is expected to surface its own liveness,
/// which [`Input::recv`](crate::Input::recv) states as an obligation rather
/// than leaving to each implementation to decide. `dz-ingress-websocket` meets
/// it by pinging on its own clock and returning [`Received::Liveness`] for the
/// pong, so the interval between asks on a silent connection is that
/// transport's `DEFAULT_PING_INTERVAL` and not this constant. A transport that
/// neither delivers nor says it is alive, with no idle guard configured, is
/// never asked at all — a property of that transport, and the reason the
/// obligation is written down where an implementor reads it.
pub const UPSTREAM_POLL: Duration = Duration::from_secs(5);

/// The longest one driver handles payloads that were ready without waiting
/// before it lets the rest of its task run.
///
/// # Why a driver yields at all
///
/// A driver whose receive is ready on its first poll handles the payload and
/// receives again, and never returns `Pending`. A socket rarely stays ready
/// for long; a file the publisher is behind on stays ready until it catches
/// up. In the inline model every driver and the tick are polled from one task,
/// so while one driver drains a backlog nothing else in that task runs: no
/// heartbeat, no manifest, no snapshot, and no payload from another input. So
/// a driver ends its turn after this much steady time, or after
/// [`TURN_PAYLOADS`] answers from its receive, whichever comes first, wakes
/// itself and returns `Pending` once.
///
/// # The bound it gives, and why this value
///
/// A runtime that checks its tick before every driver's turn starts the tick
/// body within this budget plus one step of the moment it is due, however many
/// inputs are ready. The step is the one that crossed the budget: one receive
/// and the `on_payload` call for what it returned, and the adapter's upstream
/// ask and its writes when one fell due, once per [`UPSTREAM_POLL`]. One
/// millisecond is a tenth of the runtime's 10 ms tick, so a backlog moves the
/// tick's start by at most about a tenth of its period. What the backlog pays
/// for that is the tick bodies that now run between its turns, and a yield
/// per turn: a task wake and one pass of the runtime's loop, a few
/// microseconds.
///
/// The check reads the steady clock the driver already reads after every
/// payload, and runs only between payloads: no step is cut short, so a step
/// that costs more than this costs what it costs. The bound is only as tight
/// as the longest step, and a transport whose one receive can run long, such
/// as a file read, yields on its own rather than make the step long.
pub const TURN_BUDGET: Duration = Duration::from_millis(1);

/// The most answers one driver takes from its receive in a turn, whatever the
/// clock says.
///
/// A payload and a [`Received::Liveness`] both count, since either can keep
/// a receive ready. It binds only when answers are cheap: at about a
/// microsecond each, 256 take a quarter of [`TURN_BUDGET`]. Its job is a turn
/// that ends where the clock does not move between answers, which is every
/// test clock in this workspace. A count alone would bound nothing in time,
/// because the cost of one payload is the adapter's: one line of a file can
/// carry thousands of rows.
pub const TURN_PAYLOADS: usize = 256;

/// `Pending` once, then `Ready`.
///
/// How a driver hands the task back. Hand-rolled rather than
/// `tokio::task::yield_now` because this crate names no runtime in its default
/// build (see [`crate::clock`]), and a self-wake behaves the same under any
/// executor.
struct YieldOnce {
    yielded: bool,
    /// Whether the yield wakes its own waker. See the two constructors.
    wake: bool,
}

impl YieldOnce {
    /// Ends a turn while the input is still ready. Nothing else will wake the
    /// task, so the yield wakes it itself.
    fn ending_a_turn() -> Self {
        Self {
            yielded: false,
            wake: true,
        }
    }

    /// Hands back a receive whose first poll returned `Pending`. That poll
    /// already arranged the wake, so this one adds none: a second wake would
    /// poll an idle input again for nothing.
    fn waiting_on_the_input() -> Self {
        Self {
            yielded: false,
            wake: false,
        }
    }
}

impl std::future::Future for YieldOnce {
    type Output = ();

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<Self::Output> {
        if std::mem::replace(&mut self.yielded, true) {
            Poll::Ready(())
        } else {
            if self.wake {
                cx.waker().wake_by_ref();
            }
            Poll::Pending
        }
    }
}

/// One queued message, owned, because the adapter's borrow of it ended when
/// `on_connected` returned.
#[derive(Debug)]
enum Queued {
    Text(String),
    Binary(Vec<u8>),
}

impl UpstreamQueue {
    /// An empty queue.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            messages: Vec::new(),
        }
    }

    /// The queued messages, in the order the adapter wrote them.
    ///
    /// **The order is a guarantee, not an artefact.** An adapter that
    /// authenticates and then subscribes has written two messages whose order is
    /// the difference between a session and a rejection, and it has no other way
    /// to express that ordering.
    pub fn messages(&self) -> impl Iterator<Item = UpstreamMessage<'_>> + '_ {
        self.messages.iter().map(|queued| match queued {
            Queued::Text(text) => UpstreamMessage::Text(text),
            Queued::Binary(bytes) => UpstreamMessage::Binary(bytes),
        })
    }

    /// How many messages are queued.
    #[must_use]
    pub fn len(&self) -> usize {
        self.messages.len()
    }

    /// Whether the adapter wrote nothing.
    ///
    /// Ordinary and not an error: a transport with no connection has nothing to
    /// say after one, and an adapter reading a local directory is a shape one
    /// publisher already runs. An adapter that *does* connect and writes
    /// nothing subscribes to nothing — which the idle guard catches, since no
    /// signature here could.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.messages.is_empty()
    }

    /// Forget everything queued.
    pub fn clear(&mut self) {
        self.messages.clear();
    }
}

impl UpstreamSink for UpstreamQueue {
    fn send_text(&mut self, text: &str) {
        self.messages.push(Queued::Text(text.to_string()));
    }

    fn send_binary(&mut self, bytes: &[u8]) {
        self.messages.push(Queued::Binary(bytes.to_vec()));
    }
}

/// The event sink the adapter is handed for **one** payload, wrapping the
/// runtime's.
///
/// Two jobs, and both are things only the layer holding the payload can do.
///
/// `dz_publisher_ingress_messages_total` is recorded from here rather than by
/// the adapter, which is what the boundary's docstring promises: an adapter
/// gets the series by naming its message type, not by constructing a metric.
/// Counting it here also puts it in the one place that knows which connection
/// delivered it.
///
/// And the payload's own receive stamp is stated on the runtime's sink for
/// exactly as long as this exists — opened by [`open`](Self::open) before the
/// adapter is handed anything, closed by [`Drop`] when the mapping is over,
/// whether it returned, failed to parse, or unwound. That is the whole
/// mechanism behind `EventSink::payload_scope`, and it is what lets a runtime
/// measure `dz_publisher_venue_to_recv_latency_seconds` and
/// `dz_publisher_recv_to_send_latency_seconds` from an event it was handed. The
/// adapter passes nothing through and cannot forget to: it is not asked.
///
/// **An adapter cannot state a receive stamp of its own**, either. The scope
/// method is deliberately *not* forwarded, so a `payload_scope` call arriving
/// from the adapter — this is the sink it holds — reaches this wrapper and stops
/// here. Attribution is the driver's reading of its own clock, or the
/// transport's, and there is no path by which an adapter's guess can be
/// recorded as one.
struct PayloadSink<'a, E: EventSink + ?Sized> {
    inner: &'a mut E,
    observer: &'a dyn IngressObserver,
    connection: &'static str,
}

impl<'a, E: EventSink + ?Sized> PayloadSink<'a, E> {
    /// Open the scope for one payload and hand back the sink for it.
    ///
    /// The stamp is stated *before* the adapter can write anything, so the
    /// first event of the payload is as attributable as the last.
    fn open(
        inner: &'a mut E,
        observer: &'a dyn IngressObserver,
        connection: &'static str,
        recv_ts_ns: u64,
    ) -> Self {
        inner.payload_scope(Some(recv_ts_ns));
        Self {
            inner,
            observer,
            connection,
        }
    }
}

impl<E: EventSink + ?Sized> Drop for PayloadSink<'_, E> {
    /// Close the scope.
    ///
    /// In `Drop` rather than at the end of the driver's own block so that there
    /// is no path out of the mapping that leaves the stamp in force: an adapter
    /// that returned a parse error, or panicked and unwound through here, must
    /// not leave the next event the runtime sees — from a tick, or from the
    /// snapshot rotation — attributed to a payload that is over.
    fn drop(&mut self) {
        self.inner.payload_scope(None);
    }
}

impl<E: EventSink + ?Sized> EventSink for PayloadSink<'_, E> {
    fn upstream_message(&mut self, message_type: &'static str) {
        self.observer.message(message_type, self.connection);
        self.inner.upstream_message(message_type);
    }

    fn event(&mut self, event: Event<'_>) {
        self.inner.event(event);
    }

    /// Forwarded, because every inline payload's events pass through here: a
    /// boundary an adapter states in `on_payload` that stopped here would
    /// leave the batch with no atomicity mark on the wire, and on
    /// market-by-price a batching publisher must send one.
    fn batch_boundary(&mut self, batch_id: Option<u64>, batch_ts_ns: u64) {
        self.inner.batch_boundary(batch_id, batch_ts_ns);
    }

    /// Forwarded, because the runtime's recovery depends on it: the adapter is
    /// the only layer that can tell its own book has stopped being right, and a
    /// wrapper that swallowed the report would leave a subscriber applying
    /// deltas to a book the publisher already knows is diverged.
    fn desynchronised(&mut self, instrument: InstrumentRef, reason: Desync) {
        self.inner.desynchronised(instrument, reason);
    }

    /// Forwarded, for the reason `desynchronised` is: only the adapter knows
    /// its whole book is gone, and the runtime ends the session on it.
    fn book_lost(&mut self, reason: Desync) {
        self.inner.book_lost(reason);
    }

    /// **Not forwarded, and that is the mechanism.** The receive stamp is the
    /// driver's to state — see this type's own note. An adapter calling this
    /// reaches here and no further.
    fn payload_scope(&mut self, _recv_ts_ns: Option<u64>) {}

    /// Not forwarded: only the driver knows the input is empty.
    fn drained(&mut self) {}
}

/// How one pass through connect, subscribe and receive ended.
enum Cycle {
    /// The connection did its job. The delay sequence starts over.
    Proven,
    /// Try again, further along the delay sequence.
    Retry,
    /// Retrying cannot help.
    Fatal(IngressError),
}

/// Why the receive loop stopped.
enum Stop {
    Reason(DisconnectReason),
    Fatal(IngressError),
}

/// Runs an [`Input`] against an [`Adapter`], forever.
///
/// # The two pairings it guarantees
///
/// **Every `on_connected` is followed by exactly one `on_disconnected`**, for
/// the same [`ConnectionId`], including when `on_connected` itself failed and
/// including on the way out through a fatal error. An adapter can therefore
/// reset **that connection's** state in `on_disconnected` rather than
/// defensively at the top of `on_connected` as well — and an adapter tracking
/// the upstream's own sequence numbering has to reset it somewhere, or the first
/// payload of the new connection is read as a gap.
///
/// **That reset is keyed by `conn`, and not unconditional.** One driver runs per
/// source and every one of them hands its events to *one* adapter object, so
/// this method is called once per connection ending and not once per adapter.
/// An adapter that clears "the" cursor here is correct with one source and wrong
/// with two, silently: a comparison connection flaps, the primary's cursor is
/// cleared, and the primary's next payload is read as a discontinuity — which an
/// adapter that answers discontinuities with a reset turns into an
/// `InstrumentReset` and a recovery snapshot on the live wire, from a connection
/// that publishes nothing. See
/// [`Adapter::on_disconnected`](dz_adapter_core::Adapter::on_disconnected),
/// which states the obligation.
///
/// **`on_connected` runs on every successful connect, reconnects included.**
/// This is the whole reason that method exists. A venue's subscriptions live on
/// its session, not on ours, so a reconnect that does not re-subscribe produces
/// a publisher with an open socket, a healthy-looking connection gauge, and no
/// data.
///
/// # What it decides, with the reason in each case
///
/// - **`connection_state` goes to 1 after the subscriptions are sent**, not
///   when the socket came up. A connection subscribed to nothing is not one an
///   alert should call healthy.
/// - **`reconnects_total` counts only an established, subscribed connection
///   ending.** A connect attempt that never succeeded has no reason in that
///   label set — see [`IngressError::Connect`], which carries a taxonomy of
///   its own that `connect_failures_total` counts by instead.
/// - **`connect_failures_total` counts a connect failure wherever the
///   transport surfaces it**, which is `connect` and the first flush of what
///   the adapter wrote. Both are one connect attempt: the logon on a session
///   transport is the adapter's, so it is written by that flush, and a venue
///   that refuses a credential refuses it there. Counted only until the
///   subscriptions have gone out, because after that the connection is
///   established and a transport claiming otherwise is a transport with a bug
///   rather than an outage to file under a reason.
/// - **A parse error ends the payload and nothing else.** It is counted, the
///   payload is dropped, the connection stays up, and it is never retried. The
///   boundary's rustdoc states that contract; this is where it is kept. Retrying
///   a payload an adapter has already rejected can only produce the same
///   rejection, and dropping the connection over one bad message hands a venue
///   the ability to darken a feed with a typo.
/// - **The delay sequence resets only for a connection that delivered a
///   payload.** A venue that accepts a socket and closes it — the usual shape of
///   being throttled, or of an expired credential — would otherwise be
///   reconnected against in the opening window indefinitely. And a connection
///   that ended in `rate_limit` never resets, however much it delivered: the
///   venue has just said we are going too fast, and starting the sequence over
///   is how that becomes a ban.
/// - **The idle guard measures time since the last payload**, not since the
///   last anything. See [`Received::Liveness`].
/// - **Every event the adapter emits is attributable to the payload that
///   produced it**, and nothing else is. The driver states the payload's
///   receive stamp on the runtime's sink through
///   [`EventSink::payload_scope`](dz_adapter_core::EventSink::payload_scope)
///   around the `on_payload` call and withdraws it afterwards, because it holds
///   the stamp and the adapter is not asked to carry one. See [`PayloadSink`].
/// - **A turn ends after [`TURN_BUDGET`] or [`TURN_PAYLOADS`], and the driver
///   yields.** While its input stays ready, [`run`](Self::run)'s future
///   returns `Pending` having woken itself, then carries on when polled
///   again. Without it, an input that stays ready holds the whole task, and in
///   the inline model the tick that sends heartbeats and snapshots runs in
///   that task. The turn starts again whenever a receive's first poll returns
///   `Pending`, because the driver then returns that `Pending` to its caller
///   before it polls the receive again, so the task has run. It starts from
///   the poll of the receive that answers, so that poll's own work is in the
///   turn. An executor driving this must poll again after a self-wake, as any
///   executor does.
pub struct Driver<'a> {
    input: &'a mut dyn Input,
    adapter: &'a mut dyn Adapter,
    clock: &'a dyn Clock,
    observer: &'a dyn IngressObserver,
    policy: Policy,
    backoff: Backoff,
    limiter: RateLimiter,
}

impl<'a> Driver<'a> {
    /// A driver for one connection and one adapter.
    ///
    /// The clock and the observer are shared references because a runtime
    /// driving several connections holds one of each: a publisher taking
    /// first-copy-wins from two upstreams has two drivers, two `Input`s, and one
    /// registry.
    ///
    /// **The delay sequence is seeded here, from the clock and the
    /// connection's name.** Two drivers in one publisher are built in the same
    /// loop off the same clock, so it is the name that separates their retries
    /// — see [`Backoff::seed`], and [`Backoff`] for why two connections
    /// retrying in step is the failure being avoided.
    pub fn new(
        input: &'a mut dyn Input,
        adapter: &'a mut dyn Adapter,
        clock: &'a dyn Clock,
        observer: &'a dyn IngressObserver,
        policy: Policy,
    ) -> Self {
        let seed = Backoff::seed(clock.wall_ns(), input.connection().as_str());
        Self {
            input,
            adapter,
            clock,
            observer,
            policy,
            backoff: Backoff::new(policy.backoff, seed),
            limiter: RateLimiter::new(policy.rate_limit_per_second),
        }
    }

    /// Connect, subscribe, receive, reconnect — until something retrying cannot
    /// fix.
    ///
    /// Returns only on [`IngressError::Fatal`]. There is deliberately no
    /// attempt limit: a publisher whose upstream is down should keep trying at
    /// the ceiling and leave the alerting to
    /// `dz_publisher_ingress_connection_state`, which is pre-created at 0 for
    /// exactly that case. A driver that gave up would turn a recoverable
    /// outage into an operator action.
    ///
    /// What that leaves unbounded is the *total* number of attempts against a
    /// venue that publishes a connection-attempt budget. They are spread, not
    /// capped: each delay is drawn inside its window per connection, so
    /// several connections dropped by one event do not attempt at the same
    /// instant — see [`Backoff`] — and each settles at about four attempts per
    /// three of whichever ceiling its sequence is sitting at, rather than a
    /// burst of all of them at every ceiling.
    ///
    /// **Which ceiling that is, is the venue's to decide.** An outage that
    /// refuses every attempt, or drops every connection before a payload,
    /// carries the ceiling to `reconnect_backoff_max` and holds it there: four
    /// attempts per three maxima, which is the rate that key is set for. A
    /// venue that accepts, delivers one payload and closes sits at the other
    /// end of the same arithmetic. One delivered payload is the proof this loop
    /// asks for, so `cycle` answers `Cycle::Proven`, the sequence resets, and
    /// such a connection never leaves the opening window: four attempts per
    /// three *opening* ceilings, which at the documented pair of 500ms and 30s
    /// is four attempts per three seconds — about 1.3 a second — for as long as
    /// the venue keeps doing it. That is the shape of a throttle that lets one
    /// payload through, and it is the rate to size a per-address budget
    /// against, not the one at the maximum.
    ///
    /// # Generic over the sink, so the future can be `Send`
    ///
    /// `&mut dyn EventSink` is accepted as it always was. A caller that hands
    /// in a sink that is `Send` gets a future that is `Send` too, which is what
    /// a runtime driving each connection on a worker thread needs: every other
    /// field the future holds across an await already is.
    pub async fn run<E: EventSink + ?Sized>(&mut self, events: &mut E) -> IngressError {
        loop {
            match self.cycle(events).await {
                Cycle::Fatal(error) => return error,
                Cycle::Proven => {
                    self.backoff.reset();
                    self.wait().await;
                }
                Cycle::Retry => self.wait().await,
            }
        }
    }

    /// The delay before the next attempt, drawn from the sequence.
    async fn wait(&mut self) {
        let delay = self.backoff.next_delay();
        self.clock.sleep(delay).await;
    }

    /// One connect, subscribe and receive.
    async fn cycle<E: EventSink + ?Sized>(&mut self, events: &mut E) -> Cycle {
        let connection = self.input.connection();

        match self.input.connect(self.policy.connect_timeout).await {
            Ok(()) => {}
            Err(error) if error.is_fatal() => {
                if let IngressError::Connect { reason, .. } = &error {
                    self.observer.connect_failure(*reason);
                }
                return Cycle::Fatal(error);
            }
            // Nothing was established, so nothing ended: no `on_disconnected`,
            // no reconnect counted, and the state gauge is already 0. What is
            // counted is the failure itself, by reason — a fatal one too, since
            // the last thing a publisher does before exiting is the number
            // somebody will want.
            Err(error) => {
                if let IngressError::Connect { reason, .. } = &error {
                    self.observer.connect_failure(*reason);
                }
                return Cycle::Retry;
            }
        }

        // A queue per connection, not one reused. What the adapter wants sent is
        // whatever it writes now; carrying over a message from a previous
        // connection would send a subscription the adapter has since decided
        // against.
        let mut queue = UpstreamQueue::new();
        if let Err(error) = self.adapter.on_connected(connection, &mut queue) {
            // Counted at the observer, which has no series for it. The
            // connection is torn down rather than left open subscribed to
            // nothing, and the attempt goes back through the delay sequence:
            // the usual cause is a credential the adapter could not read yet,
            // and hammering it does not make it readable.
            self.observer.adapter_error(error);
            self.end(connection, DisconnectReason::RemoteClose, false)
                .await;
            return Cycle::Retry;
        }
        if let Err(error) = self.flush(&queue).await {
            // **A `Connect` failure reaches this flush, and only this flush can
            // count it.** The ordering above is what puts it here: `connect`
            // opens the transport, `on_connected` asks the adapter what to
            // send, and this is the send — so on a transport whose connection
            // is established by a message the *adapter* composes, a far side
            // that will not have us says so on this call and not in `connect`.
            // See [`Input::send`], which states that as a contract.
            //
            // Left uncounted it is dropped on the floor, because `Connect`
            // carries no `DisconnectReason`: the fall back to `remote_close`
            // tells the adapter a session ended that never began, `counted =
            // false` keeps it out of `reconnects_total` — correctly — and
            // `connect_failures_total` never moves either. A publisher whose
            // credential a venue refuses then loops at the backoff ceiling for
            // the life of the process with every series saying only that it is
            // down, which is the outage
            // `connect_failures_total{reason="unauthorized"}` exists to name:
            // *look at the credential*.
            if let IngressError::Connect { reason, .. } = &error {
                self.observer.connect_failure(*reason);
            }
            let reason = error
                .disconnect_reason()
                .unwrap_or(DisconnectReason::RemoteClose);
            let fatal = error.is_fatal();
            // `end` still runs, and still uncounted. The adapter is owed the
            // `on_disconnected` for the `on_connected` it has already had —
            // the first pairing this type guarantees — and nothing was
            // established for `reconnects_total` to count the ending of.
            self.end(connection, reason, false).await;
            return if fatal {
                Cycle::Fatal(error)
            } else {
                Cycle::Retry
            };
        }
        self.observer.connection_state(connection.as_str(), true);

        let (stop, delivered) = self.pump(events, connection).await;
        // Nothing more arrives with what this connection delivered.
        events.drained();
        let reason = match &stop {
            Stop::Reason(reason) => *reason,
            Stop::Fatal(error) => error
                .disconnect_reason()
                .unwrap_or(DisconnectReason::RemoteClose),
        };
        self.end(connection, reason, true).await;
        match stop {
            Stop::Fatal(error) => Cycle::Fatal(error),
            Stop::Reason(reason) => {
                if delivered && reason != DisconnectReason::RateLimit {
                    Cycle::Proven
                } else {
                    Cycle::Retry
                }
            }
        }
    }

    /// Send what the adapter queued, paced.
    async fn flush(&mut self, queue: &UpstreamQueue) -> Result<(), IngressError> {
        for message in queue.messages() {
            let wait = self.limiter.charge(self.clock.steady_ns());
            if !wait.is_zero() {
                self.clock.sleep(wait).await;
            }
            self.input.send(message).await?;
        }
        Ok(())
    }

    /// Receive until the connection ends.
    ///
    /// Returns why, and whether this connection ever delivered a payload —
    /// which is the evidence the delay sequence resets on.
    async fn pump<E: EventSink + ?Sized>(
        &mut self,
        events: &mut E,
        connection: ConnectionId,
    ) -> (Stop, bool) {
        let mut delivered = false;
        let mut last_payload_ns = self.clock.steady_ns();
        // From now rather than from zero, so the first ask is one cadence after
        // the connection came up. `on_connected` has just written whatever the
        // adapter held at logon, and asking again immediately would invite a
        // second copy of it.
        let mut last_upstream_ns = last_payload_ns;
        // This turn: when it started, and how many answers it has taken, a
        // payload or a keepalive. See `TURN_BUDGET` and `TURN_PAYLOADS`.
        let mut turn_started_ns = last_payload_ns;
        let mut turn_answers: usize = 0;
        loop {
            // Recomputed every time round, because the budget is what is left
            // of the guard and not the whole of it: a connection answering a
            // keepalive every ten seconds must still be cut off at the guard,
            // not ten seconds after each one.
            let budget = self.policy.idle_timeout.map(|limit| {
                let waited =
                    Duration::from_nanos(self.clock.steady_ns().saturating_sub(last_payload_ns));
                limit.saturating_sub(waited)
            });
            // Pending on the first poll means the input drained, or the
            // transport is taking a turn of its own.
            let received = {
                let mut recv = self.input.recv(budget);
                match std::future::poll_fn(|cx| Poll::Ready(recv.as_mut().poll(cx))).await {
                    Poll::Ready(received) => received,
                    Poll::Pending => {
                        events.drained();
                        // The `Pending` goes to the task before `recv` is
                        // polled again. Awaiting `recv` here would poll it a
                        // second time inside the same task poll, and a
                        // transport that yields by waking itself, as the
                        // file tail does, would answer `Ready` at once: the
                        // task would never yield, and the runtime would never
                        // get to check its tick.
                        YieldOnce::waiting_on_the_input().await;
                        // The task has run since the last payload, so a new
                        // turn starts with this receive: from just before
                        // each poll of it, so the work the poll that answers
                        // does (a file read) is charged to the turn and the
                        // time spent parked between polls is not.
                        turn_answers = 0;
                        let clock = self.clock;
                        std::future::poll_fn(|cx| {
                            turn_started_ns = clock.steady_ns();
                            recv.as_mut().poll(cx)
                        })
                        .await
                    }
                }
            };
            match received {
                Ok(Received::Payload { bytes, ts_ns }) => {
                    let payload = Payload {
                        bytes,
                        // The transport's own timestamp when it has a better
                        // one than this - a kernel stamp predates every
                        // scheduling delay between the packet and this line.
                        recv_ts_ns: ts_ns.unwrap_or_else(|| self.clock.wall_ns()),
                        connection,
                    };
                    self.observer.bytes(bytes.len() as u64);
                    // The scope opens here and closes when `sink` is dropped
                    // at the end of this branch, so every event the adapter
                    // emits - and only those - is attributable to this payload.
                    {
                        let mut sink = PayloadSink::open(
                            &mut *events,
                            self.observer,
                            connection.as_str(),
                            payload.recv_ts_ns,
                        );
                        if let Err(error) = self.adapter.on_payload(&payload, &mut sink) {
                            // Counted, and that is all. Not retried: the same
                            // bytes through the same adapter produce the same
                            // error. Not fatal to the connection: one unreadable
                            // message must not darken a feed.
                            self.observer.parse_error(error);
                        }
                    }
                    delivered = true;
                    last_payload_ns = self.clock.steady_ns();
                }
                // The socket is alive and the subscription may not be. Nothing
                // to record and, deliberately, nothing to reset.
                Ok(Received::Liveness) => {}
                Ok(Received::Idle) => return (Stop::Reason(DisconnectReason::Timeout), delivered),
                Err(error) if error.is_fatal() => return (Stop::Fatal(error), delivered),
                Err(error) => {
                    let reason = error
                        .disconnect_reason()
                        .unwrap_or(DisconnectReason::RemoteClose);
                    return (Stop::Reason(reason), delivered);
                }
            }
            // A payload or a keepalive: every other arm has returned. Both
            // count, or a transport answering keepalives as fast as it is
            // polled would hold the task on a clock that does not move.
            turn_answers += 1;

            // Whatever the adapter has outstanding for *this* connection, on
            // the cadence. Reached only after a payload or a keepalive: every
            // other arm above has returned, which is what makes this the point
            // where the connection is known to be alive.
            let mut now_ns = self.clock.steady_ns();
            if Duration::from_nanos(now_ns.saturating_sub(last_upstream_ns)) >= UPSTREAM_POLL {
                last_upstream_ns = now_ns;
                // A queue per ask, not one carried: a message the adapter
                // queued and a flush failed to send belongs to a connection
                // that is now gone.
                let mut queue = UpstreamQueue::new();
                match self.adapter.poll_upstream(connection, &mut queue) {
                    // Counted, and the connection **survives**. This is the one
                    // place this differs from `on_connected`, where the same
                    // refusal tears the connection down: at logon a connection
                    // subscribed to nothing is worth nothing, and here it is
                    // still delivering everything that was subscribed then.
                    // Dropping it would cost those to save the one.
                    Err(error) => self.observer.adapter_error(error),
                    Ok(()) => {
                        if let Err(error) = self.flush(&queue).await {
                            // A send that fails is a connection that has ended,
                            // exactly as it is anywhere else. The reconnect
                            // calls `on_connected`, which writes the whole set
                            // again, so nothing has to be reconciled.
                            let fatal = error.is_fatal();
                            let reason = error
                                .disconnect_reason()
                                .unwrap_or(DisconnectReason::RemoteClose);
                            return if fatal {
                                (Stop::Fatal(error), delivered)
                            } else {
                                (Stop::Reason(reason), delivered)
                            };
                        }
                        // The idle guard measures **upstream silence**, and the
                        // time this took is not that: it is this host obeying
                        // its own `rate_limit_per_second` on a queue it chose
                        // to send. Charged to the guard, a large outstanding
                        // write ends the connection with
                        // `DisconnectReason::Timeout` — the venue's series, the
                        // venue's reconnect — for something the venue did not
                        // do. At logon this could not happen, because those
                        // writes are paced before `pump` starts the clock; the
                        // mid-session ask is what brings the pacing inside the
                        // budget, so it is what has to hand the time back.
                        last_payload_ns = last_payload_ns
                            .saturating_add(self.clock.steady_ns().saturating_sub(now_ns));
                    }
                }
                // The ask and its writes ran inside this turn, so the turn is
                // judged on a reading taken after them. Once per
                // `UPSTREAM_POLL`, so the extra read costs nothing.
                now_ns = self.clock.steady_ns();
            }

            // The end of a turn. Here, after the payload's borrow has ended,
            // and on the reading already taken above, or after the upstream
            // ask when there was one. Not `drained`: the input is not empty,
            // it is only taking its turn.
            if Duration::from_nanos(now_ns.saturating_sub(turn_started_ns)) >= TURN_BUDGET
                || turn_answers >= TURN_PAYLOADS
            {
                YieldOnce::ending_a_turn().await;
                // From when the driver runs again, so the time the rest of
                // the task took is not charged to the next turn.
                turn_started_ns = self.clock.steady_ns();
                turn_answers = 0;
            }
        }
    }

    /// Tell the adapter the connection is gone, record it, and release it.
    ///
    /// `counted` is whether this connection reached the state
    /// `dz_publisher_ingress_reconnects_total` counts the ending of. The
    /// rate-limit series is recorded either way: a venue that rate-limits our
    /// subscription has rate-limited us, whether or not we got as far as
    /// receiving anything.
    async fn end(&mut self, connection: ConnectionId, reason: DisconnectReason, counted: bool) {
        self.adapter.on_disconnected(connection, reason);
        self.observer.connection_state(connection.as_str(), false);
        if reason == DisconnectReason::RateLimit {
            self.observer.rate_limited();
        }
        if counted {
            self.observer.reconnect(reason);
        }
        self.input.shutdown().await;
    }
}
