//! The inline input model: every input's driver and the tick, polled from one
//! task, with the tick checked before every driver's turn.
//!
//! A venue composed with [`Venue::new`](crate::Venue::new) is driven like
//! this, and it is the default. The threaded model is [`crate::threaded`]. Why one task, and why the borrows in it are sound, is
//! [`crate::run`]'s module note.
//!
//! ```text
//! poll ─┬─ tick due? ─ tick body ─┐
//!       ├─ driver 1, one turn ────┤
//!       ├─ tick due? ─ tick body ─┤
//!       ├─ driver 2, one turn ────┤
//!       ├─ tick due? ─ tick body ─┘
//!       └─ wait for the tick, or for an input
//! ```
//!
//! # The bound
//!
//! A driver ends its turn after
//! [`TURN_BUDGET`](dz_ingress_core::TURN_BUDGET) (1 ms) or
//! [`TURN_PAYLOADS`](dz_ingress_core::TURN_PAYLOADS) payloads and yields, and
//! this loop asks whether the tick is due before every turn. So:
//!
//! - **The tick body starts within one turn of the moment it is due**: within
//!   `TURN_BUDGET` plus one receive and its `on_payload` call, however many
//!   inputs are ready. Neither is cut short, so the bound is only as tight as
//!   the longest of them.
//! - **One input's backlog delays another input's next payload by at most one
//!   turn.** Between two turns of its own, an input that stays ready waits for
//!   at most one turn of each other input, and one tick body for each tick
//!   that falls due meanwhile. That is one tick body while a pass over every
//!   input's turn takes less than [`TICK`], and one more for each further
//!   `TICK` a pass takes: ten inputs at the full budget are one `TICK`.
//! - **Heartbeats keep their interval under a backlog.** Two heartbeats on a
//!   channel with nothing else to send are at most `heartbeat_interval +`
//!   [`TICK`] `+` one tick body `+ TURN_BUDGET +` one receive `+` one
//!   `on_payload` apart.
//!
//! `dz_publisher_tick_lateness_seconds` is the measure of the first.
//!
//! # Why the loop reads a clock, and not a timer
//!
//! Whether the tick is due is a reading a test states with an injected clock,
//! the rule this crate keeps for every duration (see [`crate::clock`]). A
//! tokio `Sleep` fires only when the runtime's time driver runs, and nothing
//! states when that is relative to a task that woke itself. So the loop asks
//! its [`TickSource`] before every turn, and holds a sleep only so that a
//! quiet process wakes for the tick.
//!
//! # Where the ticks come from
//!
//! From a [`TickSource`], which is the one thing that decides when a tick is
//! due and what time the adapter's hook is handed. [`WallTicks`] is the live
//! one. An offline run that ticks on recorded time supplies another, and runs
//! this same loop.

use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use dz_adapter_core::{Adapter, EventSink};
use dz_ingress_core::{BoxFuture, Driver, IngressError, IngressObserver, Input, Policy};
use dz_publisher_refdata::StateStore;

use crate::clock::Clock;
use crate::guard::{Exit, Inconsistency};
use crate::publisher::Publisher;
use crate::run::{poll_run, RunStep, SharedAdapter, SharedSink, Ticker, TICK};

/// One tick, as a [`TickSource`] hands it out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Tick {
    /// What [`Adapter::on_tick`] is handed, in nanoseconds since the Unix
    /// epoch: the timeline of `Payload::recv_ts_ns`. `None` runs the tick body
    /// without calling the hook at all.
    ///
    /// It need not be non-decreasing. The tick body never hands the hook a
    /// time below the last one it handed, whatever this says.
    pub(crate) now_ns: Option<u64>,
    /// How long after the tick was due the body starts. Recorded as
    /// `dz_publisher_tick_lateness_seconds`.
    pub(crate) late: Duration,
}

/// Where the inline loop's ticks come from.
///
/// The loop is the only caller, and it calls in this pattern on every poll of
/// its task:
///
/// 1. Before each input's turn, and once more after the last, it calls
///    [`due`](Self::due). On `Some`, it runs the tick body once with that
///    [`Tick`], then calls [`ran`](Self::ran).
/// 2. After the pass, it calls [`poll_wait`](Self::poll_wait). On `Pending`
///    the task sleeps until something wakes it: this tick source, or an input.
///    On `Ready` the loop wakes its own task and returns, so it asks `due`
///    again on the next poll rather than spinning inside this one.
///
/// So a tick source answers three questions: is a tick due now, and if so with
/// what hook time (or none); when is the next one due, decided once the body
/// has run; and what to wait on until then. It must not hand out a tick from
/// `due` that it does not want run, and it should not answer `poll_wait` with
/// `Ready` when `due` would answer `None`, or the loop polls itself in a
/// circle until it is.
///
/// **No other code in the loop reads a clock to decide the tick.** The loop's
/// fairness depends only on `due` being cheap enough to ask before every turn.
pub(crate) trait TickSource {
    /// The tick that is due now, or `None` when none is.
    fn due(&mut self) -> Option<Tick>;

    /// The body for the tick [`due`](Self::due) last handed out has run.
    ///
    /// Called after the body rather than before it, so a tick source that
    /// schedules from here can keep a body as long as a tick from leaving the
    /// next tick due at once and starving the inputs.
    fn ran(&mut self);

    /// Register `cx` to be woken when a tick may be due. `Ready` when one may
    /// be due already.
    fn poll_wait(&mut self, cx: &mut Context<'_>) -> Poll<()>;
}

/// The live ticks: one every [`TICK`] of the steady clock, the hook handed the
/// wall clock.
///
/// - **Due when `steady_ns >= due_ns`.** The first is one `TICK` after this is
///   built.
/// - **The next is due at the end of the body plus `TICK`.** The threaded
///   loop's rule, for the same reason: a body that takes a whole `TICK`, such
///   as one serving snapshots, must not leave the next one due at once.
/// - **The hook gets the wall clock**, the timeline a payload's receive stamp
///   is on. The tick body makes it non-decreasing, so a clock stepped back
///   does not run an adapter's time backwards.
/// - **The wait is the clock's own sleep until `due_ns`**, held across polls
///   and replaced once a tick has run.
pub(crate) struct WallTicks<'a, C: dz_ingress_core::Clock + ?Sized> {
    clock: &'a C,
    due_ns: u64,
    /// The sleep until `due_ns`, made the first time the loop waits for it.
    sleep: Option<BoxFuture<'a, ()>>,
}

impl<'a, C: dz_ingress_core::Clock + ?Sized> WallTicks<'a, C> {
    /// Ticks on `clock`, the first due one [`TICK`] from now.
    pub(crate) fn new(clock: &'a C) -> Self {
        Self {
            clock,
            due_ns: clock.steady_ns().saturating_add(tick_ns()),
            sleep: None,
        }
    }
}

impl<C: dz_ingress_core::Clock + ?Sized> TickSource for WallTicks<'_, C> {
    fn due(&mut self) -> Option<Tick> {
        let now_ns = self.clock.steady_ns();
        (now_ns >= self.due_ns).then(|| Tick {
            now_ns: Some(self.clock.wall_ns()),
            late: Duration::from_nanos(now_ns - self.due_ns),
        })
    }

    fn ran(&mut self) {
        self.due_ns = self.clock.steady_ns().saturating_add(tick_ns());
        self.sleep = None;
    }

    fn poll_wait(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let now_ns = self.clock.steady_ns();
        if now_ns >= self.due_ns {
            return Poll::Ready(());
        }
        let clock = self.clock;
        let wait = Duration::from_nanos(self.due_ns - now_ns);
        let sleep = self.sleep.get_or_insert_with(|| clock.sleep(wait));
        let woke = sleep.as_mut().poll(cx);
        if woke.is_ready() {
            // Spent. A clock whose sleep is ready before the time it was
            // asked for (a test clock) gets a fresh one on the next wait.
            self.sleep = None;
        }
        woke
    }
}

/// [`TICK`] in nanoseconds.
fn tick_ns() -> u64 {
    u64::try_from(TICK.as_nanos()).unwrap_or(u64::MAX)
}

/// Drive every input and tick, until a guard fires or an input whose failure
/// is fatal gives up.
///
/// Each input is paired with whether a fatal error on it ends the process
/// (its `[[source]]` block's role decides: see
/// [`fatal_ends_the_process`](crate::run::fatal_ends_the_process)) and the
/// connection policy its driver runs. The ticks are the live ones,
/// [`WallTicks`] on `clock`, and each runs [`Ticker::tick`] with the wall
/// clock as the hook's time. See the module note for the bound this keeps.
pub async fn publish<S: StateStore, K: Clock + Clone>(
    publisher: &RefCell<Publisher<S, K>>,
    adapter: &Arc<Mutex<Box<dyn Adapter>>>,
    inputs: Vec<(Box<dyn Input>, bool, Policy)>,
    clock: &K,
    observer: &dyn IngressObserver,
) -> Exit {
    let mut ticker = Ticker::new();
    let mut ticks = WallTicks::new(clock);
    publish_with(
        adapter,
        inputs,
        || SharedSink(publisher),
        clock,
        observer,
        &mut ticks,
        |tick| {
            let hook = crate::run::Tick {
                now_ns: tick.now_ns,
            };
            ticker.tick(publisher, adapter, hook, tick.late)
        },
    )
    .await
}

/// The loop itself, generic over what each driver writes into, the clock the
/// drivers read, and where the ticks come from.
///
/// `sink` is called once per input for that input's event sink. `tick` is one
/// tick body; `Some` ends the loop with that exit. Nothing here reads a clock
/// to decide the tick: that is `ticks`'s alone, and the drivers read `clock`
/// for their own budgets and stamps.
pub(crate) async fn publish_with<E, C, T>(
    adapter: &Arc<Mutex<Box<dyn Adapter>>>,
    mut inputs: Vec<(Box<dyn Input>, bool, Policy)>,
    mut sink: impl FnMut() -> E,
    clock: &C,
    observer: &dyn IngressObserver,
    ticks: &mut T,
    mut tick: impl FnMut(Tick) -> Option<Exit>,
) -> Exit
where
    E: EventSink,
    C: dz_ingress_core::Clock,
    T: TickSource,
{
    // One driver per input, which is the shape `Driver` was written for: the
    // connection, the backoff and the rate limit are per upstream, and a
    // second input being rate limited must not pace the first. The clock, the
    // observer and the adapter are shared, and the adapter through one lock,
    // uncontended, because every driver and the tick are futures in one task
    // on a current-thread runtime and none of them locks across an await.
    //
    // `message_types` is read once, as a delegate cannot lend a borrow out of
    // the lock.
    let message_types = adapter
        .lock()
        .unwrap_or_else(|held| held.into_inner())
        .message_types()
        .to_vec();
    let mut shared_adapters: Vec<SharedAdapter> = inputs
        .iter()
        .map(|_| SharedAdapter::new(Arc::clone(adapter), message_types.clone()))
        .collect();
    let mut sinks: Vec<E> = inputs.iter().map(|_| sink()).collect();
    let mut drivers: Vec<(&'static str, bool, Driver<'_>)> = inputs
        .iter_mut()
        .zip(shared_adapters.iter_mut())
        .map(|((input, ends_the_process, policy), shared)| {
            let connection = input.connection();
            (
                connection.as_str(),
                *ends_the_process,
                Driver::new(&mut **input, shared, clock, observer, *policy),
            )
        })
        .collect();
    // Not `dz_ingress_core::BoxFuture`, which is `Send`: none of these are.
    // They reach the publisher through the `RefCell` the run module is built
    // around, which is sound precisely because everything stays in one task
    // on a current-thread runtime.
    type Run<'a> = Pin<Box<dyn Future<Output = (&'static str, IngressError)> + 'a>>;
    let mut runs: Vec<(bool, Run<'_>)> = drivers
        .iter_mut()
        .zip(sinks.iter_mut())
        .map(|((name, ends_the_process, driver), sink)| {
            let name = *name;
            (
                *ends_the_process,
                Box::pin(async move { (name, driver.run(sink).await) }) as Run<'_>,
            )
        })
        .collect();

    // A run whose failure is not fatal, a `comparison` connection's, is
    // dropped from the set and named, and the publisher carries on. Named
    // here rather than counted into a new family: the series that says this
    // happened already exists and is already alerted on, and what a log adds
    // is the reason.
    let mut report = |connection: &'static str, error: &IngressError| {
        eprintln!(
            "`{connection}` gave up. It is neither the primary nor an upstream \
             partition, so this publisher carries on without it. Nothing retries it: \
             its connection_state stays at 0 until this process is restarted, which is \
             what retries it — and several causes of a fatal error are only fatal for \
             one attempt, a credential path that does not exist yet most of all. \
             {error}"
        );
    };

    std::future::poll_fn(|cx| {
        // There is no `select!` over a count decided at runtime, and no task
        // per input either: the composed publisher is deliberately not
        // `Send`, so polling them in turn from one future is what keeps every
        // borrow in this task.
        let mut index = 0;
        loop {
            // Before every turn, and not once per pass: with several inputs
            // that stay ready, a check per pass waits for all of their turns.
            if let Some(due) = ticks.due() {
                if let Some(exit) = tick(due) {
                    return Poll::Ready(exit);
                }
                ticks.ran();
            }
            if index == runs.len() {
                break;
            }
            match poll_run(&mut runs, index, cx, &mut report) {
                RunStep::Pending => index += 1,
                RunStep::Dropped => {}
                RunStep::GaveUp(connection, error) => {
                    return Poll::Ready(Exit::ConsistencyGuard(Inconsistency::UpstreamUnusable {
                        detail: format!("`{connection}`: {error}"),
                    }));
                }
            }
        }
        // Every run has registered its waker or woken itself. The tick's own
        // wait wakes a quiet process. One that is already over wakes this
        // task rather than looping here, so a clock whose sleep never waits
        // cannot hold this poll for ever.
        match ticks.poll_wait(cx) {
            Poll::Ready(()) => {
                cx.waker().wake_by_ref();
                Poll::Pending
            }
            Poll::Pending => Poll::Pending,
        }
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

    use dz_adapter_core::{
        AdapterError, ConnectionId, DisconnectReason, ListingSink, ParseError, Payload,
    };
    use dz_ingress_core::{
        BackoffPolicy, ConnectFailureReason, Received, UpstreamMessage, TURN_BUDGET,
    };

    /// What one payload costs the clock below.
    ///
    /// A turn is then four payloads, 1.2 ms, and two turns do not divide the
    /// 10 ms tick. At a cost that did, such as 200 µs, every tick would fall
    /// due exactly between two passes, and a loop that checked the tick once
    /// per pass would look as prompt as this one.
    const COST: Duration = Duration::from_micros(300);

    /// The two inputs, each always ready.
    const A: ConnectionId = ConnectionId::new("a");
    const B: ConnectionId = ConnectionId::new("b");

    /// A clock whose time moves only when a payload spends some.
    ///
    /// Its sleep never moves it: ready once due, and otherwise pending with no
    /// wake. Here the inputs stay ready and wake the loop themselves, so time
    /// passing is all payloads, and every lateness is theirs.
    struct Stepped(Arc<AtomicU64>);

    impl dz_ingress_core::Clock for Stepped {
        fn wall_ns(&self) -> u64 {
            self.0.load(Ordering::SeqCst)
        }

        fn steady_ns(&self) -> u64 {
            self.0.load(Ordering::SeqCst)
        }

        fn sleep(&self, duration: Duration) -> BoxFuture<'_, ()> {
            let due = self.steady_ns() + u64::try_from(duration.as_nanos()).expect("small");
            let now_ns = Arc::clone(&self.0);
            Box::pin(std::future::poll_fn(move |_| {
                if now_ns.load(Ordering::SeqCst) >= due {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            }))
        }
    }

    /// An input with a backlog: `left` payloads, all ready, then a fault
    /// retrying cannot fix, which ends the run.
    struct Backlog {
        connection: ConnectionId,
        left: usize,
    }

    impl Input for Backlog {
        fn connection(&self) -> ConnectionId {
            self.connection
        }

        fn connect(&mut self, _timeout: Duration) -> BoxFuture<'_, Result<(), IngressError>> {
            Box::pin(async { Ok(()) })
        }

        fn send<'a>(
            &'a mut self,
            _message: UpstreamMessage<'a>,
        ) -> BoxFuture<'a, Result<(), IngressError>> {
            Box::pin(async { Ok(()) })
        }

        fn recv<'a>(
            &'a mut self,
            _budget: Option<Duration>,
        ) -> BoxFuture<'a, Result<Received<'a>, IngressError>> {
            Box::pin(async move {
                if self.left == 0 {
                    return Err(IngressError::fatal("the backlog is spent"));
                }
                self.left -= 1;
                Ok(Received::Payload {
                    bytes: b"payload",
                    ts_ns: None,
                })
            })
        }

        fn shutdown(&mut self) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }
    }

    /// Spends [`COST`] of the clock on every payload, and counts each input's.
    struct Costly {
        now_ns: Arc<AtomicU64>,
        handed: Arc<[AtomicUsize; 2]>,
    }

    impl Adapter for Costly {
        fn message_types(&self) -> &[&'static str] {
            &["quote"]
        }

        fn poll_listings(&mut self, _out: &mut dyn ListingSink) {}

        fn on_payload(
            &mut self,
            payload: &Payload<'_>,
            _out: &mut dyn EventSink,
        ) -> Result<(), ParseError> {
            let index = usize::from(payload.connection != A);
            self.handed[index].fetch_add(1, Ordering::SeqCst);
            self.now_ns.fetch_add(
                u64::try_from(COST.as_nanos()).expect("small"),
                Ordering::SeqCst,
            );
            Ok(())
        }
    }

    /// Records nothing.
    struct Unobserved;

    impl IngressObserver for Unobserved {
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

    /// Takes everything and keeps nothing.
    struct Discard;

    impl EventSink for Discard {
        fn upstream_message(&mut self, _message_type: &'static str) {}
        fn event(&mut self, _event: dz_adapter_core::Event<'_>) {}
    }

    fn policy() -> Policy {
        Policy {
            connect_timeout: Duration::from_secs(5),
            backoff: BackoffPolicy::new(Duration::from_millis(500), Duration::from_secs(30))
                .expect("a valid pair"),
            rate_limit_per_second: 0,
            idle_timeout: None,
        }
    }

    #[test]
    fn an_input_that_stays_ready_delays_the_tick_by_at_most_one_turn() {
        let now_ns = Arc::new(AtomicU64::new(0));
        let clock = Stepped(Arc::clone(&now_ns));
        let handed: Arc<[AtomicUsize; 2]> = Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
        let adapter: Arc<Mutex<Box<dyn Adapter>>> = Arc::new(Mutex::new(Box::new(Costly {
            now_ns: Arc::clone(&now_ns),
            handed: Arc::clone(&handed),
        })));
        let inputs: Vec<(Box<dyn Input>, bool, Policy)> = [A, B]
            .into_iter()
            .map(|connection| {
                (
                    Box::new(Backlog {
                        connection,
                        left: 5_000,
                    }) as Box<dyn Input>,
                    true,
                    policy(),
                )
            })
            .collect();
        // Each tick: how late it started, and the two inputs' counts then.
        let mut seen: Vec<(Duration, usize, usize)> = Vec::new();
        let mut ticks = WallTicks::new(&clock);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("a runtime");
        let exit = runtime.block_on(publish_with(
            &adapter,
            inputs,
            || Discard,
            &clock,
            &Unobserved,
            &mut ticks,
            |tick| {
                seen.push((
                    tick.late,
                    handed[0].load(Ordering::SeqCst),
                    handed[1].load(Ordering::SeqCst),
                ));
                None
            },
        ));

        assert!(
            matches!(exit, Exit::ConsistencyGuard(_)),
            "the first backlog to run out ends the run: {exit:?}"
        );
        // Three seconds of payloads, a tick every ten milliseconds of them.
        assert!(seen.len() > 200, "{} ticks", seen.len());
        let one_turn = TURN_BUDGET + COST;
        // A turn ends at the first payload that reaches the budget.
        let per_turn =
            usize::try_from(TURN_BUDGET.as_nanos().div_ceil(COST.as_nanos())).expect("small");
        assert_eq!(per_turn, 4);
        for (n, (late, a, b)) in seen.iter().enumerate() {
            assert!(
                *late <= one_turn,
                "tick {n} started {late:?} late, more than one turn ({one_turn:?})"
            );
            assert!(
                a.abs_diff(*b) <= per_turn,
                "at tick {n} the inputs had handed over {a} and {b}: more than a turn apart"
            );
        }
    }
}
