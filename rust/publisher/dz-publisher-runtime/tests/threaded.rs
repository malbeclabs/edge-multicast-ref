//! The threaded input model: connections decoding on their own tasks, a bounded
//! queue, and the loop's dedupe. Driven through `threaded::spawn` with scripted
//! transports and a recording sink, on real worker threads, because the
//! property worth asserting is what survives a real race.

mod harness;

#[path = "../../../adapter/dz-adapter-core/tests/claimed_actions/mod.rs"]
mod claimed_actions;

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dz_adapter_core::threaded::Inline;
use dz_adapter_core::{
    ActionEntry, ActionTag, Adapter, Aggressor, ClaimTable, ConnectionId, DecodedSink, Decoder,
    Event, EventSink, Grouping, InstrumentRef, Intent, IntentKind, ListingSink, Order, OrderTerms,
    OrderType, ParseError, Payload, Scalar, Side, SideUpdate, ThreadedAdapter, TimeInForce,
    TradeFlags,
};
use dz_edge_core::PortRole;
use dz_ingress_core::{
    BackoffPolicy, BoxFuture, IngressError, Input, Policy, Received, UpstreamMessage,
};
use dz_publisher_metrics::{PublisherMetrics, PublisherMetricsConfig};
use dz_publisher_runtime::threaded::{self, Connections, Drain};
use dz_publisher_runtime::{MetricsObserver, SystemClock};
use dz_venue_composition::SharedThreadedAdapter;

/// Messages separated by spaces: `q:<instrument>:<update id>` a quote under
/// `Supersedes`, claimed before anything else is read, `t:<instrument>:<trade
/// id>` a trade under `Identity`, and `i:<instrument>:<action tag>` an order
/// intent, pushed owned under `Order::None` with no claim. `w` waits on the
/// fixture's [`Latch`] mid-payload, which a decoder must never do and a test
/// does to hold a decode where it wants it.
#[derive(Default)]
struct Fixture {
    inline: Option<Inline>,
    latch: Option<Arc<Latch>>,
}

/// Where a test holds a decoder mid-payload: `w` counts itself in and waits
/// until the test opens it.
///
/// The wait gives up after [`LATCH_BOUND`], so a decoder that ended up on the
/// thread meant to open it fails its test rather than hanging it.
#[derive(Default)]
struct Latch {
    reached: AtomicUsize,
    /// How many decoders are waiting now.
    waiting: AtomicUsize,
    open: Mutex<bool>,
    opened: std::sync::Condvar,
}

/// How long a decoder waits at a latch nobody opens.
const LATCH_BOUND: Duration = Duration::from_secs(5);

impl Latch {
    fn wait(&self) {
        self.reached.fetch_add(1, Ordering::SeqCst);
        self.waiting.fetch_add(1, Ordering::SeqCst);
        let open = self.open.lock().unwrap_or_else(|e| e.into_inner());
        drop(
            self.opened
                .wait_timeout_while(open, LATCH_BOUND, |open| !*open)
                .unwrap_or_else(|e| e.into_inner()),
        );
        self.waiting.fetch_sub(1, Ordering::SeqCst);
    }

    fn open(&self) {
        *self.open.lock().unwrap_or_else(|e| e.into_inner()) = true;
        self.opened.notify_all();
    }
}

/// Opens the latch when the test ends, however it ends, so a failed
/// assertion does not leave a worker thread waiting and the runtime's drop
/// with it.
struct OpensOnDrop(Arc<Latch>);

impl Drop for OpensOnDrop {
    fn drop(&mut self) {
        self.0.open();
    }
}

struct FixtureDecoder {
    claims: ClaimTable,
    latch: Option<Arc<Latch>>,
    /// Two decoders' generations in one, so a test can order them:
    /// `g:<view>:<instrument>:<counter>` claims through one of them, and
    /// `r:<view>:<instrument>:<counter>` has it judge a restart first.
    views: [dz_adapter_core::CounterGenerations; 2],
}

fn quote(index: u32, update: u64) -> Event<'static> {
    Event::Quote {
        instrument: InstrumentRef::from_admission(index),
        source_ts_ns: 0,
        bid: SideUpdate::Present {
            px: Scalar::fixed(update as i64, 0),
            qty: Scalar::fixed(1, 0),
            source_count: None,
        },
        ask: SideUpdate::Gone,
        // The venue's counter is the claim's key, as it is for a venue that
        // claims on the counter it publishes.
        venue_update_id: Some(update),
    }
}

/// A limit bid on `index` tagged `tag`, with fixed scalars at the harness's
/// exponents, so a test can tell intents apart by their tag.
fn intent(index: u32, tag: u64) -> Intent<'static> {
    Intent {
        source_ts_ns: 0,
        action_tag: ActionTag::Primary(tag),
        nonce: tag,
        signer: None,
        vault: None,
        kind: IntentKind::New {
            instrument: InstrumentRef::from_admission(index),
            entry: ActionEntry::SINGLE,
            terms: OrderTerms {
                side: Some(Side::Bid),
                order_type: OrderType::Limit {
                    px: Scalar::fixed(10_025, -2),
                },
                tif: TimeInForce::Gtc,
                grouping: Grouping::NotApplicable,
                reduce_only: false,
                qty: Scalar::fixed(2_500, -3),
            },
            client_order_id: None,
        },
    }
}

fn trade(index: u32, id: u64) -> Event<'static> {
    Event::Trade {
        instrument: InstrumentRef::from_admission(index),
        source_ts_ns: 0,
        px: Scalar::fixed(1, 0),
        qty: Scalar::fixed(1, 0),
        aggressor: Aggressor::Unknown,
        trade_id: Some(id),
        cumulative_volume: None,
        flags: TradeFlags::NONE,
        liquidation: None,
    }
}

impl Decoder for FixtureDecoder {
    fn decode(
        &mut self,
        payload: &Payload<'_>,
        out: &mut dyn DecodedSink,
    ) -> Result<(), ParseError> {
        let text =
            std::str::from_utf8(payload.bytes).map_err(|_| ParseError::malformed("utf-8"))?;
        for message in text.split(' ') {
            let mut fields = message.split(':');
            let kind = fields.next().ok_or(ParseError::truncated("kind"))?;
            if kind == "w" {
                if let Some(latch) = &self.latch {
                    latch.wait();
                }
                continue;
            }
            if kind == "g" || kind == "r" {
                let mut number = || {
                    fields
                        .next()
                        .and_then(|field| field.parse::<u64>().ok())
                        .ok_or(ParseError::malformed("field"))
                };
                let view = number()? as usize;
                let index = number()? as u32;
                let counter = number()?;
                out.upstream_message("m");
                let instrument = InstrumentRef::from_admission(index);
                if kind == "r" {
                    self.views[view].restart(instrument);
                }
                match self.views[view].claim(&self.claims, instrument, counter) {
                    dz_adapter_core::Claim::Won(key) => {
                        out.push(quote(index, key), Order::Supersedes(key));
                    }
                    dz_adapter_core::Claim::LostToNewerGeneration => {
                        out.duplicate();
                        out.lost_to_newer_generation();
                    }
                    _ => out.duplicate(),
                }
                continue;
            }
            let mut number = || {
                fields
                    .next()
                    .and_then(|field| field.parse::<u64>().ok())
                    .ok_or(ParseError::malformed("field"))
            };
            let index = number()? as u32;
            let key = number()?;
            out.upstream_message("m");
            match kind {
                "q" => {
                    if !self.claims.claim(InstrumentRef::from_admission(index), key) {
                        out.duplicate();
                        continue;
                    }
                    out.push(quote(index, key), Order::Supersedes(key));
                }
                "t" => out.push(trade(index, key), Order::Identity(key)),
                "i" => out.push_intent(intent(index, key), Order::None),
                _ => return Err(ParseError::schema("kind")),
            }
        }
        Ok(())
    }
}

impl ThreadedAdapter for Fixture {
    fn decoder(&self, _conn: ConnectionId, claims: ClaimTable) -> Box<dyn Decoder> {
        Box::new(FixtureDecoder {
            claims,
            latch: self.latch.clone(),
            views: Default::default(),
        })
    }
}

impl Adapter for Fixture {
    fn message_types(&self) -> &[&'static str] {
        &["m"]
    }

    fn poll_listings(&mut self, _out: &mut dyn ListingSink) {}

    fn on_payload(
        &mut self,
        payload: &Payload<'_>,
        out: &mut dyn EventSink,
    ) -> Result<(), ParseError> {
        let mut inline = self.inline.take().unwrap_or_default();
        let result = inline.on_payload(self, payload, out);
        self.inline = Some(inline);
        result
    }
}

/// A transport that delivers its script and then waits for ever, saying when
/// the driver has come back for more than the script held — which is after the
/// last payload has been decoded.
struct Script {
    name: &'static str,
    payloads: VecDeque<Vec<u8>>,
    current: Vec<u8>,
    delivered: Arc<AtomicUsize>,
    exhausted: Arc<AtomicBool>,
}

#[derive(Clone, Default)]
struct Progress {
    delivered: Arc<AtomicUsize>,
    exhausted: Arc<AtomicBool>,
}

impl Script {
    fn new(name: &'static str, payloads: &[&str]) -> (Self, Progress) {
        let progress = Progress::default();
        (
            Self {
                name,
                payloads: payloads.iter().map(|p| p.as_bytes().to_vec()).collect(),
                current: Vec::new(),
                delivered: Arc::clone(&progress.delivered),
                exhausted: Arc::clone(&progress.exhausted),
            },
            progress,
        )
    }
}

impl Input for Script {
    fn connection(&self) -> ConnectionId {
        ConnectionId::new(self.name)
    }

    fn connect(&mut self, _timeout: Duration) -> BoxFuture<'_, Result<(), IngressError>> {
        Box::pin(std::future::ready(Ok(())))
    }

    fn send<'a>(
        &'a mut self,
        _message: UpstreamMessage<'a>,
    ) -> BoxFuture<'a, Result<(), IngressError>> {
        Box::pin(std::future::ready(Ok(())))
    }

    fn recv<'a>(
        &'a mut self,
        _budget: Option<Duration>,
    ) -> BoxFuture<'a, Result<Received<'a>, IngressError>> {
        Box::pin(async move {
            match self.payloads.pop_front() {
                Some(payload) => {
                    self.current = payload;
                    self.delivered.fetch_add(1, Ordering::SeqCst);
                    // Stamped by the driver off the wall clock, as a
                    // transport with no kernel stamp is.
                    Ok(Received::Payload {
                        bytes: &self.current,
                        ts_ns: None,
                    })
                }
                None => {
                    self.exhausted.store(true, Ordering::SeqCst);
                    std::future::pending().await
                }
            }
        })
    }

    fn shutdown(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(std::future::ready(()))
    }
}

/// What the loop applied, in order.
#[derive(Default)]
struct Applied {
    events: Vec<Event<'static>>,
    /// Each intent's action tag, in order.
    intents: Vec<u64>,
    /// Events and intents together, in the order applied: `('q', key)`,
    /// `('t', trade id)` or `('i', action tag)`.
    sequence: Vec<(char, u64)>,
    upstream: usize,
    flushes: usize,
}

impl EventSink for Applied {
    fn upstream_message(&mut self, _message_type: &'static str) {
        self.upstream += 1;
    }

    fn event(&mut self, event: Event<'_>) {
        if let Event::Intent(intent) = event {
            let tag = intent.action_tag.get();
            self.intents.push(tag);
            self.sequence.push(('i', tag));
            return;
        }
        // The fixture's events borrow nothing, so they are rebuilt owned.
        let owned = match event {
            Event::Quote {
                instrument,
                bid:
                    SideUpdate::Present {
                        px: Scalar::Fixed { mantissa, .. },
                        ..
                    },
                ..
            } => quote(instrument.index(), mantissa as u64),
            Event::Trade {
                instrument,
                trade_id: Some(id),
                ..
            } => trade(instrument.index(), id),
            other => panic!("the fixture emits no {other:?}"),
        };
        let (_, kind, key) = key(&owned);
        self.sequence.push((kind, key));
        self.events.push(owned);
    }

    fn drained(&mut self) {
        self.flushes += 1;
    }
}

fn metrics() -> Arc<PublisherMetrics> {
    Arc::new(PublisherMetrics::new(&PublisherMetricsConfig {
        venue: "test-venue",
        source_ids: &[41],
        port_roles: &[PortRole::Mktdata],
        connections: &["a", "b"],
        channels: &[],
        ingress_message_types: &["m"],
    }))
}

fn policy() -> Policy {
    Policy {
        connect_timeout: Duration::from_secs(1),
        backoff: BackoffPolicy::new(Duration::from_millis(10), Duration::from_millis(100))
            .expect("a valid policy"),
        rate_limit_per_second: 0,
        idle_timeout: None,
    }
}

struct Bench {
    workers: tokio::runtime::Runtime,
    publisher_loop: tokio::runtime::Runtime,
    adapter: SharedThreadedAdapter,
    metrics: Arc<PublisherMetrics>,
}

impl Bench {
    fn new() -> Self {
        Self::over(Fixture::default())
    }

    fn over(adapter: impl ThreadedAdapter + 'static) -> Self {
        Self {
            workers: tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .expect("workers"),
            publisher_loop: tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("loop"),
            adapter: Arc::new(Mutex::new(Box::new(adapter))),
            metrics: metrics(),
        }
    }

    fn spawn(&self, scripts: Vec<Script>, depth: usize) -> (Connections, Drain) {
        let _entered = self.publisher_loop.enter();
        threaded::spawn(
            self.workers.handle(),
            scripts
                .into_iter()
                .map(|script| (Box::new(script) as Box<dyn Input>, true, policy()))
                .collect(),
            &self.adapter,
            Arc::new(SystemClock::new()),
            Arc::new(MetricsObserver::new(Arc::clone(&self.metrics))),
            Arc::clone(&self.metrics),
            depth,
        )
    }

    fn rendered(&self, family: &str) -> f64 {
        let rendered = self.metrics.render();
        rendered
            .lines()
            .find(|line| line.starts_with(family) && !line.starts_with('#'))
            .and_then(|line| line.rsplit(' ').next())
            .and_then(|value| value.parse().ok())
            .unwrap_or_else(|| panic!("no {family} in:\n{rendered}"))
    }
}

/// Wait, on real threads, for something the connections do.
async fn until(what: &str, done: impl Fn() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !done() {
        assert!(tokio::time::Instant::now() < deadline, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// Run the scripts to their end and apply everything, through shutdown.
fn run_to_the_end(bench: &Bench, scripts: Vec<Script>, progress: Vec<Progress>) -> Applied {
    let mut out = Applied::default();
    run_into(bench, scripts, progress, &mut out);
    out
}

/// [`run_to_the_end`], applying into `out`.
fn run_into(bench: &Bench, scripts: Vec<Script>, progress: Vec<Progress>, out: &mut dyn EventSink) {
    let (mut connections, mut drain) = bench.spawn(scripts, threaded::QUEUE_DEPTH);
    bench.publisher_loop.block_on(async {
        until("every script delivered", || {
            progress
                .iter()
                .all(|progress| progress.exhausted.load(Ordering::SeqCst))
        })
        .await;
        let held = connections.stop().await;
        assert_eq!(
            drain
                .finish(held, &bench.adapter, out, Duration::from_secs(5))
                .await,
            0
        );
    });
}

fn key(event: &Event<'static>) -> (u32, char, u64) {
    match *event {
        Event::Quote {
            instrument,
            bid:
                SideUpdate::Present {
                    px: Scalar::Fixed { mantissa, .. },
                    ..
                },
            ..
        } => (instrument.index(), 'q', mantissa as u64),
        Event::Trade {
            instrument,
            trade_id: Some(id),
            ..
        } => (instrument.index(), 't', id),
        _ => unreachable!(),
    }
}

#[test]
fn two_connections_racing_emit_each_update_once_and_in_order_per_instrument() {
    let bench = Bench::new();
    // Duplicate and out-of-order `Supersedes` keys on both connections, and
    // every trade on both.
    let a = [
        "q:1:1 t:1:100",
        "q:1:2",
        "q:2:1 t:2:200",
        "q:1:4 t:1:101",
        "q:1:3",
        "q:2:3 t:2:201",
        "q:1:6",
        "q:2:2",
        "q:1:7 t:1:102",
        "q:2:9 t:2:202",
    ];
    let b = [
        "q:1:2",
        "q:1:1 t:1:100",
        "q:2:2 t:2:200",
        "q:1:3 t:1:101",
        "q:1:5",
        "q:1:4",
        "q:2:1 t:2:201",
        "q:1:7 t:1:102",
        "q:2:9 t:2:202",
        "q:2:8",
    ];
    let messages: usize = a.iter().chain(&b).map(|p| p.split(' ').count()).sum();
    let (script_a, progress_a) = Script::new("a", &a);
    let (script_b, progress_b) = Script::new("b", &b);
    let out = run_to_the_end(
        &bench,
        vec![script_a, script_b],
        vec![progress_a, progress_b],
    );

    let mut last: HashMap<u32, u64> = HashMap::new();
    let mut trades = HashSet::new();
    let mut applied = HashSet::new();
    for event in &out.events {
        let (instrument, kind, key) = key(event);
        if let Event::Quote {
            venue_update_id, ..
        } = *event
        {
            // Carried through the queue and the dedupe untouched, on the copy
            // that won.
            assert_eq!(venue_update_id, Some(key), "{event:?}");
        }
        assert!(
            applied.insert((instrument, kind, key)),
            "emitted twice: {event:?}"
        );
        match kind {
            'q' => {
                if let Some(previous) = last.insert(instrument, key) {
                    assert!(
                        key > previous,
                        "instrument {instrument} went from {previous} to {key}"
                    );
                }
            }
            _ => {
                trades.insert((instrument, key));
            }
        }
    }
    // The newest state of each instrument is always applied, and every trade
    // exactly once.
    assert_eq!(last.get(&1), Some(&7));
    assert_eq!(last.get(&2), Some(&9));
    assert_eq!(
        trades,
        [(1, 100), (1, 101), (1, 102), (2, 200), (2, 201), (2, 202)]
            .into_iter()
            .collect()
    );
    // Every message is either applied or counted as a duplicate, by one stage
    // or the other.
    let duplicates = bench.rendered("dz_publisher_ingress_duplicates_total");
    assert_eq!(duplicates as usize + out.events.len(), messages);
    // And counted at decode, per connection.
    assert!(out.upstream > 0, "the idle guard heard nothing upstream");
}

#[test]
fn a_full_queue_stops_the_connection_and_drops_nothing() {
    let bench = Bench::new();
    let payloads: Vec<String> = (1..=50).map(|key| format!("q:1:{key}")).collect();
    let payloads: Vec<&str> = payloads.iter().map(String::as_str).collect();
    let (script, progress) = Script::new("a", &payloads);
    let (mut connections, mut drain) = bench.spawn(vec![script], 4);
    let mut out = Applied::default();
    bench.publisher_loop.block_on(async {
        until("the queue filled", || drain.queued() == 4).await;
        // Nothing drains it, so the connection must stop reading: four queued,
        // one held behind them, and the receive after that waits.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let read = progress.delivered.load(Ordering::SeqCst);
        assert!(
            read <= 6,
            "the connection read {read} payloads into a queue of 4"
        );
        assert!(!progress.exhausted.load(Ordering::SeqCst));

        // Drained, it carries on, and every update arrives, in order.
        while out.events.len() < 50 {
            let taken = drain.recv().await;
            assert!(taken > 0 && taken <= threaded::BATCH);
            drain.apply(&bench.adapter, &mut out);
        }
        connections.stop().await;
    });
    let keys: Vec<u64> = out.events.iter().map(|event| key(event).2).collect();
    assert_eq!(keys, (1..=50).collect::<Vec<u64>>());
    assert!(out.flushes > 0);
    assert!(bench.rendered("dz_publisher_ingress_batch_size_count") > 0.0);
}

#[test]
fn the_queue_wait_is_observed_once_per_dequeued_event() {
    let bench = Bench::new();
    // Twelve messages in nine payloads, every one of them applied: the wait is
    // per event taken off the queue, not per payload and not per batch.
    let payloads = [
        "q:1:1 t:1:1",
        "q:1:2",
        "q:1:3 t:1:2 t:1:3",
        "q:2:1",
        "q:2:2",
        "t:2:1",
        "q:1:4",
        "q:2:3",
        "t:2:2",
    ];
    let (script, progress) = Script::new("a", &payloads);
    let out = run_to_the_end(&bench, vec![script], vec![progress]);
    assert_eq!(out.events.len(), 12);
    assert_eq!(
        bench.rendered("dz_publisher_ingress_queue_wait_seconds_count"),
        12.0
    );
    // The receipt is a wall reading taken just before, so every wait sits in
    // a bucket and none is the overflow a mispaired clock would produce.
    assert!(bench.rendered("dz_publisher_ingress_queue_wait_seconds_sum") < 10.0);
}

#[test]
fn an_inline_publisher_leaves_the_queue_wait_empty() {
    // Nothing observes it but the threaded drain, so a fresh registry renders
    // the family at zero.
    let metrics = metrics();
    let rendered = metrics.render();
    assert!(rendered.contains("# TYPE dz_publisher_ingress_queue_wait_seconds histogram"));
    let count = rendered
        .lines()
        .find(|line| line.starts_with("dz_publisher_ingress_queue_wait_seconds_count"))
        .expect("pre-created");
    assert!(count.ends_with(" 0"), "{count}");
}

#[test]
fn shutdown_applies_what_was_queued_before_the_teardown() {
    let bench = Bench::new();
    let payloads: Vec<String> = (1..=20).map(|key| format!("t:3:{key}")).collect();
    let payloads: Vec<&str> = payloads.iter().map(String::as_str).collect();
    let (script, progress) = Script::new("a", &payloads);
    let (mut connections, mut drain) = bench.spawn(vec![script], threaded::QUEUE_DEPTH);
    let mut out = Applied::default();
    bench.publisher_loop.block_on(async {
        until("all twenty queued", || {
            progress.exhausted.load(Ordering::SeqCst) && drain.queued() == 20
        })
        .await;
        assert!(out.events.is_empty(), "nothing has been applied yet");
        let held = connections.stop().await;
        assert!(held.is_empty(), "nothing waited behind a queue with room");
        assert_eq!(
            drain
                .finish(held, &bench.adapter, &mut out, threaded::DRAIN_DEADLINE)
                .await,
            0,
            "the queue did not drain to its end"
        );
    });
    assert_eq!(out.events.len(), 20);
}

#[test]
fn the_inline_helper_emits_what_the_threaded_path_emits() {
    // One connection, so the threaded path's order is the script's and the two
    // can be compared event for event: duplicates, a stale key and a repeated
    // trade included.
    let script = [
        "q:1:1 t:1:100",
        "q:1:1",
        "q:1:3 t:1:100",
        "q:1:2 t:1:101",
        "q:2:5",
        "q:1:4 q:2:5 t:2:7",
        "t:2:7 q:2:6",
    ];

    let bench = Bench::new();
    let (threaded_script, progress) = Script::new("a", &script);
    let threaded_out = run_to_the_end(&bench, vec![threaded_script], vec![progress]);

    let mut adapter = Fixture::default();
    let mut inline_out = Applied::default();
    for payload in script {
        adapter
            .on_payload(
                &Payload {
                    bytes: payload.as_bytes(),
                    recv_ts_ns: 1,
                    connection: ConnectionId::new("a"),
                },
                &mut inline_out,
            )
            .expect("parses");
    }
    assert_eq!(threaded_out.events, inline_out.events);
    assert_eq!(threaded_out.events.len(), 8);
}

#[test]
fn a_connection_whose_failure_is_fatal_is_named_when_it_gives_up() {
    struct Refused;
    impl Input for Refused {
        fn connection(&self) -> ConnectionId {
            ConnectionId::new("a")
        }
        fn connect(&mut self, _timeout: Duration) -> BoxFuture<'_, Result<(), IngressError>> {
            Box::pin(std::future::ready(Err(IngressError::fatal(
                "no such endpoint",
            ))))
        }
        fn send<'a>(
            &'a mut self,
            _message: UpstreamMessage<'a>,
        ) -> BoxFuture<'a, Result<(), IngressError>> {
            Box::pin(std::future::ready(Ok(())))
        }
        fn recv<'a>(
            &'a mut self,
            _budget: Option<Duration>,
        ) -> BoxFuture<'a, Result<Received<'a>, IngressError>> {
            Box::pin(std::future::pending())
        }
        fn shutdown(&mut self) -> BoxFuture<'_, ()> {
            Box::pin(std::future::ready(()))
        }
    }

    let bench = Bench::new();
    let _entered = bench.publisher_loop.enter();
    let (mut connections, _drain) = threaded::spawn(
        bench.workers.handle(),
        vec![(Box::new(Refused) as Box<dyn Input>, true, policy())],
        &bench.adapter,
        Arc::new(SystemClock::new()),
        Arc::new(MetricsObserver::new(Arc::clone(&bench.metrics))),
        Arc::clone(&bench.metrics),
        4,
    );
    let (connection, error) = bench
        .publisher_loop
        .block_on(connections.first_fatal_to_give_up(|_, _| panic!("it ends the process")));
    assert_eq!(connection, "a");
    assert!(error.is_fatal());
    // And a stopped set with a finished run in it stops cleanly.
    bench.publisher_loop.block_on(connections.stop());
}

#[test]
fn the_default_worker_count_is_one_per_connection_and_never_zero() {
    assert_eq!(threaded::default_decode_threads(0).get(), 1);
    let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
    let one = threaded::default_decode_threads(1).get();
    assert_eq!(one, 1);
    assert!(threaded::default_decode_threads(64).get() <= cores.max(1));
}

#[test]
fn the_batch_size_histogram_tops_out_at_the_batch_bound() {
    // `BATCH` is the one constant setting how many events a batch takes; the
    // metrics crate cannot depend on this one, so the bucket it states is held
    // to it here.
    assert_eq!(
        dz_publisher_metrics::INGRESS_BATCH_SIZE_BUCKETS.last(),
        Some(&(threaded::BATCH as f64))
    );
}

#[test]
fn shutdown_with_a_full_queue_publishes_the_held_overflow_too() {
    // A queue of four and five trades: four queued, the fifth held on the
    // connection behind them, waiting for room. Shutdown must publish all
    // five, the held one last, rather than drop what never reached the queue.
    let bench = Bench::new();
    let payloads: Vec<String> = (1..=5).map(|id| format!("t:1:{id}")).collect();
    let payloads: Vec<&str> = payloads.iter().map(String::as_str).collect();
    let (script, progress) = Script::new("a", &payloads);
    let (mut connections, mut drain) = bench.spawn(vec![script], 4);
    let mut out = Applied::default();
    bench.publisher_loop.block_on(async {
        until("four queued and the fifth read", || {
            drain.queued() == 4 && progress.delivered.load(Ordering::SeqCst) == 5
        })
        .await;
        let held = connections.stop().await;
        assert_eq!(held.len(), 1, "the fifth waited behind the full queue");
        assert_eq!(
            drain
                .finish(held, &bench.adapter, &mut out, threaded::DRAIN_DEADLINE)
                .await,
            0,
            "the drain reported everything published"
        );
    });
    let ids: Vec<u64> = out.events.iter().map(|event| key(event).2).collect();
    assert_eq!(
        ids,
        [1, 2, 3, 4, 5],
        "an event held on the connection was lost"
    );
}

#[test]
fn a_drain_cut_off_by_its_deadline_counts_what_it_left() {
    // The same full queue and held fifth, with no time to publish anything
    // beyond what is already in hand: what the deadline leaves is returned as
    // a count for the caller to name, never dropped silently.
    let bench = Bench::new();
    let payloads: Vec<String> = (1..=5).map(|id| format!("t:1:{id}")).collect();
    let payloads: Vec<&str> = payloads.iter().map(String::as_str).collect();
    let (script, progress) = Script::new("a", &payloads);
    let (mut connections, mut drain) = bench.spawn(vec![script], 4);
    let mut out = Applied::default();
    let unpublished = bench.publisher_loop.block_on(async {
        until("four queued and the fifth read", || {
            drain.queued() == 4 && progress.delivered.load(Ordering::SeqCst) == 5
        })
        .await;
        let held = connections.stop().await;
        drain
            .finish(held, &bench.adapter, &mut out, Duration::ZERO)
            .await
    });
    assert_eq!(
        out.events.len() + unpublished,
        5,
        "every event is published or counted"
    );
    assert!(
        unpublished > 0,
        "a zero deadline leaves the held event unpublished, and says so"
    );
}

/// A clock whose steady reading jumps ten seconds every time it is read, so
/// every receive is followed by the driver's upstream poll.
struct Jumping {
    steady_ns: std::sync::atomic::AtomicU64,
}

impl dz_ingress_core::Clock for Jumping {
    fn wall_ns(&self) -> u64 {
        dz_ingress_core::Clock::wall_ns(&SystemClock::new())
    }

    fn steady_ns(&self) -> u64 {
        self.steady_ns.fetch_add(10_000_000_000, Ordering::SeqCst)
    }

    fn sleep(&self, duration: Duration) -> BoxFuture<'_, ()> {
        Box::pin(tokio::time::sleep(duration))
    }
}

/// The fixture, writing upstream every time it is asked.
#[derive(Default)]
struct Polling(Fixture);

impl ThreadedAdapter for Polling {
    fn decoder(&self, conn: ConnectionId, claims: ClaimTable) -> Box<dyn Decoder> {
        self.0.decoder(conn, claims)
    }
}

impl Adapter for Polling {
    fn message_types(&self) -> &[&'static str] {
        self.0.message_types()
    }

    fn poll_listings(&mut self, out: &mut dyn ListingSink) {
        self.0.poll_listings(out);
    }

    fn poll_upstream(
        &mut self,
        _conn: ConnectionId,
        out: &mut dyn dz_adapter_core::UpstreamSink,
    ) -> Result<(), dz_adapter_core::AdapterError> {
        out.send_text("outstanding");
        Ok(())
    }

    fn on_payload(
        &mut self,
        payload: &Payload<'_>,
        out: &mut dyn EventSink,
    ) -> Result<(), ParseError> {
        self.0.on_payload(payload, out)
    }
}

/// Two payloads, then nothing; the second upstream send is fatal.
struct FatalSecondSend {
    payloads: VecDeque<Vec<u8>>,
    current: Vec<u8>,
    sends: usize,
    shut: Arc<AtomicBool>,
}

impl Input for FatalSecondSend {
    fn connection(&self) -> ConnectionId {
        ConnectionId::new("a")
    }

    fn connect(&mut self, _timeout: Duration) -> BoxFuture<'_, Result<(), IngressError>> {
        Box::pin(std::future::ready(Ok(())))
    }

    fn send<'a>(
        &'a mut self,
        _message: UpstreamMessage<'a>,
    ) -> BoxFuture<'a, Result<(), IngressError>> {
        self.sends += 1;
        let result = if self.sends < 2 {
            Ok(())
        } else {
            Err(IngressError::fatal("the transport cannot carry it"))
        };
        Box::pin(std::future::ready(result))
    }

    fn recv<'a>(
        &'a mut self,
        _budget: Option<Duration>,
    ) -> BoxFuture<'a, Result<Received<'a>, IngressError>> {
        Box::pin(async move {
            match self.payloads.pop_front() {
                Some(payload) => {
                    self.current = payload;
                    Ok(Received::Payload {
                        bytes: &self.current,
                        ts_ns: None,
                    })
                }
                None => std::future::pending().await,
            }
        })
    }

    fn shutdown(&mut self) -> BoxFuture<'_, ()> {
        self.shut.store(true, Ordering::SeqCst);
        Box::pin(std::future::ready(()))
    }
}

#[test]
fn a_connection_ending_mid_session_hands_its_held_events_to_the_loop_in_order() {
    // A queue of one. The first trade is queued; the second, decoded while the
    // queue is full, is held; the upstream poll after it fails fatally and the
    // connection ends while the publisher carries on. Its held trade must
    // still reach the loop, after the queued one.
    let bench = Bench::new();
    let shut = Arc::new(AtomicBool::new(false));
    let input = FatalSecondSend {
        payloads: ["t:1:1", "t:1:2"]
            .iter()
            .map(|p| p.as_bytes().to_vec())
            .collect(),
        current: Vec::new(),
        sends: 0,
        shut: Arc::clone(&shut),
    };
    let adapter: SharedThreadedAdapter = Arc::new(Mutex::new(Box::new(Polling::default())));
    let (_connections, mut drain) = {
        let _entered = bench.publisher_loop.enter();
        threaded::spawn(
            bench.workers.handle(),
            vec![(Box::new(input) as Box<dyn Input>, false, policy())],
            &adapter,
            Arc::new(Jumping {
                steady_ns: std::sync::atomic::AtomicU64::new(0),
            }),
            Arc::new(MetricsObserver::new(Arc::clone(&bench.metrics))),
            Arc::clone(&bench.metrics),
            1,
        )
    };
    let mut out = Applied::default();
    bench.publisher_loop.block_on(async {
        until("the connection ended", || shut.load(Ordering::SeqCst)).await;
        // Drain until every connection's hold on the queue is gone.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            match tokio::time::timeout_at(deadline, drain.recv()).await {
                Ok(0) => break,
                Ok(_) => drain.apply(&adapter, &mut out),
                Err(_) => panic!("the connection never let go of the queue"),
            }
        }
    });
    let ids: Vec<u64> = out.events.iter().map(|event| key(event).2).collect();
    assert_eq!(
        ids,
        [1, 2],
        "the held trade was lost when the connection ended"
    );
}

#[test]
fn a_drain_past_its_deadline_stops_taking_queued_batches_and_counts_them() {
    // Only queued events, several batches of them, and a deadline already
    // passed: the drain must not keep publishing ready batches past it, and
    // what it leaves is counted.
    let bench = Bench::new();
    let events = 3 * threaded::BATCH;
    let payloads: Vec<String> = (1..=events).map(|id| format!("t:1:{id}")).collect();
    let payloads: Vec<&str> = payloads.iter().map(String::as_str).collect();
    let (script, progress) = Script::new("a", &payloads);
    let (mut connections, mut drain) = bench.spawn(vec![script], threaded::QUEUE_DEPTH);
    let mut out = Applied::default();
    let unpublished = bench.publisher_loop.block_on(async {
        until("every trade queued", || {
            progress.exhausted.load(Ordering::SeqCst) && drain.queued() == events
        })
        .await;
        let held = connections.stop().await;
        assert!(held.is_empty());
        drain
            .finish(held, &bench.adapter, &mut out, Duration::ZERO)
            .await
    });
    assert_eq!(
        unpublished, events,
        "a ready batch was published past the deadline"
    );
    assert!(out.events.is_empty());
}

#[test]
fn a_trade_copy_later_than_the_identity_window_is_dropped_and_counted_once() {
    // Trades 1 to 257 on one instrument, then trade 1 again: the window has
    // let it go, so it is late. It is not published a second time, and it is
    // counted once. One connection, so the order is the script's.
    let bench = Bench::new();
    let window = dz_adapter_core::threaded::IDENTITY_WINDOW as u64;
    let mut payloads: Vec<String> = (1..=window + 1).map(|id| format!("t:1:{id}")).collect();
    payloads.push("t:1:1".to_string());
    let payloads: Vec<&str> = payloads.iter().map(String::as_str).collect();
    let (script, progress) = Script::new("a", &payloads);
    let out = run_to_the_end(&bench, vec![script], vec![progress]);
    assert_eq!(
        out.events.len() as u64,
        window + 1,
        "a late copy was published again"
    );
    assert_eq!(
        bench.rendered("dz_publisher_ingress_late_identities_total"),
        1.0
    );
    assert_eq!(bench.rendered("dz_publisher_ingress_duplicates_total"), 0.0);
}

#[test]
fn a_claim_lost_to_a_newer_generation_is_counted() {
    // View 1 saw 500,000 and never sees the restart view 0 judges. Its rising
    // 500,001 loses to the newer generation and is counted; its falling
    // 10,002 adopts it and is published.
    let bench = Bench::new();
    let (script, progress) = Script::new(
        "a",
        &[
            "g:0:1:500000",
            "g:1:1:500000",
            "r:0:1:1",
            "g:1:1:500001",
            "g:1:1:10002",
        ],
    );
    let out = run_to_the_end(&bench, vec![script], vec![progress]);
    assert_eq!(out.events.len(), 3, "500,000, 1 and 10,002");
    assert_eq!(
        bench.rendered("dz_publisher_ingress_claims_lost_to_newer_generation_total"),
        1.0
    );
}

#[test]
fn an_intent_pushed_twice_is_published_twice() {
    // The runtime holds no dedupe for an intent: the adapter claims each
    // action in its decoder. A decoder that pushes one twice has both
    // published, and nothing is counted as a duplicate.
    let bench = Bench::new();
    let (script, progress) = Script::new("a", &["i:1:5 i:1:5"]);
    let out = run_to_the_end(&bench, vec![script], vec![progress]);
    assert_eq!(out.intents, [5, 5]);
    assert_eq!(bench.rendered("dz_publisher_ingress_duplicates_total"), 0.0);
}

#[test]
fn the_queue_wait_is_observed_once_per_dequeued_intent() {
    // Five intents and two events in four payloads: an intent is an item
    // taken off the queue like an event, and its wait is observed the same
    // way.
    let bench = Bench::new();
    let payloads = ["i:1:1 i:1:2", "q:1:1", "i:2:3", "i:1:4 t:1:1 i:1:5"];
    let (script, progress) = Script::new("a", &payloads);
    let out = run_to_the_end(&bench, vec![script], vec![progress]);
    assert_eq!(out.intents, [1, 2, 3, 4, 5]);
    assert_eq!(out.events.len(), 2);
    assert_eq!(
        bench.rendered("dz_publisher_ingress_queue_wait_seconds_count"),
        7.0
    );
}

#[test]
fn shutdown_publishes_held_intents_after_queued_ones() {
    // A queue of four and six intents: four queued, the rest held on the
    // connection behind them. Shutdown publishes every one, the held ones
    // last, rather than drop what never reached the queue.
    let bench = Bench::new();
    let payloads = ["i:1:1", "i:1:2", "i:1:3", "i:1:4", "i:1:5 i:1:6"];
    let (script, progress) = Script::new("a", &payloads);
    let (mut connections, mut drain) = bench.spawn(vec![script], 4);
    let mut out = Applied::default();
    bench.publisher_loop.block_on(async {
        until("four queued and the fifth payload read", || {
            drain.queued() == 4 && progress.delivered.load(Ordering::SeqCst) == 5
        })
        .await;
        let held = connections.stop().await;
        assert_eq!(held.len(), 2, "two intents waited behind the full queue");
        assert_eq!(
            drain
                .finish(held, &bench.adapter, &mut out, threaded::DRAIN_DEADLINE)
                .await,
            0,
            "the drain reported everything published"
        );
    });
    assert_eq!(
        out.intents,
        [1, 2, 3, 4, 5, 6],
        "an intent held on the connection was lost"
    );
}

/// The sink the loop applies into, recording what reached the publisher in
/// order and passing every call on to it.
struct Tap<'a> {
    publisher: &'a mut dyn EventSink,
    /// `('q', update id)`, `('t', trade id)` or `('i', action tag)`.
    sequence: Vec<(char, u64)>,
}

impl EventSink for Tap<'_> {
    fn upstream_message(&mut self, message_type: &'static str) {
        self.publisher.upstream_message(message_type);
    }

    fn upstream_identity(&mut self, sid: Option<u64>, seq: Option<u64>) {
        self.publisher.upstream_identity(sid, seq);
    }

    fn event(&mut self, event: Event<'_>) {
        self.sequence.push(match event {
            Event::Quote {
                venue_update_id: Some(id),
                ..
            } => ('q', id),
            Event::Trade {
                trade_id: Some(id), ..
            } => ('t', id),
            Event::Intent(intent) => ('i', intent.action_tag.get()),
            other => panic!("the fixture emits no {other:?}"),
        });
        self.publisher.event(event);
    }

    fn batch_boundary(&mut self, batch_id: Option<u64>, batch_ts_ns: u64) {
        self.publisher.batch_boundary(batch_id, batch_ts_ns);
    }

    fn payload_scope(&mut self, recv_ts_ns: Option<u64>) {
        self.publisher.payload_scope(recv_ts_ns);
    }

    fn drained(&mut self) {
        self.publisher.drained();
    }

    fn desynchronised(&mut self, instrument: InstrumentRef, reason: dz_adapter_core::Desync) {
        self.publisher.desynchronised(instrument, reason);
    }

    fn book_lost(&mut self, reason: dz_adapter_core::Desync) {
        self.publisher.book_lost(reason);
    }
}

/// Ten payloads of ten intents each, a quote after the fourth and a trade
/// after the eighth, on two instruments; and the order they were pushed in.
/// The first payload waits on the latch after six items, four of which fill
/// a queue of four.
fn interleaved_script(first_tag: u64) -> (Vec<String>, Vec<(char, u64)>) {
    let mut payloads = Vec::new();
    let mut pushed = Vec::new();
    for p in 0..10u64 {
        let mut messages = Vec::new();
        for j in 0..10u64 {
            let tag = first_tag + p * 10 + j;
            messages.push(format!("i:{}:{tag}", p % 2));
            pushed.push(('i', tag));
            if j == 3 {
                messages.push(format!("q:{}:{}", p % 2, p + 1));
                pushed.push(('q', p + 1));
            }
            if j == 4 && p == 0 {
                messages.push("w".to_owned());
            }
            if j == 7 {
                messages.push(format!("t:{}:{}", p % 2, p + 1));
                pushed.push(('t', p + 1));
            }
        }
        payloads.push(messages.join(" "));
    }
    (payloads, pushed)
}

/// Hold every decoder of `connections` at its latch with the queue of four
/// full, take one batch, then open the latch. A decoder resumes with items
/// held behind a queue that now has room: the moment an `Outbox` that sent a
/// new item ahead of them would reorder its connection.
async fn hold_then_release(
    drain: &mut Drain,
    latch: &Latch,
    connections: usize,
    apply: &mut dyn FnMut(&mut Drain),
) {
    until(
        "every decoder held at the latch with the queue full",
        || latch.reached.load(Ordering::SeqCst) == connections && drain.queued() == 4,
    )
    .await;
    assert_eq!(drain.recv().await, 4);
    apply(drain);
    latch.open();
}

#[test]
fn a_threaded_adapter_publishes_intents_in_push_order() {
    // One connection on a real worker thread, a queue of four, quotes and
    // trades among a hundred intents. The publisher is handed them in push
    // order, each feed's wire carries its own in that order, and the two
    // feeds' messages keep their order relative to each other in the sink.
    let latch = Arc::new(Latch::default());
    let bench = Bench::over(Fixture {
        inline: None,
        latch: Some(Arc::clone(&latch)),
    });
    let _opens = OpensOnDrop(Arc::clone(&latch));
    let mut h = harness::harness_publishing(&[harness::feed(), harness::order_intent_feed()], 16);
    let mut listings = harness::FakeAdapter::new(&["A-B", "C-D"]);
    h.publisher.poll_listings(&mut listings);
    h.publisher.send_live_per_batch();

    let (payloads, pushed) = interleaved_script(1);
    let payloads: Vec<&str> = payloads.iter().map(String::as_str).collect();
    let (script, _progress) = Script::new("a", &payloads);
    let (mut connections, mut drain) = bench.spawn(vec![script], 4);
    let mut tap = Tap {
        publisher: &mut h.publisher,
        sequence: Vec::new(),
    };
    bench.publisher_loop.block_on(async {
        hold_then_release(&mut drain, &latch, 1, &mut |drain| {
            drain.apply(&bench.adapter, &mut tap);
        })
        .await;
        while tap.sequence.len() < pushed.len() {
            let taken = tokio::time::timeout(Duration::from_secs(10), drain.recv())
                .await
                .expect("the rest arrives");
            assert!(taken > 0);
            drain.apply(&bench.adapter, &mut tap);
        }
        connections.stop().await;
    });
    assert_eq!(
        tap.sequence, pushed,
        "the publisher was handed them out of order"
    );

    let intents_pushed: Vec<u64> = pushed
        .iter()
        .filter(|(kind, _)| *kind == 'i')
        .map(|(_, tag)| *tag)
        .collect();
    assert_eq!(intents_pushed.len(), 100);
    let on_the_wire: Vec<u64> = h
        .intent
        .as_ref()
        .expect("an order-intent feed")
        .mktdata
        .messages()
        .into_iter()
        .filter(|(type_id, _)| *type_id == 0x30)
        .map(|(_, bytes)| {
            dz_edge_order_intent::OrderNew::decode(&bytes)
                .expect("composed")
                .action_tag
        })
        .collect();
    assert_eq!(on_the_wire, intents_pushed);

    let book_pushed: Vec<(char, u64)> = pushed
        .iter()
        .copied()
        .filter(|(kind, _)| *kind != 'i')
        .collect();
    let book_on_the_wire: Vec<(char, u64)> = h
        .tob
        .as_ref()
        .expect("a top-of-book feed")
        .mktdata
        .messages()
        .into_iter()
        .filter_map(|(type_id, bytes)| match type_id {
            0x03 => {
                let quote = dz_edge_tob::Quote::decode(&bytes).expect("composed");
                // The fixture's bid is the update id, at exponent 0.
                Some(('q', quote.bid_price as u64 / 100))
            }
            0x04 => Some((
                't',
                dz_edge_tob::Trade::decode(&bytes)
                    .expect("composed")
                    .trade_id,
            )),
            _ => None,
        })
        .collect();
    assert_eq!(book_on_the_wire, book_pushed);
}

#[test]
fn intents_from_two_connections_keep_each_connections_order() {
    // Two connections, each held mid-payload with intents behind a full
    // queue. Across connections the order is arrival; within each, it is the
    // order its decoder pushed.
    let latch = Arc::new(Latch::default());
    let bench = Bench::over(Fixture {
        inline: None,
        latch: Some(Arc::clone(&latch)),
    });
    let _opens = OpensOnDrop(Arc::clone(&latch));
    let (a, pushed_a) = interleaved_script(1);
    let (b, pushed_b) = interleaved_script(1_001);
    let a: Vec<&str> = a.iter().map(String::as_str).collect();
    let b: Vec<&str> = b.iter().map(String::as_str).collect();
    let (script_a, _) = Script::new("a", &a);
    let (script_b, _) = Script::new("b", &b);
    let (mut connections, mut drain) = bench.spawn(vec![script_a, script_b], 4);
    let mut out = Applied::default();
    bench.publisher_loop.block_on(async {
        hold_then_release(&mut drain, &latch, 2, &mut |drain| {
            drain.apply(&bench.adapter, &mut out);
        })
        .await;
        while out.intents.len() < 200 {
            let taken = tokio::time::timeout(Duration::from_secs(10), drain.recv())
                .await
                .expect("the rest arrives");
            assert!(taken > 0);
            drain.apply(&bench.adapter, &mut out);
        }
        connections.stop().await;
    });
    let tags = |pushed: &[(char, u64)]| -> Vec<u64> {
        pushed
            .iter()
            .filter(|(kind, _)| *kind == 'i')
            .map(|(_, tag)| *tag)
            .collect()
    };
    let from_a: Vec<u64> = out.intents.iter().copied().filter(|t| *t < 1_001).collect();
    let from_b: Vec<u64> = out
        .intents
        .iter()
        .copied()
        .filter(|t| *t >= 1_001)
        .collect();
    assert_eq!(from_a, tags(&pushed_a), "connection a's intents reordered");
    assert_eq!(from_b, tags(&pushed_b), "connection b's intents reordered");
}

#[test]
fn two_connections_delivering_one_action_publish_it_once_and_count_the_copy() {
    // The adapter's dedupe, through the queue: two connections deliver the
    // same four actions, interleaved, on real worker threads. Each decoder
    // claims an action in the table they share before its recovery. Each
    // action's intents are published once, each lost claim is counted as a
    // duplicate, and the recovery ran once per action.
    let actions = claimed_actions::Actions::new();
    let recoveries = actions.recoveries();
    let bench = Bench::over(actions);
    let a = ["a:1:1000:0:3", "a:2:2000:1:2", "a:3:3000:0:1 a:4:3500:1:4"];
    let b = ["a:1:1000:0:3 a:2:2000:1:2", "a:3:3000:0:1", "a:4:3500:1:4"];
    let (script_a, progress_a) = Script::new("a", &a);
    let (script_b, progress_b) = Script::new("b", &b);
    let out = run_to_the_end(
        &bench,
        vec![script_a, script_b],
        vec![progress_a, progress_b],
    );
    let mut published = out.intents.clone();
    published.sort_unstable();
    assert_eq!(published, [1, 1, 1, 2, 2, 3, 4, 4, 4, 4]);
    assert_eq!(bench.rendered("dz_publisher_ingress_duplicates_total"), 4.0);
    assert_eq!(recoveries.load(Ordering::SeqCst), 4);
}

#[test]
fn a_refused_intent_is_a_parse_error_and_its_neighbors_still_publish() {
    // A text price, refused at the connection's sink, between two actions in
    // its payload and before one in the next. The payload is counted as one
    // schema parse error, and every other action's intents are published.
    let bench = Bench::over(claimed_actions::Actions::new());
    let (script, progress) = Script::new(
        "a",
        &["a:1:1000:0:2 x:2:1500:0 a:3:2000:0:1", "a:4:2500:1:1"],
    );
    let out = run_to_the_end(&bench, vec![script], vec![progress]);
    assert_eq!(out.intents, [1, 1, 3, 4]);
    assert_eq!(
        bench.rendered("dz_publisher_ingress_parse_errors_total{reason=\"schema\""),
        1.0
    );
}

/// One connection's recording for the model parity test: a copy of an
/// action the adapter drops, an action whose price is left as text, and an
/// action of forty entries, more than one batch.
const PARITY_RECORDING: [&str; 5] = [
    "a:1:1000:0:3",
    "a:1:1000:0:3 a:2:2000:1:2",
    "x:3:2500:0",
    "a:4:3000:0:40",
    "a:2:2000:1:2 a:5:3500:1:5",
];

/// A publisher whose only feed is order-intent, with the two instruments the
/// recording names.
fn intent_publisher() -> harness::Harness {
    let mut h = harness::harness(harness::order_intent_feed());
    let mut listings = harness::FakeAdapter::new(&["A-B", "C-D"]);
    h.publisher.poll_listings(&mut listings);
    h
}

#[test]
fn the_inline_and_threaded_models_publish_the_same_intent_messages() {
    // One recording, once through `Inline` and once through the threaded
    // runtime, each into its own composed order-intent feed. The same
    // messages leave in the same order, byte for byte from each Type ID on.
    // The datagram headers are not compared: inline flushes when its input
    // drains, threaded once per batch of at most `BATCH`, so the forty-entry
    // action leaves in different datagrams with different sequence numbers
    // and send timestamps.
    let mut inline = intent_publisher();
    let mut adapter = claimed_actions::Actions::new();
    for bytes in PARITY_RECORDING {
        // The text-price action is a parse error on both models.
        let _ = adapter.on_payload(
            &Payload {
                bytes: bytes.as_bytes(),
                recv_ts_ns: 1_700_000_000_000_000_000,
                connection: ConnectionId::new("a"),
            },
            &mut inline.publisher,
        );
    }
    inline.publisher.drained();

    let mut threaded = intent_publisher();
    threaded.publisher.send_live_per_batch();
    let bench = Bench::over(claimed_actions::Actions::new());
    let (script, progress) = Script::new("a", &PARITY_RECORDING);
    run_into(
        &bench,
        vec![script],
        vec![progress],
        &mut threaded.publisher,
    );

    let messages = |h: &harness::Harness| {
        h.intent
            .as_ref()
            .expect("an order-intent feed")
            .mktdata
            .messages()
    };
    let inline_messages = messages(&inline);
    assert_eq!(inline_messages.len(), 3 + 2 + 40 + 5);
    assert_eq!(messages(&threaded), inline_messages);
    // And the datagrams do differ: inline packs the fifty to the MTU and
    // leaves the last five partial; threaded leaves a partial datagram at the
    // end of the first batch of thirty-two.
    let per_datagram = |h: &harness::Harness| -> Vec<usize> {
        h.intent
            .as_ref()
            .expect("an order-intent feed")
            .mktdata
            .datagram_type_ids()
            .iter()
            .map(Vec::len)
            .collect()
    };
    assert_eq!(per_datagram(&inline), [9, 9, 9, 9, 9, 5]);
    assert_eq!(per_datagram(&threaded), [9, 9, 9, 5, 9, 9]);
}

#[test]
fn a_slow_decode_does_not_hold_the_tick() {
    // A decoder held inside `decode`, as a payload of hundreds of actions
    // holds one for their recovery. Meanwhile the loop ticks on a manual
    // clock and the idle intent channel heartbeats, because the decode is on
    // its connection's worker thread and not the loop's. Opened, the
    // payload's intents are published.
    let latch = Arc::new(Latch::default());
    let bench = Bench::over(Fixture {
        inline: None,
        latch: Some(Arc::clone(&latch)),
    });
    let _opens = OpensOnDrop(Arc::clone(&latch));
    let mut h = intent_publisher();
    h.publisher.send_live_per_batch();
    let (script, _progress) = Script::new("a", &["w i:0:1 i:0:2 i:0:3"]);
    let (mut connections, mut drain) = bench.spawn(vec![script], threaded::QUEUE_DEPTH);
    let heartbeats = |h: &harness::Harness| {
        h.intent
            .as_ref()
            .expect("an order-intent feed")
            .mktdata
            .type_ids()
            .iter()
            .filter(|type_id| **type_id == 0x01)
            .count()
    };
    bench.publisher_loop.block_on(async {
        until("the decoder is held", || {
            latch.reached.load(Ordering::SeqCst) == 1
        })
        .await;
        // Counted only while the decoder is still held. A decoder on the
        // loop's thread holds it until the latch gives up, so the loop
        // never runs while it waits and nothing is counted.
        let mut while_held = 0;
        for _ in 0..3 {
            h.clock.advance(Duration::from_millis(1_100));
            let _ = h.publisher.tick();
            tokio::task::yield_now().await;
            if latch.waiting.load(Ordering::SeqCst) == 1 {
                while_held = heartbeats(&h);
            }
        }
        assert_eq!(
            while_held, 3,
            "the idle channel did not heartbeat while the decode was held"
        );
        latch.open();
        let mut out = Tap {
            publisher: &mut h.publisher,
            sequence: Vec::new(),
        };
        while out.sequence.len() < 3 {
            let taken = tokio::time::timeout(Duration::from_secs(10), drain.recv())
                .await
                .expect("the payload's intents arrive");
            assert!(taken > 0);
            drain.apply(&bench.adapter, &mut out);
        }
        assert_eq!(out.sequence, [('i', 1), ('i', 2), ('i', 3)]);
        connections.stop().await;
    });
    let published: Vec<u64> = h
        .intent
        .as_ref()
        .expect("an order-intent feed")
        .mktdata
        .messages()
        .into_iter()
        .filter(|(type_id, _)| *type_id == 0x30)
        .map(|(_, bytes)| {
            dz_edge_order_intent::OrderNew::decode(&bytes)
                .expect("composed")
                .action_tag
        })
        .collect();
    assert_eq!(published, [1, 2, 3]);
}
