//! The threaded input model: connections decoding on their own tasks, a bounded
//! queue, and the loop's dedupe. Driven through `threaded::spawn` with scripted
//! transports and a recording sink, on real worker threads, because the
//! property worth asserting is what survives a real race. The tests of the
//! connection callbacks' order are the exception: they run the connections on
//! the test's own runtime, with its clock paused, so the loop can be held
//! while a connection goes as far as it can, and no test waits on wall time.

mod harness;

#[path = "../../../adapter/dz-adapter-core/tests/claimed_actions/mod.rs"]
mod claimed_actions;

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dz_adapter_core::threaded::{Inline, RECORDS_IN_FLIGHT, RECORDS_PER_PAYLOAD};
use dz_adapter_core::{
    ActionEntry, ActionTag, Adapter, Aggressor, ClaimTable, ConnectionId, DecodedRecord,
    DecodedSink, Decoder, Event, EventSink, Grouping, InstrumentRef, Intent, IntentKind,
    ListingSink, Order, OrderFlags, OrderTerms, OrderType, ParseError, Payload, Record, Scalar,
    Side, SideUpdate, ThreadedAdapter, TimeInForce, TradeFlags,
};
use dz_edge_core::PortRole;
use dz_ingress_core::{
    BackoffPolicy, BoxFuture, IngressError, Input, Policy, Received, UpstreamMessage,
};
use dz_publisher_metrics::{PublisherMetrics, PublisherMetricsConfig};
use dz_publisher_runtime::threaded::{self, BatchSink, Connections, Drain};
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

impl BatchSink for Applied {}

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
fn run_into(bench: &Bench, scripts: Vec<Script>, progress: Vec<Progress>, out: &mut dyn BatchSink) {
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
fn a_shutdown_cut_off_by_its_deadline_ends_drained() {
    // A batch can end with `batch_applied` and leave a held feed's datagram
    // open. The deadline return must still end drained, so that datagram
    // leaves where its latency is observed, not in the teardown's flush.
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
        let held = connections.stop().await;
        assert_eq!(
            drain
                .finish(held, &bench.adapter, &mut out, Duration::ZERO)
                .await,
            20,
            "a zero deadline publishes nothing"
        );
    });
    assert!(out.events.is_empty());
    assert_eq!(out.flushes, 1, "the deadline return did not end drained");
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
    publisher: &'a mut dyn BatchSink,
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

impl BatchSink for Tap<'_> {
    fn batch_applied(&mut self) {
        self.publisher.batch_applied();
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
    // messages leave in the same order, byte for byte from each Type ID on,
    // and in the same datagrams. The datagram headers are not compared: their
    // send timestamps differ.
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
    // Both pack the fifty to the MTU and leave the last five partial. The
    // threaded loop's first batch of thirty-two ends with more queued, so its
    // open datagram waits for the next batch, which drains the queue (#327).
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
    assert_eq!(per_datagram(&threaded), [9, 9, 9, 9, 9, 5]);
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

/// How one session of a [`Sessions`] transport ends.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Ending {
    /// The receive after the last payload fails with `remote_close`.
    Close,
    /// The upstream poll after the last payload fails to send, with
    /// `remote_close`. So the session ends right after that payload's
    /// decode, while what the decode could not queue is still held.
    Send,
    /// The last session: it waits for ever after its payloads.
    Last,
}

/// What a [`Sessions`] transport has done, for the test to read.
#[derive(Default)]
struct Seen {
    connects: AtomicUsize,
    shutdowns: AtomicUsize,
    /// Payloads delivered, across every session.
    received: AtomicUsize,
}

/// A transport whose every connect starts the next scripted session.
struct Sessions {
    name: &'static str,
    sessions: VecDeque<(VecDeque<Vec<u8>>, Ending)>,
    payloads: VecDeque<Vec<u8>>,
    ending: Ending,
    current: Vec<u8>,
    seen: Arc<Seen>,
}

impl Sessions {
    fn new(name: &'static str, sessions: &[(&[&str], Ending)]) -> (Self, Arc<Seen>) {
        let seen = Arc::new(Seen::default());
        (
            Self {
                name,
                sessions: sessions
                    .iter()
                    .map(|(payloads, ending)| {
                        (
                            payloads.iter().map(|p| p.as_bytes().to_vec()).collect(),
                            *ending,
                        )
                    })
                    .collect(),
                payloads: VecDeque::new(),
                ending: Ending::Last,
                current: Vec::new(),
                seen: Arc::clone(&seen),
            },
            seen,
        )
    }

    fn ended() -> IngressError {
        IngressError::ended(dz_adapter_core::DisconnectReason::RemoteClose, "closed")
    }
}

impl Input for Sessions {
    fn connection(&self) -> ConnectionId {
        ConnectionId::new(self.name)
    }

    fn connect(&mut self, _timeout: Duration) -> BoxFuture<'_, Result<(), IngressError>> {
        self.seen.connects.fetch_add(1, Ordering::SeqCst);
        let Some((payloads, ending)) = self.sessions.pop_front() else {
            // Past the script: a connect that never completes, so a test
            // that reconnects more often than it scripted fails on what it
            // logged rather than on a spinning driver.
            return Box::pin(std::future::pending());
        };
        self.payloads = payloads;
        self.ending = ending;
        Box::pin(std::future::ready(Ok(())))
    }

    fn send<'a>(
        &'a mut self,
        _message: UpstreamMessage<'a>,
    ) -> BoxFuture<'a, Result<(), IngressError>> {
        let result = if self.payloads.is_empty() && self.ending == Ending::Send {
            Err(Self::ended())
        } else {
            Ok(())
        };
        Box::pin(std::future::ready(result))
    }

    fn recv<'a>(
        &'a mut self,
        _budget: Option<Duration>,
    ) -> BoxFuture<'a, Result<Received<'a>, IngressError>> {
        Box::pin(async move {
            if let Some(payload) = self.payloads.pop_front() {
                self.current = payload;
                self.seen.received.fetch_add(1, Ordering::SeqCst);
                return Ok(Received::Payload {
                    bytes: &self.current,
                    ts_ns: None,
                });
            }
            match self.ending {
                Ending::Close => Err(Self::ended()),
                Ending::Send | Ending::Last => std::future::pending().await,
            }
        })
    }

    fn shutdown(&mut self) -> BoxFuture<'_, ()> {
        self.seen.shutdowns.fetch_add(1, Ordering::SeqCst);
        Box::pin(std::future::ready(()))
    }
}

/// The fixture's decoder, behind an adapter that logs every connection
/// callback and every applied event with its connection, in the order the
/// adapter saw them: `a connect`, `a t1`, `a disconnect remote_close`.
struct Recorder {
    log: Arc<Mutex<Vec<String>>>,
    /// Which connects, counted from one, have `on_connected` fail.
    refused: Vec<usize>,
    connects: usize,
}

impl Recorder {
    fn new(refused: &[usize]) -> (Self, Arc<Mutex<Vec<String>>>) {
        let log = Arc::new(Mutex::new(Vec::new()));
        (
            Self {
                log: Arc::clone(&log),
                refused: refused.to_vec(),
                connects: 0,
            },
            log,
        )
    }

    fn note(&self, entry: String) {
        self.log
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(entry);
    }
}

impl ThreadedAdapter for Recorder {
    fn decoder(&self, _conn: ConnectionId, claims: ClaimTable) -> Box<dyn Decoder> {
        Box::new(FixtureDecoder {
            claims,
            latch: None,
            views: Default::default(),
        })
    }

    fn on_decoded(&mut self, decoded: &dz_adapter_core::Decoded, out: &mut dyn EventSink) {
        let (_, kind, key) = key(&decoded.event);
        self.note(format!("{} {kind}{key}", decoded.connection));
        out.event(decoded.event);
    }
}

impl Adapter for Recorder {
    fn message_types(&self) -> &[&'static str] {
        &["m"]
    }

    fn poll_listings(&mut self, _out: &mut dyn ListingSink) {}

    fn on_connected(
        &mut self,
        conn: ConnectionId,
        _out: &mut dyn dz_adapter_core::UpstreamSink,
    ) -> Result<(), dz_adapter_core::AdapterError> {
        self.connects += 1;
        if self.refused.contains(&self.connects) {
            self.note(format!("{conn} connect refused"));
            return Err(dz_adapter_core::AdapterError::NotReady {
                detail: "refused by the test",
            });
        }
        self.note(format!("{conn} connect"));
        Ok(())
    }

    fn poll_upstream(
        &mut self,
        _conn: ConnectionId,
        out: &mut dyn dz_adapter_core::UpstreamSink,
    ) -> Result<(), dz_adapter_core::AdapterError> {
        out.send_text("poll");
        Ok(())
    }

    fn on_disconnected(&mut self, conn: ConnectionId, reason: dz_adapter_core::DisconnectReason) {
        self.note(format!("{conn} disconnect {}", reason.as_str()));
    }

    fn on_payload(
        &mut self,
        _payload: &Payload<'_>,
        _out: &mut dyn EventSink,
    ) -> Result<(), ParseError> {
        unreachable!("the threaded runtime never calls it")
    }
}

/// Spawn `inputs` on the test's own runtime, whose clock is paused, so the
/// connections and the loop share one thread and every wait is on that
/// clock. The upstream poll follows every payload: [`Jumping`] moves the
/// steady reading past `UPSTREAM_POLL` at each read.
fn spawn_here(
    inputs: Vec<Sessions>,
    adapter: &SharedThreadedAdapter,
    metrics: &Arc<PublisherMetrics>,
    depth: usize,
) -> (Connections, Drain) {
    spawn_inputs_here(
        inputs
            .into_iter()
            .map(|input| Box::new(input) as Box<dyn Input>)
            .collect(),
        adapter,
        metrics,
        depth,
    )
}

/// [`spawn_here`], for any transports.
fn spawn_inputs_here(
    inputs: Vec<Box<dyn Input>>,
    adapter: &SharedThreadedAdapter,
    metrics: &Arc<PublisherMetrics>,
    depth: usize,
) -> (Connections, Drain) {
    threaded::spawn(
        &tokio::runtime::Handle::current(),
        inputs
            .into_iter()
            .map(|input| (input, true, policy()))
            .collect(),
        adapter,
        Arc::new(Jumping {
            steady_ns: std::sync::atomic::AtomicU64::new(0),
        }),
        Arc::new(MetricsObserver::new(Arc::clone(metrics))),
        Arc::clone(metrics),
        depth,
    )
}

/// Let every connection task run until it waits on something other than
/// time. The clock is paused, so this takes no wall time: tokio moves it
/// on only when every task is idle, past each backoff, to here.
async fn settle() {
    tokio::time::sleep(Duration::from_secs(1)).await;
}

/// Take and apply batches until `done`. On the paused clock, a loop that
/// would wait for ever times out as soon as every task is idle.
async fn apply_until(
    drain: &mut Drain,
    adapter: &SharedThreadedAdapter,
    out: &mut dyn BatchSink,
    done: impl Fn() -> bool,
) {
    tokio::time::timeout(Duration::from_secs(60), async {
        while !done() {
            assert!(drain.recv().await > 0, "every connection let go");
            drain.apply(adapter, out);
        }
    })
    .await
    .expect("the loop waited for ever");
}

fn logged(log: &Mutex<Vec<String>>) -> Vec<String> {
    log.lock().unwrap_or_else(|e| e.into_inner()).clone()
}

fn last_logged_is(log: &Mutex<Vec<String>>, entry: &str) -> bool {
    log.lock()
        .unwrap_or_else(|e| e.into_inner())
        .last()
        .is_some_and(|last| last == entry)
}

#[tokio::test(start_paused = true)]
async fn a_reconnect_comes_after_the_old_sessions_events_and_disconnect() {
    // Events, a remote close, a reconnect and events, on one connection. The
    // loop is held until the connection has gone as far as it can, so a
    // disconnect or a reconnect that does not wait for the loop is logged
    // ahead of the old session's events.
    let (recorder, log) = Recorder::new(&[]);
    let adapter: SharedThreadedAdapter = Arc::new(Mutex::new(Box::new(recorder)));
    let metrics = metrics();
    let (input, seen) = Sessions::new(
        "a",
        &[
            (&["t:1:1", "t:1:2"], Ending::Close),
            (&["t:1:3"], Ending::Last),
        ],
    );
    let (mut connections, mut drain) =
        spawn_here(vec![input], &adapter, &metrics, threaded::QUEUE_DEPTH);
    settle().await;
    assert_eq!(
        seen.shutdowns.load(Ordering::SeqCst),
        1,
        "session one ended"
    );
    let mut out = Applied::default();
    apply_until(&mut drain, &adapter, &mut out, || {
        last_logged_is(&log, "a t3")
    })
    .await;
    assert_eq!(
        logged(&log),
        [
            "a connect",
            "a t1",
            "a t2",
            "a disconnect remote_close",
            "a connect",
            "a t3"
        ]
    );
    connections.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_disconnect_with_events_held_behind_a_full_queue_comes_after_them() {
    // A queue of two. The session's last payload decodes three trades, which
    // are held behind the two queued, and the upstream poll after it ends the
    // session: `end` runs while the three are held.
    let (recorder, log) = Recorder::new(&[]);
    let adapter: SharedThreadedAdapter = Arc::new(Mutex::new(Box::new(recorder)));
    let metrics = metrics();
    let (input, seen) = Sessions::new(
        "a",
        &[
            (&["t:1:1", "t:1:2", "t:1:3 t:1:4 t:1:5"], Ending::Send),
            (&["t:1:6"], Ending::Last),
        ],
    );
    let (mut connections, mut drain) = spawn_here(vec![input], &adapter, &metrics, 2);
    settle().await;
    assert_eq!(
        seen.shutdowns.load(Ordering::SeqCst),
        1,
        "session one ended"
    );
    assert_eq!(drain.queued(), 2, "the queue is full");
    let mut out = Applied::default();
    apply_until(&mut drain, &adapter, &mut out, || {
        last_logged_is(&log, "a t6")
    })
    .await;
    assert_eq!(
        logged(&log),
        [
            "a connect",
            "a t1",
            "a t2",
            "a t3",
            "a t4",
            "a t5",
            "a disconnect remote_close",
            "a connect",
            "a t6"
        ]
    );
    connections.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_reconnect_waits_for_old_session_events_the_loop_dropped() {
    // The old session's last trade is a copy the loop's dedupe drops. It
    // never reaches the adapter, and the connection still reconnects once
    // the loop has taken it, rather than waiting for ever on a count that
    // only items reaching the adapter advance.
    let (recorder, log) = Recorder::new(&[]);
    let adapter: SharedThreadedAdapter = Arc::new(Mutex::new(Box::new(recorder)));
    let metrics = metrics();
    let (input, _seen) = Sessions::new(
        "a",
        &[
            (&["t:1:1", "t:1:1"], Ending::Close),
            (&["t:1:2"], Ending::Last),
        ],
    );
    let (mut connections, mut drain) =
        spawn_here(vec![input], &adapter, &metrics, threaded::QUEUE_DEPTH);
    settle().await;
    let mut out = Applied::default();
    apply_until(&mut drain, &adapter, &mut out, || {
        last_logged_is(&log, "a t2")
    })
    .await;
    assert_eq!(
        logged(&log),
        [
            "a connect",
            "a t1",
            "a disconnect remote_close",
            "a connect",
            "a t2"
        ]
    );
    let rendered = metrics.render();
    assert!(
        rendered.lines().any(
            |line| line.starts_with("dz_publisher_ingress_duplicates_total{")
                && line.ends_with(" 1")
        ),
        "the copy was not dropped by the loop:\n{rendered}"
    );
    connections.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_refused_on_connected_still_gets_its_disconnect_on_the_loop() {
    // The second connect's `on_connected` fails. The driver still pairs it
    // with a disconnect, which is queued and reaches the adapter only when
    // the loop takes it, and the third connect waits for that.
    let (recorder, log) = Recorder::new(&[2]);
    let adapter: SharedThreadedAdapter = Arc::new(Mutex::new(Box::new(recorder)));
    let metrics = metrics();
    let (input, _seen) = Sessions::new(
        "a",
        &[
            (&["t:1:1"], Ending::Close),
            (&[], Ending::Close),
            (&["t:1:2"], Ending::Last),
        ],
    );
    let (mut connections, mut drain) =
        spawn_here(vec![input], &adapter, &metrics, threaded::QUEUE_DEPTH);
    settle().await;
    assert_eq!(logged(&log), ["a connect"], "the loop has applied nothing");
    let mut out = Applied::default();
    apply_until(&mut drain, &adapter, &mut out, || {
        last_logged_is(&log, "a disconnect remote_close")
    })
    .await;
    settle().await;
    assert!(
        last_logged_is(&log, "a connect refused"),
        "the refused connect's disconnect did not wait for the loop: {:?}",
        logged(&log)
    );
    apply_until(&mut drain, &adapter, &mut out, || {
        last_logged_is(&log, "a t2")
    })
    .await;
    assert_eq!(
        logged(&log),
        [
            "a connect",
            "a t1",
            "a disconnect remote_close",
            "a connect refused",
            "a disconnect remote_close",
            "a connect",
            "a t2"
        ]
    );
    connections.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_shutdown_stops_a_connection_waiting_to_reconnect_and_drains_its_session() {
    // The connection has ended and waits for the loop before it reconnects.
    // A shutdown stops it there, and the drain applies what it had queued,
    // its disconnect last. It never connects again.
    let (recorder, log) = Recorder::new(&[]);
    let adapter: SharedThreadedAdapter = Arc::new(Mutex::new(Box::new(recorder)));
    let metrics = metrics();
    let (input, seen) = Sessions::new(
        "a",
        &[
            (&["t:1:1", "t:1:2"], Ending::Close),
            (&["t:1:3"], Ending::Last),
        ],
    );
    let (mut connections, mut drain) =
        spawn_here(vec![input], &adapter, &metrics, threaded::QUEUE_DEPTH);
    settle().await;
    assert_eq!(
        seen.connects.load(Ordering::SeqCst),
        1,
        "the reconnect did not wait for the loop"
    );
    let held = tokio::time::timeout(Duration::from_secs(60), connections.stop())
        .await
        .expect("a connection waiting to reconnect was not stopped");
    let mut out = Applied::default();
    assert_eq!(
        drain
            .finish(held, &adapter, &mut out, threaded::DRAIN_DEADLINE)
            .await,
        0
    );
    assert_eq!(
        logged(&log),
        ["a connect", "a t1", "a t2", "a disconnect remote_close"]
    );
    assert_eq!(seen.connects.load(Ordering::SeqCst), 1);
}

/// A queue of two, and a session that ends while two of its trades and its
/// disconnect are held behind it, then a shutdown. Hands back what the stop
/// found held.
async fn ended_behind_a_full_queue() -> (
    SharedThreadedAdapter,
    Arc<Mutex<Vec<String>>>,
    Drain,
    threaded::Held,
) {
    let (recorder, log) = Recorder::new(&[]);
    let adapter: SharedThreadedAdapter = Arc::new(Mutex::new(Box::new(recorder)));
    let metrics = metrics();
    let (input, seen) = Sessions::new(
        "a",
        &[
            (&["t:1:1", "t:1:2", "t:1:3 t:1:4"], Ending::Send),
            (&["t:1:5"], Ending::Last),
        ],
    );
    let (mut connections, drain) = spawn_here(vec![input], &adapter, &metrics, 2);
    settle().await;
    assert_eq!(
        seen.shutdowns.load(Ordering::SeqCst),
        1,
        "the session ended"
    );
    assert_eq!(drain.queued(), 2, "the queue is full");
    let held = connections.stop().await;
    (adapter, log, drain, held)
}

#[tokio::test(start_paused = true)]
async fn shutdown_applies_a_held_disconnect_after_the_held_events_before_it() {
    let (adapter, log, mut drain, held) = ended_behind_a_full_queue().await;
    assert_eq!(held.len(), 2, "two trades held, and the marker is not one");
    let mut out = Applied::default();
    assert_eq!(
        drain
            .finish(held, &adapter, &mut out, threaded::DRAIN_DEADLINE)
            .await,
        0
    );
    assert_eq!(
        logged(&log),
        [
            "a connect",
            "a t1",
            "a t2",
            "a t3",
            "a t4",
            "a disconnect remote_close"
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_drain_cut_off_by_its_deadline_still_applies_the_disconnects_it_left() {
    // No time to publish anything. The four trades are counted and not
    // published, and the disconnect is still applied, since it publishes
    // nothing: every `on_connected` keeps its one `on_disconnected`.
    let (adapter, log, mut drain, held) = ended_behind_a_full_queue().await;
    let mut out = Applied::default();
    assert_eq!(
        drain.finish(held, &adapter, &mut out, Duration::ZERO).await,
        4,
        "the marker was counted as an unpublished event"
    );
    assert!(out.events.is_empty());
    assert_eq!(logged(&log), ["a connect", "a disconnect remote_close"]);
}

#[tokio::test(start_paused = true)]
async fn a_reconnect_waits_for_an_old_session_event_the_loop_dropped_as_late() {
    // The old session's last trade is a copy of trade 1 after the identity
    // window has let it go, so the loop drops it as late. That branch counts
    // it taken as the duplicate branch does, or the connection would never
    // reconnect.
    let (recorder, log) = Recorder::new(&[]);
    let adapter: SharedThreadedAdapter = Arc::new(Mutex::new(Box::new(recorder)));
    let metrics = metrics();
    let window = dz_adapter_core::threaded::IDENTITY_WINDOW as u64;
    let mut first: Vec<String> = (1..=window + 1).map(|id| format!("t:1:{id}")).collect();
    first.push("t:1:1".to_string());
    let first: Vec<&str> = first.iter().map(String::as_str).collect();
    let last = format!("t:1:{}", window + 2);
    let (input, _seen) = Sessions::new(
        "a",
        &[
            (first.as_slice(), Ending::Close),
            (&[last.as_str()], Ending::Last),
        ],
    );
    let (mut connections, mut drain) =
        spawn_here(vec![input], &adapter, &metrics, threaded::QUEUE_DEPTH);
    settle().await;
    let mut out = Applied::default();
    let want = format!("a t{}", window + 2);
    apply_until(&mut drain, &adapter, &mut out, || {
        last_logged_is(&log, &want)
    })
    .await;
    let log = logged(&log);
    assert_eq!(
        log[log.len() - 4..],
        [
            format!("a t{}", window + 1),
            "a disconnect remote_close".to_string(),
            "a connect".to_string(),
            want,
        ]
    );
    let rendered = metrics.render();
    assert!(
        rendered.lines().any(|line| line
            .starts_with("dz_publisher_ingress_late_identities_total{")
            && line.ends_with(" 1")),
        "the copy was not dropped as late:\n{rendered}"
    );
    connections.stop().await;
}

/// A [`Sessions`] transport whose first receive waits until the test opens
/// its gate, so a test can say when its connection's items reach the queue.
struct Gated {
    inner: Sessions,
    gate: Arc<tokio::sync::Notify>,
    opened: bool,
}

impl Input for Gated {
    fn connection(&self) -> ConnectionId {
        self.inner.connection()
    }

    fn connect(&mut self, timeout: Duration) -> BoxFuture<'_, Result<(), IngressError>> {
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
        Box::pin(async move {
            if !self.opened {
                self.gate.notified().await;
                self.opened = true;
            }
            self.inner.recv(budget).await
        })
    }

    fn shutdown(&mut self) -> BoxFuture<'_, ()> {
        self.inner.shutdown()
    }
}

#[tokio::test(start_paused = true)]
async fn one_connections_reconnect_does_not_wait_on_anothers_items() {
    // `a` ends its session and waits to reconnect. Only then does `b` queue
    // a hundred trades behind `a`'s items. The loop takes one batch, which
    // holds all of `a`'s and leaves most of `b`'s queued, and `a` reconnects
    // on that alone: its wait counts its own items, not the queue's.
    let (recorder, log) = Recorder::new(&[]);
    let adapter: SharedThreadedAdapter = Arc::new(Mutex::new(Box::new(recorder)));
    let metrics = metrics();
    let (a, seen_a) = Sessions::new(
        "a",
        &[
            (&["t:1:1", "t:1:2"], Ending::Close),
            (&["t:1:3"], Ending::Last),
        ],
    );
    let trades: Vec<String> = (1..=100).map(|id| format!("t:2:{id}")).collect();
    let trades = trades.join(" ");
    let (b, _seen_b) = Sessions::new("b", &[(&[trades.as_str()], Ending::Last)]);
    let gate = Arc::new(tokio::sync::Notify::new());
    let b = Gated {
        inner: b,
        gate: Arc::clone(&gate),
        opened: false,
    };
    let (mut connections, mut drain) = spawn_inputs_here(
        vec![Box::new(a), Box::new(b)],
        &adapter,
        &metrics,
        threaded::QUEUE_DEPTH,
    );
    settle().await;
    assert_eq!(
        seen_a.connects.load(Ordering::SeqCst),
        1,
        "`a` waits for the loop"
    );
    gate.notify_one();
    settle().await;
    assert_eq!(
        drain.queued(),
        103,
        "`b` did not connect and queue its hundred behind `a`'s three while `a` waits"
    );
    assert!(drain.recv().await > 0);
    let mut out = Applied::default();
    drain.apply(&adapter, &mut out);
    assert!(
        last_logged_is(&log, &format!("b t{}", threaded::BATCH - 3)),
        "one batch: `a`'s three, then `b`'s first: {:?}",
        logged(&log)
    );
    settle().await;
    assert_eq!(
        seen_a.connects.load(Ordering::SeqCst),
        2,
        "`a` waited on `b`'s items"
    );
    assert!(drain.queued() > 0, "`b`'s items are still queued");
    connections.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_disconnect_marker_counts_in_the_batch_size_and_not_in_the_queue_wait() {
    // Two trades and a disconnect, in one batch. The batch size counts the
    // marker, since it takes a place in the batch, and the queue wait does
    // not, since it comes from no payload.
    let (recorder, log) = Recorder::new(&[]);
    let adapter: SharedThreadedAdapter = Arc::new(Mutex::new(Box::new(recorder)));
    let metrics = metrics();
    let (input, _seen) = Sessions::new("a", &[(&["t:1:1", "t:1:2"], Ending::Close)]);
    let (mut connections, mut drain) =
        spawn_here(vec![input], &adapter, &metrics, threaded::QUEUE_DEPTH);
    settle().await;
    assert_eq!(drain.recv().await, 3, "one batch of three");
    let mut out = Applied::default();
    drain.apply(&adapter, &mut out);
    assert!(last_logged_is(&log, "a disconnect remote_close"));
    let rendered = metrics.render();
    let value = |family: &str| {
        rendered
            .lines()
            .find(|line| line.starts_with(family))
            .and_then(|line| line.rsplit(' ').next())
            .unwrap_or_else(|| panic!("no {family} in:\n{rendered}"))
            .to_string()
    };
    assert_eq!(value("dz_publisher_ingress_queue_wait_seconds_count"), "2");
    assert_eq!(value("dz_publisher_ingress_batch_size_sum"), "3");
    connections.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_connection_waiting_to_reconnect_goes_on_once_the_loop_is_gone() {
    // The connection waits for the loop to take its old session, and the
    // loop goes without taking it. The wait ends rather than hang on counts
    // that can no longer move: the closed queue took the items with it.
    let (recorder, _log) = Recorder::new(&[]);
    let adapter: SharedThreadedAdapter = Arc::new(Mutex::new(Box::new(recorder)));
    let metrics = metrics();
    let (input, seen) = Sessions::new(
        "a",
        &[(&["t:1:1"], Ending::Close), (&["t:1:2"], Ending::Last)],
    );
    let (mut connections, drain) =
        spawn_here(vec![input], &adapter, &metrics, threaded::QUEUE_DEPTH);
    settle().await;
    assert_eq!(
        seen.connects.load(Ordering::SeqCst),
        1,
        "the reconnect waits for the loop"
    );
    drop(drain);
    settle().await;
    assert_eq!(
        seen.connects.load(Ordering::SeqCst),
        2,
        "the reconnect waited on a loop that is gone"
    );
    connections.stop().await;
}

/// One connection's store of rows: a ring of slots its decoder writes and the
/// loop reads back by the slot a record names.
struct Ring(Box<[AtomicU64]>);

impl Ring {
    fn new(slots: usize) -> Arc<Self> {
        Arc::new(Self((0..slots).map(|_| AtomicU64::new(u64::MAX)).collect()))
    }
}

/// A venue that joins rows on the loop, as the Hyperliquid book publisher
/// does: each connection's decoder writes a row into its own [`Ring`] and
/// pushes the slot as a [`Record`], and `on_record` reads the row back.
/// Payloads are space-separated row numbers, each connection's counting up
/// from 0, so `on_record` knows the row its connection is due next. It logs
/// `a 3` for each row read, or `a slot 2 holds 9, due 3` for a slot written
/// over before the loop read it. With `emit`, it publishes each row as a
/// quote and an order add on its connection's instrument, `a` on 0 and `b`
/// on 1. With `count`, it names each row's message type, `m`.
struct Rows {
    inline: Option<Inline>,
    rings: [Arc<Ring>; 2],
    due: [u64; 2],
    log: Arc<Mutex<Vec<String>>>,
    emit: bool,
    count: bool,
    /// Holds the first `on_record` before it reads its slot: see [`Hold`].
    hold: Option<Hold>,
}

/// Where a test holds `on_record`, on the loop, while the connections run
/// on a runtime of one worker.
///
/// A task woken from outside that runtime is queued behind every task woken
/// before it, so once a task woken last has answered, every connection woken
/// before it has run as far as it can. Two holds use that:
///
/// - The first `on_record` wakes the blocker, which answers and then holds the
///   worker until it is released. A connection the loop woke before that
///   `on_record` has run by then.
/// - The first `on_record` of the next batch releases the worker and wakes
///   the witness, which answers. A connection woken at the end of the first
///   batch has run by then.
///
/// `received` is read at each answer. Each `on_record` reads its slot after
/// its hold.
struct Hold {
    block: tokio::sync::mpsc::UnboundedSender<()>,
    release: std::sync::mpsc::Sender<()>,
    ping: tokio::sync::mpsc::UnboundedSender<()>,
    answered: std::sync::mpsc::Receiver<()>,
    seen: Arc<Seen>,
    received: Arc<Mutex<Vec<usize>>>,
    calls: usize,
}

impl Hold {
    fn on_record(&mut self) {
        self.calls += 1;
        if self.calls == 1 {
            self.block.send(()).expect("the blocker is running");
        } else if self.calls == threaded::BATCH + 1 {
            self.release.send(()).expect("the blocker holds the worker");
            self.ping.send(()).expect("the witness is running");
        } else {
            return;
        }
        self.answered.recv_timeout(LATCH_BOUND).expect("answered");
        self.received
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(self.seen.received.load(Ordering::SeqCst));
    }
}

impl Rows {
    fn new(slots: usize) -> (Self, Arc<Mutex<Vec<String>>>) {
        let log = Arc::new(Mutex::new(Vec::new()));
        (
            Self {
                inline: None,
                rings: [Ring::new(slots), Ring::new(slots)],
                due: [0, 0],
                log: Arc::clone(&log),
                emit: false,
                count: false,
                hold: None,
            },
            log,
        )
    }

    fn side(conn: ConnectionId) -> usize {
        usize::from(conn.as_str() != "a")
    }
}

struct RowsDecoder {
    ring: Arc<Ring>,
    /// The next row's place in the ring, counted from 0 and taken modulo its
    /// length. Advanced only on a push the sink took.
    next: usize,
}

impl Decoder for RowsDecoder {
    fn decode(
        &mut self,
        payload: &Payload<'_>,
        out: &mut dyn DecodedSink,
    ) -> Result<(), ParseError> {
        let text =
            std::str::from_utf8(payload.bytes).map_err(|_| ParseError::malformed("utf-8"))?;
        for row in text.split(' ') {
            let row = row.parse().map_err(|_| ParseError::malformed("row"))?;
            let slot = self.next % self.ring.0.len();
            self.ring.0[slot].store(row, Ordering::Relaxed);
            out.push_record(Record(slot as u64))?;
            self.next += 1;
        }
        Ok(())
    }
}

/// The quote and the order add [`Rows`] publishes for `row` on `side`'s
/// instrument, at the harness's exponents.
fn row_events(side: usize, row: u64) -> [Event<'static>; 2] {
    let instrument = InstrumentRef::from_admission(side as u32);
    let px = Scalar::fixed(10_000 + row as i64, -2);
    let qty = Scalar::fixed(1_000, -3);
    [
        Event::Quote {
            instrument,
            source_ts_ns: 1_700_000_000_000_000_000 + row,
            bid: SideUpdate::Present {
                px,
                qty,
                source_count: None,
            },
            ask: SideUpdate::Gone,
            venue_update_id: Some(row),
        },
        Event::OrderAdd {
            instrument,
            source_ts_ns: 1_700_000_000_000_000_000 + row,
            order_id: row + 1,
            side: Side::Bid,
            px,
            qty,
            flags: OrderFlags::NONE,
        },
    ]
}

impl ThreadedAdapter for Rows {
    fn decoder(&self, conn: ConnectionId, _claims: ClaimTable) -> Box<dyn Decoder> {
        Box::new(RowsDecoder {
            ring: Arc::clone(&self.rings[Self::side(conn)]),
            next: 0,
        })
    }

    fn on_record(&mut self, decoded: &DecodedRecord, out: &mut dyn EventSink) {
        if let Some(hold) = &mut self.hold {
            hold.on_record();
        }
        let side = Self::side(decoded.connection);
        let slot = decoded.record.0 as usize;
        let row = self.rings[side].0[slot].load(Ordering::Relaxed);
        let due = self.due[side];
        self.due[side] = due + 1;
        let entry = if row == due {
            format!("{} {row}", decoded.connection)
        } else {
            format!("{} slot {slot} holds {row}, due {due}", decoded.connection)
        };
        self.log
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(entry);
        if self.count {
            out.upstream_message("m");
        }
        if self.emit {
            for event in row_events(side, row) {
                out.event(event);
            }
        }
    }
}

impl Adapter for Rows {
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

/// What reached the publisher from [`Rows`] with `emit`: `(instrument, 'q',
/// row)` for a quote and `(instrument, 'o', row)` for an order add.
#[derive(Default)]
struct Published(Vec<(u32, char, u64)>);

impl EventSink for Published {
    fn upstream_message(&mut self, _message_type: &'static str) {}

    fn event(&mut self, event: Event<'_>) {
        self.0.push(match event {
            Event::Quote {
                instrument,
                venue_update_id: Some(row),
                ..
            } => (instrument.index(), 'q', row),
            Event::OrderAdd {
                instrument,
                order_id,
                ..
            } => (instrument.index(), 'o', order_id - 1),
            other => panic!("the venue emits no {other:?}"),
        });
    }
}

impl BatchSink for Published {}

/// The ring the module documentation sizes for the worst case: the slots
/// unapplied when a decode starts, the payload's own, and one for the record
/// a decoder writes before its push is refused.
const WORST_CASE_SLOTS: usize = RECORDS_IN_FLIGHT + RECORDS_PER_PAYLOAD;

/// Payloads of `sizes[i]` rows each, the rows counting up from 0 across
/// them.
fn rows_in(sizes: &[usize]) -> Vec<String> {
    let mut next = 0;
    sizes
        .iter()
        .map(|&size| {
            let payload = (next..next + size)
                .map(|row| row.to_string())
                .collect::<Vec<_>>()
                .join(" ");
            next += size;
            payload
        })
        .collect()
}

/// Payloads of one row each, `first` up to but not including `end`.
fn one_row_each(first: usize, end: usize) -> Vec<String> {
    (first..end).map(|row| row.to_string()).collect()
}

/// Payloads of `per` rows each, counting up from 0, `payloads` of them.
fn rows_of(per: usize, payloads: usize) -> Vec<String> {
    (0..payloads)
        .map(|p| {
            (p * per..(p + 1) * per)
                .map(|row| row.to_string())
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect()
}

fn refs(payloads: &[String]) -> Vec<&str> {
    payloads.iter().map(String::as_str).collect()
}

/// What [`Rows`] logs for `name`'s rows `0..rows`, all read in order.
fn read_in_order(name: &str, rows: usize) -> Vec<String> {
    (0..rows).map(|row| format!("{name} {row}")).collect()
}

/// The value of `family`'s series whose labels include `label`, if it has
/// one.
fn series(metrics: &PublisherMetrics, family: &str, label: &str) -> Option<f64> {
    metrics
        .render()
        .lines()
        .find(|line| line.starts_with(&format!("{family}{{")) && line.contains(label))
        .and_then(|line| line.rsplit(' ').next())
        .and_then(|value| value.parse().ok())
}

fn shared(adapter: impl ThreadedAdapter + 'static) -> SharedThreadedAdapter {
    Arc::new(Mutex::new(Box::new(adapter)))
}

#[tokio::test(start_paused = true)]
async fn records_from_two_connections_publish_in_each_connections_push_order() {
    // Two connections share a queue of two, so their records interleave on
    // it, and each ring has eight slots, so the tokens repeat. `on_record`
    // publishes a quote and a market-by-order add for each row. Each
    // connection's rows reach the publisher in the order its decoder pushed
    // them, every one of them: no dedupe judges a record, so a token seen
    // before is not a duplicate.
    let (mut rows, log) = Rows::new(8);
    rows.emit = true;
    let adapter = shared(rows);
    let metrics = metrics();
    let a = rows_of(2, 12);
    let b = rows_of(3, 7);
    let (input_a, _) = Sessions::new("a", &[(&refs(&a), Ending::Last)]);
    let (input_b, _) = Sessions::new("b", &[(&refs(&b), Ending::Last)]);
    let (mut connections, mut drain) = spawn_here(vec![input_a, input_b], &adapter, &metrics, 2);
    let mut out = Published::default();
    apply_until(&mut drain, &adapter, &mut out, || out_len(&log) == 24 + 21).await;
    let mut logged_a = logged(&log);
    logged_a.retain(|entry| entry.starts_with("a "));
    assert_eq!(logged_a, read_in_order("a", 24));
    let per_instrument = |instrument: u32| -> Vec<(char, u64)> {
        out.0
            .iter()
            .filter(|(index, _, _)| *index == instrument)
            .map(|(_, kind, row)| (*kind, *row))
            .collect()
    };
    let pushed = |rows: u64| -> Vec<(char, u64)> {
        (0..rows).flat_map(|row| [('q', row), ('o', row)]).collect()
    };
    assert_eq!(per_instrument(0), pushed(24));
    assert_eq!(per_instrument(1), pushed(21));
    connections.stop().await;
}

fn out_len(log: &Mutex<Vec<String>>) -> usize {
    log.lock().unwrap_or_else(|e| e.into_inner()).len()
}

#[tokio::test(start_paused = true)]
async fn a_message_on_record_names_is_counted_under_the_records_connection() {
    // The decoder names no message type; `on_record` names each row's, as a
    // venue that knows the type only from loop state does. Each is counted
    // on `dz_publisher_ingress_messages_total` under the connection that
    // pushed the record.
    let (mut rows, log) = Rows::new(16);
    rows.count = true;
    let adapter = shared(rows);
    let metrics = metrics();
    let a = rows_of(1, 3);
    let b = rows_of(5, 1);
    let (input_a, _) = Sessions::new("a", &[(&refs(&a), Ending::Last)]);
    let (input_b, _) = Sessions::new("b", &[(&refs(&b), Ending::Last)]);
    let (mut connections, mut drain) = spawn_here(
        vec![input_a, input_b],
        &adapter,
        &metrics,
        threaded::QUEUE_DEPTH,
    );
    let mut out = Published::default();
    apply_until(&mut drain, &adapter, &mut out, || out_len(&log) == 8).await;
    let messages = |connection: &str| {
        series(
            &metrics,
            "dz_publisher_ingress_messages_total",
            &format!("connection=\"{connection}\",message_type=\"m\""),
        )
    };
    assert_eq!(messages("a"), Some(3.0));
    assert_eq!(messages("b"), Some(5.0));
    connections.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_record_past_the_per_payload_cap_is_refused_and_its_payload_is_one_parse_error() {
    // One more record than the cap in one payload, then one more payload.
    // The first `RECORDS_PER_PAYLOAD` are applied, the next is refused and
    // never queued, so its row is pushed again by the next payload, and the
    // payload is counted as one schema parse error.
    let (rows, log) = Rows::new(2 * RECORDS_PER_PAYLOAD);
    let adapter = shared(rows);
    let metrics = metrics();
    let over = (0..=RECORDS_PER_PAYLOAD)
        .map(|row| row.to_string())
        .collect::<Vec<_>>()
        .join(" ");
    let again = RECORDS_PER_PAYLOAD.to_string();
    let (input, _) = Sessions::new("a", &[(&[over.as_str(), again.as_str()], Ending::Last)]);
    let (mut connections, mut drain) =
        spawn_here(vec![input], &adapter, &metrics, threaded::QUEUE_DEPTH);
    settle().await;
    let mut out = Published::default();
    apply_until(&mut drain, &adapter, &mut out, || {
        out_len(&log) == RECORDS_PER_PAYLOAD + 1
    })
    .await;
    settle().await;
    assert_eq!(drain.queued(), 0, "the refused record was queued");
    assert_eq!(logged(&log), read_in_order("a", RECORDS_PER_PAYLOAD + 1));
    assert_eq!(
        series(
            &metrics,
            "dz_publisher_ingress_parse_errors_total",
            "reason=\"schema\""
        ),
        Some(1.0)
    );
    connections.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_connection_at_the_record_bound_stops_receiving_until_the_loop_applies() {
    // One row a payload into a ring of `RECORDS_IN_FLIGHT` slots, with the
    // loop held. The connection reads until that many records are in
    // flight, then waits, and the wait is counted under its name. The loop
    // applies one batch, and it reads exactly that many more. Every row is
    // read in order.
    let (rows, log) = Rows::new(RECORDS_IN_FLIGHT);
    let adapter = shared(rows);
    let metrics = metrics();
    let total = RECORDS_IN_FLIGHT + 2 * threaded::BATCH;
    let payloads = one_row_each(0, total);
    let (input, seen) = Sessions::new("a", &[(&refs(&payloads), Ending::Last)]);
    let (mut connections, mut drain) =
        spawn_here(vec![input], &adapter, &metrics, threaded::QUEUE_DEPTH);
    let waits = || {
        series(
            &metrics,
            "dz_publisher_ingress_record_waits_total",
            "connection=\"a\"",
        )
    };
    assert_eq!(waits(), Some(0.0), "a wait before the bound");
    settle().await;
    assert_eq!(
        seen.received.load(Ordering::SeqCst),
        RECORDS_IN_FLIGHT,
        "the connection read past the bound"
    );
    assert_eq!(waits(), Some(1.0));

    let mut out = Published::default();
    assert_eq!(drain.recv().await, threaded::BATCH);
    drain.apply(&adapter, &mut out);
    settle().await;
    assert_eq!(
        seen.received.load(Ordering::SeqCst),
        RECORDS_IN_FLIGHT + threaded::BATCH
    );
    assert_eq!(waits(), Some(2.0));

    apply_until(&mut drain, &adapter, &mut out, || out_len(&log) == total).await;
    assert_eq!(logged(&log), read_in_order("a", total));
    connections.stop().await;
}

#[tokio::test(start_paused = true)]
async fn records_several_to_a_payload_cross_the_bound_mid_payload_and_all_apply_in_order() {
    // `RECORDS_PER_PAYLOAD` rows a payload into a ring of the documented
    // worst case. The connection stops at the bound, never past it before a
    // decode, so no slot is written over a row the loop has not read.
    let (rows, log) = Rows::new(WORST_CASE_SLOTS);
    let adapter = shared(rows);
    let metrics = metrics();
    let payloads = rows_of(
        RECORDS_PER_PAYLOAD,
        RECORDS_IN_FLIGHT / RECORDS_PER_PAYLOAD + 6,
    );
    let total = payloads.len() * RECORDS_PER_PAYLOAD;
    let (input, seen) = Sessions::new("a", &[(&refs(&payloads), Ending::Last)]);
    let (mut connections, mut drain) =
        spawn_here(vec![input], &adapter, &metrics, threaded::QUEUE_DEPTH);
    settle().await;
    assert_eq!(
        seen.received.load(Ordering::SeqCst),
        RECORDS_IN_FLIGHT / RECORDS_PER_PAYLOAD,
        "a decode started with the bound reached"
    );
    let mut out = Published::default();
    apply_until(&mut drain, &adapter, &mut out, || out_len(&log) == total).await;
    assert_eq!(logged(&log), read_in_order("a", total));
    connections.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_record_refused_with_the_bound_one_short_is_written_into_the_spare_slot() {
    // The worst case, in a ring of the documented size, with the loop held.
    // A payload of 63 rows, then 63 of 64, leave 4,095 records in flight.
    // The next payload starts there with 65 rows: 64 are pushed, and the
    // decoder writes the 65th into the next slot before its push is
    // refused. That slot is the spare one, so no unapplied row is written
    // over. A ring one slot smaller puts it over row 0. The payload after
    // pushes the refused row again, and every row reads back in order.
    let first = RECORDS_PER_PAYLOAD - 1;
    let full = (RECORDS_IN_FLIGHT - 1 - first) / RECORDS_PER_PAYLOAD;
    assert_eq!(first + full * RECORDS_PER_PAYLOAD, RECORDS_IN_FLIGHT - 1);
    let mut sizes = vec![first];
    sizes.extend(std::iter::repeat_n(RECORDS_PER_PAYLOAD, full));
    sizes.push(RECORDS_PER_PAYLOAD + 1);
    let payloads = rows_in(&sizes);
    let total = RECORDS_IN_FLIGHT - 1 + RECORDS_PER_PAYLOAD + 1;
    let again = (total - 1).to_string();
    let mut payloads = refs(&payloads);
    payloads.push(&again);
    let (rows, log) = Rows::new(WORST_CASE_SLOTS);
    let adapter = shared(rows);
    let metrics = metrics();
    let (input, seen) = Sessions::new("a", &[(&payloads, Ending::Last)]);
    let (mut connections, mut drain) =
        spawn_here(vec![input], &adapter, &metrics, threaded::QUEUE_DEPTH);
    settle().await;
    assert_eq!(
        seen.received.load(Ordering::SeqCst),
        sizes.len(),
        "the 65-row payload did not start with 4,095 in flight"
    );
    assert_eq!(
        series(
            &metrics,
            "dz_publisher_ingress_parse_errors_total",
            "reason=\"schema\""
        ),
        Some(1.0),
        "the 65th record was not refused"
    );
    let mut out = Published::default();
    apply_until(&mut drain, &adapter, &mut out, || out_len(&log) == total).await;
    assert_eq!(logged(&log), read_in_order("a", total));
    connections.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_ring_of_records_in_flight_wraps_and_no_slot_is_written_before_the_loop_reads_it() {
    // A ring of `RECORDS_IN_FLIGHT` slots and more than twice that many
    // rows, with the connection at the bound throughout. The loop takes each
    // batch off the queue and lets the connection run before it applies the
    // batch: the slots those records name are still the loop's, so the
    // connection must not read until `on_record` has returned for them.
    let (rows, log) = Rows::new(RECORDS_IN_FLIGHT);
    let adapter = shared(rows);
    let metrics = metrics();
    let total = 2 * RECORDS_IN_FLIGHT + 3 * threaded::BATCH;
    let payloads = one_row_each(0, total);
    let (input, seen) = Sessions::new("a", &[(&refs(&payloads), Ending::Last)]);
    let (mut connections, mut drain) =
        spawn_here(vec![input], &adapter, &metrics, threaded::QUEUE_DEPTH);
    let mut out = Published::default();
    settle().await;
    while out_len(&log) < total {
        assert!(drain.recv().await > 0, "the connection let go");
        settle().await;
        assert!(
            seen.received.load(Ordering::SeqCst) <= out_len(&log) + RECORDS_IN_FLIGHT,
            "the connection read past the bound while the loop held a batch"
        );
        drain.apply(&adapter, &mut out);
        settle().await;
    }
    assert_eq!(logged(&log), read_in_order("a", total));
    connections.stop().await;
}

/// A publisher of top-of-book and market-by-order, with the two instruments
/// [`Rows`] publishes on.
fn rows_publisher() -> harness::Harness {
    let mut h = harness::harness_with_orders();
    let mut listings = harness::FakeAdapter::new(&["A-B", "C-D"]);
    h.publisher.poll_listings(&mut listings);
    h
}

#[tokio::test(start_paused = true)]
async fn the_inline_and_threaded_models_publish_the_same_record_messages() {
    // One recording of one connection, once through `Inline` and once
    // through the threaded runtime, each into its own composed publisher of
    // top-of-book and market-by-order. `on_record` publishes a quote and an
    // order add for each row, so both feeds carry the same messages in the
    // same order, from each Type ID on. The datagram headers are not
    // compared, for the reason the intent parity test gives.
    let recording = [
        "0 1 2",
        "3",
        "4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20",
        "21",
    ];
    let mut inline = rows_publisher();
    let (mut rows, _) = Rows::new(4);
    rows.emit = true;
    for bytes in recording {
        rows.on_payload(
            &Payload {
                bytes: bytes.as_bytes(),
                recv_ts_ns: 1_700_000_000_000_000_000,
                connection: ConnectionId::new("a"),
            },
            &mut inline.publisher,
        )
        .expect("parses");
    }
    inline.publisher.drained();

    let mut threaded = rows_publisher();
    threaded.publisher.send_live_per_batch();
    let (mut rows, log) = Rows::new(64);
    rows.emit = true;
    let adapter = shared(rows);
    let metrics = metrics();
    let (input, _) = Sessions::new("a", &[(&recording, Ending::Last)]);
    let (mut connections, mut drain) =
        spawn_here(vec![input], &adapter, &metrics, threaded::QUEUE_DEPTH);
    settle().await;
    let held = connections.stop().await;
    assert_eq!(
        drain
            .finish(
                held,
                &adapter,
                &mut threaded.publisher,
                threaded::DRAIN_DEADLINE
            )
            .await,
        0
    );
    assert_eq!(logged(&log), read_in_order("a", 22));

    let messages = |h: &harness::Harness| {
        let tob = h.tob.as_ref().expect("a top-of-book feed");
        let mbo = h.mbo.as_ref().expect("a market-by-order feed");
        (tob.mktdata.messages(), mbo.mktdata.messages())
    };
    let (inline_tob, inline_mbo) = messages(&inline);
    assert_eq!(inline_tob.len(), 22);
    assert_eq!(inline_mbo.len(), 22);
    assert_eq!(messages(&threaded), (inline_tob, inline_mbo));
}

#[test]
fn a_slot_is_not_freed_until_on_record_for_it_has_returned() {
    // One row a payload into a ring of `RECORDS_IN_FLIGHT` slots, the
    // connection on a worker runtime of its own and the loop on this thread.
    // The connection reads until it is at the bound, and the loop applies
    // two batches under the two holds of [`Hold`].
    //
    // At the first `on_record`, for slot 0, nothing has been applied, so the
    // connection has read no further than the bound. It would have read row
    // `RECORDS_IN_FLIGHT` into slot 0 if that slot were freed, and woken,
    // before `on_record` for it ran. The first batch's end frees its slots
    // and wakes the connection, which can run only once the worker is
    // released. At the first `on_record` of the second batch, for slot
    // `BATCH`, the connection has read at most one batch more. One more, and
    // slot `BATCH` would hold a new row, which it would if a record were
    // counted off before its `on_record`, even with no wake of its own.
    let workers = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("workers");
    let publisher_loop = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("loop");
    let total = RECORDS_IN_FLIGHT + 2 * threaded::BATCH;
    let payloads = one_row_each(0, total);
    let (input, seen) = Sessions::new("a", &[(&refs(&payloads), Ending::Last)]);
    let (answer, answered) = std::sync::mpsc::channel();
    let (block, mut blocked) = tokio::sync::mpsc::unbounded_channel::<()>();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let blocker_answers = answer.clone();
    workers.spawn(async move {
        while blocked.recv().await.is_some() {
            let _ = blocker_answers.send(());
            // Holds the worker, which is the point. A dropped `release`, as
            // when the test fails first, lets it go at once.
            let _ = released.recv_timeout(LATCH_BOUND);
        }
    });
    let (ping, mut pinged) = tokio::sync::mpsc::unbounded_channel::<()>();
    workers.spawn(async move {
        while pinged.recv().await.is_some() {
            let _ = answer.send(());
        }
    });
    let received_at_holds = Arc::new(Mutex::new(Vec::new()));
    let (mut rows, log) = Rows::new(RECORDS_IN_FLIGHT);
    rows.hold = Some(Hold {
        block,
        release,
        ping,
        answered,
        seen: Arc::clone(&seen),
        received: Arc::clone(&received_at_holds),
        calls: 0,
    });
    let adapter = shared(rows);
    let metrics = metrics();
    let (mut connections, mut drain) = threaded::spawn(
        workers.handle(),
        vec![(Box::new(input) as Box<dyn Input>, true, policy())],
        &adapter,
        Arc::new(SystemClock::new()),
        Arc::new(MetricsObserver::new(Arc::clone(&metrics))),
        Arc::clone(&metrics),
        threaded::QUEUE_DEPTH,
    );
    publisher_loop.block_on(async {
        until("the connection is at the bound", || {
            series(
                &metrics,
                "dz_publisher_ingress_record_waits_total",
                "connection=\"a\"",
            ) == Some(1.0)
        })
        .await;
        assert_eq!(seen.received.load(Ordering::SeqCst), RECORDS_IN_FLIGHT);
        let mut out = Published::default();
        for _ in 0..2 {
            assert_eq!(drain.recv().await, threaded::BATCH);
            drain.apply(&adapter, &mut out);
        }
        let at_holds = received_at_holds
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        assert_eq!(
            at_holds[0], RECORDS_IN_FLIGHT,
            "the connection read on while `on_record` held slot 0"
        );
        // At most: the connection may not have finished its batch's reads
        // when the witness answers, but it may never pass them.
        assert!(
            at_holds[1] <= RECORDS_IN_FLIGHT + threaded::BATCH,
            "the connection read {} rows while `on_record` held slot {}",
            at_holds[1],
            threaded::BATCH
        );
        apply_until(&mut drain, &adapter, &mut out, || out_len(&log) == total).await;
        assert_eq!(logged(&log), read_in_order("a", total));
        connections.stop().await;
    });
}

#[tokio::test(start_paused = true)]
async fn a_connection_at_the_record_bound_reads_on_once_the_loop_is_gone() {
    // The connection waits at the bound, and the loop goes without applying
    // anything. The wait ends rather than hang on a count that can no longer
    // move: the records the closed queue swallowed are never applied.
    let (rows, _log) = Rows::new(RECORDS_IN_FLIGHT);
    let adapter = shared(rows);
    let metrics = metrics();
    let payloads = one_row_each(0, RECORDS_IN_FLIGHT + 1);
    let (input, seen) = Sessions::new("a", &[(&refs(&payloads), Ending::Last)]);
    let (mut connections, drain) =
        spawn_here(vec![input], &adapter, &metrics, threaded::QUEUE_DEPTH);
    settle().await;
    assert_eq!(seen.received.load(Ordering::SeqCst), RECORDS_IN_FLIGHT);
    drop(drain);
    settle().await;
    assert_eq!(
        seen.received.load(Ordering::SeqCst),
        RECORDS_IN_FLIGHT + 1,
        "the connection waited at the bound on a loop that is gone"
    );
    connections.stop().await;
}
