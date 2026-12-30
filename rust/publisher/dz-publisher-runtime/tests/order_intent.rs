//! Order-intent as a runtime feed: packing, routing, refusals, the cadences,
//! the teardown and a restart (design, Part 2).
//!
//! The feed carries intent and no book, so there is nothing to recover and no
//! snapshot. What a subscriber can hold the publisher to is on the wire: each
//! intent once, on its shard's channel, in the order the adapter emitted it,
//! packed up to the MTU, with the definitions paced over the cycle and no
//! `EndOfSession`.

mod harness;

#[path = "../examples/loopback/document.rs"]
mod loopback;

use std::time::Duration;

use dz_adapter_core::{Event, EventSink};
use dz_edge_core::Datagram;
use dz_edge_order_intent::{OrderNew, ScheduleCancel, MAGIC_ORDER_INTENT, NO_INSTRUMENT};
use dz_publisher_refdata::Clock as _;
use dz_publisher_runtime::MAX_LIVE_HOLD;
use harness::{FakeAdapter, Harness, Recorder};

/// A publisher whose only feed is order-intent, with one instrument listed.
fn intent_only() -> (Harness, dz_adapter_core::InstrumentRef) {
    let mut h = harness::harness(harness::order_intent_feed());
    let mut adapter = FakeAdapter::new(&["A-B"]);
    h.publisher.poll_listings(&mut adapter);
    let instrument = adapter.handles()[0];
    (h, instrument)
}

fn intent_mktdata(h: &Harness) -> &Recorder {
    &h.intent.as_ref().expect("an order-intent feed").mktdata
}

/// The message count of each datagram, in order.
fn counts(recorder: &Recorder) -> Vec<u8> {
    recorder
        .datagrams()
        .iter()
        .map(|datagram| {
            Datagram::decode(datagram, MAGIC_ORDER_INTENT)
                .expect("composed")
                .header()
                .msg_count
        })
        .collect()
}

/// Every `OrderNew`'s `Action Tag`, in wire order.
fn order_new_tags(recorder: &Recorder) -> Vec<u64> {
    recorder
        .messages()
        .into_iter()
        .filter(|(type_id, _)| *type_id == 0x30)
        .map(|(_, bytes)| OrderNew::decode(&bytes).expect("decodes").action_tag)
        .collect()
}

fn rendered(exposition: &str, prefix: &str) -> f64 {
    exposition
        .lines()
        .filter(|line| line.starts_with(prefix))
        .filter_map(|line| line.rsplit(' ').next()?.parse::<f64>().ok())
        .sum()
}

// ---------------------------------------------------------------------------
// The send path and live packing
// ---------------------------------------------------------------------------

/// Twenty intents from one payload pack nine to a datagram, the most 1,208
/// bytes hold of 124-byte `OrderNew`s. The MTU sends each full datagram as the
/// next intent arrives; the last two wait for the input to drain. All twenty
/// leave in the order the adapter emitted them.
///
/// **The revert:** leave `OrderIntent` out of `packs_live`. Twenty datagrams
/// of one leave before the drain.
#[test]
fn intents_pack_up_to_the_mtu_and_leave_when_the_input_drains() {
    let (mut h, instrument) = intent_only();

    for tag in 0..20 {
        let intent = harness::order_new(instrument, 1_000 + tag, tag);
        h.publisher.event(Event::Intent(&intent));
    }
    assert_eq!(
        counts(intent_mktdata(&h)),
        [9, 9],
        "only full datagrams leave before the drain"
    );

    h.publisher.drained();
    assert_eq!(counts(intent_mktdata(&h)), [9, 9, 2]);
    assert_eq!(
        order_new_tags(intent_mktdata(&h)),
        (0..20).collect::<Vec<_>>()
    );
}

/// A packed intent datagram leaves once its first intent has waited
/// `MAX_LIVE_HOLD`, at the next payload, with no drain and no tick: an
/// intent seen late is worth less than one seen at all.
///
/// **The revert:** skip the order-intent pipeline in `flush_expired_live`.
/// Nothing leaves at the hold.
#[test]
fn a_held_intent_datagram_leaves_after_max_live_hold() {
    let (mut h, instrument) = intent_only();

    let intent = harness::order_new(instrument, 1_000, 1);
    h.publisher.event(Event::Intent(&intent));
    h.clock.advance(MAX_LIVE_HOLD / 2);
    h.publisher.payload_scope(Some(h.clock.unix_ns()));
    h.publisher.payload_scope(None);
    assert_eq!(intent_mktdata(&h).len(), 0, "inside the hold");

    h.clock.advance(MAX_LIVE_HOLD / 2);
    h.publisher.payload_scope(Some(h.clock.unix_ns()));
    h.publisher.payload_scope(None);
    assert_eq!(counts(intent_mktdata(&h)), [1], "at the hold");
}

/// `recv_to_send` for a packed intent is measured when its datagram leaves,
/// not when it is packed: the 7 ms it waited for the drain is latency a
/// subscriber saw.
///
/// **The revert:** skip the order-intent pipeline in `settle_live`. Nothing is
/// observed.
#[test]
fn a_packed_intent_is_measured_when_its_datagram_leaves() {
    let (mut h, instrument) = intent_only();

    h.publisher.payload_scope(Some(h.clock.unix_ns()));
    let intent = harness::order_new(instrument, 1_000, 1);
    h.publisher.event(Event::Intent(&intent));
    h.publisher.payload_scope(None);
    h.clock.advance(Duration::from_millis(7));
    h.publisher.drained();

    let exposition = h.metrics.render();
    assert_eq!(
        rendered(
            &exposition,
            "dz_publisher_recv_to_send_latency_seconds_count{event_kind=\"book_update\""
        ),
        1.0
    );
    let sum = rendered(&exposition, "dz_publisher_recv_to_send_latency_seconds_sum");
    assert!(
        (sum - 0.007).abs() < 1e-9,
        "measured {sum}s, not the 7ms to the flush"
    );
}

// ---------------------------------------------------------------------------
// Routing, refusals and `event_kind`
// ---------------------------------------------------------------------------

/// One account-wide `ScheduleCancel` leaves once, on the order-intent
/// channel, with the feed's `Source ID` and `Instrument ID` `0xFFFFFFFF`. A
/// process carries the feed on one shard, so this copy is every
/// subscriber's.
///
/// **The revert:** count an intent that names no instrument as unroutable.
/// Nothing leaves, and the count is 1.
#[test]
fn an_account_wide_intent_leaves_once_on_the_order_intent_channel() {
    let (mut h, _) = intent_only();

    let intent = harness::schedule_cancel(1_000, 1_700_000_060_000);
    h.publisher.event(Event::Intent(&intent));
    h.publisher.drained();

    let copies: Vec<(u8, u16, u32, u16, u16)> = intent_mktdata(&h)
        .messages()
        .iter()
        .map(|(type_id, bytes)| {
            let message = ScheduleCancel::decode(bytes).expect("decodes");
            (
                *type_id,
                message.source_id,
                message.instrument_id,
                message.batch_index,
                message.batch_count,
            )
        })
        .collect();
    assert_eq!(copies, [(0x34, harness::SOURCE_ID, NO_INSTRUMENT, 0, 1)]);
    assert_eq!(h.publisher.unroutable(), 0);
}

/// An intent naming an instrument the published set no longer holds is
/// refused as an unknown instrument, counted by reason, and sends nothing.
/// It is not unroutable: the process carries order-intent, and the handle
/// names no shard to route by.
///
/// **The revert:** count an intent whose handle names no shard as
/// unroutable, before the lowering. The refusal count is 0.
#[test]
fn an_intent_naming_a_withdrawn_instrument_is_refused_as_unknown() {
    let mut h = harness::harness(harness::order_intent_feed());
    let mut adapter = FakeAdapter::new(&["A-B", "C-D"]);
    h.publisher.poll_listings(&mut adapter);
    let withdrawn = adapter.handles()[0];
    let mut shorter = FakeAdapter::new(&["C-D"]);
    shorter.withdraw(withdrawn);
    h.clock.advance(dz_publisher_runtime::LISTING_POLL);
    h.publisher.poll_listings(&mut shorter);
    assert_eq!(h.publisher.refdata().published(), 1);

    h.publisher
        .event(Event::Intent(&harness::order_new(withdrawn, 1_000, 7)));
    h.publisher.drained();

    assert_eq!(h.publisher.refusals().unknown_instrument, 1);
    assert_eq!(h.publisher.unroutable(), 0);
    assert_eq!(order_new_tags(intent_mktdata(&h)), Vec::<u64>::new());
}

/// An intent on a publisher with no order-intent feed is counted unroutable
/// and never lowered, so a price the instrument cannot state is not refused:
/// the refusal would name a definition for a feed this process does not send.
///
/// **The revert:** lower before the routing check. The price is refused and
/// counted.
#[test]
fn an_intent_with_no_order_intent_feed_is_unroutable_and_not_lowered() {
    let mut h = harness::harness(harness::feed());
    let mut adapter = FakeAdapter::new(&["A-B"]);
    h.publisher.poll_listings(&mut adapter);
    let instrument = adapter.handles()[0];

    let intent = harness::order_new_at(instrument, 1_000, 1, "100.251");
    h.publisher.event(Event::Intent(&intent));
    let account_wide = harness::schedule_cancel(1_000, 1_700_000_060_000);
    h.publisher.event(Event::Intent(&account_wide));
    h.publisher.drained();

    assert_eq!(h.publisher.unroutable(), 2);
    assert_eq!(h.publisher.refusals().total(), 0);
    assert_eq!(h.mktdata().len(), 0);
}

/// An intent whose price the instrument's exponent cannot state is refused by
/// reason, counted once, and sends nothing. The entry it would have been
/// leaves a gap in its action's indexes, which the wire reads as withheld.
///
/// **The revert:** drop the `Refusals::record` call. Nothing is counted.
#[test]
fn a_refused_intent_is_counted_by_reason_and_sends_nothing() {
    let (mut h, instrument) = intent_only();

    let intent = harness::order_new_at(instrument, 1_000, 1, "100.251");
    h.publisher.event(Event::Intent(&intent));
    h.publisher.drained();

    assert_eq!(h.publisher.refusals().too_precise, 1);
    assert_eq!(h.publisher.refusals().total(), 1);
    assert_eq!(intent_mktdata(&h).len(), 0);
    assert_eq!(
        rendered(
            &h.metrics.render(),
            "dz_publisher_lowering_refusals_total{reason=\"too_precise\""
        ),
        1.0
    );
}

// ---------------------------------------------------------------------------
// Heartbeats, the definition cycle and the manifest
// ---------------------------------------------------------------------------

/// Three hundred instruments, two of them with a strike, listed at once.
struct ManyListings {
    symbols: Vec<String>,
}

impl ManyListings {
    fn new(count: usize) -> Self {
        Self {
            symbols: (0..count).map(|n| format!("I-{n:03}")).collect(),
        }
    }
}

impl dz_adapter_core::Adapter for ManyListings {
    fn message_types(&self) -> &[&'static str] {
        &[]
    }

    fn poll_listings(&mut self, out: &mut dyn dz_adapter_core::ListingSink) {
        use dz_adapter_core::{Scalar, Strike, StrikeBound};
        for (n, symbol) in self.symbols.iter().enumerate() {
            let Some(handle) = out.list(&harness::spec(symbol)) else {
                continue;
            };
            if n < 2 {
                out.strike(
                    handle,
                    &Strike::Fixed {
                        lower: Some(StrikeBound::inclusive(Scalar::text("82506.23"))),
                        upper: None,
                        fixing_time_ns: None,
                    },
                );
            }
        }
    }

    fn on_payload(
        &mut self,
        _payload: &dz_adapter_core::Payload<'_>,
        _out: &mut dyn EventSink,
    ) -> Result<(), dz_adapter_core::ParseError> {
        Ok(())
    }
}

/// The symbol of every definition in one datagram.
fn defined_in(datagram: &[u8]) -> Vec<String> {
    Datagram::decode(datagram, MAGIC_ORDER_INTENT)
        .expect("composed")
        .messages()
        .filter(|message| message.type_id == 0x02)
        .map(|message| {
            let definition = dz_edge_refdata::InstrumentDefinition::decode(message.bytes, 3)
                .expect("a definition");
            String::from_utf8_lossy(&definition.symbol)
                .trim_end_matches('\0')
                .to_owned()
        })
        .collect()
}

/// The value of a series that must be in the exposition. A prefix that matches
/// no line would sum to 0 and pass an assert of 0 without checking anything,
/// as happens when a label sorts ahead of the ones the prefix names.
fn series(exposition: &str, prefix: &str) -> f64 {
    assert!(
        exposition.lines().any(|line| line.starts_with(prefix)),
        "no series starts with {prefix}"
    );
    rendered(exposition, prefix)
}

/// The shard's pacer is drained once per tick and handed to the intent
/// pipeline, so a lap of 300 definitions spreads over the cycle: every
/// instrument is defined within 3 s, and no tick sends more than one datagram
/// of definitions. The feed does not carry `0x09`, so the two with a strike
/// are defined alone and no strike is offered.
///
/// **The revert:** in `ShardFeeds::tick`, hand the order-intent pipeline no
/// owed definitions. None reaches its refdata.
#[test]
fn definitions_spread_over_the_cycle_and_none_is_offered_with_a_strike() {
    let feed = dz_publisher_runtime::Feed {
        definition_cycle: Duration::from_secs(3),
        ..harness::order_intent_feed()
    };
    let mut h = harness::harness_publishing(&[feed], 512);
    let mut adapter = ManyListings::new(300);
    h.publisher.poll_listings(&mut adapter);
    let refdata = h.intent.as_ref().expect("intent").refdata.clone();

    let mut defined = std::collections::BTreeSet::new();
    let ticks = Duration::from_secs(3).as_nanos() / dz_publisher_runtime::run::TICK.as_nanos();
    for _ in 0..ticks {
        let before = refdata.len();
        h.clock.advance(dz_publisher_runtime::run::TICK);
        let _ = h.publisher.tick();
        let this_tick: Vec<Vec<String>> = refdata.datagrams()[before..]
            .iter()
            .map(|datagram| defined_in(datagram))
            .filter(|symbols| !symbols.is_empty())
            .collect();
        assert!(
            this_tick.len() <= 1,
            "one tick sent {} datagrams of definitions",
            this_tick.len()
        );
        defined.extend(this_tick.into_iter().flatten());
    }

    assert_eq!(defined.len(), 300, "every instrument within one cycle");
    assert!(
        !refdata.type_ids().contains(&0x09),
        "order-intent carries no strike"
    );
    let exposition = h.metrics.render();
    assert_eq!(
        series(
            &exposition,
            "dz_publisher_egress_errors_total{feed=\"order-intent\",port_role=\"refdata\""
        ),
        0.0
    );
}

/// An idle order-intent channel heartbeats on mktdata within its interval,
/// and never on refdata: the specification asks for one on mktdata only.
///
/// The refdata half is also the codec's: `Heartbeat` lists mktdata as its one
/// port role, and the builder refuses it anywhere else, so a send path that
/// pushed one on refdata would count an egress error and send nothing.
///
/// **The revert:** skip the heartbeat in `tick_pipeline` for the order-intent
/// feed. Idle mktdata carries none.
#[test]
fn an_idle_order_intent_channel_heartbeats_on_mktdata_only() {
    let (mut h, _instrument) = intent_only();
    for _ in 0..3 {
        h.clock.advance(Duration::from_millis(1_100));
        let _ = h.publisher.tick();
    }

    let recorders = h.intent.as_ref().expect("intent");
    let heartbeats = recorders
        .mktdata
        .type_ids()
        .iter()
        .filter(|type_id| **type_id == 0x01)
        .count();
    assert_eq!(heartbeats, 3, "one per interval on idle mktdata");
    assert!(
        !recorders.refdata.type_ids().contains(&0x01),
        "no heartbeat on refdata"
    );
}

/// A listing that arrives between two polls reaches the order-intent refdata
/// as a manifest stating the new `Instrument Count` before the first intent
/// that names it leaves on mktdata. The cadence here is 5 s, so only the
/// manifest sent with the poll's advance can be ahead of the intent.
///
/// **The revert:** skip the order-intent pipeline in
/// `send_advanced_manifests`. The last manifest ahead of the intent still
/// states one instrument.
#[test]
fn a_listings_manifest_reaches_order_intent_refdata_before_its_first_intent() {
    let mut h = harness::harness(dz_publisher_runtime::Feed {
        manifest_cadence: Duration::from_secs(5),
        ..harness::order_intent_feed()
    });
    let mut seed = FakeAdapter::new(&["A-B"]);
    assert!(h.publisher.poll_listings(&mut seed));
    let _ = h.publisher.tick();

    h.clock.advance(Duration::from_secs(1));
    let mut listed = FakeAdapter::new(&["A-B", "A-C"]);
    assert!(h.publisher.poll_listings(&mut listed));
    let intent = harness::order_new(listed.handles()[1], 1_000, 1);
    h.publisher.event(Event::Intent(&intent));
    h.publisher.drained();

    let recorders = h.intent.as_ref().expect("intent");
    let intent_sent = recorders
        .mktdata
        .datagram_type_ids()
        .iter()
        .zip(recorders.mktdata.sent_order())
        .find(|(type_ids, _)| type_ids.contains(&0x30))
        .map(|(_, sent)| sent)
        .expect("the intent left");
    let stated_ahead: Vec<u32> = recorders
        .refdata
        .datagrams()
        .iter()
        .zip(recorders.refdata.sent_order())
        .filter(|(_, sent)| *sent < intent_sent)
        .flat_map(|(datagram, _)| {
            Datagram::decode(datagram, MAGIC_ORDER_INTENT)
                .expect("composed")
                .messages()
                .filter(|message| message.type_id == 0x07)
                .map(|message| {
                    dz_edge_refdata::ManifestSummary::decode(message.bytes)
                        .expect("composed")
                        .instrument_count
                })
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(
        stated_ahead.last(),
        Some(&2),
        "the last manifest ahead of the intent: {stated_ahead:?}"
    );
}

// ---------------------------------------------------------------------------
// No `EndOfSession`
// ---------------------------------------------------------------------------

/// The `ManifestSummary` messages on one recorder, in order.
fn manifests(recorder: &Recorder) -> Vec<dz_edge_refdata::ManifestSummary> {
    recorder
        .messages()
        .into_iter()
        .filter(|(type_id, _)| *type_id == 0x07)
        .map(|(_, bytes)| dz_edge_refdata::ManifestSummary::decode(&bytes).expect("composed"))
        .collect()
}

/// The teardown ends an order-intent channel with the final manifest, `Valid
/// = 0`, and sends no `EndOfSession`: the feed does not carry `0x06`, and a
/// publisher going away is signalled by a `Reset Count` change on its return.
/// Nothing is refused on the way, so no egress error is counted, and the
/// teardown keeps its six steps.
///
/// **The revert:** remove the `carries` test from `send_end_of_session`. The
/// builder refuses `0x06` and the not-carried count is 1.
#[test]
fn shutdown_sends_a_final_manifest_and_no_end_of_session() {
    let (mut h, instrument) = intent_only();
    let _ = h.publisher.tick();
    let intent = harness::order_new(instrument, 1_000, 1);
    h.publisher.event(Event::Intent(&intent));
    h.publisher.drained();

    let teardown = h.publisher.shut_down(dz_publisher_runtime::Exit::Signal);

    let recorders = h.intent.as_ref().expect("intent");
    let last = recorders
        .refdata
        .messages()
        .last()
        .cloned()
        .expect("refdata");
    assert_eq!(last.0, 0x07, "the last refdata message is the manifest");
    assert_eq!(manifests(&recorders.refdata).last().expect("one").valid, 0);
    for recorder in [&recorders.mktdata, &recorders.refdata] {
        assert!(!recorder.type_ids().contains(&0x06), "no EndOfSession");
    }
    assert_eq!(
        series(
            &h.metrics.render(),
            "dz_publisher_egress_errors_total{feed=\"order-intent\",port_role=\"mktdata\",reason=\"not_carried_by_feed\""
        ),
        0.0
    );
    assert_eq!(teardown.steps(), dz_publisher_runtime::TeardownStep::ORDER);
}

/// Beside order-intent on one shard, top-of-book still ends its session: the
/// rule is the feed's own `CARRIES`, not a list of which feeds end sessions.
///
/// **The revert:** skip `send_end_of_session` for every feed. Top-of-book's
/// mktdata ends without `0x06`.
#[test]
fn top_of_book_still_ends_its_session_beside_order_intent() {
    let mut h = harness::harness_of(&[harness::feed(), harness::order_intent_feed()]);
    let mut adapter = FakeAdapter::new(&["A-B"]);
    h.publisher.poll_listings(&mut adapter);
    let _ = h.publisher.tick();

    h.publisher.shut_down(dz_publisher_runtime::Exit::Signal);

    let tob = &h.tob.as_ref().expect("top-of-book").mktdata;
    assert_eq!(tob.type_ids().last(), Some(&0x06));
    let intent = &h.intent.as_ref().expect("intent").mktdata;
    assert!(!intent.type_ids().contains(&0x06));
}

// ---------------------------------------------------------------------------
// A restart is a new era
// ---------------------------------------------------------------------------

/// A state directory that goes away with the test, as `composition.rs` keeps
/// one: the era store is real here, because a fake would assert the fake.
struct TempStateDir(std::path::PathBuf);

impl TempStateDir {
    fn new(tag: &str) -> Self {
        let mut path = std::env::temp_dir();
        path.push(format!(
            "dz-order-intent-{tag}-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("a temporary state directory");
        Self(path)
    }
}

impl Drop for TempStateDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// One run of an order-intent process over `eras`: compose, publish one
/// intent and a tick's reference data, shut down. Returns the first
/// datagram's `(Sequence Number, Reset Count)` on mktdata and on refdata.
fn one_run(eras: &dz_publisher_egress::EraStore) -> [(u64, u8); 2] {
    let mut h = harness::harness_composed(&[harness::order_intent_feed()], eras);
    let mut adapter = FakeAdapter::new(&["A-B"]);
    h.publisher.poll_listings(&mut adapter);
    let instrument = adapter.handles()[0];
    let intent = harness::order_new(instrument, 1_000, 1);
    h.publisher.event(Event::Intent(&intent));
    h.publisher.drained();
    let _ = h.publisher.tick();
    h.publisher.shut_down(dz_publisher_runtime::Exit::Signal);

    let recorders = h.intent.as_ref().expect("intent");
    [
        recorders.mktdata.headers()[0],
        recorders.refdata.headers()[0],
    ]
}

/// A restart is a new era on both ports: the second process's first datagram
/// on each has `Sequence Number` 0 and a `Reset Count` one past the first
/// process's, which was 1 with no history. Nothing from the downtime is
/// published, and no `EndOfSession` announced the gap; the `Reset Count`
/// change is the announcement.
///
/// **The revert:** in `compose_feeds`, take `persisted_era::<OrderIntent>` for
/// an existing file instead of `begin_era`. The second run repeats the first
/// run's `Reset Count`.
#[test]
fn a_restart_begins_a_new_era_on_both_ports_and_each_series_at_zero() {
    let dir = TempStateDir::new("restart");
    let eras = dz_publisher_egress::EraStore::open(&dir.0).expect("an era store");

    assert_eq!(one_run(&eras), [(0, 1), (0, 1)], "the first era");
    assert_eq!(one_run(&eras), [(0, 2), (0, 2)], "the next era");
}

// ---------------------------------------------------------------------------
// The vectors on the wire
// ---------------------------------------------------------------------------

fn golden(name: &str) -> Vec<u8> {
    let path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../testdata/golden")
        .join(name);
    std::fs::read(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()))
}

/// The canonical intents, emitted by a venue through the composed runtime,
/// reach the wire as the golden vectors' bytes, each message from its Type ID
/// through its last byte. The lowering's own test holds the same bytes one
/// layer down; this holds that nothing between the lowering and the wire,
/// the routing, the account-wide copy's `Source ID` or the packing, changes
/// one.
///
/// **The revert:** in the publisher's account-wide branch, lower with
/// `SourceId::new(32768)` instead of the shard's. The `ScheduleCancel`
/// messages differ at offset 8.
#[test]
fn the_canonical_intents_reach_the_wire_as_the_golden_vectors() {
    let mut h = harness::harness(harness::vector_intent_feed());
    let mut adapter = harness::IntentAdapter::new(&["INTENT-1"]);
    h.publisher.poll_listings(&mut adapter);
    let script: String = (0..8).map(|n| format!("canonical {n}\n")).collect();
    dz_adapter_core::Adapter::on_payload(
        &mut adapter,
        &dz_adapter_core::Payload {
            bytes: script.as_bytes(),
            recv_ts_ns: h.clock.unix_ns(),
            connection: dz_adapter_core::ConnectionId::new("upstream"),
        },
        &mut h.publisher,
    )
    .expect("the script parses");
    h.publisher.drained();

    let messages = intent_mktdata(&h).messages();
    let files = harness::canonical::canonical(adapter.handles()[0]);
    assert_eq!(messages.len(), files.len());
    for ((_, bytes), (file, _)) in messages.iter().zip(files.iter()) {
        assert_eq!(
            bytes.as_slice(),
            golden(file).as_slice(),
            "{file}: the wire is not the vector"
        );
    }
}

// ---------------------------------------------------------------------------
// The loopback example
// ---------------------------------------------------------------------------

/// The loopback example's order-intent form, over its own document with
/// recording sinks in place of sockets: one order-intent block, alone, and
/// the example's adapter stating the eight canonical intents. Every one
/// reaches mktdata as its vector's bytes, the two schedule-cancels included.
///
/// **The revert:** drop the schedule-cancels from the example adapter's
/// script. Six messages reach the wire, not eight.
#[test]
fn the_loopback_document_publishes_every_canonical_intent() {
    let feeds = loopback::feeds(
        loopback::Form::OrderIntent,
        loopback::Destinations {
            group: harness::GROUP,
            mktdata_port: harness::MKTDATA_PORT,
            refdata_port: harness::REFDATA_PORT,
            order_mktdata_port: harness::DEPTH_MKTDATA_PORT,
            order_refdata_port: harness::DEPTH_REFDATA_PORT,
            order_snapshot_port: harness::DEPTH_SNAPSHOT_PORT,
            intent_mktdata_port: harness::INTENT_MKTDATA_PORT,
            intent_refdata_port: harness::INTENT_REFDATA_PORT,
            perp_stats_mktdata_port: harness::PERP_STATS_MKTDATA_PORT,
            perp_stats_refdata_port: harness::PERP_STATS_REFDATA_PORT,
        },
    );
    assert_eq!(feeds.len(), 1, "order-intent alone");
    let mut h = harness::harness_of(&feeds);
    let mut adapter = loopback::Fixture::new(loopback::Form::OrderIntent);
    h.publisher.poll_listings(&mut adapter);
    dz_adapter_core::Adapter::on_payload(
        &mut adapter,
        &dz_adapter_core::Payload {
            bytes: b"go",
            recv_ts_ns: 0,
            connection: dz_adapter_core::ConnectionId::new("fixture"),
        },
        &mut h.publisher,
    )
    .expect("the fixture parses anything");
    h.publisher.drained();

    let instrument = adapter.handle().expect("admitted");
    let files = loopback::intents::canonical(instrument);
    let messages = intent_mktdata(&h).messages();
    assert_eq!(messages.len(), files.len());
    for ((_, bytes), (file, _)) in messages.iter().zip(files.iter()) {
        assert_eq!(bytes.as_slice(), golden(file).as_slice(), "{file}");
    }
    assert!(h.tob.is_none() && h.mbo.is_none());
}

// ---------------------------------------------------------------------------
// Beside market-by-order on one shard
// ---------------------------------------------------------------------------

/// Market-by-order and order-intent on one shard, with one instrument
/// listed. Two packed mktdata pipelines that share the flush paths.
fn beside_orders() -> (Harness, dz_adapter_core::InstrumentRef) {
    let mut h = harness::harness_of(&[harness::order_feed(), harness::order_intent_feed()]);
    let mut adapter = FakeAdapter::new(&["A-B"]);
    h.publisher.poll_listings(&mut adapter);
    let instrument = adapter.handles()[0];
    (h, instrument)
}

fn order_mktdata(h: &Harness) -> &Recorder {
    &h.mbo.as_ref().expect("a market-by-order feed").mktdata
}

/// A payload's scope opening and closing at the clock's time, which is
/// where an inline publisher checks the hold.
fn next_payload(h: &mut Harness) {
    h.publisher.payload_scope(Some(h.clock.unix_ns()));
    h.publisher.payload_scope(None);
}

/// Each pipeline keeps its own `MAX_LIVE_HOLD`. An order add packed at 0 and
/// an intent packed half a hold later: at one hold the order datagram
/// leaves and the intent's does not, and the intent's leaves half a hold
/// after that.
///
/// **The revert:** in `flush_expired_live`, flush both pipelines of a shard
/// when either has waited the hold. The intent leaves with the order add.
#[test]
fn beside_market_by_order_each_pipeline_keeps_its_own_hold() {
    let (mut h, instrument) = beside_orders();

    h.publisher.event(harness::order_add(instrument, 101, 1));
    h.clock.advance(MAX_LIVE_HOLD / 2);
    h.publisher
        .event(Event::Intent(&harness::order_new(instrument, 2, 7)));
    assert_eq!(order_mktdata(&h).len(), 0, "the add is packed");
    assert_eq!(intent_mktdata(&h).len(), 0, "the intent is packed");

    h.clock.advance(MAX_LIVE_HOLD / 2);
    next_payload(&mut h);
    assert_eq!(order_mktdata(&h).len(), 1, "the add has waited the hold");
    assert_eq!(intent_mktdata(&h).len(), 0, "the intent has waited half");

    h.clock.advance(MAX_LIVE_HOLD / 2);
    next_payload(&mut h);
    assert_eq!(
        counts(intent_mktdata(&h)),
        [1],
        "the intent has waited the hold"
    );
    assert_eq!(order_mktdata(&h).len(), 1);
}

/// A batch boundary closes the depth feed's datagram and not the intent
/// feed's: the boundary is market-by-order's `0x13`, and order-intent does
/// not carry it. The intent leaves when the input drains.
///
/// **The revert:** in `batch_boundary`, flush the shard's order-intent
/// pipeline too. The intent leaves at the boundary.
#[test]
fn beside_market_by_order_a_batch_boundary_flushes_only_the_depth_feed() {
    let (mut h, instrument) = beside_orders();

    h.publisher
        .event(Event::Intent(&harness::order_new(instrument, 1, 7)));
    h.publisher.event(harness::order_add(instrument, 101, 1));
    h.publisher.batch_boundary(Some(5), 1);

    assert_eq!(
        order_mktdata(&h).datagram_type_ids(),
        [vec![0x10, 0x13]],
        "the add and the boundary, sent"
    );
    assert_eq!(intent_mktdata(&h).len(), 0, "the intent is still packed");
    assert!(!intent_mktdata(&h).type_ids().contains(&0x13));

    h.publisher.drained();
    assert_eq!(order_new_tags(intent_mktdata(&h)), [7]);
}

/// A depth desync resets and holds its instrument on market-by-order, and
/// leaves order-intent alone. An intent packed before the reset stays
/// packed: the reset sends the depth feed's datagram, not the intent
/// feed's. An intent on the held instrument still leaves, while the
/// instrument's order events are dropped, because the hold is the depth
/// feed's recovery and the intent feed has no book to recover.
///
/// **The revert:** drop intents on a held instrument, as `order_route`
/// does. The second intent is counted as held for recovery and never
/// leaves.
#[test]
fn beside_market_by_order_a_depth_desync_leaves_intents_alone() {
    let (mut h, instrument) = beside_orders();

    h.publisher
        .event(Event::Intent(&harness::order_new(instrument, 1, 7)));
    h.publisher
        .desynchronised(instrument, dz_adapter_core::Desync::UpstreamGap);
    assert!(h.publisher.is_held(instrument));
    assert!(
        order_mktdata(&h).type_ids().contains(&0x14),
        "the reset is on market-by-order"
    );
    assert_eq!(intent_mktdata(&h).len(), 0, "the intent is still packed");

    h.publisher.event(harness::order_add(instrument, 101, 2));
    h.publisher
        .event(Event::Intent(&harness::order_new(instrument, 3, 8)));
    h.publisher.drained();

    assert_eq!(order_new_tags(intent_mktdata(&h)), [7, 8]);
    assert_eq!(
        h.publisher.held_for_recovery(),
        1,
        "the add, not the intent"
    );
    assert!(
        !intent_mktdata(&h).type_ids().contains(&0x14),
        "no reset on order-intent"
    );
}
