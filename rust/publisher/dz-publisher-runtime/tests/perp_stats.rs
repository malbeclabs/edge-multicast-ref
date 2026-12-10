//! Perp-stats as a runtime feed: the session, the pass, packing, routing,
//! the refusals and a restart (design, Part 3, 3.4).
//!
//! Each poll is a full pass, one `PerpStats` per admitted perpetual, and the
//! pass is the recovery. What a subscriber can hold the publisher to is on
//! the wire: definitions paced over the cycle, a manifest that counts the
//! perpetuals, heartbeats while mktdata is idle, each pass packed nine to a
//! datagram, and an `EndOfSession` at the end.

mod harness;

#[path = "../examples/loopback/document.rs"]
mod loopback;

use std::time::Duration;

use dz_edge_perp_stats::MAGIC_PERP_STATS;
use dz_publisher_egress::RouteState;
use dz_publisher_refdata::Clock as _;
use dz_publisher_runtime::{Exit, FeedSpec, Inconsistency, MAX_LIVE_HOLD};
use harness::{Harness, PerpStatsAdapter, Recorder};

/// The `ManifestSummary` messages on one recorder, in order.
fn manifests(recorder: &Recorder) -> Vec<dz_edge_refdata::ManifestSummary> {
    recorder
        .messages()
        .into_iter()
        .filter(|(type_id, _)| *type_id == 0x07)
        .map(|(_, bytes)| dz_edge_refdata::ManifestSummary::decode(&bytes).expect("composed"))
        .collect()
}

/// The `Instrument ID` of every definition on one recorder, distinct.
fn defined(recorder: &Recorder) -> std::collections::BTreeSet<u32> {
    recorder
        .messages()
        .into_iter()
        .filter(|(type_id, _)| *type_id == 0x02)
        .map(|(_, bytes)| {
            dz_edge_refdata::InstrumentDefinition::decode(&bytes, 3)
                .expect("a definition")
                .instrument_id
        })
        .collect()
}

/// Every datagram on a recorder carries the perp-stats magic, `0x4450`,
/// little-endian on the wire.
fn assert_perp_stats_magic(recorder: &Recorder) {
    for datagram in recorder.datagrams() {
        assert_eq!(
            u16::from_le_bytes([datagram[0], datagram[1]]),
            MAGIC_PERP_STATS,
            "every datagram is a perp-stats datagram"
        );
    }
}

/// A publisher whose only feed is perp-stats, with `count` perpetuals listed.
fn perp_stats_only(count: usize) -> (Harness, PerpStatsAdapter) {
    perp_stats_of(harness::perp_stats_feed(), count)
}

fn perp_stats_of(feed: dz_publisher_runtime::Feed, count: usize) -> (Harness, PerpStatsAdapter) {
    // Above the harness's usual sixteen, for a pass of twenty.
    let mut h = harness::harness_publishing(&[feed], 64);
    let symbols: Vec<String> = (0..count).map(|n| format!("PERP-{n}")).collect();
    let symbols: Vec<&str> = symbols.iter().map(String::as_str).collect();
    let mut adapter = PerpStatsAdapter::new(&symbols);
    h.publisher.poll_listings(&mut adapter);
    assert_eq!(adapter.handles().len(), count, "every perpetual admitted");
    (h, adapter)
}

// ---------------------------------------------------------------------------
// The session
// ---------------------------------------------------------------------------

/// One perp-stats shard with two admitted perpetuals, stepped on the manual
/// clock past one `definition_cycle` with no poll. Refdata holds both
/// definitions and a manifest counting two; idle mktdata holds heartbeats;
/// the teardown sends the final manifest and then `EndOfSession` on mktdata.
/// Every datagram is a perp-stats datagram.
///
/// **The revert:** leave the perp-stats slot out of `ShardFeeds::tick`. No
/// definition or heartbeat leaves.
#[test]
fn a_perp_stats_shard_heartbeats_cycles_its_definitions_and_ends_its_session() {
    let feed = dz_publisher_runtime::Feed {
        definition_cycle: Duration::from_secs(3),
        ..harness::perp_stats_feed()
    };
    let (mut h, _adapter) = perp_stats_of(feed, 2);

    for _ in 0..35 {
        h.clock.advance(Duration::from_millis(100));
        let _ = h.publisher.tick();
    }
    let recorders = h.perp_stats.clone().expect("a perp-stats feed");
    assert_eq!(defined(&recorders.refdata).len(), 2, "both definitions");
    let counted = manifests(&recorders.refdata);
    assert!(!counted.is_empty(), "a manifest on refdata");
    assert!(counted
        .iter()
        .all(|manifest| manifest.instrument_count == 2));
    let heartbeats = recorders
        .mktdata
        .type_ids()
        .iter()
        .filter(|type_id| **type_id == 0x01)
        .count();
    assert!(heartbeats >= 3, "heartbeats on idle mktdata: {heartbeats}");
    assert!(!recorders.refdata.type_ids().contains(&0x01));

    let refdata_before = recorders.refdata.len();
    let teardown = h.publisher.shut_down(dz_publisher_runtime::Exit::Signal);
    let last_refdata = recorders
        .refdata
        .messages()
        .last()
        .cloned()
        .expect("refdata");
    assert_eq!(last_refdata.0, 0x07, "the final manifest");
    assert!(recorders.refdata.len() > refdata_before);
    assert_eq!(manifests(&recorders.refdata).last().expect("one").valid, 0);
    assert_eq!(recorders.mktdata.type_ids().last(), Some(&0x06));
    assert_eq!(teardown.steps(), dz_publisher_runtime::TeardownStep::ORDER);

    assert_perp_stats_magic(&recorders.mktdata);
    assert_perp_stats_magic(&recorders.refdata);
}

/// The teardown ends a perp-stats channel's session: the feed carries
/// `0x06`, so `EndOfSession` is the last thing on mktdata and leaves after
/// the final manifest on refdata, and nothing is refused on the way.
///
/// **The revert:** skip the perp-stats slot in the teardown's
/// `EndOfSession` phase. Mktdata ends without `0x06`.
#[test]
fn shut_down_ends_the_perp_stats_session() {
    let (mut h, _adapter) = perp_stats_only(1);
    let _ = h.publisher.tick();

    h.publisher.shut_down(dz_publisher_runtime::Exit::Signal);

    let recorders = h.perp_stats.as_ref().expect("perp-stats");
    let mktdata = recorders.mktdata.datagram_type_ids();
    assert_eq!(
        mktdata.last().map(Vec::as_slice),
        Some([0x06].as_slice()),
        "EndOfSession, alone, last on mktdata: {mktdata:?}"
    );
    assert!(!recorders.refdata.type_ids().contains(&0x06));
    let exposition = h.metrics.render();
    let errors: f64 = exposition
        .lines()
        .filter(|line| line.starts_with("dz_publisher_egress_errors_total"))
        .filter_map(|line| line.rsplit(' ').next()?.parse::<f64>().ok())
        .sum();
    assert_eq!(errors, 0.0, "nothing refused on the way down");
}

// ---------------------------------------------------------------------------
// The pass, packed
// ---------------------------------------------------------------------------

/// The perp-stats messages on one recorder, decoded, in wire order.
fn passes(recorder: &Recorder) -> Vec<dz_edge_perp_stats::PerpStats> {
    recorder
        .messages()
        .into_iter()
        .filter(|(type_id, _)| *type_id == 0x30)
        .map(|(_, bytes)| dz_edge_perp_stats::PerpStats::decode(&bytes).expect("decodes"))
        .collect()
}

/// The message count of each datagram, in order.
fn counts(recorder: &Recorder) -> Vec<u8> {
    recorder
        .datagrams()
        .iter()
        .map(|datagram| {
            dz_edge_core::Datagram::decode(datagram, MAGIC_PERP_STATS)
                .expect("composed")
                .header()
                .msg_count
        })
        .collect()
}

fn rendered(exposition: &str, prefix: &str) -> f64 {
    exposition
        .lines()
        .filter(|line| line.starts_with(prefix))
        .filter_map(|line| line.rsplit(' ').next()?.parse::<f64>().ok())
        .sum()
}

/// One poll of twenty perpetuals is one payload whose adapter emits twenty
/// events. They pack nine to a datagram, the most 1,208 bytes hold of
/// 124-byte messages: the MTU sends the two full ones as the next message
/// arrives, and the last two leave when the input drains. The three take
/// `Sequence Number`s 0, 1 and 2, and every message states the payload's
/// fetch time.
///
/// **The revert:** leave `PerpStats` out of `packs_live`. Twenty datagrams
/// of one leave.
#[test]
fn a_pass_of_twenty_perpetuals_leaves_as_nine_nine_and_two_at_drain() {
    let (mut h, mut adapter) = perp_stats_only(20);
    let fetched = h.clock.unix_ns();

    adapter.poll("", fetched, &mut h.publisher);
    let mktdata = h.perp_stats.clone().expect("perp-stats").mktdata;
    assert_eq!(
        counts(&mktdata),
        [9, 9],
        "only full datagrams before the drain"
    );

    dz_adapter_core::EventSink::drained(&mut h.publisher);
    assert_eq!(counts(&mktdata), [9, 9, 2]);
    let sequence: Vec<u64> = mktdata.headers().iter().map(|(seq, _)| *seq).collect();
    assert_eq!(sequence, [0, 1, 2]);
    let messages = passes(&mktdata);
    assert_eq!(messages.len(), 20);
    assert!(
        messages
            .iter()
            .all(|message| message.fetched_ts_ns == fetched),
        "every message of one pass carries its fetch time"
    );
    let instruments: Vec<u32> = messages
        .iter()
        .map(|message| message.instrument_id)
        .collect();
    assert_eq!(
        instruments,
        (1..=20).collect::<Vec<u32>>(),
        "in listing order"
    );
    assert_perp_stats_magic(&mktdata);
}

/// A partial datagram leaves once its first message has waited
/// `MAX_LIVE_HOLD`, at the next payload, though the input never reports
/// drained and no tick runs. Three messages are packed and held inside the
/// hold; at the hold the three leave in one datagram. The tick's own flush
/// sends everything packed whatever its age, so only a payload or an event
/// can show the hold.
///
/// **The revert:** leave the perp-stats slot out of the condition in
/// `flush_expired_live`, `if depth || intent {`. Nothing leaves at the hold.
#[test]
fn a_partial_pass_leaves_at_the_hold_with_no_drain() {
    let (mut h, mut adapter) = perp_stats_only(3);
    let fetched = h.clock.unix_ns();
    let mktdata = h.perp_stats.clone().expect("perp-stats").mktdata;

    adapter.poll("", fetched, &mut h.publisher);
    h.clock.advance(MAX_LIVE_HOLD / 2);
    dz_adapter_core::EventSink::payload_scope(&mut h.publisher, Some(h.clock.unix_ns()));
    dz_adapter_core::EventSink::payload_scope(&mut h.publisher, None);
    assert_eq!(mktdata.len(), 0, "held inside the hold");

    h.clock.advance(MAX_LIVE_HOLD / 2);
    dz_adapter_core::EventSink::payload_scope(&mut h.publisher, Some(h.clock.unix_ns()));
    dz_adapter_core::EventSink::payload_scope(&mut h.publisher, None);
    assert_eq!(counts(&mktdata), [3], "sent at the hold");
    assert_eq!(passes(&mktdata).len(), 3);
}

/// A day's notional with three decimals cannot be carried at the fixed
/// exponent of `-2`. That one field leaves as `0`, the wire's marker for
/// unavailable, the others leave as stated, and one `too_precise` refusal is
/// counted.
///
/// **The revert:** drop the message on a field refusal. Nothing leaves.
#[test]
fn a_refused_field_publishes_unavailable_and_counts_one_refusal() {
    let (mut h, mut adapter) = perp_stats_only(1);
    let fetched = h.clock.unix_ns();

    adapter.poll("notional 0 1234.567", fetched, &mut h.publisher);
    dz_adapter_core::EventSink::drained(&mut h.publisher);

    let messages = passes(&h.perp_stats.as_ref().expect("perp-stats").mktdata);
    assert_eq!(messages.len(), 1, "the message is sent");
    let message = messages[0];
    assert_eq!(message.day_notional_volume_raw, 0, "published unavailable");
    assert_eq!(message.mark_price_raw, 100_025, "the others as stated");
    assert_eq!(message.open_interest_raw, 1_234_567);
    assert_eq!(message.funding_raw, 12_500_000);
    assert_eq!(h.publisher.refusals().too_precise, 1);
    assert_eq!(
        rendered(
            &h.metrics.render(),
            "dz_publisher_lowering_refusals_total{reason=\"too_precise\""
        ),
        1.0
    );
}

/// Perp-stats goes to the instrument's own shard and no other. On a shard
/// with no perp-stats feed it is counted unroutable and nothing is sent, even
/// with a perp-stats feed on another shard; and a quote or an order event for
/// a perpetual on a perp-stats shard is unroutable too.
///
/// No document resolves this pair of shards, since a perp-stats shard names
/// no other feed and every shard carries the same specifications. It is
/// stated as structs because what it holds is the routing, which asks the
/// instrument's own shard.
///
/// **The revert:** send on any shard's perp-stats pipeline. The spot
/// instrument's statistics leave on the other shard.
#[test]
fn perp_stats_on_a_process_without_the_feed_are_unroutable_and_order_events_on_a_perp_stats_process_too(
) {
    let spot_shard = dz_publisher_runtime::ShardName::new(harness::SHARD_A).expect("a name");
    let perp_shard = dz_publisher_runtime::ShardName::new(harness::SHARD_B).expect("a name");
    let feeds = [
        dz_publisher_runtime::Feed {
            shard: spot_shard,
            ..harness::feed()
        },
        dz_publisher_runtime::Feed {
            shard: perp_shard,
            ..harness::perp_stats_feed()
        },
    ];
    let mut h = harness::harness_of(&feeds);
    let mut spot = harness::FakeAdapter::on_shards(&[("SPOT-0", harness::SHARD_A)]);
    h.publisher.poll_listings(&mut spot);
    let spot = spot.handles()[0];
    let mut perps = PerpStatsAdapter::new(&["PERP-0"]).on_shard(harness::SHARD_B);
    h.publisher.poll_listings_now(&mut perps);
    let perp = perps.handles()[0];

    let fetched = h.clock.unix_ns();
    let stats = harness::perp_stats_stated(0, fetched);
    dz_adapter_core::EventSink::event(
        &mut h.publisher,
        dz_adapter_core::Event::PerpStats {
            instrument: spot,
            stats: &stats,
        },
    );
    dz_adapter_core::EventSink::drained(&mut h.publisher);
    assert_eq!(
        h.publisher.unroutable(),
        1,
        "no perp-stats feed on its shard"
    );
    let perp_recorders = h.shards[1].perp_stats.clone().expect("perp-stats on beta");
    assert!(
        passes(&perp_recorders.mktdata).is_empty(),
        "not on the other shard"
    );

    // A quote and an order event for a perpetual on the perp-stats shard.
    dz_adapter_core::EventSink::event(&mut h.publisher, harness::quote(perp, fetched));
    dz_adapter_core::EventSink::event(&mut h.publisher, harness::order_add(perp, 7, fetched));
    dz_adapter_core::EventSink::drained(&mut h.publisher);
    assert_eq!(
        h.publisher.unroutable(),
        3,
        "neither has a feed on its shard"
    );
    let spot_recorders = h.shards[0].tob.clone().expect("top-of-book on alpha");
    assert_eq!(spot_recorders.mktdata.len(), 0, "nothing on the spot shard");
    assert_eq!(perp_recorders.mktdata.len(), 0, "nor on the perp-stats one");
}

/// A pass records no latency arrival: a perp-stats message carries only our
/// fetch time, and `venue_to_recv` needs the venue's. Filed under
/// `book_update` it would move a histogram an operator reads for book
/// latency. The channel's last-published gauge still moves.
///
/// **The revert:** call `arrival` in the branch and pack it. Each latency
/// family observes the pass.
#[test]
fn perp_stats_record_no_latency_arrival() {
    let (mut h, mut adapter) = perp_stats_only(3);
    let fetched = h.clock.unix_ns();

    dz_adapter_core::EventSink::payload_scope(&mut h.publisher, Some(fetched));
    adapter.poll("", fetched, &mut h.publisher);
    dz_adapter_core::EventSink::payload_scope(&mut h.publisher, None);
    h.clock.advance(Duration::from_millis(3));
    dz_adapter_core::EventSink::drained(&mut h.publisher);

    assert_eq!(
        passes(&h.perp_stats.as_ref().expect("perp-stats").mktdata).len(),
        3
    );
    let exposition = h.metrics.render();
    for family in [
        "dz_publisher_recv_to_send_latency_seconds_count",
        "dz_publisher_venue_to_recv_latency_seconds_count",
    ] {
        assert_eq!(rendered(&exposition, family), 0.0, "{family}");
    }
    assert!(
        rendered(
            &exposition,
            "dz_publisher_channel_last_published_timestamp_seconds{"
        ) > 0.0,
        "the channel still shows it published"
    );
}

/// Statistics for a handle the instrument table does not hold refuse the
/// whole message, since there is no `Instrument ID` to publish under: one
/// `unknown_instrument` refusal, and nothing sent.
///
/// **The revert:** send `PerpStats::unavailable` for it. A message leaves.
#[test]
fn an_unknown_instrument_counts_one_refusal_and_sends_nothing() {
    let (mut h, _adapter) = perp_stats_only(1);
    let fetched = h.clock.unix_ns();
    let stats = harness::perp_stats_stated(0, fetched);

    dz_adapter_core::EventSink::event(
        &mut h.publisher,
        dz_adapter_core::Event::PerpStats {
            instrument: dz_adapter_core::InstrumentRef::from_admission(99),
            stats: &stats,
        },
    );
    dz_adapter_core::EventSink::drained(&mut h.publisher);

    assert_eq!(h.publisher.refusals().unknown_instrument, 1);
    assert_eq!(h.publisher.unroutable(), 0, "refused, not unroutable");
    assert!(passes(&h.perp_stats.as_ref().expect("perp-stats").mktdata).is_empty());
}

// ---------------------------------------------------------------------------
// The consistency guard and the fan-out readings
// ---------------------------------------------------------------------------

/// The perp-stats mktdata transmitter starts refusing non-transiently, as a
/// socket whose route has gone does. The next tick's heartbeat finds it, and
/// the tick ends the process on the consistency guard, naming `mktdata`.
///
/// **The revert:** leave the perp-stats slot out of
/// `ShardFeeds::dark_transmitter`. The tick returns no exit.
#[test]
fn a_dark_perp_stats_transmitter_fires_the_consistency_guard() {
    let (mut h, _adapter) = perp_stats_only(1);
    assert!(h.publisher.tick().is_none(), "nothing is wrong yet");

    h.perp_stats
        .as_ref()
        .expect("perp-stats")
        .mktdata_refusal
        .set(true);
    h.clock.advance(Duration::from_secs(2));
    let exit = h.publisher.tick().expect("the mktdata transmitter is gone");

    match &exit {
        Exit::ConsistencyGuard(Inconsistency::EgressDark { sink }) => {
            assert_eq!(sink, "mktdata");
        }
        other => panic!("expected a dark transmitter, got {other:?}"),
    }
}

/// A perp-stats reference path that fails non-transiently, on mktdata and on
/// refdata, is dropped and named under `perp-stats`, and ends nothing.
///
/// **The revert:** leave the perp-stats slot out of
/// `ShardFeeds::dropped_sinks`. Nothing is named.
#[test]
fn a_dropped_perp_stats_reference_path_is_named() {
    let (mut h, _adapter) = perp_stats_only(1);
    assert!(h.publisher.tick().is_none());
    assert!(h.publisher.dropped_sinks().is_empty());

    let recorders = h.perp_stats.clone().expect("perp-stats");
    recorders.reference_refusal.set(true);
    recorders.refdata_reference_refusal.set(true);
    h.clock.advance(Duration::from_secs(2));
    assert!(
        h.publisher.tick().is_none(),
        "a reference path ends nothing"
    );

    let dropped = h.publisher.dropped_sinks();
    let named: Vec<(&str, &str, FeedSpec)> = dropped
        .iter()
        .map(|d| (d.name, d.port_role.as_str(), d.spec))
        .collect();
    assert_eq!(
        named,
        [
            ("mktdata-reference", "mktdata", FeedSpec::PerpStats),
            ("refdata-reference", "refdata", FeedSpec::PerpStats),
        ],
        "{dropped:?}"
    );
}

/// The perp-stats mktdata transmitter finds its route down. The process
/// holds on, and the route reading names that member as down.
///
/// **The revert:** leave the perp-stats slot out of
/// `ShardFeeds::route_states`. No member reads as down.
#[test]
fn a_perp_stats_route_down_is_read_as_down() {
    let (mut h, _adapter) = perp_stats_only(1);
    assert!(h.publisher.tick().is_none());

    h.perp_stats
        .as_ref()
        .expect("perp-stats")
        .mktdata_route_down
        .set(true);
    h.clock.advance(Duration::from_secs(2));
    assert!(h.publisher.tick().is_none(), "a route down ends nothing");

    let down: Vec<String> = h
        .publisher
        .route_states()
        .iter()
        .filter(|sink| sink.state == RouteState::Down)
        .map(ToString::to_string)
        .collect();
    assert_eq!(down.len(), 1, "{down:?}");
    assert!(
        down[0].starts_with("`mktdata` on the mktdata port role of `perp-stats`"),
        "{down:?}"
    );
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
            "dz-perp-stats-{tag}-{}-{:?}",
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

/// One run of a perp-stats process over `eras`: compose, publish one pass
/// and a tick's reference data, shut down. Returns the first datagram's
/// `(Sequence Number, Reset Count)` on mktdata and on refdata.
fn one_run(eras: &dz_publisher_egress::EraStore) -> [(u64, u8); 2] {
    let mut h = harness::harness_composed(&[harness::perp_stats_feed()], eras);
    let mut adapter = PerpStatsAdapter::new(&["PERP-0"]);
    h.publisher.poll_listings(&mut adapter);
    let fetched = h.clock.unix_ns();
    adapter.poll("", fetched, &mut h.publisher);
    dz_adapter_core::EventSink::drained(&mut h.publisher);
    let _ = h.publisher.tick();
    h.publisher.shut_down(dz_publisher_runtime::Exit::Signal);

    let recorders = h.perp_stats.as_ref().expect("perp-stats");
    [
        recorders.mktdata.headers()[0],
        recorders.refdata.headers()[0],
    ]
}

/// A restart is a new era on both ports: the second process's first datagram
/// on each has `Sequence Number` 0 and a `Reset Count` one past the first
/// process's, which was 1 with no history. Nothing from the downtime is
/// published; the next poll is a full pass.
///
/// **The revert:** in `compose_feeds`, take `persisted_era::<PerpStatsFeed>`
/// for an existing file instead of `begin_era`. The second run repeats the
/// first run's `Reset Count`.
#[test]
fn a_restart_begins_a_new_perp_stats_era() {
    let dir = TempStateDir::new("restart");
    let eras = dz_publisher_egress::EraStore::open(&dir.0).expect("an era store");

    assert_eq!(one_run(&eras), [(0, 1), (0, 1)], "the first era");
    assert_eq!(one_run(&eras), [(0, 2), (0, 2)], "the next era");
}

// ---------------------------------------------------------------------------
// The loopback example
// ---------------------------------------------------------------------------

/// The loopback example's perp-stats form, over its own document with
/// recording sinks in place of sockets: one perp-stats block, alone, and the
/// example's adapter stating one poll's pass of a dozen perpetuals with some
/// values absent. Mktdata holds every perpetual once, in two datagrams of
/// nine and three, and refdata holds their definitions.
///
/// **The revert:** omit the perp-stats block from the example's document,
/// stating its top-of-book block instead. No `0x30` is published.
#[test]
fn the_loopback_example_publishes_one_full_pass() {
    let feeds = loopback::feeds(
        loopback::Form::PerpStats,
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
    assert_eq!(feeds.len(), 1, "perp-stats alone");
    let mut h = harness::harness_publishing(&feeds, 16);
    let mut adapter = loopback::Fixture::new(loopback::Form::PerpStats);
    h.publisher.poll_listings(&mut adapter);
    assert_eq!(adapter.perpetuals().len(), loopback::PERP_SYMBOLS.len());
    for _ in 0..12 {
        h.clock.advance(Duration::from_millis(100));
        let _ = h.publisher.tick();
    }

    let fetched = h.clock.unix_ns();
    dz_adapter_core::Adapter::on_payload(
        &mut adapter,
        &dz_adapter_core::Payload {
            bytes: b"go",
            recv_ts_ns: fetched,
            connection: dz_adapter_core::ConnectionId::new("fixture"),
        },
        &mut h.publisher,
    )
    .expect("the fixture parses anything");
    dz_adapter_core::EventSink::drained(&mut h.publisher);

    let recorders = h.perp_stats.clone().expect("a perp-stats feed");
    let messages = passes(&recorders.mktdata);
    let mut instruments: Vec<u32> = messages.iter().map(|m| m.instrument_id).collect();
    instruments.sort_unstable();
    assert_eq!(instruments, (1..=12).collect::<Vec<u32>>(), "each once");
    assert!(messages.iter().all(|m| m.fetched_ts_ns == fetched));
    let pass_counts: Vec<u8> = recorders
        .mktdata
        .datagrams()
        .iter()
        .map(|datagram| {
            dz_edge_core::Datagram::decode(datagram, MAGIC_PERP_STATS).expect("composed")
        })
        .filter(|datagram| datagram.messages().any(|message| message.type_id == 0x30))
        .map(|datagram| datagram.header().msg_count)
        .collect();
    assert_eq!(pass_counts, [9, 3], "two datagrams");
    assert!(
        messages.iter().any(|m| m.impact_bid_price_raw == 0)
            && messages.iter().any(|m| m.premium_raw == 0),
        "some values absent"
    );
    assert_eq!(
        defined(&recorders.refdata),
        (1..=12).collect(),
        "refdata holds every definition"
    );
    assert!(h.tob.is_none() && h.intent.is_none());
}
