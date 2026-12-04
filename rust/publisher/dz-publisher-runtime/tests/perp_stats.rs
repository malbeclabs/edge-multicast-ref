//! Perp-stats as a runtime feed: the session, the pass, packing, routing,
//! the refusals and a restart (design, Part 3, 3.4).
//!
//! Each poll is a full pass, one `PerpStats` per admitted perpetual, and the
//! pass is the recovery. What a subscriber can hold the publisher to is on
//! the wire: definitions paced over the cycle, a manifest that counts the
//! perpetuals, heartbeats while mktdata is idle, each pass packed nine to a
//! datagram, and an `EndOfSession` at the end.

mod harness;

use std::time::Duration;

use dz_edge_perp_stats::MAGIC_PERP_STATS;
use dz_publisher_refdata::Clock as _;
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
    let mut h = harness::harness(feed);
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
