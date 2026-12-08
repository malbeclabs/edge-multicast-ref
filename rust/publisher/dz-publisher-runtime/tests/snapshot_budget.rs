//! A tick serves as many periodic snapshots as the process's byte budget
//! carries, and each channel still laps at its own cycle.
//!
//! The runtime used to capture one periodic snapshot per 10 ms tick for the
//! whole process. Six market-by-price channels of about 29,000 instruments
//! on 10 s cycles want about 2,900 a second, and at a hundred they lapped in
//! 72 s to 17 minutes. These tests stand that set up and drive the tick
//! body's snapshot steps: the periodic captures, then every channel's pacer.

mod harness;

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::num::{NonZeroU32, NonZeroU64};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dz_adapter_core::{Adapter, Side};
use dz_edge_mbp::SnapshotBegin;
use dz_publisher_runtime::budget::{SnapshotBudget, DEFAULT_SNAPSHOT_BUDGET};
use dz_publisher_runtime::run::{Listings, Snapshots, Tick, Ticker, TICK};
use dz_publisher_runtime::{Feed, FeedSpec, ShardName};
use harness::{depth_feed, harness_publishing, order_feed, FakeAdapter, Harness, Recorder};

const TYPE_SNAPSHOT_BEGIN: u8 = 0x20;

/// The six channels the shortfall was measured on: about 29,000
/// instruments, the largest more than half of them.
const MEASURED: [usize; 6] = [15_800, 6_628, 3_004, 1_382, 1_115, 1_067];

const TICK_NS: u64 = 10_000_000;

/// One depth block per entry of `sizes`, each its own shard, `Channel ID`
/// and ports, on `cycle`, at `rate` snapshot datagrams a second.
fn depth_shards(sizes: &[usize], cycle: Duration, rate: Option<u32>) -> Vec<Feed> {
    (0..sizes.len())
        .map(|index| {
            let offset = u16::try_from(index).expect("a handful of shards") * 10;
            Feed {
                shard: ShardName::new(&shard_name(index)).expect("a lowercase name"),
                channel_id: 10 + u8::try_from(index).expect("a handful of shards"),
                mktdata_port: 40_000 + offset,
                refdata_port: 40_001 + offset,
                snapshot_port: Some(40_002 + offset),
                snapshot_cycle: Some(cycle),
                snapshot_rate: rate.and_then(NonZeroU32::new),
                ..depth_feed()
            }
        })
        .collect()
}

fn shard_name(index: usize) -> String {
    format!(
        "shard-{}",
        char::from(b'a' + u8::try_from(index).expect("few"))
    )
}

/// A one-level book for every instrument of every shard: each snapshot is
/// one datagram, as a small book's is.
fn listed(sizes: &[usize]) -> FakeAdapter {
    let symbols: Vec<(String, String)> = sizes
        .iter()
        .enumerate()
        .flat_map(|(index, size)| {
            (0..*size).map(move |n| (format!("I{index}-{n}"), shard_name(index)))
        })
        .collect();
    let listings: Vec<(&str, &str)> = symbols
        .iter()
        .map(|(symbol, shard)| (symbol.as_str(), shard.as_str()))
        .collect();
    FakeAdapter::on_shards(&listings).with_book(&[(Side::Bid, "100.00", "5.000")])
}

fn composed(sizes: &[usize], cycle: Duration, rate: Option<u32>) -> (Harness, FakeAdapter) {
    let total: usize = sizes.iter().sum();
    let mut h = harness_publishing(&depth_shards(sizes, cycle, rate), total);
    let mut adapter = listed(sizes);
    assert!(h.publisher.poll_listings(&mut adapter));
    assert_eq!(h.publisher.refdata().instruments().len(), total);
    (h, adapter)
}

fn snapshot_port(h: &Harness, shard: usize) -> &Recorder {
    h.shards[shard]
        .mbp
        .as_ref()
        .and_then(|feed| feed.snapshot.as_ref())
        .expect("a market-by-price shard with a snapshot port")
}

/// Run `ticks` of the tick body's two snapshot steps, the periodic captures
/// then every channel's pacer, as the loop does. Returns, per tick, how many
/// snapshot datagrams each shard's port held after it.
fn run(h: &mut Harness, adapter: &FakeAdapter, ticks: usize) -> Vec<Vec<usize>> {
    let shards = h.shards.len();
    let mut held = Vec::with_capacity(ticks);
    for _ in 0..ticks {
        h.clock.advance(TICK);
        let refused = h.publisher.periodic_snapshots(adapter);
        assert!(refused.is_empty(), "{refused:?}");
        let refused = h.publisher.pace_snapshots();
        assert!(refused.is_empty(), "{refused:?}");
        held.push(
            (0..shards)
                .map(|shard| snapshot_port(h, shard).len())
                .collect(),
        );
    }
    held
}

/// For one shard, the ticks each instrument was snapshotted on, by
/// `Instrument ID`. Every snapshot here is one datagram, so the datagram's
/// index says which tick sent it.
fn snapshotted_on(
    recorder: &Recorder,
    held: &[Vec<usize>],
    shard: usize,
) -> BTreeMap<u32, Vec<usize>> {
    let begins: Vec<u32> = recorder
        .messages()
        .iter()
        .filter(|(type_id, _)| *type_id == TYPE_SNAPSHOT_BEGIN)
        .map(|(_, bytes)| {
            SnapshotBegin::decode(bytes)
                .expect("composed")
                .instrument_id
        })
        .collect();
    assert_eq!(begins.len(), recorder.len(), "one datagram per snapshot");
    let mut on: BTreeMap<u32, Vec<usize>> = BTreeMap::new();
    let mut tick = 0;
    for (index, instrument) in begins.into_iter().enumerate() {
        while held[tick][shard] <= index {
            tick += 1;
        }
        on.entry(instrument).or_default().push(tick);
    }
    on
}

/// The value of the one series of `family` carrying every stated label.
fn gauge(h: &Harness, family: &str, labels: &[(&str, &str)]) -> f64 {
    let rendered = h.metrics.render();
    let line = rendered
        .lines()
        .find(|line| {
            line.starts_with(&format!("{family}{{"))
                && labels
                    .iter()
                    .all(|(name, value)| line.contains(&format!("{name}=\"{value}\"")))
        })
        .unwrap_or_else(|| panic!("no {family} {labels:?} in\n{rendered}"));
    line.rsplit(' ')
        .next()
        .and_then(|value| value.parse().ok())
        .expect("a sample value")
}

/// The measured set: six shards, 28,996 instruments, 10 s cycles. Every
/// instrument is snapshotted within its first cycle, and again a cycle
/// later, give or take one tick; every channel's pass gauge reads its cycle;
/// and neither shortfall is counted.
///
/// The largest channel wants 1,580 snapshots a second, which is more
/// datagrams than the default `[[feed]] snapshot_rate` of 800 carries, so
/// the blocks state 2,000: the per-channel rate is still each channel's own
/// limit, beneath the process's budget.
///
/// **The revert:** one periodic snapshot per tick. Twenty-one seconds take
/// 2,100 snapshots of the 57,992 asked for, and the largest channel's first
/// pass would take 17 minutes.
#[test]
fn six_channels_of_twenty_nine_thousand_instruments_lap_within_their_ten_second_cycles() {
    let cycle = Duration::from_secs(10);
    let (mut h, adapter) = composed(&MEASURED, cycle, Some(2_000));
    let ticks = 2_100;
    let held = run(&mut h, &adapter, ticks);

    let cycle_ticks = 1_000;
    for (shard, size) in MEASURED.iter().enumerate() {
        let on = snapshotted_on(snapshot_port(&h, shard), &held, shard);
        assert_eq!(
            on.len(),
            *size,
            "shard {shard}: every instrument snapshotted"
        );
        for (instrument, ticks) in &on {
            assert!(
                ticks[0] <= cycle_ticks,
                "shard {shard}: instrument {instrument} first snapshotted on tick {}",
                ticks[0]
            );
            for pair in ticks.windows(2) {
                assert!(
                    (pair[1] - pair[0]).abs_diff(cycle_ticks) <= 1,
                    "shard {shard}: instrument {instrument} snapshotted on ticks {ticks:?}"
                );
            }
            assert!(ticks.len() >= 2, "shard {shard}: {instrument} on {ticks:?}");
        }
        let pass = gauge(
            &h,
            "dz_publisher_snapshot_pass_seconds",
            &[("channel_id", &(10 + shard).to_string())],
        );
        assert!(
            (pass - 10.0).abs() <= 0.011,
            "shard {shard}: a pass of {pass} s"
        );
    }
    assert_eq!(h.publisher.snapshot_schedule_overruns(), 0);
    assert_eq!(h.publisher.snapshot_laps_late(), 0);
}

/// The same set at the default `[[feed]] snapshot_rate`: the process's
/// budget carries it, the largest channel's own rate does not, and that is
/// counted as that channel's late laps and not as the budget's overrun.
///
/// **The revert:** count a channel held back by its own rate as an overrun
/// of the budget. The operator is told to raise a budget that is not short.
#[test]
fn a_channel_its_own_rate_cannot_carry_is_late_and_the_budget_is_not_blamed() {
    let (mut h, adapter) = composed(&MEASURED, Duration::from_secs(10), None);
    let _ = run(&mut h, &adapter, 2_100);
    assert!(h.publisher.snapshot_laps_late() > 0);
    assert_eq!(h.publisher.snapshot_schedule_overruns(), 0);
    let late = gauge(&h, "dz_publisher_snapshot_laps_late_total", &[]);
    assert!(late > 0.0, "the late laps are a series: {late}");
    // The largest channel laps at its rate, 15,800 / 800 = 19.75 s, and its
    // gauge says so; the others lap in their cycle.
    let largest = gauge(
        &h,
        "dz_publisher_snapshot_pass_seconds",
        &[("channel_id", "10")],
    );
    assert!((largest - 19.75).abs() <= 0.011, "a pass of {largest} s");
    for shard in 1..MEASURED.len() {
        let pass = gauge(
            &h,
            "dz_publisher_snapshot_pass_seconds",
            &[("channel_id", &(10 + shard).to_string())],
        );
        assert!((pass - 10.0).abs() <= 0.011, "shard {shard}: {pass}");
    }
}

/// Six shards of 500 instruments on 1 s cycles want 3,000 small groups a
/// second, about 350 KB. Under a budget of 100,000 bytes a second, 1,000 a
/// tick:
///
/// - no tick sends more than its share and one group past it, and no window
///   more than `B + rate x W + one group`: the budget is a bound, not a
///   target, and many groups in one tick are not a burst beyond it;
/// - the budget is used, not left idle: over the run the bytes sent are
///   within a group a tick of the rate;
/// - the shortfall is counted, on the publisher and as a series, and the
///   passes it stretches read long on their gauge.
///
/// **The reverts:** take every due instrument whatever the budget, and a
/// tick sends 30 groups, three times its share; or never count, and the
/// overrun stays at 0.
#[test]
fn the_budget_bounds_every_tick_and_a_shortfall_is_counted() {
    let sizes = [500; 6];
    let (mut h, adapter) = composed(&sizes, Duration::from_secs(1), None);
    let rate = 100_000;
    h.publisher
        .set_snapshot_budget(NonZeroU64::new(rate).expect("not zero"));
    let per_tick = SnapshotBudget::new(NonZeroU64::new(rate).expect("not zero")).per_tick();
    let ticks = 500;
    let held = run(&mut h, &adapter, ticks);

    // Bytes per tick, read off what each shard's port recorded.
    let lengths: Vec<Vec<usize>> = (0..sizes.len())
        .map(|shard| {
            snapshot_port(&h, shard)
                .datagrams()
                .iter()
                .map(Vec::len)
                .collect()
        })
        .collect();
    let group = lengths
        .iter()
        .flatten()
        .copied()
        .max()
        .expect("something was sent") as u64;
    let mut per_tick_bytes = Vec::with_capacity(ticks);
    let mut before = vec![0; sizes.len()];
    for now in &held {
        let mut bytes = 0u64;
        for shard in 0..sizes.len() {
            bytes += lengths[shard][before[shard]..now[shard]]
                .iter()
                .map(|n| *n as u64)
                .sum::<u64>();
            before[shard] = now[shard];
        }
        per_tick_bytes.push(bytes);
    }
    assert!(
        per_tick_bytes
            .iter()
            .all(|bytes| *bytes <= per_tick + group),
        "a tick sent more than {per_tick} + {group}: {:?}",
        per_tick_bytes.iter().max()
    );
    // Every window of whole ticks, in bytes: at most one tick's share, the
    // rate over the window and one group.
    for start in 0..ticks {
        let mut sent = 0u64;
        for (width, bytes) in per_tick_bytes[start..].iter().enumerate() {
            sent += bytes;
            let window = width as u64 * TICK_NS * rate / 1_000_000_000;
            assert!(
                sent <= per_tick + window + group,
                "ticks {start}..={}: {sent} bytes",
                start + width
            );
        }
    }
    // Used, not idle: past the first cycle, within a group a tick of the
    // rate.
    let total: u64 = per_tick_bytes.iter().sum();
    let floor = (ticks as u64 - 100) * per_tick;
    assert!(total >= floor, "{total} bytes in {ticks} ticks");

    let overruns = h.publisher.snapshot_schedule_overruns();
    assert!(overruns > 300, "{overruns} ticks counted of {ticks}");
    assert_eq!(
        gauge(&h, "dz_publisher_snapshot_schedule_overruns_total", &[]),
        overruns as f64
    );
    assert_eq!(
        h.publisher.snapshot_laps_late(),
        0,
        "no channel's own rate is short"
    );
}

/// The control: the same set under the default budget, which carries it
/// eleven times over. Nothing is counted, and every channel laps in its
/// second.
#[test]
fn the_default_budget_carries_what_the_cycles_ask() {
    let sizes = [500; 6];
    let (mut h, adapter) = composed(&sizes, Duration::from_secs(1), None);
    assert_eq!(h.publisher.snapshot_budget(), DEFAULT_SNAPSHOT_BUDGET.get());
    let _ = run(&mut h, &adapter, 500);
    assert_eq!(h.publisher.snapshot_schedule_overruns(), 0);
    assert_eq!(h.publisher.snapshot_laps_late(), 0);
    for shard in 0..sizes.len() {
        let pass = gauge(
            &h,
            "dz_publisher_snapshot_pass_seconds",
            &[("channel_id", &(10 + shard).to_string())],
        );
        assert!((pass - 1.0).abs() <= 0.011, "shard {shard}: {pass}");
    }
}

/// A deep order book on one shard and many small level books on another,
/// sharing every tick. The deep book is still sent at its channel's rate, 8
/// datagrams a tick, as a deep book's pacing has it; the small books, many in
/// one tick, go on being served beside it; and the run's ticks go through
/// the real tick body.
///
/// **The reverts:** send a capture whole, and the deep book is 371 datagrams
/// in one tick; or let the deep book's cost stop the small books, and the
/// level shard is served nothing while it is in flight.
#[test]
fn a_deep_book_is_still_paced_while_small_books_share_its_ticks() {
    let shard_a = ShardName::new("deep").expect("a lowercase name");
    let shard_b = ShardName::new("small").expect("a lowercase name");
    let feeds = [
        Feed {
            shard: shard_a,
            snapshot_cycle: Some(Duration::from_secs(1)),
            ..order_feed()
        },
        Feed {
            spec: FeedSpec::MarketByPrice,
            shard: shard_b,
            channel_id: 20,
            mktdata_port: 40_100,
            refdata_port: 40_101,
            snapshot_port: Some(40_102),
            snapshot_cycle: Some(Duration::from_secs(1)),
            ..depth_feed()
        },
    ];
    let mut h = harness_publishing(&feeds, 501);
    let orders: Vec<(u64, Side, &str, &str)> = (1..=10_000)
        .map(|id| (id, Side::Bid, "100.25", "2.500"))
        .collect();
    let mut listings = vec![("DEEP-1", "deep")];
    let small: Vec<String> = (0..500).map(|n| format!("S-{n}")).collect();
    listings.extend(small.iter().map(|symbol| (symbol.as_str(), "small")));
    let mut adapter = FakeAdapter::on_shards(&listings)
        .with_book(&[(Side::Bid, "100.00", "5.000")])
        .with_orders(&orders);
    assert!(h.publisher.poll_listings(&mut adapter));

    let deep = h.shards[0]
        .mbo
        .as_ref()
        .and_then(|feed| feed.snapshot.clone())
        .expect("an order feed with a snapshot port");
    let levels = h.shards[1]
        .mbp
        .as_ref()
        .and_then(|feed| feed.snapshot.clone())
        .expect("a level feed with a snapshot port");
    let clock = h.clock.clone();
    let publisher = RefCell::new(h.publisher);
    let adapter: Arc<Mutex<Box<dyn Adapter>>> = Arc::new(Mutex::new(Box::new(adapter)));
    let mut ticker = Ticker::new();

    let mut per_tick = Vec::new();
    for _ in 0..300 {
        clock.advance(TICK);
        let before = (deep.len(), levels.len());
        let tick = Tick {
            now_ns: Some(publisher.borrow().unix_ns()),
            late: Duration::ZERO,
            listings: Listings::Gate,
            snapshots: Snapshots::Clock,
        };
        assert!(ticker.tick(&publisher, &adapter, tick).is_none());
        per_tick.push((deep.len() - before.0, levels.len() - before.1));
    }
    assert!(
        per_tick.iter().all(|(deep, _)| *deep <= 8),
        "the deep book left faster than its rate: {per_tick:?}"
    );
    let in_flight: Vec<usize> = per_tick
        .iter()
        .filter(|(deep, _)| *deep == 8)
        .map(|(_, small)| *small)
        .collect();
    assert!(
        in_flight.len() > 40,
        "the deep book was paced over many ticks"
    );
    assert!(
        in_flight.iter().all(|small| (4..=6).contains(small)),
        "five hundred small books a second are five a tick, deep book or not: {in_flight:?}"
    );
}
