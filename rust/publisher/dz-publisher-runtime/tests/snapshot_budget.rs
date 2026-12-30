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

use dz_adapter_core::{Adapter, Desync, EventSink, Side};
use dz_edge_mbp::SnapshotBegin;
use dz_publisher_runtime::budget::{SnapshotBudget, DEFAULT_SNAPSHOT_BUDGET};
use dz_publisher_runtime::run::{Listings, Snapshots, Tick, Ticker, TICK};
use dz_publisher_runtime::{Feed, FeedSpec, ShardName, SnapshotError};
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
                send_buffer_bytes: None,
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
    run_stepping(h, adapter, &vec![TICK; ticks])
}

/// [`run`], with the clock advanced by each of `steps` in turn rather than
/// by [`TICK`]: a live tick is `TICK` plus its body and the timer's slop.
fn run_stepping(h: &mut Harness, adapter: &FakeAdapter, steps: &[Duration]) -> Vec<Vec<usize>> {
    let shards = h.shards.len();
    let mut held = Vec::with_capacity(steps.len());
    for step in steps {
        h.clock.advance(*step);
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

/// Every depth channel states its cycle, and when its last pass closed. A
/// healthy rotation's last pass is never older than its cycle; one that
/// stops, here because the snapshot step no longer runs, keeps the pass
/// gauge at its last value while the last pass ages past `1.1 x cycle`,
/// which is what the alert on it reads.
///
/// **The reverts:** set the last pass only when the rotation is composed,
/// and a healthy rotation reads stopped once its first cycle is up; or set
/// it only when a pass closes, and before the first one closes it is 0, a
/// rotation that never completes a pass the whole epoch old from startup.
#[test]
fn each_channel_states_its_cycle_and_a_stopped_rotation_ages() {
    let cycle = Duration::from_secs(1);
    let sizes = [100, 50];
    let (mut h, adapter) = composed(&sizes, cycle, None);
    let now = |h: &Harness| h.publisher.unix_ns() as f64 / 1e9;
    let channel = |shard: usize| (10 + shard).to_string();
    for shard in 0..sizes.len() {
        let labels = [("channel_id", channel(shard))];
        let labels: Vec<(&str, &str)> = labels.iter().map(|(k, v)| (*k, v.as_str())).collect();
        assert_eq!(
            gauge(&h, "dz_publisher_snapshot_cycle_seconds", &labels),
            1.0
        );
        let composed_at = gauge(
            &h,
            "dz_publisher_snapshot_last_pass_timestamp_seconds",
            &labels,
        );
        assert!((composed_at - now(&h)).abs() < 1e-6, "{composed_at}");
    }

    for _ in 0..250 {
        let _ = run(&mut h, &adapter, 1);
        for shard in 0..sizes.len() {
            let labels = [("channel_id", channel(shard))];
            let labels: Vec<(&str, &str)> = labels.iter().map(|(k, v)| (*k, v.as_str())).collect();
            let age = now(&h)
                - gauge(
                    &h,
                    "dz_publisher_snapshot_last_pass_timestamp_seconds",
                    &labels,
                );
            assert!(age <= 1.1, "shard {shard}: a healthy rotation aged {age} s");
        }
    }

    // The snapshot step stops: the clock goes on, and nothing is captured.
    h.clock.advance(Duration::from_secs(2));
    let labels = [("channel_id", "10")];
    let pass = gauge(&h, "dz_publisher_snapshot_pass_seconds", &labels);
    assert!(
        (pass - 1.0).abs() <= 0.011,
        "the pass gauge still reads {pass}"
    );
    let age = now(&h)
        - gauge(
            &h,
            "dz_publisher_snapshot_last_pass_timestamp_seconds",
            &labels,
        );
    assert!(age > 1.1 * 1.0, "a stopped rotation aged only {age} s");
}

/// The measured set on a live loop's ticks: each one 11, 12 or 13 ms, as a
/// tick is `TICK` plus its body and the timer's slop, and on a mix of the
/// three. Every channel's rate is 1,600, just above the 1,580 a second the
/// largest channel's cycle asks for. Every channel still laps within its
/// cycle, every instrument is snapshotted again within a cycle and a tick of
/// the last time, and nothing is counted late.
///
/// **The revert:** cap the pacer and the budget at one tick's worth. A
/// channel then sends `B` per real tick, not its rate, and the largest laps
/// in 10.86 s on 11 ms ticks, 11.84 s on 12 ms and 12.83 s on 13 ms: the
/// last two past the `1.1 x cycle` a conformance check allows.
#[test]
fn a_channel_laps_within_its_cycle_on_ticks_longer_than_ten_milliseconds() {
    let cycle = Duration::from_secs(10);
    // Each run is 21 s: two passes and a tick or two. A step of 0 stands
    // for a mix of 11, 12 and 13 ms, drawn from a fixed generator.
    let mut mixed = 0x9E37_79B9_7F4A_7C15u64;
    let cases: Vec<(String, Vec<Duration>)> = [11, 13, 12, 0]
        .into_iter()
        .map(|ms| {
            let mut steps = Vec::new();
            let mut now = Duration::ZERO;
            while now < Duration::from_secs(21) {
                let next = if ms == 0 {
                    mixed ^= mixed << 13;
                    mixed ^= mixed >> 7;
                    mixed ^= mixed << 17;
                    Duration::from_millis(11 + mixed % 3)
                } else {
                    Duration::from_millis(ms)
                };
                now += next;
                steps.push(next);
            }
            let name = if ms == 0 {
                "11 to 13 ms".to_owned()
            } else {
                format!("{ms} ms")
            };
            (name, steps)
        })
        .collect();
    for (name, steps) in cases {
        let (mut h, adapter) = composed(&MEASURED, cycle, Some(1_600));
        let held = run_stepping(&mut h, &adapter, &steps);
        let at: Vec<Duration> = steps
            .iter()
            .scan(Duration::ZERO, |now, step| {
                *now += *step;
                Some(*now)
            })
            .collect();
        let longest = steps.iter().max().copied().unwrap_or(TICK);
        for (shard, size) in MEASURED.iter().enumerate() {
            let on = snapshotted_on(snapshot_port(&h, shard), &held, shard);
            assert_eq!(on.len(), *size, "{name}, shard {shard}: every instrument");
            for (instrument, ticks) in &on {
                // The first pass starts on the first tick.
                assert!(
                    at[ticks[0]] <= at[0] + cycle + longest,
                    "{name}, shard {shard}: {instrument} first at {:?}",
                    at[ticks[0]]
                );
                assert!(ticks.len() >= 2, "{name}, shard {shard}: {instrument}");
                for pair in ticks.windows(2) {
                    let interval = at[pair[1]] - at[pair[0]];
                    assert!(
                        interval <= cycle + longest,
                        "{name}, shard {shard}: {instrument} again after {interval:?}"
                    );
                }
            }
            let pass = gauge(
                &h,
                "dz_publisher_snapshot_pass_seconds",
                &[("channel_id", &(10 + shard).to_string())],
            );
            assert!(
                pass > 0.0 && pass <= cycle.as_secs_f64() + longest.as_secs_f64(),
                "{name}, shard {shard}: a pass of {pass} s"
            );
        }
        assert_eq!(h.publisher.snapshot_laps_late(), 0, "{name}");
        assert_eq!(h.publisher.snapshot_schedule_overruns(), 0, "{name}");
    }
}

/// One channel of 100 instruments on a 1 s cycle at `snapshot_rate` 200,
/// twice what the cycle asks, and a 60 ms loop gap mid-lap. The backlog the
/// gap leaves, six instruments, wants more than the channel holds after it,
/// two ticks' worth or four, so the slot waits a tick; the catch-up absorbs
/// it, every lap still closes on its second, and none is counted late. (A
/// 30 ms gap leaves three, which two ticks' worth now carries at once.)
///
/// **The revert:** count every lap that waited on its slot. The gap's lap is
/// late, and the operator is told to raise a rate that is not short.
#[test]
fn a_loop_gap_the_catch_up_absorbs_is_not_a_late_lap() {
    let (mut h, adapter) = composed(&[100], Duration::from_secs(1), Some(200));
    let mut steps = vec![TICK; 350];
    steps[150] = Duration::from_millis(60);
    let _ = run_stepping(&mut h, &adapter, &steps);
    let pass = gauge(
        &h,
        "dz_publisher_snapshot_pass_seconds",
        &[("channel_id", "10")],
    );
    assert!((pass - 1.0).abs() <= 0.011, "a pass of {pass} s");
    assert_eq!(h.publisher.snapshot_laps_late(), 0);
}

/// A stall longer than the catch-up absorbs: one 300 ms loop gap. The
/// schedule drops what is past `CATCH_UP`, so the lap it falls in is longer
/// than its cycle whatever the rate, and the slot waits on the backlog. That
/// time is the loop's, so the lap is not counted late, at a rate twice what
/// the cycle asks and on the six measured channels at 1,600. The pass gauge
/// still reads the wall length a subscriber waited. A channel whose rate is
/// short is still counted with the same stall.
///
/// **The revert:** judge the lap on its wall length. The stall's lap is
/// late at 200 and at 1,600 alike, and the operator is told to raise a rate
/// that is not short.
#[test]
fn a_stall_past_the_catch_up_is_the_loops_and_not_a_late_lap() {
    let stalled = |ticks: usize| {
        let mut steps = vec![TICK; ticks];
        steps[ticks / 2] = Duration::from_millis(300);
        steps
    };

    let (mut h, adapter) = composed(&[100], Duration::from_secs(1), Some(200));
    let _ = run_stepping(&mut h, &adapter, &stalled(350));
    assert_eq!(h.publisher.snapshot_laps_late(), 0, "100 at 200");
    let longest = gauge(
        &h,
        "dz_publisher_snapshot_pass_seconds",
        &[("channel_id", "10")],
    );
    assert!(longest > 0.0, "a pass was measured");

    let (mut h, adapter) = composed(&MEASURED, Duration::from_secs(10), Some(1_600));
    let mut passes = Vec::new();
    let steps = stalled(2_100);
    for chunk in steps.chunks(10) {
        let _ = run_stepping(&mut h, &adapter, chunk);
        passes.push(gauge(
            &h,
            "dz_publisher_snapshot_pass_seconds",
            &[("channel_id", "10")],
        ));
    }
    assert!(
        passes.iter().any(|pass| *pass > 10.1),
        "the stall's lap is longer on the wall: {:?}",
        passes.iter().copied().fold(0.0, f64::max)
    );
    assert_eq!(
        h.publisher.snapshot_laps_late(),
        0,
        "the measured set at 1,600"
    );

    let (mut h, adapter) = composed(&MEASURED, Duration::from_secs(10), None);
    let _ = run_stepping(&mut h, &adapter, &stalled(2_100));
    assert!(
        h.publisher.snapshot_laps_late() > 0,
        "a rate that is short is still counted"
    );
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

/// A deep book whose snapshot port loses every datagram to a full send
/// buffer, beside a shard of 100 small books on a 1 s cycle, under a budget
/// of 100,000 bytes a second. The deep book's channel sends at 800 a
/// second, more than the whole budget, so it is taken only with nothing
/// else in flight and holds the small books back while its group is in
/// flight, about 470 ms. The fan-out absorbs the loss and the group still
/// advances, paced by its channel's rate, but nothing reached the wire, so
/// none of it is charged to the process's budget: once the group ends, the
/// small books go on at once.
///
/// **The revert:** charge the bytes the paced send composed. The lost group
/// leaves the budget some 400 KB in debt, about four seconds at its rate, and
/// the small books are starved for all of it, counted as overruns against a
/// budget nothing used.
#[test]
fn a_snapshot_lost_before_the_wire_costs_the_budget_nothing() {
    let feeds = [
        Feed {
            shard: ShardName::new("deep").expect("a lowercase name"),
            snapshot_cycle: Some(Duration::from_secs(10)),
            ..order_feed()
        },
        Feed {
            spec: FeedSpec::MarketByPrice,
            shard: ShardName::new("small").expect("a lowercase name"),
            channel_id: 20,
            mktdata_port: 40_100,
            refdata_port: 40_101,
            snapshot_port: Some(40_102),
            snapshot_cycle: Some(Duration::from_secs(1)),
            ..depth_feed()
        },
    ];
    let mut h = harness_publishing(&feeds, 101);
    h.publisher
        .set_snapshot_budget(NonZeroU64::new(100_000).expect("not zero"));
    let orders: Vec<(u64, Side, &str, &str)> = (1..=10_000)
        .map(|id| (id, Side::Bid, "100.25", "2.500"))
        .collect();
    let mut listings = vec![("DEEP-1", "deep")];
    let small: Vec<String> = (0..100).map(|n| format!("S-{n}")).collect();
    listings.extend(small.iter().map(|symbol| (symbol.as_str(), "small")));
    let mut adapter = FakeAdapter::on_shards(&listings)
        .with_book(&[(Side::Bid, "100.00", "5.000")])
        .with_orders(&orders);
    assert!(h.publisher.poll_listings(&mut adapter));
    let deep = h.shards[0].mbo.clone().expect("an order feed");
    deep.snapshot_would_block
        .as_ref()
        .expect("a snapshot port")
        .set(true);
    let levels = h.shards[1]
        .mbp
        .as_ref()
        .and_then(|feed| feed.snapshot.clone())
        .expect("a level feed with a snapshot port");

    // The deep book's first capture falls due at 10 s; run 6 s past it.
    for _ in 0..1_600 {
        h.clock.advance(TICK);
        let refused = h.publisher.periodic_snapshots(&adapter);
        assert!(refused.is_empty(), "{refused:?}");
        let refused = h.publisher.pace_snapshots();
        assert!(refused.is_empty(), "{refused:?}");
    }
    assert_eq!(
        deep.snapshot.as_ref().expect("a snapshot port").len(),
        0,
        "the deep book's port lost everything"
    );
    // 16 s at 100 a second, less the half second the group was in flight.
    let sent = levels.len();
    assert!(sent >= 1_500, "the small books sent {sent}");
    let overruns = h.publisher.snapshot_schedule_overruns();
    assert!(overruns <= 60, "{overruns} ticks counted");
}

/// A shard whose one instrument is held for its recovery has nothing the
/// rotation would take, so a tick the budget runs out on is not an overrun
/// on its account. A deep book on another shard puts the budget in debt for
/// some seconds after its capture, with its own next capture still nine
/// seconds off; the held shard's rotation reads due all the while.
///
/// **The revert:** count a rotation as due whatever it would take. Every
/// tick of that debt, some 450, is an overrun, and the operator is told to
/// raise a budget that held nothing back.
#[test]
fn a_rotation_whose_instruments_are_all_held_is_not_an_overrun() {
    let feeds = [
        Feed {
            shard: ShardName::new("deep").expect("a lowercase name"),
            snapshot_cycle: Some(Duration::from_secs(10)),
            ..order_feed()
        },
        Feed {
            shard: ShardName::new("held").expect("a lowercase name"),
            channel_id: 20,
            mktdata_port: 40_100,
            refdata_port: 40_101,
            snapshot_port: Some(40_102),
            snapshot_cycle: Some(Duration::from_secs(1)),
            ..order_feed()
        },
    ];
    let mut h = harness_publishing(&feeds, 2);
    h.publisher
        .set_snapshot_budget(NonZeroU64::new(100_000).expect("not zero"));
    let orders: Vec<(u64, Side, &str, &str)> = (1..=10_000)
        .map(|id| (id, Side::Bid, "100.25", "2.500"))
        .collect();
    let mut adapter =
        FakeAdapter::on_shards(&[("DEEP-1", "deep"), ("HELD-1", "held")]).with_orders(&orders);
    assert!(h.publisher.poll_listings(&mut adapter));
    let held = adapter.handles()[1];
    h.publisher.desynchronised(held, Desync::UpstreamGap);
    assert!(h.publisher.is_held(held));

    let deep = h.shards[0].mbo.clone().expect("an order feed");
    let deep = deep.snapshot.as_ref().expect("a snapshot port");
    for _ in 0..1_600 {
        h.clock.advance(TICK);
        let refused = h.publisher.periodic_snapshots(&adapter);
        assert!(refused.is_empty(), "{refused:?}");
        let refused = h.publisher.pace_snapshots();
        assert!(refused.is_empty(), "{refused:?}");
    }
    assert!(deep.len() > 300, "the deep book was captured once");
    assert!(h.publisher.is_held(held), "nothing released the hold");
    assert_eq!(h.publisher.snapshot_schedule_overruns(), 0);
}

/// A catalog refresh mid-lap: a channel of 500 instruments on a 1 s cycle
/// has 50 withdrawn and 100 listed while its lap is under way, so its
/// published count, and with it the derived tick, changes from 2 ms to
/// 1.82 ms between two instruments.
///
/// - The cursor keeps its place: every instrument that stayed is
///   snapshotted again within a tenth past its cycle, the limit a
///   conformance check allows, and no sooner than four fifths of it, so the
///   lap the refresh fell in neither restarted nor skipped ahead. (Shorter
///   than the cycle is expected across the refresh: the withdrawn
///   instruments ahead of the cursor are no longer walked, and the rest are
///   walked at the new count's shorter tick.)
/// - A withdrawn instrument is never snapshotted after it left. A listed one
///   is snapshotted by the end of the walk after the one the refresh fell
///   in, so within two cycles of the refresh, which is the next snapshot
///   cycle the specification asks a set change to be in (Session Lifecycle,
///   item 6). Not sooner than the walk in progress wraps: the walk ends at
///   the slots it began with, so an addition delays none of the instruments
///   it wraps to.
/// - From the first full lap after the refresh, every instrument's interval
///   is its cycle within a tick, and the pass gauge reads the cycle.
///
/// **The reverts:** restart the cursor on a refresh, and the instruments
/// the lap had already passed are snapshotted again about 0.4 s later; or
/// keep the derived tick of the old count, and every lap after the refresh
/// takes 1.1 s.
#[test]
fn a_catalog_refresh_mid_lap_keeps_the_cursor_and_the_intervals() {
    let cycle = Duration::from_secs(1);
    let mut h = harness_publishing(&depth_shards(&[500], cycle, None), 600);
    let mut before = listed(&[500]);
    assert!(h.publisher.poll_listings(&mut before));
    let first_handles = before.handles().to_vec();
    let id_of = |h: &Harness, handle| {
        h.publisher
            .refdata()
            .instruments()
            .get(handle)
            .expect("admitted")
            .instrument_id
    };
    let withdrawn: Vec<u32> = first_handles
        .iter()
        .enumerate()
        .filter(|(n, _)| n % 10 == 5)
        .map(|(_, handle)| id_of(&h, *handle))
        .collect();

    // 1.4 s: one full lap and most of a second.
    let mut held = run(&mut h, &before, 140);
    let refresh_tick = held.len();

    let mut symbols: Vec<(String, String)> = (0..500)
        .filter(|n| n % 10 != 5)
        .map(|n| (format!("I0-{n}"), shard_name(0)))
        .collect();
    symbols.extend((0..100).map(|n| (format!("N-{n}"), shard_name(0))));
    let listings: Vec<(&str, &str)> = symbols
        .iter()
        .map(|(symbol, shard)| (symbol.as_str(), shard.as_str()))
        .collect();
    let mut after = FakeAdapter::on_shards(&listings).with_book(&[(Side::Bid, "100.00", "5.000")]);
    for (n, handle) in first_handles.iter().enumerate() {
        if n % 10 == 5 {
            after.withdraw(*handle);
        }
    }
    assert!(h.publisher.poll_listings(&mut after));
    assert_eq!(h.publisher.refdata().instruments().len(), 550);
    let listed_ids: Vec<u32> = after.handles()[450..]
        .iter()
        .map(|handle| id_of(&h, *handle))
        .collect();

    held.extend(run(&mut h, &after, 360));
    let on = snapshotted_on(snapshot_port(&h, 0), &held, 0);
    let tick_ms = 10;
    let cycle_ticks = 100;
    for id in &withdrawn {
        let ticks = on.get(id).map(Vec::as_slice).unwrap_or_default();
        assert!(
            ticks.iter().all(|tick| *tick < refresh_tick),
            "withdrawn {id} snapshotted on {ticks:?}, refreshed at {refresh_tick}"
        );
    }
    // The walk the refresh fell in wraps at the first snapshot after the
    // refresh of the instrument in the table's first slot.
    let first_id = id_of(&h, first_handles[0]);
    let wrap = on[&first_id]
        .iter()
        .copied()
        .find(|tick| *tick >= refresh_tick)
        .expect("the walk in progress wraps");
    for id in &listed_ids {
        let ticks = on.get(id).expect("a listed instrument is snapshotted");
        assert!(
            ticks[0] > wrap && ticks[0] <= refresh_tick + 2 * cycle_ticks + 1,
            "listed {id} first on {}, the walk wrapped on {wrap}, refreshed at {refresh_tick}",
            ticks[0]
        );
    }
    let settled = refresh_tick + 2 * cycle_ticks;
    let mut checked = 0;
    for (id, ticks) in &on {
        if withdrawn.contains(id) {
            continue;
        }
        for pair in ticks.windows(2) {
            let interval = pair[1] - pair[0];
            assert!(
                (80..=110).contains(&interval),
                "{id}: snapshotted on {ticks:?}, an interval of {} ms",
                interval * tick_ms
            );
            if pair[0] >= settled {
                assert!(
                    interval.abs_diff(cycle_ticks) <= 1,
                    "{id}: after the refresh settled, {ticks:?}"
                );
                checked += 1;
            }
            if pair[0] < refresh_tick && pair[1] >= refresh_tick {
                checked += 1;
            }
        }
    }
    assert!(checked > 500, "{checked} intervals checked");
    let pass = gauge(
        &h,
        "dz_publisher_snapshot_pass_seconds",
        &[("channel_id", "10")],
    );
    assert!((pass - 1.0).abs() <= 0.011, "a pass of {pass} s");
    assert_eq!(h.publisher.snapshot_laps_late(), 0);
}

/// Seven market-by-order channels, each with one book of 10,000 orders on a
/// 1 s cycle, under the default budget: each group is 371 datagrams, about
/// 450 KB, sent at its channel's 800 a second, about 0.98 MB a second.
/// Seven at once would be 6.9 MB a second against the budget's 4. A channel
/// takes a group only while the process's budget can carry its rate beside
/// the groups already in flight, so over every window of ticks the bytes
/// sent stay within `2B + rate x W` and one tick of every channel in
/// flight, the first datagrams of a capture included.
///
/// **The revert:** admit a capture whenever the budget holds anything. All
/// seven start within a tick or two and send at their rates, about 1 MB
/// over the bound in half a second.
#[test]
fn several_deep_groups_in_flight_stay_within_the_budget() {
    let shards = 7;
    let feeds: Vec<Feed> = (0..shards)
        .map(|index| {
            let offset = u16::try_from(index).expect("few") * 10;
            Feed {
                spec: FeedSpec::MarketByOrder,
                shard: ShardName::new(&shard_name(index)).expect("a lowercase name"),
                channel_id: 10 + u8::try_from(index).expect("few"),
                mktdata_port: 40_000 + offset,
                refdata_port: 40_001 + offset,
                snapshot_port: Some(40_002 + offset),
                snapshot_cycle: Some(Duration::from_secs(1)),
                ..depth_feed()
            }
        })
        .collect();
    let mut h = harness_publishing(&feeds, shards);
    let orders: Vec<(u64, Side, &str, &str)> = (1..=10_000)
        .map(|id| (id, Side::Bid, "100.25", "2.500"))
        .collect();
    let symbols: Vec<(String, String)> = (0..shards)
        .map(|index| (format!("DEEP-{index}"), shard_name(index)))
        .collect();
    let listings: Vec<(&str, &str)> = symbols
        .iter()
        .map(|(symbol, shard)| (symbol.as_str(), shard.as_str()))
        .collect();
    let mut adapter = FakeAdapter::on_shards(&listings).with_orders(&orders);
    assert!(h.publisher.poll_listings(&mut adapter));
    let ports: Vec<Recorder> = (0..shards)
        .map(|shard| {
            h.shards[shard]
                .mbo
                .as_ref()
                .and_then(|feed| feed.snapshot.clone())
                .expect("an order feed with a snapshot port")
        })
        .collect();

    let (worst, in_flight_most) = window_over_bound(&mut h, &adapter, &ports, 400);
    assert!(worst <= 0, "a window sent {worst} bytes over the bound");
    assert!(
        in_flight_most <= IN_FLIGHT_AT_MOST,
        "{in_flight_most} channels sent in one tick"
    );
    assert!(
        ports.iter().all(|port| port.len() > 371),
        "every channel was served: {:?}",
        ports.iter().map(Recorder::len).collect::<Vec<_>>()
    );
}

/// The channels with a group in flight at once under the default budget,
/// each sending at the default 800 full datagrams a second.
const IN_FLIGHT_AT_MOST: usize = 4;

/// Run `ticks` of the tick body's two snapshot steps and measure the
/// snapshot bytes sent on `ports` against the budget's window bound: the
/// most any window of ticks sent past `2B + rate x W` and one tick of every
/// channel in flight, and the most channels that sent in one tick.
fn window_over_bound(
    h: &mut Harness,
    adapter: &FakeAdapter,
    ports: &[Recorder],
    ticks: usize,
) -> (i64, usize) {
    let mut sent_before = vec![0usize; ports.len()];
    let mut per_tick_bytes = Vec::with_capacity(ticks);
    let mut in_flight_most = 0;
    for _ in 0..ticks {
        h.clock.advance(TICK);
        let refused = h.publisher.periodic_snapshots(adapter);
        assert!(refused.is_empty(), "{refused:?}");
        let refused = h.publisher.pace_snapshots();
        assert!(refused.is_empty(), "{refused:?}");
        let mut bytes = 0u64;
        let mut sending = 0;
        for (shard, port) in ports.iter().enumerate() {
            let datagrams = port.datagrams();
            let new = &datagrams[sent_before[shard]..];
            if !new.is_empty() {
                sending += 1;
            }
            bytes += new.iter().map(|d| d.len() as u64).sum::<u64>();
            sent_before[shard] = datagrams.len();
        }
        in_flight_most = in_flight_most.max(sending);
        per_tick_bytes.push(bytes);
    }

    let rate = DEFAULT_SNAPSHOT_BUDGET.get();
    let per_tick = SnapshotBudget::new(DEFAULT_SNAPSHOT_BUDGET).per_tick();
    // One tick of every channel that can be in flight at once: two ticks'
    // worth of full datagrams each, the most a pacer holds.
    let channel_tick = 2 * 8 * 1_232;
    let excess = IN_FLIGHT_AT_MOST as u64 * channel_tick;
    let mut worst = 0i64;
    for start in 0..ticks {
        let mut sent = 0u64;
        for (width, bytes) in per_tick_bytes[start..].iter().enumerate() {
            sent += bytes;
            let window = (width as u64 + 1) * TICK_NS * rate / 1_000_000_000;
            let bound = 2 * per_tick + window + excess;
            worst = worst.max(sent as i64 - bound as i64);
        }
    }
    (worst, in_flight_most)
}

/// Seven market-by-order channels as above, each with a book of one order
/// beside its book of 10,000 orders. The rotation takes a channel's books in
/// a fixed order, so every lap a deep group is captured right after a small
/// one. The small group leaves in the call that captured it, but the deep
/// group after it stays in flight at the channel's rate, so it must still be
/// weighed against the groups already in flight: the window bound holds,
/// and every channel is served about equally.
///
/// **The revert:** decide from the channel's last group, not from the book
/// about to be captured. Each deep group follows a small group that did not
/// stay, so it skips the commitment on every lap: one window goes about
/// 1.1 MB over the bound, and two channels fall to about two thirds of the
/// others' datagrams.
#[test]
fn a_deep_book_after_a_small_one_still_commits_its_rate() {
    let shards = 7;
    let feeds = order_shards(0, shards, Duration::from_secs(1));
    let mut h = harness_publishing(&feeds, 2 * shards);
    let orders: Vec<(u64, Side, &str, &str)> = (1..=10_000)
        .map(|id| (id, Side::Bid, "100.25", "2.500"))
        .collect();
    let symbols: Vec<(String, String, String)> = (0..shards)
        .map(|index| {
            (
                format!("SMALL-{index}"),
                format!("DEEP-{index}"),
                shard_name(index),
            )
        })
        .collect();
    let listings: Vec<(&str, &str)> = symbols
        .iter()
        .flat_map(|(small, deep, shard)| {
            [
                (small.as_str(), shard.as_str()),
                (deep.as_str(), shard.as_str()),
            ]
        })
        .collect();
    let small: Vec<&str> = symbols.iter().map(|(small, _, _)| small.as_str()).collect();
    let mut adapter = FakeAdapter::on_shards(&listings)
        .with_orders(&orders)
        .with_one_order_for(&small);
    assert!(h.publisher.poll_listings(&mut adapter));
    let ports: Vec<Recorder> = (0..shards)
        .map(|shard| {
            h.shards[shard]
                .mbo
                .as_ref()
                .and_then(|feed| feed.snapshot.clone())
                .expect("an order feed with a snapshot port")
        })
        .collect();

    // A small group is one datagram and leaves in the tick that captured
    // it, so a tick can see every channel send. What the commitment bounds
    // is the bytes, so only the window is checked.
    let (worst, _) = window_over_bound(&mut h, &adapter, &ports, 400);
    assert!(worst <= 0, "a window sent {worst} bytes over the bound");
    let sent: Vec<usize> = ports.iter().map(Recorder::len).collect();
    let (fewest, most) = (sent.iter().min(), sent.iter().max());
    assert!(
        fewest
            .zip(most)
            .is_some_and(|(fewest, most)| fewest * 10 >= most * 9),
        "every channel was served about equally: {sent:?}"
    );
}

/// Run `ticks` of the tick body's two snapshot steps, as [`run`] does, on
/// shards of any depth feed, recording nothing.
fn step(h: &mut Harness, adapter: &FakeAdapter, ticks: usize) {
    for _ in 0..ticks {
        h.clock.advance(TICK);
        let refused = h.publisher.periodic_snapshots(adapter);
        assert!(refused.is_empty(), "{refused:?}");
        let refused = h.publisher.pace_snapshots();
        assert!(refused.is_empty(), "{refused:?}");
    }
}

/// `count` market-by-order shards, each its own `Channel ID` and ports,
/// after `first` shards of other feeds, on `cycle` at the default
/// `[[feed]] snapshot_rate`.
fn order_shards(first: usize, count: usize, cycle: Duration) -> Vec<Feed> {
    (first..first + count)
        .map(|index| {
            let offset = u16::try_from(index).expect("few") * 10;
            Feed {
                spec: FeedSpec::MarketByOrder,
                shard: ShardName::new(&shard_name(index)).expect("a lowercase name"),
                channel_id: 10 + u8::try_from(index).expect("few"),
                mktdata_port: 40_000 + offset,
                refdata_port: 40_001 + offset,
                snapshot_port: Some(40_002 + offset),
                snapshot_cycle: Some(cycle),
                ..depth_feed()
            }
        })
        .collect()
}

/// `per_shard[i]` instruments on shard `i`, each with `orders` resting
/// orders on an order shard or one level on a level shard.
fn mixed_adapter(per_shard: &[usize], orders: u64) -> FakeAdapter {
    let symbols: Vec<(String, String)> = per_shard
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
    let resting: Vec<(u64, Side, &str, &str)> = (1..=orders)
        .map(|id| (id, Side::Bid, "100.25", "2.500"))
        .collect();
    FakeAdapter::on_shards(&listings)
        .with_book(&[(Side::Bid, "100.00", "5.000")])
        .with_orders(&resting)
}

/// The largest measured channel, 15,800 small books on 10 s at the
/// documented 1,600, beside three order channels at the default 800 whose
/// deep books stay in flight for about 460 ms each. Their rates and the
/// small channel's come to about 4.9 MB a second, over the default budget,
/// but the small books are one datagram each and never stay in flight, so
/// they commit nothing beside the deep groups. The small channel laps in its
/// cycle, and neither shortfall is counted.
///
/// **The revert:** commit the small channel's full rate on every capture.
/// It waits on every deep group and laps in about 18 s, with held and late
/// laps that tell the operator to raise a rate that is not short.
#[test]
fn a_channel_of_small_books_is_not_held_back_by_deep_groups_in_flight() {
    let mut feeds = depth_shards(&[15_800], Duration::from_secs(10), Some(1_600));
    feeds.extend(order_shards(1, 3, Duration::from_secs(1)));
    let per_shard = [15_800, 1, 1, 1];
    let mut h = harness_publishing(&feeds, per_shard.iter().sum());
    let mut adapter = mixed_adapter(&per_shard, 10_000);
    assert!(h.publisher.poll_listings(&mut adapter));

    // The first lap commits the small channel's rate for each book, which
    // no group has yet shown to be small, so it waits on the deep groups
    // and takes about 18 s. That hold is not counted. Every lap after it
    // takes the cycle.
    step(&mut h, &adapter, 4_100);
    let pass = gauge(
        &h,
        "dz_publisher_snapshot_pass_seconds",
        &[("channel_id", "10")],
    );
    assert!((pass - 10.0).abs() <= 0.011, "a pass of {pass} s");
    assert_eq!(h.publisher.snapshot_schedule_overruns(), 0);
    assert_eq!(h.publisher.snapshot_laps_held(), 0);
    assert_eq!(h.publisher.snapshot_laps_late(), 0);
}

/// [`step`], letting through the refusals of books the adapter says are
/// not ready, and nothing else.
fn step_tolerating_not_ready(h: &mut Harness, adapter: &FakeAdapter, ticks: usize) {
    for _ in 0..ticks {
        h.clock.advance(TICK);
        let refused = h.publisher.periodic_snapshots(adapter);
        assert!(
            refused.iter().all(|error| matches!(
                error,
                SnapshotError::Adapter(dz_adapter_core::AdapterError::NotReady { .. })
            )),
            "{refused:?}"
        );
        let refused = h.publisher.pace_snapshots();
        assert!(refused.is_empty(), "{refused:?}");
    }
}

/// 2,000 small books on 10 s, 50 of which the adapter never has ready,
/// beside three order channels at the default 800 whose deep books stay in
/// flight for about 460 ms each. A refused capture leaves nothing in
/// flight, so a dormant book answers as one whose group did not stay, and
/// after the first lap the small channel laps in its cycle.
///
/// **The revert:** record the answer only for a capture that succeeded. A
/// dormant book stays unknown, commits its channel's rate on every lap and
/// waits on the deep groups, so the pass is about 12.3 s, with no overrun,
/// held lap or late lap counted to say why.
#[test]
fn a_book_that_is_never_ready_does_not_hold_its_channel_every_lap() {
    let mut feeds = depth_shards(&[2_000], Duration::from_secs(10), Some(1_600));
    feeds.extend(order_shards(1, 3, Duration::from_secs(1)));
    let per_shard = [2_000, 1, 1, 1];
    let mut h = harness_publishing(&feeds, per_shard.iter().sum());
    let dormant: Vec<String> = (0..50).map(|n| format!("I0-{}", n * 40)).collect();
    let dormant: Vec<&str> = dormant.iter().map(String::as_str).collect();
    let mut adapter = mixed_adapter(&per_shard, 10_000).with_never_ready(&dormant);
    assert!(h.publisher.poll_listings(&mut adapter));

    step_tolerating_not_ready(&mut h, &adapter, 4_100);
    let pass = gauge(
        &h,
        "dz_publisher_snapshot_pass_seconds",
        &[("channel_id", "10")],
    );
    assert!((pass - 10.0).abs() <= 0.011, "a pass of {pass} s");
    assert_eq!(h.publisher.snapshot_schedule_overruns(), 0);
    assert_eq!(h.publisher.snapshot_laps_held(), 0);
    assert_eq!(h.publisher.snapshot_laps_late(), 0);
}

/// Five order channels at the defaults, twenty books of 1,000 orders each
/// on 10 s cycles: a few percent of the budget. When all five have a group
/// in flight at once, their rates pass the budget, so the fifth waits a
/// few milliseconds for one to end. That hold delays no lap, so it is not
/// a held lap: every channel laps in its cycle and nothing is counted.
///
/// **The revert:** count every tick a hold falls on. Healthy channels count
/// held laps that tell the operator to raise a budget they barely use.
#[test]
fn a_hold_that_delays_no_lap_is_not_an_overrun() {
    let feeds = order_shards(0, 5, Duration::from_secs(10));
    let per_shard = [20; 5];
    let mut h = harness_publishing(&feeds, per_shard.iter().sum());
    let mut adapter = mixed_adapter(&per_shard, 1_000);
    assert!(h.publisher.poll_listings(&mut adapter));

    step(&mut h, &adapter, 2_600);
    assert_eq!(h.publisher.snapshot_schedule_overruns(), 0);
    assert_eq!(h.publisher.snapshot_laps_held(), 0);
    assert_eq!(h.publisher.snapshot_laps_late(), 0);
    for shard in 0..per_shard.len() {
        let pass = gauge(
            &h,
            "dz_publisher_snapshot_pass_seconds",
            &[("channel_id", &(10 + shard).to_string())],
        );
        assert!((pass - 10.0).abs() <= 0.011, "shard {shard}: {pass}");
    }
}

/// The largest measured channel at the default `[[feed]] snapshot_rate`,
/// half what its cycle asks, on a loop whose every tick is 21 ms: just past
/// the two ticks the pacer credits, so it loses almost nothing on each. Its
/// laps take about 20 s, and they are counted late, as on 20 ms ticks.
///
/// **The revert:** leave out each gap less one tick, not less what the
/// pacer credits. Every 21 ms tick then counts as an 11 ms stall, half of
/// each lap is left out, and no lap is counted late.
#[test]
fn a_short_rate_on_ticks_just_past_the_credit_window_is_still_late() {
    let (mut h, adapter) = composed(&[15_800], Duration::from_secs(10), None);
    let _ = run_stepping(&mut h, &adapter, &vec![Duration::from_millis(21); 2_400]);
    let pass = gauge(
        &h,
        "dz_publisher_snapshot_pass_seconds",
        &[("channel_id", "10")],
    );
    assert!(pass > 19.0, "a pass of {pass} s");
    assert!(
        h.publisher.snapshot_laps_late() > 0,
        "a rate half short of the cycle"
    );
}

/// Three order channels at the default 800, each a deep book on a 500 ms
/// cycle that keeps its group in flight for about 460 ms, under a budget of
/// 2,500,000 bytes a second: two channels' rates fit beside each other, not
/// three. The third waits on the commitment until a group ends, its laps
/// take longer than the cycle and the catch-up, and that is the budget's
/// shortfall, counted as held laps on their own counter, and never as late
/// laps of the channels' own rates.
///
/// **The revert:** never count a hold. The channels lap late with nothing
/// counted against the budget.
#[test]
fn a_hold_that_delays_a_lap_is_a_held_lap() {
    let feeds = order_shards(0, 3, Duration::from_millis(500));
    let per_shard = [1; 3];
    let mut h = harness_publishing(&feeds, per_shard.iter().sum());
    h.publisher
        .set_snapshot_budget(NonZeroU64::new(2_500_000).expect("not zero"));
    let mut adapter = mixed_adapter(&per_shard, 10_000);
    assert!(h.publisher.poll_listings(&mut adapter));

    step(&mut h, &adapter, 1_000);
    let held = h.publisher.snapshot_laps_held();
    assert!(held > 0, "{held} held laps");
    assert_eq!(
        gauge(&h, "dz_publisher_snapshot_laps_held_total", &[]),
        held as f64
    );
    assert_eq!(h.publisher.snapshot_laps_late(), 0);
}

/// A process with empty channels beside a large one, as a catalog whose
/// seasonal channels have nothing listed yet: the sports publisher ran 92,000
/// instruments on 31 channels, three of them empty, and spent a whole core.
///
/// Every call for the next periodic snapshot used to peek at what each idle
/// shard's rotation would take next, due or not, and for an empty channel
/// that walks every slot in the process and finds nothing. At the large
/// channel's rate that is tens of calls a tick, each walking the whole
/// table once per empty channel.
///
/// A second of ticks, the large channel lapping at its cycle, has to take
/// well under that second of wall time; the walk made it take several.
///
/// **The revert:** peek at a rotation that is not due, and this run takes
/// seconds rather than milliseconds.
#[test]
fn empty_channels_beside_a_large_one_cost_the_snapshot_step_nothing() {
    let sizes = [60_000, 0, 0, 0];
    let (mut h, adapter) = composed(&sizes, Duration::from_secs(15), Some(20_000));
    run(&mut h, &adapter, 20);
    let began = std::time::Instant::now();
    let held = run(&mut h, &adapter, 100);
    let spent = began.elapsed();
    let taken: usize = held.last().expect("ticks ran")[0];
    assert!(taken >= 300, "the large channel lapped: {taken} snapshots");
    assert!(
        spent < Duration::from_secs(5),
        "a second of ticks took {spent:?}"
    );
}
