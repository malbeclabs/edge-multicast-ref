//! A snapshot is captured once and sent over ticks at its channel's rate.
//!
//! An order snapshot of 10,000 orders is 371 datagrams. Sent in the tick that
//! captured it, it is a line-rate burst from one sender, which a buffer on the
//! path drops part of. So a capture is held in its channel's slot and each
//! tick sends what `[[feed]] snapshot_rate` allows: at the default 800 a
//! second, 8 datagrams per 10 ms tick. A recovery is sent whole, because its
//! instrument is held until its end leaves (design, Part 3, Decision 12). A
//! paced snapshot that has to end now, as on a reset, is sent whole and
//! charged to the pacer as a debt the next ticks repay, and the rotation
//! captures nothing on that channel until it is repaid.

mod harness;

use std::cell::RefCell;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dz_adapter_core::{Adapter, Desync, EventSink, Side};
use dz_edge_mbo::{SnapshotBegin, SnapshotEnd, SnapshotOrder};
use dz_publisher_runtime::run::{Listings, Snapshots, Tick, Ticker, TICK};
use harness::{
    depth_feed, harness, order_add, order_feed, order_feed_with_rotation, Arrive as _, FakeAdapter,
    Recorder,
};

const TYPE_SNAPSHOT_BEGIN: u8 = 0x20;
const TYPE_SNAPSHOT_ORDER: u8 = 0x21;
const TYPE_SNAPSHOT_END: u8 = 0x22;
const TYPE_SNAPSHOT_LEVEL: u8 = 0x42;

/// Orders in a deep book, and the datagrams its snapshot takes: 26 beside the
/// begin, 369 datagrams of 27, then 11 and the end (design, Part 3, 3.3).
const DEEP: u64 = 10_000;
const DEEP_DATAGRAMS: usize = 371;

/// One tick's worth at the default rate: 800 a second over 10 ms.
const PER_TICK: usize = 8;

/// An adapter offering `symbols`, each resting `orders` orders with IDs from 1.
fn book_of(symbols: &[&str], orders: u64) -> FakeAdapter {
    let rows: Vec<(u64, Side, String, String)> = (1..=orders)
        .map(|id| (id, Side::Bid, "100.25".to_owned(), "2.500".to_owned()))
        .collect();
    let rows: Vec<(u64, Side, &str, &str)> = rows
        .iter()
        .map(|(id, side, px, qty)| (*id, *side, px.as_str(), qty.as_str()))
        .collect();
    FakeAdapter::new(symbols).with_orders(&rows)
}

/// Every snapshot message's `Type ID`, grouped by datagram.
fn groups(recorder: &Recorder) -> Vec<Vec<u8>> {
    recorder.datagram_type_ids()
}

/// What one datagram of a deep order snapshot holds: the begin and 26
/// orders, 27 orders, or the last 11 and the end.
fn deep_layout() -> Vec<Vec<u8>> {
    let mut layout = Vec::with_capacity(DEEP_DATAGRAMS);
    let mut first = vec![TYPE_SNAPSHOT_BEGIN];
    first.extend([TYPE_SNAPSHOT_ORDER; 26]);
    layout.push(first);
    for _ in 0..369 {
        layout.push(vec![TYPE_SNAPSHOT_ORDER; 27]);
    }
    let mut last = vec![TYPE_SNAPSHOT_ORDER; 11];
    last.push(TYPE_SNAPSHOT_END);
    layout.push(last);
    layout
}

/// The value of one counter series, summed over the lines that carry every
/// stated label.
fn counter(metrics: &dz_publisher_metrics::PublisherMetrics, name: &str, labels: &[&str]) -> u64 {
    metrics
        .render()
        .lines()
        .filter(|line| line.starts_with(name) && labels.iter().all(|l| line.contains(l)))
        .filter_map(|line| line.rsplit(' ').next())
        .filter_map(|value| value.parse::<u64>().ok())
        .sum()
}

/// A deep book's snapshot, captured by the rotation in the real tick body,
/// leaves over 47 ticks, at most 8 per tick, in order, as one group, and the
/// egress series count every datagram and order of it.
///
/// **The revert:** send the whole slot in the capture tick. All 371 leave in
/// one tick.
#[test]
fn a_deep_order_snapshot_leaves_at_or_under_the_stated_rate() {
    let h = harness(order_feed_with_rotation(Duration::from_secs(1)));
    let clock = h.clock.clone();
    let snapshot = h.snapshot().clone();
    let metrics = Arc::clone(&h.metrics);
    let publisher = RefCell::new(h.publisher);
    let adapter: Arc<Mutex<Box<dyn Adapter>>> =
        Arc::new(Mutex::new(Box::new(book_of(&["A-B"], DEEP))));
    let mut ticker = Ticker::new();

    // One instrument on a one-second cycle: the first tick schedules it a
    // second on, and the next capture is a second after that, well after
    // this one's end.
    let mut per_tick = Vec::new();
    for _ in 0..(1_600 / TICK.as_millis()) {
        clock.advance(TICK);
        let before = snapshot.len();
        let tick = Tick {
            now_ns: Some(publisher.borrow().unix_ns()),
            late: Duration::ZERO,
            listings: Listings::Gate,
            snapshots: Snapshots::Clock,
        };
        assert!(ticker.tick(&publisher, &adapter, tick).is_none());
        per_tick.push(snapshot.len() - before);
    }

    let first = per_tick.iter().position(|n| *n > 0).expect("a capture");
    let sending: Vec<usize> = per_tick[first..]
        .iter()
        .copied()
        .take_while(|n| *n > 0)
        .collect();
    assert_eq!(sending.len(), 47, "{sending:?}");
    assert!(sending.iter().all(|n| *n <= PER_TICK), "{sending:?}");
    assert_eq!(sending[..46], [PER_TICK; 46]);
    assert_eq!(sending[46], 3);
    assert!(
        per_tick[first + 47..].iter().all(|n| *n == 0),
        "a second capture came before the next lap"
    );

    // In order, one group, every datagram but the last full, numbered
    // densely on the snapshot series.
    assert_eq!(groups(&snapshot), deep_layout());
    let sequences: Vec<u64> = snapshot.headers().iter().map(|(seq, _)| *seq).collect();
    assert_eq!(sequences, (0..DEEP_DATAGRAMS as u64).collect::<Vec<_>>());
    let ids: Vec<u64> = snapshot
        .messages()
        .into_iter()
        .filter(|(type_id, _)| *type_id == TYPE_SNAPSHOT_ORDER)
        .map(|(_, bytes)| SnapshotOrder::decode(&bytes).expect("composed").order_id)
        .collect();
    assert_eq!(ids, (1..=DEEP).collect::<Vec<_>>());

    // The series for the snapshot port read what left.
    assert_eq!(
        counter(
            &metrics,
            "dz_publisher_egress_datagrams_total",
            &["port_role=\"snapshot\""]
        ),
        DEEP_DATAGRAMS as u64
    );
    assert_eq!(
        counter(
            &metrics,
            "dz_publisher_egress_messages_total",
            &["port_role=\"snapshot\"", "message_type=\"snapshot_order\""]
        ),
        DEEP
    );
}

/// A book whose capture takes `cost` of the publisher's clock, as walking a
/// deep book takes wall time live.
struct SlowCapture {
    book: FakeAdapter,
    clock: dz_publisher_runtime::ManualClock,
    cost: Duration,
}

impl Adapter for SlowCapture {
    fn message_types(&self) -> &[&'static str] {
        self.book.message_types()
    }

    fn poll_listings(&mut self, out: &mut dyn dz_adapter_core::ListingSink) {
        self.book.poll_listings(out);
    }

    fn on_payload(
        &mut self,
        payload: &dz_adapter_core::Payload<'_>,
        out: &mut dyn EventSink,
    ) -> Result<(), dz_adapter_core::ParseError> {
        self.book.on_payload(payload, out)
    }

    fn snapshot_orders(
        &self,
        instrument: dz_adapter_core::InstrumentRef,
        out: &mut dyn dz_adapter_core::OrderSnapshotSink,
    ) -> Result<(), dz_adapter_core::AdapterError> {
        self.clock.advance(self.cost);
        self.book.snapshot_orders(instrument, out)
    }
}

/// A capture that takes 100 ms of the clock still sends at most two ticks'
/// worth in its tick, the most a pacer holds after a stall: the pacer is
/// read after the capture, so the tick's paced send finds it spent at the
/// same reading. The ticks after it send one tick's worth each.
///
/// **The revert:** read the clock before the capture. The capture sends 16
/// at the old reading, the pacer having idled, the tick's paced send finds
/// 100 ms credited and sends 16 more, and the tick sends 32.
#[test]
fn a_slow_capture_sends_no_more_than_two_ticks_worth_in_its_tick() {
    let h = harness(order_feed_with_rotation(Duration::from_secs(1)));
    let clock = h.clock.clone();
    let snapshot = h.snapshot().clone();
    let publisher = RefCell::new(h.publisher);
    let adapter: Arc<Mutex<Box<dyn Adapter>>> = Arc::new(Mutex::new(Box::new(SlowCapture {
        book: book_of(&["A-B"], DEEP),
        clock: clock.clone(),
        cost: Duration::from_millis(100),
    })));
    let mut ticker = Ticker::new();

    let mut per_tick = Vec::new();
    for _ in 0..(1_600 / TICK.as_millis()) {
        clock.advance(TICK);
        let before = snapshot.len();
        let tick = Tick {
            now_ns: Some(publisher.borrow().unix_ns()),
            late: Duration::ZERO,
            listings: Listings::Gate,
            snapshots: Snapshots::Clock,
        };
        assert!(ticker.tick(&publisher, &adapter, tick).is_none());
        per_tick.push(snapshot.len() - before);
    }

    assert!(per_tick.iter().any(|n| *n > 0), "no capture");
    let most = per_tick.iter().copied().max().unwrap_or(0);
    assert!(most <= 2 * PER_TICK, "a tick sent {most}: {per_tick:?}");
    let after: Vec<usize> = per_tick
        .iter()
        .copied()
        .skip_while(|n| *n == 0)
        .skip(1)
        .collect();
    assert!(
        after.iter().all(|n| *n <= PER_TICK),
        "a later tick sent more than one tick's worth: {per_tick:?}"
    );
}

/// A level snapshot of three datagrams is under one tick's worth, so it
/// leaves whole in the call that captured it, as every snapshot did before
/// pacing.
///
/// **The revert:** an allowance of 1 per tick. One datagram leaves in the
/// capture and the group is open.
#[test]
fn a_small_level_snapshot_leaves_in_its_capture_tick() {
    let mut h = harness(depth_feed());
    // 100 levels: 36 beside the 40-byte begin, then 37, then 27 and the end.
    let prices: Vec<String> = (0..100)
        .map(|i| format!("{}.{:02}", 90 + i / 100, i % 100))
        .collect();
    let levels: Vec<(Side, &str, &str)> = prices
        .iter()
        .map(|px| (Side::Bid, px.as_str(), "2.500"))
        .collect();
    let mut adapter = FakeAdapter::new(&["A-B"]).with_book(&levels);
    h.publisher.poll_listings(&mut adapter);
    let instrument = adapter.handles()[0];

    let captured = h
        .publisher
        .snapshot(&adapter, instrument)
        .expect("the adapter holds a book");
    assert_eq!(captured.count, 100);
    let datagrams = groups(h.snapshot());
    assert_eq!(datagrams.len(), 3, "{datagrams:?}");
    assert_eq!(datagrams[0][0], TYPE_SNAPSHOT_BEGIN);
    assert_eq!(datagrams[0].len(), 37);
    assert_eq!(datagrams[1], vec![TYPE_SNAPSHOT_LEVEL; 37]);
    assert_eq!(datagrams[2].len(), 28);
    assert_eq!(datagrams[2].last(), Some(&TYPE_SNAPSHOT_END));

    // Nothing is left in flight: a tick sends nothing more.
    h.clock.advance(TICK);
    assert!(h.publisher.pace_snapshots().is_empty());
    assert_eq!(h.snapshot().len(), 3);
}

/// A recovery of a deep book is sent whole in the call that captured it,
/// drawing nothing from the pacer, and the held instrument's next delta
/// leaves after the recovery's end.
///
/// **The revert:** route recoveries through the paced send. Eight datagrams
/// leave, the hold is released, and the next delta goes out while the
/// recovery is still in flight.
#[test]
fn a_recovery_is_sent_whole_even_when_deep() {
    let mut h = harness(order_feed());
    let mut adapter = book_of(&["A-B"], DEEP);
    h.publisher.poll_listings(&mut adapter);
    let instrument = adapter.handles()[0];
    h.publisher.arrive(order_add(instrument, 1, 1));
    h.publisher.desynchronised(instrument, Desync::UpstreamGap);

    assert!(h.publisher.recover_owed(&adapter).is_empty());
    assert_eq!(
        h.snapshot().len(),
        DEEP_DATAGRAMS,
        "the recovery left whole, in one call"
    );
    assert_eq!(groups(h.snapshot()), deep_layout());
    assert!(!h.publisher.is_held(instrument));

    h.publisher.arrive(order_add(instrument, DEEP + 1, 2));
    assert_eq!(
        h.snapshot().len(),
        DEEP_DATAGRAMS,
        "the recovery's end left before the next delta"
    );
    assert_eq!(h.mktdata().type_ids().last(), Some(&0x10));
}

/// A recovery retried while another instrument's snapshot is in flight on
/// its channel waits: its instrument stays held, nothing more is refused,
/// and it goes out after the other group's end, at its reset's anchor.
///
/// The retry is how the slot comes to be busy. A reset itself ends the
/// snapshot in flight before it is sent, so a recovery's first attempt finds
/// the slot free; one the adapter refused is retried on a later tick, after
/// that tick's periodic capture may have filled the slot.
///
/// **The revert:** capture the recovery while the slot is busy. The deep
/// snapshot is finished in one burst and the recovery follows it at once.
#[test]
fn a_recovery_waits_for_another_instruments_snapshot_in_flight() {
    let mut h = harness(order_feed());
    let mut deep = book_of(&["A-B", "C-D"], DEEP);
    h.publisher.poll_listings(&mut deep);
    let (a, b) = (deep.handles()[0], deep.handles()[1]);
    let small = FakeAdapter::new(&["A-B", "C-D"]).with_orders(&[(7, Side::Ask, "100.75", "1.250")]);

    h.publisher.arrive(order_add(b, 1, 1));
    h.publisher.desynchronised(b, Desync::UpstreamGap);
    let reset_anchor = h.mktdata().headers().last().expect("the reset").0;
    // The adapter's book has not bootstrapped: refused, still owed.
    let not_ready = FakeAdapter::new(&["A-B", "C-D"]);
    assert_eq!(h.publisher.recover_owed(&not_ready).len(), 1);
    assert!(h.publisher.is_held(b));
    h.publisher
        .snapshot(&deep, a)
        .expect("the adapter holds a book");
    assert_eq!(h.snapshot().len(), PER_TICK);

    assert!(h.publisher.recover_owed(&small).is_empty());
    assert!(h.publisher.is_held(b), "the recovery did not wait");
    assert_eq!(h.snapshot().len(), PER_TICK);

    // The tick body's order: the recoveries, then the paced sends.
    let mut ticks = 0;
    while h.publisher.is_held(b) {
        ticks += 1;
        assert!(ticks < 100, "the recovery never went out");
        h.clock.advance(TICK);
        assert!(h.publisher.recover_owed(&small).is_empty());
        assert!(h.publisher.pace_snapshots().is_empty());
    }
    assert_eq!(
        h.publisher.snapshot_refusals().total(),
        1,
        "only the first attempt, which the adapter refused"
    );

    let messages = h.snapshot().messages();
    let begins: Vec<SnapshotBegin> = messages
        .iter()
        .filter(|(type_id, _)| *type_id == TYPE_SNAPSHOT_BEGIN)
        .map(|(_, bytes)| SnapshotBegin::decode(bytes).expect("composed"))
        .collect();
    assert_eq!(begins.len(), 2);
    assert_eq!(begins[1].anchor_seq, reset_anchor);
    // Two groups, the second wholly after the first's end.
    let type_ids: Vec<u8> = messages.iter().map(|(type_id, _)| *type_id).collect();
    let first_end = type_ids
        .iter()
        .position(|t| *t == TYPE_SNAPSHOT_END)
        .expect("the deep snapshot's end");
    assert_eq!(first_end, DEEP as usize + 1);
    assert_eq!(
        type_ids[first_end + 1..],
        [TYPE_SNAPSHOT_BEGIN, TYPE_SNAPSHOT_ORDER, TYPE_SNAPSHOT_END]
    );
    let end =
        SnapshotEnd::decode(&messages.last().expect("the recovery's end").1).expect("composed");
    assert_eq!(end.anchor_seq, reset_anchor);
}

/// A snapshot still in flight when the process ends is sent to its end
/// before `EndOfSession`: its group has begun, and a group with no end is
/// one the checker grades a violation.
///
/// **The revert:** leave the slot alone in the teardown. The group stops at
/// the eight datagrams the capture sent.
#[test]
fn a_teardown_ends_a_snapshot_in_flight() {
    let mut h = harness(order_feed());
    let mut adapter = book_of(&["A-B"], DEEP);
    h.publisher.poll_listings(&mut adapter);
    let instrument = adapter.handles()[0];
    h.publisher
        .snapshot(&adapter, instrument)
        .expect("the adapter holds a book");
    assert_eq!(h.snapshot().len(), PER_TICK);

    h.publisher.shut_down(dz_publisher_runtime::Exit::Signal);
    assert_eq!(groups(h.snapshot()), deep_layout());
}

/// A capture called directly while its channel's slot is busy sends the
/// snapshot in flight to its end first, so the two groups never interleave
/// and the order capture does not clear the buffer the first is sent from.
/// The tick body never does this: its rotation waits for the slot.
///
/// The finish is charged to the pacer: 363 datagrams past the 8 the first
/// capture spent. At 8 a tick the second group's first datagrams leave on
/// the 46th tick, 5 of them, the first allowance above the debt.
///
/// **The revert:** capture without freeing the slot. The first group never
/// ends.
#[test]
fn a_capture_on_a_busy_channel_ends_the_snapshot_in_flight_first() {
    let mut h = harness(order_feed());
    let mut adapter = book_of(&["A-B", "C-D"], DEEP);
    h.publisher.poll_listings(&mut adapter);
    let (a, b) = (adapter.handles()[0], adapter.handles()[1]);
    h.publisher.snapshot(&adapter, a).expect("a book");
    h.publisher.snapshot(&adapter, b).expect("a book");

    // The first group whole; the second waits for the debt.
    assert_eq!(groups(h.snapshot()), deep_layout());
    for _ in 0..45 {
        h.clock.advance(TICK);
        assert!(h.publisher.pace_snapshots().is_empty());
    }
    assert_eq!(h.snapshot().len(), DEEP_DATAGRAMS, "the debt is not repaid");
    h.clock.advance(TICK);
    assert!(h.publisher.pace_snapshots().is_empty());
    let datagrams = groups(h.snapshot());
    assert_eq!(datagrams.len(), DEEP_DATAGRAMS + 5);
    assert_eq!(datagrams[DEEP_DATAGRAMS][0], TYPE_SNAPSHOT_BEGIN);
}

/// What [`reset_mid_snapshot`] saw: snapshot datagrams per reading from the
/// first capture on, the recovery's left out, and what the second capture
/// sent in its own call.
struct AfterReset {
    /// Reading `i` is `i` ticks after the first capture.
    per_tick: Vec<usize>,
    /// The tick of the reset, the recovery and the second capture.
    reset_tick: usize,
    /// What the second capture sent in its call.
    capture_sent: usize,
}

/// The tick body's order around a reset: a deep snapshot of one instrument
/// is captured and paced for four ticks. On the fifth, before that tick's
/// paced send, a reset for the other instrument finishes it whole, the
/// recovery goes out, and the first instrument is captured again, as the
/// rotation would on a cycle that comes round soon. Then ticks run until the
/// second group ends.
fn reset_mid_snapshot() -> AfterReset {
    let mut h = harness(order_feed());
    let mut deep = book_of(&["A-B", "C-D"], DEEP);
    h.publisher.poll_listings(&mut deep);
    let (a, b) = (deep.handles()[0], deep.handles()[1]);
    let small = FakeAdapter::new(&["A-B", "C-D"]).with_orders(&[(7, Side::Ask, "100.75", "1.250")]);
    h.publisher.arrive(order_add(b, 1, 1));

    let mut per_tick = Vec::new();
    h.publisher.snapshot(&deep, a).expect("a book");
    per_tick.push(h.snapshot().len());
    for _ in 0..4 {
        let before = h.snapshot().len();
        h.clock.advance(TICK);
        assert!(h.publisher.pace_snapshots().is_empty());
        per_tick.push(h.snapshot().len() - before);
    }

    h.clock.advance(TICK);
    let reset_tick = per_tick.len();
    let before = h.snapshot().len();
    h.publisher.desynchronised(b, Desync::UpstreamGap);
    let finished = h.snapshot().len() - before;
    assert!(h.publisher.recover_owed(&small).is_empty());
    assert_eq!(
        h.snapshot().len() - before - finished,
        1,
        "the recovery of one order"
    );
    let before_capture = h.snapshot().len();
    h.publisher.snapshot(&deep, a).expect("a book");
    let capture_sent = h.snapshot().len() - before_capture;
    assert!(h.publisher.pace_snapshots().is_empty());
    per_tick.push(finished + h.snapshot().len() - before_capture);

    // Three ends: the first group's, the recovery's and the second's.
    let ends = |h: &harness::Harness| {
        h.snapshot()
            .messages()
            .iter()
            .filter(|(t, _)| *t == TYPE_SNAPSHOT_END)
            .count()
    };
    while ends(&h) < 3 {
        assert!(per_tick.len() < 1_000, "the second capture never ended");
        let before = h.snapshot().len();
        h.clock.advance(TICK);
        assert!(h.publisher.pace_snapshots().is_empty());
        per_tick.push(h.snapshot().len() - before);
    }
    assert_eq!(
        per_tick.iter().sum::<usize>(),
        2 * DEEP_DATAGRAMS,
        "two deep groups, the recovery left out"
    );
    AfterReset {
        per_tick,
        reset_tick,
        capture_sent,
    }
}

/// A reset finishes a deep snapshot whole: 331 datagrams in one tick, the
/// bound's exemption. The capture that follows sends nothing in its call,
/// and from the first capture to the second's end the channel sends at most
/// `8 + 8 x ticks`, the burst included: the next capture paid for it.
///
/// **The revert:** let the finish charge nothing. The second capture sends
/// 8 at once, both groups are out 46 ticks after the reset, and 742
/// datagrams in 51 ticks pass the 416 the bound allows.
#[test]
fn a_capture_after_a_reset_s_burst_stays_within_the_bound() {
    let run = reset_mid_snapshot();
    assert_eq!(run.capture_sent, 0, "the capture did not wait for the debt");
    assert_eq!(run.per_tick[run.reset_tick], 331, "the finish's burst");
    let ticks = run.per_tick.len() - 1;
    let sent: usize = run.per_tick.iter().sum();
    assert!(
        sent <= PER_TICK + PER_TICK * ticks,
        "{sent} snapshot datagrams over {ticks} ticks"
    );
    assert!(
        run.per_tick[run.reset_tick + 1..]
            .iter()
            .all(|n| *n <= PER_TICK),
        "{:?}",
        run.per_tick
    );
}

/// The 331 a reset finished whole are repaid at 8 a tick, from where the
/// pacer stood. The tick of the reset credits 8, leaving 323 owed, so the
/// second group sends nothing for 40 more ticks, 5 on the 41st, then 8 a
/// tick to its end on the 87th.
///
/// **The revert:** forgive the debt when the next snapshot is held in the
/// slot. The second group sends 8 in its capture tick. Repaying at twice the
/// rate starts it on the 21st tick instead.
#[test]
fn a_reset_s_debt_is_repaid_at_the_rate_not_forgiven_at_the_next_capture() {
    let run = reset_mid_snapshot();
    let after = &run.per_tick[run.reset_tick + 1..];
    assert_eq!(run.per_tick[run.reset_tick], 331);
    assert_eq!(after[..40], [0; 40], "{after:?}");
    assert_eq!(after[40], 5);
    assert_eq!(after[41..86], [PER_TICK; 45]);
    assert_eq!(after[86..], [6]);
}

/// A reset with no snapshot in flight finishes nothing and charges nothing.
/// Its recovery of a deep book goes out whole, exempt as every recovery is,
/// and charges nothing either. So a capture right after still sends a full
/// tick's worth in its call.
///
/// **The revert:** send the recovery through the finish, which charges. The
/// capture sends nothing, waiting on a debt of 371.
#[test]
fn a_reset_with_no_snapshot_in_flight_charges_nothing() {
    let mut h = harness(order_feed());
    let mut deep = book_of(&["A-B", "C-D"], DEEP);
    h.publisher.poll_listings(&mut deep);
    let (a, b) = (deep.handles()[0], deep.handles()[1]);
    h.publisher.arrive(order_add(b, 1, 1));

    h.publisher.desynchronised(b, Desync::UpstreamGap);
    assert_eq!(h.snapshot().len(), 0, "nothing was in flight to finish");
    assert!(h.publisher.recover_owed(&deep).is_empty());
    assert_eq!(h.snapshot().len(), DEEP_DATAGRAMS, "the recovery, whole");

    h.publisher.snapshot(&deep, a).expect("a book");
    assert_eq!(h.snapshot().len() - DEEP_DATAGRAMS, PER_TICK);
    h.clock.advance(TICK);
    assert!(h.publisher.pace_snapshots().is_empty());
    assert_eq!(h.snapshot().len() - DEEP_DATAGRAMS, 2 * PER_TICK);
}

/// A deep book for the first instrument listed, and one order for every
/// other: a snapshot of the first is 371 datagrams, and any snapshot of
/// another, periodic or recovery, is one.
struct OneDeepBook {
    deep: FakeAdapter,
    shallow: FakeAdapter,
}

impl Adapter for OneDeepBook {
    fn message_types(&self) -> &[&'static str] {
        self.deep.message_types()
    }

    fn poll_listings(&mut self, out: &mut dyn dz_adapter_core::ListingSink) {
        self.deep.poll_listings(out);
    }

    fn on_payload(
        &mut self,
        payload: &dz_adapter_core::Payload<'_>,
        out: &mut dyn EventSink,
    ) -> Result<(), dz_adapter_core::ParseError> {
        self.deep.on_payload(payload, out)
    }

    fn snapshot_orders(
        &self,
        instrument: dz_adapter_core::InstrumentRef,
        out: &mut dyn dz_adapter_core::OrderSnapshotSink,
    ) -> Result<(), dz_adapter_core::AdapterError> {
        if self.deep.handles().first() == Some(&instrument) {
            self.deep.snapshot_orders(instrument, out)
        } else {
            self.shallow.snapshot_orders(instrument, out)
        }
    }
}

/// The real tick body on a rotation over two instruments on one channel,
/// the first with a deep book. The second is the one reset, so each of its
/// recoveries is one datagram.
struct DeepRotation {
    clock: dz_publisher_runtime::ManualClock,
    snapshot: Recorder,
    publisher: RefCell<
        dz_publisher_runtime::Publisher<
            dz_publisher_refdata::MemoryStore,
            dz_publisher_runtime::ManualClock,
        >,
    >,
    adapter: Arc<Mutex<Box<dyn Adapter>>>,
    shallow_book: FakeAdapter,
    ticker: Ticker,
    shallow: dz_adapter_core::InstrumentRef,
}

impl DeepRotation {
    fn new(cycle: Duration) -> Self {
        let mut h = harness(order_feed_with_rotation(cycle));
        let one_order =
            || FakeAdapter::new(&["A-B", "C-D"]).with_orders(&[(7, Side::Ask, "100.75", "1.250")]);
        let mut book = OneDeepBook {
            deep: book_of(&["A-B", "C-D"], DEEP),
            shallow: one_order(),
        };
        h.publisher.poll_listings(&mut book);
        let shallow = book.deep.handles()[1];
        h.publisher.arrive(order_add(shallow, 1, 1));
        Self {
            clock: h.clock.clone(),
            snapshot: h.snapshot().clone(),
            publisher: RefCell::new(h.publisher),
            adapter: Arc::new(Mutex::new(Box::new(book))),
            shallow_book: one_order(),
            ticker: Ticker::new(),
            shallow,
        }
    }

    /// One tick of the real body. Returns the snapshot datagrams it sent.
    fn tick(&mut self) -> usize {
        self.clock.advance(TICK);
        let before = self.snapshot.len();
        let tick = Tick {
            now_ns: Some(self.publisher.borrow().unix_ns()),
            late: Duration::ZERO,
            listings: Listings::Gate,
            snapshots: Snapshots::Clock,
        };
        assert!(self
            .ticker
            .tick(&self.publisher, &self.adapter, tick)
            .is_none());
        self.snapshot.len() - before
    }

    fn in_flight(&self) -> bool {
        self.publisher
            .borrow()
            .feeds()
            .depth_on(0)
            .is_some_and(dz_publisher_runtime::DepthPipeline::snapshot_in_flight)
    }

    /// A reset for the shallow instrument and its recovery, between ticks.
    /// Returns what the reset finished whole.
    fn reset_shallow(&mut self) -> usize {
        let before = self.snapshot.len();
        self.publisher
            .borrow_mut()
            .desynchronised(self.shallow, Desync::UpstreamGap);
        let finished = self.snapshot.len() - before;
        assert!(self
            .publisher
            .borrow_mut()
            .recover_owed(&self.shallow_book)
            .is_empty());
        assert_eq!(
            self.snapshot.len() - before - finished,
            1,
            "the recovery of one order"
        );
        finished
    }

    /// Every snapshot begin sent so far, in order.
    fn begins(&self) -> Vec<SnapshotBegin> {
        self.snapshot
            .messages()
            .iter()
            .filter(|(type_id, _)| *type_id == TYPE_SNAPSHOT_BEGIN)
            .map(|(_, bytes)| SnapshotBegin::decode(bytes).expect("composed"))
            .collect()
    }
}

/// Twenty resets 50 ms apart on one channel, while the rotation keeps both
/// instruments overdue on a 100 ms cycle. A reset that finds the deep
/// snapshot in flight finishes it and charges it. The rotation captures
/// nothing while that debt is owed, so the resets in that time find nothing
/// in flight: they neither burst nor charge. Three of the twenty finish a
/// deep snapshot: the rotation, held by each debt, owes what fell due in
/// the meantime up to its catch-up, so it takes the deep instrument again as
/// soon as the debt is repaid rather than a derived tick later, and the next
/// reset finds it in flight. From the first reset to the first periodic
/// datagram after the last, the channel is never silent longer than one deep
/// snapshot's repayment, 47 ticks at 8 a tick. It is silent for 45 at most.
///
/// **The revert:** let the rotation capture while its pacer is in debt. A
/// capture sends nothing while the debt is owed, so the next reset finishes
/// it whole and charges it again. Every reset charges, all 371 of each deep
/// snapshot, and the channel is silent for 464 ticks.
#[test]
fn repeated_resets_owe_at_most_one_snapshot_on_their_channel() {
    let mut run = DeepRotation::new(Duration::from_millis(100));
    let mut ticks = 0;
    while !run.in_flight() {
        ticks += 1;
        assert!(ticks < 100, "the rotation never captured");
        run.tick();
    }

    // Snapshot datagrams per tick, the recoveries left out: each is sent
    // with its reset, between ticks.
    let mut per_tick = Vec::new();
    let mut finished = Vec::new();
    for _ in 0..20 {
        finished.push(run.reset_shallow());
        for _ in 0..5 {
            per_tick.push(run.tick());
        }
    }
    let storm = per_tick.len();
    while per_tick.len() == storm || per_tick.last() == Some(&0) {
        assert!(per_tick.len() < 5_000, "the channel never sent again");
        per_tick.push(run.tick());
    }

    let silent = per_tick
        .split(|n| *n > 0)
        .map(<[usize]>::len)
        .max()
        .unwrap_or(0);
    assert!(
        silent <= DEEP_DATAGRAMS.div_ceil(PER_TICK),
        "silent for {silent} ticks: {finished:?}"
    );
    let deep: Vec<usize> = finished.iter().copied().filter(|n| *n > 1).collect();
    assert_eq!(deep, [363, 335, 347], "{finished:?}");
}

/// A reset finishes a deep snapshot 4 ticks after its capture, and the
/// shallow instrument falls due 6 ticks later, while the debt is owed. The
/// rotation keeps its place: the next snapshot is the shallow instrument's,
/// and it leaves on the tick the debt is repaid, the 41st after the reset,
/// as the debt test's direct capture does. The lap the debt held back is
/// counted late, as one a snapshot in flight holds back is.
///
/// **The reverts:** read the rotation while the pacer is in debt and drop
/// what it hands back. Every instrument due during the debt is skipped, and
/// the next capture waits for the next one's time, on the 45th tick. Or
/// pass over an indebted channel without telling the rotation: no lap is
/// counted late.
#[test]
fn a_rotation_held_by_a_debt_takes_the_instrument_it_owed_once_repaid() {
    // 100 ms per instrument: the deep one is captured on the 11th tick, the
    // shallow one is due on the 21st.
    let mut run = DeepRotation::new(Duration::from_millis(200));
    let mut ticks = 0;
    while !run.in_flight() {
        ticks += 1;
        assert!(ticks < 100, "the rotation never captured");
        run.tick();
    }
    for _ in 0..4 {
        assert_eq!(run.tick(), PER_TICK);
    }
    run.clock.advance(TICK);
    assert_eq!(run.reset_shallow(), 331, "the deep snapshot's rest");
    let begins = run.begins().len();
    assert_eq!(begins, 2, "the deep snapshot and the recovery");

    let mut after = Vec::new();
    while run.begins().len() == begins {
        assert!(after.len() < 200, "nothing was captured again");
        after.push(run.tick());
    }
    assert_eq!(after.len(), 41, "{after:?}");
    assert_eq!(after[..40], [0; 40]);
    let next = run.begins()[begins];
    assert_eq!(
        next.total_orders, 1,
        "the shallow instrument's snapshot, not the deep one's"
    );
    // The debt held the rotation for 400 ms, so the deep instrument, due
    // 100 ms after the shallow one, is overdue too: the catch-up takes it on
    // the same tick, once the shallow snapshot has left and freed the slot.
    // Its capture begins the next lap and closes this one, which waited on
    // the debt and on nothing else.
    assert_eq!(run.begins().len(), begins + 2, "{after:?}");
    assert_eq!(run.begins()[begins + 1].total_orders, DEEP as u32);
    assert_eq!(run.publisher.borrow().snapshot_laps_late(), 1);
}

/// One datagram's sequence number and its messages, as `(type_id, bytes)`.
type Numbered = (u64, Vec<(u8, Vec<u8>)>);

/// Each mktdata datagram's sequence number and its messages, decoded as a
/// subscriber decodes them.
fn mktdata_datagrams(recorder: &Recorder) -> Vec<Numbered> {
    let magic = <dz_edge_mbo::MarketByOrder as dz_edge_core::Feed>::MAGIC;
    recorder
        .datagrams()
        .iter()
        .map(|bytes| {
            let datagram = dz_edge_core::Datagram::decode(bytes, magic).expect("composed");
            let messages = datagram
                .messages()
                .map(|message| (message.type_id, message.bytes.to_vec()))
                .collect();
            (datagram.header().sequence_number, messages)
        })
        .collect()
}

/// A deep book is captured, and on every tick of its 47 an add and a cancel
/// for the same instrument go out on mktdata. The begin and the end keep the
/// anchor the capture read, the last mktdata datagram before it; every
/// interleaved delta's datagram is above it; and a book built from the
/// snapshot plus the deltas above the anchor is the adapter's book at the
/// end.
///
/// **The revert:** re-read the anchor when the end is sent. The end's anchor
/// moves past the interleaved deltas, and the book rebuilt from it misses
/// them.
#[test]
fn a_paced_snapshot_keeps_its_anchor_while_deltas_interleave() {
    let mut h = harness(order_feed());
    let mut adapter = book_of(&["A-B"], DEEP);
    h.publisher.poll_listings(&mut adapter);
    let instrument = adapter.handles()[0];

    // Two of the book's orders, sent before the capture: below the anchor.
    h.publisher.arrive(order_add(instrument, 1, 1));
    h.publisher.arrive(order_add(instrument, 2, 2));
    let last_before = h.mktdata().headers().last().expect("two adds").0;
    let captured = h
        .publisher
        .snapshot(&adapter, instrument)
        .expect("the adapter holds a book");
    assert_eq!(captured.anchor_seq, last_before);
    assert_eq!(captured.last_instrument_seq, 2);

    // What the venue does while the snapshot is in flight: the adapter's
    // book at the end is the captured one with these applied.
    let mut added = Vec::new();
    let mut cancelled = Vec::new();
    let mut ticks = 1;
    while h.snapshot().messages().last().map(|(t, _)| *t) != Some(TYPE_SNAPSHOT_END) {
        let k = ticks as u64;
        h.publisher
            .arrive(order_add(instrument, 20_000 + k, 10 + k));
        h.publisher
            .arrive(harness::order_cancel(instrument, 100 + k, 10 + k));
        added.push(20_000 + k);
        cancelled.push(100 + k);
        h.clock.advance(TICK);
        assert!(h.publisher.pace_snapshots().is_empty());
        assert!(h.publisher.tick().is_none());
        ticks += 1;
        assert!(ticks < 100, "the snapshot never ended");
    }
    assert_eq!(ticks, 47, "the snapshot left over 47 ticks");

    let messages = h.snapshot().messages();
    let begin = SnapshotBegin::decode(&messages[0].1).expect("composed");
    let end = SnapshotEnd::decode(&messages.last().expect("the end").1).expect("composed");
    assert_eq!(begin.anchor_seq, captured.anchor_seq);
    assert_eq!(end.anchor_seq, begin.anchor_seq, "the anchor moved");

    // A subscriber's recovery: the snapshot, then the deltas in datagrams
    // above its anchor, resuming at `Last Instrument Seq` plus one.
    let mut book: std::collections::BTreeSet<u64> = messages
        .iter()
        .filter(|(type_id, _)| *type_id == TYPE_SNAPSHOT_ORDER)
        .map(|(_, bytes)| SnapshotOrder::decode(bytes).expect("composed").order_id)
        .collect();
    let mut next_seq = begin.last_instrument_seq + 1;
    let datagrams = mktdata_datagrams(h.mktdata());
    let interleaved = &datagrams[2..];
    assert!(!interleaved.is_empty());
    for (sequence, delta) in interleaved {
        assert!(
            *sequence > end.anchor_seq,
            "an interleaved delta's datagram {sequence} is not above the anchor {}",
            end.anchor_seq
        );
        for (type_id, bytes) in delta {
            match *type_id {
                0x10 => {
                    let add = dz_edge_mbo::OrderAdd::decode(bytes).expect("composed");
                    assert_eq!(add.per_instrument_seq, next_seq);
                    book.insert(add.order_id);
                }
                0x11 => {
                    let cancel = dz_edge_mbo::OrderCancel::decode(bytes).expect("composed");
                    assert_eq!(cancel.per_instrument_seq, next_seq);
                    assert!(book.remove(&cancel.order_id), "{}", cancel.order_id);
                }
                other => panic!("an unexpected message {other:#04x} on mktdata"),
            }
            next_seq += 1;
        }
    }
    let mut expected: std::collections::BTreeSet<u64> = (1..=DEEP).collect();
    expected.extend(&added);
    for id in &cancelled {
        expected.remove(id);
    }
    assert_eq!(book, expected);
}

/// Runs the real tick body on a rotation over two deep books for `ticks`
/// ticks, and returns the late laps it counted and the most snapshot
/// datagrams any one tick sent.
fn laps_over_two_deep_books(cycle: Duration, ticks: u64) -> (u64, usize) {
    let h = harness(order_feed_with_rotation(cycle));
    let clock = h.clock.clone();
    let snapshot = h.snapshot().clone();
    let publisher = RefCell::new(h.publisher);
    let adapter: Arc<Mutex<Box<dyn Adapter>>> =
        Arc::new(Mutex::new(Box::new(book_of(&["A-B", "C-D"], DEEP))));
    let mut ticker = Ticker::new();
    let mut most = 0;
    for _ in 0..ticks {
        clock.advance(TICK);
        let before = snapshot.len();
        let tick = Tick {
            now_ns: Some(publisher.borrow().unix_ns()),
            late: Duration::ZERO,
            listings: Listings::Gate,
            snapshots: Snapshots::Clock,
        };
        assert!(ticker.tick(&publisher, &adapter, tick).is_none());
        most = most.max(snapshot.len() - before);
    }
    let late = publisher.borrow().snapshot_laps_late();
    (late, most)
}

/// Two books of 10,000 orders are 742 datagrams a lap, about 940 ms at 800
/// a second. On a 500 ms cycle every lap is late and counted; on a 2 s cycle
/// none is. The rate holds either way.
///
/// **The revert:** never count a wait on a busy slot. Nothing is late on
/// the 500 ms cycle.
#[test]
fn a_lap_the_rate_cannot_carry_is_counted_late() {
    // Laps begin at 260 ms, 1,200 ms and 2,140 ms: two have ended by 2.5 s.
    let (late, most) = laps_over_two_deep_books(Duration::from_millis(500), 250);
    assert_eq!(late, 2);
    assert!(most <= PER_TICK, "a tick sent {most} snapshot datagrams");

    // Laps begin at 1,010 ms, 3,010 ms and 5,010 ms, each on its schedule.
    let (late, most) = laps_over_two_deep_books(Duration::from_secs(2), 520);
    assert_eq!(late, 0);
    assert!(most <= PER_TICK, "a tick sent {most} snapshot datagrams");
}

/// Snapshots of one datagram never hold their slot past the call that
/// captured them, so on a loop whose bodies take 100 us, which a live loop
/// schedules each from the last one's end, no lap is late, however long the
/// laps run on the wall.
///
/// **The revert:** count a lap whose wall length passes its schedule. The
/// 1 s cycle's laps run about 1.03 s, and every one is late.
#[test]
fn laps_stretched_by_the_loop_s_own_timing_are_not_late() {
    let h = harness(order_feed_with_rotation(Duration::from_secs(1)));
    let clock = h.clock.clone();
    let snapshot = h.snapshot().clone();
    let publisher = RefCell::new(h.publisher);
    let adapter: Arc<Mutex<Box<dyn Adapter>>> =
        Arc::new(Mutex::new(Box::new(book_of(&["A-B", "C-D", "E-F"], 1))));
    let mut ticker = Ticker::new();
    let body = Duration::from_micros(100);

    for _ in 0..1_000 {
        clock.advance(TICK + body);
        let tick = Tick {
            now_ns: Some(publisher.borrow().unix_ns()),
            late: Duration::ZERO,
            listings: Listings::Gate,
            snapshots: Snapshots::Clock,
        };
        assert!(ticker.tick(&publisher, &adapter, tick).is_none());
    }

    // About ten seconds: nine laps of three one-datagram snapshots.
    assert!(snapshot.len() >= 27, "{}", snapshot.len());
    assert_eq!(publisher.borrow().snapshot_laps_late(), 0);
}

/// A reset for one instrument while another's paced snapshot is in flight on
/// the channel: the snapshot is sent to its end first, whole, and the reset
/// after its last datagram. A checker that drops the channel's open group on
/// any reset would otherwise grade the rest of the group a violation.
///
/// **The revert:** send the reset with the snapshot still in flight. The
/// reset leaves after the first eight snapshot datagrams, inside the group.
#[test]
fn a_reset_waits_for_the_end_of_a_paced_snapshot_on_its_channel() {
    let mut h = harness(order_feed());
    let mut adapter = book_of(&["A-B", "C-D"], DEEP);
    h.publisher.poll_listings(&mut adapter);
    let (a, b) = (adapter.handles()[0], adapter.handles()[1]);
    h.publisher.arrive(order_add(b, 1, 1));
    h.publisher.snapshot(&adapter, a).expect("a book");
    assert_eq!(h.snapshot().len(), PER_TICK, "the snapshot is in flight");

    h.publisher.desynchronised(b, Desync::UpstreamGap);

    assert_eq!(groups(h.snapshot()), deep_layout(), "the group ended whole");
    let reset_at = *h
        .mktdata()
        .sent_order()
        .last()
        .expect("the reset's datagram");
    assert_eq!(h.mktdata().type_ids().last(), Some(&0x14));
    let end_at = *h
        .snapshot()
        .sent_order()
        .last()
        .expect("the end's datagram");
    assert!(
        end_at < reset_at,
        "the reset left before the snapshot's end"
    );
    assert_eq!(h.publisher.snapshot_refusals().total(), 0);
}

/// An order sequence that runs out while a paced snapshot is in flight on
/// the channel: the channel ends, but the group that began ends first,
/// whole, because the teardown sends nothing on an ended channel.
///
/// **The revert:** end the channel with the snapshot in flight. The group
/// stops at the eight datagrams the capture sent.
#[test]
fn an_exhausted_channel_ends_its_snapshot_in_flight_first() {
    let mut h = harness(order_feed());
    let mut adapter = book_of(&["A-B"], DEEP);
    h.publisher.poll_listings(&mut adapter);
    let instrument = adapter.handles()[0];
    let instrument_id = h
        .publisher
        .refdata()
        .definition(instrument)
        .expect("admitted")
        .instrument_id;
    h.publisher.snapshot(&adapter, instrument).expect("a book");
    assert_eq!(h.snapshot().len(), PER_TICK, "the snapshot is in flight");

    h.publisher
        .order_lowering_mut()
        .sequence_mut()
        .set_last(instrument_id, u32::MAX);
    h.publisher.arrive(order_add(instrument, DEEP + 1, 1));
    let exit = h.publisher.tick().expect("the guard ends the process");
    let _ = h.publisher.shut_down(exit);

    assert_eq!(groups(h.snapshot()), deep_layout());
    assert_eq!(
        h.mktdata().type_ids(),
        [0x01],
        "only the heartbeat the capture anchored on: nothing after the series ran out"
    );
}
