//! The market-by-order snapshot: its anchor, its framing, and its rotation.
//!
//! The wire defines `Anchor Seq` as the last mktdata datagram whose deltas the
//! book includes, and a subscriber discards buffered deltas at or below it. So
//! the anchor of an order snapshot is the number of the last mktdata datagram
//! sent before the capture, not the next one (design, Part 3, Decision 6).

mod harness;

use dz_adapter_core::Side;
use dz_edge_mbo::{SnapshotBegin, SnapshotEnd, SnapshotOrder};
use std::time::Duration;

use dz_publisher_runtime::run::TICK;
use harness::{harness, order_add, order_feed, order_feed_with_rotation, Arrive as _, FakeAdapter};

/// Header `Flags` bit 0, transcribed from the specification.
const FLAG_SNAPSHOT: u16 = 0x0001;
const TYPE_HEARTBEAT: u8 = 0x01;
const TYPE_ORDER_ADD: u8 = 0x10;
const TYPE_SNAPSHOT_BEGIN: u8 = 0x20;
const TYPE_SNAPSHOT_ORDER: u8 = 0x21;
const TYPE_SNAPSHOT_END: u8 = 0x22;

/// An adapter offering one instrument, with two resting orders.
fn order_book() -> FakeAdapter {
    FakeAdapter::new(&["A-B"]).with_orders(&[
        (101, Side::Bid, "100.25", "2.500"),
        (102, Side::Ask, "100.75", "1.250"),
    ])
}

/// The begin that went out on the snapshot port, decoded.
fn begin_sent(h: &harness::Harness) -> SnapshotBegin {
    h.snapshot()
        .messages()
        .into_iter()
        .find(|(type_id, _)| *type_id == TYPE_SNAPSHOT_BEGIN)
        .map(|(_, bytes)| SnapshotBegin::decode(&bytes).expect("composed"))
        .expect("a begin went out")
}

/// Three adds on three ticks are mktdata datagrams 0, 1 and 2, and a snapshot
/// taken then is anchored at 2 and declares `Last Instrument Seq` 3. With no
/// mktdata sent yet, the capture sends a heartbeat first so datagram 0 exists,
/// and anchors at 0.
///
/// **The revert:** use `anchor_sequence` in place of `capture_anchor`. The
/// anchor is 3, and in the second harness 0 with no datagram 0 sent.
#[test]
fn the_order_snapshot_anchor_is_the_last_mktdata_datagram_sent() {
    let mut h = harness(order_feed());
    let mut adapter = order_book();
    h.publisher.poll_listings(&mut adapter);
    let instrument = adapter.handles()[0];

    for step in 0..3 {
        dz_adapter_core::EventSink::event(
            &mut h.publisher,
            order_add(instrument, 101 + step, step),
        );
        assert!(h.publisher.tick().is_none());
    }
    let sequences: Vec<u64> = h.mktdata().headers().iter().map(|(seq, _)| *seq).collect();
    assert_eq!(sequences, [0, 1, 2]);

    let captured = h
        .publisher
        .snapshot(&adapter, instrument)
        .expect("the adapter holds an order book");
    assert_eq!(captured.anchor_seq, 2);
    assert_eq!(captured.last_instrument_seq, 3);
    assert_eq!(captured.count, 2);
    let begin = begin_sent(&h);
    assert_eq!((begin.anchor_seq, begin.last_instrument_seq), (2, 3));
    assert_eq!(begin.total_orders, 2);
    // The capture sent nothing on mktdata: the open datagram was already
    // flushed by the tick.
    assert_eq!(h.mktdata().len(), 3);

    // A channel that has sent nothing in this era.
    let mut h = harness(order_feed());
    let mut adapter = order_book();
    h.publisher.poll_listings(&mut adapter);
    let instrument = adapter.handles()[0];
    let captured = h
        .publisher
        .snapshot(&adapter, instrument)
        .expect("the adapter holds an order book");
    assert_eq!(
        h.mktdata().type_ids(),
        [TYPE_HEARTBEAT],
        "datagram 0 has to exist before a snapshot can be anchored at it"
    );
    assert_eq!(h.mktdata().headers()[0].0, 0);
    assert_eq!(captured.anchor_seq, 0);
    assert_eq!(captured.last_instrument_seq, 0);
}

/// After a capture, the instrument's next delta leaves in a datagram above
/// the anchor, so a subscriber applying the snapshot applies the delta rather
/// than discarding it.
///
/// **The revert:** use `anchor_sequence` in place of `capture_anchor`. The
/// next delta's datagram is the anchor itself.
#[test]
fn the_next_delta_after_a_capture_is_above_the_anchor() {
    let mut h = harness(order_feed());
    let mut adapter = order_book();
    h.publisher.poll_listings(&mut adapter);
    let instrument = adapter.handles()[0];

    // Packed and not yet sent when the capture comes: the capture sends it,
    // so its deltas are at or below the anchor.
    dz_adapter_core::EventSink::event(&mut h.publisher, order_add(instrument, 101, 1));
    dz_adapter_core::EventSink::event(&mut h.publisher, order_add(instrument, 102, 2));
    let captured = h
        .publisher
        .snapshot(&adapter, instrument)
        .expect("the adapter holds an order book");
    h.publisher.arrive(order_add(instrument, 103, 3));

    let headers = h.mktdata().headers();
    let per_datagram = h.mktdata().datagram_type_ids();
    assert_eq!(
        per_datagram,
        [vec![TYPE_ORDER_ADD, TYPE_ORDER_ADD], vec![TYPE_ORDER_ADD]]
    );
    assert_eq!(captured.anchor_seq, headers[0].0);
    assert_eq!(captured.last_instrument_seq, 2);
    assert!(
        headers[1].0 > captured.anchor_seq,
        "the next delta's datagram {} is not above the anchor {}",
        headers[1].0,
        captured.anchor_seq
    );

    // The snapshot itself: a begin, the two orders as the adapter wrote them,
    // an end, every message flagged as a snapshot message.
    let messages = h.snapshot().messages_with_flags();
    let type_ids: Vec<u8> = messages.iter().map(|(id, _, _)| *id).collect();
    assert_eq!(
        type_ids,
        [
            TYPE_SNAPSHOT_BEGIN,
            TYPE_SNAPSHOT_ORDER,
            TYPE_SNAPSHOT_ORDER,
            TYPE_SNAPSHOT_END
        ]
    );
    for (type_id, flags, _) in &messages {
        assert_eq!(flags & FLAG_SNAPSHOT, FLAG_SNAPSHOT, "{type_id:#04x}");
    }
    let orders: Vec<SnapshotOrder> = messages[1..3]
        .iter()
        .map(|(_, _, bytes)| SnapshotOrder::decode(bytes).expect("composed"))
        .collect();
    assert_eq!(
        orders
            .iter()
            .map(|order| (order.order_id, order.price_raw, order.qty_raw))
            .collect::<Vec<_>>(),
        [(101, 10_025, 2_500), (102, 10_075, 1_250)]
    );
    let end = SnapshotEnd::decode(&messages[3].2).expect("composed");
    assert_eq!(end.anchor_seq, captured.anchor_seq);
    assert_eq!(end.snapshot_id, captured.snapshot_id);
}

/// The rotation laps a market-by-order feed: over one lap each instrument
/// has one begin, its orders and one end on the snapshot port, the groups
/// never interleave, and every message carries the snapshot flag.
///
/// **The revert:** select the rotation from `market_by_price()` only. No
/// snapshot is sent.
#[test]
fn a_rotation_laps_the_order_feed_and_each_snapshot_is_one_group() {
    let mut h = harness(order_feed_with_rotation(Duration::from_millis(300)));
    let mut adapter = FakeAdapter::new(&["A-B", "C-D", "E-F"]).with_orders(&[
        (101, Side::Bid, "100.25", "2.500"),
        (102, Side::Ask, "100.75", "1.250"),
    ]);
    h.publisher.poll_listings(&mut adapter);
    assert_eq!(
        h.publisher.snapshot_cycle(),
        Some(Duration::from_millis(300))
    );

    // One lap and the tick that schedules the first: 300 ms over three
    // instruments is one every 100 ms.
    let mut captured = Vec::new();
    for _ in 0..(400 / TICK.as_millis()) {
        h.clock.advance(TICK);
        if let Some(outcome) = h.publisher.periodic_snapshot(&adapter) {
            captured.push(outcome.expect("the adapter holds an order book"));
        }
    }
    let instruments: Vec<u32> = captured.iter().map(|c| c.instrument_id).collect();
    assert_eq!(
        instruments,
        [1, 2, 3],
        "one snapshot per instrument per lap"
    );

    let messages = h.snapshot().messages_with_flags();
    let mut groups: Vec<Vec<u8>> = Vec::new();
    for (type_id, flags, bytes) in &messages {
        assert_eq!(flags & FLAG_SNAPSHOT, FLAG_SNAPSHOT, "{type_id:#04x}");
        match *type_id {
            TYPE_SNAPSHOT_BEGIN => {
                let begin = SnapshotBegin::decode(bytes).expect("composed");
                assert_eq!(begin.total_orders, 2);
                groups.push(vec![*type_id]);
            }
            _ => groups
                .last_mut()
                .expect("nothing before the first begin")
                .push(*type_id),
        }
    }
    let group = vec![
        TYPE_SNAPSHOT_BEGIN,
        TYPE_SNAPSHOT_ORDER,
        TYPE_SNAPSHOT_ORDER,
        TYPE_SNAPSHOT_END,
    ];
    assert_eq!(groups, [group.clone(), group.clone(), group]);
}
