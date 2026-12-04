//! An order snapshot pulled from an adapter, framed.
//!
//! The framer is the `OrderSnapshotSink` an adapter's `snapshot_orders`
//! writes into, so these tests write into it the way an adapter does: one
//! resting order per call, then `finish`.

use dz_adapter_core::{InstrumentRef, OrderFlags, OrderSnapshotSink, RestingOrder, Scalar, Side};
use dz_edge_core::fixed_point::ScaleError;
use dz_edge_mbo::{OrderFlags as WireOrderFlags, Side as WireSide, SnapshotOrder};
use dz_publisher_lowering::{Instrument, InstrumentTable, LoweringError, OrderLowering, SourceId};

const INSTRUMENT_ID: u32 = 41;

/// One instrument at price exponent -2 and quantity exponent 0.
fn table() -> InstrumentTable {
    let mut instruments = InstrumentTable::new();
    instruments.admit(Instrument {
        instrument_id: INSTRUMENT_ID,
        source_id: SourceId::new(7).expect("7 is an assigned production id"),
        price_exponent: -2,
        qty_exponent: 0,
        quoted_per_contract: None,
    });
    instruments
}

fn handle() -> InstrumentRef {
    InstrumentRef::from_admission(0)
}

fn resting(order_id: u64, px: &'static str) -> RestingOrder<'static> {
    RestingOrder {
        order_id,
        side: Side::Bid,
        px: Scalar::text(px),
        qty: Scalar::text("3"),
        flags: OrderFlags::NONE,
        enter_ts_ns: 1_000 + order_id,
    }
}

#[test]
fn a_refused_order_refuses_the_whole_snapshot() {
    let instruments = table();
    let mut lowering = OrderLowering::new();
    let mut orders = Vec::new();

    let mut framer = lowering
        .open_snapshot(&instruments, handle(), 10, 20, &mut orders)
        .expect("held");
    framer.order(resting(1, "100.25"));
    framer.order(resting(2, "100.255"));
    framer.order(resting(3, "100.50"));
    let refused = framer
        .finish()
        .expect_err("the second order is too precise");

    assert!(
        matches!(
            refused,
            LoweringError::Scale {
                field: "snapshot_price",
                source: ScaleError::TooPrecise { .. },
            }
        ),
        "{refused:?}"
    );
    assert_eq!(refused.reason(), "too_precise");
    assert!(
        orders.is_empty(),
        "nothing partial is left to send: {orders:?}"
    );
}

#[test]
fn a_refused_quantity_is_named_for_the_snapshot() {
    let instruments = table();
    let mut lowering = OrderLowering::new();
    let mut orders = Vec::new();

    let mut framer = lowering
        .open_snapshot(&instruments, handle(), 10, 20, &mut orders)
        .expect("held");
    framer.order(RestingOrder {
        qty: Scalar::text("-3"),
        ..resting(1, "100.25")
    });
    let refused = framer.finish().expect_err("a negative quantity");
    assert_eq!(refused.field(), Some("snapshot_qty"));
    assert_eq!(refused.reason(), "malformed");
}

#[test]
fn an_order_snapshot_declares_the_orders_it_wrote_and_the_anchor_it_was_given() {
    let instruments = table();
    let mut lowering = OrderLowering::new();
    // A buffer that held an earlier capture: the count is of this one alone.
    let mut orders = vec![
        SnapshotOrder {
            snapshot_id: 0,
            order_id: 0,
            side: WireSide::BID,
            order_flags: WireOrderFlags::NONE,
            enter_timestamp_ns: 0,
            price_raw: 0,
            qty_raw: 0,
        };
        5
    ];

    // Two order messages first, so `Last Instrument Seq` is not the default.
    for order_id in [1, 2] {
        lowering
            .lower_add(
                &instruments,
                handle(),
                1,
                order_id,
                Side::Bid,
                Scalar::text("1"),
                Scalar::text("1"),
                OrderFlags::NONE,
            )
            .expect("lowers");
    }

    let mut framer = lowering
        .open_snapshot(&instruments, handle(), 918_273_645, 1_700, &mut orders)
        .expect("held");
    framer.order(RestingOrder {
        side: Side::Ask,
        flags: OrderFlags {
            hidden: true,
            twap_child: true,
            ..OrderFlags::NONE
        },
        ..resting(7, "100.25")
    });
    framer.order(resting(8, "99.00"));
    framer.order(resting(9, "98.75"));
    let snapshot = framer.finish().expect("every order is exact");

    assert_eq!(snapshot.begin.instrument_id, INSTRUMENT_ID);
    assert_eq!(snapshot.begin.total_orders, 3, "what the framer wrote");
    assert_eq!(orders.len(), 3);
    assert_eq!(snapshot.begin.anchor_seq, 918_273_645);
    assert_eq!(snapshot.begin.timestamp_ns, 1_700);
    assert_eq!(snapshot.begin.last_instrument_seq, 2);
    assert_eq!(
        (
            snapshot.end.instrument_id,
            snapshot.end.anchor_seq,
            snapshot.end.snapshot_id
        ),
        (
            INSTRUMENT_ID,
            snapshot.begin.anchor_seq,
            snapshot.begin.snapshot_id
        ),
        "the end repeats the begin's identifiers"
    );

    let first = orders[0];
    assert_eq!(first.snapshot_id, snapshot.begin.snapshot_id);
    assert_eq!(first.order_id, 7);
    assert_eq!(first.side, WireSide::ASK);
    assert_eq!(
        first.order_flags,
        WireOrderFlags::HIDDEN | WireOrderFlags::TWAP_CHILD
    );
    assert_eq!(first.enter_timestamp_ns, 1_007);
    assert_eq!((first.price_raw, first.qty_raw), (10_025, 3));
    for order in &orders {
        assert_eq!(order.snapshot_id, snapshot.begin.snapshot_id);
        assert_eq!(order.defect(), None);
    }
}

#[test]
fn the_buffer_keeps_its_capacity_between_captures() {
    let instruments = table();
    let mut lowering = OrderLowering::new();
    let mut orders = Vec::new();

    let mut framer = lowering
        .open_snapshot(&instruments, handle(), 1, 1, &mut orders)
        .expect("held");
    for order_id in 0..1_000 {
        framer.order(resting(order_id, "100.25"));
    }
    framer.finish().expect("exact");
    let capacity = orders.capacity();
    let data = orders.as_ptr();

    let mut framer = lowering
        .open_snapshot(&instruments, handle(), 2, 2, &mut orders)
        .expect("held");
    for order_id in 0..10 {
        framer.order(resting(order_id, "100.25"));
    }
    let snapshot = framer.finish().expect("exact");

    assert_eq!(snapshot.begin.total_orders, 10);
    assert_eq!(orders.len(), 10);
    assert_eq!(orders.capacity(), capacity, "the capacity was dropped");
    assert_eq!(orders.as_ptr(), data, "the buffer was reallocated");
}

#[test]
fn two_snapshots_carry_increasing_ids() {
    // The id is what stops two snapshots of one instrument being interleaved
    // into one wrong book, so it moves even when no order message has.
    let instruments = table();
    let mut lowering = OrderLowering::new();
    let mut orders = Vec::new();

    let first = lowering
        .open_snapshot(&instruments, handle(), 1, 1, &mut orders)
        .expect("held")
        .finish()
        .expect("empty");
    let second = lowering
        .open_snapshot(&instruments, handle(), 2, 2, &mut orders)
        .expect("held")
        .finish()
        .expect("empty");

    assert_eq!(first.begin.snapshot_id, 1, "0 never names a snapshot");
    assert_eq!(second.begin.snapshot_id, 2);
}

#[test]
fn an_empty_book_is_a_begin_and_an_end() {
    let instruments = table();
    let mut lowering = OrderLowering::new();
    let mut orders = Vec::new();

    let snapshot = lowering
        .open_snapshot(&instruments, handle(), 5, 6, &mut orders)
        .expect("held")
        .finish()
        .expect("an empty book is not refused");

    assert_eq!(snapshot.begin.total_orders, 0);
    assert!(orders.is_empty());
    assert_eq!(snapshot.end.snapshot_id, snapshot.begin.snapshot_id);
}

#[test]
fn an_unheld_handle_opens_nothing_and_takes_no_id() {
    let instruments = table();
    let mut lowering = OrderLowering::new();
    let mut orders = Vec::new();

    let refused = lowering
        .open_snapshot(
            &instruments,
            InstrumentRef::from_admission(9_999),
            1,
            1,
            &mut orders,
        )
        .expect_err("not held");
    assert_eq!(refused, LoweringError::UnknownInstrument);

    let next = lowering
        .open_snapshot(&instruments, handle(), 1, 1, &mut orders)
        .expect("held")
        .finish()
        .expect("empty");
    assert_eq!(next.begin.snapshot_id, 1, "the refused open took an id");
}
