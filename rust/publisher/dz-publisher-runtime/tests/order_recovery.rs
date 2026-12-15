//! Recovery on market-by-order: reset, hold, capture, send whole, release.
//!
//! After an `InstrumentReset` the wire requires the publisher to pause deltas
//! for the instrument until its recovery snapshot has been emitted, and the
//! recovery's `Anchor Seq` to equal the reset's `New Anchor Seq`. The runtime
//! holds the instrument, drops its order events without spending a number,
//! and captures the adapter's book on the next tick, which includes what the
//! dropped events did (design, Part 3, Decision 10).

mod harness;

use dz_adapter_core::{AdapterError, Aggressor, Desync, Event, EventSink, ExecFlags, Scalar, Side};
use dz_edge_core::{InstrumentReset, RESET_PUBLISHER_INCONSISTENCY, RESET_UNSPECIFIED};
use dz_edge_mbo::{OrderAdd, SnapshotBegin, SnapshotOrder};
use dz_publisher_runtime::SnapshotError;
use harness::{
    bid_level, depth_feed, harness, order_add, order_cancel, order_feed, order_reduce, Arrive as _,
    FakeAdapter, Harness,
};

const TYPE_ORDER_ADD: u8 = 0x10;
const TYPE_ORDER_CANCEL: u8 = 0x11;
const TYPE_INSTRUMENT_RESET: u8 = 0x14;
const TYPE_SNAPSHOT_BEGIN: u8 = 0x20;
const TYPE_SNAPSHOT_ORDER: u8 = 0x21;
const TYPE_LEVEL_UPDATE: u8 = 0x40;

/// The book after orders 101 and 103 rest and 102 was cancelled: what the
/// adapter holds once the held add and cancel have happened at the venue.
fn book_after_the_hold() -> FakeAdapter {
    FakeAdapter::new(&["A-B"]).with_orders(&[
        (101, Side::Bid, "100.25", "2.500"),
        (103, Side::Bid, "100.25", "2.500"),
    ])
}

/// The `New Anchor Seq` of every reset on a recorder, in order.
fn reset_anchors(recorder: &harness::Recorder) -> Vec<u64> {
    recorder
        .messages()
        .into_iter()
        .filter(|(type_id, _)| *type_id == TYPE_INSTRUMENT_RESET)
        .map(|(_, bytes)| {
            InstrumentReset::decode(&bytes)
                .expect("composed")
                .new_anchor_seq
        })
        .collect()
}

/// The `Reset Reason` of every reset on a recorder, in order.
fn reset_reasons(recorder: &harness::Recorder) -> Vec<u8> {
    recorder
        .messages()
        .into_iter()
        .filter(|(type_id, _)| *type_id == TYPE_INSTRUMENT_RESET)
        .map(|(_, bytes)| InstrumentReset::decode(&bytes).expect("composed").reason)
        .collect()
}

/// Every begin on a snapshot recorder, in order.
fn begins(h: &Harness) -> Vec<SnapshotBegin> {
    h.snapshot()
        .messages()
        .into_iter()
        .filter(|(type_id, _)| *type_id == TYPE_SNAPSHOT_BEGIN)
        .map(|(_, bytes)| SnapshotBegin::decode(&bytes).expect("composed"))
        .collect()
}

/// An order harness with one instrument and two adds sent, at
/// `Per-Instrument Seq` 1 and 2.
fn two_adds() -> (Harness, dz_adapter_core::InstrumentRef) {
    let mut h = harness(order_feed());
    let mut adapter = FakeAdapter::new(&["A-B"]);
    h.publisher.poll_listings(&mut adapter);
    let instrument = adapter.handles()[0];
    h.publisher.event(order_add(instrument, 101, 1));
    h.publisher.event(order_add(instrument, 102, 2));
    (h, instrument)
}

/// Between the reset and the recovery nothing for the instrument goes out;
/// the recovery is anchored at the reset and holds the book the dropped
/// events left; the next delta after it is `Last Instrument Seq` plus one.
///
/// **The revert:** skip the hold check in the order branches. The held add
/// and cancel go out at seq 3 and 4 between the reset and the recovery.
#[test]
fn a_held_instrument_sends_nothing_until_its_recovery_and_resumes_at_k_plus_one() {
    let (mut h, instrument) = two_adds();

    h.publisher.desynchronised(instrument, Desync::UpstreamGap);
    assert!(h.publisher.is_held(instrument));
    h.publisher.event(order_add(instrument, 103, 3));
    h.publisher.event(order_cancel(instrument, 102, 4));
    h.publisher.drained();
    assert_eq!(
        h.mktdata().datagram_type_ids(),
        [
            vec![TYPE_ORDER_ADD, TYPE_ORDER_ADD],
            vec![TYPE_INSTRUMENT_RESET]
        ],
        "an order message for a held instrument reached the wire"
    );

    // The tick: the recovery, then the rest of the tick body.
    let refused = h.publisher.recover_owed(&book_after_the_hold());
    assert!(refused.is_empty(), "{refused:?}");
    assert!(h.publisher.tick().is_none());
    assert!(!h.publisher.is_held(instrument));
    h.publisher.arrive(order_add(instrument, 104, 5));

    let anchor = reset_anchors(h.mktdata())[0];
    let begins = begins(&h);
    assert_eq!(begins.len(), 1);
    assert_eq!(
        begins[0].anchor_seq, anchor,
        "the recovery is anchored at the reset"
    );
    assert_eq!(begins[0].last_instrument_seq, 2);
    let orders: Vec<u64> = h
        .snapshot()
        .messages()
        .into_iter()
        .filter(|(type_id, _)| *type_id == TYPE_SNAPSHOT_ORDER)
        .map(|(_, bytes)| SnapshotOrder::decode(&bytes).expect("composed").order_id)
        .collect();
    assert_eq!(
        orders,
        [101, 103],
        "the recovery holds the held add's order"
    );

    let messages = h.mktdata().messages();
    let type_ids: Vec<u8> = messages.iter().map(|(id, _)| *id).collect();
    assert_eq!(
        type_ids,
        [
            TYPE_ORDER_ADD,
            TYPE_ORDER_ADD,
            TYPE_INSTRUMENT_RESET,
            TYPE_ORDER_ADD
        ]
    );
    let resumed = OrderAdd::decode(&messages[3].1).expect("composed");
    assert_eq!((resumed.order_id, resumed.per_instrument_seq), (104, 3));
    assert!(!type_ids.contains(&TYPE_ORDER_CANCEL));
    assert_eq!(h.publisher.held_for_recovery(), 2);
}

/// A recovery the adapter cannot answer yet stays owed at the same anchor,
/// and the instrument stays held until it succeeds.
///
/// **The revert:** drop the debt on refusal. The second call has nothing to
/// serve and the instrument is held for good.
#[test]
fn a_recovery_that_refuses_is_retried_at_the_same_anchor() {
    let (mut h, instrument) = two_adds();
    h.publisher.desynchronised(instrument, Desync::UpstreamGap);
    let anchor = reset_anchors(h.mktdata())[0];

    let refused = h.publisher.recover_owed(&FakeAdapter::new(&["A-B"]));
    assert!(
        matches!(
            refused.as_slice(),
            [SnapshotError::Adapter(AdapterError::NotReady { .. })]
        ),
        "{refused:?}"
    );
    assert!(h.publisher.is_held(instrument));
    h.publisher.arrive(order_add(instrument, 103, 3));

    let refused = h.publisher.recover_owed(&book_after_the_hold());
    assert!(refused.is_empty(), "{refused:?}");
    let begins = begins(&h);
    assert_eq!(begins.len(), 1);
    assert_eq!(begins[0].anchor_seq, anchor);
    assert!(!h.publisher.is_held(instrument));
    assert_eq!(reset_anchors(h.mktdata()).len(), 1, "no second reset");
}

/// A second reset before the recovery supersedes the first: one recovery,
/// at the second reset's anchor.
///
/// **The revert:** keep the earliest anchor. The recovery is anchored at the
/// first reset, which the second told subscribers to discard.
#[test]
fn a_second_reset_supersedes_the_first() {
    let (mut h, instrument) = two_adds();
    h.publisher.desynchronised(instrument, Desync::UpstreamGap);
    h.publisher.desynchronised(instrument, Desync::VenueResync);
    let anchors = reset_anchors(h.mktdata());
    assert_eq!(anchors.len(), 2);

    let refused = h.publisher.recover_owed(&book_after_the_hold());
    assert!(refused.is_empty(), "{refused:?}");

    let begins = begins(&h);
    assert_eq!(begins.len(), 1);
    assert_eq!(begins[0].anchor_seq, anchors[1]);
    assert!(!h.publisher.is_held(instrument));
}

/// A held instrument withdrawn before its recovery has its debt and its hold
/// dropped, and nothing is refused for it.
///
/// **The revert:** keep the debt. The next call refuses it as an unknown
/// instrument, and every call after.
#[test]
fn a_withdrawn_held_instrument_is_released() {
    let mut h = harness(order_feed());
    let mut adapter = FakeAdapter::new(&["A-B"]);
    h.publisher.poll_listings(&mut adapter);
    let instrument = adapter.handles()[0];
    h.publisher.arrive(order_add(instrument, 101, 1));
    h.publisher.desynchronised(instrument, Desync::UpstreamGap);

    adapter.withdraw(instrument);
    h.clock.advance(dz_publisher_runtime::LISTING_POLL);
    assert!(h.publisher.poll_listings(&mut adapter));

    let refused = h.publisher.recover_owed(&book_after_the_hold());
    assert!(refused.is_empty(), "{refused:?}");
    assert!(!h.publisher.is_held(instrument));
    assert_eq!(h.publisher.snapshot_refusals().total(), 0);
    assert!(h.snapshot().type_ids().is_empty());
    // And nothing is left owed to refuse later.
    assert!(h.publisher.recover_owed(&book_after_the_hold()).is_empty());
    assert_eq!(h.publisher.refusals().total(), 0);
}

/// Market-by-price is not held: a level between its reset and its recovery
/// still goes out, and the recovery is served as before.
///
/// **The revert:** apply the hold to both depth feeds. The level is dropped.
#[test]
fn market_by_price_recovery_is_unchanged() {
    let mut h = harness(depth_feed());
    let mut adapter = FakeAdapter::new(&["A-B"]).with_book(&[(Side::Bid, "100.25", "2.500")]);
    h.publisher.poll_listings(&mut adapter);
    let instrument = adapter.handles()[0];
    h.publisher.arrive(bid_level(instrument, 1));

    h.publisher.desynchronised(instrument, Desync::UpstreamGap);
    assert!(!h.publisher.is_held(instrument));
    h.publisher.arrive(bid_level(instrument, 2));
    assert_eq!(
        h.mktdata().type_ids(),
        [TYPE_LEVEL_UPDATE, TYPE_INSTRUMENT_RESET, TYPE_LEVEL_UPDATE]
    );

    let refused = h.publisher.recover_owed(&adapter);
    assert!(refused.is_empty(), "{refused:?}");
    assert_eq!(h.snapshot().type_ids().first(), Some(&TYPE_SNAPSHOT_BEGIN));
    assert_eq!(h.publisher.held_for_recovery(), 0);

    // A market-by-price recovery that refuses is still dropped, not retried.
    h.publisher.desynchronised(instrument, Desync::UpstreamGap);
    let sent = h.snapshot().len();
    assert_eq!(
        h.publisher.recover_owed(&FakeAdapter::new(&["A-B"])).len(),
        1
    );
    assert!(h.publisher.recover_owed(&adapter).is_empty());
    assert_eq!(h.snapshot().len(), sent, "a dropped debt was served");
}

/// `dz_publisher_book_recovery_total` counts `success` once a recovery's end
/// has left and `failed` when the capture or its send refused.
///
/// **The revert:** write `success` on capture rather than on the end. A
/// recovery whose send was refused counts as a success.
#[test]
fn a_recovery_moves_the_recovery_family() {
    let (mut h, instrument) = two_adds();
    let adapter = book_after_the_hold();
    let count = |h: &Harness, outcome: &str| -> u64 {
        h.metrics
            .render()
            .lines()
            .find(|line| {
                line.starts_with("dz_publisher_book_recovery_total")
                    && line.contains(&format!("outcome=\"{outcome}\""))
            })
            .and_then(|line| line.rsplit(' ').next())
            .and_then(|value| value.parse().ok())
            .expect("the family is pre-created")
    };
    assert_eq!((count(&h, "success"), count(&h, "failed")), (0, 0));

    h.publisher.desynchronised(instrument, Desync::UpstreamGap);
    assert!(h.publisher.recover_owed(&adapter).is_empty());
    assert_eq!((count(&h, "success"), count(&h, "failed")), (1, 0));

    // Not ready: the capture refuses.
    h.publisher.desynchronised(instrument, Desync::UpstreamGap);
    assert_eq!(
        h.publisher.recover_owed(&FakeAdapter::new(&["A-B"])).len(),
        1
    );
    assert_eq!((count(&h, "success"), count(&h, "failed")), (1, 1));

    // The capture succeeds and its send is refused: every member of the
    // snapshot fan-out is gone, which the first datagram after the break
    // finds and the next one is refused for.
    let recorders = h.mbo.clone().expect("a market-by-order feed");
    for switch in [
        &recorders.snapshot_refusal,
        &recorders.snapshot_reference_refusal,
    ] {
        switch.as_ref().expect("a snapshot port").set(true);
    }
    let _ = h.publisher.snapshot(&adapter, instrument);
    let refused = h.publisher.recover_owed(&adapter);
    assert!(
        matches!(refused.as_slice(), [SnapshotError::Egress(_)]),
        "{refused:?}"
    );
    assert_eq!((count(&h, "success"), count(&h, "failed")), (1, 2));
}

/// An execution at a price the instrument's exponent cannot state, of the
/// order `order_id`: the adapter applied it, and the lowering refuses it.
fn too_precise_execute(
    instrument: dz_adapter_core::InstrumentRef,
    order_id: u64,
    source_ts_ns: u64,
) -> Event<'static> {
    Event::OrderExecute {
        instrument,
        source_ts_ns,
        order_id,
        px: Scalar::text("100.255"),
        qty: Scalar::text("0.500"),
        aggressor: Aggressor::Sell,
        trade_id: None,
        flags: ExecFlags::NONE,
    }
}

/// A refused order delta leaves a published order wrong with no gap to show
/// it, so the instrument is reset and held as for a lost book: one reset,
/// nothing for the instrument until the recovery, the recovery at the
/// reset's anchor with the refused execution in its book, and deltas after.
///
/// **The revert:** count the refusal and carry on. No reset goes out, the
/// instrument is not held, and the cancel after the refusal goes out at seq
/// 3 while subscribers still hold order 101 at its old quantity.
#[test]
fn a_refused_execution_resets_its_instrument_and_holds_it_until_recovery() {
    let (mut h, instrument) = two_adds();

    h.publisher.event(too_precise_execute(instrument, 101, 3));
    assert!(h.publisher.is_held(instrument));
    // Held: dropped before the lowering, so neither is refused again and
    // neither resets again.
    h.publisher.event(order_cancel(instrument, 102, 4));
    h.publisher.event(too_precise_execute(instrument, 101, 5));
    h.publisher.drained();

    assert_eq!(h.publisher.refusals().too_precise, 1);
    assert_eq!(h.publisher.held_for_recovery(), 2);
    assert_eq!(
        h.mktdata().type_ids(),
        [TYPE_ORDER_ADD, TYPE_ORDER_ADD, TYPE_INSTRUMENT_RESET],
        "one reset, and nothing for the instrument after it"
    );
    let anchor = reset_anchors(h.mktdata())[0];

    // The adapter's book with the execution and the cancel in it.
    let adapter = FakeAdapter::new(&["A-B"]).with_orders(&[(101, Side::Bid, "100.25", "2.000")]);
    let refused = h.publisher.recover_owed(&adapter);
    assert!(refused.is_empty(), "{refused:?}");
    assert!(!h.publisher.is_held(instrument));
    let begins = begins(&h);
    assert_eq!(begins.len(), 1);
    assert_eq!(begins[0].anchor_seq, anchor);
    assert_eq!(begins[0].last_instrument_seq, 2);

    h.publisher.arrive(order_add(instrument, 104, 6));
    let messages = h.mktdata().messages();
    let resumed = OrderAdd::decode(&messages[3].1).expect("composed");
    assert_eq!((resumed.order_id, resumed.per_instrument_seq), (104, 3));
}

/// A reduction to zero is a cancel the adapter stated as a reduction, which
/// the wire forbids. It is refused under its own reason, spends no number,
/// and resets the instrument as any refused order delta does: subscribers
/// still hold the order the adapter's book has changed.
///
/// **The revert:** lower a zero `New Quantity`. The push refuses it after the
/// number is spent, so no reset goes out and the next delta is a gap.
#[test]
fn a_reduction_to_zero_is_refused_and_resets_its_instrument() {
    let (mut h, instrument) = two_adds();

    h.publisher
        .event(order_reduce(instrument, 101, 3, "0.000", false));
    h.publisher.drained();

    assert_eq!(h.publisher.refusals().zero_quantity, 1);
    assert_eq!(h.publisher.refusals().total(), 1);
    assert!(h
        .publisher
        .refusals()
        .by_reason()
        .contains(&("zero_quantity", 1)));
    assert!(h.publisher.is_held(instrument));
    assert_eq!(
        h.mktdata().type_ids(),
        [TYPE_ORDER_ADD, TYPE_ORDER_ADD, TYPE_INSTRUMENT_RESET]
    );
    assert_eq!(reset_reasons(h.mktdata()), [RESET_PUBLISHER_INCONSISTENCY]);
    let zero_quantity = h
        .publisher
        .metrics()
        .render()
        .lines()
        .find(|line| {
            line.starts_with("dz_publisher_lowering_refusals_total")
                && line.contains("reason=\"zero_quantity\"")
        })
        .and_then(|line| line.rsplit(' ').next())
        .map(str::to_owned);
    assert_eq!(zero_quantity.as_deref(), Some("1"));

    // The recovery declares the two adds' numbers, and the delta after it
    // takes the next: the refusal spent none.
    let adapter = FakeAdapter::new(&["A-B"]).with_orders(&[(102, Side::Bid, "100.25", "2.500")]);
    assert!(h.publisher.recover_owed(&adapter).is_empty());
    assert_eq!(begins(&h)[0].last_instrument_seq, 2);
    h.publisher
        .arrive(order_reduce(instrument, 102, 4, "1.000", true));
    let messages = h.mktdata().messages();
    let reduced = dz_edge_mbo::OrderReduce::decode(&messages[3].1).expect("a reduction");
    assert_eq!((reduced.order_id, reduced.per_instrument_seq), (102, 3));
}

/// The reset a refused order delta causes says the publisher's own book
/// diverged, `RESET_PUBLISHER_INCONSISTENCY`, so an operator can tell it
/// from a venue reset that gave no reason.
///
/// **The revert:** reset through `desynchronised(.., Desync::Unspecified)`.
/// The reason reads 0.
#[test]
fn a_refused_order_delta_resets_with_the_publisher_inconsistency_reason() {
    let (mut h, instrument) = two_adds();

    h.publisher.event(too_precise_execute(instrument, 101, 3));
    h.publisher.drained();

    assert_eq!(reset_reasons(h.mktdata()), [RESET_PUBLISHER_INCONSISTENCY]);
}

/// An adapter's reset that gives no reason still carries the unspecified
/// reason: the publisher's own reason is not the adapter's to claim.
///
/// **The revert:** compose every reset with `RESET_PUBLISHER_INCONSISTENCY`,
/// whatever its cause. The reason reads 1.
#[test]
fn an_adapter_reset_with_no_reason_carries_the_unspecified_reason() {
    let (mut h, instrument) = two_adds();

    h.publisher.desynchronised(instrument, Desync::Unspecified);
    h.publisher.drained();

    assert_eq!(reset_reasons(h.mktdata()), [RESET_UNSPECIFIED]);
}

/// A recovery the snapshot transmitter could not send, its send buffer full,
/// keeps the hold and the anchor, and the next tick sends it again. The
/// fan-out answers `Ok` for that send, so `Ok` alone must not release.
///
/// **The revert:** release on `Ok` from the send. The instrument is released
/// with no recovery on the wire, and its next delta follows the reset with
/// no snapshot behind it.
#[test]
fn a_recovery_that_did_not_leave_keeps_its_hold_and_is_sent_again() {
    let (mut h, instrument) = two_adds();
    h.publisher.desynchronised(instrument, Desync::UpstreamGap);
    let anchor = reset_anchors(h.mktdata())[0];
    let full = h
        .mbo
        .as_ref()
        .and_then(|feed| feed.snapshot_would_block.clone())
        .expect("a snapshot port");

    full.set(true);
    let refused = h.publisher.recover_owed(&book_after_the_hold());
    assert!(
        matches!(refused.as_slice(), [SnapshotError::NotDelivered]),
        "{refused:?}"
    );
    assert!(h.snapshot().type_ids().is_empty(), "the recovery left");
    assert!(
        h.publisher.is_held(instrument),
        "released on a recovery that did not leave"
    );
    h.publisher.arrive(order_add(instrument, 103, 3));
    assert_eq!(
        h.mktdata().type_ids(),
        [TYPE_ORDER_ADD, TYPE_ORDER_ADD, TYPE_INSTRUMENT_RESET],
        "a delta followed the reset with no recovery behind it"
    );

    // The next tick: the buffer has room, and the recovery goes out at the
    // reset's anchor.
    full.set(false);
    let refused = h.publisher.recover_owed(&book_after_the_hold());
    assert!(refused.is_empty(), "{refused:?}");
    assert!(!h.publisher.is_held(instrument));
    let begins = begins(&h);
    assert_eq!(begins.len(), 1);
    assert_eq!(begins[0].anchor_seq, anchor);
    assert_eq!(reset_anchors(h.mktdata()).len(), 1, "no second reset");
}
