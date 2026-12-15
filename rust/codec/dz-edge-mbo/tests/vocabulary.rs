//! The six value sets, held to the specification's tables and to the tables
//! the other feed crates already state for the same fields.

use dz_edge_mbo::{Aggressor, CancelReason, ExecFlags, OrderFlags, ReduceFlags, Side};

/// For every byte, whether `assigned` takes it, and that the value it builds
/// carries that byte. Against a list transcribed by hand, and against `ALL`,
/// which must list each value exactly once.
fn assigns_exactly(
    what: &str,
    transcribed: &[u8],
    all: &[u8],
    assigned: impl Fn(u8) -> Option<u8>,
    is_assigned: impl Fn(u8) -> bool,
) {
    let mut sorted = all.to_vec();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(sorted.len(), all.len(), "{what}: ALL lists a value twice");
    assert_eq!(sorted, transcribed, "{what}: ALL is not the table");
    for byte in 0..=u8::MAX {
        let want = transcribed.contains(&byte);
        assert_eq!(
            assigned(byte),
            want.then_some(byte),
            "{what}: assigned({byte})"
        );
        assert_eq!(is_assigned(byte), want, "{what}: is_assigned for {byte}");
    }
}

#[test]
fn every_vocabulary_assigns_exactly_its_table() {
    assigns_exactly(
        "Side",
        &[0, 1],
        &Side::ALL.map(Side::get),
        |b| Side::assigned(b).map(Side::get),
        |b| Side::assigned(b).is_some_and(Side::is_assigned),
    );
    assigns_exactly(
        "Aggressor",
        &[0, 1, 2],
        &Aggressor::ALL.map(Aggressor::get),
        |b| Aggressor::assigned(b).map(Aggressor::get),
        |b| Aggressor::assigned(b).is_some_and(Aggressor::is_assigned),
    );
    assigns_exactly(
        "CancelReason",
        &[0, 1, 2, 3, 4, 5, 6, 255],
        &CancelReason::ALL.map(CancelReason::get),
        |b| CancelReason::assigned(b).map(CancelReason::get),
        |b| CancelReason::assigned(b).is_some_and(CancelReason::is_assigned),
    );

    // Each named constant at its table value, so a renumbering that kept the
    // set the same still fails.
    assert_eq!((Side::BID.get(), Side::ASK.get()), (0, 1));
    assert_eq!(
        (
            Aggressor::UNKNOWN.get(),
            Aggressor::BUY.get(),
            Aggressor::SELL.get()
        ),
        (0, 1, 2)
    );
    assert_eq!(
        [
            CancelReason::UNKNOWN,
            CancelReason::USER_CANCEL,
            CancelReason::VENUE_EXPIRE,
            CancelReason::SELF_TRADE,
            CancelReason::MARGIN,
            CancelReason::RISK_LIMIT,
            CancelReason::SIBLING_FILLED,
            CancelReason::OTHER,
        ]
        .map(CancelReason::get),
        [0, 1, 2, 3, 4, 5, 6, 255]
    );
}

#[test]
fn side_and_aggressor_match_the_other_crates_tables() {
    // One table per field across the family: a trade and its executions state
    // the aggressor with the same numbers, and an order's side is a level's.
    assert_eq!(Side::BID.get(), dz_edge_mbp::SIDE_BID);
    assert_eq!(Side::ASK.get(), dz_edge_mbp::SIDE_ASK);
    assert_eq!(Aggressor::UNKNOWN.get(), dz_edge_tob::AGGRESSOR_UNKNOWN);
    assert_eq!(Aggressor::BUY.get(), dz_edge_tob::AGGRESSOR_BUY);
    assert_eq!(Aggressor::SELL.get(), dz_edge_tob::AGGRESSOR_SELL);
}

#[test]
fn no_named_flag_is_a_reserved_bit() {
    let order = OrderFlags::ALL
        .iter()
        .fold(OrderFlags::NONE, |acc, flag| acc | *flag);
    assert_eq!(order.get(), 0b0001_1111, "Order Flags names bits 0 to 4");
    assert_eq!(order.reserved_bits(), 0);
    let exec = ExecFlags::ALL
        .iter()
        .fold(ExecFlags::NONE, |acc, flag| acc | *flag);
    assert_eq!(exec.get(), 0b0000_0011, "Exec Flags names bits 0 and 1");
    assert_eq!(exec.reserved_bits(), 0);
    let reduce = ReduceFlags::ALL
        .iter()
        .fold(ReduceFlags::NONE, |acc, flag| acc | *flag);
    assert_eq!(reduce.get(), 0b0000_0001, "Reduce Flags names bit 0");
    assert_eq!(reduce.reserved_bits(), 0);

    // Each named flag is one bit, at its table position.
    assert_eq!(
        OrderFlags::ALL.map(OrderFlags::get),
        [1 << 0, 1 << 1, 1 << 2, 1 << 3, 1 << 4]
    );
    assert_eq!(
        [
            OrderFlags::POST_ONLY,
            OrderFlags::REDUCE_ONLY,
            OrderFlags::HIDDEN,
            OrderFlags::STOP,
            OrderFlags::TWAP_CHILD
        ]
        .map(OrderFlags::get),
        [1, 2, 4, 8, 16]
    );
    assert_eq!(ExecFlags::ALL.map(ExecFlags::get), [1 << 0, 1 << 1]);
    assert_eq!(
        (ExecFlags::FULL_FILL.get(), ExecFlags::SELF_MATCH.get()),
        (1, 2)
    );
    assert_eq!(ReduceFlags::ALL.map(ReduceFlags::get), [1 << 0]);
    assert_eq!(ReduceFlags::POSITION_LOST.get(), 1);
    assert_eq!(
        (
            OrderFlags::NONE.get(),
            ExecFlags::NONE.get(),
            ReduceFlags::NONE.get()
        ),
        (0, 0, 0)
    );
}

#[test]
fn flags_combine_and_report_what_they_contain() {
    let flags = OrderFlags::POST_ONLY | OrderFlags::STOP;
    assert_eq!(flags.get(), 0b1001);
    assert_eq!(flags, OrderFlags::POST_ONLY.union(OrderFlags::STOP));
    assert!(flags.contains(OrderFlags::POST_ONLY));
    assert!(flags.contains(OrderFlags::STOP));
    assert!(flags.contains(OrderFlags::NONE));
    assert!(!flags.contains(OrderFlags::HIDDEN));
    assert!(!flags.contains(OrderFlags::POST_ONLY | OrderFlags::HIDDEN));

    let exec = ExecFlags::FULL_FILL | ExecFlags::SELF_MATCH;
    assert_eq!(exec.get(), 0b11);
    assert!(exec.contains(ExecFlags::SELF_MATCH));
    assert!(!ExecFlags::FULL_FILL.contains(ExecFlags::SELF_MATCH));

    let reduce = ReduceFlags::NONE | ReduceFlags::POSITION_LOST;
    assert_eq!(reduce, ReduceFlags::POSITION_LOST);
    assert!(reduce.contains(ReduceFlags::POSITION_LOST));
    assert!(!ReduceFlags::NONE.contains(ReduceFlags::POSITION_LOST));
}
#[test]
fn an_unassigned_cancel_reason_reads_as_unknown() {
    // A value built from a byte the table does not assign can only come from a
    // decoder, so it is built here the way a subscriber meets it.
    let mut bytes = [0u8; 32];
    bytes[0] = 0x11;
    bytes[1] = 32;
    bytes[10] = 7;
    let decoded = dz_edge_mbo::OrderCancel::decode(&bytes)
        .expect("framing is all decode refuses")
        .reason;
    assert_eq!(decoded.get(), 7, "the decoder keeps the byte");
    assert!(!decoded.is_assigned());
    assert_eq!(decoded.or_unknown(), CancelReason::UNKNOWN);

    // And an assigned one reads as itself, every one of them.
    for reason in CancelReason::ALL {
        assert_eq!(reason.or_unknown(), reason);
    }
    assert_eq!(
        CancelReason::USER_CANCEL.or_unknown(),
        CancelReason::USER_CANCEL
    );
}
