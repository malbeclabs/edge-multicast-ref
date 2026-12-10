//! The five value sets, held to the specification's tables and to the table
//! market-by-order already states for the same field.

use dz_edge_order_intent::{EventFlags, Grouping, OrderType, Side, TimeInForce};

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
        &[0, 1, 2],
        &Side::ALL.map(Side::get),
        |b| Side::assigned(b).map(Side::get),
        |b| Side::assigned(b).is_some_and(Side::is_assigned),
    );
    assigns_exactly(
        "OrderType",
        &[0, 1, 2, 3],
        &OrderType::ALL.map(OrderType::get),
        |b| OrderType::assigned(b).map(OrderType::get),
        |b| OrderType::assigned(b).is_some_and(OrderType::is_assigned),
    );
    assigns_exactly(
        "TimeInForce",
        &[0, 1, 2, 3],
        &TimeInForce::ALL.map(TimeInForce::get),
        |b| TimeInForce::assigned(b).map(TimeInForce::get),
        |b| TimeInForce::assigned(b).is_some_and(TimeInForce::is_assigned),
    );
    assigns_exactly(
        "Grouping",
        &[0, 1, 2],
        &Grouping::ALL.map(Grouping::get),
        |b| Grouping::assigned(b).map(Grouping::get),
        |b| Grouping::assigned(b).is_some_and(Grouping::is_assigned),
    );

    // Each named constant at its table value, so a renumbering that kept the
    // set the same still fails.
    assert_eq!(
        [Side::BID, Side::ASK, Side::UNKNOWN].map(Side::get),
        [0, 1, 2]
    );
    assert_eq!(
        [
            OrderType::UNKNOWN,
            OrderType::LIMIT,
            OrderType::TRIGGER_MARKET,
            OrderType::TRIGGER_LIMIT,
        ]
        .map(OrderType::get),
        [0, 1, 2, 3]
    );
    assert_eq!(
        [
            TimeInForce::UNKNOWN,
            TimeInForce::GTC,
            TimeInForce::IOC,
            TimeInForce::ALO,
        ]
        .map(TimeInForce::get),
        [0, 1, 2, 3]
    );
    assert_eq!(
        [Grouping::NA, Grouping::NORMAL_TPSL, Grouping::POSITION_TPSL].map(Grouping::get),
        [0, 1, 2]
    );
}

#[test]
fn side_shares_market_by_orders_values_where_they_overlap() {
    // A reader of both feeds decodes buy and sell with one table. Market-by-
    // order has no unknown side, so 2 is this feed's alone.
    assert_eq!(Side::BID.get(), dz_edge_mbo::Side::BID.get());
    assert_eq!(Side::ASK.get(), dz_edge_mbo::Side::ASK.get());
    assert!(dz_edge_mbo::Side::assigned(Side::UNKNOWN.get()).is_none());
}

#[test]
fn the_eight_event_flags_are_the_eight_bits() {
    // Each named flag is one bit, at its table position.
    assert_eq!(
        [
            EventFlags::REDUCE_ONLY,
            EventFlags::TRIGGER_IS_TP,
            EventFlags::TRIGGER_IS_SL,
            EventFlags::SIGNER_UNVERIFIED,
            EventFlags::VAULT_PRESENT,
            EventFlags::FALLBACK_ACTION_TAG,
            EventFlags::TARGET_BY_CLIENT_ID,
            EventFlags::CLIENT_ORDER_ID_PRESENT,
        ]
        .map(EventFlags::get),
        [1, 2, 4, 8, 16, 32, 64, 128]
    );
    assert_eq!(
        EventFlags::ALL.map(EventFlags::get),
        [
            1 << 0,
            1 << 1,
            1 << 2,
            1 << 3,
            1 << 4,
            1 << 5,
            1 << 6,
            1 << 7
        ]
    );
    // Disjoint, and together every bit: the table reserves none.
    let mut union = 0u8;
    for flag in EventFlags::ALL {
        assert_eq!(flag.get().count_ones(), 1, "{flag:?} is one bit");
        assert_eq!(union & flag.get(), 0, "{flag:?} overlaps another flag");
        union |= flag.get();
    }
    assert_eq!(union, 0xFF);
    assert_eq!(EventFlags::NONE.get(), 0);

    let flags = EventFlags::REDUCE_ONLY | EventFlags::VAULT_PRESENT;
    assert_eq!(flags.get(), 0b1_0001);
    assert_eq!(
        flags,
        EventFlags::REDUCE_ONLY.union(EventFlags::VAULT_PRESENT)
    );
    assert!(flags.contains(EventFlags::VAULT_PRESENT));
    assert!(flags.contains(EventFlags::NONE));
    assert!(!flags.contains(EventFlags::SIGNER_UNVERIFIED));
    assert!(!flags.contains(EventFlags::REDUCE_ONLY | EventFlags::SIGNER_UNVERIFIED));
}

#[test]
fn only_the_two_trigger_types_are_triggers() {
    assert!(!OrderType::UNKNOWN.is_trigger());
    assert!(!OrderType::LIMIT.is_trigger());
    assert!(OrderType::TRIGGER_MARKET.is_trigger());
    assert!(OrderType::TRIGGER_LIMIT.is_trigger());
}

#[test]
fn an_unrecognized_byte_reads_as_the_fields_unknown_member() {
    // A value built from a byte the table does not assign can only come from a
    // decoder, so each is built here the way a subscriber meets it.
    let mut bytes = [0u8; 124];
    bytes[0] = 0x30;
    bytes[1] = 124;
    bytes[10] = 7;
    bytes[11] = 9;
    bytes[12] = 9;
    bytes[18] = 9;
    let order =
        dz_edge_order_intent::OrderNew::decode(&bytes).expect("framing is all decode refuses");
    assert_eq!(
        (
            order.side.get(),
            order.order_type.get(),
            order.tif.get(),
            order.grouping.get()
        ),
        (7, 9, 9, 9),
        "the decoder keeps each byte"
    );
    assert!(!order.side.is_assigned());

    // Side's unknown is 2, not 0: 0 is a real side.
    assert_eq!(order.side.or_unknown(), Side::UNKNOWN);
    assert_eq!(order.side.or_unknown().get(), 2);
    assert_eq!(order.order_type.or_unknown(), OrderType::UNKNOWN);
    assert_eq!(order.order_type.or_unknown().get(), 0);
    assert_eq!(order.tif.or_unknown(), TimeInForce::UNKNOWN);
    assert_eq!(order.grouping.or_unknown(), Grouping::NA);

    // And an assigned one reads as itself, every one of them.
    for side in Side::ALL {
        assert_eq!(side.or_unknown(), side);
    }
    for order_type in OrderType::ALL {
        assert_eq!(order_type.or_unknown(), order_type);
    }
    for tif in TimeInForce::ALL {
        assert_eq!(tif.or_unknown(), tif);
    }
    for grouping in Grouping::ALL {
        assert_eq!(grouping.or_unknown(), grouping);
    }
}
