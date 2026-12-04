//! The messages inside a real datagram, which is the only place they are ever
//! read.
//!
//! `wire_layout.rs` tests one message alone, and a message alone cannot show
//! the faults that only appear in sequence: a wrong `SIZE` puts the *next*
//! message's walk at the wrong offset, and a table that is merely declared
//! correctly is not the same as one the builder enforces. Both are asserted
//! here through `dz-edge-core`'s own builder and walk, unchanged.

use dz_edge_core::{
    AppMessage, ChannelSequence, Datagram, DatagramBuilder, DecodeError, EncodeError, EndOfSession,
    Feed, Heartbeat, PortRole, ResetCount,
};
use dz_edge_order_intent::{
    EventFlags, Grouping, OrderCancel, OrderCancelByClientId, OrderIntent, OrderModify, OrderNew,
    OrderType, ScheduleCancel, Side, TimeInForce, MAGIC_ORDER_INTENT, NO_INSTRUMENT,
};

/// Order-intent is on `Channel ID` 0 in this version of its specification.
const CHANNEL: u8 = 0;
const MTU: u16 = 1232;

fn builder(role: PortRole) -> DatagramBuilder<OrderIntent> {
    DatagramBuilder::<OrderIntent>::new(ChannelSequence::new(CHANNEL, ResetCount(1)), role, MTU)
}

fn signer() -> [u8; 20] {
    core::array::from_fn(|i| 0x21 + i as u8)
}

fn vault() -> [u8; 20] {
    core::array::from_fn(|i| 0x41 + i as u8)
}

fn order_new() -> OrderNew {
    OrderNew {
        instrument_id: 1,
        source_id: 2,
        side: Side::BID,
        order_type: OrderType::LIMIT,
        tif: TimeInForce::GTC,
        event_flags: EventFlags::VAULT_PRESENT,
        batch_index: 0,
        batch_count: 3,
        grouping: Grouping::NA,
        action_tag: 0x1122_3344_5566_7788,
        nonce: 1_700_000_000_123,
        source_timestamp_ns: 1_700_000_000_000_000_021,
        price_raw: 9_999_500,
        trigger_price_raw: 0,
        qty_raw: 1250,
        client_order_id: [0; 16],
        signer: signer(),
        vault: vault(),
    }
}

fn order_modify() -> OrderModify {
    OrderModify {
        instrument_id: 1,
        source_id: 2,
        side: Side::BID,
        order_type: OrderType::LIMIT,
        tif: TimeInForce::GTC,
        event_flags: EventFlags::VAULT_PRESENT,
        batch_index: 1,
        batch_count: 3,
        grouping: Grouping::NA,
        action_tag: 0x1122_3344_5566_7788,
        nonce: 1_700_000_000_123,
        source_timestamp_ns: 1_700_000_000_000_000_021,
        target_order_id: 5_000_000_001,
        target_client_order_id: [0; 16],
        price_raw: 10_002_000,
        trigger_price_raw: 0,
        qty_raw: 500,
        new_client_order_id: [0; 16],
        signer: signer(),
        vault: vault(),
    }
}

fn order_cancel() -> OrderCancel {
    OrderCancel {
        instrument_id: 1,
        source_id: 2,
        event_flags: EventFlags::VAULT_PRESENT,
        batch_index: 2,
        batch_count: 3,
        action_tag: 0x1122_3344_5566_7788,
        nonce: 1_700_000_000_123,
        source_timestamp_ns: 1_700_000_000_000_000_021,
        order_id: 5_000_000_002,
        signer: signer(),
        vault: vault(),
    }
}

fn order_cancel_by_client_id() -> OrderCancelByClientId {
    OrderCancelByClientId {
        instrument_id: 1,
        source_id: 2,
        event_flags: EventFlags::SIGNER_UNVERIFIED,
        batch_index: 0,
        batch_count: 1,
        action_tag: 0x0102_0304_0506_0708,
        nonce: 1_700_000_000_124,
        source_timestamp_ns: 1_700_000_000_000_000_022,
        client_order_id: core::array::from_fn(|i| 0x61 + i as u8),
        signer: [0; 20],
        vault: [0; 20],
    }
}

fn schedule_cancel() -> ScheduleCancel {
    ScheduleCancel {
        instrument_id: NO_INSTRUMENT,
        source_id: 2,
        event_flags: EventFlags::VAULT_PRESENT,
        batch_index: 0,
        batch_count: 1,
        action_tag: 0x1112_1314_1516_1718,
        nonce: 1_700_000_000_125,
        source_timestamp_ns: 1_700_000_000_000_000_023,
        trigger_time_ms: 1_700_000_060_000,
        signer: signer(),
        vault: vault(),
    }
}

fn flags(bytes: &[u8]) -> u16 {
    u16::from_le_bytes([bytes[2], bytes[3]])
}

// ---------------------------------------------------------------------------
// `0x30` on two feeds
// ---------------------------------------------------------------------------
//
// `0x30` is `OrderNew` here and `PerpStats` in perp-stats, both 124 bytes on
// mktdata. A test feed and a test message stand in for perp-stats until its
// crate exists.

/// A feed with perp-stats' magic, carrying `0x30` at 124 bytes as perp-stats
/// does.
struct PerpStatsStandIn;
impl Feed for PerpStatsStandIn {
    const MAGIC: u16 = 0x4450;
    const NAME: &'static str = "perp-stats-stand-in";
    /// A test feed's table: the one Type ID this section pushes.
    const CARRIES: &'static [u8] = &[0x30];
    const SIZES: &'static [(u8, usize)] = &[(0x30, 124)];
}

/// A 124-byte payload at `0x30` that the stand-in feed defines alone, as
/// perp-stats defines `PerpStats`.
struct StandInPayload;
impl AppMessage for StandInPayload {
    const TYPE_ID: u8 = 0x30;
    const SIZE: usize = 124;
    const PORT_ROLES: &'static [PortRole] = &[PortRole::Mktdata];
    const FEED_MAGIC: Option<u16> = Some(0x4450);
    fn encode_into(&self, dst: &mut [u8]) {
        dst.fill(0);
        dst[0] = Self::TYPE_ID;
        dst[1] = Self::SIZE as u8;
    }

    // StandInPayload carries no redundant Channel ID.
    fn stamp_channel_id(_dst: &mut [u8], _channel_id: u8) {}
}

#[test]
fn an_order_new_is_refused_by_another_feed_that_carries_0x30() {
    // An OrderNew in the other feed's datagram: the Type ID and the size both
    // pass, and only the magic the message names refuses it.
    let mut other = DatagramBuilder::<PerpStatsStandIn>::new(
        ChannelSequence::new(CHANNEL, ResetCount(1)),
        PortRole::Mktdata,
        MTU,
    );
    assert_eq!(
        other.push(&order_new()),
        Err(EncodeError::AnotherFeedsPayload {
            feed: "perp-stats-stand-in",
            type_id: 0x30,
            owner: MAGIC_ORDER_INTENT,
        })
    );
    assert!(other.is_empty(), "the refused message wrote nothing");
    other
        .push(&StandInPayload)
        .expect("that feed's own payload at 0x30");

    // And the other feed's payload in an order-intent datagram.
    let mut b = builder(PortRole::Mktdata);
    assert_eq!(
        b.push(&StandInPayload),
        Err(EncodeError::AnotherFeedsPayload {
            feed: "order-intent",
            type_id: 0x30,
            owner: 0x4450,
        })
    );
    assert!(b.is_empty(), "the refused message wrote nothing");
    b.push(&order_new()).expect("this feed's own 0x30");
}

// ---------------------------------------------------------------------------
// Walking a datagram back
// ---------------------------------------------------------------------------

#[test]
fn a_mktdata_datagram_walks_back_message_for_message() {
    // Six bodies, five sizes, so a wrong SIZE on any one puts the walk at the
    // wrong offset for everything after it. OrderCancel and ScheduleCancel
    // share a size, and only the Type ID tells them apart.
    let heartbeat = Heartbeat {
        channel_id: CHANNEL,
        timestamp_ns: 1_700_000_000_000_000_030,
    };
    let mut b = builder(PortRole::Mktdata);
    b.push(&order_new()).expect("mktdata carries OrderNew");
    b.push(&order_modify())
        .expect("mktdata carries OrderModify");
    b.push(&order_cancel())
        .expect("mktdata carries OrderCancel");
    b.push(&order_cancel_by_client_id())
        .expect("mktdata carries OrderCancelByClientId");
    b.push(&schedule_cancel())
        .expect("mktdata carries ScheduleCancel");
    b.push(&heartbeat).expect("mktdata carries Heartbeat");
    let out = b.finish(1_700_000_000_000_000_031).expect("six messages");
    assert_eq!(out.len(), 24 + 124 + 148 + 88 + 96 + 88 + 16);

    let dg = Datagram::decode(&out, MAGIC_ORDER_INTENT).expect("a datagram this feed built");
    let msgs: Vec<_> = dg.messages().collect();
    assert_eq!(msgs.len(), 6, "every message is found, and only those");
    for m in &msgs {
        assert_eq!(flags(m.bytes), 0, "Flags is always 0 on this feed");
    }
    // Type IDs transcribed from the specification's table, not read from the
    // constants a mistake would change with them.
    assert_eq!(msgs[0].type_id, 0x30, "OrderNew");
    assert_eq!(
        OrderNew::decode(msgs[0].bytes).expect("decodes"),
        order_new()
    );
    assert_eq!(msgs[1].type_id, 0x33, "OrderModify");
    assert_eq!(
        OrderModify::decode(msgs[1].bytes).expect("decodes"),
        order_modify()
    );
    assert_eq!(msgs[2].type_id, 0x31, "OrderCancel");
    assert_eq!(
        OrderCancel::decode(msgs[2].bytes).expect("decodes"),
        order_cancel()
    );
    assert_eq!(msgs[3].type_id, 0x32, "OrderCancelByClientId");
    assert_eq!(
        OrderCancelByClientId::decode(msgs[3].bytes).expect("decodes"),
        order_cancel_by_client_id()
    );
    assert_eq!(msgs[4].type_id, 0x34, "ScheduleCancel");
    assert_eq!(
        ScheduleCancel::decode(msgs[4].bytes).expect("decodes"),
        schedule_cancel()
    );
    assert_eq!(msgs[5].type_id, 0x01, "Heartbeat");
    assert_eq!(
        Heartbeat::decode(msgs[5].bytes).expect("decodes"),
        heartbeat
    );
}

// ---------------------------------------------------------------------------
// What the builder refuses
// ---------------------------------------------------------------------------

#[test]
fn messages_this_feed_does_not_carry_are_refused() {
    let refused = |type_id| EncodeError::NotCarriedByFeed {
        feed: "order-intent",
        type_id,
    };

    let mut mktdata = builder(PortRole::Mktdata);
    // No session boundary: a publisher going away is a Reset Count change on
    // its return.
    let end = EndOfSession {
        timestamp_ns: 1_700_000_000_000_000_040,
    };
    assert_eq!(mktdata.push(&end), Err(refused(0x06)));
    // An intent feed, not an execution feed.
    let trade = dz_edge_tob::Trade {
        instrument_id: 1,
        source_id: 2,
        aggressor_side: dz_edge_tob::AGGRESSOR_BUY,
        trade_flags: 0,
        source_timestamp_ns: 3,
        trade_price: 4,
        trade_qty: 5,
        trade_id: 6,
        cumulative_volume: 0,
    };
    assert_eq!(mktdata.push(&trade), Err(refused(0x04)));
    let quote = dz_edge_tob::Quote {
        instrument_id: 1,
        source_id: 2,
        update_flags: 0,
        source_timestamp_ns: 3,
        bid_price: 4,
        bid_qty: 5,
        ask_price: 6,
        ask_qty: 7,
        bid_source_count: 1,
        ask_source_count: 1,
        venue_update_id: 0,
    };
    assert_eq!(mktdata.push(&quote), Err(refused(0x03)));
    // Market-by-order's OrderCancel says an order left the book, not that a
    // cancel was requested, and is not this feed's 0x31.
    let left_the_book = dz_edge_mbo::OrderCancel {
        instrument_id: 1,
        source_id: 2,
        reason: dz_edge_mbo::CancelReason::USER_CANCEL,
        per_instrument_seq: 1,
        order_id: 5_000_000_001,
        timestamp_ns: 3,
    };
    assert_eq!(mktdata.push(&left_the_book), Err(refused(0x11)));
    assert!(mktdata.is_empty());

    // On refdata, the definition this feed carries pushes and the strike its
    // table does not list does not.
    let mut refdata = builder(PortRole::Refdata);
    let definition = dz_edge_refdata::InstrumentDefinition {
        instrument_id: 1,
        source_id: 2,
        symbol: [0; dz_edge_refdata::SYMBOL_LEN],
        leg1: [0; dz_edge_refdata::LEG_LEN],
        leg2: [0; dz_edge_refdata::LEG_LEN],
        asset_class: 5,
        price_exponent: -2,
        qty_exponent: -3,
        market_model: 1,
        tick_size: 1,
        lot_size: 1,
        contract_value: 0,
        expiry_ns: 0,
        settle_type: 0,
        price_bound: 0,
        manifest_seq: 9,
    };
    refdata
        .push(&definition)
        .expect("this feed carries InstrumentDefinition");
    let strike = dz_edge_refdata::StrikeInterval::pending(1, 2, -2);
    assert_eq!(refdata.push(&strike), Err(refused(0x09)));
}

#[test]
fn an_intent_is_refused_on_refdata_and_snapshot() {
    // An intent is mktdata only. The feed has no snapshot port, so a
    // snapshot builder is a mistake, and refdata carries definitions.
    for (role, name) in [
        (PortRole::Refdata, "refdata"),
        (PortRole::Snapshot, "snapshot"),
    ] {
        let mut b = builder(role);
        for refused in [
            b.push(&order_new()),
            b.push(&order_modify()),
            b.push(&order_cancel()),
            b.push(&order_cancel_by_client_id()),
            b.push(&schedule_cancel()),
        ] {
            assert!(
                matches!(refused, Err(EncodeError::WrongPortRole { role, .. }) if role == name),
                "{refused:?}"
            );
        }
        assert!(b.is_empty());
    }
}

#[test]
fn another_feeds_magic_refuses_this_feeds_datagram() {
    // What a misrouted datagram meets. The walk never runs, so no body is ever
    // decoded at the wrong layout.
    let mut b = builder(PortRole::Mktdata);
    b.push(&order_new()).expect("one message");
    let out = b.finish(1).expect("a datagram");
    assert_eq!(
        Datagram::decode(&out, dz_edge_mbo::MAGIC_MBO).err(),
        Some(DecodeError::MagicMismatch {
            expected: dz_edge_mbo::MAGIC_MBO,
            found: MAGIC_ORDER_INTENT,
        })
    );
}
