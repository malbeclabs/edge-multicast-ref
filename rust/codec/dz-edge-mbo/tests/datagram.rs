//! The messages inside a real datagram, which is the only place they are ever
//! read.
//!
//! `wire_layout.rs` tests one message alone, and a message alone cannot show
//! the faults that only appear in sequence: a wrong `SIZE` puts the *next*
//! message's walk at the wrong offset, and a table that is merely declared
//! correctly is not the same as one the builder enforces. Both are asserted
//! here through `dz-edge-core`'s own builder and walk, unchanged.

use dz_edge_core::{
    AppMessage, BatchBoundary, ChannelSequence, Datagram, DatagramBuilder, DecodeError,
    EncodeError, InstrumentReset, PortRole, ResetCount, SnapshotEnd, FLAG_SNAPSHOT,
    RESET_UPSTREAM_GAP,
};
use dz_edge_mbo::{
    Aggressor, CancelReason, ExecFlags, MarketByOrder, OrderAdd, OrderCancel, OrderExecute,
    OrderFlags, OrderReduce, ReduceFlags, Side, SnapshotBegin, SnapshotOrder, MAGIC_MBO,
};

const CHANNEL: u8 = 7;
const MTU: u16 = 1232;

fn builder(role: PortRole) -> DatagramBuilder<MarketByOrder> {
    DatagramBuilder::<MarketByOrder>::new(ChannelSequence::new(CHANNEL, ResetCount(0)), role, MTU)
}

fn order_add() -> OrderAdd {
    OrderAdd {
        instrument_id: 1,
        source_id: 2,
        side: Side::ASK,
        order_flags: OrderFlags::POST_ONLY,
        per_instrument_seq: 10,
        order_id: 5_000_000_001,
        enter_timestamp_ns: 1_700_000_000_000_000_000,
        price_raw: 10_000_500,
        qty_raw: 7_250,
    }
}

fn order_execute() -> OrderExecute {
    OrderExecute {
        instrument_id: 1,
        source_id: 2,
        aggressor: Aggressor::BUY,
        exec_flags: ExecFlags::NONE,
        per_instrument_seq: 11,
        order_id: 5_000_000_001,
        trade_id: 987_654_321,
        timestamp_ns: 1_700_000_000_000_000_001,
        exec_price_raw: 10_000_500,
        exec_qty_raw: 250,
    }
}

fn trade() -> dz_edge_tob::Trade {
    dz_edge_tob::Trade {
        instrument_id: 1,
        source_id: 2,
        aggressor_side: dz_edge_tob::AGGRESSOR_BUY,
        trade_flags: 0,
        source_timestamp_ns: 1_700_000_000_000_000_001,
        trade_price: 10_000_500,
        trade_qty: 250,
        trade_id: 987_654_321,
        cumulative_volume: 0,
    }
}

/// What the execution left, 7,000, reduced to 4,000 with no trade, and the
/// order sent to the back of its queue.
fn order_reduce() -> OrderReduce {
    OrderReduce {
        instrument_id: 1,
        source_id: 2,
        reduce_flags: ReduceFlags::POSITION_LOST,
        per_instrument_seq: 12,
        order_id: 5_000_000_001,
        timestamp_ns: 1_700_000_000_000_000_002,
        new_qty_raw: 4_000,
    }
}

fn order_cancel() -> OrderCancel {
    OrderCancel {
        instrument_id: 1,
        source_id: 2,
        reason: CancelReason::USER_CANCEL,
        per_instrument_seq: 13,
        order_id: 5_000_000_001,
        timestamp_ns: 1_700_000_000_000_000_002,
    }
}

fn snapshot_begin() -> SnapshotBegin {
    SnapshotBegin {
        instrument_id: 1,
        anchor_seq: 918_273_645,
        total_orders: 2,
        snapshot_id: 78,
        last_instrument_seq: 13,
        timestamp_ns: 1_700_000_000_000_000_005,
    }
}

fn snapshot_order(order_id: u64, side: Side) -> SnapshotOrder {
    SnapshotOrder {
        snapshot_id: 78,
        order_id,
        side,
        order_flags: OrderFlags::NONE,
        enter_timestamp_ns: 1_700_000_000_000_000_000,
        price_raw: 9_999_500,
        qty_raw: 12_500,
    }
}

fn snapshot_end() -> SnapshotEnd {
    SnapshotEnd {
        instrument_id: 1,
        anchor_seq: 918_273_645,
        snapshot_id: 78,
    }
}

fn flags(bytes: &[u8]) -> u16 {
    u16::from_le_bytes([bytes[2], bytes[3]])
}

#[test]
fn a_market_by_price_snapshot_begin_is_refused_by_a_market_by_order_datagram() {
    // The same Type ID, another feed's layout: one `use` line away. The 40-byte
    // message must not reach an order datagram, where a subscriber that checks
    // the body length would fail the whole datagram.
    let mut b = builder(PortRole::Snapshot);
    let price_feeds = dz_edge_mbp::SnapshotBegin {
        instrument_id: 1,
        anchor_seq: 918_273_645,
        total_levels: 2,
        snapshot_id: 78,
        last_instrument_seq: 12,
        timestamp_ns: 1_700_000_000_000_000_005,
        depth_bound: 50,
    };
    assert_eq!(
        b.push(&price_feeds),
        Err(EncodeError::NotCarriedAtSize {
            feed: "market-by-order",
            type_id: 0x20,
            size: 40,
            carried: 36,
        })
    );
    assert!(b.is_empty(), "the refused message wrote nothing");
    b.push(&snapshot_begin())
        .expect("this feed's own SnapshotBegin");
}

#[test]
fn a_mktdata_datagram_walks_back_message_for_message() {
    // Seven bodies of seven sizes, so a wrong SIZE on any one puts the walk at
    // the wrong offset for everything after it.
    let reset = InstrumentReset::anchored_at(1, RESET_UPSTREAM_GAP, 42, 1_700_000_000_000_000_003);
    let boundary = BatchBoundary {
        batch_id: 123_456,
        batch_time_ns: 1_700_000_000_000_000_004,
    };
    let mut b = builder(PortRole::Mktdata);
    b.push(&order_add()).expect("mktdata carries an add");
    b.push(&order_execute())
        .expect("mktdata carries an execution");
    b.push(&trade()).expect("this feed carries Trade");
    b.push(&order_reduce())
        .expect("mktdata carries a reduction");
    b.push(&order_cancel()).expect("mktdata carries a cancel");
    b.push(&reset).expect("this feed carries InstrumentReset");
    b.push(&boundary).expect("this feed carries BatchBoundary");
    let out = b.finish(1_700_000_000_000_000_009).expect("seven messages");

    let dg = Datagram::decode(&out, MAGIC_MBO).expect("a datagram this crate's feed built");
    let msgs: Vec<_> = dg.messages().collect();
    assert_eq!(msgs.len(), 7, "every message is found, and only those");
    for m in &msgs {
        assert_eq!(flags(m.bytes), 0, "mktdata clears Flags bit 0");
    }
    assert_eq!(msgs[0].type_id, OrderAdd::TYPE_ID);
    assert_eq!(
        OrderAdd::decode(msgs[0].bytes).expect("decodes"),
        order_add()
    );
    assert_eq!(msgs[1].type_id, OrderExecute::TYPE_ID);
    assert_eq!(
        OrderExecute::decode(msgs[1].bytes).expect("decodes"),
        order_execute()
    );
    assert_eq!(msgs[2].type_id, dz_edge_tob::Trade::TYPE_ID);
    assert_eq!(
        dz_edge_tob::Trade::decode(msgs[2].bytes).expect("decodes"),
        trade()
    );
    assert_eq!(msgs[3].type_id, OrderReduce::TYPE_ID);
    assert_eq!(msgs[3].bytes.len(), 40, "the walk takes OrderReduce's size");
    assert_eq!(
        OrderReduce::decode(msgs[3].bytes).expect("decodes"),
        order_reduce()
    );
    assert_eq!(msgs[4].type_id, OrderCancel::TYPE_ID);
    assert_eq!(
        OrderCancel::decode(msgs[4].bytes).expect("decodes"),
        order_cancel()
    );
    assert_eq!(msgs[5].type_id, InstrumentReset::TYPE_ID);
    assert_eq!(
        InstrumentReset::decode(msgs[5].bytes).expect("decodes"),
        reset
    );
    assert_eq!(msgs[6].type_id, BatchBoundary::TYPE_ID);
    assert_eq!(
        BatchBoundary::decode(msgs[6].bytes).expect("decodes"),
        boundary
    );
}

#[test]
fn a_snapshot_datagram_walks_back_begin_orders_and_end() {
    let bid = snapshot_order(5_000_000_003, Side::BID);
    let ask = snapshot_order(5_000_000_004, Side::ASK);
    let mut b = builder(PortRole::Snapshot);
    b.push(&snapshot_begin()).expect("snapshot carries a begin");
    b.push(&bid).expect("snapshot carries an order");
    b.push(&ask).expect("snapshot carries an order");
    b.push(&snapshot_end()).expect("snapshot carries an end");
    let out = b.finish(1_700_000_000_000_000_009).expect("four messages");

    let dg = Datagram::decode(&out, MAGIC_MBO).expect("a snapshot datagram");
    let msgs: Vec<_> = dg.messages().collect();
    assert_eq!(msgs.len(), 4);
    for m in &msgs {
        assert_eq!(flags(m.bytes), FLAG_SNAPSHOT, "snapshot sets Flags bit 0");
    }
    assert_eq!(
        SnapshotBegin::decode(msgs[0].bytes).expect("decodes"),
        snapshot_begin()
    );
    assert_eq!(SnapshotOrder::decode(msgs[1].bytes).expect("decodes"), bid);
    assert_eq!(SnapshotOrder::decode(msgs[2].bytes).expect("decodes"), ask);
    assert_eq!(
        SnapshotEnd::decode(msgs[3].bytes).expect("decodes"),
        snapshot_end()
    );

    // What the begin promised is what arrived.
    let orders = msgs
        .iter()
        .filter(|m| m.type_id == SnapshotOrder::TYPE_ID)
        .count();
    assert_eq!(orders as u32, snapshot_begin().total_orders);
}

#[test]
fn messages_this_feed_does_not_carry_are_refused() {
    let refused = |type_id| EncodeError::NotCarriedByFeed {
        feed: "market-by-order",
        type_id,
    };

    let mut mktdata = builder(PortRole::Mktdata);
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
    let level = dz_edge_mbp::LevelUpdate {
        instrument_id: 1,
        source_id: 2,
        side: dz_edge_mbp::SIDE_BID,
        action: dz_edge_mbp::ACTION_NEW,
        per_instrument_seq: 1,
        price_raw: 3,
        qty_raw: 4,
        timestamp_ns: 5,
        order_count: 1,
        level_index: 0,
        update_reason: 0,
        level_flags: 0,
    };
    assert_eq!(mktdata.push(&level), Err(refused(0x40)));
    let clear = dz_edge_mbp::BookClear {
        instrument_id: 1,
        source_id: 2,
        clear_side: dz_edge_mbp::CLEAR_BID,
        scope: dz_edge_mbp::SCOPE_ENTIRE_SIDE,
        per_instrument_seq: 1,
        from_price_raw: 0,
        timestamp_ns: 3,
        clear_reason: 0,
    };
    assert_eq!(mktdata.push(&clear), Err(refused(0x41)));
    assert!(mktdata.is_empty());

    let mut snapshot = builder(PortRole::Snapshot);
    let snapshot_level = dz_edge_mbp::SnapshotLevel {
        snapshot_id: 78,
        price_raw: 1,
        qty_raw: 2,
        order_count: 1,
        side: dz_edge_mbp::SIDE_BID,
        level_flags: 0,
    };
    assert_eq!(snapshot.push(&snapshot_level), Err(refused(0x42)));
    assert!(snapshot.is_empty());

    // On refdata, the definition this feed carries pushes and the strike it
    // reserves does not.
    let mut refdata = builder(PortRole::Refdata);
    let definition = dz_edge_refdata::InstrumentDefinition {
        instrument_id: 1,
        source_id: 2,
        symbol: [0; dz_edge_refdata::SYMBOL_LEN],
        leg1: [0; dz_edge_refdata::LEG_LEN],
        leg2: [0; dz_edge_refdata::LEG_LEN],
        asset_class: 1,
        price_exponent: -2,
        qty_exponent: -8,
        market_model: 1,
        tick_size: 1,
        lot_size: 1000,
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
fn a_snapshot_message_is_refused_on_mktdata() {
    let mut b = builder(PortRole::Mktdata);
    for refused in [
        b.push(&snapshot_begin()),
        b.push(&snapshot_order(5_000_000_003, Side::BID)),
        b.push(&snapshot_end()),
    ] {
        assert!(
            matches!(
                refused,
                Err(EncodeError::WrongPortRole {
                    role: "mktdata",
                    ..
                })
            ),
            "{refused:?}"
        );
    }
    assert!(b.is_empty());
}

#[test]
fn an_order_message_is_refused_on_snapshot() {
    // The direction that would corrupt a book: a live delta applied as though
    // it were snapshot state.
    let mut b = builder(PortRole::Snapshot);
    for refused in [
        b.push(&order_add()),
        b.push(&order_cancel()),
        b.push(&order_execute()),
        b.push(&order_reduce()),
    ] {
        assert!(
            matches!(
                refused,
                Err(EncodeError::WrongPortRole {
                    role: "snapshot",
                    ..
                })
            ),
            "{refused:?}"
        );
    }
    assert!(b.is_empty());
}

#[test]
fn another_feeds_magic_refuses_this_feeds_datagram() {
    // What a misrouted datagram meets. The walk never runs, so no body is ever
    // decoded at the wrong layout.
    let mut b = builder(PortRole::Mktdata);
    b.push(&order_add()).expect("one message");
    let out = b.finish(1).expect("a datagram");
    assert_eq!(
        Datagram::decode(&out, dz_edge_mbp::MAGIC_MBP).err(),
        Some(DecodeError::MagicMismatch {
            expected: dz_edge_mbp::MAGIC_MBP,
            found: MAGIC_MBO,
        })
    );
}

/// A `Trade` and its `Liquidation` ride one market-by-order datagram as they
/// ride a top-of-book one: this feed carries both (`0x04` and `0x08` are in
/// `CARRIES`), `push_pair` keeps them together, and the walk joins them on
/// `Trade ID`. On mktdata each message's `Flags` is 0: the pair is live data.
#[test]
fn a_trade_and_its_liquidation_walk_back_from_a_market_by_order_datagram() {
    use dz_edge_tob::{LiquidatedSide, Liquidation, LiquidationFlags, LiquidationMethod, Trade};
    let trade = trade();
    let liquidation = Liquidation {
        instrument_id: trade.instrument_id,
        source_id: trade.source_id,
        flags: LiquidationFlags::new(LiquidatedSide::Short, false),
        method: LiquidationMethod::MARKET,
        trade_id: trade.trade_id,
        mark_price: 10_000_250,
        liquidated_user: [0xCD; 20],
    };
    let mut dg = builder(PortRole::Mktdata);
    dg.push_pair(&trade, &liquidation)
        .expect("this feed carries a Trade and its Liquidation");
    let out = dg.finish(1).expect("the pair");
    let walked = Datagram::decode(&out, MAGIC_MBO).expect("a datagram this feed built");
    let msgs: Vec<_> = walked.messages().collect();
    assert_eq!(msgs.len(), 2);
    assert_eq!(msgs[0].type_id, Trade::TYPE_ID);
    assert_eq!(msgs[1].type_id, Liquidation::TYPE_ID);
    assert_eq!(flags(msgs[0].bytes), 0, "a live Trade");
    assert_eq!(flags(msgs[1].bytes), 0, "a live Liquidation");
    let walked_trade = Trade::decode(msgs[0].bytes).expect("decodes");
    let walked_liquidation = Liquidation::decode(msgs[1].bytes).expect("decodes");
    assert_eq!(walked_trade, trade);
    assert_eq!(walked_liquidation, liquidation);
    assert!(
        walked_liquidation.annotates(&walked_trade),
        "joined on Trade ID"
    );
}
