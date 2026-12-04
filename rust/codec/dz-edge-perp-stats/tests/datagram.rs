//! The message inside a real datagram, which is the only place it is ever
//! read.
//!
//! `wire_layout.rs` tests the message alone, and a message alone cannot show
//! the faults that only appear in sequence: a wrong `SIZE` puts the *next*
//! message's walk at the wrong offset, and a table that is merely declared
//! correctly is not the same as one the builder enforces. Both are asserted
//! here through `dz-edge-core`'s own builder and walk, unchanged.

use dz_edge_core::{
    ChannelSequence, Datagram, DatagramBuilder, DecodeError, EncodeError, EndOfSession, Heartbeat,
    PortRole, ResetCount, SCHEMA_VERSION,
};
use dz_edge_order_intent::{
    EventFlags, Grouping, OrderIntent, OrderNew, OrderType, Side, TimeInForce, MAGIC_ORDER_INTENT,
};
use dz_edge_perp_stats::{PerpStats, PerpStatsFeed, MAGIC_PERP_STATS};

const CHANNEL: u8 = 4;
const MTU: u16 = 1232;

fn builder(role: PortRole) -> DatagramBuilder<PerpStatsFeed> {
    DatagramBuilder::<PerpStatsFeed>::new(ChannelSequence::new(CHANNEL, ResetCount(1)), role, MTU)
}

fn perp_stats(instrument_id: u32) -> PerpStats {
    PerpStats {
        instrument_id,
        source_id: 2,
        funding_interval_hours: 1,
        fetched_ts_ns: 1_700_000_000_000_000_013,
        mark_price_raw: 10_000_250,
        oracle_price_raw: 10_000_100,
        mid_price_raw: 10_000_000,
        prev_day_price_raw: 9_800_000,
        impact_bid_price_raw: 9_999_000,
        impact_ask_price_raw: 10_001_000,
        open_interest_raw: 1_234_567,
        day_base_volume_raw: 7_654_321,
        day_notional_volume_raw: 98_765_432_101,
        funding_raw: 12_500_000,
        predicted_funding_raw: -6_250_000,
        premium_raw: -310_000_000,
        next_funding_time_ns: 1_700_003_600_000_000_000,
    }
}

/// Order-intent's `0x30`, a message the push accepts.
fn order_new() -> OrderNew {
    OrderNew {
        instrument_id: 1,
        source_id: 2,
        side: Side::BID,
        order_type: OrderType::LIMIT,
        tif: TimeInForce::GTC,
        event_flags: EventFlags::SIGNER_UNVERIFIED,
        batch_index: 0,
        batch_count: 1,
        grouping: Grouping::NA,
        action_tag: 0x1122_3344_5566_7788,
        nonce: 1_700_000_000_123,
        source_timestamp_ns: 1_700_000_000_000_000_021,
        price_raw: 9_999_500,
        trigger_price_raw: 0,
        qty_raw: 1250,
        client_order_id: [0; 16],
        signer: [0; 20],
        vault: [0; 20],
    }
}

fn definition() -> dz_edge_refdata::InstrumentDefinition {
    dz_edge_refdata::InstrumentDefinition {
        instrument_id: 1,
        source_id: 2,
        symbol: [0; dz_edge_refdata::SYMBOL_LEN],
        leg1: [0; dz_edge_refdata::LEG_LEN],
        leg2: [0; dz_edge_refdata::LEG_LEN],
        // Perpetual Future: every definition on this feed is one.
        asset_class: 5,
        price_exponent: -4,
        qty_exponent: -2,
        market_model: 1,
        tick_size: 1,
        lot_size: 1,
        contract_value: 0,
        expiry_ns: 0,
        settle_type: 0,
        price_bound: 0,
        manifest_seq: 9,
    }
}

fn flags(bytes: &[u8]) -> u16 {
    u16::from_le_bytes([bytes[2], bytes[3]])
}

// ---------------------------------------------------------------------------
// `0x30` on two feeds
// ---------------------------------------------------------------------------

#[test]
fn an_order_new_is_refused_by_a_perp_stats_datagram_and_a_perp_stats_by_an_order_intent_one() {
    // `0x30` at 124 bytes on mktdata is in both feeds' tables, so CARRIES and
    // SIZES pass either way, and only the magic each message names refuses
    // the other feed's.
    let mut b = builder(PortRole::Mktdata);
    assert_eq!(
        b.push(&order_new()),
        Err(EncodeError::AnotherFeedsPayload {
            feed: "perp-stats",
            type_id: 0x30,
            owner: 0x494F,
        })
    );
    assert!(b.is_empty(), "the refused message wrote nothing");
    b.push(&perp_stats(1)).expect("this feed's own 0x30");

    let mut intents = DatagramBuilder::<OrderIntent>::new(
        ChannelSequence::new(0, ResetCount(1)),
        PortRole::Mktdata,
        MTU,
    );
    assert_eq!(
        intents.push(&perp_stats(1)),
        Err(EncodeError::AnotherFeedsPayload {
            feed: "order-intent",
            type_id: 0x30,
            owner: 0x4450,
        })
    );
    assert!(intents.is_empty(), "the refused message wrote nothing");
    intents.push(&order_new()).expect("that feed's own 0x30");
}

// ---------------------------------------------------------------------------
// Packing
// ---------------------------------------------------------------------------

#[test]
fn nine_fill_a_datagram_and_the_tenth_does_not_fit() {
    // 1,208 bytes of messages after the 24-byte header hold nine at 124 bytes,
    // with 92 left: the nine per datagram the specification's full pass is
    // sized at (`perp-stats/spec.md:184`).
    let mut b = builder(PortRole::Mktdata);
    for i in 0..9 {
        b.push(&perp_stats(i)).expect("nine fit");
    }
    assert_eq!(b.remaining(), 92, "1208 - 9 * 124");

    assert!(
        matches!(
            b.push(&perp_stats(9)),
            Err(EncodeError::DatagramFull { .. })
        ),
        "the tenth does not fit"
    );
    assert_eq!(b.remaining(), 92, "the refused tenth wrote nothing");

    let out = b.finish(1).expect("nine messages");
    assert_eq!(out.len(), 24 + 9 * 124);
    let dg = Datagram::decode(&out, MAGIC_PERP_STATS).expect("a datagram this feed built");
    assert_eq!(dg.header().msg_count, 9);
    let ids: Vec<u32> = dg
        .messages()
        .map(|m| PerpStats::decode(m.bytes).expect("decodes").instrument_id)
        .collect();
    assert_eq!(ids, (0..9).collect::<Vec<u32>>(), "the nine, in push order");
}

// ---------------------------------------------------------------------------
// Walking a datagram back
// ---------------------------------------------------------------------------

#[test]
fn a_mktdata_datagram_walks_back_message_for_message() {
    // Three sizes, so a wrong SIZE on any one puts the walk at the wrong offset
    // for everything after it. Unlike order-intent, this feed carries
    // `EndOfSession`.
    let heartbeat = Heartbeat {
        channel_id: CHANNEL,
        timestamp_ns: 1_700_000_000_000_000_030,
    };
    let end = EndOfSession {
        timestamp_ns: 1_700_000_000_000_000_040,
    };
    let mut first = perp_stats(1);
    first.premium_raw = -1;
    let second = PerpStats::unavailable(2, 2, 1_700_000_000_000_000_014);
    let mut b = builder(PortRole::Mktdata);
    b.push(&heartbeat).expect("mktdata carries Heartbeat");
    b.push(&first).expect("mktdata carries PerpStats");
    b.push(&second).expect("mktdata carries PerpStats");
    b.push(&end).expect("mktdata carries EndOfSession");
    let out = b.finish(1_700_000_000_000_000_041).expect("four messages");
    assert_eq!(out.len(), 24 + 16 + 124 + 124 + 12);

    let dg = Datagram::decode(&out, MAGIC_PERP_STATS).expect("a datagram this feed built");
    let msgs: Vec<_> = dg.messages().collect();
    assert_eq!(msgs.len(), 4, "every message is found, and only those");
    for m in &msgs {
        assert_eq!(flags(m.bytes), 0, "Flags is always 0 on this feed");
    }
    // Type IDs transcribed from the specification's table, not read from the
    // constants a mistake would change with them.
    assert_eq!(msgs[0].type_id, 0x01, "Heartbeat");
    assert_eq!(
        Heartbeat::decode(msgs[0].bytes).expect("decodes"),
        heartbeat
    );
    assert_eq!(msgs[1].type_id, 0x30, "PerpStats");
    assert_eq!(PerpStats::decode(msgs[1].bytes).expect("decodes"), first);
    assert_eq!(msgs[2].type_id, 0x30, "PerpStats");
    assert_eq!(PerpStats::decode(msgs[2].bytes).expect("decodes"), second);
    assert_eq!(msgs[3].type_id, 0x06, "EndOfSession");
    assert_eq!(EndOfSession::decode(msgs[3].bytes).expect("decodes"), end);
}

#[test]
fn a_refdata_datagram_carries_a_definition_and_a_manifest() {
    let manifest = dz_edge_refdata::ManifestSummary {
        channel_id: CHANNEL,
        valid: 1,
        manifest_seq: 9,
        instrument_count: 1,
        timestamp_ns: 1_700_000_000_000_000_050,
    };
    let mut b = builder(PortRole::Refdata);
    b.push(&definition())
        .expect("refdata carries InstrumentDefinition");
    b.push(&manifest).expect("refdata carries ManifestSummary");
    let out = b.finish(1).expect("two messages");
    assert_eq!(out.len(), 24 + 130 + 24);

    let dg = Datagram::decode(&out, MAGIC_PERP_STATS).expect("a datagram this feed built");
    let msgs: Vec<_> = dg.messages().collect();
    assert_eq!(msgs.len(), 2);
    assert_eq!(msgs[0].type_id, 0x02, "InstrumentDefinition");
    assert_eq!(
        dz_edge_refdata::InstrumentDefinition::decode(msgs[0].bytes, SCHEMA_VERSION)
            .expect("decodes"),
        definition()
    );
    assert_eq!(msgs[1].type_id, 0x07, "ManifestSummary");
    assert_eq!(
        dz_edge_refdata::ManifestSummary::decode(msgs[1].bytes).expect("decodes"),
        manifest
    );
}

// ---------------------------------------------------------------------------
// What the builder refuses
// ---------------------------------------------------------------------------

#[test]
fn messages_this_feed_does_not_carry_are_refused() {
    let refused = |type_id| EncodeError::NotCarriedByFeed {
        feed: "perp-stats",
        type_id,
    };

    // The book feeds' payloads, which the specification leaves out so a
    // misrouted datagram is refused rather than decoded.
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
    let liquidation = dz_edge_tob::Liquidation {
        instrument_id: 1,
        source_id: 2,
        flags: dz_edge_tob::LiquidationFlags::new(dz_edge_tob::LiquidatedSide::Long, false),
        method: dz_edge_tob::LiquidationMethod::MARKET,
        trade_id: 6,
        mark_price: 10_000_250,
        liquidated_user: [0; dz_edge_tob::LIQUIDATED_USER_LEN],
    };
    assert_eq!(mktdata.push(&liquidation), Err(refused(0x08)));
    assert!(mktdata.is_empty());

    // On refdata, the definition this feed carries pushes and the strike its
    // table does not list does not.
    let mut refdata = builder(PortRole::Refdata);
    refdata
        .push(&definition())
        .expect("this feed carries InstrumentDefinition");
    let strike = dz_edge_refdata::StrikeInterval::pending(1, 2, -4);
    assert_eq!(refdata.push(&strike), Err(refused(0x09)));
}

#[test]
fn another_feeds_magic_refuses_this_feeds_datagram() {
    // What a misrouted datagram meets: a perp-stats datagram read as
    // order-intent, the one other feed whose 0x30 is 124 bytes. The walk never
    // runs, so no PerpStats is ever read as an OrderNew.
    let mut b = builder(PortRole::Mktdata);
    b.push(&perp_stats(1)).expect("one message");
    let out = b.finish(1).expect("a datagram");
    assert_eq!(
        Datagram::decode(&out, MAGIC_ORDER_INTENT).err(),
        Some(DecodeError::MagicMismatch {
            expected: MAGIC_ORDER_INTENT,
            found: MAGIC_PERP_STATS,
        })
    );
}
