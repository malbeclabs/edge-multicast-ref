//! The messages of this feed inside a real datagram.
//!
//! `wire_layout.rs` tests one message alone. A `Liquidation` is read against
//! its `Trade`, and the specification puts the two in one datagram, so the
//! rule worth testing is about a datagram: a pair that does not fit leaves the
//! builder as it found it, and a pair that does walks back joined on
//! `Trade ID`.

use dz_edge_core::{
    AppMessage, ChannelSequence, Datagram, DatagramBuilder, EncodeError, PortRole, ResetCount,
};
use dz_edge_tob::{
    LiquidatedSide, Liquidation, LiquidationFlags, LiquidationMethod, Quote, TopOfBook, Trade,
    MAGIC_TOB, QUOTE_ASK_UPDATED, QUOTE_BID_UPDATED,
};

const MTU: u16 = 1232;

fn builder() -> DatagramBuilder<TopOfBook> {
    DatagramBuilder::<TopOfBook>::new(
        ChannelSequence::new(3, ResetCount(0)),
        PortRole::Mktdata,
        MTU,
    )
}

fn quote() -> Quote {
    Quote {
        instrument_id: 1,
        source_id: 2,
        update_flags: QUOTE_BID_UPDATED | QUOTE_ASK_UPDATED,
        source_timestamp_ns: 1_700_000_000_000_000_000,
        bid_price: 9_999_500,
        bid_qty: 12_500,
        ask_price: 10_000_500,
        ask_qty: 7_250,
        bid_source_count: 0,
        ask_source_count: 0,
        venue_update_id: 0,
    }
}

fn trade() -> Trade {
    Trade {
        instrument_id: 1,
        source_id: 2,
        aggressor_side: 2,
        trade_flags: 0,
        source_timestamp_ns: 1_700_000_000_000_000_001,
        trade_price: 10_000_000,
        trade_qty: 500,
        trade_id: 987_654_321,
        cumulative_volume: 0,
    }
}

fn liquidation() -> Liquidation {
    Liquidation {
        instrument_id: 1,
        source_id: 2,
        flags: LiquidationFlags::new(LiquidatedSide::Long, false),
        method: LiquidationMethod::MARKET,
        trade_id: 987_654_321,
        mark_price: 10_000_250,
        liquidated_user: [0xAB; 20],
    }
}

#[test]
fn a_trade_and_its_liquidation_go_into_one_datagram_or_neither() {
    // Fill with quotes until the open datagram has room for a Trade (52) and
    // not for the pair (100).
    let mut full = builder();
    let mut quotes = 0;
    while full.remaining() >= Trade::SIZE + Liquidation::SIZE {
        full.push(&quote())
            .expect("a quote fits while the pair does");
        quotes += 1;
    }
    assert!(
        full.remaining() >= Trade::SIZE,
        "the setup leaves room for the Trade alone, {} bytes",
        full.remaining()
    );

    let before = full.remaining();
    assert!(matches!(
        full.push_pair(&trade(), &liquidation()),
        Err(EncodeError::DatagramFull { .. })
    ));
    assert_eq!(full.remaining(), before, "the Trade is taken back out");
    let out = full.finish(1).expect("the quotes");
    let dg = Datagram::decode(&out, MAGIC_TOB).expect("a datagram this feed built");
    assert_eq!(usize::from(dg.header().msg_count), quotes);
    assert!(
        dg.messages().all(|m| m.type_id == Quote::TYPE_ID),
        "the full datagram holds its quotes and nothing of the pair"
    );

    // On a fresh datagram the pair goes in, Trade first.
    let mut fresh = builder();
    fresh
        .push_pair(&trade(), &liquidation())
        .expect("the pair fits an empty datagram");
    let out = fresh.finish(2).expect("the pair");
    let dg = Datagram::decode(&out, MAGIC_TOB).expect("a datagram this feed built");
    let msgs: Vec<_> = dg.messages().collect();
    assert_eq!(msgs.len(), 2);
    assert_eq!(msgs[0].type_id, Trade::TYPE_ID);
    assert_eq!(msgs[1].type_id, Liquidation::TYPE_ID);
    let walked_trade = Trade::decode(msgs[0].bytes).expect("decodes");
    let walked_liquidation = Liquidation::decode(msgs[1].bytes).expect("decodes");
    assert_eq!(walked_trade, trade());
    assert_eq!(walked_liquidation, liquidation());
    assert!(
        walked_liquidation.annotates(&walked_trade),
        "joined on Trade ID"
    );
}
