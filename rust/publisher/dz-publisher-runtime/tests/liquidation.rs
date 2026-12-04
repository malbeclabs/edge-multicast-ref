//! A trade and its liquidation on the send path: one datagram, never divided.
//!
//! The specification puts a `Liquidation` in the datagram of the `Trade` it
//! annotates. Two pushes cannot hold that on a packing feed: the second can
//! meet a full datagram after the first went in, and the flush that follows
//! divides the pair. So the send path pushes the two as a pair.

mod harness;

use std::sync::Arc;

use dz_edge_core::{AppMessage, Datagram, PortRole, ResetCount, DATAGRAM_HEADER_SIZE};
use dz_edge_mbp::{LevelUpdate, MarketByPrice, MAGIC_MBP};
use dz_edge_tob::{
    LiquidatedSide, Liquidation, LiquidationFlags, LiquidationMethod, Quote, TopOfBook, Trade,
    MAGIC_TOB,
};
use dz_publisher_metrics::{ChannelLabels, PublisherMetrics, PublisherMetricsConfig};
use dz_publisher_runtime::config::EmittedFeed;
use dz_publisher_runtime::FeedPipeline;
use harness::{depth_feed, feed, FeedRecorders};

/// One feed's send path over the harness's recording ports, outside a
/// publisher, so the pair can be handed to it directly.
fn pipeline<F: EmittedFeed>(
    feed: &dz_publisher_runtime::Feed,
    magic: u16,
) -> (FeedPipeline<F>, FeedRecorders) {
    let metrics = Arc::new(PublisherMetrics::new(&PublisherMetricsConfig {
        venue: "a-venue",
        source_ids: &[feed.source_id.get()],
        port_roles: &[PortRole::Mktdata, PortRole::Refdata, PortRole::Snapshot],
        connections: &[],
        channels: &[ChannelLabels {
            source_id: feed.source_id.get(),
            feed: feed.spec.as_str(),
            channel_id: feed.channel_id,
        }],
        ingress_message_types: &[],
    }));
    let (ports, recorders) = harness::ports(feed, &metrics, magic);
    (
        FeedPipeline::new(feed, metrics, ResetCount(1), ports),
        recorders,
    )
}

fn level(seq: u32) -> LevelUpdate {
    LevelUpdate {
        instrument_id: 1,
        source_id: 41,
        side: 0,
        action: 0,
        per_instrument_seq: seq,
        price_raw: 10_000 + i64::from(seq),
        qty_raw: 5,
        timestamp_ns: 1,
        order_count: 0,
        level_index: u16::MAX,
        update_reason: 0,
        level_flags: 0,
    }
}

fn trade() -> Trade {
    Trade {
        instrument_id: 1,
        source_id: 41,
        aggressor_side: 2,
        trade_flags: 0,
        source_timestamp_ns: 2,
        trade_price: 10_000,
        trade_qty: 3,
        trade_id: 77,
        cumulative_volume: 0,
    }
}

fn liquidation() -> Liquidation {
    Liquidation {
        instrument_id: 1,
        source_id: 41,
        flags: LiquidationFlags::new(LiquidatedSide::Long, false),
        method: LiquidationMethod::MARKET,
        trade_id: 77,
        mark_price: 10_001,
        liquidated_user: [4; 20],
    }
}

/// Each datagram's Type IDs, in order.
fn datagrams(recorder: &harness::Recorder, magic: u16) -> Vec<Vec<u8>> {
    recorder
        .datagrams()
        .iter()
        .map(|datagram| {
            Datagram::decode(datagram, magic)
                .expect("composed")
                .messages()
                .map(|message| message.type_id)
                .collect()
        })
        .collect()
}

#[test]
fn a_trade_and_its_liquidation_never_divide_at_a_datagram_boundary() {
    let (mut mbp, recorders) = pipeline::<MarketByPrice>(&depth_feed(), MAGIC_MBP);

    // Pack levels until the open datagram has room for a Trade (52) and not
    // for the pair (100).
    let room = dz_edge_core::MAX_DATAGRAM_SIZE - DATAGRAM_HEADER_SIZE;
    let levels = (room - Trade::SIZE) / LevelUpdate::SIZE;
    let left = room - levels * LevelUpdate::SIZE;
    assert!(
        (Trade::SIZE..Trade::SIZE + Liquidation::SIZE).contains(&left),
        "the setup leaves {left} bytes, room for the Trade alone"
    );
    for seq in 1..=levels as u32 {
        mbp.send_level(&level(seq), 0, 1).expect("packs");
    }
    assert_eq!(recorders.mktdata.len(), 0, "the levels are still packed");

    mbp.send_trade(&trade(), Some(&liquidation()), 0, 1)
        .expect("the pair moves to the next datagram");
    mbp.flush_mktdata(0, 1).expect("flushes");

    let sent = datagrams(&recorders.mktdata, MAGIC_MBP);
    assert_eq!(sent.len(), 2);
    assert_eq!(
        sent[0].len(),
        levels,
        "the first datagram ends with the last level"
    );
    assert!(sent[0].iter().all(|&id| id == LevelUpdate::TYPE_ID));
    assert_eq!(
        sent[1],
        [Trade::TYPE_ID, Liquidation::TYPE_ID],
        "the second starts with the Trade, then its Liquidation"
    );
}

#[test]
fn on_inline_top_of_book_the_pair_is_its_own_datagram() {
    // Top-of-book sends each live message at once. The pair is pushed, then
    // flushed, so it leaves as one datagram of two messages and is never
    // divided by a flush between them.
    let (mut tob, recorders) = pipeline::<TopOfBook>(&feed(), MAGIC_TOB);
    let quote = Quote {
        instrument_id: 1,
        source_id: 41,
        update_flags: dz_edge_tob::QUOTE_BID_UPDATED,
        source_timestamp_ns: 1,
        bid_price: 9_999,
        bid_qty: 1,
        ..Quote::default()
    };
    tob.send_quote(&quote, 0, 1).expect("sends");
    tob.send_trade(&trade(), Some(&liquidation()), 0, 1)
        .expect("sends");
    tob.send_trade(&trade(), None, 0, 1).expect("sends");

    assert_eq!(
        datagrams(&recorders.mktdata, MAGIC_TOB),
        [
            vec![Quote::TYPE_ID],
            vec![Trade::TYPE_ID, Liquidation::TYPE_ID],
            vec![Trade::TYPE_ID],
        ]
    );
}
