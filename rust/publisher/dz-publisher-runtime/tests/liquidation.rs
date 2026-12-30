//! A trade and its liquidation on the send path: one datagram, never divided.
//!
//! The specification puts a `Liquidation` in the datagram of the `Trade` it
//! annotates. Two pushes cannot hold that on a packing feed: the second can
//! meet a full datagram after the first went in, and the flush that follows
//! divides the pair. So the send path pushes the two as a pair.

mod harness;

use std::sync::Arc;

use dz_adapter_core::{Event, InstrumentRef, Scalar};
use dz_edge_core::{AppMessage, Datagram, PortRole, ResetCount, DATAGRAM_HEADER_SIZE};
use dz_edge_mbp::{LevelUpdate, MarketByPrice, MAGIC_MBP};
use dz_edge_tob::{
    LiquidatedSide, Liquidation, LiquidationFlags, LiquidationMethod, Quote, TopOfBook, Trade,
    MAGIC_TOB,
};
use dz_publisher_metrics::{ChannelLabels, PublisherMetrics, PublisherMetricsConfig};
use dz_publisher_runtime::config::EmittedFeed;
use dz_publisher_runtime::FeedPipeline;
use harness::{depth_feed, feed, harness_both, Arrive, FakeAdapter, FeedRecorders};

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
            shard: feed.shard.as_str(),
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

// ---------------------------------------------------------------------------
// Through the publisher: the trade branch lowers the pair and routes it
// ---------------------------------------------------------------------------

/// `harness::trade` with the liquidation the caller states.
fn liquidation_trade(
    instrument: InstrumentRef,
    liquidation: dz_adapter_core::Liquidation<'static>,
) -> Event<'static> {
    match harness::trade(instrument, 77) {
        Event::Trade {
            instrument,
            source_ts_ns,
            px,
            qty,
            aggressor,
            trade_id,
            cumulative_volume,
            flags,
            ..
        } => Event::Trade {
            instrument,
            source_ts_ns,
            px,
            qty,
            aggressor,
            trade_id,
            cumulative_volume,
            flags,
            liquidation: Some(liquidation),
        },
        _ => unreachable!("harness::trade builds a trade"),
    }
}

/// A liquidation every field of which the harness's instrument can state: two
/// decimals of mark price.
fn stated(mark_px: &'static str) -> dz_adapter_core::Liquidation<'static> {
    dz_adapter_core::Liquidation {
        liquidated: dz_adapter_core::LiquidatedSide::Short,
        adl: false,
        method: dz_adapter_core::LiquidationMethod::Backstop,
        mark_px: Some(Scalar::text(mark_px)),
        user: Some([0x11; 20]),
    }
}

/// A publisher emitting both feeds on one shard, with one instrument listed.
fn both() -> (harness::Harness, InstrumentRef) {
    let mut h = harness_both();
    let mut adapter = FakeAdapter::new(&["A-B"]);
    h.publisher.poll_listings(&mut adapter);
    let instrument = adapter.handles()[0];
    (h, instrument)
}

/// The two feeds' mktdata recorders, with each feed's magic.
fn feeds(h: &harness::Harness) -> [(&'static str, &harness::Recorder, u16); 2] {
    [
        (
            "top-of-book",
            &h.tob.as_ref().expect("top-of-book").mktdata,
            MAGIC_TOB,
        ),
        (
            "market-by-price",
            &h.mbp.as_ref().expect("market-by-price").mktdata,
            MAGIC_MBP,
        ),
    ]
}

#[test]
fn a_liquidation_that_cannot_be_stated_leaves_its_trade_on_the_wire() {
    let (mut h, instrument) = both();
    // Three decimals of mark price at an exponent of -2.
    h.publisher
        .arrive(liquidation_trade(instrument, stated("100.251")));

    for (name, recorder, _) in feeds(&h) {
        let ids = recorder.type_ids();
        assert!(ids.contains(&Trade::TYPE_ID), "{name}: the trade was sent");
        assert!(
            !ids.contains(&Liquidation::TYPE_ID),
            "{name}: no liquidation the lowering refused"
        );
    }
    assert_eq!(h.publisher.refusals().too_precise, 1);
    assert_eq!(h.publisher.refusals().total(), 1);
}

#[test]
fn a_refused_liquidation_is_counted_apart_and_names_its_instrument_once() {
    // The refusal series counts a refused liquidation beside a refused trade,
    // and only one of the two lost its trade. The count and the instrument
    // are what the runtime's lines say that with.
    let (mut h, instrument) = both();

    // A trade refused outright takes its liquidation with it, and is not a
    // liquidation refused while its trade went out.
    h.publisher.arrive(with_price(
        liquidation_trade(instrument, stated("100.251")),
        "100.505",
    ));
    assert_eq!(h.publisher.liquidations_refused(), 0);
    assert!(h.publisher.take_refused_liquidations().is_empty());

    for _ in 0..2 {
        h.publisher
            .arrive(liquidation_trade(instrument, stated("100.251")));
    }
    assert_eq!(h.publisher.liquidations_refused(), 2);
    assert_eq!(h.publisher.refusals().total(), 3, "all three in the series");

    let named = h.publisher.take_refused_liquidations();
    assert_eq!(named.len(), 1, "once for the instrument, not per trade");
    assert_eq!(named[0].0, instrument);
    assert_eq!(named[0].1.reason(), "too_precise");
    assert_eq!(named[0].1.field(), Some("mark_price"));
    assert!(
        h.publisher.take_refused_liquidations().is_empty(),
        "nothing is handed out twice"
    );
}

/// `event`, a trade, at another price.
fn with_price(event: Event<'static>, px: &'static str) -> Event<'static> {
    match event {
        Event::Trade {
            instrument,
            source_ts_ns,
            qty,
            aggressor,
            trade_id,
            cumulative_volume,
            flags,
            liquidation,
            ..
        } => Event::Trade {
            instrument,
            source_ts_ns,
            px: Scalar::text(px),
            qty,
            aggressor,
            trade_id,
            cumulative_volume,
            flags,
            liquidation,
        },
        _ => unreachable!("a trade"),
    }
}

#[test]
fn the_pair_is_identical_on_both_feeds_of_a_shard() {
    let (mut h, instrument) = both();
    h.publisher
        .arrive(liquidation_trade(instrument, stated("100.25")));

    let mut pairs = Vec::new();
    for (name, recorder, magic) in feeds(&h) {
        let with_pair: Vec<Vec<(u8, Vec<u8>)>> = recorder
            .datagrams()
            .iter()
            .map(|datagram| {
                Datagram::decode(datagram, magic)
                    .expect("composed")
                    .messages()
                    .map(|m| (m.type_id, m.bytes.to_vec()))
                    .collect::<Vec<_>>()
            })
            .filter(|messages| messages.iter().any(|(id, _)| *id == Liquidation::TYPE_ID))
            .collect();
        assert_eq!(with_pair.len(), 1, "{name}: one datagram holds the pair");
        let messages = &with_pair[0];
        assert_eq!(messages.len(), 2, "{name}: and nothing else");
        assert_eq!(messages[0].0, Trade::TYPE_ID, "{name}: Trade first");
        let trade = Trade::decode(&messages[0].1).expect("decodes");
        let liquidation = Liquidation::decode(&messages[1].1).expect("decodes");
        assert!(liquidation.annotates(&trade), "{name}: joined on Trade ID");
        assert_eq!(liquidation.trade_id, 987_654);
        assert_eq!(liquidation.mark_price, 10_025);
        pairs.push((messages[0].1.clone(), messages[1].1.clone()));
    }
    assert_eq!(
        pairs[0], pairs[1],
        "one liquidation, the same bytes on both feeds"
    );
    assert_eq!(h.publisher.refusals().total(), 0);
}

#[test]
fn a_refused_trade_counts_one_refusal() {
    // A trade whose own price cannot be stated takes its liquidation with it,
    // and counts once: the liquidation is never lowered, so its own too-precise
    // mark price is never counted.
    let (mut h, instrument) = both();
    let event = match liquidation_trade(instrument, stated("100.251")) {
        Event::Trade {
            instrument,
            source_ts_ns,
            qty,
            aggressor,
            trade_id,
            cumulative_volume,
            flags,
            liquidation,
            ..
        } => Event::Trade {
            instrument,
            source_ts_ns,
            px: Scalar::text("100.505"),
            qty,
            aggressor,
            trade_id,
            cumulative_volume,
            flags,
            liquidation,
        },
        _ => unreachable!(),
    };
    h.publisher.arrive(event);

    for (name, recorder, _) in feeds(&h) {
        let ids = recorder.type_ids();
        assert!(!ids.contains(&Trade::TYPE_ID), "{name}: no trade");
        assert!(
            !ids.contains(&Liquidation::TYPE_ID),
            "{name}: no liquidation"
        );
    }
    assert_eq!(h.publisher.refusals().too_precise, 1);
    assert_eq!(h.publisher.refusals().total(), 1);
}

/// The mktdata datagrams `harness::trade` produced on each feed at `ed208af`,
/// before `Event::Trade` had a liquidation: captured there by running the
/// publisher over this harness, and pinned here byte for byte.
const PLAIN_TRADE_ON_TOP_OF_BOOK: &str = "5a440303000000000000000000002a36fe9c971701024c000434000001000000290001004d000000000000004227000000000000ee0200000000000006120f00000000000000000000000000";
const PLAIN_TRADE_ON_MARKET_BY_PRICE: &str = "42440304000000000000000000002a36fe9c971701054c000434000001000000290001004d000000000000004227000000000000ee0200000000000006120f00000000000000000000000000";

#[test]
fn a_trade_that_is_not_a_liquidation_produces_todays_bytes() {
    let (mut h, instrument) = both();
    h.publisher.arrive(harness::trade(instrument, 77));

    let hex = |recorder: &harness::Recorder| -> Vec<String> {
        recorder
            .datagrams()
            .iter()
            .map(|datagram| datagram.iter().map(|b| format!("{b:02x}")).collect())
            .collect()
    };
    let [(_, tob, _), (_, mbp, _)] = feeds(&h);
    assert_eq!(hex(tob), [PLAIN_TRADE_ON_TOP_OF_BOOK]);
    assert_eq!(hex(mbp), [PLAIN_TRADE_ON_MARKET_BY_PRICE]);
}
