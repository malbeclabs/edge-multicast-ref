//! Market-by-order as a runtime feed: where order events and trades go.
//!
//! A shard carries top-of-book and one depth feed. When that depth feed is
//! market-by-order, the order events go to it and nowhere else, and a trade
//! goes to both of the shard's feeds as one lowered value, with its
//! liquidation beside it in one datagram on each.

mod harness;

#[path = "../examples/loopback/document.rs"]
mod loopback;

use std::time::Duration;

use dz_adapter_core::{
    Adapter, Aggressor, Event, EventSink, LiquidatedSide, Liquidation, LiquidationMethod,
    ListingSink, ParseError, Payload, Scalar, Strike, StrikeBound, TradeFlags,
};
use dz_edge_mbo::{OrderAdd, OrderCancel, OrderExecute, OrderReduce, ReduceFlags};
use dz_edge_refdata::InstrumentDefinition;
use harness::{
    harness_both, harness_with_orders, order_add, order_cancel, order_execute, order_reduce, quote,
    spec, Arrive as _, FakeAdapter,
};

const TYPE_DEFINITION: u8 = 0x02;
const TYPE_QUOTE: u8 = 0x03;
const TYPE_TRADE: u8 = 0x04;
const TYPE_LIQUIDATION: u8 = 0x08;
const TYPE_STRIKE: u8 = 0x09;
const TYPE_ORDER_ADD: u8 = 0x10;
const TYPE_ORDER_CANCEL: u8 = 0x11;
const TYPE_ORDER_EXECUTE: u8 = 0x12;
const TYPE_ORDER_REDUCE: u8 = 0x15;

/// The trade the execute belongs to, with a cumulative volume and a
/// liquidation, so every field a second lowering could get wrong is stated.
fn liquidating_trade(instrument: dz_adapter_core::InstrumentRef) -> Event<'static> {
    Event::Trade {
        instrument,
        source_ts_ns: 5,
        px: Scalar::text("100.25"),
        qty: Scalar::text("0.500"),
        aggressor: Aggressor::Sell,
        trade_id: Some(987_654),
        cumulative_volume: Some(Scalar::text("1250.000")),
        flags: TradeFlags::NONE,
        liquidation: Some(Liquidation {
            liquidated: LiquidatedSide::Long,
            adl: false,
            method: LiquidationMethod::Market,
            mark_px: Some(Scalar::text("100.20")),
            user: None,
        }),
    }
}

/// Top-of-book and market-by-order from one adapter on one shard: each
/// feed's own messages on its own channel, and the trade and its
/// liquidation byte for byte the same on both.
///
/// **The revert:** lower the trade a second time for the depth feed, with
/// `cumulative_volume: None`. The two trades differ.
#[test]
fn top_of_book_and_market_by_order_from_one_adapter_share_one_trade_value() {
    let mut h = harness_with_orders();
    let mut adapter = FakeAdapter::new(&["A-B"]);
    h.publisher.poll_listings(&mut adapter);
    let instrument = adapter.handles()[0];

    h.publisher.arrive(quote(instrument, 1));
    h.publisher.arrive(order_add(instrument, 101, 2));
    h.publisher.arrive(order_add(instrument, 102, 3));
    h.publisher.arrive(quote(instrument, 4));
    h.publisher.arrive(order_execute(instrument, 101, 5));
    h.publisher.arrive(liquidating_trade(instrument));
    h.publisher.arrive(order_cancel(instrument, 102, 6));

    let tob = h.tob.as_ref().expect("a top-of-book feed");
    let mbo = h.mbo.as_ref().expect("a market-by-order feed");
    assert_eq!(
        tob.mktdata.type_ids(),
        [TYPE_QUOTE, TYPE_QUOTE, TYPE_TRADE, TYPE_LIQUIDATION]
    );
    assert_eq!(
        mbo.mktdata.type_ids(),
        [
            TYPE_ORDER_ADD,
            TYPE_ORDER_ADD,
            TYPE_ORDER_EXECUTE,
            TYPE_TRADE,
            TYPE_LIQUIDATION,
            TYPE_ORDER_CANCEL
        ]
    );

    // The trade and the liquidation share a datagram on the order feed, the
    // liquidation right after its trade.
    let shared = mbo
        .mktdata
        .datagram_type_ids()
        .into_iter()
        .find(|ids| ids.contains(&TYPE_TRADE))
        .expect("the trade went out");
    let at = shared
        .iter()
        .position(|id| *id == TYPE_TRADE)
        .expect("found");
    assert_eq!(shared.get(at + 1), Some(&TYPE_LIQUIDATION), "{shared:?}");

    // One value on both feeds.
    let bytes = |messages: Vec<(u8, Vec<u8>)>, type_id: u8| {
        messages
            .into_iter()
            .find(|(id, _)| *id == type_id)
            .map(|(_, bytes)| bytes)
            .expect("present")
    };
    assert_eq!(
        bytes(tob.mktdata.messages(), TYPE_TRADE),
        bytes(mbo.mktdata.messages(), TYPE_TRADE),
        "the two feeds carry different trades"
    );
    assert_eq!(
        bytes(tob.mktdata.messages(), TYPE_LIQUIDATION),
        bytes(mbo.mktdata.messages(), TYPE_LIQUIDATION),
        "the two feeds carry different liquidations"
    );

    // The order messages stamp the order feed's series, 1 to 4, and the trade
    // and its liquidation spend none of it.
    let seqs: Vec<u32> = mbo
        .mktdata
        .messages()
        .into_iter()
        .filter_map(|(id, bytes)| match id {
            TYPE_ORDER_ADD => Some(OrderAdd::decode(&bytes).expect("an add").per_instrument_seq),
            TYPE_ORDER_CANCEL => Some(
                OrderCancel::decode(&bytes)
                    .expect("a cancel")
                    .per_instrument_seq,
            ),
            TYPE_ORDER_EXECUTE => Some(
                OrderExecute::decode(&bytes)
                    .expect("an execute")
                    .per_instrument_seq,
            ),
            _ => None,
        })
        .collect();
    assert_eq!(seqs, [1, 2, 3, 4]);
}

/// A reduction goes out on the order feed as `0x15`, with the next number of
/// the order series, its new quantity at the instrument's exponent and the
/// venue's position-lost bit; and only there, not on top-of-book.
///
/// **The revert:** route `Event::OrderReduce` to the wildcard. It is counted
/// unroutable, nothing goes out, and the cancel after it takes number 2.
#[test]
fn a_reduction_goes_out_on_the_order_feed_with_the_next_number() {
    let mut h = harness_with_orders();
    let mut adapter = FakeAdapter::new(&["A-B"]);
    h.publisher.poll_listings(&mut adapter);
    let instrument = adapter.handles()[0];

    h.publisher.arrive(order_add(instrument, 101, 1));
    h.publisher
        .arrive(order_reduce(instrument, 101, 2, "1.500", true));
    h.publisher
        .arrive(order_reduce(instrument, 101, 3, "1.250", false));
    h.publisher.arrive(order_cancel(instrument, 101, 4));

    assert_eq!(h.publisher.unroutable(), 0);
    let mbo = h.mbo.as_ref().expect("a market-by-order feed");
    assert_eq!(
        mbo.mktdata.type_ids(),
        [
            TYPE_ORDER_ADD,
            TYPE_ORDER_REDUCE,
            TYPE_ORDER_REDUCE,
            TYPE_ORDER_CANCEL
        ]
    );
    let tob = h.tob.as_ref().expect("a top-of-book feed");
    assert!(
        !tob.mktdata.type_ids().contains(&TYPE_ORDER_REDUCE),
        "a reduction reached top-of-book"
    );

    let messages = mbo.mktdata.messages();
    let added = OrderAdd::decode(&messages[0].1).expect("an add");
    let lost = OrderReduce::decode(&messages[1].1).expect("a reduction");
    let kept = OrderReduce::decode(&messages[2].1).expect("a reduction");
    let cancelled = OrderCancel::decode(&messages[3].1).expect("a cancel");
    assert_eq!(
        [
            added.per_instrument_seq,
            lost.per_instrument_seq,
            kept.per_instrument_seq,
            cancelled.per_instrument_seq
        ],
        [1, 2, 3, 4]
    );
    assert_eq!(lost.order_id, 101);
    assert_eq!(lost.timestamp_ns, 2);
    assert_eq!(lost.instrument_id, added.instrument_id);
    assert_eq!(lost.source_id, added.source_id);
    assert_eq!(lost.reduce_flags, ReduceFlags::POSITION_LOST);
    assert_eq!(kept.reduce_flags, ReduceFlags::NONE);
    // The add's 2.500 rests at the same exponent as these: each reduction
    // states what remains, below the one before.
    assert!(added.qty_raw > lost.new_qty_raw && lost.new_qty_raw > kept.new_qty_raw);
    assert_eq!(added.qty_raw * 3 / 5, lost.new_qty_raw, "1.500 of 2.500");
    assert_eq!(added.qty_raw / 2, kept.new_qty_raw, "1.250 of 2.500");

    // Counted and timed as reductions, not as any other order message.
    let exposition = h.publisher.metrics().render();
    let value = |family: &str| {
        exposition
            .lines()
            .find(|line| {
                line.starts_with(family)
                    && line.contains("message_type=\"order_reduce\"")
                    && !line.contains(",le=")
            })
            .and_then(|line| line.rsplit(' ').next())
            .map(str::to_owned)
    };
    assert_eq!(
        value("dz_publisher_egress_messages_total").as_deref(),
        Some("2"),
        "{exposition}"
    );
    assert_eq!(
        value("dz_publisher_encode_duration_seconds_count").as_deref(),
        Some("2"),
        "{exposition}"
    );
}

/// An order event on a shard with no market-by-order feed is counted as
/// unroutable, and spends no number of the order feed's series.
///
/// **The revert:** lower before the routing check. The series reads 1 for an
/// event that never reached a wire.
#[test]
fn an_order_event_on_a_shard_with_no_order_feed_is_unroutable_and_spends_nothing() {
    let mut h = harness_both();
    let mut adapter = FakeAdapter::new(&["A-B"]);
    h.publisher.poll_listings(&mut adapter);
    let instrument = adapter.handles()[0];

    h.publisher.arrive(order_add(instrument, 101, 1));
    h.publisher
        .arrive(order_reduce(instrument, 101, 2, "1.000", false));

    assert_eq!(h.publisher.unroutable(), 2);
    assert_eq!(
        h.publisher
            .order_lowering_mut()
            .sequence_mut()
            .last(instrument),
        0,
        "a number was spent on an order no feed carries"
    );
    let mbp = h.mbp.as_ref().expect("a market-by-price feed");
    assert!(
        !mbp.mktdata.type_ids().contains(&TYPE_ORDER_ADD),
        "an order message reached the market-by-price feed"
    );
}

/// One instrument that pays on a strike the venue has fixed, and one that
/// pays on none.
struct Struck;

impl Adapter for Struck {
    fn message_types(&self) -> &[&'static str] {
        &[]
    }

    fn poll_listings(&mut self, out: &mut dyn ListingSink) {
        if let Some(handle) = out.list(&spec("WINDOW")) {
            out.strike(
                handle,
                &Strike::Fixed {
                    lower: Some(StrikeBound::inclusive(Scalar::text("82506.23"))),
                    upper: None,
                    fixing_time_ns: None,
                },
            );
        }
        out.list(&spec("PLAIN"));
    }

    fn on_payload(
        &mut self,
        _payload: &Payload<'_>,
        _out: &mut dyn EventSink,
    ) -> Result<(), ParseError> {
        Ok(())
    }
}

/// The symbols of every definition on a refdata port, in order.
fn defined(recorder: &harness::Recorder) -> Vec<String> {
    recorder
        .messages()
        .into_iter()
        .filter(|(type_id, _)| *type_id == TYPE_DEFINITION)
        .map(|(_, bytes)| {
            let definition = InstrumentDefinition::decode(&bytes, 3).expect("composed");
            String::from_utf8_lossy(&definition.symbol)
                .trim_end_matches('\0')
                .to_owned()
        })
        .collect()
}

/// Market-by-order does not carry `0x09`, so an instrument with a strike has
/// its definition sent alone there, while top-of-book sends the pair.
///
/// **The revert:** always push the pair. Market-by-order's refdata holds no
/// definition for the instrument with a strike, and the egress counts the
/// refused pair as not carried.
#[test]
fn a_definition_with_a_strike_goes_out_alone_on_market_by_order() {
    let mut h = harness_with_orders();
    let mut adapter = Struck;
    h.publisher.poll_listings(&mut adapter);
    // One lap of the definition cycle.
    for _ in 0..30 {
        h.clock.advance(Duration::from_secs(1));
        let _ = h.publisher.tick();
    }

    let tob = &h.tob.as_ref().expect("top-of-book").refdata;
    let mbo = &h.mbo.as_ref().expect("market-by-order").refdata;
    for symbol in ["WINDOW", "PLAIN"] {
        assert!(
            defined(mbo).iter().any(|defined| defined == symbol),
            "market-by-order has no definition of {symbol}"
        );
    }
    assert!(
        !mbo.type_ids().contains(&TYPE_STRIKE),
        "market-by-order carries no strike"
    );
    assert!(
        tob.type_ids().contains(&TYPE_STRIKE),
        "top-of-book still sends the pair"
    );
}

/// The loopback example's second form, over its own composition with
/// recording sinks: one adapter, one shard, top-of-book and market-by-order,
/// each with its own messages, the trade on both, and the batch boundary and
/// the order snapshot on the order feed.
///
/// **The revert:** omit the market-by-order block from the example's
/// document. No `0x10` is published.
#[test]
fn the_loopback_example_publishes_both_feeds_from_one_adapter() {
    let feeds = loopback::feeds(
        loopback::Form::WithOrders,
        loopback::Destinations {
            group: harness::GROUP,
            mktdata_port: harness::MKTDATA_PORT,
            refdata_port: harness::REFDATA_PORT,
            order_mktdata_port: harness::DEPTH_MKTDATA_PORT,
            order_refdata_port: harness::DEPTH_REFDATA_PORT,
            order_snapshot_port: harness::DEPTH_SNAPSHOT_PORT,
            intent_mktdata_port: harness::INTENT_MKTDATA_PORT,
            intent_refdata_port: harness::INTENT_REFDATA_PORT,
            perp_stats_mktdata_port: harness::PERP_STATS_MKTDATA_PORT,
            perp_stats_refdata_port: harness::PERP_STATS_REFDATA_PORT,
        },
    );
    let mut h = harness::harness_of(&feeds);
    let mut adapter = loopback::Fixture::new(loopback::Form::WithOrders);
    h.publisher.poll_listings(&mut adapter);
    let payload = Payload {
        bytes: b"go",
        recv_ts_ns: 0,
        connection: dz_adapter_core::ConnectionId::new("fixture"),
    };
    adapter
        .on_payload(&payload, &mut h.publisher)
        .expect("the fixture parses anything");
    h.publisher.drained();
    let instrument = adapter.handle().expect("admitted");
    let captured = h
        .publisher
        .snapshot(&adapter, instrument)
        .expect("the fixture holds an order book");
    assert_eq!(captured.count, 1);

    let tob = h.tob.as_ref().expect("a top-of-book feed");
    assert_eq!(tob.mktdata.type_ids(), [TYPE_QUOTE, TYPE_QUOTE, TYPE_TRADE]);
    let mbo = h.mbo.as_ref().expect("the example's market-by-order block");
    assert_eq!(
        mbo.mktdata.type_ids(),
        [
            TYPE_ORDER_ADD,
            TYPE_ORDER_ADD,
            TYPE_ORDER_ADD,
            TYPE_ORDER_EXECUTE,
            TYPE_TRADE,
            TYPE_ORDER_CANCEL,
            0x13
        ]
    );
    assert_eq!(
        mbo.snapshot.as_ref().expect("a snapshot port").type_ids(),
        [0x20, 0x21, 0x22]
    );
}

/// An order delta past its instrument's last `Per-Instrument Seq` ends the
/// market-by-order channel at once and the process at the next tick, through
/// the consistency guard. Nothing more leaves on that channel, on any port
/// role, its teardown included. Top-of-book on the same shard goes on until
/// the teardown, which is its own channel.
///
/// **The revert:** count the exhausted delta as a lowering refusal and carry
/// on. The tick returns `None`, and the trade and the boundary after it go
/// out on the order feed.
#[test]
fn an_exhausted_order_sequence_ends_the_channel_and_the_process() {
    use dz_publisher_runtime::{Exit, Inconsistency};

    let mut h = harness_with_orders();
    let mut adapter = FakeAdapter::new(&["A-B"]);
    h.publisher.poll_listings(&mut adapter);
    let instrument = adapter.handles()[0];
    h.publisher
        .order_lowering_mut()
        .sequence_mut()
        .set_last(instrument, u32::MAX - 1);

    h.publisher.arrive(order_add(instrument, 101, 1));
    let mbo = h.mbo.clone().expect("a market-by-order feed");
    let tob = h.tob.clone().expect("a top-of-book feed");
    let refdata_before = mbo.refdata.len();

    h.publisher.event(order_add(instrument, 102, 2));
    h.publisher.event(order_cancel(instrument, 101, 3));
    h.publisher.event(liquidating_trade(instrument));
    h.publisher.batch_boundary(None, 6);
    h.publisher.drained();
    let exit = h.publisher.tick().expect("the guard ends the process");

    let messages = mbo.mktdata.messages();
    let last = OrderAdd::decode(&messages[0].1).expect("composed");
    assert_eq!((last.order_id, last.per_instrument_seq), (101, u32::MAX));
    assert_eq!(
        exit,
        Exit::ConsistencyGuard(Inconsistency::SequenceExhausted {
            channel_id: harness::depth_feed().channel_id,
            instrument_id: last.instrument_id,
        })
    );

    let _ = h.publisher.shut_down(exit);
    assert_eq!(
        mbo.mktdata.type_ids(),
        [TYPE_ORDER_ADD],
        "a message left the order feed's mktdata after its series ran out"
    );
    assert_eq!(
        mbo.refdata.len(),
        refdata_before,
        "a datagram left the order feed's refdata after its series ran out"
    );
    assert!(mbo
        .snapshot
        .as_ref()
        .expect("a snapshot port")
        .type_ids()
        .is_empty());
    let tob_type_ids = tob.mktdata.type_ids();
    assert!(tob_type_ids.contains(&TYPE_TRADE), "{tob_type_ids:?}");
    assert_eq!(
        tob_type_ids.last(),
        Some(&0x06),
        "top-of-book is its own channel and ends at the teardown"
    );
}
