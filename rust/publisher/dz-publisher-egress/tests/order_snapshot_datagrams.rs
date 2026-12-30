//! An order snapshot through the egress: how many datagrams it takes, and
//! which port it may leave on.
//!
//! The runtime pushes a snapshot's begin, its orders and its end one message
//! at a time, and the egress decides every datagram boundary: a message that
//! does not fit sends the open datagram and starts the next. So the datagram
//! count of an order snapshot is this crate's behavior over the order feed's
//! real sizes, and is pinned here with the codec's own types rather than
//! fixtures of the same length.
//!
//! The counts are the design's table (Part 3, 3.3), worked from the
//! specification's sizes: 1,208 bytes of messages in a datagram, a 36-byte
//! begin, 44-byte orders and a 20-byte end.

mod common;

use std::sync::Arc;

use dz_edge_core::{EncodeError, Feed, PortRole, ResetCount};
use dz_edge_mbo::{
    Aggressor, BatchBoundary, CancelReason, ExecFlags, MarketByOrder, OrderAdd, OrderCancel,
    OrderExecute, OrderFlags, Side, SnapshotBegin, SnapshotEnd, SnapshotOrder,
};
use dz_publisher_egress::{ChannelEgress, EgressEndpoint, EgressError};
use dz_publisher_metrics::{
    ChannelLabels, EgressErrorReason, EgressMessageType, PublisherMetrics, PublisherMetricsConfig,
};

use common::{doc_source, sequence_number, FakeSink, OFF_MSG_COUNT};

const HEADER: usize = 24;
const CHANNEL_ID: u8 = 3;
const INSTRUMENT_ID: u32 = 41;
const SNAPSHOT_ID: u32 = 9;
const ANCHOR_SEQ: u64 = 120;

/// Message header flag bit 0, set on the snapshot port and cleared elsewhere.
/// Transcribed from the field table.
const FLAG_SNAPSHOT: u16 = 0x0001;

const TYPE_SNAPSHOT_BEGIN: u8 = 0x20;
const TYPE_SNAPSHOT_ORDER: u8 = 0x21;
const TYPE_SNAPSHOT_END: u8 = 0x22;

fn metrics() -> Arc<PublisherMetrics> {
    Arc::new(PublisherMetrics::new(&PublisherMetricsConfig {
        venue: "test-venue",
        source_ids: &[common::SOURCE_ID],
        port_roles: &[PortRole::Mktdata, PortRole::Snapshot],
        connections: &[],
        channels: &[ChannelLabels {
            source_id: common::SOURCE_ID,
            feed: MarketByOrder::NAME,
            channel_id: CHANNEL_ID,
            shard: "default",
        }],
        ingress_message_types: &[],
    }))
}

/// A market-by-order send path on `port_role`, at the mandated cap: `u16::MAX`
/// is clamped to 1,232 bytes, so the counts below are the largest datagram's.
fn egress(
    port_role: PortRole,
    metrics: &Arc<PublisherMetrics>,
) -> (ChannelEgress<MarketByOrder, FakeSink>, FakeSink) {
    let sink = FakeSink::new("sink");
    let mut egress = ChannelEgress::<MarketByOrder, _>::new(
        EgressEndpoint::new(port_role, doc_source(), 13_002),
        sink.clone(),
        Arc::clone(metrics),
        common::SOURCE_ID,
        ResetCount(1),
        u16::MAX,
    );
    assert!(egress.register(CHANNEL_ID));
    (egress, sink)
}

fn begin(total_orders: u32) -> SnapshotBegin {
    SnapshotBegin {
        instrument_id: INSTRUMENT_ID,
        anchor_seq: ANCHOR_SEQ,
        total_orders,
        snapshot_id: SNAPSHOT_ID,
        last_instrument_seq: 7,
        timestamp_ns: 1_700_000_000_000_000_000,
    }
}

fn order(index: u32) -> SnapshotOrder {
    SnapshotOrder {
        snapshot_id: SNAPSHOT_ID,
        order_id: u64::from(index) + 1,
        side: Side::ALL[index as usize % Side::ALL.len()],
        order_flags: OrderFlags::NONE,
        enter_timestamp_ns: 1_699_999_999_000_000_000 + u64::from(index),
        price_raw: 10_000 + i64::from(index),
        qty_raw: 5,
    }
}

const END: SnapshotEnd = SnapshotEnd {
    instrument_id: INSTRUMENT_ID,
    anchor_seq: ANCHOR_SEQ,
    snapshot_id: SNAPSHOT_ID,
};

/// Each message of a datagram as its Type ID and Flags, walked by each
/// message's own Length.
fn messages(datagram: &[u8]) -> Vec<(u8, u16)> {
    let mut out = Vec::new();
    let mut at = HEADER;
    while at < datagram.len() {
        out.push((
            datagram[at],
            u16::from_le_bytes([datagram[at + 2], datagram[at + 3]]),
        ));
        at += datagram[at + 1] as usize;
    }
    assert_eq!(at, datagram.len(), "the last message ends the datagram");
    assert_eq!(out.len(), datagram[OFF_MSG_COUNT] as usize);
    out
}

/// The datagrams one order snapshot of `orders` orders takes, pushed as the
/// runtime pushes it and flushed.
fn send_snapshot(orders: u32) -> Vec<Vec<u8>> {
    let metrics = metrics();
    let (mut egress, sink) = egress(PortRole::Snapshot, &metrics);
    egress
        .push(
            CHANNEL_ID,
            &begin(orders),
            EgressMessageType::SnapshotBegin,
            0,
        )
        .expect("a begin is sent on the snapshot port");
    for index in 0..orders {
        egress
            .push(
                CHANNEL_ID,
                &order(index),
                EgressMessageType::SnapshotOrder,
                0,
            )
            .expect("an order is sent on the snapshot port");
    }
    egress
        .push(CHANNEL_ID, &END, EgressMessageType::SnapshotEnd, 0)
        .expect("an end is sent on the snapshot port");
    egress.flush(CHANNEL_ID, 0).expect("the sink accepts");
    sink.accepted()
}

/// For each order count in the design's table, the datagrams the snapshot
/// takes, and in them the begin first, every order once and the end last,
/// each message flagged as a snapshot message.
///
/// 53 is the case that fills a datagram to the byte: the second holds 27
/// orders and the end, exactly 1,208 bytes.
///
/// **The revert:** clamp the builder's capacity to one byte under the cap, and
/// N = 53 takes 3 datagrams.
#[test]
fn an_order_snapshot_of_n_orders_fills_the_expected_datagrams() {
    for (orders, datagrams) in [(0, 1), (26, 1), (27, 2), (53, 2), (54, 3), (10_000, 371)] {
        let sent = send_snapshot(orders);
        assert_eq!(sent.len(), datagrams, "{orders} orders");

        let mut types = Vec::new();
        for (number, datagram) in sent.iter().enumerate() {
            assert!(datagram.len() <= 1232, "{orders} orders: over the cap");
            assert_eq!(
                sequence_number(datagram),
                number as u64,
                "{orders} orders: the snapshot series is gapless"
            );
            for (type_id, flags) in messages(datagram) {
                assert_eq!(
                    flags & FLAG_SNAPSHOT,
                    FLAG_SNAPSHOT,
                    "{orders} orders: Type ID {type_id:#04x} without the snapshot flag"
                );
                types.push(type_id);
            }
        }
        assert_eq!(types.first(), Some(&TYPE_SNAPSHOT_BEGIN), "{orders} orders");
        assert_eq!(types.last(), Some(&TYPE_SNAPSHOT_END), "{orders} orders");
        assert_eq!(
            types
                .iter()
                .filter(|&&type_id| type_id == TYPE_SNAPSHOT_ORDER)
                .count(),
            orders as usize,
            "{orders} orders: every order once"
        );
        assert_eq!(types.len(), orders as usize + 2, "{orders} orders");
    }
}

fn add() -> OrderAdd {
    OrderAdd {
        instrument_id: INSTRUMENT_ID,
        source_id: common::SOURCE_ID,
        side: Side::BID,
        order_flags: OrderFlags::NONE,
        per_instrument_seq: 1,
        order_id: 1,
        enter_timestamp_ns: 1_700_000_000_000_000_000,
        price_raw: 10_000,
        qty_raw: 5,
    }
}

/// The push was refused for its port role, under that reason.
fn assert_wrong_port_role(result: Result<(), EgressError>, role: &str, what: &str) {
    let error = result.expect_err(what);
    assert!(
        matches!(
            &error,
            EgressError::Refused {
                source: EncodeError::WrongPortRole { role: refused, .. }
            } if *refused == role
        ),
        "{what}: {error:?}"
    );
    assert_eq!(error.reason(), EgressErrorReason::WrongPortRole, "{what}");
}

/// The three snapshot messages are refused on mktdata, and the three order
/// deltas and the batch boundary on snapshot, each as a wrong port role. An
/// order add that does go out on mktdata carries flags 0.
///
/// No market-by-order code sets or reads the snapshot flag. It is the
/// builder's, from the port role, and this holds that the order feed's
/// messages take the same path as every other feed's.
///
/// **The revert:** set the snapshot flag on every role, and the order add on
/// mktdata carries flags 1.
#[test]
fn a_snapshot_message_on_mktdata_is_refused_and_a_delta_on_snapshot_too() {
    let metrics = metrics();
    let (mut mktdata, mktdata_sink) = egress(PortRole::Mktdata, &metrics);
    let (mut snapshot, snapshot_sink) = egress(PortRole::Snapshot, &metrics);

    assert_wrong_port_role(
        mktdata.push(CHANNEL_ID, &begin(0), EgressMessageType::SnapshotBegin, 0),
        "mktdata",
        "a snapshot begin on mktdata",
    );
    assert_wrong_port_role(
        mktdata.push(CHANNEL_ID, &order(0), EgressMessageType::SnapshotOrder, 0),
        "mktdata",
        "a snapshot order on mktdata",
    );
    assert_wrong_port_role(
        mktdata.push(CHANNEL_ID, &END, EgressMessageType::SnapshotEnd, 0),
        "mktdata",
        "a snapshot end on mktdata",
    );

    assert_wrong_port_role(
        snapshot.push(CHANNEL_ID, &add(), EgressMessageType::OrderAdd, 0),
        "snapshot",
        "an order add on snapshot",
    );
    let cancel = OrderCancel {
        instrument_id: INSTRUMENT_ID,
        source_id: common::SOURCE_ID,
        reason: CancelReason::USER_CANCEL,
        per_instrument_seq: 2,
        order_id: 1,
        timestamp_ns: 1_700_000_000_000_000_001,
    };
    assert_wrong_port_role(
        snapshot.push(CHANNEL_ID, &cancel, EgressMessageType::OrderCancel, 0),
        "snapshot",
        "an order cancel on snapshot",
    );
    let execute = OrderExecute {
        instrument_id: INSTRUMENT_ID,
        source_id: common::SOURCE_ID,
        aggressor: Aggressor::SELL,
        exec_flags: ExecFlags::NONE,
        per_instrument_seq: 2,
        order_id: 1,
        trade_id: OrderExecute::UNGROUPED,
        timestamp_ns: 1_700_000_000_000_000_001,
        exec_price_raw: 10_000,
        exec_qty_raw: 2,
    };
    assert_wrong_port_role(
        snapshot.push(CHANNEL_ID, &execute, EgressMessageType::OrderExecute, 0),
        "snapshot",
        "an order execute on snapshot",
    );
    let boundary = BatchBoundary {
        batch_id: 1,
        batch_time_ns: 1_700_000_000_000_000_002,
    };
    assert_wrong_port_role(
        snapshot.push(CHANNEL_ID, &boundary, EgressMessageType::BatchBoundary, 0),
        "snapshot",
        "a batch boundary on snapshot",
    );

    // Nothing refused was packed: neither port sends anything for them.
    mktdata.flush(CHANNEL_ID, 0).expect("nothing to send");
    snapshot.flush(CHANNEL_ID, 0).expect("nothing to send");
    assert_eq!(mktdata_sink.accepted_count(), 0);
    assert_eq!(snapshot_sink.accepted_count(), 0);

    mktdata
        .push(CHANNEL_ID, &add(), EgressMessageType::OrderAdd, 0)
        .expect("an order add is sent on mktdata");
    mktdata.flush(CHANNEL_ID, 0).expect("the sink accepts");
    let sent = mktdata_sink.accepted();
    assert_eq!(sent.len(), 1);
    assert_eq!(messages(&sent[0]), vec![(0x10, 0)]);
}
