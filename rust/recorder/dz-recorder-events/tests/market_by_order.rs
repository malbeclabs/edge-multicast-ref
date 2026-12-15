//! A recording of the order feed, folded: rows for what the walk decoded and
//! none for the rest.
//!
//! The walk decodes no order message, no `Liquidation` and no `BatchBoundary`,
//! and it cannot decode the order feed's 36-byte `SnapshotBegin`. Decoding them
//! is a follow-up. Until then the fold reads such a recording to the end and
//! derives rows only from what it decoded: the `Trade`, which is byte-identical
//! across the family, and the `SnapshotEnd`, which market by price carries
//! byte for byte. A row for anything else would be a row built from bytes
//! nothing read.

mod common;

use std::net::SocketAddrV4;

use common::{
    definition, identity, pack, port_for, DatagramLog, Msg, OwnedDatagram, AAA, CHANNEL_ID, GROUP,
    PRIMARY_SOURCE, SOURCE_ID, SOURCE_PORT,
};
use dz_edge_core::{
    BatchBoundary, ChannelSequence, DatagramBuilder, PortRole, ResetCount, SnapshotEnd,
    MAX_DATAGRAM_SIZE,
};
use dz_edge_mbo::{
    Aggressor, CancelReason, ExecFlags, MarketByOrder, OrderAdd, OrderCancel, OrderExecute,
    OrderFlags, OrderReduce, ReduceFlags, Side, SnapshotBegin, SnapshotOrder, MAGIC_MBO,
};
use dz_edge_refdata::ManifestSummary;
use dz_edge_tob::{LiquidatedSide, Liquidation, LiquidationFlags, LiquidationMethod, Trade};
use dz_recorder_core::RecvTsKind;
use dz_recorder_events::{derive_events, EventInput};
use dz_recorder_rows::{Derivation, MessageTypeLabel};

const SNAPSHOT: u32 = 3;
const ANCHOR_SEQ: u64 = 100;

fn datagram(
    role: PortRole,
    sequence_number: u64,
    fill: impl FnOnce(&mut DatagramBuilder<MarketByOrder>),
) -> OwnedDatagram {
    let mut builder = DatagramBuilder::<MarketByOrder>::new(
        ChannelSequence::resume(CHANNEL_ID, ResetCount(0), sequence_number),
        role,
        u16::try_from(MAX_DATAGRAM_SIZE).expect("the mandated cap fits a u16"),
    );
    fill(&mut builder);
    let send_ts = 1_700_000_000_000_000_000 + sequence_number * 1_000_037;
    let payload = builder.finish(send_ts).expect("not empty");
    let wire_payload_len = u32::try_from(payload.len()).expect("under the cap");
    OwnedDatagram {
        payload,
        src: SocketAddrV4::new(PRIMARY_SOURCE, SOURCE_PORT),
        dst: SocketAddrV4::new(GROUP, port_for(role)),
        role,
        recv_ts_ns: send_ts + 42_000,
        recv_ts_kind: RecvTsKind::KernelSoftware,
        drop_delta: 0,
        ttl: Some(8),
        link_headers: None,
        wire_payload_len,
    }
}

fn mktdata() -> OwnedDatagram {
    datagram(PortRole::Mktdata, ANCHOR_SEQ, |builder| {
        builder
            .push(&OrderAdd {
                instrument_id: AAA,
                source_id: SOURCE_ID,
                side: Side::BID,
                order_flags: OrderFlags::NONE,
                per_instrument_seq: 1,
                order_id: 500,
                enter_timestamp_ns: 1,
                price_raw: 10_025,
                qty_raw: 3,
            })
            .expect("carried");
        builder
            .push(&OrderCancel {
                instrument_id: AAA,
                source_id: SOURCE_ID,
                reason: CancelReason::USER_CANCEL,
                per_instrument_seq: 2,
                order_id: 501,
                timestamp_ns: 2,
            })
            .expect("carried");
        builder
            .push(&OrderExecute {
                instrument_id: AAA,
                source_id: SOURCE_ID,
                aggressor: Aggressor::BUY,
                exec_flags: ExecFlags::NONE,
                per_instrument_seq: 3,
                order_id: 500,
                trade_id: 77,
                timestamp_ns: 3,
                exec_price_raw: 10_025,
                exec_qty_raw: 2,
            })
            .expect("carried");
        builder
            .push(&OrderReduce {
                instrument_id: AAA,
                source_id: SOURCE_ID,
                reduce_flags: ReduceFlags::POSITION_LOST,
                per_instrument_seq: 4,
                order_id: 500,
                timestamp_ns: 4,
                new_qty_raw: 1,
            })
            .expect("carried");
        builder
            .push_pair(
                &Trade {
                    instrument_id: AAA,
                    source_id: SOURCE_ID,
                    aggressor_side: 1,
                    trade_flags: 0,
                    source_timestamp_ns: 4,
                    trade_price: 10_025,
                    trade_qty: 2,
                    trade_id: 77,
                    cumulative_volume: 0,
                },
                &Liquidation {
                    instrument_id: AAA,
                    source_id: SOURCE_ID,
                    flags: LiquidationFlags::new(LiquidatedSide::Long, false),
                    method: LiquidationMethod::MARKET,
                    trade_id: 77,
                    mark_price: 10_020,
                    liquidated_user: [0; 20],
                },
            )
            .expect("carried");
        builder
            .push(&BatchBoundary {
                batch_id: 9,
                batch_time_ns: 5,
            })
            .expect("carried");
    })
}

fn snapshot() -> OwnedDatagram {
    // After the mktdata datagram on the clock, so the definition is in force
    // when it arrives. The snapshot port is its own series.
    datagram(PortRole::Snapshot, ANCHOR_SEQ + 1, |builder| {
        builder
            .push(&SnapshotBegin {
                instrument_id: AAA,
                anchor_seq: ANCHOR_SEQ,
                total_orders: 1,
                snapshot_id: SNAPSHOT,
                last_instrument_seq: 4,
                timestamp_ns: 6,
            })
            .expect("carried");
        builder
            .push(&SnapshotOrder {
                snapshot_id: SNAPSHOT,
                order_id: 502,
                side: Side::ASK,
                order_flags: OrderFlags::NONE,
                enter_timestamp_ns: 6,
                price_raw: 10_050,
                qty_raw: 1,
            })
            .expect("carried");
        builder
            .push(&SnapshotEnd {
                instrument_id: AAA,
                anchor_seq: ANCHOR_SEQ,
                snapshot_id: SNAPSHOT,
            })
            .expect("carried");
    })
}

#[test]
fn market_by_order_messages_are_counted_not_decoded() {
    let mut log = DatagramLog::new(pack::<MarketByOrder>(
        &[
            Msg::Definition(definition(AAA, "AAA", -2)),
            Msg::Manifest(ManifestSummary {
                channel_id: CHANNEL_ID,
                valid: 1,
                manifest_seq: 3,
                instrument_count: 1,
                timestamp_ns: 1,
            }),
        ],
        PortRole::Refdata,
        10,
    ));
    log.extend(vec![mktdata(), snapshot()]);
    let id = identity();

    let derived = derive_events(
        &mut log,
        &EventInput {
            identity: &id,
            feed: "feed",
            object_key: "object",
            object_sha256: "sha",
            segment_seq: 3,
            magic: MAGIC_MBO,
            persist_snapshot_levels: true,
            derivation: Derivation::Archive,
            observation: "observation",
        },
    )
    .expect("the log does not fail");

    let kinds: Vec<MessageTypeLabel> = derived.event.iter().map(|r| r.message_type).collect();
    assert_eq!(
        kinds,
        vec![MessageTypeLabel::Trade, MessageTypeLabel::SnapshotEnd],
        "a row for anything but the decoded trade and end"
    );
    assert_eq!(derived.refused.unresolved_instrument, 0);
    assert_eq!(derived.refused.orphan_snapshot_level, 0);
}
