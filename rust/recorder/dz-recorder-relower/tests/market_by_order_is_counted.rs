//! Market-by-order traffic, counted and not decoded.
//!
//! The wire walk dispatches on the Type ID alone and decodes no order message
//! and no `Liquidation`. Decoding them is a follow-up. Until then a recording
//! of the order feed must still be read to the end: each message the walk has
//! no decoder for is counted, the ones it can decode are kept, and nothing
//! panics. The re-lowering, for its part, counts every order event as one it
//! cannot lower rather than reporting the feed as a publisher inventing every
//! message it sent.
//!
//! The datagrams are built by the market-by-order codec, so these are bytes a
//! publisher of this build sends.

mod common;

use common::{
    payloads, port_for, refdata_datagrams, DatagramLog, Listed, OwnedDatagram, GROUP,
    PRIMARY_SOURCE, SOURCE_ID,
};
use dz_adapter_core::{
    Adapter, Aggressor, AssetClass, CancelReason, Event, EventSink, ExecFlags, InstrumentRef,
    InstrumentSpec, ListingSink, MarketModel, OrderFlags, ParseError, Payload, PriceBound,
    ReduceFlags, Scalar, SettleType, Side, DEFAULT_SHARD,
};
use dz_edge_core::{
    BatchBoundary, ChannelSequence, DatagramBuilder, PortRole, ResetCount, SnapshotEnd,
    MAX_DATAGRAM_SIZE,
};
use dz_edge_mbo::{
    Aggressor as WireAggressor, CancelReason as WireCancelReason, ExecFlags as WireExecFlags,
    MarketByOrder, OrderAdd, OrderCancel, OrderExecute, OrderFlags as WireOrderFlags, OrderReduce,
    ReduceFlags as WireReduceFlags, Side as WireSide, SnapshotBegin, SnapshotOrder, MAGIC_MBO,
};
use dz_edge_tob::{LiquidatedSide, Liquidation, LiquidationFlags, LiquidationMethod, Trade};
use dz_recorder_core::RecvTsKind;
use dz_recorder_relower::{relower, StateBody, WireCapture};

const INSTRUMENT: u32 = 11;
const SNAPSHOT: u32 = 3;
const ANCHOR_SEQ: u64 = 1;
const AAA: Listed = Listed::new("AAA", INSTRUMENT, -2, 0);

/// One datagram of the order feed, on `role`, holding what `fill` pushes.
fn datagram(
    role: PortRole,
    sequence_number: u64,
    fill: impl FnOnce(&mut DatagramBuilder<MarketByOrder>),
) -> OwnedDatagram {
    let mut builder = DatagramBuilder::<MarketByOrder>::new(
        ChannelSequence::resume(1, ResetCount(0), sequence_number),
        role,
        u16::try_from(MAX_DATAGRAM_SIZE).expect("the mandated cap fits a u16"),
    );
    fill(&mut builder);
    let send_ts = 1_700_000_000_000_000_000 + sequence_number;
    let payload = builder.finish(send_ts).expect("not empty");
    let wire_payload_len = u32::try_from(payload.len()).expect("under the cap");
    OwnedDatagram {
        payload,
        src: std::net::SocketAddrV4::new(PRIMARY_SOURCE, 50_000),
        dst: std::net::SocketAddrV4::new(GROUP, port_for(role)),
        role,
        recv_ts_ns: send_ts + 42_000,
        recv_ts_kind: RecvTsKind::KernelSoftware,
        drop_delta: 0,
        ttl: Some(8),
        link_headers: None,
        wire_payload_len,
    }
}

fn trade() -> Trade {
    Trade {
        instrument_id: INSTRUMENT,
        source_id: SOURCE_ID,
        aggressor_side: 1,
        trade_flags: 0,
        source_timestamp_ns: 4,
        trade_price: 10_025,
        trade_qty: 2,
        trade_id: 77,
        cumulative_volume: 0,
    }
}

/// The mktdata datagram: every delta message the order feed has, the trade
/// with its liquidation, and the batch boundary that closes them.
fn mktdata() -> OwnedDatagram {
    datagram(PortRole::Mktdata, ANCHOR_SEQ, |builder| {
        builder
            .push(&OrderAdd {
                instrument_id: INSTRUMENT,
                source_id: SOURCE_ID,
                side: WireSide::BID,
                order_flags: WireOrderFlags::NONE,
                per_instrument_seq: 1,
                order_id: 500,
                enter_timestamp_ns: 1,
                price_raw: 10_025,
                qty_raw: 3,
            })
            .expect("carried");
        builder
            .push(&OrderCancel {
                instrument_id: INSTRUMENT,
                source_id: SOURCE_ID,
                reason: WireCancelReason::USER_CANCEL,
                per_instrument_seq: 2,
                order_id: 501,
                timestamp_ns: 2,
            })
            .expect("carried");
        builder
            .push(&OrderExecute {
                instrument_id: INSTRUMENT,
                source_id: SOURCE_ID,
                aggressor: WireAggressor::BUY,
                exec_flags: WireExecFlags::NONE,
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
                instrument_id: INSTRUMENT,
                source_id: SOURCE_ID,
                reduce_flags: WireReduceFlags::POSITION_LOST,
                per_instrument_seq: 4,
                order_id: 500,
                timestamp_ns: 4,
                new_qty_raw: 1,
            })
            .expect("carried");
        builder
            .push_pair(
                &trade(),
                &Liquidation {
                    instrument_id: INSTRUMENT,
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

/// The snapshot datagram: the order feed's 36-byte begin, one order, the end.
fn snapshot() -> OwnedDatagram {
    datagram(PortRole::Snapshot, 0, |builder| {
        builder
            .push(&SnapshotBegin {
                instrument_id: INSTRUMENT,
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
                side: WireSide::ASK,
                order_flags: WireOrderFlags::NONE,
                enter_timestamp_ns: 6,
                price_raw: 10_050,
                qty_raw: 1,
            })
            .expect("carried");
        builder
            .push(&SnapshotEnd {
                instrument_id: INSTRUMENT,
                anchor_seq: ANCHOR_SEQ,
                snapshot_id: SNAPSHOT,
            })
            .expect("carried");
    })
}

#[test]
fn market_by_order_messages_are_counted_not_decoded() {
    let mut log = DatagramLog::new(vec![mktdata(), snapshot()]);
    let mut capture = WireCapture::new();
    capture
        .absorb(&mut log, MAGIC_MBO)
        .expect("the log does not fail");

    let skipped = capture.skipped();
    // The four order messages, the liquidation, the batch boundary and the
    // snapshot order: seven Type IDs this walk has no decoder for.
    assert_eq!(skipped.unknown_type, 7, "{skipped:?}");
    // `0x20` is market by price's 40-byte `SnapshotBegin` to this walk, so the
    // order feed's 36-byte one is read as a message that does not decode.
    assert_eq!(skipped.undecodable, 1, "{skipped:?}");
    assert_eq!(skipped.snapshot, 2, "the begin and the end: {skipped:?}");
    assert_eq!(skipped.foreign_magic, 0, "{skipped:?}");

    // What it can decode, it keeps: the trade, byte-identical across the
    // family, and the end, which market by price carries byte for byte.
    let decoded: Vec<_> = capture.messages().iter().map(|m| m.body).collect();
    assert_eq!(
        decoded,
        vec![dz_recorder_relower::MessageBody::Trade(trade())]
    );
    let state: Vec<_> = capture.state_messages().iter().map(|m| m.body).collect();
    assert_eq!(
        state,
        vec![StateBody::SnapshotEnd(SnapshotEnd {
            instrument_id: INSTRUMENT,
            anchor_seq: ANCHOR_SEQ,
            snapshot_id: SNAPSHOT,
        })]
    );
}

/// An order book venue over one line per payload: `oa`, `oc` or `oe`, a
/// symbol, and a timestamp. Each line is one order event.
struct OrderLines {
    handle: Option<InstrumentRef>,
}

impl Adapter for OrderLines {
    fn message_types(&self) -> &[&'static str] {
        &["order"]
    }

    fn poll_listings(&mut self, out: &mut dyn ListingSink) {
        if self.handle.is_some() {
            return;
        }
        self.handle = out.list(&InstrumentSpec {
            symbol: AAA.symbol,
            venue_key: None,
            leg1: None,
            leg2: None,
            asset_class: AssetClass::CryptoSpot,
            price_exponent: AAA.price_exponent,
            qty_exponent: AAA.qty_exponent,
            market_model: MarketModel::Clob,
            tick_size: Scalar::text("0.01"),
            lot_size: Scalar::text("1"),
            contract_value: None,
            quoted_per_contract: None,
            expiry_ns: None,
            settle_type: SettleType::NotApplicable,
            price_bound: PriceBound::NonNegative,
        });
    }

    fn on_payload(
        &mut self,
        payload: &Payload<'_>,
        out: &mut dyn EventSink,
    ) -> Result<(), ParseError> {
        let line = core::str::from_utf8(payload.bytes)
            .map_err(|_| ParseError::malformed("payload is not text"))?;
        let mut fields = line.split_whitespace();
        let kind = fields
            .next()
            .ok_or(ParseError::Truncated { detail: "kind" })?;
        let _symbol = fields
            .next()
            .ok_or(ParseError::Truncated { detail: "symbol" })?;
        let source_ts_ns: u64 = fields
            .next()
            .ok_or(ParseError::Truncated { detail: "ts" })?
            .parse()
            .map_err(|_| ParseError::malformed("timestamp is not a number"))?;
        let instrument = self
            .handle
            .ok_or(ParseError::Truncated { detail: "unlisted" })?;
        out.upstream_message("order");
        let event = match kind {
            "oa" => Event::OrderAdd {
                instrument,
                source_ts_ns,
                order_id: 500,
                side: Side::Bid,
                px: Scalar::text("100.25"),
                qty: Scalar::text("3"),
                flags: OrderFlags::NONE,
            },
            "oc" => Event::OrderCancel {
                instrument,
                source_ts_ns,
                order_id: 500,
                reason: CancelReason::Unknown,
            },
            "oe" => Event::OrderExecute {
                instrument,
                source_ts_ns,
                order_id: 500,
                px: Scalar::text("100.25"),
                qty: Scalar::text("1"),
                aggressor: Aggressor::Unknown,
                trade_id: None,
                flags: ExecFlags::NONE,
            },
            "or" => Event::OrderReduce {
                instrument,
                source_ts_ns,
                order_id: 500,
                new_qty: Scalar::text("1"),
                flags: ReduceFlags::NONE,
            },
            _ => return Err(ParseError::schema("unknown upstream record type")),
        };
        out.event(event);
        Ok(())
    }
}

#[test]
fn order_events_are_counted_not_lowered() {
    let mut refdata = DatagramLog::new(refdata_datagrams::<MarketByOrder>(&[AAA], 1));
    let mut capture = WireCapture::new();
    capture
        .absorb(&mut refdata, MAGIC_MBO)
        .expect("the reference-data archive is complete");
    let source_id = capture.source_id().expect("the definitions state one");

    let mut adapter = OrderLines { handle: None };
    let mut upstream = payloads(&["oa AAA 1", "oe AAA 2", "or AAA 3", "oc AAA 4"]);
    let re_lowered = relower(
        &mut adapter,
        &mut upstream,
        capture.refdata(),
        source_id,
        &[DEFAULT_SHARD],
    )
    .expect("the payload archive is complete");

    assert_eq!(re_lowered.events(), 4);
    assert_eq!(re_lowered.events_not_lowerable(), 4);
    assert!(re_lowered.messages().is_empty());
    assert!(re_lowered.refusals().is_empty());
}
