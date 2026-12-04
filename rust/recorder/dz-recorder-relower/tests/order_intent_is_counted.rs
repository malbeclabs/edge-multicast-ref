//! Order-intent traffic and order intents, counted and not decoded.
//!
//! The wire walk decodes no order-intent message, and the re-lowering lowers
//! no intent. Both are follow-ups. Until then a recording of the order-intent
//! feed must still be read to the end with each message counted, and an
//! adapter that emits intents must have each one counted as an event this
//! build cannot lower, rather than reported as a publisher inventing every
//! message it sent.
//!
//! The datagram is built by the order-intent codec, so these are bytes a
//! publisher of this build would send.

mod common;

use core::num::NonZeroU64;

use common::{
    payloads, port_for, refdata_datagrams, DatagramLog, Listed, OwnedDatagram, GROUP,
    PRIMARY_SOURCE, SOURCE_ID,
};
use dz_adapter_core::{
    ActionEntry, ActionTag, Adapter, AssetClass, CancelSchedule, Event, EventSink, InstrumentRef,
    InstrumentSpec, Intent, IntentKind, ListingSink, MarketModel, ParseError, Payload, PriceBound,
    Scalar, SettleType, DEFAULT_SHARD,
};
use dz_edge_core::{ChannelSequence, DatagramBuilder, PortRole, ResetCount, MAX_DATAGRAM_SIZE};
use dz_edge_order_intent::{
    EventFlags, Grouping, OrderIntent, OrderNew, OrderType, ScheduleCancel, Side, TimeInForce,
    MAGIC_ORDER_INTENT, NO_INSTRUMENT,
};
use dz_recorder_core::RecvTsKind;
use dz_recorder_relower::{relower, WireCapture};

const INSTRUMENT: u32 = 11;
const AAA: Listed = Listed::new("AAA", INSTRUMENT, -2, 0);

/// One mktdata datagram of the order-intent feed: an `OrderNew` and an
/// account-wide `ScheduleCancel`.
fn mktdata() -> OwnedDatagram {
    let mut builder = DatagramBuilder::<OrderIntent>::new(
        ChannelSequence::resume(0, ResetCount(1), 0),
        PortRole::Mktdata,
        u16::try_from(MAX_DATAGRAM_SIZE).expect("the mandated cap fits a u16"),
    );
    builder
        .push(&OrderNew {
            instrument_id: INSTRUMENT,
            source_id: SOURCE_ID,
            side: Side::BID,
            order_type: OrderType::LIMIT,
            tif: TimeInForce::GTC,
            event_flags: EventFlags::SIGNER_UNVERIFIED,
            batch_index: 0,
            batch_count: 1,
            grouping: Grouping::NA,
            action_tag: 7,
            nonce: 1_700_000_000_123,
            source_timestamp_ns: 1,
            price_raw: 10_025,
            trigger_price_raw: 0,
            qty_raw: 3,
            client_order_id: [0; 16],
            signer: [0; 20],
            vault: [0; 20],
        })
        .expect("carried");
    builder
        .push(&ScheduleCancel {
            instrument_id: NO_INSTRUMENT,
            source_id: SOURCE_ID,
            event_flags: EventFlags::SIGNER_UNVERIFIED,
            batch_index: 0,
            batch_count: 1,
            action_tag: 8,
            nonce: 1_700_000_000_124,
            source_timestamp_ns: 2,
            trigger_time_ms: ScheduleCancel::CLEAR,
            signer: [0; 20],
            vault: [0; 20],
        })
        .expect("carried");
    let send_ts = 1_700_000_000_000_000_000;
    let payload = builder.finish(send_ts).expect("not empty");
    let wire_payload_len = u32::try_from(payload.len()).expect("under the cap");
    OwnedDatagram {
        payload,
        src: std::net::SocketAddrV4::new(PRIMARY_SOURCE, 50_000),
        dst: std::net::SocketAddrV4::new(GROUP, port_for(PortRole::Mktdata)),
        role: PortRole::Mktdata,
        recv_ts_ns: send_ts + 42_000,
        recv_ts_kind: RecvTsKind::KernelSoftware,
        drop_delta: 0,
        ttl: Some(8),
        link_headers: None,
        wire_payload_len,
    }
}

#[test]
fn an_order_intent_datagram_is_counted_unknown_type() {
    let mut log = DatagramLog::new(vec![mktdata()]);
    let mut capture = WireCapture::new();
    capture
        .absorb(&mut log, MAGIC_ORDER_INTENT)
        .expect("the log does not fail");

    let skipped = capture.skipped();
    // `0x30` and `0x34`: no decoder, and no other feed's decoder either. A
    // walk that read `0x30` as some other feed's message would count it
    // undecodable, or worse, keep it.
    assert_eq!(skipped.unknown_type, 2, "{skipped:?}");
    assert_eq!(skipped.undecodable, 0, "{skipped:?}");
    assert_eq!(skipped.foreign_magic, 0, "{skipped:?}");
    assert!(capture.messages().is_empty());
}

/// A venue over one line per payload, `n` or `s` then a timestamp: a new
/// order on `AAA`, or the account's switch cleared.
struct IntentLines {
    handle: Option<InstrumentRef>,
}

impl Adapter for IntentLines {
    fn message_types(&self) -> &[&'static str] {
        &["intent"]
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
        let source_ts_ns: u64 = fields
            .next()
            .ok_or(ParseError::Truncated { detail: "ts" })?
            .parse()
            .map_err(|_| ParseError::malformed("timestamp is not a number"))?;
        let instrument = self
            .handle
            .ok_or(ParseError::Truncated { detail: "unlisted" })?;
        out.upstream_message("intent");
        let kind = match kind {
            "n" => IntentKind::New {
                instrument,
                entry: ActionEntry::SINGLE,
                terms: dz_adapter_core::OrderTerms {
                    side: Some(dz_adapter_core::Side::Bid),
                    order_type: dz_adapter_core::OrderType::Limit {
                        px: Scalar::text("100.25"),
                    },
                    tif: dz_adapter_core::TimeInForce::Gtc,
                    grouping: dz_adapter_core::Grouping::NotApplicable,
                    reduce_only: false,
                    qty: Scalar::text("3"),
                },
                client_order_id: None,
            },
            "s" => IntentKind::ScheduleCancel {
                schedule: CancelSchedule::Set {
                    fires_at_ms: NonZeroU64::new(1_700_000_060_000).expect("not zero"),
                },
            },
            _ => return Err(ParseError::schema("unknown upstream record type")),
        };
        let intent = Intent {
            source_ts_ns,
            action_tag: ActionTag::Primary(source_ts_ns),
            nonce: source_ts_ns,
            signer: None,
            vault: None,
            kind,
        };
        out.event(Event::Intent(&intent));
        Ok(())
    }
}

#[test]
fn an_intent_is_counted_not_lowerable() {
    let mut refdata = DatagramLog::new(refdata_datagrams::<OrderIntent>(&[AAA], 1));
    let mut capture = WireCapture::new();
    capture
        .absorb(&mut refdata, MAGIC_ORDER_INTENT)
        .expect("the reference-data archive is complete");
    let source_id = capture.source_id().expect("the definitions state one");

    let mut adapter = IntentLines { handle: None };
    let mut upstream = payloads(&["n 1", "s 2"]);
    let re_lowered = relower(
        &mut adapter,
        &mut upstream,
        capture.refdata(),
        source_id,
        &[DEFAULT_SHARD],
    )
    .expect("the payload archive is complete");

    assert_eq!(re_lowered.events(), 2);
    assert_eq!(re_lowered.events_not_lowerable(), 2);
    assert!(re_lowered.messages().is_empty());
    assert!(re_lowered.refusals().is_empty());
}
