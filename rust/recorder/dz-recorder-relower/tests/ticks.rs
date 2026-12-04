//! An adapter that acts on time re-lowers from the recorded stamps: the same
//! archive twice gives the same messages, in the order the stamps put them.
//!
//! The adapter here holds a quote until its grace ends and releases it only
//! from [`Adapter::on_tick`], so every released quote in these tests was put
//! there by a tick the re-lowering derived.

mod common;

use common::{refdata_datagrams, DatagramLog, Listed};
use dz_adapter_core::{
    Adapter, AssetClass, ConnectionId, Event, EventSink, InstrumentRef, InstrumentSpec,
    ListingSink, MarketModel, ParseError, Payload, PriceBound, Scalar, SettleType, SideUpdate,
    DEFAULT_SHARD,
};
use dz_edge_tob::{TopOfBook, MAGIC_TOB};
use dz_recorder_relower::{relower, MessageBody, PayloadLog, ReLowered, WireCapture};

const AAA: Listed = Listed::new("AAA", 11, -2, 0);

const T0: u64 = 1_700_000_000_000_000_000;
const SECOND: u64 = 1_000_000_000;
const GRACE_NS: u64 = 500_000_000;

/// A venue whose payloads are `hold <ts> <ts>` or `quote <ts>`.
///
/// `hold a b` emits a quote stamped `a` now and holds one stamped `b` until
/// its grace ends. `quote a` emits a quote stamped `a`. Nothing is released on
/// a payload, so only a tick can release the held quote.
#[derive(Default)]
struct ReleasesLater {
    instrument: Option<InstrumentRef>,
    /// The held quote's venue timestamp and its deadline.
    held: Option<(u64, u64)>,
}

impl ReleasesLater {
    fn quote(&self, source_ts_ns: u64, out: &mut dyn EventSink) {
        let Some(instrument) = self.instrument else {
            return;
        };
        let side = SideUpdate::Present {
            px: Scalar::text("99.50"),
            qty: Scalar::text("1"),
            source_count: None,
        };
        out.event(Event::Quote {
            instrument,
            source_ts_ns,
            bid: side,
            ask: side,
            venue_update_id: None,
        });
    }
}

impl Adapter for ReleasesLater {
    fn message_types(&self) -> &[&'static str] {
        &["hold", "quote"]
    }

    fn poll_listings(&mut self, out: &mut dyn ListingSink) {
        self.instrument = out.list(&InstrumentSpec {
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
        let mut fields = line.split(' ');
        let kind = fields.next().ok_or(ParseError::truncated("no kind"))?;
        let mut stamp = || -> Result<u64, ParseError> {
            fields
                .next()
                .ok_or(ParseError::truncated("no timestamp"))?
                .parse()
                .map_err(|_| ParseError::malformed("timestamp is not a number"))
        };
        match kind {
            "hold" => {
                let now = stamp()?;
                let later = stamp()?;
                out.upstream_message("hold");
                self.quote(now, out);
                self.held = Some((later, payload.recv_ts_ns + GRACE_NS));
            }
            "quote" => {
                let now = stamp()?;
                out.upstream_message("quote");
                self.quote(now, out);
            }
            _ => return Err(ParseError::schema("unknown kind")),
        }
        Ok(())
    }

    fn on_tick(&mut self, now_ns: u64, out: &mut dyn EventSink) {
        // Named on every tick, so a test can show a tick counts none.
        out.upstream_message("tick");
        if let Some((source_ts_ns, deadline_ns)) = self.held {
            if now_ns >= deadline_ns {
                self.held = None;
                self.quote(source_ts_ns, out);
            }
        }
    }
}

/// The archive: each line at its stated receive stamp.
fn archive(lines: &[(&str, u64)]) -> PayloadLog {
    let mut log = PayloadLog::new();
    for (line, recv_ts_ns) in lines {
        log.push(line.as_bytes(), *recv_ts_ns, ConnectionId::new("mktdata"));
    }
    log
}

/// Re-lower an archive through a fresh adapter, against a capture that
/// defines `AAA`.
fn relowered(lines: &[(&str, u64)]) -> ReLowered {
    let mut refdata = DatagramLog::new(refdata_datagrams::<TopOfBook>(&[AAA], 1));
    let mut capture = WireCapture::new();
    capture
        .absorb(&mut refdata, MAGIC_TOB)
        .expect("the reference-data archive is complete");
    let source_id = capture.source_id().expect("the definitions state one");
    relower(
        &mut ReleasesLater::default(),
        &mut archive(lines),
        capture.refdata(),
        source_id,
        &[DEFAULT_SHARD],
    )
    .expect("the payload archive is complete")
}

/// Each message's venue timestamp and provenance, in order.
fn quotes(relowered: &ReLowered) -> Vec<(u64, u64, u32)> {
    relowered
        .messages()
        .iter()
        .map(|message| match message.body {
            MessageBody::Quote(quote) => (
                quote.source_timestamp_ns,
                message.provenance.payload_index,
                message.provenance.event_index,
            ),
            other => panic!("only quotes were emitted, found {other:?}"),
        })
        .collect()
}

#[test]
fn a_time_driven_adapter_relowers_identically_twice_and_in_stamp_order() {
    let window = [("hold 10 11", T0), ("quote 20", T0 + 2 * SECOND)];

    let first = relowered(&window);
    let second = relowered(&window);
    assert_eq!(
        first.messages(),
        second.messages(),
        "one archive, one re-lowering"
    );

    // The held quote, 11, comes after the first payload's own quote and before
    // the second payload's. It takes the first payload's provenance, with its
    // event index after that payload's own event.
    assert_eq!(quotes(&first), [(10, 0, 0), (11, 0, 1), (20, 1, 0)]);
}

#[test]
fn a_unit_held_at_the_end_of_the_window_is_released_by_the_tail() {
    let relowered = relowered(&[("hold 10 11", T0)]);
    assert_eq!(quotes(&relowered), [(10, 0, 0), (11, 0, 1)]);
}

#[test]
fn a_tick_at_exactly_a_payloads_stamp_comes_before_it() {
    // The second payload is stamped at the held quote's deadline, so the tick
    // that releases it falls at exactly that stamp and comes first.
    let relowered = relowered(&[("hold 10 11", T0), ("quote 20", T0 + GRACE_NS)]);
    assert_eq!(quotes(&relowered), [(10, 0, 0), (11, 0, 1), (20, 1, 0)]);
}

#[test]
fn a_tick_counts_no_upstream_message() {
    // Every tick names a message, and the one-second tail alone holds a
    // hundred ticks. Only the two payloads' messages count.
    let relowered = relowered(&[("hold 10 11", T0), ("quote 20", T0 + 2 * SECOND)]);
    assert_eq!(relowered.upstream_messages(), 2);
}
