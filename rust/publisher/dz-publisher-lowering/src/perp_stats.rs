//! Perp-stats: an `Event::PerpStats`, lowered onto `0x30 PerpStats`.
//!
//! **Two kinds of scaling in one message.** The six prices scale at the
//! instrument's price exponent, and open interest and the day's base volume
//! at its quantity exponent, through the contract factor where the instrument
//! has one, as every price and quantity does. The three rates and the day's
//! notional scale at exponents the specification fixes,
//! [`RATE_EXPONENT`] and [`NOTIONAL_EXPONENT`], read from the codec so each is
//! written once. No instrument definition changes those, and no contract
//! factor applies: a rate is dimensionless, and a notional is a quote-currency
//! value, not a size.
//!
//! **A value that does not convert is published unavailable, and counted.**
//! Each scaled field lowers on its own. One that refuses writes the wire's
//! `0`, which the specification reads as unavailable, and its refusal goes
//! into [`LoweredPerpStats::refused`]; the message is still sent. Every other
//! feed refuses the whole message, and the reasons this one does not are:
//!
//! - A fixed exponent has no operator remedy. A day's notional routinely
//!   carries more digits than two decimals hold, and refused whole, that
//!   instrument would be missing from every pass with no exponent anyone can
//!   change.
//! - The fields are independent statistics. A mark price says nothing about
//!   open interest, where a trade with one wrong number is a wrong trade.
//! - `0` is the wire's own marker here. The scale module refuses to publish a
//!   failure as a real-looking zero because there zero is a price; here the
//!   specification defines it as unavailable.
//!
//! Nothing rounds, here or anywhere in this crate. An unknown instrument still
//! refuses the whole message: there is no `Instrument ID` to publish under.

use dz_adapter_core::{InstrumentRef, Scalar};
use dz_edge_perp_stats::{PerpStats, NOTIONAL_EXPONENT, RATE_EXPONENT};

use crate::error::LoweringError;
use crate::instrument::InstrumentTable;
use crate::scale::{price_at, price_for, qty_at, qty_for};

// The lowering writes each unavailable value as its type's default, which is
// this marker only while the marker is zero.
const _: () = assert!(PerpStats::UNAVAILABLE == 0);

/// The fields a refusal can name, one per scaled wire field, in wire order.
const SCALED_FIELDS: usize = 12;

/// One lowered `Event::PerpStats`: the message, and each value it could not
/// carry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LoweredPerpStats {
    /// The message to send. A field named in `refused` holds `0`.
    pub message: PerpStats,
    /// Each value the venue stated that the wire cannot carry exactly. Each
    /// is published as unavailable, and the runtime counts each under
    /// [`LoweringError::reason`].
    pub refused: FieldRefusals,
}

/// At most one refusal per scaled field, in wire order. A fixed array, so the
/// lowering allocates nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct FieldRefusals([Option<LoweringError>; SCALED_FIELDS]);

impl FieldRefusals {
    /// Each refusal, in wire order.
    pub fn iter(&self) -> impl Iterator<Item = LoweringError> + '_ {
        self.0.iter().flatten().copied()
    }

    /// Whether every stated value converted.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.iter().all(Option::is_none)
    }
}

/// `Event::PerpStats` to `0x30 PerpStats`.
///
/// The parameters are the variant's fields. A free function, as
/// [`lower_batch_boundary`](crate::lower_batch_boundary) is: the feed has no
/// `Per-Instrument Seq` and no snapshot, so there is no state to own.
///
/// A `None` writes `0`, the wire's marker for unavailable, and so does a
/// value that does not convert, which is also named in
/// [`LoweredPerpStats::refused`]. The fetch time, the funding interval and the
/// next funding time are copied as stated and never refused.
///
/// # Errors
///
/// [`LoweringError::UnknownInstrument`] only. A value that does not convert is
/// not an error of the message: see [`LoweredPerpStats::refused`].
pub fn lower_perp_stats(
    instruments: &InstrumentTable,
    instrument: InstrumentRef,
    stats: &dz_adapter_core::PerpStats<'_>,
) -> Result<LoweredPerpStats, LoweringError> {
    let inst = instruments.get(instrument)?;
    let price = |value, field| price_for(inst, value, field);
    let qty = |value, field| qty_for(inst, value, field);
    let rate = |value, field| price_at(value, RATE_EXPONENT).map_err(LoweringError::scale(field));
    let notional =
        |value, field| qty_at(value, NOTIONAL_EXPONENT).map_err(LoweringError::scale(field));

    // One slot per scaled field, named in wire order, so a refusal lands in
    // its field's place whatever else refuses.
    let mut slots = [None; SCALED_FIELDS];
    let [mark, oracle, mid, prev_day, impact_bid, impact_ask, open_interest, day_base, day_notional, funding, predicted, premium] =
        &mut slots;
    let message = PerpStats {
        instrument_id: inst.instrument_id,
        source_id: inst.source_id.get(),
        funding_interval_hours: stats.funding_interval_hours.map_or(0, |hours| hours.get()),
        fetched_ts_ns: stats.fetched_ts_ns,
        mark_price_raw: field(mark, stats.mark_px, "mark_price", price),
        oracle_price_raw: field(oracle, stats.oracle_px, "oracle_price", price),
        mid_price_raw: field(mid, stats.mid_px, "mid_price", price),
        prev_day_price_raw: field(prev_day, stats.prev_day_px, "prev_day_price", price),
        impact_bid_price_raw: field(impact_bid, stats.impact_bid_px, "impact_bid_price", price),
        impact_ask_price_raw: field(impact_ask, stats.impact_ask_px, "impact_ask_price", price),
        open_interest_raw: field(open_interest, stats.open_interest, "open_interest", qty),
        day_base_volume_raw: field(day_base, stats.day_base_volume, "day_base_volume", qty),
        day_notional_volume_raw: field(
            day_notional,
            stats.day_notional_volume,
            "day_notional_volume",
            notional,
        ),
        funding_raw: field(funding, stats.funding, "funding", rate),
        predicted_funding_raw: field(
            predicted,
            stats.predicted_funding,
            "predicted_funding",
            rate,
        ),
        premium_raw: field(premium, stats.premium, "premium", rate),
        next_funding_time_ns: stats.next_funding_ts_ns.map_or(0, |time| time.get()),
    };
    Ok(LoweredPerpStats {
        message,
        refused: FieldRefusals(slots),
    })
}

/// One scaled field: the converted value, or `0` for a value not stated or
/// not convertible, with the refusal in `slot`.
fn field<'a, T: Default>(
    slot: &mut Option<LoweringError>,
    value: Option<Scalar<'a>>,
    name: &'static str,
    convert: impl Fn(Scalar<'a>, &'static str) -> Result<T, LoweringError>,
) -> T {
    match value.map(|value| convert(value, name)) {
        None => T::default(),
        Some(Ok(raw)) => raw,
        Some(Err(refusal)) => {
            *slot = Some(refusal);
            T::default()
        }
    }
}
