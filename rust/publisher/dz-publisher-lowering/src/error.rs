//! Why a normalized event could not be lowered.

use dz_edge_core::fixed_point::ScaleError;

/// The two ways lowering fails, kept apart because an operator acts differently
/// on each.
///
/// Neither is a reason to end a connection or a process. Both are per-event:
/// the runtime counts the event, drops it, and takes the next one — a single
/// instrument whose exponent is wrong must not darken a feed.
///
/// # These variants are metric reasons
///
/// The three [`ScaleError`] cases are carried through rather than folded into
/// one "bad number", because each is a different operator action and the
/// distinction is lost the moment they are merged: a value too precise for the
/// exponent means the exponent is wrong for this instrument, a value that is
/// not a decimal means the upstream changed its format, and a value that does
/// not fit means the field is too narrow for what the venue quoted.
///
/// [`Self::reason`] is the label token each is counted under. The normative
/// metric set has no family dedicated to a lowering refusal yet, so the series
/// these land on is the runtime's decision when it lands; what this crate owes
/// is that the three stay distinguishable until then.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum LoweringError {
    /// The event names an instrument the table does not hold.
    ///
    /// Reachable, and deliberately so: an `InstrumentRef` is a handle rather
    /// than a capability — it carries no proof of its own origin, because the
    /// runtime that mints one lives in a different crate from the boundary that
    /// carries it. So a handle can be forged, and it can outlive its
    /// instrument's withdrawal. This is where either is refused, once, where
    /// the refusal can be counted, instead of resolving to some other
    /// instrument's `Instrument ID` and publishing a quote under it.
    #[error("event names an instrument the table does not hold")]
    UnknownInstrument,

    /// A price or quantity could not be converted from the venue's contract
    /// units to the wire's exactly.
    ///
    /// Its own variant rather than a [`ScaleError`] case, because it is not a
    /// failure to read a decimal and an operator does something different
    /// about it: the instrument's declared contract size does not divide the
    /// value the venue quoted, which means either the size is wrong for this
    /// instrument or the venue has started quoting on a finer grid than its
    /// own contract admits. Counting it as `malformed` would send someone to
    /// look at the upstream's format, which is the one thing that is fine.
    #[error("{field}: the contract size does not divide this value exactly")]
    InexactContract { field: &'static str },

    /// A value could not be represented exactly at the field's exponent: the
    /// instrument's, for a price or a quantity, or the one the specification
    /// fixes, for a perp-stats rate or notional. There, `too_precise` does not
    /// mean the instrument's exponent is wrong.
    ///
    /// `field` names the wire field, for the log line. It is never a label:
    /// the reason is.
    #[error("{field}: {source}")]
    Scale {
        field: &'static str,
        #[source]
        source: ScaleError,
    },

    /// A quantity the specification requires to be greater than zero is zero:
    /// an `OrderReduce`'s `New Quantity`, where a decrease to zero is an
    /// `OrderCancel`.
    ///
    /// Its own variant rather than a [`ScaleError`] case, because the value
    /// scaled exactly and an operator does something different about it: the
    /// adapter states an event the wire forbids, and the fix is in the
    /// adapter, which should have emitted a cancel.
    #[error("{field}: zero, where the specification requires more than zero")]
    ZeroQuantity { field: &'static str },
}

impl LoweringError {
    /// The label token this failure is counted under.
    #[must_use]
    pub const fn reason(self) -> &'static str {
        match self {
            Self::UnknownInstrument => "unknown_instrument",
            Self::InexactContract { .. } => "inexact_contract",
            Self::ZeroQuantity { .. } => "zero_quantity",
            Self::Scale { source, .. } => match source {
                ScaleError::TooPrecise { .. } => "too_precise",
                ScaleError::Malformed => "malformed",
                ScaleError::Overflow => "overflow",
            },
        }
    }

    /// The wire field the failure is about, where there is one.
    #[must_use]
    pub const fn field(self) -> Option<&'static str> {
        match self {
            Self::UnknownInstrument => None,
            Self::InexactContract { field }
            | Self::ZeroQuantity { field }
            | Self::Scale { field, .. } => Some(field),
        }
    }

    /// Attach a field name to a scaling refusal, for use as a `map_err`
    /// argument so the field is named once per call site rather than in every
    /// branch of the conversion.
    ///
    /// Public because the reference-data owner converts the scalars a venue
    /// states in its listing — the tick, the lot — through the same functions
    /// and owes the same named refusals.
    pub fn scale(field: &'static str) -> impl Fn(ScaleError) -> Self {
        move |source| Self::Scale { field, source }
    }
}

/// Why an order add, cancel, execution or reduction was not lowered.
///
/// A type of its own rather than a sixth [`LoweringError`] variant, because
/// the sixth is not a refusal of one event. [`LoweringError`] is per-event:
/// the runtime counts it under its reason and takes the next event, and the
/// book the event belonged to goes on. An exhausted sequence ends the book on
/// this feed for the rest of the era. Counting it beside a value too precise
/// for its exponent would tell an operator to fix reference data, when the
/// only fix is a new era.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum OrderLoweringError {
    /// A refusal every lowered message can meet, counted under its reason.
    #[error(transparent)]
    Refused(#[from] LoweringError),

    /// The instrument's `Per-Instrument Seq` has stated `u32::MAX` in this
    /// era, so the delta has no number left to take.
    ///
    /// Refused rather than stamped `u32::MAX` again. A subscriber reads a
    /// repeated number as a duplicate and discards it, so a saturated series
    /// would stop the subscriber's book with no gap to report. Nothing is
    /// stamped, and every later order delta for the instrument meets this
    /// error until the era ends.
    #[error(
        "instrument {instrument_id}: Per-Instrument Seq has reached u32::MAX in this era; \
         restart the publisher to begin a new era"
    )]
    SequenceExhausted { instrument_id: u32 },
}
