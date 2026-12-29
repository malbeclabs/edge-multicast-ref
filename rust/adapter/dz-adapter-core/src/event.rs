//! What an adapter produces: one market event, resolved, in the venue's own
//! units.

use core::num::NonZeroU32;

use crate::instrument::InstrumentRef;
use crate::scalar::Scalar;

/// One market event, ready to be lowered onto the wire.
///
/// **Resolved, not raw.** An adapter emits the state its upstream has already
/// been folded into, never the upstream's own deltas: a venue quoting absolute
/// depth emits levels directly, a venue quoting increments keeps its own book
/// and emits the level that results. The book state machine stays with the
/// venue because it follows the venue's microstructure, and one existing
/// publisher deliberately runs two that are not converged. What crosses this
/// boundary is the outcome.
///
/// `#[non_exhaustive]` because feeds are added over time and a venue pinned to
/// an old tag must not be broken by a message type it does not emit. Adding a
/// variant is a minor version; adding a field to one is not, which is why the
/// market-by-order variants are absent rather than guessed — the codec crate
/// that fixes their fields does not exist yet, and specifying them against
/// nothing would buy a breaking change later.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Event<'a> {
    /// A two-sided top-of-book update.
    ///
    /// **Both sides are always stated**, and that is the whole point: `Update
    /// Flags` is derived from the pair above this boundary, so the byte cannot
    /// be authored here. A venue that only knows one side of its book does not
    /// have a quote to emit.
    ///
    /// There is no way to say *this side did not change*, because the wire has
    /// no way to carry it: `Update Flags` states which sides are **present**,
    /// not which moved. A quote that would restate the top unchanged is
    /// therefore not an event at all, and suppressing it belongs to the
    /// adapter, which is the layer holding the book — both existing publishers
    /// already do exactly that, one counting the suppressions and one
    /// deduplicating on the encoded top.
    Quote {
        instrument: InstrumentRef,
        /// The venue's own timestamp for this event, in nanoseconds.
        source_ts_ns: u64,
        bid: SideUpdate<'a>,
        ask: SideUpdate<'a>,
    },

    /// One execution.
    Trade {
        instrument: InstrumentRef,
        source_ts_ns: u64,
        px: Scalar<'a>,
        qty: Scalar<'a>,
        aggressor: Aggressor,
        /// The venue's own trade identifier, where it publishes one. Used for
        /// dedup across publishers, so it must be derived from what the venue
        /// assigned and never from a counter of our own.
        trade_id: Option<u64>,
        /// Session cumulative volume, where the venue publishes it.
        cumulative_volume: Option<Scalar<'a>>,
        flags: TradeFlags,
    },

    /// One price level's aggregate resting quantity, **after** the change.
    ///
    /// `qty` is absolute and never a delta, and a quantity of zero removes the
    /// level. A subscriber that added it to what it held would drift; one that
    /// missed a message is wrong at that price and correct everywhere else,
    /// which is what makes the loss bounded and detectable.
    Level {
        instrument: InstrumentRef,
        source_ts_ns: u64,
        side: Side,
        px: Scalar<'a>,
        /// Absolute aggregate quantity at `px`. Zero removes the level.
        qty: Scalar<'a>,
        /// Orders resting at this price, where the venue publishes it.
        order_count: Option<u16>,
        presence: Presence,
    },

    /// Bulk removal of levels.
    ///
    /// Not a resynchronisation signal: it says these levels are gone, not that
    /// the book is untrustworthy.
    Clear {
        instrument: InstrumentRef,
        source_ts_ns: u64,
        scope: ClearScope<'a>,
    },

    /// A volume-weighted average price over a trailing window of trades.
    ///
    /// The window is `(window_end_ns − window_ms, window_end_ns]`. A window
    /// with no trades has a `volume` of zero and carries over the last price,
    /// and the lowering marks that price synthetic. An instrument with no
    /// price yet has no event to emit.
    Vwap {
        instrument: InstrumentRef,
        /// The end of the window: a venue timestamp, in nanoseconds.
        window_end_ns: u64,
        /// The window length, in milliseconds.
        window_ms: NonZeroU32,
        /// When the price was computed, in nanoseconds.
        compute_ts_ns: u64,
        px: Scalar<'a>,
        /// The sum of trade quantity in the window. Zero: no trades.
        volume: Scalar<'a>,
        /// The inputs have not updated within the adapter's freshness window.
        stale: bool,
    },

    /// A derived price that the adapter states in full, for any midpoint
    /// method.
    ///
    /// The lowering writes each field as stated and derives nothing. The
    /// codec refuses a message that breaks a rule of the specification at the
    /// push, so a book method with a window or a volume never reaches the
    /// wire. A book method states a `window_ms` of zero and a zero `volume`.
    Midpoint {
        instrument: InstrumentRef,
        /// A `METHOD_*` value from the midpoint codec.
        method: u8,
        /// When the input was observed, in nanoseconds. Book method: the
        /// newest book state used. VWAP: the end of the window. Under an
        /// aggregated book or aggregated trades, on the clock that the
        /// registry section states.
        input_ts_ns: u64,
        /// When the price was computed, in nanoseconds.
        compute_ts_ns: u64,
        px: Scalar<'a>,
        /// VWAP: the window length in milliseconds. Otherwise zero.
        window_ms: u32,
        /// VWAP: the sum of trade quantity in the window. Otherwise zero.
        volume: Scalar<'a>,
        quality: MidpointQuality,
    },
}

/// One side of a two-sided quote: what rests there, or that nothing does.
///
/// **Two cases, because the wire has two states per side.** `Update Flags`
/// carries an *updated* bit and a *gone* bit for each side, and they are
/// mutually exclusive: a gone side is not an updated side. So the bit says the
/// side is present, not that it changed, and the pair of cases below is exactly
/// what the byte can express.
///
/// That is not a reading of the specification, which fixes the bit positions
/// and stops — it is what both existing publishers derive, independently, on
/// live feeds. One states the table in its own encoder as normative for its
/// feed and pins the absent side's zeros byte for byte; the other reaches the
/// same four values from whether each side of a truncated book is empty. A
/// third convention invented here would put this repository's lowering at odds
/// with both.
///
/// The consequence worth stating: a venue cannot say *unchanged*. See
/// [`Event::Quote`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SideUpdate<'a> {
    /// Nothing rests on this side: the book is one-sided, or empty, here.
    ///
    /// The lowering writes a zero price and quantity, which the specification
    /// requires — and which is why the flag is load-bearing rather than
    /// decorative. Zero is an in-range price on the wire, so a subscriber that
    /// ignores the flags reads a phantom quote at nothing. One publisher's
    /// encoder documents that hazard and holds it with a byte-level test.
    Gone,
    /// This side rests at the stated price and quantity.
    Present {
        px: Scalar<'a>,
        qty: Scalar<'a>,
        /// How many distinct upstreams contribute to this side, for a venue that
        /// aggregates several. `None` where the venue does not say — neither
        /// publisher exposes it on top-of-book today.
        ///
        /// **`Some(0)` is `None` said in a way that does not survive.** The
        /// wire's own value for *unavailable* on this field is zero, so a zero
        /// stated here is published as the absence and cannot be told from one
        /// afterwards: a subscriber reads the specification's *unavailable*, and
        /// a recorder writes a zero into a column whose honest value for "the
        /// venue did not say" is `NULL`. A side that is present has something
        /// resting on it, so an adapter with no number to state says `None`.
        source_count: Option<u16>,
    },
}

/// Which side of the book.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Side {
    Bid,
    Ask,
}

/// Which side the aggressor of a trade took.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Aggressor {
    /// The venue does not publish it. Not a default to reach for: a venue that
    /// publishes the side and states `Unknown` here has lost information every
    /// consumer of the trade feed wanted.
    Unknown,
    Buy,
    Sell,
}

/// The trade qualifiers the specification defines.
///
/// Three booleans rather than the wire's flags byte, for the same reason
/// [`SideUpdate`] is two cases rather than two bits: a venue that can write a
/// byte can write a bit nobody defined, and a byte a venue composes is a byte no
/// test compares against anything. Neither existing publisher sets a qualifier
/// today, so every one of these is reachable only through a venue that starts.
///
/// `sweep` keeps its externally defined name: it is what the field is called on
/// the wire and what the term means in the market it describes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct TradeFlags {
    /// A block trade.
    pub block: bool,
    /// An order that swept several levels.
    pub sweep: bool,
    /// A cross.
    pub cross: bool,
}

impl TradeFlags {
    /// No qualifier set: the ordinary trade.
    pub const NONE: Self = Self {
        block: false,
        sweep: false,
        cross: false,
    };
}

/// The `Quality Flags` of a midpoint, as booleans for the reason
/// [`TradeFlags`] gives.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct MidpointQuality {
    /// The inputs have not updated within the adapter's freshness window.
    pub stale: bool,
    /// Book methods only. A book had liquidity on one side.
    pub one_sided: bool,
    /// Book methods only. A book had `bid >= ask`.
    pub crossed_or_locked: bool,
    /// The price was not derived from the current inputs.
    pub synthetic: bool,
}

impl MidpointQuality {
    /// No flag set.
    pub const NONE: Self = Self {
        stale: false,
        one_sided: false,
        crossed_or_locked: false,
        synthetic: false,
    };
}

/// What a venue knows about whether a level existed before this update.
///
/// The wire's `Action` is derived from this and from the quantity, above this
/// boundary and in one place: **a quantity of zero is a removal and nothing
/// else can be**, and a non-zero quantity takes the hint below. The two pairings
/// the specification forbids — a removal carrying any other action, an action of
/// removal carrying quantity — are therefore not merely refused but
/// unrepresentable.
///
/// This is the one shipped defect this crate was shaped around, and it is the
/// one that genuinely reached live traffic. A publisher numbering the action
/// table from `New` instead of `Unknown` emitted every removal as a change
/// carrying zero: self-consistent, invisible to any test that encodes and
/// decodes, and quietly wrong for every consumer reading the field. It is fixed
/// there now, and the derivation that replaced it — zero is a removal, and
/// nothing else is — is the one the lowering above this boundary performs, for
/// every venue, once.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum Presence {
    /// The upstream does not distinguish an insertion from a change.
    ///
    /// Conformant, and the correct default: the specification defines this
    /// value for exactly this case, and it covers that ambiguity and nothing
    /// else. It is never a conformant answer for a removal, which is why a
    /// removal does not come through here at all.
    #[default]
    Unknown,
    /// No quantity rested at this price before.
    New,
    /// Some did.
    Change,
}

/// How much of a book a clear removes.
///
/// The specification forbids a clear bounded by one price from applying to both
/// sides — *"a bounded clear of both sides has no meaning two implementations
/// would agree on"* — and the codec refuses that pairing at the push. Here it
/// cannot be written: [`FromPrice`](Self::FromPrice) names one side, and there
/// is no variant that bounds both.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClearScope<'a> {
    /// Remove every level on one side.
    EntireSide(Side),
    /// Remove every level on both sides.
    BothSides,
    /// Remove every level on one side from `px` outward, inclusive.
    FromPrice { side: Side, px: Scalar<'a> },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_bounded_clear_of_both_sides_cannot_be_written() {
        // Not an assertion about a value — an assertion about the type. Every
        // scope that bounds by a price names exactly one side, so the pairing
        // the specification forbids has no representation to refuse.
        let bounded = ClearScope::FromPrice {
            side: Side::Bid,
            px: Scalar::text("100"),
        };
        match bounded {
            ClearScope::FromPrice { side, .. } => assert_eq!(side, Side::Bid),
            ClearScope::EntireSide(_) | ClearScope::BothSides => {
                panic!("constructed scope changed shape")
            }
        }
    }

    #[test]
    fn presence_defaults_to_the_conformant_value() {
        // A venue that does not think about this field gets the value the
        // specification defines for not knowing, not the first variant of a
        // table.
        assert_eq!(Presence::default(), Presence::Unknown);
    }

    #[test]
    fn trade_flags_default_to_none() {
        assert_eq!(TradeFlags::default(), TradeFlags::NONE);
    }

    #[test]
    fn a_quote_states_both_sides() {
        // The shape that makes `Update Flags` derivable: there is no way to
        // build a quote that leaves a side unsaid.
        let quote = Event::Quote {
            instrument: InstrumentRef::from_admission(0),
            source_ts_ns: 1,
            bid: SideUpdate::Present {
                px: Scalar::text("1.00"),
                qty: Scalar::text("5"),
                source_count: None,
            },
            ask: SideUpdate::Gone,
        };
        match quote {
            Event::Quote { bid, ask, .. } => {
                assert!(matches!(bid, SideUpdate::Present { .. }));
                assert_eq!(ask, SideUpdate::Gone);
            }
            _ => panic!("expected a quote"),
        }
    }

    #[test]
    fn a_side_has_exactly_the_two_states_the_wire_carries() {
        // Written as an exhaustive match rather than a count, so a third case
        // added later fails here — and the failure is the right one to have,
        // because a third case needs a wire state that does not exist. The
        // updated and gone bits are mutually exclusive per side, so a side is
        // present or it is not.
        for side in [
            SideUpdate::Gone,
            SideUpdate::Present {
                px: Scalar::text("1"),
                qty: Scalar::text("1"),
                source_count: None,
            },
        ] {
            let present = match side {
                SideUpdate::Gone => false,
                SideUpdate::Present { .. } => true,
            };
            assert_eq!(present, matches!(side, SideUpdate::Present { .. }));
        }
    }
}

/// Why an adapter no longer trusts its own book for one instrument.
///
/// **The venue's half of a reset reason, and only that half.** The wire's
/// reset-reason table has five values and two of them are a publisher talking
/// about itself: an integrity check that found its own book diverged, and a
/// venue-specific value documented out of band. Neither is anything an adapter
/// can state, so neither is here — the same asymmetry [`Presence`] has against
/// the action table, and for the same reason.
///
/// What a venue *can* say is that its upstream resynchronised the instrument
/// underneath it, or that it saw a gap in its own event stream. Those are
/// observations about the upstream, which is the half a venue owns.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum Desync {
    /// Something happened and the adapter cannot say what.
    ///
    /// Conformant, and the default: the wire defines this value for exactly
    /// this case. An adapter that knows which of the two below it has should
    /// say so, because an operator reads them differently — a venue resync is
    /// the venue's doing and a gap is ours to explain.
    #[default]
    Unspecified,
    /// The upstream venue reset or resynchronised this instrument.
    VenueResync,
    /// The adapter detected a gap in its upstream event stream.
    ///
    /// The one that costs the most to get wrong, and the reason this whole
    /// method exists: a delta that was never applied leaves every later
    /// absolute quantity at that price wrong for the rest of the era, not for
    /// one update. A subscriber that missed one level update is not corrected
    /// by the next.
    UpstreamGap,
}
