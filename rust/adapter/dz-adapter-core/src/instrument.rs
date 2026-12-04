//! The handle an adapter carries for an instrument, and what it declares to get
//! one.

use crate::scalar::Scalar;

/// An instrument the runtime has admitted, as the adapter refers to it.
///
/// **This is not an `Instrument ID`.** It is a dense index into the runtime's
/// own table, handed back by [`ListingSink::list`](crate::ListingSink::list) at
/// admission and carried in the adapter's per-symbol state so that the hot path
/// costs an array index rather than a hash of a venue ticker. The wire
/// `Instrument ID` is minted, persisted and published by the reference-data
/// owner. An event never names one: an adapter that could would name one that
/// was never published, and a subscriber resolving it would find nothing.
///
/// **The one exception is at listing.** A venue that already publishes stable
/// IDs may state one when it lists, through
/// [`ListingSink::list_stated`](crate::ListingSink::list_stated), and never in
/// an event. The reference-data owner still checks, stores and publishes it,
/// and hands back this handle for the adapter to carry.
///
/// What it guarantees, precisely: an event cannot express a wire identifier,
/// and an index the runtime does not hold is refused where the refusal can be
/// counted. It is a handle, not a capability — it carries no proof of its own
/// origin, and the constructor is public because the runtime that admits
/// instruments lives in another crate. The name says who may call it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct InstrumentRef(u32);

impl InstrumentRef {
    /// Mint a handle for an instrument that has just been admitted.
    ///
    /// **For the runtime that owns the admitted set.** An adapter obtains its
    /// handles from [`ListingSink::list`](crate::ListingSink::list) and calls
    /// this never; a call site inside an adapter is the thing to reject in
    /// review, and the name is what makes it visible there.
    #[must_use]
    pub const fn from_admission(index: u32) -> Self {
        Self(index)
    }

    /// The index this handle holds.
    #[must_use]
    pub const fn index(self) -> u32 {
        self.0
    }
}

/// What a venue knows about one instrument, and the runtime does not.
///
/// This is `InstrumentDefinition` minus the three fields the runtime owns: the
/// `Instrument ID` it mints, the `Source ID` from configuration, and the
/// `Manifest Seq` its reference-data cycle maintains. Everything left is a
/// property of the venue's own listing.
///
/// The two exponents are the exception to this crate's rule that a venue states
/// no scale: they are not a scaling decision, they are the declaration a
/// subscriber reads out of `InstrumentDefinition` to interpret every price and
/// quantity for this instrument. Stating them is the venue's job. *Applying*
/// them is not, which is why [`Scalar`] carries unconverted values and these are
/// the numbers it will be converted against.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InstrumentSpec<'a> {
    /// The venue's own ticker. Padded and truncated to the wire's width above
    /// this boundary, so an adapter states the symbol it has and does not
    /// count bytes.
    pub symbol: &'a str,
    /// The venue's own name for this instrument, where it is not
    /// [`symbol`](Self::symbol).
    ///
    /// `None` means the key is the stated `symbol`, **untruncated**, which is
    /// right for a venue whose ticker is both its display name and its key. A
    /// key is between 1 and 256 bytes and holds no NUL, and it never goes on
    /// the wire. The runtime reads it only when its reference data recalls
    /// instruments by venue key (`[refdata] identity = "venue_key"`), and then
    /// two instruments may share a truncated `Symbol` but never a key.
    pub venue_key: Option<&'a str>,
    /// The first leg of a multi-leg instrument, if it has one.
    pub leg1: Option<&'a str>,
    /// The second leg of a multi-leg instrument, if it has one.
    pub leg2: Option<&'a str>,
    pub asset_class: AssetClass,
    /// The decimal exponent every price for this instrument is carried at.
    pub price_exponent: i8,
    /// The decimal exponent every quantity for this instrument is carried at.
    pub qty_exponent: i8,
    pub market_model: MarketModel,
    /// The minimum price increment.
    pub tick_size: Scalar<'a>,
    /// The minimum quantity increment.
    pub lot_size: Scalar<'a>,
    /// The value of one contract, where the venue defines one.
    ///
    /// A field of the published definition, and distinct from
    /// [`quoted_per_contract`](Self::quoted_per_contract) below — that one is a
    /// conversion factor this boundary applies, this one is a number a
    /// subscriber reads.
    pub contract_value: Option<Scalar<'a>>,
    /// How much of the underlying **one contract is**, when the venue quotes
    /// per contract and the two exponents above describe the underlying.
    ///
    /// `None` — the ordinary case — means the venue's own numbers are already
    /// in the units the exponents describe, and nothing is converted.
    ///
    /// # Why this field has to exist
    ///
    /// The rest of this crate is built on [`Scalar`] carrying a value the
    /// runtime converts. But `Scalar::Fixed` states `mantissa × 10^exponent`,
    /// which is a *decimal* rescale and nothing else — and a venue that quotes
    /// a contract whose size is not a power of ten needs a conversion no
    /// exponent can express. Without this field such a venue has two ways to
    /// bridge the gap and no way to say which it took: state the wire's
    /// exponents and convert inside the adapter, or state its own units and
    /// hope. Both were tried, by two independent implementations of one venue,
    /// and they produced different bytes for the same book — with matching
    /// exponents, so nothing could see it.
    ///
    /// Converting inside the adapter is the worse of the two, and not by a
    /// little: the conversion is exact-or-refuse, and a refusal that happens
    /// inside a venue is a log line, while a refusal that happens above this
    /// boundary is counted by reason. That is the same argument that moved
    /// decimal scaling out of the venue, reaching the same conclusion about the
    /// same failure. So the venue states the factor and the layer above applies
    /// it.
    ///
    /// # What it means, exactly
    ///
    /// A price the adapter states is **per contract** and is divided by this;
    /// a quantity is **in contracts** and is multiplied by it. Both exactly, or
    /// the message is refused and counted. An adapter that sets this field
    /// states its prices and quantities in its own book's units and touches no
    /// scale at all, which is the whole point.
    pub quoted_per_contract: Option<Scalar<'a>>,
    /// Expiry as a nanosecond timestamp, for an instrument that has one.
    pub expiry_ns: Option<u64>,
    pub settle_type: SettleType,
    pub price_bound: PriceBound,
}

/// What kind of thing is being traded.
///
/// Mirrors the `Asset Class` table in the reference-data specification. A Rust
/// enumeration rather than the wire's `u8` so that a venue cannot state a value
/// outside the table, which is the failure the `Action` table already produced
/// on another feed: an encoder numbering a table from the wrong variant is
/// self-consistent, and therefore invisible to every round-trip test.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AssetClass {
    Unknown,
    CryptoSpot,
    PredictionBinary,
    PredictionScalar,
    PredictionCategorical,
    PerpetualFuture,
    /// A futures contract with a fixed expiry, which converges at delivery or
    /// final settlement rather than by funding.
    ///
    /// The top-of-book specification, and the feeds that take this value
    /// from it, bind two other fields to it: `Expiry` is never zero, and
    /// `Settle Type` is cash or physical. The runtime refuses a listing that
    /// states this class without both, so an adapter cannot publish a dated
    /// future a subscriber would read as never expiring. The midpoint feed
    /// binds only the expiry, and this workspace has no midpoint send path.
    DatedFuture,
}

/// How the venue matches.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MarketModel {
    Unknown,
    /// Central limit order book.
    Clob,
    /// Automated market maker.
    Amm,
}

/// How the instrument settles.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SettleType {
    /// The instrument does not settle.
    NotApplicable,
    Cash,
    Physical,
}

/// The range prices for this instrument may take.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PriceBound {
    Unbounded,
    /// Bounded to `[0, 1]`.
    UnitInterval,
    NonNegative,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_handle_returns_the_index_it_was_minted_from() {
        assert_eq!(InstrumentRef::from_admission(7).index(), 7);
    }

    #[test]
    fn handles_order_by_index() {
        // Ordered so a runtime can hold admitted instruments in a sorted
        // structure; the order is the admission order and means nothing else.
        assert!(InstrumentRef::from_admission(1) < InstrumentRef::from_admission(2));
    }
}
