//! What an adapter produces: one market event, resolved, in the venue's own
//! units.

use core::num::{NonZeroU64, NonZeroU8};

use crate::instrument::InstrumentRef;
use crate::intent::Intent;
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
/// The four order events keep that rule at a finer grain. An
/// [`OrderAdd`](Self::OrderAdd), [`OrderCancel`](Self::OrderCancel),
/// [`OrderExecute`](Self::OrderExecute) or [`OrderReduce`](Self::OrderReduce)
/// states a change the venue's own book has already made to one order, and the venue's book is still the one that
/// decides it: whether an order executed to zero still rests, and how a
/// trade's executions group, are the venue's to say.
///
/// [`Intent`](Self::Intent) is the exception to both rules, and says so. It is
/// an observed submission, not book state: an entry of a signed action the
/// venue saw before accepting it, which may never rest or trade. And it is the
/// one variant that may name no instrument: an account-wide schedule-cancel
/// names none, by its kind. Every other event names an instrument.
///
/// [`PerpStats`](Self::PerpStats) is not book state either. It is one poll's
/// statement of a perpetual's funding, open interest and marks, complete each
/// time, so there is nothing to fold and no delta to resolve.
///
/// `#[non_exhaustive]` because feeds are added over time and a venue pinned to
/// an old tag must not be broken by a message type it does not emit. Adding a
/// variant is a minor version; adding a field to one is not. The
/// market-by-order variants are here now, and their fields are the ones
/// `dz-edge-mbo` fixes: each field is one the wire carries, and nothing the
/// wire cannot carry is stated.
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
        /// The venue's own per-instrument book update counter for the state
        /// this quote shows, where the venue assigns one. `None` where it
        /// does not.
        ///
        /// It is what lets two paths of one channel be told apart from two
        /// updates: the venue assigns it, so every connection and every
        /// publisher reading the same book state reads the same number. That
        /// is also why it must be copied from what the venue sent and never
        /// derived from a counter of our own, for the reason
        /// [`Event::Trade`]'s `trade_id` states.
        ///
        /// **Stated whole; the lowering takes the wire's low 32 bits.** The
        /// rule for narrowing it belongs to the specification and is applied
        /// in one place, so an adapter cannot narrow it some other way. A
        /// counter whose low 32 bits are zero is published as zero, which the
        /// wire reads as *unavailable*, and that is what the specification
        /// requires rather than a loss this boundary could avoid.
        venue_update_id: Option<u64>,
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
        /// Set when this trade was a forced liquidation or an
        /// auto-deleveraging. `None` for every other trade, which then
        /// publishes exactly what it publishes today.
        ///
        /// **A field on the trade, not an event of its own.** The wire's
        /// `Liquidation` annotates one `Trade` and must share its datagram,
        /// and subscribers join the two on `Trade ID`. Stated here, the two
        /// cannot be divided: the runtime lowers the trade, builds the
        /// liquidation from what it lowered, and pushes the two as a pair.
        /// Under the threaded model they are one event, deduped once.
        ///
        /// **The `Trade ID` is this trade's own `trade_id`**, so the join key
        /// cannot disagree with the trade it annotates. A trade with no
        /// `trade_id` still publishes its liquidation, with `Trade ID` 0, right
        /// after it: the trade must reach the tape either way.
        ///
        /// A venue that learns of the liquidation after the trade holds the
        /// trade until it knows, as it holds a block, and releases it from
        /// `on_payload` or `on_tick`. The runtime holds nothing.
        liquidation: Option<Liquidation<'a>>,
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

    /// A new order rests in the book.
    ///
    /// **What a venue may leave unstated.** `source_ts_ns` may be 0, which
    /// publishes 0, read as no time. `flags` may be [`OrderFlags::NONE`], which
    /// publishes 0 and so claims every flag is clear: the wire has no way to
    /// say a flag is unknown. The order ID, side, price and quantity cannot be
    /// left out. A book without order identities is not a market-by-order
    /// book, and the wire's `Order ID` must be unique per instrument within an
    /// era.
    OrderAdd {
        instrument: InstrumentRef,
        /// When the order entered the book, in the venue's time: the wire's
        /// `Enter Timestamp`. 0 where the venue states none.
        ///
        /// One field for both times because, for an add, they are one: the
        /// order enters the book at the event. The runtime reads
        /// `source_ts_ns` off every event for the venue-to-receive latency.
        source_ts_ns: u64,
        /// The venue's own identifier for the order, copied and never minted.
        order_id: u64,
        side: Side,
        px: Scalar<'a>,
        /// The quantity resting at entry: after any fill on entry, never the
        /// size submitted.
        qty: Scalar<'a>,
        flags: OrderFlags,
    },

    /// An order left the book without a further execution.
    ///
    /// No side and no price, because the wire's `OrderCancel` carries
    /// neither: a field stated here and dropped above is a field no test
    /// compares with anything. A subscriber finds both by the order ID.
    ///
    /// **What a venue may leave unstated.** `source_ts_ns` may be 0, which
    /// publishes 0. `reason` may be [`CancelReason::Unknown`], which publishes
    /// the wire's own Unknown. The order ID cannot be left out.
    OrderCancel {
        instrument: InstrumentRef,
        /// When the order left the book, in the venue's time.
        source_ts_ns: u64,
        /// The resting order that left.
        order_id: u64,
        reason: CancelReason,
    },

    /// A resting order was hit, in part or in full.
    ///
    /// **`flags.full_fill` is the venue's statement, never derived.** The
    /// wire's bit says the order left the book, and only the venue knows when
    /// its book removes an order. A venue whose book keeps an order executed
    /// to zero until a later cancel exists: derived from a remaining quantity
    /// of zero, the bit would have subscribers drop that order at the execute
    /// while the venue's own snapshots still carry it.
    ///
    /// **No trade is derived from executions.** A venue with a trade concept
    /// states its [`Event::Trade`] beside these, sharing the `trade_id`.
    ///
    /// **What a venue may leave unstated.** `source_ts_ns` may be 0, which
    /// publishes 0. `aggressor` may be [`Aggressor::Unknown`], which publishes
    /// the wire's Unknown. `trade_id` may be `None`, which publishes 0, read as
    /// a publisher that does not group executions into trades. `flags` may be
    /// [`ExecFlags::NONE`], which claims the order did not leave the book and
    /// the two sides were not one account. The order ID, price and quantity
    /// cannot be left out.
    OrderExecute {
        instrument: InstrumentRef,
        /// When the execution happened, in the venue's time.
        source_ts_ns: u64,
        /// The resting order this execution hit.
        order_id: u64,
        /// The execution price, which need not be the order's own.
        px: Scalar<'a>,
        /// The quantity this execution filled.
        qty: Scalar<'a>,
        aggressor: Aggressor,
        /// The venue's trade identifier that groups this execution with the
        /// others of one trade, and with that trade's `Event::Trade`. Copied
        /// from the venue and never minted, for the reason
        /// [`Event::Trade`]'s `trade_id` states.
        trade_id: Option<u64>,
        flags: ExecFlags,
    },

    /// A resting order's quantity decreased, and no trade occurred: a user
    /// decreased its size, or the venue decreased a reduce-only order to fit
    /// the position. The wire's `OrderReduce`, market-by-order 3.6.0.
    ///
    /// **`new_qty` is what remains, never the amount taken off.** It must be
    /// greater than zero and less than the order's remaining quantity before
    /// the decrease. A decrease to zero is an [`Event::OrderCancel`], and an
    /// increase is an [`Event::OrderCancel`] then an [`Event::OrderAdd`]. The
    /// lowering refuses a zero; the publisher's book refuses one that is not a
    /// decrease.
    ///
    /// **`flags.position_lost` is the venue's statement, never derived.** Only
    /// the venue's matching engine knows whether the decrease sent the order to
    /// the back of its queue, and the specification requires the bit set when
    /// it did and clear when it did not.
    ///
    /// **A venue that cannot tell a decrease with no trade from a fill** sends
    /// [`Event::OrderExecute`] with `trade_id` `None` and
    /// [`Aggressor::Unknown`] instead, and states that in its feed's
    /// documentation, as the specification requires.
    ///
    /// **What a venue may leave unstated.** `source_ts_ns` may be 0, which
    /// publishes 0. `flags` may be [`ReduceFlags::NONE`], which claims the
    /// order kept its queue position. The order ID and the new quantity cannot
    /// be left out.
    OrderReduce {
        instrument: InstrumentRef,
        /// When the decrease happened, in the venue's time.
        source_ts_ns: u64,
        /// The resting order whose quantity decreased.
        order_id: u64,
        /// The order's remaining quantity after the decrease.
        new_qty: Scalar<'a>,
        flags: ReduceFlags,
    },

    /// An order intent: one entry of a signed action the venue observed before
    /// it was accepted. Not book state, and not an execution.
    ///
    /// **Borrowed, so `Event` does not grow.** An [`Intent`] is 224 bytes, and
    /// every event passes by value through every sink and the publisher, so
    /// holding it here would cost every event of every feed 72 bytes for a
    /// feed most publishers do not send. An adapter builds the `Intent` on its
    /// stack, emits a reference, and builds the next. `event_does_not_grow`
    /// pins the size.
    ///
    /// **One variant with a kind, not five.** The five intents share their
    /// core fields, and the runtime routes every one by
    /// [`Intent::instrument`], whatever its kind.
    Intent(&'a Intent<'a>),

    /// One perpetual's statistics, from one poll of the venue: what it
    /// reports, and nothing derived.
    ///
    /// Not book state either: a complete statement of the instrument's
    /// funding, open interest and marks, which the next poll restates in full.
    /// One event per perpetual per poll, all from the one `on_payload` that
    /// read the poll, so a pass of many instruments is many events.
    ///
    /// **What a venue may leave unstated.** Any value may be momentarily
    /// unavailable, so every value is an `Option`, and `None` publishes the
    /// wire's `0`, which the specification reads as unavailable:
    ///
    /// | Value | Absent |
    /// |---|---|
    /// | the six prices | `None` publishes `0` |
    /// | open interest, the day's base and notional volume | `None` publishes `0` |
    /// | funding, predicted funding, premium | `None` publishes `0` |
    /// | the funding interval, the next funding time | `None` publishes `0`; `Some(0)` cannot be written |
    ///
    /// The instrument and the fetch time cannot be left out: there is no
    /// message without an instrument, and the fetch always happened.
    ///
    /// **A stated zero publishes as unavailable.** The wire has one `0` for
    /// both, and a [`Scalar`] cannot be tested for zero, so a venue that
    /// states a funding rate of exactly zero publishes what a venue that
    /// states none does.
    ///
    /// **A rate goes in as the venue's text.** A rate the venue sends as a
    /// decimal string is stated as [`Scalar::Text`], so the lowering converts
    /// it exactly at the specification's fixed exponent. Parsed to `f64`
    /// first, it is already rounded.
    PerpStats {
        instrument: InstrumentRef,
        /// Borrowed, so this variant adds a reference to `Event` and not
        /// fourteen fields. An adapter builds the struct on its stack, emits
        /// a reference, and builds the next instrument's.
        stats: &'a PerpStats<'a>,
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

/// What the wire's `Liquidation` adds to its trade: who was closed out, how,
/// and at what mark.
///
/// Fields rather than the wire's bytes, for the reason [`TradeFlags`] is
/// three booleans: a venue that can write a byte can write a bit nobody
/// defined. The lowering maps each field onto the codec's table in one place.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Liquidation<'a> {
    /// Which position was liquidated. Bit 0 of `Liquidation Flags`.
    pub liquidated: LiquidatedSide,
    /// An auto-deleveraging rather than a liquidation. Bit 1.
    pub adl: bool,
    /// How the venue closed the position. [`LiquidationMethod::Unknown`],
    /// the default, where it does not say.
    pub method: LiquidationMethod,
    /// The mark price at liquidation, where the venue states one. Scaled by
    /// the instrument's price exponent, as the trade's price is. `None` is
    /// published as 0: the wire states no absent value for it.
    pub mark_px: Option<Scalar<'a>>,
    /// The liquidated account, where the venue states one. `None` is
    /// published as twenty zero bytes: the wire states no absent value for it.
    pub user: Option<[u8; 20]>,
}

/// Which position a liquidation closed.
///
/// No unknown, because the wire's bit has none: a venue that reports a
/// liquidation and not its side cannot state this field honestly.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LiquidatedSide {
    /// A long position.
    Long,
    /// A short position.
    Short,
}

/// How a venue closed a liquidated position: the wire's `Method`.
///
/// Not `#[non_exhaustive]`: a venue only constructs it, and the lowering
/// matches it exhaustively, so a method the wire adds is a compile error where
/// a decision is due.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum LiquidationMethod {
    /// The venue does not say. The wire's own value for that, and the default.
    #[default]
    Unknown,
    /// Closed against the market.
    Market,
    /// Taken over by a backstop.
    Backstop,
}

/// The order qualifiers the market-by-order specification defines.
///
/// Five booleans rather than the wire's flags byte, for the reason
/// [`TradeFlags`] is three: a venue that can write a byte can write a bit
/// nobody defined. The lowering maps each onto its wire bit in one place.
///
/// No unknown. [`OrderFlags::NONE`] states that every flag is clear, which is
/// what the wire's 0 says too.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct OrderFlags {
    /// Post-only: rejected rather than crossed.
    pub post_only: bool,
    /// Reduce-only: will not increase a position.
    pub reduce_only: bool,
    /// Hidden or iceberg: the quantity stated is the visible part only.
    pub hidden: bool,
    /// Entered by a stop or trigger condition.
    pub stop: bool,
    /// A child of a TWAP or other scheduled parent.
    pub twap_child: bool,
}

impl OrderFlags {
    /// No qualifier set: the ordinary resting order.
    pub const NONE: Self = Self {
        post_only: false,
        reduce_only: false,
        hidden: false,
        stop: false,
        twap_child: false,
    };
}

/// Why an order left the book: the wire's `Cancel Reason`.
///
/// Not `#[non_exhaustive]`: a venue only constructs it, and the lowering and
/// the record writer match it exhaustively, so a reason the wire adds is a
/// compile error where a decision is due. [`Aggressor`] and [`Presence`]
/// follow the same rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum CancelReason {
    /// The venue does not say. The wire's own value for that, and the default.
    #[default]
    Unknown,
    /// The user cancelled the order.
    UserCancel,
    /// The venue expired it: post-only rejected on cross, a time limit, an
    /// unfilled immediate-or-cancel remainder.
    VenueExpire,
    /// The venue's self-trade prevention cancelled it.
    SelfTrade,
    /// The venue's margin enforcement cancelled it.
    Margin,
    /// The venue's risk-limit enforcement cancelled it.
    RiskLimit,
    /// A linked child or sibling order filled.
    SiblingFilled,
    /// A reason of the venue's own, documented out of band.
    ///
    /// The venue's to state, unlike the extra values of the reset reason,
    /// which describe the publisher and so are absent from [`Desync`].
    Other,
}

/// The execution qualifiers the market-by-order specification defines.
///
/// Booleans rather than a byte, for the reason [`OrderFlags`] gives.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct ExecFlags {
    /// The execution consumed the order, and it has left the venue's book.
    /// Stated by the venue: see [`Event::OrderExecute`].
    pub full_fill: bool,
    /// The aggressor and the resting order belong to one account, and the
    /// venue let them cross.
    pub self_match: bool,
}

impl ExecFlags {
    /// No qualifier set: a partial fill between two accounts.
    pub const NONE: Self = Self {
        full_fill: false,
        self_match: false,
    };
}

/// The reduction qualifiers the market-by-order specification defines.
///
/// A boolean rather than a byte, for the reason [`OrderFlags`] gives.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct ReduceFlags {
    /// The venue's matching engine moved the order to the back of the queue
    /// at its price. Stated by the venue: see [`Event::OrderReduce`].
    pub position_lost: bool,
}

impl ReduceFlags {
    /// No qualifier set: the order keeps its queue position.
    pub const NONE: Self = Self {
        position_lost: false,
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

/// What one poll says about one perpetual. Every value the venue may lack is
/// an `Option`, and `None` publishes the wire's marker for "unavailable".
///
/// `#[non_exhaustive]`: the wire appends fields within its major version, and
/// a field added here must not break every venue that builds one. A venue
/// starts from [`PerpStats::fetched_at`] and sets what it has. Unlike
/// [`RestingOrder`](crate::RestingOrder), which a venue builds as a literal.
///
/// No field the wire cannot carry, and nothing derived: the specification
/// relays what the venue states. Prices are at the instrument's price
/// exponent on the wire and quantities at its quantity exponent; the three
/// rates and the notional are at exponents the specification fixes, which no
/// instrument definition changes. The lowering applies both.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct PerpStats<'a> {
    /// When this poll's data was fetched, on our clock: the payload's
    /// `recv_ts_ns`. The wire's `Source Timestamp`, but never the venue's
    /// time. Every event of one poll states the same value, so a subscriber
    /// can tell passes apart, and a replay is exact.
    pub fetched_ts_ns: u64,
    /// The funding period's length, in whole hours.
    pub funding_interval_hours: Option<NonZeroU8>,
    /// The mark price.
    pub mark_px: Option<Scalar<'a>>,
    /// The oracle price.
    pub oracle_px: Option<Scalar<'a>>,
    /// The poll's mid, as the venue states it, not one taken from a book.
    pub mid_px: Option<Scalar<'a>>,
    /// The previous day's reference price.
    pub prev_day_px: Option<Scalar<'a>>,
    /// The impact bid price.
    pub impact_bid_px: Option<Scalar<'a>>,
    /// The impact ask price.
    pub impact_ask_px: Option<Scalar<'a>>,
    /// Open interest, in base units.
    pub open_interest: Option<Scalar<'a>>,
    /// The day's volume, in base units.
    pub day_base_volume: Option<Scalar<'a>>,
    /// The day's volume, in the quote currency. Not a size, so no contract
    /// factor applies to it.
    pub day_notional_volume: Option<Scalar<'a>>,
    /// The current funding rate. Dimensionless, as the venue states it:
    /// `0.0000125`, not a percent. May be negative.
    pub funding: Option<Scalar<'a>>,
    /// The next interval's predicted funding rate, dimensionless. May be
    /// negative.
    pub predicted_funding: Option<Scalar<'a>>,
    /// The mark's premium over the oracle, dimensionless. May be negative.
    pub premium: Option<Scalar<'a>>,
    /// The next funding boundary, nanoseconds since the Unix epoch.
    pub next_funding_ts_ns: Option<NonZeroU64>,
}

impl PerpStats<'_> {
    /// Fetched at `fetched_ts_ns`, and nothing else stated yet.
    ///
    /// The one way to build this struct outside this crate, so a field the
    /// wire adds later starts as `None` in every venue that predates it.
    #[must_use]
    pub const fn fetched_at(fetched_ts_ns: u64) -> Self {
        Self {
            fetched_ts_ns,
            funding_interval_hours: None,
            mark_px: None,
            oracle_px: None,
            mid_px: None,
            prev_day_px: None,
            impact_bid_px: None,
            impact_ask_px: None,
            open_interest: None,
            day_base_volume: None,
            day_notional_volume: None,
            funding: None,
            predicted_funding: None,
            premium: None,
            next_funding_ts_ns: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `size_of::<Event>()` on a 64-bit target at `45b321f1`, the base this
    /// variant was added on. Every event is passed by value, so a variant
    /// that grows it costs every feed.
    #[cfg(target_pointer_width = "64")]
    const EVENT_SIZE_AT_BASE: usize = 152;

    #[test]
    #[cfg(target_pointer_width = "64")]
    fn event_does_not_grow() {
        assert_eq!(core::mem::size_of::<Event<'_>>(), EVENT_SIZE_AT_BASE);
    }

    #[test]
    fn fetched_at_states_nothing_else() {
        // A venue starts here and sets what it has, so anything this sets
        // beyond the fetch time is a value the venue never stated, published
        // as if it had.
        let stats = PerpStats::fetched_at(1_700_000_000_000_000_013);
        let PerpStats {
            fetched_ts_ns,
            funding_interval_hours,
            mark_px,
            oracle_px,
            mid_px,
            prev_day_px,
            impact_bid_px,
            impact_ask_px,
            open_interest,
            day_base_volume,
            day_notional_volume,
            funding,
            predicted_funding,
            premium,
            next_funding_ts_ns,
        } = stats;
        assert_eq!(fetched_ts_ns, 1_700_000_000_000_000_013);
        assert_eq!(funding_interval_hours, None);
        assert_eq!(next_funding_ts_ns, None);
        for (name, value) in [
            ("mark_px", mark_px),
            ("oracle_px", oracle_px),
            ("mid_px", mid_px),
            ("prev_day_px", prev_day_px),
            ("impact_bid_px", impact_bid_px),
            ("impact_ask_px", impact_ask_px),
            ("open_interest", open_interest),
            ("day_base_volume", day_base_volume),
            ("day_notional_volume", day_notional_volume),
            ("funding", funding),
            ("predicted_funding", predicted_funding),
            ("premium", premium),
        ] {
            assert_eq!(value, None, "{name}");
        }
    }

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
    fn liquidation_method_defaults_to_unknown() {
        // A venue that does not state the method publishes the wire's
        // unknown, not the first method of the table.
        assert_eq!(LiquidationMethod::default(), LiquidationMethod::Unknown);
    }

    #[test]
    fn cancel_reason_defaults_to_unknown() {
        // A venue that does not state the reason publishes the wire's
        // unknown, not the first reason of the table.
        assert_eq!(CancelReason::default(), CancelReason::Unknown);
    }

    #[test]
    fn order_and_exec_flags_default_to_none() {
        assert_eq!(OrderFlags::default(), OrderFlags::NONE);
        assert_eq!(ExecFlags::default(), ExecFlags::NONE);
        assert_eq!(ReduceFlags::default(), ReduceFlags::NONE);
        assert_eq!(
            ReduceFlags::NONE,
            ReduceFlags {
                position_lost: false
            }
        );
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
            venue_update_id: None,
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
