//! The six value sets of this feed's order messages, each a type an encoder
//! can only fill from the specification's table.
//!
//! Each is a newtype over its wire byte with a private field, and not a Rust
//! `enum`, for one reason: **a decoder must keep a byte outside the table.**
//! Receivers accept any `u8` for `Cancel Reason`, new values may arrive
//! without a Schema Version bump, and reserved flag bits are for receivers to
//! ignore. The recorder decodes what a publisher sent, and a decoder that
//! hid an unassigned byte would hide the defect it exists to report. An `enum`
//! that could hold any byte would need a catch-all variant, and an encoder
//! could then name it.
//!
//! So an authored value comes only from a constant, or from `assigned`, which
//! returns `None` for a byte the table does not assign. A decoded value may
//! carry an unassigned byte. Each message's `defect` names it, and the builder
//! refuses it at the push, so no path puts a value outside the table on the
//! wire.
//!
//! `Side` and `Aggressor` are two types on purpose. `Side` numbers Bid from 0;
//! `Aggressor` numbers Buy from 1 and gives 0 to Unknown. Both are a `u8` on
//! the wire, and a `Side::BID` written into the aggressor field would read as
//! Unknown. As two types, that mistake does not compile.
//!
//! Every type has `ALL`, every value its table assigns, so a mirror of the
//! table elsewhere (the venue boundary's own enums) can be held to it in both
//! directions.

use core::ops::BitOr;

/// `OrderAdd` and `SnapshotOrder` `Side` (`market-by-order/spec.md`, the
/// `OrderAdd` and `SnapshotOrder` field tables).
///
/// Two values and no Unknown: every resting order is on one side of the book.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Side(u8);

impl Side {
    pub const BID: Self = Self(0);
    pub const ASK: Self = Self(1);
    /// Every value the table assigns, for a mirror to be held to.
    pub const ALL: [Self; 2] = [Self::BID, Self::ASK];

    /// The table's value for this byte, or `None` for a byte it does not
    /// assign. The only public way to build one from a byte.
    #[must_use]
    pub const fn assigned(byte: u8) -> Option<Self> {
        match byte {
            0 | 1 => Some(Self(byte)),
            _ => None,
        }
    }

    /// The byte on the wire.
    #[must_use]
    pub const fn get(self) -> u8 {
        self.0
    }

    /// Whether the table assigns this value. Always true of a value built from
    /// a constant or [`Self::assigned`]; a decoded one may say no.
    #[must_use]
    pub const fn is_assigned(self) -> bool {
        Self::assigned(self.0).is_some()
    }

    /// Whatever byte arrived, for a decoder. Crate-private, so only a decode
    /// can build a value the table does not assign.
    pub(crate) const fn from_wire(byte: u8) -> Self {
        Self(byte)
    }
}

/// `OrderExecute` `Aggressor Side`: which side's order took liquidity.
///
/// The same numbering as `Trade`'s `Aggressor Side`, so a trade and the
/// executions that make it state the aggressor with one table.
/// [`Self::UNKNOWN`] is the absent value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Aggressor(u8);

impl Aggressor {
    /// The publisher does not know which side took liquidity. The absent
    /// value.
    pub const UNKNOWN: Self = Self(0);
    /// A buy order took liquidity: it hit the ask.
    pub const BUY: Self = Self(1);
    /// A sell order took liquidity: it hit the bid.
    pub const SELL: Self = Self(2);
    /// Every value the table assigns, for a mirror to be held to.
    pub const ALL: [Self; 3] = [Self::UNKNOWN, Self::BUY, Self::SELL];

    /// The table's value for this byte, or `None` for a byte it does not
    /// assign. The only public way to build one from a byte.
    #[must_use]
    pub const fn assigned(byte: u8) -> Option<Self> {
        match byte {
            0..=2 => Some(Self(byte)),
            _ => None,
        }
    }

    /// The byte on the wire.
    #[must_use]
    pub const fn get(self) -> u8 {
        self.0
    }

    /// Whether the table assigns this value. Always true of a value built from
    /// a constant or [`Self::assigned`]; a decoded one may say no.
    #[must_use]
    pub const fn is_assigned(self) -> bool {
        Self::assigned(self.0).is_some()
    }

    /// Whatever byte arrived, for a decoder. Crate-private, so only a decode
    /// can build a value the table does not assign.
    pub(crate) const fn from_wire(byte: u8) -> Self {
        Self(byte)
    }
}

/// `OrderCancel` `Reason` (`market-by-order/spec.md`, the Cancel Reason
/// table). [`Self::UNKNOWN`] is the absent value.
///
/// The one value set here a receiver must accept any byte of: new reasons may
/// be defined without a Schema Version bump, and a receiver reads one it does
/// not know as Unknown. [`Self::or_unknown`] is that reading.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CancelReason(u8);

impl CancelReason {
    /// No reason available. The absent value.
    pub const UNKNOWN: Self = Self(0);
    /// The user cancelled the order.
    pub const USER_CANCEL: Self = Self(1);
    /// The venue expired it: post-only rejected on cross, a time limit, an
    /// unfilled immediate-or-cancel remainder.
    pub const VENUE_EXPIRE: Self = Self(2);
    /// The venue's self-trade prevention cancelled it.
    pub const SELF_TRADE: Self = Self(3);
    /// The venue's margin enforcement cancelled it.
    pub const MARGIN: Self = Self(4);
    /// The venue's risk-limit enforcement cancelled it.
    pub const RISK_LIMIT: Self = Self(5);
    /// A linked child or sibling order filled.
    pub const SIBLING_FILLED: Self = Self(6);
    /// Venue-specific, documented out of band.
    pub const OTHER: Self = Self(255);
    /// Every value the table assigns, for a mirror to be held to.
    pub const ALL: [Self; 8] = [
        Self::UNKNOWN,
        Self::USER_CANCEL,
        Self::VENUE_EXPIRE,
        Self::SELF_TRADE,
        Self::MARGIN,
        Self::RISK_LIMIT,
        Self::SIBLING_FILLED,
        Self::OTHER,
    ];

    /// The table's value for this byte, or `None` for a byte it does not
    /// assign. The only public way to build one from a byte.
    #[must_use]
    pub const fn assigned(byte: u8) -> Option<Self> {
        match byte {
            0..=6 | 255 => Some(Self(byte)),
            _ => None,
        }
    }

    /// The byte on the wire.
    #[must_use]
    pub const fn get(self) -> u8 {
        self.0
    }

    /// Whether the table assigns this value. Always true of a value built from
    /// a constant or [`Self::assigned`]; a decoded one may say no.
    #[must_use]
    pub const fn is_assigned(self) -> bool {
        Self::assigned(self.0).is_some()
    }

    /// What a subscriber acts on: an unassigned byte reads as
    /// [`Self::UNKNOWN`], as the specification tells a receiver to treat it.
    /// The decoded value keeps the byte; this is the reading of it.
    #[must_use]
    pub const fn or_unknown(self) -> Self {
        if self.is_assigned() {
            self
        } else {
            Self::UNKNOWN
        }
    }

    /// Whatever byte arrived, for a decoder. Crate-private, so only a decode
    /// can build a value the table does not assign.
    pub(crate) const fn from_wire(byte: u8) -> Self {
        Self(byte)
    }
}

/// `OrderAdd` and `SnapshotOrder` `Order Flags` (`market-by-order/spec.md`,
/// the Order Flags table): five named bits, and bits 5 to 7 reserved.
///
/// No absent value. [`Self::NONE`] states that every flag is clear, which is a
/// claim and not an absence.
///
/// No public constructor sets a reserved bit. A decoded value keeps one, since
/// a receiver must ignore it rather than refuse the message, and
/// [`Self::reserved_bits`] reports it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct OrderFlags(u8);

impl OrderFlags {
    /// Every flag clear.
    pub const NONE: Self = Self(0);
    /// Bit 0: post-only, rejected rather than crossed.
    pub const POST_ONLY: Self = Self(1 << 0);
    /// Bit 1: reduce-only, will not increase a position.
    pub const REDUCE_ONLY: Self = Self(1 << 1);
    /// Bit 2: hidden or iceberg; the quantity is the visible tip only.
    pub const HIDDEN: Self = Self(1 << 2);
    /// Bit 3: entered by a stop or trigger condition.
    pub const STOP: Self = Self(1 << 3);
    /// Bit 4: a child of a TWAP or other scheduled parent.
    pub const TWAP_CHILD: Self = Self(1 << 4);
    /// Every named bit, for a mirror to be held to.
    pub const ALL: [Self; 5] = [
        Self::POST_ONLY,
        Self::REDUCE_ONLY,
        Self::HIDDEN,
        Self::STOP,
        Self::TWAP_CHILD,
    ];
    /// The bits the table names.
    const NAMED: u8 = 0b0001_1111;

    /// Both sets of flags. `const`, so a lowering that maps one flag at a time
    /// can stay a `const fn`; `|` is the same.
    #[must_use]
    pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    /// Whether every bit of `other` is set here.
    #[must_use]
    pub const fn contains(self, other: Self) -> bool {
        self.0 & other.0 == other.0
    }

    /// The byte on the wire.
    #[must_use]
    pub const fn get(self) -> u8 {
        self.0
    }

    /// The reserved bits that are set, as a byte. Zero for every value built
    /// from the constants; a decoded one may say otherwise, and the message's
    /// `defect` names it.
    #[must_use]
    pub const fn reserved_bits(self) -> u8 {
        self.0 & !Self::NAMED
    }

    /// Whatever byte arrived, for a decoder. Crate-private, so only a decode
    /// can build a value the table does not assign.
    pub(crate) const fn from_wire(byte: u8) -> Self {
        Self(byte)
    }
}

impl BitOr for OrderFlags {
    type Output = Self;

    fn bitor(self, other: Self) -> Self {
        self.union(other)
    }
}

/// `OrderExecute` `Exec Flags` (`market-by-order/spec.md`, the Exec Flags
/// table): two named bits, and bits 2 to 7 reserved.
///
/// No absent value. [`Self::NONE`] states that the order was not fully
/// consumed and that the two sides were not one account.
///
/// No public constructor sets a reserved bit, as with [`OrderFlags`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ExecFlags(u8);

impl ExecFlags {
    /// Every flag clear.
    pub const NONE: Self = Self(0);
    /// Bit 0: this execution consumed the resting order, which leaves the book.
    pub const FULL_FILL: Self = Self(1 << 0);
    /// Bit 1: the aggressor and the resting order share an account, and the
    /// venue let them cross.
    pub const SELF_MATCH: Self = Self(1 << 1);
    /// Every named bit, for a mirror to be held to.
    pub const ALL: [Self; 2] = [Self::FULL_FILL, Self::SELF_MATCH];
    /// The bits the table names.
    const NAMED: u8 = 0b0000_0011;

    /// Both sets of flags. `const`, so a lowering that maps one flag at a time
    /// can stay a `const fn`; `|` is the same.
    #[must_use]
    pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    /// Whether every bit of `other` is set here.
    #[must_use]
    pub const fn contains(self, other: Self) -> bool {
        self.0 & other.0 == other.0
    }

    /// The byte on the wire.
    #[must_use]
    pub const fn get(self) -> u8 {
        self.0
    }

    /// The reserved bits that are set, as a byte. Zero for every value built
    /// from the constants; a decoded one may say otherwise, and the message's
    /// `defect` names it.
    #[must_use]
    pub const fn reserved_bits(self) -> u8 {
        self.0 & !Self::NAMED
    }

    /// Whatever byte arrived, for a decoder. Crate-private, so only a decode
    /// can build a value the table does not assign.
    pub(crate) const fn from_wire(byte: u8) -> Self {
        Self(byte)
    }
}

impl BitOr for ExecFlags {
    type Output = Self;

    fn bitor(self, other: Self) -> Self {
        self.union(other)
    }
}

/// `OrderReduce` `Reduce Flags` (`market-by-order/spec.md`, the Reduce Flags
/// table): one named bit, and bits 1 to 7 reserved.
///
/// No absent value. [`Self::NONE`] states that the order kept its queue
/// position, which is a claim and not an absence.
///
/// No public constructor sets a reserved bit, as with [`OrderFlags`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ReduceFlags(u8);

impl ReduceFlags {
    /// Every flag clear: the order keeps its queue position.
    pub const NONE: Self = Self(0);
    /// Bit 0: the matching engine moved the order to the back of the queue at
    /// its price.
    pub const POSITION_LOST: Self = Self(1 << 0);
    /// Every named bit, for a mirror to be held to.
    pub const ALL: [Self; 1] = [Self::POSITION_LOST];
    /// The bits the table names.
    const NAMED: u8 = 0b0000_0001;

    /// Both sets of flags. `const`, so a lowering that maps one flag at a time
    /// can stay a `const fn`; `|` is the same.
    #[must_use]
    pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    /// Whether every bit of `other` is set here.
    #[must_use]
    pub const fn contains(self, other: Self) -> bool {
        self.0 & other.0 == other.0
    }

    /// The byte on the wire.
    #[must_use]
    pub const fn get(self) -> u8 {
        self.0
    }

    /// The reserved bits that are set, as a byte. Zero for every value built
    /// from the constants; a decoded one may say otherwise, and the message's
    /// `defect` names it.
    #[must_use]
    pub const fn reserved_bits(self) -> u8 {
        self.0 & !Self::NAMED
    }

    /// Whatever byte arrived, for a decoder. Crate-private, so only a decode
    /// can build a value the table does not assign.
    pub(crate) const fn from_wire(byte: u8) -> Self {
        Self(byte)
    }
}

impl BitOr for ReduceFlags {
    type Output = Self;

    fn bitor(self, other: Self) -> Self {
        self.union(other)
    }
}
