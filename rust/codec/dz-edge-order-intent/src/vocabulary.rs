//! The five value sets of this feed's messages, each a type an encoder can
//! only fill from the specification's table.
//!
//! Each is a newtype over its wire byte with a private field, and not a Rust
//! `enum`, for one reason: **a decoder must keep a byte outside the table.**
//! A receiver must not reject a message over an unrecognized value; it reads
//! it as the field's unknown member, and may keep the raw byte for logging.
//! The recorder decodes what a publisher sent, and a decoder that hid an
//! unassigned byte would hide the defect it exists to report. An `enum` that
//! could hold any byte would need a catch-all variant, and an encoder could
//! then name it.
//!
//! So an authored value comes only from a constant, or from `assigned`, which
//! returns `None` for a byte the table does not assign. A decoded value may
//! carry an unassigned byte. Each message's `defect` names it, and the builder
//! refuses it at the push, so no path puts a value outside the table on the
//! wire. `or_unknown` is how a subscriber reads a decoded value.
//!
//! [`Side`] is not market-by-order's `Side`. The two agree on 0 (bid) and 1
//! (ask), so a reader of both feeds decodes buy and sell identically, and this
//! table adds 2 (unknown). Its unknown member is 2 and not 0, because 0 is a
//! real side here. No flag is shared either: reduce-only is bit 0 of this
//! feed's `Event Flags` and bit 1 of market-by-order's `Order Flags`.
//!
//! Every type has `ALL`, every value its table assigns, so a mirror of the
//! table elsewhere (the venue boundary's own enums) can be held to it in both
//! directions.

use core::ops::BitOr;

/// `OrderNew` and `OrderModify` `Side` (`order-intent/spec.md`, Enumerations
/// and Flags). [`Self::UNKNOWN`] is the absent value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Side(u8);

impl Side {
    /// Bid, a buy.
    pub const BID: Self = Self(0);
    /// Ask, a sell.
    pub const ASK: Self = Self(1);
    /// The publisher does not know the side. The absent value, and what an
    /// unrecognized byte reads as.
    pub const UNKNOWN: Self = Self(2);
    /// Every value the table assigns, for a mirror to be held to.
    pub const ALL: [Self; 3] = [Self::BID, Self::ASK, Self::UNKNOWN];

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

    /// What a subscriber acts on: an unassigned byte reads as
    /// [`Self::UNKNOWN`], 2 and not 0, as the specification tells a receiver
    /// to treat it. The decoded value keeps the byte; this is the reading of
    /// it.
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

/// `OrderNew` and `OrderModify` `Order Type`. [`Self::UNKNOWN`] is the absent
/// value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct OrderType(u8);

impl OrderType {
    /// The publisher does not know the order type. The absent value, and what
    /// an unrecognized byte reads as.
    pub const UNKNOWN: Self = Self(0);
    /// A limit order.
    pub const LIMIT: Self = Self(1);
    /// A trigger order that becomes a market order when it fires.
    pub const TRIGGER_MARKET: Self = Self(2);
    /// A trigger order that becomes a limit order when it fires.
    pub const TRIGGER_LIMIT: Self = Self(3);
    /// Every value the table assigns, for a mirror to be held to.
    pub const ALL: [Self; 4] = [
        Self::UNKNOWN,
        Self::LIMIT,
        Self::TRIGGER_MARKET,
        Self::TRIGGER_LIMIT,
    ];

    /// The table's value for this byte, or `None` for a byte it does not
    /// assign. The only public way to build one from a byte.
    #[must_use]
    pub const fn assigned(byte: u8) -> Option<Self> {
        match byte {
            0..=3 => Some(Self(byte)),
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
    /// [`Self::UNKNOWN`]. The decoded value keeps the byte; this is the
    /// reading of it.
    #[must_use]
    pub const fn or_unknown(self) -> Self {
        if self.is_assigned() {
            self
        } else {
            Self::UNKNOWN
        }
    }

    /// Whether this is trigger-market or trigger-limit.
    ///
    /// Three rules turn on it: `Trigger Price` is meaningful only for a
    /// trigger order, and `Event Flags` bits 1 (take-profit) and 2 (stop-loss)
    /// only describe one. The order type, not a zero trigger price, is the
    /// discriminator. False for [`Self::UNKNOWN`] and for any unassigned byte.
    #[must_use]
    pub const fn is_trigger(self) -> bool {
        matches!(self.0, 2 | 3)
    }

    /// Whatever byte arrived, for a decoder. Crate-private, so only a decode
    /// can build a value the table does not assign.
    pub(crate) const fn from_wire(byte: u8) -> Self {
        Self(byte)
    }
}

/// `OrderNew` and `OrderModify` `TIF`, the time in force. [`Self::UNKNOWN`] is
/// the absent value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TimeInForce(u8);

impl TimeInForce {
    /// The publisher does not know the time in force. The absent value, and
    /// what an unrecognized byte reads as.
    pub const UNKNOWN: Self = Self(0);
    /// Good till cancelled.
    pub const GTC: Self = Self(1);
    /// Immediate or cancel.
    pub const IOC: Self = Self(2);
    /// Add liquidity only: post-only.
    pub const ALO: Self = Self(3);
    /// Every value the table assigns, for a mirror to be held to.
    pub const ALL: [Self; 4] = [Self::UNKNOWN, Self::GTC, Self::IOC, Self::ALO];

    /// The table's value for this byte, or `None` for a byte it does not
    /// assign. The only public way to build one from a byte.
    #[must_use]
    pub const fn assigned(byte: u8) -> Option<Self> {
        match byte {
            0..=3 => Some(Self(byte)),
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
    /// [`Self::UNKNOWN`]. The decoded value keeps the byte; this is the
    /// reading of it.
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

/// `OrderNew` and `OrderModify` `Grouping`: how a take-profit or stop-loss
/// order is tied to others. [`Self::NA`] is the absent value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Grouping(u8);

impl Grouping {
    /// Not applicable. The absent value, and what an unrecognized byte reads
    /// as.
    pub const NA: Self = Self(0);
    /// Take-profit and stop-loss orders tied to a parent order.
    pub const NORMAL_TPSL: Self = Self(1);
    /// Take-profit and stop-loss orders tied to a position.
    pub const POSITION_TPSL: Self = Self(2);
    /// Every value the table assigns, for a mirror to be held to.
    pub const ALL: [Self; 3] = [Self::NA, Self::NORMAL_TPSL, Self::POSITION_TPSL];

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

    /// What a subscriber acts on: an unassigned byte reads as [`Self::NA`].
    /// The decoded value keeps the byte; this is the reading of it.
    #[must_use]
    pub const fn or_unknown(self) -> Self {
        if self.is_assigned() {
            self
        } else {
            Self::NA
        }
    }

    /// Whatever byte arrived, for a decoder. Crate-private, so only a decode
    /// can build a value the table does not assign.
    pub(crate) const fn from_wire(byte: u8) -> Self {
        Self(byte)
    }
}

/// `Event Flags`, on all five messages (`order-intent/spec.md`, the Event
/// Flags table): eight named bits, and no reserved bit.
///
/// No absent value. [`Self::NONE`] states that every flag is clear, which is a
/// claim and not an absence.
///
/// Which bits apply depends on the message type, not on the byte, so that is
/// each message's `defect` to judge. The three cancel types use bits 3, 4 and
/// 5 only; `OrderNew` every bit but 6; `OrderModify` all eight.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct EventFlags(u8);

impl EventFlags {
    /// Every flag clear.
    pub const NONE: Self = Self(0);
    /// Bit 0: reduce-only, the order will not increase a position.
    pub const REDUCE_ONLY: Self = Self(1 << 0);
    /// Bit 1: the trigger is a take-profit. Never with bit 2, and only on a
    /// trigger order type.
    pub const TRIGGER_IS_TP: Self = Self(1 << 1);
    /// Bit 2: the trigger is a stop-loss. Never with bit 1, and only on a
    /// trigger order type.
    pub const TRIGGER_IS_SL: Self = Self(1 << 2);
    /// Bit 3: the `Signer` is zeroed, because recovery failed or was not
    /// attempted. The message is an unauthenticated observation.
    pub const SIGNER_UNVERIFIED: Self = Self(1 << 3);
    /// Bit 4: the `Vault` is a real vault address, which tells a present
    /// all-zero vault from an absent one.
    pub const VAULT_PRESENT: Self = Self(1 << 4);
    /// Bit 5: the `Action Tag` came from the venue's fallback derivation.
    pub const FALLBACK_ACTION_TAG: Self = Self(1 << 5);
    /// Bit 6, `OrderModify` only: the modify targets the `Target Client Order
    /// ID`, not the `Target Order ID`.
    pub const TARGET_BY_CLIENT_ID: Self = Self(1 << 6);
    /// Bit 7: the primary client order ID is present. `Client Order ID` in
    /// `OrderNew`, `New Client Order ID` in `OrderModify`.
    pub const CLIENT_ORDER_ID_PRESENT: Self = Self(1 << 7);
    /// Every named bit, for a mirror to be held to.
    pub const ALL: [Self; 8] = [
        Self::REDUCE_ONLY,
        Self::TRIGGER_IS_TP,
        Self::TRIGGER_IS_SL,
        Self::SIGNER_UNVERIFIED,
        Self::VAULT_PRESENT,
        Self::FALLBACK_ACTION_TAG,
        Self::TARGET_BY_CLIENT_ID,
        Self::CLIENT_ORDER_ID_PRESENT,
    ];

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

    /// Whatever byte arrived, for a decoder. Crate-private like the others',
    /// though every byte is a set of named bits: which of them a message may
    /// carry is that message's `defect` to judge.
    pub(crate) const fn from_wire(byte: u8) -> Self {
        Self(byte)
    }
}

impl BitOr for EventFlags {
    type Output = Self;

    fn bitor(self, other: Self) -> Self {
        self.union(other)
    }
}

/// How a subscriber reads `Event Flags` bits 1 and 2 of an `OrderNew` or an
/// `OrderModify`: the trigger's take-profit or stop-loss role.
///
/// A reading, not a wire value, so a plain `enum`: every case is something a
/// receiver concludes, and none is a byte a decoder must keep.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TriggerRole {
    /// Neither role: both bits clear, both set (which a receiver must treat as
    /// neither), or an order that is not a trigger order, on which the bits
    /// mean nothing.
    Unspecified,
    /// Bit 1 alone, on a trigger order.
    TakeProfit,
    /// Bit 2 alone, on a trigger order.
    StopLoss,
}

impl TriggerRole {
    /// The receiver's rule for bits 1 and 2: meaningful only on a trigger
    /// order type, and both set reads as neither.
    pub(crate) const fn read(flags: EventFlags, order_type: OrderType) -> Self {
        if !order_type.is_trigger() {
            return Self::Unspecified;
        }
        match (
            flags.contains(EventFlags::TRIGGER_IS_TP),
            flags.contains(EventFlags::TRIGGER_IS_SL),
        ) {
            (true, false) => Self::TakeProfit,
            (false, true) => Self::StopLoss,
            _ => Self::Unspecified,
        }
    }
}
