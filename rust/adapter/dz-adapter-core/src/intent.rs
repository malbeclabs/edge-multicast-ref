//! What an adapter states about one order intent: an entry of a signed action
//! the venue observed before it was accepted.
//!
//! **"Not present" is a type here.** Every field the order-intent wire makes
//! conditional is an [`Option`] or an enum case, and no presence flag can be
//! written at all. The lowering derives every `Event Flags` bit that says a
//! field is present, and writes the wire's marker for every field that is
//! absent, in one place. A venue that could write the byte could set a flag
//! and forget the field, or the reverse, and both are self-consistent to any
//! test that encodes and decodes.
//!
//! **The enums are not `#[non_exhaustive]`.** A venue only constructs them,
//! and the lowering and the record writer match them exhaustively, so a value
//! the wire adds is a compile error where a decision is due, as for
//! [`CancelReason`](crate::CancelReason).
//!
//! Several names here are also names in `dz-edge-order-intent`: `OrderType`,
//! `TimeInForce`, `Grouping`, `TriggerRole` and `ModifyTarget`. They are two
//! types in two crates. These are what a venue states; the codec's are
//! newtypes over the wire byte. The lowering maps one onto the other through
//! exhaustive `const fn`s, and `tests/wire_vocabularies.rs` holds each mapping
//! to the codec's table.

use core::num::{NonZeroU16, NonZeroU64};

use crate::event::Side;
use crate::instrument::InstrumentRef;
use crate::scalar::Scalar;

/// One order intent, as the adapter states it.
///
/// An observed submission, not book state and not an execution: the venue had
/// not accepted the action when it was seen, and may never accept it.
///
/// **Built on the adapter's stack and lent to
/// [`Event::Intent`](crate::Event::Intent).** One `Intent` per entry of an
/// action, each built, emitted and replaced by the next, so an action of
/// hundreds of entries costs one stack slot and allocates nothing.
///
/// **What a venue may leave unstated.** `signer` may be `None`, which
/// publishes twenty zero bytes with `signer unverified` set. `vault` may be
/// `None`, which publishes zeros with `vault present` clear. `source_ts_ns`,
/// `nonce` and the action tag have no absent value on the wire and cannot be
/// left out: the specification skips a batch whose timestamp it cannot parse,
/// and so does an adapter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Intent<'a> {
    /// When the venue's node observed the batch this action arrived in: the
    /// wire's `Source Timestamp`, passed through as the venue states it.
    pub source_ts_ns: u64,
    /// The venue's correlation handle for the signed action, and which of the
    /// venue's two derivations produced it.
    pub action_tag: ActionTag,
    /// The client's nonce, as the venue states it. Commonly milliseconds, so
    /// not comparable with `source_ts_ns`.
    pub nonce: u64,
    /// The recovered signing account. `None` when recovery failed or was not
    /// attempted: published as zeros with `signer unverified` set.
    pub signer: Option<Signer>,
    /// The vault or subaccount the action targets. `None`: no vault, published
    /// as zeros with `vault present` clear. `Some([0; 20])` is an all-zero
    /// vault the wire allows, and publishes `vault present` set.
    pub vault: Option<[u8; 20]>,
    /// Which of the five intents this is, with what only it carries.
    pub kind: IntentKind<'a>,
}

impl Intent<'_> {
    /// The instrument this intent names, or `None` for an account-wide one.
    ///
    /// The one event that may name no instrument. Scope is a property of the
    /// kind, as the specification makes it a property of the message type, so
    /// there is no `Option<InstrumentRef>` to leave `None` by mistake.
    #[must_use]
    pub const fn instrument(&self) -> Option<InstrumentRef> {
        match self.kind {
            IntentKind::New { instrument, .. }
            | IntentKind::Cancel { instrument, .. }
            | IntentKind::CancelByClientId { instrument, .. }
            | IntentKind::Modify { instrument, .. } => Some(instrument),
            IntentKind::ScheduleCancel { .. } => None,
        }
    }
}

/// Which intent, and the fields only it carries.
///
/// **The entry is per kind, not common.** A schedule-cancel "contains no entry
/// array, so it is single-entry by construction", so it has no
/// [`ActionEntry`] to state another position with.
///
/// The cancels carry no side, type or price, because the wire's cancels carry
/// none.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IntentKind<'a> {
    /// A new order was submitted: the wire's `OrderNew`.
    New {
        instrument: InstrumentRef,
        entry: ActionEntry,
        terms: OrderTerms<'a>,
        /// The client's own ID for the order. `None`: published as zeros with
        /// `client order id present` clear. `Some([0; 16])` is a literal
        /// all-zero ID the wire allows.
        client_order_id: Option<[u8; 16]>,
    },
    /// A cancel naming the venue's order ID: the wire's `OrderCancel`.
    Cancel {
        instrument: InstrumentRef,
        entry: ActionEntry,
        /// The venue's ID of the order to cancel, copied as stated.
        order_id: u64,
    },
    /// A cancel naming the client's order ID: the wire's
    /// `OrderCancelByClientId`. The ID is always present by construction.
    CancelByClientId {
        instrument: InstrumentRef,
        entry: ActionEntry,
        client_order_id: [u8; 16],
    },
    /// A replacement of a resting order: the wire's `OrderModify`.
    Modify {
        instrument: InstrumentRef,
        entry: ActionEntry,
        /// The order replaced. Exactly one of the two IDs, as the wire's
        /// `target-by-client-id` bit selects exactly one.
        target: ModifyTarget,
        /// The order it is replaced with.
        terms: OrderTerms<'a>,
        /// The replacement's client order ID. `None`: published as zeros with
        /// `client order id present` clear.
        new_client_order_id: Option<[u8; 16]>,
    },
    /// The account's dead-man switch, set or cleared: the wire's
    /// `ScheduleCancel`.
    ///
    /// Account-wide: no instrument, and a single entry by construction. The
    /// lowering writes `Instrument ID` `0xFFFFFFFF`, `Batch Index` 0 and
    /// `Batch Count` 1, and the runtime sends one copy on every order-intent
    /// shard.
    ScheduleCancel { schedule: CancelSchedule },
}

/// The order an intent submits, or replaces a resting one with.
///
/// **What a venue may leave unstated.** `side` may be `None`, which publishes
/// the wire's unknown, 2. `tif` may be [`TimeInForce::Unknown`] and `grouping`
/// [`Grouping::NotApplicable`], which publish 0. `reduce_only: false` claims
/// the order may increase a position: the wire has no way to say it is not
/// known. The quantity cannot be left out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrderTerms<'a> {
    /// `None` where the venue does not state the side: published as 2, not 0,
    /// because 0 is a real side on this wire.
    pub side: Option<Side>,
    /// The order type, with the prices whose presence it decides.
    pub order_type: OrderType<'a>,
    pub tif: TimeInForce,
    pub grouping: Grouping,
    /// The order will not increase a position. `Event Flags` bit 0.
    pub reduce_only: bool,
    /// The order's size, scaled at the instrument's `Qty Exponent`.
    pub qty: Scalar<'a>,
}

/// The wire's `Order Type`, with the prices whose presence it decides.
///
/// **The type decides which prices exist.** A trigger price on a non-trigger
/// order, a take-profit or stop-loss role on one, and a limit order with no
/// price have no representation, so the lowering never has to choose what to
/// drop. Prices scale at the instrument's `Price Exponent`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderType<'a> {
    /// The venue does not state a type the wire names. A price where the venue
    /// states one; `None` publishes 0.
    Unknown { px: Option<Scalar<'a>> },
    /// A limit order, which always has its price.
    Limit { px: Scalar<'a> },
    /// A trigger that submits a market order when it fires. `px` is `None`
    /// for one with no price, published as 0.
    TriggerMarket {
        px: Option<Scalar<'a>>,
        trigger_px: Scalar<'a>,
        role: TriggerRole,
    },
    /// A trigger that submits a limit order at `px` when it fires.
    TriggerLimit {
        px: Scalar<'a>,
        trigger_px: Scalar<'a>,
        role: TriggerRole,
    },
}

/// A trigger order's take-profit or stop-loss role: `Event Flags` bits 1 and 2.
///
/// One value, so both roles at once cannot be stated, and it exists only on a
/// trigger [`OrderType`], so a role on a non-trigger order cannot either.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum TriggerRole {
    /// No role: both bits clear. The default, and what the wire reads from a
    /// trigger whose upstream carried no designation.
    #[default]
    Unspecified,
    /// A take-profit: bit 1.
    TakeProfit,
    /// A stop-loss: bit 2.
    StopLoss,
}

/// The wire's `TIF`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum TimeInForce {
    /// The venue does not say. The wire's own value for that, 0, and the
    /// default.
    #[default]
    Unknown,
    /// Good until cancelled.
    Gtc,
    /// Immediate or cancel.
    Ioc,
    /// Add liquidity only: post-only.
    Alo,
}

/// The wire's `Grouping`: how an order relates to take-profit and stop-loss
/// orders submitted with it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum Grouping {
    /// Not part of a group. The wire's 0, and the default.
    #[default]
    NotApplicable,
    /// Take-profit and stop-loss orders tied to this order.
    NormalTpsl,
    /// Take-profit and stop-loss orders tied to the position.
    PositionTpsl,
}

/// Which resting order a modify replaces.
///
/// The wire carries both target fields, and `Event Flags` bit 6 says which one
/// holds. Here only the one that holds is stated, so both, or neither, cannot
/// be.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ModifyTarget {
    /// The venue's order ID. Bit 6 clear.
    OrderId(u64),
    /// The client's order ID. Bit 6 set.
    ClientOrderId([u8; 16]),
}

/// What a schedule-cancel does to the account's dead-man switch.
///
/// A set switch fires at a time, and a cleared one has none, so a "set" at
/// time 0, which the wire reads as a clear, cannot be stated.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CancelSchedule {
    /// The switch is set: the account's orders are cancelled at
    /// `fires_at_ms`, in the venue's milliseconds, copied and never scaled.
    Set { fires_at_ms: NonZeroU64 },
    /// The switch is cleared. Published as `Trigger Time` 0.
    Clear,
}

/// The `Action Tag`, and which of the venue's two derivations produced it.
///
/// The derivation is the venue's, defined out of band. Here it is only which
/// rule, so a tag cannot be stated without it: [`Fallback`](Self::Fallback)
/// publishes `Event Flags` bit 5.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ActionTag {
    /// The venue's primary derivation.
    Primary(u64),
    /// The venue's fallback derivation: bit 5 set.
    Fallback(u64),
}

impl ActionTag {
    /// The tag, whichever rule derived it.
    #[must_use]
    pub const fn get(self) -> u64 {
        match self {
            Self::Primary(tag) | Self::Fallback(tag) => tag,
        }
    }
}

/// A recovered signing account: never twenty zero bytes.
///
/// An all-zero signer "is never a real account", and the wire's zeros mean
/// recovery failed. So a recovered signer of zeros cannot be built, and an
/// unrecovered one is `None` on [`Intent::signer`]. A vault and a client
/// order ID are plain arrays, because the wire allows a present all-zero one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Signer([u8; 20]);

impl Signer {
    /// `None` for twenty zero bytes, which is never a real account.
    #[must_use]
    pub const fn new(bytes: [u8; 20]) -> Option<Self> {
        let mut i = 0;
        while i < bytes.len() {
            if bytes[i] != 0 {
                return Some(Self(bytes));
            }
            i += 1;
        }
        None
    }

    /// The twenty bytes, in the venue's account encoding.
    #[must_use]
    pub const fn bytes(self) -> [u8; 20] {
        self.0
    }
}

/// Where an intent sits in its signed action: the wire's `Batch Index` and
/// `Batch Count`. `index` is below `count`, and `count` is at least 1.
///
/// **The adapter states it, and nothing renumbers it.** When an entry is
/// withheld, "the remaining events keep their original indexes and Count", so
/// an index gap with the full count tells a subscriber an entry was withheld.
/// The adapter withholds an entry it cannot map, the lowering refuses one it
/// cannot scale, and in both cases the others keep their positions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ActionEntry {
    index: u16,
    count: NonZeroU16,
}

impl ActionEntry {
    /// The only entry of a single-entry action: 0 of 1.
    pub const SINGLE: Self = Self {
        index: 0,
        count: NonZeroU16::MIN,
    };

    /// Entry `index` of an action of `count` entries. `None` for a count of
    /// 0, or an index at or above the count, which no action has.
    #[must_use]
    pub const fn new(index: u16, count: u16) -> Option<Self> {
        match NonZeroU16::new(count) {
            Some(count) if index < count.get() => Some(Self { index, count }),
            _ => None,
        }
    }

    /// The entry's 0-based position in its action.
    #[must_use]
    pub const fn index(self) -> u16 {
        self.index
    }

    /// The action's entry count, at least 1.
    #[must_use]
    pub const fn count(self) -> u16 {
        self.count.get()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn terms() -> OrderTerms<'static> {
        OrderTerms {
            side: Some(Side::Bid),
            order_type: OrderType::Limit {
                px: Scalar::fixed(100, 0),
            },
            tif: TimeInForce::Gtc,
            grouping: Grouping::NotApplicable,
            reduce_only: false,
            qty: Scalar::fixed(1, 0),
        }
    }

    fn intent(kind: IntentKind<'static>) -> Intent<'static> {
        Intent {
            source_ts_ns: 1,
            action_tag: ActionTag::Primary(2),
            nonce: 3,
            signer: None,
            vault: None,
            kind,
        }
    }

    #[test]
    fn an_account_wide_intent_names_no_instrument() {
        let instrument = InstrumentRef::from_admission(4);
        let entry = ActionEntry::SINGLE;
        let named = [
            IntentKind::New {
                instrument,
                entry,
                terms: terms(),
                client_order_id: None,
            },
            IntentKind::Cancel {
                instrument,
                entry,
                order_id: 9,
            },
            IntentKind::CancelByClientId {
                instrument,
                entry,
                client_order_id: [1; 16],
            },
            IntentKind::Modify {
                instrument,
                entry,
                target: ModifyTarget::OrderId(9),
                terms: terms(),
                new_client_order_id: None,
            },
        ];
        for kind in named {
            assert_eq!(intent(kind).instrument(), Some(instrument), "{kind:?}");
        }
        for schedule in [
            CancelSchedule::Clear,
            CancelSchedule::Set {
                fires_at_ms: NonZeroU64::MIN,
            },
        ] {
            let account_wide = intent(IntentKind::ScheduleCancel { schedule });
            assert_eq!(account_wide.instrument(), None);
        }
    }

    #[test]
    fn an_action_entry_holds_its_index_below_its_count() {
        assert_eq!(ActionEntry::new(3, 3), None, "an index at its count");
        assert_eq!(ActionEntry::new(4, 3), None, "an index above its count");
        assert_eq!(ActionEntry::new(0, 0), None, "a count of 0");
        let entry = ActionEntry::new(2, 3).expect("2 of 3 is an entry");
        assert_eq!((entry.index(), entry.count()), (2, 3));
        assert_eq!(
            (ActionEntry::SINGLE.index(), ActionEntry::SINGLE.count()),
            (0, 1)
        );
        assert_eq!(ActionEntry::new(0, 1), Some(ActionEntry::SINGLE));
        let last = ActionEntry::new(u16::MAX - 1, u16::MAX).expect("the last of 65,535");
        assert_eq!(last.index(), u16::MAX - 1);
    }

    #[test]
    fn a_signer_is_never_twenty_zero_bytes() {
        assert_eq!(Signer::new([0; 20]), None);
        let mut last = [0; 20];
        last[19] = 1;
        let mut first = [0; 20];
        first[0] = 1;
        for bytes in [last, first, [0xFF; 20]] {
            assert_eq!(Signer::new(bytes).map(Signer::bytes), Some(bytes));
        }
    }

    #[test]
    fn the_defaults_are_the_wires_unknowns() {
        // A venue that does not think about a field publishes the wire's
        // value for not knowing, not the first member of a table.
        assert_eq!(TimeInForce::default(), TimeInForce::Unknown);
        assert_eq!(Grouping::default(), Grouping::NotApplicable);
        assert_eq!(TriggerRole::default(), TriggerRole::Unspecified);
    }

    #[test]
    fn an_action_tag_reads_the_same_under_either_rule() {
        assert_eq!(ActionTag::Primary(7).get(), 7);
        assert_eq!(ActionTag::Fallback(7).get(), 7);
    }
}
