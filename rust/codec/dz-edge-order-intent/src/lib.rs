//! Order-intent feed wire format.
//!
//! The one feed in these crates that carries no book state and no execution.
//! Each message is one entry of a signed action the venue observed before it
//! accepted it: an order submitted, a cancel by order ID or by client order
//! ID, a modify, or the account-wide dead-man switch set or cleared. A
//! subscriber keeps no state from one message to the next, and there is no
//! snapshot port.
//!
//! Only the messages this feed alone has live here. `Heartbeat` is the
//! family's and lives in `dz-edge-core`; `InstrumentDefinition` and
//! `ManifestSummary` are byte-identical to the other feeds' and live in
//! `dz-edge-refdata`. This feed carries no `EndOfSession`: a publisher going
//! away is signaled by a `Reset Count` change on its return.
//!
//! `0x30` is [`OrderNew`] here and `PerpStats` in the perp-stats feed, both
//! 124 bytes on mktdata, so neither [`OrderIntent`]'s `CARRIES` nor its `SIZES`
//! tells the two apart. Every message of this crate states
//! [`MAGIC_ORDER_INTENT`] as its
//! [`AppMessage::FEED_MAGIC`](dz_edge_core::AppMessage::FEED_MAGIC), and the
//! builder refuses it in any other feed's datagram.
//!
//! The value sets in [`vocabulary`] are newtypes over the wire byte rather than
//! bare `u8` constants. An encoder can name only a value the specification's
//! table assigns. A decoder keeps whatever byte arrived, since a receiver must
//! accept any `u8` for these fields and the recorder must see what a publisher
//! sent. The builder refuses an unassigned byte at the push, so no path puts
//! one on the wire.
//!
//! **The unused-field rule is held by refusing, not by masking.** A field
//! whose condition is not met, and a flag bit a message type does not use,
//! must be sent zeroed. Each message keeps its conditional fields as their
//! bytes: `encode_into` writes every field as held, `decode` keeps every
//! field as sent, and each message's `defect` names a set field whose
//! condition is not met, which the push refuses. A lowering that set a client
//! order ID and forgot its flag fails the first time it runs, rather than
//! sending zeros with nothing counted. The reader accessors (`signer()`,
//! `vault()`, `trigger_price_raw()` and the rest) apply the receiver's rule,
//! so a subscriber never reads a field its flag says is absent.

#![forbid(unsafe_code)]

pub mod order_cancel;
pub mod order_cancel_by_client_id;
pub mod order_modify;
pub mod order_new;
pub mod schedule_cancel;
pub mod vocabulary;

pub use order_cancel::OrderCancel;
pub use order_cancel_by_client_id::OrderCancelByClientId;
pub use order_modify::{ModifyTarget, OrderModify};
pub use order_new::OrderNew;
pub use schedule_cancel::ScheduleCancel;
pub use vocabulary::{EventFlags, Grouping, OrderType, Side, TimeInForce, TriggerRole};

/// Datagram delimiter for the order-intent feed: "OI", little-endian on the
/// wire.
///
/// Distinct from every other feed's in the family, which is what makes a
/// datagram misrouted between two of them refusable rather than parseable at
/// the wrong layout.
pub const MAGIC_ORDER_INTENT: u16 = 0x494F;

/// The `Instrument ID` of an account-wide message (`ScheduleCancel`).
///
/// Reserved: a real instrument may be 0, so 0 cannot mean "none". A receiver
/// identifies account-wide scope by the message type, and this value is what
/// that type writes in the field. A per-instrument message that states it is
/// a defect, since a subscriber would read it as no instrument.
pub const NO_INSTRUMENT: u32 = 0xFFFF_FFFF;

/// The order-intent feed.
pub struct OrderIntent;

impl dz_edge_core::Feed for OrderIntent {
    const MAGIC: u16 = MAGIC_ORDER_INTENT;
    const NAME: &'static str = "order-intent";

    /// This feed's message table, transcribed from the specification.
    ///
    /// **`0x03` to `0x06` are absent deliberately.** The specification
    /// reserves them so a misrouted datagram of another feed in the family is
    /// refused rather than decoded. `0x06` is `EndOfSession` elsewhere, and
    /// this feed has no session boundary, so an `EndOfSession` pushed into an
    /// order-intent datagram is refused. `0x09` is absent too: the table does
    /// not list `StrikeInterval`.
    const CARRIES: &'static [u8] = &[
        0x01, // Heartbeat
        0x02, // InstrumentDefinition
        0x07, // ManifestSummary
        0x30, // OrderNew
        0x31, // OrderCancel
        0x32, // OrderCancelByClientId
        0x33, // OrderModify
        0x34, // ScheduleCancel
    ];

    /// The Size column of the same table, for every Type ID in `CARRIES`.
    ///
    /// Stated for the whole table, as market-by-order states its own, so a test
    /// can hold its keys equal to `CARRIES`. It does not separate `OrderNew`
    /// from perp-stats' `PerpStats`, which is also `0x30` at 124 bytes; each
    /// message's `FEED_MAGIC` does.
    const SIZES: &'static [(u8, usize)] = &[
        (0x01, 16),  // Heartbeat
        (0x02, 130), // InstrumentDefinition
        (0x07, 24),  // ManifestSummary
        (0x30, 124), // OrderNew
        (0x31, 88),  // OrderCancel
        (0x32, 96),  // OrderCancelByClientId
        (0x33, 148), // OrderModify
        (0x34, 88),  // ScheduleCancel
    ];
}

/// The three checks every `decode` in this crate makes before reading a field,
/// in the order that keeps each one answerable.
///
/// Length first, because a buffer too short to hold the type id cannot be
/// judged by it; then the type id, because a body decoded at the wrong layout
/// is worse than a refusal; then the declared length, which is the publisher's
/// own claim about the message and is checked against the size this build
/// knows rather than trusted.
fn check_header<M: dz_edge_core::AppMessage>(buf: &[u8]) -> Result<(), dz_edge_core::DecodeError> {
    if buf.len() < M::SIZE {
        return Err(dz_edge_core::DecodeError::ShortBuffer {
            need: M::SIZE,
            got: buf.len(),
        });
    }
    if buf[0] != M::TYPE_ID {
        return Err(dz_edge_core::DecodeError::BadTypeId(buf[0]));
    }
    if buf[1] as usize != M::SIZE {
        return Err(dz_edge_core::DecodeError::LengthMismatch {
            type_id: M::TYPE_ID,
            declared: buf[1],
            expected: M::SIZE as u8,
        });
    }
    Ok(())
}

/// The little-endian reads the bodies share. `at` is always a literal in the
/// caller, so the ranges are the wire layout written down once per field.
fn u16_at(buf: &[u8], at: usize) -> u16 {
    u16::from_le_bytes([buf[at], buf[at + 1]])
}

fn u32_at(buf: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(bytes_at(buf, at))
}

fn u64_at(buf: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(bytes_at(buf, at))
}

fn i64_at(buf: &[u8], at: usize) -> i64 {
    i64::from_le_bytes(bytes_at(buf, at))
}

/// `N` bytes from `at`: the opaque arrays (`Signer`, `Vault`, the client order
/// IDs) and the integers above.
fn bytes_at<const N: usize>(buf: &[u8], at: usize) -> [u8; N] {
    buf[at..at + N]
        .try_into()
        .expect("range width matches the target array")
}

/// What [`AppMessage::validate`](dz_edge_core::AppMessage::validate) returns
/// for a message whose `defect` named something: the push refuses it.
fn refuse<M>(defect: Option<&'static str>) -> Result<(), dz_edge_core::EncodeError> {
    match defect {
        Some(what) => Err(dz_edge_core::EncodeError::MalformedMessage {
            message: core::any::type_name::<M>(),
            what,
        }),
        None => Ok(()),
    }
}

/// Whether every byte is zero: an absent `Signer`, `Vault` or client order ID.
const fn is_zero(bytes: &[u8]) -> bool {
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] != 0 {
            return false;
        }
        i += 1;
    }
    true
}

/// The `Event Flags` bits each message type uses. A bit outside its type's
/// mask must be sent zeroed. The cancel types carry no order, so reduce-only,
/// the trigger roles and the client order ID flag describe nothing on them;
/// bit 6 is `OrderModify`'s alone.
const FLAGS_ORDER_NEW: u8 = 0b1011_1111;
const FLAGS_ORDER_MODIFY: u8 = 0b1111_1111;
const FLAGS_CANCEL: u8 = 0b0011_1000;

/// The defects of the fields every message carries: a flag bit the type does
/// not use, a `Signer` that disagrees with bit 3, a `Vault` that disagrees
/// with bit 4.
///
/// Bit 3 clear with an all-zero `Signer` is refused too. An all-zero signer is
/// never a real account, so a message that claims a recovered one and carries
/// zeros would be joined to an account that does not exist.
const fn common_defect(
    flags: EventFlags,
    applicable: u8,
    signer: &[u8; 20],
    vault: &[u8; 20],
) -> Option<&'static str> {
    if flags.get() & !applicable != 0 {
        return Some("Event Flags sets a bit this message type does not use");
    }
    let unverified = flags.contains(EventFlags::SIGNER_UNVERIFIED);
    if unverified && !is_zero(signer) {
        return Some("Signer is not zero and Event Flags bit 3 (signer unverified) is set");
    }
    if !unverified && is_zero(signer) {
        return Some("Signer is all zero and Event Flags bit 3 (signer unverified) is clear");
    }
    if !flags.contains(EventFlags::VAULT_PRESENT) && !is_zero(vault) {
        return Some("Vault is not zero and Event Flags bit 4 (vault present) is clear");
    }
    None
}

/// The defects of a message that names one instrument: the reserved
/// [`NO_INSTRUMENT`], which a receiver would read as account-wide, and a
/// batch position no signed action has.
const fn per_instrument_defect(
    instrument_id: u32,
    batch_index: u16,
    batch_count: u16,
) -> Option<&'static str> {
    if instrument_id == NO_INSTRUMENT {
        return Some("Instrument ID is 0xFFFFFFFF, reserved for an account-wide message");
    }
    if batch_count == 0 {
        return Some("Batch Count is 0, and every signed action has at least one entry");
    }
    if batch_index >= batch_count {
        return Some("Batch Index is not below Batch Count");
    }
    None
}

/// The defects `OrderNew` and `OrderModify` share: a value outside its table,
/// and a trigger field on an order that is not a trigger order.
const fn order_defect(
    side: Side,
    order_type: OrderType,
    tif: TimeInForce,
    grouping: Grouping,
    flags: EventFlags,
    trigger_price_raw: i64,
) -> Option<&'static str> {
    if !side.is_assigned() {
        return Some("Side is not 0 (bid), 1 (ask) or 2 (unknown)");
    }
    if !order_type.is_assigned() {
        return Some("Order Type is not in its table");
    }
    if !tif.is_assigned() {
        return Some("TIF is not in its table");
    }
    if !grouping.is_assigned() {
        return Some("Grouping is not in its table");
    }
    let tp = flags.contains(EventFlags::TRIGGER_IS_TP);
    let sl = flags.contains(EventFlags::TRIGGER_IS_SL);
    if tp && sl {
        return Some("Event Flags bits 1 (take-profit) and 2 (stop-loss) are both set");
    }
    if (tp || sl) && !order_type.is_trigger() {
        return Some("Event Flags bit 1 or 2 is set on an order that is not a trigger order");
    }
    if trigger_price_raw != 0 && !order_type.is_trigger() {
        return Some("Trigger Price is not zero on an order that is not a trigger order");
    }
    None
}
