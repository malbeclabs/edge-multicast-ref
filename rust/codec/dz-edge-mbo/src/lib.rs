//! Market-by-Order feed wire format.
//!
//! The second depth feed in these crates, and the one with the finest grain: a
//! subscriber holds every resting order, keyed by `Order ID`, and its book
//! exists only because it applied every add, cancel, execution and reduction
//! in order. Each of those four carries a `Per-Instrument Seq` that starts at 1 in an
//! era and adds exactly 1, so a subscriber can tell a missed delta from a
//! quiet instrument.
//!
//! Only the messages this feed alone has live here. `Heartbeat` and
//! `EndOfSession` are the family's and live in `dz-edge-core`, and so do
//! `BatchBoundary`, `InstrumentReset` and `SnapshotEnd`, which market-by-price
//! carries byte for byte; this crate re-exports those three from its root.
//! `Trade`, `Liquidation`, `InstrumentDefinition` and `ManifestSummary` are
//! byte-identical to the other feeds' and live in `dz-edge-tob` and
//! `dz-edge-refdata`. `SnapshotBegin` shares its Type ID with market-by-price
//! and not its size, so each feed defines its own, and [`MarketByOrder`]
//! states its sizes so the builder refuses the other one.
//!
//! The value sets in [`vocabulary`] are newtypes over the wire byte rather than
//! bare `u8` constants. An encoder can name only a value the specification's
//! table assigns. A decoder keeps whatever byte arrived, since a receiver must
//! accept any `u8` for some of these fields and the recorder must see what a
//! publisher sent. The builder refuses an unassigned byte at the push, so no
//! path puts one on the wire.

#![forbid(unsafe_code)]

pub mod order_add;
pub mod order_cancel;
pub mod order_execute;
pub mod order_reduce;
pub mod snapshot;
pub mod vocabulary;

pub use order_add::OrderAdd;
pub use order_cancel::OrderCancel;
pub use order_execute::OrderExecute;
pub use order_reduce::OrderReduce;
pub use snapshot::{SnapshotBegin, SnapshotOrder};
pub use vocabulary::{Aggressor, CancelReason, ExecFlags, OrderFlags, ReduceFlags, Side};

/// The payloads both depth feeds carry byte for byte, defined once in
/// `dz-edge-core` and re-exported here so `dz_edge_mbo::InstrumentReset` and
/// `dz_edge_mbp::InstrumentReset` are one type.
pub use dz_edge_core::{
    BatchBoundary, InstrumentReset, SnapshotEnd, RESET_OTHER, RESET_PUBLISHER_INCONSISTENCY,
    RESET_UNSPECIFIED, RESET_UPSTREAM_GAP, RESET_VENUE_RESYNC,
};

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
    u32::from_le_bytes(
        buf[at..at + 4]
            .try_into()
            .expect("range width matches the target array"),
    )
}

fn u64_at(buf: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(
        buf[at..at + 8]
            .try_into()
            .expect("range width matches the target array"),
    )
}

fn i64_at(buf: &[u8], at: usize) -> i64 {
    i64::from_le_bytes(
        buf[at..at + 8]
            .try_into()
            .expect("range width matches the target array"),
    )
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

/// The defect every delta shares: `Per-Instrument Seq` 0. The first delta of an
/// instrument in an era is 1 and each adds exactly 1, so 0 is a number no delta
/// is ever stamped with. A delta built without its number would reach every
/// subscriber as a gap and be read as loss.
const UNNUMBERED_DELTA: &str = "Per-Instrument Seq is 0, and every delta is numbered from 1";

/// Datagram delimiter for the market-by-order feed: "DD", little-endian on the
/// wire.
///
/// Distinct from every other feed's in the family, which is what makes a
/// datagram misrouted between two of them refusable rather than parseable at
/// the wrong layout.
pub const MAGIC_MBO: u16 = 0x4444;

/// The Market-by-Order feed.
pub struct MarketByOrder;

impl dz_edge_core::Feed for MarketByOrder {
    const MAGIC: u16 = MAGIC_MBO;
    const NAME: &'static str = "market-by-order";

    /// This feed's message table, transcribed from the specification.
    ///
    /// **`0x03` is absent deliberately**: it is `Quote` in top-of-book and
    /// `Midpoint` in the midpoint feed, and the specification's message table
    /// (its `0x03` row) leaves it unused here so a datagram misrouted from one
    /// of those feeds is not decoded at the wrong layout. `0x05` is reserved
    /// and absent too.
    ///
    /// **`0x09` is absent, unlike market-by-price's table.** This feed reserves
    /// it for `StrikeInterval` and does not carry it, so a strike pushed into
    /// an order datagram is refused.
    const CARRIES: &'static [u8] = &[
        0x01, // Heartbeat
        0x02, // InstrumentDefinition
        0x04, // Trade
        0x06, // EndOfSession
        0x07, // ManifestSummary
        0x08, // Liquidation
        0x10, // OrderAdd
        0x11, // OrderCancel
        0x12, // OrderExecute
        0x13, // BatchBoundary
        0x14, // InstrumentReset
        0x15, // OrderReduce
        0x20, // SnapshotBegin
        0x21, // SnapshotOrder
        0x22, // SnapshotEnd
    ];

    /// The Size column of the same table, for every Type ID in `CARRIES`.
    ///
    /// Stated because `0x20` is shared with market-by-price at another size:
    /// that feed's `SnapshotBegin` is 40 bytes and this one's is 36. Without
    /// this table the 40-byte message pushes into an order datagram, and a
    /// subscriber that checks the body length fails the whole datagram.
    const SIZES: &'static [(u8, usize)] = &[
        (0x01, 16),  // Heartbeat
        (0x02, 130), // InstrumentDefinition
        (0x04, 52),  // Trade
        (0x06, 12),  // EndOfSession
        (0x07, 24),  // ManifestSummary
        (0x08, 48),  // Liquidation
        (0x10, 52),  // OrderAdd
        (0x11, 32),  // OrderCancel
        (0x12, 56),  // OrderExecute
        (0x13, 16),  // BatchBoundary
        (0x14, 28),  // InstrumentReset
        (0x15, 40),  // OrderReduce
        (0x20, 36),  // SnapshotBegin
        (0x21, 44),  // SnapshotOrder
        (0x22, 20),  // SnapshotEnd
    ];
}
