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
//! `0x30` is `OrderNew` here and `PerpStats` in the perp-stats feed, both 124
//! bytes on mktdata, so neither [`OrderIntent`]'s `CARRIES` nor its `SIZES`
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

#![forbid(unsafe_code)]

pub mod vocabulary;

pub use vocabulary::{EventFlags, Grouping, OrderType, Side, TimeInForce};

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
