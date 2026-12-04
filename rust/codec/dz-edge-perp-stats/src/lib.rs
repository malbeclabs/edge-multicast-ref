//! Perp-stats feed wire format.
//!
//! A cadence feed, not a book feed. Each `PerpStats` message is a complete
//! snapshot of one perpetual's derived state as the venue's polled surface
//! stated it: funding, mark, oracle and mid prices, open interest, the day's
//! volume. A publisher sends one per perpetual on every poll, so the full pass
//! is the recovery: there are no deltas and no snapshot port.
//!
//! Only the message this feed alone has lives here. `Heartbeat` and
//! `EndOfSession` are the family's and live in `dz-edge-core`;
//! `InstrumentDefinition` and `ManifestSummary` are byte-identical to the
//! other feeds' and live in `dz-edge-refdata`.
//!
//! **Two scales are fixed by the protocol, not by the instrument.** A price
//! field uses the instrument's Price Exponent and a quantity field its Qty
//! Exponent, both from its `InstrumentDefinition`. The three rates are carried
//! at [`RATE_EXPONENT`] and the day's notional volume at
//! [`NOTIONAL_EXPONENT`], whatever the instrument says. Both are stated once,
//! here, so the lowering reads them rather than restating them.
//!
//! `0x30` is `PerpStats` here and `OrderNew` in the order-intent feed, both 124
//! bytes on mktdata, so neither [`PerpStatsFeed`]'s `CARRIES` nor its `SIZES`
//! tells the two apart. `PerpStats` states [`MAGIC_PERP_STATS`] as its
//! [`AppMessage::FEED_MAGIC`](dz_edge_core::AppMessage::FEED_MAGIC), and the
//! builder refuses it in any other feed's datagram.

#![forbid(unsafe_code)]

/// Datagram delimiter for the perp-stats feed: "DP", little-endian on the
/// wire.
///
/// Distinct from every other feed's in the family, which is what makes a
/// datagram misrouted between two of them refusable rather than parseable at
/// the wrong layout. It is also the only thing on the wire that separates this
/// feed's `0x30` from order-intent's.
pub const MAGIC_PERP_STATS: u16 = 0x4450;

/// The exponent every `rate` field is carried at: `raw * 10^-12`. A protocol
/// constant, not the instrument's.
///
/// Funding, predicted funding and premium are dimensionless, so the
/// instrument's Price Exponent describes none of them. A lowering that scaled a
/// rate by the instrument's exponent would publish a funding rate off by the
/// difference, and nothing on the wire could show it.
pub const RATE_EXPONENT: i8 = -12;

/// The exponent every `notional` field is carried at: `raw * 10^-2`. A
/// protocol constant, not the instrument's.
///
/// The day's notional volume is a quote-currency total. The instrument's Qty
/// Exponent is for base units, so it is the wrong scale for this field.
pub const NOTIONAL_EXPONENT: i8 = -2;

/// The perp-stats feed.
///
/// Named for the feed rather than taking the specification's bare name,
/// because its one message already has that name: `PerpStats`.
pub struct PerpStatsFeed;

impl dz_edge_core::Feed for PerpStatsFeed {
    const MAGIC: u16 = MAGIC_PERP_STATS;
    const NAME: &'static str = "perp-stats";

    /// This feed's message table, transcribed from the specification.
    ///
    /// **`0x03`, `0x04`, `0x05` and `0x08` are absent deliberately.** They are
    /// `Quote`, `Trade`, reserved and `Liquidation` on the book feeds, and the
    /// specification leaves them out here so a datagram misrouted between
    /// feeds is refused rather than decoded. `0x09` is absent too: the table
    /// does not list `StrikeInterval`.
    const CARRIES: &'static [u8] = &[
        0x01, // Heartbeat
        0x02, // InstrumentDefinition
        0x06, // EndOfSession
        0x07, // ManifestSummary
        0x30, // PerpStats
    ];

    /// The Size column of the same table, for every Type ID in `CARRIES`.
    ///
    /// Stated for the whole table, so a test can hold its keys equal to
    /// `CARRIES`. It does not separate `PerpStats` from order-intent's
    /// `OrderNew`, which is also `0x30` at 124 bytes; the message's
    /// `FEED_MAGIC` does.
    const SIZES: &'static [(u8, usize)] = &[
        (0x01, 16),  // Heartbeat
        (0x02, 130), // InstrumentDefinition
        (0x06, 12),  // EndOfSession
        (0x07, 24),  // ManifestSummary
        (0x30, 124), // PerpStats
    ];
}
