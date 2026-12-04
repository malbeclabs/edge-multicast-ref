use dz_edge_core::{AppMessage, DecodeError, PortRole};

/// `0x30 PerpStats` (124 bytes), on the `mktdata` port role. One perpetual's
/// derived state, as one poll of the venue stated it.
///
/// A complete snapshot, not a delta: a subscriber replaces what it held for
/// the instrument. A publisher sends one per perpetual on every poll, so the
/// next pass corrects a lost message.
///
/// **`0` is the one marker for a value the venue did not state**, in every
/// field ([`Self::UNAVAILABLE`], `perp-stats/spec.md:133`). Fields stay
/// wire-shaped, as `dz-edge-mbo` keeps `trade_id: u64`; turning a venue's
/// missing value into the marker is the lowering's job. The marker is also a
/// value: a rate or a day's volume can be exactly zero, and the wire cannot
/// tell the two apart.
///
/// The specification constrains no field and no combination, so this message
/// has no `defect` and keeps the default `validate`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PerpStats {
    /// The perpetual. Always stated, so `0` here is an instrument, not the
    /// marker.
    pub instrument_id: u32,
    /// The venue, from the Source ID Registry. Always stated.
    pub source_id: u16,
    /// The funding period's length, in whole hours. `0` is unavailable.
    pub funding_interval_hours: u8,
    /// When the publisher fetched this poll's data, nanoseconds since the Unix
    /// epoch, on the publisher's clock. Not the venue's time: the polled
    /// surface states none. Always stated.
    pub fetched_ts_ns: u64,
    /// Scaled by the instrument's Price Exponent. `0` is unavailable.
    pub mark_price_raw: i64,
    /// Scaled by the instrument's Price Exponent. `0` is unavailable.
    pub oracle_price_raw: i64,
    /// The poll's mid, not the book's: the top-of-book feed's mid comes from
    /// live book state. Scaled by the instrument's Price Exponent. `0` is
    /// unavailable.
    pub mid_price_raw: i64,
    /// Scaled by the instrument's Price Exponent. `0` is unavailable.
    pub prev_day_price_raw: i64,
    /// Scaled by the instrument's Price Exponent. `0` is unavailable.
    pub impact_bid_price_raw: i64,
    /// Scaled by the instrument's Price Exponent. `0` is unavailable.
    pub impact_ask_price_raw: i64,
    /// In base units, scaled by the instrument's Qty Exponent. `0` is
    /// unavailable.
    pub open_interest_raw: u64,
    /// In base units, scaled by the instrument's Qty Exponent. `0` is
    /// unavailable.
    pub day_base_volume_raw: u64,
    /// A quote-currency total, scaled by
    /// [`NOTIONAL_EXPONENT`](crate::NOTIONAL_EXPONENT), not by the
    /// instrument. `0` is unavailable.
    pub day_notional_volume_raw: u64,
    /// The current funding rate, scaled by
    /// [`RATE_EXPONENT`](crate::RATE_EXPONENT), not by the instrument. May be
    /// negative. `0` is unavailable.
    pub funding_raw: i64,
    /// The next interval's predicted funding rate, scaled by
    /// [`RATE_EXPONENT`](crate::RATE_EXPONENT). May be negative. `0` is
    /// unavailable.
    pub predicted_funding_raw: i64,
    /// The mark's premium over the oracle, scaled by
    /// [`RATE_EXPONENT`](crate::RATE_EXPONENT). May be negative. `0` is
    /// unavailable.
    pub premium_raw: i64,
    /// The next funding boundary, nanoseconds since the Unix epoch. `0` is
    /// unavailable.
    pub next_funding_time_ns: u64,
}

impl PerpStats {
    /// The wire's marker for a value the venue did not state: `0`, for every
    /// field (`perp-stats/spec.md:133`).
    pub const UNAVAILABLE: u64 = 0;

    /// This instrument's message with every value unavailable: only the
    /// identity and the fetch time are stated.
    ///
    /// What a publisher sends for a perpetual the poll named but stated
    /// nothing for, so the full pass still holds one message per instrument.
    #[must_use]
    pub const fn unavailable(instrument_id: u32, source_id: u16, fetched_ts_ns: u64) -> Self {
        // Every value is the marker, `UNAVAILABLE`, at its field's width.
        Self {
            instrument_id,
            source_id,
            funding_interval_hours: 0,
            fetched_ts_ns,
            mark_price_raw: 0,
            oracle_price_raw: 0,
            mid_price_raw: 0,
            prev_day_price_raw: 0,
            impact_bid_price_raw: 0,
            impact_ask_price_raw: 0,
            open_interest_raw: 0,
            day_base_volume_raw: 0,
            day_notional_volume_raw: 0,
            funding_raw: 0,
            predicted_funding_raw: 0,
            premium_raw: 0,
            next_funding_time_ns: 0,
        }
    }

    /// # Errors
    ///
    /// The framing errors only: a short buffer, another Type ID, a declared
    /// length that is not 124.
    ///
    /// The reserved byte at offset 11 is not kept, and a non-zero one decodes:
    /// a receiver ignores it, and refusing would hide a message from the
    /// recorder over a byte that carries nothing.
    pub fn decode(buf: &[u8]) -> Result<Self, DecodeError> {
        crate::check_header::<Self>(buf)?;
        Ok(Self {
            instrument_id: crate::u32_at(buf, 4),
            source_id: crate::u16_at(buf, 8),
            funding_interval_hours: buf[10],
            fetched_ts_ns: crate::u64_at(buf, 12),
            mark_price_raw: crate::i64_at(buf, 20),
            oracle_price_raw: crate::i64_at(buf, 28),
            mid_price_raw: crate::i64_at(buf, 36),
            prev_day_price_raw: crate::i64_at(buf, 44),
            impact_bid_price_raw: crate::i64_at(buf, 52),
            impact_ask_price_raw: crate::i64_at(buf, 60),
            open_interest_raw: crate::u64_at(buf, 68),
            day_base_volume_raw: crate::u64_at(buf, 76),
            day_notional_volume_raw: crate::u64_at(buf, 84),
            funding_raw: crate::i64_at(buf, 92),
            predicted_funding_raw: crate::i64_at(buf, 100),
            premium_raw: crate::i64_at(buf, 108),
            next_funding_time_ns: crate::u64_at(buf, 116),
        })
    }
}

impl AppMessage for PerpStats {
    const TYPE_ID: u8 = 0x30;
    const SIZE: usize = 124;
    const PORT_ROLES: &'static [PortRole] = &[PortRole::Mktdata];
    /// `0x30` at 124 bytes on mktdata is order-intent's `OrderNew` too, so
    /// neither feed's tables can refuse the other's payload. Naming the feed
    /// here lets the builder do it.
    const FEED_MAGIC: Option<u16> = Some(crate::MAGIC_PERP_STATS);

    fn encode_into(&self, dst: &mut [u8]) {
        debug_assert_eq!(dst.len(), Self::SIZE);
        dst[0] = Self::TYPE_ID;
        dst[1] = Self::SIZE as u8;
        dst[2..4].copy_from_slice(&0u16.to_le_bytes());
        dst[4..8].copy_from_slice(&self.instrument_id.to_le_bytes());
        dst[8..10].copy_from_slice(&self.source_id.to_le_bytes());
        dst[10] = self.funding_interval_hours;
        dst[11] = 0;
        dst[12..20].copy_from_slice(&self.fetched_ts_ns.to_le_bytes());
        dst[20..28].copy_from_slice(&self.mark_price_raw.to_le_bytes());
        dst[28..36].copy_from_slice(&self.oracle_price_raw.to_le_bytes());
        dst[36..44].copy_from_slice(&self.mid_price_raw.to_le_bytes());
        dst[44..52].copy_from_slice(&self.prev_day_price_raw.to_le_bytes());
        dst[52..60].copy_from_slice(&self.impact_bid_price_raw.to_le_bytes());
        dst[60..68].copy_from_slice(&self.impact_ask_price_raw.to_le_bytes());
        dst[68..76].copy_from_slice(&self.open_interest_raw.to_le_bytes());
        dst[76..84].copy_from_slice(&self.day_base_volume_raw.to_le_bytes());
        dst[84..92].copy_from_slice(&self.day_notional_volume_raw.to_le_bytes());
        dst[92..100].copy_from_slice(&self.funding_raw.to_le_bytes());
        dst[100..108].copy_from_slice(&self.predicted_funding_raw.to_le_bytes());
        dst[108..116].copy_from_slice(&self.premium_raw.to_le_bytes());
        dst[116..124].copy_from_slice(&self.next_funding_time_ns.to_le_bytes());
    }

    // PerpStats carries no redundant Channel ID.
    fn stamp_channel_id(_dst: &mut [u8], _channel_id: u8) {}
}
