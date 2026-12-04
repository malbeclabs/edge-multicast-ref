use dz_edge_core::{AppMessage, DecodeError, EncodeError, PortRole};

use crate::vocabulary::CancelReason;

/// `0x11 OrderCancel` (32 bytes). An order left the book without being
/// executed further.
///
/// A subscriber may meet a cancel for an order it does not hold, after a gap,
/// and discards it. That is a subscriber's rule; the publisher still owes the
/// order's own `order_id`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrderCancel {
    pub instrument_id: u32,
    /// The matching engine, from the Source ID Registry.
    pub source_id: u16,
    /// [`CancelReason::UNKNOWN`] is the absent value.
    pub reason: CancelReason,
    /// This instrument's delta number in the era, from 1. Never 0.
    pub per_instrument_seq: u32,
    /// The order that left. No absent value.
    pub order_id: u64,
    /// The venue's time of the cancel. No absent value.
    pub timestamp_ns: u64,
}

impl OrderCancel {
    /// What is wrong with these fields, if anything: a `Reason` outside the
    /// table, or a `Per-Instrument Seq` of 0.
    ///
    /// A receiver reads an unassigned reason as Unknown, so a subscriber loses
    /// nothing by it. A publisher that sends one still states a value the
    /// specification it claims does not define, which is why the push refuses
    /// it and [`Self::decode`] does not.
    #[must_use]
    pub const fn defect(&self) -> Option<&'static str> {
        if !self.reason.is_assigned() {
            return Some("Reason is not in the Cancel Reason table");
        }
        if self.per_instrument_seq == 0 {
            return Some(crate::UNNUMBERED_DELTA);
        }
        None
    }

    /// # Errors
    ///
    /// The framing errors only: a short buffer, another Type ID, a declared
    /// length that is not 32.
    ///
    /// **A body that breaks a publisher rule decodes.** `reason` keeps the byte
    /// that arrived; [`CancelReason::or_unknown`] is how a subscriber reads it.
    /// The reserved byte at offset 11 is not kept.
    pub fn decode(buf: &[u8]) -> Result<Self, DecodeError> {
        crate::check_header::<Self>(buf)?;
        Ok(Self {
            instrument_id: crate::u32_at(buf, 4),
            source_id: crate::u16_at(buf, 8),
            reason: CancelReason::from_wire(buf[10]),
            per_instrument_seq: crate::u32_at(buf, 12),
            order_id: crate::u64_at(buf, 16),
            timestamp_ns: crate::u64_at(buf, 24),
        })
    }
}

impl AppMessage for OrderCancel {
    const TYPE_ID: u8 = 0x11;
    const SIZE: usize = 32;
    const PORT_ROLES: &'static [PortRole] = &[PortRole::Mktdata];

    /// Refuses what [`OrderCancel::defect`] names.
    fn validate(&self) -> Result<(), EncodeError> {
        crate::refuse::<Self>(self.defect())
    }

    fn encode_into(&self, dst: &mut [u8]) {
        debug_assert_eq!(dst.len(), Self::SIZE);
        dst[0] = Self::TYPE_ID;
        dst[1] = Self::SIZE as u8;
        dst[2..4].copy_from_slice(&0u16.to_le_bytes());
        dst[4..8].copy_from_slice(&self.instrument_id.to_le_bytes());
        dst[8..10].copy_from_slice(&self.source_id.to_le_bytes());
        dst[10] = self.reason.get();
        dst[11] = 0;
        dst[12..16].copy_from_slice(&self.per_instrument_seq.to_le_bytes());
        dst[16..24].copy_from_slice(&self.order_id.to_le_bytes());
        dst[24..32].copy_from_slice(&self.timestamp_ns.to_le_bytes());
    }

    // OrderCancel carries no redundant Channel ID.
    fn stamp_channel_id(_dst: &mut [u8], _channel_id: u8) {}
}
