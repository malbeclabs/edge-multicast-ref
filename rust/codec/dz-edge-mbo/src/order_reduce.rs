use dz_edge_core::{AppMessage, DecodeError, EncodeError, PortRole};

use crate::vocabulary::ReduceFlags;

/// `0x15 OrderReduce` (40 bytes). The quantity of a resting order decreased,
/// and no trade occurred: a user decreased the order's size, or the matching
/// engine decreased a reduce-only order to fit the position.
///
/// A subscriber sets the order's remaining quantity to `new_qty_raw`. With
/// [`ReduceFlags::POSITION_LOST`] clear the order keeps its queue position;
/// with it set the order goes to the back of the queue at its price. A
/// subscriber may meet one for an order it does not hold, or whose
/// `new_qty_raw` is not below what it holds, after a gap, and discards it.
/// That is a subscriber's rule; the publisher still owes a decrease.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrderReduce {
    pub instrument_id: u32,
    /// The matching engine, from the Source ID Registry.
    pub source_id: u16,
    /// No absent value. [`ReduceFlags::NONE`] says the order kept its queue
    /// position.
    pub reduce_flags: ReduceFlags,
    /// This instrument's delta number in the era, from 1. Never 0.
    pub per_instrument_seq: u32,
    /// The resting order whose quantity decreased. No absent value.
    pub order_id: u64,
    /// The venue's time of the decrease. No absent value.
    pub timestamp_ns: u64,
    /// The order's remaining quantity after the decrease, at the instrument's
    /// Qty Exponent. Never 0: a decrease to zero is an `OrderCancel`.
    pub new_qty_raw: u64,
}

impl OrderReduce {
    /// What is wrong with these fields, if anything: a reserved `Reduce Flags`
    /// bit, a `Per-Instrument Seq` of 0, or a `New Quantity` of 0.
    ///
    /// The specification also requires `New Quantity` to be less than the
    /// order's remaining quantity before the decrease. That takes the book to
    /// judge, so it is the lowering's and the subscriber's, not this check's.
    ///
    /// [`AppMessage::validate`] refuses what this returns, so the builder
    /// rejects it at the push. [`Self::decode`] does not.
    #[must_use]
    pub const fn defect(&self) -> Option<&'static str> {
        if self.reduce_flags.reserved_bits() != 0 {
            return Some("Reduce Flags bits 1-7 are reserved and must be clear");
        }
        if self.per_instrument_seq == 0 {
            return Some(crate::UNNUMBERED_DELTA);
        }
        if self.new_qty_raw == 0 {
            return Some("New Quantity is 0, and a decrease to zero is an OrderCancel");
        }
        None
    }

    /// # Errors
    ///
    /// The framing errors only: a short buffer, another Type ID, a declared
    /// length that is not 40.
    ///
    /// **A body that breaks a publisher rule decodes.** `reduce_flags` keeps the
    /// byte that arrived; [`Self::defect`] says what is wrong with it. The
    /// reserved byte at offset 11 is not kept.
    pub fn decode(buf: &[u8]) -> Result<Self, DecodeError> {
        crate::check_header::<Self>(buf)?;
        Ok(Self {
            instrument_id: crate::u32_at(buf, 4),
            source_id: crate::u16_at(buf, 8),
            reduce_flags: ReduceFlags::from_wire(buf[10]),
            per_instrument_seq: crate::u32_at(buf, 12),
            order_id: crate::u64_at(buf, 16),
            timestamp_ns: crate::u64_at(buf, 24),
            new_qty_raw: crate::u64_at(buf, 32),
        })
    }
}

impl AppMessage for OrderReduce {
    const TYPE_ID: u8 = 0x15;
    const SIZE: usize = 40;
    const PORT_ROLES: &'static [PortRole] = &[PortRole::Mktdata];

    /// Refuses what [`OrderReduce::defect`] names.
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
        dst[10] = self.reduce_flags.get();
        dst[11] = 0;
        dst[12..16].copy_from_slice(&self.per_instrument_seq.to_le_bytes());
        dst[16..24].copy_from_slice(&self.order_id.to_le_bytes());
        dst[24..32].copy_from_slice(&self.timestamp_ns.to_le_bytes());
        dst[32..40].copy_from_slice(&self.new_qty_raw.to_le_bytes());
    }

    // OrderReduce carries no redundant Channel ID.
    fn stamp_channel_id(_dst: &mut [u8], _channel_id: u8) {}
}
