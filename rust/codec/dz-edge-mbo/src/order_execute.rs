use dz_edge_core::{AppMessage, DecodeError, EncodeError, PortRole};

use crate::vocabulary::{Aggressor, ExecFlags};

/// `0x12 OrderExecute` (56 bytes). One resting order was hit, in part or in
/// full.
///
/// A trade that hits N resting orders is N of these, sharing one `trade_id`,
/// and a `Trade` with that `trade_id` may accompany them. A subscriber takes
/// `exec_qty_raw` off the order's remaining quantity and removes the order when
/// [`ExecFlags::FULL_FILL`] is set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrderExecute {
    pub instrument_id: u32,
    /// The matching engine, from the Source ID Registry.
    pub source_id: u16,
    /// Which side took liquidity. [`Aggressor::UNKNOWN`] is the absent value.
    pub aggressor: Aggressor,
    /// No absent value. [`ExecFlags::NONE`] says the order was not fully
    /// consumed and the two sides were not one account.
    pub exec_flags: ExecFlags,
    /// This instrument's delta number in the era, from 1. Never 0.
    pub per_instrument_seq: u32,
    /// The resting order this execution hit. No absent value.
    pub order_id: u64,
    /// The accompanying `Trade`'s `Trade ID`.
    /// [`OrderExecute::UNGROUPED`], 0, is the absent value: this publisher
    /// does not group executions into trades.
    pub trade_id: u64,
    /// The venue's time of the execution. No absent value.
    pub timestamp_ns: u64,
    /// The price of the execution, which need not be the resting order's.
    /// No absent value.
    pub exec_price_raw: i64,
    /// The quantity filled. No absent value.
    pub exec_qty_raw: u64,
}

impl OrderExecute {
    /// `Trade ID` for a publisher that does not group executions into trades.
    ///
    /// The field stays a wire-shaped `u64` rather than an `Option`; turning a
    /// venue's missing trade identifier into this value is the lowering's job.
    pub const UNGROUPED: u64 = 0;

    /// What is wrong with these fields, if anything: an `Aggressor Side`
    /// outside the table, a reserved `Exec Flags` bit, or a `Per-Instrument
    /// Seq` of 0.
    ///
    /// [`AppMessage::validate`] refuses what this returns, so the builder
    /// rejects it at the push. [`Self::decode`] does not.
    #[must_use]
    pub const fn defect(&self) -> Option<&'static str> {
        if !self.aggressor.is_assigned() {
            return Some("Aggressor Side is not 0 (unknown), 1 (buy) or 2 (sell)");
        }
        if self.exec_flags.reserved_bits() != 0 {
            return Some("Exec Flags bits 2-7 are reserved and must be clear");
        }
        if self.per_instrument_seq == 0 {
            return Some(crate::UNNUMBERED_DELTA);
        }
        None
    }

    /// # Errors
    ///
    /// The framing errors only: a short buffer, another Type ID, a declared
    /// length that is not 56.
    ///
    /// **A body that breaks a publisher rule decodes.** `aggressor` and
    /// `exec_flags` keep the byte that arrived; [`Self::defect`] says what is
    /// wrong with it.
    pub fn decode(buf: &[u8]) -> Result<Self, DecodeError> {
        crate::check_header::<Self>(buf)?;
        Ok(Self {
            instrument_id: crate::u32_at(buf, 4),
            source_id: crate::u16_at(buf, 8),
            aggressor: Aggressor::from_wire(buf[10]),
            exec_flags: ExecFlags::from_wire(buf[11]),
            per_instrument_seq: crate::u32_at(buf, 12),
            order_id: crate::u64_at(buf, 16),
            trade_id: crate::u64_at(buf, 24),
            timestamp_ns: crate::u64_at(buf, 32),
            exec_price_raw: crate::i64_at(buf, 40),
            exec_qty_raw: crate::u64_at(buf, 48),
        })
    }
}

impl AppMessage for OrderExecute {
    const TYPE_ID: u8 = 0x12;
    const SIZE: usize = 56;
    const PORT_ROLES: &'static [PortRole] = &[PortRole::Mktdata];

    /// Refuses what [`OrderExecute::defect`] names.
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
        dst[10] = self.aggressor.get();
        dst[11] = self.exec_flags.get();
        dst[12..16].copy_from_slice(&self.per_instrument_seq.to_le_bytes());
        dst[16..24].copy_from_slice(&self.order_id.to_le_bytes());
        dst[24..32].copy_from_slice(&self.trade_id.to_le_bytes());
        dst[32..40].copy_from_slice(&self.timestamp_ns.to_le_bytes());
        dst[40..48].copy_from_slice(&self.exec_price_raw.to_le_bytes());
        dst[48..56].copy_from_slice(&self.exec_qty_raw.to_le_bytes());
    }

    // OrderExecute carries no redundant Channel ID.
    fn stamp_channel_id(_dst: &mut [u8], _channel_id: u8) {}
}
