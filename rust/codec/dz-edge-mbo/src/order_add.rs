use dz_edge_core::{AppMessage, DecodeError, EncodeError, PortRole};

use crate::vocabulary::{OrderFlags, Side};

/// `0x10 OrderAdd` (52 bytes). A new order rests in the book.
///
/// A subscriber keys it by `order_id` and holds it until an `OrderCancel` or a
/// full fill removes it. Its quantity is what rests: an order that filled in
/// part on entry states the remainder here, and the fills arrive as
/// `OrderExecute`s against the same `order_id`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrderAdd {
    pub instrument_id: u32,
    /// The matching engine, from the Source ID Registry.
    pub source_id: u16,
    /// No absent value: every resting order is on one side.
    pub side: Side,
    /// No absent value. [`OrderFlags::NONE`] says each flag is clear.
    pub order_flags: OrderFlags,
    /// This instrument's delta number in the era, from 1. Never 0.
    pub per_instrument_seq: u32,
    /// The venue's identifier, unique per channel and instrument within the
    /// era. No absent value: a venue without order identifiers cannot publish
    /// this feed.
    pub order_id: u64,
    /// The venue's time the order entered the book. No absent value.
    pub enter_timestamp_ns: u64,
    /// No absent value.
    pub price_raw: i64,
    /// The resting quantity at entry. No absent value.
    pub qty_raw: u64,
}

impl OrderAdd {
    /// What is wrong with these fields, if anything: a `Side` outside the
    /// table, a reserved `Order Flags` bit, or a `Per-Instrument Seq` of 0.
    ///
    /// [`AppMessage::validate`] refuses what this returns, so the builder
    /// rejects it at the push. [`Self::decode`] does not, and a reader that
    /// wants to judge a publisher asks here.
    #[must_use]
    pub const fn defect(&self) -> Option<&'static str> {
        if !self.side.is_assigned() {
            return Some("Side is not 0 (bid) or 1 (ask)");
        }
        if self.order_flags.reserved_bits() != 0 {
            return Some("Order Flags bits 5-7 are reserved and must be clear");
        }
        if self.per_instrument_seq == 0 {
            return Some(crate::UNNUMBERED_DELTA);
        }
        None
    }

    /// # Errors
    ///
    /// The framing errors only: a short buffer, another Type ID, a declared
    /// length that is not 52.
    ///
    /// **A body that breaks a publisher rule decodes.** `side` and
    /// `order_flags` keep the byte that arrived, so a recorder sees what a
    /// publisher sent; [`Self::defect`] says what is wrong with it. The four
    /// reserved bytes at offset 48 are not kept.
    pub fn decode(buf: &[u8]) -> Result<Self, DecodeError> {
        crate::check_header::<Self>(buf)?;
        Ok(Self {
            instrument_id: crate::u32_at(buf, 4),
            source_id: crate::u16_at(buf, 8),
            side: Side::from_wire(buf[10]),
            order_flags: OrderFlags::from_wire(buf[11]),
            per_instrument_seq: crate::u32_at(buf, 12),
            order_id: crate::u64_at(buf, 16),
            enter_timestamp_ns: crate::u64_at(buf, 24),
            price_raw: crate::i64_at(buf, 32),
            qty_raw: crate::u64_at(buf, 40),
        })
    }
}

impl AppMessage for OrderAdd {
    const TYPE_ID: u8 = 0x10;
    const SIZE: usize = 52;
    const PORT_ROLES: &'static [PortRole] = &[PortRole::Mktdata];

    /// Refuses what [`OrderAdd::defect`] names.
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
        dst[10] = self.side.get();
        dst[11] = self.order_flags.get();
        dst[12..16].copy_from_slice(&self.per_instrument_seq.to_le_bytes());
        dst[16..24].copy_from_slice(&self.order_id.to_le_bytes());
        dst[24..32].copy_from_slice(&self.enter_timestamp_ns.to_le_bytes());
        dst[32..40].copy_from_slice(&self.price_raw.to_le_bytes());
        dst[40..48].copy_from_slice(&self.qty_raw.to_le_bytes());
        dst[48..52].fill(0);
    }

    // OrderAdd carries no redundant Channel ID.
    fn stamp_channel_id(_dst: &mut [u8], _channel_id: u8) {}
}
