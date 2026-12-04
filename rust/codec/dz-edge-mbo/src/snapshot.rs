//! The messages of a snapshot that are this feed's own: the begin and one
//! resting order.
//!
//! The `SnapshotEnd` that closes a snapshot is byte-identical in
//! market-by-price, so it lives in `dz-edge-core` and the crate root
//! re-exports it. `SnapshotBegin` is not: market-by-price's is 40 bytes, with
//! `Depth Bound` appended, and this feed's is 36. [`MarketByOrder`]'s sizes
//! refuse the other one at the push.
//!
//! [`MarketByOrder`]: crate::MarketByOrder

use dz_edge_core::{AppMessage, DecodeError, EncodeError, PortRole};

use crate::vocabulary::{OrderFlags, Side};

/// `0x20 SnapshotBegin` (36 bytes). Opens one instrument's snapshot.
///
/// How many orders follow, which snapshot they belong to, the `mktdata`
/// sequence number the book is true as of, and the instrument's last delta
/// number at that point, so a subscriber knows which deltas the snapshot
/// already holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotBegin {
    pub instrument_id: u32,
    /// The `mktdata` sequence number at capture. No absent value.
    pub anchor_seq: u64,
    /// How many [`SnapshotOrder`]s follow before the `SnapshotEnd`. 0 for an
    /// instrument with no resting orders, which is a count and not an absence.
    pub total_orders: u32,
    /// Ties the snapshot's messages together. Increases per channel instance
    /// and instrument within the era. No absent value.
    pub snapshot_id: u32,
    /// The `Per-Instrument Seq` of the last delta at or before `anchor_seq`.
    /// 0 when no delta for this instrument has been sent this era, which is a
    /// value the publisher derives, not an absence.
    pub last_instrument_seq: u32,
    /// The publisher's clock at capture. No absent value.
    pub timestamp_ns: u64,
}

impl SnapshotBegin {
    /// # Errors
    ///
    /// The framing errors only: a short buffer, another Type ID, a declared
    /// length that is not 36. A 40-byte market-by-price `SnapshotBegin` is
    /// refused here by its length.
    pub fn decode(buf: &[u8]) -> Result<Self, DecodeError> {
        crate::check_header::<Self>(buf)?;
        Ok(Self {
            instrument_id: crate::u32_at(buf, 4),
            anchor_seq: crate::u64_at(buf, 8),
            total_orders: crate::u32_at(buf, 16),
            snapshot_id: crate::u32_at(buf, 20),
            last_instrument_seq: crate::u32_at(buf, 24),
            timestamp_ns: crate::u64_at(buf, 28),
        })
    }
}

impl AppMessage for SnapshotBegin {
    const TYPE_ID: u8 = 0x20;
    const SIZE: usize = 36;
    const PORT_ROLES: &'static [PortRole] = &[PortRole::Snapshot];

    fn encode_into(&self, dst: &mut [u8]) {
        debug_assert_eq!(dst.len(), Self::SIZE);
        dst[0] = Self::TYPE_ID;
        dst[1] = Self::SIZE as u8;
        dst[2..4].copy_from_slice(&0u16.to_le_bytes());
        dst[4..8].copy_from_slice(&self.instrument_id.to_le_bytes());
        dst[8..16].copy_from_slice(&self.anchor_seq.to_le_bytes());
        dst[16..20].copy_from_slice(&self.total_orders.to_le_bytes());
        dst[20..24].copy_from_slice(&self.snapshot_id.to_le_bytes());
        dst[24..28].copy_from_slice(&self.last_instrument_seq.to_le_bytes());
        dst[28..36].copy_from_slice(&self.timestamp_ns.to_le_bytes());
    }

    // SnapshotBegin carries no redundant Channel ID.
    fn stamp_channel_id(_dst: &mut [u8], _channel_id: u8) {}
}

/// `0x21 SnapshotOrder` (44 bytes). One resting order of a snapshot.
///
/// The instrument is the containing [`SnapshotBegin`]'s and is not repeated,
/// which is why `snapshot_id` is here: a subscriber discards an order whose
/// snapshot is not the one open.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotOrder {
    /// The containing [`SnapshotBegin`]'s. No absent value.
    pub snapshot_id: u32,
    /// No absent value.
    pub order_id: u64,
    /// No absent value: every resting order is on one side.
    pub side: Side,
    /// No absent value. [`OrderFlags::NONE`] says each flag is clear.
    pub order_flags: OrderFlags,
    /// The venue's time the order entered the book. No absent value.
    pub enter_timestamp_ns: u64,
    /// No absent value.
    pub price_raw: i64,
    /// The quantity remaining at capture. No absent value.
    pub qty_raw: u64,
}

impl SnapshotOrder {
    /// What is wrong with these fields, if anything: a `Side` outside the
    /// table, or a reserved `Order Flags` bit.
    ///
    /// [`AppMessage::validate`] refuses what this returns, so the builder
    /// rejects it at the push. [`Self::decode`] does not.
    #[must_use]
    pub const fn defect(&self) -> Option<&'static str> {
        if !self.side.is_assigned() {
            return Some("Side is not 0 (bid) or 1 (ask)");
        }
        if self.order_flags.reserved_bits() != 0 {
            return Some("Order Flags bits 5-7 are reserved and must be clear");
        }
        None
    }

    /// # Errors
    ///
    /// The framing errors only: a short buffer, another Type ID, a declared
    /// length that is not 44.
    ///
    /// **A body that breaks a publisher rule decodes.** `side` and
    /// `order_flags` keep the byte that arrived; [`Self::defect`] says what is
    /// wrong with it. The two reserved bytes at offset 18 are not kept.
    pub fn decode(buf: &[u8]) -> Result<Self, DecodeError> {
        crate::check_header::<Self>(buf)?;
        Ok(Self {
            snapshot_id: crate::u32_at(buf, 4),
            order_id: crate::u64_at(buf, 8),
            side: Side::from_wire(buf[16]),
            order_flags: OrderFlags::from_wire(buf[17]),
            enter_timestamp_ns: crate::u64_at(buf, 20),
            price_raw: crate::i64_at(buf, 28),
            qty_raw: crate::u64_at(buf, 36),
        })
    }
}

impl AppMessage for SnapshotOrder {
    const TYPE_ID: u8 = 0x21;
    const SIZE: usize = 44;
    const PORT_ROLES: &'static [PortRole] = &[PortRole::Snapshot];

    /// Refuses what [`SnapshotOrder::defect`] names.
    fn validate(&self) -> Result<(), EncodeError> {
        crate::refuse::<Self>(self.defect())
    }

    fn encode_into(&self, dst: &mut [u8]) {
        debug_assert_eq!(dst.len(), Self::SIZE);
        dst[0] = Self::TYPE_ID;
        dst[1] = Self::SIZE as u8;
        dst[2..4].copy_from_slice(&0u16.to_le_bytes());
        dst[4..8].copy_from_slice(&self.snapshot_id.to_le_bytes());
        dst[8..16].copy_from_slice(&self.order_id.to_le_bytes());
        dst[16] = self.side.get();
        dst[17] = self.order_flags.get();
        dst[18..20].fill(0);
        dst[20..28].copy_from_slice(&self.enter_timestamp_ns.to_le_bytes());
        dst[28..36].copy_from_slice(&self.price_raw.to_le_bytes());
        dst[36..44].copy_from_slice(&self.qty_raw.to_le_bytes());
    }

    // SnapshotOrder carries no redundant Channel ID.
    fn stamp_channel_id(_dst: &mut [u8], _channel_id: u8) {}
}
