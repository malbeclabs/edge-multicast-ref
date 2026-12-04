//! `0x22 SnapshotEnd`, which both depth feeds carry byte for byte.
//!
//! Here rather than in a feed crate for the reason `InstrumentReset` is: the
//! two depth feeds share the layout, so one type serves both. The message that
//! opens a snapshot is not shared. `0x20 SnapshotBegin` is 40 bytes in
//! market-by-price and 36 in market-by-order, so each feed crate defines its
//! own.

use crate::error::DecodeError;
use crate::message::AppMessage;
use crate::port_role::PortRole;

/// `0x22 SnapshotEnd` (20 bytes). Closes one instrument's snapshot.
///
/// It repeats `anchor_seq` and `snapshot_id` rather than leaving them to be
/// remembered: a subscriber that lost the feed's `SnapshotBegin` would
/// otherwise have a run of snapshot messages it cannot place, and one that lost
/// the end would apply a snapshot it never saw completed.
///
/// No field has an absent value. Each must match the `SnapshotBegin` it closes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotEnd {
    pub instrument_id: u32,
    pub anchor_seq: u64,
    pub snapshot_id: u32,
}

impl AppMessage for SnapshotEnd {
    const TYPE_ID: u8 = 0x22;
    const SIZE: usize = 20;
    const PORT_ROLES: &'static [PortRole] = &[PortRole::Snapshot];

    fn encode_into(&self, dst: &mut [u8]) {
        debug_assert_eq!(dst.len(), Self::SIZE);
        dst[0] = Self::TYPE_ID;
        dst[1] = Self::SIZE as u8;
        dst[2..4].copy_from_slice(&0u16.to_le_bytes());
        dst[4..8].copy_from_slice(&self.instrument_id.to_le_bytes());
        dst[8..16].copy_from_slice(&self.anchor_seq.to_le_bytes());
        dst[16..20].copy_from_slice(&self.snapshot_id.to_le_bytes());
    }

    // SnapshotEnd carries no redundant Channel ID, in either depth feed.
    fn stamp_channel_id(_dst: &mut [u8], _channel_id: u8) {}
}

impl SnapshotEnd {
    /// # Errors
    ///
    /// The framing errors only: a short buffer, another Type ID, a declared
    /// length that is not 20.
    pub fn decode(buf: &[u8]) -> Result<Self, DecodeError> {
        if buf.len() < Self::SIZE {
            return Err(DecodeError::ShortBuffer {
                need: Self::SIZE,
                got: buf.len(),
            });
        }
        if buf[0] != Self::TYPE_ID {
            return Err(DecodeError::BadTypeId(buf[0]));
        }
        if buf[1] as usize != Self::SIZE {
            return Err(DecodeError::LengthMismatch {
                type_id: Self::TYPE_ID,
                declared: buf[1],
                expected: Self::SIZE as u8,
            });
        }
        Ok(Self {
            instrument_id: u32::from_le_bytes(
                buf[4..8]
                    .try_into()
                    .expect("range width matches the target array"),
            ),
            anchor_seq: u64::from_le_bytes(
                buf[8..16]
                    .try_into()
                    .expect("range width matches the target array"),
            ),
            snapshot_id: u32::from_le_bytes(
                buf[16..20]
                    .try_into()
                    .expect("range width matches the target array"),
            ),
        })
    }
}
