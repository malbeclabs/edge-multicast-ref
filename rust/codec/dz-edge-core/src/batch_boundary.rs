//! `0x13 BatchBoundary`, which both depth feeds carry byte for byte.
//!
//! Here rather than in a feed crate for the reason `InstrumentReset` is: one
//! layout, two feeds. When it is owed differs between them, which is not a
//! codec matter. Market-by-order makes it optional; market-by-price requires it
//! of a publisher whose upstream batches. Top-of-book does not carry it.

use crate::error::DecodeError;
use crate::message::AppMessage;
use crate::port_role::PortRole;

/// `0x13 BatchBoundary` (16 bytes). Closes one atomic batch of deltas.
///
/// Every `mktdata` delta between the previous boundary, or the start of the
/// channel, and this one applies as one change. A subscriber may buffer them
/// and apply the group, so the book it shows is one the venue actually held
/// rather than one caught halfway through a block. A subscriber that ignores
/// the boundary must still build a correct book, so it is informational and no
/// field here gates an apply.
///
/// Neither field has an absent value on the wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BatchBoundary {
    /// Publisher-defined and increasing within the era. For a venue that
    /// batches by block, the block number truncated to `u32`. Truncating a
    /// wider number is the lowering's job, not this type's.
    pub batch_id: u32,
    /// The venue's time for the batch.
    pub batch_time_ns: u64,
}

impl AppMessage for BatchBoundary {
    const TYPE_ID: u8 = 0x13;
    const SIZE: usize = 16;
    const PORT_ROLES: &'static [PortRole] = &[PortRole::Mktdata];

    fn encode_into(&self, dst: &mut [u8]) {
        debug_assert_eq!(dst.len(), Self::SIZE);
        dst[0] = Self::TYPE_ID;
        dst[1] = Self::SIZE as u8;
        dst[2..4].copy_from_slice(&0u16.to_le_bytes());
        dst[4..8].copy_from_slice(&self.batch_id.to_le_bytes());
        dst[8..16].copy_from_slice(&self.batch_time_ns.to_le_bytes());
    }

    // BatchBoundary carries no redundant Channel ID, in either depth feed.
    fn stamp_channel_id(_dst: &mut [u8], _channel_id: u8) {}
}

impl BatchBoundary {
    /// # Errors
    ///
    /// The framing errors only: a short buffer, another Type ID, a declared
    /// length that is not 16.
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
            batch_id: u32::from_le_bytes(
                buf[4..8]
                    .try_into()
                    .expect("range width matches the target array"),
            ),
            batch_time_ns: u64::from_le_bytes(
                buf[8..16]
                    .try_into()
                    .expect("range width matches the target array"),
            ),
        })
    }
}
