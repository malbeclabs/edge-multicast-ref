use core::num::NonZeroU64;

use dz_edge_core::{AppMessage, DecodeError, EncodeError, PortRole};

use crate::vocabulary::EventFlags;

/// `0x34 ScheduleCancel` (88 bytes). The account's dead-man switch, set or
/// cleared.
///
/// Account-wide: scope is a property of this message type, not of a field.
/// It still carries `Instrument ID`, always [`NO_INSTRUMENT`], and `Batch
/// Index` and `Batch Count`, always 0 and 1, as fields, so a decoder keeps
/// what a publisher sent and [`Self::defect`] can judge it.
///
/// [`OrderCancel`](crate::OrderCancel)'s layout, with `Order ID` replaced by
/// `Trigger Time`. Of `Event Flags` only bits 3, 4 and 5 apply.
///
/// [`NO_INSTRUMENT`]: crate::NO_INSTRUMENT
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScheduleCancel {
    /// Always [`NO_INSTRUMENT`](crate::NO_INSTRUMENT): the message is
    /// account-wide, and anything else is a defect.
    pub instrument_id: u32,
    /// The matching engine, from the Source ID Registry. No absent value.
    pub source_id: u16,
    /// No absent value. [`EventFlags::NONE`] says each flag is clear. Only
    /// bits 3, 4 and 5 apply to this type.
    pub event_flags: EventFlags,
    /// Always 0: a schedule-cancel action has no entry array, so it is one
    /// entry by construction.
    pub batch_index: u16,
    /// Always 1, for the same reason.
    pub batch_count: u16,
    /// The per-action correlation handle. No absent value.
    pub action_tag: u64,
    /// The client's nonce. No absent value.
    pub nonce: u64,
    /// The node's observation time for the batch, the venue's clock. No absent
    /// value.
    pub source_timestamp_ns: u64,
    /// Milliseconds since the Unix epoch at which the switch fires: the
    /// venue's own unit, not nanoseconds. [`Self::CLEAR`] clears the switch;
    /// [`Self::fires_at_ms()`] reads it.
    pub trigger_time_ms: u64,
    /// Absent as 20 zero bytes with [`EventFlags::SIGNER_UNVERIFIED`] set;
    /// [`Self::signer()`] reads it.
    pub signer: [u8; 20],
    /// Absent as 20 zero bytes with [`EventFlags::VAULT_PRESENT`] clear;
    /// [`Self::vault()`] reads it.
    pub vault: [u8; 20],
}

impl ScheduleCancel {
    /// The `Trigger Time` that clears the switch rather than setting it.
    pub const CLEAR: u64 = 0;

    /// What is wrong with these fields, if anything: a flag bit this type does
    /// not use, a `Signer` or `Vault` that disagrees with its flag, an
    /// `Instrument ID` that is not [`NO_INSTRUMENT`](crate::NO_INSTRUMENT), or
    /// a batch position other than entry 0 of 1.
    ///
    /// [`AppMessage::validate`] refuses what this returns, so the builder
    /// rejects it at the push. [`Self::decode`] does not, and a reader that
    /// wants to judge a publisher asks here.
    #[must_use]
    pub const fn defect(&self) -> Option<&'static str> {
        if let Some(what) = crate::common_defect(
            self.event_flags,
            crate::FLAGS_CANCEL,
            &self.signer,
            &self.vault,
        ) {
            return Some(what);
        }
        if self.instrument_id != crate::NO_INSTRUMENT {
            return Some("Instrument ID is not 0xFFFFFFFF on an account-wide message");
        }
        if self.batch_index != 0 || self.batch_count != 1 {
            return Some("Batch Index is not 0 or Batch Count is not 1 on a single-entry action");
        }
        None
    }

    /// When the switch fires, in milliseconds since the Unix epoch, or `None`
    /// when this message clears it.
    #[must_use]
    pub const fn fires_at_ms(&self) -> Option<NonZeroU64> {
        NonZeroU64::new(self.trigger_time_ms)
    }

    /// The recovered signing address, or `None` when bit 3 (signer
    /// unverified) is set, whatever the bytes say. An all-zero `Signer` is
    /// `None` too, even with bit 3 clear: it is never a real account
    /// (`order-intent/spec.md:210`), and the message is the defect
    /// [`Self::defect`] names.
    #[must_use]
    pub const fn signer(&self) -> Option<[u8; 20]> {
        if self.event_flags.contains(EventFlags::SIGNER_UNVERIFIED) || crate::is_zero(&self.signer)
        {
            None
        } else {
            Some(self.signer)
        }
    }

    /// The vault, or `None` when bit 4 (vault present) is clear.
    #[must_use]
    pub const fn vault(&self) -> Option<[u8; 20]> {
        if self.event_flags.contains(EventFlags::VAULT_PRESENT) {
            Some(self.vault)
        } else {
            None
        }
    }

    /// # Errors
    ///
    /// The framing errors only: a short buffer, another Type ID, a declared
    /// length that is not 88.
    ///
    /// **A body that breaks a publisher rule decodes**, every field as sent,
    /// an instrument or batch position other than the fixed ones included;
    /// [`Self::defect`] says what is wrong with it. The reserved byte at offset
    /// 11 is not kept.
    pub fn decode(buf: &[u8]) -> Result<Self, DecodeError> {
        crate::check_header::<Self>(buf)?;
        Ok(Self {
            instrument_id: crate::u32_at(buf, 4),
            source_id: crate::u16_at(buf, 8),
            event_flags: EventFlags::from_wire(buf[10]),
            batch_index: crate::u16_at(buf, 12),
            batch_count: crate::u16_at(buf, 14),
            action_tag: crate::u64_at(buf, 16),
            nonce: crate::u64_at(buf, 24),
            source_timestamp_ns: crate::u64_at(buf, 32),
            trigger_time_ms: crate::u64_at(buf, 40),
            signer: crate::bytes_at(buf, 48),
            vault: crate::bytes_at(buf, 68),
        })
    }
}

impl AppMessage for ScheduleCancel {
    const TYPE_ID: u8 = 0x34;
    const SIZE: usize = 88;
    const PORT_ROLES: &'static [PortRole] = &[PortRole::Mktdata];
    /// Every order-intent message names its feed.
    const FEED_MAGIC: Option<u16> = Some(crate::MAGIC_ORDER_INTENT);

    /// Refuses what [`ScheduleCancel::defect`] names.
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
        dst[10] = self.event_flags.get();
        dst[11] = 0;
        dst[12..14].copy_from_slice(&self.batch_index.to_le_bytes());
        dst[14..16].copy_from_slice(&self.batch_count.to_le_bytes());
        dst[16..24].copy_from_slice(&self.action_tag.to_le_bytes());
        dst[24..32].copy_from_slice(&self.nonce.to_le_bytes());
        dst[32..40].copy_from_slice(&self.source_timestamp_ns.to_le_bytes());
        dst[40..48].copy_from_slice(&self.trigger_time_ms.to_le_bytes());
        dst[48..68].copy_from_slice(&self.signer);
        dst[68..88].copy_from_slice(&self.vault);
    }

    // ScheduleCancel carries no redundant Channel ID.
    fn stamp_channel_id(_dst: &mut [u8], _channel_id: u8) {}
}
