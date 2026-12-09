use dz_edge_core::{AppMessage, DecodeError, EncodeError, PortRole};

use crate::vocabulary::EventFlags;

/// `0x31 OrderCancel` (88 bytes). A cancel request by the venue's order ID.
///
/// A request, not a cancel: the venue had not acted on it when the publisher
/// observed it. Not market-by-order's `OrderCancel`, which says an order left
/// the book; code that names both names one by its crate path.
///
/// A cancel carries no order, so `Side`, `Order Type`, `TIF` and `Grouping`
/// are not carried, and of `Event Flags` only bits 3, 4 and 5 apply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrderCancel {
    /// No absent value. [`NO_INSTRUMENT`](crate::NO_INSTRUMENT) is a defect
    /// here, since only an account-wide message states no instrument.
    pub instrument_id: u32,
    /// The matching engine, from the Source ID Registry. No absent value.
    pub source_id: u16,
    /// No absent value. [`EventFlags::NONE`] says each flag is clear. Only
    /// bits 3, 4 and 5 apply to this type.
    pub event_flags: EventFlags,
    /// This entry's position in the signed action, from 0. No absent value.
    pub batch_index: u16,
    /// The signed action's entry count, at least 1. No absent value.
    pub batch_count: u16,
    /// The per-action correlation handle. No absent value.
    pub action_tag: u64,
    /// The client's nonce. No absent value.
    pub nonce: u64,
    /// The node's observation time for the batch, the venue's clock. No absent
    /// value.
    pub source_timestamp_ns: u64,
    /// The venue's ID of the order to cancel. No absent value.
    pub order_id: u64,
    /// Absent as 20 zero bytes with [`EventFlags::SIGNER_UNVERIFIED`] set;
    /// [`Self::signer()`] reads it.
    pub signer: [u8; 20],
    /// Absent as 20 zero bytes with [`EventFlags::VAULT_PRESENT`] clear;
    /// [`Self::vault()`] reads it.
    pub vault: [u8; 20],
}

impl OrderCancel {
    /// What is wrong with these fields, if anything: a flag bit this type does
    /// not use, a `Signer` or `Vault` that disagrees with its flag, the
    /// reserved instrument, or a batch position no action has.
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
        crate::per_instrument_defect(self.instrument_id, self.batch_index, self.batch_count)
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
    /// **A body that breaks a publisher rule decodes**, every field as sent;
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
            order_id: crate::u64_at(buf, 40),
            signer: crate::bytes_at(buf, 48),
            vault: crate::bytes_at(buf, 68),
        })
    }
}

impl AppMessage for OrderCancel {
    const TYPE_ID: u8 = 0x31;
    const SIZE: usize = 88;
    const PORT_ROLES: &'static [PortRole] = &[PortRole::Mktdata];
    /// Every order-intent message names its feed. Only `0x30` is shared with
    /// another feed's payload today, but a number this feed alone defines is
    /// this feed's alone, and saying so costs nothing.
    const FEED_MAGIC: Option<u16> = Some(crate::MAGIC_ORDER_INTENT);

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
        dst[10] = self.event_flags.get();
        dst[11] = 0;
        dst[12..14].copy_from_slice(&self.batch_index.to_le_bytes());
        dst[14..16].copy_from_slice(&self.batch_count.to_le_bytes());
        dst[16..24].copy_from_slice(&self.action_tag.to_le_bytes());
        dst[24..32].copy_from_slice(&self.nonce.to_le_bytes());
        dst[32..40].copy_from_slice(&self.source_timestamp_ns.to_le_bytes());
        dst[40..48].copy_from_slice(&self.order_id.to_le_bytes());
        dst[48..68].copy_from_slice(&self.signer);
        dst[68..88].copy_from_slice(&self.vault);
    }

    // OrderCancel carries no redundant Channel ID.
    fn stamp_channel_id(_dst: &mut [u8], _channel_id: u8) {}
}
