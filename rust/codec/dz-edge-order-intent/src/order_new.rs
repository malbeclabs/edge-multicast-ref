use dz_edge_core::{AppMessage, DecodeError, EncodeError, PortRole};

use crate::vocabulary::{EventFlags, Grouping, OrderType, Side, TimeInForce, TriggerRole};

/// `0x30 OrderNew` (124 bytes). A new order was submitted.
///
/// An intent, not a resting order: the venue had not accepted it when the
/// publisher observed it, and nothing says it ever will. A subscriber keeps no
/// state from it.
///
/// The conditional fields are held as their bytes, and the reader accessors
/// ([`Self::signer`], [`Self::vault`], [`Self::client_order_id`],
/// [`Self::trigger_price_raw`], [`Self::trigger_role`]) apply the receiver's
/// rule. [`Self::defect`] names a field set where its flag or order type says
/// it is absent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrderNew {
    /// No absent value. [`NO_INSTRUMENT`](crate::NO_INSTRUMENT) is a defect
    /// here, since only an account-wide message states no instrument.
    pub instrument_id: u32,
    /// The matching engine, from the Source ID Registry. No absent value.
    pub source_id: u16,
    /// [`Side::UNKNOWN`] is the absent value.
    pub side: Side,
    /// [`OrderType::UNKNOWN`] is the absent value.
    pub order_type: OrderType,
    /// [`TimeInForce::UNKNOWN`] is the absent value.
    pub tif: TimeInForce,
    /// No absent value. [`EventFlags::NONE`] says each flag is clear. Bit 6
    /// does not apply to this type.
    pub event_flags: EventFlags,
    /// This entry's position in the signed action, from 0. No absent value.
    pub batch_index: u16,
    /// The signed action's entry count, at least 1. No absent value.
    pub batch_count: u16,
    /// [`Grouping::NA`] is the absent value: not applicable.
    pub grouping: Grouping,
    /// The per-action correlation handle, the same on every entry of one
    /// action. No absent value; [`EventFlags::FALLBACK_ACTION_TAG`] says it
    /// came from the venue's fallback derivation.
    pub action_tag: u64,
    /// The client's nonce, commonly its millisecond clock at the intent. No
    /// absent value.
    pub nonce: u64,
    /// The node's observation time for the batch, the venue's clock. No absent
    /// value: a batch whose timestamp cannot be parsed is skipped.
    pub source_timestamp_ns: u64,
    /// The submitted price. 0 for a trigger-market order whose upstream source
    /// supplies no price.
    pub price_raw: i64,
    /// The trigger level. 0 when [`Self::order_type`] is not a trigger type;
    /// [`Self::trigger_price_raw()`] reads it.
    pub trigger_price_raw: i64,
    /// The order size. No absent value.
    pub qty_raw: u64,
    /// Absent as 16 zero bytes with [`EventFlags::CLIENT_ORDER_ID_PRESENT`]
    /// clear; [`Self::client_order_id()`] reads it.
    pub client_order_id: [u8; 16],
    /// Absent as 20 zero bytes with [`EventFlags::SIGNER_UNVERIFIED`] set;
    /// [`Self::signer()`] reads it.
    pub signer: [u8; 20],
    /// Absent as 20 zero bytes with [`EventFlags::VAULT_PRESENT`] clear;
    /// [`Self::vault()`] reads it.
    pub vault: [u8; 20],
}

impl OrderNew {
    /// What is wrong with these fields, if anything: a flag bit this type does
    /// not use, a `Signer` or `Vault` that disagrees with its flag, the
    /// reserved instrument, a batch position no action has, a value outside
    /// its table, a trigger field on an order that is not a trigger order, or
    /// a `Client Order ID` with bit 7 clear.
    ///
    /// [`AppMessage::validate`] refuses what this returns, so the builder
    /// rejects it at the push. [`Self::decode`] does not, and a reader that
    /// wants to judge a publisher asks here.
    #[must_use]
    pub const fn defect(&self) -> Option<&'static str> {
        if let Some(what) = crate::common_defect(
            self.event_flags,
            crate::FLAGS_ORDER_NEW,
            &self.signer,
            &self.vault,
        ) {
            return Some(what);
        }
        if let Some(what) =
            crate::per_instrument_defect(self.instrument_id, self.batch_index, self.batch_count)
        {
            return Some(what);
        }
        if let Some(what) = crate::order_defect(
            self.side,
            self.order_type,
            self.tif,
            self.grouping,
            self.event_flags,
            self.trigger_price_raw,
        ) {
            return Some(what);
        }
        if !self
            .event_flags
            .contains(EventFlags::CLIENT_ORDER_ID_PRESENT)
            && !crate::is_zero(&self.client_order_id)
        {
            return Some(
                "Client Order ID is not zero and Event Flags bit 7 (client order id present) is clear",
            );
        }
        None
    }

    /// The recovered signing address, or `None` when bit 3 (signer
    /// unverified) is set, whatever the bytes say. Such a message is an
    /// unauthenticated observation and is never attributed to an account.
    /// An all-zero `Signer` is `None` too, even with bit 3 clear: it is never
    /// a real account (`order-intent/spec.md:210`), and the message is the
    /// defect [`Self::defect`] names.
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

    /// The client order ID, or `None` when bit 7 (client order id present) is
    /// clear. The flag, not a zero ID, says it is absent.
    #[must_use]
    pub const fn client_order_id(&self) -> Option<[u8; 16]> {
        if self
            .event_flags
            .contains(EventFlags::CLIENT_ORDER_ID_PRESENT)
        {
            Some(self.client_order_id)
        } else {
            None
        }
    }

    /// The trigger level, or `None` unless the order type is trigger-market
    /// or trigger-limit. The order type, not a zero price, is the
    /// discriminator.
    #[must_use]
    pub const fn trigger_price_raw(&self) -> Option<i64> {
        if self.order_type.is_trigger() {
            Some(self.trigger_price_raw)
        } else {
            None
        }
    }

    /// The trigger's take-profit or stop-loss role, from bits 1 and 2.
    #[must_use]
    pub const fn trigger_role(&self) -> TriggerRole {
        TriggerRole::read(self.event_flags, self.order_type)
    }

    /// # Errors
    ///
    /// The framing errors only: a short buffer, another Type ID, a declared
    /// length that is not 124.
    ///
    /// **A body that breaks a publisher rule decodes.** The value sets keep the
    /// byte that arrived, and every conditional field keeps what was sent, so
    /// a recorder sees what a publisher sent; [`Self::defect`] says what is
    /// wrong with it. The reserved byte at offset 19 is not kept.
    pub fn decode(buf: &[u8]) -> Result<Self, DecodeError> {
        crate::check_header::<Self>(buf)?;
        Ok(Self {
            instrument_id: crate::u32_at(buf, 4),
            source_id: crate::u16_at(buf, 8),
            side: Side::from_wire(buf[10]),
            order_type: OrderType::from_wire(buf[11]),
            tif: TimeInForce::from_wire(buf[12]),
            event_flags: EventFlags::from_wire(buf[13]),
            batch_index: crate::u16_at(buf, 14),
            batch_count: crate::u16_at(buf, 16),
            grouping: Grouping::from_wire(buf[18]),
            action_tag: crate::u64_at(buf, 20),
            nonce: crate::u64_at(buf, 28),
            source_timestamp_ns: crate::u64_at(buf, 36),
            price_raw: crate::i64_at(buf, 44),
            trigger_price_raw: crate::i64_at(buf, 52),
            qty_raw: crate::u64_at(buf, 60),
            client_order_id: crate::bytes_at(buf, 68),
            signer: crate::bytes_at(buf, 84),
            vault: crate::bytes_at(buf, 104),
        })
    }
}

impl AppMessage for OrderNew {
    const TYPE_ID: u8 = 0x30;
    const SIZE: usize = 124;
    const PORT_ROLES: &'static [PortRole] = &[PortRole::Mktdata];
    /// `0x30` at 124 bytes is perp-stats' `PerpStats` too, so this message
    /// names its feed and the builder refuses it in any other.
    const FEED_MAGIC: Option<u16> = Some(crate::MAGIC_ORDER_INTENT);

    /// Refuses what [`OrderNew::defect`] names.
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
        dst[11] = self.order_type.get();
        dst[12] = self.tif.get();
        dst[13] = self.event_flags.get();
        dst[14..16].copy_from_slice(&self.batch_index.to_le_bytes());
        dst[16..18].copy_from_slice(&self.batch_count.to_le_bytes());
        dst[18] = self.grouping.get();
        dst[19] = 0;
        dst[20..28].copy_from_slice(&self.action_tag.to_le_bytes());
        dst[28..36].copy_from_slice(&self.nonce.to_le_bytes());
        dst[36..44].copy_from_slice(&self.source_timestamp_ns.to_le_bytes());
        dst[44..52].copy_from_slice(&self.price_raw.to_le_bytes());
        dst[52..60].copy_from_slice(&self.trigger_price_raw.to_le_bytes());
        dst[60..68].copy_from_slice(&self.qty_raw.to_le_bytes());
        dst[68..84].copy_from_slice(&self.client_order_id);
        dst[84..104].copy_from_slice(&self.signer);
        dst[104..124].copy_from_slice(&self.vault);
    }

    // OrderNew carries no redundant Channel ID.
    fn stamp_channel_id(_dst: &mut [u8], _channel_id: u8) {}
}
