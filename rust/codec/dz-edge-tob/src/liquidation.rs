use dz_edge_core::{AppMessage, DecodeError, EncodeError, PortRole};

use crate::trade::Trade;

/// The width of `Liquidated User`: a 20-byte account address.
pub const LIQUIDATED_USER_LEN: usize = 20;

/// `0x08 Liquidation` (48 bytes), on the `mktdata` port role. Annotates one
/// forced `Trade`.
///
/// It carries no price or size of its own: those live on the `Trade`, so a
/// subscriber summing volume from the tape does not count a liquidation twice.
/// Subscribers join the two on `Trade ID`, and the specification requires the
/// pair in one datagram. That is a rule about a datagram, not about this
/// message, so `validate` cannot hold it: a caller pushes the two with
/// `DatagramBuilder::push_pair`, which writes both or neither.
///
/// One type for the family. Top-of-book, market-by-price and market-by-order
/// all carry `0x08` byte for byte, as they carry one [`Trade`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Liquidation {
    pub instrument_id: u32,
    pub source_id: u16,
    pub flags: LiquidationFlags,
    /// [`LiquidationMethod::UNKNOWN`] where the venue states none.
    pub method: LiquidationMethod,
    /// The `Trade ID` of the paired `Trade`: the join key. 0 when that trade
    /// has none, which the specification does not forbid.
    pub trade_id: u64,
    /// Scaled by the instrument's `Price Exponent`, as `Trade Price` is. The
    /// wire states no absent value; the lowering writes 0 for one the venue
    /// does not state.
    pub mark_price: i64,
    /// The liquidated account. The wire states no absent value; the lowering
    /// writes twenty zero bytes for one the venue does not state.
    pub liquidated_user: [u8; LIQUIDATED_USER_LEN],
}

/// `Liquidation Flags`: bit 0 is the liquidated side, bit 1 is ADL.
///
/// [`new`](Self::new) can set those two bits only. A decoded value keeps the
/// byte whole, bits 2 to 7 included, because the specification does not say
/// they are reserved and a decoder that dropped them would hide from a
/// recorder what a publisher sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct LiquidationFlags(u8);

const LIQUIDATED_SHORT: u8 = 0b01;
const ADL: u8 = 0b10;

impl LiquidationFlags {
    /// The flags for a liquidation of `side`, and whether it was an
    /// auto-deleveraging.
    #[must_use]
    pub const fn new(side: LiquidatedSide, adl: bool) -> Self {
        let side = match side {
            LiquidatedSide::Long => 0,
            LiquidatedSide::Short => LIQUIDATED_SHORT,
        };
        Self(side | if adl { ADL } else { 0 })
    }

    /// Bit 0.
    #[must_use]
    pub const fn liquidated_side(self) -> LiquidatedSide {
        if self.0 & LIQUIDATED_SHORT == 0 {
            LiquidatedSide::Long
        } else {
            LiquidatedSide::Short
        }
    }

    /// Bit 1: an auto-deleveraging rather than a liquidation.
    #[must_use]
    pub const fn is_adl(self) -> bool {
        self.0 & ADL != 0
    }

    /// The byte as it is on the wire.
    #[must_use]
    pub const fn get(self) -> u8 {
        self.0
    }
}

/// Which position was liquidated: bit 0 of `Liquidation Flags`.
///
/// Every value of the bit is assigned, so a plain `enum` holds the reading of
/// any byte. There is no unknown, because the wire bit has none.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LiquidatedSide {
    /// Bit 0 clear.
    Long,
    /// Bit 0 set.
    Short,
}

/// `Method`: how the venue closed the position.
///
/// A newtype over the wire byte and not an `enum`, because a decoder keeps a
/// byte outside the table rather than refusing the message, and an `enum` that
/// could hold one would need a catch-all an encoder could name. An authored
/// value comes only from a constant or [`assigned`](Self::assigned); a decoded
/// one may carry an unlisted byte, which [`Liquidation::defect`] names and the
/// push refuses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct LiquidationMethod(u8);

impl LiquidationMethod {
    /// Closed against the market.
    pub const MARKET: Self = Self(0);
    /// Taken over by a backstop.
    pub const BACKSTOP: Self = Self(1);
    /// The venue does not say. The wire's absent value.
    pub const UNKNOWN: Self = Self(0xFF);
    /// Every value the table assigns, for a mirror to be held to.
    pub const ALL: [Self; 3] = [Self::MARKET, Self::BACKSTOP, Self::UNKNOWN];

    /// The table's value for this byte, or `None` for a byte it does not
    /// assign. The only public way to build one from a byte.
    #[must_use]
    pub const fn assigned(byte: u8) -> Option<Self> {
        match byte {
            0 | 1 | 0xFF => Some(Self(byte)),
            _ => None,
        }
    }

    /// The byte as it is on the wire.
    #[must_use]
    pub const fn get(self) -> u8 {
        self.0
    }

    /// Whether the table assigns this byte. Only a decoded value can fail it.
    #[must_use]
    pub const fn is_assigned(self) -> bool {
        Self::assigned(self.0).is_some()
    }
}

impl Liquidation {
    /// Whether this annotates `trade`: the same `Trade ID`, which is the
    /// specification's join key, and the same `Instrument ID` and `Source ID`.
    ///
    /// The two identities are checked as well as the key, because a
    /// `Trade ID` is the venue's and is unique only within its own engine and
    /// instrument. A key that matched across two instruments would join a
    /// liquidation to a trade it does not describe.
    #[must_use]
    pub const fn annotates(&self, trade: &Trade) -> bool {
        self.trade_id == trade.trade_id
            && self.instrument_id == trade.instrument_id
            && self.source_id == trade.source_id
    }

    /// What is wrong with these fields, if anything: a `Method` outside its
    /// table.
    ///
    /// Bits 2 to 7 of `Liquidation Flags` are not named: the specification
    /// does not reserve them. The encoder cannot set them, and a decoded value
    /// keeps them.
    ///
    /// One function for both directions of [`AppMessage::validate`]'s
    /// argument. The encoder refuses what it returns. The decoder does not,
    /// and a reader that wants to judge a publisher asks it here.
    #[must_use]
    pub const fn defect(&self) -> Option<&'static str> {
        if !self.method.is_assigned() {
            return Some("Method is not market, backstop or unknown");
        }
        None
    }

    /// # Errors
    ///
    /// The framing errors only: a short buffer, another Type ID, a declared
    /// length that is not 48.
    ///
    /// **A body that breaks a publisher rule decodes.** An unlisted `Method`
    /// and the high bits of `Liquidation Flags` are kept as sent, so a recorder
    /// sees what a publisher wrote. [`Self::defect`] says what is wrong with
    /// it.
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
        let u64_at = |at: usize| {
            u64::from_le_bytes(
                buf[at..at + 8]
                    .try_into()
                    .expect("range width matches the target array"),
            )
        };
        Ok(Self {
            instrument_id: u32::from_le_bytes(
                buf[4..8]
                    .try_into()
                    .expect("range width matches the target array"),
            ),
            source_id: u16::from_le_bytes([buf[8], buf[9]]),
            flags: LiquidationFlags(buf[10]),
            method: LiquidationMethod(buf[11]),
            trade_id: u64_at(12),
            mark_price: u64_at(20) as i64,
            liquidated_user: buf[28..48]
                .try_into()
                .expect("range width matches the target array"),
        })
    }
}

impl AppMessage for Liquidation {
    const TYPE_ID: u8 = 0x08;
    const SIZE: usize = 48;
    const PORT_ROLES: &'static [PortRole] = &[PortRole::Mktdata];

    /// Refuses what [`Liquidation::defect`] names, where it is written. Only a
    /// decoded value can carry an unlisted `Method`, so this holds a
    /// re-encoder to the table.
    fn validate(&self) -> Result<(), EncodeError> {
        match self.defect() {
            Some(what) => Err(EncodeError::MalformedMessage {
                message: core::any::type_name::<Self>(),
                what,
            }),
            None => Ok(()),
        }
    }

    fn encode_into(&self, dst: &mut [u8]) {
        debug_assert_eq!(dst.len(), Self::SIZE);
        dst[0] = Self::TYPE_ID;
        dst[1] = Self::SIZE as u8;
        dst[2..4].copy_from_slice(&0u16.to_le_bytes());
        dst[4..8].copy_from_slice(&self.instrument_id.to_le_bytes());
        dst[8..10].copy_from_slice(&self.source_id.to_le_bytes());
        dst[10] = self.flags.get();
        dst[11] = self.method.get();
        dst[12..20].copy_from_slice(&self.trade_id.to_le_bytes());
        dst[20..28].copy_from_slice(&self.mark_price.to_le_bytes());
        dst[28..48].copy_from_slice(&self.liquidated_user);
    }

    // Liquidation carries no redundant Channel ID.
    fn stamp_channel_id(_dst: &mut [u8], _channel_id: u8) {}
}
