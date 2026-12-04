use crate::port_role::PortRole;

/// Implemented by every fixed-size application message in the feed family.
/// `DatagramBuilder` uses it to pack messages without knowing their types.
pub trait AppMessage {
    /// Message type ID byte.
    const TYPE_ID: u8;

    /// Fixed on-the-wire size in bytes, including the 4-byte message header.
    const SIZE: usize;

    /// The port roles this message may be carried on.
    ///
    /// Taken from the feed specifications' own message tables. The builder
    /// refuses a message on a role it does not list, so a spec violation fails
    /// at the push rather than on a capture after a deploy.
    const PORT_ROLES: &'static [PortRole];

    /// The magic of the one feed whose table defines this payload, for a payload
    /// that a feed in the family defines alone, under a Type ID another feed
    /// in the family uses for a different payload. `None`, the default: every
    /// feed that carries this Type ID carries this payload.
    ///
    /// The case [`Feed::SIZES`](crate::Feed::SIZES) cannot see. `0x30` is
    /// `OrderNew` in order-intent and `PerpStats` in perp-stats, both 124 bytes
    /// on mktdata, so the Type ID and the size both pass and only the magic on
    /// the wire tells the two apart. Without this constant one feed's payload
    /// pushes into the other's datagram unrefused, and every subscriber reads
    /// it at the wrong layout. The builder checks it after the size and before
    /// [`Self::validate`], and refuses a mismatch with
    /// [`EncodeError::AnotherFeedsPayload`](crate::EncodeError::AnotherFeedsPayload).
    ///
    /// A message shared across the family (`Heartbeat`, `EndOfSession`,
    /// `InstrumentDefinition`, `ManifestSummary`) keeps `None`, so it still
    /// pushes into every feed that carries it.
    const FEED_MAGIC: Option<u16> = None;

    /// Whether this message's fields may be sent together.
    ///
    /// Defaulted to `Ok`, because most message types constrain no combination
    /// and a required method would be ceremony on every one of them. A type
    /// whose specification forbids a pairing implements it, and the builder
    /// refuses the push — the same argument as `PORT_ROLES`: a violation fails
    /// where it is written rather than on a capture after a deploy.
    ///
    /// Not a substitute for a decoder's own refusal. A decoder meets bytes
    /// somebody else encoded, and this only governs what this build emits.
    ///
    /// # Errors
    ///
    /// [`EncodeError::MalformedMessage`], naming the combination.
    fn validate(&self) -> Result<(), crate::EncodeError> {
        Ok(())
    }

    /// Encode into `dst`, which MUST be exactly `SIZE` bytes.
    ///
    /// Implementations guard this with a `debug_assert!`, so an over-long slice
    /// trips in debug builds and, in release, has its first `SIZE` bytes written
    /// with the remainder left untouched. Either way a caller reusing a scratch
    /// buffer must slice to `SIZE` before transmitting, or stale bytes ride along
    /// behind the message.
    fn encode_into(&self, dst: &mut [u8]);

    /// Stamp the datagram's `Channel ID` into a message that carries one
    /// redundantly with the datagram header.
    ///
    /// Every message type must implement this. A message carrying a `Channel
    /// ID` redundant with the datagram header writes it at its own offset, so
    /// the offset stays private to the message that owns it and this trait
    /// still names a behaviour rather than a byte position. A message with no
    /// such field writes an empty body - an explicit statement that it has
    /// nothing to stamp, rather than an inherited default silently doing
    /// nothing. The builder calls this after `encode_into`, so a
    /// caller-supplied value cannot disagree with the header that frames it.
    fn stamp_channel_id(dst: &mut [u8], channel_id: u8);
}
