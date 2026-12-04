/// A feed in the DoubleZero Edge family.
///
/// `Magic` is what rejects a datagram misrouted from another feed in the
/// family, so it belongs to the feed rather than to a call site that has to
/// remember it.
pub trait Feed {
    /// The datagram delimiter for this feed.
    const MAGIC: u16;

    /// The feed's name, for diagnostics.
    const NAME: &'static str;

    /// Every message Type ID this feed's specification carries.
    ///
    /// **The specification's own message table, as a constant**, and it exists
    /// because the magic alone does not stop the mistake it looks like it
    /// stops. A [`DatagramBuilder`](crate::DatagramBuilder) is generic over the
    /// feed, so the magic on the wire is always right — but `push` took any
    /// [`AppMessage`](crate::AppMessage) and validated only its port role.
    /// Nothing refused a `Quote` in a market-by-price datagram, and `0x03` is
    /// not in that feed's table: a subscriber would read a message the feed it
    /// subscribed to does not define.
    ///
    /// That is the same class of defect as an `Action` table numbered from the
    /// wrong value — a byte the codec permits and a specification forbids —
    /// and it is caught the same way: by holding the code to a table
    /// transcribed from the specification rather than to itself.
    ///
    /// A shared Type ID appears in every feed in the family that carries it.
    /// The wire's cross-specification policy requires such a message to mean
    /// the same thing in each, which is why one entry in several tables is
    /// correct rather than a duplication to factor out.
    const CARRIES: &'static [u8];

    /// The Size column of the same message table: the size of each Type ID in
    /// `CARRIES`, for a feed that shares a Type ID with another feed in the
    /// family at another size. Empty, the default, means the builder checks the
    /// Type ID only.
    ///
    /// `CARRIES` alone cannot tell two layouts under one number apart, and the
    /// family has one: `0x20 SnapshotBegin` is 40 bytes in market-by-price and
    /// 36 in market-by-order. Without this table the 40-byte message pushes
    /// into a market-by-order datagram unrefused, and a subscriber that checks
    /// the body length fails the whole datagram. The mistake is one `use` line
    /// away, which is why the builder holds it and not a reviewer.
    ///
    /// A feed that lists sizes lists every Type ID it carries, so a test can
    /// hold the keys equal to `CARRIES` and a message added to one table and
    /// not the other fails there.
    ///
    /// It does not separate two payloads of one size under one number. `0x30`
    /// is `OrderNew` in order-intent and `PerpStats` in perp-stats, both 124
    /// bytes, so both tables agree and both messages pass. Each of those
    /// messages states [`AppMessage::FEED_MAGIC`](crate::AppMessage::FEED_MAGIC)
    /// instead, and the builder checks it after this table.
    const SIZES: &'static [(u8, usize)] = &[];

    /// Whether this feed's specification carries a Type ID.
    #[must_use]
    fn carries(type_id: u8) -> bool {
        // A linear scan over a handful of bytes, on a path that then writes a
        // whole message. `contains` on a slice is what a `match` would compile
        // to and it cannot fall out of step with the table above.
        Self::CARRIES.contains(&type_id)
    }
}
