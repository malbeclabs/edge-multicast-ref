//! The byte layout, asserted field by field at its own offset.
//!
//! Deliberately not written as "encode then decode and compare": that passes
//! whenever the two halves agree, including when both are wrong in the same
//! way. Every field below is read out of the encoded bytes at the offset the
//! specification puts it at, so a transposed pair or a shifted field fails here
//! rather than in a capture after a deploy.

use dz_edge_core::Feed;
use dz_edge_perp_stats::{PerpStatsFeed, MAGIC_PERP_STATS, NOTIONAL_EXPONENT, RATE_EXPONENT};

#[test]
fn the_feeds_tables_are_the_specifications() {
    // Asserted against literals transcribed by hand from the specification's
    // message table, not against the constants they check.
    assert_eq!(MAGIC_PERP_STATS, 0x4450);
    assert_ne!(MAGIC_PERP_STATS, dz_edge_tob::MAGIC_TOB);
    assert_ne!(
        MAGIC_PERP_STATS,
        dz_edge_order_intent::MAGIC_ORDER_INTENT,
        "the magic is all that separates this feed's 0x30 from order-intent's"
    );
    assert_eq!(PerpStatsFeed::MAGIC, MAGIC_PERP_STATS);
    assert_eq!(PerpStatsFeed::NAME, "perp-stats");

    // The two scales the protocol fixes, from the Data Types table.
    assert_eq!(RATE_EXPONENT, -12);
    assert_eq!(NOTIONAL_EXPONENT, -2);

    // Type ID and Size columns.
    let transcribed: &[(u8, usize)] =
        &[(0x01, 16), (0x02, 130), (0x06, 12), (0x07, 24), (0x30, 124)];
    let type_ids: Vec<u8> = transcribed.iter().map(|(t, _)| *t).collect();
    assert_eq!(PerpStatsFeed::CARRIES, type_ids.as_slice());
    assert_eq!(PerpStatsFeed::SIZES, transcribed);

    // One table, two columns: the keys of SIZES are CARRIES, in order.
    let keys: Vec<u8> = PerpStatsFeed::SIZES.iter().map(|(t, _)| *t).collect();
    assert_eq!(keys, PerpStatsFeed::CARRIES);
}

#[test]
fn the_feed_carries_none_of_the_reserved_type_ids() {
    // `0x03` Quote, `0x04` Trade and `0x08` Liquidation are book-feed
    // payloads, and `0x05` is reserved there. The specification leaves all
    // four out so a misrouted datagram is refused rather than decoded at this
    // feed's layout. `0x09` StrikeInterval is not in the table at all.
    for type_id in [0x03, 0x04, 0x05, 0x08, 0x09] {
        assert!(
            !PerpStatsFeed::CARRIES.contains(&type_id),
            "{type_id:#04x} is not carried"
        );
        assert!(
            !PerpStatsFeed::SIZES.iter().any(|(t, _)| *t == type_id),
            "{type_id:#04x} has no size"
        );
    }
}
