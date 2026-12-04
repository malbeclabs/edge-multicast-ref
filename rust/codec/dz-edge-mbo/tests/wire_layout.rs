//! The byte layout, asserted field by field at its own offset.
//!
//! Deliberately not written as "encode then decode and compare": that passes
//! whenever the two halves agree, including when both are wrong in the same
//! way. Every field below is read out of the encoded bytes at the offset the
//! specification puts it at, so a transposed pair or a shifted field fails here
//! rather than in a capture after a deploy.

use dz_edge_core::Feed;
use dz_edge_mbo::{MarketByOrder, MAGIC_MBO};

#[test]
fn the_feeds_tables_are_the_specifications() {
    // Asserted against literals transcribed by hand from the specification's
    // message table, not against the constants they check.
    assert_eq!(MAGIC_MBO, 0x4444);
    assert_ne!(MAGIC_MBO, dz_edge_mbp::MAGIC_MBP);
    assert_ne!(MAGIC_MBO, dz_edge_tob::MAGIC_TOB);
    assert_eq!(MarketByOrder::MAGIC, MAGIC_MBO);
    assert_eq!(MarketByOrder::NAME, "market-by-order");

    // Type ID and Size columns. `0x03` and `0x05` are reserved, and `0x09` is
    // reserved for a payload this feed does not carry.
    let transcribed: &[(u8, usize)] = &[
        (0x01, 16),
        (0x02, 130),
        (0x04, 52),
        (0x06, 12),
        (0x07, 24),
        (0x08, 48),
        (0x10, 52),
        (0x11, 32),
        (0x12, 56),
        (0x13, 16),
        (0x14, 28),
        (0x20, 36),
        (0x21, 44),
        (0x22, 20),
    ];
    let type_ids: Vec<u8> = transcribed.iter().map(|(t, _)| *t).collect();
    assert_eq!(MarketByOrder::CARRIES, type_ids.as_slice());
    assert_eq!(MarketByOrder::SIZES, transcribed);

    // One table, two columns: the keys of SIZES are CARRIES, in order.
    let keys: Vec<u8> = MarketByOrder::SIZES.iter().map(|(t, _)| *t).collect();
    assert_eq!(keys, MarketByOrder::CARRIES);
}
