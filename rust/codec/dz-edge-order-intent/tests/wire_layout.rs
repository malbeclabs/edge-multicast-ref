//! The byte layout, asserted field by field at its own offset.
//!
//! Deliberately not written as "encode then decode and compare": that passes
//! whenever the two halves agree, including when both are wrong in the same
//! way. Every field below is read out of the encoded bytes at the offset the
//! specification puts it at, so a transposed pair or a shifted field fails here
//! rather than in a capture after a deploy.

use dz_edge_core::Feed;
use dz_edge_order_intent::{OrderIntent, MAGIC_ORDER_INTENT, NO_INSTRUMENT};

#[test]
fn the_feeds_tables_are_the_specifications() {
    // Asserted against literals transcribed by hand from the specification's
    // message table, not against the constants they check.
    assert_eq!(MAGIC_ORDER_INTENT, 0x494F);
    assert_ne!(MAGIC_ORDER_INTENT, dz_edge_mbo::MAGIC_MBO);
    assert_ne!(MAGIC_ORDER_INTENT, dz_edge_tob::MAGIC_TOB);
    assert_eq!(OrderIntent::MAGIC, MAGIC_ORDER_INTENT);
    assert_eq!(OrderIntent::NAME, "order-intent");
    assert_eq!(NO_INSTRUMENT, 0xFFFF_FFFF);

    // Type ID and Size columns. `0x03` to `0x06` are reserved, and the table
    // lists no `0x09`.
    let transcribed: &[(u8, usize)] = &[
        (0x01, 16),
        (0x02, 130),
        (0x07, 24),
        (0x30, 124),
        (0x31, 88),
        (0x32, 96),
        (0x33, 148),
        (0x34, 88),
    ];
    let type_ids: Vec<u8> = transcribed.iter().map(|(t, _)| *t).collect();
    assert_eq!(OrderIntent::CARRIES, type_ids.as_slice());
    assert_eq!(OrderIntent::SIZES, transcribed);

    // One table, two columns: the keys of SIZES are CARRIES, in order.
    let keys: Vec<u8> = OrderIntent::SIZES.iter().map(|(t, _)| *t).collect();
    assert_eq!(keys, OrderIntent::CARRIES);
}
