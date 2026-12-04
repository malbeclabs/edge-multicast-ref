//! The byte layout, asserted field by field at its own offset.
//!
//! Deliberately not written as "encode then decode and compare": that passes
//! whenever the two halves agree, including when both are wrong in the same
//! way. Every field below is read out of the encoded bytes at the offset the
//! specification puts it at, so a transposed pair or a shifted field fails here
//! rather than in a capture after a deploy.

use dz_edge_core::{
    AppMessage, ChannelSequence, DatagramBuilder, DecodeError, EncodeError, Feed, PortRole,
    ResetCount,
};
use dz_edge_perp_stats::{
    PerpStats, PerpStatsFeed, MAGIC_PERP_STATS, NOTIONAL_EXPONENT, RATE_EXPONENT,
};

/// Every field distinct, so a transposed pair cannot pass. Each 8-byte field
/// counts up from its own high nibble, and the three rates are negative, so a
/// read at the wrong signedness cannot pass either.
fn layout_perp_stats() -> PerpStats {
    PerpStats {
        instrument_id: 0x0102_0304,
        source_id: 0x0506,
        funding_interval_hours: 0x07,
        fetched_ts_ns: 0x1112_1314_1516_1718,
        mark_price_raw: 0x2122_2324_2526_2728,
        oracle_price_raw: 0x3132_3334_3536_3738,
        mid_price_raw: 0x4142_4344_4546_4748,
        prev_day_price_raw: 0x5152_5354_5556_5758,
        impact_bid_price_raw: 0x6162_6364_6566_6768,
        impact_ask_price_raw: 0x7172_7374_7576_7778,
        open_interest_raw: 0x8182_8384_8586_8788,
        day_base_volume_raw: 0x9192_9394_9596_9798,
        day_notional_volume_raw: 0xA1A2_A3A4_A5A6_A7A8,
        funding_raw: -0x0B1B_2B3B_4B5B_6B7B,
        predicted_funding_raw: -0x0C1C_2C3C_4C5C_6C7C,
        premium_raw: -0x0D1D_2D3D_4D5D_6D7D,
        next_funding_time_ns: 0xE1E2_E3E4_E5E6_E7E8,
    }
}

/// Encoded into a buffer of `0xFF`, so a byte the encoder forgets to write
/// shows as `0xFF` rather than as a zero that happens to be right.
fn encoded<M: AppMessage>(message: &M) -> Vec<u8> {
    let mut buf = vec![0xFFu8; M::SIZE];
    message.encode_into(&mut buf);
    buf
}

fn u16_at(buf: &[u8], at: usize) -> u16 {
    u16::from_le_bytes(buf[at..at + 2].try_into().expect("two bytes"))
}

fn u32_at(buf: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(buf[at..at + 4].try_into().expect("four bytes"))
}

fn u64_at(buf: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(buf[at..at + 8].try_into().expect("eight bytes"))
}

fn i64_at(buf: &[u8], at: usize) -> i64 {
    i64::from_le_bytes(buf[at..at + 8].try_into().expect("eight bytes"))
}

fn builder(role: PortRole) -> DatagramBuilder<PerpStatsFeed> {
    DatagramBuilder::<PerpStatsFeed>::new(ChannelSequence::new(1, ResetCount(1)), role, 1232)
}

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

// ---------------------------------------------------------------------------
// The message, offset by offset from the specification's table
// ---------------------------------------------------------------------------

#[test]
fn perp_stats_puts_every_field_where_the_spec_says() {
    let buf = encoded(&layout_perp_stats());
    assert_eq!(buf.len(), 124, "the specification's length");
    assert_eq!(buf[0], 0x30, "offset 0: Type");
    assert_eq!(buf[1], 124, "offset 1: Length");
    assert_eq!(u16_at(&buf, 2), 0, "offset 2: Flags, always 0 on this feed");
    assert_eq!(u32_at(&buf, 4), 0x0102_0304, "offset 4: Instrument ID");
    assert_eq!(u16_at(&buf, 8), 0x0506, "offset 8: Source ID");
    assert_eq!(buf[10], 0x07, "offset 10: Funding Interval Hours");
    assert_eq!(buf[11], 0, "offset 11: Reserved");
    assert_eq!(
        u64_at(&buf, 12),
        0x1112_1314_1516_1718,
        "offset 12: Source Timestamp"
    );
    assert_eq!(
        i64_at(&buf, 20),
        0x2122_2324_2526_2728,
        "offset 20: Mark Price"
    );
    assert_eq!(
        i64_at(&buf, 28),
        0x3132_3334_3536_3738,
        "offset 28: Oracle Price"
    );
    assert_eq!(
        i64_at(&buf, 36),
        0x4142_4344_4546_4748,
        "offset 36: Mid Price"
    );
    assert_eq!(
        i64_at(&buf, 44),
        0x5152_5354_5556_5758,
        "offset 44: Prev Day Price"
    );
    assert_eq!(
        i64_at(&buf, 52),
        0x6162_6364_6566_6768,
        "offset 52: Impact Bid Price"
    );
    assert_eq!(
        i64_at(&buf, 60),
        0x7172_7374_7576_7778,
        "offset 60: Impact Ask Price"
    );
    assert_eq!(
        u64_at(&buf, 68),
        0x8182_8384_8586_8788,
        "offset 68: Open Interest"
    );
    assert_eq!(
        u64_at(&buf, 76),
        0x9192_9394_9596_9798,
        "offset 76: Day Base Volume"
    );
    assert_eq!(
        u64_at(&buf, 84),
        0xA1A2_A3A4_A5A6_A7A8,
        "offset 84: Day Notional Volume"
    );
    assert_eq!(
        i64_at(&buf, 92),
        -0x0B1B_2B3B_4B5B_6B7B,
        "offset 92: Funding"
    );
    assert_eq!(
        i64_at(&buf, 100),
        -0x0C1C_2C3C_4C5C_6C7C,
        "offset 100: Predicted Funding"
    );
    assert_eq!(
        i64_at(&buf, 108),
        -0x0D1D_2D3D_4D5D_6D7D,
        "offset 108: Premium"
    );
    assert_eq!(
        u64_at(&buf, 116),
        0xE1E2_E3E4_E5E6_E7E8,
        "offset 116: Next Funding Time"
    );
}

#[test]
fn byte_eleven_is_written_as_zero_over_a_dirty_buffer() {
    // A caller may reuse a scratch buffer, so the encoder writes zero over
    // whatever was there rather than leaving it. `encoded` starts from 0xFF.
    assert_eq!(encoded(&layout_perp_stats())[11], 0);
    assert_eq!(encoded(&PerpStats::unavailable(1, 2, 3))[11], 0);
}

#[test]
fn a_non_zero_byte_eleven_decodes_to_the_same_message() {
    // Receivers must ignore a reserved byte. A decoder that refused one would
    // hide a message from the recorder over a byte that carries nothing.
    let mut bytes = encoded(&layout_perp_stats());
    bytes[11] = 0xA5;
    assert_eq!(
        PerpStats::decode(&bytes).expect("decodes"),
        layout_perp_stats()
    );
}

// ---------------------------------------------------------------------------
// Round trips and framing
// ---------------------------------------------------------------------------

#[test]
fn perp_stats_round_trips_through_its_own_bytes() {
    // The layout fixture carries three negative rates.
    assert_eq!(
        PerpStats::decode(&encoded(&layout_perp_stats())).expect("decodes"),
        layout_perp_stats()
    );

    // The widest values in every unsigned field, so a narrowing read cannot
    // pass, and the most negative in every signed one, so a read at the wrong
    // signedness cannot either.
    let wide = PerpStats {
        instrument_id: u32::MAX,
        source_id: u16::MAX,
        funding_interval_hours: u8::MAX,
        fetched_ts_ns: u64::MAX,
        mark_price_raw: i64::MIN,
        oracle_price_raw: i64::MIN,
        mid_price_raw: i64::MIN,
        prev_day_price_raw: i64::MIN,
        impact_bid_price_raw: i64::MIN,
        impact_ask_price_raw: i64::MIN,
        open_interest_raw: u64::MAX,
        day_base_volume_raw: u64::MAX,
        day_notional_volume_raw: u64::MAX,
        funding_raw: i64::MIN,
        predicted_funding_raw: i64::MIN,
        premium_raw: i64::MIN,
        next_funding_time_ns: u64::MAX,
    };
    assert_eq!(PerpStats::decode(&encoded(&wide)).expect("decodes"), wide);
}

#[test]
fn perp_stats_decode_rejects_a_short_buffer() {
    let buf = encoded(&layout_perp_stats());
    for len in 0..124 {
        assert_eq!(
            PerpStats::decode(&buf[..len]).unwrap_err(),
            DecodeError::ShortBuffer {
                need: 124,
                got: len
            },
            "a {len}-byte buffer"
        );
    }
}

#[test]
fn perp_stats_decode_rejects_another_type_id() {
    // `0x31` is order-intent's OrderCancel, and `0x04` a book feed's Trade:
    // neither is this layout.
    for another in [0x31, 0x04] {
        let mut buf = encoded(&layout_perp_stats());
        buf[0] = another;
        assert_eq!(
            PerpStats::decode(&buf).unwrap_err(),
            DecodeError::BadTypeId(another)
        );
    }
}

#[test]
fn perp_stats_decode_rejects_a_declared_length_that_is_not_124() {
    // Longer too: a publisher's claim this build does not know is refused,
    // not read at the length it knows.
    for declared in [120, 128] {
        let mut buf = encoded(&layout_perp_stats());
        buf.resize(128, 0);
        buf[1] = declared;
        assert_eq!(
            PerpStats::decode(&buf).unwrap_err(),
            DecodeError::LengthMismatch {
                type_id: 0x30,
                declared,
                expected: 124,
            }
        );
    }
}

// ---------------------------------------------------------------------------
// The marker for a missing value
// ---------------------------------------------------------------------------

#[test]
fn the_unavailable_message_states_only_its_identity_and_fetch_time() {
    assert_eq!(PerpStats::UNAVAILABLE, 0, "perp-stats/spec.md:133");
    let m = PerpStats::unavailable(0x0102_0304, 0x0506, 0x1112_1314_1516_1718);
    let buf = encoded(&m);
    assert_eq!(u32_at(&buf, 4), 0x0102_0304, "Instrument ID is stated");
    assert_eq!(u16_at(&buf, 8), 0x0506, "Source ID is stated");
    assert_eq!(
        u64_at(&buf, 12),
        0x1112_1314_1516_1718,
        "Source Timestamp is stated"
    );
    // Every other body byte is the marker, the reserved byte included.
    assert_eq!(buf[10], 0, "Funding Interval Hours");
    assert_eq!(buf[11], 0, "Reserved");
    assert!(
        buf[20..124].iter().all(|b| *b == 0),
        "every value from Mark Price to Next Funding Time is 0: {:?}",
        &buf[20..124]
    );
    assert_eq!(
        m,
        PerpStats {
            instrument_id: 0x0102_0304,
            source_id: 0x0506,
            funding_interval_hours: 0,
            fetched_ts_ns: 0x1112_1314_1516_1718,
            mark_price_raw: 0,
            oracle_price_raw: 0,
            mid_price_raw: 0,
            prev_day_price_raw: 0,
            impact_bid_price_raw: 0,
            impact_ask_price_raw: 0,
            open_interest_raw: 0,
            day_base_volume_raw: 0,
            day_notional_volume_raw: 0,
            funding_raw: 0,
            predicted_funding_raw: 0,
            premium_raw: 0,
            next_funding_time_ns: 0,
        }
    );
}

// ---------------------------------------------------------------------------
// What the message says about itself
// ---------------------------------------------------------------------------

#[test]
fn perp_stats_is_refused_on_refdata() {
    // Mktdata only (`perp-stats/spec.md:78`). The feed has no snapshot port,
    // so a snapshot builder is a mistake too.
    assert_eq!(PerpStats::PORT_ROLES, &[PortRole::Mktdata]);
    for (role, name) in [
        (PortRole::Refdata, "refdata"),
        (PortRole::Snapshot, "snapshot"),
    ] {
        let mut b = builder(role);
        let refused = b.push(&layout_perp_stats());
        assert!(
            matches!(refused, Err(EncodeError::WrongPortRole { role, .. }) if role == name),
            "{refused:?}"
        );
        assert!(b.is_empty());
    }
    builder(PortRole::Mktdata)
        .push(&layout_perp_stats())
        .expect("mktdata carries PerpStats");
}

#[test]
fn no_message_stamps_a_channel_id_over_its_own_body() {
    // PerpStats carries none, so the stamp must be a no-op rather than a
    // write at a plausible-looking offset.
    let mut buf = encoded(&layout_perp_stats());
    let before = buf.clone();
    PerpStats::stamp_channel_id(&mut buf, 0xAB);
    assert_eq!(buf, before);
}

#[test]
fn perp_stats_names_this_feed() {
    // `0x30` is order-intent's OrderNew too, at the same size on the same
    // port, so the magic the message names is all the builder can tell them
    // apart by.
    assert_eq!(PerpStats::FEED_MAGIC, Some(MAGIC_PERP_STATS));
    assert_eq!(MAGIC_PERP_STATS, 0x4450);
}
