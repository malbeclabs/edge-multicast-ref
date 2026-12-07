use dz_edge_core::{
    AppMessage, ChannelSequence, DatagramBuilder, DecodeError, EncodeError, PortRole, ResetCount,
};
use dz_edge_tob::{
    LiquidatedSide, Liquidation, LiquidationFlags, LiquidationMethod, Quote, TopOfBook, Trade,
    MAGIC_TOB,
};

#[test]
fn magic_tob_matches_the_spec() {
    assert_eq!(MAGIC_TOB, 0x445A, "\"DZ\", top-of-book datagram delimiter");
}

fn sample_quote() -> Quote {
    Quote {
        instrument_id: 0x1112_1314,
        source_id: 0x2122,
        update_flags: 0x03,
        source_timestamp_ns: 0x3132_3334_3536_3738,
        bid_price: -12_345,
        bid_qty: 6789,
        ask_price: 54_321,
        ask_qty: 9876,
        bid_source_count: 4,
        ask_source_count: 5,
        venue_update_id: 0x4142_4344,
    }
}

#[test]
fn quote_fields_land_at_their_spec_offsets() {
    let q = sample_quote();
    let mut b = [0u8; Quote::SIZE];
    q.encode_into(&mut b);

    assert_eq!(b.len(), 60);
    assert_eq!(b[0], 0x03, "offset 0: Type");
    assert_eq!(b[1], 60, "offset 1: Length");
    assert_eq!(
        &b[4..8],
        &0x1112_1314u32.to_le_bytes(),
        "offset 4: Instrument ID"
    );
    assert_eq!(&b[8..10], &0x2122u16.to_le_bytes(), "offset 8: Source ID");
    assert_eq!(b[10], 0x03, "offset 10: Update Flags");
    assert_eq!(b[11], 0, "offset 11: Reserved");
    assert_eq!(
        &b[12..20],
        &0x3132_3334_3536_3738u64.to_le_bytes(),
        "offset 12: Source Timestamp"
    );
    assert_eq!(
        &b[20..28],
        &(-12_345i64).to_le_bytes(),
        "offset 20: Bid Price"
    );
    assert_eq!(
        &b[28..36],
        &6789u64.to_le_bytes(),
        "offset 28: Bid Quantity"
    );
    assert_eq!(&b[36..44], &54_321i64.to_le_bytes(), "offset 36: Ask Price");
    assert_eq!(
        &b[44..52],
        &9876u64.to_le_bytes(),
        "offset 44: Ask Quantity"
    );
    assert_eq!(
        &b[52..54],
        &4u16.to_le_bytes(),
        "offset 52: Bid Source Count"
    );
    assert_eq!(
        &b[54..56],
        &5u16.to_le_bytes(),
        "offset 54: Ask Source Count"
    );
    assert_eq!(
        &b[56..60],
        &0x4142_4344u32.to_le_bytes(),
        "offset 56: Venue Update ID"
    );
}

#[test]
fn venue_update_id_defaults_to_zero_and_encodes_as_the_old_padding() {
    // Every field of the default is zero, the wire's *unavailable*.
    assert_eq!(Quote::default().venue_update_id, 0);
    let mut header_only = [0u8; Quote::SIZE];
    header_only[0] = 0x03;
    header_only[1] = 60;
    assert_eq!(encoded(Quote::default()), header_only);

    // A caller that states every field it used to and leaves the new one to
    // the default writes the four zero bytes the padding always was, and
    // nothing else moves.
    let unset = encoded(Quote {
        venue_update_id: 0,
        ..sample_quote()
    });
    let set = encoded(sample_quote());
    assert_eq!(
        &unset[56..60],
        &[0, 0, 0, 0],
        "offset 56: zero is unavailable"
    );
    assert_eq!(unset[..56], set[..56]);
}

#[test]
fn venue_update_id_decodes_from_offset_56_little_endian() {
    let mut b = encoded(Quote {
        venue_update_id: 0,
        ..sample_quote()
    });
    b[56..60].copy_from_slice(&[0x01, 0x00, 0x00, 0x80]);
    assert_eq!(Quote::decode(&b).unwrap().venue_update_id, 0x8000_0001);
}

#[test]
fn venue_update_id_round_trips_at_its_extremes() {
    for id in [1, u32::MAX, 0x8000_0000] {
        let q = Quote {
            venue_update_id: id,
            ..sample_quote()
        };
        assert_eq!(Quote::decode(&encoded(q)).unwrap(), q, "{id:#x}");
    }
}

fn encoded(q: Quote) -> [u8; Quote::SIZE] {
    let mut b = [0u8; Quote::SIZE];
    q.encode_into(&mut b);
    b
}

#[test]
fn quote_round_trips() {
    let q = sample_quote();
    let mut b = [0u8; Quote::SIZE];
    q.encode_into(&mut b);
    assert_eq!(Quote::decode(&b).unwrap(), q);
}

#[test]
fn a_negative_price_survives_the_round_trip() {
    // Price is i64. A negative price must not wrap to a huge
    // positive quantity on the far side.
    let mut q = sample_quote();
    q.bid_price = i64::MIN + 1;
    let mut b = [0u8; Quote::SIZE];
    q.encode_into(&mut b);
    assert_eq!(Quote::decode(&b).unwrap().bid_price, i64::MIN + 1);
}

#[test]
fn quote_decode_rejects_a_declared_length_that_is_not_the_fixed_size() {
    let mut b = [0u8; Quote::SIZE];
    sample_quote().encode_into(&mut b);
    b[1] = 61; // lie about the length
    assert!(matches!(
        Quote::decode(&b),
        Err(DecodeError::LengthMismatch {
            type_id: 0x03,
            declared: 61,
            expected: 60
        })
    ));
}

#[test]
fn quote_decode_rejects_a_buffer_shorter_than_the_fixed_size() {
    let mut b = [0u8; Quote::SIZE];
    sample_quote().encode_into(&mut b);
    assert!(matches!(
        Quote::decode(&b[..59]),
        Err(DecodeError::ShortBuffer { need: 60, got: 59 })
    ));
}

#[test]
fn quote_decode_rejects_a_type_id_that_is_not_its_own() {
    let mut b = [0u8; Quote::SIZE];
    sample_quote().encode_into(&mut b);
    b[0] = 0xFF;
    assert!(matches!(
        Quote::decode(&b),
        Err(DecodeError::BadTypeId(0xFF))
    ));
}

#[test]
fn trade_fields_land_at_their_spec_offsets() {
    let t = Trade {
        instrument_id: 7,
        source_id: 9,
        aggressor_side: 1,
        trade_flags: 0x02,
        source_timestamp_ns: 0x4142_4344_4546_4748,
        trade_price: 100,
        trade_qty: 200,
        trade_id: 300,
        cumulative_volume: 400,
    };
    let mut b = [0u8; Trade::SIZE];
    t.encode_into(&mut b);

    assert_eq!(b.len(), 52);
    assert_eq!(b[0], 0x04, "offset 0: Type");
    assert_eq!(b[1], 52, "offset 1: Length");
    assert_eq!(&b[4..8], &7u32.to_le_bytes(), "offset 4: Instrument ID");
    assert_eq!(&b[8..10], &9u16.to_le_bytes(), "offset 8: Source ID");
    assert_eq!(b[10], 1, "offset 10: Aggressor Side");
    assert_eq!(b[11], 0x02, "offset 11: Trade Flags");
    assert_eq!(
        &b[12..20],
        &0x4142_4344_4546_4748u64.to_le_bytes(),
        "offset 12: Source Timestamp"
    );
    assert_eq!(&b[20..28], &100i64.to_le_bytes(), "offset 20: Trade Price");
    assert_eq!(
        &b[28..36],
        &200u64.to_le_bytes(),
        "offset 28: Trade Quantity"
    );
    assert_eq!(&b[36..44], &300u64.to_le_bytes(), "offset 36: Trade ID");
    assert_eq!(
        &b[44..52],
        &400u64.to_le_bytes(),
        "offset 44: Cumulative Volume"
    );

    assert_eq!(Trade::decode(&b).unwrap(), t);
}

#[test]
fn a_negative_trade_price_survives_the_round_trip() {
    // Trade Price is i64. A sign error would decode as a huge positive
    // price with nothing on the wire to reveal it.
    let mut t = Trade {
        instrument_id: 7,
        source_id: 9,
        aggressor_side: 1,
        trade_flags: 0x02,
        source_timestamp_ns: 0x4142_4344_4546_4748,
        trade_price: 100,
        trade_qty: 200,
        trade_id: 300,
        cumulative_volume: 400,
    };
    t.trade_price = i64::MIN + 1;
    let mut b = [0u8; Trade::SIZE];
    t.encode_into(&mut b);
    assert_eq!(Trade::decode(&b).unwrap().trade_price, i64::MIN + 1);
}

#[test]
fn trade_decode_rejects_a_declared_length_that_is_not_the_fixed_size() {
    let t = Trade {
        instrument_id: 7,
        source_id: 9,
        aggressor_side: 1,
        trade_flags: 0x02,
        source_timestamp_ns: 0,
        trade_price: 100,
        trade_qty: 200,
        trade_id: 300,
        cumulative_volume: 400,
    };
    let mut b = [0u8; Trade::SIZE];
    t.encode_into(&mut b);
    b[1] = 53; // lie about the length
    assert!(matches!(
        Trade::decode(&b),
        Err(DecodeError::LengthMismatch {
            type_id: 0x04,
            declared: 53,
            expected: 52
        })
    ));
}

#[test]
fn trade_decode_rejects_a_buffer_shorter_than_the_fixed_size() {
    let t = Trade {
        instrument_id: 7,
        source_id: 9,
        aggressor_side: 1,
        trade_flags: 0x02,
        source_timestamp_ns: 0,
        trade_price: 100,
        trade_qty: 200,
        trade_id: 300,
        cumulative_volume: 400,
    };
    let mut b = [0u8; Trade::SIZE];
    t.encode_into(&mut b);
    assert!(matches!(
        Trade::decode(&b[..51]),
        Err(DecodeError::ShortBuffer { need: 52, got: 51 })
    ));
}

#[test]
fn a_quote_on_mktdata_succeeds() {
    let channel = ChannelSequence::new(0, ResetCount(0));
    let mut b = DatagramBuilder::<TopOfBook>::new(channel, PortRole::Mktdata, 1232);
    b.push(&sample_quote()).unwrap();
}

#[test]
fn a_quote_pushed_into_a_refdata_builder_is_a_countable_error() {
    let channel = ChannelSequence::new(0, ResetCount(0));
    let mut b = DatagramBuilder::<TopOfBook>::new(channel, PortRole::Refdata, 1232);
    let err = b.push(&sample_quote()).unwrap_err();
    assert_eq!(
        err,
        EncodeError::WrongPortRole {
            message: core::any::type_name::<Quote>(),
            role: "refdata",
        }
    );
}

// ---------------------------------------------------------------------------
// Liquidation
// ---------------------------------------------------------------------------

/// Distinct values in every field, so a transposed pair cannot pass, and
/// `liquidated_user` bytes `1..=20`, so a slice taken one byte off fails.
fn sample_liquidation() -> Liquidation {
    let mut liquidated_user = [0u8; 20];
    for (i, b) in liquidated_user.iter_mut().enumerate() {
        *b = i as u8 + 1;
    }
    Liquidation {
        instrument_id: 0x1112_1314,
        source_id: 0x2122,
        flags: LiquidationFlags::new(LiquidatedSide::Short, true),
        method: LiquidationMethod::BACKSTOP,
        trade_id: 0x3132_3334_3536_3738,
        mark_price: 0x4142_4344_4546_4748,
        liquidated_user,
    }
}

fn encoded_liquidation(l: &Liquidation) -> [u8; Liquidation::SIZE] {
    let mut b = [0u8; Liquidation::SIZE];
    l.encode_into(&mut b);
    b
}

#[test]
fn liquidation_fields_land_at_their_spec_offsets() {
    // Into a buffer of 0xFF, so a byte the encoder forgot to write shows.
    let mut b = [0xFFu8; Liquidation::SIZE];
    sample_liquidation().encode_into(&mut b);

    assert_eq!(b.len(), 48);
    assert_eq!(b[0], 0x08, "offset 0: Type");
    assert_eq!(b[1], 48, "offset 1: Length");
    assert_eq!(&b[2..4], &[0, 0], "offset 2: Flags, the builder's to stamp");
    assert_eq!(
        &b[4..8],
        &0x1112_1314u32.to_le_bytes(),
        "offset 4: Instrument ID"
    );
    assert_eq!(&b[8..10], &0x2122u16.to_le_bytes(), "offset 8: Source ID");
    assert_eq!(b[10], 0b11, "offset 10: Liquidation Flags, short and ADL");
    assert_eq!(b[11], 1, "offset 11: Method, backstop");
    assert_eq!(
        &b[12..20],
        &0x3132_3334_3536_3738u64.to_le_bytes(),
        "offset 12: Trade ID"
    );
    assert_eq!(
        &b[20..28],
        &0x4142_4344_4546_4748i64.to_le_bytes(),
        "offset 20: Mark Price"
    );
    let user: Vec<u8> = (1..=20).collect();
    assert_eq!(&b[28..48], user.as_slice(), "offset 28: Liquidated User");
}

#[test]
fn a_liquidation_round_trips_through_its_own_bytes() {
    let mut l = sample_liquidation();
    // Mark Price is i64. A sign error would decode as a huge positive price
    // with nothing on the wire to reveal it.
    l.mark_price = i64::MIN + 1;
    assert_eq!(Liquidation::decode(&encoded_liquidation(&l)).unwrap(), l);
}

#[test]
fn liquidation_decode_rejects_a_short_buffer() {
    let b = encoded_liquidation(&sample_liquidation());
    assert!(matches!(
        Liquidation::decode(&b[..47]),
        Err(DecodeError::ShortBuffer { need: 48, got: 47 })
    ));
}

#[test]
fn liquidation_decode_rejects_another_type_id() {
    let mut b = encoded_liquidation(&sample_liquidation());
    b[0] = 0x04;
    assert!(matches!(
        Liquidation::decode(&b),
        Err(DecodeError::BadTypeId(0x04))
    ));
}

#[test]
fn liquidation_decode_rejects_a_declared_length_that_is_not_48() {
    let mut b = encoded_liquidation(&sample_liquidation());
    b[1] = 52;
    assert!(matches!(
        Liquidation::decode(&b),
        Err(DecodeError::LengthMismatch {
            type_id: 0x08,
            declared: 52,
            expected: 48
        })
    ));
}

#[test]
fn the_liquidated_side_is_bit_zero_and_adl_is_bit_one() {
    for (side, adl, byte) in [
        (LiquidatedSide::Long, false, 0),
        (LiquidatedSide::Short, false, 1),
        (LiquidatedSide::Long, true, 2),
        (LiquidatedSide::Short, true, 3),
    ] {
        let flags = LiquidationFlags::new(side, adl);
        assert_eq!(flags.get(), byte, "{side:?}, adl {adl}");
        assert_eq!(flags.liquidated_side(), side, "{byte:#04b} reads back");
        assert_eq!(flags.is_adl(), adl, "{byte:#04b} reads back");
    }
}

#[test]
fn flag_bits_two_to_seven_survive_decode_and_are_not_a_defect() {
    // The specification does not reserve them, so a decoder keeps them and the
    // push does not refuse them. Short liquidated, not ADL, and every high bit.
    let mut b = encoded_liquidation(&sample_liquidation());
    b[10] = 0xFD;
    let l = Liquidation::decode(&b).unwrap();
    assert_eq!(l.flags.get(), 0xFD);
    assert_eq!(l.flags.liquidated_side(), LiquidatedSide::Short);
    assert!(!l.flags.is_adl());
    assert_eq!(l.defect(), None);
}

#[test]
fn an_unlisted_method_decodes_and_is_refused_at_the_push() {
    let mut b = encoded_liquidation(&sample_liquidation());
    b[11] = 7;
    let l = Liquidation::decode(&b).expect("an unlisted Method is not a framing error");
    assert_eq!(l.method.get(), 7);
    assert!(!l.method.is_assigned());
    assert!(l.defect().is_some(), "defect names the unlisted Method");

    let channel = ChannelSequence::new(0, ResetCount(0));
    let mut builder = DatagramBuilder::<TopOfBook>::new(channel, PortRole::Mktdata, 1232);
    assert!(matches!(
        builder.push(&l),
        Err(EncodeError::MalformedMessage { .. })
    ));
    assert!(builder.is_empty());
}

#[test]
fn the_method_table_is_the_specifications() {
    // Market 0, backstop 1, unknown 0xFF, and nothing else.
    for byte in 0..=u8::MAX {
        let listed = matches!(byte, 0 | 1 | 0xFF);
        assert_eq!(
            LiquidationMethod::assigned(byte).is_some(),
            listed,
            "byte {byte:#04x}"
        );
    }
    assert_eq!(LiquidationMethod::MARKET.get(), 0);
    assert_eq!(LiquidationMethod::BACKSTOP.get(), 1);
    assert_eq!(LiquidationMethod::UNKNOWN.get(), 0xFF);
    let mut all: Vec<u8> = LiquidationMethod::ALL.iter().map(|m| m.get()).collect();
    all.sort_unstable();
    assert_eq!(all, [0, 1, 0xFF], "ALL lists each assigned value once");
}

#[test]
fn annotates_needs_the_trade_id_the_instrument_and_the_engine() {
    let l = sample_liquidation();
    let trade = Trade {
        instrument_id: l.instrument_id,
        source_id: l.source_id,
        aggressor_side: 2,
        trade_flags: 0,
        source_timestamp_ns: 1,
        trade_price: 100,
        trade_qty: 200,
        trade_id: l.trade_id,
        cumulative_volume: 0,
    };
    assert!(l.annotates(&trade));
    assert!(!l.annotates(&Trade {
        trade_id: l.trade_id + 1,
        ..trade
    }));
    assert!(!l.annotates(&Trade {
        instrument_id: l.instrument_id + 1,
        ..trade
    }));
    assert!(!l.annotates(&Trade {
        source_id: l.source_id + 1,
        ..trade
    }));
}

#[test]
fn a_liquidation_is_refused_on_the_refdata_role() {
    let channel = ChannelSequence::new(0, ResetCount(0));
    let mut b = DatagramBuilder::<TopOfBook>::new(channel, PortRole::Refdata, 1232);
    assert_eq!(
        b.push(&sample_liquidation()).unwrap_err(),
        EncodeError::WrongPortRole {
            message: core::any::type_name::<Liquidation>(),
            role: "refdata",
        }
    );
}

#[test]
fn a_liquidation_stamps_no_channel_id_over_its_own_body() {
    let mut b = encoded_liquidation(&sample_liquidation());
    let before = b;
    Liquidation::stamp_channel_id(&mut b, 0xAB);
    assert_eq!(b, before);
}
