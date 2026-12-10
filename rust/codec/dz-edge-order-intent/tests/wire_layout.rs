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
use dz_edge_order_intent::{
    EventFlags, Grouping, ModifyTarget, OrderCancel, OrderCancelByClientId, OrderIntent,
    OrderModify, OrderNew, OrderType, ScheduleCancel, Side, TimeInForce, TriggerRole,
    MAGIC_ORDER_INTENT, NO_INSTRUMENT,
};

/// `N` bytes counting up from `start`, so an array read from the wrong
/// offset, or written backwards, cannot pass.
fn seq<const N: usize>(start: u8) -> [u8; N] {
    core::array::from_fn(|i| start.wrapping_add(i as u8))
}

// ---------------------------------------------------------------------------
// Layout fixtures: every field distinct, not necessarily a valid message
// ---------------------------------------------------------------------------
//
// Asymmetric on purpose: every field holds a different value, so a
// transposition cannot pass. Prices are negative, so a read at the wrong
// signedness cannot either. `encode_into` does not judge a message, so these
// need not be ones the push accepts; the valid fixtures further down are.

fn layout_order_new() -> OrderNew {
    OrderNew {
        instrument_id: 0x0102_0304,
        source_id: 0x0506,
        side: Side::ASK,
        order_type: OrderType::TRIGGER_LIMIT,
        tif: TimeInForce::IOC,
        event_flags: EventFlags::REDUCE_ONLY
            | EventFlags::TRIGGER_IS_SL
            | EventFlags::VAULT_PRESENT
            | EventFlags::CLIENT_ORDER_ID_PRESENT,
        batch_index: 0x0708,
        batch_count: 0x090A,
        grouping: Grouping::NA,
        action_tag: 0x1112_1314_1516_1718,
        nonce: 0x2122_2324_2526_2728,
        source_timestamp_ns: 0x3132_3334_3536_3738,
        price_raw: -0x4142_4344_4546_4748,
        trigger_price_raw: -0x5152_5354_5556_5758,
        qty_raw: 0x6162_6364_6566_6768,
        client_order_id: seq(0x71),
        signer: seq(0x81),
        vault: seq(0xA1),
    }
}

fn layout_order_cancel() -> OrderCancel {
    OrderCancel {
        instrument_id: 0x0102_0304,
        source_id: 0x0506,
        event_flags: EventFlags::VAULT_PRESENT | EventFlags::FALLBACK_ACTION_TAG,
        batch_index: 0x0708,
        batch_count: 0x090A,
        action_tag: 0x1112_1314_1516_1718,
        nonce: 0x2122_2324_2526_2728,
        source_timestamp_ns: 0x3132_3334_3536_3738,
        order_id: 0x4142_4344_4546_4748,
        signer: seq(0x51),
        vault: seq(0x71),
    }
}

fn layout_order_cancel_by_client_id() -> OrderCancelByClientId {
    OrderCancelByClientId {
        instrument_id: 0x0102_0304,
        source_id: 0x0506,
        event_flags: EventFlags::SIGNER_UNVERIFIED | EventFlags::FALLBACK_ACTION_TAG,
        batch_index: 0x0708,
        batch_count: 0x090A,
        action_tag: 0x1112_1314_1516_1718,
        nonce: 0x2122_2324_2526_2728,
        source_timestamp_ns: 0x3132_3334_3536_3738,
        client_order_id: seq(0x41),
        signer: seq(0x61),
        vault: seq(0x81),
    }
}

fn layout_order_modify() -> OrderModify {
    OrderModify {
        instrument_id: 0x0102_0304,
        source_id: 0x0506,
        side: Side::ASK,
        order_type: OrderType::TRIGGER_LIMIT,
        tif: TimeInForce::IOC,
        event_flags: EventFlags::REDUCE_ONLY
            | EventFlags::TRIGGER_IS_SL
            | EventFlags::VAULT_PRESENT
            | EventFlags::TARGET_BY_CLIENT_ID
            | EventFlags::CLIENT_ORDER_ID_PRESENT,
        batch_index: 0x0708,
        batch_count: 0x090A,
        grouping: Grouping::NA,
        action_tag: 0x1112_1314_1516_1718,
        nonce: 0x2122_2324_2526_2728,
        source_timestamp_ns: 0x3132_3334_3536_3738,
        target_order_id: 0x4142_4344_4546_4748,
        target_client_order_id: seq(0x51),
        price_raw: -0x6162_6364_6566_6768,
        trigger_price_raw: -0x7172_7374_7576_7778,
        qty_raw: 0x0811_1213_1415_1617,
        new_client_order_id: seq(0x91),
        signer: seq(0xA1),
        vault: seq(0xC1),
    }
}

fn layout_schedule_cancel() -> ScheduleCancel {
    ScheduleCancel {
        instrument_id: 0x0102_0304,
        source_id: 0x0506,
        event_flags: EventFlags::SIGNER_UNVERIFIED | EventFlags::VAULT_PRESENT,
        batch_index: 0x0708,
        batch_count: 0x090A,
        action_tag: 0x1112_1314_1516_1718,
        nonce: 0x2122_2324_2526_2728,
        source_timestamp_ns: 0x3132_3334_3536_3738,
        trigger_time_ms: 0x4142_4344_4546_4748,
        signer: seq(0x51),
        vault: seq(0x71),
    }
}

// ---------------------------------------------------------------------------
// Valid fixtures: messages the push accepts
// ---------------------------------------------------------------------------

/// A trigger-limit take-profit with every conditional field present.
fn order_new() -> OrderNew {
    OrderNew {
        instrument_id: 1,
        source_id: 2,
        side: Side::ASK,
        order_type: OrderType::TRIGGER_LIMIT,
        tif: TimeInForce::GTC,
        event_flags: EventFlags::REDUCE_ONLY
            | EventFlags::TRIGGER_IS_TP
            | EventFlags::VAULT_PRESENT
            | EventFlags::CLIENT_ORDER_ID_PRESENT,
        batch_index: 2,
        batch_count: 5,
        grouping: Grouping::NORMAL_TPSL,
        action_tag: 3,
        nonce: 4,
        source_timestamp_ns: 5,
        price_raw: -10_000_500,
        trigger_price_raw: 10_001_000,
        qty_raw: 7250,
        client_order_id: seq(0x61),
        signer: seq(0x21),
        vault: seq(0x41),
    }
}

fn order_cancel() -> OrderCancel {
    OrderCancel {
        instrument_id: 1,
        source_id: 2,
        event_flags: EventFlags::VAULT_PRESENT,
        batch_index: 1,
        batch_count: 3,
        action_tag: 3,
        nonce: 4,
        source_timestamp_ns: 5,
        order_id: 5_000_000_001,
        signer: seq(0x21),
        vault: seq(0x41),
    }
}

fn order_cancel_by_client_id() -> OrderCancelByClientId {
    OrderCancelByClientId {
        instrument_id: 1,
        source_id: 2,
        event_flags: EventFlags::VAULT_PRESENT,
        batch_index: 0,
        batch_count: 2,
        action_tag: 3,
        nonce: 4,
        source_timestamp_ns: 5,
        client_order_id: seq(0x61),
        signer: seq(0x21),
        vault: seq(0x41),
    }
}

/// A trigger-market stop-loss with every conditional field present,
/// targeting its order by client order ID.
fn order_modify() -> OrderModify {
    OrderModify {
        instrument_id: 1,
        source_id: 2,
        side: Side::BID,
        order_type: OrderType::TRIGGER_MARKET,
        tif: TimeInForce::IOC,
        event_flags: EventFlags::REDUCE_ONLY
            | EventFlags::TRIGGER_IS_SL
            | EventFlags::VAULT_PRESENT
            | EventFlags::TARGET_BY_CLIENT_ID
            | EventFlags::CLIENT_ORDER_ID_PRESENT,
        batch_index: 3,
        batch_count: 5,
        grouping: Grouping::POSITION_TPSL,
        action_tag: 3,
        nonce: 4,
        source_timestamp_ns: 5,
        target_order_id: 0,
        target_client_order_id: seq(0x61),
        price_raw: 0,
        trigger_price_raw: 9_990_000,
        qty_raw: 3000,
        new_client_order_id: seq(0x71),
        signer: seq(0x21),
        vault: seq(0x41),
    }
}

/// The switch set, with a signer and a vault.
fn schedule_cancel() -> ScheduleCancel {
    ScheduleCancel {
        instrument_id: NO_INSTRUMENT,
        source_id: 2,
        event_flags: EventFlags::VAULT_PRESENT,
        batch_index: 0,
        batch_count: 1,
        action_tag: 3,
        nonce: 4,
        source_timestamp_ns: 5,
        trigger_time_ms: 1_700_000_060_000,
        signer: seq(0x21),
        vault: seq(0x41),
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

fn builder() -> DatagramBuilder<OrderIntent> {
    DatagramBuilder::<OrderIntent>::new(
        ChannelSequence::new(0, ResetCount(1)),
        PortRole::Mktdata,
        1232,
    )
}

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

// ---------------------------------------------------------------------------
// Each message, offset by offset from the specification's table
// ---------------------------------------------------------------------------

#[test]
fn an_order_modify_puts_every_field_where_the_spec_says() {
    let buf = encoded(&layout_order_modify());
    assert_eq!(buf.len(), 148, "the specification's length");
    assert_eq!(buf[0], 0x33, "offset 0: Type");
    assert_eq!(buf[1], 148, "offset 1: Length");
    assert_eq!(u16_at(&buf, 2), 0, "offset 2: Flags, always 0 on this feed");
    assert_eq!(u32_at(&buf, 4), 0x0102_0304, "offset 4: Instrument ID");
    assert_eq!(u16_at(&buf, 8), 0x0506, "offset 8: Source ID");
    assert_eq!(buf[10], 1, "offset 10: Side, ask");
    assert_eq!(buf[11], 3, "offset 11: Order Type, trigger-limit");
    assert_eq!(buf[12], 2, "offset 12: TIF, IOC");
    assert_eq!(buf[13], 0b1101_0101, "offset 13: Event Flags");
    assert_eq!(u16_at(&buf, 14), 0x0708, "offset 14: Batch Index");
    assert_eq!(u16_at(&buf, 16), 0x090A, "offset 16: Batch Count");
    assert_eq!(buf[18], 0, "offset 18: Grouping, na");
    assert_eq!(buf[19], 0, "offset 19: Reserved");
    assert_eq!(
        u64_at(&buf, 20),
        0x1112_1314_1516_1718,
        "offset 20: Action Tag"
    );
    assert_eq!(u64_at(&buf, 28), 0x2122_2324_2526_2728, "offset 28: Nonce");
    assert_eq!(
        u64_at(&buf, 36),
        0x3132_3334_3536_3738,
        "offset 36: Source Timestamp"
    );
    assert_eq!(
        u64_at(&buf, 44),
        0x4142_4344_4546_4748,
        "offset 44: Target Order ID"
    );
    assert_eq!(
        buf[52..68],
        seq::<16>(0x51),
        "offset 52: Target Client Order ID"
    );
    assert_eq!(
        i64_at(&buf, 68),
        -0x6162_6364_6566_6768,
        "offset 68: Price, signed"
    );
    assert_eq!(
        i64_at(&buf, 76),
        -0x7172_7374_7576_7778,
        "offset 76: Trigger Price, signed"
    );
    assert_eq!(
        u64_at(&buf, 84),
        0x0811_1213_1415_1617,
        "offset 84: Quantity"
    );
    assert_eq!(
        buf[92..108],
        seq::<16>(0x91),
        "offset 92: New Client Order ID"
    );
    assert_eq!(buf[108..128], seq::<20>(0xA1), "offset 108: Signer");
    assert_eq!(buf[128..148], seq::<20>(0xC1), "offset 128: Vault");
}

#[test]
fn an_order_new_puts_every_field_where_the_spec_says() {
    let buf = encoded(&layout_order_new());
    assert_eq!(buf.len(), 124, "the specification's length");
    assert_eq!(buf[0], 0x30, "offset 0: Type");
    assert_eq!(buf[1], 124, "offset 1: Length");
    assert_eq!(u16_at(&buf, 2), 0, "offset 2: Flags, always 0 on this feed");
    assert_eq!(u32_at(&buf, 4), 0x0102_0304, "offset 4: Instrument ID");
    assert_eq!(u16_at(&buf, 8), 0x0506, "offset 8: Source ID");
    assert_eq!(buf[10], 1, "offset 10: Side, ask");
    assert_eq!(buf[11], 3, "offset 11: Order Type, trigger-limit");
    assert_eq!(buf[12], 2, "offset 12: TIF, IOC");
    assert_eq!(buf[13], 0b1001_0101, "offset 13: Event Flags");
    assert_eq!(u16_at(&buf, 14), 0x0708, "offset 14: Batch Index");
    assert_eq!(u16_at(&buf, 16), 0x090A, "offset 16: Batch Count");
    assert_eq!(buf[18], 0, "offset 18: Grouping, na");
    assert_eq!(buf[19], 0, "offset 19: Reserved");
    assert_eq!(
        u64_at(&buf, 20),
        0x1112_1314_1516_1718,
        "offset 20: Action Tag"
    );
    assert_eq!(u64_at(&buf, 28), 0x2122_2324_2526_2728, "offset 28: Nonce");
    assert_eq!(
        u64_at(&buf, 36),
        0x3132_3334_3536_3738,
        "offset 36: Source Timestamp"
    );
    assert_eq!(
        i64_at(&buf, 44),
        -0x4142_4344_4546_4748,
        "offset 44: Price, signed"
    );
    assert_eq!(
        i64_at(&buf, 52),
        -0x5152_5354_5556_5758,
        "offset 52: Trigger Price, signed"
    );
    assert_eq!(
        u64_at(&buf, 60),
        0x6162_6364_6566_6768,
        "offset 60: Quantity"
    );
    assert_eq!(buf[68..84], seq::<16>(0x71), "offset 68: Client Order ID");
    assert_eq!(buf[84..104], seq::<20>(0x81), "offset 84: Signer");
    assert_eq!(buf[104..124], seq::<20>(0xA1), "offset 104: Vault");
}

#[test]
fn an_order_cancel_puts_every_field_where_the_spec_says() {
    let buf = encoded(&layout_order_cancel());
    assert_eq!(buf.len(), 88, "the specification's length");
    assert_eq!(buf[0], 0x31, "offset 0: Type");
    assert_eq!(buf[1], 88, "offset 1: Length");
    assert_eq!(u16_at(&buf, 2), 0, "offset 2: Flags, always 0 on this feed");
    assert_eq!(u32_at(&buf, 4), 0x0102_0304, "offset 4: Instrument ID");
    assert_eq!(u16_at(&buf, 8), 0x0506, "offset 8: Source ID");
    assert_eq!(buf[10], 0b0011_0000, "offset 10: Event Flags");
    assert_eq!(buf[11], 0, "offset 11: Reserved");
    assert_eq!(u16_at(&buf, 12), 0x0708, "offset 12: Batch Index");
    assert_eq!(u16_at(&buf, 14), 0x090A, "offset 14: Batch Count");
    assert_eq!(
        u64_at(&buf, 16),
        0x1112_1314_1516_1718,
        "offset 16: Action Tag"
    );
    assert_eq!(u64_at(&buf, 24), 0x2122_2324_2526_2728, "offset 24: Nonce");
    assert_eq!(
        u64_at(&buf, 32),
        0x3132_3334_3536_3738,
        "offset 32: Source Timestamp"
    );
    assert_eq!(
        u64_at(&buf, 40),
        0x4142_4344_4546_4748,
        "offset 40: Order ID"
    );
    assert_eq!(buf[48..68], seq::<20>(0x51), "offset 48: Signer");
    assert_eq!(buf[68..88], seq::<20>(0x71), "offset 68: Vault");
}

#[test]
fn an_order_cancel_by_client_id_puts_every_field_where_the_spec_says() {
    let buf = encoded(&layout_order_cancel_by_client_id());
    assert_eq!(buf.len(), 96, "the specification's length");
    assert_eq!(buf[0], 0x32, "offset 0: Type");
    assert_eq!(buf[1], 96, "offset 1: Length");
    assert_eq!(u16_at(&buf, 2), 0, "offset 2: Flags, always 0 on this feed");
    assert_eq!(u32_at(&buf, 4), 0x0102_0304, "offset 4: Instrument ID");
    assert_eq!(u16_at(&buf, 8), 0x0506, "offset 8: Source ID");
    assert_eq!(buf[10], 0b0010_1000, "offset 10: Event Flags");
    assert_eq!(buf[11], 0, "offset 11: Reserved");
    assert_eq!(u16_at(&buf, 12), 0x0708, "offset 12: Batch Index");
    assert_eq!(u16_at(&buf, 14), 0x090A, "offset 14: Batch Count");
    assert_eq!(
        u64_at(&buf, 16),
        0x1112_1314_1516_1718,
        "offset 16: Action Tag"
    );
    assert_eq!(u64_at(&buf, 24), 0x2122_2324_2526_2728, "offset 24: Nonce");
    assert_eq!(
        u64_at(&buf, 32),
        0x3132_3334_3536_3738,
        "offset 32: Source Timestamp"
    );
    assert_eq!(buf[40..56], seq::<16>(0x41), "offset 40: Client Order ID");
    assert_eq!(buf[56..76], seq::<20>(0x61), "offset 56: Signer");
    assert_eq!(buf[76..96], seq::<20>(0x81), "offset 76: Vault");
}

#[test]
fn a_schedule_cancel_puts_every_field_where_the_spec_says() {
    let buf = encoded(&layout_schedule_cancel());
    assert_eq!(buf.len(), 88, "the specification's length");
    assert_eq!(buf[0], 0x34, "offset 0: Type");
    assert_eq!(buf[1], 88, "offset 1: Length");
    assert_eq!(u16_at(&buf, 2), 0, "offset 2: Flags, always 0 on this feed");
    assert_eq!(u32_at(&buf, 4), 0x0102_0304, "offset 4: Instrument ID");
    assert_eq!(u16_at(&buf, 8), 0x0506, "offset 8: Source ID");
    assert_eq!(buf[10], 0b0001_1000, "offset 10: Event Flags");
    assert_eq!(buf[11], 0, "offset 11: Reserved");
    assert_eq!(u16_at(&buf, 12), 0x0708, "offset 12: Batch Index");
    assert_eq!(u16_at(&buf, 14), 0x090A, "offset 14: Batch Count");
    assert_eq!(
        u64_at(&buf, 16),
        0x1112_1314_1516_1718,
        "offset 16: Action Tag"
    );
    assert_eq!(u64_at(&buf, 24), 0x2122_2324_2526_2728, "offset 24: Nonce");
    assert_eq!(
        u64_at(&buf, 32),
        0x3132_3334_3536_3738,
        "offset 32: Source Timestamp"
    );
    assert_eq!(
        u64_at(&buf, 40),
        0x4142_4344_4546_4748,
        "offset 40: Trigger Time, milliseconds"
    );
    assert_eq!(buf[48..68], seq::<20>(0x51), "offset 48: Signer");
    assert_eq!(buf[68..88], seq::<20>(0x71), "offset 68: Vault");
}

#[test]
fn the_reserved_byte_is_written_as_zero_over_a_dirty_buffer() {
    // A caller may reuse a scratch buffer, so the encoder writes zero over
    // whatever was there rather than leaving it. `encoded` starts from 0xFF.
    assert_eq!(encoded(&order_new())[19], 0, "OrderNew 19");
    assert_eq!(encoded(&order_modify())[19], 0, "OrderModify 19");
    assert_eq!(encoded(&order_cancel())[11], 0, "OrderCancel 11");
    assert_eq!(
        encoded(&order_cancel_by_client_id())[11],
        0,
        "OrderCancelByClientId 11"
    );
    assert_eq!(encoded(&schedule_cancel())[11], 0, "ScheduleCancel 11");
}

#[test]
fn a_non_zero_reserved_byte_decodes_to_the_same_message() {
    // Receivers must ignore reserved bytes. A decoder that refused one would
    // hide a message from the recorder over a byte that carries nothing.
    let mut bytes = encoded(&order_new());
    bytes[19] = 0xA5;
    assert_eq!(OrderNew::decode(&bytes).expect("decodes"), order_new());

    let mut bytes = encoded(&order_modify());
    bytes[19] = 0xA5;
    assert_eq!(
        OrderModify::decode(&bytes).expect("decodes"),
        order_modify()
    );

    let mut bytes = encoded(&order_cancel());
    bytes[11] = 0xA5;
    assert_eq!(
        OrderCancel::decode(&bytes).expect("decodes"),
        order_cancel()
    );

    let mut bytes = encoded(&order_cancel_by_client_id());
    bytes[11] = 0xA5;
    assert_eq!(
        OrderCancelByClientId::decode(&bytes).expect("decodes"),
        order_cancel_by_client_id()
    );

    let mut bytes = encoded(&schedule_cancel());
    bytes[11] = 0xA5;
    assert_eq!(
        ScheduleCancel::decode(&bytes).expect("decodes"),
        schedule_cancel()
    );
}

// ---------------------------------------------------------------------------
// Round trips and framing
// ---------------------------------------------------------------------------

/// A short buffer at every length below the size, `another` Type ID, and a
/// declared length that is not the size: the three refusals a decode makes.
fn refuses_framing<M: AppMessage + core::fmt::Debug>(
    message: &M,
    decode: fn(&[u8]) -> Result<M, DecodeError>,
    another: u8,
) {
    let buf = encoded(message);
    let name = core::any::type_name::<M>();
    for len in 0..M::SIZE {
        assert_eq!(
            decode(&buf[..len]).unwrap_err(),
            DecodeError::ShortBuffer {
                need: M::SIZE,
                got: len
            },
            "{name}: a {len}-byte buffer"
        );
    }
    let mut other = buf.clone();
    other[0] = another;
    assert_eq!(
        decode(&other).unwrap_err(),
        DecodeError::BadTypeId(another),
        "{name}: another Type ID"
    );
    let mut declared = buf.clone();
    declared[1] = M::SIZE as u8 - 4;
    assert_eq!(
        decode(&declared).unwrap_err(),
        DecodeError::LengthMismatch {
            type_id: M::TYPE_ID,
            declared: M::SIZE as u8 - 4,
            expected: M::SIZE as u8,
        },
        "{name}: a declared length that is not its size"
    );
}

#[test]
fn each_message_round_trips_through_its_own_bytes() {
    // Every layout fixture carries a negative price where it has one.
    assert_eq!(
        OrderNew::decode(&encoded(&layout_order_new())).expect("decodes"),
        layout_order_new()
    );
    assert_eq!(
        OrderCancel::decode(&encoded(&layout_order_cancel())).expect("decodes"),
        layout_order_cancel()
    );
    assert_eq!(
        OrderCancelByClientId::decode(&encoded(&layout_order_cancel_by_client_id()))
            .expect("decodes"),
        layout_order_cancel_by_client_id()
    );
    assert_eq!(
        OrderModify::decode(&encoded(&layout_order_modify())).expect("decodes"),
        layout_order_modify()
    );
    assert_eq!(
        ScheduleCancel::decode(&encoded(&layout_schedule_cancel())).expect("decodes"),
        layout_schedule_cancel()
    );

    // The widest values, so a narrowing read cannot pass, and the most
    // negative prices, so a read at the wrong signedness cannot either.
    let wide = OrderModify {
        instrument_id: u32::MAX,
        source_id: u16::MAX,
        batch_index: u16::MAX,
        batch_count: u16::MAX,
        action_tag: u64::MAX,
        nonce: u64::MAX,
        source_timestamp_ns: u64::MAX,
        target_order_id: u64::MAX,
        price_raw: i64::MIN,
        trigger_price_raw: i64::MIN,
        qty_raw: u64::MAX,
        ..layout_order_modify()
    };
    assert_eq!(OrderModify::decode(&encoded(&wide)).expect("decodes"), wide);

    // Each refuses the framing it does not own. OrderCancel and
    // ScheduleCancel are both 88 bytes, so only the Type ID separates them.
    refuses_framing(&layout_order_new(), OrderNew::decode, 0x33);
    refuses_framing(&layout_order_cancel(), OrderCancel::decode, 0x34);
    refuses_framing(
        &layout_order_cancel_by_client_id(),
        OrderCancelByClientId::decode,
        0x31,
    );
    refuses_framing(&layout_order_modify(), OrderModify::decode, 0x30);
    refuses_framing(&layout_schedule_cancel(), ScheduleCancel::decode, 0x31);
}

// ---------------------------------------------------------------------------
// What decode keeps and the push refuses
// ---------------------------------------------------------------------------

/// `bytes` decode, `defect` names `needle`, and the builder refuses the
/// message with `MalformedMessage` and writes nothing.
fn a_defect_the_push_refuses<M: AppMessage + core::fmt::Debug>(
    bytes: &[u8],
    decode: fn(&[u8]) -> Result<M, DecodeError>,
    defect: fn(&M) -> Option<&'static str>,
    needle: &str,
) {
    let name = core::any::type_name::<M>();
    let message = decode(bytes).expect("framing is all decode refuses");
    let named = defect(&message);
    assert!(
        named.is_some_and(|what| what.contains(needle)),
        "{name}: defect is {named:?}, not one naming {needle:?}"
    );
    let mut b = builder();
    match b.push(&message) {
        Err(EncodeError::MalformedMessage { what, .. }) => {
            assert!(what.contains(needle), "{name}: refused for {what:?}");
        }
        other => panic!("{name}: the push returned {other:?}, not MalformedMessage"),
    }
    assert!(b.is_empty(), "{name}: the refused message wrote nothing");
}

#[test]
fn every_unused_field_rule_is_a_defect_the_push_refuses() {
    // The valid fixtures push, so each case below is refused for the one
    // field it changes.
    let mut b = builder();
    b.push(&order_new()).expect("a valid OrderNew");
    b.push(&order_cancel()).expect("a valid OrderCancel");
    b.push(&order_cancel_by_client_id())
        .expect("a valid OrderCancelByClientId");
    b.push(&order_modify()).expect("a valid OrderModify");
    b.push(&schedule_cancel()).expect("a valid ScheduleCancel");

    let new = || encoded(&order_new());
    let cancel = || encoded(&order_cancel());
    let by_client_id = || encoded(&order_cancel_by_client_id());
    let modify = || encoded(&order_modify());
    let schedule = || encoded(&schedule_cancel());
    let unused_bit = "bit this message type does not use";

    // All five: a flag bit that does not apply to the type. OrderNew uses
    // every bit but 6; the cancel types only 3, 4 and 5.
    let mut bytes = new();
    bytes[13] |= 1 << 6;
    a_defect_the_push_refuses(&bytes, OrderNew::decode, OrderNew::defect, unused_bit);
    for bit in [0, 1, 2, 6, 7] {
        let mut bytes = cancel();
        bytes[10] |= 1 << bit;
        a_defect_the_push_refuses(&bytes, OrderCancel::decode, OrderCancel::defect, unused_bit);
        let mut bytes = by_client_id();
        bytes[10] |= 1 << bit;
        a_defect_the_push_refuses(
            &bytes,
            OrderCancelByClientId::decode,
            OrderCancelByClientId::defect,
            unused_bit,
        );
        let mut bytes = schedule();
        bytes[10] |= 1 << bit;
        a_defect_the_push_refuses(
            &bytes,
            ScheduleCancel::decode,
            ScheduleCancel::defect,
            unused_bit,
        );
    }

    // All five: bit 3 set with a signer, and bit 3 clear with none.
    let mut bytes = new();
    bytes[13] |= 1 << 3;
    a_defect_the_push_refuses(
        &bytes,
        OrderNew::decode,
        OrderNew::defect,
        "Signer is not zero",
    );
    let mut bytes = cancel();
    bytes[48..68].fill(0);
    a_defect_the_push_refuses(
        &bytes,
        OrderCancel::decode,
        OrderCancel::defect,
        "Signer is all zero",
    );
    let mut bytes = modify();
    bytes[108..128].fill(0);
    a_defect_the_push_refuses(
        &bytes,
        OrderModify::decode,
        OrderModify::defect,
        "Signer is all zero",
    );

    // All five: a vault with bit 4 clear.
    let mut bytes = by_client_id();
    bytes[10] &= !(1 << 4);
    a_defect_the_push_refuses(
        &bytes,
        OrderCancelByClientId::decode,
        OrderCancelByClientId::defect,
        "Vault is not zero",
    );
    let mut bytes = schedule();
    bytes[10] &= !(1 << 4);
    a_defect_the_push_refuses(
        &bytes,
        ScheduleCancel::decode,
        ScheduleCancel::defect,
        "Vault is not zero",
    );

    // The four per-instrument messages: the reserved instrument. Each calls
    // the shared check on its own, so each is pushed with it.
    let reserved = "reserved for an account-wide message";
    let no_instrument = NO_INSTRUMENT.to_le_bytes();
    let mut bytes = new();
    bytes[4..8].copy_from_slice(&no_instrument);
    a_defect_the_push_refuses(&bytes, OrderNew::decode, OrderNew::defect, reserved);
    let mut bytes = cancel();
    bytes[4..8].copy_from_slice(&no_instrument);
    a_defect_the_push_refuses(&bytes, OrderCancel::decode, OrderCancel::defect, reserved);
    let mut bytes = by_client_id();
    bytes[4..8].copy_from_slice(&no_instrument);
    a_defect_the_push_refuses(
        &bytes,
        OrderCancelByClientId::decode,
        OrderCancelByClientId::defect,
        reserved,
    );
    let mut bytes = modify();
    bytes[4..8].copy_from_slice(&no_instrument);
    a_defect_the_push_refuses(&bytes, OrderModify::decode, OrderModify::defect, reserved);

    // The four per-instrument messages: a batch position no action has. Each
    // gets one, and the two defects are each pushed twice.
    let mut bytes = new();
    bytes[16..18].copy_from_slice(&0u16.to_le_bytes());
    bytes[14..16].copy_from_slice(&0u16.to_le_bytes());
    a_defect_the_push_refuses(
        &bytes,
        OrderNew::decode,
        OrderNew::defect,
        "Batch Count is 0",
    );
    let mut bytes = cancel();
    bytes[12..14].copy_from_slice(&3u16.to_le_bytes());
    a_defect_the_push_refuses(
        &bytes,
        OrderCancel::decode,
        OrderCancel::defect,
        "Batch Index is not below Batch Count",
    );
    let mut bytes = by_client_id();
    bytes[14..16].copy_from_slice(&0u16.to_le_bytes());
    a_defect_the_push_refuses(
        &bytes,
        OrderCancelByClientId::decode,
        OrderCancelByClientId::defect,
        "Batch Count is 0",
    );
    let mut bytes = modify();
    bytes[14..16].copy_from_slice(&5u16.to_le_bytes());
    a_defect_the_push_refuses(
        &bytes,
        OrderModify::decode,
        OrderModify::defect,
        "Batch Index is not below Batch Count",
    );

    // OrderNew and OrderModify: a value outside its table.
    for (at, value, field) in [
        (10, 3, "Side"),
        (11, 4, "Order Type"),
        (12, 4, "TIF"),
        (18, 3, "Grouping"),
    ] {
        let mut bytes = new();
        bytes[at] = value;
        a_defect_the_push_refuses(&bytes, OrderNew::decode, OrderNew::defect, field);
        let mut bytes = modify();
        bytes[at] = value;
        a_defect_the_push_refuses(&bytes, OrderModify::decode, OrderModify::defect, field);
    }

    // OrderNew and OrderModify: both trigger roles, and a role on an order
    // that is not a trigger order.
    let mut bytes = new();
    bytes[13] |= 1 << 2;
    a_defect_the_push_refuses(&bytes, OrderNew::decode, OrderNew::defect, "both set");
    let mut bytes = modify();
    bytes[11] = OrderType::LIMIT.get();
    bytes[76..84].fill(0);
    a_defect_the_push_refuses(
        &bytes,
        OrderModify::decode,
        OrderModify::defect,
        "bit 1 or 2 is set on an order that is not a trigger order",
    );

    // OrderNew and OrderModify: a trigger price on an order that is not a
    // trigger order.
    let mut bytes = new();
    bytes[11] = OrderType::LIMIT.get();
    bytes[13] &= !(1 << 1);
    a_defect_the_push_refuses(
        &bytes,
        OrderNew::decode,
        OrderNew::defect,
        "Trigger Price is not zero",
    );

    // OrderNew: a client order ID with bit 7 clear.
    let mut bytes = new();
    bytes[13] &= !(1 << 7);
    a_defect_the_push_refuses(
        &bytes,
        OrderNew::decode,
        OrderNew::defect,
        "Client Order ID is not zero",
    );

    // OrderModify: a new client order ID with bit 7 clear.
    let mut bytes = modify();
    bytes[13] &= !(1 << 7);
    a_defect_the_push_refuses(
        &bytes,
        OrderModify::decode,
        OrderModify::defect,
        "New Client Order ID is not zero",
    );

    // OrderModify: the target bit 6 does not select, not zeroed.
    let mut bytes = modify();
    bytes[44..52].copy_from_slice(&5_000_000_001u64.to_le_bytes());
    a_defect_the_push_refuses(
        &bytes,
        OrderModify::decode,
        OrderModify::defect,
        "Target Order ID is not zero",
    );
    let mut bytes = modify();
    bytes[13] &= !(1 << 6);
    a_defect_the_push_refuses(
        &bytes,
        OrderModify::decode,
        OrderModify::defect,
        "Target Client Order ID is not zero",
    );
}

#[test]
fn an_account_wide_message_states_no_instrument_and_one_entry() {
    let mut b = builder();
    for (defective, needle) in [
        (
            ScheduleCancel {
                instrument_id: 1,
                ..schedule_cancel()
            },
            "Instrument ID is not 0xFFFFFFFF",
        ),
        (
            ScheduleCancel {
                batch_count: 2,
                ..schedule_cancel()
            },
            "Batch Count is not 1",
        ),
        (
            ScheduleCancel {
                batch_index: 1,
                ..schedule_cancel()
            },
            "Batch Index is not 0",
        ),
    ] {
        assert!(
            defective.defect().is_some_and(|what| what.contains(needle)),
            "{defective:?}"
        );
        assert!(matches!(
            b.push(&defective),
            Err(EncodeError::MalformedMessage { .. })
        ));
    }
    // And a per-instrument message may not state no instrument.
    let cancel = OrderCancel {
        instrument_id: NO_INSTRUMENT,
        ..order_cancel()
    };
    assert!(cancel
        .defect()
        .is_some_and(|what| what.contains("0xFFFFFFFF")));
    assert!(matches!(
        b.push(&cancel),
        Err(EncodeError::MalformedMessage { .. })
    ));
    assert!(b.is_empty());

    b.push(&schedule_cancel())
        .expect("no instrument, entry 0 of 1");
}

#[test]
fn the_accessors_read_as_a_receiver_must() {
    // Each built from bytes a publisher might send, defects included, since a
    // subscriber reads whatever arrives.

    // signer() follows bit 3, whatever the bytes say.
    let mut bytes = encoded(&order_new());
    assert_eq!(OrderNew::decode(&bytes).unwrap().signer(), Some(seq(0x21)));
    bytes[13] |= 1 << 3;
    assert_eq!(OrderNew::decode(&bytes).unwrap().signer(), None);
    let mut bytes = encoded(&order_cancel());
    bytes[10] |= 1 << 3;
    assert_eq!(OrderCancel::decode(&bytes).unwrap().signer(), None);

    // An all-zero Signer with bit 3 clear is a defect, and still no account.
    let mut bytes = encoded(&order_new());
    bytes[84..104].fill(0);
    let new = OrderNew::decode(&bytes).unwrap();
    assert!(new.defect().is_some());
    assert_eq!((new.signer, new.signer()), ([0; 20], None));
    let mut bytes = encoded(&order_modify());
    assert!(OrderModify::decode(&bytes).unwrap().signer().is_some());
    bytes[108..128].fill(0);
    assert_eq!(OrderModify::decode(&bytes).unwrap().signer(), None);
    // The three cancel types each have their own signer() too.
    let mut bytes = encoded(&order_cancel());
    assert!(OrderCancel::decode(&bytes).unwrap().signer().is_some());
    bytes[48..68].fill(0);
    assert_eq!(OrderCancel::decode(&bytes).unwrap().signer(), None);
    let mut bytes = encoded(&order_cancel_by_client_id());
    assert!(OrderCancelByClientId::decode(&bytes)
        .unwrap()
        .signer()
        .is_some());
    bytes[56..76].fill(0);
    assert_eq!(
        OrderCancelByClientId::decode(&bytes).unwrap().signer(),
        None
    );
    let mut bytes = encoded(&schedule_cancel());
    assert!(ScheduleCancel::decode(&bytes).unwrap().signer().is_some());
    bytes[48..68].fill(0);
    assert_eq!(ScheduleCancel::decode(&bytes).unwrap().signer(), None);

    // vault() follows bit 4.
    assert_eq!(schedule_cancel().vault(), Some(seq(0x41)));
    // With bit 4 set, an all-zero Vault is present, not absent: bit 4 is
    // what tells the two apart.
    let mut bytes = encoded(&order_new());
    bytes[104..124].fill(0);
    assert_eq!(OrderNew::decode(&bytes).unwrap().vault(), Some([0; 20]));
    let mut bytes = encoded(&schedule_cancel());
    bytes[10] &= !(1 << 4);
    assert_eq!(ScheduleCancel::decode(&bytes).unwrap().vault(), None);
    let mut bytes = encoded(&order_cancel_by_client_id());
    bytes[10] &= !(1 << 4);
    assert_eq!(OrderCancelByClientId::decode(&bytes).unwrap().vault(), None);

    // client_order_id() and new_client_order_id() follow bit 7.
    assert_eq!(order_new().client_order_id(), Some(seq(0x61)));
    let mut bytes = encoded(&order_new());
    bytes[13] &= !(1 << 7);
    assert_eq!(OrderNew::decode(&bytes).unwrap().client_order_id(), None);
    assert_eq!(order_modify().new_client_order_id(), Some(seq(0x71)));
    let mut bytes = encoded(&order_modify());
    bytes[13] &= !(1 << 7);
    assert_eq!(
        OrderModify::decode(&bytes).unwrap().new_client_order_id(),
        None
    );

    // target() follows bit 6, and ignores the other field.
    let mut bytes = encoded(&order_modify());
    bytes[44..52].copy_from_slice(&77u64.to_le_bytes());
    assert_eq!(
        OrderModify::decode(&bytes).unwrap().target(),
        ModifyTarget::ClientOrderId(seq(0x61))
    );
    bytes[13] &= !(1 << 6);
    assert_eq!(
        OrderModify::decode(&bytes).unwrap().target(),
        ModifyTarget::OrderId(77)
    );

    // trigger_price_raw() is None for an order that is not a trigger order,
    // whatever the bytes say.
    assert_eq!(order_new().trigger_price_raw(), Some(10_001_000));
    assert_eq!(order_modify().trigger_price_raw(), Some(9_990_000));
    let mut bytes = encoded(&order_new());
    bytes[11] = OrderType::LIMIT.get();
    assert_eq!(OrderNew::decode(&bytes).unwrap().trigger_price_raw(), None);
    bytes[11] = OrderType::UNKNOWN.get();
    assert_eq!(OrderNew::decode(&bytes).unwrap().trigger_price_raw(), None);
    let mut bytes = encoded(&order_modify());
    bytes[11] = OrderType::LIMIT.get();
    assert_eq!(
        OrderModify::decode(&bytes).unwrap().trigger_price_raw(),
        None
    );

    // trigger_role(): bit 1 alone, bit 2 alone, both set reads as neither,
    // and neither bit means anything on an order that is not a trigger order.
    assert_eq!(order_new().trigger_role(), TriggerRole::TakeProfit);
    assert_eq!(order_modify().trigger_role(), TriggerRole::StopLoss);
    let mut bytes = encoded(&order_new());
    bytes[13] |= 1 << 2;
    assert_eq!(
        OrderNew::decode(&bytes).unwrap().trigger_role(),
        TriggerRole::Unspecified
    );
    let mut bytes = encoded(&order_modify());
    bytes[13] |= 1 << 1;
    assert_eq!(
        OrderModify::decode(&bytes).unwrap().trigger_role(),
        TriggerRole::Unspecified
    );
    let mut bytes = encoded(&order_new());
    bytes[11] = OrderType::LIMIT.get();
    assert_eq!(
        OrderNew::decode(&bytes).unwrap().trigger_role(),
        TriggerRole::Unspecified
    );
    let mut bytes = encoded(&order_new());
    bytes[13] &= !(1 << 1);
    assert_eq!(
        OrderNew::decode(&bytes).unwrap().trigger_role(),
        TriggerRole::Unspecified
    );

    // fires_at_ms() is None at 0, the clear.
    assert_eq!(
        schedule_cancel()
            .fires_at_ms()
            .map(core::num::NonZeroU64::get),
        Some(1_700_000_060_000)
    );
    let clear = ScheduleCancel {
        trigger_time_ms: ScheduleCancel::CLEAR,
        ..schedule_cancel()
    };
    assert_eq!(clear.fires_at_ms(), None);
    assert_eq!(ScheduleCancel::CLEAR, 0);
}

#[test]
fn the_messages_carry_the_port_roles_the_spec_gives_them() {
    // The builder refuses a message on a role it does not list, so this is
    // what keeps an intent off refdata. The feed has no snapshot port.
    assert_eq!(OrderNew::PORT_ROLES, &[PortRole::Mktdata]);
    assert_eq!(OrderCancel::PORT_ROLES, &[PortRole::Mktdata]);
    assert_eq!(OrderCancelByClientId::PORT_ROLES, &[PortRole::Mktdata]);
    assert_eq!(OrderModify::PORT_ROLES, &[PortRole::Mktdata]);
    assert_eq!(ScheduleCancel::PORT_ROLES, &[PortRole::Mktdata]);
}

#[test]
fn no_message_stamps_a_channel_id_over_its_own_body() {
    // None of them carries one, so the stamp must be a no-op rather than a
    // write at a plausible-looking offset.
    fn unchanged<M: AppMessage>(message: &M) {
        let mut buf = encoded(message);
        let before = buf.clone();
        M::stamp_channel_id(&mut buf, 0xAB);
        assert_eq!(buf, before, "{}", core::any::type_name::<M>());
    }
    unchanged(&layout_order_new());
    unchanged(&layout_order_cancel());
    unchanged(&layout_order_cancel_by_client_id());
    unchanged(&layout_order_modify());
    unchanged(&layout_schedule_cancel());
}

#[test]
fn every_message_names_this_feed() {
    // `0x30` is perp-stats' too; the others are this feed's alone, and say so.
    assert_eq!(OrderNew::FEED_MAGIC, Some(MAGIC_ORDER_INTENT));
    assert_eq!(OrderCancel::FEED_MAGIC, Some(MAGIC_ORDER_INTENT));
    assert_eq!(OrderCancelByClientId::FEED_MAGIC, Some(MAGIC_ORDER_INTENT));
    assert_eq!(OrderModify::FEED_MAGIC, Some(MAGIC_ORDER_INTENT));
    assert_eq!(ScheduleCancel::FEED_MAGIC, Some(MAGIC_ORDER_INTENT));
    assert_eq!(MAGIC_ORDER_INTENT, 0x494F);
}
