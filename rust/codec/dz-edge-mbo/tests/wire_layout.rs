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
use dz_edge_mbo::{
    Aggressor, CancelReason, ExecFlags, MarketByOrder, OrderAdd, OrderCancel, OrderExecute,
    OrderFlags, OrderReduce, ReduceFlags, Side, SnapshotBegin, SnapshotOrder, MAGIC_MBO,
};

/// Asymmetric on purpose: every field holds a different value, so a
/// transposition cannot pass. Prices are negative where a field is signed, so
/// a read at the wrong signedness cannot either.
fn order_add() -> OrderAdd {
    OrderAdd {
        instrument_id: 0x0102_0304,
        source_id: 0x0506,
        side: Side::ASK,
        order_flags: OrderFlags::POST_ONLY | OrderFlags::STOP,
        per_instrument_seq: 0x0708_090A,
        order_id: 0x1112_1314_1516_1718,
        enter_timestamp_ns: 0x2122_2324_2526_2728,
        price_raw: -0x3132_3334_3536_3738,
        qty_raw: 0x4142_4344_4546_4748,
    }
}

fn order_cancel() -> OrderCancel {
    OrderCancel {
        instrument_id: 0x0102_0304,
        source_id: 0x0506,
        reason: CancelReason::SELF_TRADE,
        per_instrument_seq: 0x0708_090A,
        order_id: 0x1112_1314_1516_1718,
        timestamp_ns: 0x2122_2324_2526_2728,
    }
}

fn order_execute() -> OrderExecute {
    OrderExecute {
        instrument_id: 0x0102_0304,
        source_id: 0x0506,
        aggressor: Aggressor::SELL,
        exec_flags: ExecFlags::FULL_FILL | ExecFlags::SELF_MATCH,
        per_instrument_seq: 0x0708_090A,
        order_id: 0x1112_1314_1516_1718,
        trade_id: 0x2122_2324_2526_2728,
        timestamp_ns: 0x3132_3334_3536_3738,
        exec_price_raw: -0x4142_4344_4546_4748,
        exec_qty_raw: 0x5152_5354_5556_5758,
    }
}

fn order_reduce() -> OrderReduce {
    OrderReduce {
        instrument_id: 0x0102_0304,
        source_id: 0x0506,
        reduce_flags: ReduceFlags::POSITION_LOST,
        per_instrument_seq: 0x0708_090A,
        order_id: 0x1112_1314_1516_1718,
        timestamp_ns: 0x2122_2324_2526_2728,
        new_qty_raw: 0x3132_3334_3536_3738,
    }
}

fn snapshot_begin() -> SnapshotBegin {
    SnapshotBegin {
        instrument_id: 0x0102_0304,
        anchor_seq: 0x1112_1314_1516_1718,
        total_orders: 0x2122_2324,
        snapshot_id: 0x3132_3334,
        last_instrument_seq: 0x4142_4344,
        timestamp_ns: 0x5152_5354_5556_5758,
    }
}

fn snapshot_order() -> SnapshotOrder {
    SnapshotOrder {
        snapshot_id: 0x0102_0304,
        order_id: 0x1112_1314_1516_1718,
        side: Side::BID,
        order_flags: OrderFlags::HIDDEN | OrderFlags::TWAP_CHILD,
        enter_timestamp_ns: 0x2122_2324_2526_2728,
        price_raw: -0x3132_3334_3536_3738,
        qty_raw: 0x4142_4344_4546_4748,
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

fn builder(role: PortRole) -> DatagramBuilder<MarketByOrder> {
    DatagramBuilder::<MarketByOrder>::new(ChannelSequence::new(7, ResetCount(0)), role, 1232)
}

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
        (0x15, 40),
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

// ---------------------------------------------------------------------------
// Each message, offset by offset from the specification's table
// ---------------------------------------------------------------------------

#[test]
fn an_order_execute_puts_every_field_where_the_spec_says() {
    let buf = encoded(&order_execute());
    assert_eq!(buf.len(), 56, "the specification's length");
    assert_eq!(buf[0], 0x12, "offset 0: Type");
    assert_eq!(buf[1], 56, "offset 1: Length");
    assert_eq!(
        u16_at(&buf, 2),
        0,
        "offset 2: Flags, cleared by the encoder"
    );
    assert_eq!(u32_at(&buf, 4), 0x0102_0304, "offset 4: Instrument ID");
    assert_eq!(u16_at(&buf, 8), 0x0506, "offset 8: Source ID");
    assert_eq!(buf[10], 2, "offset 10: Aggressor Side, sell");
    assert_eq!(
        buf[11], 3,
        "offset 11: Exec Flags, full-fill and self-match"
    );
    assert_eq!(
        u32_at(&buf, 12),
        0x0708_090A,
        "offset 12: Per-Instrument Seq"
    );
    assert_eq!(
        u64_at(&buf, 16),
        0x1112_1314_1516_1718,
        "offset 16: Order ID"
    );
    assert_eq!(
        u64_at(&buf, 24),
        0x2122_2324_2526_2728,
        "offset 24: Trade ID"
    );
    assert_eq!(
        u64_at(&buf, 32),
        0x3132_3334_3536_3738,
        "offset 32: Timestamp"
    );
    assert_eq!(
        i64_at(&buf, 40),
        -0x4142_4344_4546_4748,
        "offset 40: Exec Price, signed"
    );
    assert_eq!(
        u64_at(&buf, 48),
        0x5152_5354_5556_5758,
        "offset 48: Exec Quantity"
    );
}

#[test]
fn an_order_reduce_puts_every_field_where_the_spec_says() {
    let buf = encoded(&order_reduce());
    assert_eq!(buf.len(), 40, "the specification's length");
    assert_eq!(buf[0], 0x15, "offset 0: Type");
    assert_eq!(buf[1], 40, "offset 1: Length");
    assert_eq!(
        u16_at(&buf, 2),
        0,
        "offset 2: Flags, cleared by the encoder"
    );
    assert_eq!(u32_at(&buf, 4), 0x0102_0304, "offset 4: Instrument ID");
    assert_eq!(u16_at(&buf, 8), 0x0506, "offset 8: Source ID");
    assert_eq!(buf[10], 1, "offset 10: Reduce Flags, position-lost");
    assert_eq!(buf[11], 0, "offset 11: Reserved");
    assert_eq!(
        u32_at(&buf, 12),
        0x0708_090A,
        "offset 12: Per-Instrument Seq"
    );
    assert_eq!(
        u64_at(&buf, 16),
        0x1112_1314_1516_1718,
        "offset 16: Order ID"
    );
    assert_eq!(
        u64_at(&buf, 24),
        0x2122_2324_2526_2728,
        "offset 24: Timestamp"
    );
    assert_eq!(
        u64_at(&buf, 32),
        0x3132_3334_3536_3738,
        "offset 32: New Quantity"
    );

    // The flag clear is a claim too: the order kept its place in the queue.
    let kept = encoded(&OrderReduce {
        reduce_flags: ReduceFlags::NONE,
        ..order_reduce()
    });
    assert_eq!(kept[10], 0, "offset 10: Reduce Flags, position kept");
}

#[test]
fn an_order_add_puts_every_field_where_the_spec_says() {
    let buf = encoded(&order_add());
    assert_eq!(buf.len(), 52, "the specification's length");
    assert_eq!(buf[0], 0x10, "offset 0: Type");
    assert_eq!(buf[1], 52, "offset 1: Length");
    assert_eq!(
        u16_at(&buf, 2),
        0,
        "offset 2: Flags, cleared by the encoder"
    );
    assert_eq!(u32_at(&buf, 4), 0x0102_0304, "offset 4: Instrument ID");
    assert_eq!(u16_at(&buf, 8), 0x0506, "offset 8: Source ID");
    assert_eq!(buf[10], 1, "offset 10: Side, ask");
    assert_eq!(
        buf[11], 0b1001,
        "offset 11: Order Flags, post-only and stop"
    );
    assert_eq!(
        u32_at(&buf, 12),
        0x0708_090A,
        "offset 12: Per-Instrument Seq"
    );
    assert_eq!(
        u64_at(&buf, 16),
        0x1112_1314_1516_1718,
        "offset 16: Order ID"
    );
    assert_eq!(
        u64_at(&buf, 24),
        0x2122_2324_2526_2728,
        "offset 24: Enter Timestamp"
    );
    assert_eq!(
        i64_at(&buf, 32),
        -0x3132_3334_3536_3738,
        "offset 32: Price, signed"
    );
    assert_eq!(
        u64_at(&buf, 40),
        0x4142_4344_4546_4748,
        "offset 40: Quantity"
    );
    assert_eq!(&buf[48..52], &[0, 0, 0, 0], "offset 48: Reserved, 4 bytes");
}

#[test]
fn an_order_cancel_puts_every_field_where_the_spec_says() {
    let buf = encoded(&order_cancel());
    assert_eq!(buf.len(), 32, "the specification's length");
    assert_eq!(buf[0], 0x11, "offset 0: Type");
    assert_eq!(buf[1], 32, "offset 1: Length");
    assert_eq!(
        u16_at(&buf, 2),
        0,
        "offset 2: Flags, cleared by the encoder"
    );
    assert_eq!(u32_at(&buf, 4), 0x0102_0304, "offset 4: Instrument ID");
    assert_eq!(u16_at(&buf, 8), 0x0506, "offset 8: Source ID");
    assert_eq!(buf[10], 3, "offset 10: Reason, self-trade");
    assert_eq!(buf[11], 0, "offset 11: Reserved");
    assert_eq!(
        u32_at(&buf, 12),
        0x0708_090A,
        "offset 12: Per-Instrument Seq"
    );
    assert_eq!(
        u64_at(&buf, 16),
        0x1112_1314_1516_1718,
        "offset 16: Order ID"
    );
    assert_eq!(
        u64_at(&buf, 24),
        0x2122_2324_2526_2728,
        "offset 24: Timestamp"
    );
}

#[test]
fn a_snapshot_begin_puts_every_field_where_the_spec_says() {
    let buf = encoded(&snapshot_begin());
    assert_eq!(buf.len(), 36, "the specification's length");
    assert_eq!(buf[0], 0x20, "offset 0: Type");
    assert_eq!(buf[1], 36, "offset 1: Length");
    assert_eq!(
        u16_at(&buf, 2),
        0,
        "offset 2: Flags, which the builder stamps"
    );
    assert_eq!(u32_at(&buf, 4), 0x0102_0304, "offset 4: Instrument ID");
    assert_eq!(
        u64_at(&buf, 8),
        0x1112_1314_1516_1718,
        "offset 8: Anchor Seq"
    );
    assert_eq!(u32_at(&buf, 16), 0x2122_2324, "offset 16: Total Orders");
    assert_eq!(u32_at(&buf, 20), 0x3132_3334, "offset 20: Snapshot ID");
    assert_eq!(
        u32_at(&buf, 24),
        0x4142_4344,
        "offset 24: Last Instrument Seq"
    );
    assert_eq!(
        u64_at(&buf, 28),
        0x5152_5354_5556_5758,
        "offset 28: Timestamp"
    );
}

#[test]
fn a_snapshot_order_puts_every_field_where_the_spec_says() {
    let buf = encoded(&snapshot_order());
    assert_eq!(buf.len(), 44, "the specification's length");
    assert_eq!(buf[0], 0x21, "offset 0: Type");
    assert_eq!(buf[1], 44, "offset 1: Length");
    assert_eq!(
        u16_at(&buf, 2),
        0,
        "offset 2: Flags, which the builder stamps"
    );
    assert_eq!(u32_at(&buf, 4), 0x0102_0304, "offset 4: Snapshot ID");
    assert_eq!(u64_at(&buf, 8), 0x1112_1314_1516_1718, "offset 8: Order ID");
    assert_eq!(buf[16], 0, "offset 16: Side, bid");
    assert_eq!(
        buf[17], 0b1_0100,
        "offset 17: Order Flags, hidden and TWAP child"
    );
    assert_eq!(&buf[18..20], &[0, 0], "offset 18: Reserved, 2 bytes");
    assert_eq!(
        u64_at(&buf, 20),
        0x2122_2324_2526_2728,
        "offset 20: Enter Timestamp"
    );
    assert_eq!(
        i64_at(&buf, 28),
        -0x3132_3334_3536_3738,
        "offset 28: Price, signed"
    );
    assert_eq!(
        u64_at(&buf, 36),
        0x4142_4344_4546_4748,
        "offset 36: Quantity"
    );
}

// ---------------------------------------------------------------------------
// Reserved bytes: written as zero, ignored on decode
// ---------------------------------------------------------------------------

#[test]
fn every_reserved_byte_is_written_as_zero_over_a_dirty_buffer() {
    // A caller may reuse a scratch buffer, so the encoder writes zero over
    // whatever was there rather than leaving it. `encoded` starts from 0xFF.
    assert_eq!(
        &encoded(&order_add())[48..52],
        &[0, 0, 0, 0],
        "OrderAdd 48-51"
    );
    assert_eq!(encoded(&order_cancel())[11], 0, "OrderCancel 11");
    assert_eq!(encoded(&order_reduce())[11], 0, "OrderReduce 11");
    assert_eq!(
        &encoded(&snapshot_order())[18..20],
        &[0, 0],
        "SnapshotOrder 18-19"
    );
}

#[test]
fn a_non_zero_reserved_byte_decodes_to_the_same_message() {
    // Receivers must ignore reserved bytes. A decoder that refused one would
    // hide a message from the recorder over a byte that carries nothing.
    let mut add = encoded(&order_add());
    add[48..52].fill(0xA5);
    assert_eq!(OrderAdd::decode(&add).expect("decodes"), order_add());

    let mut cancel = encoded(&order_cancel());
    cancel[11] = 0xA5;
    assert_eq!(
        OrderCancel::decode(&cancel).expect("decodes"),
        order_cancel()
    );

    let mut reduce = encoded(&order_reduce());
    reduce[11] = 0xA5;
    assert_eq!(
        OrderReduce::decode(&reduce).expect("decodes"),
        order_reduce()
    );

    let mut order = encoded(&snapshot_order());
    order[18..20].fill(0xA5);
    assert_eq!(
        SnapshotOrder::decode(&order).expect("decodes"),
        snapshot_order()
    );
}

// ---------------------------------------------------------------------------
// Round trips and framing
// ---------------------------------------------------------------------------

#[test]
fn each_message_round_trips_through_its_own_bytes() {
    assert_eq!(
        OrderAdd::decode(&encoded(&order_add())).expect("decodes"),
        order_add()
    );
    assert_eq!(
        OrderCancel::decode(&encoded(&order_cancel())).expect("decodes"),
        order_cancel()
    );
    assert_eq!(
        OrderExecute::decode(&encoded(&order_execute())).expect("decodes"),
        order_execute()
    );
    assert_eq!(
        OrderReduce::decode(&encoded(&order_reduce())).expect("decodes"),
        order_reduce()
    );
    assert_eq!(
        SnapshotBegin::decode(&encoded(&snapshot_begin())).expect("decodes"),
        snapshot_begin()
    );
    assert_eq!(
        SnapshotOrder::decode(&encoded(&snapshot_order())).expect("decodes"),
        snapshot_order()
    );

    // The widest values, so a narrowing read cannot pass, and the most
    // negative price, so a read at the wrong signedness cannot either.
    let execute = OrderExecute {
        instrument_id: u32::MAX,
        source_id: u16::MAX,
        per_instrument_seq: u32::MAX,
        order_id: u64::MAX,
        trade_id: OrderExecute::UNGROUPED,
        timestamp_ns: u64::MAX,
        exec_price_raw: i64::MIN,
        exec_qty_raw: u64::MAX,
        ..order_execute()
    };
    assert_eq!(
        OrderExecute::decode(&encoded(&execute)).expect("decodes"),
        execute
    );
    let reduce = OrderReduce {
        instrument_id: u32::MAX,
        source_id: u16::MAX,
        per_instrument_seq: u32::MAX,
        order_id: u64::MAX,
        timestamp_ns: u64::MAX,
        new_qty_raw: u64::MAX,
        ..order_reduce()
    };
    assert_eq!(
        OrderReduce::decode(&encoded(&reduce)).expect("decodes"),
        reduce
    );
}

/// The three framing refusals, in the order a decoder makes them.
fn refuses_framing<M: AppMessage + core::fmt::Debug>(
    message: &M,
    decode: fn(&[u8]) -> Result<M, DecodeError>,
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
    let mut another = buf.clone();
    another[0] = 0x40; // LevelUpdate, in market-by-price.
    assert_eq!(
        decode(&another).unwrap_err(),
        DecodeError::BadTypeId(0x40),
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
fn each_message_refuses_a_short_buffer_another_type_id_and_another_length() {
    refuses_framing(&order_add(), OrderAdd::decode);
    refuses_framing(&order_cancel(), OrderCancel::decode);
    refuses_framing(&order_execute(), OrderExecute::decode);
    refuses_framing(&order_reduce(), OrderReduce::decode);
    refuses_framing(&snapshot_begin(), SnapshotBegin::decode);
    refuses_framing(&snapshot_order(), SnapshotOrder::decode);
}

#[test]
fn a_market_by_price_snapshot_begin_does_not_decode_as_this_feeds() {
    // The same Type ID at another size. Its declared length is what refuses
    // it, which is why the decoder checks the length rather than trusting it.
    let begin = dz_edge_mbp::SnapshotBegin {
        instrument_id: 1,
        anchor_seq: 2,
        total_levels: 3,
        snapshot_id: 4,
        last_instrument_seq: 5,
        timestamp_ns: 6,
        depth_bound: 7,
    };
    assert_eq!(
        SnapshotBegin::decode(&encoded(&begin)),
        Err(DecodeError::LengthMismatch {
            type_id: 0x20,
            declared: 40,
            expected: 36
        })
    );
}

// ---------------------------------------------------------------------------
// What decode keeps and the push refuses
// ---------------------------------------------------------------------------

#[test]
fn an_unassigned_byte_survives_decode_and_is_refused_at_the_push() {
    // Each value outside its table, written into otherwise valid bytes as a
    // publisher would send them. The decoder keeps the byte, `defect` names
    // it, and the builder refuses to emit it.
    fn refused_at_the_push<M: AppMessage>(message: &M) {
        let mut b = builder(M::PORT_ROLES[0]);
        assert!(
            matches!(b.push(message), Err(EncodeError::MalformedMessage { .. })),
            "{} pushed",
            core::any::type_name::<M>()
        );
        assert!(b.is_empty());
    }

    let mut bytes = encoded(&order_add());
    bytes[10] = 2;
    let add = OrderAdd::decode(&bytes).expect("decodes");
    assert_eq!(add.side.get(), 2);
    assert!(add.defect().is_some_and(|d| d.contains("Side")));
    refused_at_the_push(&add);

    let mut bytes = encoded(&order_add());
    bytes[11] = 1 << 5;
    let add = OrderAdd::decode(&bytes).expect("decodes");
    assert_eq!(add.order_flags.reserved_bits(), 1 << 5);
    assert!(add.defect().is_some_and(|d| d.contains("Order Flags")));
    refused_at_the_push(&add);

    let mut bytes = encoded(&order_execute());
    bytes[10] = 3;
    let execute = OrderExecute::decode(&bytes).expect("decodes");
    assert_eq!(execute.aggressor.get(), 3);
    assert!(execute.defect().is_some_and(|d| d.contains("Aggressor")));
    refused_at_the_push(&execute);

    let mut bytes = encoded(&order_execute());
    bytes[11] = 1 << 2;
    let execute = OrderExecute::decode(&bytes).expect("decodes");
    assert_eq!(execute.exec_flags.reserved_bits(), 1 << 2);
    assert!(execute.defect().is_some_and(|d| d.contains("Exec Flags")));
    refused_at_the_push(&execute);

    for bit in 1..8 {
        let mut bytes = encoded(&order_reduce());
        bytes[10] = 1 << bit;
        let reduce = OrderReduce::decode(&bytes).expect("decodes");
        assert_eq!(reduce.reduce_flags.reserved_bits(), 1 << bit);
        assert!(reduce.defect().is_some_and(|d| d.contains("Reduce Flags")));
        refused_at_the_push(&reduce);
    }

    let mut bytes = encoded(&order_cancel());
    bytes[10] = 7;
    let cancel = OrderCancel::decode(&bytes).expect("decodes");
    assert_eq!(cancel.reason.get(), 7);
    assert!(cancel.defect().is_some_and(|d| d.contains("Reason")));
    refused_at_the_push(&cancel);

    let mut bytes = encoded(&snapshot_order());
    bytes[16] = 2;
    let order = SnapshotOrder::decode(&bytes).expect("decodes");
    assert_eq!(order.side.get(), 2);
    assert!(order.defect().is_some_and(|d| d.contains("Side")));
    refused_at_the_push(&order);

    let mut bytes = encoded(&snapshot_order());
    bytes[17] = 1 << 7;
    let order = SnapshotOrder::decode(&bytes).expect("decodes");
    assert!(order.defect().is_some_and(|d| d.contains("Order Flags")));
    refused_at_the_push(&order);

    // And every value the tables assign pushes.
    let mut b = builder(PortRole::Mktdata);
    b.push(&order_add()).expect("a valid add");
    b.push(&order_cancel()).expect("a valid cancel");
    b.push(&order_execute()).expect("a valid execution");
    b.push(&order_reduce()).expect("a valid reduction");
    b.push(&OrderReduce {
        reduce_flags: ReduceFlags::NONE,
        ..order_reduce()
    })
    .expect("a reduction that keeps its place");
    let mut b = builder(PortRole::Snapshot);
    b.push(&snapshot_begin()).expect("a valid begin");
    b.push(&snapshot_order()).expect("a valid order");
}

#[test]
fn a_delta_numbered_zero_is_refused_at_the_push() {
    // The first delta of an era is 1, so 0 means a delta built without its
    // number. Sent, every subscriber would read a gap as loss.
    let add = OrderAdd {
        per_instrument_seq: 0,
        ..order_add()
    };
    let cancel = OrderCancel {
        per_instrument_seq: 0,
        ..order_cancel()
    };
    let execute = OrderExecute {
        per_instrument_seq: 0,
        ..order_execute()
    };
    let reduce = OrderReduce {
        per_instrument_seq: 0,
        ..order_reduce()
    };
    let mut b = builder(PortRole::Mktdata);
    for refused in [
        b.push(&add),
        b.push(&cancel),
        b.push(&execute),
        b.push(&reduce),
    ] {
        assert!(
            matches!(refused, Err(EncodeError::MalformedMessage { what, .. }) if what.contains("Per-Instrument Seq")),
            "{refused:?}"
        );
    }
    assert!(b.is_empty());
}

#[test]
fn a_reduction_to_zero_is_refused_at_the_push() {
    // A decrease to zero is an OrderCancel. Sent as a reduction, it leaves an
    // order of no quantity resting in every subscriber's book.
    let reduce = OrderReduce {
        new_qty_raw: 0,
        ..order_reduce()
    };
    assert!(reduce.defect().is_some_and(|d| d.contains("New Quantity")));
    let mut b = builder(PortRole::Mktdata);
    assert!(
        matches!(b.push(&reduce), Err(EncodeError::MalformedMessage { what, .. }) if what.contains("New Quantity")),
    );
    assert!(b.is_empty());
    // It still decodes, as every body that breaks a publisher rule does.
    assert_eq!(
        OrderReduce::decode(&encoded(&reduce)).expect("decodes"),
        reduce
    );
    // One is the least a reduction can leave.
    let one = OrderReduce {
        new_qty_raw: 1,
        ..order_reduce()
    };
    assert_eq!(one.defect(), None);
}

#[test]
fn the_messages_carry_the_port_roles_the_spec_gives_them() {
    // The builder refuses a message on a role it does not list, so this is
    // what keeps a delta off the snapshot port and a snapshot off mktdata.
    assert_eq!(OrderAdd::PORT_ROLES, &[PortRole::Mktdata]);
    assert_eq!(OrderCancel::PORT_ROLES, &[PortRole::Mktdata]);
    assert_eq!(OrderExecute::PORT_ROLES, &[PortRole::Mktdata]);
    assert_eq!(OrderReduce::PORT_ROLES, &[PortRole::Mktdata]);
    assert_eq!(SnapshotBegin::PORT_ROLES, &[PortRole::Snapshot]);
    assert_eq!(SnapshotOrder::PORT_ROLES, &[PortRole::Snapshot]);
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
    unchanged(&order_add());
    unchanged(&order_cancel());
    unchanged(&order_execute());
    unchanged(&order_reduce());
    unchanged(&snapshot_begin());
    unchanged(&snapshot_order());
}
