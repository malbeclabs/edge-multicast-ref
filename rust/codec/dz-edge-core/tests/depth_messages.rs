//! The three payloads the depth feeds share, asserted field by field at the
//! offsets the specifications give them.
//!
//! `InstrumentReset` and `SnapshotEnd` keep their layout tests in
//! `dz-edge-mbp`, where they were written, and the golden vectors pin both.
//! `BatchBoundary` is new and has no other home, so its layout is held here.

use dz_edge_core::{AppMessage, BatchBoundary, DecodeError, PortRole};

fn u32_at(buf: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(buf[at..at + 4].try_into().expect("four bytes"))
}

fn u64_at(buf: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(buf[at..at + 8].try_into().expect("eight bytes"))
}

/// Every byte of each field distinct, so a field written at the wrong offset,
/// at the wrong width or in the wrong byte order cannot read back as itself.
fn boundary() -> BatchBoundary {
    BatchBoundary {
        batch_id: 0x0102_0304,
        batch_time_ns: 0x1112_1314_1516_1718,
    }
}

/// Encoded into a buffer of `0xFF`, so a byte the encoder forgets to write
/// shows as `0xFF` rather than as a zero that happens to be right.
fn encoded_over_dirty(message: &BatchBoundary) -> Vec<u8> {
    let mut buf = vec![0xFFu8; BatchBoundary::SIZE];
    message.encode_into(&mut buf);
    buf
}

/// Transcribed by hand from `market-by-order/spec.md`'s table, which
/// `market-by-price/spec.md` repeats: `0` Header, `4` Batch ID `u32`, `8` Batch
/// Time `ts_ns`, 16 bytes in all.
#[test]
fn a_batch_boundary_puts_every_field_where_the_spec_says() {
    let buf = encoded_over_dirty(&boundary());
    assert_eq!(buf.len(), 16, "the specification's length");
    assert_eq!(buf[0], 0x13, "offset 0: Type");
    assert_eq!(buf[1], 16, "offset 1: Length");
    assert_eq!(
        &buf[2..4],
        &[0, 0],
        "offset 2: Flags, cleared by the encoder"
    );
    assert_eq!(u32_at(&buf, 4), 0x0102_0304, "offset 4: Batch ID");
    assert_eq!(
        u64_at(&buf, 8),
        0x1112_1314_1516_1718,
        "offset 8: Batch Time"
    );
}

#[test]
fn a_batch_boundary_round_trips() {
    let buf = encoded_over_dirty(&boundary());
    assert_eq!(BatchBoundary::decode(&buf).expect("decodes"), boundary());

    // The widest values each field holds, so a narrowing read cannot pass.
    let widest = BatchBoundary {
        batch_id: u32::MAX,
        batch_time_ns: u64::MAX,
    };
    assert_eq!(
        BatchBoundary::decode(&encoded_over_dirty(&widest)).expect("decodes"),
        widest
    );
}

#[test]
fn a_batch_boundary_decode_rejects_a_short_buffer() {
    let buf = encoded_over_dirty(&boundary());
    for len in 0..BatchBoundary::SIZE {
        assert_eq!(
            BatchBoundary::decode(&buf[..len]),
            Err(DecodeError::ShortBuffer { need: 16, got: len })
        );
    }
}

#[test]
fn a_batch_boundary_decode_rejects_another_type_id() {
    let mut buf = encoded_over_dirty(&boundary());
    buf[0] = 0x14;
    assert_eq!(
        BatchBoundary::decode(&buf),
        Err(DecodeError::BadTypeId(0x14))
    );
}

#[test]
fn a_batch_boundary_decode_rejects_a_declared_length_that_is_not_16() {
    let mut buf = encoded_over_dirty(&boundary());
    buf[1] = 12;
    assert_eq!(
        BatchBoundary::decode(&buf),
        Err(DecodeError::LengthMismatch {
            type_id: 0x13,
            declared: 12,
            expected: 16
        })
    );
}

#[test]
fn a_batch_boundary_travels_mktdata_and_stamps_no_channel_id() {
    assert_eq!(BatchBoundary::PORT_ROLES, &[PortRole::Mktdata]);
    let mut buf = encoded_over_dirty(&boundary());
    let before = buf.clone();
    BatchBoundary::stamp_channel_id(&mut buf, 0xAB);
    assert_eq!(buf, before);
}
