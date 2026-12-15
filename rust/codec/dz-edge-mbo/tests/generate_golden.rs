//! Writes the golden files. Ignored by default: it is a tool, not a check.
//!
//! `cargo test -p dz-edge-mbo --test generate_golden -- --ignored --exact
//! write_the_golden_vectors` regenerates them, and the diff is then the wire
//! change to justify.
//!
//! **Transcribed, not captured.** Each file is written field by field at the
//! offset `market-by-order/spec.md`'s table gives it, by the little-endian
//! writer below, and nothing here calls `encode_into`. The encoder is then held
//! to these bytes by `golden.rs`. A vector taken from the encoder would prove
//! only that the encoder agrees with itself.
//!
//! The values come from `golden.rs`'s canonical messages, so the generator, the
//! assertions and the manifest state one set of numbers. Only the field values
//! are read from them; the layout is this file's own.
#[path = "golden.rs"]
mod golden;

use std::path::PathBuf;

/// The two port roles these vectors travel, as the specification's message
/// table states them, and the `Flags` each gives a message on the wire.
#[derive(Clone, Copy)]
enum Port {
    Mktdata,
    Snapshot,
}

/// A message being written, offset by offset.
struct Message {
    buf: Vec<u8>,
}

impl Message {
    /// The 4-byte message header: `0` Type, `1` Length, `2` Flags, whose bit 0
    /// is set on the snapshot port and clear elsewhere.
    fn new(type_id: u8, size: usize, port: Port) -> Self {
        let mut buf = vec![0u8; size];
        buf[0] = type_id;
        buf[1] = size as u8;
        let flags: u16 = match port {
            Port::Mktdata => 0,
            Port::Snapshot => 1,
        };
        buf[2..4].copy_from_slice(&flags.to_le_bytes());
        Self { buf }
    }

    fn u8(mut self, at: usize, value: u8) -> Self {
        self.buf[at] = value;
        self
    }

    fn u16(mut self, at: usize, value: u16) -> Self {
        self.buf[at..at + 2].copy_from_slice(&value.to_le_bytes());
        self
    }

    fn u32(mut self, at: usize, value: u32) -> Self {
        self.buf[at..at + 4].copy_from_slice(&value.to_le_bytes());
        self
    }

    fn u64(mut self, at: usize, value: u64) -> Self {
        self.buf[at..at + 8].copy_from_slice(&value.to_le_bytes());
        self
    }

    fn i64(mut self, at: usize, value: i64) -> Self {
        self.buf[at..at + 8].copy_from_slice(&value.to_le_bytes());
        self
    }

    fn write(self, name: &str) {
        let p = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../../testdata/golden")
            .join(name);
        std::fs::write(&p, &self.buf).unwrap_or_else(|e| panic!("write {}: {e}", p.display()));
    }
}

#[test]
#[ignore = "a generator, run by hand when the wire format changes"]
fn write_the_golden_vectors() {
    // 0x10 OrderAdd, 52 bytes, mktdata. 48 to 51 reserved.
    let m = golden::canonical_order_add();
    Message::new(0x10, 52, Port::Mktdata)
        .u32(4, m.instrument_id)
        .u16(8, m.source_id)
        .u8(10, m.side.get())
        .u8(11, m.order_flags.get())
        .u32(12, m.per_instrument_seq)
        .u64(16, m.order_id)
        .u64(24, m.enter_timestamp_ns)
        .i64(32, m.price_raw)
        .u64(40, m.qty_raw)
        .write("order-add-v3.bin");

    // 0x11 OrderCancel, 32 bytes, mktdata. 11 reserved.
    let m = golden::canonical_order_cancel();
    Message::new(0x11, 32, Port::Mktdata)
        .u32(4, m.instrument_id)
        .u16(8, m.source_id)
        .u8(10, m.reason.get())
        .u32(12, m.per_instrument_seq)
        .u64(16, m.order_id)
        .u64(24, m.timestamp_ns)
        .write("order-cancel-v3.bin");

    // 0x12 OrderExecute, 56 bytes, mktdata.
    let m = golden::canonical_order_execute();
    Message::new(0x12, 56, Port::Mktdata)
        .u32(4, m.instrument_id)
        .u16(8, m.source_id)
        .u8(10, m.aggressor.get())
        .u8(11, m.exec_flags.get())
        .u32(12, m.per_instrument_seq)
        .u64(16, m.order_id)
        .u64(24, m.trade_id)
        .u64(32, m.timestamp_ns)
        .i64(40, m.exec_price_raw)
        .u64(48, m.exec_qty_raw)
        .write("order-execute-v3.bin");

    // 0x15 OrderReduce, 40 bytes, mktdata. 11 reserved.
    let m = golden::canonical_order_reduce();
    Message::new(0x15, 40, Port::Mktdata)
        .u32(4, m.instrument_id)
        .u16(8, m.source_id)
        .u8(10, m.reduce_flags.get())
        .u32(12, m.per_instrument_seq)
        .u64(16, m.order_id)
        .u64(24, m.timestamp_ns)
        .u64(32, m.new_qty_raw)
        .write("order-reduce-v3.bin");

    // 0x13 BatchBoundary, 16 bytes, mktdata.
    let m = golden::canonical_batch_boundary();
    Message::new(0x13, 16, Port::Mktdata)
        .u32(4, m.batch_id)
        .u64(8, m.batch_time_ns)
        .write("batch-boundary-v3.bin");

    // 0x14 InstrumentReset, 28 bytes, mktdata. 9 to 11 reserved.
    let m = golden::canonical_instrument_reset();
    Message::new(0x14, 28, Port::Mktdata)
        .u32(4, m.instrument_id)
        .u8(8, m.reason)
        .u64(12, m.new_anchor_seq)
        .u64(20, m.timestamp_ns)
        .write("instrument-reset-v3.bin");

    // 0x20 SnapshotBegin, 36 bytes, snapshot.
    let m = golden::canonical_snapshot_begin();
    Message::new(0x20, 36, Port::Snapshot)
        .u32(4, m.instrument_id)
        .u64(8, m.anchor_seq)
        .u32(16, m.total_orders)
        .u32(20, m.snapshot_id)
        .u32(24, m.last_instrument_seq)
        .u64(28, m.timestamp_ns)
        .write("snapshot-begin-market-by-order-v3.bin");

    // 0x21 SnapshotOrder, 44 bytes, snapshot. 18 and 19 reserved.
    let m = golden::canonical_snapshot_order();
    Message::new(0x21, 44, Port::Snapshot)
        .u32(4, m.snapshot_id)
        .u64(8, m.order_id)
        .u8(16, m.side.get())
        .u8(17, m.order_flags.get())
        .u64(20, m.enter_timestamp_ns)
        .i64(28, m.price_raw)
        .u64(36, m.qty_raw)
        .write("snapshot-order-v3.bin");
}
