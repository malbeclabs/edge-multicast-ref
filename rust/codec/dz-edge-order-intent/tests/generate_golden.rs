//! Writes the golden files. Ignored by default: it is a tool, not a check.
//!
//! `cargo test -p dz-edge-order-intent --test generate_golden -- --ignored
//! --exact write_the_golden_vectors` regenerates them, and the diff is then the
//! wire change to justify.
//!
//! **Transcribed, not captured.** Each file is written field by field at the
//! offset `order-intent/spec.md`'s table gives it, by the little-endian writer
//! below, and nothing here calls `encode_into`. The encoder is then held to
//! these bytes by `golden.rs`. A vector taken from the encoder would prove only
//! that the encoder agrees with itself.
//!
//! The values come from `golden.rs`'s canonical messages, so the generator, the
//! assertions and the manifest state one set of numbers. Only the field values
//! are read from them; the layout is this file's own.
#[path = "golden.rs"]
mod golden;

use std::path::PathBuf;

/// A message being written, offset by offset.
struct Message {
    buf: Vec<u8>,
}

impl Message {
    /// The 4-byte message header: `0` Type, `1` Length, `2` Flags, which is
    /// always 0 on this feed. Every other byte starts at zero, so a reserved
    /// byte and an absent array are zero unless written.
    fn new(type_id: u8, size: usize) -> Self {
        let mut buf = vec![0u8; size];
        buf[0] = type_id;
        buf[1] = size as u8;
        buf[2..4].copy_from_slice(&0u16.to_le_bytes());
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

    /// An opaque array, `Signer`, `Vault` or a client order ID, as its bytes.
    fn bytes(mut self, at: usize, value: &[u8]) -> Self {
        self.buf[at..at + value.len()].copy_from_slice(value);
        self
    }

    fn write(self, name: &str) {
        let p = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../../testdata/golden")
            .join(name);
        std::fs::write(&p, &self.buf).unwrap_or_else(|e| panic!("write {}: {e}", p.display()));
    }
}

/// `0x30 OrderNew`, 124 bytes. 19 reserved.
fn order_new(m: &dz_edge_order_intent::OrderNew, name: &str) {
    Message::new(0x30, 124)
        .u32(4, m.instrument_id)
        .u16(8, m.source_id)
        .u8(10, m.side.get())
        .u8(11, m.order_type.get())
        .u8(12, m.tif.get())
        .u8(13, m.event_flags.get())
        .u16(14, m.batch_index)
        .u16(16, m.batch_count)
        .u8(18, m.grouping.get())
        .u64(20, m.action_tag)
        .u64(28, m.nonce)
        .u64(36, m.source_timestamp_ns)
        .i64(44, m.price_raw)
        .i64(52, m.trigger_price_raw)
        .u64(60, m.qty_raw)
        .bytes(68, &m.client_order_id)
        .bytes(84, &m.signer)
        .bytes(104, &m.vault)
        .write(name);
}

/// `0x33 OrderModify`, 148 bytes. 19 reserved.
fn order_modify(m: &dz_edge_order_intent::OrderModify, name: &str) {
    Message::new(0x33, 148)
        .u32(4, m.instrument_id)
        .u16(8, m.source_id)
        .u8(10, m.side.get())
        .u8(11, m.order_type.get())
        .u8(12, m.tif.get())
        .u8(13, m.event_flags.get())
        .u16(14, m.batch_index)
        .u16(16, m.batch_count)
        .u8(18, m.grouping.get())
        .u64(20, m.action_tag)
        .u64(28, m.nonce)
        .u64(36, m.source_timestamp_ns)
        .u64(44, m.target_order_id)
        .bytes(52, &m.target_client_order_id)
        .i64(68, m.price_raw)
        .i64(76, m.trigger_price_raw)
        .u64(84, m.qty_raw)
        .bytes(92, &m.new_client_order_id)
        .bytes(108, &m.signer)
        .bytes(128, &m.vault)
        .write(name);
}

/// `0x34 ScheduleCancel`, 88 bytes. 11 reserved.
fn schedule_cancel(m: &dz_edge_order_intent::ScheduleCancel, name: &str) {
    Message::new(0x34, 88)
        .u32(4, m.instrument_id)
        .u16(8, m.source_id)
        .u8(10, m.event_flags.get())
        .u16(12, m.batch_index)
        .u16(14, m.batch_count)
        .u64(16, m.action_tag)
        .u64(24, m.nonce)
        .u64(32, m.source_timestamp_ns)
        .u64(40, m.trigger_time_ms)
        .bytes(48, &m.signer)
        .bytes(68, &m.vault)
        .write(name);
}

#[test]
#[ignore = "a generator, run by hand when the wire format changes"]
fn write_the_golden_vectors() {
    order_new(
        &golden::canonical_order_new(),
        "order-intent-order-new-v3.bin",
    );
    order_new(
        &golden::canonical_order_new_absent(),
        "order-intent-order-new-absent-v3.bin",
    );

    // 0x31 OrderCancel, 88 bytes, mktdata. 11 reserved.
    let m = golden::canonical_order_cancel();
    Message::new(0x31, 88)
        .u32(4, m.instrument_id)
        .u16(8, m.source_id)
        .u8(10, m.event_flags.get())
        .u16(12, m.batch_index)
        .u16(14, m.batch_count)
        .u64(16, m.action_tag)
        .u64(24, m.nonce)
        .u64(32, m.source_timestamp_ns)
        .u64(40, m.order_id)
        .bytes(48, &m.signer)
        .bytes(68, &m.vault)
        .write("order-intent-order-cancel-v3.bin");

    // 0x32 OrderCancelByClientId, 96 bytes, mktdata. 11 reserved.
    let m = golden::canonical_order_cancel_by_client_id();
    Message::new(0x32, 96)
        .u32(4, m.instrument_id)
        .u16(8, m.source_id)
        .u8(10, m.event_flags.get())
        .u16(12, m.batch_index)
        .u16(14, m.batch_count)
        .u64(16, m.action_tag)
        .u64(24, m.nonce)
        .u64(32, m.source_timestamp_ns)
        .bytes(40, &m.client_order_id)
        .bytes(56, &m.signer)
        .bytes(76, &m.vault)
        .write("order-intent-order-cancel-by-client-id-v3.bin");

    order_modify(
        &golden::canonical_order_modify(),
        "order-intent-order-modify-v3.bin",
    );
    order_modify(
        &golden::canonical_order_modify_absent(),
        "order-intent-order-modify-absent-v3.bin",
    );
    schedule_cancel(
        &golden::canonical_schedule_cancel(),
        "order-intent-schedule-cancel-v3.bin",
    );
    schedule_cancel(
        &golden::canonical_schedule_cancel_clear(),
        "order-intent-schedule-cancel-clear-v3.bin",
    );
}
