//! Writes the golden files. Ignored by default: it is a tool, not a check.
//!
//! `cargo test -p dz-edge-perp-stats --test generate_golden -- --ignored
//! --exact write_the_golden_vectors` regenerates them, and the diff is then the
//! wire change to justify.
//!
//! **Transcribed, not captured.** Each file is written field by field at the
//! offset `perp-stats/spec.md`'s table gives it (`:135-155`), by the
//! little-endian writer below, and nothing here calls `encode_into`. The
//! encoder is then held to these bytes by `golden.rs`. A vector taken from the
//! encoder would prove only that the encoder agrees with itself.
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
    /// always 0 on this feed. Every other byte starts at zero, so the reserved
    /// byte is zero unless written.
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

    fn write(self, name: &str) {
        let p = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../../testdata/golden")
            .join(name);
        std::fs::write(&p, &self.buf).unwrap_or_else(|e| panic!("write {}: {e}", p.display()));
    }
}

/// `0x30 PerpStats`, 124 bytes, mktdata. 11 reserved.
fn perp_stats(m: &dz_edge_perp_stats::PerpStats, name: &str) {
    Message::new(0x30, 124)
        .u32(4, m.instrument_id)
        .u16(8, m.source_id)
        .u8(10, m.funding_interval_hours)
        .u64(12, m.fetched_ts_ns)
        .i64(20, m.mark_price_raw)
        .i64(28, m.oracle_price_raw)
        .i64(36, m.mid_price_raw)
        .i64(44, m.prev_day_price_raw)
        .i64(52, m.impact_bid_price_raw)
        .i64(60, m.impact_ask_price_raw)
        .u64(68, m.open_interest_raw)
        .u64(76, m.day_base_volume_raw)
        .u64(84, m.day_notional_volume_raw)
        .i64(92, m.funding_raw)
        .i64(100, m.predicted_funding_raw)
        .i64(108, m.premium_raw)
        .u64(116, m.next_funding_time_ns)
        .write(name);
}

#[test]
#[ignore = "a generator, run by hand when the wire format changes"]
fn write_the_golden_vectors() {
    perp_stats(&golden::canonical_perp_stats(), "perp-stats-v3.bin");
    perp_stats(
        &golden::canonical_perp_stats_unavailable(),
        "perp-stats-unavailable-v3.bin",
    );
}
