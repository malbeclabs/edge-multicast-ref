//! Writes `liquidation-v3.bin`. Ignored by default: it is a tool, not a check.
//!
//! `cargo test -p dz-edge-tob --test generate_golden -- --ignored --exact
//! write_the_golden_vectors` regenerates it, and the diff is then the wire
//! change to justify.
//!
//! **Transcribed from the specification's table, not captured from the
//! encoder.** Each field is written at the offset `top-of-book/spec.md` gives
//! it (edge-feed-spec `79b2ed8`, top-of-book `3.3.0`), with this file's own
//! little-endian writer, and `encode_into` is never called. The encoder is then
//! held to these bytes by `tests/golden.rs`. A vector taken from the encoder
//! agrees with the encoder by construction and proves nothing about the
//! specification.
//!
//! The values join `trade-v3.bin`: the same `Trade ID`, `Instrument ID` and
//! `Source ID`, so the two files describe one forced trade.

use std::path::PathBuf;

/// One message, written field by field at the offsets of its table.
struct Writer(Vec<u8>);

impl Writer {
    fn new(size: usize) -> Self {
        Self(vec![0u8; size])
    }

    fn u8_at(&mut self, at: usize, v: u8) {
        self.0[at] = v;
    }

    fn u16_at(&mut self, at: usize, v: u16) {
        for i in 0..2 {
            self.0[at + i] = (v >> (8 * i)) as u8;
        }
    }

    fn u32_at(&mut self, at: usize, v: u32) {
        for i in 0..4 {
            self.0[at + i] = (v >> (8 * i)) as u8;
        }
    }

    fn u64_at(&mut self, at: usize, v: u64) {
        for i in 0..8 {
            self.0[at + i] = (v >> (8 * i)) as u8;
        }
    }

    fn bytes_at(&mut self, at: usize, v: &[u8]) {
        self.0[at..at + v.len()].copy_from_slice(v);
    }
}

fn write(name: &str, bytes: &[u8]) {
    let p = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../testdata/golden")
        .join(name);
    std::fs::write(&p, bytes).unwrap_or_else(|e| panic!("write {}: {e}", p.display()));
}

/// `0x08 Liquidation`, `top-of-book/spec.md:319-326`.
fn liquidation() -> Vec<u8> {
    let mut w = Writer::new(48);
    // 0 Header: Type, Length, and Flags 0, since mktdata sets no flag bit.
    w.u8_at(0, 0x08);
    w.u8_at(1, 48);
    w.u16_at(2, 0);
    // 4 Instrument ID
    w.u32_at(4, 1);
    // 8 Source ID
    w.u16_at(8, 2);
    // 10 Liquidation Flags: bit 0 short liquidated, bit 1 ADL.
    w.u8_at(10, 0b11);
    // 11 Method: 1, backstop.
    w.u8_at(11, 1);
    // 12 Trade ID, trade-v3.bin's.
    w.u64_at(12, 987_654_321);
    // 20 Mark Price
    w.u64_at(20, 10_000_250);
    // 28 Liquidated User, 20 bytes.
    let user: Vec<u8> = (1..=20).collect();
    w.bytes_at(28, &user);
    w.0
}

#[test]
#[ignore = "a generator, run by hand when the wire format changes"]
fn write_the_golden_vectors() {
    write("liquidation-v3.bin", &liquidation());
}
