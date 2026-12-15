//! Golden vectors: the cross-language contract.
//!
//! These bytes are the specification's meaning made concrete. They were
//! written field by field from the specification's tables by
//! `generate_golden.rs`, which never calls an encoder, so the encoder here is
//! held to bytes it did not produce. `go/marketbyorder-parser` reads all eight
//! files with its own decoder and asserts the same field values, and
//! `go/marketbyprice-parser` reads the two that feed shares. A layout change
//! made on one side alone fails on the others. A change here is a wire change
//! and must be justified against edge-feed-spec, never adjusted to match code
//! that started failing.
//!
//! The canonical values join across files: `order-execute-v3.bin` carries
//! `trade-v3.bin`'s `Trade ID`, `Instrument ID`, `Source ID`, buy
//! `Aggressor Side`, price and quantity, and fully fills the ask
//! `order-add-v3.bin` adds at that price and quantity. `order-reduce-v3.bin`
//! decreases the bid `snapshot-order-v3.bin` rests, with the next
//! `Per-Instrument Seq` after the execution.

use dz_edge_core::{
    AppMessage, BatchBoundary, InstrumentReset, PortRole, FLAG_SNAPSHOT, RESET_UPSTREAM_GAP,
};
use dz_edge_mbo::{
    Aggressor, CancelReason, ExecFlags, OrderAdd, OrderCancel, OrderExecute, OrderFlags,
    OrderReduce, ReduceFlags, Side, SnapshotBegin, SnapshotOrder,
};
use std::path::PathBuf;

fn golden(name: &str) -> Vec<u8> {
    let p = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../testdata/golden")
        .join(name);
    std::fs::read(&p).unwrap_or_else(|e| panic!("read {}: {e}", p.display()))
}

/// Values are distinct within each message so a transposed field pair cannot
/// pass, and they are the ones the manifest records.
pub fn canonical_order_add() -> OrderAdd {
    OrderAdd {
        instrument_id: 1,
        source_id: 2,
        side: Side::ASK,
        order_flags: OrderFlags::POST_ONLY | OrderFlags::STOP,
        per_instrument_seq: 4244,
        order_id: 5_000_000_001,
        enter_timestamp_ns: 1_700_000_000_000_000_006,
        price_raw: 10_000_000,
        qty_raw: 500,
    }
}

pub fn canonical_order_cancel() -> OrderCancel {
    OrderCancel {
        instrument_id: 1,
        source_id: 2,
        reason: CancelReason::SELF_TRADE,
        per_instrument_seq: 4245,
        order_id: 5_000_000_002,
        timestamp_ns: 1_700_000_000_000_000_007,
    }
}

pub fn canonical_order_execute() -> OrderExecute {
    OrderExecute {
        instrument_id: 1,
        source_id: 2,
        aggressor: Aggressor::BUY,
        exec_flags: ExecFlags::FULL_FILL | ExecFlags::SELF_MATCH,
        per_instrument_seq: 4246,
        order_id: 5_000_000_001,
        trade_id: 987_654_321,
        timestamp_ns: 1_700_000_000_000_000_008,
        exec_price_raw: 10_000_000,
        exec_qty_raw: 500,
    }
}

pub fn canonical_order_reduce() -> OrderReduce {
    OrderReduce {
        instrument_id: 1,
        source_id: 2,
        reduce_flags: ReduceFlags::POSITION_LOST,
        per_instrument_seq: 4247,
        order_id: 5_000_000_003,
        timestamp_ns: 1_700_000_000_000_000_013,
        new_qty_raw: 4_000,
    }
}

pub fn canonical_batch_boundary() -> BatchBoundary {
    BatchBoundary {
        batch_id: 123_456,
        batch_time_ns: 1_700_000_000_000_000_009,
    }
}

pub fn canonical_instrument_reset() -> InstrumentReset {
    InstrumentReset::anchored_at(
        1,
        RESET_UPSTREAM_GAP,
        918_273_700,
        1_700_000_000_000_000_010,
    )
}

pub fn canonical_snapshot_begin() -> SnapshotBegin {
    SnapshotBegin {
        instrument_id: 1,
        anchor_seq: 918_273_645,
        total_orders: 2,
        snapshot_id: 78,
        last_instrument_seq: 4243,
        timestamp_ns: 1_700_000_000_000_000_011,
    }
}

pub fn canonical_snapshot_order() -> SnapshotOrder {
    SnapshotOrder {
        snapshot_id: 78,
        order_id: 5_000_000_003,
        side: Side::BID,
        order_flags: OrderFlags::HIDDEN | OrderFlags::TWAP_CHILD,
        enter_timestamp_ns: 1_700_000_000_000_000_012,
        price_raw: 9_999_500,
        qty_raw: 12_500,
    }
}

/// The message as it appears **on the wire**, which for a snapshot-port message
/// is not what `encode_into` alone produces: the builder stamps `Flags` bit 0
/// at `push`, after `encode_into` has run.
fn on_the_wire<M: AppMessage>(message: &M) -> Vec<u8> {
    let mut buf = vec![0u8; M::SIZE];
    message.encode_into(&mut buf);
    buf[2..4].copy_from_slice(&flags_on_wire::<M>().to_le_bytes());
    buf
}

/// The `Flags` a message of this type carries once it is on the wire, which is
/// also what the manifest records as `flags_on_wire`.
fn flags_on_wire<M: AppMessage>() -> u16 {
    assert_eq!(
        M::PORT_ROLES.len(),
        1,
        "a vector for a message carried on several roles would need one per role"
    );
    if M::PORT_ROLES[0] == PortRole::Snapshot {
        FLAG_SNAPSHOT
    } else {
        0
    }
}

#[test]
fn the_encoder_reproduces_every_golden_vector() {
    assert_eq!(
        on_the_wire(&canonical_order_add()),
        golden("order-add-v3.bin")
    );
    assert_eq!(
        on_the_wire(&canonical_order_cancel()),
        golden("order-cancel-v3.bin")
    );
    assert_eq!(
        on_the_wire(&canonical_order_execute()),
        golden("order-execute-v3.bin")
    );
    assert_eq!(
        on_the_wire(&canonical_order_reduce()),
        golden("order-reduce-v3.bin")
    );
    assert_eq!(
        on_the_wire(&canonical_batch_boundary()),
        golden("batch-boundary-v3.bin")
    );
    assert_eq!(
        on_the_wire(&canonical_instrument_reset()),
        golden("instrument-reset-v3.bin")
    );
    assert_eq!(
        on_the_wire(&canonical_snapshot_begin()),
        golden("snapshot-begin-market-by-order-v3.bin")
    );
    assert_eq!(
        on_the_wire(&canonical_snapshot_order()),
        golden("snapshot-order-v3.bin")
    );
}

#[test]
fn the_decoder_reads_every_golden_vector_back() {
    // The other direction, because an encoder and a decoder that agree with
    // each other but not with the file would both pass the test above alone.
    assert_eq!(
        OrderAdd::decode(&golden("order-add-v3.bin")).expect("decodes"),
        canonical_order_add()
    );
    assert_eq!(
        OrderCancel::decode(&golden("order-cancel-v3.bin")).expect("decodes"),
        canonical_order_cancel()
    );
    assert_eq!(
        OrderExecute::decode(&golden("order-execute-v3.bin")).expect("decodes"),
        canonical_order_execute()
    );
    assert_eq!(
        OrderReduce::decode(&golden("order-reduce-v3.bin")).expect("decodes"),
        canonical_order_reduce()
    );
    assert_eq!(
        BatchBoundary::decode(&golden("batch-boundary-v3.bin")).expect("decodes"),
        canonical_batch_boundary()
    );
    assert_eq!(
        InstrumentReset::decode(&golden("instrument-reset-v3.bin")).expect("decodes"),
        canonical_instrument_reset()
    );
    assert_eq!(
        SnapshotBegin::decode(&golden("snapshot-begin-market-by-order-v3.bin")).expect("decodes"),
        canonical_snapshot_begin()
    );
    assert_eq!(
        SnapshotOrder::decode(&golden("snapshot-order-v3.bin")).expect("decodes"),
        canonical_snapshot_order()
    );
}

#[test]
fn every_canonical_value_is_one_the_push_accepts() {
    // A vector of a message the builder refuses would bind decoders to bytes no
    // publisher of this build can send.
    for defect in [
        canonical_order_add().defect(),
        canonical_order_cancel().defect(),
        canonical_order_execute().defect(),
        canonical_order_reduce().defect(),
        canonical_snapshot_order().defect(),
    ] {
        assert_eq!(defect, None);
    }
}

#[test]
fn every_snapshot_vector_carries_the_flag_its_port_requires() {
    // Asserted on the bytes rather than on the encoder: an implementation
    // reading these files has only the bytes.
    for name in [
        "snapshot-begin-market-by-order-v3.bin",
        "snapshot-order-v3.bin",
    ] {
        let buf = golden(name);
        assert_eq!(
            u16::from_le_bytes([buf[2], buf[3]]),
            FLAG_SNAPSHOT,
            "{name} must carry Flags bit 0"
        );
    }
    for name in [
        "order-add-v3.bin",
        "order-cancel-v3.bin",
        "order-execute-v3.bin",
        "order-reduce-v3.bin",
        "batch-boundary-v3.bin",
        "instrument-reset-v3.bin",
    ] {
        let buf = golden(name);
        assert_eq!(
            u16::from_le_bytes([buf[2], buf[3]]),
            0,
            "{name} travels the mktdata port and must not claim otherwise"
        );
    }
}

#[test]
fn every_golden_vector_is_exactly_its_messages_size() {
    assert_eq!(golden("order-add-v3.bin").len(), OrderAdd::SIZE);
    assert_eq!(golden("order-cancel-v3.bin").len(), OrderCancel::SIZE);
    assert_eq!(golden("order-execute-v3.bin").len(), OrderExecute::SIZE);
    assert_eq!(golden("order-reduce-v3.bin").len(), OrderReduce::SIZE);
    assert_eq!(golden("batch-boundary-v3.bin").len(), BatchBoundary::SIZE);
    assert_eq!(
        golden("instrument-reset-v3.bin").len(),
        InstrumentReset::SIZE
    );
    assert_eq!(
        golden("snapshot-begin-market-by-order-v3.bin").len(),
        SnapshotBegin::SIZE
    );
    assert_eq!(golden("snapshot-order-v3.bin").len(), SnapshotOrder::SIZE);
}

// ---------------------------------------------------------------------------
// The manifest, made load-bearing
// ---------------------------------------------------------------------------
//
// Each canonical value is turned into the rows the manifest names, and those
// rows are compared with the manifest's own `fields` block in both directions:
// a value the manifest states differently fails, and so does a field named on
// one side and not the other. A literal edited above stops reproducing the
// bytes and fails the cases there. Between the two, the only arrangement that
// passes is one where the manifest, the bytes and these values all say the
// same thing.

use dz_edge_core::SCHEMA_VERSION;
use serde_json::Value;

/// One vector's entry in `testdata/golden/manifest.json`. A missing entry
/// panics rather than passing quietly, and a `file` stated twice is refused
/// before anything is looked up, as the Go readers refuse it.
fn manifest_entry(file: &str) -> Value {
    let path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../testdata/golden/manifest.json");
    let text =
        std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
    let doc: Value = serde_json::from_str(&text).expect("manifest.json is JSON");
    let vectors = doc["vectors"]
        .as_array()
        .expect("manifest.json has a `vectors` array");
    let mut seen = std::collections::BTreeSet::new();
    for vector in vectors {
        let name = vector["file"]
            .as_str()
            .expect("a vector's `file` is a string");
        assert!(
            seen.insert(name),
            "manifest.json lists {name} twice: the first entry would answer for both and the \
             second binds nothing"
        );
    }
    vectors
        .iter()
        .find(|v| v["file"] == file)
        .unwrap_or_else(|| panic!("manifest.json carries no entry for {file}"))
        .clone()
}

/// Asserts that the manifest states exactly what this suite asserts about one
/// vector: the same header values, and the same `fields` block down to the set
/// of names.
fn manifest_states<M: AppMessage>(file: &str, rows: &[(&str, i64)]) {
    let entry = manifest_entry(file);
    assert_eq!(entry["size"].as_u64(), Some(M::SIZE as u64), "{file}: size");
    assert_eq!(
        entry["type_id"].as_str(),
        Some(format!("{:#04x}", M::TYPE_ID).as_str()),
        "{file}: type_id"
    );
    assert_eq!(
        entry["flags_on_wire"].as_u64(),
        Some(u64::from(flags_on_wire::<M>())),
        "{file}: flags_on_wire"
    );
    assert_eq!(
        entry["schema_version"].as_u64(),
        Some(u64::from(SCHEMA_VERSION)),
        "{file}: schema_version"
    );

    let fields = entry["fields"]
        .as_object()
        .unwrap_or_else(|| panic!("{file}: the manifest entry has no `fields` block"));
    for (name, want) in rows {
        let stated = fields.get(*name).unwrap_or_else(|| {
            panic!("{file}: the manifest states no `{name}`, which this suite asserts as {want}")
        });
        assert_eq!(
            stated.as_i64(),
            Some(*want),
            "{file}: fields.{name} is {stated}, but this suite asserts {want}"
        );
    }

    let mut asserted: Vec<&str> = rows.iter().map(|(n, _)| *n).collect();
    asserted.sort_unstable();
    let mut stated: Vec<&str> = fields.keys().map(String::as_str).collect();
    stated.sort_unstable();
    assert_eq!(
        stated, asserted,
        "{file}: the manifest's `fields` block and this suite's rows must name the same fields"
    );
}

/// Each message as the rows the manifest names for it. Built from the value
/// rather than restated, so the two cannot hold different numbers.
pub fn order_add_rows(m: &OrderAdd) -> Vec<(&'static str, i64)> {
    vec![
        ("instrument_id", i64::from(m.instrument_id)),
        ("source_id", i64::from(m.source_id)),
        ("side", i64::from(m.side.get())),
        ("order_flags", i64::from(m.order_flags.get())),
        ("per_instrument_seq", i64::from(m.per_instrument_seq)),
        ("order_id", m.order_id as i64),
        ("enter_timestamp_ns", m.enter_timestamp_ns as i64),
        ("price_raw", m.price_raw),
        ("qty_raw", m.qty_raw as i64),
    ]
}

pub fn order_cancel_rows(m: &OrderCancel) -> Vec<(&'static str, i64)> {
    vec![
        ("instrument_id", i64::from(m.instrument_id)),
        ("source_id", i64::from(m.source_id)),
        ("reason", i64::from(m.reason.get())),
        ("per_instrument_seq", i64::from(m.per_instrument_seq)),
        ("order_id", m.order_id as i64),
        ("timestamp_ns", m.timestamp_ns as i64),
    ]
}

pub fn order_execute_rows(m: &OrderExecute) -> Vec<(&'static str, i64)> {
    vec![
        ("instrument_id", i64::from(m.instrument_id)),
        ("source_id", i64::from(m.source_id)),
        ("aggressor", i64::from(m.aggressor.get())),
        ("exec_flags", i64::from(m.exec_flags.get())),
        ("per_instrument_seq", i64::from(m.per_instrument_seq)),
        ("order_id", m.order_id as i64),
        ("trade_id", m.trade_id as i64),
        ("timestamp_ns", m.timestamp_ns as i64),
        ("exec_price_raw", m.exec_price_raw),
        ("exec_qty_raw", m.exec_qty_raw as i64),
    ]
}

pub fn order_reduce_rows(m: &OrderReduce) -> Vec<(&'static str, i64)> {
    vec![
        ("instrument_id", i64::from(m.instrument_id)),
        ("source_id", i64::from(m.source_id)),
        ("reduce_flags", i64::from(m.reduce_flags.get())),
        ("per_instrument_seq", i64::from(m.per_instrument_seq)),
        ("order_id", m.order_id as i64),
        ("timestamp_ns", m.timestamp_ns as i64),
        ("new_qty_raw", m.new_qty_raw as i64),
    ]
}

pub fn batch_boundary_rows(m: &BatchBoundary) -> Vec<(&'static str, i64)> {
    vec![
        ("batch_id", i64::from(m.batch_id)),
        ("batch_time_ns", m.batch_time_ns as i64),
    ]
}

pub fn instrument_reset_rows(m: &InstrumentReset) -> Vec<(&'static str, i64)> {
    vec![
        ("instrument_id", i64::from(m.instrument_id)),
        ("reason", i64::from(m.reason)),
        ("new_anchor_seq", m.new_anchor_seq as i64),
        ("timestamp_ns", m.timestamp_ns as i64),
    ]
}

pub fn snapshot_begin_rows(m: &SnapshotBegin) -> Vec<(&'static str, i64)> {
    vec![
        ("instrument_id", i64::from(m.instrument_id)),
        ("anchor_seq", m.anchor_seq as i64),
        ("total_orders", i64::from(m.total_orders)),
        ("snapshot_id", i64::from(m.snapshot_id)),
        ("last_instrument_seq", i64::from(m.last_instrument_seq)),
        ("timestamp_ns", m.timestamp_ns as i64),
    ]
}

pub fn snapshot_order_rows(m: &SnapshotOrder) -> Vec<(&'static str, i64)> {
    vec![
        ("snapshot_id", i64::from(m.snapshot_id)),
        ("order_id", m.order_id as i64),
        ("side", i64::from(m.side.get())),
        ("order_flags", i64::from(m.order_flags.get())),
        ("enter_timestamp_ns", m.enter_timestamp_ns as i64),
        ("price_raw", m.price_raw),
        ("qty_raw", m.qty_raw as i64),
    ]
}

#[test]
fn the_manifest_states_every_canonical_value() {
    manifest_states::<OrderAdd>("order-add-v3.bin", &order_add_rows(&canonical_order_add()));
    manifest_states::<OrderCancel>(
        "order-cancel-v3.bin",
        &order_cancel_rows(&canonical_order_cancel()),
    );
    manifest_states::<OrderExecute>(
        "order-execute-v3.bin",
        &order_execute_rows(&canonical_order_execute()),
    );
    manifest_states::<OrderReduce>(
        "order-reduce-v3.bin",
        &order_reduce_rows(&canonical_order_reduce()),
    );
    manifest_states::<BatchBoundary>(
        "batch-boundary-v3.bin",
        &batch_boundary_rows(&canonical_batch_boundary()),
    );
    manifest_states::<InstrumentReset>(
        "instrument-reset-v3.bin",
        &instrument_reset_rows(&canonical_instrument_reset()),
    );
    manifest_states::<SnapshotBegin>(
        "snapshot-begin-market-by-order-v3.bin",
        &snapshot_begin_rows(&canonical_snapshot_begin()),
    );
    manifest_states::<SnapshotOrder>(
        "snapshot-order-v3.bin",
        &snapshot_order_rows(&canonical_snapshot_order()),
    );
}

#[test]
fn the_execution_joins_the_trade_vector() {
    // The three describe one trade and one of its fills: the same join key and
    // engine as trade-v3.bin, read from those bytes rather than restated.
    let trade = golden("trade-v3.bin");
    let execute = canonical_order_execute();
    let u64_at = |at: usize| u64::from_le_bytes(trade[at..at + 8].try_into().expect("8 bytes"));
    assert_eq!(execute.trade_id, u64_at(36), "trade-v3.bin's Trade ID");
    assert_eq!(
        execute.instrument_id,
        u32::from_le_bytes(trade[4..8].try_into().expect("4 bytes")),
        "trade-v3.bin's Instrument ID"
    );
    assert_eq!(
        execute.source_id,
        u16::from_le_bytes([trade[8], trade[9]]),
        "trade-v3.bin's Source ID"
    );
    assert_eq!(
        execute.aggressor.get(),
        trade[10],
        "trade-v3.bin's Aggressor Side: a fill states the aggressor of the trade it is part of"
    );
    let add = canonical_order_add();
    assert_eq!(execute.order_id, add.order_id);
    // The aggressor takes liquidity from the other side of the book: a buyer
    // hits an ask and a seller hits a bid.
    let side_hit = match execute.aggressor {
        Aggressor::BUY => Side::ASK,
        Aggressor::SELL => Side::BID,
        other => panic!("the canonical execution names an aggressor: {other:?}"),
    };
    assert_eq!(
        add.side, side_hit,
        "order-add-v3.bin's order rests on the side the aggressor hits"
    );
    // A fill trades at the resting order's price, and this trade is that one
    // fill, so all three state one price.
    let i64_at = |at: usize| i64::from_le_bytes(trade[at..at + 8].try_into().expect("8 bytes"));
    assert_eq!(
        execute.exec_price_raw, add.price_raw,
        "the fill's price is the resting order's"
    );
    assert_eq!(
        execute.exec_price_raw,
        i64_at(20),
        "trade-v3.bin's Trade Price"
    );
    assert_eq!(
        execute.exec_qty_raw,
        u64_at(28),
        "trade-v3.bin's Trade Quantity: the trade is this one fill"
    );
    // Full-fill says the order leaves the book, which is true exactly when the
    // fill took all of what the add rested.
    assert_eq!(
        execute.exec_flags.contains(ExecFlags::FULL_FILL),
        execute.exec_qty_raw == add.qty_raw,
        "Exec Flags full-fill must agree with the fill taking the whole order"
    );
}

#[test]
fn the_reduction_joins_the_snapshot_order_vector() {
    // It decreases the bid the snapshot rests, which is still resting: the
    // execution took the ask, and the cancel named another order.
    let order = canonical_snapshot_order();
    let reduce = canonical_order_reduce();
    assert_eq!(reduce.order_id, order.order_id);
    assert_ne!(reduce.order_id, canonical_order_add().order_id);
    assert_ne!(reduce.order_id, canonical_order_cancel().order_id);
    assert_eq!(
        reduce.instrument_id,
        canonical_snapshot_begin().instrument_id
    );
    // A decrease, to more than zero: the two rules a reduction keeps.
    assert!(
        reduce.new_qty_raw > 0 && reduce.new_qty_raw < order.qty_raw,
        "New Quantity must be above zero and below what the order rests"
    );
    // The next delta of the instrument after the execution.
    assert_eq!(
        reduce.per_instrument_seq,
        canonical_order_execute().per_instrument_seq + 1
    );
    // Both values of the one named bit are claims; the vector states the one
    // that moves the order, so a decoder that drops the bit fails here.
    assert!(reduce.reduce_flags.contains(ReduceFlags::POSITION_LOST));
}
