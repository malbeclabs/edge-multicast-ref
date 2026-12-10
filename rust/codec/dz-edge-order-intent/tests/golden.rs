//! Golden vectors: the contract another implementation of this feed is held
//! to.
//!
//! These bytes are the specification's meaning made concrete. They were
//! written field by field from the specification's tables by
//! `generate_golden.rs`, which never calls an encoder, so the encoder here is
//! held to bytes it did not produce. **No Go parser for this feed exists**, so
//! Rust is the one language that reads them; `go/marketbyprice-parser` names
//! each in `goldenVectorsReadElsewhere` so the corpus stays wholly accounted
//! for. A change here is a wire change and must be justified against
//! edge-feed-spec, never adjusted to match code that started failing.
//!
//! Every file takes the feed's name as a prefix, because two messages share a
//! name across feeds: `order-cancel-v3.bin` is market-by-order's `0x11`.
//!
//! Two files per message that has conditional fields: one with every
//! conditional field present, and one with every one absent, so a reader is
//! held to the absent encoding as well as to the layout.

use dz_edge_core::AppMessage;
use dz_edge_order_intent::{
    EventFlags, Grouping, ModifyTarget, OrderCancel, OrderCancelByClientId, OrderModify, OrderNew,
    OrderType, ScheduleCancel, Side, TimeInForce, TriggerRole, NO_INSTRUMENT,
};
use std::path::PathBuf;

fn golden(name: &str) -> Vec<u8> {
    let p = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../testdata/golden")
        .join(name);
    std::fs::read(&p).unwrap_or_else(|e| panic!("read {}: {e}", p.display()))
}

// ---------------------------------------------------------------------------
// The canonical values
// ---------------------------------------------------------------------------
//
// Every file shares `source_id`, `action_tag`, `nonce` and
// `source_timestamp_ns`, and the four byte arrays where they are present.
// Values are distinct within each message so a transposed field pair cannot
// pass, and they are the ones the manifest records.

const SOURCE_ID: u16 = 2;
const ACTION_TAG: u64 = 0x1122_3344_5566_7788;
const NONCE: u64 = 1_700_000_000_123;
const SOURCE_TIMESTAMP_NS: u64 = 1_700_000_000_000_000_021;

/// `0x2122…34`.
pub fn signer() -> [u8; 20] {
    core::array::from_fn(|i| 0x21 + i as u8)
}

/// `0x4142…54`.
pub fn vault() -> [u8; 20] {
    core::array::from_fn(|i| 0x41 + i as u8)
}

/// `0x6162…70`.
pub fn client_order_id() -> [u8; 16] {
    core::array::from_fn(|i| 0x61 + i as u8)
}

/// `0x7172…80`.
pub fn new_client_order_id() -> [u8; 16] {
    core::array::from_fn(|i| 0x71 + i as u8)
}

/// Every conditional field present: a trigger-limit take-profit, reduce-only,
/// with a client order ID, a signer and a vault.
pub fn canonical_order_new() -> OrderNew {
    OrderNew {
        instrument_id: 1,
        source_id: SOURCE_ID,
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
        action_tag: ACTION_TAG,
        nonce: NONCE,
        source_timestamp_ns: SOURCE_TIMESTAMP_NS,
        price_raw: 10_000_500,
        trigger_price_raw: 10_001_000,
        qty_raw: 7250,
        client_order_id: client_order_id(),
        signer: signer(),
        vault: vault(),
    }
}

/// Every conditional field absent: a limit order, no client order ID, signer
/// unverified, no vault, trigger price 0; and a fallback action tag.
pub fn canonical_order_new_absent() -> OrderNew {
    OrderNew {
        instrument_id: 1,
        source_id: SOURCE_ID,
        side: Side::BID,
        order_type: OrderType::LIMIT,
        tif: TimeInForce::IOC,
        event_flags: EventFlags::SIGNER_UNVERIFIED | EventFlags::FALLBACK_ACTION_TAG,
        batch_index: 0,
        batch_count: 1,
        grouping: Grouping::NA,
        action_tag: ACTION_TAG,
        nonce: NONCE,
        source_timestamp_ns: SOURCE_TIMESTAMP_NS,
        price_raw: 9_999_500,
        trigger_price_raw: 0,
        qty_raw: 1250,
        client_order_id: [0; 16],
        signer: [0; 20],
        vault: [0; 20],
    }
}

/// A signer and a vault.
pub fn canonical_order_cancel() -> OrderCancel {
    OrderCancel {
        instrument_id: 1,
        source_id: SOURCE_ID,
        event_flags: EventFlags::VAULT_PRESENT,
        batch_index: 1,
        batch_count: 3,
        action_tag: ACTION_TAG,
        nonce: NONCE,
        source_timestamp_ns: SOURCE_TIMESTAMP_NS,
        order_id: 5_000_000_001,
        signer: signer(),
        vault: vault(),
    }
}

/// Signer unverified, no vault.
pub fn canonical_order_cancel_by_client_id() -> OrderCancelByClientId {
    OrderCancelByClientId {
        instrument_id: 1,
        source_id: SOURCE_ID,
        event_flags: EventFlags::SIGNER_UNVERIFIED,
        batch_index: 0,
        batch_count: 2,
        action_tag: ACTION_TAG,
        nonce: NONCE,
        source_timestamp_ns: SOURCE_TIMESTAMP_NS,
        client_order_id: client_order_id(),
        signer: [0; 20],
        vault: [0; 20],
    }
}

/// Every conditional field present: targeted by client order ID, a new
/// client order ID, a trigger-market stop-loss with no price, reduce-only, a
/// signer and a vault.
pub fn canonical_order_modify() -> OrderModify {
    OrderModify {
        instrument_id: 1,
        source_id: SOURCE_ID,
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
        action_tag: ACTION_TAG,
        nonce: NONCE,
        source_timestamp_ns: SOURCE_TIMESTAMP_NS,
        target_order_id: 0,
        target_client_order_id: client_order_id(),
        price_raw: 0,
        trigger_price_raw: 9_990_000,
        qty_raw: 3000,
        new_client_order_id: new_client_order_id(),
        signer: signer(),
        vault: vault(),
    }
}

/// Targeted by order ID, a limit order, every conditional field absent.
pub fn canonical_order_modify_absent() -> OrderModify {
    OrderModify {
        instrument_id: 1,
        source_id: SOURCE_ID,
        side: Side::ASK,
        order_type: OrderType::LIMIT,
        tif: TimeInForce::GTC,
        event_flags: EventFlags::SIGNER_UNVERIFIED,
        batch_index: 0,
        batch_count: 1,
        grouping: Grouping::NA,
        action_tag: ACTION_TAG,
        nonce: NONCE,
        source_timestamp_ns: SOURCE_TIMESTAMP_NS,
        target_order_id: 5_000_000_001,
        target_client_order_id: [0; 16],
        price_raw: 10_002_000,
        trigger_price_raw: 0,
        qty_raw: 500,
        new_client_order_id: [0; 16],
        signer: [0; 20],
        vault: [0; 20],
    }
}

/// The switch set, account-wide, with a signer and a vault.
pub fn canonical_schedule_cancel() -> ScheduleCancel {
    ScheduleCancel {
        instrument_id: NO_INSTRUMENT,
        source_id: SOURCE_ID,
        event_flags: EventFlags::VAULT_PRESENT,
        batch_index: 0,
        batch_count: 1,
        action_tag: ACTION_TAG,
        nonce: NONCE,
        source_timestamp_ns: SOURCE_TIMESTAMP_NS,
        trigger_time_ms: 1_700_000_060_000,
        signer: signer(),
        vault: vault(),
    }
}

/// The switch cleared, signer unverified, with a fallback action tag.
pub fn canonical_schedule_cancel_clear() -> ScheduleCancel {
    ScheduleCancel {
        instrument_id: NO_INSTRUMENT,
        source_id: SOURCE_ID,
        event_flags: EventFlags::SIGNER_UNVERIFIED | EventFlags::FALLBACK_ACTION_TAG,
        batch_index: 0,
        batch_count: 1,
        action_tag: ACTION_TAG,
        nonce: NONCE,
        source_timestamp_ns: SOURCE_TIMESTAMP_NS,
        trigger_time_ms: ScheduleCancel::CLEAR,
        signer: [0; 20],
        vault: [0; 20],
    }
}

/// The message as it appears on the wire. Every message of this feed travels
/// mktdata, and `Flags` is always 0 on this feed, so this is what
/// `encode_into` produces; the check is kept so a message given another role
/// cannot slip through.
fn on_the_wire<M: AppMessage>(message: &M) -> Vec<u8> {
    assert_eq!(
        M::PORT_ROLES,
        &[dz_edge_core::PortRole::Mktdata],
        "every vector of this feed travels mktdata"
    );
    let mut buf = vec![0u8; M::SIZE];
    message.encode_into(&mut buf);
    buf
}

/// The eight files, with the size of the message each holds.
const FILES: [(&str, usize); 8] = [
    ("order-intent-order-new-v3.bin", 124),
    ("order-intent-order-new-absent-v3.bin", 124),
    ("order-intent-order-cancel-v3.bin", 88),
    ("order-intent-order-cancel-by-client-id-v3.bin", 96),
    ("order-intent-order-modify-v3.bin", 148),
    ("order-intent-order-modify-absent-v3.bin", 148),
    ("order-intent-schedule-cancel-v3.bin", 88),
    ("order-intent-schedule-cancel-clear-v3.bin", 88),
];

#[test]
fn the_encoder_reproduces_every_golden_vector() {
    assert_eq!(
        on_the_wire(&canonical_order_new()),
        golden("order-intent-order-new-v3.bin")
    );
    assert_eq!(
        on_the_wire(&canonical_order_new_absent()),
        golden("order-intent-order-new-absent-v3.bin")
    );
    assert_eq!(
        on_the_wire(&canonical_order_cancel()),
        golden("order-intent-order-cancel-v3.bin")
    );
    assert_eq!(
        on_the_wire(&canonical_order_cancel_by_client_id()),
        golden("order-intent-order-cancel-by-client-id-v3.bin")
    );
    assert_eq!(
        on_the_wire(&canonical_order_modify()),
        golden("order-intent-order-modify-v3.bin")
    );
    assert_eq!(
        on_the_wire(&canonical_order_modify_absent()),
        golden("order-intent-order-modify-absent-v3.bin")
    );
    assert_eq!(
        on_the_wire(&canonical_schedule_cancel()),
        golden("order-intent-schedule-cancel-v3.bin")
    );
    assert_eq!(
        on_the_wire(&canonical_schedule_cancel_clear()),
        golden("order-intent-schedule-cancel-clear-v3.bin")
    );
}

#[test]
fn the_decoder_and_accessors_read_every_golden_vector() {
    // The other direction, because an encoder and a decoder that agree with
    // each other but not with the file would both pass the test above alone.
    let new = OrderNew::decode(&golden("order-intent-order-new-v3.bin")).expect("decodes");
    assert_eq!(new, canonical_order_new());
    let new_absent =
        OrderNew::decode(&golden("order-intent-order-new-absent-v3.bin")).expect("decodes");
    assert_eq!(new_absent, canonical_order_new_absent());
    let cancel = OrderCancel::decode(&golden("order-intent-order-cancel-v3.bin")).expect("decodes");
    assert_eq!(cancel, canonical_order_cancel());
    let by_client_id =
        OrderCancelByClientId::decode(&golden("order-intent-order-cancel-by-client-id-v3.bin"))
            .expect("decodes");
    assert_eq!(by_client_id, canonical_order_cancel_by_client_id());
    let modify = OrderModify::decode(&golden("order-intent-order-modify-v3.bin")).expect("decodes");
    assert_eq!(modify, canonical_order_modify());
    let modify_absent =
        OrderModify::decode(&golden("order-intent-order-modify-absent-v3.bin")).expect("decodes");
    assert_eq!(modify_absent, canonical_order_modify_absent());
    let schedule =
        ScheduleCancel::decode(&golden("order-intent-schedule-cancel-v3.bin")).expect("decodes");
    assert_eq!(schedule, canonical_schedule_cancel());
    let clear = ScheduleCancel::decode(&golden("order-intent-schedule-cancel-clear-v3.bin"))
        .expect("decodes");
    assert_eq!(clear, canonical_schedule_cancel_clear());

    // And a subscriber reads each present field as present...
    assert_eq!(new.signer(), Some(signer()));
    assert_eq!(new.vault(), Some(vault()));
    assert_eq!(new.client_order_id(), Some(client_order_id()));
    assert_eq!(new.trigger_price_raw(), Some(10_001_000));
    assert_eq!(new.trigger_role(), TriggerRole::TakeProfit);
    assert_eq!(cancel.signer(), Some(signer()));
    assert_eq!(cancel.vault(), Some(vault()));
    assert_eq!(
        modify.target(),
        ModifyTarget::ClientOrderId(client_order_id())
    );
    assert_eq!(modify.new_client_order_id(), Some(new_client_order_id()));
    assert_eq!(modify.trigger_price_raw(), Some(9_990_000));
    assert_eq!(modify.trigger_role(), TriggerRole::StopLoss);
    assert_eq!(
        schedule.fires_at_ms().map(core::num::NonZeroU64::get),
        Some(1_700_000_060_000)
    );

    // ...and each absent one as absent, from the bytes alone.
    assert_eq!(new_absent.signer(), None);
    assert_eq!(new_absent.vault(), None);
    assert_eq!(new_absent.client_order_id(), None);
    assert_eq!(new_absent.trigger_price_raw(), None);
    assert_eq!(new_absent.trigger_role(), TriggerRole::Unspecified);
    assert_eq!(by_client_id.signer(), None);
    assert_eq!(by_client_id.vault(), None);
    assert_eq!(modify_absent.target(), ModifyTarget::OrderId(5_000_000_001));
    assert_eq!(modify_absent.signer(), None);
    assert_eq!(modify_absent.vault(), None);
    assert_eq!(modify_absent.new_client_order_id(), None);
    assert_eq!(modify_absent.trigger_price_raw(), None);
    assert_eq!(clear.fires_at_ms(), None);
    assert_eq!(clear.signer(), None);
    assert_eq!(clear.vault(), None);
}

#[test]
fn every_canonical_value_is_one_the_push_accepts() {
    // A vector of a message the builder refuses would bind decoders to bytes no
    // publisher of this build can send.
    for defect in [
        canonical_order_new().defect(),
        canonical_order_new_absent().defect(),
        canonical_order_cancel().defect(),
        canonical_order_cancel_by_client_id().defect(),
        canonical_order_modify().defect(),
        canonical_order_modify_absent().defect(),
        canonical_schedule_cancel().defect(),
        canonical_schedule_cancel_clear().defect(),
    ] {
        assert_eq!(defect, None);
    }
}

#[test]
fn every_golden_vector_is_its_messages_size_with_flags_zero() {
    // Asserted on the bytes rather than on the encoder: an implementation
    // reading these files has only the bytes.
    for (name, size) in FILES {
        let buf = golden(name);
        assert_eq!(buf.len(), size, "{name}: length");
        assert_eq!(usize::from(buf[1]), size, "{name}: Length at offset 1");
        assert_eq!(
            u16::from_le_bytes([buf[2], buf[3]]),
            0,
            "{name}: Flags is always 0 on this feed"
        );
    }
    assert_eq!(OrderNew::SIZE, 124);
    assert_eq!(OrderCancel::SIZE, 88);
    assert_eq!(OrderCancelByClientId::SIZE, 96);
    assert_eq!(OrderModify::SIZE, 148);
    assert_eq!(ScheduleCancel::SIZE, 88);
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

/// A byte array as the manifest states it: `0x` and lowercase hex, since the
/// manifest's fields hold integers or strings and raw bytes are neither. The
/// same form as `liquidated_user`, compared as text.
fn hex(bytes: &[u8]) -> String {
    let mut out = String::from("0x");
    for b in bytes {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

/// Asserts that the manifest states exactly what this suite asserts about one
/// vector: the feed, the specification revision, the same header values, and
/// the same `fields` block down to the set of names.
fn manifest_states<M: AppMessage>(file: &str, rows: &[(&str, i64)], text: &[(&str, String)]) {
    let entry = manifest_entry(file);
    assert_eq!(entry["feed"].as_str(), Some("order-intent"), "{file}: feed");
    let revision = entry["spec_revision"].as_str().unwrap_or_default();
    assert!(
        revision.contains("edge-feed-spec 79b2ed8") && revision.contains("order-intent 3.2.0"),
        "{file}: spec_revision {revision:?} names edge-feed-spec 79b2ed8 and order-intent 3.2.0"
    );
    assert_eq!(entry["size"].as_u64(), Some(M::SIZE as u64), "{file}: size");
    assert_eq!(
        entry["type_id"].as_str(),
        Some(format!("{:#04x}", M::TYPE_ID).as_str()),
        "{file}: type_id"
    );
    assert_eq!(
        entry["flags_on_wire"].as_u64(),
        Some(0),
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
    for (name, want) in text {
        let stated = fields.get(*name).unwrap_or_else(|| {
            panic!("{file}: the manifest states no `{name}`, which this suite asserts as {want}")
        });
        assert_eq!(
            stated.as_str(),
            Some(want.as_str()),
            "{file}: fields.{name} is {stated}, but this suite asserts {want}"
        );
    }

    let mut asserted: Vec<&str> = rows
        .iter()
        .map(|(n, _)| *n)
        .chain(text.iter().map(|(n, _)| *n))
        .collect();
    asserted.sort_unstable();
    let mut stated: Vec<&str> = fields.keys().map(String::as_str).collect();
    stated.sort_unstable();
    assert_eq!(
        stated, asserted,
        "{file}: the manifest's `fields` block and this suite's rows must name the same fields"
    );
}

/// A vector's integer rows and its byte arrays as hex text, by the manifest's
/// names.
pub type Rows = (Vec<(&'static str, i64)>, Vec<(&'static str, String)>);

/// Each message as the rows the manifest names for it. Built from the value
/// rather than restated, so the two cannot hold different numbers. Every byte
/// array is stated, absent ones as zeros, because the bytes on the wire are.
pub fn order_new_rows(m: &OrderNew) -> Rows {
    (
        vec![
            ("instrument_id", i64::from(m.instrument_id)),
            ("source_id", i64::from(m.source_id)),
            ("side", i64::from(m.side.get())),
            ("order_type", i64::from(m.order_type.get())),
            ("tif", i64::from(m.tif.get())),
            ("event_flags", i64::from(m.event_flags.get())),
            ("batch_index", i64::from(m.batch_index)),
            ("batch_count", i64::from(m.batch_count)),
            ("grouping", i64::from(m.grouping.get())),
            ("action_tag", m.action_tag as i64),
            ("nonce", m.nonce as i64),
            ("source_timestamp_ns", m.source_timestamp_ns as i64),
            ("price_raw", m.price_raw),
            ("trigger_price_raw", m.trigger_price_raw),
            ("qty_raw", m.qty_raw as i64),
        ],
        vec![
            ("client_order_id", hex(&m.client_order_id)),
            ("signer", hex(&m.signer)),
            ("vault", hex(&m.vault)),
        ],
    )
}

pub fn order_cancel_rows(m: &OrderCancel) -> Rows {
    (
        vec![
            ("instrument_id", i64::from(m.instrument_id)),
            ("source_id", i64::from(m.source_id)),
            ("event_flags", i64::from(m.event_flags.get())),
            ("batch_index", i64::from(m.batch_index)),
            ("batch_count", i64::from(m.batch_count)),
            ("action_tag", m.action_tag as i64),
            ("nonce", m.nonce as i64),
            ("source_timestamp_ns", m.source_timestamp_ns as i64),
            ("order_id", m.order_id as i64),
        ],
        vec![("signer", hex(&m.signer)), ("vault", hex(&m.vault))],
    )
}

pub fn order_cancel_by_client_id_rows(m: &OrderCancelByClientId) -> Rows {
    (
        vec![
            ("instrument_id", i64::from(m.instrument_id)),
            ("source_id", i64::from(m.source_id)),
            ("event_flags", i64::from(m.event_flags.get())),
            ("batch_index", i64::from(m.batch_index)),
            ("batch_count", i64::from(m.batch_count)),
            ("action_tag", m.action_tag as i64),
            ("nonce", m.nonce as i64),
            ("source_timestamp_ns", m.source_timestamp_ns as i64),
        ],
        vec![
            ("client_order_id", hex(&m.client_order_id)),
            ("signer", hex(&m.signer)),
            ("vault", hex(&m.vault)),
        ],
    )
}

pub fn order_modify_rows(m: &OrderModify) -> Rows {
    (
        vec![
            ("instrument_id", i64::from(m.instrument_id)),
            ("source_id", i64::from(m.source_id)),
            ("side", i64::from(m.side.get())),
            ("order_type", i64::from(m.order_type.get())),
            ("tif", i64::from(m.tif.get())),
            ("event_flags", i64::from(m.event_flags.get())),
            ("batch_index", i64::from(m.batch_index)),
            ("batch_count", i64::from(m.batch_count)),
            ("grouping", i64::from(m.grouping.get())),
            ("action_tag", m.action_tag as i64),
            ("nonce", m.nonce as i64),
            ("source_timestamp_ns", m.source_timestamp_ns as i64),
            ("target_order_id", m.target_order_id as i64),
            ("price_raw", m.price_raw),
            ("trigger_price_raw", m.trigger_price_raw),
            ("qty_raw", m.qty_raw as i64),
        ],
        vec![
            ("target_client_order_id", hex(&m.target_client_order_id)),
            ("new_client_order_id", hex(&m.new_client_order_id)),
            ("signer", hex(&m.signer)),
            ("vault", hex(&m.vault)),
        ],
    )
}

pub fn schedule_cancel_rows(m: &ScheduleCancel) -> Rows {
    (
        vec![
            ("instrument_id", i64::from(m.instrument_id)),
            ("source_id", i64::from(m.source_id)),
            ("event_flags", i64::from(m.event_flags.get())),
            ("batch_index", i64::from(m.batch_index)),
            ("batch_count", i64::from(m.batch_count)),
            ("action_tag", m.action_tag as i64),
            ("nonce", m.nonce as i64),
            ("source_timestamp_ns", m.source_timestamp_ns as i64),
            ("trigger_time_ms", m.trigger_time_ms as i64),
        ],
        vec![("signer", hex(&m.signer)), ("vault", hex(&m.vault))],
    )
}

#[test]
fn the_manifest_states_every_canonical_value() {
    let (rows, text) = order_new_rows(&canonical_order_new());
    manifest_states::<OrderNew>("order-intent-order-new-v3.bin", &rows, &text);
    let (rows, text) = order_new_rows(&canonical_order_new_absent());
    manifest_states::<OrderNew>("order-intent-order-new-absent-v3.bin", &rows, &text);
    let (rows, text) = order_cancel_rows(&canonical_order_cancel());
    manifest_states::<OrderCancel>("order-intent-order-cancel-v3.bin", &rows, &text);
    let (rows, text) = order_cancel_by_client_id_rows(&canonical_order_cancel_by_client_id());
    manifest_states::<OrderCancelByClientId>(
        "order-intent-order-cancel-by-client-id-v3.bin",
        &rows,
        &text,
    );
    let (rows, text) = order_modify_rows(&canonical_order_modify());
    manifest_states::<OrderModify>("order-intent-order-modify-v3.bin", &rows, &text);
    let (rows, text) = order_modify_rows(&canonical_order_modify_absent());
    manifest_states::<OrderModify>("order-intent-order-modify-absent-v3.bin", &rows, &text);
    let (rows, text) = schedule_cancel_rows(&canonical_schedule_cancel());
    manifest_states::<ScheduleCancel>("order-intent-schedule-cancel-v3.bin", &rows, &text);
    let (rows, text) = schedule_cancel_rows(&canonical_schedule_cancel_clear());
    manifest_states::<ScheduleCancel>("order-intent-schedule-cancel-clear-v3.bin", &rows, &text);
}
