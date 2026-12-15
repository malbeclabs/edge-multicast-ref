//! The lowering against the cross-language golden vectors.
//!
//! `testdata/golden/` is the specification's meaning made concrete: every
//! implementation in every language must reproduce those bytes. Until now they
//! bound the *codec* — a hand-written wire struct in, the canonical bytes out.
//! This file binds the **interface**: a normalized event as a venue states it,
//! plus the instrument's exponents, in — and the same canonical bytes out.
//!
//! That is a stronger statement than a vector of its own would be. A vector
//! this crate generated would say the lowering agrees with itself; reproducing
//! the vector another language already reproduces says the lowering agrees with
//! the wire.
//!
//! Both directions are asserted for each message: the lowering encodes to the
//! committed bytes, and the codec's own decoder reads those bytes back to the
//! same values. A change here is a wire change and must be justified against
//! the specification, never adjusted to match code that started failing.

use std::path::PathBuf;

use dz_adapter_core::{
    Aggressor, LiquidatedSide, Liquidation, LiquidationMethod, Scalar, SideUpdate, TradeFlags,
};
use dz_edge_core::AppMessage;
use dz_edge_tob::{Quote, Trade};
use dz_publisher_lowering::{Instrument, InstrumentTable, Lowering, SourceId};

/// The vectors' `Source ID`. `2` in every one of them, and an assigned
/// production id, so the checked type admits it.
const SOURCE_ID: u16 = 2;

/// The vectors' `Instrument ID`, which every `lowered_from` block in the
/// manifest records as the instrument the event was stated about.
const INSTRUMENT_ID: u32 = 1;

/// The exponents that make the vectors' raw integers the decimals a venue would
/// have quoted. Transcribed by reading the vector, not by running the code:
/// `bid_price = 9_999_500` at `-4` is `999.95`, and `bid_qty = 12_500` at `-2`
/// is `125.00`.
const PRICE_EXPONENT: i8 = -4;
const QTY_EXPONENT: i8 = -2;

fn golden(name: &str) -> Vec<u8> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../testdata/golden")
        .join(name);
    std::fs::read(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()))
}

fn table() -> InstrumentTable {
    let mut instruments = InstrumentTable::new();
    instruments.admit(Instrument {
        instrument_id: INSTRUMENT_ID,
        source_id: source_id(),
        price_exponent: PRICE_EXPONENT,
        qty_exponent: QTY_EXPONENT,
        quoted_per_contract: None,
    });
    instruments
}

fn source_id() -> SourceId {
    SourceId::new(SOURCE_ID).expect("2 is an assigned production id")
}

#[test]
fn a_normalized_quote_lowers_to_the_canonical_quote_vector() {
    // The vector's `update_flags` is `0x03` — both sides updated — so both
    // sides of the event are present. The two source counts are `3` and `4`,
    // which is a venue that states them; the asymmetry is deliberate in the
    // vector so a transposed pair cannot pass, and it survives the lowering.
    let instruments = table();
    let lowering = Lowering::new();

    let quote = lowering
        .lower_quote(
            &instruments,
            dz_adapter_core::InstrumentRef::from_admission(0),
            1_700_000_000_000_000_000,
            SideUpdate::Present {
                px: Scalar::text("999.95"),
                qty: Scalar::text("125.00"),
                source_count: Some(3),
            },
            SideUpdate::Present {
                px: Scalar::text("1000.05"),
                qty: Scalar::text("72.50"),
                source_count: Some(4),
            },
            None,
        )
        .expect("the vector's values are exact at these exponents");

    let mut bytes = [0u8; Quote::SIZE];
    quote.encode_into(&mut bytes);
    assert_eq!(
        bytes.as_slice(),
        golden("quote-v3.bin").as_slice(),
        "the lowering no longer reproduces the cross-language vector"
    );

    // And the other direction: the codec reads those bytes back to what the
    // lowering produced, so the vector binds both halves rather than one.
    assert_eq!(
        Quote::decode(&bytes).expect("the canonical bytes decode"),
        quote
    );
}

#[test]
fn a_normalized_trade_lowers_to_the_canonical_trade_vector() {
    // `aggressor_side = 1` is the buy value and `trade_flags = 2` is the sweep
    // bit alone, which is the one qualifier this vector sets.
    let instruments = table();
    let lowering = Lowering::new();

    let trade = lowering
        .lower_trade(
            &instruments,
            dz_adapter_core::InstrumentRef::from_admission(0),
            1_700_000_000_000_000_001,
            Scalar::text("1000.00"),
            Scalar::text("5.00"),
            Aggressor::Buy,
            Some(987_654_321),
            Some(Scalar::text("10000.00")),
            TradeFlags {
                sweep: true,
                ..TradeFlags::NONE
            },
        )
        .expect("the vector's values are exact at these exponents");

    let mut bytes = [0u8; Trade::SIZE];
    trade.encode_into(&mut bytes);
    assert_eq!(
        bytes.as_slice(),
        golden("trade-v3.bin").as_slice(),
        "the lowering no longer reproduces the cross-language vector"
    );
    assert_eq!(
        Trade::decode(&bytes).expect("the canonical bytes decode"),
        trade
    );
}

#[test]
fn a_normalized_liquidation_lowers_to_the_canonical_liquidation_vector() {
    // `liquidation-v3.bin` annotates `trade-v3.bin`, so the trade is lowered
    // first, from the event the trade vector's own case states, and the
    // liquidation from it. Its flags are 3, short liquidated and ADL; its
    // method 1 is backstop; its mark price 10_000_250 at -4 is 1000.025.
    let instruments = table();
    let lowering = Lowering::new();
    let handle = dz_adapter_core::InstrumentRef::from_admission(0);

    let trade = lowering
        .lower_trade(
            &instruments,
            handle,
            1_700_000_000_000_000_001,
            Scalar::text("1000.00"),
            Scalar::text("5.00"),
            Aggressor::Buy,
            Some(987_654_321),
            Some(Scalar::text("10000.00")),
            TradeFlags {
                sweep: true,
                ..TradeFlags::NONE
            },
        )
        .expect("the vector's values are exact at these exponents");
    let mut user = [0u8; 20];
    for (i, b) in user.iter_mut().enumerate() {
        *b = i as u8 + 1;
    }
    let liquidation = lowering
        .lower_liquidation(
            &instruments,
            handle,
            &trade,
            &Liquidation {
                liquidated: LiquidatedSide::Short,
                adl: true,
                method: LiquidationMethod::Backstop,
                mark_px: Some(Scalar::text("1000.025")),
                user: Some(user),
            },
        )
        .expect("the vector's mark price is exact at this exponent");

    let mut bytes = [0u8; dz_edge_tob::Liquidation::SIZE];
    liquidation.encode_into(&mut bytes);
    assert_eq!(
        bytes.as_slice(),
        golden("liquidation-v3.bin").as_slice(),
        "the lowering no longer reproduces the cross-language vector"
    );
    assert_eq!(
        dz_edge_tob::Liquidation::decode(&bytes).expect("the canonical bytes decode"),
        liquidation
    );
}

#[test]
fn the_venues_own_integers_reach_the_canonical_bytes_too() {
    // The same two vectors from the other `Scalar` shape, because a venue whose
    // book already holds integers must reach the wire the text path reaches -
    // that equality is what lets it keep its integers instead of rendering them
    // to decimal for this interface to re-parse.
    let instruments = table();
    let lowering = Lowering::new();

    let quote = lowering
        .lower_quote(
            &instruments,
            dz_adapter_core::InstrumentRef::from_admission(0),
            1_700_000_000_000_000_000,
            SideUpdate::Present {
                px: Scalar::fixed(9_999_500, PRICE_EXPONENT),
                qty: Scalar::fixed(12_500, QTY_EXPONENT),
                source_count: Some(3),
            },
            SideUpdate::Present {
                px: Scalar::fixed(10_000_500, PRICE_EXPONENT),
                qty: Scalar::fixed(7_250, QTY_EXPONENT),
                source_count: Some(4),
            },
            None,
        )
        .expect("integers at the instrument's own exponent need no rescale");

    let mut bytes = [0u8; Quote::SIZE];
    quote.encode_into(&mut bytes);
    assert_eq!(bytes.as_slice(), golden("quote-v3.bin").as_slice());
}

// ---------------------------------------------------------------------------
// The depth messages, which need vectors of their own
// ---------------------------------------------------------------------------
//
// The codec's `level-update-v3.bin`, `book-clear-v3.bin` and snapshot vectors
// deliberately set every field to a distinct value so a transposed pair cannot
// pass — including three the adapter boundary cannot state at all: a level's
// `Level Index` (a rank in the publisher's own book at emission, not a property
// of the venue's event), an `Update Reason`, and a `Clear Reason`. So the
// lowering cannot reproduce them, and reproducing them would mean inventing a
// way for a venue to state those fields.
//
// These vectors therefore start where the interface starts: a normalized event
// and the instrument's exponents. `testdata/golden/manifest.json` records the
// event beside the bytes, so another language can reproduce them the way it
// reproduces the codec's.

use dz_adapter_core::{ClearScope, DepthBound, InstrumentRef, Presence, Side, SnapshotSink};
use dz_edge_mbp::{BookClear, LevelUpdate, SnapshotBegin, SnapshotEnd, SnapshotLevel};
use dz_publisher_lowering::DepthLowering;

/// The depth vectors' anchor and framing values, which are the runtime's rather
/// than the venue's and so are stated here as the runtime would.
const ANCHOR_SEQ: u64 = 918_273_645;
const SNAPSHOT_TS: u64 = 1_700_000_000_000_000_005;
/// The depth these vectors declare. A bound and not `Complete`, deliberately:
/// the golden bytes should carry a non-zero `Depth Bound` so a decoder that
/// dropped the field would fail here rather than agree with a zero it never
/// read.
const DEPTH_BOUND: u32 = 50;

/// The venue-stated values of the two delta events and the snapshot's first
/// level. They are constants rather than literals inside the fixtures because
/// `the_manifest_states_the_event_these_vectors_were_lowered_from` asserts the
/// manifest's `lowered_from` against these same names: written twice, the
/// manifest could state an event these bytes were not lowered from and both
/// sides would still pass.
const LEVEL_TS: u64 = 1_700_000_000_000_000_003;
const LEVEL_PX: &str = "1000.05";
const LEVEL_QTY: &str = "72.50";
const LEVEL_ORDER_COUNT: u16 = 5;
const CLEAR_TS: u64 = 1_700_000_000_000_000_004;
const SNAPSHOT_BID_PX: &str = "999.95";
const SNAPSHOT_BID_QTY: &str = "125.00";
const SNAPSHOT_BID_ORDER_COUNT: u16 = 3;

/// The one level update these vectors carry, from the event a venue states.
fn lowered_level(instruments: &InstrumentTable, depth: &mut DepthLowering) -> LevelUpdate {
    depth
        .lower_level(
            instruments,
            InstrumentRef::from_admission(0),
            LEVEL_TS,
            Side::Ask,
            Scalar::text(LEVEL_PX),
            Scalar::text(LEVEL_QTY),
            Some(LEVEL_ORDER_COUNT),
            Presence::New,
        )
        .expect("exact at these exponents")
}

/// The one clear, bounded by a price on the ask — the shape that exercises both
/// the side byte and the bound.
fn lowered_clear(instruments: &InstrumentTable, depth: &mut DepthLowering) -> BookClear {
    depth
        .lower_clear(
            instruments,
            InstrumentRef::from_admission(0),
            CLEAR_TS,
            ClearScope::FromPrice {
                side: Side::Ask,
                px: Scalar::text(LEVEL_PX),
            },
        )
        .expect("exact at these exponents")
}

/// The snapshot these vectors carry: two levels, one a side.
fn lowered_snapshot(
    instruments: &InstrumentTable,
    depth: &mut DepthLowering,
) -> (SnapshotBegin, Vec<SnapshotLevel>, SnapshotEnd) {
    let mut framer = depth
        .open_snapshot(
            instruments,
            InstrumentRef::from_admission(0),
            ANCHOR_SEQ,
            SNAPSHOT_TS,
        )
        .expect("held");
    framer.level(
        Side::Bid,
        Scalar::text(SNAPSHOT_BID_PX),
        Scalar::text(SNAPSHOT_BID_QTY),
        Some(SNAPSHOT_BID_ORDER_COUNT),
    );
    framer.level(
        Side::Ask,
        Scalar::text(LEVEL_PX),
        Scalar::text(LEVEL_QTY),
        None,
    );
    let snapshot = framer
        .finish(DepthBound::levels(DEPTH_BOUND).expect("the bound is not zero"))
        .expect("both levels are exact");
    (snapshot.begin, snapshot.levels, snapshot.end)
}

/// Write the depth vectors. Ignored, like the codec's own generator: a run of
/// this is a wire change and has to be a deliberate act, reviewed against the
/// specification rather than triggered by a test that started failing.
#[test]
#[ignore = "regenerating a golden vector is a wire change, not a test fixup"]
fn generate_depth_vectors() {
    let instruments = table();

    let write = |name: &str, bytes: &[u8]| {
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../../testdata/golden")
            .join(name);
        std::fs::write(&path, bytes).unwrap_or_else(|e| panic!("write {}: {e}", path.display()));
    };

    // Each group gets its own lowering, driven exactly as the asserting test
    // drives it. A shared one would leave the snapshot's `Last Instrument Seq`
    // carrying the deltas generated before it, and the vector would then only
    // be reproducible by replaying this generator's whole order.
    let mut depth = DepthLowering::new();
    let level = lowered_level(&instruments, &mut depth);
    let mut buf = [0u8; LevelUpdate::SIZE];
    level.encode_into(&mut buf);
    write("level-update-from-event-v3.bin", &buf);

    let clear = lowered_clear(&instruments, &mut depth);
    let mut buf = [0u8; BookClear::SIZE];
    clear.encode_into(&mut buf);
    write("book-clear-from-event-v3.bin", &buf);

    let mut depth = DepthLowering::new();
    let (begin, levels, end) = lowered_snapshot(&instruments, &mut depth);
    let mut buf = [0u8; SnapshotBegin::SIZE];
    begin.encode_into(&mut buf);
    write("snapshot-begin-from-event-v3.bin", &buf);
    let mut buf = [0u8; SnapshotLevel::SIZE];
    levels[0].encode_into(&mut buf);
    write("snapshot-level-from-event-v3.bin", &buf);
    let mut buf = [0u8; SnapshotEnd::SIZE];
    end.encode_into(&mut buf);
    write("snapshot-end-from-event-v3.bin", &buf);
}

#[test]
fn a_normalized_level_and_clear_lower_to_their_committed_vectors() {
    let instruments = table();
    let mut depth = DepthLowering::new();

    let level = lowered_level(&instruments, &mut depth);
    let mut buf = [0u8; LevelUpdate::SIZE];
    level.encode_into(&mut buf);
    assert_eq!(
        buf.as_slice(),
        golden("level-update-from-event-v3.bin").as_slice()
    );
    assert_eq!(LevelUpdate::decode(&buf).expect("decodes"), level);

    // The three fields the boundary cannot state, at the values the
    // specification defines for absent — asserted so a later change that
    // invented a way to state one shows up here.
    assert_eq!(level.level_index, dz_edge_mbp::U16_UNAVAILABLE);
    assert_eq!(level.update_reason, 0);
    assert_eq!(level.level_flags, 0);
    // And the ones it does state.
    assert_eq!(level.action, dz_edge_mbp::ACTION_NEW);
    assert_eq!(level.order_count, 5);
    assert_eq!(level.per_instrument_seq, 1, "the first delta of an era");

    let clear = lowered_clear(&instruments, &mut depth);
    let mut buf = [0u8; BookClear::SIZE];
    clear.encode_into(&mut buf);
    assert_eq!(
        buf.as_slice(),
        golden("book-clear-from-event-v3.bin").as_slice()
    );
    assert_eq!(BookClear::decode(&buf).expect("decodes"), clear);
    assert_eq!(
        clear.per_instrument_seq, 2,
        "a clear takes the next number in the same series"
    );
    assert_eq!(clear.clear_reason, 0, "the boundary states no reason");
}

#[test]
fn a_pulled_snapshot_lowers_to_its_committed_vectors() {
    let instruments = table();
    let mut depth = DepthLowering::new();
    let (begin, levels, end) = lowered_snapshot(&instruments, &mut depth);

    let mut buf = [0u8; SnapshotBegin::SIZE];
    begin.encode_into(&mut buf);
    assert_eq!(
        buf.as_slice(),
        golden("snapshot-begin-from-event-v3.bin").as_slice()
    );
    assert_eq!(SnapshotBegin::decode(&buf).expect("decodes"), begin);
    assert_eq!(begin.total_levels, 2, "what the framer was actually given");
    assert_eq!(
        begin.last_instrument_seq, 0,
        "no delta has been sent in this era"
    );

    let mut buf = [0u8; SnapshotLevel::SIZE];
    levels[0].encode_into(&mut buf);
    assert_eq!(
        buf.as_slice(),
        golden("snapshot-level-from-event-v3.bin").as_slice()
    );
    assert_eq!(SnapshotLevel::decode(&buf).expect("decodes"), levels[0]);
    assert_eq!(
        levels[1].order_count,
        dz_edge_mbp::U16_UNAVAILABLE,
        "the side the venue did not count"
    );

    let mut buf = [0u8; SnapshotEnd::SIZE];
    end.encode_into(&mut buf);
    assert_eq!(
        buf.as_slice(),
        golden("snapshot-end-from-event-v3.bin").as_slice()
    );
    assert_eq!(SnapshotEnd::decode(&buf).expect("decodes"), end);
}

// ---------------------------------------------------------------------------
// The manifest, made load-bearing
// ---------------------------------------------------------------------------
//
// `testdata/golden/README.md` names `manifest.json` as where an implementation
// in any language reads a vector's field values from, and the paragraph above
// says another language can reproduce these five the way it reproduces the
// codec's — from the `lowered_from` block beside the bytes. A suite that asserts
// the bytes and leaves the manifest unread leaves both sentences claims rather
// than bindings: the manifest could then drift from the bytes in either
// direction with every suite green.
//
// The two tests below close it. Each lowered message is turned into the rows the
// manifest names and compared with its `fields` block in both directions, and
// the `lowered_from` block's instrument and `Source ID` are compared with the
// values this suite actually drives the lowering with. The reverse drift needs
// no new test — a value changed in the lowering stops reproducing the committed
// bytes and fails the cases above.

use dz_edge_core::{PortRole, FLAG_SNAPSHOT, SCHEMA_VERSION};
use serde_json::Value;

/// The five vectors this crate is the sole author of. Named once so that a
/// vector added to the group and left out of these tests is a one-line change
/// away from being covered rather than something to notice.
const LOWERED_VECTORS: [&str; 5] = [
    "level-update-from-event-v3.bin",
    "book-clear-from-event-v3.bin",
    "snapshot-begin-from-event-v3.bin",
    "snapshot-level-from-event-v3.bin",
    "snapshot-end-from-event-v3.bin",
];

/// One vector's entry in `testdata/golden/manifest.json`.
///
/// A missing entry panics rather than passing quietly, for the reason the
/// vectors themselves are read with `unwrap_or_else`: a check that asserts
/// nothing because it found nothing reports the same success as one that
/// compared every row.
fn manifest_entry(file: &str) -> Value {
    let path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../testdata/golden/manifest.json");
    let text =
        std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
    let doc: Value = serde_json::from_str(&text).expect("manifest.json is JSON");
    let vectors = doc["vectors"]
        .as_array()
        .expect("manifest.json has a `vectors` array");
    // Every `file` is rejected for being stated twice before anything is looked
    // up, which is what the Go readers do (`readGoldenManifest` builds a map and
    // fails on a repeated `file`). A bare `find` answers with the first of two
    // entries for one vector and never reads the second, so a manifest carrying
    // a correct entry followed by a contradicting one would leave this suite
    // green while stating two different things about the same bytes.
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

/// Asserts that the manifest states exactly what this suite lowers: the same
/// header values, and the same `fields` block down to the set of names.
///
/// `flags_on_wire` is 0 for all five, including the three snapshot messages,
/// and that is not an oversight on either side. These files are what the
/// lowering encodes, not what leaves the publisher: bit 0 is stamped at push,
/// from the port, after the body is encoded. So the value is asserted against
/// what the bytes hold rather than against the message's port role — which is
/// how the codec's own snapshot vectors, taken after the stamp, differ from
/// these — and the mismatch is stated here so an implementation reading these
/// bytes is told the bit is still to come rather than left to notice.
fn manifest_states<M: AppMessage>(file: &str, rows: &[(&str, i64)]) {
    let entry = manifest_entry(file);
    assert_eq!(entry["size"].as_u64(), Some(M::SIZE as u64), "{file}: size");
    assert_eq!(
        entry["type_id"].as_str(),
        Some(format!("{:#04x}", M::TYPE_ID).as_str()),
        "{file}: type_id"
    );
    let bytes = golden(file);
    assert_eq!(
        entry["flags_on_wire"].as_u64(),
        Some(u64::from(u16::from_le_bytes([bytes[2], bytes[3]]))),
        "{file}: flags_on_wire"
    );
    if M::PORT_ROLES.contains(&PortRole::Snapshot) {
        assert_eq!(
            entry["flags_on_wire"].as_u64(),
            Some(0),
            "{file}: a snapshot-port vector taken before push carries 0; \
             if this one now carries {FLAG_SNAPSHOT} the generator was changed \
             and this comment with it"
        );
    }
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

    // The other direction. A field added to the manifest and asserted nowhere
    // is a value nothing holds the lowering to, which is exactly what this
    // test refuses to let the manifest carry.
    let mut asserted: Vec<&str> = rows.iter().map(|(n, _)| *n).collect();
    asserted.sort_unstable();
    let mut stated: Vec<&str> = fields.keys().map(String::as_str).collect();
    stated.sort_unstable();
    assert_eq!(
        stated, asserted,
        "{file}: the manifest's `fields` block and this suite's rows must name the same fields"
    );
}

/// Each message as the rows the manifest names for it. Built from the lowered
/// value rather than restated, so the two cannot hold different numbers.
fn level_update_rows(m: &LevelUpdate) -> Vec<(&'static str, i64)> {
    vec![
        ("instrument_id", i64::from(m.instrument_id)),
        ("source_id", i64::from(m.source_id)),
        ("side", i64::from(m.side)),
        ("action", i64::from(m.action)),
        ("per_instrument_seq", i64::from(m.per_instrument_seq)),
        ("price_raw", m.price_raw),
        ("qty_raw", m.qty_raw as i64),
        ("timestamp_ns", m.timestamp_ns as i64),
        ("order_count", i64::from(m.order_count)),
        ("level_index", i64::from(m.level_index)),
        ("update_reason", i64::from(m.update_reason)),
        ("level_flags", i64::from(m.level_flags)),
    ]
}

fn book_clear_rows(m: &BookClear) -> Vec<(&'static str, i64)> {
    vec![
        ("instrument_id", i64::from(m.instrument_id)),
        ("source_id", i64::from(m.source_id)),
        ("clear_side", i64::from(m.clear_side)),
        ("scope", i64::from(m.scope)),
        ("per_instrument_seq", i64::from(m.per_instrument_seq)),
        ("from_price_raw", m.from_price_raw),
        ("timestamp_ns", m.timestamp_ns as i64),
        ("clear_reason", i64::from(m.clear_reason)),
    ]
}

fn snapshot_begin_rows(m: &SnapshotBegin) -> Vec<(&'static str, i64)> {
    vec![
        ("instrument_id", i64::from(m.instrument_id)),
        ("anchor_seq", m.anchor_seq as i64),
        ("total_levels", i64::from(m.total_levels)),
        ("snapshot_id", i64::from(m.snapshot_id)),
        ("last_instrument_seq", i64::from(m.last_instrument_seq)),
        ("timestamp_ns", m.timestamp_ns as i64),
        ("depth_bound", i64::from(m.depth_bound)),
    ]
}

fn snapshot_level_rows(m: &SnapshotLevel) -> Vec<(&'static str, i64)> {
    vec![
        ("snapshot_id", i64::from(m.snapshot_id)),
        ("price_raw", m.price_raw),
        ("qty_raw", m.qty_raw as i64),
        ("order_count", i64::from(m.order_count)),
        ("side", i64::from(m.side)),
        ("level_flags", i64::from(m.level_flags)),
    ]
}

fn snapshot_end_rows(m: &SnapshotEnd) -> Vec<(&'static str, i64)> {
    vec![
        ("instrument_id", i64::from(m.instrument_id)),
        ("anchor_seq", m.anchor_seq as i64),
        ("snapshot_id", i64::from(m.snapshot_id)),
    ]
}

#[test]
fn the_manifest_states_what_the_lowering_produces() {
    let instruments = table();

    let mut depth = DepthLowering::new();
    let level = lowered_level(&instruments, &mut depth);
    manifest_states::<LevelUpdate>("level-update-from-event-v3.bin", &level_update_rows(&level));
    let clear = lowered_clear(&instruments, &mut depth);
    manifest_states::<BookClear>("book-clear-from-event-v3.bin", &book_clear_rows(&clear));

    // A lowering of its own, for the reason the generator gives: a shared one
    // would leave the snapshot's `Last Instrument Seq` carrying the deltas
    // above it.
    let mut depth = DepthLowering::new();
    let (begin, levels, end) = lowered_snapshot(&instruments, &mut depth);
    manifest_states::<SnapshotBegin>(
        "snapshot-begin-from-event-v3.bin",
        &snapshot_begin_rows(&begin),
    );
    manifest_states::<SnapshotLevel>(
        "snapshot-level-from-event-v3.bin",
        &snapshot_level_rows(&levels[0]),
    );
    manifest_states::<SnapshotEnd>("snapshot-end-from-event-v3.bin", &snapshot_end_rows(&end));
}

/// The keys of a `lowered_from` block that describe the fixture in prose
/// rather than carrying a value the lowering read. They are held to being
/// strings; every other key has to be one the assertion below states.
const LOWERED_FROM_PROSE: [&str; 3] = ["framing", "note", "preceded_by"];

/// The event each vector was lowered from, as the manifest has to state it.
///
/// Built from the same constants the fixtures above hand to the lowering, so
/// the two cannot disagree. Stating it twice would defeat the point: these
/// five blocks are the only reproduction recipe another language has for the
/// `-from-event-` bytes, and no assertion over the output can catch a recipe
/// that does not produce them.
fn lowered_from_expected(file: &str) -> Value {
    let instrument = serde_json::json!({
        "instrument_id": INSTRUMENT_ID,
        "price_exponent": PRICE_EXPONENT,
        "qty_exponent": QTY_EXPONENT,
        "quoted_per_contract": Value::Null,
    });
    match file {
        "level-update-from-event-v3.bin" => serde_json::json!({
            "event": "Level",
            "instrument": instrument,
            "source_id": SOURCE_ID,
            "source_ts_ns": LEVEL_TS,
            "side": "ask",
            "px": LEVEL_PX,
            "qty": LEVEL_QTY,
            "order_count": LEVEL_ORDER_COUNT,
            "presence": "new",
        }),
        "book-clear-from-event-v3.bin" => serde_json::json!({
            "event": "Clear",
            "instrument": instrument,
            "source_id": SOURCE_ID,
            "source_ts_ns": CLEAR_TS,
            "scope": "from_price",
            "side": "ask",
            "px": LEVEL_PX,
        }),
        "snapshot-begin-from-event-v3.bin" => serde_json::json!({
            "instrument": instrument,
            "anchor_seq": ANCHOR_SEQ,
            "timestamp_ns": SNAPSHOT_TS,
            "depth_bound": DEPTH_BOUND,
        }),
        "snapshot-level-from-event-v3.bin" => serde_json::json!({
            "instrument": instrument,
            "side": "bid",
            "px": SNAPSHOT_BID_PX,
            "qty": SNAPSHOT_BID_QTY,
            "order_count": SNAPSHOT_BID_ORDER_COUNT,
        }),
        "snapshot-end-from-event-v3.bin" => serde_json::json!({
            "instrument": instrument,
            "anchor_seq": ANCHOR_SEQ,
        }),
        other => panic!("no expected `lowered_from` is stated for {other}"),
    }
}

/// The other half of the manifest's statement about these five, and the half
/// that makes them reproducible elsewhere at all: `fields` says what came out,
/// and `lowered_from` says what went in. An exponent stated wrongly there sends
/// another language to a different raw integer from the same decimal, which is
/// a drift no assertion over the output would catch.
///
/// Every value key is bound, in both directions. Binding only the instrument
/// left the rest of the recipe free: `px`, `qty`, `side`, `order_count`,
/// `source_ts_ns`, `scope`, `anchor_seq` and `depth_bound` could all be
/// rewritten across all five entries, and a key added that nothing reads, with
/// every suite in both languages still green.
#[test]
fn the_manifest_states_the_event_these_vectors_were_lowered_from() {
    for file in LOWERED_VECTORS {
        let entry = manifest_entry(file);
        let stated = entry["lowered_from"]
            .as_object()
            .unwrap_or_else(|| panic!("{file}: lowered_from is an object"));
        let expected = lowered_from_expected(file);
        let expected = expected.as_object().expect("built as an object");

        for (key, want) in expected {
            let got = stated.get(key).unwrap_or_else(|| {
                panic!("{file}: lowered_from has no {key}, which the fixture lowers as {want}")
            });
            assert_eq!(got, want, "{file}: lowered_from.{key}");
        }

        // The other direction, which is what keeps the recipe complete: a key
        // stated here and asserted nowhere is a value another language would
        // read and this suite would not notice changing.
        for key in stated.keys() {
            assert!(
                expected.contains_key(key) || LOWERED_FROM_PROSE.contains(&key.as_str()),
                "{file}: lowered_from.{key} is stated and asserted nowhere; add it to \
                 `lowered_from_expected` or to `LOWERED_FROM_PROSE` if it is prose"
            );
        }
        for key in LOWERED_FROM_PROSE {
            if let Some(value) = stated.get(key) {
                assert!(
                    value.is_string(),
                    "{file}: lowered_from.{key} is prose about the fixture and has to be a string"
                );
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Market by order, against the codec's own vectors
// ---------------------------------------------------------------------------
//
// Unlike the depth vectors above, the codec's market-by-order vectors carry
// nothing the boundary cannot state, so the lowering reproduces them
// directly, from events at the same exponents as the top-of-book vectors.
// They join as one sequence: a snapshot declaring `Last Instrument Seq` 4243,
// then an add (4244), a cancel (4245) and an execution (4246) of the order
// the add rested, as one fill of `trade-v3.bin`'s trade, and a reduction
// (4247) of the bid the snapshot rests. So the lowering is driven to that
// point rather than given the numbers.

use dz_adapter_core::{CancelReason, ExecFlags, OrderFlags, ReduceFlags};
use dz_edge_mbo::{OrderAdd, OrderCancel, OrderExecute, OrderReduce};
use dz_publisher_lowering::OrderLowering;

/// The `Last Instrument Seq` the codec's snapshot vector declares, which the
/// three order vectors follow.
const MBO_LAST_SEQ_BEFORE_DELTAS: u32 = 4243;

/// An order lowering that has stamped `MBO_LAST_SEQ_BEFORE_DELTAS` numbers
/// on the vectors' instrument, as a live one would have after that many
/// order messages.
fn order_lowering_at_the_vectors_sequence() -> OrderLowering {
    let mut orders = OrderLowering::new();
    let handle = dz_adapter_core::InstrumentRef::from_admission(0);
    for _ in 0..MBO_LAST_SEQ_BEFORE_DELTAS {
        orders.sequence_mut().stamp(handle);
    }
    orders
}

#[test]
fn normalized_order_events_lower_to_the_canonical_order_vectors() {
    let instruments = table();
    let mut orders = order_lowering_at_the_vectors_sequence();
    let handle = dz_adapter_core::InstrumentRef::from_admission(0);

    // `side = 1` is ask; `order_flags = 9` is post-only and stop.
    let add = orders
        .lower_add(
            &instruments,
            handle,
            1_700_000_000_000_000_006,
            5_000_000_001,
            Side::Ask,
            Scalar::text("1000.00"),
            Scalar::text("5.00"),
            OrderFlags {
                post_only: true,
                stop: true,
                ..OrderFlags::NONE
            },
        )
        .expect("the vector's values are exact at these exponents");
    let mut bytes = [0u8; OrderAdd::SIZE];
    add.encode_into(&mut bytes);
    assert_eq!(
        bytes.as_slice(),
        golden("order-add-v3.bin").as_slice(),
        "the lowering no longer reproduces the cross-language vector"
    );
    assert_eq!(OrderAdd::decode(&bytes).expect("decodes"), add);

    // `reason = 3` is self-trade.
    let cancel = orders
        .lower_cancel(
            &instruments,
            handle,
            1_700_000_000_000_000_007,
            5_000_000_002,
            CancelReason::SelfTrade,
        )
        .expect("held");
    let mut bytes = [0u8; OrderCancel::SIZE];
    cancel.encode_into(&mut bytes);
    assert_eq!(
        bytes.as_slice(),
        golden("order-cancel-v3.bin").as_slice(),
        "the lowering no longer reproduces the cross-language vector"
    );
    assert_eq!(OrderCancel::decode(&bytes).expect("decodes"), cancel);

    // `aggressor = 1` is buy, hitting the ask above; `exec_flags = 3` is full
    // fill and self match.
    let execute = orders
        .lower_execute(
            &instruments,
            handle,
            1_700_000_000_000_000_008,
            5_000_000_001,
            Scalar::text("1000.00"),
            Scalar::text("5.00"),
            Aggressor::Buy,
            Some(987_654_321),
            ExecFlags {
                full_fill: true,
                self_match: true,
            },
        )
        .expect("the vector's values are exact at these exponents");
    let mut bytes = [0u8; OrderExecute::SIZE];
    execute.encode_into(&mut bytes);
    assert_eq!(
        bytes.as_slice(),
        golden("order-execute-v3.bin").as_slice(),
        "the lowering no longer reproduces the cross-language vector"
    );
    assert_eq!(OrderExecute::decode(&bytes).expect("decodes"), execute);

    // `reduce_flags = 1` is position-lost; `new_qty_raw = 4000` is what the
    // snapshot's bid of 12500 keeps.
    let reduce = orders
        .lower_reduce(
            &instruments,
            handle,
            1_700_000_000_000_000_013,
            5_000_000_003,
            Scalar::text("40.00"),
            ReduceFlags {
                position_lost: true,
            },
        )
        .expect("the vector's values are exact at these exponents");
    let mut bytes = [0u8; OrderReduce::SIZE];
    reduce.encode_into(&mut bytes);
    assert_eq!(
        bytes.as_slice(),
        golden("order-reduce-v3.bin").as_slice(),
        "the lowering no longer reproduces the cross-language vector"
    );
    assert_eq!(OrderReduce::decode(&bytes).expect("decodes"), reduce);
}

#[test]
fn a_stated_batch_boundary_and_a_reset_lower_to_their_canonical_vectors() {
    // Both are the same bytes on market by price, which reads these files
    // too. The boundary is a free function because either depth feed sends
    // it; the reset is the order lowering's, from the reason a venue states.
    let boundary = dz_publisher_lowering::lower_batch_boundary(123_456, 1_700_000_000_000_000_009);
    let mut bytes = [0u8; dz_edge_core::BatchBoundary::SIZE];
    boundary.encode_into(&mut bytes);
    assert_eq!(
        bytes.as_slice(),
        golden("batch-boundary-v3.bin").as_slice(),
        "the lowering no longer reproduces the cross-language vector"
    );
    assert_eq!(
        dz_edge_core::BatchBoundary::decode(&bytes).expect("decodes"),
        boundary
    );

    // `reason = 3` is upstream gap, and `new_anchor_seq` is the datagram the
    // reset goes out in, which the runtime passes.
    let instruments = table();
    let mut orders = OrderLowering::new();
    let reset = orders
        .lower_instrument_reset(
            &instruments,
            dz_adapter_core::InstrumentRef::from_admission(0),
            1_700_000_000_000_000_010,
            dz_adapter_core::Desync::UpstreamGap,
            918_273_700,
        )
        .expect("held");
    let mut bytes = [0u8; dz_edge_core::InstrumentReset::SIZE];
    reset.encode_into(&mut bytes);
    assert_eq!(
        bytes.as_slice(),
        golden("instrument-reset-v3.bin").as_slice(),
        "the lowering no longer reproduces the cross-language vector"
    );
    assert_eq!(
        dz_edge_core::InstrumentReset::decode(&bytes).expect("decodes"),
        reset
    );
}

#[test]
fn a_pulled_order_snapshot_lowers_to_the_canonical_snapshot_vectors() {
    // The codec's snapshot vectors carry `Flags` bit 0, which the builder
    // stamps for the snapshot port. So the framed messages go through a
    // market-by-order builder on that port and are compared as they leave it.
    //
    // `snapshot-end-v3.bin` is market by price's, byte-identical here, and
    // names snapshot 77 where the begin names 78. So the lowering takes 76
    // empty snapshots, frames the 77th for the end and the 78th for the begin
    // and its first order. Order 5_000_000_002 rests second in it, which is
    // the order `order-cancel-v3.bin` later cancels.
    use dz_adapter_core::{OrderSnapshotSink, RestingOrder};
    use dz_edge_core::{
        ChannelSequence, DatagramBuilder, PortRole, ResetCount, DATAGRAM_HEADER_SIZE,
        MAX_DATAGRAM_SIZE,
    };
    use dz_edge_mbo::MarketByOrder;

    let instruments = table();
    let mut orders = order_lowering_at_the_vectors_sequence();
    let handle = dz_adapter_core::InstrumentRef::from_admission(0);
    let mut buffer = Vec::new();

    for _ in 0..76 {
        orders
            .open_snapshot(&instruments, handle, ANCHOR_SEQ, 0, &mut buffer)
            .expect("held")
            .finish()
            .expect("empty");
    }
    let seventy_seventh = orders
        .open_snapshot(&instruments, handle, ANCHOR_SEQ, 0, &mut buffer)
        .expect("held")
        .finish()
        .expect("empty");

    let mut framer = orders
        .open_snapshot(
            &instruments,
            handle,
            ANCHOR_SEQ,
            1_700_000_000_000_000_011,
            &mut buffer,
        )
        .expect("held");
    // `side = 0` is bid; `order_flags = 20` is hidden and TWAP child.
    framer.order(RestingOrder {
        order_id: 5_000_000_003,
        side: Side::Bid,
        px: Scalar::text("999.95"),
        qty: Scalar::text("125.00"),
        flags: OrderFlags {
            hidden: true,
            twap_child: true,
            ..OrderFlags::NONE
        },
        enter_ts_ns: 1_700_000_000_000_000_012,
    });
    framer.order(RestingOrder {
        order_id: 5_000_000_002,
        side: Side::Ask,
        px: Scalar::text("1000.10"),
        qty: Scalar::text("1.00"),
        flags: OrderFlags::NONE,
        enter_ts_ns: 1_700_000_000_000_000_002,
    });
    let seventy_eighth = framer.finish().expect("both orders are exact");

    let mut datagram = DatagramBuilder::<MarketByOrder>::new(
        ChannelSequence::new(0, ResetCount::NEVER_RESET),
        PortRole::Snapshot,
        MAX_DATAGRAM_SIZE as u16,
    );
    datagram.push(&seventy_eighth.begin).expect("fits");
    datagram.push(&buffer[0]).expect("fits");
    datagram.push(&seventy_seventh.end).expect("fits");
    let bytes = datagram.finish(0).expect("not empty");
    let begin_at = DATAGRAM_HEADER_SIZE;
    let order_at = begin_at + dz_edge_mbo::SnapshotBegin::SIZE;
    let end_at = order_at + dz_edge_mbo::SnapshotOrder::SIZE;

    assert_eq!(
        &bytes[begin_at..order_at],
        golden("snapshot-begin-market-by-order-v3.bin").as_slice(),
        "the lowering no longer reproduces the cross-language vector"
    );
    assert_eq!(
        &bytes[order_at..end_at],
        golden("snapshot-order-v3.bin").as_slice(),
        "the lowering no longer reproduces the cross-language vector"
    );
    assert_eq!(
        &bytes[end_at..end_at + dz_edge_mbo::SnapshotEnd::SIZE],
        golden("snapshot-end-v3.bin").as_slice(),
        "the lowering no longer reproduces the cross-language vector"
    );

    // And back: the codec reads the vectors to what the lowering framed.
    assert_eq!(
        dz_edge_mbo::SnapshotBegin::decode(&golden("snapshot-begin-market-by-order-v3.bin"))
            .expect("decodes"),
        seventy_eighth.begin
    );
    assert_eq!(
        dz_edge_mbo::SnapshotOrder::decode(&golden("snapshot-order-v3.bin")).expect("decodes"),
        buffer[0]
    );
    assert_eq!(
        dz_edge_mbo::SnapshotEnd::decode(&golden("snapshot-end-v3.bin")).expect("decodes"),
        seventy_seventh.end
    );
}

// ---------------------------------------------------------------------------
// Perp-stats, against the codec's own vectors
// ---------------------------------------------------------------------------
//
// The codec's two perp-stats vectors were transcribed from the spec's table,
// with values chosen to read, at this file's exponents, as a venue would state
// them. So the lowering reproduces them from events at those exponents. The
// prices and quantities scale at `-4` and `-2`; the three rates and the
// notional at the exponents the spec fixes, `-12` and `-2`, whatever the
// instrument's.

use core::num::{NonZeroU64, NonZeroU8};

use dz_publisher_lowering::lower_perp_stats;

/// `perp-stats-v3.bin` as a venue states it.
fn perp_stats_as_stated() -> dz_adapter_core::PerpStats<'static> {
    let mut stats = dz_adapter_core::PerpStats::fetched_at(1_700_000_000_000_000_013);
    stats.funding_interval_hours = NonZeroU8::new(1);
    stats.mark_px = Some(Scalar::text("1000.025"));
    stats.oracle_px = Some(Scalar::text("1000.01"));
    stats.mid_px = Some(Scalar::text("1000.00"));
    stats.prev_day_px = Some(Scalar::text("980.00"));
    stats.impact_bid_px = Some(Scalar::text("999.90"));
    stats.impact_ask_px = Some(Scalar::text("1000.10"));
    stats.open_interest = Some(Scalar::text("12345.67"));
    stats.day_base_volume = Some(Scalar::text("76543.21"));
    stats.day_notional_volume = Some(Scalar::text("987654321.01"));
    stats.funding = Some(Scalar::text("0.0000125"));
    stats.predicted_funding = Some(Scalar::text("-0.00000625"));
    stats.premium = Some(Scalar::text("-0.00031"));
    stats.next_funding_ts_ns = NonZeroU64::new(1_700_003_600_000_000_000);
    stats
}

#[test]
fn perp_stats_lowers_to_the_golden_vector() {
    let lowered = lower_perp_stats(
        &table(),
        dz_adapter_core::InstrumentRef::from_admission(0),
        &perp_stats_as_stated(),
    )
    .expect("the instrument is held");
    assert!(
        lowered.refused.is_empty(),
        "every value is exact at its exponent: {:?}",
        lowered.refused
    );

    let mut bytes = [0u8; dz_edge_perp_stats::PerpStats::SIZE];
    lowered.message.encode_into(&mut bytes);
    assert_eq!(
        bytes.as_slice(),
        golden("perp-stats-v3.bin").as_slice(),
        "the lowering no longer reproduces the cross-language vector"
    );
    assert_eq!(
        dz_edge_perp_stats::PerpStats::decode(&bytes).expect("the canonical bytes decode"),
        lowered.message
    );
}

#[test]
fn every_absent_value_lowers_to_the_unavailable_vector() {
    // Only the identity and the fetch time are stated. Each `None` is the
    // wire's `0`, and nothing is refused, because nothing was stated.
    let lowered = lower_perp_stats(
        &table(),
        dz_adapter_core::InstrumentRef::from_admission(0),
        &dz_adapter_core::PerpStats::fetched_at(1_700_000_000_000_000_014),
    )
    .expect("the instrument is held");
    assert!(lowered.refused.is_empty(), "{:?}", lowered.refused);

    let mut bytes = [0u8; dz_edge_perp_stats::PerpStats::SIZE];
    lowered.message.encode_into(&mut bytes);
    assert_eq!(
        bytes.as_slice(),
        golden("perp-stats-unavailable-v3.bin").as_slice(),
        "the lowering no longer reproduces the cross-language vector"
    );
    assert_eq!(
        dz_edge_perp_stats::PerpStats::decode(&bytes).expect("the canonical bytes decode"),
        lowered.message
    );
}
