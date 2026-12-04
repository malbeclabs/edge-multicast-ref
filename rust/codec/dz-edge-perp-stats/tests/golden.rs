//! Golden vectors: the contract another implementation of this feed is held
//! to.
//!
//! These bytes are the specification's meaning made concrete. They were
//! written field by field from the specification's table by
//! `generate_golden.rs`, which never calls an encoder, so the encoder here is
//! held to bytes it did not produce. **No Go parser decodes perp-stats**, so
//! Rust is the one language that reads them; `go/marketbyprice-parser` names
//! each in `goldenVectorsReadElsewhere` so the corpus stays wholly accounted
//! for. A change here is a wire change and must be justified against
//! edge-feed-spec, never adjusted to match code that started failing.
//!
//! Every file takes the feed's name as a prefix, as order-intent's do, since
//! `0x30` is a different payload in each.

use dz_edge_core::{AppMessage, ChannelSequence, Datagram, DatagramBuilder, PortRole, ResetCount};
use dz_edge_perp_stats::{PerpStats, PerpStatsFeed, MAGIC_PERP_STATS};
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
// They join the corpus. `instrument_id` and `source_id` are
// `trade-v3.bin`'s, `mark_price_raw` is `liquidation-v3.bin`'s mark, and
// `mid_price_raw` is `quote-v3.bin`'s mid, (9,999,500 + 10,000,500) / 2. At a
// price exponent of -4 and a quantity exponent of -2 they read as a venue
// would state them: mark 1000.025, open interest 12345.67, notional
// 987654321.01, funding 0.0000125, predicted funding -0.00000625, premium
// -0.00031. Two rates are negative, so a sign error cannot hide, and every
// value fits an `i64`, which the Go manifest reader requires.

/// Every field stated, each a distinct value.
pub fn canonical_perp_stats() -> PerpStats {
    PerpStats {
        instrument_id: 1,
        source_id: 2,
        funding_interval_hours: 1,
        fetched_ts_ns: 1_700_000_000_000_000_013,
        mark_price_raw: 10_000_250,
        oracle_price_raw: 10_000_100,
        mid_price_raw: 10_000_000,
        prev_day_price_raw: 9_800_000,
        impact_bid_price_raw: 9_999_000,
        impact_ask_price_raw: 10_001_000,
        open_interest_raw: 1_234_567,
        day_base_volume_raw: 7_654_321,
        day_notional_volume_raw: 98_765_432_101,
        funding_raw: 12_500_000,
        predicted_funding_raw: -6_250_000,
        premium_raw: -310_000_000,
        next_funding_time_ns: 1_700_003_600_000_000_000,
    }
}

/// Every value unavailable: only the identity and the fetch time stated.
///
/// Written out field by field rather than built by
/// [`PerpStats::unavailable`], so the vector does not take that constructor's
/// word for what the marker is; a test below holds the two equal.
pub fn canonical_perp_stats_unavailable() -> PerpStats {
    PerpStats {
        instrument_id: 1,
        source_id: 2,
        funding_interval_hours: 0,
        fetched_ts_ns: 1_700_000_000_000_000_014,
        mark_price_raw: 0,
        oracle_price_raw: 0,
        mid_price_raw: 0,
        prev_day_price_raw: 0,
        impact_bid_price_raw: 0,
        impact_ask_price_raw: 0,
        open_interest_raw: 0,
        day_base_volume_raw: 0,
        day_notional_volume_raw: 0,
        funding_raw: 0,
        predicted_funding_raw: 0,
        premium_raw: 0,
        next_funding_time_ns: 0,
    }
}

/// The two files, each with the message it holds.
fn files() -> [(&'static str, PerpStats); 2] {
    [
        ("perp-stats-v3.bin", canonical_perp_stats()),
        (
            "perp-stats-unavailable-v3.bin",
            canonical_perp_stats_unavailable(),
        ),
    ]
}

/// The message as it appears on the wire: pushed into a mktdata datagram by
/// this feed's builder and walked back out, so the bytes compared are the
/// ones a subscriber receives, `Flags` included.
fn on_the_wire(message: &PerpStats) -> Vec<u8> {
    let mut b = DatagramBuilder::<PerpStatsFeed>::new(
        ChannelSequence::new(1, ResetCount(1)),
        PortRole::Mktdata,
        1232,
    );
    b.push(message)
        .expect("this feed's builder takes its own message");
    let out = b.finish(1).expect("one message");
    let dg = Datagram::decode(&out, MAGIC_PERP_STATS).expect("a datagram this feed built");
    let msgs: Vec<_> = dg.messages().collect();
    assert_eq!(msgs.len(), 1);
    msgs[0].bytes.to_vec()
}

#[test]
fn the_encoder_reproduces_every_golden_vector() {
    for (name, message) in files() {
        assert_eq!(on_the_wire(&message), golden(name), "{name}");
    }
}

#[test]
fn the_decoder_reads_every_golden_vector() {
    // The other direction, because an encoder and a decoder that agree with
    // each other but not with the file would both pass the test above alone.
    for (name, message) in files() {
        assert_eq!(
            PerpStats::decode(&golden(name)).expect("decodes"),
            message,
            "{name}"
        );
    }
}

#[test]
fn the_unavailable_vector_is_unavailable_with_its_identity() {
    assert_eq!(
        PerpStats::decode(&golden("perp-stats-unavailable-v3.bin")).expect("decodes"),
        PerpStats::unavailable(1, 2, 1_700_000_000_000_000_014)
    );
}

#[test]
fn every_golden_vector_is_124_bytes_with_flags_zero() {
    // Asserted on the bytes rather than on the encoder: an implementation
    // reading these files has only the bytes.
    for (name, _) in files() {
        let buf = golden(name);
        assert_eq!(buf.len(), 124, "{name}: length");
        assert_eq!(buf[0], 0x30, "{name}: Type at offset 0");
        assert_eq!(buf[1], 124, "{name}: Length at offset 1");
        assert_eq!(
            u16::from_le_bytes([buf[2], buf[3]]),
            0,
            "{name}: Flags is always 0 on this feed"
        );
    }
    assert_eq!(PerpStats::SIZE, 124);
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

/// The message as the rows the manifest names for it. Built from the value
/// rather than restated, so the two cannot hold different numbers. Every
/// field is stated, unavailable ones as 0, because the bytes on the wire are.
pub fn perp_stats_rows(m: &PerpStats) -> Vec<(&'static str, i64)> {
    vec![
        ("instrument_id", i64::from(m.instrument_id)),
        ("source_id", i64::from(m.source_id)),
        (
            "funding_interval_hours",
            i64::from(m.funding_interval_hours),
        ),
        ("fetched_ts_ns", m.fetched_ts_ns as i64),
        ("mark_price_raw", m.mark_price_raw),
        ("oracle_price_raw", m.oracle_price_raw),
        ("mid_price_raw", m.mid_price_raw),
        ("prev_day_price_raw", m.prev_day_price_raw),
        ("impact_bid_price_raw", m.impact_bid_price_raw),
        ("impact_ask_price_raw", m.impact_ask_price_raw),
        ("open_interest_raw", m.open_interest_raw as i64),
        ("day_base_volume_raw", m.day_base_volume_raw as i64),
        ("day_notional_volume_raw", m.day_notional_volume_raw as i64),
        ("funding_raw", m.funding_raw),
        ("predicted_funding_raw", m.predicted_funding_raw),
        ("premium_raw", m.premium_raw),
        ("next_funding_time_ns", m.next_funding_time_ns as i64),
    ]
}

/// Asserts that the manifest states exactly what this suite asserts about one
/// vector: the feed, the specification revision, the same header values, and
/// the same `fields` block down to the set of names.
fn manifest_states(file: &str, rows: &[(&str, i64)]) {
    let entry = manifest_entry(file);
    assert_eq!(entry["feed"].as_str(), Some("perp-stats"), "{file}: feed");
    assert_eq!(entry["message"].as_str(), Some("PerpStats"), "{file}");
    let revision = entry["spec_revision"].as_str().unwrap_or_default();
    assert!(
        revision.contains("edge-feed-spec 79b2ed8") && revision.contains("perp-stats 3.1.0"),
        "{file}: spec_revision {revision:?} names edge-feed-spec 79b2ed8 and perp-stats 3.1.0"
    );
    assert_eq!(entry["size"].as_u64(), Some(124), "{file}: size");
    assert_eq!(entry["type_id"].as_str(), Some("0x30"), "{file}: type_id");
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

    let mut asserted: Vec<&str> = rows.iter().map(|(n, _)| *n).collect();
    asserted.sort_unstable();
    let mut stated: Vec<&str> = fields.keys().map(String::as_str).collect();
    stated.sort_unstable();
    assert_eq!(
        stated, asserted,
        "{file}: the manifest's `fields` block and this suite's rows must name the same fields"
    );
}

#[test]
fn the_manifest_states_every_canonical_value() {
    for (name, message) in files() {
        manifest_states(name, &perp_stats_rows(&message));
    }
}
