//! Perp-stats, from the runtime to the rules a recording can show.
//!
//! `dz-conformance` has no perp-stats checker yet (design, Part 3, 3.6). So
//! this file is a local judge: six rules, each a function over the decoded
//! archive that returns how many opportunities it judged and what it found.
//!
//! | Rule | Checks |
//! |---|---|
//! | `PS.FRAMING` | magic `0x4450` and Schema Version 3; each port's `Sequence Number` dense from 0; one `Reset Count` per run |
//! | `PS.MEMBERSHIP` | mktdata holds only `0x01`, `0x06`, `0x30`; refdata only `0x02`, `0x07`; each at its table size |
//! | `PS.SCOPE` | every definition has `Asset Class` 5; every `PerpStats` names an instrument defined on refdata, under the same `Source ID` |
//! | `PS.FULL_PASS` | grouped by `Source Timestamp`, a pass holds no instrument twice, as many messages as the latest `Instrument Count`, every instrument defined on refdata up to that manifest, and none refdata never defines |
//! | `PS.CADENCE` | consecutive passes one poll interval apart, each pass's datagrams before the next pass's first |
//! | `PS.RELAY` | each field is what the venue stated, at the instrument's exponents or the fixed ones; a `None` or a value the wire cannot carry is `0`; byte 11 is `0` |
//!
//! `PS.RELAY` is the one a checker without the venue's input cannot run, so
//! it keeps its place here when the checker lands. It reads the stated values
//! from the harness's own adapter and scales them with this file's own
//! decimal reading, not the lowering's.
//!
//! The runtime is composed through `compose_feeds` over the recording sinks
//! of its own test harness, with a real era store, and driven through its
//! tick on the harness clock. Both port roles go into one archive, and the
//! rules read the archive back.
//!
//! Not a library, on purpose: a second shipped reading of the specification
//! would drift from the real checker.

#![forbid(unsafe_code)]

mod common;
// The runtime's own harness, included rather than copied, as
// `order_feed.rs` includes it.
#[path = "../../../publisher/dz-publisher-runtime/tests/harness/mod.rs"]
mod harness;

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddrV4;
use std::time::Duration;

use common::{record_joined_as, Recorded, EGRESS_PORT, JOIN_INTERFACE, JOIN_SOURCE};
use dz_adapter_core::{ConnectionId, EventSink, Scalar};
use dz_edge_core::{Datagram, Feed, PortRole};
use dz_edge_perp_stats::{PerpStats, PerpStatsFeed, MAGIC_PERP_STATS};
use dz_edge_refdata::{InstrumentDefinition, ManifestSummary};
use dz_publisher_egress::EraStore;
use dz_publisher_runtime::run::TICK;
use dz_publisher_runtime::Exit;
use dz_recorder_archive::writer::RoleJoin;
use dz_recorder_core::{RecvTsKind, Sink};
use dz_recorder_replay::OwnedDatagram;
use harness::{Harness, PerpStatsAdapter};

/// The dozen perpetuals every run lists first.
const PERPETUALS: usize = 12;

/// The one listed between the first pass and the second.
const LISTED_LATER: &str = "PERP-12";

/// One lap of the definition cycle.
const CYCLE: Duration = Duration::from_secs(3);

/// The time between two polls.
const POLL_INTERVAL: Duration = Duration::from_secs(1);

/// The connection every payload arrives on, as the harness adapter names it.
const UPSTREAM: ConnectionId = ConnectionId::new("upstream");

const SCHEMA_VERSION: u8 = 3;
const ASSET_CLASS_PERPETUAL: u8 = 5;
const TYPE_DEFINITION: u8 = 0x02;
const TYPE_MANIFEST: u8 = 0x07;
const TYPE_PERP_STATS: u8 = 0x30;
/// Each port role's message table, as `(Type ID, size)`, from the
/// specification's message table.
const MKTDATA: [(u8, usize); 3] = [(0x01, 16), (0x06, 12), (TYPE_PERP_STATS, 124)];
const REFDATA: [(u8, usize); 2] = [(TYPE_DEFINITION, 130), (TYPE_MANIFEST, 24)];

/// The fixed exponents, written here and not read from the codec, so a
/// codec that moved one would fail this file.
const RATE_EXPONENT: i8 = -12;
const NOTIONAL_EXPONENT: i8 = -2;

// ---------------------------------------------------------------------------
// The run
// ---------------------------------------------------------------------------

/// One port role of the feed: where the runtime sends it and what it sent.
struct Tap {
    role: PortRole,
    port: u16,
    recorder: harness::Recorder,
    taken: usize,
}

/// A perp-stats publisher over the harness, the venue it polls, and what it
/// sent, in the order it sent it.
struct Session {
    h: Harness,
    adapter: PerpStatsAdapter,
    taps: Vec<Tap>,
    sent: Vec<OwnedDatagram>,
    polls: Vec<(String, u64)>,
    recv_ts_ns: u64,
}

impl Session {
    /// A process composed over `eras`, listing the dozen perpetuals.
    fn start(eras: &EraStore) -> Self {
        let feed = dz_publisher_runtime::Feed {
            definition_cycle: CYCLE,
            ..harness::perp_stats_feed()
        };
        let h = harness::harness_composed(&[feed], eras);
        let recorders = h.perp_stats.as_ref().expect("a perp-stats feed");
        let taps = [
            (
                PortRole::Mktdata,
                harness::PERP_STATS_MKTDATA_PORT,
                recorders.mktdata.clone(),
            ),
            (
                PortRole::Refdata,
                harness::PERP_STATS_REFDATA_PORT,
                recorders.refdata.clone(),
            ),
        ]
        .into_iter()
        .map(|(role, port, recorder)| Tap {
            role,
            port,
            recorder,
            taken: 0,
        })
        .collect();
        let symbols: Vec<String> = (0..PERPETUALS).map(|n| format!("PERP-{n}")).collect();
        let symbols: Vec<&str> = symbols.iter().map(String::as_str).collect();
        let mut session = Self {
            h,
            adapter: PerpStatsAdapter::new(&symbols),
            taps,
            sent: Vec::new(),
            polls: Vec::new(),
            recv_ts_ns: common::FIRST_RECV_TS_NS,
        };
        // The harness seeds eight; the second poll admits the rest in
        // listing order, so `Instrument ID` n + 1 is `PERP-n`.
        session.h.publisher.poll_listings_now(&mut session.adapter);
        session.h.publisher.poll_listings_now(&mut session.adapter);
        assert_eq!(session.adapter.handles().len(), PERPETUALS);
        session.drain();
        session
    }

    fn now_ns(&self) -> u64 {
        dz_publisher_refdata::Clock::unix_ns(&self.h.clock)
    }

    /// What every port role sent since the last drain, in the order the
    /// harness's global count says it was sent.
    fn drain(&mut self) {
        let mut fresh: Vec<(u64, PortRole, u16, Vec<u8>)> = Vec::new();
        for tap in &mut self.taps {
            let all = tap.recorder.datagrams();
            let order = tap.recorder.sent_order();
            for (payload, at) in all[tap.taken..].iter().zip(&order[tap.taken..]) {
                fresh.push((*at, tap.role, tap.port, payload.clone()));
            }
            tap.taken = all.len();
        }
        fresh.sort_by_key(|(at, ..)| *at);
        for (_, role, port, payload) in fresh {
            let wire_payload_len = u32::try_from(payload.len()).expect("a datagram is small");
            self.sent.push(OwnedDatagram {
                payload,
                src: SocketAddrV4::new(harness::SOURCE, EGRESS_PORT),
                dst: SocketAddrV4::new(harness::GROUP, port),
                role,
                recv_ts_ns: self.recv_ts_ns,
                recv_ts_kind: RecvTsKind::KernelSoftware,
                drop_delta: 0,
                ttl: Some(4),
                link_headers: None,
                wire_payload_len,
            });
            self.recv_ts_ns += 1_000;
        }
    }

    fn run(&mut self, span: Duration) {
        for _ in 0..span.as_nanos() / TICK.as_nanos() {
            self.h.clock.advance(TICK);
            if let Some(exit) = self.h.publisher.tick() {
                panic!("the publisher exited: {exit:?}");
            }
            self.drain();
        }
    }

    /// One poll, fetched now: the adapter states its pass, then the input
    /// drains.
    fn poll(&mut self, script: &str) {
        let fetched = self.now_ns();
        self.adapter.poll(script, fetched, &mut self.h.publisher);
        EventSink::drained(&mut self.h.publisher);
        self.polls.push((script.to_owned(), fetched));
        self.drain();
    }

    /// The teardown, and what was recorded.
    fn finish(mut self) -> Recording {
        self.h.publisher.shut_down(Exit::Signal);
        self.drain();
        Recording {
            sent: self.sent,
            polls: self.polls,
        }
    }
}

/// What a recorder host joined to the feed's two port roles kept, and the
/// polls the venue answered.
struct Recording {
    sent: Vec<OwnedDatagram>,
    polls: Vec<(String, u64)>,
}

impl Recording {
    fn archive(&self) -> Recorded {
        let joins = [
            (PortRole::Mktdata, harness::PERP_STATS_MKTDATA_PORT),
            (PortRole::Refdata, harness::PERP_STATS_REFDATA_PORT),
        ]
        .into_iter()
        .map(|(role, port)| RoleJoin {
            role,
            group: harness::GROUP,
            port,
            interface: Some(JOIN_INTERFACE.to_owned()),
            source: Some(JOIN_SOURCE),
        })
        .collect();
        record_joined_as(joins, PerpStatsFeed::NAME, |writer| {
            for dg in &self.sent {
                Sink::write(writer, &dg.as_recorded())
                    .expect("the write path never fails the caller");
            }
            self.sent.len() as u64
        })
    }

    /// The archive, read back: what the judge reads.
    fn read_back(&self) -> Vec<OwnedDatagram> {
        let archive = self.archive();
        let read: Vec<OwnedDatagram> = dz_recorder_replay::ArchiveSource::open(&archive.object)
            .expect("opens")
            .collect();
        assert_eq!(read.len(), self.sent.len(), "the archive is whole");
        read
    }

    fn count(&self, type_id: u8) -> u64 {
        self.sent
            .iter()
            .filter_map(|dg| Datagram::decode(&dg.payload, MAGIC_PERP_STATS).ok())
            .flat_map(|datagram| {
                datagram
                    .messages()
                    .map(|message| message.type_id)
                    .collect::<Vec<_>>()
            })
            .filter(|id| *id == type_id)
            .count() as u64
    }
}

/// The scenarios, in one run: three polls one interval apart, after a lap
/// of reference data. A perpetual is listed between the first and the
/// second; the second response omits one perpetual, which is still sent
/// with every value unavailable; the third states a day's notional the wire
/// cannot carry, which is published unavailable. Some values are absent on
/// every pass (see `harness::perp_stats_stated`).
fn one_run() -> Recording {
    let dir = tempfile::tempdir().expect("a state directory");
    let eras = EraStore::open(dir.path()).expect("an era store");
    let mut session = Session::start(&eras);
    session.run(CYCLE);
    session.poll("");
    session.run(POLL_INTERVAL);
    session.adapter.list_another(LISTED_LATER);
    session.h.publisher.poll_listings_now(&mut session.adapter);
    assert_eq!(session.adapter.handles().len(), PERPETUALS + 1);
    session.drain();
    session.poll("omit 5");
    session.run(POLL_INTERVAL);
    session.poll("notional 3 1234.567");
    let refused = session.h.publisher.refusals().too_precise;
    assert_eq!(refused, 1, "the notional is counted");
    session.run(CYCLE);
    session.finish()
}

// ---------------------------------------------------------------------------
// The judge
// ---------------------------------------------------------------------------

/// One rule's verdict: how many opportunities it judged and what it found.
#[derive(Debug)]
struct Judgement {
    rule: &'static str,
    judged: usize,
    findings: Vec<String>,
}

impl Judgement {
    const fn new(rule: &'static str) -> Self {
        Self {
            rule,
            judged: 0,
            findings: Vec::new(),
        }
    }
}

/// `Magic` at 0, `Schema Version` at 2, `Sequence Number` at 4 and `Reset
/// Count` at 21, at this file's own offsets (the family's header table).
fn header_fields(payload: &[u8]) -> (u16, u8, u64, u8) {
    (
        u16::from_le_bytes([payload[0], payload[1]]),
        payload[2],
        u64::from_le_bytes(payload[4..12].try_into().expect("eight bytes")),
        payload[21],
    )
}

/// Every message of every datagram the judge can decode, as `(datagram
/// index, role, type_id, bytes)`, in archive order.
fn messages(wire: &[OwnedDatagram]) -> Vec<(usize, PortRole, u8, Vec<u8>)> {
    wire.iter()
        .enumerate()
        .filter_map(|(index, dg)| {
            let datagram = Datagram::decode(&dg.payload, MAGIC_PERP_STATS).ok()?;
            Some(
                datagram
                    .messages()
                    .map(|message| (index, dg.role, message.type_id, message.bytes.to_vec()))
                    .collect::<Vec<_>>(),
            )
        })
        .flatten()
        .collect()
}

/// Every definition on refdata, by `Instrument ID`, the first one kept.
fn definitions(wire: &[OwnedDatagram]) -> BTreeMap<u32, InstrumentDefinition> {
    let mut defined = BTreeMap::new();
    for (_, _, type_id, bytes) in messages(wire) {
        if type_id == TYPE_DEFINITION {
            let definition = InstrumentDefinition::decode(&bytes, SCHEMA_VERSION).expect("decodes");
            defined
                .entry(definition.instrument_id)
                .or_insert(definition);
        }
    }
    defined
}

/// Every `PerpStats` on mktdata, with its datagram's index and its bytes.
fn perp_stats(wire: &[OwnedDatagram]) -> Vec<(usize, PerpStats, Vec<u8>)> {
    messages(wire)
        .into_iter()
        .filter(|(_, role, type_id, _)| *role == PortRole::Mktdata && *type_id == TYPE_PERP_STATS)
        .map(|(index, _, _, bytes)| (index, PerpStats::decode(&bytes).expect("decodes"), bytes))
        .collect()
}

/// The passes, by `Source Timestamp`, in the order each first appears: each
/// pass's messages with their datagram indices.
fn passes(wire: &[OwnedDatagram]) -> Vec<(u64, Vec<(usize, PerpStats)>)> {
    let mut out: Vec<(u64, Vec<(usize, PerpStats)>)> = Vec::new();
    for (index, message, _) in perp_stats(wire) {
        match out.iter_mut().find(|(ts, _)| *ts == message.fetched_ts_ns) {
            Some((_, pass)) => pass.push((index, message)),
            None => out.push((message.fetched_ts_ns, vec![(index, message)])),
        }
    }
    out
}

/// `PS.FRAMING`.
fn framing(wire: &[OwnedDatagram]) -> Judgement {
    let mut judgement = Judgement::new("PS.FRAMING");
    let mut next: BTreeMap<&'static str, u64> = BTreeMap::new();
    let mut eras = BTreeSet::new();
    for dg in wire {
        judgement.judged += 1;
        let (magic, version, sequence, era) = header_fields(&dg.payload);
        if magic != MAGIC_PERP_STATS || version != SCHEMA_VERSION {
            judgement.findings.push(format!(
                "a {} datagram has magic {magic:#06x} and Schema Version {version}",
                dg.role.as_str()
            ));
        }
        let expected = next.entry(dg.role.as_str()).or_insert(0);
        if sequence != *expected {
            judgement.findings.push(format!(
                "{} Sequence Number {sequence} where {expected} was next",
                dg.role.as_str()
            ));
        }
        *expected = sequence + 1;
        eras.insert(era);
    }
    if eras.len() > 1 {
        judgement
            .findings
            .push(format!("one run states Reset Counts {eras:?}"));
    }
    judgement
}

/// `PS.MEMBERSHIP`.
fn membership(wire: &[OwnedDatagram]) -> Judgement {
    let mut judgement = Judgement::new("PS.MEMBERSHIP");
    for (index, dg) in wire.iter().enumerate() {
        if Datagram::decode(&dg.payload, MAGIC_PERP_STATS).is_err() {
            judgement
                .findings
                .push(format!("datagram {index} does not decode"));
        }
    }
    for (index, role, type_id, bytes) in messages(wire) {
        judgement.judged += 1;
        let table: &[(u8, usize)] = match role {
            PortRole::Mktdata => &MKTDATA,
            PortRole::Refdata => &REFDATA,
            PortRole::Snapshot => &[],
        };
        match table.iter().find(|(id, _)| *id == type_id) {
            Some((_, size)) if *size == bytes.len() => {}
            Some((_, size)) => judgement.findings.push(format!(
                "datagram {index}: {type_id:#04x} is {} bytes, not {size}",
                bytes.len()
            )),
            None => judgement.findings.push(format!(
                "datagram {index}: {type_id:#04x} on {}",
                role.as_str()
            )),
        }
    }
    judgement
}

/// `PS.SCOPE`.
fn scope(wire: &[OwnedDatagram]) -> Judgement {
    let mut judgement = Judgement::new("PS.SCOPE");
    let defined = definitions(wire);
    for definition in defined.values() {
        judgement.judged += 1;
        if definition.asset_class != ASSET_CLASS_PERPETUAL {
            judgement.findings.push(format!(
                "instrument {} is defined with Asset Class {}",
                definition.instrument_id, definition.asset_class
            ));
        }
    }
    for (index, message, _) in perp_stats(wire) {
        judgement.judged += 1;
        match defined.get(&message.instrument_id) {
            Some(definition) if definition.source_id == message.source_id => {}
            Some(definition) => judgement.findings.push(format!(
                "datagram {index}: instrument {} under Source ID {}, defined under {}",
                message.instrument_id, message.source_id, definition.source_id
            )),
            None => judgement.findings.push(format!(
                "datagram {index}: instrument {} is never defined",
                message.instrument_id
            )),
        }
    }
    judgement
}

/// `PS.FULL_PASS`.
///
/// The latest `Instrument Count` is the last manifest on refdata before the
/// pass's first datagram. The pass holds as many instruments as that count,
/// each once, and it holds the published set as far as the wire shows it:
/// every instrument defined on refdata up to that manifest, and none that
/// refdata never defines. A short pass names what it lacks; a pass that swaps
/// one perpetual for an instrument never defined names both.
///
/// Not an exact comparison with the set defined up to the manifest. A
/// listing sends its manifest at once and its definition on the cycle, so the
/// pass after a listing holds an instrument refdata defines only later. This
/// run delists nothing, so every definition sent stays in the set.
fn full_pass(wire: &[OwnedDatagram]) -> Judgement {
    let mut judgement = Judgement::new("PS.FULL_PASS");
    let manifests: Vec<(usize, u32)> = messages(wire)
        .into_iter()
        .filter(|(_, role, type_id, _)| *role == PortRole::Refdata && *type_id == TYPE_MANIFEST)
        .map(|(index, _, _, bytes)| {
            (
                index,
                ManifestSummary::decode(&bytes)
                    .expect("decodes")
                    .instrument_count,
            )
        })
        .collect();
    // Each definition's datagram, in archive order.
    let defined_at: Vec<(usize, u32)> = messages(wire)
        .into_iter()
        .filter(|(_, role, type_id, _)| *role == PortRole::Refdata && *type_id == TYPE_DEFINITION)
        .map(|(index, _, _, bytes)| {
            (
                index,
                InstrumentDefinition::decode(&bytes, SCHEMA_VERSION)
                    .expect("decodes")
                    .instrument_id,
            )
        })
        .collect();
    let ever: BTreeSet<u32> = defined_at.iter().map(|(_, id)| *id).collect();
    for (fetched, pass) in &passes(wire) {
        judgement.judged += 1;
        let first = pass.iter().map(|(index, _)| *index).min().unwrap_or(0);
        let latest = manifests.iter().rfind(|(index, _)| *index < first);
        let mut held = BTreeSet::new();
        for (_, message) in pass {
            if !held.insert(message.instrument_id) {
                judgement.findings.push(format!(
                    "pass {fetched}: instrument {} twice",
                    message.instrument_id
                ));
            }
        }
        match latest {
            Some(&(manifest, count)) => {
                // What refdata had defined by that manifest is in the pass,
                // and what the pass holds is defined on refdata.
                let defined: BTreeSet<u32> = defined_at
                    .iter()
                    .filter(|(index, _)| *index <= manifest)
                    .map(|(_, instrument_id)| *instrument_id)
                    .collect();
                let missing: Vec<u32> = defined.difference(&held).copied().collect();
                let undefined: Vec<u32> = held.difference(&ever).copied().collect();
                if count as usize != pass.len() || !missing.is_empty() || !undefined.is_empty() {
                    judgement.findings.push(format!(
                        "pass {fetched}: {} messages where the Instrument Count is {count}; \
                         missing {missing:?}; not defined {undefined:?}",
                        pass.len()
                    ));
                }
            }
            None => judgement
                .findings
                .push(format!("pass {fetched}: no manifest before it")),
        }
    }
    judgement
}

/// `PS.CADENCE`.
fn cadence(wire: &[OwnedDatagram], interval: Duration) -> Judgement {
    let mut judgement = Judgement::new("PS.CADENCE");
    let interval = u64::try_from(interval.as_nanos()).expect("small");
    let passes = passes(wire);
    for pair in passes.windows(2) {
        judgement.judged += 1;
        let ((earlier, before), (later, after)) = (&pair[0], &pair[1]);
        if later.saturating_sub(*earlier) != interval {
            judgement.findings.push(format!(
                "passes {earlier} and {later} are {} ns apart",
                later.saturating_sub(*earlier)
            ));
        }
        let last = before.iter().map(|(index, _)| *index).max().unwrap_or(0);
        let first = after.iter().map(|(index, _)| *index).min().unwrap_or(0);
        if last >= first {
            judgement.findings.push(format!(
                "pass {later} begins in datagram {first}, before pass {earlier} ends in {last}"
            ));
        }
    }
    judgement
}

/// A stated value on the wire, scaled by this file's own reading: the raw
/// integer at `exponent`, or `0` where the value is absent or cannot be
/// carried exactly. `signed` says whether the wire field is an `i64`.
fn on_wire(value: Option<Scalar<'_>>, exponent: i8, signed: bool) -> i128 {
    let Some(value) = value else {
        return 0;
    };
    let (mantissa, scale): (i128, i32) = match value {
        Scalar::Fixed { mantissa, exponent } => (i128::from(mantissa), i32::from(exponent)),
        Scalar::Text(text) => {
            let (negative, digits) = match text.strip_prefix('-') {
                Some(rest) => (true, rest),
                None => (false, text),
            };
            let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
            let joined = format!("{whole}{fraction}");
            let Ok(magnitude) = joined.parse::<i128>() else {
                return 0;
            };
            let places = i32::try_from(fraction.len()).expect("short");
            (if negative { -magnitude } else { magnitude }, -places)
        }
    };
    let shift = scale - i32::from(exponent);
    let raw = if shift >= 0 {
        mantissa * 10_i128.pow(shift.unsigned_abs())
    } else {
        let divisor = 10_i128.pow(shift.unsigned_abs());
        if mantissa % divisor != 0 {
            return 0;
        }
        mantissa / divisor
    };
    let fits = if signed {
        i64::try_from(raw).is_ok()
    } else {
        u64::try_from(raw).is_ok()
    };
    if fits {
        raw
    } else {
        0
    }
}

/// What the venue stated for the `index`th perpetual in the poll whose
/// script was `script`, fetched at `fetched`, as the harness adapter states
/// it.
fn stated<'a>(script: &'a str, index: usize, fetched: u64) -> dz_adapter_core::PerpStats<'a> {
    let mut stats = harness::perp_stats_stated(index, fetched);
    for line in script.lines() {
        let words: Vec<&str> = line.split_whitespace().collect();
        match words.as_slice() {
            ["omit", at] if at.parse() == Ok(index) => {
                return dz_adapter_core::PerpStats::fetched_at(fetched);
            }
            ["notional", at, value] if at.parse() == Ok(index) => {
                stats.day_notional_volume = Some(Scalar::text(value));
            }
            _ => {}
        }
    }
    stats
}

/// `PS.RELAY`.
fn relay(wire: &[OwnedDatagram], polls: &[(String, u64)]) -> Judgement {
    let mut judgement = Judgement::new("PS.RELAY");
    let defined = definitions(wire);
    for (index, message, bytes) in perp_stats(wire) {
        judgement.judged += 1;
        let at = format!("datagram {index}, instrument {}", message.instrument_id);
        if bytes[11] != 0 {
            judgement
                .findings
                .push(format!("{at}: byte 11 is {}", bytes[11]));
        }
        let Some((script, _)) = polls.iter().find(|(_, ts)| *ts == message.fetched_ts_ns) else {
            judgement.findings.push(format!(
                "{at}: fetched at {}, which no poll was",
                message.fetched_ts_ns
            ));
            continue;
        };
        let Some(definition) = defined.get(&message.instrument_id) else {
            judgement.findings.push(format!("{at}: no definition"));
            continue;
        };
        let symbol = String::from_utf8_lossy(&definition.symbol);
        let Some(listed) = symbol
            .trim_end_matches('\0')
            .strip_prefix("PERP-")
            .and_then(|n| n.parse::<usize>().ok())
        else {
            judgement.findings.push(format!("{at}: symbol {symbol}"));
            continue;
        };
        let s = stated(script, listed, message.fetched_ts_ns);
        let (px, qty) = (definition.price_exponent, definition.qty_exponent);
        let expected: [(&str, i128, i128); 16] = [
            (
                "funding_interval_hours",
                i128::from(message.funding_interval_hours),
                s.funding_interval_hours.map_or(0, |h| i128::from(h.get())),
            ),
            (
                "fetched_ts_ns",
                i128::from(message.fetched_ts_ns),
                i128::from(s.fetched_ts_ns),
            ),
            (
                "mark_price_raw",
                i128::from(message.mark_price_raw),
                on_wire(s.mark_px, px, true),
            ),
            (
                "oracle_price_raw",
                i128::from(message.oracle_price_raw),
                on_wire(s.oracle_px, px, true),
            ),
            (
                "mid_price_raw",
                i128::from(message.mid_price_raw),
                on_wire(s.mid_px, px, true),
            ),
            (
                "prev_day_price_raw",
                i128::from(message.prev_day_price_raw),
                on_wire(s.prev_day_px, px, true),
            ),
            (
                "impact_bid_price_raw",
                i128::from(message.impact_bid_price_raw),
                on_wire(s.impact_bid_px, px, true),
            ),
            (
                "impact_ask_price_raw",
                i128::from(message.impact_ask_price_raw),
                on_wire(s.impact_ask_px, px, true),
            ),
            (
                "open_interest_raw",
                i128::from(message.open_interest_raw),
                on_wire(s.open_interest, qty, false),
            ),
            (
                "day_base_volume_raw",
                i128::from(message.day_base_volume_raw),
                on_wire(s.day_base_volume, qty, false),
            ),
            (
                "day_notional_volume_raw",
                i128::from(message.day_notional_volume_raw),
                on_wire(s.day_notional_volume, NOTIONAL_EXPONENT, false),
            ),
            (
                "funding_raw",
                i128::from(message.funding_raw),
                on_wire(s.funding, RATE_EXPONENT, true),
            ),
            (
                "predicted_funding_raw",
                i128::from(message.predicted_funding_raw),
                on_wire(s.predicted_funding, RATE_EXPONENT, true),
            ),
            (
                "premium_raw",
                i128::from(message.premium_raw),
                on_wire(s.premium, RATE_EXPONENT, true),
            ),
            (
                "next_funding_time_ns",
                i128::from(message.next_funding_time_ns),
                s.next_funding_ts_ns.map_or(0, |t| i128::from(t.get())),
            ),
            (
                "source_id",
                i128::from(message.source_id),
                i128::from(definition.source_id),
            ),
        ];
        for (field, got, want) in expected {
            if got != want {
                judgement
                    .findings
                    .push(format!("{at}: {field} is {got}, the venue stated {want}"));
            }
        }
    }
    judgement
}

/// Every rule, over one archive.
fn judge(wire: &[OwnedDatagram], polls: &[(String, u64)]) -> [Judgement; 6] {
    [
        framing(wire),
        membership(wire),
        scope(wire),
        full_pass(wire),
        cadence(wire, POLL_INTERVAL),
        relay(wire, polls),
    ]
}

/// The findings of every rule but `rule`, which a planted violation must
/// leave clean.
fn others(judgements: &[Judgement], rule: &str) -> Vec<String> {
    judgements
        .iter()
        .filter(|judgement| judgement.rule != rule)
        .flat_map(|judgement| {
            judgement
                .findings
                .iter()
                .map(move |finding| format!("{}: {finding}", judgement.rule))
        })
        .collect()
}

fn findings_of<'a>(judgements: &'a [Judgement], rule: &str) -> &'a [String] {
    &judgements
        .iter()
        .find(|judgement| judgement.rule == rule)
        .expect("a rule of the judge")
        .findings
}

// ---------------------------------------------------------------------------
// Planting a violation
// ---------------------------------------------------------------------------

/// The index of the mktdata datagram that carries the `PerpStats` of
/// instrument `instrument_id` in the pass fetched at `fetched`.
fn datagram_of(wire: &[OwnedDatagram], fetched: u64, instrument_id: u32) -> usize {
    perp_stats(wire)
        .into_iter()
        .find(|(_, message, _)| {
            message.fetched_ts_ns == fetched && message.instrument_id == instrument_id
        })
        .map(|(index, ..)| index)
        .expect("the pass holds the instrument")
}

/// Restate one `PerpStats`'s `Instrument ID`, at 4 of the message, as `to`.
fn restate_instrument(dg: &mut OwnedDatagram, instrument_id: u32, to: u32) {
    let mut at = 24;
    while at < dg.payload.len() {
        let length = usize::from(dg.payload[at + 1]);
        if dg.payload[at] == TYPE_PERP_STATS
            && u32::from_le_bytes(dg.payload[at + 4..at + 8].try_into().expect("four bytes"))
                == instrument_id
        {
            dg.payload[at + 4..at + 8].copy_from_slice(&to.to_le_bytes());
            return;
        }
        at += length;
    }
    panic!("instrument {instrument_id} is not in this datagram");
}

/// Remove one `PerpStats` from its datagram, rewriting `Msg Count` at 20 and
/// `Datagram Length` at 22.
fn remove_message(dg: &mut OwnedDatagram, instrument_id: u32) {
    let header = 24;
    let mut at = header;
    while at < dg.payload.len() {
        // `Type` at 0 and `Length` at 1 of each message's own header.
        let length = usize::from(dg.payload[at + 1]);
        if dg.payload[at] == TYPE_PERP_STATS
            && u32::from_le_bytes(dg.payload[at + 4..at + 8].try_into().expect("four bytes"))
                == instrument_id
        {
            dg.payload.drain(at..at + length);
            dg.payload[20] -= 1;
            let total = u16::try_from(dg.payload.len()).expect("small");
            dg.payload[22..24].copy_from_slice(&total.to_le_bytes());
            dg.wire_payload_len = u32::from(total);
            return;
        }
        at += length;
    }
    panic!("instrument {instrument_id} is not in this datagram");
}

// ---------------------------------------------------------------------------
// The tests
// ---------------------------------------------------------------------------

/// A recorded run passes every rule of the local judge, and each rule judged
/// something: no rule passes by having nothing to look at.
///
/// **The revert:** in the publisher's branch, state `mark_price_raw` from
/// the oracle price. `PS.RELAY` reports it.
#[test]
fn a_recorded_run_passes_every_rule_of_the_local_judge() {
    let recording = one_run();
    let wire = recording.read_back();
    let judgements = judge(&wire, &recording.polls);
    for judgement in &judgements {
        assert!(judgement.judged > 0, "{} judged nothing", judgement.rule);
        assert!(
            judgement.findings.is_empty(),
            "{}: {:#?}",
            judgement.rule,
            judgement.findings
        );
    }
    let passes = passes(&wire);
    let sizes: Vec<usize> = passes.iter().map(|(_, pass)| pass.len()).collect();
    assert_eq!(sizes, [12, 13, 13], "three passes, one listed between");
}

/// One `PerpStats` removed from one pass fails `PS.FULL_PASS`, which names
/// the instrument and the pass. Every other rule stays clean.
///
/// **The revert:** group passes by datagram instead of by `Source
/// Timestamp`. Every pass of more than one datagram is reported.
#[test]
fn a_pass_missing_one_perpetual_fails_the_full_pass_rule() {
    let recording = one_run();
    let mut wire = recording.read_back();
    let (fetched, _) = passes(&wire)[2].clone();
    let index = datagram_of(&wire, fetched, 4);
    remove_message(&mut wire[index], 4);

    let judgements = judge(&wire, &recording.polls);
    let found = findings_of(&judgements, "PS.FULL_PASS");
    assert_eq!(found.len(), 1, "{found:#?}");
    assert!(
        found[0].contains(&format!("pass {fetched}")),
        "{}",
        found[0]
    );
    assert!(found[0].contains("missing [4]"), "{}", found[0]);
    assert!(
        others(&judgements, "PS.FULL_PASS").is_empty(),
        "{:#?}",
        others(&judgements, "PS.FULL_PASS")
    );
}

/// A whole mktdata datagram of one pass removed, and every later mktdata
/// datagram renumbered down by one, keeps `PS.FRAMING` clean: the series is
/// dense again. `PS.FULL_PASS` still reports the pass, by its count against
/// the manifest's `Instrument Count`.
///
/// **The revert:** skip the count against `Instrument Count`. The short
/// pass passes.
#[test]
fn a_dropped_datagram_renumbered_down_still_fails_the_full_pass_rule() {
    let recording = one_run();
    let mut wire = recording.read_back();
    let (fetched, _) = passes(&wire)[2].clone();
    let dropped = datagram_of(&wire, fetched, 1);
    wire.remove(dropped);
    for dg in wire[dropped..]
        .iter_mut()
        .filter(|dg| dg.role == PortRole::Mktdata)
    {
        let (_, _, sequence, _) = header_fields(&dg.payload);
        dg.payload[4..12].copy_from_slice(&(sequence - 1).to_le_bytes());
    }

    let judgements = judge(&wire, &recording.polls);
    assert!(
        findings_of(&judgements, "PS.FRAMING").is_empty(),
        "{:#?}",
        findings_of(&judgements, "PS.FRAMING")
    );
    let found = findings_of(&judgements, "PS.FULL_PASS");
    assert_eq!(found.len(), 1, "{found:#?}");
    assert!(
        found[0].contains(&format!("pass {fetched}: 4 messages")),
        "{}",
        found[0]
    );
}

/// One perpetual of one pass swapped for an instrument refdata never
/// defines keeps the pass's count, and still fails `PS.FULL_PASS`. Swapped
/// in the last pass, the finding names the perpetual the pass lacks and the
/// instrument it should not hold. Swapped in the pass after the listing, for
/// the perpetual whose definition is still to come, nothing defined by the
/// manifest is missing, and the finding names the undefined one alone.
///
/// **The revert:** judge the pass by its count and its duplicates alone. Both
/// swapped passes pass. Dropping only the check against what refdata never
/// defines passes the second.
#[test]
fn a_pass_that_swaps_a_perpetual_for_an_undefined_instrument_fails_the_full_pass_rule() {
    let recording = one_run();
    for (pass, swapped, missing) in [(2, 4, "missing [4]"), (1, 13, "missing []")] {
        let mut wire = recording.read_back();
        let (fetched, _) = passes(&wire)[pass].clone();
        let index = datagram_of(&wire, fetched, swapped);
        restate_instrument(&mut wire[index], swapped, 99);
        assert!(!definitions(&wire).contains_key(&99));

        let judgements = judge(&wire, &recording.polls);
        let found = findings_of(&judgements, "PS.FULL_PASS");
        assert_eq!(found.len(), 1, "{found:#?}");
        assert!(
            found[0].contains(&format!("pass {fetched}: 13 messages")),
            "{}",
            found[0]
        );
        assert!(found[0].contains(missing), "{}", found[0]);
        assert!(found[0].contains("not defined [99]"), "{}", found[0]);
    }
}

/// A definition planted with `Asset Class` 1, spot, fails `PS.SCOPE`: a
/// perp-stats channel defines perpetuals only.
///
/// **The revert:** drop the asset-class check from `PS.SCOPE`. The spot
/// definition passes.
#[test]
fn a_spot_definition_fails_the_scope_rule() {
    let recording = one_run();
    let mut wire = recording.read_back();
    let (index, offset) = wire
        .iter()
        .enumerate()
        .filter(|(_, dg)| dg.role == PortRole::Refdata)
        .find_map(|(index, dg)| {
            let datagram = Datagram::decode(&dg.payload, MAGIC_PERP_STATS).ok()?;
            let mut at = 24;
            for message in datagram.messages() {
                if message.type_id == TYPE_DEFINITION {
                    return Some((index, at));
                }
                at += message.bytes.len();
            }
            None
        })
        .expect("a definition on refdata");
    let definition =
        InstrumentDefinition::decode(&wire[index].payload[offset..offset + 130], SCHEMA_VERSION)
            .expect("decodes");
    let planted = InstrumentDefinition {
        asset_class: 1,
        ..definition
    };
    let mut bytes = vec![0_u8; 130];
    dz_edge_core::AppMessage::encode_into(&planted, &mut bytes);
    wire[index].payload[offset..offset + 130].copy_from_slice(&bytes);

    let judgements = judge(&wire, &recording.polls);
    let found = findings_of(&judgements, "PS.SCOPE");
    assert_eq!(found.len(), 1, "{found:#?}");
    assert!(found[0].contains("Asset Class 1"), "{}", found[0]);
}

/// Every recorder crate reads the recording to the end. The wire walk asked
/// for this feed's magic counts each `PerpStats` as an unknown type and
/// decodes the reference data; asked for another feed's, it counts every
/// datagram as foreign. The re-lowering of the venue's polls counts each
/// event as not lowerable. Nothing panics.
///
/// **The revert:** absorb with `MAGIC_TOB` in the first walk. Every datagram
/// is counted as another feed's.
#[test]
fn every_recorder_crate_counts_each_perp_stats_message() {
    let recording = one_run();
    let archive = recording.archive();
    let messages = recording.count(TYPE_PERP_STATS);
    assert_eq!(messages, 12 + 13 + 13);

    let mut source = dz_recorder_replay::ArchiveSource::open(&archive.object).expect("opens");
    let mut capture = dz_recorder_relower::WireCapture::new();
    capture
        .absorb(&mut source, MAGIC_PERP_STATS)
        .expect("the archive is whole");
    let skipped = capture.skipped();
    assert_eq!(skipped.foreign_magic, 0, "{skipped:?}");
    assert_eq!(skipped.undecodable, 0, "{skipped:?}");
    assert_eq!(skipped.unknown_type, messages, "{skipped:?}");
    assert_eq!(
        capture.source_id().map(|id| id.get()).ok(),
        Some(harness::SOURCE_ID),
        "the reference data was decoded"
    );

    let mut source = dz_recorder_replay::ArchiveSource::open(&archive.object).expect("opens");
    let mut foreign = dz_recorder_relower::WireCapture::new();
    foreign
        .absorb(&mut source, dz_edge_tob::MAGIC_TOB)
        .expect("the archive is whole");
    assert_eq!(
        foreign.skipped().foreign_magic,
        recording.sent.len() as u64,
        "{:?}",
        foreign.skipped()
    );

    let mut payloads = dz_recorder_relower::PayloadLog::new();
    for (text, recv_ts_ns) in &recording.polls {
        payloads.push(text.as_bytes(), *recv_ts_ns, UPSTREAM);
    }
    let symbols: Vec<String> = (0..=PERPETUALS).map(|n| format!("PERP-{n}")).collect();
    let symbols: Vec<&str> = symbols.iter().map(String::as_str).collect();
    let mut venue = PerpStatsAdapter::new(&symbols);
    let re_lowered = dz_recorder_relower::relower(
        &mut venue,
        &mut payloads,
        capture.refdata(),
        capture.source_id().expect("the definitions state one"),
        &[dz_adapter_core::DEFAULT_SHARD],
    )
    .expect("the payloads are whole");
    assert!(re_lowered.events() > 0);
    assert_eq!(re_lowered.events_not_lowerable(), re_lowered.events());
    assert!(re_lowered.refusals().is_empty());
}
