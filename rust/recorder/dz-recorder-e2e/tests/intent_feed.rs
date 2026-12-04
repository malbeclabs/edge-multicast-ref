//! Order-intent, from the runtime to the rules a recording can show.
//!
//! `dz-conformance` judges no order-intent recording yet, and no Go parser
//! reads the feed (design, Part 2, Decision 16). So this file holds the
//! publisher MUSTs the wire alone can show, read with this suite's own
//! offsets: each datagram's header, each port role's series, which messages
//! each port carries, the order the venue emitted, each message against
//! Part 1's decoder, the account-wide message's fields, the reference data
//! behind every instrument, a restart, and every recorder crate reading the
//! recording to the end.
//!
//! The runtime is composed through `compose_feeds` over the recording sinks
//! of its own test harness, with a real era store, and driven through its
//! tick on the harness clock. The venue is the harness's intent-stating
//! adapter, fed payloads of its own text. Each scenario records both port
//! roles into one archive.
//!
//! Not a library, on purpose: a second shipped reading of the specification
//! would drift from the real checker. When the checker can judge this feed,
//! this file gains a `conformance` branch, as `order_feed.rs` has, and keeps
//! only what the checker cannot judge.

#![forbid(unsafe_code)]

mod common;
// The runtime's own harness, included rather than copied, as
// `order_feed.rs` includes it.
#[path = "../../../publisher/dz-publisher-runtime/tests/harness/mod.rs"]
mod harness;

use std::net::SocketAddrV4;
use std::time::Duration;

use common::{record_joined_as, Recorded, EGRESS_PORT, JOIN_INTERFACE, JOIN_SOURCE};
use dz_adapter_core::{Adapter, ConnectionId, EventSink, Payload};
use dz_edge_core::{AppMessage, Datagram, DatagramHeader, Feed, PortRole};
use dz_edge_order_intent::{
    OrderCancel, OrderCancelByClientId, OrderIntent, OrderModify, OrderNew, ScheduleCancel,
    MAGIC_ORDER_INTENT, NO_INSTRUMENT,
};
use dz_edge_refdata::{InstrumentDefinition, ManifestSummary};
use dz_publisher_egress::EraStore;
use dz_publisher_runtime::run::TICK;
use dz_publisher_runtime::Exit;
use dz_recorder_archive::writer::RoleJoin;
use dz_recorder_core::{RecvTsKind, Sink};
use dz_recorder_replay::OwnedDatagram;
use harness::{Harness, IntentAdapter};

const SYMBOLS: [&str; 3] = ["INTENT-1", "INTENT-2", "INTENT-3"];

/// One lap of the definition cycle.
const CYCLE: Duration = Duration::from_secs(3);

/// The connection every payload arrives on.
const UPSTREAM: ConnectionId = ConnectionId::new("upstream");

const SCHEMA_VERSION: u8 = 3;
const TYPE_HEARTBEAT: u8 = 0x01;
const TYPE_DEFINITION: u8 = 0x02;
const TYPE_END_OF_SESSION: u8 = 0x06;
const TYPE_MANIFEST: u8 = 0x07;
const TYPE_ORDER_NEW: u8 = 0x30;
const TYPE_ORDER_CANCEL: u8 = 0x31;
const TYPE_CANCEL_BY_CLIENT_ID: u8 = 0x32;
const TYPE_ORDER_MODIFY: u8 = 0x33;
const TYPE_SCHEDULE_CANCEL: u8 = 0x34;
const INTENTS: [u8; 5] = [
    TYPE_ORDER_NEW,
    TYPE_ORDER_CANCEL,
    TYPE_CANCEL_BY_CLIENT_ID,
    TYPE_ORDER_MODIFY,
    TYPE_SCHEDULE_CANCEL,
];

/// The datagram header's fields, at this suite's own offsets (the family's
/// header table): `Magic` at 0, `Schema Version` at 2, `Channel ID` at 3,
/// `Sequence Number` at 4, `Reset Count` at 21.
fn header_fields(payload: &[u8]) -> (u16, u8, u8, u8, u64) {
    (
        u16::from_le_bytes([payload[0], payload[1]]),
        payload[2],
        payload[3],
        payload[21],
        u64::from_le_bytes(payload[4..12].try_into().expect("eight bytes")),
    )
}

/// One port role of the feed: where the runtime sends it and what it sent.
struct Tap {
    role: PortRole,
    port: u16,
    recorder: harness::Recorder,
    taken: usize,
}

/// A publisher of order-intent over the harness, the venue it reads, and
/// what it sent, in the order it sent it.
struct Session {
    h: Harness,
    adapter: IntentAdapter,
    taps: Vec<Tap>,
    sent: Vec<OwnedDatagram>,
    payloads: Vec<(String, u64)>,
    recv_ts_ns: u64,
}

impl Session {
    /// A process composed over `eras`, listing [`SYMBOLS`], its clock at
    /// `at_ns` or later, and its captured receive stamps from `recv_ts_ns`.
    fn start(eras: &EraStore, at_ns: u64, recv_ts_ns: u64) -> Self {
        let feed = dz_publisher_runtime::Feed {
            definition_cycle: CYCLE,
            ..harness::vector_intent_feed()
        };
        let h = harness::harness_composed(&[feed], eras);
        let now = dz_publisher_refdata::Clock::unix_ns(&h.clock);
        if at_ns > now {
            h.clock.advance(Duration::from_nanos(at_ns - now));
        }
        let intent = h.intent.as_ref().expect("an order-intent feed");
        let taps = [
            (
                PortRole::Mktdata,
                harness::INTENT_MKTDATA_PORT,
                intent.mktdata.clone(),
            ),
            (
                PortRole::Refdata,
                harness::INTENT_REFDATA_PORT,
                intent.refdata.clone(),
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
        let mut session = Self {
            h,
            adapter: IntentAdapter::new(&SYMBOLS),
            taps,
            sent: Vec::new(),
            payloads: Vec::new(),
            recv_ts_ns,
        };
        assert!(session.h.publisher.poll_listings(&mut session.adapter));
        assert_eq!(session.adapter.handles().len(), SYMBOLS.len());
        session.drain();
        session
    }

    fn now_ns(&self) -> u64 {
        dz_publisher_refdata::Clock::unix_ns(&self.h.clock)
    }

    /// What every port role sent since the last drain, in the order the
    /// harness's global count says it was sent.
    fn drain(&mut self) {
        self.recv_ts_ns = self.recv_ts_ns.max(self.now_ns());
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

    /// One tick, `TICK` after the last.
    fn tick(&mut self) {
        self.h.clock.advance(TICK);
        if let Some(exit) = self.h.publisher.tick() {
            panic!("the publisher exited: {exit:?}");
        }
        self.drain();
    }

    fn run(&mut self, span: Duration) {
        for _ in 0..span.as_nanos() / TICK.as_nanos() {
            self.tick();
        }
    }

    /// One payload from the venue, through the adapter, and the input
    /// drained after it.
    fn send(&mut self, text: &str) {
        let recv_ts_ns = self.now_ns();
        self.adapter
            .on_payload(
                &Payload {
                    bytes: text.as_bytes(),
                    recv_ts_ns,
                    connection: UPSTREAM,
                },
                &mut self.h.publisher,
            )
            .unwrap_or_else(|e| panic!("the venue refused its own payload {text:?}: {e}"));
        EventSink::drained(&mut self.h.publisher);
        self.payloads.push((text.to_owned(), recv_ts_ns));
        self.drain();
    }

    /// The teardown, and what was recorded.
    fn finish(mut self) -> Recording {
        self.h.publisher.shut_down(Exit::Signal);
        self.drain();
        Recording {
            sent: self.sent,
            payloads: self.payloads,
        }
    }
}

/// What a recorder host joined to the feed's two port roles kept.
struct Recording {
    sent: Vec<OwnedDatagram>,
    payloads: Vec<(String, u64)>,
}

impl Recording {
    fn archive(&self) -> Recorded {
        let joins = [
            (PortRole::Mktdata, harness::INTENT_MKTDATA_PORT),
            (PortRole::Refdata, harness::INTENT_REFDATA_PORT),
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
        record_joined_as(joins, OrderIntent::NAME, |writer| {
            for dg in &self.sent {
                Sink::write(writer, &dg.as_recorded())
                    .expect("the write path never fails the caller");
            }
            self.sent.len() as u64
        })
    }

    fn on(&self, role: PortRole) -> impl Iterator<Item = &OwnedDatagram> {
        self.sent.iter().filter(move |dg| dg.role == role)
    }

    /// Every message on one port role, as `(type_id, bytes)`, in order.
    fn messages(&self, role: PortRole) -> Vec<(u8, Vec<u8>)> {
        self.on(role)
            .flat_map(|dg| {
                Datagram::decode(&dg.payload, MAGIC_ORDER_INTENT)
                    .expect("a datagram of this feed")
                    .messages()
                    .map(|message| (message.type_id, message.bytes.to_vec()))
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    fn count(&self, role: PortRole, type_id: u8) -> u64 {
        self.messages(role)
            .iter()
            .filter(|(id, _)| *id == type_id)
            .count() as u64
    }
}

/// The `Action Tag` and `Instrument ID` of an intent, read with Part 1's
/// decoder: the two cancels and the schedule-cancel place the tag four bytes
/// before the order types do.
fn tag_and_instrument(type_id: u8, bytes: &[u8]) -> (u64, u32) {
    match type_id {
        TYPE_ORDER_NEW => {
            let m = OrderNew::decode(bytes).expect("decodes");
            (m.action_tag, m.instrument_id)
        }
        TYPE_ORDER_CANCEL => {
            let m = OrderCancel::decode(bytes).expect("decodes");
            (m.action_tag, m.instrument_id)
        }
        TYPE_CANCEL_BY_CLIENT_ID => {
            let m = OrderCancelByClientId::decode(bytes).expect("decodes");
            (m.action_tag, m.instrument_id)
        }
        TYPE_ORDER_MODIFY => {
            let m = OrderModify::decode(bytes).expect("decodes");
            (m.action_tag, m.instrument_id)
        }
        TYPE_SCHEDULE_CANCEL => {
            let m = ScheduleCancel::decode(bytes).expect("decodes");
            (m.action_tag, m.instrument_id)
        }
        other => panic!("{other:#04x} is not an intent"),
    }
}

/// The script one run states: the eight canonical intents in one payload,
/// then rounds of new orders across the instruments, each with its own tag,
/// and a dead-man switch set mid-run. Returns each intent's `Action Tag` in
/// the order the venue emitted it.
fn trade(session: &mut Session, era: u64) -> Vec<u64> {
    let canonical: String = (0..8).map(|n| format!("canonical {n}\n")).collect();
    session.send(&canonical);
    let mut emitted: Vec<u64> = harness::canonical::canonical(session.adapter.handles()[0])
        .iter()
        .map(|(_, intent)| intent.action_tag.get())
        .collect();
    for round in 0..4_u64 {
        let mut text = String::new();
        // More than one datagram's worth in one payload, so packing and the
        // MTU are both on the path.
        for k in 0..11_u64 {
            let instrument = k % SYMBOLS.len() as u64;
            let tag = (era << 32) | (round << 16) | k;
            text.push_str(&format!("new {instrument} {tag}\n"));
            emitted.push(tag);
        }
        if round == 2 {
            // The harness tags a schedule-cancel with its trigger time.
            let fires_at_ms = 1_700_000_090_000 + era;
            text.push_str(&format!("schedule {fires_at_ms}\n"));
            emitted.push(fires_at_ms);
        }
        session.send(&text);
        session.run(Duration::from_millis(250));
    }
    emitted
}

/// One run: a lap of reference data, the script, a lap of quiet, the
/// teardown.
fn one_run() -> (Recording, Vec<u64>) {
    let dir = tempfile::tempdir().expect("a state directory");
    let eras = EraStore::open(dir.path()).expect("an era store");
    let mut session = Session::start(&eras, 0, common::FIRST_RECV_TS_NS);
    session.run(CYCLE);
    let emitted = trade(&mut session, 0);
    session.run(CYCLE);
    (session.finish(), emitted)
}

/// Two runs over one era store, recorded into one capture: a restart.
/// Returns the capture and where the second run starts in it.
fn restart() -> (Recording, usize) {
    let dir = tempfile::tempdir().expect("a state directory");
    let eras = EraStore::open(dir.path()).expect("an era store");

    let mut first = Session::start(&eras, 0, common::FIRST_RECV_TS_NS);
    first.run(CYCLE);
    trade(&mut first, 0);
    let ended_at = first.now_ns() + 1_000_000_000;
    let first = first.finish();
    let split = first.sent.len();

    let last = first.sent.last().map_or(0, |dg| dg.recv_ts_ns + 1_000);
    let mut second = Session::start(&eras, ended_at, last);
    second.run(CYCLE);
    trade(&mut second, 1);
    let second = second.finish();

    let mut both = first;
    both.sent.extend(second.sent);
    both.payloads.extend(second.payloads);
    (both, split)
}

/// Every datagram is this feed's: magic `0x494F`, Schema Version 3, `Channel
/// ID` 0, and every message's header `Flags` 0.
///
/// **The revert:** state `INTENT_CHANNEL_ID` as 1 in the harness. Every
/// datagram is on `Channel ID` 1.
#[test]
fn every_datagram_is_the_order_intent_feeds() {
    let (recording, _) = one_run();
    assert!(recording.sent.len() > 10);
    for dg in &recording.sent {
        let (magic, version, channel_id, _, _) = header_fields(&dg.payload);
        assert_eq!(
            (magic, version, channel_id),
            (MAGIC_ORDER_INTENT, SCHEMA_VERSION, 0),
            "{}",
            dg.role.as_str()
        );
        let datagram = Datagram::decode(&dg.payload, MAGIC_ORDER_INTENT).expect("decodes");
        assert!(datagram.messages().all(|message| message.flags == 0));
    }
}

/// Each port role's `Sequence Number` starts at 0 and is dense, and both
/// roles share one `Reset Count`.
///
/// **The revert:** begin the refdata egress one era past the pipeline's in
/// `FeedPipeline::new`. The two roles state two `Reset Count`s.
#[test]
fn each_port_roles_series_is_dense_from_zero_under_one_reset_count() {
    let (recording, _) = one_run();
    let mut eras = std::collections::BTreeSet::new();
    for role in [PortRole::Mktdata, PortRole::Refdata] {
        let headers: Vec<(u8, u64)> = recording
            .on(role)
            .map(|dg| {
                let (.., reset_count, sequence) = header_fields(&dg.payload);
                (reset_count, sequence)
            })
            .collect();
        assert!(headers.len() > 3, "{}", role.as_str());
        let sequence: Vec<u64> = headers.iter().map(|(_, seq)| *seq).collect();
        assert_eq!(
            sequence,
            (0..sequence.len() as u64).collect::<Vec<_>>(),
            "{}",
            role.as_str()
        );
        eras.extend(headers.iter().map(|(era, _)| *era));
    }
    assert_eq!(eras.len(), 1, "one Reset Count across both roles: {eras:?}");
}

/// Mktdata carries only `0x01` and `0x30` to `0x34`; refdata only `0x02` and
/// `0x07`; and no `0x06` is on either, ever, the teardown included.
///
/// The builder refuses most of what this rule forbids, so the rule also
/// holds the codec's own table.
///
/// **The revert:** list `0x06` in `OrderIntent::CARRIES`, sized 12. The
/// teardown sends an `EndOfSession`.
#[test]
fn each_port_carries_only_its_own_messages() {
    let (recording, _) = one_run();
    for (type_id, _) in recording.messages(PortRole::Mktdata) {
        assert!(
            type_id == TYPE_HEARTBEAT || INTENTS.contains(&type_id),
            "{type_id:#04x} on mktdata"
        );
    }
    for (type_id, _) in recording.messages(PortRole::Refdata) {
        assert!(
            type_id == TYPE_DEFINITION || type_id == TYPE_MANIFEST,
            "{type_id:#04x} on refdata"
        );
    }
    for role in [PortRole::Mktdata, PortRole::Refdata] {
        assert_eq!(recording.count(role, TYPE_END_OF_SESSION), 0);
    }
    let last = ManifestSummary::decode(
        &recording
            .messages(PortRole::Refdata)
            .into_iter()
            .rfind(|(type_id, _)| *type_id == TYPE_MANIFEST)
            .expect("a manifest")
            .1,
    )
    .expect("decodes");
    assert_eq!(last.valid, 0, "the final manifest");
}

/// Messages leave in the order the venue emitted them, across payloads and
/// across the datagrams one payload fills.
///
/// **The revert:** emit each payload's intents in reverse in the harness's
/// intent adapter.
#[test]
fn messages_leave_in_the_order_the_adapter_emitted_them() {
    let (recording, emitted) = one_run();
    let on_wire: Vec<u64> = recording
        .messages(PortRole::Mktdata)
        .iter()
        .filter(|(type_id, _)| INTENTS.contains(type_id))
        .map(|(type_id, bytes)| tag_and_instrument(*type_id, bytes).0)
        .collect();
    assert_eq!(on_wire, emitted);
}

/// Every message decodes with Part 1's decoder, states no defect, and
/// re-encodes to its own bytes, so no field the decoder drops, a reserved
/// byte included, carried anything.
///
/// **The revert:** write a byte into `OrderNew`'s reserved offset 19 of one
/// recorded message before the check.
#[test]
fn every_message_decodes_and_re_encodes_to_its_own_bytes() {
    fn round_trip<M: AppMessage>(bytes: &[u8], decoded: &M, defect: Option<&'static str>) {
        assert_eq!(defect, None, "{:#04x}", M::TYPE_ID);
        let mut again = vec![0_u8; M::SIZE];
        decoded.encode_into(&mut again);
        assert_eq!(again, bytes, "{:#04x} does not re-encode", M::TYPE_ID);
    }

    let (recording, _) = one_run();
    let mut seen = std::collections::BTreeSet::new();
    for (type_id, bytes) in recording.messages(PortRole::Mktdata) {
        match type_id {
            TYPE_ORDER_NEW => {
                let m = OrderNew::decode(&bytes).expect("decodes");
                round_trip(&bytes, &m, m.defect());
            }
            TYPE_ORDER_CANCEL => {
                let m = OrderCancel::decode(&bytes).expect("decodes");
                round_trip(&bytes, &m, m.defect());
            }
            TYPE_CANCEL_BY_CLIENT_ID => {
                let m = OrderCancelByClientId::decode(&bytes).expect("decodes");
                round_trip(&bytes, &m, m.defect());
            }
            TYPE_ORDER_MODIFY => {
                let m = OrderModify::decode(&bytes).expect("decodes");
                round_trip(&bytes, &m, m.defect());
            }
            TYPE_SCHEDULE_CANCEL => {
                let m = ScheduleCancel::decode(&bytes).expect("decodes");
                round_trip(&bytes, &m, m.defect());
            }
            _ => continue,
        }
        seen.insert(type_id);
    }
    assert_eq!(seen.len(), INTENTS.len(), "every intent type was checked");
}

/// A `ScheduleCancel` has `Instrument ID` `0xFFFFFFFF`, `Batch Index` 0 and
/// `Batch Count` 1: account-wide, and one entry by construction.
///
/// **The revert:** lower a schedule-cancel with `Instrument ID` 0. The push
/// refuses it as a defect, and none reaches the wire.
#[test]
fn a_schedule_cancel_names_no_instrument_and_is_one_entry() {
    let (recording, _) = one_run();
    let cancels: Vec<ScheduleCancel> = recording
        .messages(PortRole::Mktdata)
        .into_iter()
        .filter(|(type_id, _)| *type_id == TYPE_SCHEDULE_CANCEL)
        .map(|(_, bytes)| ScheduleCancel::decode(&bytes).expect("decodes"))
        .collect();
    assert_eq!(cancels.len(), 3, "two canonical and the script's");
    for cancel in cancels {
        assert_eq!(
            (cancel.instrument_id, cancel.batch_index, cancel.batch_count),
            (NO_INSTRUMENT, 0, 1)
        );
    }
}

/// Every `Instrument ID` on mktdata other than `0xFFFFFFFF` is defined on
/// refdata, and its first definition left within one cycle of the process
/// starting.
///
/// **The revert:** in `ShardFeeds::tick`, hand the order-intent pipeline no
/// owed definitions. Refdata carries none.
#[test]
fn every_instrument_on_mktdata_is_defined_on_refdata_within_one_cycle() {
    let (recording, _) = one_run();
    let start = recording.sent.first().expect("sent").recv_ts_ns;
    let mut defined_at = std::collections::BTreeMap::new();
    for dg in recording.on(PortRole::Refdata) {
        let datagram = Datagram::decode(&dg.payload, MAGIC_ORDER_INTENT).expect("decodes");
        for message in datagram.messages() {
            if message.type_id == TYPE_DEFINITION {
                let definition =
                    InstrumentDefinition::decode(message.bytes, SCHEMA_VERSION).expect("decodes");
                defined_at
                    .entry(definition.instrument_id)
                    .or_insert(dg.recv_ts_ns);
            }
        }
    }
    let named: std::collections::BTreeSet<u32> = recording
        .messages(PortRole::Mktdata)
        .iter()
        .filter(|(type_id, _)| INTENTS.contains(type_id))
        .map(|(type_id, bytes)| tag_and_instrument(*type_id, bytes).1)
        .filter(|instrument| *instrument != NO_INSTRUMENT)
        .collect();
    assert_eq!(named.len(), SYMBOLS.len());
    let cycle = u64::try_from(CYCLE.as_nanos()).expect("small");
    for instrument in named {
        let at = defined_at
            .get(&instrument)
            .unwrap_or_else(|| panic!("instrument {instrument} is never defined"));
        assert!(
            at - start <= cycle,
            "instrument {instrument} first defined {} ns in",
            at - start
        );
    }
}

/// A restart changes `Reset Count` on both ports, by one, and starts both
/// series again at 0. Each run ends with a manifest stating `Valid = 0`, and
/// no `EndOfSession` announces the gap.
///
/// **The revert:** in `compose_feeds`, take `persisted_era::<OrderIntent>`
/// for an existing file instead of `begin_era`. The second run repeats the
/// first run's `Reset Count`.
#[test]
fn a_restart_changes_reset_count_on_both_ports_and_restarts_both_series() {
    let (recording, split) = restart();
    let (first, second) = recording.sent.split_at(split);
    for role in [PortRole::Mktdata, PortRole::Refdata] {
        let headers = |run: &[OwnedDatagram]| -> Vec<(u8, u64)> {
            run.iter()
                .filter(|dg| dg.role == role)
                .map(|dg| {
                    let header = DatagramHeader::decode(&dg.payload).expect("sent");
                    (header.reset_count, header.sequence_number)
                })
                .collect()
        };
        let (before, after) = (headers(first), headers(second));
        assert_eq!(before[0], (1, 0), "{}", role.as_str());
        assert_eq!(after[0], (2, 0), "{}", role.as_str());
        assert!(before.iter().all(|(era, _)| *era == 1));
        assert!(after.iter().all(|(era, _)| *era == 2));
    }
    for run in [first, second] {
        let run = Recording {
            sent: run.to_vec(),
            payloads: Vec::new(),
        };
        assert_eq!(run.count(PortRole::Mktdata, TYPE_END_OF_SESSION), 0);
        let manifests: Vec<(u8, Vec<u8>)> = run
            .messages(PortRole::Refdata)
            .into_iter()
            .filter(|(type_id, _)| *type_id == TYPE_MANIFEST)
            .collect();
        let last =
            ManifestSummary::decode(&manifests.last().expect("a manifest").1).expect("decodes");
        assert_eq!(last.valid, 0);
    }
}

/// Every recorder crate reads the recording to the end. The wire walk counts
/// each intent message as an unknown type, decodes the reference data, and
/// counts no datagram as another feed's; the re-lowering of the venue's
/// payloads counts each intent as not lowerable; the venue derivation counts
/// each intent as an event and writes no book row from it; the market data
/// derivation writes no row from intent bytes. Nothing panics.
///
/// **The revert:** absorb with `MAGIC_TOB`. Every datagram is counted as
/// another feed's.
#[test]
fn every_recorder_crate_reads_the_recording_to_the_end() {
    let (recording, _) = one_run();
    let archive = recording.archive();
    let intents: u64 = INTENTS
        .iter()
        .map(|type_id| recording.count(PortRole::Mktdata, *type_id))
        .sum();
    assert!(intents > 40);

    // The wire walk.
    let mut source = dz_recorder_replay::ArchiveSource::open(&archive.object).expect("opens");
    let mut capture = dz_recorder_relower::WireCapture::new();
    capture
        .absorb(&mut source, MAGIC_ORDER_INTENT)
        .expect("the archive is whole");
    let skipped = capture.skipped();
    assert_eq!(skipped.foreign_magic, 0, "{skipped:?}");
    assert_eq!(skipped.undecodable, 0, "{skipped:?}");
    assert_eq!(skipped.unknown_type, intents, "{skipped:?}");
    assert_eq!(
        capture.source_id().map(|id| id.get()).ok(),
        Some(harness::canonical::SOURCE_ID),
        "the reference data was decoded"
    );

    // The re-lowering, over the venue's own payloads.
    let mut payloads = dz_recorder_relower::PayloadLog::new();
    for (text, recv_ts_ns) in &recording.payloads {
        payloads.push(text.as_bytes(), *recv_ts_ns, UPSTREAM);
    }
    let mut venue = IntentAdapter::new(&SYMBOLS);
    let re_lowered = dz_recorder_relower::relower(
        &mut venue,
        &mut payloads,
        capture.refdata(),
        capture.source_id().expect("the definitions state one"),
        &[dz_adapter_core::DEFAULT_SHARD],
    )
    .expect("the payloads are whole");
    assert_eq!(re_lowered.events_not_lowerable(), re_lowered.events());
    assert!(re_lowered.events() > 0);
    assert!(re_lowered.refusals().is_empty());

    // The venue derivation, over the same payloads as an upstream recorder
    // archived them.
    let mut writer = dz_recorder_upstream::UpstreamSegmentWriter::open(
        Vec::new(),
        &[dz_recorder_upstream::UpstreamConnection::new(
            UPSTREAM.as_str(),
            RecvTsKind::KernelSoftware,
        )],
    )
    .expect("the header is writable");
    for (text, recv_ts_ns) in &recording.payloads {
        writer
            .write_message(0, *recv_ts_ns, text.as_bytes())
            .expect("the message is writable");
    }
    let mut object = dz_recorder_venue::ArchivedVenueObject::open(
        dz_recorder_venue::VenueObjectId {
            object_key: "intent-feed.dzus".to_owned(),
            object_sha256: "0".repeat(64),
            observation: "observation".to_owned(),
            env: "test".to_owned(),
            feed: OrderIntent::NAME.to_owned(),
            connections: vec![UPSTREAM],
        },
        std::io::Cursor::new(writer.finish().expect("the segment flushes")),
    )
    .expect("the object is readable");
    let mut venue = IntentAdapter::new(&SYMBOLS);
    let mut rows = dz_recorder_venue::rows::CollectingSink::new();
    let derived = dz_recorder_venue::derive_venue_object(&mut venue, &mut object, &mut rows)
        .expect("the object derives");
    assert_eq!(derived.event_count, re_lowered.events());
    assert_eq!(derived.book_top_count, 0);

    // The market data derivation, over the archive.
    let mut source = dz_recorder_replay::ArchiveSource::open(&archive.object).expect("opens");
    let identity = common::identity();
    let derived = dz_recorder_events::derive_events(
        &mut source,
        &dz_recorder_events::EventInput {
            identity: &identity,
            feed: OrderIntent::NAME,
            object_key: "object",
            object_sha256: "sha",
            segment_seq: 0,
            magic: MAGIC_ORDER_INTENT,
            persist_snapshot_levels: true,
            derivation: dz_recorder_rows::Derivation::Archive,
            observation: "observation",
        },
    )
    .expect("the archive is whole");
    assert!(derived.event.is_empty(), "a row from bytes nothing decoded");
}
