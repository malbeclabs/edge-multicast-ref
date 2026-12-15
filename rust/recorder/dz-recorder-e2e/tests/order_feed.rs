//! Market-by-order, from the runtime to the specification's own rule set.
//!
//! The runtime is composed as `shared_channel_id.rs` composes it, over the
//! recording sinks of its own test harness, and driven through the real tick
//! body: the recoveries, the rotation and the paced sends, in that order, on
//! the harness clock. The venue is the harness's fake adapter keeping order
//! books, fed payloads of its own text through `Adapter::on_payload`, so every
//! snapshot holds what the deltas before it built. Each scenario records the
//! feed's three port roles into one archive.
//!
//! Behind the `conformance` feature, each archive is handed to
//! `dz-conformance -feed mbo` on the ports it was sent on (design, Part 3,
//! Decision 15). It must report no violation and no suspicion of any rule,
//! and a pass for each rule of its scenario that reports one. A rule that
//! passed over no opportunity says nothing, so the pass is asserted and not
//! only the silence. Several rules report only what they find wrong, so
//! their silence alone shows nothing. Two of them have a negative control
//! that makes them fire: `DELTA.PERINSTR_DENSITY` and `BATCH.ID_MONOTONIC`.
//! The others have none here. Where the pinned checker reports nothing for
//! a rule the design names, the scenario's test says so.
//!
//! The reset scenario is the one the pinned checker cannot judge yet; its
//! test says why and is ignored until the checker can.
//!
//! Without the tool, the suite still holds what needs none: each port role's
//! series is dense, a paced snapshot keeps to its rate and its anchor splits
//! the deltas where its `Last Instrument Seq` does, a restart starts every
//! series again, and every recorder crate reads the recording to the end,
//! counting what it does not decode.

#![forbid(unsafe_code)]

mod common;
// The runtime's own harness, included rather than copied, as
// `strike_conformance.rs` includes it.
#[path = "../../../publisher/dz-publisher-runtime/tests/harness/mod.rs"]
mod harness;

use std::cell::RefCell;
use std::net::SocketAddrV4;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::{record_joined_as, Recorded, EGRESS_PORT, JOIN_INTERFACE, JOIN_SOURCE};
use dz_adapter_core::{Adapter, ConnectionId, Payload};
use dz_edge_core::{BatchBoundary, Datagram, DatagramHeader, Feed, PortRole};
use dz_edge_mbo::{MarketByOrder, OrderAdd, OrderCancel, OrderExecute, OrderReduce, MAGIC_MBO};
use dz_publisher_refdata::MemoryStore;
use dz_publisher_runtime::run::{Listings, Snapshots, Tick, Ticker, TICK};
use dz_publisher_runtime::{Exit, ManualClock, Publisher};
use dz_recorder_archive::writer::RoleJoin;
use dz_recorder_core::{RecvTsKind, Sink};
use dz_recorder_replay::OwnedDatagram;
use harness::{FakeAdapter, Harness, OrderBooks, Recorder};

const SYMBOLS: [&str; 3] = ["AAA", "BBB", "CCC"];

/// One lap of the rotation over the three instruments, and one lap of the
/// definition cycle: a snapshot and a definition a second.
const CYCLE: Duration = Duration::from_secs(3);

/// The connection every payload arrives on.
const UPSTREAM: ConnectionId = ConnectionId::new("upstream");

const TYPE_TRADE: u8 = 0x04;
const TYPE_ORDER_ADD: u8 = 0x10;
const TYPE_ORDER_CANCEL: u8 = 0x11;
const TYPE_ORDER_EXECUTE: u8 = 0x12;
const TYPE_ORDER_REDUCE: u8 = 0x15;
const TYPE_BATCH_BOUNDARY: u8 = 0x13;
const TYPE_SNAPSHOT_BEGIN: u8 = 0x20;
const TYPE_SNAPSHOT_ORDER: u8 = 0x21;
const TYPE_SNAPSHOT_END: u8 = 0x22;

/// One port role of the feed: where the runtime sends it and what it sent.
struct Tap {
    role: PortRole,
    port: u16,
    recorder: Recorder,
    taken: usize,
}

/// What the feed's recorder host would have received.
struct FeedCapture {
    taps: Vec<Tap>,
    sent: Vec<OwnedDatagram>,
    /// Where each of `sent` fell in the runtime's send order, parallel to it.
    order: Vec<u64>,
}

impl FeedCapture {
    fn of(h: &Harness) -> Self {
        let mbo = h.mbo.as_ref().expect("a market-by-order feed");
        let taps = [
            (
                PortRole::Mktdata,
                harness::DEPTH_MKTDATA_PORT,
                mbo.mktdata.clone(),
            ),
            (
                PortRole::Refdata,
                harness::DEPTH_REFDATA_PORT,
                mbo.refdata.clone(),
            ),
            (
                PortRole::Snapshot,
                harness::DEPTH_SNAPSHOT_PORT,
                mbo.snapshot.clone().expect("a depth feed's snapshot port"),
            ),
        ];
        Self {
            taps: taps
                .into_iter()
                .map(|(role, port, recorder)| Tap {
                    role,
                    port,
                    recorder,
                    taken: 0,
                })
                .collect(),
            sent: Vec::new(),
            order: Vec::new(),
        }
    }

    /// Stamps what every port role sent since the last drain, merged in the
    /// order the runtime sent it. A tick body can send a snapshot before its
    /// last mktdata flush, so taking one role at a time would hand the checker
    /// a chronology the runtime never emitted.
    fn drain(&mut self, recv_ts_ns: &mut u64) {
        let mut pending = Vec::new();
        for tap in &mut self.taps {
            let all = tap.recorder.datagrams();
            let order = tap.recorder.sent_order();
            assert_eq!(all.len(), order.len());
            let taken = std::mem::replace(&mut tap.taken, all.len());
            for (payload, at) in all.into_iter().zip(order).skip(taken) {
                pending.push((at, tap.role, tap.port, payload));
            }
        }
        pending.sort_by_key(|&(at, ..)| at);
        for (at, role, port, payload) in pending {
            let wire_payload_len = u32::try_from(payload.len()).expect("a datagram is small");
            self.sent.push(OwnedDatagram {
                payload,
                src: SocketAddrV4::new(harness::SOURCE, EGRESS_PORT),
                dst: SocketAddrV4::new(harness::GROUP, port),
                role,
                recv_ts_ns: *recv_ts_ns,
                recv_ts_kind: RecvTsKind::KernelSoftware,
                drop_delta: 0,
                ttl: Some(4),
                link_headers: None,
                wire_payload_len,
            });
            self.order.push(at);
            *recv_ts_ns += 1_000;
        }
    }

    fn snapshot(&self) -> Recorder {
        self.taps
            .iter()
            .find(|tap| tap.role == PortRole::Snapshot)
            .expect("a snapshot tap")
            .recorder
            .clone()
    }
}

/// What a recorder host joined to the feed's three port roles kept.
struct Recording {
    sent: Vec<OwnedDatagram>,
    /// Where each of `sent` fell in the runtime's send order, parallel to it.
    order: Vec<u64>,
    /// Every payload the venue was handed, with its receive stamp: what an
    /// upstream recorder beside the publisher would have archived.
    payloads: Vec<(String, u64)>,
}

impl Recording {
    fn joins() -> Vec<RoleJoin> {
        [
            (PortRole::Mktdata, harness::DEPTH_MKTDATA_PORT),
            (PortRole::Refdata, harness::DEPTH_REFDATA_PORT),
            (PortRole::Snapshot, harness::DEPTH_SNAPSHOT_PORT),
        ]
        .into_iter()
        .map(|(role, port)| RoleJoin {
            role,
            group: harness::GROUP,
            port,
            interface: Some(JOIN_INTERFACE.to_owned()),
            source: Some(JOIN_SOURCE),
        })
        .collect()
    }

    fn archive(&self) -> Recorded {
        record_joined_as(Self::joins(), MarketByOrder::NAME, |writer| {
            for dg in &self.sent {
                Sink::write(writer, &dg.as_recorded())
                    .expect("the write path never fails the caller");
            }
            self.sent.len() as u64
        })
    }

    /// The datagrams sent on one port role, in order.
    fn on(&self, role: PortRole) -> impl Iterator<Item = &OwnedDatagram> {
        self.sent.iter().filter(move |dg| dg.role == role)
    }

    /// Every message on one port role, as `(type_id, bytes)`, in order.
    fn messages(&self, role: PortRole) -> Vec<(u8, Vec<u8>)> {
        self.on(role)
            .flat_map(|dg| {
                Datagram::decode(&dg.payload, MAGIC_MBO)
                    .expect("a datagram of this feed")
                    .messages()
                    .map(|message| (message.type_id, message.bytes.to_vec()))
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    /// How many messages of one type the feed sent on one port role.
    fn count(&self, role: PortRole, type_id: u8) -> u64 {
        self.messages(role)
            .iter()
            .filter(|(id, _)| *id == type_id)
            .count() as u64
    }

    /// Every `Batch ID` on mktdata, in order.
    fn batch_ids(&self) -> Vec<u32> {
        self.messages(PortRole::Mktdata)
            .into_iter()
            .filter(|(id, _)| *id == TYPE_BATCH_BOUNDARY)
            .map(|(_, bytes)| BatchBoundary::decode(&bytes).expect("composed").batch_id)
            .collect()
    }
}

/// The `(Instrument ID, Per-Instrument Seq)` of an order message.
fn stamped(type_id: u8, bytes: &[u8]) -> Option<(u32, u32)> {
    match type_id {
        TYPE_ORDER_ADD => {
            let add = OrderAdd::decode(bytes).expect("an add");
            Some((add.instrument_id, add.per_instrument_seq))
        }
        TYPE_ORDER_CANCEL => {
            let cancel = OrderCancel::decode(bytes).expect("a cancel");
            Some((cancel.instrument_id, cancel.per_instrument_seq))
        }
        TYPE_ORDER_EXECUTE => {
            let execute = OrderExecute::decode(bytes).expect("an execute");
            Some((execute.instrument_id, execute.per_instrument_seq))
        }
        TYPE_ORDER_REDUCE => {
            let reduce = OrderReduce::decode(bytes).expect("a reduction");
            Some((reduce.instrument_id, reduce.per_instrument_seq))
        }
        _ => None,
    }
}

/// A publisher of market-by-order over the harness, the venue it reads, and
/// what it sent, driven one tick body at a time.
struct Session {
    publisher: RefCell<Publisher<MemoryStore, ManualClock>>,
    clock: ManualClock,
    adapter: Arc<Mutex<Box<dyn Adapter>>>,
    ticker: Ticker,
    capture: FeedCapture,
    payloads: Vec<(String, u64)>,
    recv_ts_ns: u64,
}

impl Session {
    /// The harness's market-by-order feed, with a rotation, in the era
    /// `restarts` restarts after the first, over the venue's `books`, its
    /// clock at `at_ns` or later.
    fn start(restarts: u8, books: &OrderBooks, at_ns: u64) -> Self {
        let feed = dz_publisher_runtime::Feed {
            // A definition a second, so the reference data is whole after
            // one lap rather than the harness's thirty seconds.
            definition_cycle: CYCLE,
            ..harness::order_feed_with_rotation(CYCLE)
        };
        let h = harness::harness_restarted(&[feed], restarts);
        let capture = FeedCapture::of(&h);
        let clock = h.clock.clone();
        let now = dz_publisher_refdata::Clock::unix_ns(&clock);
        if at_ns > now {
            clock.advance(Duration::from_nanos(at_ns - now));
        }
        let mut adapter = FakeAdapter::new(&SYMBOLS).with_order_books(books);
        let mut publisher = h.publisher;
        assert!(publisher.poll_listings(&mut adapter));
        assert_eq!(adapter.handles().len(), SYMBOLS.len());
        let mut session = Self {
            publisher: RefCell::new(publisher),
            clock,
            adapter: Arc::new(Mutex::new(Box::new(adapter))),
            ticker: Ticker::new(),
            capture,
            payloads: Vec::new(),
            recv_ts_ns: 0,
        };
        session.drain();
        session
    }

    fn now_ns(&self) -> u64 {
        dz_publisher_refdata::Clock::unix_ns(&self.clock)
    }

    /// Called after every call into the publisher, so the capture's order is
    /// the order the publisher sent in.
    fn drain(&mut self) {
        self.recv_ts_ns = self.recv_ts_ns.max(self.now_ns());
        self.capture.drain(&mut self.recv_ts_ns);
    }

    /// One tick body, `TICK` after the last, as the live loop runs it.
    fn tick(&mut self) -> Option<Exit> {
        self.clock.advance(TICK);
        let tick = Tick {
            now_ns: Some(self.now_ns()),
            late: Duration::ZERO,
            listings: Listings::Gate,
            snapshots: Snapshots::Clock,
        };
        let exit = self.ticker.tick(&self.publisher, &self.adapter, tick);
        self.drain();
        exit
    }

    /// Tick for `span`, every tick body passing.
    fn run(&mut self, span: Duration) {
        for _ in 0..span.as_nanos() / TICK.as_nanos() {
            if let Some(exit) = self.tick() {
                panic!("the publisher exited: {exit:?}");
            }
        }
    }

    /// Two laps: every definition and a manifest out, so the reference data
    /// is ready, and every instrument's empty book snapshotted, so the
    /// checker's book for it is seeded before the first delta.
    fn warm_up(&mut self) {
        self.run(CYCLE * 2);
    }

    /// One payload from the venue, through the adapter, and the input
    /// drained after it.
    fn send(&mut self, text: &str) {
        let recv_ts_ns = self.now_ns();
        {
            let mut publisher = self.publisher.borrow_mut();
            let mut adapter = self.adapter.lock().unwrap_or_else(|held| held.into_inner());
            adapter
                .on_payload(
                    &Payload {
                        bytes: text.as_bytes(),
                        recv_ts_ns,
                        connection: UPSTREAM,
                    },
                    &mut *publisher,
                )
                .unwrap_or_else(|e| panic!("the venue refused its own payload {text:?}: {e}"));
            dz_adapter_core::EventSink::drained(&mut *publisher);
        }
        self.payloads.push((text.to_owned(), recv_ts_ns));
        self.drain();
    }

    /// What was recorded.
    fn recording(self) -> Recording {
        Recording {
            sent: self.capture.sent,
            order: self.capture.order,
            payloads: self.payloads,
        }
    }
}

/// An order ID unique across eras, instruments and rounds.
fn order_id(era: u64, instrument: usize, round: u64, k: u64) -> u64 {
    100_000_000 * (era + 1) + 1_000_000 * (instrument as u64 + 1) + 10 * (round + 1) + k
}

/// The first statement for every instrument, alone in its payload: one add
/// each, at `Per-Instrument Seq` 1, in a datagram before any other order
/// message.
fn opening(era: u64) -> String {
    SYMBOLS
        .iter()
        .enumerate()
        .map(|(n, symbol)| format!("add {symbol} {} bid 10010 100\n", order_id(era, n, 1000, 0)))
        .collect()
}

/// One round on every instrument: three adds over both sides, a partial and
/// a full execute in one trade with its summary, and, on later rounds, a
/// cancel of an order an earlier round left resting, one of them partly
/// filled.
fn round(era: u64, round: u64) -> String {
    let mut text = String::new();
    for (n, symbol) in SYMBOLS.iter().enumerate() {
        let id = |k| order_id(era, n, round, k);
        let trade_id = id(0);
        text.push_str(&format!("add {symbol} {} bid 10025 2500\n", id(1)));
        text.push_str(&format!("add {symbol} {} bid 10020 1000\n", id(2)));
        text.push_str(&format!("add {symbol} {} ask 10075 1250\n", id(3)));
        text.push_str(&format!("exec {symbol} {} 500 {trade_id}\n", id(1)));
        text.push_str(&format!("exec {symbol} {} 1000 {trade_id}\n", id(2)));
        text.push_str(&format!("trade {symbol} {trade_id} 10025 1500\n"));
        if round % 2 == 1 {
            // The ask the round before rested.
            text.push_str(&format!(
                "cancel {symbol} {}\n",
                order_id(era, n, round - 1, 3)
            ));
        }
        if round % 3 == 2 {
            // The bid the round before left partly filled.
            text.push_str(&format!(
                "cancel {symbol} {}\n",
                order_id(era, n, round - 1, 1)
            ));
        }
    }
    text
}

/// How many rounds each scenario sends.
const ROUNDS: u64 = 12;

/// The opening adds, then `ROUNDS` rounds a quarter of a second apart, each
/// closed by `close`.
fn trade_rounds(session: &mut Session, era: u64, close: &str) {
    session.send(&opening(era));
    for n in 0..ROUNDS {
        session.send(&format!("{}{close}", round(era, n)));
        session.run(Duration::from_millis(250));
    }
}

/// Adds, partial and full executes, cancels and trades on three instruments,
/// then two laps so every instrument is snapshotted after its deltas.
fn adds_executes_and_cancels() -> Recording {
    let books = OrderBooks::new();
    let mut session = Session::start(0, &books, 0);
    session.warm_up();
    trade_rounds(&mut session, 0, "");
    session.run(CYCLE * 2);
    session.recording()
}

/// The same, each round closed by a batch boundary the runtime numbers.
fn batched() -> Recording {
    let books = OrderBooks::new();
    let mut session = Session::start(0, &books, 0);
    session.warm_up();
    trade_rounds(&mut session, 0, "batch\n");
    session.run(CYCLE * 2);
    session.recording()
}

/// A reset of one instrument, an add and a cancel for it during the hold,
/// the recovery on the next tick, and the instrument resuming after it.
/// Returns the recording and the order events the hold dropped.
// For the rule set, behind `conformance`.
#[cfg_attr(not(feature = "conformance"), allow(dead_code))]
fn reset_and_recovery() -> (Recording, u64) {
    let books = OrderBooks::new();
    let mut session = Session::start(0, &books, 0);
    session.warm_up();
    session.send(&opening(0));
    for n in 0..3 {
        session.send(&round(0, n));
        session.run(Duration::from_millis(250));
    }
    // The venue resynchronised AAA. What it does to AAA's book before the
    // recovery is in the book the recovery captures, and not on mktdata.
    session.send(&format!(
        "reset AAA\nadd AAA {} bid 10030 700\ncancel AAA {}\n",
        order_id(0, 0, 90, 1),
        order_id(0, 0, 0, 1)
    ));
    session.run(Duration::from_millis(250));
    for n in 3..6 {
        session.send(&round(0, n));
        session.run(Duration::from_millis(250));
    }
    session.run(CYCLE * 2);
    let held = session.publisher.borrow().held_for_recovery();
    (session.recording(), held)
}

/// Orders in the deep book: more than eight datagrams of snapshot, so its
/// snapshot leaves over several ticks at the default rate.
const DEEP: u64 = 500;

/// What the cycle scenario observed of the pacing.
struct Paced {
    /// The most snapshot datagrams any one tick sent.
    most: usize,
    /// The most ticks one group's datagrams spanned.
    longest: usize,
    /// The laps the publisher counted late.
    late: u64,
}

/// One instrument with a deep book and the others with a few orders, two
/// full laps of the rotation, and an add and a cancel on the deep book on
/// every tick, so they interleave with its snapshot in flight.
fn full_cycle() -> (Recording, Paced) {
    let books = OrderBooks::new();
    let mut session = Session::start(0, &books, 0);
    session.warm_up();
    session.send(&opening(0));
    let deep: String = (0..DEEP)
        .map(|k| {
            format!(
                "add AAA {} bid {} 1000\n",
                order_id(0, 0, 50, 0) * 1_000 + k,
                9_000 + k
            )
        })
        .collect();
    session.send(&deep);
    session.send(&round(0, 0));

    let snapshot = session.capture.snapshot();
    let mut paced = Paced {
        most: 0,
        longest: 0,
        late: 0,
    };
    let mut open_for = 0;
    let first_churn = order_id(0, 0, 60, 0) * 1_000;
    let ticks = u64::try_from((CYCLE * 2).as_nanos() / TICK.as_nanos()).expect("two laps");
    for churn in first_churn..first_churn + ticks {
        let mut text = format!("add AAA {churn} ask 10100 300\n");
        if churn > first_churn {
            text.push_str(&format!("cancel AAA {}\n", churn - 1));
        }
        session.send(&text);
        let before = snapshot.len();
        if let Some(exit) = session.tick() {
            panic!("the publisher exited: {exit:?}");
        }
        paced.most = paced.most.max(snapshot.len() - before);
        // A group is open while the last snapshot message sent is not an end.
        let open = snapshot
            .type_ids()
            .last()
            .is_some_and(|id| *id != TYPE_SNAPSHOT_END);
        open_for = if open { open_for + 1 } else { 0 };
        paced.longest = paced.longest.max(open_for + 1);
    }
    paced.late = session.publisher.borrow().snapshot_laps_late();
    (session.recording(), paced)
}

/// Two runs into one capture: the first loses its book and exits through the
/// consistency guard, and the supervisor's restart begins the second in the
/// next era over the same venue, whose books kept their orders. Returns the
/// recording and the index of the second run's first datagram.
fn restart() -> (Recording, usize) {
    let books = OrderBooks::new();
    let mut first = Session::start(0, &books, 0);
    first.warm_up();
    trade_rounds(&mut first, 0, "batch\n");
    // Three laps of quiet: the checker classifies a datagram once the reorder
    // window behind it has filled, so the era's last order messages need
    // heartbeats after them to be judged in their own era.
    first.run(CYCLE * 3);
    first.send("lost\n");
    let exit = first.tick().expect("a lost book ends the process");
    assert!(
        matches!(
            exit,
            Exit::ConsistencyGuard(dz_publisher_runtime::Inconsistency::BookLost { .. })
        ),
        "{exit:?}"
    );
    first.publisher.borrow_mut().shut_down(exit);
    first.drain();
    let ended_at = first.now_ns() + 1_000_000_000;
    let first = first.recording();
    let split = first.sent.len();

    let mut second = Session::start(1, &books, ended_at);
    second.recv_ts_ns = first.sent.last().map_or(0, |dg| dg.recv_ts_ns + 1_000);
    second.warm_up();
    trade_rounds(&mut second, 1, "batch\n");
    // Orders the first era left resting, cancelled in the second: the
    // second era's snapshots carry them, at `Last Instrument Seq` 0.
    let mut cancels = String::new();
    for (n, symbol) in SYMBOLS.iter().enumerate() {
        cancels.push_str(&format!(
            "cancel {symbol} {}\n",
            order_id(0, n, ROUNDS - 1, 3)
        ));
    }
    second.send(&format!("{cancels}batch\n"));
    second.run(CYCLE * 2);
    let second = second.recording();

    let mut both = first;
    both.sent.extend(second.sent);
    both.order.extend(second.order);
    both.payloads.extend(second.payloads);
    (both, split)
}

/// The capture stamps datagrams in the order the runtime sent them across
/// port roles, so the chronology the checker judges is the runtime's own. A
/// paced cycle sends snapshots and mktdata in the same tick bodies.
#[test]
fn the_capture_keeps_the_runtimes_send_order_across_port_roles() {
    let (recording, _) = full_cycle();
    assert_eq!(recording.order.len(), recording.sent.len());
    let snapshots = recording.on(PortRole::Snapshot).count();
    assert!(snapshots > 0 && recording.on(PortRole::Mktdata).count() > 0);
    let out_of_order = recording.order.windows(2).filter(|w| w[0] > w[1]).count();
    assert_eq!(out_of_order, 0, "datagrams stamped out of send order");
    assert!(recording
        .sent
        .windows(2)
        .all(|w| w[0].recv_ts_ns < w[1].recv_ts_ns));
}

/// The capture holds every datagram the feed sent, on every port role, and
/// each role's series is dense from 0.
#[test]
fn the_capture_holds_every_port_roles_series_dense() {
    let recording = adds_executes_and_cancels();
    for role in [PortRole::Mktdata, PortRole::Refdata, PortRole::Snapshot] {
        let sequence: Vec<u64> = recording
            .on(role)
            .map(|dg| {
                DatagramHeader::decode(&dg.payload)
                    .expect("sent")
                    .sequence_number
            })
            .collect();
        assert!(sequence.len() > 3, "{}: {sequence:?}", role.as_str());
        assert_eq!(
            sequence,
            (0..sequence.len() as u64).collect::<Vec<_>>(),
            "{}",
            role.as_str()
        );
    }
    assert!(recording.count(PortRole::Mktdata, TYPE_ORDER_EXECUTE) > 0);
    assert!(recording.count(PortRole::Snapshot, TYPE_SNAPSHOT_BEGIN) > 0);
}

/// Every order message on mktdata, as `(datagram Sequence Number, Instrument
/// ID, Per-Instrument Seq)`, from the datagram at `from` in the capture on.
fn order_messages(recording: &Recording, from: usize) -> Vec<(u64, u32, u32)> {
    recording.sent[from..]
        .iter()
        .filter(|dg| dg.role == PortRole::Mktdata)
        .flat_map(|dg| {
            let datagram =
                Datagram::decode(&dg.payload, MAGIC_MBO).expect("a datagram of this feed");
            let sequence = datagram.header().sequence_number;
            datagram
                .messages()
                .filter_map(|message| stamped(message.type_id, message.bytes))
                .map(|(instrument, seq)| (sequence, instrument, seq))
                .collect::<Vec<_>>()
        })
        .collect()
}

/// A paced snapshot of a deep book leaves at most one tick's worth of
/// datagrams a tick and over more than one tick, no lap is late, and each
/// snapshot's `Anchor Seq` splits the instrument's deltas where its `Last
/// Instrument Seq` does: every order message in a datagram at or below the
/// anchor is at or below `K`, and every one above it is above `K`.
///
/// The second half is what a subscriber's recovery rests on (design, Part 3,
/// Decision 6), and the checker cannot see it while its mktdata reorder buffer
/// holds a datagram, which it does until the capture ends.
///
/// **The revert:** anchor a market-by-order capture with `anchor_sequence`,
/// the next datagram's number. The datagram at the anchor holds a delta
/// above `K`.
#[test]
fn a_paced_cycle_stays_under_the_rate_and_anchors_split_the_deltas() {
    let (recording, paced) = full_cycle();
    assert!(
        paced.most <= 8,
        "a tick sent {} snapshot datagrams",
        paced.most
    );
    assert!(paced.longest > 1, "no snapshot was paced over ticks");
    assert_eq!(paced.late, 0, "a lap was counted late");

    let orders = order_messages(&recording, 0);
    let mut groups = 0;
    for (type_id, bytes) in recording.messages(PortRole::Snapshot) {
        if type_id != TYPE_SNAPSHOT_BEGIN {
            continue;
        }
        let begin = dz_edge_mbo::SnapshotBegin::decode(&bytes).expect("composed");
        for (sequence, instrument, seq) in &orders {
            if *instrument != begin.instrument_id {
                continue;
            }
            assert_eq!(
                *sequence <= begin.anchor_seq,
                *seq <= begin.last_instrument_seq,
                "instrument {instrument}: seq {seq} in datagram {sequence}, against a snapshot \
                 anchored at {} with K = {}",
                begin.anchor_seq,
                begin.last_instrument_seq
            );
        }
        groups += 1;
    }
    assert!(groups > SYMBOLS.len(), "{groups} snapshot groups");
}

/// The second run of a restart starts every series again: its datagrams carry
/// the next era, its mktdata series starts at 0, each instrument's first
/// order message is `Per-Instrument Seq` 1, and its first minted `Batch ID`
/// is 1.
///
/// **The revert:** hand the second run the first run's `OrderLowering`. The
/// second era's first order messages carry the first era's next numbers.
#[test]
fn a_restart_starts_every_series_again() {
    let (recording, split) = restart();
    let second = &recording.sent[split..];
    let headers: Vec<DatagramHeader> = second
        .iter()
        .filter(|dg| dg.role == PortRole::Mktdata)
        .map(|dg| DatagramHeader::decode(&dg.payload).expect("sent"))
        .collect();
    assert_eq!(headers[0].sequence_number, 0);
    assert!(headers
        .iter()
        .all(|header| header.reset_count == harness::MBO_ERA + 1));
    assert!(recording.sent[..split].iter().all(|dg| {
        DatagramHeader::decode(&dg.payload)
            .expect("sent")
            .reset_count
            == harness::MBO_ERA
    }));

    let mut first_seen = std::collections::BTreeMap::new();
    for (_, instrument, seq) in order_messages(&recording, split) {
        first_seen.entry(instrument).or_insert(seq);
    }
    assert_eq!(first_seen.len(), SYMBOLS.len());
    assert!(
        first_seen.values().all(|seq| *seq == 1),
        "the second era's first order messages: {first_seen:?}"
    );

    let second_era = Recording {
        sent: second.to_vec(),
        order: recording.order[split..].to_vec(),
        payloads: Vec::new(),
    };
    assert_eq!(second_era.batch_ids().first(), Some(&1));
    assert_eq!(
        recording.batch_ids().len(),
        2 * (ROUNDS as usize) + 1,
        "every round's boundary in both eras, and the cancels'"
    );
}

/// Every recorder crate reads the order feed's recording to the end and
/// counts what it does not decode: the wire walk counts each order message,
/// batch boundary and snapshot order as an unknown type and each 36-byte
/// `SnapshotBegin` as undecodable; the re-lowering of the venue's payloads
/// counts each order event as not lowerable; the venue derivation counts
/// the events and writes no book row from them; and the market data
/// derivation writes rows only for the trades and the snapshot ends it
/// decoded. Nothing panics.
///
/// **The revert:** replace the re-lowering's counting wildcard with
/// `unreachable!()`. The first order event panics it.
#[test]
fn order_events_are_counted_not_lowerable_and_order_messages_unknown() {
    let recording = batched();
    let archive = recording.archive();
    let order_messages = [
        TYPE_ORDER_ADD,
        TYPE_ORDER_CANCEL,
        TYPE_ORDER_EXECUTE,
        TYPE_ORDER_REDUCE,
    ]
    .iter()
    .map(|type_id| recording.count(PortRole::Mktdata, *type_id))
    .sum::<u64>();
    let trades = recording.count(PortRole::Mktdata, TYPE_TRADE);
    let begins = recording.count(PortRole::Snapshot, TYPE_SNAPSHOT_BEGIN);
    let ends = recording.count(PortRole::Snapshot, TYPE_SNAPSHOT_END);
    assert!(order_messages > 0 && trades > 0 && begins > 0);

    // The wire walk.
    let mut input = dz_recorder_replay::ArchiveSource::open(&archive.object).expect("opens");
    let mut capture = dz_recorder_relower::WireCapture::new();
    capture
        .absorb(&mut input, MAGIC_MBO)
        .expect("the archive is whole");
    let skipped = capture.skipped();
    assert_eq!(
        skipped.unknown_type,
        order_messages
            + recording.count(PortRole::Mktdata, TYPE_BATCH_BOUNDARY)
            + recording.count(PortRole::Snapshot, TYPE_SNAPSHOT_ORDER),
        "{skipped:?}"
    );
    assert_eq!(skipped.undecodable, begins, "{skipped:?}");
    assert_eq!(skipped.foreign_magic, 0, "{skipped:?}");

    // The re-lowering, over the venue's own payloads and a venue that starts
    // with empty books, as the publisher's did.
    let mut payloads = dz_recorder_relower::PayloadLog::new();
    for (text, recv_ts_ns) in &recording.payloads {
        payloads.push(text.as_bytes(), *recv_ts_ns, UPSTREAM);
    }
    let mut venue = FakeAdapter::new(&SYMBOLS).with_order_books(&OrderBooks::new());
    let re_lowered = dz_recorder_relower::relower(
        &mut venue,
        &mut payloads,
        capture.refdata(),
        capture.source_id().expect("the definitions state one"),
        &[dz_adapter_core::DEFAULT_SHARD],
    )
    .expect("the payloads are whole");
    assert_eq!(re_lowered.events(), order_messages + trades);
    assert_eq!(re_lowered.events_not_lowerable(), order_messages);
    assert!(
        re_lowered.refusals().is_empty(),
        "{:?}",
        re_lowered.refusals()
    );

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
            object_key: "order-feed.dzus".to_owned(),
            object_sha256: "0".repeat(64),
            observation: "observation".to_owned(),
            env: "test".to_owned(),
            feed: MarketByOrder::NAME.to_owned(),
            connections: vec![UPSTREAM],
        },
        std::io::Cursor::new(writer.finish().expect("the segment flushes")),
    )
    .expect("the object is readable");
    let mut venue = FakeAdapter::new(&SYMBOLS).with_order_books(&OrderBooks::new());
    let mut rows = dz_recorder_venue::rows::CollectingSink::new();
    let derived = dz_recorder_venue::derive_venue_object(&mut venue, &mut object, &mut rows)
        .expect("the object derives");
    assert_eq!(derived.event_count, order_messages + trades);
    assert_eq!(derived.book_top_count, 0);
    assert!(rows.book_tops().is_empty());

    // The market data derivation, over the archive.
    let mut input = dz_recorder_replay::ArchiveSource::open(&archive.object).expect("opens");
    let identity = common::identity();
    let derived = dz_recorder_events::derive_events(
        &mut input,
        &dz_recorder_events::EventInput {
            identity: &identity,
            feed: MarketByOrder::NAME,
            object_key: "object",
            object_sha256: "sha",
            segment_seq: 0,
            magic: MAGIC_MBO,
            persist_snapshot_levels: true,
            derivation: dz_recorder_rows::Derivation::Archive,
            observation: "observation",
        },
    )
    .expect("the archive is whole");
    let kinds: Vec<dz_recorder_rows::MessageTypeLabel> =
        derived.event.iter().map(|row| row.message_type).collect();
    let of = |kind| kinds.iter().filter(|k| **k == kind).count() as u64;
    assert_eq!(of(dz_recorder_rows::MessageTypeLabel::Trade), trades);
    assert_eq!(of(dz_recorder_rows::MessageTypeLabel::SnapshotEnd), ends);
    assert_eq!(
        kinds.len() as u64,
        trades + ends,
        "a row from bytes nothing decoded"
    );
}

#[cfg(feature = "conformance")]
mod by_the_rule_set {
    use super::*;
    use dz_recorder_conformance::tool::PortRoles;

    fn rules(report: &serde_json::Value) -> &Vec<serde_json::Value> {
        report["rules"]
            .as_array()
            .unwrap_or_else(|| panic!("the report has no `rules` array: {report}"))
    }

    /// How many findings of one status a rule stated, by the tool's own report.
    fn count(report: &serde_json::Value, rule: &str, status: &str) -> u64 {
        rules(report)
            .iter()
            .find(|entry| entry["rule_id"] == rule)
            .and_then(|entry| entry["counts"][status].as_u64())
            .unwrap_or(0)
    }

    /// Every rule that stated a violation or a suspicion, with its counts.
    fn flagged(report: &serde_json::Value) -> Vec<String> {
        rules(report)
            .iter()
            .filter(|entry| {
                ["violation", "suspected"]
                    .iter()
                    .any(|status| entry["counts"][status].as_u64().unwrap_or(0) > 0)
            })
            .map(ToString::to_string)
            .collect()
    }

    /// The tool's report over a recording, on the feed's own ports.
    fn reported(recording: &Recording) -> (common::conformance::Verdict, serde_json::Value) {
        let ports = PortRoles::none()
            .with(PortRole::Mktdata, harness::DEPTH_MKTDATA_PORT)
            .with(PortRole::Refdata, harness::DEPTH_REFDATA_PORT)
            .with(PortRole::Snapshot, harness::DEPTH_SNAPSHOT_PORT);
        let (verdict, report) = common::conformance::conformance_reported(
            &recording.archive(),
            "mbo",
            harness::GROUP,
            ports,
        );
        assert_ne!(
            verdict.code, 2,
            "dz-conformance could not run at all:\n{}",
            verdict.stderr
        );
        for entry in rules(&report) {
            eprintln!("{entry}");
        }
        (verdict, report)
    }

    /// The suite's judgment of one recording: everything the tool read, no
    /// rule flagged, and at least `passes` passes of each named rule.
    fn judgment(recording: &Recording, passes: &[(&str, u64)]) -> Result<(), String> {
        let (verdict, report) = reported(recording);
        if report["read_error"] != "" {
            return Err(format!(
                "the tool stopped reading before the capture ended:\n{}",
                verdict.stderr
            ));
        }
        if report["capture_drops"] != 0 {
            return Err(format!(
                "the tool counted {} capture drops",
                report["capture_drops"]
            ));
        }
        let flagged = flagged(&report);
        if !flagged.is_empty() {
            return Err(format!(
                "the rule set flagged:\n{}\n{}",
                flagged.join("\n"),
                verdict.stderr
            ));
        }
        for (rule, at_least) in passes {
            let passed = count(&report, rule, "pass");
            if passed < *at_least {
                return Err(format!(
                    "{rule} passed {passed} times, not at least {at_least}: {report}"
                ));
            }
        }
        if verdict.code != 0 {
            return Err(format!(
                "the tool exited {}:\n{}",
                verdict.code, verdict.stderr
            ));
        }
        Ok(())
    }

    fn judge(recording: &Recording, passes: &[(&str, u64)]) {
        if let Err(why) = judgment(recording, passes) {
            panic!("{why}");
        }
    }

    #[test]
    fn adds_executes_and_cancels_pass_the_checker() {
        let recording = adds_executes_and_cancels();
        judge(
            &recording,
            &[
                (
                    "FIELD.ORDERADD_PRICE_BOUND",
                    recording.count(PortRole::Mktdata, TYPE_ORDER_ADD),
                ),
                (
                    "REF.EXEC_PRICE_BOUND",
                    recording.count(PortRole::Mktdata, TYPE_ORDER_EXECUTE),
                ),
                ("SNAP.RECONSTRUCTED_BOOK_MATCHES_SNAPSHOT", 3),
            ],
        );
    }

    /// The batched scenario. `BATCH.ID_MONOTONIC` reports only violations,
    /// so its silence here counts only beside its control,
    /// `a_falling_batch_id_fails_the_suite`. The pinned checker reports
    /// `BATCH.ATOMICITY_CONSISTENCY` only for an order left at zero remaining
    /// at a boundary, and reports nothing for it on this recording.
    #[test]
    fn batch_boundaries_pass_the_checker() {
        let recording = batched();
        assert_eq!(
            recording.batch_ids(),
            (1..=ROUNDS as u32).collect::<Vec<_>>()
        );
        judge(
            &recording,
            &[("SNAP.RECONSTRUCTED_BOOK_MATCHES_SNAPSHOT", 3)],
        );
    }

    /// **Stopped on a checker question.** The runtime sends the reset, the
    /// recovery anchored at it, and then AAA's next delta at `K + 1`, in that
    /// order by send time and in the capture (`order_recovery.rs` holds the
    /// same order on the recorders). The pinned checker classifies each
    /// port's datagrams only once its reorder window behind them has filled,
    /// so on this capture it reads the resumed delta while the recovery is
    /// still in the snapshot port's buffer, and reports
    /// `RESET.SNAPSHOT_FOLLOWS` and `DELTA.PERINSTR_FIRST_VALUE` as
    /// violations. With `-reorder-window 1` the same capture passes.
    /// `SNAP.ANCHOR_IS_MKTDATA_SEQ` waits for the mktdata buffer
    /// (`mktdataPending`); this rule has no counterpart for the snapshot
    /// buffer.
    #[test]
    #[ignore = "the pinned dz-conformance judges RESET.SNAPSHOT_FOLLOWS before the snapshot \
                port's reorder buffer releases the recovery"]
    fn a_reset_and_its_recovery_pass_the_checker() {
        let (recording, held) = reset_and_recovery();
        assert_eq!(held, 2, "the add and the cancel during the hold");
        judge(
            &recording,
            &[
                ("RESET.SNAPSHOT_FOLLOWS", 1),
                ("RESET.RECOVERY_SNAPSHOT_ANCHOR_MATCHES_RESET", 1),
                ("RESET.NO_DANGLING_DELTAS_AT_OR_BELOW_ANCHOR", 1),
            ],
        );
    }

    #[test]
    fn a_full_paced_cycle_passes_the_checker() {
        let (recording, _) = full_cycle();
        judge(
            &recording,
            &[
                ("SNAP.ROUND_ROBIN_COVERS_MANIFEST", SYMBOLS.len() as u64),
                ("SNAP.SNAPSHOT_ID_MONOTONIC", 3),
                ("SNAP.ANCHOR_MONOTONIC_PER_INSTRUMENT", 3),
                ("SNAP.RECONSTRUCTED_BOOK_MATCHES_SNAPSHOT", 3),
            ],
        );
    }

    /// `FRAME.MKTDATA_SEQ_START` and `DELTA.PERINSTR_NO_SNAPSHOT_RESET`
    /// report only violations, and the pinned checker reports neither on this
    /// recording. The restart is held by the tool-free
    /// `a_restart_starts_every_series_again`, not by this test.
    #[test]
    fn the_rule_set_passes_a_restart_into_a_new_era() {
        let (recording, _) = restart();
        judge(
            &recording,
            &[
                ("FIELD.ORDERADD_PRICE_BOUND", 1),
                ("SNAP.RECONSTRUCTED_BOOK_MATCHES_SNAPSHOT", 6),
            ],
        );
    }

    /// The negative control for the order rules, which state only what they
    /// find wrong: the mktdata datagram holding AAA's second order message is
    /// dropped and every later mktdata datagram renumbered down, so AAA's
    /// series skips while the datagram series stays gapless. The checker must
    /// name `DELTA.PERINSTR_DENSITY`, and the suite's judgment must fail.
    ///
    /// **The revert:** drop the datagram and leave the numbering. The checker
    /// sees a datagram gap, the skip is `Unverifiable`, and no violation is
    /// named.
    #[test]
    fn a_skipped_per_instrument_number_fails_the_suite() {
        let mut recording = adds_executes_and_cancels();
        let orders = order_messages(&recording, 0);
        let (_, aaa, _) = orders[0];
        let (dropped, _, _) = *orders
            .iter()
            .find(|(_, instrument, seq)| *instrument == aaa && *seq == 2)
            .expect("AAA's second order message");
        let at = recording
            .sent
            .iter()
            .position(|dg| {
                dg.role == PortRole::Mktdata
                    && DatagramHeader::decode(&dg.payload)
                        .expect("sent")
                        .sequence_number
                        == dropped
            })
            .expect("the datagram");
        recording.sent.remove(at);
        for dg in recording.sent[at..]
            .iter_mut()
            .filter(|dg| dg.role == PortRole::Mktdata)
        {
            let sequence = u64::from_le_bytes(dg.payload[4..12].try_into().expect("eight bytes"));
            dg.payload[4..12].copy_from_slice(&(sequence - 1).to_le_bytes());
        }

        let (verdict, report) = reported(&recording);
        assert!(
            count(&report, "DELTA.PERINSTR_DENSITY", "violation") > 0,
            "the checker did not name the skip: {report}"
        );
        assert_eq!(verdict.code, 1, "{}", verdict.stderr);
        let judged = judgment(&recording, &[]);
        assert!(
            judged
                .as_ref()
                .is_err_and(|why| why.contains("DELTA.PERINSTR_DENSITY")),
            "{judged:?}"
        );
    }

    /// The offset of `Batch ID` in a `BatchBoundary`: the specification's
    /// field table.
    const BATCH_ID_AT: usize = 4;

    /// Where each `BatchBoundary` stands in what was sent: the datagram's
    /// index and the message's offset in its payload.
    fn batch_boundaries(recording: &Recording) -> Vec<(usize, usize)> {
        let mut found = Vec::new();
        for (index, dg) in recording.sent.iter().enumerate() {
            if dg.role != PortRole::Mktdata {
                continue;
            }
            let decoded =
                Datagram::decode(&dg.payload, MAGIC_MBO).expect("a datagram of this feed");
            let mut at = dz_edge_core::DATAGRAM_HEADER_SIZE;
            for message in decoded.messages() {
                if message.type_id == TYPE_BATCH_BOUNDARY {
                    found.push((index, at));
                }
                at += message.bytes.len();
            }
        }
        found
    }

    /// The negative control for `BATCH.ID_MONOTONIC`, which states only what
    /// it finds wrong: the sixth boundary's `Batch ID` is rewritten from 6 to
    /// 2, so the IDs fall while every datagram stays in place. The checker
    /// must name the rule, and the suite's judgment must fail. The rule is
    /// `should`, so the tool still exits 0, and only the suite's reading of
    /// the report catches it.
    ///
    /// **The revert:** leave the `Batch ID` as sent. No violation is named.
    #[test]
    fn a_falling_batch_id_fails_the_suite() {
        let mut recording = batched();
        let (index, at) = batch_boundaries(&recording)[5];
        let batch_id = &mut recording.sent[index].payload[at + BATCH_ID_AT..at + BATCH_ID_AT + 4];
        assert_eq!(batch_id, 6u32.to_le_bytes());
        batch_id.copy_from_slice(&2u32.to_le_bytes());
        assert_eq!(recording.batch_ids()[4..7], [5, 2, 7]);

        let (verdict, report) = reported(&recording);
        assert!(
            count(&report, "BATCH.ID_MONOTONIC", "violation") > 0,
            "the checker did not name the falling Batch ID: {report}"
        );
        assert_eq!(verdict.code, 0, "{}", verdict.stderr);
        let judged = judgment(&recording, &[]);
        assert!(
            judged
                .as_ref()
                .is_err_and(|why| why.contains("BATCH.ID_MONOTONIC")),
            "{judged:?}"
        );
    }
}
