//! A forced trade, from an adapter's statement to the specification's own rule
//! set: the `Trade` and its `Liquidation` in one datagram, joined on
//! `Trade ID`.
//!
//! `dz-publisher-runtime`'s `tests/liquidation.rs` holds the pair on the send
//! path. This suite holds it where a subscriber reads it: the publisher is
//! composed as `strike_conformance.rs` composes it, over the recording sinks of
//! the runtime's own test harness, each feed's datagrams go into an archive of
//! their own, and what is asserted is what the archive replays.
//!
//! The first test needs no tool and runs in the default build: in every
//! datagram that holds a `Liquidation`, the message before it is the `Trade` it
//! annotates. Behind the `conformance` feature, the top-of-book archive is then
//! handed to `dz-conformance -feed tob` on the ports it was sent on, and must
//! pass, and so must the market-by-price one.

#![forbid(unsafe_code)]

mod common;
// The runtime's own harness, included rather than copied, as
// `strike_conformance.rs` includes it.
#[path = "../../../publisher/dz-publisher-runtime/tests/harness/mod.rs"]
mod harness;

use std::net::SocketAddrV4;
use std::time::Duration;

use common::{record_joined_as, replay, Recorded, EGRESS_PORT, JOIN_INTERFACE, JOIN_SOURCE};
use dz_adapter_core::{
    Adapter, AdapterError, Aggressor, DepthBound, Event, EventSink, InstrumentRef, LiquidatedSide,
    Liquidation as Stated, LiquidationMethod, ListingSink, ParseError, Payload, Scalar, Side,
    SnapshotSink, TradeFlags,
};
use dz_edge_core::{AppMessage, Datagram, Feed, PortRole};
use dz_edge_mbp::MarketByPrice;
use dz_edge_tob::{Liquidation, TopOfBook, Trade};
use dz_recorder_archive::writer::RoleJoin;
use dz_recorder_core::{RecvTsKind, Sink};
use dz_recorder_replay::OwnedDatagram;
use harness::{Arrive, Harness, Recorder};

const SYMBOLS: [&str; 2] = ["AAA", "BBB"];

/// How long the publisher runs, in seconds of the harness's clock.
const SECONDS: u64 = 12;

/// A venue with two instruments, a quote for each every second, and a trade
/// for each every second, every other one of them a liquidation.
struct Venue {
    handles: Vec<InstrumentRef>,
    book: bool,
}

impl Adapter for Venue {
    fn message_types(&self) -> &[&'static str] {
        &["quote", "trade", "level"]
    }

    fn poll_listings(&mut self, out: &mut dyn ListingSink) {
        self.handles.clear();
        for symbol in SYMBOLS {
            let handle = out
                .list(&harness::spec(symbol))
                .expect("two instruments are inside the selection policy");
            self.handles.push(handle);
        }
    }

    fn on_payload(
        &mut self,
        _payload: &Payload<'_>,
        _out: &mut dyn EventSink,
    ) -> Result<(), ParseError> {
        Ok(())
    }

    fn snapshot(
        &self,
        _instrument: InstrumentRef,
        out: &mut dyn SnapshotSink,
    ) -> Result<DepthBound, AdapterError> {
        if !self.book {
            return Err(AdapterError::NotReady {
                detail: "the book has not bootstrapped",
            });
        }
        out.level(
            Side::Bid,
            Scalar::text("100.25"),
            Scalar::text("2.500"),
            None,
        );
        Ok(DepthBound::Complete)
    }
}

/// A trade with a rising venue identifier, a liquidation when `forced`.
fn trade(
    instrument: InstrumentRef,
    source_ts_ns: u64,
    trade_id: u64,
    forced: bool,
) -> Event<'static> {
    Event::Trade {
        instrument,
        source_ts_ns,
        px: Scalar::text("100.25"),
        qty: Scalar::text("0.500"),
        aggressor: Aggressor::Sell,
        trade_id: Some(trade_id),
        cumulative_volume: None,
        flags: TradeFlags::NONE,
        liquidation: forced.then_some(Stated {
            liquidated: LiquidatedSide::Long,
            adl: trade_id.is_multiple_of(4),
            method: LiquidationMethod::Market,
            mark_px: Some(Scalar::text("100.30")),
            user: Some([0x42; 20]),
        }),
    }
}

/// One port role of one feed: where the runtime sends it and what it sent.
struct Tap {
    role: PortRole,
    port: u16,
    recorder: Recorder,
    taken: usize,
}

/// What one feed's recorder host would have received.
struct FeedCapture {
    taps: Vec<Tap>,
    sent: Vec<OwnedDatagram>,
}

impl FeedCapture {
    fn new(taps: Vec<(PortRole, u16, Recorder)>) -> Self {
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
        }
    }

    fn drain(&mut self, recv_ts_ns: &mut u64) {
        for tap in &mut self.taps {
            let all = tap.recorder.datagrams();
            for payload in &all[tap.taken..] {
                let wire_payload_len = u32::try_from(payload.len()).expect("a datagram is small");
                self.sent.push(OwnedDatagram {
                    payload: payload.clone(),
                    src: SocketAddrV4::new(harness::SOURCE, EGRESS_PORT),
                    dst: SocketAddrV4::new(harness::GROUP, tap.port),
                    role: tap.role,
                    recv_ts_ns: *recv_ts_ns,
                    recv_ts_kind: RecvTsKind::KernelSoftware,
                    drop_delta: 0,
                    ttl: Some(4),
                    link_headers: None,
                    wire_payload_len,
                });
                *recv_ts_ns += 1_000;
            }
            tap.taken = all.len();
        }
    }

    fn joins(&self) -> Vec<RoleJoin> {
        self.taps
            .iter()
            .map(|tap| RoleJoin {
                role: tap.role,
                group: harness::GROUP,
                port: tap.port,
                interface: Some(JOIN_INTERFACE.to_owned()),
                source: Some(JOIN_SOURCE),
            })
            .collect()
    }

    fn port(&self, role: PortRole) -> u16 {
        self.taps
            .iter()
            .find(|tap| tap.role == role)
            .expect("the feed carries this port role")
            .port
    }

    fn record(&self, feed: &str) -> Recorded {
        record_joined_as(self.joins(), feed, |writer| {
            for dg in &self.sent {
                Sink::write(writer, &dg.as_recorded())
                    .expect("the write path never fails the caller");
            }
            self.sent.len() as u64
        })
    }
}

struct Capture {
    tob: FeedCapture,
    mbp: FeedCapture,
    recv_ts_ns: u64,
}

impl Capture {
    fn of(h: &Harness) -> Self {
        let tob = h.tob.as_ref().expect("a top-of-book feed");
        let mbp = h.mbp.as_ref().expect("a market-by-price feed");
        Self {
            tob: FeedCapture::new(vec![
                (
                    PortRole::Mktdata,
                    harness::MKTDATA_PORT,
                    tob.mktdata.clone(),
                ),
                (
                    PortRole::Refdata,
                    harness::REFDATA_PORT,
                    tob.refdata.clone(),
                ),
            ]),
            mbp: FeedCapture::new(vec![
                (
                    PortRole::Mktdata,
                    harness::DEPTH_MKTDATA_PORT,
                    mbp.mktdata.clone(),
                ),
                (
                    PortRole::Refdata,
                    harness::DEPTH_REFDATA_PORT,
                    mbp.refdata.clone(),
                ),
                (
                    PortRole::Snapshot,
                    harness::DEPTH_SNAPSHOT_PORT,
                    mbp.snapshot.clone().expect("a depth feed's snapshot port"),
                ),
            ]),
            recv_ts_ns: 0,
        }
    }

    /// Called after every call into the publisher, so the capture's order is
    /// the order the publisher sent in.
    fn drain(&mut self, h: &Harness) {
        let now = dz_publisher_refdata::Clock::unix_ns(&h.clock);
        self.recv_ts_ns = self.recv_ts_ns.max(now);
        self.tob.drain(&mut self.recv_ts_ns);
        self.mbp.drain(&mut self.recv_ts_ns);
    }
}

struct Run {
    tob: Recorded,
    mbp: Recorded,
    tob_capture: FeedCapture,
    mbp_capture: FeedCapture,
    /// How many liquidations the venue stated.
    forced: usize,
}

/// Runs the publisher with both feeds on one shard, the venue trading every
/// instrument every second and every other trade a liquidation.
fn run() -> Run {
    // A rotation, so the depth feed's snapshot port carries traffic and its
    // rule set judges a port somebody used.
    let mut h = harness::harness_both_with_rotation(Duration::from_secs(4));
    let mut capture = Capture::of(&h);
    let mut venue = Venue {
        handles: Vec::new(),
        book: false,
    };

    h.publisher.declare_venue_timestamps(&venue);
    assert!(h.publisher.poll_listings(&mut venue));
    assert!(h.publisher.tick().is_none());
    capture.drain(&h);

    let mut trade_id: u64 = 0;
    let mut forced = 0;
    for second in 1..=SECONDS {
        h.clock.advance(Duration::from_secs(1));
        assert!(h.publisher.poll_listings(&mut venue));
        capture.drain(&h);

        let source_ts_ns = dz_publisher_refdata::Clock::unix_ns(&h.clock);
        if second == 1 {
            for handle in venue.handles.clone() {
                h.publisher.upstream_message("level");
                h.publisher.arrive(harness::bid_level(handle, source_ts_ns));
            }
            venue.book = true;
            capture.drain(&h);
        }
        for handle in venue.handles.clone() {
            h.publisher.upstream_message("quote");
            h.publisher.arrive(harness::quote(handle, source_ts_ns));
            capture.drain(&h);
            trade_id += 1;
            let is_forced = trade_id.is_multiple_of(2);
            forced += usize::from(is_forced);
            h.publisher.upstream_message("trade");
            h.publisher
                .arrive(trade(handle, source_ts_ns, trade_id, is_forced));
            capture.drain(&h);
        }

        if let Some(Err(error)) = h.publisher.periodic_snapshot(&venue) {
            panic!("a periodic snapshot was refused: {error}");
        }
        capture.drain(&h);
        assert!(
            h.publisher.tick().is_none(),
            "a guard ended the publisher at second {second}"
        );
        capture.drain(&h);
    }
    assert_eq!(h.publisher.refusals().total(), 0, "nothing was refused");

    Run {
        tob: capture.tob.record(TopOfBook::NAME),
        mbp: capture.mbp.record(MarketByPrice::NAME),
        tob_capture: capture.tob,
        mbp_capture: capture.mbp,
        forced,
    }
}

/// Every `(Trade, Liquidation)` pair the archive's mktdata port holds, read
/// back out of the object: each `Liquidation` with the message before it in
/// its own datagram, which must be its `Trade`.
fn pairs(archive: &Recorded, magic: u16, mktdata_port: u16) -> Vec<(Trade, Liquidation)> {
    let mut out = Vec::new();
    for dg in replay(&archive.object)
        .iter()
        .filter(|dg| dg.dst.port() == mktdata_port)
    {
        let decoded = Datagram::decode(&dg.payload, magic).expect("a datagram of this feed");
        let messages: Vec<_> = decoded.messages().collect();
        for (at, message) in messages.iter().enumerate() {
            if message.type_id != Liquidation::TYPE_ID {
                continue;
            }
            let liquidation = Liquidation::decode(message.bytes).expect("a liquidation decodes");
            let before = at
                .checked_sub(1)
                .map(|i| &messages[i])
                .filter(|m| m.type_id == Trade::TYPE_ID)
                .unwrap_or_else(|| {
                    panic!(
                        "Trade ID {}: the liquidation is not behind a trade in its datagram",
                        liquidation.trade_id
                    )
                });
            let trade = Trade::decode(before.bytes).expect("a trade decodes");
            out.push((trade, liquidation));
        }
    }
    out
}

#[test]
fn a_trade_and_its_liquidation_arrive_in_one_datagram_joined_on_trade_id() {
    let run = run();
    for (feed, archive, capture, magic) in [
        ("top-of-book", &run.tob, &run.tob_capture, TopOfBook::MAGIC),
        (
            "market-by-price",
            &run.mbp,
            &run.mbp_capture,
            MarketByPrice::MAGIC,
        ),
    ] {
        let pairs = pairs(archive, magic, capture.port(PortRole::Mktdata));
        assert_eq!(
            pairs.len(),
            run.forced,
            "{feed}: every liquidation the venue stated is in the archive, behind its trade"
        );
        for (trade, liquidation) in &pairs {
            assert!(
                liquidation.annotates(trade),
                "{feed}: Trade ID {} is joined to trade {}",
                liquidation.trade_id,
                trade.trade_id
            );
            assert!(
                liquidation.trade_id.is_multiple_of(2),
                "{feed}: only forced trades"
            );
            assert_eq!(
                liquidation.flags.is_adl(),
                liquidation.trade_id.is_multiple_of(4)
            );
        }
    }
}

#[cfg(feature = "conformance")]
mod by_the_rule_set {
    use super::*;
    use dz_recorder_conformance::tool::PortRoles;

    /// Every rule that stated a violation or a suspicion, with its counts.
    fn flagged(report: &serde_json::Value) -> Vec<String> {
        report["rules"]
            .as_array()
            .unwrap_or_else(|| panic!("the report has no `rules` array: {report}"))
            .iter()
            .filter(|entry| {
                ["violation", "suspected"]
                    .iter()
                    .any(|status| entry["counts"][status].as_u64().unwrap_or(0) > 0)
            })
            .map(ToString::to_string)
            .collect()
    }

    fn judge(feed: &str, archive: &Recorded, capture: &FeedCapture) {
        let mut ports = PortRoles::none();
        for tap in &capture.taps {
            ports = ports.with(tap.role, tap.port);
        }
        let (verdict, report) =
            common::conformance::conformance_reported(archive, feed, harness::GROUP, ports);
        assert_ne!(
            verdict.code, 2,
            "dz-conformance could not run at all:\n{}",
            verdict.stderr
        );
        assert_eq!(
            report["read_error"], "",
            "{feed}: the tool stopped reading before the capture ended:\n{}",
            verdict.stderr
        );
        let flagged = flagged(&report);
        assert!(
            flagged.is_empty(),
            "{feed}: the rule set flagged:\n{}\n{}",
            flagged.join("\n"),
            verdict.stderr
        );
        verdict.assert_clean();
    }

    #[test]
    fn the_rule_set_passes_top_of_book_with_liquidations() {
        let run = run();
        assert!(run.forced > 0);
        judge("tob", &run.tob, &run.tob_capture);
    }

    #[test]
    fn the_rule_set_passes_market_by_price_with_liquidations() {
        let run = run();
        assert!(run.forced > 0);
        judge("mbp", &run.mbp, &run.mbp_capture);
    }
}
