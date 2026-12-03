//! The tick calls the adapter's time hook, and what the hook writes reaches
//! the wire with no payload after it.
//!
//! A venue that writes a block across several files knows the block is
//! complete when a later block appears, or when a grace period ends with
//! nothing more written. Before the hook, the second case waited for the next
//! payload. These tests drive one tick body, [`Ticker::tick`], against a
//! harness publisher and a [`ManualClock`](dz_publisher_runtime::ManualClock),
//! so every time is stated and nothing sleeps.

mod harness;

use std::cell::RefCell;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dz_adapter_core::{
    Adapter, ConnectionId, EventSink, InstrumentRef, ListingSink, ParseError, Payload,
};
use dz_edge_tob::Quote;
use dz_publisher_refdata::MemoryStore;
use dz_publisher_runtime::run::{Tick, Ticker};
use dz_publisher_runtime::{Exit, ManualClock, Publisher};
use harness::{feed, harness};

/// The `Type ID` of a `Quote` on the top-of-book feed, transcribed from the
/// specification's table.
const QUOTE: u8 = 0x03;

/// The grace the adapter below holds a quote for, the motivating venue's.
const GRACE: Duration = Duration::from_millis(500);

/// An adapter that holds the quote a payload states until its grace ends, and
/// releases it from the hook.
///
/// The payload's bytes are the venue's own timestamp, in decimal. The quote
/// carries it, so the test can tell the released quote is the held one.
#[derive(Default)]
struct HoldsAQuote {
    instrument: Option<InstrumentRef>,
    /// The venue timestamp, the payload's receive stamp, and the deadline.
    held: Option<(u64, u64, u64)>,
}

impl Adapter for HoldsAQuote {
    fn message_types(&self) -> &[&'static str] {
        &["quote"]
    }

    fn poll_listings(&mut self, out: &mut dyn ListingSink) {
        self.instrument = out.list(&harness::spec("A-B"));
    }

    fn on_payload(
        &mut self,
        payload: &Payload<'_>,
        out: &mut dyn EventSink,
    ) -> Result<(), ParseError> {
        let source_ts_ns = core::str::from_utf8(payload.bytes)
            .ok()
            .and_then(|text| text.parse().ok())
            .ok_or(ParseError::malformed("not a timestamp"))?;
        out.upstream_message("quote");
        if self.instrument.is_some() {
            let deadline_ns = payload.recv_ts_ns + GRACE.as_nanos() as u64;
            self.held = Some((source_ts_ns, payload.recv_ts_ns, deadline_ns));
        }
        Ok(())
    }

    fn on_tick(&mut self, now_ns: u64, out: &mut dyn EventSink) {
        let (Some(instrument), Some((source_ts_ns, recv_ts_ns, deadline_ns))) =
            (self.instrument, self.held)
        else {
            return;
        };
        if now_ns < deadline_ns {
            return;
        }
        self.held = None;
        out.payload_scope(Some(recv_ts_ns));
        out.event(harness::quote(instrument, source_ts_ns));
    }
}

fn shared(adapter: impl Adapter + 'static) -> Arc<Mutex<Box<dyn Adapter>>> {
    Arc::new(Mutex::new(Box::new(adapter)))
}

/// A tick at the publisher's own wall clock, as the live loops build one.
fn on_the_clock(publisher: &RefCell<Publisher<MemoryStore, ManualClock>>) -> Tick {
    Tick {
        now_ns: Some(publisher.borrow().unix_ns()),
    }
}

#[test]
fn a_unit_held_from_a_payload_is_released_by_the_tick_with_no_payload_after_it() {
    let h = harness(feed());
    let clock = h.clock.clone();
    let mktdata = h.mktdata().clone();
    let publisher = RefCell::new(h.publisher);
    let adapter = shared(HoldsAQuote::default());
    let mut ticker = Ticker::new();

    // The first tick admits the instrument.
    assert!(ticker
        .tick(
            &publisher,
            &adapter,
            on_the_clock(&publisher),
            Duration::ZERO
        )
        .is_none());

    // One payload, delivered the way a driver delivers it: the adapter writes
    // into the publisher itself.
    let source_ts_ns = 1_699_999_999_999_000_000;
    let text = source_ts_ns.to_string();
    let payload = Payload {
        bytes: text.as_bytes(),
        recv_ts_ns: dz_ingress_core::Clock::wall_ns(&clock),
        connection: ConnectionId::new("upstream"),
    };
    adapter
        .lock()
        .expect("uncontended")
        .on_payload(&payload, &mut *publisher.borrow_mut())
        .expect("a timestamp");

    let quotes = || -> Vec<Quote> {
        mktdata
            .messages()
            .iter()
            .filter(|(type_id, _)| *type_id == QUOTE)
            .map(|(_, bytes)| Quote::decode(bytes).expect("composed"))
            .collect()
    };

    clock.advance(Duration::from_millis(400));
    assert!(ticker
        .tick(
            &publisher,
            &adapter,
            on_the_clock(&publisher),
            Duration::ZERO
        )
        .is_none());
    assert!(quotes().is_empty(), "released before its grace ended");

    clock.advance(Duration::from_millis(200));
    assert!(ticker
        .tick(
            &publisher,
            &adapter,
            on_the_clock(&publisher),
            Duration::ZERO
        )
        .is_none());
    let released = quotes();
    assert_eq!(released.len(), 1, "the tick released the held quote, once");
    assert_eq!(released[0].source_timestamp_ns, source_ts_ns);
}

/// An adapter whose hook names an upstream message on every tick and emits
/// nothing.
struct NamesAMessageEveryTick;

impl Adapter for NamesAMessageEveryTick {
    fn message_types(&self) -> &[&'static str] {
        &["quote"]
    }

    fn poll_listings(&mut self, _out: &mut dyn ListingSink) {}

    fn on_tick(&mut self, _now_ns: u64, out: &mut dyn EventSink) {
        out.upstream_message("quote");
    }

    fn on_payload(
        &mut self,
        _payload: &Payload<'_>,
        _out: &mut dyn EventSink,
    ) -> Result<(), ParseError> {
        Ok(())
    }
}

#[test]
fn a_tick_is_not_an_upstream_message_to_the_idle_guard() {
    // Counted as one, a hook that named a message on every tick would make
    // the guard read *upstream in, nothing out* on a quiet market, and end a
    // healthy process after one window.
    let mut guarded = feed();
    guarded.idle_guard = Duration::from_secs(1);
    let h = harness(guarded);
    let clock = h.clock.clone();
    let publisher = RefCell::new(h.publisher);
    let adapter = shared(NamesAMessageEveryTick);
    let mut ticker = Ticker::new();

    for tick in 0..300 {
        let exit = ticker.tick(
            &publisher,
            &adapter,
            on_the_clock(&publisher),
            Duration::ZERO,
        );
        assert_ne!(
            exit,
            Some(Exit::IdleGuard),
            "the guard fired at tick {tick}"
        );
        clock.advance(Duration::from_millis(10));
    }
}

/// An adapter that keeps every time its hook is handed.
struct KeepsTheTime(Arc<Mutex<Vec<u64>>>);

impl Adapter for KeepsTheTime {
    fn message_types(&self) -> &[&'static str] {
        &["quote"]
    }

    fn poll_listings(&mut self, _out: &mut dyn ListingSink) {}

    fn on_tick(&mut self, now_ns: u64, _out: &mut dyn EventSink) {
        self.0.lock().expect("uncontended").push(now_ns);
    }

    fn on_payload(
        &mut self,
        _payload: &Payload<'_>,
        _out: &mut dyn EventSink,
    ) -> Result<(), ParseError> {
        Ok(())
    }
}

#[test]
fn the_clock_the_hook_reads_does_not_go_backwards() {
    let h = harness(feed());
    let clock = h.clock.clone();
    let publisher = RefCell::new(h.publisher);
    let seen = Arc::new(Mutex::new(Vec::new()));
    let adapter = shared(KeepsTheTime(Arc::clone(&seen)));
    let mut ticker = Ticker::new();

    assert!(ticker
        .tick(
            &publisher,
            &adapter,
            on_the_clock(&publisher),
            Duration::ZERO
        )
        .is_none());
    // The host clock steps back a second, as a correction does.
    let before = dz_ingress_core::Clock::wall_ns(&clock);
    clock.step_unix_ns(before - 1_000_000_000);
    assert!(ticker
        .tick(
            &publisher,
            &adapter,
            on_the_clock(&publisher),
            Duration::ZERO
        )
        .is_none());

    let seen = seen.lock().expect("uncontended");
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[0], before);
    assert_eq!(seen[1], seen[0], "the hook saw time run backwards");
}

#[test]
fn a_tick_with_no_time_calls_no_hook() {
    // An offline run ticks the body on the host clock to settle its startup,
    // and the adapter must not see that time: its output would then depend on
    // how fast the run went.
    let h = harness(feed());
    let clock = h.clock.clone();
    let publisher = RefCell::new(h.publisher);
    let seen = Arc::new(Mutex::new(Vec::new()));
    let adapter = shared(KeepsTheTime(Arc::clone(&seen)));
    let mut ticker = Ticker::new();

    for _ in 0..3 {
        assert!(ticker
            .tick(&publisher, &adapter, Tick { now_ns: None }, Duration::ZERO)
            .is_none());
        clock.advance(Duration::from_millis(10));
    }
    assert!(
        seen.lock().expect("uncontended").is_empty(),
        "a tick with no time called the hook"
    );

    // A tick with a time after them calls the hook once, with that time.
    let now_ns = publisher.borrow().unix_ns();
    assert!(ticker
        .tick(
            &publisher,
            &adapter,
            Tick {
                now_ns: Some(now_ns)
            },
            Duration::ZERO,
        )
        .is_none());
    assert_eq!(*seen.lock().expect("uncontended"), vec![now_ns]);
}

/// The `Type ID`s of an `InstrumentReset` and a snapshot group's two ends on
/// the market-by-price feed, transcribed from the specification's tables.
const INSTRUMENT_RESET: u8 = 0x14;
const SNAPSHOT_BEGIN: u8 = 0x20;
const SNAPSHOT_END: u8 = 0x22;

/// The receive-to-send latency observations, summed over the family's series.
fn recv_to_send_observations(exposition: &str) -> u64 {
    exposition
        .lines()
        .filter(|line| line.starts_with("dz_publisher_recv_to_send_latency_seconds_count"))
        .filter_map(|line| line.rsplit(' ').next())
        .filter_map(|value| value.parse::<f64>().ok())
        .map(|value| value as u64)
        .sum()
}

/// An adapter whose first tick releases a quote scoped to the payload that
/// opened it, leaving the scope open, and whose second tick emits a quote with
/// no scope of its own.
struct ScopesOnlyItsFirstTick {
    instrument: Option<InstrumentRef>,
    ticks: u32,
    recv_ts_ns: u64,
}

impl Adapter for ScopesOnlyItsFirstTick {
    fn message_types(&self) -> &[&'static str] {
        &["quote"]
    }

    fn poll_listings(&mut self, out: &mut dyn ListingSink) {
        self.instrument = out.list(&harness::spec("A-B"));
    }

    fn on_payload(
        &mut self,
        _payload: &Payload<'_>,
        _out: &mut dyn EventSink,
    ) -> Result<(), ParseError> {
        Ok(())
    }

    fn on_tick(&mut self, _now_ns: u64, out: &mut dyn EventSink) {
        let Some(instrument) = self.instrument else {
            return;
        };
        self.ticks += 1;
        let source_ts_ns = 1_700_000_000_000_000_000 + u64::from(self.ticks);
        match self.ticks {
            1 => {
                out.payload_scope(Some(self.recv_ts_ns));
                out.event(harness::quote(instrument, source_ts_ns));
            }
            2 => out.event(harness::quote(instrument, source_ts_ns)),
            _ => {}
        }
    }
}

#[test]
fn a_scope_the_hook_opened_ends_with_the_hook() {
    // A quote the next tick emits with no scope came from no payload, so no
    // arrival latency may be measured for it. Left open, the first tick's
    // scope would measure it from that tick's payload.
    let h = harness(feed());
    let clock = h.clock.clone();
    let mktdata = h.mktdata().clone();
    let metrics = Arc::clone(&h.metrics);
    let publisher = RefCell::new(h.publisher);
    let recv_ts_ns = publisher.borrow().unix_ns() - 1_000_000;
    let adapter = shared(ScopesOnlyItsFirstTick {
        instrument: None,
        ticks: 0,
        recv_ts_ns,
    });
    let mut ticker = Ticker::new();

    for _ in 0..2 {
        assert!(ticker
            .tick(&publisher, &adapter, on_the_clock(&publisher))
            .is_none());
        clock.advance(Duration::from_millis(10));
    }

    let quotes = mktdata
        .messages()
        .iter()
        .filter(|(type_id, _)| *type_id == QUOTE)
        .count();
    assert_eq!(quotes, 2, "both ticks' quotes were sent");
    assert_eq!(
        recv_to_send_observations(&metrics.render()),
        1,
        "only the scoped quote is measured from a payload"
    );
}

/// A depth adapter whose hook finds its book wrong on its first tick.
struct DesynchronisesOnItsFirstTick {
    inner: harness::FakeAdapter,
    said: bool,
}

impl Adapter for DesynchronisesOnItsFirstTick {
    fn message_types(&self) -> &[&'static str] {
        self.inner.message_types()
    }

    fn poll_listings(&mut self, out: &mut dyn ListingSink) {
        self.inner.poll_listings(out);
    }

    fn on_payload(
        &mut self,
        payload: &Payload<'_>,
        out: &mut dyn EventSink,
    ) -> Result<(), ParseError> {
        self.inner.on_payload(payload, out)
    }

    fn snapshot(
        &self,
        instrument: InstrumentRef,
        out: &mut dyn dz_adapter_core::SnapshotSink,
    ) -> Result<dz_adapter_core::DepthBound, dz_adapter_core::AdapterError> {
        self.inner.snapshot(instrument, out)
    }

    fn on_tick(&mut self, _now_ns: u64, out: &mut dyn EventSink) {
        if self.said {
            return;
        }
        if let Some(&instrument) = self.inner.handles().first() {
            out.desynchronised(instrument, dz_adapter_core::Desync::UpstreamGap);
            self.said = true;
        }
    }
}

#[test]
fn a_reset_the_hook_says_is_snapshotted_on_the_same_tick() {
    // The hook runs before the recovery snapshots. Run after them, the
    // snapshot its reset obliges would wait for the next tick, and so would
    // every subscriber holding the instrument.
    let h = harness(harness::depth_feed());
    let mktdata = h.mktdata().clone();
    let snapshot = h.snapshot().clone();
    let publisher = RefCell::new(h.publisher);
    let adapter = shared(DesynchronisesOnItsFirstTick {
        inner: harness::FakeAdapter::new(&["ONE"]).with_book(&[
            (dz_adapter_core::Side::Bid, "0.41", "5"),
            (dz_adapter_core::Side::Ask, "0.43", "7"),
        ]),
        said: false,
    });
    let mut ticker = Ticker::new();

    // One tick: the poll admits the instrument, and the hook says it is wrong.
    assert!(ticker
        .tick(&publisher, &adapter, on_the_clock(&publisher))
        .is_none());

    assert!(
        mktdata.type_ids().contains(&INSTRUMENT_RESET),
        "the hook's reset reached the wire"
    );
    let ids = snapshot.type_ids();
    assert_eq!(
        ids.first().copied(),
        Some(SNAPSHOT_BEGIN),
        "the recovery snapshot was taken on the tick that said the reset"
    );
    assert_eq!(ids.last().copied(), Some(SNAPSHOT_END));
}
