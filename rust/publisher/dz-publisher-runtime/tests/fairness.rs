//! An input with a backlog does not starve the tick.
//!
//! A file the publisher is behind on stays ready until it catches up, and in
//! the inline model every driver and the tick share one task. These tests run
//! [`inline::publish`] over such an input, against a harness publisher and a
//! [`ManualClock`](dz_publisher_runtime::ManualClock) that only the payloads
//! move, so the backlog is seconds long and nothing sleeps.

mod harness;

use std::cell::RefCell;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dz_adapter_core::{Adapter, ConnectionId, EventSink, ListingSink, ParseError, Payload};
use dz_edge_core::{AppMessage, Datagram, Heartbeat};
use dz_edge_tob::MAGIC_TOB;
use dz_ingress_core::{
    BackoffPolicy, BoxFuture, IngressError, Input, Policy, Received, UpstreamMessage, TURN_BUDGET,
};
use dz_publisher_runtime::run::TICK;
use dz_publisher_runtime::{inline, Exit, ManualClock, MetricsObserver};
use harness::{feed, harness};

/// What one payload costs the clock.
const COST: Duration = Duration::from_micros(200);

/// Five seconds of backlog at [`COST`].
const BACKLOG: usize = 25_000;

/// An input with a backlog: `left` payloads, all ready, then a fault retrying
/// cannot fix, which ends the run.
struct Backlog {
    left: usize,
}

impl Input for Backlog {
    fn connection(&self) -> ConnectionId {
        ConnectionId::new("upstream")
    }

    fn connect(&mut self, _timeout: Duration) -> BoxFuture<'_, Result<(), IngressError>> {
        Box::pin(async { Ok(()) })
    }

    fn send<'a>(
        &'a mut self,
        _message: UpstreamMessage<'a>,
    ) -> BoxFuture<'a, Result<(), IngressError>> {
        Box::pin(async { Ok(()) })
    }

    fn recv<'a>(
        &'a mut self,
        _budget: Option<Duration>,
    ) -> BoxFuture<'a, Result<Received<'a>, IngressError>> {
        Box::pin(async move {
            if self.left == 0 {
                return Err(IngressError::fatal("the backlog is spent"));
            }
            self.left -= 1;
            Ok(Received::Payload {
                bytes: b"line",
                ts_ns: None,
            })
        })
    }

    fn shutdown(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

/// Names a message for every payload and publishes nothing, spending
/// [`COST`] of the clock on each: the channel has only heartbeats to send.
struct Reads(ManualClock);

impl Adapter for Reads {
    fn message_types(&self) -> &[&'static str] {
        &["line"]
    }

    fn poll_listings(&mut self, _out: &mut dyn ListingSink) {}

    fn on_payload(
        &mut self,
        _payload: &Payload<'_>,
        out: &mut dyn EventSink,
    ) -> Result<(), ParseError> {
        out.upstream_message("line");
        self.0.advance(COST);
        Ok(())
    }
}

fn policy() -> Policy {
    Policy {
        connect_timeout: Duration::from_secs(5),
        backoff: BackoffPolicy::new(Duration::from_millis(500), Duration::from_secs(30))
            .expect("a valid pair"),
        rate_limit_per_second: 0,
        idle_timeout: None,
    }
}

#[test]
fn heartbeats_keep_their_interval_while_an_input_drains_a_backlog() {
    let h = harness(feed());
    let clock = h.clock.clone();
    let mktdata = h.mktdata().clone();
    let metrics = Arc::clone(&h.metrics);
    let publisher = RefCell::new(h.publisher);
    let adapter: Arc<Mutex<Box<dyn Adapter>>> =
        Arc::new(Mutex::new(Box::new(Reads(clock.clone()))));
    let observer = MetricsObserver::new(Arc::clone(&metrics));
    let inputs: Vec<(Box<dyn Input>, bool, Policy)> =
        vec![(Box::new(Backlog { left: BACKLOG }), true, policy())];

    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("a runtime");
    let exit = runtime.block_on(inline::publish(
        &publisher, &adapter, inputs, &clock, &observer,
    ));
    assert!(
        matches!(exit, Exit::ConsistencyGuard(_)),
        "the spent backlog ends the run: {exit:?}"
    );

    let heartbeats: Vec<u64> = mktdata
        .datagrams()
        .iter()
        .filter_map(|datagram| {
            let decoded = Datagram::decode(datagram, MAGIC_TOB).expect("composed");
            decoded
                .messages()
                .any(|message| message.type_id == Heartbeat::TYPE_ID)
                .then(|| decoded.header().send_timestamp_ns)
        })
        .collect();
    assert!(
        heartbeats.len() >= 5,
        "{} heartbeats across five seconds of backlog",
        heartbeats.len()
    );
    let interval = feed().heartbeat_interval;
    let bound = interval + TICK + TURN_BUDGET + COST;
    for pair in heartbeats.windows(2) {
        let apart = Duration::from_nanos(pair[1] - pair[0]);
        assert!(
            apart <= bound,
            "two heartbeats {apart:?} apart, more than {bound:?}: {heartbeats:?}"
        );
    }

    let rendered = metrics.render();
    let ticks: u64 = rendered
        .lines()
        .find_map(|line| line.strip_prefix("dz_publisher_tick_lateness_seconds_count"))
        .and_then(|rest| rest.rsplit(' ').next())
        .and_then(|count| count.parse().ok())
        .unwrap_or_else(|| panic!("no tick lateness count in:\n{rendered}"));
    assert!(ticks > 400, "{ticks} ticks across five seconds");
}
