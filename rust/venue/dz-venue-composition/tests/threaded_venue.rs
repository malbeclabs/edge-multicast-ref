//! `Venue::threaded`: the variant a runtime picks the input model from, and the
//! inline handle it leaves in `adapter`.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use dz_adapter_core::threaded::{ClaimTable, DecodedSink, Decoder, Inline, Order, ThreadedAdapter};
use dz_adapter_core::{
    Adapter, AdapterError, ConnectionId, Event, EventSink, InstrumentRef, ListingSink, OrderFlags,
    OrderSnapshotSink, ParseError, Payload, RestingOrder, Scalar, Side, SideUpdate,
};
use dz_ingress_core::{BoxFuture, IngressError, Input, Received, UpstreamMessage};
use dz_venue_composition::Venue;

/// Every payload is one quote for instrument 0, keyed by its first byte.
#[derive(Default)]
struct OneQuote {
    inline: Option<Inline>,
}

struct OneQuoteDecoder;

impl Decoder for OneQuoteDecoder {
    fn decode(
        &mut self,
        payload: &Payload<'_>,
        out: &mut dyn DecodedSink,
    ) -> Result<(), ParseError> {
        let key = *payload
            .bytes
            .first()
            .ok_or(ParseError::truncated("empty"))?;
        out.upstream_message("quote");
        out.push(
            Event::Quote {
                instrument: InstrumentRef::from_admission(0),
                source_ts_ns: 0,
                bid: SideUpdate::Present {
                    px: Scalar::fixed(i64::from(key), 0),
                    qty: Scalar::fixed(1, 0),
                    source_count: None,
                },
                ask: SideUpdate::Gone,
                venue_update_id: None,
            },
            Order::Supersedes(u64::from(key)),
        );
        Ok(())
    }
}

impl ThreadedAdapter for OneQuote {
    fn decoder(&self, _conn: ConnectionId, _claims: ClaimTable) -> Box<dyn Decoder> {
        Box::new(OneQuoteDecoder)
    }
}

impl Adapter for OneQuote {
    fn message_types(&self) -> &[&'static str] {
        &["quote"]
    }

    fn poll_listings(&mut self, _out: &mut dyn ListingSink) {}

    fn on_payload(
        &mut self,
        payload: &Payload<'_>,
        out: &mut dyn EventSink,
    ) -> Result<(), ParseError> {
        let mut inline = self.inline.take().unwrap_or_default();
        let result = inline.on_payload(self, payload, out);
        self.inline = Some(inline);
        result
    }
}

/// A transport that is never connected.
struct Unused;

impl Input for Unused {
    fn connection(&self) -> ConnectionId {
        ConnectionId::new("primary")
    }

    fn connect(&mut self, _timeout: Duration) -> BoxFuture<'_, Result<(), IngressError>> {
        Box::pin(std::future::pending())
    }

    fn send<'a>(
        &'a mut self,
        _message: UpstreamMessage<'a>,
    ) -> BoxFuture<'a, Result<(), IngressError>> {
        Box::pin(std::future::pending())
    }

    fn recv<'a>(
        &'a mut self,
        _budget: Option<Duration>,
    ) -> BoxFuture<'a, Result<Received<'a>, IngressError>> {
        Box::pin(std::future::pending())
    }

    fn shutdown(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(std::future::ready(()))
    }
}

#[derive(Default)]
struct Events(Vec<String>);

impl EventSink for Events {
    fn upstream_message(&mut self, _message_type: &'static str) {}

    fn event(&mut self, event: Event<'_>) {
        self.0.push(format!("{event:?}"));
    }
}

#[test]
fn an_inline_venue_carries_no_threaded_adapter() {
    let venue = Venue::new(Box::new(OneQuote::default()), vec![Box::new(Unused)]);
    assert!(venue.threaded.is_none());
}

#[test]
fn a_threaded_venue_is_picked_by_its_variant_and_still_drives_inline() {
    let mut venue = Venue::threaded(Box::new(OneQuote::default()), vec![Box::new(Unused)]);
    assert!(venue.threaded.is_some());
    assert_eq!(venue.sources.len(), 1);
    assert!(venue.collectors.is_empty());
    assert_eq!(venue.adapter.message_types(), ["quote"]);

    // `adapter` is the same object, driven inline through the shared lock.
    let mut events = Events::default();
    for bytes in [b"\x02", b"\x02", b"\x01", b"\x03"] {
        let payload = Payload {
            bytes,
            recv_ts_ns: 1,
            connection: ConnectionId::new("primary"),
        };
        venue
            .adapter
            .on_payload(&payload, &mut events)
            .expect("parses");
    }
    assert_eq!(events.0.len(), 2, "keys 2 and 3, once each: {:?}", events.0);

    // And the threaded handle reaches that object too.
    let shared = venue.threaded.as_ref().expect("threaded");
    let held = shared.lock().expect("uncontended");
    let _decoder = held.decoder(ConnectionId::new("primary"), ClaimTable::new());
}

/// A threaded adapter that keeps every tick time it is handed, where the test
/// can read them through the inline handle's lock.
struct CountsTicks(Arc<Mutex<Vec<u64>>>);

impl ThreadedAdapter for CountsTicks {
    fn decoder(&self, _conn: ConnectionId, _claims: ClaimTable) -> Box<dyn Decoder> {
        Box::new(OneQuoteDecoder)
    }
}

impl Adapter for CountsTicks {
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
fn a_threaded_venues_inline_handle_forwards_the_tick() {
    // The threaded runtime's tick reaches the venue through `adapter`, not
    // through the threaded handle. A handle that inherited the default would
    // answer every tick with nothing, and the venue would never release a
    // unit it holds for time.
    let seen = Arc::new(Mutex::new(Vec::new()));
    let mut venue = Venue::threaded(
        Box::new(CountsTicks(Arc::clone(&seen))),
        vec![Box::new(Unused)],
    );
    let mut events = Events::default();

    venue.adapter.on_tick(7, &mut events);

    assert_eq!(*seen.lock().expect("uncontended"), [7]);
}

/// A threaded adapter whose book holds two resting orders, which its order
/// snapshot writes in the order it holds them.
struct TwoOrders;

/// The two orders [`TwoOrders`] holds.
fn resting(order_id: u64, side: Side, px: i64) -> RestingOrder<'static> {
    RestingOrder {
        order_id,
        side,
        px: Scalar::fixed(px, -2),
        qty: Scalar::fixed(3, 0),
        flags: OrderFlags::NONE,
        enter_ts_ns: 11,
    }
}

impl ThreadedAdapter for TwoOrders {
    fn decoder(&self, _conn: ConnectionId, _claims: ClaimTable) -> Box<dyn Decoder> {
        Box::new(OneQuoteDecoder)
    }
}

impl Adapter for TwoOrders {
    fn message_types(&self) -> &[&'static str] {
        &["quote"]
    }

    fn poll_listings(&mut self, _out: &mut dyn ListingSink) {}

    fn on_payload(
        &mut self,
        _payload: &Payload<'_>,
        _out: &mut dyn EventSink,
    ) -> Result<(), ParseError> {
        Ok(())
    }

    fn snapshot_orders(
        &self,
        _instrument: InstrumentRef,
        out: &mut dyn OrderSnapshotSink,
    ) -> Result<(), AdapterError> {
        out.order(resting(1, Side::Bid, 100));
        out.order(resting(2, Side::Ask, 101));
        Ok(())
    }
}

#[derive(Default)]
struct Orders(Vec<RestingOrder<'static>>);

impl OrderSnapshotSink for Orders {
    fn order(&mut self, order: RestingOrder<'_>) {
        // Kept past the call, so the fixture's fixed scalars are copied out.
        let owned = |scalar| match scalar {
            Scalar::Fixed { mantissa, exponent } => Scalar::fixed(mantissa, exponent),
            Scalar::Text(_) => panic!("the fixture writes fixed scalars"),
        };
        self.0.push(RestingOrder {
            px: owned(order.px),
            qty: owned(order.qty),
            ..order
        });
    }
}

#[test]
fn a_threaded_venues_inline_handle_forwards_the_order_snapshot() {
    // For a threaded venue the runtime snapshots `adapter`, so this handle is
    // the one forward that matters. A handle that inherited the default would
    // refuse every order snapshot the venue's book could serve.
    let venue = Venue::threaded(Box::new(TwoOrders), vec![Box::new(Unused)]);
    let mut orders = Orders::default();

    let written = venue
        .adapter
        .snapshot_orders(InstrumentRef::from_admission(0), &mut orders);

    assert_eq!(written, Ok(()));
    assert_eq!(
        orders.0,
        [resting(1, Side::Bid, 100), resting(2, Side::Ask, 101)]
    );
}
