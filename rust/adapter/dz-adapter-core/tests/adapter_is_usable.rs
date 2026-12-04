//! An adapter, held behind a `Box<dyn Adapter>` and driven the way the runtime
//! will drive one.
//!
//! Two properties, and both are about the trait rather than about this adapter.
//! It is object-safe, which is what lets configuration select between several
//! linked implementations. And it can be exercised end to end with no network,
//! no socket, no runtime and no clock — which is the property a venue's own
//! mapping tests depend on, and the same property that makes the offline
//! re-lowering comparison possible at all.

use dz_adapter_core::{
    Adapter, AdapterError, AssetClass, ConnectionId, DepthBound, DisconnectReason, Event,
    EventSink, InstrumentRef, InstrumentSpec, ListingSink, MarketModel, ParseError, Payload,
    Presence, PriceBound, Scalar, SettleType, Side, SideUpdate, SnapshotSink, TradeFlags,
    UpstreamSink, VenueTimestampKind, DEFAULT_SHARD,
};
use dz_adapter_core::{Desync, OrderSnapshotSink, RestingOrder};

// ---------------------------------------------------------------- the runtime

/// What the runtime does with an admitted set, reduced to what a test needs:
/// hand out dense handles, and remember what was offered.
#[derive(Default)]
struct Listings {
    admitted: Vec<String>,
    /// The shard each admission named, so that what an adapter calling `list`
    /// resolves to is asserted rather than assumed.
    shards: Vec<String>,
    delisted: Vec<InstrumentRef>,
    /// Instruments beyond this are declined, standing in for the selection
    /// policy's published cap.
    cap: usize,
}

/// This sink implements `list_on` and not `list`, which is the whole point of
/// the trait's direction: a sink written before shards existed does not compile
/// against it, and the compile failure is asserted on `ListingSink` itself.
impl ListingSink for Listings {
    fn list_on(&mut self, shard: &str, spec: &InstrumentSpec<'_>) -> Option<InstrumentRef> {
        if let Some(index) = self.admitted.iter().position(|s| s == spec.symbol) {
            // Re-offering is free and returns the handle already minted, which
            // is what lets an adapter offer its whole set on every poll.
            return Some(InstrumentRef::from_admission(index as u32));
        }
        if self.admitted.len() >= self.cap {
            return None;
        }
        self.admitted.push(spec.symbol.to_string());
        self.shards.push(shard.to_string());
        Some(InstrumentRef::from_admission(
            (self.admitted.len() - 1) as u32,
        ))
    }

    fn delist(&mut self, instrument: InstrumentRef) {
        self.delisted.push(instrument);
    }
}

#[derive(Default)]
struct Events {
    message_types: Vec<&'static str>,
    quotes: usize,
    levels: usize,
    trades: usize,
    clears: usize,
    /// Every payload scope this sink was told about, in order. Nothing here
    /// opens one: the driver does, and this is how a test tells the difference.
    scopes: Vec<Option<u64>>,
}

impl EventSink for Events {
    fn upstream_message(&mut self, message_type: &'static str) {
        self.message_types.push(message_type);
    }

    fn payload_scope(&mut self, recv_ts_ns: Option<u64>) {
        self.scopes.push(recv_ts_ns);
    }

    fn event(&mut self, event: Event<'_>) {
        match event {
            Event::Quote { .. } => self.quotes += 1,
            Event::Trade { .. } => self.trades += 1,
            Event::Level { .. } => self.levels += 1,
            Event::Clear { .. } => self.clears += 1,
            _ => {}
        }
    }
}

#[derive(Default)]
struct Frames(Vec<String>);

impl UpstreamSink for Frames {
    fn send_text(&mut self, text: &str) {
        self.0.push(text.to_string());
    }

    fn send_binary(&mut self, bytes: &[u8]) {
        self.0.push(format!("{} bytes", bytes.len()));
    }
}

#[derive(Default)]
struct Levels(Vec<(Side, String, String)>);

impl SnapshotSink for Levels {
    fn level(&mut self, side: Side, px: Scalar<'_>, qty: Scalar<'_>, _order_count: Option<u16>) {
        let render = |s: Scalar<'_>| match s {
            Scalar::Text(t) => t.to_string(),
            Scalar::Fixed { mantissa, exponent } => format!("{mantissa}e{exponent}"),
        };
        self.0.push((side, render(px), render(qty)));
    }
}

// ----------------------------------------------------------------- the adapter

/// A venue whose payloads are one ASCII line each. Enough to exercise every
/// method on the trait and nothing more.
///
/// Its book is one price level, which is what `snapshot` writes back — the
/// shape that matters is that the book lives here and the framing does not.
#[derive(Default)]
struct LineAdapter {
    admitted: Option<InstrumentRef>,
    resting: Option<(String, String)>,
    subscribed: bool,
    disconnects: Vec<DisconnectReason>,
}

impl Adapter for LineAdapter {
    fn message_types(&self) -> &[&'static str] {
        &["quote", "level", "trade"]
    }

    fn poll_listings(&mut self, out: &mut dyn ListingSink) {
        if self.admitted.is_some() {
            return;
        }
        self.admitted = out.list(&InstrumentSpec {
            symbol: "EXAMPLE-1",
            venue_key: None,
            leg1: None,
            leg2: None,
            asset_class: AssetClass::PredictionBinary,
            price_exponent: -2,
            qty_exponent: 0,
            market_model: MarketModel::Clob,
            tick_size: Scalar::text("0.01"),
            lot_size: Scalar::text("1"),
            contract_value: None,
            // This venue's own numbers are already in the units its exponents
            // describe, which is the ordinary case.
            quoted_per_contract: None,
            expiry_ns: None,
            settle_type: SettleType::Cash,
            price_bound: PriceBound::UnitInterval,
        });
    }

    fn on_connected(
        &mut self,
        _conn: ConnectionId,
        out: &mut dyn UpstreamSink,
    ) -> Result<(), AdapterError> {
        self.subscribed = true;
        out.send_text("subscribe EXAMPLE-1");
        Ok(())
    }

    fn on_disconnected(&mut self, _conn: ConnectionId, reason: DisconnectReason) {
        self.subscribed = false;
        self.disconnects.push(reason);
    }

    fn on_payload(
        &mut self,
        payload: &Payload<'_>,
        out: &mut dyn EventSink,
    ) -> Result<(), ParseError> {
        let line = core::str::from_utf8(payload.bytes)
            .map_err(|_| ParseError::malformed("payload is not utf-8"))?;
        let Some(instrument) = self.admitted else {
            // Nothing admitted yet, so nothing to attribute this to. Ordinary,
            // and not an error.
            return Ok(());
        };
        let mut fields = line.split(' ');
        let kind = fields.next().ok_or(ParseError::truncated("empty line"))?;

        match kind {
            "quote" => {
                let bid = fields.next().ok_or(ParseError::truncated("bid"))?;
                let ask = fields.next().ok_or(ParseError::truncated("ask"))?;
                out.upstream_message("quote");
                out.event(Event::Quote {
                    instrument,
                    source_ts_ns: payload.recv_ts_ns,
                    bid: if bid == "-" {
                        SideUpdate::Gone
                    } else {
                        SideUpdate::Present {
                            px: Scalar::text(bid),
                            qty: Scalar::text("1"),
                            source_count: None,
                        }
                    },
                    // Both sides are read out of this adapter's own view every
                    // time. A venue with nothing new to say emits no quote at
                    // all rather than a quote that says nothing, because the
                    // wire has no way to carry "this side did not move".
                    ask: if ask == "-" {
                        SideUpdate::Gone
                    } else {
                        SideUpdate::Present {
                            px: Scalar::text(ask),
                            qty: Scalar::text("1"),
                            source_count: None,
                        }
                    },
                    venue_update_id: None,
                });
                Ok(())
            }
            "level" => {
                let px = fields.next().ok_or(ParseError::truncated("px"))?;
                let qty = fields.next().ok_or(ParseError::truncated("qty"))?;
                out.upstream_message("level");
                // The book is this adapter's, and it is what `snapshot` reads.
                if qty == "0" {
                    self.resting = None;
                } else {
                    self.resting = Some((px.to_string(), qty.to_string()));
                }
                out.event(Event::Level {
                    instrument,
                    source_ts_ns: payload.recv_ts_ns,
                    side: Side::Bid,
                    px: Scalar::text(px),
                    qty: Scalar::text(qty),
                    order_count: None,
                    // A venue whose upstream does not distinguish an insertion
                    // from a change says so. It never says anything about a
                    // removal, because a removal is derived from the quantity.
                    presence: Presence::Unknown,
                });
                Ok(())
            }
            "trade" => {
                let px = fields.next().ok_or(ParseError::truncated("px"))?;
                out.upstream_message("trade");
                out.event(Event::Trade {
                    instrument,
                    source_ts_ns: payload.recv_ts_ns,
                    px: Scalar::text(px),
                    qty: Scalar::text("1"),
                    aggressor: dz_adapter_core::Aggressor::Buy,
                    trade_id: None,
                    cumulative_volume: None,
                    flags: TradeFlags::NONE,
                    liquidation: None,
                });
                Ok(())
            }
            other => {
                let _ = other;
                Err(ParseError::schema("unrecognised line kind"))
            }
        }
    }

    fn snapshot(
        &self,
        instrument: InstrumentRef,
        out: &mut dyn SnapshotSink,
    ) -> Result<DepthBound, AdapterError> {
        if Some(instrument) != self.admitted {
            return Err(AdapterError::UnknownInstrument);
        }
        let Some((px, qty)) = &self.resting else {
            return Err(AdapterError::NotReady { detail: "no book" });
        };
        out.level(Side::Bid, Scalar::text(px), Scalar::text(qty), None);
        // Everything this adapter holds is in the snapshot, so it says so.
        // `Complete` has to be typed; there is no value it could have omitted.
        Ok(DepthBound::Complete)
    }
}

// ------------------------------------------------------------------- the tests

fn payload<'a>(line: &'a str, connection: ConnectionId) -> Payload<'a> {
    Payload {
        bytes: line.as_bytes(),
        recv_ts_ns: 1_000,
        connection,
    }
}

#[test]
fn an_adapter_is_object_safe_and_drives_end_to_end() {
    let mut adapter: Box<dyn Adapter> = Box::new(LineAdapter::default());
    let conn = ConnectionId::new("mktdata");

    let mut listings = Listings {
        cap: 4,
        ..Listings::default()
    };
    adapter.poll_listings(&mut listings);
    assert_eq!(listings.admitted, vec!["EXAMPLE-1".to_string()]);
    // This adapter names no shard, so it is offering on the default one. A
    // venue that says nothing here must reach the shard the configuration
    // resolves an absent key to, or an unshard-aware adapter and an
    // unshard-aware document would describe two different channels.
    assert_eq!(listings.shards, vec![DEFAULT_SHARD.to_string()]);

    let mut frames = Frames::default();
    adapter.on_connected(conn, &mut frames).expect("subscribe");
    assert_eq!(frames.0, vec!["subscribe EXAMPLE-1".to_string()]);

    let mut events = Events::default();
    adapter
        .on_payload(&payload("quote 0.41 -", conn), &mut events)
        .expect("quote");
    adapter
        .on_payload(&payload("level 0.41 5", conn), &mut events)
        .expect("level");
    adapter
        .on_payload(&payload("trade 0.41", conn), &mut events)
        .expect("trade");

    assert_eq!(events.quotes, 1);
    assert_eq!(events.levels, 1);
    assert_eq!(events.trades, 1);
    assert_eq!(events.message_types, vec!["quote", "level", "trade"]);

    let mut levels = Levels::default();
    adapter
        .snapshot(InstrumentRef::from_admission(0), &mut levels)
        .expect("snapshot");
    assert_eq!(
        levels.0,
        vec![(Side::Bid, "0.41".to_string(), "5".to_string())]
    );

    adapter.on_disconnected(conn, DisconnectReason::RemoteClose);
}

#[test]
fn re_offering_an_instrument_returns_the_handle_already_minted() {
    let mut adapter = LineAdapter::default();
    let mut listings = Listings {
        cap: 4,
        ..Listings::default()
    };

    adapter.poll_listings(&mut listings);
    let first = adapter.admitted;
    adapter.admitted = None;
    adapter.poll_listings(&mut listings);

    assert_eq!(first, adapter.admitted);
    assert_eq!(listings.admitted.len(), 1, "the same symbol admitted twice");
}

#[test]
fn a_sink_that_implements_only_list_on_answers_list_stated_with_list_on() {
    // `Listings` implements `list_on` and `delist` and nothing else, as a
    // venue's test double written before stated IDs does. Offered an ID, it
    // records the offer as `list_on` would and returns its own handle: the
    // default drops the ID rather than declining.
    let mut listings = Listings {
        cap: 4,
        ..Listings::default()
    };
    let spec = InstrumentSpec {
        symbol: "EXAMPLE-0",
        venue_key: None,
        leg1: None,
        leg2: None,
        asset_class: AssetClass::PredictionBinary,
        price_exponent: -2,
        qty_exponent: 0,
        market_model: MarketModel::Clob,
        tick_size: Scalar::text("0.01"),
        lot_size: Scalar::text("1"),
        contract_value: None,
        quoted_per_contract: None,
        expiry_ns: None,
        settle_type: SettleType::Cash,
        price_bound: PriceBound::UnitInterval,
    };
    let sink: &mut dyn ListingSink = &mut listings;
    let handle = sink.list_stated("east", &spec, 0);

    assert_eq!(handle, Some(InstrumentRef::from_admission(0)));
    assert_eq!(listings.admitted, vec!["EXAMPLE-0".to_owned()]);
    assert_eq!(listings.shards, vec!["east".to_owned()]);
}

#[test]
fn a_declined_listing_is_ordinary() {
    // The published cap is the playbook's policy, not the venue's, and an
    // adapter has to keep working when it says no.
    let mut adapter = LineAdapter::default();
    let mut listings = Listings::default(); // cap 0: everything declined

    adapter.poll_listings(&mut listings);
    assert!(adapter.admitted.is_none());

    let mut events = Events::default();
    adapter
        .on_payload(
            &payload("quote 0.41 -", ConnectionId::new("mktdata")),
            &mut events,
        )
        .expect("a payload for an unadmitted instrument is not an error");
    assert_eq!(events.quotes, 0);
}

#[test]
fn a_payload_the_adapter_cannot_read_names_its_own_reason() {
    let mut adapter = LineAdapter::default();
    let conn = ConnectionId::new("mktdata");
    let mut listings = Listings {
        cap: 4,
        ..Listings::default()
    };
    adapter.poll_listings(&mut listings);
    let mut events = Events::default();

    let unknown = adapter
        .on_payload(&payload("candle 0.41", conn), &mut events)
        .expect_err("unrecognised kind");
    assert_eq!(unknown.as_str(), "schema");

    let short = adapter
        .on_payload(&payload("quote", conn), &mut events)
        .expect_err("missing fields");
    assert_eq!(short.as_str(), "truncated");

    // A failed payload emits nothing, and does not end the connection.
    assert_eq!(events.quotes, 0);
}

#[test]
fn a_book_that_has_not_bootstrapped_is_not_ready_rather_than_broken() {
    // The distinction the snapshot rotation acts on: skip this slot and come
    // back, versus a disagreement between two admitted sets.
    let mut adapter = LineAdapter::default();
    let mut listings = Listings {
        cap: 4,
        ..Listings::default()
    };
    adapter.poll_listings(&mut listings);
    let mut levels = Levels::default();

    assert_eq!(
        adapter.snapshot(InstrumentRef::from_admission(0), &mut levels),
        Err(AdapterError::NotReady { detail: "no book" })
    );
    assert_eq!(
        adapter.snapshot(InstrumentRef::from_admission(9), &mut levels),
        Err(AdapterError::UnknownInstrument)
    );
}

#[test]
fn a_top_of_book_adapter_needs_no_snapshot_and_no_connection() {
    // A feed with no snapshot port and no outbound connection writes nothing,
    // and the defaults are what let it compile without saying so.
    struct Minimal;

    impl Adapter for Minimal {
        fn message_types(&self) -> &[&'static str] {
            &[]
        }
        fn poll_listings(&mut self, _out: &mut dyn ListingSink) {}
        fn on_payload(
            &mut self,
            _payload: &Payload<'_>,
            _out: &mut dyn EventSink,
        ) -> Result<(), ParseError> {
            Ok(())
        }
    }

    let adapter: Box<dyn Adapter> = Box::new(Minimal);
    let mut levels = Levels::default();
    let refused = adapter.snapshot(InstrumentRef::from_admission(0), &mut levels);

    // **The default refuses, and that is the fix rather than a regression.**
    // A snapshot's `Depth Bound` is a `u32` whose zero is a positive claim of
    // a complete book, so a default that returned `Ok` would have to return
    // one - and an adapter that wrote no levels would then be claiming its
    // empty snapshot was the whole book. There is no honest value here, so
    // there is no `Ok`.
    //
    // It costs a top-of-book adapter nothing: the runtime pulls a snapshot
    // only for a feed that carries the snapshot port role, so this one is
    // never asked. What it catches is a *depth* adapter that left the method
    // defaulted, which is the case that used to be silent.
    assert!(matches!(refused, Err(AdapterError::Internal { .. })));
    assert!(levels.0.is_empty());
}

#[test]
fn a_sink_is_told_no_payload_scope_by_the_adapter_itself() {
    // Where the receive stamp comes from, stated as a test. `on_payload` is
    // called here the way a venue's own mapping test calls it - directly, with
    // a payload the test built - and the sink hears nothing about it. The
    // adapter is not asked to pass its payload through to the events it emits,
    // so it cannot forget to and cannot get it wrong; the layer that holds both
    // the payload and the sink is the one that says, and that layer is the
    // driver.
    let mut adapter = LineAdapter::default();
    let mut listings = Listings {
        cap: 4,
        ..Listings::default()
    };
    adapter.poll_listings(&mut listings);
    let mut events = Events::default();

    adapter
        .on_payload(
            &Payload {
                bytes: b"quote 0.40 0.60",
                recv_ts_ns: 1_760_000_000_000_000_000,
                connection: ConnectionId::new("mktdata"),
            },
            &mut events,
        )
        .expect("a readable line");

    assert_eq!(events.quotes, 1, "the event was emitted");
    assert!(
        events.scopes.is_empty(),
        "an adapter stated a receive stamp, which is not its to state"
    );
}

#[test]
fn an_adapter_that_does_not_act_on_time_compiles_and_a_tick_emits_nothing() {
    // `LineAdapter` was written before the hook existed and does not implement
    // it. It still compiles, and a tick with an admitted instrument and a book
    // reaches the sink with nothing: no event, no message type, no scope.
    let mut adapter: Box<dyn Adapter> = Box::new(LineAdapter::default());
    let conn = ConnectionId::new("mktdata");
    let mut listings = Listings {
        cap: 4,
        ..Listings::default()
    };
    adapter.poll_listings(&mut listings);
    let mut events = Events::default();
    adapter
        .on_payload(&payload("level 0.41 5", conn), &mut events)
        .expect("level");
    let mut ticked = Events::default();

    adapter.on_tick(1_760_000_000_000_000_000, &mut ticked);

    assert_eq!(
        (ticked.quotes, ticked.levels, ticked.trades, ticked.clears),
        (0, 0, 0, 0)
    );
    assert!(ticked.message_types.is_empty());
    assert!(ticked.scopes.is_empty());
}

#[test]
fn a_venue_that_publishes_no_clock_of_its_own_declares_nothing() {
    // The default, and it is a real answer rather than a placeholder: a venue
    // with no timestamp in its payloads has none to name. What it costs is that
    // the venue-to-receive latency family has no `timestamp_kind` to be
    // recorded under and stays empty, which the method's own docstring states.
    struct NoClock;

    impl Adapter for NoClock {
        fn message_types(&self) -> &[&'static str] {
            &[]
        }
        fn poll_listings(&mut self, _out: &mut dyn ListingSink) {}
        fn on_payload(
            &mut self,
            _payload: &Payload<'_>,
            _out: &mut dyn EventSink,
        ) -> Result<(), ParseError> {
            Ok(())
        }
    }

    let adapter: Box<dyn Adapter> = Box::new(NoClock);
    assert_eq!(adapter.source_timestamp_kind(), None);
}

#[test]
fn an_adapter_that_reads_a_venue_clock_declares_which_one() {
    // And the declaration survives the `Box<dyn Adapter>` a runtime holds one
    // behind, which is where it will be read.
    struct MatchingEngineClock;

    impl Adapter for MatchingEngineClock {
        fn message_types(&self) -> &[&'static str] {
            &[]
        }
        fn source_timestamp_kind(&self) -> Option<VenueTimestampKind> {
            Some(VenueTimestampKind::MatchingEngine)
        }
        fn poll_listings(&mut self, _out: &mut dyn ListingSink) {}
        fn on_payload(
            &mut self,
            _payload: &Payload<'_>,
            _out: &mut dyn EventSink,
        ) -> Result<(), ParseError> {
            Ok(())
        }
    }

    let adapter: Box<dyn Adapter> = Box::new(MatchingEngineClock);
    assert_eq!(
        adapter.source_timestamp_kind(),
        Some(VenueTimestampKind::MatchingEngine)
    );
    // The label value, which is the whole reason the kind crosses the boundary.
    assert_eq!(
        adapter
            .source_timestamp_kind()
            .map(VenueTimestampKind::as_str),
        Some("matching_engine")
    );
}

#[test]
fn a_sink_that_ignores_batch_boundaries_still_compiles() {
    // `Events` was written before the method existed and does not implement
    // it. An adapter that states a boundary through it still compiles, and the
    // default drops the boundary without touching anything the sink keeps.
    let mut events = Events::default();
    let out: &mut dyn EventSink = &mut events;
    out.batch_boundary(Some(9), 5);
    out.batch_boundary(None, 0);

    assert_eq!(
        (events.quotes, events.levels, events.trades, events.clears),
        (0, 0, 0, 0)
    );
    assert!(events.message_types.is_empty());
    assert!(events.scopes.is_empty());
}

#[test]
fn a_sink_that_ignores_a_lost_book_still_compiles() {
    // As for the batch boundary: `Events` predates the method, and the default
    // drops the call without touching anything the sink keeps.
    let mut events = Events::default();
    let out: &mut dyn EventSink = &mut events;
    out.book_lost(Desync::UpstreamGap);

    assert_eq!(
        (events.quotes, events.levels, events.trades, events.clears),
        (0, 0, 0, 0)
    );
    assert!(events.message_types.is_empty());
    assert!(events.scopes.is_empty());
}

#[derive(Default)]
struct OrderCount(usize);

impl OrderSnapshotSink for OrderCount {
    fn order(&mut self, _order: RestingOrder<'_>) {
        self.0 += 1;
    }
}

#[test]
fn an_adapter_with_no_order_book_refuses_an_order_snapshot() {
    // `LineAdapter` holds a level book and was written before order snapshots
    // existed. Asked for one, it refuses rather than writing nothing: an empty
    // snapshot would claim the book is empty, which is the strongest claim the
    // feed can make.
    let mut adapter: Box<dyn Adapter> = Box::new(LineAdapter::default());
    let conn = ConnectionId::new("mktdata");
    let mut listings = Listings {
        cap: 4,
        ..Listings::default()
    };
    adapter.poll_listings(&mut listings);
    let mut events = Events::default();
    adapter
        .on_payload(&payload("level 0.41 5", conn), &mut events)
        .expect("level");
    let mut orders = OrderCount::default();

    let refused = adapter.snapshot_orders(InstrumentRef::from_admission(0), &mut orders);

    assert!(
        matches!(refused, Err(AdapterError::Internal { .. })),
        "{refused:?}"
    );
    assert_eq!(orders.0, 0, "a refusal writes no order");
}
