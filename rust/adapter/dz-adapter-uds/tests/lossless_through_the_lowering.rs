//! The property that matters: a record round-trips losslessly **with respect
//! to the lowering**.
//!
//! Not "the event compares equal" — that would pass for an encoding that
//! preserved a field nothing reads and lost one that reaches the wire. What
//! this asserts is that the original event and the decoded one lower to the
//! same bytes, for every variant and every shape inside one. If they do, the
//! encoding is lossless for every purpose either direction has: a source
//! process in another language publishes what a Rust adapter would have, and a
//! reference stream can be re-lowered and compared.

use core::num::{NonZeroU64, NonZeroU8};

use dz_adapter_core::{
    ActionEntry, ActionTag, Adapter, Aggressor, AssetClass, CancelReason, CancelSchedule,
    ClearScope, ConnectionId, Event, EventSink, ExecFlags, Grouping, InstrumentRef, InstrumentSpec,
    Intent, IntentKind, LiquidatedSide, Liquidation, LiquidationMethod, ListingSink, MarketModel,
    ModifyTarget, OrderFlags, OrderTerms, OrderType, Payload, PerpStats, Presence, PriceBound,
    ReduceFlags, Scalar, SettleType, Side, SideUpdate, Signer, TimeInForce, TradeFlags,
    TriggerRole,
};
use dz_adapter_uds::{decode, Record, RecordError, RecordWriter, UdsAdapter, UdsListing, VERSION};
use dz_edge_core::AppMessage;
use dz_publisher_lowering::{
    lower_intent, lower_perp_stats, DepthLowering, Instrument, InstrumentTable, IntentMessage,
    Lowering, SourceId,
};

const SYMBOL: &str = "EXAMPLE-1";
const PRICE_EXPONENT: i8 = -4;
const QTY_EXPONENT: i8 = -2;

fn source_id() -> SourceId {
    SourceId::new(7).expect("7 is an assigned production id")
}

fn table() -> InstrumentTable {
    let mut instruments = InstrumentTable::new();
    instruments.admit(Instrument {
        instrument_id: 41,
        source_id: source_id(),
        price_exponent: PRICE_EXPONENT,
        qty_exponent: QTY_EXPONENT,
        quoted_per_contract: None,
    });
    instruments
}

fn handle() -> InstrumentRef {
    InstrumentRef::from_admission(0)
}

/// The four flag states, through the encoding, compared as wire bytes.
///
/// Its own test rather than a row of the table below, because the flags byte is
/// derived from the pair of sides and an encoding that lost one side's shape
/// would still produce a valid quote — just a wrong one.
#[test]
fn every_quote_shape_lowers_the_same_before_and_after_the_encoding() {
    let present = |px, qty, count| SideUpdate::Present {
        px: Scalar::fixed(px, PRICE_EXPONENT),
        qty: Scalar::fixed(qty, QTY_EXPONENT),
        source_count: count,
    };
    let shapes = [
        (
            "both present",
            present(4_100, 500, Some(3)),
            present(4_300, 700, Some(4)),
        ),
        ("bid only", present(4_100, 500, None), SideUpdate::Gone),
        ("ask only", SideUpdate::Gone, present(4_300, 700, None)),
        ("both gone", SideUpdate::Gone, SideUpdate::Gone),
    ];

    for (state, bid, ask) in shapes {
        let event = Event::Quote {
            instrument: handle(),
            source_ts_ns: 1_700_000_000_000_000_000,
            bid,
            ask,
            venue_update_id: None,
        };
        assert_eq!(
            lowered_directly(&[event]),
            lowered_through_the_encoding(&[event]),
            "{state}: the encoding changed what reaches the wire"
        );
    }
}

/// A sink that lowers whatever it is handed, so a borrowed event can be
/// compared without outliving its buffer.
struct Lowered {
    instruments: InstrumentTable,
    bytes: Vec<Vec<u8>>,
}

impl EventSink for Lowered {
    fn upstream_message(&mut self, _message_type: &'static str) {}

    fn event(&mut self, event: Event<'_>) {
        let mut depth = DepthLowering::new();
        let lowering = Lowering::new();
        let bytes = match event {
            Event::Quote {
                instrument,
                source_ts_ns,
                bid,
                ask,
                venue_update_id,
            } => {
                let q = lowering
                    .lower_quote(
                        &self.instruments,
                        instrument,
                        source_ts_ns,
                        bid,
                        ask,
                        venue_update_id,
                    )
                    .expect("lowers");
                let mut b = vec![0u8; dz_edge_tob::Quote::SIZE];
                q.encode_into(&mut b);
                b
            }
            Event::Trade {
                instrument,
                source_ts_ns,
                px,
                qty,
                aggressor,
                trade_id,
                cumulative_volume,
                flags,
                liquidation,
            } => {
                let t = lowering
                    .lower_trade(
                        &self.instruments,
                        instrument,
                        source_ts_ns,
                        px,
                        qty,
                        aggressor,
                        trade_id,
                        cumulative_volume,
                        flags,
                    )
                    .expect("lowers");
                let mut b = vec![0u8; dz_edge_tob::Trade::SIZE];
                t.encode_into(&mut b);
                // The pair, as the publisher sends it: the trade, then its
                // liquidation lowered from it.
                if let Some(liquidation) = liquidation {
                    let l = lowering
                        .lower_liquidation(&self.instruments, instrument, &t, &liquidation)
                        .expect("lowers");
                    let mut tail = vec![0u8; dz_edge_tob::Liquidation::SIZE];
                    l.encode_into(&mut tail);
                    b.extend_from_slice(&tail);
                }
                b
            }
            Event::Level {
                instrument,
                source_ts_ns,
                side,
                px,
                qty,
                order_count,
                presence,
            } => {
                let l = depth
                    .lower_level(
                        &self.instruments,
                        instrument,
                        source_ts_ns,
                        side,
                        px,
                        qty,
                        order_count,
                        presence,
                    )
                    .expect("lowers");
                let mut b = vec![0u8; dz_edge_mbp::LevelUpdate::SIZE];
                l.encode_into(&mut b);
                b
            }
            Event::Clear {
                instrument,
                source_ts_ns,
                scope,
            } => {
                let c = depth
                    .lower_clear(&self.instruments, instrument, source_ts_ns, scope)
                    .expect("lowers");
                let mut b = vec![0u8; dz_edge_mbp::BookClear::SIZE];
                c.encode_into(&mut b);
                b
            }
            Event::Intent(intent) => {
                fn encode<M: AppMessage>(message: &M) -> Vec<u8> {
                    let mut b = vec![0u8; M::SIZE];
                    message.encode_into(&mut b);
                    b
                }
                match lower_intent(&self.instruments, intent, source_id()).expect("lowers") {
                    IntentMessage::New(m) => encode(&m),
                    IntentMessage::Cancel(m) => encode(&m),
                    IntentMessage::CancelByClientId(m) => encode(&m),
                    IntentMessage::Modify(m) => encode(&m),
                    IntentMessage::ScheduleCancel(m) => encode(&m),
                }
            }
            Event::PerpStats { instrument, stats } => {
                let lowered =
                    lower_perp_stats(&self.instruments, instrument, stats).expect("lowers");
                assert!(lowered.refused.is_empty(), "{:?}", lowered.refused);
                let mut b = vec![0u8; dz_edge_perp_stats::PerpStats::SIZE];
                lowered.message.encode_into(&mut b);
                b
            }
            other => panic!("unhandled {other:?}"),
        };
        self.bytes.push(bytes);
    }
}

/// Each event lowered straight from the boundary's own value.
fn lowered_directly(events: &[Event<'_>]) -> Vec<Vec<u8>> {
    let mut sink = Lowered {
        instruments: table(),
        bytes: Vec::new(),
    };
    for event in events {
        sink.event(*event);
    }
    sink.bytes
}

/// Each event written as a record, read back through the adapter, and lowered.
///
/// Through the adapter rather than through `decode`, so the payload splitting,
/// the symbol resolution and the sink are all in the path — an encoding being
/// lossless is not much use if the adapter around it is not.
fn lowered_through_the_encoding(events: &[Event<'_>]) -> Vec<Vec<u8>> {
    let mut writer = RecordWriter::new();
    let mut stream = Vec::new();
    for event in events {
        writer
            .write(SYMBOL, event, &mut stream)
            .expect("this encoding covers every event these tests write");
    }

    let mut sink = Lowered {
        instruments: table(),
        bytes: Vec::new(),
    };
    admitted_adapter()
        .on_payload(
            &Payload {
                bytes: &stream,
                recv_ts_ns: 1,
                connection: ConnectionId::new("mktdata"),
            },
            &mut sink,
        )
        .expect("every record reads");
    sink.bytes
}

/// Every variant and every shape inside one, lowered directly and then through
/// the encoding, and the two runs compared.
///
#[test]
fn every_event_variant_survives_the_encoding_intact() {
    let events: Vec<Event<'static>> = vec![
        Event::Quote {
            instrument: handle(),
            source_ts_ns: 1,
            bid: SideUpdate::Present {
                px: Scalar::fixed(4_100, PRICE_EXPONENT),
                qty: Scalar::fixed(500, QTY_EXPONENT),
                source_count: Some(3),
            },
            ask: SideUpdate::Gone,
            venue_update_id: None,
        },
        // A quote carrying the venue's counter, which travels under its own
        // record kind. Above 2^32, so the lowering narrows it on both runs.
        Event::Quote {
            instrument: handle(),
            source_ts_ns: 1,
            bid: SideUpdate::Gone,
            ask: SideUpdate::Present {
                px: Scalar::fixed(4_300, PRICE_EXPONENT),
                qty: Scalar::fixed(700, QTY_EXPONENT),
                source_count: None,
            },
            venue_update_id: Some((1 << 32) + 9),
        },
        Event::Trade {
            instrument: handle(),
            source_ts_ns: 2,
            px: Scalar::fixed(4_100, PRICE_EXPONENT),
            qty: Scalar::fixed(500, QTY_EXPONENT),
            aggressor: Aggressor::Sell,
            trade_id: Some(0xDEAD_BEEF),
            cumulative_volume: Some(Scalar::fixed(12_000, QTY_EXPONENT)),
            flags: TradeFlags {
                block: true,
                sweep: true,
                cross: true,
            },
            liquidation: None,
        },
        // A trade that was a liquidation, which travels under its own record
        // kind and lowers to the pair.
        Event::Trade {
            instrument: handle(),
            source_ts_ns: 2,
            px: Scalar::fixed(4_100, PRICE_EXPONENT),
            qty: Scalar::fixed(500, QTY_EXPONENT),
            aggressor: Aggressor::Buy,
            trade_id: Some(0xFEED),
            cumulative_volume: None,
            flags: TradeFlags::NONE,
            liquidation: Some(Liquidation {
                liquidated: LiquidatedSide::Short,
                adl: true,
                method: LiquidationMethod::Backstop,
                mark_px: Some(Scalar::fixed(4_105, PRICE_EXPONENT)),
                user: Some([3; 20]),
            }),
        },
        // Every sentinel of the same variant, because the absent cases are a
        // different path through the encoding.
        Event::Trade {
            instrument: handle(),
            source_ts_ns: 3,
            px: Scalar::fixed(4_100, PRICE_EXPONENT),
            qty: Scalar::fixed(500, QTY_EXPONENT),
            aggressor: Aggressor::Unknown,
            trade_id: None,
            cumulative_volume: None,
            flags: TradeFlags::NONE,
            liquidation: None,
        },
        Event::Level {
            instrument: handle(),
            source_ts_ns: 4,
            side: Side::Ask,
            px: Scalar::fixed(4_300, PRICE_EXPONENT),
            qty: Scalar::fixed(700, QTY_EXPONENT),
            order_count: Some(5),
            presence: Presence::Change,
        },
        // A removal, which is the row of the action table that matters most.
        Event::Level {
            instrument: handle(),
            source_ts_ns: 5,
            side: Side::Bid,
            px: Scalar::fixed(4_100, PRICE_EXPONENT),
            qty: Scalar::fixed(0, QTY_EXPONENT),
            order_count: None,
            presence: Presence::Unknown,
        },
        Event::Clear {
            instrument: handle(),
            source_ts_ns: 6,
            scope: ClearScope::BothSides,
        },
        Event::Clear {
            instrument: handle(),
            source_ts_ns: 7,
            scope: ClearScope::EntireSide(Side::Bid),
        },
        Event::Clear {
            instrument: handle(),
            source_ts_ns: 8,
            scope: ClearScope::FromPrice {
                side: Side::Ask,
                px: Scalar::fixed(4_300, PRICE_EXPONENT),
            },
        },
        // The text path, which is the shape a source in another language is
        // most likely to write.
        Event::Quote {
            instrument: handle(),
            source_ts_ns: 9,
            bid: SideUpdate::Present {
                px: Scalar::text("0.41"),
                qty: Scalar::text("5"),
                source_count: None,
            },
            ask: SideUpdate::Present {
                px: Scalar::text("0.43"),
                qty: Scalar::text("7"),
                source_count: None,
            },
            venue_update_id: None,
        },
    ];

    let direct = lowered_directly(&events);
    assert_eq!(direct.len(), events.len(), "every fixture lowered directly");
    assert_eq!(
        lowered_through_the_encoding(&events),
        direct,
        "the encoding changed what reaches the wire for at least one event"
    );
}

/// An adapter that has been offered its one instrument and holds the handle.
fn admitted_adapter() -> UdsAdapter {
    struct Admit;
    impl ListingSink for Admit {
        fn list_on(&mut self, _shard: &str, _spec: &InstrumentSpec<'_>) -> Option<InstrumentRef> {
            Some(handle())
        }
        fn delist(&mut self, _instrument: InstrumentRef) {}
    }

    let mut adapter = UdsAdapter::new(vec![UdsListing {
        symbol: SYMBOL.to_string(),
        shard: None,
        leg1: None,
        leg2: None,
        asset_class: AssetClass::CryptoSpot,
        price_exponent: PRICE_EXPONENT,
        qty_exponent: QTY_EXPONENT,
        market_model: MarketModel::Clob,
        tick_size: "0.0001".to_string(),
        lot_size: "0.01".to_string(),
        contract_value: None,
        quoted_per_contract: None,
        expiry_ns: None,
        settle_type: SettleType::Cash,
        price_bound: PriceBound::NonNegative,
    }]);
    adapter.poll_listings(&mut Admit);
    assert!(adapter.handle(SYMBOL).is_some());
    adapter
}

/// A sink that counts and discards, for the cases where the events do not
/// matter.
#[derive(Default)]
struct Counting {
    events: usize,
    messages: usize,
    message_types: Vec<&'static str>,
}

impl EventSink for Counting {
    fn upstream_message(&mut self, message_type: &'static str) {
        self.messages += 1;
        self.message_types.push(message_type);
    }
    fn event(&mut self, _event: Event<'_>) {
        self.events += 1;
    }
}

#[test]
fn one_payload_holding_several_records_yields_every_one() {
    // A transport reading a byte stream hands over whatever arrived, so the
    // record boundary and the payload boundary have no reason to coincide.
    let mut writer = RecordWriter::new();
    let mut stream = Vec::new();
    for ts in 1..=3 {
        writer
            .write(
                SYMBOL,
                &Event::Clear {
                    instrument: handle(),
                    source_ts_ns: ts,
                    scope: ClearScope::BothSides,
                },
                &mut stream,
            )
            .expect("this encoding covers every event these tests write");
    }

    let mut adapter = admitted_adapter();
    let mut sink = Counting::default();
    adapter
        .on_payload(
            &Payload {
                bytes: &stream,
                recv_ts_ns: 1,
                connection: ConnectionId::new("mktdata"),
            },
            &mut sink,
        )
        .expect("three records read");
    assert_eq!(sink.events, 3);
    assert_eq!(sink.messages, 3, "each record is an upstream message");
}

#[test]
fn a_record_split_across_payloads_is_truncated_and_not_silently_dropped() {
    // A reader that ignored a partial tail would lose one event per read on a
    // stream that never aligns, and lose it silently.
    let mut stream = Vec::new();
    RecordWriter::new()
        .write(
            SYMBOL,
            &Event::Clear {
                instrument: handle(),
                source_ts_ns: 1,
                scope: ClearScope::BothSides,
            },
            &mut stream,
        )
        .expect("this encoding covers every event these tests write");
    let cut = stream.len() - 2;

    let mut adapter = admitted_adapter();
    let mut sink = Counting::default();
    let error = adapter
        .on_payload(
            &Payload {
                bytes: &stream[..cut],
                recv_ts_ns: 1,
                connection: ConnectionId::new("mktdata"),
            },
            &mut sink,
        )
        .expect_err("the record declared more than it held");
    assert_eq!(error.as_str(), "truncated");
    assert_eq!(sink.events, 0);
}

#[test]
fn a_quote_without_a_counter_is_written_as_it_always_was() {
    // A quote with no counter keeps the original kind and body, so a stream
    // from a venue that never states one is byte for byte what it was, and a
    // writer in another language needs no change. A quote with one is the
    // same record under its own kind, with the counter after the body.
    let quote = |venue_update_id| Event::Quote {
        instrument: handle(),
        source_ts_ns: 1,
        bid: SideUpdate::Gone,
        ask: SideUpdate::Gone,
        venue_update_id,
    };
    let mut writer = RecordWriter::new();
    let (mut without, mut with) = (Vec::new(), Vec::new());
    writer
        .write(SYMBOL, &quote(None), &mut without)
        .expect("a quote is covered");
    writer
        .write(SYMBOL, &quote(Some(0x0102_0304_0506_0708)), &mut with)
        .expect("a quote is covered");

    assert_eq!(without[5], 1, "the original quote kind");
    assert_eq!(with[5], 5, "the quote kind that carries a counter");
    assert_eq!(with.len(), without.len() + 8);
    let declared = |r: &[u8]| u32::from_le_bytes(r[..4].try_into().unwrap()) as usize;
    assert_eq!(declared(&with), declared(&without) + 8);
    assert_eq!(with[4], without[4], "one version for both");
    assert_eq!(with[6..without.len()], without[6..]);
    assert_eq!(
        with[without.len()..],
        0x0102_0304_0506_0708u64.to_le_bytes()
    );

    for (record, want) in [(&without, None), (&with, Some(0x0102_0304_0506_0708))] {
        let Some(Record::Event(Event::Quote {
            venue_update_id, ..
        })) = decode(record, |_| Some(handle())).expect("readable")
        else {
            panic!("expected a quote");
        };
        assert_eq!(venue_update_id, want);
    }
}

#[test]
fn a_quote_with_a_counter_cut_short_is_truncated() {
    let mut record = Vec::new();
    RecordWriter::new()
        .write(
            SYMBOL,
            &Event::Quote {
                instrument: handle(),
                source_ts_ns: 1,
                bid: SideUpdate::Gone,
                ask: SideUpdate::Gone,
                venue_update_id: Some(7),
            },
            &mut record,
        )
        .expect("a quote is covered");
    // Drop the counter's last byte, and say so in the length, so the body
    // ends inside the counter rather than the buffer ending inside the body.
    record.pop();
    let declared = u32::from_le_bytes(record[..4].try_into().unwrap()) - 1;
    record[..4].copy_from_slice(&declared.to_le_bytes());
    assert_eq!(
        decode(&record, |_| Some(handle())),
        Err(RecordError::Truncated)
    );
}

#[test]
fn an_unknown_version_or_kind_is_skipped_and_the_stream_continues() {
    // **The reason the length comes first.** A newer writer stays readable, and
    // one record this build does not understand does not end the stream. A
    // version inside a self-describing body would make it unskippable.
    let mut writer = RecordWriter::new();
    let mut stream = Vec::new();
    let clear = Event::Clear {
        instrument: handle(),
        source_ts_ns: 1,
        scope: ClearScope::BothSides,
    };
    writer
        .write(SYMBOL, &clear, &mut stream)
        .expect("this encoding covers every event these tests write");
    let one = stream.len();

    // A record from a newer writer: the same bytes with the version bumped.
    writer
        .write(SYMBOL, &clear, &mut stream)
        .expect("this encoding covers every event these tests write");
    stream[one + 4] = VERSION + 1;
    // And one whose event kind this build does not implement.
    writer
        .write(SYMBOL, &clear, &mut stream)
        .expect("this encoding covers every event these tests write");
    let third = one * 2;
    stream[third + 5] = 200;
    writer
        .write(SYMBOL, &clear, &mut stream)
        .expect("this encoding covers every event these tests write");

    let mut adapter = admitted_adapter();
    let mut sink = Counting::default();
    adapter
        .on_payload(
            &Payload {
                bytes: &stream,
                recv_ts_ns: 1,
                connection: ConnectionId::new("mktdata"),
            },
            &mut sink,
        )
        .expect("two unreadable records do not end the stream");

    assert_eq!(sink.messages, 4, "all four arrived");
    assert_eq!(sink.events, 2, "the two this build understands");
    // A skipped record is an event lost, so it is counted apart from one this
    // build read: a writer upgraded before its publisher shows here.
    assert_eq!(
        sink.message_types,
        ["record", "skipped", "skipped", "record"],
        "the two unreadable records are counted as skipped"
    );
    for message_type in &sink.message_types {
        assert!(
            adapter.message_types().contains(message_type),
            "`{message_type}` is declared, so it is not counted under `other`"
        );
    }
}

#[test]
fn a_record_for_an_instrument_this_runtime_did_not_admit_is_ordinary() {
    // The selection policy is the runtime's, and a source offering more than it
    // admits is the normal case rather than an error.
    let mut stream = Vec::new();
    RecordWriter::new()
        .write(
            "SOMETHING-ELSE",
            &Event::Clear {
                instrument: handle(),
                source_ts_ns: 1,
                scope: ClearScope::BothSides,
            },
            &mut stream,
        )
        .expect("this encoding covers every event these tests write");

    let mut adapter = admitted_adapter();
    let mut sink = Counting::default();
    adapter
        .on_payload(
            &Payload {
                bytes: &stream,
                recv_ts_ns: 1,
                connection: ConnectionId::new("mktdata"),
            },
            &mut sink,
        )
        .expect("not an error");
    assert_eq!(sink.messages, 1, "the record still arrived");
    assert_eq!(sink.events, 0);
}

#[test]
fn a_body_carrying_more_than_its_shape_is_malformed_rather_than_tolerated() {
    // A writer that added a field and a reader that ignored it is exactly what
    // the version exists to catch. Tolerating trailing bytes would let half a
    // fleet ignore a field the other half started sending.
    let mut stream = Vec::new();
    RecordWriter::new()
        .write(
            SYMBOL,
            &Event::Clear {
                instrument: handle(),
                source_ts_ns: 1,
                scope: ClearScope::BothSides,
            },
            &mut stream,
        )
        .expect("this encoding covers every event these tests write");
    // Grow the declared length by one and append a byte, so the record is
    // structurally complete and one byte too long.
    let declared = u32::from_le_bytes(stream[..4].try_into().expect("four")) + 1;
    stream[..4].copy_from_slice(&declared.to_le_bytes());
    stream.push(0);

    let error = decode(&stream, |_| Some(handle())).expect_err("one byte too many");
    assert!(matches!(error, RecordError::Malformed { .. }));
}

#[test]
fn a_tag_outside_its_range_is_malformed_and_names_what_it_was() {
    // Every enumeration this encoding carries is a closed set, and a value
    // outside one is the failure the boundary's own enums exist to prevent -
    // reached here from the outside, by a writer we do not control.
    let mut stream = Vec::new();
    RecordWriter::new()
        .write(
            SYMBOL,
            &Event::Level {
                instrument: handle(),
                source_ts_ns: 1,
                side: Side::Bid,
                px: Scalar::fixed(4_100, PRICE_EXPONENT),
                qty: Scalar::fixed(500, QTY_EXPONENT),
                order_count: None,
                presence: Presence::New,
            },
            &mut stream,
        )
        .expect("this encoding covers every event these tests write");

    // The side byte sits after the header, the symbol and the timestamp.
    let side_at = 4 + 1 + 1 + 2 + SYMBOL.len() + 8;
    assert_eq!(stream[side_at], 0, "the bid side, as written");
    stream[side_at] = 9;

    let error = decode(&stream, |_| Some(handle())).expect_err("nine is not a side");
    assert!(matches!(error, RecordError::Malformed { .. }));
}

/// A trade with every field set, and the liquidation the caller gives it.
fn trade_with(liquidation: Option<Liquidation<'static>>) -> Event<'static> {
    Event::Trade {
        instrument: handle(),
        source_ts_ns: 2,
        px: Scalar::fixed(4_100, PRICE_EXPONENT),
        qty: Scalar::text("5.00"),
        aggressor: Aggressor::Sell,
        trade_id: Some(0xDEAD_BEEF),
        cumulative_volume: Some(Scalar::fixed(12_000, QTY_EXPONENT)),
        flags: TradeFlags {
            block: true,
            sweep: false,
            cross: true,
        },
        liquidation,
    }
}

fn written(event: &Event<'_>) -> Vec<u8> {
    let mut out = Vec::new();
    RecordWriter::new()
        .write(SYMBOL, event, &mut out)
        .expect("the encoding covers a trade");
    out
}

fn read_back(bytes: &[u8]) -> Result<Option<Record<'_>>, RecordError> {
    decode(bytes, |symbol| (symbol == SYMBOL).then(handle))
}

#[test]
fn a_trade_with_a_liquidation_round_trips_and_a_plain_trade_keeps_its_bytes() {
    // Every field of the liquidation set, each to a value that is not its
    // zero, and the text path for the mark price.
    let forced = trade_with(Some(Liquidation {
        liquidated: LiquidatedSide::Short,
        adl: true,
        method: LiquidationMethod::Backstop,
        mark_px: Some(Scalar::text("0.4105")),
        user: Some([0x5A; 20]),
    }));
    let bytes = written(&forced);
    assert_eq!(read_back(&bytes), Ok(Some(Record::Event(forced))));

    // And each absent case, which is a different path through the encoding.
    let bare = trade_with(Some(Liquidation {
        liquidated: LiquidatedSide::Long,
        adl: false,
        method: LiquidationMethod::Unknown,
        mark_px: None,
        user: None,
    }));
    assert_eq!(read_back(&written(&bare)), Ok(Some(Record::Event(bare))));

    // A trade with no liquidation is the record it was before kind 6 existed,
    // pinned byte for byte as the writer produced it then.
    #[rustfmt::skip]
    let pinned: [u8; 64] = [
        60, 0, 0, 0,                                    // length
        1,                                              // version
        2,                                              // KIND_TRADE
        9, 0, 69, 88, 65, 77, 80, 76, 69, 45, 49,       // symbol
        2, 0, 0, 0, 0, 0, 0, 0,                         // source_ts_ns
        1, 4, 16, 0, 0, 0, 0, 0, 0, 252,                // px, fixed 4100e-4
        0, 4, 0, 53, 46, 48, 48,                        // qty, text "5.00"
        2,                                              // aggressor: sell
        1, 239, 190, 173, 222, 0, 0, 0, 0,              // trade_id
        1, 1, 224, 46, 0, 0, 0, 0, 0, 0, 254,           // cumulative volume
        5,                                              // flags: block, cross
    ];
    assert_eq!(written(&trade_with(None)), pinned);
    assert_eq!(
        read_back(&pinned),
        Ok(Some(Record::Event(trade_with(None))))
    );
}

/// A reduction's record, pinned byte for byte: the kind number and the field
/// order are what a writer in another language transcribes, and a round trip
/// through this crate alone agrees with itself whatever they are.
#[test]
fn an_order_reduce_record_is_kind_17_byte_for_byte() {
    let reduce = Event::OrderReduce {
        instrument: handle(),
        source_ts_ns: 3,
        order_id: 0x0102_0304_0506_0708,
        new_qty: Scalar::text("1.5"),
        flags: ReduceFlags {
            position_lost: true,
        },
    };
    #[rustfmt::skip]
    let pinned: [u8; 40] = [
        36, 0, 0, 0,                                    // length
        1,                                              // version
        17,                                             // KIND_ORDER_REDUCE
        9, 0, 69, 88, 65, 77, 80, 76, 69, 45, 49,       // symbol
        3, 0, 0, 0, 0, 0, 0, 0,                         // source_ts_ns
        8, 7, 6, 5, 4, 3, 2, 1,                         // order_id
        0, 3, 0, 49, 46, 53,                            // new_qty, text "1.5"
        1,                                              // flags: position lost
    ];
    assert_eq!(written(&reduce), pinned);
    assert_eq!(read_back(&pinned), Ok(Some(Record::Event(reduce))));
}

#[test]
fn a_liquidated_side_of_two_is_malformed() {
    let forced = trade_with(Some(Liquidation {
        liquidated: LiquidatedSide::Short,
        adl: false,
        method: LiquidationMethod::Market,
        mark_px: None,
        user: None,
    }));
    let mut bytes = written(&forced);
    // The liquidation is the last five bytes: side, ADL, method, and two
    // absent tags.
    let side = bytes.len() - 5;
    assert_eq!(bytes[side], 1, "the setup finds the liquidated side");
    bytes[side] = 2;
    assert!(matches!(
        read_back(&bytes),
        Err(RecordError::Malformed { .. })
    ));
}

/// One of each order event, every field set to a value that is not its zero,
/// in both scalar shapes.
fn order_events() -> [Event<'static>; 7] {
    [
        Event::OrderAdd {
            instrument: handle(),
            source_ts_ns: 11,
            order_id: 0x0102_0304_0506_0708,
            side: Side::Ask,
            px: Scalar::fixed(4_300, PRICE_EXPONENT),
            qty: Scalar::text("7.00"),
            flags: OrderFlags {
                post_only: true,
                reduce_only: false,
                hidden: true,
                stop: false,
                twap_child: true,
            },
        },
        Event::OrderAdd {
            instrument: handle(),
            source_ts_ns: 0,
            order_id: 1,
            side: Side::Bid,
            px: Scalar::text("0.4100"),
            qty: Scalar::fixed(500, QTY_EXPONENT),
            flags: OrderFlags {
                post_only: false,
                reduce_only: true,
                hidden: false,
                stop: true,
                twap_child: false,
            },
        },
        Event::OrderCancel {
            instrument: handle(),
            source_ts_ns: 12,
            order_id: 1,
            reason: CancelReason::Other,
        },
        Event::OrderExecute {
            instrument: handle(),
            source_ts_ns: 13,
            order_id: 0x0102_0304_0506_0708,
            px: Scalar::text("0.4299"),
            qty: Scalar::fixed(200, QTY_EXPONENT),
            aggressor: Aggressor::Buy,
            trade_id: Some(0xFEED_FACE),
            flags: ExecFlags {
                full_fill: true,
                self_match: true,
            },
        },
        // The absent trade ID, which is a different path through the encoding.
        Event::OrderExecute {
            instrument: handle(),
            source_ts_ns: 14,
            order_id: 2,
            px: Scalar::fixed(4_300, PRICE_EXPONENT),
            qty: Scalar::text("1"),
            aggressor: Aggressor::Unknown,
            trade_id: None,
            flags: ExecFlags::NONE,
        },
        Event::OrderReduce {
            instrument: handle(),
            source_ts_ns: 15,
            order_id: 0x1112_1314_1516_1718,
            new_qty: Scalar::text("3.25"),
            flags: ReduceFlags {
                position_lost: true,
            },
        },
        // The flag clear, and the other scalar shape.
        Event::OrderReduce {
            instrument: handle(),
            source_ts_ns: 16,
            order_id: 3,
            new_qty: Scalar::fixed(150, QTY_EXPONENT),
            flags: ReduceFlags::NONE,
        },
    ]
}

#[test]
fn every_order_event_and_a_batch_boundary_round_trip() {
    for event in order_events() {
        assert_eq!(
            read_back(&written(&event)),
            Ok(Some(Record::Event(event))),
            "{event:?}"
        );
    }
    // Every cancel reason, since each is a code of this encoding's own.
    for reason in [
        CancelReason::Unknown,
        CancelReason::UserCancel,
        CancelReason::VenueExpire,
        CancelReason::SelfTrade,
        CancelReason::Margin,
        CancelReason::RiskLimit,
        CancelReason::SiblingFilled,
        CancelReason::Other,
    ] {
        let cancel = Event::OrderCancel {
            instrument: handle(),
            source_ts_ns: 1,
            order_id: 3,
            reason,
        };
        assert_eq!(
            read_back(&written(&cancel)),
            Ok(Some(Record::Event(cancel)))
        );
    }

    // A boundary names no instrument, so it reads back even where no symbol
    // would resolve.
    let mut writer = RecordWriter::new();
    for (batch_id, batch_ts_ns) in [(Some(0x1_0000_0009), 5), (None, 0)] {
        let mut bytes = Vec::new();
        writer.write_batch_boundary(batch_id, batch_ts_ns, &mut bytes);
        assert_eq!(
            decode(&bytes, |_| None),
            Ok(Some(Record::BatchBoundary {
                batch_id,
                batch_ts_ns
            }))
        );
    }
}

/// Keeps the order of events and boundaries it is handed.
#[derive(Default)]
struct Boundaries {
    calls: Vec<String>,
}

impl EventSink for Boundaries {
    fn upstream_message(&mut self, _message_type: &'static str) {}

    fn event(&mut self, event: Event<'_>) {
        self.calls.push(
            match event {
                Event::OrderAdd { .. } => "order add",
                Event::OrderCancel { .. } => "order cancel",
                _ => "another event",
            }
            .to_owned(),
        );
    }

    fn batch_boundary(&mut self, batch_id: Option<u64>, batch_ts_ns: u64) {
        self.calls
            .push(format!("batch boundary {batch_id:?} {batch_ts_ns}"));
    }
}

#[test]
fn a_boundary_record_reaches_the_sink_as_a_boundary() {
    let [add, _, cancel, _, _, _, _] = order_events();
    let mut writer = RecordWriter::new();
    let mut stream = Vec::new();
    for event in [add, cancel] {
        writer
            .write(SYMBOL, &event, &mut stream)
            .expect("the encoding covers every order event");
    }
    writer.write_batch_boundary(Some(9), 5, &mut stream);

    let mut adapter = admitted_adapter();
    let mut sink = Boundaries::default();
    adapter
        .on_payload(
            &Payload {
                bytes: &stream,
                recv_ts_ns: 1,
                connection: ConnectionId::new("mktdata"),
            },
            &mut sink,
        )
        .expect("three records read");

    assert_eq!(
        sink.calls,
        ["order add", "order cancel", "batch boundary Some(9) 5"]
    );
}

#[test]
fn an_order_flags_byte_with_an_undefined_bit_is_malformed() {
    let [add, _, _, execute, _, reduce, _] = order_events();

    // The order flags byte is the last of an add's body.
    let mut bytes = written(&add);
    let flags = bytes.len() - 1;
    assert_eq!(bytes[flags], 0b1_0101, "the setup finds the order flags");
    bytes[flags] |= 0x20;
    assert_eq!(
        read_back(&bytes),
        Err(RecordError::Malformed {
            detail: "an order flags byte sets a bit nobody defined"
        })
    );

    // And the exec flags byte, the last of an execute's body.
    let mut bytes = written(&execute);
    let flags = bytes.len() - 1;
    assert_eq!(bytes[flags], 0b11, "the setup finds the exec flags");
    bytes[flags] |= 0x04;
    assert_eq!(
        read_back(&bytes),
        Err(RecordError::Malformed {
            detail: "an exec flags byte sets a bit nobody defined"
        })
    );

    // And the reduce flags byte, the last of a reduction's body.
    let bytes = written(&reduce);
    let flags = bytes.len() - 1;
    assert_eq!(bytes[flags], 0b1, "the setup finds the reduce flags");
    for bit in 1..8 {
        let mut bytes = bytes.clone();
        bytes[flags] |= 1 << bit;
        assert_eq!(
            read_back(&bytes),
            Err(RecordError::Malformed {
                detail: "a reduce flags byte sets a bit nobody defined"
            }),
            "bit {bit}"
        );
    }

    // And a reason beyond `Other`'s 7.
    let mut bytes = written(&order_events()[2]);
    let reason = bytes.len() - 1;
    assert_eq!(bytes[reason], 7, "the setup finds the reason");
    bytes[reason] = 8;
    assert_eq!(
        read_back(&bytes),
        Err(RecordError::Malformed {
            detail: "a cancel reason is outside its range"
        })
    );
}

/// One intent of each kind, with every value distinct, over the instrument
/// above: price exponent -4, quantity exponent -2. Text and fixed scalars
/// both, and each optional field present in one and absent in another.
fn one_intent_of_each_kind() -> [Intent<'static>; 6] {
    let terms = OrderTerms {
        side: None,
        order_type: OrderType::TriggerMarket {
            px: Some(Scalar::text("0.4105")),
            trigger_px: Scalar::fixed(4_110, PRICE_EXPONENT),
            role: TriggerRole::TakeProfit,
        },
        tif: TimeInForce::Alo,
        grouping: Grouping::PositionTpsl,
        reduce_only: true,
        qty: Scalar::text("5.25"),
    };
    let limit = OrderTerms {
        side: Some(Side::Bid),
        order_type: OrderType::Limit {
            px: Scalar::fixed(4_120, PRICE_EXPONENT),
        },
        tif: TimeInForce::Ioc,
        grouping: Grouping::NotApplicable,
        reduce_only: false,
        qty: Scalar::fixed(700, QTY_EXPONENT),
    };
    let kinds = [
        IntentKind::New {
            instrument: handle(),
            entry: ActionEntry::new(0, 6).expect("0 of 6"),
            terms,
            client_order_id: Some([0x61; 16]),
        },
        IntentKind::New {
            instrument: handle(),
            entry: ActionEntry::new(1, 6).expect("1 of 6"),
            terms: limit,
            client_order_id: None,
        },
        IntentKind::Cancel {
            instrument: handle(),
            entry: ActionEntry::new(2, 6).expect("2 of 6"),
            order_id: 5_000_000_001,
        },
        IntentKind::CancelByClientId {
            instrument: handle(),
            entry: ActionEntry::new(3, 6).expect("3 of 6"),
            client_order_id: [0x62; 16],
        },
        IntentKind::Modify {
            instrument: handle(),
            entry: ActionEntry::new(5, 6).expect("5 of 6"),
            target: ModifyTarget::ClientOrderId([0x63; 16]),
            terms: limit,
            new_client_order_id: Some([0x71; 16]),
        },
        IntentKind::ScheduleCancel {
            schedule: CancelSchedule::Set {
                fires_at_ms: NonZeroU64::new(1_700_000_060_000).expect("not zero"),
            },
        },
    ];
    let mut n = 0;
    kinds.map(|kind| {
        n += 1;
        Intent {
            source_ts_ns: 1_700_000_000_000_000_000 + n,
            action_tag: if n % 2 == 0 {
                ActionTag::Fallback(0x1122_3344_5566_7700 + n)
            } else {
                ActionTag::Primary(0x1122_3344_5566_7700 + n)
            },
            nonce: 1_700_000_000_100 + n,
            signer: if n % 3 == 0 {
                None
            } else {
                Signer::new([0x20 + n as u8; 20])
            },
            vault: (n % 2 == 1).then_some([0x40 + n as u8; 20]),
            kind,
        }
    })
}

#[test]
fn every_intent_lowers_the_same_before_and_after_the_encoding() {
    let intents = one_intent_of_each_kind();
    let events = intents.each_ref().map(Event::Intent);
    assert_eq!(
        lowered_directly(&events),
        lowered_through_the_encoding(&events),
        "the encoding changed what reaches the wire"
    );
}

/// Holds each intent it is handed against the one written in its place.
struct Intents {
    expected: Vec<Intent<'static>>,
    received: usize,
}

impl EventSink for Intents {
    fn upstream_message(&mut self, _message_type: &'static str) {}

    fn event(&mut self, event: Event<'_>) {
        let Event::Intent(intent) = event else {
            panic!("expected an intent, got {event:?}");
        };
        assert_eq!(
            Some(intent),
            self.expected.get(self.received),
            "record {}",
            self.received
        );
        self.received += 1;
    }
}

#[test]
fn the_uds_adapter_emits_each_intent_record() {
    let intents = one_intent_of_each_kind();
    let mut writer = RecordWriter::new();
    let mut stream = Vec::new();
    for intent in &intents {
        writer
            .write(SYMBOL, &Event::Intent(intent), &mut stream)
            .expect("the encoding covers every intent");
    }

    let mut sink = Intents {
        expected: intents.to_vec(),
        received: 0,
    };
    admitted_adapter()
        .on_payload(
            &Payload {
                bytes: &stream,
                recv_ts_ns: 1,
                connection: ConnectionId::new("mktdata"),
            },
            &mut sink,
        )
        .expect("every record reads");
    assert_eq!(
        sink.received,
        intents.len(),
        "every record reached the sink"
    );
}

/// One intent of each kind, beside its record as this encoding writes it.
///
/// The values are chosen so that each code table shows more than its zero:
/// both action tag rules, ask and an unstated side, both trigger order types
/// with both roles, IOC and ALO, both TP/SL groupings, and a target by client
/// order ID.
fn one_pinned_record_per_intent_kind() -> [(Intent<'static>, Vec<u8>); 5] {
    let symbol: &[u8] = &[9, 0, 69, 88, 65, 77, 80, 76, 69, 45, 49];
    let signer = Signer::new([0x21; 20]);
    let new = Intent {
        source_ts_ns: 2,
        action_tag: ActionTag::Primary(0x0102_0304_0506_0708),
        nonce: 3,
        signer,
        vault: None,
        kind: IntentKind::New {
            instrument: handle(),
            entry: ActionEntry::new(1, 2).expect("1 of 2"),
            terms: OrderTerms {
                side: Some(Side::Ask),
                order_type: OrderType::TriggerLimit {
                    px: Scalar::fixed(4_100, PRICE_EXPONENT),
                    trigger_px: Scalar::text("0.4110"),
                    role: TriggerRole::StopLoss,
                },
                tif: TimeInForce::Ioc,
                grouping: Grouping::NormalTpsl,
                reduce_only: true,
                qty: Scalar::fixed(500, QTY_EXPONENT),
            },
            client_order_id: Some([0x61; 16]),
        },
    };
    #[rustfmt::skip]
    let new_bytes = [
        &[116, 0, 0, 0][..],                        // length
        &[1, 11],                                   // version, KIND_INTENT_NEW
        symbol,
        &[2, 0, 0, 0, 0, 0, 0, 0],                  // source_ts_ns
        &[0],                                       // tag rule: primary
        &[8, 7, 6, 5, 4, 3, 2, 1],                  // action tag
        &[3, 0, 0, 0, 0, 0, 0, 0],                  // nonce
        &[1], &[0x21; 20],                          // signer
        &[0],                                       // vault: absent
        &[1, 0, 2, 0],                              // entry 1 of 2
        &[1],                                       // side: ask
        &[3],                                       // order type: trigger-limit
        &[1, 4, 16, 0, 0, 0, 0, 0, 0, 252],         // price, fixed 4100e-4
        &[0, 6, 0, 48, 46, 52, 49, 49, 48],         // trigger, text "0.4110"
        &[2],                                       // role: stop-loss
        &[2],                                       // TIF: IOC
        &[1],                                       // grouping: normal TP/SL
        &[1],                                       // reduce-only
        &[1, 244, 1, 0, 0, 0, 0, 0, 0, 254],        // quantity, fixed 500e-2
        &[1], &[0x61; 16],                          // client order ID
    ]
    .concat();

    let cancel = Intent {
        source_ts_ns: 4,
        action_tag: ActionTag::Fallback(9),
        nonce: 5,
        signer: None,
        vault: Some([0x41; 20]),
        kind: IntentKind::Cancel {
            instrument: handle(),
            entry: ActionEntry::SINGLE,
            order_id: 5_000_000_001,
        },
    };
    #[rustfmt::skip]
    let cancel_bytes = [
        &[72, 0, 0, 0][..],                         // length
        &[1, 12],                                   // version, KIND_INTENT_CANCEL
        symbol,
        &[4, 0, 0, 0, 0, 0, 0, 0],                  // source_ts_ns
        &[1],                                       // tag rule: fallback
        &[9, 0, 0, 0, 0, 0, 0, 0],                  // action tag
        &[5, 0, 0, 0, 0, 0, 0, 0],                  // nonce
        &[0],                                       // signer: absent
        &[1], &[0x41; 20],                          // vault
        &[0, 0, 1, 0],                              // entry 0 of 1
        &[1, 242, 5, 42, 1, 0, 0, 0],               // order ID
    ]
    .concat();

    let cancel_by_client_id = Intent {
        source_ts_ns: 6,
        action_tag: ActionTag::Primary(10),
        nonce: 7,
        signer,
        vault: None,
        kind: IntentKind::CancelByClientId {
            instrument: handle(),
            entry: ActionEntry::new(3, 4).expect("3 of 4"),
            client_order_id: [0x62; 16],
        },
    };
    #[rustfmt::skip]
    let cancel_by_client_id_bytes = [
        &[80, 0, 0, 0][..],                         // length
        &[1, 13],                                   // version, KIND_INTENT_CANCEL_BY_CLIENT_ID
        symbol,
        &[6, 0, 0, 0, 0, 0, 0, 0],                  // source_ts_ns
        &[0],                                       // tag rule: primary
        &[10, 0, 0, 0, 0, 0, 0, 0],                 // action tag
        &[7, 0, 0, 0, 0, 0, 0, 0],                  // nonce
        &[1], &[0x21; 20],                          // signer
        &[0],                                       // vault: absent
        &[3, 0, 4, 0],                              // entry 3 of 4
        &[0x62; 16],                                // client order ID
    ]
    .concat();

    let modify = Intent {
        source_ts_ns: 8,
        action_tag: ActionTag::Fallback(11),
        nonce: 9,
        signer: None,
        vault: None,
        kind: IntentKind::Modify {
            instrument: handle(),
            entry: ActionEntry::SINGLE,
            target: ModifyTarget::ClientOrderId([0x63; 16]),
            terms: OrderTerms {
                side: None,
                order_type: OrderType::TriggerMarket {
                    px: None,
                    trigger_px: Scalar::fixed(4_110, PRICE_EXPONENT),
                    role: TriggerRole::TakeProfit,
                },
                tif: TimeInForce::Alo,
                grouping: Grouping::PositionTpsl,
                reduce_only: false,
                qty: Scalar::text("5.25"),
            },
            new_client_order_id: None,
        },
    };
    #[rustfmt::skip]
    let modify_bytes = [
        &[86, 0, 0, 0][..],                         // length
        &[1, 14],                                   // version, KIND_INTENT_MODIFY
        symbol,
        &[8, 0, 0, 0, 0, 0, 0, 0],                  // source_ts_ns
        &[1],                                       // tag rule: fallback
        &[11, 0, 0, 0, 0, 0, 0, 0],                 // action tag
        &[9, 0, 0, 0, 0, 0, 0, 0],                  // nonce
        &[0],                                       // signer: absent
        &[0],                                       // vault: absent
        &[0, 0, 1, 0],                              // entry 0 of 1
        &[1], &[0x63; 16],                          // target: client order ID
        &[2],                                       // side: not stated
        &[2],                                       // order type: trigger-market
        &[0],                                       // price: absent
        &[1, 14, 16, 0, 0, 0, 0, 0, 0, 252],        // trigger, fixed 4110e-4
        &[1],                                       // role: take-profit
        &[3],                                       // TIF: ALO
        &[2],                                       // grouping: position TP/SL
        &[0],                                       // reduce-only: no
        &[0, 4, 0, 53, 46, 50, 53],                 // quantity, text "5.25"
        &[0],                                       // new client order ID: absent
    ]
    .concat();

    let schedule_cancel = Intent {
        source_ts_ns: 10,
        action_tag: ActionTag::Primary(12),
        nonce: 11,
        signer,
        vault: Some([0x41; 20]),
        kind: IntentKind::ScheduleCancel {
            schedule: CancelSchedule::Set {
                fires_at_ms: NonZeroU64::new(1_700_000_060_000).expect("not zero"),
            },
        },
    };
    #[rustfmt::skip]
    let schedule_cancel_bytes = [
        &[79, 0, 0, 0][..],                         // length
        &[1, 15],                                   // version, KIND_INTENT_SCHEDULE_CANCEL
        &[0, 0],                                    // symbol: empty
        &[10, 0, 0, 0, 0, 0, 0, 0],                 // source_ts_ns
        &[0],                                       // tag rule: primary
        &[12, 0, 0, 0, 0, 0, 0, 0],                 // action tag
        &[11, 0, 0, 0, 0, 0, 0, 0],                 // nonce
        &[1], &[0x21; 20],                          // signer
        &[1], &[0x41; 20],                          // vault
        &[96, 82, 230, 207, 139, 1, 0, 0],          // fires at, 1700000060000 ms
    ]
    .concat();

    [
        (new, new_bytes),
        (cancel, cancel_bytes),
        (cancel_by_client_id, cancel_by_client_id_bytes),
        (modify, modify_bytes),
        (schedule_cancel, schedule_cancel_bytes),
    ]
}

/// The intent codes are this encoding's own, so a writer in another
/// language emits them as written here. A round trip cannot hold them: a
/// code moved in both the writer and the reader still round-trips.
#[test]
fn each_intent_kind_keeps_its_bytes() {
    for (intent, pinned) in one_pinned_record_per_intent_kind() {
        assert_eq!(written(&Event::Intent(&intent)), pinned, "{intent:?}");
        assert_eq!(read_back(&pinned), Ok(Some(Record::Intent(intent))));
    }
}

/// One perpetual with every value stated, each distinct, and each exact at
/// this file's exponents, so two values crossed in the encoding show.
fn perp_stats_every_value() -> PerpStats<'static> {
    let mut stats = PerpStats::fetched_at(1_700_000_000_000_000_013);
    stats.funding_interval_hours = NonZeroU8::new(8);
    stats.mark_px = Some(Scalar::text("1000.025"));
    stats.oracle_px = Some(Scalar::text("1000.01"));
    stats.mid_px = Some(Scalar::fixed(10_000_000, PRICE_EXPONENT));
    stats.prev_day_px = Some(Scalar::text("980.00"));
    stats.impact_bid_px = Some(Scalar::text("999.90"));
    stats.impact_ask_px = Some(Scalar::text("1000.10"));
    stats.open_interest = Some(Scalar::text("12345.67"));
    stats.day_base_volume = Some(Scalar::fixed(7_654_321, QTY_EXPONENT));
    stats.day_notional_volume = Some(Scalar::text("987654321.01"));
    stats.funding = Some(Scalar::text("0.0000125"));
    stats.predicted_funding = Some(Scalar::text("-0.00000625"));
    stats.premium = Some(Scalar::fixed(-31, -5));
    stats.next_funding_ts_ns = NonZeroU64::new(1_700_003_600_000_000_000);
    stats
}

/// Holds each perp-stats event it is handed against the struct written in
/// its place.
struct PerpStatsSeen {
    expected: Vec<PerpStats<'static>>,
    received: usize,
}

impl EventSink for PerpStatsSeen {
    fn upstream_message(&mut self, _message_type: &'static str) {}

    fn event(&mut self, event: Event<'_>) {
        let Event::PerpStats { instrument, stats } = event else {
            panic!("expected perp-stats, got {event:?}");
        };
        assert_eq!(instrument, handle(), "record {}", self.received);
        assert_eq!(
            Some(stats),
            self.expected.get(self.received),
            "record {}",
            self.received
        );
        self.received += 1;
    }
}

#[test]
fn a_perp_stats_record_round_trips_with_every_value_present_and_with_none() {
    let all = perp_stats_every_value();
    let none = PerpStats::fetched_at(1_700_000_000_000_000_014);

    let mut writer = RecordWriter::new();
    let mut stream = Vec::new();
    for stats in [&all, &none] {
        writer
            .write(
                SYMBOL,
                &Event::PerpStats {
                    instrument: handle(),
                    stats,
                },
                &mut stream,
            )
            .expect("the encoding covers perp-stats");
    }
    let mut sink = PerpStatsSeen {
        expected: vec![all, none],
        received: 0,
    };
    admitted_adapter()
        .on_payload(
            &Payload {
                bytes: &stream,
                recv_ts_ns: 1,
                connection: ConnectionId::new("mktdata"),
            },
            &mut sink,
        )
        .expect("every record reads");
    assert_eq!(sink.received, 2, "both records reached the sink");

    // And with respect to the lowering: each lowers to the message the
    // original does.
    let events = [&all, &none].map(|stats| Event::PerpStats {
        instrument: handle(),
        stats,
    });
    assert_eq!(
        lowered_directly(&events),
        lowered_through_the_encoding(&events),
        "the encoding changed what reaches the wire"
    );
}
