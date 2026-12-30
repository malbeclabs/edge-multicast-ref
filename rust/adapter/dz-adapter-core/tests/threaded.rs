//! The threaded model's boundary: the claim, the loop stage's dedupe, what
//! `push` refuses, and the inline helper that makes a threaded adapter an
//! inline one.

mod claimed_actions;

use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use dz_adapter_core::threaded::{
    self, carried, carried_intent, Admission, ClaimTable, Decoded, DecodedIntent, DecodedRecord,
    DecodedSink, Decoder, Dedupe, Inline, Order, Record, ThreadedAdapter, IDENTITY_WINDOW,
    MAX_TRACKED_INSTRUMENTS, RECORDS_PER_PAYLOAD,
};
use dz_adapter_core::{
    ActionEntry, ActionTag, Adapter, Aggressor, CancelReason, CancelSchedule, ClearScope,
    ConnectionId, Event, EventSink, ExecFlags, Grouping, InstrumentRef, Intent, IntentKind,
    LiquidatedSide, Liquidation, LiquidationMethod, ListingSink, OrderFlags, OrderTerms, OrderType,
    ParseError, Payload, PerpStats, Presence, ReduceFlags, Scalar, Side, SideUpdate, TimeInForce,
    TradeFlags,
};

fn instrument(index: u32) -> InstrumentRef {
    InstrumentRef::from_admission(index)
}

fn quote(index: u32, bid: i64) -> Event<'static> {
    Event::Quote {
        instrument: instrument(index),
        source_ts_ns: 0,
        bid: SideUpdate::Present {
            px: Scalar::fixed(bid, -2),
            qty: Scalar::fixed(1, 0),
            source_count: None,
        },
        ask: SideUpdate::Gone,
        venue_update_id: None,
    }
}

fn trade(index: u32, px: i64, trade_id: u64) -> Event<'static> {
    Event::Trade {
        instrument: instrument(index),
        source_ts_ns: 0,
        px: Scalar::fixed(px, -2),
        qty: Scalar::fixed(1, 0),
        aggressor: Aggressor::Buy,
        trade_id: Some(trade_id),
        cumulative_volume: None,
        flags: TradeFlags::NONE,
        liquidation: None,
    }
}

fn liquidation(mark_px: Scalar<'static>) -> Liquidation<'static> {
    Liquidation {
        liquidated: LiquidatedSide::Short,
        adl: false,
        method: LiquidationMethod::Market,
        mark_px: Some(mark_px),
        user: Some([7; 20]),
    }
}

/// An order resting at a fixed price, which the threaded queue refuses.
fn order_add(index: u32, px: i64, order_id: u64) -> Event<'static> {
    Event::OrderAdd {
        instrument: instrument(index),
        source_ts_ns: 0,
        order_id,
        side: Side::Bid,
        px: Scalar::fixed(px, -2),
        qty: Scalar::fixed(1, 0),
        flags: OrderFlags::NONE,
    }
}

/// A trade that was a liquidation, with a fixed mark price.
fn liquidation_trade(index: u32, px: i64, trade_id: u64) -> Event<'static> {
    Event::Trade {
        instrument: instrument(index),
        source_ts_ns: 0,
        px: Scalar::fixed(px, -2),
        qty: Scalar::fixed(1, 0),
        aggressor: Aggressor::Sell,
        trade_id: Some(trade_id),
        cumulative_volume: None,
        flags: TradeFlags::NONE,
        liquidation: Some(liquidation(Scalar::fixed(px + 1, -2))),
    }
}

#[test]
fn a_claim_wins_only_above_every_key_claimed_before() {
    let claims = ClaimTable::new();
    let one = instrument(1);
    assert!(claims.claim(one, 0), "zero is a key like any other");
    assert!(!claims.claim(one, 0), "the same key twice");
    assert!(claims.claim(one, 10));
    assert!(!claims.claim(one, 10));
    assert!(!claims.claim(one, 9), "an older key after a newer one");
    assert!(claims.claim(one, 11));
    // Per instrument: another instrument's keys are its own.
    assert!(claims.claim(instrument(2), 5));
}

#[test]
fn a_clone_is_the_same_table() {
    let claims = ClaimTable::new();
    let other = claims.clone();
    assert!(claims.claim(instrument(0), 7));
    assert!(!other.claim(instrument(0), 7));
}

#[test]
fn an_instrument_listed_after_startup_is_claimable_without_a_resize() {
    let claims = ClaimTable::new();
    // The first segment, a later one, and the last tracked handle.
    for index in [
        0,
        4_095,
        4_096,
        100_000,
        (MAX_TRACKED_INSTRUMENTS - 1) as u32,
    ] {
        assert!(claims.claim(instrument(index), 1), "{index}");
        assert!(!claims.claim(instrument(index), 1), "{index}");
    }
}

#[test]
fn a_handle_beyond_the_table_always_claims_and_the_loop_still_applies_it() {
    let claims = ClaimTable::new();
    let beyond = instrument(MAX_TRACKED_INSTRUMENTS as u32);
    assert!(claims.claim(beyond, 1));
    assert!(claims.claim(beyond, 1));
    let mut dedupe = Dedupe::new();
    assert!(dedupe.admit(beyond, Order::Supersedes(1)));
    assert!(dedupe.admit(beyond, Order::Supersedes(1)));
}

#[test]
fn concurrent_claims_never_win_one_key_twice() {
    // Eight connections racing over the same ten thousand updates. A key can
    // be lost by all of them — one claims 5 before another reaches 4 — but no
    // key may be won by two, and the last key is held.
    let claims = ClaimTable::new();
    let threads: Vec<_> = (0..8)
        .map(|_| {
            let claims = claims.clone();
            std::thread::spawn(move || {
                (0..10_000u64)
                    .filter(|key| claims.claim(instrument(3), *key))
                    .collect::<Vec<u64>>()
            })
        })
        .collect();
    let mut won = HashSet::new();
    for thread in threads {
        for key in thread.join().expect("a claiming thread") {
            assert!(won.insert(key), "key {key} won twice");
        }
    }
    assert!(won.contains(&9_999));
    assert!(!claims.claim(instrument(3), 9_999));
}

#[test]
fn the_loop_stage_drops_a_supersedes_key_not_above_the_last_applied() {
    let mut dedupe = Dedupe::new();
    let one = instrument(1);
    // B's 11 is dequeued before A's 10, which both claimed.
    assert!(dedupe.admit(one, Order::Supersedes(11)));
    assert!(!dedupe.admit(one, Order::Supersedes(10)));
    assert!(!dedupe.admit(one, Order::Supersedes(11)));
    assert!(dedupe.admit(one, Order::Supersedes(12)));
    assert!(dedupe.admit(instrument(9), Order::Supersedes(0)));
}

#[test]
fn an_identity_key_is_applied_once_inside_its_window() {
    let mut dedupe = Dedupe::new();
    let one = instrument(1);
    // Unordered: a point event's identity has no order.
    for key in [5, 3, 9] {
        assert!(dedupe.admit(one, Order::Identity(key)));
    }
    for key in [3, 9, 5] {
        assert!(!dedupe.admit(one, Order::Identity(key)), "{key}");
    }
    // Another instrument's identities are its own.
    assert!(dedupe.admit(instrument(2), Order::Identity(5)));
}

#[test]
fn an_identity_key_evicted_from_the_window_and_seen_again_is_late() {
    // Once the window has moved past a key, a copy of it is late, as a
    // trade ID below a consumer's window is: dropped, not applied again.
    let mut dedupe = Dedupe::new();
    let one = instrument(1);
    assert!(dedupe.admit(one, Order::Identity(0)));
    for key in 1..IDENTITY_WINDOW as u64 {
        assert!(dedupe.admit(one, Order::Identity(key)));
    }
    assert_eq!(
        dedupe.judge(one, Order::Identity(0)),
        Admission::Duplicate,
        "still inside"
    );
    assert!(dedupe.admit(one, Order::Identity(IDENTITY_WINDOW as u64)));
    assert_eq!(
        dedupe.judge(one, Order::Identity(0)),
        Admission::Late,
        "pushed out, and not applied again"
    );
    // And a key above everything evicted is still new.
    assert_eq!(
        dedupe.judge(one, Order::Identity(IDENTITY_WINDOW as u64 + 1)),
        Admission::Applied
    );
}

#[test]
fn an_event_with_no_order_is_always_applied() {
    let mut dedupe = Dedupe::new();
    assert!(dedupe.admit(instrument(1), Order::None));
    assert!(dedupe.admit(instrument(1), Order::None));
}

#[test]
fn push_carries_quotes_and_trades_with_fixed_scalars_only() {
    assert_eq!(carried(&quote(4, 100)), Ok(instrument(4)));
    assert_eq!(carried(&trade(5, 100, 1)), Ok(instrument(5)));

    let level = Event::Level {
        instrument: instrument(1),
        source_ts_ns: 0,
        side: Side::Bid,
        px: Scalar::fixed(1, 0),
        qty: Scalar::fixed(1, 0),
        order_count: None,
        presence: Presence::Unknown,
    };
    let clear = Event::Clear {
        instrument: instrument(1),
        source_ts_ns: 0,
        scope: ClearScope::BothSides,
    };
    let text_quote = Event::Quote {
        instrument: instrument(1),
        source_ts_ns: 0,
        bid: SideUpdate::Gone,
        ask: SideUpdate::Present {
            px: Scalar::text("1.00"),
            qty: Scalar::fixed(1, 0),
            source_count: None,
        },
        venue_update_id: None,
    };
    let text_volume = Event::Trade {
        instrument: instrument(1),
        source_ts_ns: 0,
        px: Scalar::fixed(1, 0),
        qty: Scalar::fixed(1, 0),
        aggressor: Aggressor::Unknown,
        trade_id: None,
        cumulative_volume: Some(Scalar::text("10")),
        flags: TradeFlags::NONE,
        liquidation: None,
    };
    let cancel = Event::OrderCancel {
        instrument: instrument(1),
        source_ts_ns: 0,
        order_id: 7,
        reason: CancelReason::UserCancel,
    };
    let execute = Event::OrderExecute {
        instrument: instrument(1),
        source_ts_ns: 0,
        order_id: 7,
        px: Scalar::fixed(1, 0),
        qty: Scalar::fixed(1, 0),
        aggressor: Aggressor::Buy,
        trade_id: Some(3),
        flags: ExecFlags::NONE,
    };
    let reduce = Event::OrderReduce {
        instrument: instrument(1),
        source_ts_ns: 0,
        order_id: 7,
        new_qty: Scalar::fixed(1, 0),
        flags: ReduceFlags::NONE,
    };
    for refused in [
        level,
        clear,
        text_quote,
        text_volume,
        order_add(1, 100, 7),
        cancel,
        execute,
        reduce,
    ] {
        assert!(
            matches!(carried(&refused), Err(ParseError::Schema { .. })),
            "{refused:?}"
        );
    }
}

#[test]
fn push_carries_a_liquidation_with_its_trade_and_refuses_a_text_mark_price() {
    assert_eq!(carried(&liquidation_trade(6, 100, 3)), Ok(instrument(6)));

    let text_mark = Event::Trade {
        instrument: instrument(6),
        source_ts_ns: 0,
        px: Scalar::fixed(1, 0),
        qty: Scalar::fixed(1, 0),
        aggressor: Aggressor::Sell,
        trade_id: Some(3),
        cumulative_volume: None,
        flags: TradeFlags::NONE,
        liquidation: Some(liquidation(Scalar::text("1.0"))),
    };
    assert!(
        matches!(carried(&text_mark), Err(ParseError::Schema { .. })),
        "a text mark price is decode work handed back to the loop"
    );
}

/// A limit order at `px` cents for one unit, with fixed scalars, tagged
/// `tag` so a test can tell intents apart.
fn intent_new(index: u32, px: i64, tag: u64) -> Intent<'static> {
    intent_new_at(index, Scalar::fixed(px, -2), tag)
}

fn intent_new_at(index: u32, px: Scalar<'static>, tag: u64) -> Intent<'static> {
    Intent {
        source_ts_ns: 1,
        action_tag: ActionTag::Primary(tag),
        nonce: tag,
        signer: None,
        vault: None,
        kind: IntentKind::New {
            instrument: instrument(index),
            entry: ActionEntry::SINGLE,
            terms: OrderTerms {
                side: Some(Side::Ask),
                order_type: OrderType::Limit { px },
                tif: TimeInForce::Gtc,
                grouping: Grouping::NotApplicable,
                reduce_only: false,
                qty: Scalar::fixed(1, 0),
            },
            client_order_id: None,
        },
    }
}

/// The account's dead-man switch, cleared: an intent with no instrument.
fn schedule_cancel(tag: u64) -> Intent<'static> {
    Intent {
        kind: IntentKind::ScheduleCancel {
            schedule: CancelSchedule::Clear,
        },
        ..intent_new(0, 0, tag)
    }
}

#[test]
fn an_intent_crosses_only_as_order_none_and_only_without_text() {
    let new = intent_new(4, 100, 2);
    assert_eq!(carried_intent(&new, Order::None), Ok(()));
    // The runtime holds no identity rule for an intent: a key would put it
    // through a window that drops a hash below the highest key it let go.
    for order in [Order::Identity(7), Order::Supersedes(7)] {
        assert!(
            matches!(carried_intent(&new, order), Err(ParseError::Schema { .. })),
            "{order:?}"
        );
    }
    let text = intent_new_at(4, Scalar::text("1.00"), 2);
    assert!(
        matches!(
            carried_intent(&text, Order::None),
            Err(ParseError::Schema { .. })
        ),
        "a text price is decode work handed back to the loop"
    );
    // Pushed as a borrowed event, it is refused and pointed at `push_intent`.
    assert_eq!(
        carried(&Event::Intent(&new)),
        Err(ParseError::schema(
            "an order intent is pushed owned, with `push_intent`"
        ))
    );
}

#[test]
fn an_account_wide_intent_is_carried() {
    // It names no instrument, and the rule needs none.
    assert_eq!(carried_intent(&schedule_cancel(9), Order::None), Ok(()));
}

/// Payloads of space-separated messages, each `<kind>:<instrument>:<key>:<px>`:
/// `q` a quote under `Supersedes`, `t` a trade under `Identity`, `L` a trade
/// that was a liquidation under `Identity`, `n` a trade with no order, `l` a
/// level (refused), `x` a quote with a text price (refused), `p` a
/// perp-stats event (refused). A `q` is claimed before its price is read.
/// `i` is an order intent with `<key>` as its action tag, pushed owned under
/// `Order::None`; `I` one with a text price (refused), and `k` one under
/// `Order::Identity` (refused).
pub struct Fixture {
    inline: Option<Inline>,
    /// Quotes `on_decoded` saw, so an override is observable.
    decoded: usize,
    /// Each intent `on_decoded_intent` saw: its connection, its payload's
    /// stamp and its action tag.
    intents: Vec<(ConnectionId, u64, u64)>,
    /// Suppress a quote whose bid equals the last one forwarded.
    suppress_unchanged: bool,
    last_bid: Option<Event<'static>>,
}

impl Fixture {
    fn new(suppress_unchanged: bool) -> Self {
        Self {
            inline: None,
            decoded: 0,
            intents: Vec::new(),
            suppress_unchanged,
            last_bid: None,
        }
    }
}

struct FixtureDecoder {
    claims: ClaimTable,
}

fn field(fields: &mut std::str::Split<'_, char>) -> Result<u64, ParseError> {
    fields
        .next()
        .and_then(|field| field.parse().ok())
        .ok_or(ParseError::malformed("field"))
}

impl Decoder for FixtureDecoder {
    fn decode(
        &mut self,
        payload: &Payload<'_>,
        out: &mut dyn DecodedSink,
    ) -> Result<(), ParseError> {
        let text =
            std::str::from_utf8(payload.bytes).map_err(|_| ParseError::malformed("utf-8"))?;
        for message in text.split(' ') {
            let mut fields = message.split(':');
            let kind = fields.next().ok_or(ParseError::truncated("kind"))?;
            let index = field(&mut fields)? as u32;
            let key = field(&mut fields)?;
            out.upstream_message("message");
            match kind {
                "q" => {
                    if !self.claims.claim(instrument(index), key) {
                        out.duplicate();
                        continue;
                    }
                    let px = field(&mut fields)? as i64;
                    out.push(quote(index, px), Order::Supersedes(key));
                }
                "t" => {
                    let px = field(&mut fields)? as i64;
                    out.push(trade(index, px, key), Order::Identity(key));
                }
                "n" => {
                    let px = field(&mut fields)? as i64;
                    out.push(trade(index, px, key), Order::None);
                }
                "L" => {
                    let px = field(&mut fields)? as i64;
                    out.push(liquidation_trade(index, px, key), Order::Identity(key));
                }
                "a" => {
                    let px = field(&mut fields)? as i64;
                    out.push(order_add(index, px, key), Order::None);
                }
                "l" => out.push(
                    Event::Level {
                        instrument: instrument(index),
                        source_ts_ns: 0,
                        side: Side::Bid,
                        px: Scalar::fixed(1, 0),
                        qty: Scalar::fixed(1, 0),
                        order_count: None,
                        presence: Presence::Unknown,
                    },
                    Order::None,
                ),
                "i" => {
                    let px = field(&mut fields)? as i64;
                    out.push_intent(intent_new(index, px, key), Order::None);
                }
                "I" => {
                    out.push_intent(intent_new_at(index, Scalar::text("1.00"), key), Order::None)
                }
                "k" => out.push_intent(intent_new(index, 100, key), Order::Identity(key)),
                "x" => out.push(
                    Event::Quote {
                        instrument: instrument(index),
                        source_ts_ns: 0,
                        bid: SideUpdate::Present {
                            px: Scalar::text("1.00"),
                            qty: Scalar::fixed(1, 0),
                            source_count: None,
                        },
                        ask: SideUpdate::Gone,
                        venue_update_id: None,
                    },
                    Order::Supersedes(key),
                ),
                "p" => {
                    // A `static`, because a decoded event is owned and this
                    // one borrows its struct. The refusal is the variant's.
                    static STATS: PerpStats<'static> = PerpStats::fetched_at(1);
                    out.push(
                        Event::PerpStats {
                            instrument: instrument(index),
                            stats: &STATS,
                        },
                        Order::None,
                    );
                }
                _ => return Err(ParseError::schema("kind")),
            }
        }
        Ok(())
    }
}

impl ThreadedAdapter for Fixture {
    fn decoder(&self, _conn: ConnectionId, claims: ClaimTable) -> Box<dyn Decoder> {
        Box::new(FixtureDecoder { claims })
    }

    fn on_decoded(&mut self, decoded: &Decoded, out: &mut dyn EventSink) {
        self.decoded += 1;
        if self.suppress_unchanged && matches!(decoded.event, Event::Quote { .. }) {
            if self.last_bid == Some(decoded.event) {
                return;
            }
            self.last_bid = Some(decoded.event);
        }
        out.event(decoded.event);
    }

    fn on_decoded_intent(&mut self, decoded: &DecodedIntent, out: &mut dyn EventSink) {
        self.intents.push((
            decoded.connection,
            decoded.recv_ts_ns,
            decoded.intent.action_tag.get(),
        ));
        out.event(Event::Intent(&decoded.intent));
    }
}

impl Adapter for Fixture {
    fn message_types(&self) -> &[&'static str] {
        &["message"]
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

#[derive(Default)]
struct Recorded {
    messages: usize,
    events: Vec<String>,
}

impl EventSink for Recorded {
    fn upstream_message(&mut self, _message_type: &'static str) {
        self.messages += 1;
    }

    fn event(&mut self, event: Event<'_>) {
        self.events.push(format!("{event:?}"));
    }
}

fn payload<'a>(bytes: &'a str, connection: &'static str) -> Payload<'a> {
    payload_at(bytes, connection, 1)
}

fn payload_at<'a>(bytes: &'a str, connection: &'static str, recv_ts_ns: u64) -> Payload<'a> {
    Payload {
        bytes: bytes.as_bytes(),
        recv_ts_ns,
        connection: ConnectionId::new(connection),
    }
}

fn intent_event(intent: Intent<'static>) -> String {
    format!("{:?}", Event::Intent(&intent))
}

#[test]
fn the_inline_helper_applies_intents_through_on_decoded_intent_in_push_order() {
    // A quote, two intents and a trade from one payload: the sink sees them in
    // the order the decoder pushed the two kinds, and every intent went
    // through `on_decoded_intent`, the loop's code path, with its payload's
    // connection and stamp.
    let mut adapter = Fixture::new(false);
    let mut out = Recorded::default();
    adapter
        .on_payload(
            &payload_at("q:1:1:100 i:1:5:100 i:2:6:101 t:1:7:100", "b", 42),
            &mut out,
        )
        .expect("parses");
    assert_eq!(
        out.events,
        vec![
            format!("{:?}", quote(1, 100)),
            intent_event(intent_new(1, 100, 5)),
            intent_event(intent_new(2, 101, 6)),
            format!("{:?}", trade(1, 100, 7)),
        ]
    );
    assert_eq!(
        adapter.intents,
        [
            (ConnectionId::new("b"), 42, 5),
            (ConnectionId::new("b"), 42, 6)
        ]
    );
}

#[test]
fn a_refused_intent_fails_the_payload_and_spares_its_neighbours() {
    // A text price and an identity order are each refused, as `push` refuses a
    // level: the payload is a parse error, and the intents beside them still
    // apply.
    let mut adapter = Fixture::new(false);
    let mut out = Recorded::default();
    let result = adapter.on_payload(
        &payload("i:1:5:100 I:1:6:0 k:1:7:0 i:1:8:100", "a"),
        &mut out,
    );
    assert!(
        matches!(result, Err(ParseError::Schema { .. })),
        "{result:?}"
    );
    assert_eq!(
        out.events,
        vec![
            intent_event(intent_new(1, 100, 5)),
            intent_event(intent_new(1, 100, 8)),
        ]
    );
    assert_eq!(
        adapter.intents.len(),
        2,
        "a refused intent reached the loop"
    );
}

#[test]
fn two_connections_inline_emit_each_update_once_and_in_order() {
    let mut adapter = Fixture::new(false);
    let mut out = Recorded::default();
    let stream = [
        ("q:1:10:100 t:1:7:100", "a"),
        ("q:1:10:100 t:1:7:100", "b"),
        ("q:1:12:102", "b"),
        ("q:1:11:101", "a"),
        ("q:1:12:102 t:1:8:102", "a"),
        ("t:1:8:102 t:1:7:100", "b"),
    ];
    for (bytes, connection) in stream {
        adapter
            .on_payload(&payload(bytes, connection), &mut out)
            .expect("parses");
    }
    assert_eq!(
        out.events,
        vec![
            format!("{:?}", quote(1, 100)),
            format!("{:?}", trade(1, 100, 7)),
            format!("{:?}", quote(1, 102)),
            format!("{:?}", trade(1, 102, 8)),
        ]
    );
    // Every message is still counted, duplicates included: counting is at
    // decode.
    assert_eq!(out.messages, 10);
}

#[test]
fn a_refused_push_is_a_parse_error_and_the_rest_of_the_payload_still_applies() {
    let mut adapter = Fixture::new(false);
    let mut out = Recorded::default();
    let result = adapter.on_payload(&payload("q:1:1:100 l:1:0:0 x:1:2:0 q:2:1:5", "a"), &mut out);
    assert!(
        matches!(result, Err(ParseError::Schema { .. })),
        "{result:?}"
    );
    assert_eq!(
        out.events,
        vec![format!("{:?}", quote(1, 100)), format!("{:?}", quote(2, 5))]
    );
}

#[test]
fn an_order_event_is_refused_at_push_and_never_reaches_on_decoded() {
    // An order event is a delta, and no dedupe rule applies a delta exactly
    // once, in order. So the queue refuses it, and the quote beside it still
    // applies.
    let mut adapter = Fixture::new(false);
    let mut out = Recorded::default();
    let result = adapter.on_payload(&payload("a:1:1:100 q:1:2:100", "a"), &mut out);
    assert_eq!(
        result,
        Err(ParseError::schema(
            "the threaded model carries no order events: an order event is a delta"
        ))
    );
    assert_eq!(adapter.decoded, 1, "only the quote reaches on_decoded");
    assert_eq!(out.events, vec![format!("{:?}", quote(1, 100))]);
}

#[test]
fn perp_stats_are_refused_at_push_and_never_reach_on_decoded() {
    // A polled feed is read inline, and the event borrows its struct, so the
    // queue refuses it. The quote beside it still applies.
    let mut adapter = Fixture::new(false);
    let mut out = Recorded::default();
    let result = adapter.on_payload(&payload("q:1:1:100 p:1:0", "a"), &mut out);
    assert_eq!(
        result,
        Err(ParseError::schema(
            "the threaded model carries no perp-stats: a polled feed is read inline"
        ))
    );
    assert_eq!(adapter.decoded, 1, "only the quote reaches on_decoded");
    assert_eq!(out.events, vec![format!("{:?}", quote(1, 100))]);
}

#[test]
fn a_liquidation_trade_reaches_on_decoded_once_and_whole() {
    // Two connections deliver the same liquidation trade under one key. The
    // pair is one event on the queue, so the copy is dropped whole and the
    // survivor carries its liquidation: the dedupe can never divide the two.
    let mut adapter = Fixture::new(false);
    let mut out = Recorded::default();
    for connection in ["a", "b"] {
        adapter
            .on_payload(&payload("L:1:7:100", connection), &mut out)
            .expect("parses");
    }
    assert_eq!(adapter.decoded, 1, "one event reaches on_decoded");
    assert_eq!(
        out.events,
        vec![format!("{:?}", liquidation_trade(1, 100, 7))]
    );
    assert!(
        out.events[0].contains("liquidation: Some("),
        "the liquidation crossed with its trade"
    );
}

#[test]
fn on_decoded_sees_only_survivors_and_may_suppress_them() {
    let mut adapter = Fixture::new(true);
    let mut out = Recorded::default();
    for bytes in ["q:1:1:100", "q:1:1:100", "q:1:2:100", "q:1:3:101"] {
        adapter
            .on_payload(&payload(bytes, "a"), &mut out)
            .expect("parses");
    }
    // The duplicate never reaches `on_decoded`; the unchanged quote does, and
    // is suppressed there.
    assert_eq!(adapter.decoded, 3);
    assert_eq!(
        out.events,
        vec![
            format!("{:?}", quote(1, 100)),
            format!("{:?}", quote(1, 101))
        ]
    );
}

#[test]
fn the_free_helper_and_inline_agree() {
    let stream = [
        "q:3:1:100 n:3:0:5",
        "q:3:1:100 n:3:0:5",
        "t:3:4:9",
        "t:3:4:9",
    ];

    let mut held = Fixture::new(false);
    let mut by_inline = Recorded::default();
    for bytes in stream {
        held.on_payload(&payload(bytes, "a"), &mut by_inline)
            .expect("parses");
    }

    let mut free = Fixture::new(false);
    let mut decoder = free.decoder(ConnectionId::new("a"), ClaimTable::new());
    let mut dedupe = Dedupe::new();
    let mut by_helper = Recorded::default();
    for bytes in stream {
        threaded::on_payload(
            &mut free,
            &mut *decoder,
            &mut dedupe,
            &payload(bytes, "a"),
            &mut by_helper,
        )
        .expect("parses");
    }
    assert_eq!(by_inline.events, by_helper.events);
    // `Order::None` is forwarded every time.
    assert_eq!(by_helper.events.len(), 4);
}

#[test]
fn the_boundary_types_cross_threads_and_upcast() {
    fn send_sync<T: Send + Sync>() {}
    fn send<T: Send>() {}
    send_sync::<ClaimTable>();
    send::<Box<dyn Decoder>>();
    send::<Decoded>();
    send::<Inline>();
    send::<Box<dyn ThreadedAdapter>>();

    // A threaded adapter is held as one and driven as an inline one.
    let threaded: Arc<std::sync::Mutex<Box<dyn ThreadedAdapter>>> =
        Arc::new(std::sync::Mutex::new(Box::new(Fixture::new(false))));
    let mut held = threaded.lock().expect("uncontended");
    let inline: &mut dyn Adapter = &mut **held;
    let mut out = Recorded::default();
    inline
        .on_payload(&payload("q:1:1:1", "a"), &mut out)
        .expect("parses");
    assert_eq!(out.events.len(), 1);
}

/// A decoder for one counter that restarts: `<instrument>:<counter>`, judged
/// restarted when it falls below half the last counter this connection saw.
struct RestartingDecoder {
    claims: ClaimTable,
    generations: dz_adapter_core::CounterGenerations,
    last: std::collections::HashMap<u32, u64>,
}

impl Decoder for RestartingDecoder {
    fn decode(
        &mut self,
        payload: &Payload<'_>,
        out: &mut dyn DecodedSink,
    ) -> Result<(), ParseError> {
        let text =
            std::str::from_utf8(payload.bytes).map_err(|_| ParseError::malformed("utf-8"))?;
        let mut fields = text.split(':');
        let index = field(&mut fields)? as u32;
        let counter = field(&mut fields)?;
        out.upstream_message("message");
        if self.last.get(&index).is_some_and(|last| counter < last / 2) {
            self.generations.restart(instrument(index));
        }
        self.last.insert(index, counter);
        let key = self
            .generations
            .key(instrument(index), counter)
            .ok_or(ParseError::malformed("counter"))?;
        if !self.claims.claim(instrument(index), key) {
            out.duplicate();
            return Ok(());
        }
        out.push(quote(index, counter as i64), Order::Supersedes(key));
        Ok(())
    }
}

struct Restarting;

impl ThreadedAdapter for Restarting {
    fn decoder(&self, _conn: ConnectionId, claims: ClaimTable) -> Box<dyn Decoder> {
        Box::new(RestartingDecoder {
            claims,
            generations: dz_adapter_core::CounterGenerations::new(),
            last: std::collections::HashMap::new(),
        })
    }
}

impl Adapter for Restarting {
    fn message_types(&self) -> &[&'static str] {
        &["message"]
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

#[test]
fn a_counter_restart_starts_a_generation_and_a_stale_copy_from_the_old_one_is_dropped() {
    let mut adapter = Restarting;
    let mut inline = Inline::new();
    let mut out = Recorded::default();
    // `a` sees the restart; `b` is a slower connection whose copy of 100 from
    // the old counter arrives after it.
    for (bytes, connection) in [
        ("1:99", "b"),
        ("1:100", "a"),
        ("1:101", "a"),
        ("1:1", "a"),
        ("1:2", "a"),
        ("1:100", "b"),
        ("1:101", "b"),
        ("1:1", "b"),
        ("1:3", "a"),
    ] {
        inline
            .on_payload(&mut adapter, &payload(bytes, connection), &mut out)
            .expect("parses");
    }
    assert_eq!(
        out.events,
        [99, 100, 101, 1, 2, 3]
            .iter()
            .map(|counter| format!("{:?}", quote(1, *counter)))
            .collect::<Vec<_>>()
    );
}

#[test]
fn a_generation_key_orders_above_the_old_counter_and_refuses_a_wide_one() {
    let mut generations = dz_adapter_core::CounterGenerations::new();
    let one = instrument(1);
    let old = generations.key(one, 1_000_000).expect("fits");
    generations.restart(one);
    assert_eq!(generations.generation(one), 1);
    assert_eq!(generations.generation(instrument(2)), 0, "per instrument");
    let new = generations.key(one, 1).expect("fits");
    assert!(new > old);
    assert_eq!(
        generations.key(one, 1 << dz_adapter_core::CounterGenerations::COUNTER_BITS),
        None
    );
    // The loop stage orders them the same way.
    let mut dedupe = Dedupe::new();
    assert!(dedupe.admit(one, Order::Supersedes(old)));
    assert!(dedupe.admit(one, Order::Supersedes(new)));
    assert!(!dedupe.admit(one, Order::Supersedes(old)));
}

#[test]
fn a_decoder_a_generation_behind_catches_up_on_its_next_falling_update() {
    // A and B share a claim table. A judges a restart; B, which saw 500,000,
    // never sees the drop to near zero. B's next update is below what it saw,
    // and the slot holds a newer generation: B adopts it and wins.
    use dz_adapter_core::threaded::Claim;
    let claims = ClaimTable::new();
    let one = instrument(1);
    let mut a = dz_adapter_core::CounterGenerations::new();
    let mut b = dz_adapter_core::CounterGenerations::new();
    assert!(matches!(a.claim(&claims, one, 500_000), Claim::Won(_)));
    assert_eq!(b.claim(&claims, one, 500_000), Claim::Lost);
    a.restart(one);
    assert!(matches!(a.claim(&claims, one, 1), Claim::Won(_)));
    assert!(matches!(b.claim(&claims, one, 10_002), Claim::Won(_)));
    assert_eq!(b.generation(one), 1);
    assert!(matches!(b.claim(&claims, one, 600_000), Claim::Won(_)));
}

#[test]
fn a_late_pre_restart_copy_does_not_adopt_a_newer_generation() {
    // B is live and has not yet seen the restart A judged. Its copy of the
    // old counter is rising, not falling: it keeps its generation and loses,
    // and says it lost to a newer one.
    use dz_adapter_core::threaded::Claim;
    let claims = ClaimTable::new();
    let one = instrument(1);
    let mut a = dz_adapter_core::CounterGenerations::new();
    let mut b = dz_adapter_core::CounterGenerations::new();
    assert!(matches!(a.claim(&claims, one, 500_000), Claim::Won(_)));
    assert_eq!(b.claim(&claims, one, 500_000), Claim::Lost);
    a.restart(one);
    assert!(matches!(a.claim(&claims, one, 1), Claim::Won(_)));
    assert_eq!(b.claim(&claims, one, 500_001), Claim::LostToNewerGeneration);
    assert_eq!(b.generation(one), 0, "a late copy promoted its decoder");
    // A's next update still wins: nothing was wedged above it.
    assert!(matches!(a.claim(&claims, one, 2), Claim::Won(_)));
}

/// Each intent's action tag and entry index, in the order emitted.
#[derive(Default)]
struct Entries(Vec<(u64, u16)>);

impl EventSink for Entries {
    fn upstream_message(&mut self, _message_type: &'static str) {}

    fn event(&mut self, event: Event<'_>) {
        if let Event::Intent(Intent {
            action_tag,
            kind: IntentKind::New { entry, .. },
            ..
        }) = event
        {
            self.0.push((action_tag.get(), entry.index()));
        }
    }
}

#[test]
fn the_inline_form_dedupes_the_same_two_connections() {
    // Two connections deliver the same four actions, grouped into payloads
    // differently and interleaved. `Inline` builds both decoders from the
    // adapter's `decoder`, so they share its table: each action is applied
    // once, and the recovery runs once per action.
    let mut adapter = claimed_actions::Actions::new();
    let recoveries = adapter.recoveries();
    let mut out = Entries::default();
    for (bytes, connection) in [
        ("a:1:1000:0:3", "a"),
        ("a:1:1000:0:3 a:2:2000:1:2", "b"),
        ("a:2:2000:1:2", "a"),
        ("a:3:3000:0:1", "b"),
        ("a:3:3000:0:1 a:4:3500:1:4", "a"),
        ("a:4:3500:1:4", "b"),
    ] {
        adapter
            .on_payload(&payload(bytes, connection), &mut out)
            .expect("parses");
    }
    assert_eq!(
        out.0,
        [
            (1, 0),
            (1, 1),
            (1, 2),
            (2, 0),
            (2, 1),
            (3, 0),
            (4, 0),
            (4, 1),
            (4, 2),
            (4, 3)
        ]
    );
    assert_eq!(recoveries.load(Ordering::SeqCst), 4);
}

#[test]
fn the_claim_window_evicts_by_stated_time_and_keeps_its_storage() {
    use claimed_actions::{Claims, WINDOW_NS};
    let mut claims = Claims::default();
    for id in 0..100 {
        assert!(claims.claim(id, 1_000 + id as u64));
    }
    assert!(!claims.claim(7, 2_000), "a copy inside the window");
    let capacity = claims.capacity();
    // A claim a whole window later on the venue's clock: every earlier claim
    // is forgotten, the storage is kept, and an action stated again after
    // the window is new.
    assert!(claims.claim(1_000, 1_100 + WINDOW_NS));
    assert_eq!(claims.len(), 1);
    assert!(
        claims.capacity() >= capacity,
        "the table gave its storage back"
    );
    assert!(claims.claim(7, 1_200 + WINDOW_NS));
}

/// A venue whose decoder writes each row into a store of one slot and pushes
/// that slot's index, and whose `on_record` reads the slot back: the
/// smallest store a venue can keep under `Inline`, which applies each record
/// before the decoder writes the next. Payloads are space-separated row
/// numbers.
struct OneSlot {
    inline: Option<Inline>,
    slot: Arc<AtomicU64>,
    /// Each row `on_record` read: its connection, its payload's stamp and
    /// the row the slot held.
    read: Vec<(ConnectionId, u64, u64)>,
}

impl OneSlot {
    fn new() -> Self {
        Self {
            inline: None,
            slot: Arc::new(AtomicU64::new(u64::MAX)),
            read: Vec::new(),
        }
    }

    fn rows(&self) -> Vec<u64> {
        self.read.iter().map(|(_, _, row)| *row).collect()
    }
}

struct OneSlotDecoder {
    slot: Arc<AtomicU64>,
}

impl Decoder for OneSlotDecoder {
    fn decode(
        &mut self,
        payload: &Payload<'_>,
        out: &mut dyn DecodedSink,
    ) -> Result<(), ParseError> {
        let text =
            std::str::from_utf8(payload.bytes).map_err(|_| ParseError::malformed("utf-8"))?;
        for row in text.split(' ') {
            let row = row.parse().map_err(|_| ParseError::malformed("row"))?;
            self.slot.store(row, Ordering::Relaxed);
            out.push_record(Record(0))?;
        }
        Ok(())
    }
}

impl ThreadedAdapter for OneSlot {
    fn decoder(&self, _conn: ConnectionId, _claims: ClaimTable) -> Box<dyn Decoder> {
        Box::new(OneSlotDecoder {
            slot: Arc::clone(&self.slot),
        })
    }

    fn on_record(&mut self, decoded: &DecodedRecord, _out: &mut dyn EventSink) {
        assert_eq!(decoded.record, Record(0), "the store has one slot");
        self.read.push((
            decoded.connection,
            decoded.recv_ts_ns,
            self.slot.load(Ordering::Relaxed),
        ));
    }
}

impl Adapter for OneSlot {
    fn message_types(&self) -> &[&'static str] {
        &[]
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

#[test]
fn the_inline_helper_applies_each_record_before_the_decoder_writes_the_next() {
    // One slot, so a record applied any later than its push reads the row
    // written after it. Inline applies it in place: every row is read, in
    // push order, with its payload's connection and stamp.
    let mut adapter = OneSlot::new();
    let mut out = Recorded::default();
    for (bytes, recv_ts_ns) in [("1 2", 10), ("3", 11), ("4 5 6", 12)] {
        adapter
            .on_payload(&payload_at(bytes, "a", recv_ts_ns), &mut out)
            .expect("parses");
    }
    let a = ConnectionId::new("a");
    assert_eq!(
        adapter.read,
        [
            (a, 10, 1),
            (a, 10, 2),
            (a, 11, 3),
            (a, 12, 4),
            (a, 12, 5),
            (a, 12, 6)
        ]
    );
    assert!(out.events.is_empty(), "`on_record` here emits nothing");
}

#[test]
fn the_inline_helper_refuses_a_record_past_the_per_payload_cap() {
    // One more than the cap in one payload. The first `RECORDS_PER_PAYLOAD`
    // are applied, the next is refused and never reaches `on_record`, and
    // the payload is a schema parse error. The next payload is unaffected.
    let mut adapter = OneSlot::new();
    let mut out = Recorded::default();
    let rows: Vec<String> = (0..=RECORDS_PER_PAYLOAD as u64)
        .map(|row| row.to_string())
        .collect();
    let result = adapter.on_payload(&payload(&rows.join(" "), "a"), &mut out);
    assert!(
        matches!(result, Err(ParseError::Schema { .. })),
        "{result:?}"
    );
    assert_eq!(
        adapter.rows(),
        (0..RECORDS_PER_PAYLOAD as u64).collect::<Vec<_>>()
    );
    adapter
        .on_payload(&payload("1000", "a"), &mut out)
        .expect("a payload under the cap parses");
    assert_eq!(adapter.rows().last(), Some(&1000));
}
