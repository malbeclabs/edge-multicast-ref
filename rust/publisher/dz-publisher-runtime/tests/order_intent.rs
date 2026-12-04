//! Order-intent as a runtime feed: packing, routing, refusals, the cadences,
//! the teardown and a restart (design, Part 2).
//!
//! The feed carries intent and no book, so there is nothing to recover and no
//! snapshot. What a subscriber can hold the publisher to is on the wire: each
//! intent once, on its shard's channel, in the order the adapter emitted it,
//! packed up to the MTU, with the definitions paced over the cycle and no
//! `EndOfSession`.

mod harness;

use std::time::Duration;

use dz_adapter_core::{Event, EventSink};
use dz_edge_core::Datagram;
use dz_edge_order_intent::{OrderNew, ScheduleCancel, MAGIC_ORDER_INTENT, NO_INSTRUMENT};
use dz_publisher_refdata::Clock as _;
use dz_publisher_runtime::MAX_LIVE_HOLD;
use harness::{FakeAdapter, Harness, Recorder};

/// A publisher whose only feed is order-intent, with one instrument listed.
fn intent_only() -> (Harness, dz_adapter_core::InstrumentRef) {
    let mut h = harness::harness(harness::order_intent_feed());
    let mut adapter = FakeAdapter::new(&["A-B"]);
    h.publisher.poll_listings(&mut adapter);
    let instrument = adapter.handles()[0];
    (h, instrument)
}

fn intent_mktdata(h: &Harness) -> &Recorder {
    &h.intent.as_ref().expect("an order-intent feed").mktdata
}

/// The message count of each datagram, in order.
fn counts(recorder: &Recorder) -> Vec<u8> {
    recorder
        .datagrams()
        .iter()
        .map(|datagram| {
            Datagram::decode(datagram, MAGIC_ORDER_INTENT)
                .expect("composed")
                .header()
                .msg_count
        })
        .collect()
}

/// Every `OrderNew`'s `Action Tag`, in wire order.
fn order_new_tags(recorder: &Recorder) -> Vec<u64> {
    recorder
        .messages()
        .into_iter()
        .filter(|(type_id, _)| *type_id == 0x30)
        .map(|(_, bytes)| OrderNew::decode(&bytes).expect("decodes").action_tag)
        .collect()
}

fn rendered(exposition: &str, prefix: &str) -> f64 {
    exposition
        .lines()
        .filter(|line| line.starts_with(prefix))
        .filter_map(|line| line.rsplit(' ').next()?.parse::<f64>().ok())
        .sum()
}

// ---------------------------------------------------------------------------
// The send path and live packing
// ---------------------------------------------------------------------------

/// Twenty intents from one payload pack nine to a datagram, the most 1,208
/// bytes hold of 124-byte `OrderNew`s. The MTU sends each full datagram as the
/// next intent arrives; the last two wait for the input to drain. All twenty
/// leave in the order the adapter emitted them.
///
/// **The revert:** leave `OrderIntent` out of `packs_live`. Twenty datagrams
/// of one leave before the drain.
#[test]
fn intents_pack_up_to_the_mtu_and_leave_when_the_input_drains() {
    let (mut h, instrument) = intent_only();

    for tag in 0..20 {
        let intent = harness::order_new(instrument, 1_000 + tag, tag);
        h.publisher.event(Event::Intent(&intent));
    }
    assert_eq!(
        counts(intent_mktdata(&h)),
        [9, 9],
        "only full datagrams leave before the drain"
    );

    h.publisher.drained();
    assert_eq!(counts(intent_mktdata(&h)), [9, 9, 2]);
    assert_eq!(
        order_new_tags(intent_mktdata(&h)),
        (0..20).collect::<Vec<_>>()
    );
}

/// A packed intent datagram leaves once its first intent has waited
/// `MAX_LIVE_HOLD`, at the next payload, with no drain and no tick: an
/// intent seen late is worth less than one seen at all.
///
/// **The revert:** skip the order-intent pipeline in `flush_expired_live`.
/// Nothing leaves at the hold.
#[test]
fn a_held_intent_datagram_leaves_after_max_live_hold() {
    let (mut h, instrument) = intent_only();

    let intent = harness::order_new(instrument, 1_000, 1);
    h.publisher.event(Event::Intent(&intent));
    h.clock.advance(MAX_LIVE_HOLD / 2);
    h.publisher.payload_scope(Some(h.clock.unix_ns()));
    h.publisher.payload_scope(None);
    assert_eq!(intent_mktdata(&h).len(), 0, "inside the hold");

    h.clock.advance(MAX_LIVE_HOLD / 2);
    h.publisher.payload_scope(Some(h.clock.unix_ns()));
    h.publisher.payload_scope(None);
    assert_eq!(counts(intent_mktdata(&h)), [1], "at the hold");
}

/// `recv_to_send` for a packed intent is measured when its datagram leaves,
/// not when it is packed: the 7 ms it waited for the drain is latency a
/// subscriber saw.
///
/// **The revert:** skip the order-intent pipeline in `settle_live`. Nothing is
/// observed.
#[test]
fn a_packed_intent_is_measured_when_its_datagram_leaves() {
    let (mut h, instrument) = intent_only();

    h.publisher.payload_scope(Some(h.clock.unix_ns()));
    let intent = harness::order_new(instrument, 1_000, 1);
    h.publisher.event(Event::Intent(&intent));
    h.publisher.payload_scope(None);
    h.clock.advance(Duration::from_millis(7));
    h.publisher.drained();

    let exposition = h.metrics.render();
    assert_eq!(
        rendered(
            &exposition,
            "dz_publisher_recv_to_send_latency_seconds_count{event_kind=\"book_update\""
        ),
        1.0
    );
    let sum = rendered(&exposition, "dz_publisher_recv_to_send_latency_seconds_sum");
    assert!(
        (sum - 0.007).abs() < 1e-9,
        "measured {sum}s, not the 7ms to the flush"
    );
}

// ---------------------------------------------------------------------------
// Routing, refusals and `event_kind`
// ---------------------------------------------------------------------------

/// One account-wide `ScheduleCancel` leaves on every shard's order-intent
/// feed, each copy stating its own shard's `Source ID` and `Instrument ID`
/// `0xFFFFFFFF`. Its scope is the account, so each channel's subscribers must
/// see the switch set, and each copy is one engine's observation.
///
/// **The revert:** lower the account-wide intent once, with the first shard's
/// `Source ID`, and send that value on every shard. The second shard's copy
/// carries 32768.
#[test]
fn an_account_wide_intent_leaves_on_every_shard_with_that_shards_source_id() {
    let mut h = harness::harness_of(&harness::two_intent_shard_feeds());

    let intent = harness::schedule_cancel(1_000, 1_700_000_060_000);
    h.publisher.event(Event::Intent(&intent));
    h.publisher.drained();

    let copies: Vec<(u16, u32, u16, u16)> = h
        .shards
        .iter()
        .map(|shard| {
            let messages = shard.intent.as_ref().expect("intent").mktdata.messages();
            assert_eq!(messages.len(), 1, "one copy per shard");
            let (type_id, bytes) = &messages[0];
            assert_eq!(*type_id, 0x34);
            let message = ScheduleCancel::decode(bytes).expect("decodes");
            (
                message.source_id,
                message.instrument_id,
                message.batch_index,
                message.batch_count,
            )
        })
        .collect();
    assert_eq!(
        copies,
        [
            (harness::ENGINE_A_SOURCE_ID, NO_INSTRUMENT, 0, 1),
            (harness::ENGINE_B_SOURCE_ID, NO_INSTRUMENT, 0, 1),
        ]
    );
    assert_eq!(h.publisher.unroutable(), 0);
}

/// An intent that names an instrument leaves on that instrument's shard and
/// no other, as a quote does.
///
/// **The revert:** send it on every shard. The other shard's channel carries
/// it too.
#[test]
fn an_instruments_intent_leaves_only_on_its_own_shard() {
    let mut h = harness::harness_of(&harness::two_intent_shard_feeds());
    let mut adapter =
        FakeAdapter::on_shards(&[("A-B", harness::SHARD_A), ("C-D", harness::SHARD_B)]);
    h.publisher.poll_listings(&mut adapter);
    let on_b = adapter.handles()[1];

    let intent = harness::order_new(on_b, 1_000, 7);
    h.publisher.event(Event::Intent(&intent));
    h.publisher.drained();

    let shard_a = &h.shards[0].intent.as_ref().expect("intent").mktdata;
    let shard_b = &h.shards[1].intent.as_ref().expect("intent").mktdata;
    assert_eq!(order_new_tags(shard_a), Vec::<u64>::new());
    assert_eq!(order_new_tags(shard_b), [7]);
    let bytes = &shard_b.messages()[0].1;
    assert_eq!(
        OrderNew::decode(bytes).expect("decodes").source_id,
        harness::ENGINE_B_SOURCE_ID
    );
}

/// An intent on a publisher with no order-intent feed is counted unroutable
/// and never lowered, so a price the instrument cannot state is not refused:
/// the refusal would name a definition for a feed this process does not send.
///
/// **The revert:** lower before the routing check. The price is refused and
/// counted.
#[test]
fn an_intent_with_no_order_intent_feed_is_unroutable_and_not_lowered() {
    let mut h = harness::harness(harness::feed());
    let mut adapter = FakeAdapter::new(&["A-B"]);
    h.publisher.poll_listings(&mut adapter);
    let instrument = adapter.handles()[0];

    let intent = harness::order_new_at(instrument, 1_000, 1, "100.251");
    h.publisher.event(Event::Intent(&intent));
    let account_wide = harness::schedule_cancel(1_000, 1_700_000_060_000);
    h.publisher.event(Event::Intent(&account_wide));
    h.publisher.drained();

    assert_eq!(h.publisher.unroutable(), 2);
    assert_eq!(h.publisher.refusals().total(), 0);
    assert_eq!(h.mktdata().len(), 0);
}

/// An intent whose price the instrument's exponent cannot state is refused by
/// reason, counted once, and sends nothing. The entry it would have been
/// leaves a gap in its action's indexes, which the wire reads as withheld.
///
/// **The revert:** drop the `Refusals::record` call. Nothing is counted.
#[test]
fn a_refused_intent_is_counted_by_reason_and_sends_nothing() {
    let (mut h, instrument) = intent_only();

    let intent = harness::order_new_at(instrument, 1_000, 1, "100.251");
    h.publisher.event(Event::Intent(&intent));
    h.publisher.drained();

    assert_eq!(h.publisher.refusals().too_precise, 1);
    assert_eq!(h.publisher.refusals().total(), 1);
    assert_eq!(intent_mktdata(&h).len(), 0);
    assert_eq!(
        rendered(
            &h.metrics.render(),
            "dz_publisher_lowering_refusals_total{reason=\"too_precise\""
        ),
        1.0
    );
}
