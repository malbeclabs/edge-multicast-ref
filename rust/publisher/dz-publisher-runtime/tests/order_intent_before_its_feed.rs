//! An order intent on a publisher with no order-intent feed.
//!
//! No shard carries order-intent, so an intent has nowhere to go: it is
//! counted unroutable, as every event no enabled feed carries is, and nothing
//! reaches any feed. `tests/order_intent.rs` holds where it goes once a shard
//! carries the feed.

mod harness;

use core::num::NonZeroU64;

use dz_adapter_core::{
    ActionEntry, ActionTag, CancelSchedule, Event, Grouping, Intent, IntentKind, OrderTerms,
    OrderType, Scalar, Side, TimeInForce,
};
use harness::{harness_with_orders, Arrive as _, FakeAdapter};

/// **The revert:** drop the intent without counting it, `_ => {}`. Nothing
/// reaches a wire either way, so only the count tells the two apart.
#[test]
fn an_intent_is_unroutable_until_the_order_intent_feed_exists() {
    let mut h = harness_with_orders();
    let mut adapter = FakeAdapter::new(&["A-B"]);
    h.publisher.poll_listings(&mut adapter);
    let instrument = adapter.handles()[0];
    let sent_on_each = |h: &harness::Harness| {
        let tob = h.tob.as_ref().expect("a top-of-book feed");
        let mbo = h.mbo.as_ref().expect("a market-by-order feed");
        (tob.mktdata.type_ids(), mbo.mktdata.type_ids())
    };
    let sent = sent_on_each(&h);

    let new = Intent {
        source_ts_ns: 1,
        action_tag: ActionTag::Primary(7),
        nonce: 2,
        signer: None,
        vault: None,
        kind: IntentKind::New {
            instrument,
            entry: ActionEntry::SINGLE,
            terms: OrderTerms {
                side: Some(Side::Bid),
                order_type: OrderType::Limit {
                    px: Scalar::text("100.25"),
                },
                tif: TimeInForce::Gtc,
                grouping: Grouping::NotApplicable,
                reduce_only: false,
                qty: Scalar::text("1"),
            },
            client_order_id: None,
        },
    };
    let account_wide = Intent {
        kind: IntentKind::ScheduleCancel {
            schedule: CancelSchedule::Set {
                fires_at_ms: NonZeroU64::new(1_700_000_060_000).expect("not zero"),
            },
        },
        ..new
    };
    h.publisher.arrive(Event::Intent(&new));
    h.publisher.arrive(Event::Intent(&account_wide));

    assert_eq!(h.publisher.unroutable(), 2);
    assert_eq!(sent_on_each(&h), sent, "an intent reached a feed");
}
