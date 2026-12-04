//! The batch boundary: channel-wide, on every shard's depth feed.
//!
//! `EventSink::batch_boundary` names no shard and no instrument. It closes
//! everything the adapter emitted since its last one, so it goes on every
//! shard's depth feed, market-by-price or market-by-order, and never on
//! top-of-book, which does not carry `0x13`. A stated ID is truncated to its
//! low 32 bits; with none stated, each channel numbers its own.

mod harness;

use dz_adapter_core::EventSink;
use dz_edge_core::BatchBoundary;
use harness::{harness, harness_mixed_depth, order_add, order_feed, FakeAdapter, Recorder};

const TYPE_ORDER_ADD: u8 = 0x10;
const TYPE_BATCH_BOUNDARY: u8 = 0x13;

/// Every `(Batch ID, Batch Time)` a recorder holds, in order.
fn boundaries(recorder: &Recorder) -> Vec<(u32, u64)> {
    recorder
        .messages()
        .into_iter()
        .filter(|(type_id, _)| *type_id == TYPE_BATCH_BOUNDARY)
        .map(|(_, bytes)| {
            let boundary = BatchBoundary::decode(&bytes).expect("composed");
            (boundary.batch_id, boundary.batch_time_ns)
        })
        .collect()
}

/// The two depth feeds' mktdata recorders of the mixed harness:
/// market-by-price on the first shard, market-by-order on the second.
fn depth_mktdata(h: &harness::Harness) -> [&Recorder; 2] {
    [
        &h.shards[0].mbp.as_ref().expect("market-by-price").mktdata,
        &h.shards[1].mbo.as_ref().expect("market-by-order").mktdata,
    ]
}

/// One stated boundary reaches both depth feeds, market-by-price and
/// market-by-order, with the ID's low 32 bits and the venue's time, and
/// neither top-of-book feed.
///
/// **The revert:** send only on `DepthPipeline::MarketByOrder`. The
/// market-by-price feed holds none.
#[test]
fn a_batch_boundary_goes_on_every_depth_feed_and_never_on_top_of_book() {
    let mut h = harness_mixed_depth();

    h.publisher.batch_boundary(Some((1 << 32) + 5), 9);

    for recorder in depth_mktdata(&h) {
        assert_eq!(boundaries(recorder), [(5, 9)]);
    }
    for shard in &h.shards {
        let tob = shard.tob.as_ref().expect("top-of-book on every shard");
        assert!(
            !tob.mktdata.type_ids().contains(&TYPE_BATCH_BOUNDARY),
            "top-of-book does not carry a batch boundary"
        );
    }
    assert_eq!(h.publisher.unroutable(), 0);
}

/// Boundaries the venue does not number are numbered per channel: three
/// give 1, 2, 3 on each depth channel.
///
/// **The revert:** one counter on the publisher shared by the channels. They
/// read 1, 3, 5 and 2, 4, 6.
#[test]
fn a_venue_that_numbers_no_batch_gets_a_rising_id_on_each_channel() {
    let mut h = harness_mixed_depth();

    for ts in [10, 20, 30] {
        h.publisher.batch_boundary(None, ts);
    }

    for recorder in depth_mktdata(&h) {
        assert_eq!(boundaries(recorder), [(1, 10), (2, 20), (3, 30)]);
    }
}

/// A stated ID goes out as stated and does not move the channel's own
/// count: `None`, `Some(100)`, `None` give 1, 100, 2.
///
/// **The revert:** move the counter on a stated ID too. The third reads 3.
#[test]
fn a_stated_id_does_not_move_the_counter() {
    let mut h = harness_mixed_depth();

    h.publisher.batch_boundary(None, 1);
    h.publisher.batch_boundary(Some(100), 2);
    h.publisher.batch_boundary(None, 3);

    for recorder in depth_mktdata(&h) {
        assert_eq!(boundaries(recorder), [(1, 1), (100, 2), (2, 3)]);
    }
}

/// The boundary sends its shard's open datagram at once, with no tick and
/// no drain, the boundary its last message.
///
/// **The revert:** drop the flush. Nothing leaves until the tick.
#[test]
fn a_batch_boundary_flushes_its_shards_live_datagrams() {
    let mut h = harness(order_feed());
    let mut adapter = FakeAdapter::new(&["A-B"]);
    h.publisher.poll_listings(&mut adapter);
    let instrument = adapter.handles()[0];

    h.publisher.event(order_add(instrument, 101, 1));
    assert_eq!(h.mktdata().len(), 0, "the add is packed, not sent");
    h.publisher.batch_boundary(Some(7), 1);

    assert_eq!(
        h.mktdata().datagram_type_ids(),
        [vec![TYPE_ORDER_ADD, TYPE_BATCH_BOUNDARY]]
    );
}

/// A process with no depth feed has nowhere to put a boundary, and counts it.
#[test]
fn a_batch_boundary_with_no_depth_feed_is_unroutable() {
    let mut h = harness(harness::feed());

    h.publisher.batch_boundary(Some(7), 1);

    assert_eq!(h.publisher.unroutable(), 1);
    assert!(!h.mktdata().type_ids().contains(&TYPE_BATCH_BOUNDARY));
}
