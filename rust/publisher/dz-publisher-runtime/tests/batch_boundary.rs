//! The batch boundary: channel-wide, on every shard's depth feed.
//!
//! `EventSink::batch_boundary` names no shard and no instrument. It closes
//! everything the adapter emitted since its last one, so it goes on every
//! shard's depth feed, market-by-price or market-by-order, and never on
//! top-of-book, which does not carry `0x13`. Each channel keeps its `Batch ID`
//! rising within its era until `u32::MAX`: a stated ID goes out as its low 32
//! bits while they rise, and every other boundary gets the channel's last ID
//! plus one. Past `u32::MAX` the last plus one wraps to 0.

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
/// market-by-order, with the stated ID and the venue's time, and neither
/// top-of-book feed.
///
/// **The revert:** send only on `DepthPipeline::MarketByOrder`. The
/// market-by-price feed holds none.
#[test]
fn a_batch_boundary_goes_on_every_depth_feed_and_never_on_top_of_book() {
    let mut h = harness_mixed_depth();

    h.publisher.batch_boundary(Some(5), 9);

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

/// The counter moves above a stated ID, so a mix of the two forms still
/// rises: `None`, `Some(100)`, `None` give 1, 100, 101, and nothing is
/// replaced.
///
/// **The revert:** leave the counter where it was on a stated ID. The third
/// reads 2, below the 100 before it.
#[test]
fn the_counter_moves_above_a_stated_id() {
    let mut h = harness_mixed_depth();

    h.publisher.batch_boundary(None, 1);
    h.publisher.batch_boundary(Some(100), 2);
    h.publisher.batch_boundary(None, 3);

    for recorder in depth_mktdata(&h) {
        assert_eq!(boundaries(recorder), [(1, 1), (100, 2), (101, 3)]);
    }
    assert_eq!(h.publisher.batch_ids_replaced(), 0);
}

/// A stated ID that does not rise above the last one sent goes out as the
/// last plus one, and is counted once per boundary however many channels
/// replaced it: `Some(100)`, `Some(50)`, `Some(101)` give 100, 101, 102, the
/// repeated 101 replaced too. A boundary is never dropped.
///
/// **The revert:** accept a stated ID equal to the last. The third reads
/// 101 again, and one replacement is counted, not two.
#[test]
fn a_stated_id_that_does_not_rise_goes_out_as_the_last_plus_one() {
    let mut h = harness_mixed_depth();

    h.publisher.batch_boundary(Some(100), 1);
    h.publisher.batch_boundary(Some(50), 2);
    h.publisher.batch_boundary(Some(101), 3);

    for recorder in depth_mktdata(&h) {
        assert_eq!(boundaries(recorder), [(100, 1), (101, 2), (102, 3)]);
    }
    assert_eq!(
        h.publisher.batch_ids_replaced(),
        2,
        "once per boundary, not once per channel"
    );
}

/// A block number past `u32::MAX` goes out as its low 32 bits while they
/// rise, as the wire's `Batch ID` row asks: `2^32 + 5` gives 5 and
/// `2^32 + 100` gives 100. Then `2^33 + 3` reads 3, which would fall, so it
/// goes out as the last plus one, 101, and is counted. That keeps the series
/// rising only because 100 is below `u32::MAX`; the next test covers a wrap
/// from `u32::MAX`.
///
/// **The revert:** refuse a stated ID past 32 bits with `u32::try_from`.
/// The three read 1, 2 and 3, and all three are counted.
#[test]
fn a_block_number_past_32_bits_goes_out_as_its_low_bits_while_they_rise() {
    let mut h = harness_mixed_depth();

    h.publisher.batch_boundary(Some((1 << 32) + 5), 1);
    h.publisher.batch_boundary(Some((1 << 32) + 100), 2);
    h.publisher.batch_boundary(Some((2 << 32) + 3), 3);

    for recorder in depth_mktdata(&h) {
        assert_eq!(boundaries(recorder), [(5, 1), (100, 2), (101, 3)]);
    }
    assert_eq!(h.publisher.batch_ids_replaced(), 1);
}

/// Past `u32::MAX` the series falls once. Block numbers that run on through
/// `2^33` read `u32::MAX` and then 0, which does not rise, so it is replaced
/// by the last plus one. That wraps to 0, the value truncation gives, and is
/// still counted. The wire asks for the block number truncated to 32 bits,
/// so this is a wrap it sanctions; the design's open question 11 asks what
/// "monotonically increasing" means there. A `None` after it takes 1.
///
/// **The revert:** `saturating_add` for `wrapping_add` in
/// `FeedPipeline::take_batch_id`. The wrap and the `None` after it both
/// repeat `u32::MAX`.
#[test]
fn a_block_number_whose_low_bits_wrap_from_u32_max_goes_out_as_0() {
    let mut h = harness_mixed_depth();

    h.publisher.batch_boundary(Some(0x1_FFFF_FFFF), 1);
    h.publisher.batch_boundary(Some(0x2_0000_0000), 2);
    h.publisher.batch_boundary(None, 3);

    for recorder in depth_mktdata(&h) {
        assert_eq!(boundaries(recorder), [(u32::MAX, 1), (0, 2), (1, 3)]);
    }
    assert_eq!(h.publisher.batch_ids_replaced(), 1);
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
