use dz_edge_core::{AppMessage, PortRole, DATAGRAM_HEADER_SIZE, MAX_DATAGRAM_SIZE};
use dz_publisher_metrics::{
    messages_per_datagram_buckets, PublisherMetrics, PublisherMetricsConfig,
    CANCELS_BY_CLIENT_ID_PER_DATAGRAM, INGRESS_BATCH_SIZE_BUCKETS, INTENT_CANCELS_PER_DATAGRAM,
    LATENCY_BUCKETS, ORDER_CANCELS_PER_DATAGRAM, ORDER_EXECUTES_PER_DATAGRAM,
    ORDER_MODIFIES_PER_DATAGRAM, ORDER_NEWS_PER_DATAGRAM, ORDER_REDUCES_PER_DATAGRAM,
    PERP_STATS_PER_DATAGRAM, QUOTES_PER_DATAGRAM, SNAPSHOT_ORDERS_PER_DATAGRAM,
    TICK_LATENESS_BUCKETS, TRADES_PER_DATAGRAM,
};

#[test]
fn latency_buckets_start_at_or_below_one_microsecond() {
    let first = *LATENCY_BUCKETS
        .first()
        .expect("bucket set must not be empty");
    assert!(
        first <= 0.000_001,
        "first bucket {first} must be at or below 1 microsecond, \
         or a sub-millisecond observation lands in the first bucket"
    );
}

#[test]
fn latency_buckets_are_strictly_increasing() {
    for pair in LATENCY_BUCKETS.windows(2) {
        assert!(
            pair[0] < pair[1],
            "buckets must be strictly increasing: {} then {}",
            pair[0],
            pair[1]
        );
    }
}

#[test]
fn the_batch_size_buckets_end_at_the_largest_batch() {
    // The threaded runtime drains at most 32 events per batch, so a bucket
    // above it would never be reached and the top one is where a loop that
    // has fallen behind shows.
    assert_eq!(INGRESS_BATCH_SIZE_BUCKETS.last(), Some(&32.0));
    for pair in INGRESS_BATCH_SIZE_BUCKETS.windows(2) {
        assert!(pair[0] < pair[1]);
    }
}

#[test]
fn a_full_datagram_of_either_kind_has_a_bucket_of_its_own() {
    // The capacities are the codec's, re-derived here from its sizes.
    let room = MAX_DATAGRAM_SIZE - DATAGRAM_HEADER_SIZE;
    assert_eq!(
        QUOTES_PER_DATAGRAM,
        room / <dz_edge_tob::Quote as AppMessage>::SIZE
    );
    assert_eq!(
        TRADES_PER_DATAGRAM,
        room / <dz_edge_tob::Trade as AppMessage>::SIZE
    );
    let buckets = messages_per_datagram_buckets();
    for capacity in [QUOTES_PER_DATAGRAM, TRADES_PER_DATAGRAM] {
        for bound in [capacity - 1, capacity] {
            assert!(buckets.contains(&(bound as f64)), "{bound} in {buckets:?}");
        }
    }
    for low in [1.0, 2.0, 4.0, 8.0, 12.0, 16.0] {
        assert!(buckets.contains(&low));
    }
    for pair in buckets.windows(2) {
        assert!(pair[0] < pair[1], "sorted and deduplicated: {buckets:?}");
    }
}

/// A full datagram of order-snapshot orders, and one of order cancels, each
/// has a bound and one below it, so a full one can be told from a nearly full
/// one as for quotes and trades.
///
/// The capacities are the codec's, re-derived here from its sizes, and also
/// the numbers the design states (Part 3, 3.3 and 3.9): 27 orders of 44 bytes
/// and 37 cancels of 32 in 1,208 bytes. A size change in the codec fails the
/// second check. A capacity written as a number in place of its derivation
/// fails the first, once the codec size moves.
///
/// An order execute fills a datagram at 21, one above the quotes' 20, so it
/// has its bound too. An order add fills one at 23, the trades' bound.
///
/// An order reduction of 40 bytes fills one at 30, which no other capacity
/// lands on, so 29 and 30 are bounds of its own.
///
/// **The revert:** state `SNAPSHOT_ORDERS_PER_DATAGRAM` as 27 and set
/// `SnapshotOrder::SIZE` to 45. The derivation gives 26, and the constant
/// stays at 27.
#[test]
fn a_full_datagram_of_snapshot_orders_has_a_bound_of_its_own() {
    let room = MAX_DATAGRAM_SIZE - DATAGRAM_HEADER_SIZE;
    assert_eq!(
        SNAPSHOT_ORDERS_PER_DATAGRAM,
        room / <dz_edge_mbo::SnapshotOrder as AppMessage>::SIZE
    );
    assert_eq!(
        ORDER_CANCELS_PER_DATAGRAM,
        room / <dz_edge_mbo::OrderCancel as AppMessage>::SIZE
    );
    assert_eq!(
        ORDER_EXECUTES_PER_DATAGRAM,
        room / <dz_edge_mbo::OrderExecute as AppMessage>::SIZE
    );
    assert_eq!(
        TRADES_PER_DATAGRAM,
        room / <dz_edge_mbo::OrderAdd as AppMessage>::SIZE,
        "an order add is bounded by the trades' capacity"
    );
    assert_eq!(
        ORDER_REDUCES_PER_DATAGRAM,
        room / <dz_edge_mbo::OrderReduce as AppMessage>::SIZE
    );
    assert_eq!(ORDER_REDUCES_PER_DATAGRAM, 30, "1,208 bytes over 40");

    let buckets = messages_per_datagram_buckets();
    for bound in [26.0, 27.0, 29.0, 30.0, 36.0, 37.0, 20.0, 21.0, 22.0, 23.0] {
        assert!(buckets.contains(&bound), "{bound} in {buckets:?}");
    }
    for pair in buckets.windows(2) {
        assert!(pair[0] < pair[1], "sorted and deduplicated: {buckets:?}");
    }
}

/// A full datagram of each order-intent message has a bound and one below it,
/// so a full one can be told from a nearly full one.
///
/// The capacities are the codec's, re-derived here from its sizes, and also
/// the spec's table the design cites (Part 2, Decision 15): 9 order news of
/// 124 bytes, 8 modifies of 148, 12 cancels by client ID of 96, and 13 cancels
/// or schedule cancels of 88, in 1,208 bytes. 8 and 12 were already bounds;
/// 7, 9, 11 and 13 are new.
///
/// **The revert:** state `ORDER_NEWS_PER_DATAGRAM` as 9 and set
/// `OrderNew::SIZE` to 148. The derivation gives 8, and the constant stays
/// at 9.
#[test]
fn a_full_datagram_of_each_intent_has_a_bound_of_its_own() {
    use dz_edge_order_intent::{
        OrderCancel, OrderCancelByClientId, OrderModify, OrderNew, ScheduleCancel,
    };
    let room = MAX_DATAGRAM_SIZE - DATAGRAM_HEADER_SIZE;
    assert_eq!(
        ORDER_NEWS_PER_DATAGRAM,
        room / <OrderNew as AppMessage>::SIZE
    );
    assert_eq!(
        ORDER_MODIFIES_PER_DATAGRAM,
        room / <OrderModify as AppMessage>::SIZE
    );
    assert_eq!(
        CANCELS_BY_CLIENT_ID_PER_DATAGRAM,
        room / <OrderCancelByClientId as AppMessage>::SIZE
    );
    assert_eq!(
        INTENT_CANCELS_PER_DATAGRAM,
        room / <OrderCancel as AppMessage>::SIZE
    );
    assert_eq!(
        INTENT_CANCELS_PER_DATAGRAM,
        room / <ScheduleCancel as AppMessage>::SIZE,
        "a schedule cancel is bounded by the cancels' capacity"
    );
    assert_eq!(
        [
            ORDER_MODIFIES_PER_DATAGRAM,
            ORDER_NEWS_PER_DATAGRAM,
            CANCELS_BY_CLIENT_ID_PER_DATAGRAM,
            INTENT_CANCELS_PER_DATAGRAM,
        ],
        [8, 9, 12, 13],
        "the spec's capacities"
    );

    let buckets = messages_per_datagram_buckets();
    for bound in [7.0, 8.0, 9.0, 11.0, 12.0, 13.0] {
        assert!(buckets.contains(&bound), "{bound} in {buckets:?}");
    }
    for pair in buckets.windows(2) {
        assert!(pair[0] < pair[1], "sorted and deduplicated: {buckets:?}");
    }
}

/// A full datagram of perp-stats has its bound and one below it, and they are
/// order-intent's: a `PerpStats` and an `OrderNew` are both 124 bytes, 9 to a
/// datagram (`perp-stats/spec.md`, "Cadence"). The ladder holds each once.
///
/// **The revert:** state `PERP_STATS_PER_DATAGRAM` as 9 and set
/// `PerpStats::SIZE` to 140. The derivation gives 8, and the constant stays
/// at 9.
#[test]
fn a_full_datagram_of_perp_stats_has_a_bound_of_its_own() {
    use dz_edge_perp_stats::PerpStats;
    let room = MAX_DATAGRAM_SIZE - DATAGRAM_HEADER_SIZE;
    assert_eq!(
        PERP_STATS_PER_DATAGRAM,
        room / <PerpStats as AppMessage>::SIZE
    );
    assert_eq!(PERP_STATS_PER_DATAGRAM, 9, "the spec's nine per datagram");
    assert_eq!(
        PERP_STATS_PER_DATAGRAM, ORDER_NEWS_PER_DATAGRAM,
        "the same capacity as an order new, so no bound of its own"
    );

    let buckets = messages_per_datagram_buckets();
    for bound in [8.0, 9.0] {
        assert_eq!(
            buckets.iter().filter(|b| **b == bound).count(),
            1,
            "{bound} once in {buckets:?}"
        );
    }
}

#[test]
fn the_tick_lateness_buckets_bound_the_inline_turn() {
    // The inline tick starts within a millisecond turn of when it is due, so
    // `le="0.001"` and `le="0.002"` are what separate a healthy loop from one
    // an input is holding, and a stall of seconds still lands below the top.
    assert!(TICK_LATENESS_BUCKETS.contains(&0.001));
    assert!(TICK_LATENESS_BUCKETS.contains(&0.002));
    assert!(*TICK_LATENESS_BUCKETS.last().expect("not empty") >= 5.0);
    for pair in TICK_LATENESS_BUCKETS.windows(2) {
        assert!(
            pair[0] < pair[1],
            "strictly increasing: {TICK_LATENESS_BUCKETS:?}"
        );
    }

    // One and a half milliseconds late is above one turn and within two.
    let metrics = PublisherMetrics::new(&PublisherMetricsConfig {
        venue: "test-venue",
        source_ids: &[7],
        port_roles: &[PortRole::Mktdata],
        connections: &[],
        channels: &[],
        ingress_message_types: &[],
    });
    metrics.process().observe_tick_lateness(0.001_5);
    let rendered = metrics.render();
    let bucket = |le: &str| -> u64 {
        rendered
            .lines()
            .find(|line| {
                line.starts_with("dz_publisher_tick_lateness_seconds_bucket{")
                    && line.contains(&format!("le=\"{le}\""))
            })
            .unwrap_or_else(|| panic!("no le=\"{le}\" bucket in:\n{rendered}"))
            .rsplit(' ')
            .next()
            .and_then(|count| count.parse().ok())
            .expect("a count")
    };
    assert_eq!(bucket("0.001"), 0, "{rendered}");
    assert_eq!(bucket("0.002"), 1, "{rendered}");
}
