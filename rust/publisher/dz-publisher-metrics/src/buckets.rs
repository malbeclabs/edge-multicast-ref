/// Shared histogram buckets for every latency series in [`crate::LatencyMetrics`].
///
/// One bucket set means two venues' percentiles are comparable. It starts at
/// a microsecond rather than a millisecond: a consumer measured a 0.29 ms
/// median to its venue's gateways, and a scale starting at 1 ms would have
/// put every interesting observation in the first bucket.
pub const LATENCY_BUCKETS: &[f64] = &[
    0.000_001, 0.000_005, 0.000_010, 0.000_025, 0.000_050, 0.000_100, 0.000_250, 0.000_500, 0.001,
    0.0025, 0.005, 0.010, 0.025, 0.050, 0.100, 0.250, 0.500, 1.0, 2.5, 5.0, 10.0, 30.0,
];

/// Buckets for `dz_publisher_refdata_load_duration_seconds`.
///
/// A reference-data load is a bulk, once-per-refresh operation measured in
/// tens of milliseconds to tens of seconds, not the microsecond-scale
/// per-message path [`LATENCY_BUCKETS`] targets. Reusing the microsecond
/// scale here would waste resolution on a range this metric never visits and
/// give it none where it matters; this coarser set spans that range instead.
pub const REFDATA_LOAD_DURATION_BUCKETS: &[f64] = &[
    0.010, 0.025, 0.050, 0.100, 0.250, 0.500, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0,
];

/// Buckets for `dz_publisher_ingress_batch_size`.
///
/// Powers of two up to 32, which is the most a threaded publisher drains in
/// one batch: a batch is a count of events, not a duration, and the question
/// it answers is whether the loop drains one at a time — the queue is keeping
/// up — or full batches, which is the loop falling behind its connections.
pub const INGRESS_BATCH_SIZE_BUCKETS: &[f64] = &[1.0, 2.0, 4.0, 8.0, 16.0, 32.0];

/// Buckets for `dz_publisher_tick_lateness_seconds`.
///
/// From a tenth of a millisecond to five seconds. The runtime's driver ends a
/// turn after a millisecond, so under the inline model the tick starts within
/// about that of when it was due, and `0.002` is the first bound above that
/// for an adapter whose payloads are cheap: the share of observations above it
/// is the starvation signal. `0.010` is one whole tick, and above it a tick
/// was lost. The top bounds are there so a stall of seconds is a number and
/// not only `+Inf`.
pub const TICK_LATENESS_BUCKETS: &[f64] = &[
    0.000_1, 0.000_25, 0.000_5, 0.001, 0.002, 0.005, 0.010, 0.025, 0.050, 0.100, 0.250, 1.0, 5.0,
];

/// `Quote`s in a full datagram: the room a datagram has for messages, over one
/// `Quote`, message header included. Derived from the codec, not stated.
pub const QUOTES_PER_DATAGRAM: usize = (dz_edge_core::MAX_DATAGRAM_SIZE
    - dz_edge_core::DATAGRAM_HEADER_SIZE)
    / <dz_edge_tob::Quote as dz_edge_core::AppMessage>::SIZE;

/// `Trade`s in a full datagram, as for [`QUOTES_PER_DATAGRAM`].
pub const TRADES_PER_DATAGRAM: usize = (dz_edge_core::MAX_DATAGRAM_SIZE
    - dz_edge_core::DATAGRAM_HEADER_SIZE)
    / <dz_edge_tob::Trade as dz_edge_core::AppMessage>::SIZE;

/// Market-by-order `SnapshotOrder`s in a full datagram, as for
/// [`QUOTES_PER_DATAGRAM`]. Every datagram of a deep order snapshot but its
/// first and last holds this many.
pub const SNAPSHOT_ORDERS_PER_DATAGRAM: usize = (dz_edge_core::MAX_DATAGRAM_SIZE
    - dz_edge_core::DATAGRAM_HEADER_SIZE)
    / <dz_edge_mbo::SnapshotOrder as dz_edge_core::AppMessage>::SIZE;

/// Market-by-order `OrderCancel`s in a full datagram, as for
/// [`QUOTES_PER_DATAGRAM`]. The smallest order delta, so the most of them a
/// mktdata datagram can hold.
pub const ORDER_CANCELS_PER_DATAGRAM: usize = (dz_edge_core::MAX_DATAGRAM_SIZE
    - dz_edge_core::DATAGRAM_HEADER_SIZE)
    / <dz_edge_mbo::OrderCancel as dz_edge_core::AppMessage>::SIZE;

/// Market-by-order `OrderExecute`s in a full datagram, as for
/// [`QUOTES_PER_DATAGRAM`]. One more than a datagram of quotes holds, so it
/// needs a bound of its own. An `OrderAdd` is a `Trade`'s size, and
/// [`TRADES_PER_DATAGRAM`] already bounds it.
pub const ORDER_EXECUTES_PER_DATAGRAM: usize = (dz_edge_core::MAX_DATAGRAM_SIZE
    - dz_edge_core::DATAGRAM_HEADER_SIZE)
    / <dz_edge_mbo::OrderExecute as dz_edge_core::AppMessage>::SIZE;

/// Market-by-order `OrderReduce`s in a full datagram, as for
/// [`QUOTES_PER_DATAGRAM`]. Between a cancel's capacity and a snapshot
/// order's, and on no other bound, so it needs one of its own.
pub const ORDER_REDUCES_PER_DATAGRAM: usize = (dz_edge_core::MAX_DATAGRAM_SIZE
    - dz_edge_core::DATAGRAM_HEADER_SIZE)
    / <dz_edge_mbo::OrderReduce as dz_edge_core::AppMessage>::SIZE;

/// Order-intent `OrderNew`s in a full datagram, as for
/// [`QUOTES_PER_DATAGRAM`].
pub const ORDER_NEWS_PER_DATAGRAM: usize = (dz_edge_core::MAX_DATAGRAM_SIZE
    - dz_edge_core::DATAGRAM_HEADER_SIZE)
    / <dz_edge_order_intent::OrderNew as dz_edge_core::AppMessage>::SIZE;

/// Order-intent `OrderModify`s in a full datagram, as for
/// [`QUOTES_PER_DATAGRAM`]. The largest message of the family, so the fewest
/// a datagram holds.
pub const ORDER_MODIFIES_PER_DATAGRAM: usize = (dz_edge_core::MAX_DATAGRAM_SIZE
    - dz_edge_core::DATAGRAM_HEADER_SIZE)
    / <dz_edge_order_intent::OrderModify as dz_edge_core::AppMessage>::SIZE;

/// Order-intent `OrderCancelByClientId`s in a full datagram, as for
/// [`QUOTES_PER_DATAGRAM`].
pub const CANCELS_BY_CLIENT_ID_PER_DATAGRAM: usize = (dz_edge_core::MAX_DATAGRAM_SIZE
    - dz_edge_core::DATAGRAM_HEADER_SIZE)
    / <dz_edge_order_intent::OrderCancelByClientId as dz_edge_core::AppMessage>::SIZE;

/// Order-intent `OrderCancel`s in a full datagram, as for
/// [`QUOTES_PER_DATAGRAM`]. A `ScheduleCancel` is the same size, and this
/// bounds it too.
pub const INTENT_CANCELS_PER_DATAGRAM: usize = (dz_edge_core::MAX_DATAGRAM_SIZE
    - dz_edge_core::DATAGRAM_HEADER_SIZE)
    / <dz_edge_order_intent::OrderCancel as dz_edge_core::AppMessage>::SIZE;

/// Perp-stats `PerpStats` in a full datagram, as for [`QUOTES_PER_DATAGRAM`].
/// The same size as an `OrderNew`, so it adds no bound of its own: its two,
/// 8 and 9, are [`ORDER_NEWS_PER_DATAGRAM`]'s. Listed anyway, so a codec that
/// changed its size would move the ladder.
pub const PERP_STATS_PER_DATAGRAM: usize = (dz_edge_core::MAX_DATAGRAM_SIZE
    - dz_edge_core::DATAGRAM_HEADER_SIZE)
    / <dz_edge_perp_stats::PerpStats as dz_edge_core::AppMessage>::SIZE;

/// Buckets for `dz_publisher_egress_messages_per_datagram`.
///
/// A coarse ladder, and then each capacity and one below it as a bound of its
/// own: a full datagram of quotes is `le=Q` less `le=Q-1`, and a full one of
/// trades `le=T` less `le=T-1`, so a full datagram can be told from a nearly
/// full one. The order feed adds its snapshot orders, its cancels, its
/// executes and its reductions, the order-intent feed each of its message sizes, and perp-stats
/// its one. Sorted and deduplicated, because two capacities may land next to
/// each other, or on one another, as an `OrderAdd`'s does on a `Trade`'s and
/// a `PerpStats`' on an `OrderNew`'s.
///
/// The bounds mark single-type capacity. The series mixes every message type
/// and every feed on a port role, so a datagram counted at a capacity is a
/// full one of that type only if every message in it is that type.
#[must_use]
pub fn messages_per_datagram_buckets() -> Vec<f64> {
    let mut buckets = vec![1.0, 2.0, 4.0, 8.0, 12.0, 16.0];
    for capacity in [
        QUOTES_PER_DATAGRAM,
        TRADES_PER_DATAGRAM,
        SNAPSHOT_ORDERS_PER_DATAGRAM,
        ORDER_CANCELS_PER_DATAGRAM,
        ORDER_EXECUTES_PER_DATAGRAM,
        ORDER_REDUCES_PER_DATAGRAM,
        ORDER_NEWS_PER_DATAGRAM,
        ORDER_MODIFIES_PER_DATAGRAM,
        CANCELS_BY_CLIENT_ID_PER_DATAGRAM,
        INTENT_CANCELS_PER_DATAGRAM,
        PERP_STATS_PER_DATAGRAM,
    ] {
        // Message counts, exact in an `f64`.
        #[allow(clippy::cast_precision_loss)]
        buckets.extend([(capacity - 1) as f64, capacity as f64]);
    }
    buckets.sort_by(f64::total_cmp);
    buckets.dedup();
    buckets
}
