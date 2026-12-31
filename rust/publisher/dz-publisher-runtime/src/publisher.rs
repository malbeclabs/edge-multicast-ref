//! The composed publisher: the wiring, the ticks, the guards and the teardown.
//!
//! Everything in this module is synchronous and takes its time through an
//! injected [`Clock`]. That is what makes the wiring testable: a normalized
//! event goes in through [`EventSink`], a datagram comes out of a
//! [`DatagramSink`](dz_publisher_egress::DatagramSink), and there is no socket,
//! no filesystem, no privilege and no sleep anywhere between. [`crate::run()`]
//! is the layer that supplies the real implementations and the waiting; nothing
//! it adds decides anything.
//!
//! # What this type owns, and what it only holds
//!
//! It owns the routing — which lowering an event goes through, which shard's
//! feed carries the result, and which port role it is pushed onto — the
//! cadences, the guards, and the order of the teardown. It owns none of the things the
//! crates it holds own: not the `Instrument ID`, not the exponents, not
//! `Update Flags`, not `Action`, not `Per-Instrument Seq`, not `Sequence
//! Number`, not `Reset Count`, not the datagram cap, and not one metric name.
//!
//! # The routing, and why `Trade` is lowered once
//!
//! A shard carries top-of-book, at most one depth feed, market-by-price or
//! market-by-order, and order-intent, in any combination with at least one;
//! or perp-stats alone.
//!
//! | Event | Top-of-book feed | Market-by-price feed | Market-by-order feed | Order-intent feed | Perp-stats feed |
//! |---|---|---|---|---|---|
//! | `Quote` | `0x03` on mktdata | — | — | — | — |
//! | `Trade` | `0x04` on mktdata | `0x04` on mktdata | `0x04` on mktdata | — | — |
//! | `Trade` with a liquidation | `0x04` and `0x08`, in one mktdata datagram | the same | the same | — | — |
//! | `Level` | — | `0x40` on mktdata | — | — | — |
//! | `Clear` | — | `0x41` on mktdata | — | — | — |
//! | `OrderAdd`, `OrderCancel`, `OrderExecute`, `OrderReduce` | — | — | `0x10`, `0x11`, `0x12`, `0x15` on mktdata | — | — |
//! | `Intent` naming an instrument | — | — | — | `0x30` to `0x33` on mktdata, on that instrument's shard | — |
//! | `Intent` naming none | — | — | — | `0x34` on mktdata, every shard, each with its shard's `Source ID` | — |
//! | `PerpStats` | — | — | — | — | `0x30` on mktdata, packed, with no latency arrival |
//! | `batch_boundary` | — | `0x13` on mktdata, every shard | the same | — | — |
//! | `desynchronised` | — | `0x14` on mktdata | `0x14`, and the instrument is held | — | — |
//! | `book_lost` | the process exits | the process exits | the process exits | the process exits | the process exits |
//! | a pulled snapshot | — | `0x20`/`0x42`/`0x22` on snapshot | `0x20`/`0x21`/`0x22` on snapshot | — | — |
//!
//! `Trade` is the row that needs an argument. The wire's cross-specification
//! policy requires `0x04` to be **byte-for-byte identical** across the feeds in
//! the family a venue publishes, and in one existing publisher that obligation
//! is held by a doc comment across two separate encoder implementations,
//! checked by hand.
//! `dz-publisher-lowering` made it one function; this makes it one *value*. The
//! trade is lowered once and the same `Trade` is handed to both send paths, so
//! the two are not two things that agree — they are one thing, and there is no
//! second call site to drift.
//!
//! A liquidation follows the same rule. It is lowered once, from the lowered
//! trade, so its `Trade ID` is the trade's by construction, and the pair goes
//! to both send paths, whichever the depth feed is, which push it into one
//! datagram. A liquidation the
//! lowering refuses is counted and the trade goes alone; a refused trade takes
//! its liquidation with it and counts once.
//!
//! An event no enabled feed carries — a `Quote` on a publisher that emits only
//! depth, an intent on one with no order-intent feed, or a variant a later
//! boundary release adds — is counted and dropped **before** it is lowered.
//! See [`Publisher::unroutable`].
//!
//! An intent is on one feed only, so it is lowered once. An account-wide one
//! goes to the one shard that carries order-intent: a process carries the feed
//! on at most one, because the specification gives a venue one `Source ID`.
//! The runtime holds no dedupe key for an intent; an adapter claims each
//! action once.
//!
//! # The hold, the batch boundary and the lost book
//!
//! After a market-by-order reset, the instrument's order events are dropped
//! until its recovery snapshot has been sent, which the wire requires; the
//! recovery reads the adapter's book after them, so nothing is lost. See
//! [`Publisher::recover_owed`]. The batch boundary names no shard, so it goes
//! on every shard's depth feed. A lost book is channel-wide, and the answer is
//! a new era, which is a restart: the next tick exits through the consistency
//! guard.
//!
//! # Which shard, and where that answer comes from
//!
//! Every row above is a row about one shard's feeds. The shard is the
//! instrument's, recorded by the reference-data owner when the venue admitted
//! it, and it is resolved once per event into an index into [`Feeds`] — never
//! compared as a name on the datagram path, and never taken from anything the
//! adapter states per message. An adapter that could name a shard per event
//! would be an adapter deciding which channel a message leaves on, and the
//! whole boundary is built on it deciding none of that.
//!
//! # The instrument table is borrowed per call, and that is the whole reason
//!
//! [`Lowering`] and [`DepthLowering`] take `&InstrumentTable` per call rather
//! than holding one. Holding it would borrow the table immutably for as long as
//! the publisher was lowering anything, and the reference-data owner needs it
//! mutably to admit and withdraw — so a publisher would have to stop lowering to
//! admit an instrument. For [`DepthLowering`] it is worse than awkward: it
//! carries `Per-Instrument Seq`, and rebuilding it to release a borrow would
//! restart that sequence, which no subscriber can tell apart from a channel
//! reset. So the registry owns the table, this type holds both lowerings for the
//! life of the era, and the table is passed at each call.

use std::sync::Arc;

use dz_adapter_core::{
    Adapter, AdapterError, DepthBound, Desync, Event, EventSink, InstrumentRef, Intent, PerpStats,
    VenueTimestampKind,
};
use dz_edge_core::fixed_point::ScaleError;
use dz_edge_core::{InstrumentReset, RESET_PUBLISHER_INCONSISTENCY};
use dz_edge_mbo::MarketByOrder;
use dz_edge_mbp::MarketByPrice;
use dz_edge_order_intent::OrderIntent;
use dz_edge_perp_stats::PerpStatsFeed;
use dz_edge_refdata::ManifestSummary;
use dz_edge_tob::TopOfBook;
use dz_publisher_egress::EgressError;
use dz_publisher_lowering::{
    lower_batch_boundary, lower_intent, lower_perp_stats, DepthLowering, IntentMessage, Lowering,
    LoweringError, OrderLowering, OrderLoweringError, OrderSnapshot, Snapshot, SourceId,
};
use dz_publisher_metrics::{
    EgressMessageType, EventKind, LoweringRefusalReason, PublisherMetrics, RecoveryOutcome,
    RefdataLoadErrorReason, TimestampKind,
};
use dz_publisher_refdata::{
    Counts, IdAllocation, MovedId, PublishedDefinition, Registry, StateStore, UnavailableId,
};

use crate::budget::{SnapshotBudget, DEFAULT_SNAPSHOT_BUDGET};
use crate::clock::Clock;
use crate::config::EmittedFeed;
use crate::depth::{dispatch, DepthPipeline};
use crate::guard::{ConsistencyGuard, Exit, IdleGuard, Inconsistency};
use crate::pipeline::{Arrival, DroppedSink, FeedPipeline, RouteSink};
use crate::rotation::SnapshotRotation;
use crate::threaded::BatchSink;

/// Why the runtime resets one instrument, which is what the reset's reason
/// byte states.
///
/// Private, so [`Desync`] stays the adapter's vocabulary: an adapter cannot
/// claim the publisher's own book diverged, and nothing outside this crate
/// needs to.
#[derive(Clone, Copy, Debug)]
enum ResetCause {
    /// The adapter said so, through
    /// [`desynchronised`](EventSink::desynchronised), in its own words.
    Adapter(Desync),
    /// The order lowering refused a delta the adapter had applied, so the
    /// published book is no longer the adapter's. The wire's
    /// `RESET_PUBLISHER_INCONSISTENCY`.
    PublisherInconsistency,
}

/// How often the runtime drains the adapter's listings.
///
/// A constant and not a configuration key, because the design names no key for
/// it and inventing one would be a value an operator could set wrong for no
/// benefit. A second is affordable by construction: the boundary promises an
/// adapter may re-offer its whole set on every poll, and the registry's
/// re-offer path is one hash lookup, one composition on stack values, and a
/// comparison — so a poll that changes nothing writes nothing and touches no
/// disk.
pub const LISTING_POLL: std::time::Duration = std::time::Duration::from_secs(1);

/// The longest a packed market-by-price message waits for the input to drain.
///
/// Draining is the flush that packs well, and it is not enough on its own.
/// While `recv` stays ready the input never drains, so a datagram opened by
/// one delta waits for the MTU to fill or for the tick, which flushes too. The
/// tick does run while an input stays ready, within one turn of being due
/// ([`TURN_BUDGET`](dz_ingress_core::TURN_BUDGET) and the step that crossed
/// it), because the driver ends its turn and the loop checks the tick between turns (see
/// [`crate::inline`]). But it is due only every [`TICK`](crate::run::TICK), and
/// on a sparse shard, or while the connection's payloads publish no depth, a
/// datagram that waits that long is a delta a subscriber sees late, with every
/// one behind it held too.
///
/// Checked on the event path, at every payload and every event, against the
/// open datagram's **first** message: the one that has waited longest. One
/// millisecond, the hold kalshi#290 settled on for the same case; a constant and
/// not a key, because the design names none and the value that matters is the
/// order of magnitude, not the digit.
pub const MAX_LIVE_HOLD: std::time::Duration = std::time::Duration::from_millis(1);

/// The most distinct instruments one process names for a refused liquidation.
/// A venue stating a finer mark price than its instruments admit can reach
/// every instrument it lists, and past this the count says the rest.
const MAX_NAMED_REFUSED_LIQUIDATIONS: usize = 64;

/// One shard's send paths: a channel instance per feed specification it carries.
///
/// A shard is a partition of the instrument set and a channel instance is the
/// unit of sequencing, so a shard carrying top-of-book and a depth feed is two
/// channel instances over one published set. This type is that pairing, and it is a
/// type rather than a position in two collections because the pairing is what
/// routing depends on: an instrument's quotes and its levels have to leave by
/// the channels of the *same* shard, and a shape that holds them apart can be
/// built with them mismatched.
///
/// # Constructed with at least one send path, so the name is always readable
///
/// Every shard reaching this type came from at least one enabled `[[feed]]`
/// block, because the shard set is derived from those blocks.
/// [`new`](Self::new) is the only way in and it refuses the empty pair, so
/// [`name`](Self::name) is total.
///
/// What is *not* enforced here is that every shard carries the same
/// specifications. `Config::resolve` refuses a document where one does and
/// another does not — see [`crate::StartupError::ShardSpecsDisagree`] — and
/// that is where the policy belongs. Were it ever relaxed, the consequence
/// here is a message counted as unroutable rather than a message on the wrong
/// channel, because the question is asked of the instrument's own shard.
///
/// Not an enum of the three combinations, which is the other way to make the
/// empty pair unrepresentable: the variant holding both feeds is a
/// [`FeedPipeline`] larger than the ones holding one, so every entry in a
/// publisher's vector would be sized for it. A document carries the same
/// specifications on every shard, so that padding would be paid on all of them
/// or none.
///
/// # One depth feed, market-by-price or market-by-order
///
/// The depth slot is a [`DepthPipeline`], so a shard holding two depth feeds
/// cannot be built. The load refuses a document naming both on one shard; see
/// [`crate::StartupError::TwoDepthFeedsOnOneShard`].
///
/// # Order-intent, a third slot
///
/// Order-intent is not depth and sits beside a depth feed, so it is a slot of
/// its own and not a third [`DepthPipeline`] variant. It shares only the
/// shard's reference data, which every feed of a shard shares, and its own
/// ports, era and channel egress are its own. Every method that walks a
/// shard's send paths walks it too.
///
/// # Perp-stats, a fourth slot
///
/// Perp-stats is a slot of its own for the same reason. Unlike order-intent it
/// never shares the shard: the load refuses a shard that names it beside any
/// other feed ([`crate::StartupError::PerpStatsNotAlone`]), because the
/// shard's admission is perpetuals only. So a shard with this slot filled has
/// the other three empty. Every method that walks a shard's send paths walks
/// it too.
pub struct ShardFeeds {
    /// The shard these send paths carry, as the reference-data owner keys its
    /// published sets on.
    ///
    /// Derived in [`new`](Self::new) from a send path rather than authored
    /// beside them, so it cannot name a shard other than the one whose
    /// channels the messages leave by. That is the distinction from a name held
    /// in a second list: a list can fall out of step with the positions it
    /// names, and this cannot fall out of step with anything.
    name: String,
    top_of_book: Option<FeedPipeline<TopOfBook>>,
    depth: Option<DepthPipeline>,
    order_intent: Option<FeedPipeline<OrderIntent>>,
    perp_stats: Option<FeedPipeline<PerpStatsFeed>>,
    /// The depth feed has ended for the rest of the process. See
    /// [`end_depth`](Self::end_depth).
    depth_ended: bool,
}

impl ShardFeeds {
    /// One shard's send paths, from the blocks that composed for it.
    ///
    /// `None` when none of the four composed, which no resolved document
    /// produces: the shard set is the distinct shards *of the enabled blocks*,
    /// so a shard with neither is a shard nothing named. It is returned rather
    /// than asserted because the caller has somewhere honest to put it — see
    /// [`crate::StartupError::ShardWithNoFeed`] — and because dropping it
    /// silently would shift every later shard's index one off the registry's.
    #[must_use]
    pub fn new(
        top_of_book: Option<FeedPipeline<TopOfBook>>,
        depth: Option<DepthPipeline>,
        order_intent: Option<FeedPipeline<OrderIntent>>,
        perp_stats: Option<FeedPipeline<PerpStatsFeed>>,
    ) -> Option<Self> {
        let name = top_of_book
            .as_ref()
            .map(FeedPipeline::shard)
            .or_else(|| depth.as_ref().map(DepthPipeline::shard))
            .or_else(|| order_intent.as_ref().map(FeedPipeline::shard))
            .or_else(|| perp_stats.as_ref().map(FeedPipeline::shard))?
            .to_owned();
        Some(Self {
            name,
            top_of_book,
            depth,
            order_intent,
            perp_stats,
            depth_ended: false,
        })
    }

    /// End this shard's depth feed: from now on nothing is sent on any of its
    /// port roles, the teardown's manifest and `EndOfSession` included.
    ///
    /// For a channel whose state cannot go on in this era, where any further
    /// datagram would be a statement about a book subscribers can no longer
    /// follow. The process ends at the next tick through the consistency
    /// guard, and the restart begins a new era. See
    /// [`crate::Inconsistency::SequenceExhausted`].
    ///
    /// Every send path is reached through [`depth_mut`](Self::depth_mut),
    /// which answers `None` from here on, so no caller has to remember the
    /// flag. The read-only accessors still answer, because the shard's
    /// identity and its transmitters' states are still true.
    pub fn end_depth(&mut self) {
        self.depth_ended = true;
    }

    /// Whether this shard's depth feed has ended. See
    /// [`end_depth`](Self::end_depth).
    #[must_use]
    pub const fn depth_ended(&self) -> bool {
        self.depth_ended
    }

    /// The shard these send paths carry.
    ///
    /// Every send path carries the same name: they are composed from one
    /// shard's blocks, and two spellings of one shard are refused at load.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// This shard's top-of-book send path, or `None` if it carries no
    /// top-of-book block.
    #[must_use]
    pub const fn top_of_book(&self) -> Option<&FeedPipeline<TopOfBook>> {
        self.top_of_book.as_ref()
    }

    /// This shard's top-of-book send path, to send on.
    pub const fn top_of_book_mut(&mut self) -> Option<&mut FeedPipeline<TopOfBook>> {
        self.top_of_book.as_mut()
    }

    /// This shard's depth send path, whichever depth feed it is, or `None` if
    /// it carries no depth block.
    #[must_use]
    pub const fn depth(&self) -> Option<&DepthPipeline> {
        self.depth.as_ref()
    }

    /// This shard's depth send path, to send on. `None` once the depth feed
    /// has [ended](Self::end_depth).
    pub const fn depth_mut(&mut self) -> Option<&mut DepthPipeline> {
        if self.depth_ended {
            return None;
        }
        self.depth.as_mut()
    }

    /// This shard's market-by-price send path, or `None` if its depth block is
    /// another feed or it carries none.
    #[must_use]
    pub const fn market_by_price(&self) -> Option<&FeedPipeline<MarketByPrice>> {
        match &self.depth {
            Some(depth) => depth.market_by_price(),
            None => None,
        }
    }

    /// This shard's market-by-price send path, to send on.
    pub const fn market_by_price_mut(&mut self) -> Option<&mut FeedPipeline<MarketByPrice>> {
        match self.depth_mut() {
            Some(depth) => depth.market_by_price_mut(),
            None => None,
        }
    }

    /// This shard's market-by-order send path, or `None` if its depth block is
    /// another feed or it carries none.
    #[must_use]
    pub const fn market_by_order(&self) -> Option<&FeedPipeline<MarketByOrder>> {
        match &self.depth {
            Some(depth) => depth.market_by_order(),
            None => None,
        }
    }

    /// This shard's market-by-order send path, to send on.
    pub const fn market_by_order_mut(&mut self) -> Option<&mut FeedPipeline<MarketByOrder>> {
        match self.depth_mut() {
            Some(depth) => depth.market_by_order_mut(),
            None => None,
        }
    }

    /// This shard's order-intent send path, or `None` if it carries no
    /// order-intent block.
    #[must_use]
    pub const fn order_intent(&self) -> Option<&FeedPipeline<OrderIntent>> {
        self.order_intent.as_ref()
    }

    /// This shard's order-intent send path, to send on. Not ended with the
    /// depth feed: a depth feed's ended era says nothing about intents, and
    /// the process ends at the next tick anyway.
    pub const fn order_intent_mut(&mut self) -> Option<&mut FeedPipeline<OrderIntent>> {
        self.order_intent.as_mut()
    }

    /// This shard's perp-stats send path, or `None` if it carries no
    /// perp-stats block.
    #[must_use]
    pub const fn perp_stats(&self) -> Option<&FeedPipeline<PerpStatsFeed>> {
        self.perp_stats.as_ref()
    }

    /// This shard's perp-stats send path, to send on.
    pub const fn perp_stats_mut(&mut self) -> Option<&mut FeedPipeline<PerpStatsFeed>> {
        self.perp_stats.as_mut()
    }

    /// The `Source ID` this shard stamps, read off a send path as
    /// [`name`](Self::name) is.
    ///
    /// Every send path carries the same one: every block of one shard states
    /// the same `source_id`, which the document check refuses otherwise.
    #[must_use]
    pub fn source_id(&self) -> SourceId {
        self.top_of_book()
            .map(FeedPipeline::source_id)
            .or_else(|| self.depth().map(DepthPipeline::source_id))
            .or_else(|| self.order_intent().map(FeedPipeline::source_id))
            .or_else(|| self.perp_stats().map(FeedPipeline::source_id))
            .expect("a shard has a send path; see `new`")
    }

    /// The `Channel ID`s this shard publishes on: one per block it carries.
    ///
    /// A shard carrying top-of-book and a depth feed is two channel instances
    /// over one published set, so a gauge keyed on `Channel ID` and fed from a
    /// shard's reference data has two numbers to write and not one.
    pub fn channel_ids(&self) -> impl Iterator<Item = u8> + '_ {
        self.top_of_book()
            .map(FeedPipeline::channel_id)
            .into_iter()
            .chain(self.depth().map(DepthPipeline::channel_id))
            .chain(self.order_intent().map(FeedPipeline::channel_id))
            .chain(self.perp_stats().map(FeedPipeline::channel_id))
    }

    /// A dropped fan-out member whose failure darkens this shard, on any of
    /// its feeds and any port role.
    #[must_use]
    pub fn dark_transmitter(&self) -> Option<&str> {
        self.top_of_book()
            .and_then(FeedPipeline::dark_transmitter)
            .or_else(|| self.depth().and_then(DepthPipeline::dark_transmitter))
            .or_else(|| self.order_intent().and_then(FeedPipeline::dark_transmitter))
            .or_else(|| self.perp_stats().and_then(FeedPipeline::dark_transmitter))
    }

    /// Every fan-out member of this shard, on any of its feeds and any port
    /// role, that is no longer being fed. See [`FeedPipeline::dropped_sinks`].
    #[must_use]
    pub fn dropped_sinks(&self) -> Vec<DroppedSink<'_>> {
        let mut dropped: Vec<DroppedSink<'_>> = Vec::new();
        if let Some(pipeline) = self.top_of_book() {
            dropped.extend(pipeline.dropped_sinks());
        }
        if let Some(pipeline) = self.depth() {
            dropped.extend(pipeline.dropped_sinks());
        }
        if let Some(pipeline) = self.order_intent() {
            dropped.extend(pipeline.dropped_sinks());
        }
        if let Some(pipeline) = self.perp_stats() {
            dropped.extend(pipeline.dropped_sinks());
        }
        dropped
    }

    /// Every fan-out member of this shard and where it stands with its route.
    /// See [`FeedPipeline::route_states`].
    #[must_use]
    pub fn route_states(&self) -> Vec<RouteSink<'_>> {
        let mut states: Vec<RouteSink<'_>> = Vec::new();
        if let Some(pipeline) = self.top_of_book() {
            states.extend(pipeline.route_states());
        }
        if let Some(pipeline) = self.depth() {
            states.extend(pipeline.route_states());
        }
        if let Some(pipeline) = self.order_intent() {
            states.extend(pipeline.route_states());
        }
        if let Some(pipeline) = self.perp_stats() {
            states.extend(pipeline.route_states());
        }
        states
    }

    /// Everything this shard's send paths owe a tick, given its reference data.
    ///
    /// The definitions and the manifest arrive as arguments because a shard's
    /// pacer is drained once per tick however many of that shard's feeds are
    /// enabled: draining per feed would ask for the lap's debt once for each
    /// and emit that many times as much of the set, which is the burst the
    /// pacer exists to prevent arriving through the caller. `owed` is the
    /// same: what a tick owes of the cycle, and what it owes at once because a
    /// strike changed.
    pub fn tick(
        &mut self,
        owed: Owed<'_>,
        manifest: &ManifestSummary,
        now_mono_ns: u64,
        now_unix_ns: u64,
    ) {
        if let Some(pipeline) = self.top_of_book_mut() {
            tick_pipeline(pipeline, owed, manifest, now_mono_ns, now_unix_ns);
        }
        if let Some(depth) = self.depth_mut() {
            dispatch!(depth, pipeline => tick_pipeline(pipeline, owed, manifest, now_mono_ns, now_unix_ns));
        }
        if let Some(pipeline) = self.order_intent_mut() {
            tick_pipeline(pipeline, owed, manifest, now_mono_ns, now_unix_ns);
        }
        if let Some(pipeline) = self.perp_stats_mut() {
            tick_pipeline(pipeline, owed, manifest, now_mono_ns, now_unix_ns);
        }
    }
}

#[cfg(test)]
mod shard_feeds_tests {
    use std::net::Ipv4Addr;
    use std::sync::Arc;
    use std::time::Duration;

    use dz_edge_core::{PortRole, ResetCount};
    use dz_edge_order_intent::OrderIntent;
    use dz_publisher_egress::{EgressEndpoint, Tee};
    use dz_publisher_lowering::SourceId;
    use dz_publisher_metrics::{PublisherMetrics, PublisherMetricsConfig};

    use super::{Feeds, ShardFeeds};
    use crate::config::{Feed, FeedSpec, ShardName};
    use crate::pipeline::{FeedPipeline, Port, Ports};
    use crate::StartupError;

    /// The property the rest of this module is written against: after
    /// construction there is always a send path to read a name off, so
    /// [`ShardFeeds::name`] is total and no caller has to handle a shard that
    /// carries nothing.
    ///
    /// Tested directly because it cannot be reached through a document —
    /// `Config::shards()` is the distinct shards of the enabled blocks — and an
    /// invariant no document can violate is one a later refactor can, which is
    /// what `StartupError::ShardWithNoFeed` exists for.
    #[test]
    fn a_shard_with_no_feed_is_not_a_shard() {
        assert!(ShardFeeds::new(None, None, None, None).is_none());
    }

    /// A shard named `shard` whose only block is order-intent, under
    /// `source_id`.
    fn intent_shard(shard: &str, source_id: u16) -> ShardFeeds {
        let source_id = SourceId::new(source_id).expect("in the private range");
        let feed = Feed {
            spec: FeedSpec::OrderIntent,
            shard: ShardName::new(shard).expect("one path component"),
            channel_id: 0,
            source_id,
            group: Ipv4Addr::new(233, 252, 0, 12),
            mktdata_port: 7100,
            refdata_port: 7101,
            snapshot_port: None,
            snapshot_cycle: None,
            snapshot_rate: None,
            send_buffer_bytes: None,
            heartbeat_interval: Duration::from_secs(1),
            definition_cycle: Duration::from_secs(30),
            manifest_cadence: Duration::from_secs(1),
            idle_guard: Duration::from_secs(60),
        };
        let metrics = Arc::new(PublisherMetrics::new(&PublisherMetricsConfig {
            venue: "a-venue",
            source_ids: &[source_id.get()],
            port_roles: FeedSpec::OrderIntent.port_roles(),
            connections: &[],
            channels: &[],
            ingress_message_types: &[],
        }));
        let port = |role: PortRole, number: u16| Port {
            endpoint: EgressEndpoint::new(role, Ipv4Addr::new(203, 0, 113, 7), number),
            sink: Tee::new(FeedSpec::OrderIntent.as_str(), role, Arc::clone(&metrics)),
        };
        let intent = FeedPipeline::<OrderIntent>::new(
            &feed,
            Arc::clone(&metrics),
            ResetCount(1),
            Ports {
                mktdata: port(PortRole::Mktdata, feed.mktdata_port),
                refdata: port(PortRole::Refdata, feed.refdata_port),
                snapshot: None,
            },
        );
        ShardFeeds::new(None, None, Some(intent), None).expect("an intent feed is a feed")
    }

    /// A shard whose only block is order-intent is a shard, and its name and
    /// `Source ID` are read off the intent pipeline, as they are off whichever
    /// send path a shard has. The documented deployment runs order-intent
    /// alone, so this is the shape a real intent process composes.
    ///
    /// **The revert:** derive the name from top-of-book and depth only. `new`
    /// returns `None`.
    #[test]
    fn a_shard_with_only_an_order_intent_feed_is_a_shard() {
        let feeds = intent_shard("intents", 32_768);
        assert_eq!(feeds.name(), "intents");
        assert_eq!(feeds.source_id().get(), 32_768);
        assert_eq!(feeds.channel_ids().collect::<Vec<_>>(), [0]);
        assert!(feeds.order_intent().is_some());
        assert!(feeds.top_of_book().is_none() && feeds.depth().is_none());
    }

    /// A composition that does not come from a document cannot carry
    /// order-intent on two shards either: the second push is refused, naming
    /// both shards, and the shard is not appended.
    ///
    /// **The revert:** drop the check from `Feeds::push`. The second shard is
    /// appended.
    #[test]
    fn feeds_hold_no_second_order_intent_shard() {
        let mut feeds = Feeds::default();
        feeds
            .push(intent_shard("engine-a", 32_768))
            .expect("the first order-intent shard");
        let error = feeds
            .push(intent_shard("engine-b", 32_769))
            .expect_err("a second order-intent shard");
        assert!(
            matches!(
                &error,
                StartupError::OrderIntentOnTwoShards { first_shard, second_shard }
                    if first_shard == "engine-a" && second_shard == "engine-b"
            ),
            "{error}"
        );
        assert_eq!(feeds.shard_count(), 1);
        assert_eq!(feeds.order_intent_shard(), Some(0));
    }
}

/// The send paths this publisher operates: one entry per shard, in the order
/// the document states them.
///
/// # The position is the routing's, and the name is the registry's
///
/// The index is a shard's position in that order, resolved once per event from
/// the instrument's admitted shard and never from a name — a string compared
/// per message would put the size of the shard set on the datagram path. It is
/// an index into [`Registry`]'s shard list as well, built from the same
/// `Config::shards()`, and nothing below this type re-checks that the entry at
/// an index is the shard the caller meant. What keeps them in step is that
/// there is one list: the two specifications of a shard travel together in
/// [`ShardFeeds`], so a document interleaving its blocks cannot land them in
/// two different orders.
///
/// # Why the specifications are not one collection
///
/// [`FeedPipeline`] is generic over the wire feed — `Magic` belongs to the feed
/// — so the two specifications are different types, and a collection *of feeds*
/// would need dynamic dispatch on the datagram path to buy nothing. A shard
/// names both of its own, each monomorphized, and a vector of shards is one
/// indexed load.
///
/// A publisher with no feed at all is refused before this type is built; see
/// [`crate::StartupError::NoEnabledFeed`].
#[derive(Default)]
pub struct Feeds {
    shards: Vec<ShardFeeds>,
}

impl Feeds {
    /// Append one shard's send paths, at the next shard index.
    ///
    /// Called once per shard, in the order the document states them, because
    /// that order is the index every event resolves against.
    ///
    /// # Errors
    ///
    /// [`crate::StartupError::OrderIntentOnTwoShards`] when this shard and an
    /// earlier one both carry order-intent. A document with two is refused
    /// at load, and this refuses a composition built some other way, so a
    /// publisher holds at most one order-intent feed. The shard is not
    /// appended.
    pub fn push(&mut self, shard: ShardFeeds) -> Result<(), crate::StartupError> {
        if shard.order_intent().is_some() {
            if let Some(first) = self
                .order_intent_shard()
                .and_then(|first| self.shard(first))
            {
                return Err(crate::StartupError::OrderIntentOnTwoShards {
                    first_shard: first.name().to_owned(),
                    second_shard: shard.name().to_owned(),
                });
            }
        }
        self.shards.push(shard);
        Ok(())
    }

    /// The index of the one shard that carries order-intent, or `None` if no
    /// shard does. At most one does; see [`push`](Self::push).
    #[must_use]
    pub fn order_intent_shard(&self) -> Option<usize> {
        self.shards
            .iter()
            .position(|shard| shard.order_intent().is_some())
    }

    /// How many shards this publisher carries.
    #[must_use]
    pub fn shard_count(&self) -> usize {
        self.shards.len()
    }

    /// One shard's send paths. `None` past the last shard.
    #[must_use]
    pub fn shard(&self, shard: usize) -> Option<&ShardFeeds> {
        self.shards.get(shard)
    }

    /// One shard's send paths, to send on.
    pub fn shard_mut(&mut self, shard: usize) -> Option<&mut ShardFeeds> {
        self.shards.get_mut(shard)
    }

    /// Every shard, in document order.
    pub fn shards(&self) -> impl Iterator<Item = &ShardFeeds> + '_ {
        self.shards.iter()
    }

    /// Every shard, in document order, to send on.
    pub fn shards_mut(&mut self) -> impl Iterator<Item = &mut ShardFeeds> + '_ {
        self.shards.iter_mut()
    }

    /// The name of the shard at an index, as the reference-data owner keys its
    /// published sets on. `None` past the last shard.
    #[must_use]
    pub fn shard_name(&self, shard: usize) -> Option<&str> {
        self.shard(shard).map(ShardFeeds::name)
    }

    /// The `Source ID` of the shard at an index. `None` past the last shard.
    #[must_use]
    pub fn source_id_on(&self, shard: usize) -> Option<SourceId> {
        self.shard(shard).map(ShardFeeds::source_id)
    }

    /// One shard's top-of-book send path, or `None` if this publisher carries
    /// no top-of-book feed for it.
    #[must_use]
    pub fn top_of_book_on(&self, shard: usize) -> Option<&FeedPipeline<TopOfBook>> {
        self.shard(shard).and_then(ShardFeeds::top_of_book)
    }

    /// One shard's top-of-book send path, to send on.
    pub fn top_of_book_on_mut(&mut self, shard: usize) -> Option<&mut FeedPipeline<TopOfBook>> {
        self.shard_mut(shard).and_then(ShardFeeds::top_of_book_mut)
    }

    /// One shard's market-by-price send path, or `None` if this publisher
    /// carries no depth feed for it.
    #[must_use]
    pub fn market_by_price_on(&self, shard: usize) -> Option<&FeedPipeline<MarketByPrice>> {
        self.shard(shard).and_then(ShardFeeds::market_by_price)
    }

    /// One shard's market-by-price send path, to send on.
    pub fn market_by_price_on_mut(
        &mut self,
        shard: usize,
    ) -> Option<&mut FeedPipeline<MarketByPrice>> {
        self.shard_mut(shard)
            .and_then(ShardFeeds::market_by_price_mut)
    }

    /// One shard's market-by-order send path, or `None` if this publisher
    /// carries no market-by-order feed for it.
    #[must_use]
    pub fn market_by_order_on(&self, shard: usize) -> Option<&FeedPipeline<MarketByOrder>> {
        self.shard(shard).and_then(ShardFeeds::market_by_order)
    }

    /// One shard's market-by-order send path, to send on.
    pub fn market_by_order_on_mut(
        &mut self,
        shard: usize,
    ) -> Option<&mut FeedPipeline<MarketByOrder>> {
        self.shard_mut(shard)
            .and_then(ShardFeeds::market_by_order_mut)
    }

    /// One shard's depth send path, whichever depth feed it is.
    #[must_use]
    pub fn depth_on(&self, shard: usize) -> Option<&DepthPipeline> {
        self.shard(shard).and_then(ShardFeeds::depth)
    }

    /// One shard's depth send path, to send on.
    pub fn depth_on_mut(&mut self, shard: usize) -> Option<&mut DepthPipeline> {
        self.shard_mut(shard).and_then(ShardFeeds::depth_mut)
    }

    /// One shard's order-intent send path, or `None` if this publisher carries
    /// no order-intent feed for it.
    #[must_use]
    pub fn order_intent_on(&self, shard: usize) -> Option<&FeedPipeline<OrderIntent>> {
        self.shard(shard).and_then(ShardFeeds::order_intent)
    }

    /// One shard's order-intent send path, to send on.
    pub fn order_intent_on_mut(&mut self, shard: usize) -> Option<&mut FeedPipeline<OrderIntent>> {
        self.shard_mut(shard).and_then(ShardFeeds::order_intent_mut)
    }

    /// One shard's perp-stats send path, or `None` if this publisher carries
    /// no perp-stats feed for it.
    #[must_use]
    pub fn perp_stats_on(&self, shard: usize) -> Option<&FeedPipeline<PerpStatsFeed>> {
        self.shard(shard).and_then(ShardFeeds::perp_stats)
    }

    /// One shard's perp-stats send path, to send on.
    pub fn perp_stats_on_mut(&mut self, shard: usize) -> Option<&mut FeedPipeline<PerpStatsFeed>> {
        self.shard_mut(shard).and_then(ShardFeeds::perp_stats_mut)
    }

    /// Whether the depth feed of the shard at an index has ended. See
    /// [`ShardFeeds::end_depth`].
    #[must_use]
    pub fn depth_ended(&self, shard: usize) -> bool {
        self.shard(shard).is_some_and(ShardFeeds::depth_ended)
    }

    /// Whether any shard carries a top-of-book feed.
    ///
    /// The question a publisher answers before it considers a handle at all: a
    /// publisher that emits only depth carries a `Quote` for no instrument.
    #[must_use]
    pub fn carries_top_of_book(&self) -> bool {
        self.shards().any(|shard| shard.top_of_book().is_some())
    }

    /// Whether any shard carries a market-by-price feed.
    #[must_use]
    pub fn carries_market_by_price(&self) -> bool {
        self.shards().any(|shard| shard.market_by_price().is_some())
    }

    /// Whether any shard carries a market-by-order feed.
    #[must_use]
    pub fn carries_market_by_order(&self) -> bool {
        self.shards().any(|shard| shard.market_by_order().is_some())
    }

    /// Whether any shard carries an order-intent feed.
    #[must_use]
    pub fn carries_order_intent(&self) -> bool {
        self.shards().any(|shard| shard.order_intent().is_some())
    }

    /// Whether any shard carries a perp-stats feed.
    #[must_use]
    pub fn carries_perp_stats(&self) -> bool {
        self.shards().any(|shard| shard.perp_stats().is_some())
    }

    /// Whether any shard carries a depth feed of either kind.
    #[must_use]
    pub fn carries_depth(&self) -> bool {
        self.shards().any(|shard| shard.depth().is_some())
    }

    /// The `Channel ID`s one shard publishes on. See
    /// [`ShardFeeds::channel_ids`].
    pub fn channel_ids_on(&self, shard: usize) -> impl Iterator<Item = u8> + '_ {
        self.shard(shard)
            .into_iter()
            .flat_map(ShardFeeds::channel_ids)
    }

    /// A dropped fan-out member whose failure darkens this publisher, on any
    /// shard, any feed and any port role.
    #[must_use]
    pub fn dark_transmitter(&self) -> Option<String> {
        self.shards()
            .find_map(ShardFeeds::dark_transmitter)
            .map(str::to_owned)
    }

    /// Every fan-out member, on any shard, any feed and any port role, that is
    /// no longer being fed. See [`FeedPipeline::dropped_sinks`].
    #[must_use]
    pub fn dropped_sinks(&self) -> Vec<DroppedSink<'_>> {
        self.shards().flat_map(ShardFeeds::dropped_sinks).collect()
    }

    /// Every fan-out member, on any shard, and where it stands with its route.
    /// See [`FeedPipeline::route_states`].
    #[must_use]
    pub fn route_states(&self) -> Vec<RouteSink<'_>> {
        self.shards().flat_map(ShardFeeds::route_states).collect()
    }
}

/// One snapshot as it was captured and sent: what a caller logs and a test
/// asserts.
///
/// Not the framed messages, because the two depth feeds capture different
/// shapes: levels into a value the framing returns, orders into a buffer the
/// channel keeps. What both share is the framing a subscriber's recovery
/// reads, and that is this.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Captured {
    /// The instrument, as the runtime's handle.
    pub instrument: InstrumentRef,
    /// Its `Instrument ID` on the wire.
    pub instrument_id: u32,
    /// `Anchor Seq`: the mktdata datagram the book is true as of.
    pub anchor_seq: u64,
    /// `Last Instrument Seq`: the last delta's number at the capture, from
    /// which a subscriber resumes.
    pub last_instrument_seq: u32,
    /// `Snapshot ID`.
    pub snapshot_id: u32,
    /// The levels or orders written: `Total Levels` or `Total Orders`.
    pub count: u32,
}

impl Captured {
    fn levels(instrument: InstrumentRef, snapshot: &Snapshot) -> Self {
        Self {
            instrument,
            instrument_id: snapshot.begin.instrument_id,
            anchor_seq: snapshot.begin.anchor_seq,
            last_instrument_seq: snapshot.begin.last_instrument_seq,
            snapshot_id: snapshot.begin.snapshot_id,
            count: snapshot.begin.total_levels,
        }
    }

    fn orders(instrument: InstrumentRef, snapshot: &OrderSnapshot) -> Self {
        Self {
            instrument,
            instrument_id: snapshot.begin.instrument_id,
            anchor_seq: snapshot.begin.anchor_seq,
            last_instrument_seq: snapshot.begin.last_instrument_seq,
            snapshot_id: snapshot.begin.snapshot_id,
            count: snapshot.begin.total_orders,
        }
    }
}

/// How a capture is sent from its channel's slot.
#[derive(Debug, Clone, Copy)]
enum SendRule {
    /// Whole, in the capturing call, drawing nothing from the pacer: a
    /// recovery.
    Whole,
    /// What the channel's pacer allows on this publisher's monotonic clock,
    /// **read after the capture**, the rest on later ticks.
    ///
    /// After, because a capture of a deep book takes time. Read before, a
    /// 100 ms capture sends a tick's worth at the old reading, and the same
    /// tick's [`Publisher::pace_snapshots`] finds the pacer refilled at the new
    /// one and sends another: twice the burst at once.
    PacedOnClock,
    /// What the channel's pacer allows at this stated reading, the rest on
    /// later ticks: a replay's recorded time, which a capture does not move.
    PacedAt(u64),
}

/// Why a pulled snapshot did not reach the wire.
///
/// Four cases, because the caller does different things with them. An adapter
/// that is not ready is a slot to skip and come back to — one dormant
/// instrument rather than a restart loop — and it is deliberately not counted
/// as a lowering refusal, because an operator acts differently on *this
/// instrument's exponent is wrong* and *this instrument's book is still warming
/// up*. Collapsing the two would put the second in the bucket that sends
/// someone to look at reference data.
#[derive(Debug, thiserror::Error)]
pub enum SnapshotError {
    /// This publisher emits no feed with a snapshot port role.
    ///
    /// A caller's mistake rather than a runtime condition: a top-of-book
    /// publisher has no book state to serve and no port to serve it on.
    #[error("this publisher emits no feed that carries a snapshot port role")]
    NoDepthFeed,

    /// The adapter could not answer: a book that has not bootstrapped, or a
    /// handle it does not hold.
    #[error(transparent)]
    Adapter(#[from] dz_adapter_core::AdapterError),

    /// The framing refused it: an unknown handle, or the first level whose
    /// price or quantity the instrument's exponents cannot state exactly.
    #[error(transparent)]
    Lowering(#[from] LoweringError),

    /// The snapshot framed and did not send.
    #[error(transparent)]
    Egress(#[from] dz_publisher_egress::EgressError),

    /// A market-by-order recovery was sent and a datagram of it did not
    /// leave: the fan-out took it with `Ok` while an essential transmitter's
    /// send buffer was full or its route was down.
    ///
    /// Only a recovery is checked, because only a recovery releases a hold.
    /// Released on a recovery no subscriber received, the instrument's next
    /// delta would follow a reset with no snapshot behind it. The debt and
    /// its anchor are kept, and the next tick sends the recovery again.
    #[error(
        "a datagram of the recovery snapshot did not leave: the transmitter's send buffer was \
         full or its route was down; it is sent again on the next tick"
    )]
    NotDelivered,
}

/// Snapshots that were asked for and did not go out.
///
/// # Why these are counted at all
///
/// A refused snapshot is the one failure on this path that is invisible in
/// every other number. The datagram counters keep moving, the sequence series
/// stays dense, the heartbeat is on time, and the aggregate snapshot rate looks
/// normal because the *other* instruments are being served — while one
/// instrument's book never bootstraps and no subscriber can build it. The
/// refusal reached a log line and nothing else, and a log line 100 times a
/// second is not a record: it is what makes an operator turn the log off.
///
/// # Two counts, because the caller does two different things
///
/// [`AdapterError::NotReady`] is expected: the rotation has already stepped
/// past the instrument, it comes back on the next lap, and one dormant
/// instrument is not a feed whose snapshots stop. It is counted rather than
/// discarded precisely because *never ready* and *not ready yet* are the same
/// line — the difference is only visible as a number that stops growing or does
/// not.
///
/// Everything else is a refusal somebody has to act on: an exponent that cannot
/// state a level exactly, a handle the adapter does not hold, a socket that
/// refused the framed snapshot.
///
/// There is no metric family for either. The normative `dz_publisher_*` set is
/// closed by a governing playbook and has no home for a *snapshot that was not
/// taken* — `egress_errors_total` is about a datagram that failed to leave, and
/// a snapshot refused before framing never became one. Same answer as
/// [`Refusals`], for the same reason, and the exit report prints both.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SnapshotRefusals {
    /// The adapter's book had not bootstrapped, or its session had not
    /// authenticated: [`AdapterError::NotReady`].
    pub not_ready: u64,
    /// Every other refusal, on the framing, the adapter or the socket.
    pub refused: u64,
}

impl SnapshotRefusals {
    /// Count one refusal.
    ///
    /// An exhaustive match rather than a fallback branch, so that a cause
    /// added to [`SnapshotError`] has to be classified here instead of landing
    /// in whichever bucket a `_` named.
    fn record(&mut self, error: &SnapshotError) {
        match error {
            SnapshotError::Adapter(AdapterError::NotReady { .. }) => self.not_ready += 1,
            SnapshotError::Adapter(
                AdapterError::UnknownInstrument | AdapterError::Internal { .. },
            )
            | SnapshotError::NoDepthFeed
            | SnapshotError::Lowering(_)
            | SnapshotError::Egress(_)
            | SnapshotError::NotDelivered => self.refused += 1,
        }
    }

    #[must_use]
    pub const fn total(&self) -> u64 {
        self.not_ready + self.refused
    }
}

/// Lowering refusals, by the reason each is distinguishable under.
///
/// # There is no series for these, and this is why the numbers are here instead
///
/// `LoweringError::reason` keeps six reasons apart because an operator acts
/// differently on each: a value too precise for the exponent means the exponent
/// is wrong for that instrument, a value that is not a decimal means the
/// upstream changed its format, a value that does not fit means the field is too
/// narrow, a contract size that does not divide means the size is wrong or the
/// venue has started quoting on a finer grid than its own contract admits, an
/// unknown handle means the adapter is carrying one the table does not hold,
/// and a zero where the wire requires more means the adapter stated an event
/// the wire forbids, a reduction to nothing that should have been a cancel.
///
/// The normative `dz_publisher_*` set has no family for any of them, and the set
/// is closed by a governing playbook. Every candidate is worse than none:
/// `ingress_parse_errors_total` is about reading an upstream payload and its
/// four reasons do not include these, `egress_errors_total`'s five values are
/// about a datagram and a socket, and folding a scaling refusal into either
/// makes an existing panel mean two things in exactly the incident where it is
/// being read. `dz-publisher-egress` already met this and answered it the same
/// way — `EgressError::reason` returns `None` for the one failure the closed set
/// has no reason for, and keeps the failure distinguishable in the error.
///
/// The family now exists — `dz_publisher_lowering_refusals_total{reason}`, with
/// exactly these six values — and every refusal reaches it. The counts stay
/// because the exit report prints them, and because a number a process can read
/// back out of itself is what makes a test able to assert one without scraping.
///
/// It is a **proposed** addition to the normative set rather than one the
/// governing playbook already carries: the metrics crate keeps proposals in a
/// list of their own for exactly that reason, and each says so in its own help
/// text.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Refusals {
    /// An event naming a handle the instrument table does not hold: forged, or
    /// outliving its instrument's withdrawal.
    pub unknown_instrument: u64,
    /// The instrument's contract size does not divide the value exactly.
    pub inexact_contract: u64,
    /// More precision than the field's exponent can state: the instrument's,
    /// or for a perp-stats rate or notional the one the specification fixes.
    pub too_precise: u64,
    /// Not a decimal number in the accepted grammar.
    pub malformed: u64,
    /// Exact, and past what the wire's integer can hold.
    pub overflow: u64,
    /// Zero, where the specification requires more: an `OrderReduce`'s
    /// `New Quantity`.
    pub zero_quantity: u64,
}

impl Refusals {
    /// Count one refusal under its own reason.
    ///
    /// An exhaustive match over both enumerations rather than a lookup on
    /// `LoweringError::reason`'s token, so that a reason added on either side
    /// fails to compile here instead of being counted under whichever bucket a
    /// fallback branch named.
    fn record(&mut self, error: LoweringError, metrics: &PublisherMetrics) {
        // One match for both the count and the label, so the two cannot
        // disagree about which reason a refusal was. Splitting them into two
        // matches is how a series and a report come to tell different stories
        // about the same event.
        let reason = match error {
            LoweringError::UnknownInstrument => {
                self.unknown_instrument += 1;
                LoweringRefusalReason::UnknownInstrument
            }
            LoweringError::InexactContract { .. } => {
                self.inexact_contract += 1;
                LoweringRefusalReason::InexactContract
            }
            LoweringError::ZeroQuantity { .. } => {
                self.zero_quantity += 1;
                LoweringRefusalReason::ZeroQuantity
            }
            LoweringError::Scale { source, .. } => match source {
                ScaleError::TooPrecise { .. } => {
                    self.too_precise += 1;
                    LoweringRefusalReason::TooPrecise
                }
                ScaleError::Malformed => {
                    self.malformed += 1;
                    LoweringRefusalReason::Malformed
                }
                ScaleError::Overflow => {
                    self.overflow += 1;
                    LoweringRefusalReason::Overflow
                }
            },
        };
        metrics.lowering().refusal(reason);
    }

    /// Every reason and its count, in the tokens `LoweringError::reason` uses.
    #[must_use]
    pub const fn by_reason(&self) -> [(&'static str, u64); 6] {
        [
            ("unknown_instrument", self.unknown_instrument),
            ("inexact_contract", self.inexact_contract),
            ("too_precise", self.too_precise),
            ("malformed", self.malformed),
            ("overflow", self.overflow),
            ("zero_quantity", self.zero_quantity),
        ]
    }

    #[must_use]
    pub const fn total(&self) -> u64 {
        self.unknown_instrument
            + self.inexact_contract
            + self.too_precise
            + self.malformed
            + self.overflow
            + self.zero_quantity
    }
}

/// One step of the teardown, in the order it happens.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TeardownStep {
    /// Nothing more will arrive from upstream.
    IngressStopped,
    /// `Valid` is 0 and nothing further is admitted.
    AdmissionsClosed,
    /// The last `ManifestSummary`, carrying `Valid = 0`, is on every channel
    /// instance's refdata port, each describing its own shard's published set.
    FinalManifestSent,
    /// `EndOfSession` is on the mktdata port of every channel instance whose
    /// feed carries it. Order-intent's does not, and sends none.
    EndOfSessionSent,
    /// Every port role's open datagram has been sent.
    PortsFlushed,
    /// `dz_publisher_exit_reason_total` has moved.
    ExitRecorded,
}

impl TeardownStep {
    /// The order every teardown follows. Transcribed here so that a test
    /// asserts the sequence against a stated list rather than against whatever
    /// the code did.
    pub const ORDER: [Self; 6] = [
        Self::IngressStopped,
        Self::AdmissionsClosed,
        Self::FinalManifestSent,
        Self::EndOfSessionSent,
        Self::PortsFlushed,
        Self::ExitRecorded,
    ];
}

/// What a teardown did.
#[derive(Debug, Clone)]
pub struct Teardown {
    steps: Vec<TeardownStep>,
    exit: Exit,
}

impl Teardown {
    /// The steps, in the order they happened.
    #[must_use]
    pub fn steps(&self) -> &[TeardownStep] {
        &self.steps
    }

    /// Why the process is ending.
    #[must_use]
    pub const fn exit(&self) -> &Exit {
        &self.exit
    }
}

/// The composed publisher.
///
/// Generic over the state store and the clock, which is how the same wiring runs
/// against a real state directory and a real clock in production and against
/// [`MemoryStore`](dz_publisher_refdata::MemoryStore) and
/// [`ManualClock`](crate::ManualClock) in a test — with no `cfg(test)` anywhere
/// and no second implementation of anything.
pub struct Publisher<S: StateStore, K: Clock + Clone> {
    metrics: Arc<PublisherMetrics>,
    refdata: Registry<S, K>,
    clock: K,
    lowering: Lowering,
    /// Held for the life of the era and **never rebuilt**, because it carries
    /// `Per-Instrument Seq`. Rebuilding it mid-era restarts a sequence a
    /// subscriber reads as a channel reset.
    depth: DepthLowering,
    /// The market-by-order lowering, with its own `Per-Instrument Seq`, held
    /// and never rebuilt for the same reason. One serves every shard: its
    /// series is keyed by handle, and one table mints every handle.
    orders: OrderLowering,
    feeds: Feeds,
    idle: IdleGuard,
    consistency: ConsistencyGuard,
    /// One buffer for the life of the process; `definition_tick` clears and
    /// fills it.
    definitions: Vec<PublishedDefinition>,
    /// The same, for `strike_changes`.
    strike_changes: Vec<PublishedDefinition>,
    /// The counts already forwarded to the metric registry, so each tick
    /// forwards the delta.
    forwarded: Counts,
    refusals: Refusals,
    /// Snapshots asked for and not sent. See [`SnapshotRefusals`].
    snapshot_refusals: SnapshotRefusals,
    unroutable: u64,
    /// Liquidations the lowering refused whose trades were published alone.
    /// Each is also in `refusals`, under its reason. See
    /// [`Self::liquidations_refused`].
    liquidations_refused: u64,
    /// The instruments those refusals were on, each once, in the order first
    /// seen, with the first refusal's error. See
    /// [`Self::take_refused_liquidations`].
    refused_liquidations: Vec<(InstrumentRef, LoweringError)>,
    /// How many of `refused_liquidations` have been handed out.
    refused_liquidations_taken: usize,
    /// Stated `Batch ID`s replaced by the channel's last plus one. See
    /// [`Self::batch_ids_replaced`].
    batch_ids_replaced: u64,
    /// Order events dropped because their instrument was held for recovery.
    /// See [`Self::held_for_recovery`].
    held_for_recovery: u64,
    /// Instruments announced as discarded, each with the anchor its
    /// `InstrumentReset` promised. See [`Self::owed_snapshots`].
    owed: Vec<(InstrumentRef, u64)>,
    /// Which market-by-order instruments are held between their reset and
    /// the end of their recovery snapshot, by handle. Grown to the largest
    /// handle held: retained state bounded by the admitted set.
    held: Vec<bool>,
    /// The receive stamp of the payload currently being mapped, stated by the
    /// transport's wrapper before the adapter is handed anything and withdrawn
    /// when the mapping ends. `None` means no payload is in force — a snapshot
    /// pulled on the runtime's own cadence, a definition from the refdata
    /// cycle — and neither latency family is observed for those, because
    /// neither arrived from upstream.
    payload_recv_ts_ns: Option<u64>,
    /// Which venue clock this adapter's `source_ts_ns` values carry, read once
    /// at startup. `None` for a venue that publishes none, which is a real
    /// answer and not a missing one.
    venue_timestamp_kind: Option<TimestampKind>,
    /// Monotonic. When the adapter's listings were last drained.
    last_poll_ns: Option<u64>,
    /// One periodic snapshot rotation per shard, indexed as
    /// [`Feeds`] is. `None` in a slot is a shard whose depth block configures
    /// no cycle, which is a shard emitting recovery snapshots and no others.
    ///
    /// **One rotation per shard rather than one per publisher**, because
    /// `[[feed]] snapshot_cycle` is one full pass over the published set of the
    /// channel it is configured on. A single rotation shared across shards
    /// would give each shard's instruments a fraction of the configured rate —
    /// one part in the number of shards — so a subscriber joining mid-session
    /// on any one channel waits that many cycles for its book, while the key
    /// still reads as honoured.
    snapshots: Vec<Option<SnapshotRotation>>,
    /// Which shard the search for a due snapshot starts at. See
    /// [`Publisher::due_snapshot`].
    snapshot_cursor: usize,
    /// The process's periodic snapshot budget, in bytes on the wire. Every
    /// shard's rotation draws on it. See [`crate::budget`].
    snapshot_budget: SnapshotBudget,
    /// Ticks that spent the budget with a periodic snapshot still due. See
    /// [`Publisher::snapshot_schedule_overruns`].
    snapshot_schedule_overruns: u64,
    /// [`Publisher::snapshot_laps_late`] as last carried to its counter, so
    /// the counter moves by what changed and never twice for one lap.
    laps_late_counted: u64,
    /// When the periodic snapshot step last ran, on its own timeline, so a
    /// stall of the loop is told to the rotations. See
    /// [`Publisher::note_loop_gap`].
    last_snapshot_step_ns: Option<u64>,
    /// Per instrument, by admission index, whether its last periodic group
    /// stayed in flight past the call that captured it. `None` until one is
    /// captured. See [`Publisher::committed_beyond_budget`].
    group_stays: Vec<Option<bool>>,
    /// [`Publisher::snapshot_laps_held`] as last carried to its counter, so
    /// the counter moves by what changed and never twice for one lap.
    laps_held_counted: u64,
    /// The threaded input model's sending rule: top-of-book packs, and its
    /// datagram leaves at the end of the batch it was packed in. See
    /// [`Self::send_live_per_batch`].
    live_per_batch: bool,
    /// Under the threaded model, a trade on a shard with both feeds is named
    /// by a token on both, so depth measures it only if top-of-book's copy
    /// did not leave. The next token.
    next_trade_token: u64,
    /// Top-of-book's outcome for each named trade whose datagram has been
    /// decided: whether it left. Kept at a batch's end only for trades whose
    /// depth copy is still packed, and cleared when everything is sent.
    trade_outcomes: std::collections::HashMap<u64, bool>,
    /// Depth fallbacks that left before their top-of-book copy was decided:
    /// arrival, `Send Timestamp`, token, and whether depth's own route was up.
    deferred_fallbacks: Vec<(crate::pipeline::Arrival, u64, u64, bool)>,
    seeded: bool,
}

impl<S: StateStore, K: Clock + Clone> Publisher<S, K> {
    /// Compose a publisher over an opened reference-data registry and the built
    /// send paths.
    ///
    /// Both are arguments and neither is opened here, which is the whole reason
    /// the composition is testable: the registry arrives having already claimed
    /// its state directory (or a memory store standing in for one), and the send
    /// paths arrive holding fan-outs whose members may be recording sinks rather
    /// than sockets.
    ///
    /// **One registry serves every channel instance**, and that is right rather
    /// than a simplification. `Instrument ID` identity is the one thing there
    /// can only be one of, so two registries would be two ID spaces and a
    /// published ID would resolve to two different definitions. What is per
    /// shard is inside that one registry — the published membership, the
    /// `Manifest Seq` that describes it and the pacer that emits it — because
    /// those are properties of a channel and the identity is a property of the
    /// process.
    ///
    /// **No `Source ID` here.** It is each shard's, held by the registry's
    /// shard configuration and set on every instrument at admission, so the
    /// lowering reads it off the instrument a message names. Two shards may
    /// publish two matching engines through this one publisher, and the one ID
    /// space is what keeps `(Channel ID, Instrument ID)` unique when they share
    /// a `Channel ID`.
    #[must_use]
    pub fn new(
        metrics: Arc<PublisherMetrics>,
        refdata: Registry<S, K>,
        clock: K,
        feeds: Feeds,
        idle_guard: std::time::Duration,
    ) -> Self {
        // One per shard, in the send paths' own order, so that the rotation at
        // an index and the shard at that index are the same channel instance,
        // whichever depth feed the shard carries. A
        // shard that carries no depth block, or one whose block states no
        // cycle, holds `None` rather than being left out: leaving it out would
        // shift every later shard's rotation onto another shard's instruments.
        let snapshots = feeds
            .shards()
            .map(|shard| {
                shard
                    .depth()
                    .and_then(DepthPipeline::snapshot_cycle)
                    .map(SnapshotRotation::new)
            })
            .collect();
        // Each rotation's cycle, for one alert rule over every channel, and
        // when it was composed, which stands for its last pass until one
        // closes: a rotation that never completes one is then seen to age.
        let composed_at = clock.unix_ns() as f64 / 1e9;
        for depth in feeds.shards().filter_map(ShardFeeds::depth) {
            if let Some(cycle) = depth.snapshot_cycle() {
                let channel = metrics.channel();
                let (source_id, feed, channel_id) =
                    (depth.source_id().get(), depth.feed(), depth.channel_id());
                channel.set_snapshot_cycle(source_id, feed, channel_id, cycle.as_secs_f64());
                channel.set_snapshot_last_pass(source_id, feed, channel_id, composed_at);
            }
        }
        Self {
            metrics,
            refdata,
            clock,
            lowering: Lowering::new(),
            depth: DepthLowering::new(),
            orders: OrderLowering::new(),
            feeds,
            idle: IdleGuard::new(idle_guard),
            consistency: ConsistencyGuard::new(),
            definitions: Vec::new(),
            strike_changes: Vec::new(),
            forwarded: Counts::default(),
            refusals: Refusals::default(),
            snapshot_refusals: SnapshotRefusals::default(),
            unroutable: 0,
            liquidations_refused: 0,
            refused_liquidations: Vec::new(),
            refused_liquidations_taken: 0,
            batch_ids_replaced: 0,
            held_for_recovery: 0,
            owed: Vec::new(),
            held: Vec::new(),
            payload_recv_ts_ns: None,
            venue_timestamp_kind: None,
            last_poll_ns: None,
            snapshots,
            snapshot_cursor: 0,
            snapshot_budget: SnapshotBudget::new(DEFAULT_SNAPSHOT_BUDGET),
            snapshot_schedule_overruns: 0,
            laps_late_counted: 0,
            last_snapshot_step_ns: None,
            group_stays: Vec::new(),
            laps_held_counted: 0,
            live_per_batch: false,
            next_trade_token: 0,
            trade_outcomes: std::collections::HashMap::new(),
            deferred_fallbacks: Vec::new(),
            seeded: false,
        }
    }

    /// Set the process's periodic snapshot budget: `[egress]
    /// snapshot_budget`, in bytes per second across every channel.
    ///
    /// Fixed at composition, before anything is sent, as
    /// [`send_live_per_batch`](Self::send_live_per_batch) is. Absent, it is
    /// [`DEFAULT_SNAPSHOT_BUDGET`]. See [`crate::budget`].
    pub fn set_snapshot_budget(&mut self, bytes_per_second: std::num::NonZeroU64) {
        self.snapshot_budget = SnapshotBudget::new(bytes_per_second);
    }

    /// The process's periodic snapshot budget, in bytes per second.
    #[must_use]
    pub const fn snapshot_budget(&self) -> u64 {
        self.snapshot_budget.rate_per_s()
    }

    /// Send live messages per batch, as the threaded input model does.
    ///
    /// Top-of-book quotes and trades then pack into their channel instance's
    /// open datagram as market-by-price's live messages always have, a
    /// datagram leaves when the next message would not fit, and the end of
    /// every batch sends it: [`batch_applied`](BatchSink::batch_applied) when
    /// more is queued, [`drained`](EventSink::drained) when the queue is empty.
    ///
    /// **A feed with a live hold keeps it.** Depth, order-intent and
    /// perp-stats send at the drain, the MTU, the tick, a batch boundary or
    /// [`MAX_LIVE_HOLD`], as they do inline, and `batch_applied` leaves their
    /// datagrams open. Sent at every batch end instead, a market-by-order
    /// datagram carried 6.0 messages where inline carried 14.8 (#327).
    ///
    /// Fixed at composition from the venue's variant, and never undone. An
    /// inline venue does not call it, and keeps one top-of-book datagram per
    /// message: its drain is the input running dry, which a busy connection
    /// may not do, and the feeds already live on it must see no change.
    pub fn send_live_per_batch(&mut self) {
        self.live_per_batch = true;
        for shard in 0..self.feeds.shard_count() {
            if let Some(pipeline) = self.feeds.top_of_book_on_mut(shard) {
                pipeline.pack_live();
            }
        }
    }

    /// The instruments owing a recovery snapshot, each with the anchor its
    /// reset promised, drained.
    ///
    /// **The anchor travels with the debt, and that is not an optimisation.**
    /// The specification obliges a snapshot with `Anchor Seq` *equal to* the
    /// value the reset named — not equal to wherever the feed has reached by
    /// the time the book is captured. Those differ by at least one, because the
    /// reset's own datagram advanced the sequence, and a snapshot anchored a
    /// number later is one a subscriber discards: it records the reset's anchor
    /// as the minimum it will accept. The instrument would then wait forever,
    /// having been told to expect something that never came.
    ///
    /// Draining rather than reading, and keeping the **latest** anchor for an
    /// instrument owed twice: the second reset supersedes the first, and a
    /// snapshot at the older anchor is one the second reset has already told
    /// subscribers to discard.
    ///
    /// [`recover_owed`](Self::recover_owed) drains this and serves it, and is
    /// what releases a market-by-order hold. A caller that drains it itself
    /// leaves any such instrument held.
    pub fn owed_snapshots(&mut self) -> Vec<(InstrumentRef, u64)> {
        let mut owed = std::mem::take(&mut self.owed);
        // Instrument ascending, anchor **descending**, so the first entry for
        // each instrument is its latest reset — which is the one `dedup_by_key`
        // keeps. Sorting both ascending would keep the earliest anchor, the one
        // the later reset has already told subscribers to discard.
        owed.sort_unstable_by_key(|(instrument, anchor)| (*instrument, std::cmp::Reverse(*anchor)));
        owed.dedup_by_key(|(instrument, _)| *instrument);
        owed
    }

    /// Capture and send every owed recovery snapshot, each whole, at the
    /// anchor its reset promised. Returns the refusals, each already counted,
    /// for the caller to report.
    ///
    /// **Market-by-order keeps a refused debt.** Its instrument is held until
    /// the recovery's end leaves, so a dropped debt would hold it for the
    /// rest of the process. The anchor stays valid while nothing for the
    /// instrument is sent, so the next call retries at the same one. A later
    /// reset supersedes it, as [`owed_snapshots`](Self::owed_snapshots) says.
    /// On success the hold is released, and only when every datagram of the
    /// recovery left: the fan-out answers `Ok` for one its essential
    /// transmitter lost to a full buffer or a route that is down, and a hold
    /// released on a recovery nobody received lets the next delta follow a
    /// reset with no snapshot behind it. Such a recovery is
    /// [`SnapshotError::NotDelivered`], and its debt is kept as for any
    /// refusal.
    ///
    /// **Market-by-price drops a refused debt**, as it always has: nothing is
    /// held, and the next consistency check announces the instrument again.
    ///
    /// **Sent whole, in this call.** If a recovery spread over ticks, an event
    /// for its instrument between the capture and the end could neither be
    /// sent, because the instrument is held, nor dropped, because the
    /// captured book lacks it. It draws nothing from the channel's pacer.
    ///
    /// **It waits for a snapshot in flight on its channel**, whichever
    /// instrument's: groups never interleave on one channel, and an order
    /// capture would overwrite the buffer the one in flight is sent from. The
    /// debt stays owed at its anchor, the instrument stays held, and nothing
    /// is counted; the call after that snapshot's end serves it. A periodic
    /// snapshot of the same instrument completes first, and subscribers
    /// discard it on its anchor, which is older than the reset's.
    ///
    /// A held instrument withdrawn before its recovery has its debt and its
    /// hold dropped: it has left the manifest, and the capture would refuse
    /// it on every call.
    ///
    /// `dz_publisher_book_recovery_total` moves here, for both depth feeds:
    /// `success` once the snapshot's end has been sent, `failed` for a
    /// capture or a send that refused.
    pub fn recover_owed(&mut self, adapter: &dyn Adapter) -> Vec<SnapshotError> {
        let mut refused = Vec::new();
        for (instrument, anchor) in self.owed_snapshots() {
            let shard = self.shard_of(instrument);
            if shard.is_none() && self.is_held(instrument) {
                self.release(instrument);
                continue;
            }
            let busy = shard
                .and_then(|shard| self.feeds.depth_on(shard))
                .is_some_and(DepthPipeline::snapshot_in_flight);
            if busy {
                self.owed.push((instrument, anchor));
                continue;
            }
            let orders = shard.is_some_and(|shard| self.feeds.market_by_order_on(shard).is_some());
            let undelivered_before = self.recovery_undelivered(shard);
            let outcome = match self.snapshot_anchored_at(adapter, instrument, anchor) {
                Ok(_) if orders && self.recovery_undelivered(shard) != undelivered_before => {
                    let error = SnapshotError::NotDelivered;
                    self.snapshot_refusals.record(&error);
                    Err(error)
                }
                outcome => outcome,
            };
            match outcome {
                Ok(_) => {
                    self.metrics.book().recovery(RecoveryOutcome::Success);
                    self.release(instrument);
                }
                Err(error) => {
                    self.metrics.book().recovery(RecoveryOutcome::Failed);
                    if orders {
                        self.owed.push((instrument, anchor));
                    }
                    refused.push(error);
                }
            }
        }
        refused
    }

    /// How many snapshot datagrams a shard's market-by-order feed has sent
    /// and not delivered, for [`recover_owed`](Self::recover_owed) to read
    /// either side of a recovery. Zero for any other shard.
    fn recovery_undelivered(&self, shard: Option<usize>) -> u64 {
        shard
            .and_then(|shard| self.feeds.market_by_order_on(shard))
            .map_or(0, FeedPipeline::snapshot_undelivered)
    }

    /// Read the adapter's venue-timestamp declaration, once, at startup.
    ///
    /// Once rather than per event because it is a property of the adapter and
    /// not of a message — which is also this boundary's limit: a venue exposing
    /// a matching-engine stamp on trades and a gateway stamp on quotes cannot
    /// say which an individual event used, so the gauge that counts how many
    /// kinds are available can only ever read 0 or 1 through here.
    pub fn declare_venue_timestamps(&mut self, adapter: &dyn Adapter) {
        self.venue_timestamp_kind = adapter.source_timestamp_kind().map(timestamp_kind);
        self.metrics
            .latency()
            .set_venue_timestamps_available(i64::from(self.venue_timestamp_kind.is_some()));
    }

    /// Drain the adapter's listings if the poll is due.
    ///
    /// The adapter is an argument rather than a field, for the same reason the
    /// instrument table is an argument to the lowering:
    /// [`dz_ingress_core::Driver`] holds the adapter mutably for as long as it
    /// is driving, so a publisher that also held one could never poll. Passing
    /// it in at the two call sites that need it — this one and
    /// [`Self::snapshot`] — is what lets the driver keep its borrow.
    ///
    /// Due means [`LISTING_POLL`] has passed on this publisher's monotonic
    /// clock since the last poll, or none has run yet. Returns whether the
    /// listings were drained.
    pub fn poll_listings(&mut self, adapter: &mut dyn Adapter) -> bool {
        let now_ns = dz_publisher_refdata::Clock::monotonic_ns(&self.clock);
        let due = self
            .last_poll_ns
            .is_none_or(|last| now_ns.saturating_sub(last) >= nanos(LISTING_POLL));
        if !due {
            return false;
        }
        self.poll_listings_now(adapter);
        true
    }

    /// Drain the adapter's listings now, whether or not
    /// [`poll_listings`](Self::poll_listings) would call the poll due.
    ///
    /// For a run whose schedule is not this publisher's clock. A replay of a
    /// recording polls on recorded time, once per [`LISTING_POLL`] of it, so
    /// which payloads find their instrument admitted is a property of the
    /// recording. On this clock it would be a property of how fast the host
    /// ran the replay. The gate's own timer restarts from here too.
    pub fn poll_listings_now(&mut self, adapter: &mut dyn Adapter) {
        self.last_poll_ns = Some(dz_publisher_refdata::Clock::monotonic_ns(&self.clock));
        // Through the registry's own `poll`, and not by handing it over as the
        // sink: that is what makes this call one advance of a shard's
        // `Manifest Seq` however many instruments it admitted or withdrew
        // there. Handed over bare, each of them would advance it.
        let before = self.manifest_seqs();
        self.refdata
            .poll(|listings| adapter.poll_listings(listings));
        // The seed limit gives way to the cap, and the manifest becomes
        // `Valid`, once — and only after the *first* poll has returned. Calling
        // it earlier would spend the headroom the cap leaves above the seed on
        // whatever the venue happened to list first.
        if !self.seeded {
            self.refdata.seeding_complete();
            self.seeded = true;
        }
        self.send_advanced_manifests(&before);
    }

    /// Each shard's `Manifest Seq`, in shard order.
    fn manifest_seqs(&self) -> Vec<Option<u16>> {
        (0..self.feeds.shard_count())
            .map(|index| {
                let name = self.feeds.shard_name(index)?;
                self.refdata.manifest_seq(name)
            })
            .collect()
    }

    /// Send the manifest of every shard whose `Manifest Seq` a poll advanced,
    /// now and not at its cadence.
    ///
    /// One poll is one advance, and that only reaches a subscriber as a step of
    /// one if a manifest leaves between two advances. The listings poll runs
    /// every [`LISTING_POLL`] and a manifest every `manifest_cadence`, which an
    /// operator may set longer: at 5 s, three polls that each changed the set
    /// took consecutive manifests from 1 to 4. Sending the summary with the
    /// advance makes the step one whatever the cadence is.
    ///
    /// It also puts the summary ahead of the definitions tagged with the new
    /// sequence. The poll runs before the tick that packs them, and a
    /// subscriber discards a definition tagged with a sequence it has not been
    /// told.
    ///
    /// The cadence restarts from here, as it does for any manifest sent, so
    /// this adds no manifest to a quiet channel and at most one per poll to a
    /// changing one.
    fn send_advanced_manifests(&mut self, before: &[Option<u16>]) {
        let now_mono = dz_publisher_refdata::Clock::monotonic_ns(&self.clock);
        let now_unix = self.clock.unix_ns();
        for (index, before) in before.iter().enumerate() {
            let Some(name) = self.feeds.shard_name(index) else {
                continue;
            };
            if self.refdata.manifest_seq(name) == *before {
                continue;
            }
            let Some(manifest) = self.refdata.manifest(name) else {
                continue;
            };
            let Some(shard) = self.feeds.shard_mut(index) else {
                continue;
            };
            if let Some(pipeline) = shard.top_of_book_mut() {
                let _ = pipeline.send_manifest(&manifest, now_mono, now_unix);
            }
            if let Some(pipeline) = shard.depth_mut() {
                let _ = pipeline.send_manifest(&manifest, now_mono, now_unix);
            }
            // An intent names an instrument the poll just admitted as soon as
            // the next payload arrives. Left to the cadence, it would leave on
            // a channel whose last manifest still counts the set without it.
            if let Some(pipeline) = shard.order_intent_mut() {
                let _ = pipeline.send_manifest(&manifest, now_mono, now_unix);
            }
            // Perp-stats' next pass counts against this manifest's
            // `Instrument Count`, so a listing between two polls must reach
            // its subscribers before the pass that includes it.
            if let Some(pipeline) = shard.perp_stats_mut() {
                let _ = pipeline.send_manifest(&manifest, now_mono, now_unix);
            }
        }
    }

    /// One pass over everything that is a question of *when*.
    ///
    /// Returns the exit a guard decided on, if one did. Called from a loop whose
    /// interval does not matter: every cadence in here is read off the clock as
    /// a debt rather than counted in ticks, which is what
    /// [`DefinitionPacer`](dz_publisher_refdata::DefinitionPacer) does too, so a
    /// runtime ticking every 10ms and one ticking every 250ms lap the definition
    /// set in the same time and neither can be made to burst by ticking slowly.
    ///
    /// The definition tick is drained **once per shard** and packed onto every
    /// feed of that shard. Per shard is the unit, and both neighbouring
    /// choices are wrong in opposite directions: draining per feed would ask
    /// that shard's pacer for the lap's debt once for each feed carrying it and
    /// emit that many times as much of the set per tick, which is the burst the
    /// pacer exists to prevent arriving through the caller, while draining once
    /// for the process would share one lap's debt out over every channel and
    /// leave each one's definitions arriving at a fraction of the cycle it
    /// configured.
    #[must_use]
    pub fn tick(&mut self) -> Option<Exit> {
        // Before anything is sent, the backstop flush included: a registry that
        // faulted may hold IDs a poll minted and could not make durable, and a
        // definition, a manifest or a datagram naming one is what the fault
        // exists to prevent.
        if let Some(exit) = self.refdata_fault_exit() {
            return Some(exit);
        }
        // The backstop for a live datagram the input never drained on.
        self.flush_live();
        let now_mono = dz_publisher_refdata::Clock::monotonic_ns(&self.clock);
        let now_unix = self.clock.unix_ns();

        for index in 0..self.feeds.shard_count() {
            let Some(name) = self.feeds.shard_name(index) else {
                continue;
            };
            // What a changed strike owes, and then what the cycle owes. The two
            // are independent: if the cycle's cursor is on an instrument whose
            // strike just changed, both hand it out and its pair leaves twice
            // in this tick, which is two transmissions of the same definition
            // and harmless.
            self.refdata.strike_changes(name, &mut self.strike_changes);
            self.refdata.definition_tick(name, &mut self.definitions);
            // A shard the reference-data owner has no published set for cannot
            // come out of one document, because the send paths and the registry
            // are configured from the same blocks. If it ever did, a manifest
            // composed from another shard's set would be a false statement
            // about this channel's `Instrument Count`, so nothing is the honest
            // answer.
            let Some(manifest) = self.refdata.manifest(name) else {
                continue;
            };
            if let Some(shard) = self.feeds.shard_mut(index) {
                let owed = Owed {
                    strike_changes: &self.strike_changes,
                    cycle: &self.definitions,
                };
                shard.tick(owed, &manifest, now_mono, now_unix);
            }
        }

        self.forward_counts();
        self.check_consistency();

        // The consistency guard is read first, deliberately. A transmitter
        // whose failure darkens this publisher *explains* publish silence, so
        // reporting the idle guard instead would send an operator to look at the
        // mapping when the socket is the answer.
        self.consistency
            .check()
            .or_else(|| self.idle.check(now_mono))
    }

    /// Pull one instrument's book from the adapter, frame it, and send it on the
    /// snapshot port role.
    ///
    /// **Pulled rather than pushed.** The cadence, the rotation across
    /// instruments and the framing belong to the runtime because they are what a
    /// subscriber's recovery depends on; the book belongs to the adapter because
    /// it is the venue's microstructure. So the runtime asks.
    ///
    /// **The `Depth Bound` is not a parameter**, and that is the point: it is
    /// whatever [`Adapter::snapshot`] returned. A bound this method accepted
    /// would be one its callers had to supply, and the value a caller with no
    /// book reaches for is `0` — which on the wire is a positive claim that the
    /// snapshot carries the complete book. See
    /// [`DepthBound`].
    ///
    /// The cadence is still the caller's, but there is now a rotation to
    /// call: [`periodic_snapshot`](Self::periodic_snapshot) drives `[[feed]]
    /// snapshot_cycle`.
    ///
    /// **Captured once, sent at the channel's rate.** The book is read now and
    /// held in the channel's slot, and this call sends what the channel's
    /// pacer allows on this publisher's clock: the whole of a snapshot of at
    /// most one tick's worth of datagrams, 8 at the default rate. The rest is
    /// sent by [`pace_snapshots`](Self::pace_snapshots) on later ticks. The
    /// anchor, `Last Instrument Seq` and `Snapshot ID` are fixed here
    /// however long the send takes. A capture that finds its channel's slot
    /// busy sends the snapshot in flight whole first, so groups never
    /// interleave, and charges it to the pacer, so this capture waits for the
    /// debt; the tick body never asks for one, because the rotation waits for
    /// the slot.
    ///
    /// **The shard's depth feed decides the shape.** Market-by-price pulls
    /// [`Adapter::snapshot`] and anchors at the next mktdata number, as it
    /// always has. Market-by-order pulls [`Adapter::snapshot_orders`] into the
    /// channel's own buffer and anchors at the last mktdata datagram sent; see
    /// [`FeedPipeline::capture_anchor`].
    ///
    /// Returns what was captured, so a caller can log the count and a test can
    /// assert the framing.
    ///
    /// # Errors
    ///
    /// [`SnapshotError`], which keeps four causes apart. Nothing partial is
    /// framed: an incomplete snapshot is worse than none, because a subscriber
    /// cannot tell a refused level from a lost one.
    pub fn snapshot(
        &mut self,
        adapter: &dyn Adapter,
        instrument: InstrumentRef,
    ) -> Result<Captured, SnapshotError> {
        self.snapshot_paced(adapter, instrument, SendRule::PacedOnClock)
    }

    /// [`snapshot`](Self::snapshot), with the channel's pacer read as `send`
    /// says: on this publisher's clock after the capture, or at a reading on
    /// the rotation's own timeline, which is recorded time in a replay.
    fn snapshot_paced(
        &mut self,
        adapter: &dyn Adapter,
        instrument: InstrumentRef,
        send: SendRule,
    ) -> Result<Captured, SnapshotError> {
        // The point in the live feed this book state is true as of, which is
        // what tells a subscriber which live messages to apply after it and
        // which to discard — read off **this instrument's own shard**. Another
        // shard's market-by-price send path is another channel instance's
        // sequence series, and the subscriber compares the anchor against the
        // numbers it has seen on its own channel: anchored from the wrong shard
        // it is a wrong answer rather than a late one.
        let shard = match self.depth_shard(instrument) {
            Ok(shard) => shard,
            Err(error) => {
                self.snapshot_refusals.record(&error);
                return Err(error);
            }
        };
        let now_mono = dz_publisher_refdata::Clock::monotonic_ns(&self.clock);
        let now_unix = self.clock.unix_ns();
        let anchor = shard
            .and_then(|shard| self.feeds.depth_on_mut(shard))
            .and_then(|depth| match depth {
                DepthPipeline::MarketByPrice(pipeline) => {
                    pipeline.anchor_sequence(now_mono, now_unix)
                }
                DepthPipeline::MarketByOrder(pipeline) => {
                    pipeline.capture_anchor(now_mono, now_unix)
                }
            })
            .unwrap_or(0);
        self.settle_live(shard);
        self.capture_counted(adapter, instrument, anchor, send)
    }

    /// The recovery snapshot an [`InstrumentReset`] obliged, at the anchor that
    /// reset promised.
    ///
    /// **Not the live sequence.** A subscriber records the reset's anchor as
    /// the minimum `Anchor Seq` it will accept for that instrument, so a
    /// snapshot captured later and anchored where the feed has since reached
    /// is one it discards — leaving the instrument waiting for something that
    /// already went past. The anchor comes from
    /// [`owed_snapshots`](Self::owed_snapshots), which carries it for exactly
    /// this reason.
    ///
    /// **Sent whole, in this call**, and drawing nothing from the channel's
    /// pacer: a recovery's instrument is held until its end leaves. See
    /// [`recover_owed`](Self::recover_owed).
    ///
    /// # Errors
    ///
    /// As [`snapshot`](Self::snapshot).
    pub fn snapshot_anchored_at(
        &mut self,
        adapter: &dyn Adapter,
        instrument: InstrumentRef,
        anchor: u64,
    ) -> Result<Captured, SnapshotError> {
        self.capture_counted(adapter, instrument, anchor, SendRule::Whole)
    }

    /// [`capture_and_send`](Self::capture_and_send), counted.
    ///
    /// **Counted here rather than by the caller**, because every entry point
    /// reaches this one and a count a caller has to remember to take is a
    /// count that is missing from whichever path was added last. See
    /// [`SnapshotRefusals`].
    fn capture_counted(
        &mut self,
        adapter: &dyn Adapter,
        instrument: InstrumentRef,
        anchor: u64,
        send: SendRule,
    ) -> Result<Captured, SnapshotError> {
        let outcome = self.capture_and_send(adapter, instrument, anchor, send);
        if let Err(error) = &outcome {
            self.snapshot_refusals.record(error);
        }
        outcome
    }

    /// The capture and the framing into the channel's slot, then the send
    /// `send` asks for, with the counting left to
    /// [`capture_counted`](Self::capture_counted).
    fn capture_and_send(
        &mut self,
        adapter: &dyn Adapter,
        instrument: InstrumentRef,
        anchor: u64,
        send: SendRule,
    ) -> Result<Captured, SnapshotError> {
        let now_unix = self.clock.unix_ns();
        let shard = self.depth_shard(instrument)?;
        let mut depth = shard.and_then(|shard| self.feeds.depth_on_mut(shard));
        // One snapshot in flight per channel. Whoever captured while the slot
        // is busy gets the one in flight finished first, whole, so its group
        // ends before this one begins and an order capture does not clear
        // the buffer it is sent from. The finish is charged to the pacer, so
        // this capture's own send waits for the debt.
        if let Some(depth) = depth.as_mut() {
            depth.finish_snapshot(now_unix)?;
        }
        let captured = if let Some(DepthPipeline::MarketByOrder(pipeline)) = depth {
            // Into the channel's own buffer, which the framer clears and
            // fills and the slot sends from. The capture is one call to the
            // adapter, in this body, so the book, the anchor and
            // `Last Instrument Seq` describe one point, however many ticks
            // the send then takes.
            let mut framer = self.orders.open_snapshot(
                self.refdata.instruments(),
                instrument,
                anchor,
                now_unix,
                pipeline.capture_buffer(),
            )?;
            adapter.snapshot_orders(instrument, &mut framer)?;
            let snapshot = framer.finish()?;
            pipeline.hold_order_snapshot(snapshot);
            Captured::orders(instrument, &snapshot)
        } else {
            let mut framer = self.depth.open_snapshot(
                self.refdata.instruments(),
                instrument,
                anchor,
                now_unix,
            )?;
            // The adapter's refusal is carried through rather than folded
            // into a lowering refusal; see `SnapshotError`. What it returns
            // instead of a refusal is the depth the levels it just wrote were
            // drawn from, which is the one field of the framing that is the
            // venue's.
            let depth_bound: DepthBound = adapter.snapshot(instrument, &mut framer)?;
            let snapshot = framer.finish(depth_bound)?;
            let captured = Captured::levels(instrument, &snapshot);
            depth
                .and_then(DepthPipeline::market_by_price_mut)
                .expect(
                    "the framing resolved this instrument, so it is on a shard with a depth feed",
                )
                .hold_snapshot(snapshot);
            captured
        };
        // The clocks are read again: the capture took time, and the datagrams
        // leave now. Live, the pacer reads the same instant, so the tick's
        // later `pace_snapshots` finds it as this send left it.
        let now_mono = dz_publisher_refdata::Clock::monotonic_ns(&self.clock);
        let now_unix = self.clock.unix_ns();
        let depth = shard
            .and_then(|shard| self.feeds.depth_on_mut(shard))
            .expect("a snapshot was captured, so its shard has a depth feed");
        // A recovery is sent whole and charged to nothing: its exemption is
        // its own, not a finish's debt. A paced send is charged to the
        // process's snapshot budget, by the bytes that left.
        let paced = match send {
            SendRule::Whole => {
                depth.send_recovery(now_unix)?;
                None
            }
            SendRule::PacedOnClock => depth.pace_snapshot(now_mono, now_unix)?,
            SendRule::PacedAt(now_ns) => depth.pace_snapshot(now_ns, now_unix)?,
        };
        if let Some(progress) = paced {
            self.snapshot_budget.charge(progress.bytes as u64);
        }
        Ok(captured)
    }

    /// Send what every channel's pacer allows of its snapshot in flight, on
    /// this publisher's monotonic clock. Returns the refusals, each already
    /// counted, for the caller to report.
    ///
    /// The tick body's last snapshot step, after the recoveries and the
    /// periodic captures: each channel's slot leaves at its own rate, in
    /// parallel with every other's. See [`crate::pacing`]. What leaves is
    /// charged to the process's snapshot budget but not refused by it: the
    /// group was admitted when it was captured, and holding its rest back
    /// would stretch a group a subscriber is already assembling. A debt it
    /// leaves holds back the next tick's captures instead. See
    /// [`crate::budget`].
    pub fn pace_snapshots(&mut self) -> Vec<SnapshotError> {
        let now_mono = dz_publisher_refdata::Clock::monotonic_ns(&self.clock);
        self.pace_snapshots_at(now_mono)
    }

    /// Send every channel's snapshot in flight to its end, whole, charging
    /// each to its channel's pacer as every finish does. Returns the
    /// refusals, each already counted.
    ///
    /// For the last tick of a replay, after which the run ends: see
    /// [`Snapshots::Drain`](crate::run::Snapshots::Drain). A recovery owed on
    /// a channel whose slot this frees is served by the next
    /// [`recover_owed`](Self::recover_owed).
    pub fn finish_snapshots(&mut self) -> Vec<SnapshotError> {
        let now_unix = self.clock.unix_ns();
        let mut refused = Vec::new();
        for shard in 0..self.feeds.shard_count() {
            let Some(depth) = self.feeds.depth_on_mut(shard) else {
                continue;
            };
            if let Err(error) = depth.finish_snapshot(now_unix) {
                let error = SnapshotError::Egress(error);
                self.snapshot_refusals.record(&error);
                refused.push(error);
            }
        }
        refused
    }

    /// [`pace_snapshots`](Self::pace_snapshots), with the pacers read at
    /// `now_ns` rather than on this publisher's clock.
    ///
    /// For a replay, which paces on recorded time so that where each snapshot
    /// datagram falls between the payloads is a property of the recording,
    /// as [`periodic_snapshot_at`](Self::periodic_snapshot_at) is. The
    /// datagrams are still stamped on this publisher's clock.
    ///
    /// A send that refuses abandons its snapshot and frees the slot; it is
    /// counted as a refused snapshot.
    pub fn pace_snapshots_at(&mut self, now_ns: u64) -> Vec<SnapshotError> {
        let now_unix = self.clock.unix_ns();
        let mut refused = Vec::new();
        for shard in 0..self.feeds.shard_count() {
            let Some(depth) = self.feeds.depth_on_mut(shard) else {
                continue;
            };
            match depth.pace_snapshot(now_ns, now_unix) {
                Ok(Some(progress)) => self.snapshot_budget.charge(progress.bytes as u64),
                Ok(None) => {}
                Err(error) => {
                    let error = SnapshotError::Egress(error);
                    self.snapshot_refusals.record(&error);
                    refused.push(error);
                }
            }
        }
        refused
    }

    /// Which shard's depth send path serves an instrument's snapshots.
    ///
    /// `Ok(None)` is a handle the published set does not hold, and it is
    /// deliberately not refused here: the framing below refuses it as an
    /// unknown instrument, which is the reason an operator acts on. What is
    /// refused here is a publisher whose blocks for that instrument's shard
    /// carry no depth feed — that shard has no book to serve and no port to
    /// serve it on, whatever the other shards carry, and it is
    /// [`SnapshotError::NoDepthFeed`] per shard for the same reason it was ever
    /// per publisher.
    ///
    /// # Errors
    ///
    /// [`SnapshotError::NoDepthFeed`], and nothing else.
    fn depth_shard(&self, instrument: InstrumentRef) -> Result<Option<usize>, SnapshotError> {
        let shard = self.shard_of(instrument);
        if self.depth_carries(shard) {
            Ok(shard)
        } else {
            Err(SnapshotError::NoDepthFeed)
        }
    }

    /// The next periodic snapshot the rotation owes, taken if one is due.
    ///
    /// `None` covers three states that are all *nothing to do now*: no shard
    /// configured a `[[feed]] snapshot_cycle`, no shard's derived tick has
    /// elapsed, or every published set is empty. `Some` carries the outcome of
    /// the one instrument that fell due — including its refusal, because a
    /// caller that discarded it would turn a book that never bootstraps into
    /// silence nobody reads.
    ///
    /// # Why this exists at all
    ///
    /// A recovery snapshot answers a reset the publisher itself announced. It
    /// does nothing for the subscriber that joins mid-session, and that
    /// subscriber cannot build a book without one: a `LevelUpdate` states the
    /// resting quantity at a price, so a subscriber with no starting state is
    /// not corrected by the next message — it is wrong at every price it has
    /// never seen an update for, indefinitely. Both shipped publishers carry a
    /// periodic snapshot for exactly this reason and both set it to five
    /// seconds; a runtime with a snapshot port and no cadence is the outlier.
    ///
    /// # `NotReady` is not a failure here
    ///
    /// An adapter whose book has not bootstrapped refuses, the rotation has
    /// already stepped past it, and it comes back on the next lap. That is the
    /// documented contract of [`AdapterError::NotReady`](dz_adapter_core::AdapterError::NotReady)
    /// and the difference between one dormant instrument and a feed whose
    /// snapshots stop; a caller should log it at most quietly.
    ///
    /// # One instrument, and the tick body asks for more
    ///
    /// This takes at most one, the next any shard's rotation owes, and
    /// charges what it sends to the process's snapshot budget without asking
    /// it. The tick body calls
    /// [`periodic_snapshots`](Self::periodic_snapshots), which takes as many
    /// as are due while the budget allows.
    pub fn periodic_snapshot(
        &mut self,
        adapter: &dyn Adapter,
    ) -> Option<Result<Captured, SnapshotError>> {
        let now_mono = dz_publisher_refdata::Clock::monotonic_ns(&self.clock);
        self.note_loop_gap(now_mono);
        let outcome = self.one_periodic(adapter, now_mono, SendRule::PacedOnClock);
        self.carry_snapshot_counts();
        outcome
    }

    /// Every periodic snapshot the rotations owe now, as far as the process's
    /// snapshot budget carries them. Returns the refusals, each already
    /// counted, for the caller to report.
    ///
    /// The tick body's periodic step. It goes round the shards one instrument
    /// at a time, taking from each rotation only what its own schedule has
    /// made due, until none is or the budget is spent. Every paced send is
    /// charged the bytes that left, so the group that crosses the tick's share
    /// is still taken whole, the rest of it leaves at its channel's rate, and
    /// the next ticks repay what it cost. A tick that spends the budget with
    /// an instrument still due is [counted](Self::snapshot_schedule_overruns).
    /// See [`crate::budget`].
    ///
    /// How many a tick can take is bounded twice, neither by a count: the
    /// budget bounds the bytes, and each rotation's backlog is bounded by
    /// [`CATCH_UP`](crate::rotation::CATCH_UP), which bounds the refusals a
    /// tick can meet too, since a refused capture costs the budget nothing.
    pub fn periodic_snapshots(&mut self, adapter: &dyn Adapter) -> Vec<SnapshotError> {
        let now_mono = dz_publisher_refdata::Clock::monotonic_ns(&self.clock);
        self.serve_periodic(adapter, now_mono, SendRule::PacedOnClock)
    }

    /// [`periodic_snapshots`](Self::periodic_snapshots), due on `now_ns`
    /// rather than on this publisher's own clock, for the reason
    /// [`periodic_snapshot_at`](Self::periodic_snapshot_at) is. The budget
    /// reads the same timeline, so where a replay's snapshots fall is a
    /// property of the recording.
    pub fn periodic_snapshots_at(
        &mut self,
        adapter: &dyn Adapter,
        now_ns: u64,
    ) -> Vec<SnapshotError> {
        self.serve_periodic(adapter, now_ns, SendRule::PacedAt(now_ns))
    }

    fn serve_periodic(
        &mut self,
        adapter: &dyn Adapter,
        now_ns: u64,
        send: SendRule,
    ) -> Vec<SnapshotError> {
        self.note_loop_gap(now_ns);
        let mut refused = Vec::new();
        let mut overrun = false;
        loop {
            if !self.snapshot_budget.available(now_ns) {
                overrun = self.any_snapshot_due(now_ns);
                break;
            }
            match self.one_periodic(adapter, now_ns, send) {
                None => break,
                Some(Ok(_)) => {}
                Some(Err(error)) => refused.push(error),
            }
        }
        if overrun {
            self.snapshot_schedule_overruns = self.snapshot_schedule_overruns.saturating_add(1);
            self.metrics.process().snapshot_schedule_overrun();
        }
        self.carry_snapshot_counts();
        refused
    }

    /// Whether a group captured on `shard` now, if it stays in flight,
    /// would send at its channel's rate beside the groups already in flight
    /// with their rates passing the process's budget, in full datagrams a
    /// second.
    ///
    /// The budget is charged for what leaves, and the rest of a group in
    /// flight is never refused, so the budget alone admits a capture while
    /// it holds anything: several deep groups could then start together and
    /// all send at their rates, past the budget for as long as they last.
    /// So a capture is taken only while its channel's rate fits beside the
    /// rates already committed, and always when nothing is in flight, so a
    /// channel whose own rate passes the budget is never starved. See
    /// [`crate::budget`].
    ///
    /// **Only a group that stays in flight commits its rate.** A small book
    /// is one datagram and leaves in the call that captured it, so it never
    /// sends at its channel's rate beside the others, and its full rate must
    /// not hold it back: a channel of small books at 1,600 beside three deep
    /// channels at 800 would wait on every one of their groups, and lap in
    /// about 18 s instead of 10. Whether the next group stays is not known
    /// before it is captured, so the last periodic group of the same book
    /// answers for it. A book not captured yet answers `true`.
    ///
    /// **Per book, not per channel.** A channel can carry small books beside
    /// deep ones, as a market-by-order channel does, and the rotation takes
    /// them in a fixed order: read off the channel's last group, every deep
    /// group that follows a small one would skip the commitment on every
    /// lap. So a channel of small books commits its full rate for each book
    /// on its first lap only, and that lap can be held past its cycle once
    /// after a start. A book that changes from small to deep can start one
    /// deep group past the commitment; that group is still charged as it
    /// leaves, as every group is, and the book's next capture is weighed
    /// against the commitment again.
    fn committed_beyond_budget(&self, shard: usize, instrument: InstrumentRef) -> bool {
        let stays = self
            .group_stays
            .get(instrument.index() as usize)
            .copied()
            .flatten()
            .unwrap_or(true);
        if !stays {
            return false;
        }
        let per_datagram = dz_edge_core::MAX_DATAGRAM_SIZE as u64;
        let rate_bytes = |depth: &DepthPipeline| depth.snapshot_rate().saturating_mul(per_datagram);
        let committed: u64 = (0..self.snapshots.len())
            .filter(|other| *other != shard)
            .filter_map(|other| self.feeds.depth_on(other))
            .filter(|depth| depth.snapshot_in_flight())
            .map(rate_bytes)
            .sum();
        committed > 0
            && self.feeds.depth_on(shard).is_some_and(|depth| {
                committed.saturating_add(rate_bytes(depth)) > self.snapshot_budget.rate_per_s()
            })
    }

    /// Tell every rotation how long the loop stalled since the snapshot step
    /// last ran, if it did: the time between two readings beyond
    /// [`CREDIT_WINDOW`](crate::pacing::CREDIT_WINDOW). A gap within it is
    /// a loaded tick, which the pacer and the budget credit in full and
    /// which costs a lap nothing; past it, the pacer and the budget drop
    /// what the rest earned, and that time is the loop's, so a lap it
    /// lengthens is not the rate's to answer for. See
    /// [`SnapshotRotation::loop_gap`].
    ///
    /// **Only what the pacer lost.** Subtracting one tick instead would make
    /// a tick just over two a stall of a tick or more, although the pacer
    /// lost almost no credit on it: a loop whose every tick is 21 ms would
    /// leave out half of each lap, and a rate half short of its cycle would
    /// lap in 20.7 s and count no late lap.
    fn note_loop_gap(&mut self, now_ns: u64) {
        let last = self.last_snapshot_step_ns.replace(now_ns);
        let Some(gap) = last.map(|last| now_ns.saturating_sub(last)) else {
            return;
        };
        let window = u64::try_from(crate::pacing::CREDIT_WINDOW.as_nanos()).unwrap_or(u64::MAX);
        if gap <= window {
            return;
        }
        let stalled = std::time::Duration::from_nanos(gap - window);
        for rotation in self.snapshots.iter_mut().flatten() {
            rotation.loop_gap(stalled);
        }
    }

    /// The next instrument any rotation owes, captured, and what its pacer
    /// allows of it sent and charged to the budget. `None` when none is due.
    fn one_periodic(
        &mut self,
        adapter: &dyn Adapter,
        now_ns: u64,
        send: SendRule,
    ) -> Option<Result<Captured, SnapshotError>> {
        let due = self.due_snapshot(now_ns)?;
        let outcome = self.snapshot_paced(adapter, due, send);
        // Whether this book's groups stay in flight, read off the group just
        // captured: see `committed_beyond_budget`.
        //
        // **Whatever the outcome.** A refused capture, such as a book the
        // adapter says is not ready, leaves nothing in flight, so it answers
        // "does not stay". Skipping it would leave a dormant book unknown,
        // and an unknown book commits its channel's rate: it would hold its
        // channel on every lap, not only the first, and as a first-capture
        // hold it would never be counted.
        if let Some(shard) = self.shard_of(due) {
            let stays = self
                .feeds
                .depth_on(shard)
                .is_some_and(DepthPipeline::snapshot_in_flight);
            let index = due.index() as usize;
            if self.group_stays.len() <= index {
                self.group_stays.resize(index + 1, None);
            }
            self.group_stays[index] = Some(stays);
        }
        Some(outcome)
    }

    /// Whether a rotation the budget could serve still has an instrument
    /// due: one with a published set, whose channel is not busy, with an
    /// instrument the rotation would take. A busy channel is held back by
    /// its own `[[feed]] snapshot_rate`, which is
    /// [`snapshot_laps_late`](Self::snapshot_laps_late)'s to count and not
    /// the budget's. A shard whose every published instrument is held for
    /// its recovery has nothing the rotation would take, as
    /// [`due_snapshot`](Self::due_snapshot) skips a held instrument, so the
    /// budget held nothing back there either.
    fn any_snapshot_due(&mut self, now_ns: u64) -> bool {
        for shard in 0..self.snapshots.len() {
            let Some(rotation) = self.snapshots[shard].as_ref() else {
                continue;
            };
            if !rotation.is_due(now_ns) {
                continue;
            }
            let published = self
                .feeds
                .shard_name(shard)
                .and_then(|name| self.refdata.published_on(name))
                .unwrap_or(0);
            if published == 0 {
                continue;
            }
            let busy = self
                .feeds
                .depth_on_mut(shard)
                .is_some_and(|depth| depth.snapshot_in_flight() || depth.snapshot_spent(now_ns));
            if !busy && published > self.held_on(shard) {
                return true;
            }
        }
        false
    }

    /// How many of a shard's instruments are held for their recovery. Only a
    /// market-by-order reset holds one, and few at a time, so this is a walk
    /// over the hold flags and nothing more is kept.
    fn held_on(&self, shard: usize) -> usize {
        self.held
            .iter()
            .enumerate()
            .filter(|(index, held)| {
                **held
                    && u32::try_from(*index).is_ok_and(|index| {
                        self.refdata.shard_of(InstrumentRef::from_admission(index)) == Some(shard)
                    })
            })
            .count()
    }

    /// Carry what the rotations measured to the metrics: each channel's last
    /// pass, once per lap, and the laps late since the last carry.
    fn carry_snapshot_counts(&mut self) {
        for shard in 0..self.snapshots.len() {
            let Some(pass) = self.snapshots[shard]
                .as_mut()
                .and_then(SnapshotRotation::take_pass)
            else {
                continue;
            };
            if let Some(depth) = self.feeds.depth_on(shard) {
                let channel = self.metrics.channel();
                let (source_id, feed, channel_id) =
                    (depth.source_id().get(), depth.feed(), depth.channel_id());
                channel.set_snapshot_pass(source_id, feed, channel_id, pass.as_secs_f64());
                channel.set_snapshot_last_pass(
                    source_id,
                    feed,
                    channel_id,
                    self.clock.unix_ns() as f64 / 1e9,
                );
            }
        }
        // A lap the commitment held back past its cycle is the budget's
        // shortfall, counted once when the lap closes, on its own counter: a
        // lap is not a tick.
        let held = self.snapshot_laps_held();
        if held > self.laps_held_counted {
            self.metrics
                .process()
                .snapshot_laps_held(held - self.laps_held_counted);
            self.laps_held_counted = held;
        }
        let late = self.snapshot_laps_late();
        if late > self.laps_late_counted {
            self.metrics
                .process()
                .snapshot_laps_late(late - self.laps_late_counted);
            self.laps_late_counted = late;
        }
    }

    /// [`periodic_snapshot`](Self::periodic_snapshot), due on `now_ns` rather
    /// than on this publisher's own clock.
    ///
    /// For a replay of a recording, which paces the rotation on recorded time
    /// so that where each snapshot falls between the payloads is a property
    /// of the recording and not of the host. The rotation schedules each
    /// snapshot from the reading it was last handed, so a caller hands it
    /// readings from one timeline only: this one or the publisher's clock,
    /// never both. The channel's pacer reads the same timeline. The snapshot
    /// itself is still anchored and stamped on this publisher's clock, as
    /// every datagram it sends is.
    pub fn periodic_snapshot_at(
        &mut self,
        adapter: &dyn Adapter,
        now_ns: u64,
    ) -> Option<Result<Captured, SnapshotError>> {
        self.note_loop_gap(now_ns);
        let outcome = self.one_periodic(adapter, now_ns, SendRule::PacedAt(now_ns));
        self.carry_snapshot_counts();
        outcome
    }

    /// Ticks that spent the process's snapshot budget with a periodic
    /// snapshot still due on a channel that could have sent it.
    ///
    /// Non-zero means the configured `[[feed]] snapshot_cycle` values,
    /// together and over the books they carry, want more snapshot bytes than
    /// `[egress] snapshot_budget` allows, so the channels lap more slowly
    /// than their keys state — with nothing else saying so, because each
    /// rotation is honouring its own arithmetic and the datagram counters keep
    /// moving. Raise the budget or lengthen a cycle.
    ///
    /// **The ceiling is a sum, and stating it per shard stopped detecting
    /// it.** Each rotation divides its own cycle by its own published count,
    /// so each one's arithmetic can be comfortable while the process is asked
    /// for more than its budget carries: every shard draws on one budget.
    /// The demand is the published counts times the books' sizes, neither
    /// known at load, so it is measured here, on the tick that runs out,
    /// rather than computed. A tick the budget ran out on with nothing left
    /// due is not counted: that is the budget being used, not exceeded.
    ///
    /// The laps the commitment held back are the same shortfall in another
    /// unit, so they are [counted apart](Self::snapshot_laps_held).
    ///
    /// Counted rather than refused — see `crate::rotation`'s note. The count is
    /// per tick and not per shard: what an operator has to know is that the
    /// process is behind, and how far each channel is behind is
    /// `dz_publisher_snapshot_pass_seconds`. Carried on
    /// `dz_publisher_snapshot_schedule_overruns_total`.
    #[must_use]
    pub const fn snapshot_schedule_overruns(&self) -> u64 {
        self.snapshot_schedule_overruns
    }

    /// Snapshot laps, over every shard's rotation, that a busy snapshot slot
    /// held back.
    ///
    /// Non-zero on a depth feed means `[[feed]] snapshot_rate` cannot carry
    /// the channel's books within its `[[feed]] snapshot_cycle`: a deep book's
    /// snapshot was still in flight when the next instrument fell due, or the
    /// channel's pacer still owed for one a reset finished whole, and the
    /// rotation waited for it. Nothing else says so: the rate is held and
    /// every snapshot is whole. A lap the loop's own timing stretches is not
    /// counted, because no rate fixes it. Counted rather than refused, for
    /// the reason the schedule overrun is: the books' sizes are not known at
    /// load. See [`SnapshotRotation::laps_late`]. Carried on
    /// `dz_publisher_snapshot_laps_late_total`.
    #[must_use]
    pub fn snapshot_laps_late(&self) -> u64 {
        self.snapshots
            .iter()
            .flatten()
            .map(SnapshotRotation::laps_late)
            .fold(0, u64::saturating_add)
    }

    /// Snapshot laps, over every shard's rotation, that the process's budget
    /// held back for the deep groups other channels had in flight.
    ///
    /// A channel the budget could not take on beside those groups waits for
    /// one to end. That is counted once, when the lap closes, and only if it
    /// took longer than its cycle and the catch-up: a hold the lap absorbs is
    /// the budget doing its job. A lap is counted here or as
    /// [late](Self::snapshot_laps_late), never both. Non-zero means the budget
    /// cannot carry the cycles beside the deep groups; raise it or lengthen
    /// a cycle. See [`SnapshotRotation::laps_held`]. Carried on
    /// `dz_publisher_snapshot_laps_held_total`.
    #[must_use]
    pub fn snapshot_laps_held(&self) -> u64 {
        self.snapshots
            .iter()
            .flatten()
            .map(SnapshotRotation::laps_held)
            .fold(0, u64::saturating_add)
    }

    /// The next instrument any shard's rotation owes, at most one per call.
    ///
    /// The shards are searched from where the last due instrument was found
    /// rather than from the first every time. One call serves one instrument —
    /// a snapshot is a group of datagrams, so that is the unit of progress —
    /// and a tick calls it until nothing is due or the budget is spent, so the
    /// search is round-robin across shards within a tick as well as across
    /// ticks. One that always started at the first shard would let it spend
    /// the budget on every instrument it is due for while the last shard's
    /// rotation waited behind it.
    ///
    /// A shard whose channel still has a snapshot in flight, or whose pacer
    /// still owes for one finished whole, is passed over without reading its
    /// rotation, so the instrument it would take is still due once the slot
    /// is free and the debt repaid: the rotation's debt is read off the
    /// clock. The pacer's debt is read on the same timeline the pacer reads,
    /// `now_mono_ns`.
    fn due_snapshot(&mut self, now_mono_ns: u64) -> Option<InstrumentRef> {
        let shards = self.snapshots.len();
        if shards == 0 {
            return None;
        }
        for offset in 0..shards {
            let shard = (self.snapshot_cursor + offset) % shards;
            let Some(name) = self.feeds.shard_name(shard) else {
                continue;
            };
            // **This shard's published count, never the process's.** The tick
            // is the cycle divided by the set one pass has to cover, and that
            // set is the channel's; divided by every channel's instruments,
            // each shard is paced as slowly as there are shards while
            // `[[feed]] snapshot_cycle` still reads as honoured.
            let Some(published) = self.refdata.published_on(name) else {
                continue;
            };
            // A pacer that still owes for a snapshot finished whole holds the
            // rotation as a snapshot in flight does: the debt is the time the
            // rate needs for what that snapshot sent. Captured while it was
            // owed, the next snapshot would send nothing until it was paid,
            // so a reset in that time would finish it whole and charge it
            // again, and repeated resets would pile up a debt with no bound.
            //
            // And a channel whose pacer has spent this tick's worth waits for
            // the next: see `FeedPipeline::snapshot_spent`. A debt is one way
            // to be spent, so this reads both.
            let busy = self.feeds.depth_on_mut(shard).is_some_and(|depth| {
                depth.snapshot_in_flight() || depth.snapshot_spent(now_mono_ns)
            });
            // Not the channel's rate holding it back but the process's
            // budget, already committed to the groups in flight: not a wait
            // on the slot, and an overrun only if it delays the lap. Asked of
            // the book the rotation would take next, since only its own last
            // group says whether it stays in flight.
            //
            // **Only of a rotation that is due.** `peek` walks the slots from
            // the cursor to the next one on this shard, which for a channel
            // with few or no published instruments is every slot in the
            // process, and this runs for every shard on every call. A hold
            // is only counted while an instrument is due, and a rotation that
            // is not due takes nothing below, so the walk is spent for nothing
            // until it is: a process with three empty channels among 92,000
            // instruments spent a whole core on it.
            let due_now = self.snapshots[shard]
                .as_ref()
                .is_some_and(|rotation| rotation.is_due(now_mono_ns));
            if !busy && due_now {
                let next = self.snapshots[shard].as_ref().and_then(|rotation| {
                    rotation.peek(
                        self.refdata.instruments(),
                        rotation_takes(&self.refdata, &self.held, shard),
                    )
                });
                if let Some(instrument) =
                    next.filter(|instrument| self.committed_beyond_budget(shard, *instrument))
                {
                    // A book not captured yet is held as if its group stays,
                    // since a deep one would otherwise start beside groups
                    // that already fill the budget.
                    let captured = self
                        .group_stays
                        .get(instrument.index() as usize)
                        .is_some_and(Option::is_some);
                    if let Some(rotation) = self.snapshots[shard].as_mut() {
                        if captured {
                            rotation.commitment_held(now_mono_ns);
                        } else {
                            rotation.first_capture_held(now_mono_ns);
                        }
                    }
                    continue;
                }
            }
            let Some(rotation) = self.snapshots[shard].as_mut() else {
                continue;
            };
            if busy {
                // Told rather than asked, so a lap the slot holds back is
                // counted late and a lap the loop's own timing stretches is
                // not. The instrument due stays due, read off the clock, and
                // is taken on the first call that finds the slot free and
                // the debt repaid.
                rotation.slot_busy(now_mono_ns);
                continue;
            }
            let due = rotation.due(
                now_mono_ns,
                self.refdata.instruments(),
                published,
                rotation_takes(&self.refdata, &self.held, shard),
            );
            if let Some(instrument) = due {
                self.snapshot_cursor = (shard + 1) % shards;
                return Some(instrument);
            }
        }
        None
    }

    /// One full pass of a snapshot rotation, if this publisher runs one.
    ///
    /// For a log line at startup: a depth feed with no cadence is a feed no
    /// joining subscriber can bootstrap from, and that is worth stating rather
    /// than leaving to be inferred from silence. The first shard that runs one
    /// answers for the publisher, because what the line says is that a rotation
    /// runs at all — every shard's cycle is its own block's key, and a shard
    /// that configures none is the case this is `None` for.
    #[must_use]
    pub fn snapshot_cycle(&self) -> Option<std::time::Duration> {
        self.snapshots
            .iter()
            .flatten()
            .map(SnapshotRotation::cycle)
            .next()
    }

    /// Shut down, in the order below, and record the exit.
    ///
    /// # The order, and why it is this one
    ///
    /// 1. **The ingress is already stopped.** The caller's obligation, not this
    ///    method's: the driver holds the adapter, and a payload arriving after
    ///    `EndOfSession` would be lowered onto a channel that has already said
    ///    it is finished.
    /// 2. **Admissions close.** `Valid` returns to 0 and nothing further is
    ///    admitted, so no `Instrument ID` is minted and persisted for an
    ///    instrument no definition cycle will publish. The published set stays
    ///    as it is — it is still what the last manifest described.
    /// 3. **The final manifest goes out, carrying `Valid = 0`.** Before
    ///    `EndOfSession` and not after: it is a statement about the
    ///    reference-data set, it goes on the refdata port, and a subscriber that
    ///    stops reading at `EndOfSession` would never see it if the order were
    ///    reversed. Sending it first means a subscriber briefly sees a
    ///    non-authoritative set while mktdata is still live, which is exactly
    ///    the truth. One per channel instance, each carrying **its own** shard's
    ///    published set, because that is the set the subscribers on that channel
    ///    have been collecting definitions against.
    /// 4. **`EndOfSession` goes out on mktdata.** The terminal statement for the
    ///    channel, and therefore last: anything after it contradicts it. On
    ///    every channel instance whose feed carries it, because every one of
    ///    them is ending. Order-intent's does not: its specification signals a
    ///    publisher going away by a `Reset Count` change on its return, so its
    ///    channel ends with the final manifest.
    ///
    /// The order is a **per channel instance** order — every message in it is a
    /// statement about one channel — and it is held here by phase rather than
    /// by instance: every manifest precedes every `EndOfSession`, which implies
    /// the constraint within each instance and costs nothing to read.
    /// 5. **Every port role flushes.** A datagram left open holds a number that
    ///    has been assigned, and abandoning it is a gap for no reason.
    /// 6. **The exit is recorded**, so that `dz_publisher_exit_reason_total`
    ///    carries the reason before the last scrape.
    ///
    /// There is deliberately no *final snapshot* step. A snapshot describes a
    /// book a subscriber is about to be told has ended, and sending one on the
    /// way down would spend a snapshot series' numbers to describe state nobody
    /// can use.
    ///
    /// Releasing the sockets and the state directory is not a step here. Both
    /// are released by dropping this value, which is what also happens when the
    /// process is killed rather than asked — a teardown whose correctness
    /// depended on a close call would be a teardown that only works on the
    /// polite path.
    pub fn shut_down(&mut self, exit: Exit) -> Teardown {
        let now_mono = dz_publisher_refdata::Clock::monotonic_ns(&self.clock);
        let now_unix = self.clock.unix_ns();
        let mut steps = vec![TeardownStep::IngressStopped];

        self.refdata.begin_shutdown();
        steps.push(TeardownStep::AdmissionsClosed);

        for index in 0..self.feeds.shard_count() {
            let Some(name) = self.feeds.shard_name(index) else {
                continue;
            };
            let Some(manifest) = self.refdata.manifest(name) else {
                continue;
            };
            let Some(shard) = self.feeds.shard_mut(index) else {
                continue;
            };
            if let Some(pipeline) = shard.top_of_book_mut() {
                let _ = pipeline.send_manifest(&manifest, now_mono, now_unix);
            }
            if let Some(pipeline) = shard.depth_mut() {
                let _ = pipeline.send_manifest(&manifest, now_mono, now_unix);
            }
            if let Some(pipeline) = shard.order_intent_mut() {
                let _ = pipeline.send_manifest(&manifest, now_mono, now_unix);
            }
            if let Some(pipeline) = shard.perp_stats_mut() {
                let _ = pipeline.send_manifest(&manifest, now_mono, now_unix);
            }
        }
        steps.push(TeardownStep::FinalManifestSent);

        // Every channel instance of every shard, one step at a time rather than
        // one shard at a time: the steps are ordered against each other across
        // the whole publisher, so an `EndOfSession` must not be sent on one
        // shard while another shard's manifest is still unsent.
        //
        // A snapshot still in flight is sent to its end first. Its group has
        // begun, and a group with no end is one the checker grades a
        // violation; it is not a final snapshot, which this teardown never
        // takes.
        for shard in self.feeds.shards_mut() {
            if let Some(pipeline) = shard.top_of_book_mut() {
                let _ = pipeline.send_end_of_session(now_mono, now_unix);
            }
            if let Some(pipeline) = shard.depth_mut() {
                let _ = pipeline.finish_snapshot(now_unix);
                let _ = pipeline.send_end_of_session(now_mono, now_unix);
            }
            // Called on this feed too, and it sends nothing: the pipeline
            // knows its own `CARRIES`, and a second list here of which feeds
            // end sessions could disagree with it.
            if let Some(pipeline) = shard.order_intent_mut() {
                let _ = pipeline.send_end_of_session(now_mono, now_unix);
            }
            // Perp-stats carries `0x06`, so its session ends as a book
            // feed's does.
            if let Some(pipeline) = shard.perp_stats_mut() {
                let _ = pipeline.send_end_of_session(now_mono, now_unix);
            }
        }
        steps.push(TeardownStep::EndOfSessionSent);

        for shard in self.feeds.shards_mut() {
            if let Some(pipeline) = shard.top_of_book_mut() {
                let _ = pipeline.flush(now_unix);
            }
            if let Some(pipeline) = shard.depth_mut() {
                let _ = pipeline.flush(now_unix);
            }
            if let Some(pipeline) = shard.order_intent_mut() {
                let _ = pipeline.flush(now_unix);
            }
            if let Some(pipeline) = shard.perp_stats_mut() {
                let _ = pipeline.flush(now_unix);
            }
        }
        steps.push(TeardownStep::PortsFlushed);

        self.forward_counts();
        self.metrics.process().exit(exit.reason());
        steps.push(TeardownStep::ExitRecorded);

        Teardown { steps, exit }
    }

    /// Lowering refusals, by reason. See [`Refusals`].
    #[must_use]
    pub const fn refusals(&self) -> Refusals {
        self.refusals
    }

    /// Snapshots asked for and not sent. See [`SnapshotRefusals`].
    #[must_use]
    pub const fn snapshot_refusals(&self) -> SnapshotRefusals {
        self.snapshot_refusals
    }

    /// Events no enabled feed carried.
    ///
    /// A `Quote` on a publisher that emits only depth, a `Level` on one that
    /// emits only top-of-book, an order event on a shard with no
    /// market-by-order feed, an event variant a later boundary release adds
    /// that this build does not know, or a batch boundary in a process with
    /// no depth feed. **Refused before the lowering rather than after**, which is the load-bearing part for the depth path:
    /// lowering a `Level` stamps `Per-Instrument Seq`, and a number spent on a
    /// message that never reached the wire is a gap every subscriber reads as
    /// packet loss.
    #[must_use]
    pub const fn unroutable(&self) -> u64 {
        self.unroutable
    }

    /// Liquidations the lowering refused whose trades were published without
    /// them.
    ///
    /// Each is also counted in [`refusals`](Self::refusals) under its reason,
    /// beside trades the lowering refused outright. That series cannot say
    /// which a refusal was, and the difference is whether the tape lost a
    /// trade or only its annotation. This count is the difference.
    #[must_use]
    pub const fn liquidations_refused(&self) -> u64 {
        self.liquidations_refused
    }

    /// The instruments a liquidation was refused on since the last call, each
    /// with the error of its first refusal. Drained by [`run`](crate::run) for
    /// the line that names them.
    ///
    /// Once per instrument, not once per refusal: a venue whose mark price is
    /// finer than an instrument's exponent has every liquidation on it
    /// refused, and a line per trade would bury the first. Nothing is handed
    /// out twice, and past 64 instruments the
    /// lines stop and [`liquidations_refused`](Self::liquidations_refused)
    /// goes on.
    pub fn take_refused_liquidations(&mut self) -> Vec<(InstrumentRef, LoweringError)> {
        let taken = self.refused_liquidations[self.refused_liquidations_taken..].to_vec();
        self.refused_liquidations_taken = self.refused_liquidations.len();
        taken
    }

    /// Batch boundaries whose stated `Batch ID` was replaced by the channel's
    /// last plus one: one whose low 32 bits did not rise above the last ID
    /// sent in the era, including a block number whose low bits wrapped.
    ///
    /// The boundary went out, numbered one above the last ID sent. That keeps
    /// the series rising until `u32::MAX`; past it the replacement wraps to
    /// 0, as truncation would, so block numbers that run on through `2^32`
    /// count once here and the series falls once (the design's open
    /// question 11). Any other replacement is an adapter breaking its
    /// contract, not a wire fault. Counted once per boundary, not per
    /// channel.
    #[must_use]
    pub const fn batch_ids_replaced(&self) -> u64 {
        self.batch_ids_replaced
    }

    /// Order events dropped because their instrument was held between its
    /// reset and its recovery snapshot.
    ///
    /// Counted and not lost: the recovery reads the adapter's book after
    /// them, so what they did is in it. A number that keeps growing for one
    /// instrument is a recovery that keeps refusing, which the recovery
    /// refusals name.
    #[must_use]
    pub const fn held_for_recovery(&self) -> u64 {
        self.held_for_recovery
    }

    /// Whether an instrument is held for its recovery snapshot.
    #[must_use]
    pub fn is_held(&self, instrument: InstrumentRef) -> bool {
        self.held
            .get(instrument.index() as usize)
            .copied()
            .unwrap_or(false)
    }

    fn hold(&mut self, instrument: InstrumentRef) {
        let index = instrument.index() as usize;
        if self.held.len() <= index {
            self.held.resize(index + 1, false);
        }
        self.held[index] = true;
    }

    fn release(&mut self, instrument: InstrumentRef) {
        if let Some(held) = self.held.get_mut(instrument.index() as usize) {
            *held = false;
        }
    }

    /// Every fan-out member that is no longer being fed, on any feed and any
    /// port role.
    ///
    /// **Read between ticks, because a send cannot report it.** A member whose
    /// failure is not transient is counted and dropped and the send still
    /// succeeds — the only correct outcome, since propagating it would put a
    /// decision about `Sequence Number` in the hands of one auxiliary
    /// consumer's broken socket. The cost is that the fan-out goes quiet
    /// silently, and this is the reading that ends the silence: the runtime
    /// names each entry the first time it sees it, and the exit report names
    /// them all. See [`FeedPipeline::dropped_sinks`](crate::FeedPipeline::dropped_sinks).
    #[must_use]
    pub fn dropped_sinks(&self) -> Vec<DroppedSink<'_>> {
        self.feeds.dropped_sinks()
    }

    /// Every fan-out member and where it stands with its route. A member whose
    /// route is down is still offered every datagram and refuses each one, so
    /// the numbers it carries are a gap every subscriber recovers from. Read
    /// between ticks like [`Self::dropped_sinks`], and named by the runtime
    /// when a member's route goes down and again when it comes back.
    #[must_use]
    pub fn route_states(&self) -> Vec<RouteSink<'_>> {
        self.feeds.route_states()
    }

    /// The reference-data owner, for a diagnostic and for a test.
    #[must_use]
    pub const fn refdata(&self) -> &Registry<S, K> {
        &self.refdata
    }

    /// Shard names the venue offered that this publisher has no channel for,
    /// each distinct name once, drained.
    ///
    /// **The reference-data owner remembers them and writes nothing.** It
    /// constructs no metric and it logs nothing, so the names it collects are
    /// only a signal once something drains them; until this existed the
    /// instruments were declined and no operator could see it, which is what a
    /// review found. The caller is [`run`](crate::run), on the tick that
    /// polled, beside the lines it already writes for a dropped fan-out member
    /// and a refused snapshot.
    ///
    /// Once per **distinct value**, not once per offer: the boundary promises
    /// an adapter may re-offer its whole set on every poll, so a venue
    /// misnaming a shard for a thousand instruments must produce one line and
    /// not a thousand. That property is the registry's and is asserted there;
    /// what is asserted here is that this publisher drains it at all.
    ///
    /// This is on the publisher rather than reached through
    /// [`refdata`](Self::refdata) because that accessor hands out a shared
    /// reference and the drain needs a unique one — and because a test can
    /// reach this, which is the only part of the path a test can reach.
    pub fn take_unknown_shards(&mut self) -> Vec<String> {
        self.refdata.take_unknown_shards()
    }

    /// The offers declined because the `Instrument ID` their symbol derives is
    /// unavailable, since the last call. Drained by [`run`](crate::run) beside
    /// [`take_unknown_shards`](Self::take_unknown_shards), and for the same
    /// reason: the count says how many, and only the line can say which two
    /// symbols met.
    pub fn take_unavailable_ids(&mut self) -> Vec<UnavailableId> {
        self.refdata.take_unavailable_ids()
    }

    /// The keys whose stated `Instrument ID` moved, since the last call.
    /// Drained by [`run`](crate::run) beside
    /// [`take_unavailable_ids`](Self::take_unavailable_ids): the count says how
    /// many, and only the line can say which key and which two IDs.
    pub fn take_moved_ids(&mut self) -> Vec<MovedId> {
        self.refdata.take_moved_ids()
    }

    /// The send paths, for a diagnostic and for a test.
    #[must_use]
    pub const fn feeds(&self) -> &Feeds {
        &self.feeds
    }

    /// The metric registry every crate below this one records through.
    #[must_use]
    pub fn metrics(&self) -> &Arc<PublisherMetrics> {
        &self.metrics
    }

    /// The wall clock, in nanoseconds since the Unix epoch, read from this
    /// publisher's own clock.
    ///
    /// What the tick body hands [`Adapter::on_tick`](dz_adapter_core::Adapter::on_tick),
    /// so a test's [`ManualClock`](crate::ManualClock) states the time the
    /// adapter sees as well as the time the publisher stamps.
    #[must_use]
    pub fn unix_ns(&self) -> u64 {
        self.clock.unix_ns()
    }

    /// The depth lowering, which carries `Per-Instrument Seq`.
    ///
    /// Exposed so that a `Reset Count` change can end the era, which is the one
    /// thing that ends it — not a snapshot, and not a reconnect that did not
    /// change the reset count.
    pub fn depth_lowering_mut(&mut self) -> &mut DepthLowering {
        &mut self.depth
    }

    /// The market-by-order lowering, which carries that feed's own
    /// `Per-Instrument Seq`. Exposed for the reason
    /// [`depth_lowering_mut`](Self::depth_lowering_mut) is.
    pub fn order_lowering_mut(&mut self) -> &mut OrderLowering {
        &mut self.orders
    }

    /// Which shard's send paths carry an instrument's messages.
    ///
    /// Resolved once per event, beside the instrument lookup the lowering
    /// performs anyway, and from the shard the venue admitted the instrument to
    /// rather than from anything it states per message: routing an adapter
    /// could influence per event is routing an adapter decides, and the whole
    /// boundary is built on it deciding none of this.
    ///
    /// `None` is a handle the published set does not hold — forged, or
    /// outliving its instrument's withdrawal. It is deliberately not refused
    /// where it is resolved: the instrument table and the published set are
    /// cleared together, so the lowering refuses the same handle as an unknown
    /// instrument, and that is the reason an operator can act on. Counting it
    /// as unroutable instead would say the message had nowhere to go rather
    /// than that the handle was not this publisher's.
    fn shard_of(&self, instrument: InstrumentRef) -> Option<usize> {
        self.refdata.shard_of(instrument)
    }

    /// Whether a message for an instrument on this shard reaches a top-of-book
    /// feed.
    ///
    /// Two questions, asked in this order. A publisher that emits no
    /// top-of-book feed at all carries the message for no instrument, and that
    /// is settled before any handle is considered. A publisher that emits one
    /// carries this message only if *this instrument's* shard has a block for
    /// it — an instrument admitted to a shard with no top-of-book block has
    /// quotes that reach no wire, and they are counted rather than dropped
    /// silently.
    fn top_of_book_carries(&self, shard: Option<usize>) -> bool {
        self.feeds.carries_top_of_book()
            && shard.is_none_or(|shard| self.feeds.top_of_book_on(shard).is_some())
    }

    /// Whether a message for an instrument on this shard reaches a
    /// market-by-price feed. As [`top_of_book_carries`](Self::top_of_book_carries).
    fn market_by_price_carries(&self, shard: Option<usize>) -> bool {
        self.feeds.carries_market_by_price()
            && shard.is_none_or(|shard| {
                self.feeds.market_by_price_on(shard).is_some() && !self.feeds.depth_ended(shard)
            })
    }

    /// Whether an instrument on this shard has a depth feed of either kind.
    /// As [`top_of_book_carries`](Self::top_of_book_carries), and a depth
    /// feed that has [ended](ShardFeeds::end_depth) carries nothing.
    fn depth_carries(&self, shard: Option<usize>) -> bool {
        self.feeds.carries_depth()
            && shard.is_none_or(|shard| {
                self.feeds.depth_on(shard).is_some() && !self.feeds.depth_ended(shard)
            })
    }

    /// Whether a message for an instrument on this shard reaches a
    /// market-by-order feed. As [`top_of_book_carries`](Self::top_of_book_carries).
    fn market_by_order_carries(&self, shard: Option<usize>) -> bool {
        self.feeds.carries_market_by_order()
            && shard.is_none_or(|shard| {
                self.feeds.market_by_order_on(shard).is_some() && !self.feeds.depth_ended(shard)
            })
    }

    /// Whether an intent for an instrument on this shard reaches an
    /// order-intent feed. As [`top_of_book_carries`](Self::top_of_book_carries):
    /// a handle on no shard answers `true`, so the lowering refuses it as an
    /// unknown instrument.
    fn order_intent_carries(&self, shard: Option<usize>) -> bool {
        self.feeds.carries_order_intent()
            && shard.is_none_or(|shard| self.feeds.order_intent_on(shard).is_some())
    }

    /// Whether a perp-stats message for an instrument on this shard reaches a
    /// perp-stats feed. As [`top_of_book_carries`](Self::top_of_book_carries):
    /// a handle on no shard answers `true`, so the lowering refuses it as an
    /// unknown instrument.
    fn perp_stats_carries(&self, shard: Option<usize>) -> bool {
        self.feeds.carries_perp_stats()
            && shard.is_none_or(|shard| self.feeds.perp_stats_on(shard).is_some())
    }

    /// One perpetual's statistics from one poll, routed (design, Part 3,
    /// Decision 11).
    ///
    /// 1. **The shard**, the instrument's, as a quote's is. A shard with no
    ///    perp-stats feed counts the event unroutable, before any lowering.
    /// 2. **The lowering.** An unknown instrument refuses the whole message:
    ///    there is no `Instrument ID` to publish under. Counted, and nothing
    ///    is sent.
    /// 3. **The send**, packed on the shard's perp-stats mktdata.
    /// 4. **Each field the wire cannot carry exactly** was written as
    ///    unavailable, and is counted here by its reason. Two refused fields
    ///    count two. The message is sent all the same: its fields are
    ///    independent statistics, and the pass is the recovery.
    /// 5. **Settled**, so a datagram the MTU sent is reported as published.
    ///
    /// No latency arrival: a perp-stats message carries only our fetch time,
    /// and `venue_to_recv` needs the venue's.
    fn perp_stats(&mut self, instrument: InstrumentRef, stats: &PerpStats<'_>) {
        let shard = self.shard_of(instrument);
        if !self.perp_stats_carries(shard) {
            self.unroutable += 1;
            return;
        }
        let lowered = match lower_perp_stats(self.refdata.instruments(), instrument, stats) {
            Ok(lowered) => lowered,
            Err(error) => {
                self.refusals.record(error, &self.metrics);
                return;
            }
        };
        let Some(pipeline) = shard.and_then(|shard| self.feeds.perp_stats_on_mut(shard)) else {
            self.unroutable += 1;
            return;
        };
        let now_mono = dz_publisher_refdata::Clock::monotonic_ns(&self.clock);
        let now_unix = self.clock.unix_ns();
        let _ = timed(&self.metrics, EgressMessageType::PerpStats, || {
            pipeline.send_perp_stats(&lowered.message, now_mono, now_unix)
        });
        for error in lowered.refused.iter() {
            self.refusals.record(error, &self.metrics);
        }
        self.settle_live(shard);
    }

    /// One intent, routed (design, Part 2, Decision 5).
    ///
    /// **An intent that names an instrument** goes to that instrument's shard,
    /// as a quote does: routed before it is lowered, so an intent no
    /// order-intent feed carries is counted unroutable and never refused. A
    /// handle on no shard reaches the lowering and is refused there as an
    /// unknown instrument.
    ///
    /// **An account-wide intent** goes to the one shard that carries
    /// order-intent, lowered with that feed's `Source ID`. A process carries
    /// the feed on at most one shard
    /// ([`crate::StartupError::OrderIntentOnTwoShards`]), because the
    /// specification gives a venue one `Source ID`, so one copy is every
    /// subscriber's. With no order-intent feed in the process it is counted
    /// unroutable.
    ///
    /// A refusal is counted by reason and sends nothing.
    fn intent(&mut self, intent: &Intent<'_>, arrival: Option<Arrival>) {
        let now_mono = dz_publisher_refdata::Clock::monotonic_ns(&self.clock);
        let now_unix = self.clock.unix_ns();
        let shard = match intent.instrument() {
            Some(instrument) => self.shard_of(instrument),
            None => self.feeds.order_intent_shard(),
        };
        if !self.order_intent_carries(shard) {
            self.unroutable += 1;
            return;
        }
        // Read only for an account-wide intent; an instrument's intent
        // states its instrument's own. A handle on no shard has none and is
        // refused as an unknown instrument before the value is read, so the
        // order-intent shard's stands in. One exists: the check above passed.
        let Some(account_source_id) = shard
            .or_else(|| self.feeds.order_intent_shard())
            .and_then(|shard| self.feeds.order_intent_on(shard))
            .map(FeedPipeline::source_id)
        else {
            self.unroutable += 1;
            return;
        };
        let lowered = match lower_intent(self.refdata.instruments(), intent, account_source_id) {
            Ok(lowered) => lowered,
            Err(error) => {
                self.refusals.record(error, &self.metrics);
                return;
            }
        };
        let Some(pipeline) = shard.and_then(|shard| self.feeds.order_intent_on_mut(shard)) else {
            self.unroutable += 1;
            return;
        };
        let sent = timed(&self.metrics, intent_message_type(&lowered), || {
            pipeline.send_intent(&lowered, now_mono, now_unix)
        });
        if let (Ok(()), Some(arrival)) = (sent, arrival) {
            pipeline.packed_arrival(arrival);
        }
        self.settle_live(shard);
    }

    /// The shard an order event leaves by, or `None` when it is counted and
    /// dropped instead: no market-by-order feed carries it, or its instrument
    /// is held for recovery.
    ///
    /// **Asked before the lowering**, which stamps `Per-Instrument Seq`: a
    /// number spent on a message no feed carries is a gap every subscriber
    /// reads as loss. `Some(None)` is a handle the published set does not
    /// hold, left for the lowering to refuse as an unknown instrument, as the
    /// depth branches do.
    fn order_route(&mut self, instrument: InstrumentRef) -> Option<Option<usize>> {
        let shard = self.shard_of(instrument);
        if !self.market_by_order_carries(shard) {
            self.unroutable += 1;
            return None;
        }
        if self.is_held(instrument) {
            self.held_for_recovery += 1;
            return None;
        }
        Some(shard)
    }

    /// Send one lowered order message on its shard's market-by-order feed, or
    /// count its refusal and reset its instrument, or end the channel when
    /// its series has run out.
    ///
    /// One body for the four order branches, which differ only in the
    /// message and the send it takes.
    ///
    /// # A refused order delta resets its instrument
    ///
    /// The adapter applied the event to its own book, and subscribers never
    /// see it. A refused execution leaves an order they already hold at its
    /// old quantity, 10 where the adapter holds 6, and a refused add or
    /// cancel leaves an order missing or left behind. No number was spent,
    /// so no subscriber sees a gap, and the book would stay wrong until the
    /// order next changes, or for good. So the refusal is announced as
    /// [`desynchronised`](EventSink::desynchronised) is: one
    /// `InstrumentReset`, the hold, and the recovery snapshot, which reads
    /// the adapter's book with the refused event in it.
    ///
    /// The reset carries `RESET_PUBLISHER_INCONSISTENCY`, not the
    /// unspecified reason an adapter's [`Desync::Unspecified`] maps to. The
    /// publisher found its own published book diverged, and an operator
    /// reading the reason can tell this from a venue that gave none.
    ///
    /// One reset for any number of refusals: while the instrument is held
    /// its events are dropped before the lowering, so nothing is refused
    /// again until the recovery has left. A recovery that refuses is retried
    /// at the same anchor, as for any reset.
    ///
    /// A handle on no shard is not reset: it names no instrument this
    /// publisher announced, so subscribers hold no book for it to correct.
    fn send_order<M>(
        &mut self,
        instrument: InstrumentRef,
        shard: Option<usize>,
        lowered: Result<M, OrderLoweringError>,
        arrival: Option<Arrival>,
        message_type: EgressMessageType,
        send: impl FnOnce(&mut FeedPipeline<MarketByOrder>, &M) -> Result<(), EgressError>,
    ) {
        let message = match lowered {
            Ok(message) => message,
            Err(OrderLoweringError::Refused(error)) => {
                self.refusals.record(error, &self.metrics);
                if shard.is_some() {
                    self.reset_instrument(instrument, ResetCause::PublisherInconsistency);
                }
                return;
            }
            Err(OrderLoweringError::SequenceExhausted { instrument_id }) => {
                self.sequence_exhausted(shard, instrument_id);
                return;
            }
        };
        // Resolved before the send, not unwrapped inside it, for the reason
        // the `Level` branch gives.
        let Some(pipeline) = shard.and_then(|shard| self.feeds.market_by_order_on_mut(shard))
        else {
            self.unroutable += 1;
            return;
        };
        let sent = timed(&self.metrics, message_type, || send(pipeline, &message));
        if let (Ok(()), Some(arrival)) = (sent, arrival) {
            pipeline.packed_arrival(arrival);
        }
        self.settle_live(shard);
    }

    /// An order delta found its instrument's `Per-Instrument Seq` at
    /// `u32::MAX`: the channel ends here, and the process at the next tick.
    ///
    /// Not a refusal to count and move past. Every later delta for the
    /// instrument would meet the same end, so its book on every subscriber
    /// would stop while the channel went on, and a reset cannot help: the
    /// recovery snapshot states the series where it is. Only a new era
    /// restarts it, and the era is the process. So the finding goes to the
    /// consistency guard, as [`Inconsistency::BookLost`] does, and the shard's
    /// depth feed sends nothing more from here, its teardown included.
    ///
    /// What was packed before the refused delta is true and leaves first: it
    /// is what subscribers were owed before the series ran out. So does the
    /// rest of a paced snapshot in flight, whose group has begun: a group
    /// with no end is one the checker grades a violation, and the teardown
    /// that would otherwise end it sends nothing on this channel.
    fn sequence_exhausted(&mut self, shard: Option<usize>, instrument_id: u32) {
        // The lowering resolved the instrument before it looked at the
        // series, so the handle is on a shard.
        let Some(shard) = shard else {
            return;
        };
        let now_mono = dz_publisher_refdata::Clock::monotonic_ns(&self.clock);
        let now_unix = self.clock.unix_ns();
        if let Some(pipeline) = self.feeds.depth_on_mut(shard) {
            let _ = pipeline.flush_mktdata(now_mono, now_unix);
            let _ = pipeline.finish_snapshot(now_unix);
        }
        self.settle_live(Some(shard));
        let channel_id = self
            .feeds
            .depth_on(shard)
            .map_or(0, DepthPipeline::channel_id);
        if let Some(feeds) = self.feeds.shard_mut(shard) {
            feeds.end_depth();
        }
        self.consistency.found(Inconsistency::SequenceExhausted {
            channel_id,
            instrument_id,
        });
    }

    /// Reset one instrument: announce the discard on the wire, record the
    /// recovery it owes and, on market-by-order, hold it. What
    /// [`desynchronised`](EventSink::desynchronised) documents, for either
    /// cause; the cause decides only the reason byte.
    fn reset_instrument(&mut self, instrument: InstrumentRef, cause: ResetCause) {
        let now_mono = dz_publisher_refdata::Clock::monotonic_ns(&self.clock);
        let now_unix = self.clock.unix_ns();

        let shard = self.shard_of(instrument);
        if !self.depth_carries(shard) {
            // No depth feed on this instrument's shard carries `0x14`, so there
            // is nothing to announce and nothing to recover. Counted as
            // unroutable, which is what every other event no enabled feed
            // carries is counted as.
            self.unroutable += 1;
            return;
        }
        // A paced snapshot in flight on this channel ends first, whole, for
        // whichever instrument. The wire allows a reset inside another
        // instrument's group, but a checker that drops the channel's open
        // group on any reset then grades the rest of that group a
        // violation, so the two are never interleaved. The finish charges
        // what it sent to the pacer, which later ticks repay.
        let refused = shard
            .and_then(|shard| self.feeds.depth_on_mut(shard))
            .and_then(|depth| depth.finish_snapshot(now_unix).err());
        if let Some(error) = refused {
            self.snapshot_refusals.record(&SnapshotError::Egress(error));
        }
        // The anchor is where **this instrument's own channel** is now: the
        // reset takes effect immediately, so it is the number the datagram
        // carrying it will take, read off that shard's send path because
        // nothing else knows it. Read off another shard's it is a number from
        // another channel instance's series, which the subscriber will compare
        // against its own — a wrong answer, not a late one.
        let anchor = shard
            .and_then(|shard| self.feeds.depth_on_mut(shard))
            .and_then(|depth| depth.anchor_sequence(now_mono, now_unix))
            .unwrap_or(0);
        self.settle_live(shard);

        // The same message from either lowering, and neither touches its
        // series; the reset is lowered by the feed's own.
        let orders = shard.is_some_and(|shard| self.feeds.market_by_order_on(shard).is_some());
        let lowered = match cause {
            ResetCause::Adapter(reason) if orders => self.orders.lower_instrument_reset(
                self.refdata.instruments(),
                instrument,
                now_unix,
                reason,
                anchor,
            ),
            ResetCause::Adapter(reason) => self.depth.lower_instrument_reset(
                self.refdata.instruments(),
                instrument,
                now_unix,
                reason,
                anchor,
            ),
            // The lowerings map the adapter's vocabulary and nothing else, so
            // the publisher's own statement is composed here, from the same
            // table and with the same anchor.
            ResetCause::PublisherInconsistency => {
                self.refdata.instruments().get(instrument).map(|inst| {
                    InstrumentReset::anchored_at(
                        inst.instrument_id,
                        RESET_PUBLISHER_INCONSISTENCY,
                        anchor,
                        now_unix,
                    )
                })
            }
        };
        match lowered {
            Ok(reset) => {
                // **Resolved before the send, not unwrapped inside
                // it.** The guard above answers `true` for an
                // instrument on no shard, deliberately, so that the
                // lowering refuses it as an unknown instrument — a
                // better diagnostic than *unroutable*. What that leaves
                // is a send path reached with an index the send paths
                // may not hold, and it panicked. It survives today only
                // because the lowering opens with `instruments.get(..)?`
                // and the registry clears that table and the slot
                // together — an invariant in another crate that nothing
                // here states. Counted instead.
                let Some(pipeline) = shard.and_then(|shard| self.feeds.depth_on_mut(shard)) else {
                    self.unroutable += 1;
                    return;
                };
                let (source_id, feed) = (pipeline.source_id(), pipeline.feed());
                let channel_id = pipeline.channel_id();
                let sent = timed(&self.metrics, EgressMessageType::InstrumentReset, || {
                    pipeline.send_instrument_reset(&reset, now_mono, now_unix)
                });
                let reached_wire = !pipeline.mktdata_route_down();
                if sent.is_ok() {
                    // Recorded only once the announcement reached the wire. A
                    // snapshot owed for a reset no subscriber saw would arrive
                    // with an anchor nobody is waiting for, and a hold for one
                    // would pause an instrument no subscriber was told about.
                    self.owed.push((instrument, reset.new_anchor_seq));
                    if orders {
                        self.hold(instrument);
                    }
                    self.published(
                        source_id,
                        feed,
                        channel_id,
                        reached_wire,
                        now_mono,
                        now_unix,
                    );
                }
            }
            Err(error) => self.refusals.record(error, &self.metrics),
        }
    }

    /// Forward the reference-data owner's counts to the registry, as deltas.
    ///
    /// The refdata crate constructs no metric — the normative set is closed and
    /// a series is not its to invent — so what it publishes is numbers, each
    /// documented against the family it belongs to. This is the other half of
    /// that arrangement, and every mapping here is the one that crate's own
    /// documentation states. `declined_at_cap` maps to nothing, deliberately: it
    /// is the selection policy working, and a series that climbed whenever a
    /// venue listed more instruments than a feed publishes would be alerting on
    /// the normal case.
    fn forward_counts(&mut self) {
        let counts = self.refdata.counts();
        let refdata = self.metrics.refdata();
        for _ in 0..counts.admitted.saturating_sub(self.forwarded.admitted) {
            refdata.new_listing();
        }
        for _ in 0..counts.delisted.saturating_sub(self.forwarded.delisted) {
            refdata.delisting();
        }
        for _ in 0..counts
            .definitions_emitted
            .saturating_sub(self.forwarded.definitions_emitted)
        {
            refdata.definition_emitted();
        }
        // The refdata crate's own mapping: an instrument the venue listed and
        // whose numbers cannot be stated on the wire is a reference-data load
        // that did not fully load, under the load-error family's `schema`
        // reason.
        for _ in 0..counts
            .declined_unrepresentable
            .saturating_sub(self.forwarded.declined_unrepresentable)
        {
            refdata.load_error(RefdataLoadErrorReason::Schema);
        }
        // An offer stating a venue key the configuration did not declare. The
        // same family under its `config` reason, because the instrument was
        // fine: on `schema` a configuration mismatch that declines every keyed
        // offer would read as bad instrument data.
        for _ in 0..counts
            .declined_venue_key_undeclared
            .saturating_sub(self.forwarded.declined_venue_key_undeclared)
        {
            refdata.load_error(RefdataLoadErrorReason::Config);
        }
        // An adapter and a configuration that disagree on whether IDs are
        // stated: `config`, for the reason above.
        for _ in 0..counts
            .declined_stated_id_mismatch
            .saturating_sub(self.forwarded.declined_stated_id_mismatch)
        {
            refdata.load_error(RefdataLoadErrorReason::Config);
        }
        // A moved stated ID, and under `"stated"` a stated ID another
        // instrument holds: `schema`, because what failed is the venue's
        // statement of the instrument. Under a derived allocation a collision
        // is the hash's, and the derived design maps it to no family.
        let mut schema = counts
            .declined_id_moved
            .saturating_sub(self.forwarded.declined_id_moved);
        if self.refdata.id_allocation() == IdAllocation::Stated {
            schema += counts
                .declined_id_unavailable
                .saturating_sub(self.forwarded.declined_id_unavailable);
        }
        for _ in 0..schema {
            refdata.load_error(RefdataLoadErrorReason::Schema);
        }
        self.forwarded = counts;

        let published = i64::try_from(self.refdata.published()).unwrap_or(i64::MAX);
        // Per `Channel ID`, and read from the shard that owns that channel.
        // `Manifest Seq` increments when the published set changes *on this
        // channel*, so one process-wide value written to every series would
        // move a quiet channel's gauge for an admission its subscribers cannot
        // see — and an operator watching the gauge that mirrors the wire would
        // be looking at a number no datagram carries.
        for shard in 0..self.feeds.shard_count() {
            let Some(name) = self.feeds.shard_name(shard) else {
                continue;
            };
            let Some(manifest_seq) = self.refdata.manifest_seq(name) else {
                continue;
            };
            let valid = self.refdata.is_valid(name);
            // The count this shard's channels actually state on the wire.
            // `published()` is the process's, which is the cap's number: written
            // to every channel it would report N times what any subscriber will
            // ever receive a message for.
            let on_shard = self.refdata.published_on(name).unwrap_or(0);
            // The shard's own `Source ID`: two engines may each publish on one
            // `Channel ID`, and each writes its own series.
            let Some(source_id) = self.feeds.source_id_on(shard) else {
                continue;
            };
            let source_id = source_id.get();
            for channel_id in self.feeds.channel_ids_on(shard) {
                refdata.set_manifest_seq(source_id, channel_id, u64::from(manifest_seq));
                refdata.set_manifest_valid(source_id, channel_id, valid);
                refdata.set_instruments_current(source_id, channel_id, on_shard);
            }
        }
        self.metrics.book().set_instruments_published(published);
    }

    /// The consistency guard's exit when the reference-data registry has
    /// faulted, and `None` while it has not.
    ///
    /// For a caller about to send: a listings poll whose flush failed leaves
    /// the registry holding IDs that are not known to be durable, and nothing
    /// may name them on the wire. [`tick`](Self::tick) reads it first.
    pub fn refdata_fault_exit(&mut self) -> Option<Exit> {
        self.refdata.fault()?;
        self.check_consistency();
        self.consistency.check()
    }

    /// Read the two states the publisher cannot recover from in place.
    fn check_consistency(&mut self) {
        if let Some(sink) = self.feeds.dark_transmitter() {
            self.consistency.found(Inconsistency::EgressDark { sink });
        }
        if let Some(fault) = self.refdata.fault() {
            let detail = fault.to_string();
            self.consistency
                .found(Inconsistency::StateUnpersistable { detail });
        }
    }

    /// One message reached the wire, on the channel that carried it.
    ///
    /// Two recordings, and the `channel_id` is why there are two. The guard and
    /// `dz_publisher_idle_guard_last_update_timestamp_seconds` are the
    /// publisher's: *upstream in, nothing out* is a process-wide conjunction,
    /// and a guard that ended the process over one channel's silence would
    /// restart every other channel with it. What that leaves invisible is one
    /// feed of several going silent while a sibling keeps the process-wide
    /// gauge at *now*, so the same event also sets
    /// `dz_publisher_channel_last_published_timestamp_seconds` for the channel
    /// it reached. One function, so a call site cannot record one and forget
    /// the other.
    ///
    /// A message that reaches two channels calls this twice, which is exactly
    /// what it means: each channel has its own silence, and the process-wide
    /// half is a set to the same value.
    ///
    /// This is where `dz_publisher_recv_to_send_latency_seconds` would be
    /// observed and is not: it wants the interval between the payload arriving
    /// and the datagram leaving, and there is no way here to reach the first
    /// half of it. `Payload::recv_ts_ns` belongs to the driver, and
    /// `EventSink` — which is the whole of what this type is handed — does not
    /// carry it. Named here rather than left as a silently empty family; see
    /// the crate documentation.
    fn published(
        &mut self,
        source_id: SourceId,
        feed: &'static str,
        channel_id: u8,
        reached_wire: bool,
        now_mono_ns: u64,
        now_unix_ns: u64,
    ) {
        let unix_seconds = unix_seconds(now_unix_ns);
        self.idle.published(now_mono_ns);
        self.metrics
            .process()
            .set_idle_guard_last_update(unix_seconds);
        // A fan-out whose transmitter has no route still returns `Ok`, so the
        // caller says whether the datagram left, read off the mktdata fan-out
        // of the pipeline that sent it. The idle guard is fed regardless, so
        // the outage is bounded by `MAX_ROUTE_DOWN` and not by an `idle_guard`
        // set shorter than it; the channel's freshness is not.
        if reached_wire {
            self.metrics.channel().set_last_published(
                source_id.get(),
                feed,
                channel_id,
                unix_seconds,
            );
        }
    }

    /// This payload's arrival, for a message that came from upstream.
    const fn arrival(&self, source_ts_ns: u64, kind: EventKind) -> Option<Arrival> {
        match self.payload_recv_ts_ns {
            Some(recv_ts_ns) => Some((recv_ts_ns, source_ts_ns, kind)),
            None => None,
        }
    }

    /// Send every packed live datagram.
    ///
    /// The depth feed, the order-intent feed and the perp-stats feed on every
    /// shard, and top-of-book where it packs, which is under the threaded model only: an
    /// inline venue's top-of-book sent each message as it came and has
    /// nothing open here.
    fn flush_live(&mut self) {
        let now_mono = dz_publisher_refdata::Clock::monotonic_ns(&self.clock);
        let now_unix = self.clock.unix_ns();
        for shard in 0..self.feeds.shard_count() {
            if let Some(pipeline) = self.feeds.depth_on_mut(shard) {
                let _ = pipeline.flush_mktdata(now_mono, now_unix);
            }
            if let Some(pipeline) = self.feeds.top_of_book_on_mut(shard) {
                if pipeline.packs_live() {
                    let _ = pipeline.flush_mktdata(now_mono, now_unix);
                }
            }
            if let Some(pipeline) = self.feeds.order_intent_on_mut(shard) {
                let _ = pipeline.flush_mktdata(now_mono, now_unix);
            }
            if let Some(pipeline) = self.feeds.perp_stats_on_mut(shard) {
                let _ = pipeline.flush_mktdata(now_mono, now_unix);
            }
            self.settle_live(Some(shard));
        }
        // Every datagram of the batch is decided, on both feeds.
        self.trade_outcomes.clear();
        self.deferred_fallbacks.clear();
    }

    /// Send every packed live datagram whose first message has waited
    /// [`MAX_LIVE_HOLD`] or longer.
    ///
    /// Every shard and not only the one an event is for: the case this exists
    /// for is a shard the current traffic is not reaching.
    ///
    /// The same under both models. Top-of-book has no hold: under the
    /// threaded model it leaves at the end of each batch, and inline it is
    /// never packed.
    fn flush_expired_live(&mut self) {
        let now_mono = dz_publisher_refdata::Clock::monotonic_ns(&self.clock);
        let hold = u64::try_from(MAX_LIVE_HOLD.as_nanos()).unwrap_or(u64::MAX);
        let expired =
            |since: Option<u64>| since.is_some_and(|since| now_mono.saturating_sub(since) >= hold);
        for shard in 0..self.feeds.shard_count() {
            let depth = expired(
                self.feeds
                    .depth_on(shard)
                    .and_then(DepthPipeline::live_held_since),
            );
            let intent = expired(
                self.feeds
                    .order_intent_on(shard)
                    .and_then(FeedPipeline::live_held_since),
            );
            let perp_stats = expired(
                self.feeds
                    .perp_stats_on(shard)
                    .and_then(FeedPipeline::live_held_since),
            );
            if depth || intent || perp_stats {
                let now_unix = self.clock.unix_ns();
                if depth {
                    if let Some(pipeline) = self.feeds.depth_on_mut(shard) {
                        let _ = pipeline.flush_mktdata(now_mono, now_unix);
                    }
                }
                if intent {
                    if let Some(pipeline) = self.feeds.order_intent_on_mut(shard) {
                        let _ = pipeline.flush_mktdata(now_mono, now_unix);
                    }
                }
                if perp_stats {
                    if let Some(pipeline) = self.feeds.perp_stats_on_mut(shard) {
                        let _ = pipeline.flush_mktdata(now_mono, now_unix);
                    }
                }
                self.settle_live(Some(shard));
            }
        }
    }

    /// The threaded loop ended a batch with more queued: send top-of-book's
    /// packed datagrams and any held datagram whose hold has expired, and keep
    /// the rest open.
    ///
    /// Every top-of-book copy of a trade is decided here, so a depth fallback
    /// that already left is settled. A trade whose depth copy is still packed
    /// keeps top-of-book's outcome until that datagram leaves. The rest are
    /// dropped, so a backlog that never drains does not grow the map: tokens
    /// rise, and a held datagram holds the newest ones.
    fn send_per_batch(&mut self) {
        let now_mono = dz_publisher_refdata::Clock::monotonic_ns(&self.clock);
        let now_unix = self.clock.unix_ns();
        for shard in 0..self.feeds.shard_count() {
            if let Some(pipeline) = self.feeds.top_of_book_on_mut(shard) {
                if pipeline.packs_live() {
                    let _ = pipeline.flush_mktdata(now_mono, now_unix);
                }
            }
            self.settle_live(Some(shard));
        }
        self.flush_expired_live();
        self.deferred_fallbacks.clear();
        let oldest_held = (0..self.feeds.shard_count())
            .filter_map(|shard| {
                self.feeds
                    .depth_on(shard)
                    .and_then(DepthPipeline::first_packed_fallback_token)
            })
            .min();
        match oldest_held {
            Some(oldest) => self.trade_outcomes.retain(|&token, _| token >= oldest),
            None => self.trade_outcomes.clear(),
        }
    }

    /// Report what left a shard's packing send paths at the instant it left.
    fn settle_live(&mut self, shard: Option<usize>) {
        let Some(shard) = shard else {
            return;
        };
        let timestamp_kind = self.venue_timestamp_kind;
        let metrics = &self.metrics;
        let top = self
            .feeds
            .top_of_book_on_mut(shard)
            .filter(|pipeline| pipeline.packs_live())
            .and_then(|pipeline| {
                let settled = settle(pipeline, metrics, timestamp_kind);
                self.trade_outcomes.extend(pipeline.resolved_tokens());
                settled
            });
        let deferred = &mut self.deferred_fallbacks;
        let depth = self.feeds.depth_on_mut(shard).and_then(|depth| {
            dispatch!(depth, pipeline => {
                let reached_wire = !pipeline.mktdata_route_down();
                deferred.extend(pipeline.sent_fallback_arrivals().map(
                    |(arrival, sent_unix_ns, token)| (arrival, sent_unix_ns, token, reached_wire),
                ));
                settle(pipeline, metrics, timestamp_kind)
            })
        });
        // An intent is on no other feed, so it has no fallback to defer.
        let intent = self
            .feeds
            .order_intent_on_mut(shard)
            .and_then(|pipeline| settle(pipeline, metrics, timestamp_kind));
        // Nor is a perp-stats message, and it records no arrival: settling
        // reports only that its datagram left.
        let perp_stats = self
            .feeds
            .perp_stats_on_mut(shard)
            .and_then(|pipeline| settle(pipeline, metrics, timestamp_kind));
        // A trade on both feeds is measured on top-of-book where that copy
        // left, and on depth where it did not, each decided by its own
        // datagram. A fallback whose top-of-book copy is still packed waits.
        let outcomes = &mut self.trade_outcomes;
        self.deferred_fallbacks
            .retain(|&(arrival, sent_unix_ns, token, reached_wire)| {
                let Some(top_left) = outcomes.remove(&token) else {
                    return true;
                };
                if !top_left && reached_wire {
                    observe_arrival_latency(metrics, timestamp_kind, arrival, sent_unix_ns);
                }
                false
            });
        for (source_id, feed, channel_id, reached_wire, sent_mono_ns, sent_unix_ns) in
            [depth, top, intent, perp_stats].into_iter().flatten()
        {
            self.published(
                source_id,
                feed,
                channel_id,
                reached_wire,
                sent_mono_ns,
                sent_unix_ns,
            );
        }
    }
}

/// Observe the latency of every message that left one packing send path, and
/// say whether a packed datagram left: `(feed, channel_id, reached_wire,
/// monotonic, unix)` of the last one, for the channel's freshness and the idle
/// guard.
/// Whether the rotation of `shard` takes an instrument: one of the shard's
/// own, and not held for its recovery.
///
/// The slots are shared across shards, so a rotation that walked all of them
/// would spend most of its ticks on instruments another channel serves and
/// lap its own set as many times too slowly as there are shards. A held
/// instrument is skipped: its recovery covers it, and it comes back on the
/// next lap.
fn rotation_takes<'a, S: StateStore, K: Clock + Clone>(
    refdata: &'a Registry<S, K>,
    held: &'a [bool],
    shard: usize,
) -> impl Fn(InstrumentRef) -> bool + 'a {
    move |instrument| {
        refdata.shard_of(instrument) == Some(shard)
            && !held
                .get(instrument.index() as usize)
                .copied()
                .unwrap_or(false)
    }
}

fn settle<F: EmittedFeed>(
    pipeline: &mut FeedPipeline<F>,
    metrics: &PublisherMetrics,
    timestamp_kind: Option<TimestampKind>,
) -> Option<(SourceId, &'static str, u8, bool, u64, u64)> {
    let source_id = pipeline.source_id();
    let feed = pipeline.feed();
    let channel_id = pipeline.channel_id();
    let reached_wire = !pipeline.mktdata_route_down();
    for (arrival, sent_unix_ns) in pipeline.sent_arrivals() {
        // Not a latency: the datagram did not leave. See `published`.
        if reached_wire {
            observe_arrival_latency(metrics, timestamp_kind, arrival, sent_unix_ns);
        }
    }
    pipeline
        .take_live_sent()
        .map(|(sent_mono_ns, sent_unix_ns)| {
            (
                source_id,
                feed,
                channel_id,
                reached_wire,
                sent_mono_ns,
                sent_unix_ns,
            )
        })
}

/// The two families that measure from a payload's arrival.
///
/// Observed only for a message whose event arrived **inside a payload
/// scope**: a snapshot pulled on the runtime's cadence, a definition from
/// the refdata cycle and a heartbeat never came from upstream, so a
/// latency measured for one would be measuring this process against
/// itself.
///
/// Both differences are taken against the **wall** clock, because
/// `recv_ts_ns` is a wall or kernel reading and nothing in the types stops
/// the wrong pairing. A monotonic reading differenced against a wall stamp
/// is a number with no meaning that a histogram will happily accept.
///
/// `venue_to_recv` needs a kind to label the observation with, so an
/// adapter that reads a venue clock and does not declare which one leaves
/// it unobserved rather than mislabelled.
///
/// **A `source_ts_ns` of 0 is the value for "not available", and is not
/// observed.** A venue may stamp some of its message types and not others, and
/// an adapter for one declares its kind and leaves the unstamped events at 0.
/// Differenced against a receive stamp, 0 is fifty-odd years of latency in the
/// top bucket, so the event is skipped for `venue_to_recv` alone:
/// `recv_to_send` needs no venue clock and is observed for it as for any other.
fn observe_arrival_latency(
    metrics: &PublisherMetrics,
    venue_timestamp_kind: Option<TimestampKind>,
    (recv_ts_ns, source_ts_ns, kind): Arrival,
    sent_unix_ns: u64,
) {
    let latency = metrics.latency();
    // Saturating, because a venue clock ahead of ours is a clock-skew
    // observation and not a negative duration. Zero is the honest floor.
    latency.observe_recv_to_send(kind, seconds(sent_unix_ns.saturating_sub(recv_ts_ns)));
    if let Some(kind) = venue_timestamp_kind {
        if source_ts_ns != 0 {
            latency.observe_venue_to_recv(kind, seconds(recv_ts_ns.saturating_sub(source_ts_ns)));
        }
    }
}

/// The egress label of one lowered intent, for its encode duration.
const fn intent_message_type(intent: &IntentMessage) -> EgressMessageType {
    match intent {
        IntentMessage::New(_) => EgressMessageType::OrderNew,
        IntentMessage::Cancel(_) => EgressMessageType::OrderCancelByOrderId,
        IntentMessage::CancelByClientId(_) => EgressMessageType::OrderCancelByClientId,
        IntentMessage::Modify(_) => EgressMessageType::OrderModify,
        IntentMessage::ScheduleCancel(_) => EgressMessageType::ScheduleCancel,
    }
}

/// A nanosecond difference as the seconds a histogram takes.
const fn seconds(nanos: u64) -> f64 {
    nanos as f64 / 1_000_000_000.0
}

/// The event-kind label for the send-side latency family.
///
/// The mapping the label's own vocabulary implies: everything that changes a
/// book is a book update, and a trade is a trade. `Event` is
/// `#[non_exhaustive]`, so a variant added upstream lands on the wildcard —
/// which is why it is written as an exhaustive-looking match with the wildcard
/// last and a comment rather than as a lookup: a new variant is a decision
/// somebody has to make here.
///
/// The order events are that decision made. An add, a cancel, an execute and
/// a reduce each change a resting order, so each is a book update, and an execute
/// stays one although it fills: the trade it belongs to is its own
/// [`Event::Trade`], which is the `trade` arrival. A trade with a liquidation
/// is still one trade. No new value names an order event, because the family's
/// two values are set by the normative playbook and the per-message-type
/// egress counters already split the order messages (design, Part 3,
/// Decision 14). A batch boundary is no event and records no arrival.
///
/// **An intent is a book update by name.** It changes no book, but a new
/// value would change a normative family's label set, which market-by-order
/// declined for the same reason. In an intent process `book_update` means
/// intents (order-intent design, Part 2, Decision 15). Named before the
/// wildcard, so it is a decision and not a default.
const fn event_kind(event: &Event<'_>) -> EventKind {
    match event {
        Event::Quote { .. }
        | Event::Level { .. }
        | Event::Clear { .. }
        | Event::OrderAdd { .. }
        | Event::OrderCancel { .. }
        | Event::OrderExecute { .. }
        | Event::OrderReduce { .. }
        | Event::Intent(_) => EventKind::BookUpdate,
        Event::Trade { .. } => EventKind::Trade,
        // Named, and never observed: the branch records no arrival, because
        // a perp-stats message carries only our fetch time. Filed under
        // `book_update` it would move a histogram an operator reads for book
        // latency once a second, and a new value would change a normative
        // label set.
        Event::PerpStats { .. } => EventKind::BookUpdate,
        // A new feed's message is a book update until somebody decides
        // otherwise, which is the safer default: the alternative labels it a
        // trade and puts it in a panel counting executions.
        _ => EventKind::BookUpdate,
    }
}

#[cfg(test)]
mod event_kind_tests {
    use dz_adapter_core::{
        Aggressor, CancelReason, Event, ExecFlags, InstrumentRef, LiquidatedSide, Liquidation,
        LiquidationMethod, OrderFlags, ReduceFlags, Scalar, Side, TradeFlags,
    };
    use dz_publisher_metrics::EventKind;

    use super::event_kind;

    const INSTRUMENT: InstrumentRef = InstrumentRef::from_admission(0);

    /// Each order event is a `book_update` by name, and a trade is a `trade`
    /// whether or not it carries a liquidation.
    ///
    /// The wildcard also returns `BookUpdate`, so the add and the cancel pass
    /// on it as well; the execute is the one a reader would most plausibly
    /// call a trade, and this pins that it is not. A future wildcard that
    /// returns `Trade` would fail all three.
    ///
    /// **The revert:** map `OrderExecute` to `Trade`, and its arrival lands in
    /// the panel counting trades beside the `Event::Trade` it came with.
    #[test]
    fn order_events_are_book_updates_and_a_trade_is_a_trade() {
        let px = Scalar::fixed(10_050, -2);
        let qty = Scalar::fixed(3, 0);
        let add = Event::OrderAdd {
            instrument: INSTRUMENT,
            source_ts_ns: 1,
            order_id: 7,
            side: Side::Bid,
            px,
            qty,
            flags: OrderFlags::NONE,
        };
        let cancel = Event::OrderCancel {
            instrument: INSTRUMENT,
            source_ts_ns: 2,
            order_id: 7,
            reason: CancelReason::UserCancel,
        };
        let execute = Event::OrderExecute {
            instrument: INSTRUMENT,
            source_ts_ns: 3,
            order_id: 7,
            px,
            qty,
            aggressor: Aggressor::Sell,
            trade_id: Some(11),
            flags: ExecFlags::NONE,
        };
        let reduce = Event::OrderReduce {
            instrument: INSTRUMENT,
            source_ts_ns: 4,
            order_id: 7,
            new_qty: qty,
            flags: ReduceFlags {
                position_lost: true,
            },
        };
        for event in [add, cancel, execute, reduce] {
            assert_eq!(event_kind(&event), EventKind::BookUpdate, "{event:?}");
        }

        let trade = |liquidation| Event::Trade {
            instrument: INSTRUMENT,
            source_ts_ns: 3,
            px,
            qty,
            aggressor: Aggressor::Sell,
            trade_id: Some(11),
            cumulative_volume: None,
            flags: TradeFlags::NONE,
            liquidation,
        };
        let liquidation = Liquidation {
            liquidated: LiquidatedSide::Long,
            adl: false,
            method: LiquidationMethod::Market,
            mark_px: None,
            user: None,
        };
        assert_eq!(event_kind(&trade(None)), EventKind::Trade);
        assert_eq!(event_kind(&trade(Some(liquidation))), EventKind::Trade);
    }

    /// An intent is a book update by name, whether it names an instrument or
    /// none. It changes no book, but the family's two values are normative,
    /// and `trade` would put it in a panel counting executions.
    ///
    /// **The revert:** map `Event::Intent` to `Trade`.
    #[test]
    fn an_intent_is_a_book_update() {
        use dz_adapter_core::{ActionEntry, ActionTag, CancelSchedule, Intent, IntentKind};
        let cancel = Intent {
            source_ts_ns: 1,
            action_tag: ActionTag::Primary(9),
            nonce: 9,
            signer: None,
            vault: None,
            kind: IntentKind::Cancel {
                instrument: INSTRUMENT,
                entry: ActionEntry::SINGLE,
                order_id: 7,
            },
        };
        let clear = Intent {
            kind: IntentKind::ScheduleCancel {
                schedule: CancelSchedule::Clear,
            },
            ..cancel
        };
        for intent in [cancel, clear] {
            assert_eq!(
                event_kind(&Event::Intent(&intent)),
                EventKind::BookUpdate,
                "{intent:?}"
            );
        }
    }
}

/// The metric label for what an adapter declared.
///
/// Exhaustive, so a fifth kind on either side fails to compile here. The two
/// copies exist because `dz-adapter-core` must depend on nothing, and they are
/// held to each other by a test in the transport crate.
const fn timestamp_kind(kind: VenueTimestampKind) -> TimestampKind {
    match kind {
        VenueTimestampKind::ExchangeRecv => TimestampKind::ExchangeRecv,
        VenueTimestampKind::MatchingEngine => TimestampKind::MatchingEngine,
        VenueTimestampKind::GatewaySend => TimestampKind::GatewaySend,
        VenueTimestampKind::BlockTime => TimestampKind::BlockTime,
    }
}

/// Time an encode and a send, and record it under the message type's own label.
///
/// A free function taking the registry rather than a method taking `&self`, so
/// that the borrow it needs is of one field: the closure it wraps holds
/// `&mut self.feeds`, and a method would borrow the whole of `self` alongside
/// it.
///
/// Two clock reads per message, on the hot path, and they are worth it: this is
/// the only normative latency family the runtime can honestly observe — the two
/// that measure from a payload's arrival cannot be reached from `EventSink` at
/// all — and a family nobody ever writes to is indistinguishable from a
/// publisher that has stopped.
fn timed<T>(
    metrics: &PublisherMetrics,
    message_type: EgressMessageType,
    send: impl FnOnce() -> T,
) -> T {
    let started = std::time::Instant::now();
    let outcome = send();
    metrics
        .latency()
        .observe_encode_duration(message_type, started.elapsed().as_secs_f64());
    outcome
}

/// The definitions one shard owes a tick.
#[derive(Clone, Copy)]
pub struct Owed<'a> {
    /// Owed at once, because the instrument's strike changed.
    pub strike_changes: &'a [PublishedDefinition],
    /// Owed by the definition cycle's pacing.
    pub cycle: &'a [PublishedDefinition],
}

/// Everything one feed's send path owes a tick.
///
/// A free function generic over the feed, because the two send paths are
/// different types and this is the same behaviour for both. The definitions and
/// the manifest arrive as arguments rather than being drained here, so that a
/// shard's pacer is asked once per tick however many of that shard's feeds are
/// enabled.
fn tick_pipeline<F: EmittedFeed>(
    pipeline: &mut FeedPipeline<F>,
    owed: Owed<'_>,
    manifest: &ManifestSummary,
    now_mono_ns: u64,
    now_unix_ns: u64,
) {
    if pipeline.heartbeat_due(now_mono_ns) {
        let _ = pipeline.send_heartbeat(now_mono_ns, now_unix_ns);
    }
    // A changed strike is not the published set, so its definition carries the
    // `Manifest Seq` the channel already has. The summary stating it leads the
    // datagram: after an admission a subscriber may not have been told that
    // sequence yet, and it discards a definition tagged with one it does not
    // know.
    if !owed.strike_changes.is_empty() {
        let _ = pipeline.pack_manifest(manifest, now_mono_ns, now_unix_ns);
        for entry in owed.strike_changes {
            let _ = pipeline.pack_definition(entry, now_unix_ns);
        }
    }
    for entry in owed.cycle {
        let _ = pipeline.pack_definition(entry, now_unix_ns);
    }
    if pipeline.manifest_due(now_mono_ns) {
        let _ = pipeline.send_manifest(manifest, now_mono_ns, now_unix_ns);
    }
    // After the packing, so a definition tick that did not fill a datagram
    // still reaches the wire this tick rather than waiting for the one that
    // does. The refdata port is where the pacing already bounds the volume.
    let _ = pipeline.flush(now_unix_ns);
}

/// See [`Publisher::send_live_per_batch`].
impl<S: StateStore, K: Clock + Clone> BatchSink for Publisher<S, K> {
    fn batch_applied(&mut self) {
        self.send_per_batch();
    }
}

impl<S: StateStore, K: Clock + Clone> EventSink for Publisher<S, K> {
    /// The upstream said something the adapter recognised.
    ///
    /// This is where the idle guard's *upstream* half comes from, and it is the
    /// right signal rather than the convenient one: bytes off a socket include
    /// keepalives and acknowledgements, and a payload the adapter did not
    /// recognise was never going to produce a message. A recognised message
    /// was, which is what makes *upstream in, nothing out* mean something.
    ///
    /// The metric itself is recorded by the driver, which is the only layer that
    /// knows which connection delivered it.
    fn upstream_message(&mut self, _message_type: &'static str) {
        let now_ns = dz_publisher_refdata::Clock::monotonic_ns(&self.clock);
        self.idle.upstream(now_ns);
    }

    /// The adapter no longer trusts its own book for one instrument.
    ///
    /// Three things happen, in this order, and the order is the contract: the
    /// discard is announced on the wire anchored at the number its own datagram
    /// takes, the instrument is recorded as owing a recovery snapshot, and
    /// nothing else about the channel changes — every other instrument on it is
    /// unaffected, which is the whole point of a per-instrument signal.
    ///
    /// The snapshot is **owed, not sent here.** A subscriber discards any
    /// snapshot for the instrument with an older anchor, so it has to be
    /// captured after this message and before the next delta for that
    /// instrument — and capturing a book costs a walk of it, which does not
    /// belong inside an adapter's callback. [`recover_owed`](Self::recover_owed)
    /// is what the caller runs.
    ///
    /// **On market-by-order the instrument is also held**: its order events
    /// are dropped, uncounted against its series, until the recovery
    /// snapshot's end has left. The wire requires the pause, and an order
    /// message between the reset and the recovery is a delta for a book the
    /// subscriber has just been told to discard. Dropping loses nothing: the
    /// recovery reads the adapter's book as it then stands, which includes
    /// every dropped event, and no number was spent on them. Market-by-price
    /// is not held: its levels are absolute, and one between the reset and
    /// the recovery is harmless to a level book.
    ///
    /// **A paced snapshot in flight on the channel ends first**, whole,
    /// whichever instrument it is for, so a reset never falls inside another
    /// instrument's group on the snapshot port. That burst is the pacing
    /// bound's one exemption (see [`crate::pacing`]). What it sent is charged
    /// to the channel's pacer as a debt, and the rotation captures nothing on
    /// the channel until the rate has repaid it. With nothing in flight,
    /// nothing is charged, so a reset during the debt adds none.
    fn desynchronised(&mut self, instrument: InstrumentRef, reason: Desync) {
        self.reset_instrument(instrument, ResetCause::Adapter(reason));
    }

    /// The transport states which payload is being mapped, and withdraws it.
    ///
    /// Not something an adapter passes through: the wrapper the driver builds
    /// opens the scope before the adapter is handed anything and closes it on
    /// drop, so a parse error, an early return and an unwind all close it.
    /// There is nothing for an adapter to remember, which is why it cannot
    /// forget.
    fn payload_scope(&mut self, recv_ts_ns: Option<u64>) {
        // A payload that publishes no depth still means time has passed, and
        // it is the case the drain cannot see: the input is ready, so it never
        // drains.
        self.flush_expired_live();
        self.payload_recv_ts_ns = recv_ts_ns;
    }

    /// The adapter lost its whole book. Recorded in the consistency guard, so
    /// the next tick ends the process and the restart begins a new era; see
    /// [`Inconsistency::BookLost`].
    ///
    /// Not one reset per instrument: the wire forbids that for a channel-wide
    /// loss, because a subscriber cannot tell a burst of resets from many
    /// independent ones. Recorded rather than acted on here, because the
    /// teardown sends a manifest and `EndOfSession` on every channel and
    /// belongs between ticks, not inside an adapter's callback.
    fn book_lost(&mut self, reason: Desync) {
        self.consistency.found(Inconsistency::BookLost { reason });
    }

    /// The input has nothing more ready, so what is packed goes out now.
    /// Under the threaded model, the batch just applied left the queue empty.
    fn drained(&mut self) {
        self.flush_live();
    }

    /// The adapter's batch is complete: one `0x13 BatchBoundary` on every
    /// shard's depth feed, then that feed's open datagram, sent.
    ///
    /// **Every shard's**, because the boundary names no shard: it closes
    /// everything the adapter emitted since its last one, across the
    /// process. A shard the batch did not touch states an empty batch, which
    /// reads correctly; tracking which shards a batch touched would cost
    /// per-batch state to save one 16-byte message on a quiet channel.
    /// Top-of-book does not carry `0x13`.
    ///
    /// Each channel keeps its `Batch ID` rising until `u32::MAX`: `None` takes
    /// the channel's last ID plus one, and `Some(id)` is sent as its low 32
    /// bits when they rise, and replaced by the last plus one when they do
    /// not. Past `u32::MAX` the last plus one wraps to 0. A replaced ID is
    /// counted once per boundary, however many channels replaced it; see
    /// [`Self::batch_ids_replaced`] and [`FeedPipeline::take_batch_id`]. With
    /// no depth feed in the process the boundary has nowhere to go and is
    /// counted unroutable.
    ///
    /// Market-by-price carries it too: the wire requires the boundary of a
    /// publisher whose upstream batches. An adapter that states none sends
    /// none, so its output does not change.
    fn batch_boundary(&mut self, batch_id: Option<u64>, batch_ts_ns: u64) {
        self.flush_expired_live();
        if !self.feeds.carries_depth() {
            self.unroutable += 1;
            return;
        }
        let now_mono = dz_publisher_refdata::Clock::monotonic_ns(&self.clock);
        let now_unix = self.clock.unix_ns();
        let mut replaced_on_any = false;
        for shard in 0..self.feeds.shard_count() {
            let Some(depth) = self.feeds.depth_on_mut(shard) else {
                continue;
            };
            // Narrowed here, so the lowering's truncation to the low 32 bits
            // never sees an ID past `u32::MAX`.
            let (id, replaced) = depth.take_batch_id(batch_id);
            replaced_on_any |= replaced;
            let boundary = lower_batch_boundary(u64::from(id), batch_ts_ns);
            let _ = timed(&self.metrics, EgressMessageType::BatchBoundary, || {
                depth.send_batch_boundary(&boundary, now_mono, now_unix)
            });
            self.settle_live(Some(shard));
        }
        if replaced_on_any {
            self.batch_ids_replaced += 1;
        }
    }

    fn event(&mut self, event: Event<'_>) {
        // Before this event is packed, so it opens the next datagram rather
        // than joining one that has already waited too long.
        self.flush_expired_live();
        // Read once, before the match, so every branch labels its observation
        // the same way and a new branch cannot forget to.
        let kind = event_kind(&event);
        let now_mono = dz_publisher_refdata::Clock::monotonic_ns(&self.clock);
        let now_unix = self.clock.unix_ns();
        let lowering = self.lowering;

        match event {
            Event::Quote {
                instrument,
                source_ts_ns,
                bid,
                ask,
                venue_update_id,
            } => {
                // Resolved once, here, and every send below is an indexed load
                // on it. A name compared per message would put the size of the
                // shard set on the datagram path for an answer the admission
                // already settled.
                let shard = self.shard_of(instrument);
                // Refused before the lowering when no feed on this instrument's
                // shard carries it, which costs nothing here and is the same
                // rule the depth branches below need for a stronger reason.
                if !self.top_of_book_carries(shard) {
                    self.unroutable += 1;
                    return;
                }
                let lowered = lowering.lower_quote(
                    self.refdata.instruments(),
                    instrument,
                    source_ts_ns,
                    bid,
                    ask,
                    venue_update_id,
                );
                match lowered {
                    Ok(quote) => {
                        // **Resolved before the send, not unwrapped inside
                        // it.** The guard above answers `true` for an
                        // instrument on no shard, deliberately, so that the
                        // lowering refuses it as an unknown instrument — a
                        // better diagnostic than *unroutable*. What that leaves
                        // is a send path reached with an index the send paths
                        // may not hold, and it panicked. It survives today only
                        // because the lowering opens with `instruments.get(..)?`
                        // and the registry clears that table and the slot
                        // together — an invariant in another crate that nothing
                        // here states. Counted instead.
                        let packed_arrival = self.arrival(source_ts_ns, kind);
                        let Some(pipeline) =
                            shard.and_then(|shard| self.feeds.top_of_book_on_mut(shard))
                        else {
                            self.unroutable += 1;
                            return;
                        };
                        let (source_id, feed) = (pipeline.source_id(), pipeline.feed());
                        let channel_id = pipeline.channel_id();
                        let sent = timed(&self.metrics, EgressMessageType::Quote, || {
                            pipeline.send_quote(&quote, now_mono, now_unix)
                        });
                        if pipeline.packs_live() {
                            // Measured when its datagram leaves, which is the
                            // end of this batch at the latest.
                            if let (Ok(()), Some(arrival)) = (sent, packed_arrival) {
                                pipeline.packed_arrival(arrival);
                            }
                            self.settle_live(shard);
                            return;
                        }
                        let reached_wire = !pipeline.mktdata_route_down();
                        if sent.is_ok() {
                            self.published(
                                source_id,
                                feed,
                                channel_id,
                                reached_wire,
                                now_mono,
                                now_unix,
                            );
                            let arrival = self.arrival(source_ts_ns, kind).filter(|_| reached_wire);
                            if let Some(arrival) = arrival {
                                observe_arrival_latency(
                                    &self.metrics,
                                    self.venue_timestamp_kind,
                                    arrival,
                                    now_unix,
                                );
                            }
                        }
                    }
                    Err(error) => self.refusals.record(error, &self.metrics),
                }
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
                let shard = self.shard_of(instrument);
                let lowered = lowering.lower_trade(
                    self.refdata.instruments(),
                    instrument,
                    source_ts_ns,
                    px,
                    qty,
                    aggressor,
                    trade_id,
                    cumulative_volume,
                    flags,
                );
                match lowered {
                    // **One value, both of the shard's feeds.** The wire
                    // requires `0x04` to be byte-for-byte identical across the
                    // feeds in the family a venue publishes, and this is the
                    // mechanism: there is one lowered trade and no second call
                    // site to drift. Shards make it two sends of one value per
                    // shard instead of two per process, which is more sends and
                    // no more values. A trade also stamps no `Per-Instrument
                    // Seq` — the message has no such field, and it is not a
                    // book mutation.
                    //
                    // **A liquidation is lowered from the lowered trade**, so
                    // its join key is the trade's by construction, and it
                    // travels with the trade as a pair on every feed that
                    // carries the trade. One that cannot be stated is counted
                    // under its own refusal and the trade goes alone: the
                    // tape stays whole. It is also counted apart and its
                    // instrument named, because the refusal series alone
                    // reads it as a lost trade. A refused trade drops both, and counts
                    // once, below: a liquidation alone annotates nothing.
                    Ok(trade) => {
                        let liquidation = liquidation.and_then(|stated| {
                            match lowering.lower_liquidation(
                                self.refdata.instruments(),
                                instrument,
                                &trade,
                                &stated,
                            ) {
                                Ok(lowered) => Some(lowered),
                                Err(error) => {
                                    self.refusals.record(error, &self.metrics);
                                    // Counted apart as well, because the
                                    // refusal series cannot tell a trade
                                    // published alone from one refused.
                                    self.liquidations_refused += 1;
                                    if self.refused_liquidations.len()
                                        < MAX_NAMED_REFUSED_LIQUIDATIONS
                                        && !self
                                            .refused_liquidations
                                            .iter()
                                            .any(|(seen, _)| *seen == instrument)
                                    {
                                        self.refused_liquidations.push((instrument, error));
                                    }
                                    None
                                }
                            }
                        });
                        let liquidation = liquidation.as_ref();
                        // Top-of-book counts as published at its send, depth when
                        // its datagram leaves: a trade one feed refused must not
                        // refresh the other's channel.
                        let mut reached = None;
                        let arrival = self.arrival(source_ts_ns, kind);
                        // Under the threaded model a trade is measured once,
                        // when its datagram leaves: on top-of-book where the
                        // shard carries it, otherwise on depth. Beside a
                        // top-of-book feed the depth copy is a fallback,
                        // measured only if the top-of-book copy did not leave.
                        let mut measure_on_depth = self.live_per_batch;
                        let mut depth_fallback = false;
                        let token = self.next_trade_token;
                        self.next_trade_token = token.wrapping_add(1);
                        let mut top_refused = false;
                        timed(&self.metrics, EgressMessageType::Trade, || {
                            if let Some(pipeline) =
                                shard.and_then(|shard| self.feeds.top_of_book_on_mut(shard))
                            {
                                let (source_id, feed) = (pipeline.source_id(), pipeline.feed());
                                let channel_id = pipeline.channel_id();
                                let sent =
                                    pipeline.send_trade(&trade, liquidation, now_mono, now_unix);
                                if pipeline.packs_live() {
                                    // Packed under the threaded model, and so
                                    // measured and counted as published when
                                    // its datagram leaves, once per trade: on
                                    // this feed and not again on the depth one.
                                    measure_on_depth = false;
                                    depth_fallback = true;
                                    if sent.is_ok() {
                                        pipeline.packed_token(token);
                                    } else {
                                        top_refused = true;
                                    }
                                    if let (Ok(()), Some(arrival)) = (sent, arrival) {
                                        pipeline.packed_arrival(arrival);
                                    }
                                } else if sent.is_ok() {
                                    reached = Some((
                                        source_id,
                                        feed,
                                        channel_id,
                                        !pipeline.mktdata_route_down(),
                                    ));
                                }
                            }
                            // The shard's depth feed, whichever it is: the
                            // same value on market-by-order as on
                            // market-by-price.
                            if let Some(pipeline) =
                                shard.and_then(|shard| self.feeds.depth_on_mut(shard))
                            {
                                let sent =
                                    pipeline.send_trade(&trade, liquidation, now_mono, now_unix);
                                if let (Ok(()), Some(arrival)) = (sent, arrival) {
                                    if measure_on_depth {
                                        pipeline.packed_arrival(arrival);
                                    } else if depth_fallback {
                                        pipeline.packed_fallback_arrival(arrival, token);
                                    }
                                }
                            }
                        });
                        if top_refused {
                            // Never packed on top-of-book: decided at once.
                            self.trade_outcomes.insert(token, false);
                        }
                        if let Some((source_id, feed, channel_id, reached_wire)) = reached {
                            self.published(
                                source_id,
                                feed,
                                channel_id,
                                reached_wire,
                                now_mono,
                                now_unix,
                            );
                        }
                        self.settle_live(shard);
                    }
                    Err(error) => self.refusals.record(error, &self.metrics),
                }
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
                let shard = self.shard_of(instrument);
                // Before the lowering, and here that is the load-bearing order:
                // `lower_level` stamps `Per-Instrument Seq`, and a number spent
                // on a message that no feed will carry is a gap every
                // subscriber reads as packet loss.
                if !self.market_by_price_carries(shard) {
                    self.unroutable += 1;
                    return;
                }
                let lowered = self.depth.lower_level(
                    self.refdata.instruments(),
                    instrument,
                    source_ts_ns,
                    side,
                    px,
                    qty,
                    order_count,
                    presence,
                );
                match lowered {
                    Ok(level) => {
                        // **Resolved before the send, not unwrapped inside
                        // it.** The guard above answers `true` for an
                        // instrument on no shard, deliberately, so that the
                        // lowering refuses it as an unknown instrument — a
                        // better diagnostic than *unroutable*. What that leaves
                        // is a send path reached with an index the send paths
                        // may not hold, and it panicked. It survives today only
                        // because the lowering opens with `instruments.get(..)?`
                        // and the registry clears that table and the slot
                        // together — an invariant in another crate that nothing
                        // here states. Counted instead.
                        let arrival = self.arrival(source_ts_ns, kind);
                        let Some(pipeline) =
                            shard.and_then(|shard| self.feeds.market_by_price_on_mut(shard))
                        else {
                            self.unroutable += 1;
                            return;
                        };
                        let sent = timed(&self.metrics, EgressMessageType::LevelUpdate, || {
                            pipeline.send_level(&level, now_mono, now_unix)
                        });
                        if let (Ok(()), Some(arrival)) = (sent, arrival) {
                            pipeline.packed_arrival(arrival);
                        }
                        self.settle_live(shard);
                    }
                    Err(error) => self.refusals.record(error, &self.metrics),
                }
            }

            Event::Clear {
                instrument,
                source_ts_ns,
                scope,
            } => {
                let shard = self.shard_of(instrument);
                if !self.market_by_price_carries(shard) {
                    self.unroutable += 1;
                    return;
                }
                let lowered = self.depth.lower_clear(
                    self.refdata.instruments(),
                    instrument,
                    source_ts_ns,
                    scope,
                );
                match lowered {
                    Ok(clear) => {
                        // **Resolved before the send, not unwrapped inside
                        // it.** The guard above answers `true` for an
                        // instrument on no shard, deliberately, so that the
                        // lowering refuses it as an unknown instrument — a
                        // better diagnostic than *unroutable*. What that leaves
                        // is a send path reached with an index the send paths
                        // may not hold, and it panicked. It survives today only
                        // because the lowering opens with `instruments.get(..)?`
                        // and the registry clears that table and the slot
                        // together — an invariant in another crate that nothing
                        // here states. Counted instead.
                        let arrival = self.arrival(source_ts_ns, kind);
                        let Some(pipeline) =
                            shard.and_then(|shard| self.feeds.market_by_price_on_mut(shard))
                        else {
                            self.unroutable += 1;
                            return;
                        };
                        let sent = timed(&self.metrics, EgressMessageType::BookClear, || {
                            pipeline.send_book_clear(&clear, now_mono, now_unix)
                        });
                        if let (Ok(()), Some(arrival)) = (sent, arrival) {
                            pipeline.packed_arrival(arrival);
                        }
                        self.settle_live(shard);
                    }
                    Err(error) => self.refusals.record(error, &self.metrics),
                }
            }

            // The order events, on the shard's market-by-order feed and no
            // other. Each is routed before it is lowered, as a level is.
            Event::OrderAdd {
                instrument,
                source_ts_ns,
                order_id,
                side,
                px,
                qty,
                flags,
            } => {
                let Some(shard) = self.order_route(instrument) else {
                    return;
                };
                let lowered = self.orders.lower_add(
                    self.refdata.instruments(),
                    instrument,
                    source_ts_ns,
                    order_id,
                    side,
                    px,
                    qty,
                    flags,
                );
                let arrival = self.arrival(source_ts_ns, kind);
                self.send_order(
                    instrument,
                    shard,
                    lowered,
                    arrival,
                    EgressMessageType::OrderAdd,
                    |pipeline, add| pipeline.send_order_add(add, now_mono, now_unix),
                );
            }

            Event::OrderCancel {
                instrument,
                source_ts_ns,
                order_id,
                reason,
            } => {
                let Some(shard) = self.order_route(instrument) else {
                    return;
                };
                let lowered = self.orders.lower_cancel(
                    self.refdata.instruments(),
                    instrument,
                    source_ts_ns,
                    order_id,
                    reason,
                );
                let arrival = self.arrival(source_ts_ns, kind);
                self.send_order(
                    instrument,
                    shard,
                    lowered,
                    arrival,
                    EgressMessageType::OrderCancel,
                    |pipeline, cancel| pipeline.send_order_cancel(cancel, now_mono, now_unix),
                );
            }

            Event::OrderExecute {
                instrument,
                source_ts_ns,
                order_id,
                px,
                qty,
                aggressor,
                trade_id,
                flags,
            } => {
                let Some(shard) = self.order_route(instrument) else {
                    return;
                };
                let lowered = self.orders.lower_execute(
                    self.refdata.instruments(),
                    instrument,
                    source_ts_ns,
                    order_id,
                    px,
                    qty,
                    aggressor,
                    trade_id,
                    flags,
                );
                let arrival = self.arrival(source_ts_ns, kind);
                self.send_order(
                    instrument,
                    shard,
                    lowered,
                    arrival,
                    EgressMessageType::OrderExecute,
                    |pipeline, execute| pipeline.send_order_execute(execute, now_mono, now_unix),
                );
            }

            Event::OrderReduce {
                instrument,
                source_ts_ns,
                order_id,
                new_qty,
                flags,
            } => {
                let Some(shard) = self.order_route(instrument) else {
                    return;
                };
                let lowered = self.orders.lower_reduce(
                    self.refdata.instruments(),
                    instrument,
                    source_ts_ns,
                    order_id,
                    new_qty,
                    flags,
                );
                let arrival = self.arrival(source_ts_ns, kind);
                self.send_order(
                    instrument,
                    shard,
                    lowered,
                    arrival,
                    EgressMessageType::OrderReduce,
                    |pipeline, reduce| pipeline.send_order_reduce(reduce, now_mono, now_unix),
                );
            }

            // An intent, on the order-intent feed and no other: to its
            // instrument's shard, or to every shard when it names none.
            Event::Intent(intent) => {
                let arrival = self.arrival(intent.source_ts_ns, kind);
                self.intent(intent, arrival);
            }

            // One perpetual's statistics, on the perp-stats feed and no
            // other, with no arrival: it carries no venue time.
            Event::PerpStats { instrument, stats } => self.perp_stats(instrument, stats),

            // A variant a later boundary release adds. Counted and dropped
            // without being lowered, for the same reason the depth branches
            // check first.
            _ => self.unroutable += 1,
        }
    }
}

fn nanos(duration: std::time::Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

/// Nanoseconds of Unix time as the seconds a gauge carries.
fn unix_seconds(unix_ns: u64) -> f64 {
    unix_ns as f64 / 1e9
}
