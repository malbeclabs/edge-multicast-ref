//! A shard's depth feed: market-by-price or market-by-order, never both.
//!
//! A shard carries top-of-book and at most one depth feed. The load refuses a
//! shard naming both (see [`StartupError::TwoDepthFeedsOnOneShard`]), and this
//! type is that rule as a type: a shard's depth slot holds one of two send
//! paths, so no code below the load can find two.
//!
//! # An enum, where [`ShardFeeds`] rejects one
//!
//! [`ShardFeeds`] is not an enum over every combination of feeds, because the
//! variant holding two send paths would pad every entry to its size. Both
//! variants here hold one [`FeedPipeline`], whose only feed-typed field is a
//! `PhantomData`, so they are one size and nothing is padded.
//!
//! # What dispatches, and what does not
//!
//! What both depth feeds do the same way dispatches through one private
//! macro: the trade, the batch boundary, the reset, the flush, the cadences
//! and the readings between ticks. What differs is reached through the
//! variant: [`market_by_price`](DepthPipeline::market_by_price) for a level,
//! [`market_by_order`](DepthPipeline::market_by_order) for an order message.
//!
//! [`StartupError::TwoDepthFeedsOnOneShard`]: crate::StartupError::TwoDepthFeedsOnOneShard
//! [`ShardFeeds`]: crate::ShardFeeds

use std::time::Duration;

use dz_edge_core::BatchBoundary;
use dz_edge_mbo::MarketByOrder;
use dz_edge_mbp::{InstrumentReset, MarketByPrice};
use dz_edge_refdata::ManifestSummary;
use dz_edge_tob::{Liquidation, Trade};
use dz_publisher_egress::EgressError;
use dz_publisher_lowering::SourceId;

use crate::config::FeedSpec;
use crate::pipeline::{Arrival, DroppedSink, FeedPipeline, Progress, RouteSink};

/// Run one expression over whichever send path a [`DepthPipeline`] holds.
///
/// One macro rather than a `match` per method, so a method that both depth
/// feeds answer the same way is written once and cannot answer differently
/// for one of them.
macro_rules! dispatch {
    ($depth:expr, $pipeline:ident => $body:expr) => {
        match $depth {
            $crate::depth::DepthPipeline::MarketByPrice($pipeline) => $body,
            $crate::depth::DepthPipeline::MarketByOrder($pipeline) => $body,
        }
    };
}
pub(crate) use dispatch;

/// One shard's depth send path.
pub enum DepthPipeline {
    /// `dz-edge-mbp`: levels.
    MarketByPrice(FeedPipeline<MarketByPrice>),
    /// `dz-edge-mbo`: orders.
    MarketByOrder(FeedPipeline<MarketByOrder>),
}

impl DepthPipeline {
    /// The market-by-price send path, if that is this shard's depth feed.
    #[must_use]
    pub const fn market_by_price(&self) -> Option<&FeedPipeline<MarketByPrice>> {
        match self {
            Self::MarketByPrice(pipeline) => Some(pipeline),
            Self::MarketByOrder(_) => None,
        }
    }

    /// The same, to send on.
    pub const fn market_by_price_mut(&mut self) -> Option<&mut FeedPipeline<MarketByPrice>> {
        match self {
            Self::MarketByPrice(pipeline) => Some(pipeline),
            Self::MarketByOrder(_) => None,
        }
    }

    /// The market-by-order send path, if that is this shard's depth feed.
    #[must_use]
    pub const fn market_by_order(&self) -> Option<&FeedPipeline<MarketByOrder>> {
        match self {
            Self::MarketByOrder(pipeline) => Some(pipeline),
            Self::MarketByPrice(_) => None,
        }
    }

    /// The same, to send on.
    pub const fn market_by_order_mut(&mut self) -> Option<&mut FeedPipeline<MarketByOrder>> {
        match self {
            Self::MarketByOrder(pipeline) => Some(pipeline),
            Self::MarketByPrice(_) => None,
        }
    }

    /// The specification this send path composes.
    #[must_use]
    pub const fn spec(&self) -> FeedSpec {
        dispatch!(self, pipeline => pipeline.spec())
    }

    /// See [`FeedPipeline::shard`].
    #[must_use]
    pub fn shard(&self) -> &str {
        dispatch!(self, pipeline => pipeline.shard())
    }

    /// See [`FeedPipeline::channel_id`].
    #[must_use]
    pub const fn channel_id(&self) -> u8 {
        dispatch!(self, pipeline => pipeline.channel_id())
    }

    /// See [`FeedPipeline::source_id`].
    #[must_use]
    pub const fn source_id(&self) -> SourceId {
        dispatch!(self, pipeline => pipeline.source_id())
    }

    /// See [`FeedPipeline::feed`].
    #[must_use]
    pub const fn feed(&self) -> &'static str {
        dispatch!(self, pipeline => pipeline.feed())
    }

    /// See [`FeedPipeline::snapshot_cycle`].
    #[must_use]
    pub const fn snapshot_cycle(&self) -> Option<Duration> {
        dispatch!(self, pipeline => pipeline.snapshot_cycle())
    }

    /// See [`FeedPipeline::snapshot_rate`].
    #[must_use]
    pub const fn snapshot_rate(&self) -> u64 {
        dispatch!(self, pipeline => pipeline.snapshot_rate())
    }

    /// See [`FeedPipeline::snapshot_in_flight`].
    #[must_use]
    pub const fn snapshot_in_flight(&self) -> bool {
        dispatch!(self, pipeline => pipeline.snapshot_in_flight())
    }

    /// See [`FeedPipeline::snapshot_in_debt`].
    pub fn snapshot_in_debt(&mut self, now_ns: u64) -> bool {
        dispatch!(self, pipeline => pipeline.snapshot_in_debt(now_ns))
    }

    /// See [`FeedPipeline::snapshot_spent`].
    pub fn snapshot_spent(&mut self, now_ns: u64) -> bool {
        dispatch!(self, pipeline => pipeline.snapshot_spent(now_ns))
    }

    /// See [`FeedPipeline::pace_snapshot`].
    ///
    /// # Errors
    ///
    /// As [`FeedPipeline::pace_snapshot`].
    pub fn pace_snapshot(
        &mut self,
        now_ns: u64,
        send_ts_ns: u64,
    ) -> Result<Option<Progress>, EgressError> {
        dispatch!(self, pipeline => pipeline.pace_snapshot(now_ns, send_ts_ns))
    }

    /// See [`FeedPipeline::finish_snapshot`].
    ///
    /// # Errors
    ///
    /// As [`FeedPipeline::finish_snapshot`].
    pub fn finish_snapshot(&mut self, send_ts_ns: u64) -> Result<Option<Progress>, EgressError> {
        dispatch!(self, pipeline => pipeline.finish_snapshot(send_ts_ns))
    }

    /// See [`FeedPipeline::send_recovery`].
    ///
    /// # Errors
    ///
    /// As [`FeedPipeline::send_recovery`].
    pub fn send_recovery(&mut self, send_ts_ns: u64) -> Result<Progress, EgressError> {
        dispatch!(self, pipeline => pipeline.send_recovery(send_ts_ns))
    }

    /// See [`FeedPipeline::send_trade`]. One lowered value on whichever depth
    /// feed the shard carries.
    ///
    /// # Errors
    ///
    /// As [`FeedPipeline::send_trade`].
    pub fn send_trade(
        &mut self,
        trade: &Trade,
        liquidation: Option<&Liquidation>,
        now_mono_ns: u64,
        send_ts_ns: u64,
    ) -> Result<(), EgressError> {
        dispatch!(self, pipeline => pipeline.send_trade(trade, liquidation, now_mono_ns, send_ts_ns))
    }

    /// See [`FeedPipeline::send_batch_boundary`]. Both depth feeds carry
    /// `0x13`.
    ///
    /// # Errors
    ///
    /// As [`FeedPipeline::send_batch_boundary`].
    pub fn send_batch_boundary(
        &mut self,
        boundary: &BatchBoundary,
        now_mono_ns: u64,
        send_ts_ns: u64,
    ) -> Result<(), EgressError> {
        dispatch!(self, pipeline => pipeline.send_batch_boundary(boundary, now_mono_ns, send_ts_ns))
    }

    /// See [`FeedPipeline::take_batch_id`].
    pub fn take_batch_id(&mut self, stated: Option<u64>) -> (u32, bool) {
        dispatch!(self, pipeline => pipeline.take_batch_id(stated))
    }

    /// See [`FeedPipeline::send_instrument_reset`].
    ///
    /// # Errors
    ///
    /// As [`FeedPipeline::send_instrument_reset`].
    pub fn send_instrument_reset(
        &mut self,
        reset: &InstrumentReset,
        now_mono_ns: u64,
        send_ts_ns: u64,
    ) -> Result<(), EgressError> {
        dispatch!(self, pipeline => pipeline.send_instrument_reset(reset, now_mono_ns, send_ts_ns))
    }

    /// See [`FeedPipeline::anchor_sequence`].
    pub fn anchor_sequence(&mut self, now_mono_ns: u64, send_ts_ns: u64) -> Option<u64> {
        dispatch!(self, pipeline => pipeline.anchor_sequence(now_mono_ns, send_ts_ns))
    }

    /// See [`FeedPipeline::flush_mktdata`].
    ///
    /// # Errors
    ///
    /// As [`FeedPipeline::flush_mktdata`].
    pub fn flush_mktdata(&mut self, now_mono_ns: u64, send_ts_ns: u64) -> Result<(), EgressError> {
        dispatch!(self, pipeline => pipeline.flush_mktdata(now_mono_ns, send_ts_ns))
    }

    /// See [`FeedPipeline::flush`].
    ///
    /// # Errors
    ///
    /// As [`FeedPipeline::flush`].
    pub fn flush(&mut self, send_ts_ns: u64) -> Result<(), EgressError> {
        dispatch!(self, pipeline => pipeline.flush(send_ts_ns))
    }

    /// See [`FeedPipeline::send_manifest`].
    ///
    /// # Errors
    ///
    /// As [`FeedPipeline::send_manifest`].
    pub fn send_manifest(
        &mut self,
        manifest: &ManifestSummary,
        now_mono_ns: u64,
        send_ts_ns: u64,
    ) -> Result<(), EgressError> {
        dispatch!(self, pipeline => pipeline.send_manifest(manifest, now_mono_ns, send_ts_ns))
    }

    /// See [`FeedPipeline::send_end_of_session`].
    ///
    /// # Errors
    ///
    /// As [`FeedPipeline::send_end_of_session`].
    pub fn send_end_of_session(
        &mut self,
        now_mono_ns: u64,
        send_ts_ns: u64,
    ) -> Result<(), EgressError> {
        dispatch!(self, pipeline => pipeline.send_end_of_session(now_mono_ns, send_ts_ns))
    }

    /// See [`FeedPipeline::live_held_since`].
    #[must_use]
    pub const fn live_held_since(&self) -> Option<u64> {
        dispatch!(self, pipeline => pipeline.live_held_since())
    }

    /// See [`FeedPipeline::packed_arrival`].
    pub fn packed_arrival(&mut self, arrival: Arrival) {
        dispatch!(self, pipeline => pipeline.packed_arrival(arrival));
    }

    /// See [`FeedPipeline::packed_fallback_arrival`].
    pub fn packed_fallback_arrival(&mut self, arrival: Arrival, token: u64) {
        dispatch!(self, pipeline => pipeline.packed_fallback_arrival(arrival, token));
    }

    /// See [`FeedPipeline::first_packed_fallback_token`].
    #[must_use]
    pub fn first_packed_fallback_token(&self) -> Option<u64> {
        dispatch!(self, pipeline => pipeline.first_packed_fallback_token())
    }

    /// See [`FeedPipeline::mktdata_route_down`].
    #[must_use]
    pub fn mktdata_route_down(&self) -> bool {
        dispatch!(self, pipeline => pipeline.mktdata_route_down())
    }

    /// See [`FeedPipeline::mktdata_sequence`].
    #[must_use]
    pub fn mktdata_sequence(&self) -> Option<u64> {
        dispatch!(self, pipeline => pipeline.mktdata_sequence())
    }

    /// See [`FeedPipeline::dark_transmitter`].
    #[must_use]
    pub fn dark_transmitter(&self) -> Option<&str> {
        dispatch!(self, pipeline => pipeline.dark_transmitter())
    }

    /// See [`FeedPipeline::dropped_sinks`].
    #[must_use]
    pub fn dropped_sinks(&self) -> Vec<DroppedSink<'_>> {
        dispatch!(self, pipeline => pipeline.dropped_sinks())
    }

    /// See [`FeedPipeline::route_states`].
    #[must_use]
    pub fn route_states(&self) -> Vec<RouteSink<'_>> {
        dispatch!(self, pipeline => pipeline.route_states())
    }
}
