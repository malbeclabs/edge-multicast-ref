//! One feed's send path: its port roles, one era, and the cadences.
//!
//! Everything below the datagram belongs to `dz-publisher-egress` and nothing
//! here re-decides any of it — not the 1,232-byte cap, not `Sequence Number`,
//! not `Reset Count`, not the port role a message is allowed on, not the source
//! address. What this type owns is the part that is a question of *when*:
//! heartbeats, the manifest cadence, and the flush.
//!
//! # Generic over the feed, because `Magic` belongs to the feed
//!
//! A datagram's `Magic` is what rejects one misrouted from another feed in the
//! family, so it is [`Feed`](dz_edge_core::Feed)'s and
//! [`ChannelEgress`] is generic over it. That makes a send path
//! `FeedPipeline<TopOfBook>` or `FeedPipeline<MarketByPrice>`, decided at
//! compile time, with no dynamic dispatch on the datagram path.
//!
//! It also means the specification is a type-level fact rather than a field —
//! see [`EmittedFeed`] — and that matters here for one specific reason: the
//! codec will not stop a `Quote` being pushed into a market-by-price datagram.
//! `DatagramBuilder::push` checks `PORT_ROLES` and nothing checks feed
//! membership. So the routing above this type has to know which specification
//! it is holding, and `F::SPEC` is a thing it cannot be wrong about.
//!
//! # There is no `mtu`
//!
//! [`ChannelEgress::new`] takes a path MTU, and the value handed to it here is
//! [`MAX_DATAGRAM_SIZE`] itself. The cap is mandated, the builder clamps to it,
//! and the configuration document has no key that can express a larger one —
//! which is the difference between this and the publisher that shipped 1448
//! bytes to production from a key exactly like the one that is missing.
//!
//! # The depth feeds pack their live path, and nothing waits past the hold
//!
//! - **Market-by-price** (rule 7 is a MUST) and **market-by-order** (its
//!   specification requires packing too) pack live messages and flush when
//!   the input drains ([`EventSink::drained`](dz_adapter_core::EventSink::drained)),
//!   on the MTU, on the tick, at a batch boundary, or once the first message
//!   has waited [`MAX_LIVE_HOLD`](crate::publisher::MAX_LIVE_HOLD). A datagram
//!   holds only messages that arrived together; `Send Timestamp` and the
//!   number are stamped at the flush. The boundary flushes because the batch
//!   is complete, and holding its last datagram delays all of it.
//! - **Order-intent** packs its live path the same way, on the same signals:
//!   its specification asks a publisher to pack several messages into one
//!   datagram, up to the MTU. A datagram holds intents in the order the
//!   adapter emitted them.
//! - **Perp-stats** packs its live path the same way: one poll's pass of one
//!   message per perpetual leaves nine to a datagram, and the last partial one
//!   at the drain. Nothing paces it, since its specification asks for the
//!   pass promptly per poll.
//! - **Top-of-book** (batching is a MAY), heartbeat, `EndOfSession` and
//!   `InstrumentReset` send at once.
//! - **The definition cycle and a snapshot pack.** Both are bulk state the
//!   publisher chose the moment of, and a snapshot in particular is *one book
//!   state*: a subscriber applies all of it or none of it, so splitting it
//!   one level per datagram would cost a sequence number per level for
//!   nothing.
//! - **A snapshot is paced.** It is captured once into the channel's slot and
//!   sent at `[[feed]] snapshot_rate`, credited for the time each tick took
//!   and at most two ticks' worth at once: each
//!   send stops before the message that would open one datagram more than the
//!   pacer allows, so every datagram but the last leaves full. A snapshot of
//!   at most that many datagrams, 8 at the default, still leaves in the tick
//!   that captured it. A recovery is sent whole. See [`crate::pacing`] and
//!   [`FeedPipeline::send_snapshot_paced`].
//! - **A trade and its liquidation go as a pair**, on either kind of path:
//!   both into the open datagram, or it is sent and both start the next one.
//!   On a path that sends at once, the pair is its own datagram. Subscribers
//!   join the two on `Trade ID`, and the specification puts them in one
//!   datagram, which two pushes cannot hold. See
//!   [`FeedPipeline::send_trade`].

use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;

use dz_edge_core::{
    AppMessage, BatchBoundary, EndOfSession, Heartbeat, PortRole, ResetCount, DATAGRAM_HEADER_SIZE,
    MAX_DATAGRAM_SIZE,
};
use dz_edge_mbo::{MarketByOrder, OrderAdd, OrderCancel, OrderExecute, OrderReduce, SnapshotOrder};
use dz_edge_mbp::{BookClear, InstrumentReset, LevelUpdate, MarketByPrice};
use dz_edge_order_intent::OrderIntent;
use dz_edge_perp_stats::{PerpStats, PerpStatsFeed};
use dz_edge_refdata::{ManifestSummary, StrikeInterval};
use dz_edge_tob::{Liquidation, Quote, Trade};
use dz_publisher_egress::{
    ChannelEgress, DatagramSink, EgressEndpoint, EgressError, RouteState, Tee,
};
use dz_publisher_lowering::{IntentMessage, OrderSnapshot, Snapshot, SourceId};
use dz_publisher_metrics::{EgressMessageType, EventKind, PublisherMetrics};
use dz_publisher_refdata::PublishedDefinition;

use crate::config::{EmittedFeed, Feed, FeedSpec, ShardName};
use crate::pacing::{SnapshotPacer, DEFAULT_SNAPSHOT_RATE};

/// `(recv_ts_ns, source_ts_ns, kind)` of one live message from upstream.
pub type Arrival = (u64, u64, EventKind);

/// One port role's fan-out and the identity it sends under.
///
/// The two travel together so that the identity the sequencer numbers under and
/// the identity the socket sends from cannot disagree: a series keyed on a
/// source address the socket is not bound to looks dense here and arrives on
/// the wire under another identity entirely.
pub struct Port {
    /// From the transmitter, so the composer inherits the socket's identity
    /// rather than being told it a second time.
    pub endpoint: EgressEndpoint,
    /// The fan-out. One member is the transmitter; a second would be the
    /// `[adapter.tee]` copy.
    pub sink: Tee,
}

/// A fan-out member that is no longer being offered datagrams.
///
/// Named rather than counted, because the two members of a port role's fan-out
/// are not interchangeable: the transmitter going away means this publisher is
/// dark, and the reference stream going away means an archive has stopped being
/// written while every subscriber is served exactly as before. An operator acts
/// differently on each, and a count of live members says which is which only if
/// you already know what was configured.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DroppedSink<'a> {
    /// The feed whose fan-out it was in.
    pub spec: FeedSpec,
    /// The port role, which is the `port_role` label its failures were counted
    /// under.
    pub port_role: PortRole,
    /// [`DatagramSink::name`](dz_publisher_egress::DatagramSink::name).
    pub name: &'a str,
    /// How many members of that fan-out are still live. Zero is a port role
    /// with nowhere to send, which the next send reports as
    /// [`SinkError::NotRegistered`](dz_publisher_egress::SinkError::NotRegistered).
    pub live: usize,
}

impl std::fmt::Display for DroppedSink<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "`{}` on the {} port role of `{}` ({} live member(s) left)",
            self.name,
            self.port_role.as_str(),
            self.spec.as_str(),
            self.live
        )
    }
}

/// One fan-out member and where it stands with its route.
///
/// Separate from [`DroppedSink`] because the operator reads the two
/// oppositely. A dropped member is gone for the life of the process; one whose
/// route is down is expected back, and the line saying it is back is the one
/// that matters. See
/// [`SinkError::RouteDown`](dz_publisher_egress::SinkError::RouteDown).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RouteSink<'a> {
    /// The feed whose fan-out it is in.
    pub spec: FeedSpec,
    /// The shard that feed carries.
    pub shard: &'a str,
    /// The port role.
    pub port_role: PortRole,
    /// Its position in that fan-out. Two members may share a name — the
    /// transmitter and its reference stream both do — so this is what tells
    /// them apart.
    pub member: usize,
    /// [`DatagramSink::name`](dz_publisher_egress::DatagramSink::name).
    pub name: &'a str,
    /// Where it stands.
    pub state: RouteState,
}

impl std::fmt::Display for RouteSink<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "`{}` on the {} port role of `{}` on shard `{}`",
            self.name,
            self.port_role.as_str(),
            self.spec.as_str(),
            self.shard
        )
    }
}

/// The port roles one feed operates.
pub struct Ports {
    pub mktdata: Port,
    pub refdata: Port,
    /// Depth feeds only, and required for one. See
    /// [`FeedSpec::has_snapshot_port`].
    pub snapshot: Option<Port>,
}

/// The send path for one `[[feed]]` block.
///
/// One [`ChannelEgress`] per port role and not one shared: the roles are
/// separate channel instances with independent sequence series, and two roles
/// sharing a composer would share one datagram under construction and one set
/// of numbers.
pub struct FeedPipeline<F: EmittedFeed> {
    /// The shard this block carries, as the reference-data owner keys its
    /// published sets on.
    ///
    /// Held on the send path rather than beside it, because the send paths are
    /// what the routing indexes: a name held in a second list can fall out of
    /// step with the position it names, and the shard whose reference data
    /// reaches this port would then be one this channel instance never
    /// published a message for.
    shard: ShardName,
    channel_id: u8,
    /// The block's `Source ID`, which every block of its shard states. It
    /// labels this send path's per-channel series; the wire's copy is on each
    /// message, from its instrument.
    source_id: SourceId,
    mktdata: ChannelEgress<F, Tee>,
    refdata: ChannelEgress<F, Tee>,
    snapshot: Option<ChannelEgress<F, Tee>>,
    heartbeat_interval_ns: u64,
    manifest_cadence_ns: u64,
    /// One full pass of the snapshot rotation, when this feed configures one.
    /// Held here rather than passed to the publisher because it is a key of the
    /// feed block, and only a feed with a snapshot port role can have it.
    snapshot_cycle: Option<Duration>,
    /// Monotonic. When a mktdata datagram last left, so that a heartbeat is
    /// *"sent when there is no other traffic"* rather than sent on a timer
    /// alongside traffic.
    last_mktdata_ns: Option<u64>,
    /// Whether live messages are packed rather than sent one per datagram.
    ///
    /// Always for both depth feeds, order-intent and perp-stats. For
    /// top-of-book only once
    /// [`pack_live`](Self::pack_live) is called, which the runtime does for a
    /// threaded venue, whose loop sends what is packed at the end of every
    /// batch. An inline venue's top-of-book keeps one datagram per message.
    packs_live: bool,
    /// The open mktdata datagram holds packed live messages.
    live_packed: bool,
    /// Monotonic. When the open datagram's first live message was packed, so
    /// the wait it has had can be bounded.
    live_since_ns: Option<u64>,
    /// Arrivals in the open mktdata datagram.
    packed_arrivals: Vec<Arrival>,
    /// Arrivals whose datagram left, with its `Send Timestamp`; a lost one's are dropped.
    sent_arrivals: Vec<(Arrival, u64)>,
    /// Arrivals in the open mktdata datagram that another feed measures, and
    /// this one only if that feed's copy did not leave, each with the token
    /// that names the message on both feeds.
    packed_fallbacks: Vec<(Arrival, u64)>,
    /// The same, once their datagram left, with its `Send Timestamp`.
    sent_fallbacks: Vec<(Arrival, u64, u64)>,
    /// Tokens of messages in the open mktdata datagram that another feed
    /// carries as a fallback.
    packed_tokens: Vec<u64>,
    /// Those tokens once their datagram was decided: whether it left with its
    /// route up.
    resolved_tokens: Vec<(u64, bool)>,
    /// `(monotonic, unix)` of the last packed datagram to leave, until taken.
    live_sent: Option<(u64, u64)>,
    /// Monotonic. When the manifest is next due.
    next_manifest_ns: Option<u64>,
    /// The last `Batch ID` this channel sent, or `None` before its first
    /// boundary. Beside the mktdata sequencer because it belongs to the
    /// channel instance and its era as `Sequence Number` does: never reset
    /// within the process, because the era is the process. Read on depth
    /// feeds only.
    last_batch_id: Option<u32>,
    /// The buffer an order snapshot is captured into, for the life of the
    /// process. Cleared at each capture with its capacity kept, so a capture
    /// allocates only while this channel's deepest book grows. Empty, and
    /// never grown, on a feed that sends no order snapshot.
    capture: Vec<SnapshotOrder>,
    /// This channel's snapshot allowance. Read on a feed with a snapshot
    /// port role only. See [`crate::pacing`].
    pacer: SnapshotPacer,
    /// The snapshot captured and not yet wholly sent. One per channel, so
    /// two instruments' groups never interleave on the snapshot port.
    in_flight: Option<InFlight>,
    feed: PhantomData<F>,
}

/// A captured snapshot held across ticks, and how far it has been sent.
///
/// The framing is fixed at capture: `Anchor Seq`, `Last Instrument Seq` and
/// `Snapshot ID` are in the begin and the end held here, and sending later
/// changes none of them. Deltas for the instrument keep going out on mktdata
/// above the anchor, and a subscriber buffers them until the end and applies
/// them after, which is the arrangement the wire was written for.
#[derive(Debug)]
enum InFlight {
    /// A level snapshot, held whole as the framing returned it.
    Levels { snapshot: Snapshot, next: usize },
    /// An order snapshot: the begin and the end here, the orders in the
    /// channel's [capture buffer](FeedPipeline::capture_buffer).
    Orders {
        snapshot: OrderSnapshot,
        next: usize,
    },
}

/// What one paced send did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Progress {
    /// Datagrams this call sent on the snapshot port role.
    pub datagrams: usize,
    /// The bytes of those datagrams that left, headers included: what the
    /// process's snapshot budget is charged for a paced send. A datagram the
    /// fan-out took and lost, to a full send buffer or a route that is down,
    /// is in `datagrams`, which the channel's pacer is charged, and not here:
    /// what never reached the wire spends none of the process's budget. See
    /// [`crate::budget`].
    pub bytes: usize,
    /// Whether the snapshot's end left, which frees the channel's slot.
    pub complete: bool,
}

impl Progress {
    /// Nothing was in flight.
    const IDLE: Self = Self {
        datagrams: 0,
        bytes: 0,
        complete: false,
    };
}

/// The datagrams one paced send may fill, counted as the egress fills them.
///
/// The egress decides every boundary: a message that does not fit sends the
/// open datagram and starts the next (`ChannelEgress::push`). This follows
/// the same two limits, bytes and `Message Count`, so a paced send can stop
/// *before* the message that would open one datagram more than it is
/// allowed, rather than after it opened. Every datagram but a snapshot's
/// last then leaves exactly as full as an unpaced send would have left it.
///
/// It starts with no datagram open, which holds because a paced send ends
/// with a flush and nothing else packs on the snapshot port role.
struct Room {
    datagrams: usize,
    bytes: usize,
    messages: usize,
}

impl Room {
    /// What one datagram holds after its header.
    const PAYLOAD: usize = MAX_DATAGRAM_SIZE - DATAGRAM_HEADER_SIZE;

    const fn new(datagrams: usize) -> Self {
        Self {
            datagrams,
            bytes: 0,
            messages: 0,
        }
    }

    /// Whether a message of `size` bytes goes in, into the open datagram or
    /// a new one the allowance still covers.
    fn admits(&mut self, size: usize) -> bool {
        if size <= self.bytes && self.messages > 0 {
            self.bytes -= size;
            self.messages -= 1;
            return true;
        }
        if self.datagrams == 0 {
            return false;
        }
        self.datagrams -= 1;
        self.bytes = Self::PAYLOAD.saturating_sub(size);
        // `Message Count` is a `u8`, and this message is the first.
        self.messages = usize::from(u8::MAX) - 1;
        true
    }
}

impl<F: EmittedFeed> FeedPipeline<F> {
    /// Compose a feed's send path over already-built fan-outs.
    ///
    /// The fan-outs are arguments rather than opened here, which is what makes
    /// every property of this type testable with no socket: a test hands it
    /// [`Tee`]s holding recording sinks, and [`crate::run()`] hands it ones
    /// holding [`MulticastTransmitter`](dz_publisher_egress::MulticastTransmitter)s.
    ///
    /// `era` is what [`EraStore::begin_era`](dz_publisher_egress::EraStore::begin_era)
    /// returned for this feed, and every role is numbered in it: a restart is
    /// one event for the whole feed, and every series it carries restarts
    /// together.
    ///
    /// # Panics
    ///
    /// If `feed.spec` is not `F::SPEC`. A caller that composed a
    /// market-by-price send path from a top-of-book block has mismatched the
    /// two halves of one feed, and the result would be datagrams carrying one
    /// feed's `Magic` and the other's ports. It is checked rather than trusted
    /// because [`crate::run()`] resolves the type from the value and a
    /// refactor could invert that; it happens before a socket is used and
    /// before a single datagram.
    #[must_use]
    pub fn new(feed: &Feed, metrics: Arc<PublisherMetrics>, era: ResetCount, ports: Ports) -> Self {
        assert_eq!(
            feed.spec,
            F::SPEC,
            "a {} send path was composed from a {} feed block",
            F::SPEC.as_str(),
            feed.spec.as_str()
        );
        assert_eq!(
            ports.snapshot.is_some(),
            F::SPEC.has_snapshot_port(),
            "the snapshot port role does not match what {} carries",
            F::SPEC.as_str()
        );
        // The cap, not a configured value. See the module note.
        let mtu = MAX_DATAGRAM_SIZE as u16;
        let open = |port: Port, metrics: Arc<PublisherMetrics>| {
            let mut egress = ChannelEgress::new(
                port.endpoint,
                port.sink,
                metrics,
                feed.source_id.get(),
                era,
                mtu,
            );
            egress.register(feed.channel_id);
            egress
        };
        let mktdata = open(ports.mktdata, Arc::clone(&metrics));
        let refdata = open(ports.refdata, Arc::clone(&metrics));
        let snapshot = ports.snapshot.map(|port| open(port, Arc::clone(&metrics)));
        Self {
            shard: feed.shard.clone(),
            channel_id: feed.channel_id,
            source_id: feed.source_id,
            mktdata,
            refdata,
            snapshot,
            heartbeat_interval_ns: nanos(feed.heartbeat_interval),
            manifest_cadence_ns: nanos(feed.manifest_cadence),
            snapshot_cycle: feed.snapshot_cycle,
            last_mktdata_ns: None,
            packs_live: matches!(
                F::SPEC,
                FeedSpec::MarketByPrice
                    | FeedSpec::MarketByOrder
                    | FeedSpec::OrderIntent
                    | FeedSpec::PerpStats
            ),
            live_packed: false,
            live_since_ns: None,
            packed_arrivals: Vec::new(),
            sent_arrivals: Vec::new(),
            packed_fallbacks: Vec::new(),
            sent_fallbacks: Vec::new(),
            packed_tokens: Vec::new(),
            resolved_tokens: Vec::new(),
            live_sent: None,
            next_manifest_ns: None,
            last_batch_id: None,
            capture: Vec::new(),
            pacer: SnapshotPacer::new(feed.snapshot_rate.unwrap_or(DEFAULT_SNAPSHOT_RATE)),
            in_flight: None,
            feed: PhantomData,
        }
    }

    /// One full pass of this feed's snapshot rotation, if it configures one.
    ///
    /// `None` is a feed that emits recovery snapshots and no others, which is
    /// what `[[feed]] snapshot_cycle` being absent means.
    #[must_use]
    pub const fn snapshot_cycle(&self) -> Option<Duration> {
        self.snapshot_cycle
    }

    /// The shard this send path carries, as the reference-data owner names it.
    ///
    /// The name is what the registry keys a published set on and the position
    /// is what the routing indexes; this is the one place the two are held
    /// together, so a caller asking the registry about the shard at an index
    /// asks about the shard the index selects.
    #[must_use]
    pub fn shard(&self) -> &str {
        self.shard.as_str()
    }

    /// The specification this send path composes, which is `F`'s and not a
    /// field.
    #[must_use]
    pub const fn spec(&self) -> FeedSpec {
        F::SPEC
    }

    #[must_use]
    pub const fn channel_id(&self) -> u8 {
        self.channel_id
    }

    /// The `Source ID` of the shard this send path carries: the value of the
    /// `source_id` label on the per-channel series it writes.
    #[must_use]
    pub const fn source_id(&self) -> SourceId {
        self.source_id
    }

    /// The feed this path sends, as the codec names it (`Feed::NAME`): the
    /// value of the `feed` label on the series it writes.
    #[must_use]
    pub const fn feed(&self) -> &'static str {
        F::NAME
    }

    /// One `0x03 Quote`, sent.
    ///
    /// # Errors
    ///
    /// [`EgressError`], already counted under its own reason by the composer.
    /// Every case drops this one message and leaves the publisher running.
    pub fn send_quote(
        &mut self,
        quote: &Quote,
        now_mono_ns: u64,
        send_ts_ns: u64,
    ) -> Result<(), EgressError> {
        self.live_mktdata(quote, EgressMessageType::Quote, now_mono_ns, send_ts_ns)
    }

    /// Pack live messages into the open datagram from now on, as
    /// market-by-price always does, rather than sending each alone.
    ///
    /// For the threaded input model, which sends what is packed at the end of
    /// every batch. Set once, at composition; a market-by-price send path
    /// already packs and is unchanged by it.
    pub fn pack_live(&mut self) {
        self.packs_live = true;
    }

    /// Whether live messages are packed rather than sent one per datagram.
    #[must_use]
    pub const fn packs_live(&self) -> bool {
        self.packs_live
    }

    /// One `0x04 Trade`, and its `0x08 Liquidation` where it was one: packed
    /// where live messages pack, otherwise sent.
    ///
    /// Takes an already-lowered `Trade` rather than lowering one, and that is
    /// the mechanism behind the cross-specification obligation: the wire
    /// requires `0x04` to be **byte-for-byte identical** across the feeds in
    /// the family a venue publishes, and a publisher emitting two of them sends
    /// *one* lowered value to both send paths rather than two values that
    /// agree. The liquidation is the same: one lowered value, on every feed of
    /// the shard that carries the trade.
    ///
    /// **With `None` this is the call it always was**, and the bytes it sends
    /// are unchanged. With `Some`, the two are pushed as a pair, `Trade` first:
    /// the specification puts a liquidation in its trade's datagram, and two
    /// pushes cannot hold that, since the second can meet a full datagram after
    /// the first went in. A pair that does not fit the open datagram sends it
    /// and starts the next one. A send path that does not pack pushes the pair
    /// and flushes, so it leaves as a datagram of its own.
    ///
    /// # Errors
    ///
    /// As [`send_quote`](Self::send_quote). A refused pair drops both.
    pub fn send_trade(
        &mut self,
        trade: &Trade,
        liquidation: Option<&Liquidation>,
        now_mono_ns: u64,
        send_ts_ns: u64,
    ) -> Result<(), EgressError> {
        let Some(liquidation) = liquidation else {
            return self.live_mktdata(trade, EgressMessageType::Trade, now_mono_ns, send_ts_ns);
        };
        self.pack_mktdata_pair(
            (trade, EgressMessageType::Trade),
            (liquidation, EgressMessageType::Liquidation),
            now_mono_ns,
            send_ts_ns,
        )?;
        if !self.packs_live {
            return self.flush_mktdata(now_mono_ns, send_ts_ns);
        }
        self.live_packed_at(now_mono_ns);
        Ok(())
    }

    /// One `0x13 BatchBoundary`, then the open mktdata datagram, sent.
    ///
    /// Depth feeds only: top-of-book does not carry `0x13`, and the builder
    /// refuses it there. The boundary closes the batch, so holding its last
    /// datagram for [`MAX_LIVE_HOLD`](crate::publisher::MAX_LIVE_HOLD) or for
    /// the next batch's events would delay the whole batch for nothing. The
    /// flush is attempted even when the boundary is refused, so what was
    /// packed before it still leaves.
    ///
    /// # Errors
    ///
    /// As [`send_quote`](Self::send_quote): the push's error first, else the
    /// flush's.
    pub fn send_batch_boundary(
        &mut self,
        boundary: &BatchBoundary,
        now_mono_ns: u64,
        send_ts_ns: u64,
    ) -> Result<(), EgressError> {
        let pushed = self.live_mktdata(
            boundary,
            EgressMessageType::BatchBoundary,
            now_mono_ns,
            send_ts_ns,
        );
        let flushed = self.flush_mktdata(now_mono_ns, send_ts_ns);
        pushed.and(flushed)
    }

    /// This channel's `Batch ID` for the next boundary, taken, and whether
    /// the adapter's stated ID was replaced to get it.
    ///
    /// The wire requires `Batch ID` to rise within an era, so the series
    /// moves above the last ID sent, whoever chose it. A boundary stated
    /// without an ID gets the last plus one, 1 first. A stated ID is
    /// truncated to its low 32 bits, as the wire asks of a venue that numbers
    /// batches by block, and sent when that is greater than the last.
    /// Otherwise the boundary gets the last plus one instead, and the answer
    /// says so for the caller to count. That covers any stated ID whose low
    /// 32 bits do not rise, a block number whose low bits wrapped among them.
    /// No boundary is dropped: it is the batch's one atomicity mark, and its
    /// number is the lesser loss.
    ///
    /// The series rises until `u32::MAX`. Past it, the last plus one wraps
    /// to 0, as truncation would, and the boundary is still counted as
    /// replaced. So block numbers that run on through `2^32` go out as
    /// `u32::MAX`, 0, 1, which falls once. The wire asks a venue for the
    /// block number truncated to 32 bits, so that wrap is one it sanctions;
    /// the design's open question 11 asks what "monotonically increasing"
    /// means there. A replacement keeps the series rising only while the
    /// last ID is below `u32::MAX`.
    ///
    /// Per channel and not per process, because the wire mints `Batch ID` per
    /// channel instance: one counter shared by two channels would give each
    /// of them every other number.
    pub fn take_batch_id(&mut self, stated: Option<u64>) -> (u32, bool) {
        let next = self.last_batch_id.map_or(1, |last| last.wrapping_add(1));
        let (id, replaced) = match stated {
            None => (next, false),
            Some(stated) => {
                // The low 32 bits, as the wire's Batch ID row asks.
                let low = stated as u32;
                if self.last_batch_id.is_none_or(|last| low > last) {
                    (low, false)
                } else {
                    (next, true)
                }
            }
        };
        self.last_batch_id = Some(id);
        (id, replaced)
    }

    /// One `0x40 LevelUpdate`, packed.
    ///
    /// # Errors
    ///
    /// As [`send_quote`](Self::send_quote).
    pub fn send_level(
        &mut self,
        level: &LevelUpdate,
        now_mono_ns: u64,
        send_ts_ns: u64,
    ) -> Result<(), EgressError> {
        self.live_mktdata(
            level,
            EgressMessageType::LevelUpdate,
            now_mono_ns,
            send_ts_ns,
        )
    }

    /// One `0x41 BookClear`, packed.
    ///
    /// On the mktdata port role and in the same series as `LevelUpdate`,
    /// because both mutate the book and their relative order is significant.
    ///
    /// # Errors
    ///
    /// As [`send_quote`](Self::send_quote).
    /// `0x14 InstrumentReset` on the market-data port role.
    ///
    /// **The anchor has to be the number this datagram takes**, and this is the
    /// only layer that knows it — which is why the caller composes the message
    /// with [`DepthLowering::lower_instrument_reset`](dz_publisher_lowering::DepthLowering::lower_instrument_reset)
    /// against [`mktdata_sequence`](Self::mktdata_sequence) rather than being
    /// handed a number. Stated here because a caller that read it off the last
    /// delta would be one behind, which is the off-by-one the specification's
    /// own conformance subscriber grades a violation.
    ///
    /// # Errors
    ///
    /// As [`send_book_clear`](Self::send_book_clear).
    pub fn send_instrument_reset(
        &mut self,
        reset: &InstrumentReset,
        now_mono_ns: u64,
        send_ts_ns: u64,
    ) -> Result<(), EgressError> {
        self.send_mktdata(
            reset,
            EgressMessageType::InstrumentReset,
            now_mono_ns,
            send_ts_ns,
        )
    }

    pub fn send_book_clear(
        &mut self,
        clear: &BookClear,
        now_mono_ns: u64,
        send_ts_ns: u64,
    ) -> Result<(), EgressError> {
        self.live_mktdata(clear, EgressMessageType::BookClear, now_mono_ns, send_ts_ns)
    }

    /// One instrument's book state, on the snapshot port role.
    ///
    /// The begin, every level, and the end, **packed and then flushed
    /// together**: it is one book state, a subscriber applies all of it or none
    /// of it, and one level per datagram would spend a sequence number per
    /// level for nothing. A snapshot larger than one datagram simply fills
    /// several, in order, on the snapshot series.
    ///
    /// The port role is what carries the snapshot flag in every message header,
    /// which the builder owns — so a snapshot message cannot reach the live
    /// port and a live message cannot reach this one.
    ///
    /// # Errors
    ///
    /// [`EgressError`], counted under its own reason. A refusal partway through
    /// leaves what was already sent on the wire; the begin's `Total Levels` is
    /// what lets a subscriber notice, which is why that field is what was
    /// actually written rather than what was intended.
    pub fn send_snapshot(
        &mut self,
        snapshot: &Snapshot,
        send_ts_ns: u64,
    ) -> Result<(), EgressError> {
        let Some(egress) = self.snapshot.as_mut() else {
            // Unreachable through `new`, which refuses the mismatch, and
            // written rather than unwrapped because a panic on the publish path
            // is a publisher that goes dark.
            return Ok(());
        };
        let channel_id = self.channel_id;
        egress.push(
            channel_id,
            &snapshot.begin,
            EgressMessageType::SnapshotBegin,
            send_ts_ns,
        )?;
        for level in &snapshot.levels {
            egress.push(
                channel_id,
                level,
                EgressMessageType::SnapshotLevel,
                send_ts_ns,
            )?;
        }
        egress.push(
            channel_id,
            &snapshot.end,
            EgressMessageType::SnapshotEnd,
            send_ts_ns,
        )?;
        egress.flush(channel_id, send_ts_ns)
    }

    /// `[[feed]] snapshot_rate`, in datagrams per second.
    #[must_use]
    pub const fn snapshot_rate(&self) -> u64 {
        self.pacer.rate_per_s()
    }

    /// Whether a captured snapshot is still being sent on this channel.
    ///
    /// A channel holds one at a time. The publisher captures no other here
    /// until it completes: groups for two instruments never interleave on
    /// one channel, and an order capture would overwrite the buffer the one
    /// in flight is sent from.
    #[must_use]
    pub const fn snapshot_in_flight(&self) -> bool {
        self.in_flight.is_some()
    }

    /// Whether this channel's pacer still owes, at `now_ns`, for a snapshot
    /// [finished](Self::finish_snapshot) whole. Read on the pacer's
    /// timeline, as [`pace_snapshot`](Self::pace_snapshot) reads it.
    ///
    /// The rotation captures nothing on the channel until it is repaid, as
    /// for a snapshot in flight. A reset in that time finds nothing in
    /// flight, so it sends no burst and adds no debt, and what the channel
    /// owes stays at most one snapshot. A recovery does not ask: it draws
    /// nothing from the pacer.
    pub fn snapshot_in_debt(&mut self, now_ns: u64) -> bool {
        self.pacer.in_debt(now_ns)
    }

    /// Whether this channel's pacer allows nothing at `now_ns`, read as
    /// [`snapshot_in_debt`](Self::snapshot_in_debt) reads it. True while in
    /// debt, and also once a tick's worth has been spent.
    ///
    /// The rotation captures nothing on a spent channel. Now that a tick can
    /// take several instruments from one channel, the capture after the
    /// tick's last datagram would send nothing and sit in the slot, and the
    /// next tick would find the slot busy and take nothing more: the channel
    /// would send a tick's worth every other tick, half its rate. Waiting for
    /// the next tick's allowance keeps it at its rate, and a lap that waits
    /// is counted late, as one a busy slot holds back is.
    pub fn snapshot_spent(&mut self, now_ns: u64) -> bool {
        self.pacer.allowance(now_ns) == 0
    }

    /// Send the snapshot in flight, as far as `allowance` datagrams carry it.
    ///
    /// Messages go in order, and the send stops before the one that would
    /// open datagram `allowance + 1`, then flushes. So every datagram but the
    /// snapshot's last leaves full, and the next call resumes at the message
    /// this one stopped before. With the end sent, the slot is free.
    ///
    /// A pacer does not decide anything here: the allowance is the caller's.
    /// [`pace_snapshot`](Self::pace_snapshot) takes it from this channel's
    /// pacer, [`finish_snapshot`](Self::finish_snapshot) sends the rest whole
    /// and charges it to the pacer, and [`send_recovery`](Self::send_recovery)
    /// sends a recovery whole and charges nothing.
    ///
    /// # Errors
    ///
    /// [`EgressError`], counted under its own reason. The snapshot is
    /// abandoned and the slot freed: what was sent stays on the wire, and the
    /// begin's total is what lets a subscriber notice the group is short.
    pub fn send_snapshot_paced(
        &mut self,
        allowance: usize,
        send_ts_ns: u64,
    ) -> Result<Progress, EgressError> {
        let (sent, outcome) = self.send_in_flight(allowance, send_ts_ns);
        outcome.map(|complete| Progress { complete, ..sent })
    }

    /// [`send_snapshot_paced`](Self::send_snapshot_paced), returning the
    /// datagrams that left even when the send refused, so a finish can
    /// charge what reached the wire before the refusal. The `complete` of
    /// the [`Progress`] is the outcome's to say.
    fn send_in_flight(
        &mut self,
        allowance: usize,
        send_ts_ns: u64,
    ) -> (Progress, Result<bool, EgressError>) {
        let (Some(egress), Some(in_flight)) = (self.snapshot.as_mut(), self.in_flight.as_mut())
        else {
            return (Progress::IDLE, Ok(Progress::IDLE.complete));
        };
        let channel_id = self.channel_id;
        let instance = egress.endpoint().instance(channel_id);
        let sequence = |egress: &ChannelEgress<F, Tee>| {
            egress
                .sequencer()
                .current(&instance)
                .map_or(0, |sequence| sequence.sequence_number())
        };
        let before = sequence(egress);
        let delivered_before = egress.delivered_bytes();
        let mut room = Room::new(allowance);
        let pushed = match in_flight {
            InFlight::Levels { snapshot, next } => push_group(
                egress,
                channel_id,
                &mut room,
                next,
                (&snapshot.begin, &snapshot.levels, &snapshot.end),
                EgressMessageType::SnapshotLevel,
                send_ts_ns,
            ),
            InFlight::Orders { snapshot, next } => push_group(
                egress,
                channel_id,
                &mut room,
                next,
                (&snapshot.begin, &self.capture, &snapshot.end),
                EgressMessageType::SnapshotOrder,
                send_ts_ns,
            ),
        };
        // Attempted after a refusal too, so what was packed before it leaves
        // rather than waiting in the egress for the next snapshot.
        let flushed = egress.flush(channel_id, send_ts_ns);
        let datagrams = usize::try_from(sequence(egress).saturating_sub(before)).unwrap_or(0);
        let outcome = pushed.and_then(|complete| flushed.map(|()| complete));
        if outcome.as_ref().map_or(true, |complete| *complete) {
            self.in_flight = None;
        }
        let sent = Progress {
            datagrams,
            bytes: usize::try_from(egress.delivered_bytes().saturating_sub(delivered_before))
                .unwrap_or(usize::MAX),
            complete: false,
        };
        (sent, outcome)
    }

    /// Send what this channel's pacer allows of the snapshot in flight, read
    /// at `now_ns`. `None` when nothing is in flight.
    ///
    /// `now_ns` is the pacer's timeline: the publisher's monotonic clock
    /// live, a recording's time in a replay. `send_ts_ns` stamps the
    /// datagrams, as every send does.
    ///
    /// # Errors
    ///
    /// As [`send_snapshot_paced`](Self::send_snapshot_paced). The allowance
    /// is spent.
    pub fn pace_snapshot(
        &mut self,
        now_ns: u64,
        send_ts_ns: u64,
    ) -> Result<Option<Progress>, EgressError> {
        if self.in_flight.is_none() {
            return Ok(None);
        }
        let allowance = self.pacer.allowance(now_ns);
        let sent = self.send_snapshot_paced(allowance, send_ts_ns);
        self.pacer.spend(
            sent.as_ref()
                .map_or(allowance, |progress| progress.datagrams),
        );
        sent.map(Some)
    }

    /// Send the rest of the paced snapshot in flight whole, now, and charge
    /// what it sent to this channel's pacer as a debt. `None`, and nothing
    /// charged, when nothing is in flight.
    ///
    /// For when the channel cannot wait for the pacer: a reset on it, a
    /// capture that finds its slot busy, an exhausted channel or a teardown,
    /// so a group that began always ends. The burst passes the pacing bound,
    /// which is the exemption [`crate::pacing`] states. The debt is repaid at
    /// the rate before the pacer allows anything more, and the rotation
    /// captures nothing on the channel until then (see
    /// [`snapshot_in_debt`](Self::snapshot_in_debt)). So the next periodic
    /// snapshot waits instead of adding a full burst on top, and a reset
    /// while it waits has nothing in flight to finish.
    ///
    /// # Errors
    ///
    /// As [`send_snapshot_paced`](Self::send_snapshot_paced). What left
    /// before the refusal is charged.
    pub fn finish_snapshot(&mut self, send_ts_ns: u64) -> Result<Option<Progress>, EgressError> {
        if self.in_flight.is_none() {
            return Ok(None);
        }
        let (sent, outcome) = self.send_in_flight(usize::MAX, send_ts_ns);
        self.pacer.charge(sent.datagrams);
        outcome.map(|complete| Some(Progress { complete, ..sent }))
    }

    /// Send a recovery held in the slot whole, drawing nothing from the
    /// pacer and charging nothing to it.
    ///
    /// A recovery is never paced: its instrument is held until the end
    /// leaves (see [`crate::pacing`]).
    ///
    /// # Errors
    ///
    /// As [`send_snapshot_paced`](Self::send_snapshot_paced).
    pub fn send_recovery(&mut self, send_ts_ns: u64) -> Result<Progress, EgressError> {
        self.send_snapshot_paced(usize::MAX, send_ts_ns)
    }

    /// One `0x01 Heartbeat`, sent.
    ///
    /// `channel_id` on the message is set from this feed's own even though the
    /// builder stamps the datagram's over it afterwards: a truthful field costs
    /// nothing and the two cannot then disagree.
    ///
    /// # Errors
    ///
    /// As [`send_quote`](Self::send_quote).
    pub fn send_heartbeat(&mut self, now_mono_ns: u64, send_ts_ns: u64) -> Result<(), EgressError> {
        let heartbeat = Heartbeat {
            channel_id: self.channel_id,
            timestamp_ns: send_ts_ns,
        };
        // The interval is recorded whether or not the send succeeded, which
        // `send_mktdata` does: a failing send retried every tick is a syscall
        // per tick that learns nothing, and the failure is already counted.
        self.send_mktdata(
            &heartbeat,
            EgressMessageType::Heartbeat,
            now_mono_ns,
            send_ts_ns,
        )
    }

    /// One `0x06 EndOfSession`, sent, on a feed that carries it.
    ///
    /// The terminal statement on the mktdata port. Nothing may follow it, which
    /// is why [`crate::Publisher::shut_down`] sends it after the final manifest
    /// and before the last flush.
    ///
    /// **A feed whose `CARRIES` lacks `0x06` sends nothing and succeeds.**
    /// Order-intent signals a publisher going away by a `Reset Count` change
    /// on its return, not by a session-end message, and its builder would
    /// refuse `0x06` as not carried, counted as an egress error on every
    /// shutdown. The same test [`pack_definition`](Self::pack_definition)
    /// applies to a strike.
    ///
    /// # Errors
    ///
    /// As [`send_quote`](Self::send_quote).
    pub fn send_end_of_session(
        &mut self,
        now_mono_ns: u64,
        send_ts_ns: u64,
    ) -> Result<(), EgressError> {
        if !<F as dz_edge_core::Feed>::carries(EndOfSession::TYPE_ID) {
            return Ok(());
        }
        let end = EndOfSession {
            timestamp_ns: send_ts_ns,
        };
        self.send_mktdata(
            &end,
            EgressMessageType::EndOfSession,
            now_mono_ns,
            send_ts_ns,
        )
    }

    /// One `0x02 InstrumentDefinition`, packed onto the refdata port, with the
    /// `0x09 StrikeInterval` that follows it where the instrument has a strike.
    ///
    /// **The two enter one datagram or neither does.** The supplement allows a
    /// strike only directly behind its definition, so a datagram that has room
    /// for the definition and not for the pair is sent first and the pair
    /// starts the next.
    ///
    /// **A feed that does not carry `0x09` gets the definition alone.**
    /// Market-by-order lists no `StrikeInterval`, so the builder would refuse
    /// the pair as not carried and the definition would go with it: an
    /// instrument with a strike would have no definition on that feed at all.
    ///
    /// **Packed and not flushed.** The definition cycle's whole point is that a
    /// lap is spread across the cycle rather than emitted as a burst, and the
    /// pacer has already decided how many this tick owes — so the ones it owes
    /// go into as few datagrams as they fit in, which is what
    /// [`definitions_per_datagram`](dz_publisher_refdata::definitions_per_datagram)
    /// paces against.
    ///
    /// # Errors
    ///
    /// As [`send_quote`](Self::send_quote).
    pub fn pack_definition(
        &mut self,
        entry: &PublishedDefinition,
        send_ts_ns: u64,
    ) -> Result<(), EgressError> {
        let strike = entry
            .strike
            .as_ref()
            .filter(|_| <F as dz_edge_core::Feed>::carries(StrikeInterval::TYPE_ID));
        match strike {
            None => self.refdata.push(
                self.channel_id,
                &entry.definition,
                EgressMessageType::InstrumentDefinition,
                send_ts_ns,
            ),
            Some(strike) => self.refdata.push_pair(
                self.channel_id,
                (&entry.definition, EgressMessageType::InstrumentDefinition),
                (strike, EgressMessageType::StrikeInterval),
                send_ts_ns,
            ),
        }
    }

    /// One `0x07 ManifestSummary`, sent.
    ///
    /// # Errors
    ///
    /// As [`send_quote`](Self::send_quote).
    pub fn send_manifest(
        &mut self,
        manifest: &ManifestSummary,
        now_mono_ns: u64,
        send_ts_ns: u64,
    ) -> Result<(), EgressError> {
        self.pack_manifest(manifest, now_mono_ns, send_ts_ns)?;
        self.refdata.flush(self.channel_id, send_ts_ns)
    }

    /// One `0x07 ManifestSummary`, packed ahead of what the caller packs next.
    ///
    /// For the definitions a changed strike owes at once. They carry the
    /// `Manifest Seq` the channel already has, and a subscriber that has not
    /// been told that sequence discards them, so the summary stating it leads
    /// the same datagram. It counts as the cadence's summary too.
    ///
    /// # Errors
    ///
    /// As [`send_quote`](Self::send_quote).
    pub fn pack_manifest(
        &mut self,
        manifest: &ManifestSummary,
        now_mono_ns: u64,
        send_ts_ns: u64,
    ) -> Result<(), EgressError> {
        self.next_manifest_ns = Some(now_mono_ns.saturating_add(self.manifest_cadence_ns));
        self.refdata.push(
            self.channel_id,
            manifest,
            EgressMessageType::ManifestSummary,
            send_ts_ns,
        )
    }

    /// Send whatever is still open on any port role.
    ///
    /// # Errors
    ///
    /// The first [`EgressError`] any role produced. Every role is attempted
    /// even after one fails: they are separate channel instances, and one
    /// socket error must not leave another role's datagram sitting in memory
    /// with its number already assigned.
    pub fn flush(&mut self, send_ts_ns: u64) -> Result<(), EgressError> {
        let mktdata = self.mktdata.flush_all(send_ts_ns);
        let refdata = self.refdata.flush_all(send_ts_ns);
        let snapshot = match self.snapshot.as_mut() {
            Some(egress) => egress.flush_all(send_ts_ns),
            None => Ok(()),
        };
        mktdata.and(refdata).and(snapshot)
    }

    /// Whether a heartbeat is due: nothing has left the mktdata port for the
    /// interval.
    #[must_use]
    pub fn heartbeat_due(&self, now_mono_ns: u64) -> bool {
        match self.last_mktdata_ns {
            // Nothing has ever left. The first heartbeat is due immediately,
            // which is what makes a subscriber that joined before the first
            // message able to tell this channel exists.
            None => true,
            Some(last) => now_mono_ns.saturating_sub(last) >= self.heartbeat_interval_ns,
        }
    }

    /// Whether the manifest is due.
    #[must_use]
    pub fn manifest_due(&self, now_mono_ns: u64) -> bool {
        self.next_manifest_ns.is_none_or(|next| now_mono_ns >= next)
    }

    /// A dropped fan-out member whose failure darkens this publisher, on any
    /// port role.
    ///
    /// Read between ticks by [`ConsistencyGuard`](crate::ConsistencyGuard). Not
    /// returned from a send: ending the process from inside a fan-out abandons
    /// the datagrams the other members already took.
    #[must_use]
    pub fn dark_transmitter(&self) -> Option<&str> {
        self.mktdata
            .sink()
            .process_failure()
            .or_else(|| self.refdata.sink().process_failure())
            .or_else(|| {
                self.snapshot
                    .as_ref()
                    .and_then(|egress| egress.sink().process_failure())
            })
    }

    /// Every fan-out member of this feed that is no longer being fed.
    ///
    /// **This is where the silence becomes visible.** A member that fails
    /// non-transiently is counted and dropped, and the send's outcome is `Ok` —
    /// which is the only correct answer, because above the sink boundary sits
    /// the code that advances `Sequence Number` (see
    /// [`Tee`]). The cost of that is that a reference stream can stop being fed
    /// with nothing in the send path saying so, and the answer is that the
    /// runtime reads this between ticks and names what it finds.
    ///
    /// `live` travels with each entry because it is what an operator needs
    /// next: a dropped member beside two live ones is an auxiliary consumer
    /// gone, and a dropped member beside none is a port role with nowhere left
    /// to send.
    #[must_use]
    pub fn dropped_sinks(&self) -> Vec<DroppedSink<'_>> {
        let mut dropped = Vec::new();
        let roles = [
            (PortRole::Mktdata, Some(&self.mktdata)),
            (PortRole::Refdata, Some(&self.refdata)),
            (PortRole::Snapshot, self.snapshot.as_ref()),
        ];
        for (port_role, egress) in roles {
            let Some(egress) = egress else { continue };
            let live = egress.sink().live();
            for name in egress.sink().dropped() {
                dropped.push(DroppedSink {
                    spec: F::SPEC,
                    port_role,
                    name,
                    live,
                });
            }
        }
        dropped
    }

    /// Every fan-out member of this feed and where it stands with its route.
    /// See [`RouteSink`].
    #[must_use]
    pub fn route_states(&self) -> Vec<RouteSink<'_>> {
        let mut states = Vec::new();
        let roles = [
            (PortRole::Mktdata, Some(&self.mktdata)),
            (PortRole::Refdata, Some(&self.refdata)),
            (PortRole::Snapshot, self.snapshot.as_ref()),
        ];
        for (port_role, egress) in roles {
            let Some(egress) = egress else { continue };
            for (member, (name, state)) in egress.sink().routes().enumerate() {
                states.push(RouteSink {
                    spec: F::SPEC,
                    shard: self.shard.as_str(),
                    port_role,
                    member,
                    name,
                    state,
                });
            }
        }
        states
    }

    /// Whether this feed's mktdata transmitter has no route: the one fan-out
    /// whose sends say whether this channel is publishing. Not the other
    /// port roles, whose flag can go stale on a port that sends rarely.
    #[must_use]
    pub fn mktdata_route_down(&self) -> bool {
        self.mktdata.sink().essential_route_down()
    }

    /// How many snapshot datagrams the fan-out took with `Ok` and did not
    /// deliver, since composition: a full send buffer or a route that is
    /// down on an essential transmitter. See
    /// [`ChannelEgress::undelivered`]. Zero on a feed with no snapshot port
    /// role.
    ///
    /// Read before and after a recovery, which must not release its hold
    /// unless every datagram of it left.
    #[must_use]
    pub fn snapshot_undelivered(&self) -> u64 {
        self.snapshot.as_ref().map_or(0, ChannelEgress::undelivered)
    }

    /// Send the mktdata datagram under construction, if any.
    ///
    /// # Errors
    ///
    /// As [`send_quote`](Self::send_quote).
    pub fn flush_mktdata(&mut self, now_mono_ns: u64, send_ts_ns: u64) -> Result<(), EgressError> {
        let result = self.mktdata.flush(self.channel_id, send_ts_ns);
        self.live_finished(result.is_ok(), now_mono_ns, send_ts_ns);
        result
    }

    /// Record the arrival of the live message just packed.
    pub fn packed_arrival(&mut self, arrival: Arrival) {
        self.packed_arrivals.push(arrival);
    }

    /// Record the arrival of the live message just packed, for a message
    /// another feed measures: observed here only if that feed's copy, named
    /// by `token`, did not leave.
    pub fn packed_fallback_arrival(&mut self, arrival: Arrival, token: u64) {
        self.packed_fallbacks.push((arrival, token));
    }

    /// The token of the oldest fallback in the open mktdata datagram, or
    /// `None` when it holds none. Tokens rise, so every token the datagram
    /// names is at least this.
    #[must_use]
    pub fn first_packed_fallback_token(&self) -> Option<u64> {
        self.packed_fallbacks.first().map(|&(_, token)| token)
    }

    /// Name the live message just packed, which another feed carries as a
    /// fallback, so that feed learns whether this copy left.
    pub fn packed_token(&mut self, token: u64) {
        self.packed_tokens.push(token);
    }

    /// Tokens whose datagram was decided since the last call, each with
    /// whether it left with its route up.
    pub fn resolved_tokens(&mut self) -> std::vec::Drain<'_, (u64, bool)> {
        self.resolved_tokens.drain(..)
    }

    /// Monotonic. When the open datagram's first live message was packed, or
    /// `None` when nothing live is waiting.
    #[must_use]
    pub const fn live_held_since(&self) -> Option<u64> {
        self.live_since_ns
    }

    /// `(monotonic, unix)` of the last packed datagram to leave, once.
    pub fn take_live_sent(&mut self) -> Option<(u64, u64)> {
        self.live_sent.take()
    }

    /// Arrivals whose datagram left, each with its `Send Timestamp`.
    pub fn sent_arrivals(&mut self) -> std::vec::Drain<'_, (Arrival, u64)> {
        self.sent_arrivals.drain(..)
    }

    /// Fallback arrivals whose datagram left, each with its `Send Timestamp`
    /// and its token.
    pub fn sent_fallback_arrivals(&mut self) -> std::vec::Drain<'_, (Arrival, u64, u64)> {
        self.sent_fallbacks.drain(..)
    }

    /// `Anchor Seq` for a book captured now; sends the open datagram first.
    ///
    /// The number the **next** mktdata datagram takes. That is the reset's
    /// anchor, which is the datagram the reset itself takes, and
    /// market-by-price's periodic anchor. Market-by-order's periodic anchor is
    /// [`capture_anchor`](Self::capture_anchor).
    pub fn anchor_sequence(&mut self, now_mono_ns: u64, send_ts_ns: u64) -> Option<u64> {
        let _ = self.flush_mktdata(now_mono_ns, send_ts_ns);
        self.mktdata_sequence()
    }

    /// `Anchor Seq` for an order snapshot captured now: the number of the
    /// last mktdata datagram sent before the capture.
    ///
    /// The wire defines the anchor so that every delta in a datagram at or
    /// below it is in the book and none after, and a subscriber discards
    /// buffered deltas at or below it. Anchored at the next number instead,
    /// the instrument's next delta lands in that datagram, is discarded, and
    /// leaves a per-instrument gap the subscriber waits a cycle on (design,
    /// Part 3, Decision 6).
    ///
    /// 1. The open datagram is sent, so what is packed is below the anchor.
    /// 2. With nothing sent yet in this era, a heartbeat goes first, so
    ///    datagram 0 exists before the capture. The wire has no anchor that
    ///    means "before datagram 0", and an anchor of 0 with no datagram 0
    ///    would discard the first datagram's deltas, which come after the
    ///    capture. It costs at most one heartbeat per channel per era.
    /// 3. The next number, less one.
    ///
    /// A datagram lost to the socket spent its number before the send, so it
    /// is still the last one sent.
    pub fn capture_anchor(&mut self, now_mono_ns: u64, send_ts_ns: u64) -> Option<u64> {
        let _ = self.flush_mktdata(now_mono_ns, send_ts_ns);
        if self.mktdata_sequence() == Some(0) {
            let _ = self.send_heartbeat(now_mono_ns, send_ts_ns);
        }
        self.mktdata_sequence().map(|next| next.saturating_sub(1))
    }

    /// The `Sequence Number` this feed's mktdata series will stamp next.
    ///
    /// Not an anchor while something is packed; see [`anchor_sequence`](Self::anchor_sequence).
    #[must_use]
    pub fn mktdata_sequence(&self) -> Option<u64> {
        self.mktdata
            .sequencer()
            .current(&self.mktdata.endpoint().instance(self.channel_id))
            .map(|sequence| sequence.sequence_number())
    }

    fn send_mktdata<M: AppMessage>(
        &mut self,
        message: &M,
        message_type: EgressMessageType,
        now_mono_ns: u64,
        send_ts_ns: u64,
    ) -> Result<(), EgressError> {
        self.pack_mktdata(message, message_type, now_mono_ns, send_ts_ns)?;
        self.flush_mktdata(now_mono_ns, send_ts_ns)
    }

    /// A live message: packed where this send path packs live messages —
    /// market-by-price always, top-of-book under the threaded model — and
    /// otherwise sent at once.
    fn live_mktdata<M: AppMessage>(
        &mut self,
        message: &M,
        message_type: EgressMessageType,
        now_mono_ns: u64,
        send_ts_ns: u64,
    ) -> Result<(), EgressError> {
        if !self.packs_live {
            return self.send_mktdata(message, message_type, now_mono_ns, send_ts_ns);
        }
        self.pack_mktdata(message, message_type, now_mono_ns, send_ts_ns)?;
        self.live_packed_at(now_mono_ns);
        Ok(())
    }

    /// A live message was packed. Called after the push, which may have sent
    /// the datagram this message did not fit in: the clock is the new
    /// datagram's, and it starts with this message.
    fn live_packed_at(&mut self, now_mono_ns: u64) {
        if !self.live_packed {
            self.live_since_ns = Some(now_mono_ns);
        }
        self.live_packed = true;
    }

    /// The datagram holding packed live messages was sent, or lost.
    fn live_finished(&mut self, sent: bool, now_mono_ns: u64, send_ts_ns: u64) {
        self.live_since_ns = None;
        if !std::mem::take(&mut self.live_packed) {
            return;
        }
        // Read right after the send that decided it: whether this datagram
        // left. `Ok` is not that: the fan-out absorbs a full send buffer with
        // the route up, so its own word on delivery is the one taken. A copy
        // that did not leave has no latency, and the other feed's fallback
        // for it is measured instead.
        let left =
            sent && self.mktdata.sink().delivered() && !self.mktdata.sink().essential_route_down();
        self.resolved_tokens
            .extend(self.packed_tokens.drain(..).map(|token| (token, left)));
        if sent {
            self.last_mktdata_ns = Some(now_mono_ns);
            self.live_sent = Some((now_mono_ns, send_ts_ns));
        }
        if left {
            self.sent_arrivals.extend(
                self.packed_arrivals
                    .drain(..)
                    .map(|arrival| (arrival, send_ts_ns)),
            );
            self.sent_fallbacks.extend(
                self.packed_fallbacks
                    .drain(..)
                    .map(|(arrival, token)| (arrival, send_ts_ns, token)),
            );
        } else {
            self.packed_arrivals.clear();
            self.packed_fallbacks.clear();
        }
    }

    fn pack_mktdata<M: AppMessage>(
        &mut self,
        message: &M,
        message_type: EgressMessageType,
        now_mono_ns: u64,
        send_ts_ns: u64,
    ) -> Result<(), EgressError> {
        // Before the push, so that a message the port role refuses still counts
        // as an attempt this feed made: the alternative is a refused message
        // type provoking a heartbeat on every tick.
        self.last_mktdata_ns = Some(now_mono_ns);
        let before = self.mktdata_sequence();
        let result = self
            .mktdata
            .push(self.channel_id, message, message_type, send_ts_ns);
        if self.mktdata_sequence() != before {
            // The message did not fit, so the push sent the open datagram first.
            let sent = !matches!(result, Err(EgressError::Sink { .. }));
            self.live_finished(sent, now_mono_ns, send_ts_ns);
        }
        result
    }

    /// [`pack_mktdata`](Self::pack_mktdata) for two messages that must share a
    /// datagram, over [`ChannelEgress::push_pair`]: both go into the open
    /// datagram, or it is sent and both start the next one. Its rule holds
    /// unchanged: a sequence that moved means the open datagram left.
    fn pack_mktdata_pair<A: AppMessage, B: AppMessage>(
        &mut self,
        first: (&A, EgressMessageType),
        second: (&B, EgressMessageType),
        now_mono_ns: u64,
        send_ts_ns: u64,
    ) -> Result<(), EgressError> {
        self.last_mktdata_ns = Some(now_mono_ns);
        let before = self.mktdata_sequence();
        let result = self
            .mktdata
            .push_pair(self.channel_id, first, second, send_ts_ns);
        if self.mktdata_sequence() != before {
            // The pair did not fit, so the push sent the open datagram first.
            let sent = !matches!(result, Err(EgressError::Sink { .. }));
            self.live_finished(sent, now_mono_ns, send_ts_ns);
        }
        result
    }
}

/// The level feed's snapshot slot.
impl FeedPipeline<MarketByPrice> {
    /// Hold a captured level snapshot in this channel's slot, to be sent by
    /// [`pace_snapshot`](Self::pace_snapshot) or
    /// [`finish_snapshot`](Self::finish_snapshot).
    ///
    /// The caller has freed the slot first; a snapshot still in flight is
    /// replaced, and its group never ends.
    pub fn hold_snapshot(&mut self, snapshot: Snapshot) {
        debug_assert!(self.in_flight.is_none(), "a snapshot is still in flight");
        self.in_flight = Some(InFlight::Levels { snapshot, next: 0 });
    }
}

/// The order-intent feed's own messages: one per intent, packed.
impl FeedPipeline<OrderIntent> {
    /// One lowered intent, packed on mktdata under its own message type's
    /// label: `0x30` to `0x34`.
    ///
    /// Packed and not sent: the pipeline flushes on the depth feeds' signals,
    /// the input draining, the MTU, the tick and [`MAX_LIVE_HOLD`]. Messages
    /// leave in the order they are pushed, which is the order the adapter
    /// emitted them.
    ///
    /// [`MAX_LIVE_HOLD`]: crate::publisher::MAX_LIVE_HOLD
    ///
    /// # Errors
    ///
    /// As [`send_quote`](Self::send_quote).
    pub fn send_intent(
        &mut self,
        intent: &IntentMessage,
        now_mono_ns: u64,
        send_ts_ns: u64,
    ) -> Result<(), EgressError> {
        match intent {
            IntentMessage::New(message) => self.live_mktdata(
                message,
                EgressMessageType::OrderNew,
                now_mono_ns,
                send_ts_ns,
            ),
            IntentMessage::Cancel(message) => self.live_mktdata(
                message,
                EgressMessageType::OrderCancelByOrderId,
                now_mono_ns,
                send_ts_ns,
            ),
            IntentMessage::CancelByClientId(message) => self.live_mktdata(
                message,
                EgressMessageType::OrderCancelByClientId,
                now_mono_ns,
                send_ts_ns,
            ),
            IntentMessage::Modify(message) => self.live_mktdata(
                message,
                EgressMessageType::OrderModify,
                now_mono_ns,
                send_ts_ns,
            ),
            IntentMessage::ScheduleCancel(message) => self.live_mktdata(
                message,
                EgressMessageType::ScheduleCancel,
                now_mono_ns,
                send_ts_ns,
            ),
        }
    }
}

/// The perp-stats feed's one message: one per perpetual per poll, packed.
impl FeedPipeline<PerpStatsFeed> {
    /// One lowered `0x30 PerpStats`, packed on mktdata.
    ///
    /// Packed and not sent, nine to a datagram: the MTU sends each full one as
    /// the next message arrives, and the last partial one leaves when the
    /// input drains, on the tick or at [`MAX_LIVE_HOLD`]. Nothing paces a
    /// pass: its specification asks for it promptly per poll.
    ///
    /// [`MAX_LIVE_HOLD`]: crate::publisher::MAX_LIVE_HOLD
    ///
    /// # Errors
    ///
    /// As [`send_quote`](Self::send_quote).
    pub fn send_perp_stats(
        &mut self,
        message: &PerpStats,
        now_mono_ns: u64,
        send_ts_ns: u64,
    ) -> Result<(), EgressError> {
        self.live_mktdata(
            message,
            EgressMessageType::PerpStats,
            now_mono_ns,
            send_ts_ns,
        )
    }
}

/// The order feed's own messages: its three deltas and its snapshot.
impl FeedPipeline<MarketByOrder> {
    /// One `0x10 OrderAdd`, packed.
    ///
    /// # Errors
    ///
    /// As [`send_quote`](Self::send_quote).
    pub fn send_order_add(
        &mut self,
        add: &OrderAdd,
        now_mono_ns: u64,
        send_ts_ns: u64,
    ) -> Result<(), EgressError> {
        self.live_mktdata(add, EgressMessageType::OrderAdd, now_mono_ns, send_ts_ns)
    }

    /// One `0x11 OrderCancel`, packed.
    ///
    /// # Errors
    ///
    /// As [`send_quote`](Self::send_quote).
    pub fn send_order_cancel(
        &mut self,
        cancel: &OrderCancel,
        now_mono_ns: u64,
        send_ts_ns: u64,
    ) -> Result<(), EgressError> {
        self.live_mktdata(
            cancel,
            EgressMessageType::OrderCancel,
            now_mono_ns,
            send_ts_ns,
        )
    }

    /// One `0x12 OrderExecute`, packed.
    ///
    /// # Errors
    ///
    /// As [`send_quote`](Self::send_quote).
    pub fn send_order_execute(
        &mut self,
        execute: &OrderExecute,
        now_mono_ns: u64,
        send_ts_ns: u64,
    ) -> Result<(), EgressError> {
        self.live_mktdata(
            execute,
            EgressMessageType::OrderExecute,
            now_mono_ns,
            send_ts_ns,
        )
    }

    /// One `0x15 OrderReduce`, packed.
    ///
    /// # Errors
    ///
    /// As [`send_quote`](Self::send_quote).
    pub fn send_order_reduce(
        &mut self,
        reduce: &OrderReduce,
        now_mono_ns: u64,
        send_ts_ns: u64,
    ) -> Result<(), EgressError> {
        self.live_mktdata(
            reduce,
            EgressMessageType::OrderReduce,
            now_mono_ns,
            send_ts_ns,
        )
    }

    /// The buffer an order snapshot is captured into: the one an
    /// [`OrderSnapshotFramer`](dz_publisher_lowering::OrderSnapshotFramer) is
    /// opened on, and the one [`send_order_snapshot`](Self::send_order_snapshot)
    /// sends from.
    ///
    /// One per channel and kept for the process, because a deep book is
    /// thousands of orders and a buffer per capture would allocate that many
    /// every time.
    pub fn capture_buffer(&mut self) -> &mut Vec<SnapshotOrder> {
        &mut self.capture
    }

    /// One instrument's resting orders, on the snapshot port role: the begin,
    /// every order in the [capture buffer](Self::capture_buffer), and the end,
    /// packed and then flushed together, as
    /// [`send_snapshot`](Self::send_snapshot) sends levels.
    ///
    /// The egress decides every datagram boundary: an order that does not fit
    /// sends the open datagram and starts the next. The snapshot flag is the
    /// builder's, from the port role.
    ///
    /// # Errors
    ///
    /// As [`send_snapshot`](Self::send_snapshot). The begin's `Total Orders`
    /// is what lets a subscriber notice a refusal partway through.
    pub fn send_order_snapshot(
        &mut self,
        snapshot: &OrderSnapshot,
        send_ts_ns: u64,
    ) -> Result<(), EgressError> {
        let Some(egress) = self.snapshot.as_mut() else {
            // Unreachable through `new`, as in `send_snapshot`.
            return Ok(());
        };
        let channel_id = self.channel_id;
        egress.push(
            channel_id,
            &snapshot.begin,
            EgressMessageType::SnapshotBegin,
            send_ts_ns,
        )?;
        for order in &self.capture {
            egress.push(
                channel_id,
                order,
                EgressMessageType::SnapshotOrder,
                send_ts_ns,
            )?;
        }
        egress.push(
            channel_id,
            &snapshot.end,
            EgressMessageType::SnapshotEnd,
            send_ts_ns,
        )?;
        egress.flush(channel_id, send_ts_ns)
    }

    /// Hold a captured order snapshot in this channel's slot: the begin and
    /// the end here, the orders already in the
    /// [capture buffer](Self::capture_buffer). Sent by
    /// [`pace_snapshot`](Self::pace_snapshot) or
    /// [`finish_snapshot`](Self::finish_snapshot).
    ///
    /// The caller has freed the slot before opening the framer on the
    /// buffer: the framer clears it, and a snapshot in flight is sent from
    /// it.
    pub fn hold_order_snapshot(&mut self, snapshot: OrderSnapshot) {
        debug_assert!(self.in_flight.is_none(), "a snapshot is still in flight");
        self.in_flight = Some(InFlight::Orders { snapshot, next: 0 });
    }
}

/// Push a snapshot's messages from `next` on, while `room` admits them:
/// `next` 0 is the begin, `1..=items.len()` the items, and one past them the
/// end. `Ok(true)` once the end is in.
fn push_group<F: dz_edge_core::Feed, B: AppMessage, I: AppMessage, E: AppMessage>(
    egress: &mut ChannelEgress<F, Tee>,
    channel_id: u8,
    room: &mut Room,
    next: &mut usize,
    (begin, items, end): (&B, &[I], &E),
    item_type: EgressMessageType,
    send_ts_ns: u64,
) -> Result<bool, EgressError> {
    let last = items.len() + 1;
    while *next <= last {
        let pushed = if *next == 0 {
            push_within(
                egress,
                channel_id,
                room,
                begin,
                EgressMessageType::SnapshotBegin,
                send_ts_ns,
            )?
        } else if *next == last {
            push_within(
                egress,
                channel_id,
                room,
                end,
                EgressMessageType::SnapshotEnd,
                send_ts_ns,
            )?
        } else {
            push_within(
                egress,
                channel_id,
                room,
                &items[*next - 1],
                item_type,
                send_ts_ns,
            )?
        };
        if !pushed {
            return Ok(false);
        }
        *next += 1;
    }
    Ok(true)
}

/// One message, if `room` admits it. `Ok(false)` leaves it for the next send.
fn push_within<F: dz_edge_core::Feed, M: AppMessage>(
    egress: &mut ChannelEgress<F, Tee>,
    channel_id: u8,
    room: &mut Room,
    message: &M,
    message_type: EgressMessageType,
    send_ts_ns: u64,
) -> Result<bool, EgressError> {
    if !room.admits(M::SIZE) {
        return Ok(false);
    }
    egress.push(channel_id, message, message_type, send_ts_ns)?;
    Ok(true)
}

fn nanos(duration: std::time::Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}
