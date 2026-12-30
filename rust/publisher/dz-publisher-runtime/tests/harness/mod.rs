//! What the tests in this crate stand a publisher up against.
//!
//! Nothing here opens a socket, touches a filesystem, needs a privilege or
//! sleeps. That is not a convenience: every property worth asserting about this
//! crate is a property of a duration, an ordering or a byte, and a test that
//! provoked one by waiting would take as long as the policy it tests and still
//! prove nothing about it.
//!
//! - The datagram sinks are recorders, so what reaches "the wire" is a
//!   `Vec<Vec<u8>>` a test decodes with the codec.
//! - The state directory is `MemoryStore`, so a persisted `Instrument ID` and a
//!   write that fails are both stated rather than arranged.
//! - The clock is `ManualClock`, so a heartbeat interval, a manifest cadence and
//!   an idle-guard window are values a test sets.
//!
//! Every address here is from RFC 5737 or MCAST-TEST-NET, which is the rule this
//! repository checks because it is public.

#![allow(dead_code)]

/// The order-intent feed's canonical intents, shared with the loopback
/// example rather than copied. A test that includes the example's document
/// as well loads the file twice, as two modules of the same values, which is
/// harmless.
#[allow(clippy::duplicate_mod)]
#[path = "../../examples/loopback/intents.rs"]
pub mod canonical;

use std::cell::{Cell, RefCell};
use std::net::Ipv4Addr;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use dz_adapter_core::{
    Adapter, AssetClass, EventSink, InstrumentRef, InstrumentSpec, ListingSink, MarketModel,
    ParseError, Payload, PriceBound, Scalar, SettleType,
};
use dz_edge_core::{Datagram, PortRole, ResetCount};
use dz_edge_mbo::{MarketByOrder, MAGIC_MBO};
use dz_edge_mbp::{MarketByPrice, MAGIC_MBP};
use dz_edge_order_intent::{OrderIntent, MAGIC_ORDER_INTENT};
use dz_edge_perp_stats::{PerpStatsFeed, MAGIC_PERP_STATS};
use dz_edge_tob::{TopOfBook, MAGIC_TOB};
use dz_publisher_egress::{DatagramSink, EgressEndpoint, FailureScope, SinkError, Tee};
use dz_publisher_lowering::SourceId;
use dz_publisher_metrics::{ChannelLabels, PublisherMetrics, PublisherMetricsConfig};
use dz_publisher_refdata::{
    Admits, CycleSchedule, MemoryStore, Registry, RegistryConfig, SelectionPolicy, ShardConfig,
};
use dz_publisher_runtime::{
    DepthPipeline, EmittedFeed, Feed, FeedPipeline, FeedSpec, Feeds, ManualClock, Port, Ports,
    Publisher, ShardFeeds, ShardName,
};

/// The documentation-range source address every endpoint here sends from.
pub const SOURCE: Ipv4Addr = Ipv4Addr::new(203, 0, 113, 7);
/// MCAST-TEST-NET.
pub const GROUP: Ipv4Addr = Ipv4Addr::new(233, 252, 0, 4);
pub const MKTDATA_PORT: u16 = 30001;
pub const REFDATA_PORT: u16 = 30002;
pub const CHANNEL_ID: u8 = 3;
/// The depth feed's own `Channel ID` and ports. Distinct from the top-of-book
/// feed's on every axis, because a publisher emitting both has two channel
/// instances and a test that shared a port between them would be asserting
/// against a configuration `Document::resolve` refuses.
pub const DEPTH_CHANNEL_ID: u8 = 4;
pub const DEPTH_MKTDATA_PORT: u16 = 30011;
pub const DEPTH_REFDATA_PORT: u16 = 30012;
pub const DEPTH_SNAPSHOT_PORT: u16 = 30013;
/// The era the top-of-book harness begins in: not the first, so a test that
/// reads the header sees a value the store could only have got from a previous
/// run.
pub const TOB_ERA: u8 = 2;
/// The depth harness's era, deliberately a different number. The era store is
/// keyed per feed, so a newly enabled feed must not inherit one from a feed that
/// has published for months — and two feeds in one process must not share one.
pub const MBP_ERA: u8 = 5;
/// The market-by-order feed's era, distinct from the other two so a header
/// read off the wrong feed's datagram fails.
pub const MBO_ERA: u8 = 6;
/// The order-intent feed's era, distinct from the other three for the same
/// reason.
pub const INTENT_ERA: u8 = 7;
/// In the assigned production range, which is what `SourceId` admits.
pub const SOURCE_ID: u16 = 41;
/// The order-intent feed's `Channel ID` and ports. The ID is 0, the one
/// channel its specification defines; the ports are its own, so it may sit on
/// a shard beside the top-of-book and depth blocks without a collision.
pub const INTENT_CHANNEL_ID: u8 = 0;
pub const INTENT_MKTDATA_PORT: u16 = 30051;
pub const INTENT_REFDATA_PORT: u16 = 30052;
/// The perp-stats feed's era, distinct from the other four for the same
/// reason.
pub const PERP_STATS_ERA: u8 = 8;
/// The perp-stats feed's `Channel ID` and ports. A perp-stats shard names no
/// other feed, so these only have to differ from the blocks a test refuses it
/// beside.
pub const PERP_STATS_CHANNEL_ID: u8 = 7;
pub const PERP_STATS_MKTDATA_PORT: u16 = 30071;
pub const PERP_STATS_REFDATA_PORT: u16 = 30072;

/// The two shards a two-shard harness carries, named as a venue would name a
/// partition of its instrument set rather than after a `Channel ID`.
///
/// Both are named, and neither is the default token: a shard that spells the
/// default explicitly is refused at load, and two named shards is the shape
/// that makes *the other shard's* assertions possible.
pub const SHARD_A: &str = "alpha";
pub const SHARD_B: &str = "beta";
/// The second shard's `Channel ID`s and ports, distinct from the first's on
/// every axis. Two shards are four channel instances, and a test that shared a
/// port between two of them would be asserting against a configuration
/// `Document::resolve` refuses.
pub const SHARD_B_CHANNEL_ID: u8 = 5;
pub const SHARD_B_MKTDATA_PORT: u16 = 30021;
pub const SHARD_B_REFDATA_PORT: u16 = 30022;
pub const SHARD_B_DEPTH_CHANNEL_ID: u8 = 6;
pub const SHARD_B_DEPTH_MKTDATA_PORT: u16 = 30031;
pub const SHARD_B_DEPTH_REFDATA_PORT: u16 = 30032;
pub const SHARD_B_DEPTH_SNAPSHOT_PORT: u16 = 30033;

/// Two shards publishing two matching engines from one process, each keeping
/// the `Channel ID` 0 it is published on today, as two engines behind one
/// upstream stream are configured.
///
/// Each engine has its own group and five ports of its own: ten distinct
/// destination ports, because a channel instance is keyed `(source IP
/// address, Channel ID, destination port)` and one process sends from one
/// address, so with the ID shared the port is all that keeps two engines'
/// instances apart. Both IDs are in the private range.
pub const ENGINE_A: &str = "engine-a";
pub const ENGINE_B: &str = "engine-b";
pub const ENGINE_A_SOURCE_ID: u16 = 32_768;
pub const ENGINE_B_SOURCE_ID: u16 = 32_769;
pub const ENGINE_CHANNEL_ID: u8 = 0;
pub const ENGINE_B_GROUP: Ipv4Addr = Ipv4Addr::new(233, 252, 0, 5);
pub const ENGINE_A_MKTDATA_PORT: u16 = 30101;
pub const ENGINE_A_REFDATA_PORT: u16 = 30102;
pub const ENGINE_A_DEPTH_MKTDATA_PORT: u16 = 30111;
pub const ENGINE_A_DEPTH_REFDATA_PORT: u16 = 30112;
pub const ENGINE_A_DEPTH_SNAPSHOT_PORT: u16 = 30113;
pub const ENGINE_B_MKTDATA_PORT: u16 = 30201;
pub const ENGINE_B_REFDATA_PORT: u16 = 30202;
pub const ENGINE_B_DEPTH_MKTDATA_PORT: u16 = 30211;
pub const ENGINE_B_DEPTH_REFDATA_PORT: u16 = 30212;
pub const ENGINE_B_DEPTH_SNAPSHOT_PORT: u16 = 30213;

/// The four `[[feed]]` blocks of two engines on `Channel ID` 0, as one
/// document.
#[must_use]
pub fn two_source_id_blocks() -> String {
    two_source_id_block_list().join("\n")
}

/// The four `[[feed]]` blocks of two engines on `Channel ID` 0, in document
/// order: Top-of-Book and Market-by-Price for `engine-a` on 32768, then the
/// same for `engine-b` on 32769.
#[must_use]
pub fn two_source_id_block_list() -> Vec<String> {
    let block = |spec: &str, shard: &str, source_id: u16, group: Ipv4Addr, ports: &[u16]| {
        let mut text = format!(
            "[[feed]]\n\
             spec = \"{spec}\"\n\
             enabled = true\n\
             shard = \"{shard}\"\n\
             channel_id = {ENGINE_CHANNEL_ID}\n\
             source_id = {source_id}\n\
             multicast_group = \"{group}\"\n\
             mktdata_port = {}\n\
             refdata_port = {}\n",
            ports[0], ports[1]
        );
        if let Some(snapshot) = ports.get(2) {
            text.push_str(&format!("snapshot_port = {snapshot}\n"));
        }
        text
    };
    [
        block(
            "top-of-book",
            ENGINE_A,
            ENGINE_A_SOURCE_ID,
            GROUP,
            &[ENGINE_A_MKTDATA_PORT, ENGINE_A_REFDATA_PORT],
        ),
        block(
            "market-by-price",
            ENGINE_A,
            ENGINE_A_SOURCE_ID,
            GROUP,
            &[
                ENGINE_A_DEPTH_MKTDATA_PORT,
                ENGINE_A_DEPTH_REFDATA_PORT,
                ENGINE_A_DEPTH_SNAPSHOT_PORT,
            ],
        ),
        block(
            "top-of-book",
            ENGINE_B,
            ENGINE_B_SOURCE_ID,
            ENGINE_B_GROUP,
            &[ENGINE_B_MKTDATA_PORT, ENGINE_B_REFDATA_PORT],
        ),
        block(
            "market-by-price",
            ENGINE_B,
            ENGINE_B_SOURCE_ID,
            ENGINE_B_GROUP,
            &[
                ENGINE_B_DEPTH_MKTDATA_PORT,
                ENGINE_B_DEPTH_REFDATA_PORT,
                ENGINE_B_DEPTH_SNAPSHOT_PORT,
            ],
        ),
    ]
    .into()
}

/// One count for every recording sink in the process, so the order of
/// datagrams across two port roles can be compared. Tests run in parallel and
/// share it, so only the order within one test means anything.
static SENT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// What a recording sink kept.
#[derive(Clone)]
pub struct Recorder {
    datagrams: Rc<RefCell<Vec<Vec<u8>>>>,
    /// Where each datagram fell in [`SENT`], parallel to `datagrams`.
    sent: Rc<RefCell<Vec<u64>>>,
    /// The feed's own `Magic`, so that decoding here is the comparison a
    /// subscriber makes: a datagram misrouted from another feed in the family
    /// is refusable rather than parseable at the wrong layout.
    magic: u16,
}

impl Recorder {
    #[must_use]
    pub fn new(magic: u16) -> Self {
        Self {
            datagrams: Rc::new(RefCell::new(Vec::new())),
            sent: Rc::new(RefCell::new(Vec::new())),
            magic,
        }
    }

    /// Where each datagram fell among every recording sink's, in order: a
    /// datagram on another port role with a smaller value was sent first.
    #[must_use]
    pub fn sent_order(&self) -> Vec<u64> {
        self.sent.borrow().clone()
    }

    /// Every datagram this recorder was handed, in order.
    #[must_use]
    pub fn datagrams(&self) -> Vec<Vec<u8>> {
        self.datagrams.borrow().clone()
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.datagrams.borrow().len()
    }

    /// Every message in every datagram, as `(type_id, bytes)`, in order.
    ///
    /// Decoded with the codec's own walk and against the feed's own magic, so
    /// what a test asserts is what a subscriber would read rather than what the
    /// runtime believes it wrote.
    #[must_use]
    pub fn messages(&self) -> Vec<(u8, Vec<u8>)> {
        let mut out = Vec::new();
        for datagram in self.datagrams.borrow().iter() {
            let decoded =
                Datagram::decode(datagram, self.magic).expect("the runtime composed a datagram");
            for message in decoded.messages() {
                out.push((message.type_id, message.bytes.to_vec()));
            }
        }
        out
    }

    /// Every message with its header `Flags`, in order.
    ///
    /// The builder owns that field — a caller cannot set the snapshot bit on a
    /// mktdata message by accident — so this is how a test checks that the bit
    /// followed the port role rather than a call site.
    #[must_use]
    pub fn messages_with_flags(&self) -> Vec<(u8, u16, Vec<u8>)> {
        let mut out = Vec::new();
        for datagram in self.datagrams.borrow().iter() {
            let decoded = Datagram::decode(datagram, self.magic).expect("composed");
            for message in decoded.messages() {
                out.push((message.type_id, message.flags, message.bytes.to_vec()));
            }
        }
        out
    }

    /// The type ids of every message, in order.
    #[must_use]
    pub fn type_ids(&self) -> Vec<u8> {
        self.messages().into_iter().map(|(id, _)| id).collect()
    }

    /// The type ids of each datagram's messages, one list per datagram, so a
    /// test can say which messages shared a datagram.
    #[must_use]
    pub fn datagram_type_ids(&self) -> Vec<Vec<u8>> {
        self.datagrams
            .borrow()
            .iter()
            .map(|datagram| {
                Datagram::decode(datagram, self.magic)
                    .expect("composed")
                    .messages()
                    .map(|message| message.type_id)
                    .collect()
            })
            .collect()
    }

    /// The `(sequence_number, reset_count)` of each datagram, in order.
    #[must_use]
    pub fn headers(&self) -> Vec<(u64, u8)> {
        self.datagrams
            .borrow()
            .iter()
            .map(|datagram| {
                let decoded = Datagram::decode(datagram, self.magic).expect("composed");
                (
                    decoded.header().sequence_number,
                    decoded.header().reset_count,
                )
            })
            .collect()
    }
}

/// A [`DatagramSink`] that keeps what it is given, and can be told to refuse.
pub struct RecordingSink {
    name: &'static str,
    scope: FailureScope,
    recorder: Recorder,
    refusing: Rc<Cell<bool>>,
    route_down: Rc<Cell<bool>>,
    would_block: Rc<Cell<bool>>,
}

impl RecordingSink {
    #[must_use]
    pub fn new(name: &'static str, scope: FailureScope, magic: u16) -> Self {
        Self {
            name,
            scope,
            recorder: Recorder::new(magic),
            refusing: Rc::new(Cell::new(false)),
            route_down: Rc::new(Cell::new(false)),
            would_block: Rc::new(Cell::new(false)),
        }
    }

    #[must_use]
    pub fn recorder(&self) -> Recorder {
        self.recorder.clone()
    }

    /// A handle that makes every later send fail non-transiently, which is what
    /// a socket whose route has gone does.
    #[must_use]
    pub fn refusal_switch(&self) -> Rc<Cell<bool>> {
        Rc::clone(&self.refusing)
    }

    /// A handle that makes every later send find the route down, which is what
    /// a socket does while its tunnel interface is gone.
    #[must_use]
    pub fn route_down_switch(&self) -> Rc<Cell<bool>> {
        Rc::clone(&self.route_down)
    }

    /// A handle that makes every later send find the send buffer full, which
    /// the fan-out absorbs with the route up.
    #[must_use]
    pub fn would_block_switch(&self) -> Rc<Cell<bool>> {
        Rc::clone(&self.would_block)
    }
}

impl DatagramSink for RecordingSink {
    fn name(&self) -> &str {
        self.name
    }

    fn send(&mut self, datagram: &[u8]) -> Result<(), SinkError> {
        if self.refusing.get() {
            // Not transient, so the fan-out drops this member rather than
            // retrying it - which is what makes the process-scope failure
            // observable to the consistency guard.
            return Err(SinkError::NotRegistered);
        }
        if self.route_down.get() {
            return Err(SinkError::RouteDown(std::io::Error::from(
                std::io::ErrorKind::NetworkUnreachable,
            )));
        }
        if self.would_block.get() {
            return Err(SinkError::WouldBlock);
        }
        self.recorder.datagrams.borrow_mut().push(datagram.to_vec());
        self.recorder
            .sent
            .borrow_mut()
            .push(SENT.fetch_add(1, std::sync::atomic::Ordering::Relaxed));
        Ok(())
    }

    fn failure_scope(&self) -> FailureScope {
        self.scope
    }
}

/// An event that arrived alone: mapped, then the input drained.
pub trait Arrive {
    fn arrive(&mut self, event: dz_adapter_core::Event<'_>);
}

impl<S: dz_publisher_refdata::StateStore, K: dz_publisher_runtime::Clock + Clone> Arrive
    for Publisher<S, K>
{
    fn arrive(&mut self, event: dz_adapter_core::Event<'_>) {
        dz_adapter_core::EventSink::event(self, event);
        dz_adapter_core::EventSink::drained(self);
    }
}

/// A publisher composed over recorders, and the handles a test drives it with.
pub struct Harness {
    pub publisher: Publisher<MemoryStore, ManualClock>,
    pub clock: ManualClock,
    /// Another writer onto the registry's state directory, holding no claim:
    /// how a test breaks a write after the publisher has started.
    pub store: MemoryStore,
    pub metrics: Arc<PublisherMetrics>,
    /// The top-of-book feed's recorders on the **first** shard, when this
    /// publisher emits it. A one-shard publisher has no other, which is what
    /// every test that reads this is about.
    pub tob: Option<FeedRecorders>,
    /// The market-by-price feed's recorders on the first shard, when this
    /// publisher emits it.
    pub mbp: Option<FeedRecorders>,
    /// The market-by-order feed's recorders on the first shard, when this
    /// publisher emits it.
    pub mbo: Option<FeedRecorders>,
    /// The order-intent feed's recorders on the first shard, when this
    /// publisher emits it.
    pub intent: Option<FeedRecorders>,
    /// The perp-stats feed's recorders on the first shard, when this
    /// publisher emits it.
    pub perp_stats: Option<FeedRecorders>,
    /// Every shard's recorders, in the order the send paths are indexed.
    ///
    /// What a test asserting *and no other shard's* reads: an emptiness across
    /// every sink in the harness is the only form that assertion can take, and
    /// it needs every sink to be reachable from one place.
    pub shards: Vec<ShardRecorders>,
}

/// One shard's recorders: one per specification it carries.
#[derive(Clone)]
pub struct ShardRecorders {
    pub tob: Option<FeedRecorders>,
    pub mbp: Option<FeedRecorders>,
    pub mbo: Option<FeedRecorders>,
    pub intent: Option<FeedRecorders>,
    pub perp_stats: Option<FeedRecorders>,
}

/// What one feed's port roles recorded, and the switches that break them.
#[derive(Clone)]
pub struct FeedRecorders {
    pub mktdata: Recorder,
    pub refdata: Recorder,
    /// Depth feeds only.
    pub snapshot: Option<Recorder>,
    pub mktdata_refusal: Rc<Cell<bool>>,
    /// Makes the mktdata transmitter find its route down, as while the tunnel
    /// interface is gone. Transient, so the publisher must hold on rather than
    /// exit.
    pub mktdata_route_down: Rc<Cell<bool>>,
    /// Makes the mktdata transmitter find its send buffer full. Absorbed by
    /// the fan-out with the route up: the datagram did not leave.
    pub mktdata_would_block: Rc<Cell<bool>>,
    /// What the mktdata role's **reference stream** recorded: the second member
    /// of that fan-out, at `FailureScope::Channel`, as `[adapter.tee]` adds it.
    pub reference: Recorder,
    /// Breaks that reference stream non-transiently, which is what a socket
    /// whose path has become unwritable does. A `Channel`-scope member, so the
    /// publisher must survive it and name it rather than exiting.
    pub reference_refusal: Rc<Cell<bool>>,
    /// The same, on the refdata role.
    pub refdata_reference_refusal: Rc<Cell<bool>>,
    /// The same, on the snapshot role. Depth feeds only.
    pub snapshot_reference_refusal: Option<Rc<Cell<bool>>>,
    /// Breaks the snapshot role's transmitter non-transiently. With its
    /// reference path broken too, the fan-out has no live member left and
    /// the next snapshot datagram is refused. Depth feeds only.
    pub snapshot_refusal: Option<Rc<Cell<bool>>>,
    /// Makes the snapshot role's transmitter find its send buffer full.
    /// Absorbed by the fan-out with the route up: the datagram did not leave.
    /// Depth feeds only.
    pub snapshot_would_block: Option<Rc<Cell<bool>>>,
}

impl Harness {
    /// The recorders of the one feed this publisher emits.
    ///
    /// # Panics
    ///
    /// When it emits two, because then "the feed" is ambiguous and the test
    /// means one of `tob`, `mbp` or `mbo`.
    #[must_use]
    pub fn only(&self) -> &FeedRecorders {
        match (self.tob.as_ref(), self.mbp.as_ref(), self.mbo.as_ref()) {
            (Some(one), None, None) | (None, Some(one), None) | (None, None, Some(one)) => one,
            (None, None, None) => panic!("this publisher emits no feed"),
            _ => panic!("this publisher emits two feeds; name `tob`, `mbp` or `mbo`"),
        }
    }

    #[must_use]
    pub fn mktdata(&self) -> &Recorder {
        &self.only().mktdata
    }

    #[must_use]
    pub fn refdata(&self) -> &Recorder {
        &self.only().refdata
    }

    /// The snapshot port role's recorder.
    ///
    /// # Panics
    ///
    /// When the one feed carries no snapshot port role.
    #[must_use]
    pub fn snapshot(&self) -> &Recorder {
        self.only()
            .snapshot
            .as_ref()
            .expect("this feed carries no snapshot port role")
    }

    #[must_use]
    pub fn mktdata_refusal(&self) -> &Rc<Cell<bool>> {
        &self.only().mktdata_refusal
    }
}

/// The top-of-book `[[feed]]` a harness publishes, with every value stated.
#[must_use]
pub fn feed() -> Feed {
    Feed {
        spec: FeedSpec::TopOfBook,
        shard: ShardName::default_shard(),
        channel_id: CHANNEL_ID,
        source_id: SourceId::new(SOURCE_ID).expect("in the assigned range"),
        group: GROUP,
        mktdata_port: MKTDATA_PORT,
        refdata_port: REFDATA_PORT,
        snapshot_port: None,
        // No snapshot port role, so no rotation to configure.
        snapshot_cycle: None,
        snapshot_rate: None,
        send_buffer_bytes: None,
        heartbeat_interval: Duration::from_secs(1),
        definition_cycle: Duration::from_secs(30),
        manifest_cadence: Duration::from_secs(1),
        idle_guard: Duration::from_secs(60),
    }
}

/// The market-by-price `[[feed]]`, which carries a snapshot port role.
#[must_use]
pub fn depth_feed() -> Feed {
    Feed {
        spec: FeedSpec::MarketByPrice,
        shard: ShardName::default_shard(),
        channel_id: DEPTH_CHANNEL_ID,
        source_id: SourceId::new(SOURCE_ID).expect("in the assigned range"),
        group: GROUP,
        mktdata_port: DEPTH_MKTDATA_PORT,
        refdata_port: DEPTH_REFDATA_PORT,
        // Required for a depth feed, and refused for one that carries no
        // snapshot port role. See `StartupError::SnapshotPortRequired`.
        snapshot_port: Some(DEPTH_SNAPSHOT_PORT),
        // No rotation unless a test asks for one: every existing assertion
        // about this feed is about what one pulled snapshot looks like, and a
        // cycle running underneath them would put datagrams on the snapshot
        // port that no test sent. `depth_feed_with_rotation` is the opt-in.
        snapshot_cycle: None,
        // The default rate, 800 datagrams a second: every snapshot a test
        // here pulls is small enough to leave in the call that captured it.
        snapshot_rate: None,
        send_buffer_bytes: None,
        heartbeat_interval: Duration::from_secs(1),
        definition_cycle: Duration::from_secs(30),
        manifest_cadence: Duration::from_secs(1),
        idle_guard: Duration::from_secs(60),
    }
}

/// The market-by-price `[[feed]]` with a snapshot rotation configured.
///
/// `cycle` is one full pass over the published set; the per-instrument tick is
/// derived from it and the instrument count.
#[must_use]
pub fn depth_feed_with_rotation(cycle: Duration) -> Feed {
    Feed {
        snapshot_cycle: Some(cycle),
        ..depth_feed()
    }
}

/// The market-by-order `[[feed]]`, on the depth block's `Channel ID` and
/// ports: a shard carries one depth feed, so the two never meet in one
/// harness.
#[must_use]
pub fn order_feed() -> Feed {
    Feed {
        spec: FeedSpec::MarketByOrder,
        ..depth_feed()
    }
}

/// The order-intent `[[feed]]`: `Channel ID` 0, its own two ports, no
/// snapshot port role, on the default shard under the harness's `Source ID`,
/// so it composes alone or beside the other blocks.
#[must_use]
pub fn order_intent_feed() -> Feed {
    Feed {
        spec: FeedSpec::OrderIntent,
        channel_id: INTENT_CHANNEL_ID,
        mktdata_port: INTENT_MKTDATA_PORT,
        refdata_port: INTENT_REFDATA_PORT,
        ..feed()
    }
}

/// The perp-stats `[[feed]]`: its own `Channel ID` and two ports, no snapshot
/// port role, on the default shard under the harness's `Source ID`. It
/// composes alone: a perp-stats shard names no other feed.
#[must_use]
pub fn perp_stats_feed() -> Feed {
    Feed {
        spec: FeedSpec::PerpStats,
        channel_id: PERP_STATS_CHANNEL_ID,
        mktdata_port: PERP_STATS_MKTDATA_PORT,
        refdata_port: PERP_STATS_REFDATA_PORT,
        ..feed()
    }
}

/// The market-by-order `[[feed]]` with a snapshot rotation configured.
#[must_use]
pub fn order_feed_with_rotation(cycle: Duration) -> Feed {
    Feed {
        snapshot_cycle: Some(cycle),
        ..order_feed()
    }
}

/// Top-of-book and market-by-order from one adapter on one shard.
#[must_use]
pub fn harness_with_orders() -> Harness {
    harness_inner(&[feed(), order_feed()], false, 0)
}

/// Two shards: top-of-book and market-by-price on the first, top-of-book
/// and market-by-order on the second.
///
/// No document resolves this, because every shard carries the same
/// specifications. It is stated as structs because what it is for is the
/// channel-wide rules, which hold whichever depth feed a shard carries.
#[must_use]
pub fn harness_mixed_depth() -> Harness {
    let mut feeds = two_shard_feeds();
    feeds[3].spec = FeedSpec::MarketByOrder;
    harness_inner(&feeds, false, 0)
}

/// A publisher composed from the stated blocks, as a document would state
/// them: shards in first-appearance order, one depth feed per shard.
#[must_use]
pub fn harness_of(feeds: &[Feed]) -> Harness {
    harness_inner(feeds, false, 0)
}

/// The same as [`harness_of`], in the era a process begins after `restarts`
/// restarts: every feed's `Reset Count` is its first era's plus `restarts`.
///
/// What the supervisor's restart does. `EraStore::begin_era` bumps every port
/// of every feed together, and the process builds its lowerings, pipelines
/// and batch counters again from nothing, which building a second harness
/// does too. A test that records a run of each into one capture holds what a
/// subscriber sees across a restart.
#[must_use]
pub fn harness_restarted(feeds: &[Feed], restarts: u8) -> Harness {
    harness_inner(feeds, false, restarts)
}

/// A publisher emitting the stated feed and nothing else.
#[must_use]
pub fn harness(feed: Feed) -> Harness {
    harness_inner(&[feed], false, 0)
}

/// A publisher emitting **both** feeds from one process.
///
/// Which is what `[[feed]]` being an array is for, and where the wire's
/// cross-specification obligation on `0x04` becomes assertable: one execution,
/// two feeds, and the same bytes on both.
#[must_use]
pub fn harness_both() -> Harness {
    harness_inner(&[feed(), depth_feed()], false, 0)
}

/// The same, with a snapshot rotation on the depth block.
///
/// The opt-in [`depth_feed`] documents: a cycle running underneath the
/// assertions about one pulled snapshot would put datagrams on the snapshot
/// port that no test sent. What it is for here is the opposite — a test that
/// wants every kind of traffic this publisher paces itself, on both channels.
#[must_use]
pub fn harness_both_with_rotation(cycle: Duration) -> Harness {
    harness_inner(&[feed(), depth_feed_with_rotation(cycle)], false, 0)
}

/// Both feeds on **one** `Channel ID`, the top-of-book block's, with a snapshot
/// rotation on the depth block: a shard's two feeds sharing an ID, told apart
/// on the wire by their destination ports alone.
#[must_use]
pub fn harness_both_on_one_channel_with_rotation(cycle: Duration) -> Harness {
    let depth = Feed {
        channel_id: CHANNEL_ID,
        ..depth_feed_with_rotation(cycle)
    };
    harness_inner(&[feed(), depth], false, 0)
}

/// The four `[[feed]]` blocks of a publisher carrying two shards of both
/// specifications: four channel instances over one published set.
///
/// Every block names a shard, and neither names the default one. The first
/// shard keeps the one-shard harness's `Channel ID`s and ports so that a value
/// a test transcribed by hand still reads the same; the second's are distinct
/// on every axis.
#[must_use]
pub fn two_shard_feeds() -> Vec<Feed> {
    let shard_a = ShardName::new(SHARD_A).expect("one lowercase path component");
    let shard_b = ShardName::new(SHARD_B).expect("one lowercase path component");
    vec![
        Feed {
            shard: shard_a.clone(),
            ..feed()
        },
        Feed {
            shard: shard_a,
            ..depth_feed()
        },
        Feed {
            shard: shard_b.clone(),
            channel_id: SHARD_B_CHANNEL_ID,
            mktdata_port: SHARD_B_MKTDATA_PORT,
            refdata_port: SHARD_B_REFDATA_PORT,
            ..feed()
        },
        Feed {
            shard: shard_b,
            channel_id: SHARD_B_DEPTH_CHANNEL_ID,
            mktdata_port: SHARD_B_DEPTH_MKTDATA_PORT,
            refdata_port: SHARD_B_DEPTH_REFDATA_PORT,
            snapshot_port: Some(SHARD_B_DEPTH_SNAPSHOT_PORT),
            ..depth_feed()
        },
    ]
}

/// A publisher carrying two shards of both specifications.
///
/// The blocks are stated as a slice rather than resolved from a document,
/// because a document naming two blocks of one specification is still refused
/// at load — that gate is the last change of this sequence, not the first, and
/// what it gates is exactly the routing these tests are about.
#[must_use]
pub fn harness_two_shards() -> Harness {
    harness_inner(&two_shard_feeds(), false, 0)
}

/// The same, with a snapshot rotation on each shard's depth block.
#[must_use]
pub fn harness_two_shards_with_rotation(cycle: Duration) -> Harness {
    let configured: Vec<Feed> = two_shard_feeds()
        .into_iter()
        .map(|feed| match feed.spec {
            FeedSpec::MarketByPrice => Feed {
                snapshot_cycle: Some(cycle),
                ..feed
            },
            FeedSpec::TopOfBook
            | FeedSpec::MarketByOrder
            | FeedSpec::OrderIntent
            | FeedSpec::PerpStats => feed,
        })
        .collect();
    harness_inner(&configured, false, 0)
}

/// The four blocks of [`two_source_id_blocks`], as structs: two engines, each
/// with Top-of-Book and Market-by-Price on `Channel ID` 0, `engine-a` on 32768
/// and `engine-b` on 32769, on two groups and ten distinct ports.
#[must_use]
pub fn two_source_id_feeds() -> Vec<Feed> {
    let engine_a = ShardName::new(ENGINE_A).expect("one lowercase path component");
    let engine_b = ShardName::new(ENGINE_B).expect("one lowercase path component");
    let a = SourceId::new(ENGINE_A_SOURCE_ID).expect("in the private range");
    let b = SourceId::new(ENGINE_B_SOURCE_ID).expect("in the private range");
    vec![
        Feed {
            shard: engine_a.clone(),
            channel_id: ENGINE_CHANNEL_ID,
            source_id: a,
            mktdata_port: ENGINE_A_MKTDATA_PORT,
            refdata_port: ENGINE_A_REFDATA_PORT,
            ..feed()
        },
        Feed {
            shard: engine_a,
            channel_id: ENGINE_CHANNEL_ID,
            source_id: a,
            mktdata_port: ENGINE_A_DEPTH_MKTDATA_PORT,
            refdata_port: ENGINE_A_DEPTH_REFDATA_PORT,
            snapshot_port: Some(ENGINE_A_DEPTH_SNAPSHOT_PORT),
            ..depth_feed()
        },
        Feed {
            shard: engine_b.clone(),
            channel_id: ENGINE_CHANNEL_ID,
            source_id: b,
            group: ENGINE_B_GROUP,
            mktdata_port: ENGINE_B_MKTDATA_PORT,
            refdata_port: ENGINE_B_REFDATA_PORT,
            ..feed()
        },
        Feed {
            shard: engine_b,
            channel_id: ENGINE_CHANNEL_ID,
            source_id: b,
            group: ENGINE_B_GROUP,
            mktdata_port: ENGINE_B_DEPTH_MKTDATA_PORT,
            refdata_port: ENGINE_B_DEPTH_REFDATA_PORT,
            snapshot_port: Some(ENGINE_B_DEPTH_SNAPSHOT_PORT),
            ..depth_feed()
        },
    ]
}

/// A publisher carrying two matching engines on `Channel ID` 0.
#[must_use]
pub fn harness_two_source_ids() -> Harness {
    harness_inner(&two_source_id_feeds(), false, 0)
}

/// The same as [`harness`], over a state directory whose writes fail.
///
/// Stated rather than arranged: a full or read-only directory is a behaviour a
/// real filesystem produces only if a test can build a broken one, and building
/// one costs privileges a suite should not need.
#[must_use]
pub fn harness_with_broken_writes(feed: Feed) -> Harness {
    harness_inner(&[feed], true, 0)
}

/// The same as [`harness`], with the registry under `id_allocation` and
/// `identity`, as `[refdata]` states them.
#[must_use]
pub fn harness_with_allocation(
    feed: Feed,
    id_allocation: dz_publisher_refdata::IdAllocation,
    identity: dz_publisher_refdata::Identity,
) -> Harness {
    harness_inner_with(&[feed], false, id_allocation, identity)
}

/// Build one feed's three fan-outs over recorders.
///
/// **Two members per fan-out, which is the shape a publisher with
/// `[adapter.tee]` runs**: the transmitter, at `FailureScope::Process`, and the
/// reference stream, at `FailureScope::Channel`. The second one costs nothing
/// when it is healthy and it is what makes the two scopes distinguishable in a
/// test: one of them ends the process and the other must never be able to.
/// Recording send paths for one feed, and the recorders that read them back.
///
/// Public because `composition.rs` builds a `PortOpener` out of it: the real
/// composition has to be handed ports that are not sockets, and inventing a
/// second way to build them would be a second thing to keep in step.
pub fn ports(feed: &Feed, metrics: &Arc<PublisherMetrics>, magic: u16) -> (Ports, FeedRecorders) {
    let open = |name: &'static str, reference_name: &'static str, role: PortRole, port: u16| {
        let sink = RecordingSink::new(name, FailureScope::Process, magic);
        let recorder = sink.recorder();
        let refusal = sink.refusal_switch();
        let route_down = sink.route_down_switch();
        let would_block = sink.would_block_switch();
        let reference = RecordingSink::new(reference_name, FailureScope::Channel, magic);
        let reference_recorder = reference.recorder();
        let reference_refusal = reference.refusal_switch();
        let mut tee = Tee::new(feed.spec.as_str(), role, Arc::clone(metrics));
        tee.add(Box::new(sink));
        tee.add(Box::new(reference));
        (
            Port {
                endpoint: EgressEndpoint::new(role, SOURCE, port),
                sink: tee,
            },
            (recorder, refusal, route_down, would_block),
            (reference_recorder, reference_refusal),
        )
    };

    let (
        mktdata,
        (mktdata_recorder, mktdata_refusal, mktdata_route_down, mktdata_would_block),
        (reference_recorder, reference_refusal),
    ) = open(
        "mktdata",
        "mktdata-reference",
        PortRole::Mktdata,
        feed.mktdata_port,
    );
    let (refdata, (refdata_recorder, _, _, _), (_, refdata_reference_refusal)) = open(
        "refdata",
        "refdata-reference",
        PortRole::Refdata,
        feed.refdata_port,
    );
    let snapshot = feed
        .snapshot_port
        .map(|port| open("snapshot", "snapshot-reference", PortRole::Snapshot, port));
    let snapshot_recorder = snapshot
        .as_ref()
        .map(|(_, (recorder, _, _, _), _)| recorder.clone());
    let snapshot_reference_refusal = snapshot
        .as_ref()
        .map(|(_, _, (_, refusal))| Rc::clone(refusal));
    let snapshot_refusal = snapshot
        .as_ref()
        .map(|(_, (_, refusal, _, _), _)| Rc::clone(refusal));
    let snapshot_would_block = snapshot
        .as_ref()
        .map(|(_, (_, _, _, would_block), _)| Rc::clone(would_block));

    (
        Ports {
            mktdata,
            refdata,
            snapshot: snapshot.map(|(port, _, _)| port),
        },
        FeedRecorders {
            mktdata: mktdata_recorder,
            refdata: refdata_recorder,
            snapshot: snapshot_recorder,
            mktdata_refusal,
            mktdata_route_down,
            mktdata_would_block,
            reference: reference_recorder,
            reference_refusal,
            refdata_reference_refusal,
            snapshot_reference_refusal,
            snapshot_refusal,
            snapshot_would_block,
        },
    )
}

/// Compose one feed's send path over recorders.
fn pipeline<F: EmittedFeed>(
    feed: &Feed,
    metrics: &Arc<PublisherMetrics>,
    era: u8,
    magic: u16,
) -> (FeedPipeline<F>, FeedRecorders) {
    let (ports, recorders) = ports(feed, metrics, magic);
    (
        FeedPipeline::new(feed, Arc::clone(metrics), ResetCount(era), ports),
        recorders,
    )
}

/// A built send path and its recorders, taken apart: the pipeline goes into the
/// shard's [`ShardFeeds`] and the recorders stay with the harness.
fn split<F: EmittedFeed>(
    built: Option<(FeedPipeline<F>, FeedRecorders)>,
) -> (Option<FeedPipeline<F>>, Option<FeedRecorders>) {
    match built {
        Some((pipeline, recorders)) => (Some(pipeline), Some(recorders)),
        None => (None, None),
    }
}

fn harness_inner(configured: &[Feed], break_writes: bool, restarts: u8) -> Harness {
    harness_selecting_inner(
        configured,
        break_writes,
        restarts,
        dz_publisher_refdata::IdAllocation::Sequential,
        dz_publisher_refdata::Identity::Symbol,
        SelectionPolicy::new(8, 16, 8).expect("a coherent policy"),
    )
}

fn harness_inner_with(
    configured: &[Feed],
    break_writes: bool,
    id_allocation: dz_publisher_refdata::IdAllocation,
    recalled_by: dz_publisher_refdata::Identity,
) -> Harness {
    harness_selecting_inner(
        configured,
        break_writes,
        0,
        id_allocation,
        recalled_by,
        SelectionPolicy::new(8, 16, 8).expect("a coherent policy"),
    )
}

/// A publisher composed from the stated blocks, publishing up to
/// `max_published` instruments rather than the sixteen every other harness
/// caps at: a test sized like a production published set, such as the tens
/// of thousands a snapshot budget is for.
#[must_use]
pub fn harness_publishing(feeds: &[Feed], max_published: usize) -> Harness {
    harness_selecting_inner(
        feeds,
        false,
        0,
        dz_publisher_refdata::IdAllocation::Sequential,
        dz_publisher_refdata::Identity::Symbol,
        SelectionPolicy::new(max_published, max_published, max_published - 1)
            .expect("a coherent policy"),
    )
}

fn harness_selecting_inner(
    configured: &[Feed],
    break_writes: bool,
    restarts: u8,
    id_allocation: dz_publisher_refdata::IdAllocation,
    recalled_by: dz_publisher_refdata::Identity,
    selection: SelectionPolicy,
) -> Harness {
    harness_built(
        configured,
        break_writes,
        restarts,
        id_allocation,
        recalled_by,
        selection,
        None,
    )
}

/// A publisher composed through the runtime's own `compose_feeds`, over
/// recording ports, with its eras from `eras`: what a process does at
/// startup, so a second one built over the same store is a restart.
///
/// The harness's other builders state each feed's era; this one takes what
/// the store says, which is the thing a restart test is about.
#[must_use]
pub fn harness_composed(feeds: &[Feed], eras: &dz_publisher_egress::EraStore) -> Harness {
    harness_built(
        feeds,
        false,
        0,
        dz_publisher_refdata::IdAllocation::Sequential,
        dz_publisher_refdata::Identity::Symbol,
        SelectionPolicy::new(8, 16, 8).expect("a coherent policy"),
        Some(eras),
    )
}

/// A port opener that opens no socket and keeps each feed's recorders, in the
/// order the composition asked for them.
struct RecordingOpener {
    metrics: Arc<PublisherMetrics>,
    opened: RefCell<Vec<(Feed, FeedRecorders)>>,
}

impl dz_publisher_runtime::PortOpener for RecordingOpener {
    fn open(&self, feed: &Feed) -> Result<Ports, dz_publisher_runtime::StartupError> {
        let magic = match feed.spec {
            FeedSpec::TopOfBook => MAGIC_TOB,
            FeedSpec::MarketByPrice => MAGIC_MBP,
            FeedSpec::MarketByOrder => MAGIC_MBO,
            FeedSpec::OrderIntent => MAGIC_ORDER_INTENT,
            FeedSpec::PerpStats => MAGIC_PERP_STATS,
        };
        let (opened, recorders) = ports(feed, &self.metrics, magic);
        self.opened.borrow_mut().push((feed.clone(), recorders));
        Ok(opened)
    }
}

fn harness_built(
    configured: &[Feed],
    break_writes: bool,
    restarts: u8,
    id_allocation: dz_publisher_refdata::IdAllocation,
    recalled_by: dz_publisher_refdata::Identity,
    selection: SelectionPolicy,
    eras: Option<&dz_publisher_egress::EraStore>,
) -> Harness {
    let clock = ManualClock::at_unix_ns(1_700_000_000_000_000_000);
    let identity = configured.first().expect("at least one feed");

    let mut port_roles: Vec<PortRole> = Vec::new();
    for feed in configured {
        for role in feed.spec.port_roles() {
            if !port_roles.contains(role) {
                port_roles.push(*role);
            }
        }
    }
    let channels: Vec<ChannelLabels<'_>> = configured
        .iter()
        .map(|feed| ChannelLabels {
            source_id: feed.source_id.get(),
            feed: feed.spec.as_str(),
            channel_id: feed.channel_id,
            shard: feed.shard.as_str(),
        })
        .collect();

    // Every distinct `Source ID` the blocks state, in document order, as
    // `Config::source_ids` answers.
    let mut source_ids: Vec<u16> = Vec::new();
    for feed in configured {
        if !source_ids.contains(&feed.source_id.get()) {
            source_ids.push(feed.source_id.get());
        }
    }

    let metrics = Arc::new(PublisherMetrics::new(&PublisherMetricsConfig {
        venue: "a-venue",
        source_ids: &source_ids,
        port_roles: &port_roles,
        connections: &["upstream"],
        channels: &channels,
        ingress_message_types: &["quote", "trade", "level"],
    }));

    // Shard-outer and block-inner, in first-appearance order, because that
    // order is the index the routing resolves against. A shard's two
    // specifications go into one `ShardFeeds`, so a slice that interleaves them
    // cannot land them under two different shards.
    let mut shards: Vec<ShardName> = Vec::new();
    for feed in configured {
        if !shards.contains(&feed.shard) {
            shards.push(feed.shard.clone());
        }
    }

    let mut feeds = Feeds::default();
    let mut recorded: Vec<ShardRecorders> = Vec::new();
    if let Some(eras) = eras {
        let opener = RecordingOpener {
            metrics: Arc::clone(&metrics),
            opened: RefCell::new(Vec::new()),
        };
        feeds = dz_publisher_runtime::compose_feeds(&shards, configured, eras, &metrics, &opener)
            .expect("the stated blocks compose");
        let opened = opener.opened.into_inner();
        for shard in &shards {
            let of = |spec: FeedSpec| {
                opened
                    .iter()
                    .find(|(feed, _)| &feed.shard == shard && feed.spec == spec)
                    .map(|(_, recorders)| recorders.clone())
            };
            recorded.push(ShardRecorders {
                tob: of(FeedSpec::TopOfBook),
                mbp: of(FeedSpec::MarketByPrice),
                mbo: of(FeedSpec::MarketByOrder),
                intent: of(FeedSpec::OrderIntent),
                perp_stats: of(FeedSpec::PerpStats),
            });
        }
    }
    for shard in shards.iter().filter(|_| eras.is_none()) {
        let mut top_of_book = None;
        let mut market_by_price = None;
        let mut market_by_order = None;
        let mut order_intent = None;
        let mut perp_stats = None;
        for feed in configured.iter().filter(|feed| &feed.shard == shard) {
            match feed.spec {
                FeedSpec::TopOfBook => {
                    top_of_book = Some(pipeline::<TopOfBook>(
                        feed,
                        &metrics,
                        TOB_ERA + restarts,
                        MAGIC_TOB,
                    ));
                }
                FeedSpec::MarketByPrice => {
                    market_by_price = Some(pipeline::<MarketByPrice>(
                        feed,
                        &metrics,
                        MBP_ERA + restarts,
                        MAGIC_MBP,
                    ));
                }
                FeedSpec::MarketByOrder => {
                    market_by_order = Some(pipeline::<MarketByOrder>(
                        feed,
                        &metrics,
                        MBO_ERA + restarts,
                        MAGIC_MBO,
                    ));
                }
                FeedSpec::OrderIntent => {
                    order_intent = Some(pipeline::<OrderIntent>(
                        feed,
                        &metrics,
                        INTENT_ERA + restarts,
                        MAGIC_ORDER_INTENT,
                    ));
                }
                FeedSpec::PerpStats => {
                    perp_stats = Some(pipeline::<PerpStatsFeed>(
                        feed,
                        &metrics,
                        PERP_STATS_ERA + restarts,
                        MAGIC_PERP_STATS,
                    ));
                }
            }
        }
        let (top_of_book, tob) = split(top_of_book);
        let (market_by_price, mbp) = split(market_by_price);
        let (market_by_order, mbo) = split(market_by_order);
        let (order_intent, intent) = split(order_intent);
        let (perp_stats, perp_stats_recorders) = split(perp_stats);
        // One depth feed per shard, as the load refuses otherwise.
        let depth = match (market_by_price, market_by_order) {
            (Some(pipeline), None) => Some(DepthPipeline::MarketByPrice(pipeline)),
            (None, Some(pipeline)) => Some(DepthPipeline::MarketByOrder(pipeline)),
            (None, None) => None,
            (Some(_), Some(_)) => panic!("a shard carries at most one depth feed"),
        };
        feeds
            .push(
                ShardFeeds::new(top_of_book, depth, order_intent, perp_stats)
                    .expect("a shard in the list has at least one block"),
            )
            .expect("the stated blocks compose");
        recorded.push(ShardRecorders {
            tob,
            mbp,
            mbo,
            intent,
            perp_stats: perp_stats_recorders,
        });
    }

    let store = MemoryStore::new();
    if break_writes {
        store.break_writes("the state directory is read-only");
    }
    let registry = Registry::open(
        RegistryConfig {
            // In the same order the send paths were pushed in, because the
            // index this registry answers with is the index those vectors are
            // read at. Each shard's `Channel ID` is its first block's: the
            // builder stamps the header's copy per datagram, so this one is
            // only what a manifest composed without a builder would state. Its
            // `Source ID` is its first block's, which every block of it states.
            shards: shards
                .iter()
                .map(|shard| {
                    let first = configured
                        .iter()
                        .find(|feed| &feed.shard == shard)
                        .expect("a shard came from a feed");
                    ShardConfig {
                        name: shard.as_str().to_owned(),
                        channel_id: first.channel_id,
                        source_id: first.source_id,
                        // As `shard_configs` states it: perpetuals only on a
                        // perp-stats shard, every class elsewhere.
                        admits: if first.spec == FeedSpec::PerpStats {
                            Admits::Only(AssetClass::PerpetualFuture)
                        } else {
                            Admits::Any
                        },
                    }
                })
                .collect(),
            selection,
            schedule: CycleSchedule::new(identity.definition_cycle, 1232, 1),
            forget_delisted_after: None,
            id_allocation,
            identity: recalled_by,
            venue_keys: dz_publisher_refdata::VenueKeys::Symbol,
        },
        store.clone(),
        clock.clone(),
    )
    .expect("an empty memory store is a cold start");

    let publisher = Publisher::new(
        Arc::clone(&metrics),
        registry,
        clock.clone(),
        feeds,
        identity.idle_guard,
    );

    let (tob, mbp, mbo, intent, perp_stats) = {
        let first = recorded.first().expect("at least one shard");
        (
            first.tob.clone(),
            first.mbp.clone(),
            first.mbo.clone(),
            first.intent.clone(),
            first.perp_stats.clone(),
        )
    };
    Harness {
        publisher,
        clock,
        store,
        metrics,
        tob,
        mbp,
        mbo,
        intent,
        perp_stats,
        shards: recorded,
    }
}

/// One instrument, stated in full, so a test's expected bytes can be
/// transcribed from it.
#[must_use]
pub fn spec(symbol: &str) -> InstrumentSpec<'_> {
    InstrumentSpec {
        symbol,
        venue_key: None,
        leg1: None,
        leg2: None,
        asset_class: AssetClass::CryptoSpot,
        // Two decimal places for price and three for quantity, so a test can
        // transcribe the scaled integers by hand and a transposition of the two
        // exponents would fail.
        price_exponent: -2,
        qty_exponent: -3,
        market_model: MarketModel::Clob,
        tick_size: Scalar::text("0.01"),
        lot_size: Scalar::text("0.001"),
        contract_value: None,
        quoted_per_contract: None,
        expiry_ns: None,
        settle_type: SettleType::NotApplicable,
        price_bound: PriceBound::NonNegative,
    }
}

/// An adapter that offers the symbols it was built with and emits whatever a
/// test hands it.
///
/// It parses no payloads, because nothing in this crate's tests is about a
/// venue's mapping: the mapping is `dz-adapter-core`'s boundary and
/// `dz-publisher-lowering`'s tests. What is exercised here is what happens to an
/// event *after* the boundary.
pub struct FakeAdapter {
    symbols: Vec<String>,
    /// Which shard each symbol is offered on, parallel to `symbols`.
    ///
    /// `None` offers through [`ListingSink::list`], which is the defaulted
    /// method a venue that never names a shard calls — and keeping that path
    /// exercised is the point of the default, because such a venue must go on
    /// compiling and running unchanged.
    shards: Vec<Option<String>>,
    handles: Vec<InstrumentRef>,
    declined: usize,
    withdrawing: Vec<InstrumentRef>,
    /// The book this adapter writes when the runtime pulls a snapshot: one
    /// entry per resting level, outward from the top of each side, in the
    /// venue's own decimal text.
    book: Vec<(dz_adapter_core::Side, String, String)>,
    /// What this adapter says about its own depth when it is asked for a
    /// snapshot. `Complete` by default because the fake writes its whole book;
    /// `with_depth_bound` states a bound instead.
    depth: dz_adapter_core::DepthBound,
    /// The resting orders this adapter writes when the runtime pulls an order
    /// snapshot, as `(order_id, side, px, qty)`. `None` refuses as a book that
    /// has not bootstrapped; `Some` of nothing is an empty book.
    orders: Option<Vec<(u64, dz_adapter_core::Side, String, String)>>,
    /// The symbols whose order snapshot holds only the first of `orders`, and
    /// the handles the runtime admitted them under.
    single_order: Vec<String>,
    single_order_handles: Vec<InstrumentRef>,
    /// The symbols whose snapshot is always refused as not ready, and the
    /// handles the runtime admitted them under.
    not_ready: Vec<String>,
    not_ready_handles: Vec<InstrumentRef>,
    /// Books the order events a test emits move, read in place of `orders`
    /// when set. See [`OrderBooks`].
    live: Option<OrderBooks>,
}

impl FakeAdapter {
    #[must_use]
    pub fn new(symbols: &[&str]) -> Self {
        Self {
            symbols: symbols.iter().map(|s| (*s).to_owned()).collect(),
            shards: symbols.iter().map(|_| None).collect(),
            handles: Vec::new(),
            declined: 0,
            withdrawing: Vec::new(),
            book: Vec::new(),
            depth: dz_adapter_core::DepthBound::Complete,
            orders: None,
            single_order: Vec::new(),
            single_order_handles: Vec::new(),
            not_ready: Vec::new(),
            not_ready_handles: Vec::new(),
            live: None,
        }
    }

    /// An adapter that names a shard for every symbol it offers.
    ///
    /// Stated as `(symbol, shard)` because that pairing is the whole of what a
    /// venue decides here: it says which partition of its instrument set an
    /// instrument belongs to and nothing about which channel carries it.
    #[must_use]
    pub fn on_shards(listings: &[(&str, &str)]) -> Self {
        Self {
            symbols: listings
                .iter()
                .map(|(symbol, _)| (*symbol).to_owned())
                .collect(),
            shards: listings
                .iter()
                .map(|(_, shard)| Some((*shard).to_owned()))
                .collect(),
            ..Self::new(&[])
        }
    }

    /// Give this adapter a book, so the runtime has something to pull.
    #[must_use]
    pub fn with_book(mut self, levels: &[(dz_adapter_core::Side, &str, &str)]) -> Self {
        self.book = levels
            .iter()
            .map(|(side, px, qty)| (*side, (*px).to_owned(), (*qty).to_owned()))
            .collect();
        self
    }

    /// Give this adapter resting orders, so the runtime has an order book to
    /// pull.
    #[must_use]
    pub fn with_orders(mut self, orders: &[(u64, dz_adapter_core::Side, &str, &str)]) -> Self {
        self.orders = Some(
            orders
                .iter()
                .map(|(order_id, side, px, qty)| {
                    (*order_id, *side, (*px).to_owned(), (*qty).to_owned())
                })
                .collect(),
        );
        self
    }

    /// Give these symbols a book of only the first resting order, so one
    /// channel can carry a small book beside a deep one.
    #[must_use]
    pub fn with_one_order_for(mut self, symbols: &[&str]) -> Self {
        self.single_order = symbols.iter().map(|s| (*s).to_owned()).collect();
        self
    }

    /// Refuse every snapshot of these symbols as a book that has not
    /// bootstrapped, so a channel can carry dormant books beside live ones.
    #[must_use]
    pub fn with_never_ready(mut self, symbols: &[&str]) -> Self {
        self.not_ready = symbols.iter().map(|s| (*s).to_owned()).collect();
        self
    }

    /// Answer order snapshots from books the test moves as it emits order
    /// events, so each snapshot holds what the events before it built.
    ///
    /// Every instrument this adapter offers bootstraps empty: a snapshot of
    /// one with no order yet is an empty group, not a refusal.
    #[must_use]
    pub fn with_order_books(mut self, books: &OrderBooks) -> Self {
        self.live = Some(books.clone());
        self
    }

    /// Report a bounded book rather than a complete one.
    ///
    /// The two are different statements on the wire and only the adapter can
    /// make either, which is what returning the bound from
    /// `Adapter::snapshot` is for.
    #[must_use]
    pub fn with_depth_bound(mut self, levels: u32) -> Self {
        self.depth =
            dz_adapter_core::DepthBound::levels(levels).expect("a bound of zero is `Complete`");
        self
    }

    /// Withdraw a handle on the next poll, which is how a venue says an
    /// instrument has reached the end of its life.
    pub fn withdraw(&mut self, handle: InstrumentRef) {
        self.withdrawing.push(handle);
    }

    /// The handles the runtime admitted, in offer order.
    #[must_use]
    pub fn handles(&self) -> &[InstrumentRef] {
        &self.handles
    }

    /// How many offers the selection policy declined.
    #[must_use]
    pub const fn declined(&self) -> usize {
        self.declined
    }
}

impl Adapter for FakeAdapter {
    fn message_types(&self) -> &[&'static str] {
        &["quote", "trade"]
    }

    fn poll_listings(&mut self, out: &mut dyn ListingSink) {
        for handle in self.withdrawing.drain(..) {
            out.delist(handle);
        }
        self.handles.clear();
        self.single_order_handles.clear();
        self.not_ready_handles.clear();
        self.declined = 0;
        for (symbol, shard) in self.symbols.iter().zip(&self.shards) {
            let admitted = match shard {
                Some(shard) => out.list_on(shard, &spec(symbol)),
                None => out.list(&spec(symbol)),
            };
            match admitted {
                Some(handle) => {
                    if self.single_order.contains(symbol) {
                        self.single_order_handles.push(handle);
                    }
                    if self.not_ready.contains(symbol) {
                        self.not_ready_handles.push(handle);
                    }
                    self.handles.push(handle);
                }
                None => self.declined += 1,
            }
        }
    }

    /// Nothing, unless this adapter keeps order books: then each line of the
    /// payload is one statement of [`OrderBooks::apply`], timed at the
    /// payload's receive stamp.
    fn on_payload(
        &mut self,
        payload: &Payload<'_>,
        out: &mut dyn EventSink,
    ) -> Result<(), ParseError> {
        let Some(books) = &self.live else {
            return Ok(());
        };
        let text = std::str::from_utf8(payload.bytes)
            .map_err(|_| ParseError::malformed("the payload is not text"))?;
        for line in text.lines() {
            books.apply(line, &self.symbols, &self.handles, payload.recv_ts_ns, out)?;
        }
        Ok(())
    }

    fn snapshot(
        &self,
        instrument: InstrumentRef,
        out: &mut dyn dz_adapter_core::SnapshotSink,
    ) -> Result<dz_adapter_core::DepthBound, dz_adapter_core::AdapterError> {
        if self.book.is_empty() || self.not_ready_handles.contains(&instrument) {
            // The runtime skips this instrument's slot and comes back, which is
            // the difference between one dormant instrument and a restart loop.
            return Err(dz_adapter_core::AdapterError::NotReady {
                detail: "the book has not bootstrapped",
            });
        }
        for (side, px, qty) in &self.book {
            out.level(*side, Scalar::text(px), Scalar::text(qty), None);
        }
        Ok(self.depth)
    }

    fn snapshot_orders(
        &self,
        instrument: InstrumentRef,
        out: &mut dyn dz_adapter_core::OrderSnapshotSink,
    ) -> Result<(), dz_adapter_core::AdapterError> {
        if self.not_ready_handles.contains(&instrument) {
            return Err(dz_adapter_core::AdapterError::NotReady {
                detail: "the order book has not bootstrapped",
            });
        }
        if let Some(live) = &self.live {
            live.write(instrument, out);
            return Ok(());
        }
        let Some(orders) = &self.orders else {
            return Err(dz_adapter_core::AdapterError::NotReady {
                detail: "the order book has not bootstrapped",
            });
        };
        let count = if self.single_order_handles.contains(&instrument) {
            1
        } else {
            orders.len()
        };
        for (order_id, side, px, qty) in orders.iter().take(count) {
            out.order(dz_adapter_core::RestingOrder {
                order_id: *order_id,
                side: *side,
                px: Scalar::text(px),
                qty: Scalar::text(qty),
                flags: dz_adapter_core::OrderFlags::NONE,
                enter_ts_ns: 0,
            });
        }
        Ok(())
    }
}

/// One order resting in [`OrderBooks`], at the harness instrument's
/// exponents: `px` in hundredths and `qty` in thousandths, so an execute is a
/// subtraction rather than a decimal parse.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Resting {
    pub order_id: u64,
    pub side: dz_adapter_core::Side,
    pub px: i64,
    pub qty: u64,
    /// The add's venue time, which a snapshot states as `Enter Timestamp`.
    pub enter_ts_ns: u64,
}

/// The order books a venue keeps, one per instrument: moved by the order
/// events a test emits through them, and read when the runtime pulls an order
/// snapshot from a [`FakeAdapter`] built `with_order_books`.
///
/// A snapshot that holds what the deltas before it built is what the
/// specification's checker reconstructs and compares, so a fixed book would
/// either refuse every comparison or only pass one that states no deltas.
///
/// A shared handle rather than the adapter's own field, because the tick body
/// holds the adapter behind a lock as `Box<dyn Adapter>`, where a test cannot
/// reach its concrete type to move the book.
#[derive(Clone, Default)]
pub struct OrderBooks {
    books: Arc<std::sync::Mutex<std::collections::BTreeMap<InstrumentRef, Vec<Resting>>>>,
}

impl OrderBooks {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn with<R>(
        &self,
        f: impl FnOnce(&mut std::collections::BTreeMap<InstrumentRef, Vec<Resting>>) -> R,
    ) -> R {
        f(&mut self.books.lock().unwrap_or_else(|held| held.into_inner()))
    }

    /// The orders resting on an instrument, in the order they were added.
    #[must_use]
    pub fn orders(&self, instrument: InstrumentRef) -> Vec<Resting> {
        self.with(|books| books.get(&instrument).cloned().unwrap_or_default())
    }

    /// Rest an order and emit its add.
    ///
    /// # Panics
    ///
    /// When the order is already resting: a venue does not reuse a live ID.
    #[allow(clippy::too_many_arguments)]
    pub fn add(
        &self,
        out: &mut dyn EventSink,
        instrument: InstrumentRef,
        order_id: u64,
        side: dz_adapter_core::Side,
        px: i64,
        qty: u64,
        source_ts_ns: u64,
    ) {
        self.with(|books| {
            let book = books.entry(instrument).or_default();
            assert!(
                book.iter().all(|order| order.order_id != order_id),
                "order {order_id} is already resting"
            );
            book.push(Resting {
                order_id,
                side,
                px,
                qty,
                enter_ts_ns: source_ts_ns,
            });
        });
        out.event(dz_adapter_core::Event::OrderAdd {
            instrument,
            source_ts_ns,
            order_id,
            side,
            px: Scalar::fixed(px, -2),
            qty: Scalar::fixed(i64::try_from(qty).expect("a test quantity"), -3),
            flags: dz_adapter_core::OrderFlags::NONE,
        });
    }

    /// Take a resting order off the book at its owner's request, and emit the
    /// cancel.
    ///
    /// # Panics
    ///
    /// When the order is not resting.
    pub fn cancel(
        &self,
        out: &mut dyn EventSink,
        instrument: InstrumentRef,
        order_id: u64,
        source_ts_ns: u64,
    ) {
        self.with(|books| {
            let book = books.entry(instrument).or_default();
            let at = book
                .iter()
                .position(|order| order.order_id == order_id)
                .unwrap_or_else(|| panic!("order {order_id} is not resting"));
            book.remove(at);
        });
        out.event(dz_adapter_core::Event::OrderCancel {
            instrument,
            source_ts_ns,
            order_id,
            reason: dz_adapter_core::CancelReason::UserCancel,
        });
    }

    /// Fill `qty` of a resting order at its own price, from the other side,
    /// in trade `trade_id`, and emit the execute. An execute that consumes the
    /// order states `full_fill` and takes the order off the book, as a venue
    /// that knows its own book does.
    ///
    /// # Panics
    ///
    /// When the order is not resting, or rests less than `qty`.
    pub fn execute(
        &self,
        out: &mut dyn EventSink,
        instrument: InstrumentRef,
        order_id: u64,
        qty: u64,
        trade_id: u64,
        source_ts_ns: u64,
    ) {
        let (px, side, full_fill) = self.with(|books| {
            let book = books.entry(instrument).or_default();
            let at = book
                .iter()
                .position(|order| order.order_id == order_id)
                .unwrap_or_else(|| panic!("order {order_id} is not resting"));
            let order = &mut book[at];
            assert!(order.qty >= qty, "order {order_id} rests less than {qty}");
            order.qty -= qty;
            let filled = (order.px, order.side, order.qty == 0);
            if filled.2 {
                book.remove(at);
            }
            filled
        });
        out.event(dz_adapter_core::Event::OrderExecute {
            instrument,
            source_ts_ns,
            order_id,
            px: Scalar::fixed(px, -2),
            qty: Scalar::fixed(i64::try_from(qty).expect("a test quantity"), -3),
            aggressor: match side {
                dz_adapter_core::Side::Bid => dz_adapter_core::Aggressor::Sell,
                dz_adapter_core::Side::Ask => dz_adapter_core::Aggressor::Buy,
            },
            trade_id: Some(trade_id),
            flags: dz_adapter_core::ExecFlags {
                full_fill,
                self_match: false,
            },
        });
    }

    /// Close the batch: everything emitted since the last boundary applies
    /// together, as a venue that runs in blocks states it. `None` leaves the
    /// numbering to each channel.
    pub fn end_batch(&self, out: &mut dyn EventSink, batch_id: Option<u64>, batch_ts_ns: u64) {
        out.batch_boundary(batch_id, batch_ts_ns);
    }

    /// Apply one line of the venue's text, the statement a payload makes to a
    /// [`FakeAdapter`] built `with_order_books`, and emit what it says:
    ///
    /// - `add <symbol> <order_id> <bid|ask> <px> <qty>`, `px` in hundredths and
    ///   `qty` in thousandths;
    /// - `cancel <symbol> <order_id>`;
    /// - `exec <symbol> <order_id> <qty> <trade_id>`;
    /// - `trade <symbol> <trade_id> <px> <qty>`, the summary of the executes in
    ///   that trade, the aggressor the side that took the bid;
    /// - `batch` or `batch <batch_id>`, the end of a batch;
    /// - `reset <symbol>`, the venue resynchronised one instrument;
    /// - `lost`, the whole book is untrustworthy.
    ///
    /// Text and not events, so a test can keep what it sent as the payloads a
    /// recorder would have archived, and hand them to the recorder's own
    /// re-lowering.
    ///
    /// # Errors
    ///
    /// A line this protocol does not state, or a symbol not offered.
    ///
    /// # Panics
    ///
    /// As [`add`](Self::add), [`cancel`](Self::cancel) and
    /// [`execute`](Self::execute) do, on a statement the book cannot hold.
    pub fn apply(
        &self,
        line: &str,
        symbols: &[String],
        handles: &[InstrumentRef],
        source_ts_ns: u64,
        out: &mut dyn EventSink,
    ) -> Result<(), ParseError> {
        let fields: Vec<&str> = line.split_whitespace().collect();
        let instrument = |at: usize| -> Result<InstrumentRef, ParseError> {
            let symbol = fields
                .get(at)
                .ok_or(ParseError::Truncated { detail: "symbol" })?;
            symbols
                .iter()
                .position(|offered| offered == symbol)
                .and_then(|index| handles.get(index).copied())
                .ok_or(ParseError::schema("a symbol this venue has not listed"))
        };
        let number = |at: usize| -> Result<u64, ParseError> {
            fields
                .get(at)
                .ok_or(ParseError::Truncated { detail: "a number" })?
                .parse()
                .map_err(|_| ParseError::malformed("not a number"))
        };
        match fields.first().copied() {
            Some("add") => {
                let side = match fields.get(3).copied() {
                    Some("bid") => dz_adapter_core::Side::Bid,
                    Some("ask") => dz_adapter_core::Side::Ask,
                    _ => return Err(ParseError::malformed("a side is bid or ask")),
                };
                let px = i64::try_from(number(4)?)
                    .map_err(|_| ParseError::malformed("a price out of range"))?;
                self.add(
                    out,
                    instrument(1)?,
                    number(2)?,
                    side,
                    px,
                    number(5)?,
                    source_ts_ns,
                );
            }
            Some("cancel") => self.cancel(out, instrument(1)?, number(2)?, source_ts_ns),
            Some("exec") => self.execute(
                out,
                instrument(1)?,
                number(2)?,
                number(3)?,
                number(4)?,
                source_ts_ns,
            ),
            Some("trade") => {
                let px = i64::try_from(number(3)?)
                    .map_err(|_| ParseError::malformed("a price out of range"))?;
                let qty = i64::try_from(number(4)?)
                    .map_err(|_| ParseError::malformed("a quantity out of range"))?;
                out.event(dz_adapter_core::Event::Trade {
                    instrument: instrument(1)?,
                    source_ts_ns,
                    px: Scalar::fixed(px, -2),
                    qty: Scalar::fixed(qty, -3),
                    aggressor: dz_adapter_core::Aggressor::Sell,
                    trade_id: Some(number(2)?),
                    cumulative_volume: None,
                    flags: dz_adapter_core::TradeFlags::NONE,
                    liquidation: None,
                });
            }
            Some("batch") => {
                let batch_id = if fields.len() > 1 {
                    Some(number(1)?)
                } else {
                    None
                };
                self.end_batch(out, batch_id, source_ts_ns);
            }
            Some("reset") => {
                out.desynchronised(instrument(1)?, dz_adapter_core::Desync::VenueResync);
            }
            Some("lost") => out.book_lost(dz_adapter_core::Desync::VenueResync),
            _ => return Err(ParseError::schema("a statement this venue does not make")),
        }
        Ok(())
    }

    /// Write one instrument's resting orders into an order snapshot.
    fn write(&self, instrument: InstrumentRef, out: &mut dyn dz_adapter_core::OrderSnapshotSink) {
        self.with(|books| {
            for order in books.get(&instrument).into_iter().flatten() {
                out.order(dz_adapter_core::RestingOrder {
                    order_id: order.order_id,
                    side: order.side,
                    px: Scalar::fixed(order.px, -2),
                    qty: Scalar::fixed(i64::try_from(order.qty).expect("a test quantity"), -3),
                    flags: dz_adapter_core::OrderFlags::NONE,
                    enter_ts_ns: order.enter_ts_ns,
                });
            }
        });
    }
}

/// A configuration document, section by section, so a test can replace one
/// section and leave the rest valid.
///
/// Written as text rather than built from the typed sections on purpose: what
/// these tests are about is what an operator writes and what happens to it, and
/// a document assembled from already-typed values would skip the parse that is
/// the thing under test.
#[derive(Debug, Clone)]
pub struct Doc {
    pub root: String,
    pub egress: String,
    pub feed: String,
    pub refdata: String,
    pub metrics: String,
    pub ingress: String,
    pub adapter: String,
}

impl Default for Doc {
    /// Every section, valid, with the values the design's own configuration
    /// block states where it states one.
    fn default() -> Self {
        Self {
            root: "venue = \"a-venue\"\n".to_owned(),
            egress: "[egress]\nttl = 1\n".to_owned(),
            feed: format!(
                "[[feed]]\n\
                 spec = \"top-of-book\"\n\
                 enabled = true\n\
                 channel_id = {CHANNEL_ID}\n\
                 source_id = {SOURCE_ID}\n\
                 multicast_group = \"{GROUP}\"\n\
                 mktdata_port = {MKTDATA_PORT}\n\
                 refdata_port = {REFDATA_PORT}\n\
                 heartbeat_interval = \"1s\"\n\
                 definition_cycle = \"30s\"\n\
                 manifest_cadence = \"1s\"\n\
                 idle_guard = \"60s\"\n"
            ),
            refdata: "[refdata]\n\
                      state_dir = \"/var/lib/a-publisher\"\n\
                      [refdata.selection]\n\
                      bootstrap_top_n = 8\n\
                      max_published = 16\n\
                      warn_published_above = 8\n"
                .to_owned(),
            metrics: "[metrics]\nenabled = false\nlisten_addr = \"127.0.0.1:9100\"\n".to_owned(),
            // `uds`, which is the one kind this crate's dev-dependencies mark
            // as linked. See the manifest: a transport is linked when the crate
            // implementing it is in the build, this crate links none, and the
            // marker feature is turned on for the test build so that a valid
            // document can be resolved end to end.
            ingress: "[ingress]\nkind = \"uds\"\nconnect_timeout = \"5s\"\n".to_owned(),
            adapter: "[adapter]\nkind = \"a-venue\"\n".to_owned(),
        }
    }
}

impl Doc {
    /// A document every section of which is valid, for a test to break one
    /// thing in.
    ///
    /// Named rather than reached through `Default::default`, because every
    /// caller replaces one section immediately afterwards and that is the whole
    /// shape of these tests: what each one is about is the single difference
    /// from a document that works.
    #[must_use]
    pub fn valid() -> Self {
        Self::default()
    }

    /// Replace one section wholesale, leaving the rest valid.
    ///
    /// A builder rather than a field assignment, so that a test reads as *a
    /// valid document, with this one section changed*.
    #[must_use]
    pub fn feed(mut self, text: impl Into<String>) -> Self {
        self.feed = text.into();
        self
    }

    #[must_use]
    pub fn egress(mut self, text: impl Into<String>) -> Self {
        self.egress = text.into();
        self
    }

    #[must_use]
    pub fn adapter(mut self, text: impl Into<String>) -> Self {
        self.adapter = text.into();
        self
    }

    #[must_use]
    pub fn ingress(mut self, text: impl Into<String>) -> Self {
        self.ingress = text.into();
        self
    }

    /// Rewrite one value inside the `[[feed]]` block.
    #[must_use]
    pub fn edit_feed(mut self, from: &str, to: &str) -> Self {
        self.feed = self.feed.replace(from, to);
        self
    }

    /// Rewrite one value inside the `[refdata]` block.
    #[must_use]
    pub fn edit_refdata(mut self, from: &str, to: &str) -> Self {
        self.refdata = self.refdata.replace(from, to);
        self
    }

    /// The market-by-price `[[feed]]` block, valid, with the snapshot port
    /// role its specification requires.
    #[must_use]
    pub fn depth_feed_block() -> String {
        format!(
            "[[feed]]\n\
             spec = \"market-by-price\"\n\
             enabled = true\n\
             channel_id = {DEPTH_CHANNEL_ID}\n\
             source_id = {SOURCE_ID}\n\
             multicast_group = \"{GROUP}\"\n\
             mktdata_port = {DEPTH_MKTDATA_PORT}\n\
             refdata_port = {DEPTH_REFDATA_PORT}\n\
             snapshot_port = {DEPTH_SNAPSHOT_PORT}\n"
        )
    }

    /// A market-by-order block on the depth block's ports, with a snapshot
    /// cycle: the three ports and the cycle are the depth feed's, and no key
    /// is new.
    #[must_use]
    pub fn order_feed_block() -> String {
        format!(
            "[[feed]]\n\
             spec = \"market-by-order\"\n\
             enabled = true\n\
             channel_id = {DEPTH_CHANNEL_ID}\n\
             source_id = {SOURCE_ID}\n\
             multicast_group = \"{GROUP}\"\n\
             mktdata_port = {DEPTH_MKTDATA_PORT}\n\
             refdata_port = {DEPTH_REFDATA_PORT}\n\
             snapshot_port = {DEPTH_SNAPSHOT_PORT}\n\
             snapshot_cycle = \"15s\"\n"
        )
    }

    /// An order-intent block: two ports, `Channel ID` 0, and no snapshot key.
    /// Its own ports, so it resolves beside the top-of-book and depth blocks.
    #[must_use]
    pub fn order_intent_block() -> String {
        format!(
            "[[feed]]\n\
             spec = \"order-intent\"\n\
             enabled = true\n\
             channel_id = {INTENT_CHANNEL_ID}\n\
             source_id = {SOURCE_ID}\n\
             multicast_group = \"{GROUP}\"\n\
             mktdata_port = {INTENT_MKTDATA_PORT}\n\
             refdata_port = {INTENT_REFDATA_PORT}\n"
        )
    }

    /// A perp-stats block: two ports, its own `Channel ID`, and no snapshot
    /// key.
    #[must_use]
    pub fn perp_stats_block() -> String {
        format!(
            "[[feed]]\n\
             spec = \"perp-stats\"\n\
             enabled = true\n\
             channel_id = {PERP_STATS_CHANNEL_ID}\n\
             source_id = {SOURCE_ID}\n\
             multicast_group = \"{GROUP}\"\n\
             mktdata_port = {PERP_STATS_MKTDATA_PORT}\n\
             refdata_port = {PERP_STATS_REFDATA_PORT}\n"
        )
    }

    #[must_use]
    pub fn render(&self) -> String {
        [
            &self.root,
            &self.egress,
            &self.feed,
            &self.refdata,
            &self.metrics,
            &self.ingress,
            &self.adapter,
        ]
        .iter()
        .map(|section| section.as_str())
        .collect::<Vec<_>>()
        .join("\n")
    }
}

/// A two-sided quote, in the venue's own decimal text.
///
/// The values are the ones every expected byte in these tests is transcribed
/// from: at the instrument's price exponent of -2 and quantity exponent of -3,
/// `"100.25"` is `10_025` and `"2.500"` is `2_500`.
#[must_use]
pub fn quote(instrument: InstrumentRef, source_ts_ns: u64) -> dz_adapter_core::Event<'static> {
    use dz_adapter_core::{Event, SideUpdate};
    Event::Quote {
        instrument,
        source_ts_ns,
        bid: SideUpdate::Present {
            px: Scalar::text("100.25"),
            qty: Scalar::text("2.500"),
            source_count: None,
        },
        ask: SideUpdate::Present {
            px: Scalar::text("100.75"),
            qty: Scalar::text("1.250"),
            source_count: None,
        },
        venue_update_id: None,
    }
}

/// A quote whose ask side has nothing resting on it.
#[must_use]
pub fn one_sided_quote(
    instrument: InstrumentRef,
    source_ts_ns: u64,
) -> dz_adapter_core::Event<'static> {
    use dz_adapter_core::{Event, SideUpdate};
    Event::Quote {
        instrument,
        source_ts_ns,
        bid: SideUpdate::Present {
            px: Scalar::text("100.25"),
            qty: Scalar::text("2.500"),
            source_count: None,
        },
        ask: SideUpdate::Gone,
        venue_update_id: None,
    }
}

/// One execution.
#[must_use]
pub fn trade(instrument: InstrumentRef, source_ts_ns: u64) -> dz_adapter_core::Event<'static> {
    use dz_adapter_core::{Aggressor, Event, TradeFlags};
    Event::Trade {
        instrument,
        source_ts_ns,
        px: Scalar::text("100.50"),
        qty: Scalar::text("0.750"),
        aggressor: Aggressor::Buy,
        trade_id: Some(987_654),
        cumulative_volume: None,
        flags: TradeFlags::NONE,
        liquidation: None,
    }
}

/// An order resting on the bid at `"100.25"` for `"2.500"`, which scale to
/// `10_025` and `2_500` at the harness instrument's exponents.
#[must_use]
pub fn order_add(
    instrument: InstrumentRef,
    order_id: u64,
    source_ts_ns: u64,
) -> dz_adapter_core::Event<'static> {
    dz_adapter_core::Event::OrderAdd {
        instrument,
        source_ts_ns,
        order_id,
        side: dz_adapter_core::Side::Bid,
        px: Scalar::text("100.25"),
        qty: Scalar::text("2.500"),
        flags: dz_adapter_core::OrderFlags::NONE,
    }
}

/// The venue cancelled an order at its owner's request.
#[must_use]
pub fn order_cancel(
    instrument: InstrumentRef,
    order_id: u64,
    source_ts_ns: u64,
) -> dz_adapter_core::Event<'static> {
    dz_adapter_core::Event::OrderCancel {
        instrument,
        source_ts_ns,
        order_id,
        reason: dz_adapter_core::CancelReason::UserCancel,
    }
}

/// A sell aggressor took `"0.500"` of an order at `"100.25"`, in trade
/// `987_654`, the id [`trade`] states.
#[must_use]
pub fn order_execute(
    instrument: InstrumentRef,
    order_id: u64,
    source_ts_ns: u64,
) -> dz_adapter_core::Event<'static> {
    dz_adapter_core::Event::OrderExecute {
        instrument,
        source_ts_ns,
        order_id,
        px: Scalar::text("100.25"),
        qty: Scalar::text("0.500"),
        aggressor: dz_adapter_core::Aggressor::Sell,
        trade_id: Some(987_654),
        flags: dz_adapter_core::ExecFlags::NONE,
    }
}

/// The venue decreased an order to `new_qty` with no trade, and said whether
/// the order lost its place in the queue.
#[must_use]
pub fn order_reduce(
    instrument: InstrumentRef,
    order_id: u64,
    source_ts_ns: u64,
    new_qty: &'static str,
    position_lost: bool,
) -> dz_adapter_core::Event<'static> {
    dz_adapter_core::Event::OrderReduce {
        instrument,
        source_ts_ns,
        order_id,
        new_qty: Scalar::text(new_qty),
        flags: dz_adapter_core::ReduceFlags { position_lost },
    }
}

/// One resting price level, with the venue's own presence hint.
///
/// `qty` is the absolute aggregate resting quantity **after** the change and
/// never a delta, so a quantity of zero removes the level — which is what makes
/// the `Action` derivation the one thing it is.
#[must_use]
pub fn level(
    instrument: InstrumentRef,
    source_ts_ns: u64,
    side: dz_adapter_core::Side,
    px: &'static str,
    qty: &'static str,
    presence: dz_adapter_core::Presence,
) -> dz_adapter_core::Event<'static> {
    dz_adapter_core::Event::Level {
        instrument,
        source_ts_ns,
        side,
        px: Scalar::text(px),
        qty: Scalar::text(qty),
        order_count: None,
        presence,
    }
}

/// A bid level at the same price and quantity every other fixture here uses.
#[must_use]
pub fn bid_level(instrument: InstrumentRef, source_ts_ns: u64) -> dz_adapter_core::Event<'static> {
    level(
        instrument,
        source_ts_ns,
        dz_adapter_core::Side::Bid,
        "100.25",
        "2.500",
        dz_adapter_core::Presence::New,
    )
}

/// Removing a level: an absolute quantity of zero, and nothing else.
#[must_use]
pub fn removed_level(
    instrument: InstrumentRef,
    source_ts_ns: u64,
    presence: dz_adapter_core::Presence,
) -> dz_adapter_core::Event<'static> {
    level(
        instrument,
        source_ts_ns,
        dz_adapter_core::Side::Bid,
        "100.25",
        "0",
        presence,
    )
}

/// A bulk removal of one side's levels.
///
/// Not a resynchronisation signal: it says these levels are gone, not that the
/// book a subscriber holds is untrustworthy.
#[must_use]
pub fn clear(instrument: InstrumentRef, source_ts_ns: u64) -> dz_adapter_core::Event<'static> {
    dz_adapter_core::Event::Clear {
        instrument,
        source_ts_ns,
        scope: dz_adapter_core::ClearScope::EntireSide(dz_adapter_core::Side::Bid),
    }
}

/// A quote whose price the instrument's exponent cannot state exactly.
///
/// Three decimal places at a price exponent of -2. Refused rather than rounded,
/// which is the whole argument for the scaling being above the boundary: the
/// publisher that rounds takes the failure as zero and puts a real-looking bid
/// at nothing on the wire.
#[must_use]
pub fn too_precise_quote(
    instrument: InstrumentRef,
    source_ts_ns: u64,
) -> dz_adapter_core::Event<'static> {
    use dz_adapter_core::{Event, SideUpdate};
    Event::Quote {
        instrument,
        source_ts_ns,
        bid: SideUpdate::Present {
            px: Scalar::text("100.251"),
            qty: Scalar::text("2.500"),
            source_count: None,
        },
        ask: SideUpdate::Gone,
        venue_update_id: None,
    }
}

/// An `OrderNew` intent for `instrument`: a limit bid at `100.25` for
/// `2.500`, good until cancelled, entry 0 of 1, with `action_tag` as its
/// primary tag so a test can tell intents apart on the wire.
///
/// At the harness's exponents, `100.25` is `10_025` and `2.500` is `2_500`.
#[must_use]
pub fn order_new(
    instrument: InstrumentRef,
    source_ts_ns: u64,
    action_tag: u64,
) -> dz_adapter_core::Intent<'static> {
    order_new_at(instrument, source_ts_ns, action_tag, "100.25")
}

/// [`order_new`] at a stated price, for a price the instrument's exponent
/// cannot state.
#[must_use]
pub fn order_new_at(
    instrument: InstrumentRef,
    source_ts_ns: u64,
    action_tag: u64,
    px: &'static str,
) -> dz_adapter_core::Intent<'static> {
    use dz_adapter_core::{
        ActionEntry, ActionTag, Grouping, Intent, IntentKind, OrderTerms, OrderType, Side,
        TimeInForce,
    };
    Intent {
        source_ts_ns,
        action_tag: ActionTag::Primary(action_tag),
        nonce: action_tag,
        signer: None,
        vault: None,
        kind: IntentKind::New {
            instrument,
            entry: ActionEntry::SINGLE,
            terms: OrderTerms {
                side: Some(Side::Bid),
                order_type: OrderType::Limit {
                    px: Scalar::text(px),
                },
                tif: TimeInForce::Gtc,
                grouping: Grouping::NotApplicable,
                reduce_only: false,
                qty: Scalar::text("2.500"),
            },
            client_order_id: None,
        },
    }
}

/// An account-wide `ScheduleCancel` setting the dead-man switch to fire at
/// `fires_at_ms`, the venue's milliseconds.
#[must_use]
pub fn schedule_cancel(source_ts_ns: u64, fires_at_ms: u64) -> dz_adapter_core::Intent<'static> {
    use dz_adapter_core::{ActionTag, CancelSchedule, Intent, IntentKind};
    Intent {
        source_ts_ns,
        action_tag: ActionTag::Primary(fires_at_ms),
        nonce: fires_at_ms,
        signer: None,
        vault: None,
        kind: IntentKind::ScheduleCancel {
            schedule: CancelSchedule::Set {
                fires_at_ms: std::num::NonZeroU64::new(fires_at_ms).expect("a set switch"),
            },
        },
    }
}

/// The order-intent `[[feed]]` alone, under the golden vectors' `Source ID`,
/// 2, so the canonical intents reach the wire as the vectors' bytes.
#[must_use]
pub fn vector_intent_feed() -> Feed {
    Feed {
        source_id: SourceId::new(canonical::SOURCE_ID).expect("in the assigned range"),
        ..order_intent_feed()
    }
}

/// A venue that states intents, one per line of each payload, in the order
/// the lines are written.
///
/// - `canonical <n>`: the `n`th canonical intent, on the first instrument.
/// - `new <i> <tag>`: [`order_new`] on the `i`th instrument, with `tag` as
///   its `Action Tag`, at the payload's receive stamp.
/// - `schedule <ms>`: [`schedule_cancel`], set to fire at `ms`.
///
/// Its instruments are stated at the vectors' exponents, -2 and -3, which
/// are [`spec`]'s too. It dedupes nothing: the runtime's tests hold that the
/// runtime does not either, and a payload stated twice is published twice.
pub struct IntentAdapter {
    symbols: Vec<String>,
    handles: Vec<InstrumentRef>,
}

impl IntentAdapter {
    #[must_use]
    pub fn new(symbols: &[&str]) -> Self {
        Self {
            symbols: symbols.iter().map(|s| (*s).to_owned()).collect(),
            handles: Vec::new(),
        }
    }

    /// Every instrument the runtime admitted, in listing order.
    #[must_use]
    pub fn handles(&self) -> &[InstrumentRef] {
        &self.handles
    }
}

impl Adapter for IntentAdapter {
    fn message_types(&self) -> &[&'static str] {
        &["intent"]
    }

    fn poll_listings(&mut self, out: &mut dyn ListingSink) {
        self.handles.clear();
        for symbol in &self.symbols {
            if let Some(handle) = out.list(&spec(symbol)) {
                self.handles.push(handle);
            }
        }
    }

    fn on_payload(
        &mut self,
        payload: &Payload<'_>,
        out: &mut dyn EventSink,
    ) -> Result<(), ParseError> {
        let text = std::str::from_utf8(payload.bytes)
            .map_err(|_| ParseError::malformed("the payload is not text"))?;
        let number = |word: Option<&str>| -> Result<u64, ParseError> {
            word.and_then(|word| word.parse().ok())
                .ok_or_else(|| ParseError::malformed("a statement is missing a number"))
        };
        let handle = |index: u64| -> Result<InstrumentRef, ParseError> {
            usize::try_from(index)
                .ok()
                .and_then(|index| self.handles.get(index).copied())
                .ok_or_else(|| ParseError::malformed("no such instrument"))
        };
        for line in text.lines() {
            let mut words = line.split_whitespace();
            let intent = match words.next() {
                Some("canonical") => {
                    let n = usize::try_from(number(words.next())?)
                        .map_err(|_| ParseError::malformed("no such intent"))?;
                    canonical::canonical(handle(0)?)
                        .get(n)
                        .map(|(_, intent)| *intent)
                        .ok_or_else(|| ParseError::malformed("no such intent"))?
                }
                Some("new") => {
                    let on = handle(number(words.next())?)?;
                    order_new(on, payload.recv_ts_ns, number(words.next())?)
                }
                Some("schedule") => schedule_cancel(payload.recv_ts_ns, number(words.next())?),
                _ => return Err(ParseError::malformed("an unknown statement")),
            };
            out.upstream_message("intent");
            out.event(dz_adapter_core::Event::Intent(&intent));
        }
        Ok(())
    }
}

/// An [`Input`](dz_ingress_core::Input) that refuses everything, named.
///
/// For the checks about *which* sources a venue built: nothing in those tests
/// connects, and a transport that tried would be a test of a transport.
#[must_use]
pub fn refusing_input(connection: dz_adapter_core::ConnectionId) -> RefusingInput {
    RefusingInput(connection)
}

pub struct RefusingInput(dz_adapter_core::ConnectionId);

impl dz_ingress_core::Input for RefusingInput {
    fn connection(&self) -> dz_adapter_core::ConnectionId {
        self.0
    }

    fn connect(
        &mut self,
        _timeout: Duration,
    ) -> dz_ingress_core::BoxFuture<'_, Result<(), dz_ingress_core::IngressError>> {
        Box::pin(async {
            Err(dz_ingress_core::IngressError::Fatal {
                detail: "this input exists to be named, not to connect".to_owned(),
            })
        })
    }

    fn send<'a>(
        &'a mut self,
        _message: dz_ingress_core::UpstreamMessage<'a>,
    ) -> dz_ingress_core::BoxFuture<'a, Result<(), dz_ingress_core::IngressError>> {
        Box::pin(async {
            Err(dz_ingress_core::IngressError::Fatal {
                detail: "nothing to send on".to_owned(),
            })
        })
    }

    fn recv<'a>(
        &'a mut self,
        _budget: Option<Duration>,
    ) -> dz_ingress_core::BoxFuture<
        'a,
        Result<dz_ingress_core::Received<'a>, dz_ingress_core::IngressError>,
    > {
        Box::pin(async {
            Err(dz_ingress_core::IngressError::Fatal {
                detail: "nothing to receive from".to_owned(),
            })
        })
    }

    fn shutdown(&mut self) -> dz_ingress_core::BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

/// An adapter that records which connection each payload arrived on.
///
/// The whole of what the runtime promises a multi-source venue: every source
/// reaches one adapter, and the adapter can tell them apart.
/// What one payload was attributed to: the connection's name and its bytes.
pub type Attributed = (&'static str, Vec<u8>);

/// The record, shared with the test that reads it.
///
/// `Arc<Mutex<_>>` and not `Rc<RefCell<_>>`: [`Adapter`] is `Send`, because the
/// runtime drives it from a thread that is not the one that built it.
pub type Attributions = Arc<std::sync::Mutex<Vec<Attributed>>>;

#[derive(Default)]
pub struct ConnectionRecorder {
    pub seen: Attributions,
}

impl dz_adapter_core::Adapter for ConnectionRecorder {
    fn message_types(&self) -> &[&'static str] {
        &["payload"]
    }

    fn poll_listings(&mut self, _out: &mut dyn dz_adapter_core::ListingSink) {}

    fn on_payload(
        &mut self,
        payload: &dz_adapter_core::Payload<'_>,
        out: &mut dyn dz_adapter_core::EventSink,
    ) -> Result<(), dz_adapter_core::ParseError> {
        out.upstream_message("payload");
        self.seen
            .lock()
            .unwrap_or_else(|held| held.into_inner())
            .push((payload.connection.as_str(), payload.bytes.to_vec()));
        Ok(())
    }
}

/// An [`EventSink`] that keeps nothing.
///
/// For the source tests, where what is under test is which connection a payload
/// arrived on rather than what it lowered to.
pub struct NoEvents;

impl dz_adapter_core::EventSink for NoEvents {
    fn upstream_message(&mut self, _message_type: &'static str) {}
    fn event(&mut self, _event: dz_adapter_core::Event<'_>) {}
}

// ---------------------------------------------------------------------------
// Perp-stats
// ---------------------------------------------------------------------------

/// [`spec`], stated as a perpetual: the one asset class a perp-stats shard
/// admits. The same exponents, -2 and -3, so a test transcribes a scaled
/// price or quantity as the mantissa it stated.
#[must_use]
pub fn perpetual(symbol: &str) -> InstrumentSpec<'_> {
    InstrumentSpec {
        asset_class: AssetClass::PerpetualFuture,
        ..spec(symbol)
    }
}

/// The day's notional every perpetual states, in the quote currency: two
/// decimals, so it converts exactly at the fixed exponent of `-2`.
pub const PERP_STATS_NOTIONAL: &str = "987654321.01";
/// The three rates every perpetual states, as a venue sends them: decimal
/// text, dimensionless, two of them negative so a sign error cannot hide.
pub const PERP_STATS_FUNDING: &str = "0.0000125";
pub const PERP_STATS_PREDICTED_FUNDING: &str = "-0.00000625";
pub const PERP_STATS_PREMIUM: &str = "-0.00031";
/// How far past the fetch the next funding falls: one hour.
pub const PERP_STATS_NEXT_FUNDING_NS: u64 = 3_600_000_000_000;

/// What the `index`th perpetual of [`PerpStatsAdapter`] states in a poll
/// fetched at `fetched_ts_ns`, when the response states it.
///
/// Prices and quantities are fixed-point at the instrument's own exponents,
/// so each wire value is the mantissa written here. The day's notional and
/// the rates are text at no exponent of the instrument's: the lowering
/// scales them at the spec's fixed exponents. Every third perpetual lacks its
/// impact prices and its predicted funding, so each pass carries absent
/// values beside stated ones.
#[must_use]
pub fn perp_stats_stated(index: usize, fetched_ts_ns: u64) -> dz_adapter_core::PerpStats<'static> {
    let step = i64::try_from(index).expect("a small index") * 100;
    let unit = u64::try_from(index).expect("a small index");
    let mut stats = dz_adapter_core::PerpStats::fetched_at(fetched_ts_ns);
    stats.funding_interval_hours = std::num::NonZeroU8::new(1);
    stats.mark_px = Some(Scalar::fixed(100_025 + step, -2));
    stats.oracle_px = Some(Scalar::fixed(100_010 + step, -2));
    stats.mid_px = Some(Scalar::fixed(100_000 + step, -2));
    stats.prev_day_px = Some(Scalar::fixed(98_000 + step, -2));
    stats.open_interest = Some(Scalar::fixed(
        i64::try_from(1_234_567 + unit).expect("fits"),
        -3,
    ));
    stats.day_base_volume = Some(Scalar::fixed(
        i64::try_from(7_654_321 + unit).expect("fits"),
        -3,
    ));
    stats.day_notional_volume = Some(Scalar::text(PERP_STATS_NOTIONAL));
    stats.funding = Some(Scalar::text(PERP_STATS_FUNDING));
    stats.premium = Some(Scalar::text(PERP_STATS_PREMIUM));
    stats.next_funding_ts_ns =
        std::num::NonZeroU64::new(fetched_ts_ns.saturating_add(PERP_STATS_NEXT_FUNDING_NS));
    if index % 3 != 2 {
        stats.impact_bid_px = Some(Scalar::fixed(99_900 + step, -2));
        stats.impact_ask_px = Some(Scalar::fixed(100_100 + step, -2));
        stats.predicted_funding = Some(Scalar::text(PERP_STATS_PREDICTED_FUNDING));
    }
    stats
}

/// A venue whose poll answers one perpetual statistics response: each
/// payload is one poll, and it emits one `Event::PerpStats` per perpetual
/// the runtime admitted, in listing order, every one stamped with the
/// payload's `recv_ts_ns` as its fetch time.
///
/// A perpetual is stated as [`perp_stats_stated`] unless a line of the
/// payload says otherwise:
///
/// - `omit <i>`: the response leaves the `i`th perpetual out. It is still
///   emitted, with every value unavailable, so the pass stays whole.
/// - `notional <i> <text>`: the `i`th perpetual states this day's notional.
///
/// It offers its symbols as perpetuals unless built with
/// [`PerpStatsAdapter::with_spot`], which offers the named ones as spot.
pub struct PerpStatsAdapter {
    symbols: Vec<String>,
    /// The shard every offer names, or `None` to offer through
    /// [`ListingSink::list`].
    shard: Option<String>,
    spot: Vec<String>,
    handles: Vec<InstrumentRef>,
    declined: usize,
}

impl PerpStatsAdapter {
    #[must_use]
    pub fn new(symbols: &[&str]) -> Self {
        Self {
            symbols: symbols.iter().map(|s| (*s).to_owned()).collect(),
            shard: None,
            spot: Vec::new(),
            handles: Vec::new(),
            declined: 0,
        }
    }

    /// Name `shard` in every offer.
    #[must_use]
    pub fn on_shard(mut self, shard: &str) -> Self {
        self.shard = Some(shard.to_owned());
        self
    }

    /// Offer each of `symbols`, too, as a spot instrument.
    #[must_use]
    pub fn with_spot(mut self, symbols: &[&str]) -> Self {
        self.spot = symbols.iter().map(|s| (*s).to_owned()).collect();
        self
    }

    /// Offer one more perpetual from the next listing poll on.
    pub fn list_another(&mut self, symbol: &str) {
        self.symbols.push(symbol.to_owned());
    }

    /// Every perpetual the runtime admitted, in listing order.
    #[must_use]
    pub fn handles(&self) -> &[InstrumentRef] {
        &self.handles
    }

    /// How many offers the runtime declined on the last listing poll.
    #[must_use]
    pub const fn declined(&self) -> usize {
        self.declined
    }

    /// One poll fetched at `fetched_ts_ns`, as the driver hands it over.
    ///
    /// # Panics
    ///
    /// On a script this adapter cannot read.
    pub fn poll(&mut self, script: &str, fetched_ts_ns: u64, out: &mut dyn EventSink) {
        Adapter::on_payload(
            self,
            &Payload {
                bytes: script.as_bytes(),
                recv_ts_ns: fetched_ts_ns,
                connection: dz_adapter_core::ConnectionId::new("upstream"),
            },
            out,
        )
        .expect("the script parses");
    }
}

impl Adapter for PerpStatsAdapter {
    fn message_types(&self) -> &[&'static str] {
        &["perp_stats"]
    }

    fn poll_listings(&mut self, out: &mut dyn ListingSink) {
        self.handles.clear();
        self.declined = 0;
        let shard = self.shard.as_deref();
        let mut offer = |spec: &InstrumentSpec<'_>| match shard {
            Some(shard) => out.list_on(shard, spec),
            None => out.list(spec),
        };
        for symbol in &self.symbols {
            match offer(&perpetual(symbol)) {
                Some(handle) => self.handles.push(handle),
                None => self.declined += 1,
            }
        }
        for symbol in &self.spot {
            if offer(&spec(symbol)).is_none() {
                self.declined += 1;
            }
        }
    }

    fn on_payload(
        &mut self,
        payload: &Payload<'_>,
        out: &mut dyn EventSink,
    ) -> Result<(), ParseError> {
        let text = std::str::from_utf8(payload.bytes)
            .map_err(|_| ParseError::malformed("the payload is not text"))?;
        let mut omitted: Vec<usize> = Vec::new();
        let mut notionals: Vec<(usize, &str)> = Vec::new();
        for line in text.lines() {
            let mut words = line.split_whitespace();
            let index = |word: Option<&str>| {
                word.and_then(|word| word.parse::<usize>().ok())
                    .ok_or_else(|| ParseError::malformed("a statement is missing an index"))
            };
            match words.next() {
                Some("omit") => omitted.push(index(words.next())?),
                Some("notional") => {
                    let at = index(words.next())?;
                    let value = words
                        .next()
                        .ok_or_else(|| ParseError::malformed("a notional with no value"))?;
                    notionals.push((at, value));
                }
                Some(_) => return Err(ParseError::malformed("an unknown statement")),
                None => {}
            }
        }
        out.upstream_message("perp_stats");
        for (index, instrument) in self.handles.iter().copied().enumerate() {
            let stats = if omitted.contains(&index) {
                dz_adapter_core::PerpStats::fetched_at(payload.recv_ts_ns)
            } else {
                let mut stats = perp_stats_stated(index, payload.recv_ts_ns);
                if let Some((_, value)) = notionals.iter().find(|(at, _)| *at == index) {
                    stats.day_notional_volume = Some(Scalar::text(value));
                }
                stats
            };
            out.event(dz_adapter_core::Event::PerpStats {
                instrument,
                stats: &stats,
            });
        }
        Ok(())
    }
}
