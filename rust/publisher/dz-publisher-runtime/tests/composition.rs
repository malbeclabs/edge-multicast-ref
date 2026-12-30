//! The composition itself: what order the send paths land in, and which shard
//! each one carries.
//!
//! # Why this file exists
//!
//! Nothing reached `run.rs`'s composition. Reversing the shard order there —
//! the edit that publishes each shard's instruments under another channel
//! instance's sequence series, which no subscriber can detect — left the whole
//! suite passing, and left the by-hand offline run passing too.
//!
//! Two things hid it. The end-to-end harness composes its **own** `Feeds`,
//! shard-outer and block-inner, so those tests assert the harness's ordering
//! rather than the runtime's. And the definition path is keyed on a shard's
//! *name* — `ShardFeeds` derives it from one of its own send paths — so a
//! reversal leaves every reference-data port carrying exactly its own shard's
//! definitions, which is what the offline run asserts. The event path is keyed
//! on the *index*, so a quote reaches another shard's pipeline, whose lowering
//! does not hold the instrument, and is dropped before any wire.
//!
//! So this file composes through `compose_feeds` — the real one — with ports
//! that are not sockets.
#![forbid(unsafe_code)]

mod harness;
use harness::Arrive as _;

use std::cell::RefCell;
use std::sync::Arc;

use dz_edge_mbo::MAGIC_MBO;
use dz_edge_mbp::MAGIC_MBP;
use dz_edge_order_intent::MAGIC_ORDER_INTENT;
use dz_edge_perp_stats::MAGIC_PERP_STATS;
use dz_edge_tob::MAGIC_TOB;
use std::time::Duration;

use dz_publisher_egress::EraStore;
use dz_publisher_metrics::{PublisherMetrics, PublisherMetricsConfig};
use dz_publisher_refdata::{
    CycleSchedule, MemoryStore, Registry, RegistryConfig, SelectionPolicy, ShardConfig,
};
use dz_publisher_runtime::config::{Feed, FeedSpec, ShardName};
use dz_publisher_runtime::pipeline::Ports;
use dz_publisher_runtime::{compose_feeds, ManualClock, PortOpener, Publisher, StartupError};
use harness::{quote, two_shard_feeds, FakeAdapter};

/// A directory that goes away with the test.
///
/// Hand-rolled rather than a dependency, because this workspace has none for it
/// and `dz-publisher-egress`'s own era tests hand-roll the same thing: a state
/// directory is two `fs` calls and a `Drop`, and a dev-dependency for it would
/// be a dependency every consumer resolves.
struct TempStateDir {
    path: std::path::PathBuf,
}

impl TempStateDir {
    fn new(tag: &str) -> Self {
        let mut path = std::env::temp_dir();
        path.push(format!(
            "dz-composition-{tag}-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("a temporary state directory");
        Self { path }
    }

    fn path(&self) -> &std::path::Path {
        &self.path
    }
}

impl Drop for TempStateDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

/// A port opener that opens no socket.
///
/// It hands back the recording ports the end-to-end suites already use, and
/// keeps the order it was asked in — which is the other half of what these
/// tests assert: the composition has to walk a shard's blocks before moving on.
#[derive(Default)]
struct RecordingPorts {
    asked: RefCell<Vec<u8>>,
    metrics: Option<Arc<PublisherMetrics>>,
}

impl RecordingPorts {
    fn new(metrics: Arc<PublisherMetrics>) -> Self {
        Self {
            asked: RefCell::new(Vec::new()),
            metrics: Some(metrics),
        }
    }

    /// The `Channel ID`s it was asked to open, in order.
    fn asked(&self) -> Vec<u8> {
        self.asked.borrow().clone()
    }
}

impl PortOpener for RecordingPorts {
    fn open(&self, feed: &Feed) -> Result<Ports, StartupError> {
        self.asked.borrow_mut().push(feed.channel_id);
        let magic = match feed.spec {
            FeedSpec::TopOfBook => MAGIC_TOB,
            FeedSpec::MarketByPrice => MAGIC_MBP,
            FeedSpec::MarketByOrder => MAGIC_MBO,
            FeedSpec::OrderIntent => MAGIC_ORDER_INTENT,
            FeedSpec::PerpStats => MAGIC_PERP_STATS,
        };
        let metrics = self.metrics.as_ref().expect("metrics");
        // The recorders are dropped: what these tests read is the shape of the
        // composition, not what left a port.
        let (ports, _recorders) = harness::ports(feed, metrics, magic);
        Ok(ports)
    }
}

fn metrics_for(feeds: &[Feed]) -> Arc<PublisherMetrics> {
    let identity = feeds.first().expect("at least one feed");
    let mut port_roles = Vec::new();
    for feed in feeds {
        for role in feed.spec.port_roles() {
            if !port_roles.contains(role) {
                port_roles.push(*role);
            }
        }
    }
    let channels: Vec<dz_publisher_metrics::ChannelLabels<'_>> = feeds
        .iter()
        .map(|feed| dz_publisher_metrics::ChannelLabels {
            source_id: feed.source_id.get(),
            feed: feed.spec.as_str(),
            channel_id: feed.channel_id,
            shard: feed.shard.as_str(),
        })
        .collect();
    Arc::new(PublisherMetrics::new(&PublisherMetricsConfig {
        venue: "a-venue",
        source_ids: &[identity.source_id.get()],
        port_roles: &port_roles,
        connections: &["upstream"],
        channels: &channels,
        ingress_message_types: &["quote"],
    }))
}

/// The distinct shards of a feed list, in first-appearance order — what
/// `Config::shards()` answers, and what the registry's shard list is built from.
fn shards_of(feeds: &[Feed]) -> Vec<ShardName> {
    let mut shards: Vec<ShardName> = Vec::new();
    for feed in feeds {
        if !shards.contains(&feed.shard) {
            shards.push(feed.shard.clone());
        }
    }
    shards
}

/// **The test the perturbation was missing.** `Feeds` lands in the order the
/// shard list states, and each entry carries that shard's own `Channel ID`s.
///
/// Asserted as the whole sequence rather than as a membership, because the
/// failure this exists for is a *permutation*: every shard is present, every
/// channel instance exists, every port is open, and the index a routing
/// decision resolves against belongs to somebody else. A subscriber cannot see
/// it — the sequence series it reads is dense and its definitions are its own.
#[test]
fn the_composition_orders_the_shards_as_the_document_states_them() {
    let feeds = two_shard_feeds();
    let shards = shards_of(&feeds);
    let metrics = metrics_for(&feeds);
    let dir = TempStateDir::new("order");
    let eras = EraStore::open(dir.path()).expect("an era store");
    let ports = RecordingPorts::new(Arc::clone(&metrics));

    let composed =
        compose_feeds(&shards, &feeds, &eras, &metrics, &ports).expect("two shards compose");

    assert_eq!(composed.shard_count(), 2);
    let names: Vec<&str> = composed.shards().map(|shard| shard.name()).collect();
    let expected: Vec<&str> = shards.iter().map(ShardName::as_str).collect();
    assert_eq!(
        names, expected,
        "the send paths are in a different order from the shard list the \
         registry is built from"
    );

    // Each shard's own channel instances, and no other's. Both specifications
    // per shard, which is what makes a swap between them visible here.
    let carried: Vec<Vec<u8>> = composed
        .shards()
        .map(|shard| shard.channel_ids().collect())
        .collect();
    let mut per_shard: Vec<Vec<u8>> = Vec::new();
    for shard in &shards {
        per_shard.push(
            feeds
                .iter()
                .filter(|feed| feed.shard == *shard)
                .map(|feed| feed.channel_id)
                .collect(),
        );
    }
    assert_eq!(carried, per_shard);
}

/// A shard's blocks are opened before the next shard's.
///
/// Shard-outer and block-inner is what keeps a document that interleaves its
/// blocks from separating a shard's two specifications, and the opener's own
/// record is the only place that order is observable.
#[test]
fn a_shards_blocks_are_opened_together_before_the_next_shards() {
    let feeds = two_shard_feeds();
    let shards = shards_of(&feeds);
    let metrics = metrics_for(&feeds);
    let dir = TempStateDir::new("order");
    let eras = EraStore::open(dir.path()).expect("an era store");
    let ports = RecordingPorts::new(Arc::clone(&metrics));

    // The feed list is deliberately given interleaved: shard A's top-of-book,
    // shard A's depth, shard B's top-of-book, shard B's depth is already
    // shard-outer, so reorder it to interleave the shards and assert the
    // composition puts them back.
    let interleaved = vec![
        feeds[0].clone(),
        feeds[2].clone(),
        feeds[1].clone(),
        feeds[3].clone(),
    ];
    compose_feeds(&shards, &interleaved, &eras, &metrics, &ports).expect("composes");

    let asked = ports.asked();
    let first_shard: Vec<u8> = feeds
        .iter()
        .filter(|feed| feed.shard == shards[0])
        .map(|feed| feed.channel_id)
        .collect();
    assert_eq!(
        &asked[..first_shard.len()],
        &first_shard[..],
        "a document that interleaves its blocks separated a shard's \
         specifications: {asked:?}"
    );
}

/// The era file is per shard, and the composition is what asks for it.
///
/// One file per channel instance under the state directory, the default shard's
/// keeping the name it has always had. This is the third thing the composition
/// covers that nothing covered before: the store is real here, in a temporary
/// directory, because a fake would assert the fake.
#[test]
fn each_channel_instance_takes_its_own_era_file() {
    let feeds = two_shard_feeds();
    let shards = shards_of(&feeds);
    let metrics = metrics_for(&feeds);
    let dir = TempStateDir::new("order");
    let eras = EraStore::open(dir.path()).expect("an era store");
    let ports = RecordingPorts::new(Arc::clone(&metrics));

    compose_feeds(&shards, &feeds, &eras, &metrics, &ports).expect("composes");

    let mut written: Vec<String> = std::fs::read_dir(dir.path())
        .expect("readable")
        .map(|entry| {
            entry
                .expect("an entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .filter(|name| name.ends_with(".era"))
        .collect();
    written.sort();
    // Two shards of two specifications: four channel instances, four files, and
    // neither shard's pair shares one with the other's.
    assert_eq!(written.len(), 4, "{written:?}");
    assert_eq!(
        written
            .iter()
            .filter(|name| name.contains(harness::SHARD_A))
            .count(),
        2,
        "{written:?}"
    );
}

/// A shard the feed list does not mention is refused, naming it.
///
/// **This is the only way `StartupError::ShardWithNoFeed` can be reached.** No
/// document produces it and no resolved `Config` can either: `Config::shards()`
/// is the distinct shards *of the enabled blocks*, so the shard list and the
/// feed list cannot disagree there. The variant guards a refactor rather than a
/// state, and a variant nothing exercises is worse than no variant — so it is
/// exercised here, at the one altitude where the two lists arrive separately.
///
/// The alternative the refusal rejects is a skip, which would shift every later
/// shard's index one off the registry's.
#[test]
fn a_shard_with_no_block_is_refused_rather_than_skipped() {
    let feeds = two_shard_feeds();
    let mut shards = shards_of(&feeds);
    shards.push(ShardName::new("delta").expect("one lowercase path component"));
    let metrics = metrics_for(&feeds);
    let dir = TempStateDir::new("order");
    let eras = EraStore::open(dir.path()).expect("an era store");
    let ports = RecordingPorts::new(Arc::clone(&metrics));

    // `Feeds` is not `Debug` — it holds sockets — so the `Ok` side is discarded
    // by hand rather than through `expect_err`.
    let error = match compose_feeds(&shards, &feeds, &eras, &metrics, &ports) {
        Ok(_) => panic!("a shard with neither specification is not a shard"),
        Err(error) => error,
    };

    assert!(
        matches!(&error, StartupError::ShardWithNoFeed { shard } if shard == "delta"),
        "{error}"
    );
}

/// The era file's shard is one mapping, and it is the egress crate's.
///
/// `ShardName::era_shard` used to reimplement `Shard::resolve`, which had no
/// caller outside its own test — so the decision that the default shard
/// contributes no path component lived in two places. The mapping is what a
/// renamed era file costs: it reads as *no file*, resolves to the first era, and
/// a publisher on era 7 restarts on era 1 announcing nothing.
#[test]
fn the_default_shard_contributes_no_component_and_a_named_one_does() {
    let default = ShardName::default_shard();
    let alpha = ShardName::new("alpha").expect("one lowercase path component");

    assert_eq!(default.era_shard(), dz_publisher_egress::Shard::DEFAULT);
    assert_eq!(
        alpha.era_shard(),
        dz_publisher_egress::Shard::named("alpha")
    );
}

/// A send for a shard whose send paths this publisher does not hold is refused
/// **before the lowering**, and counted.
///
/// The registry and the send paths are indexed by the same `Config::shards()`,
/// so this state is one a refactor of either list produces and no document can.
/// The guard is what catches it, and this is where that is asserted.
///
/// # What this test does *not* cover, and the reason is worth stating
///
/// The four send sites used to `expect("checked above")` on the pipeline, and
/// the reviewer who found them was right that nothing at those sites states the
/// invariant keeping them safe. They are now counted refusals instead — but
/// **that change has no test that can fail**, and the revert was run to find
/// out: restoring the `expect` leaves this test passing, because the guard
/// returns `false` here and returns before the lowering ever runs.
///
/// Reaching an `expect` needs the guard to answer `true` *and* the pipeline to
/// be missing, which happens only for an instrument whose shard is `None` and
/// whose lowering succeeds. The registry owns the lowering's instrument table
/// and clears it with the slot, so the two cannot disagree through any public
/// path. The panic was unreachable and the refusal that replaces it is a latent
/// hazard removed rather than a behaviour changed.
#[test]
fn a_send_for_a_shard_with_no_pipeline_is_refused_before_the_lowering() {
    let feeds_list = two_shard_feeds();
    let metrics = metrics_for(&feeds_list);
    let shards = shards_of(&feeds_list);
    let ports = RecordingPorts::new(Arc::clone(&metrics));
    let dir = TempStateDir::new("no-pipeline");
    let eras = EraStore::open(dir.path()).expect("an era store");

    // Send paths for the **first** shard only.
    let first_only: Vec<Feed> = feeds_list
        .iter()
        .filter(|feed| feed.shard == shards[0])
        .cloned()
        .collect();
    let feeds = compose_feeds(&shards[..1], &first_only, &eras, &metrics, &ports)
        .expect("one shard composes");

    // A registry that knows **both**, which is the disagreement.
    let refdata = Registry::open(
        RegistryConfig {
            shards: shards
                .iter()
                .map(|shard| ShardConfig {
                    name: shard.as_str().to_owned(),
                    channel_id: feeds_list
                        .iter()
                        .find(|feed| &feed.shard == shard)
                        .expect("a shard came from a feed")
                        .channel_id,
                    source_id: feeds_list[0].source_id,
                    admits: dz_publisher_refdata::Admits::Any,
                })
                .collect(),
            selection: SelectionPolicy::new(8, 16, 8).expect("a coherent policy"),
            schedule: CycleSchedule::new(Duration::from_secs(30), 1232, 1),
            forget_delisted_after: None,
            id_allocation: dz_publisher_refdata::IdAllocation::Sequential,
            identity: dz_publisher_refdata::Identity::Symbol,
            venue_keys: dz_publisher_refdata::VenueKeys::Symbol,
        },
        MemoryStore::new(),
        ManualClock::at_unix_ns(1_700_000_000_000_000_000),
    )
    .expect("a registry");

    let mut publisher = Publisher::new(
        Arc::clone(&metrics),
        refdata,
        ManualClock::at_unix_ns(1_700_000_000_000_000_000),
        feeds,
        Duration::from_secs(3_600),
    );

    // Admitted on the second shard, whose send paths this publisher does not
    // hold.
    let mut adapter = FakeAdapter::on_shards(&[("B-D", harness::SHARD_B)]);
    assert!(publisher.poll_listings(&mut adapter));
    let on_b = adapter.handles()[0];

    let before = publisher.unroutable();
    publisher.arrive(quote(on_b, 1));

    assert_eq!(
        publisher.unroutable(),
        before + 1,
        "a send for a shard with no pipeline has to be refused and counted"
    );
}

/// A shard holds one depth feed, and a second depth block on it is refused
/// by name rather than replacing the first.
///
/// No resolved document reaches this: the load refuses the shard first. It is
/// asserted here because an invariant no document can violate is one a later
/// refactor can, and the composition would otherwise publish one depth feed
/// and drop the other with no word.
///
/// **The revert:** in `compose_feeds`, let the second depth block replace the
/// first. The composition succeeds with one depth feed on the shard.
#[test]
fn a_shard_holds_no_second_depth_feed() {
    let order = Feed {
        spec: FeedSpec::MarketByOrder,
        channel_id: 7,
        mktdata_port: 30041,
        refdata_port: 30042,
        snapshot_port: Some(30043),
        ..harness::depth_feed()
    };
    let feeds = vec![harness::feed(), harness::depth_feed(), order];
    let shards = shards_of(&feeds);
    let metrics = metrics_for(&feeds);
    let dir = TempStateDir::new("two-depth");
    let eras = EraStore::open(dir.path()).expect("an era store");
    let ports = RecordingPorts::new(Arc::clone(&metrics));

    let Err(error) = compose_feeds(&shards, &feeds, &eras, &metrics, &ports) else {
        panic!("a shard composed with two depth feeds");
    };
    assert!(
        matches!(
            &error,
            StartupError::TwoDepthFeedsOnOneShard {
                shard,
                first: "market-by-price",
                second: "market-by-order",
            } if shard == "default"
        ),
        "{error}"
    );
    // Refused before the second depth block's ports were opened.
    assert_eq!(
        ports.asked(),
        [harness::CHANNEL_ID, harness::DEPTH_CHANNEL_ID]
    );

    // Top-of-book and market-by-order on one shard compose, and the depth
    // slot holds the order feed.
    let feeds = vec![harness::feed(), feeds[2].clone()];
    let metrics = metrics_for(&feeds);
    let ports = RecordingPorts::new(Arc::clone(&metrics));
    let composed = compose_feeds(&shards_of(&feeds), &feeds, &eras, &metrics, &ports)
        .expect("top-of-book and one depth feed");
    let shard = composed.shard(0).expect("one shard");
    assert!(shard.top_of_book().is_some());
    assert!(shard.market_by_order().is_some());
    assert!(shard.market_by_price().is_none());
}

/// An order-intent block composes into the shard's order-intent slot with its
/// two ports and an era of its own: `order-intent.era`, keyed by the
/// specification, so it neither takes another feed's `Reset Count` nor hands
/// its own to one. Its pipeline has no snapshot port role.
///
/// **The revert:** compose it with `begin_era::<TopOfBook>`. The era file is
/// `top-of-book.era`.
#[test]
fn an_order_intent_block_composes_two_ports_and_its_own_era() {
    let feeds = vec![harness::order_intent_feed()];
    let shards = shards_of(&feeds);
    let metrics = metrics_for(&feeds);
    let dir = TempStateDir::new("order-intent");
    let eras = EraStore::open(dir.path()).expect("an era store");
    let ports = RecordingPorts::new(Arc::clone(&metrics));

    let composed =
        compose_feeds(&shards, &feeds, &eras, &metrics, &ports).expect("an intent shard composes");
    let shard = composed.shard(0).expect("one shard");
    let intent = shard.order_intent().expect("the order-intent slot");
    assert!(shard.top_of_book().is_none() && shard.depth().is_none());
    assert_eq!(intent.spec(), FeedSpec::OrderIntent);
    assert_eq!(intent.channel_id(), harness::INTENT_CHANNEL_ID);
    assert!(composed.carries_order_intent());
    assert!(composed.order_intent_on(0).is_some());

    let mut roles: Vec<dz_edge_core::PortRole> = intent
        .route_states()
        .iter()
        .map(|sink| sink.port_role)
        .collect();
    roles.dedup();
    assert_eq!(
        roles,
        [
            dz_edge_core::PortRole::Mktdata,
            dz_edge_core::PortRole::Refdata
        ],
        "no snapshot egress"
    );

    let written: Vec<String> = std::fs::read_dir(dir.path())
        .expect("readable")
        .map(|entry| {
            entry
                .expect("an entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .filter(|name| name.ends_with(".era"))
        .collect();
    assert_eq!(written, ["order-intent.era"]);
}

/// Order-intent on a second shard does not compose, whatever reaches
/// `compose_feeds`: the refusal names both shards, and it comes before the
/// second shard's order-intent ports open, as a second depth block's does.
/// A document stating it is refused at load; this holds a composition that
/// does not come from one.
///
/// **The revert:** drop the order-intent check from `compose_feeds`.
/// `Feeds::push` still refuses the second shard, but only after its ports
/// were opened.
#[test]
fn a_second_order_intent_shard_does_not_compose() {
    let feeds = vec![
        Feed {
            shard: ShardName::new(harness::SHARD_A).expect("one path component"),
            ..harness::order_intent_feed()
        },
        Feed {
            shard: ShardName::new(harness::SHARD_B).expect("one path component"),
            mktdata_port: harness::SHARD_B_MKTDATA_PORT,
            refdata_port: harness::SHARD_B_REFDATA_PORT,
            ..harness::order_intent_feed()
        },
    ];
    let shards = shards_of(&feeds);
    let metrics = metrics_for(&feeds);
    let dir = TempStateDir::new("two-order-intent");
    let eras = EraStore::open(dir.path()).expect("an era store");
    let ports = RecordingPorts::new(Arc::clone(&metrics));

    let Err(error) = compose_feeds(&shards, &feeds, &eras, &metrics, &ports) else {
        panic!("order-intent composed on two shards");
    };
    assert!(
        matches!(
            &error,
            StartupError::OrderIntentOnTwoShards { first_shard, second_shard }
                if first_shard == harness::SHARD_A && second_shard == harness::SHARD_B
        ),
        "{error}"
    );
    assert_eq!(
        ports.asked(),
        [harness::INTENT_CHANNEL_ID],
        "the second shard's ports opened"
    );
}
