//! A publisher that actually sends, over a real socket, to a real group.
//!
//! Everything else in this workspace is tested against fakes: sockets behind
//! traits, injected clocks, recording sinks. That is deliberate and it is what
//! makes the suite run unprivileged with no network — but it means thirteen
//! commits of tests are a hypothesis until a byte leaves a socket.
//!
//! This is the byte. It composes the real runtime over real
//! `MulticastTransmitter`s, publishes a known set of events, and exits. What
//! reads the other end is not this crate's business: `examples/loopback.sh`
//! points the repository's Go subscriber at it, which makes the check
//! cross-language rather than an agreement between our own encoder and decoder.
//!
//! ```text
//! cargo run -p dz-publisher-runtime --example loopback_publisher -- \
//!     --group 233.252.0.9 --mktdata-port 41003 --refdata-port 41004
//! ```
//!
//! With `--market-by-order`, the same adapter also feeds a market-by-order
//! block on the same shard: orders, an execution with its trade, a cancel, a
//! batch boundary, and one order snapshot, on three more ports
//! (`--order-mktdata-port`, `--order-refdata-port`, `--order-snapshot-port`).
//! The document and the adapter are in `loopback/document.rs`, which
//! `tests/order_feed.rs` runs over recording sinks.
//!
//! With `--order-intent`, the document is one order-intent block, alone, and
//! the adapter states the feed's eight canonical intents on
//! `--intent-mktdata-port` and `--intent-refdata-port`: what leaves the socket
//! is the golden vectors' bytes. No Go reader exists for this feed yet, so
//! `loopback.sh` does not read it; `tests/order_intent.rs` runs the same
//! document over recording sinks.
//!
//! With `--perp-stats`, the document is one perp-stats block, alone on its
//! shard, and the adapter states one poll's full pass of a dozen perpetuals,
//! some values absent, on `--perp-stats-mktdata-port` and
//! `--perp-stats-refdata-port`. No Go reader exists for this feed either;
//! `tests/perp_stats.rs` runs the same document over recording sinks. The
//! example hands the adapter its payload directly: a real upstream for this
//! feed takes its request in a `POST` body, which the polled transport does
//! not send yet.

use std::net::{Ipv4Addr, SocketAddrV4};
use std::sync::Arc;
use std::time::Duration;

use dz_adapter_core::{Adapter, AssetClass, Payload};
use dz_edge_core::PortRole;
use dz_publisher_egress::{
    EgressPolicy, EraStore, FailureScope, KernelRoute, MulticastTransmitter, Tee, DEFAULT_TTL,
};
use dz_publisher_metrics::{PublisherMetrics, PublisherMetricsConfig};
use dz_publisher_refdata::{
    Admits, CycleSchedule, FileStore, Registry, RegistryConfig, SelectionPolicy, ShardConfig,
};
use dz_publisher_runtime::config::{Feed, ShardName};
use dz_publisher_runtime::pipeline::{Port, Ports};
use dz_publisher_runtime::{compose_feeds, Exit, PortOpener, Publisher, StartupError, SystemClock};

#[path = "loopback/document.rs"]
mod document;

use document::{Destinations, Fixture, Form, CHANNEL_ID, INSTRUMENT_ID};

/// Opens each block's port roles as real transmitters, pinned to one source
/// address, each in a fan-out of its own.
struct Transmitters {
    policy: EgressPolicy,
    metrics: Arc<PublisherMetrics>,
}

impl PortOpener for Transmitters {
    fn open(&self, feed: &Feed) -> Result<Ports, StartupError> {
        let open = |name: &'static str, role: PortRole, port: u16| -> Result<Port, StartupError> {
            let transmitter = MulticastTransmitter::open(
                name,
                &self.policy,
                SocketAddrV4::new(feed.group, port),
                role,
                FailureScope::Process,
                &KernelRoute,
                feed.send_buffer_bytes,
            )?;
            let endpoint = transmitter.endpoint();
            let mut fan_out = Tee::new(feed.spec.as_str(), role, Arc::clone(&self.metrics));
            fan_out.add(Box::new(transmitter));
            Ok(Port {
                endpoint,
                sink: fan_out,
            })
        };
        Ok(Ports {
            mktdata: open("mktdata", PortRole::Mktdata, feed.mktdata_port)?,
            refdata: open("refdata", PortRole::Refdata, feed.refdata_port)?,
            snapshot: feed
                .snapshot_port
                .map(|port| open("snapshot", PortRole::Snapshot, port))
                .transpose()?,
        })
    }
}

fn arg(name: &str) -> Option<String> {
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        if a == name {
            return args.next();
        }
    }
    None
}

fn port(name: &str, default: u16) -> Result<u16, Box<dyn std::error::Error>> {
    Ok(arg(name).map_or(Ok(default), |value| value.parse())?)
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let group: Ipv4Addr = arg("--group")
        .unwrap_or_else(|| "233.252.0.9".to_string())
        .parse()?;
    let form = if std::env::args().any(|a| a == "--perp-stats") {
        Form::PerpStats
    } else if std::env::args().any(|a| a == "--order-intent") {
        Form::OrderIntent
    } else if std::env::args().any(|a| a == "--market-by-order") {
        Form::WithOrders
    } else {
        Form::TopOfBook
    };
    let to = Destinations {
        group,
        mktdata_port: port("--mktdata-port", 41003)?,
        refdata_port: port("--refdata-port", 41004)?,
        order_mktdata_port: port("--order-mktdata-port", 41005)?,
        order_refdata_port: port("--order-refdata-port", 41006)?,
        order_snapshot_port: port("--order-snapshot-port", 41007)?,
        intent_mktdata_port: port("--intent-mktdata-port", 41008)?,
        intent_refdata_port: port("--intent-refdata-port", 41009)?,
        perp_stats_mktdata_port: port("--perp-stats-mktdata-port", 41010)?,
        perp_stats_refdata_port: port("--perp-stats-refdata-port", 41011)?,
    };
    let state_dir = arg("--state-dir").unwrap_or_else(|| {
        std::env::temp_dir()
            .join(format!("dz-loopback-{}", std::process::id()))
            .to_string_lossy()
            .into_owned()
    });

    let feeds = document::feeds(form, to);
    let first = feeds[0].clone();
    let source_id = first.source_id;
    let clock = SystemClock::default();
    let mut port_roles: Vec<PortRole> = Vec::new();
    for feed in &feeds {
        for role in feed.spec.port_roles() {
            if !port_roles.contains(role) {
                port_roles.push(*role);
            }
        }
    }
    let channels: Vec<dz_publisher_metrics::ChannelLabels<'_>> = feeds
        .iter()
        .map(|feed| dz_publisher_metrics::ChannelLabels {
            source_id: source_id.get(),
            feed: feed.spec.as_str(),
            channel_id: feed.channel_id,
            shard: feed.shard.as_str(),
        })
        .collect();
    let metrics = Arc::new(PublisherMetrics::new(&PublisherMetricsConfig {
        venue: "loopback",
        source_ids: &[source_id.get()],
        port_roles: &port_roles,
        connections: &["fixture"],
        channels: &channels,
        ingress_message_types: &["fixture"],
    }));

    // **Pinned, and a real run is what showed why.** Left unpinned, the
    // transmitter resolves its source address off the route to the group —
    // which is the discipline, and on this host that route leaves by the
    // default interface. A subscriber joined on loopback then hears nothing,
    // and the publisher reports a clean teardown, because nothing in the send
    // path is wrong: the two ends simply chose different interfaces. That is
    // the failure mode the pin exists for, and it is invisible to every test
    // that holds a fake socket.
    let pin: Ipv4Addr = arg("--pin")
        .unwrap_or_else(|| "127.0.0.1".to_string())
        .parse()?;
    let policy = EgressPolicy {
        pin: Some(pin),
        // No prefix declared: this is a loopback group, and the invariant a
        // prefix enforces is about a production route.
        expected_prefix: None,
        // One hop, which is the whole of what a subscriber on this host needs.
        // A hop count is a `NonZeroU8`: the constant is one, and a composed
        // zero does not compile.
        ttl: DEFAULT_TTL,
    };

    // One shard, no shard named: the default shard's era files, which for
    // top-of-book is the file this example has always written.
    let eras = EraStore::open(&state_dir)?;
    eprintln!("state {state_dir}");
    let composed = compose_feeds(
        &[ShardName::default_shard()],
        &feeds,
        &eras,
        &metrics,
        &Transmitters {
            policy,
            metrics: Arc::clone(&metrics),
        },
    )?;

    let registry = Registry::open(
        RegistryConfig {
            // The shard a document naming none resolves to, and the only one
            // this example carries. Perpetuals only under perp-stats, as the
            // runtime states it for that feed.
            shards: vec![ShardConfig {
                admits: if form == Form::PerpStats {
                    Admits::Only(AssetClass::PerpetualFuture)
                } else {
                    Admits::Any
                },
                ..ShardConfig::default_shard(CHANNEL_ID, source_id)
            }],
            // Room for the perp-stats form's dozen at the first poll.
            selection: SelectionPolicy::new(16, 32, 16)?,
            schedule: CycleSchedule::new(first.definition_cycle, 1232, 1),
            forget_delisted_after: None,
            id_allocation: dz_publisher_refdata::IdAllocation::Sequential,
            identity: dz_publisher_refdata::Identity::Symbol,
            venue_keys: dz_publisher_refdata::VenueKeys::Symbol,
        },
        FileStore::new(&state_dir),
        clock.clone(),
    )?;

    let mut publisher = Publisher::new(
        Arc::clone(&metrics),
        registry,
        clock.clone(),
        composed,
        first.idle_guard,
    );

    let mut adapter = Fixture::new(form);

    // Admit the instrument, then let the definition cycle put its definition on
    // refdata before the quotes reference it — a subscriber that saw a quote for
    // an `Instrument ID` it holds no definition for has nothing to resolve.
    publisher.poll_listings(&mut adapter);
    for _ in 0..40 {
        if publisher.tick().is_some() {
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }

    // A poll's receive stamp is its fetch time, which perp-stats publishes
    // as `Source Timestamp`; the other forms ignore it.
    let recv_ts_ns = if form == Form::PerpStats {
        dz_publisher_refdata::Clock::unix_ns(&clock)
    } else {
        0
    };
    let payload = Payload {
        bytes: b"go",
        recv_ts_ns,
        connection: dz_adapter_core::ConnectionId::new("fixture"),
    };
    // `Publisher` is itself the `EventSink`, so this is the whole ingress
    // path with the transport removed: bytes in, datagrams out.
    adapter.on_payload(&payload, &mut publisher)?;
    // What the driver says when the input has nothing more ready.
    dz_adapter_core::EventSink::drained(&mut publisher);
    // One order snapshot, so the snapshot port carries a group a subscriber
    // can bootstrap from.
    if let (Form::WithOrders, Some(instrument)) = (form, adapter.handle()) {
        let captured = publisher.snapshot(&adapter, instrument)?;
        eprintln!(
            "order snapshot: {} orders anchored at {}",
            captured.count, captured.anchor_seq
        );
    }
    for _ in 0..8 {
        // A guard firing here is the run reporting itself, so it ends the loop
        // rather than being discarded.
        if publisher.tick().is_some() {
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }

    let teardown = publisher.shut_down(Exit::Signal);
    eprintln!(
        "sent instrument_id {INSTRUMENT_ID}; teardown {:?}",
        teardown.steps()
    );
    Ok(())
}
