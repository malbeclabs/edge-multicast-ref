//! `run`: the entry point a venue's `main` calls, and the only place in this
//! crate that opens anything.
//!
//! Everything above this module is composed from arguments and takes its time
//! from an injected clock, which is what makes the wiring testable with no
//! socket, no filesystem, no privilege and no sleep. This module is where the
//! real implementations are supplied — a state directory, an era file, two
//! multicast sockets, a metrics endpoint, a signal handler and a tokio runtime —
//! and it decides nothing that the composed publisher does not already decide.
//!
//! # Two futures, one task, and why the runtime is current-thread
//!
//! The publisher has to do two things at once: drive the transport, and tick.
//! [`Driver::run`](dz_ingress_core::Driver::run) borrows the adapter and the
//! event sink for as long as it runs, so the tick cannot hold either — and the
//! composed publisher is deliberately not `Send`, because
//! [`DatagramSink`](dz_publisher_egress::DatagramSink) has no `Send` bound and a
//! socket does not need to move between threads.
//!
//! So both run as futures in one task on a current-thread runtime, and they
//! reach the publisher through a [`RefCell`] and the adapter through a
//! [`Mutex`]. One task means one input that stays ready could hold it, so each
//! driver ends its turn after
//! [`TURN_BUDGET`](dz_ingress_core::TURN_BUDGET) and yields, and the loop in
//! [`crate::inline`] reads the clock to check whether the tick is due before
//! every driver's turn. The tick body therefore starts within one turn of the
//! moment it is due, however many inputs are ready. That is sound for one specific reason and it is a reason worth
//! stating: **neither borrow is ever held across an `await`.** Every
//! [`EventSink`] method and every tick body is synchronous, and the awaiting —
//! the receive, the send, the sleep — happens with nothing borrowed. A borrow
//! held across an await here would be a panic at runtime rather than a
//! compile error, which is the cost of this shape and the reason it is
//! confined to this module.
//!
//! # The second input model
//!
//! A venue composed with [`Venue::threaded`](crate::Venue::threaded) is not
//! driven this way. Its connections run on a worker pool and decode there, and
//! this task keeps only the publisher, the tick and a queue it drains: see
//! [`crate::threaded`]. Everything above the transport — the composition, the
//! tick body, the guards and the ordered teardown — is shared.

use std::cell::RefCell;
use std::collections::HashMap;
use std::ffi::{OsStr, OsString};
use std::net::SocketAddrV4;
use std::os::unix::ffi::OsStrExt as _;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dz_adapter_core::{
    Adapter, AdapterError, AssetClass, ConnectionId, DepthBound, Desync, DisconnectReason, Event,
    EventSink, InstrumentRef, ListingSink, OrderSnapshotSink, ParseError, Payload, SnapshotSink,
    UpstreamSink, VenueTimestampKind,
};
use dz_edge_core::{PortRole, MAX_DATAGRAM_SIZE};
use dz_edge_mbo::MarketByOrder;
use dz_edge_mbp::MarketByPrice;
use dz_edge_order_intent::OrderIntent;
use dz_edge_perp_stats::PerpStatsFeed;
use dz_edge_tob::TopOfBook;
use dz_ingress_core::Input;
use dz_publisher_egress::{
    EraStore, FailureScope, KernelRoute, MulticastTransmitter, ReferenceStream, RouteLookup,
    RouteState, SendBuffer, Tee, SEND_BUFFER_CAP,
};
use dz_publisher_lowering::LoweringError;
use dz_publisher_metrics::{PublisherMetrics, PublisherMetricsConfig};
use dz_publisher_refdata::{
    Admits, CycleSchedule, FileStore, IdAllocation, MovedId, Registry, RegistryConfig, ShardConfig,
    StateStore, UnavailableId,
};

use crate::clock::{Clock, SystemClock};
use crate::config::{Config, Feed, FeedSpec, ShardName, Source, SourceRole};
use crate::depth::DepthPipeline;
use crate::error::StartupError;
use crate::guard::Exit;
use crate::observer::MetricsObserver;
use crate::pipeline::{FeedPipeline, Port, Ports, RouteSink};
use crate::publisher::{Feeds, Publisher, ShardFeeds, SnapshotError};
use crate::replay::{RecordedClock, RecordedTickSource, Recording, ReplayInput};
use crate::{AdapterContext, AdapterRegistry};

/// How often the tick body runs.
///
/// A constant, not a key: every cadence the tick serves is read off the clock as
/// a debt rather than counted in ticks, so this value changes only how promptly
/// a due thing happens and never how much of it happens. Ten milliseconds is
/// well below the shortest cadence the design's own configuration states.
///
/// It is not the process's snapshot serving rate, which it once was: the tick
/// body took at most one periodic snapshot, so a hundred a second was the
/// ceiling for every channel together. A tick now takes as many as the
/// rotations have due and the process's byte budget allows, and this value
/// only sizes the budget's one-tick share. See [`crate::budget`].
///
/// Defined from [`dz_adapter_core::TICK_INTERVAL`], because the tick is also
/// when [`Adapter::on_tick`] is called and that rate is part of the adapter's
/// contract. The re-lowering links the adapter crate and not this one, so the
/// value lives there.
pub const TICK: Duration = dz_adapter_core::TICK_INTERVAL;

/// The most datagrams one definition tick may emit.
///
/// One, which is the smallest schedule that makes progress and the strongest
/// form of the anti-burst rule: the reference-data specification forbids
/// emitting the published set as a single burst, and one datagram per tick
/// cannot approximate one. A stall therefore degrades into a denser lap rather
/// than a spike, which is what
/// [`CycleSchedule`](dz_publisher_refdata::CycleSchedule) is built to do.
const MAX_DEFINITION_DATAGRAMS_PER_TICK: usize = 1;

/// What `--help` says, and what every refusal from the command-line reader
/// names.
///
/// Every accepted form, including both spellings of the two flags that publish
/// nothing: a reader that refuses an option by name is only half an answer if
/// the message does not also say what it would have taken.
const USAGE: &str = "usage: <publisher> [--config] <config.toml> | --version|-V | --help|-h";

/// The version [`run`] reports: this crate's own.
///
/// **The only compile-time version read in this module, and a test holds it at
/// one.** `CARGO_PKG_VERSION` expands to the version of the crate being
/// compiled, which here is the runtime and never the venue binary that links
/// it — so a venue that wants its own number reports it through
/// [`run_with_version`], and whatever is reported reaches stdout and
/// `dz_publisher_build_info` as one argument. Two reads of a version in this
/// file would be two answers to one question, and the one an operator compares
/// against a pin would be whichever they happened to ask.
const RUNTIME_VERSION: &str = env!("CARGO_PKG_VERSION");

/// Run a publisher, reporting this crate's version as the build's.
///
/// The whole of a venue's `main`:
///
/// ```no_run
/// # use dz_publisher_runtime::{AdapterRegistry, Venue};
/// fn main() -> std::process::ExitCode {
///     dz_publisher_runtime::run(AdapterRegistry::new().with("a-venue", |_cx| {
///         unimplemented!("the venue's adapter and its transport")
///     }))
/// }
/// ```
///
/// Reads the configuration path from the command line, composes everything, and
/// returns only when a guard fires, a signal arrives, or the upstream turns out
/// to be unusable. A startup failure is printed and returns
/// [`ExitCode::FAILURE`]; every one of them names what would have been accepted.
///
/// `--version` answers with this crate's own version, which is the runtime's
/// number and not the linking binary's. A venue whose deployment pins its own
/// version passes it: see [`run_with_version`].
pub fn run(registry: AdapterRegistry) -> ExitCode {
    run_with_version(RUNTIME_VERSION, registry)
}

/// Run a publisher that answers `--version` with `version`.
///
/// The whole of a venue's `main`, where the version a deployment pins is the
/// venue binary's:
///
/// ```no_run
/// # use dz_publisher_runtime::{AdapterRegistry, Venue};
/// fn main() -> std::process::ExitCode {
///     dz_publisher_runtime::run_with_version(
///         env!("CARGO_PKG_VERSION"),
///         AdapterRegistry::new().with("a-venue", |_cx| {
///             unimplemented!("the venue's adapter and its transport")
///         }),
///     )
/// }
/// ```
///
/// Everything [`run`] does, and `version` is the one string two consumers read
/// the build's identity from:
///
/// - `--version` and `-V` write it to **stdout**, alone, on one line, and exit
///   0. Exactly the pinned version and nothing else, because both consumers
///   compare rather than parse: a configuration-management role runs the binary
///   to decide whether it already has the build it wants, and a release
///   workflow checks that the asset it is about to publish is the tag it is
///   naming. That comparison is against `vMAJOR.MINOR.PATCH` with the `v`
///   removed — the string `RELEASING.md` calls the tag — so a decorated line
///   would oblige both of them to pick a field out of it, and a field position
///   is a format that drifts.
/// - `dz_publisher_build_info{version}` carries the same argument, so the
///   number a scrape reports and the number the binary answers with cannot
///   disagree. The commit and the toolchain on that gauge stay compile-time
///   environment reads, which is where a build stamps them.
pub fn run_with_version(version: &str, registry: AdapterRegistry) -> ExitCode {
    // Once, for both answers: what stdout says and what the gauge carries are
    // the same string, so it is read and trimmed once rather than twice.
    let version = reported_version(version);
    let path = match invocation(std::env::args_os().skip(1)) {
        Ok(Invocation::Version) => {
            print!("{}", version_stdout(version));
            return ExitCode::SUCCESS;
        }
        // Asking what the accepted forms are is not a failure to name one, and
        // the answer goes where an answer goes.
        Ok(Invocation::Help) => {
            println!("{USAGE}");
            return ExitCode::SUCCESS;
        }
        Ok(Invocation::Config(path)) => path,
        Err(error) => return report_refusal(&error),
    };
    match start(version, path, &registry) {
        Ok(exit) => {
            eprintln!("dz-publisher-runtime: exiting because of {exit}");
            match exit {
                // A signal is the operator asking, and an orderly answer to it
                // is a success. Everything else is this publisher reporting that
                // it could not go on, and a supervisor should see that.
                Exit::Signal => ExitCode::SUCCESS,
                Exit::IdleGuard | Exit::ConsistencyGuard(_) => ExitCode::FAILURE,
            }
        }
        Err(error) => report_refusal(&error),
    }
}

/// Print a refusal, with its causes, and fail.
fn report_refusal(error: &StartupError) -> ExitCode {
    eprintln!("dz-publisher-runtime: {error}");
    let mut next = std::error::Error::source(error);
    while let Some(cause) = next {
        eprintln!("  caused by: {cause}");
        next = cause.source();
    }
    ExitCode::FAILURE
}

/// What a build reports when it was handed no version.
///
/// A literal, and never an empty string — the rule the recorder's identity
/// module states about an unstamped commit, for the same reason: an empty line
/// on stdout reads as a flag that half works, while this one reads as an answer
/// and fails a comparison against any pin.
const UNKNOWN_VERSION: &str = "unknown";

/// The version this process reports, out of what the caller handed over.
///
/// Trimmed, because the string is written into stdout as given and surrounding
/// whitespace is a difference no pin carries. Empty is
/// [`UNKNOWN_VERSION`]: the argument is a caller's value, so a venue that
/// assembles it from an environment its build did not set passes nothing at
/// all, and nothing at all must not print as a blank line and reach the gauge
/// as a blank label.
///
/// **A value carrying a line break is [`UNKNOWN_VERSION`] for the same
/// reason.** [`run_with_version`] promises stdout exactly one line, and a
/// caller that assembled its argument out of a command's whole output hands
/// over something that would print as two — a first line a comparison passes
/// on and a second nobody pinned. One line that fails every comparison is an
/// answer; two lines are a contract broken for every consumer of the flag, and
/// a label a scrape splits on.
fn reported_version(version: &str) -> &str {
    let named = version.trim();
    if named.is_empty() || named.contains(['\n', '\r']) {
        UNKNOWN_VERSION
    } else {
        named
    }
}

/// Exactly what `--version` writes to stdout.
///
/// The version and a newline, and nothing else. A function rather than a
/// `println!` at the call site because the format *is* the contract here — a
/// consumer's whole use of this flag is comparing the output against a pinned
/// string — so it is a value a test reads back rather than a literal inside a
/// branch no test enters.
fn version_stdout(version: &str) -> String {
    format!("{version}\n")
}

/// What the command line asked for.
#[derive(Debug, PartialEq, Eq)]
enum Invocation {
    /// Report the version and exit. Publishes nothing, binds nothing, and reads
    /// no configuration file: it is asked of a binary that is not running.
    Version,
    /// Print [`USAGE`] and exit. Publishes nothing, for the same reason.
    Help,
    /// Load this configuration and publish.
    Config(PathBuf),
}

/// The option that names the configuration document.
///
/// A constant because the places that have to agree on it are no longer one:
/// the two spellings [`option_value`] reads, and the refusal that names the
/// option back to an operator.
const CONFIG_OPTION: &str = "--config";

/// The value `option` was given, in whichever spelling it was written.
///
/// `None` when this argument is not that option at all, which is what lets the
/// caller go on to the next thing an argument can be.
///
/// `--config /etc/dz/publisher.toml` takes the next argument; the `=`-joined
/// `--config=/etc/dz/publisher.toml` carries its own value, and carries it to
/// the end of the argument — nothing is split on a second `=`, so a path that
/// contains one arrives whole.
///
/// # Errors
///
/// [`StartupError::OptionNeedsValue`], naming the option, when the value is not
/// there: either the option ended the command line, or the `=` did. Both are an
/// operator who meant to name a document, and naming the option is the only
/// answer that says so — an empty path opened as a file would report the
/// failure one step away from the mistake.
fn option_value<I: Iterator<Item = OsString>>(
    arg: &OsString,
    option: &'static str,
    rest: &mut I,
) -> Result<Option<OsString>, StartupError> {
    let needs_value = || StartupError::OptionNeedsValue {
        option,
        usage: USAGE,
    };
    if arg.as_os_str() == OsStr::new(option) {
        return rest.next().ok_or_else(needs_value).map(Some);
    }
    // Bytes rather than a string, because a configuration path is a path and
    // not text: an argument this process cannot decode is still a file it can
    // open, and `to_string_lossy` would hand `Config::load` a name with
    // replacement characters in it.
    let bytes = arg.as_os_str().as_encoded_bytes();
    let joined = option.len() + 1;
    if bytes.len() < joined || !bytes.starts_with(option.as_bytes()) || bytes[option.len()] != b'='
    {
        return Ok(None);
    }
    let value = OsStr::from_bytes(&bytes[joined..]);
    if value.is_empty() {
        return Err(needs_value());
    }
    Ok(Some(value.to_os_string()))
}

/// Read the invocation out of the arguments after the program name.
///
/// **The arguments are read in order, and the first decisive one answers.** A
/// reader that took only the first would start a publisher for
/// `<publisher> --config publisher.toml --version` — binding transmitters and
/// putting datagrams on a group in answer to a question about a string — and
/// that ordering is the one a unit file writes, because the recorder beside
/// this takes it.
///
/// Decisive cuts both ways, and deliberately. `--version` and `--help` are
/// answered from the flag itself, so what follows one is not read:
/// `<publisher> --version --verison` prints the version, because a deployment
/// asking a binary what it is needs an answer and not a verdict on the rest of
/// the line — the same choice the recorder makes. A refusal reached first wins
/// for the same reason: `<publisher> --verison --version` reports the
/// misspelling, because by then the misspelling is what has been read.
///
/// **An option this reader does not know is refused by name.** Anything left to
/// fall through to the path branch becomes a filename, so a misspelled flag — or a
/// flag this reader has not been taught — fails as a configuration file that
/// could not be opened, named `--whatever-it-was`. That is a true statement
/// about a file nobody meant and it says nothing about the command line, which
/// is the one thing wrong with it.
///
/// **An option that takes a value is read in both spellings.**
/// `--config=/etc/dz/publisher.toml` names the same document as
/// `--config /etc/dz/publisher.toml`, and a unit file is as likely to carry
/// either: refusing the joined form would report a known option as one this
/// publisher does not know, which is the misdiagnosis-by-one-step the refusal
/// above exists to remove. Both spellings go through [`option_value`], so an
/// option added to this reader is taught both at once.
///
/// A leading `-` is what makes an argument an option here, so a real file is
/// still named bare: only a path that begins with a dash has to be written
/// `--config -weird-name` or `./-weird-name`. The value after `--config` is
/// taken as written, dash or no dash, because naming it after the option is
/// what says it is a path — and so is the value after `--config=`, up to the
/// end of the argument, so a path of its own containing an `=` survives.
fn invocation<I: IntoIterator<Item = OsString>>(args: I) -> Result<Invocation, StartupError> {
    let mut path: Option<PathBuf> = None;
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        if arg == "--help" || arg == "-h" {
            return Ok(Invocation::Help);
        }
        if arg == "--version" || arg == "-V" {
            return Ok(Invocation::Version);
        }
        if let Some(named) = option_value(&arg, CONFIG_OPTION, &mut args)? {
            name_config_path(&mut path, named)?;
            continue;
        }
        if arg.as_os_str().as_encoded_bytes().starts_with(b"-") {
            return Err(StartupError::UnknownOption {
                option: arg.to_string_lossy().into_owned(),
                usage: USAGE,
            });
        }
        name_config_path(&mut path, arg)?;
    }
    path.map(Invocation::Config)
        .ok_or(StartupError::NoConfigPath { usage: USAGE })
}

/// Record the configuration file, refusing a second one.
///
/// A publisher reads one document, so two named on one command line is a
/// question about which — and dropping either of them answers it silently. A
/// unit file edited to point at a new document while the old argument stayed
/// behind is how both get named, and the reading that keeps running is the one
/// nobody meant to keep.
fn name_config_path(path: &mut Option<PathBuf>, named: OsString) -> Result<(), StartupError> {
    match path {
        Some(first) => Err(StartupError::TwoConfigPaths {
            first: first.display().to_string(),
            second: named.to_string_lossy().into_owned(),
            usage: USAGE,
        }),
        None => {
            *path = Some(PathBuf::from(named));
            Ok(())
        }
    }
}

/// Everything `run_with_version` does once the command line is understood, with
/// the failure typed.
fn start(version: &str, path: PathBuf, registry: &AdapterRegistry) -> Result<Exit, StartupError> {
    let config = Config::load(path)?;
    compose_and_run(version, registry, config)
}

fn compose_and_run(
    version: &str,
    registry: &AdapterRegistry,
    config: Config,
) -> Result<Exit, StartupError> {
    // The first block, for what the document states once for the process:
    // `definition_cycle` and `idle_guard`, which `Document::resolve` has
    // checked every block agrees on. Not the `Source ID`, which is each
    // shard's; see `shard_configs` and `Config::source_ids`.
    let identity = config
        .feeds
        .first()
        .ok_or(StartupError::NoEnabledFeed)?
        .clone();

    // The adapter first, because its declarations are what make two metric
    // label sets knowable at startup: the connection names, so that the
    // `connection_state == 0` alert can fire on a publisher whose upstream never
    // came up at all, and the upstream message types, so that no panel is blank
    // because a message has not arrived yet.
    // The feeds go with it, because whether this adapter can serve them is a
    // question only the adapter can answer: a depth feed obliges
    // `Adapter::snapshot`, and an adapter that holds no book has to be able to
    // refuse that at startup rather than publish deltas no subscriber can apply.
    let feed_specs = config.feed_specs();
    let cx = AdapterContext::new(
        &config.adapter,
        config.ingress_kind,
        &config.venue,
        &config.sources,
        &feed_specs,
    );
    let venue = registry.open(&cx)?;
    check_sources(&config, &venue)?;
    // The worker count sizes threads only the threaded model has.
    if let (None, Some(threads)) = (&venue.threaded, config.decode_threads) {
        return Err(StartupError::DecodeThreadsInline {
            threads: threads.get(),
        });
    }
    // **`[adapter.replay]` substitutes for the transport, not for the
    // adapter.** An offline run exercises this whole function — the config, the
    // registry, the venue's own adapter, the lowering, the sockets — with
    // recorded upstream bytes in place of a live venue. The adapter cannot tell
    // the difference, which is the property that makes the exercise worth
    // anything; the transport the venue built is never connected — it is held,
    // unused, for the length of the run — and a line says so rather than
    // leaving an operator to wonder why nothing connected. What the path names
    // decides the shape: see `replay_plan`.
    let plan = replay_plan(&config, &venue)?;
    match &plan {
        Some(ReplayPlan::Directory(replaying)) => eprintln!(
            "replaying {} payloads as `{}` from {}: {}",
            replaying.remaining(),
            replaying.connection(),
            config
                .adapter
                .replay
                .path
                .as_deref()
                .unwrap_or_else(|| std::path::Path::new(""))
                .display(),
            replaying.names().join(", ")
        ),
        Some(ReplayPlan::Recording(recording)) => {
            eprintln!("{}", recording_line(&config, recording));
            if let (Some(_), Some(threads)) = (&venue.threaded, config.decode_threads) {
                eprintln!(
                    "dz-publisher-runtime: the recording is replayed on the inline model, so \
                         `[ingress] decode_threads = {threads}` is not used"
                );
            }
        }
        None => {}
    }
    // `threaded` is `Some` exactly when the run uses the threaded input model,
    // and every choice below reads it. `venue.adapter` is then a handle on the
    // same object, so the tick, the listings and the snapshots below reach it
    // exactly as they reach an inline adapter.
    let Driven {
        inputs,
        recorded,
        threaded,
    } = driven(plan, venue.sources, venue.threaded);
    // Taken before the adapter is, because both are fields of the same value
    // and the adapter is about to be moved out of it.
    let venue_collectors = venue.collectors;
    let adapter = Arc::new(Mutex::new(venue.adapter));
    let message_types = {
        let held = adapter.lock().unwrap_or_else(|held| held.into_inner());
        held.message_types().to_vec()
    };
    // Every input's connection name, so that `ingress_connection_state` is
    // pre-created at 0 for each of them: a publisher whose second upstream never
    // came up is the case the alert exists for, and a series that appeared on
    // first success would not carry it.
    //
    // **The list this reads is the substituted one**, so a directory replay
    // pre-creates one `connection` value and not one per declared `[[source]]`
    // — every family labelled by `connection` comes up as narrow as the run is.
    // That is the one consequence of the substitution above a venue is likely
    // to plan against without noticing, so `BRINGING-UP-A-FEED.md` states it
    // beside the offline proof. A recording's inputs carry every declared
    // name, so its run pre-creates what a live run does.
    let connections: Vec<&'static str> = inputs
        .iter()
        .map(|input| input.connection().as_str())
        .collect();

    let metrics = publisher_registry(
        version,
        &PublisherMetricsConfig {
            venue: &config.venue,
            source_ids: &config
                .source_ids()
                .iter()
                .map(|source_id| source_id.get())
                .collect::<Vec<u16>>(),
            port_roles: &config.port_roles(),
            connections: &connections,
            channels: &config.channels(),
            ingress_message_types: &message_types,
        },
        venue_collectors,
    )?;

    let clock = SystemClock::new();

    // The era store, opened once: one file per feed, keyed on the feed's own
    // name, so a newly enabled feed advertises its first era rather than
    // inheriting one from a feed that has published for months.
    //
    // It lives in `[refdata] state_dir` because that is the only durable
    // directory the document names.
    let eras = EraStore::open(&config.refdata.state_dir)?;

    // One registry for every feed, and that is right rather than a
    // simplification - see `Publisher::new`. It is opened before the sockets so
    // that the single-writer guard refuses a second publisher on one state
    // directory before that publisher has bound anything.
    let schedule = CycleSchedule::new(
        identity.definition_cycle,
        MAX_DATAGRAM_SIZE as u16,
        MAX_DEFINITION_DATAGRAMS_PER_TICK,
    );
    let refdata = Registry::open(
        RegistryConfig {
            shards: shard_configs(&config),
            selection: config.refdata.selection,
            schedule,
            forget_delisted_after: config.refdata.forget_delisted_after,
            id_allocation: config.refdata.id_allocation,
            identity: config.refdata.identity,
            venue_keys: config.refdata.venue_keys,
        },
        FileStore::new(&config.refdata.state_dir),
        clock.clone(),
    )?;

    // **The composition is a function now, and that is what makes it
    // testable.** Inline here, nothing but a real socket could reach it: the
    // whole suite passed with the shard order reversed, which publishes each
    // shard's instruments under another channel instance's sequence series and
    // is undetectable from a subscriber. See `compose_feeds` and `PortOpener`.
    let ports = KernelPorts::new(&config, &metrics);
    let feeds = compose_feeds(&config.shards(), &config.feeds, &eras, &metrics, &ports)?;

    let publisher = RefCell::new(Publisher::new(
        Arc::clone(&metrics),
        refdata,
        clock.clone(),
        feeds,
        identity.idle_guard,
    ));
    // The threaded loop sends top-of-book's packed datagram at the end of
    // every batch, so its top-of-book packs as depth does; an inline venue
    // keeps one datagram per message. Fixed here, from the venue's variant,
    // before anything is sent. A recording replays on the inline model, so
    // it keeps the inline rule.
    if threaded.is_some() {
        publisher.borrow_mut().send_live_per_batch();
    }
    publisher
        .borrow_mut()
        .set_snapshot_budget(config.snapshot_budget);
    // A depth feed with no cadence emits recovery snapshots and no others,
    // which is a feed a subscriber cannot join mid-session. It is a legitimate
    // configuration and it is not a default anybody should get by accident, so
    // it is stated at startup rather than left to be inferred from silence.
    match publisher.borrow().snapshot_cycle() {
        Some(cycle) => eprintln!("snapshot rotation: one pass over the published set every {cycle:?}"),
        None if config.feeds.iter().any(|feed| feed.snapshot_port.is_some()) => eprintln!(
            "dz-publisher-runtime: a feed carries a snapshot port and no `[[feed]] snapshot_cycle`: \
             only recovery snapshots will be sent, so a subscriber that joins mid-session cannot \
             bootstrap its book"
        ),
        None => {}
    }
    // What each channel's snapshot rate can carry in its cycle. The rate
    // cannot be checked against the cycle at load, because the divisor is the
    // books' sizes; this states the ceiling so an operator can compare it with
    // the books, and a lap the rate cannot carry is counted at run time.
    for line in config.feeds.iter().filter_map(crate::pacing::capacity_line) {
        eprintln!("dz-publisher-runtime: {line}");
    }
    // And what the process's budget carries across them all, which is the
    // sum the channels' cycles are measured against at run time.
    if config
        .feeds
        .iter()
        .any(|feed| feed.snapshot_cycle.is_some())
    {
        eprintln!(
            "dz-publisher-runtime: {}",
            budget_line(config.snapshot_budget)
        );
    }

    // The same argument one section over. A `reconnect_backoff_max` equal to
    // `reconnect_backoff_initial` is a fixed reconnect delay: the jitter's
    // window is a single point, so every connection this publisher holds
    // against one address retries at the same instants - and the delays are
    // inside their configured pair either way, so no series and no error can
    // show it. Legitimate, not a default anybody should get by accident, and
    // therefore stated at startup. The line is composed and asserted in
    // `dz-ingress-core`, where the two keys are spelled; see
    // `BackoffPolicy::lockstep_line`. One line per `[[source]]` block whose
    // own pair is equal, since a block may state its own.
    for line in config.lockstep_lines() {
        eprintln!("dz-publisher-runtime: {line}");
    }

    let server = if config.metrics.enabled {
        Some(
            dz_publisher_metrics::serve(Arc::clone(&metrics), config.metrics.listen_addr).map_err(
                |source| StartupError::Metrics {
                    addr: config.metrics.listen_addr,
                    source,
                },
            )?,
        )
    } else {
        None
    };

    // Shared, because under the threaded model every connection task holds it.
    let observer = Arc::new(MetricsObserver::new(Arc::clone(&metrics)));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .enable_io()
        .build()
        .map_err(|source| StartupError::Runtime { source })?;

    // **Admit before anything can arrive.** The tick loop polls listings on its
    // own cadence, and it starts alongside the driver — so on a live feed the
    // first payloads of every restart reach an adapter holding no handles and
    // are dropped as events for instruments nobody admitted. Continuous traffic
    // hides that; a finite replay does not, which is how it was found. One poll
    // here costs a startup that is already opening sockets, and it means the
    // first payload is the first payload rather than the first one after a
    // tick.
    {
        let mut held = adapter.lock().unwrap_or_else(|held| held.into_inner());
        let mut publisher = publisher.borrow_mut();
        // Which venue clock this adapter's timestamps carry, read once: it is a
        // property of the adapter and not of a message.
        publisher.declare_venue_timestamps(&**held);
        publisher.poll_listings(&mut **held);
    }

    // The first poll's flush failed: end here, before any input runs and before
    // anything names the IDs it minted.
    let faulted = publisher.borrow_mut().refdata_fault_exit();
    let exit = if let Some(exit) = faulted {
        exit
    } else if let Some(shared) = &threaded {
        crate::threaded::run(
            &runtime, &publisher, &adapter, shared, inputs, &clock, &observer, &config, &metrics,
        )?
    } else {
        // Whether a fatal error from each connection ends the process.
        //
        // This connection's role decides it, and that is the whole of what a
        // role decides about a live run — `primary_connection` reads it too,
        // but only on the replay path above, and the credential rule reads it
        // at load, where nothing is running yet. See `fatal_ends_the_process`
        // for why a `comparison` connection answers `false`. Each driver runs
        // its own block's connection policy.
        let inputs: Vec<(Box<dyn Input>, bool, dz_ingress_core::Policy)> = inputs
            .into_iter()
            .map(|input| {
                let connection = input.connection();
                let ends = fatal_ends_the_process(&config.sources, connection);
                (
                    input,
                    ends,
                    config
                        .policy_for(connection)
                        .expect("check_sources matched every input to a block"),
                )
            })
            .collect();
        match recorded {
            // The same loop, on recorded time: the drivers read the recording's
            // clock and the ticks come from its cursor. See `crate::replay`.
            Some((recorded_clock, mut ticks)) => {
                let mut ticker = Ticker::new();
                runtime.block_on(async {
                    tokio::select! {
                        exit = crate::inline::publish_with(
                            &adapter,
                            inputs,
                            || SharedSink(&publisher),
                            &recorded_clock,
                            &*observer,
                            &mut ticks,
                            |tick| ticker.tick(&publisher, &adapter, tick),
                        ) => exit,
                        () = signalled() => Exit::Signal,
                    }
                })
            }
            None => runtime.block_on(async {
                tokio::select! {
                    exit = crate::inline::publish(&publisher, &adapter, inputs, &clock, &*observer) => exit,
                    () = signalled() => Exit::Signal,
                }
            }),
        }
    };

    // The drivers are dropped, so nothing more arrives from upstream: the first
    // step of the teardown is already true when `shut_down` records it.
    let teardown = publisher.borrow_mut().shut_down(exit);
    report(&publisher.borrow(), &observer);
    // Rendered once more with the exit recorded, so a scrape that lands after
    // the process is gone is not the first one that would have carried it.
    drop(server);
    Ok(teardown.exit().clone())
}

/// Hold the venue's transports to the document's sources.
///
/// # Why this is checked rather than trusted
///
/// The document says which sources exist and the venue's own `main` builds them,
/// so the two can disagree — and every way they can disagree is silent. A venue
/// that skipped a source publishes from fewer upstreams than the file says, with
/// no series for the one that is missing, which reads exactly like an upstream
/// that is down. A venue that built a name nobody configured moves traffic under
/// a `connection` label the registry never declared, so it is counted under no
/// series at all.
///
/// So the names have to match as a set, and a mismatch names both sides. This is
/// the same check `[adapter] kind` gets, for the same reason: *what is in this
/// binary* is the question an operator cannot answer from the file.
///
/// # Errors
///
/// [`StartupError::NoVenueSource`], [`StartupError::SourcesUndeclared`] and
/// [`StartupError::SourcesDisagree`], which are the three ways the two sides can
/// fail to line up.
pub fn check_sources(config: &Config, venue: &crate::Venue) -> Result<(), StartupError> {
    if venue.sources.is_empty() {
        return Err(StartupError::NoVenueSource);
    }
    if config.sources.is_empty() {
        // No `[[source]]` block: one implicit source, named by the transport the
        // venue built, which is what every document said before the array
        // existed. Several transports without a document that declares them is
        // still a mismatch — nothing would say what the second one is.
        if venue.sources.len() > 1 {
            return Err(StartupError::SourcesUndeclared {
                built: venue.sources.len(),
            });
        }
        return Ok(());
    }

    let mut declared: Vec<&str> = config
        .sources
        .iter()
        .map(|source| source.connection.as_str())
        .collect();
    let mut built: Vec<&str> = venue
        .sources
        .iter()
        .map(|input| input.connection().as_str())
        .collect();
    // Compared as sets: the document's order is a reading order and the venue's
    // is a construction order, and neither is a promise to the other.
    declared.sort_unstable();
    built.sort_unstable();
    if declared != built {
        return Err(StartupError::SourcesDisagree {
            declared: declared.join(", "),
            built: built.join(", "),
        });
    }
    Ok(())
}

/// A recording's clock and ticks, which its run hands the inline loop in place
/// of the live ones.
type RecordedTime = (RecordedClock, RecordedTickSource);

/// What an `[adapter.replay]` run replays: a fixture directory, or an upstream
/// object.
pub(crate) enum ReplayPlan {
    /// A directory: one recording, under the primary's connection, exactly as
    /// before a recording could be replayed.
    Directory(ReplayInput),
    /// A regular file: an upstream object, every connection under the
    /// document's own names.
    Recording(Recording),
}

/// The replay `[adapter.replay]` asks for, or `None` when it is off.
///
/// **What `path` names decides.** A directory is today's replay, unchanged:
/// one [`ReplayInput`] named after the primary replaces every input. Anything
/// else is read as an upstream object, checked against the declared
/// connections: the enabled `[[source]]` blocks' names, in document order, or
/// for a document with none, the one transport the venue built.
/// [`check_sources`] has already held that set equal to the venue's own
/// inputs, so these are the `ConnectionId`s a live run uses. A path that is
/// missing or unreadable is the `std::io::Error` from reading it.
///
/// # Errors
///
/// [`StartupError::ReplayWithoutPath`], [`StartupError::Replay`] for a
/// directory, and [`StartupError::ReplayRecording`] for an object.
pub(crate) fn replay_plan(
    config: &Config,
    venue: &crate::Venue,
) -> Result<Option<ReplayPlan>, StartupError> {
    let replay = &config.adapter.replay;
    if !replay.enabled {
        return Ok(None);
    }
    let path = replay
        .path
        .as_deref()
        .ok_or(StartupError::ReplayWithoutPath)?;
    if path.is_dir() {
        let connection = primary_connection(config, venue);
        let replaying = crate::ReplayInput::open(connection, path)
            .map_err(|cause| StartupError::Replay { source: cause })?;
        return Ok(Some(ReplayPlan::Directory(replaying)));
    }
    let declared: Vec<ConnectionId> = if config.sources.is_empty() {
        venue
            .sources
            .iter()
            .map(|input| input.connection())
            .collect()
    } else {
        config
            .sources
            .iter()
            .map(|block| block.connection)
            .collect()
    };
    let recording =
        Recording::open(path, &declared).map_err(|cause| StartupError::ReplayRecording {
            path: path.to_path_buf(),
            cause,
        })?;
    Ok(Some(ReplayPlan::Recording(recording)))
}

/// The line a recording's run starts with: the object, each connection with
/// its payload count, and the window.
fn recording_line(config: &Config, recording: &Recording) -> String {
    let (first_ns, last_ns) = recording.window();
    let connections: Vec<String> = recording
        .connections()
        .iter()
        .map(|&connection| {
            format!(
                "`{connection}` ({} payloads)",
                recording.payload_count(connection).unwrap_or(0)
            )
        })
        .collect();
    format!(
        "replaying the recording {} on the inline model: {}; window {first_ns}..{last_ns}",
        config
            .adapter
            .replay
            .path
            .as_deref()
            .unwrap_or_else(|| std::path::Path::new(""))
            .display(),
        connections.join(", ")
    )
}

/// What a run drives: its inputs, the recorded time a recording brings, and
/// the threaded half of the venue when it runs on the threaded model.
struct Driven<T> {
    inputs: Vec<Box<dyn Input>>,
    recorded: Option<RecordedTime>,
    threaded: Option<T>,
}

/// The inputs the replay plan substitutes for the venue's own, and the model
/// they run on.
///
/// **A recording never runs threaded**: the order across worker threads is
/// the order they reach a queue, which no recording can fix. So its arm drops
/// the threaded half, and the run reads only what this returns: there is no
/// second value for the loop's branch to disagree with.
fn driven<T>(
    plan: Option<ReplayPlan>,
    sources: Vec<Box<dyn Input>>,
    threaded: Option<T>,
) -> Driven<T> {
    match plan {
        Some(ReplayPlan::Directory(replaying)) => Driven {
            inputs: vec![Box::new(replaying)],
            recorded: None,
            threaded,
        },
        Some(ReplayPlan::Recording(recording)) => {
            let (inputs, clock, ticks) = recording.into_parts();
            Driven {
                inputs: inputs
                    .into_iter()
                    .map(|input| Box::new(input) as Box<dyn Input>)
                    .collect(),
                recorded: Some((clock, ticks)),
                threaded: None,
            }
        }
        None => Driven {
            inputs: sources,
            recorded: None,
            threaded,
        },
    }
}

/// The connection a replay run publishes under.
///
/// The primary's, when the document declares one, because that is the source the
/// offline comparison is defined against; otherwise the one transport the venue
/// built, which is what a single-source publisher has always used.
///
/// `role == Primary` exactly, and not "whatever the published set depends on":
/// an `upstream-partition` is depended on and is not the primary, so a
/// partitioned upstream replays under the primary's connection like any other
/// publisher. This is the one place outside `fatal_ends_the_process` where a
/// role changes what the runtime does, and what it changes is the `connection`
/// label an offline run carries.
fn primary_connection(config: &Config, venue: &crate::Venue) -> ConnectionId {
    config
        .sources
        .iter()
        .find(|source| source.role == SourceRole::Primary)
        .map(|source| source.connection)
        .unwrap_or_else(|| venue.sources[0].connection())
}

/// What opens one feed's send paths.
///
/// # Why this is a trait, and why the route was not enough
///
/// `RouteLookup` already puts the routing table behind a trait, and its own doc
/// comment says why: "a test that needs a route to a multicast group is a test
/// that does not run in CI". That is true and it is not the seam that was
/// missing. `MulticastTransmitter::open` binds a socket and connects it, so a
/// composition holding a `RouteLookup` still needs a network to compose.
///
/// **Without this seam nothing but a real socket can reach the composition**,
/// and a permuted shard order is undetectable from anywhere else. The
/// definition path is keyed on a shard's *name* — `ShardFeeds` derives it from
/// one of its own send paths — so every reference-data port still carries
/// exactly its own shard's definitions. The event path is keyed on the
/// *index*, so a quote reaches another shard's pipeline, whose lowering does
/// not hold the instrument, and is dropped before any wire: every channel
/// loses its own market data and no channel gains any. The end-to-end harness
/// composes its own `Feeds`, so it cannot see the difference either.
pub trait PortOpener {
    /// The send paths for one `[[feed]]` block.
    ///
    /// # Errors
    ///
    /// [`StartupError`] for anything that stops this feed from being composed:
    /// a route that does not resolve, an address outside the declared prefix, a
    /// socket that cannot be opened, a fan-out path that is not a socket.
    fn open(&self, feed: &Feed) -> Result<Ports, StartupError>;
}

/// The real one: real sockets, over the routing table the send path itself asks.
pub struct KernelPorts<'a> {
    config: &'a Config,
    metrics: &'a Arc<PublisherMetrics>,
    route: KernelRoute,
}

impl<'a> KernelPorts<'a> {
    #[must_use]
    pub fn new(config: &'a Config, metrics: &'a Arc<PublisherMetrics>) -> Self {
        Self {
            config,
            metrics,
            route: KernelRoute,
        }
    }
}

impl PortOpener for KernelPorts<'_> {
    fn open(&self, feed: &Feed) -> Result<Ports, StartupError> {
        open_ports(feed, self.config, self.metrics, &self.route)
    }
}

/// The reference-data registry's shards: one entry per distinct shard, in the
/// document's own order, each with its first block's `Channel ID` and its own
/// `Source ID`.
///
/// **The order is the registry's index**, and the feed pipelines carry the
/// same one, because both come from the first appearance of each shard among
/// the enabled blocks, as [`Config::shards`] lists them. Two orders that agree
/// by convention rather than by construction is how a shard's definitions end
/// up on another shard's port.
///
/// The `Channel ID` is the first block carrying that shard, and it is the one
/// a manifest states when nothing overwrites it. A shard carrying two
/// specifications is two channel instances sharing one published set; the
/// datagram builder stamps the header at push, so the copy in the message body
/// cannot disagree with the port it left by.
///
/// The `Source ID` is the shard's, which every block of it states, so it too
/// is read off the first block. It is what the shard's definitions, strikes and
/// instruments carry.
///
/// What the shard admits is [`shard_admits`] of its first block. A perp-stats
/// shard names no other feed, so its first block is its only one.
///
/// A function rather than a closure in the composition, so the order and the
/// IDs are testable without a socket, for the reason [`compose_feeds`] is one.
#[must_use]
pub fn shard_configs(config: &Config) -> Vec<ShardConfig> {
    let mut shards: Vec<ShardConfig> = Vec::new();
    for feed in &config.feeds {
        if shards.iter().any(|shard| shard.name == feed.shard.as_str()) {
            continue;
        }
        shards.push(ShardConfig {
            name: feed.shard.as_str().to_owned(),
            channel_id: feed.channel_id,
            source_id: feed.source_id,
            admits: shard_admits(feed.spec),
        });
    }
    shards
}

/// Which asset classes a shard carrying `spec` admits.
///
/// Perpetuals only for perp-stats (`perp-stats/spec.md`, "Instrument scope"),
/// every class for every other feed. Per shard, because admission is, and
/// `PerpStatsNotAlone` keeps the two from sharing one.
const fn shard_admits(spec: FeedSpec) -> Admits {
    match spec {
        FeedSpec::PerpStats => Admits::Only(AssetClass::PerpetualFuture),
        FeedSpec::TopOfBook
        | FeedSpec::MarketByPrice
        | FeedSpec::MarketByOrder
        | FeedSpec::OrderIntent => Admits::Any,
    }
}

/// One shard's send paths per shard, in the order the shard list states them.
///
/// **The order is the whole of it.** `Feeds` is indexed by shard, and the index
/// a routing decision uses is the one `Registry::shard_of` returns — an index
/// into the registry's shard list, built from the same `Config::shards()`.
/// Iterating that one list here is what keeps the two in step, and a test that
/// asserts this function's output order is the only thing that says so.
///
/// Shard-outer and block-inner, so a document that interleaves its blocks
/// cannot separate a shard's two specifications: they are built together and
/// held together in one `ShardFeeds`.
///
/// # Errors
///
/// [`StartupError::ShardWithNoFeed`] for a shard the feed list does not
/// mention, which no document and no resolved `Config` can produce —
/// `Config::shards()` is the distinct shards *of the enabled blocks* — and
/// which is therefore reachable only from here. That is the reason the variant
/// exists and the reason this function takes the two lists separately rather
/// than a `Config`: an invariant no document can violate is one a later
/// refactor can, and skipping the shard would shift every later shard's index
/// one off the registry's.
///
/// [`StartupError::OrderIntentOnTwoShards`] for order-intent on a second
/// shard, which the load refuses too, before that shard's order-intent ports
/// open.
///
/// Everything else the era store or the port opener refuses.
pub fn compose_feeds(
    shards: &[ShardName],
    feeds: &[Feed],
    eras: &EraStore,
    metrics: &Arc<PublisherMetrics>,
    ports: &dyn PortOpener,
) -> Result<Feeds, StartupError> {
    let mut composed = Feeds::default();
    // The first shard to carry order-intent. A second is refused before its
    // ports open, as a second depth block is, for the same reason.
    let mut order_intent_shard: Option<&ShardName> = None;
    for shard in shards {
        let mut top_of_book = None;
        let mut depth: Option<DepthPipeline> = None;
        let mut order_intent = None;
        let mut perp_stats = None;
        for feed in feeds.iter().filter(|feed| feed.shard == *shard) {
            // A second depth block is refused before its ports open and its era
            // begins, so the refusal leaves nothing half-composed behind. No
            // resolved document reaches this, for the reason `ShardWithNoFeed`
            // is returned rather than asserted: an invariant no document can
            // violate is one a later refactor can.
            if feed.spec.has_snapshot_port() {
                if let Some(first) = &depth {
                    return Err(StartupError::TwoDepthFeedsOnOneShard {
                        shard: shard.as_str().to_owned(),
                        first: first.spec().as_str(),
                        second: feed.spec.as_str(),
                    });
                }
            }
            if feed.spec == FeedSpec::OrderIntent {
                match order_intent_shard {
                    Some(first) if first != shard => {
                        return Err(StartupError::OrderIntentOnTwoShards {
                            first_shard: first.as_str().to_owned(),
                            second_shard: shard.as_str().to_owned(),
                        });
                    }
                    _ => order_intent_shard = Some(shard),
                }
            }
            let opened = ports.open(feed)?;
            // The match is total over a set that is not `#[non_exhaustive]`, so
            // a feed specification added to `FeedSpec` breaks the build here -
            // which is the point. A value a configuration can name that nothing
            // composes is a value that resolves to nothing at startup.
            match feed.spec {
                FeedSpec::TopOfBook => {
                    top_of_book = Some(FeedPipeline::new(
                        feed,
                        Arc::clone(metrics),
                        eras.begin_era::<TopOfBook>(feed.shard.era_shard())?,
                        opened,
                    ));
                }
                FeedSpec::MarketByPrice => {
                    depth = Some(DepthPipeline::MarketByPrice(FeedPipeline::new(
                        feed,
                        Arc::clone(metrics),
                        eras.begin_era::<MarketByPrice>(feed.shard.era_shard())?,
                        opened,
                    )));
                }
                FeedSpec::MarketByOrder => {
                    depth = Some(DepthPipeline::MarketByOrder(FeedPipeline::new(
                        feed,
                        Arc::clone(metrics),
                        eras.begin_era::<MarketByOrder>(feed.shard.era_shard())?,
                        opened,
                    )));
                }
                // Its own slot, beside a depth feed and not in place of one,
                // with its own era: `order-intent.era`, or one per shard.
                FeedSpec::OrderIntent => {
                    order_intent = Some(FeedPipeline::new(
                        feed,
                        Arc::clone(metrics),
                        eras.begin_era::<OrderIntent>(feed.shard.era_shard())?,
                        opened,
                    ));
                }
                // Its own slot, alone on its shard, with its own era:
                // `perp-stats.era`, or one per shard. A restart is a new era
                // on both ports, and its next poll is a full pass.
                FeedSpec::PerpStats => {
                    perp_stats = Some(FeedPipeline::new(
                        feed,
                        Arc::clone(metrics),
                        eras.begin_era::<PerpStatsFeed>(feed.shard.era_shard())?,
                        opened,
                    ));
                }
            }
        }
        let Some(shard_feeds) = ShardFeeds::new(top_of_book, depth, order_intent, perp_stats)
        else {
            // Refused rather than skipped, because skipping would shift every
            // later shard's index one off the registry's and publish a shard's
            // instruments under another channel instance's sequence series.
            return Err(StartupError::ShardWithNoFeed {
                shard: shard.as_str().to_owned(),
            });
        };
        composed.push(shard_feeds)?;
    }
    Ok(composed)
}

/// Open one feed's transmitters and wrap each in its own fan-out.
///
/// # Every port role is `FailureScope::Process`, and two of the three are the
/// decision the design left open
///
/// A dead **mktdata** socket means this publisher is not publishing, which is a
/// reason to end the process and let a supervisor restart it where the route
/// works. That one the design states.
///
/// A dead **refdata** socket leaves existing subscribers served and makes the
/// feed unjoinable: every `Instrument ID` on the wire resolves to a definition
/// that is no longer being retransmitted, and the reference-data cycle is what a
/// subscriber's whole view of identity is built on. Degrading silently into a
/// feed nobody new can join is worse than a restart.
///
/// A dead **snapshot** socket is the same argument for a depth feed and slightly
/// stronger: a subscriber that lost a datagram cannot rebuild its book without
/// one, so a depth feed with no snapshot port is a feed whose subscribers
/// diverge one gap at a time and never recover. That is exactly why
/// `snapshot_port` is required for a depth feed rather than optional.
///
/// # Every socket states its send buffer once
///
/// `[[feed]] send_buffer_bytes` reaches every port role's socket, and what the
/// kernel made of it is read back, logged and set on
/// `dz_publisher_egress_send_buffer_bytes` here, at open. A request the host
/// capped is a warning and not a refusal: the publisher runs on the buffer it
/// got, and the operator is told which sysctl to raise.
///
/// `route` is a trait object so a test can open real sockets on loopback; the
/// runtime passes [`KernelRoute`].
fn open_ports(
    feed: &Feed,
    config: &Config,
    metrics: &Arc<PublisherMetrics>,
    route: &dyn RouteLookup,
) -> Result<Ports, StartupError> {
    let open = |name: &'static str, port_role: PortRole, dst_port: u16| {
        let destination = SocketAddrV4::new(feed.group, dst_port);
        let transmitter = MulticastTransmitter::open(
            name,
            &config.egress,
            destination,
            port_role,
            FailureScope::Process,
            route,
            feed.send_buffer_bytes,
        )?;
        let send_buffer = transmitter.send_buffer();
        metrics.egress().set_send_buffer(
            port_role,
            feed.spec.as_str(),
            feed.shard.as_str(),
            send_buffer.effective,
        );
        eprintln!(
            "dz-publisher-runtime: {}",
            send_buffer_line(feed, port_role, send_buffer)
        );
        if let Some(line) = short_send_buffer_line(feed, port_role, send_buffer) {
            eprintln!("dz-publisher-runtime: {line}");
        }
        if let Some(line) = below_default_send_buffer_line(feed, port_role, send_buffer) {
            eprintln!("dz-publisher-runtime: {line}");
        }
        let endpoint = transmitter.endpoint();
        let mut sink = Tee::new(feed.spec.as_str(), port_role, Arc::clone(metrics));
        sink.add(Box::new(transmitter));
        // `[adapter.tee]` adds a second member to this fan-out, and to this
        // rather than as a second transmitter: it darkens nothing when it
        // fails and must never be able to end a send, which is exactly what
        // `Tee` guarantees a member and what `FailureScope::Channel` declares.
        //
        // **One socket per feed and port role**, at `path` suffixed with the
        // feed's own `spec` token and the role's. A Unix datagram carries
        // neither a destination port nor a group, and the diff this stream
        // exists for is keyed on both — so a recorder handed two roles on one
        // socket, or two feeds' copies of one role on one socket, could not
        // attribute a datagram without decoding it, and decoding is the one
        // thing a record path does not do.
        //
        // **The feed is in the name because this function runs once per feed.**
        // `[[feed]]` is an array and a publisher emitting both feeds is the
        // ordinary case; a name keyed on the role alone is correct only for the
        // publisher that happens to emit one. The shape mirrors the recorder's
        // own configuration, which keys its ports per feed. See
        // `TeeConfig::destination`.
        if config.adapter.tee.enabled {
            let destination = config
                .adapter
                .tee
                .destination(feed.spec, &feed.shard, port_role)?;
            eprintln!(
                "fanning out {} {} datagrams to {}",
                feed.spec.as_str(),
                port_role.as_str(),
                destination.display()
            );
            sink.add(Box::new(
                ReferenceStream::open(name, &destination).map_err(|source| StartupError::Tee {
                    path: destination.clone(),
                    source,
                })?,
            ));
        }
        Ok::<Port, StartupError>(Port { endpoint, sink })
    };

    Ok(Ports {
        mktdata: open("mktdata", PortRole::Mktdata, feed.mktdata_port)?,
        refdata: open("refdata", PortRole::Refdata, feed.refdata_port)?,
        snapshot: match feed.snapshot_port {
            Some(dst_port) => Some(open("snapshot", PortRole::Snapshot, dst_port)?),
            None => None,
        },
    })
}

/// The line every socket earns at open: the send buffer the kernel reports,
/// and what was asked for.
fn send_buffer_line(feed: &Feed, port_role: PortRole, send_buffer: SendBuffer) -> String {
    let requested = match send_buffer.requested {
        Some(bytes) => format!("`send_buffer_bytes` {bytes}"),
        None => "no `send_buffer_bytes`, so the kernel default".to_owned(),
    };
    format!(
        "`{}` on shard `{}`, {}: send buffer {} bytes as the kernel reports it, for {requested}",
        feed.spec.as_str(),
        feed.shard,
        port_role.as_str(),
        send_buffer.effective
    )
}

/// The warning a socket earns when the kernel granted less than the request,
/// and `None` when it granted all of it. See [`SendBuffer::is_short`] for the
/// rule.
///
/// **It names the sysctl**, `net.core.wmem_max` on Linux, because that is the
/// only thing that caps an unprivileged request, and the line exists so the
/// operator can raise it without reading the kernel's code to learn which.
/// On macOS and the BSDs it names `kern.ipc.maxsockbuf`; see
/// [`SEND_BUFFER_CAP`].
fn short_send_buffer_line(
    feed: &Feed,
    port_role: PortRole,
    send_buffer: SendBuffer,
) -> Option<String> {
    if !send_buffer.is_short() {
        return None;
    }
    let requested = send_buffer.requested?;
    let cap = cap_that_grants(requested);
    let (reports, why) = if cfg!(target_os = "linux") {
        (", and Linux reports twice what it grants", "")
    } else {
        (
            "",
            ", 9/8 of the request, as the kernel grants at most 8/9 of it",
        )
    };
    Some(format!(
        "warning: `{}` on shard `{}`, {}: the kernel reports a send buffer of {} bytes for \
         `send_buffer_bytes` {requested}, which is short of the request: `{SEND_BUFFER_CAP}` \
         caps it{reports}. Raise `{SEND_BUFFER_CAP}` to at least {cap}{why}, or this socket \
         drops the bursts the request was sized for",
        feed.spec.as_str(),
        feed.shard,
        port_role.as_str(),
        send_buffer.effective
    ))
}

/// The smallest [`SEND_BUFFER_CAP`] that grants `requested` whole.
///
/// Linux grants a request up to `net.core.wmem_max` itself. macOS and the BSDs
/// refuse one above `kern.ipc.maxsockbuf * MCLBYTES / (MSIZE + MCLBYTES)`,
/// which with their 2048-byte clusters and 256-byte mbufs is 8/9 of the sysctl,
/// so the sysctl has to be 9/8 of the request, rounded up.
fn cap_that_grants(requested: std::num::NonZeroU32) -> u64 {
    let requested = u64::from(requested.get());
    if cfg!(target_os = "linux") {
        requested
    } else {
        (requested * 9).div_ceil(8)
    }
}

/// The warning a socket earns when its request left it smaller than a plain
/// socket, and `None` otherwise. See [`SendBuffer::is_below_default`].
///
/// A warning and not a refusal: a small buffer may be what an operator meant,
/// and the line says what it costs. Most often it is a size meant in KiB or
/// MiB and written as bytes.
fn below_default_send_buffer_line(
    feed: &Feed,
    port_role: PortRole,
    send_buffer: SendBuffer,
) -> Option<String> {
    if !send_buffer.is_below_default() {
        return None;
    }
    let requested = send_buffer.requested?;
    Some(format!(
        "warning: `{}` on shard `{}`, {}: `send_buffer_bytes` {requested} left a send buffer of \
         {} bytes, below the {} a socket gets with no `send_buffer_bytes`. The key is in bytes; \
         a smaller buffer drops more of every burst",
        feed.spec.as_str(),
        feed.shard,
        port_role.as_str(),
        send_buffer.effective,
        send_buffer.default
    ))
}

/// The line an offer on an unknown shard name earns.
///
/// **Both halves, because either alone is unactionable.** The name the venue
/// asked for says what its adapter believes; the names this document configures
/// say what the process has. A misspelling is only visible as the pair, and an
/// operator handed one of them has to go and find the other before the line
/// means anything.
///
/// Separate from its call site so it can be asserted directly, which is the
/// only part of this path a test can reach: the call site is inside the tick
/// loop, and nothing in the suite runs that.
fn unknown_shard_line(offered: &str, configured: &[String]) -> String {
    let names = if configured.is_empty() {
        "none".to_owned()
    } else {
        configured
            .iter()
            .map(|name| format!("`{name}`"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    format!(
        "dz-publisher-runtime: the venue offered instruments on `{offered}`, which is not a shard \
         this publisher is configured with. They are declined and reach no channel. Configured: \
         {names}. Said once for this name however many instruments were offered under it."
    )
}

/// The line an instrument declined under derived allocation earns.
///
/// **Both symbols, when there are two.** The declined one alone says an ID was
/// taken; the holder says by what, which is the difference between two live
/// instruments that collide and a symbol long gone that still holds its ID.
/// When no symbol holds it, the ID was `0` or below the floor, and the line
/// says that instead.
///
/// **The other order, only where there is one.** A held ID at or above the
/// floor went to whichever symbol was admitted first, so a publisher that saw
/// them the other way round holds it under the declined one. An ID below the
/// floor is closed to every publisher on the same seed whoever holds it, and
/// saying otherwise sends the operator after a split that cannot exist.
fn unavailable_id_line(declined: &UnavailableId) -> String {
    // Under `identity = "venue_key"` the key is what was declined and what
    // holds the ID, and two keys may share the Symbol beside them.
    let holder = declined
        .holder
        .as_ref()
        .map(|holder| named(holder, declined.holder_venue_key.as_deref()));
    let why = match (holder, declined.below_floor) {
        (None, _) => "which is zero or below the state record's floor".to_owned(),
        (Some(holder), true) => {
            format!("which {holder} already holds, below the state record's floor")
        }
        (Some(holder), false) => format!("which {holder} already holds"),
    };
    let other_order = if declined.holder.is_some() && !declined.below_floor {
        " A publisher of this channel that admitted the two symbols in the other order holds the \
         ID under this one instead."
    } else {
        ""
    };
    format!(
        "dz-publisher-runtime: {} derives Instrument ID {}, {why}. It is declined and reaches no \
         channel. The ID is not moved, because where it would move to depends on what this \
         publisher admitted first.{other_order} Said once for this symbol.",
        named(&declined.symbol, declined.venue_key.as_deref()),
        declined.instrument_id,
    )
}

/// The line a liquidation refused on an instrument earns, once per instrument.
///
/// **It says the trade was published.** The refusal is counted under its
/// reason beside trades the lowering refused, and from that series a lost
/// annotation reads as a lost trade. `symbol` is `None` for an instrument
/// withdrawn before the line was written.
fn refused_liquidation_line(
    symbol: Option<&[u8; dz_edge_refdata::SYMBOL_LEN]>,
    error: LoweringError,
) -> String {
    let instrument = symbol.map_or_else(
        || "an instrument since withdrawn".to_owned(),
        |symbol| named(symbol, None),
    );
    format!(
        "dz-publisher-runtime: a liquidation on {instrument} was refused ({error}). Its trade was \
         published without it, so subscribers have the trade and not the annotation. Counted \
         under the refusal reason `{}`. Said once for this instrument.",
        error.reason()
    )
}

/// The line an instrument declined under `id_allocation = "stated"` earns,
/// because another instrument holds the ID its adapter stated.
///
/// Not [`unavailable_id_line`]: a stated collision is the venue's, so there is
/// no floor and no other order to speak of. Two keys stating one ID is a fact
/// about what the venue said, the same on every host.
fn stated_collision_line(declined: &UnavailableId) -> String {
    let holder = declined.holder.as_ref().map_or_else(
        || "another instrument".to_owned(),
        |holder| named(holder, declined.holder_venue_key.as_deref()),
    );
    format!(
        "dz-publisher-runtime: {} states Instrument ID {}, which {holder} already holds. It is \
         declined and reaches no channel. Instrument IDs are unique across the process, \
         published or delisted, whatever the shard, so the venue has given two instruments one \
         ID or re-used a retired one. Said once for this key.",
        named(&declined.symbol, declined.venue_key.as_deref()),
        declined.instrument_id,
    )
}

/// The line a key whose stated `Instrument ID` moved earns.
///
/// **Both IDs, and what happened to the instrument.** The move is never
/// followed, so the operator's next step is to ask the venue which ID is right.
/// A published instrument keeps its recorded ID; one not yet published stays
/// unpublished until the operator acts.
fn moved_id_line(moved: &MovedId) -> String {
    let outcome = if moved.published {
        format!("It stays published under {}", moved.recorded)
    } else {
        "It is declined and reaches no channel".to_owned()
    };
    format!(
        "dz-publisher-runtime: {} is stated as Instrument ID {}, and the state record holds it as \
         {}. {outcome}: a moved ID is never followed. If the venue really renumbered it, start \
         every path from an empty `state_dir`; the adapter states every ID again on the next \
         poll. Said once for this key.",
        named(&moved.symbol, Some(&moved.venue_key)),
        moved.stated,
        moved.recorded,
    )
}

/// An instrument for a log line: its `Symbol`, and its venue key beside it
/// where the registry recalls by one.
fn named(symbol: &[u8; dz_edge_refdata::SYMBOL_LEN], venue_key: Option<&[u8]>) -> String {
    match venue_key {
        None => format!("`{}`", symbol_text(symbol)),
        Some(key) => format!(
            "venue key `{}` (Symbol `{}`)",
            String::from_utf8_lossy(key).escape_debug(),
            symbol_text(symbol)
        ),
    }
}

/// A wire `Symbol` for a log line: its trailing NUL padding trimmed, as the
/// derivation trims it, with an interior NUL or other control character
/// escaped and anything that is not UTF-8 replaced rather than dropped.
///
/// Not cut at the first NUL. Two record keys that differ past an interior NUL
/// derive different IDs, and can collide with each other, so the line has to
/// keep them apart too.
fn symbol_text(symbol: &[u8]) -> String {
    let end = symbol
        .iter()
        .rposition(|&byte| byte != 0)
        .map_or(0, |last| last + 1);
    let mut text = String::with_capacity(end);
    for character in String::from_utf8_lossy(&symbol[..end]).chars() {
        if character.is_control() {
            text.extend(character.escape_default());
        } else {
            text.push(character);
        }
    }
    text
}

/// The numbers no series carries, on the way out.
///
/// Each is named where it is documented: lowering refusals by reason, snapshots
/// asked for and not sent, fan-out members that are no longer being fed, events
/// this build had no feed to carry, adapter failures the closed family set has
/// nowhere for, ticks whose snapshot schedule overran, the two shard refusals,
/// symbols declined because the ID they derive is unavailable, and the two
/// strike refusals. A log line is not a substitute for a series and is not
/// offered as one; it is what a closed metric set leaves.
///
/// The two shard refusals are the newest and the reason they are here is worth
/// stating. `Counts` maps them to no family deliberately — the normative set is
/// closed — and the gauge it points at instead,
/// `refdata_instruments_current{channel_id}` at 0, only shows a venue that
/// misnames *every* offer for a shard. One that misnames some of them leaves
/// the gauge non-zero and those instruments unpublished. So these two numbers
/// and the tick loop's own lines are the whole of the signal, and a number that
/// only exists in a log has to actually be printed.
fn report<S: StateStore, K: Clock + Clone>(
    publisher: &Publisher<S, K>,
    observer: &MetricsObserver,
) {
    let refusals = publisher.refusals();
    if refusals.total() > 0 {
        let detail: Vec<String> = refusals
            .by_reason()
            .iter()
            .filter(|(_, count)| *count > 0)
            .map(|(reason, count)| format!("{reason}={count}"))
            .collect();
        eprintln!(
            "dz-publisher-runtime: {} lowering refusals ({})",
            refusals.total(),
            detail.join(" ")
        );
    }
    if publisher.liquidations_refused() > 0 {
        eprintln!(
            "dz-publisher-runtime: {} of those refusals were liquidations, and their trades were \
             published without them",
            publisher.liquidations_refused()
        );
    }
    // Both counts, whenever either moved. A depth feed whose books never
    // bootstrap is the case this exists for, and it is invisible everywhere
    // else: the datagram counters keep moving, the sequence series stays dense,
    // and the aggregate snapshot rate looks normal because the instruments that
    // *are* ready are still being served.
    let snapshots = publisher.snapshot_refusals();
    if snapshots.total() > 0 {
        eprintln!(
            "dz-publisher-runtime: {} snapshots were not sent ({} refused, {} on a book that was \
             not ready)",
            snapshots.total(),
            snapshots.refused,
            snapshots.not_ready
        );
    }
    for dropped in publisher.dropped_sinks() {
        eprintln!("dz-publisher-runtime: was no longer sending to {dropped}");
    }
    if publisher.unroutable() > 0 {
        eprintln!(
            "dz-publisher-runtime: {} events had no feed to carry them",
            publisher.unroutable()
        );
    }
    if publisher.batch_ids_replaced() > 0 {
        eprintln!(
            "dz-publisher-runtime: {} batch boundaries stated a `Batch ID` whose low 32 bits did \
             not rise above the last one sent, and went out numbered one above the last \
             instead",
            publisher.batch_ids_replaced()
        );
    }
    if publisher.held_for_recovery() > 0 {
        eprintln!(
            "dz-publisher-runtime: {} order events were dropped while their instrument waited for \
             its recovery snapshot; each recovery carried the book they left",
            publisher.held_for_recovery()
        );
    }
    if observer.adapter_errors() > 0 {
        eprintln!(
            "dz-publisher-runtime: {} adapter failures",
            observer.adapter_errors()
        );
    }
    if publisher.snapshot_schedule_overruns() > 0 {
        eprintln!(
            "{}",
            overrun_line(
                publisher.snapshot_schedule_overruns(),
                publisher.snapshot_budget()
            )
        );
    }
    if publisher.snapshot_laps_late() > 0 {
        eprintln!("{}", laps_late_line(publisher.snapshot_laps_late()));
    }
    if publisher.snapshot_laps_held() > 0 {
        eprintln!(
            "{}",
            laps_held_line(publisher.snapshot_laps_held(), publisher.snapshot_budget())
        );
    }
    let counts = publisher.refdata().counts();
    if counts.declined_unknown_shard > 0 {
        eprintln!(
            "dz-publisher-runtime: {} listings were declined naming a shard this publisher has \
             no channel for; the names are in the lines written when they were first offered",
            counts.declined_unknown_shard
        );
    }
    if counts.declined_asset_class > 0 {
        eprintln!(
            "dz-publisher-runtime: {} listings were declined offering an asset class their \
             shard's feed does not carry; a perp-stats shard admits perpetuals only, and an \
             adapter that reads which feeds it serves offers nothing else",
            counts.declined_asset_class
        );
    }
    if counts.declined_venue_key_undeclared > 0 {
        eprintln!(
            "{}",
            undeclared_venue_key_line(counts.declined_venue_key_undeclared)
        );
    }
    if counts.declined_shard_restated > 0 {
        eprintln!(
            "dz-publisher-runtime: {} re-offers named a different shard for an instrument \
             already published, which stayed on the shard it was admitted to",
            counts.declined_shard_restated
        );
    }
    // Past the registry's ceiling on named symbols this is the only signal:
    // the count maps to no family, and the per-symbol lines have stopped.
    if counts.declined_id_unavailable > 0 {
        eprintln!(
            "dz-publisher-runtime: {} offers were declined because the Instrument ID their symbol \
             derives, or their adapter states, is unavailable; the symbols are in the lines \
             written when each was first declined",
            counts.declined_id_unavailable
        );
    }
    if counts.declined_id_moved > 0 {
        eprintln!(
            "dz-publisher-runtime: {} offers stated an Instrument ID other than the one the state \
             record holds for their key, and the move was not followed; the keys are in the lines \
             written when each was first stated",
            counts.declined_id_moved
        );
    }
    if counts.declined_stated_id_mismatch > 0 {
        eprintln!(
            "dz-publisher-runtime: {} offers were declined because the adapter and \
             [refdata] id_allocation disagree on whether Instrument IDs are stated: an offer with \
             no ID under \"stated\", or a stated ID under another allocation",
            counts.declined_stated_id_mismatch
        );
    }
    if counts.declined_strike_unfixed > 0 {
        eprintln!(
            "dz-publisher-runtime: {} times a fixed strike was restated as pending, and the \
             published strike stood",
            counts.declined_strike_unfixed
        );
    }
    if counts.declined_strike_presence > 0 {
        eprintln!(
            "dz-publisher-runtime: {} times a strike was stated for an instrument already \
             published without one, which went on being published without one",
            counts.declined_strike_presence
        );
    }
}

/// Whether a repetition of the same failure is worth another line.
///
/// **The first one, then one per decade: 1, 10, 100, 1,000.** The tick body runs
/// every 10ms, so a permanent refusal printed on each of them is up to a hundred
/// lines a second — which does not inform an operator, it teaches them to turn
/// the log off, and it buries every other line in the process. A decade
/// schedule states the first occurrence promptly, keeps saying so while the
/// order of magnitude is still changing, and costs four lines an hour where the
/// unfiltered version costs three hundred thousand.
///
/// The count itself is not sampled — see
/// [`SnapshotRefusals`](crate::SnapshotRefusals) — so what a line drops is a
/// repetition and never the evidence.
const fn worth_a_line(count: u64) -> bool {
    match count {
        0 => false,
        1 => true,
        // `is_power_of_ten` does not exist; a divisor walk on a `u64` this
        // small is a handful of divisions on a path that only runs when
        // something has already gone wrong.
        mut n => {
            while n % 10 == 0 {
                n /= 10;
            }
            n == 1
        }
    }
}

/// Whether a count that went from `before` to `now` passed a value
/// [`worth_a_line`] prints for.
///
/// For a count read once a tick rather than at each increment: one poll can
/// decline a whole set at once, so the count may step over 10 without ever
/// being 10 when it is read.
const fn reached_a_new_decade(before: u64, now: u64) -> bool {
    now > before && (before == 0 || now.ilog10() > before.ilog10())
}

/// The startup line stating the process's periodic snapshot budget.
fn budget_line(budget: std::num::NonZeroU64) -> String {
    let per_tick = crate::budget::SnapshotBudget::new(budget).per_tick();
    format!(
        "`[egress] snapshot_budget` is {budget} bytes a second ({} Mbit/s), {per_tick} bytes \
         per {TICK:?} tick, shared by every channel's periodic snapshots",
        budget.get().saturating_mul(8) / 1_000_000
    )
}

/// The line for ticks the snapshot budget could not carry.
fn overrun_line(overruns: u64, budget: u64) -> String {
    format!(
        "dz-publisher-runtime: on {overruns} ticks so far the periodic snapshots due wanted more \
         than `[egress] snapshot_budget` ({budget} bytes a second) carries, so the channels are \
         lapping more slowly than their `[[feed]] snapshot_cycle` states; raise the budget or \
         lengthen a cycle"
    )
}

/// The line for snapshot laps the budget held back past their cycle.
fn laps_held_line(held: u64, budget: u64) -> String {
    format!(
        "dz-publisher-runtime: {held} snapshot laps so far were held back past their cycle \
         because `[egress] snapshot_budget` ({budget} bytes a second) could not take on their \
         channel beside the deep snapshots other channels had in flight; raise the budget or \
         lengthen a cycle"
    )
}

/// The line for snapshot laps longer than their schedule allowed.
fn laps_late_line(late: u64) -> String {
    format!(
        "dz-publisher-runtime: {late} snapshot laps so far were held back because a snapshot \
         was still being sent when the next instrument fell due; `[[feed]] snapshot_rate` \
         cannot carry those books in the `[[feed]] snapshot_cycle`, so raise the rate or \
         lengthen the cycle"
    )
}

/// The line for offers declined as stating a venue key the configuration did
/// not declare.
fn undeclared_venue_key_line(declined: u64) -> String {
    format!(
        "dz-publisher-runtime: {declined} offers so far stated a venue key other than their \
         symbol, and [refdata] declares venue_keys = \"symbol\"; every such offer is declined \
         until the adapter and the configuration agree"
    )
}

/// What one tick body is handed: everything a caller decides about the tick,
/// so that [`Ticker::tick`] is the one way into the body.
///
/// The fields are public so a caller states every one of them where it builds
/// the tick, and a test states them too.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Tick {
    /// The time to hand [`Adapter::on_tick`]: the wall clock in nanoseconds
    /// since the Unix epoch, the timeline a payload's receive stamp is on.
    /// [`Ticker::tick`] makes it non-decreasing before the hook sees it.
    ///
    /// `None` runs the body without calling the hook. No live loop passes it:
    /// both hand the publisher's own clock. It is reserved for a replay's
    /// `RecordedTickSource`, whose ticks after the recording's last step are
    /// timed by the host clock. The adapter must not see that time, which
    /// would make the run's output depend on how fast it ran.
    pub now_ns: Option<u64>,
    /// How long after the tick was due the body starts. Recorded as
    /// `dz_publisher_tick_lateness_seconds`.
    pub late: Duration,
    /// Whether the body polls the adapter's listings.
    pub listings: Listings,
    /// Which clock the body's periodic snapshot rotation reads.
    pub snapshots: Snapshots,
}

/// How a tick body polls the adapter's listings.
///
/// The poll decides which instruments are admitted, so which payloads emit
/// and which are dropped. Whoever decides when ticks fall decides this too:
/// live, the publisher's own clock; in a replay of a recording, recorded time,
/// so that what is admitted is a property of the recording and not of how
/// fast the host ran it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Listings {
    /// When [`Publisher::poll_listings`] calls the poll due: once per
    /// [`LISTING_POLL`](crate::LISTING_POLL) of the publisher's own clock.
    /// The live rule, and the inline loop's live ticks'.
    Gate,
    /// Now, with [`Publisher::poll_listings_now`], whatever the publisher's
    /// clock says.
    Now,
    /// Not at all: the adapter's `poll_listings` is not called on this tick.
    Skip,
}

/// Which clock a tick body's periodic snapshot rotation and snapshot pacers
/// read.
///
/// The rotation calls [`Adapter::snapshot`], and when it falls decides which
/// payloads a snapshot comes between. The pacers decide which tick each of
/// its datagrams leaves on. Live, that is the publisher's own clock. In a
/// replay of a recording it is recorded time, for the reason [`Listings`] is:
/// on the publisher's clock, where the snapshots fell would be a property of
/// how fast the host ran the replay.
///
/// The recovery snapshots a reset obliged are not paced by a clock at all.
/// They are taken on whichever tick follows the reset, whatever this says,
/// and sent whole.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Snapshots {
    /// Due on [`Publisher::periodic_snapshot`]'s reading of the publisher's
    /// own monotonic clock. The live rule, and the inline loop's live ticks'.
    Clock,
    /// Due on this reading instead, in nanoseconds: a replay's recorded time.
    /// Every reading the rotation is handed must come from one timeline, as
    /// it schedules each snapshot from the last.
    At(u64),
    /// Not at all: the rotation is neither read nor advanced, and no
    /// snapshot in flight is sent, on this tick.
    Skip,
    /// The last tick of a replay, at this reading of recorded time: every
    /// channel's snapshot in flight is sent to its end, whole, before the
    /// recoveries owed are served, and no periodic snapshot is captured.
    ///
    /// The run ends after this tick. Paced, a snapshot still in flight would
    /// be cut short by the teardown, and a recovery owed on its channel waits
    /// for the slot and would never be sent. The datagrams sent to finish a
    /// snapshot call no adapter method, so the adapter's calls are the same
    /// whichever host ran the replay.
    Drain(u64),
}

/// One tick body, and what it remembers between ticks.
///
/// Its own type so that both input models run the same one: the inline model
/// from [`inline::publish`](crate::inline::publish), between inputs' turns,
/// and the threaded one between batches. Public so a test can drive one tick
/// body against a harness publisher, as [`Drain`](crate::threaded::Drain) is.
#[derive(Default)]
pub struct Ticker {
    /// A fan-out member is named the first time it is seen to be gone and
    /// never again: the drop is permanent by construction, so a line per tick
    /// would be a line per tick forever. The exit report names the whole set
    /// again.
    named_dropped: Vec<String>,
    /// A member whose route is down is named when it goes down and again when
    /// it comes back, and not in between: it refuses every datagram while it is
    /// down, so anything per datagram or per tick is noise.
    routes: HashMap<String, RouteState>,
    /// The count of offers declined for stating a venue key the configuration
    /// did not declare, as of the last tick. A line is printed when the count
    /// reaches a new decade since then, on the schedule [`worth_a_line`]
    /// states: the mismatch declines every keyed offer on every poll, so a
    /// line per decline would be a line per instrument per poll.
    undeclared_venue_keys: u64,
    /// The `now_ns` the last [`Adapter::on_tick`] was handed. The next is never
    /// less: a wall clock stepped backwards would otherwise hold every unit an
    /// adapter keeps until the clock passed its deadline a second time, and an
    /// adapter comparing two readings would see time run backwards.
    last_tick_ns: u64,
    /// [`Publisher::snapshot_laps_late`] as of the last tick. A line is
    /// printed when it moves to a count [`worth_a_line`] prints for: a lap
    /// ends a few times a cycle, so a line per tick while the count holds
    /// would repeat one line a hundred times a second.
    laps_late: u64,
    /// [`Publisher::snapshot_schedule_overruns`] as of the last tick, for
    /// the reason [`laps_late`](Self::laps_late) is kept.
    schedule_overruns: u64,
    /// [`Publisher::snapshot_laps_held`] as of the last tick, for the reason
    /// [`laps_late`](Self::laps_late) is kept.
    laps_held: u64,
}

impl Ticker {
    /// A tick body that has not run yet.
    #[must_use]
    pub fn new() -> Self {
        Self {
            named_dropped: Vec::new(),
            routes: HashMap::new(),
            undeclared_venue_keys: 0,
            last_tick_ns: 0,
            laps_late: 0,
            schedule_overruns: 0,
            laps_held: 0,
        }
    }

    /// Poll listings, call the adapter's time hook when `tick` carries a time,
    /// serve what is owed, and tick once. `Some` when a guard fired.
    ///
    /// The only way into the tick body. The hook is handed the larger of
    /// `tick.now_ns` and the last time it was handed: that clamp lives here and
    /// nowhere else, so no caller can hand the adapter a time that goes back.
    /// `tick.late` is recorded as `dz_publisher_tick_lateness_seconds`.
    pub fn tick<S: StateStore, K: Clock + Clone>(
        &mut self,
        publisher: &RefCell<Publisher<S, K>>,
        adapter: &Arc<Mutex<Box<dyn Adapter>>>,
        tick: Tick,
    ) -> Option<Exit> {
        let Self {
            named_dropped,
            routes,
            undeclared_venue_keys,
            last_tick_ns,
            laps_late,
            schedule_overruns,
            laps_held,
        } = self;
        // One synchronous critical section, and nothing awaited inside it. See
        // the module note: a borrow held across an await here is a panic rather
        // than a compile error.
        {
            let mut publisher = publisher.borrow_mut();
            publisher
                .metrics()
                .process()
                .observe_tick_lateness(tick.late.as_secs_f64());
            'held: {
                let mut held = adapter.lock().unwrap_or_else(|held| held.into_inner());
                // Live, on the publisher's own gate. A replay of a recording
                // states `Now` or `Skip` from recorded time instead: see
                // `Listings`.
                match tick.listings {
                    Listings::Gate => {
                        publisher.poll_listings(&mut **held);
                    }
                    Listings::Now => publisher.poll_listings_now(&mut **held),
                    Listings::Skip => {}
                }
                // A poll whose flush failed left IDs that are not known to be
                // durable. Nothing below may send a snapshot or a recovery that
                // names one: the tick reads the fault first and ends the
                // process.
                if publisher.refdata().fault().is_some() {
                    break 'held;
                }
                // A shard name the venue offered that this document has no
                // channel for. Named here rather than left to the exit report,
                // because the instruments under it are being declined *now* and
                // the only series that could show it is a gauge at 0 — which
                // says a channel is empty and cannot say what was asked for.
                // The registry hands each distinct name back once and never
                // again, so this is a line per name and not a line per poll,
                // which matters because an adapter may re-offer its whole set
                // every second.
                let offered = publisher.take_unknown_shards();
                if !offered.is_empty() {
                    let configured: Vec<String> = (0..publisher.feeds().shard_count())
                        .filter_map(|index| publisher.feeds().shard_name(index))
                        .map(str::to_owned)
                        .collect();
                    for name in offered {
                        eprintln!("{}", unknown_shard_line(&name, &configured));
                    }
                }
                // An adapter stating its own venue keys under a configuration
                // that declares none. Every keyed offer is declined on every
                // poll, so on the decade schedule rather than per offer.
                let undeclared = publisher.refdata().counts().declined_venue_key_undeclared;
                if reached_a_new_decade(*undeclared_venue_keys, undeclared) {
                    eprintln!("{}", undeclared_venue_key_line(undeclared));
                }
                *undeclared_venue_keys = undeclared;
                // An instrument declined because the ID its symbol derives is
                // taken, zero, or below the floor. Once per symbol, as above.
                let stated = publisher.refdata().id_allocation() == IdAllocation::Stated;
                for declined in publisher.take_unavailable_ids() {
                    if stated {
                        eprintln!("{}", stated_collision_line(&declined));
                    } else {
                        eprintln!("{}", unavailable_id_line(&declined));
                    }
                }
                // A key whose stated ID moved. Once per key, as above.
                for moved in publisher.take_moved_ids() {
                    eprintln!("{}", moved_id_line(&moved));
                }
                // A liquidation refused while its trade was published. The
                // refusal series counts it beside trades refused outright, so
                // only this line says the trade went out. Once per
                // instrument, as above.
                for (instrument, error) in publisher.take_refused_liquidations() {
                    let symbol = publisher
                        .refdata()
                        .definition(instrument)
                        .map(|definition| definition.symbol);
                    eprintln!("{}", refused_liquidation_line(symbol.as_ref(), error));
                }
                // The adapter's time hook. After the poll, so an instrument
                // admitted on this tick can be released into; before the
                // recovery snapshots, so a `desynchronised` said here gets its
                // snapshot on this tick, captured after its reset. What it
                // packs leaves in `publisher.tick()` below.
                //
                // The caller's time, made non-decreasing: see `last_tick_ns`.
                // A tick with no time runs the rest of the body and leaves
                // the hook, and the time it last saw, alone.
                if let Some(now_ns) = tick.now_ns {
                    let now_ns = now_ns.max(*last_tick_ns);
                    *last_tick_ns = now_ns;
                    let mut sink = TickSink::new(&mut *publisher);
                    held.on_tick(now_ns, &mut sink);
                    // A scope the adapter opened to attribute a held event
                    // ends with the hook, so nothing after it is measured from
                    // that payload.
                    sink.close_scope();
                }
                // The recovery snapshots an `InstrumentReset` obliged. Served
                // here rather than inside the adapter's own callback because
                // capturing a book is a walk of it, and because a snapshot has
                // to be captured *after* the reset that announced it — a
                // subscriber discards any snapshot for the instrument with an
                // older anchor. Whatever `tick.snapshots` says: a recovery is
                // owed, not paced.
                //
                // Each is captured and sent whole, never paced. A
                // market-by-price capture that refuses is not retried: the
                // next consistency check will announce the instrument again
                // with a fresh anchor. A market-by-order one is retried next
                // tick at the same anchor, because its instrument stays held
                // until it succeeds. One whose channel still has a snapshot in
                // flight waits for it, held, and is served on the tick after
                // its end.
                //
                // Every refusal is counted before it is printed, and printed on
                // the decade schedule `worth_a_line` states — including
                // `NotReady`, which is filtered here as it is below because a
                // book that has not bootstrapped is the expected refusal and the
                // count is where it is recorded.
                // The last tick of a replay ends every snapshot in flight
                // first, so the recoveries waiting on those slots go out now.
                if let Snapshots::Drain(_) = tick.snapshots {
                    for error in publisher.finish_snapshots() {
                        report_snapshot_refusal("a drained", &error, &publisher);
                    }
                }
                for error in publisher.recover_owed(&**held) {
                    report_snapshot_refusal("a recovery", &error, &publisher);
                }
                // The periodic rotations, which are what a subscriber joining
                // mid-session bootstraps from. Every instrument the rotations
                // have due, one shard at a time, while the process's snapshot
                // budget carries them; see `crate::budget`. Each rotation
                // yields only what its own schedule made due, so the work is
                // bounded by the schedules and the budget, not by the
                // published set. A shard whose channel still has a snapshot
                // in flight, or whose pacer still owes for one finished whole,
                // captures none.
                //
                // A refusal is reported and the rotation has already stepped
                // past the instrument, so a book that has not bootstrapped
                // costs one slot of one lap rather than the rotation.
                //
                // Live, on the publisher's own clock. A replay of a recording
                // states recorded time, or skips the rotation on a tick the
                // host timed: see `Snapshots`.
                let periodic = match tick.snapshots {
                    Snapshots::Clock => publisher.periodic_snapshots(&**held),
                    Snapshots::At(now_ns) => publisher.periodic_snapshots_at(&**held, now_ns),
                    Snapshots::Skip | Snapshots::Drain(_) => Vec::new(),
                };
                for error in periodic {
                    report_snapshot_refusal("a periodic", &error, &publisher);
                }
                // Then every channel's snapshot in flight, as far as its pacer
                // allows: on the clock the rotation read, so a replay's
                // snapshot datagrams fall on recorded time too, and not at all
                // on a tick that skips the rotation. See `crate::pacing`.
                let paced = match tick.snapshots {
                    Snapshots::Clock => publisher.pace_snapshots(),
                    Snapshots::At(now_ns) | Snapshots::Drain(now_ns) => {
                        publisher.pace_snapshots_at(now_ns)
                    }
                    Snapshots::Skip => Vec::new(),
                };
                for error in paced {
                    report_snapshot_refusal("a paced", &error, &publisher);
                }
            }
            // A fan-out member that has been dropped is silent by design — the
            // send that lost it returned `Ok`, because the alternative is one
            // auxiliary consumer's socket deciding what happens to a
            // `Sequence Number`. Read between ticks and named once, which is
            // where that silence ends.
            for dropped in publisher.dropped_sinks() {
                let name = dropped.to_string();
                if !named_dropped.contains(&name) {
                    eprintln!("dz-publisher-runtime: no longer sending to {name}");
                    named_dropped.push(name);
                }
            }
            for line in route_transitions(routes, &publisher.route_states()) {
                eprintln!("dz-publisher-runtime: {line}");
            }
            let exit = publisher.tick();
            // The periodic step counted whether the budget carried what the
            // cycles made due. Printed when the count moves, on the decade
            // schedule, because a document that asks for more than the budget
            // carries asks for it on most ticks thereafter and one line per
            // tick is a hundred a second. The exit report names the total, and
            // `dz_publisher_snapshot_schedule_overruns_total` carries it.
            let overruns = publisher.snapshot_schedule_overruns();
            if overruns != *schedule_overruns && worth_a_line(overruns) {
                eprintln!("{}", overrun_line(overruns, publisher.snapshot_budget()));
            }
            *schedule_overruns = overruns;
            // A lap the snapshot rate could not carry. Counted when the lap
            // ends, so printed when the count moves, on the decade schedule.
            let late = publisher.snapshot_laps_late();
            if late != *laps_late && worth_a_line(late) {
                eprintln!("{}", laps_late_line(late));
            }
            *laps_late = late;
            // A lap the budget held back for other channels' groups. The
            // same schedule, on its own count.
            let held = publisher.snapshot_laps_held();
            if held != *laps_held && worth_a_line(held) {
                eprintln!("{}", laps_held_line(held, publisher.snapshot_budget()));
            }
            *laps_held = held;
            exit
        }
    }
}

/// Print a snapshot refusal, on the schedule [`worth_a_line`] states.
///
/// The count comes from the publisher rather than from a local, so that the
/// number in the line is the same number the exit report prints and there is
/// one place a refusal is tallied.
fn report_snapshot_refusal<S: StateStore, K: Clock + Clone>(
    which: &str,
    error: &SnapshotError,
    publisher: &Publisher<S, K>,
) {
    let counts = publisher.snapshot_refusals();
    // `NotReady` is the expected refusal — the rotation has stepped past the
    // instrument and comes back on the next lap — so it is worded as a book
    // that is not ready rather than as a failure. It is no longer discarded:
    // *never ready* and *not ready yet* read identically in one line, and the
    // count is what separates them.
    if matches!(error, SnapshotError::Adapter(AdapterError::NotReady { .. })) {
        if worth_a_line(counts.not_ready) {
            eprintln!(
                "dz-publisher-runtime: {which} snapshot found a book that is not ready \
                 ({} so far): {error}",
                counts.not_ready
            );
        }
    } else if worth_a_line(counts.refused) {
        eprintln!(
            "dz-publisher-runtime: {which} snapshot was refused ({} so far): {error}",
            counts.refused
        );
    }
}

/// Wait for `SIGTERM` or `SIGINT`.
#[cfg(unix)]
pub(crate) async fn signalled() {
    use tokio::signal::unix::{signal, SignalKind};
    // A handler that cannot be installed is not a reason to refuse to publish:
    // the process is still killable, and the cost is an abrupt end rather than
    // an `EndOfSession`. Reported and then waited on forever, so the select
    // branch simply never fires.
    let install = |kind: SignalKind, name: &str| match signal(kind) {
        Ok(stream) => Some(stream),
        Err(error) => {
            eprintln!("dz-publisher-runtime: no {name} handler: {error}");
            None
        }
    };
    let mut term = install(SignalKind::terminate(), "SIGTERM");
    let mut interrupt = install(SignalKind::interrupt(), "SIGINT");
    match (term.as_mut(), interrupt.as_mut()) {
        (Some(term), Some(interrupt)) => {
            tokio::select! {
                _ = term.recv() => {},
                _ = interrupt.recv() => {},
            }
        }
        (Some(one), None) | (None, Some(one)) => {
            one.recv().await;
        }
        (None, None) => std::future::pending().await,
    }
}

#[cfg(not(unix))]
pub(crate) async fn signalled() {
    // Nothing to install. The publisher runs until a guard fires.
    std::future::pending().await
}

/// The event sink the driver writes into, reaching the publisher through the
/// cell they share.
///
/// Nothing here awaits, which is what makes the borrow safe; see the module
/// note.
pub(crate) struct SharedSink<'a, S: StateStore, K: Clock + Clone>(
    pub(crate) &'a RefCell<Publisher<S, K>>,
);

/// **Every method, and that is the point of writing them all out.** A wrapper
/// that forwards some of a trait and defaults the rest compiles, runs, and
/// silently drops whatever it forgot — the driver's own wrapper did exactly that
/// with `desynchronised` until it was noticed, which meant an adapter could say
/// its book had diverged and nothing downstream would hear it. So each method
/// is here explicitly rather than inherited, and a method added to `EventSink`
/// should be added here in the same change.
impl<S: StateStore, K: Clock + Clone> EventSink for SharedSink<'_, S, K> {
    fn upstream_message(&mut self, message_type: &'static str) {
        self.0.borrow_mut().upstream_message(message_type);
    }

    fn payload_scope(&mut self, recv_ts_ns: Option<u64>) {
        self.0.borrow_mut().payload_scope(recv_ts_ns);
    }

    fn drained(&mut self) {
        self.0.borrow_mut().drained();
    }

    fn event(&mut self, event: Event<'_>) {
        self.0.borrow_mut().event(event);
    }

    fn batch_boundary(&mut self, batch_id: Option<u64>, batch_ts_ns: u64) {
        self.0.borrow_mut().batch_boundary(batch_id, batch_ts_ns);
    }

    fn desynchronised(&mut self, instrument: dz_adapter_core::InstrumentRef, reason: Desync) {
        self.0.borrow_mut().desynchronised(instrument, reason);
    }

    fn book_lost(&mut self, reason: Desync) {
        self.0.borrow_mut().book_lost(reason);
    }
}

/// Written out, for the reason the [`EventSink`] methods are: the default
/// would send every held datagram at every batch end.
impl<S: StateStore, K: Clock + Clone> crate::threaded::BatchSink for SharedSink<'_, S, K> {
    fn batch_applied(&mut self) {
        crate::threaded::BatchSink::batch_applied(&mut *self.0.borrow_mut());
    }
}

/// The event sink [`Adapter::on_tick`] writes into: the publisher's own, less
/// what a tick is not.
///
/// A tick is not an upstream message, so `upstream_message` and
/// `upstream_identity` are dropped. Forwarded, `upstream_message` would feed
/// the idle guard's upstream half, and a hook that named a message on every
/// tick with nothing to publish would make the guard read *upstream in,
/// nothing out* on a quiet market and end a healthy process. `drained` is
/// dropped because the tick body flushes anyway.
///
/// What it forwards: `event`, `batch_boundary`, which a block closed by its
/// grace states here, `desynchronised`, `book_lost`, and `payload_scope`,
/// whose open scope [`close_scope`](Self::close_scope) closes.
///
/// Every method is written out, for the reason [`SharedSink`]'s are: a method
/// added to `EventSink` has to be decided here, not inherited.
struct TickSink<'a, E: EventSink + ?Sized> {
    out: &'a mut E,
    /// Whether the adapter left a payload scope open, so the tick body can
    /// close it once the hook returns.
    scope_open: bool,
}

impl<'a, E: EventSink + ?Sized> TickSink<'a, E> {
    fn new(out: &'a mut E) -> Self {
        Self {
            out,
            scope_open: false,
        }
    }

    /// Close a scope the adapter opened and did not close.
    fn close_scope(&mut self) {
        if self.scope_open {
            self.out.payload_scope(None);
            self.scope_open = false;
        }
    }
}

impl<E: EventSink + ?Sized> EventSink for TickSink<'_, E> {
    fn upstream_message(&mut self, _message_type: &'static str) {}

    fn upstream_identity(&mut self, _sid: Option<u64>, _seq: Option<u64>) {}

    fn event(&mut self, event: Event<'_>) {
        self.out.event(event);
    }

    /// Taken. A block closed by its grace states its boundary here, and it
    /// leaves in this tick with the block's events.
    fn batch_boundary(&mut self, batch_id: Option<u64>, batch_ts_ns: u64) {
        self.out.batch_boundary(batch_id, batch_ts_ns);
    }

    /// Taken, so an event held from an earlier payload is measured from that
    /// payload's receipt rather than from the tick.
    fn payload_scope(&mut self, recv_ts_ns: Option<u64>) {
        self.scope_open = recv_ts_ns.is_some();
        self.out.payload_scope(recv_ts_ns);
    }

    fn drained(&mut self) {}

    fn desynchronised(&mut self, instrument: InstrumentRef, reason: Desync) {
        self.out.desynchronised(instrument, reason);
    }

    fn book_lost(&mut self, reason: Desync) {
        self.out.book_lost(reason);
    }
}

/// The adapter, reachable from both the driver and the tick.
///
/// # Why this exists
///
/// [`Driver`](dz_ingress_core::Driver) takes `&mut dyn Adapter` and holds it
/// for as long as it runs, which is forever. The runtime also has to call
/// [`Adapter::poll_listings`] on a cadence and
/// [`Adapter::snapshot`] on demand, and those are the runtime's precisely
/// because the cadence and the framing are what a subscriber's recovery depends
/// on. One `&mut` cannot serve both, so the adapter is shared and the driver is
/// handed a delegate.
///
/// `Mutex` and not `RefCell` because [`Adapter`] is `Send` and a delegate that
/// was not could not be one. It is uncontended: the driver and the tick are two
/// futures in one task, and neither locks across an await.
///
/// `message_types` is copied out at construction rather than delegated, and it
/// has to be: the method returns a borrow, and there is no way to lend one out
/// of a lock. Copying is correct rather than a workaround — the boundary
/// declares the set up front, at startup, so that every series exists before a
/// message arrives.
pub(crate) struct SharedAdapter {
    inner: Arc<Mutex<Box<dyn Adapter>>>,
    message_types: Vec<&'static str>,
}

impl SharedAdapter {
    pub(crate) fn new(
        inner: Arc<Mutex<Box<dyn Adapter>>>,
        message_types: Vec<&'static str>,
    ) -> Self {
        Self {
            inner,
            message_types,
        }
    }

    fn held(&self) -> std::sync::MutexGuard<'_, Box<dyn Adapter>> {
        self.inner.lock().unwrap_or_else(|held| held.into_inner())
    }
}

impl Adapter for SharedAdapter {
    fn message_types(&self) -> &[&'static str] {
        &self.message_types
    }

    fn poll_listings(&mut self, out: &mut dyn ListingSink) {
        self.held().poll_listings(out);
    }

    /// Forwarded rather than defaulted, and the default is why: it is `None`,
    /// so a wrapper that inherited it would answer "this venue publishes no
    /// clock of its own" for every venue — leaving the venue-to-receive
    /// latency family at zero across all four of its pre-created children,
    /// which is the shape of a stopped feed rather than of a missing
    /// declaration.
    fn source_timestamp_kind(&self) -> Option<VenueTimestampKind> {
        self.held().source_timestamp_kind()
    }

    fn on_connected(
        &mut self,
        conn: ConnectionId,
        out: &mut dyn UpstreamSink,
    ) -> Result<(), AdapterError> {
        self.held().on_connected(conn, out)
    }

    /// Forwarded rather than defaulted, and the default is why: it is a no-op
    /// that answers `Ok(())`. A wrapper that inherited it would report every
    /// venue as having nothing outstanding, on every cadence, for ever — and
    /// the failure that reaches an operator is the one this method exists to
    /// close: an instrument admitted mid-session gets an `Instrument ID`, a
    /// definition on the reference-data port and a place in the manifest, and
    /// never a subscription, with a healthy feed and a manifest saying it is
    /// published. A refusal would at least be counted. This says nothing.
    fn poll_upstream(
        &mut self,
        conn: ConnectionId,
        out: &mut dyn UpstreamSink,
    ) -> Result<(), AdapterError> {
        self.held().poll_upstream(conn, out)
    }

    fn on_disconnected(&mut self, conn: ConnectionId, reason: DisconnectReason) {
        self.held().on_disconnected(conn, reason);
    }

    /// Written out for the rule, and never called: the runtime ticks the
    /// shared box, not this delegate. A delegate that inherited the default
    /// would silently stop the venue's ticks the day something did tick it.
    fn on_tick(&mut self, now_ns: u64, out: &mut dyn EventSink) {
        self.held().on_tick(now_ns, out);
    }

    fn on_payload(
        &mut self,
        payload: &Payload<'_>,
        out: &mut dyn EventSink,
    ) -> Result<(), ParseError> {
        self.held().on_payload(payload, out)
    }

    /// Forwarded rather than defaulted, and the default is why: it refuses. A
    /// wrapper that inherited it would report every venue's book as
    /// unimplemented.
    fn snapshot(
        &self,
        instrument: InstrumentRef,
        out: &mut dyn SnapshotSink,
    ) -> Result<DepthBound, AdapterError> {
        self.held().snapshot(instrument, out)
    }

    /// Written out for the rule, and never called: the runtime snapshots the
    /// shared box, not this delegate. The default refuses, so a delegate that
    /// inherited it would report every venue's order book as unimplemented
    /// the day something did ask it.
    fn snapshot_orders(
        &self,
        instrument: InstrumentRef,
        out: &mut dyn OrderSnapshotSink,
    ) -> Result<(), AdapterError> {
        self.held().snapshot_orders(instrument, out)
    }
}

/// Whether a fatal error on `connection` ends the process.
///
/// **That connection's role decides it, and that is the whole of what a role
/// decides about a live run** — see
/// [`SourceRole::fatal_error_ends_the_process`]. A role is read in two other
/// places, neither of them here: [`primary_connection`], on the replay path,
/// and the credential rule in [`crate::config`] at load, which asks
/// [`SourceRole::credential_may_be_shared_with`] whether a pair of blocks may
/// state one credential.
/// `Driver::run` returns only on
/// [`IngressError::Fatal`](dz_ingress_core::IngressError::Fatal), which any
/// non-retryable connect, send or receive operation can report: a
/// per-connection configuration fault found at connect most of all, an invalid
/// endpoint, a missing credential path or an unsupported scheme, and equally a
/// message the transport cannot carry at all. A `comparison` connection answers
/// `false`, so a mistyped URL on a connection that by design must not reach the
/// wire cannot take the healthy primary down — nor keep it down across
/// restarts, with a fault that lives in the file a supervisor hands back. A
/// `primary` and an `upstream-partition` answer `true`: what an upstream
/// partition carries arrives on no other connection, so a publisher that
/// carried on without it would serve that subset stale while every other signal
/// said it was well.
///
/// A document that declares no upstream connections has one implicit
/// connection and no role to read, so every input ends the process and the
/// behaviour is exactly what a single-connection publisher has always had. An
/// input the document does not name cannot happen — `check_sources` holds the
/// two sets equal before this — and if it ever did, ending the process is the
/// answer that does not silently keep a publisher running past a fault.
///
/// The cost of answering `false` is stated on
/// [`poll_first_fatal_run_to_give_up`]: that connection is then down until
/// somebody restarts the process, because nothing else retries a fatal error.
pub(crate) fn fatal_ends_the_process(sources: &[Source], connection: ConnectionId) -> bool {
    sources.is_empty()
        || sources
            .iter()
            .find(|source| source.connection == connection)
            .is_none_or(|source| source.role.fatal_error_ends_the_process())
}

/// Poll every run, and return only when a run **whose failure is fatal** has
/// given up.
///
/// A run whose failure is not fatal is reported through `report`, dropped from
/// the set, and the publisher carries on. `Driver::run` returns only on a fatal
/// error, so such a run is permanently done and polling it again would panic;
/// leaving it out of the set is also what leaves its `connection_state` at 0,
/// which is the alert for a connection that never came up.
///
/// **Nothing retries it, and a restart is what does.** Several of the causes of
/// a fatal error are only fatal for one attempt — a credential path that does
/// not exist yet is the plain one, under late secret injection — and before this
/// the process exited and both sources came back. The trade is deliberate: a
/// source that by design must not reach the wire must not be able to take the
/// wire down with it, and the cost is that a fault which used to clear on a
/// restart the process took itself now needs one somebody takes. The report says
/// so, because "carries on without it" on its own reads like a wait.
///
/// Every run still in the set is polled on every pass, including after one
/// whose failure is not fatal has ended in the same pass — so each has
/// registered its waker and this parks rather than spins. Returning as soon as
/// one of those ended would leave the runs after it in the vector unpolled and
/// their wakers unregistered, which is a publisher that stops noticing its own
/// upstreams.
///
/// The `bool` beside each run is
/// [`SourceRole::fatal_error_ends_the_process`] for the connection that run
/// drives, answered by [`fatal_ends_the_process`]. Nothing here reads a role:
/// what this needs is that one answer per run, and taking it as a `bool` is
/// what lets the mechanism be exercised without a transport.
pub(crate) fn poll_first_fatal_run_to_give_up<F, E>(
    runs: &mut Vec<(bool, F)>,
    cx: &mut std::task::Context<'_>,
    mut report: impl FnMut(&'static str, &E),
) -> std::task::Poll<(&'static str, E)>
where
    F: std::future::Future<Output = (&'static str, E)> + Unpin,
{
    let mut index = 0;
    while index < runs.len() {
        match poll_run(runs, index, cx, &mut report) {
            RunStep::Pending => index += 1,
            // The next run now sits at this index.
            RunStep::Dropped => {}
            RunStep::GaveUp(connection, error) => {
                return std::task::Poll::Ready((connection, error))
            }
        }
    }
    std::task::Poll::Pending
}

/// What polling one run once came to.
pub(crate) enum RunStep<E> {
    /// Still running. It has registered its waker, or woken itself to take
    /// another turn.
    Pending,
    /// It gave up and its failure is not fatal: reported and removed from the
    /// set, so the run that followed it now sits at its index.
    Dropped,
    /// It gave up and its failure is fatal: the process ends, naming it.
    GaveUp(&'static str, E),
}

/// Poll the run at `index` once.
///
/// One step of [`poll_first_fatal_run_to_give_up`], and its own function so
/// that the inline loop can check its tick between one run's turn and the
/// next. The rules are that function's: a run whose failure is not fatal is
/// passed to `report` and dropped, here and now, because `Driver::run` returns
/// only on a fatal error and polling it again would panic.
pub(crate) fn poll_run<F, E>(
    runs: &mut Vec<(bool, F)>,
    index: usize,
    cx: &mut std::task::Context<'_>,
    report: &mut impl FnMut(&'static str, &E),
) -> RunStep<E>
where
    F: std::future::Future<Output = (&'static str, E)> + Unpin,
{
    let (ends_the_process, run) = &mut runs[index];
    let std::task::Poll::Ready((connection, error)) = std::pin::Pin::new(run).poll(cx) else {
        return RunStep::Pending;
    };
    if *ends_the_process {
        return RunStep::GaveUp(connection, error);
    }
    report(connection, &error);
    // Dropped, and deliberately: the future has already returned `Ready`, so
    // there is nothing left in it to await.
    drop(runs.remove(index));
    RunStep::Dropped
}

/// The registry this publisher exposes, with the build that is running stamped
/// on it.
///
/// **The stamp goes on the registry rather than on the publisher, because it is
/// a statement about the process and not about the publishing.** It is set here
/// so that it is already on the gauge before the metrics server can be
/// scraped — a build that answered `dz_publisher_build_info` only once the
/// sockets were up would be unidentifiable for exactly the window an operator
/// is watching.
///
/// `version` is the argument [`run_with_version`] was handed, which is the same
/// string `--version` writes to stdout. **A gauge that read this crate's own
/// `CARGO_PKG_VERSION` here instead would report the runtime while the flag
/// reported the venue binary that linked it**: two numbers for one question,
/// with no failure anywhere — the scrape and the binary simply disagreeing
/// about which build is deployed.
///
/// The commit and the toolchain stay compile-time environment reads, which is
/// where a build stamps them. Absent is `unknown`, which is honest: a build
/// that did not stamp its commit cannot be asked what it was.
///
/// # Errors
///
/// Whatever [`register_venue_collectors`] refuses.
fn publisher_registry(
    version: &str,
    config: &PublisherMetricsConfig<'_>,
    venue_collectors: Vec<Box<dyn dz_publisher_metrics::prometheus::core::Collector>>,
) -> Result<Arc<PublisherMetrics>, StartupError> {
    let metrics = Arc::new(PublisherMetrics::new(config));
    register_venue_collectors(&metrics, venue_collectors)?;
    metrics.process().set_build_info(
        version,
        option_env!("DZ_PUBLISHER_COMMIT").unwrap_or("unknown"),
        option_env!("DZ_PUBLISHER_TOOLCHAIN").unwrap_or("unknown"),
    );
    Ok(metrics)
}

/// Registers a venue's own collectors into the second registry.
///
/// **Called after the normative set exists, because it cannot be called
/// before.** See [`Venue::collectors`](crate::Venue::collectors) for why its
/// argument arrives here rather than at construction.
///
/// # Errors
///
/// [`StartupError::VenueMetric`], for any of the three things that registry
/// refuses: a series name under the reserved `dz_publisher_` prefix, a label
/// named `venue` or `source_id` — which it applies as constant labels, so a
/// collector carrying either fails the whole scrape rather than one series —
/// and whatever the underlying registration rejects, a duplicate descriptor
/// being the one to expect.
///
/// Every one is a startup failure rather than a dropped collector. A publisher
/// that ran anyway would report one thing under the name of another, or serve
/// a scrape that fails whole, for as long as nobody looked.
fn register_venue_collectors(
    metrics: &PublisherMetrics,
    collectors: Vec<Box<dyn dz_publisher_metrics::prometheus::core::Collector>>,
) -> Result<(), StartupError> {
    for collector in collectors {
        metrics
            .venue_registry()
            .register(collector)
            .map_err(|source| StartupError::VenueMetric { source })?;
    }
    Ok(())
}

/// The route changes since the last reading, as log lines, and the reading
/// kept for the next one.
///
/// Keyed on the member's position as well as its display, because two members
/// of one fan-out can share a name. A member that goes from down to given up
/// gets no line here: the drop is named by the dropped-member line.
fn route_transitions(
    previous: &mut HashMap<String, RouteState>,
    now: &[RouteSink<'_>],
) -> Vec<String> {
    let mut lines = Vec::new();
    let mut next = HashMap::with_capacity(now.len());
    for sink in now {
        let key = format!(
            "{}/{}/{}/{}",
            sink.shard,
            sink.spec.as_str(),
            sink.port_role.as_str(),
            sink.member
        );
        let before = previous.get(&key).copied().unwrap_or(RouteState::Up);
        match (before, sink.state) {
            (RouteState::Up, RouteState::Down) => lines.push(format!(
                "the route is down for {sink}; holding its socket for up to {:?} from the \
                 first refused send",
                dz_publisher_egress::MAX_ROUTE_DOWN
            )),
            (RouteState::Down, RouteState::Up) => {
                lines.push(format!("the route is back for {sink}"));
            }
            _ => {}
        }
        next.insert(key, sink.state);
    }
    *previous = next;
    lines
}

#[cfg(test)]
mod tests {
    use super::*;
    use dz_publisher_metrics::prometheus::core::Collector;
    use dz_publisher_metrics::prometheus::IntCounter;

    /// Parse a command line written the way a shell hands it over: the
    /// arguments after the program name, and nothing else.
    fn invocation_of(args: &[&str]) -> Result<Invocation, StartupError> {
        invocation(args.iter().map(OsString::from))
    }

    fn route(shard: &'static str, member: usize, state: RouteState) -> RouteSink<'static> {
        RouteSink {
            spec: FeedSpec::TopOfBook,
            shard,
            port_role: PortRole::Mktdata,
            member,
            name: "mktdata",
            state,
        }
    }

    /// Down and back are each named once, a member given up on is not named
    /// back, and two members of one name — the transmitter and its reference
    /// stream, or one shard's and another's — are kept apart.
    #[test]
    fn route_changes_are_named_once_per_member() {
        use RouteState::{Down, GaveUp, Up};
        let mut seen = HashMap::new();

        assert!(route_transitions(&mut seen, &[route("a", 0, Up), route("a", 1, Up)]).is_empty());
        let down = route_transitions(&mut seen, &[route("a", 0, Down), route("a", 1, GaveUp)]);
        assert_eq!(down.len(), 1, "{down:?}");
        assert!(
            down[0].starts_with("the route is down for `mktdata`"),
            "{down:?}"
        );
        assert!(
            route_transitions(&mut seen, &[route("a", 0, Down), route("a", 1, GaveUp)]).is_empty(),
            "nothing new, nothing named"
        );
        let back = route_transitions(&mut seen, &[route("a", 0, Up), route("a", 1, GaveUp)]);
        assert_eq!(back, vec!["the route is back for `mktdata` on the mktdata port role of `top-of-book` on shard `a`".to_owned()]);

        let mut seen = HashMap::new();
        route_transitions(&mut seen, &[route("a", 0, Down), route("b", 0, Down)]);
        let lines = route_transitions(&mut seen, &[route("a", 0, Up), route("b", 0, GaveUp)]);
        assert_eq!(
            lines,
            vec!["the route is back for `mktdata` on the mktdata port role of `top-of-book` on shard `a`".to_owned()],
            "one shard back and the other given up on"
        );
    }

    /// A real file is still named bare, and still named after `--config`.
    ///
    /// The branch every other case here falls *past*, so a refusal that reached
    /// too far would take this with it: the whole cost of refusing an unknown
    /// option is that this must keep working.
    #[test]
    fn a_configuration_file_is_named_bare_or_after_the_option() {
        assert_eq!(
            invocation_of(&["/etc/dz/publisher.toml"]).expect("a bare path is a path"),
            Invocation::Config(PathBuf::from("/etc/dz/publisher.toml"))
        );
        assert_eq!(
            invocation_of(&["--config", "/etc/dz/publisher.toml"]).expect("and so is this one"),
            Invocation::Config(PathBuf::from("/etc/dz/publisher.toml"))
        );
        // A relative path, and one whose first character is not a letter: a
        // dash is what makes an argument an option, and `.` is not a dash.
        assert_eq!(
            invocation_of(&["./publisher.toml"]).expect("a relative path is a path"),
            Invocation::Config(PathBuf::from("./publisher.toml"))
        );
    }

    /// `--config=<path>` names the document `--config <path>` names.
    ///
    /// **The spelling a unit file writes.** `ExecStart` lines carry
    /// `--config=/etc/dz/publisher.toml` as readily as the two-argument form,
    /// and a reader that matched only the exact option would fall past it to
    /// the refusal below and report a known option as one this publisher does
    /// not know — the misdiagnosis-by-one-step that refusal exists to remove,
    /// for the spelling an operator is most likely to have written.
    #[test]
    fn a_configuration_file_is_named_by_the_joined_spelling_too() {
        assert_eq!(
            invocation_of(&["--config=/etc/dz/publisher.toml"])
                .expect("the joined spelling names a document"),
            Invocation::Config(PathBuf::from("/etc/dz/publisher.toml"))
        );
        // Nothing is split on a second `=`: the value runs to the end of the
        // argument, because a path is a path and one of them may contain one.
        assert_eq!(
            invocation_of(&["--config=/etc/dz/a=b.toml"]).expect(
                "the value ends where the \
                 argument does"
            ),
            Invocation::Config(PathBuf::from("/etc/dz/a=b.toml"))
        );
        // The two spellings are one option, so a second document is still a
        // second document however either of them was written.
        match invocation_of(&["--config=a.toml", "--config", "b.toml"]) {
            Err(StartupError::TwoConfigPaths { first, second, .. }) => {
                assert_eq!(first, "a.toml");
                assert_eq!(second, "b.toml");
            }
            other => panic!("the joined spelling did not name the first document: {other:?}"),
        }
    }

    /// `--config=` is the option asking for a value, not a file named nothing.
    ///
    /// The empty path would otherwise be opened and refused as a document that
    /// could not be read, which reports the failure one step away from the
    /// mistake — the same defect as refusing the joined spelling by name.
    #[test]
    fn the_joined_spelling_with_nothing_after_it_names_the_option() {
        match invocation_of(&["--config="]) {
            Err(StartupError::OptionNeedsValue { option, usage }) => {
                assert_eq!(option, CONFIG_OPTION);
                assert_eq!(usage, USAGE);
            }
            other => panic!("an empty value did not name the option: {other:?}"),
        }
    }

    /// Both spellings, because deployment tooling writes whichever it writes.
    #[test]
    fn the_version_is_asked_for_by_either_spelling() {
        assert_eq!(
            invocation_of(&["--version"]).expect("--version is an option"),
            Invocation::Version
        );
        assert_eq!(
            invocation_of(&["-V"]).expect("-V is the same option"),
            Invocation::Version
        );
    }

    /// `-V` and `-v` are not the same argument, and neither is a path.
    ///
    /// The lower-case spelling is nothing here, so it has to be refused by name
    /// rather than opened as a file — which is the defect this refusal exists
    /// for, met by the nearest possible typo.
    #[test]
    fn an_option_this_reader_does_not_know_is_refused_by_name() {
        // `--confg=` is the joined spelling of an option that does not exist:
        // accepting `--config=<path>` must not turn every `--anything=<value>`
        // into a document, and the whole argument is what an operator has to
        // find in their unit file.
        for option in ["--verison", "--nope", "-v", "-", "--confg=publisher.toml"] {
            // First, and after a configuration file that is perfectly good: an
            // option nobody reads is not a command line anybody meant, whichever
            // end of it the typo is at.
            for args in [vec![option], vec!["publisher.toml", option]] {
                match invocation_of(&args) {
                    Err(StartupError::UnknownOption {
                        option: named,
                        usage,
                    }) => {
                        assert_eq!(named, option);
                        assert_eq!(usage, USAGE);
                    }
                    other => panic!("{args:?} was not refused by name: {other:?}"),
                }
            }
        }
    }

    /// The forms that publish nothing are in the text an operator is shown.
    #[test]
    fn the_usage_names_every_accepted_form() {
        for form in ["--config", "--version", "-V", "--help", "-h"] {
            assert!(USAGE.contains(form), "{form} is not in the usage: {USAGE}");
        }
    }

    /// A publisher asked for nothing at all asks for a document, and names the
    /// forms it would take one in.
    #[test]
    fn a_command_line_with_no_configuration_file_names_the_usage() {
        match invocation_of(&[]) {
            Err(StartupError::NoConfigPath { usage }) => assert_eq!(usage, USAGE),
            other => panic!("an empty command line did not ask for a document: {other:?}"),
        }
    }

    /// The two forms that publish nothing win wherever they are written.
    ///
    /// **This is the one that costs a live publisher when it is wrong.** A
    /// reader that took only the first argument answers
    /// `--config publisher.toml --version` by composing everything and putting
    /// datagrams on a group — and that ordering is not exotic: the recorder
    /// beside this one takes it, and a unit file that runs a binary to ask what
    /// it is writes the configuration first.
    #[test]
    fn the_flags_that_publish_nothing_win_wherever_they_appear() {
        for args in [
            vec!["--config", "publisher.toml", "--version"],
            vec!["publisher.toml", "--version"],
            vec!["publisher.toml", "-V"],
        ] {
            assert_eq!(
                invocation_of(&args).expect("a version is still asked for"),
                Invocation::Version,
                "{args:?}"
            );
        }
        for args in [
            vec!["--help"],
            vec!["-h"],
            vec!["publisher.toml", "--help"],
            vec!["--config", "publisher.toml", "-h"],
        ] {
            assert_eq!(
                invocation_of(&args).expect("help is still asked for"),
                Invocation::Help,
                "{args:?}"
            );
        }
    }

    /// The first decisive argument answers, whichever kind it is.
    ///
    /// Both orders are here because both are decisions and neither is an
    /// exception: a version query is answered from the flag rather than from
    /// the rest of the line, and a line whose misspelling comes first is
    /// refused because that is what was read by then.
    #[test]
    fn the_first_decisive_argument_is_the_one_answered() {
        assert_eq!(
            invocation_of(&["--version", "--verison"]).expect("the flag was reached first"),
            Invocation::Version
        );
        assert_eq!(
            invocation_of(&["--help", "--verison"]).expect("and so was this one"),
            Invocation::Help
        );
        match invocation_of(&["--verison", "--version"]) {
            Err(StartupError::UnknownOption { option, .. }) => assert_eq!(option, "--verison"),
            other => panic!("the misspelling was reached first: {other:?}"),
        }
    }

    /// Two documents is a question about which, and there is no rule for it.
    ///
    /// Dropping either would answer it silently, and the answer that keeps
    /// running is the one nobody meant to keep.
    #[test]
    fn two_configuration_files_are_refused_rather_than_one_being_dropped() {
        for args in [
            vec!["a.toml", "b.toml"],
            vec!["--config", "a.toml", "--config", "b.toml"],
            vec!["a.toml", "--config", "b.toml"],
            vec!["--config", "a.toml", "b.toml"],
        ] {
            match invocation_of(&args) {
                Err(StartupError::TwoConfigPaths {
                    first,
                    second,
                    usage,
                }) => {
                    assert_eq!(first, "a.toml", "{args:?}");
                    assert_eq!(second, "b.toml", "{args:?}");
                    assert_eq!(usage, USAGE, "{args:?}");
                }
                other => panic!("{args:?} did not refuse the second file: {other:?}"),
            }
        }
    }

    /// An option with no value is refused as the option, not as the file.
    ///
    /// The second case is the one a wrong refusal reads badly on: a perfectly
    /// good document is on the line, so *no configuration file* would be
    /// pointing at the half of it that is right.
    #[test]
    fn an_option_with_no_value_is_named_rather_than_the_file() {
        for args in [vec!["--config"], vec!["publisher.toml", "--config"]] {
            match invocation_of(&args) {
                Err(StartupError::OptionNeedsValue { option, usage }) => {
                    assert_eq!(option, "--config", "{args:?}");
                    assert_eq!(usage, USAGE, "{args:?}");
                }
                other => panic!("{args:?} did not name the option: {other:?}"),
            }
        }
    }

    /// A version nobody set prints as an answer rather than as a blank line.
    ///
    /// Both halves matter to a consumer that compares: the trim, because
    /// surrounding whitespace is a difference no pin carries and stdout is
    /// written as given; and `unknown`, because an empty line reads as a flag
    /// that half works and would compare equal to nothing an operator holds.
    #[test]
    fn a_version_nobody_set_is_reported_as_unknown() {
        assert_eq!(reported_version(""), UNKNOWN_VERSION);
        assert_eq!(reported_version("   "), UNKNOWN_VERSION);
        assert_eq!(reported_version("\n"), UNKNOWN_VERSION);
        assert_eq!(version_stdout(reported_version("")), "unknown\n");
        assert_eq!(reported_version(" 1.2.3\n"), "1.2.3");
        assert_eq!(reported_version("0.2.0"), "0.2.0");
    }

    /// A caller's value that would print as two lines is `unknown`.
    ///
    /// **The output contract is one line, and it is the public promise
    /// `run_with_version` makes.** A venue that assembles its argument out of a
    /// command's whole output hands over a first line a comparison passes on
    /// and a second nobody pinned, and the same string reaches
    /// `dz_publisher_build_info` as a label a scrape splits on. One line that
    /// fails every comparison is an answer; two lines are a contract broken for
    /// every consumer of the flag.
    #[test]
    fn a_version_that_would_print_as_two_lines_is_reported_as_unknown() {
        for handed in ["1.2.3\nextra", "1.2.3\r\nextra", "1.2.3\rextra", "a\nb\nc"] {
            assert_eq!(reported_version(handed), UNKNOWN_VERSION, "{handed:?}");
            let out = version_stdout(reported_version(handed));
            assert_eq!(out.lines().count(), 1, "{out:?}");
        }
        // The trim still does its own job: a trailing newline is surrounding
        // whitespace, not a second line, and the version survives it.
        assert_eq!(reported_version("1.2.3\n"), "1.2.3");
    }

    /// The format is the contract: exactly the version, on one line, alone.
    ///
    /// Both consumers compare this against a string they already hold — a
    /// configuration-management role against the version it pins, a release
    /// workflow against the tag it is cutting with the `v` removed — so a
    /// prefix, a suffix or a second line would oblige each of them to pick a
    /// field out of the output instead.
    #[test]
    fn the_version_is_written_alone_on_one_line() {
        assert_eq!(version_stdout("0.2.0"), "0.2.0\n");
        assert_eq!(version_stdout("1.2.3-rc.1"), "1.2.3-rc.1\n");
        let out = version_stdout("0.2.0");
        assert_eq!(out.lines().count(), 1, "{out:?}");
        assert!(out.ends_with('\n'), "{out:?}");
    }

    /// `--version` and `dz_publisher_build_info{version}` answer from one
    /// argument, and this is that argument arriving at both.
    ///
    /// **A second read of a version is how the two answers come apart.**
    /// `CARGO_PKG_VERSION` expands to the version of the crate being compiled,
    /// so a read at the gauge reports this runtime while the flag reports the
    /// venue binary that linked it — two numbers, one question, and no failure
    /// anywhere: the scrape and the binary simply disagree about which build is
    /// deployed. The composition is what threads the one argument to the gauge,
    /// and [`publisher_registry`] is the whole of it, so the version handed to
    /// it is rendered and read back here.
    ///
    /// A version no crate in this workspace carries is what makes the reading
    /// decisive: a gauge that had read its own `CARGO_PKG_VERSION` could not
    /// match it by accident. It is handed over the way a caller's value
    /// arrives — through [`reported_version`] — so what the gauge carries is
    /// exactly what stdout writes, asserted here beside it.
    #[test]
    fn the_build_gauge_carries_the_version_the_flag_answers_with() {
        let handed = reported_version("  9.9.9-handed-over \n");

        let metrics = publisher_registry(
            handed,
            &PublisherMetricsConfig {
                venue: "test-venue",
                source_ids: &[1],
                port_roles: &[],
                connections: &[],
                channels: &[],
                ingress_message_types: &[],
            },
            Vec::new(),
        )
        .expect("a venue with no collectors of its own is no refusal");

        let rendered = metrics.render();
        let line = rendered
            .lines()
            .find(|line| line.starts_with("dz_publisher_build_info{"))
            .unwrap_or_else(|| {
                panic!("nothing stamped the build on the registry:\n{rendered}");
            });
        assert!(
            line.contains("version=\"9.9.9-handed-over\""),
            "the gauge carries a version `--version` never answers with: {line}"
        );
        assert!(
            !line.contains(RUNTIME_VERSION),
            "the gauge read this crate's own version instead of the one it was \
             handed: {line}"
        );
        assert!(line.ends_with(" 1"), "build_info is a gauge at one: {line}");

        // The other consumer of the same value, on the same line it hands to
        // stdout: one argument, two answers, and no room between them.
        assert_eq!(version_stdout(handed), "9.9.9-handed-over\n");
    }

    /// An adapter that records what the wrapper forwarded to it.
    ///
    /// Only the methods under test are given bodies; the rest are the trait's
    /// own defaults, which is the point — `SharedAdapter` is a hand-written
    /// delegate, so what it forgets to write out is silently answered by a
    /// default that belongs to no venue.
    #[derive(Default)]
    struct Recording {
        polled: Vec<ConnectionId>,
    }

    impl Adapter for Recording {
        fn message_types(&self) -> &[&'static str] {
            &["A-B"]
        }

        fn poll_listings(&mut self, _out: &mut dyn ListingSink) {}

        fn poll_upstream(
            &mut self,
            conn: ConnectionId,
            out: &mut dyn UpstreamSink,
        ) -> Result<(), AdapterError> {
            self.polled.push(conn);
            out.send_text("subscribe:A-B");
            Ok(())
        }

        fn on_payload(
            &mut self,
            _payload: &Payload<'_>,
            _out: &mut dyn EventSink,
        ) -> Result<(), ParseError> {
            Ok(())
        }
    }

    /// Collects what an adapter wrote, so a forwarded call can be told from a
    /// defaulted one by more than a counter.
    #[derive(Default)]
    struct Wrote(Vec<String>);

    impl UpstreamSink for Wrote {
        fn send_text(&mut self, text: &str) {
            self.0.push(text.to_owned());
        }

        fn send_binary(&mut self, bytes: &[u8]) {
            self.0.push(format!("{} bytes", bytes.len()));
        }
    }

    /// The delegate asks the venue's adapter what is outstanding.
    ///
    /// `Adapter::poll_upstream` is defaulted to a silent `Ok(())`, so a
    /// `SharedAdapter` that does not write it out compiles, runs, and answers
    /// *nothing outstanding* for every venue on every cadence — with the driver
    /// asking exactly as designed and no series anywhere going non-zero. The
    /// same shape `SharedSink`'s own doc records having been found once
    /// already, on `desynchronised`.
    ///
    /// Asserted through the sink as well as through the count, because an
    /// implementation that forwarded the call and dropped the `out` it was
    /// handed would satisfy a count alone.
    #[test]
    fn the_delegate_asks_the_venue_adapter_what_is_outstanding() {
        let inner: Arc<Mutex<Box<dyn Adapter>>> =
            Arc::new(Mutex::new(Box::new(Recording::default())));
        let mut shared = SharedAdapter::new(Arc::clone(&inner), vec!["A-B"]);
        let mut wrote = Wrote::default();

        shared
            .poll_upstream(ConnectionId::new("primary"), &mut wrote)
            .expect("the adapter has something outstanding and no reason to refuse");

        assert_eq!(
            wrote.0,
            vec!["subscribe:A-B".to_owned()],
            "what the venue's adapter queued has to reach the queue the driver flushes"
        );
    }

    /// An adapter that keeps every tick time it is handed, where the test that
    /// ticks it through a wrapper can read them.
    struct Ticked(Arc<Mutex<Vec<u64>>>);

    impl Adapter for Ticked {
        fn message_types(&self) -> &[&'static str] {
            &["A-B"]
        }

        fn poll_listings(&mut self, _out: &mut dyn ListingSink) {}

        fn on_tick(&mut self, now_ns: u64, out: &mut dyn EventSink) {
            self.0.lock().expect("uncontended").push(now_ns);
            out.upstream_message("A-B");
        }

        fn on_payload(
            &mut self,
            _payload: &Payload<'_>,
            _out: &mut dyn EventSink,
        ) -> Result<(), ParseError> {
            Ok(())
        }
    }

    /// Keeps the message types an adapter named, so a forwarded sink can be
    /// told from a dropped one.
    #[derive(Default)]
    struct Named(Vec<&'static str>);

    impl EventSink for Named {
        fn upstream_message(&mut self, message_type: &'static str) {
            self.0.push(message_type);
        }

        fn event(&mut self, _event: Event<'_>) {}
    }

    /// The delegate forwards the tick, with its time and its sink.
    ///
    /// The runtime ticks the shared box and never this delegate, so nothing
    /// else would notice a delegate that inherited the default. It is written
    /// out for the rule every forwarder here follows, and this holds it.
    #[test]
    fn the_delegate_forwards_the_tick() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let inner: Arc<Mutex<Box<dyn Adapter>>> =
            Arc::new(Mutex::new(Box::new(Ticked(Arc::clone(&seen)))));
        let mut shared = SharedAdapter::new(inner, vec!["A-B"]);
        let mut named = Named::default();

        shared.on_tick(7, &mut named);

        assert_eq!(*seen.lock().expect("uncontended"), [7]);
        assert_eq!(
            named.0,
            ["A-B"],
            "the venue's adapter wrote into the sink it was handed"
        );
    }

    /// An adapter whose book holds one resting order, written by its order
    /// snapshot.
    struct OneOrder;

    impl Adapter for OneOrder {
        fn message_types(&self) -> &[&'static str] {
            &["A-B"]
        }

        fn poll_listings(&mut self, _out: &mut dyn ListingSink) {}

        fn on_payload(
            &mut self,
            _payload: &Payload<'_>,
            _out: &mut dyn EventSink,
        ) -> Result<(), ParseError> {
            Ok(())
        }

        fn snapshot_orders(
            &self,
            instrument: InstrumentRef,
            out: &mut dyn OrderSnapshotSink,
        ) -> Result<(), AdapterError> {
            out.order(dz_adapter_core::RestingOrder {
                order_id: u64::from(instrument.index()) + 40,
                side: dz_adapter_core::Side::Ask,
                px: dz_adapter_core::Scalar::fixed(101, -2),
                qty: dz_adapter_core::Scalar::fixed(2, 0),
                flags: dz_adapter_core::OrderFlags::NONE,
                enter_ts_ns: 0,
            });
            Ok(())
        }
    }

    /// The order IDs an order snapshot wrote.
    #[derive(Default)]
    struct OrderIds(Vec<u64>);

    impl OrderSnapshotSink for OrderIds {
        fn order(&mut self, order: dz_adapter_core::RestingOrder<'_>) {
            self.0.push(order.order_id);
        }
    }

    /// The delegate forwards the order snapshot, with its instrument and its
    /// sink.
    ///
    /// The runtime snapshots the shared box and never this delegate, so
    /// nothing else would notice one that inherited the refusing default.
    #[test]
    fn the_delegate_forwards_the_order_snapshot() {
        let inner: Arc<Mutex<Box<dyn Adapter>>> = Arc::new(Mutex::new(Box::new(OneOrder)));
        let shared = SharedAdapter::new(inner, vec!["A-B"]);
        let mut ids = OrderIds::default();

        let written = shared.snapshot_orders(InstrumentRef::from_admission(2), &mut ids);

        assert_eq!(written, Ok(()));
        assert_eq!(
            ids.0,
            [42],
            "the venue's adapter wrote into the sink it was handed"
        );
    }

    /// Every call a sink was handed, in order.
    #[derive(Default)]
    struct Calls(Vec<String>);

    impl EventSink for Calls {
        fn upstream_message(&mut self, message_type: &'static str) {
            self.0.push(format!("upstream_message {message_type}"));
        }

        fn upstream_identity(&mut self, sid: Option<u64>, seq: Option<u64>) {
            self.0.push(format!("upstream_identity {sid:?} {seq:?}"));
        }

        fn event(&mut self, _event: Event<'_>) {
            self.0.push("event".to_owned());
        }

        fn payload_scope(&mut self, recv_ts_ns: Option<u64>) {
            self.0.push(format!("payload_scope {recv_ts_ns:?}"));
        }

        fn drained(&mut self) {
            self.0.push("drained".to_owned());
        }

        fn batch_boundary(&mut self, batch_id: Option<u64>, batch_ts_ns: u64) {
            self.0
                .push(format!("batch_boundary {batch_id:?} {batch_ts_ns}"));
        }

        fn book_lost(&mut self, reason: Desync) {
            self.0.push(format!("book_lost {reason:?}"));
        }
    }

    /// An adapter that finds its whole book gone on a tick says so from the
    /// hook, so the hook's sink has to pass it on.
    #[test]
    fn a_tick_sink_forwards_a_lost_book() {
        let mut calls = Calls::default();
        let mut sink = TickSink::new(&mut calls);
        sink.book_lost(Desync::UpstreamGap);

        assert_eq!(calls.0, ["book_lost UpstreamGap"]);
    }

    /// A boundary an adapter states from `on_payload` reaches the publisher
    /// through the driver's `SharedSink`, and from there the wire.
    ///
    /// **The revert:** an empty `SharedSink::batch_boundary`. The depth feed
    /// holds no `0x13`.
    #[test]
    fn the_shared_sink_forwards_a_batch_boundary() {
        let crate::harness::Harness { publisher, mbo, .. } =
            crate::harness::harness(crate::harness::order_feed());
        let publisher = RefCell::new(publisher);

        SharedSink(&publisher).batch_boundary(Some(7), 3);

        let mktdata = mbo.expect("a market-by-order feed").mktdata;
        assert_eq!(mktdata.type_ids(), [0x13]);
    }

    /// A lost book stated through the driver's `SharedSink` ends the process
    /// at the next tick through the consistency guard, and the teardown sends
    /// `EndOfSession` on every channel of every shard, whichever depth feed it
    /// carries: the loss is channel-wide, and the restart is one era for the
    /// whole process.
    ///
    /// **The revert:** count `book_lost` as unroutable. The tick returns
    /// `None`.
    #[test]
    fn a_lost_book_ends_the_process_through_the_consistency_guard() {
        let crate::harness::Harness {
            publisher, shards, ..
        } = crate::harness::harness_mixed_depth();
        let publisher = RefCell::new(publisher);

        SharedSink(&publisher).book_lost(Desync::UpstreamGap);
        let exit = publisher.borrow_mut().tick();

        let exit = exit.expect("the guard ends the process");
        assert_eq!(
            exit,
            Exit::ConsistencyGuard(crate::Inconsistency::BookLost {
                reason: Desync::UpstreamGap
            })
        );
        publisher.borrow_mut().shut_down(exit);
        let mut channels = 0;
        for shard in &shards {
            for feed in [&shard.tob, &shard.mbp, &shard.mbo].into_iter().flatten() {
                assert_eq!(feed.mktdata.type_ids().last(), Some(&0x06));
                channels += 1;
            }
        }
        assert_eq!(channels, 4, "two shards of two feeds each");
    }

    /// A block closed by its grace states its boundary from the hook, so the
    /// hook's sink has to pass it on.
    #[test]
    fn a_tick_sink_forwards_a_batch_boundary() {
        let mut calls = Calls::default();
        let mut sink = TickSink::new(&mut calls);
        sink.batch_boundary(Some(9), 5);
        sink.batch_boundary(None, 0);

        assert_eq!(
            calls.0,
            ["batch_boundary Some(9) 5", "batch_boundary None 0"]
        );
    }

    /// What the hook's sink passes on, and the scope it closes.
    ///
    /// A tick is not an upstream message and does not drain an input, so those
    /// calls stop here. A scope the hook opened to attribute a held event is
    /// closed once, so nothing after the hook is measured from that payload.
    #[test]
    fn a_tick_sink_closes_the_scope_the_hook_left_open_and_drops_what_a_tick_is_not() {
        let mut calls = Calls::default();
        let mut sink = TickSink::new(&mut calls);
        sink.upstream_message("A-B");
        sink.upstream_identity(Some(1), Some(2));
        sink.drained();
        sink.payload_scope(Some(42));
        sink.close_scope();
        // Closed already, so a second close says nothing.
        sink.close_scope();

        assert_eq!(calls.0, ["payload_scope Some(42)", "payload_scope None"]);

        let mut calls = Calls::default();
        let mut sink = TickSink::new(&mut calls);
        sink.payload_scope(Some(42));
        sink.payload_scope(None);
        sink.close_scope();
        assert_eq!(
            calls.0,
            ["payload_scope Some(42)", "payload_scope None"],
            "a scope the hook closed itself is not closed twice"
        );
    }

    /// A metrics set shaped like the smallest publisher there is.
    fn metrics() -> PublisherMetrics {
        PublisherMetrics::new(&PublisherMetricsConfig {
            venue: "a-venue",
            source_ids: &[1],
            port_roles: &[dz_edge_core::PortRole::Mktdata],
            connections: &["primary"],
            channels: &[dz_publisher_metrics::ChannelLabels {
                source_id: 1,
                feed: "top-of-book",
                channel_id: 0,
                shard: "default",
            }],
            ingress_message_types: &["A-B"],
        })
    }

    fn collector(name: &str) -> Box<dyn Collector> {
        Box::new(IntCounter::new(name, "a venue's own count").expect("the metric is well formed"))
    }

    /// A venue's series reaches the exposition, under the venue registry.
    ///
    /// The whole ask: a venue counts something the normative set has no name
    /// for, and an operator scraping one endpoint sees it beside the series
    /// that set does describe.
    #[test]
    fn a_venue_collector_reaches_the_exposition() {
        let metrics = metrics();
        register_venue_collectors(&metrics, vec![collector("venue_books_crossed_total")])
            .expect("a name outside the reserved prefix is taken");

        let rendered = metrics.render();
        assert!(
            rendered.contains("venue_books_crossed_total"),
            "the venue's own series is not in the exposition: {rendered}"
        );
        // And it did not displace the normative set, which is the other half of
        // one endpoint carrying both.
        assert!(rendered.contains("dz_publisher_"), "{rendered}");
    }

    /// A venue cannot shadow the normative contract, and finds out at startup.
    ///
    /// The reserved prefix exists so that a series a subscriber's alert is
    /// written against means what that subscriber thinks it means. A collector
    /// that was dropped with a warning would leave a publisher reporting one
    /// thing under the name of another for as long as nobody read the log — so
    /// this refuses, and the message names what was refused.
    #[test]
    fn a_reserved_name_is_refused_at_startup_and_named() {
        let metrics = metrics();
        let error = register_venue_collectors(
            &metrics,
            vec![collector("dz_publisher_egress_datagrams_total")],
        )
        .expect_err("the reserved prefix is not a venue's to use");

        let message = error.to_string();
        assert!(
            message.contains("dz_publisher_egress_datagrams_total"),
            "the refusal has to name the series an operator must rename: {message}"
        );
    }

    /// A refused collector stops registration at that point; it does not roll
    /// back what registered before it.
    ///
    /// The collector ahead of the refusal is already registered when this
    /// returns `Err`, and it stays registered. That is harmless only because
    /// the caller treats the error as a startup failure and the process never
    /// runs with the gap — a fact about the caller, not about this function.
    /// This asserts what the function itself guarantees: the collector after
    /// the refusal is never attempted, and the one before it is not undone.
    #[test]
    fn a_refused_collector_stops_registration_without_rolling_it_back() {
        let metrics = metrics();
        let error = register_venue_collectors(
            &metrics,
            vec![
                collector("venue_first_total"),
                collector("dz_publisher_not_yours_total"),
                collector("venue_third_total"),
            ],
        );
        assert!(error.is_err());
        let rendered = metrics.render();
        assert!(
            rendered.contains("venue_first_total"),
            "the collector registered before the refusal must still be there: {rendered}"
        );
        assert!(
            !rendered.contains("venue_third_total"),
            "registration continued past the refusal: {rendered}"
        );
    }

    /// A reserved *label* is refused too, and the failure it prevents is worse.
    ///
    /// The registry applies `venue` and `source_id` as constant labels, so a
    /// collector carrying either renders a sample with a repeated label name —
    /// and the text parser rejects **the whole scrape**, not that one series. A
    /// venue's own counter would take the normative set down with it.
    #[test]
    fn a_reserved_label_is_refused_and_named() {
        use dz_publisher_metrics::prometheus::IntCounterVec;

        let metrics = metrics();
        let collector = IntCounterVec::new(
            dz_publisher_metrics::prometheus::Opts::new("venue_books_crossed_total", "a count"),
            &["venue"],
        )
        .expect("the metric is well formed");

        let message = register_venue_collectors(&metrics, vec![Box::new(collector)])
            .expect_err("a label the registry applies is not a venue's to apply")
            .to_string();
        // **The quoted tokens, not the bare words.** `MetricsError` renders as
        // `venue metric "..." carries the reserved label name "..."`, so
        // `contains("venue")` is satisfied by the boilerplate and by the metric
        // name alike — it would pass against a message that named no label at
        // all, or named `source_id`. What an operator needs from this refusal
        // is which collector to change and which label to drop, so both are
        // asserted as the formatter writes them.
        assert!(
            message.contains("\"venue\""),
            "the refusal has to name the label an operator must drop: {message}"
        );
        assert!(
            message.contains("\"venue_books_crossed_total\""),
            "and the collector it has to be dropped from: {message}"
        );
        // And the exposition still renders, which is the thing the refusal
        // protected.
        assert!(metrics.render().contains("dz_publisher_"));
    }

    /// A venue with nothing to add is not a venue that failed to add it.
    #[test]
    fn a_venue_with_no_collectors_registers_nothing_and_succeeds() {
        let metrics = metrics();
        register_venue_collectors(&metrics, Vec::new()).expect("empty is the ordinary case");
        assert!(metrics.render().contains("dz_publisher_"));
    }

    // -----------------------------------------------------------------------
    // A venue's own collectors, travelling up through the composition
    // -----------------------------------------------------------------------

    /// A document every section of which is valid, naming the built-in record
    /// adapter and whatever state directory the caller wants.
    ///
    /// Text rather than a `Config` assembled field by field, because what the
    /// composition is handed is what an operator wrote: a typed value built
    /// here would skip the resolution that decides which constructor runs at
    /// all, and the constructor is the thing under test.
    fn document(state_dir: &std::path::Path) -> String {
        format!(
            "venue = \"a-venue\"\n\
             \n\
             [egress]\n\
             ttl = 1\n\
             \n\
             [[feed]]\n\
             spec = \"top-of-book\"\n\
             enabled = true\n\
             channel_id = 3\n\
             source_id = 41\n\
             multicast_group = \"233.252.0.4\"\n\
             mktdata_port = 30001\n\
             refdata_port = 30002\n\
             heartbeat_interval = \"1s\"\n\
             definition_cycle = \"30s\"\n\
             manifest_cadence = \"1s\"\n\
             idle_guard = \"60s\"\n\
             \n\
             [refdata]\n\
             state_dir = \"{}\"\n\
             [refdata.selection]\n\
             bootstrap_top_n = 8\n\
             max_published = 16\n\
             warn_published_above = 8\n\
             \n\
             [metrics]\n\
             enabled = false\n\
             listen_addr = \"127.0.0.1:9100\"\n\
             \n\
             [ingress]\n\
             kind = \"uds\"\n\
             connect_timeout = \"5s\"\n\
             \n\
             [adapter]\n\
             kind = \"uds\"\n\
             \n\
             [adapter.upstream]\n\
             [[adapter.upstream.listing]]\n\
             symbol = \"A-B\"\n\
             asset_class = \"crypto_spot\"\n\
             price_exponent = -2\n\
             qty_exponent = -3\n\
             market_model = \"clob\"\n\
             tick_size = \"0.01\"\n\
             lot_size = \"0.001\"\n\
             settle_type = \"cash\"\n\
             price_bound = \"non_negative\"\n",
            state_dir.display()
        )
    }

    /// A `[refdata] state_dir` no directory can be created at: a path inside a
    /// regular file.
    ///
    /// **The composition has to stop somewhere observable, and this is the
    /// first such place.** [`EraStore::open`] is the step immediately after the
    /// collectors are registered, and every step after *it* opens a socket — so
    /// a state directory that cannot exist is what drives the whole of
    /// `compose_and_run` up to and including the registration and no further,
    /// with nothing bound and nothing to wait for.
    fn state_dir_that_cannot_be_created(label: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "dz-venue-collectors-{label}-{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).expect("a temporary directory");
        let file = dir.join("regular-file");
        std::fs::write(&file, b"not a directory").expect("the file is writable");
        file.join("state")
    }

    /// A venue whose adapter is the built-in record adapter, and which counts
    /// things of its own besides.
    ///
    /// Registered under `uds`, which the composition resolves to this entry
    /// rather than to the built-in — a venue's own registration wins — so the
    /// entry delegates for the adapter and the transport it has no reason to
    /// invent, and adds what these tests are about through
    /// [`Venue::with_collectors`]. That is the only way in a venue has: the
    /// collectors leave the constructor inside a `Venue`, and the runtime is
    /// what registers them.
    fn a_venue_counting(series: &[&str]) -> AdapterRegistry {
        let series: Vec<String> = series.iter().map(|name| (*name).to_owned()).collect();
        AdapterRegistry::new().with("uds", move |cx| {
            let built_in = crate::builtin::open(cx).expect("the built-in answers `uds`")?;
            Ok(built_in.with_collectors(series.iter().map(|name| collector(name)).collect()))
        })
    }

    /// Compose that document with that registry, and return the refusal.
    fn compose(registry: &AdapterRegistry, state_dir: &std::path::Path) -> StartupError {
        let config = crate::config::Document::parse(&document(state_dir))
            .expect("the document is valid")
            .resolve()
            .expect("and it resolves");
        compose_and_run(RUNTIME_VERSION, registry, config).expect_err("this document cannot be run")
    }

    /// A venue's collectors reach that registry through the composition, and
    /// not only through the function that registers them.
    ///
    /// **The wire-up is what this path added, and nothing else here tests it.**
    /// Every other test above hands collectors to `register_venue_collectors`
    /// itself, so deleting its call site — or handing it `Vec::new()` — left
    /// all of them green: nothing drove [`Venue::collectors`] as far as the
    /// registry, and nothing called [`Venue::with_collectors`] at all.
    ///
    /// A reserved name is what makes the arrival observable from out here. The
    /// `PublisherMetrics` the composition builds is a local value no test can
    /// render, but that registry's refusal cannot be raised by a collector
    /// which did not reach it — so a venue handing up a `dz_publisher_` series
    /// is refused by name, and a composition that dropped the collectors
    /// instead gets as far as the state directory and fails for that.
    #[test]
    fn a_venues_reserved_series_is_refused_by_the_composition() {
        let error = compose(
            &a_venue_counting(&["dz_publisher_egress_datagrams_total"]),
            &state_dir_that_cannot_be_created("reserved"),
        );

        match error {
            StartupError::VenueMetric { source } => assert!(
                source
                    .to_string()
                    .contains("dz_publisher_egress_datagrams_total"),
                "the refusal has to name the series an operator must rename: {source}"
            ),
            other => panic!(
                "the venue's collectors never reached that registry: the composition refused \
                 for {other} instead"
            ),
        }
    }

    /// A series that registry accepts does not stop the composition, and it is
    /// registered before anything is opened.
    ///
    /// The other half of the wire-up. A venue with counters of its own has to
    /// start, so an accepted name must not be a refusal; and the step the
    /// composition reaches next is the state directory, which is what says the
    /// registration happened before a socket existed. A venue that learns its
    /// metric names are unusable only once the publisher is on the wire has
    /// learned it too late.
    #[test]
    fn an_accepted_series_lets_the_composition_reach_the_state_directory() {
        let error = compose(
            &a_venue_counting(&["venue_books_crossed_total"]),
            &state_dir_that_cannot_be_created("accepted"),
        );

        assert!(
            matches!(error, StartupError::Era { .. }),
            "an accepted collector is not a refusal, and the next step is the state \
             directory: {error}"
        );
    }

    /// The registry's shards, in document order, each with its first block's
    /// `Channel ID` and its own `Source ID`.
    ///
    /// Resolved from a document with two shards on one `Source ID`, then with
    /// the second shard's block edited to another after resolving: what this
    /// function reads is each shard's block, and a value read off the first
    /// block of the document would give both shards the first one's.
    #[test]
    fn each_shard_config_carries_its_own_source_id() {
        let state_dir = state_dir_that_cannot_be_created("shard-configs");
        let text = document(&state_dir);
        let block_start = text.find("[[feed]]").expect("a feed block");
        let block_end = text.find("[refdata]").expect("then refdata");
        let first = &text[block_start..block_end];
        let second = first
            .replace("channel_id = 3\n", "channel_id = 9\nshard = \"beta\"\n")
            .replace("mktdata_port = 30001", "mktdata_port = 30011")
            .replace("refdata_port = 30002", "refdata_port = 30012");
        let text = text.replacen(first, &format!("{first}{second}"), 1);
        let mut config = crate::config::Document::parse(&text)
            .expect("the document is valid")
            .resolve()
            .expect("two shards on one Source ID resolve");

        let summary = |config: &Config| -> Vec<(String, u8, u16)> {
            shard_configs(config)
                .into_iter()
                .map(|shard| (shard.name, shard.channel_id, shard.source_id.get()))
                .collect()
        };
        assert_eq!(
            summary(&config),
            [("default".to_owned(), 3, 41), ("beta".to_owned(), 9, 41)]
        );

        let other = dz_publisher_lowering::SourceId::new(32_769).expect("in the private range");
        for feed in &mut config.feeds {
            if feed.shard.as_str() == "beta" {
                feed.source_id = other;
            }
        }
        assert_eq!(
            summary(&config),
            [
                ("default".to_owned(), 3, 41),
                ("beta".to_owned(), 9, 32_769)
            ]
        );
        assert_eq!(
            config.source_ids(),
            [
                dz_publisher_lowering::SourceId::new(41).expect("assigned"),
                other
            ]
        );
    }

    /// A perp-stats shard admits perpetuals only, and a shard of any other
    /// feed admits every class: the document's `spec` decides it, not the
    /// adapter.
    ///
    /// **The revert:** `Admits::Any` for perp-stats. The first assertion
    /// fails.
    #[test]
    fn a_perp_stats_shard_admits_perpetuals_only() {
        let state_dir = state_dir_that_cannot_be_created("perp-stats-admits");
        let text = document(&state_dir);
        let mut config = crate::config::Document::parse(&text)
            .expect("the document is valid")
            .resolve()
            .expect("and it resolves");
        assert_eq!(config.feeds[0].spec, FeedSpec::TopOfBook);
        assert_eq!(shard_configs(&config)[0].admits, Admits::Any);

        config.feeds[0].spec = FeedSpec::PerpStats;
        assert_eq!(
            shard_configs(&config)[0].admits,
            Admits::Only(AssetClass::PerpetualFuture)
        );
    }

    /// `[ingress] decode_threads` sizes threads only a threaded venue has, so
    /// an inline venue's document that states it is refused by name — before
    /// anything is opened — rather than read past.
    #[test]
    fn a_worker_count_for_an_inline_venue_is_refused() {
        let state_dir = state_dir_that_cannot_be_created("decode-threads");
        let text = document(&state_dir).replace(
            "connect_timeout = \"5s\"\n",
            "connect_timeout = \"5s\"\ndecode_threads = 2\n",
        );
        let config = crate::config::Document::parse(&text)
            .expect("the document is valid")
            .resolve()
            .expect("and it resolves");
        assert_eq!(
            config.decode_threads.map(std::num::NonZeroUsize::get),
            Some(2)
        );
        let error = compose_and_run(RUNTIME_VERSION, &AdapterRegistry::new(), config)
            .expect_err("an inline venue has no decode threads");
        assert!(
            matches!(error, StartupError::DecodeThreadsInline { threads: 2 }),
            "{error}"
        );
        assert!(error.to_string().contains("decode_threads"), "{error}");
    }

    /// The document [`document`] states, with three `[[source]]` blocks in the
    /// order `book`, `trades`, `catalogue`, and `[adapter.replay]` on `path`.
    fn three_connections_replaying(state_dir: &std::path::Path, path: &std::path::Path) -> Config {
        let text = document(state_dir).replace("[ingress]\nkind = \"uds\"\n", "[ingress]\n")
            + &format!(
                "\n[adapter.replay]\nenabled = true\npath = \"{}\"\n\n\
                 [[source]]\nname = \"book\"\ningress = \"uds\"\nrole = \"primary\"\n\n\
                 [[source]]\nname = \"trades\"\ningress = \"uds\"\nrole = \"upstream-partition\"\n\n\
                 [[source]]\nname = \"catalogue\"\ningress = \"uds\"\nrole = \"upstream-partition\"\n",
                path.display()
            );
        crate::config::Document::parse(&text)
            .expect("the document is valid")
            .resolve()
            .expect("and it resolves")
    }

    /// A transport that is only a name: `replay_plan` reads the venue's
    /// inputs for their names and never connects one.
    struct NameOnly(ConnectionId);

    impl Input for NameOnly {
        fn connection(&self) -> ConnectionId {
            self.0
        }

        fn connect(
            &mut self,
            _timeout: Duration,
        ) -> dz_ingress_core::BoxFuture<'_, Result<(), dz_ingress_core::IngressError>> {
            Box::pin(async { Ok(()) })
        }

        fn send<'a>(
            &'a mut self,
            _message: dz_ingress_core::UpstreamMessage<'a>,
        ) -> dz_ingress_core::BoxFuture<'a, Result<(), dz_ingress_core::IngressError>> {
            Box::pin(async { Ok(()) })
        }

        fn recv<'a>(
            &'a mut self,
            _budget: Option<Duration>,
        ) -> dz_ingress_core::BoxFuture<
            'a,
            Result<dz_ingress_core::Received<'a>, dz_ingress_core::IngressError>,
        > {
            Box::pin(async { Err(dz_ingress_core::IngressError::fatal("never connected")) })
        }

        fn shutdown(&mut self) -> dz_ingress_core::BoxFuture<'_, ()> {
            Box::pin(async {})
        }
    }

    struct Silent;

    impl Adapter for Silent {
        fn message_types(&self) -> &[&'static str] {
            &["quote"]
        }

        fn poll_listings(&mut self, _out: &mut dyn dz_adapter_core::ListingSink) {}

        fn on_payload(
            &mut self,
            _payload: &dz_adapter_core::Payload<'_>,
            _out: &mut dyn dz_adapter_core::EventSink,
        ) -> Result<(), dz_adapter_core::ParseError> {
            Ok(())
        }
    }

    fn three_transports() -> crate::Venue {
        crate::Venue::new(
            Box::new(Silent),
            ["book", "trades", "catalogue"]
                .into_iter()
                .map(|name| Box::new(NameOnly(ConnectionId::new(name))) as Box<dyn Input>)
                .collect(),
        )
    }

    /// An upstream object whose header declares `names`, one message per name,
    /// each the name's own bytes, written in header order.
    fn object(dir: &std::path::Path, names: &[&str]) -> PathBuf {
        use dz_recorder_upstream::{RecvTsKindLabel, UpstreamConnection, UpstreamSegmentWriter};
        let header: Vec<UpstreamConnection> = names
            .iter()
            .map(|name| UpstreamConnection {
                name: (*name).to_owned(),
                recv_ts_kind: RecvTsKindLabel::KernelSoftware,
            })
            .collect();
        let mut writer = UpstreamSegmentWriter::open(Vec::new(), &header).expect("a header");
        for (index, name) in names.iter().enumerate() {
            let index = u16::try_from(index).expect("few");
            writer
                .write_message(
                    index,
                    1_700_000_000_000_000_000 + u64::from(index),
                    name.as_bytes(),
                )
                .expect("a message");
        }
        let path = dir.join("window.dzus");
        std::fs::write(&path, writer.finish().expect("flushed")).expect("written");
        path
    }

    /// **A recording is replayed under the document's names**, in the
    /// document's order, whatever order the object's header lists them in.
    /// Each name gets its own records: `book`'s first payload is `book`'s first
    /// record, not the first record of the header's first entry.
    #[test]
    fn a_recording_is_replayed_under_the_documents_names() {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let path = object(dir.path(), &["catalogue", "book", "trades"]);
        let config = three_connections_replaying(&state_dir_that_cannot_be_created("plan"), &path);
        let Some(ReplayPlan::Recording(recording)) =
            replay_plan(&config, &three_transports()).expect("the object replays")
        else {
            panic!("a regular file is a recording");
        };

        for name in ["book", "trades", "catalogue"] {
            let first = recording
                .steps()
                .find_map(|step| match step {
                    crate::replay::Step::Payload {
                        connection,
                        payload,
                        ..
                    } if connection.as_str() == name => Some(recording.payload(payload).to_vec()),
                    _ => None,
                })
                .expect("a payload");
            assert_eq!(first, name.as_bytes(), "`{name}` replays another's records");
        }
        let (inputs, _, _) = recording.into_parts();
        assert_eq!(
            inputs
                .iter()
                .map(|input| input.connection().as_str())
                .collect::<Vec<_>>(),
            ["book", "trades", "catalogue"]
        );
    }

    /// A directory is today's replay: one input, named after the primary.
    #[test]
    fn a_replay_directory_is_one_input_named_after_the_primary() {
        let dir = tempfile::tempdir().expect("a temporary directory");
        std::fs::write(dir.path().join("1.json"), b"{}").expect("a payload");
        let config =
            three_connections_replaying(&state_dir_that_cannot_be_created("dir"), dir.path());
        match replay_plan(&config, &three_transports()).expect("the directory replays") {
            Some(ReplayPlan::Directory(input)) => assert_eq!(input.connection().as_str(), "book"),
            _ => panic!("a directory is the directory replay"),
        }
    }

    /// A name in the object's header that the document does not declare is
    /// refused at startup, naming both sides.
    #[test]
    fn a_recorded_name_the_document_does_not_declare_is_refused() {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let path = object(dir.path(), &["catalogue", "book", "fills"]);
        let config = three_connections_replaying(&state_dir_that_cannot_be_created("names"), &path);
        let error = match replay_plan(&config, &three_transports()) {
            Err(error) => error,
            Ok(_) => panic!("an undeclared name was accepted"),
        };
        match &error {
            StartupError::ReplayRecording {
                cause: crate::replay::ReplayError::ConnectionsDisagree { recorded, declared },
                ..
            } => {
                assert_eq!(recorded, "book, catalogue, fills");
                assert_eq!(declared, "book, catalogue, trades");
            }
            other => panic!("{other}"),
        }
        assert!(error.to_string().contains("window.dzus"), "{error}");
    }

    /// A threaded venue replays a recording on the inline model, and a
    /// directory or a live run on its own. `driven` is what the run reads its
    /// model from, so this is the run's own choice and not a copy of it.
    #[test]
    fn a_threaded_venue_under_a_recording_takes_the_inline_branch() {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let path = object(dir.path(), &["catalogue", "book", "trades"]);
        let config = three_connections_replaying(&state_dir_that_cannot_be_created("model"), &path);
        let plan = replay_plan(&config, &three_transports()).expect("the object replays");
        assert!(matches!(plan, Some(ReplayPlan::Recording(_))));
        let run = driven(plan, Vec::new(), Some("threaded"));
        assert!(run.threaded.is_none(), "a recording ran on worker threads");
        assert!(run.recorded.is_some());
        assert_eq!(run.inputs.len(), 3);

        let live = driven(None, Vec::new(), Some("threaded"));
        assert_eq!(live.threaded, Some("threaded"));
        assert!(live.recorded.is_none());

        std::fs::write(dir.path().join("1.json"), b"{}").expect("a payload");
        let config =
            three_connections_replaying(&state_dir_that_cannot_be_created("model"), dir.path());
        let plan = replay_plan(&config, &three_transports()).expect("the directory replays");
        let directory = driven(plan, Vec::new(), Some("threaded"));
        assert_eq!(directory.threaded, Some("threaded"));
        assert!(directory.recorded.is_none());
    }

    #[test]
    fn a_repeated_refusal_is_printed_on_a_decade_schedule() {
        // The tick body runs every 10ms, so a permanent refusal printed on
        // every one of them is a hundred lines a second, counted nowhere and
        // burying everything else. The first is prompt, and after that only the
        // order of magnitude is news.
        let printed: Vec<u64> = (0..=1_000).filter(|n| worth_a_line(*n)).collect();
        assert_eq!(printed, [1, 10, 100, 1_000]);
    }

    #[test]
    fn a_count_read_once_a_tick_is_printed_when_it_reaches_a_new_decade() {
        // One poll can decline a whole set, so the count can step over 10
        // between two reads and must still be printed for it, and not again
        // while it stays in the same decade.
        assert!(!reached_a_new_decade(0, 0));
        assert!(reached_a_new_decade(0, 1));
        assert!(reached_a_new_decade(0, 37));
        assert!(!reached_a_new_decade(1, 9));
        assert!(reached_a_new_decade(5, 12));
        assert!(!reached_a_new_decade(12, 12));
        assert!(!reached_a_new_decade(12, 99));
        assert!(reached_a_new_decade(99, 100));
        assert!(reached_a_new_decade(3, 1_000));
    }

    #[test]
    fn the_undeclared_venue_key_line_names_the_count_and_the_declaration() {
        let line = undeclared_venue_key_line(42);
        assert!(line.contains("42 offers"), "{line}");
        assert!(line.contains("venue_keys = \"symbol\""), "{line}");
    }

    #[test]
    fn the_budget_line_states_the_budget_in_bytes_bits_and_a_ticks_share() {
        let line = budget_line(crate::budget::DEFAULT_SNAPSHOT_BUDGET);
        assert!(line.contains("4000000 bytes a second"), "{line}");
        assert!(line.contains("32 Mbit/s"), "{line}");
        assert!(line.contains("40000 bytes per 10ms tick"), "{line}");
    }

    #[test]
    fn the_overrun_line_names_the_count_the_key_and_the_remedy() {
        let line = overrun_line(1_000, 4_000_000);
        assert!(line.contains("on 1000 ticks"), "{line}");
        assert!(
            line.contains("`[egress] snapshot_budget` (4000000"),
            "{line}"
        );
        assert!(
            line.contains("raise the budget or lengthen a cycle"),
            "{line}"
        );
    }

    #[test]
    fn nothing_is_printed_for_a_refusal_that_has_not_happened() {
        // The count is taken before the line, so zero means the caller asked
        // about the wrong bucket - and a line about a failure that did not
        // happen is worse than no line.
        assert!(!worth_a_line(0));
    }

    // -----------------------------------------------------------------------
    // The unknown shard name, and the line an operator gets
    // -----------------------------------------------------------------------

    #[test]
    fn the_unavailable_id_line_names_both_symbols_or_says_why_there_is_one() {
        let mut symbol = [0u8; dz_edge_refdata::SYMBOL_LEN];
        symbol[..4].copy_from_slice(b"NEWS");
        let mut holder = [0u8; dz_edge_refdata::SYMBOL_LEN];
        holder[..4].copy_from_slice(b"OLDS");
        let collided = unavailable_id_line(&UnavailableId {
            symbol,
            venue_key: None,
            holder_venue_key: None,
            instrument_id: 77,
            holder: Some(holder),
            below_floor: false,
        });
        assert!(
            collided.contains("`NEWS`") && collided.contains("`OLDS`"),
            "{collided}"
        );
        assert!(
            collided.contains("77") && collided.contains("declined"),
            "{collided}"
        );
        assert!(collided.contains("other order"), "{collided}");

        // Below the floor every host on the seed declines it alike, so there
        // is no other order to speak of, held or not.
        let below = unavailable_id_line(&UnavailableId {
            symbol,
            venue_key: None,
            holder_venue_key: None,
            instrument_id: 3,
            holder: None,
            below_floor: true,
        });
        assert!(below.contains("below the state record's floor"), "{below}");
        assert!(!below.contains("other order"), "{below}");

        let seeded = unavailable_id_line(&UnavailableId {
            symbol,
            venue_key: None,
            holder_venue_key: None,
            instrument_id: 3,
            holder: Some(holder),
            below_floor: true,
        });
        assert!(
            seeded.contains("`OLDS`") && seeded.contains("below the state record's floor"),
            "{seeded}"
        );
        assert!(!seeded.contains("other order"), "{seeded}");
    }

    #[test]
    fn the_unavailable_id_line_names_the_venue_keys_beside_one_symbol() {
        // Under the venue-key identity two keys may share the Symbol, so the
        // Symbol alone would name the declined key and its holder alike.
        let mut symbol = [0u8; dz_edge_refdata::SYMBOL_LEN];
        symbol[..4].copy_from_slice(b"LONG");
        let line = unavailable_id_line(&UnavailableId {
            symbol,
            venue_key: Some(b"LONG-TICKER-2".to_vec().into_boxed_slice()),
            holder_venue_key: Some(b"LONG-TICKER-1".to_vec().into_boxed_slice()),
            instrument_id: 77,
            holder: Some(symbol),
            below_floor: false,
        });
        assert!(
            line.contains("venue key `LONG-TICKER-2` (Symbol `LONG`)")
                && line.contains("venue key `LONG-TICKER-1`"),
            "{line}"
        );
    }

    #[test]
    fn the_moved_id_line_names_the_key_both_ids_and_what_happened() {
        let mut symbol = [0u8; dz_edge_refdata::SYMBOL_LEN];
        symbol[..5].copy_from_slice(b"FIRST");
        let moved = |published| MovedId {
            venue_key: b"first-key".to_vec().into_boxed_slice(),
            symbol,
            recorded: 5,
            stated: 6,
            published,
        };
        let published = moved_id_line(&moved(true));
        assert!(
            published.contains("venue key `first-key` (Symbol `FIRST`)")
                && published.contains("Instrument ID 6")
                && published.contains("holds it as 5"),
            "{published}"
        );
        assert!(published.contains("stays published under 5"), "{published}");
        let withheld = moved_id_line(&moved(false));
        assert!(withheld.contains("declined"), "{withheld}");
        assert!(!withheld.contains("stays published"), "{withheld}");
    }

    #[test]
    fn the_stated_collision_line_names_both_keys_and_no_floor() {
        let mut symbol = [0u8; dz_edge_refdata::SYMBOL_LEN];
        symbol[..1].copy_from_slice(b"B");
        let mut holder = [0u8; dz_edge_refdata::SYMBOL_LEN];
        holder[..1].copy_from_slice(b"A");
        let line = stated_collision_line(&UnavailableId {
            symbol,
            venue_key: Some(b"b".to_vec().into_boxed_slice()),
            holder_venue_key: Some(b"a".to_vec().into_boxed_slice()),
            instrument_id: 0,
            holder: Some(holder),
            below_floor: false,
        });
        assert!(
            line.contains("venue key `b`")
                && line.contains("states Instrument ID 0")
                && line.contains("venue key `a`"),
            "{line}"
        );
        assert!(
            !line.contains("floor") && !line.contains("other order"),
            "{line}"
        );
    }

    #[test]
    fn a_symbol_in_a_line_keeps_what_follows_an_interior_nul() {
        // Two record keys that differ past an interior NUL derive different
        // IDs. Cut at the first NUL, both would print as `AB`.
        let mut one = [0u8; dz_edge_refdata::SYMBOL_LEN];
        let mut other = [0u8; dz_edge_refdata::SYMBOL_LEN];
        one[..5].copy_from_slice(b"AB\0CX");
        other[..5].copy_from_slice(b"AB\0CY");
        assert_eq!(symbol_text(&one), "AB\\u{0}CX");
        assert_ne!(symbol_text(&one), symbol_text(&other));
        // The padding is still trimmed.
        assert_eq!(symbol_text(b"ABC\0\0\0"), "ABC");
    }

    #[test]
    fn the_refused_liquidation_line_names_the_instrument_and_says_the_trade_went_out() {
        let mut symbol = [0u8; dz_edge_refdata::SYMBOL_LEN];
        symbol[..4].copy_from_slice(b"PERP");
        let error = LoweringError::Scale {
            field: "mark_price",
            source: dz_edge_core::fixed_point::ScaleError::Malformed,
        };
        let line = refused_liquidation_line(Some(&symbol), error);
        assert!(line.contains("`PERP`"), "the instrument is missing: {line}");
        assert!(line.contains("mark_price"), "the field is missing: {line}");
        assert!(
            line.contains("trade was published"),
            "the line must say the trade went out: {line}"
        );
        assert!(
            line.contains("`malformed`"),
            "the reason is missing: {line}"
        );

        let withdrawn = refused_liquidation_line(None, error);
        assert!(withdrawn.contains("since withdrawn"), "{withdrawn}");
    }

    #[test]
    fn the_unknown_shard_line_names_the_offer_and_the_configured_shards() {
        // Both halves or the line is unactionable. `pepr` against `perp` is
        // only a misspelling once the reader can see `perp`, and a line
        // carrying either name alone sends an operator to open the document
        // and work out the other half themselves.
        let line = unknown_shard_line("pepr", &["perp".to_owned(), "spot".to_owned()]);
        assert!(
            line.contains("`pepr`"),
            "the offered name is missing: {line}"
        );
        assert!(
            line.contains("`perp`") && line.contains("`spot`"),
            "the configured names are missing: {line}"
        );
        // And it says what happened to the instruments, because "not
        // configured" on its own does not say whether they were published.
        assert!(line.contains("declined"), "{line}");
    }

    #[test]
    fn a_publisher_with_no_named_shard_still_names_what_it_has() {
        // Every block defaulting to the default shard is the ordinary
        // single-channel document, and it is the one most likely to meet an
        // adapter that names shards. An empty list rendered as nothing at all
        // would read as a truncated line rather than as an answer.
        let line = unknown_shard_line("perp", &[]);
        assert!(line.contains("none"), "{line}");
    }

    // -----------------------------------------------------------------------
    // Which upstream source's fatal error ends the process
    // -----------------------------------------------------------------------

    fn declared(name: &'static str, role: SourceRole) -> Source {
        Source {
            connection: ConnectionId::new(name),
            kind: dz_ingress_core::Kind::Uds,
            role,
            upstream: toml::Table::new(),
            credentials: toml::Table::new(),
        }
    }

    /// A connection that by design must not reach the wire must not be able to
    /// take the wire down.
    ///
    /// `Driver::run` returns only on `IngressError::Fatal`, which any
    /// non-retryable connect, send or receive operation can report, a
    /// per-connection configuration fault found at connect most of all — so a
    /// mistyped URL on a comparison connection would otherwise end the process,
    /// and keep ending it across restarts, because the fault is in the file a
    /// supervisor hands back.
    #[test]
    fn a_comparison_fatal_error_does_not_end_the_process() {
        let sources = [
            declared("ws", SourceRole::Primary),
            declared("fix", SourceRole::Comparison),
        ];
        assert!(fatal_ends_the_process(&sources, ConnectionId::new("ws")));
        assert!(!fatal_ends_the_process(&sources, ConnectionId::new("fix")));
    }

    /// And a fatal error on an upstream partition does end the process, which
    /// is the whole of the difference between that role and a comparison.
    ///
    /// What the partition carries arrives on no other connection, so dropping
    /// its driver and carrying on serves that subset of instruments stale:
    /// their last published values stay on the wire, the surviving connections
    /// hold their own `connection_state` at 1, and the process reports itself
    /// healthy.
    #[test]
    fn an_upstream_partition_fatal_error_ends_the_process() {
        let sources = [
            declared("ws", SourceRole::Primary),
            declared("ws-2", SourceRole::UpstreamPartition),
            declared("fix", SourceRole::Comparison),
        ];
        assert!(fatal_ends_the_process(&sources, ConnectionId::new("ws-2")));
        // Beside it, unchanged, so the answer is the role's and not the
        // position's.
        assert!(fatal_ends_the_process(&sources, ConnectionId::new("ws")));
        assert!(!fatal_ends_the_process(&sources, ConnectionId::new("fix")));
    }

    /// A document with no `[[source]]` array keeps exactly the behaviour a
    /// single-source publisher has always had.
    #[test]
    fn with_no_sources_declared_every_fatal_error_still_ends_the_process() {
        assert!(fatal_ends_the_process(&[], ConnectionId::new("whatever")));
    }

    /// An input the document does not name cannot happen — `check_sources`
    /// holds the two sets equal first — and if it ever did, the answer must not
    /// be the one that keeps a publisher running past a fault.
    #[test]
    fn an_undeclared_connection_fatal_error_ends_the_process() {
        let sources = [declared("ws", SourceRole::Primary)];
        assert!(fatal_ends_the_process(
            &sources,
            ConnectionId::new("nobody")
        ));
    }

    /// The mechanism: a run whose failure is not fatal is reported, dropped,
    /// and the publisher carries on.
    #[test]
    fn a_non_fatal_run_that_gives_up_is_reported_and_dropped_from_the_set() {
        type Run =
            std::pin::Pin<Box<dyn std::future::Future<Output = (&'static str, &'static str)>>>;
        let ready = |name: &'static str| -> Run { Box::pin(std::future::ready((name, "fatal"))) };
        let pending = || -> Run { Box::pin(std::future::pending()) };

        // Two runs whose failure is not fatal have given up and the one whose
        // failure is fatal has not. Both are reported in the same pass, which
        // is what says the loop carries on past the first rather than
        // returning: a run left unpolled is a waker unregistered, and a
        // publisher that stops noticing its own upstreams.
        let mut runs: Vec<(bool, Run)> = vec![
            (false, ready("fix")),
            (true, pending()),
            (false, ready("poll")),
        ];
        let mut reported: Vec<&'static str> = Vec::new();
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);

        let polled = poll_first_fatal_run_to_give_up(&mut runs, &mut cx, |connection, _| {
            reported.push(connection);
        });
        assert!(polled.is_pending(), "no fatal run has given up");
        assert_eq!(reported, vec!["fix", "poll"]);
        // Dropped from the set, because a future that returned `Ready` panics
        // if it is polled again — and because leaving it out is what leaves its
        // connection_state at 0.
        assert_eq!(runs.len(), 1);
        assert!(runs[0].0, "the one left is the run whose failure is fatal");

        // A second pass over the same set does not re-report, and does not
        // panic on a completed future.
        reported.clear();
        assert!(
            poll_first_fatal_run_to_give_up(&mut runs, &mut cx, |connection, _| {
                reported.push(connection);
            })
            .is_pending()
        );
        assert!(reported.is_empty());
    }

    /// And a fatal run's own failure is returned, named, on the pass it
    /// happens.
    #[test]
    fn a_fatal_run_that_gives_up_ends_the_poll_and_is_named() {
        type Run =
            std::pin::Pin<Box<dyn std::future::Future<Output = (&'static str, &'static str)>>>;
        let mut runs: Vec<(bool, Run)> = vec![
            (false, Box::pin(std::future::pending())),
            (true, Box::pin(std::future::ready(("ws", "endpoint")))),
        ];
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);

        let polled = poll_first_fatal_run_to_give_up(&mut runs, &mut cx, |_, _| {
            panic!("a run whose failure is fatal is not reported and carried on from");
        });
        match polled {
            std::task::Poll::Ready((connection, error)) => {
                assert_eq!(connection, "ws");
                assert_eq!(error, "endpoint");
            }
            std::task::Poll::Pending => panic!("the primary gave up"),
        }
    }

    // -----------------------------------------------------------------------
    // `[[feed]] send_buffer_bytes`, at the sockets
    // -----------------------------------------------------------------------

    /// A route that resolves the loopback address, so `open_ports` opens real
    /// sockets with no route to a multicast group.
    struct LoopbackRoute;

    impl RouteLookup for LoopbackRoute {
        fn source_for(&self, _destination: SocketAddrV4) -> std::io::Result<std::net::Ipv4Addr> {
            Ok(std::net::Ipv4Addr::LOCALHOST)
        }
    }

    /// The gauge carries what the kernel granted, not what the document asked
    /// for, on every socket of the feed.
    ///
    /// The request is a MiB above this host's `net.core.wmem_max`, read off
    /// the host, so it is capped on a stock host and on a tuned one alike. The
    /// sockets are real and on loopback: nothing is sent and nothing joined.
    ///
    /// **The revert:** report the request as the effective size instead of
    /// the read-back. The gauge then shows the request.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_capped_send_buffer_reaches_the_gauge_capped() {
        // A container with its own network namespace may have no such file:
        // many kernels register it for the initial namespace only.
        let wmem_max: u32 = match std::fs::read_to_string("/proc/sys/net/core/wmem_max") {
            Ok(text) => text.trim().parse().expect("a byte count"),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                eprintln!("no /proc/sys/net/core/wmem_max in this network namespace");
                return;
            }
            Err(error) => panic!("reading wmem_max: {error}"),
        };
        let Some(above) = wmem_max
            .checked_add(1024 * 1024)
            .filter(|above| *above <= dz_publisher_egress::MAX_SEND_BUFFER_BYTES)
        else {
            eprintln!("wmem_max {wmem_max} leaves no request above it to make");
            return;
        };
        let mut config = crate::config::Document::parse(&document(
            &state_dir_that_cannot_be_created("send-buffer"),
        ))
        .expect("the document is valid")
        .resolve()
        .expect("and it resolves");
        config.feeds[0].send_buffer_bytes = std::num::NonZeroU32::new(above);
        let metrics = Arc::new(PublisherMetrics::new(&PublisherMetricsConfig {
            venue: "a-venue",
            source_ids: &[41],
            port_roles: &[PortRole::Mktdata, PortRole::Refdata],
            connections: &[],
            channels: &[dz_publisher_metrics::ChannelLabels {
                source_id: 41,
                feed: "top-of-book",
                channel_id: 3,
                shard: "default",
            }],
            ingress_message_types: &[],
        }));

        let _ports = open_ports(&config.feeds[0], &config, &metrics, &LoopbackRoute)
            .expect("loopback sockets open, capped or not");

        let rendered = metrics.render();
        let capped = 2 * u64::from(wmem_max);
        for port_role in ["mktdata", "refdata"] {
            let line = rendered
                .lines()
                .find(|line| {
                    line.starts_with("dz_publisher_egress_send_buffer_bytes{")
                        && line.contains("feed=\"top-of-book\"")
                        && line.contains(&format!("port_role=\"{port_role}\""))
                })
                .unwrap_or_else(|| panic!("no {port_role} gauge in:\n{rendered}"));
            assert!(
                line.ends_with(&format!(" {capped}")),
                "Linux reports twice wmem_max for a capped request: {line}"
            );
        }
    }

    /// The size the warning tells the operator to raise the sysctl to is the
    /// request on Linux, and 9/8 of it, rounded up, on macOS and the BSDs,
    /// which grant at most 8/9 of `kern.ipc.maxsockbuf`.
    ///
    /// **The revert:** name the request on every kernel. macOS and the BSDs
    /// then still refuse it once the operator has raised the sysctl that far.
    #[test]
    fn the_cap_to_raise_to_grants_the_request_on_this_kernel() {
        let requested = std::num::NonZeroU32::new(4_194_305).expect("non-zero");
        let want = if cfg!(target_os = "linux") {
            4_194_305
        } else {
            4_718_594
        };
        assert_eq!(cap_that_grants(requested), want);
    }

    /// Every socket states its size once, and a capped one is a warning that
    /// names `net.core.wmem_max` and the size to raise it to. A whole grant
    /// and the default earn no warning.
    ///
    /// **The revert:** compare the read-back with the request rather than with
    /// twice it. A whole grant on Linux, which reads back twice the request,
    /// still passes, and the capped one here, which reads back more than the
    /// request and less than twice it, earns no warning.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_capped_send_buffer_earns_a_warning_naming_wmem_max() {
        let config = crate::config::Document::parse(&document(&state_dir_that_cannot_be_created(
            "send-buffer-line",
        )))
        .expect("the document is valid")
        .resolve()
        .expect("and it resolves");
        let feed = &config.feeds[0];
        let requested = std::num::NonZeroU32::new(4_194_304);

        let capped = SendBuffer {
            requested,
            effective: 6_291_456,
            default: 212_992,
        };
        let warning = short_send_buffer_line(feed, PortRole::Mktdata, capped)
            .expect("6 MiB read back is 3 MiB granted, short of 4 MiB");
        for part in [
            "`net.core.wmem_max`",
            "4194304",
            "6291456",
            "mktdata",
            "top-of-book",
        ] {
            assert!(warning.contains(part), "{part} in: {warning}");
        }
        let line = send_buffer_line(feed, PortRole::Mktdata, capped);
        assert!(
            line.contains("6291456") && line.contains("`send_buffer_bytes` 4194304"),
            "{line}"
        );

        let whole = SendBuffer {
            requested,
            effective: 8_388_608,
            default: 212_992,
        };
        assert_eq!(short_send_buffer_line(feed, PortRole::Mktdata, whole), None);
        let default = SendBuffer {
            requested: None,
            effective: 212_992,
            default: 212_992,
        };
        assert_eq!(
            short_send_buffer_line(feed, PortRole::Refdata, default),
            None
        );
        assert!(
            send_buffer_line(feed, PortRole::Refdata, default).contains("kernel default"),
            "the line says no size was asked for"
        );
    }

    /// A request that left the socket below the default is a warning that
    /// names both sizes and says the key is in bytes. A grant at or above the
    /// default, and the default itself, earn none.
    ///
    /// **The revert:** never warn below the default. The 4 KiB request here,
    /// which Linux reads back as 8 KiB beside a 208 KiB default, then passes
    /// in silence.
    #[test]
    fn a_send_buffer_below_the_default_earns_a_warning() {
        let config = crate::config::Document::parse(&document(&state_dir_that_cannot_be_created(
            "send-buffer-small",
        )))
        .expect("the document is valid")
        .resolve()
        .expect("and it resolves");
        let feed = &config.feeds[0];

        let shrunk = SendBuffer {
            requested: std::num::NonZeroU32::new(4096),
            effective: 8192,
            default: 212_992,
        };
        let warning = below_default_send_buffer_line(feed, PortRole::Mktdata, shrunk)
            .expect("8 KiB is below a 208 KiB default");
        for part in [
            "4096",
            "8192",
            "212992",
            "in bytes",
            "mktdata",
            "top-of-book",
        ] {
            assert!(warning.contains(part), "{part} in: {warning}");
        }

        let grown = SendBuffer {
            requested: std::num::NonZeroU32::new(4_194_304),
            effective: 8_388_608,
            default: 212_992,
        };
        assert_eq!(
            below_default_send_buffer_line(feed, PortRole::Mktdata, grown),
            None
        );
        let default = SendBuffer {
            requested: None,
            effective: 212_992,
            default: 212_992,
        };
        assert_eq!(
            below_default_send_buffer_line(feed, PortRole::Refdata, default),
            None
        );
    }

    /// Two shards of one feed set two gauge series through the real open
    /// path, each with its own block's request.
    ///
    /// Both requests are under any stock `wmem_max`, so both are granted whole
    /// and differ on the read-back.
    ///
    /// **The revert:** set the gauge without the block's shard. Both sockets
    /// then land on one series, and the second open overwrites the first.
    #[cfg(target_os = "linux")]
    #[test]
    fn two_shards_of_one_feed_reach_the_gauge_apart() {
        let mut config = crate::config::Document::parse(&document(
            &state_dir_that_cannot_be_created("send-buffer-shards"),
        ))
        .expect("the document is valid")
        .resolve()
        .expect("and it resolves");
        let mut beta = config.feeds[0].clone();
        beta.shard = crate::config::ShardName::new("beta").expect("a valid name");
        config.feeds[0].send_buffer_bytes = std::num::NonZeroU32::new(64 * 1024);
        beta.send_buffer_bytes = std::num::NonZeroU32::new(96 * 1024);
        config.feeds.push(beta);
        let channels = config.channels();
        let metrics = Arc::new(PublisherMetrics::new(&PublisherMetricsConfig {
            venue: "a-venue",
            source_ids: &[41],
            port_roles: &[PortRole::Mktdata, PortRole::Refdata],
            connections: &[],
            channels: &channels,
            ingress_message_types: &[],
        }));

        for feed in &config.feeds {
            let _ports =
                open_ports(feed, &config, &metrics, &LoopbackRoute).expect("loopback sockets open");
        }

        let rendered = metrics.render();
        for (shard, bytes) in [("default", 2 * 64 * 1024), ("beta", 2 * 96 * 1024)] {
            let line = rendered
                .lines()
                .find(|line| {
                    line.starts_with("dz_publisher_egress_send_buffer_bytes{")
                        && line.contains("port_role=\"mktdata\"")
                        && line.contains(&format!("shard=\"{shard}\""))
                })
                .unwrap_or_else(|| panic!("no {shard} gauge in:\n{rendered}"));
            assert!(line.ends_with(&format!(" {bytes}")), "{line}");
        }
    }
}
