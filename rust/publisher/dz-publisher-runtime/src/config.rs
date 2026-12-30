//! The configuration document, composed here and parsed section by section by
//! whichever crate owns the section.
//!
//! # The rule, and the failure it comes from
//!
//! Six values appear in every existing publisher and most are spelled two or
//! three ways each. The rule that ends that is *each shared crate parses its own
//! section*: `[ingress]` is [`dz_ingress_core::IngressConfig`], and the keys,
//! types and defaults of a transport cannot drift between venues because there
//! is one implementation of them. What this module owns is the **document** —
//! the sections whose owner is the runtime, and the composition of the rest.
//!
//! `[egress]`, `[refdata.selection]` and `[[feed]] source_id` are the awkward
//! cases and are handled the same way: the owning crate holds the *checked*
//! type ([`EgressPolicy`], [`SelectionPolicy`], [`SourceId`]) and not a
//! deserializer, so this module deserializes the keys and hands the values to
//! that crate's constructor, which is where the invariant lives.
//!
//! # `deny_unknown_fields`, everywhere, and why it is the load-bearing attribute
//!
//! One publisher had a misspelled section parse cleanly, fall back to a
//! default, and run the wrong transport while the operator believed otherwise.
//! Every table in this document that has a known key set therefore refuses one
//! it does not know, including the document's own root — so a venue-specific key
//! written at the top level is a load error rather than a key nobody reads.
//!
//! Two tables deliberately have no known key set: [`AdapterConfig::upstream`]
//! and [`AdapterConfig::credentials`]. An adapter reading a local directory, one
//! holding two credentialed APIs and one reading a chain RPC plus a local socket
//! have nothing useful in common, and forcing a shape on them would move the
//! sprawl up a level. They are free *below* `[adapter.upstream]`, and the name
//! `upstream` itself is checked — which is exactly what makes
//! `[adapter.upstrem]` a refusal instead of an empty table.

use std::collections::BTreeMap;
use std::net::{Ipv4Addr, SocketAddr};
use std::num::{NonZeroU32, NonZeroU64, NonZeroU8};
use std::path::PathBuf;
use std::time::Duration;

use dz_adapter_core::ConnectionId;
use dz_edge_core::{Feed as WireFeed, PortRole};
use dz_edge_mbo::MarketByOrder;
use dz_edge_mbp::MarketByPrice;
use dz_edge_order_intent::OrderIntent;
use dz_edge_perp_stats::PerpStatsFeed;
use dz_edge_tob::TopOfBook;
use dz_ingress_core::{IngressConfig, Kind, Policy, PolicyOverrides};
use dz_publisher_egress::{EgressPolicy, Ipv4Prefix, MAX_SEND_BUFFER_BYTES};
use dz_publisher_lowering::SourceId;
use dz_publisher_metrics::ChannelLabels;
use dz_publisher_refdata::{IdAllocation, Identity, SelectionPolicy, VenueKeys};
use dz_venue_composition::AdapterSection;
use serde::Deserialize;

use crate::duration::{de_duration, de_optional_duration};
use crate::error::StartupError;

/// The four types a venue's constructor is handed by value, which left with the
/// context that hands them out.
///
/// They are re-exported at the paths they had, so `crate::config::FeedSpec` is
/// still `crate::config::FeedSpec` for every module here and for every venue.
/// What stayed is everything the context does not expose: the document, the
/// sections that parse it, and the startup error that names them.
///
/// The two `resolve` functions among them now refuse with a small error of that
/// crate's own, because [`StartupError`] names the egress and the
/// reference-data registry in other variants and cannot go there. Each is
/// mapped back into the variant it always produced, at the one call site each
/// has, so both the message and the variant's fields are unchanged.
pub use dz_venue_composition::{FeedSpec, ReplayConfig, Source, SourceRole};

/// The whole document.
///
/// `deny_unknown_fields` on the root is what makes the design's fourth adapter
/// rule — *a top-level venue key is a load error* — a mechanism rather than a
/// request.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Document {
    /// The label on every `dz_publisher_*` series this process emits, applied
    /// as a constant label by the metrics crate's own constructor. There is no
    /// path to a series without it.
    pub venue: String,

    /// **Defaultable, and absent is still refused.** Two of the three keys in
    /// here are escape hatches a host whose route is right does not need; the
    /// third, `ttl`, is stated or the publisher does not start. So the default
    /// this attribute supplies is a section with no TTL in it, and no policy
    /// stands behind it: a document with no `[egress]` at all reaches
    /// [`StartupError::TtlUnstated`], which names the key and the line to
    /// write, rather than serde's ``missing field `egress` `` at line 1, column
    /// 1 — which is what a required field on an optional section produces, and
    /// what `[ingress]` cost this repository once already. See
    /// [`EgressSection::ttl`] and [`EgressPolicy`].
    #[serde(default)]
    pub egress: EgressSection,

    /// One per feed emitted. An array because a publisher may emit several,
    /// which one existing publisher expresses as repeated blocks and another as
    /// four differently-named sections.
    #[serde(default, rename = "feed")]
    pub feeds: Vec<FeedSection>,

    pub refdata: RefdataSection,

    #[serde(default)]
    pub metrics: MetricsSection,

    /// Owned by `dz-ingress-core`. This crate holds the document; that crate
    /// holds the shape of this section, so nothing there needs a parser and
    /// nothing here needs to know what a backoff is.
    ///
    /// **Defaultable, because every key in it has a default and `kind` is
    /// optional.** A publisher that names its transport once per `[[source]]`
    /// has nothing to state here, and required this failed at parse with
    /// ``missing field `ingress` `` at line 1, column 1 — an error pointing at the
    /// whole file rather than at the section nobody wrote. A document that
    /// names a transport in *neither* place still reaches
    /// [`ConfigError::NoKind`], which names both ways of stating it, so the
    /// default cannot make a publisher with no transport start.
    #[serde(default)]
    pub ingress: IngressConfig,

    /// One per upstream connection this publisher opens.
    ///
    /// **Absent is one source, named by the transport the venue builds**, which
    /// is what every document said before this array existed and what a
    /// publisher with one upstream still says. See [`SourceSection`].
    #[serde(default, rename = "source")]
    pub sources: Vec<SourceSection>,

    pub adapter: AdapterConfig,
}

/// `[[source]]`: one upstream connection, and what this publisher does with it.
///
/// # Why a feed has more than one source
///
/// A venue often publishes the same book twice by different paths — a websocket
/// and a FIX session, a local socket and a remote stream, two validators of one
/// chain. They are not the same stream: conflation differs, per-connection
/// sequencing differs, and each arrives at its own moment. So which one a
/// publisher publishes from is a decision, and it is one an operator has to be
/// able to change without a rebuild.
///
/// Both shipped publishers already live this. One has two adapters for one
/// product line, over a websocket and over FIX, and picks between them by which
/// binary it runs. The other takes two validator streams and reconciles them
/// inside its own listener, with a reorder window and a grace fallback.
///
/// # What the runtime does, and what it deliberately does not
///
/// It opens every enabled source, drives each with its own connection, backoff
/// and rate limit, and hands every payload to **one** adapter, which tells them
/// apart by [`Payload::connection`](dz_adapter_core::Payload::connection).
///
/// It does not merge them. Merging two views of one book is the venue's, for the
/// same reason the book state machine is: which of two prices is current, and
/// when to fail over, follows the venue's microstructure and nothing here can
/// know it.
///
/// # What `role` is, and the one thing it decides
///
/// **The runtime cannot enforce that a `comparison` source stays off the wire.**
/// The adapter emits events and no event carries the source it came from, so
/// there is no seam at which one source's data could be held back from a feed.
/// So `role` is a declaration an operator and an analysis tier read, and it is
/// *not* a gate on what reaches the wire. Nothing here pretends otherwise, and
/// the one rule that depends on it — exactly one enabled `primary` — is
/// publisher-wide for exactly that reason: a per-feed rule would describe
/// routing the runtime does not do.
///
/// What it does decide, and the reason it is not decoration: **whether a fatal
/// error on that connection ends the process.** `Driver::run` returns only on
/// [`IngressError::Fatal`](dz_ingress_core::IngressError::Fatal), which any
/// non-retryable connect, send or receive operation can report — a
/// per-connection configuration fault found at connect most of all, an invalid
/// endpoint, a missing credential path or an unsupported scheme, and equally a
/// message the transport cannot carry at all.
///
/// - A fatal error on the `primary` ends the process, because the wire is fed
///   from that upstream source.
/// - A fatal error on a `comparison` does not end it. Everything that
///   connection carries arrives on the primary too, so a mistyped URL on a
///   connection that by design must not reach the wire leaves that driver
///   dropped and named with its `connection_state` at 0 — the alert for exactly
///   this case — and the primary carrying on.
/// - A fatal error on an `upstream-partition` ends the process. What that
///   connection carries arrives on no other, so carrying on without it serves
///   that subset of instruments stale while every other signal says the
///   publisher is well: the surviving connections hold their own
///   `connection_state` at 1 and keep the aggregate busy under the idle guard.
///
/// [`SourceRole::fatal_error_ends_the_process`] is that answer, and it is the
/// whole of what a role decides about a live run. A replay run reads the role
/// once more: `[adapter.replay]` publishes under the primary's connection,
/// because that is the connection the offline comparison is defined against.
///
/// At load the role is read once more still, by the credential rule in
/// `resolve_sources`: a `primary` beside an `upstream-partition`, or two
/// `upstream-partition` blocks, may state one credential, because several
/// sessions of one venue account is what a partitioned upstream source is. See
/// [`SourceRole::credential_may_be_shared_with`].
///
/// # There is no `carries`, and `upstream-partition` is not it
///
/// There was, and it declared which feeds a source's data reached. It could not
/// be honoured: every payload reaches one adapter and every event it emits
/// reaches every feed the event belongs to, so a source cannot be confined to a
/// subset of feeds by anything in this crate. A key that reads as a partition
/// while nothing partitions is worse than no key — it made two primaries with
/// disjoint declarations resolve cleanly while both upstreams' events landed on
/// one channel instance under one `Sequence Number` series.
///
/// `role = "upstream-partition"` states no routing either, and that is what
/// makes it statable at all: it names no instruments, no feeds and no shards,
/// and every payload from such a connection reaches the one adapter exactly as
/// the primary's does. What it states is which failures are fatal, which is a
/// question about this runtime's own behaviour and one the runtime answers.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceSection {
    /// This connection's name, and the `connection` label on every
    /// `dz_publisher_ingress_*` series it moves.
    ///
    /// From configuration rather than from the venue's code, so that the file an
    /// operator reads and the label a dashboard groups by are the same string.
    /// It has to outlive the process to be a label — see [`Source::connection`].
    pub name: String,

    /// Which transport carries it, by [`Kind`]'s own token.
    ///
    /// Named here rather than at `[ingress]` when there are several sources, and
    /// naming it in both places is refused.
    pub ingress: String,

    /// `false` keeps the block and opens nothing.
    ///
    /// A disabled source is not opened, is not handed to the adapter and is
    /// **not declared to the metrics registry** — a connection-state series
    /// pre-created at 0 for a connection nobody meant to open is an alert that
    /// fires for a decision somebody took on purpose.
    #[serde(default = "default_true")]
    pub enabled: bool,

    /// What this publisher does with it. See [`SourceRole`].
    #[serde(default)]
    pub role: Option<String>,

    /// The venue's own endpoint keys for this source, deserialized by the
    /// venue's own code.
    #[serde(default)]
    pub upstream: toml::Table,

    /// Paths, never secrets — checked exactly as `[adapter.credentials]` is.
    #[serde(default)]
    pub credentials: toml::Table,

    /// This connection's own `connect_timeout`, overriding `[ingress]`'s.
    ///
    /// Every key `[ingress]` sets for a connection's driver may be stated
    /// here, in the same syntax and units, and overrides it for this block
    /// alone. Absent inherits, so a block that states none of the five runs
    /// exactly what it ran before they existed. Connections differ: a poll
    /// connects at once and may answer every few minutes, a session to a far
    /// venue negotiates TLS, and one value for both is wrong for one of them.
    /// `decode_threads` stays in `[ingress]`: it sizes one pool for the
    /// process.
    #[serde(default, deserialize_with = "de_optional_duration")]
    pub connect_timeout: Option<Duration>,

    /// This connection's own `reconnect_backoff_initial`. See
    /// [`connect_timeout`](Self::connect_timeout).
    #[serde(default, deserialize_with = "de_optional_duration")]
    pub reconnect_backoff_initial: Option<Duration>,

    /// This connection's own `reconnect_backoff_max`. See
    /// [`connect_timeout`](Self::connect_timeout).
    #[serde(default, deserialize_with = "de_optional_duration")]
    pub reconnect_backoff_max: Option<Duration>,

    /// This connection's own `rate_limit_per_second`. See
    /// [`connect_timeout`](Self::connect_timeout).
    #[serde(default)]
    pub rate_limit_per_second: Option<u32>,

    /// This connection's own `idle_timeout`. See
    /// [`connect_timeout`](Self::connect_timeout).
    ///
    /// A block cannot turn off a guard `[ingress]` sets: TOML has no null. A
    /// block that wants none states a long one, or the document moves
    /// `idle_timeout` out of `[ingress]` into the blocks that want it.
    #[serde(default, deserialize_with = "de_optional_duration")]
    pub idle_timeout: Option<Duration>,
}

/// Each enabled `[[source]]` block's connection, beside the policy its driver
/// runs, in block order.
type ConnectionPolicies = Vec<(ConnectionId, Policy)>;

impl SourceSection {
    /// The connection policy keys this block states for itself.
    fn policy_overrides(&self) -> PolicyOverrides {
        PolicyOverrides {
            connect_timeout: self.connect_timeout,
            reconnect_backoff_initial: self.reconnect_backoff_initial,
            reconnect_backoff_max: self.reconnect_backoff_max,
            rate_limit_per_second: self.rate_limit_per_second,
            idle_timeout: self.idle_timeout,
        }
    }
}

/// `[egress]`: how the source address is chosen, and the TTL.
///
/// There is no `mtu` key, in this section or anywhere else. The 1,232-byte cap
/// is mandated and lives in `DatagramBuilder::new`, which is where a
/// configuration key cannot reach it — one publisher shipped 1448 to production
/// from a key exactly like the one that is missing here.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EgressSection {
    /// An invariant on the discovered address, not a source of one.
    ///
    /// Checked at startup and never used as a value. A source address from the
    /// wrong interface produces datagrams that are well formed, densely
    /// numbered, and read by every subscriber as a *different channel instance*
    /// from the one they were told to expect.
    #[serde(default)]
    pub expected_prefix: Option<String>,

    /// An operator's override of route discovery, for a host where discovery is
    /// wrong. An escape hatch, never the normal path: one publisher read its
    /// source address from configuration, met a tunnel address that had moved,
    /// and crash-looped tens of thousands of times over two days.
    #[serde(default)]
    pub pin: Option<String>,

    /// The multicast TTL. **Stated or the publisher does not start**, which is
    /// what this key having no default buys.
    ///
    /// One hop is the right value for a host whose subscribers share its
    /// segment, and the wrong one for a group that crosses a router. What makes
    /// it worth requiring is that being wrong is silent in every direction an
    /// operator can look: a locally attached subscriber receives, so a smoke
    /// test on the publisher's own host passes; every datagram is sent
    /// successfully, so the egress series stay green, because the kernel
    /// accepted them and a router discarded them; and a subscriber that never
    /// joined has nothing to number, so gap detection reports nothing. The
    /// publisher is healthy and the feed is empty, and nothing in the
    /// exposition tells that from a market with no activity.
    ///
    /// See [`StartupError::TtlUnstated`], whose message carries the line an
    /// operator has to write.
    #[serde(default)]
    pub ttl: Option<u8>,

    /// Periodic snapshot bytes per second, for the whole process: every
    /// channel's rotation draws on it. Optional: absent is
    /// [`DEFAULT_SNAPSHOT_BUDGET`](crate::budget::DEFAULT_SNAPSHOT_BUDGET),
    /// 4,000,000 (32 Mbit/s).
    ///
    /// # Why a process budget, and why in bytes
    ///
    /// A tick captures as many whole snapshot groups as this allows, so a
    /// process of many small books meets cycles that one snapshot per tick
    /// could not: tens of thousands of instruments on 10 s cycles want
    /// thousands a second. What a snapshot costs is what it puts on the
    /// wire, and books differ in size by orders of magnitude, so the budget is
    /// bytes rather than snapshots. See [`crate::budget`].
    ///
    /// Here rather than on `[[feed]]`, because it is one process's and not a
    /// channel's: each channel's own limit is its `[[feed]] snapshot_rate`. A
    /// recovery snapshot draws nothing from it. Refused at 0, which would
    /// capture no periodic snapshot ever: see
    /// [`StartupError::ZeroSnapshotBudget`].
    #[serde(default)]
    pub snapshot_budget: Option<u64>,
}

/// One `[[feed]]` block.
///
/// The four durations carry the defaults the design's own configuration block
/// states, transcribed rather than chosen. They are defaults and not
/// requirements because they are spec-timed values with one right answer, which
/// is the opposite of `[adapter] kind` — that one has no default because a
/// wrong guess is invisible, and these have one because a missing value would
/// otherwise leave a publisher with no heartbeat at all.
///
/// Two of the four are `Option` here even so, and it is not a change of that
/// rule: they still default, once, in [`Document::resolve`] rather than per
/// block. See [`definition_cycle`](Self::definition_cycle) for the failure that
/// distinction fixes.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FeedSection {
    /// The feed specification this block emits, by the codec crate's own
    /// `Feed::NAME`. Resolved against a closed set; see [`FeedSpec`].
    pub spec: String,

    #[serde(default = "default_true")]
    pub enabled: bool,

    /// The `Channel ID` shard. `channel` means this and nothing else.
    pub channel_id: u8,

    /// Which shard of the instrument set this block carries, in the venue's own
    /// word. Absent resolves to the default shard, which is what a publisher
    /// with one channel per specification has always been.
    ///
    /// Naming the default explicitly is refused rather than accepted: two
    /// spellings of one shard would be two era files. See
    /// [`StartupError::ReservedShardName`].
    #[serde(default)]
    pub shard: Option<String>,

    /// The registered identity of the matching engine this block's shard
    /// publishes. Every block of one shard states the same one, and two shards
    /// may state different ones. Checked against the Source ID Registry's
    /// reserved ranges at startup rather than per message; see [`SourceId`].
    pub source_id: u16,

    /// **One group.** The supplement specifies one multicast group with two
    /// destination ports and rejects a second group by name, so there is one
    /// key here and not one per port role.
    pub multicast_group: String,

    pub mktdata_port: u16,
    pub refdata_port: u16,

    /// Depth feeds only, and **required** for one.
    ///
    /// Both directions are refused rather than shrugged at. A depth feed
    /// without one publishes a book a subscriber that lost a datagram can never
    /// resynchronise, which is the failure the port exists for; a top-of-book
    /// feed with one names a port nothing will ever send on, and an operator
    /// who wrote it believes something is listening there. See
    /// [`StartupError::SnapshotPortRequired`] and
    /// [`StartupError::SnapshotPortNotCarried`].
    #[serde(default)]
    pub snapshot_port: Option<u16>,

    /// One full pass of the snapshot rotation. Depth feeds only, and optional.
    ///
    /// # Why the key exists, and why it is a cycle
    ///
    /// A recovery snapshot answers a reset the publisher announced; it does
    /// nothing for the subscriber that joins mid-session, and that subscriber
    /// cannot build a book without one. Both shipped publishers carry a periodic
    /// snapshot for that reason and both set it to five seconds — one of them
    /// under this exact name and this exact meaning, a full round-robin pass
    /// with one instrument per derived tick. How many of those a runtime
    /// tick can serve across every channel is `[egress] snapshot_budget`.
    ///
    /// A *cycle* and not an interval, for the reason `definition_cycle` is one:
    /// an interval per instrument has the whole published set falling due
    /// together, and a snapshot is several datagrams per instrument. See
    /// [`SnapshotRotation`](crate::rotation::SnapshotRotation).
    ///
    /// Absent means recovery snapshots and nothing else, which is what this
    /// runtime did before the key existed. It is refused on a feed with no
    /// snapshot port role rather than ignored: see
    /// [`StartupError::SnapshotCycleWithoutPort`].
    #[serde(default, deserialize_with = "de_optional_duration")]
    pub snapshot_cycle: Option<Duration>,

    /// Snapshot datagrams per second this channel may send. Depth feeds only,
    /// and optional: absent is [`DEFAULT_SNAPSHOT_RATE`](crate::pacing::DEFAULT_SNAPSHOT_RATE),
    /// 800.
    ///
    /// # Why a captured snapshot needs a rate
    ///
    /// An order snapshot of a deep book is hundreds of datagrams, and sent in
    /// the tick that captured it, it is a line-rate burst a buffer on the path
    /// drops part of. So it is captured once and sent over ticks at this rate,
    /// one tick's worth per 10 ms tick, credited for the time a tick actually
    /// took up to two ticks' worth. See [`crate::pacing`].
    ///
    /// Per channel, because each channel's snapshot role is its own port, and
    /// the wire separates that port so it can be rate-limited per port. A
    /// recovery snapshot is not paced: it is sent whole.
    ///
    /// Refused at 0, which would send no snapshot ever, and on a feed with no
    /// snapshot port role, for the reason `snapshot_cycle` is: see
    /// [`StartupError::SnapshotRateWithoutPort`].
    #[serde(default)]
    pub snapshot_rate: Option<u32>,

    /// The send buffer of every socket this block opens, in bytes: its mktdata
    /// and refdata ports, and its snapshot port on a depth feed. Optional:
    /// absent leaves the kernel default, as before the key existed.
    ///
    /// # Why the key exists
    ///
    /// The sockets are non-blocking, so a full buffer is a datagram lost and
    /// counted, never a wait. The kernel default, about 208 KiB, makes that
    /// loss happen in ordinary bursts: a publisher on it lost bursts of a few
    /// hundred market-by-order datagrams, each a gap until the next snapshot,
    /// and order-intent, which has no snapshot, for good.
    ///
    /// # What the host does to it
    ///
    /// Linux caps the request at `net.core.wmem_max` without an error, so the
    /// size is read back at open, logged once per socket, and exported as
    /// `dz_publisher_egress_send_buffer_bytes`. A capped request is a warning
    /// naming `wmem_max`, not a refusal: the publisher still runs, on the
    /// buffer it was given. On macOS and the BSDs a request above 8/9 of
    /// `kern.ipc.maxsockbuf` is refused by the kernel, and the socket opens on
    /// the default with the same warning, naming that sysctl and 9/8 of the
    /// request as the size to raise it to.
    ///
    /// A request that leaves the socket below the kernel default is a warning
    /// too: it shrinks the buffer, the opposite of what the key is for, and it
    /// is most often a size meant in KiB or MiB and written as bytes.
    ///
    /// Refused at 0, which Linux raises to its floor of a few KiB, so a
    /// socket that drops nearly every burst, and above
    /// [`MAX_SEND_BUFFER_BYTES`](dz_publisher_egress::MAX_SEND_BUFFER_BYTES),
    /// which the kernel would clamp. See [`StartupError::ZeroSendBuffer`] and
    /// [`StartupError::SendBufferTooLarge`].
    #[serde(default)]
    pub send_buffer_bytes: Option<u64>,

    #[serde(default = "default_heartbeat", deserialize_with = "de_duration")]
    pub heartbeat_interval: Duration,

    /// A **maximum on the interval between retransmissions of any single
    /// definition**, not a lap target. `dz-publisher-refdata` paces one lap
    /// across 80% of it, which is what stops the burst the reference-data
    /// specification forbids.
    ///
    /// # Why this one is an `Option` and the two beside it are not
    ///
    /// It is per-feed in the document and **single in the publisher**: it paces
    /// one reference-data registry, and there is one because `Instrument ID`
    /// identity can only be one thing. Two enabled blocks stating different
    /// values is therefore a document that cannot be obeyed and is refused —
    /// see [`StartupError::FeedsDisagree`] — and that refusal is only about the
    /// operator's own keys if a stated value is distinguishable from an absent
    /// one. Serde-defaulted, a document stating this on its depth feed and
    /// omitting it on its top-of-book feed was refused for a conflict between
    /// the value they typed and a default they never did.
    ///
    /// So absent is absent, and the default is applied once after the check.
    #[serde(default, deserialize_with = "de_optional_duration")]
    pub definition_cycle: Option<Duration>,

    #[serde(default = "default_manifest_cadence", deserialize_with = "de_duration")]
    pub manifest_cadence: Duration,

    /// Feed silence, which is not upstream silence. See
    /// [`IdleGuard`](crate::IdleGuard) for what this measures and, more to the
    /// point, what it refuses to measure — `[ingress] idle_timeout` is the
    /// other one, and the two are deliberately spelled differently so that
    /// neither can be read as the other.
    ///
    /// An `Option` for the reason
    /// [`definition_cycle`](Self::definition_cycle) is one: there is a single
    /// guard, because the silence it measures is the publisher's, so two stated
    /// values are refused — and an omission is not one of the two.
    #[serde(default, deserialize_with = "de_optional_duration")]
    pub idle_guard: Option<Duration>,
}

const fn default_true() -> bool {
    true
}

const fn default_heartbeat() -> Duration {
    Duration::from_secs(1)
}

const fn default_definition_cycle() -> Duration {
    Duration::from_secs(30)
}

const fn default_manifest_cadence() -> Duration {
    Duration::from_secs(1)
}

const fn default_idle_guard() -> Duration {
    Duration::from_secs(60)
}

/// `[refdata]`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RefdataSection {
    /// Durable state, not a cache. It holds the `Instrument ID` minting record
    /// and takes exactly one writer; clearing it restarts the feed's identity
    /// history.
    pub state_dir: PathBuf,
    /// How long after it was last published a delisted instrument's
    /// `Instrument ID` is kept for it. Absent keeps every one for good.
    ///
    /// The entry is forgotten at the first compaction after this has passed,
    /// and **a symbol the venue relists after it has been forgotten is minted
    /// a new `Instrument ID`**: a subscriber holding the old one sees an
    /// instrument end and a different one begin. A relisting before that
    /// compaction keeps its own ID, since the horizon is when an entry may go
    /// and not when it must. It is what bounds the state
    /// record for a venue that lists short-lived instruments, and it should be
    /// longer than any gap after which the venue relists a symbol it delisted.
    /// No `Instrument ID` is re-issued whatever it is set to. Refused under a
    /// second, because the record counts in whole seconds, and a fraction of
    /// one above that is rounded up.
    #[serde(default, deserialize_with = "de_optional_duration")]
    pub forget_delisted_after: Option<Duration>,
    /// How a symbol the record does not hold is given its `Instrument ID`:
    /// `"sequential"`, the next number, `"derived"`, the CRC-32 of its
    /// `Symbol` at or above the record's floor, `"derived_key"`, the CRC-32
    /// of its venue key, under `identity = "venue_key"` only, or `"stated"`,
    /// the ID the adapter states when it lists, under `identity = "venue_key"`
    /// only. Absent is `"sequential"`.
    ///
    /// `"derived"` is what lets two publishers of one channel agree on every
    /// ID without sharing anything. **Every path of a channel starts from the
    /// same record, or all of them start from none**. Seed a second host by
    /// switching the first one to `"derived"`, and only then copying its
    /// `instruments.state` into the second's `state_dir` before that first
    /// starts. A copy of a host still minting sequentially goes stale with its
    /// next mint. A host started cold derives IDs for symbols a seeded one
    /// holds below its floor, and disagrees on every one of them.
    ///
    /// `"derived"` forgets nothing, so it is refused together with
    /// `forget_delisted_after`, and a record written under it is refused by a
    /// later `"sequential"` start.
    ///
    /// `"stated"` is for a publisher moving onto this runtime whose
    /// subscribers already hold its venue's IDs, `0` included. The runtime
    /// mints nothing: it checks each stated ID, stores it and publishes it,
    /// and an offer stating no ID is declined. A stated ID another instrument
    /// holds is declined as a collision, and a key stated under an ID other
    /// than the one the record holds is declined as a moved ID; neither is
    /// followed. It takes no seed and no `forget_delisted_after`, and a record
    /// is never moved to or from it.
    #[serde(default)]
    pub id_allocation: IdAllocationKey,
    /// What an instrument is recalled by: `"symbol"`, the padded wire
    /// `Symbol`, or `"venue_key"`, the venue's own name for it. Absent is
    /// `"symbol"`, which changes nothing on disk or on the wire.
    ///
    /// Under `"venue_key"` two instruments whose tickers agree on their first
    /// 64 bytes are two instruments with two IDs, both carrying the same
    /// truncated `Symbol`. The record is rewritten in a keyed layout, and a
    /// later `"symbol"` start refuses it.
    #[serde(default)]
    pub identity: IdentityKey,
    /// Whether the adapter states keys of its own: `"symbol"`, every key is
    /// the stated `symbol`, or `"stated"`. Absent is `"symbol"`. Read only
    /// under `identity = "venue_key"`, and refused under `"symbol"`.
    /// `"stated"` is refused with `id_allocation = "derived"`, whose IDs come
    /// from a `Symbol` the venue may rename; `"derived_key"` is the one to use.
    ///
    /// Declare `"stated"` before the first start under `"venue_key"` if the
    /// adapter will ever state keys: a keyed record is refused under the other
    /// declaration, and the only way past that is a fresh record.
    #[serde(default)]
    pub venue_keys: VenueKeysKey,
    pub selection: SelectionSection,
}

/// The values `[refdata] identity` takes.
///
/// `#[non_exhaustive]` for the reason [`Identity`] is.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum IdentityKey {
    #[default]
    Symbol,
    VenueKey,
}

impl From<IdentityKey> for Identity {
    fn from(key: IdentityKey) -> Self {
        match key {
            IdentityKey::Symbol => Self::Symbol,
            IdentityKey::VenueKey => Self::VenueKey,
        }
    }
}

/// The values `[refdata] venue_keys` takes.
///
/// `#[non_exhaustive]` for the reason [`VenueKeys`] is.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum VenueKeysKey {
    #[default]
    Symbol,
    Stated,
}

impl From<VenueKeysKey> for VenueKeys {
    fn from(key: VenueKeysKey) -> Self {
        match key {
            VenueKeysKey::Symbol => Self::Symbol,
            VenueKeysKey::Stated => Self::Stated,
        }
    }
}

/// The values `[refdata] id_allocation` takes.
///
/// `#[non_exhaustive]` for the reason [`IdAllocation`] is.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum IdAllocationKey {
    #[default]
    Sequential,
    Derived,
    DerivedKey,
    Stated,
}

impl From<IdAllocationKey> for IdAllocation {
    fn from(key: IdAllocationKey) -> Self {
        match key {
            IdAllocationKey::Sequential => Self::Sequential,
            IdAllocationKey::Derived => Self::Derived,
            IdAllocationKey::DerivedKey => Self::DerivedKey,
            IdAllocationKey::Stated => Self::Stated,
        }
    }
}

/// `[refdata.selection]`: the playbook's policy, stated rather than defaulted.
///
/// All three keys are required. A default cap would be a number this crate
/// chose for a venue's universe, and the failure it produces is a publisher
/// that starts, stays up, reports a valid manifest of nothing, and declines
/// every instrument the venue offers.
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SelectionSection {
    pub bootstrap_top_n: usize,
    pub max_published: usize,
    pub warn_published_above: usize,
}

/// `[metrics]`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MetricsSection {
    #[serde(default = "default_true")]
    pub enabled: bool,

    /// **Bind this to a non-public interface.** The exposition describes a live
    /// trading data path, including its instrument set and its timing. The
    /// default is loopback for that reason and not for convenience.
    #[serde(default = "default_listen_addr")]
    pub listen_addr: SocketAddr,
}

impl Default for MetricsSection {
    fn default() -> Self {
        Self {
            enabled: true,
            listen_addr: default_listen_addr(),
        }
    }
}

fn default_listen_addr() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 9100))
}

/// `[adapter]`: the one section whose contents this crate cannot know.
///
/// `deny_unknown_fields` here and on every table under it that has a known key
/// set. That is task 7's own requirement and it is the audit's failure in
/// miniature: the four names below are the whole of what `[adapter]` may
/// contain, so a fifth is a refusal rather than a table nobody reads.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AdapterConfig {
    /// Required, and resolved against the registry the venue's own `main`
    /// populated. There is no default and no fallback; see
    /// [`AdapterRegistry`](crate::AdapterRegistry).
    pub kind: String,

    /// Optional; off when absent. See [`TeeConfig`].
    #[serde(default)]
    pub tee: TeeConfig,

    /// Endpoints. **Keys defined by the adapter**, so this table is free.
    #[serde(default)]
    pub upstream: toml::Table,

    /// Optional; **paths only, never inline secrets**. Free in its keys and
    /// checked in the shape of its values: see
    /// [`StartupError::NotACredentialPath`].
    #[serde(default)]
    pub credentials: toml::Table,

    /// Uniform, because publishers already carry a live-versus-fixture switch
    /// under different spellings.
    #[serde(default)]
    pub replay: ReplayConfig,
}

/// The four values a venue's constructor reads out of this section.
///
/// The section is a publisher's — the fifth field is a second send path, and
/// its one method returns a [`StartupError`] — so the type stays here and the
/// four names travel. What that buys is the claim
/// [`AdapterContext`](crate::AdapterContext) makes: the document a section came
/// out of is not one of the four, so a process with a configuration of its own
/// can build the same context for the same venue's constructor.
impl AdapterSection for AdapterConfig {
    fn kind(&self) -> &str {
        &self.kind
    }

    fn upstream(&self) -> &toml::Table {
        &self.upstream
    }

    fn credentials(&self) -> &toml::Table {
        &self.credentials
    }

    fn replay(&self) -> &ReplayConfig {
        &self.replay
    }
}

/// `[adapter.tee]`: the reference copy, and why it sits here.
///
/// The section names a second
/// [`DatagramSink`](dz_publisher_egress::DatagramSink) carrying byte-identical
/// copies of every datagram to a local socket a recorder archives, so that a
/// subscriber-site archive can be diffed against a reference archive datagram
/// for datagram — network loss, reordering, MTU drops and one-way latency
/// measured rather than inferred.
///
/// **It sits under `[adapter]` rather than `[egress]` deliberately.** It is not
/// a transmitter: it darkens nothing when it fails, and it must never be able to
/// end a send. Putting it in `[egress]` would put it beside the keys that decide
/// what reaches subscribers, which is the section an operator reads as *this can
/// take the feed down*.
///
/// # One socket per feed, *shard* and port role, and no framing at all
///
/// `path` is a **prefix**: the feed's own `spec` token, the shard's name where
/// it is not the default, and the role's are appended, so a `path` of
/// `/run/a-publisher/fan-out` on a publisher emitting both feeds of the default
/// shard is written to as `fan-out.top-of-book.mktdata`,
/// `fan-out.top-of-book.refdata`, `fan-out.market-by-price.mktdata`,
/// `fan-out.market-by-price.refdata` and `fan-out.market-by-price.snapshot`,
/// and the same publisher carrying a shard the document named `alpha` writes
/// that shard's copies to `fan-out.top-of-book.alpha.mktdata` and the rest of
/// the five alongside.
///
/// All three parts of that name are load-bearing, for one reason: **a Unix
/// datagram carries neither a destination port nor a group**, and the diff this
/// fan-out exists for is keyed on both. A recorder handed two roles on one
/// socket, two feeds' copies of one role on one socket, or **two shards' copies
/// of one feed's role on one socket**, cannot attribute a datagram without
/// decoding it — and decoding is the one thing a record path does not do.
/// `[[feed]]` is an array, so a publisher emitting two feeds is the ordinary
/// case rather than the exception, and two channel instances of one
/// specification are the ordinary case now too; a name keyed on the role alone
/// is right only for the publisher that happens to emit one feed, and one keyed
/// on the feed and the role alone only for the one that carries a single shard.
/// The shape mirrors the recorder's own configuration, which keys its ports per
/// feed.
///
/// The default shard is spelled by its **absence**, as its era file is. A shard
/// segment for it would rename the socket every existing deployment's recorder
/// is bound to, and the fan-out would then write to a path with nobody on it —
/// every datagram dropped and counted, or worse, an operator who believes
/// copies are still being archived.
///
/// The socket is `SOCK_DGRAM`, so one datagram in is one datagram out and there
/// is no framing to invent, agree on or get wrong. See
/// [`ReferenceStream`](dz_publisher_egress::ReferenceStream).
#[derive(Debug, Clone, Default, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TeeConfig {
    /// `false` when the section is absent, and `false` is the default when it is
    /// present without this key.
    #[serde(default)]
    pub enabled: bool,

    /// The Unix socket the publisher fans encoded datagrams out to.
    #[serde(default)]
    pub path: Option<PathBuf>,
}

impl TeeConfig {
    /// The socket one channel instance's one port role is copied to.
    ///
    /// `<path>.<feed spec>.<shard>.<port role>`, and
    /// `<path>.<feed spec>.<port role>` for the default shard, in the tokens the
    /// document itself states — the `spec` and the `shard` an operator wrote in
    /// the `[[feed]]` block and the role's own name — so the file, the socket
    /// and the recorder's configuration all spell the same things the same way.
    ///
    /// The default shard's absence from the name is [`ShardName::era_shard`]'s
    /// reasoning applied to a socket, and it is here rather than at the call
    /// site for the same reason: what a caller would naturally write is
    /// `shard.as_str()`, which moves every existing deployment's fan-out to a
    /// path its recorder is not bound to.
    ///
    /// # Errors
    ///
    /// [`StartupError::TeeWithoutPath`] when the section is on and names no
    /// path. Checked again here as well as at load, because a prefix is not
    /// something to default: a fan-out that quietly wrote to a relative path
    /// would have an operator believing copies were being archived.
    pub fn destination(
        &self,
        spec: FeedSpec,
        shard: &ShardName,
        port_role: PortRole,
    ) -> Result<PathBuf, StartupError> {
        let prefix = self.path.as_deref().ok_or(StartupError::TeeWithoutPath)?;
        // Built on the `OsString` rather than with `join` or `set_extension`:
        // the suffix is appended to the last component, and `join` would make it
        // a child directory instead.
        let mut destination = prefix.as_os_str().to_owned();
        destination.push(".");
        destination.push(spec.as_str());
        if !shard.is_default() {
            destination.push(".");
            destination.push(shard.as_str());
        }
        destination.push(".");
        destination.push(port_role.as_str());
        Ok(PathBuf::from(destination))
    }
}

/// A wire feed this crate can compose a send path for, as a type-level fact.
///
/// # Why this exists rather than a field
///
/// [`ChannelEgress`](dz_publisher_egress::ChannelEgress) is generic over the
/// feed, because `Magic` belongs to the feed and is what rejects a datagram
/// misrouted from another feed in the family. So a send path is
/// `FeedPipeline<TopOfBook>` or `FeedPipeline<MarketByPrice>` and the feed is
/// known at compile time — but the *routing* has to know which specification it
/// is holding, because the codec will not stop a `Quote` being pushed into a
/// market-by-price datagram: `DatagramBuilder::push` checks `PORT_ROLES` and
/// nothing checks feed membership.
///
/// Carrying the specification as an associated constant rather than a runtime
/// field is what makes the two unable to disagree. A `FeedPipeline` built over
/// `MarketByPrice` cannot be told it is a top-of-book feed, because there is
/// nothing to tell.
pub trait EmittedFeed: WireFeed {
    /// The `[[feed]] spec` this wire feed answers to.
    const SPEC: FeedSpec;
}

impl EmittedFeed for TopOfBook {
    const SPEC: FeedSpec = FeedSpec::TopOfBook;
}

impl EmittedFeed for MarketByPrice {
    const SPEC: FeedSpec = FeedSpec::MarketByPrice;
}

impl EmittedFeed for MarketByOrder {
    const SPEC: FeedSpec = FeedSpec::MarketByOrder;
}

impl EmittedFeed for OrderIntent {
    const SPEC: FeedSpec = FeedSpec::OrderIntent;
}

impl EmittedFeed for PerpStatsFeed {
    const SPEC: FeedSpec = FeedSpec::PerpStats;
}

/// Which shard of the instrument set a block carries, as a venue names it.
///
/// A channel *is* "a logical shard of the instrument set, named by `Channel
/// ID`", and this is the venue's word for that shard while `channel_id` is the
/// configuration's number for it. The mapping between them is the document's,
/// which is what keeps a venue unable to name a `Channel ID` — the constraint
/// the whole adapter boundary is built on.
///
/// # Checked here because it becomes a path component later
///
/// The era store already refuses a feed name that is not one lowercase path
/// component, and for the same reason: a name with a slash in it writes
/// somewhere nobody configured. A shard name reaches a path in two places, so
/// it is checked once, at load, in the one place the value enters the process —
/// rather than at each use, where the third use is the one that forgets.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ShardName(String);

impl ShardName {
    /// The longest name a shard may have, in bytes.
    ///
    /// The era store's own bound. A longer one is refused rather than truncated:
    /// two shards whose names differ past the cut would share an era file.
    const MAX: usize = 64;

    /// A shard name, or `None` for one that cannot be a path component.
    ///
    /// `None` is a startup error for the caller to report against its own
    /// configuration key — the same shape as `SourceId::new`, and for the same
    /// reason: a publisher with a name it cannot write must not start, and must
    /// not discover it later when the first era file is written.
    #[must_use]
    pub fn new(value: &str) -> Option<Self> {
        let safe = !value.is_empty()
            && value.len() <= Self::MAX
            && value
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
        safe.then(|| Self(value.to_owned()))
    }

    /// The default shard, for a document that names none.
    ///
    /// The token is `dz-adapter-core`'s so that the boundary and the
    /// configuration cannot spell it differently — two spellings of one shard
    /// are two era files and two published sets, for one channel.
    #[must_use]
    pub fn default_shard() -> Self {
        Self(dz_adapter_core::DEFAULT_SHARD.to_owned())
    }

    /// Whether this is the default, which a block may not spell explicitly.
    #[must_use]
    pub fn is_default(&self) -> bool {
        self.0 == dz_adapter_core::DEFAULT_SHARD
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// This shard as the era store keys its files on.
    ///
    /// **The one place the mapping is made, and it exists because the obvious
    /// version is wrong.** A document that names no shard resolves to the
    /// default token, so a caller reaching for `Shard::named(shard.as_str())` —
    /// the natural thing to write — renames every existing deployment's era
    /// file. A renamed file reads as *no file*, which resolves to the first
    /// era: a publisher on era 7 restarts on era 1 and announces nothing.
    ///
    /// The default shard therefore keeps `<spec>.era`, and it is this method's
    /// job to know that rather than each call site's.
    #[must_use]
    pub fn era_shard(&self) -> dz_publisher_egress::Shard<'_> {
        // Delegated, not reimplemented. `Shard::resolve` is the mapping and it
        // takes the token as an argument because `dz-publisher-egress` does not
        // depend on the boundary crate that owns the constant — so the decision
        // lives once, in the crate that owns `Shard`, and this method's job is
        // to supply the token from the one place it is spelled.
        dz_publisher_egress::Shard::resolve(&self.0, dz_adapter_core::DEFAULT_SHARD)
    }
}

impl std::fmt::Display for ShardName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// One feed's configuration, checked.
#[derive(Debug, Clone)]
pub struct Feed {
    pub spec: FeedSpec,
    /// The shard this block carries. A document naming none resolves every
    /// block to [`ShardName::default_shard`].
    pub shard: ShardName,
    pub channel_id: u8,
    pub source_id: SourceId,
    pub group: Ipv4Addr,
    pub mktdata_port: u16,
    pub refdata_port: u16,
    pub snapshot_port: Option<u16>,
    /// One full pass of the snapshot rotation; `None` for recovery snapshots
    /// only. See [`FeedSection::snapshot_cycle`].
    pub snapshot_cycle: Option<Duration>,
    /// Snapshot datagrams per second; `None` for the default,
    /// [`DEFAULT_SNAPSHOT_RATE`](crate::pacing::DEFAULT_SNAPSHOT_RATE). Never
    /// stated on a feed with no snapshot port role. See
    /// [`FeedSection::snapshot_rate`].
    pub snapshot_rate: Option<NonZeroU32>,
    /// The `SO_SNDBUF` request for every socket of this block; `None` for the
    /// kernel default. Never above
    /// [`MAX_SEND_BUFFER_BYTES`](dz_publisher_egress::MAX_SEND_BUFFER_BYTES).
    /// See [`FeedSection::send_buffer_bytes`].
    pub send_buffer_bytes: Option<NonZeroU32>,
    pub heartbeat_interval: Duration,
    /// The publisher-wide value, which every feed carries identically: it paces
    /// one reference-data registry. Either the one an enabled `[[feed]]` block
    /// stated, or the default — see [`one_stated`].
    pub definition_cycle: Duration,
    pub manifest_cadence: Duration,
    /// The publisher-wide value, as [`definition_cycle`](Self::definition_cycle)
    /// is: there is one guard, and the silence it measures is the publisher's.
    pub idle_guard: Duration,
}

/// `[refdata]`, checked.
#[derive(Debug, Clone)]
pub struct Refdata {
    pub state_dir: PathBuf,
    pub forget_delisted_after: Option<Duration>,
    pub id_allocation: IdAllocation,
    pub identity: Identity,
    pub venue_keys: VenueKeys,
    pub selection: SelectionPolicy,
}

/// The whole document, checked, with every section handed to its owner's
/// constructor.
///
/// Separate from [`Document`] for the reason [`dz_ingress_core::Policy`] is
/// separate from [`IngressConfig`]: what runs takes what has been checked, not
/// what was written, so there is no case in the running publisher for a
/// `Source ID` of zero or a backoff pair the wrong way round.
#[derive(Debug)]
pub struct Config {
    pub venue: String,
    pub egress: EgressPolicy,
    /// `[egress] snapshot_budget`, defaulted. See
    /// [`EgressSection::snapshot_budget`].
    pub snapshot_budget: NonZeroU64,
    pub feeds: Vec<Feed>,
    pub refdata: Refdata,
    pub metrics: MetricsSection,
    /// The document-level `[ingress] kind`, for a publisher with one source.
    ///
    /// `None` when the document names its transports per `[[source]]` instead,
    /// which is the case [`Config::sources`] is non-empty for. The two are
    /// mutually exclusive by construction: naming a transport in both places is
    /// refused at load.
    pub ingress_kind: Option<Kind>,
    /// `[ingress]`'s connection policy, for a document with no `[[source]]`
    /// block, whose one implicit input runs it.
    ///
    /// `None` when the document has blocks. Every input then runs its own
    /// block's policy, since [`check_sources`](crate::check_sources) refuses
    /// an input no block names, so `[ingress]` is validated only as merged
    /// into each block. A pair that only the blocks complete, such as
    /// `reconnect_backoff_initial = "40s"` in `[ingress]` with every block
    /// stating `reconnect_backoff_max = "60s"`, is accepted.
    pub ingress: Option<Policy>,
    /// `[ingress] decode_threads`: the threaded input model's worker count,
    /// when the document states one. See
    /// [`IngressConfig::decode_threads`](dz_ingress_core::IngressConfig::decode_threads).
    pub decode_threads: Option<std::num::NonZeroUsize>,
    /// Every enabled `[[source]]`, resolved. Empty means one source, named by
    /// the transport the venue builds — see [`SourceSection`].
    pub sources: Vec<Source>,
    /// Each enabled `[[source]]` block's connection policy, in block order:
    /// its own keys laid over `[ingress]`'s, validated. Read it through
    /// [`policy_for`](Self::policy_for).
    pub connection_policies: Vec<(ConnectionId, Policy)>,
    pub adapter: AdapterConfig,
}

impl Document {
    /// Parse a document from TOML text.
    ///
    /// Text and not a path, so that every property of the document is testable
    /// without a filesystem. [`Config::load`] is the one function here that
    /// reads a file.
    ///
    /// # Errors
    ///
    /// [`StartupError::Document`] for anything that does not parse, **including
    /// a key nobody reads**.
    pub fn parse(text: &str) -> Result<Self, StartupError> {
        Ok(toml::from_str(text)?)
    }

    /// Check every section, through the constructor of whichever crate owns it.
    ///
    /// # Errors
    ///
    /// Every [`StartupError`] that is not about reading a file or opening a
    /// socket.
    pub fn resolve(self) -> Result<Config, StartupError> {
        let egress = self.egress.resolve()?;
        let snapshot_budget = match self.egress.snapshot_budget {
            None => crate::budget::DEFAULT_SNAPSHOT_BUDGET,
            Some(budget) => NonZeroU64::new(budget).ok_or(StartupError::ZeroSnapshotBudget)?,
        };

        // The feeds first and the adapter last, because the order decides which
        // failure an operator sees and a wrong `Channel ID` is worth hearing
        // about before a misspelled adapter: the second is a typo in one line
        // and the first is a conversation with subscribers.
        // **Two keys are per-feed in the document and not per-feed in the
        // publisher, so a document that states two answers is refused rather
        // than silently given the first feed's.**
        //
        // `definition_cycle` paces one registry, and one registry is deliberate:
        // `Instrument ID` identity is the one thing there can only be one of,
        // so every feed publishes the same set from the same table and a second
        // cadence over it would emit the same definition at two rates. See
        // `Publisher::new`.
        //
        // `idle_guard` is one guard because the silence it measures is the
        // publisher's — upstream delivering and nothing reaching any wire. The
        // shipped publisher that once had one guard per feed now has exactly one
        // venue-wide guard, with a fallback to its first feed's key; the
        // fallback is the part that is a trap, and this is where it is refused
        // instead.
        //
        // **Only two stated values are a disagreement**, which is why both keys
        // are `Option` in the section and defaulted once here: a document
        // stating `idle_guard` on its depth feed and omitting it on its
        // top-of-book feed states one answer, and refusing it for a conflict
        // with a default the operator never typed is a refusal to start over a
        // key the file does not contain.
        let enabled: Vec<FeedSection> =
            self.feeds.into_iter().filter(|feed| feed.enabled).collect();
        let definition_cycle = one_stated(
            "[[feed]] definition_cycle",
            enabled.iter().map(|feed| feed.definition_cycle),
            default_definition_cycle(),
        )?;
        let idle_guard = one_stated(
            "[[feed]] idle_guard",
            enabled.iter().map(|feed| feed.idle_guard),
            default_idle_guard(),
        )?;

        let mut feeds: Vec<Feed> = Vec::new();
        // Keyed on the pair. Two blocks of one specification are ordinary now —
        // on different shards — and it is the shard that carries the meaning.
        let mut seen: BTreeMap<(&'static str, String), ()> = BTreeMap::new();
        for section in enabled {
            let feed = section.resolve(definition_cycle, idle_guard)?;
            if seen
                .insert((feed.spec.as_str(), feed.shard.as_str().to_owned()), ())
                .is_some()
            {
                return Err(StartupError::DuplicateFeedShard {
                    spec: feed.spec.as_str().to_owned(),
                    shard: feed.shard.as_str().to_owned(),
                });
            }
            // Order-intent has one `Source ID` per venue, so one shard per
            // process. Checked before the `Source ID` and `Channel ID` rules,
            // which a second order-intent shard also breaks under one
            // `Source ID`, because this refusal says what to do instead.
            if feed.spec == FeedSpec::OrderIntent {
                if let Some(first) = feeds
                    .iter()
                    .find(|earlier| earlier.spec == FeedSpec::OrderIntent)
                {
                    return Err(StartupError::OrderIntentOnTwoShards {
                        first_shard: first.shard.as_str().to_owned(),
                        second_shard: feed.shard.as_str().to_owned(),
                    });
                }
            }
            // A shard publishes one matching engine, so every block of it
            // states one `Source ID`. Checked before the `Channel ID` claim, so
            // a block with a wrong `source_id` is told about that and not
            // about a channel conflict the wrong value caused.
            if let Some(first) = feeds.iter().find(|earlier| earlier.shard == feed.shard) {
                if first.source_id != feed.source_id {
                    return Err(StartupError::ShardSourceIdsDisagree {
                        shard: feed.shard.as_str().to_owned(),
                        first_spec: first.spec.as_str().to_owned(),
                        second_spec: feed.spec.as_str().to_owned(),
                        one: first.source_id.get(),
                        another: feed.source_id.get(),
                    });
                }
            }
            // Against every earlier block on this ID, not the first: the rule
            // is pairwise, and with a third specification a block could pass
            // the first comparison and fail the second.
            let claims: Vec<ChannelClaim<'_>> = feeds.iter().map(ChannelClaim::of).collect();
            check_channel_claim(&claims, &ChannelClaim::of(&feed))?;
            feeds.push(feed);
        }
        if feeds.is_empty() {
            return Err(StartupError::NoEnabledFeed);
        }
        check_shards_carry_the_same_specifications(&feeds)?;

        if let Some(horizon) = self.refdata.forget_delisted_after {
            if horizon.as_secs() == 0 {
                return Err(StartupError::DurationUnderASecond {
                    key: "[refdata] forget_delisted_after",
                });
            }
            if matches!(
                self.refdata.id_allocation,
                IdAllocationKey::Derived | IdAllocationKey::DerivedKey
            ) {
                return Err(StartupError::ForgettingUnderDerivedIds);
            }
            if self.refdata.id_allocation == IdAllocationKey::Stated {
                return Err(StartupError::ForgettingUnderStatedIds);
            }
        }

        if self.refdata.venue_keys == VenueKeysKey::Stated
            && self.refdata.identity == IdentityKey::Symbol
        {
            return Err(StartupError::VenueKeysWithoutVenueKey);
        }
        if self.refdata.id_allocation == IdAllocationKey::DerivedKey
            && self.refdata.identity == IdentityKey::Symbol
        {
            return Err(StartupError::DerivedKeyWithoutVenueKey);
        }
        if self.refdata.id_allocation == IdAllocationKey::Stated
            && self.refdata.identity == IdentityKey::Symbol
        {
            return Err(StartupError::StatedWithoutVenueKey);
        }
        if self.refdata.id_allocation == IdAllocationKey::Derived
            && self.refdata.venue_keys == VenueKeysKey::Stated
        {
            return Err(StartupError::DerivedWithStatedVenueKeys);
        }

        let selection = SelectionPolicy::new(
            self.refdata.selection.bootstrap_top_n,
            self.refdata.selection.max_published,
            self.refdata.selection.warn_published_above,
        )?;

        // **The transport is named once**, either at `[ingress]` for a publisher
        // with one source or once per `[[source]]`, and never in both places. A
        // key that is read only when another is absent is a key an operator
        // cannot reason about from the file in front of them.
        let decode_threads = self.ingress.decode_threads;
        let (ingress_kind, ingress) = if self.sources.is_empty() {
            let (kind, policy) = self.ingress.resolve()?;
            (Some(kind), Some(policy))
        } else {
            if let Some(document) = self.ingress.kind.clone() {
                return Err(StartupError::Ingress {
                    source: dz_ingress_core::ConfigError::KindNamedTwice {
                        document,
                        sources: self.sources.len(),
                    },
                });
            }
            // Not validated alone: no input runs `[ingress]`'s policy unmerged
            // once blocks exist. Each block's merge is validated below.
            (None, None)
        };

        let (sources, connection_policies) = resolve_sources(self.sources, &self.ingress)?;

        if feeds.iter().any(|feed| feed.spec == FeedSpec::PerpStats) {
            check_perp_stats_polls(ingress_kind, &self.adapter.upstream, &sources)?;
        }

        check_credentials(&self.adapter.credentials)?;
        for source in &sources {
            check_credentials(&source.credentials)?;
        }

        // Checked at load rather than where the socket is opened: a section
        // switched on and left incomplete is an operator who believes copies
        // are being archived, and there is no reason to open a multicast socket
        // before saying so.
        if self.adapter.tee.enabled && self.adapter.tee.path.is_none() {
            return Err(StartupError::TeeWithoutPath);
        }

        Ok(Config {
            venue: self.venue,
            egress,
            snapshot_budget,
            feeds,
            refdata: Refdata {
                state_dir: self.refdata.state_dir,
                forget_delisted_after: self.refdata.forget_delisted_after,
                id_allocation: self.refdata.id_allocation.into(),
                identity: self.refdata.identity.into(),
                venue_keys: self.refdata.venue_keys.into(),
                selection,
            },
            metrics: self.metrics,
            ingress_kind,
            ingress,
            decode_threads,
            sources,
            connection_policies,
            adapter: self.adapter,
        })
    }
}

impl Config {
    /// The connection policy the driver for `connection` runs.
    ///
    /// That block's own, when a `[[source]]` block names it. In a document
    /// with no blocks, `[ingress]`'s, which the one implicit input runs under
    /// whatever name the venue gave it. `None` for a name no block carries in
    /// a document with blocks, which [`check_sources`](crate::check_sources)
    /// refuses before any driver starts.
    #[must_use]
    pub fn policy_for(&self, connection: ConnectionId) -> Option<Policy> {
        self.connection_policies
            .iter()
            .find(|(named, _)| *named == connection)
            .map(|(_, policy)| *policy)
            .or(self.ingress)
    }

    /// The startup lines for a reconnect delay with its jitter turned off,
    /// one per policy whose pair is equal. See
    /// [`BackoffPolicy::lockstep_line`](dz_ingress_core::BackoffPolicy::lockstep_line).
    ///
    /// `[ingress]`'s alone for a document with no `[[source]]` block. With
    /// blocks, one per block whose own pair is equal, named, because the pair
    /// in force may have been written in the block or inherited.
    #[must_use]
    pub fn lockstep_lines(&self) -> Vec<String> {
        if let Some(ingress) = self.ingress {
            return ingress.backoff.lockstep_line().into_iter().collect();
        }
        self.connection_policies
            .iter()
            .filter_map(|(connection, policy)| {
                policy
                    .backoff
                    .lockstep_line()
                    .map(|line| format!("`[[source]]` block `{connection}`: {line}"))
            })
            .collect()
    }

    /// Read and check a document from a file.
    ///
    /// # Errors
    ///
    /// [`StartupError::Read`], then everything [`Document::parse`] and
    /// [`Document::resolve`] can return.
    pub fn load(path: impl Into<PathBuf>) -> Result<Self, StartupError> {
        let path = path.into();
        let text = std::fs::read_to_string(&path).map_err(|source| StartupError::Read {
            path: path.clone(),
            source,
        })?;
        Document::parse(&text)?.resolve()
    }

    /// Every channel this publisher sends on, one per enabled block in the
    /// document's order, so the sequence, heartbeat, last-published and
    /// manifest gauges exist from startup rather than appearing once something
    /// has already gone wrong.
    ///
    /// The feed is the specification's token, the codec's `Feed::NAME`, and it
    /// is what tells a shard's two feeds apart when they share a `Channel ID`.
    /// The `Source ID` is the block's shard's, and it is what tells two engines
    /// apart when they share one. Not deduplicated: each entry is a channel
    /// this process sends on.
    ///
    /// The one list of them. The composed send paths are grouped by shard, and
    /// a second list read off them would be in a different order; nothing
    /// needs one.
    #[must_use]
    pub fn channels(&self) -> Vec<ChannelLabels<'_>> {
        self.feeds
            .iter()
            .map(|feed| ChannelLabels {
                source_id: feed.source_id.get(),
                feed: feed.spec.as_str(),
                channel_id: feed.channel_id,
                shard: feed.shard.as_str(),
            })
            .collect()
    }

    /// Every enabled feed's specification, in the document's own order.
    ///
    /// Handed to a venue's constructor through
    /// [`AdapterContext::feeds`](crate::AdapterContext::feeds), which is where
    /// the reason it exists is written down.
    #[must_use]
    pub fn feed_specs(&self) -> Vec<FeedSpec> {
        // Distinct, because the question it answers is *which feeds does this
        // publisher emit* and an adapter handed one specification once per
        // shard is being told something about the deployment rather than about
        // the feeds. Document order, so the answer is stable and readable.
        let mut specs: Vec<FeedSpec> = Vec::new();
        for feed in &self.feeds {
            if !specs.contains(&feed.spec) {
                specs.push(feed.spec);
            }
        }
        specs
    }

    /// Every distinct `Source ID` the enabled blocks state, in document order.
    ///
    /// One for a document whose shards publish one matching engine, which is
    /// every document a one-engine process states. More than one changes how
    /// the metrics label `source_id`; see
    /// [`PublisherMetricsConfig::source_ids`](dz_publisher_metrics::PublisherMetricsConfig::source_ids).
    #[must_use]
    pub fn source_ids(&self) -> Vec<SourceId> {
        let mut ids: Vec<SourceId> = Vec::new();
        for feed in &self.feeds {
            if !ids.contains(&feed.source_id) {
                ids.push(feed.source_id);
            }
        }
        ids
    }

    /// The distinct shards this publisher carries, in the document's own order.
    ///
    /// One entry however many specifications carry it: a shard is a partition of
    /// the instrument set, and a block of each specification for one shard is
    /// two channel instances of one partition. It is the unit the reference-data
    /// registry publishes a set for.
    #[must_use]
    pub fn shards(&self) -> Vec<ShardName> {
        let mut shards: Vec<ShardName> = Vec::new();
        for feed in &self.feeds {
            if !shards.contains(&feed.shard) {
                shards.push(feed.shard.clone());
            }
        }
        shards
    }

    /// Exactly the port roles this publisher operates, across every enabled
    /// feed.
    #[must_use]
    pub fn port_roles(&self) -> Vec<PortRole> {
        let mut roles = Vec::new();
        for feed in &self.feeds {
            for role in feed.spec.port_roles() {
                if !roles.contains(role) {
                    roles.push(*role);
                }
            }
        }
        roles
    }
}

impl EgressSection {
    fn resolve(&self) -> Result<EgressPolicy, StartupError> {
        let expected_prefix = match &self.expected_prefix {
            None => None,
            Some(text) => {
                Some(Ipv4Prefix::parse(text).map_err(|source| StartupError::BadPrefix { source })?)
            }
        };
        let pin = match &self.pin {
            None => None,
            Some(text) => Some(text.parse().map_err(|_| StartupError::NotAnAddress {
                key: "[egress] pin",
                value: text.clone(),
            })?),
        };
        // Refused here rather than by serde, and the difference is the error an
        // operator reads. A required *field* on an optional section makes the
        // section required too, and this repository has already met what that
        // costs: `[ingress]` required failed at parse with the serde message
        // "missing field `ingress`" at line 1, column 1 — an error pointing at
        // the whole file rather than at the section nobody wrote. One refusal
        // covers both shapes of the same mistake: no `[egress]` at all, and an
        // `[egress]` that states everything except this.
        let ttl = self.ttl.ok_or(StartupError::TtlUnstated)?;
        // Zero is not a smaller hop count, it is no hop at all — and it is the
        // value the refusal above invites, since that message teaches the key
        // is a hop count and names 1 as the attached segment. The refusal is
        // stated here, with its own message, and the `NonZeroU8` is what the
        // policy carries from here on: see `EgressPolicy::ttl`.
        let ttl = NonZeroU8::new(ttl).ok_or(StartupError::TtlZero)?;
        Ok(EgressPolicy {
            pin,
            expected_prefix,
            ttl,
        })
    }
}

/// The one value an enabled `[[feed]]` block set states for a key the publisher
/// holds once, or the default if none of them states one.
///
/// # Absent is absent, and that is the whole point of the function
///
/// Both callers' keys used to be serde-defaulted, so every block carried a
/// value whether or not it stated one — and the disagreement check then read a
/// document that set `idle_guard = "300s"` on its depth feed and omitted it on
/// its top-of-book feed as a conflict between 300s and a 60s default the
/// operator never typed. A publisher that started yesterday would refuse to
/// start today, naming two values, one of which is not in the file.
///
/// So the sections carry `Option`, only two stated values are a disagreement,
/// and the default is applied once — here, after the check, so that a single
/// stated value governs every feed rather than only the block it appears in.
///
/// The zero check is here too, for the same reason it is a refusal at all: zero
/// is what an unset key reads as in a document that spells its durations as
/// bare numbers, and a cadence of zero is not a slower cadence.
///
/// # Errors
///
/// [`StartupError::ZeroDuration`] for a stated zero, and
/// [`StartupError::FeedsDisagree`] naming both values when two blocks state
/// different ones.
fn one_stated(
    key: &'static str,
    stated: impl Iterator<Item = Option<Duration>>,
    default: Duration,
) -> Result<Duration, StartupError> {
    let mut settled: Option<Duration> = None;
    for value in stated.flatten() {
        if value.is_zero() {
            return Err(StartupError::ZeroDuration { key });
        }
        match settled {
            None => settled = Some(value),
            // Named in the document's own order, so the two values in the
            // message are the first and the one that disagreed with it.
            Some(one) if one != value => {
                return Err(StartupError::FeedsDisagree {
                    key,
                    one,
                    another: value,
                })
            }
            Some(_) => {}
        }
    }
    Ok(settled.unwrap_or(default))
}

impl FeedSection {
    /// Check one block, with the two publisher-wide cadences already settled.
    ///
    /// They are arguments rather than fields of the block because they are not
    /// per-feed values: see [`one_stated`]. Every resolved [`Feed`] carries the
    /// same pair by construction.
    fn resolve(
        self,
        definition_cycle: Duration,
        idle_guard: Duration,
    ) -> Result<Feed, StartupError> {
        // Mapped rather than converted with `?`: the variant keeps its two
        // fields and its own message, so nothing matching on it or reading it
        // can tell that the token set moved crates.
        let spec =
            FeedSpec::resolve(&self.spec).map_err(|refused| StartupError::UnsupportedFeedSpec {
                spec: refused.spec,
                supported: refused.supported,
            })?;
        // Before anything that could fail on a different key, because a
        // document with a bad shard name and a bad port should be told about
        // the shard: it is the one that decides where files are written.
        let shard = match &self.shard {
            None => ShardName::default_shard(),
            Some(stated) => {
                let named =
                    ShardName::new(stated).ok_or_else(|| StartupError::UnsafeShardName {
                        spec: self.spec.clone(),
                        shard: stated.clone(),
                    })?;
                if named.is_default() {
                    return Err(StartupError::ReservedShardName {
                        spec: self.spec.clone(),
                        shard: stated.clone(),
                    });
                }
                named
            }
        };
        // Order-intent fixes its `Channel ID` at 0 in this version. Checked
        // here, once the shard the refusal names is known, and for that one
        // specification only: every other feed's ID is the document's.
        if spec == FeedSpec::OrderIntent && self.channel_id != 0 {
            return Err(StartupError::OrderIntentChannelNotZero {
                shard: shard.as_str().to_owned(),
                channel_id: self.channel_id,
            });
        }
        let source_id = SourceId::new(self.source_id).ok_or(StartupError::BadSourceId {
            source_id: self.source_id,
        })?;
        let group: Ipv4Addr =
            self.multicast_group
                .parse()
                .map_err(|_| StartupError::NotAnAddress {
                    key: "[[feed]] multicast_group",
                    value: self.multicast_group.clone(),
                })?;
        if !group.is_multicast() {
            return Err(StartupError::NotMulticast { group });
        }

        for (key, port) in [
            ("mktdata_port", self.mktdata_port),
            ("refdata_port", self.refdata_port),
        ] {
            if port == 0 {
                return Err(StartupError::ZeroPort { key });
            }
        }
        if self.snapshot_port == Some(0) {
            return Err(StartupError::ZeroPort {
                key: "snapshot_port",
            });
        }
        match (spec.has_snapshot_port(), self.snapshot_port) {
            (true, None) => {
                return Err(StartupError::SnapshotPortRequired {
                    spec: spec.as_str(),
                })
            }
            (false, Some(port)) => {
                return Err(StartupError::SnapshotPortNotCarried {
                    spec: spec.as_str(),
                    port,
                })
            }
            _ => {}
        }
        if self.mktdata_port == self.refdata_port {
            return Err(StartupError::PortsCollide {
                left: "mktdata_port",
                right: "refdata_port",
                port: self.mktdata_port,
            });
        }
        if let Some(snapshot) = self.snapshot_port {
            for (key, port) in [
                ("mktdata_port", self.mktdata_port),
                ("refdata_port", self.refdata_port),
            ] {
                if snapshot == port {
                    return Err(StartupError::PortsCollide {
                        left: key,
                        right: "snapshot_port",
                        port,
                    });
                }
            }
        }

        // A cadence for a port role this feed does not carry is a key nobody
        // reads, which is the failure the whole document is checked against.
        if self.snapshot_cycle.is_some() && self.snapshot_port.is_none() {
            return Err(StartupError::SnapshotCycleWithoutPort {
                spec: spec.as_str(),
            });
        }
        // The same rule for the rate, and zero after it: a rate of zero is not
        // a slow snapshot, it is none, and a channel whose snapshots never
        // leave holds its rotation on one instrument forever.
        let snapshot_rate = match self.snapshot_rate {
            None => None,
            Some(_) if self.snapshot_port.is_none() => {
                return Err(StartupError::SnapshotRateWithoutPort {
                    spec: spec.as_str(),
                })
            }
            Some(rate) => Some(NonZeroU32::new(rate).ok_or(StartupError::ZeroSnapshotRate)?),
        };
        // Zero first, with its own message: it is not a large request, and
        // naming the bound would send an operator the wrong way.
        let send_buffer_bytes = match self.send_buffer_bytes {
            None => None,
            Some(0) => return Err(StartupError::ZeroSendBuffer),
            Some(bytes) => Some(
                u32::try_from(bytes)
                    .ok()
                    .filter(|bytes| *bytes <= MAX_SEND_BUFFER_BYTES)
                    .and_then(NonZeroU32::new)
                    .ok_or(StartupError::SendBufferTooLarge {
                        bytes,
                        max: MAX_SEND_BUFFER_BYTES,
                    })?,
            ),
        };

        // `definition_cycle` and `idle_guard` are not here: they are checked
        // once, across every enabled block, by `one_stated`.
        for (key, value) in [
            ("[[feed]] heartbeat_interval", self.heartbeat_interval),
            ("[[feed]] manifest_cadence", self.manifest_cadence),
        ]
        .into_iter()
        .chain(
            self.snapshot_cycle
                .map(|cycle| ("[[feed]] snapshot_cycle", cycle)),
        ) {
            if value.is_zero() {
                return Err(StartupError::ZeroDuration { key });
            }
        }

        Ok(Feed {
            spec,
            shard,
            channel_id: self.channel_id,
            source_id,
            group,
            mktdata_port: self.mktdata_port,
            refdata_port: self.refdata_port,
            snapshot_port: self.snapshot_port,
            snapshot_cycle: self.snapshot_cycle,
            snapshot_rate,
            send_buffer_bytes,
            heartbeat_interval: self.heartbeat_interval,
            definition_cycle,
            manifest_cadence: self.manifest_cadence,
            idle_guard,
        })
    }
}

/// What the `Channel ID` and port rules read of one block: its
/// specification's token, its shard, its `Source ID`, its `Channel ID`, its
/// group and its three destination ports by key.
///
/// The specification is a token and not a [`FeedSpec`] so the rule can be
/// tested on a specification this build has no codec for. With two
/// specifications no document separates checking every earlier block from
/// checking the first; with a third one does.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ChannelClaim<'a> {
    pub(crate) spec: &'a str,
    pub(crate) shard: &'a str,
    pub(crate) source_id: u16,
    pub(crate) channel_id: u8,
    pub(crate) group: Ipv4Addr,
    pub(crate) ports: [(&'static str, Option<u16>); 3],
}

impl<'a> ChannelClaim<'a> {
    fn of(feed: &'a Feed) -> Self {
        Self {
            spec: feed.spec.as_str(),
            shard: feed.shard.as_str(),
            source_id: feed.source_id.get(),
            channel_id: feed.channel_id,
            group: feed.group,
            ports: [
                ("mktdata_port", Some(feed.mktdata_port)),
                ("refdata_port", Some(feed.refdata_port)),
                ("snapshot_port", feed.snapshot_port),
            ],
        }
    }
}

/// Two blocks may share a `Channel ID` as one shard's two feeds, or as two
/// matching engines' channels on distinct ports.
///
/// Checked against every earlier block on the ID, in this order for each:
///
/// 1. one `Source ID` and one specification: [`StartupError::DuplicateChannelId`],
///    two blocks writing one feed's channel;
/// 2. one `Source ID` and two shards: [`StartupError::ChannelIdOnTwoShards`],
///    one ID naming two instrument sets of one engine;
/// 3. a destination port in common, whatever the shard or `Source ID`:
///    [`StartupError::ChannelInstancePortShared`], one channel instance
///    carrying two `Sequence Number` series.
///
/// Then against every earlier block on the group, whatever its `Channel ID`:
///
/// 4. another `Source ID` and a destination port in common:
///    [`StartupError::SourceIdsShareAPort`], two matching engines in what one
///    recorder feed archives and one parser reads.
///
/// Rules 1 to 3 go first, so a port shared on one `Channel ID` is named as
/// the one channel instance it is, which is the worse of the two failures.
///
/// Anything else is a shard's two feeds on one ID, which the specification
/// allows (one ID names one instrument set, carried by both), or two engines
/// on one ID with ports of their own. The second is safe on the wire because
/// a channel instance is keyed `(source IP address, Channel ID, destination
/// port)`, which rule 3 keeps apart, and because one registry mints one
/// `Instrument ID` space for the process, so no two instruments on the ID
/// share one. The metric series that would collide carry `source_id` per
/// series in a process with several; within one `Source ID` they cannot tell
/// two series apart, which is why rules 1 and 2 hold there.
pub(crate) fn check_channel_claim(
    earlier: &[ChannelClaim<'_>],
    claim: &ChannelClaim<'_>,
) -> Result<(), StartupError> {
    for first in earlier
        .iter()
        .filter(|first| first.channel_id == claim.channel_id)
    {
        let one_source_id = first.source_id == claim.source_id;
        if one_source_id && first.spec == claim.spec {
            return Err(StartupError::DuplicateChannelId {
                channel_id: claim.channel_id,
                source_id: claim.source_id,
                first_spec: first.spec.to_owned(),
                first_shard: first.shard.to_owned(),
                second_spec: claim.spec.to_owned(),
                second_shard: claim.shard.to_owned(),
            });
        }
        if one_source_id && first.shard != claim.shard {
            return Err(StartupError::ChannelIdOnTwoShards {
                channel_id: claim.channel_id,
                source_id: claim.source_id,
                first_spec: first.spec.to_owned(),
                first_shard: first.shard.to_owned(),
                second_spec: claim.spec.to_owned(),
                second_shard: claim.shard.to_owned(),
            });
        }
        if let Some((port, first_key, second_key)) = shared_port(first, claim) {
            return Err(StartupError::ChannelInstancePortShared {
                channel_id: claim.channel_id,
                port,
                first_spec: first.spec.to_owned(),
                first_shard: first.shard.into(),
                first_key,
                second_spec: claim.spec.to_owned(),
                second_shard: claim.shard.into(),
                second_key,
            });
        }
    }
    for first in earlier
        .iter()
        .filter(|first| first.group == claim.group && first.source_id != claim.source_id)
    {
        if let Some((port, _, _)) = shared_port(first, claim) {
            return Err(StartupError::SourceIdsShareAPort {
                group: claim.group,
                port,
                first_spec: first.spec.to_owned(),
                first_shard: first.shard.to_owned(),
                one: first.source_id,
                second_spec: claim.spec.to_owned(),
                second_shard: claim.shard.to_owned(),
                another: claim.source_id,
            });
        }
    }
    Ok(())
}

/// The first destination port two blocks have in common, with the key each
/// states it under.
fn shared_port(
    first: &ChannelClaim<'_>,
    claim: &ChannelClaim<'_>,
) -> Option<(u16, &'static str, &'static str)> {
    for (first_key, first_port) in first.ports {
        let Some(port) = first_port else { continue };
        for (second_key, second_port) in claim.ports {
            if second_port == Some(port) {
                return Some((port, first_key, second_key));
            }
        }
    }
    None
}

/// Every shard carries the same specifications, or the publisher refuses.
///
/// **This is what makes [`ListingSink::list_on`] total.** A venue admits an
/// instrument to a shard; if that shard has no block for a specification another
/// shard has, the instrument's messages for that specification reach no wire and
/// are counted only as unroutable. The venue did exactly what the interface
/// asked, the configuration is the thing that is wrong, and nothing at run time
/// can tell that apart from an instrument that simply never traded.
///
/// So it is a startup refusal, and it names the shard and the specification it
/// has no block for — the two things an operator has to edit.
///
/// The same pass refuses a shard that names both depth feeds; see
/// [`StartupError::TwoDepthFeedsOnOneShard`].
///
/// [`ListingSink::list_on`]: dz_adapter_core::ListingSink::list_on
fn check_shards_carry_the_same_specifications(feeds: &[Feed]) -> Result<(), StartupError> {
    let mut by_shard: BTreeMap<&str, Vec<FeedSpec>> = BTreeMap::new();
    for feed in feeds {
        by_shard
            .entry(feed.shard.as_str())
            .or_default()
            .push(feed.spec);
    }
    // One depth feed per shard, checked first so a shard naming both is told
    // so by name rather than as a shard missing what another has.
    for (shard, specs) in &by_shard {
        let mut depth = specs.iter().filter(|spec| spec.has_snapshot_port());
        if let (Some(first), Some(second)) = (depth.next(), depth.next()) {
            return Err(StartupError::TwoDepthFeedsOnOneShard {
                shard: (*shard).to_owned(),
                first: first.as_str(),
                second: second.as_str(),
            });
        }
        // Perp-stats alone, since its admission is perpetuals only and a
        // shard's admission reaches every feed of it.
        if specs.contains(&FeedSpec::PerpStats) {
            if let Some(other) = specs.iter().find(|spec| **spec != FeedSpec::PerpStats) {
                return Err(StartupError::PerpStatsNotAlone {
                    shard: (*shard).to_owned(),
                    other: other.as_str(),
                });
            }
        }
    }
    // The union, because the question is not what the first shard carries but
    // what any of them does: a specification one shard has is one every shard
    // must have, whichever shard the document happens to list first.
    let mut every: Vec<FeedSpec> = Vec::new();
    for specs in by_shard.values() {
        for spec in specs {
            if !every.contains(spec) {
                every.push(*spec);
            }
        }
    }
    for (shard, specs) in &by_shard {
        for spec in &every {
            if !specs.contains(spec) {
                return Err(StartupError::ShardSpecsDisagree {
                    shard: (*shard).to_owned(),
                    spec: spec.as_str().to_owned(),
                });
            }
        }
    }
    Ok(())
}

/// Every enabled polled input of a perp-stats process states
/// `deliver_unchanged = true`, or the publisher refuses; see
/// [`StartupError::PerpStatsPollSkipsUnchanged`].
///
/// The key is the polled transport's, and that crate parses the table. It is
/// read here off the raw table because this crate links no transport: a
/// stated `true` is the one value that passes. The table is the one
/// `dz-ingress-poll` documents for each form: `[source.upstream]` for a
/// polled `[[source]]` block, `[adapter.upstream]` for a publisher with one
/// input.
fn check_perp_stats_polls(
    ingress_kind: Option<Kind>,
    adapter_upstream: &toml::Table,
    sources: &[Source],
) -> Result<(), StartupError> {
    let every_body = |table: &toml::Table| {
        matches!(
            table.get("deliver_unchanged"),
            Some(toml::Value::Boolean(true))
        )
    };
    if ingress_kind == Some(Kind::Poll) && !every_body(adapter_upstream) {
        return Err(StartupError::PerpStatsPollSkipsUnchanged {
            table: "`[adapter.upstream]`".to_owned(),
        });
    }
    if let Some(source) = sources
        .iter()
        .find(|source| source.kind == Kind::Poll && !every_body(&source.upstream))
    {
        return Err(StartupError::PerpStatsPollSkipsUnchanged {
            table: format!(
                "`[source.upstream]` of the `[[source]]` named `{}`",
                source.connection.as_str()
            ),
        });
    }
    Ok(())
}

/// Resolve `[[source]]`, and refuse every document that names alternatives
/// without saying which one publishes.
///
/// # The one rule that has to be a startup error
///
/// **Exactly one enabled `primary`, publisher-wide.** Two primaries are two
/// publishers' worth of events on the channel instances they reach: the
/// `Sequence Number` series is per channel instance, so a subscriber's gap
/// detection reads the two interleaved as its own losses and cannot tell which.
/// None is a publisher whose data has no path to the wire, heartbeating channels
/// it never fills.
///
/// **Publisher-wide, and not per feed.** A per-feed rule would be a statement
/// about routing this runtime does not do: every source's payloads reach one
/// adapter, the adapter emits events, and no event carries the source it came
/// from — so nothing here can confine one source's data to one feed. The rule
/// as written is the one the runtime upholds, and it is checkable from the
/// document alone.
///
/// # The rule that makes the session count the operator's statement
///
/// **One driver is opened per enabled `[[source]]`**, so on a session
/// transport sessions are per source: not per `[[feed]]`, not per shard, not
/// per channel instance. A publisher carrying sixty-two channel instances of
/// one feed specification over one source opens one session, because a shard
/// is a partition of the *published set* and has nothing to do with how many
/// upstream connections exist.
///
/// That is worth stating because a venue may permit one session per credential
/// and answer a second logon by evicting the first, which makes the count a
/// thing an operator has to be able to read off the document. What this
/// function refuses is the copy-paste failure: two enabled blocks where one's
/// whole `credentials` table also appears in the other's, under the same keys
/// with the same values — save for the one pair of roles that states the second
/// session is deliberate, which the section below is about. Equal tables are that case with nothing added, and
/// `key_path` in one block beside the same `key_path` plus a `passphrase_path`
/// in the next is that case with a key added afterwards — one credential
/// either way, and the second spelling is at least as likely a copy-paste as
/// the first.
///
/// **Containment, and not any value two blocks agree on, because the keys are
/// the venue's.** `credentials` is a free table whose keys the adapter names,
/// so nothing here can tell an identity path from a trust root. A rule that
/// refused any key two blocks happened to agree on would refuse two genuinely
/// separate accounts pointing at one CA bundle, and leave the operator no way
/// to satisfy it but to duplicate the file. Containment asks the question that
/// needs no key's meaning: *did the operator change anything?* A table that
/// disagrees with another on a key they both write is one somebody edited. A
/// table lying wholly inside another is one nobody finished editing.
///
/// [`StartupError::SourceCredentialsShared`](crate::StartupError) states both
/// why and what this still cannot see.
///
/// No rule here counts a `comparison` or an `upstream-partition`: several of
/// either are fine, and one arriving beside the primary is the whole point of
/// each role. Only a `primary` is counted by the rule above, so a partitioned
/// upstream declares one `primary` and one `upstream-partition` per further
/// connection and the count reads as it does on a single-connection publisher.
///
/// # The one pair of roles that may state one credential
///
/// A partitioned upstream source is several sessions of **one** venue account,
/// so the same `key_path` in every block is the shape it arrives in — and for a
/// venue that permits several sessions per credential and hands out one
/// credential, the only shape available. So the credential rule asks
/// [`SourceRole::credential_may_be_shared_with`] about each pair before it
/// compares their tables, and a `primary` beside an `upstream-partition`, or two
/// `upstream-partition` blocks, are let through with one credential between
/// them.
///
/// **Every pair involving a `comparison` is still refused**, which is the
/// copy-paste the rule was written for: a block duplicated and left alone
/// carries the role it was copied from, so a second `comparison` on one
/// credential is refused as before, and a second `primary` is refused by the
/// count above. Reaching the exemption costs the one edit that copy-paste is
/// defined by not making — the line that says this connection carries
/// instruments no other connection carries.
///
/// What the exemption does not claim is that the venue permits it. That is not
/// in the document and the venue's own logon refusal is the authority; the
/// symptom of getting it wrong is both connections reconnecting in step, which
/// [`StartupError::SourceCredentialsShared`](crate::StartupError) describes.
/// Before this, the refusal's advice — give each block its own credential, or
/// disable one of them — was unactionable for such a venue, whose operator
/// could satisfy it only by copying one key file to as many paths as there
/// were connections.
fn resolve_sources(
    sections: Vec<SourceSection>,
    ingress: &IngressConfig,
) -> Result<(Vec<Source>, ConnectionPolicies), StartupError> {
    let mut sources: Vec<Source> = Vec::new();
    let mut policies: Vec<(ConnectionId, Policy)> = Vec::new();
    let mut seen: BTreeMap<String, ()> = BTreeMap::new();

    for section in sections {
        // Trimmed once, and then held against what was written: the name is the
        // `connection` metric label, and a name that differs from its trim
        // would be one string in the file and another in a dashboard.
        let name = section.name.trim();
        if name.is_empty() {
            return Err(StartupError::UnnamedSource);
        }
        if name != section.name {
            return Err(StartupError::SourceNameNotTrimmed {
                trimmed: name.to_owned(),
                name: section.name,
            });
        }
        // Checked across every block rather than only the enabled ones: two
        // blocks sharing a name are two descriptions of one connection, and
        // which of them is in force would depend on which was enabled today.
        if seen.insert(section.name.clone(), ()).is_some() {
            return Err(StartupError::DuplicateSourceName { name: section.name });
        }
        if !section.enabled {
            continue;
        }

        let kind =
            Kind::resolve(&section.ingress).map_err(|source| StartupError::Ingress { source })?;
        let role = match section.role.as_deref() {
            // Mapped for the reason the feed specification above is: the
            // variant keeps both fields and its own message.
            Some(token) => {
                SourceRole::resolve(token).map_err(|refused| StartupError::UnknownSourceRole {
                    token: refused.token,
                    supported: refused.supported,
                })?
            }
            None => SourceRole::default(),
        };
        // The block's own keys over `[ingress]`'s, validated as merged. Only
        // for an enabled block: a disabled one runs no driver.
        let policy = ingress
            .policy_with(&section.policy_overrides())
            .map_err(|cause| StartupError::ConnectionPolicy {
                name: section.name.clone(),
                cause,
            })?;

        // Leaked once, here, before the metric registry exists. See
        // `Source::connection` for why a label cannot be anything else.
        let connection = ConnectionId::new(Box::leak(section.name.into_boxed_str()));
        policies.push((connection, policy));
        sources.push(Source {
            connection,
            kind,
            role,
            upstream: section.upstream,
            credentials: section.credentials,
        });
    }

    if !seen.is_empty() && sources.is_empty() {
        return Err(StartupError::NoEnabledSource);
    }
    // Only when the array is in use: a document with no `[[source]]` block has
    // one implicit source and nothing to disambiguate.
    if seen.is_empty() {
        return Ok((sources, policies));
    }

    // Two enabled sources with one credential, refused naming both. See
    // `StartupError::SourceCredentialsShared` for the failure it prevents and
    // for the case it cannot see.
    //
    // Except for the one pair of roles that states the second connection is
    // deliberate: `SourceRole::credential_may_be_shared_with` is asked about
    // every pair before their tables are compared, and a `primary` beside an
    // `upstream-partition`, or two `upstream-partition` blocks, are several
    // sessions of one venue account and are let through. Every pair that
    // involves a `comparison` is compared exactly as before.
    //
    // Over the *enabled* sources only, unlike the name check: a disabled block
    // opens no session, so it cannot be one of two logons. And an empty
    // credentials table is not a shared credential — a venue that needs none
    // leaves it unwritten, and several sources doing so is not two logons with
    // one credential.
    //
    // Empty on *either* side, and not only on the later block's. Under table
    // equality the one test did for both, because an empty table equals only
    // an empty one. Containment is not symmetric that way: the empty table is
    // inside every table, so a check that skipped the earlier side would make
    // the first block that needs no credential share one with every block that
    // writes any.
    for (index, source) in sources.iter().enumerate() {
        if source.credentials.is_empty() {
            continue;
        }
        if let Some(other) = sources[..index].iter().find(|earlier| {
            !earlier.credentials.is_empty()
                && !earlier.role.credential_may_be_shared_with(source.role)
                && (credential_within(&earlier.credentials, &source.credentials)
                    || credential_within(&source.credentials, &earlier.credentials))
        }) {
            return Err(StartupError::SourceCredentialsShared {
                one: other.connection.as_str().to_owned(),
                another: source.connection.as_str().to_owned(),
            });
        }
    }

    // `is_primary` and not "whatever the published set depends on": an
    // `upstream-partition` is depended on exactly as the primary is, and it is
    // still not a primary. What this rule refuses is two upstream connections
    // each declared to carry the whole book, whose events interleave on one
    // channel instance under one `Sequence Number` series — so counting a
    // partition here would refuse the one configuration the role exists to
    // express, and would report two blocks that are not in conflict as though
    // they were.
    let primaries: Vec<&str> = sources
        .iter()
        .filter(|source| source.is_primary())
        .map(|source| source.connection.as_str())
        .collect();
    if primaries.len() != 1 {
        return Err(StartupError::SourcePrimaries {
            primaries: if primaries.is_empty() {
                "none".to_owned()
            } else {
                primaries.join(", ")
            },
        });
    }

    Ok((sources, policies))
}

/// Whether every entry of `inner` also appears in `outer`, under the same key
/// and with the same value.
///
/// Equality is this holding both ways, which is why one predicate covers the
/// exact duplicate and the block that copied it and then added a key. Values
/// are compared as [`toml::Value`]s rather than as strings, because nothing
/// here has yet established that they are strings — `check_credentials` runs
/// after this, and a table of the wrong shape must be refused by its own error
/// rather than slip through a comparison that could not see it.
///
/// Non-empty is the caller's to establish: the empty table is inside every
/// table, and it is the one table that states no credential at all.
fn credential_within(inner: &toml::Table, outer: &toml::Table) -> bool {
    inner
        .iter()
        .all(|(key, value)| outer.get(key) == Some(value))
}

/// The checkable half of *paths only, never inline secrets*.
///
/// Whether a string is a secret is not decidable, so this checks the two shapes
/// that are: a value that is not a string at all, and a string carrying a line
/// break — which is a private key or a certificate somebody pasted in, and the
/// one case worth failing a startup over.
fn check_credentials(credentials: &toml::Table) -> Result<(), StartupError> {
    for (key, value) in credentials {
        let what = match value {
            toml::Value::String(text) if text.contains('\n') || text.contains('\r') => {
                "several lines of text"
            }
            toml::Value::String(_) => continue,
            _ => "not a string",
        };
        return Err(StartupError::NotACredentialPath {
            key: key.clone(),
            what,
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{check_channel_claim, ChannelClaim};
    use crate::StartupError;

    /// One block on Channel ID 1 of the default shard, with three ports.
    fn claim(spec: &'static str, ports: [u16; 3]) -> ChannelClaim<'static> {
        ChannelClaim {
            spec,
            shard: "default",
            source_id: 7,
            channel_id: 1,
            group: std::net::Ipv4Addr::new(233, 252, 0, 1),
            ports: [
                ("mktdata_port", Some(ports[0])),
                ("refdata_port", Some(ports[1])),
                ("snapshot_port", Some(ports[2])),
            ],
        }
    }

    /// Checked in document order, as `Config::resolve` checks them.
    fn resolve(claims: &[ChannelClaim<'static>]) -> Result<(), StartupError> {
        for (index, claim) in claims.iter().enumerate() {
            check_channel_claim(&claims[..index], claim)?;
        }
        Ok(())
    }

    /// Three specifications on one ID and one shard: a third block is checked
    /// against both earlier blocks, not only the first.
    ///
    /// No document can state this yet. With two specifications, a third block
    /// on an ID shares one with an earlier block, and either the comparison
    /// with the first block or `DuplicateFeedShard` refuses it, so no document
    /// separates checking every earlier block from checking the first.
    ///
    /// **The revert:** compare a block with the first earlier block on its ID
    /// only, as `feeds.iter().find(...)` did, and the shared port with the
    /// second block goes unseen.
    #[test]
    fn a_third_block_is_checked_against_every_earlier_block_on_its_id() {
        let top = claim("top-of-book", [30_001, 30_002, 30_003]);
        let depth = claim("market-by-price", [30_011, 30_012, 30_013]);

        let distinct = claim("market-by-order", [30_021, 30_022, 30_023]);
        assert!(resolve(&[top, depth, distinct]).is_ok());

        let shares_with_the_second = claim("market-by-order", [30_021, 30_012, 30_023]);
        match resolve(&[top, depth, shares_with_the_second]) {
            Err(StartupError::ChannelInstancePortShared {
                port,
                first_spec,
                first_key,
                second_spec,
                second_key,
                ..
            }) => {
                assert_eq!(port, 30_012);
                assert_eq!(first_spec, "market-by-price");
                assert_eq!(first_key, "refdata_port");
                assert_eq!(second_spec, "market-by-order");
                assert_eq!(second_key, "refdata_port");
            }
            other => panic!("expected the shared port with the second block, got {other:?}"),
        }
    }
}
