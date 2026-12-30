//! Why a publisher did not start.
//!
//! Every variant here is a refusal to start, and every one of them names the
//! values that *would* have been accepted wherever there is a set to name. That
//! is the audit's own lesson rather than a style rule: a publisher had a
//! misspelled section parse cleanly, fall back to a default, and run a
//! transport its operator did not believe it was running. An error that says
//! only what was wrong invites the same guess a second time.
//!
//! There is deliberately nothing in here that a publisher can continue past. A
//! configuration that is wrong about the wire — the source identity, the group,
//! the ports, the adapter — produces datagrams nobody is subscribed to, which
//! is indistinguishable at a subscriber from a publisher that is simply down,
//! and takes far longer to diagnose.

use std::io;
use std::net::Ipv4Addr;
use std::path::PathBuf;

use dz_publisher_egress::{EraError, OpenError, PrefixError, DEFAULT_TTL};
use dz_publisher_refdata::{PolicyError, RefdataError};
use dz_venue_composition::AdapterResolution;

/// What the constructor a venue registered may fail with.
///
/// Defined with the composition it belongs to and re-exported here, at the path
/// it has always had. Boxed rather than a type of anybody's own, because the
/// failure belongs to the venue: a credential file that is not there, an
/// endpoint that does not parse, an upstream section missing a key only the
/// adapter knows the name of. A closed enumeration would have to anticipate all
/// of them, and a venue whose failure did not fit would be pushed into whichever
/// variant was nearest.
pub use dz_venue_composition::AdapterInitError;

/// How this crate's refusals are reported by
/// [`AdapterRegistry::open`](crate::AdapterRegistry::open).
///
/// The registry is generic over this so that resolving `[adapter] kind` does not
/// oblige a caller to link an egress, an era store and a reference-data
/// registry — the three things the variants below name and the reason the
/// composition is not in this crate any more. A publisher does have all three
/// and refuses startups through one enumeration, so this is where the choice is
/// made, and the two variants are the ones this crate always produced.
impl AdapterResolution for StartupError {
    fn unknown_kind(token: String, registered: String) -> Self {
        Self::UnknownAdapterKind { token, registered }
    }

    fn adapter_init(kind: &'static str, source: AdapterInitError) -> Self {
        Self::AdapterInit { kind, source }
    }
}

/// Why a publisher did not start.
#[derive(Debug, thiserror::Error)]
pub enum StartupError {
    /// A venue handed up a collector the second registry refused.
    ///
    /// Three things, and an operator diagnosing this needs to know which:
    ///
    /// - a series name beginning `dz_publisher_`, reserved so a venue cannot
    ///   shadow a series a subscriber's alert is written against;
    /// - a label named `venue` or `source_id`, which that registry applies as
    ///   constant labels — a collector carrying either renders a sample with a
    ///   repeated label name, and the text parser rejects the whole scrape
    ///   rather than that one series;
    /// - anything the underlying registration refuses, a duplicate descriptor
    ///   being the one to expect.
    ///
    /// Refused at startup rather than dropped, because a publisher reporting
    /// one thing under the name of another — or one whose scrape fails whole —
    /// is wrong in a way nobody reading the dashboard can see.
    #[error("a venue metric was refused: {source}")]
    VenueMetric {
        #[source]
        source: dz_publisher_metrics::MetricsError,
    },
    #[error("the configuration file {path:?} could not be read: {source}")]
    Read {
        path: PathBuf,
        #[source]
        source: io::Error,
    },

    /// The document did not parse, which includes every key nobody reads.
    ///
    /// `deny_unknown_fields` is on every section this crate owns, so a
    /// misspelled section name arrives here rather than as a section that
    /// quietly took its defaults. The message serde produces names the key it
    /// did not recognise and lists the keys it would have.
    #[error("the configuration document is not one this publisher can run: {source}")]
    Document {
        #[from]
        source: toml::de::Error,
    },

    /// `[adapter] kind` names no adapter this binary was linked with.
    ///
    /// **Never a fallback and never a default.** The message lists the registry
    /// because that is the operator's next action: the set of adapters in a
    /// binary is a property of the build, so being told only that a value was
    /// refused leaves the question of whether to fix a spelling or redo a build
    /// unanswered.
    #[error(
        "`[adapter] kind = \"{token}\"` names no adapter this binary registered; \
         registered in this binary: {registered}"
    )]
    UnknownAdapterKind { token: String, registered: String },

    /// The adapter was registered and would not construct.
    #[error("the adapter registered as `{kind}` could not be constructed: {source}")]
    AdapterInit {
        kind: &'static str,
        #[source]
        source: AdapterInitError,
    },

    /// `[ingress]` could not be resolved. See `dz_ingress_core::ConfigError`,
    /// which names the built-in transports and the ones this binary links.
    #[error(transparent)]
    Ingress {
        #[from]
        source: dz_ingress_core::ConfigError,
    },

    /// A `[[feed]] spec` this build cannot emit.
    ///
    /// The tokens are the codec crates' own `Feed::NAME` constants, so this is
    /// a spelling mistake or a feed whose codec crate is not in this
    /// workspace.
    /// The message names what this build can emit, because being told only
    /// that a value was refused leaves an operator guessing.
    #[error(
        "`[[feed]] spec = \"{spec}\"` is not a feed this build can emit; it can emit: {supported}"
    )]
    UnsupportedFeedSpec { spec: String, supported: String },

    /// A depth feed with no `snapshot_port`.
    ///
    /// Refused rather than run without one. A subscriber to a depth feed holds
    /// a book that exists only because it applied every message in order, so
    /// one that lost a datagram has nowhere to recover from — and the publisher
    /// looks healthy the whole time.
    #[error(
        "`[[feed]] spec = \"{spec}\"` carries a snapshot port role and `snapshot_port` is not set"
    )]
    SnapshotPortRequired { spec: &'static str },

    /// A feed with a `snapshot_port` its specification does not carry.
    ///
    /// Refused rather than ignored: an operator who wrote a port believes
    /// something is listening on it, and a key nobody reads is the audit's own
    /// failure one level down.
    #[error(
        "`[[feed]] spec = \"{spec}\"` carries no snapshot port role, so \
         `snapshot_port = {port}` names a port nothing will send on"
    )]
    SnapshotPortNotCarried { spec: &'static str, port: u16 },

    /// A feed with a `snapshot_cycle` and no snapshot port role.
    ///
    /// The same rule as [`Self::SnapshotPortNotCarried`], one key along: a
    /// cadence for a port role the feed does not carry is a key nobody reads,
    /// and an operator who wrote it believes snapshots are going out.
    #[error(
        "`[[feed]] spec = \"{spec}\"` carries no snapshot port role, so \
         `snapshot_cycle` would pace snapshots nothing sends"
    )]
    SnapshotCycleWithoutPort { spec: &'static str },

    /// A feed with a `snapshot_rate` and no snapshot port role.
    ///
    /// The same rule as [`Self::SnapshotCycleWithoutPort`]: a rate for a port
    /// role the feed does not carry is a key nobody reads.
    #[error(
        "`[[feed]] spec = \"{spec}\"` carries no snapshot port role, so \
         `snapshot_rate` would pace snapshots nothing sends"
    )]
    SnapshotRateWithoutPort { spec: &'static str },

    /// A `snapshot_rate` of zero.
    ///
    /// Not a slow snapshot but none at all: a captured snapshot would never
    /// leave its channel's slot, and the rotation waits for that slot, so the
    /// channel would send one partial group and then nothing.
    #[error(
        "`[[feed]] snapshot_rate` is 0, which sends no snapshot datagram ever; \
         state a rate in datagrams per second, or leave the key out for 800"
    )]
    ZeroSnapshotRate,

    /// A `send_buffer_bytes` of zero.
    ///
    /// Not the default and not a small buffer an operator chose: Linux raises
    /// it to its floor of a few KiB, which drops nearly every burst. Leaving
    /// the key out is how the default is asked for.
    #[error(
        "`[[feed]] send_buffer_bytes` is 0, which the kernel raises to a floor of a few KiB; \
         state a size in bytes, or leave the key out for the kernel default"
    )]
    ZeroSendBuffer,

    /// A `send_buffer_bytes` above what the kernel acts on.
    ///
    /// `SO_SNDBUF` takes a C `int`, and Linux clamps a request to half of
    /// `i32::MAX` before it doubles it. A larger value would not buy a larger
    /// buffer, and the number in the document would not be the request.
    #[error(
        "`[[feed]] send_buffer_bytes` is {bytes}, above {max}, the largest send buffer \
         request the kernel acts on"
    )]
    SendBufferTooLarge { bytes: u64, max: u32 },

    /// An `[egress] snapshot_budget` of zero.
    ///
    /// Not a small budget but none: no periodic snapshot would ever be
    /// captured, so no subscriber could join mid-session on any channel while
    /// every `[[feed]] snapshot_cycle` still read as configured.
    #[error(
        "`[egress] snapshot_budget` is 0, which captures no periodic snapshot ever; state a \
         budget in bytes per second for the whole process, or leave the key out for 4000000"
    )]
    ZeroSnapshotBudget,

    /// An `order-intent` block on a `Channel ID` other than 0.
    ///
    /// The order-intent specification uses one channel, ID 0, in this version,
    /// and tells a subscriber that the channel component of an instrument's
    /// key is constant. A non-zero ID is something such a subscriber may not
    /// handle.
    #[error(
        "the `[[feed]]` block for `order-intent` on shard `{shard}` states \
         `channel_id = {channel_id}`. This version of the order-intent \
         specification uses one channel, ID 0: state `channel_id = 0`."
    )]
    OrderIntentChannelNotZero { shard: String, channel_id: u8 },

    /// Two shards that both carry `order-intent`.
    ///
    /// The order-intent specification makes `Source ID` the venue: one per
    /// venue, part of the subscriber's dedupe key, and the scope account ids are
    /// compared in. Two shards need two, which would split one signer's actions
    /// and send one account-wide cancel as two events.
    ///
    /// Refused at load, before [`Self::ShardSpecsDisagree`], and by
    /// [`crate::compose_feeds`] and [`crate::Feeds::push`] for a composition
    /// that does not come from a document, so no process carries two.
    #[error(
        "the `[[feed]]` blocks for `order-intent` on shard `{first_shard}` and on shard \
         `{second_shard}` put the feed on two shards. The order-intent specification \
         uses one `Source ID` per venue, and two shards need two: name `order-intent` \
         on one shard only."
    )]
    OrderIntentOnTwoShards {
        first_shard: String,
        second_shard: String,
    },

    /// Two enabled feeds stating different values for a key the publisher holds
    /// once.
    ///
    /// **Refused rather than resolved to the first feed's**, which is what this
    /// runtime silently did. Both keys are per-feed in the document because they
    /// are properties of a feed, and both are single in the publisher because of
    /// what they drive: `definition_cycle` paces one reference-data registry,
    /// which is one because `Instrument ID` identity can only be one thing, and
    /// `idle_guard` measures one publisher's silence. Taking the first block's
    /// answer means an operator who set the second is obeyed on paper and
    /// ignored in fact.
    #[error(
        "two enabled `[[feed]]` blocks state different `{key}`, {one:?} and \
         {another:?}, and this publisher holds one"
    )]
    FeedsDisagree {
        key: &'static str,
        one: std::time::Duration,
        another: std::time::Duration,
    },

    /// The venue's constructor handed back no transport at all.
    ///
    /// A publisher with nothing to read from would come up, publish nothing,
    /// and look like a quiet venue.
    #[error("the adapter's constructor returned no source: this publisher would read nothing")]
    NoVenueSource,

    /// The venue built several transports and the document declares none.
    ///
    /// Refused rather than run: with no `[[source]]` block there is nothing
    /// that says what the second connection is, which feed it carries or
    /// whether it is meant to publish — and its name would be the venue's
    /// rather than the operator's.
    #[error(
        "the adapter's constructor returned {built} sources and the document declares none; \
         state one `[[source]]` block per connection"
    )]
    SourcesUndeclared { built: usize },

    /// The document's sources and the venue's transports are not the same set.
    ///
    /// Every way they can disagree is silent. A transport the document did not
    /// declare moves traffic under a `connection` label the metric registry
    /// never pre-created, so it is counted under nothing; a declared source the
    /// venue did not build is a series sitting at zero, which reads exactly
    /// like an upstream that is down.
    #[error(
        "the `[[source]]` blocks and the adapter's transports are different sets: declared \
         {declared}; built {built}"
    )]
    SourcesDisagree { declared: String, built: String },

    /// A `[[source]]` block with an empty `name`.
    ///
    /// The name is the `connection` metric label, so an empty one is a series
    /// nobody can group by and a log line nobody can read.
    #[error("a `[[source]]` block has an empty `name`")]
    UnnamedSource,

    /// A `name` with leading or trailing whitespace.
    ///
    /// Refused rather than trimmed, because the name is used three times and
    /// trimming it in one of them is worse than either. The emptiness check
    /// above reads the trimmed string; the duplicate check and the leak that
    /// produces the `connection` label read what was written. So `"ws"` and
    /// `"ws "` resolve as two distinct sources carrying two label values a
    /// dashboard cannot tell apart, and an error listing them renders them as
    /// `ws, ws `. Trimming silently would fix the label and leave an operator
    /// reading a file that does not say what the label says; refusing names the
    /// typo where it was made.
    #[error(
        "`[[source]] name = \"{name}\"` has leading or trailing whitespace: the name is the \
         `connection` metric label, and `\"{trimmed}\"` and `\"{name}\"` would be two series a \
         dashboard cannot tell apart"
    )]
    SourceNameNotTrimmed { name: String, trimmed: String },

    /// Two `[[source]]` blocks sharing a name.
    ///
    /// Checked across every block and not only the enabled ones: two blocks
    /// with one name are two descriptions of a single connection, and which of
    /// them is in force would depend on which happened to be enabled today.
    #[error("two `[[source]]` blocks are named `{name}`")]
    DuplicateSourceName { name: String },

    /// One `[[source]]` block's connection policy, its own keys laid over
    /// `[ingress]`'s, does not validate.
    ///
    /// Checked as merged, because a pair can be made wrong by one side alone:
    /// a block's `reconnect_backoff_initial = "40s"` under `[ingress]`'s
    /// default 30 s maximum is refused, though both values are fine where they
    /// were written. The block is named first, because the key in the inner
    /// message may have been written in either place.
    #[error(
        "`[[source]]` block `{name}`: its connection policy, its own keys over `[ingress]`'s, \
         is refused: {cause}"
    )]
    ConnectionPolicy {
        name: String,
        #[source]
        cause: dz_ingress_core::ConfigError,
    },

    /// `[[source]] role` is a token the closed set does not carry.
    #[error("`[[source]] role = \"{token}\"` is not a role; the roles are {supported}")]
    UnknownSourceRole {
        token: String,
        supported: &'static str,
    },

    /// Every `[[source]]` block is disabled.
    #[error("every `[[source]]` block is disabled: this publisher would connect to nothing")]
    NoEnabledSource,

    /// No enabled `primary` source, or more than one.
    ///
    /// **The rule the whole array exists to make checkable, and it is
    /// publisher-wide rather than per feed** — because that is the rule the
    /// runtime actually upholds. Every source's payloads reach one adapter, the
    /// adapter emits events, and no event carries the source it came from, so
    /// the runtime cannot route one source's data to one feed and another's to
    /// another. A per-feed rule would have accepted two primaries with disjoint
    /// declarations and let both upstreams' events land on one channel instance
    /// under one `Sequence Number` series, which a subscriber reads as its own
    /// gap-detection losses and cannot attribute.
    ///
    /// Two primaries are therefore two publishers' worth of events wherever
    /// they land. None is a publisher whose data has no path to the wire at all,
    /// heartbeating channels it never fills.
    ///
    /// **Only a `primary` block is counted.** A `comparison` block and an
    /// `upstream-partition` block are not primaries, so neither can satisfy this
    /// rule nor break it: a partitioned upstream declares one `primary` and one
    /// `upstream-partition` per further connection, and the count is one.
    #[error(
        "exactly one enabled `[[source]]` must have `role = \"primary\"`; there {} {primaries}. \
         Every source's payloads reach one adapter and no event carries the source it came \
         from, so this is a publisher-wide rule and not a per-feed one",
        if primaries.contains(',') { "are" } else { "is" }
    )]
    SourcePrimaries { primaries: String },

    /// Two enabled `[[source]]` blocks where one's whole `credentials` table
    /// also appears in the other's.
    ///
    /// **The copy-paste failure**: a second `[[source]]` block with a new
    /// endpoint and the credential nobody changed. A venue may permit one
    /// session per credential and answer a second logon by evicting the first,
    /// so two sources with one credential are two connections taking turns
    /// knocking each other off — and each looks, in isolation, exactly like a
    /// venue that keeps closing the connection.
    ///
    /// Checkable without understanding what a credential is: `[[source]]
    /// credentials` is a free table of paths, checked but not interpreted, and
    /// whether one table's entries all appear in another is a comparison. So
    /// the refusal names both blocks and starts nothing.
    ///
    /// **Containment rather than equality, because the copy-paste does not stop
    /// at an exact copy.** Equal tables are the case with nothing added; the
    /// same `key_path` in two blocks, one of which also writes a
    /// `passphrase_path`, is the case with a key added afterwards, and both are
    /// one credential presented twice. Containment is also as far as this can
    /// honestly go: the keys belong to the venue's adapter, so nothing here can
    /// tell an identity path from a trust root, and refusing any key two blocks
    /// agree on would refuse two separate accounts sharing one CA bundle. What
    /// containment asks instead needs no key's meaning — a table that disagrees
    /// with another on a key they both write is one somebody edited, and a
    /// table lying wholly inside another is one nobody finished editing.
    ///
    /// # The one pair of roles this is not asked about
    ///
    /// A partitioned upstream source is several sessions of **one** venue
    /// account, so the same `key_path` in every block is the shape it arrives
    /// in — and for a venue that permits several sessions per credential and
    /// hands out one credential, the only shape available. Such a document is
    /// not refused: a `primary` beside an `upstream-partition`, or two
    /// `upstream-partition` blocks, may state one credential. See
    /// [`dz_venue_composition::SourceRole::credential_may_be_shared_with`] for
    /// why the token can be trusted with that and what it does not claim.
    ///
    /// **Every pair involving a `comparison` is still refused**, and so is a
    /// second `primary` — by the count above. That is the copy-paste intact: a
    /// block duplicated and left alone carries the role it was copied from, and
    /// reaching the exemption costs the one edit copy-paste is defined by not
    /// making.
    ///
    /// # What this does not catch, stated rather than implied
    ///
    /// **Two different paths holding the same account.** Nothing here can know
    /// that: the values are paths, they are not read at load, and whether two
    /// files hold one identity is a question about their contents and about the
    /// venue's own notion of an account.
    ///
    /// **Two blocks that disagree on a key they both write.** `key_path = "/a"`
    /// beside `key_path = "/b"` is accepted, and so is either of those beside a
    /// third block that shares only a `ca_path` with it. That is the price of
    /// not reading a key's name: a document where somebody edited a path to the
    /// wrong file is indistinguishable, from here, from one where two accounts
    /// legitimately share a trust root.
    ///
    /// What can be said is what happens then. The eviction shows as both
    /// connections reconnecting in step —
    /// `dz_publisher_ingress_reconnects_total{connection}` climbing on two
    /// connections together, with
    /// `dz_publisher_ingress_connection_state{connection}` alternating between
    /// them — which is at least a symptom an operator can see and tell from one
    /// upstream being down. The venue's own logon refusal is the authority. A
    /// check that pretended to cover the case would be worse than one that
    /// names its limit.
    #[error(
        "two enabled `[[source]]` blocks, `{one}` and `{another}`, state one credential: every \
         path one of them writes under `credentials`, the other writes under the same key — \
         equal tables, or one whose every entry is present in the other, which is the same \
         copy-paste with a key added afterwards. They are two logons with one credential, and a \
         venue that permits one session per credential answers the second by evicting the \
         first — which reads, on both connections, as a venue that keeps closing the \
         connection. Give each block its own credential, or disable one of them. If instead \
         these are several deliberate connections to one upstream source, each carrying \
         instruments no other carries, `role = \"upstream-partition\"` on the further \
         connections states that — and a `primary` beside them, or two of them, may state \
         one credential, at the price that a fatal error on any of them ends the process. \
         Two *different* paths holding the same account is the case this cannot see: its \
         symptom is both connections reconnecting in step"
    )]
    SourceCredentialsShared { one: String, another: String },

    /// Two enabled blocks of one shard naming different `source_id`s.
    ///
    /// A shard is one matching engine's partition of the instrument set: its
    /// instruments are admitted together, published under one `Manifest Seq`,
    /// and stamped with one `Source ID`. Two blocks of it asking for two would put
    /// one engine's instruments under another engine's identity on one of its
    /// feeds. Two shards may state two, and publish two engines from one
    /// process.
    #[error(
        "the `[[feed]]` blocks for `{first_spec}` and `{second_spec}` on shard `{shard}` state \
         `source_id = {one}` and `source_id = {another}`. A shard publishes one matching \
         engine, so every block of it states the same `Source ID`."
    )]
    ShardSourceIdsDisagree {
        shard: String,
        first_spec: String,
        second_spec: String,
        one: u16,
        another: u16,
    },

    /// Two `[[feed]]` blocks name one specification **on one shard**.
    ///
    /// Two blocks of one specification are now ordinary — that is the whole of
    /// this change — but two on the same shard are not. Each block carries its
    /// own `Channel ID`, ports and era, so two for one shard are two channel
    /// instances publishing one partition of the instrument set, and a
    /// subscriber tracking either one sees the other's numbering as its own
    /// gaps.
    ///
    /// Keyed on the pair rather than on the specification: the specification
    /// alone was the gate that held the rest of this design shut, and it is
    /// the shard that carries the meaning now.
    #[error(
        "two `[[feed]]` blocks name `spec = \"{spec}\"` on shard `{shard}`. Two blocks of one \
         specification are ordinary — on different shards. On one shard they are two channel \
         instances publishing the same instruments, and a subscriber on either reads the other's \
         numbering as its own gaps."
    )]
    DuplicateFeedShard { spec: String, shard: String },

    /// A shard whose blocks do not cover the specifications the others do.
    ///
    /// **This is the check that makes `list_on` total.** An instrument admitted
    /// to a shard with no top-of-book block has quotes that reach no wire and
    /// are counted only as unroutable — a venue doing exactly what the
    /// interface asked of it, and a feed silently missing for a third of the
    /// instrument set. The publisher refuses rather than discovering it per
    /// message.
    #[error(
        "shard `{shard}` has no `[[feed]]` block for `{spec}`, and another shard does. Every \
         shard carries the same specifications or the instruments admitted to this one have a \
         feed that reaches no wire."
    )]
    ShardSpecsDisagree { shard: String, spec: String },

    /// A shard naming both depth feeds, market-by-price and market-by-order.
    ///
    /// A shard keeps one snapshot rotation, one list of owed recovery
    /// snapshots and one pull of one book shape per snapshot. Two depth feeds
    /// on it would need each of those per feed, and the adapter would answer
    /// both snapshot calls from one book. A shard carries top-of-book and one
    /// depth feed (design, Part 3, Decision 4).
    ///
    /// The remedy is a second process, not a second shard. Every shard
    /// carries the same specifications ([`Self::ShardSpecsDisagree`]), so a
    /// document with market-by-price on one shard and market-by-order on
    /// another is refused too.
    ///
    /// `first` and `second` are the two specifications in the order the
    /// document states them.
    #[error(
        "shard `{shard}` names both `{first}` and `{second}`. A shard carries at most one depth \
         feed, beside top-of-book, and every shard carries the same specifications: run the second \
         depth feed in a separate process with its own `[refdata] state_dir`, or remove it."
    )]
    TwoDepthFeedsOnOneShard {
        shard: String,
        first: &'static str,
        second: &'static str,
    },

    /// A shard naming perp-stats beside another feed.
    ///
    /// Admission is per shard: an instrument admitted to a shard reaches every
    /// feed of it, and each feed's `Instrument Count` is the shard's. Perp-stats
    /// carries perpetuals only, so beside top-of-book either top-of-book loses
    /// every other asset class or perp-stats is handed them. Its cadence is a
    /// poll, not a matching engine's, which the specifications keep on separate
    /// feeds (design, Part 3, Decision 10).
    ///
    /// `other` is the first other specification the document states on that
    /// shard.
    #[error(
        "shard `{shard}` names `perp-stats` beside `{other}`. A perp-stats shard carries no \
         other feed, because its admission is perpetuals only: run perp-stats in a process of \
         its own, or move `{other}` to another shard."
    )]
    PerpStatsNotAlone { shard: String, other: &'static str },

    /// A polled input of a perp-stats process that does not state
    /// `deliver_unchanged = true`.
    ///
    /// Each poll is a full pass, and the pass is the feed's recovery: there
    /// is no snapshot port role. Without the key, a body identical to the
    /// last one, and a `304`, count only as liveness and publish nothing, so
    /// a subscriber who joins during a quiet stretch waits for a body that
    /// changes. Refused rather than defaulted to `true` for this feed, so the
    /// polled transport's table means one thing in every document (design,
    /// Part 3, Decision 13).
    ///
    /// Every enabled polled input, whatever its role, since a role says
    /// nothing about which feed its payloads reach. `table` names where the
    /// key goes: one `[[source]]` block's `[source.upstream]`, or
    /// `[adapter.upstream]` for a publisher with one input.
    #[error(
        "{table} does not state `deliver_unchanged = true`, and this process publishes \
         `perp-stats`. Without it a poll whose body did not change, or a `304`, counts only as \
         liveness and publishes no pass, so a subscriber who joins then waits for a body that \
         changes. State `deliver_unchanged = true` there."
    )]
    PerpStatsPollSkipsUnchanged { table: String },

    /// A shard reached the composition with no send path of either
    /// specification.
    ///
    /// **No document produces this.** The shard set is the distinct shards of
    /// the *enabled* blocks, so a shard with neither specification is a shard
    /// nothing named. It is an error rather than a skip because skipping is the
    /// silent failure: `Feeds` is indexed by shard and so is the reference-data
    /// registry's shard list, both built from one `Config::shards()`, and
    /// dropping an entry from one of them shifts every later shard's index —
    /// which publishes a shard's instruments under another channel instance's
    /// sequence series, and no subscriber can tell.
    #[error(
        "shard `{shard}` composed no `[[feed]]` block of either specification. The shard set \
         comes from the enabled blocks themselves, so this is a bug in the composition rather \
         than something a document can state."
    )]
    ShardWithNoFeed { shard: String },

    /// A `shard` name that cannot be a path component.
    ///
    /// The name reaches a path in two places — the era file and the reference
    /// copy's socket — so it is checked once, where the value enters the
    /// process, rather than at each use where the third use is the one that
    /// forgets. A name with a slash in it writes somewhere nobody configured;
    /// one that differs from another only past sixty-four bytes shares its era
    /// file.
    #[error(
        "`shard = \"{shard}\"` in the `[[feed]]` block for `{spec}` cannot be a path component. \
         A shard name is one to sixty-four bytes of lower-case letters, digits and hyphens, \
         because it names the block's era file and its reference-copy socket."
    )]
    UnsafeShardName { spec: String, shard: String },

    /// A block spelling the default shard's own token.
    ///
    /// Refused rather than accepted as a synonym: a document with one block
    /// naming it and one leaving the key out would have two spellings of one
    /// shard, which is two era files and two published sets for one channel.
    /// Leaving the key out is how a block says it carries the default.
    #[error(
        "the `[[feed]]` block for `{spec}` names `shard = \"{shard}\"`, which is the default \
         shard's own token. Leave the key out to say that — spelling it as well would make one \
         shard into two, with an era file and a published set each."
    )]
    ReservedShardName { spec: String, shard: String },

    /// Two enabled blocks of **one specification** and **one `Source ID`**
    /// claiming one `Channel ID`.
    ///
    /// Two blocks of one feed on one ID are two writers of one feed's channel:
    /// every series keyed on `(feed, Channel ID)` — `sequence_current`,
    /// `heartbeat_last_sent`, `last_published` — would be one series two
    /// channel instances write, and the reference-data gauges one series for
    /// two published sets. A shard's two feeds on one ID are not this, and are
    /// allowed: the rule `Config::resolve` applies is stated on its pairwise check.
    ///
    /// **Each block is named by its specification *and* its shard**, because
    /// the specification alone stopped identifying a block the moment two of
    /// them could carry one. Two blocks of one specification on different
    /// shards sharing a `Channel ID` is the likely shape of this mistake — and
    /// naming only the specification would print the same word twice and leave
    /// an operator looking for a duplicate that reads as one block.
    ///
    /// **Scoped to one `Source ID`.** Two engines' blocks of one feed may
    /// share an ID on ports of their own: their series differ by `source_id`,
    /// and [`ChannelInstancePortShared`](Self::ChannelInstancePortShared)
    /// keeps their channel instances apart.
    #[error(
        "the `[[feed]]` blocks for `{first_spec}` on shard `{first_shard}` and `{second_spec}` \
         on shard `{second_shard}` both claim `channel_id = {channel_id}` under \
         `source_id = {source_id}`. A `Channel ID` names one logical shard of the instrument \
         set, on the wire and in every series keyed on one, so two blocks of one feed and one \
         matching engine sharing it publish into one set of numbers."
    )]
    DuplicateChannelId {
        channel_id: u8,
        source_id: u16,
        first_spec: String,
        first_shard: String,
        second_spec: String,
        second_shard: String,
    },

    /// Two blocks of different specifications on **different shards** of
    /// **one `Source ID`** claiming one `Channel ID`.
    ///
    /// The ID a shard's two feeds share names one instrument set, carried by
    /// both: an `Instrument ID` on the channel means the same instrument on
    /// either feed. Two shards of one engine are two instrument sets, so one ID
    /// across them would name two, and the reference-data gauges keyed on it
    /// would be one series for two sets.
    ///
    /// Two shards of two engines may share an ID. Their instruments never
    /// share an `Instrument ID`, because the process mints one space, and
    /// their series differ by `source_id`.
    #[error(
        "the `[[feed]]` blocks for `{first_spec}` on shard `{first_shard}` and `{second_spec}` \
         on shard `{second_shard}` both claim `channel_id = {channel_id}` under \
         `source_id = {source_id}`. Two shards of one matching engine may not share a \
         `Channel ID`: on one shard it names one instrument set, and across two it would name \
         two. Two engines may share one, on ports of their own."
    )]
    ChannelIdOnTwoShards {
        channel_id: u8,
        source_id: u16,
        first_spec: String,
        first_shard: String,
        second_spec: String,
        second_shard: String,
    },

    /// Two blocks on one `Channel ID` sharing a destination port: a shard's
    /// two feeds, or two engines' channels.
    ///
    /// A channel instance is keyed `(source IP address, Channel ID,
    /// destination port)`, with no group and no `Source ID` in it. One process
    /// sends from one source IP address, so with the ID shared the port is all
    /// that separates the two instances, and a port in common is one instance
    /// carrying two `Sequence Number` series, which a subscriber reads as one
    /// series that goes backwards on every alternation. Checked whatever the
    /// two blocks' shards and `Source ID`s, and a different group does not
    /// help, because the group is not in the key.
    ///
    /// Each block is named by its specification and its shard, because two
    /// engines' blocks may be one specification on two shards. The shards are
    /// `Box<str>` rather than `String` to keep this enum under the size at
    /// which every `Result` carrying it is flagged as too large to return.
    #[error(
        "`{first_key}` of the `{first_spec}` block on shard `{first_shard}` and `{second_key}` \
         of the `{second_spec}` block on shard `{second_shard}` are both port {port}, on the \
         `channel_id = {channel_id}` they share. A channel instance is keyed by source IP \
         address, `Channel ID` and destination port, with no group and no `Source ID`, so with \
         one `Channel ID` the destination port is what keeps the two channel instances apart."
    )]
    ChannelInstancePortShared {
        channel_id: u8,
        port: u16,
        first_spec: String,
        first_shard: Box<str>,
        first_key: &'static str,
        second_spec: String,
        second_shard: Box<str>,
        second_key: &'static str,
    },

    /// Two blocks of **different `Source ID`s** on **one group** sharing a
    /// destination port, whatever their `Channel ID`s.
    ///
    /// The wire tells them apart: their `Channel ID`s differ, or
    /// [`ChannelInstancePortShared`](Self::ChannelInstancePortShared) would
    /// have refused them first. What reads a feed does not. The recorder's
    /// feed and the parser in front of each in-repo subscriber take one group
    /// and one port per port role, so a port in common puts two matching
    /// engines into one archive and into one subscriber's state, and both
    /// key on `Channel ID`, not `Source ID`. The re-lowering refuses such an
    /// archive as holding two `Source ID`s, so the feed could never be
    /// compared with what its venue sent.
    ///
    /// One engine's two shards may share a port set on two `Channel ID`s:
    /// one archive then holds one engine, which is what it can compare.
    #[error(
        "the `[[feed]]` blocks for `{first_spec}` on shard `{first_shard}` (Source ID {one}) \
         and `{second_spec}` on shard `{second_shard}` (Source ID {another}) both send to port \
         {port} on group {group}. Two matching engines may share a group but not a port on it: \
         give one of them its own ports."
    )]
    SourceIdsShareAPort {
        group: Ipv4Addr,
        port: u16,
        first_spec: String,
        first_shard: String,
        one: u16,
        second_spec: String,
        second_shard: String,
        another: u16,
    },

    /// Every `[[feed]]` block is disabled, or there are none.
    #[error("no `[[feed]]` block is enabled: this publisher would emit nothing")]
    NoEnabledFeed,

    /// `[[feed]] source_id` is outside the ranges the source registry admits.
    ///
    /// `0` is reserved and MUST NOT reach the wire, and it is the value a
    /// half-read configuration file hands you. `1024`–`32767` are reserved for
    /// future assignment.
    #[error(
        "`[[feed]] source_id = {source_id}` is not a Source ID the registry admits; \
         assigned production ids are 1-1023 and private or experimental ids are 32768-65535"
    )]
    BadSourceId { source_id: u16 },

    /// A value that should have been an address and was not.
    #[error("`{key} = \"{value}\"` is not an IPv4 address")]
    NotAnAddress { key: &'static str, value: String },

    /// `[[feed]] multicast_group` is not a multicast address.
    #[error("`[[feed]] multicast_group = \"{group}\"` is not a multicast address")]
    NotMulticast { group: Ipv4Addr },

    /// `[egress] expected_prefix` is not a prefix.
    #[error("`[egress] expected_prefix`: {source}")]
    BadPrefix {
        #[source]
        source: PrefixError,
    },

    /// A port that is zero.
    ///
    /// Zero is the wildcard, which for a destination port is not a port at all;
    /// it is also what an unset integer key reads as.
    #[error("`[[feed]] {key}` is 0, which is not a destination port")]
    ZeroPort { key: &'static str },

    /// Two port roles of one feed share a destination port.
    ///
    /// The port is what separates the roles — the specification mandates one
    /// group with distinct destination ports — and the channel instance a
    /// subscriber tracks is keyed on it. Two roles on one port interleave two
    /// independent sequence series into one that goes backwards on every
    /// alternation.
    #[error("`[[feed]] {left}` and `{right}` are both port {port}")]
    PortsCollide {
        left: &'static str,
        right: &'static str,
        port: u16,
    },

    /// A duration key that is zero.
    #[error("`{key}` must be greater than zero")]
    ZeroDuration { key: &'static str },

    /// A duration key counted in whole seconds, stated under one.
    ///
    /// Refused rather than rounded: rounded down it is zero, and a
    /// `forget_delisted_after` of zero forgets an instrument the moment it is
    /// delisted.
    #[error("`{key}` must be at least one second")]
    DurationUnderASecond { key: &'static str },

    /// `[refdata] id_allocation = "derived"` together with
    /// `forget_delisted_after`.
    ///
    /// Two publishers of one channel forget about one poll apart, so a symbol
    /// relisted near the horizon would come back under the record's ID on one
    /// and under a fresh derivation on the other. Derived allocation keeps
    /// every entry for good, which is what this key would undo.
    #[error("`[refdata] id_allocation = \"derived\"` or `\"derived_key\"` forgets nothing, so `[refdata] forget_delisted_after` cannot be set with it")]
    ForgettingUnderDerivedIds,

    /// `[refdata] id_allocation = "derived_key"` under `identity = "symbol"`,
    /// where there is no key to derive from.
    #[error("`[refdata] id_allocation = \"derived_key\"` needs `identity = \"venue_key\"`")]
    DerivedKeyWithoutVenueKey,

    /// `[refdata] id_allocation = "stated"` under `identity = "symbol"`.
    ///
    /// A moved ID is a rule per venue key. Under the symbol identity two keys
    /// whose names agree on their first 64 bytes are one instrument, so the
    /// second key's stated ID would read as a moved ID for the first.
    #[error("`[refdata] id_allocation = \"stated\"` needs `identity = \"venue_key\"`")]
    StatedWithoutVenueKey,

    /// `[refdata] id_allocation = "stated"` together with
    /// `forget_delisted_after`.
    ///
    /// Under `"stated"` the retired entry is the only thing that stops a
    /// venue's re-use of a retired ID from reaching the wire: it makes the new
    /// key a collision. A forgotten entry would let the venue re-point a
    /// published ID.
    #[error("`[refdata] id_allocation = \"stated\"` keeps every retired entry to refuse a re-used ID, so `[refdata] forget_delisted_after` cannot be set with it")]
    ForgettingUnderStatedIds,

    /// `[refdata] venue_keys = "stated"` under `identity = "symbol"`.
    ///
    /// The symbol identity reads no venue key, so the declaration would be
    /// read by nothing, and an operator who wrote it believes the adapter's
    /// keys are in use.
    #[error("`[refdata] venue_keys = \"stated\"` is read only under `identity = \"venue_key\"`")]
    VenueKeysWithoutVenueKey,

    /// `[refdata] id_allocation = "derived"` with `venue_keys = "stated"`.
    ///
    /// `"derived"` takes a new key's ID from its display `Symbol`, which a
    /// venue stating its own keys may rename under the same key. A host that
    /// admitted the key before a rename and one started from no record after
    /// it would publish one instrument under two IDs. `"derived_key"` derives
    /// from the key, which a rename leaves alone.
    #[error("`[refdata] id_allocation = \"derived\"` derives from a `Symbol` that `venue_keys = \"stated\"` lets the venue rename; use `id_allocation = \"derived_key\"`")]
    DerivedWithStatedVenueKeys,

    /// `[egress] ttl` is not stated, and it has no default.
    ///
    /// # Why the key is stated rather than defaulted
    ///
    /// One hop is the right value for a host whose subscribers share its
    /// segment. Being wrong about it is silent in every direction an operator
    /// can look: a locally attached subscriber receives, so a smoke test on the
    /// publisher's own host passes; every datagram is sent successfully, so
    /// nothing in `dz_publisher_egress_*` moves, because the kernel accepted
    /// each one and a router discarded it; and a subscriber that never joined
    /// has nothing to number, so gap detection reports nothing either. A
    /// publisher in production states 64 because its groups cross several hops,
    /// so the operating value and the default are not the same number in a
    /// deployment that exists.
    ///
    /// # The message is the remedy
    ///
    /// It names the line an operator has to write and what that line means, so
    /// that an upgrade costs one key rather than a search — and so that an
    /// operator who did not know they were publishing one hop finds out here
    /// rather than from a subscriber that never received anything.
    ///
    /// The number in it is [`DEFAULT_TTL`] formatted, not a literal retyped
    /// beside it. That constant's own documentation claims this message names
    /// its value; interpolating it is what makes the claim true, and what stops
    /// a publisher composed from `EgressPolicy::default` sending one hop count
    /// while the refusal tells operators to write another.
    #[error(
        "`[egress] ttl` is not stated and has no default. `ttl = {DEFAULT_TTL}` publishes on the \
         attached segment only, which is the whole of what a subscriber on that segment \
         needs; a group that crosses a router needs the hop count its network takes.",
        DEFAULT_TTL = DEFAULT_TTL
    )]
    TtlUnstated,

    /// `[egress] ttl` is zero, which is not a smaller hop count.
    ///
    /// # Zero is worse than the value this key was made required for
    ///
    /// A wrong hop count is silent in every direction an operator can look, and
    /// zero is silent in one more. The kernel accepts every datagram, so the
    /// egress series stay green. Nothing joined, so gap detection reports
    /// nothing. And the one check that catches a hop count set too low — a
    /// subscriber on the publisher's own segment — fails too, because at zero
    /// the datagram never leaves the host.
    ///
    /// It is also the value the refusal above invites. That message says
    /// `ttl = 1` publishes on the attached segment only, so an operator who
    /// wants exactly that learns the key is a hop count and has no reason to
    /// read `0` as anything but *fewer hops than one*.
    ///
    /// Refused here, with this message, rather than by deserializing the key
    /// into a `NonZeroU8`: serde would answer with its own message and name no
    /// line to write. The policy this section resolves into carries a
    /// `NonZeroU8` — see `EgressPolicy::ttl` — so this is the refusal an
    /// operator reads, and a hand-composed zero is a compile error rather than
    /// a second copy of this check.
    #[error(
        "`[egress] ttl = 0` keeps every datagram inside this host: the kernel accepts each one \
         and none reaches an interface. It is not a smaller hop count than 1 — `ttl = 1` is the \
         attached segment, and there is nothing below it."
    )]
    TtlZero,

    /// `[refdata.selection]` is not a coherent policy.
    #[error("`[refdata.selection]`: {source}")]
    Selection {
        #[from]
        source: PolicyError,
    },

    /// A `[adapter.credentials]` value that is not a path.
    ///
    /// The rule is *paths only, never inline secrets*, and this is the half of
    /// it that is mechanically checkable: a value that is not a string, or one
    /// carrying a line break, is a key or a certificate somebody pasted into
    /// the configuration file.
    #[error("`[adapter.credentials] {key}` is {what}; credentials are paths to files")]
    NotACredentialPath { key: String, what: &'static str },

    /// The reference-data owner would not open. See `RefdataError`; every case
    /// is a startup failure there too, including the single-writer guard
    /// refusing a second publisher on one state directory.
    #[error(transparent)]
    Refdata {
        #[from]
        source: RefdataError,
    },

    /// The era could not be read or recorded, so a restart would be invisible
    /// to every subscriber.
    #[error(transparent)]
    Era {
        #[from]
        source: EraError,
    },

    /// A transmitter would not open: no route to the group, a source address
    /// outside the declared prefix, or a socket that would not bind.
    #[error(transparent)]
    Transmitter {
        #[from]
        source: OpenError,
    },

    /// The metrics endpoint would not bind.
    ///
    /// A refusal to start rather than a warning: a publisher with no `/metrics`
    /// is a publisher no alert can fire on, and the whole point of the
    /// normative set is that a fleet dashboard works without anyone thinking
    /// about it.
    #[error("the metrics endpoint could not be bound to {addr}: {source}")]
    Metrics {
        addr: std::net::SocketAddr,
        #[source]
        source: io::Error,
    },

    /// The async runtime would not start.
    ///
    /// Its own variant rather than folded into [`Self::Metrics`]: they are the
    /// only two `io::Error`s at startup and they are opposite problems, so
    /// sharing a message would send an operator to look at a listen address
    /// when the host is out of file descriptors.
    #[error("the async runtime could not be started: {source}")]
    Runtime {
        #[source]
        source: io::Error,
    },

    /// `[ingress] decode_threads` is set, and the venue decodes inline.
    ///
    /// Refused rather than read past. The key sizes the threads the threaded
    /// input model decodes on, and a venue composed with `Venue::new` has none:
    /// left in place, it reads as a publisher using more cores than it is.
    #[error(
        "`[ingress] decode_threads` is set to {threads}, and this venue's adapter decodes \
         inline on the publisher loop, so the key would change nothing: remove it, or compose \
         the venue with `Venue::threaded`"
    )]
    DecodeThreadsInline { threads: usize },

    /// No configuration file was named.
    #[error("no configuration file: {usage}")]
    NoConfigPath { usage: &'static str },

    /// An option the command-line reader does not know.
    ///
    /// Named, and never read as a path. An option that fell through to the
    /// configuration path would be opened as a file, so the refusal an operator
    /// saw would be about a file called `--verison` rather than about the flag
    /// they misspelled — true, unhelpful, and a diagnosis away from the one
    /// thing that was wrong.
    #[error("`{option}` is not an option this publisher knows: {usage}")]
    UnknownOption { option: String, usage: &'static str },

    /// Two configuration files on one command line.
    ///
    /// Both named, because the refusal is that there is a choice here and no
    /// rule for making it: a publisher reads one document, and taking the first
    /// or the last would decide which of an operator's two answers counts
    /// without saying so. The likely way in is a unit file pointed at a new
    /// document while the old argument stayed behind.
    #[error(
        "two configuration files were named, `{first}` and `{second}`: a publisher reads one — \
         {usage}"
    )]
    TwoConfigPaths {
        first: String,
        second: String,
        usage: &'static str,
    },

    /// An option given without the value it takes.
    ///
    /// Named as the option it is, because the file the command line *does*
    /// carry is not the fault: `<publisher> publisher.toml --config` names a
    /// perfectly good document and then asks for a second one and stops
    /// talking, and a refusal that said *no configuration file* would be
    /// pointing at the half of the line that is right.
    #[error("`{option}` needs a value: {usage}")]
    OptionNeedsValue {
        option: &'static str,
        usage: &'static str,
    },

    /// `[adapter.tee] enabled = true` with no `path`.
    ///
    /// The same shape as [`Self::ReplayWithoutPath`]: a section switched on and
    /// left incomplete is an operator who believes copies are being archived.
    #[error("[adapter.tee] is enabled but names no path")]
    TeeWithoutPath,

    /// The reference stream's own socket would not open.
    ///
    /// Not the consumer's socket: nothing is connected there, so a recorder
    /// that has not started yet is the ordinary case and not a startup failure.
    /// This is a host on which an unbound datagram socket cannot be created at
    /// all.
    #[error("the reference stream for {path} would not open: {source}")]
    Tee {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },

    /// `[adapter.replay] enabled = true` with no `path`.
    ///
    /// Named rather than defaulted to a directory: a replay that silently read
    /// the working directory would publish whatever happened to be there, and a
    /// publisher's whole purpose is that what it sends is what a venue said.
    #[error("[adapter.replay] is enabled but names no path")]
    ReplayWithoutPath,

    /// The replay directory could not be read, or holds no payload.
    ///
    /// A startup error rather than a driver retry: no amount of reconnecting
    /// will put a file there.
    #[error("the replay directory cannot be used: {source}")]
    Replay {
        #[source]
        source: dz_ingress_core::IngressError,
    },

    /// The replay recording, an upstream object, cannot be replayed under this
    /// document.
    ///
    /// A startup error for the reason [`Self::Replay`] is: nothing a driver
    /// retries will change the file.
    #[error("the replay recording {} cannot be used: {cause}", path.display())]
    ReplayRecording {
        path: PathBuf,
        #[source]
        cause: crate::replay::ReplayError,
    },
}
