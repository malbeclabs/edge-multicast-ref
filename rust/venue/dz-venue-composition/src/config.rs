//! The configuration a venue's constructor reads, and none of the document it
//! came out of.
//!
//! Every type here is one an [`AdapterContext`](crate::AdapterContext) accessor
//! hands out, which is the only reason any of them is in this crate: the
//! accessors *are* the boundary, so a type a venue reads through one cannot
//! live above the crate the venue links. What stayed behind in
//! `dz-publisher-runtime` is everything the context does not expose — the
//! document, the sections it parses, the egress policy, and the startup error
//! that names them.
//!
//! # Two `resolve` functions report a small error rather than a startup one
//!
//! [`FeedSpec::resolve`] and [`SourceRole::resolve`] refused with the
//! publisher's own `StartupError`, which names the egress, the reference-data
//! registry and the metrics registry in other variants and cannot come here.
//! Each returns a struct of its own instead, carrying exactly the fields the
//! variant carried, and the runtime maps it into the variant it always
//! produced — so the operator-facing message is unchanged and so is the shape
//! anything matching on it sees.

use std::path::PathBuf;

use dz_adapter_core::ConnectionId;
use dz_edge_core::{Feed as WireFeed, PortRole};
use dz_edge_mbo::MarketByOrder;
use dz_edge_mbp::MarketByPrice;
use dz_edge_order_intent::OrderIntent;
use dz_edge_perp_stats::PerpStatsFeed;
use dz_edge_tob::TopOfBook;
use dz_ingress_core::Kind;
use serde::Deserialize;

/// What a publisher does with one source.
///
/// A closed set of tokens, so a value outside it is a load error naming what
/// would have been accepted rather than a role nothing implements.
///
/// # What a role decides
///
/// **Whether a fatal error on that connection ends the process** — see
/// [`fatal_error_ends_the_process`](Self::fatal_error_ends_the_process). That is
/// the whole of what a role decides about a live run, and a replay run reads it
/// once more, to choose the connection it publishes under: the primary's.
///
/// **Whether two enabled blocks may state one credential** — see
/// [`credential_may_be_shared_with`](Self::credential_may_be_shared_with). That
/// is a load-time question and not a live one: it decides whether a document
/// resolves, and a process that started reads it never again.
///
/// What no role can decide is **where one connection's data goes**. The adapter
/// emits events and no event carries the connection it arrived on, so nothing
/// can hold one connection's data back from a feed or route it to one. A role is
/// otherwise a declaration an operator reads and an analysis tier groups by,
/// plus the two startup checks that read it: the one that counts primaries and
/// the credential rule above.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum SourceRole {
    /// The source this publisher publishes from.
    ///
    /// **Exactly one enabled `primary`, publisher-wide** — not one per feed.
    /// Every source's payloads reach one adapter, the adapter emits events, and
    /// no event carries the source it came from, so nothing here can confine one
    /// source's data to one feed; a per-feed rule would describe routing the
    /// runtime does not do. The check, and what a document that breaks the rule
    /// is told, are the runtime's: see `dz_publisher_runtime::config` and
    /// `StartupError::SourcePrimaries`.
    #[default]
    Primary,
    /// Connected, driven and counted, and carried for the race comparison
    /// against the primary — *which one saw a given state first*.
    ///
    /// Not an event-for-event diff, and the design says why: two connections to
    /// one venue do not deliver identical streams, so what is comparable is
    /// state at aligned instants plus the distributions of first observation.
    Comparison,
    /// One connection of an upstream that carries its instruments on several,
    /// no two of them carrying the same ones.
    ///
    /// **Not the primary, and a fatal error on it ends the process.** Those two
    /// facts are the whole of what the role does to a live run. The primaries
    /// the one-primary rule counts are [`Primary`](Self::Primary) blocks and
    /// nothing else, so a partitioned upstream is one primary and one of these
    /// per further connection, and the rule reads the same as it does for a
    /// single-connection publisher.
    ///
    /// At load it does one more thing: a `primary` beside one of these, or two
    /// of these, may state one credential, because several sessions of one venue
    /// account is what a partitioned upstream source is. See
    /// [`credential_may_be_shared_with`](Self::credential_may_be_shared_with),
    /// which is where the reasoning and the limit of it are.
    ///
    /// The fatality is what the role exists for. Each connection of a
    /// partitioned upstream carries instruments no other connection carries, so
    /// dropping its driver loses that subset entirely: those instruments stop
    /// updating, their last published values stay on the wire, and every other
    /// signal says the publisher is well — the surviving connections keep the
    /// `connection_state` of their own series at 1 and keep the aggregate busy
    /// under the idle guard. A [`Comparison`](Self::Comparison) connection has
    /// none of that exposure, because everything it carries arrives on the
    /// primary too.
    ///
    /// **It declares nothing about which instruments arrive where**, and cannot:
    /// every payload reaches one adapter, the adapter emits events, and no
    /// event carries the connection it arrived on. So there is no routing here,
    /// no instrument set, and no change to how an event reaches a feed — only
    /// which failures are fatal. A connection block has no `carries` key for
    /// that same reason, and this role is not one: `carries` named the feeds one
    /// connection's data reached, which is a claim about routing, and this names
    /// only what the runtime does when a connection is lost.
    UpstreamPartition,
}

impl SourceRole {
    /// Every role, in the order the tokens below are listed.
    pub const ALL: [Self; 3] = [Self::Primary, Self::Comparison, Self::UpstreamPartition];

    /// The token a document states, which [`TOKEN_LIST`](Self::TOKEN_LIST) is
    /// held to and which [`Source`]'s `Debug` prints.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Primary => "primary",
            Self::Comparison => "comparison",
            // `upstream-partition` rather than `partition`, because a partition
            // in this repository is a partition of the *published* set: a shard
            // names one, `Channel ID` carries it, and the glossary reserves the
            // word for it. This one is a partition of the upstream, which
            // `upstream source` is the glossary's qualified form for, and the
            // two are unrelated — a publisher may carry sixty-two shards over
            // one upstream connection or one shard over four of them.
            Self::UpstreamPartition => "upstream-partition",
        }
    }

    /// The tokens, for an error message.
    ///
    /// A literal so that it is a `&'static str` usable in a `thiserror` format
    /// string; held to [`ALL`](Self::ALL) by `dz-publisher-runtime`'s
    /// `tests/sources.rs::the_token_list_is_the_role_set`, because a role this
    /// build accepts and the refusal does not name is a role an operator cannot
    /// discover from the message.
    pub const TOKEN_LIST: &'static str = "primary, comparison, upstream-partition";

    /// Whether a fatal error on an upstream connection in this role ends the
    /// process.
    ///
    /// **The whole of what a role decides about a live run.** `Driver::run`
    /// returns only on
    /// [`IngressError::Fatal`](dz_ingress_core::IngressError::Fatal), which any
    /// non-retryable connect, send or receive operation on that connection can
    /// report — a per-connection configuration fault found at connect most of
    /// all, an invalid endpoint, a missing credential path or an unsupported
    /// scheme, and equally a message the transport cannot carry at all. So this
    /// is the answer to *does one connection's non-retryable fault take the
    /// publisher down with it?*
    ///
    /// `true` for a [`Primary`](Self::Primary), because the wire is fed from it,
    /// and for an [`UpstreamPartition`](Self::UpstreamPartition), because the
    /// instruments it carries arrive nowhere else and nothing else reports their
    /// loss. `false` for a [`Comparison`](Self::Comparison): everything it
    /// carries arrives on the primary too, so what its loss costs is the
    /// comparison, and `dz_publisher_ingress_connection_state` at 0 for that
    /// `connection` is the signal that says so.
    ///
    /// A total match rather than a `matches!`, so a role added to this set
    /// cannot take a default answer to this question.
    #[must_use]
    pub const fn fatal_error_ends_the_process(self) -> bool {
        match self {
            Self::Primary | Self::UpstreamPartition => true,
            Self::Comparison => false,
        }
    }

    /// Whether two enabled `[[source]]` blocks in these roles may state one
    /// credential.
    ///
    /// The credential rule lives in `dz_publisher_runtime::config` and refuses
    /// two enabled blocks when one's whole `credentials` table also appears in
    /// the other's — the copy-paste failure, a second block with a new endpoint
    /// and the credential nobody changed. This is the one pair of roles that
    /// says the second block is not that.
    ///
    /// `true` for a [`Primary`](Self::Primary) beside an
    /// [`UpstreamPartition`](Self::UpstreamPartition), either way round, and for
    /// two `UpstreamPartition`s. That is the shape a partitioned upstream source
    /// arrives in: several sessions of one venue account, the same `key_path` in
    /// every block, which is the only shape available to a venue that permits
    /// several sessions per credential and hands out one credential. Refusing it
    /// left that operator no way to start but to copy one key file to as many
    /// paths as there are connections, and the refusal's own advice — give each
    /// block its own credential, or disable one — was unactionable for them.
    ///
    /// **What makes the token trustworthy here is the edit it costs.** The
    /// copy-paste this exempts nothing from is a block duplicated and left
    /// alone, so it carries the role it was copied from: a duplicated
    /// `comparison` is still refused by the credential rule, and a duplicated
    /// `primary` by the one-primary count. To reach `true` an operator must
    /// change the one line whose only meaning is *this is a further deliberate
    /// connection to one upstream source, carrying instruments no other
    /// connection carries* — a statement about the deployment, and not a line
    /// nobody finished editing.
    ///
    /// `false` whenever either block is a [`Comparison`](Self::Comparison), and
    /// for two [`Primary`](Self::Primary) blocks. A block in either of those
    /// roles states that it carries the whole book, so a second one of them on
    /// one credential is exactly the copy-paste, and an operator who meant it
    /// has somewhere else to go: two accounts, or one block disabled. Two
    /// primaries never resolve anyway, and answering `false` keeps the
    /// credential refusal ahead of the primaries count for the block that was
    /// copied and left alone, which is the more specific of the two answers.
    ///
    /// **This claims nothing about the venue.** Whether one credential may hold
    /// several sessions is the venue's answer and is not in the document. A
    /// venue that permits one answers the second logon by evicting the first,
    /// and the symptom is `dz_publisher_ingress_reconnects_total{connection}`
    /// climbing on two connections together with
    /// `dz_publisher_ingress_connection_state{connection}` alternating between
    /// them. What this does is hand that one unknowable question to the venue,
    /// for the pair of roles whose document states that an operator already
    /// asked it, and keep at load every question the document itself answers.
    ///
    /// Symmetric, and a total match on the pair rather than a `matches!`, so a
    /// role added to this set cannot take a default answer to this question.
    #[must_use]
    pub const fn credential_may_be_shared_with(self, other: Self) -> bool {
        match (self, other) {
            (Self::Primary, Self::UpstreamPartition)
            | (Self::UpstreamPartition, Self::Primary)
            | (Self::UpstreamPartition, Self::UpstreamPartition) => true,
            (Self::Primary, Self::Primary)
            | (Self::Primary, Self::Comparison)
            | (Self::Comparison, Self::Primary)
            | (Self::Comparison, Self::Comparison)
            | (Self::Comparison, Self::UpstreamPartition)
            | (Self::UpstreamPartition, Self::Comparison) => false,
        }
    }

    /// Resolve a token.
    ///
    /// # Errors
    ///
    /// [`UnknownSourceRole`] naming the token and the set. The runtime turns it
    /// into `StartupError::UnknownSourceRole`, which is the variant with these
    /// two fields and always was.
    pub fn resolve(token: &str) -> Result<Self, UnknownSourceRole> {
        Self::ALL
            .iter()
            .copied()
            .find(|role| role.as_str() == token)
            .ok_or_else(|| UnknownSourceRole {
                token: token.to_owned(),
                supported: Self::TOKEN_LIST,
            })
    }
}

/// A `[[source]] role` token naming no role this build implements.
///
/// The fields are the ones `StartupError::UnknownSourceRole` carries, because
/// that is what this becomes; the message here is what a caller with no
/// startup error of its own would print.
#[derive(Debug, Clone, thiserror::Error)]
#[error("`[[source]] role = \"{token}\"` names no role: the roles are {supported}")]
pub struct UnknownSourceRole {
    /// What the document said.
    pub token: String,
    /// What it could have said.
    pub supported: &'static str,
}

/// `[adapter.replay]`: a fixture directory or an upstream object for an
/// offline run.
///
/// What `path` names decides the replay. A directory is one recording replayed
/// under the primary's connection, one payload per file in name order. A
/// regular file is an upstream object, the format the recorder writes, and
/// replays every connection it holds under the document's `[[source]]` names.
#[derive(Debug, Clone, Default, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ReplayConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub path: Option<PathBuf>,
}

/// A feed specification this build can emit.
///
/// A closed set and a total match, for the same reason
/// [`dz_ingress_core::Kind`] is: what makes a feed emittable is something being
/// able to compose, count and transmit its messages, and a value a
/// configuration can name that nothing composes is a value that resolves to
/// nothing at startup. Not `#[non_exhaustive]`, so a feed added here breaks
/// every match over this type — including `dz_publisher_runtime::run()`'s,
/// which is where the composing happens.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FeedSpec {
    /// `dz-edge-tob`: `Quote` and `Trade`, on the mktdata and refdata port
    /// roles.
    TopOfBook,
    /// `dz-edge-mbp`: `LevelUpdate` and `BookClear` on mktdata, the three
    /// snapshot message types on the snapshot port role, and `Trade` — which
    /// is byte-identical to top-of-book's, per the wire's cross-specification
    /// policy for `0x04`.
    MarketByPrice,
    /// `dz-edge-mbo`: `OrderAdd`, `OrderCancel`, `OrderExecute` and
    /// `OrderReduce` on mktdata, its own three snapshot message types on the
    /// snapshot port role, and the same `Trade` and `Liquidation` as the other
    /// two. A shard carries it or market-by-price, never both.
    MarketByOrder,
    /// `dz-edge-order-intent`: the five intent messages on mktdata, and
    /// reference data on refdata. No snapshot port role: the feed carries
    /// intent, not book state, and has no snapshot or replay.
    ///
    /// Not a depth feed, so it may sit on a shard beside top-of-book and one
    /// depth feed. Its `Channel ID` is 0, the one channel this version of its
    /// specification defines; the runtime refuses any other.
    OrderIntent,
    /// `dz-edge-perp-stats`: one `PerpStats` per perpetual per poll on
    /// mktdata, and reference data on refdata. No snapshot port role: each
    /// poll is a full pass, and the pass is the recovery.
    ///
    /// Alone on its shard, and perpetuals only: admission is per shard, so
    /// beside another feed either that feed loses every other asset class or
    /// this one is handed them. The runtime refuses a shard that names it
    /// with any other feed.
    PerpStats,
}

impl FeedSpec {
    /// Every specification, in the order an error message names them.
    pub const ALL: [Self; 5] = [
        Self::TopOfBook,
        Self::MarketByPrice,
        Self::MarketByOrder,
        Self::OrderIntent,
        Self::PerpStats,
    ];

    /// The specifications this build can emit, for an error message.
    ///
    /// A literal so that it is a `&'static str` usable in a `thiserror` format
    /// string; held to [`ALL`](Self::ALL) by `dz-publisher-runtime`'s
    /// `tests/feed_specs.rs::the_supported_list_is_the_specification_set`.
    pub const SUPPORTED: &'static str =
        "top-of-book, market-by-price, market-by-order, order-intent, perp-stats";

    /// The configuration token, which is the codec crate's own `Feed::NAME`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::TopOfBook => <TopOfBook as WireFeed>::NAME,
            Self::MarketByPrice => <MarketByPrice as WireFeed>::NAME,
            Self::MarketByOrder => <MarketByOrder as WireFeed>::NAME,
            Self::OrderIntent => <OrderIntent as WireFeed>::NAME,
            Self::PerpStats => <PerpStatsFeed as WireFeed>::NAME,
        }
    }

    /// The port roles a feed of this specification operates.
    ///
    /// Handed to the metrics crate, which pre-creates one child series per role
    /// — so passing a role this publisher does not operate would assert a
    /// channel that does not exist, and omitting one it does operate would
    /// leave a panel blank until the first datagram.
    #[must_use]
    pub const fn port_roles(self) -> &'static [PortRole] {
        match self {
            // Order-intent's two-port table: intents on mktdata, definitions
            // and the manifest on refdata. It holds no book, so there is
            // nothing to recover from a snapshot. Perp-stats' is the same
            // pair: each poll is a full pass, which is its recovery.
            Self::TopOfBook | Self::OrderIntent | Self::PerpStats => {
                &[PortRole::Mktdata, PortRole::Refdata]
            }
            // The third role is the whole difference at this level: a
            // subscriber to a depth feed holds a book that only exists because
            // it applied every message in order, so it needs somewhere to
            // recover from.
            Self::MarketByPrice | Self::MarketByOrder => {
                &[PortRole::Mktdata, PortRole::Refdata, PortRole::Snapshot]
            }
        }
    }

    /// Whether this specification carries a snapshot port role.
    #[must_use]
    pub const fn has_snapshot_port(self) -> bool {
        match self {
            Self::TopOfBook | Self::OrderIntent | Self::PerpStats => false,
            Self::MarketByPrice | Self::MarketByOrder => true,
        }
    }

    /// Resolve a `[[feed]] spec` token.
    ///
    /// The tokens are the codec crates' own `Feed::NAME` constants rather than
    /// literals here, so a configuration names a feed by the name the crate
    /// that implements it gives it, and the two cannot drift.
    ///
    /// # Errors
    ///
    /// [`UnsupportedFeedSpec`], naming what this build can emit. There is no
    /// default: a feed is not a thing to guess at, and the audit's misspelled
    /// section became the wrong transport precisely because something
    /// defaulted. The runtime turns it into
    /// `StartupError::UnsupportedFeedSpec`, which is the variant with these two
    /// fields and always was.
    pub fn resolve(token: &str) -> Result<Self, UnsupportedFeedSpec> {
        Self::ALL
            .into_iter()
            .find(|spec| spec.as_str() == token)
            .ok_or_else(|| UnsupportedFeedSpec {
                spec: token.to_owned(),
                supported: Self::SUPPORTED.to_owned(),
            })
    }
}

/// A `[[feed]] spec` token naming no feed specification this build can emit.
///
/// The fields are the ones `StartupError::UnsupportedFeedSpec` carries, because
/// that is what this becomes.
#[derive(Debug, Clone, thiserror::Error)]
#[error("`[[feed]] spec = \"{spec}\"` is not a feed this build emits: {supported}")]
pub struct UnsupportedFeedSpec {
    /// What the document said.
    pub spec: String,
    /// What it could have said.
    pub supported: String,
}

/// One upstream connection, resolved.
pub struct Source {
    /// The name, as every metric label carries it.
    ///
    /// # Why this is leaked, once, at startup
    ///
    /// [`ConnectionId`] holds a `&'static str` on purpose:
    /// `dz_publisher_ingress_connection_state` is pre-created at 0 for each
    /// declared name, which is what lets the `== 0` alert fire for a publisher
    /// whose upstream never came up at all — the case the metric most exists
    /// for. A name that only became known when a connection first succeeded
    /// would have no series until then, which is exactly the case that has to
    /// alert.
    ///
    /// The name now comes from the document, so that the file an operator reads
    /// and the label a dashboard groups by are one string. Reconciling those two
    /// facts costs one leak per configured source, before the metric registry
    /// exists and never again: it is bounded by the document, it happens once,
    /// and the alternatives are a label the file cannot state or a series that
    /// appears too late to be alerted on.
    pub connection: ConnectionId,
    /// Which transport carries it.
    pub kind: Kind,
    /// What this publisher does with it. Consumed at runtime for one decision:
    /// whether a fatal error on this connection ends the process. See
    /// [`SourceRole::fatal_error_ends_the_process`] and the runtime's
    /// `SourceSection`.
    pub role: SourceRole,
    /// The venue's own endpoint keys.
    pub upstream: toml::Table,
    /// The venue's own credential paths.
    pub credentials: toml::Table,
}

impl std::fmt::Debug for Source {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Source")
            .field("connection", &self.connection.as_str())
            .field("kind", &self.kind)
            .field("role", &self.role.as_str())
            .finish_non_exhaustive()
    }
}

impl Source {
    /// Whether this is a `primary`, which is the one thing the one-primary rule
    /// counts.
    ///
    /// Exactly the role and nothing else, so no role added to the set can
    /// satisfy or violate that rule: a partitioned upstream declares one
    /// `primary` and an `upstream-partition` per further connection, and the
    /// rule sees one primary as it does on a single-connection publisher.
    /// Which failures are fatal is a separate question, asked of
    /// [`SourceRole::fatal_error_ends_the_process`].
    #[must_use]
    pub const fn is_primary(&self) -> bool {
        matches!(self.role, SourceRole::Primary)
    }
}
