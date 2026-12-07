//! The two guards, and the one distinction that decides what each one measures.
//!
//! The publisher crates design states it in one sentence: *"Upstream liveness is
//! a property of the input connection and alone justifies a restart; feed
//! silence is a property of one channel's published set, and a channel whose
//! instruments are dormant is silent and healthy. Conflating them lets one quiet
//! channel restart every other."*
//!
//! So there are two silences and neither guard here measures the first one.
//! Upstream silence is `[ingress] idle_timeout`, it is measured by
//! [`dz_ingress_core::Driver`] against time since the last *payload*, and its
//! answer is a reconnect rather than an exit. What is left for this crate is the
//! part that is genuinely a publisher defect, and the part that is a publisher
//! that can no longer be trusted to describe itself.

use std::time::Duration;

use dz_adapter_core::Desync;
use dz_publisher_metrics::ExitReason;

/// Why the process is ending.
///
/// Three of the metrics crate's four [`ExitReason`] values. The fourth, `panic`,
/// is not a guard: nothing here decides it, and an exit recorded under it is one
/// a panic hook records on the way out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Exit {
    /// The upstream is delivering and nothing is reaching the wire. See
    /// [`IdleGuard`].
    IdleGuard,
    /// The publisher can no longer describe itself truthfully. See
    /// [`ConsistencyGuard`].
    ConsistencyGuard(Inconsistency),
    /// `SIGTERM` or `SIGINT`.
    Signal,
}

impl Exit {
    /// The `reason` label this exit is counted under.
    #[must_use]
    pub const fn reason(&self) -> ExitReason {
        match self {
            Self::IdleGuard => ExitReason::IdleGuard,
            Self::ConsistencyGuard(_) => ExitReason::ConsistencyGuard,
            Self::Signal => ExitReason::Signal,
        }
    }
}

impl std::fmt::Display for Exit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::IdleGuard => f.write_str(
                "the idle guard: the upstream is delivering and nothing is reaching the wire",
            ),
            Self::ConsistencyGuard(what) => write!(f, "the consistency guard: {what}"),
            Self::Signal => f.write_str("a signal"),
        }
    }
}

/// Upstream activity: whether a payload the adapter recognised has arrived.
///
/// Named rather than a bare `bool` so that the two arguments to
/// [`IdleGuard::check`] cannot be transposed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Upstream {
    Delivering,
    Silent,
}

/// The idle guard: **upstream in, nothing out**.
///
/// # What it does not measure, and why that is the whole design
///
/// Not *no datagrams on this channel*. A publisher heartbeats a quiet channel
/// precisely so that a subscriber can tell quiet from dead, and a channel whose
/// instruments are dormant is silent and healthy — a guard that ended the
/// process over that would restart a publisher every time a venue went quiet
/// overnight, and would restart the busy feeds along with the quiet one.
///
/// That leaves a gap this guard is the wrong instrument for: one feed of
/// several whose upstream has died, while a sibling keeps publishing and keeps
/// feeding this guard. What separates a *quiet* feed from a *dead* one is
/// whether its siblings share the silence, which is a comparison across
/// channels rather than a threshold on one — and a comparison whose window is
/// the venue's calendar rather than anything this process knows, so it belongs
/// in an alert expression and not in a guard that ends a process.
/// `dz_publisher_channel_last_published_timestamp_seconds{channel_id}` is what
/// makes the comparison writable; see
/// [`published`](Self::published).
///
/// Not *no upstream payloads* either. That silence is the transport's, it is
/// measured by the driver against `[ingress] idle_timeout`, and its answer is to
/// reconnect — which is a far cheaper and more specific action than ending the
/// process.
///
/// What is left is the conjunction, and the conjunction is unambiguous: the
/// upstream has delivered messages the adapter recognised inside the window, and
/// **not one of them produced a message that reached the wire**. That is not a
/// dormant venue and it is not a dead socket. It is a mapping that has stopped
/// producing, an instrument set that resolved to nothing, or a published set the
/// adapter is no longer holding handles for — and none of those recover without
/// a restart, which is why this one ends the process.
///
/// # Silence is measured from when the upstream resumed
///
/// An upstream that was silent for a whole window or more owed nothing for it: that
/// is the second condition of the conjunction, and a quiet venue is healthy. So
/// when a recognised message arrives after such a stretch, the window starts
/// again from that message rather than from the last publication before the
/// stretch. Without that, the first message after a long quiet period fires
/// the guard on the next tick, before the adapter has had the window to
/// publish anything for it. A venue whose calendar has a break in it — one
/// that lists nothing for two hours, then answers the next listing's
/// subscription with an empty book that publishes nothing — would end the
/// process once per break.
///
/// What this gives up is an upstream that delivers less than once a window
/// and never publishes: each message resumes the window, so it never fires.
/// That upstream is indistinguishable from a quiet venue by these two
/// timestamps alone, and a quiet venue is the case the guard must not fire on.
///
/// # Delivering means after the window, not only inside it
///
/// The upstream reads as delivering only for a message at least one window
/// after the instant the silence is counted from. A resume is rarely one
/// message: a venue answers a subscription with a burst, one snapshot per
/// listing, and the window starts at the burst's first message. Reading the
/// upstream as delivering from any message inside the last window would count
/// the burst's tail, so a tick one window after the burst's head, and within
/// its width, would fire on a venue that went quiet again after answering.
/// Asking for a message after the adapter's whole window is the conjunction
/// as it is meant: the upstream is *still* delivering once the adapter has
/// had its window, and nothing has been published. A publisher that is
/// failing is fed for as long as it fails, so this costs it at most the gap
/// to its next upstream message.
///
/// # Recording, and the two metrics that go with it
///
/// [`published`](Self::published) also sets
/// `dz_publisher_idle_guard_last_update_timestamp_seconds`, which is the series
/// an operator writes the staleness rule against. Its own HELP text asks for
/// that rule to be guarded on `dz_publisher_uptime_seconds`, because the gauge
/// is pre-created at 0 and `time() - 0` reads as an age of decades.
///
/// The same event sets
/// `dz_publisher_channel_last_published_timestamp_seconds{channel_id}` for the
/// channel that carried the message. That series is the one a multi-feed
/// publisher's silence is visible in: the process-wide gauge above answers
/// *has this publisher published*, and a publisher whose busy feed is
/// publishing answers yes whatever its siblings are doing.
#[derive(Debug, Clone)]
pub struct IdleGuard {
    window: Duration,
    /// Monotonic, never wall: a time daemon stepping the wall clock backwards
    /// would fire this on a healthy publisher.
    last_upstream_ns: Option<u64>,
    last_published_ns: Option<u64>,
    /// When the upstream last resumed after a silence of a whole window or more. See
    /// *Silence is measured from when the upstream resumed*.
    resumed_ns: Option<u64>,
    /// When the window started counting for a publisher that has published
    /// nothing yet. Startup is not silence: an adapter that has not received
    /// its first payload has nothing to have failed to publish.
    started_ns: Option<u64>,
}

impl IdleGuard {
    /// A guard over `[[feed]] idle_guard`.
    #[must_use]
    pub const fn new(window: Duration) -> Self {
        Self {
            window,
            last_upstream_ns: None,
            last_published_ns: None,
            resumed_ns: None,
            started_ns: None,
        }
    }

    /// An upstream message the adapter recognised.
    ///
    /// This and not the driver's byte count, deliberately: bytes off a socket
    /// include keepalives and acknowledgements, and a payload the adapter did
    /// not recognise is not data it was ever going to publish something for. A
    /// recognised message is, which is what makes the conjunction below mean
    /// what it says.
    ///
    /// One that arrives after a silence of a whole window or more — a silence
    /// [`check`](Self::check) reads as [`Upstream::Silent`] — restarts the
    /// window from here. Before the first message, the silence is counted from
    /// when the window started: a publication the adapter made from its
    /// listings alone, with nothing from the upstream behind it.
    pub fn upstream(&mut self, now_ns: u64) {
        let silent_since = self.last_upstream_ns.or(self.started_ns);
        self.started_ns.get_or_insert(now_ns);
        if silent_since.is_some_and(|since| now_ns.saturating_sub(since) >= self.window_ns()) {
            self.resumed_ns = Some(now_ns);
        }
        self.last_upstream_ns = Some(now_ns);
    }

    fn window_ns(&self) -> u64 {
        u64::try_from(self.window.as_nanos()).unwrap_or(u64::MAX)
    }

    /// A message reached the wire.
    ///
    /// Which channel carried it is not this guard's question — the conjunction
    /// it measures is the process's — and it is
    /// [`Publisher::published`](crate::Publisher)'s, which records this and the
    /// per-channel gauge from one place.
    pub fn published(&mut self, now_ns: u64) {
        self.started_ns.get_or_insert(now_ns);
        self.last_published_ns = Some(now_ns);
    }

    /// The Unix timestamp of the last publication, for the gauge. `None` until
    /// there has been one.
    #[must_use]
    pub const fn last_published_ns(&self) -> Option<u64> {
        self.last_published_ns
    }

    /// Whether the guard has fired, and what the upstream was doing.
    ///
    /// Returns [`Exit::IdleGuard`] only for the conjunction: the publish
    /// silence has reached the window **and** the upstream delivered inside it,
    /// with a message at least one window after the silence began. The publish
    /// silence is counted from the last publication, or from when the upstream
    /// last resumed after a silence of a whole window or more, if that is later.
    /// Every other combination is a publisher this guard has nothing to say
    /// about.
    #[must_use]
    pub fn check(&self, now_ns: u64) -> Option<Exit> {
        let window_ns = self.window_ns();
        // Before the first upstream message there is no window: a publisher
        // waiting on its first connect has published nothing and owes nothing.
        let published = self.last_published_ns.or(self.started_ns)?;
        // Nor is a publication from before a silent upstream resumed: the
        // window is the later of the two.
        let since = published.max(self.resumed_ns.unwrap_or(0));
        if now_ns.saturating_sub(since) < window_ns {
            return None;
        }
        // Delivering inside the last window, and after the adapter's own: a
        // message from the window's start (a resume's burst) is not one the
        // adapter has had its window for.
        let upstream = match self.last_upstream_ns {
            Some(last)
                if now_ns.saturating_sub(last) < window_ns
                    && last.saturating_sub(since) >= window_ns =>
            {
                Upstream::Delivering
            }
            _ => Upstream::Silent,
        };
        match upstream {
            Upstream::Delivering => Some(Exit::IdleGuard),
            // The venue has gone quiet. Healthy, and the transport's own idle
            // timeout is what decides whether the *connection* is still there.
            Upstream::Silent => None,
        }
    }
}

/// What the consistency guard found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Inconsistency {
    /// A transmitter whose failure scope says the publisher is dark has been
    /// dropped from its fan-out.
    ///
    /// The fan-out absorbs a member's failure rather than propagating it,
    /// because above it sits the only code that advances `Sequence Number` and
    /// a caller acting on a member's refusal acts on behalf of every member
    /// that took the datagram. So the dropped essential member is *exposed*
    /// instead, for a guard to read between ticks rather than mid-datagram — a
    /// process that exits inside a fan-out leaves a partial delivery no
    /// subscriber can reason about.
    EgressDark { sink: String },

    /// The upstream transport is not usable as configured.
    ///
    /// `IngressError::Fatal` — an endpoint that is not one, a credential path
    /// that is not there, a scheme the transport does not speak — which the
    /// driver reports rather than retrying, because retrying cannot fix it.
    ///
    /// Counted as an inconsistency rather than given a reason of its own,
    /// and the argument is not a shrug: the closed `ExitReason` set has no
    /// fourth guard, and this *is* the publisher no longer able to describe
    /// itself truthfully. A process with no upstream at all that keeps
    /// heartbeating a channel and republishing a `Valid` manifest is publishing
    /// exactly one untrue thing, continuously.
    UpstreamUnusable { detail: String },

    /// The reference-data state directory has stopped being writable.
    ///
    /// The registry stops minting on its own and says so; whether the process
    /// should end is documented there as the runtime's decision, and this is
    /// the decision. It ends: a publisher that cannot persist an `Instrument
    /// ID` publishes definitions whose IDs resolve to nothing after the next
    /// restart, and the next restart is the one thing nobody schedules.
    StateUnpersistable { detail: String },

    /// The adapter no longer trusts any of its book: every instrument on
    /// every shard. See [`EventSink::book_lost`](dz_adapter_core::EventSink::book_lost).
    ///
    /// The wire requires a channel-wide loss to restart the session under a
    /// new `Reset Count` rather than emit an `InstrumentReset` per
    /// instrument. The era is the process: the sequencers, both lowerings,
    /// the owed list, the holds and the batch counters all assume one. So the
    /// answer is the consistency guard's exit, and the supervisor's restart
    /// begins the new era on every port of every feed. It ends every shard of
    /// the process, not only the one whose book was lost.
    BookLost { reason: Desync },

    /// An instrument's `Per-Instrument Seq` on a market-by-order channel has
    /// reached `u32::MAX`, and its next order delta had no number to take.
    ///
    /// The lowering refuses the delta rather than repeat the number, because
    /// a subscriber discards a repeated number as a duplicate. So the book
    /// cannot go on in this era, and nothing short of a new era fixes it: a
    /// reset and a recovery snapshot keep the series where it is. The channel
    /// sends nothing more, its teardown included, so no delta for any other
    /// instrument follows the one that was refused. The supervisor's restart
    /// begins the new era, as for [`Self::BookLost`].
    SequenceExhausted { channel_id: u8, instrument_id: u32 },
}

impl std::fmt::Display for Inconsistency {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::UpstreamUnusable { detail } => write!(
                f,
                "the upstream transport is not usable as configured: {detail}"
            ),
            Self::EgressDark { sink } => write!(
                f,
                "the transmitter `{sink}` is no longer being sent to, and its failure darkens \
                 this publisher"
            ),
            Self::StateUnpersistable { detail } => write!(
                f,
                "the reference-data state directory is no longer writable: {detail}"
            ),
            Self::BookLost { reason } => {
                let why = match reason {
                    Desync::Unspecified => "for a reason it did not state",
                    Desync::VenueResync => "because the venue resynchronised it",
                    Desync::UpstreamGap => "because it saw a gap in its upstream",
                };
                write!(
                    f,
                    "the adapter lost its whole book {why}; every channel ends so the restart \
                     begins a new era"
                )
            }
            Self::SequenceExhausted {
                channel_id,
                instrument_id,
            } => write!(
                f,
                "instrument {instrument_id} on market-by-order channel {channel_id} has used \
                 every Per-Instrument Seq in this era; the channel ends so the restart begins a \
                 new era"
            ),
        }
    }
}

/// The consistency guard: the publisher can no longer describe itself
/// truthfully.
///
/// Two conditions, both read between ticks, both of them a state the publisher
/// cannot recover from in place. It is a type rather than two `if`s at the call
/// site so that the first finding is the one reported: a dark transmitter and an
/// unwritable state directory arriving in the same tick are one incident, and
/// the second is usually the consequence.
#[derive(Debug, Clone, Default)]
pub struct ConsistencyGuard {
    found: Option<Inconsistency>,
}

impl ConsistencyGuard {
    #[must_use]
    pub const fn new() -> Self {
        Self { found: None }
    }

    /// Record a finding, keeping the first.
    pub fn found(&mut self, what: Inconsistency) {
        if self.found.is_none() {
            self.found = Some(what);
        }
    }

    /// The finding, if there is one.
    #[must_use]
    pub const fn finding(&self) -> Option<&Inconsistency> {
        self.found.as_ref()
    }

    /// Whether the guard has fired.
    #[must_use]
    pub fn check(&self) -> Option<Exit> {
        self.found.clone().map(Exit::ConsistencyGuard)
    }
}
