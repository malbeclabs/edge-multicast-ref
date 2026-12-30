//! Replay: recorded upstream bytes in place of a live venue.
//!
//! `[adapter.replay]` exists so that the one path a venue's `main` actually
//! calls can be exercised end to end without a network — the real config, the
//! real registry, the real adapter, the real lowering, the real sockets, and
//! recorded upstream bytes in place of a live venue.
//!
//! # Why a replay is an `Input` and not something new
//!
//! Because a replay *is* a transport: it produces payloads and knows nothing
//! about what they mean. Making it anything else would have put a second way to
//! reach an adapter beside the one the boundary defines, and then two paths to
//! keep in step. The adapter cannot tell the difference, which is the property
//! that makes the exercise worth anything.
//!
//! # Two shapes
//!
//! What `[adapter.replay] path` names decides the shape:
//!
//! - **A directory** is [`ReplayInput`]: every file one payload, in name order,
//!   under the primary's connection, stamped by the host clock. One connection,
//!   however many `[[source]]` blocks a document declares: a fixture directory
//!   is one recording, and replaying it once per block would publish every
//!   payload as many times as there are enabled blocks. So nothing that turns on
//!   *which* connection delivered a payload is exercised by it.
//! - **A regular file** is a [`Recording`]: an upstream object, the format the
//!   recorder writes, holding every connection's payloads with their receive
//!   stamps and the connects and disconnects between them. Every connection
//!   replays under the `[[source]]` name it was recorded under.
//!   [`Recording::steps`] is the single statement of the order it replays in:
//!   opening connects, the recorded steps in the order they were written,
//!   ticks from [`RecordedTicks`] starting at the first
//!   payload's stamp, the tail, and the closing disconnects.
//!
//! # Why a recording has a cursor
//!
//! Drivers polled in turn interleave their payloads in the order they are
//! woken, which is the scheduler's order and not the recording's. So every
//! [`RecordingInput`] and the [`RecordedTickSource`] take their turn from one
//! shared cursor over the steps, and a step is released only to its owner. The
//! adapter then sees one sequence of calls per recording on every run. The
//! drivers read [`RecordedClock`], so backoffs and `poll_upstream` run on
//! recorded time too, and the tick hands the adapter's hook recorded time and
//! polls listings once per second of it. A
//! recording runs the inline loop, [`crate::inline`]'s, and never worker
//! threads, whose order across a queue no recording can fix.
//!
//! # What a venue has to link for it
//!
//! `[ingress] kind = "uds"` resolves only in a binary that links the transport
//! marker for it, because [`Kind::is_linked`](dz_ingress_core::Kind) is what
//! keeps a configuration file from naming a transport the binary does not
//! contain. Those markers are turned on by whoever assembles the binary, not
//! by this crate, so a venue whose `main` wants a replay run depends on
//! `dz-ingress-core` with `features = ["uds"]` — a dev dependency is enough
//! when, as here, the replay is only ever an example or a test. Without it
//! startup refuses and names what the binary does link, which is the honest
//! failure and not an obvious one to read the first time.
//!
//! `BRINGING-UP-A-FEED.md` states both shapes for a venue planning an offline
//! proof, the exit code a spent recording produces included.

use std::fs::File;
use std::future::Future;
use std::io::{BufReader, Read};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use dz_adapter_core::{
    ConnectionId, DisconnectReason, RecordedTicks, RECORDED_TICK_TAIL, TICK_INTERVAL,
};
use dz_ingress_core::{BoxFuture, IngressError, Input, Received, StampSource, UpstreamMessage};
use dz_recorder_upstream::{
    RecvTsKindLabel, UpstreamConnection, UpstreamFormatError, UpstreamObjectReader, UpstreamRecord,
};
use thiserror::Error;
use tokio::time::{Instant, Sleep};

use crate::inline::TickSource;
use crate::publisher::LISTING_POLL;
use crate::run::{Listings, Snapshots, Tick};

/// One recorded upstream payload.
struct Recorded {
    /// The file's own name, so a run can say what it replayed rather than how
    /// many bytes it read.
    name: String,
    bytes: Vec<u8>,
}

/// How long a replay waits before its first payload. See
/// [`ReplayInput::connect`].
const SETTLE: Duration = Duration::from_millis(1_500);

/// A transport that hands over recorded payloads, in name order, once.
pub struct ReplayInput {
    connection: ConnectionId,
    payloads: Vec<Recorded>,
    /// How many have been handed over. A replay does not loop: a second pass
    /// over the same payloads would fold the same deltas into the venue's book
    /// twice, and a book that applied one delta twice is not a book any
    /// subscriber would have.
    at: usize,
    /// What the adapter wrote to the upstream sink. Kept rather than discarded
    /// so a replay can report that the subscriptions were composed, which is
    /// the one thing about `on_connected` an offline run can still check.
    sent: Vec<String>,
}

impl ReplayInput {
    /// Read every file directly under `dir`, in name order.
    ///
    /// **Name order is the assumption**, and it is the one to know about: a
    /// recorder that wrote `9.json` and `10.json` replays them in the order a
    /// string comparison gives, not the order they arrived. Zero-pad, or
    /// number them so that the two orders agree.
    ///
    /// Subdirectories are ignored rather than walked, so a fixture directory
    /// can hold a `README` beside its payloads without the reader having to
    /// know which is which — and a directory holding no files at all is an
    /// error rather than a run that publishes nothing and exits cleanly.
    ///
    /// # Errors
    ///
    /// [`IngressError::Fatal`] for a directory that cannot be read or holds no
    /// payload. Fatal rather than retryable: no amount of reconnecting will put
    /// a file there, and the driver stops instead of spinning.
    pub fn open(connection: ConnectionId, dir: &Path) -> Result<Self, IngressError> {
        let fatal = |detail: String| IngressError::Fatal { detail };

        let mut entries: Vec<PathBuf> = std::fs::read_dir(dir)
            .map_err(|e| fatal(format!("{}: {e}", dir.display())))?
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .filter(|path| path.is_file())
            .collect();
        entries.sort();

        let payloads: Vec<Recorded> = entries
            .iter()
            .map(|path| {
                std::fs::read(path)
                    .map(|bytes| Recorded {
                        name: path
                            .file_name()
                            .unwrap_or_default()
                            .to_string_lossy()
                            .into_owned(),
                        bytes,
                    })
                    .map_err(|e| fatal(format!("{}: {e}", path.display())))
            })
            .collect::<Result<_, _>>()?;

        if payloads.is_empty() {
            return Err(fatal(format!(
                "{} holds no payload to replay",
                dir.display()
            )));
        }

        Ok(Self {
            connection,
            payloads,
            at: 0,
            sent: Vec::new(),
        })
    }

    /// How many payloads are waiting.
    #[must_use]
    pub fn remaining(&self) -> usize {
        self.payloads.len().saturating_sub(self.at)
    }

    /// What the adapter wrote upstream, in order.
    #[must_use]
    pub fn sent(&self) -> &[String] {
        &self.sent
    }

    /// The payloads this will replay, in the order it will replay them.
    ///
    /// For the line a run prints: a replay that read the wrong directory, or
    /// read it in the wrong order, is a thing to see rather than infer from the
    /// events that followed.
    #[must_use]
    pub fn names(&self) -> Vec<&str> {
        self.payloads.iter().map(|p| p.name.as_str()).collect()
    }
}

impl Input for ReplayInput {
    fn connection(&self) -> ConnectionId {
        self.connection
    }

    fn connect(&mut self, _timeout: Duration) -> BoxFuture<'_, Result<(), IngressError>> {
        Box::pin(async move {
            // **A recording has no handshake, and that is a problem.** A live
            // connection spends time — a socket, a TLS negotiation, an
            // authentication, a subscription answered — and the publisher
            // spends it publishing reference data. A replay yields its first
            // payload in microseconds, so the first market-data messages go out
            // before any `InstrumentDefinition` has, and a subscriber holds a
            // quote for an `Instrument ID` it cannot resolve. That is not a
            // defect in the replay: it is the ordering a live feed gets for
            // free, and an offline run has to buy.
            //
            // So the connection settles first. Long enough for the definition
            // cycle to have published at least once at any cadence an operator
            // would configure, and paid once per run rather than per payload.
            tokio::time::sleep(SETTLE).await;
            // A replay connects once and does not reconnect: the payloads it
            // holds are already spent when they run out, and re-establishing
            // would mean replaying them, which is the one thing that must not
            // happen. So a second connect is refused rather than silently
            // rewinding.
            if self.at > 0 {
                return Err(IngressError::Fatal {
                    detail: "a replay does not reconnect; its payloads are spent".to_string(),
                });
            }
            Ok(())
        })
    }

    fn send<'a>(
        &'a mut self,
        message: UpstreamMessage<'a>,
    ) -> BoxFuture<'a, Result<(), IngressError>> {
        Box::pin(async move {
            // There is nowhere to send it, and that is not a failure: what the
            // adapter writes on connect is a subscription, and a recording
            // already contains whatever the venue sent in answer to one. It is
            // kept so a run can report that it was composed.
            self.sent.push(match message {
                UpstreamMessage::Text(text) => text.to_string(),
                UpstreamMessage::Binary(bytes) => format!("{} binary bytes", bytes.len()),
            });
            Ok(())
        })
    }

    fn recv<'a>(
        &'a mut self,
        _budget: Option<Duration>,
    ) -> BoxFuture<'a, Result<Received<'a>, IngressError>> {
        Box::pin(async move {
            let Some(payload) = self.payloads.get(self.at) else {
                // The recording is finished, and that ends the run rather than
                // idling: an offline run that sat idle after its last payload
                // would report the idle guard, which says nothing about the
                // replay and everything about there being no more of it.
                return Err(IngressError::Ended {
                    reason: DisconnectReason::RemoteClose,
                    detail: format!("the recording's {} payloads are spent", self.payloads.len()),
                });
            };
            self.at += 1;
            // A line per payload, because an offline run's whole value is
            // knowing which recorded bytes produced which messages — and a
            // replay that stopped early is otherwise indistinguishable from a
            // publisher that dropped everything after the first.
            eprintln!(
                "  replayed {} ({} bytes), {} left",
                payload.name,
                payload.bytes.len(),
                self.payloads.len() - self.at
            );
            // No timestamp of our own: a recording carries the venue's clock in
            // its own bytes, and a receive stamp invented here would be this
            // process's wall clock pretending to be a subscriber's.
            Ok(Received::Payload {
                bytes: &payload.bytes,
                ts_ns: None,
            })
        })
    }

    fn shutdown(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

/// The longest window a recording may span, from its smallest stamp to its
/// largest.
///
/// A replay ticks through every `TICK_INTERVAL` of its window and skips none,
/// because nothing above the adapter can know which ticks change its state.
/// So the window is bounded instead: 24 hours is 8.64 million ticks. No
/// recorder writes a longer window, and one stamp from a clock read before
/// the host synced, near 1970, would otherwise mean about 1.8e11 of them.
pub const MAX_REPLAY_WINDOW: Duration = Duration::from_secs(24 * 60 * 60);

/// The four bytes at the front of a zstd frame.
///
/// The recorder publishes objects compressed by default, and this crate does
/// not link `zstd`, so a compressed object is refused by its magic with an
/// error that says how to decompress it, rather than as "not an upstream
/// object", which would send an operator looking for the wrong file.
const ZSTD_MAGIC: [u8; 4] = [0x28, 0xB5, 0x2F, 0xFD];

/// Why a recording cannot be replayed.
///
/// Each message reads after "the replay recording `<path>` cannot be used: ",
/// and says what to change.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ReplayError {
    /// The file could not be read: missing, unreadable, or not a regular
    /// file.
    #[error("it cannot be read: {cause}")]
    Read {
        #[source]
        cause: std::io::Error,
    },

    /// The file is a zstd frame, as the recorder publishes objects by default.
    #[error("it is zstd-compressed; decompress it with `zstd -d` first")]
    Compressed,

    /// The file is not an upstream object this build can read.
    #[error("it is not an upstream object this build can read: {cause}")]
    Format {
        #[source]
        cause: UpstreamFormatError,
    },

    /// The object's connections and the document's are different sets.
    ///
    /// A recorded connection the document does not declare has no
    /// `ConnectionId` to replay under, and a declared one the object lacks
    /// would replay as a connection that never came up, which reads exactly
    /// like an upstream that is down. Both sides are named, sorted, as
    /// `StartupError::SourcesDisagree` names them.
    #[error(
        "the object's connections and the document's are different sets: recorded \
         {recorded}; declared {declared}; declare one `[[source]]` block per recorded \
         connection, under the name the recording uses"
    )]
    ConnectionsDisagree { recorded: String, declared: String },

    /// A `connected` record on a connection that is already up.
    #[error(
        "record {record} says `{connection}` connected while it was already up; \
         the object was written by a recorder that lost track of the connection, \
         so cut the window before this record"
    )]
    ConnectedTwice { connection: String, record: u64 },

    /// A message or a `disconnected` record on a connection that is down.
    #[error(
        "record {record} is on `{connection}` while it is disconnected; \
         the object was written by a recorder that lost track of the connection, \
         so cut the window before this record"
    )]
    RecordWhileDisconnected { connection: String, record: u64 },

    /// The object holds no message, as an empty fixture directory is refused.
    #[error("it holds no message to replay; record a window with traffic in it")]
    NoPayload,

    /// The object's stamps span more than [`MAX_REPLAY_WINDOW`].
    #[error(
        "its stamps run from {smallest_ns} to {largest_ns} ns since the Unix epoch, \
         more than the {bound_hours} hours a replay ticks through; cut a shorter \
         window, and look for a record stamped by a clock that was not yet synced",
        bound_hours = MAX_REPLAY_WINDOW.as_secs() / 3600
    )]
    WindowTooLong { smallest_ns: u64, largest_ns: u64 },
}

/// One step of a recording's replay, in [`Recording::steps`] order.
///
/// Every stamp is the recorded receive stamp, in nanoseconds since the Unix
/// epoch, so a replay's time is the recording's and not this host's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    /// `connection` comes up.
    Connected {
        connection: ConnectionId,
        at_ns: u64,
    },
    /// `connection` delivers the payload [`Recording::payload`] holds at
    /// index `payload`.
    Payload {
        connection: ConnectionId,
        at_ns: u64,
        payload: usize,
    },
    /// `connection` ends, for `reason`.
    Disconnected {
        connection: ConnectionId,
        at_ns: u64,
        reason: DisconnectReason,
    },
    /// The runtime's tick, at a recorded time from
    /// [`RecordedTicks`].
    Tick { at_ns: u64 },
}

impl Step {
    /// The step's stamp.
    #[must_use]
    pub const fn at_ns(&self) -> u64 {
        match *self {
            Self::Connected { at_ns, .. }
            | Self::Payload { at_ns, .. }
            | Self::Disconnected { at_ns, .. }
            | Self::Tick { at_ns } => at_ns,
        }
    }
}

/// An upstream object read and checked against the declared connections,
/// ready to replay.
///
/// **The order is a pure function of the object and the declared names**, so
/// one recording gives the adapter one sequence of calls on every run. The
/// steps, in order, where `t0` is the first payload's stamp:
///
/// 1. **Opening connects.** A `Connected` at `t0` for
///    every connection that starts the window up, in declared order. A
///    connection starts up unless its first record is `connected`.
/// 2. **Recorded steps, in record order.** Every record, in the order the
///    object holds them, whatever their stamps say. The format fixes that
///    order at the writer: records are in the order the transport yielded
///    them (`UPSTREAM-OBJECT-FORMAT.md`, "A record"), and the venue
///    derivation reads them in that order too, so one object reaches an
///    adapter in one order whichever tool reads it. Neither a merge by stamp
///    nor a sort is used. Stamps of different kinds disagree: a connection
///    stamped by the kernel and read late beside one stamped by the
///    application can be written `a1`@105, `b1`@110, `a2`@100, and a merge by
///    stamp gives `a1`, `a2`, `b1`, an order neither the live run nor the
///    derivation saw. A tool that writes one object from several captures
///    orders them as it writes, and that order is then the object's.
/// 3. **Ticks.** The `Tick` steps come from one
///    [`RecordedTicks`], the one definition
///    of when an offline run ticks. **The grid starts at `t0`**, the first
///    payload's stamp, which is where the re-lowering's grid starts, so one
///    object ticks on one grid in both places. Connection steps before the
///    first payload get no ticks. From the first payload on, every recorded
///    step's stamp is fed to it in record order. So ticks fall at
///    `t0 + k * TICK_INTERVAL`, a tick at exactly a step's stamp comes
///    before that step, and a step stamped below the last tick gets none:
///    ticks never go backwards. After the last recorded
///    step, the ticks through the largest stamp plus
///    [`RECORDED_TICK_TAIL`] follow, so a
///    unit an adapter held at the end of the recording is released. Ticks are
///    produced as they are asked for, not stored: an hour of silence is
///    360,000 of them.
/// 4. **Closing ends.** A `Disconnected` with reason `remote_close` at the
///    largest stamp for every connection still up after its last record, in
///    declared order, after the tail.
pub struct Recording {
    /// The declared connections, in declared order.
    connections: Vec<ConnectionId>,
    /// Each declared connection's stamp source, as the object's header states
    /// it.
    stamp_sources: Vec<StampSource>,
    /// Each declared connection's payload count.
    payload_counts: Vec<usize>,
    /// Every message's bytes, in object order. [`Step::Payload`] indexes this.
    payloads: Vec<Vec<u8>>,
    /// Declared indices of the connections up at the window's start.
    opening: Vec<usize>,
    /// The recorded steps, in record order, without ticks.
    recorded: Vec<Step>,
    /// Declared indices of the connections still up after their last record.
    closing: Vec<usize>,
    /// `t0`: the first payload's stamp. Defined here and read everywhere a
    /// replay needs a start: the tick grid starts at it, the opening
    /// connects and the startup listings poll stand at it, and
    /// [`RecordedClock`] reads it before the first step. The first payload
    /// and not the first record, because the re-lowering reads payloads only
    /// and starts its grid at the first one: started at a connection record,
    /// the two offline runs of one object would tick on two grids. Not the
    /// smallest stamp: in record order a later record can be stamped
    /// earlier, and a grid started there would tick for time the replay has
    /// not reached.
    t0_ns: u64,
    /// The position in `recorded` of the first payload. The steps before it
    /// are connection steps, and get no ticks.
    first_payload: usize,
    smallest_ns: u64,
    last_ns: u64,
}

impl Recording {
    /// Read and check an upstream object against the declared connections.
    ///
    /// The whole window is read before the first step, because the replay
    /// checks all of it first. It is read as a stream: only each payload's
    /// bytes are kept, so a window costs its payloads once and not the object
    /// twice.
    ///
    /// # Errors
    ///
    /// [`ReplayError`]: the path is not a regular file, the file cannot be
    /// read or is compressed, it is not an upstream object, or it fails a
    /// check [`from_records`](Self::from_records) makes.
    pub fn open(path: &Path, declared: &[ConnectionId]) -> Result<Self, ReplayError> {
        let read = |cause| ReplayError::Read { cause };
        // Before the open: opening a FIFO waits for a writer, and a character
        // device such as `/dev/zero` never ends.
        if !std::fs::metadata(path).map_err(read)?.is_file() {
            return Err(read(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "not a regular file",
            )));
        }
        let mut file = BufReader::new(File::open(path).map_err(read)?);
        // The first four bytes tell a zstd frame from an object, and are then
        // handed back to the reader ahead of the rest.
        let mut magic = Vec::with_capacity(ZSTD_MAGIC.len());
        (&mut file)
            .take(ZSTD_MAGIC.len() as u64)
            .read_to_end(&mut magic)
            .map_err(read)?;
        if magic == ZSTD_MAGIC {
            return Err(ReplayError::Compressed);
        }
        let format = |cause| ReplayError::Format { cause };
        let mut reader =
            UpstreamObjectReader::open(path.display().to_string(), magic.as_slice().chain(file))
                .map_err(format)?;
        let mut builder = Builder::new(reader.connections(), declared)?;
        while let Some(record) = reader.next_record().map_err(format)? {
            builder.push(record)?;
        }
        builder.finish()
    }

    /// The same from records already in memory, for tests.
    ///
    /// # Errors
    ///
    /// [`ReplayError::ConnectionsDisagree`] when the header's names and the
    /// declared names are different sets; [`ReplayError::ConnectedTwice`] and
    /// [`ReplayError::RecordWhileDisconnected`] when a record contradicts its
    /// connection's state, naming its 0-based position;
    /// [`ReplayError::NoPayload`] when there is no message;
    /// [`ReplayError::WindowTooLong`] when its stamps span more than
    /// [`MAX_REPLAY_WINDOW`].
    pub fn from_records<'a>(
        header: &[UpstreamConnection],
        records: impl IntoIterator<Item = UpstreamRecord<'a>>,
        declared: &[ConnectionId],
    ) -> Result<Self, ReplayError> {
        let mut builder = Builder::new(header, declared)?;
        for record in records {
            builder.push(record)?;
        }
        builder.finish()
    }

    /// The steps, ticks included, in replay order.
    #[must_use]
    pub fn steps(&self) -> Steps<'_> {
        Steps {
            recording: self,
            order: Order::new(self),
        }
    }

    /// One input per declared connection, in declared order, the clock their
    /// drivers use, and the ticks the loop waits on. All share one cursor
    /// over [`steps`](Self::steps).
    ///
    /// Run them in the inline loop, never on worker threads: the cursor
    /// advances when a step is taken, which is sound only because nothing
    /// else in the task runs between a driver's `recv` returning and its
    /// `on_payload` call.
    #[must_use]
    pub fn into_parts(self) -> (Vec<RecordingInput>, RecordedClock, RecordedTickSource) {
        let recording = Arc::new(self);
        let mut order = Order::new(&recording);
        let head = order.next(&recording);
        let n = recording.connections.len();
        let cursor = Arc::new(Mutex::new(Cursor {
            recording: Arc::clone(&recording),
            order,
            head,
            wakers: vec![None; n],
            tick_waker: None,
            latest_ns: recording.t0_ns,
            settle_until: None,
            up: vec![false; n],
            passed_over: vec![None; n],
            passed_over_total: 0,
            payloads_taken: 0,
        }));
        let inputs = recording
            .connections
            .iter()
            .enumerate()
            .map(|(index, &connection)| RecordingInput {
                cursor: Arc::clone(&cursor),
                recording: Arc::clone(&recording),
                index,
                connection,
                sent: Vec::new(),
            })
            .collect();
        let clock = RecordedClock {
            cursor: Arc::clone(&cursor),
        };
        let ticks = RecordedTickSource {
            cursor,
            wall_due: None,
            last_was_wall: false,
            sleep: None,
            listed_ns: recording.t0_ns,
        };
        (inputs, clock, ticks)
    }

    /// The declared connections, in declared order.
    #[must_use]
    pub fn connections(&self) -> &[ConnectionId] {
        &self.connections
    }

    /// The bytes of the payload a [`Step::Payload`] names.
    ///
    /// # Panics
    ///
    /// When `index` is not one a step of this recording named.
    #[must_use]
    pub fn payload(&self, index: usize) -> &[u8] {
        &self.payloads[index]
    }

    /// How many payloads `connection` delivers, or `None` for a connection
    /// this recording does not declare.
    #[must_use]
    pub fn payload_count(&self, connection: ConnectionId) -> Option<usize> {
        let index = self.connections.iter().position(|c| *c == connection)?;
        Some(self.payload_counts[index])
    }

    /// How `connection`'s payloads were stamped, as the object's header
    /// states it, or `None` for a connection this recording does not declare.
    #[must_use]
    pub fn stamp_source(&self, connection: ConnectionId) -> Option<StampSource> {
        let index = self.connections.iter().position(|c| *c == connection)?;
        Some(self.stamp_sources[index])
    }

    /// The smallest and the largest stamp in the object.
    #[must_use]
    pub const fn window(&self) -> (u64, u64) {
        (self.smallest_ns, self.last_ns)
    }
}

/// The steps of a [`Recording`], in replay order. See [`Recording`] for the
/// order.
pub struct Steps<'a> {
    recording: &'a Recording,
    order: Order,
}

impl Iterator for Steps<'_> {
    type Item = Step;

    fn next(&mut self) -> Option<Step> {
        self.order.next(self.recording)
    }
}

/// Where a walk over a [`Recording`]'s steps stands: the state of [`Steps`],
/// held apart from the borrow so that the replay's cursor, which owns its
/// recording, walks the same order with the same code.
#[derive(Debug, Clone)]
struct Order {
    phase: Phase,
    ticks: RecordedTicks,
}

/// Where an [`Order`] stands.
#[derive(Debug, Clone, Copy)]
enum Phase {
    /// The next opening connect to hand out.
    Opening(usize),
    /// The next recorded step, with the ticks due before it handed out first.
    Recorded(usize),
    /// The ticks after the last recorded step.
    Tail,
    /// The next closing disconnect to hand out.
    Closing(usize),
}

impl Order {
    fn new(recording: &Recording) -> Self {
        let mut ticks = RecordedTicks::new(TICK_INTERVAL);
        // The grid starts at `t0`. The schedule's first call fixes its start
        // and yields nothing.
        let first = ticks.up_to(recording.t0_ns).next();
        debug_assert_eq!(first, None);
        Self {
            phase: Phase::Opening(0),
            ticks,
        }
    }

    fn next(&mut self, recording: &Recording) -> Option<Step> {
        loop {
            match self.phase {
                Phase::Opening(i) => match recording.opening.get(i) {
                    Some(&index) => {
                        self.phase = Phase::Opening(i + 1);
                        return Some(Step::Connected {
                            connection: recording.connections[index],
                            at_ns: recording.t0_ns,
                        });
                    }
                    None => self.phase = Phase::Recorded(0),
                },
                Phase::Recorded(i) => match recording.recorded.get(i) {
                    Some(step) if i < recording.first_payload => {
                        // Before the first payload the grid has not started.
                        self.phase = Phase::Recorded(i + 1);
                        return Some(*step);
                    }
                    Some(step) => {
                        // One tick at a time: a tick `up_to` has not yet
                        // yielded is still owed, so asking again for the same
                        // stamp yields the next one, and the step goes when
                        // none is left.
                        if let Some(at_ns) = self.ticks.up_to(step.at_ns()).next() {
                            return Some(Step::Tick { at_ns });
                        }
                        self.phase = Phase::Recorded(i + 1);
                        return Some(*step);
                    }
                    None => self.phase = Phase::Tail,
                },
                Phase::Tail => match self.ticks.tail(RECORDED_TICK_TAIL).next() {
                    Some(at_ns) => return Some(Step::Tick { at_ns }),
                    None => self.phase = Phase::Closing(0),
                },
                Phase::Closing(i) => {
                    let &index = recording.closing.get(i)?;
                    self.phase = Phase::Closing(i + 1);
                    return Some(Step::Disconnected {
                        connection: recording.connections[index],
                        at_ns: recording.last_ns,
                        reason: DisconnectReason::RemoteClose,
                    });
                }
            }
        }
    }
}

/// Who takes a step: one connection's input, or the tick loop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Owner {
    Connection(usize),
    Ticks,
}

/// The one cursor every input of a replay and its tick source take their
/// turn from.
///
/// **A step is released only to its owner**, so the adapter sees the same
/// sequence of calls on every run, whatever order the loop polls the drivers
/// in. A step is taken when its owner's call returns it. Taking it advances
/// the cursor and wakes the owner of the next one.
///
/// Behind a lock because [`Input`] is `Send`. No lock is held across an
/// await.
struct Cursor {
    recording: Arc<Recording>,
    order: Order,
    /// The next step not yet taken, or `None` when every step has been.
    head: Option<Step>,
    /// Each connection's input, waiting for a step of its own.
    wakers: Vec<Option<Waker>>,
    /// The tick loop, waiting for a `Tick` step.
    tick_waker: Option<Waker>,
    /// The largest stamp taken so far, which [`RecordedClock`] reads.
    latest_ns: u64,
    /// The end of the settle window, set on first use.
    settle_until: Option<Instant>,
    /// Whether the recording holds each connection up, as of the steps taken.
    up: Vec<bool>,
    /// For each connection the driver dropped while the recording held it
    /// up, how many of its steps have been taken silently since.
    passed_over: Vec<Option<usize>>,
    /// Every step taken silently, over the whole run.
    passed_over_total: usize,
    payloads_taken: usize,
}

impl Cursor {
    fn owner(&self, step: &Step) -> Owner {
        let connection = match *step {
            Step::Tick { .. } => return Owner::Ticks,
            Step::Connected { connection, .. }
            | Step::Payload { connection, .. }
            | Step::Disconnected { connection, .. } => connection,
        };
        Owner::Connection(
            self.recording
                .connections
                .iter()
                .position(|c| *c == connection)
                .expect("every step names a declared connection"),
        )
    }

    fn head_owner(&self) -> Option<Owner> {
        self.head.as_ref().map(|step| self.owner(step))
    }

    /// Whether every `Tick` step has been taken: what is left is the closing
    /// disconnects, or nothing.
    const fn ticks_spent(&self) -> bool {
        matches!(self.order.phase, Phase::Closing(_))
    }

    /// The end of the settle window: [`SETTLE`] after the first time anything
    /// asks.
    ///
    /// The window is today's directory replay's, for its reason: the
    /// publisher spends it publishing reference data, so definitions go out
    /// before market data.
    fn settle_deadline(&mut self) -> Instant {
        *self
            .settle_until
            .get_or_insert_with(|| Instant::now() + SETTLE)
    }

    /// Take the head, advance, and wake whoever owns the next step.
    fn take(&mut self) -> Step {
        let step = self.head.expect("only a step that is there is taken");
        self.latest_ns = self.latest_ns.max(step.at_ns());
        match (step, self.owner(&step)) {
            (Step::Connected { .. }, Owner::Connection(index)) => self.up[index] = true,
            (Step::Disconnected { .. }, Owner::Connection(index)) => self.up[index] = false,
            (Step::Payload { .. }, _) => self.payloads_taken += 1,
            _ => {}
        }
        self.head = self.order.next(&self.recording);
        match self.head_owner() {
            Some(Owner::Connection(index)) => {
                if let Some(waker) = self.wakers[index].take() {
                    waker.wake();
                }
            }
            Some(Owner::Ticks) => {
                if let Some(waker) = self.tick_waker.take() {
                    waker.wake();
                }
            }
            // Spent: everyone waiting for the end is owed a look.
            None => {
                for waker in self.wakers.iter_mut().filter_map(Option::take) {
                    waker.wake();
                }
                if let Some(waker) = self.tick_waker.take() {
                    waker.wake();
                }
            }
        }
        step
    }
}

fn lock(cursor: &Mutex<Cursor>) -> MutexGuard<'_, Cursor> {
    cursor.lock().unwrap_or_else(|held| held.into_inner())
}

/// What one input's `recv` took.
enum Taken {
    Payload {
        index: usize,
        at_ns: u64,
    },
    Ended {
        reason: DisconnectReason,
        at_ns: u64,
    },
}

/// One recorded connection, as a transport.
///
/// It hands the driver its connection's steps from the shared cursor, and
/// only when the cursor reaches them: a payload as `Received::Payload` with
/// its recorded stamp, a recorded disconnect as `IngressError::Ended` with its
/// recorded reason, and a recorded connect as the end of `connect`.
pub struct RecordingInput {
    cursor: Arc<Mutex<Cursor>>,
    recording: Arc<Recording>,
    /// This connection's position in the declared set.
    index: usize,
    connection: ConnectionId,
    /// What the adapter wrote upstream, kept as [`ReplayInput`] keeps it.
    sent: Vec<String>,
}

impl RecordingInput {
    /// What the adapter wrote upstream, in order.
    #[must_use]
    pub fn sent(&self) -> &[String] {
        &self.sent
    }

    fn poll_connect(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), IngressError>> {
        let mut cursor = lock(&self.cursor);
        let index = self.index;
        // The driver is connecting while the recording holds this connection
        // up: it dropped the connection itself, because `on_connected`
        // refused. A live connection that is down delivers nothing, so its
        // steps until its next recorded connect are taken silently.
        if cursor.up[index] && cursor.passed_over[index].is_none() {
            cursor.passed_over[index] = Some(0);
        }
        loop {
            if cursor.head_owner() != Some(Owner::Connection(index)) {
                if cursor.head.is_none() {
                    self.report_passed_over(&mut cursor, "the recording ended");
                    // Only now, with every step taken, so every closing
                    // disconnect has been delivered before any driver gives
                    // up and ends the process.
                    return Poll::Ready(Err(IngressError::fatal(format!(
                        "a replay does not reconnect; the recording holds no further connect \
                         for `{}`",
                        self.connection
                    ))));
                }
                cursor.wakers[index] = Some(cx.waker().clone());
                return Poll::Pending;
            }
            let step = cursor.take();
            match step {
                Step::Connected { at_ns, .. } => {
                    self.report_passed_over(&mut cursor, "its recorded connect");
                    eprintln!("  replayed a connect on `{}` at {at_ns}", self.connection);
                    return Poll::Ready(Ok(()));
                }
                _ => {
                    *cursor.passed_over[index].get_or_insert(0) += 1;
                    cursor.passed_over_total += 1;
                }
            }
        }
    }

    /// One line for the steps taken silently while the driver had dropped
    /// this connection, if there were any.
    fn report_passed_over(&self, cursor: &mut Cursor, until: &str) {
        if let Some(count) = cursor.passed_over[self.index].take() {
            if count > 0 {
                eprintln!(
                    "  `{}` was dropped by the adapter's refused `on_connected` while the \
                     recording held it up: its {count} recorded steps until {until} were not \
                     delivered",
                    self.connection
                );
            }
        }
    }

    fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Taken> {
        let mut cursor = lock(&self.cursor);
        match (cursor.head, cursor.head_owner()) {
            (Some(Step::Payload { .. } | Step::Disconnected { .. }), Some(owner))
                if owner == Owner::Connection(self.index) =>
            {
                match cursor.take() {
                    Step::Payload { at_ns, payload, .. } => {
                        eprintln!(
                            "  replayed {}/{} on `{}` at {at_ns} ({} bytes)",
                            cursor.payloads_taken,
                            self.recording.payloads.len(),
                            self.connection,
                            self.recording.payload(payload).len()
                        );
                        Poll::Ready(Taken::Payload {
                            index: payload,
                            at_ns,
                        })
                    }
                    Step::Disconnected { at_ns, reason, .. } => {
                        eprintln!(
                            "  replayed a disconnect on `{}` at {at_ns} ({})",
                            self.connection,
                            reason.as_str()
                        );
                        Poll::Ready(Taken::Ended { reason, at_ns })
                    }
                    _ => unreachable!("the head was a payload or a disconnect"),
                }
            }
            // A recorded connect while the driver holds the connection up
            // cannot be reached: the object was checked for it at open. Ended
            // rather than waited on, so the driver reconnects and `connect`
            // takes it, rather than the replay stopping here.
            (Some(Step::Connected { at_ns, .. }), Some(owner))
                if owner == Owner::Connection(self.index) =>
            {
                Poll::Ready(Taken::Ended {
                    reason: DisconnectReason::RemoteClose,
                    at_ns,
                })
            }
            (None, _) => Poll::Ready(Taken::Ended {
                reason: DisconnectReason::RemoteClose,
                at_ns: cursor.latest_ns,
            }),
            _ => {
                cursor.wakers[self.index] = Some(cx.waker().clone());
                Poll::Pending
            }
        }
    }
}

impl Input for RecordingInput {
    fn connection(&self) -> ConnectionId {
        self.connection
    }

    fn stamp_source(&self) -> StampSource {
        self.recording.stamp_sources[self.index]
    }

    /// Waits for the settle window, then for a recorded connect of this
    /// connection's own, and takes it.
    fn connect(&mut self, _timeout: Duration) -> BoxFuture<'_, Result<(), IngressError>> {
        Box::pin(async move {
            let settled = lock(&self.cursor).settle_deadline();
            tokio::time::sleep_until(settled).await;
            std::future::poll_fn(|cx| self.poll_connect(cx)).await
        })
    }

    fn send<'a>(
        &'a mut self,
        message: UpstreamMessage<'a>,
    ) -> BoxFuture<'a, Result<(), IngressError>> {
        Box::pin(async move {
            self.sent.push(match message {
                UpstreamMessage::Text(text) => text.to_string(),
                UpstreamMessage::Binary(bytes) => format!("{} binary bytes", bytes.len()),
            });
            Ok(())
        })
    }

    /// Waits for a payload or a recorded disconnect of this connection's own.
    ///
    /// The budget is ignored, so a replay never reports `Received::Idle`: a
    /// timeout is only ever a recorded `disconnected` with reason `timeout`.
    fn recv<'a>(
        &'a mut self,
        _budget: Option<Duration>,
    ) -> BoxFuture<'a, Result<Received<'a>, IngressError>> {
        Box::pin(async move {
            match std::future::poll_fn(|cx| self.poll_recv(cx)).await {
                Taken::Payload { index, at_ns } => Ok(Received::Payload {
                    bytes: self.recording.payload(index),
                    // The recorded stamp. The driver would otherwise read its
                    // clock, which in a replay is the largest stamp taken so
                    // far: equal for a connection whose stamps rise, and wrong
                    // for one whose stamps went back.
                    ts_ns: Some(at_ns),
                }),
                Taken::Ended { reason, at_ns } => Err(IngressError::ended(
                    reason,
                    format!("the recording's disconnect at {at_ns}"),
                )),
            }
        })
    }

    fn shutdown(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

/// The clock a replay's drivers read: recorded time.
///
/// `wall_ns` and `steady_ns` are both the largest stamp taken so far, or
/// `t0`, the first payload's stamp, before the first, so `steady_ns` never
/// decreases.
/// `sleep` yields once and returns. So a backoff after a recorded disconnect
/// costs no wall time, the backoff seed is the same on every run, and
/// `poll_upstream` is asked every `UPSTREAM_POLL` of recorded time.
pub struct RecordedClock {
    cursor: Arc<Mutex<Cursor>>,
}

impl dz_ingress_core::Clock for RecordedClock {
    fn wall_ns(&self) -> u64 {
        lock(&self.cursor).latest_ns
    }

    fn steady_ns(&self) -> u64 {
        lock(&self.cursor).latest_ns
    }

    fn sleep(&self, _duration: Duration) -> BoxFuture<'_, ()> {
        Box::pin(YieldOnce(false))
    }
}

/// `Pending` once, having woken its own waker, then `Ready`.
struct YieldOnce(bool);

impl Future for YieldOnce {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if std::mem::replace(&mut self.0, true) {
            Poll::Ready(())
        } else {
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }
}

/// The ticks of a replay, for the inline loop.
///
/// - **Before the settle deadline:** a tick every `TICK` of wall time that
///   calls no adapter method: no hook, no listings poll, no periodic
///   snapshot. How many run is the host's, so an adapter call from one would
///   make the adapter's sequence of calls the host's too. They run the
///   publisher's own upkeep, so the definitions of what the startup poll
///   admitted go out before any market data, which is what the window is
///   for.
/// - **From the deadline until every step is taken:** one tick per `Tick`
///   step, taken from the cursor, the hook handed that step's recorded time.
///   **The listings are polled on recorded time**, as a live run polls them
///   once per [`LISTING_POLL`] of its clock: on the first `Tick` step at least
///   `LISTING_POLL` after the last poll, and not on the others. The count
///   starts from the startup poll, at the recorded clock's reading before the
///   first step, `t0`. On the publisher's own clock, how many polls fell
///   inside the recording, and so which payloads found their instrument
///   admitted, would depend on how fast the host ran it.
///   **The periodic snapshot rotation is paced on recorded time too**, so a
///   snapshot falls between the same payloads on every host, and so is each
///   channel's snapshot pacer, so each of its datagrams does too.
/// - **The last `Tick` step drains.** The run ends once the closing
///   disconnects are taken, with no tick after them, so a snapshot still in
///   flight would be cut short and a recovery waiting behind it never sent.
///   That tick sends each channel's snapshot in flight to its end, then the
///   recoveries owed, and captures no periodic snapshot. The drain's
///   datagrams call no adapter method, so the adapter's calls are the same on
///   every host. See [`Snapshots::Drain`].
/// - **After every step is taken:** a tick every `TICK` of wall time again,
///   with no hook, no listings poll and no periodic snapshot, until the
///   process exits. A recovery snapshot that the last steps obliged is
///   taken on the first of them, as it is on whichever tick follows a reset;
///   how many there are is the recording's, not the host's.
pub struct RecordedTickSource {
    cursor: Arc<Mutex<Cursor>>,
    /// When the next wall tick is due, in the two wall phases.
    wall_due: Option<Instant>,
    /// Whether the tick [`due`](TickSource::due) last handed out was a wall
    /// tick, so [`ran`](TickSource::ran) schedules the next one.
    last_was_wall: bool,
    sleep: Option<Pin<Box<Sleep>>>,
    /// The recorded time of the last listings poll: `t0`, for the startup
    /// poll, until a `Tick` step polls.
    listed_ns: u64,
}

impl TickSource for RecordedTickSource {
    fn due(&mut self) -> Option<Tick> {
        let now = Instant::now();
        let mut cursor = lock(&self.cursor);
        if now >= cursor.settle_deadline() {
            match cursor.head {
                Some(Step::Tick { at_ns }) => {
                    cursor.take();
                    let last = cursor.ticks_spent();
                    self.last_was_wall = false;
                    self.wall_due = None;
                    let listings = if at_ns.saturating_sub(self.listed_ns) >= listing_poll_ns() {
                        self.listed_ns = at_ns;
                        Listings::Now
                    } else {
                        Listings::Skip
                    };
                    // The last recorded tick drains: the run ends once the
                    // closing disconnects are taken, with no tick after it.
                    let snapshots = if last {
                        Snapshots::Drain(at_ns)
                    } else {
                        Snapshots::At(at_ns)
                    };
                    return Some(Tick {
                        now_ns: Some(at_ns),
                        late: Duration::ZERO,
                        listings,
                        snapshots,
                    });
                }
                // A driver's step is next: the tick waits for it.
                Some(_) => return None,
                None => {}
            }
        }
        drop(cursor);
        let due = *self.wall_due.get_or_insert(now + SETTLE_TICK);
        (now >= due).then(|| {
            self.last_was_wall = true;
            // Timed by the host, so how many of these run varies from one
            // run to the next: no hook, no listings poll, no periodic
            // snapshot. They run the publisher's own upkeep only.
            Tick {
                now_ns: None,
                late: now - due,
                listings: Listings::Skip,
                snapshots: Snapshots::Skip,
            }
        })
    }

    fn ran(&mut self) {
        if self.last_was_wall {
            self.wall_due = Some(Instant::now() + SETTLE_TICK);
            self.sleep = None;
        }
    }

    fn poll_wait(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        loop {
            let now = Instant::now();
            let until = {
                let mut cursor = lock(&self.cursor);
                let settled = cursor.settle_deadline();
                if now >= settled && cursor.head.is_some() {
                    if matches!(cursor.head, Some(Step::Tick { .. })) {
                        return Poll::Ready(());
                    }
                    cursor.tick_waker = Some(cx.waker().clone());
                    return Poll::Pending;
                }
                let due = *self.wall_due.get_or_insert(now + SETTLE_TICK);
                if now >= due {
                    return Poll::Ready(());
                }
                if now < settled {
                    due.min(settled)
                } else {
                    due
                }
            };
            let sleep = match &mut self.sleep {
                Some(sleep) if sleep.deadline() == until => sleep,
                held => held.insert(Box::pin(tokio::time::sleep_until(until))),
            };
            if sleep.as_mut().poll(cx).is_pending() {
                return Poll::Pending;
            }
            // Over: the settle deadline passed, or a wall tick is due. Look
            // again.
            self.sleep = None;
        }
    }
}

/// The wall-time tick of a replay's settle window and of its end: the
/// runtime's live cadence.
const SETTLE_TICK: Duration = TICK_INTERVAL;

/// [`LISTING_POLL`] in nanoseconds of recorded time.
fn listing_poll_ns() -> u64 {
    u64::try_from(LISTING_POLL.as_nanos()).unwrap_or(u64::MAX)
}

/// Whether a connection is up, as the records read so far say.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    /// No record yet. The first one decides how the window starts.
    Unseen,
    Up,
    Down,
}

/// A [`Recording`] being read, one record at a time.
///
/// One record at a time because the object reader lends each record from its
/// own buffer, so the records of an object on disk are never all alive at
/// once.
struct Builder<'d> {
    declared: &'d [ConnectionId],
    /// The header's names, for a record naming a connection the header does
    /// not hold.
    recorded_names: Vec<String>,
    stamp_sources: Vec<StampSource>,
    state: Vec<State>,
    starts_up: Vec<bool>,
    payload_counts: Vec<usize>,
    /// Every record, as the step it becomes, in object order.
    records: Vec<Step>,
    payloads: Vec<Vec<u8>>,
    smallest_ns: u64,
    last_ns: u64,
}

impl<'d> Builder<'d> {
    /// Resolve the header's names against the declared set, which must be the
    /// same set.
    fn new(
        header: &[UpstreamConnection],
        declared: &'d [ConnectionId],
    ) -> Result<Self, ReplayError> {
        let recorded_names: Vec<String> = header.iter().map(|c| c.name.clone()).collect();
        let mut recorded: Vec<&str> = recorded_names.iter().map(String::as_str).collect();
        let mut wanted: Vec<&str> = declared.iter().map(|c| c.as_str()).collect();
        recorded.sort_unstable();
        wanted.sort_unstable();
        if recorded != wanted {
            return Err(ReplayError::ConnectionsDisagree {
                recorded: recorded.join(", "),
                declared: wanted.join(", "),
            });
        }
        let stamp_sources = declared
            .iter()
            .map(|id| {
                let entry = header
                    .iter()
                    .find(|c| c.name == id.as_str())
                    .expect("the two sets are equal");
                match entry.recv_ts_kind {
                    RecvTsKindLabel::KernelSoftware => StampSource::Kernel,
                    RecvTsKindLabel::ApplicationFallback => StampSource::Read,
                }
            })
            .collect();
        let n = declared.len();
        Ok(Self {
            declared,
            recorded_names,
            stamp_sources,
            state: vec![State::Unseen; n],
            starts_up: vec![true; n],
            payload_counts: vec![0; n],
            records: Vec::new(),
            payloads: Vec::new(),
            smallest_ns: u64::MAX,
            last_ns: 0,
        })
    }

    /// The declared index of the connection a record names.
    fn resolve(&self, name: &str) -> Result<usize, ReplayError> {
        if let Some(index) = self.declared.iter().position(|c| c.as_str() == name) {
            return Ok(index);
        }
        // Only through `from_records`: a reader resolves every record against
        // its own header, which already equals the declared set.
        let mut recorded: Vec<&str> = self.recorded_names.iter().map(String::as_str).collect();
        recorded.push(name);
        recorded.sort_unstable();
        recorded.dedup();
        let mut declared: Vec<&str> = self.declared.iter().map(|c| c.as_str()).collect();
        declared.sort_unstable();
        Err(ReplayError::ConnectionsDisagree {
            recorded: recorded.join(", "),
            declared: declared.join(", "),
        })
    }

    fn push(&mut self, record: UpstreamRecord<'_>) -> Result<(), ReplayError> {
        let position = self.records.len();
        let name = match record {
            UpstreamRecord::Message(message) => message.connection,
            UpstreamRecord::Connected { connection, .. }
            | UpstreamRecord::Disconnected { connection, .. } => connection,
        };
        let index = self.resolve(name)?;
        let connection = self.declared[index];
        let step = match record {
            UpstreamRecord::Message(message) => {
                self.payloads.push(message.bytes.to_vec());
                self.payload_counts[index] += 1;
                Step::Payload {
                    connection,
                    at_ns: message.recv_ts_ns,
                    payload: self.payloads.len() - 1,
                }
            }
            UpstreamRecord::Connected { recv_ts_ns, .. } => Step::Connected {
                connection,
                at_ns: recv_ts_ns,
            },
            UpstreamRecord::Disconnected {
                recv_ts_ns, reason, ..
            } => Step::Disconnected {
                connection,
                at_ns: recv_ts_ns,
                reason,
            },
        };
        let record = position as u64;

        if self.state[index] == State::Unseen {
            let starts_up = !matches!(step, Step::Connected { .. });
            self.starts_up[index] = starts_up;
            self.state[index] = if starts_up { State::Up } else { State::Down };
        }
        self.state[index] = match (self.state[index], step) {
            (State::Up, Step::Connected { .. }) => {
                return Err(ReplayError::ConnectedTwice {
                    connection: name.to_owned(),
                    record,
                })
            }
            (State::Down, Step::Payload { .. } | Step::Disconnected { .. }) => {
                return Err(ReplayError::RecordWhileDisconnected {
                    connection: name.to_owned(),
                    record,
                })
            }
            (_, Step::Connected { .. }) => State::Up,
            (_, Step::Disconnected { .. }) => State::Down,
            (state, _) => state,
        };

        self.smallest_ns = self.smallest_ns.min(step.at_ns());
        self.last_ns = self.last_ns.max(step.at_ns());
        self.records.push(step);
        Ok(())
    }

    fn finish(self) -> Result<Recording, ReplayError> {
        if self.payloads.is_empty() {
            return Err(ReplayError::NoPayload);
        }
        let bound_ns = u64::try_from(MAX_REPLAY_WINDOW.as_nanos()).unwrap_or(u64::MAX);
        if self.last_ns - self.smallest_ns > bound_ns {
            return Err(ReplayError::WindowTooLong {
                smallest_ns: self.smallest_ns,
                largest_ns: self.last_ns,
            });
        }
        // There is a payload, checked above.
        let first_payload = self
            .records
            .iter()
            .position(|step| matches!(step, Step::Payload { .. }))
            .unwrap_or_default();
        let t0_ns = self.records[first_payload].at_ns();
        let recorded = self.records;
        let opening = (0..self.declared.len())
            .filter(|&i| self.starts_up[i])
            .collect();
        // A connection with no records never left `Unseen`: it is up for the
        // whole window and delivers nothing, so it closes like any other.
        let closing = (0..self.declared.len())
            .filter(|&i| self.state[i] != State::Down)
            .collect();
        Ok(Recording {
            connections: self.declared.to_vec(),
            stamp_sources: self.stamp_sources,
            payload_counts: self.payload_counts,
            payloads: self.payloads,
            opening,
            recorded,
            closing,
            t0_ns,
            first_payload,
            smallest_ns: self.smallest_ns,
            last_ns: self.last_ns,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{ReplayInput, SETTLE};
    use dz_adapter_core::{ConnectionId, DisconnectReason};
    use dz_ingress_core::{IngressError, Input, Received};

    /// A fixture directory holding `n` payloads, zero-padded so that name order
    /// and write order agree.
    ///
    /// The `TempDir` is returned rather than dropped here: it removes the
    /// directory when it goes, so every caller has to hold it for as long as
    /// the `ReplayInput` reading from it.
    fn recording(n: usize) -> tempfile::TempDir {
        let dir = tempfile::tempdir().expect("a temporary directory");
        for i in 0..n {
            std::fs::write(dir.path().join(format!("{i:02}.json")), b"{}")
                .expect("the payload is written");
        }
        dir
    }

    /// The input a replay run composes: one, named after the primary.
    ///
    /// The `TempDir` comes back with it and each test binds it, because
    /// dropping it here would delete the recording out from under the input.
    fn open(n: usize) -> (ReplayInput, tempfile::TempDir) {
        let dir = recording(n);
        let input = ReplayInput::open(ConnectionId::new("primary"), dir.path())
            .expect("the directory holds payloads");
        (input, dir)
    }

    /// A spent recording ends the connection rather than rewinding to its first
    /// payload.
    ///
    /// **This is the first half of why a replay run exits non-zero**, which
    /// `BRINGING-UP-A-FEED.md` tells a venue not to gate CI on. `Ended` is the
    /// retryable error, so what the driver does next is reconnect — and the
    /// test below is what that reconnect meets.
    #[tokio::test(start_paused = true)]
    async fn a_spent_recording_ends_the_connection() {
        let (mut input, _recording) = open(1);
        input.connect(SETTLE).await.expect("the first connect");
        let first = input.recv(None).await.expect("the one payload");
        assert!(matches!(first, Received::Payload { .. }));

        let Err(error) = input.recv(None).await else {
            panic!("nothing is left to hand over")
        };
        assert!(
            matches!(
                error,
                IngressError::Ended {
                    reason: DisconnectReason::RemoteClose,
                    ..
                }
            ),
            "a spent recording ends the connection, and it did not: {error}"
        );
        assert!(
            !error.is_fatal(),
            "`Ended` is what the driver reconnects on"
        );
        assert_eq!(input.remaining(), 0);
    }

    /// The reconnect that follows is refused, and fatally: a replay that
    /// reconnected would fold the same deltas into the venue's book twice.
    ///
    /// **This is the second half.** `Fatal` is what `Driver::run` returns on,
    /// and a replay carries the primary's `ConnectionId`, so the first primary
    /// to give up ends the process through the consistency guard — the
    /// `ExitCode::FAILURE` arm in `run`.
    #[tokio::test(start_paused = true)]
    async fn the_reconnect_after_it_is_refused_fatally() {
        let (mut input, _recording) = open(1);
        input.connect(SETTLE).await.expect("the first connect");
        input.recv(None).await.expect("the one payload");

        let error = input
            .connect(SETTLE)
            .await
            .expect_err("a replay does not reconnect");
        assert!(
            error.is_fatal(),
            "the refusal has to be fatal or the driver spins: {error}"
        );
    }

    /// A replay that has handed over nothing may still connect: the refusal is
    /// about payloads already spent, not about connecting twice.
    #[tokio::test(start_paused = true)]
    async fn the_first_connect_is_not_refused() {
        let (mut input, _recording) = open(2);
        input.connect(SETTLE).await.expect("the first connect");
        assert_eq!(input.remaining(), 2);
    }
}

#[cfg(test)]
mod recording_tests {
    use super::{Recording, ReplayError, Step};
    use dz_adapter_core::{ConnectionId, DisconnectReason, RECORDED_TICK_TAIL, TICK_INTERVAL};
    use dz_recorder_upstream::{
        RecvTsKindLabel, UpstreamConnection, UpstreamRecord, UpstreamSegmentWriter,
    };

    const A: ConnectionId = ConnectionId::new("a");
    const B: ConnectionId = ConnectionId::new("b");

    /// A receive stamp in the range a recorder writes.
    const T0: u64 = 1_700_000_000_000_000_000;
    const TICK: u64 = TICK_INTERVAL.as_nanos() as u64;
    const TAIL: u64 = RECORDED_TICK_TAIL.as_nanos() as u64;

    fn header(names: &[&str]) -> Vec<UpstreamConnection> {
        names
            .iter()
            .map(|name| UpstreamConnection {
                name: (*name).to_owned(),
                recv_ts_kind: RecvTsKindLabel::KernelSoftware,
            })
            .collect()
    }

    fn message(
        connection: &'static str,
        recv_ts_ns: u64,
        bytes: &'static [u8],
    ) -> UpstreamRecord<'static> {
        UpstreamRecord::Message(dz_recorder_upstream::UpstreamMessage {
            connection,
            recv_ts_kind: RecvTsKindLabel::KernelSoftware.kind(),
            recv_ts_ns,
            bytes,
        })
    }

    fn connected(connection: &'static str, recv_ts_ns: u64) -> UpstreamRecord<'static> {
        UpstreamRecord::Connected {
            connection,
            recv_ts_ns,
        }
    }

    fn disconnected(
        connection: &'static str,
        recv_ts_ns: u64,
        reason: DisconnectReason,
    ) -> UpstreamRecord<'static> {
        UpstreamRecord::Disconnected {
            connection,
            recv_ts_ns,
            reason,
        }
    }

    fn recording(
        names: &[&str],
        records: Vec<UpstreamRecord<'static>>,
        declared: &[ConnectionId],
    ) -> Recording {
        Recording::from_records(&header(names), records, declared).expect("a valid recording")
    }

    fn refusal(
        names: &[&str],
        records: Vec<UpstreamRecord<'static>>,
        declared: &[ConnectionId],
    ) -> ReplayError {
        match Recording::from_records(&header(names), records, declared) {
            Ok(_) => panic!("the recording was accepted"),
            Err(error) => error,
        }
    }

    /// Every step that is not a tick.
    fn without_ticks(recording: &Recording) -> Vec<Step> {
        recording
            .steps()
            .filter(|step| !matches!(step, Step::Tick { .. }))
            .collect()
    }

    /// A payload step, and the bytes it names, so a test can say which record
    /// it is.
    fn payloads(recording: &Recording) -> Vec<(ConnectionId, u64, &[u8])> {
        recording
            .steps()
            .filter_map(|step| match step {
                Step::Payload {
                    connection,
                    at_ns,
                    payload,
                } => Some((connection, at_ns, recording.payload(payload))),
                _ => None,
            })
            .collect()
    }

    /// **The steps follow the records in the order they were written,
    /// whatever their stamps say.**
    ///
    /// `a` is stamped by the kernel and read late beside `b`, so the object
    /// holds `a1`@105, `b1`@110, `a2`@100. That is the order the transport
    /// yielded and the venue derivation reads; a merge by stamp would give
    /// `a1`, `a2`, `b1`, which neither saw. The header lists the connections
    /// in another order than the document, and the opening and closing steps
    /// follow the document's.
    #[test]
    fn steps_follow_record_order_whatever_the_stamps() {
        let recording = recording(
            &["b", "a"],
            vec![
                message("a", T0 + 105, b"a1"),
                message("b", T0 + 110, b"b1"),
                message("a", T0 + 100, b"a2"),
            ],
            &[A, B],
        );

        assert_eq!(
            payloads(&recording),
            vec![
                (A, T0 + 105, &b"a1"[..]),
                (B, T0 + 110, b"b1"),
                (A, T0 + 100, b"a2"),
            ]
        );
        let steps = without_ticks(&recording);
        assert_eq!(
            steps[..2],
            [A, B].map(|connection| Step::Connected {
                connection,
                at_ns: T0 + 105
            }),
            "the opening connects are at the first payload's stamp, in the document's order"
        );
        assert_eq!(
            steps[steps.len() - 2..],
            [A, B].map(|connection| Step::Disconnected {
                connection,
                at_ns: T0 + 110,
                reason: DisconnectReason::RemoteClose,
            }),
            "the closing ends are at the largest stamp, in the document's order"
        );
        assert_eq!(recording.payload_count(A), Some(2));
        assert_eq!(recording.window(), (T0 + 100, T0 + 110));
    }

    /// **The ticks are `RecordedTicks`'s**: a tick at exactly a payload's
    /// stamp comes before it, every tick between two payloads is a step, and
    /// after the last one the tail runs through the largest stamp plus
    /// `RECORDED_TICK_TAIL`, before the closing disconnect.
    #[test]
    fn a_tick_at_a_payloads_stamp_comes_before_it() {
        let recording = recording(
            &["a"],
            vec![
                message("a", T0, b"0"),
                message("a", T0 + TICK, b"1"),
                message("a", T0 + 3 * TICK, b"3"),
            ],
            &[A],
        );
        let payload = |at_ns, payload| Step::Payload {
            connection: A,
            at_ns,
            payload,
        };
        let tick = |at_ns| Step::Tick { at_ns };

        let mut expected = vec![
            Step::Connected {
                connection: A,
                at_ns: T0,
            },
            payload(T0, 0),
            tick(T0 + TICK),
            payload(T0 + TICK, 1),
            tick(T0 + 2 * TICK),
            tick(T0 + 3 * TICK),
            payload(T0 + 3 * TICK, 2),
        ];
        let last = T0 + 3 * TICK;
        let mut at = last + TICK;
        while at <= last + TAIL {
            expected.push(tick(at));
            at += TICK;
        }
        expected.push(Step::Disconnected {
            connection: A,
            at_ns: last,
            reason: DisconnectReason::RemoteClose,
        });

        assert_eq!(recording.steps().collect::<Vec<_>>(), expected);
    }

    /// **The tick grid starts at the first payload's stamp**, `t0`, and not
    /// at the smallest one.
    ///
    /// The records are @200, @100, @235. The grid is 210, 220, 230: all three
    /// come before the record @235, none comes before the record @100, which
    /// is stamped earlier than the grid's start, and none before the record
    /// @200. Started at the smallest stamp, the grid would tick 110 to 200
    /// before the first payload, for time the replay has not reached. The
    /// opening connect stands at `t0` too.
    #[test]
    fn the_tick_grid_starts_at_the_first_payload() {
        // Stamps in milliseconds past `T0`, so the grid reads as stated.
        const MS: u64 = 1_000_000;
        let recording = recording(
            &["a"],
            vec![
                message("a", T0 + 200 * MS, b"200"),
                message("a", T0 + 100 * MS, b"100"),
                message("a", T0 + 235 * MS, b"235"),
            ],
            &[A],
        );
        let payload = |at_ms: u64, payload| Step::Payload {
            connection: A,
            at_ns: T0 + at_ms * MS,
            payload,
        };
        let tick = |at_ms: u64| Step::Tick {
            at_ns: T0 + at_ms * MS,
        };
        let steps: Vec<Step> = recording.steps().take(7).collect();
        assert_eq!(
            steps,
            vec![
                Step::Connected {
                    connection: A,
                    at_ns: T0 + 200 * MS
                },
                payload(200, 0),
                payload(100, 1),
                tick(210),
                tick(220),
                tick(230),
                payload(235, 2),
            ]
        );
    }

    /// **Connection steps before the first payload get no ticks**, and the
    /// grid starts at the first payload, as the re-lowering's does.
    ///
    /// `b` connects @100, before `a`'s first payload @30. The opening connect
    /// for `a` stands at `t0`, 30; `b`'s connect comes next with no tick
    /// before it, though its stamp is past 40; the first tick, 40, follows
    /// the first payload. Started at the first record, the grid would stand
    /// at 100 and tick on another grid than the re-lowering of this object;
    /// fed the connect's stamp, it would tick 40 to 100 before any payload.
    #[test]
    fn connection_steps_before_the_first_payload_get_no_ticks() {
        const MS: u64 = 1_000_000;
        let recording = recording(
            &["a", "b"],
            vec![
                connected("b", T0 + 100 * MS),
                message("a", T0 + 30 * MS, b"a"),
                message("b", T0 + 125 * MS, b"b"),
            ],
            &[A, B],
        );
        let steps: Vec<Step> = recording.steps().take(4).collect();
        assert_eq!(
            steps,
            vec![
                Step::Connected {
                    connection: A,
                    at_ns: T0 + 30 * MS
                },
                Step::Connected {
                    connection: B,
                    at_ns: T0 + 100 * MS
                },
                Step::Payload {
                    connection: A,
                    at_ns: T0 + 30 * MS,
                    payload: 0
                },
                Step::Tick {
                    at_ns: T0 + 40 * MS
                },
            ]
        );
    }

    /// **A recorded disconnect and reconnect are steps, at their places**, and
    /// a connection whose first record is `connected` starts the window down:
    /// no opening connect for it.
    #[test]
    fn a_disconnect_and_reconnect_are_steps() {
        let recording = recording(
            &["a", "b"],
            vec![
                message("a", T0 + 1, b"a1"),
                disconnected("a", T0 + 2, DisconnectReason::Timeout),
                connected("b", T0 + 3),
                connected("a", T0 + 4),
                message("b", T0 + 5, b"b5"),
                message("a", T0 + 6, b"a6"),
            ],
            &[A, B],
        );
        assert_eq!(
            without_ticks(&recording),
            vec![
                Step::Connected {
                    connection: A,
                    at_ns: T0 + 1
                },
                Step::Payload {
                    connection: A,
                    at_ns: T0 + 1,
                    payload: 0
                },
                Step::Disconnected {
                    connection: A,
                    at_ns: T0 + 2,
                    reason: DisconnectReason::Timeout
                },
                Step::Connected {
                    connection: B,
                    at_ns: T0 + 3
                },
                Step::Connected {
                    connection: A,
                    at_ns: T0 + 4
                },
                Step::Payload {
                    connection: B,
                    at_ns: T0 + 5,
                    payload: 1
                },
                Step::Payload {
                    connection: A,
                    at_ns: T0 + 6,
                    payload: 2
                },
                Step::Disconnected {
                    connection: A,
                    at_ns: T0 + 6,
                    reason: DisconnectReason::RemoteClose
                },
                Step::Disconnected {
                    connection: B,
                    at_ns: T0 + 6,
                    reason: DisconnectReason::RemoteClose
                },
            ]
        );
    }

    /// A `connected` record on a connection that is up is refused, naming the
    /// record's position.
    #[test]
    fn connected_twice_is_refused() {
        let error = refusal(
            &["a"],
            vec![message("a", T0, b"x"), connected("a", T0 + 1)],
            &[A],
        );
        assert!(
            matches!(
                &error,
                ReplayError::ConnectedTwice { connection, record: 1 } if connection == "a"
            ),
            "{error:?}"
        );
    }

    /// A message, or a second `disconnected`, on a closed connection is
    /// refused, naming the record's position.
    #[test]
    fn a_message_on_a_closed_connection_is_refused() {
        let error = refusal(
            &["a"],
            vec![
                message("a", T0, b"x"),
                disconnected("a", T0 + 1, DisconnectReason::RemoteClose),
                message("a", T0 + 2, b"y"),
            ],
            &[A],
        );
        assert!(
            matches!(
                &error,
                ReplayError::RecordWhileDisconnected { connection, record: 2 } if connection == "a"
            ),
            "{error:?}"
        );

        let error = refusal(
            &["a", "b"],
            vec![
                message("a", T0, b"x"),
                disconnected("b", T0 + 1, DisconnectReason::RemoteClose),
                disconnected("b", T0 + 2, DisconnectReason::Timeout),
            ],
            &[A, B],
        );
        assert!(
            matches!(
                &error,
                ReplayError::RecordWhileDisconnected { connection, record: 2 } if connection == "b"
            ),
            "{error:?}"
        );
    }

    /// **The object's connections and the document's are one set.** A name on
    /// either side alone is refused, naming both sides sorted. A declared
    /// connection with no records is not missing: it is up for the window and
    /// delivers nothing.
    #[test]
    fn undeclared_and_missing_names_are_refused() {
        let error = refusal(&["x", "a"], vec![message("a", T0, b"x")], &[B, A]);
        match error {
            ReplayError::ConnectionsDisagree { recorded, declared } => {
                assert_eq!((recorded.as_str(), declared.as_str()), ("a, x", "a, b"));
            }
            other => panic!("{other:?}"),
        }

        let error = refusal(&["a"], vec![message("a", T0, b"x")], &[A, B]);
        match error {
            ReplayError::ConnectionsDisagree { recorded, declared } => {
                assert_eq!((recorded.as_str(), declared.as_str()), ("a", "a, b"));
            }
            other => panic!("{other:?}"),
        }

        let silent = recording(&["a", "b"], vec![message("a", T0, b"x")], &[A, B]);
        assert_eq!(silent.payload_count(B), Some(0));
        let steps = without_ticks(&silent);
        assert!(steps.contains(&Step::Connected {
            connection: B,
            at_ns: T0
        }));
        assert!(steps.contains(&Step::Disconnected {
            connection: B,
            at_ns: T0,
            reason: DisconnectReason::RemoteClose
        }));
    }

    /// An object with no message is refused, as an empty fixture directory is.
    #[test]
    fn an_empty_window_is_refused() {
        let error = refusal(&["a"], vec![], &[A]);
        assert!(matches!(error, ReplayError::NoPayload), "{error:?}");

        let error = refusal(
            &["a"],
            vec![
                connected("a", T0),
                disconnected("a", T0 + 1, DisconnectReason::Timeout),
            ],
            &[A],
        );
        assert!(matches!(error, ReplayError::NoPayload), "{error:?}");
    }

    /// **A window longer than a day is refused**, naming both stamps and the
    /// bound; a window of exactly a day opens.
    #[test]
    fn a_window_longer_than_a_day_is_refused() {
        let day = u64::try_from(super::MAX_REPLAY_WINDOW.as_nanos()).expect("a day fits");
        assert_eq!(day, 86_400_000_000_000);

        let error = refusal(
            &["a"],
            vec![message("a", T0, b"0"), message("a", T0 + day + 1, b"1")],
            &[A],
        );
        let ReplayError::WindowTooLong {
            smallest_ns,
            largest_ns,
        } = error
        else {
            panic!("refused for another reason: {error:?}");
        };
        assert_eq!((smallest_ns, largest_ns), (T0, T0 + day + 1));
        let said = error.to_string();
        for named in [
            T0.to_string(),
            (T0 + day + 1).to_string(),
            "24 hours".to_owned(),
        ] {
            assert!(said.contains(&named), "{said}");
        }

        // The bound is inclusive, and record order does not matter: the
        // smallest stamp may come last.
        let recording = recording(
            &["a"],
            vec![message("a", T0 + day, b"0"), message("a", T0, b"1")],
            &[A],
        );
        assert_eq!(recording.window(), (T0, T0 + day));
    }

    /// **A compressed object is refused as compressed**, with the command that
    /// decompresses it, rather than as "not an upstream object".
    #[test]
    fn a_compressed_object_is_refused_by_name() {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let path = dir.path().join("window.dzus.zst");
        // A zstd frame's magic, then bytes that are not one.
        std::fs::write(&path, [0x28, 0xB5, 0x2F, 0xFD, 0x04, 0x00]).expect("written");
        let error = match Recording::open(&path, &[A]) {
            Ok(_) => panic!("a compressed object was accepted"),
            Err(error) => error,
        };
        assert!(matches!(error, ReplayError::Compressed), "{error:?}");
        assert!(error.to_string().contains("`zstd -d`"), "{error}");
    }

    /// **A path that is not a regular file is refused before it is opened.**
    /// A FIFO would hold startup until a writer came, and a character device
    /// such as `/dev/zero` would be read until memory ran out.
    #[cfg(unix)]
    #[test]
    fn a_path_that_is_not_a_regular_file_is_refused_unread() {
        let error = match Recording::open(std::path::Path::new("/dev/null"), &[A]) {
            Ok(_) => panic!("a character device was accepted"),
            Err(error) => error,
        };
        assert!(matches!(error, ReplayError::Read { .. }), "{error:?}");
        assert!(error.to_string().contains("not a regular file"), "{error}");
    }

    /// A file shorter than the zstd magic is read as an object, and refused
    /// as not one.
    #[test]
    fn a_file_shorter_than_the_magic_is_not_an_object() {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let path = dir.path().join("window.dzus");
        std::fs::write(&path, [0x28, 0xB5]).expect("written");
        let error = match Recording::open(&path, &[A]) {
            Ok(_) => panic!("two bytes were accepted"),
            Err(error) => error,
        };
        assert!(matches!(error, ReplayError::Format { .. }), "{error:?}");
    }

    /// An object on disk gives the steps its records give in memory, and a
    /// file that is not an upstream object is refused as one.
    #[test]
    fn an_object_on_disk_replays_as_its_records() {
        let mut writer = UpstreamSegmentWriter::open(Vec::new(), &header(&["a", "b"]))
            .expect("the header is writable");
        writer.write_message(1, T0 + 2, b"b2").expect("a message");
        writer.write_message(0, T0 + 1, b"a1").expect("a message");
        writer
            .write_disconnected(1, T0 + 3, DisconnectReason::RateLimit)
            .expect("disconnected");
        let object = writer.finish().expect("the segment flushes");

        let dir = tempfile::tempdir().expect("a temporary directory");
        let path = dir.path().join("window.dzus");
        std::fs::write(&path, &object).expect("written");
        let on_disk = Recording::open(&path, &[A, B]).expect("the object replays");
        let in_memory = recording(
            &["a", "b"],
            vec![
                message("b", T0 + 2, b"b2"),
                message("a", T0 + 1, b"a1"),
                disconnected("b", T0 + 3, DisconnectReason::RateLimit),
            ],
            &[A, B],
        );
        assert_eq!(
            on_disk.steps().collect::<Vec<_>>(),
            in_memory.steps().collect::<Vec<_>>()
        );
        assert_eq!(payloads(&on_disk), payloads(&in_memory));

        std::fs::write(&path, b"not an object").expect("written");
        let error = match Recording::open(&path, &[A, B]) {
            Ok(_) => panic!("a file that is not an object was accepted"),
            Err(error) => error,
        };
        assert!(matches!(error, ReplayError::Format { .. }), "{error:?}");
    }
}

/// The cursor, the inputs, the clock and the tick source, driven through the
/// inline loop with an adapter that logs every call.
#[cfg(test)]
mod replay_tests {
    use super::{RecordedClock, Recording};
    use crate::guard::Exit;
    use crate::harness::{
        depth_feed_with_rotation, feed, harness, order_feed_with_rotation, Harness,
    };
    use crate::inline::publish_with;
    use crate::run::{SharedSink, Ticker};
    use crate::ManualClock;

    use std::cell::RefCell;
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use dz_adapter_core::{
        Adapter, AdapterError, AssetClass, ConnectionId, DepthBound, DisconnectReason, Event,
        EventSink, InstrumentRef, InstrumentSpec, ListingSink, MarketModel, ParseError, Payload,
        PriceBound, Scalar, SettleType, SideUpdate, SnapshotSink, UpstreamSink, TICK_INTERVAL,
    };
    use dz_ingress_core::{BackoffPolicy, ConnectFailureReason, IngressObserver, Input, Policy};
    use dz_recorder_upstream::{
        RecvTsKindLabel, UpstreamConnection, UpstreamRecord, UpstreamSegmentWriter,
    };

    const T0: u64 = 1_700_000_000_000_000_000;
    const TICK: u64 = TICK_INTERVAL.as_nanos() as u64;

    type Log = Arc<Mutex<Vec<String>>>;

    fn line(log: &Log, text: String) {
        log.lock().expect("the log").push(text);
    }

    fn spec(symbol: &str) -> InstrumentSpec<'_> {
        InstrumentSpec {
            symbol,
            venue_key: None,
            leg1: None,
            leg2: None,
            asset_class: AssetClass::CryptoSpot,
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

    /// Admits every symbol offered, one handle per symbol.
    #[derive(Default)]
    struct AdmitsAll {
        admitted: HashMap<String, InstrumentRef>,
    }

    impl ListingSink for AdmitsAll {
        fn list_on(&mut self, _shard: &str, spec: &InstrumentSpec<'_>) -> Option<InstrumentRef> {
            let next = u32::try_from(self.admitted.len()).expect("few");
            Some(
                *self
                    .admitted
                    .entry(spec.symbol.to_owned())
                    .or_insert(InstrumentRef::from_admission(next)),
            )
        }

        fn delist(&mut self, _instrument: InstrumentRef) {}
    }

    /// Logs every call, with the connection and the receive stamp.
    ///
    /// A payload on `catalogue` lists the symbols its bytes name; the next
    /// `poll_listings` offers them. A payload on any other connection is a
    /// symbol: it emits a quote and logs `quoted` when the symbol has been
    /// admitted, and logs a drop when it has not. `refuse` names a connection
    /// whose next `on_connected` errs.
    ///
    /// `host` is how slow the host is: each payload moves the publisher's own
    /// clock on by that much, as decoding it would take wall time live.
    ///
    /// `levels` is the book a snapshot writes, that many bids; none refuses
    /// as a book not yet built.
    ///
    /// `orders` is the book an order snapshot writes, that many bids; none
    /// refuses as a book not yet built.
    ///
    /// A payload `reset <symbol>` desynchronises the symbol, whose order book
    /// is then not ready until another symbol's order book has been read.
    #[derive(Default)]
    struct Logs {
        log: Log,
        catalogue: Vec<String>,
        handles: HashMap<String, InstrumentRef>,
        refuse: Option<ConnectionId>,
        host: Option<(ManualClock, Duration)>,
        levels: u32,
        orders: u64,
        rebuilding: std::cell::Cell<Option<InstrumentRef>>,
    }

    impl Adapter for Logs {
        fn message_types(&self) -> &[&'static str] {
            &["quote"]
        }

        fn poll_listings(&mut self, out: &mut dyn ListingSink) {
            line(&self.log, "poll_listings".to_owned());
            for symbol in &self.catalogue {
                if let Some(handle) = out.list(&spec(symbol)) {
                    self.handles.insert(symbol.clone(), handle);
                }
            }
        }

        fn on_connected(
            &mut self,
            conn: ConnectionId,
            _out: &mut dyn UpstreamSink,
        ) -> Result<(), AdapterError> {
            line(&self.log, format!("on_connected {conn}"));
            if self.refuse == Some(conn) {
                self.refuse = None;
                return Err(AdapterError::NotReady {
                    detail: "no credential yet",
                });
            }
            Ok(())
        }

        fn poll_upstream(
            &mut self,
            conn: ConnectionId,
            _out: &mut dyn UpstreamSink,
        ) -> Result<(), AdapterError> {
            line(&self.log, format!("poll_upstream {conn}"));
            Ok(())
        }

        fn on_disconnected(&mut self, conn: ConnectionId, reason: DisconnectReason) {
            line(
                &self.log,
                format!("on_disconnected {conn} {}", reason.as_str()),
            );
        }

        fn on_payload(
            &mut self,
            payload: &Payload<'_>,
            out: &mut dyn EventSink,
        ) -> Result<(), ParseError> {
            let text = String::from_utf8_lossy(payload.bytes).into_owned();
            line(
                &self.log,
                format!(
                    "on_payload {} {} {text}",
                    payload.connection,
                    payload.recv_ts_ns - T0
                ),
            );
            if let Some((clock, cost)) = &self.host {
                clock.advance(*cost);
            }
            if payload.connection.as_str() == "catalogue" {
                self.catalogue.push(text);
            } else if let Some(&instrument) = text
                .strip_prefix("reset ")
                .and_then(|symbol| self.handles.get(symbol))
            {
                out.desynchronised(instrument, dz_adapter_core::Desync::UpstreamGap);
                self.rebuilding.set(Some(instrument));
                line(&self.log, text);
            } else if let Some(&instrument) = self.handles.get(&text) {
                out.upstream_message("quote");
                out.event(Event::Quote {
                    instrument,
                    source_ts_ns: payload.recv_ts_ns,
                    bid: SideUpdate::Gone,
                    ask: SideUpdate::Gone,
                    venue_update_id: None,
                });
                line(&self.log, format!("quoted {text}"));
            } else {
                line(&self.log, format!("dropped {text}"));
            }
            Ok(())
        }

        fn on_tick(&mut self, now_ns: u64, _out: &mut dyn EventSink) {
            line(&self.log, format!("on_tick {}", now_ns - T0));
        }

        /// Logged, and refused as a book not yet built, which the rotation
        /// steps past, unless the adapter was given `levels`: what a test
        /// reads is when the call came.
        fn snapshot(
            &self,
            _instrument: InstrumentRef,
            out: &mut dyn SnapshotSink,
        ) -> Result<DepthBound, AdapterError> {
            line(&self.log, "snapshot".to_owned());
            if self.levels == 0 {
                return Err(AdapterError::NotReady {
                    detail: "no book in this test adapter",
                });
            }
            for level in 0..self.levels {
                let px = format!("{}.{:02}", 90 + level / 100, level % 100);
                out.level(
                    dz_adapter_core::Side::Bid,
                    Scalar::text(&px),
                    Scalar::text("2.500"),
                    None,
                );
            }
            Ok(DepthBound::Complete)
        }

        /// Logged with its symbol. Refused while the book has no orders, or
        /// while it is the one rebuilding after a reset.
        fn snapshot_orders(
            &self,
            instrument: InstrumentRef,
            out: &mut dyn dz_adapter_core::OrderSnapshotSink,
        ) -> Result<(), AdapterError> {
            let symbol = self
                .handles
                .iter()
                .find(|(_, handle)| **handle == instrument)
                .map_or("?", |(symbol, _)| symbol.as_str());
            line(&self.log, format!("snapshot_orders {symbol}"));
            match self.rebuilding.get() {
                Some(rebuilding) if rebuilding == instrument => {
                    return Err(AdapterError::NotReady {
                        detail: "the book is rebuilding",
                    });
                }
                Some(_) => self.rebuilding.set(None),
                None => {}
            }
            if self.orders == 0 {
                return Err(AdapterError::NotReady {
                    detail: "no book in this test adapter",
                });
            }
            for order_id in 1..=self.orders {
                out.order(dz_adapter_core::RestingOrder {
                    order_id,
                    side: dz_adapter_core::Side::Bid,
                    px: Scalar::text("90.00"),
                    qty: Scalar::text("2.500"),
                    flags: dz_adapter_core::OrderFlags::NONE,
                    enter_ts_ns: 0,
                });
            }
            Ok(())
        }
    }

    struct NoMetrics;

    impl IngressObserver for NoMetrics {
        fn message(&self, _message_type: &'static str, _connection: &'static str) {}
        fn bytes(&self, _count: u64) {}
        fn duplicate(&self) {}
        fn parse_error(&self, _error: ParseError) {}
        fn connection_state(&self, _connection: &'static str, _connected: bool) {}
        fn reconnect(&self, _reason: DisconnectReason) {}
        fn connect_failure(&self, _reason: ConnectFailureReason) {}
        fn rate_limited(&self) {}
        fn adapter_error(&self, _error: AdapterError) {}
    }

    fn policy() -> Policy {
        Policy {
            connect_timeout: Duration::from_secs(5),
            backoff: BackoffPolicy::new(Duration::from_millis(500), Duration::from_secs(30))
                .expect("a valid pair"),
            rate_limit_per_second: 0,
            idle_timeout: None,
        }
    }

    fn message(connection: &'static str, at: u64, bytes: &'static [u8]) -> UpstreamRecord<'static> {
        UpstreamRecord::Message(dz_recorder_upstream::UpstreamMessage {
            connection,
            recv_ts_kind: RecvTsKindLabel::KernelSoftware.kind(),
            recv_ts_ns: T0 + at,
            bytes,
        })
    }

    fn connected(connection: &'static str, at: u64) -> UpstreamRecord<'static> {
        UpstreamRecord::Connected {
            connection,
            recv_ts_ns: T0 + at,
        }
    }

    fn disconnected(
        connection: &'static str,
        at: u64,
        reason: DisconnectReason,
    ) -> UpstreamRecord<'static> {
        UpstreamRecord::Disconnected {
            connection,
            recv_ts_ns: T0 + at,
            reason,
        }
    }

    fn recording(declared: &[ConnectionId], records: Vec<UpstreamRecord<'static>>) -> Recording {
        let header: Vec<UpstreamConnection> = declared
            .iter()
            .map(|c| UpstreamConnection {
                name: c.as_str().to_owned(),
                recv_ts_kind: RecvTsKindLabel::KernelSoftware,
            })
            .collect();
        Recording::from_records(&header, records, declared).expect("a valid recording")
    }

    /// One replay, as `compose_and_run` runs one: a harness publisher, its
    /// startup poll, then the inline loop with the real tick body. The log
    /// starts after the startup poll.
    struct Replayed {
        log: Vec<String>,
        exit: Exit,
        clock: RecordedClock,
        /// How long the log was when the first definition had reached the
        /// refdata port role, if one did.
        defined_at: Option<usize>,
    }

    /// The `Type ID` of an `InstrumentDefinition`.
    const DEFINITION: u8 = 0x02;

    async fn replay(recording: Recording, adapter: Logs) -> Replayed {
        replay_on_a_host(recording, adapter, Duration::ZERO).await
    }

    /// [`replay`] on a host that spends `per_payload` of its own clock on
    /// every payload.
    ///
    /// The publisher's clock is the host's: it follows the paused tokio
    /// clock, which the settle window passes, and moves on by `per_payload`
    /// at each payload, which the recorded phase never waits for. So a
    /// schedule read from it differs between two hosts, and one read from the
    /// recording does not.
    async fn replay_on_a_host(
        recording: Recording,
        adapter: Logs,
        per_payload: Duration,
    ) -> Replayed {
        replay_through(harness(feed()), recording, adapter, per_payload).await
    }

    /// [`replay_on_a_host`] through the publisher `h` builds, for a test
    /// that needs a feed the top-of-book harness does not carry.
    async fn replay_through(
        h: Harness,
        recording: Recording,
        mut adapter: Logs,
        per_payload: Duration,
    ) -> Replayed {
        let host = h.clock.clone();
        let refdata = h.refdata().clone();
        // The snapshot port role's recorder, on a harness with a depth feed:
        // after each tick that sent on it, the log gains its datagram count,
        // so a test reads where snapshot datagrams fell among the calls.
        let snapshots = h
            .mbp
            .as_ref()
            .or(h.mbo.as_ref())
            .and_then(|feed| feed.snapshot.clone());
        let mut snapshot_datagrams = 0;
        let publisher = RefCell::new(h.publisher);
        adapter.host = Some((host.clone(), per_payload));
        let log = Arc::clone(&adapter.log);
        let (inputs, clock, mut ticks) = recording.into_parts();
        let adapter: Arc<Mutex<Box<dyn Adapter>>> = Arc::new(Mutex::new(Box::new(adapter)));
        publisher
            .borrow_mut()
            .poll_listings(&mut **adapter.lock().expect("the adapter"));
        log.lock().expect("the log").clear();

        let inputs: Vec<(Box<dyn Input>, bool, Policy)> = inputs
            .into_iter()
            .map(|input| (Box::new(input) as Box<dyn Input>, true, policy()))
            .collect();
        let mut ticker = Ticker::new();
        let mut defined_at = None;
        let mut synced = tokio::time::Instant::now();
        let exit = publish_with(
            &adapter,
            inputs,
            || SharedSink(&publisher),
            &clock,
            &NoMetrics,
            &mut ticks,
            |tick| {
                let now = tokio::time::Instant::now();
                host.advance(now - synced);
                synced = now;
                let exit = ticker.tick(&publisher, &adapter, tick);
                if let Some(sent) = snapshots.as_ref().map(crate::harness::Recorder::len) {
                    if sent != snapshot_datagrams {
                        snapshot_datagrams = sent;
                        line(&log, format!("snapshot datagrams {sent}"));
                    }
                }
                if defined_at.is_none() && refdata.type_ids().contains(&DEFINITION) {
                    defined_at = Some(log.lock().expect("the log").len());
                }
                exit
            },
        )
        .await;
        let log = log.lock().expect("the log").clone();
        Replayed {
            log,
            exit,
            clock,
            defined_at,
        }
    }

    /// The settle ticks' polls, then everything after them, with every run of
    /// `poll_listings` collapsed to one line naming its length.
    fn collapsed(log: &[String]) -> (usize, Vec<String>) {
        let settle = log.iter().take_while(|l| *l == "poll_listings").count();
        let mut out: Vec<String> = Vec::new();
        let mut run = 0;
        for entry in &log[settle..] {
            if entry == "poll_listings" {
                run += 1;
                continue;
            }
            if run > 0 {
                out.push(format!("poll_listings x{run}"));
                run = 0;
            }
            out.push(entry.clone());
        }
        if run > 0 {
            out.push(format!("poll_listings x{run}"));
        }
        (settle, out)
    }

    fn strings(lines: &[&str]) -> Vec<String> {
        lines.iter().map(|l| (*l).to_owned()).collect()
    }

    const A: ConnectionId = ConnectionId::new("a");
    const B: ConnectionId = ConnectionId::new("b");

    /// Two connections, interleaved, and two records sharing a stamp, which
    /// replay in the order they were written.
    fn interleaved() -> Recording {
        recording(
            &[A, B],
            vec![
                message("a", 0, b"a0"),
                message("b", 1, b"b1"),
                message("a", TICK + 5, b"a2"),
                // `a`'s stamp, written after it, so it goes after it.
                message("b", TICK + 5, b"b3"),
            ],
        )
    }

    /// **The adapter sees the recording's order**: the opening connects in
    /// declared order, payloads in step order with their recorded stamps, the
    /// hook exactly where the ticks fall, then the closing disconnects. The
    /// listings are polled once a second of recorded time, so once in this
    /// recording, in the tail.
    #[tokio::test(start_paused = true)]
    async fn the_adapter_sees_the_recordings_order() {
        let replayed = replay(interleaved(), Logs::default()).await;
        let (_, log) = collapsed(&replayed.log);
        assert_eq!(
            log[..11],
            strings(&[
                "on_connected a",
                "on_connected b",
                "on_payload a 0 a0",
                "dropped a0",
                "on_payload b 1 b1",
                "dropped b1",
                // The tick at `t + TICK`, between the payloads it falls
                // between. No poll: a second of recorded time has not passed
                // since the startup poll.
                "on_tick 10000000",
                "on_payload a 10000005 a2",
                "dropped a2",
                "on_payload b 10000005 b3",
                "dropped b3",
                // The tail: 100 ticks, through the last stamp plus one second.
            ])[..],
        );
        let tail = &log[11..log.len() - 2];
        let ticks: Vec<&String> = tail.iter().filter(|l| l.starts_with("on_tick")).collect();
        assert_eq!(ticks.len(), 100, "{tail:?}");
        // One poll, at the tick one second after the startup poll, before
        // that tick's hook.
        let poll = tail
            .iter()
            .position(|l| l.starts_with("poll_listings"))
            .expect("a poll in the tail");
        assert_eq!(tail[poll], "poll_listings x1");
        assert_eq!(tail[poll + 1], "on_tick 1000000000");
        assert_eq!(tail.len(), 101, "{tail:?}");
        assert_eq!(
            log[log.len() - 2..],
            strings(&[
                "on_disconnected a remote_close",
                "on_disconnected b remote_close"
            ])[..]
        );
    }

    /// **No adapter call but the startup poll comes before the settle
    /// deadline**, and the definitions of what that poll admitted go out
    /// during the settle ticks, which is what the window is for. The settle
    /// ticks are timed by the host, so a listings poll or a hook from one
    /// would make the adapter's calls the host's. The startup poll is
    /// `compose_and_run`'s; this test makes it and starts the log after it.
    #[tokio::test(start_paused = true)]
    async fn no_adapter_call_but_the_startup_poll_comes_before_the_settle_deadline() {
        let started = tokio::time::Instant::now();
        let adapter = Logs {
            catalogue: vec!["X-Y".to_owned()],
            ..Logs::default()
        };
        let replayed = replay(interleaved(), adapter).await;
        let first_connect = replayed
            .log
            .iter()
            .position(|l| l.starts_with("on_connected"))
            .expect("a connect");
        assert_eq!(
            replayed.log[..first_connect],
            [] as [String; 0],
            "the adapter was called before the settle deadline"
        );
        assert!(
            replayed.defined_at.is_some_and(|at| at <= first_connect),
            "no definition went out before the first connect: {:?}",
            replayed.defined_at
        );
        assert!(
            tokio::time::Instant::now() - started >= super::SETTLE,
            "the replay ended inside the settle window"
        );
    }

    /// **A catalogue payload is admitted at the next listings poll on
    /// recorded time** (#152), as a live run admits it at its next poll. The
    /// startup poll is at the first stamp, and the next at the first tick a
    /// second of recorded time after it. So a market-data payload half a
    /// second after the catalogue is dropped, as is one just before that
    /// tick, and one after it is quoted.
    ///
    /// The tick body is the real one, against a harness publisher whose own
    /// clock has passed the settle window: on that clock the listings gate is
    /// open at the first recorded tick, which would admit the catalogue at
    /// 10 ms.
    #[tokio::test(start_paused = true)]
    async fn a_catalogue_payload_is_admitted_at_the_next_recorded_listings_poll() {
        const CATALOGUE: ConnectionId = ConnectionId::new("catalogue");
        const BOOK: ConnectionId = ConnectionId::new("book");
        const SECOND: u64 = 1_000_000_000;
        let recording = recording(
            &[CATALOGUE, BOOK],
            vec![
                message("catalogue", 0, b"X-Y"),
                message("book", SECOND / 2, b"X-Y"),
                message("book", SECOND - TICK + 5, b"X-Y"),
                message("book", SECOND + 5, b"X-Y"),
            ],
        );
        let replayed = replay(recording, Logs::default()).await;
        let (_, log) = collapsed(&replayed.log);
        let book: Vec<&str> = log
            .iter()
            .map(String::as_str)
            .filter(|l| {
                l.starts_with("on_payload book")
                    || l.starts_with("dropped")
                    || l.starts_with("quoted")
                    || l.starts_with("poll_listings")
            })
            .collect();
        assert_eq!(
            book,
            [
                "on_payload book 500000000 X-Y",
                "dropped X-Y",
                "on_payload book 990000005 X-Y",
                "dropped X-Y",
                // The tick at one second.
                "poll_listings x1",
                "on_payload book 1000000005 X-Y",
                "quoted X-Y",
                // The tail's own poll, a second after the last.
                "poll_listings x1",
            ],
            "{log:?}"
        );
    }

    /// **A connection that closes and reopens mid-window** gets its
    /// disconnect and its reconnect at their recorded places, and the other
    /// connection's payloads in between are delivered.
    #[tokio::test(start_paused = true)]
    async fn a_connection_that_closes_and_reopens_mid_window() {
        let recording = recording(
            &[A, B],
            vec![
                message("b", 0, b"b0"),
                disconnected("b", 1, DisconnectReason::Timeout),
                message("a", 2, b"a2"),
                message("a", 3, b"a3"),
                connected("b", 4),
                message("b", 5, b"b5"),
            ],
        );
        let replayed = replay(recording, Logs::default()).await;
        let (_, log) = collapsed(&replayed.log);
        let calls: Vec<&str> = log
            .iter()
            .map(String::as_str)
            .filter(|l| {
                !l.starts_with("dropped") && !l.starts_with("poll_") && !l.starts_with("on_tick")
            })
            .collect();
        assert_eq!(
            calls,
            [
                "on_connected a",
                "on_connected b",
                "on_payload b 0 b0",
                "on_disconnected b timeout",
                "on_payload a 2 a2",
                "on_payload a 3 a3",
                "on_connected b",
                "on_payload b 5 b5",
                "on_disconnected a remote_close",
                "on_disconnected b remote_close",
            ]
        );
    }

    /// **A connection the adapter refuses is passed over until its next
    /// recorded connect.** `on_connected(b)` errs once. Its payloads until the
    /// next recorded connect are not delivered, and counted.
    ///
    /// The `on_disconnected(b, remote_close)` right after the refusal is not
    /// in the recording. It is the driver's own: an `on_connected` that errs
    /// is torn down and owed its pairing (`Driver::cycle`), exactly as in a
    /// live run.
    #[tokio::test(start_paused = true)]
    async fn a_refused_connect_passes_the_connection_over() {
        let recording = recording(
            &[A, B],
            vec![
                message("a", 0, b"a0"),
                message("b", 1, b"b1"),
                message("a", 2, b"a2"),
                message("b", 3, b"b3"),
                disconnected("b", 4, DisconnectReason::Timeout),
                connected("b", 5),
                message("b", 6, b"b6"),
                message("a", 7, b"a7"),
            ],
        );
        let adapter = Logs {
            refuse: Some(B),
            ..Logs::default()
        };
        let replayed = replay(recording, adapter).await;
        let (_, log) = collapsed(&replayed.log);
        let calls: Vec<&str> = log
            .iter()
            .map(String::as_str)
            .filter(|l| {
                !l.starts_with("dropped") && !l.starts_with("poll_") && !l.starts_with("on_tick")
            })
            .collect();
        assert_eq!(
            calls,
            [
                "on_connected a",
                "on_connected b",
                // The driver's own, for the refusal: see above.
                "on_disconnected b remote_close",
                "on_payload a 0 a0",
                "on_payload a 2 a2",
                "on_connected b",
                "on_payload b 6 b6",
                "on_payload a 7 a7",
                "on_disconnected a remote_close",
                "on_disconnected b remote_close",
            ]
        );
        // `b1`, `b3` and `b`'s recorded disconnect.
        assert_eq!(super::lock(&replayed.clock.cursor).passed_over_total, 3);
    }

    /// **Every close is delivered before the process ends.** `b` ends for good
    /// mid-window, so its driver asks to reconnect long before the recording
    /// is spent. Its connect waits for every step to be taken, so `a`'s later
    /// payload and its closing `on_disconnected` reach the adapter before the
    /// run returns the consistency guard.
    #[tokio::test(start_paused = true)]
    async fn every_close_is_delivered_before_the_process_ends() {
        let recording = recording(
            &[A, B],
            vec![
                message("a", 0, b"a0"),
                message("b", 1, b"b1"),
                disconnected("b", 2, DisconnectReason::Timeout),
                message("a", TICK + 5, b"a2"),
            ],
        );
        let replayed = replay(recording, Logs::default()).await;
        assert!(
            matches!(replayed.exit, Exit::ConsistencyGuard(_)),
            "{:?}",
            replayed.exit
        );
        let calls: Vec<&String> = replayed
            .log
            .iter()
            .filter(|l| l.starts_with("on_disconnected") || l.starts_with("on_payload"))
            .collect();
        assert_eq!(
            calls,
            [
                "on_payload a 0 a0",
                "on_payload b 1 b1",
                "on_disconnected b timeout",
                "on_payload a 10000005 a2",
                "on_disconnected a remote_close",
            ]
        );
    }

    /// **Two replays of one object on hosts of different speeds log the same
    /// calls.** One host spends nothing on a payload, the other 300 ms of its
    /// own clock, which is the publisher's. A listings poll read from that
    /// clock falls between different payloads on the two, so which payloads
    /// are quoted would differ. The recording spans more than two seconds and
    /// its catalogue grows in the middle, so the polls decide what is quoted.
    ///
    /// The whole logs are compared. The wall ticks before the first step and
    /// after the last, whose count is the host's, call the adapter not at
    /// all.
    #[tokio::test(start_paused = true)]
    async fn two_replays_at_different_host_speeds_log_the_same_calls() {
        const MS: u64 = 1_000_000;
        let records = || {
            vec![
                message("catalogue", 0, b"X-Y"),
                message("book", 3, b"X-Y"),
                message("book", 2 * TICK, b"X-Y"),
                disconnected("book", 3 * TICK, DisconnectReason::RateLimit),
                connected("book", 4 * TICK),
                message("book", 4 * TICK + 1, b"X-Y"),
                message("book", 1_200 * MS, b"X-Y"),
                message("catalogue", 1_300 * MS, b"Z-W"),
                message("book", 1_500 * MS, b"Z-W"),
                message("book", 2_100 * MS, b"Z-W"),
                message("book", 2_100 * MS, b"X-Y"),
            ]
        };
        let declared = [ConnectionId::new("catalogue"), ConnectionId::new("book")];
        let quick = replay_on_a_host(
            recording(&declared, records()),
            Logs::default(),
            Duration::ZERO,
        )
        .await
        .log;
        let slow = replay_on_a_host(
            recording(&declared, records()),
            Logs::default(),
            Duration::from_millis(300),
        )
        .await
        .log;
        assert_eq!(quick, slow);
        let outcomes: Vec<&str> = quick
            .iter()
            .map(String::as_str)
            .filter(|l| l.starts_with("quoted") || l.starts_with("dropped"))
            .collect();
        assert_eq!(
            outcomes,
            [
                "dropped X-Y",
                "dropped X-Y",
                "dropped X-Y",
                "quoted X-Y",
                "dropped Z-W",
                "quoted Z-W",
                "quoted X-Y",
            ]
        );
    }

    /// **A replay's periodic snapshots fall on recorded time**, so they come
    /// between the same payloads on every host, and none comes before the
    /// first connect. The rotation is on a depth feed of one admitted
    /// instrument, a snapshot due every 100 ms. On the publisher's clock,
    /// which is the host's, the settle ticks would take one about every
    /// 100 ms of the 1.5 s window, and the slow host's 300 ms per payload
    /// would move the rest between different payloads.
    #[tokio::test(start_paused = true)]
    async fn a_replays_periodic_snapshots_fall_on_recorded_time() {
        const MS: u64 = 1_000_000;
        let records = || {
            vec![
                message("book", 0, b"X-Y"),
                message("book", 150 * MS, b"X-Y"),
                message("book", 300 * MS, b"X-Y"),
                message("book", 450 * MS, b"X-Y"),
            ]
        };
        let declared = [ConnectionId::new("book")];
        let on_a_host = |per_payload| {
            replay_through(
                harness(depth_feed_with_rotation(Duration::from_millis(100))),
                recording(&declared, records()),
                Logs {
                    catalogue: vec!["X-Y".to_owned()],
                    ..Logs::default()
                },
                per_payload,
            )
        };
        let quick = on_a_host(Duration::ZERO).await.log;
        let slow = on_a_host(Duration::from_millis(300)).await.log;

        let first_connect = quick
            .iter()
            .position(|l| l.starts_with("on_connected"))
            .expect("a connect");
        assert!(
            !quick[..first_connect].iter().any(|l| l == "snapshot"),
            "a periodic snapshot came before the first connect: {quick:?}"
        );
        // The first recorded tick, one tick after the first stamp, schedules
        // the first snapshot 100 ms on, and the hook runs before it in that
        // tick's body. The ticks run to a second after the last stamp.
        let taken = quick.iter().filter(|l| *l == "snapshot").count();
        assert_eq!(taken, 14, "{quick:?}");
        let first = quick
            .iter()
            .position(|l| l == "snapshot")
            .expect("a snapshot");
        assert_eq!(quick[first - 1], "on_tick 110000000");
        assert_eq!(quick, slow);
    }

    /// **A replay's paced snapshot datagrams fall on recorded time too.** A
    /// book of 1,000 levels is 28 datagrams, which leave over four recorded
    /// ticks: 8, 8, 8, then 4. Two runs of one recording on hosts of
    /// different speeds put every snapshot datagram between the same calls.
    ///
    /// **The revert:** accrue the pacer on the publisher's clock under
    /// `Snapshots::At`. On the quick host that clock barely moves during the
    /// recorded phase, so after its first eight datagrams a snapshot stalls,
    /// and on the slow host each payload refills it.
    #[tokio::test(start_paused = true)]
    async fn paced_snapshot_datagrams_fall_on_recorded_time() {
        const MS: u64 = 1_000_000;
        let records = || {
            vec![
                message("book", 0, b"X-Y"),
                message("book", 150 * MS, b"X-Y"),
                message("book", 300 * MS, b"X-Y"),
                message("book", 450 * MS, b"X-Y"),
            ]
        };
        let declared = [ConnectionId::new("book")];
        let on_a_host = |per_payload| {
            replay_through(
                harness(depth_feed_with_rotation(Duration::from_millis(100))),
                recording(&declared, records()),
                Logs {
                    catalogue: vec!["X-Y".to_owned()],
                    levels: 1_000,
                    ..Logs::default()
                },
                per_payload,
            )
        };
        let quick = on_a_host(Duration::ZERO).await.log;
        let slow = on_a_host(Duration::from_millis(300)).await.log;

        // Each count, with the recorded tick it followed.
        let mut sent: Vec<(u64, usize)> = Vec::new();
        let mut at = None;
        for entry in &quick {
            if let Some(ns) = entry.strip_prefix("on_tick ") {
                at = Some(ns.parse::<u64>().expect("a time"));
            } else if let Some(count) = entry.strip_prefix("snapshot datagrams ") {
                let at = at.expect("snapshot datagrams leave on recorded ticks");
                sent.push((at, count.parse().expect("a count")));
            }
        }
        let captures = quick.iter().filter(|l| *l == "snapshot").count();
        assert!(captures >= 10, "{quick:?}");
        assert_eq!(sent.len(), captures * 4, "{sent:?}");
        for (capture, group) in sent.chunks(4).enumerate() {
            let base = capture * 28;
            assert_eq!(
                group.iter().map(|(_, n)| *n - base).collect::<Vec<_>>(),
                [8, 16, 24, 28],
                "{sent:?}"
            );
            for pair in group.windows(2) {
                assert_eq!(pair[1].0 - pair[0].0, TICK, "{sent:?}");
            }
        }
        assert_eq!(quick, slow);
    }

    /// **A replay drains its last snapshot.** At 10 datagrams a second, a
    /// book of 1,000 orders is 38 datagrams, which the second of recorded
    /// tail cannot carry. A reset before the rotation's first capture finds
    /// nothing in flight, so it charges the pacer nothing. It owes `X-Y` a
    /// recovery that the adapter refuses until it has read `Z-W`, and by
    /// then the rotation's capture of `Z-W` holds the slot, so the recovery
    /// waits behind it. A reset with a snapshot in flight would leave a debt
    /// that holds the rotation, and nothing would fill the slot. The last recorded tick finishes the snapshot in
    /// flight, serves the recovery at the reset's anchor, and starts no new
    /// capture. The drain calls no adapter method but the recovery's, so two
    /// hosts of different speeds log the same calls.
    ///
    /// **The revert:** pace the last recorded tick as any other. The run
    /// ends with `Z-W`'s snapshot cut short and the recovery never sent.
    #[tokio::test(start_paused = true)]
    async fn a_replay_drains_its_last_snapshot_and_serves_the_recovery_behind_it() {
        const MS: u64 = 1_000_000;
        let records = || {
            vec![
                message("book", 0, b"X-Y"),
                message("book", 20 * MS, b"reset X-Y"),
                message("book", 160 * MS, b"X-Y"),
            ]
        };
        let declared = [ConnectionId::new("book")];
        let on_a_host = |per_payload| {
            let feed = crate::config::Feed {
                snapshot_rate: std::num::NonZeroU32::new(10),
                send_buffer_bytes: None,
                ..order_feed_with_rotation(Duration::from_millis(100))
            };
            let h = harness(feed);
            let recorders = h.mbo.clone().expect("a market-by-order feed");
            async move {
                let replayed = replay_through(
                    h,
                    recording(&declared, records()),
                    Logs {
                        catalogue: vec!["X-Y".to_owned(), "Z-W".to_owned()],
                        orders: 1_000,
                        ..Logs::default()
                    },
                    per_payload,
                )
                .await;
                (replayed.log, recorders)
            }
        };
        let (quick, recorders) = on_a_host(Duration::ZERO).await;
        let (slow, _) = on_a_host(Duration::from_millis(300)).await;
        assert_eq!(quick, slow);

        // The drained tick: the recovery's capture and nothing else.
        let last_tick = quick
            .iter()
            .rposition(|l| l.starts_with("on_tick"))
            .expect("ticks");
        let drained: Vec<&str> = quick[last_tick + 1..]
            .iter()
            .map(String::as_str)
            .filter(|l| l.starts_with("snapshot_orders"))
            .collect();
        assert_eq!(drained, ["snapshot_orders X-Y"], "{quick:?}");

        // Every group whole, the last one the recovery at the reset's anchor.
        let messages = recorders
            .snapshot
            .as_ref()
            .expect("a snapshot port")
            .messages();
        let type_ids: Vec<u8> = messages.iter().map(|(t, _)| *t).collect();
        const BEGIN: u8 = 0x20;
        const END: u8 = 0x22;
        let begins: Vec<usize> = (0..type_ids.len())
            .filter(|&i| type_ids[i] == BEGIN)
            .collect();
        let ends: Vec<usize> = (0..type_ids.len())
            .filter(|&i| type_ids[i] == END)
            .collect();
        assert!(begins.len() >= 2, "{begins:?}");
        assert_eq!(begins.len(), ends.len(), "a group was cut short");
        for (begin, end) in begins.iter().zip(&ends) {
            assert_eq!(end - begin, 1_001, "a group was cut short");
        }

        let reset = recorders
            .mktdata
            .messages()
            .into_iter()
            .find(|(t, _)| *t == 0x14)
            .map(|(_, bytes)| dz_edge_core::InstrumentReset::decode(&bytes).expect("composed"))
            .expect("the reset");
        let last = *begins.last().expect("a begin");
        let recovery = dz_edge_mbo::SnapshotBegin::decode(&messages[last].1).expect("composed");
        assert_eq!(recovery.anchor_seq, reset.new_anchor_seq);
    }

    /// **The time hook sees recorded times**: at `t_payload + k * TICK`,
    /// between the same payloads as the ticks, and never during the settle
    /// ticks, which carry no time.
    #[tokio::test(start_paused = true)]
    async fn the_time_hook_sees_recorded_times() {
        let recording = recording(
            &[A],
            vec![message("a", 7, b"a0"), message("a", 7 + 3 * TICK, b"a1")],
        );
        let replayed = replay(recording, Logs::default()).await;
        let first_connect = replayed
            .log
            .iter()
            .position(|l| l.starts_with("on_connected"))
            .expect("a connect");
        assert!(
            !replayed.log[..first_connect]
                .iter()
                .any(|l| l.starts_with("on_tick")),
            "the hook ran during the settle ticks"
        );
        let calls: Vec<&str> = replayed.log[first_connect..]
            .iter()
            .map(String::as_str)
            .filter(|l| l.starts_with("on_tick") || l.starts_with("on_payload"))
            .take(6)
            .collect();
        assert_eq!(
            calls,
            [
                "on_payload a 7 a0",
                "on_tick 10000007",
                "on_tick 20000007",
                "on_tick 30000007",
                "on_payload a 30000007 a1",
                "on_tick 40000007",
            ]
        );
    }

    // -----------------------------------------------------------------------
    // Replay against the live run it recorded
    // -----------------------------------------------------------------------

    /// An adapter whose events depend on how two connections interleave: it
    /// quotes an instrument only once both `a` and `b` have reported it, and
    /// copies the receive stamp into `source_ts_ns`. Its listings are static,
    /// admitted by the startup poll.
    #[derive(Default)]
    struct Joins {
        reported: HashMap<String, [bool; 2]>,
        handles: HashMap<String, InstrumentRef>,
    }

    impl Adapter for Joins {
        fn message_types(&self) -> &[&'static str] {
            &["quote"]
        }

        fn poll_listings(&mut self, out: &mut dyn ListingSink) {
            for symbol in ["X-Y", "Z-W"] {
                if let Some(handle) = out.list(&spec(symbol)) {
                    self.handles.insert(symbol.to_owned(), handle);
                }
            }
        }

        fn on_payload(
            &mut self,
            payload: &Payload<'_>,
            out: &mut dyn EventSink,
        ) -> Result<(), ParseError> {
            let symbol = String::from_utf8_lossy(payload.bytes).into_owned();
            let side = usize::from(payload.connection != A);
            let seen = self.reported.entry(symbol.clone()).or_default();
            seen[side] = true;
            if seen == &[true, true] {
                if let Some(&instrument) = self.handles.get(&symbol) {
                    out.upstream_message("quote");
                    out.event(Event::Quote {
                        instrument,
                        source_ts_ns: payload.recv_ts_ns,
                        bid: SideUpdate::Gone,
                        ask: SideUpdate::Gone,
                        venue_update_id: None,
                    });
                }
            }
            Ok(())
        }
    }

    /// Each event's `Debug` text, tagged with the connection and the payload
    /// stamp it arrived under.
    struct Tagged {
        connection: &'static str,
        scope: Option<u64>,
        log: Log,
    }

    impl EventSink for Tagged {
        fn upstream_message(&mut self, _message_type: &'static str) {}

        fn payload_scope(&mut self, recv_ts_ns: Option<u64>) {
            self.scope = recv_ts_ns;
        }

        fn event(&mut self, event: Event<'_>) {
            line(
                &self.log,
                format!(
                    "{} {:?} {event:?}",
                    self.connection,
                    self.scope.map(|at| at - T0)
                ),
            );
        }
    }

    /// One sink per input, in input order: `a`'s, then `b`'s.
    fn tagged(log: &Log) -> impl FnMut() -> Tagged + '_ {
        let mut next = 0;
        move || {
            let connection = ["a", "b"][next];
            next += 1;
            Tagged {
                connection,
                scope: None,
                log: Arc::clone(log),
            }
        }
    }

    /// The live run's clock: the paused tokio clock, on the recording's
    /// timeline.
    struct Paused {
        base: tokio::time::Instant,
    }

    impl Paused {
        fn elapsed_ns(&self) -> u64 {
            u64::try_from(self.base.elapsed().as_nanos()).expect("small")
        }
    }

    impl dz_ingress_core::Clock for Paused {
        fn wall_ns(&self) -> u64 {
            T0 + self.elapsed_ns()
        }

        fn steady_ns(&self) -> u64 {
            self.elapsed_ns()
        }

        fn sleep(&self, duration: Duration) -> dz_ingress_core::BoxFuture<'_, ()> {
            Box::pin(tokio::time::sleep(duration))
        }
    }

    /// One scripted step of a live connection, in milliseconds after the
    /// run starts.
    #[derive(Clone, Copy)]
    enum Live {
        /// Wake at `wake`, and deliver `bytes` stamped `stamp`. A stamp below
        /// the wake is a kernel stamp read late.
        Payload {
            wake: u64,
            stamp: u64,
            bytes: &'static [u8],
        },
        /// Wake at `wake`, and end with `timeout`.
        End { wake: u64 },
    }

    const MS: u64 = 1_000_000;

    /// When every live connection gives up, after its script.
    const FINISH_MS: u64 = 3_000;

    /// A live connection: it sleeps until each step's time, and writes what it
    /// delivered, and its connects and ends, into one shared object as a
    /// recorder would.
    struct Scripted {
        connection: ConnectionId,
        index: u16,
        script: std::collections::VecDeque<Live>,
        writer: Arc<Mutex<UpstreamSegmentWriter<Vec<u8>>>>,
        base: tokio::time::Instant,
    }

    impl Scripted {
        fn now_ns(&self) -> u64 {
            T0 + u64::try_from(self.base.elapsed().as_nanos()).expect("small")
        }

        fn writer(&self) -> std::sync::MutexGuard<'_, UpstreamSegmentWriter<Vec<u8>>> {
            self.writer.lock().expect("the writer")
        }
    }

    impl Input for Scripted {
        fn connection(&self) -> ConnectionId {
            self.connection
        }

        fn connect(
            &mut self,
            _timeout: Duration,
        ) -> dz_ingress_core::BoxFuture<'_, Result<(), dz_ingress_core::IngressError>> {
            Box::pin(async move {
                let now_ns = self.now_ns();
                self.writer()
                    .write_connected(self.index, now_ns)
                    .expect("recorded");
                Ok(())
            })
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
            Box::pin(async move {
                match self.script.pop_front() {
                    Some(Live::Payload { wake, stamp, bytes }) => {
                        tokio::time::sleep_until(self.base + Duration::from_nanos(wake * MS)).await;
                        self.writer()
                            .write_message(self.index, T0 + stamp * MS, bytes)
                            .expect("recorded");
                        Ok(dz_ingress_core::Received::Payload {
                            bytes,
                            ts_ns: Some(T0 + stamp * MS),
                        })
                    }
                    Some(Live::End { wake }) => {
                        tokio::time::sleep_until(self.base + Duration::from_nanos(wake * MS)).await;
                        let now_ns = self.now_ns();
                        self.writer()
                            .write_disconnected(self.index, now_ns, DisconnectReason::Timeout)
                            .expect("recorded");
                        Err(dz_ingress_core::IngressError::ended(
                            DisconnectReason::Timeout,
                            "scripted",
                        ))
                    }
                    None => {
                        tokio::time::sleep_until(self.base + Duration::from_nanos(FINISH_MS * MS))
                            .await;
                        Err(dz_ingress_core::IngressError::fatal("the script is spent"))
                    }
                }
            })
        }

        fn shutdown(&mut self) -> dz_ingress_core::BoxFuture<'_, ()> {
            Box::pin(async {})
        }
    }

    /// `a` and `b`'s scripts. `a`'s third payload woke at 40 ms with a kernel
    /// stamp of 25 ms, below `a`'s 30 ms before it: the stamp that goes back
    /// within one connection. The recorder writes it where `a` read it, and
    /// the replay delivers records in that order, so it keeps its place; only
    /// its stamp tells it apart, which is what fails if the replay lets the
    /// driver stamp it. `b` times out at 50 ms and reconnects after its
    /// backoff, and `a` delivers in between.
    fn scripts() -> [Vec<Live>; 2] {
        let payload = |wake, stamp, bytes| Live::Payload { wake, stamp, bytes };
        [
            vec![
                payload(10, 10, b"X-Y"),
                payload(30, 30, b"Z-W"),
                payload(40, 25, b"X-Y"),
                payload(60, 60, b"X-Y"),
                payload(1_200, 1_200, b"X-Y"),
                payload(2_100, 2_100, b"Z-W"),
            ],
            vec![
                payload(20, 20, b"X-Y"),
                payload(42, 42, b"Z-W"),
                payload(45, 45, b"X-Y"),
                Live::End { wake: 50 },
                payload(2_000, 2_000, b"X-Y"),
            ],
        ]
    }

    /// The live run: both scripted connections through the inline loop under
    /// the paused clock. The event log, and the object it recorded.
    async fn live() -> (Vec<String>, Vec<u8>) {
        let header: Vec<UpstreamConnection> = [A, B]
            .iter()
            .map(|c| UpstreamConnection {
                name: c.as_str().to_owned(),
                recv_ts_kind: RecvTsKindLabel::KernelSoftware,
            })
            .collect();
        let writer = Arc::new(Mutex::new(
            UpstreamSegmentWriter::open(Vec::new(), &header).expect("a header"),
        ));
        let base = tokio::time::Instant::now();
        let clock = Paused { base };
        let inputs: Vec<(Box<dyn Input>, bool, Policy)> = [A, B]
            .into_iter()
            .zip(scripts())
            .enumerate()
            .map(|(index, (connection, script))| {
                let input = Scripted {
                    connection,
                    index: u16::try_from(index).expect("two"),
                    script: script.into(),
                    writer: Arc::clone(&writer),
                    base,
                };
                (Box::new(input) as Box<dyn Input>, true, policy())
            })
            .collect();

        let log: Log = Arc::default();
        let adapter: Arc<Mutex<Box<dyn Adapter>>> =
            Arc::new(Mutex::new(Box::new(Joins::default())));
        let mut listings = AdmitsAll::default();
        adapter.lock().expect("held").poll_listings(&mut listings);
        let tick_adapter = Arc::clone(&adapter);
        let mut ticks = crate::inline::WallTicks::new(&clock);
        publish_with(
            &adapter,
            inputs,
            tagged(&log),
            &clock,
            &NoMetrics,
            &mut ticks,
            |_tick| {
                tick_adapter
                    .lock()
                    .expect("held")
                    .poll_listings(&mut listings);
                None
            },
        )
        .await;

        let object = Arc::try_unwrap(writer)
            .expect("the inputs are gone")
            .into_inner()
            .expect("the writer")
            .finish()
            .expect("flushed");
        let events = log.lock().expect("the log").clone();
        (events, object)
    }

    /// The event log of a replay of `object`, through the same loop.
    async fn replayed_events(object: &[u8]) -> Vec<String> {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let path = dir.path().join("live.dzus");
        std::fs::write(&path, object).expect("written");
        let recording = Recording::open(&path, &[A, B]).expect("the live run's object replays");
        let (inputs, clock, mut ticks) = recording.into_parts();
        let inputs: Vec<(Box<dyn Input>, bool, Policy)> = inputs
            .into_iter()
            .map(|input| (Box::new(input) as Box<dyn Input>, true, policy()))
            .collect();

        let log: Log = Arc::default();
        let adapter: Arc<Mutex<Box<dyn Adapter>>> =
            Arc::new(Mutex::new(Box::new(Joins::default())));
        let mut listings = AdmitsAll::default();
        adapter.lock().expect("held").poll_listings(&mut listings);
        let tick_adapter = Arc::clone(&adapter);
        publish_with(
            &adapter,
            inputs,
            tagged(&log),
            &clock,
            &NoMetrics,
            &mut ticks,
            |_tick| {
                tick_adapter
                    .lock()
                    .expect("held")
                    .poll_listings(&mut listings);
                None
            },
        )
        .await;
        let events = log.lock().expect("the log").clone();
        events
    }

    /// **A replay emits what the live run it recorded emitted.** The adapter
    /// joins two connections, so the events depend on their interleaving, and
    /// one of `a`'s stamps goes backwards, so a replay that let the driver
    /// stamp the payload would quote it at the largest stamp taken so far.
    #[tokio::test(start_paused = true)]
    async fn a_replay_emits_what_the_live_run_emitted() {
        let (live_events, object) = live().await;
        assert!(
            live_events.len() >= 6,
            "the live run quoted too little to compare: {live_events:?}"
        );
        assert!(
            live_events
                .iter()
                .any(|e| e.starts_with("a Some(25000000)")),
            "the stamp that went back produced no quote: {live_events:?}"
        );
        let replayed = replayed_events(&object).await;
        assert_eq!(replayed, live_events);
    }

    /// **Replaying the same object twice emits the same events.**
    #[tokio::test(start_paused = true)]
    async fn replaying_twice_emits_the_same_events() {
        let (_, object) = live().await;
        let first = replayed_events(&object).await;
        let second = replayed_events(&object).await;
        assert!(!first.is_empty());
        assert_eq!(first, second);
    }
}
