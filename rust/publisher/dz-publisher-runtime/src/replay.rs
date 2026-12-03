//! An `Input` that reads payloads from a directory instead of a connection.
//!
//! `[adapter.replay]` was a configuration key with nothing behind it: it
//! parsed, and [`run`](crate::run()) did not read it. This is what it now
//! selects, and it exists so that the one path a venue's `main` actually calls
//! can be exercised end to end without a network — the real config, the real
//! registry, the real adapter, the real lowering, the real sockets, and
//! recorded upstream bytes in place of a live venue.
//!
//! # Why this is an `Input` and not something new
//!
//! Because a replay *is* a transport: it produces payloads and knows nothing
//! about what they mean. Making it anything else would have put a second way to
//! reach an adapter beside the one the boundary defines, and then two paths to
//! keep in step. The adapter cannot tell the difference, which is the property
//! that makes the exercise worth anything — and it is the same property that
//! lets the same adapter be re-run offline over an archive.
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
//! # One connection, however many `[[source]]` blocks a document declares
//!
//! [`run`](crate::run()) replaces **every** enabled block with a single one of
//! these, named after the primary: a fixture directory is one recording, so
//! replaying it once per block would publish every payload as many times as
//! there are enabled blocks. A replay therefore drives one connection. Every
//! payload reaches the adapter on that [`ConnectionId`], only that connection
//! sees `on_connected` and `on_disconnected`, and the ingress metric families
//! labelled by `connection` are pre-created from the substituted list — one
//! `connection` value, not one per enabled block. So the primary's own entry is
//! all an offline run exercises, and nothing that turns on *which* connection
//! delivered a payload is exercised at all. `BRINGING-UP-A-FEED.md` states the
//! whole of it for a venue planning an offline proof, the exit code a spent
//! recording produces included.
//!
//! # What it does not pretend to be
//!
//! It is not the archive format the offline re-lowering will read. That format
//! has to guarantee receive order and carry the connection each payload arrived
//! on; this reads files in name order and calls that the order. It is a
//! development and validation vehicle, and the doc on
//! [`ReplayInput::open`] says what it assumes.
//!
//! # A recording of several connections
//!
//! [`Recording`] is the other shape: one upstream object, the format the
//! recorder writes, holding every connection's payloads with their receive
//! stamps and the connects and disconnects between them. [`Recording::steps`]
//! is the single statement of the order a recording replays in.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use dz_adapter_core::{
    ConnectionId, DisconnectReason, RecordedTicks, RECORDED_TICK_TAIL, TICK_INTERVAL,
};
use dz_ingress_core::{BoxFuture, IngressError, Input, Received, StampSource, UpstreamMessage};
use dz_recorder_upstream::{
    RecvTsKindLabel, UpstreamConnection, UpstreamFormatError, UpstreamObjectReader, UpstreamRecord,
};
use thiserror::Error;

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
    #[error("it cannot be read: {source}")]
    Read {
        #[source]
        source: std::io::Error,
    },

    /// The file is a zstd frame, as the recorder publishes objects by default.
    #[error("it is zstd-compressed; decompress it with `zstd -d` first")]
    Compressed,

    /// The file is not an upstream object this build can read.
    #[error("it is not an upstream object this build can read: {source}")]
    Format {
        #[source]
        source: UpstreamFormatError,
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
    /// [`RecordedTicks`](dz_adapter_core::RecordedTicks).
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
/// steps, in order:
///
/// 1. **Opening connects.** A `Connected` at the object's smallest stamp for
///    every connection that starts the window up, in declared order. A
///    connection starts up unless its first record is `connected`.
/// 2. **Recorded steps, merged.** Each connection's records keep their
///    recorded order. At each step, the head with the smallest stamp goes
///    next; between equal stamps, the record earlier in the object goes next.
///    A global sort on stamp is not used: when a connection's stamps go
///    backwards (a wall-clock step, or a kernel stamp on a socket read late),
///    a sort reorders that connection's payloads, which its transport never
///    did, and a book built from them is corrupt. For an object written in
///    yield order with stamps that never decrease, the merge is record order.
/// 3. **Ticks.** The `Tick` steps come from one
///    [`RecordedTicks`](dz_adapter_core::RecordedTicks), the one definition
///    of when an offline run ticks. **The grid starts at the first payload's
///    stamp**, in replay order, as the re-lowering's does, so one object
///    ticks on one grid in both places. Connection steps before the first
///    payload get no ticks. From the first payload on, every recorded step's
///    stamp is fed to it in merged order. So ticks fall at
///    `t_payload + k * TICK_INTERVAL`, a tick at exactly a step's stamp comes
///    before that step, and ticks never go backwards. After the last recorded
///    step, the ticks through the largest stamp plus
///    [`RECORDED_TICK_TAIL`](dz_adapter_core::RECORDED_TICK_TAIL) follow, so a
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
    /// The recorded steps, merged, without ticks.
    recorded: Vec<Step>,
    /// Declared indices of the connections still up after their last record.
    closing: Vec<usize>,
    first_ns: u64,
    last_ns: u64,
}

impl Recording {
    /// Read and check an upstream object against the declared connections.
    ///
    /// The whole file is read at once. A replay needs every connection's head
    /// to merge, and a window is what one segment holds.
    ///
    /// # Errors
    ///
    /// [`ReplayError`]: the file cannot be read or is compressed, it is not an
    /// upstream object, or it fails a check [`from_records`](Self::from_records)
    /// makes.
    pub fn open(path: &Path, declared: &[ConnectionId]) -> Result<Self, ReplayError> {
        let bytes = std::fs::read(path).map_err(|source| ReplayError::Read { source })?;
        if bytes.starts_with(&ZSTD_MAGIC) {
            return Err(ReplayError::Compressed);
        }
        let format = |source| ReplayError::Format { source };
        let mut reader =
            UpstreamObjectReader::open(path.display().to_string(), &bytes[..]).map_err(format)?;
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
    /// [`ReplayError::NoPayload`] when there is no message.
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
            order: Order::new(),
        }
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
        (self.first_ns, self.last_ns)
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
    /// Whether a payload has been handed out yet. The grid starts at the
    /// first one, so the steps before it are fed to no schedule.
    started: bool,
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
    fn new() -> Self {
        Self {
            phase: Phase::Opening(0),
            ticks: RecordedTicks::new(TICK_INTERVAL),
            started: false,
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
                            at_ns: recording.first_ns,
                        });
                    }
                    None => self.phase = Phase::Recorded(0),
                },
                Phase::Recorded(i) => match recording.recorded.get(i) {
                    Some(step) => {
                        // The first payload starts the grid: its `up_to` call
                        // is the schedule's first, which yields nothing. A
                        // connection step before it is fed to no schedule, as
                        // the re-lowering, which reads messages only, feeds
                        // it none.
                        self.started |= matches!(step, Step::Payload { .. });
                        // One tick at a time: a tick `up_to` has not yet
                        // yielded is still owed, so asking again for the same
                        // stamp yields the next one, and the step goes when
                        // none is left.
                        if self.started {
                            if let Some(at_ns) = self.ticks.up_to(step.at_ns()).next() {
                                return Some(Step::Tick { at_ns });
                            }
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
    /// Each declared connection's records, as positions in `records`.
    per_connection: Vec<Vec<usize>>,
    /// Every record, as the step it becomes, in object order.
    records: Vec<Step>,
    payloads: Vec<Vec<u8>>,
    first_ns: u64,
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
            per_connection: vec![Vec::new(); n],
            records: Vec::new(),
            payloads: Vec::new(),
            first_ns: u64::MAX,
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

        self.first_ns = self.first_ns.min(step.at_ns());
        self.last_ns = self.last_ns.max(step.at_ns());
        self.per_connection[index].push(position);
        self.records.push(step);
        Ok(())
    }

    fn finish(self) -> Result<Recording, ReplayError> {
        if self.payloads.is_empty() {
            return Err(ReplayError::NoPayload);
        }
        let recorded = merge(&self.records, &self.per_connection);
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
            first_ns: self.first_ns,
            last_ns: self.last_ns,
        })
    }
}

/// The recorded steps, merged: each connection in its own record order, the
/// head with the smallest stamp next, and between equal stamps the record
/// earlier in the object.
///
/// A heap of each connection's head, keyed on `(stamp, position)`. The
/// position makes the key unique, so the order is total and the same on every
/// run.
fn merge(records: &[Step], per_connection: &[Vec<usize>]) -> Vec<Step> {
    let head = |connection: usize, at: usize| {
        per_connection[connection]
            .get(at)
            .map(|&position| Reverse((records[position].at_ns(), position, connection, at)))
    };
    let mut heads: BinaryHeap<_> = (0..per_connection.len())
        .filter_map(|connection| head(connection, 0))
        .collect();
    let mut merged = Vec::with_capacity(records.len());
    while let Some(Reverse((_, position, connection, at))) = heads.pop() {
        merged.push(records[position]);
        if let Some(next) = head(connection, at + 1) {
            heads.push(next);
        }
    }
    merged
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
    const C: ConnectionId = ConnectionId::new("c");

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

    /// **Records written connection by connection come out in stamp order.**
    ///
    /// A tool that writes an object from several captures may write all of one
    /// connection, then the next. The replay interleaves them by stamp. The
    /// header lists the connections in another order than the document, and
    /// the opening and closing steps follow the document's.
    #[test]
    fn three_connections_interleave_by_stamp() {
        let recording = recording(
            &["c", "b", "a"],
            vec![
                message("a", T0 + 1, b"a1"),
                message("a", T0 + 4, b"a4"),
                message("a", T0 + 7, b"a7"),
                message("b", T0 + 2, b"b2"),
                message("b", T0 + 5, b"b5"),
                message("b", T0 + 8, b"b8"),
                message("c", T0 + 3, b"c3"),
                message("c", T0 + 6, b"c6"),
                message("c", T0 + 9, b"c9"),
            ],
            &[A, B, C],
        );

        assert_eq!(
            payloads(&recording),
            vec![
                (A, T0 + 1, &b"a1"[..]),
                (B, T0 + 2, b"b2"),
                (C, T0 + 3, b"c3"),
                (A, T0 + 4, b"a4"),
                (B, T0 + 5, b"b5"),
                (C, T0 + 6, b"c6"),
                (A, T0 + 7, b"a7"),
                (B, T0 + 8, b"b8"),
                (C, T0 + 9, b"c9"),
            ]
        );
        let steps = without_ticks(&recording);
        assert_eq!(
            steps[..3],
            [
                Step::Connected {
                    connection: A,
                    at_ns: T0 + 1
                },
                Step::Connected {
                    connection: B,
                    at_ns: T0 + 1
                },
                Step::Connected {
                    connection: C,
                    at_ns: T0 + 1
                },
            ],
            "the opening connects are at the smallest stamp, in the document's order"
        );
        assert_eq!(
            steps[steps.len() - 3..],
            [A, B, C].map(|connection| Step::Disconnected {
                connection,
                at_ns: T0 + 9,
                reason: DisconnectReason::RemoteClose,
            }),
            "the closing ends are at the largest stamp, in the document's order"
        );
        assert_eq!(recording.payload_count(B), Some(3));
        assert_eq!(recording.window(), (T0 + 1, T0 + 9));
    }

    /// **Between equal stamps, the record earlier in the object goes first**,
    /// whatever order the document declares the connections in.
    #[test]
    fn a_tie_goes_to_the_earlier_record() {
        let recording = recording(
            &["a", "b"],
            vec![message("b", T0, b"b"), message("a", T0, b"a")],
            &[A, B],
        );
        assert_eq!(
            payloads(&recording),
            vec![(B, T0, &b"b"[..]), (A, T0, b"a")]
        );
    }

    /// **A connection whose stamps go backwards keeps its own order.**
    ///
    /// `a`'s head is 100 until it is taken, so `b`@95 goes first, then `a`'s
    /// two in their recorded order. A sort on stamp would put `a`@90 ahead of
    /// `a`@100, which `a`'s transport never did.
    #[test]
    fn a_stamp_that_goes_back_keeps_its_connection_order() {
        let recording = recording(
            &["a", "b"],
            vec![
                message("a", T0 + 100, b"a100"),
                message("a", T0 + 90, b"a90"),
                message("b", T0 + 95, b"b95"),
            ],
            &[A, B],
        );
        assert_eq!(
            payloads(&recording),
            vec![
                (B, T0 + 95, &b"b95"[..]),
                (A, T0 + 100, b"a100"),
                (A, T0 + 90, b"a90"),
            ]
        );
        assert_eq!(recording.window(), (T0 + 90, T0 + 100));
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

    /// **The grid starts at the first payload's stamp**, as the
    /// re-lowering's does: a `connected` record before it gets no ticks, however
    /// long before the first payload it was written.
    #[test]
    fn connection_steps_before_the_first_payload_get_no_ticks() {
        let first = T0 + 25 * TICK + 3;
        let recording = recording(
            &["a", "b"],
            vec![
                connected("b", T0),
                message("a", first, b"a"),
                message("b", first + TICK + 1, b"b"),
            ],
            &[A, B],
        );
        let steps: Vec<Step> = recording.steps().take(6).collect();
        assert_eq!(
            steps,
            vec![
                // `a` starts the window up, at the smallest stamp; `b`'s first
                // record is its `connected`.
                Step::Connected {
                    connection: A,
                    at_ns: T0
                },
                Step::Connected {
                    connection: B,
                    at_ns: T0
                },
                Step::Payload {
                    connection: A,
                    at_ns: first,
                    payload: 0
                },
                Step::Tick {
                    at_ns: first + TICK
                },
                Step::Payload {
                    connection: B,
                    at_ns: first + TICK + 1,
                    payload: 1
                },
                Step::Tick {
                    at_ns: first + 2 * TICK
                },
            ]
        );
    }

    /// **An object written in yield order with stamps that never decrease
    /// replays in record order.** The merge is a statement about objects that
    /// were not written that way, and changes nothing for those that were.
    #[test]
    fn a_yield_order_object_replays_in_record_order() {
        let records = vec![
            message("b", T0, b"0"),
            message("a", T0, b"1"),
            message("a", T0 + 2, b"2"),
            disconnected("b", T0 + 2, DisconnectReason::Timeout),
            message("a", T0 + 2, b"3"),
            connected("b", T0 + 5),
            message("b", T0 + 5, b"4"),
            message("a", T0 + 6, b"5"),
        ];
        let recording = recording(&["a", "b"], records, &[A, B]);
        let steps = without_ticks(&recording);
        // The two opening connects, then the records, then the two closes.
        assert_eq!(
            steps[2..steps.len() - 2],
            [
                Step::Payload {
                    connection: B,
                    at_ns: T0,
                    payload: 0
                },
                Step::Payload {
                    connection: A,
                    at_ns: T0,
                    payload: 1
                },
                Step::Payload {
                    connection: A,
                    at_ns: T0 + 2,
                    payload: 2
                },
                Step::Disconnected {
                    connection: B,
                    at_ns: T0 + 2,
                    reason: DisconnectReason::Timeout
                },
                Step::Payload {
                    connection: A,
                    at_ns: T0 + 2,
                    payload: 3
                },
                Step::Connected {
                    connection: B,
                    at_ns: T0 + 5
                },
                Step::Payload {
                    connection: B,
                    at_ns: T0 + 5,
                    payload: 4
                },
                Step::Payload {
                    connection: A,
                    at_ns: T0 + 6,
                    payload: 5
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
