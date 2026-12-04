//! The upstream object format: a venue's own upstream messages,
//! length-delimited, as the evidence a venue-side observation is derived from.
//!
//! `UPSTREAM-OBJECT-FORMAT.md` beside this crate states the layout, and
//! `tests/upstream_format.rs` holds this code to it. What arrives where a
//! venue's own bytes do has no link headers, no destination group, no port
//! role, no capture-handle drop count and no datagram boundaries to preserve.
//! What there is, per message, is the bytes exactly as they arrived, the
//! connection that delivered them, and a receive stamp, which is `Payload`'s
//! own field set, because that is what the adapter will be handed and a second
//! shape would be a second definition of it.
//!
//! # Why this is its own crate
//!
//! The layout used to live in `dz-recorder-archive`, beside the compression,
//! the object keys and the publication that the recorder needs. A publisher
//! replaying a recording needs only the layout, and linking the archive crate
//! for it would link `zstd`, a C build, and `pcap-file` into every venue's
//! binary. So the layout is here and depends on nothing but the receive-stamp
//! taxonomy and the error types. `dz-recorder-archive::upstream` re-exports
//! every item, so a path through it still compiles, and keeps
//! `publish`, `UpstreamManifest`, `PublishedUpstreamObject` and
//! `upstream_object_extension`, because those use its compression and its
//! object keys.
//!
//! # This is not the normalized-event record encoding, and that is the point
//!
//! `dz-recorder-relower` already reads a window of upstream payloads back
//! through `PayloadArchive`, and the offline comparison it performs has a
//! record encoding of its own for the **normalized events** either side of the
//! diff. That encoding is deliberately not reused here.
//!
//! It sits *downstream* of a venue's decode. An archive of normalized events is
//! an archive of what one build of one adapter made of the venue's bytes, so a
//! mapping defect found next month cannot be re-examined against it: the
//! evidence has already been through the thing under suspicion. Keeping raw
//! bytes is what makes a re-derivation with a corrected adapter possible, which
//! is the whole reason the offline re-lowering exists on the datagram side.
//!
//! # Nothing here is a capture
//!
//! A capture is a receive path over a socket that observes datagrams, counts
//! what the handle dropped and records link headers. A venue-side recording is
//! none of the three, so the word is not used for it anywhere in this crate.
#![forbid(unsafe_code)]

use std::io::{self, Read, Write};

use dz_adapter_core::DisconnectReason;
use dz_recorder_core::{RecvTsKind, SinkError};
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// The eight bytes at the front of every upstream object.
///
/// A magic and not a bare version number: the two archive shapes land in one
/// object store under one shipper, so a reader handed the wrong one has to say
/// so rather than read a pcapng section header block as a record length.
pub const UPSTREAM_MAGIC: [u8; 8] = *b"DZUPSTRM";

/// The layout this crate writes, and the newest one it reads.
///
/// Stated in the object rather than inferred from a file name, because a name
/// is a shipper's to change and the bytes are not.
///
/// Version 2 adds a record kind, so an object can state that a connection
/// opened or closed. A replay has to reproduce a connection that closes and
/// reopens mid-window, and version 1 could not say so. A silent gap is not
/// the same thing: a quiet connection and a closed one are different adapter
/// calls, and inferring one from the other is a guess in the evidence.
pub const UPSTREAM_FORMAT_VERSION: u16 = 2;

/// The oldest layout this crate still reads.
///
/// Every version from this one through [`UPSTREAM_FORMAT_VERSION`] is read.
/// A version 1 object holds messages only, and reads as every connection up
/// for the whole window. The recorder has written version 1 objects, and
/// those are the evidence for the windows they cover, so they stay readable.
pub const OLDEST_UPSTREAM_FORMAT_VERSION: u16 = 1;

/// The largest message the format admits, at 1 GiB: version 2's bound, and
/// the one every writer checks against.
///
/// A bound and not a convenience. The length prefix is read out of a file that
/// may be damaged, and an unbounded length is an allocation an attacker — or a
/// half-written segment — chooses. The reader grows its buffer as the body
/// arrives rather than to the stated length, so a damaged prefix over a short
/// body costs what the body holds.
///
/// **It is at least the most a transport hands over in one piece.** A
/// file-tail line is one payload, and `dz-ingress-filetail` accepts a
/// `max_line_bytes` up to its `MOST_MAX_LINE_BYTES`, 1 GiB. Below that, a
/// recorder would refuse a line the publisher it records delivered, and the
/// recording would have a hole where the live run had a payload. Neither crate
/// depends on the other, so each pins the number with a test that names the
/// other.
pub const MAX_UPSTREAM_MESSAGE_BYTES: u32 = 1 << 30;

/// The largest message a version 1 object admits, at 8 MiB.
///
/// Version 1's bound, kept on read: a version 1 writer refused anything
/// larger, so a version 1 record stating a larger length is damage and not a
/// message.
pub const MAX_UPSTREAM_MESSAGE_BYTES_V1: u32 = 8 << 20;

/// The largest message an object of format `version` admits.
///
/// [`MAX_UPSTREAM_MESSAGE_BYTES_V1`] for version 1, and
/// [`MAX_UPSTREAM_MESSAGE_BYTES`] for every later one.
#[must_use]
pub const fn max_upstream_message_bytes(version: u16) -> u32 {
    if version <= 1 {
        MAX_UPSTREAM_MESSAGE_BYTES_V1
    } else {
        MAX_UPSTREAM_MESSAGE_BYTES
    }
}

/// Whether an object of format `version` admits a message of `len` bytes. The
/// one length check, for the writer and the reader both.
const fn admits(version: u16, len: u32) -> bool {
    len <= max_upstream_message_bytes(version)
}

/// The most connections one object may declare.
///
/// A connection is declared at startup by the venue's own binary, so the set is
/// small and known before a byte is written. The cap is here for the same
/// reason the message cap is: the count is read out of a file that may be
/// damaged.
pub const MAX_UPSTREAM_CONNECTIONS: u16 = 256;

/// The extension an upstream object lands under, before compression.
///
/// Not `pcapng`, and that is checked by a test rather than left to a reader: an
/// object store holding both shapes has the name as its only cheap
/// discriminator, and a shipper that put one under the other's extension would
/// hand a pcapng reader bytes it cannot refuse gracefully.
pub const UPSTREAM_OBJECT_EXTENSION: &str = "dzus";

/// One upstream connection, as the object header declares it.
///
/// The receive-stamp kind is here rather than on every record because it is a
/// property of the connection and not of a message: a transport stamps every
/// payload the same way — the kernel does it or the transport does — which is
/// what `Payload` says in refusing to carry the distinction per payload.
/// Repeating it per record would be a third copy of that taxonomy and a place
/// for two of them to disagree inside one object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpstreamConnection {
    /// The venue's own label for the connection, as its binary declared it.
    ///
    /// **Unique within one object's header**, which
    /// [`UpstreamSegmentWriter::open`] refuses to break and
    /// [`UpstreamObjectReader::open`] refuses to read past: the name is the
    /// whole of a connection's identity here, so two entries sharing one make
    /// every record on the second attributable to the first.
    pub name: String,
    /// How this connection's receive stamps were obtained.
    pub recv_ts_kind: RecvTsKindLabel,
}

impl UpstreamConnection {
    /// A connection declared with the stamp kind its transport produces.
    #[must_use]
    pub fn new(name: impl Into<String>, recv_ts_kind: RecvTsKind) -> Self {
        Self {
            name: name.into(),
            recv_ts_kind: RecvTsKindLabel::of(recv_ts_kind),
        }
    }
}

/// [`RecvTsKind`] as the object encodes it and the manifest spells it, which is
/// `dz-recorder-core`'s own enumeration and never a second one.
///
/// A byte in the object header and a token in the manifest, both from
/// [`dz_recorder_core::RecvTsKindLabel`] — the same type the `recv_ts_kind`
/// column holds on the publisher side. Re-exported rather than restated: two
/// enumerations with one meaning is how an archive comes to hold a kernel stamp
/// under a name that means something else, and how a rename on one side leaves a
/// query across the two archives silently returning the rows of one of them.
pub use dz_recorder_core::RecvTsKindLabel;

/// An upstream object could not be read as one.
///
/// **Every variant names the object.** A derivation runs over objects a shipper
/// moved, so the one thing an operator needs from any of these is which object
/// to go and look at — and a reader that reported only *unexpected end of file*
/// would send somebody to read every object in the partition.
#[derive(Debug, Error)]
pub enum UpstreamFormatError {
    #[error("{object_key} does not begin with an upstream object header")]
    NotAnUpstreamObject { object_key: String },

    /// The header states a version outside the range this reader knows.
    ///
    /// `known` is the newest version this reader knows, so the message tells
    /// an operator whether the object is from a newer recorder (upgrade the
    /// reader) or is not one of these objects at all.
    #[error(
        "{object_key} states format version {version}, and this reader knows versions \
         {OLDEST_UPSTREAM_FORMAT_VERSION} to {known}"
    )]
    UnsupportedVersion {
        object_key: String,
        version: u16,
        known: u16,
    },

    /// The object ends in the middle of something.
    ///
    /// **A refusal and never a short read**, which is the whole reason this
    /// variant carries a count: a reader that stopped quietly at a half-written
    /// record would hand a derivation fewer messages than were written and
    /// nothing anywhere would say so. The rows that came out would describe a
    /// venue that went quiet at the moment the segment was cut.
    #[error(
        "{object_key} ends inside {what} after {messages_read} messages: \
         {wanted} bytes wanted, {got} present"
    )]
    Truncated {
        object_key: String,
        what: &'static str,
        messages_read: u64,
        wanted: u64,
        got: u64,
    },

    /// A message longer than the object's format version admits.
    ///
    /// `bound` is that version's: [`max_upstream_message_bytes`].
    #[error(
        "{object_key} declares a {len}-byte message after {messages_read} messages, \
         over its format version's {bound}-byte bound"
    )]
    MessageTooLarge {
        object_key: String,
        messages_read: u64,
        len: u32,
        bound: u32,
    },

    #[error(
        "{object_key} declares {count} connections, over the {MAX_UPSTREAM_CONNECTIONS} bound"
    )]
    TooManyConnections { object_key: String, count: u16 },

    #[error(
        "{object_key} attributes the record after {messages_read} messages to connection \
         {index}, and its header declares {declared}"
    )]
    UnknownConnection {
        object_key: String,
        messages_read: u64,
        index: u16,
        declared: usize,
    },

    /// A version 2 record states a kind this reader does not know.
    ///
    /// A refusal and not a skip: the kind decides how long the record is, so
    /// a reader that skipped an unknown one would read the next record header
    /// out of the middle of it.
    #[error(
        "{object_key} holds a record of kind {kind} after {messages_read} messages, \
         and this reader knows kinds 0 to 2; read it with a newer reader"
    )]
    UnknownRecordKind {
        object_key: String,
        messages_read: u64,
        kind: u8,
    },

    /// A `disconnected` record states a reason this reader does not know.
    ///
    /// The byte is a position in `DisconnectReason::ALL`. A reason added
    /// there is a new byte here, and a reader built before it refuses the
    /// record rather than telling an adapter a connection ended for some other
    /// reason.
    #[error(
        "{object_key} states disconnect reason {byte} after {messages_read} messages, \
         and this reader knows 0 to 3; read it with a newer reader"
    )]
    UnknownDisconnectReason {
        object_key: String,
        messages_read: u64,
        byte: u8,
    },

    #[error("{object_key} declares a receive-stamp kind this reader does not know: {byte}")]
    UnknownRecvTsKind { object_key: String, byte: u8 },

    #[error("{object_key} declares a connection name that is not UTF-8")]
    ConnectionNameNotUtf8 { object_key: String },

    /// Two header entries share a name.
    ///
    /// **A record indexed to either one is attributable to neither.** A
    /// derivation resolves a recorded connection back to the caller's declared
    /// set by name — `VenueObjectId::connection` is a name lookup, because a
    /// `ConnectionId` is a `&'static str` and a name read out of a file cannot
    /// become one — so two entries with one name make that lookup ambiguous and
    /// every record on the second entry is attributed to the first. The two
    /// entries may even declare different receive-stamp kinds, and then the
    /// `recv_ts_kind` a row is checked against is the wrong one.
    ///
    /// Both indices are named, because *the name is a duplicate* sends somebody
    /// to read the header to find out which two entries it is.
    #[error("{object_key} declares the connection name {name:?} at entries {first} and {second}")]
    DuplicateConnectionName {
        object_key: String,
        name: String,
        first: usize,
        second: usize,
    },

    #[error("reading {object_key}: {source}")]
    Io {
        object_key: String,
        #[source]
        source: io::Error,
    },
}

/// One record of an object, borrowed from the reader.
///
/// A version 1 object holds messages only. A version 2 object also states
/// when a connection came up and when it ended, so a replay can call
/// `on_connected` and `on_disconnected` where the live run did. A connection
/// record's stamp is the driver's wall clock when it saw the connect complete
/// or the connection end, the same clock a payload's receive stamp falls back
/// to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpstreamRecord<'a> {
    /// A message, exactly as it arrived.
    Message(UpstreamMessage<'a>),
    /// The connection came up.
    Connected {
        /// The connection, as the object's header names it.
        connection: &'a str,
        /// When the driver saw the connect complete.
        recv_ts_ns: u64,
    },
    /// The connection ended.
    Disconnected {
        /// The connection, as the object's header names it.
        connection: &'a str,
        /// When the driver saw the connection end.
        recv_ts_ns: u64,
        /// Why, as the driver told the adapter.
        reason: DisconnectReason,
    },
}

/// One archived upstream message, borrowed from the reader's own buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UpstreamMessage<'a> {
    /// The connection that delivered it, as the object's header names it.
    pub connection: &'a str,
    /// How this connection's receive stamps were obtained.
    pub recv_ts_kind: RecvTsKind,
    /// When the transport received it, on the host that was recording.
    pub recv_ts_ns: u64,
    /// The venue's bytes, verbatim. Nothing here normalises them: a message the
    /// adapter refuses is evidence, and repairing it destroys the evidence.
    pub bytes: &'a [u8],
}

/// The open segment: upstream messages, and the connection records around
/// them, appended in the order they happened.
///
/// Generic over the writer for the reason the pcapng segment writer is — the
/// tests write into a `Vec<u8>` and need neither a filesystem nor a privilege
/// to hold the format to its own layout.
#[derive(Debug)]
pub struct UpstreamSegmentWriter<W: Write> {
    inner: W,
    connections: Vec<UpstreamConnection>,
    bytes_written: u64,
    message_count: u64,
    start_ns: Option<u64>,
    end_ns: Option<u64>,
}

impl<W: Write> UpstreamSegmentWriter<W> {
    /// Opens a segment and writes the header, declaring the connections whose
    /// messages it may carry.
    ///
    /// The connections are declared up front because they already are: a
    /// `ConnectionId` is a `&'static str` precisely so that a transport's
    /// connections can be named at startup and pre-created as metric labels. A
    /// table in the header therefore costs nothing and spells each name once
    /// rather than once per message.
    ///
    /// **The names have to be distinct**, and this is where that is fixed. The
    /// name is the whole of a connection's identity in this format: a record
    /// carries an index into the table below, and everything above the reader
    /// resolves that index to a name and the name back to the caller's own
    /// `ConnectionId`. Two entries with one name therefore produce records
    /// nothing can attribute — the second entry's records are attributed to the
    /// first connection, and the two entries may declare different
    /// receive-stamp kinds while they do it. Refused here rather than in the
    /// reader alone, because the object that lands is the only copy of the
    /// window it holds and a header nobody can read it back through cannot be
    /// repaired afterwards.
    ///
    /// # Errors
    ///
    /// [`SinkError::Encode`] when more than [`MAX_UPSTREAM_CONNECTIONS`] are
    /// declared, two of them share a name, or a name is longer than a `u16` can
    /// state; [`SinkError::Io`] when the header cannot be written.
    pub fn open(mut inner: W, connections: &[UpstreamConnection]) -> Result<Self, SinkError> {
        let count = u16::try_from(connections.len()).map_err(|_| {
            SinkError::Encode(format!(
                "{} connections declared, over the {MAX_UPSTREAM_CONNECTIONS} bound",
                connections.len()
            ))
        })?;
        if count > MAX_UPSTREAM_CONNECTIONS {
            return Err(SinkError::Encode(format!(
                "{count} connections declared, over the {MAX_UPSTREAM_CONNECTIONS} bound"
            )));
        }
        if let Some((first, second)) = first_duplicate_name(connections) {
            return Err(SinkError::Encode(format!(
                "the connection name {:?} is declared at entries {first} and {second}",
                connections[second].name
            )));
        }

        let mut header = Vec::with_capacity(16 + connections.len() * 16);
        header.extend_from_slice(&UPSTREAM_MAGIC);
        header.extend_from_slice(&UPSTREAM_FORMAT_VERSION.to_le_bytes());
        header.extend_from_slice(&count.to_le_bytes());
        for connection in connections {
            let name_len = u16::try_from(connection.name.len()).map_err(|_| {
                SinkError::Encode(format!(
                    "the connection name {:?} is longer than a u16 can state",
                    connection.name
                ))
            })?;
            header.extend_from_slice(&name_len.to_le_bytes());
            header.push(connection.recv_ts_kind.as_byte());
            header.extend_from_slice(connection.name.as_bytes());
        }
        inner.write_all(&header).map_err(SinkError::Io)?;

        Ok(Self {
            inner,
            connections: connections.to_vec(),
            bytes_written: header.len() as u64,
            message_count: 0,
            start_ns: None,
            end_ns: None,
        })
    }

    /// Appends one message, exactly as it arrived.
    ///
    /// `connection` indexes the header's table. Order is receive order and this
    /// is where it is fixed: an adapter keeps a book, so an object replayed out
    /// of order re-derives a different book.
    ///
    /// # Errors
    ///
    /// [`SinkError::Encode`] when the connection is not one this segment
    /// declared, or the message is over [`MAX_UPSTREAM_MESSAGE_BYTES`];
    /// [`SinkError::Io`] when the record cannot be written.
    pub fn write_message(
        &mut self,
        connection: u16,
        recv_ts_ns: u64,
        bytes: &[u8],
    ) -> Result<(), SinkError> {
        if usize::from(connection) >= self.connections.len() {
            return Err(SinkError::Encode(format!(
                "connection {connection} is not one of the {} this segment declared",
                self.connections.len()
            )));
        }
        let len = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
        if !admits(UPSTREAM_FORMAT_VERSION, len) {
            return Err(SinkError::Encode(format!(
                "a {} byte message, over the {MAX_UPSTREAM_MESSAGE_BYTES} byte bound",
                bytes.len()
            )));
        }

        let mut header = [0u8; MESSAGE_HEADER_LEN];
        header[0] = KIND_MESSAGE;
        header[1..3].copy_from_slice(&connection.to_le_bytes());
        header[3..11].copy_from_slice(&recv_ts_ns.to_le_bytes());
        header[11..15].copy_from_slice(&len.to_le_bytes());
        self.inner.write_all(&header).map_err(SinkError::Io)?;
        self.inner.write_all(bytes).map_err(SinkError::Io)?;

        self.bytes_written += MESSAGE_HEADER_LEN as u64 + u64::from(len);
        self.message_count += 1;
        self.start_ns = Some(self.start_ns.map_or(recv_ts_ns, |at| at.min(recv_ts_ns)));
        self.end_ns = Some(self.end_ns.map_or(recv_ts_ns, |at| at.max(recv_ts_ns)));
        Ok(())
    }

    /// Appends a record saying connection `index` came up at `recv_ts_ns`.
    ///
    /// Not a message: [`message_count`](Self::message_count),
    /// [`start_ns`](Self::start_ns) and [`end_ns`](Self::end_ns) are
    /// unchanged, so a manifest's counts and window still describe messages.
    ///
    /// # Errors
    ///
    /// [`SinkError::Encode`] when the connection is not one this segment
    /// declared; [`SinkError::Io`] when the record cannot be written.
    pub fn write_connected(&mut self, index: u16, recv_ts_ns: u64) -> Result<(), SinkError> {
        self.write_connection_record(KIND_CONNECTED, index, recv_ts_ns, None)
    }

    /// Appends a record saying connection `index` ended at `recv_ts_ns`, for
    /// `reason`.
    ///
    /// Not a message, as [`write_connected`](Self::write_connected) says.
    ///
    /// # Errors
    ///
    /// [`SinkError::Encode`] when the connection is not one this segment
    /// declared; [`SinkError::Io`] when the record cannot be written.
    pub fn write_disconnected(
        &mut self,
        index: u16,
        recv_ts_ns: u64,
        reason: DisconnectReason,
    ) -> Result<(), SinkError> {
        self.write_connection_record(KIND_DISCONNECTED, index, recv_ts_ns, Some(reason))
    }

    fn write_connection_record(
        &mut self,
        kind: u8,
        index: u16,
        recv_ts_ns: u64,
        reason: Option<DisconnectReason>,
    ) -> Result<(), SinkError> {
        if usize::from(index) >= self.connections.len() {
            return Err(SinkError::Encode(format!(
                "connection {index} is not one of the {} this segment declared",
                self.connections.len()
            )));
        }
        let mut record = [0u8; CONNECTION_HEADER_LEN + 1];
        record[0] = kind;
        record[1..3].copy_from_slice(&index.to_le_bytes());
        record[3..11].copy_from_slice(&recv_ts_ns.to_le_bytes());
        let len = match reason {
            Some(reason) => {
                record[CONNECTION_HEADER_LEN] = reason_code(reason);
                CONNECTION_HEADER_LEN + 1
            }
            None => CONNECTION_HEADER_LEN,
        };
        self.inner
            .write_all(&record[..len])
            .map_err(SinkError::Io)?;
        self.bytes_written += len as u64;
        Ok(())
    }

    /// Bytes this segment has put on disk, which is what the rotation policy is
    /// asked about.
    #[must_use]
    pub const fn bytes_written(&self) -> u64 {
        self.bytes_written
    }

    /// Messages appended so far.
    #[must_use]
    pub const fn message_count(&self) -> u64 {
        self.message_count
    }

    /// The earliest receive stamp in the segment, or `None` while it holds
    /// nothing.
    ///
    /// `None` and never zero: zero is a stamp, and an empty segment does not
    /// have one. The pcapng side spends no `segment_seq` on an empty rotation
    /// for the same reason — a window nobody observed is not a window.
    #[must_use]
    pub const fn start_ns(&self) -> Option<u64> {
        self.start_ns
    }

    /// The latest receive stamp in the segment, or `None` while it holds
    /// nothing.
    #[must_use]
    pub const fn end_ns(&self) -> Option<u64> {
        self.end_ns
    }

    /// The connections this segment declared.
    #[must_use]
    pub fn connections(&self) -> &[UpstreamConnection] {
        &self.connections
    }

    /// Flushes and hands the writer back.
    ///
    /// # Errors
    ///
    /// [`SinkError::Io`] when the buffered bytes cannot be written. The partial
    /// object is the only copy of the window it holds, so a caller keeps it
    /// rather than removing it — which is what the pcapng side's own rotation
    /// does with a segment it could not close.
    pub fn finish(mut self) -> Result<W, SinkError> {
        self.inner.flush().map_err(SinkError::Io)?;
        Ok(self.inner)
    }
}

/// A version 1 record header: `connection` + `recv_ts_ns` + `len`.
const V1_RECORD_HEADER_LEN: usize = 2 + 8 + 4;

/// A version 2 message header: `kind` + `connection` + `recv_ts_ns` + `len`.
const MESSAGE_HEADER_LEN: usize = 1 + 2 + 8 + 4;

/// A version 2 connection record before its reason: `kind` + `connection` +
/// `recv_ts_ns`. A `disconnected` record adds one reason byte.
const CONNECTION_HEADER_LEN: usize = 1 + 2 + 8;

/// The record kinds of version 2.
const KIND_MESSAGE: u8 = 0;
const KIND_CONNECTED: u8 = 1;
const KIND_DISCONNECTED: u8 = 2;

/// The byte a reason is written as: its position in
/// [`DisconnectReason::ALL`].
///
/// The position and not a table of its own, so a reason added to the boundary
/// gets the next byte and no second list can disagree with the first.
fn reason_code(reason: DisconnectReason) -> u8 {
    let position = DisconnectReason::ALL
        .iter()
        .position(|candidate| *candidate == reason)
        .expect("every reason is in DisconnectReason::ALL");
    u8::try_from(position).expect("DisconnectReason::ALL has fewer than 256 entries")
}

/// What one record held, before the reader lends out its connection name and
/// bytes. Split from the borrowed [`UpstreamRecord`] so that
/// [`UpstreamObjectReader::next_message`] can skip connection records in a
/// loop without holding a borrow of the reader across iterations.
#[derive(Debug, Clone, Copy)]
enum Header {
    Message {
        index: usize,
        recv_ts_ns: u64,
    },
    Connected {
        index: usize,
        recv_ts_ns: u64,
    },
    Disconnected {
        index: usize,
        recv_ts_ns: u64,
        reason: DisconnectReason,
    },
}

/// The first pair of entries that share a name, as `(first, second)`.
///
/// One function for the writer's refusal and the reader's, so that the two
/// cannot come to disagree about what a duplicate is. Quadratic over a table
/// the format bounds at [`MAX_UPSTREAM_CONNECTIONS`], which is a set a venue's
/// own binary declares at startup — a hash map here would allocate to answer a
/// question about at most 256 short strings, once per object.
fn first_duplicate_name(connections: &[UpstreamConnection]) -> Option<(usize, usize)> {
    connections.iter().enumerate().find_map(|(second, entry)| {
        connections[..second]
            .iter()
            .position(|earlier| earlier.name == entry.name)
            .map(|first| (first, second))
    })
}

/// An upstream object read back, one message at a time.
///
/// Holds the object key so that every refusal can name it. The key rather than
/// a path: what a derivation is idempotent on is `(object key, sha256)`, so the
/// key is what an operator has in hand when a row looks wrong, and a local path
/// is a detail of whichever process fetched it.
#[derive(Debug)]
pub struct UpstreamObjectReader<R: Read> {
    inner: R,
    object_key: String,
    /// The version the object's **own header** stated, and not this build's
    /// constant.
    ///
    /// Kept because it is what the `format_version` column means: the column
    /// exists to expose a disagreement between the reader that derived a window
    /// and the object that window was written in, and a reader answering with
    /// its own constant would write the build's version on every row and the
    /// disagreement could never appear. This build reads versions 1 and 2, so
    /// the constant would now be the wrong answer for every version 1 object.
    /// It also decides whether a record starts with a kind byte.
    format_version: u16,
    connections: Vec<UpstreamConnection>,
    buffer: Vec<u8>,
    messages_read: u64,
    /// Set once a refusal has been returned, so that a caller that keeps asking
    /// is told the same thing rather than resuming mid-object.
    refused: bool,
}

impl<R: Read> UpstreamObjectReader<R> {
    /// Reads the header and prepares to read messages.
    ///
    /// # Errors
    ///
    /// [`UpstreamFormatError`], naming the object: the magic is not ours, the
    /// format version is one this build does not know, the header is truncated,
    /// or it declares more connections than the bound admits.
    pub fn open(object_key: impl Into<String>, mut inner: R) -> Result<Self, UpstreamFormatError> {
        let object_key = object_key.into();

        let mut fixed = [0u8; 12];
        read_exact(&mut inner, &mut fixed, &object_key, "the object header", 0)?;
        if fixed[..8] != UPSTREAM_MAGIC {
            return Err(UpstreamFormatError::NotAnUpstreamObject { object_key });
        }
        let version = u16::from_le_bytes([fixed[8], fixed[9]]);
        if !(OLDEST_UPSTREAM_FORMAT_VERSION..=UPSTREAM_FORMAT_VERSION).contains(&version) {
            return Err(UpstreamFormatError::UnsupportedVersion {
                object_key,
                version,
                known: UPSTREAM_FORMAT_VERSION,
            });
        }
        let count = u16::from_le_bytes([fixed[10], fixed[11]]);
        if count > MAX_UPSTREAM_CONNECTIONS {
            return Err(UpstreamFormatError::TooManyConnections { object_key, count });
        }

        let mut connections = Vec::with_capacity(usize::from(count));
        for _ in 0..count {
            let mut entry = [0u8; 3];
            read_exact(
                &mut inner,
                &mut entry,
                &object_key,
                "a connection declaration",
                0,
            )?;
            let name_len = usize::from(u16::from_le_bytes([entry[0], entry[1]]));
            let Some(recv_ts_kind) = RecvTsKindLabel::from_byte(entry[2]) else {
                return Err(UpstreamFormatError::UnknownRecvTsKind {
                    object_key,
                    byte: entry[2],
                });
            };
            let mut name = vec![0u8; name_len];
            read_exact(&mut inner, &mut name, &object_key, "a connection name", 0)?;
            let Ok(name) = String::from_utf8(name) else {
                return Err(UpstreamFormatError::ConnectionNameNotUtf8 { object_key });
            };
            connections.push(UpstreamConnection { name, recv_ts_kind });
        }
        // The invariant the writer above refuses to break, checked again on the
        // way in: a derivation runs over objects a shipper moved, and the build
        // that wrote one is not the build reading it. An index that resolves to
        // an ambiguous name is worse than a refusal, because the rows it
        // produces name a connection they did not arrive on.
        if let Some((first, second)) = first_duplicate_name(&connections) {
            return Err(UpstreamFormatError::DuplicateConnectionName {
                name: connections[second].name.clone(),
                object_key,
                first,
                second,
            });
        }

        Ok(Self {
            inner,
            object_key,
            format_version: version,
            connections,
            buffer: Vec::new(),
            messages_read: 0,
            refused: false,
        })
    }

    /// The format version the object's own header states.
    ///
    /// What a row's `format_version` is filled from, and the reason the value is
    /// kept rather than recomputed. See the field.
    #[must_use]
    pub const fn format_version(&self) -> u16 {
        self.format_version
    }

    /// The object key every refusal names.
    #[must_use]
    pub fn object_key(&self) -> &str {
        &self.object_key
    }

    /// The connections this object declares, in the order its records index
    /// them.
    #[must_use]
    pub fn connections(&self) -> &[UpstreamConnection] {
        &self.connections
    }

    /// Messages handed out so far.
    #[must_use]
    pub const fn messages_read(&self) -> u64 {
        self.messages_read
    }

    /// The next record, connection records included, or `Ok(None)` at a
    /// **clean** end of the object.
    ///
    /// Clean means the object ended exactly where a record ended. Anything else
    /// is [`UpstreamFormatError::Truncated`] and never `Ok(None)`: a silent stop
    /// at a half-written record turns a segment somebody cut into a venue that
    /// went quiet, and the rows either way are indistinguishable.
    ///
    /// A version 1 object yields messages only.
    ///
    /// # Errors
    ///
    /// [`UpstreamFormatError`], naming the object.
    pub fn next_record(&mut self) -> Result<Option<UpstreamRecord<'_>>, UpstreamFormatError> {
        Ok(self.advance()?.map(|header| self.lend(header)))
    }

    /// The next message, skipping connection records, or `Ok(None)` at a
    /// **clean** end of the object.
    ///
    /// A derivation that never calls `on_connected` reads a version 2 object
    /// through this exactly as it read version 1, which is what keeps the
    /// relower and the venue derivation working unchanged.
    ///
    /// # Errors
    ///
    /// [`UpstreamFormatError`], naming the object.
    pub fn next_message(&mut self) -> Result<Option<UpstreamMessage<'_>>, UpstreamFormatError> {
        loop {
            match self.advance()? {
                None => return Ok(None),
                Some(header @ Header::Message { .. }) => {
                    let UpstreamRecord::Message(message) = self.lend(header) else {
                        unreachable!("a message header lends a message");
                    };
                    return Ok(Some(message));
                }
                Some(Header::Connected { .. } | Header::Disconnected { .. }) => {}
            }
        }
    }

    /// The record `header` describes, borrowing the connection's name and the
    /// message bytes from the reader.
    fn lend(&self, header: Header) -> UpstreamRecord<'_> {
        match header {
            Header::Message { index, recv_ts_ns } => {
                let connection = &self.connections[index];
                UpstreamRecord::Message(UpstreamMessage {
                    connection: &connection.name,
                    recv_ts_kind: connection.recv_ts_kind.kind(),
                    recv_ts_ns,
                    bytes: &self.buffer,
                })
            }
            Header::Connected { index, recv_ts_ns } => UpstreamRecord::Connected {
                connection: &self.connections[index].name,
                recv_ts_ns,
            },
            Header::Disconnected {
                index,
                recv_ts_ns,
                reason,
            } => UpstreamRecord::Disconnected {
                connection: &self.connections[index].name,
                recv_ts_ns,
                reason,
            },
        }
    }

    /// Reads one record into the reader's buffer and says what it was.
    fn advance(&mut self) -> Result<Option<Header>, UpstreamFormatError> {
        if self.refused {
            return Err(UpstreamFormatError::Truncated {
                object_key: self.object_key.clone(),
                what: "a record this reader has already refused",
                messages_read: self.messages_read,
                wanted: 0,
                got: 0,
            });
        }
        let result = self.read_record();
        if result.is_err() {
            self.refused = true;
        }
        result
    }

    fn read_record(&mut self) -> Result<Option<Header>, UpstreamFormatError> {
        // A version 1 record has no kind byte and is always a message.
        let kind_len = usize::from(self.format_version >= 2);
        let mut header = [0u8; MESSAGE_HEADER_LEN];

        // The first byte decides between a clean end and a record. Read alone,
        // because a version 2 record's length depends on it.
        let first = read_some(&mut self.inner, &mut header[..1]).map_err(|cause| self.io(cause))?;
        if first == 0 {
            // The one place an end of file is an answer rather than a refusal:
            // no byte of a record had been read, so the object ended where the
            // previous record did.
            return Ok(None);
        }
        let kind = if kind_len == 1 {
            header[0]
        } else {
            KIND_MESSAGE
        };
        let (wanted, what) = match kind {
            KIND_MESSAGE if kind_len == 0 => (V1_RECORD_HEADER_LEN, "a record header"),
            KIND_MESSAGE => (MESSAGE_HEADER_LEN, "a record header"),
            KIND_CONNECTED => (CONNECTION_HEADER_LEN, "a connection record"),
            KIND_DISCONNECTED => (CONNECTION_HEADER_LEN + 1, "a connection record"),
            kind => {
                return Err(UpstreamFormatError::UnknownRecordKind {
                    object_key: self.object_key.clone(),
                    messages_read: self.messages_read,
                    kind,
                })
            }
        };
        let got = 1 + read_some(&mut self.inner, &mut header[1..wanted])
            .map_err(|cause| self.io(cause))?;
        if got < wanted {
            return Err(UpstreamFormatError::Truncated {
                object_key: self.object_key.clone(),
                what,
                messages_read: self.messages_read,
                wanted: wanted as u64,
                got: got as u64,
            });
        }

        let fields = &header[kind_len..wanted];
        let index = u16::from_le_bytes([fields[0], fields[1]]);
        let recv_ts_ns = u64::from_le_bytes(
            fields[2..10]
                .try_into()
                .expect("range width matches the target array"),
        );

        if kind == KIND_MESSAGE {
            let len = u32::from_le_bytes(
                fields[10..14]
                    .try_into()
                    .expect("range width matches the target array"),
            );
            if !admits(self.format_version, len) {
                return Err(UpstreamFormatError::MessageTooLarge {
                    object_key: self.object_key.clone(),
                    messages_read: self.messages_read,
                    len,
                    bound: max_upstream_message_bytes(self.format_version),
                });
            }
            let index = self.declared(index)?;
            // Grown as the body arrives, not sized to `len` up front: at a
            // 1 GiB bound, a damaged prefix over a short body would otherwise
            // allocate the gigabyte before the truncation is found.
            self.buffer.clear();
            let got = (&mut self.inner)
                .take(u64::from(len))
                .read_to_end(&mut self.buffer)
                .map_err(|cause| self.io(cause))?;
            if got < len as usize {
                return Err(UpstreamFormatError::Truncated {
                    object_key: self.object_key.clone(),
                    what: "a message body",
                    messages_read: self.messages_read,
                    wanted: u64::from(len),
                    got: got as u64,
                });
            }
            self.messages_read += 1;
            return Ok(Some(Header::Message { index, recv_ts_ns }));
        }

        let index = self.declared(index)?;
        if kind == KIND_CONNECTED {
            return Ok(Some(Header::Connected { index, recv_ts_ns }));
        }
        let byte = fields[10];
        let Some(reason) = DisconnectReason::ALL.get(usize::from(byte)).copied() else {
            return Err(UpstreamFormatError::UnknownDisconnectReason {
                object_key: self.object_key.clone(),
                messages_read: self.messages_read,
                byte,
            });
        };
        Ok(Some(Header::Disconnected {
            index,
            recv_ts_ns,
            reason,
        }))
    }

    /// `index` as a position in the header's table, or the refusal naming it.
    fn declared(&self, index: u16) -> Result<usize, UpstreamFormatError> {
        if usize::from(index) < self.connections.len() {
            Ok(usize::from(index))
        } else {
            Err(UpstreamFormatError::UnknownConnection {
                object_key: self.object_key.clone(),
                messages_read: self.messages_read,
                index,
                declared: self.connections.len(),
            })
        }
    }

    fn io(&self, cause: io::Error) -> UpstreamFormatError {
        UpstreamFormatError::Io {
            object_key: self.object_key.clone(),
            source: cause,
        }
    }
}

/// Fills `buf` or says how much was there, without treating a short read as an
/// end.
///
/// `Read::read` is allowed to return fewer bytes than asked for at any time —
/// over a pipe, over a decompressor, at a filesystem boundary — so a single
/// call is not a length check. Looping until either the buffer is full or the
/// reader is genuinely at its end is what makes the difference between a clean
/// end and a truncation observable at all.
fn read_some<R: Read>(reader: &mut R, buf: &mut [u8]) -> io::Result<usize> {
    let mut filled = 0;
    while filled < buf.len() {
        match reader.read(&mut buf[filled..]) {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(filled)
}

fn read_exact<R: Read>(
    reader: &mut R,
    buf: &mut [u8],
    object_key: &str,
    what: &'static str,
    messages_read: u64,
) -> Result<(), UpstreamFormatError> {
    let got = read_some(reader, buf).map_err(|cause| UpstreamFormatError::Io {
        object_key: object_key.to_owned(),
        source: cause,
    })?;
    if got < buf.len() {
        return Err(UpstreamFormatError::Truncated {
            object_key: object_key.to_owned(),
            what,
            messages_read,
            wanted: buf.len() as u64,
            got: got as u64,
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{admits, MAX_UPSTREAM_MESSAGE_BYTES, MAX_UPSTREAM_MESSAGE_BYTES_V1};

    /// **The length check, at each version's bound and one past it.** Tested
    /// on the check and not through a message, because a message at the
    /// version 2 bound is a gigabyte.
    #[test]
    fn each_version_admits_its_bound_and_refuses_one_byte_more() {
        assert!(admits(1, MAX_UPSTREAM_MESSAGE_BYTES_V1));
        assert!(!admits(1, MAX_UPSTREAM_MESSAGE_BYTES_V1 + 1));
        assert!(admits(2, MAX_UPSTREAM_MESSAGE_BYTES));
        assert!(!admits(2, MAX_UPSTREAM_MESSAGE_BYTES + 1));
    }

    /// **The bound is 1 GiB**, the most `max_line_bytes` a file-tail block may
    /// state (`dz_ingress_filetail::MOST_MAX_LINE_BYTES`). Pinned here and
    /// there, because neither crate depends on the other: lowering this one
    /// alone would let a recorder refuse a line its publisher delivered.
    #[test]
    fn the_bound_is_the_most_a_file_tail_line_may_be() {
        assert_eq!(MAX_UPSTREAM_MESSAGE_BYTES, 1 << 30);
        assert_eq!(MAX_UPSTREAM_MESSAGE_BYTES_V1, 8 << 20);
    }
}
