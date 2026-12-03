//! The transport: one file series, read a line at a time.

use std::fs::File;
use std::io;
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use dz_adapter_core::{ConnectionId, DisconnectReason};
use dz_ingress_core::{
    BoxFuture, Clock, ConnectFailureReason, IngressError, Input, Received, UpstreamMessage,
};

use crate::buffer::{LineBuffer, Oversize};
use crate::config::{AtEnd, ConfigError, FileTailConfig, Start};
use crate::pattern::{FileKey, Found, PathPattern};
use crate::stats::FileTailStats;

/// The most one read takes: 256 KiB. The writer's newest data sits in the
/// page cache, so a read this size is a memory copy of tens of microseconds,
/// which is what lets it run on the loop instead of on a thread.
pub const READ_CHUNK: usize = 256 * 1024;

/// How often a connection with nothing to deliver returns
/// [`Received::Liveness`]: the files are still open and readable, which is
/// all a file-tail connection can prove.
pub const LIVENESS_INTERVAL: Duration = Duration::from_secs(1);

/// The wait at the end of a file where nothing reports a write: every Unix
/// for now.
const POLL_INTERVAL: Duration = Duration::from_millis(10);

/// A read slower than this is counted in `slow_reads`.
const SLOW_READ_NS: u64 = 1_000_000;

/// Where the series stands, kept across a reconnect.
///
/// The position of the series and not of the connection: a short fault
/// resumes here with nothing lost and nothing repeated.
#[derive(Debug, Clone)]
struct Position {
    path: PathBuf,
    key: FileKey,
    id: (u64, u64),
    /// The first byte not yet delivered as part of a whole line.
    cursor: u64,
    /// The cursor is inside a line the reader attached in the middle of, so
    /// a resume passes over the rest of it.
    skip: bool,
}

/// How the previous connection's ending says the next one must start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Restart {
    /// The file was truncated or replaced: byte 0 of what is there now.
    FromZero,
}

/// One open file of the series.
#[derive(Debug)]
struct OpenFile {
    file: File,
    path: PathBuf,
    key: FileKey,
    id: (u64, u64),
    /// The next byte to read.
    read_pos: u64,
    /// The last read returned nothing. Cleared on every wake, so a file is
    /// read again only once something may have changed.
    at_end: bool,
}

/// What one pass over the files found.
enum Step {
    /// A whole line is held in the current file's buffer.
    Line(std::ops::Range<usize>),
    /// A read brought bytes in, and they may complete a line.
    Read,
    /// Every file is at its end.
    AtEnd,
}

/// A file-tail [`Input`].
///
/// One instance is one connection, and tails one file series: the files one
/// writer rotates through, matched by one path pattern. Several series are
/// several `[[source]]` blocks and several of these, told apart by their
/// [`ConnectionId`]s.
///
/// # What a reconnect keeps
///
/// The cursor and its file's identity, and the restart flag a previous
/// ending left. Those are the series' position. The open file and what its
/// buffer holds are the connection's, and go in
/// [`shutdown`](Input::shutdown); the buffer keeps its allocation.
pub struct FileTailInput {
    connection: ConnectionId,
    pattern: PathPattern,
    start: Start,
    start_file: Option<PathBuf>,
    start_byte: Option<u64>,
    at_end: AtEnd,
    clock: Arc<dyn Clock>,
    stats: FileTailStats,

    position: Option<Position>,
    restart: Option<Restart>,
    /// `at_end = "stop"` read the series to its end.
    spent: bool,

    current: Option<OpenFile>,
    current_buf: LineBuffer,
    /// When the connection last returned anything, on
    /// [`Clock::steady_ns`]. Liveness falls due a second after.
    liveness_from_ns: u64,
}

impl FileTailInput {
    /// A transport for one file series. Opens nothing: the venue's
    /// constructor runs before the runtime exists, and every file is opened
    /// at connect.
    ///
    /// # Errors
    ///
    /// [`ConfigError`] for a table this transport cannot run. Checked here
    /// whether or not the caller ran [`FileTailConfig::check`] itself.
    pub fn new(
        connection: ConnectionId,
        config: &FileTailConfig,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, ConfigError> {
        let pattern = config.pattern()?;
        // At most 1 GiB, which `check` holds, so this fits a `usize` on every
        // target the workspace builds.
        let max_line = usize::try_from(config.max_line_bytes).unwrap_or(usize::MAX);
        Ok(Self {
            connection,
            pattern,
            start: config.start,
            start_file: config.start_file.as_ref().map(PathBuf::from),
            start_byte: config.start_byte,
            at_end: config.at_end,
            clock,
            stats: FileTailStats::default(),
            position: None,
            restart: None,
            spent: false,
            current: None,
            current_buf: LineBuffer::new(max_line),
            liveness_from_ns: 0,
        })
    }

    /// A handle on this connection's counters, for a collector to read at
    /// scrape time.
    #[must_use]
    pub fn stats(&self) -> FileTailStats {
        self.stats.clone()
    }

    /// Chooses where this connection starts, opens that file, and leaves the
    /// buffer ready for it.
    fn attach(&mut self) -> Result<(), IngressError> {
        let (file, offset, skip) = match (self.restart, self.position.clone()) {
            (Some(Restart::FromZero), Some(position)) => self.restart_from_zero(&position)?,
            (_, Some(position)) => self.resume(&position)?,
            (_, None) => self.first()?,
        };
        let (found, file) = file;
        self.current_buf.clear();
        if skip {
            self.current_buf.skip_to_next_line();
        }
        self.current = Some(OpenFile {
            file,
            path: found.path,
            key: found.key,
            id: found.id,
            read_pos: offset,
            at_end: false,
        });
        self.restart = None;
        self.save_position();
        Ok(())
    }

    /// The first connect: `start`.
    fn first(&self) -> Result<((Found, File), u64, bool), IngressError> {
        match self.start {
            Start::End => {
                let found = self.newest()?;
                let size = found.size;
                let opened = open(found)?;
                let skip = mid_line(&opened.1, size)?;
                Ok((opened, size, skip))
            }
            Start::Beginning => Ok((open(self.newest()?)?, 0, false)),
            Start::Offset => {
                let path = self.start_file.clone().unwrap_or_default();
                let byte = self.start_byte.unwrap_or_default();
                let key = self.pattern.key_of(&path).unwrap_or_default();
                let (found, file) = match open_path(&path, key) {
                    Ok(opened) => opened,
                    Err(error) => return Err(connect_error(&path, &error)),
                };
                if byte > found.size {
                    return Err(IngressError::connect(
                        ConnectFailureReason::Unresolved,
                        format!(
                            "start_byte {byte} is past the end of {} ({} bytes); the next \
                             attempt tries again",
                            path.display(),
                            found.size
                        ),
                    ));
                }
                let skip = mid_line(&file, byte)?;
                Ok(((found, file), byte, skip))
            }
        }
    }

    /// After a truncation or a replaced file: byte 0 of what is under the
    /// name now, or whatever a resume finds when nothing is.
    fn restart_from_zero(
        &self,
        position: &Position,
    ) -> Result<((Found, File), u64, bool), IngressError> {
        match open_path(&position.path, position.key) {
            Ok(opened) => Ok((opened, 0, false)),
            Err(_) => self.resume(position),
        }
    }

    /// The cursor, in the file it belongs to. A file that is no longer the
    /// one the cursor was in, or that is now shorter than the cursor, is read
    /// from byte 0.
    fn resume(&self, position: &Position) -> Result<((Found, File), u64, bool), IngressError> {
        match open_path(&position.path, position.key) {
            Ok((found, file)) => {
                if found.id == position.id && found.size >= position.cursor {
                    Ok(((found, file), position.cursor, position.skip))
                } else {
                    Ok(((found, file), 0, false))
                }
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => Err(IngressError::connect(
                ConnectFailureReason::Unresolved,
                format!(
                    "{} is gone and no newer file matches {} yet",
                    position.path.display(),
                    self.pattern.as_str()
                ),
            )),
            Err(error) => Err(connect_error(&position.path, &error)),
        }
    }

    /// The newest file of the series, or the connect failure that says there
    /// is none yet.
    fn newest(&self) -> Result<Found, IngressError> {
        match self.pattern.newest(&mut |_| {}) {
            Ok(Some(found)) => Ok(found),
            Ok(None) => Err(IngressError::connect(
                ConnectFailureReason::Unresolved,
                format!(
                    "no file under {} matches {} yet",
                    self.pattern.root().display(),
                    self.pattern.as_str()
                ),
            )),
            Err(error) => Err(connect_error(self.pattern.root(), &error)),
        }
    }

    /// Records where the current file's cursor stands.
    fn save_position(&mut self) {
        if let Some(current) = &self.current {
            let held = self.current_buf.partial_len() as u64;
            self.position = Some(Position {
                path: current.path.clone(),
                key: current.key,
                id: current.id,
                cursor: current.read_pos.saturating_sub(held),
                skip: self.current_buf.skipping(),
            });
        }
    }

    /// Ends this connection: the position is saved first, so the next
    /// connect starts from it.
    fn end(&mut self, detail: String) -> IngressError {
        self.save_position();
        IngressError::ended(DisconnectReason::RemoteClose, detail)
    }

    /// One pass over the current file: its next whole line, or one read.
    fn step(&mut self) -> Result<Step, IngressError> {
        match self.current_buf.next_line() {
            Ok(Some(line)) => return Ok(Step::Line(line)),
            Ok(None) => {}
            Err(Oversize) => return Err(self.end("oversize".to_string())),
        }
        let Some(current) = self.current.as_mut() else {
            return Err(IngressError::fatal(
                "the driver received on a file-tail connection that is not connected",
            ));
        };
        if current.at_end {
            return Ok(Step::AtEnd);
        }
        match read_into(&self.clock, &self.stats, current, &mut self.current_buf) {
            Ok(0) => {
                current.at_end = true;
                Ok(Step::AtEnd)
            }
            Ok(_) => Ok(Step::Read),
            Err(ReadFailed::Oversize) => Err(self.end("oversize".to_string())),
            Err(ReadFailed::Io(error)) => {
                let detail = format!("{}: {error}", current.path.display());
                Err(self.end(detail))
            }
        }
    }

    /// The checks at the end of the current file, by `fstat`: a file shorter
    /// than what was read was truncated, and a file with no links left was
    /// removed.
    fn check_current(&mut self) -> Result<(), IngressError> {
        let Some(current) = self.current.as_ref() else {
            return Ok(());
        };
        let metadata = match current.file.metadata() {
            Ok(metadata) => metadata,
            Err(error) => {
                let detail = format!("{}: {error}", current.path.display());
                return Err(self.end(detail));
            }
        };
        if metadata.len() < current.read_pos {
            let detail = format!(
                "{} was truncated to {} bytes below the {} already read; the next connect reads \
                 it from byte 0",
                current.path.display(),
                metadata.len(),
                current.read_pos
            );
            let error = self.end(detail);
            self.restart = Some(Restart::FromZero);
            return Err(error);
        }
        if metadata.nlink() == 0 {
            let detail = format!(
                "{} was removed and no newer file matches {}",
                current.path.display(),
                self.pattern.as_str()
            );
            return Err(self.end(detail));
        }
        Ok(())
    }

    /// The live edge with `at_end = "stop"`: the series is spent.
    fn stop(&mut self) -> IngressError {
        self.spent = true;
        self.stats.abandoned(self.current_buf.partial_len() as u64);
        let file = self
            .current
            .as_ref()
            .map(|current| current.path.display().to_string())
            .unwrap_or_default();
        self.end(format!("read to the end of {file}"))
    }

    /// Clears every file's end, after a wait in which something may have
    /// changed.
    fn woke(&mut self) {
        if let Some(current) = self.current.as_mut() {
            current.at_end = false;
        }
    }
}

/// Prints the connection, the pattern, the current file and the cursor: what
/// an operator asks first of a connection that has gone quiet.
impl core::fmt::Debug for FileTailInput {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("FileTailInput")
            .field("connection", &self.connection)
            .field("path", &self.pattern.as_str())
            .field(
                "current_file",
                &self.position.as_ref().map(|position| &position.path),
            )
            .field(
                "cursor",
                &self.position.as_ref().map(|position| position.cursor),
            )
            .finish_non_exhaustive()
    }
}

impl Input for FileTailInput {
    fn connection(&self) -> ConnectionId {
        self.connection
    }

    /// Opens the root, finds the file to start in and the byte to start at.
    ///
    /// Every step is a local system call, so `timeout` is not consulted.
    fn connect(&mut self, _timeout: Duration) -> BoxFuture<'_, Result<(), IngressError>> {
        Box::pin(async move {
            if self.spent {
                return Err(IngressError::fatal(
                    "the file series was read to its end; a stopped series does not reconnect",
                ));
            }
            let root = self.pattern.root().to_path_buf();
            if let Err(error) = std::fs::read_dir(&root) {
                return Err(connect_error(&root, &error));
            }
            self.attach()?;
            self.liveness_from_ns = self.clock.steady_ns();
            Ok(())
        })
    }

    /// Refused: nothing leaves a file-tail connection, so an adapter writing
    /// to one is a composition error, not something a reconnect fixes.
    fn send<'a>(
        &'a mut self,
        _message: UpstreamMessage<'a>,
    ) -> BoxFuture<'a, Result<(), IngressError>> {
        let connection = self.connection;
        Box::pin(async move {
            Err(IngressError::fatal(format!(
                "a file-tail connection carries nothing upstream; the adapter wrote to \
                 {connection}"
            )))
        })
    }

    /// The next whole line, at most one per call.
    fn recv<'a>(
        &'a mut self,
        budget: Option<Duration>,
    ) -> BoxFuture<'a, Result<Received<'a>, IngressError>> {
        Box::pin(async move {
            let clock = Arc::clone(&self.clock);
            let deadline_ns = budget.map(|budget| clock.steady_ns().saturating_add(nanos(budget)));
            loop {
                match self.step()? {
                    Step::Line(line) => {
                        self.stats.line();
                        self.liveness_from_ns = clock.steady_ns();
                        let ts_ns = self.current_buf.stamp();
                        return Ok(Received::Payload {
                            bytes: &self.current_buf.bytes()[line],
                            ts_ns,
                        });
                    }
                    Step::Read => continue,
                    Step::AtEnd => {}
                }
                self.check_current()?;
                if self.at_end == AtEnd::Stop {
                    return Err(self.stop());
                }

                let now = clock.steady_ns();
                if deadline_ns.is_some_and(|deadline| now >= deadline) {
                    return Ok(Received::Idle);
                }
                let liveness_ns = self
                    .liveness_from_ns
                    .saturating_add(nanos(LIVENESS_INTERVAL));
                if now >= liveness_ns {
                    self.liveness_from_ns = now;
                    return Ok(Received::Liveness);
                }
                let wake_ns = [
                    Some(liveness_ns),
                    deadline_ns,
                    Some(now + nanos(POLL_INTERVAL)),
                ]
                .into_iter()
                .flatten()
                .min()
                .unwrap_or(now);
                clock.sleep(Duration::from_nanos(wake_ns - now)).await;
                self.woke();
            }
        })
    }

    /// Closes the file. The position stays, for the next connect.
    fn shutdown(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            self.save_position();
            self.current = None;
            self.current_buf.clear();
        })
    }
}

/// Why a read brought nothing in.
enum ReadFailed {
    Oversize,
    Io(io::Error),
}

/// One read at the file's position into its buffer, stamped with the wall
/// clock read right after it returned.
fn read_into(
    clock: &Arc<dyn Clock>,
    stats: &FileTailStats,
    file: &mut OpenFile,
    buf: &mut LineBuffer,
) -> Result<usize, ReadFailed> {
    let space = buf
        .space_for_read(READ_CHUNK)
        .map_err(|Oversize| ReadFailed::Oversize)?;
    let before = clock.steady_ns();
    let n = file
        .file
        .read_at(space, file.read_pos)
        .map_err(ReadFailed::Io)?;
    let stamp = clock.wall_ns();
    if clock.steady_ns().saturating_sub(before) > SLOW_READ_NS {
        stats.slow_read();
    }
    buf.commit(n, stamp);
    file.read_pos += n as u64;
    stats.bytes_read(n as u64);
    Ok(n)
}

/// Opens a file the walk found.
fn open(found: Found) -> Result<(Found, File), IngressError> {
    match File::open(&found.path) {
        Ok(file) => Ok((found, file)),
        Err(error) => Err(connect_error(&found.path, &error)),
    }
}

/// Opens a file by name, reading its identity and size from the open
/// descriptor so the two cannot disagree.
fn open_path(path: &Path, key: FileKey) -> io::Result<(Found, File)> {
    let file = File::open(path)?;
    let metadata = file.metadata()?;
    Ok((
        Found {
            path: path.to_path_buf(),
            key,
            size: metadata.len(),
            id: (metadata.dev(), metadata.ino()),
        },
        file,
    ))
}

/// Whether `offset` is inside a line: byte `offset - 1` is not a `\n`. Then
/// the reader passes over the rest of that line before delivering any.
fn mid_line(file: &File, offset: u64) -> Result<bool, IngressError> {
    if offset == 0 {
        return Ok(false);
    }
    let mut byte = [0u8; 1];
    match file.read_at(&mut byte, offset - 1) {
        Ok(1) => Ok(byte[0] != b'\n'),
        Ok(_) => Ok(false),
        Err(error) => Err(IngressError::connect(
            ConnectFailureReason::Refused,
            format!("reading the byte before the start position: {error}"),
        )),
    }
}

/// A connect step that failed on `path`: a name that is not there yet is
/// retried as unresolved, a permission as unauthorized, anything else as
/// refused. The path and the errno go in the detail.
fn connect_error(path: &Path, error: &io::Error) -> IngressError {
    let reason = match error.kind() {
        io::ErrorKind::NotFound => ConnectFailureReason::Unresolved,
        io::ErrorKind::PermissionDenied => ConnectFailureReason::Unauthorized,
        _ => ConnectFailureReason::Refused,
    };
    IngressError::connect(reason, format!("{}: {error}", path.display()))
}

fn nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}
