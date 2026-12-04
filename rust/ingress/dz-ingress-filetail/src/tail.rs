//! The transport: one file series, read a line at a time.

use std::collections::VecDeque;
use std::fs::File;
use std::io;
use std::ops::Range;
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use dz_adapter_core::{ConnectionId, DisconnectReason};
use dz_ingress_core::{
    BoxFuture, Clock, ConnectFailureReason, IngressError, Input, Received, UpstreamMessage,
};

use crate::buffer::{LineBuffer, Next, Oversize};
use crate::config::{AtEnd, ConfigError, FileTailConfig, Start};
use crate::pattern::{FileKey, Found, PathPattern};
use crate::stats::FileTailStats;
use crate::wake::Wake;

/// The most one read takes: 256 KiB. The writer's newest data sits in the
/// page cache, so a read this size is a memory copy of tens of microseconds,
/// which is what lets it run on the loop instead of on a thread.
pub const READ_CHUNK: usize = 256 * 1024;

/// How often a connection with nothing to deliver returns
/// [`Received::Liveness`]: the files are still open and readable, which is
/// all a file-tail connection can prove.
pub const LIVENESS_INTERVAL: Duration = Duration::from_secs(1);

/// How often the series is walked for a newer file when nothing reported
/// one. inotify reports a new file at once; this catches what it misses, at
/// the cost of up to a second.
pub const RESCAN_INTERVAL: Duration = Duration::from_secs(1);

/// Bytes one connection reads from its files before it yields once.
///
/// Reads run on whichever task polls the driver, and in the inline model that
/// task also runs every other connection and the tick. A file with a backlog
/// is always ready, so without a yield one connection would hold the task for
/// as long as its backlog lasts. A line count alone cannot bound the work,
/// because one line can be 64 MiB; a byte count alone cannot either, because
/// 1 MiB of 70-byte lines is 15,000 `on_payload` calls. So both.
///
/// Bytes read, not bytes delivered: assembling one 64 MiB line is 256 reads
/// that deliver nothing until the last, and the yield must come every 1 MiB
/// of them. The partial line stays in its buffer across the yield.
pub const YIELD_AFTER_BYTES: u64 = 1024 * 1024;

/// Lines one connection finds before it yields once, empty lines and the end
/// of a line passed over included: they deliver nothing, but finding each is
/// work, and 256 KiB of empty lines is 262,144 of them. See
/// [`YIELD_AFTER_BYTES`].
pub const YIELD_AFTER_LINES: u64 = 1024;

/// The most files rotated away from that are read at once, each through its
/// own grace.
///
/// A writer can rotate again before the old file's grace ends, and closing
/// the older file then would lose a line the writer finishes in it late. So
/// each file rotated away from keeps its own grace and its own buffer. The
/// cap bounds the open files and the buffers: a rotation that would put one
/// more file in grace ends the connection, and the adapter is told. Only a
/// file written within `rotation_grace` enters grace, so reading through
/// finished backlog files never fills it.
pub const MAX_FILES_IN_GRACE: usize = 4;

/// A read slower than this is counted in `slow_reads`.
const SLOW_READ_NS: u64 = 1_000_000;

/// How many times the newest file is walked to and opened, when the file
/// changes between the two, before a connect fails and the driver's backoff
/// takes over.
const OPEN_TRIES: usize = 3;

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
    /// A line was longer than `max_line_bytes`: the cursor, which is that
    /// line's start, then forward past its `\n`.
    SkipLine,
    /// The reader spent `jump_after` behind the live edge while connected,
    /// over one connection or several: the newest file, at its end. Only the
    /// stall check in [`recv`](Input::recv) sets it, so whether to jump is
    /// decided on connected time alone, and connect compares no times.
    Jump,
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
    /// read again only once something may have changed, and for a file in
    /// grace after every read of the current file that brings bytes in.
    at_end: bool,
}

impl OpenFile {
    /// The first byte not yet delivered, given what its buffer holds.
    fn cursor(&self, buf: &LineBuffer) -> u64 {
        self.read_pos.saturating_sub(buf.partial_len() as u64)
    }

    /// The bytes after the cursor, by `fstat`.
    fn unread(&self, buf: &LineBuffer) -> u64 {
        self.file.metadata().map_or(0, |metadata| {
            metadata.len().saturating_sub(self.cursor(buf))
        })
    }
}

/// A file the writer rotated away from, still read during its grace.
#[derive(Debug)]
struct Graced {
    file: OpenFile,
    /// Its own buffer, the one it had while current, so a partial line
    /// survives the switch and arrives whole if the writer finishes it.
    buf: LineBuffer,
    /// When it closes, on [`Clock::steady_ns`]. Every read that yields bytes
    /// moves it out by `rotation_grace`.
    deadline_ns: u64,
}

impl Graced {
    /// Its last read found nothing, and it has been quiet for its whole
    /// grace: whatever the writer adds to it now is never read. A file not
    /// yet read since the last wake, or since the current file last brought
    /// bytes in, is not quiet, because the bytes the writer added since may
    /// be the ones that keep it open.
    fn quiet(&self, now: u64) -> bool {
        self.file.at_end && now >= self.deadline_ns
    }
}

/// Which file a line came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Which {
    /// The file at this index of the files in grace.
    Graced(usize),
    Current,
}

/// What one pass over the files found.
enum Step {
    /// A whole line is held in that file's buffer.
    Line(Which, Range<usize>),
    /// A `\n` that ends no payload was consumed: an empty line, or the end
    /// of a line being passed over.
    Passed,
    /// A read brought bytes in, and they may complete a line.
    Read,
    /// A read of the current file brought bytes in and stopped short, at the
    /// file's end as it stood: the reader is within one read of the writer.
    ReadToEnd,
    /// Every open file is at its end.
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
/// The cursor and its file's identity, the restart flag a previous ending
/// left, and the time the reader has spent connected and behind the live
/// edge since it last stood there. Those are the series' position. Only
/// connected time counts toward a stall, so a backoff of any length resumes
/// at the cursor, and short connections that end while the reader is behind
/// add up to a jump. The open files, what their buffers hold, the files in
/// grace and the watches are the connection's, and go in
/// [`shutdown`](Input::shutdown). The buffers keep an allocation of up to
/// 1 MiB each; one grown for a longer line shrinks back to that, so one
/// long line does not pin memory for the life of the process.
pub struct FileTailInput {
    connection: ConnectionId,
    pattern: PathPattern,
    start: Start,
    start_file: Option<PathBuf>,
    start_byte: Option<u64>,
    at_end: AtEnd,
    rotation_grace_ns: u64,
    jump_after_ns: Option<u64>,
    max_line_bytes: u64,
    clock: Arc<dyn Clock>,
    stats: FileTailStats,

    position: Option<Position>,
    restart: Option<Restart>,
    /// Time spent connected and behind the live edge by the connections that
    /// ended since the reader last stood there, in nanoseconds. The series'
    /// position, kept across a reconnect: a reader whose connection ends
    /// every few seconds, on a repeated read error, a fifth file in grace or
    /// a truncated file in grace, would otherwise never reach `jump_after`
    /// and would replay stale lines for as long as the endings went on.
    /// Cleared only at the live edge and by a jump.
    behind_ns: u64,
    /// Where this connection's time behind the live edge starts, on
    /// [`Clock::steady_ns`]: the later of the connect and the last moment the
    /// reader stood at the live edge. `None` while disconnected. Every
    /// connect sets it, and every ending folds it into `behind_ns`, so time
    /// disconnected never counts: the driver's backoff, up to 30 s by
    /// default against a `jump_after` of 10 s, would otherwise turn an
    /// outage the cursor could resume from into a jump, and so would a quiet
    /// writer reconnecting after `idle_timeout`.
    behind_since_ns: Option<u64>,
    /// `at_end = "stop"` read the series to its end.
    spent: bool,

    current: Option<OpenFile>,
    current_buf: LineBuffer,
    /// The files rotated away from and still in their grace, oldest first.
    graced: VecDeque<Graced>,
    /// The buffers of graced files since closed, released, for the next
    /// rotation. A buffer is allocated the first time a rotation needs one
    /// and reused after, so a steady rotation allocates nothing.
    spare: Vec<LineBuffer>,
    /// `max_line_bytes`, for a buffer the spares cannot supply.
    max_line: usize,
    /// The newer files the last rescan found, in key order: the next one
    /// becomes current when the current file is read to its end.
    pending: VecDeque<Found>,
    wake: Option<Wake>,
    /// When the next rescan falls due if nothing makes one due sooner.
    next_rescan_ns: u64,
    /// When the connection last returned anything, on
    /// [`Clock::steady_ns`]. Liveness falls due a second after.
    liveness_from_ns: u64,
    /// Bytes read and lines found since the last yield.
    since_yield_bytes: u64,
    since_yield_lines: u64,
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
            rotation_grace_ns: nanos(config.rotation_grace),
            jump_after_ns: config.jump_after.duration().map(nanos),
            max_line_bytes: config.max_line_bytes,
            clock,
            stats: FileTailStats::default(),
            position: None,
            restart: None,
            behind_ns: 0,
            behind_since_ns: None,
            spent: false,
            current: None,
            current_buf: LineBuffer::new(max_line),
            graced: VecDeque::with_capacity(MAX_FILES_IN_GRACE),
            spare: Vec::with_capacity(MAX_FILES_IN_GRACE),
            max_line,
            pending: VecDeque::new(),
            wake: None,
            next_rescan_ns: 0,
            liveness_from_ns: 0,
            since_yield_bytes: 0,
            since_yield_lines: 0,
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
    ///
    /// In this order: a restart the previous ending flagged, a jump among
    /// them; `start` on the first connect; and otherwise the cursor. No time
    /// is compared here: a stall was decided while connected.
    fn attach(&mut self) -> Result<(), IngressError> {
        let (file, offset, skip) = match (self.restart, self.position.clone()) {
            (Some(Restart::FromZero), Some(position)) => self.restart_from_zero(&position)?,
            (Some(Restart::SkipLine), Some(position)) => self.resume(&position, true)?,
            (Some(Restart::Jump), Some(position)) => {
                let jumped = self.jump(&position)?;
                self.behind_ns = 0;
                jumped
            }
            (None, Some(position)) => self.resume(&position, false)?,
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
                let (found, file) = self.open_newest()?;
                let size = found.size;
                let skip = mid_line(&file, size)?;
                Ok(((found, file), size, skip))
            }
            Start::Beginning => Ok((self.open_newest()?, 0, false)),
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
            Err(_) => self.resume(position, false),
        }
    }

    /// The time spent connected and behind the live edge: what the ended
    /// connections carried, plus this connection's so far.
    fn behind(&self, now: u64) -> u64 {
        let this_connection = self
            .behind_since_ns
            .map_or(0, |since| now.saturating_sub(since));
        self.behind_ns.saturating_add(this_connection)
    }

    /// Whether the reader has spent `jump_after` connected and behind the
    /// live edge.
    fn stalled(&self, now: u64) -> bool {
        self.jump_after_ns
            .is_some_and(|jump_after| self.behind(now) >= jump_after)
    }

    /// The reader stands at the live edge: nothing is behind it, and this
    /// connection's time behind starts again from here.
    ///
    /// That is every open file read to its end with no newer file known, or
    /// the current file read to within one read of the writer: see
    /// [`read_to_end`](Self::read_to_end).
    fn at_live_edge(&mut self, now: u64) {
        self.behind_ns = 0;
        if let Some(since) = self.behind_since_ns.as_mut() {
            *since = now;
        }
    }

    /// A read of the current file came back short: it stopped at the file's
    /// end as it stood, so the reader is within one read of the writer.
    ///
    /// On a busy writer that is as close as a reader gets. The writer has
    /// added more by the time the next read runs, so a read that returns
    /// nothing may never come, and a reader keeping up would otherwise be
    /// counted behind until it jumped. It is the live edge when no newer file
    /// is known; the walk for one runs when its interval is due, as it does
    /// at the end of a file. Every file in grace was read to its end before
    /// the current file was read, so none of them holds more.
    ///
    /// A full read is not the live edge: the file may hold any amount more.
    fn read_to_end(&mut self, now: u64) -> Result<(), IngressError> {
        if self.pending.is_empty() && now >= self.next_rescan_ns {
            self.rescan(now)?;
        }
        if self.pending.is_empty() {
            self.at_live_edge(now);
        }
        Ok(())
    }

    /// The connection ends: its time behind the live edge joins what the
    /// series carries, and the time from here to the next connect, being
    /// disconnected, is not counted. Only the first call of a connection
    /// adds anything.
    fn stop_behind_clock(&mut self, now: u64) {
        if let Some(since) = self.behind_since_ns.take() {
            self.behind_ns = self.behind_ns.saturating_add(now.saturating_sub(since));
        }
    }

    /// The jump after a stall: the newest file, at its end, aligned as
    /// `start = "end"` aligns. Every byte between the cursor and the attach
    /// point is counted as skipped, and one line on stderr says so.
    fn jump(&self, position: &Position) -> Result<((Found, File), u64, bool), IngressError> {
        let (newest, file) = self.open_newest()?;
        let size = newest.size;
        let skipped = if newest.path == position.path && newest.id == position.id {
            size.saturating_sub(position.cursor)
        } else {
            let rest_of_old = open_path(&position.path, position.key)
                .ok()
                .filter(|(found, _)| found.id == position.id)
                .map_or(0, |(found, _)| found.size.saturating_sub(position.cursor));
            let between: u64 = self
                .pattern
                .newer_than(&position.key, &position.path, &mut |_| {})
                .unwrap_or_default()
                .iter()
                .filter(|found| found.key < newest.key)
                .map(|found| found.size)
                .sum();
            rest_of_old.saturating_add(between).saturating_add(size)
        };
        let skip = mid_line(&file, size)?;
        self.stats.jump(skipped);
        eprintln!(
            "dz-ingress-filetail: `{}` fell behind the writer and jumps from {} at byte {} to the \
             end of {}, skipping {skipped} bytes",
            self.connection,
            position.path.display(),
            position.cursor,
            newest.path.display()
        );
        Ok(((newest, file), size, skip))
    }

    /// The cursor, in the file it belongs to. A file that is no longer the
    /// one the cursor was in, or that is now shorter than the cursor, is read
    /// from byte 0. A file that has gone is followed by byte 0 of the next
    /// one, when there is a next one.
    ///
    /// `skip_line` passes over the line at the cursor: it was longer than
    /// `max_line_bytes`.
    fn resume(
        &self,
        position: &Position,
        skip_line: bool,
    ) -> Result<((Found, File), u64, bool), IngressError> {
        match open_path(&position.path, position.key) {
            Ok((found, file)) => {
                if found.id == position.id && found.size >= position.cursor {
                    Ok(((found, file), position.cursor, position.skip || skip_line))
                } else {
                    Ok(((found, file), 0, false))
                }
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                let newer = self
                    .pattern
                    .newer_than(&position.key, &position.path, &mut |_| {})
                    .map_err(|error| self.walk_failed(&error))?;
                let Some(next) = newer.into_iter().next() else {
                    return Err(IngressError::connect(
                        ConnectFailureReason::Unresolved,
                        format!(
                            "{} is gone and no newer file matches {} yet",
                            position.path.display(),
                            self.pattern.as_str()
                        ),
                    ));
                };
                eprintln!(
                    "dz-ingress-filetail: `{}`: {} is gone; continuing at byte 0 of {}",
                    self.connection,
                    position.path.display(),
                    next.path.display()
                );
                // Byte 0, so the walk's size is not used, and the identity is
                // the descriptor's.
                let opened = open_path(&next.path, next.key)
                    .map_err(|error| connect_error(&next.path, &error))?;
                Ok((opened, 0, false))
            }
            Err(error) => Err(connect_error(&position.path, &error)),
        }
    }

    /// The newest file of the series, opened, with the descriptor checked
    /// against what the walk saw (see [`open`]). When the file changed
    /// between the two, the walk runs again, up to [`OPEN_TRIES`] times.
    fn open_newest(&self) -> Result<(Found, File), IngressError> {
        for _ in 0..OPEN_TRIES {
            if let Some(opened) = open(self.newest()?)? {
                return Ok(opened);
            }
        }
        Err(IngressError::connect(
            ConnectFailureReason::Unresolved,
            format!(
                "the newest file matching {} changed between the walk and the open {OPEN_TRIES} \
                 times running; the next attempt tries again",
                self.pattern.as_str()
            ),
        ))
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
            Err(error) => Err(self.walk_failed(&error)),
        }
    }

    /// A walk that failed at connect, as a connect failure by the error's
    /// kind. The error already names the path.
    fn walk_failed(&self, error: &io::Error) -> IngressError {
        IngressError::connect(
            failure_reason(error),
            format!("walking {}: {error}", self.pattern.as_str()),
        )
    }

    /// Records where the current file's cursor stands.
    fn save_position(&mut self) {
        if let Some(current) = &self.current {
            self.position = Some(Position {
                path: current.path.clone(),
                key: current.key,
                id: current.id,
                cursor: current.cursor(&self.current_buf),
                skip: self.current_buf.skipping(),
            });
        }
    }

    /// Ends this connection: the position is saved first, so the next
    /// connect starts from it, and the time behind the live edge stops at
    /// the ending, not at the shutdown that follows.
    fn end(&mut self, detail: String) -> IngressError {
        self.save_position();
        self.stop_behind_clock(self.clock.steady_ns());
        IngressError::ended(DisconnectReason::RemoteClose, detail)
    }

    /// One pass: the next whole line of each file in grace, oldest first,
    /// then the current file's, then one read from the first file not at its
    /// end, in the same order.
    ///
    /// Graced files first, so a line the writer finished late in an old file
    /// arrives as soon as it is read and not behind every line of the new
    /// one.
    fn step(&mut self) -> Result<Step, IngressError> {
        for index in 0..self.graced.len() {
            match self.graced[index].buf.next_line() {
                Ok(Next::Line(line)) => return Ok(Step::Line(Which::Graced(index), line)),
                Ok(Next::Passed) => return Ok(Step::Passed),
                Ok(Next::Partial) => {}
                Err(Oversize) => return Err(self.oversize(Which::Graced(index))),
            }
        }
        match self.current_buf.next_line() {
            Ok(Next::Line(line)) => return Ok(Step::Line(Which::Current, line)),
            Ok(Next::Passed) => return Ok(Step::Passed),
            Ok(Next::Partial) => {}
            Err(Oversize) => return Err(self.oversize(Which::Current)),
        }
        self.close_quiet(self.clock.steady_ns());
        for index in 0..self.graced.len() {
            let graced = &mut self.graced[index];
            if graced.file.at_end {
                continue;
            }
            match read_into(&self.clock, &self.stats, &mut graced.file, &mut graced.buf) {
                // The end, unless the file is now shorter than what was read
                // from it: checked as the current file is checked, because
                // what a truncation took is lost here too.
                Ok((0, _)) => match graced.file.file.metadata() {
                    Ok(metadata) if metadata.len() < graced.file.read_pos => {
                        let detail = format!(
                            "{} was truncated during its grace to {} bytes below the {} already \
                             read; the next connect resumes at the cursor",
                            graced.file.path.display(),
                            metadata.len(),
                            graced.file.read_pos
                        );
                        return Err(self.end(detail));
                    }
                    Ok(_) => graced.file.at_end = true,
                    Err(error) => {
                        let detail = format!("{}: {error}", graced.file.path.display());
                        return Err(self.end(detail));
                    }
                },
                Ok((n, _)) => {
                    self.since_yield_bytes += n as u64;
                    graced.deadline_ns = self
                        .clock
                        .steady_ns()
                        .saturating_add(self.rotation_grace_ns);
                    return Ok(Step::Read);
                }
                Err(ReadFailed::Oversize) => return Err(self.oversize(Which::Graced(index))),
                Err(ReadFailed::Io(error)) => {
                    let detail = format!("{}: {error}", graced.file.path.display());
                    return Err(self.end(detail));
                }
            }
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
            Ok((0, _)) => {
                current.at_end = true;
                Ok(Step::AtEnd)
            }
            Ok((n, short)) => {
                self.since_yield_bytes += n as u64;
                // The files in grace are read again before the next read of
                // this one. A reader kept busy by the current file never
                // waits, so no wake would clear their ends, and a line the
                // writer finished late in one would be abandoned when its
                // grace ran out.
                for graced in &mut self.graced {
                    graced.file.at_end = false;
                }
                Ok(if short { Step::ReadToEnd } else { Step::Read })
            }
            Err(ReadFailed::Oversize) => Err(self.oversize(Which::Current)),
            Err(ReadFailed::Io(error)) => {
                let detail = format!("{}: {error}", current.path.display());
                Err(self.end(detail))
            }
        }
    }

    /// A line longer than `max_line_bytes`: never delivered truncated, so the
    /// connection ends, the adapter is told, and the next connect resumes
    /// after that line.
    ///
    /// In a graced file the line is abandoned with the rest of that file,
    /// and the next connect resumes at the current file's cursor: a graced
    /// file is the connection's, not the series' position.
    fn oversize(&mut self, which: Which) -> IngressError {
        self.stats.oversize_line();
        let (file, buf) = match which {
            Which::Graced(index) => match self.graced.get(index) {
                Some(graced) => (Some(&graced.file), &graced.buf),
                None => (None, &self.current_buf),
            },
            Which::Current => (self.current.as_ref(), &self.current_buf),
        };
        let (path, byte) = file.map_or((String::new(), 0), |file| {
            (file.path.display().to_string(), file.cursor(buf))
        });
        let detail = format!(
            "a line in {path} at byte {byte} is longer than max_line_bytes ({}); the next \
             connect resumes after it",
            self.max_line_bytes
        );
        let error = self.end(detail);
        // The bytes held are dropped and the buffer released, so a line that
        // grew it does not keep the growth. The read position moves back to
        // the line's start, so the cursor stays where `end` saved it and the
        // shutdown saves the same position again.
        match which {
            Which::Graced(index) => {
                if let Some(graced) = self.graced.get_mut(index) {
                    drop_held(&mut graced.file, &mut graced.buf);
                }
            }
            Which::Current => {
                if let Some(current) = self.current.as_mut() {
                    drop_held(current, &mut self.current_buf);
                }
                self.restart = Some(Restart::SkipLine);
            }
        }
        error
    }

    /// Walks the series for files newer than the current one, refreshes the
    /// lag gauges, and checks the current file is still the one under its
    /// name. A walk that fails ends the connection.
    fn rescan(&mut self, now: u64) -> Result<(), IngressError> {
        match self.walk_newer(now) {
            Ok(()) => Ok(()),
            Err(RescanFailed::Replaced(detail)) => {
                let error = self.end(detail);
                self.restart = Some(Restart::FromZero);
                Err(error)
            }
            // A walk that failed found nothing, and nothing is not the same
            // as no newer file: rotating past a directory it could not read
            // would skip every file in it, and `at_end = "stop"` would take
            // it for the end of the series. The next connect resumes at the
            // cursor.
            Err(RescanFailed::Walk(error)) => {
                let detail = format!("walking {}: {error}", self.pattern.as_str());
                Err(self.end(detail))
            }
        }
    }

    /// What [`rescan`](Self::rescan) does, with its failure returned as it
    /// is, for a caller to end a connection with or fail a connect with.
    fn walk_newer(&mut self, now: u64) -> Result<(), RescanFailed> {
        self.next_rescan_ns = now.saturating_add(nanos(RESCAN_INTERVAL));
        let Some(current) = self.current.as_ref() else {
            return Ok(());
        };
        if let Ok(metadata) = std::fs::metadata(&current.path) {
            if (metadata.dev(), metadata.ino()) != current.id {
                return Err(RescanFailed::Replaced(format!(
                    "{} was replaced by another file under the same name; the next connect reads \
                     it from byte 0",
                    current.path.display()
                )));
            }
        }
        let key = current.key;
        let path = current.path.clone();
        let wake = &mut self.wake;
        let found = self
            .pattern
            .newer_than(&key, &path, &mut |dir| {
                if let Some(wake) = wake.as_mut() {
                    wake.watch(dir);
                }
            })
            .map_err(RescanFailed::Walk)?;
        let mut lag = found.iter().map(|file| file.size).sum::<u64>();
        if let Some(current) = self.current.as_ref() {
            lag = lag.saturating_add(current.unread(&self.current_buf));
        }
        for graced in &self.graced {
            lag = lag.saturating_add(graced.file.unread(&graced.buf));
        }
        self.stats.lag(lag, found.len() as u64);
        self.pending = found.into();
        Ok(())
    }

    /// Moves to the next file found newer, when there is one: it becomes
    /// current at byte 0 and the old one joins the files in grace, with its
    /// buffer. Graced files quiet for their whole grace are closed first.
    ///
    /// The old file enters grace only if a writer may still be using it: its
    /// last write is within `rotation_grace` of the wall clock. A file
    /// written longer ago than that closes at once, as an expired grace
    /// would. Otherwise reading through a backlog of finished files would put
    /// each in grace in turn, since the reader gets through them faster than
    /// the grace, and the cap would end the connection every few files with
    /// nothing lost.
    ///
    /// # Errors
    ///
    /// `Ended` when [`MAX_FILES_IN_GRACE`] files are still in grace and the
    /// old file would join them: one more would be past the cap, and closing
    /// the oldest early could lose a line without the adapter being told. The
    /// next connect resumes at the cursor, with no file in grace.
    ///
    /// `Ended` too when the next file cannot be opened, whether it vanished
    /// since the walk listed it or a permission refuses it. Passing over it
    /// to the file after would lose its lines silently: once that file is
    /// current, the walk lists only files newer than it. The next connect
    /// resumes at the cursor and walks again.
    fn rotate(&mut self, now: u64) -> Result<bool, IngressError> {
        if let Some(next) = self.pending.pop_front() {
            let (found, file) = match open_path(&next.path, next.key) {
                Ok(opened) => opened,
                Err(error) => {
                    let detail = format!(
                        "{}: {error}; the next connect resumes at the cursor",
                        next.path.display()
                    );
                    return Err(self.end(detail));
                }
            };
            let wall_ns = self.clock.wall_ns();
            let enters_grace = self
                .current
                .as_ref()
                .is_some_and(|old| written_within(&old.file, wall_ns, self.rotation_grace_ns));
            self.close_quiet(now);
            if enters_grace && self.graced.len() >= MAX_FILES_IN_GRACE {
                let detail = format!(
                    "{} files were rotated away from within rotation_grace ({:?}), and at most \
                     {MAX_FILES_IN_GRACE} are read through their grace at once, so lines the \
                     writer adds late to the oldest may be lost; the next connect resumes at the \
                     cursor. A writer that rotates this often needs a shorter rotation_grace",
                    MAX_FILES_IN_GRACE + 1,
                    Duration::from_nanos(self.rotation_grace_ns)
                );
                return Err(self.end(detail));
            }
            let fresh = self
                .spare
                .pop()
                .unwrap_or_else(|| LineBuffer::new(self.max_line));
            let mut buf = std::mem::replace(&mut self.current_buf, fresh);
            let old = self.current.replace(OpenFile {
                file,
                path: found.path,
                key: found.key,
                id: found.id,
                read_pos: 0,
                at_end: false,
            });
            match old {
                Some(file) if enters_grace => self.graced.push_back(Graced {
                    file,
                    buf,
                    deadline_ns: now.saturating_add(self.rotation_grace_ns),
                }),
                old => {
                    if let Some(file) = old {
                        self.stats.abandoned(file.unread(&buf));
                    }
                    buf.release();
                    self.spare.push(buf);
                }
            }
            self.stats.rotation();
            self.save_position();
            return Ok(true);
        }
        Ok(false)
    }

    /// Closes the graced files quiet for their whole grace.
    fn close_quiet(&mut self, now: u64) {
        let mut index = 0;
        while index < self.graced.len() {
            if self.graced[index].quiet(now) {
                self.close_graced(index);
            } else {
                index += 1;
            }
        }
    }

    /// Closes every graced file, as a connection ends.
    fn close_all_graced(&mut self) {
        while !self.graced.is_empty() {
            self.close_graced(0);
        }
    }

    /// Closes one graced file: what it held unread is abandoned, and its
    /// buffer, released, goes back to the spares.
    fn close_graced(&mut self, index: usize) {
        if let Some(mut graced) = self.graced.remove(index) {
            self.stats.abandoned(graced.file.unread(&graced.buf));
            graced.buf.release();
            self.spare.push(graced.buf);
        }
    }

    /// Lets go of what is the connection's: the open files, what their
    /// buffers hold, the files in grace, the newer files found and the wake.
    /// The position and the restart flag stay, for the next connect.
    fn release(&mut self) {
        self.close_all_graced();
        self.current = None;
        self.current_buf.release();
        self.pending.clear();
        self.wake = None;
        self.since_yield_bytes = 0;
        self.since_yield_lines = 0;
    }

    /// The checks at the end of the current file, by `fstat`: a file shorter
    /// than what was read was truncated, and a file with no links left was
    /// removed. A removed file with a newer one beside it was rotated away
    /// from, which is not an ending: the rotation that follows moves on.
    ///
    /// Run before every rotation, not only at the live edge. A file
    /// truncated just as a newer one appears would otherwise be rotated
    /// away from unchecked, and the newer file's lines delivered across the
    /// bytes the truncation took.
    fn check_current(&mut self, now: u64) -> Result<(), IngressError> {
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
            // Read through the open descriptor to its end already; whether
            // that is a rotation depends on whether a newer file exists.
            if self.pending.is_empty() {
                self.rescan(now)?;
            }
            if !self.pending.is_empty() {
                return Ok(());
            }
            let detail = format!(
                "{} was removed and no newer file matches {}",
                self.current
                    .as_ref()
                    .map(|current| current.path.display().to_string())
                    .unwrap_or_default(),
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
        self.close_all_graced();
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
        for graced in &mut self.graced {
            graced.file.at_end = false;
        }
    }

    /// Whether a rescan is due: a directory event, the interval, every wake
    /// where nothing reports a write, and every end of a stopped series,
    /// which must not stop at the end of a file that has a newer one.
    fn rescan_due(&mut self, now: u64) -> bool {
        let reported = self.wake.as_mut().is_some_and(Wake::take_rescan_due);
        reported || now >= self.next_rescan_ns || Wake::polled() || self.at_end == AtEnd::Stop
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

    /// Opens the root, finds the file to start in and the byte to start at,
    /// and on Linux creates the inotify instance and its watches.
    ///
    /// Every step is a local system call, so `timeout` is not consulted.
    /// A failure is an [`IngressError::Connect`], by the error's kind, and
    /// lets go of whatever the attempt opened; only a spent series is fatal.
    ///
    /// # Panics
    ///
    /// On Linux, outside a tokio runtime with I/O enabled: the inotify
    /// descriptor registers with its reactor. Both of the publisher's input
    /// models run one.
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
            let wake = Wake::new().map_err(|error| {
                IngressError::connect(
                    ConnectFailureReason::Refused,
                    format!(
                        "no inotify instance for {} ({error}); check fs.inotify.max_user_instances \
                         and fs.inotify.max_user_watches",
                        self.pattern.as_str()
                    ),
                )
            })?;
            self.wake = Some(wake);
            let now = self.clock.steady_ns();
            if let Err(error) = self.attach() {
                self.release();
                return Err(error);
            }
            // Not through `rescan`, whose failures end a connection: none is
            // established yet. The driver counts and logs only a connect
            // failure, and retries anything else without a word, so a
            // persistent fault here, such as two names for one place ahead
            // of a resumed cursor, which only this walk sees, would retry at
            // the backoff ceiling with nothing to say why.
            if let Err(failed) = self.walk_newer(now) {
                let error = match failed {
                    RescanFailed::Replaced(detail) => {
                        IngressError::connect(ConnectFailureReason::Refused, detail)
                    }
                    RescanFailed::Walk(error) => self.walk_failed(&error),
                };
                self.release();
                return Err(error);
            }
            self.behind_since_ns = Some(now);
            self.liveness_from_ns = now;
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
                // Before every step, and a step is one line or one read: so a
                // long line yields between its reads, and a run of empty lines
                // between the lines.
                if self.since_yield_bytes >= YIELD_AFTER_BYTES
                    || self.since_yield_lines >= YIELD_AFTER_LINES
                {
                    // The driver sees a `Pending` first poll and calls
                    // `drained()`, which sends what is packed: a packed
                    // datagram should not wait behind the other drivers and
                    // the tick either.
                    self.since_yield_bytes = 0;
                    self.since_yield_lines = 0;
                    YieldToTask(0).await;
                }
                let now = clock.steady_ns();
                if self.stalled(now) {
                    let behind = self.behind(now) / 1_000_000_000;
                    let error = self.end(format!(
                        "spent {behind} s connected and behind the writer; the next connect \
                         jumps to the newest file"
                    ));
                    self.restart = Some(Restart::Jump);
                    return Err(error);
                }
                match self.step()? {
                    Step::Line(which, line) => {
                        self.stats.line();
                        self.liveness_from_ns = clock.steady_ns();
                        let buf = match which {
                            Which::Graced(index) => {
                                self.stats.late_line();
                                &self.graced[index].buf
                            }
                            Which::Current => &self.current_buf,
                        };
                        self.since_yield_lines += 1;
                        return Ok(Received::Payload {
                            bytes: &buf.bytes()[line],
                            ts_ns: buf.stamp(),
                        });
                    }
                    Step::Passed => {
                        self.since_yield_lines += 1;
                        continue;
                    }
                    Step::Read => continue,
                    Step::ReadToEnd => {
                        self.read_to_end(clock.steady_ns())?;
                        continue;
                    }
                    Step::AtEnd => {}
                }

                let now = clock.steady_ns();
                if self.pending.is_empty() && self.rescan_due(now) {
                    self.rescan(now)?;
                }
                self.check_current(now)?;
                if self.rotate(now)? {
                    continue;
                }
                // The live edge: no newer file known, and every open file read
                // to its end.
                self.at_live_edge(now);
                if self.at_end == AtEnd::Stop {
                    return Err(self.stop());
                }
                self.close_quiet(now);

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
                let wake_ns = [Some(liveness_ns), deadline_ns, Some(self.next_rescan_ns)]
                    .into_iter()
                    .flatten()
                    .chain(self.graced.iter().map(|graced| graced.deadline_ns))
                    .min()
                    .unwrap_or(now);
                let wait = Duration::from_nanos(wake_ns.saturating_sub(now));
                match self.wake.as_mut() {
                    Some(wake) => wake.wait(clock.as_ref(), wait).await,
                    None => clock.sleep(wait).await,
                }
                // The wait began at the live edge and found nothing newer
                // before it ended, so the reader stood there throughout.
                self.at_live_edge(clock.steady_ns());
                self.woke();
            }
        })
    }

    /// Closes the files and the watches. The position stays, for the next
    /// connect; what the files in grace held unread is abandoned.
    ///
    /// The driver shuts down after every ending, so this is where the time
    /// behind the live edge stops for the endings recv does not return
    /// itself: the driver's idle guard, a fatal error, an adapter that
    /// refused the connection.
    fn shutdown(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            self.save_position();
            self.stop_behind_clock(self.clock.steady_ns());
            self.release();
        })
    }
}

/// `Pending` on its first two polls, each time having woken its own waker,
/// then ready: the task goes round once and every other future on it is
/// polled.
///
/// **Twice, because once never reaches the task.** `Driver::pump` polls a
/// receive once to learn whether the input drained, calls `drained()` on a
/// `Pending`, and then awaits the same future in the same turn. A future that
/// pends once is ready again by then, so the driver would go straight on and
/// the yield would be spent on the probe. The second `Pending` is the one the
/// task sees.
struct YieldToTask(u8);

impl std::future::Future for YieldToTask {
    type Output = ();

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<()> {
        if self.0 >= 2 {
            return std::task::Poll::Ready(());
        }
        self.0 += 1;
        cx.waker().wake_by_ref();
        std::task::Poll::Pending
    }
}

/// Why a walk for newer files found the connection cannot go on.
enum RescanFailed {
    /// The current file is no longer the one under its name.
    Replaced(String),
    /// The walk could not read the series.
    Walk(io::Error),
}

/// Why a read brought nothing in.
enum ReadFailed {
    Oversize,
    Io(io::Error),
}

/// One read at the file's position into its buffer, stamped with the wall
/// clock read right after it returned: the bytes read, and whether the read
/// came back short. A read of a regular file comes back short only at the
/// file's end, so a short read reached the end as it stood when it ran.
fn read_into(
    clock: &Arc<dyn Clock>,
    stats: &FileTailStats,
    file: &mut OpenFile,
    buf: &mut LineBuffer,
) -> Result<(usize, bool), ReadFailed> {
    let space = buf
        .space_for_read(READ_CHUNK)
        .map_err(|Oversize| ReadFailed::Oversize)?;
    let room = space.len();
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
    Ok((n, n < room))
}

/// Drops what `buf` holds for `file` and releases it, with the read position
/// moved back to the cursor so the cursor does not move.
fn drop_held(file: &mut OpenFile, buf: &mut LineBuffer) {
    file.read_pos = file.cursor(buf);
    buf.release();
}

/// Whether `file` was last written within `grace_ns` of `wall_ns`, by its
/// mtime. A file whose mtime cannot be read is taken as written: keeping it
/// in grace costs a descriptor, closing it could lose a line.
fn written_within(file: &File, wall_ns: u64, grace_ns: u64) -> bool {
    file.metadata().map_or(true, |metadata| {
        let mtime_ns =
            i128::from(metadata.mtime()) * 1_000_000_000 + i128::from(metadata.mtime_nsec());
        mtime_ns + i128::from(grace_ns) >= i128::from(wall_ns)
    })
}

/// Opens a file the walk found, and checks the descriptor is that file: the
/// same `(device, inode)`, and at least the size the walk read. A file that
/// grew is the same file, and keeps the walk's size.
///
/// `None` when it is not, or when it is gone: the name was replaced, or the
/// file truncated or removed, between the walk and the open. The walk's size
/// and identity then describe another file. `start = "end"` and a jump would
/// attach at that file's size, and the first rescan would take the
/// descriptor for a replaced file, so the caller walks again.
fn open(found: Found) -> Result<Option<(Found, File)>, IngressError> {
    let file = match File::open(&found.path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(connect_error(&found.path, &error)),
    };
    let metadata = file
        .metadata()
        .map_err(|error| connect_error(&found.path, &error))?;
    let same = (metadata.dev(), metadata.ino()) == found.id && metadata.len() >= found.size;
    Ok(same.then_some((found, file)))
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
    IngressError::connect(
        failure_reason(error),
        format!("{}: {error}", path.display()),
    )
}

/// A name that is not there yet is unresolved, a permission unauthorized,
/// anything else refused.
fn failure_reason(error: &io::Error) -> ConnectFailureReason {
    match error.kind() {
        io::ErrorKind::NotFound => ConnectFailureReason::Unresolved,
        io::ErrorKind::PermissionDenied => ConnectFailureReason::Unauthorized,
        _ => ConnectFailureReason::Refused,
    }
}

fn nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use super::*;

    /// The one file of a series in a temporary directory, as the walk sees
    /// it after `bytes` were written.
    fn walked(bytes: &[u8]) -> (tempfile::TempDir, PathBuf, Found) {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let path = dir.path().join("9");
        std::fs::write(&path, bytes).expect("written");
        let pattern =
            PathPattern::parse(&format!("{}/{{H}}", dir.path().display())).expect("parses");
        let found = pattern
            .newest(&mut |_| {})
            .expect("walks")
            .expect("finds the file");
        (dir, path, found)
    }

    #[test]
    fn a_file_replaced_between_the_walk_and_the_open_is_walked_again() {
        // Paired with the walk's identity and size, the descriptor would be
        // read from the old file's size, and the first rescan would take it
        // for a replaced file.
        let (dir, path, found) = walked(b"old old old\n");
        let replacement = dir.path().join("replacement");
        std::fs::write(&replacement, b"new\n").expect("written");
        std::fs::rename(&replacement, &path).expect("renamed over");
        assert!(open(found).expect("opens").is_none());
    }

    #[test]
    fn a_file_truncated_between_the_walk_and_the_open_is_walked_again() {
        let (_dir, path, found) = walked(b"a\nb\n");
        File::options()
            .write(true)
            .open(&path)
            .expect("opens")
            .set_len(1)
            .expect("truncates");
        assert!(open(found).expect("opens").is_none());
    }

    #[test]
    fn a_file_removed_between_the_walk_and_the_open_is_walked_again() {
        let (_dir, path, found) = walked(b"a\n");
        std::fs::remove_file(&path).expect("removed");
        assert!(open(found).expect("not an error").is_none());
    }

    #[test]
    fn a_file_that_grew_between_the_walk_and_the_open_keeps_the_walks_size() {
        // The writer appends to the newest file all the time; that is the
        // file the walk saw, and `start = "end"` attaches where it saw the
        // end.
        let (_dir, path, found) = walked(b"a\n");
        std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .expect("opens")
            .write_all(b"b\n")
            .expect("appends");
        let (opened, file) = open(found.clone()).expect("opens").expect("the same file");
        assert_eq!(opened, found);
        assert_eq!(file.metadata().expect("fstat").len(), 4);
    }
}
