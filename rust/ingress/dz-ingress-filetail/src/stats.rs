//! The transport's own counters, read at scrape time.
//!
//! The closed `dz_publisher_ingress_*` set is the cross-venue contract and has
//! no room for counts only this transport has. So the transport writes them
//! here, into atomics it never names Prometheus over, and
//! `dz_venue_composition::filetail::FileTailCollector` reads them when it is
//! scraped, as the `dz_ingress_filetail_*` families. That path exists today
//! through `Venue::collectors` and costs no break to any `Input`.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// A handle on one connection's counters. Cloning it shares them.
///
/// Relaxed atomics, because each value is read on its own: a scrape that
/// sees `lines` one read ahead of `bytes_read` is not an inconsistency
/// anyone acts on, and the transport writes them on its hot path.
#[derive(Debug, Clone, Default)]
pub struct FileTailStats(Arc<Counters>);

#[derive(Debug, Default)]
struct Counters {
    bytes_read: AtomicU64,
    lines: AtomicU64,
    rotations: AtomicU64,
    late_lines: AtomicU64,
    abandoned_bytes: AtomicU64,
    jumps: AtomicU64,
    skipped_bytes: AtomicU64,
    oversize_lines: AtomicU64,
    slow_reads: AtomicU64,
    lag_bytes: AtomicU64,
    lag_files: AtomicU64,
}

/// One reading of every counter, with the meaning each series documents.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FileTailCounts {
    /// Bytes read from files: delimiters, empty lines and bytes passed over
    /// included.
    pub bytes_read: u64,
    /// Whole lines delivered.
    pub lines: u64,
    /// Moves to the next file in key order.
    pub rotations: u64,
    /// Lines read from a file rotated away from, during its grace.
    pub late_lines: u64,
    /// Bytes left unread in a file closed at the end of its grace, at the end
    /// of a stopped series, or by a reconnect during a grace.
    pub abandoned_bytes: u64,
    /// Jumps to the live edge after a stall.
    pub jumps: u64,
    /// Bytes a jump passed over.
    pub skipped_bytes: u64,
    /// Lines dropped as longer than `max_line_bytes`.
    pub oversize_lines: u64,
    /// Reads that took longer than 1 ms: the page cache did not hold the
    /// newest data, which is the one assumption reading on the loop makes.
    pub slow_reads: u64,
    /// Bytes written and not yet read, as of the last rescan.
    pub lag_bytes: u64,
    /// Matching files newer than the one being read, as of the last rescan.
    pub lag_files: u64,
}

impl FileTailStats {
    /// Every counter, read now.
    #[must_use]
    pub fn read(&self) -> FileTailCounts {
        let c = &self.0;
        FileTailCounts {
            bytes_read: c.bytes_read.load(Ordering::Relaxed),
            lines: c.lines.load(Ordering::Relaxed),
            rotations: c.rotations.load(Ordering::Relaxed),
            late_lines: c.late_lines.load(Ordering::Relaxed),
            abandoned_bytes: c.abandoned_bytes.load(Ordering::Relaxed),
            jumps: c.jumps.load(Ordering::Relaxed),
            skipped_bytes: c.skipped_bytes.load(Ordering::Relaxed),
            oversize_lines: c.oversize_lines.load(Ordering::Relaxed),
            slow_reads: c.slow_reads.load(Ordering::Relaxed),
            lag_bytes: c.lag_bytes.load(Ordering::Relaxed),
            lag_files: c.lag_files.load(Ordering::Relaxed),
        }
    }

    pub(crate) fn bytes_read(&self, n: u64) {
        self.0.bytes_read.fetch_add(n, Ordering::Relaxed);
    }

    pub(crate) fn line(&self) {
        self.0.lines.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn rotation(&self) {
        self.0.rotations.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn late_line(&self) {
        self.0.late_lines.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn abandoned(&self, n: u64) {
        self.0.abandoned_bytes.fetch_add(n, Ordering::Relaxed);
    }

    pub(crate) fn jump(&self, skipped: u64) {
        self.0.jumps.fetch_add(1, Ordering::Relaxed);
        self.0.skipped_bytes.fetch_add(skipped, Ordering::Relaxed);
    }

    pub(crate) fn oversize_line(&self) {
        self.0.oversize_lines.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn slow_read(&self) {
        self.0.slow_reads.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn lag(&self, bytes: u64, files: u64) {
        self.0.lag_bytes.store(bytes, Ordering::Relaxed);
        self.0.lag_files.store(files, Ordering::Relaxed);
    }
}
