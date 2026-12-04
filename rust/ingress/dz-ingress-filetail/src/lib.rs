//! A file-tail transport, as an [`Input`](dz_ingress_core::Input).
//!
//! `ingress = "filetail"` resolves to this. A venue whose own node writes its
//! market data to local files declares one `[[source]]` block per **file
//! series**: the files one writer rotates through, matched by one path
//! pattern. Each block is one connection, and one line of its files is one
//! payload, without its `\n`. What a line means is the adapter's; which line
//! comes next is this crate's; what to do about an ending is
//! [`dz_ingress_core::Driver`]'s. See the design,
//! `docs/superpowers/specs/2026-12-03-runtime-model-for-a-file-writing-venue-design.md`,
//! Part 2.
//!
//! # The order an adapter sees
//!
//! Every line of every file from the attach point, files in key order, each
//! file in byte order. The key comes from the pattern's fields read as
//! numbers ([`PathPattern`]), never from names: an unpadded hour puts `10`
//! before `9` in name order. The next file is found by walking the series,
//! never predicted from the clock, so a test and a replay of copied files
//! behave as a live run does.
//!
//! The one exception is the **grace**. A writer can finish a line in the old
//! file after it opens the next one, so the old file is read until it has
//! been quiet for `rotation_grace`, and such a late line arrives after lines
//! of the new file that were read first. A writer that rotates again
//! within the grace leaves several old files in grace at once, each read
//! until it is quiet, up to [`MAX_FILES_IN_GRACE`]. Any other discontinuity
//! ends the connection: a jump past a backlog, a truncated or replaced file,
//! a line longer than `max_line_bytes`, one more file in grace than the cap,
//! a directory or file of the series the walk cannot read, two names for one
//! place in the series. `on_disconnected` is the only way to tell an adapter
//! applying deltas that its state may no longer match, and skipping silently
//! inside one connection would leave a book wrong with only a counter to say
//! so.
//!
//! # Reads on the loop, and the yield
//!
//! Reads run on whichever task polls the driver, as `pread` calls of at most
//! [`READ_CHUNK`]. The writer's newest data sits in the page cache, so a read
//! is a memory copy of tens of microseconds, and a read slower than a
//! millisecond is counted in `slow_reads`, which is how an operator sees that
//! assumption fail. A line is handed out borrowed from the read buffer, so
//! nothing per line allocates on either side of the boundary.
//!
//! A file with a backlog is always ready, and in the inline model the task it
//! runs on also runs every other connection and the tick. So the transport
//! yields after it reads [`YIELD_AFTER_BYTES`] or finds [`YIELD_AFTER_LINES`],
//! whichever comes first: a line count alone cannot bound the work, because
//! one line can be 64 MiB, and a byte count alone cannot either, because
//! 1 MiB of short lines is fifteen thousand `on_payload` calls. Bytes read
//! and not delivered, so a long line yields while it is assembled; lines
//! found and not delivered, so empty lines count.
//!
//! # Why no thread
//!
//! The ingress crates start no threads and take tokio without `rt`, so
//! `spawn_blocking` is not available here, and `tokio::fs` would be a hop to
//! that same blocking pool for every read. A helper thread with a message
//! queue would be the first thread in the family, a second buffer hand-off
//! and a join on shutdown, and its only gain is on a cold or remote
//! filesystem this transport does not support. The wake follows the same rule: inotify on
//! Linux through `AsyncFd`, not the `notify` crate, which starts a thread.
//!
//! # Vocabulary
//!
//! A **file series** and not a stream: the glossary keeps `stream` away from
//! our live traffic, and a word of our own keeps identifiers clear of it. The
//! **cursor** is the first byte of the current file not yet delivered as part
//! of a whole line. The **live edge** is the end of the newest file. The
//! venue's process is the **writer**.

#![forbid(unsafe_code)]

mod buffer;
pub mod config;
pub mod pattern;
pub mod stats;
pub mod tail;
mod wake;

pub use config::{AtEnd, ConfigError, FileTailConfig, JumpAfter, Start};
pub use pattern::{FileKey, Found, PartialKey, PathPattern};
pub use stats::{FileTailCounts, FileTailStats};
pub use tail::{
    FileTailInput, LIVENESS_INTERVAL, MAX_FILES_IN_GRACE, READ_CHUNK, RESCAN_INTERVAL,
    YIELD_AFTER_BYTES, YIELD_AFTER_LINES,
};
