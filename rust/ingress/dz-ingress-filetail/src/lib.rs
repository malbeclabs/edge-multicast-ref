//! A file-tail transport, as an [`Input`](dz_ingress_core::Input).
//!
//! `ingress = "filetail"` resolves to this. One `[[source]]` block tails one
//! file series, the files one writer rotates through, and one line of those
//! files is one payload.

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
    FileTailInput, LIVENESS_INTERVAL, READ_CHUNK, RESCAN_INTERVAL, YIELD_AFTER_BYTES,
    YIELD_AFTER_LINES,
};
