//! A file-tail transport, as an [`Input`](dz_ingress_core::Input).
//!
//! `ingress = "filetail"` resolves to this. One `[[source]]` block tails one
//! file series, the files one writer rotates through, and one line of those
//! files is one payload.

#![forbid(unsafe_code)]

pub mod config;
pub mod pattern;

pub use config::{AtEnd, ConfigError, FileTailConfig, JumpAfter, Start};
pub use pattern::{FileKey, PartialKey, PathPattern};
