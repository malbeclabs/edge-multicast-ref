//! `0x14 InstrumentReset` and its reason codes, at the path this crate has
//! always named them by.
//!
//! The type and the constants live in `dz-edge-core`, because market-by-order
//! carries the same message byte for byte. This module re-exports them so an
//! import of `dz_edge_mbp::instrument_reset::InstrumentReset` written before
//! the move keeps compiling and names the same type as
//! `dz_edge_core::InstrumentReset`.

pub use dz_edge_core::instrument_reset::{
    InstrumentReset, RESET_OTHER, RESET_PUBLISHER_INCONSISTENCY, RESET_UNSPECIFIED,
    RESET_UPSTREAM_GAP, RESET_VENUE_RESYNC,
};
