//! The reset reason both depth feeds carry.
//!
//! `0x14 InstrumentReset` is byte-identical on market by price and market by
//! order, so the two lowerings that build it share this one mapping rather
//! than each holding a copy that could drift.

use dz_adapter_core::Desync;
use dz_edge_core::{RESET_UNSPECIFIED, RESET_UPSTREAM_GAP, RESET_VENUE_RESYNC};

/// The wire's reset reason for what a venue was able to say.
///
/// Exhaustive, so a fourth [`Desync`] fails to compile here rather than being
/// silently reported as unspecified. The two publisher-side values of the wire
/// table, an integrity failure and a venue-specific code, are absent because
/// no adapter can reach them: they are statements about the publisher, and a
/// runtime that makes one composes the message itself.
pub(crate) const fn reset_reason(reason: Desync) -> u8 {
    match reason {
        Desync::Unspecified => RESET_UNSPECIFIED,
        Desync::VenueResync => RESET_VENUE_RESYNC,
        Desync::UpstreamGap => RESET_UPSTREAM_GAP,
    }
}
