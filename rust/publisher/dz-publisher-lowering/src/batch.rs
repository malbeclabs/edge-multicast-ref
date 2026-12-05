//! `0x13 BatchBoundary`, for either depth feed.

use dz_edge_core::BatchBoundary;

/// `EventSink::batch_boundary` with a stated ID, to `0x13 BatchBoundary`.
///
/// A free function rather than a method on either depth lowering, because
/// the boundary is channel-wide and goes on whichever depth feed a shard
/// carries, and it needs no state of either. It takes no instrument and
/// stamps no `Per-Instrument Seq`.
///
/// `Batch ID` is the low 32 bits of `batch_id`. The wire names that
/// truncation for a venue that batches by block number. This function does
/// not check that the ID rises, because it holds no state: the runtime keeps
/// each channel's last `Batch ID` and replaces a stated one that does not
/// rise before it gets here, rather than drop the batch's one atomicity mark.
///
/// An adapter that states `None` has its boundaries numbered by the runtime,
/// which owns that counter. This function is for the `Some` case.
#[must_use]
pub const fn lower_batch_boundary(batch_id: u64, batch_ts_ns: u64) -> BatchBoundary {
    BatchBoundary {
        // Truncated, not saturated: a saturated ID would repeat once the block
        // number passed 2^32, and the wire asks for the low bits.
        batch_id: batch_id as u32,
        batch_time_ns: batch_ts_ns,
    }
}
