//! Framing a pulled order snapshot: begin, the resting orders, end.

use dz_adapter_core::{InstrumentRef, OrderSnapshotSink, RestingOrder};
use dz_edge_core::fixed_point::ScaleError;
use dz_edge_mbo::{SnapshotBegin, SnapshotEnd, SnapshotOrder};

use crate::error::LoweringError;
use crate::flags::{order_flags, order_side};
use crate::instrument::{Instrument, InstrumentTable};
use crate::order::OrderLowering;
use crate::scale::{price_for, qty_for};

/// One instrument's resting orders, captured: the begin and the end. The
/// orders are in the buffer the framer was opened on.
///
/// The orders are not in this value because the buffer is the caller's. A
/// deep book is thousands of orders, and a buffer the runtime keeps per
/// channel allocates only while that channel's deepest book grows. It also
/// lets the runtime hold a captured snapshot while it sends it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrderSnapshot {
    pub begin: SnapshotBegin,
    pub end: SnapshotEnd,
}

/// The [`OrderSnapshotSink`] an adapter writes its resting orders into, and
/// the framing around them.
///
/// The adapter owns the book and the runtime owns the cadence and the anchor,
/// as for the depth feed's [`SnapshotFramer`](crate::SnapshotFramer). This
/// type is where they meet.
///
/// # Why a refusal is recorded rather than returned
///
/// [`OrderSnapshotSink::order`] cannot fail: the adapter is inside its own
/// loop over its book and has nothing to do with one refusal. So the first
/// refusal is kept, later orders are not written, and [`finish`](Self::finish)
/// refuses the whole snapshot. A snapshot short one order while declaring a
/// count without it is a book that never existed, and a subscriber cannot
/// tell a refused order from a lost one.
///
/// # No duplicate `Order ID` check
///
/// Each resting order once is the adapter's contract, and checking it here
/// would cost a set per capture. The conformance suite judges it.
#[derive(Debug)]
pub struct OrderSnapshotFramer<'b> {
    /// The whole instrument rather than its two exponents, so a contract
    /// factor applies to the snapshot as it does to the deltas it anchors.
    instrument: Instrument,
    anchor_seq: u64,
    snapshot_id: u32,
    last_instrument_seq: u32,
    timestamp_ns: u64,
    /// Cleared at open, with its capacity kept.
    orders: &'b mut Vec<SnapshotOrder>,
    /// The first refusal, kept. The first rather than the last, because it is
    /// the one whose cause the operator can still reason about.
    refused: Option<LoweringError>,
}

impl OrderSnapshotSink for OrderSnapshotFramer<'_> {
    fn order(&mut self, order: RestingOrder<'_>) {
        if self.refused.is_some() {
            return;
        }

        let price_raw = match price_for(&self.instrument, order.px, "snapshot_price") {
            Ok(raw) => raw,
            Err(error) => {
                self.refused = Some(error);
                return;
            }
        };
        let qty_raw = match qty_for(&self.instrument, order.qty, "snapshot_qty") {
            Ok(raw) => raw,
            Err(error) => {
                self.refused = Some(error);
                return;
            }
        };

        self.orders.push(SnapshotOrder {
            snapshot_id: self.snapshot_id,
            order_id: order.order_id,
            side: order_side(order.side),
            order_flags: order_flags(order.flags),
            enter_timestamp_ns: order.enter_ts_ns,
            price_raw,
            qty_raw,
        });
    }
}

impl OrderSnapshotFramer<'_> {
    /// Close the snapshot.
    ///
    /// `Total Orders` is what was actually written, so a subscriber counting
    /// fewer than declared has lost one rather than been told a number the
    /// publisher invented. No orders is an instrument with an empty book, a
    /// begin and an end, and is not refused.
    ///
    /// # Errors
    ///
    /// [`LoweringError::Scale`] or [`LoweringError::InexactContract`] for the
    /// first order whose price (`snapshot_price`) or quantity (`snapshot_qty`)
    /// could not be stated exactly, and `total_orders` for a count past what
    /// the wire's `u32` holds. Nothing partial is returned, and the buffer is
    /// cleared so nothing partial can be sent from it.
    pub fn finish(self) -> Result<OrderSnapshot, LoweringError> {
        if let Some(error) = self.refused {
            self.orders.clear();
            return Err(error);
        }

        // Refused rather than saturated: a saturated count would declare a
        // number that does not match what follows, which is the one thing the
        // field exists to make detectable.
        let Ok(total_orders) = u32::try_from(self.orders.len()) else {
            self.orders.clear();
            return Err(LoweringError::Scale {
                field: "total_orders",
                source: ScaleError::Overflow,
            });
        };

        let instrument_id = self.instrument.instrument_id;
        Ok(OrderSnapshot {
            begin: SnapshotBegin {
                instrument_id,
                anchor_seq: self.anchor_seq,
                total_orders,
                snapshot_id: self.snapshot_id,
                last_instrument_seq: self.last_instrument_seq,
                timestamp_ns: self.timestamp_ns,
            },
            end: SnapshotEnd {
                instrument_id,
                anchor_seq: self.anchor_seq,
                snapshot_id: self.snapshot_id,
            },
        })
    }
}

impl OrderLowering {
    /// Open an order snapshot for one instrument, to hand to
    /// [`Adapter::snapshot_orders`](dz_adapter_core::Adapter::snapshot_orders).
    ///
    /// `anchor_seq` is the runtime's: the last mktdata datagram sent before
    /// the capture. `timestamp_ns` is its clock at capture. `orders` is the
    /// buffer the framer writes into. It is cleared here and keeps its
    /// capacity, so a capture allocates only when the book is deeper than any
    /// before it on that buffer.
    ///
    /// `Last Instrument Seq` is read from the series this lowering stamps, and
    /// the `Snapshot ID` is taken here. **The series is not reset by opening a
    /// snapshot**: a subscriber that missed this snapshot and then saw a delta
    /// numbered 1 could not tell it from a late duplicate. It is `0` when no
    /// order message has been sent for this instrument in the era.
    ///
    /// # Errors
    ///
    /// [`LoweringError::UnknownInstrument`] for a handle the table does not
    /// hold. Nothing is taken in that case: no `Snapshot ID` and no change to
    /// the buffer.
    pub fn open_snapshot<'b>(
        &mut self,
        instruments: &InstrumentTable,
        instrument: InstrumentRef,
        anchor_seq: u64,
        timestamp_ns: u64,
        orders: &'b mut Vec<SnapshotOrder>,
    ) -> Result<OrderSnapshotFramer<'b>, LoweringError> {
        let (inst, series_slot) = instruments.get_with_series(instrument)?;
        let last_instrument_seq = self.sequence().last(series_slot);
        let snapshot_id = self.take_snapshot_id();
        orders.clear();

        Ok(OrderSnapshotFramer {
            instrument: inst,
            anchor_seq,
            snapshot_id,
            last_instrument_seq,
            timestamp_ns,
            orders,
            refused: None,
        })
    }
}
