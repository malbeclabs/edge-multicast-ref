//! Market by order: a normalized order add, cancel or execution, lowered
//! onto `0x10`, `0x11` and `0x12`.

use dz_adapter_core::{
    Aggressor, CancelReason, ExecFlags, InstrumentRef, OrderFlags, Scalar, Side,
};
use dz_edge_mbo::{OrderAdd, OrderCancel, OrderExecute};

use crate::error::LoweringError;
use crate::flags::{cancel_reason, exec_flags, order_aggressor, order_flags, order_side};
use crate::instrument::InstrumentTable;
use crate::scale::{price_for, qty_for};
use crate::seq::PerInstrumentSeq;

/// The market-by-order feed's lowering, and the sequence it stamps.
///
/// A type of its own rather than more methods on
/// [`DepthLowering`](crate::DepthLowering), because the counter is the state
/// and the two feeds must not share one. A shard that published both depth
/// feeds would stamp both from one counter, and every number one feed took
/// would be a gap on the other. The runtime refuses that shard at load today,
/// and this lowering does not depend on it.
///
/// The instrument table arrives per call rather than being held, for the
/// reason [`DepthLowering`](crate::DepthLowering) gives: rebuilding the
/// lowering to release a borrow would restart its sequence.
#[derive(Debug)]
pub struct OrderLowering {
    seq: PerInstrumentSeq,
}

impl Default for OrderLowering {
    fn default() -> Self {
        Self::new()
    }
}

impl OrderLowering {
    /// The order lowering, with its sequence at the start.
    ///
    /// The `Source ID` is not bound here: every order message reads it off
    /// the instrument it names, where admission set it to the instrument's
    /// shard's.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            seq: PerInstrumentSeq::new(),
        }
    }

    /// The sequence this lowering stamps, for the runtime that owns the
    /// channel.
    ///
    /// Exposed so a `Reset Count` change could end the era, as on
    /// [`DepthLowering::sequence_mut`](crate::DepthLowering::sequence_mut).
    /// The era is the process today, so nothing outside tests calls it.
    pub fn sequence_mut(&mut self) -> &mut PerInstrumentSeq {
        &mut self.seq
    }

    /// `Event::OrderAdd` to `0x10 OrderAdd`.
    ///
    /// `Enter Timestamp` is the event's `source_ts_ns`: for an add the order
    /// enters the book at the event. A venue that states no time states 0.
    ///
    /// # Errors
    ///
    /// [`LoweringError::UnknownInstrument`] for a handle the table does not
    /// hold; [`LoweringError::Scale`] or [`LoweringError::InexactContract`]
    /// naming `price` or `qty` for a value that cannot be stated exactly. The
    /// sequence number is taken **after** all of them, so a refused add spends
    /// none: a number spent on a message that never reached the wire is a gap
    /// every subscriber reads as loss.
    ///
    /// A refused add is an order subscribers never see. Its later cancel names
    /// an `Order ID` they do not hold, which the wire tells them to discard.
    /// The lowering keeps no per-order state, so it does not track refused
    /// orders to drop their later events.
    // The parameters are exactly the fields of `Event::OrderAdd`. A struct
    // would be a second definition of that variant, free to drift from it.
    #[allow(clippy::too_many_arguments)]
    pub fn lower_add(
        &mut self,
        instruments: &InstrumentTable,
        instrument: InstrumentRef,
        source_ts_ns: u64,
        order_id: u64,
        side: Side,
        px: Scalar<'_>,
        qty: Scalar<'_>,
        flags: OrderFlags,
    ) -> Result<OrderAdd, LoweringError> {
        let inst = *instruments.get(instrument)?;

        let price_raw = price_for(&inst, px, "price")?;
        let qty_raw = qty_for(&inst, qty, "qty")?;

        Ok(OrderAdd {
            instrument_id: inst.instrument_id,
            source_id: inst.source_id.get(),
            side: order_side(side),
            order_flags: order_flags(flags),
            per_instrument_seq: self.seq.stamp(instrument),
            order_id,
            enter_timestamp_ns: source_ts_ns,
            price_raw,
            qty_raw,
        })
    }

    /// `Event::OrderCancel` to `0x11 OrderCancel`.
    ///
    /// Nothing to scale, so the one refusal is the instrument, and it is
    /// checked before the stamp as on every other order message.
    ///
    /// # Errors
    ///
    /// [`LoweringError::UnknownInstrument`] for a handle the table does not
    /// hold.
    pub fn lower_cancel(
        &mut self,
        instruments: &InstrumentTable,
        instrument: InstrumentRef,
        source_ts_ns: u64,
        order_id: u64,
        reason: CancelReason,
    ) -> Result<OrderCancel, LoweringError> {
        let inst = *instruments.get(instrument)?;

        Ok(OrderCancel {
            instrument_id: inst.instrument_id,
            source_id: inst.source_id.get(),
            reason: cancel_reason(reason),
            per_instrument_seq: self.seq.stamp(instrument),
            order_id,
            timestamp_ns: source_ts_ns,
        })
    }

    /// `Event::OrderExecute` to `0x12 OrderExecute`.
    ///
    /// `Trade ID` is the venue's, and `None` writes
    /// [`OrderExecute::UNGROUPED`]: a publisher that does not group executions
    /// into trades. `Exec Flags` are the venue's statement, never derived: see
    /// `Event::OrderExecute`.
    ///
    /// # Errors
    ///
    /// As [`lower_add`](Self::lower_add), with the scaled fields named
    /// `exec_price` and `exec_qty`.
    #[allow(clippy::too_many_arguments)]
    pub fn lower_execute(
        &mut self,
        instruments: &InstrumentTable,
        instrument: InstrumentRef,
        source_ts_ns: u64,
        order_id: u64,
        px: Scalar<'_>,
        qty: Scalar<'_>,
        aggressor: Aggressor,
        trade_id: Option<u64>,
        flags: ExecFlags,
    ) -> Result<OrderExecute, LoweringError> {
        let inst = *instruments.get(instrument)?;

        let exec_price_raw = price_for(&inst, px, "exec_price")?;
        let exec_qty_raw = qty_for(&inst, qty, "exec_qty")?;

        Ok(OrderExecute {
            instrument_id: inst.instrument_id,
            source_id: inst.source_id.get(),
            aggressor: order_aggressor(aggressor),
            exec_flags: exec_flags(flags),
            per_instrument_seq: self.seq.stamp(instrument),
            order_id,
            trade_id: trade_id.unwrap_or(OrderExecute::UNGROUPED),
            timestamp_ns: source_ts_ns,
            exec_price_raw,
            exec_qty_raw,
        })
    }
}
