//! Market by order: a normalized order add, cancel, execution or reduction,
//! lowered onto `0x10`, `0x11`, `0x12` and `0x15`.

use dz_adapter_core::{
    Aggressor, CancelReason, Desync, ExecFlags, InstrumentRef, OrderFlags, ReduceFlags, Scalar,
    Side, TradeFlags,
};
use dz_edge_mbo::{InstrumentReset, OrderAdd, OrderCancel, OrderExecute, OrderReduce};
use dz_edge_tob::{Liquidation, Trade};

use crate::error::{LoweringError, OrderLoweringError};
use crate::flags::{
    cancel_reason, exec_flags, order_aggressor, order_flags, order_side, reduce_flags,
};
use crate::instrument::InstrumentTable;
use crate::reset::reset_reason;
use crate::scale::{price_for, qty_for};
use crate::seq::PerInstrumentSeq;

/// The market-by-order feed's lowering, and the sequence it stamps.
///
/// # The sequence, and why it is not the depth feed's
///
/// `OrderAdd`, `OrderCancel`, `OrderExecute` and `OrderReduce` share one
/// `Per-Instrument Seq` per instrument: dense from 1 in the era, one more per message. No
/// other message takes a number. A trade, a liquidation, a batch boundary and
/// a reset carry no such field. A snapshot reads the series and never writes
/// it, and a reset leaves it as it is, so the recovery snapshot's `Last
/// Instrument Seq` is the number the next order message follows.
///
/// A type of its own rather than more methods on
/// [`DepthLowering`](crate::DepthLowering), because the counter is the state
/// and the two feeds must not share one. The wire mints the series per channel
/// instance, and a shard that published both depth feeds from one counter
/// would put a gap on one feed for every number the other took. The runtime
/// refuses that shard at load today, and this lowering does not depend on it.
///
/// # The end of the series
///
/// The series never repeats a number. A delta that would need one past
/// `u32::MAX` is refused with [`OrderLoweringError::SequenceExhausted`] and
/// stamps nothing, where the depth feed's series saturates. A repeated
/// number is a duplicate to every subscriber, which would discard each later
/// delta and keep a book that no longer moves. The refusal is the runtime's
/// to act on: the book cannot go on in this era.
///
/// Both lowerings index their series by `InstrumentRef`, which one instrument
/// table mints for the whole process, so one `OrderLowering` serves every
/// shard as one `DepthLowering` does.
///
/// The instrument table arrives per call rather than being held, for the
/// reason [`DepthLowering`](crate::DepthLowering) gives: rebuilding the
/// lowering to release a borrow would restart its sequence.
#[derive(Debug)]
pub struct OrderLowering {
    seq: PerInstrumentSeq,
    next_snapshot_id: u32,
}

impl Default for OrderLowering {
    fn default() -> Self {
        Self::new()
    }
}

impl OrderLowering {
    /// The order lowering, with its sequence at the start and its first
    /// `Snapshot ID` 1.
    ///
    /// The `Source ID` is not bound here: every order message reads it off
    /// the instrument it names, where admission set it to the instrument's
    /// shard's.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            seq: PerInstrumentSeq::new(),
            // 1 rather than 0, so 0 never names a snapshot, as on the depth
            // lowering.
            next_snapshot_id: 1,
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

    /// The sequence, read-only, for the framer's `Last Instrument Seq`.
    pub(crate) const fn sequence(&self) -> &PerInstrumentSeq {
        &self.seq
    }

    /// The next `Per-Instrument Seq` for an order delta that is otherwise
    /// ready for the wire, or the refusal that stamps nothing.
    ///
    /// Not [`PerInstrumentSeq::stamp`], which saturates: the depth feed's
    /// choice, kept there. On this feed a repeated `u32::MAX` would be read
    /// as a duplicate on every later delta, and the book would stop on every
    /// subscriber with no gap to report it.
    fn take_seq(
        &mut self,
        instrument: InstrumentRef,
        instrument_id: u32,
    ) -> Result<u32, OrderLoweringError> {
        self.seq
            .try_stamp(instrument)
            .ok_or(OrderLoweringError::SequenceExhausted { instrument_id })
    }

    /// Mint the next `Snapshot ID`, for the framer.
    ///
    /// One counter for every instrument and shard this lowering serves, which
    /// is monotonic per channel instance and instrument, all the wire asks. It
    /// wraps at `u32::MAX`, as the depth lowering's does.
    pub(crate) fn take_snapshot_id(&mut self) -> u32 {
        let id = self.next_snapshot_id;
        self.next_snapshot_id = self.next_snapshot_id.wrapping_add(1);
        id
    }

    /// `Event::OrderAdd` to `0x10 OrderAdd`.
    ///
    /// `Enter Timestamp` is the event's `source_ts_ns`: for an add the order
    /// enters the book at the event. A venue that states no time states 0.
    ///
    /// # Errors
    ///
    /// [`OrderLoweringError::Refused`] with
    /// [`LoweringError::UnknownInstrument`] for a handle the table does not
    /// hold, or [`LoweringError::Scale`] or [`LoweringError::InexactContract`]
    /// naming `price` or `qty` for a value that cannot be stated exactly. The
    /// sequence number is taken **after** all of them, so a refused add spends
    /// none: a number spent on a message that never reached the wire is a gap
    /// every subscriber reads as loss.
    ///
    /// [`OrderLoweringError::SequenceExhausted`] once the instrument's series
    /// has stated `u32::MAX` in this era. Nothing is stamped.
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
    ) -> Result<OrderAdd, OrderLoweringError> {
        let inst = *instruments.get(instrument)?;

        let price_raw = price_for(&inst, px, "price")?;
        let qty_raw = qty_for(&inst, qty, "qty")?;
        let per_instrument_seq = self.take_seq(instrument, inst.instrument_id)?;

        Ok(OrderAdd {
            instrument_id: inst.instrument_id,
            source_id: inst.source_id.get(),
            side: order_side(side),
            order_flags: order_flags(flags),
            per_instrument_seq,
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
    /// [`OrderLoweringError::Refused`] with
    /// [`LoweringError::UnknownInstrument`] for a handle the table does not
    /// hold, and [`OrderLoweringError::SequenceExhausted`] as on
    /// [`lower_add`](Self::lower_add).
    pub fn lower_cancel(
        &mut self,
        instruments: &InstrumentTable,
        instrument: InstrumentRef,
        source_ts_ns: u64,
        order_id: u64,
        reason: CancelReason,
    ) -> Result<OrderCancel, OrderLoweringError> {
        let inst = *instruments.get(instrument)?;
        let per_instrument_seq = self.take_seq(instrument, inst.instrument_id)?;

        Ok(OrderCancel {
            instrument_id: inst.instrument_id,
            source_id: inst.source_id.get(),
            reason: cancel_reason(reason),
            per_instrument_seq,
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
    ) -> Result<OrderExecute, OrderLoweringError> {
        let inst = *instruments.get(instrument)?;

        let exec_price_raw = price_for(&inst, px, "exec_price")?;
        let exec_qty_raw = qty_for(&inst, qty, "exec_qty")?;
        let per_instrument_seq = self.take_seq(instrument, inst.instrument_id)?;

        Ok(OrderExecute {
            instrument_id: inst.instrument_id,
            source_id: inst.source_id.get(),
            aggressor: order_aggressor(aggressor),
            exec_flags: exec_flags(flags),
            per_instrument_seq,
            order_id,
            trade_id: trade_id.unwrap_or(OrderExecute::UNGROUPED),
            timestamp_ns: source_ts_ns,
            exec_price_raw,
            exec_qty_raw,
        })
    }

    /// `Event::OrderReduce` to `0x15 OrderReduce`.
    ///
    /// `New Quantity` is the order's remaining quantity after the decrease,
    /// scaled as an add's quantity is. `Reduce Flags` are the venue's
    /// statement, never derived: see `Event::OrderReduce`.
    ///
    /// The lowering holds no order state, so it cannot check that `new_qty` is
    /// below what the order rested. That is the venue's book to keep, as it
    /// keeps whether an execution was a full fill. A zero needs no state, and
    /// is refused.
    ///
    /// # Errors
    ///
    /// As [`lower_add`](Self::lower_add), with the scaled field named
    /// `new_qty`, and [`LoweringError::ZeroQuantity`] naming `new_qty` for a
    /// quantity of zero: a decrease to zero is an `OrderCancel`, and the
    /// codec would refuse the message at the push after its number was spent.
    /// Every refusal is made before the stamp.
    pub fn lower_reduce(
        &mut self,
        instruments: &InstrumentTable,
        instrument: InstrumentRef,
        source_ts_ns: u64,
        order_id: u64,
        new_qty: Scalar<'_>,
        flags: ReduceFlags,
    ) -> Result<OrderReduce, OrderLoweringError> {
        let inst = *instruments.get(instrument)?;

        let new_qty_raw = qty_for(&inst, new_qty, "new_qty")?;
        if new_qty_raw == 0 {
            return Err(LoweringError::ZeroQuantity { field: "new_qty" }.into());
        }
        let per_instrument_seq = self.take_seq(instrument, inst.instrument_id)?;

        Ok(OrderReduce {
            instrument_id: inst.instrument_id,
            source_id: inst.source_id.get(),
            reduce_flags: reduce_flags(flags),
            per_instrument_seq,
            order_id,
            timestamp_ns: source_ts_ns,
            new_qty_raw,
        })
    }

    /// `Event::Trade` to `0x04 Trade`, on the order feed.
    ///
    /// **The same function the other two feeds call**, because `0x04` is
    /// byte-identical across the family: see [`crate::trade`]. It stamps no
    /// `Per-Instrument Seq`. `Trade` has no such field, and a number spent on a
    /// message without one is a gap in a series every subscriber reads for
    /// loss.
    ///
    /// # Errors
    ///
    /// As [`DepthLowering::lower_trade`](crate::DepthLowering::lower_trade).
    #[allow(clippy::too_many_arguments)]
    pub fn lower_trade(
        &self,
        instruments: &InstrumentTable,
        instrument: InstrumentRef,
        source_ts_ns: u64,
        px: Scalar<'_>,
        qty: Scalar<'_>,
        aggressor: Aggressor,
        trade_id: Option<u64>,
        cumulative_volume: Option<Scalar<'_>>,
        flags: TradeFlags,
    ) -> Result<Trade, LoweringError> {
        crate::trade::lower(
            instruments,
            instrument,
            source_ts_ns,
            px,
            qty,
            aggressor,
            trade_id,
            cumulative_volume,
            flags,
        )
    }

    /// `Event::Trade`'s `liquidation` to `0x08 Liquidation`, on the order
    /// feed, for the `trade` lowered from the same event.
    ///
    /// The same function the other two feeds call, for the reason
    /// [`lower_trade`](Self::lower_trade) is. It stamps no number.
    ///
    /// # Errors
    ///
    /// [`LoweringError::UnknownInstrument`], and a mark price the instrument's
    /// exponent cannot state, named `mark_price`.
    pub fn lower_liquidation(
        &self,
        instruments: &InstrumentTable,
        instrument: InstrumentRef,
        trade: &Trade,
        liquidation: &dz_adapter_core::Liquidation<'_>,
    ) -> Result<Liquidation, LoweringError> {
        crate::liquidation::lower(instruments, instrument, trade, liquidation)
    }

    /// `EventSink::desynchronised` to `0x14 InstrumentReset`, on the order
    /// feed.
    ///
    /// The same message, from the same reason mapping, as
    /// [`DepthLowering::lower_instrument_reset`](crate::DepthLowering::lower_instrument_reset),
    /// and the same obligation on the caller: a snapshot of this instrument
    /// anchored at `sequence_number` before any further order message.
    ///
    /// The sequence is **not** touched. It restarts on a `Reset Count` change
    /// and at no other time. The recovery snapshot declares the current value
    /// as `Last Instrument Seq`, and the next order message takes one more,
    /// which is what a subscriber rebuilding from that snapshot expects.
    ///
    /// # Errors
    ///
    /// [`LoweringError::UnknownInstrument`] for a handle the table does not
    /// hold.
    pub fn lower_instrument_reset(
        &mut self,
        instruments: &InstrumentTable,
        instrument: InstrumentRef,
        source_ts_ns: u64,
        reason: Desync,
        sequence_number: u64,
    ) -> Result<InstrumentReset, LoweringError> {
        let inst = *instruments.get(instrument)?;
        Ok(InstrumentReset::anchored_at(
            inst.instrument_id,
            reset_reason(reason),
            sequence_number,
            source_ts_ns,
        ))
    }
}
