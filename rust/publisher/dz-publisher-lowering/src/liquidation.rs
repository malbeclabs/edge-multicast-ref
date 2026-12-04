//! `0x08 Liquidation`, lowered from the `Trade` it annotates.
//!
//! The specification joins a `Liquidation` to its `Trade` on `Trade ID`, and
//! `Instrument ID` and `Source ID` must agree with it too. Read twice from one
//! event, the three could still disagree with the trade on the wire: a second
//! resolution of the handle, a second narrowing of the identifier. So this
//! lowering does not read them from the event. It copies them from the `Trade`
//! already lowered, and the join holds by construction.
//!
//! Like [`crate::trade`], one function, which [`Lowering`](crate::Lowering) and
//! [`DepthLowering`](crate::DepthLowering) both call, because `0x08` is
//! byte-identical across the feeds in the family.

use dz_adapter_core::{InstrumentRef, LiquidatedSide, Liquidation, LiquidationMethod};
use dz_edge_tob::{Trade, LIQUIDATED_USER_LEN};

use crate::error::LoweringError;
use crate::instrument::InstrumentTable;
use crate::scale::price_for;

/// A `Liquidation` for a trade already lowered.
///
/// `Instrument ID`, `Source ID` and `Trade ID` are the trade's. A trade the
/// venue gave no identifier was lowered with `Trade ID` 0, and its liquidation
/// carries 0 too: it is sent, not refused, because none of the refusal
/// reasons describes it and the trade must reach the tape either way.
///
/// The fields the venue may leave unstated are written as the design's absent
/// values, since the wire states none for them: a mark price of 0, twenty
/// zero bytes for the account. An unstated method is the wire's own unknown,
/// `0xFF`.
///
/// # Errors
///
/// [`LoweringError::UnknownInstrument`] for a handle the table does not hold,
/// and the conversion refusals for the mark price, named `mark_price`.
pub(crate) fn lower(
    instruments: &InstrumentTable,
    instrument: InstrumentRef,
    trade: &Trade,
    liquidation: &Liquidation<'_>,
) -> Result<dz_edge_tob::Liquidation, LoweringError> {
    let inst = instruments.get(instrument)?;
    let mark_price = match liquidation.mark_px {
        Some(px) => price_for(inst, px, "mark_price")?,
        None => 0,
    };
    Ok(dz_edge_tob::Liquidation {
        instrument_id: trade.instrument_id,
        source_id: trade.source_id,
        flags: dz_edge_tob::LiquidationFlags::new(
            liquidated_side(liquidation.liquidated),
            liquidation.adl,
        ),
        method: method(liquidation.method),
        trade_id: trade.trade_id,
        mark_price,
        liquidated_user: liquidation.user.unwrap_or([0; LIQUIDATED_USER_LEN]),
    })
}

/// The liquidated side, onto the codec's. Exhaustive, so a third side fails to
/// compile here.
const fn liquidated_side(side: LiquidatedSide) -> dz_edge_tob::LiquidatedSide {
    match side {
        LiquidatedSide::Long => dz_edge_tob::LiquidatedSide::Long,
        LiquidatedSide::Short => dz_edge_tob::LiquidatedSide::Short,
    }
}

/// The method, onto the codec's table. Exhaustive, so a method the wire adds
/// fails to compile here until someone decides its byte.
const fn method(method: LiquidationMethod) -> dz_edge_tob::LiquidationMethod {
    match method {
        LiquidationMethod::Unknown => dz_edge_tob::LiquidationMethod::UNKNOWN,
        LiquidationMethod::Market => dz_edge_tob::LiquidationMethod::MARKET,
        LiquidationMethod::Backstop => dz_edge_tob::LiquidationMethod::BACKSTOP,
    }
}
