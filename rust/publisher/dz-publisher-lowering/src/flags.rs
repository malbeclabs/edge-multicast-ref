//! The boundary's typed qualifiers, onto the wire's bytes.
//!
//! Each mapping is an exhaustive `const fn` from a boundary type to the
//! codec's constants. A boundary variant added without a decision here fails
//! to compile, and a bit or value the wire leaves undefined has no input that
//! reaches it.
//!
//! The boundary and the codec share several names (`Side`, `OrderFlags`,
//! `CancelReason`, `ExecFlags`, `Aggressor`) for two kinds of type: the
//! boundary's are Rust enums and booleans, the codec's are newtypes over the
//! wire byte. The codec's are named through `wire::` here so the two cannot be
//! read as one.

use dz_adapter_core::{Aggressor, CancelReason, ExecFlags, OrderFlags, Side};
use dz_edge_mbo as wire;
use dz_edge_tob::{AGGRESSOR_BUY, AGGRESSOR_SELL, AGGRESSOR_UNKNOWN};

/// The aggressor byte. Exhaustive, so a fourth case fails to compile here.
pub(crate) const fn aggressor_byte(aggressor: Aggressor) -> u8 {
    match aggressor {
        Aggressor::Unknown => AGGRESSOR_UNKNOWN,
        Aggressor::Buy => AGGRESSOR_BUY,
        Aggressor::Sell => AGGRESSOR_SELL,
    }
}

/// The aggressor on the order feed's `OrderExecute`, through
/// [`aggressor_byte`], so a trade and its executions state the aggressor by
/// one mapping.
///
/// The fallback branch is unreachable: the assertions below hold each byte
/// [`aggressor_byte`] writes equal to the order feed's named value at compile
/// time. It is written out because `const fn` cannot unwrap.
pub(crate) const fn order_aggressor(aggressor: Aggressor) -> wire::Aggressor {
    match wire::Aggressor::assigned(aggressor_byte(aggressor)) {
        Some(byte) => byte,
        None => wire::Aggressor::UNKNOWN,
    }
}

// Top-of-book's and market-by-order's aggressor tables are the same table,
// and the order feed's fallback above depends on it.
const _: () = {
    assert!(aggressor_byte(Aggressor::Unknown) == wire::Aggressor::UNKNOWN.get());
    assert!(aggressor_byte(Aggressor::Buy) == wire::Aggressor::BUY.get());
    assert!(aggressor_byte(Aggressor::Sell) == wire::Aggressor::SELL.get());
};

/// The order feed's `Side`. Exhaustive, so a third side fails to compile.
pub(crate) const fn order_side(side: Side) -> wire::Side {
    match side {
        Side::Bid => wire::Side::BID,
        Side::Ask => wire::Side::ASK,
    }
}

/// `Order Flags`, composed from the five booleans the boundary carries. Bits
/// 5 to 7 are reserved, and no boolean reaches them.
///
/// All five `false` writes `0`, which claims each flag is clear: the wire has
/// no way to say a flag is unknown.
pub(crate) const fn order_flags(flags: OrderFlags) -> wire::OrderFlags {
    let mut byte = wire::OrderFlags::NONE;
    if flags.post_only {
        byte = byte.union(wire::OrderFlags::POST_ONLY);
    }
    if flags.reduce_only {
        byte = byte.union(wire::OrderFlags::REDUCE_ONLY);
    }
    if flags.hidden {
        byte = byte.union(wire::OrderFlags::HIDDEN);
    }
    if flags.stop {
        byte = byte.union(wire::OrderFlags::STOP);
    }
    if flags.twap_child {
        byte = byte.union(wire::OrderFlags::TWAP_CHILD);
    }
    byte
}

/// The cancel `Reason`, one variant per row of the wire's table. Exhaustive,
/// so a reason added at the boundary fails to compile here until someone
/// decides its byte.
pub(crate) const fn cancel_reason(reason: CancelReason) -> wire::CancelReason {
    match reason {
        CancelReason::Unknown => wire::CancelReason::UNKNOWN,
        CancelReason::UserCancel => wire::CancelReason::USER_CANCEL,
        CancelReason::VenueExpire => wire::CancelReason::VENUE_EXPIRE,
        CancelReason::SelfTrade => wire::CancelReason::SELF_TRADE,
        CancelReason::Margin => wire::CancelReason::MARGIN,
        CancelReason::RiskLimit => wire::CancelReason::RISK_LIMIT,
        CancelReason::SiblingFilled => wire::CancelReason::SIBLING_FILLED,
        CancelReason::Other => wire::CancelReason::OTHER,
    }
}

/// `Exec Flags`, from the two booleans the boundary carries. Bits 2 to 7 are
/// reserved, and no boolean reaches them.
///
/// `full_fill` is the venue's statement and is never derived from a remaining
/// quantity: the lowering holds no order state, and a venue may keep an order
/// executed to zero until a later cancel.
pub(crate) const fn exec_flags(flags: ExecFlags) -> wire::ExecFlags {
    let mut byte = wire::ExecFlags::NONE;
    if flags.full_fill {
        byte = byte.union(wire::ExecFlags::FULL_FILL);
    }
    if flags.self_match {
        byte = byte.union(wire::ExecFlags::SELF_MATCH);
    }
    byte
}
