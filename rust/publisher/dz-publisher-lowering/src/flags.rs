//! The boundary's typed qualifiers, onto the wire's bytes.
//!
//! Each mapping is an exhaustive `const fn` from a boundary type to the
//! codec's constants. A boundary variant added without a decision here fails
//! to compile, and a bit or value the wire leaves undefined has no input that
//! reaches it.
//!
//! The boundary and the codec share several names (`Side`, `OrderFlags`,
//! `CancelReason`, `ExecFlags`, `ReduceFlags`, `Aggressor`) for two kinds of type: the
//! boundary's are Rust enums and booleans, the codec's are newtypes over the
//! wire byte. The codec's are named through `wire::` here so the two cannot be
//! read as one. Order-intent's (`Side`, `OrderType`, `TimeInForce`,
//! `Grouping`, `EventFlags`) are named through `intent_wire::`, because its
//! `Side` is not market-by-order's: it has an unknown, 2.

use dz_adapter_core::{
    ActionTag, Aggressor, CancelReason, ExecFlags, Grouping, Intent, IntentKind, ModifyTarget,
    OrderFlags, OrderTerms, OrderType, ReduceFlags, Side, TimeInForce, TriggerRole,
};
use dz_edge_mbo as wire;
use dz_edge_order_intent as intent_wire;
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

/// `Reduce Flags`, from the one boolean the boundary carries. Bits 1 to 7 are
/// reserved, and no boolean reaches them.
///
/// `position_lost` is the venue's statement: only its matching engine knows
/// whether the decrease sent the order to the back of its queue.
pub(crate) const fn reduce_flags(flags: ReduceFlags) -> wire::ReduceFlags {
    if flags.position_lost {
        wire::ReduceFlags::POSITION_LOST
    } else {
        wire::ReduceFlags::NONE
    }
}

/// Order-intent's `Side`. An unstated side is the wire's unknown, 2, never 0,
/// which is a real side on this wire.
pub(crate) const fn intent_side(side: Option<Side>) -> intent_wire::Side {
    match side {
        Some(Side::Bid) => intent_wire::Side::BID,
        Some(Side::Ask) => intent_wire::Side::ASK,
        None => intent_wire::Side::UNKNOWN,
    }
}

/// Order-intent's `Order Type`, one case per row of the wire's table.
pub(crate) const fn intent_order_type(order_type: &OrderType<'_>) -> intent_wire::OrderType {
    match order_type {
        OrderType::Unknown { .. } => intent_wire::OrderType::UNKNOWN,
        OrderType::Limit { .. } => intent_wire::OrderType::LIMIT,
        OrderType::TriggerMarket { .. } => intent_wire::OrderType::TRIGGER_MARKET,
        OrderType::TriggerLimit { .. } => intent_wire::OrderType::TRIGGER_LIMIT,
    }
}

/// Order-intent's `TIF`.
pub(crate) const fn intent_tif(tif: TimeInForce) -> intent_wire::TimeInForce {
    match tif {
        TimeInForce::Unknown => intent_wire::TimeInForce::UNKNOWN,
        TimeInForce::Gtc => intent_wire::TimeInForce::GTC,
        TimeInForce::Ioc => intent_wire::TimeInForce::IOC,
        TimeInForce::Alo => intent_wire::TimeInForce::ALO,
    }
}

/// Order-intent's `Grouping`.
pub(crate) const fn intent_grouping(grouping: Grouping) -> intent_wire::Grouping {
    match grouping {
        Grouping::NotApplicable => intent_wire::Grouping::NA,
        Grouping::NormalTpsl => intent_wire::Grouping::NORMAL_TPSL,
        Grouping::PositionTpsl => intent_wire::Grouping::POSITION_TPSL,
    }
}

/// `Event Flags`, every bit derived from the field it describes, in one
/// place.
///
/// | Bit | Set when |
/// | --- | --- |
/// | 0 reduce-only | the terms say `reduce_only` |
/// | 1 trigger-is-tp | a trigger order type with [`TriggerRole::TakeProfit`] |
/// | 2 trigger-is-sl | a trigger order type with [`TriggerRole::StopLoss`] |
/// | 3 signer unverified | `signer` is `None` |
/// | 4 vault present | `vault` is `Some` |
/// | 5 fallback action tag | [`ActionTag::Fallback`] |
/// | 6 target-by-client-id | [`ModifyTarget::ClientOrderId`] |
/// | 7 client order id present | `client_order_id` or `new_client_order_id` is `Some` |
///
/// A bit that does not apply to a kind has no field on that kind to set it:
/// a cancel has no terms, and only a modify has a target. So the unused-field
/// rule for flags holds by construction, and the codec's `defect` checks it a
/// second time at the push.
pub(crate) const fn intent_event_flags(intent: &Intent<'_>) -> intent_wire::EventFlags {
    let mut flags = intent_wire::EventFlags::NONE;
    if intent.signer.is_none() {
        flags = flags.union(intent_wire::EventFlags::SIGNER_UNVERIFIED);
    }
    if intent.vault.is_some() {
        flags = flags.union(intent_wire::EventFlags::VAULT_PRESENT);
    }
    if let ActionTag::Fallback(_) = intent.action_tag {
        flags = flags.union(intent_wire::EventFlags::FALLBACK_ACTION_TAG);
    }
    match &intent.kind {
        IntentKind::New {
            terms,
            client_order_id,
            ..
        } => {
            flags = flags.union(terms_flags(terms));
            if client_order_id.is_some() {
                flags = flags.union(intent_wire::EventFlags::CLIENT_ORDER_ID_PRESENT);
            }
        }
        IntentKind::Modify {
            target,
            terms,
            new_client_order_id,
            ..
        } => {
            flags = flags.union(terms_flags(terms));
            if let ModifyTarget::ClientOrderId(_) = target {
                flags = flags.union(intent_wire::EventFlags::TARGET_BY_CLIENT_ID);
            }
            if new_client_order_id.is_some() {
                flags = flags.union(intent_wire::EventFlags::CLIENT_ORDER_ID_PRESENT);
            }
        }
        IntentKind::Cancel { .. }
        | IntentKind::CancelByClientId { .. }
        | IntentKind::ScheduleCancel { .. } => {}
    }
    flags
}

/// Bits 0 to 2, from an order's terms. A role exists only on a trigger order
/// type, so bits 1 and 2 cannot be set on any other, nor both at once.
const fn terms_flags(terms: &OrderTerms<'_>) -> intent_wire::EventFlags {
    let mut flags = intent_wire::EventFlags::NONE;
    if terms.reduce_only {
        flags = flags.union(intent_wire::EventFlags::REDUCE_ONLY);
    }
    let role = match terms.order_type {
        OrderType::Unknown { .. } | OrderType::Limit { .. } => TriggerRole::Unspecified,
        OrderType::TriggerMarket { role, .. } | OrderType::TriggerLimit { role, .. } => role,
    };
    match role {
        TriggerRole::Unspecified => flags,
        TriggerRole::TakeProfit => flags.union(intent_wire::EventFlags::TRIGGER_IS_TP),
        TriggerRole::StopLoss => flags.union(intent_wire::EventFlags::TRIGGER_IS_SL),
    }
}
