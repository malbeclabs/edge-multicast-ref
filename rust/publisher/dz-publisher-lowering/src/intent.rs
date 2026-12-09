//! Order-intent: an `Event::Intent`, lowered onto `0x30` to `0x34`.

use dz_adapter_core::{
    CancelSchedule, Intent, IntentKind, ModifyTarget, OrderTerms, OrderType, Signer,
};
use dz_edge_order_intent::{
    OrderCancel, OrderCancelByClientId, OrderModify, OrderNew, ScheduleCancel, NO_INSTRUMENT,
};

use crate::error::LoweringError;
use crate::flags::{
    intent_event_flags, intent_grouping, intent_order_type, intent_side, intent_tif,
};
use crate::instrument::{Instrument, InstrumentTable};
use crate::scale::{price_for, qty_for};
use crate::source::SourceId;

/// One lowered intent: the message its kind maps to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IntentMessage {
    /// `0x30 OrderNew`.
    New(OrderNew),
    /// `0x31 OrderCancel`.
    Cancel(OrderCancel),
    /// `0x32 OrderCancelByClientId`.
    CancelByClientId(OrderCancelByClientId),
    /// `0x33 OrderModify`.
    Modify(OrderModify),
    /// `0x34 ScheduleCancel`, account-wide.
    ScheduleCancel(ScheduleCancel),
}

/// `Event::Intent` to its order-intent message.
///
/// `account_source_id` is read only for an account-wide intent: the `Source
/// ID` of the shard whose feed this copy is sent on. Every other intent reads
/// its instrument's own, which admission set to its shard's.
///
/// **Stateless, so a free function.** The feed has no `Per-Instrument Seq`
/// and no snapshot, so there is no counter to own, as for
/// [`lower_batch_boundary`](crate::lower_batch_boundary).
///
/// **Every unused field is written as zero here, and every flag bit derived
/// here.** A `None` signer, vault or client order ID writes zeros, the target
/// not selected writes zero, a non-trigger order writes `Trigger Price` 0, and
/// a price the order type leaves out writes 0. The codec's `defect` checks the
/// result a second time at the push, and refuses rather than masks, so a
/// mistake here is an egress error the first time it runs and never a field
/// that vanishes. A schedule-cancel writes `Instrument ID` `0xFFFFFFFF`,
/// `Batch Index` 0 and `Batch Count` 1, whatever else is true.
///
/// Copied as stated, never scaled: `Action Tag`, `Nonce`, `Source
/// Timestamp`, `Order ID`, the client order IDs, the target, `Trigger Time`
/// (the venue's milliseconds) and the entry's position.
///
/// # Errors
///
/// [`LoweringError::UnknownInstrument`] for a handle the table does not hold,
/// and [`LoweringError::Scale`] or [`LoweringError::InexactContract`] for a
/// value that cannot be stated exactly at the instrument's exponent. Scaled in
/// wire order, `price`, then `trigger_price`, then `qty`, and the first
/// failure is returned naming its field. These are the five existing reasons;
/// the caller counts [`LoweringError::reason`]. A refused entry leaves a gap
/// in its action's indexes, which the wire defines as an entry withheld. A
/// schedule-cancel names no instrument and scales nothing, so it is never
/// refused.
pub fn lower_intent(
    instruments: &InstrumentTable,
    intent: &Intent<'_>,
    account_source_id: SourceId,
) -> Result<IntentMessage, LoweringError> {
    let event_flags = intent_event_flags(intent);
    let action_tag = intent.action_tag.get();
    let signer = intent.signer.map_or([0; 20], Signer::bytes);
    let vault = intent.vault.unwrap_or([0; 20]);
    let message = match intent.kind {
        IntentKind::New {
            instrument,
            entry,
            terms,
            client_order_id,
        } => {
            let inst = *instruments.get(instrument)?;
            let scaled = scale_terms(&inst, &terms)?;
            IntentMessage::New(OrderNew {
                instrument_id: inst.instrument_id,
                source_id: inst.source_id.get(),
                side: intent_side(terms.side),
                order_type: intent_order_type(&terms.order_type),
                tif: intent_tif(terms.tif),
                event_flags,
                batch_index: entry.index(),
                batch_count: entry.count(),
                grouping: intent_grouping(terms.grouping),
                action_tag,
                nonce: intent.nonce,
                source_timestamp_ns: intent.source_ts_ns,
                price_raw: scaled.price_raw,
                trigger_price_raw: scaled.trigger_price_raw,
                qty_raw: scaled.qty_raw,
                client_order_id: client_order_id.unwrap_or([0; 16]),
                signer,
                vault,
            })
        }
        IntentKind::Cancel {
            instrument,
            entry,
            order_id,
        } => {
            let inst = *instruments.get(instrument)?;
            IntentMessage::Cancel(OrderCancel {
                instrument_id: inst.instrument_id,
                source_id: inst.source_id.get(),
                event_flags,
                batch_index: entry.index(),
                batch_count: entry.count(),
                action_tag,
                nonce: intent.nonce,
                source_timestamp_ns: intent.source_ts_ns,
                order_id,
                signer,
                vault,
            })
        }
        IntentKind::CancelByClientId {
            instrument,
            entry,
            client_order_id,
        } => {
            let inst = *instruments.get(instrument)?;
            IntentMessage::CancelByClientId(OrderCancelByClientId {
                instrument_id: inst.instrument_id,
                source_id: inst.source_id.get(),
                event_flags,
                batch_index: entry.index(),
                batch_count: entry.count(),
                action_tag,
                nonce: intent.nonce,
                source_timestamp_ns: intent.source_ts_ns,
                client_order_id,
                signer,
                vault,
            })
        }
        IntentKind::Modify {
            instrument,
            entry,
            target,
            terms,
            new_client_order_id,
        } => {
            let inst = *instruments.get(instrument)?;
            let scaled = scale_terms(&inst, &terms)?;
            // Both targets are always on the wire, and the one not selected
            // is zero.
            let (target_order_id, target_client_order_id) = match target {
                ModifyTarget::OrderId(order_id) => (order_id, [0; 16]),
                ModifyTarget::ClientOrderId(client_order_id) => (0, client_order_id),
            };
            IntentMessage::Modify(OrderModify {
                instrument_id: inst.instrument_id,
                source_id: inst.source_id.get(),
                side: intent_side(terms.side),
                order_type: intent_order_type(&terms.order_type),
                tif: intent_tif(terms.tif),
                event_flags,
                batch_index: entry.index(),
                batch_count: entry.count(),
                grouping: intent_grouping(terms.grouping),
                action_tag,
                nonce: intent.nonce,
                source_timestamp_ns: intent.source_ts_ns,
                target_order_id,
                target_client_order_id,
                price_raw: scaled.price_raw,
                trigger_price_raw: scaled.trigger_price_raw,
                qty_raw: scaled.qty_raw,
                new_client_order_id: new_client_order_id.unwrap_or([0; 16]),
                signer,
                vault,
            })
        }
        // No instrument to resolve, so not even an empty table refuses it.
        IntentKind::ScheduleCancel { schedule } => IntentMessage::ScheduleCancel(ScheduleCancel {
            instrument_id: NO_INSTRUMENT,
            source_id: account_source_id.get(),
            event_flags,
            batch_index: 0,
            batch_count: 1,
            action_tag,
            nonce: intent.nonce,
            source_timestamp_ns: intent.source_ts_ns,
            trigger_time_ms: match schedule {
                CancelSchedule::Set { fires_at_ms } => fires_at_ms.get(),
                CancelSchedule::Clear => ScheduleCancel::CLEAR,
            },
            signer,
            vault,
        }),
    };
    Ok(message)
}

/// The three scaled fields of an order's terms.
struct ScaledTerms {
    price_raw: i64,
    trigger_price_raw: i64,
    qty_raw: u64,
}

/// `Price`, `Trigger Price` and `Quantity`, in wire order, so the first
/// refusal is the first field on the wire that fails.
///
/// A price the order type leaves out is 0, and so is a trigger price on a
/// non-trigger type: the order type decides which exist, and the boundary
/// cannot state one it does not hold.
fn scale_terms(inst: &Instrument, terms: &OrderTerms<'_>) -> Result<ScaledTerms, LoweringError> {
    let (px, trigger_px) = match terms.order_type {
        OrderType::Unknown { px } => (px, None),
        OrderType::Limit { px } => (Some(px), None),
        OrderType::TriggerMarket { px, trigger_px, .. } => (px, Some(trigger_px)),
        OrderType::TriggerLimit { px, trigger_px, .. } => (Some(px), Some(trigger_px)),
    };
    let price_raw = match px {
        Some(px) => price_for(inst, px, "price")?,
        None => 0,
    };
    let trigger_price_raw = match trigger_px {
        Some(trigger_px) => price_for(inst, trigger_px, "trigger_price")?,
        None => 0,
    };
    let qty_raw = qty_for(inst, terms.qty, "qty")?;
    Ok(ScaledTerms {
        price_raw,
        trigger_price_raw,
        qty_raw,
    })
}
