//! The order-intent feed's canonical intents, as an adapter states them.
//!
//! One module, included by path by the loopback example and by the test
//! harness, so the intents the example publishes over a socket are the ones
//! the tests hold to the golden vectors, with no second copy to drift.
//!
//! Each is `dz-edge-order-intent`'s canonical value for its vector file, at
//! the instrument those vectors name: `Instrument ID` 1 under `Source ID` 2,
//! at price exponent -2 and quantity exponent -3. Half state their prices as
//! text and half as fixed integers, so both conversions reach the same bytes.
//! The two schedule-cancels name no instrument; lowered on a shard whose
//! `Source ID` is 2, they reach their vectors too.

#![allow(dead_code)]

use core::num::NonZeroU64;

use dz_adapter_core::{
    ActionEntry, ActionTag, CancelSchedule, Grouping, InstrumentRef, Intent, IntentKind,
    ModifyTarget, OrderTerms, OrderType, Scalar, Side, Signer, TimeInForce, TriggerRole,
};

/// The `Source ID` every vector states: the shard publishing them must have
/// it, since an instrument takes its shard's and a schedule-cancel is lowered
/// with it.
pub const SOURCE_ID: u16 = 2;
/// The `Instrument ID` every per-instrument vector states: the first an
/// empty registry mints.
pub const INSTRUMENT_ID: u32 = 1;
pub const PRICE_EXPONENT: i8 = -2;
pub const QTY_EXPONENT: i8 = -3;

const TAG: u64 = 0x1122_3344_5566_7788;
const NONCE: u64 = 1_700_000_000_123;
const TS_NS: u64 = 1_700_000_000_000_000_021;

/// `0x2122…34`.
fn signer() -> Signer {
    Signer::new(core::array::from_fn(|i| 0x21 + i as u8)).expect("not all zero")
}

/// `0x4142…54`.
fn vault() -> [u8; 20] {
    core::array::from_fn(|i| 0x41 + i as u8)
}

/// `0x6162…70`.
fn client_order_id() -> [u8; 16] {
    core::array::from_fn(|i| 0x61 + i as u8)
}

/// `0x7172…80`.
fn new_client_order_id() -> [u8; 16] {
    core::array::from_fn(|i| 0x71 + i as u8)
}

fn entry(index: u16, count: u16) -> ActionEntry {
    ActionEntry::new(index, count).expect("an entry")
}

fn intent(
    action_tag: fn(u64) -> ActionTag,
    signer: Option<Signer>,
    vault: Option<[u8; 20]>,
    kind: IntentKind<'static>,
) -> Intent<'static> {
    Intent {
        source_ts_ns: TS_NS,
        action_tag: action_tag(TAG),
        nonce: NONCE,
        signer,
        vault,
        kind,
    }
}

/// The eight vector files of the feed, each with the intent on `instrument`
/// that reaches it, in the corpus's order.
#[must_use]
pub fn canonical(instrument: InstrumentRef) -> [(&'static str, Intent<'static>); 8] {
    [
        (
            "order-intent-order-new-v3.bin",
            intent(
                ActionTag::Primary,
                Some(signer()),
                Some(vault()),
                IntentKind::New {
                    instrument,
                    entry: entry(2, 5),
                    terms: OrderTerms {
                        side: Some(Side::Ask),
                        order_type: OrderType::TriggerLimit {
                            px: Scalar::text("100005.00"),
                            trigger_px: Scalar::text("100010"),
                            role: TriggerRole::TakeProfit,
                        },
                        tif: TimeInForce::Gtc,
                        grouping: Grouping::NormalTpsl,
                        reduce_only: true,
                        qty: Scalar::text("7.25"),
                    },
                    client_order_id: Some(client_order_id()),
                },
            ),
        ),
        (
            "order-intent-order-new-absent-v3.bin",
            intent(
                ActionTag::Fallback,
                None,
                None,
                IntentKind::New {
                    instrument,
                    entry: ActionEntry::SINGLE,
                    terms: OrderTerms {
                        side: Some(Side::Bid),
                        order_type: OrderType::Limit {
                            px: Scalar::fixed(99_995, 0),
                        },
                        tif: TimeInForce::Ioc,
                        grouping: Grouping::NotApplicable,
                        reduce_only: false,
                        qty: Scalar::fixed(125, -2),
                    },
                    client_order_id: None,
                },
            ),
        ),
        (
            "order-intent-order-cancel-v3.bin",
            intent(
                ActionTag::Primary,
                Some(signer()),
                Some(vault()),
                IntentKind::Cancel {
                    instrument,
                    entry: entry(1, 3),
                    order_id: 5_000_000_001,
                },
            ),
        ),
        (
            "order-intent-order-cancel-by-client-id-v3.bin",
            intent(
                ActionTag::Primary,
                None,
                None,
                IntentKind::CancelByClientId {
                    instrument,
                    entry: entry(0, 2),
                    client_order_id: client_order_id(),
                },
            ),
        ),
        (
            "order-intent-order-modify-v3.bin",
            intent(
                ActionTag::Primary,
                Some(signer()),
                Some(vault()),
                IntentKind::Modify {
                    instrument,
                    entry: entry(3, 5),
                    target: ModifyTarget::ClientOrderId(client_order_id()),
                    terms: OrderTerms {
                        side: Some(Side::Bid),
                        order_type: OrderType::TriggerMarket {
                            px: None,
                            trigger_px: Scalar::fixed(99_900_000, -3),
                            role: TriggerRole::StopLoss,
                        },
                        tif: TimeInForce::Ioc,
                        grouping: Grouping::PositionTpsl,
                        reduce_only: true,
                        qty: Scalar::fixed(3, 0),
                    },
                    new_client_order_id: Some(new_client_order_id()),
                },
            ),
        ),
        (
            "order-intent-order-modify-absent-v3.bin",
            intent(
                ActionTag::Primary,
                None,
                None,
                IntentKind::Modify {
                    instrument,
                    entry: ActionEntry::SINGLE,
                    target: ModifyTarget::OrderId(5_000_000_001),
                    terms: OrderTerms {
                        side: Some(Side::Ask),
                        order_type: OrderType::Limit {
                            px: Scalar::text("100020"),
                        },
                        tif: TimeInForce::Gtc,
                        grouping: Grouping::NotApplicable,
                        reduce_only: false,
                        qty: Scalar::text("0.500"),
                    },
                    new_client_order_id: None,
                },
            ),
        ),
        (
            "order-intent-schedule-cancel-v3.bin",
            intent(
                ActionTag::Primary,
                Some(signer()),
                Some(vault()),
                IntentKind::ScheduleCancel {
                    schedule: CancelSchedule::Set {
                        fires_at_ms: NonZeroU64::new(1_700_000_060_000).expect("not zero"),
                    },
                },
            ),
        ),
        (
            "order-intent-schedule-cancel-clear-v3.bin",
            intent(
                ActionTag::Fallback,
                None,
                None,
                IntentKind::ScheduleCancel {
                    schedule: CancelSchedule::Clear,
                },
            ),
        ),
    ]
}
