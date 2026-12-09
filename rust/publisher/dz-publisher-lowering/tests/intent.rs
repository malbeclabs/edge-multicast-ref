//! Order intents, lowered onto the order-intent feed.
//!
//! The boundary cannot state a presence flag or an unused field, so the
//! lowering owns both. Most of what is pinned here is that: every flag bit
//! follows its field, every absent field is zero on the wire, and every
//! lowered message passes the codec's own unused-field check. The rest is
//! what an operator sees when a value does not convert: one refusal, by
//! reason, naming the first field on the wire that failed.

use core::num::NonZeroU64;

use dz_adapter_core::{
    ActionEntry, ActionTag, CancelSchedule, Grouping, InstrumentRef, Intent, IntentKind,
    ModifyTarget, OrderTerms, OrderType, Scalar, Side, Signer, TimeInForce, TriggerRole,
};
use dz_edge_core::fixed_point::ScaleError;
use dz_edge_core::AppMessage;
use dz_edge_order_intent::{EventFlags, NO_INSTRUMENT};
use dz_publisher_lowering::{
    lower_intent, ContractSize, Instrument, InstrumentTable, IntentMessage, LoweringError, SourceId,
};

fn source_id(value: u16) -> SourceId {
    SourceId::new(value).expect("an assigned production id")
}

/// `instrument_id` 1, `source_id` 2, at price exponent -2 and quantity
/// exponent -3: the instrument every golden vector of this feed names.
fn instrument() -> Instrument {
    Instrument {
        instrument_id: 1,
        source_id: source_id(2),
        price_exponent: -2,
        qty_exponent: -3,
        quoted_per_contract: None,
    }
}

/// [`instrument`] at handle 0.
fn table() -> InstrumentTable {
    let mut instruments = InstrumentTable::new();
    instruments.admit(instrument());
    instruments
}

fn handle() -> InstrumentRef {
    InstrumentRef::from_admission(0)
}

/// Some account. Never zero.
fn signer() -> Signer {
    Signer::new([0x21; 20]).expect("not all zero")
}

/// A limit bid, good until cancelled, at `100.25` for `1.5`.
fn limit_terms() -> OrderTerms<'static> {
    OrderTerms {
        side: Some(Side::Bid),
        order_type: OrderType::Limit {
            px: Scalar::text("100.25"),
        },
        tif: TimeInForce::Gtc,
        grouping: Grouping::NotApplicable,
        reduce_only: false,
        qty: Scalar::text("1.5"),
    }
}

/// An intent with a signer, no vault and a primary tag, of `kind`.
fn intent(kind: IntentKind<'_>) -> Intent<'_> {
    Intent {
        source_ts_ns: 1_700_000_000_000_000_021,
        action_tag: ActionTag::Primary(0x1122_3344_5566_7788),
        nonce: 1_700_000_000_123,
        signer: Some(signer()),
        vault: None,
        kind,
    }
}

fn new_order(terms: OrderTerms<'_>, client_order_id: Option<[u8; 16]>) -> IntentKind<'_> {
    IntentKind::New {
        instrument: handle(),
        entry: ActionEntry::SINGLE,
        terms,
        client_order_id,
    }
}

fn modify(
    target: ModifyTarget,
    terms: OrderTerms<'_>,
    new_client_order_id: Option<[u8; 16]>,
) -> IntentKind<'_> {
    IntentKind::Modify {
        instrument: handle(),
        entry: ActionEntry::SINGLE,
        target,
        terms,
        new_client_order_id,
    }
}

fn lower(intent: &Intent<'_>) -> IntentMessage {
    lower_intent(&table(), intent, source_id(7)).expect("lowers")
}

/// The message's bytes, encoded over a `0xFF` buffer, so a field the encoder
/// skipped reads as `0xFF` and never as a zero it did not write.
fn on_a_dirty_buffer(message: &IntentMessage) -> Vec<u8> {
    fn encode<M: AppMessage>(message: &M) -> Vec<u8> {
        let mut buf = vec![0xFF; M::SIZE];
        message.encode_into(&mut buf);
        buf
    }
    match message {
        IntentMessage::New(m) => encode(m),
        IntentMessage::Cancel(m) => encode(m),
        IntentMessage::CancelByClientId(m) => encode(m),
        IntentMessage::Modify(m) => encode(m),
        IntentMessage::ScheduleCancel(m) => encode(m),
    }
}

/// The `Event Flags` byte of a lowered message, and what the codec's
/// `defect` says of it.
fn flags_and_defect(message: &IntentMessage) -> (EventFlags, Option<&'static str>) {
    match message {
        IntentMessage::New(m) => (m.event_flags, m.defect()),
        IntentMessage::Cancel(m) => (m.event_flags, m.defect()),
        IntentMessage::CancelByClientId(m) => (m.event_flags, m.defect()),
        IntentMessage::Modify(m) => (m.event_flags, m.defect()),
        IntentMessage::ScheduleCancel(m) => (m.event_flags, m.defect()),
    }
}

#[test]
fn an_absent_conditional_field_is_zero_on_the_wire() {
    let absent = Intent {
        signer: None,
        vault: None,
        ..intent(new_order(limit_terms(), None))
    };
    let message = lower(&absent);
    let bytes = on_a_dirty_buffer(&message);

    // `OrderNew`'s offsets, from `order-intent/spec.md`.
    assert_eq!(bytes[52..60], [0; 8], "Trigger Price on a limit order");
    assert_eq!(bytes[68..84], [0; 16], "Client Order ID, absent");
    assert_eq!(bytes[84..104], [0; 20], "Signer, not recovered");
    assert_eq!(bytes[104..124], [0; 20], "Vault, absent");
    assert_eq!(
        bytes[13], 0b0000_1000,
        "Event Flags: signer unverified, bit 3, alone"
    );
}

#[test]
fn every_flag_bit_is_derived_from_its_field() {
    // Each variation differs from its base in one field, and must differ on
    // the wire in exactly that field's bit. The modify base reaches all eight
    // bits; the new order base every bit but 6, which only a modify has.
    let trigger = |role| OrderTerms {
        order_type: OrderType::TriggerLimit {
            px: Scalar::text("100.25"),
            trigger_px: Scalar::text("100.50"),
            role,
        },
        ..limit_terms()
    };
    let base_terms = trigger(TriggerRole::Unspecified);
    let target = ModifyTarget::OrderId(5_000_000_001);
    let modify_base = intent(modify(target, base_terms, None));
    let new_base = intent(new_order(base_terms, None));

    for (base, kind) in [(modify_base, "modify"), (new_base, "new")] {
        assert_eq!(
            flags_and_defect(&lower(&base)).0,
            EventFlags::NONE,
            "{kind}: the base sets no bit"
        );
    }

    let with_terms = |base: Intent<'static>, terms: OrderTerms<'static>| match base.kind {
        IntentKind::Modify {
            target,
            new_client_order_id,
            ..
        } => intent(modify(target, terms, new_client_order_id)),
        IntentKind::New {
            client_order_id, ..
        } => intent(new_order(terms, client_order_id)),
        _ => unreachable!("the bases are a modify and a new order"),
    };
    let reduce_only = OrderTerms {
        reduce_only: true,
        ..base_terms
    };

    let mut cases: Vec<(&str, Intent<'static>, EventFlags)> = Vec::new();
    for base in [modify_base, new_base] {
        cases.extend([
            (
                "reduce_only",
                with_terms(base, reduce_only),
                EventFlags::REDUCE_ONLY,
            ),
            (
                "take-profit",
                with_terms(base, trigger(TriggerRole::TakeProfit)),
                EventFlags::TRIGGER_IS_TP,
            ),
            (
                "stop-loss",
                with_terms(base, trigger(TriggerRole::StopLoss)),
                EventFlags::TRIGGER_IS_SL,
            ),
            (
                "no signer",
                Intent {
                    signer: None,
                    ..base
                },
                EventFlags::SIGNER_UNVERIFIED,
            ),
            (
                "a vault",
                Intent {
                    vault: Some([0x41; 20]),
                    ..base
                },
                EventFlags::VAULT_PRESENT,
            ),
            (
                "a fallback tag",
                Intent {
                    action_tag: ActionTag::Fallback(base.action_tag.get()),
                    ..base
                },
                EventFlags::FALLBACK_ACTION_TAG,
            ),
        ]);
    }
    cases.extend([
        (
            "target by client order ID",
            intent(modify(
                ModifyTarget::ClientOrderId([0x61; 16]),
                base_terms,
                None,
            )),
            EventFlags::TARGET_BY_CLIENT_ID,
        ),
        (
            "a new client order ID",
            intent(modify(target, base_terms, Some([0x71; 16]))),
            EventFlags::CLIENT_ORDER_ID_PRESENT,
        ),
        (
            "a client order ID",
            intent(new_order(base_terms, Some([0x61; 16]))),
            EventFlags::CLIENT_ORDER_ID_PRESENT,
        ),
    ]);

    for (field, case, bit) in cases {
        let (flags, defect) = flags_and_defect(&lower(&case));
        assert_eq!(flags, bit, "{field}: exactly its own bit");
        assert_eq!(defect, None, "{field}");
    }

    // A cancel has no terms, target or client order ID for bits 0 to 2, 6
    // or 7 to come from: signed, with no vault and a primary tag, it sets
    // nothing.
    let cancel = intent(IntentKind::Cancel {
        instrument: handle(),
        entry: ActionEntry::SINGLE,
        order_id: 9,
    });
    assert_eq!(flags_and_defect(&lower(&cancel)).0, EventFlags::NONE);
}

#[test]
fn a_value_that_does_not_scale_is_refused_by_reason_and_field() {
    let refused = |terms: OrderTerms<'_>, instruments: &InstrumentTable| {
        lower_intent(instruments, &intent(new_order(terms, None)), source_id(7))
            .expect_err("refused")
    };
    let table = table();

    let too_precise = OrderTerms {
        order_type: OrderType::Limit {
            px: Scalar::text("100.255"),
        },
        ..limit_terms()
    };
    let error = refused(too_precise, &table);
    assert_eq!(
        (error.reason(), error.field()),
        ("too_precise", Some("price"))
    );

    let overflowing_trigger = OrderTerms {
        order_type: OrderType::TriggerMarket {
            px: None,
            trigger_px: Scalar::fixed(i64::MAX, 0),
            role: TriggerRole::Unspecified,
        },
        ..limit_terms()
    };
    let error = refused(overflowing_trigger, &table);
    assert_eq!(
        error,
        LoweringError::Scale {
            field: "trigger_price",
            source: ScaleError::Overflow
        }
    );
    assert_eq!(error.reason(), "overflow");

    let negative_qty = OrderTerms {
        qty: Scalar::text("-1"),
        ..limit_terms()
    };
    let error = refused(negative_qty, &table);
    assert_eq!((error.reason(), error.field()), ("malformed", Some("qty")));

    // Three does not divide a price of `1.00` per contract.
    let mut per_contract = InstrumentTable::new();
    per_contract.admit(Instrument {
        quoted_per_contract: ContractSize::new(3, 0),
        ..instrument()
    });
    let one = OrderTerms {
        order_type: OrderType::Limit {
            px: Scalar::text("1.00"),
        },
        ..limit_terms()
    };
    let error = refused(one, &per_contract);
    assert_eq!(error, LoweringError::InexactContract { field: "price" });
    assert_eq!(error.reason(), "inexact_contract");

    let error = refused(limit_terms(), &InstrumentTable::new());
    assert_eq!(error, LoweringError::UnknownInstrument);
    assert_eq!(
        (error.reason(), error.field()),
        ("unknown_instrument", None)
    );

    // Two bad fields: the first on the wire is the one named.
    let both = OrderTerms {
        qty: Scalar::text("-1"),
        ..too_precise
    };
    assert_eq!(refused(both, &table).field(), Some("price"));
}

#[test]
fn an_account_wide_intent_takes_the_source_id_it_is_given() {
    let schedule_cancel = intent(IntentKind::ScheduleCancel {
        schedule: CancelSchedule::Clear,
    });
    let Ok(IntentMessage::ScheduleCancel(message)) =
        lower_intent(&table(), &schedule_cancel, source_id(7))
    else {
        panic!("a schedule-cancel lowers to a ScheduleCancel");
    };
    assert_eq!(message.source_id, 7);
    assert_eq!(message.instrument_id, NO_INSTRUMENT);
    assert_eq!((message.batch_index, message.batch_count), (0, 1));

    // Every other intent keeps its instrument's own.
    let cancel = intent(IntentKind::Cancel {
        instrument: handle(),
        entry: ActionEntry::new(1, 3).expect("1 of 3"),
        order_id: 9,
    });
    let Ok(IntentMessage::Cancel(message)) = lower_intent(&table(), &cancel, source_id(7)) else {
        panic!("a cancel lowers to an OrderCancel");
    };
    assert_eq!(message.source_id, 2);
    assert_eq!(message.instrument_id, 1);
    assert_eq!((message.batch_index, message.batch_count), (1, 3));
}

#[test]
fn a_schedule_cancel_is_lowered_with_an_empty_instrument_table() {
    let set = intent(IntentKind::ScheduleCancel {
        schedule: CancelSchedule::Set {
            fires_at_ms: NonZeroU64::new(1_700_000_060_000).expect("not zero"),
        },
    });
    let message = lower_intent(&InstrumentTable::new(), &set, source_id(7));
    assert!(
        matches!(message, Ok(IntentMessage::ScheduleCancel(_))),
        "{message:?}"
    );
}

#[test]
fn trigger_time_is_copied_not_scaled() {
    // The instrument's exponents are -2 and -3, so a time scaled by either
    // would come out 100 or 1,000 times larger.
    let fires_at_ms = 1_700_000_060_000;
    let set = intent(IntentKind::ScheduleCancel {
        schedule: CancelSchedule::Set {
            fires_at_ms: NonZeroU64::new(fires_at_ms).expect("not zero"),
        },
    });
    let IntentMessage::ScheduleCancel(message) = lower(&set) else {
        panic!("a schedule-cancel lowers to a ScheduleCancel");
    };
    assert_eq!(message.trigger_time_ms, fires_at_ms);
    assert_eq!(
        message.fires_at_ms().map(NonZeroU64::get),
        Some(fires_at_ms)
    );

    let clear = intent(IntentKind::ScheduleCancel {
        schedule: CancelSchedule::Clear,
    });
    let IntentMessage::ScheduleCancel(message) = lower(&clear) else {
        panic!("a schedule-cancel lowers to a ScheduleCancel");
    };
    assert_eq!(message.trigger_time_ms, 0);
}

/// One of each order type, each trigger with each role, each price present
/// and absent where the type allows it.
fn every_order_type() -> Vec<OrderType<'static>> {
    let px = Scalar::text("100.25");
    let trigger_px = Scalar::fixed(10_050, -2);
    let mut types = vec![
        OrderType::Unknown { px: None },
        OrderType::Unknown { px: Some(px) },
        OrderType::Limit { px },
    ];
    for role in [
        TriggerRole::Unspecified,
        TriggerRole::TakeProfit,
        TriggerRole::StopLoss,
    ] {
        types.extend([
            OrderType::TriggerMarket {
                px: None,
                trigger_px,
                role,
            },
            OrderType::TriggerMarket {
                px: Some(px),
                trigger_px,
                role,
            },
            OrderType::TriggerLimit {
                px,
                trigger_px,
                role,
            },
        ]);
    }
    types
}

#[test]
fn every_lowered_message_passes_the_codecs_defect_check() {
    let entry = ActionEntry::new(2, 5).expect("2 of 5");
    let mut kinds: Vec<IntentKind<'static>> = Vec::new();
    for order_type in every_order_type() {
        for (side, tif, grouping, reduce_only) in [
            (
                Some(Side::Bid),
                TimeInForce::Gtc,
                Grouping::NotApplicable,
                false,
            ),
            (
                Some(Side::Ask),
                TimeInForce::Ioc,
                Grouping::NormalTpsl,
                true,
            ),
            (None, TimeInForce::Alo, Grouping::PositionTpsl, false),
            (None, TimeInForce::Unknown, Grouping::NotApplicable, true),
        ] {
            let terms = OrderTerms {
                side,
                order_type,
                tif,
                grouping,
                reduce_only,
                qty: Scalar::text("1.5"),
            };
            for client_order_id in [None, Some([0x61; 16]), Some([0; 16])] {
                kinds.push(IntentKind::New {
                    instrument: handle(),
                    entry,
                    terms,
                    client_order_id,
                });
                for target in [
                    ModifyTarget::OrderId(5_000_000_001),
                    ModifyTarget::OrderId(0),
                    ModifyTarget::ClientOrderId([0x61; 16]),
                    ModifyTarget::ClientOrderId([0; 16]),
                ] {
                    kinds.push(IntentKind::Modify {
                        instrument: handle(),
                        entry,
                        target,
                        terms,
                        new_client_order_id: client_order_id,
                    });
                }
            }
        }
    }
    kinds.extend([
        IntentKind::Cancel {
            instrument: handle(),
            entry,
            order_id: 9,
        },
        IntentKind::CancelByClientId {
            instrument: handle(),
            entry,
            client_order_id: [0x61; 16],
        },
        IntentKind::ScheduleCancel {
            schedule: CancelSchedule::Clear,
        },
        IntentKind::ScheduleCancel {
            schedule: CancelSchedule::Set {
                fires_at_ms: NonZeroU64::MIN,
            },
        },
    ]);

    let mut lowered = 0;
    for kind in kinds {
        for signer in [Some(signer()), None] {
            for vault in [None, Some([0x41; 20]), Some([0; 20])] {
                for action_tag in [ActionTag::Primary(1), ActionTag::Fallback(1)] {
                    let case = Intent {
                        signer,
                        vault,
                        action_tag,
                        ..intent(kind)
                    };
                    let message = lower(&case);
                    let (_, defect) = flags_and_defect(&message);
                    assert_eq!(defect, None, "{case:?} lowered to {message:?}");
                    lowered += 1;
                }
            }
        }
    }
    assert!(lowered > 1_000, "the matrix is {lowered} cases");
}

/// `Side`, `Order Type`, `TIF` and `Grouping` bytes of a lowered order or
/// modify.
fn qualifier_bytes(message: &IntentMessage) -> [u8; 4] {
    match message {
        IntentMessage::New(m) => [
            m.side.get(),
            m.order_type.get(),
            m.tif.get(),
            m.grouping.get(),
        ],
        IntentMessage::Modify(m) => [
            m.side.get(),
            m.order_type.get(),
            m.tif.get(),
            m.grouping.get(),
        ],
        other => panic!("{other:?} carries no terms"),
    }
}

/// Each qualifier lowers to the byte the wire's table gives it, on both
/// kinds that carry terms, in every combination.
///
/// The defect check above asks only that each byte is in its table, so a
/// swap inside one table passes it. The bytes here are the spec's numbers,
/// not the codec's constants, so a wrong constant fails too.
#[test]
fn each_qualifier_lowers_to_its_wire_byte() {
    let px = Scalar::text("100.25");
    let trigger_px = Scalar::fixed(10_050, -2);
    let role = TriggerRole::Unspecified;
    let sides = [(Some(Side::Bid), 0), (Some(Side::Ask), 1), (None, 2)];
    let order_types = [
        (OrderType::Unknown { px: None }, 0),
        (OrderType::Limit { px }, 1),
        (
            OrderType::TriggerMarket {
                px: None,
                trigger_px,
                role,
            },
            2,
        ),
        (
            OrderType::TriggerLimit {
                px,
                trigger_px,
                role,
            },
            3,
        ),
    ];
    let tifs = [
        (TimeInForce::Unknown, 0),
        (TimeInForce::Gtc, 1),
        (TimeInForce::Ioc, 2),
        (TimeInForce::Alo, 3),
    ];
    let groupings = [
        (Grouping::NotApplicable, 0),
        (Grouping::NormalTpsl, 1),
        (Grouping::PositionTpsl, 2),
    ];

    let mut cases = 0;
    for (side, side_byte) in sides {
        for (order_type, order_type_byte) in order_types {
            for (tif, tif_byte) in tifs {
                for (grouping, grouping_byte) in groupings {
                    let terms = OrderTerms {
                        side,
                        order_type,
                        tif,
                        grouping,
                        ..limit_terms()
                    };
                    let expected = [side_byte, order_type_byte, tif_byte, grouping_byte];
                    for kind in [
                        new_order(terms, None),
                        modify(ModifyTarget::OrderId(9), terms, None),
                    ] {
                        let message = lower(&intent(kind));
                        assert_eq!(qualifier_bytes(&message), expected, "{terms:?}");
                        cases += 1;
                    }
                }
            }
        }
    }
    assert_eq!(cases, 2 * 3 * 4 * 4 * 3);
}

// ---------------------------------------------------------------------------
// The golden vectors, from events
// ---------------------------------------------------------------------------
//
// `dz-edge-order-intent`'s canonical values, stated as an adapter states
// them, at the instrument above: price exponent -2, quantity exponent -3.
// Half the intents state their prices as text and half as fixed integers, so
// both conversions are held to the same bytes.

const CANONICAL_TAG: u64 = 0x1122_3344_5566_7788;
const CANONICAL_NONCE: u64 = 1_700_000_000_123;
const CANONICAL_TS_NS: u64 = 1_700_000_000_000_000_021;

/// `0x2122…34`.
fn canonical_signer() -> Signer {
    Signer::new(core::array::from_fn(|i| 0x21 + i as u8)).expect("not all zero")
}

/// `0x4142…54`.
fn canonical_vault() -> [u8; 20] {
    core::array::from_fn(|i| 0x41 + i as u8)
}

/// `0x6162…70`.
fn canonical_client_order_id() -> [u8; 16] {
    core::array::from_fn(|i| 0x61 + i as u8)
}

/// `0x7172…80`.
fn canonical_new_client_order_id() -> [u8; 16] {
    core::array::from_fn(|i| 0x71 + i as u8)
}

/// An intent with the canonical tag, nonce and timestamp.
fn canonical(
    action_tag: fn(u64) -> ActionTag,
    signer: Option<Signer>,
    vault: Option<[u8; 20]>,
    kind: IntentKind<'_>,
) -> Intent<'_> {
    Intent {
        source_ts_ns: CANONICAL_TS_NS,
        action_tag: action_tag(CANONICAL_TAG),
        nonce: CANONICAL_NONCE,
        signer,
        vault,
        kind,
    }
}

fn entry(index: u16, count: u16) -> ActionEntry {
    ActionEntry::new(index, count).expect("an entry")
}

/// The eight files, each with the intent that lowers to it.
fn canonical_intents() -> [(&'static str, Intent<'static>); 8] {
    [
        (
            "order-intent-order-new-v3.bin",
            canonical(
                ActionTag::Primary,
                Some(canonical_signer()),
                Some(canonical_vault()),
                IntentKind::New {
                    instrument: handle(),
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
                    client_order_id: Some(canonical_client_order_id()),
                },
            ),
        ),
        (
            "order-intent-order-new-absent-v3.bin",
            canonical(
                ActionTag::Fallback,
                None,
                None,
                IntentKind::New {
                    instrument: handle(),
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
            canonical(
                ActionTag::Primary,
                Some(canonical_signer()),
                Some(canonical_vault()),
                IntentKind::Cancel {
                    instrument: handle(),
                    entry: entry(1, 3),
                    order_id: 5_000_000_001,
                },
            ),
        ),
        (
            "order-intent-order-cancel-by-client-id-v3.bin",
            canonical(
                ActionTag::Primary,
                None,
                None,
                IntentKind::CancelByClientId {
                    instrument: handle(),
                    entry: entry(0, 2),
                    client_order_id: canonical_client_order_id(),
                },
            ),
        ),
        (
            "order-intent-order-modify-v3.bin",
            canonical(
                ActionTag::Primary,
                Some(canonical_signer()),
                Some(canonical_vault()),
                IntentKind::Modify {
                    instrument: handle(),
                    entry: entry(3, 5),
                    target: ModifyTarget::ClientOrderId(canonical_client_order_id()),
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
                    new_client_order_id: Some(canonical_new_client_order_id()),
                },
            ),
        ),
        (
            "order-intent-order-modify-absent-v3.bin",
            canonical(
                ActionTag::Primary,
                None,
                None,
                IntentKind::Modify {
                    instrument: handle(),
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
            canonical(
                ActionTag::Primary,
                Some(canonical_signer()),
                Some(canonical_vault()),
                IntentKind::ScheduleCancel {
                    schedule: CancelSchedule::Set {
                        fires_at_ms: NonZeroU64::new(1_700_000_060_000).expect("not zero"),
                    },
                },
            ),
        ),
        (
            "order-intent-schedule-cancel-clear-v3.bin",
            canonical(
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

fn golden(name: &str) -> Vec<u8> {
    let path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../testdata/golden")
        .join(name);
    std::fs::read(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()))
}

#[test]
fn each_kind_lowers_to_its_golden_vector() {
    use dz_edge_core::{
        ChannelSequence, DatagramBuilder, PortRole, ResetCount, DATAGRAM_HEADER_SIZE,
        MAX_DATAGRAM_SIZE,
    };
    use dz_edge_order_intent::OrderIntent;

    // The two schedule-cancels are lowered with the canonical `Source ID`, 2,
    // which is the instrument's too, as each shard would lower its own copy.
    let canonical_source_id = source_id(2);
    let mut kinds = std::collections::HashSet::new();
    for (file, intent) in canonical_intents() {
        let message = lower_intent(&table(), &intent, canonical_source_id)
            .unwrap_or_else(|e| panic!("{file}: {e}"));
        let mut datagram = DatagramBuilder::<OrderIntent>::new(
            ChannelSequence::new(0, ResetCount::NEVER_RESET),
            PortRole::Mktdata,
            MAX_DATAGRAM_SIZE as u16,
        );
        let pushed = match &message {
            IntentMessage::New(m) => datagram.push(m),
            IntentMessage::Cancel(m) => datagram.push(m),
            IntentMessage::CancelByClientId(m) => datagram.push(m),
            IntentMessage::Modify(m) => datagram.push(m),
            IntentMessage::ScheduleCancel(m) => datagram.push(m),
        };
        pushed.unwrap_or_else(|e| panic!("{file}: {e}"));
        let bytes = datagram.finish(0).expect("not empty");
        assert_eq!(
            &bytes[DATAGRAM_HEADER_SIZE..],
            golden(file).as_slice(),
            "{file}: the lowering no longer reproduces the vector"
        );
        kinds.insert(core::mem::discriminant(&message));
    }
    assert_eq!(kinds.len(), 5, "every kind is held to a vector");
}
