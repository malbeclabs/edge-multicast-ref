//! Order events, lowered onto the market-by-order feed.
//!
//! A subscriber's order book exists only because it applied every add, cancel,
//! execution and reduction in order, and `Per-Instrument Seq` is how it knows it did.
//! So most of what is pinned here is about that number: which messages take
//! one, that a refusal takes none, and that nothing else moves it.

use dz_adapter_core::{
    Aggressor, CancelReason, Desync, ExecFlags, InstrumentRef, LiquidatedSide, Liquidation,
    LiquidationMethod, OrderFlags, Presence, ReduceFlags, Scalar, Side, TradeFlags,
};
use dz_edge_core::fixed_point::ScaleError;
use dz_edge_core::{
    AppMessage, InstrumentReset, RESET_UNSPECIFIED, RESET_UPSTREAM_GAP, RESET_VENUE_RESYNC,
};
use dz_edge_mbo::{OrderAdd, OrderCancel, OrderExecute, OrderReduce};
use dz_publisher_lowering::{
    lower_batch_boundary, DepthLowering, Instrument, InstrumentTable, LoweringError, OrderLowering,
    OrderLoweringError, SourceId,
};

fn source_id() -> SourceId {
    SourceId::new(7).expect("7 is an assigned production id")
}

/// One instrument, `41`, at price exponent -2 and quantity exponent 0.
fn table() -> InstrumentTable {
    let mut instruments = InstrumentTable::new();
    instruments.admit(Instrument {
        instrument_id: 41,
        source_id: source_id(),
        price_exponent: -2,
        qty_exponent: 0,
        quoted_per_contract: None,
    });
    instruments
}

fn handle() -> InstrumentRef {
    InstrumentRef::from_admission(0)
}

fn add(
    lowering: &mut OrderLowering,
    instruments: &InstrumentTable,
    instrument: InstrumentRef,
    px: &str,
) -> Result<OrderAdd, OrderLoweringError> {
    lowering.lower_add(
        instruments,
        instrument,
        1_700,
        9_001,
        Side::Bid,
        Scalar::text(px),
        Scalar::text("3"),
        OrderFlags::NONE,
    )
}

fn cancel(
    lowering: &mut OrderLowering,
    instruments: &InstrumentTable,
    instrument: InstrumentRef,
) -> Result<OrderCancel, OrderLoweringError> {
    lowering.lower_cancel(instruments, instrument, 1_701, 9_001, CancelReason::Unknown)
}

fn execute(
    lowering: &mut OrderLowering,
    instruments: &InstrumentTable,
    instrument: InstrumentRef,
    qty: &str,
) -> Result<OrderExecute, OrderLoweringError> {
    lowering.lower_execute(
        instruments,
        instrument,
        1_702,
        9_001,
        Scalar::text("100.25"),
        Scalar::text(qty),
        Aggressor::Unknown,
        None,
        ExecFlags::NONE,
    )
}

fn reduce(
    lowering: &mut OrderLowering,
    instruments: &InstrumentTable,
    instrument: InstrumentRef,
    new_qty: &str,
) -> Result<OrderReduce, OrderLoweringError> {
    lowering.lower_reduce(
        instruments,
        instrument,
        1_703,
        9_001,
        Scalar::text(new_qty),
        ReduceFlags::NONE,
    )
}

/// The per-event refusal inside an order lowering's error, or a panic for an
/// exhausted sequence, which none of these tests expects.
fn refusal(error: OrderLoweringError) -> LoweringError {
    match error {
        OrderLoweringError::Refused(refused) => refused,
        OrderLoweringError::SequenceExhausted { .. } => panic!("{error}"),
    }
}

/// Encode and decode through the codec, so an assertion reads what a
/// subscriber reads rather than the struct the lowering built.
fn round_trip<M: AppMessage>(
    message: &M,
    decode: fn(&[u8]) -> Result<M, dz_edge_core::DecodeError>,
) -> (Vec<u8>, M) {
    let mut bytes = vec![0u8; M::SIZE];
    message.encode_into(&mut bytes);
    let decoded = decode(&bytes).expect("the lowering's bytes decode");
    (bytes, decoded)
}

#[test]
fn a_refused_order_event_spends_no_number() {
    let instruments = table();
    let mut lowering = OrderLowering::new();

    let first = add(&mut lowering, &instruments, handle(), "100.25").expect("exact at -2");
    assert_eq!(first.per_instrument_seq, 1);

    let refused = refusal(
        add(&mut lowering, &instruments, handle(), "100.255")
            .expect_err("three decimals at exponent -2"),
    );
    assert!(
        matches!(refused, LoweringError::Scale { field: "price", .. }),
        "{refused:?}"
    );
    assert_eq!(refused.reason(), "too_precise");

    let second = cancel(&mut lowering, &instruments, handle()).expect("lowers");
    assert_eq!(
        second.per_instrument_seq, 2,
        "the refused add must not have taken a number"
    );

    let refused = refusal(
        execute(&mut lowering, &instruments, handle(), "-1").expect_err("a negative quantity"),
    );
    assert!(
        matches!(
            refused,
            LoweringError::Scale {
                field: "exec_qty",
                ..
            }
        ),
        "{refused:?}"
    );
    assert_eq!(refused.reason(), "malformed");

    let third = execute(&mut lowering, &instruments, handle(), "1").expect("lowers");
    assert_eq!(
        third.per_instrument_seq, 3,
        "the refused execution must not have taken a number"
    );

    // A reduction to zero is a cancel stated as a reduction: refused before
    // the stamp, under its own reason, and so is one that does not scale.
    let refused = refusal(
        reduce(&mut lowering, &instruments, handle(), "0").expect_err("a reduction to zero"),
    );
    assert_eq!(refused, LoweringError::ZeroQuantity { field: "new_qty" });
    assert_eq!(refused.reason(), "zero_quantity");
    assert_eq!(refused.field(), Some("new_qty"));
    let refused =
        refusal(reduce(&mut lowering, &instruments, handle(), "0.5").expect_err("too precise"));
    assert!(
        matches!(
            refused,
            LoweringError::Scale {
                field: "new_qty",
                source: ScaleError::TooPrecise { .. },
            }
        ),
        "{refused:?}"
    );

    let fourth = reduce(&mut lowering, &instruments, handle(), "2").expect("lowers");
    assert_eq!(
        fourth.per_instrument_seq, 4,
        "the refused reductions must not have taken a number"
    );
}

#[test]
fn a_reduction_lowers_every_field_and_its_flag() {
    let instruments = table();
    let mut lowering = OrderLowering::new();

    for (flags, byte) in [
        (ReduceFlags::NONE, 0),
        (
            ReduceFlags {
                position_lost: true,
            },
            1,
        ),
    ] {
        let lowered = lowering
            .lower_reduce(
                &instruments,
                handle(),
                1_700_000_000_000_000_123,
                0x0102_0304_0506_0708,
                Scalar::fixed(25, 1),
                flags,
            )
            .expect("lowers");
        let (bytes, decoded) = round_trip(&lowered, OrderReduce::decode);
        assert_eq!(bytes[0], 0x15, "{flags:?}");
        assert_eq!(decoded.reduce_flags.get(), byte, "{flags:?}");
        assert_eq!(decoded.reduce_flags.reserved_bits(), 0, "{flags:?}");
        assert_eq!(decoded.defect(), None, "{flags:?}");
        assert_eq!(decoded.instrument_id, 41);
        assert_eq!(decoded.source_id, 7);
        assert_eq!(decoded.order_id, 0x0102_0304_0506_0708);
        assert_eq!(decoded.timestamp_ns, 1_700_000_000_000_000_123);
        // 25 at exponent 1 is 250 at the instrument's exponent 0: scaled, as
        // an add's quantity is, and the remaining quantity, not a delta.
        assert_eq!(decoded.new_qty_raw, 250);
    }
}

#[test]
fn every_flag_and_reason_reaches_its_bit_and_no_other() {
    let instruments = table();
    let mut lowering = OrderLowering::new();

    let none = OrderFlags::NONE;
    for (flags, bit) in [
        (
            OrderFlags {
                post_only: true,
                ..none
            },
            0,
        ),
        (
            OrderFlags {
                reduce_only: true,
                ..none
            },
            1,
        ),
        (
            OrderFlags {
                hidden: true,
                ..none
            },
            2,
        ),
        (OrderFlags { stop: true, ..none }, 3),
        (
            OrderFlags {
                twap_child: true,
                ..none
            },
            4,
        ),
    ] {
        let lowered = lowering
            .lower_add(
                &instruments,
                handle(),
                1,
                1,
                Side::Ask,
                Scalar::text("1"),
                Scalar::text("1"),
                flags,
            )
            .expect("lowers");
        let (_, decoded) = round_trip(&lowered, OrderAdd::decode);
        assert_eq!(decoded.order_flags.get(), 1 << bit, "{flags:?}");
        assert_eq!(decoded.order_flags.reserved_bits(), 0, "{flags:?}");
        assert_eq!(decoded.defect(), None, "{flags:?}");
    }

    let none = ExecFlags::NONE;
    for (flags, bit) in [
        (
            ExecFlags {
                full_fill: true,
                ..none
            },
            0,
        ),
        (
            ExecFlags {
                self_match: true,
                ..none
            },
            1,
        ),
    ] {
        let lowered = lowering
            .lower_execute(
                &instruments,
                handle(),
                1,
                1,
                Scalar::text("1"),
                Scalar::text("1"),
                Aggressor::Buy,
                Some(5),
                flags,
            )
            .expect("lowers");
        let (_, decoded) = round_trip(&lowered, OrderExecute::decode);
        assert_eq!(decoded.exec_flags.get(), 1 << bit, "{flags:?}");
        assert_eq!(decoded.exec_flags.reserved_bits(), 0, "{flags:?}");
        assert_eq!(decoded.defect(), None, "{flags:?}");
    }

    // The table's values, transcribed from `market-by-order/spec.md`'s Reason
    // table rather than read from the codec's constants, so a mapping and a
    // constant that agree with each other and not with the wire fail here.
    for (reason, byte) in [
        (CancelReason::Unknown, 0),
        (CancelReason::UserCancel, 1),
        (CancelReason::VenueExpire, 2),
        (CancelReason::SelfTrade, 3),
        (CancelReason::Margin, 4),
        (CancelReason::RiskLimit, 5),
        (CancelReason::SiblingFilled, 6),
        (CancelReason::Other, 255),
    ] {
        let lowered = lowering
            .lower_cancel(&instruments, handle(), 1, 1, reason)
            .expect("lowers");
        let (_, decoded) = round_trip(&lowered, OrderCancel::decode);
        assert_eq!(decoded.reason.get(), byte, "{reason:?}");
        assert_eq!(decoded.defect(), None, "{reason:?}");
    }

    for (side, byte) in [(Side::Bid, 0), (Side::Ask, 1)] {
        let lowered = lowering
            .lower_add(
                &instruments,
                handle(),
                1,
                1,
                side,
                Scalar::text("1"),
                Scalar::text("1"),
                OrderFlags::NONE,
            )
            .expect("lowers");
        let (_, decoded) = round_trip(&lowered, OrderAdd::decode);
        assert_eq!(decoded.side.get(), byte, "{side:?}");
    }

    for (aggressor, byte) in [
        (Aggressor::Unknown, 0),
        (Aggressor::Buy, 1),
        (Aggressor::Sell, 2),
    ] {
        let lowered = lowering
            .lower_execute(
                &instruments,
                handle(),
                1,
                1,
                Scalar::text("1"),
                Scalar::text("1"),
                aggressor,
                None,
                ExecFlags::NONE,
            )
            .expect("lowers");
        let (_, decoded) = round_trip(&lowered, OrderExecute::decode);
        assert_eq!(decoded.aggressor.get(), byte, "{aggressor:?}");
        assert_eq!(
            decoded.trade_id,
            OrderExecute::UNGROUPED,
            "no trade id is 0"
        );
    }
}

#[test]
fn order_messages_carry_their_instruments_source_id() {
    // Two instruments on two matching engines, behind one lowering. Each
    // message reads the `Source ID` off the instrument it names; none is bound
    // to the lowering.
    let mut instruments = InstrumentTable::new();
    let first = instruments.admit(Instrument {
        instrument_id: 41,
        source_id: SourceId::new(32_768).expect("a private id"),
        price_exponent: -2,
        qty_exponent: 0,
        quoted_per_contract: None,
    });
    let second = instruments.admit(Instrument {
        instrument_id: 42,
        source_id: SourceId::new(32_769).expect("a private id"),
        price_exponent: -2,
        qty_exponent: 0,
        quoted_per_contract: None,
    });
    let mut lowering = OrderLowering::new();

    for (instrument, instrument_id, source_id) in [(first, 41, 32_768), (second, 42, 32_769)] {
        let added = add(&mut lowering, &instruments, instrument, "1.00").expect("lowers");
        let cancelled = cancel(&mut lowering, &instruments, instrument).expect("lowers");
        let executed = execute(&mut lowering, &instruments, instrument, "1").expect("lowers");
        let reduced = reduce(&mut lowering, &instruments, instrument, "1").expect("lowers");
        assert_eq!(
            (reduced.instrument_id, reduced.source_id),
            (instrument_id, source_id)
        );
        assert_eq!(
            (added.instrument_id, added.source_id),
            (instrument_id, source_id)
        );
        assert_eq!(
            (cancelled.instrument_id, cancelled.source_id),
            (instrument_id, source_id)
        );
        assert_eq!(
            (executed.instrument_id, executed.source_id),
            (instrument_id, source_id)
        );
    }
}

/// The series takes `u32::MAX` once, then refuses every order delta rather
/// than repeat it. A repeated number is a duplicate to a subscriber, which
/// would discard every later delta and keep a book that no longer moves.
///
/// **The revert:** stamp with the saturating `PerInstrumentSeq::stamp`. The
/// delta after `u32::MAX` lowers, numbered `u32::MAX` again.
#[test]
fn an_order_delta_past_the_last_number_is_refused_and_the_number_never_repeats() {
    let instruments = table();
    let mut lowering = OrderLowering::new();
    lowering.sequence_mut().set_last(handle(), u32::MAX - 1);

    let last = add(&mut lowering, &instruments, handle(), "100.25").expect("one number is left");
    assert_eq!(last.per_instrument_seq, u32::MAX);

    let exhausted = OrderLoweringError::SequenceExhausted { instrument_id: 41 };
    assert_eq!(
        cancel(&mut lowering, &instruments, handle()),
        Err(exhausted),
        "the delta after u32::MAX must be refused, not stamped u32::MAX again"
    );
    assert_eq!(
        add(&mut lowering, &instruments, handle(), "100.25"),
        Err(exhausted)
    );
    assert_eq!(
        execute(&mut lowering, &instruments, handle(), "1"),
        Err(exhausted)
    );
    assert_eq!(
        reduce(&mut lowering, &instruments, handle(), "1"),
        Err(exhausted)
    );
    assert_eq!(
        lowering.sequence_mut().last(handle()),
        u32::MAX,
        "a refusal stamps nothing and does not wrap the series"
    );

    // A refusal of the event itself still comes first: an event that could
    // not be lowered anyway is counted under its own reason.
    assert!(matches!(
        add(&mut lowering, &instruments, handle(), "100.255"),
        Err(OrderLoweringError::Refused(LoweringError::Scale { .. }))
    ));

    // The era's end is the only way on, and it starts the series at 1.
    lowering.sequence_mut().end_era();
    let restarted = cancel(&mut lowering, &instruments, handle()).expect("a new era");
    assert_eq!(restarted.per_instrument_seq, 1);
}

#[test]
fn an_order_event_for_an_unheld_handle_is_unknown_and_spends_nothing() {
    let instruments = table();
    let mut lowering = OrderLowering::new();
    let forged = InstrumentRef::from_admission(9_999);

    assert_eq!(
        add(&mut lowering, &instruments, forged, "1.00"),
        Err(LoweringError::UnknownInstrument.into())
    );
    assert_eq!(
        cancel(&mut lowering, &instruments, forged),
        Err(LoweringError::UnknownInstrument.into())
    );
    assert_eq!(
        execute(&mut lowering, &instruments, forged, "1"),
        Err(LoweringError::UnknownInstrument.into())
    );
    assert_eq!(
        reduce(&mut lowering, &instruments, forged, "1"),
        Err(LoweringError::UnknownInstrument.into())
    );
    assert_eq!(
        lowering.sequence_mut().last(forged),
        0,
        "a refused event for a handle nobody admitted must not grow its series"
    );

    // And the admitted instrument's series starts at 1, untouched.
    let added = add(&mut lowering, &instruments, handle(), "1.00").expect("lowers");
    assert_eq!(added.per_instrument_seq, 1);
}

#[test]
fn a_refusal_names_its_field_and_reason_for_each_scaled_field() {
    // The four scaled fields of the order messages, each refused alone, so the
    // counter's `reason` and the log line's field are both what the operator
    // needs.
    let instruments = table();
    let mut lowering = OrderLowering::new();

    let qty = refusal(
        lowering
            .lower_add(
                &instruments,
                handle(),
                1,
                1,
                Side::Bid,
                Scalar::text("1"),
                Scalar::text("1.5"),
                OrderFlags::NONE,
            )
            .expect_err("a fractional quantity at exponent 0"),
    );
    assert_eq!(qty.field(), Some("qty"));
    assert_eq!(qty.reason(), "too_precise");

    let exec_price = refusal(
        lowering
            .lower_execute(
                &instruments,
                handle(),
                1,
                1,
                Scalar::text("not a number"),
                Scalar::text("1"),
                Aggressor::Buy,
                None,
                ExecFlags::NONE,
            )
            .expect_err("not a decimal"),
    );
    assert_eq!(exec_price.field(), Some("exec_price"));
    assert!(matches!(
        exec_price,
        LoweringError::Scale {
            source: ScaleError::Malformed,
            ..
        }
    ));
}

#[test]
fn only_order_messages_advance_the_sequence() {
    // A trade with its liquidation, a batch boundary and a reset between two
    // order messages. None of them carries `Per-Instrument Seq`, so none may
    // take a number: the cancel follows the add with no gap.
    let instruments = table();
    let mut lowering = OrderLowering::new();

    let added = add(&mut lowering, &instruments, handle(), "100.25").expect("lowers");
    assert_eq!(added.per_instrument_seq, 1);

    let trade = lowering
        .lower_trade(
            &instruments,
            handle(),
            1_701,
            Scalar::text("100.25"),
            Scalar::text("1"),
            Aggressor::Sell,
            Some(77),
            None,
            TradeFlags::NONE,
        )
        .expect("lowers");
    lowering
        .lower_liquidation(
            &instruments,
            handle(),
            &trade,
            &Liquidation {
                liquidated: LiquidatedSide::Long,
                adl: false,
                method: LiquidationMethod::Market,
                mark_px: Some(Scalar::text("100.20")),
                user: None,
            },
        )
        .expect("lowers");
    let _boundary = lower_batch_boundary(18_000_000, 1_702);
    let reset = lowering
        .lower_instrument_reset(&instruments, handle(), 1_703, Desync::UpstreamGap, 9_001)
        .expect("lowers");

    let cancelled = cancel(&mut lowering, &instruments, handle()).expect("lowers");
    assert_eq!(
        cancelled.per_instrument_seq, 2,
        "a trade, a liquidation, a boundary or a reset took a number"
    );
    // A reduction is a delta: it takes the next number, and the delta after
    // it the one after.
    let reduced = reduce(&mut lowering, &instruments, handle(), "1").expect("lowers");
    assert_eq!(reduced.per_instrument_seq, 3);
    let executed = execute(&mut lowering, &instruments, handle(), "1").expect("lowers");
    assert_eq!(executed.per_instrument_seq, 4);

    // The reset is the depth feed's, byte for byte: one message, one reason
    // mapping, on both depth feeds.
    let from_depth = DepthLowering::new()
        .lower_instrument_reset(&instruments, handle(), 1_703, Desync::UpstreamGap, 9_001)
        .expect("lowers");
    let mut ours = [0u8; InstrumentReset::SIZE];
    reset.encode_into(&mut ours);
    let mut theirs = [0u8; InstrumentReset::SIZE];
    from_depth.encode_into(&mut theirs);
    assert_eq!(ours, theirs);
}

#[test]
fn every_venue_reset_reason_reaches_the_order_feed_as_on_the_depth_feed() {
    let instruments = table();
    let mut lowering = OrderLowering::new();

    for (reason, byte) in [
        (Desync::Unspecified, RESET_UNSPECIFIED),
        (Desync::VenueResync, RESET_VENUE_RESYNC),
        (Desync::UpstreamGap, RESET_UPSTREAM_GAP),
    ] {
        let reset = lowering
            .lower_instrument_reset(&instruments, handle(), 1_700, reason, 9_001)
            .expect("lowers");
        assert_eq!(reset.reason, byte, "{reason:?}");
        assert_eq!(reset.instrument_id, 41);
        assert_eq!(reset.new_anchor_seq, 9_001);
    }
    assert_eq!(
        lowering.lower_instrument_reset(
            &instruments,
            InstrumentRef::from_admission(9_999),
            1_700,
            Desync::Unspecified,
            9_001
        ),
        Err(LoweringError::UnknownInstrument)
    );
}

#[test]
fn a_batch_id_is_the_block_number_truncated() {
    // The wire asks for the block number truncated to `u32`. A saturated ID
    // would repeat `u32::MAX` for every block past 2^32.
    let boundary = lower_batch_boundary((1 << 32) + 7, 1_700);
    assert_eq!(boundary.batch_id, 7);
    assert_eq!(boundary.batch_time_ns, 1_700);

    // An ID that fits is carried as it is.
    assert_eq!(lower_batch_boundary(123_456, 1).batch_id, 123_456);
}

#[test]
fn the_order_sequence_is_not_the_depth_sequence() {
    // One table and one instrument behind both depth lowerings. Each feed's
    // series is dense on its own: a number one took is not a gap on the other.
    let instruments = table();
    let mut depth = DepthLowering::new();
    let mut orders = OrderLowering::new();

    let level = |depth: &mut DepthLowering| {
        depth
            .lower_level(
                &instruments,
                handle(),
                1,
                Side::Bid,
                Scalar::text("100.25"),
                Scalar::text("3"),
                None,
                Presence::Unknown,
            )
            .expect("lowers")
            .per_instrument_seq
    };

    let first_level = level(&mut depth);
    let added = add(&mut orders, &instruments, handle(), "100.25").expect("lowers");
    let second_level = level(&mut depth);
    let cancelled = cancel(&mut orders, &instruments, handle()).expect("lowers");

    assert_eq!((first_level, second_level), (1, 2), "the levels' series");
    assert_eq!(
        (added.per_instrument_seq, cancelled.per_instrument_seq),
        (1, 2),
        "the order messages' series"
    );
}

#[test]
fn the_order_sequence_survives_a_snapshot_and_a_reset() {
    // The series restarts only with the era. A snapshot reads it; a reset
    // leaves it. So the recovery snapshot declares the current number, and
    // the next order message takes one more, which is what a subscriber
    // rebuilding from that snapshot expects.
    let instruments = table();
    let mut lowering = OrderLowering::new();
    let mut buffer = Vec::new();

    assert_eq!(
        add(&mut lowering, &instruments, handle(), "1.00")
            .expect("lowers")
            .per_instrument_seq,
        1
    );
    assert_eq!(
        add(&mut lowering, &instruments, handle(), "1.00")
            .expect("lowers")
            .per_instrument_seq,
        2
    );

    let periodic = lowering
        .open_snapshot(&instruments, handle(), 100, 1, &mut buffer)
        .expect("held")
        .finish()
        .expect("empty");
    assert_eq!(periodic.begin.last_instrument_seq, 2);

    assert_eq!(
        cancel(&mut lowering, &instruments, handle())
            .expect("lowers")
            .per_instrument_seq,
        3,
        "the snapshot restarted the series"
    );

    lowering
        .lower_instrument_reset(&instruments, handle(), 1, Desync::UpstreamGap, 101)
        .expect("lowers");
    let recovery = lowering
        .open_snapshot(&instruments, handle(), 101, 2, &mut buffer)
        .expect("held")
        .finish()
        .expect("empty");
    assert_eq!(recovery.begin.last_instrument_seq, 3);

    assert_eq!(
        execute(&mut lowering, &instruments, handle(), "1")
            .expect("lowers")
            .per_instrument_seq,
        4,
        "the reset or its snapshot restarted the series"
    );
}
