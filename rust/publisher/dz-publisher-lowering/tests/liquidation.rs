//! `0x08 Liquidation`: lowered from the lowered `Trade`, so the join key cannot
//! disagree with it, and the design's absent values for what a venue does not
//! state.

use dz_adapter_core::{
    Aggressor, InstrumentRef, LiquidatedSide, Liquidation, LiquidationMethod, Scalar, TradeFlags,
};
use dz_edge_tob::{LiquidationMethod as WireMethod, Trade};
use dz_publisher_lowering::{DepthLowering, Instrument, InstrumentTable, Lowering, SourceId};

fn table() -> InstrumentTable {
    let mut instruments = InstrumentTable::new();
    instruments.admit(Instrument {
        instrument_id: 41,
        source_id: SourceId::new(7).expect("7 is an assigned production id"),
        price_exponent: -4,
        qty_exponent: -2,
        quoted_per_contract: None,
    });
    instruments
}

fn handle() -> InstrumentRef {
    InstrumentRef::from_admission(0)
}

fn trade(instruments: &InstrumentTable, trade_id: Option<u64>) -> Trade {
    Lowering::new()
        .lower_trade(
            instruments,
            handle(),
            1_700_000_000_000_000_000,
            Scalar::text("0.41"),
            Scalar::text("5"),
            Aggressor::Sell,
            trade_id,
            None,
            TradeFlags::NONE,
        )
        .expect("lowers")
}

fn stated() -> Liquidation<'static> {
    Liquidation {
        liquidated: LiquidatedSide::Long,
        adl: true,
        method: LiquidationMethod::Market,
        mark_px: Some(Scalar::text("0.4105")),
        user: Some([9; 20]),
    }
}

#[test]
fn a_liquidation_carries_its_trades_join_key() {
    let instruments = table();
    let trade = trade(&instruments, Some(42));
    let liquidation = Lowering::new()
        .lower_liquidation(&instruments, handle(), &trade, &stated())
        .expect("lowers");
    assert_eq!(liquidation.trade_id, 42, "Trade ID is the trade's");
    assert_eq!(liquidation.instrument_id, trade.instrument_id);
    assert_eq!(liquidation.source_id, trade.source_id);
    assert!(liquidation.annotates(&trade));
    assert_eq!(liquidation.mark_price, 4_105);
    assert_eq!(liquidation.method, WireMethod::MARKET);
    assert_eq!(
        liquidation.flags.liquidated_side(),
        dz_edge_tob::LiquidatedSide::Long
    );
    assert!(liquidation.flags.is_adl());
    assert_eq!(liquidation.liquidated_user, [9; 20]);

    // A trade the venue gave no identifier was lowered with Trade ID 0. Its
    // liquidation carries 0 too, and is not refused: the trade reaches the
    // tape either way, and its annotation with it.
    let anonymous = self::trade(&instruments, None);
    let liquidation = Lowering::new()
        .lower_liquidation(&instruments, handle(), &anonymous, &stated())
        .expect("a liquidation on a trade with no ID is sent, not refused");
    assert_eq!(liquidation.trade_id, 0);
    assert!(liquidation.annotates(&anonymous));
}

#[test]
fn both_lowerings_produce_one_liquidation() {
    // `0x08` is byte-identical across the family, so the depth channel's
    // lowering is the same function as top-of-book's.
    let instruments = table();
    let trade = trade(&instruments, Some(42));
    assert_eq!(
        Lowering::new().lower_liquidation(&instruments, handle(), &trade, &stated()),
        DepthLowering::new().lower_liquidation(&instruments, handle(), &trade, &stated()),
    );
}

#[test]
fn a_mark_price_the_exponent_cannot_state_is_refused_by_name() {
    let instruments = table();
    let trade = trade(&instruments, Some(42));
    let refused = Lowering::new()
        .lower_liquidation(
            &instruments,
            handle(),
            &trade,
            &Liquidation {
                mark_px: Some(Scalar::text("0.41055")),
                ..stated()
            },
        )
        .expect_err("five decimals at an exponent of -4");
    assert_eq!(refused.field(), Some("mark_price"));
    assert_eq!(refused.reason(), "too_precise");
}

#[test]
fn absent_mark_price_account_and_method_lower_to_the_wire_absent_values() {
    let instruments = table();
    let trade = trade(&instruments, Some(42));
    let liquidation = Lowering::new()
        .lower_liquidation(
            &instruments,
            handle(),
            &trade,
            &Liquidation {
                liquidated: LiquidatedSide::Short,
                adl: false,
                method: LiquidationMethod::default(),
                mark_px: None,
                user: None,
            },
        )
        .expect("lowers");
    assert_eq!(liquidation.mark_price, 0, "no mark price");
    assert_eq!(liquidation.liquidated_user, [0; 20], "no account");
    assert_eq!(
        liquidation.method.get(),
        0xFF,
        "an unstated method is the wire's unknown, not market"
    );
    assert_eq!(liquidation.flags.get(), 0b01, "short, not ADL");
}
