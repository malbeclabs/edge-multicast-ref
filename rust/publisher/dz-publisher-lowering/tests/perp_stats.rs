//! Perp-stats: each field lowered on its own, at its own exponent.
//!
//! A value that does not convert is published as the wire's unavailable and
//! named in `refused`; the message is still sent. These tests hold that rule
//! field by field, and hold the fixed exponents to being fixed. The golden
//! vectors are in `tests/golden.rs`.

use core::num::{NonZeroU64, NonZeroU8};

use dz_adapter_core::{InstrumentRef, PerpStats, Scalar};
use dz_edge_core::fixed_point::ScaleError;
use dz_publisher_lowering::{
    lower_perp_stats, FieldRefusals, Instrument, InstrumentTable, LoweringError, SourceId,
};

fn source_id() -> SourceId {
    SourceId::new(2).expect("2 is an assigned production id")
}

fn table_at(price_exponent: i8, qty_exponent: i8) -> InstrumentTable {
    let mut instruments = InstrumentTable::new();
    instruments.admit(Instrument {
        instrument_id: 1,
        source_id: source_id(),
        price_exponent,
        qty_exponent,
        quoted_per_contract: None,
    });
    instruments
}

fn handle() -> InstrumentRef {
    InstrumentRef::from_admission(0)
}

/// Every value stated, each exact at price `-4` and quantity `-2`.
fn stated() -> PerpStats<'static> {
    let mut stats = PerpStats::fetched_at(1_700_000_000_000_000_013);
    stats.funding_interval_hours = NonZeroU8::new(8);
    stats.mark_px = Some(Scalar::text("1000.025"));
    stats.oracle_px = Some(Scalar::text("1000.01"));
    stats.mid_px = Some(Scalar::text("1000.00"));
    stats.prev_day_px = Some(Scalar::text("980.00"));
    stats.impact_bid_px = Some(Scalar::text("999.90"));
    stats.impact_ask_px = Some(Scalar::text("1000.10"));
    stats.open_interest = Some(Scalar::text("12345.67"));
    stats.day_base_volume = Some(Scalar::text("76543.21"));
    stats.day_notional_volume = Some(Scalar::text("987654321.01"));
    stats.funding = Some(Scalar::text("0.0000125"));
    stats.predicted_funding = Some(Scalar::text("-0.00000625"));
    stats.premium = Some(Scalar::text("-0.00031"));
    stats.next_funding_ts_ns = NonZeroU64::new(1_700_003_600_000_000_000);
    stats
}

/// Each refusal as its field and its reason, in the order `refused` holds
/// them.
fn named(refused: &FieldRefusals) -> Vec<(Option<&'static str>, &'static str)> {
    refused.iter().map(|r| (r.field(), r.reason())).collect()
}

#[test]
fn a_notional_finer_than_a_cent_is_published_unavailable_and_named() {
    let mut stats = stated();
    stats.day_notional_volume = Some(Scalar::text("1.001"));
    let instruments = table_at(-4, -2);

    let lowered = lower_perp_stats(&instruments, handle(), &stats)
        .expect("a field that does not convert does not refuse the message");
    let whole = lower_perp_stats(&instruments, handle(), &stated()).expect("held");

    // The one field is the wire's unavailable, and every other is as stated.
    let mut expected = whole.message;
    expected.day_notional_volume_raw = 0;
    assert_eq!(lowered.message, expected);

    assert_eq!(
        lowered.refused.iter().collect::<Vec<_>>(),
        vec![LoweringError::Scale {
            field: "day_notional_volume",
            source: ScaleError::TooPrecise { beyond: 1 },
        }]
    );
    assert_eq!(
        named(&lowered.refused),
        vec![(Some("day_notional_volume"), "too_precise")]
    );
}

#[test]
fn a_mid_between_two_ticks_is_published_unavailable_and_named() {
    // A price refuses at the instrument's exponent, as every price does, but
    // here the message is still sent: the mid alone is unavailable.
    let mut stats = stated();
    stats.mid_px = Some(Scalar::text("1000.00005"));
    let instruments = table_at(-4, -2);

    let lowered = lower_perp_stats(&instruments, handle(), &stats)
        .expect("a field that does not convert does not refuse the message");
    let whole = lower_perp_stats(&instruments, handle(), &stated()).expect("held");

    let mut expected = whole.message;
    expected.mid_price_raw = 0;
    assert_eq!(lowered.message, expected);
    assert_eq!(
        lowered.refused.iter().collect::<Vec<_>>(),
        vec![LoweringError::Scale {
            field: "mid_price",
            source: ScaleError::TooPrecise { beyond: 1 },
        }]
    );
}

#[test]
fn an_open_interest_finer_than_the_quantity_exponent_is_published_unavailable_and_named() {
    // A quantity refuses at the instrument's quantity exponent, and only the
    // open interest goes unavailable.
    let mut stats = stated();
    stats.open_interest = Some(Scalar::text("12345.678"));
    let instruments = table_at(-4, -2);

    let lowered = lower_perp_stats(&instruments, handle(), &stats)
        .expect("a field that does not convert does not refuse the message");
    let whole = lower_perp_stats(&instruments, handle(), &stated()).expect("held");

    let mut expected = whole.message;
    expected.open_interest_raw = 0;
    assert_eq!(lowered.message, expected);
    assert_eq!(
        lowered.refused.iter().collect::<Vec<_>>(),
        vec![LoweringError::Scale {
            field: "open_interest",
            source: ScaleError::TooPrecise { beyond: 1 },
        }]
    );
}

#[test]
fn two_refused_fields_are_two_refusals() {
    // The runtime counts each refusal, so two refused fields count two, in
    // wire order: the notional at offset 84 before the funding rate at 92.
    let mut stats = stated();
    stats.funding = Some(Scalar::text("0.0000000000001"));
    stats.day_notional_volume = Some(Scalar::text("-5.00"));

    let lowered = lower_perp_stats(&table_at(-4, -2), handle(), &stats).expect("held");
    assert_eq!(lowered.message.funding_raw, 0);
    assert_eq!(lowered.message.day_notional_volume_raw, 0);
    assert_eq!(
        named(&lowered.refused),
        vec![
            (Some("day_notional_volume"), "malformed"),
            (Some("funding"), "too_precise"),
        ]
    );
}

#[test]
fn a_rate_is_scaled_at_minus_twelve_whatever_the_instruments_exponent() {
    // At `-8` the instrument's own exponent would read `0.0000125` as 1,250,
    // and at `-2` it would refuse it. The spec fixes the rate's exponent, so
    // neither definition changes it.
    for price_exponent in [-2, -8] {
        let lowered = lower_perp_stats(&table_at(price_exponent, -2), handle(), &{
            let mut stats = PerpStats::fetched_at(1);
            stats.funding = Some(Scalar::text("0.0000125"));
            stats.predicted_funding = Some(Scalar::fixed(-625, -8));
            stats.premium = Some(Scalar::text("-0.00031"));
            stats
        })
        .expect("held");
        assert!(lowered.refused.is_empty(), "{:?}", lowered.refused);
        assert_eq!(
            (
                lowered.message.funding_raw,
                lowered.message.predicted_funding_raw,
                lowered.message.premium_raw,
            ),
            (12_500_000, -6_250_000, -310_000_000),
            "price exponent {price_exponent}"
        );
    }
}

#[test]
fn an_unknown_instrument_refuses_the_whole_message() {
    // There is no Instrument ID to publish under, so nothing is sent.
    let empty = InstrumentTable::new();
    assert_eq!(
        lower_perp_stats(&empty, handle(), &stated()),
        Err(LoweringError::UnknownInstrument)
    );
}

#[test]
fn field_refusals_is_a_fixed_array() {
    // One slot per scaled field, held inline, so lowering a message allocates
    // nothing however many fields refuse.
    assert_eq!(
        core::mem::size_of::<FieldRefusals>(),
        12 * core::mem::size_of::<Option<LoweringError>>()
    );
}
