//! The registry's reserved ranges, as a type.
//!
//! Transcribed by hand from the source registry's own table rather than derived
//! from the constructor it checks. The specification's conformance subscriber
//! grades `source_id == 0` a **must** and refuses it unconditionally, so a
//! publisher that reached the wire with one would fail conformance on every
//! quote and every trade it ever sent.
//!
//! And whose `Source ID` a message carries: its instrument's, which is its
//! shard's, so one process can publish two matching engines through one
//! lowering.

use dz_adapter_core::{
    Aggressor, ClearScope, InstrumentRef, Presence, Scalar, Side, SideUpdate, TradeFlags,
};
use dz_publisher_lowering::{DepthLowering, Instrument, InstrumentTable, Lowering, SourceId};

#[test]
fn zero_is_refused_because_the_wire_forbids_it() {
    // "Reserved. MUST NOT be used on the wire." It is also the value a
    // configuration key that was never set hands you, which is why refusing it
    // in the type matters more than documenting it.
    assert_eq!(SourceId::new(0), None);
}

#[test]
fn the_assigned_production_range_is_admitted() {
    for value in [1, 2, 500, 1023] {
        assert!(
            SourceId::new(value).is_some(),
            "{value} is an assigned production id"
        );
        assert_eq!(SourceId::new(value).map(SourceId::get), Some(value));
    }
}

#[test]
fn the_range_reserved_for_future_assignment_is_refused() {
    // A publisher using one of these is claiming an identity nobody assigned.
    // The conformance subscriber defers this half of the check to a registry it
    // may not have been given; the range itself is stated unconditionally, so it
    // is checkable without one.
    for value in [1024, 20_000, 32_767] {
        assert_eq!(SourceId::new(value), None, "{value} is not assigned");
    }
}

#[test]
fn the_private_range_is_admitted_because_publishers_may_use_it() {
    for value in [32_768, 50_000, 65_535] {
        assert!(
            SourceId::new(value).is_some(),
            "{value} is private or experimental"
        );
    }
}

#[test]
fn the_boundaries_are_where_the_table_puts_them() {
    // Written as the four transitions rather than as four memberships, because
    // an off-by-one is what this test exists to catch and a membership list
    // read from the same mental model as the code would share it.
    assert_eq!(SourceId::new(0), None);
    assert!(SourceId::new(1).is_some());
    assert!(SourceId::new(1023).is_some());
    assert_eq!(SourceId::new(1024), None);
    assert_eq!(SourceId::new(32_767), None);
    assert!(SourceId::new(32_768).is_some());
}

fn private(value: u16) -> SourceId {
    SourceId::new(value).expect("in the private range")
}

#[test]
fn each_message_carries_its_own_instruments_source_id() {
    // Two instruments on two matching engines, in one table, as one process
    // whose shards publish two engines holds them. The first admitted is the
    // one a lowering that stamped a process-wide value would copy.
    let mut instruments = InstrumentTable::new();
    let engines = [(41, private(32_768)), (42, private(32_769))];
    let handles: Vec<InstrumentRef> = engines
        .iter()
        .map(|&(instrument_id, source_id)| {
            instruments.admit(Instrument {
                instrument_id,
                source_id,
                price_exponent: -4,
                qty_exponent: -2,
                quoted_per_contract: None,
            })
        })
        .collect();

    let tob = Lowering::new();
    let mut depth = DepthLowering::new();
    let present = || SideUpdate::Present {
        px: Scalar::text("0.41"),
        qty: Scalar::text("5"),
        source_count: None,
    };

    for (&(instrument_id, source_id), &handle) in engines.iter().zip(&handles) {
        let expected = source_id.get();
        let quote = tob
            .lower_quote(&instruments, handle, 1, present(), present(), None)
            .expect("lowers");
        let tob_trade = tob
            .lower_trade(
                &instruments,
                handle,
                2,
                Scalar::text("0.41"),
                Scalar::text("2"),
                Aggressor::Buy,
                Some(9),
                None,
                TradeFlags::NONE,
            )
            .expect("lowers");
        let depth_trade = depth
            .lower_trade(
                &instruments,
                handle,
                2,
                Scalar::text("0.41"),
                Scalar::text("2"),
                Aggressor::Buy,
                Some(9),
                None,
                TradeFlags::NONE,
            )
            .expect("lowers");
        let level = depth
            .lower_level(
                &instruments,
                handle,
                3,
                Side::Bid,
                Scalar::text("0.41"),
                Scalar::text("5"),
                None,
                Presence::New,
            )
            .expect("lowers");
        let clear = depth
            .lower_clear(&instruments, handle, 4, ClearScope::BothSides)
            .expect("lowers");

        assert_eq!(quote.instrument_id, instrument_id);
        assert_eq!(quote.source_id, expected, "quote on {instrument_id}");
        assert_eq!(tob_trade.source_id, expected, "trade on {instrument_id}");
        assert_eq!(
            depth_trade.source_id, expected,
            "depth trade on {instrument_id}"
        );
        assert_eq!(level.source_id, expected, "level on {instrument_id}");
        assert_eq!(clear.source_id, expected, "clear on {instrument_id}");
        assert_eq!(
            tob_trade, depth_trade,
            "one execution is one set of bytes on both feeds, engine included"
        );
    }
}
