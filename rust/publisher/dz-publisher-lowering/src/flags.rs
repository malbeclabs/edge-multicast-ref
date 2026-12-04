//! The boundary's typed qualifiers, onto the wire's bytes.
//!
//! Each mapping is an exhaustive `const fn` from a boundary type to the
//! codec's constants. A boundary variant added without a decision here fails
//! to compile, and a bit or value the wire leaves undefined has no input that
//! reaches it.

use dz_adapter_core::Aggressor;
use dz_edge_tob::{AGGRESSOR_BUY, AGGRESSOR_SELL, AGGRESSOR_UNKNOWN};

/// The aggressor byte. Exhaustive, so a fourth case fails to compile here.
pub(crate) const fn aggressor_byte(aggressor: Aggressor) -> u8 {
    match aggressor {
        Aggressor::Unknown => AGGRESSOR_UNKNOWN,
        Aggressor::Buy => AGGRESSOR_BUY,
        Aggressor::Sell => AGGRESSOR_SELL,
    }
}
