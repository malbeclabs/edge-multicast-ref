//! Normalized venue events to Edge wire messages: one implementation, shared
//! by every venue.
//!
//! [`dz_adapter_core`] is the boundary a venue implements, and it is defined so
//! that nothing a feed specification already decided can cross it. This is the
//! layer that makes the other half of that statement true — the one that
//! decides all of it, once.
//!
//! What is decided here rather than by a venue:
//!
//! - **The instrument's identity.** An adapter carries a dense handle; the
//!   `Instrument ID` on the wire comes from [`InstrumentTable`], which the
//!   reference-data owner populates. A handle that resolves to nothing is
//!   refused where the refusal can be counted, rather than resolving to
//!   whatever instrument now occupies that slot.
//! - **Fixed-point scaling.** One conversion, exact or refused, never rounded,
//!   with the three failure modes kept apart because each is a different
//!   operator action. See [`scale`].
//! - **`Update Flags`.** Derived from the pair of sides, where the *updated*
//!   and *gone* bits of a side are mutually exclusive. See
//!   [`Lowering::lower_quote`].
//! - **`Action`.** Derived from the quantity and a hint: zero is a removal and
//!   nothing else can be. See [`DepthLowering::lower_level`], and the shipped
//!   defect it is aimed at.
//! - **`Per-Instrument Seq`.** The runtime's counter, stamped here and nowhere
//!   else, which is also the join key an offline re-lowering diffs on. Each
//!   depth feed's lowering owns its own series: market by price stamps
//!   `LevelUpdate` and `BookClear`, market by order stamps `OrderAdd`,
//!   `OrderCancel`, `OrderExecute` and `OrderReduce`, and nothing else takes a
//!   number. See
//!   [`PerInstrumentSeq`] and [`OrderLowering`].
//! - **Order flags, cancel reasons, execution flags and reduction flags**, from
//!   the boundary's
//!   booleans and enums, each through an exhaustive mapping to the codec's
//!   constants, so a reserved bit has no input that reaches it.
//! - **Trade qualifiers and the aggressor byte**, from the boundary's booleans
//!   and its three-case enum, so a bit nobody defined has no way to be set.
//! - **The `Source ID`**, the instrument's shard's, checked once against the
//!   registry's reserved ranges and set at admission rather than passed as a
//!   `u16` per message. See [`SourceId`] and [`Instrument::source_id`]. An
//!   account-wide intent names no instrument, so it takes the `Source ID` of
//!   the shard it is sent on, which the runtime passes.
//! - **Order-intent's `Event Flags`**, every bit derived from the field it
//!   describes: a signer, a vault, a client order ID or a target present, a
//!   fallback action tag, reduce-only and a trigger's role. And **the
//!   unused-field rule**: every field whose condition is not met is written
//!   as zero here, and never by an adapter. The codec refuses, at the push,
//!   a message where this got it wrong. See [`lower_intent`].
//!
//! # Why this is not part of the runtime
//!
//! The recorder answers *did the publisher publish what the venue said?* by
//! re-running a venue's adapter offline over an archive of what its upstream
//! actually sent, lowering the result with **this** code, and diffing against
//! the messages decoded from the multicast capture. That comparison is only
//! evidence if both sides lower identically, so the lowering must be linkable
//! without the runtime's egress socket, signal handling or async runtime.
//! Hence a crate of its own.
//!
//! # Scope
//!
//! Top-of-book (`0x03`, `0x04`, `0x08`), market by price (`0x40`, `0x41`, and
//! the three snapshot messages) and market by order (`0x10`, `0x11`, `0x12`,
//! and its own three snapshot messages) are here, with `0x13 BatchBoundary`
//! for both depth feeds. So is order-intent (`0x30` to `0x34`), whose
//! messages carry no sequence and need no state, so its lowering is one free
//! function that returns its refusal for the caller to count. So is
//! perp-stats (`0x30` on its own feed, told apart from `OrderNew` by the
//! magic), with two differences. Its rates and notional scale at exponents
//! the specification fixes, not the instrument's. And a value that does not
//! convert is published as the wire's unavailable and named beside the
//! message, rather than refusing it. See [`lower_perp_stats`].

#![forbid(unsafe_code)]

pub mod batch;
pub mod contract;
pub mod depth;
pub mod error;
mod flags;
pub mod instrument;
pub mod intent;
pub mod liquidation;
pub mod order;
pub mod order_snapshot;
pub mod perp_stats;
mod reset;
pub mod scale;
pub mod seq;
pub mod snapshot;
pub mod source;
pub mod tob;
pub mod trade;

pub use batch::lower_batch_boundary;
pub use contract::ContractSize;
pub use depth::DepthLowering;
pub use error::{LoweringError, OrderLoweringError};
pub use instrument::{Instrument, InstrumentTable};
pub use intent::{lower_intent, IntentMessage};
pub use order::OrderLowering;
pub use order_snapshot::{OrderSnapshot, OrderSnapshotFramer};
pub use perp_stats::{lower_perp_stats, FieldRefusals, LoweredPerpStats};
pub use scale::{price_at, price_for, qty_at, qty_for};
pub use seq::PerInstrumentSeq;
pub use snapshot::{Snapshot, SnapshotFramer};
pub use source::SourceId;
pub use tob::Lowering;
