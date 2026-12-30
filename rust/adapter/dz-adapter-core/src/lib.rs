//! The boundary a venue implements, and the only crate its repository compiles
//! against.
//!
//! A venue owns two things: its upstream protocol, and its own book state
//! machine. It owns nothing else. Everything a feed specification already
//! decided — the `Instrument ID`, the `Source ID`, the `Channel ID`, the
//! sequence numbers, the fixed-point scaling, the `Update Flags` byte, the
//! `Action`, the datagram and its 1,232-byte cap — belongs to the crates above
//! this one, and **none of it is expressible through any type here**. Not as a
//! convention a venue is asked to observe: there is no parameter to pass one
//! through. The one exception is narrow, and stated below: a venue that already
//! publishes its own `Instrument ID`s may state one when it lists an
//! instrument, and never in an event.
//!
//! That is the whole design, and it comes from what the existing publishers
//! did. Every defect a fleet-wide audit found was a publisher re-deciding
//! something a specification had already decided, and the ones worth naming are
//! the ones that were bytes a venue was still allowed to author.
//!
//! **A level encoder numbered the `Action` table from `New`**, so every removal
//! went out as a `Change` carrying zero. That one reached live traffic; its
//! publisher's own design notes count it as one of two bugs that landed, and
//! both landed from the same cause — a wire value table transcribed wrongly and
//! then checked only against itself. It is fixed, and the fix was structural: a
//! test that transcribes the specification's tables as literals, which is the
//! same technique as `tests/wire_vocabularies.rs` here.
//!
//! **A scaling failure became a price of zero on the wire.** The other
//! publisher's live market-data path converts the venue's decimal through `f64`
//! and `.round()`, and takes the failure as `.unwrap_or(0)` — while the same
//! repository holds an exact, string-only, exact-or-refuse conversion that the
//! path does not call. Zero is an in-range price, and the same publisher's
//! quote sets the *updated* flag for a side it has a level for, so a conversion
//! that fails publishes a real-looking bid at nothing.
//!
//! Both are self-consistent, so both are invisible to any test that encodes and
//! then decodes. Neither is reachable from here: there is no `Action` to
//! author, and no integer at the instrument's exponent to arrive at.
//!
//! # Three properties, and what each one buys
//!
//! **No dependency but `thiserror`.** A venue inheriting our async runtime's
//! minor version, or our Prometheus client's, is a version conflict we caused.
//! The transport half of the boundary is async and inherently carries one, so
//! it lives in a different crate and a venue that does not need it does not
//! link it. `tests/dependencies.rs` fails the moment a second entry appears in
//! `[dependencies]`.
//!
//! **[`Adapter::on_payload`] is synchronous, does no I/O, and allocates
//! nothing.** This is not an ergonomic preference. It makes an adapter a pure
//! function of its input bytes and its own state, which is what lets the same
//! adapter be re-run offline over an archive of what the upstream actually
//! sent, and its output diffed against what was captured on the wire. An
//! `async fn` on this trait would pin every venue to one runtime version and
//! make that comparison impossible; both costs would be paid for nothing,
//! because the asynchronous work is the transport's.
//!
//! **Everything borrows.** An adapter reads out of the receive buffer and
//! writes into the encode buffer, and owns nothing in between.
//!
//! # What an adapter looks like
//!
//! ```
//! use dz_adapter_core::{Adapter, EventSink, ListingSink, ParseError, Payload};
//!
//! struct Quiet;
//!
//! impl Adapter for Quiet {
//!     fn message_types(&self) -> &[&'static str] {
//!         &["heartbeat"]
//!     }
//!
//!     fn poll_listings(&mut self, _out: &mut dyn ListingSink) {}
//!
//!     fn on_payload(
//!         &mut self,
//!         payload: &Payload<'_>,
//!         out: &mut dyn EventSink,
//!     ) -> Result<(), ParseError> {
//!         if payload.bytes.is_empty() {
//!             return Err(ParseError::truncated("empty payload"));
//!         }
//!         out.upstream_message("heartbeat");
//!         Ok(())
//!     }
//! }
//! ```
//!
//! Nothing else is imported, because there is nothing else to import.
//!
//! # What breaks an implementor: [`ListingSink::list_on`]
//!
//! The sink gained a **required** method, so a tag carrying it is a break for
//! an implementor and additive for a caller: a venue *calls* `ListingSink` and
//! needs no code change, while an implementor of it does — and implementors
//! outside this workspace exist, a venue's own test doubles among them.
//! The safe-looking alternative, defaulting `list_on` to `list`, would instead
//! have left an un-updated implementor admitting every instrument to
//! [`DEFAULT_SHARD`] with nothing said anywhere; that is the trade, and
//! `RELEASING.md`'s rule is that the tag message names the break.
//!
//! # What breaks an implementor: `Event::Trade`'s `liquidation`
//!
//! [`Event::Trade`] gained a field, `liquidation: Option<Liquidation>`, so
//! every venue that builds a trade adds `liquidation: None`, and every
//! destructure of one without `..` names it. That is a compile break for every
//! venue that emits trades, outside this workspace too. A new variant would
//! have been additive, and every consumer that had not learned it would have
//! sent a liquidation trade to its `_` branch: the publisher counts it
//! unroutable, so the trade would vanish from the tape in any build that had
//! not caught up. A compile error is the better failure. `venue_update_id` on
//! [`Event::Quote`] is the precedent, and the tag message names the break.
//!
//! # The one `Instrument ID` an adapter may state: [`ListingSink::list_stated`]
//!
//! A venue that already publishes stable IDs, and whose subscribers hold them,
//! may state each instrument's ID when it lists it. That is the only place an
//! `Instrument ID` crosses this boundary: an event still names an instrument by
//! the [`InstrumentRef`] the listing returned, so an adapter cannot send an
//! event for an ID that was never published. The runtime declares the mode in
//! configuration, checks every stated ID, stores it, and publishes it. The
//! method is defaulted, so no implementor breaks.
//!
//! # What breaks an implementor: [`DecodedSink::push_intent`] and [`DecodedSink::push_record`]
//!
//! The threaded model's sink gained a **required** method, so an order intent
//! can cross the queue owned. A decoder *calls* `DecodedSink`, so a threaded
//! venue that pushes no intent needs no code change and publishes the same
//! bytes. An implementor of the sink does, a venue's own test double among
//! them. A default could only drop the intent without a word, which is the
//! failure a compile error is better than: the error is where the sink's
//! decision is due. [`ThreadedAdapter::on_decoded_intent`] is defaulted to
//! forward, as `on_decoded` is, and the tag message names the break.
//!
//! [`DecodedSink::push_record`] is required for the same reason: a venue's
//! [`Record`] crosses the queue as a token, and a sink that dropped one by
//! default would hide it. [`ThreadedAdapter::on_record`] is defaulted to
//! drop, since an adapter that pushes no record never sees one.
//!
//! # A second input model: [`threaded`]
//!
//! [`Adapter::on_payload`] runs on the publisher's own loop, one payload at a
//! time. A venue whose decode is expensive, and whose payloads arrive
//! redundantly over several connections, implements [`ThreadedAdapter`]
//! instead: a [`Decoder`] per connection runs on that connection's task, and
//! only what survives the runtime's dedupe reaches the loop. It is still an
//! [`Adapter`], and still re-runnable offline, through
//! [`threaded::on_payload`]. Nothing in it is required of an inline adapter.

#![forbid(unsafe_code)]

pub mod adapter;
pub mod depth;
pub mod error;
pub mod event;
pub mod instrument;
pub mod intent;
pub mod payload;
pub mod scalar;
pub mod sink;
pub mod strike;
pub mod threaded;
pub mod tick;
pub mod timestamp;

pub use adapter::Adapter;
pub use depth::DepthBound;
pub use error::{AdapterError, ParseError};
pub use event::{
    Aggressor, CancelReason, ClearScope, Desync, Event, ExecFlags, LiquidatedSide, Liquidation,
    LiquidationMethod, OrderFlags, PerpStats, Presence, ReduceFlags, Side, SideUpdate, TradeFlags,
};
pub use instrument::{
    AssetClass, InstrumentRef, InstrumentSpec, MarketModel, PriceBound, SettleType,
};
pub use intent::{
    ActionEntry, ActionTag, CancelSchedule, Grouping, Intent, IntentKind, ModifyTarget, OrderTerms,
    OrderType, Signer, TimeInForce, TriggerRole,
};
pub use payload::{ConnectionId, DisconnectReason, Payload};
pub use scalar::Scalar;
pub use sink::{
    EventSink, ListingSink, OrderSnapshotSink, RestingOrder, SnapshotSink, UpstreamSink,
    DEFAULT_SHARD,
};
pub use strike::{Strike, StrikeBound};
pub use threaded::{
    Admission, Claim, ClaimTable, CounterGenerations, Decoded, DecodedIntent, DecodedRecord,
    DecodedSink, Decoder, Order, Record, RecordRefused, ThreadedAdapter,
};
pub use tick::{RecordedTicks, RECORDED_TICK_TAIL, TICK_INTERVAL};
pub use timestamp::VenueTimestampKind;
