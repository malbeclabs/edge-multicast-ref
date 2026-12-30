//! The second input model: decode on each connection, apply on the loop.
//!
//! An [`Adapter`] maps a payload inline, on the publisher's own loop, and that
//! is the right model for a cheap decode. It is the wrong one for a venue whose
//! payload is text that is expensive to decode, delivered redundantly over
//! several connections at a high rate: every copy is decoded on one core, and
//! most copies are found to be duplicates only after the work is done.
//!
//! A [`ThreadedAdapter`] splits [`Adapter::on_payload`] in two.
//!
//! - **[`Decoder::decode`] runs on the connection's own task**, one decoder per
//!   connection, in parallel with the others. It turns a payload into owned
//!   [`Event<'static>`](Event)s, each tagged with an [`Order`], and owned
//!   [`Intent<'static>`](Intent)s, and may drop a copy another connection
//!   already claimed before it has paid for the rest of the decode.
//! - **[`ThreadedAdapter::on_decoded`] runs on the publisher loop**, serially,
//!   for every event that survived the runtime's dedupe. An adapter holding a
//!   book suppresses an unchanged quote here, as it would in `on_payload`.
//!   [`ThreadedAdapter::on_decoded_intent`] runs there too, for every intent.
//!
//! Nothing a specification decided moves into the decode stage: a decoder
//! produces the same events an adapter produces today.
//!
//! # Dedupe has two stages, and the runtime owns both, except for an intent
//!
//! - **The connection stage, for [`Order::Supersedes`] only.** A decoder reads
//!   the instrument and the key first and calls [`ClaimTable::claim`]. A lost
//!   claim is a copy some connection has already delivered, so the decoder calls
//!   [`DecodedSink::duplicate`] and stops, before parsing the prices.
//! - **The loop stage, the authority.** Two claims can reach the queue in the
//!   other order — A claims 10, B claims 11, and B's event is dequeued first —
//!   so the loop repeats the check against the last key it applied and drops
//!   anything not above it. [`Order::Identity`] is checked only here, against a
//!   bounded window, because a point event is not superseded by a later one.
//!   [`Dedupe`] is that stage, and the inline helper runs the same one.
//!
//! A venue that restarts an instrument's counter would leave a newest-wins key
//! below its own high-water mark for good. [`CounterGenerations`] is the decoder's way
//! out: a generation it advances when it judges a restart, carried in the key, which
//! both stages then order correctly.
//!
//! **An intent's dedupe is the adapter's.** No rule here fits it: an action
//! tag is a hash, not a key that grows, so `Order::Identity` would drop it as
//! late once its window let one go; the venue's identity is wider than a
//! `u64`; an account-wide intent has no instrument to key on; and the loop
//! stage runs after the signer recovery that dedupe exists to save. So the
//! adapter computes the venue's full-precision identity for an action, claims
//! it once in a table whose handle [`ThreadedAdapter::decoder`] gives every
//! decoder, calls [`DecodedSink::duplicate`] on a lost claim before the
//! recovery, and forgets claims by the venue's stated time. The runtime
//! applies every intent it is handed, under [`Order::None`].
//!
//! # Quotes, trades, order intents and venue records, and no text
//!
//! [`DecodedSink::push`] carries [`Event::Quote`] and [`Event::Trade`], a
//! trade's liquidation with it, as one event. [`DecodedSink::push_intent`]
//! carries an order intent, which is a point event like a trade, not a delta.
//! [`DecodedSink::push_record`] carries a venue's own [`Record`]: see below.
//! A
//! [`Event::Level`] or [`Event::Clear`] is a delta, and so is each order event,
//! [`Event::OrderAdd`], [`Event::OrderCancel`], [`Event::OrderExecute`] and
//! [`Event::OrderReduce`]. Two
//! connections' deltas reordered on a queue corrupt a book while every
//! per-connection check passes, which no first-copy floor can prevent, and no
//! [`Order`] applies a delta exactly once and in order: a dropped add is a lost
//! order, and a redundant upstream under [`Order::None`] adds each order twice.
//! The loop half still may emit order events, from `on_decoded` or `on_tick`,
//! because nothing reorders them there; only the queue refuses them. An
//! [`Event::Intent`] pushed with `push` is refused too, for another reason:
//! it borrows its [`Intent`], and an owned event cannot hold a reference
//! built at run time. So an intent crosses as the struct itself, by value,
//! through `push_intent`, under [`Order::None`] only. An
//! [`Event::PerpStats`] never crosses: it borrows its struct too, and a
//! polled feed is one payload a poll, with nothing to decode in parallel. A
//! [`Scalar::Text`] is the expensive half of the decode left undone, and an
//! owned event cannot borrow the payload it came from anyway. Each is refused
//! at its push: the event or the intent is dropped and the payload is counted
//! as a parse error. See [`carried`] and [`carried_intent`].
//!
//! # A venue record, for events that come out of state on the loop
//!
//! A venue that joins rows across connections has no event to push from a
//! decode: its events exist only once the join has run. So its decoder
//! decodes each row into storage of its own, such as a ring per connection,
//! and pushes a [`Record`], a token naming the row.
//! [`ThreadedAdapter::on_record`] gets it on the loop, in its connection's
//! push order among that connection's events and intents, with no dedupe,
//! and may emit any event there, a delta included: nothing reorders what the
//! loop emits.
//!
//! **A record is valid only until `on_record` returns.** Then its slot is
//! the decoder's again, and a row the loop still needs is moved out first.
//! The runtime makes the slot safe to reuse with a bound: when `decode`
//! starts, fewer than [`RECORDS_IN_FLIGHT`] of its connection's records are
//! pushed and not yet applied, and one payload pushes at most
//! [`RECORDS_PER_PAYLOAD`].
//!
//! **So `RECORDS_IN_FLIGHT + RECORDS_PER_PAYLOAD` slots per connection cover
//! the worst case.** A decode starts with up to `RECORDS_IN_FLIGHT - 1` slots
//! unapplied and fills `RECORDS_PER_PAYLOAD` more. Then the next record is
//! refused, and the decoder has already written it into one slot past those,
//! since it writes a slot before it pushes. A ring one slot smaller writes
//! that refused row over the oldest unapplied one. A decoder that never
//! pushes more than one record per payload is never refused and needs
//! `RECORDS_IN_FLIGHT`. A decoder finishes writing a slot, and drops any
//! guard on it, before it pushes: under [`Inline`], `push_record` runs
//! `on_record` at once.
//!
//! # A threaded adapter is also an inline one
//!
//! [`on_payload`] runs a decode and then `on_decoded` in place, through the
//! same [`Dedupe`], and `on_decoded_intent` for each intent and `on_record`
//! for each record, with no dedupe, as the loop calls them. [`Inline`] keeps
//! a decoder per connection for it. An implementation's
//! [`Adapter::on_payload`] calls it, so the recorder's
//! re-lowering, a test and a single-connection deployment drive the same code
//! serially and replay stays a diff:
//!
//! ```
//! use dz_adapter_core::threaded::{ClaimTable, DecodedSink, Decoder, Inline, Order, ThreadedAdapter};
//! use dz_adapter_core::{
//!     Adapter, ConnectionId, Event, EventSink, InstrumentRef, ListingSink, ParseError, Payload,
//!     Scalar, SideUpdate,
//! };
//!
//! /// Payloads of the form `<instrument>:<update id>:<bid in cents>`.
//! struct Quotes {
//!     inline: Option<Inline>,
//! }
//!
//! struct QuoteDecoder {
//!     claims: ClaimTable,
//! }
//!
//! impl Decoder for QuoteDecoder {
//!     fn decode(
//!         &mut self,
//!         payload: &Payload<'_>,
//!         out: &mut dyn DecodedSink,
//!     ) -> Result<(), ParseError> {
//!         let text = std::str::from_utf8(payload.bytes).map_err(|_| ParseError::malformed("utf-8"))?;
//!         let mut fields = text.split(':');
//!         let mut next = |what| {
//!             fields
//!                 .next()
//!                 .and_then(|field| field.parse::<u64>().ok())
//!                 .ok_or(ParseError::malformed(what))
//!         };
//!         let instrument = InstrumentRef::from_admission(next("instrument")? as u32);
//!         let update = next("update")?;
//!         out.upstream_message("quote");
//!         // Claimed before the expensive part, so a copy another connection
//!         // has already delivered costs no more than this.
//!         if !self.claims.claim(instrument, update) {
//!             out.duplicate();
//!             return Ok(());
//!         }
//!         let bid = next("bid")? as i64;
//!         out.push(
//!             Event::Quote {
//!                 instrument,
//!                 source_ts_ns: 0,
//!                 bid: SideUpdate::Present {
//!                     px: Scalar::fixed(bid, -2),
//!                     qty: Scalar::fixed(1, 0),
//!                     source_count: None,
//!                 },
//!                 ask: SideUpdate::Gone,
//!                 // The venue's own counter, so it goes on the wire too.
//!                 venue_update_id: Some(update),
//!             },
//!             Order::Supersedes(update),
//!         );
//!         Ok(())
//!     }
//! }
//!
//! impl ThreadedAdapter for Quotes {
//!     fn decoder(&self, _conn: ConnectionId, claims: ClaimTable) -> Box<dyn Decoder> {
//!         Box::new(QuoteDecoder { claims })
//!     }
//! }
//!
//! impl Adapter for Quotes {
//!     fn message_types(&self) -> &[&'static str] {
//!         &["quote"]
//!     }
//!
//!     fn poll_listings(&mut self, _out: &mut dyn ListingSink) {}
//!
//!     /// The inline model: the same decode, the same dedupe, in place.
//!     fn on_payload(
//!         &mut self,
//!         payload: &Payload<'_>,
//!         out: &mut dyn EventSink,
//!     ) -> Result<(), ParseError> {
//!         // Taken out and put back, because `Inline` borrows the adapter it
//!         // is held by. Allocates only on the first payload.
//!         let mut inline = self.inline.take().unwrap_or_default();
//!         let result = inline.on_payload(self, payload, out);
//!         self.inline = Some(inline);
//!         result
//!     }
//! }
//! ```

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use crate::adapter::Adapter;
use crate::error::ParseError;
use crate::event::{Event, SideUpdate};
use crate::instrument::InstrumentRef;
use crate::intent::{Intent, IntentKind, OrderTerms, OrderType};
use crate::payload::{ConnectionId, Payload};
use crate::scalar::Scalar;
use crate::sink::EventSink;

/// An adapter whose decode can run off the publisher loop.
///
/// Composed with `Venue::threaded` rather than `Venue::new`, which is the whole
/// of how a runtime knows to drive it this way. Everything else about it is an
/// [`Adapter`]: its listings, its connect and disconnect callbacks, its upstream
/// writes and its snapshots are called exactly as they are for an inline one,
/// under the lock that already serialises an adapter.
///
/// [`Adapter::on_payload`] is still required, and an implementation writes it
/// with [`on_payload`] or [`Inline`]: see the module documentation. A runtime
/// driving the threaded model never calls it.
///
/// # Connection callbacks are ordered against a connection's events
///
/// [`Adapter::on_disconnected`] runs on the publisher loop, behind everything
/// its connection pushed: by the time it is called, every event, intent and
/// record of that session has been applied or dropped by the dedupe. A reconnect
/// waits until the loop has taken all of it, so [`Adapter::on_connected`],
/// which still runs on the connection's task because it writes upstream,
/// comes after that `on_disconnected` and before any event of the new
/// session. So an adapter sees one connection's events, its disconnect, its
/// reconnect and its new events in that order, as it does inline, and may
/// reset that connection's state in `on_disconnected`. Across connections
/// there is still no order.
///
/// A guard exit, and a shutdown drain its deadline cuts off, publish no more,
/// and still call `on_disconnected` for every connection that ended before
/// them, so every `on_connected` keeps exactly one `on_disconnected`. A
/// shutdown itself calls none, as inline.
pub trait ThreadedAdapter: Adapter {
    /// One decoder per connection, built once at startup and kept across
    /// reconnects. It runs on that connection's task.
    ///
    /// `claims` is shared by every connection's decoder: it is how one learns
    /// that another has already delivered an update. See [`ClaimTable`].
    fn decoder(&self, conn: ConnectionId, claims: ClaimTable) -> Box<dyn Decoder>;

    /// One decoded event that survived dedupe, on the publisher loop.
    ///
    /// Defaulted to forward. An adapter holding a book suppresses an unchanged
    /// quote here, as it does in `on_payload` today. Called in the order the
    /// events are applied: per connection, the order they were pushed; across
    /// connections, none; per instrument under [`Order::Supersedes`],
    /// increasing. An event is never applied after its own session's
    /// `on_disconnected`, nor after the connection's next `on_connected`. See
    /// the trait documentation.
    ///
    /// `out` is already scoped to `decoded`'s own payload, so what this emits
    /// is measured from [`Decoded::recv_ts_ns`]. **An adapter that releases
    /// an event it held from an earlier payload scopes it to that payload's
    /// stamp**, with [`EventSink::payload_scope`], before emitting it, or the
    /// hold is measured as venue-to-receive latency. The runtime puts
    /// `decoded`'s own scope back when this returns, so the next event is
    /// unaffected; an adapter that emits more of `decoded`'s own after a held
    /// one scopes back to `decoded.recv_ts_ns` itself. Under the threaded
    /// runtime a scope neither splits nor sends a datagram. The inline driver
    /// ignores the call, so there a released event is measured from the
    /// payload that released it.
    fn on_decoded(&mut self, decoded: &Decoded, out: &mut dyn EventSink) {
        out.event(decoded.event);
    }

    /// One decoded order intent, on the publisher loop.
    ///
    /// Defaulted to forward, as [`on_decoded`](Self::on_decoded) is. Called
    /// for every intent a decoder pushed, in push order, with no dedupe: the
    /// runtime holds no identity rule for an intent, so the adapter dedupes in
    /// its decoder, before it pushes. Interleaved with `on_decoded` in the
    /// order the decoder pushed the two kinds. `out` is scoped to
    /// `decoded`'s own payload, as for `on_decoded`, and the same rules hold
    /// for an intent the adapter holds and releases later.
    fn on_decoded_intent(&mut self, decoded: &DecodedIntent, out: &mut dyn EventSink) {
        out.event(Event::Intent(&decoded.intent));
    }

    /// One venue record, on the publisher loop, in its connection's push
    /// order.
    ///
    /// Defaulted to drop: an adapter whose decoders push no record never
    /// sees one. Called for every record a decoder pushed, with no dedupe,
    /// interleaved with `on_decoded` and `on_decoded_intent` in the order
    /// the decoder pushed them. Never after its connection's
    /// `on_disconnected`, as for an event. **The record is valid only until
    /// this returns**: its slot is the decoder's again after, so a row the
    /// adapter still needs, such as one a join waits on, is moved out here.
    /// See the module documentation.
    ///
    /// May emit any event, a delta included, as `on_decoded` and `on_tick`
    /// may. `out` is scoped to `decoded`'s own payload, and the rule
    /// [`on_decoded`](Self::on_decoded) states for an event held from an
    /// earlier payload holds here too. An
    /// [`EventSink::upstream_message`] here is counted on
    /// `dz_publisher_ingress_messages_total` under `decoded.connection`, so
    /// a venue that knows a row's type only from its own state counts the
    /// row here rather than in `decode`. A row is counted in one place or
    /// the other.
    fn on_record(&mut self, decoded: &DecodedRecord, out: &mut dyn EventSink) {
        let _ = (decoded, out);
    }
}

/// One connection's decode.
///
/// Runs on a connection task. The rule [`Adapter::on_payload`] states holds
/// here too: no blocking, no I/O, no allocation per payload, and a pure function
/// of the payload, the decoder's own state and read-mostly shared state — a
/// [`ClaimTable`] is the shared state it is meant to read.
///
/// # A decoder is never ticked
///
/// [`Adapter::on_tick`] reaches the loop half, never a decoder. So a decoder
/// that held rows across payloads, waiting for time to close them, would wait
/// for ever on a quiet connection. A unit of work that ends by time is held in
/// the loop half, fed by [`ThreadedAdapter::on_decoded`], and closed in
/// `on_tick`.
///
/// # One decoder per connection; a pool lives inside it
///
/// The runtime runs one decoder per connection and never two, because two
/// decoders' pushes for one connection would interleave and need a reorder
/// stage to undo. A venue whose one connection needs more than one thread,
/// such as a signer recovery for each of hundreds of intents in a payload,
/// runs a pool inside its decoder. The runtime relies on three things:
/// `decode` returns only after it has pushed every intent of the payload, in
/// publication order; the pool and its buffers are built in
/// [`ThreadedAdapter::decoder`], not per payload; and the pool's threads are
/// the venue's, outside `[ingress] decode_threads`. While `decode` waits on
/// its pool it holds its worker thread, which is the one wait allowed here,
/// and a full queue still holds the next receive.
pub trait Decoder: Send {
    /// One upstream payload in; zero or more owned events out.
    ///
    /// # Errors
    ///
    /// [`ParseError`], counted under its reason exactly as `on_payload`'s is.
    /// One error ends this payload and nothing else.
    fn decode(
        &mut self,
        payload: &Payload<'_>,
        out: &mut dyn DecodedSink,
    ) -> Result<(), ParseError>;
}

/// Where a [`Decoder`] writes.
pub trait DecodedSink {
    /// Name the upstream message type just recognised, before what it produced.
    ///
    /// The same call, counted the same way, as
    /// [`EventSink::upstream_message`]: once per upstream message, and before
    /// its events. Under the threaded model it is counted at decode, so the
    /// rate it shows is arrival rather than drain.
    fn upstream_message(&mut self, message_type: &'static str);

    /// Emit one event, and say how the runtime dedupes it across connections.
    ///
    /// Only [`Event::Quote`] and [`Event::Trade`], and no [`Scalar::Text`] in
    /// either. Anything else, a level, a clear or an order event, is dropped
    /// and the payload is counted as a parse error: see [`carried`] for why.
    /// An order intent is pushed owned, with
    /// [`push_intent`](Self::push_intent).
    fn push(&mut self, event: Event<'static>, order: Order);

    /// Emit one order intent, owned.
    ///
    /// Only [`Order::None`]: the runtime holds no identity rule for an
    /// intent, and the adapter dedupes before it pushes. Applied in push
    /// order, interleaved with [`push`](Self::push)'s events, by
    /// [`ThreadedAdapter::on_decoded_intent`]. No [`Scalar::Text`] anywhere
    /// in it. Anything else is dropped and the payload is counted as a parse
    /// error: see [`carried_intent`].
    ///
    /// By value, because an [`Event::Intent`] borrows its struct and a queued
    /// event borrows nothing. Not defaulted: a default could only drop the
    /// intent without a word, so a sink outside this workspace states what it
    /// does with one.
    fn push_intent(&mut self, intent: Intent<'static>, order: Order);

    /// Push a venue record. The loop calls [`ThreadedAdapter::on_record`]
    /// for it, in this connection's push order, with no dedupe.
    ///
    /// # Errors
    ///
    /// [`RecordRefused`] past [`RECORDS_PER_PAYLOAD`] records in one
    /// payload. The refused record is not queued, and the records the payload
    /// pushed before it stay queued and are applied. The decoder returns the
    /// refusal as its payload's [`ParseError`], with `?`, and the payload is
    /// counted as one parse error. So a venue's storage advances its write
    /// index only on `Ok`, or it gets ahead of the tokens. The refused record
    /// is already written into the slot after the payload's last one, so the
    /// worst case is `RECORDS_IN_FLIGHT + RECORDS_PER_PAYLOAD` slots: see the
    /// module documentation.
    ///
    /// Not defaulted: a default could only drop the record, and a sink that
    /// drops without a word is a test that passes for the wrong reason. A
    /// test sink that never sees one can `unreachable!()`.
    fn push_record(&mut self, record: Record) -> Result<(), RecordRefused>;

    /// A copy dropped by a lost claim, before it was fully decoded.
    ///
    /// Counted on `dz_publisher_ingress_duplicates_total`, with the copies the
    /// loop drops. A decoder that does not claim never calls it.
    fn duplicate(&mut self);

    /// A claim lost to a key from a newer generation, which this decoder did
    /// not adopt: [`Claim::LostToNewerGeneration`]. Called beside
    /// [`duplicate`](Self::duplicate).
    ///
    /// Counted on the proposed
    /// `dz_publisher_ingress_claims_lost_to_newer_generation_total`. A few are
    /// late copies around a restart; a steady rate is a decoder stuck a
    /// generation behind. Defaulted, so a sink that counts nothing need not.
    fn lost_to_newer_generation(&mut self) {}
}

/// How the runtime dedupes one event across connections.
///
/// `#[non_exhaustive]`, so that a third rule does not break an implementation
/// that matches on this one. A decoder constructs these and does not need to
/// match.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Order {
    /// No cross-connection identity. Forwarded as delivered.
    ///
    /// The only order an intent is pushed under. Its dedupe is the adapter's,
    /// claimed in the decoder by the venue's own identity for the action:
    /// see [`DecodedSink::push_intent`].
    None,
    /// State: a strictly increasing per-instrument key, newest wins.
    ///
    /// The key is the venue's own update number for the instrument, which every
    /// connection carrying it states identically. An event whose key is not
    /// above the last one applied for its instrument is a duplicate or a stale
    /// copy and is dropped.
    Supersedes(u64),
    /// A point event: each key once per instrument, inside a window.
    ///
    /// The key is the venue's own identity for the event — a trade ID. The
    /// window is the last [`IDENTITY_WINDOW`] keys applied for the
    /// instrument, in any order. A key at or below the highest one the window
    /// has let go is **late** and dropped, as a consumer drops a trade ID
    /// below its own window, rather than applied a second time. So the key
    /// should grow with time: a venue whose identities do not would have a
    /// new event below that bound dropped as late.
    Identity(u64),
}

/// One decoded event, as the publisher loop applies it.
///
/// Fields rather than accessors, and not `#[non_exhaustive]`, so that a venue's
/// own tests can build one to drive [`ThreadedAdapter::on_decoded`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Decoded {
    /// The event, owned: it borrows nothing from the payload it came from.
    pub event: Event<'static>,
    /// How it was deduped.
    pub order: Order,
    /// The connection that delivered it.
    pub connection: ConnectionId,
    /// [`Payload::recv_ts_ns`] of the payload it was decoded from.
    pub recv_ts_ns: u64,
}

/// One decoded order intent, as the publisher loop applies it.
///
/// Public fields, and not `#[non_exhaustive]`, for the reason [`Decoded`]
/// has them: a venue's own tests build one to drive
/// [`ThreadedAdapter::on_decoded_intent`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DecodedIntent {
    /// The intent, owned, with no [`Scalar::Text`] in it.
    pub intent: Intent<'static>,
    /// [`Order::None`], the only order [`carried_intent`] accepts.
    pub order: Order,
    /// The connection that delivered it.
    pub connection: ConnectionId,
    /// [`Payload::recv_ts_ns`] of the payload it was decoded from.
    pub recv_ts_ns: u64,
}

/// A venue's own decoded record, by reference: the venue keeps what it
/// decoded, and the runtime carries this token to the loop.
///
/// The venue chooses what the token means. The intended use is an index into
/// storage the decoder fills and the loop reads, such as a ring per
/// connection whose slots keep their capacity. Nothing in it is checked.
/// See the module documentation for how long the row it names is valid.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Record(pub u64);

/// A record and where it came from, as the publisher loop applies it.
///
/// Public fields, and not `#[non_exhaustive]`, for the reason [`Decoded`]
/// has them: a venue's own tests build one to drive
/// [`ThreadedAdapter::on_record`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DecodedRecord {
    /// The venue's token.
    pub record: Record,
    /// The connection that delivered it.
    pub connection: ConnectionId,
    /// [`Payload::recv_ts_ns`] of the payload it was decoded from.
    pub recv_ts_ns: u64,
}

/// A connection receives only while fewer than this many of its records are
/// pushed and not yet applied.
///
/// Checked before each receive, so when [`Decoder::decode`] starts at most
/// `RECORDS_IN_FLIGHT - 1` of its connection's records are in flight. A
/// connection at the bound waits, as it waits on a full queue: it stops
/// reading and the transport pushes back. 4,096 is about 110 ms of the
/// busiest file the Hyperliquid book publisher tails, at its recorded peak
/// hour. A constant, as the runtime's queue depth is: a bound that is
/// backpressure and not loss decides how long a burst may be, not whether
/// anything is dropped.
pub const RECORDS_IN_FLIGHT: usize = 4_096;

/// The most records one payload may push. The next is refused with
/// [`RecordRefused`].
///
/// Far above one row per payload, the case every transport here has, and far
/// below [`RECORDS_IN_FLIGHT`]. A transport that needs more raises it in a
/// release.
pub const RECORDS_PER_PAYLOAD: usize = 64;

/// Why [`DecodedSink::push_record`] refused a record: its payload had
/// already pushed [`RECORDS_PER_PAYLOAD`].
///
/// A decoder returns it as its payload's [`ParseError`], with `?`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecordRefused;

impl RecordRefused {
    const DETAIL: &'static str = "a payload pushes at most `RECORDS_PER_PAYLOAD` records";
}

impl std::fmt::Display for RecordRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(Self::DETAIL)
    }
}

impl std::error::Error for RecordRefused {}

impl From<RecordRefused> for ParseError {
    /// A schema error, as every other refusal at a push is.
    fn from(_: RecordRefused) -> Self {
        Self::schema(RecordRefused::DETAIL)
    }
}

/// The instrument a pushed event belongs to, or why `push` refuses it.
///
/// The one rule both sides of [`DecodedSink::push`] apply, so a runtime and the
/// inline helper refuse the same events.
///
/// # Errors
///
/// [`ParseError::Schema`] for an [`Event::Level`] or an [`Event::Clear`]: a
/// delta, and two connections' deltas reordered on a queue corrupt a book with
/// every per-connection check passing. For an [`Event::OrderAdd`],
/// [`Event::OrderCancel`], [`Event::OrderExecute`] or [`Event::OrderReduce`],
/// for the same reason: an
/// order event is a delta, and no [`Order`] applies one exactly once, in
/// order. An adapter emits them from the loop half instead. For an
/// [`Event::Intent`], whatever its kind: it borrows its struct, and an
/// `Event<'static>` cannot hold a reference to one built at run time, so an
/// intent crosses by value through [`DecodedSink::push_intent`], under
/// [`carried_intent`]. It has no dedupe key to return either, and an
/// account-wide one names no instrument. For an [`Event::PerpStats`]: it
/// borrows its struct as an intent does, and there is nothing to parallelize,
/// since a polled feed is one payload a poll and one parse, so a perp-stats
/// adapter is read inline. The loop half may still emit one. And for a
/// [`Scalar::Text`] anywhere in a
/// quote or a trade, a liquidation's mark price included: the decode stage
/// exists to parse the decimal, and a text scalar is that work handed back to
/// the loop.
///
/// A trade's liquidation crosses with it. The two are one event, deduped once
/// under the trade's key, so a queue can never deliver one without the other.
pub fn carried(event: &Event<'_>) -> Result<InstrumentRef, ParseError> {
    fn text(scalar: Scalar<'_>) -> bool {
        matches!(scalar, Scalar::Text(_))
    }
    fn side_text(side: SideUpdate<'_>) -> bool {
        match side {
            SideUpdate::Gone => false,
            SideUpdate::Present { px, qty, .. } => text(px) || text(qty),
        }
    }
    const TEXT: ParseError =
        ParseError::schema("the threaded model carries no text scalar: decode it to a fixed one");
    match *event {
        Event::Quote {
            instrument,
            bid,
            ask,
            ..
        } => {
            if side_text(bid) || side_text(ask) {
                Err(TEXT)
            } else {
                Ok(instrument)
            }
        }
        Event::Trade {
            instrument,
            px,
            qty,
            cumulative_volume,
            liquidation,
            ..
        } => {
            let mark_text = liquidation.is_some_and(|l| l.mark_px.is_some_and(text));
            if text(px) || text(qty) || cumulative_volume.is_some_and(text) || mark_text {
                Err(TEXT)
            } else {
                Ok(instrument)
            }
        }
        Event::Level { .. } | Event::Clear { .. } => Err(ParseError::schema(
            "the threaded model carries no level or clear: each is a delta",
        )),
        Event::OrderAdd { .. }
        | Event::OrderCancel { .. }
        | Event::OrderExecute { .. }
        | Event::OrderReduce { .. } => Err(ParseError::schema(
            "the threaded model carries no order events: an order event is a delta",
        )),
        Event::Intent(_) => Err(ParseError::schema(
            "an order intent is pushed owned, with `push_intent`",
        )),
        Event::PerpStats { .. } => Err(ParseError::schema(
            "the threaded model carries no perp-stats: a polled feed is read inline",
        )),
    }
}

/// Why [`DecodedSink::push_intent`] refuses an intent, if it does.
///
/// The one rule both sides of `push_intent` apply, as [`carried`] is for
/// `push`, so a runtime and the inline helper refuse the same intents. An
/// account-wide intent is carried like any other: it names no instrument,
/// and nothing here needs one.
///
/// # Errors
///
/// [`ParseError::Schema`] for an [`Order`] other than [`Order::None`]: the
/// runtime holds no identity rule for an intent, and its dedupe is the
/// adapter's. [`Order::Identity`] keyed by an action tag would pass every test
/// of one intent and drop nearly every intent live, because its window drops
/// any key at or below the highest it let go and an action tag is a hash.
/// Refused here, it is a parse error on the first payload instead. And for a
/// [`Scalar::Text`] in any price or quantity: the decode stage exists to parse
/// the decimal, and a text scalar is that work handed back to the loop.
pub fn carried_intent(intent: &Intent<'_>, order: Order) -> Result<(), ParseError> {
    fn text(scalar: Scalar<'_>) -> bool {
        matches!(scalar, Scalar::Text(_))
    }
    fn terms_text(terms: &OrderTerms<'_>) -> bool {
        let prices = match terms.order_type {
            OrderType::Unknown { px } => px.is_some_and(text),
            OrderType::Limit { px } => text(px),
            OrderType::TriggerMarket { px, trigger_px, .. } => {
                px.is_some_and(text) || text(trigger_px)
            }
            OrderType::TriggerLimit { px, trigger_px, .. } => text(px) || text(trigger_px),
        };
        prices || text(terms.qty)
    }
    if order != Order::None {
        return Err(ParseError::schema(
            "an order intent is pushed under `Order::None`: its dedupe is the adapter's",
        ));
    }
    let has_text = match &intent.kind {
        IntentKind::New { terms, .. } | IntentKind::Modify { terms, .. } => terms_text(terms),
        IntentKind::Cancel { .. }
        | IntentKind::CancelByClientId { .. }
        | IntentKind::ScheduleCancel { .. } => false,
    };
    if has_text {
        return Err(ParseError::schema(
            "the threaded model carries no text scalar: decode it to a fixed one",
        ));
    }
    Ok(())
}

/// Instruments per [`ClaimTable`] segment.
const SEGMENT_BITS: u32 = 12;
const SEGMENT: usize = 1 << SEGMENT_BITS;
/// Segments in a [`ClaimTable`]'s directory.
const SEGMENTS: usize = 1024;

/// The most instruments [`ClaimTable`] and [`Dedupe`] track.
///
/// An [`InstrumentRef`] is a dense admission index that is never reused, so
/// this is the number of admissions, delisted ones included, a process can make
/// before the first two stages stop tracking new ones. Beyond it an event is
/// never claimed and never dropped: the publisher still applies each copy, and
/// redundancy costs what it costs the inline model. Four million admissions is
/// far more than a publisher holds definitions for.
pub const MAX_TRACKED_INSTRUMENTS: usize = SEGMENT * SEGMENTS;

/// The connection stage of [`Order::Supersedes`] dedupe: one `AtomicU64` per
/// instrument, shared by every connection's decoder.
///
/// # Keyed by the instrument's handle, and grown on listing
///
/// An [`InstrumentRef`] is the index of the instrument's admission, dense and
/// never reused. So the table is a directory of fixed-size segments of slots,
/// and a segment is allocated the first time an instrument in it is claimed. An
/// instrument listed mid-session is claimable on its first payload, with no
/// restart and no resize of anything another thread is reading: a segment, once
/// allocated, never moves. That allocation is once per 4,096 admissions, not
/// per payload.
///
/// The directory is allocated with the table and is the whole fixed cost, a few
/// tens of kilobytes; segments hold 4,096 instruments each, 32 KiB apiece. A
/// handle beyond [`MAX_TRACKED_INSTRUMENTS`] always claims.
///
/// # Cheap to clone, and shared rather than copied
///
/// A clone is another handle on the same table, which is the point: the runtime
/// builds one and hands a clone to each connection's decoder. `Send + Sync`.
#[derive(Clone)]
pub struct ClaimTable {
    segments: Arc<[OnceLock<Box<[AtomicU64]>>]>,
}

impl ClaimTable {
    /// An empty table: nothing claimed for any instrument.
    #[must_use]
    pub fn new() -> Self {
        Self {
            segments: (0..SEGMENTS).map(|_| OnceLock::new()).collect(),
        }
    }

    /// Claim `key` for `instrument`: `true` when it is above every key claimed
    /// for that instrument so far, by any connection, and is now the highest.
    ///
    /// `false` is a copy already delivered, or older than one: the decoder
    /// calls [`DecodedSink::duplicate`] and stops. A load first, as a
    /// pre-check, so the ordinary losing copy reads a cache line rather than
    /// taking it exclusively; then a `fetch_max`, which is the claim.
    ///
    /// Claim before what is expensive and after what is likely to fail. A claim
    /// that wins and then fails to parse loses that update on every connection,
    /// since the others' copies now lose. For state that is superseded by the
    /// next update anyway, which is what [`Order::Supersedes`] is for, that is
    /// the trade the design makes.
    ///
    /// Keys are compared as stored plus one, so `0` is a key like any other;
    /// the cost is that `u64::MAX` cannot follow `u64::MAX - 1`.
    #[must_use]
    pub fn claim(&self, instrument: InstrumentRef, key: u64) -> bool {
        let index = instrument.index() as usize;
        let Some(segment) = self.segments.get(index >> SEGMENT_BITS) else {
            return true;
        };
        let segment = segment.get_or_init(|| (0..SEGMENT).map(|_| AtomicU64::new(0)).collect());
        let slot = &segment[index & (SEGMENT - 1)];
        let stored = key.saturating_add(1);
        // Relaxed is enough: the claim is a race on this one location, which a
        // read-modify-write totally orders, and nothing else is published
        // under it.
        if slot.load(Ordering::Relaxed) >= stored {
            return false;
        }
        slot.fetch_max(stored, Ordering::Relaxed) < stored
    }

    /// The highest key claimed for `instrument` so far, by any connection, or
    /// `None` when nothing has been. A read, for a decoder that lost a claim
    /// to learn what beat it; see [`CounterGenerations::claim`].
    #[must_use]
    pub fn claimed(&self, instrument: InstrumentRef) -> Option<u64> {
        let index = instrument.index() as usize;
        let stored = self
            .segments
            .get(index >> SEGMENT_BITS)?
            .get()?
            .get(index & (SEGMENT - 1))?
            .load(Ordering::Relaxed);
        stored.checked_sub(1)
    }
}

impl Default for ClaimTable {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for ClaimTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let allocated = self
            .segments
            .iter()
            .filter(|segment| segment.get().is_some())
            .count();
        f.debug_struct("ClaimTable")
            .field("segments_allocated", &allocated)
            .finish()
    }
}

/// One decoder's count of how often each instrument's update counter has
/// restarted, for an [`Order::Supersedes`] key that survives a restart.
///
/// # The failure this exists for
///
/// `Supersedes` is newest-wins, so a venue that restarts an instrument's
/// counter — the key drops to near zero — would leave that instrument silent
/// until the new counter overtook the old high-water mark: every new key loses
/// its claim, and the loop drops every one that survives. Resetting the shared
/// table cannot fix it, because a copy of an *old* key from a connection that
/// has not yet seen the restart is then indistinguishable from progress.
///
/// So the generation is each decoder's own view, and it travels in the key. A decoder
/// that judges a restart — by whatever rule its venue warrants, usually a drop
/// far below the last key *it* saw for the instrument — calls
/// [`restart`](Self::restart), and from then on builds its keys with
/// [`key`](Self::key): the generation in the top 16 bits, the counter in the low
/// [`COUNTER_BITS`](Self::COUNTER_BITS). Every connection carrying the
/// instrument sees the same restarts, so they agree on the generation; a key from the
/// new counter is above every key from the old one, in the [`ClaimTable`] and
/// in the loop's [`Dedupe`] alike, and a late copy from the old counter is below
/// it and is dropped as stale.
///
/// # What it costs
///
/// A counter of 48 bits or fewer: [`key`](Self::key) refuses a larger one.
/// Generations stop advancing after 65,535 restarts of one instrument.
///
/// # A decoder that falls behind
///
/// A connection that reconnects past a restart counts one generation fewer
/// than the others, and every key it builds loses. [`claim`](Self::claim)
/// catches it up: a claim lost to a newer generation, on a counter that fell
/// below what this decoder saw, adopts that generation. A decoder that has
/// seen nothing of an instrument cannot tell a late copy from a new counter,
/// so it does not adopt, and stays behind until it judges a restart itself;
/// [`Claim::LostToNewerGeneration`] is how that shows. A decoder that builds
/// its own keys with [`key`](Self::key) and claims them itself gets none of
/// this.
#[derive(Debug, Clone, Default)]
pub struct CounterGenerations {
    generations: Vec<u16>,
    /// The highest counter [`claim`](Self::claim) has seen per instrument in
    /// its current generation, plus one; `0` is none.
    last: Vec<u64>,
}

/// What [`CounterGenerations::claim`] decided.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Claim {
    /// Claimed: push the event under [`Order::Supersedes`] with this key.
    Won(u64),
    /// A copy some connection already delivered, or older than one: call
    /// [`DecodedSink::duplicate`] and stop.
    Lost,
    /// Lost to a key from a newer generation, with a counter that did not
    /// fall: a late copy from before a restart this decoder has not seen.
    /// Call [`DecodedSink::duplicate`] and
    /// [`DecodedSink::lost_to_newer_generation`].
    LostToNewerGeneration,
    /// A counter wider than [`CounterGenerations::COUNTER_BITS`].
    TooWide,
}

impl CounterGenerations {
    /// The low bits of a key that hold the venue's own counter.
    pub const COUNTER_BITS: u32 = 48;

    /// Every instrument in its first generation.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// This decoder judged that `instrument`'s counter restarted: its keys from
    /// now on are in the next generation.
    ///
    /// Call it once per restart, before building the key of the first update
    /// after it. A handle beyond [`MAX_TRACKED_INSTRUMENTS`] stays in generation 0.
    pub fn restart(&mut self, instrument: InstrumentRef) {
        let index = instrument.index() as usize;
        if index >= MAX_TRACKED_INSTRUMENTS {
            return;
        }
        if self.generations.len() <= index {
            self.generations.resize(index + 1, 0);
        }
        self.generations[index] = self.generations[index].saturating_add(1);
        if let Some(last) = self.last.get_mut(index) {
            *last = 0;
        }
    }

    /// Claim `counter` on `instrument` in `claims`, under this decoder's
    /// generation, and catch up with a newer one where that is safe.
    ///
    /// **A decoder a generation behind catches up on a falling counter.** It
    /// can miss a restart another decoder judged: it reconnected after the
    /// drop to near zero, or saw the instrument first after it. Its keys then
    /// lose every claim. So when a claim loses to a slot whose generation is
    /// newer than this decoder's, and `counter` is below the last one this
    /// decoder saw for the instrument, the decoder adopts that generation and
    /// claims again. A connection delivers in order, so on it a falling
    /// counter is the restart, not a late copy.
    ///
    /// **A rising counter does not adopt it.** A late copy of the old counter,
    /// on a connection that has not yet seen the restart, rises above what it
    /// saw. Stamped with the newer generation it would claim far above the new
    /// counter and silence it until the new counter caught up. It stays in its
    /// generation and loses, as [`Claim::LostToNewerGeneration`].
    pub fn claim(&mut self, claims: &ClaimTable, instrument: InstrumentRef, counter: u64) -> Claim {
        let Some(key) = self.key(instrument, counter) else {
            return Claim::TooWide;
        };
        let index = instrument.index() as usize;
        if index >= MAX_TRACKED_INSTRUMENTS {
            return if claims.claim(instrument, key) {
                Claim::Won(key)
            } else {
                Claim::Lost
            };
        }
        if self.last.len() <= index {
            self.last.resize(index + 1, 0);
        }
        let seen = self.last[index];
        let fell = seen != 0 && counter + 1 < seen;
        self.last[index] = seen.max(counter + 1);
        if claims.claim(instrument, key) {
            return Claim::Won(key);
        }
        let Some(newer) = claims
            .claimed(instrument)
            .map(|slot| u16::try_from(slot >> Self::COUNTER_BITS).unwrap_or(u16::MAX))
            .filter(|&generation| generation > self.generation(instrument))
        else {
            return Claim::Lost;
        };
        if !fell {
            return Claim::LostToNewerGeneration;
        }
        if self.generations.len() <= index {
            self.generations.resize(index + 1, 0);
        }
        self.generations[index] = newer;
        self.last[index] = counter + 1;
        let key = u64::from(newer) << Self::COUNTER_BITS | counter;
        if claims.claim(instrument, key) {
            Claim::Won(key)
        } else {
            Claim::Lost
        }
    }

    /// The generation `instrument` is in, as this decoder has counted it.
    #[must_use]
    pub fn generation(&self, instrument: InstrumentRef) -> u16 {
        self.generations
            .get(instrument.index() as usize)
            .copied()
            .unwrap_or(0)
    }

    /// The key to claim and to push under [`Order::Supersedes`] for `counter`
    /// on `instrument`: the generation above the counter. `None` for a counter that
    /// does not fit in [`COUNTER_BITS`](Self::COUNTER_BITS).
    #[must_use]
    pub fn key(&self, instrument: InstrumentRef, counter: u64) -> Option<u64> {
        if counter >> Self::COUNTER_BITS != 0 {
            return None;
        }
        Some(u64::from(self.generation(instrument)) << Self::COUNTER_BITS | counter)
    }
}

/// How many [`Order::Identity`] keys are remembered per instrument.
///
/// A window rather than a set, because a point event's identity has no order
/// to compact on and a set of every trade ever applied grows for the life of
/// the process. It has to cover the copies still in flight on the slowest
/// connection: 256 trades on one instrument between the first copy and the
/// last is a skew no healthy redundant upstream reaches. A copy later than
/// that is dropped as late, [`Admission::Late`], rather than applied again,
/// and the threaded runtime counts it.
pub const IDENTITY_WINDOW: usize = 256;

/// The loop stage of dedupe, and the authority.
///
/// Per instrument: the last [`Order::Supersedes`] key applied, and the last
/// [`IDENTITY_WINDOW`] [`Order::Identity`] keys applied. Grown on the first
/// event for an instrument, on the loop, which is allowed to allocate.
#[derive(Debug, Default)]
pub struct Dedupe {
    /// The last applied `Supersedes` key plus one, by instrument; `0` is none.
    applied: Vec<u64>,
    /// The recent `Identity` keys, by instrument.
    seen: Vec<Option<Box<Window>>>,
}

#[derive(Debug)]
struct Window {
    keys: [u64; IDENTITY_WINDOW],
    len: usize,
    next: usize,
    /// The highest key the window has evicted, so its bottom is above it.
    evicted: Option<u64>,
}

/// What the loop stage of dedupe decided for one event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Admission {
    /// New: apply it.
    Applied,
    /// A copy of what was applied, or a `Supersedes` key not above the last
    /// one applied.
    Duplicate,
    /// An [`Order::Identity`] key below the bottom of its instrument's
    /// window: at or below one the window has already let go. Dropped as
    /// late rather than applied again, as a consumer's trade window drops an
    /// ID below its window.
    Late,
}

impl Window {
    fn new() -> Self {
        Self {
            keys: [0; IDENTITY_WINDOW],
            len: 0,
            next: 0,
            evicted: None,
        }
    }

    /// Whether `key` is new, remembering it when it is.
    ///
    /// **Fails closed below the window.** A key at or below the highest one
    /// evicted is late: the window can no longer tell it from a copy of one
    /// it applied, and a point event applied twice is worse than a late copy
    /// dropped, because a subscriber double-counts it.
    fn admit(&mut self, key: u64) -> Admission {
        if self.keys[..self.len].contains(&key) {
            return Admission::Duplicate;
        }
        if self.evicted.is_some_and(|evicted| key <= evicted) {
            return Admission::Late;
        }
        if self.len == IDENTITY_WINDOW {
            let leaving = self.keys[self.next];
            self.evicted = Some(self.evicted.map_or(leaving, |e| e.max(leaving)));
        }
        self.keys[self.next] = key;
        self.next = (self.next + 1) % IDENTITY_WINDOW;
        self.len = (self.len + 1).min(IDENTITY_WINDOW);
        Admission::Applied
    }
}

impl Dedupe {
    /// Nothing applied yet.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether to apply an event for `instrument` under `order`, recording it
    /// as applied when the answer is `true`. `false` is a duplicate or late.
    ///
    /// [`Order::None`] is always applied. A handle beyond
    /// [`MAX_TRACKED_INSTRUMENTS`] is always applied.
    pub fn admit(&mut self, instrument: InstrumentRef, order: Order) -> bool {
        self.judge(instrument, order) == Admission::Applied
    }

    /// [`admit`](Self::admit), saying why an event is not applied.
    pub fn judge(&mut self, instrument: InstrumentRef, order: Order) -> Admission {
        let index = instrument.index() as usize;
        if index >= MAX_TRACKED_INSTRUMENTS {
            return Admission::Applied;
        }
        match order {
            Order::None => Admission::Applied,
            Order::Supersedes(key) => {
                if self.applied.len() <= index {
                    self.applied.resize(index + 1, 0);
                }
                let stored = key.saturating_add(1);
                if self.applied[index] >= stored {
                    return Admission::Duplicate;
                }
                self.applied[index] = stored;
                Admission::Applied
            }
            Order::Identity(key) => {
                if self.seen.len() <= index {
                    self.seen.resize_with(index + 1, || None);
                }
                self.seen[index]
                    .get_or_insert_with(|| Box::new(Window::new()))
                    .admit(key)
            }
        }
    }
}

/// Decode one payload and apply what it produced, in place.
///
/// The inline model for a [`ThreadedAdapter`]: `decoder` runs, every event it
/// pushes goes through `dedupe` — the same loop stage the threaded runtime
/// applies — and each survivor reaches [`ThreadedAdapter::on_decoded`] with
/// `out`. Every intent it pushes reaches [`ThreadedAdapter::on_decoded_intent`]
/// with no dedupe, as on the loop, in push order among the events. Fed the
/// same payloads in the same order, it emits what the threaded path emits.
///
/// Every record it pushes reaches [`ThreadedAdapter::on_record`] at once,
/// while `decode` is still on the stack, so its slot is read before the next
/// is written. Past [`RECORDS_PER_PAYLOAD`] in the payload a record is
/// refused, as the runtime refuses it.
///
/// A duplicate is dropped here and not counted: [`EventSink`] has no method
/// for one. The threaded runtime counts both stages.
///
/// # Errors
///
/// The decoder's [`ParseError`]; or, when it pushed an event [`carried`]
/// refuses, an intent [`carried_intent`] refuses or a record past the cap,
/// the first such refusal. What was pushed before or after a refused one is
/// still applied.
pub fn on_payload<A: ThreadedAdapter + ?Sized>(
    adapter: &mut A,
    decoder: &mut dyn Decoder,
    dedupe: &mut Dedupe,
    payload: &Payload<'_>,
    out: &mut dyn EventSink,
) -> Result<(), ParseError> {
    let mut sink = InPlace {
        adapter,
        dedupe,
        out,
        connection: payload.connection,
        recv_ts_ns: payload.recv_ts_ns,
        records: 0,
        refused: None,
    };
    decoder.decode(payload, &mut sink)?;
    sink.refused.map_or(Ok(()), Err)
}

/// The sink [`on_payload`] hands a decoder.
struct InPlace<'a, A: ThreadedAdapter + ?Sized> {
    adapter: &'a mut A,
    dedupe: &'a mut Dedupe,
    out: &'a mut dyn EventSink,
    connection: ConnectionId,
    recv_ts_ns: u64,
    /// Records this payload has pushed, against [`RECORDS_PER_PAYLOAD`].
    records: usize,
    refused: Option<ParseError>,
}

impl<A: ThreadedAdapter + ?Sized> DecodedSink for InPlace<'_, A> {
    fn upstream_message(&mut self, message_type: &'static str) {
        self.out.upstream_message(message_type);
    }

    fn push(&mut self, event: Event<'static>, order: Order) {
        match carried(&event) {
            Err(error) => {
                self.refused.get_or_insert(error);
            }
            Ok(instrument) => {
                if self.dedupe.admit(instrument, order) {
                    let decoded = Decoded {
                        event,
                        order,
                        connection: self.connection,
                        recv_ts_ns: self.recv_ts_ns,
                    };
                    self.adapter.on_decoded(&decoded, self.out);
                }
            }
        }
    }

    /// The loop's code path, serially: the rule the runtime applies at the
    /// connection, then [`ThreadedAdapter::on_decoded_intent`] with no dedupe,
    /// in push order among the payload's events.
    fn push_intent(&mut self, intent: Intent<'static>, order: Order) {
        if let Err(error) = carried_intent(&intent, order) {
            self.refused.get_or_insert(error);
            return;
        }
        let decoded = DecodedIntent {
            intent,
            order,
            connection: self.connection,
            recv_ts_ns: self.recv_ts_ns,
        };
        self.adapter.on_decoded_intent(&decoded, self.out);
    }

    /// The loop's code path, serially: [`ThreadedAdapter::on_record`] at
    /// once, with no dedupe, after the cap the runtime applies at the
    /// connection.
    fn push_record(&mut self, record: Record) -> Result<(), RecordRefused> {
        if self.records >= RECORDS_PER_PAYLOAD {
            self.refused.get_or_insert(RecordRefused.into());
            return Err(RecordRefused);
        }
        self.records += 1;
        let decoded = DecodedRecord {
            record,
            connection: self.connection,
            recv_ts_ns: self.recv_ts_ns,
        };
        self.adapter.on_record(&decoded, self.out);
        Ok(())
    }

    fn duplicate(&mut self) {}
}

/// What a [`ThreadedAdapter`] holds to be an inline adapter too: a decoder per
/// connection, the [`ClaimTable`] they share, and the loop stage's [`Dedupe`].
///
/// A connection's decoder is built from [`ThreadedAdapter::decoder`] on that
/// connection's first payload and kept, as the runtime keeps it. See the module
/// documentation for how an `on_payload` holds one.
///
/// So a venue composed inline and the same venue composed threaded run one
/// decoder, and a replay, which runs inline, decodes intents as live does. A
/// shared table a venue's `decoder` hands each decoder, such as the one it
/// dedupes intents against, is shared here too: a replay of several
/// connections dedupes as live does.
#[derive(Default)]
pub struct Inline {
    claims: ClaimTable,
    dedupe: Dedupe,
    decoders: Vec<(ConnectionId, Box<dyn Decoder>)>,
}

impl Inline {
    /// No decoders yet, nothing claimed, nothing applied.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// [`on_payload`], with the decoder for `payload.connection`.
    ///
    /// # Errors
    ///
    /// As [`on_payload`].
    pub fn on_payload<A: ThreadedAdapter + ?Sized>(
        &mut self,
        adapter: &mut A,
        payload: &Payload<'_>,
        out: &mut dyn EventSink,
    ) -> Result<(), ParseError> {
        let index = match self
            .decoders
            .iter()
            .position(|(conn, _)| *conn == payload.connection)
        {
            Some(index) => index,
            None => {
                let decoder = adapter.decoder(payload.connection, self.claims.clone());
                self.decoders.push((payload.connection, decoder));
                self.decoders.len() - 1
            }
        };
        on_payload(
            adapter,
            &mut *self.decoders[index].1,
            &mut self.dedupe,
            payload,
            out,
        )
    }
}

impl std::fmt::Debug for Inline {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let connections: Vec<ConnectionId> = self.decoders.iter().map(|(conn, _)| *conn).collect();
        f.debug_struct("Inline")
            .field("claims", &self.claims)
            .field("connections", &connections)
            .finish_non_exhaustive()
    }
}
