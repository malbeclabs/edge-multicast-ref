//! The trait itself.

use crate::depth::DepthBound;
use crate::error::{AdapterError, ParseError};
use crate::instrument::InstrumentRef;
use crate::payload::{ConnectionId, DisconnectReason, Payload};
use crate::sink::{EventSink, ListingSink, OrderSnapshotSink, SnapshotSink, UpstreamSink};
use crate::timestamp::VenueTimestampKind;

/// What a venue implements.
///
/// Object-safe, so a binary linking several adapters can hold one behind a
/// `Box<dyn Adapter>` and pick it from configuration. `Send`, because the
/// runtime drives it from a thread that is not the one that built it; not
/// `Sync`, because nothing calls into one adapter from two places at once and
/// requiring it would force interior mutability on every implementation for a
/// concurrency nobody needs.
///
/// # What an implementation must not do
///
/// Every method below is called from the publisher's own loop. None of them may
/// block, sleep, take a lock held across a call, or perform I/O. The transport
/// is elsewhere and owns everything that waits.
///
/// [`on_payload`](Self::on_payload) additionally may not allocate, and may not
/// depend on anything but its argument and the adapter's own state. That is
/// what makes it re-runnable offline over an archive of what the upstream
/// actually sent, which is the mechanism by which *did the publisher publish
/// what the venue said?* becomes a diff rather than an argument.
///
/// [`on_tick`](Self::on_tick) is held to the same rule: a pure function of
/// `now_ns` and the adapter's own state. So the two pure functions are
/// `on_payload`, of the payload and the state, and `on_tick`, of the time and
/// the state. An offline run supplies `now_ns` from the recorded receive
/// stamps, which is what keeps an adapter that acts on time re-runnable.
pub trait Adapter: Send {
    /// The upstream message types this adapter counts individually.
    ///
    /// Declared up front so every series exists from startup rather than
    /// appearing the first time one arrives — a panel with no data because a
    /// message type has not been seen yet is indistinguishable from one that
    /// stopped. Anything passed to
    /// [`EventSink::upstream_message`](crate::EventSink::upstream_message) that
    /// is not named here is counted under `other`.
    ///
    /// Keep this to the upstream's own vocabulary and to a bounded set. A
    /// message type named after the subscription that carried it is one series
    /// per instrument, which is the cardinality this label is guarded against.
    fn message_types(&self) -> &[&'static str];

    /// Which of the venue's own clocks the `source_ts_ns` on this adapter's
    /// events was read from, or `None` where the venue publishes no timestamp
    /// of its own.
    ///
    /// One answer for the adapter rather than one per event, because
    /// [`Event`](crate::Event) carries one `source_ts_ns` field and a venue
    /// reads it out of the same place in every payload.
    ///
    /// **Declare a kind even when only some events carry a stamp.** A venue
    /// that stamps some of its message types and not others is ordinary: the
    /// adapter declares the clock the stamped ones were read from, and leaves
    /// `source_ts_ns` at 0 on the rest. 0 is the value for "not available", and
    /// the runtime does not observe `venue_to_recv` for an event carrying it;
    /// everything else about that event is measured as usual. The value is a metric
    /// label: it is the `timestamp_kind` of
    /// `dz_publisher_venue_to_recv_latency_seconds`, whose other half is the
    /// payload's own receive stamp — see
    /// [`EventSink::payload_scope`](crate::EventSink::payload_scope) for how
    /// that reaches a sink.
    ///
    /// Declared here rather than derived from the events, and read once at
    /// startup, for the reason [`message_types`](Self::message_types) is
    /// declared: a child series that appears the first time one is observed is
    /// a panel that is empty for two indistinguishable reasons.
    ///
    /// # Defaulted, and what a default costs
    ///
    /// `None` is a real answer and not a placeholder: a venue that publishes no
    /// timestamp of its own has nothing to declare, and an adapter for one
    /// would otherwise have to name a clock it never read. It is also what an
    /// adapter written against an earlier tag of this crate answers, which is
    /// why the method could be added at all.
    ///
    /// What it costs is stated rather than hidden. An adapter that does read a
    /// venue timestamp into `source_ts_ns` and leaves this defaulted publishes
    /// a latency the runtime cannot label, so
    /// `dz_publisher_venue_to_recv_latency_seconds` stays at zero across all
    /// four of its pre-created children — the shape of a feed that has stopped
    /// — and `dz_publisher_venue_timestamps_available` reads 0, which claims
    /// the venue exposes no clock at all. Neither is a failure the runtime can
    /// detect: `source_ts_ns` is a bare `u64` and a stamp read from the venue
    /// is indistinguishable from one an adapter filled in.
    fn source_timestamp_kind(&self) -> Option<VenueTimestampKind> {
        None
    }

    /// Offer the instruments this adapter wants published, and withdraw the
    /// ones that have ended.
    ///
    /// Drained by the runtime on its own cadence. **Required rather than
    /// defaulted**, and for the reason the codec requires every message type to
    /// implement its channel stamp: an adapter that publishes nothing is a
    /// thing that exists — a venue whose universe another component discovers
    /// is a shape one publisher already runs — but it must say so with an empty
    /// body rather than inherit silence from a default nobody read.
    ///
    /// Re-offering an instrument already admitted is free and returns the same
    /// handle, so an implementation may simply offer its current set each time.
    ///
    /// **One call is one change to a subscriber.** The publisher advances a
    /// shard's `Manifest Seq` once for a call that changed that shard's set,
    /// however many instruments the call admitted or withdrew there, and each
    /// advance costs a subscriber the definitions it has collected. So
    /// instruments that enter or leave trading together belong in one call:
    /// spread over several, they are that many changes.
    fn poll_listings(&mut self, out: &mut dyn ListingSink);

    /// Write whatever must be sent upstream after a connection is established.
    ///
    /// Called on every successful connect, reconnects included, which is what
    /// makes a subscription that was silently lost come back. Authentication
    /// and subscription frames go here.
    ///
    /// Defaulted, because a transport with no connection has nothing to say
    /// here: an adapter reading a local directory or a file is a shape one
    /// publisher already runs, and forcing an empty body on it would be
    /// ceremony. An adapter that *does* connect and leaves this defaulted
    /// subscribes to nothing and receives nothing; the runtime's idle guard is
    /// what catches that, rather than this signature.
    ///
    /// # Per-connection state must be keyed by `conn`
    ///
    /// **One adapter serves every source a publisher opens.** A publisher with
    /// several `[[source]]` blocks drives one connection per source and hands
    /// every payload to *this* object, which tells them apart by
    /// [`Payload::connection`](crate::Payload::connection) — and by the `conn`
    /// argument here and on [`on_disconnected`](Self::on_disconnected).
    ///
    /// So state that belongs to a connection has to be stored per `conn` and
    /// not per adapter. An adapter that keeps one upstream sequence cursor, or
    /// one authentication token, or one "have I subscribed yet" flag, is
    /// correct with one source and wrong the moment a second is configured —
    /// and the way it is wrong is silent: a comparison connection flaps, this
    /// method resets the state the *primary* was using, and the next primary
    /// payload is read against a cursor that belongs to nothing.
    ///
    /// # Errors
    ///
    /// [`AdapterError`] when the adapter cannot compose what it needs to send.
    /// The transport counts it and retries under its own backoff.
    fn on_connected(
        &mut self,
        conn: ConnectionId,
        out: &mut dyn UpstreamSink,
    ) -> Result<(), AdapterError> {
        let _ = (conn, out);
        Ok(())
    }

    /// Write whatever is outstanding upstream on a connection that is already
    /// open.
    ///
    /// Asked on a cadence, per connection, while the connection is up. The
    /// counterpart to [`on_connected`](Self::on_connected), which is the only
    /// other place an adapter may write upstream — and which happens once, at
    /// logon, from the set the adapter held then.
    ///
    /// # The failure this exists for
    ///
    /// Without it, an instrument discovered mid-session can be admitted
    /// completely — minted an `Instrument ID`, defined on the reference-data
    /// port, counted in the manifest — and never subscribed, because the
    /// subscription was composed at logon. Nothing reports that: the feed is
    /// healthy, the manifest says the instrument is published, and no message
    /// for it will ever arrive. A transport that re-subscribes for its own
    /// reasons hides it; a session transport does not, and the instrument waits
    /// for the next restart.
    ///
    /// It is also where a request the repair path needs goes. A publisher that
    /// wants the venue to resend a book it has lost had nowhere to put the
    /// request, which made a recovery-path metric a flat zero certifying a
    /// repair that never ran.
    ///
    /// # This write is **not** deduplicated, where re-offering a listing is
    ///
    /// [`poll_listings`](Self::poll_listings) may re-offer its whole set every
    /// time: the sink returns the handle already minted and nothing reaches a
    /// venue. This is the opposite. The runtime does not understand a venue's
    /// bytes, so it cannot tell a subscription it has already sent from a new
    /// one, and an adapter that queues its whole set every time it is asked
    /// sends that set to the venue on every cadence.
    ///
    /// So: write what is outstanding **on this connection**, and queue nothing
    /// when nothing is. Getting it wrong looks, from here, like a venue rate
    /// limiting or disconnecting a publisher that is working perfectly.
    ///
    /// # Per-connection state, for the reason `on_connected` gives
    ///
    /// One adapter serves every source a publisher opens, so what has been
    /// written is a property of `conn` and not of the adapter. An adapter that
    /// keeps one "subscribed" set is correct with one source and wrong the
    /// moment a second is configured — and wrong silently, because the second
    /// connection is told nothing and looks subscribed.
    ///
    /// No reason is passed, and that is deliberate. The runtime could say *a
    /// poll admitted something* or *an instrument reset*, and either would
    /// invite an adapter to key its state on the reason rather than on the
    /// connection. The adapter already holds the handles
    /// [`ListingSink::list_on`](crate::ListingSink::list_on) returned; the
    /// difference between those and what it has written is its own.
    ///
    /// # Errors
    ///
    /// [`AdapterError`] when the adapter cannot compose what it wanted to send.
    /// **The connection survives it**, which is the one place this differs from
    /// `on_connected`: at logon a connection subscribed to nothing is worth
    /// nothing, and mid-session it is still delivering everything subscribed
    /// then. The error is counted and the next cadence asks again.
    ///
    /// A *send* that fails is not this: it ends the connection, the driver
    /// reconnects, and `on_connected` writes the whole set again.
    fn poll_upstream(
        &mut self,
        conn: ConnectionId,
        out: &mut dyn UpstreamSink,
    ) -> Result<(), AdapterError> {
        let _ = (conn, out);
        Ok(())
    }

    /// Told that a connection has ended, and why.
    ///
    /// For an adapter that must invalidate per-connection state — a sequence it
    /// was tracking against the upstream's own numbering, a book it can no
    /// longer trust to be current. Defaulted for the same reason as
    /// [`on_connected`](Self::on_connected).
    ///
    /// # Invalidate `conn`'s state, and nothing else's
    ///
    /// One adapter serves every source, so this is called once per *connection*
    /// ending and not once per adapter. Clearing state unconditionally is
    /// correct only for a publisher with one source; with two it is the bug
    /// this paragraph exists to prevent, and it reaches the wire.
    ///
    /// Concretely: a comparison connection flaps, an adapter that clears "the"
    /// upstream sequence cursor here clears the primary's, and the primary's
    /// next payload is read as a discontinuity. An adapter that answers that
    /// with an `InstrumentReset` puts one, and a recovery snapshot, on the live
    /// wire — from a connection that publishes nothing. Migration to a second
    /// source is one configuration block and one line in the venue's `main`,
    /// with the adapter untouched, so this is a paragraph an adapter author has
    /// to have read *before* that day rather than after it.
    fn on_disconnected(&mut self, conn: ConnectionId, reason: DisconnectReason) {
        let _ = (conn, reason);
    }

    /// Time has passed. Called on the runtime's tick, every
    /// [`TICK_INTERVAL`](crate::TICK_INTERVAL), whether or not a payload
    /// arrived since the last call.
    ///
    /// For a venue whose unit of work ends by time as well as by a payload: a
    /// block written across several files is complete when a later block
    /// appears, or when a grace period ends with nothing more written. Without
    /// this, the second case waits for the next payload, and on a quiet market
    /// the last block's events are held until trading resumes.
    ///
    /// # When it is called
    ///
    /// **On every tick, in both input models**, 100 times a second. There is no
    /// cadence to declare and no deadline to register: the adapter compares
    /// `now_ns` with deadlines it keeps itself. So it should cost in proportion
    /// to the units that are due, and next to nothing when none is.
    ///
    /// Within the tick, after the listings poll and before the recovery
    /// snapshots. After the poll, so an instrument admitted on this tick can be
    /// released into. Before the snapshots, so a
    /// [`desynchronised`](crate::EventSink::desynchronised) said here gets its
    /// snapshot on the same tick, captured after the reset that announced it.
    /// What this emits is sent on the same tick.
    ///
    /// Not during shutdown. A unit still held when the process exits is not
    /// published.
    ///
    /// A unit whose deadline is `d` is released by the first tick at or after
    /// `d`: at most one interval, plus however late the tick runs, after `d`.
    ///
    /// # The clock
    ///
    /// `now_ns` is the wall clock in nanoseconds since the Unix epoch: the
    /// timeline [`Payload::recv_ts_ns`](crate::Payload::recv_ts_ns) is on, so a
    /// deadline computed from a receive stamp compares with it directly. A
    /// monotonic reading could not be compared with a receive stamp, and an
    /// offline run has only receive stamps to derive time from.
    ///
    /// **It never goes backwards.** The runtime passes the larger of this
    /// reading and the last one it passed. Receive stamps are not clamped that
    /// way: a stamp is the evidence of when a payload arrived. So after a
    /// backward step of the host clock, a fresh payload's `recv_ts_ns` sits
    /// below the `now_ns` this was last handed, and a deadline of
    /// `recv_ts_ns + grace` can already be behind the hook's time.
    ///
    /// **Compute a deadline as `recv_ts_ns + grace`, and clamp it only on a
    /// real backward step:** when `recv_ts_ns` plus a step threshold is still
    /// below the last `now_ns` this was handed, use that `now_ns + grace`
    /// instead. The threshold is the adapter's own constant, well above
    /// [`TICK_INTERVAL`](crate::TICK_INTERVAL) plus the longest a payload waits
    /// between its receipt and this adapter reading it. One second suits a
    /// loop that keeps up. Keep the last `now_ns` in the adapter's state; it is
    /// 0 before the first tick.
    ///
    /// Clamping every deadline would cost more than the step. Live, a tick can
    /// fall between a payload's receipt and its read, while it waits on the
    /// threaded model's queue or in a transport buffer, so the last `now_ns`
    /// can sit just above a fresh stamp with no clock step at all. Offline it
    /// never does: [`RecordedTicks`](crate::RecordedTicks) yields no tick above
    /// a payload's stamp before that payload. A clamp on every payload would
    /// move the deadline by that wait live and not offline, and a payload
    /// stamped in between would join the unit in one run and close it in the
    /// other.
    ///
    /// What the threshold costs: a backward step shorter than it is not
    /// corrected, so a unit opened inside that step closes up to the step's
    /// length early. A longer step is clamped live and offline alike, and
    /// around it the two runs can still place a deadline one queue wait apart.
    ///
    /// What the wall clock still costs:
    ///
    /// - A forward step of the host clock releases every held unit early, as if
    ///   its grace had ended. It invents and drops no event, but it changes
    ///   how rows are grouped into units.
    /// - `now_ns` does not promise that every payload received before it has
    ///   been handed over. One may still sit in a transport buffer with an
    ///   earlier stamp, or, under the threaded model, on the queue. A unit
    ///   closed by its grace while the loop is that far behind its transport
    ///   can be closed short.
    ///
    /// # What the sink does with each call
    ///
    /// | `EventSink` call | What happens |
    /// | --- | --- |
    /// | [`event`](crate::EventSink::event) | Lowered and sent like any event. |
    /// | [`batch_boundary`](crate::EventSink::batch_boundary) | Taken. A block closed by its grace states its boundary here. |
    /// | [`desynchronised`](crate::EventSink::desynchronised) | Taken. The recovery snapshot follows on the same tick. |
    /// | [`book_lost`](crate::EventSink::book_lost) | Taken. |
    /// | [`payload_scope`](crate::EventSink::payload_scope) | Taken, so an event held from an earlier payload is measured from that payload's receipt. The runtime closes a scope left open when this returns. |
    /// | [`upstream_message`](crate::EventSink::upstream_message), [`upstream_identity`](crate::EventSink::upstream_identity) | Dropped. A tick is not an upstream message. Counted as one, a hook that named a message on every tick would feed the idle guard's upstream half, and on a quiet market the guard would read *upstream in, nothing out* and end a healthy process. |
    /// | [`drained`](crate::EventSink::drained) | Dropped. The tick sends what is packed anyway. |
    ///
    /// # What it may not do
    ///
    /// It may not list: no [`ListingSink`] is passed. It may not block, sleep
    /// or do I/O, as no method may, and it allocates no more than
    /// [`on_payload`](Self::on_payload) may. It returns no error: an adapter
    /// that finds its book wrong here says
    /// [`desynchronised`](crate::EventSink::desynchronised).
    ///
    /// # The threaded model
    ///
    /// A [`ThreadedAdapter`](crate::ThreadedAdapter) implements this here, on
    /// [`Adapter`]. It runs on the publisher loop between batches, under the
    /// lock that already serialises the adapter, and never inside a batch:
    /// every event taken off the queue before the tick has already reached
    /// [`on_decoded`](crate::ThreadedAdapter::on_decoded). A
    /// [`Decoder`](crate::Decoder) is never ticked, so a unit of work that ends
    /// by time is held in the loop half, fed by `on_decoded`, and closed here.
    ///
    /// # Offline runs
    ///
    /// The recorder's re-lowering ticks from the recorded receive stamps, by
    /// [`RecordedTicks`](crate::RecordedTicks), so one recording gives one
    /// output. A tick at exactly a payload's stamp comes before that payload,
    /// and ticks continue for [`RECORDED_TICK_TAIL`](crate::RECORDED_TICK_TAIL)
    /// past the last payload, so a unit held at the end is released. An
    /// `[adapter.replay]` run of a recording ticks from its stamps too, from
    /// the first payload's, with its tail running past the last record,
    /// connection records included. A directory replay, whose files carry no
    /// stamps, ticks from the host clock, as a live run does.
    ///
    /// An offline run does not reproduce the live one tick for tick: live, a
    /// tick can fall between a payload's receipt and its read. **An adapter
    /// whose output must match between the two closes a unit on payload stamps
    /// as well as on ticks**, by checking its deadlines against
    /// `payload.recv_ts_ns` at the top of `on_payload`. A busy market then
    /// closes every unit from stamps alone, the same way in both runs unless a
    /// backward step was clamped, and the tick matters only when nothing
    /// arrives.
    ///
    /// # Defaulted, and what a wrapper owes
    ///
    /// The default does nothing, which is right for an adapter that holds
    /// nothing across payloads. A wrapper that forwards `Adapter` methods must
    /// forward this one: a wrapper that inherits the default compiles, runs,
    /// and silently stops the venue's ticks.
    ///
    /// # Example
    ///
    /// An adapter that holds a block's quote until its grace ends, and closes
    /// it on a payload's stamp as well as on a tick.
    ///
    /// ```
    /// use dz_adapter_core::{
    ///     Adapter, Event, EventSink, InstrumentRef, ListingSink, ParseError, Payload, Scalar,
    ///     SideUpdate,
    /// };
    ///
    /// const GRACE_NS: u64 = 500_000_000;
    /// /// A stamp this far below the hook's last time is a backward step of the
    /// /// host clock, not a payload that waited to be read.
    /// const STEP_NS: u64 = 1_000_000_000;
    ///
    /// struct Blocks {
    ///     instrument: InstrumentRef,
    ///     /// The held bid, the receive stamp of the payload that opened the
    ///     /// block, and the block's deadline.
    ///     held: Option<(i64, u64, u64)>,
    ///     /// The last `now_ns` the hook was handed, so a deadline survives a
    ///     /// long backward step of the host clock.
    ///     last_now_ns: u64,
    /// }
    ///
    /// impl Blocks {
    ///     /// The held block, taken if its deadline has passed by `now_ns`.
    ///     fn due(&mut self, now_ns: u64) -> Option<(i64, u64)> {
    ///         let (bid, recv_ts_ns, deadline_ns) = self.held?;
    ///         if now_ns < deadline_ns {
    ///             return None;
    ///         }
    ///         self.held = None;
    ///         Some((bid, recv_ts_ns))
    ///     }
    ///
    ///     fn emit(&self, bid: i64, out: &mut dyn EventSink) {
    ///         out.event(Event::Quote {
    ///             instrument: self.instrument,
    ///             source_ts_ns: 0,
    ///             bid: SideUpdate::Present {
    ///                 px: Scalar::fixed(bid, -2),
    ///                 qty: Scalar::fixed(1, 0),
    ///                 source_count: None,
    ///             },
    ///             ask: SideUpdate::Gone,
    ///             venue_update_id: None,
    ///         });
    ///     }
    /// }
    ///
    /// impl Adapter for Blocks {
    ///     fn message_types(&self) -> &[&'static str] {
    ///         &["block"]
    ///     }
    ///
    ///     fn poll_listings(&mut self, _out: &mut dyn ListingSink) {}
    ///
    ///     fn on_payload(
    ///         &mut self,
    ///         payload: &Payload<'_>,
    ///         out: &mut dyn EventSink,
    ///     ) -> Result<(), ParseError> {
    ///         // Close on the stamp first, so a busy market closes blocks the
    ///         // same way live and offline.
    ///         if let Some((bid, _)) = self.due(payload.recv_ts_ns) {
    ///             self.emit(bid, out);
    ///         }
    ///         let text = core::str::from_utf8(payload.bytes)
    ///             .map_err(|_| ParseError::malformed("not text"))?;
    ///         let bid = text.parse().map_err(|_| ParseError::malformed("not a price"))?;
    ///         out.upstream_message("block");
    ///         // Clamped only on a real step, so a tick that fell while this
    ///         // payload waited does not move its deadline.
    ///         let stepped = payload.recv_ts_ns.saturating_add(STEP_NS) < self.last_now_ns;
    ///         let opened_ns = if stepped { self.last_now_ns } else { payload.recv_ts_ns };
    ///         let deadline_ns = opened_ns.saturating_add(GRACE_NS);
    ///         self.held = Some((bid, payload.recv_ts_ns, deadline_ns));
    ///         Ok(())
    ///     }
    ///
    ///     fn on_tick(&mut self, now_ns: u64, out: &mut dyn EventSink) {
    ///         self.last_now_ns = now_ns;
    ///         if let Some((bid, recv_ts_ns)) = self.due(now_ns) {
    ///             // Measured from the payload that opened the block, not from
    ///             // this tick. The runtime closes the scope afterwards.
    ///             out.payload_scope(Some(recv_ts_ns));
    ///             self.emit(bid, out);
    ///         }
    ///     }
    /// }
    ///
    /// # struct Quotes(usize);
    /// # impl EventSink for Quotes {
    /// #     fn upstream_message(&mut self, _message_type: &'static str) {}
    /// #     fn event(&mut self, _event: Event<'_>) {
    /// #         self.0 += 1;
    /// #     }
    /// # }
    /// let mut adapter = Blocks {
    ///     instrument: InstrumentRef::from_admission(0),
    ///     held: None,
    ///     last_now_ns: 0,
    /// };
    /// let mut quotes = Quotes(0);
    /// let payload = Payload {
    ///     bytes: b"10025",
    ///     recv_ts_ns: 1_000_000_000,
    ///     connection: dz_adapter_core::ConnectionId::new("primary"),
    /// };
    /// // A tick that fell while the payload waited to be read does not move
    /// // its deadline: the block still closes at its stamp plus the grace.
    /// adapter.on_tick(1_005_000_000, &mut quotes);
    /// adapter.on_payload(&payload, &mut quotes)?;
    ///
    /// // Nothing more is written, and the tick releases the block at its deadline.
    /// adapter.on_tick(1_400_000_000, &mut quotes);
    /// assert_eq!(quotes.0, 0);
    /// adapter.on_tick(1_500_000_000, &mut quotes);
    /// assert_eq!(quotes.0, 1);
    /// # Ok::<(), ParseError>(())
    /// ```
    fn on_tick(&mut self, now_ns: u64, out: &mut dyn EventSink) {
        let _ = (now_ns, out);
    }

    /// One upstream payload in; zero or more market events out.
    ///
    /// The whole of the venue's mapping, and the only method that has to be
    /// fast. Synchronous, allocation-free, and a pure function of the payload
    /// and the adapter's own state — see the trait's own note on why that last
    /// property is worth the constraint.
    ///
    /// Emitting nothing is ordinary: a heartbeat, an acknowledgement, or an
    /// update for an instrument this adapter holds no handle for are all
    /// `Ok(())` with no event. Only a payload the adapter cannot read is an
    /// error.
    ///
    /// # `payload.connection` decides what reaches the wire, and nothing else
    /// can
    ///
    /// **This method is the only seam at which one source's data can be held
    /// back.** A publisher with several `[[source]]` blocks hands every
    /// source's payloads to this one object; what an adapter emits here is
    /// lowered onto the feed and sent. No event carries the source it came from,
    /// so nothing downstream — not the runtime, not the `role` in the document —
    /// can tell one source's events from another's afterwards.
    ///
    /// The consequence for an adapter that gains a second source: **emit from
    /// the connection you mean to publish, and decide deliberately what a
    /// comparison connection's payloads do here.** An adapter that parses and
    /// emits from every connection puts two upstreams' events on one channel
    /// instance under one `Sequence Number` series, which a subscriber's gap
    /// detection reads as its own losses and cannot attribute. That is the whole
    /// failure the document's `role` key exists to describe and cannot prevent.
    ///
    /// This is deliberately *not* a runtime gate. Merging two views of one book
    /// — which price is current, when to fail over — follows the venue's
    /// microstructure, and a gate here would break exactly the case these
    /// interfaces exist to support: one shipped publisher reconciles two
    /// validator streams inside its adapter with a reorder window and a grace
    /// fallback, and every event it emits is the product of both connections.
    /// So the choice is the adapter's, and it has to be a choice rather than a
    /// default.
    ///
    /// # Errors
    ///
    /// [`ParseError`], whose variant is the reason the failure is counted
    /// under. One error ends this payload; it does not end the connection, and
    /// the transport does not retry it.
    fn on_payload(
        &mut self,
        payload: &Payload<'_>,
        out: &mut dyn EventSink,
    ) -> Result<(), ParseError>;

    /// Write the book this adapter currently holds for one instrument, and say
    /// how deep that book goes.
    ///
    /// **Pulled rather than pushed.** The snapshot cadence, the rotation across
    /// instruments and the framing belong to the runtime, because they are what
    /// a subscriber's recovery depends on; the book belongs to the adapter,
    /// because it is the venue's microstructure. Neither can drive the other,
    /// so the runtime asks.
    ///
    /// # The `Depth Bound` is returned, and that is the whole reason it is
    ///
    /// [`DepthBound`] is the answer to *is this the complete book, or the top N
    /// of it?*, and it is the one field of a snapshot that only the layer
    /// holding the book can fill in. It is returned rather than passed in
    /// because a return value cannot be forgotten: an adapter cannot write a
    /// level without stating the depth those levels were drawn from, and the
    /// runtime cannot supply a default for it — the wire's `0` means *complete*,
    /// so the default a runtime would reach for is the strongest claim on the
    /// feed. See [`DepthBound`] for what that claim costs when it is wrong.
    ///
    /// A bounded book writes its levels outward from the top of each side and
    /// returns [`DepthBound::Levels`]; a book with everything in it returns
    /// [`DepthBound::Complete`], and does so with no levels at all when the
    /// venue has no resting interest — an empty book is a book, and refusing to
    /// snapshot one would hold a quiet instrument out of the rotation.
    ///
    /// # The book as emitted, not as held
    ///
    /// What is written is the instrument's state after the last event this
    /// adapter emitted for it, and before the next. An adapter that holds a
    /// block's events until its grace ends writes the book without them.
    /// Written with them, a subscriber applies the snapshot and then the held
    /// deltas when they are released, and counts each change twice.
    ///
    /// # Errors
    ///
    /// [`AdapterError::NotReady`] when the book has not bootstrapped yet — the
    /// runtime skips this instrument's slot and comes back, which is the
    /// difference between one dormant instrument and a restart loop.
    /// [`AdapterError::UnknownInstrument`] when the handle is not one this
    /// adapter holds, which is a disagreement between two admitted sets and
    /// never something to retry.
    ///
    /// # Defaulted, and what the default now says
    ///
    /// The default refuses with [`AdapterError::Internal`], because there is no
    /// honest depth to report for a book that was never written. A top-of-book
    /// adapter is never asked — the runtime pulls snapshots only for a depth
    /// feed, which has the port for them — so the default costs it nothing. A
    /// *depth* adapter that leaves this defaulted is a defect, and this reports
    /// it as one; the alternative it replaced was a snapshot of no levels
    /// claiming to be a complete book.
    fn snapshot(
        &self,
        instrument: InstrumentRef,
        out: &mut dyn SnapshotSink,
    ) -> Result<DepthBound, AdapterError> {
        let _ = (instrument, out);
        Err(AdapterError::Internal {
            detail: "this adapter holds no book: `snapshot` is not implemented",
        })
    }

    /// Write every order resting in this adapter's book for one instrument,
    /// for a market-by-order snapshot.
    ///
    /// The order-grain twin of [`snapshot`](Self::snapshot): pulled, for the
    /// reason that one is, and framed by the runtime. The runtime calls
    /// `snapshot` for a market-by-price channel and this for a market-by-order
    /// one.
    ///
    /// # Who supplies what
    ///
    /// | Field | Supplied by |
    /// | --- | --- |
    /// | The orders | this method, one [`RestingOrder`](crate::RestingOrder) per [`order`](crate::OrderSnapshotSink::order) call |
    /// | `Anchor Seq` | the runtime: the last delta datagram it sent |
    /// | `Snapshot ID` | the runtime's lowering, one counter per feed |
    /// | `Last Instrument Seq` | the runtime's lowering, from the feed's own series |
    /// | `Total Orders` | the runtime, from the orders written here |
    /// | `Timestamp` | the runtime's clock at capture |
    ///
    /// **No [`DepthBound`] is returned.** The market-by-order snapshot has
    /// none: it is the whole book, and its count is the orders written. An
    /// adapter that holds only part of a book cannot serve this feed honestly.
    ///
    /// # The capture rules
    ///
    /// 1. **One call holds the whole book, each resting order once.** Write
    ///    every resting order of the instrument within this call. It takes
    ///    `&self`, and the runtime holds the adapter across the tick that asks,
    ///    so no event is applied between the first order written and the last.
    /// 2. **The book as emitted, not as held.** Write the instrument's orders
    ///    as they stand after the last order event this adapter emitted for it.
    ///    An adapter that holds a block's events until its grace ends writes
    ///    the book without them, or a subscriber applies each held change
    ///    twice: once in the snapshot and once when it is released. An order
    ///    executed to zero that the venue's book still holds is written, at
    ///    quantity zero, until the cancel that removes it is emitted.
    /// 3. **Prefer a whole batch per call.** An adapter that emits each batch
    ///    inside one [`on_payload`](Self::on_payload) or
    ///    [`on_tick`](Self::on_tick), then states its
    ///    [`batch_boundary`](crate::EventSink::batch_boundary), never has a
    ///    snapshot fall inside a batch, because the runtime asks only between
    ///    calls.
    ///
    /// The order of the orders is the adapter's: the wire imposes none, so a
    /// book need not be sorted into scratch to be written, and this allocates
    /// nothing, as `snapshot` does not.
    ///
    /// `tests/order_book.rs` in this crate is a worked example: an adapter that
    /// holds a block to its grace, emits it with its boundary, and snapshots
    /// the book as emitted.
    ///
    /// # An adapter that publishes both depth feeds
    ///
    /// Implements both pulls from its one book. How it folds orders into
    /// levels, and whether an order executed to zero still counts in a level's
    /// order count, is its own microstructure; the runtime folds nothing.
    ///
    /// # Errors
    ///
    /// As [`snapshot`](Self::snapshot): [`AdapterError::NotReady`] for a book
    /// that has not bootstrapped, [`AdapterError::UnknownInstrument`] for a
    /// handle this adapter does not hold.
    ///
    /// # Defaulted, and what the default says
    ///
    /// The default refuses with [`AdapterError::Internal`]. A default that
    /// wrote nothing would publish `Total Orders` 0, a positive claim that the
    /// book is empty. The refusal also makes a wrapper that forgets to forward
    /// this loud: every order snapshot it serves is a counted refusal, not an
    /// empty book.
    fn snapshot_orders(
        &self,
        instrument: InstrumentRef,
        out: &mut dyn OrderSnapshotSink,
    ) -> Result<(), AdapterError> {
        let _ = (instrument, out);
        Err(AdapterError::Internal {
            detail: "this adapter holds no order book: `snapshot_orders` is not implemented",
        })
    }
}
