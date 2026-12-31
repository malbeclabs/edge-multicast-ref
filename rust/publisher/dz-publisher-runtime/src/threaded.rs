//! The threaded input model: each connection decodes on its own task, and the
//! publisher loop applies what survives.
//!
//! The inline model drives every connection and the tick as futures in one
//! task — see [`crate::run`]'s module note — and that stays the default. A venue
//! composed with [`Venue::threaded`](crate::Venue::threaded) is driven like
//! this instead:
//!
//! ```text
//! conn task 1 ─ Driver ─ Decoder ─┐
//! conn task 2 ─ Driver ─ Decoder ─┼─ bounded queue ─ publisher loop ─ on_decoded ─ Publisher ─ egress
//! conn task N ─ Driver ─ Decoder ─┘                  (batches of BATCH)
//! ```
//!
//! # Per connection, nothing new
//!
//! Each connection runs today's [`Driver`], unchanged, on a worker thread of a
//! second, multi-thread runtime. It is handed a delegate adapter whose
//! `on_payload` calls that connection's [`Decoder`], and whose connect and
//! upstream-poll callbacks lock the shared adapter — rare, and now lightly
//! contended. So keepalive, backoff and the attempt spread,
//! `connection_state`, reconnect reasons and parse errors all stay per
//! connection with no new code.
//!
//! # Connection callbacks in order
//!
//! The delegate's `on_disconnected` queues a marker behind everything its
//! connection pushed, and the loop calls the shared adapter's
//! [`Adapter::on_disconnected`] when it reaches it. A reconnect waits until the
//! loop has taken every item its connection pushed off the queue, dropped
//! ones and the marker included, and only then connects and calls
//! `on_connected`, on the connection's task, under the lock. So the adapter
//! sees one connection's events, its disconnect, its reconnect and its new
//! events in that order, as it does inline. Each connection counts what it
//! pushed and the loop counts what it took, per connection, publishing its
//! count once per batch, and one `Notify` per connection wakes the wait.
//!
//! # The publisher stays where it is
//!
//! `!Send`, on the current-thread runtime. The loop takes up to [`BATCH`]
//! events at a time off a queue of [`QUEUE_DEPTH`], applies the loop stage of
//! the dedupe, and calls [`ThreadedAdapter::on_decoded`] for each survivor.
//! The tick runs between batches, so it is not starved by a connection that
//! stays ready.
//!
//! # What leaves at a batch's end
//!
//! Top-of-book packs under this model and sends its open datagram at the end
//! of every batch. A feed with a live hold, a depth feed, order-intent or
//! perp-stats, keeps its open datagram across a batch's end while more is
//! queued, as it does inline while the input stays ready: it leaves on the
//! MTU, the tick, a batch boundary, or once its first message has waited
//! [`MAX_LIVE_HOLD`](crate::MAX_LIVE_HOLD). A batch that leaves the queue
//! empty is the input draining, and everything packed leaves with it. See
//! [`BatchSink`].
//!
//! # Order intents share the queue, and skip the dedupe
//!
//! A decoder pushes an order intent owned, with
//! [`DecodedSink::push_intent`], and it waits on the same queue as the events,
//! behind what its connection pushed before it. So one connection's intents
//! and events reach the loop in push order, and across connections in the
//! order they reach the queue. The loop calls
//! [`ThreadedAdapter::on_decoded_intent`] for each, under its payload's stamp,
//! with no dedupe: the runtime holds no key, window or claim table for an
//! intent. The adapter claims each action in its decoder, before the
//! expensive part, and reports a lost claim with [`DecodedSink::duplicate`].
//! An intent counts toward a batch's [`BATCH`] as an event does.
//!
//! # Venue records share the queue too, and are bounded per connection
//!
//! A decoder pushes a venue's [`Record`] with [`DecodedSink::push_record`],
//! and the loop calls [`ThreadedAdapter::on_record`] for it in its place
//! among its connection's items, with no dedupe. A record names a slot of the
//! venue's own storage, so each connection counts its records in flight:
//! pushed and not yet applied. The loop counts one off with `Release` after
//! `on_record` returns, and the connection loads the count with `Acquire`
//! before each receive and waits while it is at [`RECORDS_IN_FLIGHT`]. So the
//! loop's read of a slot happens before the decoder's next write to it. A
//! wait is counted on `dz_publisher_ingress_record_waits_total{connection}`.
//! The same `Notify` wakes it as wakes a reconnect: a connection never waits
//! on both at once. A payload's records past [`RECORDS_PER_PAYLOAD`] are
//! refused at the push.
//!
//! # Backpressure, never a drop
//!
//! A full queue makes the connection wait: the events and intents its payload
//! produced are held, and the next receive does not start until they are queued. The
//! connection stops reading, the transport pushes back, and a venue that gives
//! up on a slow reader is a reconnect with a reason. Nothing is dropped on a
//! full queue.
//!
//! # Timestamps
//!
//! A payload's receive stamp is taken where it always is, on the connection, so
//! `venue_to_recv` excludes the queue and `recv_to_send` includes it.
//! `dz_publisher_ingress_queue_wait_seconds` is the part the queue accounts
//! for: from that stamp to the moment the loop takes the event or the intent
//! off the queue. A record waits like an event. A disconnect marker has no
//! payload, so it has no wait.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use dz_adapter_core::threaded::{
    carried, carried_intent, Admission, Dedupe, RECORDS_IN_FLIGHT, RECORDS_PER_PAYLOAD,
};
use dz_adapter_core::{
    Adapter, AdapterError, ConnectionId, Decoded, DecodedIntent, DecodedRecord, DecodedSink,
    Decoder, DepthBound, Desync, DisconnectReason, Event, EventSink, InstrumentRef, Intent,
    ListingSink, Order, OrderSnapshotSink, ParseError, Payload, Record, RecordRefused,
    SnapshotSink, ThreadedAdapter, UpstreamSink, VenueTimestampKind,
};
use dz_ingress_core::{
    BoxFuture, Driver, IngressError, IngressObserver, Input, Policy, Received, StampSource,
    UpstreamMessage,
};
use dz_publisher_metrics::{IngressMetrics, PublisherMetrics};
use dz_publisher_refdata::StateStore;
use dz_venue_composition::SharedThreadedAdapter;
use tokio::sync::{mpsc, Notify};
use tokio::task::JoinHandle;

use crate::clock::Clock;
use crate::config::Config;
use crate::error::StartupError;
use crate::guard::{Exit, Inconsistency};
use crate::observer::MetricsObserver;
use crate::publisher::Publisher;
use crate::run::{
    fatal_ends_the_process, poll_first_fatal_run_to_give_up, signalled, Listings, SharedSink,
    Snapshots, Tick, Ticker, TICK,
};

/// How many decoded events may wait between the connections and the loop.
///
/// A constant and not a key, as in the publisher this design is drawn from: it
/// is the slack that absorbs a burst, and a full queue is backpressure rather
/// than loss, so the number decides how long a burst may be before the
/// connections slow down — not whether anything is dropped.
pub const QUEUE_DEPTH: usize = 65_536;

/// The most events the loop takes off the queue in one `recv_many`, and so the
/// bound on events per flush.
///
/// One `recv_many` is one batch: it waits only while the queue is empty, then
/// takes what is already there, up to this, and never waits for more. The
/// batch's survivors are packed, and top-of-book's partly filled datagram is
/// sent at its end. The inline model sends top-of-book one message per
/// datagram instead, and flushes the rest when its input drains, which a
/// connection that never stops being ready never does.
///
/// The only constant that sets the batch. `dz_publisher_ingress_batch_size`'s
/// top bucket is held equal to it by a test.
pub const BATCH: usize = 32;

/// How long shutdown waits for the queue to drain before the teardown runs.
pub const DRAIN_DEADLINE: Duration = Duration::from_secs(1);

/// What the loop tells the publisher's idle guard when a connection has
/// recognised upstream messages since it last asked. The publisher reads the
/// call and not the name; the per-type count is taken on the connection.
const UPSTREAM: &str = "threaded";

/// The worker count when `[ingress] decode_threads` is absent: one per
/// connection, and never more than this host has cores beside the loop's own.
#[must_use]
pub fn default_decode_threads(connections: usize) -> NonZeroUsize {
    let spare = std::thread::available_parallelism().map_or(1, |cores| cores.get() - 1);
    NonZeroUsize::new(connections.min(spare)).unwrap_or(NonZeroUsize::MIN)
}

/// What the loop applies a batch into: an event sink that also hears a batch
/// end while more is queued.
///
/// The loop ends every batch with one of two calls. With the queue empty it
/// calls [`EventSink::drained`], as the inline driver does when its input
/// has nothing ready, and the publisher sends everything packed. With more
/// queued it calls [`batch_applied`](Self::batch_applied) instead, and the
/// publisher sends only what it sends per batch, top-of-book, and keeps a
/// held feed's datagram open for the next batch.
///
/// The two are kept apart because a market-by-order datagram sent at every batch
/// end carried 6.0 messages where inline carried 14.8, over the same
/// recording, and the feed sent two and a half times the datagrams (#327).
pub trait BatchSink: EventSink {
    /// The batch is applied and more is already queued, so the input has not
    /// drained.
    ///
    /// Defaulted to [`drained`](EventSink::drained), which is what the loop
    /// called at every batch end before the two were kept apart. A sink that packs
    /// nothing has nothing to tell apart.
    fn batch_applied(&mut self) {
        self.drained();
    }
}

fn lock<T: ?Sized>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// One item on the queue: a decoded event, a decoded order intent, a venue
/// record, or the end of a connection.
///
/// One queue for all four, so a connection's events, intents, records and
/// disconnect stay in the order it pushed them. Private: [`Held`] and
/// [`Drain`] carry it, and neither exposes it.
#[derive(Debug)]
enum Queued {
    /// Through the loop stage of the dedupe, then
    /// [`ThreadedAdapter::on_decoded`].
    Event(Decoded),
    /// Straight to [`ThreadedAdapter::on_decoded_intent`]: the runtime holds
    /// no dedupe for an intent.
    Intent(DecodedIntent),
    /// Straight to [`ThreadedAdapter::on_record`]: the runtime holds no
    /// dedupe for a record either. Counted against its connection's records
    /// in flight until `on_record` returns.
    Record(DecodedRecord),
    /// The connection ended: [`Adapter::on_disconnected`], on the loop,
    /// behind everything the connection pushed before it. Not an event, so
    /// no count of events includes it.
    Disconnected {
        connection: ConnectionId,
        reason: DisconnectReason,
    },
}

impl Queued {
    /// The receive stamp of the payload it was decoded from. A marker came
    /// from no payload.
    fn recv_ts_ns(&self) -> Option<u64> {
        match self {
            Self::Event(decoded) => Some(decoded.recv_ts_ns),
            Self::Intent(decoded) => Some(decoded.recv_ts_ns),
            Self::Record(decoded) => Some(decoded.recv_ts_ns),
            Self::Disconnected { .. } => None,
        }
    }

    fn is_marker(&self) -> bool {
        matches!(self, Self::Disconnected { .. })
    }
}

/// What travels on the queue: an item, and the spawn index of the connection
/// that pushed it, so the loop counts it against that connection without a
/// lookup by name. A [`ConnectionId`] carries no uniqueness check.
#[derive(Debug)]
struct Item {
    index: usize,
    queued: Queued,
}

/// A value on cache lines of its own, so a core writing it does not evict a
/// neighbor another core writes. 128 bytes, since a core may fetch lines in
/// adjacent pairs.
#[derive(Debug, Default)]
#[repr(align(128))]
struct Padded<T>(T);

impl<T> std::ops::Deref for Padded<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.0
    }
}

/// One connection's counts, shared by its task and the loop. Built once, at
/// [`spawn`], one per connection.
///
/// The connection writes `pushed` at every push, and the loop writes
/// `applied` and `wake` once per batch. Each side's are padded apart, so
/// neither side's writes evict a line the other is writing. The loop never
/// reads `pushed`. Both write `in_flight`, the connection at each record and
/// the loop once per batch, so it has a line of its own too.
#[derive(Debug, Default)]
struct Counts {
    /// Every item the connection put in its outbox and the loop can still
    /// take. Only its own task writes it.
    pushed: Padded<AtomicU64>,
    /// Every item of the connection's the loop took off the queue, whether or
    /// not it reached the adapter: an event the dedupe dropped counts too.
    /// Otherwise one dropped duplicate would leave this short of `pushed` for
    /// good, and the connection would never reconnect. Advanced once per
    /// batch, by the batch's items of this connection: see [`Tally`].
    applied: Padded<AtomicU64>,
    /// The connection's records pushed and not yet applied. The connection
    /// adds one at each push; the loop takes the batch's off, with
    /// `Release`, once `on_record` has returned for every record in it, so a
    /// slot the count frees is one the loop is done reading.
    in_flight: Padded<AtomicU64>,
    /// Woken with `notify_one` after `applied` advances. A wake while nobody
    /// waits is kept as a permit, so a wake between the check and the wait
    /// is not lost. Serves the reconnect's wait and the record bound's: a
    /// connection never waits on both at once.
    wake: Notify,
}

/// One connection's share of what the loop took in one batch, counted item
/// by item on the loop and published to its [`Counts`] once, at the end of
/// the batch.
///
/// So a batch costs the loop one atomic add and one wake per connection in
/// it, not one per item. A waiter sees `applied` advance only between
/// batches, and every item the batch took is in it by then. A connection
/// that waits for the loop to take its disconnect marker sees equality once
/// the marker's batch ends, since the loop runs nothing between its last item
/// and the publish.
#[derive(Debug, Default, Clone, Copy)]
struct Tally {
    taken: u64,
    /// Of `taken`, the records, to come off the connection's records in
    /// flight.
    records: u64,
}

impl Tally {
    fn count(&mut self, queued: &Queued) {
        self.taken += 1;
        if matches!(queued, Queued::Record(_)) {
            self.records += 1;
        }
    }
}

/// One connection's way onto the queue.
///
/// The events a payload produced are offered without waiting; whatever the
/// queue cannot take is held here, in order, and [`QueuedInput`] waits for it
/// to be taken before it reads again. Held in a lock only because the delegate
/// adapter and the input are two values the driver borrows separately: both
/// are on this connection's task, so it is never contended.
#[derive(Clone)]
struct Outbox {
    /// This connection's spawn index, carried by every item it pushes.
    index: usize,
    queue: mpsc::Sender<Item>,
    held: Arc<Mutex<VecDeque<Item>>>,
    counts: Arc<Counts>,
}

impl Outbox {
    fn push(&self, queued: Queued) {
        let item = Item {
            index: self.index,
            queued,
        };
        // Counted before the send, so the loop's count never passes it.
        self.counts.pushed.fetch_add(1, Ordering::Relaxed);
        if matches!(item.queued, Queued::Record(_)) {
            // Only this connection's task adds; the loop's `Release` subtract
            // and the receive's `Acquire` load carry the ordering.
            self.counts.in_flight.fetch_add(1, Ordering::Relaxed);
        }
        let mut held = lock(&self.held);
        if !held.is_empty() {
            // Behind what is already waiting, so one connection's events stay
            // in the order it pushed them.
            held.push_back(item);
            return;
        }
        match self.queue.try_send(item) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(item)) => held.push_back(item),
            // The loop is gone, which is shutdown: nothing will apply it.
            Err(mpsc::error::TrySendError::Closed(item)) => self.discard([item]),
        }
    }

    /// Drop items the loop can no longer take, since the queue is closed,
    /// and take them back off `pushed`, and each record off `in_flight`, so
    /// both count only items the loop can still take.
    fn discard(&self, items: impl IntoIterator<Item = Item>) {
        let (mut count, mut records) = (0, 0);
        for item in items {
            count += 1;
            if matches!(item.queued, Queued::Record(_)) {
                records += 1;
            }
        }
        self.counts.pushed.fetch_sub(count, Ordering::Relaxed);
        // No loop read the slots these name, so there is nothing to order.
        self.counts.in_flight.fetch_sub(records, Ordering::Relaxed);
    }

    /// Wait until the loop has taken everything this connection pushed off
    /// the queue, or is gone. Called after [`flush`](Self::flush), so nothing
    /// is held.
    ///
    /// The loop is gone only at shutdown, which aborts this task anyway. It
    /// returns then rather than wait on counts that can no longer move: the
    /// items a closed queue still held when it closed went with it, and no
    /// count takes them back.
    async fn settled(&self) {
        loop {
            // `Acquire`, against the loop's `Release`: what the loop did for
            // those items, `on_disconnected` among them, happens before the
            // reconnect.
            let applied = self.counts.applied.load(Ordering::Acquire);
            if applied == self.counts.pushed.load(Ordering::Relaxed) {
                return;
            }
            tokio::select! {
                () = self.counts.wake.notified() => {}
                () = self.queue.closed() => return,
            }
        }
    }

    /// Wait while this connection has [`RECORDS_IN_FLIGHT`] records pushed
    /// and not yet applied, calling `waits` once if it has to.
    ///
    /// Returns too once the loop is gone, as [`settled`](Self::settled)
    /// does: a record the closed queue swallowed is never applied, and no
    /// count takes it back.
    ///
    /// Called before each receive, after [`flush`](Self::flush). So when a
    /// decode starts, fewer than the bound are in flight, and a venue's
    /// storage of `RECORDS_IN_FLIGHT + RECORDS_PER_PAYLOAD` slots is never
    /// written over a record the loop has not applied: the payload's
    /// `RECORDS_PER_PAYLOAD`, and one more for the refused record a decoder
    /// writes before its push is refused.
    async fn room_for_records(&self, waits: impl FnOnce()) {
        let mut waits = Some(waits);
        loop {
            // `Acquire`, against the loop's `Release` after `on_record`: the
            // loop's reads of the slots it freed happen before the decode
            // that writes them again.
            if self.counts.in_flight.load(Ordering::Acquire) < RECORDS_IN_FLIGHT as u64 {
                return;
            }
            if let Some(waits) = waits.take() {
                waits();
            }
            tokio::select! {
                () = self.counts.wake.notified() => {}
                () = self.queue.closed() => return,
            }
        }
    }

    /// Wait until everything held is on the queue.
    async fn flush(&self) {
        loop {
            let empty = lock(&self.held).is_empty();
            if empty {
                return;
            }
            // A slot first, then the event: a wait that is abandoned leaves
            // the event held rather than lost.
            let Ok(slot) = self.queue.reserve().await else {
                let mut held = lock(&self.held);
                self.discard(held.drain(..));
                return;
            };
            let next = lock(&self.held).pop_front();
            if let Some(decoded) = next {
                slot.send(decoded);
            }
        }
    }
}

/// The connection's transport, which will not read while events it produced
/// are still waiting for the queue, nor while its records in flight are at
/// [`RECORDS_IN_FLIGHT`], and will not reconnect while the loop has not taken
/// them.
///
/// This is where backpressure becomes a wait. [`Decoder::decode`] is
/// synchronous and cannot await a full queue, so the events it could not
/// queue are held and the *next* receive, or the next connect, waits first.
/// A connect then also waits for the loop to take everything the last session
/// pushed, its disconnect marker last, so `on_connected` runs after the loop
/// has called `on_disconnected`, and before anything of the new session.
struct QueuedInput {
    inner: Box<dyn Input>,
    outbox: Outbox,
    /// Where a wait at the record bound is counted.
    metrics: Arc<PublisherMetrics>,
}

impl Input for QueuedInput {
    fn connection(&self) -> ConnectionId {
        self.inner.connection()
    }

    fn stamp_source(&self) -> StampSource {
        self.inner.stamp_source()
    }

    fn connect(&mut self, timeout: Duration) -> BoxFuture<'_, Result<(), IngressError>> {
        let Self { inner, outbox, .. } = self;
        Box::pin(async move {
            outbox.flush().await;
            outbox.settled().await;
            inner.connect(timeout).await
        })
    }

    fn send<'a>(
        &'a mut self,
        message: UpstreamMessage<'a>,
    ) -> BoxFuture<'a, Result<(), IngressError>> {
        self.inner.send(message)
    }

    fn recv<'a>(
        &'a mut self,
        budget: Option<Duration>,
    ) -> BoxFuture<'a, Result<Received<'a>, IngressError>> {
        let Self {
            inner,
            outbox,
            metrics,
        } = self;
        Box::pin(async move {
            outbox.flush().await;
            let connection = inner.connection();
            outbox
                .room_for_records(|| metrics.ingress().record_wait(connection.as_str()))
                .await;
            inner.recv(budget).await
        })
    }

    /// Release the transport, then wait until everything this connection
    /// held is on the queue.
    ///
    /// The driver calls this on every ending — a reconnect, and the fatal one
    /// that ends the driver mid-session, for a connection the publisher
    /// carries on without. Held events would otherwise wait for the next
    /// receive that never comes, and be dropped with the task. The transport
    /// goes first, so the peer is not kept waiting on a queue it cannot see;
    /// the wait is the backpressure every receive already applies.
    fn shutdown(&mut self) -> BoxFuture<'_, ()> {
        let Self { inner, outbox, .. } = self;
        Box::pin(async move {
            inner.shutdown().await;
            outbox.flush().await;
        })
    }
}

/// The adapter one connection's driver holds: its own decoder for payloads, the
/// queue for its disconnect, the shared adapter for everything else.
///
/// Every method is written out, for the reason the inline delegate's are: a
/// forwarder that inherits a default answers for the venue with the default.
struct ConnectionAdapter<O> {
    shared: SharedThreadedAdapter,
    decoder: Box<dyn Decoder>,
    message_types: Vec<&'static str>,
    outbox: Outbox,
    observer: Arc<O>,
}

impl<O> ConnectionAdapter<O> {
    fn held(&self) -> MutexGuard<'_, Box<dyn ThreadedAdapter>> {
        lock(&self.shared)
    }
}

impl<O: IngressObserver + Send + Sync> Adapter for ConnectionAdapter<O> {
    fn message_types(&self) -> &[&'static str] {
        &self.message_types
    }

    fn source_timestamp_kind(&self) -> Option<VenueTimestampKind> {
        self.held().source_timestamp_kind()
    }

    fn poll_listings(&mut self, out: &mut dyn ListingSink) {
        self.held().poll_listings(out);
    }

    fn on_connected(
        &mut self,
        conn: ConnectionId,
        out: &mut dyn UpstreamSink,
    ) -> Result<(), AdapterError> {
        self.held().on_connected(conn, out)
    }

    fn poll_upstream(
        &mut self,
        conn: ConnectionId,
        out: &mut dyn UpstreamSink,
    ) -> Result<(), AdapterError> {
        self.held().poll_upstream(conn, out)
    }

    /// Queued, behind everything this connection pushed, for the loop to
    /// call the shared adapter's `on_disconnected` once it has applied them.
    /// Queued whether or not `on_connected` succeeded: the driver pairs a
    /// failed one with a disconnect too.
    fn on_disconnected(&mut self, conn: ConnectionId, reason: DisconnectReason) {
        self.outbox.push(Queued::Disconnected {
            connection: conn,
            reason,
        });
    }

    /// Written out for the rule, and never called: the runtime never ticks a
    /// connection. It ticks the shared box, on the publisher loop.
    fn on_tick(&mut self, now_ns: u64, out: &mut dyn EventSink) {
        self.held().on_tick(now_ns, out);
    }

    /// The decode, on this connection's task, with no lock taken.
    fn on_payload(
        &mut self,
        payload: &Payload<'_>,
        out: &mut dyn EventSink,
    ) -> Result<(), ParseError> {
        let mut sink = ConnectionSink {
            outbox: &self.outbox,
            out,
            observer: &*self.observer,
            connection: payload.connection,
            recv_ts_ns: payload.recv_ts_ns,
            records: 0,
            refused: None,
        };
        self.decoder.decode(payload, &mut sink)?;
        sink.refused.map_or(Ok(()), Err)
    }

    fn snapshot(
        &self,
        instrument: InstrumentRef,
        out: &mut dyn SnapshotSink,
    ) -> Result<DepthBound, AdapterError> {
        self.held().snapshot(instrument, out)
    }

    /// Written out for the rule, and never called: the runtime snapshots the
    /// shared box, on the publisher loop, and never a connection.
    fn snapshot_orders(
        &self,
        instrument: InstrumentRef,
        out: &mut dyn OrderSnapshotSink,
    ) -> Result<(), AdapterError> {
        self.held().snapshot_orders(instrument, out)
    }
}

/// What a decoder writes into, for one payload.
struct ConnectionSink<'a, O> {
    outbox: &'a Outbox,
    /// The driver's own sink for this payload, which counts the message type
    /// under this connection's name.
    out: &'a mut dyn EventSink,
    observer: &'a O,
    connection: ConnectionId,
    recv_ts_ns: u64,
    /// Records this payload has pushed, against [`RECORDS_PER_PAYLOAD`].
    records: usize,
    refused: Option<ParseError>,
}

impl<O: IngressObserver> DecodedSink for ConnectionSink<'_, O> {
    fn upstream_message(&mut self, message_type: &'static str) {
        self.out.upstream_message(message_type);
    }

    fn push(&mut self, event: Event<'static>, order: Order) {
        // Refused here rather than on the loop, so the parse error is counted
        // against the payload that produced it.
        if let Err(error) = carried(&event) {
            self.refused.get_or_insert(error);
            return;
        }
        self.outbox.push(Queued::Event(Decoded {
            event,
            order,
            connection: self.connection,
            recv_ts_ns: self.recv_ts_ns,
        }));
    }

    /// Behind this connection's events on the same queue, so the two kinds
    /// keep the order the decoder pushed them. No claim and no key: the
    /// runtime holds no dedupe for an intent.
    fn push_intent(&mut self, intent: Intent<'static>, order: Order) {
        // Refused here, as `push` refuses, so the parse error is counted
        // against the payload that produced it.
        if let Err(error) = carried_intent(&intent, order) {
            self.refused.get_or_insert(error);
            return;
        }
        self.outbox.push(Queued::Intent(DecodedIntent {
            intent,
            order,
            connection: self.connection,
            recv_ts_ns: self.recv_ts_ns,
        }));
    }

    /// Behind this connection's events and intents on the same queue, and
    /// counted in flight until the loop has applied it.
    fn push_record(&mut self, record: Record) -> Result<(), RecordRefused> {
        // Refused here, as `push` refuses, so the parse error is counted
        // against the payload that produced it, even by a decoder that
        // dropped the `Err`.
        if self.records >= RECORDS_PER_PAYLOAD {
            self.refused.get_or_insert(RecordRefused.into());
            return Err(RecordRefused);
        }
        self.records += 1;
        self.outbox.push(Queued::Record(DecodedRecord {
            record,
            connection: self.connection,
            recv_ts_ns: self.recv_ts_ns,
        }));
        Ok(())
    }

    /// The connection stage's duplicates, counted where they are found.
    fn duplicate(&mut self) {
        self.observer.duplicate();
    }

    fn lost_to_newer_generation(&mut self) {
        self.observer.lost_to_newer_generation();
    }
}

/// The sink a connection's driver runs against.
///
/// It sees only what the driver itself states: the decoder writes to the
/// queue, so no event reaches here. What does is the message boundary, which
/// is the upstream half of the publisher's idle guard, and that is carried to
/// the loop as a count.
struct QueueSink {
    upstream: Arc<AtomicU64>,
}

impl EventSink for QueueSink {
    fn upstream_message(&mut self, _message_type: &'static str) {
        self.upstream.fetch_add(1, Ordering::Relaxed);
    }

    /// Unreachable: the delegate adapter emits through the queue.
    fn event(&mut self, _event: Event<'_>) {}

    /// Unreachable: a decoder has no way to say it, and the queue carries
    /// events only.
    fn batch_boundary(&mut self, _batch_id: Option<u64>, _batch_ts_ns: u64) {}

    /// The stamp travels with each event, in [`Decoded::recv_ts_ns`], and
    /// with each intent, in [`DecodedIntent::recv_ts_ns`].
    fn payload_scope(&mut self, _recv_ts_ns: Option<u64>) {}

    /// The loop ends each batch instead.
    fn drained(&mut self) {}

    /// Unreachable: a decoder has no way to say it.
    fn desynchronised(&mut self, _instrument: InstrumentRef, _reason: Desync) {}

    /// Unreachable: a decoder has no way to say it.
    fn book_lost(&mut self, _reason: Desync) {}
}

/// One connection task's result, as a future the loop can poll beside the
/// others.
///
/// A panic on the connection is resumed on the loop, so it ends the process
/// as the same panic would inline. A task stopped by [`Connections::stop`]
/// never resolves.
struct Joined(Option<JoinHandle<(&'static str, IngressError)>>);

impl Future for Joined {
    type Output = (&'static str, IngressError);

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let Some(handle) = self.0.as_mut() else {
            return Poll::Pending;
        };
        let Poll::Ready(joined) = Pin::new(handle).poll(cx) else {
            return Poll::Pending;
        };
        self.0 = None;
        match joined {
            Ok(ended) => Poll::Ready(ended),
            Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
            Err(_) => Poll::Pending,
        }
    }
}

/// The connection tasks.
pub struct Connections {
    runs: Vec<(bool, Joined)>,
    aborts: Vec<tokio::task::AbortHandle>,
    /// Each connection's held events, shared with its task so that they
    /// outlive it: stopping a connection must not destroy what it decoded and
    /// could not yet queue.
    held: Vec<Arc<Mutex<VecDeque<Item>>>>,
}

/// What the connections had decoded and could not queue when they stopped,
/// one run per connection, each in the order it was pushed.
///
/// Handed from [`Connections::stop`] to [`Drain::finish`], which publishes it
/// after everything already queued: a connection's events reach its held run
/// only once the queue is full, so its queued events come first.
#[derive(Debug, Default)]
pub struct Held {
    per_connection: Vec<VecDeque<Item>>,
}

impl Held {
    /// How many events, intents and records are held, across every
    /// connection. A disconnect marker is none of them, and is not counted.
    #[must_use]
    pub fn len(&self) -> usize {
        self.per_connection
            .iter()
            .flatten()
            .filter(|item| !item.queued.is_marker())
            .count()
    }

    /// Whether no event, intent or record is held.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl Connections {
    /// The first connection **whose failure is fatal** to give up, as the
    /// inline model reports it; a connection whose failure is not is passed to
    /// `report` and dropped from the set. See the inline model's own rule in
    /// [`crate::run`].
    pub fn first_fatal_to_give_up<'a>(
        &'a mut self,
        mut report: impl FnMut(&'static str, &IngressError) + 'a,
    ) -> impl Future<Output = (&'static str, IngressError)> + 'a {
        std::future::poll_fn(move |cx| {
            poll_first_fatal_run_to_give_up(&mut self.runs, cx, &mut report)
        })
    }

    /// Stop every connection, wait until each has, and hand back what each had
    /// decoded and not yet queued.
    ///
    /// Through the path the inline model's drivers end by: the driver's
    /// future is dropped where it stands, and with it the connection's
    /// transport and its hold on the queue. A connection stops only at an
    /// await, never inside a decode, so every payload it read is decoded and
    /// its events are on the queue or in [`Held`]. Once this returns nothing
    /// more can arrive: the queue closes when it is empty, and the held runs
    /// are all that is left.
    pub async fn stop(&mut self) -> Held {
        for abort in &self.aborts {
            abort.abort();
        }
        for (_, run) in &mut self.runs {
            if let Some(handle) = run.0.take() {
                if let Err(error) = handle.await {
                    if error.is_panic() {
                        std::panic::resume_unwind(error.into_panic());
                    }
                }
            }
        }
        Held {
            per_connection: self
                .held
                .iter()
                .map(|held| std::mem::take(&mut *lock(held)))
                .collect(),
        }
    }
}

/// The loop's half: the queue, and the dedupe's loop stage.
pub struct Drain {
    queue: mpsc::Receiver<Item>,
    batch: Vec<Item>,
    dedupe: Dedupe,
    /// Each connection's counts, by spawn index. The loop advances
    /// `applied` for every item it takes, once per batch.
    counts: Vec<Arc<Counts>>,
    /// Each connection's share of the batch being applied, by spawn index,
    /// all zero between batches.
    tallies: Vec<Tally>,
    upstream: Arc<AtomicU64>,
    seen_upstream: u64,
    metrics: Arc<PublisherMetrics>,
    /// Read once per batch, for the queue wait.
    clock: Arc<dyn dz_ingress_core::Clock>,
}

impl Drain {
    /// Wait for the next batch, of at most [`BATCH`] items. `0` means every
    /// connection has ended and the queue is empty.
    ///
    /// Cancel-safe, so it can sit in a `select!` beside the tick.
    pub async fn recv(&mut self) -> usize {
        let taken = self.queue.recv_many(&mut self.batch, BATCH).await;
        if taken > 0 {
            let ingress = self.metrics.ingress();
            // The batch size and the depth count disconnect markers, since
            // each takes a place; the wait leaves them out, since a marker
            // comes from no payload. The metrics' docs say so.
            ingress.batch(taken);
            ingress.set_queue_depth(self.queue.len());
            // Against the wall clock, which is the pairing `recv_to_send`
            // uses: `recv_ts_ns` is a wall or a kernel reading, and a
            // monotonic one differenced against it means nothing. Keeping the
            // pairing also keeps the two comparable — the queue wait is the
            // first part of the same interval, measured from the same receipt.
            // Saturating, because a wall clock stepped backwards is not a
            // negative wait.
            let now_ns = self.clock.wall_ns();
            for item in &self.batch[self.batch.len() - taken..] {
                let Some(recv_ts_ns) = item.queued.recv_ts_ns() else {
                    continue;
                };
                let waited = now_ns.saturating_sub(recv_ts_ns);
                // A nanosecond count as seconds, exact far past any wait.
                #[allow(clippy::cast_precision_loss)]
                ingress.observe_queue_wait(waited as f64 / 1_000_000_000.0);
            }
        }
        taken
    }

    /// How many items are waiting on the queue, disconnect markers included.
    #[must_use]
    pub fn queued(&self) -> usize {
        self.queue.len()
    }

    /// Tell `out` about upstream messages recognised since it was last told.
    ///
    /// The idle guard's upstream half. Counted on the connections, read here,
    /// at every batch and every tick: a connection whose every copy is a
    /// duplicate puts nothing on the queue and is still an upstream that is
    /// talking.
    pub fn upstream(&mut self, out: &mut dyn EventSink) {
        let now = self.upstream.load(Ordering::Relaxed);
        if now != self.seen_upstream {
            self.seen_upstream = now;
            out.upstream_message(UPSTREAM);
        }
    }

    /// Apply the batch [`recv`](Self::recv) took, then end it: with
    /// [`EventSink::drained`] if the queue is empty, otherwise with
    /// [`BatchSink::batch_applied`].
    ///
    /// The loop stage of the dedupe runs here, and is the authority: two
    /// claims can be queued in the other order, so a `Supersedes` key is
    /// applied only above the last one applied for its instrument, and an
    /// `Identity` key only once inside its window. Each survivor reaches
    /// [`ThreadedAdapter::on_decoded`] under its own payload's receive stamp,
    /// with the shared adapter locked once for the batch.
    ///
    /// An intent skips the dedupe and reaches
    /// [`ThreadedAdapter::on_decoded_intent`] the same way, in its place in
    /// the batch. Its dedupe is the adapter's, in the decoder, so a copy the
    /// decoder did not drop is published. A record skips it too and reaches
    /// [`ThreadedAdapter::on_record`], and only once that returns is it
    /// counted off its connection's records in flight.
    ///
    /// A disconnect marker reaches [`Adapter::on_disconnected`] in its place
    /// too. Every item taken, dropped or not, advances its connection's count
    /// of items applied, which is what a reconnect waits on. The counts
    /// advance once, when the whole batch is applied.
    ///
    /// The queue is read once, after the batch. An item a connection pushes
    /// just after that read goes out in the next batch, as a payload that
    /// lands just after the inline driver's poll answered `Pending` does.
    pub fn apply(&mut self, adapter: &SharedThreadedAdapter, out: &mut dyn BatchSink) {
        self.upstream(out);
        if self.batch.is_empty() {
            return;
        }
        let Self {
            batch,
            dedupe,
            counts,
            tallies,
            metrics,
            ..
        } = self;
        let mut held = lock(adapter);
        let ingress = metrics.ingress();
        let mut scope = None;
        for Item { index, queued } in batch.drain(..) {
            'item: {
                let recv_ts_ns = match &queued {
                    Queued::Disconnected { connection, reason } => {
                        held.on_disconnected(*connection, *reason);
                        break 'item;
                    }
                    Queued::Event(decoded) => {
                        // Checked again only to name the instrument: a
                        // refused event never reached the queue.
                        let Ok(instrument) = carried(&decoded.event) else {
                            break 'item;
                        };
                        match dedupe.judge(instrument, decoded.order) {
                            Admission::Applied => {}
                            Admission::Late => {
                                ingress.late_identity();
                                break 'item;
                            }
                            _ => {
                                ingress.duplicate();
                                break 'item;
                            }
                        }
                        decoded.recv_ts_ns
                    }
                    Queued::Intent(decoded) => decoded.recv_ts_ns,
                    Queued::Record(decoded) => decoded.recv_ts_ns,
                };
                if scope != Some(recv_ts_ns) {
                    scope = Some(recv_ts_ns);
                    out.payload_scope(scope);
                }
                let mut applied = Applied {
                    out: &mut *out,
                    rescoped: false,
                    counted: None,
                };
                match &queued {
                    Queued::Event(decoded) => held.on_decoded(decoded, &mut applied),
                    Queued::Intent(decoded) => held.on_decoded_intent(decoded, &mut applied),
                    Queued::Record(decoded) => {
                        // The loop knows the record's connection, so a row
                        // whose type only the loop's state names is counted
                        // under it here.
                        applied.counted = Some((ingress, decoded.connection));
                        held.on_record(decoded, &mut applied);
                    }
                    // Applied above, and nothing is left to do for it.
                    Queued::Disconnected { .. } => {}
                }
                // The adapter scoped what it emitted to another payload, such
                // as an event it held from an earlier one: this one's stamp
                // goes back, so the next event is not measured from that
                // payload.
                if applied.rescoped {
                    out.payload_scope(scope);
                }
            }
            tallies[index].count(&queued);
        }
        published(counts, tallies);
        if scope.is_some() {
            out.payload_scope(None);
        }
        if self.queue.is_empty() {
            out.drained();
        } else {
            out.batch_applied();
        }
    }

    /// Take everything left, what [`recv`](Self::recv) took and did not
    /// apply, then the queue, then `held`, and call
    /// [`Adapter::on_disconnected`] for each disconnect marker in it, in
    /// order. Publishes nothing, since a marker emits nothing. Returns how
    /// many events, intents and records it dropped.
    ///
    /// For an exit that publishes no more: a guard exit, or a drain its
    /// deadline cut off. The driver pairs every `on_connected` with one
    /// `on_disconnected`, fatal endings included, and a marker left unapplied
    /// would break that pairing for a connection that ended before the exit.
    fn apply_markers_only(&mut self, held: &mut Held, adapter: &SharedThreadedAdapter) -> usize {
        let Self {
            queue,
            batch,
            counts,
            tallies,
            ..
        } = self;
        let mut adapter = lock(adapter);
        let mut dropped = 0;
        let left = batch
            .drain(..)
            .chain(std::iter::from_fn(|| queue.try_recv().ok()))
            .chain(held.per_connection.iter_mut().flat_map(|run| run.drain(..)));
        for Item { index, queued } in left {
            match queued {
                Queued::Disconnected { connection, reason } => {
                    adapter.on_disconnected(connection, reason);
                }
                Queued::Event(_) | Queued::Intent(_) | Queued::Record(_) => dropped += 1,
            }
            tallies[index].count(&queued);
        }
        published(counts, tallies);
        dropped
    }

    /// Publish everything the connections decoded: what is queued, until the
    /// queue is closed and empty, and then what [`Connections::stop`] found
    /// held, connection by connection, in the order each pushed it. Applied in
    /// batches of [`BATCH`], through the dedupe, exactly as a running loop
    /// applies them, a disconnect marker in its place. Returns how many events,
    /// intents and records `deadline` left unpublished: `0` is everything.
    ///
    /// For shutdown: what was received before the signal is published before
    /// the teardown runs, and what the deadline cuts off is counted rather
    /// than dropped without a word. The disconnect markers it cuts off are
    /// still applied, and publish nothing. Once the queue is empty, each batch
    /// of what was held ends drained. A deadline return also ends drained
    /// first: a batch that ended with [`BatchSink::batch_applied`] can leave a
    /// held feed's datagram open, and it must leave through `drained`, where
    /// its latency is observed and it counts as published, not through the
    /// teardown's flush.
    pub async fn finish(
        &mut self,
        mut held: Held,
        adapter: &SharedThreadedAdapter,
        out: &mut dyn BatchSink,
        deadline: Duration,
    ) -> usize {
        let until = tokio::time::Instant::now() + deadline;
        loop {
            // Checked before each batch, and not left to the timeout: a timeout
            // polls what it wraps first, so a queue that stays ready would
            // keep publishing past the deadline.
            if tokio::time::Instant::now() >= until {
                out.drained();
                return self.apply_markers_only(&mut held, adapter);
            }
            match tokio::time::timeout_at(until, self.recv()).await {
                Ok(0) => break,
                Ok(_) => self.apply(adapter, out),
                Err(_) => {
                    out.drained();
                    return self.apply_markers_only(&mut held, adapter);
                }
            }
        }
        for connection in 0..held.per_connection.len() {
            while !held.per_connection[connection].is_empty() {
                if tokio::time::Instant::now() >= until {
                    out.drained();
                    return self.apply_markers_only(&mut held, adapter);
                }
                let run = &mut held.per_connection[connection];
                let take = run.len().min(BATCH);
                self.batch.extend(run.drain(..take));
                self.metrics.ingress().batch(take);
                self.apply(adapter, out);
            }
        }
        0
    }
}

/// Publish what each connection's tally counted since the last call, and
/// zero it: one add to `applied`, one subtraction from `in_flight` if the
/// batch held records, and one wake, per connection with items in the batch,
/// and nothing for the others. Called once every item of the batch is
/// applied or dropped. `Release`, so what the loop did for the batch's items,
/// `on_disconnected` and each record's `on_record` with its reads of the
/// venue's slot among them, happens before the reconnect or the decode that
/// sees the count.
fn published(counts: &[Arc<Counts>], tallies: &mut [Tally]) {
    for (counts, tally) in counts.iter().zip(tallies) {
        let Tally { taken, records } = std::mem::take(tally);
        if taken > 0 {
            if records > 0 {
                counts.in_flight.fetch_sub(records, Ordering::Release);
            }
            counts.applied.fetch_add(taken, Ordering::Release);
            counts.wake.notify_one();
        }
    }
}

/// The sink `on_decoded` writes into: the publisher's, without the flush,
/// which is the loop's own.
struct Applied<'a> {
    out: &'a mut dyn EventSink,
    /// Whether the adapter changed the payload scope, so the loop puts the
    /// event's own back when `on_decoded` returns.
    rescoped: bool,
    /// For a record, where its upstream messages are counted and under which
    /// connection. An event's and an intent's were counted at decode.
    counted: Option<(&'a IngressMetrics, ConnectionId)>,
}

impl EventSink for Applied<'_> {
    /// Forwarded to the publisher's idle guard. For a record, counted on
    /// `dz_publisher_ingress_messages_total` under its connection first, as
    /// the driver counts a message a decoder names.
    fn upstream_message(&mut self, message_type: &'static str) {
        if let Some((ingress, connection)) = self.counted {
            ingress.message(message_type, connection.as_str());
        }
        self.out.upstream_message(message_type);
    }

    fn upstream_identity(&mut self, sid: Option<u64>, seq: Option<u64>) {
        self.out.upstream_identity(sid, seq);
    }

    fn event(&mut self, event: Event<'_>) {
        self.out.event(event);
    }

    /// Forwarded: `on_decoded` is where a threaded adapter closes a batch,
    /// since a decoder cannot.
    fn batch_boundary(&mut self, batch_id: Option<u64>, batch_ts_ns: u64) {
        self.out.batch_boundary(batch_id, batch_ts_ns);
    }

    /// Forwarded, so an event the adapter held from an earlier payload is
    /// measured from that payload's receipt. The loop states each event's own
    /// stamp before `on_decoded` and puts it back after. A scope is where the
    /// publisher sends a held datagram whose hold has expired, as inline.
    fn payload_scope(&mut self, recv_ts_ns: Option<u64>) {
        self.rescoped = true;
        self.out.payload_scope(recv_ts_ns);
    }

    /// Not forwarded: the loop ends each batch itself.
    fn drained(&mut self) {}

    fn desynchronised(&mut self, instrument: InstrumentRef, reason: Desync) {
        self.out.desynchronised(instrument, reason);
    }

    fn book_lost(&mut self, reason: Desync) {
        self.out.book_lost(reason);
    }
}

/// Start one task per connection on `workers`, and hand back the two halves.
///
/// Each input is paired with whether a fatal error on it ends the process,
/// and with the connection policy its driver runs.
/// Every connection's decoder is built here, once, from the shared adapter,
/// with one [`ClaimTable`](dz_adapter_core::ClaimTable) shared among them,
/// and is kept across reconnects. `depth` is [`QUEUE_DEPTH`] in a running
/// publisher; a test states a smaller one.
#[allow(clippy::too_many_arguments)]
pub fn spawn<K, O>(
    workers: &tokio::runtime::Handle,
    inputs: Vec<(Box<dyn Input>, bool, Policy)>,
    adapter: &SharedThreadedAdapter,
    clock: Arc<K>,
    observer: Arc<O>,
    metrics: Arc<PublisherMetrics>,
    depth: usize,
) -> (Connections, Drain)
where
    K: dz_ingress_core::Clock + 'static,
    O: IngressObserver + Send + Sync + 'static,
{
    let wall: Arc<dyn dz_ingress_core::Clock> = clock.clone();
    let (queue, receiver) = mpsc::channel(depth.max(1));
    let upstream = Arc::new(AtomicU64::new(0));
    let claims = dz_adapter_core::ClaimTable::new();
    let message_types = lock(adapter).message_types().to_vec();
    let mut runs = Vec::with_capacity(inputs.len());
    let mut aborts = Vec::with_capacity(inputs.len());
    let mut held = Vec::with_capacity(inputs.len());
    let mut counts = Vec::with_capacity(inputs.len());
    for (index, (input, ends_the_process, policy)) in inputs.into_iter().enumerate() {
        let connection = input.connection();
        let outbox = Outbox {
            index,
            queue: queue.clone(),
            held: Arc::new(Mutex::new(VecDeque::new())),
            counts: Arc::new(Counts::default()),
        };
        held.push(Arc::clone(&outbox.held));
        counts.push(Arc::clone(&outbox.counts));
        let decoder = lock(adapter).decoder(connection, claims.clone());
        let mut delegate = ConnectionAdapter {
            shared: Arc::clone(adapter),
            decoder,
            message_types: message_types.clone(),
            outbox: outbox.clone(),
            observer: Arc::clone(&observer),
        };
        let mut transport = QueuedInput {
            inner: input,
            outbox,
            metrics: Arc::clone(&metrics),
        };
        let mut sink = QueueSink {
            upstream: Arc::clone(&upstream),
        };
        let clock = Arc::clone(&clock);
        let observer = Arc::clone(&observer);
        let handle = workers.spawn(async move {
            let mut driver =
                Driver::new(&mut transport, &mut delegate, &*clock, &*observer, policy);
            (connection.as_str(), driver.run(&mut sink).await)
        });
        aborts.push(handle.abort_handle());
        runs.push((ends_the_process, Joined(Some(handle))));
    }
    (
        Connections { runs, aborts, held },
        Drain {
            queue: receiver,
            batch: Vec::with_capacity(BATCH),
            dedupe: Dedupe::new(),
            tallies: vec![Tally::default(); counts.len()],
            counts,
            upstream,
            seen_upstream: 0,
            metrics,
            clock: wall,
        },
    )
}

/// The connections' own runtime, `threads` workers named `dz-decode`, and
/// every connection [`spawn`]ed on it.
///
/// The loop is a current-thread runtime of its own, so a connection here, its
/// transport's reads and its decode, never runs on the loop's thread. The
/// runtime is handed back for the caller to shut down once the loop has
/// stopped the connections, outside any async context.
///
/// # Errors
///
/// [`StartupError::Runtime`] when the worker runtime will not start.
#[allow(clippy::too_many_arguments)]
pub(crate) fn start<K, O>(
    threads: NonZeroUsize,
    inputs: Vec<(Box<dyn Input>, bool, Policy)>,
    adapter: &SharedThreadedAdapter,
    clock: Arc<K>,
    observer: Arc<O>,
    metrics: Arc<PublisherMetrics>,
    depth: usize,
) -> Result<(tokio::runtime::Runtime, Connections, Drain), StartupError>
where
    K: dz_ingress_core::Clock + 'static,
    O: IngressObserver + Send + Sync + 'static,
{
    let workers = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads.get())
        .thread_name("dz-decode")
        .enable_all()
        .build()
        .map_err(|source| StartupError::Runtime { source })?;
    let (connections, drain) = spawn(
        workers.handle(),
        inputs,
        adapter,
        clock,
        observer,
        metrics,
        depth,
    );
    Ok((workers, connections, drain))
}

/// The publisher loop: the tick beside the queue, until a tick says to exit.
///
/// `tick` is one tick body, handed how late it starts, and `apply` applies the
/// batch just taken; both are the caller's, so this is the scheduling and
/// nothing else.
///
/// **The clock decides the tick, read between batches.** After each batch is
/// applied and before the next is taken, the loop reads `steady_ns` and runs
/// the tick body if it is due. So under a backlog the body starts within one
/// batch of `BATCH` `on_decoded` calls of the moment it is due. The sleep
/// only wakes a loop with nothing on the queue. Waiting on the sleep alone is
/// not enough: a tokio `Sleep` reads as ready only once the runtime's time
/// driver has run, and while `recv` keeps returning batches that waits on
/// tokio's cooperative budget, which held the tick for dozens of batches.
///
/// Between batches, not inside one: every event taken off the queue before
/// the tick has reached `on_decoded`, as [`Adapter::on_tick`] promises.
async fn publish(
    drain: &mut Drain,
    clock: &dyn dz_ingress_core::Clock,
    mut tick: impl FnMut(&mut Drain, Duration) -> Option<Exit>,
    mut apply: impl FnMut(&mut Drain),
) -> Exit {
    let tick_ns = u64::try_from(TICK.as_nanos()).unwrap_or(u64::MAX);
    // When the next tick is due, on the steady clock, so the tick's lateness
    // is measured from that moment, whichever of the two checks runs it.
    let mut due_ns = clock.steady_ns().saturating_add(tick_ns);
    let mut tick_due = clock.sleep(TICK);
    let mut open = true;
    loop {
        let mut slept = false;
        tokio::select! {
            biased;
            () = &mut tick_due => slept = true,
            taken = drain.recv(), if open => {
                if taken == 0 {
                    // Every connection has ended, and only one whose failure
                    // is not fatal can end without ending the process: the
                    // tick carries on.
                    open = false;
                } else {
                    apply(drain);
                }
            }
        }
        let now_ns = clock.steady_ns();
        if now_ns >= due_ns {
            if let Some(exit) = tick(drain, Duration::from_nanos(now_ns - due_ns)) {
                return exit;
            }
            // After the body, as the inline loop schedules it. Scheduled
            // before, a body that takes a whole `TICK` (a tick serving
            // snapshots) would leave the next one already due, and the loop
            // would serve ticks and never the queue.
            due_ns = clock.steady_ns().saturating_add(tick_ns);
            tick_due = clock.sleep(TICK);
        } else if slept {
            // The sleep ended before the clock says the tick is due, which a
            // clock whose sleep and reading disagree can do. A fresh one for
            // the rest, so the select does not spin on a spent future.
            tick_due = clock.sleep(Duration::from_nanos(due_ns - now_ns));
        }
    }
}

/// The threaded model's whole run, from the first connect to the drained
/// queue, for [`crate::run`] to tear down after.
///
/// # Errors
///
/// [`StartupError::Runtime`] when the worker runtime will not start.
#[allow(clippy::too_many_arguments)]
pub(crate) fn run<S: StateStore, K: Clock + Clone + 'static>(
    runtime: &tokio::runtime::Runtime,
    publisher: &RefCell<Publisher<S, K>>,
    adapter: &Arc<Mutex<Box<dyn Adapter>>>,
    shared: &SharedThreadedAdapter,
    inputs: Vec<Box<dyn Input>>,
    clock: &K,
    observer: &Arc<MetricsObserver>,
    config: &Config,
    metrics: &Arc<PublisherMetrics>,
) -> Result<Exit, StartupError> {
    let threads = config
        .decode_threads
        .unwrap_or_else(|| default_decode_threads(inputs.len()));
    eprintln!(
        "threaded input: {} connection(s) decode on {threads} worker thread(s)",
        inputs.len()
    );
    let inputs: Vec<(Box<dyn Input>, bool, Policy)> = inputs
        .into_iter()
        .map(|input| {
            let connection = input.connection();
            let ends = fatal_ends_the_process(&config.sources, connection);
            (
                input,
                ends,
                config
                    .policy_for(connection)
                    .expect("check_sources matched every input to a block"),
            )
        })
        .collect();

    let (workers, mut connections, mut drain) = start(
        threads,
        inputs,
        shared,
        Arc::new(clock.clone()),
        Arc::clone(observer),
        Arc::clone(metrics),
        QUEUE_DEPTH,
    )?;
    let exit = runtime.block_on(async {
        let exit = {
            let mut ticker = Ticker::new();
            let drain = &mut drain;
            let publishing = publish(
                drain,
                clock,
                |drain, late| {
                    drain.upstream(&mut SharedSink(publisher));
                    let now_ns = publisher.borrow().unix_ns();
                    ticker.tick(
                        publisher,
                        adapter,
                        Tick {
                            now_ns: Some(now_ns),
                            late,
                            listings: Listings::Gate,
                            snapshots: Snapshots::Clock,
                        },
                    )
                },
                |drain| drain.apply(shared, &mut SharedSink(publisher)),
            );
            let first_to_give_up = connections.first_fatal_to_give_up(|connection, error| {
                eprintln!(
                    "`{connection}` gave up. It is neither the primary nor an upstream \
                     partition, so this publisher carries on without it. Nothing retries it: \
                     its connection_state stays at 0 until this process is restarted, which is \
                     what retries it. {error}"
                );
            });
            tokio::select! {
                (connection, error) = first_to_give_up => Exit::ConsistencyGuard(
                    Inconsistency::UpstreamUnusable {
                        detail: format!("`{connection}`: {error}"),
                    },
                ),
                exit = publishing => exit,
                () = signalled() => Exit::Signal,
            }
        };
        // The connections stop first, so nothing more arrives; then, on a
        // signal, what they had queued and held behind a full queue is
        // published; then the teardown, as the inline model's.
        let held = connections.stop().await;
        let outcome = wind_down(
            &exit,
            held,
            &mut drain,
            shared,
            &mut SharedSink(publisher),
            DRAIN_DEADLINE,
        )
        .await;
        if let Some(message) = wind_down_message(&exit, outcome) {
            eprintln!("{message}");
        }
        exit
    });
    workers.shutdown_timeout(DRAIN_DEADLINE);
    Ok(exit)
}

/// What became of the decoded events, intents and records still queued or
/// held at an exit. Neither count includes a disconnect marker, which is applied either
/// way.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WoundDown {
    /// A signal: published, all but `unpublished`, which the deadline cut off.
    Drained { unpublished: usize },
    /// A guard exit: none published, and `left` of them dropped.
    Dropped { left: usize },
}

/// Drain the queue at an exit, **only for a signal.**
///
/// A signal is an orderly stop, and what was received before it is published
/// before the teardown. A guard exit is not: the idle guard found nothing
/// reaching the wire, and the consistency guard found the publisher unable to
/// describe itself truthfully, an essential egress dark or its state
/// unrecordable among them. Draining then would publish into exactly that,
/// for up to [`DRAIN_DEADLINE`]. The inline model publishes nothing after any
/// exit; a guard exit here does the same, and counts what it leaves.
///
/// A guard exit still applies every disconnect marker left, queued or held,
/// in order. A marker publishes nothing, and without it a connection that
/// ended before the exit would have its `on_connected` and no
/// `on_disconnected`.
pub(crate) async fn wind_down(
    exit: &Exit,
    mut held: Held,
    drain: &mut Drain,
    shared: &SharedThreadedAdapter,
    out: &mut dyn BatchSink,
    deadline: Duration,
) -> WoundDown {
    if matches!(exit, Exit::Signal) {
        WoundDown::Drained {
            unpublished: drain.finish(held, shared, out, deadline).await,
        }
    } else {
        WoundDown::Dropped {
            left: drain.apply_markers_only(&mut held, shared),
        }
    }
}

/// The line to log about [`wind_down`]'s outcome, if there is anything to say.
pub(crate) fn wind_down_message(exit: &Exit, outcome: WoundDown) -> Option<String> {
    match outcome {
        WoundDown::Drained { unpublished: 0 } | WoundDown::Dropped { left: 0 } => None,
        WoundDown::Drained { unpublished } => Some(format!(
            "dz-publisher-runtime: shutdown drain deadline: {unpublished} decoded event(s) were \
             still queued or held on their connections after {DRAIN_DEADLINE:?}, and are not \
             published"
        )),
        WoundDown::Dropped { left } => Some(format!(
            "dz-publisher-runtime: exit by {exit}: {left} decoded event(s) still queued or held \
             on their connections are not published, because only a signal drains"
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::atomic::AtomicU64;

    use dz_adapter_core::{InstrumentRef, Scalar, SideUpdate};
    use dz_edge_core::PortRole;
    use dz_publisher_metrics::PublisherMetricsConfig;

    /// A clock whose time moves only when something moves it: a tick body
    /// that takes a whole `TICK`, or a sleep polled before it is due, which
    /// stands in for the loop waiting.
    struct Stepped {
        now_ns: Arc<AtomicU64>,
    }

    impl dz_ingress_core::Clock for Stepped {
        fn wall_ns(&self) -> u64 {
            self.now_ns.load(Ordering::SeqCst)
        }

        fn steady_ns(&self) -> u64 {
            self.now_ns.load(Ordering::SeqCst)
        }

        fn sleep(&self, duration: Duration) -> BoxFuture<'_, ()> {
            let due = self.now_ns.load(Ordering::SeqCst)
                + u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX);
            let now_ns = Arc::clone(&self.now_ns);
            Box::pin(std::future::poll_fn(move |cx| {
                if now_ns.load(Ordering::SeqCst) >= due {
                    return Poll::Ready(());
                }
                // Waiting: a millisecond passes for every look.
                now_ns.fetch_add(1_000_000, Ordering::SeqCst);
                cx.waker().wake_by_ref();
                Poll::Pending
            }))
        }
    }

    /// A quote whose bid is `px`, from connection `index`: `a` or `b`.
    fn quote_of(index: usize, px: i64) -> Item {
        Item {
            index,
            queued: Queued::Event(Decoded {
                event: Event::Quote {
                    instrument: InstrumentRef::from_admission(0),
                    source_ts_ns: 0,
                    bid: SideUpdate::Present {
                        px: Scalar::fixed(px, 0),
                        qty: Scalar::fixed(1, 0),
                        source_count: None,
                    },
                    ask: SideUpdate::Gone,
                    venue_update_id: None,
                },
                order: Order::None,
                connection: ConnectionId::new(["a", "b"][index]),
                recv_ts_ns: 0,
            }),
        }
    }

    /// `events` quotes from connection `a`, queued for a drain that knows two
    /// connections.
    fn drain_with(events: usize) -> (Drain, mpsc::Sender<Item>) {
        drain_of((0..events).map(|n| quote_of(0, n as i64)).collect())
    }

    /// `items` queued, for a drain that knows two connections.
    fn drain_of(items: Vec<Item>) -> (Drain, mpsc::Sender<Item>) {
        let metrics = Arc::new(PublisherMetrics::new(&PublisherMetricsConfig {
            venue: "test-venue",
            source_ids: &[41],
            port_roles: &[PortRole::Mktdata],
            connections: &[],
            channels: &[],
            ingress_message_types: &[],
        }));
        let (queue, receiver) = mpsc::channel(items.len().max(1));
        for item in items {
            queue.try_send(item).expect("room for every item");
        }
        let drain = Drain {
            queue: receiver,
            batch: Vec::with_capacity(BATCH),
            dedupe: Dedupe::new(),
            counts: vec![Arc::default(), Arc::default()],
            tallies: vec![Tally::default(); 2],
            upstream: Arc::new(AtomicU64::new(0)),
            seen_upstream: 0,
            metrics,
            clock: Arc::new(crate::clock::SystemClock::new()),
        };
        // The sender is handed back so the queue stays open, as it does while
        // a connection lives.
        (drain, queue)
    }

    /// Forwards every decoded event.
    struct Forward;
    impl Adapter for Forward {
        fn message_types(&self) -> &[&'static str] {
            &[]
        }
        fn poll_listings(&mut self, _out: &mut dyn ListingSink) {}
        fn on_payload(
            &mut self,
            _payload: &Payload<'_>,
            _out: &mut dyn EventSink,
        ) -> Result<(), ParseError> {
            Ok(())
        }
    }
    impl ThreadedAdapter for Forward {
        fn decoder(
            &self,
            _conn: ConnectionId,
            _claims: dz_adapter_core::ClaimTable,
        ) -> Box<dyn Decoder> {
            unreachable!("no connection runs here")
        }
    }

    /// Counts what reaches it.
    #[derive(Default)]
    struct Counted(usize);
    impl EventSink for Counted {
        fn upstream_message(&mut self, _message_type: &'static str) {}
        fn event(&mut self, _event: Event<'_>) {
            self.0 += 1;
        }
    }
    impl BatchSink for Counted {}

    fn forward() -> SharedThreadedAdapter {
        Arc::new(Mutex::new(Box::new(Forward)))
    }

    /// Forwards each decoded event, then states what the loop half of a venue
    /// with blocks states: the batch is over.
    struct ClosesABatch;
    impl Adapter for ClosesABatch {
        fn message_types(&self) -> &[&'static str] {
            &[]
        }
        fn poll_listings(&mut self, _out: &mut dyn ListingSink) {}
        fn on_payload(
            &mut self,
            _payload: &Payload<'_>,
            _out: &mut dyn EventSink,
        ) -> Result<(), ParseError> {
            Ok(())
        }
    }
    impl ThreadedAdapter for ClosesABatch {
        fn decoder(
            &self,
            _conn: ConnectionId,
            _claims: dz_adapter_core::ClaimTable,
        ) -> Box<dyn Decoder> {
            unreachable!("no connection runs here")
        }
        fn on_decoded(&mut self, decoded: &Decoded, out: &mut dyn EventSink) {
            out.event(decoded.event);
            out.batch_boundary(Some(3), 4);
        }
    }

    /// Finds its whole book gone on the first decoded event, and says so.
    struct LosesItsBook;
    impl Adapter for LosesItsBook {
        fn message_types(&self) -> &[&'static str] {
            &[]
        }
        fn poll_listings(&mut self, _out: &mut dyn ListingSink) {}
        fn on_payload(
            &mut self,
            _payload: &Payload<'_>,
            _out: &mut dyn EventSink,
        ) -> Result<(), ParseError> {
            Ok(())
        }
    }
    impl ThreadedAdapter for LosesItsBook {
        fn decoder(
            &self,
            _conn: ConnectionId,
            _claims: dz_adapter_core::ClaimTable,
        ) -> Box<dyn Decoder> {
            unreachable!("no connection runs here")
        }
        fn on_decoded(&mut self, _decoded: &Decoded, out: &mut dyn EventSink) {
            out.book_lost(Desync::VenueResync);
        }
    }

    /// Every event and boundary that reaches it, in order.
    #[derive(Default)]
    struct Calls(Vec<String>);
    impl EventSink for Calls {
        fn upstream_message(&mut self, _message_type: &'static str) {}
        fn event(&mut self, _event: Event<'_>) {
            self.0.push("event".to_owned());
        }
        fn batch_boundary(&mut self, batch_id: Option<u64>, batch_ts_ns: u64) {
            self.0
                .push(format!("batch_boundary {batch_id:?} {batch_ts_ns}"));
        }
        fn book_lost(&mut self, reason: Desync) {
            self.0.push(format!("book_lost {reason:?}"));
        }
    }
    impl BatchSink for Calls {}

    /// One queued event, applied through the loop stage with `adapter`.
    fn apply_one(adapter: Box<dyn ThreadedAdapter>) -> Vec<String> {
        let (mut drain, queue) = drain_with(1);
        drop(queue);
        let first = drain.queue.try_recv().expect("one event is queued");
        drain.batch.push(first);
        let mut calls = Calls::default();
        drain.apply(&Arc::new(Mutex::new(adapter)), &mut calls);
        calls.0
    }

    #[test]
    fn on_decoded_may_state_a_batch_boundary() {
        // A decoder cannot state a boundary, so the loop half is where a
        // threaded venue closes a batch. The loop's sink has to pass it on.
        assert_eq!(
            apply_one(Box::new(ClosesABatch)),
            ["event", "batch_boundary Some(3) 4"]
        );
    }

    #[test]
    fn on_decoded_may_state_a_lost_book() {
        // The loop half holds the book, so it is where a threaded venue finds
        // the whole of it gone. The runtime ends the session on it.
        assert_eq!(apply_one(Box::new(LosesItsBook)), ["book_lost VenueResync"]);
    }

    #[test]
    fn a_guard_exit_publishes_nothing_more_and_says_what_it_left() {
        // The guard fired because the publisher can no longer publish
        // truthfully, or at all: draining would publish into that. What was
        // queued is counted and named with the reason instead.
        let (mut drain, _open) = drain_with(5);
        let mut out = Counted::default();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a runtime");
        let exit = Exit::IdleGuard;
        let outcome = runtime.block_on(wind_down(
            &exit,
            Held::default(),
            &mut drain,
            &forward(),
            &mut out,
            DRAIN_DEADLINE,
        ));
        assert_eq!(outcome, WoundDown::Dropped { left: 5 });
        assert_eq!(out.0, 0, "a guard exit published");
        let said = wind_down_message(&exit, outcome).expect("something to say");
        assert!(said.contains("5 decoded event(s)"), "{said}");
        assert!(said.contains("idle guard"), "{said}");
    }

    fn marker(index: usize) -> Item {
        Item {
            index,
            queued: Queued::Disconnected {
                connection: ConnectionId::new(["a", "b"][index]),
                reason: DisconnectReason::RemoteClose,
            },
        }
    }

    /// Forwards every decoded event, and logs every `on_disconnected`.
    struct Disconnects(Arc<Mutex<Vec<String>>>);
    impl Adapter for Disconnects {
        fn message_types(&self) -> &[&'static str] {
            &[]
        }
        fn poll_listings(&mut self, _out: &mut dyn ListingSink) {}
        fn on_payload(
            &mut self,
            _payload: &Payload<'_>,
            _out: &mut dyn EventSink,
        ) -> Result<(), ParseError> {
            Ok(())
        }
        fn on_disconnected(&mut self, conn: ConnectionId, reason: DisconnectReason) {
            lock(&self.0).push(format!("{conn} {}", reason.as_str()));
        }
    }
    impl ThreadedAdapter for Disconnects {
        fn decoder(
            &self,
            _conn: ConnectionId,
            _claims: dz_adapter_core::ClaimTable,
        ) -> Box<dyn Decoder> {
            unreachable!("no connection runs here")
        }
    }

    #[test]
    fn a_guard_exit_applies_the_disconnects_left_and_publishes_nothing_more() {
        // Connection a ended with three quotes queued ahead of its marker,
        // and b with a quote and its marker held behind a full queue. The
        // guard exits before the loop reaches either. Each disconnect still
        // reaches the adapter, once and in order, nothing is published, and
        // the count of what was left is the four quotes alone.
        let (mut drain, _open) = drain_of(vec![
            quote_of(0, 1),
            quote_of(0, 2),
            quote_of(0, 3),
            marker(0),
        ]);
        let held = Held {
            per_connection: vec![VecDeque::new(), VecDeque::from([quote_of(1, 4), marker(1)])],
        };
        let log = Arc::new(Mutex::new(Vec::new()));
        let adapter: SharedThreadedAdapter =
            Arc::new(Mutex::new(Box::new(Disconnects(Arc::clone(&log)))));
        let mut out = Counted::default();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a runtime");
        let exit = Exit::IdleGuard;
        let outcome = runtime.block_on(wind_down(
            &exit,
            held,
            &mut drain,
            &adapter,
            &mut out,
            DRAIN_DEADLINE,
        ));
        assert_eq!(outcome, WoundDown::Dropped { left: 4 });
        assert_eq!(out.0, 0, "a guard exit published");
        assert_eq!(*lock(&log), ["a remote_close", "b remote_close"]);
        let said = wind_down_message(&exit, outcome).expect("something to say");
        assert!(said.contains("4 decoded event(s)"), "{said}");
    }

    #[test]
    fn a_signal_exit_still_drains() {
        let (mut drain, open) = drain_with(5);
        drop(open);
        let mut out = Counted::default();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a runtime");
        let outcome = runtime.block_on(wind_down(
            &Exit::Signal,
            Held::default(),
            &mut drain,
            &forward(),
            &mut out,
            DRAIN_DEADLINE,
        ));
        assert_eq!(outcome, WoundDown::Drained { unpublished: 0 });
        assert_eq!(out.0, 5);
        assert_eq!(wind_down_message(&Exit::Signal, outcome), None);
    }

    #[test]
    fn a_tick_body_as_long_as_the_tick_does_not_starve_the_queue() {
        // Every tick body takes a whole `TICK`. If the next tick's timer were
        // started before the body, it would be due the moment the body ended,
        // and the biased select would pick the tick again for ever: the queue
        // would stop draining once the first tick fired. The clock moves a
        // millisecond per wait, so about ten batches drain before that tick:
        // twenty are queued, so the rest have to come between ticks.
        let events = 20 * BATCH;
        let (mut drain, _open) = drain_with(events);
        let clock = Stepped {
            now_ns: Arc::new(AtomicU64::new(0)),
        };
        let tick_ns = u64::try_from(TICK.as_nanos()).expect("small");
        let mut ticks = 0;
        let mut applied = 0;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("a runtime");
        let exit = runtime.block_on(publish(
            &mut drain,
            &clock,
            |_, _| {
                ticks += 1;
                clock.now_ns.fetch_add(tick_ns, Ordering::SeqCst);
                (ticks == 8).then_some(Exit::Signal)
            },
            |drain| {
                applied += drain.batch.len();
                drain.batch.clear();
            },
        ));
        assert!(matches!(exit, Exit::Signal));
        assert_eq!(applied, events, "the queue was starved by the tick");
    }

    /// A clock whose sleep never ends, and whose time moves only when the
    /// test moves it.
    struct NeverWakes {
        now_ns: Arc<AtomicU64>,
    }

    impl dz_ingress_core::Clock for NeverWakes {
        fn wall_ns(&self) -> u64 {
            self.now_ns.load(Ordering::SeqCst)
        }

        fn steady_ns(&self) -> u64 {
            self.now_ns.load(Ordering::SeqCst)
        }

        fn sleep(&self, _duration: Duration) -> BoxFuture<'_, ()> {
            Box::pin(std::future::pending())
        }
    }

    /// Which part of a connection ran on which thread, in order: `read`
    /// for the transport's receive that returned a payload, `decode`, and
    /// `on_record` on the loop.
    type Threads = Arc<Mutex<Vec<(&'static str, Option<String>, std::thread::ThreadId)>>>;

    fn note(threads: &Threads, part: &'static str) {
        let thread = std::thread::current();
        lock(threads).push((part, thread.name().map(str::to_owned), thread.id()));
    }

    /// A transport that notes the thread each receive that returned a
    /// payload ran on: the read happened in that same poll.
    struct NotesReads {
        inner: Box<dyn Input>,
        threads: Threads,
    }

    impl Input for NotesReads {
        fn connection(&self) -> ConnectionId {
            self.inner.connection()
        }

        fn stamp_source(&self) -> StampSource {
            self.inner.stamp_source()
        }

        fn connect(&mut self, timeout: Duration) -> BoxFuture<'_, Result<(), IngressError>> {
            self.inner.connect(timeout)
        }

        fn send<'a>(
            &'a mut self,
            message: UpstreamMessage<'a>,
        ) -> BoxFuture<'a, Result<(), IngressError>> {
            self.inner.send(message)
        }

        fn recv<'a>(
            &'a mut self,
            budget: Option<Duration>,
        ) -> BoxFuture<'a, Result<Received<'a>, IngressError>> {
            let Self { inner, threads } = self;
            Box::pin(async move {
                let received = inner.recv(budget).await;
                if matches!(received, Ok(Received::Payload { .. })) {
                    note(threads, "read");
                }
                received
            })
        }

        fn shutdown(&mut self) -> BoxFuture<'_, ()> {
            self.inner.shutdown()
        }
    }

    /// Pushes one record a line, and notes the thread of each decode and
    /// each `on_record`.
    struct NotesThreads(Threads);

    struct NotesDecodes(Threads);

    impl Decoder for NotesDecodes {
        fn decode(
            &mut self,
            _payload: &Payload<'_>,
            out: &mut dyn DecodedSink,
        ) -> Result<(), ParseError> {
            note(&self.0, "decode");
            out.push_record(Record(0))?;
            Ok(())
        }
    }

    impl Adapter for NotesThreads {
        fn message_types(&self) -> &[&'static str] {
            &[]
        }
        fn poll_listings(&mut self, _out: &mut dyn ListingSink) {}
        fn on_payload(
            &mut self,
            _payload: &Payload<'_>,
            _out: &mut dyn EventSink,
        ) -> Result<(), ParseError> {
            unreachable!("the threaded runtime never calls it")
        }
    }

    impl ThreadedAdapter for NotesThreads {
        fn decoder(
            &self,
            _conn: ConnectionId,
            _claims: dz_adapter_core::ClaimTable,
        ) -> Box<dyn Decoder> {
            Box::new(NotesDecodes(Arc::clone(&self.0)))
        }
        fn on_record(&mut self, _decoded: &DecodedRecord, _out: &mut dyn EventSink) {
            note(&self.0, "on_record");
        }
    }

    #[test]
    fn a_connections_reads_and_decode_run_on_a_decode_worker_and_never_on_the_loop() {
        // A file-tail connection over three lines, started as `run` starts
        // it: by `start`, before the loop's runtime runs anything and outside
        // it. Its reads and its decodes run on a `dz-decode` worker, which is
        // what moves them off the loop, and each record is applied on the
        // loop's thread.
        let dir = tempfile::tempdir().expect("a directory");
        let path = dir.path().join("rows.log");
        std::fs::write(&path, b"0\n1\n2\n").expect("written");
        let config: dz_ingress_filetail::FileTailConfig = toml::from_str(&format!(
            "path = \"{}\"\nstart = \"beginning\"",
            path.display()
        ))
        .expect("the table parses");
        let clock = Arc::new(crate::clock::SystemClock::new());
        let tail = dz_ingress_filetail::FileTailInput::new(
            ConnectionId::new("a"),
            &config,
            Arc::clone(&clock) as Arc<dyn dz_ingress_core::Clock>,
        )
        .expect("the table is valid");
        let threads = Threads::default();
        let adapter: SharedThreadedAdapter =
            Arc::new(Mutex::new(Box::new(NotesThreads(Arc::clone(&threads)))));
        let metrics = Arc::new(PublisherMetrics::new(&PublisherMetricsConfig {
            venue: "test-venue",
            source_ids: &[41],
            port_roles: &[PortRole::Mktdata],
            connections: &["a"],
            channels: &[],
            ingress_message_types: &[],
        }));
        let publisher_loop = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a runtime");
        let (workers, mut connections, mut drain) = start(
            NonZeroUsize::new(2).expect("two"),
            vec![(
                Box::new(NotesReads {
                    inner: Box::new(tail),
                    threads: Arc::clone(&threads),
                }) as Box<dyn Input>,
                true,
                Policy {
                    connect_timeout: Duration::from_secs(1),
                    backoff: dz_ingress_core::BackoffPolicy::new(
                        Duration::from_millis(10),
                        Duration::from_millis(100),
                    )
                    .expect("a valid policy"),
                    rate_limit_per_second: 0,
                    idle_timeout: None,
                },
            )],
            &adapter,
            clock,
            Arc::new(MetricsObserver::new(Arc::clone(&metrics))),
            metrics,
            QUEUE_DEPTH,
        )
        .expect("the workers start");
        let applied = |threads: &Threads| {
            lock(threads)
                .iter()
                .filter(|(part, _, _)| *part == "on_record")
                .count()
        };
        publisher_loop.block_on(async {
            while applied(&threads) < 3 {
                let taken = tokio::time::timeout(Duration::from_secs(10), drain.recv())
                    .await
                    .expect("the three lines arrive");
                assert!(taken > 0);
                drain.apply(&adapter, &mut Counted::default());
            }
            connections.stop().await;
        });
        drop(workers);

        let the_loop = std::thread::current().id();
        let threads = lock(&threads).clone();
        let parts = |wanted: &str| -> Vec<(Option<String>, std::thread::ThreadId)> {
            threads
                .iter()
                .filter(|(part, _, _)| *part == wanted)
                .map(|(_, name, id)| (name.clone(), *id))
                .collect()
        };
        for part in ["read", "decode"] {
            let ran = parts(part);
            assert_eq!(ran.len(), 3, "{part}: {threads:?}");
            for (name, id) in ran {
                assert_ne!(id, the_loop, "a {part} ran on the loop's thread");
                assert_eq!(name.as_deref(), Some("dz-decode"), "{part}");
            }
        }
        assert!(
            parts("on_record").iter().all(|(_, id)| *id == the_loop),
            "a record was applied off the loop: {threads:?}"
        );
    }

    #[test]
    fn a_threaded_backlog_delays_the_tick_by_at_most_one_batch() {
        // A queue that stays full, and an `apply` that takes `STEP_NS` a
        // batch. The sleep never ends, which is the worst a tokio `Sleep` does
        // while `recv` keeps returning batches: it reads as ready only once
        // the time driver runs, and that waits on the cooperative budget. So
        // every tick here comes from the clock read between batches, and each
        // starts within one batch of when it was due. `STEP_NS` does not
        // divide `TICK`, so a tick is late by more than nothing.
        const STEP_NS: u64 = 300_000;
        const TICKS: usize = 10;
        let tick_ns = u64::try_from(TICK.as_nanos()).expect("small");
        // The batches `TICKS` ticks take, and twice that queued, so the queue
        // never empties before the last tick.
        let batches = usize::try_from(tick_ns / STEP_NS + 1).expect("small") * TICKS;
        let (mut drain, _open) = drain_with(2 * BATCH * batches);
        let now_ns = Arc::new(AtomicU64::new(0));
        let clock = NeverWakes {
            now_ns: Arc::clone(&now_ns),
        };
        let mut lateness = Vec::new();
        let mut applied = 0;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("a runtime");
        let exit = runtime.block_on(publish(
            &mut drain,
            &clock,
            |_, late| {
                lateness.push(late);
                (lateness.len() == TICKS).then_some(Exit::Signal)
            },
            |drain| {
                now_ns.fetch_add(STEP_NS, Ordering::SeqCst);
                applied += 1;
                // A loop that ticks only on the sleep never ticks here. It
                // fails on the last queued batch rather than waiting for ever
                // on a queue that has emptied.
                assert!(
                    applied < 2 * batches,
                    "{applied} batches applied and the tick has not run {TICKS} times"
                );
                drain.batch.clear();
            },
        ));

        assert!(matches!(exit, Exit::Signal));
        assert_eq!(lateness.len(), TICKS);
        let step = Duration::from_nanos(STEP_NS);
        assert!(
            lateness.iter().all(|late| *late <= step),
            "a tick started more than one batch ({step:?}) late under a backlog: {lateness:?}"
        );
    }

    #[test]
    fn a_flush_into_a_closed_queue_takes_what_it_drops_back_off_pushed() {
        // A queue of one, full, two more held behind it, and the loop gone.
        // The flush drops the two it can no longer queue and takes them back
        // off `pushed`, which then counts only the one the closed queue
        // swallowed, as the `Closed` branch of a push already does.
        let (queue, receiver) = mpsc::channel(1);
        let outbox = Outbox {
            index: 0,
            queue,
            held: Arc::new(Mutex::new(VecDeque::new())),
            counts: Arc::default(),
        };
        for px in 0..3 {
            outbox.push(quote_of(0, px).queued);
        }
        assert_eq!(lock(&outbox.held).len(), 2, "two held behind a full queue");
        drop(receiver);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("a runtime");
        runtime.block_on(outbox.flush());
        assert!(lock(&outbox.held).is_empty());
        assert_eq!(outbox.counts.pushed.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn records_a_closed_queue_drops_come_back_off_in_flight() {
        // A queue of one, full with a record, two more held behind it, and
        // the loop gone. The flush drops the two held, and a push after it
        // finds the queue closed. Each takes its record back off
        // `in_flight` with `pushed`, so the two counts agree: only the
        // record the closed queue swallowed is left on either.
        let (queue, receiver) = mpsc::channel(1);
        let outbox = Outbox {
            index: 0,
            queue,
            held: Arc::new(Mutex::new(VecDeque::new())),
            counts: Arc::default(),
        };
        let record = |token| {
            Queued::Record(DecodedRecord {
                record: Record(token),
                connection: ConnectionId::new("a"),
                recv_ts_ns: 0,
            })
        };
        for token in 0..3 {
            outbox.push(record(token));
        }
        assert_eq!(outbox.counts.in_flight.load(Ordering::Relaxed), 3);
        drop(receiver);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("a runtime");
        runtime.block_on(outbox.flush());
        outbox.push(record(3));
        assert_eq!(outbox.counts.pushed.load(Ordering::Relaxed), 1);
        assert_eq!(outbox.counts.in_flight.load(Ordering::Relaxed), 1);
    }
}
