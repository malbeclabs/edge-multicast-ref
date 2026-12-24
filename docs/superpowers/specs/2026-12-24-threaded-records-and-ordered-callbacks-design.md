# Venue records on the threaded model, and connection callbacks in order: design

Status: proposed. Settles issues #317 and #218, and names the metrics endpoint's threads. Every citation of this repository is at `4b5bc53` (`4b5bc53761c20e73224236f1ba042b608a3f1a9b`). A Rust path names the crate and drops the `rust/<group>/` prefix (`dz-adapter-core/src/threaded.rs` is `rust/adapter/dz-adapter-core/src/threaded.rs`). Two files are named `threaded.rs`, so each citation names its crate. "The threaded design" is `docs/superpowers/specs/2026-10-20-threaded-input-model-design.md`.

## The gap

The threaded model decodes on each connection's task and applies on the loop. It serves a venue whose events exist as soon as a payload is decoded. It does not serve a venue whose events come out of state on the loop, and its connection callbacks are not ordered against the events.

| Limit | Where | Part |
|---|---|---|
| A decoder can push only a quote, a trade or an owned intent. A venue that must join rows across connections before any event exists has nothing to push, so it stays inline, and every connection's reads and decode run on the loop | `dz-adapter-core/src/threaded.rs:304-341` (`DecodedSink`), `:449` (`carried`), `:524` (`carried_intent`) | 1 |
| `on_disconnected` runs on the connection's task, under the shared adapter's lock, before the connection's held events are flushed to the queue. The loop can apply a connection's events after its `on_disconnected`, and after its next `on_connected` | `dz-publisher-runtime/src/threaded.rs:313-331` (the delegate's callbacks); `dz-ingress-core/src/driver.rs:865-878` (`end` calls `on_disconnected`, then `shutdown`, which flushes) | 2 |
| The trait documents the disorder instead of preventing it | `dz-adapter-core/src/threaded.rs:202-213`, `:228-230` | 2 |
| The metrics endpoint's threads are unnamed, so a per-thread reading by name counts them with the thread that took the process name, the loop | `dz-publisher-metrics/src/server.rs:54`, `:88` | 3 |

The motivating venue is the Hyperliquid book publisher. It tails three node files (order statuses, book diffs, fills), joins them by block on the loop, and only then holds a book to quote from. On its canary at a US equity open, the loop thread was busy 0.69 of its worst 5-minute window, against that publisher's bound of 0.6. The loop's stage timers put the JSON decode of the node rows at 0.125 and the runtime's remainder, mostly the file-tail reads and the sends, at 0.36. The decode and the reads need no shared state. They are what the threaded model exists to move, and the record path lets that venue move them.

## Decisions at a glance

Records (Part 1):

1. **A record crosses the queue as a token, `Record(u64)`.** The venue owns the record's storage. The runtime carries the token, the connection and the receive stamp. (Decision 1)
2. **`DecodedSink::push_record` and `ThreadedAdapter::on_record`.** The first is required, the second defaulted to drop. (Decisions 2 and 3)
3. **A record skips both dedupe stages and is applied in its connection's push order.** `on_record` may emit any event, deltas included. (Decision 4)
4. **At most `RECORDS_IN_FLIGHT` records per connection are pushed and not yet applied.** A connection at the bound waits before its next receive, as it waits on a full queue. (Decision 5)
5. **`Inline` applies a record in place**, so replay and tests run the same decoder. (Decision 6)

Connection callbacks (Part 2):

6. **`on_disconnected` crosses the queue** behind everything its connection pushed, and runs on the loop. (Decision 7)
7. **A connection's next `connect` waits until the loop has applied everything it pushed.** `on_connected` stays on the connection's task, because it writes upstream. (Decision 8)
8. **Shutdown keeps the threaded design's §3h.** A marker is drained in order like an event. (Decision 9)

Metrics endpoint (Part 3):

9. **The library's two metrics threads are named `dz-metrics`.** (Decision 10)

## How the parts fit together

Part 2 makes Part 1 usable. A venue that joins rows across connections reads `on_disconnected` as "every row this connection pushed has been applied". Part 1 queues those rows, so Part 2 must queue the disconnect behind them. Both land in one release. Part 3 is independent and small.

Part 1 adds no per-payload allocation in the library. A record moves by value, eight bytes and its metadata. The venue's storage and its allocation are the venue's, under the decoder's existing rule: no allocation per payload (`dz-adapter-core/src/threaded.rs:263-266`).

## Out of scope

- Several decoders for one connection.
- Dedupe of records.
- A record that carries data by value. Decision 1 gives the reasons.
- The box `QueuedInput::recv` allocates on every receive (`dz-publisher-runtime/src/threaded.rs:256-260`). The file-tail transport boxes on every receive in the inline model too (`dz-ingress-filetail/src/tail.rs:1142`). It predates this design, and a change to it is its own issue.
- `tiny_http`'s own threads, which this repository cannot name (Part 3).

## Part 1. Records

### Background

A decoder turns a payload into owned events and pushes them (`DecodedSink::push`, `:320`). `carried` refuses everything but a quote and a trade: a delta reordered between connections corrupts a book, and an owned event cannot borrow its payload (`:41-79`). `push_intent` (`:335`) carries an owned intent under `Order::None`. The queue holds `Queued::Event(Decoded)` and `Queued::Intent(DecodedIntent)` (`dz-publisher-runtime/src/threaded.rs:147-154`). The loop drains up to `BATCH` items, takes the shared adapter's lock once per batch, runs the loop stage of the dedupe and calls `on_decoded` or `on_decoded_intent` (`:655-704`).

A venue whose events come out of a join has no event to push. Its decode yields rows, and the rows must reach one place, in each connection's order, before the join can run.

### Decision 1. A record is a token

```rust
/// A venue's own decoded record, by reference: the venue keeps what it
/// decoded, and the runtime carries this to the loop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Record(pub u64);
```

The venue chooses what the token means. The intended use is an index into storage the decoder fills and the loop reads, such as a single-producer, single-consumer ring per connection whose slots keep their capacity. Decision 5 bounds how many records a connection has in flight, so that storage has a fixed size.

Rejected:

- **An associated type on `ThreadedAdapter`.** The runtime holds the adapter as `Arc<Mutex<Box<dyn ThreadedAdapter>>>` (`dz-venue-composition/src/registry.rs:281`). A trait object with an associated type must name it, so every venue would need its own `SharedThreadedAdapter`, and `Venue`, `run` and the threaded runtime would become generic.
- **`Box<dyn Any + Send>`.** One allocation per record, which the decoder's rule forbids, and a downcast on the loop.
- **A fixed-size inline payload, say `[u64; 4]`.** It fits no venue's row and forces each to pack and unpack.

### Decision 2. `DecodedSink::push_record`

```rust
/// Push a venue record. The loop calls `ThreadedAdapter::on_record` for it,
/// in this connection's push order, with no dedupe.
fn push_record(&mut self, record: Record);
```

Required, not defaulted. A default could only drop the record, and a sink that silently drops is a test that passes for the wrong reason. It is a break for an implementor of `DecodedSink` outside this repository, with a one-line fix (Breaks).

A record cannot be refused at the push. Nothing in the token can be checked.

### Decision 3. `ThreadedAdapter::on_record` and `DecodedRecord`

```rust
/// A record and where it came from.
#[derive(Debug, Clone, Copy)]
pub struct DecodedRecord {
    pub record: Record,
    pub connection: ConnectionId,
    pub recv_ts_ns: u64,
}

/// One record, on the publisher loop, in its connection's push order.
fn on_record(&mut self, decoded: &DecodedRecord, out: &mut dyn EventSink) {
    let _ = (decoded, out);
}
```

Defaulted to drop, so no existing `ThreadedAdapter` changes. A venue that pushes records implements it. `out` is the same `Applied` sink `on_decoded` gets (`dz-publisher-runtime/src/threaded.rs:754-799`), scoped to the record's receive stamp, with the same rule for an event the adapter held from an earlier payload (`dz-adapter-core/src/threaded.rs:232-242`). It already forwards `upstream_message`, so a venue that counts a row only from loop state counts it here.

### Decision 4. On the queue

- `Queued::Record(DecodedRecord)` joins the two variants.
- Neither dedupe stage sees a record. The runtime holds no key, window or claim for one.
- One connection's records, events and intents reach the loop in the order it pushed them. Across connections, in the order they reached the queue. This is the threaded design's §3g, unchanged.
- `on_record` may emit any event, a delta included. The queue's refusal of deltas protects against reordering between connections. Nothing reorders what the loop itself emits, which is why `on_decoded` and `on_tick` may already emit deltas (`dz-adapter-core/src/threaded.rs:62-65`).
- A record counts toward `BATCH`, `dz_publisher_ingress_batch_size` and `dz_publisher_ingress_queue_wait_seconds`, as an event does.

### Decision 5. A bound on records in flight

```rust
/// The most records one connection may have pushed that the loop has not yet
/// applied. A venue's record storage holds this many, plus the most records
/// one payload pushes.
pub const RECORDS_IN_FLIGHT: usize = 4_096;
```

Each connection keeps an `in_flight` count. `push_record` increments it. The loop decrements it after `on_record` returns and wakes the connection when the count falls below the bound. `QueuedInput` already waits before every receive until its held items are queued (`dz-publisher-runtime/src/threaded.rs:240`, `:258`). It now also waits while `in_flight` is at the bound. The connection stops reading and the transport pushes back, which is the threaded design's §3f: backpressure, never a drop.

Without the bound, a venue's storage must hold a full queue's worth per connection, `QUEUE_DEPTH` (65,536), and slots that keep their capacity would keep it at that depth for good. 4,096 is about 110 ms of the busiest Hyperliquid node file over its recorded peak hour (37,600 lines a second on average), and 128 of the loop's batches. A loop slower than that is backpressure, which a file tail absorbs as lag and a network transport as a reconnect with a reason. Each line in that hour is at most 1,526 bytes, so a ring of 4,097 slots is about 6 MiB per connection.

It is a constant, as `QUEUE_DEPTH` and `BATCH` are, for the reason `QUEUE_DEPTH` gives (`:98-105`).

`dz_publisher_ingress_record_waits_total` counts a connection's waits at the bound, labelled as `dz_publisher_ingress_duplicates_total` is.

### Decision 6. Inline

`InPlace::push_record` calls `adapter.on_record` in place, as `InPlace::push` calls `on_decoded` (`dz-adapter-core/src/threaded.rs:1035-1052`). The record is applied while `decode` is still on the stack. A venue's storage must allow that: the slot written is read at once and released before the next is written. `Inline` and the free `on_payload` need no other change. A replay of a recording takes the inline branch (`dz-publisher-runtime/src/run.rs:946-970`), so it applies records in place and stays a diff.

### Allocation

None per payload in the library. `Queued` moves by value. The bound's wake is a `tokio::sync::Notify` per connection, built once.

### Docs to update

- `dz-adapter-core/src/threaded.rs`, the module documentation's "Quotes, trades and order intents, and no text" section: a record is the third thing a decoder pushes.
- The threaded design, §3a (the trait sketch) and §3f (the bound), with a pointer here.

### Breaks

- `DecodedSink` gains a required method. Fix: implement `push_record`. A test sink that never sees one can `unreachable!()`.

## Part 2. Connection callbacks in order

### Background

The delegate adapter runs `on_connected`, `on_disconnected` and the upstream poll on the connection's task, under the shared adapter's lock (`dz-publisher-runtime/src/threaded.rs:313-331`). The driver's `end` calls `on_disconnected` first, then shuts the input down, and the shutdown is where the connection's held items reach the queue (`dz-ingress-core/src/driver.rs:865-878`). So `on_disconnected` can run while the connection's items are still held or queued, and the loop applies them after it. The connection can reconnect and run `on_connected` before they are applied too.

An adapter that keeps state per connection, or reads a disconnect as the end of a connection's data, sees the wrong order. No current venue depends on it, which is why #215 documented it and left the fix here. A record path makes it binding.

`on_connected` writes upstream through an `UpstreamSink` and can fail (`dz-adapter-core/src/adapter.rs:151-158`). The driver needs it on the connection's task, before the first receive.

### Decision 7. `on_disconnected` crosses the queue

The delegate's `on_disconnected` pushes `Queued::Disconnected { connection, reason }` through the connection's `Outbox`, behind everything it pushed. `Outbox::push` already puts an item behind any held ones (`:180-193`), so the marker cannot pass them. The loop calls `on_disconnected` for the marker under the lock it holds for the batch.

The driver's order in `end` stops mattering: the callback only queues the marker, and the shutdown's flush sends the held items and then the marker.

A marker counts toward `BATCH`. It is not an event, so it is not observed in `dz_publisher_ingress_queue_wait_seconds`.

### Decision 8. A reconnect waits for the loop

Each connection keeps a `pushed` count (every item it puts in its outbox) and the loop keeps the connection's `applied` count. `QueuedInput::connect` waits, after its flush and before the inner connect, until `applied` equals `pushed`. Then the driver connects and calls `on_connected` on the connection's task, under the lock, as today.

Nothing of the new session is pushed before `on_connected` returns. So it runs after the last session's items and its disconnect have been applied, and before any item of the new session. That is #218's order: events, disconnect, reconnect, events.

Moving `on_connected` to the loop was rejected. It writes upstream and its error drives the transport's backoff, so it would need a round trip from the loop back to the connection task for every connect. A reconnect is rare, and the wait is at most a queue's worth of the loop's work.

The upstream poll, `poll_listings` and `snapshot` stay where they are. None of them is ordered against a connection's items today, and no venue needs it.

### Decision 9. Shutdown

The threaded design's §3h holds. On a signal, the loop drains the queue and then each connection's held items, in push order, under `DRAIN_DEADLINE`. A `Disconnected` marker among them is applied in its place. A guard exit applies nothing more. Shutdown calls no `on_disconnected` (the threaded design's §6), so a marker exists only for a connection that ended before the shutdown began.

A connection waiting under Decision 8 at shutdown is aborted with the rest (`dz-publisher-runtime/src/threaded.rs:558-578`).

### Docs to update

- `dz-adapter-core/src/threaded.rs:202-213` and `:228-230`: the note that connection callbacks are not ordered comes out. `on_disconnected` is ordered behind its connection's items, and `on_connected` after them.
- The threaded design, §3c and §3g.

### Breaks

None in the API. In behavior: a threaded venue's `on_disconnected` now runs on the loop thread, and a reconnect waits for the loop to apply what the connection pushed.

## Part 3. The metrics endpoint's threads

### Decision 10. Name them

`dz-publisher-metrics/src/server.rs:54` and `:88` spawn with `std::thread::Builder::new().name("dz-metrics".into())`. An unnamed thread takes the process's name, which is also the loop thread's. A reading by thread name then sums the loop with these threads.

`tiny_http` starts threads of its own inside `Server::http` (`:50`), and its API does not name them. They keep the process name. A reading that must be the loop's alone reads the main thread by its thread ID, as a venue's loop-gate harness can.

### Breaks

None.

## Tests

- **Records, two connections.** A threaded test adapter pushes records from two connections. Its `on_record` emits quotes and market-by-order order events. They are published in each connection's push order. Mutation: put `Queued::Record` through the loop's dedupe.
- **Records, inline and threaded agree.** One recording, through the inline helper and through the threaded runtime, publishes the same messages from the Type ID on, as `the_inline_and_threaded_models_publish_the_same_intent_messages` checks for intents (`dz-publisher-runtime/tests/threaded.rs:1499`).
- **The bound.** A connection whose adapter holds `on_record` back stops receiving at `RECORDS_IN_FLIGHT` and resumes when the loop applies. `dz_publisher_ingress_record_waits_total` counts the wait. Mutation: skip the wait in `QueuedInput`.
- **#218's order.** For one connection: events, disconnect, reconnect, events. The adapter observes them in exactly that order, with records and with events, including when the queue is full at the disconnect. Mutation: call the shared adapter's `on_disconnected` from the delegate, as today.
- **Shutdown.** A held `Disconnected` marker is applied after the held items before it.
- **Thread names.** A test starts the metrics server and finds no thread under it without a name.

## Breaks, for the tag message

- `DecodedSink::push_record` is required.
- A threaded venue's `on_disconnected` runs on the loop, behind its connection's items. A reconnect waits for them.
- New series: `dz_publisher_ingress_record_waits_total`.
