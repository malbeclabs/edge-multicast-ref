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
4. **When `decode` starts, at most `RECORDS_IN_FLIGHT - 1` of its connection's records are in flight, and one payload pushes at most `RECORDS_PER_PAYLOAD`.** A connection at the bound waits before its next receive, as it waits on a full queue. A record is valid only until `on_record` returns. (Decision 5)
5. **`Inline` applies a record in place**, so replay and tests run the same decoder. (Decision 6)

Connection callbacks (Part 2):

6. **`on_disconnected` crosses the queue** behind everything its connection pushed, and runs on the loop. A guard exit still applies every pending marker, so each `on_connected` keeps exactly one `on_disconnected`. (Decisions 7 and 9)
7. **A connection's next `connect` waits until the loop has taken everything it pushed off the queue**, dropped items and markers included. `on_connected` stays on the connection's task, because it writes upstream. (Decision 8)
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

The contract for that storage:

- **A record is valid only until `on_record` returns.** Then its slot is the decoder's again. A venue that needs the row later, such as a join waiting on another connection, moves it out inside `on_record`.
- **The bound alone makes reuse safe.** The loop decrements the connection's `in_flight` count with `Release` after `on_record` returns. The connection loads it with `Acquire` before its next receive (Decision 5). So the loop's reads of a slot happen before the decoder's next write to it. The queue's send orders the decoder's write before the loop's read.
- **A decoder finishes writing a slot and drops any guard on it before `push_record`.** Under `Inline`, `push_record` runs `on_record` at once (Decision 6), so a guard still held there deadlocks or aliases.

Rejected:

- **An associated type on `ThreadedAdapter`.** The runtime holds the adapter as `Arc<Mutex<Box<dyn ThreadedAdapter>>>` (`dz-venue-composition/src/registry.rs:281`). A trait object with an associated type must name it, so every venue would need its own `SharedThreadedAdapter`, and `Venue`, `run` and the threaded runtime would become generic.
- **`Box<dyn Any + Send>`.** One allocation per record, which the decoder's rule forbids, and a downcast on the loop.
- **A fixed-size inline payload, say `[u64; 4]`.** It fits no venue's row and forces each to pack and unpack.

### Decision 2. `DecodedSink::push_record`

```rust
/// Push a venue record. The loop calls `ThreadedAdapter::on_record` for it,
/// in this connection's push order, with no dedupe. Refused past
/// `RECORDS_PER_PAYLOAD` records in one payload.
fn push_record(&mut self, record: Record) -> Result<(), RecordRefused>;
```

Required, not defaulted. A default could only drop the record, and a sink that silently drops is a test that passes for the wrong reason. It is a break for an implementor of `DecodedSink` outside this repository, with a one-line fix (Breaks).

Nothing in the token can be checked. The one refusal is the per-payload cap (Decision 5): once a payload has pushed `RECORDS_PER_PAYLOAD` records, the next is refused and not queued. A `Result` is `#[must_use]`, so a decoder cannot lose a row without a warning. A decoder returns it as its payload's `ParseError`, which is counted against the payload as any parse error is.

The records the payload pushed before the refused one stay queued and are applied, while the payload is counted as a parse error. So a refused payload is half applied. Those records are valid, so dropping them would lose good rows. A venue whose rows depend on each other within one payload checks for that itself. A refused record's slot was written but never pushed, so a venue's ring advances its write index only on a successful push, or it gets ahead of the tokens.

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

Defaulted to drop, so no existing `ThreadedAdapter` changes. A venue that pushes records implements it. `out` is the same `Applied` sink `on_decoded` gets (`dz-publisher-runtime/src/threaded.rs:754-799`), scoped to the record's receive stamp, with the same rule for an event the adapter held from an earlier payload (`dz-adapter-core/src/threaded.rs:232-242`). For a record, `upstream_message` also counts `dz_publisher_ingress_messages_total{message_type, connection}` under `DecodedRecord.connection`. Today that series is counted only in the driver's per-connection sink (`dz-ingress-core/src/driver.rs:328-331`), and on the loop `upstream_message` reaches only the idle guard (`dz-publisher-runtime/src/publisher.rs:4240`). A venue that knows a row's type only from loop state would otherwise drop its rows out of the series. The loop knows the record's connection, so it counts there. A venue counts each row in one place: in `decode`, where the driver counts it, or in `on_record`, where the loop does. `on_decoded` is unchanged, since a decoder that pushes events already counts in `decode`.

### Decision 4. On the queue

- `Queued::Record(DecodedRecord)` joins the two variants.
- Neither dedupe stage sees a record. The runtime holds no key, window or claim for one.
- One connection's records, events and intents reach the loop in the order it pushed them. Across connections, in the order they reached the queue. This is the threaded design's §3g, unchanged.
- `on_record` may emit any event, a delta included. The queue's refusal of deltas protects against reordering between connections. Nothing reorders what the loop itself emits, which is why `on_decoded` and `on_tick` may already emit deltas (`dz-adapter-core/src/threaded.rs:66-67`).
- A record counts toward `BATCH`, `dz_publisher_ingress_batch_size` and `dz_publisher_ingress_queue_wait_seconds`, as an event does.

### Decision 5. A bound on records in flight

```rust
/// A connection receives only while fewer than this many of its records are
/// pushed and not yet applied.
pub const RECORDS_IN_FLIGHT: usize = 4_096;

/// The most records one payload may push. The next is refused.
pub const RECORDS_PER_PAYLOAD: usize = 64;
```

Each connection keeps an `in_flight` count. `push_record` increments it. The loop decrements it with `Release` after `on_record` returns, and wakes the connection when the count falls below the bound. `QueuedInput` already waits before every receive until its held items are queued (`dz-publisher-runtime/src/threaded.rs:240`, `:258`). It now also waits, loading `in_flight` with `Acquire`, while the count is at the bound. The connection stops reading and the transport pushes back, which is the threaded design's §3f: backpressure, never a drop.

The exact guarantee: **when `decode` starts, at most `RECORDS_IN_FLIGHT - 1` records of its connection are in flight.** The wait is checked between payloads, so one payload adds up to `RECORDS_PER_PAYLOAD` on top. A venue's storage therefore needs `RECORDS_IN_FLIGHT + RECORDS_PER_PAYLOAD` slots for the worst case: the last one holds the refused record, which a decoder that writes a slot before it pushes has already written when the push is refused (corrected in #323 from `RECORDS_IN_FLIGHT - 1 + RECORDS_PER_PAYLOAD`, which is one short). A venue that pushes one record per payload, such as a file tail's line, is never refused and needs `RECORDS_IN_FLIGHT`.

Rejected: letting the sink report its remaining headroom, so a decoder stops on its own. Every decoder would have to check it, and one that forgot would overwrite unapplied slots with no test failing. A cap the push enforces cannot be forgotten. 64 is far above one row per payload, the case every transport here has, and well below the bound. It is a constant, so a transport that needs more raises it in a release.

Without the bound, a venue's storage must hold a full queue's worth per connection, `QUEUE_DEPTH` (65,536), and slots that keep their capacity would keep it at that depth for good. 4,096 is about 110 ms of the busiest Hyperliquid node file over its recorded peak hour (37,600 lines a second on average), and 128 of the loop's batches. A loop slower than that is backpressure, which a file tail absorbs as lag and a network transport as a reconnect with a reason. Each line in that hour is at most 1,526 bytes, so a ring of 4,096 slots, for one record per payload, is about 6 MiB per connection.

It is a constant, as `QUEUE_DEPTH` and `BATCH` are, for the reason `QUEUE_DEPTH` gives (`:98-105`).

`dz_publisher_ingress_record_waits_total{connection}` counts a connection's waits at the bound. It is labelled by connection, as `dz_publisher_ingress_connection_state` is, so it says which connection waits. (`dz_publisher_ingress_duplicates_total` has no connection label.)

### Decision 6. Inline

`InPlace::push_record` calls `adapter.on_record` in place, as `InPlace::push` calls `on_decoded` (`dz-adapter-core/src/threaded.rs:1035-1052`). The record is applied while `decode` is still on the stack. A venue's storage must allow that: the decoder drops any guard on the slot before `push_record` (Decision 1), and the slot is read at once and free again before the next is written. The per-payload cap applies here too, so inline and threaded refuse the same record. `Inline` and the free `on_payload` need no other change. A replay of a recording takes the inline branch (`dz-publisher-runtime/src/run.rs:946-970`), so it applies records in place and stays a diff.

### Allocation

None per payload in the library. `Queued` moves by value. The wakes are one `tokio::sync::Notify` per connection, built once (Decision 8).

### Docs to update

- `dz-adapter-core/src/threaded.rs`, the module documentation's "Quotes, trades and order intents, and no text" section: a record is the third thing a decoder pushes.
- The threaded design, §3a (the trait sketch) and §3f (the bound), with a pointer here.

### Breaks

- `DecodedSink` gains a required method. Fix: implement `push_record`. A test sink that never sees one can `unreachable!()`.
- A threaded venue whose `on_record` calls `upstream_message` now counts `dz_publisher_ingress_messages_total` for it. No venue has records before this release, so nothing double counts.

## Part 2. Connection callbacks in order

### Background

The delegate adapter runs `on_connected`, `on_disconnected` and the upstream poll on the connection's task, under the shared adapter's lock (`dz-publisher-runtime/src/threaded.rs:313-331`). The driver's `end` calls `on_disconnected` first, then shuts the input down, and the shutdown is where the connection's held items reach the queue (`dz-ingress-core/src/driver.rs:865-878`). So `on_disconnected` can run while the connection's items are still held or queued, and the loop applies them after it. The connection can reconnect and run `on_connected` before they are applied too.

An adapter that keeps state per connection, or reads a disconnect as the end of a connection's data, sees the wrong order. No current venue depends on it, which is why #215 documented it and left the fix here. A record path makes it binding.

`on_connected` writes upstream through an `UpstreamSink` and can fail (`dz-adapter-core/src/adapter.rs:151-158`). The driver needs it on the connection's task, before the first receive.

### Decision 7. `on_disconnected` crosses the queue

The delegate's `on_disconnected` pushes `Queued::Disconnected { connection, reason }` through the connection's `Outbox`, behind everything it pushed. `Outbox::push` already puts an item behind any held ones (`:180-193`), so the marker cannot pass them. The loop calls `on_disconnected` for the marker under the lock it holds for the batch.

The driver's order in `end` stops mattering: the callback only queues the marker, and the shutdown's flush sends the held items and then the marker.

A marker counts toward `BATCH`. It is not an event, so it is not observed in `dz_publisher_ingress_queue_wait_seconds`, and it is not counted in `Held::len()` or `WoundDown`, so the exit's log line does not report a marker as a dropped event.

`on_disconnected` keeps its signature, with no `EventSink`. Giving it one would break every adapter for a need no venue has. A venue that wants to emit at a disconnect, such as closing a block or reporting a lost book, does it at the next `on_record` or `on_tick`. Both run on the same loop, after the marker and in order, and a tick comes at least once per tick interval.

### Decision 8. A reconnect waits for the loop

Each connection keeps a `pushed` count, every item it puts in its outbox, and the loop keeps the connection's `applied` count. **`applied` advances for every item the loop takes off the queue**: an event the loop's dedupe drops as `Late` or as a duplicate, an event whose `carried` check fails, a record, an intent and a marker. An item that never reached the adapter still counts. Otherwise one duplicate from the old session would leave `applied` short of `pushed` for good, and the connection would never reconnect, with no error to say why. `QueuedInput::connect` waits, after its flush and before the inner connect, until `applied` equals `pushed`. Then the driver connects and calls `on_connected` on the connection's task, under the lock, as today.

The wake is `Notify::notify_one`, which keeps a permit when nobody waits. The connection checks its count, awaits `notified()`, and checks again. A wake that comes between the check and the await is kept by the permit, not lost, as it would be under `notify_waiters`. One `Notify` per connection serves this wait and the record bound's, since one connection never waits on both at once.

The counts live in a `Vec` indexed by the connection's spawn index, built once at startup, and each queued item carries that index. A `ConnectionId` is a `&'static str` with no uniqueness check, and a lookup by it on every item would cost a hash per item.

If `on_connected` fails, the driver's `end` runs with the connection not counted as connected. The delegate still queues the marker, since the driver's pairing holds for a failed `on_connected` too (`dz-ingress-core/src/driver.rs:388`), and the next reconnect waits for it like any item.

Nothing of the new session is pushed before `on_connected` returns. So it runs after the last session's items and its disconnect have been applied, and before any item of the new session. That is #218's order: events, disconnect, reconnect, events.

Moving `on_connected` to the loop was rejected. It writes upstream and its error drives the transport's backoff, so it would need a round trip from the loop back to the connection task for every connect. A reconnect is rare, and the wait is at most a queue's worth of the loop's work.

The upstream poll, `poll_listings` and `snapshot` stay where they are. None of them is ordered against a connection's items today, and no venue needs it.

### Decision 9. Shutdown

The threaded design's §3h holds. On a signal, the loop drains the queue and then each connection's held items, in push order, under `DRAIN_DEADLINE`. A `Disconnected` marker among them is applied in its place. Shutdown calls no `on_disconnected` (the threaded design's §6), so a marker exists only for a connection that ended before the shutdown began.

**Pending markers are applied even when nothing else is.** A guard exit publishes nothing more, and a drain cut off by `DRAIN_DEADLINE` publishes nothing past it. In both cases the loop still walks what remains, queued and held, skips every item but a marker, and calls `on_disconnected` for each marker. A marker emits nothing, so this publishes nothing. It keeps the driver's pairing: every `on_connected` gets exactly one `on_disconnected`, fatal endings included (`dz-ingress-core/src/driver.rs:388`). Without it, a guard exit would leave the connections that ended before it without their `on_disconnected`, including `UpstreamUnusable`, the guard exit a process-fatal connection's own ending causes.

A connection waiting under Decision 8 at shutdown is aborted with the rest (`dz-publisher-runtime/src/threaded.rs:558-578`).

### Docs to update

- `dz-adapter-core/src/threaded.rs:202-213` and `:228-230`: the note that connection callbacks are not ordered comes out. `on_disconnected` is ordered behind its connection's items, and `on_connected` after them.
- The threaded design, §3c and §3g.

### Breaks

None in the API. In behavior: a threaded venue's `on_disconnected` now runs on the loop thread, and a reconnect waits for the loop to apply what the connection pushed.

## Part 3. The metrics endpoint's threads

### Decision 10. Name them

`dz-publisher-metrics/src/server.rs:54` and `:88` spawn with `std::thread::Builder::new().name("dz-metrics".into())`. On Linux, an unnamed thread inherits its creator's name. The accept thread at `:54` is created by the thread that calls `serve`, the loop, so it carries the loop's name, and a reading by thread name sums the loop with it. Once `:54` is named, the per-request threads at `:88` inherit `dz-metrics` from it. They are named anyway, so the name does not rest on who creates them.

`tiny_http` starts threads of its own inside `Server::http` (`:50`), and its API does not name them. They inherit the loop's name. A reading that must be the loop's alone reads the main thread by its thread ID, as a venue's loop-gate harness can.

### Breaks

None.

## Tests

- **Records, two connections.** A threaded test adapter pushes records from two connections. Its `on_record` emits quotes and market-by-order order events. They are published in each connection's push order. Mutation: put `Queued::Record` through the loop's dedupe.
- **Records, several per payload.** A payload pushes records near `RECORDS_IN_FLIGHT`, so the connection is at the bound mid-payload. Every record is applied, in order. A push past `RECORDS_PER_PAYLOAD` in one payload is refused, inline and threaded, and counted as a parse error. Mutation: drop the cap check in `push_record`.
- **The ring wraps.** A test venue keeps a ring of `RECORDS_IN_FLIGHT` slots and writes each record's sequence number into its slot. The decoder pushes more than twice the ring's size while `on_record` is held at the bound, so slots are reused under it. `on_record` checks each slot holds the number its token names. Mutation: decrement `in_flight` before `on_record` runs.
- **Reads run on the decode task.** A threaded venue's decoder, and a file-tail connection's reads, record the thread they run on. Neither is the loop's thread: both run on a `dz-decode` worker. This is #317's motivating claim. Mutation: run the connection on the loop's runtime.
- **Records, inline and threaded agree.** One recording, through the inline helper and through the threaded runtime, publishes the same messages from the Type ID on, as `the_inline_and_threaded_models_publish_the_same_intent_messages` checks for intents (`dz-publisher-runtime/tests/threaded.rs:1499`).
- **The bound.** A connection whose adapter holds `on_record` back stops receiving at `RECORDS_IN_FLIGHT` and resumes when the loop applies. `dz_publisher_ingress_record_waits_total` counts the wait. Mutation: skip the wait in `QueuedInput`.
- **#218's order.** For one connection: events, disconnect, reconnect, events. The adapter observes them in exactly that order, with records and with events, including when the queue is full at the disconnect. Mutation: call the shared adapter's `on_disconnected` from the delegate, as today.
- **A reconnect after the loop dropped old-session events.** The old session's last events are duplicates the loop's dedupe drops. The connection still reconnects, and `on_connected` runs after the drop. Mutation: advance `applied` only for items that reach the adapter. The test then times out on a paused clock.
- **`on_connected` fails.** The connection's marker is queued, `on_disconnected` runs once on the loop, and the next reconnect waits for the marker. Mutation: skip the marker when the connection was not counted as connected.
- **Shutdown.** A held `Disconnected` marker is applied after the held items before it.
- **A guard exit applies pending markers.** A connection ends, then the guard exits before its marker is applied. `on_disconnected` still runs once, nothing is published after the exit, and the exit's count of unpublished events leaves the marker out. Mutation: skip markers on a guard exit.
- **Thread names.** A test starts the metrics server from a thread with a known name and asserts the accept thread is named `dz-metrics`. It registers a collector that blocks until released, so a request's thread stays alive in `render`, and asserts that thread is named `dz-metrics` too. Mutation: spawn `:54` unnamed for the first, both unnamed for the second. An unnamed `:88` under a named `:54` inherits the name and is not observable. `tiny_http`'s own threads are not checked: they inherit the starting thread's name (Part 3).

## Breaks, for the tag message

- `DecodedSink::push_record` is required, and returns `Result<(), RecordRefused>`.
- One payload pushes at most `RECORDS_PER_PAYLOAD` records.
- A threaded venue's `on_disconnected` runs on the loop, behind its connection's items. A reconnect waits for them.
- New series: `dz_publisher_ingress_record_waits_total{connection}`.
- `on_record`'s `upstream_message` counts `dz_publisher_ingress_messages_total` under the record's connection.
- A guard exit, or a drain cut by `DRAIN_DEADLINE`, still applies pending `Disconnected` markers.
