# Venue records on the threaded model, and connection callbacks in order: plan

Breaks [the design](../specs/2026-12-24-threaded-records-and-ordered-callbacks-design.md) into ordered tasks.

## The stack

Three pull requests on top of the design's own, each based on the one before it, then one tag.

| Order | Issue | Branch base | Part of the design | Needs from the pull requests below |
|---|---|---|---|---|
| 0 | #317, #218 this design | `main` | all | nothing |
| 1 | #218 connection callbacks in order | 0 | Part 2, Decisions 7 to 9 | nothing in code |
| 2 | #317 venue records | 1 | Part 1, Decisions 1 to 6 | 1's `Queued` markers and per-connection counts, which the bound reuses |
| 3 | the metrics endpoint's threads | `main` | Part 3, Decision 10 | nothing |
| 4 | the tag | 2 and 3 merged | "Breaks, for the tag message" | all |

#218 goes first. It changes behavior for every threaded venue with no API change, so it is reviewed alone. #317 then adds the API on a queue that already orders its markers.

## Global constraints

- **The design's "How the parts fit together" overrides any part.** A record is a token. A record skips both dedupe stages. `on_disconnected` runs on the loop. `on_connected` stays on the connection's task, after the loop has applied everything its connection pushed.
- **Vocabulary:** `.github/skills/code-review/GLOSSARY.md` governs identifiers, comments, test names, error messages and commit messages.
- **Every new test fails under a mutation of the code it covers.** Each task names its central test and that test's mutation. The mutation for each further test is found and run during the task, and listed in the pull request.
- **A venue valid on `main` keeps its meaning.** Every existing test stays green without changing what it asserts, except `DecodedSink` implementors gaining `push_record`, and the doc tests on `ThreadedAdapter` that state the old disorder.
- **No wire change.** No golden changes.
- **No test sleeps.** Time is a `ManualClock`, a stated `now_ns`, or a paused tokio clock.
- **Public repository.** `scripts/check-public-repo-rules.sh`, `cargo +stable clippy --all-targets` and `cargo test` pass at every commit.

## Pull request 1: connection callbacks in order (#218)

**Base:** the design. **Design:** Part 2.

### Task 1.1: the failing order test

**Files:** `rust/publisher/dz-publisher-runtime/tests/threaded.rs`.

- [ ] A test adapter records every callback and every decoded event with its connection. One connection pushes events, ends with `RemoteClose`, reconnects and pushes events. Assert the adapter saw exactly: events, disconnect, connect, events.
- [ ] The same with the queue full at the disconnect, so the events are held when `end` runs.
- [ ] Both fail on `main`.

### Task 1.2: the `Disconnected` marker

**Files:** `rust/publisher/dz-publisher-runtime/src/threaded.rs`.

- [ ] `Queued::Disconnected { connection, reason }`.
- [ ] The delegate's `on_disconnected` pushes it through the connection's `Outbox`.
- [ ] `Drain::apply` calls `on_disconnected` for it under the batch's lock. It is not observed in the queue-wait histogram.
- [ ] `Drain::finish` applies a held marker in its place.
- [ ] A guard exit, and a drain cut by `DRAIN_DEADLINE`, walk what remains and apply only the markers. Markers are left out of `Held::len()` and `WoundDown`.
- [ ] **Central test:** task 1.1's full-queue case. **Mutation:** the delegate calls the shared adapter's `on_disconnected`, as on `main`.
- [ ] A guard exit after a connection ended: `on_disconnected` runs once, nothing is published after the exit, and the exit's unpublished count leaves the marker out. **Mutation:** skip markers on a guard exit.

### Task 1.3: a reconnect waits for the loop

**Files:** `rust/publisher/dz-publisher-runtime/src/threaded.rs`.

- [ ] Per-connection state in a `Vec` indexed by spawn index, built at startup. Each queued item carries the index.
- [ ] A `pushed` count in the `Outbox`, and an `applied` count the loop advances for every item it takes off the queue: dropped as `Late` or duplicate, a failed `carried` check, and markers included.
- [ ] One `Notify` per connection. The loop wakes it with `notify_one`. The connection checks, awaits `notified()`, and checks again.
- [ ] `QueuedInput::connect` waits for `applied == pushed` after its flush.
- [ ] **Central test:** task 1.1's first case, with the loop held between batches so the reconnect comes before the old events are applied. **Mutation:** drop the wait.
- [ ] The old session's last events are duplicates the loop drops, and the connection still reconnects. **Mutation:** advance `applied` only for items that reach the adapter (the test times out on a paused clock).
- [ ] `on_connected` fails: the marker is queued, `on_disconnected` runs once on the loop, and the next reconnect waits for it. **Mutation:** skip the marker for a connection not counted as connected.
- [ ] A shutdown while a connection waits aborts it, and the drain still applies what was queued.

### Task 1.4: docs

- [ ] `dz-adapter-core/src/threaded.rs:202-213` and `:228-230` state the new order.
- [ ] The threaded design, §3c and §3g, with a pointer to this design.

## Pull request 2: venue records (#317)

**Base:** pull request 1. **Design:** Part 1.

### Constraints for this pull request

- **New identifiers:** `Record`, `DecodedRecord`, `RecordRefused`, `DecodedSink::push_record`, `ThreadedAdapter::on_record`, `RECORDS_IN_FLIGHT`, `RECORDS_PER_PAYLOAD`, `Queued::Record`, `dz_publisher_ingress_record_waits_total`.
- **One API break:** `DecodedSink::push_record` is required.

### Task 2.1: the types and the inline path

**Files:** `rust/adapter/dz-adapter-core/src/threaded.rs`, `rust/adapter/dz-adapter-core/tests/threaded.rs`.

- [ ] `Record`, `DecodedRecord`, `RecordRefused`, `push_record` returning `Result<(), RecordRefused>`, `on_record` (defaulted to drop), `RECORDS_PER_PAYLOAD`.
- [ ] `InPlace::push_record` calls `on_record` in place, and refuses past the per-payload cap.
- [ ] **Central test:** a test decoder that writes into a one-slot store and pushes its index. Through `Inline`, `on_record` reads each slot before the next payload. **Mutation:** `InPlace::push_record` does nothing.

### Task 2.2: the queue

**Files:** `rust/publisher/dz-publisher-runtime/src/threaded.rs`, `rust/publisher/dz-publisher-runtime/tests/threaded.rs`.

- [ ] `Queued::Record`. `Drain::apply` calls `on_record` with no dedupe, under the record's payload scope.
- [ ] Records count toward `BATCH`, the batch-size histogram and the queue wait.
- [ ] For a record, `Applied::upstream_message` also counts `dz_publisher_ingress_messages_total` under `DecodedRecord.connection`. Test: a venue that calls it from `on_record` shows its rows in the series under the right connection. **Mutation:** forward to the idle guard only, as for an event.
- [ ] **Central test:** two connections push records. `on_record` emits quotes and market-by-order order events. They are published in each connection's push order. **Mutation:** route `Queued::Record` through `Dedupe::judge` with the connection as its key.
- [ ] Inline and threaded publish the same messages, from the Type ID on, for one recording.

### Task 2.3: the bound

**Files:** `rust/publisher/dz-publisher-runtime/src/threaded.rs`, `rust/publisher/dz-publisher-metrics/src/metrics/ingress.rs`.

- [ ] A per-connection `in_flight` count, incremented at `push_record` and decremented with `Release` after `on_record`. `push_record` refuses past `RECORDS_PER_PAYLOAD` in one payload. A test pushes `RECORDS_PER_PAYLOAD + 1` records in one payload and checks the first `RECORDS_PER_PAYLOAD` are applied and the payload counts one parse error.
- [ ] `QueuedInput` loads it with `Acquire` and waits while it is at `RECORDS_IN_FLIGHT`, and counts each wait on `dz_publisher_ingress_record_waits_total{connection}`.
- [ ] **Central test:** an adapter that holds `on_record` back. The connection stops receiving at the bound and resumes when the loop applies. **Mutation:** skip the wait.
- [ ] Several records per payload near the bound: all applied in order. A push past the cap is refused, inline and threaded, and counted as a parse error. **Mutation:** drop the cap check.
- [ ] The ring wraps: a ring of `RECORDS_IN_FLIGHT` slots holding each record's sequence number, more than twice its size pushed while `on_record` is held at the bound. `on_record` checks each slot. **Mutation:** decrement `in_flight` before `on_record` runs.
- [ ] Reads run on the decode task: a threaded decoder and a file-tail connection's reads record their thread, and neither is the loop's. **Mutation:** run the connection on the loop's runtime.

### Task 2.4: docs

- [ ] The module documentation's "Quotes, trades and order intents, and no text" section.
- [ ] The threaded design, §3a and §3f.

## Pull request 3: the metrics endpoint's threads

**Base:** `main`. **Design:** Part 3.

- [ ] `dz-publisher-metrics/src/server.rs:54` and `:88` name their threads `dz-metrics`.
- [ ] **Central test:** start the server from a thread with a known name, and assert the accept thread is named `dz-metrics`. **Mutation:** spawn `:54` unnamed.
- [ ] Register a collector that blocks until released, so a request's thread stays in `render`, and assert that thread is named `dz-metrics`. **Mutation:** spawn both unnamed. With `:54` named, an unnamed `:88` inherits `dz-metrics` and no test can tell, so naming `:88` is kept for clarity, not tested alone.

## The tag

Per `RELEASING.md`, once pull requests 2 and 3 merge. The tag message carries the design's "Breaks, for the tag message". The Hyperliquid book publisher moves to it in its own repository.
