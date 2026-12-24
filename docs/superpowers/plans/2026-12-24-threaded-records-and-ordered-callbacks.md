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
- [ ] **Central test:** task 1.1's full-queue case. **Mutation:** the delegate calls the shared adapter's `on_disconnected`, as on `main`.

### Task 1.3: a reconnect waits for the loop

**Files:** `rust/publisher/dz-publisher-runtime/src/threaded.rs`.

- [ ] A per-connection `pushed` count in the `Outbox`, an `applied` count the loop advances, and a `Notify` the loop wakes when `applied` catches up.
- [ ] `QueuedInput::connect` waits for `applied == pushed` after its flush.
- [ ] **Central test:** task 1.1's first case, with the loop held between batches so the reconnect comes before the old events are applied. **Mutation:** drop the wait.
- [ ] A shutdown while a connection waits aborts it, and the drain still applies what was queued.

### Task 1.4: docs

- [ ] `dz-adapter-core/src/threaded.rs:202-213` and `:228-230` state the new order.
- [ ] The threaded design, §3c and §3g, with a pointer to this design.

## Pull request 2: venue records (#317)

**Base:** pull request 1. **Design:** Part 1.

### Constraints for this pull request

- **New identifiers:** `Record`, `DecodedRecord`, `DecodedSink::push_record`, `ThreadedAdapter::on_record`, `RECORDS_IN_FLIGHT`, `Queued::Record`, `dz_publisher_ingress_record_waits_total`.
- **One API break:** `DecodedSink::push_record` is required.

### Task 2.1: the types and the inline path

**Files:** `rust/adapter/dz-adapter-core/src/threaded.rs`, `rust/adapter/dz-adapter-core/tests/threaded.rs`.

- [ ] `Record`, `DecodedRecord`, `push_record`, `on_record` (defaulted to drop).
- [ ] `InPlace::push_record` calls `on_record` in place.
- [ ] **Central test:** a test decoder that writes into a one-slot store and pushes its index. Through `Inline`, `on_record` reads each slot before the next payload. **Mutation:** `InPlace::push_record` does nothing.

### Task 2.2: the queue

**Files:** `rust/publisher/dz-publisher-runtime/src/threaded.rs`, `rust/publisher/dz-publisher-runtime/tests/threaded.rs`.

- [ ] `Queued::Record`. `Drain::apply` calls `on_record` with no dedupe, under the record's payload scope.
- [ ] Records count toward `BATCH`, the batch-size histogram and the queue wait.
- [ ] **Central test:** two connections push records. `on_record` emits quotes and market-by-order order events. They are published in each connection's push order. **Mutation:** route `Queued::Record` through `Dedupe::judge` with the connection as its key.
- [ ] Inline and threaded publish the same messages, from the Type ID on, for one recording.

### Task 2.3: the bound

**Files:** `rust/publisher/dz-publisher-runtime/src/threaded.rs`, `rust/publisher/dz-publisher-metrics/src/metrics/ingress.rs`.

- [ ] A per-connection `in_flight` count, incremented at `push_record` and decremented after `on_record`.
- [ ] `QueuedInput` waits while it is at `RECORDS_IN_FLIGHT`, and counts each wait.
- [ ] **Central test:** an adapter that holds `on_record` back. The connection stops receiving at the bound and resumes when the loop applies. **Mutation:** skip the wait.

### Task 2.4: docs

- [ ] The module documentation's "Quotes, trades and order intents, and no text" section.
- [ ] The threaded design, §3a and §3f.

## Pull request 3: the metrics endpoint's threads

**Base:** `main`. **Design:** Part 3.

- [ ] `dz-publisher-metrics/src/server.rs:54` and `:88` name their threads `dz-metrics`.
- [ ] **Central test:** start the server, list `/proc/self/task/*/comm`, and find `dz-metrics`. **Mutation:** spawn unnamed.

## The tag

Per `RELEASING.md`, once pull requests 2 and 3 merge. The tag message carries the design's "Breaks, for the tag message". The Hyperliquid book publisher moves to it in its own repository.
