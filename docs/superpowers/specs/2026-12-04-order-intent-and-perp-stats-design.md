# Order-intent and perp-stats across the codec, the boundary, the lowering and the runtime: design

Status: proposed. Settles issue #251. Every citation of this repository is at `64a29ef` (`64a29ef7c419bc0d569c3e20befa7e9512ca541a`), the top of the market-by-order stack (`gm/mbo-conformance`, #265's branch). One rule postdates it: #283's review fix `99d2691`, which gives a UDS record that names no instrument an empty symbol. Wire citations are `malbeclabs/edge-feed-spec` at `79b2ed8`: order-intent `3.2.0`, perp-stats `3.1.0`; checker citations (`tools/conformance/...`) are at the same commit. Paths are relative to the repository root, except inside the three parts, where a Rust path names the crate and drops the `rust/<group>/` prefix (`dz-adapter-core/src/event.rs` is `rust/adapter/dz-adapter-core/src/event.rs`). Two files are named `threaded.rs`, so each citation names its crate. A bare `spec.md:<line>` is `order-intent/spec.md` in Parts 1 and 2 and `perp-stats/spec.md` in Part 3.

## The gap

`edge-feed-spec` defines two feeds the publisher crates cannot send. Neither has a codec crate, an event, a lowering or a `FeedSpec`, and both differ in shape from the book feeds:

| Limit | Where | Part | Built by |
|---|---|---|---|
| No crate encodes an order-intent or a perp-stats message | `rust/codec/` holds five crates (`rust/Cargo.toml:4-8`) | 1, 3 | #266, #270 |
| `CARRIES` and `SIZES` cannot tell `OrderNew` from `PerpStats`: both are `0x30` at 124 bytes | `dz-edge-core/src/datagram.rs:253-271`; `order-intent/spec.md:127`, `perp-stats/spec.md:78` | 1 | #266, #270 |
| No golden vector for either feed, and `order-cancel-v3.bin` already names market-by-order's `OrderCancel` | `testdata/golden/` | 1, 3 | #266, #270 |
| `Event` cannot state an intent, nor a perpetual's funding, open interest or mark | `dz-adapter-core/src/event.rs:30-218` | 1, 3 | #267, #271 |
| Every `Event` names an instrument; `ScheduleCancel` has none | `dz-adapter-core/src/sink.rs:150-151`, `order-intent/spec.md:205` | 1 | #267 |
| A derived `Instrument ID` can be `0xFFFFFFFF`, which order-intent reserves for "no instrument" | `dz-publisher-refdata/src/registry.rs:1612-1634` | 1 | #267 |
| Nothing lowers an intent; the lowering scales only at an instrument's exponents, and perp-stats fixes two by protocol | `dz-publisher-lowering/src/lib.rs:50-55`, `scale.rs:154-217`; `perp-stats/spec.md:55-58` | 1, 3 | #267, #271 |
| The UDS record encoding has no kind for either | `dz-adapter-uds/src/record.rs:63-147` | 1, 3 | #267, #271 |
| A document cannot name either feed | `dz-venue-composition/src/config.rs:298-323` | 2, 3 | #268, #272 |
| A shard holds top-of-book and one depth feed, and no third send path | `dz-publisher-runtime/src/publisher.rs:186-198` | 2, 3 | #268, #272 |
| Nothing fixes order-intent's `Channel ID` | `order-intent/spec.md:69`, `:93` against `dz-publisher-runtime/src/config.rs:1745-1790` | 2 | #268 |
| The teardown sends `EndOfSession` on every channel instance; order-intent reserves `0x06` | `publisher.rs:1953-1969`; `order-intent/spec.md:125` | 2 | #268 |
| No dedupe rule the runtime holds fits an action | `dz-adapter-core/src/threaded.rs:286-313`, `:698-707`, `:757-778` | 2 | #269 |
| The queue carries quotes and trades only, as `Event<'static>`, and a borrowed intent cannot be one | `dz-adapter-core/src/threaded.rs:41-55`, `:262-267`, `:315-329` | 2 | #269 |
| Admission takes any asset class; perp-stats carries perpetuals only | `registry.rs:1470-1504`; `perp-stats/spec.md:165` | 3 | #272 |
| The poll transport turns an unchanged body into liveness, so a quiet poll would send no pass | `dz-ingress-poll/src/poll.rs:462-467` | 3 | #272 |
| The egress labels know neither feed's messages | `dz-publisher-metrics/src/labels.rs:512-567` | 2, 3 | #268, #272 |
| `dz-conformance` judges neither feed | edge-feed-spec #59, #60; `tools/conformance/main.go:25` | 2, 3 | #268, #272 |

One design settles them before any is built. Order-intent is built next, as four stacked pull requests on this design's own (#251). Perp-stats is built later, as three more on top. The plan gives the order.

## Decisions at a glance

Numbered across the document. Each item ends with the decision it summarizes, by part, which is how the parts and the plan cite it.

Order-intent, the codec and the boundary (Part 1):

1. **`dz-edge-order-intent`** holds the feed (magic `0x494F`) and its five messages, wire-shaped: a conditional field is held as its bytes, with a reader accessor that applies the receiver's rule. `Side`, `OrderType`, `TimeInForce`, `Grouping` and `EventFlags` are newtypes over the wire byte. (Part 1, Decisions 1 to 3)
2. **The codec holds the unused-field rule by refusing, not masking.** Encode writes every field as held. `defect` names a set field whose condition is not met, and the push refuses it. (Part 1, Decision 4)
3. **A message may name the one feed it belongs to.** `AppMessage::FEED_MAGIC`, defaulted to `None`, is checked by the builder after `SIZES`. The five intent messages state `0x494F` (#266), and `PerpStats` states `0x4450` (#270). (Part 1, Decision 5; Part 3, Decision 3)
4. **Golden vectors are transcribed from the spec tables**: eight `order-intent-*` files and two `perp-stats-*` files, read by Rust only. (Part 1, Decision 6; Part 3, 3.1)
5. **One borrowed `Event::Intent(&'a Intent<'a>)`.** `Event` stays 152 bytes. (Part 1, Decision 7)
6. **"Not present" is a type at the boundary.** Every conditional field is an `Option` or an enum case, and the lowering derives every flag bit that marks presence. (Part 1, Decision 8)
7. **Account-wide is a kind, not a field.** `IntentKind::ScheduleCancel` has no instrument and no entry position. The registry declines a derived `0xFFFFFFFF`. (Part 1, Decision 9)
8. **`lower_intent` is one stateless function.** It is exact or refused by the five existing reasons, and returns the reason. (Part 1, Decision 10)
9. **UDS record kinds 11 to 15**, one per intent kind. Kind 15 carries an empty symbol. (Part 1, Decision 11)

Order-intent, the runtime and the threaded model (Part 2):

10. **`FeedSpec::OrderIntent`**, on mktdata and refdata, with no snapshot role. (Part 2, Decision 1)
11. **Order-intent may share a shard with top-of-book and a depth feed, on `Channel ID` 0 only** (`StartupError::OrderIntentChannelNotZero`), **and on one shard per document** (`StartupError::OrderIntentOnTwoShards`). The documented deployment runs it alone, in one process per venue. (Part 2, Decisions 2 and 3)
12. **`ShardFeeds` gains an `order_intent` slot** with its own era. The feed packs live, heartbeats on mktdata, and takes its shard's paced definitions and manifest. (Part 2, Decisions 4 and 6)
13. **An intent goes to the one order-intent shard**: an instrument's by `shard_of`, an account-wide one once, with that shard's `Source ID`. (Part 2, Decision 5)
14. **No `EndOfSession`** on a feed whose `CARRIES` lacks `0x06`. (Part 2, Decision 7)
15. **A restart is a new era**: `Reset Count` plus one, each port's sequence from 0, and the file tail attached at the end. (Part 2, Decision 8)
16. **The runtime does not dedupe intents.** The adapter claims an action in its decoder, before signer recovery. (Part 2, Decision 9)
17. **An intent crosses the queue owned**, through `DecodedSink::push_intent(Intent<'static>, Order)`, which accepts only `Order::None`, and a defaulted `ThreadedAdapter::on_decoded_intent`. `carried()` keeps its signature. (Part 2, Decisions 10 and 11)
18. **`Inline` drives the same decoder**, so both models publish the same messages in the same order. Publication follows push order, and a venue that needs a pool runs it inside its one decoder per connection. (Part 2, Decisions 12 to 14)
19. **Five egress labels**, four new bucket bounds, the feed label `order-intent`, and `event_kind` `book_update`. (Part 2, Decision 15)
20. **Correctness without a checker**: the golden vectors on the wire, a self-check suite over a recording, and the recorder reading it to the end. (Part 2, Decision 16)

Perp-stats (Part 3):

21. **`dz-edge-perp-stats`** holds `PerpStatsFeed` and one message, `PerpStats`. The fixed exponents are codec constants, and `0`, the wire's marker for a missing value, is named once. (Part 3, Decisions 1 and 2)
22. **One borrowed `Event::PerpStats { instrument, stats: &'a PerpStats<'a> }` per instrument.** Every value is an `Option`; the integer ones hold a `NonZero`. (Part 3, Decision 4)
23. **The wire's `Source Timestamp` is the fetch time**, `fetched_ts_ns`, copied from `Payload::recv_ts_ns`. One pass carries one value. (Part 3, Decision 5)
24. **Perp-stats never crosses the threaded queue.** (Part 3, Decision 6)
25. **`lower_perp_stats` is a free function.** Prices and quantities scale at the instrument's exponents, through its contract factor; rates and the notional at the fixed exponents, without one. **A field that does not convert is published unavailable and counted**; only an unknown instrument refuses the message. (Part 3, Decisions 7 and 8)
26. **UDS record kind 16.** (Part 3, 3.2)
27. **`FeedSpec::PerpStats`, two ports, packed live. A perp-stats shard names no other feed** (`StartupError::PerpStatsNotAlone`) **and admits perpetuals only** (`Refusal::AssetClassNotCarried`). (Part 3, Decisions 9 to 11)
28. **No latency arrival, and nothing paced.** The adapter emits the whole pass from the poll's payload. (Part 3, Decisions 11 and 12)
29. **`dz-ingress-poll` gains `deliver_unchanged`**, so every poll is a payload and every poll is a pass. (Part 3, Decision 13)
30. **One new egress message type, `perp_stats`**, and no new bucket bound. (Part 3, 3.5)
31. **CI judges perp-stats with a local judge in `dz-recorder-e2e`** until the checker exists. (Part 3, 3.6)

## How the parts fit together

The three parts were drafted separately against `64a29ef`. These rules join them, and they override any part that reads otherwise.

### `0x30` on two feeds

`0x30` is `OrderNew` on order-intent (`order-intent/spec.md:127`) and `PerpStats` on perp-stats (`perp-stats/spec.md:78`), both 124 bytes on mktdata. The magic is the only thing on the wire that separates them (open question 1). Every place the workspace reads a Type ID, found by searching `rust/` for `TYPE_ID =>`, `type_id`, `buf[0]` and `bytes[0]`, and `go/` for `switch mh.Type`:

| Place | Dispatches on | Today, for `0x30` | Fixed by |
|---|---|---|---|
| `DatagramBuilder::push`, `dz-edge-core/src/datagram.rs:247-281` | **the Type ID alone**: `CARRIES`, then `SIZES` | Would accept `PerpStats` in an order-intent datagram, and `OrderNew` in a perp-stats one | #266 adds `FEED_MAGIC` and states it on the five intent messages; #270 states it on `PerpStats` (Part 1, Decision 5) |
| The recorder's wire walk, `WireCapture::absorb_message`, `dz-recorder-relower/src/wire.rs:394-482` | **the Type ID alone**, after a per-datagram magic gate (`:337`, `:356`) | Both fall to `_ => unknown_type` (`:480`), safe only because it decodes neither | Nothing to fix here: #267 pins the order-intent count, #272 the perp-stats count. The follow-up that decodes either passes `expected_magic` into `absorb_message` and matches on the pair. `0x20` already shows the hazard: market-by-order's 36-byte `SnapshotBegin` reaches market-by-price's decoder and is counted `undecodable` |
| `Datagram::decode`, `dz-edge-core/src/walk.rs:50-60` | the magic, required | Refuses the other feed's datagram | Needs nothing |
| `dz-recorder-events`, `dz-recorder-rows` | `MessageBody`, built by the wire walk | Never see `0x30` | Needs nothing |
| `dz-recorder-health`, `src/observer.rs:589-593` | the magic and schema version per feed | Counts the datagram under its feed | Needs nothing |
| The conformance glue: `dz-recorder-conformance/src/tool.rs:306-307`, `:392`; `dz-recorder-load` `rule_set_feed` | the feed name | No checker for either feed | Follow-up 2 |
| `EgressMessageType`, `dz-publisher-metrics/src/labels.rs:512-540` | a variant chosen at a typed push site | No variant | #268 and #272 add labels; not a dispatch |
| `dz-adapter-uds` record kinds | this encoding's own numbers | n/a | Needs nothing |
| Go parsers, `go/marketbyorder-parser/marketbyorder.go:63-284` and the other two | their own magic, then `mh.Type` | No parser for either feed; each skips an unknown type (`:281-284`) | Follow-up 1 |
| `testdata/golden/manifest.json` | the file name | n/a | Each feed's files take its `NAME` as a prefix (#266, #270) |

So the workspace relies on the magic in one place it does not check it, the builder, and #266 closes that. The recorder relies on it correctly, by decoding neither message.

### Event shapes

- **Order-intent** is one borrowed `Event::Intent(&'a Intent<'a>)` (Part 1, Decision 7). `Event` stays 152 bytes; by value it would be 224.
- **Perp-stats** is `Event::PerpStats { instrument, stats: &'a PerpStats<'a> }`, borrowed, with every value an `Option` (Part 3, Decision 4).
- **The threaded model** carries an owned `Intent<'static>`, with `Scalar::Fixed` only, through `DecodedSink::push_intent(Intent<'static>, Order)`, which accepts only `Order::None`, and lends `&Intent` to `Event::Intent` on the loop through a defaulted `ThreadedAdapter::on_decoded_intent` (Part 2, Decision 10). `carried()` keeps its signature and refuses both new variants pushed as an `Event`. Perp-stats does not cross at all (Part 3, Decision 6).

An adapter builds the struct on its stack and emits a reference, so neither feed allocates per event and neither grows `Event`. #267 pins the size, and #271 keeps the pin.

### A conversion that is not exact differs by feed, on purpose

- **Order-intent refuses the message** by the five existing reasons (`dz-publisher-lowering/src/error.rs:25-78`), as every event feed does. The refused entry leaves an index gap, which the wire defines as a withheld entry (`order-intent/spec.md:212`).
- **Perp-stats sends the field as unavailable and counts it** on the same family (Part 3, Decision 8).

The reason is who owns the exponent. An intent's price and quantity scale at the instrument's exponents, so a refusal tells an operator to change a definition, and a malformed price is a wrong intent. Perp-stats' rates and notional scale at exponents fixed by the spec, not by the instrument (`perp-stats/spec.md:55-58`), and a day's notional routinely carries more digits than two decimals hold. Refused whole, every perpetual's message would be refused on every pass, with no exponent for an operator to change. Its fields are independent statistics, and the wire defines `0` as "unavailable" (`perp-stats/spec.md:133`). Every refusal of either feed is counted on `dz_publisher_lowering_refusals_total{reason}`.

### What a shard may carry

- **Order-intent may sit on a shard beside top-of-book and one depth feed** (Part 2, Decision 2). It must use `Channel ID` 0, refused otherwise as `OrderIntentChannelNotZero`, and only one shard may carry it, refused otherwise as `OrderIntentOnTwoShards` (Part 2, Decision 3). With `ShardSpecsDisagree`, a document that names order-intent has one shard.
- **A perp-stats shard names no other feed** (Part 3, Decision 10).

They differ because admission is per shard and every feed of a shard publishes its whole set (`publisher.rs:186-197`). Order-intent restricts no asset class, so it can share. Perp-stats admits perpetuals only (`perp-stats/spec.md:163-167`): beside top-of-book, either top-of-book loses every spot instrument or perp-stats is handed them. **The documented deployment runs each feed in its own process**, and `BRINGING-UP-A-FEED.md` says why.

### One order-intent shard, so one account-wide intent

A document may carry order-intent on one shard only (Part 2, Decision 3). An account-wide `ScheduleCancel` is sent once, on that shard's channel, lowered with that shard's `Source ID` (Part 1, Decision 9; Part 2, Decision 5). With no order-intent feed in the process it is counted unroutable. The registry declines a derived `Instrument ID` of `0xFFFFFFFF` on every feed (Part 1, Decision 9).

Why one shard: order-intent makes `Source ID` the venue. Every host of a venue emits the same one (`order-intent/spec.md:206`), it is part of the subscriber's dedupe key `(Source ID, Action Tag, Batch Index, Signer)` (`:383`), and account ids "MUST only be compared within one venue (one Source ID)" (`:216`). Two shards need two `Source ID`s (`ChannelIdOnTwoShards`), which would split one signer's actions across two venues as a subscriber reads them, and turn one account-wide cancel into one event per shard. **The deployment is one order-intent process per venue**, on one shard under the venue's `Source ID`.

Rejected: **several order-intent shards**, an account-wide intent then sent either on every shard under each shard's `Source ID`, which is one event per shard for the reason above, or on the first shard only, which hides an account-wide fact from every other channel's subscribers. The refusal stands until open questions 2 and 3 are answered, and lifting it then accepts documents and refuses none.

### A restart is a new era

For both feeds: `Reset Count` is one past the last on both ports, each port's `Sequence Number` starts at 0, and nothing from the downtime is published (Part 2, Decision 8). Order-intent's teardown sends no `EndOfSession`, because its `CARRIES` lacks `0x06` (Part 2, Decision 7). Perp-stats carries `0x06` and sends one, as the book feeds do. Order-intent's file tail starts at the end on every first connect, so a restart resumes at the live edge. Perp-stats needs no rule: its next poll is a full pass.

### Dedupe is the adapter's

An order-intent adapter claims each action by the venue's full-precision identity in its decoder, before signer recovery, against one table its decoders share, and reports a lost claim with `DecodedSink::duplicate` (Part 2, Decision 9). The runtime holds no key, window or claim table for an intent. `Order::Identity` cannot do it: it drops any key at or below the highest one it evicted (`dz-adapter-core/src/threaded.rs:757-778`), and an action tag is a hash (`order-intent/spec.md:207`), so within a few evictions it drops nearly every intent. Its key is a `u64`, its window is per instrument and counted rather than timed, and it runs on the loop, after the recovery the dedupe exists to save. Perp-stats has nothing to dedupe.

### UDS record kinds

| Kinds | Feed | PR |
|---|---|---|
| 11 to 15 | order-intent: new, cancel, cancel by client ID, modify, schedule cancel | #267 |
| 16 | perp-stats | #271 |

`VERSION` stays 1. **A kind that names no instrument still carries an empty symbol in the symbol position**, the rule #283's review adopted for market-by-order's batch boundary (`99d2691`). A version-1 reader already deployed reads the symbol before it looks at the kind, and skips a record whose symbol it cannot resolve. Without the field it would read the next bytes as a symbol length, report the record truncated, and fail the payload. In this design that is kind 15. This build's reader reads the empty symbol, never resolves it, and refuses a non-empty one as malformed. Every other new kind names its instrument by symbol.

### Labels before the send path

`ChannelEgress::push` takes an `EgressMessageType` for every message (`dz-publisher-egress/src/egress.rs:196-202`), so each feed's labels land inside its runtime pull request, before its send path:

| PR | Tokens | `ALL` | New `messages_per_datagram` bounds |
|---|---|---|---|
| #268 | `order_new`, `order_cancel_by_order_id`, `order_cancel_by_client_id`, `order_modify`, `schedule_cancel` | 19 to 24 | 7, 9, 11, 13 |
| #272 | `perp_stats` | 24 to 25 | none: perp-stats' capacity, 9, is `OrderNew`'s |

`order_cancel` is market-by-order's `0x11` (`labels.rs:524`), and neither egress family carries `feed`, so `0x31` takes `order_cancel_by_order_id` (Part 2, Decision 15). The feed labels are `Feed::NAME`, `order-intent` and `perp-stats`.

### Names

Part 1 owns order-intent's codec and boundary names; Part 2 uses them. The lowering returns `IntentMessage`, and the pipeline sends it with `send_intent(&IntentMessage, ..)`. Part 3 owns perp-stats': the feed is `PerpStatsFeed` because its message takes the spec's name. Where a boundary type and a codec type share a name (`OrderType`, `TimeInForce`, `Grouping`, `TriggerRole`, `ModifyTarget`, `PerpStats`), and where order-intent's codec shares one with market-by-order's (`OrderCancel`, `Side`), they are two types in two crates. The boundary's are Rust `enum`s, `Option`s and structs; the codec's are newtypes over the wire byte or wire-shaped structs. The lowering maps one to the other through exhaustive `const fn`s, and `dz-adapter-core/tests/wire_vocabularies.rs` holds each to the codec's `ALL`.

### Absent values

Part 1's table, "Absent values on the wire", is order-intent's one table, and Part 3, Decision 4's is perp-stats'. The lowering writes each: a `None` becomes the wire's marker, and the lowering derives every flag bit that says a field is present. No adapter writes a zero or a flag.

### Latency

An intent carries the venue's time, so it records an arrival and its `recv_to_send` is labelled `event_kind` `book_update` (Part 2, Decision 15). A perp-stats message carries only our fetch time, so it records none (Part 3, Decision 11). Neither adds an `event_kind` value: the family's label set is normative (Follow-up 5).

### Correctness without a checker

`dz-conformance` judges neither feed. Each runtime pull request adds test code in `dz-recorder-e2e` that composes the runtime over the harness's recording sinks and judges what the wire alone can show: `intent_feed.rs` in #268, `perp_stats_feed.rs` in #272. Neither is a library, since a second shipped reading of the spec would drift from the real checker. When edge-feed-spec #59 and #60 land, CI runs `dz-conformance` and each file keeps only what the checker cannot judge (Follow-up 2).

## Out of scope

- The subscriber side: Go parsers and book-builders. Go changes are `go/marketbyprice-parser/golden_test.go` and the golden manifest only.
- A change to either wire format, including renumbering `0x30`. Book feeds.
- A runtime dedupe rule for intents, and several runtime decoders for one connection.
- Order-intent on a `Channel ID` other than 0 or on more than one shard, and perp-stats beside another feed on one shard.
- Decoding or re-lowering either feed in the recorder.
- Deriving any perp-stats statistic, and pacing a pass.
- A polled request with a body. The motivating perp-stats upstream needs the runtime-model plan's follow-up B; #272 does not build it.

## Open questions for the wire spec

The code does not wait on any of these. Each says what this design does meanwhile.

1. **`0x30` is two payloads.** Order-intent says its Type ID range overlaps no other feed in the family, and that a shared Type ID carries one meaning (`order-intent/spec.md:137`); market-by-order says a Type ID "MUST NOT be reassigned to a different payload in another feed in the family" (`market-by-order/spec.md:178`); `VERSIONING.md:47` relies on the magic. Which spec moves, or does the rule change? The design dispatches on the magic and guards the builder.
2. **`Source ID`: venue or matching engine?** Order-intent says it "identifies the venue ... one stable id per venue" and every host emits the same one (`order-intent/spec.md:206`, `:383`, `:439`). The registry says it "names a matching engine, not a venue" (`sources/spec.md:5-7`), as does the glossary. The design stamps the shard's `Source ID`, as every other feed does, and refuses a second order-intent shard (`OrderIntentOnTwoShards`), so the two readings agree: a venue's intents leave under one `Source ID`.
3. **An account-wide intent under several `Source ID`s.** One `ScheduleCancel` per engine's channel, or one in all? Subscribers do not dedupe across `Source ID`s (`order-intent/spec.md:383`). The design allows one order-intent shard, so it sends one. An answer to this and question 2 lifts `OrderIntentOnTwoShards`.
4. **An action whose entries span channels.** `Batch Count` is the whole action's, and an index gap with full count means a withheld entry (`order-intent/spec.md:212`), so a subscriber of one channel reads the other channel's entries as withheld. The design keeps the adapter's index and count; with one order-intent shard, no action spans two channels yet.
5. **A `Channel ID` other than 0.** "`0` in v1" and "a single channel (ID 0)" (`order-intent/spec.md:69`, `:93`) against a sharded deployment keyed on `(Channel ID, Instrument ID)` (`:205`). The design refuses a non-zero one.
6. **Bits 0 to 2, 6 and 7 on the cancel types.** The rule zeroes "any flag bit that does not apply to a message type" with one example (`order-intent/spec.md:247`). Reduce-only and the trigger roles describe an order, and a cancel carries none (`:291`). The design treats them as not applying.
7. **Bit 3 clear with an all-zero `Signer`.** "An all-zero signer is never a real account" (`order-intent/spec.md:210`). Is setting bit 3 then a MUST? The codec refuses the pairing, and its `signer()` reads such a `Signer` as none.
8. **`Price` for `Order Type` 0.** A zero price is stated only for a trigger-market order with no price (`order-intent/spec.md:275`). The boundary lets an unknown order type state none, published as 0.
9. **A cancel that names no instrument.** Only `ScheduleCancel` is account-wide (`order-intent/spec.md:205`). An adapter withholds a cancel by order ID that names none.
10. **`0xFFFFFFFF` beyond order-intent.** It is reserved there only (`order-intent/spec.md:205`). The design declines it as a derived ID on every feed, because one published set serves every feed of a shard.
11. **The first `Reset Count`.** It is incremented at each reset (`order-intent/spec.md:97`), with no start stated. The runtime's first era is 1 (`dz-publisher-egress/src/era.rs:30-40`).
12. **Late events after an upstream reconnect.** A restart resumes at the live edge (`order-intent/spec.md:405`), and "late events are worse than absent ones" (`:411`). Within a process a reconnected file tail resumes at its cursor. The design keeps it, and `jump_after` bounds the lateness.
13. **`0` is both "unavailable" and a value** (`perp-stats/spec.md:133`). A zero rate, premium or volume reads as unavailable. The design publishes a stated zero as `0`.
14. **A value finer than a fixed exponent.** "Lossless transcriptions at the field's declared precision" (`perp-stats/spec.md:17`) does not say what a publisher does with a notional finer than a cent. The design publishes unavailable and counts it.
15. **`Source Timestamp` is a fetch time** (`perp-stats/spec.md:142`), under a name the glossary gives the venue's clock. Where the venue's response states its own time, which goes here? The design writes the fetch time.
16. **Funding interval in whole hours** (`perp-stats/spec.md:140`). An interval under an hour, or not whole, cannot be stated. The design writes `None`, published as `0`.
17. **The slower request** (`perp-stats/spec.md:173-180`). Is it optional, and on failure does a publisher send the last value or unavailable? The design clears its values on disconnect.
18. **A pass has no marker.** Should every message of one pass carry one `Source Timestamp`? The design does.
19. **An admitted perpetual the response omits** (`perp-stats/spec.md:133`, `:184`). Sent with every value unavailable, or not sent? The design sends it with every value unavailable, so each pass holds the published set (`:128`, `:184`). A perpetual the venue stops listing leaves the published set through the listing, not the pass.

## Part 1. Order-intent: the codec and the boundary

Settles #251 items 1, 2, 3 and 10. Built by #266 (the codec) and #267 (the event, its lowering and its record kinds).

### What the specification fixes

| Type ID | Message | Size | Port | Spec |
|---|---|---|---|---|
| `0x01` | `Heartbeat` | 16 | mktdata | `spec.md:120`, `:149-158` |
| `0x02` | `InstrumentDefinition` | 130 | refdata | `:121`, `:160-184` |
| `0x07` | `ManifestSummary` | 24 | refdata | `:126`, `:186-199` |
| `0x30` | `OrderNew` | 124 | mktdata | `:127`, `:255-280` |
| `0x31` | `OrderCancel` | 88 | mktdata | `:128`, `:282-300` |
| `0x32` | `OrderCancelByClientId` | 96 | mktdata | `:129`, `:302-320` |
| `0x33` | `OrderModify` | 148 | mktdata | `:130`, `:322-349` |
| `0x34` | `ScheduleCancel` | 88 | mktdata | `:131`, `:351-371` |

`0x03` to `0x06` are reserved (`:122-125`). `0x06` is `EndOfSession` elsewhere, unused here because "a publisher going away is signaled by a `Reset Count` change on its return" (`:125`). There is no snapshot port, and header `Flags` is always 0 (`:112`, `:253`).

Every event carries the same core (`:201-212`): `Instrument ID`, `Source ID`, `Action Tag`, `Nonce`, `Source Timestamp`, `Signer`, `Vault`, `Batch Index` and `Batch Count`, at offsets that differ per message. Three rules shape this part:

- **The Unused-Field Rule** (`:245-247`): a field whose condition is not met, every reserved byte, and every flag bit that does not apply to the message type "MUST be sent **zeroed** and MUST be ignored by receivers".
- **Flags gate interpretation, never position** (`:17`): both modify targets are always present, and a flag says which one holds.
- **Account-wide scope is a property of the message type** (`:205`): `ScheduleCancel` sets `Instrument ID` to `0xFFFFFFFF`, and "receivers identify scope by type".

### Decision 1: the crate `dz-edge-order-intent`

`rust/codec/dz-edge-order-intent/`, the name #266 gives and the crates design reserved (`docs/superpowers/specs/2026-08-26-edge-publisher-crates-design.md:159`), a workspace member after `dz-edge-mbo` (`rust/Cargo.toml:7`). It depends on `dz-edge-core` only, as `dz-edge-mbo` does. Dev-dependencies: `dz-edge-refdata` (an `InstrumentDefinition` pushed, a `StrikeInterval` refused), `dz-edge-mbo` and `dz-edge-tob` (their messages refused, the side table held equal), and `serde_json` for the manifest.

```rust
/// Datagram delimiter for the order-intent feed: "OI", little-endian on the wire.
pub const MAGIC_ORDER_INTENT: u16 = 0x494F;

/// The `Instrument ID` of an account-wide message (`ScheduleCancel`).
/// Reserved: a real instrument may be 0, so 0 cannot mean "none".
pub const NO_INSTRUMENT: u32 = 0xFFFF_FFFF;

pub struct OrderIntent;

impl dz_edge_core::Feed for OrderIntent {
    const MAGIC: u16 = MAGIC_ORDER_INTENT;
    const NAME: &'static str = "order-intent";
    const CARRIES: &'static [u8] = &[0x01, 0x02, 0x07, 0x30, 0x31, 0x32, 0x33, 0x34];
    const SIZES: &'static [(u8, usize)] = &[
        (0x01, 16), (0x02, 130), (0x07, 24),
        (0x30, 124), (0x31, 88), (0x32, 96), (0x33, 148), (0x34, 88),
    ];
}
```

Transcribed from `spec.md:118-131`; the magic is `spec.md:91`. `0x06` is absent, so the builder refuses an `EndOfSession` in this feed's datagram (`dz-edge-core/src/datagram.rs:253-259`). `0x09` is absent: the table does not list `StrikeInterval`. **`SIZES` is stated for the whole table**, as `MarketByOrder` states its own (`dz-edge-mbo/src/lib.rs:173-188`), so a test can hold its keys equal to `CARRIES`. It does not separate `OrderNew` from `PerpStats`. Decision 5 does.

**Modules**, one per message as in `dz-edge-mbo` (`src/lib.rs:29-33`): `order_new.rs`, `order_cancel.rs`, `order_cancel_by_client_id.rs`, `order_modify.rs`, `schedule_cancel.rs` and `vocabulary.rs`. The private helpers `check_header`, `u16_at`, `u32_at`, `u64_at`, `i64_at` and `refuse` follow `dz-edge-mbo/src/lib.rs:57-117`, with `bytes_at::<N>` for the arrays.

### Decision 2: the five messages, wire-shaped

Each implements `AppMessage` with the spec's Type ID and size, `PORT_ROLES = [Mktdata]`, `FEED_MAGIC = Some(MAGIC_ORDER_INTENT)` (Decision 5), an empty `stamp_channel_id` (none carries a `Channel ID`), and `decode(buf) -> Result<Self, DecodeError>`. Field names follow `dz-edge-mbo`: `_raw` for a scaled integer, `_ns` for nanoseconds, `_ms` for the one millisecond field.

| Message | Fields at their offsets |
|---|---|
| `OrderNew` `0x30`, 124 | 4 `instrument_id: u32`, 8 `source_id: u16`, 10 `side: Side`, 11 `order_type: OrderType`, 12 `tif: TimeInForce`, 13 `event_flags: EventFlags`, 14 `batch_index: u16`, 16 `batch_count: u16`, 18 `grouping: Grouping`, 19 reserved 1, 20 `action_tag: u64`, 28 `nonce: u64`, 36 `source_timestamp_ns: u64`, 44 `price_raw: i64`, 52 `trigger_price_raw: i64`, 60 `qty_raw: u64`, 68 `client_order_id: [u8; 16]`, 84 `signer: [u8; 20]`, 104 `vault: [u8; 20]` |
| `OrderCancel` `0x31`, 88 | 4 `instrument_id`, 8 `source_id`, 10 `event_flags`, 11 reserved 1, 12 `batch_index`, 14 `batch_count`, 16 `action_tag`, 24 `nonce`, 32 `source_timestamp_ns`, 40 `order_id: u64`, 48 `signer`, 68 `vault` |
| `OrderCancelByClientId` `0x32`, 96 | as `OrderCancel` to 39, then 40 `client_order_id: [u8; 16]`, 56 `signer`, 76 `vault` |
| `OrderModify` `0x33`, 148 | as `OrderNew` to 43, then 44 `target_order_id: u64`, 52 `target_client_order_id: [u8; 16]`, 68 `price_raw`, 76 `trigger_price_raw`, 84 `qty_raw`, 92 `new_client_order_id: [u8; 16]`, 108 `signer`, 128 `vault` |
| `ScheduleCancel` `0x34`, 88 | as `OrderCancel` to 39, then 40 `trigger_time_ms: u64`, 48 `signer`, 68 `vault` |

Offsets from `spec.md:259-280`, `:286-300`, `:306-320`, `:326-349` and `:355-369`. `ScheduleCancel` keeps `instrument_id`, `batch_index` and `batch_count` as fields, so a decoder keeps what a publisher sent and `defect` can judge it. `ScheduleCancel::CLEAR: u64 = 0` names the value that clears the switch (`:367`). "The three cancel types" below are `OrderCancel`, `OrderCancelByClientId` and `ScheduleCancel`, which share a layout to offset 39.

**Reader accessors.** A conditional field is stored as its bytes. Each message has the accessors a subscriber reads it by, each applying the receiver's rule:

| Accessor | On | Reads |
|---|---|---|
| `signer() -> Option<[u8; 20]>` | all five | `None` when `Event Flags` bit 3 is set, and when `Signer` is all zero whatever bit 3 says: an all-zero signer is never a real account (`:210`) |
| `vault() -> Option<[u8; 20]>` | all five | `None` when bit 4 is clear (`:211`) |
| `client_order_id() -> Option<[u8; 16]>` | `OrderNew` | `None` when bit 7 is clear (`:278`) |
| `new_client_order_id() -> Option<[u8; 16]>` | `OrderModify` | `None` when bit 7 is clear (`:347`) |
| `target() -> ModifyTarget` | `OrderModify` | `ClientOrderId(..)` when bit 6 is set, else `OrderId(..)` (`:342-343`) |
| `trigger_price_raw() -> Option<i64>` | `OrderNew`, `OrderModify` | `None` unless `Order Type` is trigger-market or trigger-limit (`:276`, `:345`) |
| `trigger_role() -> TriggerRole` | `OrderNew`, `OrderModify` | `Unspecified` unless `Order Type` is trigger-market or trigger-limit, whatever bits 1 and 2 say. On a trigger type, bit 1 take-profit, bit 2 stop-loss; both set reads as unspecified (`:239`) |
| `fires_at_ms() -> Option<NonZeroU64>` | `ScheduleCancel` | `None` when `Trigger Time` is 0, the clear (`:367`) |

The two reader types are plain enums, since every case is a reading and none is a byte a decoder must keep: `TriggerRole { Unspecified, TakeProfit, StopLoss }` and `ModifyTarget { OrderId(u64), ClientOrderId([u8; 16]) }`.

Rejected: **conditional fields as `Option`s in the codec structs**, with encode deriving the flags. The push could then never see a disagreement. But decode would have to drop a non-zero unused field, and the recorder decodes what a publisher sent (`dz-recorder-relower/src/wire.rs:394-482`). A decoder does not hide a defect (`dz-edge-mbo/src/vocabulary.rs:5-11`). `dz-edge-mbo` keeps `trade_id: u64` with `OrderExecute::UNGROUPED`, and leaves turning a boundary `Option` into a wire value to the lowering (`dz-publisher-lowering/src/order.rs:212`). This feed does the same.

### Decision 3: typed value sets

Each is a newtype over its wire byte with a private field, built only from a constant or `assigned`, with `ALL`, `get`, `is_assigned` and a crate-private `from_wire`, exactly as `dz-edge-mbo/src/vocabulary.rs:35-71`.

| Type | Values | Unknown member, for `or_unknown` | Spec |
|---|---|---|---|
| `Side` | `BID` 0, `ASK` 1, `UNKNOWN` 2 | 2 | `:222` |
| `OrderType` | `UNKNOWN` 0, `LIMIT` 1, `TRIGGER_MARKET` 2, `TRIGGER_LIMIT` 3 | 0 | `:223` |
| `TimeInForce` | `UNKNOWN` 0, `GTC` 1, `IOC` 2, `ALO` 3 | 0 | `:224` |
| `Grouping` | `NA` 0, `NORMAL_TPSL` 1, `POSITION_TPSL` 2 | 0 | `:225` |
| `EventFlags` | `REDUCE_ONLY` bit 0, `TRIGGER_IS_TP` 1, `TRIGGER_IS_SL` 2, `SIGNER_UNVERIFIED` 3, `VAULT_PRESENT` 4, `FALLBACK_ACTION_TAG` 5, `TARGET_BY_CLIENT_ID` 6, `CLIENT_ORDER_ID_PRESENT` 7 | none | `:226-237` |

- **Every value set has `or_unknown`**, because the spec reads any unrecognized byte as the field's unknown member (`:243`, `:451`). Side's unknown is 2, because 0 is a real side here (`:222`).
- **`OrderType::is_trigger()`** is true for 2 and 3. Three conditions read it: the trigger price, and bits 1 and 2.
- **`Side` is not `dz_edge_mbo::Side`.** 0 and 1 are harmonized with market-by-order (`:222`), and this table adds 2. A test holds `BID` and `ASK` equal. No flag constant is shared: reduce-only is bit 0 here and bit 1 in market-by-order (`:241`).
- **`EventFlags` has no reserved bit**: the spec names all eight. It has `NONE`, the named bits, `ALL`, `BitOr`, `contains` and `get`. Which bits apply depends on the message type, which is a defect (Decision 4), not a property of the byte.

### Decision 4: encode, decode, and the unused-field rule

The codec follows `dz-edge-mbo` (`src/order_add.rs:42-105`):

- **`encode_into`** writes every field as held, and zero to the reserved byte (`OrderNew` and `OrderModify` 19, the three cancel types 11), over a reused buffer.
- **`decode`** refuses only framing: a short buffer, another Type ID, a declared length that is not this size. It keeps every enumerated byte and conditional field as sent, and does not keep the reserved byte.
- **`defect(&self) -> Option<&'static str>`** names a publisher rule the fields break. `AppMessage::validate` refuses what it names, so the builder rejects it with `EncodeError::MalformedMessage` (`dz-edge-core/src/datagram.rs:274`).

| Message | Defect | Spec |
|---|---|---|
| all five | an `Event Flags` bit that does not apply to this type is set. Applicable: `OrderNew` 0 to 5 and 7; `OrderModify` all; the three cancel types 3, 4, 5 | `:236-237`, `:247`; open question 6 |
| all five | bit 3 set and `Signer` not all zero; or bit 3 clear and `Signer` all zero | `:210`, `:279`; open question 7 |
| all five | bit 4 clear and `Vault` not all zero | `:211`, `:280` |
| four per-instrument messages | `Instrument ID` is `0xFFFFFFFF` | `:205` |
| four per-instrument messages | `Batch Count` is 0, or `Batch Index` is not below `Batch Count` | `:212`, `:269` |
| `ScheduleCancel` | `Instrument ID` is not `0xFFFFFFFF`; `Batch Index` is not 0 or `Batch Count` is not 1 | `:358`, `:362-363`, `:371` |
| `OrderNew`, `OrderModify` | `Side`, `Order Type`, `TIF` or `Grouping` outside its table | `:222-225` |
| `OrderNew`, `OrderModify` | bits 1 and 2 both set; either set when `Order Type` is not a trigger type | `:239` |
| `OrderNew`, `OrderModify` | `Trigger Price` non-zero when `Order Type` is not a trigger type | `:276`, `:345` |
| `OrderNew` | bit 7 clear and `Client Order ID` not all zero | `:278` |
| `OrderModify` | bit 7 clear and `New Client Order ID` not all zero | `:347` |
| `OrderModify` | bit 6 set and `Target Order ID` non-zero; bit 6 clear and `Target Client Order ID` not all zero | `:342-343` |

**"The unused-field rule held by the encoder" (#266) means this:** the lowering writes zero to every unused field (Decision 10), and the push refuses a message where it did not. `encode_into` does not mask.

Rejected: **masking in `encode_into`.** A lowering that set a client order ID and forgot bit 7 would send zeros, and the ID would vanish with nothing counted. Refused, the same mistake is an egress error the first time it runs. Masking would also break the decoded message's round trip.

**A decoder never refuses a non-zero unused field.** Receivers "MUST ignore" it (`:247`), and an accessor already does. Refusing it would hide the message from the recorder.

### Absent values on the wire

How each conditional field says it is absent. The lowering writes this table (Decision 10).

| Field | Messages | Absent when | Written as | Spec |
|---|---|---|---|---|
| `Signer` | all | recovery failed or was not attempted | 20 zero bytes, bit 3 set | `:210` |
| `Vault` | all | no vault | 20 zero bytes, bit 4 clear | `:211` |
| `Client Order ID`, `New Client Order ID` | `OrderNew`, `OrderModify` | none stated | 16 zero bytes, bit 7 clear | `:237`, `:278`, `:347` |
| `Target Order ID` / `Target Client Order ID` | `OrderModify` | the other one is the target | the non-selected one zeroed; bit 6 selects | `:342-343` |
| `Trigger Price` | `OrderNew`, `OrderModify` | `Order Type` is not a trigger type | 0 | `:276` |
| `Price` | `OrderNew`, `OrderModify` | a trigger-market order with no price | 0 | `:275`; open question 8 |
| bits 1 and 2 | `OrderNew`, `OrderModify` | no take-profit or stop-loss role | both clear | `:239` |
| `Side` | `OrderNew`, `OrderModify` | unknown | 2 | `:222` |
| `Order Type`, `TIF` | `OrderNew`, `OrderModify` | unknown | 0 | `:223-224` |
| `Grouping` | `OrderNew`, `OrderModify` | not applicable | 0 | `:225` |
| `Trigger Time` | `ScheduleCancel` | the switch is cleared | 0 | `:367` |
| `Instrument ID` | `ScheduleCancel` | always: the message is account-wide | `0xFFFFFFFF` | `:205`, `:358` |

No stated absent value: `Action Tag`, `Nonce`, `Source Timestamp` ("A batch whose source timestamp cannot be parsed is skipped", `:209`), `Order ID`, `Quantity`, `Batch Index` and `Batch Count`.

### Decision 5: a message may name the one feed it belongs to

`DatagramBuilder::push` checks `F::carries(M::TYPE_ID)` and then `F::SIZES` (`dz-edge-core/src/datagram.rs:253-271`), and both pass a `PerpStats` into an order-intent datagram. Every subscriber would read it at `OrderNew`'s layout. The mistake is one `use` line away, the argument that put `SIZES` in the builder (`dz-edge-core/src/feed.rs:40-45`). `AppMessage` (`dz-edge-core/src/message.rs:5-58`) gains a defaulted constant:

```rust
/// The magic of the one feed whose table defines this payload, for a payload
/// that a feed in the family defines alone, under a Type ID another feed
/// in the family uses for a different payload. `None`, the default: every
/// feed that carries this Type ID carries this payload.
const FEED_MAGIC: Option<u16> = None;
```

`push` checks it after `SIZES` and before `validate`:

```rust
/// This feed carries the Type ID, but this message is another feed's payload
/// under the same number.
#[error("message type {type_id:#04x} here is the payload of the feed with magic {owner:#06x}, not of the {feed} feed")]
AnotherFeedsPayload { feed: &'static str, type_id: u8, owner: u16 },
```

`dz-publisher-egress` maps it to `EgressErrorReason::NotCarriedByFeed`, beside `NotCarriedAtSize` (`dz-publisher-egress/src/error.rs:215-216`), so no label value appears. The five intent messages state `Some(MAGIC_ORDER_INTENT)`; #270 states `Some(MAGIC_PERP_STATS)` on `PerpStats`. Every existing message keeps `None`. The shared messages (`Heartbeat`, `EndOfSession`, `InstrumentDefinition`, `ManifestSummary`) keep pushing into every feed that carries them.

Rejected:

- **A marker trait `CarriedBy<F>` bounding `push`.** Each shared message would implement it for each feed, across crates the orphan rule keeps apart: `impl CarriedBy<MarketByOrder> for Trade` belongs in `dz-edge-tob` or `dz-edge-mbo`, and neither depends on the other.
- **Relying on the typed pipelines.** A `FeedPipeline<OrderIntent>` pushes only what its lowering returns, today. The builder exists to make the mistake impossible where it is written, not unlikely.
- **A guard inside each feed's crate** for the other's layout. A codec cannot list every other feed's layout, and the next shared number would need another.
- **Asking the wire to renumber `PerpStats`.** A wire change is out of scope (open question 1).

### Decision 6: golden vectors

`testdata/golden/`, each file with a `manifest.json` entry carrying `feed: "order-intent"` and `spec_revision` naming edge-feed-spec `79b2ed8` and order-intent `3.2.0`. One file per case, with the 4-byte message header and `Flags` 0 as on the wire.

| File | Message | Size | What it covers |
|---|---|---|---|
| `order-intent-order-new-v3.bin` | `OrderNew` | 124 | every conditional field present: trigger-limit, take-profit, reduce-only, client order ID, signer, vault |
| `order-intent-order-new-absent-v3.bin` | `OrderNew` | 124 | every conditional field absent: limit, no client order ID, signer unverified, no vault, trigger price 0; fallback action tag |
| `order-intent-order-cancel-v3.bin` | `OrderCancel` | 88 | signer and vault present |
| `order-intent-order-cancel-by-client-id-v3.bin` | `OrderCancelByClientId` | 96 | signer unverified, no vault |
| `order-intent-order-modify-v3.bin` | `OrderModify` | 148 | target by client ID, new client order ID, trigger-market with no price, stop-loss, reduce-only, signer, vault |
| `order-intent-order-modify-absent-v3.bin` | `OrderModify` | 148 | target by order ID, limit, every conditional field absent |
| `order-intent-schedule-cancel-v3.bin` | `ScheduleCancel` | 88 | set: `Trigger Time` non-zero, `Instrument ID` `0xFFFFFFFF`, signer and vault |
| `order-intent-schedule-cancel-clear-v3.bin` | `ScheduleCancel` | 88 | cleared: `Trigger Time` 0, signer unverified |

- **Naming.** `order-cancel-v3.bin` is market-by-order's `0x11` (`testdata/golden/README.md`, Vectors). Two messages share a name across feeds, so every file of this feed takes the feed's `NAME` as a prefix, the rule the market-by-order design applied to `snapshot-begin-market-by-order-v3.bin`.
- **Transcribed, not captured.** `dz-edge-order-intent/tests/generate_golden.rs`, `#[ignore]`d, writes each field at the spec table's offset with its own little-endian writer and never calls `encode_into`, as `dz-edge-mbo/tests/generate_golden.rs:37-84` does. The encoder is then held to those bytes.
- **Byte arrays in the manifest** (`signer`, `vault`, the client order IDs) are `0x`-prefixed lowercase hex strings, compared as text, as `liquidated_user` is.
- **Readers.** Rust: `dz-edge-order-intent/tests/golden.rs`, on the shape of `dz-edge-mbo/tests/golden.rs`. #267's lowering tests reproduce the same eight files from events. Go: no parser for this feed exists, so `go/marketbyprice-parser/golden_test.go:656-663` names each in `goldenVectorsReadElsewhere`, or `TestGoldenManifestHasNoVectorNobodyReads` fails (`:669-697`). That is one language, not two, and the README says so (Follow-up 1).

### Decision 7: one `Event::Intent`, borrowed

In `dz-adapter-core/src/event.rs`, after `OrderExecute`:

```rust
/// An order intent: one entry of a signed action the venue observed before
/// it was accepted. Not book state, and not an execution.
Intent(&'a Intent<'a>),
```

**Measured**, with the workspace's types copied into a probe, built with `rustc 1.88.0` at `-O`:

| Shape | `size_of` |
|---|---|
| `Event<'_>` today | 152 bytes |
| `Intent<'_>` as Decision 8 defines it | 224 bytes |
| `Event<'_>` with `Intent(&'a Intent<'a>)` | 152 bytes |
| `Event<'_>` with `Intent(Intent<'a>)` | 224 bytes |

By value, every `Event` in every publisher grows by 72 bytes (47%) for a feed most of them do not publish. Each event passes by value through `PayloadSink`, `SharedSink` and the publisher (`dz-ingress-core/src/driver.rs:333`, `dz-publisher-runtime/src/run.rs:1963`, `publisher.rs:3013`).

Why one variant with a kind, not five:

- **The five share seven fields** (`spec.md:203-212`). Five variants state them five times, and the publisher, the record writer and `carried()` each match five branches that do the same thing.
- **One routing decision.** The runtime routes an intent by `Intent::instrument()`, whatever its kind.
- **Five borrowed variants buy nothing.** Each would hold a reference to its own struct, and the common fields would still be written five times.

Why borrowed works for an adapter:

- **`Event` stays `Copy`**, and so does `Intent`, so a decoded intent is a plain value.
- **An adapter builds one `Intent` on its stack, emits `Event::Intent(&intent)`, and builds the next.** An action of hundreds of entries costs one stack slot. `Scalar::Text` borrows the payload, as in every other variant.
- **No forwarder changes.** An intent is an `Event`, and every `EventSink` forwarder already forwards `event` (market-by-order design, Part 2, Decision 7).

**The owned form.** `Intent<'static>` is the same struct with `Scalar::Fixed` only. A decoded event cannot borrow its payload (`dz-adapter-core/src/threaded.rs:320-322`), and `Event<'static>` cannot hold a `&'static Intent` built at run time. So the threaded model carries the struct itself (Part 2, Decision 10).

Rejected:

- **By value, `Event::Intent(Intent<'a>)`.** The threaded queue could carry it unchanged, the one real gain. It costs 72 bytes on every event in every publisher.
- **A sink method, `EventSink::intent(&Intent)`.** It keeps every `Event` naming an instrument, the reason `batch_boundary` is a method (`sink.rs:150-151`). But an intent is an event: it has a venue timestamp the publisher measures latency from (`publisher.rs:2413-2415`), a dedupe identity, and a message per entry. And every forwarder would have to forward it, or drop intents silently.

### Decision 8: "not present" is a type

New types in `dz-adapter-core/src/event.rs` (or an `intent.rs` beside it, re-exported from `lib.rs:140-143`). Every field the wire makes conditional is an `Option` or an enum case.

```rust
/// One order intent, as the adapter states it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Intent<'a> {
    /// When the venue's node observed the batch this action arrived in: the
    /// wire's `Source Timestamp`, passed through as the venue states it.
    pub source_ts_ns: u64,
    /// The venue's correlation handle for the signed action, and which of the
    /// venue's two derivations produced it.
    pub action_tag: ActionTag,
    /// The client's nonce, as the venue states it. Commonly milliseconds.
    pub nonce: u64,
    /// The recovered signing account. `None` when recovery failed or was not
    /// attempted: published as zeros with `signer unverified` set.
    pub signer: Option<Signer>,
    /// The vault or subaccount the action targets. `None`: no vault.
    pub vault: Option<[u8; 20]>,
    pub kind: IntentKind<'a>,
}

impl Intent<'_> {
    /// The instrument this intent names, or `None` for an account-wide one.
    pub const fn instrument(&self) -> Option<InstrumentRef>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IntentKind<'a> {
    New { instrument: InstrumentRef, entry: ActionEntry, terms: OrderTerms<'a>,
          client_order_id: Option<[u8; 16]> },
    Cancel { instrument: InstrumentRef, entry: ActionEntry, order_id: u64 },
    CancelByClientId { instrument: InstrumentRef, entry: ActionEntry,
                       client_order_id: [u8; 16] },
    Modify { instrument: InstrumentRef, entry: ActionEntry, target: ModifyTarget,
             terms: OrderTerms<'a>, new_client_order_id: Option<[u8; 16]> },
    /// Account-wide: no instrument, and a single entry by construction.
    ScheduleCancel { schedule: CancelSchedule },
}

/// The order an intent submits or replaces it with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrderTerms<'a> {
    /// `None` where the venue does not state the side: published as 2.
    pub side: Option<Side>,
    pub order_type: OrderType<'a>,
    pub tif: TimeInForce,
    pub grouping: Grouping,
    pub reduce_only: bool,
    pub qty: Scalar<'a>,
}

/// The wire's `Order Type`, with the prices whose presence it decides.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderType<'a> {
    Unknown { px: Option<Scalar<'a>> },
    Limit { px: Scalar<'a> },
    TriggerMarket { px: Option<Scalar<'a>>, trigger_px: Scalar<'a>, role: TriggerRole },
    TriggerLimit { px: Scalar<'a>, trigger_px: Scalar<'a>, role: TriggerRole },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum TriggerRole { #[default] Unspecified, TakeProfit, StopLoss }

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum TimeInForce { #[default] Unknown, Gtc, Ioc, Alo }

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum Grouping { #[default] NotApplicable, NormalTpsl, PositionTpsl }

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ModifyTarget { OrderId(u64), ClientOrderId([u8; 16]) }

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CancelSchedule { Set { fires_at_ms: NonZeroU64 }, Clear }

/// The primary derivation, or the venue's fallback (`Event Flags` bit 5).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ActionTag { Primary(u64), Fallback(u64) }

/// A recovered signing account: never twenty zero bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Signer([u8; 20]);
impl Signer {
    /// `None` for twenty zero bytes, which is never a real account.
    pub const fn new(bytes: [u8; 20]) -> Option<Self>;
    pub const fn bytes(self) -> [u8; 20];
}

/// Where this intent sits in its signed action: the wire's `Batch Index`
/// and `Batch Count`. `index` is below `count`, and `count` is at least 1.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ActionEntry { index: u16, count: NonZeroU16 }
impl ActionEntry {
    pub const SINGLE: Self;                                   // 0 of 1
    pub const fn new(index: u16, count: u16) -> Option<Self>;
    pub const fn index(self) -> u16;
    pub const fn count(self) -> u16;
}
```

| Wire field and condition | Boundary | Cannot express |
|---|---|---|
| `Signer`, bit 3 | `Option<Signer>` | a zero signer marked verified, or a signer marked unverified |
| `Vault`, bit 4 | `Option<[u8; 20]>` | a vault with bit 4 clear. `Some([0; 20])` is the "pathological all-zero vault" the wire allows (`:211`) |
| `Client Order ID`, `New Client Order ID`, bit 7 | `Option<[u8; 16]>` | an ID with bit 7 clear. `Some([0; 16])` is a literal all-zero ID the wire allows (`:237`) |
| Target, bit 6 | `ModifyTarget` | both targets, or neither |
| `Trigger Price`, bits 1 and 2, `Order Type` | `OrderType` | a trigger price on a non-trigger order; both roles; a role on a non-trigger order |
| `Price` on a trigger-market order | `OrderType::TriggerMarket { px: Option<..> }` | a missing price on a limit order |
| fallback tag, bit 5 | `ActionTag` | a tag without its rule |
| `Batch Index`, `Batch Count` | `ActionEntry` | count 0; an index at or above the count |
| `Instrument ID` `0xFFFFFFFF` | `ScheduleCancel` has no instrument | an account-wide `OrderNew`, or a `ScheduleCancel` on an instrument |
| `Trigger Time` 0 | `CancelSchedule` | a "set" at time 0 |
| `Side` 2 | `Option<Side>` | nothing extra; `Side` is the existing boundary type |

Why this shape:

- **The entry is per kind, not common.** `ScheduleCancel` "contains no entry array, so it is single-entry by construction" (`:371`). With `entry` on the four per-instrument kinds only, nothing can state another position for it.
- **The adapter states the entry position, and the runtime never renumbers.** When an entry is withheld, "the remaining events keep their original indexes and Count" (`:212`). The adapter withholds an entry it cannot map, and the lowering refuses one it cannot scale. Either way the gap tells a subscriber an entry was withheld.
- **`Signer` is a newtype, and `vault` and the client IDs are not.** An all-zero signer "is never a real account" (`:210`); an all-zero vault or client ID is allowed when present (`:211`, `:237`).
- **`Side` and `Scalar` are reused.** The side table is 0 bid, 1 ask on both feeds (`:222`). `Option` adds the unknown, as `Option<u64>` adds an absent trade ID.
- **The enums are not `#[non_exhaustive]`.** A venue only constructs them, and the lowering and the record writer match them exhaustively, so a value the wire adds is a compile error where a decision is due, as for `CancelReason` (`event.rs:403-408`).
- **No field the wire cannot carry.** The cancels carry no side, type or price (`:291`).
- **The `Action Tag` and the `Signer` are the adapter's.** The tag's derivation is defined out of band by the venue's publisher (`:207`), and recovering the signer costs the motivating venue about 24 µs an action. Neither belongs in the runtime.

**What an adapter withholds.** The spec drops malformed, unmappable and precision-violating entries (`:9`), skips an action whose schema fails (`:212`), and counts an action of more than 65,535 entries in a metric (`:212`). The lowering counts what it refuses (Decision 10), and a lost dedupe claim is counted (Part 2, Decision 9). No sink method counts what an adapter withholds before it emits, and `ParseError` ends the whole payload, so this design adds none and lists the count as Follow-up 8.

### Decision 9: account-wide intents

**At the boundary**, an adapter states an account-wide intent by its kind: `IntentKind::ScheduleCancel`, which has no `instrument` and no `entry`. There is no sentinel to remember and no `Option<InstrumentRef>` to leave `None` by mistake, which follows the spec: scope "is a property of the message type ... not of a sentinel value" (`:205`).

**`EventSink`'s promise that every event names an instrument** (`sink.rs:150-151`) becomes: every event but an account-wide intent names one. The four consumers that relied on it (market-by-order design, Part 2, Decision 3):

| Consumer | With an account-wide intent |
|---|---|
| The publisher's routing by `shard_of(instrument)` (`publisher.rs:2170`) | One branch on `Intent::instrument()` (Part 2, Decision 5) |
| `carried()` returns an `InstrumentRef` (`dz-adapter-core/src/threaded.rs:351`) | Refuses every intent; the owned path is `push_intent` (Part 2, Decision 11) |
| A UDS record names its symbol first | Kind 15 carries an empty one (Decision 11) |
| The recorder's venue derivation resolves an instrument first (`dz-recorder-venue/src/derive.rs:732-906`) | Its `_` branch counts the event and folds nothing (`:906`) |

**In the runtime** it goes to the one order-intent shard, with that shard's `Source ID` ("How the parts fit together"; Part 2, Decision 5). Rejected: **the adapter names a shard.** That is routing by adapter.

**A real instrument at `0xFFFFFFFF`.** The registry admits a derived ID of `u32::MAX` today: it declines 0, an ID below the floor, and a held ID (`dz-publisher-refdata/src/registry.rs:1628-1634`). Sequential allocation cannot reach it, because minting `u32::MAX` fails `checked_add` (`:1641-1647`). On an order-intent feed that instrument's intents would carry the account-wide value. #267 adds `instrument_id == u32::MAX` to the derived decline at `registry.rs:1629`, for every feed: one published set serves every feed of a shard, and the runtime-model design already reserves `u32::MAX` for stated IDs (`docs/superpowers/specs/2026-12-03-runtime-model-for-a-file-writing-venue-design.md:1457`). An ID of `u32::MAX` already in a record is recalled unchanged, and Decision 4's defect refuses its intents at the push.

### Decision 10: the lowering

`dz-publisher-lowering/src/intent.rs`:

```rust
/// One lowered intent: the message its kind maps to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IntentMessage {
    New(dz_edge_order_intent::OrderNew),
    Cancel(dz_edge_order_intent::OrderCancel),
    CancelByClientId(dz_edge_order_intent::OrderCancelByClientId),
    Modify(dz_edge_order_intent::OrderModify),
    ScheduleCancel(dz_edge_order_intent::ScheduleCancel),
}

/// `Event::Intent` to its order-intent message.
///
/// `account_source_id` is read only for an account-wide intent: the `Source
/// ID` of the shard whose feed it is sent on. Every other intent reads
/// its instrument's own, which admission set to its shard's.
pub fn lower_intent(
    instruments: &InstrumentTable,
    intent: &Intent<'_>,
    account_source_id: SourceId,
) -> Result<IntentMessage, LoweringError>;
```

**Stateless, so a free function.** The feed has no `Per-Instrument Seq` and no snapshot (`:411`), so there is no counter to own; `lower_batch_boundary` is a free function for the same reason (`dz-publisher-lowering/src/lib.rs:76`). It takes `&Intent` whole: the variant is already a struct, so the market-by-order rule against a second parameter struct (`order.rs:115-116`) holds.

**Exact scaling.** `price_for` and `qty_for` (`scale.rs:153-217`), through the instrument's contract factor where it has one, in wire order; the first failure is returned, naming its field:

| Wire field | From | Exponent | Refusal field |
|---|---|---|---|
| `Price` | `OrderType`'s `px`; 0 when `None` | `Price Exponent` | `price` |
| `Trigger Price` | `OrderType`'s `trigger_px`; 0 on a non-trigger type | `Price Exponent` | `trigger_price` |
| `Quantity` | `OrderTerms::qty` | `Qty Exponent` | `qty` |

**Refusal by reason.** The five existing reasons cover every case (`dz-publisher-lowering/src/error.rs:25-78`): `unknown_instrument`, `too_precise`, `malformed`, `overflow` and `inexact_contract`. These are the spec's "unmappable" and "precision-violating" entries (`:9`). `ScheduleCancel` names no instrument and scales nothing, so it is never refused. No new reason and no new label value. `lower_intent` returns the reason; #268 counts it on `dz_publisher_lowering_refusals_total{reason}`. A refused entry leaves an index gap (`:212`).

**The `Source ID`.** Per-instrument: `inst.source_id`, set at admission to the shard's (`instrument.rs:25-32`), as every lowering reads it (`order.rs:136`). Account-wide: `account_source_id`, which the runtime reads off the target shard (`ShardFeeds::source_id`, `publisher.rs:301-306`). It is a `SourceId`, already checked against the registry's reserved ranges (`source.rs:39-57`).

**Copied as stated**: `Action Tag`, `Nonce`, `Source Timestamp`, `Order ID`, the client order IDs, the target, `Trigger Time` (milliseconds, never scaled: "the venue's verbatim unit", `:367`), and `Batch Index` and `Batch Count` from `ActionEntry`. `ScheduleCancel` writes `Instrument ID` `NO_INSTRUMENT`, `Batch Index` 0 and `Batch Count` 1.

**Every flag bit, derived in one place**, through exhaustive `const fn`s beside the existing mappings in `src/flags.rs`:

| Bit | Set when |
|---|---|
| 0 reduce-only | `terms.reduce_only` |
| 1 trigger-is-tp | a trigger type with `TriggerRole::TakeProfit` |
| 2 trigger-is-sl | a trigger type with `TriggerRole::StopLoss` |
| 3 signer unverified | `signer` is `None` |
| 4 vault present | `vault` is `Some` |
| 5 fallback action tag | `ActionTag::Fallback` |
| 6 target-by-client-id | `ModifyTarget::ClientOrderId` |
| 7 client order id present | `client_order_id` (or `new_client_order_id`) is `Some` |

**Unused fields written as zero**: `Signer` and `Vault` zeros when `None`, a client ID zeros when `None`, the non-selected target zero, `Trigger Price` 0 on a non-trigger type, `Price` 0 when `None`. The codec's `defect` is the second check. The `Side`, `Order Type`, `TIF` and `Grouping` mappings are exhaustive `const fn`s onto the codec's constants (`None` side to `Side::UNKNOWN`), held to the codec's `ALL` by `dz-adapter-core/tests/wire_vocabularies.rs`.

### Decision 11: the UDS record kinds

`dz-adapter-uds/src/record.rs`, numbered from 11. `VERSION` stays 1: a new kind is not a changed body (`record.rs:54-57`), and an old reader skips it.

Shared parts, in this order after the symbol:

```text
common   u64 source timestamp, u8 action tag rule (0 primary, 1 fallback),
         u64 action tag, u64 nonce,
         opt signer (presence tag, then 20 bytes; present and all zero is malformed),
         opt vault (presence tag, then 20 bytes)
entry    u16 batch index, u16 batch count (count 0, or index not below count, is malformed)
terms    u8 side (0 bid, 1 ask, 2 not stated),
         u8 order type (0 unknown, 1 limit, 2 trigger-market, 3 trigger-limit),
         the prices that type holds: unknown opt scalar; limit scalar;
           trigger-market opt scalar, scalar trigger, u8 role; trigger-limit scalar,
           scalar trigger, u8 role (role 0 unspecified, 1 take-profit, 2 stop-loss),
         u8 time in force (0 unknown, 1 GTC, 2 IOC, 3 ALO),
         u8 grouping (0 not applicable, 1 normal TP/SL, 2 position TP/SL),
         u8 reduce-only (0 or 1), scalar quantity
```

| Kind | Name | Body after `version`, `kind` |
|---|---|---|
| 11 | `KIND_INTENT_NEW` | symbol, common, entry, terms, opt 16-byte client order ID |
| 12 | `KIND_INTENT_CANCEL` | symbol, common, entry, `u64` order ID |
| 13 | `KIND_INTENT_CANCEL_BY_CLIENT_ID` | symbol, common, entry, 16-byte client order ID |
| 14 | `KIND_INTENT_MODIFY` | symbol, common, entry, `u8` target (0 then `u64` order ID; 1 then 16-byte client order ID), terms, opt 16-byte new client order ID |
| 15 | `KIND_INTENT_SCHEDULE_CANCEL` | **empty symbol**, common, `u64` fires-at milliseconds, 0 clears |

The codes are this encoding's own, as its aggressor and reason codes are (`record.rs:120-122`). A byte outside its table is `Malformed`, as `trade_flags` is.

**Kind 15's empty symbol** keeps the envelope a version-1 reader walks ("How the parts fit together", UDS record kinds). `decode` reads it, refuses a non-empty one as `Malformed`, and never calls the resolver, so an account-wide record is never `Ok(None)`. `RecordWriter::write` writes `""` for kind 15 and ignores the symbol passed.

**Decoding.** `Record` (`record.rs:226-237`, `#[non_exhaustive]`) gains `Intent(Intent<'a>)`, by value, since a decoded record cannot hand out a reference to a local. `UdsAdapter::on_payload` (`dz-adapter-uds/src/lib.rs:220-227`) gains `Ok(Some(Record::Intent(intent))) => out.event(Event::Intent(&intent))`. `RecordWriter::write` covers every intent kind, so `UnsupportedEvent` (`record.rs:911`) stays unreachable for every variant this release defines.

### What consumers do with an intent before #268

| Consumer | Where | Until #268 |
|---|---|---|
| `carried()` | `dz-adapter-core/src/threaded.rs:363-401` | Refuses, `ParseError::schema(..)`. The match is exhaustive in its crate, so the branch is required. #269 changes only the text |
| The publisher | `publisher.rs:3457` | `_ => self.unroutable += 1`; `event_kind` labels it `book_update` by its `_` branch (`:2634-2637`) |
| The re-lowering | `dz-recorder-relower/src/relower.rs:681` | `events_not_lowerable` |
| The venue derivation | `dz-recorder-venue/src/derive.rs:906` | Counted as an event, folded into nothing |
| The UDS adapter | `dz-adapter-uds/src/lib.rs:220-227` | Forwards (Decision 11) |

### Allocation

The runtime-model design's rule (its Part 5, item 10) applies unchanged. Emitting an intent allocates nothing: the `Intent` is on the adapter's stack, its text borrows the payload, and the event borrows the `Intent`. An adapter that holds intents across payloads, to dedupe them or to recover signers off the loop, keeps them in storage it reuses, and parses text to `Scalar::Fixed` before holding it.

### Docs to update

- `rust/codec/README.md`: the crate table (`:5-11`) gains `dz-edge-order-intent`. "Feed crates and core" (`:15-35`) shows `FEED_MAGIC` and when a message states it. "Adding a feed" (`:37-42`) adds `FEED_MAGIC` for a payload under a Type ID another feed uses, and the `goldenVectorsReadElsewhere` step for a feed with no Go parser.
- `rust/codec/dz-edge-order-intent/README.md`, new, on the shape of `rust/codec/dz-edge-mbo/README.md`: the message table, the value sets, the unused-field rule as encode, decode, accessors and defects, `NO_INSTRUMENT`, and how to regenerate the vectors.
- `dz-edge-core/src/message.rs` (`FEED_MAGIC`) and `src/feed.rs:35-50` (`SIZES` does not separate two payloads of one size).
- `README.md:41-46` and `RELEASING.md:60`: the crate lists.
- `testdata/golden/README.md`: provenance for the eight files, transcribed and read by Rust only; "who reads what"; the Vectors table. `go/marketbyprice-parser/golden_test.go:648-655`: the counts.
- `dz-adapter-core/src/event.rs:7-29`: an intent is an observed submission, not book state, and the one variant that may name no instrument; the new types' docs state what a venue may leave unstated. `sink.rs:150-151`: every event but an account-wide intent names an instrument. `threaded.rs:41-55` and `carried`'s doc (`:331-350`). `lib.rs:140-143`: the re-exports.
- `dz-adapter-uds/src/record.rs:42-47`: kind 15 beside the batch boundary, and the five layouts.
- `dz-publisher-lowering/src/lib.rs:9-55`: "decided here" gains `Event Flags` and the unused-field rule; "Scope" gains order-intent.
- `dz-publisher-refdata/src/state.rs:691` and `:703`: a derived ID of `u32::MAX` is declined.

### Breaks

All fit one minor release; the workspace is pre-1.0 at 0.10.0 (`rust/Cargo.toml:42`). No existing golden vector changes. `EncodeError::AnotherFeedsPayload` breaks an exhaustive `match`; the workspace has one, `dz-publisher-egress/src/error.rs:215-218`, which maps it to `not_carried_by_feed`. `Event` and `Record` are `#[non_exhaustive]`, so the new variants reach a consumer's `_` branch with no compile break. The registry declines a symbol whose derived ID is `u32::MAX` as `IdUnavailable`, one symbol in 2^32 under CRC-32. Go: `golden_test.go` and the manifest only. Every row is in the consolidated table.

## Part 2. Order-intent: the runtime and the threaded model

Settles #251 items 4, 5, 6, 11 and 12 for order-intent. Built by #268 (the runtime feed) and #269 (the threaded model).

### 2.1 The runtime feed (#268)

#### Decision 1: `FeedSpec::OrderIntent`

In `dz-venue-composition/src/config.rs:298-312`:

```rust
/// `dz-edge-order-intent`: the five intent messages on mktdata, and
/// reference data on refdata. No snapshot port role: the feed carries
/// intent, not book state, and has no snapshot or replay.
OrderIntent,
```

`ALL` gains it (`:316`). `SUPPORTED` becomes `"top-of-book, market-by-price, market-by-order, order-intent"` (`:323`). `as_str` reads `<OrderIntent as WireFeed>::NAME` (`:327`). `port_roles` is `&[PortRole::Mktdata, PortRole::Refdata]` (`:342`), from the two-port table at `spec.md:58-65`. `has_snapshot_port` is `false` (`:357`). `FeedSpec` is not `#[non_exhaustive]`, so every match breaks until it decides (`:288-297`): `compose_feeds`, then `pacing::capacity_line`, which returns `None` as for top-of-book (`dz-publisher-runtime/src/pacing.rs:164-168`). `impl EmittedFeed for OrderIntent` goes beside the others (`dz-publisher-runtime/src/config.rs:884-899`).

**The refusals #268 asks for already exist.** `FeedSection::resolve` refuses a snapshot port on a spec without the role (`config.rs:1588-1599`, `SnapshotPortNotCarried`), a cycle with no port (`:1626-1630`, `SnapshotCycleWithoutPort`), and a rate with no port (`:1634-1640`, `SnapshotRateWithoutPort`). All three read `has_snapshot_port`, as does the one-depth-feed rule at load (`config.rs:1851`) and in `compose_feeds` (`run.rs:1113`), so order-intent is never a depth feed. #268 adds tests, not checks.

**The document.** No new key:

```toml
[[feed]]
spec            = "order-intent"
channel_id      = 0
source_id       = 32768
multicast_group = "233.252.0.12"
mktdata_port    = 7100
refdata_port    = 7101
# snapshot_port, snapshot_cycle and snapshot_rate are refused on this feed
```

`heartbeat_interval` (1 s), `definition_cycle` (30 s) and `manifest_cadence` (1 s) keep their defaults (`config.rs:510-520`), the cadences the spec recommends (`spec.md:147`, `:403-404`).

#### Decision 2: what a shard may carry

**Top-of-book, one depth feed and order-intent, in any combination with at least one.** Nothing new is refused on a shard but the `Channel ID`, and across shards a second order-intent shard (Decision 3).

Each feed on a shard is its own `FeedPipeline`, with its own ports and channel egress (`pipeline.rs:192-209`) and its own era, keyed by specification and shard (`dz-publisher-egress/src/era.rs:18-21`). An order-intent pipeline shares only the shard's reference data, which every feed of a shard shares (`publisher.rs:357-379`), and order-intent restricts no asset class. The rules that bind a shard's feeds apply unchanged:

- `ShardSpecsDisagree` (`config.rs:1840-1882`): if one shard carries order-intent, every shard does. With Decision 3's refusal, a document that names order-intent has one shard.
- `DuplicateChannelId` is per specification (`config.rs:1754-1763`), so an order-intent block may share `Channel ID` 0 with its shard's top-of-book block. `ChannelInstancePortShared` (`:1774-1785`) gives it ports of its own.

**The documented deployment runs it alone**, as the motivating venue does. `BRINGING-UP-A-FEED.md` gives the reasons:

- **A process ends whole.** `book_lost` and every consistency-guard exit end every shard and feed (market-by-order design, Part 3, Decision 11). A book fault would restart the intent feed and change its `Reset Count`.
- **The load.** About 11,400 actions a second at about 24 µs to recover each signer is about 0.27 s of CPU per second, which belongs on a decoder thread of its own (Decision 14).
- **The upstream source differs.** The motivating venue writes its actions to their own file, with their own dedupe window (Decision 9) and live-edge rule (Decision 8).
- **The latency families would mix.** An intent counts as `book_update` (Decision 15).

Rejected: **refusing order-intent beside another feed.** It encodes a deployment choice as a load rule: a venue whose one upstream connection delivers both its book and its actions would need two processes reading it. Rejected: **a separate binary or venue kind.** It is the same runtime, composed from a document that names one feed.

#### Decision 3: `Channel ID` 0, on one shard

"This version uses a single channel (ID 0)" (`spec.md:69`), and `Channel ID` is "`0` in v1" (`:93`). The spec also tells a v1 subscriber that the channel component of an instrument's key is constant (`:205`), so a non-zero one is something such a subscriber may not handle. `FeedSection::resolve` (`config.rs:1528`) refuses it after the spec resolves:

```rust
/// An `order-intent` block on a `Channel ID` other than 0.
///
/// The order-intent specification uses one channel, ID 0, in this version.
#[error(
    "the `[[feed]]` block for `order-intent` on shard `{shard}` states \
     `channel_id = {channel_id}`. This version of the order-intent \
     specification uses one channel, ID 0: state `channel_id = 0`."
)]
OrderIntentChannelNotZero { shard: String, channel_id: u8 },
```

**What follows: one shard.** `ChannelIdOnTwoShards` refuses two shards on one `Channel ID` under one `Source ID` (`config.rs:1764-1773`), so a second order-intent shard would need a second `Source ID`. The spec makes `Source ID` the venue: every host of a venue emits the same one (`spec.md:206`), it is part of the subscriber's dedupe key (`:383`), and account ids are compared only within one (`:216`). Separate `Source ID`s would split one signer's actions, and turn one account-wide cancel into one event per shard. So the load refuses a second shard that carries order-intent, in `dz-publisher-runtime/src/config.rs` beside the shard checks (`:1840-1882`). `StartupError` gains the variant, which names its two shards as `ChannelIdOnTwoShards` does:

```rust
/// Two shards that both carry `order-intent`.
///
/// The order-intent specification makes `Source ID` the venue: one per
/// venue, part of the subscriber's dedupe key, and the scope account ids are
/// compared in. Two shards need two, which would split one signer's actions
/// and send one account-wide cancel as two events.
#[error(
    "the `[[feed]]` blocks for `order-intent` on shard `{first_shard}` and on shard \
     `{second_shard}` put the feed on two shards. The order-intent specification \
     uses one `Source ID` per venue, and two shards need two: name `order-intent` \
     on one shard only."
)]
OrderIntentOnTwoShards { first_shard: String, second_shard: String },
```

With `ShardSpecsDisagree`, a document that names order-intent has one shard. **The deployment is one order-intent process per venue**, under the venue's `Source ID`; a redundant host is another such process on its own ports (`spec.md:206`).

Rejected: **any `channel_id`.** `spec.md:205` describes a sharded deployment, but `:69` and `:93` fix 0 for this version. Lifting the refusal later accepts documents and refuses none (open question 5).

Rejected: **several shards with several `Source ID`s**, each on `Channel ID` 0 with ports of its own, as the runtime-model design's rules allow (its Part 1, Decision 3). The reasons above. The refusal stands until open questions 2 and 3 are answered, and lifting it then accepts documents and refuses none.

#### Decision 4: the shard's order-intent slot

`ShardFeeds` (`publisher.rs:186-198`) gains a third send path:

```rust
pub struct ShardFeeds {
    name: String,
    top_of_book: Option<FeedPipeline<TopOfBook>>,
    depth: Option<DepthPipeline>,
    order_intent: Option<FeedPipeline<OrderIntent>>,
}

impl ShardFeeds {
    pub fn new(
        top_of_book: Option<FeedPipeline<TopOfBook>>,
        depth: Option<DepthPipeline>,
        order_intent: Option<FeedPipeline<OrderIntent>>,
    ) -> Option<Self>;
    pub const fn order_intent(&self) -> Option<&FeedPipeline<OrderIntent>>;
    pub const fn order_intent_mut(&mut self) -> Option<&mut FeedPipeline<OrderIntent>>;
}
```

`new` reads the name off whichever send path exists (`:210-224`), and returns `None` only when all three are absent. Every method that walks a shard's send paths walks the third: `source_id`, `channel_ids`, `dark_transmitter`, `dropped_sinks`, `route_states` and `tick` (`:301-379`); `shut_down` (`:1924-1980`); and `flush_live`, `flush_expired_live` and `settle_live` (`:2425-2510`). `Feeds` gains `order_intent_on`, `order_intent_on_mut` and `carries_order_intent` beside `depth_on` (`:526-531`). `compose_feeds` (`run.rs:1096-1165`) gains the branch:

```rust
FeedSpec::OrderIntent => {
    order_intent = Some(FeedPipeline::new(
        feed,
        Arc::clone(metrics),
        eras.begin_era::<OrderIntent>(feed.shard.era_shard())?,
        opened,
    ));
}
```

The ports are `Ports { mktdata, refdata, snapshot: None }`, as top-of-book's. The era file is `order-intent.era`, or `order-intent.<shard>.era` (`era.rs:45-70`).

Rejected: **a third `DepthPipeline` variant.** Order-intent is not depth, and sits beside a depth feed. Rejected: **a collection of boxed pipelines.** `Feeds` rejects dynamic dispatch on the datagram path for one indexed load (`publisher.rs:416-426`).

#### Decision 5: routing

| Event | Order-intent feed | Other feeds |
|---|---|---|
| An intent that names an instrument | `0x30` to `0x33` on mktdata, on that instrument's shard | none |
| An account-wide intent | `0x34` on mktdata, once, on the one order-intent shard, with that shard's `Source ID` | none |
| `batch_boundary`, `desynchronised` | none | as today |
| `book_lost` | the process exits | the process exits |

**An intent that names an instrument** follows the `Quote` branch (`publisher.rs:3025-3045`):

1. Resolve the shard with `shard_of` (`:2170-2172`).
2. If no order-intent feed carries it, count it unroutable and return before lowering, as `top_of_book_carries` does (`:2184-2187`). An unknown handle reaches the lowering and is refused there (`:2163-2169`).
3. Lower. On refusal, `Refusals::record` with the returned reason.
4. Send on the shard's order-intent pipeline, record the arrival, and settle what left.

**An account-wide intent** names no instrument, as `batch_boundary` does (`publisher.rs:2989-3000`), and goes to the shard that carries order-intent, of which Decision 3 allows one. It is lowered once, with that shard's `ShardFeeds::source_id` (`:301-306`), and sent on its order-intent feed. With no order-intent feed in the process, it is counted unroutable. Why one shard is in "How the parts fit together".

#### Decision 6: packing, heartbeats and the definition cycle

- **Live packing.** `packs_live` is true for order-intent (`pipeline.rs:421`). The spec asks a publisher to pack several messages into one datagram, up to the MTU (`spec.md:399`). The pipeline flushes on the depth feeds' signals: the input drains, the MTU, the tick, `MAX_LIVE_HOLD`, and under the threaded model the end of each batch (`pipeline.rs:32-40`). One `send_intent(&IntentMessage, ..)` matches the five and calls `live_mktdata` (`:1247-1260`) with each message's label.
- **Heartbeat** on mktdata only, when nothing else left (`pipeline.rs:869-883`, `:1019-1027`), as `spec.md:151` and `:404` ask.
- **Definitions are paced.** The shard's pacer is drained once per tick and handed to every feed of the shard (`publisher.rs:357-379`, `tick_pipeline` at `:2774-2805`), spreading one lap over 80% of `definition_cycle` (`dz-publisher-refdata/src/pacer.rs:11-25`), so no tick sends the whole set (`reference-data/spec.md:177`). `pack_definition` pushes a definition alone on a feed that does not carry `0x09` (`pipeline.rs:933-956`). An existing publisher of this feed, outside this repository, emits every definition at once on each cycle tick; the runtime does not.
- **The manifest** on its cadence, with `Valid` driven by the registry (`spec.md:403`).

### 2.2 No snapshot and no `EndOfSession`: a restart (item 4)

#### Decision 7: the teardown sends no `EndOfSession`

"A publisher going away is signaled by a `Reset Count` change on its return, not a session-end message" (`spec.md:125`). `0x06` is not in `CARRIES`, so the builder would refuse it as `NotCarriedByFeed` (`dz-edge-core/src/datagram.rs:254`), counted as an egress error (`dz-publisher-egress/src/error.rs:215-216`) on every shutdown.

So `FeedPipeline::send_end_of_session` (`pipeline.rs:894-910`) returns `Ok(())` without sending when `F` does not carry `EndOfSession::TYPE_ID`, the test `pack_definition` applies to a strike (`:941`). `shut_down` calls it on every pipeline (`publisher.rs:1953-1969`). `TeardownStep::ORDER` keeps its six steps (`:878`), and `EndOfSessionSent`'s doc (`:866`) says "on every channel instance whose feed carries it". The final `ManifestSummary` still carries `Valid = 0` (`reference-data/spec.md:181`).

Rejected: **skipping the call in `shut_down` by feed.** The pipeline knows its own `CARRIES`, and a second list of which feeds end sessions could disagree with it.

#### Decision 8: a restart is a new era

"Bump `Reset Count` and reset per-port `Sequence Number` to 0 on restart, resuming at the live edge of the upstream source" (`spec.md:405`, `:413`).

| Field | The spec | The runtime | An existing publisher, outside this repository |
|---|---|---|---|
| `Reset Count` across a restart | changes (`spec.md:97`, `:405`) | one past the persisted value, `255` wrapping to `0`; `1` with no history (`era.rs:30-40`, `:190-212`) | always `0` |
| `Reset Count` across the two ports | shared (`spec.md:97`) | one era per block, shared by its port roles (`era.rs:46-52`) | one value |
| First `Sequence Number` on each port | `0` (`spec.md:94`, `:400`) | `0` (`dz-publisher-egress/src/sequencer.rs:57-68`) | `1` |
| A message announcing the end | none (`spec.md:125`) | none (Decision 7) | none |

The runtime follows the spec. A subscriber that tracks `Reset Count` by inequality (`spec.md:385`) never sees that other publisher restart.

**Where the file tail attaches.** "Events that occurred during publisher downtime are intentionally never published" (`spec.md:405`), and a batch read at the crash is never re-emitted (`:415`). The file tail's first connect attaches at the end of the newest file by default, `start = "end"` (`dz-ingress-filetail/src/config.rs:84-94`), and a restart is a first connect. `start = "beginning"` or `"offset"` re-emits on every restart. The runtime cannot refuse it, since it does not know which input feeds which feed, so `BRINGING-UP-A-FEED.md` states it for an intent process, and recommends `jump_after` (`config.rs:68-71`, `:108-121`): "late events are worse than absent ones" (`spec.md:411`; open question 12).

**What a subscriber sees.**

1. The old process stops. On a signal, the threaded model publishes what it had queued first (`dz-publisher-runtime/src/threaded.rs:1009-1026`); on a guard exit it publishes nothing more and logs what it left (`:1029-1041`). Then the final `ManifestSummary` with `Valid = 0`, and no `EndOfSession`. A crash sends nothing.
2. The new process's first datagram on each port has `Sequence Number` 0 and the new `Reset Count`.
3. The subscriber resets both ports' expected sequence and drops its reference data until the definition cycle rebuilds it (`spec.md:385`, `:414`). Events from the gap are lost by design.
4. The dedupe window starts empty (Decision 9). An action seen again from a redundant input that lagged is published again, which the spec accepts (`spec.md:384`, `:415`).

Nothing here is new code. #268 adds the test that proves it for this feed.

### 2.3 Deduplication (item 5)

#### Decision 9: the runtime does not dedupe intents; the adapter does

The publisher performs "first-observation dedup over a bounded window, using a venue-defined publisher dedupe identity (a full-precision per-venue key, distinct from the truncated wire Action Tag)" (`spec.md:402`). Subscribers dedupe again on `(Source ID, Action Tag, Batch Index, Signer)` (`spec.md:383`), and tolerate duplicates past their window (`:384`).

**Why no rule the runtime holds fits.**

- **`Order::Identity` assumes keys that grow with time.** Its window is the last 256 keys per instrument (`dz-adapter-core/src/threaded.rs:698-707`), and a key at or below the highest one evicted is dropped as late (`:757-778`, the check at `:767-769`); its doc says "the key should grow with time" (`:303-312`). An action tag is a hash (`spec.md:207`). Once the window has evicted one key, the highest evicted is a random 64-bit value, and every new key below it is dropped.
- **The key is not a `u64`.** The publisher's identity is venue-defined and full-precision (`spec.md:402`); the subscriber's is 32 bytes.
- **The window is per instrument** (`threaded.rs:816-822`), and an account-wide intent has none.
- **The window is a count, and the spec's is time.** 256 keys on a busy instrument is a fraction of a second, shorter than the skew between two redundant node files.
- **The loop stage comes after the expensive part.** Dedupe saves signer recovery, which runs in the decoder.
- **`Order::Supersedes` drops any key not above the last applied** (`threaded.rs:805-815`). Intents are not superseded.

**What the runtime does.** It applies every intent it is handed, in push order, as `Order::None` is always applied (`threaded.rs:803-804`). It counts each lost claim a decoder reports with `DecodedSink::duplicate` on `dz_publisher_ingress_duplicates_total` (`dz-publisher-runtime/src/threaded.rs:368-371`). It holds no key, window or claim table for an intent, compares nothing across connections or shards, and keeps nothing across a restart.

**What the adapter must do.**

1. **Compute the venue's identity for an action** from what it has parsed, before it recovers the signer.
2. **Claim it once across every connection**, in one shared table whose handle `ThreadedAdapter::decoder` (`&self`) gives each decoder (`dz-adapter-core/src/threaded.rs:190-196`). The claim is an atomic insert-if-absent; a decoder may share such state, as it does a `ClaimTable` (`:226-230`, `:439-485`).
3. **On a lost claim, call `out.duplicate()` and stop**, before the recovery, the decode `ClaimTable` exists to save (`:25-28`).
4. **Claim after what is likely to fail.** A claim that wins and then fails loses that action on every connection (`:461-466`).
5. **Bound the window by the venue's time**, such as `Source Timestamp`, in storage it reuses: retained state under the allocation rule (runtime-model design, Part 5, item 10).
6. **Use the same table under `Inline`**, which builds each decoder from `ThreadedAdapter::decoder` (`threaded.rs:931-942`), so a replay of several connections dedupes as live does.

A live run's winning copy is the one whose decoder claimed first, with its own node's `Source Timestamp`; a replay fixes the recording's order (`BRINGING-UP-A-FEED.md:482-486`).

Rejected: **a runtime claim table for intents.** The threaded design has the runtime own dedupe so two venues' copies of one rule cannot drift (`docs/superpowers/specs/2026-10-20-threaded-input-model-design.md:140-154`). With one venue there is nothing to drift from, and the identity, its width and its clock are that venue's (Follow-up 4). Rejected: **a new `Order` variant.** `Order` is `#[non_exhaustive]` (`threaded.rs:286-293`), so one can come later, and a loop-stage rule would still come after the recovery.

### 2.4 The threaded model (#269, item 6)

#### Decision 10: an intent crosses the queue owned

The queue carries `Decoded` (`dz-publisher-runtime/src/threaded.rs:134-136`, `:755`), whose event is an `Event<'static>` that "borrows nothing from the payload it came from" (`dz-adapter-core/src/threaded.rs:315-329`). `Event::Intent` borrows its struct, and a decoder may not allocate or leak per payload (`threaded.rs:226-230`). So `Intent<'static>` crosses by value. In `dz-adapter-core/src/threaded.rs`:

```rust
pub trait DecodedSink {
    // ...the four methods at threaded.rs:253-284, unchanged...

    /// Emit one order intent, owned.
    ///
    /// Only `Order::None`: the runtime holds no identity rule for an intent,
    /// and the adapter dedupes before it pushes. Applied in push order, by
    /// `ThreadedAdapter::on_decoded_intent`. No `Scalar::Text` anywhere in it.
    /// Anything else is dropped and the payload counted as a parse error: see
    /// `carried_intent`.
    fn push_intent(&mut self, intent: Intent<'static>, order: Order);
}

/// One decoded order intent, as the publisher loop applies it. Public fields,
/// for the reason `Decoded` has them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DecodedIntent {
    pub intent: Intent<'static>,
    pub order: Order,
    pub connection: ConnectionId,
    pub recv_ts_ns: u64,
}

pub trait ThreadedAdapter: Adapter {
    // ...decoder and on_decoded, unchanged...

    /// One decoded intent, on the publisher loop. Defaulted to forward.
    fn on_decoded_intent(&mut self, decoded: &DecodedIntent, out: &mut dyn EventSink) {
        out.event(Event::Intent(&decoded.intent));
    }
}
```

`push_intent` takes an `Order` so that a later rule is a new accepted value, not a new signature; today only `Order::None` is accepted (Decision 11). It is **not defaulted**: the sinks that matter are the runtime's, `ConnectionSink` (`dz-publisher-runtime/src/threaded.rs:336-376`) and `InPlace` (`dz-adapter-core/src/threaded.rs:863-898`), and a default could only drop the intent silently. A venue's test sink gains one method, and the compile error is where its decision is due. `on_decoded_intent` **is defaulted**, as `on_decoded` is (`:219-221`). No wrapper forwards `ThreadedAdapter` methods: the loop calls the shared box directly (`dz-publisher-runtime/src/threaded.rs:596`, `:623`), and `ThreadedAsInline` forwards `Adapter` methods only (`dz-venue-composition/src/registry.rs:288-355`).

**In the runtime**, the queue's element becomes a private enum:

```rust
enum Queued {
    Event(Decoded),
    Intent(DecodedIntent),
}
```

`Outbox`, `Held` and `Drain` carry `Queued` (`dz-publisher-runtime/src/threaded.rs:133-175`, `:456-459`, `:522-532`). `Drain::recv` observes the queue wait from either kind's `recv_ts_ns` (`:539-561`). `Drain::apply` (`:591-635`) runs the loop stage for an event as today, and for an intent skips the dedupe, states the payload scope, and calls `on_decoded_intent`. No public signature changes.

**Size.** `Decoded` is 192 bytes (`Event` 152, `Order` 16, `ConnectionId` 16, `recv_ts_ns` 8). `DecodedIntent` is Part 1's measured 224 plus the same 40, so `Queued` is at least 264 bytes, and a full queue of `QUEUE_DEPTH` (65,536, `threaded.rs:91`) about 17 MB, against 12.6 MB today. `Event` does not grow.

Rejected: **the intent by value in `Event`**, so `push(Event<'static>)` carries it. It grows every `Event` by 72 bytes (Part 1, Decision 7). Rejected: **`push` taking an enum of event or intent.** It breaks every decoder's `push` and every `on_decoded` that reads `decoded.event`, a public field (`threaded.rs:319-329`, read at `dz-adapter-core/tests/threaded.rs:434-440` and `dz-publisher-runtime/tests/threaded_packing.rs:861-866`). Rejected: **a `Box` per intent**, refused by the decoder's no-allocation rule.

#### Decision 11: `carried()` and `carried_intent()`

`carried()` returns the `InstrumentRef` the loop dedupes on (`dz-adapter-core/src/threaded.rs:351`, used at `dz-publisher-runtime/src/threaded.rs:601-604`). An intent has no dedupe key, and the account-wide kind has no instrument. So `carried()` keeps its signature and refuses `Event::Intent` with "an order intent is pushed owned, with `push_intent`". A new function is the one rule both sides of `push_intent` apply, as `carried` is for `push` (`threaded.rs:331-334`):

```rust
/// Why `push_intent` refuses an intent, if it does.
///
/// # Errors
///
/// `ParseError::Schema` for an `Order` other than `Order::None`: the runtime
/// holds no identity rule for an intent, and its dedupe is the adapter's. And
/// for a `Scalar::Text` in any price or quantity: the decode stage exists to
/// parse the decimal.
pub fn carried_intent(intent: &Intent<'_>, order: Order) -> Result<(), ParseError>;
```

Refused at the connection, so the parse error counts against its payload (`dz-publisher-runtime/src/threaded.rs:354-358`); its neighbours are still applied (`dz-adapter-core/src/threaded.rs:839-843`). `Order::Identity` or `Order::Supersedes` keyed by an action tag would pass every unit test of one intent and drop nearly every intent in production (Decision 9). Refused at the push, it is a counted parse error on the first payload.

#### Decision 12: `Inline` drives the same decoder

`Inline::on_payload` (`dz-adapter-core/src/threaded.rs:925-950`) keeps a decoder per connection and runs it through `InPlace`. `InPlace::push_intent` applies `carried_intent`, builds the `DecodedIntent` with the payload's connection and stamp, and calls `adapter.on_decoded_intent`: the loop's code path, serially. So a venue composed inline and the same venue composed threaded run one decoder, and a replay, which runs inline (`BRINGING-UP-A-FEED.md:482-486`), decodes as live does.

**"The same bytes" (#269) means the same messages in the same order.** The threaded loop flushes once per batch of at most `BATCH` (32) events (`dz-publisher-runtime/src/threaded.rs:93-104`); the inline driver flushes when its input drains. A payload of hundreds of actions leaves inline in full datagrams and one partial, and threaded in several partial ones. So the messages match byte for byte and in order, and the datagram boundaries, `Send Timestamp`s and `Sequence Number`s differ.

#### Decision 13: publication follows push order

- **Per connection.** An `Outbox` queues a payload's items behind what it holds (`dz-publisher-runtime/src/threaded.rs:140-154`), the queue is first in, first out, and `apply` takes a batch in order (`:598`). Intents and events from one decoder share one `Outbox`, so their order across kinds holds.
- **On the publisher.** Each intent is packed into its shard's open mktdata datagram in the order applied, and packing never reorders.
- **Across connections**, the order is arrival at the publisher, which is how "emit in arrival order" (`spec.md:399`) holds, as the threaded design states (`docs/superpowers/specs/2026-10-20-threaded-input-model-design.md:201-205`).
- **Across shards**, nothing would order two channels (open question 4). A document carries order-intent on one shard (Decision 3), so a process has one order-intent channel.

#### Decision 14: one decoder per connection; a pool lives inside it

One decoder per connection, built at startup and kept across reconnects (`dz-adapter-core/src/threaded.rs:190-196`; built at `dz-publisher-runtime/src/threaded.rs:769`). `[ingress] decode_threads` sizes the worker runtime, by default one thread per connection up to the host's cores less one (`threaded.rs:114-120`, `:891-899`). The motivating venue's one file of actions is one connection and one decoder thread, loaded to about a quarter.

**Decode off the loop matters here.** One line can carry hundreds of actions, and the driver checks its turn budget only between payloads (runtime-model design, "Two bounds on an always-ready file tail"). Inline, a line of 500 actions holds the loop for about 12 ms of recovery, more than one `TICK`. Threaded, the loop applies decoded intents in batches and ticks between them (`dz-publisher-runtime/src/threaded.rs:814-824`).

**A venue that needs more than one thread for one connection runs a pool inside its decoder.** The runtime needs nothing new, and relies on this:

- `decode` returns only after it has pushed every intent of the payload, in publication order.
- The pool and its buffers are built in `ThreadedAdapter::decoder`, not per payload (`dz-adapter-core/src/threaded.rs:226-230`).
- The pool's threads are the venue's, outside `decode_threads`. While `decode` waits on them it holds its worker thread.
- Backpressure is unchanged: a full queue holds the next receive (`dz-publisher-runtime/src/threaded.rs:177-183`).

Rejected: **several runtime decoders for one connection.** Their pushes would interleave, and ordering them would need a reorder stage. #269 puts it out of scope.

### 2.5 Metrics (item 11)

#### Decision 15: labels, the feed, buckets and `event_kind`

**`EgressMessageType`** (`dz-publisher-metrics/src/labels.rs:512-567`) gains five variants, each on mktdata only, and `ALL` goes from 19 to 24:

| Variant | Token | Wire message | Size |
|---|---|---|---|
| `OrderNew` | `order_new` | `0x30 OrderNew` | 124 |
| `OrderCancelByOrderId` | `order_cancel_by_order_id` | `0x31 OrderCancel` | 88 |
| `OrderCancelByClientId` | `order_cancel_by_client_id` | `0x32 OrderCancelByClientId` | 96 |
| `OrderModify` | `order_modify` | `0x33 OrderModify` | 148 |
| `ScheduleCancel` | `schedule_cancel` | `0x34 ScheduleCancel` | 88 |

**Why `0x31` is not `order_cancel`.** That token is market-by-order's `0x11` (`labels.rs:524`, `:578`). `dz_publisher_egress_messages_total` is labelled by `port_role` and `message_type` (`dz-publisher-metrics/src/metrics/egress.rs:66-86`), and `dz_publisher_encode_duration_seconds` by `message_type` alone (`metrics/latency.rs:86-104`). Neither carries `feed`, and a process may carry market-by-order and order-intent (Decision 2), so a shared token would sum a 32-byte book delta and an 88-byte cancel request. Rejected: an `intent_` prefix on all five. Four names are already unique in the family, and a token is the spec's message name where it can be.

**They land first in #268** ("How the parts fit together", Labels). The port-role mirror (`port_roles_match_the_codec`, `labels.rs:686-740`) checks each against Part 1's types, its count at 24. `dz-edge-order-intent` becomes a dependency of `dz-publisher-metrics`, for the buckets, as `dz-edge-mbo` is.

**The feed label** is `Feed::NAME`, `order-intent`. `Config::channels` builds each block's `ChannelLabels` from its spec's token (`dz-publisher-runtime/src/config.rs:1351-1360`; `dz-publisher-metrics/src/lib.rs:118-124`), so it needs no code; a test pre-creates the per-channel series on two roles, and none on snapshot.

**Buckets.** `messages_per_datagram_buckets` (`dz-publisher-metrics/src/buckets.rs:85-102`) adds each capacity and one below it, derived from the codec sizes as `QUOTES_PER_DATAGRAM` is (`:42-46`). A datagram holds 1,208 bytes of messages (`dz-edge-core/src/constants.rs:21`, `:33`):

| Constant | Message | Capacity | Bounds | New |
|---|---|---|---|---|
| `ORDER_NEWS_PER_DATAGRAM` | `OrderNew` | 9 | 8, 9 | 9 |
| `ORDER_MODIFIES_PER_DATAGRAM` | `OrderModify` | 8 | 7, 8 | 7 |
| `CANCELS_BY_CLIENT_ID_PER_DATAGRAM` | `OrderCancelByClientId` | 12 | 11, 12 | 11 |
| `INTENT_CANCELS_PER_DATAGRAM` | `OrderCancel`, `ScheduleCancel` | 13 | 12, 13 | 13 |

8 and 12 are already bounds. The capacities match the spec's table (`spec.md:423-431`). The family is a proposal, so new bounds break no normative contract (market-by-order design, Part 3, Decision 14).

**`event_kind`.** The family has two values, `book_update` and `trade` (`labels.rs:450-468`), set by the normative playbook. `event_kind` (`dz-publisher-runtime/src/publisher.rs:2625-2639`) maps `Event::Intent` to `BookUpdate` by name, before the wildcard. An intent is not a book update, but a new value changes a normative family's label set, which market-by-order declined for the same reason. In an intent process `book_update` means intents (Follow-up 5). The lowering's refusals stay `reason` only (`dz-publisher-metrics/src/metrics/lowering.rs:23-38`).

### 2.6 Correctness without a checker (item 12)

#### Decision 16: what this repository checks, and what waits

`dz-conformance` judges `tob`, `midpoint`, `mbo` and `mbp` only (`tools/conformance/main.go:25`, `:71-83`; `core/registry.go:18`), and no Go parser reads this feed. What can be checked here:

| Check | What it holds | Where | PR |
|---|---|---|---|
| Layout and golden vectors | Every field at its offset; vectors transcribed from the tables | Part 1 | #266 |
| Lowering to the vectors | Each event lowers to its vector; an absent conditional field is zero | Part 1 | #267 |
| **The vectors on the wire** | The canonical events, emitted by a test adapter through the composed runtime, reach the wire as the vectors' bytes | `dz-publisher-runtime/tests/order_intent.rs` | #268 |
| **A self-check suite over a recording** | The rules below, read with the suite's own offsets | `dz-recorder-e2e/tests/intent_feed.rs` | #268 |
| **The recorder reads it** | Every recorder crate reads the archive to the end, decodes the reference data, and counts the events `unknown_type` with no `foreign_magic` (`dz-recorder-relower/src/wire.rs:327-338`, `:480`) | `intent_feed.rs` | #268 |
| **Push order and model parity** | Decisions 12 and 13 | `dz-publisher-runtime/tests/threaded.rs` | #269 |

**The self-check suite's rules**, each a publisher MUST a recording can show:

| Rule | Spec |
|---|---|
| Every datagram has magic `0x494F`, Schema Version 3, `Channel ID` 0 | `spec.md:91-93` |
| Each message's header `Flags` is 0 | `:112` |
| mktdata carries only `0x01` and `0x30` to `0x34`; refdata only `0x02` and `0x07`; no `0x06`, ever | `:64-65`, `:125` |
| Each port's `Sequence Number` starts at 0 and is dense; the two ports share one `Reset Count` | `:94`, `:97`, `:400` |
| A restart changes `Reset Count` on both ports and starts both series at 0 | `:405` |
| Messages leave in the order the adapter emitted them | `:399` |
| Every message decodes with Part 1's decoder, states no defect, and re-encodes to its own bytes | `:247` |
| A `ScheduleCancel` has `Instrument ID` `0xFFFFFFFF`, `Batch Index` 0 and `Batch Count` 1 | `:358`, `:362-363` |
| Every `Instrument ID` on mktdata other than `0xFFFFFFFF` is defined on refdata within one cycle | `:147`, `:389` |
| Definitions spread over the cycle; no tick sends the published set | `reference-data/spec.md:177` |
| A heartbeat on idle mktdata within `heartbeat_interval`, and none on refdata | `spec.md:151`, `:404` |
| The final `ManifestSummary` has `Valid = 0` | `reference-data/spec.md:181` |

Dedupe is the adapter's, so the suite does not grade it on the runtime; the harness adapter's own test holds that two connections delivering one action publish it once. The suite lives in tests beside `order_feed.rs`, which carries the same split (`dz-recorder-e2e/tests/order_feed.rs:1-26`).

**What waits for the checker (edge-feed-spec #59):** an outside implementation, graded rule IDs, the subscriber's algorithm (the dedupe window, the re-latch on `Reset Count`, the refdata invalidation, `spec.md:383-389`), and planted violations. Then `intent_feed.rs` gains a `conformance`-feature branch, as `order_feed.rs` runs `dz-conformance -feed mbo`. **What waits for a Go parser:** `BRINGING-UP-A-FEED.md`'s checklist asks that "a Go parser exists" and that vectors are "asserted by both languages" (`:1456-1462`). This feed meets neither when #268 lands (Follow-up 1).

### Docs to update

- `BRINGING-UP-A-FEED.md`:
  - "1. Implement the adapter" (`:78`): where order events never cross the queue (`:160-162`), add that an intent does, owned, through `push_intent`; its dedupe is the adapter's, claimed in the decoder before signer recovery; a pool inside the decoder pushes in order (#269).
  - "5. Configuration" (`:559`): the order-intent block (two ports, `channel_id = 0`, no snapshot keys); that it runs alone, on one shard, in one process per venue, and why; for its file tail, `start = "end"` and a `jump_after` (#268).
  - "Checklists" (`:1436`): an order-intent row, and that it has no Go parser yet (#268).
- `dz-adapter-core/src/threaded.rs`: the "Only quotes and trades" section (`:41-55`) and the inline section (`:57-63`); `push` (`:262-267`); `Order::None` (`:294-295`); `carried` (`:331-350`). `lib.rs`: "What breaks an implementor" names `push_intent`.
- `dz-publisher-runtime/src/threaded.rs`: the module note (`:1-46`).
- `dz-publisher-runtime/src/publisher.rs`: the routing table (`:20-42`); `ShardFeeds`'s doc (`:156-185`); `shut_down` (`:1886-1912`) and `TeardownStep::EndOfSessionSent` (`:866`).
- `dz-publisher-runtime/src/pipeline.rs:32-46`: order-intent packs live.
- `dz-venue-composition/src/config.rs:288-312`: `FeedSpec`'s docs.
- `rust/publisher/README.md`: the feed list, Decision 3's one order-intent shard and why, and that the runtime does not dedupe intents.
- `rust/publisher/dz-publisher-metrics/README.md`: the five message types, `order-intent` as a `feed` value, the four bounds, the `event_kind` mapping.

### Breaks

The rows for #268 and #269 in the consolidated table: `FeedSpec`, `ShardFeeds::new`, `StartupError` (two variants) and `EgressMessageType` break at compile or signature outside the workspace; `send_end_of_session` changes behavior for no feed in the workspace; `DecodedSink::push_intent` is the one break a threaded venue meets; the queue grows by about 4.7 MB at full depth.

## Part 3. Perp-stats

Settles #251 items 7, 8 and 9, and items 10, 11 and 12 as they apply to perp-stats. Built later, by #270 (the codec), #271 (the boundary and the lowering) and #272 (the runtime).

### 3.1 The codec (#270)

#### Decision 1: the crate and its feed

`rust/codec/dz-edge-perp-stats/`, a workspace member after `dz-edge-order-intent`. It depends on `dz-edge-core` only. Dev-dependencies: `dz-edge-refdata` (an `InstrumentDefinition` in this feed's datagram), `dz-edge-tob` (a `Trade` refused), `dz-edge-order-intent` (its `OrderNew` refused), and `serde_json`.

```rust
/// Datagram delimiter for the perp-stats feed: "DP", little-endian on the wire.
pub const MAGIC_PERP_STATS: u16 = 0x4450;

/// The exponent every `rate` field is carried at: `raw * 10^-12`. A protocol
/// constant, not the instrument's.
pub const RATE_EXPONENT: i8 = -12;

/// The exponent every `notional` field is carried at: `raw * 10^-2`. A
/// protocol constant, not the instrument's.
pub const NOTIONAL_EXPONENT: i8 = -2;

pub struct PerpStatsFeed;

impl dz_edge_core::Feed for PerpStatsFeed {
    const MAGIC: u16 = MAGIC_PERP_STATS;
    const NAME: &'static str = "perp-stats";
    const CARRIES: &'static [u8] = &[0x01, 0x02, 0x06, 0x07, 0x30];
    const SIZES: &'static [(u8, usize)] =
        &[(0x01, 16), (0x02, 130), (0x06, 12), (0x07, 24), (0x30, 124)];
}
```

Transcribed from `spec.md:72-78`; the magic is `spec.md:26`. `0x03`, `0x04`, `0x05` and `0x08` are absent on purpose, against cross-decoding (`spec.md:80`); `0x09` is absent from the table. The exponents are `spec.md:55-56`, and the lowering reads them from here, so each is written once. **`SIZES` is stated** though it does not separate this `0x30` from `OrderNew`: it is the spec's Size column, and a test holds its keys to `CARRIES`.

**Names.** The crates design names the crate and its message (`2026-08-26-edge-publisher-crates-design.md:154`). A message takes its spec's name (market-by-order design, Part 1, Decision 2), so the message is `PerpStats` and the feed `PerpStatsFeed`, unlike `TopOfBook` and `MarketByOrder`, whose names collide with no message. Rejected: **`dz-edge-perp`**, which names the instrument class, not the feed. Rejected: **`PerpStatsMessage`**: every other message type is the table's name.

#### Decision 2: the `PerpStats` message

`src/perp_stats.rs`. `AppMessage` with `TYPE_ID = 0x30`, `SIZE = 124`, `PORT_ROLES = [Mktdata]` (`spec.md:78`), `FEED_MAGIC = Some(MAGIC_PERP_STATS)` (Part 1, Decision 5), and an empty `stamp_channel_id`.

| Offset | Wire field (`spec.md:135-155`) | Rust field | Type | Scale |
|---|---|---|---|---|
| 0 | Header | | 4B | Type `0x30`, Length 124 |
| 4 | Instrument ID | `instrument_id` | `u32` | |
| 8 | Source ID | `source_id` | `u16` | |
| 10 | Funding Interval Hours | `funding_interval_hours` | `u8` | whole hours |
| 11 | Reserved | | `u8` | written 0 |
| 12 | Source Timestamp | `fetched_ts_ns` | `u64` | |
| 20 | Mark Price | `mark_price_raw` | `i64` | instrument Price Exponent |
| 28 | Oracle Price | `oracle_price_raw` | `i64` | instrument Price Exponent |
| 36 | Mid Price | `mid_price_raw` | `i64` | instrument Price Exponent |
| 44 | Prev Day Price | `prev_day_price_raw` | `i64` | instrument Price Exponent |
| 52 | Impact Bid Price | `impact_bid_price_raw` | `i64` | instrument Price Exponent |
| 60 | Impact Ask Price | `impact_ask_price_raw` | `i64` | instrument Price Exponent |
| 68 | Open Interest | `open_interest_raw` | `u64` | instrument Qty Exponent |
| 76 | Day Base Volume | `day_base_volume_raw` | `u64` | instrument Qty Exponent |
| 84 | Day Notional Volume | `day_notional_volume_raw` | `u64` | `NOTIONAL_EXPONENT` |
| 92 | Funding | `funding_raw` | `i64` | `RATE_EXPONENT` |
| 100 | Predicted Funding | `predicted_funding_raw` | `i64` | `RATE_EXPONENT` |
| 108 | Premium | `premium_raw` | `i64` | `RATE_EXPONENT` |
| 116 | Next Funding Time | `next_funding_time_ns` | `u64` | |

- **`encode_into`** writes every field and 0 to byte 11.
- **`decode`** refuses framing only, through `check_header` as `dz-edge-mbo/src/lib.rs:57-75` has it, and ignores byte 11.
- **No `defect`.** The spec constrains no field and no combination; `validate` keeps its default (`dz-edge-core/src/message.rs:33-35`).

**The marker for a missing value.** "Fields whose upstream value is momentarily unavailable encode as `0`" (`spec.md:133`), one marker for every field. The codec names it once:

```rust
impl PerpStats {
    /// The wire's marker for a value the venue did not state: `0`, for every
    /// field (`perp-stats/spec.md:133`).
    pub const UNAVAILABLE: u64 = 0;

    /// This instrument's message with every value unavailable: only the
    /// identity and the fetch time are stated.
    pub const fn unavailable(instrument_id: u32, source_id: u16, fetched_ts_ns: u64) -> Self;
}
```

Fields stay wire-shaped, as `dz-edge-mbo` keeps `trade_id: u64`; turning the boundary's `Option` into the marker is the lowering's job. **The marker is also a value**: a rate or a day's volume can be exactly zero, and the wire cannot tell (open question 13).

**Into datagrams.** 1,208 bytes of messages (`dz-edge-core/src/constants.rs:20-33`) hold 9 `PerpStats`, with 92 bytes left: the nine per datagram `spec.md:184` states.

#### Decision 3: `0x30`

The builder refuses `OrderNew` in a perp-stats datagram, and `PerpStats` in an order-intent one, by `FEED_MAGIC` ("How the parts fit together"). #270 states it and pins both directions with order-intent's real `OrderNew`. Any walk that decodes `0x30` matches the magic first, a rule for Follow-up 3, since nothing decodes it today.

#### Golden vectors

`testdata/golden/`, each with a `manifest.json` entry carrying `feed: "perp-stats"` and `spec_revision` naming edge-feed-spec `79b2ed8`, perp-stats `3.1.0`.

| File | Values |
|---|---|
| `perp-stats-v3.bin` | `instrument_id` 1, `source_id` 2, `funding_interval_hours` 1, `fetched_ts_ns` 1700000000000000013, `mark_price_raw` 10000250, `oracle_price_raw` 10000100, `mid_price_raw` 10000000, `prev_day_price_raw` 9800000, `impact_bid_price_raw` 9999000, `impact_ask_price_raw` 10001000, `open_interest_raw` 1234567, `day_base_volume_raw` 7654321, `day_notional_volume_raw` 98765432101, `funding_raw` 12500000, `predicted_funding_raw` -6250000, `premium_raw` -310000000, `next_funding_time_ns` 1700003600000000000 |
| `perp-stats-unavailable-v3.bin` | `instrument_id` 1, `source_id` 2, `fetched_ts_ns` 1700000000000000014, every other field 0 |

**Transcribed, not captured**: an `#[ignore]`d generator writes each field at the table's offset with its own little-endian writer and never calls `encode_into`. **The values join the corpus.** `instrument_id` and `source_id` are `trade-v3.bin`'s; `mark_price_raw` is `liquidation-v3.bin`'s mark; `mid_price_raw` is `quote-v3.bin`'s mid, (9,999,500 + 10,000,500) / 2. At the lowering's golden exponents, price `-4` and quantity `-2` (`dz-publisher-lowering/tests/golden.rs:36-41`), they read as a venue would state them: mark `1000.025`, open interest `12345.67`, notional `987654321.01`, funding `0.0000125`, predicted funding `-0.00000625`, premium `-0.00031`. Two rates are negative, so a sign error cannot hide, and every value fits an `i64`, which the Go manifest reader requires (`go/internal/golden/golden.go:123`).

**No Go reader.** `go/marketbyprice-parser/golden_test.go` names both files in `goldenVectorsReadElsewhere` (`:656-663`), or `TestGoldenManifestHasNoVectorNobodyReads` fails (`:669-692`) (Follow-up 1).

**The layout test** follows `dz-edge-mbo/tests/wire_layout.rs`: asymmetric values into a `0xFF` buffer, each field asserted at its offset, naming the spec's offset; plus the dirty byte 11, the round trip with negative rates, the three framing refusals, the port role and the empty `stamp_channel_id`.

### 3.2 The boundary (#271)

#### Decision 4: one event per instrument, borrowed

In `dz-adapter-core/src/event.rs`, after `Intent`:

```rust
/// One perpetual's statistics, from one poll of the venue: what it reports,
/// and nothing derived.
PerpStats {
    instrument: InstrumentRef,
    /// Borrowed, so this variant adds a reference to `Event` and not fourteen
    /// fields.
    stats: &'a PerpStats<'a>,
},
```

```rust
/// What one poll says about one perpetual. Every value the venue may lack is
/// an `Option`, and `None` publishes the wire's marker for "unavailable".
///
/// `#[non_exhaustive]`: the wire appends fields within `3.x`, and a field
/// added here must not break every venue that builds one. A venue starts
/// from [`PerpStats::fetched_at`] and sets what it has.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct PerpStats<'a> {
    /// When this poll's data was fetched, in our clock: the payload's
    /// `recv_ts_ns`. The wire's `Source Timestamp`. Never the venue's time.
    pub fetched_ts_ns: u64,
    pub funding_interval_hours: Option<NonZeroU8>,
    pub mark_px: Option<Scalar<'a>>,
    pub oracle_px: Option<Scalar<'a>>,
    pub mid_px: Option<Scalar<'a>>,
    pub prev_day_px: Option<Scalar<'a>>,
    pub impact_bid_px: Option<Scalar<'a>>,
    pub impact_ask_px: Option<Scalar<'a>>,
    pub open_interest: Option<Scalar<'a>>,
    pub day_base_volume: Option<Scalar<'a>>,
    /// In the quote currency.
    pub day_notional_volume: Option<Scalar<'a>>,
    /// Dimensionless, as the venue states it: `0.0000125`, not a percent.
    pub funding: Option<Scalar<'a>>,
    pub predicted_funding: Option<Scalar<'a>>,
    pub premium: Option<Scalar<'a>>,
    pub next_funding_ts_ns: Option<NonZeroU64>,
}

impl<'a> PerpStats<'a> {
    /// Fetched at `fetched_ts_ns`, and nothing else stated yet.
    #[must_use]
    pub const fn fetched_at(fetched_ts_ns: u64) -> Self;
}
```

`PerpStats` is re-exported from `lib.rs`; `NonZeroU8` and `NonZeroU64` are `core`'s, so `dz-adapter-core` still depends on nothing but `thiserror`.

**Which values a venue may lack.** Any value may be "momentarily unavailable" (`spec.md:133`), so every value is an `Option`, and `None` lowers to `0`. `instrument` and `fetched_ts_ns` cannot be absent: no message without one, and the fetch always happened. The two integer values hold a `NonZero`, so `Some(0)` cannot be written; `source_count` makes the case: "`Some(0)` is `None` said in a way that does not survive" (`event.rs:258-266`). A `Scalar` cannot be tested for zero (`dz-adapter-core/src/scalar.rs:10-14`), so a stated zero rate publishes `0`, the wire's limit (open question 13).

Why this shape:

- **One event per instrument, not one per pass.** Routing, `carried()`, the UDS record and the recorder's venue derivation depend on each variant naming an instrument (market-by-order design, Part 2, Decision 3). A pass is many events from one `on_payload`.
- **Borrowed**, for Part 1, Decision 7's reason: twelve `Option<Scalar>` fields inline would make this the largest variant.
- **`instrument` on the variant, not in the struct**, so every consumer reads it as for every other variant.
- **`#[non_exhaustive]` with a constructor**, unlike `RestingOrder`. The wire may append fields in `3.x` without a Schema Version bump (`spec.md:222-225`).
- **No field the wire cannot carry, and nothing derived.** "Pure relay, no computation" (`spec.md:17`).

**A venue states text where it has text.** A rate the venue sends as a decimal string goes in as `Scalar::Text`, so the lowering converts it exactly; parsed to `f64` first, it is already rounded.

#### Decision 5: the fetch time, not the venue's

The wire's `Source Timestamp` is "when this poll's data was fetched" (`spec.md:142`), our clock, and the glossary reserves `source_ts` for the venue's (`.github/skills/code-review/GLOSSARY.md:110-118`). So the boundary and the codec both name it `fetched_ts_ns`, and the manifest entries use the codec's name. The wire label stays `Source Timestamp` at offset 12.

- **The adapter copies `Payload::recv_ts_ns`**, which the driver stamps for a polled body (`dz-ingress-poll/src/poll.rs:470-476`). Every event of one pass carries the same value, so a subscriber and the judge (3.6) can tell passes apart. A replay is exact.
- Rejected: **the runtime stamps it.** The lowering would take an input beside the event (`publisher.rs:2413-2418`, `:2945-2950`), and a golden vector could no longer be lowered from an event alone.
- Rejected: **`source_timestamp_ns` in the codec**, the wire's name, as order-intent's codec keeps it. There the value is the venue's time, which the name means; here it is ours, and the glossary governs identifiers.
- Rejected: **`source_ts_ns`.** The publisher reads that as the venue's time for the venue-to-receive latency (`publisher.rs:2580-2601`), which would read nearly zero.

The venue's own time, where its response states one, is not carried (open question 15).

#### Decision 6: perp-stats never crosses the threaded queue

`carried()` (`dz-adapter-core/src/threaded.rs:351-400`) gains a branch:

```rust
Event::PerpStats { .. } => Err(ParseError::schema(
    "the threaded model carries no perp-stats: a polled feed is read inline",
)),
```

The variant borrows a struct on the adapter's stack, so it could not be an `Event<'static>` anyway. There is nothing to parallelize: one payload a second, one parse. The loop half may still emit it, as it may emit order events.

#### The UDS record kind

`dz-adapter-uds/src/record.rs` gains `KIND_PERP_STATS`, kind 16 ("How the parts fit together"). `VERSION` stays 1.

```text
str     symbol
u64     fetched time
opt u8  funding interval hours     presence tag, then the hours; 0 is malformed
opt     mark price                 presence tag, then a scalar
opt     oracle price
opt     mid price
opt     prev day price
opt     impact bid price
opt     impact ask price
opt     open interest
opt     day base volume
opt     day notional volume
opt     funding
opt     predicted funding
opt     premium
opt u64 next funding time          presence tag, then the time; 0 is malformed
```

The presence tags and scalars are the existing ones (`record.rs:278-320`). A zero behind a presence tag is `Malformed`, since the boundary's `NonZero` cannot hold it. `Record` gains `PerpStats { instrument: InstrumentRef, stats: PerpStats<'a> }`, by value, and `UdsAdapter::on_payload` (`dz-adapter-uds/src/lib.rs:206-240`) emits `Event::PerpStats { instrument, stats: &stats }` from it. `RecordWriter::write` covers the variant.

#### Forwarders and allocation

**No forwarder changes**: perp-stats adds no `EventSink` or `Adapter` method. Every consumer outside `dz-adapter-core` ends in a counting wildcard (`event.rs:24-31`): the publisher counts it unroutable (`publisher.rs:3454-3457`) until #272, the re-lowering counts it not lowerable, and the venue derivation counts it and writes no row.

**A perp-stats payload is a market-data payload under the allocation rule**, even where the same body lists the instruments. The runtime-model rule exempts a catalogue payload because a polled catalogue reaches the adapter only when it changed (`dz-ingress-poll/src/poll.rs:462-467`, runtime-model design `:1550`); with `deliver_unchanged` every poll reaches it, and the exemption would cover the whole feed. So the adapter keeps its listing table and parse buffers across polls. Emitting an event allocates nothing.

### 3.3 The lowering (#271)

#### Decision 7: a free function, two kinds of scaling

`dz-publisher-lowering/src/perp_stats.rs`:

```rust
/// `Event::PerpStats` to `0x30 PerpStats`.
///
/// # Errors
///
/// [`LoweringError::UnknownInstrument`] only. A value that does not convert is
/// not an error of the message: see [`LoweredPerpStats::refused`].
pub fn lower_perp_stats(
    instruments: &InstrumentTable,
    instrument: InstrumentRef,
    stats: &dz_adapter_core::PerpStats<'_>,
) -> Result<LoweredPerpStats, LoweringError>;

pub struct LoweredPerpStats {
    pub message: dz_edge_perp_stats::PerpStats,
    /// Each value the venue stated that the wire cannot carry exactly. Each is
    /// published as unavailable and counted.
    pub refused: FieldRefusals,
}

/// At most one refusal per scaled field, in wire order. A fixed array, so the
/// lowering allocates nothing.
pub struct FieldRefusals([Option<LoweringError>; 12]);

impl FieldRefusals {
    pub fn iter(&self) -> impl Iterator<Item = LoweringError> + '_;
    pub fn is_empty(&self) -> bool;
}
```

A free function, as `lower_batch_boundary` is (`dz-publisher-lowering/src/batch.rs`): no `Per-Instrument Seq`, no snapshot, no state. The parameters are the variant's fields.

| Wire field | From | Conversion | Contract factor | Refusal names |
|---|---|---|---|---|
| Instrument ID, Source ID | `instrument` | `instruments.get(..)?`, `inst.source_id.get()` | | the whole message: `unknown_instrument` |
| Mark, Oracle, Mid, Prev Day, Impact Bid, Impact Ask Price | `*_px` | `price_for(inst, v, field)` | applied | `mark_price` .. `impact_ask_price` |
| Open Interest, Day Base Volume | `open_interest`, `day_base_volume` | `qty_for(inst, v, field)` | applied | `open_interest`, `day_base_volume` |
| Day Notional Volume | `day_notional_volume` | `qty_at(v, NOTIONAL_EXPONENT)` | **not** applied | `day_notional_volume` |
| Funding, Predicted Funding, Premium | the three rates | `price_at(v, RATE_EXPONENT)` | **not** applied | `funding`, `predicted_funding`, `premium` |
| Funding Interval Hours | `funding_interval_hours` | `get()`, or 0 | | never |
| Next Funding Time | `next_funding_ts_ns` | `get()`, or 0 | | never |
| Source Timestamp | `fetched_ts_ns` | as stated | | never |

`price_for`, `qty_for`, `price_at` and `qty_at` are the one conversion, exact or refused (`scale.rs:29-64`, `:154-217`), already public (`lib.rs:83`).

- **The exponent comes from the codec.** `price_at` and `qty_at` take one directly; `price_for` and `qty_for` read the instrument's (`scale.rs:160`, `:189`). No instrument definition can change a fixed one, as `spec.md:58` requires.
- **A rate is signed**, so `price_at` (`scale.rs:29-37`). **The notional is unsigned**, so `qty_at` (`scale.rs:46-64`), which refuses a negative value as `malformed`, as `Contract Value` does (`dz-publisher-refdata/src/definition.rs:93-100`).
- **No contract factor on either.** A rate is dimensionless, and a notional is a quote-currency value, not a size (`definition.rs:93-97`). Open interest and base volume are base units (`spec.md:149-150`) and take the factor, as every quantity does.
- **Overflow** is `overflow`: an `i64` at `10^-12` holds a rate up to about 9.2 million, and a `u64` at `10^-2` a notional above `10^17`.
- **The five existing reasons** (`error.rs:68-78`). `too_precise` on a fixed field does not mean the instrument's exponent is wrong (`error.rs:14-19`). The runtime counts a refusal by reason only: `Refusals::record` (`publisher.rs:864-893`) drops the field, as it does for every feed, and no log names it. The field shows on the wire as `0`, and the lowered message's `refused` names it, which the tests read. A field-level diagnostic is Follow-up 9. `LoweringError::Scale`'s doc (`error.rs:52-56`) and `Refusals::too_precise`'s (`publisher.rs:788`) change to "the field's exponent". Rejected: **a sixth reason.** The family carries exactly five (`publisher.rs:771-773`), `ScaleError` knows no field, and the remedy is a wire-spec answer (open question 14).

#### Decision 8: a field that does not convert is published unavailable, and counted

Each scaled field lowers on its own. One that refuses writes `0`, and its `LoweringError` goes into `refused`. The message is sent, and the runtime counts each refusal through `Refusals::record` (`publisher.rs:802-830`), so two refused fields count two. The reason this differs from order-intent is in "How the parts fit together":

- **A fixed exponent has no operator remedy.** Refused whole, a notional with three decimals would darken every perpetual on every pass.
- **The fields are independent statistics.** A trade with one wrong number is a wrong trade (`dz-publisher-lowering/src/trade.rs:56-77`); a mark price says nothing about open interest.
- **The pass is the recovery.** A late subscriber has a complete view "after one full pass" (`spec.md:190-196`), checked against the manifest's `Instrument Count` (`:193`). A refused message is an instrument missing from every pass.
- **`0` is the wire's own marker.** The scale module refuses to publish a failure as a real-looking zero (`scale.rs:9-16`), because there zero is a price. Here the spec defines it as "unavailable" (`spec.md:133`).

Rejected: **refuse the whole message.** The reasons above. Rejected: **round.** Nothing in this crate rounds (`scale.rs:1-7`), and the spec asks for "lossless transcriptions" (`spec.md:17`). Rejected: **refuse whole at the instrument's exponents, per field at the fixed ones.** Two rules for one message, and a mid between two ticks needs one more digit than the tick. **An unknown instrument still refuses the whole message**: there is no `Instrument ID` to publish under (`error.rs:27-37`).

### 3.4 The runtime (#272)

#### Decision 9: the specification, the ports and the document

**`FeedSpec::PerpStats`** in `dz-venue-composition/src/config.rs:297-311`: `ALL` gains it after `OrderIntent`; `SUPPORTED` names `perp-stats`; `as_str` reads `<PerpStatsFeed as WireFeed>::NAME`; `port_roles` is `[Mktdata, Refdata]`; `has_snapshot_port` is `false` (`config.rs:313-358`). `compose_feeds` (`run.rs:1127-1152`) does not compile until it handles the value. `impl EmittedFeed for PerpStatsFeed` goes beside the others (`dz-publisher-runtime/src/config.rs:889-899`). `tests/feed_specs.rs:72-91`'s settle-type match gets `PerpStats => true`: this feed takes top-of-book's `InstrumentDefinition` (`spec.md:103`).

**Two ports** (`spec.md:30-35`); no snapshot port, since the pass is the recovery (`spec.md:190`). The existing checks refuse the depth keys (`config.rs:1588-1641`).

```toml
[[feed]]
spec               = "perp-stats"
shard              = "perps"
channel_id         = 0
source_id          = 32768
multicast_group    = "233.252.0.20"
mktdata_port       = 7100
refdata_port       = 7101
heartbeat_interval = "1s"
definition_cycle   = "30s"
manifest_cadence   = "1s"

# The polled input. The loader reads it under the key [[source]] until
# issue #42 renames that key.
[[source]]
name    = "stats"
ingress = "poll"
role    = "primary"

[source.upstream]
endpoint          = "https://192.0.2.30/info"
poll_interval     = "1s"
deliver_unchanged = true
```

**`Channel ID`** is the block's; the runtime-model design's three rules apply unchanged. **The session lifecycle** is every feed's: `Reset Count` from `EraStore::begin_era::<PerpStatsFeed>`, definitions at `definition_cycle` and the manifest at `manifest_cadence` (`tick_pipeline`, `publisher.rs:2774-2800`), heartbeats when mktdata is idle (`spec.md:207-208`), and `EndOfSession` on mktdata at teardown, since this feed carries `0x06`.

#### Decision 10: alone on its shard, perpetuals only

**A shard that names perp-stats names no other feed.** New: `StartupError::PerpStatsNotAlone { shard, other }`, checked in `check_shards_carry_the_same_specifications` beside `TwoDepthFeedsOnOneShard` (`dz-publisher-runtime/src/config.rs:1840-1860`).

- **Admission is per shard.** An instrument admitted to a shard reaches every feed of it (`publisher.rs:186-197`), and `list_on` is total because every shard carries every feed (`config.rs:1825-1834`). Perp-stats carries perpetuals only (`spec.md:163-167`).
- **The published set and `Instrument Count` are the shard's** (`docs/superpowers/specs/2026-10-20-channel-id-shared-by-a-shards-feeds-design.md:17-31`). Perp-stats' count must be perpetuals only (`spec.md:128`, `:165`).
- **The cadence differs**: a poll against a matching engine, which the spec keeps on separate feeds (`spec.md:18`).

With `ShardSpecsDisagree` (`config.rs:1862-1880`), every shard of a perp-stats process carries perp-stats only. **A perp-stats process is its own process**: one inline loop, one polled input per engine, one adapter, and one shard per engine, each with its own `Source ID` and `Channel ID`.

Rejected: **per-feed published sets in the registry**, a redesign of the reference-data owner and of `list_on` for a combination the spec argues against. Rejected: **allowing it and refusing non-perpetuals on the whole shard.** Top-of-book would silently lose every spot instrument.

**Admission is limited to perpetuals.** `dz-publisher-refdata`'s `ShardConfig` (`registry.rs:48-70`) gains `admits: Admits`:

```rust
/// Which asset classes this shard admits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum Admits {
    /// Every class: every feed but perp-stats.
    #[default]
    Any,
    /// One class only: perp-stats admits `AssetClass::PerpetualFuture`.
    Only(AssetClass),
}
```

The runtime sets `Only(PerpetualFuture)` for a perp-stats shard. `Registry::offer` (`registry.rs:1470-1504`) checks it right after it resolves the shard and before it recalls or mints: another class is `Refusal::AssetClassNotCarried`, counted as `Counts::declined_asset_class` in `count_refusal` (`registry.rs:2015-2039`), and printed in the exit report beside `declined_unknown_shard` (`dz-publisher-runtime/src/run.rs:1448-1491`). Before the recall, so a published perpetual re-offered as another class keeps its definition and the restatement is counted (`registry.rs:1534-1539`). An adapter that reads `AdapterContext::feeds` (`dz-venue-composition/src/context.rs:142-144`) offers only perpetuals and never meets the refusal; it counts every offer, so a whole set re-offered each second counts each spot instrument each second.

#### Decision 11: routing, packing, and no arrival

**`ShardFeeds`** gains `perp_stats: Option<FeedPipeline<PerpStatsFeed>>` after `order_intent`. `ShardFeeds::new` takes it, `compose_feeds` gains the branch with `eras.begin_era::<PerpStatsFeed>(..)`, and the per-shard walks read it: `source_id`, `channel_ids`, `dark_transmitter`, `dropped_sinks`, `route_states`, `tick` (`publisher.rs:301-379`), `flush_live`, `flush_expired_live`, `settle_live` (`:2425-2510`), and `shut_down` (`:1924-1980`).

**Packed live.** `packs_live` (`pipeline.rs:421`) becomes true for `PerpStatsFeed`: nine messages a datagram instead of one. `send_perp_stats` is `live_mktdata` (`pipeline.rs:1247-1260`), flushing on the MTU, drain, the tick and `MAX_LIVE_HOLD` (`publisher.rs:148`).

**The event branch**, after the intent branch of `EventSink::event` (`publisher.rs:3013-3457`):

1. Resolve the shard. If it carries no perp-stats feed, count unroutable and return.
2. `lower_perp_stats`. On `Err`, `Refusals::record` and return.
3. Send `message` on the shard's perp-stats pipeline, labelled `EgressMessageType::PerpStats`.
4. `Refusals::record` each of `refused`.
5. `settle_live(shard)`.

The routing table at `publisher.rs:20-42` gains the row: `PerpStats` on the perp-stats feed's mktdata only.

**No latency arrival.** The branch never calls `arrival` (`publisher.rs:2413-2418`), and `event_kind` (`:2625-2639`) names the variant with a comment saying so. `venue_to_recv` needs the venue's time (Decision 5), and filed under `book_update` a one-second pass would move a histogram an operator reads for book latency. Rejected: **a new `event_kind` value**, a change to a normative label set. The channel's last-published gauge still shows a dead feed.

#### Decision 12: the cadence, and nothing paced

"On each poll, the publisher emits a full pass: one `PerpStats` message per active perpetual" (`spec.md:182-186`), departing from the definition cycle's rule against bursts on purpose (`spec.md:186`). **The adapter emits the whole pass per poll**: one poll is one payload (`dz-ingress-poll/src/poll.rs:470-476`), and its `on_payload` emits one event per perpetual the runtime admitted: the response's values where it states the perpetual, and `PerpStats::fetched_at` alone, every value unavailable, where it omits one (open question 19). Each pass then holds the whole published set, as `PS.FULL_PASS` requires, and no subscriber keeps an earlier pass's values for a perpetual this one did not state. The adapter knows the set, since `list` answered it with each admitted instrument (`dz-adapter-core/src/sink.rs:423`). The runtime keeps no state about a pass. **The runtime paces nothing**: the egress sends each datagram when the next message does not fit (`dz-publisher-egress/src/egress.rs:286-320`), and the last partial one at drain.

| Perpetuals in the pass | Datagrams | Bytes on the wire |
|---|---|---|
| 1 | 1 | 148 |
| 9 | 1 | 1,140 |
| 10 | 2 | 1,288 |
| 230 | 26: 25 of 9 and one of 5 | 29,144 |
| 2,000 | 223 | 253,352 |

The 230 row is `spec.md:184`'s reference, about 0.23 Mbit/s. A pass is not atomic on the wire: the feed carries no `BatchBoundary` (`spec.md:72-78`). A lost datagram loses at most nine instruments for one pass, and the next replaces them.

Rejected: **pacing with `SnapshotPacer`.** The spec asks for the pass "promptly per poll" (`spec.md:186`); at the reference size it is 26 datagrams a second, against 800 a second on a paced snapshot port (Follow-up 6). Rejected: **the runtime checking that a pass is complete.** It needs a pass the wire does not carry; the judge checks it in CI.

#### Decision 13: every poll is a payload

`PollInput::recv` answers a body identical to the last one, and a `304`, with `Received::Liveness` (`dz-ingress-poll/src/poll.rs:429-467`). Right for a catalogue; wrong here, since the pass is the recovery and a subscriber joining during a quiet poll would wait for one that changed. `PollConfig` (`dz-ingress-poll/src/config.rs:263-273`) gains `deliver_unchanged: bool`, default `false`. With `true`, the transport offers no validator, so no `304` comes back, and every successful body is a payload. `false` is today's behavior, byte for byte.

Rejected: **the adapter re-emits its last pass from `on_tick`.** That is a timer of its own, the second cadence `dz-ingress-poll` exists to remove (`dz-ingress-poll/src/lib.rs:10-29`).

**A request with a body.** `dz-ingress-poll` sends a `GET` with an empty body (`dz-ingress-poll/src/client.rs:459`, `:470-474`). The motivating upstream takes its request in a `POST` body, so **its deployment also depends on the runtime-model plan's follow-up B**. #272's tests and its loopback example do not: they feed the adapter directly or through a scripted `PollClient`.

**The slower request.** A second, slower poll's funding values are merged into every message until the next (`spec.md:173-180`). Here it is a second polled input at its own `poll_interval`, reaching the same adapter, told apart by `Payload::connection`. The adapter holds the latest values, states them on every pass, and clears them in `on_disconnected`. Its role is `upstream-partition`, so a fatal error on it ends the process (`dz-venue-composition/src/config.rs:75-109`); otherwise three fields would go absent with nothing to say so. A deployment whose rate limit the fast request spends runs without it (open question 17).

### 3.5 Metrics (#272)

**`EgressMessageType::PerpStats`**, token `perp_stats`, mktdata, lands before the send path; `ALL` goes from 24 to 25, and `port_roles_match_the_codec` checks it against `dz_edge_perp_stats::PerpStats::PORT_ROLES`. **The feed label** is `perp-stats`, with no code change (`dz-publisher-metrics/src/lib.rs:116-123`). **Buckets**: `PERP_STATS_PER_DATAGRAM`, derived from the codec size (`buckets.rs:44-49`), is 9; its bounds, 8 and 9, are already in the ladder from #268, and the sort-and-dedup absorbs them. **Refusals**: no new family and no new reason; the asset-class refusal is a count and an exit-report line, as the other admission refusals are, because the normative set is closed (`publisher.rs:761-762`).

### 3.6 Correctness (#272)

`dz-conformance` has no perp-stats checker (edge-feed-spec #60) and no `core.Feed` for it (`tools/conformance/core/registry.go:18`). **A local judge**, test code in `dz-recorder-e2e/tests/perp_stats_feed.rs` in the shape of `order_feed.rs` (`:1-27`), composes the runtime over the harness's recording sinks, records both port roles, and decodes the archive with `Datagram::decode(.., MAGIC_PERP_STATS)` and `dz-edge-perp-stats`:

| Rule | Checks | Spec |
|---|---|---|
| `PS.FRAMING` | Every datagram has magic `0x4450` and Schema Version 3; each port's `Sequence Number` is dense from 0; one `Reset Count` per run | `spec.md:26`, `:204`, `:218` |
| `PS.MEMBERSHIP` | Mktdata holds only `0x01`, `0x06`, `0x30`; refdata only `0x02`, `0x07`; each at its table size | `spec.md:32-35`, `:72-78` |
| `PS.SCOPE` | Every definition has `Asset Class` 5; every `PerpStats` names an instrument defined on refdata, with the same `Source ID` | `spec.md:103`, `:165` |
| `PS.FULL_PASS` | Grouped by `Source Timestamp`, each pass holds each instrument of the published set once, and as many messages as the latest `Instrument Count` | `spec.md:128`, `:182-196` |
| `PS.CADENCE` | Consecutive passes are one poll interval apart, and each pass's datagrams leave before the next pass's first | `spec.md:184` |
| `PS.RELAY` | Each field equals what the test adapter stated, lowered at the instrument's exponents or the fixed ones; a `None` is `0`; byte 11 is `0` | `spec.md:17`, `:55-58`, `:133` |

`PS.FULL_PASS` rests on Decision 5. `PS.RELAY` is the one rule a checker without the venue's input cannot run (the spec's principle 7). **Planted violations**: one `PerpStats` removed from one pass must fail `PS.FULL_PASS`, naming the instrument and the pass; a whole datagram removed and its successors renumbered down keeps `PS.FRAMING` clean and still fails `PS.FULL_PASS`. The recorder crates stay total: the wire walk counts every perp-stats message `foreign_magic` or `unknown_type`, by the magic asked for, the re-lowering counts the event `events_not_lowerable`, and the judge asserts those counts. Rejected: **a judge crate**, a second checker to drift from edge-feed-spec's.

### Docs to update

- `rust/codec/README.md`: the crate table gains `dz-edge-perp-stats`; "Type ID space is per feed" (`:27`) names `0x30` as one Type ID with two meanings, told apart by the magic.
- `rust/codec/dz-edge-perp-stats/README.md`, new: the message table, the fixed exponents, the marker, `0x30`, and regenerating the vectors.
- `README.md:41-46` and `RELEASING.md:60`: the crate lists. `testdata/golden/README.md`: provenance for the two files, read by no Go parser. `go/marketbyprice-parser/golden_test.go:648-655`: the count.
- `dz-adapter-core/src/event.rs`: the variant, `PerpStats`, and the table of what a venue may lack. `lib.rs`: the re-export. `threaded.rs:331-350`: `carried`'s doc names perp-stats.
- `dz-adapter-uds/src/record.rs`: kind 16, and that `Record::PerpStats` holds the struct by value.
- `dz-publisher-lowering/src/lib.rs:50-55`: the scope note names `0x30` and the fixed exponents. `error.rs:52-56`: "at the field's exponent".
- `dz-publisher-refdata/src/definition.rs:116-122`: `FeedSpec` is closed over five feeds, not two. `refusal.rs`: `AssetClassNotCarried`.
- `dz-publisher-runtime/src/publisher.rs:20-42` (the routing table) and `:787-788` (`Refusals::too_precise`). `pipeline.rs:32-46`: perp-stats packs live. `error.rs:126-131`: the note that `dz-edge-mbo` and `dz-edge-perp-stats` are missing from the workspace is wrong for both.
- `dz-ingress-poll/src/lib.rs` and `config.rs`: `deliver_unchanged`, and why a state response is not a catalogue.
- `dz-venue-composition/src/config.rs:297-311`: the `FeedSpec` doc.
- `rust/publisher/README.md`: perp-stats alone on its shard, perpetuals only, packed, paced by nothing.
- `rust/publisher/dz-publisher-metrics/README.md`: `perp-stats` as a `feed` value (`:34`), `perp_stats` as a `message_type` (`:70`), and no latency arrival.
- `BRINGING-UP-A-FEED.md`: "1. Implement the adapter": one event per admitted perpetual per poll, every value unavailable where the response omits it, `fetched_ts_ns` from the payload, text for rates, the slow request's values held and cleared on disconnect, a market-data payload under the allocation rule (#271). "5. Configuration" (`:559`): the block and `deliver_unchanged`, and that the motivating upstream needs a `POST` body. "A new feed type" (`:31-64`): it ships without a Go parser, an exception to step 6. "Checklists" (`:1436`): its own process, perpetuals only, every poll a pass, the slow request's role, a price exponent fine enough for a mid between two ticks (#272).

### Breaks

The rows for #270 to #272 in the consolidated table. `Event` does not grow. `FeedSpec`, `EgressMessageType`, `StartupError`, `Refusal`, `Counts`, `ShardConfig` and `PollConfig` break at compile outside the workspace; `ShardFeeds::new` takes a fourth argument. No document valid before changes meaning: `perp-stats` and `deliver_unchanged` were refused.

## Breaks

Every break in one table. All fit one minor release; each is named in its tag message. The workspace is pre-1.0 at 0.10.0 (`rust/Cargo.toml:42`). No existing golden vector changes.

| Who | Break | Kind | PR |
|---|---|---|---|
| `dz-edge-core` | `EncodeError::AnotherFeedsPayload` breaks an exhaustive `match`; `AppMessage::FEED_MAGIC` is defaulted | compile, outside the workspace | #266 |
| `dz-edge-order-intent` | new crate | additive | #266 |
| `dz-publisher-egress` | maps `AnotherFeedsPayload` to `not_carried_by_feed` | none | #266 |
| `Event` | gains `Intent`, reaching a consumer's `_` branch; does not grow | behavior | #267 |
| `dz-adapter-core` | the intent types, additive; `carried()` refuses one more variant | additive; behavior | #267 |
| `dz_adapter_uds::Record` and UDS records | `Record::Intent`; kinds 11 to 15, which an old reader skips | additive | #267 |
| `dz-publisher-lowering` | `lower_intent`, `IntentMessage` | additive | #267 |
| `dz-publisher-refdata` | a symbol whose derived ID is `u32::MAX` is declined as `IdUnavailable` | behavior | #267 |
| `FeedSpec` | `OrderIntent` on a closed enum | compile, outside the workspace | #268 |
| `ShardFeeds::new` | takes `Option<FeedPipeline<OrderIntent>>` | signature | #268 |
| `StartupError` | `OrderIntentChannelNotZero`, `OrderIntentOnTwoShards` | compile, outside the workspace | #268 |
| `EgressMessageType` | five variants | compile, outside the workspace | #268 |
| Operators | five `message_type` values pre-created at 0 on mktdata; four new bounds on `dz_publisher_egress_messages_per_datagram` | exposition | #268 |
| `FeedPipeline::send_end_of_session` | sends nothing on a feed that does not carry `0x06` | behavior; no feed in the workspace changes | #268 |
| `DecodedSink` | `push_intent`, not defaulted: a sink outside the workspace adds it | compile | #269 |
| `ThreadedAdapter` | `on_decoded_intent`, defaulted | none | #269 |
| `dz-adapter-core` | `DecodedIntent` and `carried_intent`; `carried` refuses `Event::Intent` with new text | additive; behavior | #269 |
| The threaded queue | an element grows from 192 to at least 264 bytes, about 17 MB at full depth | memory | #269 |
| `dz-edge-perp-stats` | new crate | additive | #270 |
| `Event` | gains `PerpStats`; does not grow | behavior | #271 |
| `dz-adapter-core` | `PerpStats`; `carried()` refuses one more variant | additive; behavior | #271 |
| `dz_adapter_uds::Record` and UDS records | `Record::PerpStats`; kind 16 | additive | #271 |
| `dz-publisher-lowering` | `lower_perp_stats`, `LoweredPerpStats`, `FieldRefusals` | additive | #271 |
| `FeedSpec` | `PerpStats` | compile, outside the workspace | #272 |
| `EgressMessageType` | `PerpStats` | compile, outside the workspace | #272 |
| `StartupError` | `PerpStatsNotAlone` | compile, outside the workspace | #272 |
| `Refusal`, `Counts` | `AssetClassNotCarried`; `declined_asset_class` | compile, outside the workspace | #272 |
| `ShardConfig` | gains `admits`; a struct literal outside the workspace adds it | compile, outside the workspace | #272 |
| `ShardFeeds::new` | takes the perp-stats slot | signature | #272 |
| `PollConfig` | gains `deliver_unchanged`, defaulted in documents | compile, outside the workspace | #272 |
| Operators | `perp_stats` pre-created at 0 on mktdata; no new bound | exposition | #272 |
| Document authors | none: every document valid on `main` keeps its meaning | | |

## Follow-ups

Listed here, not opened by this design.

1. **Go parsers for order-intent and perp-stats**, the second readers of all ten vectors and the subscriber `BRINGING-UP-A-FEED.md`'s checklist requires ("a Go parser exists", "asserted by both languages", `:1456-1462`).
2. **The upstream checkers**: `dz-conformance` for order-intent (edge-feed-spec #59) and perp-stats (#60). Then `intent_feed.rs` gains a `conformance` branch, CI runs the perp-stats checker, and `perp_stats_feed.rs` keeps only `PS.RELAY`.
3. **The recorder decodes and re-lowers both feeds.** The wire walk matches on the magic and the Type ID together before it decodes `0x30` (`dz-recorder-relower/src/wire.rs:394-482`).
4. **A runtime claim table for intents**, once a second venue publishes order-intent (Part 2, Decision 9).
5. **An `intent` value for `event_kind`**, proposed to the playbook (Part 2, Decision 15).
6. **Pacing a large perp-stats pass**, if a venue's pass reaches hundreds of datagrams: a pacer over the poll interval, the shape of `SnapshotPacer`.
7. **A pass-duration measure**: from the poll's receipt to its pass's last datagram. No family today, and no `event_kind` value fits.
8. **A count of what an order-intent adapter withholds** before it emits: malformed, unmappable and oversized actions (`order-intent/spec.md:9`, `:212`). Today only lowering refusals and lost claims are counted.
9. **A field-level refusal diagnostic**, a bounded log line or a `field` label, so an operator can tell a perp-stats refusal at a fixed exponent from one at the instrument's. Today `Refusals::record` counts by reason only (`dz-publisher-runtime/src/publisher.rs:864-893`).
