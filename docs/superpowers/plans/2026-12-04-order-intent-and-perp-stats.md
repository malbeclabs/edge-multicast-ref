# Order-intent and perp-stats across the codec, the boundary, the lowering and the runtime: plan

Breaks [the design](../specs/2026-12-04-order-intent-and-perp-stats-design.md) into ordered tasks.

## The stack

Seven pull requests on top of the design's own, each based on the one before it. Order-intent is built next; perp-stats is built later, on top.

| Order | Issue | Branch base | Part of the design | Needs from the pull requests below |
|---|---|---|---|---|
| 0 | #251 this design | `gm/mbo-conformance`, #265's branch, the top of the market-by-order stack; `main` once that stack merges | all | nothing |
| 1 | #266 the order-intent codec | #251 | Part 1, Decisions 1 to 6; the builder row of "`0x30` on two feeds" | nothing in code |
| 2 | #267 intent events, their lowering and their record kinds | #266 | Part 1, Decisions 7 to 11, "What consumers do with an intent before #268"; the recorder row of "`0x30` on two feeds" | #266's messages, value sets, `NO_INSTRUMENT` and vectors; #283's empty-symbol rule for UDS records |
| 3 | #268 order-intent as a runtime feed | #267 | Part 2, 2.1, 2.2, 2.5 and 2.6 (Decisions 1 to 8, 15, 16) | #267's event and `lower_intent` with its reason; #266's types, for the labels and buckets |
| 4 | #269 the threaded model carries order intents | #268 | Part 2, 2.3 and 2.4 (Decisions 9 to 14) | #267's `Intent`; #268's composed feed, for its tests |
| 5 | #270 the perp-stats codec | #269 | Part 3, 3.1 | #266's `FEED_MAGIC` and `OrderNew` |
| 6 | #271 the perp-stats event and its lowering | #270 | Part 3, 3.2 and 3.3 | #270's message and exponents; #267's `Event` size pin and record kinds 11 to 15 |
| 7 | #272 perp-stats as a runtime feed | #271 | Part 3, 3.4 to 3.6 | #271's lowering; #268's `ShardFeeds` shape, labels and bucket 9 |

#267 returns a refusal's reason, and #268 counts it. Each feed's labels land inside its runtime pull request, before its send path, because `ChannelEgress::push` takes one for every message. #272's motivating deployment also needs the runtime-model plan's follow-up B (a `POST` body); its tests do not.

## Global constraints

- **"How the parts fit together" in the design overrides any part.** In particular: `FEED_MAGIC` refuses another feed's payload under `0x30`; `Event::Intent(&Intent)` and `Event::PerpStats { instrument, stats: &PerpStats }` are borrowed and `Event` stays 152 bytes; order-intent refuses an inexact conversion by reason and perp-stats publishes the field unavailable and counts it; order-intent may share a shard on `Channel ID` 0, on one shard per document, and perp-stats names no other feed; an account-wide intent is sent once, on the one order-intent shard, with that shard's `Source ID`; a restart is a new era; the adapter dedupes intents; UDS kinds 11 to 16, with an empty symbol where a record names no instrument.
- **Vocabulary:** `.github/skills/code-review/GLOSSARY.md` governs identifiers, comments, test names, error messages and commit messages. "Source" is never bare. "Datagram", never "frame". A `match` branch is a "branch". The dead-man switch is set and cleared.
- **Every new test fails under a mutation of the code it covers.** Each task names its central test and that test's mutation. The mutation for each further test is found and run during the task, and listed in the pull request.
- **A document and an adapter valid on `main` keep their meaning.** Every existing test stays green without changing what it asserts, except where a task names the change: the `ShardFeeds::new` call shape, the `EgressMessageType::ALL` count, pre-created series, and struct literals gaining a defaulted field.
- **No wire change to an existing message.** The goldens in `rust/codec/*/tests/golden.rs` and `rust/publisher/dz-publisher-lowering/tests/golden.rs` do not change.
- **No test sleeps.** Time is a `ManualClock`, a stated `now_ns`, or a paused tokio clock.
- **Public repository.** Addresses in code and tests are RFC 5737 or MCAST-TEST-NET. `scripts/check-public-repo-rules.sh`, `cargo +stable clippy --all-targets` and `cargo test` pass at every commit, and `go test ./...` in each Go module a pull request touches.

## Pull request 1: the order-intent codec, `dz-edge-order-intent` (#266)

**Base:** #251. **Design:** Part 1, Decisions 1 to 6, and the builder row of "`0x30` on two feeds".

### Constraints for this pull request

- **New identifiers:** `dz-edge-order-intent`, `OrderIntent`, `MAGIC_ORDER_INTENT`, `NO_INSTRUMENT`, `OrderNew`, `OrderCancel`, `OrderCancelByClientId`, `OrderModify`, `ScheduleCancel`, `ScheduleCancel::CLEAR`, `Side`, `OrderType`, `TimeInForce`, `Grouping`, `EventFlags`, `TriggerRole` and `ModifyTarget` (the codec's reader types), `AppMessage::FEED_MAGIC`, `EncodeError::AnotherFeedsPayload`.
- **Two codec types share a name with `dz-edge-mbo`'s**: `OrderCancel` and `Side`. Code that uses both names one by its crate path.
- **No API break outside the codec.** `dz-publisher-egress` changes one `match` branch; every other crate compiles with no edit.
- **No metric change.** The labels are #268's.
- **Order.** Task 1 before task 4, whose central test needs `FEED_MAGIC`. Task 3 before task 5.

---

### 1. A message may name the one feed it belongs to

- [x] `rust/codec/dz-edge-core/src/message.rs`: `const FEED_MAGIC: Option<u16> = None;` on `AppMessage`, documented as in Part 1, Decision 5.
- [x] `src/encode_error.rs`: `AnotherFeedsPayload { feed: &'static str, type_id: u8, owner: u16 }`.
- [x] `src/datagram.rs`: in `push`, after the `SIZES` check (`:262-271`) and before `validate` (`:274`), refuse a message whose `FEED_MAGIC` is `Some` and not `F::MAGIC`.
- [x] `rust/publisher/dz-publisher-egress/src/error.rs:215-216`: `AnotherFeedsPayload { .. }` maps to `EgressErrorReason::NotCarriedByFeed`.

**Test** (`rust/codec/dz-edge-core/tests/datagram.rs`, `another_feeds_payload_under_a_shared_type_id_is_refused`): a test feed with magic `0xAAAA` carrying `0x7E` at 8 bytes, and three 8-byte test messages at `0x7E`: one with `FEED_MAGIC = Some(0xBBBB)`, one with `Some(0xAAAA)`, one with `None`. The first returns `AnotherFeedsPayload { type_id: 0x7E, owner: 0xBBBB, .. }` and leaves the builder empty; the other two push.

**Mutation:** skip the `FEED_MAGIC` comparison in `push`. The first message pushes.

Further tests:
- `another_feeds_payload_counts_as_not_carried_by_feed`, a unit test in `dz-publisher-egress/src/error.rs`. Mutation: map it to `MalformedMessage`.
- Every existing `rust/codec/*/tests/datagram.rs` and `golden.rs` passes unchanged.

---

### 2. The crate, its feed and its value sets

- [x] `rust/codec/dz-edge-order-intent/Cargo.toml` (dependency `dz-edge-core`; dev-dependencies `dz-edge-refdata`, `dz-edge-mbo`, `dz-edge-tob`, `serde_json`), added to `rust/Cargo.toml` members after `codec/dz-edge-mbo` (`:7`).
- [x] `src/lib.rs`: `#![forbid(unsafe_code)]`, the crate doc, `MAGIC_ORDER_INTENT`, `NO_INSTRUMENT`, `OrderIntent` with `CARRIES` and `SIZES` (Part 1, Decision 1), and the private helpers after `rust/codec/dz-edge-mbo/src/lib.rs:57-117`, with `bytes_at::<N>`.
- [x] `src/vocabulary.rs`: `Side`, `OrderType` (with `is_trigger`), `TimeInForce` and `Grouping`, each with `ALL`, `assigned`, `get`, `is_assigned`, `or_unknown` and a crate-private `from_wire`; `EventFlags` with `NONE`, the eight named bits, `ALL`, `BitOr`, `contains`, `get` and `from_wire` (Part 1, Decision 3).

**Test** (`rust/codec/dz-edge-order-intent/tests/wire_layout.rs`, `the_feeds_tables_are_the_specifications`): `MAGIC_ORDER_INTENT == 0x494F`, `NAME == "order-intent"`, `NO_INSTRUMENT == 0xFFFF_FFFF`, and `CARRIES` and `SIZES` equal lists transcribed by hand from `order-intent/spec.md:118-131`. The keys of `SIZES` equal `CARRIES`.

**Mutation:** add `0x06` to `CARRIES`.

Further tests, in `tests/vocabulary.rs`:
- `every_vocabulary_assigns_exactly_its_table`: `assigned(byte)` is `Some` exactly for the table's values, and `ALL` lists each once. Mutation: `Grouping::assigned` accepts 3.
- `an_unrecognized_byte_reads_as_the_fields_unknown_member`: side byte 7 gives `Side::UNKNOWN`, byte 2; order type 9 gives `OrderType::UNKNOWN`, byte 0. Mutation: `Side::or_unknown` returns `Self(0)`.
- `side_shares_market_by_orders_values_where_they_overlap`. Mutation: `Side::ASK = Self(2)`.
- `the_eight_event_flags_are_the_eight_bits`: each one bit, disjoint, union `0xFF`. Mutation: `FALLBACK_ACTION_TAG = Self(1 << 4)`.
- `only_the_two_trigger_types_are_triggers`. Mutation: true for `UNKNOWN`.

---

### 3. The five messages

- [x] `src/order_new.rs`, `order_cancel.rs`, `order_cancel_by_client_id.rs`, `order_modify.rs`, `schedule_cancel.rs`: fields, offsets and roles from Part 1, Decision 2; `FEED_MAGIC = Some(MAGIC_ORDER_INTENT)`; `encode_into` zeroing the reserved byte; `decode` refusing framing only; `defect` with every row of Decision 4; `validate` refusing what `defect` names; the reader accessors; `ScheduleCancel::CLEAR`.
- [x] Doc comments state each field's absent value, or that it has none (Part 1, "Absent values on the wire").

**Test** (`tests/wire_layout.rs`, `an_order_modify_puts_every_field_where_the_spec_says`): an `OrderModify` with distinct values in every field, including the three byte arrays, encoded into a `0xFF` buffer. Assert 0 Type `0x33`, 1 Length 148, 2 to 3 `Flags` 0, then each field at its offset and width from `order-intent/spec.md:326-349`: 4 `Instrument ID`, 8 `Source ID`, 10 `Side`, 11 `Order Type`, 12 `TIF`, 13 `Event Flags`, 14 `Batch Index`, 16 `Batch Count`, 18 `Grouping`, 19 reserved 0, 20 `Action Tag`, 28 `Nonce`, 36 `Source Timestamp`, 44 `Target Order ID`, 52 `Target Client Order ID`, 68 `Price`, 76 `Trigger Price`, 84 `Quantity`, 92 `New Client Order ID`, 108 `Signer`, 128 `Vault`.

**Mutation:** write `price_raw` at 76 and `trigger_price_raw` at 68. A round trip still passes; this test fails.

Further tests:
- `an_order_new_puts_every_field_where_the_spec_says`, and likewise for `OrderCancel`, `OrderCancelByClientId` and `ScheduleCancel`.
- `the_reserved_byte_is_written_as_zero_over_a_dirty_buffer`: `OrderNew` and `OrderModify` byte 19, the three cancel types byte 11. Mutation: drop `dst[19] = 0` from `OrderNew`.
- `a_non_zero_reserved_byte_decodes_to_the_same_message`. Mutation: refuse a non-zero byte 11 in `OrderCancel::decode`.
- `each_message_round_trips_through_its_own_bytes`, with a negative price, and the three framing refusals for each.
- `every_unused_field_rule_is_a_defect_the_push_refuses`: one case per row of Decision 4's table, each decoded from bytes, named by `defect()`, and refused by `DatagramBuilder::<OrderIntent>::push` with `MalformedMessage`. Mutation: `OrderNew::defect` skips the bit-7 check.
- `an_account_wide_message_states_no_instrument_and_one_entry`: a `ScheduleCancel` with `instrument_id` 1, or `Batch Count` 2, is a defect; an `OrderCancel` with `NO_INSTRUMENT` is a defect. Mutation: drop the instrument check from `ScheduleCancel::defect`.
- `the_accessors_read_as_a_receiver_must`: `signer()` is `None` with bit 3 set whatever the bytes; `client_order_id()` is `None` with bit 7 clear; `target()` follows bit 6; `trigger_price_raw()` is `None` for a limit order; `trigger_role()` is `Unspecified` with bits 1 and 2 both set; `fires_at_ms()` is `None` at 0. Mutation: `trigger_role` returns `TakeProfit` when both bits are set.
- `the_messages_carry_the_port_roles_the_spec_gives_them`, `no_message_stamps_a_channel_id_over_its_own_body`, and `every_message_names_this_feed`. Mutation for the last: `OrderCancel::FEED_MAGIC = None`.

---

### 4. Datagrams of this feed

- [x] `tests/datagram.rs`, after `rust/codec/dz-edge-mbo/tests/datagram.rs`.

**Test** (`an_order_new_is_refused_by_another_feed_that_carries_0x30`): a test feed with magic `0x4450` carrying `0x30` at 124 bytes, standing in for perp-stats until #270, refuses `OrderNew` with `AnotherFeedsPayload { type_id: 0x30, owner: 0x494F, .. }`. A 124-byte test message at `0x30` with `FEED_MAGIC = Some(0x4450)` is refused by `DatagramBuilder<OrderIntent>`.

**Mutation:** `OrderNew::FEED_MAGIC = None`. The first half pushes.

Further tests:
- `a_mktdata_datagram_walks_back_message_for_message`: an `OrderNew`, an `OrderModify`, an `OrderCancel`, an `OrderCancelByClientId`, a `ScheduleCancel` and a `Heartbeat` walk back in order, each with `Flags` 0.
- `messages_this_feed_does_not_carry_are_refused`: `EndOfSession`, `dz_edge_tob::Trade`, `dz_edge_tob::Quote`, `dz_edge_mbo::OrderCancel` and `StrikeInterval` return `NotCarriedByFeed`. Mutation: add `0x06` to `CARRIES`.
- `an_intent_is_refused_on_refdata_and_snapshot`: `WrongPortRole`. Mutation: give `OrderNew` the refdata role too.
- `another_feeds_magic_refuses_this_feeds_datagram`: `Datagram::decode` with `MAGIC_MBO` returns `MagicMismatch`.

---

### 5. Golden vectors

- [x] `tests/generate_golden.rs`, `#[ignore]`d: writes the eight files of Part 1, Decision 6 field by field from the spec's tables with its own little-endian writer, `Flags` 0. It never calls `encode_into`.
- [x] Canonical values, distinct within each message. Every file: `source_id` 2, `action_tag` 1234605616436508552 (`0x1122334455667788`), `nonce` 1700000000123, `source_timestamp_ns` 1700000000000000021. Where present: `signer` `0x2122232425262728292a2b2c2d2e2f3031323334`, `vault` `0x4142434445464748494a4b4c4d4e4f5051525354`, client order ID `0x6162636465666768696a6b6c6d6e6f70`, new client order ID `0x7172737475767778797a7b7c7d7e7f80`. Absent arrays are zeros.

| File | Values |
|---|---|
| `order-intent-order-new-v3.bin` | `instrument_id` 1, `side` 1 (ask), `order_type` 3 (trigger-limit), `tif` 1 (GTC), `event_flags` 147 (reduce-only, take-profit, vault present, client order ID present), `batch_index` 2, `batch_count` 5, `grouping` 1, `price_raw` 10000500, `trigger_price_raw` 10001000, `qty_raw` 7250, client order ID, signer, vault |
| `order-intent-order-new-absent-v3.bin` | `instrument_id` 1, `side` 0 (bid), `order_type` 1 (limit), `tif` 2 (IOC), `event_flags` 40 (signer unverified, fallback action tag), `batch_index` 0, `batch_count` 1, `grouping` 0, `price_raw` 9999500, `trigger_price_raw` 0, `qty_raw` 1250 |
| `order-intent-order-cancel-v3.bin` | `instrument_id` 1, `event_flags` 16 (vault present), `batch_index` 1, `batch_count` 3, `order_id` 5000000001, signer, vault |
| `order-intent-order-cancel-by-client-id-v3.bin` | `instrument_id` 1, `event_flags` 8 (signer unverified), `batch_index` 0, `batch_count` 2, client order ID |
| `order-intent-order-modify-v3.bin` | `instrument_id` 1, `side` 0, `order_type` 2 (trigger-market), `tif` 2, `event_flags` 213 (reduce-only, stop-loss, vault present, target by client ID, client order ID present), `batch_index` 3, `batch_count` 5, `grouping` 2, `target_order_id` 0, target client order ID, `price_raw` 0, `trigger_price_raw` 9990000, `qty_raw` 3000, new client order ID, signer, vault |
| `order-intent-order-modify-absent-v3.bin` | `instrument_id` 1, `side` 1, `order_type` 1, `tif` 1, `event_flags` 8, `batch_index` 0, `batch_count` 1, `grouping` 0, `target_order_id` 5000000001, `price_raw` 10002000, `trigger_price_raw` 0, `qty_raw` 500 |
| `order-intent-schedule-cancel-v3.bin` | `instrument_id` 4294967295, `event_flags` 16, `batch_index` 0, `batch_count` 1, `trigger_time_ms` 1700000060000, signer, vault |
| `order-intent-schedule-cancel-clear-v3.bin` | `instrument_id` 4294967295, `event_flags` 40, `batch_index` 0, `batch_count` 1, `trigger_time_ms` 0 |

- [x] `testdata/golden/manifest.json`: eight entries with `feed: "order-intent"`, `flags_on_wire` 0, `spec_revision` naming edge-feed-spec `79b2ed8` and order-intent `3.2.0`, and each byte array as `0x` and lowercase hex.
- [x] `tests/golden.rs`, on the shape of `rust/codec/dz-edge-mbo/tests/golden.rs`: the encoder reproduces each file; the decoder reads each back; each length is its size; `Flags` 0; the accessors read the absent files as absent; `manifest_states` both ways.
- [x] `go/marketbyprice-parser/golden_test.go:656-663`: eight `goldenVectorsReadElsewhere` entries, each naming `dz-edge-order-intent`'s `tests/golden.rs` and that no Go parser for this feed exists; the counts at `:648-655`.

**Test** (`tests/golden.rs`, `the_encoder_reproduces_every_golden_vector`): each of the eight messages, built from the canonical values and pushed through `on_the_wire`, equals its file byte for byte.

**Mutation:** task 3's swap of `price_raw` and `trigger_price_raw` in `OrderModify`.

Further tests:
- `the_decoder_and_accessors_read_every_golden_vector`: `order-intent-order-new-absent-v3.bin` gives `signer()`, `vault()`, `client_order_id()` and `trigger_price_raw()` all `None`. Mutation: `signer()` ignores bit 3.
- `the_manifest_states_every_canonical_value`, both ways. Mutation: change `nonce` in one entry.
- `TestGoldenManifestHasNoVectorNobodyReads` (Go). Mutation: drop `order-intent-schedule-cancel-v3.bin` from `goldenVectorsReadElsewhere`.

---

### 6. Docs

- [x] `rust/codec/dz-edge-order-intent/README.md`, new.
- [x] `rust/codec/README.md`, `dz-edge-core/src/message.rs` and `src/feed.rs:35-50`, `README.md:41-46`, `RELEASING.md:60`, `testdata/golden/README.md`, as Part 1's "Docs to update" lists.

## Pull request 2: intent events, their lowering and their record kinds (#267)

**Base:** #266. **Design:** Part 1, Decisions 7 to 11, "What consumers do with an intent before #268", and the recorder row of "`0x30` on two feeds".

### Constraints for this pull request

- **New identifiers:** `Event::Intent`, `Intent`, `IntentKind`, `OrderTerms`, `OrderType`, `TriggerRole`, `TimeInForce`, `Grouping`, `ModifyTarget`, `CancelSchedule`, `ActionTag`, `Signer`, `ActionEntry` in `dz-adapter-core`; `lower_intent`, `IntentMessage` in `dz-publisher-lowering`; `KIND_INTENT_NEW` to `KIND_INTENT_SCHEDULE_CANCEL` (11 to 15) and `Record::Intent` in `dz-adapter-uds`.
- **The boundary's `OrderType`, `TimeInForce`, `Grouping`, `TriggerRole` and `ModifyTarget` share names with the codec's**: two types in two crates, mapped through exhaustive `const fn`s.
- **No compile break for a venue.** `Event` is `#[non_exhaustive]`. The one exhaustive match, `carried()`, is inside `dz-adapter-core` and gains its branch here.
- **No routing.** The publisher counts an intent unroutable through its `_` branch (`publisher.rs:3457`) until #268. No metric, label or `FeedSpec` change.
- **The lowering's refusals are returned, not counted.** #268 counts `LoweringError::reason()` on the existing family; this pull request proves the reason and the field.
- **Kind 15 carries an empty symbol**, the rule #283's review fix (`99d2691`) gave the batch boundary, and its frozen version-1 reader test, `dz-adapter-uds/tests/a_version_one_reader.rs`, is on the base. If #283 has not taken that fix when this lands, task 6 waits for it.
- **No change to record kinds 1 to 10**, and `VERSION` stays 1.
- **Order.** Task 1 before every other. Task 4 before task 5. Task 6 after task 1.

---

### 1. The intent event and its types

- [ ] `rust/adapter/dz-adapter-core/src/event.rs` (or `src/intent.rs`, re-exported): `Event::Intent(&'a Intent<'a>)` after `OrderExecute`, and the types of Part 1, Decision 8, each documented with what a venue may leave unstated and what that publishes. `Intent::instrument`, `Signer::new` and `bytes`, `ActionEntry::SINGLE`, `new`, `index`, `count`.
- [ ] `src/lib.rs:140-143`: the re-exports.
- [ ] `event.rs:7-29`: an intent is an observed submission, not book state, and the one variant that may name no instrument. `sink.rs:150-151`: every event but an account-wide intent names an instrument.

**Test** (`rust/adapter/dz-adapter-core/src/event.rs` tests, `event_does_not_grow`, `#[cfg(target_pointer_width = "64")]`): `size_of::<Event<'_>>()` is 152, its size at the base, with the base commit named beside the constant.

**Mutation:** `Intent(Intent<'a>)` by value. `Event` is 224 bytes.

Further tests:
- `an_account_wide_intent_names_no_instrument`: `Intent::instrument()` is `None` for `ScheduleCancel` and `Some` for the other four. Mutation: return `None` for `Cancel`.
- `an_action_entry_holds_its_index_below_its_count`: `new(3, 3)` and `new(0, 0)` are `None`; `new(2, 3)` is `Some`; `SINGLE` is 0 of 1. Mutation: `index <= count`.
- `a_signer_is_never_twenty_zero_bytes`. Mutation: `new` accepts zeros.
- `the_defaults_are_the_wires_unknowns`: `TimeInForce::default()` is `Unknown`, `Grouping::default()` is `NotApplicable`, `TriggerRole::default()` is `Unspecified`. Mutation: `#[default]` on `Gtc`.

---

### 2. `carried()` refuses an intent

- [ ] `rust/adapter/dz-adapter-core/src/threaded.rs:363-401`: an `Event::Intent(_)` branch returning `ParseError::schema("the threaded model carries no intent: an intent borrows its struct, and a decoded event is owned")`. The module doc (`:41-55`) and `carried`'s doc (`:331-350`) name intents.

**Test** (`rust/adapter/dz-adapter-core/tests/threaded.rs`, `the_threaded_model_refuses_an_intent_until_it_carries_one`): `carried(&Event::Intent(&intent))` is `Err(ParseError::Schema { .. })` for an `OrderNew` intent with fixed scalars, and for a `ScheduleCancel`.

**Mutation:** return `Ok(instrument)` for an intent that names one.

---

### 3. The vocabulary tests

- [ ] `rust/adapter/dz-adapter-core/Cargo.toml`: `dz-edge-order-intent` as a dev-dependency.
- [ ] `tests/wire_vocabularies.rs`: hand-transcribed tables from each boundary type to the codec's byte, distinct, dense and covering the codec's `ALL` both ways, with the existing helpers (`:391-445`).

**Test** (`order_type_covers_the_order_intent_table`): `Unknown` 0, `Limit` 1, `TriggerMarket` 2, `TriggerLimit` 3, against `dz_edge_order_intent::OrderType::ALL`.

**Mutation:** in the codec, `OrderType::TRIGGER_LIMIT = Self(4)`. Coverage fails.

Further tests:
- `side_covers_the_order_intent_table_with_none_as_unknown`: `Some(Bid)` 0, `Some(Ask)` 1, `None` 2. Mutation: in the codec, `Side::UNKNOWN = Self(0)`.
- `time_in_force_covers_the_order_intent_table`, `grouping_covers_the_order_intent_table`. Mutation: `Grouping::POSITION_TPSL = Self(3)`.
- `trigger_roles_are_bits_one_and_two`. Mutation: swap the two codec bits.

---

### 4. Lowering an intent

- [ ] `rust/publisher/dz-publisher-lowering/Cargo.toml`: `dz-edge-order-intent` as a dependency.
- [ ] `src/intent.rs`: `IntentMessage` and `lower_intent`, as Part 1, Decision 10: scaling in wire order through `price_for` and `qty_for` with the fields `price`, `trigger_price` and `qty`; the `Source ID` from the instrument, or `account_source_id` for `ScheduleCancel`; `NO_INSTRUMENT`, index 0 and count 1 for `ScheduleCancel`; every unused field written as zero.
- [ ] `src/flags.rs`: exhaustive `const fn`s for side (`None` to `Side::UNKNOWN`), order type, time in force, grouping, and the `Event Flags` byte from Decision 10's table.
- [ ] `src/lib.rs`: `pub mod intent`, the re-exports, and the "decided here" and "Scope" text (`:9-55`).

**Test** (`rust/publisher/dz-publisher-lowering/tests/intent.rs`, `an_absent_conditional_field_is_zero_on_the_wire`): lower an `OrderNew` intent with `signer: None`, `vault: None`, `client_order_id: None` and `OrderType::Limit`, encode it into a `0xFF` buffer, and assert bytes 52 to 59 (`Trigger Price`), 68 to 83 (`Client Order ID`), 84 to 103 (`Signer`) and 104 to 123 (`Vault`) are zero, and byte 13 is `0b0000_1000`, bit 3 alone.

**Mutation:** set `VAULT_PRESENT` whatever `vault` is. Byte 13 is `0b0001_1000`.

Further tests:
- `every_flag_bit_is_derived_from_its_field`: eight intents, each differing from a base in one field, change exactly their bit. Mutation: bit 5 from `ActionTag::Primary`.
- `a_value_that_does_not_scale_is_refused_by_reason_and_field`: a too-precise `price` is `too_precise` naming `price`; an overflowing `trigger_px` is `overflow` naming `trigger_price`; a negative `qty` is `malformed` naming `qty`; a contract size that does not divide is `inexact_contract`; an unknown handle is `unknown_instrument`. An intent with a bad price and a bad quantity names `price`. Mutation: scale `qty` first.
- `an_account_wide_intent_takes_the_source_id_it_is_given`: a `ScheduleCancel` lowered with `account_source_id` 7 carries `Source ID` 7, `Instrument ID` `0xFFFFFFFF`, index 0, count 1; an `OrderCancel` lowered with 7 keeps its instrument's 2. Mutation: per-instrument intents use `account_source_id`.
- `a_schedule_cancel_is_lowered_with_an_empty_instrument_table`. Mutation: resolve an instrument for every kind first.
- `every_lowered_message_passes_the_codecs_defect_check`: a matrix of every kind, order type, target, and present or absent field. Mutation: leave `target_order_id` set when the target is a client order ID.
- `trigger_time_is_copied_not_scaled`. Mutation: route it through `qty_for`.

---

### 5. Each kind lowers to its golden vector

- [ ] `tests/intent.rs`: an instrument table holding one instrument, `instrument_id` 1, `source_id` 2, `price_exponent` -2, `qty_exponent` -3. Eight intents built from #266's canonical values, half stating prices as `Scalar::Text` and half as `Scalar::Fixed`.

**Test** (`each_kind_lowers_to_its_golden_vector`): each intent, lowered and pushed through a `DatagramBuilder<OrderIntent>`, equals its `testdata/golden/order-intent-*-v3.bin` file byte for byte. The two `ScheduleCancel` files are lowered with `account_source_id` 2.

**Mutation:** map `TimeInForce::Ioc` to `TimeInForce::GTC` in `flags.rs`. `order-intent-order-new-absent-v3.bin` and `order-intent-order-modify-v3.bin` differ at byte 12.

---

### 6. The record kinds for intents

- [ ] `rust/adapter/dz-adapter-uds/src/record.rs`: kinds 11 to 15 with the bodies of Part 1, Decision 11; `Record::Intent(Intent<'a>)`; `decode` reading kind 15's empty symbol, refusing a non-empty one as `Malformed`, and never resolving it; `RecordWriter::write` covering every intent kind and writing `""` for kind 15. The module doc (`:42-47`) names kind 15 beside the boundary.
- [ ] `src/lib.rs:220-227`: `Ok(Some(Record::Intent(intent))) => out.event(Event::Intent(&intent))`.

**Test** (`record.rs` tests, `every_intent_kind_round_trips_through_a_record`): each kind, with each optional field present and absent and each `OrderType` case, written then decoded, equals what was written.

**Mutation:** in kind 14, decode the terms before the target. The values cross.

Further tests:
- `an_account_wide_record_is_never_unresolved`: with a resolver that returns `None` for every symbol, a kind 15 record decodes to `Some(Record::Intent(..))` and the resolver is never called; a kind 11 record decodes to `None`; a kind 15 record naming a symbol is `Malformed`. Mutation: resolve kind 15's symbol as the others do.
- `an_old_reader_skips_every_intent_record` (`tests/a_version_one_reader.rs`): the frozen version-1 reader, over a payload of kinds 11 to 15 followed by a quote, skips the five and reads the quote. Mutation: write kind 15 with no symbol. The old reader reports the record truncated and loses the quote.
- `a_present_all_zero_signer_is_malformed`, `an_entry_index_at_its_count_is_malformed`. Mutation: accept a present zero signer as `None`.
- `a_schedule_at_zero_reads_as_the_clear`: kind 15 has no set tag, and `0` clears, as on the wire, so a record whose fires-at is 0 decodes as `CancelSchedule::Clear`. A set at 0 has no encoding, since `NonZeroU64` keeps it out of the boundary. Mutation: decode a zero fires-at as a set at `NonZeroU64::MIN`.
- `the_uds_adapter_emits_each_intent_record` (`tests/`): five records reach a collecting sink as five `Event::Intent`s equal to the written ones. Mutation: drop the `Record::Intent` branch in `on_payload`.
- `tests/lossless_through_the_lowering.rs` gains intents: each record decoded and lowered with `lower_intent` equals the message lowered from the original event. Mutation: write `TimeInForce` codes off by one.

---

### 7. The registry declines a derived `0xFFFFFFFF`

- [ ] `rust/publisher/dz-publisher-refdata/src/registry.rs:1628-1634`: `instrument_id == u32::MAX` joins the derived decline, as `Refusal::IdUnavailable`. `src/state.rs:691` and `:703`: the doc names `u32::MAX`.

**Test** (`dz-publisher-refdata` tests, `a_derived_id_of_u32_max_is_declined`): under `IdAllocation::DerivedKey`, a venue key whose CRC-32 is `0xFFFFFFFF` is refused with `IdUnavailable` and nothing is persisted. The key is a prefix plus the four bytes that force the CRC, computed in the test, since CRC-32 is invertible over four appended bytes.

**Mutation:** drop the `u32::MAX` comparison. The key is admitted with ID `0xFFFFFFFF`.

Further tests:
- A sequential registry at `next_id` `u32::MAX` still refuses with `IdSpaceExhausted`.

---

### 8. Consumers that do not lower an intent yet

- [ ] A comment at each `_` branch naming intents: `publisher.rs:3457` (arrives with #268), `dz-recorder-relower/src/relower.rs:681` (Follow-up 3), `dz-recorder-venue/src/derive.rs:895-906` (not folded), and above the match in `dz-recorder-relower/src/wire.rs:394-403` (a feed-specific Type ID is matched with `expected_magic`).
- [ ] `dz-recorder-relower` gains `dz-edge-order-intent` as a dev-dependency.

**Test** (`dz-recorder-relower` tests, `an_order_intent_datagram_is_counted_unknown_type`): `WireCapture::absorb` with `expected_magic` `0x494F` over one datagram holding an `OrderNew` and a `ScheduleCancel` counts `unknown_type` 2, `undecodable` 0, and pushes no `WireMessage`.

**Mutation:** add a branch to `absorb_message` that decodes `0x30` as a `Quote`. It counts `undecodable`, not `unknown_type`.

Further tests:
- `an_intent_is_unroutable_until_the_order_intent_feed_exists` (`dz-publisher-runtime`). Mutation: `_ => {}` at `publisher.rs:3457`.
- `an_intent_is_counted_not_lowerable` (`dz-recorder-relower`). Mutation: count it under nothing.
- `an_intent_is_counted_as_an_event_and_folds_nothing` (`dz-recorder-venue`). Mutation: return before `event_count += 1` for an intent.

---

### 9. Docs

- [ ] `dz-adapter-core/src/event.rs`, `sink.rs`, `threaded.rs` and `lib.rs`; `dz-adapter-uds/src/record.rs`; `dz-publisher-lowering/src/lib.rs`; `dz-publisher-refdata/src/state.rs`; as Part 1's "Docs to update" lists.

## Pull request 3: order-intent as a runtime feed (#268)

**Base:** #267. **Design:** Part 2, 2.1, 2.2, 2.5 and 2.6 (Decisions 1 to 8, 15 and 16).

### Constraints for this pull request

- **Labels first.** Task 1 lands before any send path. The pull request says why the metrics work is here and not in an issue of its own.
- **No output changes for a document without order-intent.** Top-of-book, market-by-price and market-by-order bytes, eras and teardowns stay as they are. The only test edits are the `ShardFeeds::new` call shape, the `ALL` count, and the series named in task 1.
- **New identifiers:** `FeedSpec::OrderIntent`, `StartupError::OrderIntentChannelNotZero`, `StartupError::OrderIntentOnTwoShards`, `ShardFeeds::order_intent`, `Feeds::order_intent_on`, `send_intent`, `EgressMessageType::{OrderNew, OrderCancelByOrderId, OrderCancelByClientId, OrderModify, ScheduleCancel}`, the four `*_PER_DATAGRAM` constants.
- **Nothing in the threaded model changes.** `carried()` still refuses `Event::Intent`. An intent reaches the publisher from `on_payload`, `on_tick` or `on_decoded` only.
- **#268 counts #267's refusal reasons** through `Refusals::record`.

---

### 1. The egress labels and buckets

- [ ] `dz-publisher-metrics/src/labels.rs`: `OrderNew`, `OrderCancelByOrderId`, `OrderCancelByClientId`, `OrderModify`, `ScheduleCancel`, with the tokens of Part 2, Decision 15, each on mktdata only. `ALL` at 24.
- [ ] `port_roles_match_the_codec`: one `check` per new value against `dz_edge_order_intent`'s types; the count at 24.
- [ ] `buckets.rs`: `ORDER_NEWS_PER_DATAGRAM`, `ORDER_MODIFIES_PER_DATAGRAM`, `CANCELS_BY_CLIENT_ID_PER_DATAGRAM`, `INTENT_CANCELS_PER_DATAGRAM`, derived from the codec sizes, joining `messages_per_datagram_buckets`. `metrics/egress.rs`: the help text names the order-intent capacities.
- [ ] `Cargo.toml`: `dz-edge-order-intent` as a dependency, as `dz-edge-mbo` is.
- [ ] `tests/normative_names.rs` and `tests/precreated_at_startup.rs`: the five new zero series and the four new bounds.

**Test** (`port_roles_match_the_codec`, extended).

**Mutation:** give `ScheduleCancel` the refdata role. The check fails against the codec's mktdata-only role.

Further tests:
- `order_intent_tokens_do_not_collide_with_the_order_feeds`: every token in `ALL` is distinct, and `OrderCancelByOrderId.as_str() != OrderCancel.as_str()`. Mutation: `OrderCancelByOrderId => "order_cancel"`.
- `a_full_datagram_of_each_intent_has_a_bound_of_its_own` (`tests/buckets.rs`): the buckets contain 7, 8, 9, 11, 12 and 13. Mutation: hardcode 9 for `OrderNew` and change the codec size under test to 148; the derived bound moves and the hardcoded one does not.
- `an_order_intent_channel_precreates_two_roles` (`tests/feed_label.rs`): with `feed: "order-intent"`, the per-channel series exist on mktdata and refdata and not on snapshot. Mutation: pre-create every channel on all three roles.

---

### 2. The specification and the document

- [ ] `dz-venue-composition/src/config.rs`: `FeedSpec::OrderIntent`; `ALL`, `SUPPORTED`, `as_str`, `port_roles` (mktdata and refdata), `has_snapshot_port` (`false`); its doc.
- [ ] `dz-publisher-runtime/src/config.rs`: `impl EmittedFeed for OrderIntent`. `pacing.rs`: `capacity_line` returns `None` for it.
- [ ] `tests/feed_specs.rs`: the token is the codec's `Feed::NAME`, and `SUPPORTED` lists four.

**Test** (`tests/config_document.rs`, `an_order_intent_block_resolves_with_two_ports_and_refuses_every_snapshot_key`): a block with `mktdata_port` and `refdata_port` resolves to `FeedSpec::OrderIntent`. With `snapshot_port` it is `SnapshotPortNotCarried { spec: "order-intent", .. }`; with `snapshot_cycle`, `SnapshotCycleWithoutPort`; with `snapshot_rate`, `SnapshotRateWithoutPort`.

**Mutation:** `has_snapshot_port` true for `OrderIntent`. The first document is refused as `SnapshotPortRequired`.

Further tests:
- `order_intent_is_not_a_depth_feed`: one shard with top-of-book, market-by-order and order-intent resolves. Mutation: count `OrderIntent` in the one-depth-feed pass.
- `the_supported_list_is_the_specification_set`. Mutation: leave `order-intent` out of `SUPPORTED`.

---

### 3. `Channel ID` 0, on one shard

- [ ] `config.rs`: in `FeedSection::resolve`, after the spec resolves, refuse `channel_id != 0` on order-intent. `error.rs`: `OrderIntentChannelNotZero { shard, channel_id }` and its message.
- [ ] `config.rs`: in `check_shards_carry_the_same_specifications`, beside `TwoDepthFeedsOnOneShard` and before `ShardSpecsDisagree`, refuse a second shard that carries order-intent (Part 2, Decision 3). `error.rs`: `OrderIntentOnTwoShards { first_shard, second_shard }` and its message, as the design states it.

**Test** (`tests/config_document.rs`, `an_order_intent_block_off_channel_zero_is_refused_by_name`): `channel_id = 1` is refused naming the shard and the ID. With `channel_id = 0` it resolves, and a top-of-book block on `channel_id = 1` beside it still resolves.

**Mutation:** check `channel_id` against 0 for every spec. The top-of-book block on 1 is refused.

**Test** (`tests/config_document.rs`, `a_second_order_intent_shard_is_refused_naming_both_shards`): shards `a` and `b`, each with top-of-book and order-intent on `channel_id = 0`, under `Source ID`s 32768 and 32769 with ports of their own, are refused as `OrderIntentOnTwoShards { first_shard: "a", second_shard: "b" }`, and the message names both. Shard `a` alone resolves.

**Mutation:** drop the check. The two-shard document resolves.

Further tests:
- `order_intent_on_two_shards_is_named_before_a_shard_missing_a_feed`: shard `a` with order-intent only and shard `b` with top-of-book and order-intent, under two `Source ID`s, is `OrderIntentOnTwoShards`, not `ShardSpecsDisagree`. Mutation: run the check after `ShardSpecsDisagree`.

---

### 4. The shard's order-intent slot

- [ ] `publisher.rs`: `ShardFeeds { .., order_intent }`; `new(top_of_book, depth, order_intent)`; `order_intent()`, `order_intent_mut()`. `source_id`, `channel_ids`, `dark_transmitter`, `dropped_sinks`, `route_states` and `tick` walk it. `Feeds::order_intent_on`, `order_intent_on_mut`, `carries_order_intent`.
- [ ] `run.rs`: `compose_feeds`'s `FeedSpec::OrderIntent` branch, with `eras.begin_era::<OrderIntent>(..)`.
- [ ] `tests/harness/mod.rs`: the new constructor shape, and a harness that composes an order-intent block.

**Test** (`publisher.rs` unit test, `a_shard_with_only_an_order_intent_feed_is_a_shard`): `ShardFeeds::new(None, None, Some(intent))` is `Some`, and its name and `Source ID` are the intent pipeline's.

**Mutation:** derive the name from top-of-book and depth only. `new` returns `None`.

Further tests:
- `an_order_intent_block_composes_two_ports_and_its_own_era` (`composition.rs`): the era file is `order-intent.era`, and the pipeline has no snapshot egress. Mutation: compose it with `begin_era::<TopOfBook>`.
- `a_shard_with_neither_specification_is_not_a_shard` becomes `a_shard_with_no_feed_is_not_a_shard`, over three `None`s.

---

### 5. The send path and live packing

- [ ] `pipeline.rs`: `packs_live` true for `OrderIntent`; `send_intent(&IntentMessage, now_mono_ns, send_ts_ns)`, one `live_mktdata` call per message type with its label.
- [ ] `publisher.rs`: `flush_live`, `flush_expired_live` and `settle_live` include each shard's order-intent pipeline.

**Test** (`tests/order_intent.rs`, `intents_pack_up_to_the_mtu_and_leave_when_the_input_drains`): one payload yields 20 `OrderNew` intents. Before `drained`, mktdata holds 2 datagrams of 9 messages, sent when the tenth and the nineteenth did not fit (`pipeline.rs:1330-1339`), and the last 2 wait. After it, mktdata holds 3 datagrams of 9, 9 and 2 messages, in emission order.

**Mutation:** leave `OrderIntent` out of `packs_live`. 20 datagrams leave before `drained`.

Further tests:
- `a_held_intent_datagram_leaves_after_max_live_hold`. Mutation: skip the order-intent pipeline in `flush_expired_live`.
- `a_packed_intent_is_measured_when_its_datagram_leaves`: `recv_to_send` is observed at the flush, not the push. Mutation: skip it in `settle_live`.

---

### 6. Routing, refusals and `event_kind`

- [ ] `publisher.rs`: the `Event::Intent` branch of `event` (Part 2, Decision 5): an instrument's intent to its shard after `order_intent_carries`; an account-wide one once, to the one shard that carries order-intent, lowered with that shard's `ShardFeeds::source_id`; unroutable with no order-intent feed. Refusals through `Refusals::record`.
- [ ] `event_kind`: `Event::Intent` maps to `BookUpdate` by name, before the wildcard.
- [ ] The routing table at `publisher.rs:20-42`.

**Test** (`tests/order_intent.rs`, `an_account_wide_intent_leaves_once_with_its_shards_source_id`): one shard, `Source ID` 32769, with top-of-book and order-intent on `channel_id = 0`. One `ScheduleCancel` is emitted. Order-intent's mktdata holds one `0x34` with `Instrument ID` `0xFFFFFFFF` and `Source ID` 32769; top-of-book's mktdata holds nothing; `unroutable` is 0.

**Mutation:** route an intent only by `Intent::instrument()`, so one with none is counted unroutable. Mktdata holds nothing, and `unroutable` is 1.

Further tests:
- `an_intent_for_an_unknown_instrument_is_refused_by_the_lowering`: a handle the registry never admitted adds 1 to `refusals().unknown_instrument` and nothing to `unroutable` (Part 2, Decision 5, step 2). Mutation: count an unresolved handle unroutable before lowering.
- `an_intent_with_no_order_intent_feed_is_unroutable_and_not_lowered`: top-of-book only; `unroutable` is 1 and no refusal is counted. Mutation: lower before the routing check.
- `a_refused_intent_is_counted_by_reason_and_sends_nothing`: a too-precise price adds 1 to `refusals().too_precise` and mktdata holds nothing. Mutation: drop the `Refusals::record` call.
- `an_intent_is_a_book_update` (`event_kind` unit test). Mutation: map `Event::Intent` to `Trade`.

---

### 7. Heartbeats, the definition cycle and the manifest

- [ ] No new code expected: `ShardFeeds::tick` from task 4 hands the shard's owed definitions and manifest to the intent pipeline. This task proves it.

**Test** (`tests/order_intent.rs`, `definitions_spread_over_the_cycle_and_none_is_offered_with_a_strike`): 300 instruments, two with strikes, `definition_cycle = "3s"`, on a `ManualClock` ticked every `TICK`. Every instrument is defined on refdata within 3 s; no tick's refdata holds more than one datagram of definitions; no `0x09` appears; refdata egress errors stay 0.

**Mutation:** in `ShardFeeds::tick`, skip the order-intent pipeline's owed definitions. No definition reaches its refdata.

Further tests:
- `an_idle_order_intent_channel_heartbeats_on_mktdata_only`. Mutation: send the heartbeat on refdata as well.

---

### 8. No `EndOfSession`

- [ ] `pipeline.rs`: `send_end_of_session` returns `Ok(())` without sending when `F` does not carry `EndOfSession::TYPE_ID`.
- [ ] `publisher.rs`: `shut_down` calls it on the order-intent pipeline; the docs of `shut_down` and `TeardownStep::EndOfSessionSent`.

**Test** (`tests/order_intent.rs`, `shutdown_sends_a_final_manifest_and_no_end_of_session`): after `shut_down(Exit::Signal)`, the last refdata message is a `ManifestSummary` with `Valid = 0`, no `0x06` is on any port, `dz_publisher_egress_errors_total{reason="not_carried_by_feed"}` is 0, and the steps are `TeardownStep::ORDER`.

**Mutation:** remove the `carries` test from `send_end_of_session`. The builder refuses `0x06`, and the error count is 1.

Further tests:
- `top_of_book_still_ends_its_session_beside_order_intent`. Mutation: skip `send_end_of_session` for every feed.

---

### 9. A restart is a new era

**Test** (`tests/order_intent.rs`, `a_restart_begins_a_new_era_on_both_ports_and_each_series_at_zero`): compose over one era directory, publish, shut down; compose again over it, publish. The second run's first mktdata and refdata datagrams have `Sequence Number` 0 and `Reset Count` one past the first run's, which was 1.

**Mutation:** in `compose_feeds`, take `persisted_era::<OrderIntent>` for an existing file instead of `begin_era`. The second run repeats the first run's `Reset Count`.

---

### 10. The vectors on the wire and the self-check suite

- [ ] `tests/harness/mod.rs`: an intent-emitting fake adapter, `order_intent_feed()`, stating Part 1's canonical intents and arbitrary ones, and a way to build the publisher in a stated era. Its shard's `Source ID` is 2, the vectors'.
- [ ] `dz-recorder-e2e/tests/intent_feed.rs`: composes the runtime over the harness's recording sinks as `order_feed.rs` does, records both port roles into one archive, and holds the rules of Part 2, Decision 16, read with the suite's own offsets.

**Test** (`dz-publisher-runtime/tests/order_intent.rs`, `the_canonical_intents_reach_the_wire_as_the_golden_vectors`): the fake adapter emits each canonical intent. Each mktdata message, from its Type ID through its last byte, equals its vector file's bytes.

**Mutation:** in the publisher's account-wide branch, lower with `SourceId::new(32768)` instead of the shard's. The `ScheduleCancel` message differs at offset 8.

Further tests, in `intent_feed.rs`:
- `every_datagram_is_the_order_intent_feeds`: magic, Schema Version 3, `Channel ID` 0, header `Flags` 0. Mutation: compose the intent pipeline with the top-of-book magic in the harness.
- `each_port_roles_series_is_dense_from_zero_under_one_reset_count`. Mutation: advance the refdata sequencer twice per flush.
- `each_port_carries_only_its_own_messages`. Mutation: pack the manifest onto mktdata.
- `messages_leave_in_the_order_the_adapter_emitted_them`. Mutation: emit each payload's intents in reverse in the harness adapter.
- `every_message_decodes_and_re_encodes_to_its_own_bytes`. Mutation: write a byte into one reserved offset of a recorded message before the check.
- `a_schedule_cancel_names_no_instrument_and_is_one_entry`.
- `every_instrument_on_mktdata_is_defined_on_refdata_within_one_cycle`.
- `a_restart_changes_reset_count_on_both_ports_and_restarts_both_series`, over two runs in one capture.
- `every_recorder_crate_reads_the_recording_to_the_end`: the re-lowering counts every event `unknown_type`, decodes the reference data, and counts no `foreign_magic`. Mutation: absorb with `MAGIC_TOB`; every datagram is `foreign_magic`.

---

### 11. The loopback example

- [ ] `examples/loopback_publisher.rs`: `--order-intent` composes a document with one order-intent block, alone, and publishes the canonical intents from a test adapter on `--intent-mktdata-port` and `--intent-refdata-port`. The document and adapter are in `loopback/`, and `tests/order_intent.rs` runs them over recording sinks.
- [ ] `examples/loopback.sh`: says no Go reader exists for this feed.

**Test** (`tests/order_intent.rs`, `the_loopback_document_publishes_every_canonical_intent`).

**Mutation:** drop `ScheduleCancel` from the example adapter's script.

---

### 12. Documents

- [ ] Part 2's "Docs to update" for #268: `BRINGING-UP-A-FEED.md` "5. Configuration" and "Checklists"; `publisher.rs`, `pipeline.rs` and `config.rs` docs; `rust/publisher/README.md`; `rust/publisher/dz-publisher-metrics/README.md`.

## Pull request 4: the threaded model carries order intents (#269)

**Base:** #268. **Design:** Part 2, 2.3 and 2.4 (Decisions 9 to 14).

### Constraints for this pull request

- **A threaded venue that pushes no intent sees no change.** Its decoders compile, except a `DecodedSink` implemented outside the workspace, and publish the same bytes. Every existing test in `dz-adapter-core/tests/threaded.rs`, `dz-publisher-runtime/tests/threaded.rs` and `threaded_packing.rs` stays green unchanged.
- **The runtime holds no dedupe for intents.** No key, window or claim table for an intent in `dz-adapter-core` or `dz-publisher-runtime`. A test proves an intent pushed twice is published twice.
- **No public signature changes in `dz-publisher-runtime`'s threaded module.** `Queued` is private; `Held`, `Drain`, `Connections` and `spawn` keep their signatures.
- **New identifiers:** `DecodedSink::push_intent`, `DecodedIntent`, `ThreadedAdapter::on_decoded_intent`, `carried_intent`.
- **The issue's "the same bytes"** is tested as the same messages in the same order (Part 2, Decision 12). The pull request says why datagram boundaries differ.

---

### 1. The owned intent at the boundary

- [ ] `dz-adapter-core/src/threaded.rs`: `DecodedSink::push_intent(&mut self, intent: Intent<'static>, order: Order)`, not defaulted; `DecodedIntent`; `ThreadedAdapter::on_decoded_intent`, defaulted to forward; `carried_intent(intent, order)`, refusing an `Order` other than `None` and any `Scalar::Text`; `carried` refuses `Event::Intent` with "an order intent is pushed owned, with `push_intent`". Re-exports from `lib.rs`.
- [ ] Every `DecodedSink` in the workspace implements `push_intent`: `InPlace` (task 2), `ConnectionSink` (task 3), and the test sinks in `dz-adapter-core/tests/threaded.rs`.

**Test** (`dz-adapter-core/tests/threaded.rs`, `an_intent_crosses_only_as_order_none_and_only_without_text`): `carried_intent` accepts a fixed-scalar intent under `Order::None`; refuses it under `Order::Identity(7)` and `Order::Supersedes(7)`; refuses one whose price is `Scalar::Text`. `carried(&Event::Intent(..))` is refused.

**Mutation:** accept `Order::Identity` in `carried_intent`.

Further tests:
- `an_account_wide_intent_is_carried`: a `ScheduleCancel` intent passes `carried_intent`. Mutation: require an instrument.

---

### 2. `Inline` drives the same decoder

- [ ] `InPlace::push_intent`: `carried_intent`, then `adapter.on_decoded_intent` with a `DecodedIntent` stamped from the payload. A refusal is kept as `push`'s is.
- [ ] The module's inline section and `Inline`'s doc.

**Test** (`dz-adapter-core/tests/threaded.rs`, `the_inline_helper_applies_intents_through_on_decoded_intent_in_push_order`): a decoder pushes a quote, two intents and a trade from one payload. The sink sees all four in that order, and `on_decoded_intent` saw the two intents with the payload's connection and stamp.

**Mutation:** call `out.event` directly in `InPlace::push_intent`, skipping `on_decoded_intent`. The adapter's count is 0.

Further tests:
- `a_refused_intent_fails_the_payload_and_spares_its_neighbours`. Mutation: return on the first refusal.

---

### 3. The queue carries both kinds

- [ ] `dz-publisher-runtime/src/threaded.rs`: the private `Queued` enum; `Outbox`, `Held`, `Drain` and `spawn` over it; `ConnectionSink::push_intent`; `Drain::recv`'s queue wait from either kind; `Drain::apply` runs the loop stage for an event and calls `on_decoded_intent` for an intent, under its payload's scope, with no dedupe.
- [ ] The module note (`:1-46`).

**Test** (`dz-publisher-runtime/tests/threaded.rs`, `an_intent_pushed_twice_is_published_twice`): one connection's decoder pushes one intent twice under `Order::None`. Both reach the publisher; `dz_publisher_ingress_duplicates_total` is 0.

**Mutation:** run intents through `Dedupe::judge` keyed on a hash of the intent under `Order::Identity`. One copy is dropped.

Further tests:
- `the_queue_wait_is_observed_once_per_dequeued_intent`. Mutation: observe events only.
- `shutdown_publishes_held_intents_after_queued_ones`: a full queue with intents held behind it, then a signal. Every intent is published, held ones last. Mutation: drop `Queued::Intent` items in `Drain::finish`.

---

### 4. Publication follows push order

**Test** (`dz-publisher-runtime/tests/threaded.rs`, `a_threaded_adapter_publishes_intents_in_push_order`): one connection on a real worker thread decodes payloads that interleave quotes, trades and 100 intents. The order-intent feed's mktdata messages, read back through the codec's walk, are the intents in push order, and the top-of-book messages keep their order relative to them in the publisher's sink.

**Mutation:** in `Outbox::push`, send a new item straight to the queue while earlier items are held. With a queue of depth 4, order breaks.

Further tests:
- `intents_from_two_connections_keep_each_connections_order`. Mutation: as above.

---

### 5. Inline and threaded publish the same messages

**Test** (`dz-publisher-runtime/tests/threaded.rs`, `the_inline_and_threaded_models_publish_the_same_intent_messages`): one recording of one connection, with duplicates the adapter drops, run once through `Inline` and once through the threaded runtime, each into a composed order-intent feed. The sequences of mktdata messages, each as its bytes from Type ID onward, are equal. Datagram headers are not compared.

**Mutation:** make `InPlace::push_intent` skip `carried_intent`, and put one text-scalar intent in the recording. The inline run publishes a message the threaded run refused.

---

### 6. The adapter's dedupe, through the boundary

- [ ] `dz-adapter-core/tests/threaded.rs`: a worked example adapter whose `decoder` hands each connection a handle to one shared table, claims each action by a full-precision identity before a stand-in for the expensive recovery, and calls `out.duplicate()` on a lost claim. The table evicts by the payload's stated time and keeps its storage.

**Test** (`dz-publisher-runtime/tests/threaded.rs`, `two_connections_delivering_one_action_publish_it_once_and_count_the_copy`): two connections deliver the same actions, interleaved. Each action's intents are published once; `dz_publisher_ingress_duplicates_total` equals the number of copies; the stand-in recovery ran once per action.

**Mutation:** give each decoder its own table. Every action is published twice.

Further tests:
- `the_inline_form_dedupes_the_same_two_connections`, through `Inline` over the same payloads. Mutation: build the table per decoder in `decoder`.

---

### 7. Decode stays off the loop

**Test** (`dz-publisher-runtime/tests/threaded.rs`, `a_slow_decode_does_not_hold_the_tick`): a decoder blocks inside `decode` on a latch the test holds. Meanwhile the loop's tick runs on a `ManualClock` and an idle intent channel heartbeats. The test opens the latch, and the payload's intents are published.

**Mutation:** run the decoder on the loop under `Venue::threaded` by calling it from `Drain::apply`. No heartbeat leaves while the latch is held, and the test fails on its count rather than waiting.

---

### 8. Documents

- [ ] Part 2's "Docs to update" for #269: `BRINGING-UP-A-FEED.md` "1. Implement the adapter"; `dz-adapter-core/src/threaded.rs` module, `push`, `Order::None` and `carried`; `dz-publisher-runtime/src/threaded.rs` module note.
- [ ] `dz-adapter-core/src/lib.rs`: a "What breaks an implementor" entry for `DecodedSink::push_intent`.

## Pull request 5: the perp-stats codec, `dz-edge-perp-stats` (#270)

**Base:** #269. **Design:** Part 3, 3.1: Decisions 1 to 3 and "Golden vectors".

### Constraints for this pull request

- **New identifiers:** `dz-edge-perp-stats`, `PerpStatsFeed`, `MAGIC_PERP_STATS`, `RATE_EXPONENT`, `NOTIONAL_EXPONENT`, `PerpStats`, `PerpStats::UNAVAILABLE`, `PerpStats::unavailable`.
- **No change outside the codec, the golden corpus and one Go test list.** No metric changes: the label is #272's.
- **Order.** Task 1 before 2. Tasks 3 and 4 after 2. Task 5 last.

---

### 1. The crate and its feed

- [ ] `rust/codec/dz-edge-perp-stats/Cargo.toml`: dependency `dz-edge-core`; dev-dependencies `dz-edge-refdata`, `dz-edge-tob`, `dz-edge-order-intent`, `serde_json`. Added to `rust/Cargo.toml` members after `dz-edge-order-intent`.
- [ ] `src/lib.rs`: `#![forbid(unsafe_code)]`, the crate doc (one message, the fixed exponents, `0x30` and the magic), `MAGIC_PERP_STATS`, `RATE_EXPONENT`, `NOTIONAL_EXPONENT`, `PerpStatsFeed` with `CARRIES` and `SIZES`, and the private read helpers after `dz-edge-mbo/src/lib.rs:57-105`.

**Test** (`tests/wire_layout.rs`, `the_feeds_tables_are_the_specifications`): `MAGIC_PERP_STATS == 0x4450`, `NAME == "perp-stats"`, `RATE_EXPONENT == -12`, `NOTIONAL_EXPONENT == -2`, and `CARRIES` and `SIZES` equal lists transcribed by hand from `perp-stats/spec.md:72-78`. The keys of `SIZES` equal `CARRIES`.

**Mutation:** add `0x08` to `CARRIES`.

Further: `the_feed_carries_none_of_the_reserved_type_ids`: `0x03`, `0x04`, `0x05`, `0x08` and `0x09` are not carried. Mutation: add `0x04`.

---

### 2. The message

- [ ] `src/perp_stats.rs`: `PerpStats` with the fields and offsets of Part 3, Decision 2; `AppMessage` with `0x30`, 124, `[Mktdata]`, `FEED_MAGIC = Some(MAGIC_PERP_STATS)`, empty `stamp_channel_id`; `encode_into` writing byte 11 as 0; `decode` refusing framing only; `UNAVAILABLE` and `unavailable(..)`.
- [ ] Each field's doc states its scale and that `0` is unavailable (`perp-stats/spec.md:133`).

**Test** (`tests/wire_layout.rs`, `perp_stats_puts_every_field_where_the_spec_says`): a message with a distinct value in every field, negative `funding_raw` and `premium_raw`, encoded into a `0xFF` buffer. Assert 0 Type `0x30`, 1 Length 124, then each field at its offset and width from `perp-stats/spec.md:135-155`, naming the spec's offset, and byte 11 equal to 0.

**Mutation:** write `predicted_funding_raw` at 92 and `funding_raw` at 100. A round trip still passes; this test fails.

Further tests:
- `byte_eleven_is_written_as_zero_over_a_dirty_buffer`. Mutation: drop the write of byte 11.
- `a_non_zero_byte_eleven_decodes_to_the_same_message`. Mutation: refuse it in `decode`.
- `perp_stats_round_trips_through_its_own_bytes`, with negative rates and `u64::MAX` in each unsigned field. Mutation: decode `day_notional_volume_raw` as `i64` and cast.
- `perp_stats_decode_rejects_a_short_buffer`, `_another_type_id`, `_a_declared_length_that_is_not_124`.
- `the_unavailable_message_states_only_its_identity_and_fetch_time`. Mutation: `unavailable` sets `funding_interval_hours` to 1.
- `perp_stats_is_refused_on_refdata`, `no_message_stamps_a_channel_id_over_its_own_body`, and `perp_stats_names_this_feed`. Mutation for the last: `FEED_MAGIC = None`.

---

### 3. Datagrams of this feed, and `0x30`

- [ ] `tests/datagram.rs`, after `dz-edge-mbo/tests/datagram.rs`.

**Test** (`an_order_new_is_refused_by_a_perp_stats_datagram_and_a_perp_stats_by_an_order_intent_one`): a `DatagramBuilder<PerpStatsFeed>` on mktdata refuses order-intent's `OrderNew` with `AnotherFeedsPayload { type_id: 0x30, owner: 0x494F, .. }` and is left empty. A `DatagramBuilder<OrderIntent>` refuses a `PerpStats` with `owner: 0x4450`. Each pushes its own message.

**Mutation:** remove `PerpStats`'s `FEED_MAGIC`. The order-intent builder takes it, because `CARRIES` and `SIZES` both pass.

Further tests:
- `nine_fill_a_datagram_and_the_tenth_does_not_fit`: the tenth returns `DatagramFull`, the builder unchanged. Mutation: `SIZE = 120`.
- `a_mktdata_datagram_walks_back_message_for_message`: a `Heartbeat` and two `PerpStats`, flags 0.
- `a_refdata_datagram_carries_a_definition_and_a_manifest`.
- `messages_this_feed_does_not_carry_are_refused`: `Quote`, `Trade`, `Liquidation`, `StrikeInterval`. Mutation: add `0x09` to `CARRIES`.
- `another_feeds_magic_refuses_this_feeds_datagram`: `Datagram::decode` with `MAGIC_ORDER_INTENT` returns `MagicMismatch`.

---

### 4. Golden vectors

- [ ] `tests/generate_golden.rs`, `#[ignore]`d: writes `perp-stats-v3.bin` and `perp-stats-unavailable-v3.bin` field by field from `perp-stats/spec.md:135-155`, with its own little-endian writer. It never calls `encode_into`.
- [ ] Canonical values: Part 3, "Golden vectors".
- [ ] `testdata/golden/manifest.json`: two entries with `feed: "perp-stats"`, `flags_on_wire` 0, `spec_revision` naming edge-feed-spec `79b2ed8`, perp-stats `3.1.0`, and a `note` saying they are transcribed and that `mark_price_raw` and `mid_price_raw` join `liquidation-v3.bin` and `quote-v3.bin`.
- [ ] `tests/golden.rs`, on the shape of `dz-edge-mbo/tests/golden.rs`: the encoder reproduces each file; the decoder reads each back; each is 124 bytes; `manifest_states` both ways.
- [ ] `go/marketbyprice-parser/golden_test.go`: both files in `goldenVectorsReadElsewhere` (`:656-663`), each naming `rust/codec/dz-edge-perp-stats/tests/golden.rs` and that no Go parser decodes perp-stats; the count at `:651`.

**Test** (`tests/golden.rs`, `the_encoder_reproduces_every_golden_vector`): `PerpStats` built from the manifest's values encodes, inside a mktdata datagram, to each file's bytes.

**Mutation:** encode `premium_raw` big-endian.

Further tests:
- `the_unavailable_vector_is_unavailable_with_its_identity`: decoding it equals `PerpStats::unavailable(1, 2, 1700000000000000014)`. Mutation: `unavailable` writes the timestamp at 116.
- `the_manifest_states_every_canonical_value`. Mutation: change `funding_raw` in the manifest.
- `TestGoldenManifestHasNoVectorNobodyReads` (Go). Mutation: drop `perp-stats-v3.bin` from `goldenVectorsReadElsewhere`.

---

### 5. Docs

- [ ] `rust/codec/dz-edge-perp-stats/README.md`, new.
- [ ] `rust/codec/README.md`, `README.md:41-46`, `RELEASING.md:60`, `testdata/golden/README.md`, as Part 3's "Docs to update" lists for the codec.

## Pull request 6: the perp-stats event and its lowering (#271)

**Base:** #270. **Design:** Part 3, 3.2 and 3.3: Decisions 4 to 8, the UDS record kind, "Forwarders and allocation".

### Constraints for this pull request

- **New identifiers:** `dz_adapter_core::PerpStats`, `PerpStats::fetched_at`, `Event::PerpStats`, `KIND_PERP_STATS` (16), `Record::PerpStats`, `lower_perp_stats`, `LoweredPerpStats`, `FieldRefusals`.
- **Nothing on the wire changes.** Until #272 the publisher counts the event unroutable (`publisher.rs:3454-3457`), the re-lowering counts it not lowerable, and the venue derivation counts it and writes no row.
- **`Event` does not grow.** #267's `event_does_not_grow` stays green unchanged.
- **No forwarder changes.** The pull request says so, since #271 lists "Forwarders".
- **Order.** Task 1 first. Tasks 2 and 3 after it. Task 4 after 3. Task 5 last.

---

### 1. The event and its values

- [ ] `dz-adapter-core/src/event.rs`: `PerpStats<'a>` (`#[non_exhaustive]`, `fetched_at`) and `Event::PerpStats { instrument, stats: &'a PerpStats<'a> }`, per Part 3, Decision 4. The variant's doc carries what a venue may lack, that a stated zero publishes as unavailable, and that a rate goes in as the venue's text.
- [ ] `src/lib.rs`: re-export `PerpStats`.

**Test** (`event_does_not_grow`, from #267): `size_of::<Event<'_>>()` is still 152.

**Mutation:** hold the struct by value, `stats: PerpStats<'a>`. The size grows.

Further tests:
- `fetched_at_states_nothing_else`: every `Option` is `None`. Mutation: `fetched_at` sets `funding_interval_hours` to `NonZeroU8::MIN`.
- `a_venue_outside_the_crate_builds_one_from_fetched_at` (in `tests/`, so `#[non_exhaustive]` applies): build from `fetched_at`, set two fields, emit through a recording sink, and read them back. Mutation: make `fetched_at` crate-private; the test does not compile.

---

### 2. `carried()` refuses perp-stats

- [ ] `dz-adapter-core/src/threaded.rs:351-400`: the `Event::PerpStats` branch of Part 3, Decision 6. The doc at `:331-350` names it.

**Test** (`tests/threaded.rs`, `perp_stats_are_refused_at_push_and_never_reach_on_decoded`): the `Fixture` decoder gains a kind that pushes a perp-stats event. Through `Inline::on_payload`, a payload with a quote and that kind returns `Err(ParseError::Schema { .. })`, and `on_decoded` sees the quote only.

**Mutation:** return `Ok(instrument)` for `Event::PerpStats`.

---

### 3. The lowering

- [ ] `dz-publisher-lowering/src/perp_stats.rs`: `lower_perp_stats`, `LoweredPerpStats`, `FieldRefusals`, per Part 3, Decisions 7 and 8.
- [ ] `Cargo.toml`: `dz-edge-perp-stats` as a dependency. `src/lib.rs`: the module, the exports, the scope note. `src/error.rs:52-56`: "at the field's exponent".
- [ ] `tests/golden.rs`: the `lowered_from` assertions for both vectors.

**Test** (`tests/golden.rs`, `perp_stats_lowers_to_the_golden_vector`): with the file's table (price exponent `-4`, quantity `-2`), an event stating `mark_px` `"1000.025"`, `oracle_px` `"1000.01"`, `mid_px` `"1000.00"`, `prev_day_px` `"980.00"`, `impact_bid_px` `"999.90"`, `impact_ask_px` `"1000.10"`, `open_interest` `"12345.67"`, `day_base_volume` `"76543.21"`, `day_notional_volume` `"987654321.01"`, `funding` `"0.0000125"`, `predicted_funding` `"-0.00000625"`, `premium` `"-0.00031"`, the interval 1, the fetch time and the next funding time lowers to `perp-stats-v3.bin`'s message, with `refused` empty.

**Mutation:** lower `funding` with `price_for`, at the instrument's `-4`. `"0.0000125"` is too precise there, so `funding_raw` is 0 and `refused` holds one entry.

Further tests (`tests/perp_stats.rs`):
- `every_absent_value_lowers_to_the_unavailable_vector`. Mutation: write `funding_interval_hours` as 1 when `None`.
- `a_notional_finer_than_a_cent_is_published_unavailable_and_named`: `"1.001"` gives `day_notional_volume_raw` 0, every other field as stated, and one refusal: a `Scale` error for the field `day_notional_volume`, with reason `too_precise`. Mutation: return the refusal as `Err`.
- `two_refused_fields_are_two_refusals`: a too-precise rate and a negative notional give `too_precise` and `malformed`, in wire order. Mutation: keep only the first.
- `rates_and_notional_ignore_the_contract_factor_and_quantities_take_it` (`tests/contract_units.rs`). Mutation: lower the notional through `qty_for`.
- `a_rate_is_scaled_at_minus_twelve_whatever_the_instruments_exponent`. Mutation: lower rates through `price_for`.
- `an_unknown_instrument_refuses_the_whole_message`. Mutation: lower it with instrument ID 0.
- `field_refusals_is_a_fixed_array`: `size_of::<FieldRefusals>()` is twelve `Option<LoweringError>`s. Mutation: hold the refusals in a `Vec`.

---

### 4. The UDS record kind

- [ ] `dz-adapter-uds/src/record.rs`: `KIND_PERP_STATS` (16), its reader and writer, per Part 3, "The UDS record kind". A zero behind the presence tag of the interval or the next funding time is `Malformed`.
- [ ] `Record::PerpStats { instrument, stats }`, by value. `RecordWriter::write` covers `Event::PerpStats`.
- [ ] `dz-adapter-uds/src/lib.rs:206-240`: `on_payload` emits `Event::PerpStats { instrument, stats: &stats }` from it.

**Test** (`tests/lossless_through_the_lowering.rs`, `a_perp_stats_record_round_trips_with_every_value_present_and_with_none`): an event with every value set, and one from `fetched_at` alone, each written and read back through `UdsAdapter` into a recording sink, equal what was written, and each lowers to the same message as the original.

**Mutation:** write the presence tags of `oracle_px` and `mid_px` in swapped order. The values cross.

Further tests:
- `a_zero_funding_interval_behind_its_presence_tag_is_malformed`. Mutation: accept it as `None`.
- `an_old_reader_skips_a_perp_stats_record` (`tests/a_version_one_reader.rs`): the frozen reader, over kind 16 and then a quote, skips the first and reads the second. Mutation: write the symbol after the fetched time.

---

### 5. Docs

- [ ] `event.rs`, `lib.rs`, `threaded.rs`, `record.rs`, the lowering's `lib.rs` and `error.rs`, as Part 3's "Docs to update" lists for the boundary and the lowering.
- [ ] `BRINGING-UP-A-FEED.md`, "1. Implement the adapter": one event per perpetual per poll, `fetched_ts_ns` from the payload, text for rates, the slow request's values held and cleared on disconnect, and a market-data payload under the allocation rule.

## Pull request 7: perp-stats as a runtime feed (#272)

**Base:** #271. **Design:** Part 3, 3.4 to 3.6: Decisions 9 to 15.

### Constraints for this pull request

- **No document or adapter valid on the base changes meaning.** `perp-stats` and `deliver_unchanged` were refused before. The only test edits are `ShardFeeds::new`'s call shape and struct literals of `ShardConfig` and `PollConfig` gaining their defaulted field.
- **`dz-ingress-poll` with `deliver_unchanged = false` behaves byte for byte as today.**
- **New identifiers:** `FeedSpec::PerpStats`, `StartupError::PerpStatsNotAlone`, `Admits`, `Refusal::AssetClassNotCarried`, `Counts::declined_asset_class`, `EgressMessageType::PerpStats`, `PERP_STATS_PER_DATAGRAM`, `send_perp_stats`, `deliver_unchanged`.
- **The label lands before the send path** (task 4 before task 6).
- **The motivating upstream also needs the runtime-model plan's follow-up B** (a `POST` body). This pull request does not build it and its tests do not need it: they feed the adapter directly or through a scripted `PollClient`. The pull request says so.
- **Order.** Task 1 is independent. Tasks 2 and 3 change no output. Task 4 is labels only. Task 5 reshapes `ShardFeeds` with no behavior change. Task 6 adds the feed. Tasks 7 and 8 prove it. Task 9 is the documents.

---

### 1. Every poll is a payload

- [ ] `dz-ingress-poll/src/config.rs`: `PollConfig::deliver_unchanged: bool`, `#[serde(default)]`; `Debug` prints it.
- [ ] `src/poll.rs`: with it set, `request` offers no validator, `recv` keeps none, and the identical-body comparison (`:462-467`) does not apply.
- [ ] `src/lib.rs`: a paragraph on a state response, which is not a catalogue.

**Test** (`tests/polling.rs`, `with_deliver_unchanged_an_identical_body_is_a_payload_and_no_validator_is_offered`): the scripted endpoint answers every request with the same body and an `etag`. With `deliver_unchanged = true`, three polls are three `Received::Payload`s, and no request carries a validator. With it `false`, the second and third are `Received::Liveness`.

**Mutation:** leave the identical-body comparison in place under `deliver_unchanged`. The second poll is liveness.

Further: `an_input_without_the_key_keeps_todays_behavior`: a table without the key resolves to `false`, and every existing test in `tests/polling.rs` passes. Mutation: default it to `true`.

---

### 2. The specification and the document

- [ ] `dz-venue-composition/src/config.rs`: `FeedSpec::PerpStats`; `ALL`, `SUPPORTED`, `as_str`, `port_roles` (`[Mktdata, Refdata]`), `has_snapshot_port` (`false`).
- [ ] `dz-publisher-runtime/src/config.rs`: `impl EmittedFeed for PerpStatsFeed`; in `check_shards_carry_the_same_specifications` (`:1840-1860`), `PerpStatsNotAlone { shard, other }`. `error.rs`: the variant and its doc.
- [ ] `tests/feed_specs.rs`: the token, the supported list, the settle-type match (`PerpStats => true`), and the type-level agreement.

**Test** (`tests/config_document.rs`, `a_perp_stats_block_resolves_with_two_ports_and_refuses_the_snapshot_keys`): a block with mktdata and refdata ports resolves to `FeedSpec::PerpStats`. With `snapshot_port`: `SnapshotPortNotCarried { spec: "perp-stats", .. }`. With `snapshot_cycle`: `SnapshotCycleWithoutPort`.

**Mutation:** `has_snapshot_port` true for `PerpStats`. The first document is refused as `SnapshotPortRequired`.

Further:
- `a_shard_naming_perp_stats_and_another_feed_is_refused_by_name`: perp-stats beside top-of-book is refused naming the shard and `top-of-book`, and beside order-intent naming `order-intent`; two shards each naming perp-stats alone resolve. Mutation: skip the check.

---

### 3. Perpetuals only

- [ ] `dz-publisher-refdata/src/registry.rs`: `ShardConfig::admits: Admits` (`Any` by default), the check in `offer` after the shard is resolved and before the recall (`:1470-1504`), `Counts::declined_asset_class` in `count_refusal` (`:2015-2039`). `refusal.rs`: `AssetClassNotCarried`.
- [ ] `dz-publisher-runtime`: `Admits::Only(AssetClass::PerpetualFuture)` for a perp-stats shard. `run.rs:1448-1491`: the exit line.

**Test** (`dz-publisher-refdata/tests/shards.rs`, `a_spot_listing_on_a_perp_stats_shard_is_refused_counted_and_mints_nothing`): offer a `CryptoSpot` and a `PerpetualFuture` on a shard that admits perpetuals only. The spot offer is `Err(AssetClassNotCarried)`, `declined_asset_class == 1`, and the next minted `Instrument ID` is the one the perpetual took.

**Mutation:** check the asset class after `admit`. An ID is minted for the spot listing.

Further:
- `a_published_perpetual_re_offered_as_spot_keeps_its_definition`. Mutation: run the check after the recall.
- `a_shard_that_admits_any_class_is_unchanged`: the existing shard tests pass. Mutation: default `admits` to `Only(PerpetualFuture)`.

---

### 4. The label and the bucket

- [ ] `dz-publisher-metrics/src/labels.rs`: `EgressMessageType::PerpStats` (`perp_stats`, mktdata), in `ALL` (25), in `port_roles_match_the_codec`. `Cargo.toml`: `dz-edge-perp-stats` as a dependency.
- [ ] `src/buckets.rs`: `PERP_STATS_PER_DATAGRAM`, derived from the codec size, in `messages_per_datagram_buckets`. It adds no bound: 8 and 9 are #268's.
- [ ] `tests/normative_names.rs`, `tests/precreated_at_startup.rs`: the new pre-created zero series, and no new bound.
- [ ] `README.md`: the `feed` value and the `message_type` value.

**Test** (`port_roles_match_the_codec`, extended).

**Mutation:** give `PerpStats` the refdata role.

Further:
- `a_full_datagram_of_perp_stats_has_a_bound_of_its_own` (`tests/buckets.rs`): the buckets contain 8 and 9, each once. Mutation: hardcode 9 and change the codec size under test to 140; the derived bound moves and the hardcoded one does not.
- `a_perp_stats_channel_precreates_its_two_roles_and_not_snapshot` (`tests/feed_label.rs`). Mutation: pre-create every role.

---

### 5. The shard's perp-stats slot

- [ ] `publisher.rs`: `ShardFeeds { .., perp_stats }`; `new` takes it after `order_intent`; accessors `perp_stats_on`, `perp_stats_on_mut`; `source_id`, `channel_ids`, `dark_transmitter`, `dropped_sinks`, `route_states` and `tick` (`:301-379`) read it.
- [ ] `run.rs`: the `FeedSpec::PerpStats` branch, with `eras.begin_era::<PerpStatsFeed>(..)`.
- [ ] `pipeline.rs:421`: `packs_live` for `PerpStatsFeed`.
- [ ] `shut_down` (`publisher.rs:1924-1980`), `flush_live`, `flush_expired_live` and `settle_live` (`:2425-2510`) walk the slot.
- [ ] `tests/harness/mod.rs`: the new constructor shape.

**Test** (`tests/perp_stats.rs`, `a_perp_stats_shard_heartbeats_cycles_its_definitions_and_ends_its_session`): one perp-stats shard with two admitted perpetuals, stepped on a `ManualClock` past one `definition_cycle`. Refdata holds both definitions and manifests; mktdata holds heartbeats while idle; shutdown sends the final manifest and then `EndOfSession` on mktdata. Every datagram has magic `0x4450`.

**Mutation:** leave the slot out of `ShardFeeds::tick`. No definition or heartbeat leaves.

Further:
- `shut_down_ends_the_perp_stats_session`, a unit test. Mutation: skip the slot in the teardown's `EndOfSession` phase.
- `a_restart_begins_a_new_perp_stats_era`: a second composition over the same era directory starts both ports at `Sequence Number` 0 with `Reset Count` one higher. Mutation: take `persisted_era::<PerpStatsFeed>` instead of `begin_era`.

---

### 6. The event branch

- [ ] `pipeline.rs`: `send_perp_stats`, over `live_mktdata` (`:1247-1260`), labelled `EgressMessageType::PerpStats`.
- [ ] `publisher.rs`: the `Event::PerpStats` branch of Part 3, Decision 11, steps 1 to 5; no `arrival`; `event_kind` names the variant with its comment. The routing table at `:20-42` gains the row.

**Test** (`tests/perp_stats.rs`, `a_pass_of_twenty_perpetuals_leaves_as_nine_nine_and_two_at_drain`): one payload whose adapter emits twenty `Event::PerpStats`, then `drained`. Mktdata holds three datagrams, of 9, 9 and 2 messages, at `Sequence Number`s 0, 1, 2, every message carrying the payload's fetch time.

**Mutation:** `packs_live` false for `PerpStatsFeed`. Twenty datagrams leave.

Further tests:
- `a_refused_field_publishes_unavailable_and_counts_one_refusal`: a too-precise notional leaves with `day_notional_volume_raw` 0, the other fields as stated, and `refusals().too_precise == 1`. Mutation: drop the message on a field refusal.
- `perp_stats_on_a_process_without_the_feed_are_unroutable_and_order_events_on_a_perp_stats_process_too`. Mutation: route to any shard's pipeline.
- `perp_stats_record_no_latency_arrival`: after a pass, the latency families hold no observation. Mutation: call `arrival` in the branch.
- `an_unknown_instrument_counts_one_refusal_and_sends_nothing`. Mutation: send `PerpStats::unavailable` for it.

---

### 7. The loopback example

- [ ] `examples/loopback_publisher.rs` and `examples/loopback/document.rs`: a `--perp-stats` form, a perp-stats block on its own shard, and a fake adapter that states one pass of a dozen perpetuals from one payload, some values absent.

**Test** (`tests/perp_stats.rs`, `the_loopback_example_publishes_one_full_pass`), over the example's own composition with recording sinks: mktdata holds every perpetual once, in two datagrams; refdata holds their definitions.

**Mutation:** omit the perp-stats block from the example's document. The test sees no `0x30`.

---

### 8. The local judge

- [ ] `dz-recorder-e2e/tests/perp_stats_feed.rs`: the runtime composed over the harness's recording sinks, as `order_feed.rs` composes it; both port roles in one archive; the six rules of Part 3, 3.6, as functions over the decoded archive, each returning its findings.
- [ ] Scenarios: three passes of a dozen perpetuals one poll interval apart, some values absent; an instrument listed between passes; a field refused; an admitted perpetual one response omits, sent with every value unavailable.
- [ ] The recorder crates' counts over the archive: `foreign_magic` or `unknown_type` for every perp-stats message, by the magic asked for.

**Test** (`a_recorded_run_passes_every_rule_of_the_local_judge`): each rule reports no finding and states how many opportunities it judged, above zero.

**Mutation:** in the publisher's branch, state `mark_price_raw` from `oracle_px`. `PS.RELAY` reports it.

Further tests:
- `a_pass_missing_one_perpetual_fails_the_full_pass_rule`: `PS.FULL_PASS` names the instrument and the pass, and the other rules stay clean. Mutation: group passes by datagram instead of by `Source Timestamp`.
- `a_dropped_datagram_renumbered_down_still_fails_the_full_pass_rule`: `PS.FRAMING` clean, `PS.FULL_PASS` reports. Mutation: skip the count against `Instrument Count`.
- `a_spot_definition_fails_the_scope_rule`: a planted definition with `Asset Class` 1. Mutation: drop the asset-class check.

---

### 9. Documents

- [ ] Part 3's "Docs to update" for #272: `publisher.rs:20-42` and `:787-788`, `pipeline.rs:32-46`, `error.rs:126-131`, `definition.rs:116-122`, the `FeedSpec` doc, `rust/publisher/README.md`, `rust/publisher/dz-publisher-metrics/README.md`, `dz-ingress-poll`'s docs, and `BRINGING-UP-A-FEED.md`: the configuration block, the checklist row, and the step 6 exception.
