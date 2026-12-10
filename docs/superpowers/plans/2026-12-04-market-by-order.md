# Market-by-order across the codec, the boundary, the lowering and the runtime: plan

Breaks [the design](../specs/2026-12-04-market-by-order-design.md) into ordered tasks.

## The stack

Eight pull requests on top of the design's own, each based on the one before it:

| Order | Issue | Branch base | Part of the design | Needs from the pull requests below |
|---|---|---|---|---|
| 0 | #250 this design | `main`, which holds the runtime-model stack since #279 merged | all | nothing |
| 1 | #258 the market-by-order codec | #250 | Part 1, Decisions 1 to 5 and 7 | nothing in code |
| 2 | #259 `Liquidation`, end to end on top-of-book | #258 | Part 1, Decision 6 and the `liquidation-v3.bin` vector; Part 2, Decisions 2 and 5 and record kind 6; Part 3, Decision 7 and the `liquidation` label | `dz-edge-mbo`'s `CARRIES`, for the market-by-order datagram test |
| 3 | #260 order events, the batch boundary, the lost book and the order snapshot | #259 | Part 2, Decisions 1 and 3 to 8, record kinds 7 to 10 | #258's constants for the vocabulary tests; #259's `Event::Trade` field and kind 6 |
| 4 | #261 the order lowering and the order snapshot | #260 | Part 3, 3.1 to 3.3; the recorder's counts | #258's messages; #260's events and `RestingOrder`; #259's `liquidation::lower` |
| 5 | #264 the egress labels for market-by-order | #261 | Part 3, 3.9, and 3.3's datagram counts | #258's types, for the port-role mirror; #259's `Liquidation` label; #260's variants, for `event_kind` |
| 6 | #262 market-by-order as a runtime feed | #264 | Part 3, 3.5, 3.6, 3.8, Decisions 6, 9 and 11 | #261's lowering; #264's labels, which `ChannelEgress::push` takes; #260's `batch_boundary`, `book_lost` and `snapshot_orders` |
| 7 | #263 pacing a snapshot across ticks | #262 | Part 3, 3.7 | #262's `DepthPipeline`, `Captured` and owed loop |
| 8 | #265 conformance for market-by-order | #263 | Part 3, 3.10 | the whole path; #263, for the paced cycle scenario |

#259 needs nothing from #258 but one test, and #264 nothing from #261. They are stacked so that each pull request is reviewed against the code it merges onto. #264 lands before #262 because the send path cannot compile without its labels.

## Global constraints

- **"How the parts fit together" in the design overrides any part.** In particular: one liquidation path (lowered from the lowered `Trade`, packed with `push_pair`, sent with `Trade ID` 0 when the trade has none); one batch boundary (channel-wide, on every shard's depth feed, `Batch ID` kept rising per channel by the depth `FeedPipeline`, a stated ID sent as its low 32 bits while they rise); `book_lost` for a channel-wide loss; Part 2's names for the boundary.
- **Vocabulary:** `.github/skills/code-review/GLOSSARY.md` governs identifiers, comments, test names, error messages and commit messages. "Source" is never bare. "Datagram", never "frame": paraphrase a quoted requirement in the glossary's words and keep its citation. A `match` or `select!` branch is a "branch".
- **Every new test fails under a mutation of the code it covers.** Each task names its central test and that test's mutation. The mutation for each further test is found and run during the task, and listed in the pull request.
- **A document and an adapter valid on `main` keep their meaning.** Every existing test stays green without changing what it asserts, except where a task names the change. #259 is the exception the design names: every builder of `Event::Trade` adds `liquidation: None`.
- **No wire change to an existing message.** The goldens in `rust/codec/*/tests/golden.rs` and `rust/publisher/dz-publisher-lowering/tests/golden.rs` do not change.
- **No test sleeps.** Time is a `ManualClock`, a stated `now_ns`, or a paused tokio clock.
- **Public repository.** Addresses in code and tests are RFC 5737 or MCAST-TEST-NET. `scripts/check-public-repo-rules.sh`, `cargo +stable clippy --all-targets` and `cargo test` pass at every commit, and `go test ./...` in each Go module a pull request touches.

## Pull request 1: the market-by-order codec, `dz-edge-mbo` (#258)

**Base:** #250. **Design:** Part 1, Decisions 1 to 5 and 7, and the codec side of "Sequences on the wire".

### Constraints for this pull request

- **New identifiers:** `MarketByOrder`, `MAGIC_MBO`, `OrderAdd`, `OrderCancel`, `OrderExecute`, `SnapshotOrder`, `Side`, `Aggressor`, `CancelReason`, `OrderFlags`, `ExecFlags`, `Feed::SIZES`, `EncodeError::NotCarriedAtSize`, `OrderExecute::UNGROUPED`.
- **No API break outside the codec.** `dz-publisher-lowering`, `dz-publisher-runtime`, `dz-publisher-metrics` and the recorder crates compile with no edit; `dz-publisher-egress` changes one `match` branch. A test changes only where it names the moved module path.
- **No metric change.** `EgressMessageType` gains nothing here.
- **Order.** Task 1 before task 3, which states `SIZES`. Task 2 before task 3, which re-exports the moved types. Task 6 after task 4.

---

### 1. A feed states the size of each Type ID

- [x] `rust/codec/dz-edge-core/src/feed.rs`: the defaulted `const SIZES: &'static [(u8, usize)] = &[];`, documented as in Part 1, Decision 2.
- [x] `src/encode_error.rs`: `NotCarriedAtSize { feed, type_id, size, carried }`.
- [x] `src/datagram.rs`: in `push`, after the `carries` check (`:253-258`) and before `validate`, refuse a Type ID that `F::SIZES` lists at another `M::SIZE`.
- [x] `rust/publisher/dz-publisher-egress/src/error.rs:212`: `NotCarriedAtSize { .. }` maps to `EgressErrorReason::NotCarriedByFeed`.
- [x] `rust/codec/dz-edge-mbp/src/lib.rs`: `MarketByPrice::SIZES` for its fourteen Type IDs, from `market-by-price/spec.md:169-186`.

**Test** (`rust/codec/dz-edge-core/tests/datagram.rs`, `a_type_id_the_feed_carries_at_another_size_is_refused`): a test feed carrying `0x7F` with `SIZES = [(0x7F, 8)]`, and two test messages at `0x7F`, of 8 and 12 bytes. The 8-byte one pushes. The 12-byte one returns `NotCarriedAtSize { type_id: 0x7F, size: 12, carried: 8, .. }` and leaves the builder empty.

**Mutation:** skip the size comparison in `push`. The 12-byte message pushes.

Further tests:
- `a_feed_that_states_no_sizes_checks_type_ids_only`: the existing `TestFeed` pushes both sizes. Mutation: refuse every Type ID when `SIZES` is empty.
- `not_carried_at_size_counts_as_not_carried_by_feed`, a unit test in `dz-publisher-egress/src/error.rs`. Mutation: map it to `MalformedMessage`.
- `market_by_prices_sizes_are_its_specifications_table` (`rust/codec/dz-edge-mbp/tests/wire_layout.rs`): a hand-transcribed list equals `SIZES`, and the keys of `SIZES` equal `CARRIES`. Mutation: state 36 for `0x20`.

---

### 2. The shared depth payloads move to core

- [x] `rust/codec/dz-edge-core/src/instrument_reset.rs` and `snapshot_end.rs`, moved from `rust/codec/dz-edge-mbp/src/instrument_reset.rs` and `snapshot.rs:139-183`, their docs no longer linking `LevelUpdate`. `batch_boundary.rs`, new: `BatchBoundary { batch_id: u32, batch_time_ns: u64 }`, `0x13`, 16, mktdata, at the offsets of `market-by-order/spec.md:468-472`.
- [x] `src/lib.rs` exports the three and the `RESET_*` constants. `src/constants.rs:35-37` and `src/port_role.rs:7-13` say what core now holds.
- [x] `rust/codec/dz-edge-mbp/src/lib.rs`: re-export as in Part 1, Decision 1, at the crate root, and keep `pub mod instrument_reset` re-exporting `InstrumentReset` and the `RESET_*` constants from core, and `snapshot::SnapshotEnd` likewise, so every path `main` exposes still resolves. `snapshot.rs` keeps `SnapshotBegin` and `SnapshotLevel`.
- [x] A compile test names `dz_edge_mbp::instrument_reset::InstrumentReset` and `dz_edge_mbp::snapshot::SnapshotEnd`. Mutation: drop a module re-export, and it fails to compile.

**Test** (`rust/codec/dz-edge-core/tests/depth_messages.rs`, `a_batch_boundary_puts_every_field_where_the_spec_says`): `BatchBoundary { batch_id: 0x0102_0304, batch_time_ns: 0x1112_1314_1516_1718 }` encoded into a `0xFF` buffer: 0 Type `0x13`, 1 Length 16, 4 to 7 `Batch ID`, 8 to 15 `Batch Time`.

**Mutation:** write `batch_id` big-endian. Offset 4 reads `0x04030201`.

Further tests:
- `the_depth_feeds_share_one_type_for_each_shared_payload` (`rust/codec/dz-edge-mbp/tests/wire_layout.rs`): `TypeId::of` is equal for `dz_edge_mbp::InstrumentReset` and `dz_edge_core::InstrumentReset`, and likewise for `SnapshotEnd` and `BatchBoundary`. Mutation: keep a copy of `SnapshotEnd` in `dz-edge-mbp`.
- `a_batch_boundary_round_trips`, and its three framing refusals.
- `top_of_book_refuses_the_depth_payloads`: each of the three returns `NotCarriedByFeed` from a `DatagramBuilder<TopOfBook>`. Mutation: add `0x13` to `TopOfBook::CARRIES`.
- `rust/codec/dz-edge-mbp/tests/golden.rs` still reproduces `snapshot-end-v3.bin` through the re-export.

---

### 3. The crate, its feed and its value sets

- [x] `rust/codec/dz-edge-mbo/Cargo.toml` (dependency `dz-edge-core`; dev-dependencies `dz-edge-tob`, `dz-edge-mbp`, `dz-edge-refdata`, `serde_json`), added to `rust/Cargo.toml` members after `dz-edge-mbp`.
- [x] `src/lib.rs`: `#![forbid(unsafe_code)]`, the crate doc, `MAGIC_MBO`, `MarketByOrder` with `CARRIES` and `SIZES` (Part 1, Decision 3), the private read helpers, and the re-exports of Decision 1.
- [x] `src/vocabulary.rs`: `Side`, `Aggressor`, `CancelReason` (with `or_unknown`), `OrderFlags`, `ExecFlags`, as Part 1, Decision 4 states them.

**Test** (`rust/codec/dz-edge-mbo/tests/wire_layout.rs`, `the_feeds_tables_are_the_specifications`): `MAGIC_MBO == 0x4444`, `NAME == "market-by-order"`, and `CARRIES` and `SIZES` equal lists transcribed by hand from `market-by-order/spec.md:155-172`. The keys of `SIZES` equal `CARRIES`.

**Mutation:** add `0x09` to `CARRIES`.

Further tests, in `rust/codec/dz-edge-mbo/tests/vocabulary.rs`:
- `every_vocabulary_assigns_exactly_its_table`: for each byte, `assigned(byte)` is `Some` exactly for the table's values, and `ALL` lists each once. Mutation: `CancelReason::OTHER = Self(254)`.
- `side_and_aggressor_match_the_other_crates_tables`: `Side::BID.get() == dz_edge_mbp::SIDE_BID`, likewise `ASK`; `Aggressor::UNKNOWN`, `BUY`, `SELL` equal `dz_edge_tob::AGGRESSOR_*`. Mutation: `Aggressor::BUY = Self(0)`.
- `no_named_flag_is_a_reserved_bit`: the union of `OrderFlags::ALL` is `0b0001_1111`, of `ExecFlags::ALL` is `0b0000_0011`. Mutation: `TWAP_CHILD = Self(1 << 5)`.
- `an_unassigned_cancel_reason_reads_as_unknown`: a decoded `7` gives `or_unknown() == UNKNOWN`; `USER_CANCEL.or_unknown() == USER_CANCEL`. Mutation: `or_unknown` returns `self`.

---

### 4. The five messages

- [x] `src/order_add.rs`, `order_cancel.rs`, `order_execute.rs`, `snapshot.rs` (`SnapshotBegin`, `SnapshotOrder`): fields, offsets and roles from Part 1, Decision 3; `encode_into` zeroing each reserved byte; `decode` refusing framing only; `defect` with Decision 5's rules; `validate` refusing what `defect` names; `OrderExecute::UNGROUPED`.
- [x] Doc comments state each field's absent value, or that it has none (Part 1, "Absent values on the wire").

**Test** (`rust/codec/dz-edge-mbo/tests/wire_layout.rs`, `an_order_execute_puts_every_field_where_the_spec_says`): encode an `OrderExecute` with `aggressor = SELL`, `exec_flags = FULL_FILL | SELF_MATCH` and distinct values elsewhere into a `0xFF` buffer. Assert 0 Type `0x12`, 1 Length 56, 4 `Instrument ID`, 8 `Source ID`, 10 `Aggressor Side` = 2, 11 `Exec Flags` = 3, 12 `Per-Instrument Seq`, 16 `Order ID`, 24 `Trade ID`, 32 `Timestamp`, 40 `Exec Price`, 48 `Exec Quantity`.

**Mutation:** write `timestamp_ns` at 24 and `trade_id` at 32. A round trip still passes; this test fails.

Further tests:
- `an_order_add_puts_every_field_where_the_spec_says`, and likewise for `OrderCancel`, `SnapshotBegin` and `SnapshotOrder`.
- `every_reserved_byte_is_written_as_zero_over_a_dirty_buffer`: `OrderAdd` 48 to 51, `OrderCancel` 11, `SnapshotOrder` 18 to 19. Mutation: drop `dst[48..52].fill(0)`.
- `a_non_zero_reserved_byte_decodes_to_the_same_message`. Mutation: refuse a non-zero reserved byte in `OrderCancel::decode`.
- `each_message_round_trips_through_its_own_bytes`, with negative prices; the three framing refusals for each message.
- `an_unassigned_byte_survives_decode_and_is_refused_at_the_push`: `Side` 2, `Aggressor` 3, `CancelReason` 7, an `Order Flags` bit 5, an `Exec Flags` bit 2. Each decodes, `defect()` names it, and `DatagramBuilder::<MarketByOrder>::push` returns `MalformedMessage`. Mutation: `OrderAdd::defect` skips the side check.
- `a_delta_numbered_zero_is_refused_at_the_push`. Mutation: drop the check from `OrderCancel::defect`.
- `the_messages_carry_the_port_roles_the_spec_gives_them` and `no_message_stamps_a_channel_id_over_its_own_body`, after `rust/codec/dz-edge-mbp/tests/wire_layout.rs:299-334`.

---

### 5. Datagrams of this feed

- [x] `rust/codec/dz-edge-mbo/tests/datagram.rs`, after `rust/codec/dz-edge-mbp/tests/datagram.rs`.

**Test** (`a_market_by_price_snapshot_begin_is_refused_by_a_market_by_order_datagram`): a `DatagramBuilder<MarketByOrder>` on snapshot. `dz_edge_mbp::SnapshotBegin` returns `NotCarriedAtSize { feed: "market-by-order", type_id: 0x20, size: 40, carried: 36 }`. `dz_edge_mbo::SnapshotBegin` pushes.

**Mutation:** give `MarketByOrder` no `SIZES`. The 40-byte message pushes.

Further tests:
- `a_mktdata_datagram_walks_back_message_for_message`: an `OrderAdd`, an `OrderExecute`, a `dz_edge_tob::Trade`, an `OrderCancel`, an `InstrumentReset` and a `BatchBoundary` walk back in order with `Flags` 0.
- `a_snapshot_datagram_walks_back_begin_orders_and_end`, each with `Flags` bit 0.
- `messages_this_feed_does_not_carry_are_refused`: `Quote`, `StrikeInterval`, `LevelUpdate`, `BookClear`, `SnapshotLevel`. Mutation: add `0x09` to `CARRIES`.
- `a_snapshot_message_is_refused_on_mktdata` and `an_order_message_is_refused_on_snapshot`.
- `another_feeds_magic_refuses_this_feeds_datagram`: `Datagram::decode` with `MAGIC_MBP` returns `MagicMismatch`.

---

### 6. Golden vectors in both languages

- [x] `rust/codec/dz-edge-mbo/tests/generate_golden.rs`, `#[ignore]`d: writes the seven #258 files of Part 1, Decision 7 field by field from the spec's tables with its own little-endian writer, `Flags` from the port role. It never calls `encode_into`.
- [x] Canonical values, distinct within each message; `Trade ID`, `Instrument ID` and `Source ID` shared with `trade-v3.bin`:

| File | Values |
|---|---|
| `order-add-v3.bin` | `instrument_id` 1, `source_id` 2, `side` 1 (ask), `order_flags` 9 (post-only, stop), `per_instrument_seq` 4244, `order_id` 5000000001, `enter_timestamp_ns` 1700000000000000006, `price_raw` 10000500, `qty_raw` 7250 |
| `order-cancel-v3.bin` | 1, 2, `reason` 3 (self-trade), `per_instrument_seq` 4245, `order_id` 5000000002, `timestamp_ns` 1700000000000000007 |
| `order-execute-v3.bin` | 1, 2, `aggressor` 1 (buy, as `trade-v3.bin`'s aggressor), `exec_flags` 3 (full-fill, self-match), `per_instrument_seq` 4246, `order_id` 5000000001, `trade_id` 987654321, `timestamp_ns` 1700000000000000008, `exec_price_raw` 10000000, `exec_qty_raw` 500 |
| `batch-boundary-v3.bin` | `batch_id` 123456, `batch_time_ns` 1700000000000000009 |
| `instrument-reset-v3.bin` | `instrument_id` 1, `reason` 3 (upstream gap), `new_anchor_seq` 918273700, `timestamp_ns` 1700000000000000010 |
| `snapshot-begin-market-by-order-v3.bin` | `instrument_id` 1, `anchor_seq` 918273645, `total_orders` 2, `snapshot_id` 78, `last_instrument_seq` 4243, `timestamp_ns` 1700000000000000011 |
| `snapshot-order-v3.bin` | `snapshot_id` 78, `order_id` 5000000003, `side` 0 (bid), `order_flags` 20 (hidden, TWAP child), `enter_timestamp_ns` 1700000000000000012, `price_raw` 9999500, `qty_raw` 12500 |

Each vector is one message transcribed from the spec's table. Together they do not describe one fill: the execute's price and quantity are not the add's.

- [x] `testdata/golden/manifest.json`: seven entries with `feed`, `flags_on_wire` (1 for the two snapshot files), and `spec_revision` naming edge-feed-spec `79b2ed8`, market-by-order `3.4.0`.
- [x] `rust/codec/dz-edge-mbo/tests/golden.rs`, on the shape of `rust/codec/dz-edge-mbp/tests/golden.rs`: the encoder reproduces each file through `on_the_wire`; the decoder reads each back; each length is its size; the snapshot flag as the role requires; `manifest_states` both ways.
- [x] `go/marketbyorder-parser/golden_test.go`: seven `goldenVectors` entries and `TestGoldenOrderAdd`, `TestGoldenOrderCancel`, `TestGoldenOrderExecute`, `TestGoldenBatchBoundary`, `TestGoldenInstrumentReset`, `TestGoldenSnapshotBeginMarketByOrder`, `TestGoldenSnapshotOrder`. The header at `:13-41` gives the new count.
- [x] `go/marketbyprice-parser/golden_test.go`: entries and cases for `batch-boundary-v3.bin` and `instrument-reset-v3.bin`; the five files only market-by-order carries go in `goldenVectorsReadElsewhere` (`:574-576`), each naming its `go/marketbyorder-parser` test.

**Test** (`go/marketbyorder-parser/golden_test.go`, `TestGoldenOrderExecute`): the header is `0x12`, 56, flags 0, and every field equals the manifest's.

**Mutation:** in `ParseOrderExecute`, read `TradeID` from `buf[28:36]` and `Timestamp` from `buf[20:28]` (`marketbyorder_wire.go:375-391`). The Go decoder disagrees with bytes written from the spec.

Further tests:
- `the_encoder_reproduces_every_golden_vector` (Rust). Mutation: task 4's offset swap.
- `every_snapshot_vector_carries_the_flag_its_port_requires`. Mutation: the generator writes `Flags` 0 for `snapshot-order-v3.bin`.
- `TestGoldenManifestHasNoVectorNobodyReads` (market-by-price). Mutation: drop `order-add-v3.bin` from `goldenVectorsReadElsewhere`.
- `TestGoldenManifestStatesWhatTheseCasesAssert` in both parsers, and `the_manifest_states_every_canonical_value` in `dz-edge-mbo`. Mutation: change `per_instrument_seq` in the manifest's `order-add-v3.bin` entry.

---

### 7. Docs

- [x] `rust/codec/dz-edge-mbo/README.md`, new.
- [x] `rust/codec/README.md`, `rust/codec/dz-edge-mbp/README.md` and `src/lib.rs:10-14`, `rust/codec/dz-edge-core/src/constants.rs:35-37` and `src/port_role.rs:7-13`, `rust/publisher/README.md:104`, `README.md:41-46`, `RELEASING.md:60`, `testdata/golden/README.md`, and the two Go test headers, as Part 1's "Docs to update" lists, leaving `Liquidation` to #259.

## Pull request 2: `Liquidation`, end to end on top-of-book (#259)

**Base:** #258. **Design:** "One liquidation path"; Part 1, Decision 6 and the `liquidation-v3.bin` row of Decision 7; Part 2, Decision 2, the liquidation row of Decision 5, record kind 6 and the liquidation vocabulary test; Part 3, Decision 7 and the `liquidation` label of Decision 14.

### Constraints for this pull request

- **This pull request breaks every place that builds an `Event::Trade`, outside this repository too.** Every construction, and every destructure without `..`, adds `liquidation`. In the workspace that is 14 files, listed in task 4. The pull request description and the release's tag message say so, with `venue_update_id` (#219) as the precedent.
- **New identifiers:** in `dz-edge-tob`, `Liquidation`, `LiquidationFlags`, `LiquidatedSide`, `LiquidationMethod`, `LIQUIDATED_USER_LEN`; in `dz-adapter-core`, `Liquidation`, `LiquidatedSide`, `LiquidationMethod`; `KIND_TRADE_LIQUIDATION`; `pack_mktdata_pair`; `EgressMessageType::Liquidation`.
- **A trade with no liquidation keeps its bytes**, on top-of-book and market-by-price, inline and threaded, and a `KIND_TRADE` record is written byte for byte as before. Tests change only where a struct literal gains `liquidation: None` or a call gains the `None` argument.
- **No market-by-order routing.** That is #262.
- **No decoder is added to a Go parser.** Only test files and the manifest change on the Go side.
- **Order.** Tasks 1 to 3 (the codec) first. Task 4 is the compile break. Until task 9, the publisher's and the re-lowering's `Trade` branches bind `liquidation` and pass it nowhere, each with a line naming the task that lowers it; no commit on `main` drops a liquidation silently, because both land in this pull request. The re-lowering keeps ignoring it after task 9: its wire walk does not decode `0x08` (design, "The recorder counts what it does not decode"), and its comment says so. Task 10 lands last but for the docs.

---

### 1. The message

- [x] `rust/codec/dz-edge-tob/src/liquidation.rs`: the types of Part 1, Decision 6. `AppMessage` with `TYPE_ID = 0x08`, `SIZE = 48`, `PORT_ROLES = [Mktdata]`, empty `stamp_channel_id`; `encode_into` at the offsets of `top-of-book/spec.md:319-326`.
- [x] `decode` refuses framing only and keeps the flags and method bytes whole. `defect` names a `Method` outside its table; `validate` refuses what `defect` names.
- [x] `annotates(&Trade)`: equal `trade_id`, `instrument_id` and `source_id`.
- [x] `src/lib.rs`: `pub mod liquidation;` and the exports. Remove the note at `lib.rs:30-34`.

**Test** (`rust/codec/dz-edge-tob/tests/wire_layout.rs`, `liquidation_fields_land_at_their_spec_offsets`): encode a sample with `flags = LiquidationFlags::new(LiquidatedSide::Short, true)`, `method = BACKSTOP`, distinct values elsewhere and `liquidated_user` bytes `1..=20`, into a `0xFF` buffer. Assert 0 Type `0x08`, 1 Length 48, 4 `Instrument ID`, 8 `Source ID`, 10 `Liquidation Flags` = `0b11`, 11 `Method` = 1, 12 `Trade ID`, 20 `Mark Price`, 28 `Liquidated User`.

**Mutation:** write `method` at offset 10 and `flags` at 11.

Further tests:
- `a_liquidation_round_trips_through_its_own_bytes`, with a negative `mark_price`.
- `liquidation_decode_rejects_a_short_buffer`, `_another_type_id`, `_a_declared_length_that_is_not_48`.
- `the_liquidated_side_is_bit_zero_and_adl_is_bit_one`: `new(Long, false)` is 0, `new(Short, false)` is 1, `new(Long, true)` is 2, and each reads back.
- `flag_bits_two_to_seven_survive_decode_and_are_not_a_defect`: flags `0xFD` decode, `get()` is `0xFD`, `defect()` is `None`. Mutation: mask the byte to bits 0 and 1 on decode.
- `an_unlisted_method_decodes_and_is_refused_at_the_push`: method `7` decodes, `defect()` names it, `DatagramBuilder::<TopOfBook>::push` returns `MalformedMessage`. Mutation: `validate` returns `Ok`.
- `the_method_table_is_the_specifications`: `assigned(byte)` is `Some` exactly for 0, 1 and `0xFF`.
- `annotates_needs_the_trade_id_the_instrument_and_the_engine`: each of the three changed alone makes it `false`.
- `a_liquidation_is_refused_on_the_refdata_role`.

---

### 2. The pair in one datagram, on each feed's table

- [x] `rust/codec/dz-edge-tob/tests/datagram.rs`, new.
- [x] `rust/codec/dz-edge-mbo/tests/datagram.rs`: the pair on market-by-order.
- [x] `rust/publisher/dz-publisher-lowering/tests/feed_membership.rs:203-237`: `dz_edge_tob::Liquidation::TYPE_ID` joins the "every type this workspace encodes" loops for top-of-book and market-by-price.

**Test** (`rust/codec/dz-edge-tob/tests/datagram.rs`, `a_trade_and_its_liquidation_go_into_one_datagram_or_neither`): a `DatagramBuilder<TopOfBook>` on mktdata filled with `Quote`s until `remaining()` is at least 52 and below 100. `push_pair(&trade, &liquidation)` returns `DatagramFull`, and `remaining()` and the message count are unchanged. On a fresh builder the pair pushes; the datagram walks back to a `Trade` and then a `Liquidation`, and `liquidation.annotates(&trade)`.

**Mutation:** in `DatagramBuilder::push_pair` (`rust/codec/dz-edge-core/src/datagram.rs:295-301`), drop the truncation on refusal. The `Trade` stays in the full datagram alone.

Further tests:
- `a_trade_and_its_liquidation_walk_back_from_a_market_by_order_datagram` (`dz-edge-mbo`), through `push_pair`, with `Flags` 0. Mutation: drop `0x08` from `MarketByOrder::CARRIES`.
- `feed_membership.rs` stays green with the new entries. Mutation: drop `0x08` from `MarketByPrice::CARRIES`.

---

### 3. The golden vector

- [x] `rust/codec/dz-edge-tob/tests/generate_golden.rs`, `#[ignore]`d, writes `testdata/golden/liquidation-v3.bin` field by field from `top-of-book/spec.md:319-326` with its own little-endian writer. It never calls `encode_into`.
- [x] Canonical values: `instrument_id` 1, `source_id` 2, flags `0b11` (short liquidated, ADL), `method` 1 (backstop), `trade_id` 987654321, `mark_price` 10000250, `liquidated_user` `0x0102030405060708090a0b0c0d0e0f1011121314`. `Trade ID`, `Instrument ID` and `Source ID` are `trade-v3.bin`'s.
- [x] `testdata/golden/manifest.json`: an entry with `flags_on_wire` 0, `liquidated_user` as that hex string, and `spec_revision` naming edge-feed-spec `79b2ed8`, top-of-book `3.3.0`.
- [x] `rust/codec/dz-edge-tob/tests/golden.rs`: `canonical_liquidation`; the encoder reproduces the file; the decoder reads it back; length 48; `manifest_states` with the hex string as a text row (`golden.rs:162-216`); `canonical_liquidation().annotates(&canonical_trade())`.
- [x] `go/marketbyprice-parser/golden_test.go`: a `goldenVectors` entry and `TestGoldenLiquidation`, decoding with `ParseLiquidation` (`marketbyprice_wire.go:472`) and comparing `liquidated_user` as `"0x" + hex.EncodeToString`.

**Test** (`go/marketbyprice-parser/golden_test.go`, `TestGoldenLiquidation`): the header is `0x08`, 48, flags 0, and every field equals the manifest's.

**Mutation:** in `ParseLiquidation`, read `TradeID` from `buf[16:24]`. The Go decoder disagrees with bytes the Rust generator wrote from the spec.

Further tests:
- `the_encoder_reproduces_every_golden_vector` covers the new file. Mutation: encode `trade_id` big-endian.
- `TestGoldenManifestStatesWhatTheseCasesAssert` and `TestGoldenManifestHasNoVectorNobodyReads`. Mutation: drop `liquidated_user` from the manifest entry.

---

### 4. `Liquidation` and the field on `Event::Trade`

- [x] `dz-adapter-core/src/event.rs`: `Liquidation<'a>`, `LiquidatedSide`, `LiquidationMethod` (default `Unknown`), and `Event::Trade { .., liquidation: Option<Liquidation<'a>> }`, per Part 2, Decision 2. The field's doc states the trade-ID rule and that `None` publishes what a trade publishes today.
- [x] `src/lib.rs`: re-export the three types; a "What breaks an implementor" entry beside `list_on`'s (`lib.rs:89-98`).
- [x] State `liquidation: None` in each of the 14 files: `dz-adapter-core/tests/adapter_is_usable.rs`, `dz-adapter-core/tests/threaded.rs`, `dz-adapter-uds/src/record.rs`, `dz-adapter-uds/examples/write_records.rs`, `dz-adapter-uds/tests/lossless_through_the_lowering.rs`, `dz-ingress-core/tests/driver.rs`, `dz-publisher-runtime/src/publisher.rs`, `dz-publisher-runtime/examples/loopback_publisher.rs`, `dz-publisher-runtime/tests/harness/mod.rs`, `dz-publisher-runtime/tests/threaded.rs`, `dz-publisher-runtime/tests/threaded_packing.rs`, `dz-recorder-relower/src/relower.rs`, `dz-recorder-relower/tests/common/mod.rs`, `dz-recorder-venue/tests/common/mod.rs`. In `publisher.rs:2400-2410` and `relower.rs:601-610` the destructure binds `liquidation`.

**Test** (`dz-adapter-core/tests/wire_vocabularies.rs`, `liquidation_method_and_flags_match_the_top_of_book_table`): `Market`, `Backstop` and `Unknown` against task 1's method constants (0, 1, 255); `LiquidatedSide::Short` against flag bit 0 and the ADL flag against bit 1, each one bit, not overlapping.

**Mutation:** change task 1's `BACKSTOP` to 2. The transcribed table no longer matches.

Further: `liquidation_method_defaults_to_unknown` in `event.rs`. Mutation: move `#[default]` to `Market`.

---

### 5. `carried()` takes a liquidation with its trade

- [x] `dz-adapter-core/src/threaded.rs:362-374`: the text check covers `liquidation.mark_px`. The doc at `:325-336` says a liquidation crosses with its trade.

**Test** (`dz-adapter-core/tests/threaded.rs`, `push_carries_a_liquidation_with_its_trade_and_refuses_a_text_mark_price`): a trade with `liquidation: Some(..)` and a fixed mark price is carried, `Ok(instrument)`. With `mark_px: Some(Scalar::text("1.0"))` it is `Err(ParseError::Schema { .. })`.

**Mutation:** drop the `mark_px` check from `carried()`.

Further: through `Inline::on_payload`, a decoder that pushes one liquidation trade under `Order::Identity(7)` reaches `on_decoded` once, with the liquidation intact. That pins that the pair is never two events on the queue.

---

### 6. The record kind for a liquidation trade

- [x] `dz-adapter-uds/src/record.rs`: `KIND_TRADE_LIQUIDATION = 6`, its reader and writer, per Part 2, "The UDS record kinds". A side, ADL byte or method outside its range is `Malformed`.
- [x] `RecordWriter::write` picks `KIND_TRADE` or kind 6 on `liquidation`, as it picks between the two quote kinds (`record.rs:438-441`).

**Test** (`dz-adapter-uds/tests/lossless_through_the_lowering.rs`, `a_trade_with_a_liquidation_round_trips_and_a_plain_trade_keeps_its_bytes`): a trade with a liquidation, every field set, decodes equal to what was written. A plain trade's record equals a byte vector pinned before this change.

**Mutation:** write a liquidation trade under `KIND_TRADE` without its tail. The decoded trade has `liquidation: None`.

Further: `a_liquidated_side_of_two_is_malformed`.

---

### 7. Lowering the liquidation

- [x] `dz-publisher-lowering/src/liquidation.rs`: `pub(crate) fn lower(instruments, instrument, trade: &Trade, liquidation)`, per Part 3, Decision 7. `Instrument ID`, `Source ID` and `Trade ID` from `trade`; `Mark Price` through `price_for` as `mark_price`, `None` as 0; `user: None` as twenty zero bytes; flags and method through exhaustive functions, `Unknown` as `0xFF`.
- [x] `Lowering::lower_liquidation` and `DepthLowering::lower_liquidation` call it.
- [x] `tests/golden.rs`: the `lowered_from` assertion for `liquidation-v3.bin`.

**Test** (`dz-publisher-lowering/tests/liquidation.rs`, `a_liquidation_carries_its_trades_join_key`): lower a trade with `trade_id: Some(42)`, then its liquidation. `Trade ID`, `Instrument ID` and `Source ID` equal the trade's. A trade with `trade_id: None` gives a liquidation with `Trade ID` 0, and it is not refused.

**Mutation:** write `Trade ID` 0 in `liquidation::lower` instead of copying the trade's.

Further tests:
- `a_mark_price_the_exponent_cannot_state_is_refused_by_name`: `Scale { field: "mark_price", .. }` with reason `too_precise`. Mutation: name it `trade_price`.
- `absent_mark_price_account_and_method_lower_to_the_wire_absent_values`: 0, twenty zero bytes, `0xFF`. Mutation: write `LiquidationMethod::MARKET` for `Unknown`.

---

### 8. The pair on the send path

- [x] `dz-publisher-runtime/src/pipeline.rs`: `send_trade(&mut self, trade, liquidation: Option<&Liquidation>, ..)`; `pack_mktdata_pair`, as `pack_mktdata` (`pipeline.rs:931-952`) over `ChannelEgress::push_pair`. A path that does not pack pushes the pair and flushes.
- [x] Every caller of `send_trade` passes `None` until task 9.

**Test** (`dz-publisher-runtime/tests/liquidation.rs`, `a_trade_and_its_liquidation_never_divide_at_a_datagram_boundary`): a market-by-price harness. Pack levels until the open mktdata datagram has room for a `Trade` (52) and not for the pair (100). Send the pair. The first datagram ends with the last level; the second starts with the `Trade`, then the `Liquidation`.

**Mutation:** in `pack_mktdata_pair`, call `push` twice. The `Trade` ends the first datagram and the `Liquidation` starts the second.

Further: `on_inline_top_of_book_the_pair_is_its_own_datagram`. Mutation: flush between the two pushes.

---

### 9. The publisher's trade branch and the label

- [x] `publisher.rs:2400-2510`: lower the trade; if it is lowered and the event states a liquidation, lower it; send the pair, or the trade alone, on every feed of the shard that carries the trade. A refused trade drops both and records one refusal. A refused liquidation sends the trade alone and records its refusal.
- [x] `dz-publisher-metrics/src/labels.rs`: `EgressMessageType::Liquidation` (`liquidation`, mktdata), its line in `port_roles_match_the_codec` (`:650-689`), `ALL` at 14. `tests/normative_names.rs` and `tests/precreated_at_startup.rs` take the new pre-created zero series.

**Test** (`dz-publisher-runtime/tests/liquidation.rs`, `a_liquidation_that_cannot_be_stated_leaves_its_trade_on_the_wire`): a harness with top-of-book and market-by-price on one shard. A trade whose liquidation's mark price is too precise. Each feed's mktdata holds the trade and no `0x08`, and `refusals().too_precise == 1`.

**Mutation:** drop the trade when the liquidation refuses. Neither feed holds the trade.

Further tests:
- `a_trade_that_is_not_a_liquidation_produces_todays_bytes`: equal to a fixture captured at the base. Mutation: always pack through `pack_mktdata_pair` with a zeroed liquidation.
- `the_pair_is_identical_on_both_feeds_of_a_shard`. Mutation: lower the liquidation per feed with a different method byte on one.
- `a_refused_trade_counts_one_refusal`. Mutation: record the liquidation's refusal too.
- `port_roles_match_the_codec`, extended. Mutation: give `Liquidation` the refdata role.

---

### 10. Loopback and conformance

- [x] `dz-recorder-e2e`: in the existing top-of-book loopback suite, a trade with a liquidation.

**Test** (`a_trade_and_its_liquidation_arrive_in_one_datagram_joined_on_trade_id`): decoding the capture, the `Liquidation` and its `Trade` share one datagram and one `Trade ID`. Behind `conformance`, the archive passes `-feed tob`.

**Mutation:** route the liquidation through `send_trade`'s single-message path. They land in two datagrams.

---

### 11. Docs

- [x] `rust/codec/dz-edge-tob/README.md`: the table gains `Liquidation`, `0x08`, 48 bytes, mktdata, and one paragraph on the pair rule and `push_pair`. `rust/codec/README.md:8`: the `dz-edge-tob` row gains it.
- [x] `testdata/golden/README.md`: the row; provenance and "who reads what" name `go/marketbyprice-parser` as its one Go reader.
- [x] `event.rs`, `threaded.rs`, `record.rs`, `pipeline.rs:32-46`, `publisher.rs:20-42`: as the design's "Docs to update" lists for the liquidation.
- [x] `BRINGING-UP-A-FEED.md`, "1. Implement the adapter": a venue that reports forced trades states `liquidation`, with its `trade_id`; one that learns of it after the trade holds the trade.

### Review fixes

- [x] The rollout order for kind 6, per Part 2, "The UDS record kinds": publishers upgrade before any writer emits it, because an old reader drops the whole trade. `record.rs` states it at the kind, and the pull request and the release's tag message say so.
- [x] `UdsAdapter::on_payload` counts a record it skips for an unknown kind or version, on `upstream_message` under a label of its own, if that needs no new sink method. Test and mutation. If it needs a public API change, it is not made, and the pull request says why.

## Pull request 3: order events, the batch boundary, the lost book and the order snapshot (#260)

**Base:** #259. **Design:** Part 2, Decisions 1 and 3 to 8, record kinds 7 to 10.

### Constraints for this pull request

- **New identifiers:** `OrderFlags`, `CancelReason`, `ExecFlags`, `OrderSnapshotSink`, `RestingOrder`, `snapshot_orders`, `batch_boundary`, `book_lost`, `Record`, `write_batch_boundary`, and the four `KIND_*` constants.
- **No lowering.** Until #262 the publisher counts an order event as unroutable (`publisher.rs:2620-2623`) and takes the defaults for `batch_boundary` and `book_lost`; the re-lowering counts an order event as not lowerable. Nothing on the wire changes.
- **A method added to `EventSink` or `Adapter` is added to every forwarder in the same commit** (`run.rs:1860-1866`), as Part 2, Decision 7 lists. `SharedSink` forwards `batch_boundary` and `book_lost` here, but their tests land in #262: before then the publisher behind it does nothing a test could observe.
- **An adapter valid on the base keeps compiling and keeps its meaning.** The exception is the `decode` callers in `tests/lossless_through_the_lowering.rs`, which match `Record::Event` (task 6). `decode`'s new return type is a break the pull request names.
- **Allocation.** If the runtime-model plan's follow-up A (`dz-adapter-check`) has landed, task 5 adds the two snapshot steps of Part 2, Decision 6. If not, they go in that follow-up's issue text.

---

### 1. The order events and their qualifiers

- [x] `dz-adapter-core/src/event.rs`: `OrderFlags` (with `NONE`), `CancelReason` (default `Unknown`), `ExecFlags` (with `NONE`), and `Event::OrderAdd`, `OrderCancel`, `OrderExecute`, per Part 2, Decision 1. Each variant's doc names the fields a venue may leave unstated and what that publishes. The note at `:17-22` says the variants are here.
- [x] `src/lib.rs:128`: re-export the three types.
- [x] `Cargo.toml`: `dz-edge-mbo` as a dev-dependency.
- [x] `tests/wire_vocabularies.rs`: `assert_distinct_and_dense_below(table, named, what)`.

**Test** (`tests/wire_vocabularies.rs`, `cancel_reason_matches_the_market_by_order_table`): the eight variants against `dz_edge_mbo::CancelReason`'s constants: 0 to 6 dense in the wire's order, and `Other` at 255.

**Mutation:** renumber `dz_edge_mbo::CancelReason::SIBLING_FILLED` to 7. The table is no longer dense below its named value.

Further: `side_matches_the_market_by_order_table`, `aggressor_matches_the_market_by_order_table`, `the_five_order_qualifiers_are_the_five_wire_bits`, `the_two_execution_qualifiers_are_the_two_wire_bits`. In `event.rs`: `cancel_reason_defaults_to_unknown` and `order_and_exec_flags_default_to_none`, which fail if a default moves.

---

### 2. `carried()` refuses order events

- [x] `dz-adapter-core/src/threaded.rs:375-377`: the three order variants return `ParseError::schema("the threaded model carries no order events: an order event is a delta")`. The module note (`:41-49`), `DecodedSink::push` (`:256-261`) and `carried`'s doc (`:325-336`) name them.

**Test** (`tests/threaded.rs`, `an_order_event_is_refused_at_push_and_never_reaches_on_decoded`): the `Fixture` decoder gains a kind `a`, an order add. Through `Inline::on_payload`, the payload `a:1:1:100 q:1:2:100` returns `Err(ParseError::Schema { .. })`, and `on_decoded` sees the quote and nothing else.

**Mutation:** return `Ok(instrument)` for `OrderAdd` in `carried()`. `on_decoded` sees two events.

Further: `push_carries_quotes_and_trades_with_fixed_scalars_only` (`tests/threaded.rs:185`) adds the three variants to its refused list.

---

### 3. `EventSink::batch_boundary`, and every forwarder of it

- [x] `dz-adapter-core/src/sink.rs`: `batch_boundary(&mut self, batch_id: Option<u64>, batch_ts_ns: u64)`, defaulted, after `event`, with Part 2, Decision 3's doc: what a batch is, that it spans every instrument and shard, the three places it may be stated, `None` and 0, `Some` always or `None` always, and that a batching venue must state it for market-by-price.
- [x] `adapter.rs:337-345`: the `on_tick` sink table gains the `batch_boundary` row.
- [x] Forward it, written out: `PayloadSink` (`dz-ingress-core/src/driver.rs:327-352`), `SharedSink` (`run.rs:1867-1887`), `TickSink` (`run.rs:1925-1946`), `Applied` (`dz-publisher-runtime/src/threaded.rs:675-703`), `TickCollector` (`relower.rs:388-395`). `QueueSink` (`threaded.rs:378-394`): written out as a no-op, with the line its `event` has.

**Test** (`dz-ingress-core/tests/driver.rs`, `a_batch_boundary_stated_in_a_payload_reaches_the_runtime_after_its_events`): an adapter emits two quotes, then states `batch_boundary(Some(9), 5)`, for one payload. `RecordingEvents` records, in order: the scope, two events, the boundary with `(Some(9), 5)`, the closed scope.

**Mutation:** delete `PayloadSink::batch_boundary`. The default answers and the recording holds no boundary.

Further:
- `run.rs`, `a_tick_sink_forwards_a_batch_boundary`: `Calls` records it through `TickSink`. Mutation: an empty `TickSink::batch_boundary`.
- `dz-publisher-runtime/src/threaded.rs` tests, `on_decoded_may_state_a_batch_boundary`, through `Applied`. Mutation: an empty `Applied::batch_boundary`.
- `tests/adapter_is_usable.rs`, `a_sink_that_ignores_batch_boundaries_still_compiles`.

---

### 4. `EventSink::book_lost`, and every forwarder of it

- [x] `dz-adapter-core/src/sink.rs`: `book_lost(&mut self, reason: Desync)`, defaulted, after `desynchronised`, with Part 2, Decision 8's doc: every instrument on every shard, and what the runtime does (ends the session; the restart is a new era).
- [x] `adapter.rs:337-345`: the `on_tick` sink table gains the `book_lost` row.
- [x] Forward it, written out, on the same forwarders as task 3: `PayloadSink`, `SharedSink`, `TickSink`, `Applied`, `TickCollector`; `QueueSink` as a no-op. `Fold` (`dz-recorder-venue/src/derive.rs:716`) writes it out as a no-op beside its `desynchronised`.

**Test** (`dz-ingress-core/tests/driver.rs`, `a_lost_book_stated_in_a_payload_reaches_the_runtime`): an adapter states `book_lost(Desync::UpstreamGap)` from `on_payload`. `RecordingEvents` records it with its reason, inside the payload's scope.

**Mutation:** delete `PayloadSink::book_lost`. The default answers and the recording holds nothing.

Further:
- `run.rs`, `a_tick_sink_forwards_a_lost_book`. Mutation: an empty `TickSink::book_lost`.
- `dz-publisher-runtime/src/threaded.rs` tests, `on_decoded_may_state_a_lost_book`. Mutation: an empty `Applied::book_lost`.
- `tests/adapter_is_usable.rs`, `a_sink_that_ignores_a_lost_book_still_compiles`.

---

### 5. The order snapshot pull, and every forwarder of it

- [x] `dz-adapter-core/src/sink.rs`: `OrderSnapshotSink` and `RestingOrder`, per Part 2, Decision 4.
- [x] `src/adapter.rs`: `snapshot_orders`, defaulted to refuse with `AdapterError::Internal`. Its doc states the three capture rules, the framing table, and the answer for an adapter that publishes both depth feeds. `snapshot`'s doc (`:570-604`) gains the as-emitted rule.
- [x] `src/lib.rs:134`: re-export `OrderSnapshotSink` and `RestingOrder`.
- [x] Forward it, written out: `SharedAdapter` (`run.rs:1990-2062`), `ConnectionAdapter` (`threaded.rs:260-324`), `ThreadedAsInline` (`registry.rs:301-355`). The first two say they are never called, as their `on_tick` does.

**Test** (`dz-venue-composition/src/registry.rs` tests, `a_threaded_venues_inline_handle_forwards_the_order_snapshot`): `Venue::threaded` over an adapter whose `snapshot_orders` writes two orders. `venue.adapter.snapshot_orders(instrument, &mut sink)` returns `Ok(())` and the sink holds both, in order.

**Mutation:** delete `ThreadedAsInline::snapshot_orders`. The test sees `Err(AdapterError::Internal { .. })`.

Further:
- `run.rs`, `the_delegate_forwards_the_order_snapshot`, in the shape of `the_delegate_forwards_the_tick` (`run.rs:2836`). Mutation: delete `SharedAdapter::snapshot_orders`.
- `tests/adapter_is_usable.rs`, `an_adapter_with_no_order_book_refuses_an_order_snapshot`. Mutation: the default returns `Ok(())`.

---

### 6. The record kinds for order events and the boundary

- [x] `dz-adapter-uds/src/record.rs`: kinds 7 to 10, per Part 2, "The UDS record kinds". `decode` reads the kind, then the symbol only for a kind that names an instrument, and returns `Result<Option<Record<'a>>, RecordError>`. `Record` is `#[non_exhaustive]`. An order or exec flags byte with an undefined bit, and a reason beyond 7, are `Malformed`.
- [x] `RecordWriter::write` covers the three order variants; `write_batch_boundary` is new.
- [x] `src/lib.rs:213-227`: `Record::Event(event)` goes to `out.event`, `Record::BatchBoundary { .. }` to `out.batch_boundary`. Re-export `Record`.
- [x] `tests/lossless_through_the_lowering.rs`: the four `decode` callers match `Record::Event`.

**Test** (`tests/lossless_through_the_lowering.rs`, `every_order_event_and_a_batch_boundary_round_trip`): one record of each order variant, every field set and both scalar shapes, and a boundary with `Some(id)` and one with `None`. Each decodes equal to what was written.

**Mutation:** read the symbol before dispatching on the kind, as `record.rs:334-338` does today. The boundary record decodes as `Malformed`.

Further:
- `a_boundary_record_reaches_the_sink_as_a_boundary`: `UdsAdapter::on_payload` over an order add, a cancel and a boundary hands a recording sink two events and one `batch_boundary`. Mutation: drop `Record::BatchBoundary` in `on_payload`.
- `an_order_flags_byte_with_an_undefined_bit_is_malformed`.

---

### 7. The venue derivation folds no order event

- [x] `dz-recorder-venue/src/derive.rs:888-892`: the `_` branch's comment says order events are counted and not folded, and why (Part 2, Decision 7).
- [x] `relower.rs:656-659` and `publisher.rs:2620-2622`: the comments say the publisher's order branches arrive with #262 and the re-lowering's are a follow-up.

**Test** (`dz-recorder-venue/tests/published_object.rs`, `an_order_event_moves_no_top_of_book_row`): an adapter emits a quote, then an `OrderAdd` at a better bid, in one message. The object holds one top-of-book row, from the quote, and counts two events.

**Mutation:** fold an `OrderAdd`'s price and quantity into `bids` in `Fold::event`. A second row appears at the better bid.

---

### 8. An order-book adapter through the public boundary

- [x] `dz-adapter-core/tests/order_book.rs`: a test adapter, using only public items, that holds an order book and a block. On a payload it holds the block's rows and applies nothing. On a tick past the grace, it applies the block, emits an `OrderAdd`, an `OrderExecute` with `trade_id` and its `Event::Trade`, and an `OrderCancel`, then states `batch_boundary(Some(block), block_ts)`. Its `snapshot_orders` writes the book it has emitted.

**Test** (`a_block_held_to_its_grace_is_emitted_with_its_boundary_and_snapshotted_as_emitted`): after the payload and before the grace, the sink holds nothing and `snapshot_orders` writes earlier blocks' orders only. After the tick, the sink holds the four events, then the boundary, and `snapshot_orders` writes the orders the block left resting.

**Mutation:** have the test adapter apply each block on the payload rather than at release. The snapshot before the grace holds orders no event has stated.

This is #260's "Done when", and the doc example of `snapshot_orders`.

---

### 9. Docs

- [x] As Part 2's "Docs to update" lists, for `event.rs`, `sink.rs`, `adapter.rs`, `threaded.rs`, `lib.rs`, `record.rs`, `run.rs` and `rust/adapter/README.md`.
- [x] `BRINGING-UP-A-FEED.md`, "1. Implement the adapter": the order events and what a venue may leave unstated; `batch_boundary`, and that a batching venue must state it for market-by-price; `book_lost`; `snapshot_orders`, the as-emitted rule, and emitting a whole batch in one call.

### Review fixes

- [x] `KIND_BATCH_BOUNDARY` carries an empty symbol in the symbol position, so a version-1 reader already deployed skips it. Test (`an_old_reader_skips_a_batch_boundary`): the version-1 reader's decode logic skips the record, and a quote after it in the same payload still decodes. Mutation: write kind 10 with no symbol, and the old reader returns `Truncated`.

## Pull request 4: the order lowering and the order snapshot (#261)

**Base:** #260. **Design:** Part 3, 3.1 to 3.3; "The recorder counts what it does not decode".

### Constraints for this pull request

- **No runtime change.** Nothing in `dz-publisher-runtime` calls the new types yet.
- **Existing output unchanged.** `tests/golden.rs`, `tests/depth.rs`, `tests/snapshot.rs` and `tests/trade_is_one_implementation.rs` keep their assertions. Moving `reset_reason` and `aggressor_byte` changes no byte.
- **Order.** Task 1 first. Tasks 2 to 4 each need task 1. Task 5 needs task 2. Task 6 needs nothing in this crate. How an order snapshot fills datagrams is tested in #264, the first pull request with the `SnapshotOrder` label `ChannelEgress::push` takes.

---

### 1. Shared mappings, moved

- [x] `src/reset.rs`: `pub(crate) const fn reset_reason(reason: Desync) -> u8`, moved from `depth.rs:348-354`.
- [x] `aggressor_byte` (`trade.rs:80-86`) becomes `pub(crate)` in `src/flags.rs`, beside the new order mappings.

**Test:** the existing `tests/instrument_reset.rs` and `tests/trade.rs` stay green unchanged.

**Mutation:** none for a move. The pull request states that the move changed no test.

---

### 2. `OrderLowering`: add, cancel, execute

- [x] `src/order.rs`: `OrderLowering`, `new`, `sequence_mut`, `lower_add`, `lower_cancel`, `lower_execute`, as Part 3, Decision 1 lists. Each resolves the instrument, scales (`price`, `qty`, `exec_price`, `exec_qty`), builds the message, and stamps last.
- [x] `src/flags.rs`: exhaustive `const fn`s from the boundary's `Side`, `OrderFlags`, `CancelReason` and `ExecFlags` to `dz-edge-mbo`'s constants.
- [x] `lib.rs`: export `OrderLowering`; the scope note (`:44-47`) and the `Per-Instrument Seq` bullet (`:25-27`).
- [x] `tests/golden.rs`: a `lowered_from` assertion for each of `OrderAdd`, `OrderCancel` and `OrderExecute` against #258's vectors, in both directions.

**Test** (`tests/order.rs`, `a_refused_order_event_spends_no_number`): one instrument at price exponent -2. `lower_add` at `"100.25"` returns seq 1. `lower_add` at `"100.255"` is `Refused(Scale { field: "price", .. })`, reason `too_precise`. `lower_cancel` returns seq 2. `lower_execute` with qty `"-1"` is `Refused(Scale { field: "exec_qty", .. })`, reason `malformed`. The next `lower_execute` returns seq 3.

**Mutation:** in `lower_add`, stamp before `price_for`. The refused add spends 2 and the cancel returns 3.

Further tests:
- `every_flag_and_reason_reaches_its_bit_and_no_other`: each `OrderFlags` boolean alone, each `ExecFlags` boolean alone and each `CancelReason` variant, lowered and decoded by the codec: exactly its bit or value, no reserved bit. Mutation: map `twap_child` to bit 5.
- `order_messages_carry_their_instruments_source_id`: two instruments on 32768 and 32769. Mutation: stamp the table's first instrument's ID.
- `an_order_event_for_an_unheld_handle_is_unknown_and_spends_nothing`. Mutation: stamp before resolving.
- The `golden` additions. Mutation: swap the side mapping.

---

### 3. Trade, liquidation, reset and batch boundary

- [x] `OrderLowering::lower_trade` calls `trade::lower`; `lower_liquidation` calls `liquidation::lower` (#259); `lower_instrument_reset` calls `reset::reset_reason` and `InstrumentReset::anchored_at`.
- [x] `src/batch.rs`: `pub const fn lower_batch_boundary(batch_id: u64, batch_ts_ns: u64) -> BatchBoundary`, exported from the crate root, `Batch ID` the low 32 bits.
- [x] `tests/trade_is_one_implementation.rs`: the order lowering joins the comparison, for trades and liquidations.

**Test** (`tests/order.rs`, `only_order_messages_advance_the_sequence`): on one instrument: add (1), a trade with a liquidation, a batch boundary, a reset, cancel. The cancel carries 2. The reset's bytes equal `DepthLowering`'s for the same inputs.

**Mutation:** stamp in `lower_instrument_reset`. The cancel carries 3.

Further tests:
- `a_trade_on_the_order_feed_is_byte_identical_to_top_of_book`, and its liquidation too. Mutation: give `lower_trade` its own body that writes `cumulative_volume` as 0.
- `a_batch_id_is_the_block_number_truncated`: `batch_id = 2^32 + 7` gives `Batch ID` 7. Mutation: saturate instead.

---

### 4. The two depth sequences are separate

- [x] Doc comments on `OrderLowering` and `seq.rs:36-37` say which messages share each series and why the series are not shared.

**Test** (`tests/order.rs`, `the_order_sequence_is_not_the_depth_sequence`): one table, one instrument. Interleave `DepthLowering::lower_level`, `OrderLowering::lower_add`, `lower_level`, `lower_cancel`. The levels carry 1 and 2, and the order messages carry 1 and 2.

**Mutation:** make `OrderLowering` stamp a `DepthLowering`'s `PerInstrumentSeq`. The order messages carry 2 and 4.

Further: `the_order_sequence_survives_a_snapshot_and_a_reset`: add (1), add (2), a snapshot with `Last Instrument Seq` 2, cancel (3), reset, a snapshot with 3, execute (4). Mutation: call `end_era` in `open_snapshot`.

---

### 5. The order snapshot framer

- [x] `src/order_snapshot.rs`: `OrderSnapshot`, `OrderSnapshotFramer<'b>`, `impl OrderSnapshotSink` (`order(&mut self, order: RestingOrder<'_>)`), `finish`. `OrderLowering::open_snapshot` clears the borrowed buffer, reads `Last Instrument Seq`, takes the `Snapshot ID`.
- [x] Refusal fields `snapshot_price`, `snapshot_qty`, `total_orders`.

**Test** (`tests/order_snapshot.rs`, `a_refused_order_refuses_the_whole_snapshot`): three orders, the second at a price too precise. `finish` returns `Scale { field: "snapshot_price", .. }`, and nothing for the other two.

**Mutation:** skip the refused order and keep going. `finish` returns a snapshot with `total_orders = 2`.

Further tests:
- `an_order_snapshot_declares_the_orders_it_wrote_and_the_anchor_it_was_given`. Mutation: count calls to `order` before scaling.
- `the_buffer_keeps_its_capacity_between_captures`: 1,000 orders, then 10. The second capture's buffer has length 10 and the same capacity and data pointer. Mutation: `*orders = Vec::new()` at open.
- `two_snapshots_carry_increasing_ids`, as `tests/snapshot.rs:280`. Mutation: take the ID from the instrument's `last` seq.
- `an_empty_book_is_a_begin_and_an_end`. Mutation: refuse an empty snapshot.

---

### 6. The recorder counts what it does not decode

- [x] `dz-recorder-relower/tests/market_by_order_is_counted.rs` and a test in `dz-recorder-events`, with `dz-edge-mbo` as a dev-dependency of each.

**Test** (`market_by_order_messages_are_counted_not_decoded`): a market-by-order mktdata datagram built with `DatagramBuilder<MarketByOrder>` holding an `OrderAdd`, an `OrderCancel`, an `OrderExecute`, a `Trade` with its `Liquidation`, and a `BatchBoundary`, and a snapshot datagram holding a 36-byte `SnapshotBegin`, a `SnapshotOrder` and a `SnapshotEnd`. The wire walk decodes the `Trade` and counts each message it has no decoder for as `unknown_type` and the `SnapshotBegin` as `undecodable`. `dz-recorder-events` derives rows from what was decoded and none from the rest. Nothing panics.

**Mutation:** replace the counting wildcard at `wire.rs:480` with `unreachable!()`.

### Review fixes

- [x] `OrderLowering` refuses a delta that would need a number past `u32::MAX` as `OrderLoweringError::SequenceExhausted`, stamping nothing, through `PerInstrumentSeq::try_stamp`. `OrderLoweringError` is its own type, `{ Refused(LoweringError), SequenceExhausted { instrument_id } }`, returned by `lower_add`, `lower_cancel` and `lower_execute` only; `LoweringError` and `Refusals` do not change shape (Part 3, Decision 2). `PerInstrumentSeq::stamp` still saturates for market-by-price. Test: an instrument at `u32::MAX - 1` takes one delta, numbered `u32::MAX`, and refuses the next. Mutation: saturate.

## Pull request 5: the egress labels for market-by-order (#264)

**Base:** #261. **Design:** Part 3, 3.9, and the datagram counts of 3.3.

### Constraints for this pull request

- **Lands before #262**, because `ChannelEgress::push` takes the label (`egress.rs:196-202`). The pull request says why the issue's "Depends on #262" no longer holds.
- **No `event_kind` on the lowering refusals.** The family has no such label (design, Follow-up 3); the pull request says so and maps the order events onto `event_kind`'s existing values instead (task 3).
- **No new family.** Only new label values on existing families and new bounds on a proposed histogram.
- **A one-feed exposition without market-by-order changes only by the pre-created zero series of the new message types and the five new bounds.** `tests/normative_names.rs` and `tests/precreated_at_startup.rs` are updated for exactly those.

---

### 1. The message types

- [x] `labels.rs`: `OrderAdd`, `OrderCancel`, `OrderExecute`, `BatchBoundary`, `SnapshotOrder`, with tokens and port roles. `ALL` at 19.
- [x] `port_roles_match_the_codec` (`labels.rs:650-689`): one check per new value, and `dz_edge_mbo::SnapshotBegin` and `SnapshotEnd` against the shared values. The count at 19.
- [x] `Cargo.toml`: `dz-edge-mbo` as a normal dependency, because `buckets.rs` derives library constants from its sizes, as it does from `dz-edge-tob`'s.

**Test** (`port_roles_match_the_codec`, extended).

**Mutation:** give `SnapshotOrder` the mktdata role. The check fails against the codec's snapshot-only role.

Further: `every_message_type_is_precreated_on_its_own_port_only` (`tests/precreated_at_startup.rs`): `snapshot_order` exists on snapshot and not on mktdata. Mutation: pre-create on every role.

---

### 2. The feed label and the buckets

- [x] `buckets.rs`: `SNAPSHOT_ORDERS_PER_DATAGRAM`, `ORDER_CANCELS_PER_DATAGRAM` and `ORDER_EXECUTES_PER_DATAGRAM`, derived from the codec sizes; all three join `messages_per_datagram_buckets`, which gains five bounds: 21, 26, 27, 36 and 37 (Part 3, 3.9).
- [x] `metrics/egress.rs:184-195`: the help text names the new full-datagram bounds.
- [x] `README.md`: `market-by-order` as a `feed` value, the new message types, the bounds.

**Test** (`tests/buckets.rs`, `a_full_datagram_of_snapshot_orders_has_a_bound_of_its_own`): the three constants equal the room over each codec size, and the buckets contain 26 and 27, 36 and 37, and 20 and 21.

**Mutation:** hardcode 27 in place of the derivation and change the codec size under test to 45 bytes. The derived bound moves and the hardcoded one does not.

Further: `a_market_by_order_channel_precreates_its_three_roles` (`tests/feed_label.rs`). Mutation: pre-create the per-channel series only for `top-of-book` and `market-by-price`.

---

### 3. The `event_kind` mapping

- [x] `publisher.rs:2076-2085`: the order variants map to `BookUpdate` by name, before the wildcard. A batch boundary records no arrival.
- [x] `README.md`: the mapping, and why there are no new values.

**Test** (`dz-publisher-runtime` unit test, `order_events_are_book_updates_and_a_trade_is_a_trade`): `event_kind` of each order variant is `BookUpdate`, of a trade with a liquidation `Trade`.

**Mutation:** map `OrderExecute` to `Trade`.

---

### 4. Datagrams of an order snapshot, through the egress

- [x] `dz-publisher-egress/Cargo.toml`: `dz-edge-mbo` as a dev-dependency.
- [x] `tests/order_snapshot_datagrams.rs`, beside `tests/pairs.rs`, over a recording sink.

**Test** (`an_order_snapshot_of_n_orders_fills_the_expected_datagrams`): for N in 0, 26, 27, 53, 54 and 10,000, push a begin, N orders and an end through `ChannelEgress<MarketByOrder, _>::push` on the snapshot role and flush. The datagram counts are 1, 1, 2, 2, 3 and 371 (Part 3, 3.3). Every message has the snapshot flag.

**Mutation:** in `DatagramBuilder::new`, clamp capacity to `MAX_DATAGRAM_SIZE - 1`. N = 53 takes 3.

Further: `a_snapshot_message_on_mktdata_is_refused_and_a_delta_on_snapshot_too`: each is `WrongPortRole`, and an `OrderAdd` on mktdata carries flags 0. Mutation: set `FLAG_SNAPSHOT` on every role.

## Pull request 6: market-by-order as a runtime feed (#262)

**Base:** #264. **Design:** Part 3, 3.5, 3.6, 3.8, Decisions 6, 9 and 11; "One batch boundary"; "One signal for a channel-wide loss".

### Constraints for this pull request

- **Market-by-price output does not change for an adapter that states no batch boundary.** Its anchor, recovery and packing stay as they are. Every depth test in `dz-publisher-runtime/tests` stays green; the only edits are the `ShardFeeds::new` and `send_trade` call shapes and the `Captured` return type. An adapter that states boundaries now puts `0x13` on market-by-price (task 6), which the pull request names.
- **Top-of-book output does not change**, alone or beside market-by-order.
- **New identifiers:** `FeedSpec::MarketByOrder`, `TwoDepthFeedsOnOneShard`, `DepthPipeline`, `Captured`, `capture_anchor`, `take_batch_id`, `batch_ids_replaced`, `held_for_recovery`, `Inconsistency::BookLost`, `Inconsistency::SequenceExhausted`.
- **Order.** Tasks 1 and 2 change no output. Task 3 is the reshape, with no behavior change. Tasks 4 to 10 add the feed. Task 11 is the example; task 12 the documents. No follow-up issue is opened from this pull request.

---

### 1. The specification and the document

- [x] `dz-venue-composition/src/config.rs`: `FeedSpec::MarketByOrder`; `ALL`, `SUPPORTED`, `as_str`, `port_roles`, `has_snapshot_port`.
- [x] `dz-publisher-runtime/src/config.rs`: `impl EmittedFeed for MarketByOrder`.
- [x] `tests/feed_specs.rs`: `the_supported_list_is_the_specification_set` covers the third.

**Test** (`tests/config_document.rs`, `a_market_by_order_block_resolves_with_three_ports_and_is_refused_without_its_snapshot_port`): a block with the three ports and a cycle resolves to `FeedSpec::MarketByOrder`. Without `snapshot_port`: `SnapshotPortRequired { spec: "market-by-order" }`. With `snapshot_port` equal to `mktdata_port`: `PortsCollide`.

**Mutation:** `has_snapshot_port` false for `MarketByOrder`. The first document is refused as `SnapshotPortNotCarried`.

---

### 2. One depth feed per shard

- [x] `config.rs`: in the per-shard pass beside `ShardSpecsDisagree` (`config.rs:1794-1822`), `TwoDepthFeedsOnOneShard { shard, first, second }`. `error.rs`: the variant and its doc (Part 3, Decision 4).

**Test** (`tests/config_document.rs`, `a_shard_naming_both_depth_feeds_is_refused_by_name`): one shard with market-by-price and market-by-order is refused, naming the shard and both. One shard with top-of-book and market-by-order resolves.

**Mutation:** count only `MarketByPrice` blocks per shard. The first document resolves.

---

### 3. `DepthPipeline` and the reshaped shard

- [x] `pipeline.rs` or a new `depth.rs`: `DepthPipeline` and the dispatching macro.
- [x] `publisher.rs`: `ShardFeeds { top_of_book, depth }`; `new(top_of_book, depth)`; `market_by_price()` matches the variant; `market_by_order()` added; `channel_ids`, `dark_transmitter`, `dropped_sinks`, `route_states`, `tick`, `source_id` read `depth`. `flush_live`, `flush_expired_live`, `settle_live`, `depth_shard`, the rotation's construction and the trade branch read the shard's depth feed.
- [x] `run.rs:1087-1134`: the third branch; a second depth block returns `TwoDepthFeedsOnOneShard`.
- [x] `tests/harness/mod.rs`: the new constructor shape.

**Test:** every existing test in `dz-publisher-runtime`, `dz-publisher-egress` and `dz-recorder-e2e` passes. New: `a_shard_holds_no_second_depth_feed` (`publisher.rs` unit test): `compose_feeds` with two depth blocks on one shard returns the error.

**Mutation:** in `compose_feeds`, let the second depth block replace the first.

---

### 4. The market-by-order send path and its anchor

- [x] `pipeline.rs`: `packs_live` for `MarketByOrder`; `send_order_add`, `send_order_cancel`, `send_order_execute`, `send_order_snapshot`; `capture_anchor` (Part 3, Decision 6).
- [x] `Publisher`: `orders: OrderLowering`, `order_lowering_mut`.

**Test** (`tests/order_snapshot.rs`, `the_order_snapshot_anchor_is_the_last_mktdata_datagram_sent`): a market-by-order harness. Three order adds on three ticks, so mktdata datagrams 0, 1, 2. A snapshot: `Anchor Seq` 2, `Last Instrument Seq` 3. A second harness with no mktdata sent: the capture sends one heartbeat (datagram 0) first and anchors at 0.

**Mutation:** use `anchor_sequence` in place of `capture_anchor`. The anchor is 3, and in the second harness 0 with no datagram 0.

Further: `the_next_delta_after_a_capture_is_above_the_anchor`. Mutation: as above.

---

### 5. Routing the order events and the trade

- [x] `publisher.rs`: the order branches (Part 3, 3.8, steps 1 to 4); the trade branch sends the trade and its liquidation to the shard's depth feed, whichever it is.

**Test** (`tests/order_feed.rs`, `top_of_book_and_market_by_order_from_one_adapter_share_one_trade_value`): a harness with both on one shard. Quotes, adds, an execute with a trade and a liquidation, a cancel. Top-of-book's mktdata holds the quotes, the trade and the liquidation. Market-by-order's holds the adds, the execute, the cancel, and the same trade and liquidation bytes in one datagram, with order messages at seq 1 to 4.

**Mutation:** lower the trade a second time for the depth feed with `cumulative_volume: None`. The two trades differ.

Further: `an_order_event_on_a_shard_with_no_order_feed_is_unroutable_and_spends_nothing`. Mutation: lower before the routing check.

---

### 6. The batch boundary on every depth feed

- [x] `pipeline.rs`: `send_batch_boundary` for both depth feeds, then a flush of the shard's packed live datagrams; `take_batch_id(stated)`, over the last `Batch ID` the depth feed's `FeedPipeline` sent, by the design's rule "One batch boundary": `None` gets the last plus one, 1 first; a stated ID is truncated to its low 32 bits and goes out when they rise; any other stated ID gets the last plus one, and the answer says it was replaced.
- [x] `publisher.rs`: `EventSink::batch_boundary` sends on every shard's depth feed: the channel's `take_batch_id(batch_id)`, lowered with `lower_batch_boundary`. A replaced ID is counted once per boundary in `Publisher::batch_ids_replaced`, with a line in the exit report. With no depth feed in the process, counted unroutable.

**Test** (`tests/batch_boundary.rs`, `a_batch_boundary_goes_on_every_depth_feed_and_never_on_top_of_book`): two shards, one with top-of-book and market-by-price, one with top-of-book and market-by-order. The adapter states `batch_boundary(Some(5), 9)`. Each depth feed's mktdata holds one `0x13` with `Batch ID` 5 and `Batch Time` 9; neither top-of-book feed holds one.

**Mutation:** send only on `DepthPipeline::MarketByOrder`. The market-by-price feed holds none.

Further tests:
- `a_venue_that_numbers_no_batch_gets_a_rising_id_on_each_channel`: three `None` boundaries over the two shards give 1, 2, 3 on each channel. Mutation: one counter on the publisher shared by the channels; they read 1, 3, 5 and 2, 4, 6.
- `the_counter_moves_above_a_stated_id`: `None`, `Some(100)`, `None` give 1, 100, 101, and nothing is replaced. Mutation: leave the counter where it was on a stated ID; the third reads 2.
- `a_stated_id_that_does_not_rise_goes_out_as_the_last_plus_one`: `Some(100)`, `Some(50)`, `Some(101)` give 100, 101, 102, and two are replaced, once per boundary, not per channel. Mutation: accept a stated ID equal to the last.
- `a_block_number_past_32_bits_goes_out_as_its_low_bits_while_they_rise`: `Some(2^32 + 5)`, `Some(2^32 + 100)`, `Some(2^33 + 3)` give 5, 100, 101, and one is replaced, where the low bits wrap. Mutation: refuse a stated ID past 32 bits with `u32::try_from`.
- `a_batch_boundary_flushes_its_shards_live_datagrams`: an add, then a boundary: one datagram leaves at the boundary, with no tick and no drain, the boundary its last message. Mutation: drop the flush.
- `the_shared_sink_forwards_a_batch_boundary` (#260's deferred test): a boundary stated through `run()`'s `SharedSink` reaches the wire. Mutation: an empty `SharedSink::batch_boundary`.

---

### 7. Reference data without a strike interval

- [x] `pipeline.rs:597-616`: `pack_definition` pushes a definition alone on a feed whose `CARRIES` lacks `0x09`, and the pair otherwise.

**Test** (`tests/order_feed.rs`, `a_definition_with_a_strike_goes_out_alone_on_market_by_order`): an instrument with a strike on a shard with top-of-book and market-by-order. Market-by-order's refdata holds the definition and no `0x09`; top-of-book's holds both.

**Mutation:** always push the pair. Market-by-order's refdata holds no definition, and the egress counts `not_carried_by_feed`.

---

### 8. Recovery: reset, hold, capture, release

- [x] `publisher.rs`: in `desynchronised`, after a market-by-order reset is sent, mark the instrument held. The hold (`Vec<bool>` by handle), `held_for_recovery`, and its exit report line.
- [x] `run.rs:1722-1727`: a market-by-order debt is captured and sent whole. On success the hold is released and `book_recovery_total{success}` moves; on refusal the debt goes back with its anchor, `{failed}` moves, and the decade schedule reports it. Both depth feeds write the recovery family. A withdrawn instrument's debt and hold are dropped. The rotation skips held instruments.

**Test** (`tests/order_recovery.rs`, `a_held_instrument_sends_nothing_until_its_recovery_and_resumes_at_k_plus_one`): adds at seq 1 and 2, `desynchronised`, an add and a cancel before the tick, a tick, an add. Mktdata holds the two adds, the reset alone, and after the recovery's datagrams the last add at seq 3. The recovery's `Anchor Seq` equals the reset's `New Anchor Seq`, its `Last Instrument Seq` is 2, and it holds the adapter's book including the held add's order. `held_for_recovery() == 2`.

**Mutation:** skip the hold check in the order branches. The held add and cancel go out at seq 3 and 4 between the reset and the recovery.

Further tests:
- `a_recovery_that_refuses_is_retried_at_the_same_anchor`: `NotReady` once, then the book. Mutation: drop the debt on refusal.
- `a_second_reset_supersedes_the_first`. Mutation: keep the earliest.
- `a_withdrawn_held_instrument_is_released`. Mutation: keep the debt; the next tick refuses `UnknownInstrument`.
- `market_by_price_recovery_is_unchanged`: `tests/instrument_reset.rs` passes, and a level between reset and recovery still goes out. Mutation: apply the hold to both depth feeds.
- `a_recovery_moves_the_recovery_family`. Mutation: write `success` on capture rather than on the `SnapshotEnd`.

---

### 9. The periodic rotation over market-by-order

- [x] `publisher.rs`: `periodic_snapshot_at` captures through `snapshot_orders` when the shard's depth feed is market-by-order. `snapshot`, `periodic_snapshot`, `periodic_snapshot_at` return `Captured`. The per-channel order buffer lives with the depth pipeline.
- [x] Callers in `run.rs`, `replay.rs`, tests.

**Test** (`tests/order_snapshot.rs`, `a_rotation_laps_the_order_feed_and_each_snapshot_is_one_group`): three instruments, a 300 ms cycle, a `ManualClock` stepped by ticks. Over one lap each instrument has one begin, its orders and one end on the snapshot port, groups never interleave, and every message carries the snapshot flag.

**Mutation:** select the rotation from `market_by_price()` only, as `publisher.rs:862-870` does today. No snapshot is sent.

---

### 10. The channel-wide case

- [x] `guard.rs`: `Inconsistency::BookLost { reason: Desync }` and its `Display`. `Publisher`'s `EventSink::book_lost` records it.

**Test** (`tests/guards.rs`, `a_lost_book_ends_the_process_through_the_consistency_guard`): `book_lost(Desync::UpstreamGap)` stated through `run()`'s `SharedSink`, then a tick, returns `Exit::ConsistencyGuard`, and the teardown sends `EndOfSession` on every channel of every shard.

**Mutation:** count `book_lost` as unroutable. The tick returns `None`.

Further: `a_lost_book_from_a_tick_ends_the_process`, through `TickSink`. Mutation: an empty `SharedSink::book_lost`.

---

### 11. The loopback example

- [x] `examples/loopback_publisher.rs`: a second document form with top-of-book and market-by-order on one shard and a fake adapter that states orders and boundaries.

**Test** (`tests/order_feed.rs`, `the_loopback_example_publishes_both_feeds_from_one_adapter`), over the example's own composition with recording sinks.

**Mutation:** omit the market-by-order block from the example's document. The test sees no `0x10`.

---

### 12. Documents

- [x] The files in Part 3's "Docs to update" that this pull request touches: `publisher.rs:20-42`, `pipeline.rs:32-46`, `sink.rs:204-208`, `rust/publisher/README.md`, `rust/publisher/dz-publisher-metrics/README.md` (the recovery family), `BRINGING-UP-A-FEED.md`.

### Review fixes

- [x] `OrderLoweringError::SequenceExhausted` ends the process through the consistency guard, with its own `Inconsistency::SequenceExhausted` variant. Test (`an_exhausted_order_sequence_ends_the_channel_and_the_process`) and mutation.
- [x] A refused order delta is one `InstrumentReset` and the recovery hold, as `desynchronised` is; further refusals while held cause no second reset. Test (`a_refused_execution_resets_its_instrument_and_holds_it_until_recovery`): a refused execution gives one reset, the hold, the recovery, and then deltas resume. Mutation: count the refusal and carry on.
- [x] A recovery the fan-out did not deliver keeps the hold, if the fan-out can report delivery; see the PR for what it reports.
- [x] That reset carries `RESET_PUBLISHER_INCONSISTENCY` (1), through a private reset path that lowers with it; `Desync` gains nothing (design, Part 3, "What a refusal leaves on the wire"). Test (`a_refused_order_delta_resets_with_the_publisher_inconsistency_reason`) and mutation.
- [x] `Batch ID` rises within the era on each channel, as task 6 now states: the counter moves above a stated ID, and a stated ID whose low 32 bits do not rise gets the last plus one and is counted. No boundary is dropped. Tests and mutations as task 6 lists.
- [x] `TwoDepthFeedsOnOneShard`'s text and `BRINGING-UP-A-FEED.md` give the remedy as separate processes for market-by-order and market-by-price, each with its own `[refdata] state_dir`, because every shard carries the same specifications (`ShardSpecsDisagree`). The rule itself does not change.

## Pull request 7: pacing a snapshot across ticks (#263)

**Base:** #262. **Design:** Part 3, 3.7.

### Constraints for this pull request

- **A snapshot of at most 8 datagrams, at the default rate, leaves in the tick that took it**, byte for byte as before. Every existing market-by-price snapshot test stays green.
- **Recovery snapshots are never paced**, and go through `send_recovery`, which charges nothing. A paced snapshot finished whole when its channel cannot wait (a reset, a busy-slot capture, an exhausted channel, a teardown, a replay's last tick) is the bound's other exemption, and is charged to the pacer as debt (design, Part 3, 3.7).
- **The anchor, `Last Instrument Seq` and `Snapshot ID` are fixed at capture.**
- **Order.** Task 1, then 2, then 3. Task 4 any time after 2. Task 5 last.

---

### 1. The pacer

- [x] `src/pacing.rs`: `SnapshotPacer { rate_per_s, burst, allowance_milli, last_ns }`, `new(rate)`, `allowance(now_ns) -> usize`, `spend(n)`. `burst = max(1, ceil(rate x TICK))`.

**Test** (`pacing.rs` unit test, `a_channel_never_sends_more_than_its_rate_plus_one_burst`): rate 800. Over 10,000 calls at random steps of 0 to 50 ms on a stated clock, spending all it allows each time, the total over every window `W` is at most `8 + 800 x W`.

**Mutation:** drop the cap at `burst`. After a 50 ms step the pacer allows 40.

Further: `a_rate_below_one_per_tick_still_makes_progress`: rate 10 allows one datagram every 100 ms. Mutation: round the per-tick allowance down to 0 and lose the fraction.

---

### 2. The in-flight slot and the paced send

- [x] `pipeline.rs`: `InFlight` per depth pipeline (the captured parts and a cursor); `send_snapshot_paced(&mut self, allowance, send_ts_ns) -> Result<Progress, EgressError>`, packing until the next message would open datagram `allowance + 1`.
- [x] `publisher.rs`: a capture needs a free slot; the tick's snapshot step runs recoveries (whole), one periodic capture, then every slot's paced send, under `Tick::snapshots`.
- [x] `config.rs`: `[[feed]] snapshot_rate`, `SnapshotRateWithoutPort`, zero refused.

**Test** (`tests/pacing.rs`, `a_deep_order_snapshot_leaves_at_or_under_the_stated_rate`): a market-by-order harness, one instrument with 10,000 orders, rate 800. The snapshot's 371 datagrams leave over 47 ticks, at most 8 per tick, in order, one group.

**Mutation:** send the whole slot in the capture tick. All 371 leave in one tick.

Further tests:
- `a_small_level_snapshot_leaves_in_its_capture_tick`. Mutation: an allowance of 1 per tick.
- `a_recovery_is_sent_whole_even_when_deep`. Mutation: route recoveries through the paced send; the held instrument's next delta precedes the recovery's end.
- `a_recovery_waits_for_another_instruments_snapshot_in_flight`. Mutation: capture the recovery while the slot is busy.
- `a_zero_rate_and_a_rate_without_a_snapshot_port_are_refused`. Mutation: accept 0.

---

### 3. The anchor while deltas interleave

**Test** (`tests/pacing.rs`, `a_paced_snapshot_keeps_its_anchor_while_deltas_interleave`): capture a deep book; during the 47 ticks, adds and cancels for the same instrument go out on mktdata. The begin's anchor is the last mktdata datagram before the capture, every interleaved delta's datagram is above it, and a book built from the snapshot plus the deltas above the anchor equals the adapter's book at the end.

**Mutation:** re-read the anchor when the last datagram is sent. The anchor moves past the interleaved deltas and the rebuilt book applies them twice.

---

### 4. Saying when the cycle cannot be met

- [x] `rotation.rs`: lap start; a late lap counted. `Publisher::snapshot_laps_late`; the decade-schedule line in `run.rs`; the exit report line. The startup capacity line per depth feed with a cycle.
- [x] `rotation.rs:86-91`, `pipeline.rs:32-46`, `rust/publisher/README.md`, `BRINGING-UP-A-FEED.md`, the metrics README: the pacing and the key.

**Test** (`tests/pacing.rs`, `a_lap_the_rate_cannot_carry_is_counted_late`): two instruments of 10,000 orders, a 500 ms cycle, rate 800: each lap takes about 940 ms and `snapshot_laps_late()` counts it. With a 2 s cycle it counts none.

**Mutation:** compare the lap with the per-instrument tick instead of the cycle.

---

### 5. Replay timeline

**Test** (`tests/replay_directory.rs` or the recording replay suite, `paced_snapshot_datagrams_fall_on_recorded_time`): a replay under `Snapshots::At` sends a deep snapshot's datagrams at the recorded cadence, and two runs of one recording give the same snapshot datagrams in the same positions among the payloads.

**Mutation:** accrue the pacer on the publisher's clock under `At`.

### Review fixes

- [x] The live pacer reads the clock after capture; `Snapshots::At` keeps its stated time. Test: a capture that advances the injected clock sends no more than the burst. Mutation: read before capture.
- [x] A late lap counts only the delay a busy snapshot slot caused. Test: one-datagram snapshots under a 100 µs body count no late lap, and a rate too low to carry the book does. Mutations for both.
- [x] A replay drains when its cursor is spent: the snapshot in flight finishes and owed recoveries are served, with no new periodic capture. Test and mutation.
- [x] A reset on a channel with a paced snapshot in flight finishes that snapshot whole first. Test the datagram order, with a mutation.
- [x] That finish is the second exemption from the pacing bound, stated in `pacing.rs` next to the bound (design, Part 3, 3.7). It covers every finish: a reset, a busy-slot capture, an exhausted channel, a teardown, a replay's last tick. `finish_snapshot` charges what it sent to the pacer with `SnapshotPacer::charge`, as debt, which later ticks repay before the channel's next paced datagram, so the next periodic capture gets no full burst on top. A recovery goes through `send_recovery` and is charged nothing. Test: over every window that ends with the debt repaid, the channel sends at most `B + rate x W`, the finished datagrams included. Mutation: drop the charge.
- [x] Not built: holding the reset instrument's deltas until the in-flight group completes at its pace (design, Follow-up 10).

## Pull request 8: conformance for market-by-order (#265)

**Base:** #263. **Design:** Part 3, 3.10.

### Constraints for this pull request

- **No workflow change.** The pinned `dz-conformance` v0.6.1 already judges market-by-order, and the job's `cargo test -p dz-recorder-e2e --features conformance` picks the suite up.
- **The suite fails rather than skips** without the tool, as the others do (`rust-codec.yml:300-301`).
- **Order.** Task 1, then 2. Tasks 3 to 5 need 2.

---

### 1. The harness

- [x] `dz-publisher-runtime/tests/harness/mod.rs`: `market_by_order_feed()`, `harness_top_and_order()`, an order-capable `FakeAdapter` (`with_orders`) that states boundaries, and a harness built in a stated era.

**Test:** `tests/order_feed.rs` from #262 runs over the new constructors unchanged.

**Mutation:** none; this task adds fixtures. The pull request says so.

---

### 2. The suite

- [x] `dz-recorder-e2e/tests/order_feed.rs`, including the harness by path; one test per scenario in Part 3, Decision 15's table. Each records the three roles and, behind `conformance`, runs `-feed mbo` and asserts no `must` violation and a pass row for each rule its scenario names.

**Test** (`a_full_paced_cycle_passes_the_checker`): a full cycle, with one book deep enough to pace over several ticks, reports no violation, and `SNAP.ROUND_ROBIN_COVERS_MANIFEST`, `SNAP.SNAPSHOT_ID_MONOTONIC`, `SNAP.ANCHOR_MONOTONIC_PER_INSTRUMENT` and `SNAP.RECONSTRUCTED_BOOK_MATCHES_SNAPSHOT` report pass.

**Mutation:** use `anchor_sequence` in place of `capture_anchor`. `SNAP.ANCHOR_IS_MKTDATA_SEQ` reports a violation.

**The reset scenario is checked in and ignored.** `a_reset_and_its_recovery_pass_the_checker` asserts that `RESET.SNAPSHOT_FOLLOWS`, `RESET.RECOVERY_SNAPSHOT_ANCHOR_MATCHES_RESET` and `RESET.NO_DANGLING_DELTAS_AT_OR_BELOW_ANCHOR` pass. It is marked `#[ignore]`, with a reason, because of the checker behavior in design Follow-up 9: `dz-recorder-conformance/src/tool.rs` passes no `-reorder-window`, and at the default the pinned checker reads the first delta after the reset while the recovery still sits in its snapshot-port reorder buffer, and flags `RESET.SNAPSHOT_FOLLOWS`. With `-reorder-window 1` the same capture passes. The hold stays guarded without the checker by #262's `order_recovery.rs`, which asserts the reset, recovery, delta order on the recording sinks. The test is un-ignored once a checker release with a snapshot-port counterpart to its mktdata pending queue is pinned.

Further tests: one per remaining scenario. `BATCH.ID_MONOTONIC` reports only violations, so the batch scenario has a negative control, `a_falling_batch_id_fails_the_suite`: the sixth boundary's `Batch ID` is rewritten from 6 to 2, the tool reports `BATCH.ID_MONOTONIC` as a violation, and the suite's judgment fails. The rule is `should`, so the tool exits 0 and only the judgment's reading of the report catches it. Its mutation: leave the `Batch ID` as sent; no violation is named. v0.6.1 reports nothing for `BATCH.ATOMICITY_CONSISTENCY` on this recording.

---

### 3. A planted violation

**Test** (`a_skipped_per_instrument_number_fails_the_suite`): drop the mktdata datagram holding one instrument's second order message from the archive and renumber its successors down. The tool reports `DELTA.PERINSTR_DENSITY` as a violation, and the suite's judgment fails.

**Mutation:** drop the datagram and leave the numbering. The tool sees a datagram gap and reports `Unverifiable`, and the test fails on the missing violation.

---

### 4. A restart into a new era

**Test** (`a_restart_starts_every_series_again`): two harness runs, eras `n` and `n + 1`, recorded into one capture. The second run's mktdata series starts at 0, its first order message carries seq 1, and its first minted `Batch ID` is 1. This test needs no tool. Behind `conformance`, `the_rule_set_passes_a_restart_into_a_new_era` runs the checker over the same capture, but `FRAME.MKTDATA_SEQ_START` and `DELTA.PERINSTR_NO_SNAPSHOT_RESET` report only violations, and v0.6.1 reports neither on it.

**Mutation:** reuse the first run's `OrderLowering` in the second. The second run starts above 1 in a new era.

---

### 5. The recorder crates stay total

- [x] Tests in `dz-recorder-relower`, `dz-recorder-venue` and `dz-recorder-events` over the suite's recording.

**Test** (`dz-recorder-relower/tests`, `order_events_are_counted_not_lowerable_and_order_messages_unknown`): re-lowering a recording with order events counts each in `events_not_lowerable`; reading its market-by-order capture counts each order message as `unknown_type` (`wire.rs:480`) and each `SnapshotBegin` as `undecodable`; `dz-recorder-events` derives no row from them. Nothing panics.

**Mutation:** replace the counting wildcard in `relower.rs:653-658` with `unreachable!()`.

### Review fixes

- [x] The runtime finishes a paced snapshot before an `InstrumentReset` on its channel (Part 3, Decision 10's table). `pacing.rs` holds that order on the recording sinks (`a_reset_waits_for_the_end_of_a_paced_snapshot_on_its_channel`). No checker test judges it yet: the only reset scenario is ignored, and paces no snapshot around its reset (design Follow-up 9).
