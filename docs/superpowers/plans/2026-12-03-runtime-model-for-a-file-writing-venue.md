# A runtime for a venue that writes files and runs several matching engines: plan

Breaks [the design](../specs/2026-12-03-runtime-model-for-a-file-writing-venue-design.md) into ordered tasks.

## The stack

Five pull requests, each based on the one before it:

| Order | Issue | Branch base | Part of the design |
|---|---|---|---|
| 1 | #252 Source ID per shard | this design | Part 1 |
| 2 | #253 File-tail transport | #252 | Part 2 |
| 3 | #254 The time hook | #253 | Part 3, time |
| 4 | #255 Fairness | #254 | Part 3, fairness |
| 5 | #256 Replay of several connections | #255 | Part 4 |

#253 and #254 need nothing from #252, and #254 needs nothing from #253. They are stacked so that each pull request is reviewed against the code it will merge onto. Part 5 is built later, from the tasks at the end of this plan.

## Global constraints

- **Vocabulary:** `.github/skills/code-review/GLOSSARY.md` governs identifiers, comments, test names, error messages and commit messages. "Source" is never bare: "upstream source", "`[[source]]` block", or "input".
- **Every new test must fail under a mutation of the code it covers.** Each task names the mutation for its central test. The mutation for each other test is found and run during the task, and listed in the pull request.
- **A document and an adapter valid on `main` keep their meaning.** Every existing test stays green without changing what it asserts, except where a task names the change.
- **No test sleeps.** Time is a `ManualClock`, the driver suite's `TestClock`, a stepped clock, or a paused tokio clock.
- **"How the parts fit together" in the design overrides any part.** In particular: one tick schedule (`RecordedTicks`), one inline loop (`inline::publish`, with a `TickSource`), process-wide `Instrument ID`s, and record versions 5 (#252) and 6 (#257).
- **Public repository.** Addresses in code and tests use RFC 5737 or MCAST-TEST-NET. `scripts/check-public-repo-rules.sh` passes at every commit.

## Pull request 1: Source ID per shard (#252)

**Base:** `main` at `7b99f45`.

### Constraints for this pull request

- **Vocabulary.** `.github/skills/code-review/GLOSSARY.md` governs identifiers, comments, test names and messages. The new identifiers are `ShardSourceIdsDisagree`, `ChannelLabels`, `RecallSpace`, `RecordSourceIds`, `ShardServedUnderAnotherSourceId`, `StateBelongsToNoConfiguredSourceId`, `SourceIdNotInRecord`.
- **Every new test fails under a named mutation.** Each task names its central test and its mutation; the mutation for each other new test is found, run and listed in the PR.
- **A one-ID document keeps its output.** The goldens in `rust/codec/*/tests/golden.rs`, `rust/publisher/dz-publisher-lowering/tests/golden.rs` and the record bytes asserted in `rust/publisher/dz-publisher-refdata/tests/persistence.rs` do not change. Tests change only where a constructor or a struct literal changed shape.
- **Order.** Tasks 1 to 4 change no document's meaning: a document with two `Source ID`s is still refused by `SeveralSourceIds` until task 5. Task 1 lands before task 2 (task 2's `compose` writes `Instrument::source_id`). Task 3 is independent of 1 and 2. Task 4 needs 1 to 3. Tasks 5 and 6 land in one pull request, so `main` never accepts a two-ID document without the test that proves it. Task 7 lands with task 5. Task 8 needs task 1. A commit that accepts two `Source ID`s while anything still stamps one must not exist on `main`.

---

### 1. The lowering reads the instrument's Source ID

- [x] `dz-publisher-lowering/src/instrument.rs`: `Instrument` gains `pub source_id: SourceId`.
- [x] `tob.rs`: `Lowering` drops its field; `Lowering::new()` takes nothing; `lower_quote` stamps `inst.source_id.get()`. `trade.rs`: `lower` drops its `source_id` parameter and reads the instrument's. `depth.rs`: `DepthLowering` drops its field; `new()` takes nothing; `lower_level`, `lower_clear` and `lower_trade` read the instrument's.
- [x] Doc comments at `source.rs:1`, `tob.rs:30-40`, `depth.rs:37-39` say the ID is the instrument's shard's, set at admission.
- [x] `dz-publisher-refdata/src/definition.rs`: `compose` writes `source_id` into the `Instrument` it builds (`definition.rs:133-138`).
- [x] Callers: `publisher.rs:847-848`; `dz-recorder-relower/src/relower.rs:223-226`, and `ArchivedInstrument::as_instrument(source_id)` at `refdata.rs:87-94` stamping the archive's ID; every `Instrument { .. }` literal in tests, and `dz-adapter-uds/tests/lossless_through_the_lowering.rs`.

**Test** (`dz-publisher-lowering/tests/source_id.rs`, `each_message_carries_its_own_instruments_source_id`): one table holding two instruments, one with `Source ID` 32768 and one with 32769. Lower a quote and a trade through `Lowering`, and a level, a clear and a trade through `DepthLowering`, for each. Every message carries its own instrument's ID, and the two trades of one instrument lowered by `Lowering` and `DepthLowering` are equal.

**Mutation:** in `trade::lower`, stamp the `Source ID` of the table's first admitted instrument instead of the instrument's own. The second instrument's trades carry 32768 and the test fails.

---

### 2. Reference data per shard, and the record that remembers it

- [x] `registry.rs`: `ShardConfig::source_id`; `default_shard(channel_id, source_id)`; remove `RegistryConfig::source_id`. `admit`, `reoffer` and `restate_strike` compose with `self.config.shards[shard].source_id` (`registry.rs:1174`, `:1184`, `:1451`, `:1532`).
- [x] `RecallSpace`, `spaces` and `shard_space`; `slot_keys` and `in_use` carry the space index. `offer` looks up in its shard's space by `&[u8]`.
- [x] `state.rs`: `RecordSourceIds`; `Entry::source_id`; layout 5 in `encode`, `encode_line`, `encode_keyed_line`, `decode` and `load`; layouts 1 to 4 fill `Entry::source_id` from the header and encode exactly as today. `Loaded::needs_rewrite` is also true when the map must change. In layout 5, `hold` keys on `(source_id, symbol | key)` and `starts_an_appended_line` reads the `Source ID` field.
- [x] `Registry::open` (`registry.rs:586-596`): the table in the design, and a recall space for every `Source ID` the record holds, configured or not. `error.rs`: `ShardServedUnderAnotherSourceId`, `StateBelongsToNoConfiguredSourceId`.
- [x] `seed.rs`: the `PerShard` rule and `SeedError::SourceIdNotInRecord`.
- [x] `seed.rs`: `seed_engines(store, &[Seed])`, with `seed` its one-seed case; a seed retires only its own engine's entries; `SeedError::SourceIdSeededTwice` and `SeedError::VenueKeysDiffer`.
- [x] Every `RegistryConfig` and `ShardConfig` literal in `dz-publisher-refdata/tests/`, `dz-publisher-runtime/tests/harness/mod.rs:719-741`, `examples/loopback_publisher.rs`, and `run.rs:577-591` (one ID, from `identity`, until task 4).

**Test** (`dz-publisher-refdata/tests/source_ids.rs`, `a_shard_restated_under_another_source_id_is_refused_naming_it`): open a registry on a `MemoryStore` with shards `alpha` (32768) and `beta` (32769); admit one instrument on each; reopen the same store with `beta` at 32770. `Registry::open` returns `ShardServedUnderAnotherSourceId { shard: "beta", persisted: 32769, configured: 32770 }`. Reopened with both IDs as first stated, it opens and recalls both IDs.

**Mutation:** skip the per-shard comparison in `Registry::open`. The reopen succeeds and the test fails.

Further tests, each with its mutation found and listed in the PR:
- `each_shards_definitions_carry_its_source_id`: `definition_tick` and the strike path emit `InstrumentDefinition` and `StrikeInterval` with 32768 on `alpha` and 32769 on `beta`.
- `one_ticker_on_two_engines_is_two_instruments`: one symbol offered on `alpha` and on `beta` mints two IDs, both admitted, and after a reopen each shard recalls its own.
- `a_one_source_id_record_is_written_as_before`: a one-ID registry's stored bytes equal a committed layout 2 literal.
- `a_one_source_id_record_is_continued_by_several`: a layout 2 record under 32768 opened with `alpha` 32768 and `beta` 32769 keeps `alpha`'s IDs, mints `beta`'s above `next_id`, and is stored as layout 5. Opened with 32769 and 32770 only, it is refused as `StateBelongsToNoConfiguredSourceId`.
- `a_seed_names_a_source_id_the_record_holds`: a seed under 32770 into a layout 5 record mapping 32768 and 32769 is refused as `SourceIdNotInRecord`.
- `an_unkeyed_two_engine_record_moves_to_stated_keys_in_one_call`: one engine's seed alone, with or without `retire_unmapped`, is refused as `Unresolved` naming the other engine's entry and writes nothing; both seeds in one `seed_engines` call write one keyed base, and each engine recalls its ID by key. Mutation: let `retire_unmapped` retire another engine's entries, and the lone seed goes through.
- `one_call_seeds_each_engine_once_under_one_declaration`: two seeds under one `Source ID` are `SourceIdSeededTwice`, two `venue_keys` are `VenueKeysDiffer`, and an empty slice; each writes nothing.
- `a_second_engine_seeded_with_the_first_engines_key_keeps_both`: beta seeded with a key alpha holds, under its own ID, keeps both; beta claiming alpha's `Instrument ID` is refused and writes nothing.
- `a_torn_layout_5_append_is_dropped`: a final line cut after the `Source ID` (`17 32768 ab12`) or inside it (`17 327`) is dropped and the record loads. Mutation: read the per-shard tail as an older layout's.
- `one_symbol_under_two_source_ids_survives_a_reload`: a layout 5 record holding one `Symbol` (and, keyed, one venue key) under 32768 and 32769 loads. Mutation: drop the `Source ID` from `hold`'s key.
- `a_shard_dropped_and_restored_recalls_its_ids`: `alpha` and `beta` each admit one instrument; a start with `alpha` alone rewrites the base; a start with both recalls `beta`'s old ID. Under `"derived"`, while `beta` is away, an `alpha` offer deriving `beta`'s ID is declined. Mutation: skip entries under an unconfigured `Source ID` in `Registry::open`.

---

### 3. The `source_id` label per channel when there are several

- [x] `dz-publisher-metrics/src/lib.rs`: `ChannelLabels`; `source_ids`; `channels: &[ChannelLabels]`; two constant-label sets in `opts.rs`; the six channel families declare `source_id` as a variable label and pre-create per entry, and the reference-data gauges per distinct `(source_id, channel_id)`. The venue registry takes the process set.
- [x] The six setters take `source_id` first; label strings for configured IDs formatted at construction.
- [x] `dz-publisher-egress/src/egress.rs`: `ChannelEgress::new(endpoint, sink, metrics, source_id, era, mtu)`; the setters at `egress.rs:388-397` pass it. Callers: `pipeline.rs:271`, `dz-publisher-egress/tests/common/mod.rs`.
- [x] `pipeline.rs`: `FeedPipeline::source_id` field and accessor, set from `feed.source_id` in `new` and passed to `ChannelEgress::new`. `publisher.rs`: `ShardFeeds::source_id()`; `Feeds::source_id_on(shard)`; `published` takes `source_id`, and its four callers pass the sending pipeline's; `forward_counts` passes the shard's.
- [x] `config.rs`: `Config::channels()` returns `Vec<ChannelLabels<'static>>`, one per block in document order.
- [x] `PublisherMetricsConfig` literals: `run.rs:525-534` (`source_ids: &[identity.source_id.get()]` until task 4), `threaded.rs:1013-1020`, `tests/harness/mod.rs:672-679`, `examples/loopback_publisher.rs`, and the metrics crate's tests.
- [x] `README.md` as listed under "Docs to update"; `tests/normative_names.rs` lists the several-ID form as a proposal.

**Test** (`dz-publisher-metrics/tests/source_id_label.rs`, `two_source_ids_on_one_channel_id_are_two_series_and_process_families_carry_neither`): `source_ids: &[32768, 32769]` and channels `(32768, "top-of-book", 0)` and `(32769, "top-of-book", 0)`. The exposition holds two `dz_publisher_egress_sequence_current{port_role="mktdata",feed="top-of-book",channel_id="0"}` series, one per `source_id`; setting one leaves the other at its value; the same holds for `dz_publisher_refdata_manifest_seq{channel_id="0"}`; and no sample of `dz_publisher_ingress_connection_state`, `dz_publisher_egress_datagrams_total` or `dz_publisher_uptime_seconds` carries `source_id`.

**Mutation:** drop `source_id` from `sequence_current`'s variable labels. The two configured channels collapse into one series and the test fails.

Further tests:
- `one_source_id_renders_as_before` (in the same file): with `source_ids: &[7]`, every sample line of `render()` except `dz_publisher_uptime_seconds` equals a fixture captured from `main` at `7b99f45` with the same configuration. Mutation: leave `source_id` out of the process constant set when there is one ID; every process sample differs.
- `every_family_carries_venue_and_source_id` (`tests/venue_and_source_labels.rs`) stays green unchanged except for the config literal.
- `the_readme_rules_match_with_several_source_ids`, after `feed_label.rs:183-245`: both README rules, read from the README, return a series against a two-ID exposition. Mutation: the never-published rule with `ignoring(channel_id, feed)`; its join matches no uptime series.

---

### 4. The composition stamps each shard's own

- [x] `Publisher::new` drops `source_id` (task 1 left it unused).
- [x] `run.rs`: `pub fn shard_configs(config: &Config) -> Vec<ShardConfig>`, replacing `run.rs:563-576`, each entry's `source_id` from its shard's first block. `Config::source_ids()` added, and the metrics take `source_ids` from it.
- [x] `tests/harness/mod.rs`: `harness_inner` builds per-block `ChannelLabels`, per-shard `ShardConfig::source_id` and the distinct `source_ids`.

**Test** (`run.rs` tests, `each_shard_config_carries_its_own_source_id`): resolve a document with two shards on one `Source ID` (the only kind accepted until task 5), and a `Config` whose second shard's feeds are edited to another `Source ID` after resolving. `shard_configs` returns, in document order, each shard's name, its first block's `Channel ID` and its own `Source ID`.

**Mutation:** take every shard's `Source ID` from `config.feeds[0]`. The second entry carries the first shard's ID and the test fails.

---

### 5. The rule

- [x] `config.rs`: remove the check at `config.rs:1069-1081`. In the loop at `config.rs:1047-1064`, after `DuplicateFeedShard`, compare the block with the first earlier block on its shard: `ShardSourceIdsDisagree`.
- [x] `ChannelClaim` gains `source_id` and the group. `check_channel_claim`: rules 1 and 2 only on one `Source ID`; rule 3 for every earlier block on the ID; then rule 4 for every earlier block on the group with another `Source ID`, whatever its ID.
- [x] `error.rs`: remove `SeveralSourceIds`; add `ShardSourceIdsDisagree`; `source_id` on `DuplicateChannelId` and `ChannelIdOnTwoShards`; `first_shard` and `second_shard` on `ChannelInstancePortShared`; add `SourceIdsShareAPort`. Doc comments say what each prevents and at which scope.
- [x] `tests/config_document.rs:388-408`: `two_feeds_naming_different_source_ids_are_refused` states two blocks of the default shard, and now asserts `ShardSourceIdsDisagree` naming `default`. The existing unit test at `config.rs:1925-1951` gains `source_id` on its claims and keeps its assertion.

**Test** (`tests/config_document.rs`, `two_engines_on_one_channel_id_resolve_and_a_shared_port_between_them_is_refused`):
- Shard `engine-a` (32768) and shard `engine-b` (32769), each with Top-of-Book and Market-by-Price, all four blocks on `channel_id = 0` with ten distinct ports on two groups: resolves, and `Config::source_ids()` is `[32768, 32769]`.
- The same with `engine-b`'s Top-of-Book `mktdata_port` equal to `engine-a`'s: `ChannelInstancePortShared` naming both shards.
- The same with both shards on 32768: as ordered, `engine-b`'s Top-of-Book meets `engine-a`'s first, so `DuplicateChannelId` carrying `source_id = 32768` (rule 1 comes before rule 2). With `engine-b`'s depth block first, it meets `engine-a`'s Top-of-Book: `ChannelIdOnTwoShards` carrying `source_id = 32768`.
- `engine-b`'s two blocks on 32769 and 32770: `ShardSourceIdsDisagree` naming `engine-b`.

**Mutation:** apply rule 3 only when the `Source ID`s are equal. The shared-port document resolves and the test fails. Run also: apply rule 2 whatever the `Source ID`, and the first document is refused.

Second test, `two_engines_on_one_group_may_not_share_a_port_whatever_their_channel_id`: `engine-a` (32768) on `channel_id = 0` and `engine-b` (32769) on `channel_id = 1`, one group, one port in common: `SourceIdsShareAPort`. The same with both shards on 32768 resolves, and so does the same with distinct ports. **Mutation:** drop rule 4, and the first document resolves.

---

### 6. Two engines on the wire

- [x] `tests/harness/mod.rs`: `two_source_id_feeds()` and `harness_two_source_ids()`: the four blocks of task 5's first document, as `two_shard_feeds` (`harness/mod.rs:480-515`) states its blocks.
- [x] `tests/shards_end_to_end.rs`: the test below.

**Test** (`each_shards_quotes_trades_levels_and_definitions_carry_its_own_source_id`): admit `A-B` on `engine-a` and `A-B` on `engine-b` (one ticker, two engines), then a quote, a trade, a level and a clear for each. Decoding every recorded datagram: on `engine-a`'s channel instances every `Quote`, `Trade`, `LevelUpdate`, `BookClear`, `InstrumentDefinition` and `StrikeInterval` carries 32768, and on `engine-b`'s every one carries 32769. The two instruments have different `Instrument ID`s. Each trade is byte-identical on its shard's two feeds. The exposition holds one `sequence_current` series per `(source_id, feed, port_role)` on `channel_id="0"`.

**Mutation:** in `definition::compose`, write the shard's ID into the definition and `SourceId::new(32768)` into the `Instrument`. `engine-b`'s market data carries 32768 while its definitions carry 32769, and the test fails.

---

### 7. Documents

- [x] Every file under "Docs to update".
- [x] `docs/README.md`: the row for this design, beside the channel-ID row.

### 8. The re-lowering admits only its archive's shards

- [x] `dz-recorder-relower/src/relower.rs`: `relower` and `compare_archives` take `shards: &[&str]`, the shards the archived feed carries. `Admissions::list_on` declines an offer on a shard not listed and does not count it missing. Every caller and test passes the archive's shards.

**Test** (`two_engines_listing_one_symbol_relower_only_the_archives_shard`): an adapter lists `A-B` on `engine-a` and on `engine-b`, and emits a distinct quote for each. Re-lowered against `engine-b`'s archive, only `engine-b`'s quote is lowered, at the archive's `Instrument ID`, and nothing is reported missing.

**Mutation:** ignore the shard in `list_on`, and `engine-a`'s quote is lowered as `engine-b`'s instrument. Beside it, `an_archive_holding_two_shards_of_one_engine_relowers_both`, whose mutation compares the first listed shard only.

---

## Pull request 2: the file-tail transport (#253)

**Base:** #252. All tasks are in `rust/ingress/dz-ingress-filetail` unless they say otherwise. Tests use `tempfile` directories and a `TestClock` that advances itself instead of waiting, as `dz-ingress-poll/tests/polling.rs:115-160` does. Tests that need inotify are `#[cfg(target_os = "linux")]`; the rest run everywhere.

**Global constraints**

- **Vocabulary:** `GLOSSARY.md` governs identifiers, comments, test names and messages. `file series`, `line`, `cursor`, `live edge`, `writer`. No bare `source`; no `stream` for anything of ours.
- **Every new test must fail under a mutation of the code it covers.** Each task names the mutation for its central test. The mutation for each other test is found and run during the task, and listed in the PR.
- **No `unsafe`.** `#![forbid(unsafe_code)]` in the crate.
- **Order.** Tasks 1 to 6 are sequential in one crate and can be one pull request or a stack. Task 7 needs task 3. Task 8 lands last. Nothing here waits for another area; task 6's driver-level test is worth re-running once Part 3's fairness bound lands.

---

### 1. The crate, the table and the pattern

- [x] `rust/Cargo.toml`: add `ingress/dz-ingress-filetail` to `members`.
- [x] `Cargo.toml` as in the design, with each dependency's reason in a comment as the sibling manifests carry them.
- [x] `dz-ingress-core/src/config.rs`: `parse_duration` and `de_duration` become `pub`; re-export from `lib.rs`. The doc comment at `config.rs:235-243` says this is the one home now.
- [x] `src/config.rs`: `FileTailConfig`, `Start`, `AtEnd`, `JumpAfter` (`"off"` or a duration), `ConfigError`, `check()`.
- [x] `src/pattern.rs`: `PathPattern::parse(&str) -> Result<PathPattern, &'static str>`, `root()`, `match_component(depth, name) -> Option<PartialKey>`, `FileKey` with `Ord` on the tuple.
- [x] `tests/linked.rs`: `Kind::FileTail.is_linked()` and `Kind::resolve("filetail")` succeed, with a `size_of::<Option<Box<FileTailInput>>>()` line, as `dz-ingress-poll/tests/linked.rs` does.
- [x] `tests/config.rs`: every refusal from a TOML string, each asserting the message names the key and the accepted values.

**Test:** `unpadded_hours_order_by_value_and_days_order_before_hours`: under `hourly/{yyyy}{mm}{dd}/{H}`, the keys of `20261203/9`, `20261203/10`, `20261203/23` and `20261204/0` sort in that order, and `20261203/09` and `20261203/24` do not match.

**Mutation:** order `FileKey` by the matched name string, and `10` sorts before `9`.

---

### 2. Lines out of reads

- [x] `src/buffer.rs`: `LineBuffer` with `next_line(&mut self) -> Option<Range<usize>>`, `space_for_read(&mut self, read_chunk) -> &mut [u8]` (compacts, then grows up to the cap), `commit(n, stamp)`, `partial_len()`, `clear()`. Empty lines are skipped. The cap is on the bytes before the `\n`: `Oversize` when a partial line holds `max_line_bytes + 1` bytes with no `\n`, or when a whole line is longer than `max_line_bytes`.
- [x] Unit tests feed bytes directly: a line split over three reads, a `\r\n` line keeps its `\r`, an empty line is skipped; a line of exactly the cap whose `\n` arrives in the next read is delivered; a partial line of the cap plus one byte is refused; a whole line of the cap plus one byte already in the buffer is refused.

**Test:** `a_line_split_across_reads_is_delivered_once_and_whole`: `"ab"`, then `"cd"`, then `"e\nf"` yields exactly one line, `"abcde"`, and `"f"` stays held.

**Mutation:** return the held bytes as a line when a read ends without `\n`, and the test sees `"ab"`.

---

### 3. One file: connect, start positions, receive

- [x] `src/tail.rs`: `FileTailInput::new`, `connect` steps 1 to 4 for a series that does not rotate, `recv` steps 3, 4, 6, 7 and 8 (the fallback wait on every platform for now), `send` as `Fatal`, `shutdown`.
- [x] Receive stamp: `ts_ns: Some(clock.wall_ns())` taken after each `read_at`, carried by every line that read completed.
- [x] `tests/one_file.rs`, each on a temporary directory:
  - start `"end"` with the file ending mid-line; start `"beginning"`; start `"offset"` mid-line (moved to the next line start); offset past the end is `Connect { Unresolved }`;
  - the root missing at connect is `Connect { Unresolved }`, and the same input connects once the file is created;
  - a file truncated below the cursor ends with `RemoteClose`, and the next connect delivers from byte 0;
  - the file removed with no newer file ends with `RemoteClose`;
  - a quiet file returns `Liveness` at the 1 s cadence, and a budget shorter than that returns `Idle`;
  - `at_end = "stop"`: every line, then `Ended`, then `Fatal` at connect;
  - `send` returns `Fatal`;
  - two lines from one read carry one stamp; a line completed by a second read carries the second.

**Test:** `start_end_attaches_at_the_next_line_boundary`: a file holding `"one\ntw"`, connect with `start = "end"`, append `"o\nthree\n"`: the first payload is `"three"`.

**Mutation:** attach at the raw file size without aligning, and the first payload is `"o"`.

---

### 4. Rotation, the grace and the wake

- [x] `src/pattern.rs`: the walk (newer files after a key, and the newest file), pruned by partial key, returning sizes and `(device, inode)`.
- [x] `src/tail.rs`: `recv` step 5; up to `MAX_FILES_IN_GRACE` files in grace, each with its own `LineBuffer` from a per-connection pool; each one's grace deadline moved by every byte it yields; the connection ended by a rotation that would put a fifth in grace; `abandoned_bytes` at close; a removed file drained when a newer one exists; a replaced file ends the connection.
- [x] `src/wake.rs`: on Linux an inotify instance created in `connect`, the directory watches the walk asks for, the fixed-buffer event read, `AsyncFd` readiness; elsewhere the 10 ms sleep. The wait in `recv` races it against `Clock::sleep` with `poll_fn`.
- [x] `tests/rotation.rs`:
  - a day boundary: `20261203/23` to `20261204/0`, the new directory created after the reader reached the end of the old file;
  - files `9` and `10`: the reader moves from `9` to `10`, never to `10` first;
  - late lines, below;
  - a line appended to the old file after its grace is not delivered and counts in `abandoned_bytes`;
  - a writer that creates the next file early and keeps writing the old one for longer than `rotation_grace`: every line of both is delivered;
  - a partial line at the old file's end, completed during the grace, arrives whole;
  - three files inside one grace (`a_line_finished_late_in_a_file_two_rotations_back_is_delivered`): `A`, `B` and `C` rotate within `rotation_grace`, and a line completed in `A` after `C` is current is delivered;
  - one more file in grace than the cap (`one_more_file_in_grace_than_the_cap_ends_the_connection`), all recently written: the connection ends naming `rotation_grace`, and the next connect resumes at the cursor;
  - a backlog of finished files with old mtimes (`a_backlog_of_finished_files_is_read_through_without_filling_the_grace`) is read through with no `Ended` and nothing kept in grace;
  - a fixed `path` with no field connects and delivers its lines;
  - the current file removed while a newer one exists: the rest of it is delivered, then the newer file, with no `Ended`;
  - (Linux) a line written to a caught-up file is delivered without the clock advancing: the wake came from inotify.

**Test:** `late_lines_in_the_previous_file_are_delivered_during_the_grace`: write `a\n` to `14`, read it, create `15` with `b\n`, read it, append `c\n` to `14`, advance the clock by less than `rotation_grace`: the next payload is `"c"`, `late_lines` is 1, `rotations` is 1.

**Mutation:** close the previous file at the switch, and `"c"` never arrives.

---

### 5. Stall, jump, oversize line and the reconnect rule

- [x] `src/tail.rs`: the stall clock on `steady_ns`, counting connected time behind the live edge, carried across reconnects and reset only at the live edge and after a jump; `recv` step 2 sets the restart flag to jump; the jump in `connect` step 4 as a flagged restart, with `jumps` and `skipped_bytes`; the restart flag for truncation, replacement and oversize; the discard state for an oversize line and a mid-line start; the oversize ending; one stderr line per jump.
- [x] `src/buffer.rs`: a buffer grown past `INITIAL_BUFFER` shrinks back when its file closes and when its line is dropped as oversize.
- [x] `tests/reconnect.rs`:
  - a reconnect after a read error resumes at the cursor with no line lost or repeated;
  - an oversize line: `max_line_bytes = 1024`, a 2,000-byte line then `"next"`: `Ended { RemoteClose }` with the file and byte in the detail, `oversize_lines` is 1, the next connect's first payload is `"next"`;
  - `jump_after = "off"` reads an hour-long backlog to the end with no jump;
  - `a_reconnect_after_a_backoff_longer_than_jump_after_resumes_at_the_cursor`: the connection ends, the clock passes `jump_after` twice over while disconnected and lines are appended, and the next connect delivers every one of them, with `jumps` 0. Mutation: count time disconnected toward the stall;
  - `short_connections_while_behind_add_up_to_a_jump`: connections shorter than `jump_after` each, ending while behind, with the clock also passing between them; once their connected time totals `jump_after` the stall fires and the next connect jumps. Mutation: reset the carried time at connect;
  - `an_oversize_lines_newline_after_the_reconnect_still_ends_it`: the oversize line has no `\n` when the connection ends; its rest and `\n` are appended after the reconnect, then `"next"`; the first payload is `"next"`;
  - in `buffer.rs`, `a_grown_buffer_shrinks_back_when_released`: after a line of 4 MiB and a release, the capacity is `INITIAL_BUFFER`;
  - a driver-level test with `dz_ingress_core::Driver`, a recording adapter and the `TestClock`: the stall shows as `on_disconnected(RemoteClose)` then `on_connected`, and `reconnects_total{reason="remote_close"}` moves once.

**Test:** `a_stall_longer_than_jump_after_reconnects_at_the_end_of_the_newest_file`: the reader is at byte 0 of `14` (1,000 bytes), `15` (2,000 bytes) and `16` (500 bytes, ending in `\n`) exist; advance the clock past `jump_after` while connected; `recv` returns `Ended`; the next `connect` and an append of `"x\n"` to `16` make `"x"` the first payload; `jumps` is 1 and `skipped_bytes` is 3,500.

**Mutation:** resume at the cursor after a stall, and the first payload is the first line of `14`.

---

### 6. The yield

- [x] `src/tail.rs`: `YIELD_AFTER_BYTES` (bytes read), `YIELD_AFTER_LINES` (lines found, empty ones included), checked before each read and after each line, and a private `yield_once()` future (wake its own waker, return `Pending` once). If Part 3 adds a shared helper to `dz-ingress-core`, use it instead.
- [x] `tests/yield.rs`: a 4 MiB backlog of 64-byte lines polled by hand with a counting waker; a 3 MiB single line with `max_line_bytes` above it, which yields at least twice before the line is delivered; and 4,096 empty lines then one line, which yields at least once.
- [x] A driver-level test: one `FileTailInput` with a backlog and a second future that counts its polls, both polled from one `poll_fn` as `run.rs:773-787` polls drivers. The second future is polled at least once per 1,024 payloads.

**Test:** `a_backlog_yields_at_least_once_per_budget`: draining 65,536 lines returns `Pending` at least 64 times, never more than 1,024 payloads apart, and each `Pending` is followed by a wake.

**Mutation:** remove the yield, and the backlog drains with no `Pending`.

---

### 7. Counters and composition

- [x] `src/stats.rs`: `FileTailStats`, `FileTailCounts`, relaxed atomics, written by `tail.rs` at each read pass, rotation, jump, rescan and close.
- [x] `dz-venue-composition/Cargo.toml`: `dz-ingress-filetail` optional; feature `filetail = ["dep:dz-ingress-filetail", "dz-ingress-core/tokio"]`; off by default.
- [x] `dz-venue-composition/src/filetail.rs` behind `#[cfg(feature = "filetail")]`: `FileTailInputs`, `open`, `FileTailCollector` (desc and collect for the eleven series, label `connection`).
- [x] `dz-venue-composition/tests/filetail.rs` (feature-gated): a document's `[[source]]` blocks parsed from TOML text, an `AdapterContext` built from them, `open` called with no venue code; the duplicate-path refusal; the missing-block refusal; a collector registered in a fresh `prometheus::Registry` renders all eleven series per connection at 0.
- [x] `tests/dependencies.rs` still passes with the feature off and on.

**Test:** `a_filetail_block_resolves_from_the_document_with_no_venue_code`: two blocks `book-a` and `book-b` give two inputs whose `connection()` are those names, in document order, and the collector exposes `dz_ingress_filetail_lines_total{connection="book-a"}` and `{connection="book-b"}`.

**Mutation:** build each input with `ConnectionId::new("filetail")` instead of the block's `connection`, and the names do not match.

---

### 8. Throughput and the docs

- [x] `tests/throughput.rs`, `#[ignore]`: write 10,000,000 lines of 100 bytes across two rotated files, drain them through `recv` in a release build, print lines per second and bytes per second, and assert at least 1,000,000 lines per second (about 16 times the 60,000 the motivating venue reaches across its series). The PR states the measured figure and the host.
- [x] The docs listed in the design.

**Test:** `drains_at_least_a_million_lines_a_second` (run with `cargo test --release -- --ignored`).

**Mutation:** set `READ_CHUNK` to 16 bytes, and the rate falls below the floor.

## Pull requests 3 and 4: the loop

Two pull requests, stacked: **#254 (time) on #253, then #255 (fairness) on #254.**

### Constraints for both pull requests

- **Vocabulary:** `GLOSSARY.md` governs identifiers, comments, test names and messages. "Source" is never bare: "upstream source", "`[[source]]` block", or "input".
- **Every new test must fail under a mutation of the code it covers.** Each task names the mutation for its central test. The mutation for each other test is found and run during the task and listed in the PR.
- **A document and an adapter valid today keep their meaning.** Every existing test stays green without changing what it asserts. The exception is the two test `block_on` helpers in task 6, which change how they poll and not what any test asserts.
- **No test sleeps.** Time is a `ManualClock`, the driver suite's `TestClock`, or a stepped clock like `threaded.rs:983-1010`.

## Pull request 3: the time hook (#254)

Tasks 1 to 4 land in order. Task 5 (docs) lands in the same PR.

### 1. `on_tick`, `TICK_INTERVAL` and `RecordedTicks` in `dz-adapter-core`

- [x] `src/tick.rs`: `TICK_INTERVAL`, `RECORDED_TICK_TAIL`, `RecordedTicks` with `new`, `up_to` and `tail`, per "Replay" rules 1 to 5. Saturating arithmetic throughout. Re-export from `src/lib.rs`.
- [x] `src/adapter.rs`: `fn on_tick(&mut self, now_ns: u64, out: &mut dyn EventSink)`, defaulted to nothing, after `on_disconnected`. Its docs state when it is called, the clock, the sink table, the threaded model and offline runs, and tell an adapter to compute a deadline as `recv_ts_ns + grace`, clamped to the last `now_ns` it was handed only when the stamp sits more than a step threshold below it, because receive stamps are not clamped after a clock step and a clamp on every payload would differ between a live and an offline run. The trait note at `:19-29` names both pure functions.
- [x] `src/sink.rs`: `payload_scope`'s doc widened as in "Docs to update".
- [x] `src/threaded.rs`: `Decoder`'s doc says a decoder is never ticked.
- [x] `tests/adapter_is_usable.rs`: an adapter that does not implement `on_tick` still compiles and the default emits nothing.

**Test:** `recorded_ticks_hand_out_each_tick_once_and_a_tick_at_a_stamp_comes_before_it`. Stamps `t0`, `t0 + 35ms`, `t0 + 50ms`, `t0 + 20ms`: the first yields nothing, the second yields `t0+10ms`, `+20ms`, `+30ms`, the third yields `+40ms` and `+50ms`, the fourth (earlier) yields nothing, and `tail(RECORDED_TICK_TAIL)` yields `+60ms` through `+1050ms`, 100 ticks.

**Mutation:** compare with `<` instead of `<=` in `up_to`, and the tick at `+50ms` is missing from the third call.

### 2. Every forwarder forwards `on_tick`

- [x] `dz-venue-composition/src/registry.rs`: `ThreadedAsInline::on_tick` forwards to `held()`.
- [x] `dz-publisher-runtime/src/run.rs`: `SharedAdapter::on_tick` forwards, with a line saying the runtime ticks the shared box and not this delegate.
- [x] `dz-publisher-runtime/src/threaded.rs`: `ConnectionAdapter::on_tick` forwards, with the same line.

**Test:** in `registry.rs`'s tests, `a_threaded_venues_inline_handle_forwards_the_tick`: `Venue::threaded` over an adapter that counts `on_tick` calls and records `now_ns`; calling `venue.adapter.on_tick(7, &mut sink)` reaches it once with `7`. A test of the same shape covers `SharedAdapter` in `run.rs`.

**Mutation:** delete `ThreadedAsInline::on_tick`, and the default answers: the count stays 0.

### 3. The tick body calls the hook

- [x] `run.rs`: `TICK` is `dz_adapter_core::TICK_INTERVAL`.
- [x] `run.rs`: `TickSink<'a, E: EventSink + ?Sized>`, forwarding `event`, `desynchronised` and `payload_scope` (remembering whether a scope is open), dropping `upstream_message`, `upstream_identity` and `drained`. Every method written out, per `run.rs:1631-1637`.
- [x] `Publisher::unix_ns(&self) -> u64`, reading its clock.
- [x] `Ticker`: becomes `pub`, gains `last_tick_ns: u64`. `pub struct Tick { pub now_ns: Option<u64> }`. `Ticker::tick(publisher, adapter, tick: Tick)` is the one entry to the tick body: after `poll_listings` and before `owed_snapshots`, when `now_ns` is `Some`, compute `max(last_tick_ns, now_ns)`, store it, call `held.on_tick` with it and `&mut TickSink::new(&mut *publisher)`, then close any scope the adapter left open. The clamp is here and nowhere else.
- [x] Both callers (`tick_loop`, the threaded tick closure at `threaded.rs:871-874`) build `Tick { now_ns: Some(publisher.unix_ns()) }`.

**Test:** `tests/time_hook.rs`, `a_unit_held_from_a_payload_is_released_by_the_tick_with_no_payload_after_it`. A harness publisher in a `RefCell`, a `ManualClock`, and an adapter that, on a payload naming an admitted instrument, holds a quote with deadline `recv_ts_ns + 500ms` and emits it from `on_tick` once `now_ns` reaches the deadline. Deliver one payload by calling `on_payload` with the publisher as the sink (as `examples/loopback_publisher.rs:333` does). Advance 400 ms, tick: the mktdata recorder holds no quote. Advance to 600 ms, tick: it holds exactly one quote with the payload's `source_ts_ns`.

**Mutation:** remove the `on_tick` call from `Ticker::tick`, and the quote never reaches the recorder. Beside it, `a_tick_with_no_time_calls_no_hook`: `Tick { now_ns: None }` runs the body and the hook count stays 0.

Second test, `a_tick_is_not_an_upstream_message_to_the_idle_guard`: a feed whose `idle_guard` is 1 s, an adapter whose `on_tick` calls `upstream_message` and emits nothing, no payloads. Ticking every 10 ms across 3 s never returns `Exit::IdleGuard`. **Mutation:** forward `upstream_message` in `TickSink`, and the guard fires after one window.

Third test, `the_clock_the_hook_reads_does_not_go_backwards`: step the `ManualClock`'s Unix reading back by a second between two ticks (`ManualClock::step_unix_ns`, `clock.rs:171-173`); the second `now_ns` equals the first.

### 4. The re-lowering ticks from the recorded stamps

- [x] `dz-recorder-relower/src/relower.rs`: a `RecordedTicks::new(TICK_INTERVAL)` for the window. Before each payload's `on_payload`, call `adapter.on_tick(t, &mut collector)` for each `t` in `up_to(archived.recv_ts_ns)`. After the loop, the same for `tail(RECORDED_TICK_TAIL)`. Tick events take the last payload's index and stamp, with `event_index` continuing after that payload's events.
- [x] The module note (`relower.rs:13-25`) gains a fourth load-bearing point: ticks come from the stamps, so one archive gives one re-lowering.

**Test:** `a_time_driven_adapter_relowers_identically_twice_and_in_stamp_order`. An archive of two payloads 2 s apart; the adapter holds a quote from the first and releases it 500 ms later, and maps the second to a quote of its own. Re-lowered twice from fresh adapters, the two `messages()` are equal. In each, the released quote comes after the first payload's messages and before the second payload's. A one-payload archive re-lowers to one released quote, from the tail.

**Mutation:** call the ticks after `on_payload` instead of before, and the released quote follows the second payload's quote. Drop the tail, and the one-payload archive re-lowers to nothing.

### 5. Docs for the hook

- [x] `BRINGING-UP-A-FEED.md`: the `on_tick` paragraph in "1. Implement the adapter" (what it may do, close on payload stamps too) and the offline note in "4. Prove it offline".
- [x] Follow-up issue: the venue derivation in `dz-recorder-venue` drives no ticks.

**Test:** none of its own. The doc test in `adapter.rs` that shows an adapter holding and releasing a unit compiles and runs.

## Pull request 4: fairness (#255)

Task 6 lands before task 8. Task 7 lands before task 8. Task 9 needs nothing from 6 to 8 and may land first, in this PR or in its own. Task 10 lands last.

### 6. The driver ends a turn and yields

- [x] `dz-ingress-core/src/driver.rs`: `TURN_BUDGET`, `TURN_PAYLOADS`, a private `YieldOnce`, and the turn accounting in `pump` per Decision 2. The reset on a first-poll `Pending` sits beside `events.drained()` (`driver.rs:584-587`).
- [x] `pump`'s first-poll `Pending` branch returns `Pending` to the task once before it awaits `recv`, and resets the turn there (Decision 2).
- [x] `Driver`'s doc gains a bullet under "What it decides": a turn, and why.
- [x] `dz-ingress-core/tests/driver.rs:62-74` and `dz-ingress-poll/tests/polling.rs:98-108`: `block_on` re-polls while the future woke itself, and still panics on a `Pending` with no wake, so the suites still catch an await on something outside the process.

**Test:** `an_input_that_stays_ready_ends_its_turn_on_the_clock_and_on_the_count`. Drive `Driver::run` by hand with a waker that counts wakes. (a) A scripted connection of 1,000 ready payloads whose adapter advances the `TestClock` by 200 µs per payload: `run` returns `Pending` with a self-wake after at most 5 payloads each time. (b) The same with a clock that never moves: `Pending` after exactly `TURN_PAYLOADS` payloads each time.

**Mutation:** remove the time check, and (a) runs 256 payloads per turn. Remove the count check, and (b) never returns `Pending`.

**Test:** `a_transport_that_yields_on_its_own_hands_the_task_back_every_time`: an `Input` whose `recv` wakes itself and returns `Pending` once, then a payload, every time. `Driver::run` polled by hand returns `Pending` to its caller once per such yield, and every payload arrives.

**Mutation:** await `recv` straight after `drained()`, and `run` never returns `Pending`.

### 7. `dz_publisher_tick_lateness_seconds`

- [x] `dz-publisher-metrics/src/buckets.rs`: `TICK_LATENESS_BUCKETS`, with its reason.
- [x] `src/metrics/process.rs`: the histogram, labelled as every process series is, and `observe_tick_lateness(seconds: f64)`.
- [x] `src/lib.rs:27-56` and `README.md`: listed as a proposal. `tests/normative_names.rs`: in `PROPOSED_NAMES`.

**Test:** `the_tick_lateness_buckets_bound_the_inline_turn`: `TICK_LATENESS_BUCKETS` holds `0.001` and `0.002` and its top bound is at least `5.0`; `observe_tick_lateness(0.0015)` lands in `le="0.002"` and not in `le="0.001"`.

**Mutation:** drop `0.002` from the buckets, and the test fails.

### 8. The inline loop checks the tick between turns

- [x] `dz-publisher-runtime/src/inline.rs` (new, `pub mod inline` in `lib.rs`): `publish` per Decision 2, with the module note stating the bound. It is generic over the event sink and the driver `Clock`, and takes its ticks from a crate-private `TickSource`, as the design's overview states. `WallTicks` is the live tick implementation. #256 adds a recorded one, so keep the seam narrow and do not read the clock for the tick anywhere but in `WallTicks`.
- [x] `run.rs`: `poll_run` and `RunStep`; `poll_first_fatal_run_to_give_up` becomes a loop over `poll_run`. `tick_loop` is deleted. `compose_and_run` selects `inline::publish` against `signalled()`.
- [x] `Tick` gains `late: Duration`, which `Ticker::tick` records through `publisher.metrics().process().observe_tick_lateness`.
- [x] `threaded.rs`: `publish` keeps `due_ns`, reads `steady_ns` before each `Drain::apply` and runs the tick body first when it is due, keeps the `Sleep` only to wake a quiet loop, and passes the lateness in the `Tick`.

**Test:** `inline.rs`'s tests, `an_input_that_stays_ready_delays_the_tick_by_at_most_one_turn`. A stepped clock (`threaded.rs:983-1010`), two scripted always-ready inputs whose adapter advances the clock 200 µs per payload, 5,000 payloads each, a tick closure that records each start time and its due time. Every recorded lateness is at most `TURN_BUDGET + 200µs`. The two inputs' handed-over counts never differ by more than one turn (`TURN_BUDGET / 200µs + 1` payloads) at any tick.

**Mutation:** check the tick once per pass instead of before each run, and with two inputs the lateness reaches two turns.

Second test, `tests/fairness.rs`, `heartbeats_keep_their_interval_while_an_input_drains_a_backlog`: a harness publisher (`heartbeat_interval` 1 s) with no listings, driven by `inline::publish` with one scripted input of 25,000 ready payloads, each advancing the `ManualClock` by 200 µs (5 s of backlog), mapped by an adapter that names a message type and emits nothing, then a fatal end. The mktdata recorder holds at least 5 heartbeats, and consecutive heartbeats' `Send Timestamp`s are at most `1s + TICK + TURN_BUDGET + 200µs` apart. `dz_publisher_tick_lateness_seconds_count` is above 400.

**Mutation:** remove the yield from `pump` (task 6), and the recorder holds one heartbeat from the first tick and none during the backlog.

Third test, in `threaded.rs`, `a_threaded_backlog_delays_the_tick_by_at_most_one_batch`: a real tokio runtime and clock, a queue kept full, an `apply` that spins 100 µs per batch, for 300 ms. Every recorded lateness stays under a bound well below what tokio's cooperative budget allows (about 128 batches, 12.8 ms), with margin for a loaded host. **Mutation:** tick only when the `Sleep` fires, and the lateness passes the bound.

### 9. Driver policy per `[[source]]` block

- [x] `dz-ingress-core/src/config.rs`: `PolicyOverrides`, `IngressConfig::policy_with`; `policy` delegates.
- [x] `dz-publisher-runtime/src/config.rs`: the five keys on `SourceSection`; `resolve_sources` (`config.rs:1718`) builds each block's `PolicyOverrides` and resolves it against `[ingress]`; `Config::connection_policies` and `Config::policy_for`.
- [x] `error.rs`: `StartupError::ConnectionPolicy { name: String, #[source] cause: ConfigError }`, whose message names the block.
- [x] `run.rs`: each driver gets `policy_for(input.connection())`; the lockstep line per block. `threaded.rs`: `spawn` takes the policy per input; `threaded::run` passes it; `tests/threaded.rs` updated.

**Test:** `tests/config_document.rs`, `a_block_overrides_ingress_for_its_own_connection_and_no_other`. `[ingress] idle_timeout = "60s"`, block `a` states nothing, block `b` states `idle_timeout = "15m"` and `connect_timeout = "10s"`: `policy_for(a)` is `[ingress]`'s policy, `policy_for(b)` has 15 min and 10 s and `[ingress]`'s backoff.

**Mutation:** have `policy_for` return `Config::ingress` for every connection, and `b`'s values are lost.

Further tests: a document stating the keys once in `[ingress]` and two blocks resolves both to that policy (the compatibility case); `reconnect_backoff_initial = "40s"` in one block under the default maximum is refused with `ConnectionPolicy` naming that block; a block stating `idle_timeout = "0s"` is refused naming it; an unknown key in a block is still refused.

### 10. Docs for fairness

- [x] `rust/publisher/README.md`: the bound, both models, and the threaded queue limit.
- [x] `run.rs` module note, `MAX_LIVE_HOLD`'s doc, `TURN_BUDGET`'s doc.
- [x] `BRINGING-UP-A-FEED.md`: the per-block keys in the guide's section on several upstream connections for one feed, and the polled-input paragraph at `:717-728`.
- [x] Close #183 from this PR.

**Test:** none of its own. The README's PromQL rule for tick lateness is evaluated against an exposition in the metrics crate's tests, as the other README rules are.

## Pull request 5: replay of several connections (#256)

**Base:** #255.

### Constraints for this pull request

- **Vocabulary:** `GLOSSARY.md` governs. Say `[[source]]` block or upstream source, never bare "source", in new prose and identifiers. Say fan-out, never `tee`, and do not cite the `[adapter.tee]` key in new prose.
- **Every new test fails under a named mutation.** Each task names the central one. Other tests' mutations are found and listed in the PR.
- **The directory replay keeps its output.** Task 1's golden stays green, unchanged, through every later task.
- **Order.** Task 1 lands first, alone. Task 2 needs nothing else. Task 3 needs task 2. Task 4 needs task 3. Task 5 needs task 4. Tasks 6 and 7 need task 5 and can land in either order. #254 and #255 have landed below this pull request, so task 4 calls the hook and uses `inline::publish`.

---

### 1. Pin the directory replay

- [x] `publisher/dz-publisher-runtime/tests/replay_directory.rs`: a fixture directory of five payloads with distinct bytes, under names whose string order differs from their numeric order (`1.json`, `10.json`, `2.json`, ...). Drive `ReplayInput::open(ConnectionId::new("primary"), dir)` through `dz_ingress_core::Driver` with an adapter that logs every call (`on_connected`, `on_payload` with connection and bytes, `on_disconnected` with reason) and leaves out `recv_ts_ns`, which is the wall clock here. Append what `ReplayInput::sent` holds and the error the driver returns. Paused tokio clock.
- [x] Commit the log as `tests/fixtures/replay-directory.events`, produced on `main` before any other task.

**Test:** `a_directory_replay_emits_what_it_emitted_before`: the log equals the committed file byte for byte.

**Mutation:** sort the entries in reverse in `ReplayInput::open` (`replay.rs:114`), and the log differs.

---

### 2. The upstream object format, version 2, in its own crate

- [x] New crate `rust/recorder/dz-recorder-upstream`: move the layout half of `dz-recorder-archive/src/upstream.rs` (constants, `UpstreamConnection`, `RecvTsKindLabel` re-export, `UpstreamFormatError`, `UpstreamMessage`, `UpstreamSegmentWriter`, `UpstreamObjectReader`). Workspace member; `version.workspace`. Dependencies: `dz-recorder-core`, `dz-adapter-core`, `serde`, `thiserror`.
- [x] `dz-recorder-archive/src/upstream.rs` keeps `publish`, `UpstreamManifest`, `PublishedUpstreamObject`, `upstream_object_extension` and re-exports the moved items. `lib.rs:28` unchanged.
- [x] Version 2: `UpstreamRecord`, the kind byte, `write_connected`, `write_disconnected`, `next_record`, and `next_message` skipping connection records. Reader accepts versions 1 and 2. `UPSTREAM_FORMAT_VERSION = 2`, `OLDEST_UPSTREAM_FORMAT_VERSION = 1`. The two new error variants; `Truncated` inside a connection record.
- [x] Move `UPSTREAM-OBJECT-FORMAT.md` and the layout tests; document version 2 and the reason codes.
- [x] Commit a version 1 object written by the current writer as `tests/fixtures/version-1.dzus`, before the version changes.
- [x] The message bound: 1 GiB in version 2, 8 MiB for a version 1 record on read; the writer refuses longer. A test pins the file tail's most `max_line_bytes` at or below it.

**Test:** `connection_records_round_trip`: write connected, message, disconnected (`rate_limit`), connected, message; `next_record` returns the five in order with their stamps and reason; `next_message` returns the two messages. Beside it: `a_version_1_object_still_reads` against the fixture, and `reason_codes_are_the_position_in_disconnect_reason_all`, pinning `0..=3` to the four tokens.

**Mutation:** decode kind `2` without reading its reason byte, and the round trip misreads every record after it.

**Test:** `each_version_admits_its_bound_and_refuses_one_byte_more`: the length check accepts 1 GiB and refuses 1 GiB plus one byte in version 2, and accepts 8 MiB and refuses one byte more in version 1, without allocating either. Beside it: the round trip carries a 9 MiB message in version 2; `a_version_1_record_over_its_bound_is_refused`; and `the_bound_is_the_most_a_file_tail_line_may_be` with `the_most_a_line_may_be_is_the_upstream_objects_bound` in the file tail, pinning both at 1 GiB, since no crate depends on both. **Mutation:** set the version 2 bound back to 8 MiB, and the round trip and the pin fail.

---

### 3. `Recording` and the order

- [x] `publisher/dz-publisher-runtime/Cargo.toml`: depend on `dz-recorder-upstream`.
- [x] `replay.rs`: `ReplayError`, `Step`, `Recording::from_records`, `Recording::open`, `Recording::steps`. Name resolution against the declared set; set equality; the validation rules; zstd magic detection.
- [x] Record order (step 2), opening connects at `t0` (step 1), lazy ticks from `t0` (step 3), closing ends (step 4). `MAX_REPLAY_WINDOW` and `ReplayError::WindowTooLong`.

**Test:** `steps_follow_record_order_whatever_the_stamps`: records `a1`@105, `b1`@110, `a2`@100, in that order, give `a1`, `b1`, `a2`. A merge by stamp would give `a1`, `a2`, `b1`. Beside it:
- `the_tick_grid_starts_at_the_first_payload`: records @200, @100, @235 give ticks at 210, 220 and 230, all before the record @235, and none before the record @100.
- `connection_steps_before_the_first_payload_get_no_ticks`: `b` connects @100 before `a`'s first payload @30; `b`'s connect gets no tick before it, and the first tick, @40, follows the payload.
- `a_window_longer_than_a_day_is_refused`: two records 24 hours and 1 ns apart are `WindowTooLong` naming both stamps; 24 hours apart opens.
- `a_tick_at_a_payloads_stamp_comes_before_it`: payloads at `t`, `t + TICK`, `t + 3 * TICK` give payload, tick(`t + TICK`), payload, tick(`t + 2 * TICK`), tick(`t + 3 * TICK`), payload, then the tail ticks through `t + 3 * TICK + RECORDED_TICK_TAIL`, then the closing disconnects.
- `a_disconnect_and_reconnect_are_steps`; `connected_twice_is_refused`; `a_message_on_a_closed_connection_is_refused`; `undeclared_and_missing_names_are_refused`; `an_empty_window_is_refused`; `a_compressed_object_is_refused_by_name`.

**Mutation:** merge the connections by stamp, and `steps_follow_record_order_whatever_the_stamps` fails. Start the grid at the smallest stamp, and `the_tick_grid_starts_at_the_first_payload` fails. Start it at the first record, and `connection_steps_before_the_first_payload_get_no_ticks` fails. Drop the window check, and the refusal test fails.

---

### 4. The cursor, the inputs, and the recorded tick source

- [x] `replay.rs`: the cursor; `RecordingInput` (`Input`); `RecordedClock` (`dz_ingress_core::Clock`); `RecordedTickSource`; `Recording::into_parts`. The pass-over rule for a connection the driver dropped.
- [x] `replay.rs`: `RecordedTickSource` implements #255's `TickSource` from the cursor, as the design's overview states. Its `Tick` steps come from `dz_adapter_core::RecordedTicks`, tail included.
- [x] The tick body calls `Adapter::on_tick` with the tick's adapter time when it has one, and skips the hook when it has none.
- [x] `Tick` gains `listings: Listings` (`Gate`, `Now`, `Skip`) and `Publisher` gains `poll_listings_now`. `WallTicks` says `Gate`. `RecordedTickSource` says `Now` on a recorded tick `LISTING_POLL` after the last poll, `Skip` on other recorded ticks, and `Skip` on every wall tick.
- [x] `Tick` gains `snapshots: Snapshots` (`Clock`, `At(ns)`, `Skip`): which clock the periodic snapshot rotation reads. `WallTicks` says `Clock`. `RecordedTickSource` says `At` with the step's time on a recorded tick, and `Skip` on every wall tick. Recovery snapshots go out on the next tick whatever it says.
- [x] Unit tests in `replay.rs`, paused tokio clock, an adapter that logs every call (`poll_listings`, `on_connected`, `on_payload` with connection and `recv_ts_ns`, `on_disconnected` with reason, `poll_upstream`), driven by `inline::publish` with the real tick body (`Ticker::tick` on a harness `Publisher`), so the listings gate is the one a run uses.

**Test:** `the_adapter_sees_the_recordings_order`: two connections, interleaved payloads, one stamp shared by both and one that goes backwards. The log, after the startup poll the test makes and the settle ticks (collapsed), is: `on_connected(a)`, `on_connected(b)`, then payloads in record order with their recorded stamps, then `poll_listings` exactly at the recorded ticks `LISTING_POLL` apart, then `on_disconnected(a)`, `on_disconnected(b)`. Beside it:
- `no_adapter_call_but_the_startup_poll_comes_before_the_settle_deadline`: the settle ticks run and a definition reaches the reference-data port, and the adapter sees no call but the startup poll before the settle deadline. (The startup poll before every driver is `compose_and_run`'s, unchanged at `run.rs:663-678`.)
- `a_catalogue_payload_is_admitted_at_the_next_recorded_listings_poll` (#152): an adapter that offers what its first payload listed, on a harness `Publisher`. A market-data payload 0.5 s after the catalogue emits nothing; one after the first recorded tick `LISTING_POLL` past the startup poll emits an event.
- `a_connection_that_closes_and_reopens_mid_window`: `b` gets `on_disconnected(b, timeout)` and `on_connected(b)` at their recorded places, `a`'s payloads in between are delivered, and none of `b`'s are.
- `a_refused_connect_passes_the_connection_over`: `on_connected(b)` errs once; `b`'s payloads until its next recorded connect are not delivered, and the stderr count names them.
- `every_close_is_delivered_before_the_process_ends`: the run returns the consistency guard only after both closing `on_disconnected` calls.
- `two_replays_at_different_host_speeds_log_the_same_calls`: the harness `Publisher`'s clock gains 0 ms per payload in one run and 300 ms in the other, and the adapter call logs are equal.
- `a_replays_periodic_snapshots_fall_on_recorded_time`: a depth feed of one admitted instrument with a snapshot due every 100 ms, replayed with the harness clock gaining 0 ms and 300 ms per payload: the snapshots come between the same payloads in both runs, and none comes before the first connect. Mutation: have recorded ticks say `Snapshots::Clock`, and the settle ticks take about fourteen snapshots before the first connect.
- `the_time_hook_sees_recorded_times`: the hook is called at `t0 + k * TICK`, between the same payloads, and never during the settle ticks.

**Mutation:** let `RecordingInput::recv` take the next payload step whoever owns it, and `the_adapter_sees_the_recordings_order` fails. Return as soon as no `Connected` remains in `connect`, without waiting for the cursor to be spent, and `every_close_is_delivered_before_the_process_ends` fails. Make recorded ticks say `Listings::Gate`, and the #152 test and `two_replays_at_different_host_speeds_log_the_same_calls` fail.

---

### 5. The composition

- [x] `run.rs`: `replay_plan`; the directory branch moved unchanged; the file branch opens a `Recording` with the declared set (the enabled `[[source]]` names, or the venue's one transport). `StartupError::ReplayRecording`.
- [x] Inputs from `into_parts`; the `connections` list from them; the inline branch for any venue under a recording; no `send_live_per_batch`; the `decode_threads` line; the startup line naming the object, the connections, counts and window.
- [x] `venue/dz-venue-composition/src/config.rs:271`: the doc comment.

**Test:** `a_recording_is_replayed_under_the_documents_names` (unit test of `replay_plan`): a document declaring `book`, `trades`, `catalogue` in that order and an object whose header declares `catalogue`, `book`, `trades`; the plan's inputs carry those three `ConnectionId`s, in document order, and each input's first payload is that connection's first record. Beside it: a directory path yields `ReplayPlan::Directory` named after the primary; an undeclared header name is `ConnectionsDisagree`; a threaded venue under a recording takes the inline branch.

**Mutation:** assign `ConnectionId`s by header index in document order instead of by name, and the first payload of `book` is a `catalogue` record.

---

### 6. Replay equals the live run it recorded

- [x] A unit test in `replay.rs`, because the recorded tick source is crate-private: a two-connection adapter whose events depend on both connections (it emits a quote for an instrument only once both `a` and `b` have reported it, and copies `recv_ts_ns` into `source_ts_ns`). A static listing set admitted by the startup poll.
- [x] Live run: two scripted `Input`s under a paused clock. Each sleeps until its next stamp and yields it with `ts_ns: Some(stamp)`, and `b` ends once with `Ended { reason: Timeout }` and reconnects. Each also writes what it delivered, and its connects and ends, into one shared `UpstreamSegmentWriter`. Distinct stamps, so the live interleaving is the paused clock's and unambiguous.
- [x] Replay the object through `inline::publish` with `RecordingInput`s.
- [x] Docs: `BRINGING-UP-A-FEED.md` §4, `:729-738`, `:815-825`; the `replay.rs` module doc.

**Test:** `a_replay_emits_what_the_live_run_emitted`: the two event logs are equal. Beside it: `replaying_twice_emits_the_same_events`.

**Mutation:** return `ts_ns: None` from `RecordingInput::recv`. The driver then stamps with `RecordedClock::wall_ns`, the largest stamp taken so far, which equals a payload's own stamp while stamps rise. So the fixture holds one stamp that goes back within a connection (`a`@100, then `a`@90), and the test asserts that payload's `recv_ts_ns` is 90. Under the mutation it is 100, and the test fails.

---

### 7. The offline exercise through `run()`

- [x] `adapter/dz-adapter-uds/examples/write_records.rs`: `--object <path>` and a repeatable `--connection <name>=<symbol,...>` write the records as one upstream object, interleaving the connections by stamp.
- [x] `publisher/dz-publisher-runtime/examples/replay.sh`: a second pass with a document declaring two `[[source]]` blocks (`primary` and `upstream-partition`) and `path` naming the object, each connection carrying its own symbols. The Go subscriber's output must hold quotes for both connections' symbols.
- [x] `README.md:98`, `RELEASING.md:64`, `rust/recorder/README.md:100`: the new crate.

**Test:** the second pass of `replay.sh`: market data for every symbol of both connections is decoded.

**Mutation:** build only the first recorded connection's input in `replay_plan`, and the second connection's symbols never appear.

## Later: Part 5

Designed now, built after this stack. Each block below becomes or updates an issue.

These tasks belong to later issues, not to this stack. Each issue cites the section above it builds.

**Global constraints**, as in the plan format: `GLOSSARY.md` governs every identifier, test name and message; every new test fails under a named mutation; a document and an adapter valid on `main` keep their meaning, and every existing test stays green without changing what it asserts.

### Issue #257: stated Instrument IDs

**Order.** #257 lands after Part 1's record scope (#252), because the collision rule is scoped per record. Task 1 and task 2 are independent. Task 3 needs both. Task 4 needs task 1. Task 5 needs task 3. Task 6 lands before task 3, so no consumer in the repository reads instrument 0 as "none" once the runtime can publish it.

#### 1. The record: version 6

- [x] `state.rs`: `IdAllocation::Stated`; `FORMAT_VERSION_STATED = 6`; `STATED_TAG = "stated"`; `version`, `tag`, `from_tag`, `layout_version` and `derivation` (`None`) cover it.
- [x] `StateRecord::load`: accept version 6 only with allocation `stated` and a keyed header, whose last field is the shard map or `-`; a line carries a `Source ID` exactly when it is not `-`; refuse a second number other than 0 (`Malformed`); the `ZeroId` check becomes `instrument_id == 0 && allocation != Stated`; refuse `u32::MAX` under version 6 as `RecordError::ReservedId { line }`; base entries skip `IdNotBelowNext`; appended lines mint any unheld ID whose key is unheld.
- [x] `StateRecord::encode` writes version 6 for `Stated`. `starts_an_appended_line` needs no change (`0` is digits).
- [x] `FIRST_INSTRUMENT_ID`'s doc says it stays 1 for the other allocations and that `"stated"` mints nothing.

**Test:** `a_stated_record_holding_instrument_id_0_round_trips`: a version-6 base, in both forms (shard map `-` and a map of two), with entries `0`, `7` and a delisted `3`, plus an appended line minting `1` out of order, encodes and decodes to itself. Beside it, `instrument_id_0_is_still_refused_outside_the_stated_layout`: the same entries in a version-4 `sequential` record are `RecordError::ZeroId`.

**Mutation:** drop `&& allocation != Stated` from the zero check, and the round-trip test fails with `ZeroId`. Remove the condition entirely, and the version-4 test fails.

#### 2. `ListingSink::list_stated`

- [x] `sink.rs`: the defaulted method, its doc (declaration, collision and moved rules, why it is defaulted), and a doctest showing an adapter calling it.
- [x] `instrument.rs:8-21`: the narrowed rule. `lib.rs` crate doc: one paragraph.

**Test:** in `dz-adapter-core/tests/adapter_is_usable.rs`, `a_sink_that_implements_only_list_on_answers_list_stated_with_list_on`: the existing double, which records its offers, is offered through `list_stated` and records the offer and returns its own handle.

**Mutation:** make the default return `None`, and the test fails.

#### 3. Admission under `"stated"`

- [x] `registry.rs`: `offer_with`, `offer_stated`, the `list_stated` override; the declaration check; the moved-ID check in `reoffer` and `admit`; `StatedIdReserved`; `in_use` under `Stated`; `below_floor: false` under `Stated`; the `IdSpaceExhausted` guard exempts `Stated`; `MovedId`, `take_moved_ids`, `MAX_REPORTED_MOVED_IDS = 64`; `Counts::declined_stated_id_mismatch` and `declined_id_moved`; `count_refusal` branches.
- [x] `Registry::open`: `StatedWithoutVenueKey`, `ForgettingUnderStatedIds`, `StatedAllocationChanged`; `next_id` 0 for a missing record under `Stated`.
- [x] `refusal.rs`: the four variants with docs; `IdUnavailable`'s doc and message cover a stated ID.
- [x] New `dz-publisher-refdata/tests/stated.rs`.

**Test:** `tests/stated.rs`, each asserting counts and named reports:
- `a_stated_id_survives_a_restart` and `instrument_id_0_is_published_persisted_and_reloaded`: key `a` stated as `0`; `definition_tick` yields a definition with `instrument_id == 0`; reopen on the same store; a re-offer recalls `0`.
- `two_registries_with_no_shared_state_agree_on_every_id`: keys `a`, `b`, `c` stated `0`, `5`, `9`, offered in opposite orders to two empty stores, publish the same IDs.
- `a_collision_is_refused_and_names_the_holder`: `a` and `b` both state `7`; `b` is `IdUnavailable`, `declined_id_unavailable == 1`, and `take_unavailable_ids` names `b` with holder `a`, `below_floor == false`.
- `a_moved_id_is_refused_after_a_restart` and `a_moved_id_on_a_published_instrument_stands_and_is_counted`: `a` as `5`, then `a` as `6`; refused (or kept under `5`), `declined_id_moved == 1`, `take_moved_ids` names `a`, `5`, `6` and `published`.
- `an_offer_with_no_id_is_refused_under_stated` and `a_stated_id_is_refused_under_another_allocation`.
- `u32_max_is_refused_as_reserved`.
- One test per new `RefdataError` at open.
- The existing `identity.rs`, `derived.rs` and `venue_key.rs` pass unchanged.

**Mutation:** in `admit`, take the recalled entry's ID without comparing it with the stated one, and `a_moved_id_is_refused_after_a_restart` fails (the instrument is admitted under `5`). Skip building `in_use` under `Stated`, and the collision test fails. Mint `self.next_id` instead of the stated ID, and the agreement test fails.

#### 4. `seed` refuses a stated record

- [x] `seed.rs`: `SeedError::RecordIsStated`, checked before anything is written.

**Test:** `a_seed_into_a_stated_record_is_refused_and_writes_nothing`: a version-6 record in a store; `seed` returns `RecordIsStated`; the store's bytes are unchanged.

**Mutation:** remove the check, and the merge writes a version-6 record holding the seed's entries, and the test fails on the unchanged-bytes assertion.

#### 5. The runtime

- [x] `config.rs`: `IdAllocationKey::Stated`, the `id_allocation` doc, `StatedWithoutVenueKey` and `ForgettingUnderStatedIds` at resolve; `error.rs`: the two `StartupError` variants.
- [x] `publisher.rs` forwarding loop: `declined_stated_id_mismatch` under `config`; `declined_id_moved`, and `declined_id_unavailable` under `"stated"` only, under `schema`. `take_moved_ids` passthrough.
- [x] `run.rs`: `moved_id_line`, one per `MovedId` beside `run.rs:1481-1483`; two exit-report lines beside `run.rs:1313-1320`.
- [x] Documentation: `BRINGING-UP-A-FEED.md` section 5 and `dz-publisher-refdata/src/lib.rs`, as the Design's "Documentation" list says. No test parses the guide, so this lands with the code it describes.

**Test:** in `tests/config_document.rs`, `id_allocation_stated_resolves_only_under_the_venue_key` and the forgetting refusal. In the publisher's tests, `a_moved_id_moves_the_schema_load_error_and_a_mismatch_moves_config`: a scripted adapter states a moved ID and an undeclared one; the exposition shows `refdata_load_errors_total{reason="schema"} 1` and `{reason="config"} 1`. A second case under `"derived_key"` asserts a derived collision still moves neither.

**Mutation:** forward `declined_id_moved` to nothing, and the `schema` assertion fails. Forward `declined_id_unavailable` under every allocation, and the `"derived_key"` case fails.

#### 6. The Go consumers read instrument 0

- [x] The market-by-order book-builder's `shard.go:599`: mark an instrument dirty when the event is instrument-scoped, not when its ID is not 0.
- [x] Every parser and book-builder record: `instrument_id` becomes `*uint32` with `omitempty`, set only for a message type that carries an Instrument ID on the wire (`marketbyorder-parser/parser.go:21`, `marketbyprice-parser/parser.go:28`, `topofbook-parser/tob/parser.go:21`, and each book-builder's `record.go`). Instrument 0 writes `"instrument_id":0`; a heartbeat, a batch boundary or a snapshot level writes no key, so the JSON tells "no instrument" from "instrument 0".
- [x] The market-by-order and market-by-price book-builders' `events_writer.go`: `events` rows gain a `scope` column, `channel` or `instrument`; each book-builder's `buildChannelScopedEventRow` writes `channel`. Each table's migration adds the column with `DEFAULT if(instrument_id = 0, 'channel', 'instrument')`, so rows written before it read right with no backfill.

**Test:** `TestInstrumentZeroIsAnInstrument`: an applied delta for instrument 0 marks it dirty and its snapshot is written; its parser record carries `"instrument_id":0`, and a type with no Instrument ID on the wire writes no key (`TestARecordWithNoInstrumentIDOnTheWireHasNoInstrumentIDKey`, per parser); its `events` row has scope `instrument`, and a batch boundary's has scope `channel`, in both book-builders. A migration test inserts a channel-scoped and an instrument row before `ADD COLUMN` and reads `channel` and `instrument` after it.

**Mutation:** restore the `!= 0` check, and the snapshot is never written.

### Follow-up A (new issue): "adapter: check the allocation rule with a counting allocator"

**Order.** Task A1, then A2.

#### A1. `dz-adapter-check`, and the rule in the docs

- [ ] New crate `rust/adapter/dz-adapter-check`, a workspace member, depending on `dz-adapter-core` only. `CountingAllocator`, `Step`, `check_allocations`, `AllocationReport`, `Call`, as in the Design. `#![deny(unsafe_code)]` with one `#[allow(unsafe_code)]` on the forwarding impl.
- [ ] The rule's text replaces "may not allocate" at `adapter.rs:25-29`, `adapter.rs:254-256`, `lib.rs:47-54`, `rust/adapter/README.md:52`, `threaded.rs:219-223`, `driver.rs:5` and `driver.rs:41-46`; `dz-ingress-poll/src/lib.rs:3-8` names a catalogue payload as the exempt kind.
- [ ] `BRINGING-UP-A-FEED.md` checklist: run `check_allocations` over a fixture of the venue's own payloads.

**Test:** `dz-adapter-check/tests/rule.rs`, with the allocator installed and four toy adapters: one that formats a `String` per payload is reported on every payload after the first; one that pushes each payload's first byte onto a `Vec` passes; one that holds levels in a `BTreeMap` and adds and removes one level per payload at a steady size is reported; the formatting adapter passes when its connection is named by `is_catalogue`; an adapter that formats a `String` in `on_tick` is reported on every `Step::Tick` after the first. A fifth test in a binary with no `#[global_allocator]` asserts the install probe panics.

**Mutation:** stop counting `alloc` (count only `realloc`), and the formatting adapter is not reported, and the test fails. Stop resetting `high_water` after a catalogue step, and the catalogue case fails. Treat `Step::Tick` as a resetting step, and the tick case fails.

#### A2. The workspace's own adapter

- [ ] `dz-adapter-uds/tests/allocation.rs`: listings, then a fixture of `RecordWriter` records for the listed symbols, through `check_allocations`; `assert_holds`.

**Test:** `the_uds_adapter_allocates_nothing_per_record`.

**Mutation:** add `let _ = String::from(symbol);` inside the `decode` closure in `UdsAdapter::on_payload` (`dz-adapter-uds/src/lib.rs:215`), and the test fails.

### Follow-up B (new issue): "ingress-poll: a polled request with a fixed POST body"

**Order.** B1, then B2, then B3.

#### B1. The document

- [ ] `config.rs`: `Method`; `PollConfig::method` and `body`; the three `ConfigError` variants; `check` refuses them in this order after the endpoint checks and before the cadence; `Debug` prints `method` and `body: bool`. `Cargo.toml`: `serde_json`.
- [ ] `tests/polling.rs:466` and `:1302`: the two literals gain the fields.

**Test:** `a_post_with_a_json_body_resolves_and_its_debug_never_prints_the_body`: a table with `method = "POST"` and `body = '{"key":"not-a-real-secret"}'` resolves; `format!("{config:?}")` contains `method: Post` and `body: true` and not `not-a-real-secret`. Beside it, one test per refusal, each asserting the message does not contain the body.

**Mutation:** derive `Debug` on `PollConfig`, and the secret appears, and the test fails. Drop the JSON check, and `BodyNotJson`'s test fails.

#### B2. The client

- [ ] `client.rs`: `Request::method` and `body`; `Debug` prints `method` and `bodied`; `HttpClient` on `Full<Bytes>`; `fetch` builds the method, sets `content-type: application/json` with a body; the 15 test literals gain the fields. `Cargo.toml`: the `http-body-util` comment.

**Test:** `a_post_carries_its_body_and_content_type`: a loopback endpoint thread, in the shape of `an_endpoint_serving_a_lengthless_body` (`client.rs:1052`), reads the whole request and answers `200`; the test asserts the request line starts `POST /info`, a `content-type: application/json` header, and the body bytes.

**Mutation:** keep `hyper::Request::get`, and the request line assertion fails.

#### B3. The transport

- [ ] `poll.rs`: `PollInput` holds the method and body; `request` passes them, and `validator: None` under `Post`; `recv` does not keep the answer's validator under `Post`; the probe sends the body; `Debug` prints `method`.
- [ ] Crate doc and `BRINGING-UP-A-FEED.md` (the notes on a polled `[[source]]` block near line 703): the two keys, the no-validator rule, the repeat-safety rule, and one block per request.

**Test:** in `tests/polling.rs`, `a_post_never_offers_a_validator_and_an_unchanged_body_is_liveness`: the scripted endpoint answers every request with the same body and an `etag`; under `method = "POST"`, every `Seen` request has `validator == None`, the second poll is `Received::Liveness`, and the idle guard still fires, as the existing liveness test asserts it.

**Mutation:** store `self.validator = validator` under `Post`, and the second request offers one, and the test fails.
