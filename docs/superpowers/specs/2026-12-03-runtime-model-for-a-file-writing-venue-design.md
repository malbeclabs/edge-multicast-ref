# A runtime for a venue that writes files and runs several matching engines: design

Status: proposed. Settles issue #249. Every citation of existing code is at `7b99f45`.

## The gap

The runtime assumes a venue that speaks over a socket, has one matching engine, and needs nothing between payloads. A venue whose own node writes its market data to local files, and which runs several matching engines behind that one stream, meets these limits at once:

| Limit | Where | Part | Built by |
|---|---|---|---|
| One `Source ID` per process | `config.rs`, `StartupError::SeveralSourceIds` | 1 | #252 |
| The `source_id` label is one constant per process | `PublisherMetricsConfig` | 1 | #252 |
| One `Channel ID` cannot be reused across engines | `DuplicateChannelId`, `ChannelIdOnTwoShards` | 1 | #252 |
| Every shard carries the same feeds | `ShardSpecsDisagree` | 1 | kept, documented in #252 |
| No file-tail transport | `Kind::FileTail` is reserved | 2 | #253 |
| An adapter cannot act on time | `Adapter` is called with payloads and polls only | 3 | #254 |
| A backlog starves the tick | drivers and the tick share one task | 3 | #255 |
| A replay has one connection | `replay.rs` | 4 | #256 |
| An adapter cannot keep the Instrument IDs its venue publishes | the runtime mints every ID | 5 | #257, later |
| The allocation rule does not say what it covers | `Adapter::on_payload` | 5 | follow-up issue, later |
| A poll is a `GET` with no body | `dz-ingress-poll` | 5 | follow-up issue, later |

These interact, so one design settles them before any is built. Parts 1 to 4 are built now, as five stacked pull requests in the order of the table. Part 5 is designed now and built later.

## Decisions at a glance

1. **The `Source ID` is the shard's.** `[[feed]] source_id` stays where it is, and every block of one shard must agree. There is still one state record and one `Instrument ID` space per process. A one-ID document is byte-identical on the wire and in its metrics.
2. **`source_id` labels per channel when a process has several.** A one-ID exposition does not change. With several, the per-channel families carry `source_id` per series and the process-wide families drop it.
3. **The two `Channel ID` rules apply per `Source ID`.** Two engines may each publish on `Channel ID` 0. The shared-port rule stays process-wide, and two engines never share a port on one group, so whatever reads one port set reads one engine.
4. **Every shard still carries the same feeds.** An engine on fewer feeds runs as a second process.
5. **A file-tail transport** in a new crate, `dz-ingress-filetail`, one connection per stream, one line per payload, no thread.
6. **Time is a defaulted method, `Adapter::on_tick(now_ns, out)`**, called on every 10 ms tick in both input models. Rejected: time payloads from a transport.
7. **Fairness is a turn budget in the driver** (1 ms or 256 payloads) and an inline loop that checks the tick before every driver's turn. Every `[ingress]` connection policy key may also be set per `[[source]]` block.
8. **A replay with several connections reads one upstream object** (`.dzus`, the format the recorder writes), in record order, with ticks on recorded time.
9. **Stated Instrument IDs** travel on a new defaulted `ListingSink::list_stated`, under `[refdata] id_allocation = "stated"`, and `0` is valid in that mode only.
10. **The allocation rule** lets a catalogue payload allocate. Any other payload may allocate only to grow the adapter's own retained state. A counting allocator in a new test crate checks it.
11. **A polled request may carry a fixed `POST` body**, one request per `[[source]]` block.

## How the parts fit together

The five parts were written against `7b99f45` separately. These rules join them, and they override any part that reads otherwise.

### One tick schedule, defined once

`dz_adapter_core::RecordedTicks` (Part 3, "Replay") is the only definition of when an offline run ticks. Its rules hold everywhere:

- Ticks fall at `t0 + k * TICK_INTERVAL` for `k >= 1`, where `t0` is the first payload's stamp. A replay of a recording and the re-lowering of the same object therefore tick on one grid, and connection steps before the first payload get no ticks.
- A tick at exactly a payload's stamp comes **before** that payload.
- Ticks never go backwards. A payload stamped below the last tick gets no ticks before it.
- After the last recorded payload, ticks continue through the latest stamp plus `RECORDED_TICK_TAIL` (1 s), so a unit held at the end of the recording is released.

The recorder's re-lowering (#254) and the runtime's replay of a recording (#256) both take their ticks from it. Part 4's step 3 generates its `Tick` steps by calling it, and Part 4's closing disconnects come after the tail.

### One inline loop

Part 3 replaces `tick_loop` and the unbiased `select!` with `dz-publisher-runtime/src/inline.rs`, `inline::publish` (#255). Part 4 needs the same loop, generic over the driver clock and the tick source, and must not extract a second one. So:

- **#255** writes `inline::publish` generic over the event sink, the driver `Clock`, and a crate-private `TickSource`. A `TickSource` answers three questions: is a tick due now; if so, what `now_ns` the adapter's hook gets (or none, which runs the tick body without calling the hook); and how the tick polls listings (`Listings::Gate`, the publisher's own `LISTING_POLL` gate on its clock; `Listings::Now`; or `Listings::Skip`). It also says what to wait for while no tick is due. The live implementation, `WallTicks`, is Part 3's rule: due when `steady_ns >= due_ns`, next due at the end of the body plus `TICK`, hook time from the wall clock, listings by `Gate`. A `TickSource`'s answer is one value, `Tick`, and `Ticker::tick(publisher, adapter, tick: Tick)` is the one way into the tick body for every loop: the inline loop's sources, the threaded loop and the tests. It is also the one place the hook time is made non-decreasing. `Tick` grows with the stack: `now_ns: Option<u64>` in #254, `late: Duration` in #255, `listings: Listings` and `snapshots: Snapshots` in #256. `Snapshots` says which clock the periodic snapshot rotation reads, for the reason `Listings` exists: `Clock` (the publisher's, live), `At(ns)` (a replay's recorded time), or `Skip`. The recovery snapshots a reset owes go out on the next tick whatever it says. All three ship in one release, so only the last shape is ever released.
- **#256** adds `RecordedTickSource`, named so that `RecordedTicks` stays the `dz-adapter-core` helper's name. It answers from the replay cursor: wall ticks with no hook time and no listings before the settle deadline, then one tick per `Tick` step with that step's time and listings on the recorded `LISTING_POLL` cadence (Part 4, D5), then wall ticks with no hook time and no listings again. A recording runs `inline::publish`; there is no second loop.

Fairness does not apply inside a replay: every driver waits on the cursor.

### Two bounds on an always-ready file tail

The file-tail transport (#253) yields after 1 MiB read or 1,024 lines. The driver's turn budget (#255) ends a turn after 1 ms or 256 payloads. Both stay:

- #253 lands before #255, and a transport that never yields would starve the tick in between.
- After #255, the driver's budget is the one that bounds the tick's lateness. The transport's byte bound still matters, because one line can be 64 MiB and the driver checks its budget only between payloads. So the transport counts the bytes it reads, not the bytes it delivers.
- Neither yield reaches the task until #255 changes the driver. Today a `recv` that returns `Pending` on its first poll is polled again at once, inside the same task poll (`driver.rs:578-588`).

### One `Instrument ID` space per process

Part 1 keeps one state record and one ID space per process. Recall by symbol or venue key is scoped per `Source ID`. Part 1's `Channel ID` decision depends on this: two engines on one `Channel ID` are safe for a subscriber that keys instruments on `(Channel ID, Instrument ID)` only because no two instruments in the process share an ID.

So Part 5's stated IDs are unique **across the process**, not per `Source ID`. Two shards stating one ID collide, and the second is refused as a collision. A venue that numbers each engine from 0 cannot use stated IDs for two engines in one process. Where Part 5 says the collision rule applies within one record scope, this section wins.

### Record versions

Part 1 takes state-record **version 5**: the shard map in the header and a `Source ID` on each line, written only when a process holds several IDs. Part 5's stated record is **version 6**. It extends version 5's layout when a process holds several IDs, and version 4's when it holds one. The two forms are told apart by a header field, not by guessing from a line: a version-6 header always ends with the shard-map field, `-` when the process holds one ID, and a line carries a `Source ID` exactly when that field is not `-`. Where Part 5 says version 5, read version 6. #257 settles the exact header against the code #252 merged.

### Metric labels in new families

Part 1 states the rule for every new `dz_publisher_*` family: a per-channel family declares `source_id` as a variable label, and everything else takes the process constant set, which drops `source_id` in a process with several IDs. So `dz_publisher_tick_lateness_seconds` (Part 3) is a process family. The `dz_ingress_filetail_*` families (Part 2) take the venue registry's constant labels and follow the same rule.

## Out of scope

- Several adapters in one process.
- Market-by-order, order-intent and perp-stats. They have their own designs (#250, #251).
- The recorder's venue derivation driving ticks. Part 3 opens a follow-up issue.
- A clean exit when a replay is spent. Part 4 keeps today's failing exit.

## Open question for the wire spec

Part 1 lets one `Channel ID` be reused under two `Source ID`s from one source IP address, on distinct destination ports. Every key the edge-feed-spec states still holds, so the code does not wait on an answer. An edge-feed-spec issue should state the case, so a subscriber author does not read a shared `Channel ID` as one instrument set, and does not merge two port sets into one state keyed on `Channel ID` alone: two engines there have two `Reset Count`s and two snapshot cycles.

## Part 1. Shards with their own Source ID

Read against `main` at `7b99f45`. Paths are relative to the repository root. Implements issue #249 items 1, 2, 3 and 9, built by #252.

### The need

A venue runs several matching engines behind one upstream stream, and each engine has its own registered `Source ID`. Today the runtime takes one `Source ID` per process, so each engine needs its own process, and each process reads and parses the same stream. The goal is one process that reads the stream once, holds one book state, and publishes each engine as a shard stamped with its own `Source ID`. Each engine is published today on its own groups with `Channel ID` 0, and that key should be able to stay.

### Where the process-wide Source ID lives today

Every place below takes the one value. Nothing else in the process reads it.

| Where | What it does with it | Citation |
|---|---|---|
| The document | `[[feed]] source_id`, one per block, required | `rust/publisher/dz-publisher-runtime/src/config.rs:339-342` |
| `Document::resolve` | Checked against the registry's ranges per block (`BadSourceId`), then the first block's value is compared with every other block and `SeveralSourceIds` refuses a difference | `config.rs:1394-1396`, `config.rs:1069-1081`, `error.rs:380-388`, `error.rs:548-557` |
| Composition | `identity = config.feeds.first()`, and its `source_id` goes to the metrics, the registry and the publisher | `rust/publisher/dz-publisher-runtime/src/run.rs:429-436`, `run.rs:528`, `run.rs:580`, `run.rs:605` |
| Lowering | `Lowering::new(source_id)` and `DepthLowering::new(source_id)`, built once in `Publisher::new`, stamp it on `Quote`, `Trade`, `LevelUpdate` and `BookClear` | `rust/publisher/dz-publisher-lowering/src/tob.rs:26-43`, `tob.rs:90`, `tob.rs:130`, `depth.rs:31-51`, `depth.rs:120`, `depth.rs:178`, `depth.rs:228`, `trade.rs:47`, `trade.rs:67`; `publisher.rs:821-848` |
| Reference data | `RegistryConfig::source_id`, passed to `definition::compose` and `strike::compose`, stamped on `InstrumentDefinition` and `StrikeInterval` | `rust/publisher/dz-publisher-refdata/src/registry.rs:75-79`, `registry.rs:1174`, `registry.rs:1184-1185`, `registry.rs:1451`, `registry.rs:1532`; `definition.rs:110-114`, `definition.rs:157` |
| The state record | The header's `<source_id>`; `Registry::open` refuses a record minted under another (`StateBelongsToAnotherSource`) | `state.rs:333-358`, `state.rs:774-781`, `registry.rs:586-596`, `registry.rs:1763-1764`, `error.rs:101-109` |
| `seed` | `Seed::source_id`; `SourceIdMismatch` refuses a record minted under another | `seed.rs:17-20`, `seed.rs:44-46`, `seed.rs:177-196` |
| Metrics | `PublisherMetricsConfig::source_id`, applied with `venue` as a constant label to every series, normative and venue | `rust/publisher/dz-publisher-metrics/src/lib.rs:107-133`, `lib.rs:182-184`, `opts.rs`, `venue_registry.rs:14` |
| The recorder's re-lowering | One `Source ID` per archive; two are refused as `AmbiguousSourceId` | `rust/recorder/dz-recorder-relower/src/relower.rs:217-226`, `wire.rs:574-596` |

What does **not** carry a `Source ID`, verified in the codec: the datagram header, `Heartbeat` (`rust/codec/dz-edge-core/src/heartbeat.rs:9`), `EndOfSession` (`end_of_session.rs:8`), `ManifestSummary` (`rust/codec/dz-edge-refdata/src/manifest_summary.rs:8`), `InstrumentReset` (`rust/codec/dz-edge-mbp/src/instrument_reset.rs:47`) and the snapshot messages (`snapshot.rs:19`). The only messages with the field are `Quote` (`dz-edge-tob/src/quote.rs:25`), `Trade` (`trade.rs:17`), `LevelUpdate` (`dz-edge-mbp/src/level_update.rs:57`), `BookClear` (`book_clear.rs:24`), `InstrumentDefinition` (`dz-edge-refdata/src/instrument_definition.rs:42`) and `StrikeInterval` (`strike_interval.rs:27`). So egress, heartbeats, manifests and `EndOfSession` need no change. The era file is keyed `<spec>.era` or `<spec>.<shard>.era` (`config.rs:881-900`), and the reference-copy socket is `<path>.<spec>[.<shard>].<port role>` (`config.rs:766-786`). Neither names a `Source ID`, and the shard already tells them apart.

**There is one state record per process today, and it stays one per process.** One `Registry`, one `[refdata] state_dir`, one `instruments.state`, one writer (`publisher.rs:812-819`, `rust/publisher/README.md` "What does not partition is identity"). One `Instrument ID` space is what keeps `(Channel ID, Instrument ID)` unique when two shards share a `Channel ID` (decision 3), so it is not split.

### Decision 1: the Source ID is the shard's

**The document.** `[[feed]] source_id` stays where it is and stays required. What changes is the rule: every enabled block **of one shard** states the same value, and two shards may state different ones. A document whose blocks all state one value is unchanged, byte for byte on the wire.

Rejected: a new `[[shard]]` table carrying `source_id`. It would give the value two possible homes, and every document valid today would need a rule for which one wins. The block already carries the shard name, and "every block of one shard agrees" is the shape `definition_cycle` already has (`config.rs:1032-1036`).

**The check.** `Document::resolve` drops the process-wide comparison at `config.rs:1069-1081` and `StartupError::SeveralSourceIds`. In the per-block loop at `config.rs:1047-1064`, after the `DuplicateFeedShard` check and before `check_channel_claim`, a block is compared with the first earlier block on its shard:

```rust
/// Two enabled blocks of one shard naming different `source_id`s.
///
/// A shard is one matching engine's partition of the instrument set: its
/// instruments are admitted together, published under one `Manifest Seq`,
/// and stamped with one `Source ID`. Two blocks of it asking for two would put
/// one engine's instruments under another engine's identity on one of its
/// feeds.
#[error(
    "the `[[feed]]` blocks for `{first_spec}` and `{second_spec}` on shard `{shard}` state \
     `source_id = {one}` and `source_id = {another}`. A shard publishes one matching \
     engine, so every block of it states the same `Source ID`."
)]
ShardSourceIdsDisagree {
    shard: String,
    first_spec: String,
    second_spec: String,
    one: u16,
    another: u16,
},
```

The default shard is named by its token, `default` (`rust/adapter/dz-adapter-core/src/sink.rs:228`). The check runs before the `Channel ID` claim, so a block with a wrong `source_id` is told about that and not about a channel conflict the wrong value caused.

**Config accessors.** `Feed::source_id` stays (`config.rs:917`). `Config` gains:

```rust
/// Every distinct `Source ID` the enabled blocks state, in document order.
pub fn source_ids(&self) -> Vec<SourceId>;
```

`Config::channels()` (`config.rs:1205-1210`) returns one `ChannelLabels` per block (decision 2) in place of the `(feed, Channel ID)` pair.

**Lowering: the `Source ID` travels with the instrument.** `dz_publisher_lowering::Instrument` (`rust/publisher/dz-publisher-lowering/src/instrument.rs:21-36`) gains:

```rust
/// The matching engine this instrument trades on: its shard's `Source ID`,
/// stamped on every message the lowering composes for it.
pub source_id: SourceId,
```

`definition::compose` already takes the `Source ID` and already builds the `Instrument` the registry admits to the lowering's table (`definition.rs:110-114`, `definition.rs:133-138`, `registry.rs:1595`). It now writes the value into that `Instrument` as well as into the definition, so the two cannot disagree. `Lowering::lower_quote` and `crate::trade::lower` read `inst.source_id`; `DepthLowering::lower_level` and `lower_clear` read it off the `Instrument` they already copy (`depth.rs:113`, `depth.rs:164`). `Lowering` and `DepthLowering` drop their `source_id` field, and `Lowering::new()` and `DepthLowering::new()` take no argument.

Rejected: one `Lowering` and one `DepthLowering` per shard in the publisher. `DepthLowering` carries `Per-Instrument Seq` and must never be rebuilt (`publisher.rs:731-734`, `depth.rs:19-29`); splitting it by shard changes who owns that state and how `sequence_mut` ends an era, for no gain, since the counter is already per instrument. Rejected too: a `source_id` parameter on every `lower_*` method. Every call site would then look the shard up per event, which is the per-event decision the lowering's own documentation says does not exist (`tob.rs:30-40`), and a wrong lookup would stamp a valid but wrong ID. On the instrument, the ID is set once at admission by the same call that stamps the definition.

A trade is still lowered once and handed to both feeds (`publisher.rs:30-38`), so its bytes stay identical across a shard's feeds.

**Reference data.** `ShardConfig` (`registry.rs:44-57`) gains `pub source_id: SourceId`, and `ShardConfig::default_shard(channel_id)` becomes `default_shard(channel_id, source_id)`. `RegistryConfig::source_id` (`registry.rs:75-79`) is removed. Every composition reads the instrument's shard:

- `admit` (`registry.rs:1532`): `self.config.shards[index].source_id`.
- `reoffer`'s restatement (`registry.rs:1451`) and `restate_strike` (`registry.rs:1174`, `registry.rs:1184`): the shard the entry was admitted to, `entry.shard`, which a re-offer cannot move (`registry.rs:1446-1449`, `refusal.rs:110-123`).

The composition derives `RegistryConfig::shards` in a function, `dz_publisher_runtime::shard_configs(&Config) -> Vec<ShardConfig>`, which replaces the closure at `run.rs:563-576`. Each entry takes its shard's `Source ID` from its first block. A function, so the order and the IDs are testable without a socket, for the reason `compose_feeds` became one (`run.rs:593-599`).

**Recall is per Source ID.** The registry recalls an instrument by its padded `Symbol` or its venue key (`registry.rs:1389-1405`), in one map for the process (`registry.rs:426`, `registry.rs:443`). Two engines may list the same ticker. With one map, the second engine's offer finds the first engine's handle, is refused as `ShardRestated`, and which engine wins depends on the order of the first poll. So recall is scoped to the `Source ID`:

```rust
/// One matching engine's recall maps. `Instrument ID`s stay one space for the
/// process; what an offer is recalled by is scoped to its engine.
struct RecallSpace {
    source_id: SourceId,
    minted: HashMap<RecallKey, Minted>,
    handles: HashMap<RecallKey, InstrumentRef>,
}
```

`Registry` holds `spaces: Vec<RecallSpace>`, one per distinct `Source ID` in `config.shards` order, and `shard_space: Vec<usize>`, indexed as `config.shards` is. An offer looks up `spaces[shard_space[index]]` by `&[u8]`, so the lookup stays allocation-free (`registry.rs:28-33`). `slot_keys` and `in_use` (`registry.rs:448-450`, `registry.rs:476`) carry `(usize, RecallKey)`. `next_id`, the derived floor and `in_use` stay process-wide: one ID space. The derived ID is still the CRC-32 of the `Symbol` or the key (`registry.rs:1518-1524`); two engines listing one ticker under `"derived"` derive one ID, and the second is declined as `IdUnavailable` and named by `take_unavailable_ids`, the existing rule (`registry.rs:1533-1541`). Folding the `Source ID` into the derivation was rejected: it would move every derived ID of an engine that moves from a one-ID process into this one. `BRINGING-UP-A-FEED.md` tells such a venue to use `identity = "venue_key"` with `"derived_key"` and keys that carry the engine.

**The state record.** It keeps one ID space and gains, only when it has to, two things: which shard was served under which `Source ID`, and which `Source ID` each entry was minted under.

- Layouts 1 to 4 are unchanged and stay what a one-ID process writes (`state.rs:16`, `state.rs:24`, `state.rs:36`, `state.rs:67`, `state.rs:687-720`).
- **Layout 5** is written only once a registry has been opened with more than one distinct `Source ID`, and is never downgraded:

```text
dz-refdata-state 5 <next_id> <base entries> <allocation> <venue keys | -> <shard>=<source_id>[,<shard>=<source_id>...]
<instrument_id> <source_id> <symbol, 128 hex digits> [<venue key, hex | ->] [<unix seconds>]
```

The header names the allocation with the version-4 tags (`state.rs:27`, `state.rs:39`, `state.rs:42`), then the `VenueKeys` tag for a keyed record or `-` for one keyed on the `Symbol`, then the shard map sorted by shard name. A shard name is lowercase letters, digits and hyphens (`config.rs:851-858`), so `=` and `,` cannot occur in one. Every line, base or appended, carries its entry's `Source ID` after the `Instrument ID`. The venue key field is present exactly when the header names a `VenueKeys` tag, as in version 4. A build that predates layout 5 refuses it as `UnsupportedVersion` (`state.rs:763-768`), so a rollback fails at startup and does not read it wrong.

Reading layout 5 changes two checks in `StateRecord::load`. The duplicate check (`hold`, `state.rs:1038-1058`) keys on `(Source ID, Symbol)` or `(Source ID, venue key)`, because two engines may hold one ticker; keyed on the `Symbol` alone, the next start would refuse the record decision 1 wrote. And the torn-line check (`starts_an_appended_line`, `state.rs:1068-1082`) reads the `Source ID` field before the `Symbol`, so a crash mid-append that leaves `17 32768 ab12` or `17 327` drops that line, as a torn line in layouts 1 to 4 is dropped, and does not refuse the record.

In code, `StateRecord::source_id: u16` becomes `source_ids: RecordSourceIds`, and `Entry` gains `pub source_id: u16`, filled from the header when a layout 1 to 4 record is read:

```rust
pub enum RecordSourceIds {
    /// Layouts 1 to 4: every entry was minted under this one.
    One(u16),
    /// Layout 5: each shard the record has served, with the `Source ID` it was
    /// served under. A shard the configuration no longer names is kept, so
    /// naming it again under another ID is still refused.
    PerShard(BTreeMap<String, u16>),
}
```

`StateRecord::empty(source_id)` keeps its signature and returns `One(source_id)`. `encode_line` and `encode_keyed_line` (`state.rs:618`, `state.rs:628`) gain a first parameter `source_id: Option<u16>`, `Some` only in layout 5.

**What `Registry::open` does with a record**, replacing the check at `registry.rs:586-596`. `configured` is the distinct set of `config.shards[..].source_id`:

| Record | Configuration | Result |
|---|---|---|
| `One(s)` | one ID, `s` | As today. Layouts 1 to 4, byte-identical. |
| `One(s)` | one ID, `t != s` | `StateBelongsToAnotherSource { persisted: s, configured: t }`, as today |
| `One(s)` | several IDs, `s` among them | Every entry keeps `s`. The map is every configured shard with its ID. Rewritten as layout 5 before the first mint. Shards stating `s` recall the existing entries; shards stating another ID mint. |
| `One(s)` | several IDs, `s` not among them | `StateBelongsToNoConfiguredSourceId { persisted: s, configured }`: the record is another publisher's, as today's refusal says |
| `PerShard(map)` | any | For each configured shard in `map` with a different ID: `ShardServedUnderAnotherSourceId { shard, persisted, configured }`. A configured shard missing from `map` is added and the base rewritten. A mapped shard not configured is kept. Stays layout 5 even with one configured ID. |

**Entries under a `Source ID` no shard states.** A shard can be left out of one start and named again in a later one. Its map entry is kept (above), and so are its instruments: `Registry::open` builds a `RecallSpace` for every configured `Source ID` and for every other one the record holds, and `write_base` writes every space back. A space no shard maps to recalls no offer. Under derived allocation its IDs stay in `in_use`, so no other engine is issued one while the shard is away. When the shard returns, its instruments recall the IDs they were published under.

```rust
/// A shard the record served under one `Source ID`, configured now under
/// another.
///
/// Every `Instrument ID` minted for that shard's instruments was published
/// under the old ID. Opening anyway would restate each of them under the new
/// one, and a subscriber holding a book keyed on the ID would see one engine's
/// instrument claimed by another.
#[error(
    "the state record served shard `{shard}` under Source ID {persisted}, and the \
     configuration now states {configured}. Restore `source_id = {persisted}` on that \
     shard's blocks, or start it from an empty `state_dir`"
)]
ShardServedUnderAnotherSourceId { shard: String, persisted: u16, configured: u16 },

/// A one-ID record opened by a configuration that names several IDs, none of
/// them the record's.
#[error(
    "the persisted state was minted under Source ID {persisted}, and no shard states it \
     (the configuration states {configured:?})"
)]
StateBelongsToNoConfiguredSourceId { persisted: u16, configured: Vec<u16> },
```

**Decided: a record minted under one ID is refused when its shard now states another.** That is today's rule for the process (`registry.rs:591-596`) applied per shard, and it is what #252 asks. The other option, minting the shard's instruments new IDs under the new `Source ID`, was rejected: it is the silent restart of identity history that `[refdata] state_dir` exists to prevent (`config.rs:452-455`), triggered by a one-line edit.

One case the refusal cannot see: a layout 1 to 4 record names no shards, so a shard that served under `s` in a one-ID process and states another ID in its first several-ID start is not refused. Its instruments mint new IDs under the new `Source ID`, because recall is scoped to the ID. That is honest on the wire (a new engine, new IDs), and `BRINGING-UP-A-FEED.md` says so.

**`seed`.** `Seed::source_id` keeps its meaning: the `Source ID` the seeded IDs were published under. Against `One(s)` the check at `seed.rs:191-196` is unchanged. Against `PerShard(map)` the seed's ID must be a value of `map`, or `SeedError::SourceIdNotInRecord { seeded: u16, persisted: Vec<u16> }`; seeded entries are minted under it, keys conflict only within that `Source ID`, and IDs conflict across the record, since IDs are one space. Merging several one-engine publishers' records is therefore one seed, for one engine; the other engines' IDs that collide are minted again. `BRINGING-UP-A-FEED.md` says this.

**`seed_engines`.** An unkeyed layout 5 record moving to the venue key needs every engine's seed at once. A seed resolves only its own engine's entries, and a record is keyed only once every entry is resolved or retired, so seeding the engines one call at a time would refuse each on the others' entries. `pub fn seed_engines(store, seeds: &[Seed])`, exported beside `seed`, applies one seed per `Source ID` in order and writes one base; `seed` is its one-seed case. A seed retires only its own engine's entries under `retire_unmapped`. Another engine's unresolved entry is refused (`SeedError::Unresolved`), never dropped, because dropping it would drop that engine's published IDs. Every seed states the same `venue_keys` (`SeedError::VenueKeysDiffer { first, other }`), no two name one `Source ID` (`SeedError::SourceIdSeededTwice { source_id }`), and any refusal writes nothing. A directory with no record takes one seed: a record serving several `Source ID`s is begun by a registry, which knows each shard's.

**Composition.** `Publisher::new` (`publisher.rs:821-848`) drops its `source_id` parameter. `run.rs:429-436` keeps `identity` for `definition_cycle`, `idle_guard` and the fallback `Channel ID`, and its comment stops claiming one `Source ID`. `FeedPipeline` (`pipeline.rs:172-185`) gains `source_id: SourceId`, set from `feed.source_id` in `FeedPipeline::new` (`pipeline.rs:254-281`), with a `source_id()` accessor; `ShardFeeds::source_id()` reads it as `name()` reads the shard (`publisher.rs:170-193`). The `Source ID` reaches the metrics through these (decision 2).

**The threaded input model** needs nothing. Its loop hands decoded events to the same `Publisher` (`threaded.rs:1-31`), events name an `InstrumentRef`, and the `Source ID` comes off the instrument. Its one literal `PublisherMetricsConfig` (`threaded.rs:1013-1020`) changes with the struct. Its design document lists the series it added as `{venue, source_id}` (`docs/superpowers/specs/2026-10-20-threaded-input-model-design.md:251-265`). Documents are a record and are not updated (`docs/README.md`), so the metrics README states the several-ID form instead.

**The adapter sees none of this.** `ListingSink::list_on` takes a shard name and nothing else (`sink.rs:284-311`). The `Source ID` a shard resolves to joins the `Channel ID`, group, ports, sequence series and era as the document's, unreachable from the adapter. `Adapter`, `ThreadedAdapter`, `EventSink`, `ListingSink`, `Input` and `AdapterContext` do not change.

### Decision 2: the `source_id` label

**Today.** `venue` and `source_id` are constant labels on every family, normative and venue (`lib.rs:147-150`, `lib.rs:184`, `opts.rs`, `venue_registry.rs:14-15`). The families fall into four grains:

| Grain | Families | Citation |
|---|---|---|
| Per channel instance or channel | `dz_publisher_egress_sequence_current{port_role,feed,channel_id}`, `dz_publisher_egress_heartbeat_last_sent_timestamp_seconds{port_role,feed,channel_id}`, `dz_publisher_channel_last_published_timestamp_seconds{feed,channel_id}`, `dz_publisher_refdata_manifest_seq{channel_id}`, `dz_publisher_refdata_manifest_valid{channel_id}`, `dz_publisher_refdata_instruments_current{channel_id}` | `metrics/egress.rs:116-123`, `egress.rs:141-149`, `metrics/channel.rs:73-87`, `metrics/refdata.rs:49-57`, `refdata.rs:139-161` |
| Per connection | `ingress_messages_total{message_type,connection}`, `ingress_connection_state{connection}` | `metrics/ingress.rs:41-47`, `ingress.rs:150-154` |
| Per port role, summed across channels | `egress_datagrams_total`, `egress_messages_total`, `egress_bytes_total`, `egress_errors_total`, `egress_messages_per_datagram` | `metrics/egress.rs:39-100`, `egress.rs:175-192` |
| Per process | every other family: ingress counters and queue, lowering refusals, book, latency, `refdata_*` counters, `uptime_seconds`, `idle_guard_*`, `exit_reason_total`, `build_info` | `metrics/*.rs` |

The six per-channel families are also the only ones a shard owns: the reference-data gauges are written from the shard's published set (`publisher.rs:1704-1722`). Nothing is keyed per shard that is not keyed per channel.

**Decided.**

- **One `Source ID` in the process: nothing changes.** `source_id` stays a constant label on every family, and the exposition is byte for byte what it is today.
- **Several: `source_id` labels the six per-channel families, per series, and no other family carries it.** A per-connection, per-port-role or per-process count is the sum of every engine's traffic over one upstream stream and one set of sockets, and no single `Source ID` describes it. The venue registry's constant labels are `venue` alone; `source_id` stays a reserved label name there (`venue_registry.rs:14`), so a venue collector cannot shadow it in either case.

Rejected:
- **Several values in one constant label** (`source_id="1,7"`). Every `{source_id="7"}` selector stops matching, and the value is not a `Source ID`.
- **The first shard's ID as the process's label.** It puts one engine's identity on another engine's series, which is the lie `SeveralSourceIds` was written to prevent (`error.rs:380-387`).
- **One registry per `Source ID`, expositions merged.** The process-wide families would have to be copied into each, counting one stream's traffic once per engine.

**How it is built.** The prometheus crate merges constant and variable labels and sorts them before encoding (`prometheus` 0.14.0, `src/value.rs:134-146`), so a label rendered as a variable label reads exactly as it did as a constant one. The crate builds two constant-label sets: one for the process families (`venue`, plus `source_id` when there is one ID), and one for the six channel families (`venue` alone). The six channel families always declare `source_id` as a variable label. With one ID both sets together render what they render today.

```rust
/// One `[[feed]]` block's channel, as the per-channel families label it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChannelLabels<'a> {
    pub source_id: u16,
    /// The codec's `Feed::NAME`.
    pub feed: &'a str,
    pub channel_id: u8,
}

pub struct PublisherMetricsConfig<'a> {
    pub venue: &'a str,
    /// Every distinct `Source ID` this process stamps. One entry: `source_id`
    /// is a constant label on every series, as before. More than one: it
    /// labels the per-channel families per series and nothing else.
    pub source_ids: &'a [u16],
    pub port_roles: &'a [PortRole],
    pub connections: &'a [&'a str],
    /// One entry per `[[feed]]` block. Pre-creates the sequence, heartbeat and
    /// last-published series per entry, and the reference-data gauges once per
    /// distinct `(source_id, channel_id)`.
    pub channels: &'a [ChannelLabels<'a>],
    pub ingress_message_types: &'a [&'a str],
}
```

The six setters take the `Source ID` first: `EgressMetrics::set_sequence(source_id, port_role, feed, channel_id, seq)`, `set_heartbeat_last_sent(source_id, port_role, feed, channel_id, unix_seconds)`, `ChannelMetrics::set_last_published(source_id, feed, channel_id, unix_seconds)`, `RefdataMetrics::set_manifest_seq(source_id, channel_id, seq)`, `set_manifest_valid(source_id, channel_id, valid)`, `set_instruments_current(source_id, channel_id, count)`. The label string for each configured ID is formatted once, at construction, as `channel_id_label` interns its values (`dz-publisher-metrics/README.md`, "Config"); an ID outside `source_ids` is formatted on the call and is never passed by the runtime.

The callers: `ChannelEgress::new` (`rust/publisher/dz-publisher-egress/src/egress.rs:117-130`) gains a `source_id: u16` parameter after `metrics` and passes it at `egress.rs:388-397`; `FeedPipeline::new` passes its block's. `Publisher::published` (`publisher.rs:1763-1786`) gains a `source_id` parameter, passed by its four callers from the pipeline that sent (`publisher.rs:1897`, `2172`, `2274`, `2383`). `forward_counts` writes the reference-data gauges with the shard's `Source ID` (`publisher.rs:1716-1722`).

**What a dashboard sees.**
- A one-ID publisher: nothing changes.
- A several-ID publisher: a per-channel panel selecting `{source_id="7"}` shows engine 7's channels. A process panel selecting `{source_id="7"}` matches nothing for this process; select by `venue` and the scrape target.
- The README's never-published rule joins `dz_publisher_uptime_seconds`, which has no `source_id` in a several-ID process, so its join becomes `ignoring(channel_id, feed, source_id)`. On a one-ID publisher both sides carry the same value, so the result is unchanged.
- The README's staleness rule is left as written: `max without(channel_id, feed)` keeps `source_id`, so in a several-ID process it compares a channel with the freshest channel **of the same engine**. That is the right comparison: engines open, halt and reset on their own schedules (glossary, "A Source ID identifies a matching engine"), and comparing across engines would page for an engine that halted legitimately while another traded. An engine with one channel is compared with itself and never fires; the never-published rule and the per-message-type egress rate cover it, and the README says so.

**Normative status.** The playbook declares `source_id` constant on every series. The several-ID form departs from that, so it is listed with the proposals in the README and in `tests/normative_names.rs`.

### Decision 3: `Channel ID` scope

**What the three checks guard** (`config.rs:1529-1585`, and the design at `docs/superpowers/specs/2026-10-20-channel-id-shared-by-a-shards-feeds-design.md`):

- `DuplicateChannelId` (`error.rs:471-498`): two blocks of one specification on one ID write one set of `(feed, Channel ID)` series.
- `ChannelIdOnTwoShards` (`error.rs:500-520`): one ID naming two instrument sets, and the reference-data gauges collide with two values.
- `ChannelInstancePortShared` (`error.rs:522-542`): one channel instance, keyed `(source IP address, Channel ID, destination port)` (`rust/publisher/dz-publisher-egress/src/instance.rs:8-34`), carrying two `Sequence Number` series.

**What the wire keys on** (edge-feed-spec at `3755fdc`):
- A channel instance is `(source IP address, Channel ID, destination port)`, with no group and no `Source ID` (`GLOSSARY.md:41`, `GLOSSARY.md:47`). Sequencing, `Reset Count` and the snapshot cycle key on it.
- An instrument is keyed `(channel_id, instrument_id)` (`top-of-book/spec.md:111`, `market-by-price/spec.md:128`); a redundant deployment adds the source IP address. A snapshot group is scoped to `(channel_id, instrument_id)`, "which identifies one book from one matching engine" (`market-by-price/spec.md:18`). Snapshot-port group state is tracked per `Channel ID` on a port (`market-by-price/spec.md:579`).
- Channel and instrument state is scoped to the channel instance (`market-by-price/spec.md:948`).
- No key in the spec includes `Source ID`. The spec neither permits nor forbids one `Channel ID` under two `Source ID`s from one source IP address.

**Decided: the two `Channel ID` rules are per `Source ID`; the port rule stays per process.**

1. `DuplicateChannelId`: two blocks of one specification on one `Channel ID` **and one `Source ID`**.
2. `ChannelIdOnTwoShards`: two shards on one `Channel ID` **and one `Source ID`**.
3. `ChannelInstancePortShared`: two blocks on one `Channel ID` sharing any destination port, **whatever their shard or `Source ID`**. Today it can only fire within one shard, because rule 2 refuses two shards on one ID first; now it is the rule that separates two engines on one ID.
4. `SourceIdsShareAPort` (new): two blocks on one group with different `Source ID`s sharing any destination port, **whatever their `Channel ID`**. Rules 1 to 3 compare blocks on one `Channel ID` only (`config.rs:1542-1548`), so without this two engines on `Channel ID`s 0 and 1 could share a group and its ports. Everything that reads a feed takes one group and one port per role: a recorder feed (`dz-recorder-core/src/config.rs:46-60`), and the parser in front of each in-repo subscriber (`go/marketbyprice-parser/main.go:48-51`, `go/marketbyorder-parser/main.go:48-51`, `go/topofbook-parser/main.go:15-17`). Rule 4 keeps each of them to one engine. It refuses no document valid today, since today a process has one `Source ID`. One engine may still put two shards on one port set under different `Channel ID`s, as before.

Why this is safe on the wire, key by key:
- **Channel instance.** One process sends from one source IP address in practice: `[egress] pin` is process-wide and route discovery resolves the tunnel's address for every group (`rust/publisher/dz-publisher-egress/src/policy.rs:248-281`). With the address shared, the destination port is all that separates two engines' instances on one `Channel ID`, and rule 3 refuses a shared port. Two groups do not help, because the group is not in the key, which is why rule 3 ignores the group.
- **Instrument.** One registry mints one ID space for the process (`publisher.rs:812-819`), so no two instruments on one `Channel ID` share an `Instrument ID`, whatever their engine. A subscriber that joins both engines' groups keys `(channel_id, instrument_id)` as the spec requires and never folds two instruments. This is the invariant decision 1 keeps by not splitting the record.
- **Snapshot.** A snapshot group is per `Channel ID` on a snapshot port, and rule 3 gives each engine its own snapshot port.
- **Subscribers that key on `Channel ID` alone.** The in-repo Go book-builders key `Reset Count` and the open snapshot group on `channel_id` alone (`go/marketbyprice-bot/coordinator.go:89-91`, `:134`; `go/marketbyorder-bot/coordinator.go:24`, `:90`). Two engines in front of one of them would read as one channel whose `Reset Count` alternates, and the reset barrier would fire on every alternation. That cannot happen here: a bot dials one parser (`go/marketbyprice-bot/bot.go:53-54`), a parser reads one group and one port per role, rule 3 gives two engines on one `Channel ID` disjoint ports, and rule 4 keeps two engines off one port of a group. So the bots are not re-keyed. A subscriber that merges several port sets into one state keyed on `Channel ID` alone would conflate two engines, and the wire-spec issue (above) states that case.
- **Metrics.** The series that collided are disambiguated by `source_id`, per series in a several-ID process (decision 2). Within one `Source ID`, rules 1 and 2 still hold, because there `source_id` cannot tell two series apart.

Rejected: keeping both rules per process. A venue that publishes each engine on `Channel ID` 0 would have to renumber every engine but one, a change every subscriber sees, to avoid a collision that rule 3 and the one ID space already prevent.

**The checks in code.** `ChannelClaim` (`config.rs:1506-1527`) gains `source_id: u16`. `check_channel_claim` (`config.rs:1542-1585`), for each earlier block on the claim's `Channel ID`:

1. same `Source ID` and same specification: `DuplicateChannelId`;
2. same `Source ID` and a different shard: `ChannelIdOnTwoShards`;
3. any destination port in common: `ChannelInstancePortShared`.

Then, for each earlier block on the same group with a different `Source ID`, whatever its `Channel ID`: any destination port in common is `SourceIdsShareAPort` (rule 4). A shared port on one `Channel ID` has already been refused as rule 3.

```rust
/// Two blocks with different `Source ID`s on one group sharing a destination
/// port.
///
/// Everything that reads a feed takes one group and one port per role: a
/// recorder feed, and the parser in front of each in-repo subscriber. A shared
/// port would put two engines in one archive and in one subscriber's state,
/// and both key on `Channel ID` and expect one engine behind a port.
#[error(
    "the `[[feed]]` blocks for `{first_spec}` on shard `{first_shard}` (Source ID {one}) and \
     `{second_spec}` on shard `{second_shard}` (Source ID {another}) both send to port {port} \
     on group {group}. Two engines may share a group but not a port on it: give one of them \
     its own ports."
)]
SourceIdsShareAPort {
    group: Ipv4Addr,
    port: u16,
    first_spec: String,
    first_shard: String,
    one: u16,
    second_spec: String,
    second_shard: String,
    another: u16,
},
```

`DuplicateChannelId` and `ChannelIdOnTwoShards` gain a `source_id: u16` field, and their messages name it, since sharing the `Source ID` is now part of the conflict. `ChannelInstancePortShared` gains `first_shard` and `second_shard`, because its two blocks may now be one specification on two shards, and naming the specification alone would print one word twice. Its message says the key has no group and no `Source ID` in it.

**The recorder does not merge two such shards, and needs no change.**
- Capture keys a channel instance on `(source IP address, Channel ID, destination port)` (`rust/recorder/dz-recorder-core/src/datagram.rs:182-194`). Rule 3 keeps two engines' instances on distinct ports.
- A recorder feed is one group with one port per role (`dz-recorder-core/src/config.rs:46-60`, `config.rs:108-120`, `config.rs:154`), and derivation runs per feed object with its own state (`rust/recorder/dz-recorder-events/src/derive.rs:289-345`). By rule 4 a recorder feed carries one `Source ID`, though it may carry several shards of that engine on distinct `Channel ID`s. Two engines on one `Channel ID` are on disjoint ports (rule 3), so on two recorder feeds, and their instrument tables, keyed `(source IP address, Channel ID)` with an era per key (`dz-recorder-events/src/instruments.rs:45-52`, `instruments.rs:90-102`, `instruments.rs:292-301`), never share a key. Two engines on one group with distinct ports are two recorder feeds on that group, which `GroupPortClaimedTwice` allows.
- `book_top`, `state_key` and the race views key on `channel_id` and `instrument_id`, with `feed` added to the views by `013` (the channel-ID design, "The recorder's market data"). With one ID space, two engines on one `Channel ID` never share an `Instrument ID`, so their rows do not fold.
- The re-lowering takes one `Source ID` per archive and refuses two (`dz-recorder-relower/src/wire.rs:574-596`). An archive is one recorder feed, so by rule 4 one `Source ID`. Without rule 4, two engines sharing a group and its ports under different `Channel ID`s would make that archive `AmbiguousSourceId` (`wire.rs:588-593`), and it could not be re-lowered. Because `Lowering::new` loses its argument, `ArchivedInstrument::as_instrument` (`dz-recorder-relower/src/refdata.rs:87-94`) takes the archive's checked `SourceId` and stamps it on the `Instrument`.
- **The re-lowering's admission becomes shard-aware.** `Admissions::list_on` (`dz-recorder-relower/src/relower.rs:431-468`) drops the shard and caches handles by symbol. When two engines list one symbol, the other engine's events would be lowered as this archive's instrument. So `relower` and `compare_archives` gain a final `shards: &[&str]`: the shards the archived feed carries, as the publisher document names them (`&["default"]` for a document with no shards). A list, because one engine may put two shards on one port set under distinct `Channel ID`s, and one archive then holds both. `list_on` declines an offer on any shard not listed. That decline is not a missing definition, because the instrument belongs to another archive.

### Decision 4: feeds per shard

**Decided: `ShardSpecsDisagree` stays.** It is what makes `list_on` total (`config.rs:1587-1630`, `error.rs:410-423`): an instrument admitted to a shard always has a wire for each specification the process emits. Relaxing it needs three things this design does not build: a per-shard feed set the adapter can read (today `AdapterContext::feeds` is the distinct specifications of the process, `rust/venue/dz-venue-composition/src/context.rs:142`, `config.rs:1218-1230`), a way to tell a shard left off a feed on purpose from a block an operator forgot, and an unroutable count per reason, since today both read as `unroutable` (`publisher.rs:40-42`, `publisher.rs:1639-1650`). The rule is cheap to relax later, because relaxing it accepts documents and refuses none.

Rejected: dropping the rule now and counting the messages a shard's missing feed would have carried. A forgotten block would then start, publish and look healthy, with a feed silently missing for one engine.

**What the document reference says.** `BRINGING-UP-A-FEED.md` and `rust/publisher/README.md` state: every shard carries a block for every specification any shard carries. An engine to be published on fewer feeds than another is either published on all of them, or run as a **second process** with its own `[refdata] state_dir`, which reads the upstream source again.

### Docs to update

- `BRINGING-UP-A-FEED.md`:
  - The configuration example (`BRINGING-UP-A-FEED.md:388-430`): a commented second shard with its own `source_id`, in the private range (32768 and up), on `channel_id = 0` with its own ports.
  - The `source_id` and `channel_id` bullet (`:450-458`): `source_id` is the shard's; every block of a shard states it; two shards may share a `channel_id` when their `Source ID`s differ and no destination port is shared, because the group is not part of a channel instance's key; two engines never share a port on one group, whatever their `channel_id`. Name the five refusals.
  - The `shard` bullet (`:459-479`): a shard is one engine's partition and carries its `Source ID`; the feeds-per-shard rule and the second-process option.
  - A paragraph on the state record: what a shard's changed `source_id` is refused with, the layout 5 rewrite and that a rollback then refuses the record, that the first several-ID start cannot check shards a layout 1 to 4 record never named, and that merging several one-engine publishers keeps one engine's IDs through `seed` and mints the others again.
  - The checklist line (`:1093`).
- `rust/publisher/README.md`, "The shard and the channel instance" (`README.md:25-58`): the shard owns its `Source ID`; recall per `Source ID` while `Instrument ID`s stay one space; the refusal table gains `ShardSourceIdsDisagree` and the per-`Source ID` wording of the two `Channel ID` rows; the `list_on` paragraph names the `Source ID` among what a shard resolves to.
- `rust/publisher/dz-publisher-metrics/README.md`: the example's `source_ids` and `channels`; the "Config" section; the "Constraints" bullet at `README.md:37` states both forms; the proposals table gains the several-ID form; the never-published rule's join at `README.md:78` becomes `ignoring(channel_id, feed, source_id)`, with the reason; the staleness rule's paragraph at `README.md:72` explains the per-engine comparison.
- Doc comments that say the `Source ID` is the process's: `dz-publisher-lowering/src/source.rs:1`, `tob.rs:30-40`, `depth.rs:37-39`; `config.rs:13-17`, `config.rs:339-341`, `config.rs:1069-1074`; `run.rs:429-431`; `publisher.rs:812-819`; `state.rs:318-321`; and `ListingSink::list_on` (`sink.rs:284-291`).
- `docs/README.md`: the row for this design.

### Breaks

All ship in 0.11.0. The workspace is 0.10.0 (`rust/Cargo.toml:40`) and pre-1.0, so each is a minor-release break.

| Who | Break |
|---|---|
| Document authors | None that refuses a valid document. A document stating two `source_id`s on two shards, refused today, starts. Two blocks of one shard stating two values are refused as `ShardSourceIdsDisagree` instead of `SeveralSourceIds`. Two shards on one `Channel ID` with different `Source ID`s, refused today as `ChannelIdOnTwoShards`, start unless they share a destination port, which is then `ChannelInstancePortShared`. Two engines sharing a port on one group are refused as `SourceIdsShareAPort`; no document valid today has two engines. |
| Operators | A process first started with several `Source ID`s rewrites `instruments.state` in layout 5, and a 0.10 build then refuses it at startup (`UnsupportedVersion`). A one-ID process writes what it writes today. In a several-ID process, the process-wide metric families carry no `source_id`. |
| `Adapter`, `ThreadedAdapter`, `EventSink`, `ListingSink`, `Input`, `AdapterContext` | None. |
| `dz-publisher-runtime` | `StartupError::SeveralSourceIds` removed; `ShardSourceIdsDisagree` and `SourceIdsShareAPort` added; `DuplicateChannelId` and `ChannelIdOnTwoShards` gain `source_id`; `ChannelInstancePortShared` gains `first_shard` and `second_shard`. `Publisher::new` loses `source_id`. `Config::channels()` returns `Vec<ChannelLabels<'static>>`. `Config::source_ids()` and `shard_configs()` added. |
| `dz-publisher-lowering` | `Instrument` gains `source_id: SourceId`, so a struct literal stops compiling. `Lowering::new()` and `DepthLowering::new()` take no argument. |
| `dz-publisher-refdata` | `RegistryConfig::source_id` removed; `ShardConfig` gains `source_id`; `ShardConfig::default_shard` takes a `SourceId`. `StateRecord::source_id` becomes `source_ids: RecordSourceIds`; `Entry` gains `source_id`; `encode_line` and `encode_keyed_line` take `Option<u16>` first. `RefdataError` gains `ShardServedUnderAnotherSourceId` and `StateBelongsToNoConfiguredSourceId`; `SeedError` gains `SourceIdNotInRecord`, `SourceIdSeededTwice` and `VenueKeysDiffer`. `seed_engines` is added. |
| `dz-publisher-metrics` | `PublisherMetricsConfig::source_id` becomes `source_ids: &[u16]`; `channels` becomes `&[ChannelLabels]`; the six per-channel setters take `source_id` first. |
| `dz-publisher-egress` | `ChannelEgress::new` gains `source_id: u16`. |
| `dz-recorder-relower` | `ArchivedInstrument::as_instrument` takes a `SourceId`. `relower` and `compare_archives` take the shards the archive carries, `&[&str]`, as a final argument. |

## Part 2. The file-tail transport

Read against `main` at `7b99f45`. Every `file:line` below is at that commit, relative to the repository root.

### Background

**The kind is reserved and nothing builds it.** `Kind::FileTail` carries the doc "A local file or directory the venue's own process writes. Not yet built." (`rust/ingress/dz-ingress-core/src/kind.rs:42-43`). Its marker feature `filetail = []` exists (`rust/ingress/dz-ingress-core/Cargo.toml:59`) and `Kind::is_linked` reads it (`kind.rs:120`), so `ingress = "filetail"` is refused today with `ConfigError::KindNotLinked` in every binary.

**What a transport owes the driver.** `Input` has five methods (`rust/ingress/dz-ingress-core/src/input.rs:121-241`). `recv` returns `Received::Payload { bytes, ts_ns }` borrowed from the transport's buffer (`input.rs:25`), `Received::Liveness` (`input.rs:36`) or `Received::Idle` (`input.rs:42`), and a transport with nothing to deliver must still return `Liveness` on its own cadence (`input.rs:192-207`). `connect` is called again for every reconnect on the same object and "must not carry per-connection state across one" (`input.rs:137-147`). Errors are three: `Connect { reason: ConnectFailureReason }` for a connection never established (`rust/ingress/dz-ingress-core/src/error.rs:105-109`, the seven reasons at `error.rs:31-46`), `Ended { reason: DisconnectReason }` for one that ended (`error.rs:117-121`), and `Fatal` for what retrying cannot fix (`error.rs:165-166`).

**What the driver does with that.** It stamps a payload with the transport's `ts_ns`, or with `Clock::wall_ns` when that is `None` (`rust/ingress/dz-ingress-core/src/driver.rs:592-598`), counts its bytes (`driver.rs:600`), and turns `Idle` into `DisconnectReason::Timeout` (`driver.rs:625`). A `recv` future that is `Pending` on its first poll makes the driver call `EventSink::drained()` before it waits (`driver.rs:580-588`), and the publisher's `drained` sends what it has packed (`rust/publisher/dz-publisher-runtime/src/publisher.rs:2194-2197`). Every `on_connected` is paired with one `on_disconnected` (`driver.rs:276-283`). The delay sequence resets only for a connection that delivered a payload (`driver.rs:532-536`).

**The ingress crates start no threads.** Each takes `tokio` without `rt` and says why: "this crate spawns nothing and starts no runtime" (`rust/ingress/dz-ingress-poll/Cargo.toml:33-36`, `rust/ingress/dz-ingress-websocket/Cargo.toml:23-28`). The polled transport's design adds that `spawn_blocking` is therefore unavailable to them (`docs/superpowers/specs/2026-09-09-polled-transport-design.md:44`).

**Where the reads would run.** The inline model drives every connection and the 10 ms tick as futures in one task on a current-thread runtime (`rust/publisher/dz-publisher-runtime/src/run.rs:11-27`, `run.rs:657-661`, `run.rs:759-796`). The threaded model runs each connection's `Driver` on a worker of a second, multi-thread runtime (`rust/publisher/dz-publisher-runtime/src/threaded.rs:17-22`, `threaded.rs:836-840`) behind `QueuedInput`, which forwards every `Input` method by hand (`threaded.rs:182-224`).

**How a transport is built and configured.** The venue's constructor builds every `Input`, because the runtime must not depend on every transport crate (`rust/venue/dz-venue-composition/src/registry.rs:183-202`). It is called before the tokio runtime exists (`run.rs:455` against `run.rs:657`). Each `[[source]]` block reaches it as a connection descriptor with its name as a `ConnectionId`, its `Kind`, its role and its `upstream` table (`rust/venue/dz-venue-composition/src/config.rs:388-419`; the document side is `SourceSection`, `rust/publisher/dz-publisher-runtime/src/config.rs:220-256`). The polled transport owns its block's `[source.upstream]` table outright, `deny_unknown_fields` (`rust/ingress/dz-ingress-poll/src/config.rs:1-13`, `config.rs:263-273`; `BRINGING-UP-A-FEED.md:703-707`). A transport that waits on time holds an `Arc<dyn Clock>` so tests do not sleep (`rust/ingress/dz-ingress-poll/src/poll.rs:33-40`).

**Where a transport's own counters could go.** The `dz_publisher_ingress_*` families are closed: one `IngressObserver` method each, no defaults (`rust/ingress/dz-ingress-core/src/observer.rs:19-27`, `observer.rs:55`). The multicast design proposes an `Input::take_counters` method to carry new counts to the driver, and it is not built (`docs/superpowers/specs/2026-10-19-multicast-ingest-transport-design.md:627-642`). What exists is `Venue::collectors`: a venue hands Prometheus collectors up, and the runtime registers them in a second registry that refuses names beginning `dz_publisher_` and the labels `venue` and `source_id` (`registry.rs:226-259`, `run.rs:1922`, `rust/publisher/dz-publisher-metrics/src/venue_registry.rs:15`, `venue_registry.rs:57-75`).

**Replay today.** `ReplayInput` ends with `Ended { RemoteClose }` when its payloads are spent and refuses a second connect with `Fatal` (`rust/publisher/dz-publisher-runtime/src/replay.rs:188-194`, `replay.rs:218-228`).

### Vocabulary

- A **file series** is the set of files one writer rotates through, matched by one path pattern. One `[[source]]` block tails one file series, and is one connection. The glossary bans `stream` for our live traffic, and the venue's files are not that, but a word of our own keeps identifiers clear of it.
- A **line** is the bytes between two `\n` delimiters. One line is one **payload**.
- The **cursor** is the byte offset, in the file being read, of the first byte not yet delivered as part of a whole line.
- The **live edge** is the end of the newest file in the series.
- No bare `source`: a block is a `[[source]]` block, the venue's process is the **writer**.

### Decisions

| Decision | Why | Rejected |
|---|---|---|
| A new crate, `rust/ingress/dz-ingress-filetail`, and a `filetail` module in `dz-venue-composition` behind a feature of the same name | The family's rule: a transport is linked exactly when its crate is (`kind.rs` docs, `registry.rs:190-194`). An optional feature keeps a publisher that does not tail files from linking it. The module lets a document resolve to inputs with no transport code in the venue | Building it into the runtime, which would link it into every publisher |
| The transport owns `[source.upstream]` for its block, like `poll` | One precedent already built (`poll/src/config.rs:1-13`). A file-tail block has no venue keys: the adapter tells the series apart by `ConnectionId` | A `[source.upstream.filetail]` subtable, as the unbuilt multicast design proposes. It buys room for venue keys nobody needs here and is a second shape for the same rule |
| One line is one payload, without its `\n` | A parse error drops one line, not a batch (`driver.rs:611-617`). Each line gets its own receive stamp. The archive records payloads one by one. The adapter does no framing | A batch of lines per payload, which moves line splitting into every adapter and widens a parse error to the whole batch |
| Reads run on whichever task polls the driver, with plain `pread` calls of at most 256 KiB, and the transport yields after 1 MiB or 1,024 lines | The writer's newest data sits in the page cache, so a read is a bounded memory copy (about 25 to 50 µs per 256 KiB). No thread, no channel, no copy out of the read buffer, and the borrow rule of `Received::Payload` holds as it does for every other transport | A helper thread with a bounded channel: the first thread in the family, a second buffer hand-off, a join on shutdown, and its only gain is on a cold or remote filesystem this transport does not support. `tokio::fs`: every read is a hop to the blocking pool, which is a thread the family promised not to start (`poll/Cargo.toml:33-36`) |
| inotify on Linux, a 1 s rescan behind it; a 10 ms poll elsewhere | A wake within microseconds of the writer's `write`, where a timer cannot go below the tokio timer's 1 ms. The rescan catches what inotify misses (an overflowed queue, a filesystem that does not report) | Polling on Linux too, which adds up to a timer period of latency to every line on a quiet market. The `notify` crate, which starts a thread |
| File order comes from the fields of the pattern, compared as numbers in a fixed significance | Unpadded hours make name order wrong (`10` sorts before `9`). Modification times move with every write and say nothing about order | Name order, which `ReplayInput` uses and documents as a trap (`replay.rs:89-92`). Modification time |
| Any break in the lines one connection delivers ends the connection | `on_disconnected` is the only way to tell an adapter its per-connection state is no longer valid (`driver.rs:284-295`). A jump, an oversize line, a truncation or a replaced file each leave a gap that an adapter applying deltas must not read across | Skipping silently inside one connection and counting it, which leaves a book wrong with only a counter to say so |
| The cursor survives a reconnect. A connection that stays behind the live edge for `jump_after` ends, and the next connect moves to the live edge | A fault of any length (a permission blip, a truncation, a backoff grown to its maximum) resumes with nothing lost, because time disconnected is not time behind. A reader that cannot catch up while connected does not go on replaying stale data the adapter will drop anyway | Applying `start` at every connect, which re-reads or skips at every blip. Counting time disconnected as a stall: the backoff grows to 30 s by default (`dz-ingress-core/src/config.rs:231-233`, `driver.rs:532-536`) against a 10 s `jump_after`, so a missing root would jump, and a quiet writer under `idle_timeout` would skip the first lines it writes after a reconnect |
| The receive stamp is the wall clock read after the `pread` that brought the line's `\n` in | It is when the line reached this process, which is what a receive stamp means (`payload.rs:16-19`). `StampSource::Read` | The file's modification time, which is per file and moves on every write |
| Counters go to `dz_ingress_filetail_*` collectors through `Venue::collectors`, read from atomics the transport writes | The path exists today and costs no break. The closed `dz_publisher_ingress_*` set stays the cross-venue contract | Widening the closed set and adding a required `Input` method, which breaks every `Input` implementor for counts only one transport has |
| `send` is `Fatal` | Nothing leaves a file-tail connection, so an adapter writing to one is a composition error, as the multicast design rules for its own receive-only transport (`2026-10-19-multicast-ingest-transport-design.md:794`) | Accepting and dropping, which hides an adapter bug |

### The crate

`rust/ingress/dz-ingress-filetail`, package `dz-ingress-filetail`, added to `rust/Cargo.toml` `members` after `ingress/dz-ingress-poll`. `#![forbid(unsafe_code)]`.

```toml
[dependencies]
dz-adapter-core = { path = "../../adapter/dz-adapter-core" }
# `filetail` is the marker that makes the token resolve; `tokio` brings TokioClock.
dz-ingress-core = { path = "../dz-ingress-core", features = ["filetail", "tokio"] }
serde = { workspace = true }
thiserror = { workspace = true }

[target.'cfg(target_os = "linux")'.dependencies]
# `net` for AsyncFd over the inotify descriptor. No `rt`: this crate spawns nothing.
tokio = { version = "1", default-features = false, features = ["net"] }
nix = { workspace = true, features = ["inotify"] }

[dev-dependencies]
toml = { workspace = true }
tempfile = { workspace = true }
tokio = { version = "1", features = ["macros", "rt", "net", "time"] }
```

It depends on nothing above the ingress layer, which is the rule the other three obey. Modules: `config` (the table and its checks), `pattern` (parse, match, order, walk), `buffer` (lines out of reads), `tail` (`FileTailInput`), `wake` (inotify, or the fallback), `stats` (counters).

`dz-ingress-core` changes in two places, both additive: `config::parse_duration` becomes `pub` (with `de_duration` beside it), so this crate does not add a sixth copy of the duration grammar (copies today: `dz-ingress-core/src/config.rs:244`, `dz-ingress-poll/src/config.rs:449`, `dz-publisher-runtime/src/duration.rs:33`, `dz-recorder-core/src/config.rs:395`, `dz-recorder/src/cli.rs:322`); and the doc on `Kind::FileTail` names the crate.

### Configuration

A document names the transport per block, `ingress = "filetail"`, and states the table in that block's `[source.upstream]`. A file-tail series is always a `[[source]]` block, even when there is one: `[adapter.upstream]` is the venue's own table.

```toml
[[source]]
name    = "book-a"            # the ConnectionId, and every metric label's value
ingress = "filetail"
role    = "primary"

[source.upstream]
path = "/var/lib/venue-node/data/book-a/hourly/{yyyy}{mm}{dd}/{H}"
# start          = "end"      # "end" (default), "beginning" or "offset"
# start_file     = "/var/lib/venue-node/data/book-a/hourly/20261203/14"  # only with "offset"
# start_byte     = 0          # only with "offset"
# max_line_bytes = 67108864   # default 64 MiB
# rotation_grace = "5s"       # default
# jump_after     = "10s"      # default; "off" never jumps
# at_end         = "wait"     # default; "stop" ends the connection at the live edge

[[source]]
name    = "book-b"
ingress = "filetail"
role    = "upstream-partition"   # carries data no other block carries

[source.upstream]
path = "/var/lib/venue-node/data/book-b/hourly/{yyyy}{mm}{dd}/{H}"
```

Several series that the adapter joins are one `primary` and one `upstream-partition` per further series: each carries data no other connection carries, so a fatal error on any of them must end the process (`rust/venue/dz-venue-composition/src/config.rs:74-108`).

`FileTailConfig`, `#[serde(deny_unknown_fields)]`:

| Key | Type | Default | Checked at load |
|---|---|---|---|
| `path` | string | **required** | Absolute. Parses as a pattern (below) |
| `start` | `"end"`, `"beginning"`, `"offset"` | `"end"` | `"offset"` requires `start_file` and `start_byte`; the other two refuse them |
| `start_file` | string | none | Absolute, and matches `path`'s pattern |
| `start_byte` | integer | none | Any `u64` |
| `max_line_bytes` | integer | `67108864` | Greater than 0, at most `1073741824` (1 GiB, past which the number is a slip) |
| `rotation_grace` | duration | `"5s"` | Greater than zero |
| `jump_after` | duration or `"off"` | `"10s"` | At least `1s` (below that a value is a unit slip, `"10ms"` for `"10s"`, and would jump on every scheduling hiccup) |
| `at_end` | `"wait"`, `"stop"` | `"wait"` | |

`[ingress]` keys: `connect_timeout` is not consulted (every connect step is a local system call). The backoff pair paces reconnects as for every transport. `rate_limit_per_second` has nothing to pace. `idle_timeout`, when set, is the silent-writer guard: a series with no whole line for that long ends with `Timeout`. It is one value for the whole document (`rust/ingress/dz-ingress-core/src/config.rs:91-92`), so set it above the longest quiet spell of the quietest series. Part 3 decides whether it becomes per block.

#### The path pattern

`path` is an absolute path whose later components may hold fields. The **root** is the longest leading run of directory components with no field. The last component, the file name, is never part of it, so a fixed file's root is its directory. The root must exist at connect.

| Field | Matches | Value |
|---|---|---|
| `{yyyy}` | 4 digits | year |
| `{mm}` | 2 digits, `01` to `12` | month |
| `{dd}` | 2 digits, `01` to `31` | day |
| `{HH}` | 2 digits, `00` to `23` | hour |
| `{H}` | `0` to `23`, no leading zero | hour |
| `{seq}` | 1 to 19 digits | a counter, compared as a number |

Rules, each refused at load with `ConfigError::PathInvalid { path, reason }`, the reason naming the rule:

- A field appears at most once. `{H}` and `{HH}` are not both present.
- Fields appear in falling significance along the path: `yyyy`, `mm`, `dd`, hour, `seq`. A less significant field never sits in an outer component than a more significant one. This is what lets the walk below prune by directory.
- A variable-width field (`{H}`, `{seq}`) is followed by a literal character or the end of its component, so a name has one reading.
- No `..`, no empty component, no `{` that does not open a field above.
- No field at all is allowed: the series is one fixed file, which never rotates.

A file's **key** is the tuple `(yyyy, mm, dd, hour, seq)` with absent fields as 0. Files are ordered by key. Names that do not match, such as a writer's temporary file, are ignored. `start_file` must match the pattern.

**The walk.** Discovery lists directories level by level from the root. At each level it keeps entries whose component matches and whose partial key (the fields seen so far) is at least the current file's partial key at that level, so its cost does not grow with retention. It returns the files newer than the current one, in key order, with their sizes and `(device, inode)`. On Linux it adds an inotify watch on every directory it lists. With no current file (first connect, after a jump) it finds the newest file by descending largest first, backing out of a directory that holds no matching file.

### Behavior

#### Connect

1. A series in `at_end = "stop"` that has already reached its end returns `Fatal("the file series was read to its end; a stopped series does not reconnect")`, as `ReplayInput` does (`replay.rs:188-194`).
2. The root is opened. `ENOENT` is `Connect { Unresolved }`, `EACCES` or `EPERM` is `Connect { Unauthorized }`, any other error `Connect { Refused }`, each with the path and the errno in the detail.
3. The walk runs. No matching file is `Connect { Unresolved, "no file under <root> matches <pattern> yet" }`. The driver retries under the backoff, so a writer that starts later is picked up at the next attempt (at most `reconnect_backoff_max` after the first file appears).
4. The position is chosen, in this order:
   - **A flagged restart** from the previous connection's ending: after a truncation or a replaced file, byte 0 of that file; after an oversize line, the cursor, in the discard state (below); after a stall, a **jump**: the newest file, at its end, aligned as `start = "end"` aligns. `jumps` is incremented, and `skipped_bytes` gains the rest of the old file, every file between, and the newest file up to the attach point. One line on stderr names the connection, the two files and the bytes skipped. Connect compares no times: whether to jump was decided while connected (receive, step 2).
   - Whatever the position, an opened file is checked against the walk: the same `(device, inode)`, and no shorter than the walk saw. A name replaced between the walk and the open runs the walk again, up to three times, before the connect fails and the backoff takes over.
   - **The first connect** applies `start`. `"end"`: the newest file at its size `S`; if `S > 0` and byte `S - 1` is not `\n`, the writer is mid-line, so the position is `S` in the discard state. `"beginning"`: byte 0 of the newest file. `"offset"`: `start_file` at `start_byte`, in the discard state if the byte before it is not `\n`; a missing file or a byte past its end is `Connect { Unresolved }`, retried.
   - **Otherwise** the cursor, in the file it belongs to. If that file has gone and a newer one exists, byte 0 of the next one (one stderr line). If its `(device, inode)` changed or its size is below the cursor, byte 0 of what is there now.
5. On Linux the inotify instance is created here, not in the constructor: the constructor runs before the runtime exists (`run.rs:455`, `run.rs:657`), and `AsyncFd` needs one. `EMFILE` or `ENOSPC` is `Connect { Refused }` naming `fs.inotify.max_user_instances` and `max_user_watches`.

What survives a reconnect, by decision: the cursor and its file's identity, and the restart flag. These are the series' position, not the connection's. So does the connected time spent behind the live edge, which resets only at the live edge and after a jump. The moment last at the live edge does not survive: time disconnected is not time behind. The line buffers, open files, the files in grace and the watches are per connection and go in `shutdown`. The buffers keep their allocation and drop their contents.

#### Receive

One call returns at most one line. Each pass, in order:

1. **Yield.** If 1 MiB was read from files (`YIELD_AFTER_BYTES`, counting every `read_at`, so the bytes of a line still being assembled count) or 1,024 lines were found, empty ones included (`YIELD_AFTER_LINES`), since the last yield, the counters reset and the future returns `Pending` once after waking its own waker. A partial line stays in its buffer. The check runs before each read as well as after each line, so assembling one 64 MiB line yields every 1 MiB. The driver then calls `drained()` (`driver.rs:585`), which sends what is packed. That is wanted: a packed datagram should not wait behind the other drivers and the tick. The yield reaches the task once #255 makes the driver hand a first `Pending` back to it (Part 3, Decision 2).
2. **Stall.** If `jump_after` is set and the reader has been away from the live edge for `jump_after`, counted on `steady_ns` and only while connected (the time carried from earlier connections since the reader last stood at the live edge, plus this connection's time since its connect or its last moment at the live edge, whichever is later), the call sets the restart flag to jump and returns `Ended { RemoteClose, "fell <n> s behind the writer; the next connect jumps to the newest file" }`. The jump happens at the next connect (above), so `on_disconnected` and `on_connected` bracket the gap. Time disconnected never counts, so a backoff of any length resumes at the cursor. Connected time behind adds up across connections, so a reader whose connection ends every few seconds while behind (a repeated read error, a fifth file in grace) still reaches `jump_after` and jumps, rather than replaying stale lines for ever.
3. **The files in grace** (below), oldest first: the next whole line of the first that has one. Counted in `late_lines`. At the end of a file in grace its size is checked too: below what was read from it is a truncation, which ends the connection with `Ended { RemoteClose, ... }`. A file in grace is the connection's, not the series' position, so the next connect resumes at the current file's cursor.
4. **The current file**: its next whole line, if any.
5. **Checks** on the current file at its end, by `fstat`, before any rotation, so a truncation is seen even when a newer file exists: size below the cursor is a truncation; link count 0 with no newer file is a removal. Each returns `Ended { RemoteClose, ... }` and sets the restart flag. A read that fails returns `Ended { RemoteClose, "<path>: <errno>" }`.
6. **Rotation**, when the current file is at its end: if a rescan is due (a directory event, `RESCAN_INTERVAL` of 1 s elapsed, or every wake on the fallback) and the walk finds a newer file, the next file in key order becomes current at byte 0, the old one joins the files in grace, and `rotations` is incremented. A file whose last write (`fstat` mtime) is older than `rotation_grace` before the clock's wall time is closed at once instead, as a grace expiry would close it: no writer is using it, so reading through a backlog of finished files puts nothing in grace. At most `MAX_FILES_IN_GRACE` (4) files are in grace at once. A rotation that would make a fifth ends the connection with `Ended { RemoteClose, "<n> files rotated within rotation_grace" }`, so `on_disconnected` marks the gap: lines a writer adds late to the oldest are not read. The next connect resumes at the cursor. Back to step 3. A walk that cannot list a directory or read a file ends the connection, unless the entry vanished since its parent was listed (a writer removing old directories is not a fault). So does a next file that will not open, and so do two files at one key at or after the current one (`{seq}` takes leading zeros, so `part-9.log` and `part-09.log` are one place). Passing any of these over would leave a gap the next walk, which lists only newer files, never returns to. The next connect resumes at the cursor.
7. **The live edge.** With no newer file known and every file in grace drained, the reader is at the live edge and its time is recorded. With `at_end = "stop"` the call returns `Ended { RemoteClose, "read to the end of <file>" }` and marks the series spent. A partial line left at the end is not delivered and counts in `abandoned_bytes`.
8. **Wait** for the first of: inotify readable (Linux), the 10 ms fallback sleep (elsewhere), the earliest grace deadline, the next rescan, the liveness deadline (`LIVENESS_INTERVAL`, 1 s), and the driver's `budget`. A `budget` that elapses returns `Idle`. A liveness deadline returns `Liveness`, the obligation at `input.rs:192-207`: the files are still open and readable, which is all a file-tail connection can prove. Waits go through the injected `Clock::sleep`, raced against inotify readiness with `poll_fn`, so tests do not sleep.

`send` returns `Fatal("a file-tail connection carries nothing upstream; the adapter wrote to <connection>")`. `stamp_source` keeps the default, `Read`.

**The order an adapter sees.** Within one connection, every line of every file from the attach point, files in key order, each file in byte order, with one exception: during a grace, a line the writer adds late to a file in grace arrives after lines of the current file that were read first. Any other discontinuity ends the connection.

#### Rotation and the grace

The next file is found by the walk, never predicted from the clock, so the transport works the same in a test and in a replay of copied files. A directory watch reports `IN_CREATE` and `IN_MOVED_TO` for a new file or a new day directory, and any event other than `IN_MODIFY` (or `IN_Q_OVERFLOW`) makes a rescan due at once. Mask on every watched directory: `IN_MODIFY | IN_CREATE | IN_MOVED_TO | IN_MOVED_FROM | IN_DELETE | IN_DELETE_SELF | IN_MOVE_SELF`. A watch on a directory reports `IN_MODIFY` for the files in it, so no file watch is needed. Events are read from the non-blocking descriptor into a fixed 4 KiB buffer and only `wd` and `mask` are parsed: `nix`'s `read_events` allocates per event.

**The old file is read until it has been quiet for `rotation_grace`.** Each time it yields bytes, its deadline moves out by `rotation_grace`. So a writer that finishes a line just after it opens the next file is read, and one that creates the next file ahead of time and keeps writing the old one is followed for as long as it writes. When the deadline passes, the file is closed, and `abandoned_bytes` gains its size less its cursor (a partial line the writer never finished, or bytes written after the grace). Each file has its own line buffer, so an old file's partial line survives the switch. The buffers come from a pool of `MAX_FILES_IN_GRACE + 1`, each allocated the first time it is needed and then kept, so rotation allocates nothing in steady state. Files that rotate faster than the grace stay readable: if `A`, `B` and `C` appear within one grace, `A` and `B` stay open, and a line completed in `A` after `C` is current is delivered. Closing `A` at the second rotation would lose that line with no sign.

**A file removed while it is being read** is drained through the open descriptor when a newer file exists, and is a rotation. With no newer file it ends the connection. A file whose `(device, inode)` changes under the same name at a rescan was replaced, and ends the connection with a restart at byte 0.

**Linux and elsewhere.** On Linux, inotify for the wake and the 1 s rescan behind it, so a missed event costs at most a second. Elsewhere (the crate builds on any Unix the workspace builds on), the wait is a 10 ms `Clock::sleep` and every wake at the end of a file rescans; the first connect writes one stderr line saying the series is polled. A network or FUSE filesystem that does not report writes to inotify gets the 1 s safety rescan, and is not a supported placement.

#### Lines, partial lines and the maximum

`LineBuffer` holds one file's unread bytes, `Vec<u8>`, allocated at the first connect at `INITIAL_BUFFER` (1 MiB) and kept across reconnects.

- A line is found by scanning for `\n` from the end of the last line. It is handed out as `&buf[start..newline]`. A `\r` before the `\n` stays: the payload is the writer's bytes less the delimiter.
- An empty line is skipped. Its byte counts in `bytes_read`, and nothing else.
- With no whole line left, the partial tail moves to the front of the buffer and the next `pread` appends at most `READ_CHUNK` (256 KiB) at the cursor plus the held length. A read that ends mid-line therefore keeps the line, and the line arrives whole once its `\n` does, across as many reads as it takes.
- When the partial line fills the buffer, the buffer doubles, up to `max_line_bytes` plus `READ_CHUNK`. A read happens only while at most `max_line_bytes` bytes are held, so that is enough. A buffer grown past `INITIAL_BUFFER` shrinks back to it when its file closes and when its line is dropped as oversize, so one long line does not pin memory for the life of the process. Growth and that shrink are the only allocations after connect, and they happen only around a line longer than `INITIAL_BUFFER`.
- **The memory bound** per connection is `INITIAL_BUFFER` for each open file, at most `MAX_FILES_IN_GRACE + 1` of them (5 MiB), plus up to `max_line_bytes + READ_CHUNK` for each file assembling a line longer than that: about 320 MiB in the worst case at the 64 MiB default, about 5 GiB at the 1 GiB maximum. `max_line_bytes` is the knob, and its default suits a writer whose longest line is a few MiB.
- **The discard state.** A connect that must start at a line boundary it cannot see sets it: after an oversize line, and for `start = "end"` or `"offset"` landing mid-line (one byte read before the attach point decides). `recv` then reads as usual but keeps nothing until the next `\n`: the bytes up to and including it are passed over without buffering, so the cap does not apply however long the rest of the line is, and a `\n` that arrives only after the reconnect still ends it. They count in `bytes_read` and against the yield. Connect itself reads at most that one byte.
- **Past `max_line_bytes`**. The limit is on the bytes before the `\n`; a `\r` there counts, since it is payload. A partial line of exactly `max_line_bytes` waits for its delimiter. A line is oversize when a partial line holds `max_line_bytes + 1` bytes with no `\n`, or when a whole line found in the buffer is longer than `max_line_bytes`. Then the bytes held are dropped, `oversize_lines` is incremented, the restart flag records "the cursor, in the discard state" (for a whole line, the byte after its `\n`, with no discard), and the call returns `Ended { RemoteClose, "a line in <file> at byte <n> is longer than max_line_bytes (<m>)" }`. The adapter gets `on_disconnected`, and the next connect resumes after that line. Never a truncated line: a payload is a whole line or nothing.

`on_payload` must not allocate, and this transport makes that easy: the payload borrows the buffer, and nothing per line allocates on either side of the boundary.

#### Threading and the budget

Reads run on the task that polls the driver: the publisher loop in the inline model, a worker in the threaded one. They are `std::os::unix::fs::FileExt::read_at` calls at the cursor, at most 256 KiB each. The yield in step 1 bounds the work between two yields to 1 MiB read or 1,024 lines, plus at most one read. It counts bytes read, not bytes delivered, because the driver's own budget (Part 3) cannot act inside one `recv`, and assembling one 64 MiB line is 256 reads in one call. A line count alone cannot bound the work, for the same reason; a byte count alone cannot either, because 1 MiB of 70-byte lines is 15,000 `on_payload` calls.

Each read takes two `Clock::steady_ns` readings. A read longer than 1 ms is counted in `slow_reads`, which is how an operator sees the one assumption this decision makes, that the newest data is in the page cache, fail.

Backpressure needs nothing new. Under the threaded model a full queue holds the next `recv` (`threaded.rs:175-224`), the reader stops, the writer runs ahead, and past `jump_after` the series jumps. Under the inline model the loop simply reads slower than the writer, with the same outcome.

#### Limits

- **A cold read blocks the loop.** A read of data not in the page cache waits on the disk, on the loop's task. `slow_reads` counts it. `preadv2` with `RWF_NOWAIT` would let the transport see a cold read and defer it, but it is Linux-only and not in the standard library. It is a follow-up if `slow_reads` moves on a supported placement.
- **A truncation is seen at the end of the file.** The size is checked when the reader reaches the end and finds no more bytes. A writer that truncates a file and rewrites it past the cursor before the reader gets there is not seen: the reader goes on from the old cursor in the new bytes. A writer that rotates by creating files, which is what this transport is for, never does that.
- **The early close reads two clocks.** It compares the kernel's mtime with `Clock::wall_ns`. In production both are the host's real-time clock. A step of that clock misjudges it. After a backward step, finished files look recent, so a backlog fills the grace and ends the connection, which resumes at the cursor with nothing lost. After a forward step, a recently written file closes early, and a line its writer adds late counts in `abandoned_bytes`. Tests set mtimes on the test clock's timeline.

#### Connection and reconnect, summarized

| Event | What the driver sees | What the adapter is told | Counted |
|---|---|---|---|
| Root or first file missing | `Connect { Unresolved }`, retried | nothing | `connect_failures_total{reason="unresolved"}` |
| Permission denied at connect | `Connect { Unauthorized }`, retried | nothing | `connect_failures_total{reason="unauthorized"}` |
| inotify limits | `Connect { Refused }`, retried | nothing | `connect_failures_total{reason="refused"}` |
| Connected | `Ok` | `on_connected` | `connection_state` 1 |
| Rotation | nothing | nothing | `dz_ingress_filetail_rotations_total` |
| Writer silent past `idle_timeout` | `Idle` | `on_disconnected(Timeout)` | `reconnects_total{reason="timeout"}` |
| Stall past `jump_after` | `Ended { RemoteClose }` | `on_disconnected(RemoteClose)`, then `on_connected` at the live edge | `reconnects_total{reason="remote_close"}`, `jumps_total`, `skipped_bytes_total` |
| Line past `max_line_bytes` | `Ended { RemoteClose }` | `on_disconnected(RemoteClose)` | `oversize_lines_total`, `reconnects_total` |
| Truncated or replaced file | `Ended { RemoteClose }` | `on_disconnected(RemoteClose)`, resumes at byte 0 | `reconnects_total` |
| Current file removed, no newer | `Ended { RemoteClose }` | `on_disconnected(RemoteClose)` | `reconnects_total` |
| Read error mid-file | `Ended { RemoteClose }` | `on_disconnected(RemoteClose)` | `reconnects_total` |
| `at_end = "stop"` at the live edge | `Ended`, then `Fatal` at the next connect | `on_disconnected(RemoteClose)` | `reconnects_total` |
| `send` | `Fatal` | `on_disconnected(RemoteClose)` | |

`RemoteClose` for every local ending, with the reason in the detail, follows the multicast design's ruling against widening the four-value set (`2026-10-19-multicast-ingest-transport-design.md:795`; the set is `rust/adapter/dz-adapter-core/src/payload.rs:78-87`). A jump delivers payloads, so the delay sequence resets (`driver.rs:532-536`) and the reconnect waits the opening window, 500 ms to 1 s by default.

#### The receive stamp

`Received::Payload { ts_ns: Some(t) }`, where `t` is `Clock::wall_ns()` read right after the `pread` whose bytes held the line's `\n`. The lines of one read share one stamp. This is the moment the line reached this process. The writer's own delay to disk is inside `venue_to_recv` and cannot be separated from it.

What that means for `dz_publisher_venue_to_recv_latency_seconds`: in steady state it measures the writer's flush delay plus this transport's wake latency. After a reconnect that resumes, and during a `start = "beginning"` or `"offset"` backlog, its observations are large, and they are true: those lines are that stale when published. A jump bounds them to about `jump_after`. Read the histogram's tail on a file-tail connection beside `jumps_total` and `reconnects_total`. Under the threaded model, `queue_wait` is measured from the same stamp (`threaded.rs:40-44`).

#### Metrics

The normative series move as for every transport: `connection_state`, `reconnects_total{reason}`, `connect_failures_total{reason}`, `bytes_total` (payload bytes, without the delimiters), and the adapter's `messages_total` and `parse_errors_total`.

The transport's own, all with the one label `connection`, pre-created at 0 for every file-tail block. The `venue_registry` adds `venue` and `source_id` as constant labels (`venue_registry.rs:15`).

| Series | Type | Meaning |
|---|---|---|
| `dz_ingress_filetail_bytes_read_total` | counter | Bytes read from files, delimiters, empty lines and skipped bytes included |
| `dz_ingress_filetail_lines_total` | counter | Whole lines delivered |
| `dz_ingress_filetail_rotations_total` | counter | Moves to the next file in key order |
| `dz_ingress_filetail_late_lines_total` | counter | Lines read from a file in grace |
| `dz_ingress_filetail_abandoned_bytes_total` | counter | Bytes left unread in a file closed at the end of its grace, or at the end of a stopped series |
| `dz_ingress_filetail_jumps_total` | counter | Jumps to the live edge after a stall |
| `dz_ingress_filetail_skipped_bytes_total` | counter | Bytes a jump passed over |
| `dz_ingress_filetail_oversize_lines_total` | counter | Lines dropped as longer than `max_line_bytes` |
| `dz_ingress_filetail_slow_reads_total` | counter | Reads that took longer than 1 ms |
| `dz_ingress_filetail_lag_bytes` | gauge | Bytes written and not yet read: the current file's size less the cursor, each file in grace likewise, and every newer file's size |
| `dz_ingress_filetail_lag_files` | gauge | Matching files newer than the one being read |

The gauges refresh at every rescan, so at least once a second while connected, and at each rotation and jump. While disconnected they hold their last value.

The transport writes these into `FileTailStats`, an `Arc` of `AtomicU64`s (relaxed), and never names Prometheus. `FileTailInput::stats(&self) -> FileTailStats` hands out a handle. `dz_venue_composition::filetail::FileTailCollector` implements `prometheus::core::Collector` over a list of `(ConnectionId, FileTailStats)` and reads them at scrape time.

#### Types and signatures

```rust
// dz-ingress-filetail
pub struct FileTailConfig { /* the table above */ }
impl FileTailConfig {
    pub fn check(&self) -> Result<(), ConfigError>;
}
pub enum ConfigError {
    PathNotAbsolute { key: &'static str, path: String },
    PathInvalid { path: String, reason: &'static str },
    StartFileOutsidePattern { start_file: String, path: String },
    OffsetKeysMissing,          // start = "offset" without start_file and start_byte
    OffsetKeysWithoutOffset,    // start_file or start_byte with start = "end" or "beginning"
    ZeroMaxLine,
    MaxLineTooLarge { stated: u64, most: u64 },
    ZeroGrace,
    JumpAfterBelowFloor { stated: Duration },
}
pub struct FileTailInput { /* ... */ }
impl FileTailInput {
    pub fn new(connection: ConnectionId, config: &FileTailConfig, clock: Arc<dyn Clock>)
        -> Result<Self, ConfigError>;   // runs check(); opens nothing
    pub fn stats(&self) -> FileTailStats;
}
impl Input for FileTailInput { /* as above */ }
impl core::fmt::Debug for FileTailInput { /* connection, path, current file, cursor */ }
pub struct FileTailStats(/* Arc<...> */);
impl FileTailStats { pub fn read(&self) -> FileTailCounts; }
pub struct FileTailCounts {
    pub bytes_read: u64, pub lines: u64, pub rotations: u64, pub late_lines: u64,
    pub abandoned_bytes: u64, pub jumps: u64, pub skipped_bytes: u64,
    pub oversize_lines: u64, pub slow_reads: u64, pub lag_bytes: u64, pub lag_files: u64,
}

// dz-venue-composition, feature `filetail`
pub mod filetail {
    pub struct FileTailInputs {
        pub inputs: Vec<Box<dyn Input>>,       // one per file-tail block, in document order
        pub collector: Box<dyn Collector>,     // FileTailCollector over all of them
    }
    pub fn open(cx: &AdapterContext<'_>) -> Result<FileTailInputs, AdapterInitError>;
    pub struct FileTailCollector { /* ... */ }
}
```

Every error message names the key and what would have been accepted, the standard of `dz-ingress-core/src/error.rs:216-222`.

`filetail::open` builds one `FileTailInput` per `cx.sources()` entry whose `kind` is `Kind::FileTail`, with that block's `connection`, its `upstream` table deserialized as `FileTailConfig`, and a shared `TokioClock`. It refuses, as `AdapterInitError`: a table that does not deserialize (the `toml` error names the key); a `ConfigError`; two enabled file-tail blocks whose `path` strings are equal (`"[[source]] \"a\" and \"b\" tail one file series"`, the copy-paste failure: two connections delivering every line twice); and a document whose `[ingress] kind = "filetail"` declares no `[[source]]` block. A venue's registration is then:

```rust
registry.with("a-venue", |cx| {
    let tails = dz_venue_composition::filetail::open(cx)?;
    Ok(Venue::new(Box::new(VenueAdapter::new(cx)?), tails.inputs)
        .with_collectors(vec![tails.collector]))
})
```

A venue mixing file-tail blocks with others builds the others itself and appends them. `check_sources` already holds the built names to the document's (`run.rs:832`).

### Replay

The archive and replay path is Part 4's. What it can rely on from this transport:

- One payload is one line, without its `\n`, so an archive records `Payload::bytes` verbatim and needs no framing of its own.
- Each payload carries `recv_ts_ns` from `Clock::wall_ns`, and its `ConnectionId` is the block name.
- **Many payloads share one stamp**: every line of one read. An order by stamp would need a tie-break to keep two lines of one file from swapping. Part 4 replays in record order and needs none.
- `stamp_source()` is `Read`, for the archive header.
- `at_end = "stop"` with `start = "beginning"` or `"offset"` and `jump_after = "off"` re-reads one series deterministically, payload for payload. It is a test vehicle. It is not a replay of several connections: each block reads on its own schedule and stamps with the wall clock, so the interleaving across blocks is not reproducible. Replaying a join needs recorded stamps.

### Docs to update

- `rust/ingress/README.md`: a row for `dz-ingress-filetail`, and a short section saying what a connection is for a directory, that reads run on the loop with a byte and line budget, and why no thread.
- `BRINGING-UP-A-FEED.md`: the dependency line under "Depend on these crates"; in "Several sources for one feed", a bullet "A file-tail block states its own path pattern" covering the table, the roles for joined series, `idle_timeout` against the quietest series, what a jump and a late line mean, and the `dz_ingress_filetail_*` series.
- `rust/ingress/dz-ingress-core/src/kind.rs:42-43`: the doc names `dz-ingress-filetail`.
- `rust/venue/dz-venue-composition/src/lib.rs`: the `filetail` module in the crate docs, and why it is behind a feature.
- The new crate's `lib.rs` docs carry this section's argument: the file series, the order, the grace, the yield, and why no thread.

### Breaks

None for implementors of `Adapter`, `ThreadedAdapter`, `EventSink`, `ListingSink` or `Input`: no trait gains or changes a method, and `QueuedInput` needs no change. None for document authors: `ingress = "filetail"` was refused with `KindNotLinked` and now resolves in a binary that links the crate; no document valid on `main` changes meaning. Additive API: `dz_ingress_core::config::parse_duration` and `de_duration` become public; `dz-venue-composition` gains an optional `filetail` feature and module. Nothing here requires a minor bump on its own; it can ship in the same minor as the other areas.

## Part 3. The loop: time and fairness

This section settles items 4 and 5 of #249. Item 4 (time) is built by #254 and item 5 (fairness) by #255. They land as two stacked pull requests, time first. Every citation is at `7b99f45`.

### Background

**What drives an adapter today.** `Adapter` has six entry points: `poll_listings`, `on_connected`, `poll_upstream`, `on_disconnected`, `on_payload` and `snapshot` (`dz-adapter-core/src/adapter.rs:110`, `:145`, `:216`, `:247`, `:295`, `:345`). Nothing calls an adapter because time has passed. Every method may not block, sleep or do I/O, and `on_payload` must also be allocation-free and "a pure function of the payload and the adapter's own state" (`adapter.rs:19-29`, `:251-256`). That purity is what the recorder's re-lowering depends on (`dz-recorder-relower/src/relower.rs:4-11`).

`on_payload` already receives a time reading: `Payload::recv_ts_ns`, "our own clock, never the venue's" (`dz-adapter-core/src/payload.rs:16-19`). The driver fills it from the transport's stamp or from `Clock::wall_ns` (`dz-ingress-core/src/driver.rs:592-599`), so it is on the wall timeline. A kernel stamp is too (`dz-ingress-core/src/input.rs:19-25`).

**The two input models.** In the inline model, every driver and the tick are futures in one task on a current-thread runtime (`dz-publisher-runtime/src/run.rs:11-28`). `compose_and_run` builds one `Driver` per input (`run.rs:727-738`), polls them all from one `poll_fn` (`run.rs:773-787`, through `poll_first_fatal_run_to_give_up` at `run.rs:1837-1863`) and races that against `tick_loop` and the signal handler in an unbiased `tokio::select!` (`run.rs:789-797`). `tick_loop` sleeps `TICK` (10 ms, `run.rs:89`) after each tick body (`run.rs:1392-1398`).

In the threaded model, each connection runs the same `Driver` on a worker task and decodes there. The publisher loop drains a queue of `QUEUE_DEPTH` (65,536) in batches of `BATCH` (32) (`threaded.rs:90`, `:103`) and runs the tick between batches under a biased select, starting the next tick's sleep after the body (`threaded.rs:780-813`, `:795-799`). Both models run one tick body, `Ticker::tick` (`run.rs:1405-1551`), called from `tick_loop` and from the threaded loop's tick closure (`threaded.rs:871-874`). In both, the adapter the tick reaches is the shared `Arc<Mutex<Box<dyn Adapter>>>`. For a threaded venue that box holds `ThreadedAsInline` (`dz-venue-composition/src/registry.rs:288-349`, built at `:382-394`).

**Why a backlog starves the inline tick.** `Driver::pump` loops on `recv` (`driver.rs:557-687`). When the receive is ready on its first poll, the driver handles the payload and loops again, and never returns `Pending` (`driver.rs:580-589`). So the future `poll_first_fatal_run_to_give_up` polls does not return. The `select!` in `run.rs:789` never gets control back, `tick_loop` is never polled, and the tick body does not run. That means no heartbeat (`publisher.rs:2053-2054`), no manifest, no definition datagram, no snapshot slot (`run.rs:1502-1517`) and no `flush_live` (`publisher.rs:1048-1049`) until the input stops being ready. `MAX_LIVE_HOLD` already admits this: "while `recv` stays ready the tick never runs" (`publisher.rs:99-114`). A socket rarely stays ready for long. A file the publisher is behind on stays ready until it catches up.

**The `[ingress]` policy today.** One `Policy` holds `connect_timeout`, the backoff pair, `rate_limit_per_second` and `idle_timeout` (`dz-ingress-core/src/config.rs:141-151`), validated by `IngressConfig::policy` (`config.rs:184-220`). Every driver gets the same value: `Driver::new(.., config.ingress)` inline (`run.rs:735`) and `spawn(.., config.ingress, ..)` threaded (`threaded.rs:861`, parameter at `threaded.rs:712`). The backoff and the rate limiter are already per driver (`driver.rs:370-378`). Only the value is shared. A `[[source]]` block can name its transport (`dz-publisher-runtime/src/config.rs:229-233`) and nothing else from `[ingress]`. #183 asks for an idle timeout per upstream source.

### Decision 1: time is a defaulted method on `Adapter`

**Chosen: `Adapter::on_tick`, called from the runtime's tick body.** Rejected: time payloads injected by a transport. Three reasons, each from the code.

- Time is not a property of one connection. An adapter that joins several upstream connections needs one clock. A transport-injected time payload arrives once per input, per driver, interleaved with that driver's payloads only, so an adapter with three inputs gets three clocks.
- A transport cannot inject time without a timer racing its receive. With no idle guard the driver hands `recv` a budget of `None` and waits inside it for the life of a quiet connection (`driver.rs:574-589`, `input.rs:181-185`). The `Input` contract puts deadlines in the transport precisely so the driver does not cancel a receive mid-message (`input.rs:111-120`). A time payload means either every transport grows a clock or the driver races `recv`, and both reopen that hazard.
- In the threaded model a payload reaches a `Decoder` on the connection's task (`threaded.rs:292-308`), while the state that holds a unit of work open lives on the loop, in `on_decoded` (`dz-adapter-core/src/threaded.rs:213-215`). A time payload would reach the wrong half. The tick body already runs on the loop in both models.

Purity is kept a different way: `on_tick` is a pure function of `now_ns` and the adapter's state, and an offline run supplies `now_ns` from the recorded receive stamps (see "Replay" below).

#### The method

In `dz-adapter-core/src/adapter.rs`, after `on_disconnected`:

```rust
/// Time has passed. Called on the runtime's tick, every
/// [`TICK_INTERVAL`](crate::TICK_INTERVAL), whether or not a payload arrived
/// since the last call.
fn on_tick(&mut self, now_ns: u64, out: &mut dyn EventSink) {
    let _ = (now_ns, out);
}
```

In a new module `dz-adapter-core/src/tick.rs`, re-exported from the crate root:

```rust
/// How often the runtime calls `Adapter::on_tick`, and how far apart an
/// offline run spaces the ticks it derives.
pub const TICK_INTERVAL: Duration = Duration::from_millis(10);
```

`dz-publisher-runtime`'s `TICK` becomes `pub const TICK: Duration = dz_adapter_core::TICK_INTERVAL;`. Its value and its role as the snapshot serving rate (`run.rs:81-88`) do not change. The constant lives in the adapter crate because the call rate is part of the adapter's contract, and because the re-lowering links `dz-adapter-core` and not the runtime. An adapter constructor that needs to check its own grace period against the rate reads the constant. No `AdapterContext` accessor is needed, so #207 is not a dependency.

#### When it is called

- **Every tick body, in both input models.** `Ticker::tick` calls it once per body, with the `Tick`'s `now_ns`, and not at all when that is `None` (an offline run's wall ticks, Part 4). There is no cadence the adapter declares and no deadline it requests: #254 puts adapter-registered timers out of scope, and one virtual call and one uncontended lock 100 times a second cost nothing measurable. An adapter compares `now_ns` against its own deadlines.
- **Where in the body.** After `poll_listings` and before the recovery snapshots (`run.rs:1449-1507`). After the listings poll, so an instrument admitted this tick can be released into. Before the recovery snapshots, so a `desynchronised` raised from the hook gets its snapshot in the same tick, captured after its reset as `run.rs:1484-1490` requires. `publisher.tick()` runs later in the same body and starts with `flush_live` (`publisher.rs:1048-1049`), so what the hook packed leaves in this tick.
- **Not during shutdown.** The threaded drain at a signal (`threaded.rs:895-907`) applies queued events and does not tick. A unit still held when the process exits is not published. That matches the inline model, which publishes nothing after an exit.
- **Precision.** A unit whose deadline is `d` is released by the first tick at or after `d`: at most `TICK_INTERVAL` plus the tick's lateness (Decision 3) after `d`. For the motivating venue's 500 ms grace and 250 ms backstop, that is under 12 ms of error.

#### The clock

`now_ns` is the wall clock in nanoseconds since the Unix epoch, the same timeline as `Payload::recv_ts_ns`. It is read from the publisher's clock (`dz_publisher_refdata::Clock::unix_ns`, which `SystemClock` and `ManualClock` answer from the same reading as `wall_ns`: `clock.rs:88-110`, `:184-206`). The runtime makes it non-decreasing: `Ticker` holds the last value passed and passes `max(last, now)`. That follows the rule `Drain::recv` already applies to a stepped wall clock (`threaded.rs:526-530`).

Rejected: the monotonic reading. A deadline an adapter computes is `recv_ts_ns + grace`, and `recv_ts_ns` is a wall or kernel reading. A monotonic `now_ns` cannot be compared with it. An offline run also has only receive stamps to derive time from.

What the wall clock costs, stated rather than hidden:

- A forward step of the host clock releases every held unit early, as if its grace had ended. A backward step does too, for a while. The hook's `now_ns` is pinned at the last value passed, but receive stamps are not clamped (`driver.rs:597`, and the file tail's stamp is `wall_ns` too). After a backward step of `S`, a unit opened from a payload has `recv_ts_ns + grace` below the pinned `now_ns`, and the next tick releases it. For the length of `S`, every unit closes about one tick after its first row. A forward step corrected later has the same effect for the length of the step. Neither invents or drops an event, but both change how rows are grouped into units. So `on_tick`'s docs tell an adapter to compute a deadline as `recv_ts_ns + grace`, clamped to the last `now_ns` it was handed plus the grace only when the stamp sits more than a step threshold below that `now_ns`: the adapter's own constant, well above `TICK_INTERVAL` plus the longest a payload waits to be read, such as one second. That keeps the grace whole across a real backward step. A clamp on every payload would break offline parity: live, a tick can fall between a payload's receipt and its read, so the last `now_ns` can sit above a fresh stamp with no step at all, while `RecordedTicks` never yields a tick above a payload's stamp before that payload. A step shorter than the threshold is not corrected. The runtime does not clamp the stamps itself: a stamp is the evidence of when a payload arrived, and the recorder and the latency families read it as that.
- `now_ns` is not a promise that every payload received before it has been handed over. Inline, a payload may still sit in a transport buffer with an earlier kernel stamp. Threaded, decoded events may still be on the queue (`dz_publisher_ingress_queue_wait_seconds` measures how long). A unit closed by grace while the loop is more than the grace behind its transport can be closed short. That needs the loop to be hundreds of milliseconds behind, which `dz_publisher_tick_lateness_seconds` and the queue wait show.

#### What it may do

The sink the hook gets is the publisher's own, through a new `TickSink` wrapper in `run.rs`:

| `EventSink` call from `on_tick` | What happens |
| --- | --- |
| `event` | Forwarded. Lowered and sent like any event. |
| `desynchronised` | Forwarded. The recovery snapshot follows in the same tick body. |
| `payload_scope(Some(recv_ts_ns))` | Forwarded, so an event the adapter held from an earlier payload is measured from that payload's receipt. The same rule as `on_decoded` (`dz-adapter-core/src/threaded.rs:202-212`). After the hook returns, `Ticker` closes any scope the adapter left open with `payload_scope(None)`. |
| `upstream_message`, `upstream_identity` | Dropped. A tick is not an upstream message. Forwarded, `upstream_message` would feed the idle guard's upstream half (`publisher.rs:2090-2093`), and a hook that named a message on every tick with nothing to publish would make the guard read "upstream in, nothing out" (`guard.rs:225-250`) and end a healthy process on a quiet market. |
| `drained` | Dropped. `publisher.tick()` flushes in the same body. |

It may not list. No `ListingSink` is passed, so that is a signature fact. It may not block, sleep or do I/O, as every method may not. It is held to the allocation rule Part 5 states for `on_payload`. It should cost in proportion to the units that are due, because it runs 100 times a second. Errors: none returned. An adapter that finds its book wrong says `desynchronised`.

The trait note (`adapter.rs:19-29`) changes to say that `on_payload` and `on_tick` are both pure functions: of the payload and state, and of `now_ns` and state.

#### The threaded model

- `on_tick` is an `Adapter` method, so a `ThreadedAdapter` implements it there. It runs on the publisher loop, between batches, under the lock that already serialises the adapter. It never runs inside a batch: every event taken off the queue before the tick has been passed to `on_decoded`.
- A `Decoder` is never ticked. A threaded adapter holds a unit of work in its loop half, fed by `on_decoded`, and closes it in `on_tick`. A decoder that held rows across payloads waiting on time would wait for ever. The `Decoder` docs say so.
- Ordering against connection callbacks is as weak as it already is (`dz-adapter-core/src/threaded.rs:172-183`).

#### Forwarders

Three wrappers forward every `Adapter` method by rule (`run.rs:1631-1637`, `threaded.rs:243-244`, `registry.rs:285-287`). Each forwards `on_tick`:

- `ThreadedAsInline` (`registry.rs:301-349`). This is the forward that matters: it is what the threaded loop's `Ticker` reaches.
- `SharedAdapter`, the inline driver's delegate (`run.rs:1699-1764`). The runtime ticks the shared box, not the delegate, so this is written out for the rule and is never called.
- `ConnectionAdapter`, the threaded connection's delegate (`threaded.rs:259-317`). Same: written out, never called. Its doc says the runtime never ticks a connection.

#### Replay

The guarantee is: **one recording gives one output.** An offline run derives every `now_ns` from the recorded receive stamps, so a run is a function of its archive. It does not promise byte equality with the live run, for the reason the clock section gives: live, a tick can run between a payload's kernel stamp and its read.

The interface every offline driver implements is a pure helper in `dz-adapter-core/src/tick.rs`:

```rust
/// How long an offline run goes on ticking after the last recorded payload.
pub const RECORDED_TICK_TAIL: Duration = Duration::from_secs(1);

/// The ticks an offline run hands an adapter, derived from recorded receive
/// stamps at `TICK_INTERVAL`.
pub struct RecordedTicks { /* interval_ns, next_ns: Option<u64>, latest_ns: u64 */ }

impl RecordedTicks {
    pub const fn new(interval: Duration) -> Self;
    /// Every tick due at or before `recv_ts_ns` not yet handed out, in order.
    pub fn up_to(&mut self, recv_ts_ns: u64) -> impl Iterator<Item = u64> + '_;
    /// The ticks after the last payload, through the latest stamp plus `tail`.
    pub fn tail(&mut self, tail: Duration) -> impl Iterator<Item = u64> + '_;
}
```

The rules, which a replay owner (Part 4) implements by calling this type:

1. The schedule starts at the first stamp `t0`. Ticks fall at `t0 + k * TICK_INTERVAL` for `k >= 1`. The first call to `up_to` yields nothing.
2. Before handing over a payload stamped `r`, the run calls `on_tick` for every tick at or before `r`, in order. A tick at exactly `r` comes before the payload.
3. Ticks never go backwards. A payload whose stamp is below the last tick (stamps of different kinds across connections, or a stepped clock) gets no ticks before it.
4. After the last payload the run calls `on_tick` for every tick through the latest stamp plus `RECORDED_TICK_TAIL`, so a unit held at the end of the recording is released. One second is twice the 500 ms grace of the venue that motivated the hook. A caller whose adapter holds longer passes a longer tail.
5. A gap in the recording is ticked through in full: an hour is 360,000 calls, a few milliseconds of work. No tick is skipped, because nothing above the adapter can know which ticks change its state.

The recorder's re-lowering (`relower.rs:216-268`) adopts this in #254. Rules 2 and 4 are the whole change to its loop. Events a tick produces take the provenance of the last payload handed over, with `event_index` continuing after that payload's own events. Provenance is never compared (`relower.rs:45-48`), so this only has to lead an operator back to bytes.

Adapters whose output must match between live and offline runs should close a unit on payload stamps as well as on ticks: check deadlines at the top of `on_payload` against `payload.recv_ts_ns`. Then a busy market closes units from stamps alone, the same way in both runs unless a backward step was clamped, and the tick only matters when nothing arrives. `BRINGING-UP-A-FEED.md` says this beside the offline proof.

Until #256 lands, an `[adapter.replay]` run ticks the hook from the host clock, as a live run does, because `ReplayInput` stamps nothing (`replay.rs:248-254`) and the live tick runs. Its output already varies run to run for that reason. The deterministic offline path for a time-driven adapter is the re-lowering.

The recorder's venue derivation (`dz-recorder-venue/src/derive.rs:182-224`) also drives `on_payload` offline. It is out of scope here: its rows are keyed per message (`derive.rs:202-216`), and a row released by a tick belongs to no message. A follow-up issue states that a time-driven adapter's derived rows miss what its ticks release.

### Decision 2: a turn budget in the driver, and a loop that checks the tick between turns

**Chosen: each driver ends a turn after `TURN_BUDGET` of steady time or `TURN_PAYLOADS` payloads, whichever comes first, and yields. The inline loop reads the clock to decide whether the tick is due, and checks it before every driver's turn.**

In `dz-ingress-core/src/driver.rs`:

```rust
/// The longest one driver handles payloads that were ready without waiting
/// before it lets the rest of its task run.
pub const TURN_BUDGET: Duration = Duration::from_millis(1);

/// The most payloads one driver handles in a turn, whatever the clock says.
pub const TURN_PAYLOADS: usize = 256;
```

`pump` keeps `turn_started_ns` and `turn_payloads`. **A first-poll `Pending` is handed to the task.** Today the driver calls `drained()` and then `recv.await`, which polls the same future again inside the same task poll (`driver.rs:578-588`). A transport that yields by waking itself and returning `Pending` once, as the file tail does (Part 2), is polled again at once and returns `Ready`, so the task never yields and the tick is never checked. So after `drained()` the driver returns `Pending` to its task once, without polling `recv` again (the first poll registered the waker), and then awaits `recv`. Both counters reset after that real yield. At the bottom of the loop, after the `UPSTREAM_POLL` block (`driver.rs:635-685`), when the borrow of the received payload has ended, if `steady_ns - turn_started_ns >= TURN_BUDGET` or `turn_payloads >= TURN_PAYLOADS`, the driver awaits a private `YieldOnce` future and resets both. `YieldOnce` wakes its own waker and returns `Pending` once, then `Ready`. It names no runtime, which this crate must not (`dz-ingress-core/src/clock.rs:217-219`). The time check reads `steady_ns`, which the driver already reads after every payload (`driver.rs:620`, `:639`), so it adds no clock read. The yield does not call `drained`: the input is not empty.

Why these numbers:

- **1 ms** is a tenth of `TICK`. The tick's start moves by at most a tenth of its period, which bounds the snapshot rate lost to a backlog at about 10%: one snapshot per tick is the process's whole snapshot rate (`run.rs:81-88`, `rotation.rs:156`). It is also `MAX_LIVE_HOLD` (`publisher.rs:114`), so a packed datagram's hold and the tick's lateness are the same order. One yield costs a task wake and one pass of the loop, a few microseconds, under 1% of a turn.
- **256 payloads** binds only when payloads are cheap: at about 1 µs each, 256 take a quarter of the time budget. Its job is a turn that ends where the clock does not move between payloads, which is every test clock in the workspace (`dz-ingress-core/tests/driver.rs:86-127`, `ManualClock` at `clock.rs:120-126`).

Rejected:

- **A payload count alone.** The cost of one payload is the adapter's. A file-tail line can carry a block of thousands of rows, so a count bounds nothing in time.
- **`tokio::task::yield_now`.** `dz-ingress-core` names no runtime in its default build (`clock.rs:217-219`). A hand-rolled yield behaves the same under any executor.
- **Biased select order alone.** `biased;` decides which branch is polled first when the task is polled. It does nothing while one branch never returns, which is the failure. Nor is it enough in the threaded loop, though `recv_many` returns after one batch: its tick branch is a tokio `Sleep` (`threaded.rs:786`, `clock.rs:97-99`), which reads as ready only after the runtime's time driver has run, and the driver runs only when the task yields to the runtime. While `recv_many` keeps returning batches, that waits on tokio's cooperative budget of 128 operations, so a backlog holds the tick for about 128 batches, some 4,096 `on_decoded` calls. So the threaded loop reads the clock too (below).
- **Relying on tokio's cooperative budget.** It applies only to tokio's own resources. A file read with `std::fs`, or any transport that is not a tokio type, never spends it.

**The inline loop.** `tick_loop` and the unbiased `select!` branch for the drivers go. A new public module `dz-publisher-runtime/src/inline.rs`, mirroring `threaded.rs`, holds:

```rust
pub async fn publish<S: StateStore, K: Clock + Clone>(
    publisher: &RefCell<Publisher<S, K>>,
    adapter: &Arc<Mutex<Box<dyn Adapter>>>,
    inputs: Vec<(Box<dyn Input>, bool, Policy)>,
    clock: &K,
    observer: &dyn IngressObserver,
) -> Exit
```

It builds the drivers and `SharedSink`s as `run.rs:694-756` does today and polls them from one `poll_fn` that does, on each poll:

1. For each run in order: if the tick is due by the clock (`steady_ns >= due_ns`), run the tick body and set `due_ns = steady_ns + TICK` read after the body. Then poll that run once. A finished run is handled as today: a fatal one ends the loop with `Exit::ConsistencyGuard(UpstreamUnusable)`, a non-fatal one is reported and dropped (`run.rs:758-787`).
2. After the pass, if the tick is due, run it.
3. Hold a `clock.sleep(until due_ns)` future and poll it, so a quiet process wakes for the tick. If it is already ready, wake the task and return `Pending` rather than loop inside one poll. That keeps a clock whose sleep never waits (`ManualClock`) from spinning inside one poll.

`poll_first_fatal_run_to_give_up` is split into a per-run step, `poll_run(runs, index, cx, report) -> RunStep { Pending, Dropped, GaveUp(name, error) }`. The existing function becomes a loop over it, so the threaded model's `Connections::first_fatal_to_give_up` (`threaded.rs:456-463`) keeps its behavior. `compose_and_run` then races `inline::publish` against `signalled()` in a two-branch `select!`.

Why read the clock and not the timer: the due check is then a value a test states with an injected clock, the rule this crate keeps for every duration (`clock.rs:23-30`). A tokio `Sleep` fires only when the runtime's time driver runs, and nothing in this repository states when that is relative to a self-woken task.

**The threaded loop** takes the same rule. Before each `Drain::apply`, `publish` reads `steady_ns` and runs the tick body first if `steady_ns >= due_ns`. The `Sleep` stays, only to wake a loop with nothing on the queue. A `Stepped` test clock compares time on every poll and would hide the timer's delay, so a test drives this loop on a real tokio clock.

Why check before every run, not once per pass: with N always-ready inputs, a once-per-pass check waits N turns. Checking before each turn bounds the wait at one turn whatever N is.

Why `due = end of body + TICK`: it is the threaded loop's rule (`threaded.rs:795-799`), which exists so a tick body as long as `TICK` cannot leave the next tick due at once and starve the inputs. Both models now schedule the tick the same way. Scheduling the manifest from its own due time is #185 and unchanged here.

**The bound** (stated in `rust/publisher/README.md`, `inline.rs`'s module note and `TURN_BUDGET`'s doc):

- **Inline.** The tick body starts within `TURN_BUDGET` (1 ms) plus one receive and its `on_payload` call of the moment it is due, however many inputs are ready. Neither is cut short, so the bound is only as tight as the longest of them. Between two turns of its own, an always-ready input waits for at most one turn of each other input, and one tick body for each tick that falls due meanwhile: one while a pass over every input's turn takes less than `TICK`. So one input's backlog delays another input's next payload by at most one turn.
- **Threaded.** The tick body starts within one `Drain::apply` of `BATCH` (32) `on_decoded` calls of the moment it is due, because the loop reads the clock before each batch. Before #255 it waited on its timer alone, and under a backlog the bound was about 128 batches. Connection tasks yield per turn too, so connections sharing a worker thread take turns. The queue is shared and first in, first out: one connection's backlog can put up to `QUEUE_DEPTH` events ahead of another connection's. That is unchanged and out of scope. A venue that starts a file tail far behind under the threaded model will see the queue wait grow for every connection while it drains.
- **Heartbeats under a backlog.** Two heartbeats on a channel with nothing else to send are at most `heartbeat_interval + TICK + one tick body + TURN_BUDGET + one receive + one on_payload` apart.

#### The metric

`dz_publisher_tick_lateness_seconds{venue, source_id}`, a histogram, a **proposed** family like `dz_publisher_ingress_queue_wait_seconds` (`dz-publisher-metrics/src/lib.rs:27-56`). One observation per tick body in both models: seconds from the moment the tick was due to the moment its body started. Recorded through `ProcessMetrics::observe_tick_lateness(seconds: f64)`, called from `Ticker::tick` with the `Tick`'s `late`. The threaded `publish` computes it the same way, from the due time it starts the sleep for.

Buckets, `TICK_LATENESS_BUCKETS`: `0.0001, 0.00025, 0.0005, 0.001, 0.002, 0.005, 0.010, 0.025, 0.050, 0.100, 0.250, 1.0, 5.0`. `le="0.002"` is the first bound above the inline bound for an adapter whose payloads are cheap, so the fraction of observations above it is the starvation signal. Above `0.010` a whole tick was lost. The suggested rule in the metrics README: `histogram_quantile(0.99, rate(dz_publisher_tick_lateness_seconds_bucket[5m])) > 0.005`.

HELP text: "Seconds from the moment the publisher's tick was due to the moment its body started, observed once per tick. A proposed addition to the normative set, not yet in the governing playbook: the tick sends heartbeats, manifests, definitions and snapshots, and an input that stays ready can delay it. Under the inline model it stays within about a millisecond; a tail beyond that is an input or a tick body holding the loop."

Rejected: a per-connection counter of turns that ended on budget. It would name the backlogged input, but it is a second new family for a question the operator answers from the transport's own lag (Part 2's concern for a file tail) and from `dz_publisher_ingress_messages_total{connection}`.

### Decision 3: every driver policy key may be stated per `[[source]]` block

**Chosen: `connect_timeout`, `reconnect_backoff_initial`, `reconnect_backoff_max`, `rate_limit_per_second` and `idle_timeout` may each be stated in a `[[source]]` block, and override the `[ingress]` value for that connection.** `kind` is already per block. `decode_threads` stays in `[ingress]` only: it sizes one worker pool for the process (`threaded.rs:833-841`).

All five are already consumed per driver (`driver.rs:370-378`); only the value is shared. One uniform rule ("a key in a block overrides the same key in `[ingress]`") is easier to state and to read than a list of the keys that happen to be overridable. Rejected: overriding `idle_timeout` alone, which #183 needs. A file-tail input reopens a missing directory, a poll input connects instantly, and a session to a far venue negotiates TLS: their connect timeouts and backoff differ for the same reason their idle timeouts do. Rejected too: #183's other option, letting a poll's liveness reset the guard. `Received::Liveness` deliberately resets nothing, because a websocket whose subscription was dropped still answers pings (`input.rs:27-36`, `driver.rs:622-624`).

Document syntax, keys and units exactly as in `[ingress]`:

```toml
[ingress]
idle_timeout = "60s"          # every block's, unless the block states its own

[[source]]
name = "ws"
ingress = "websocket"
role = "primary"

[[source]]
name = "catalogue"
ingress = "poll"
role = "comparison"
idle_timeout = "15m"          # this connection's own: it polls every 5 minutes
connect_timeout = "10s"

[source.upstream]
endpoint = "https://198.51.100.20/catalogue"
poll_interval = "5m"
```

Rules:

- **Absent inherits.** A block that states none of the five runs `[ingress]`'s policy, exactly as today.
- **The merged policy is validated, per block,** by the checks `IngressConfig::policy` runs (`config.rs:190-213`): a zero duration, a rate too fine, a backoff pair the wrong way round. A pair made wrong by one side's override (a block's `reconnect_backoff_initial = "40s"` under `[ingress]`'s default `30s` maximum) is refused. The error is `StartupError::ConnectionPolicy { name, #[source] cause: ConfigError }`, and its message names the block, then the key and value as `ConfigError` already does.
- **A block cannot turn off a guard `[ingress]` sets.** TOML has no null, and a new `"off"` token would be a second spelling of absent. A block that needs none states a long value, or the document moves `idle_timeout` from `[ingress]` into the blocks that want it.
- **The lockstep line is printed per block** whose own pair is equal (`run.rs:629-640`, `BackoffPolicy::lockstep_line`), prefixed with the block's name.
- **A replay run** uses the primary block's policy for its one input.

Types:

- `dz-ingress-core`: `pub struct PolicyOverrides { pub connect_timeout: Option<Duration>, pub reconnect_backoff_initial: Option<Duration>, pub reconnect_backoff_max: Option<Duration>, pub rate_limit_per_second: Option<u32>, pub idle_timeout: Option<Duration> }`, `Default`, no serde. `IngressConfig::policy_with(&self, overrides: &PolicyOverrides) -> Result<Policy, ConfigError>` merges and validates. `policy()` becomes `policy_with(&PolicyOverrides::default())`.
- `dz-publisher-runtime`: `SourceSection` gains the five keys as `Option`s, deserialized with the crate's own `duration::de_optional_duration` (`duration.rs:74`). serde's `flatten` cannot be used because `SourceSection` is `deny_unknown_fields` (`config.rs:218-219`). `Config` gains `pub connection_policies: Vec<(ConnectionId, Policy)>`, one per enabled block in block order, and `Config::policy_for(&self, connection: ConnectionId) -> Policy`, which falls back to `Config::ingress` for an implicit single input. `run.rs` and `threaded::run` pass `policy_for(input.connection())` to each driver.

### Docs to update

- `dz-adapter-core/src/adapter.rs`: the trait note, and `on_tick`'s own docs (when, clock, what the sink accepts, threaded model, offline runs).
- `dz-adapter-core/src/sink.rs:135-165`: `payload_scope` says an adapter may state a scope from `on_decoded` and `on_tick` to attribute an event it held, and the runtime closes it.
- `dz-adapter-core/src/threaded.rs`: `Decoder`'s doc says a decoder is never ticked.
- `run.rs` module note (`run.rs:11-36`): drivers and the tick share one task, and the loop checks the tick by the clock between turns. `publisher.rs:99-114` (`MAX_LIVE_HOLD`): the tick now runs while an input stays ready, within `TURN_BUDGET`.
- `rust/publisher/README.md`: the bound, in both models.
- `rust/publisher/dz-publisher-metrics/README.md` and `src/lib.rs:27-56`: the new proposal, and the count of proposed families.
- `BRINGING-UP-A-FEED.md`: in "1. Implement the adapter", a paragraph on `on_tick` and on closing on payload stamps too. In "4. Prove it offline", that the re-lowering ticks from stamps and an `[adapter.replay]` run does not yet. In "Several sources for one feed", the five per-block keys, and the polled-source paragraph (`BRINGING-UP-A-FEED.md:717-728`) rewritten: keep `poll_interval` under the `idle_timeout` in force for that block, which the block may now state.

### Breaks

The workspace is pre-1.0 at 0.10.0. Everything below fits a minor release.

For implementors:

- **`Adapter`: no compile break.** `on_tick` is defaulted. One behavior trap: a wrapper outside this workspace that forwards `Adapter` methods and does not forward `on_tick` silently stops the venue's ticks. The workspace's three wrappers forward it.
- **`ThreadedAdapter`, `Decoder`, `DecodedSink`: none.**
- **`EventSink`: none.** No method added. The doc of `payload_scope` widens who may call it.
- **`ListingSink`, `SnapshotSink`, `UpstreamSink`: none.**
- **`Input`: none.** Part 2's transport needs no new method to get the fairness bound.
- **`dz_ingress_core::Driver`: behavior.** `Driver::run`'s future now returns `Pending`, having woken itself, after each turn of ready payloads. An executor that treats any `Pending` as a failure must re-poll after a self-wake. Two in-workspace test helpers do this today and change (`dz-ingress-core/tests/driver.rs:62-74`, `dz-ingress-poll/tests/polling.rs:98-108`).
- **`dz_ingress_core::IngressConfig`: additive.** `policy_with` and `PolicyOverrides` are new. `policy` keeps its signature.
- **`dz_publisher_runtime::threaded::spawn`: signature.** `inputs: Vec<(Box<dyn Input>, bool)>` and `policy: Policy` become `inputs: Vec<(Box<dyn Input>, bool, Policy)>`. Callers: `threaded::run` and `tests/threaded.rs`.
- **`dz_publisher_runtime::Config` and `SourceSection`: new public fields.** Code that builds either with a struct literal stops compiling. Neither is built that way outside `config.rs`.
- **`dz_publisher_runtime::run::Ticker`: becomes `pub`**, as `threaded::Drain` is, so tests drive one tick body against a harness publisher. `Ticker::tick` takes one `Tick`, a public struct of public fields: `now_ns: Option<u64>`, `late: Duration`, `listings: Listings` and `snapshots: Snapshots`.
- **`TICK`: none.** Same value, now defined from `dz_adapter_core::TICK_INTERVAL`.

For document authors:

- **None.** A document valid on `main` keeps its meaning: every block inherits `[ingress]`'s policy. The five keys in a `[[source]]` block are new, and were refused before by `deny_unknown_fields`, so no existing document states them.

For operators:

- One new proposed family, `dz_publisher_tick_lateness_seconds`. No existing series changes.
- Under a backlog, heartbeats, manifests and snapshots now keep flowing, and the backlog drains slower than before by what the tick bodies that now run between its turns cost.

## Part 4. Replay of several named connections

Issue #249 item 7, built by #256. Every citation is at `7b99f45`.

### Background

**What a replay is today.** `[adapter.replay]` has two keys, `enabled` and `path` (`venue/dz-venue-composition/src/config.rs:271-279`). When it is on, `compose_and_run` replaces every enabled `[[source]]` block with one `ReplayInput`, named after the primary (`publisher/dz-publisher-runtime/src/run.rs:463-495`, `primary_connection` at `run.rs:872-891`). `ReplayInput::open` reads every regular file directly under the directory, in name order (`replay.rs:105-145`). Each file is one payload. Nothing in the directory names a connection or a receive stamp: `recv` returns `ts_ns: None` (`replay.rs:248-254`), so the driver stamps the payload with the wall clock (`ingress/dz-ingress-core/src/driver.rs:591-599`). The module says so itself: it "is not the archive format the offline re-lowering will read. That format has to guarantee receive order and carry the connection each payload arrived on" (`replay.rs:46-52`).

The consequences, each stated in `BRINGING-UP-A-FEED.md:332-357`: every payload reaches the adapter on the primary's `ConnectionId`; only the primary sees `on_connected` and `on_disconnected`; and the `connection` label is pre-created from the substituted list (`run.rs:508-522`), so a replay run carries one `connection` value. An adapter whose output depends on how several connections interleave cannot be replayed at all.

**What a live run does today, in order.** This is what a replay has to match.

1. `compose_and_run` builds the adapter (`run.rs:455`) and the publisher (`run.rs:601-608`), then polls listings **once, before any driver exists** (`run.rs:663-678`). The comment there says why: without it the first payloads of every restart reach an adapter holding no handles.
2. On the inline model, every driver and `tick_loop` start together in one `select!` (`run.rs:789-797`). The drivers are polled in vector order on each pass (`poll_first_fatal_run_to_give_up`, `run.rs:1837-1863`).
3. Each driver connects (`driver.rs:443`), calls `on_connected` (`driver.rs:469`), flushes what the adapter wrote (`driver.rs:480`), sets `connection_state` to 1 (`driver.rs:517`), and only then receives (`driver.rs:519`, `driver.rs:579-589`). So for every connection `c`: startup poll, then `on_connected(c)`, then `c`'s first payload.
4. Across connections there is no stated order. Connects complete when the network answers. Payloads interleave in the order the drivers are woken. A driver whose `recv` is always ready does not yield between payloads (`driver.rs:579-589`).
5. `tick_loop` sleeps `TICK` (10 ms, `run.rs:89`) and then ticks (`run.rs:1387-1399`). Each tick polls listings first (`run.rs:1447-1451`), then serves owed and periodic snapshots (`run.rs:1502-1517`), then runs `Publisher::tick` (`run.rs:1534`). These polls fall on a wall-clock grid that has no relation to payload arrival.
6. A connection that ends calls `on_disconnected` (`driver.rs:696-698`), waits the backoff (`driver.rs:433-437`), and reconnects, which calls `on_connected` again.
7. The driver asks `poll_upstream` at most every `UPSTREAM_POLL` (5 s, `driver.rs:98`), measured on the clock's `steady_ns`, after a payload (`driver.rs:635-685`).

**What today's replay does instead.** The startup poll still runs. `ReplayInput::connect` then sleeps `SETTLE` (1.5 s, `replay.rs:70`, `replay.rs:175-203`), during which about 150 ticks poll listings. Then `on_connected(primary)`, then every payload in one burst, because `recv` is always ready (`replay.rs:222-256`) and the driver does not yield. No tick runs during the burst. That is issue #152: an adapter whose catalogue is itself a payload admits nothing until the recording is spent. When the payloads run out, `recv` returns `Ended`, the driver reconnects, and the second `connect` is refused fatally (`replay.rs:196-201`), which exits through the consistency guard with a failing code (`BRINGING-UP-A-FEED.md:372-382`).

**Two offline drivers already read several connections**, each with its own rule. The relower reads `PayloadArchive`, whose `ArchivedPayload` carries bytes, receive stamp and connection (`recorder/dz-recorder-relower/src/archive.rs:30-42`), in the order the archive yields (`archive.rs:56-80`). It polls listings once before the first payload and after every payload (`relower.rs:229-231`, `relower.rs:258-262`) and calls neither `on_connected` nor `on_disconnected`. The venue derivation reads the upstream object format and polls listings before every message (`dz-recorder-venue/src/derive.rs:51-66`, `derive.rs:194-197`). It resolves each recorded connection name against the caller's declared `ConnectionId`s and refuses an undeclared one (`derive.rs:202-207`, `object.rs:39-69`).

**A multi-connection format already exists.** `dz-recorder-archive/UPSTREAM-OBJECT-FORMAT.md` states the upstream object format (`.dzus`). The header declares each connection once, by name, with its receive-stamp kind (`UPSTREAM-OBJECT-FORMAT.md:85-97`). Each record carries a connection index, a receive stamp in nanoseconds since the Unix epoch, a length and the bytes, "in the order the transport yielded them" (`UPSTREAM-OBJECT-FORMAT.md:141-155`). The reader refuses any version but 1 (`dz-recorder-archive/src/upstream.rs:79`, `upstream.rs:523-528`). The format has no record for a connection opening or closing.

**The threaded model cannot be reproduced by any recording.** Each connection decodes on a worker thread and pushes onto one queue (`dz-publisher-runtime/src/threaded.rs:1-46`); the order of events across connections is the order threads reached the queue. The boundary already provides a serial path: a threaded adapter is also an inline one, and `Inline` runs the decode and `on_decoded` in place "so the recorder's re-lowering, a test and a single-connection deployment drive the same code serially and replay stays a diff" (`adapter/dz-adapter-core/src/threaded.rs:51-57`). A threaded venue's `Venue::adapter` is that inline form (`venue/dz-venue-composition/src/registry.rs:283-288`).

### Decisions

**D1. The input with several connections is one upstream object, the format the recorder already writes.** `[adapter.replay] path` keeps its key and gains a second meaning. A directory is today's replay, unchanged. A regular file is an upstream object. No new key.

The object already carries everything a payload needs: a connection name per record (through the header table), a receive stamp per record, and the bytes. It is what `dz-recorder-venue` derives from and what a recorder writes, so the evidence an operator holds is the input a replay reads. Rejected: per-connection directories with the stamp in each file name. That is a third encoding of `Payload`'s fields beside the object and `ArchivedPayload`, and `UPSTREAM-OBJECT-FORMAT.md:25-28` names exactly that duplication as the thing to avoid. Rejected: a list of objects, one per connection. A recorder writes all of one publisher's connections into one segment, and a window spanning two segments is cut into one object with the writer; the order rule in D3 is one object's record order.

**D2. The format gains connection records, as version 2.** A replay must reproduce a connection that closes and reopens mid-window, and version 1 cannot state one. Version 2 adds a one-byte record kind. Writers write version 2; readers read 1 and 2. A version 1 object replays as "every connection up for the whole window". Rejected: inferring a disconnect from a silent gap. A quiet connection and a closed one are different adapter calls, and a guess here is a guess in the evidence. Rejected: a sidecar file of connection events. Two files that must agree about one window will someday disagree.

**D3. Order: record order.** Steps follow the object's records in the order they were written. The format fixes that order at the writer: records are "in the order the transport yielded them", and an object "replayed out of order re-derives a different book" (`UPSTREAM-OBJECT-FORMAT.md:141-155`). `dz-recorder-venue` derives in record order (`derive.rs:194-197`), so one object reaches an adapter in one order whichever tool reads it. Rejected: a merge of per-connection sequences by receive stamp. Stamps of different kinds disagree. A connection with kernel stamps read late beside one stamped by the application yields `a1`@105, `b1`@110, `a2`@100; a merge gives `a1`, `a2`, `b1`, an order neither the live run nor the derivation saw. Rejected too: a stable global sort by stamp, which also reorders records within one connection whose stamps go backwards. A tool that writes one object from several captures merges at write time, and the order it writes is then the object's.

**D4. A replay drives connections, listings and ticks from one cursor, in one task.** The object replay builds one input per recorded connection. All of them, and the tick loop, take their turn from one shared cursor over the steps D3 and D5 produce. A step is released only to its owner, so the adapter sees the same sequence of calls on every run. This is what makes the order a property of the recording rather than of the scheduler.

**D5. Ticks run on recorded time, and so do listings.** Between payloads, the cursor emits a tick at every `TICK` boundary of recorded time. The runtime's tick body runs at each one: snapshots, `Publisher::tick`, and `Adapter::on_tick` with the step's time. Listings follow the live cadence on recorded time: a recorded tick polls them when at least `LISTING_POLL` (1 s, `publisher.rs:97`) of recorded time has passed since the last poll, counted from the startup poll, which stands at `t0`, the first payload's stamp (the recorded clock's reading before the first step). The publisher's own gate cannot decide this. It reads the publisher's monotonic clock (`publisher.rs:975-982`), and a replay runs as fast as the host lets it, so the number of polls, and which payloads find their instrument admitted, would depend on the host. So the tick says how to poll (`Listings`, in the overview). This fixes #152 the way a live run would behave, not better: a catalogue payload is admitted at the first listings poll after it, and market data in between is dropped as it would be live. Rejected: polling listings after every payload, as the relower does. A live publisher does not do that, so a replay that did would admit instruments sooner than the run it is proving. Rejected: giving the whole publisher the recorded clock. It would move every cadence the publisher reads from that clock, not only the one this needs.

**D6. An object replay always uses the inline model.** A threaded venue is driven through `Venue::adapter`, the inline form. Rejected: replaying on worker threads. The order across threads is the order they reach a queue, which no recording can fix. Rejected: refusing a threaded venue. The venue that motivates this design is the likely threaded one, and the boundary promises the inline path is the same code.

**D7. The directory replay is not touched.** Same substitution, same name order, same `ts_ns: None`, same model choice, same exit. A test pins its output before anything else lands.

### The upstream object format, version 2

The layout code moves out of `dz-recorder-archive` into a new crate, `rust/recorder/dz-recorder-upstream`, so the publisher runtime can read an object without linking `zstd` (a C build) and `pcap-file`. It depends on `dz-recorder-core` (for `RecvTsKind`, `RecvTsKindLabel`, `SinkError`), `dz-adapter-core` (for `DisconnectReason`, which depends only on `thiserror`), `serde` and `thiserror`. It holds the constants, `UpstreamConnection`, `UpstreamFormatError`, `UpstreamMessage`, the new `UpstreamRecord`, `UpstreamSegmentWriter` and `UpstreamObjectReader`. `dz-recorder-archive::upstream` re-exports all of them, so every existing path compiles unchanged. `publish`, `UpstreamManifest`, `PublishedUpstreamObject` and `upstream_object_extension` stay in `dz-recorder-archive`, because they use its compression and object keys. `UPSTREAM-OBJECT-FORMAT.md` and the layout half of `tests/upstream_format.rs` move with the code.

The header is unchanged except that the version field reads `2`. A version 2 record is:

| Width | Field |
|---|---|
| 1 | Record kind (`u8`): `0` message, `1` connected, `2` disconnected |
| 2 | Connection index (`u16`) into the header's table |
| 8 | Receive stamp, nanoseconds since the Unix epoch (`u64`) |
| then, for kind `0` | 4: message length (`u32`), at most 1,073,741,824 (1 GiB); *n*: the message, verbatim |
| then, for kind `1` | nothing |
| then, for kind `2` | 1: reason (`u8`), the position in `DisconnectReason::ALL`: `0` timeout, `1` remote_close, `2` rate_limit, `3` auth_expired |

A version 1 record is read as kind `0` with no kind byte, and keeps its 8,388,608-byte bound. Version 2 raises the bound to 1 GiB, the most `max_line_bytes` accepts (Part 2), because a recording must hold any payload a live run can receive. The writer refuses a longer message. The reader refuses a longer length for the object's version, and grows its buffer as the body arrives, so a damaged length cannot make it allocate 1 GiB. A connection record's stamp is the driver's wall clock when it saw the connect complete or the connection end, which is the clock `Payload::recv_ts_ns` falls back to (`driver.rs:597`).

API, in `dz-recorder-upstream`:

```rust
pub const UPSTREAM_FORMAT_VERSION: u16 = 2;
pub const OLDEST_UPSTREAM_FORMAT_VERSION: u16 = 1;

pub enum UpstreamRecord<'a> {
    Message(UpstreamMessage<'a>),
    Connected { connection: &'a str, recv_ts_ns: u64 },
    Disconnected { connection: &'a str, recv_ts_ns: u64, reason: DisconnectReason },
}

impl<W: Write> UpstreamSegmentWriter<W> {
    pub fn write_connected(&mut self, index: u16, recv_ts_ns: u64) -> Result<(), SinkError>;
    pub fn write_disconnected(&mut self, index: u16, recv_ts_ns: u64, reason: DisconnectReason)
        -> Result<(), SinkError>;
}

impl<R: Read> UpstreamObjectReader<R> {
    /// Every record, connection records included, in object order.
    pub fn next_record(&mut self) -> Result<Option<UpstreamRecord<'_>>, UpstreamFormatError>;
    /// Messages only. Skips connection records, so a derivation that never
    /// calls `on_connected` reads a version 2 object as it read version 1.
    pub fn next_message(&mut self) -> Result<Option<UpstreamMessage<'_>>, UpstreamFormatError>;
}
```

`write_message`, `message_count`, `start_ns` and `end_ns` keep their meaning and count messages only. `UpstreamFormatError` gains `UnknownRecordKind { object_key, messages_read, kind }` and `UnknownDisconnectReason { object_key, messages_read, byte }`. `UnsupportedVersion { known }` now carries the newest version this reader knows, and its message reads "this reader knows versions 1 to {known}". A truncation inside a connection record is `Truncated { what: "a connection record", .. }`.

### `[adapter.replay]` with a recording

```toml
[adapter.replay]
enabled = true
path = "fixtures/two-connections.dzus"   # a regular file: an upstream object
# path = "fixtures/payloads"             # a directory: today's replay, unchanged
```

What `path` names decides the replay:

- **A directory:** `ReplayInput`, exactly as today (D7).
- **A regular file:** read whole at startup into a `Recording`. A file whose first four bytes are the zstd magic number is refused as compressed, and the error says to decompress it with `zstd -d` first. The runtime does not link `zstd`, for the reason the crate move gives.
- **Anything else** (missing, a socket, unreadable): the `std::io::Error` from opening it, as `ReplayRecording`.

The `ReplayConfig` doc comment changes from "a fixture directory" to "a fixture directory or an upstream object". `ReplayConfig`'s fields are unchanged, so `AdapterContext::replay` (`context.rs:182-187`) is unchanged for venues.

**Connection names.** The declared set is the enabled `[[source]]` blocks' names, or, for a document with none, the one transport the venue built. `check_sources` (`run.rs:832-870`) has already held that set equal to the venue's built inputs, so these are the `ConnectionId`s a live run uses. Each name in the object's header is resolved to the declared `ConnectionId` with the same string, as `VenueObjectId::connection` does (`dz-recorder-venue/src/object.rs:52-69`). The two sets must be equal. A header name the document does not declare, or a declared name the header lacks, is `ReplayError::ConnectionsDisagree`, naming both sides sorted, the same shape as `StartupError::SourcesDisagree`. A connection the header declares that has no records is accepted: it is up for the whole window and delivers nothing.

**Validation at open**, each a `ReplayError` naming the 0-based record position:

- A connection starts the window up, unless its first record is `connected`; then it starts down until that record.
- `connected` on a connection that is up: `ConnectedTwice`.
- A message or `disconnected` on a connection that is down: `RecordWhileDisconnected`.
- No message at all: `NoPayload`, as an empty directory is refused today (`replay.rs:132-137`).
- Any `UpstreamFormatError`: `Format`.

### The steps, in order

`Recording` turns the object into a sequence of steps. This is the single statement of replay order, and it is a pure function of the object and the declared names.

```rust
pub enum Step {
    Connected { connection: ConnectionId, at_ns: u64 },
    Payload { connection: ConnectionId, at_ns: u64, payload: usize },
    Disconnected { connection: ConnectionId, at_ns: u64, reason: DisconnectReason },
    Tick { at_ns: u64 },
}
```

Let `t0` be the first payload's stamp and `t_last` the largest stamp in the object. `t0` is defined once, here: it is where `RecordedTicks` starts, where the opening connects and the startup listings poll stand, and what `RecordedClock` reads before the first step. The first payload and not the first record, which may be a connection record: the re-lowering reads payloads only and starts its grid at the first one, and the two offline runs of one object must tick on one grid.

1. **Opening connects.** For every connection that starts the window up, a `Connected` at `t0`, in the document's `[[source]]` order (for a document with none, the one connection). These come before every recorded step.
2. **Recorded steps (D3).** Every record, in object order.
3. **Ticks (D5).** The `Tick` steps come from one `dz_adapter_core::RecordedTicks` (Part 3, "Replay"), fed the recorded steps' stamps in order from the first payload on: before each such step stamped `s`, every tick `up_to(s)` yields. Connection steps before the first payload get no ticks. So ticks fall at `t0 + k * TICK`, a tick at exactly `s` comes before the step stamped `s`, and a stamp that goes backwards emits no tick. After the last recorded step, the ticks of `tail(RECORDED_TICK_TAIL)` follow, so a unit held at the end of the recording is released. Ticks are produced lazily, not stored: an hour of silence is 360,000 ticks. Nothing skips ticks, so the window is bounded instead: an object whose largest stamp less its smallest exceeds `MAX_REPLAY_WINDOW` (24 hours, 8.64 million ticks) is refused at open as `ReplayError::WindowTooLong`. No recorder writes such a window, and one outlier stamp (a clock read before the host synced, near 1970) would otherwise mean about 1.8e11 tick bodies.
4. **Closing ends.** For every connection still up after its last record, a `Disconnected { reason: RemoteClose }` at `t_last`, in document order, after the tail ticks.

`TICK` is `run.rs:89`'s constant, the live cadence. After #254 it is `dz_adapter_core::TICK_INTERVAL`.

### The cursor and the inputs

```rust
impl Recording {
    /// Read and validate an object against the declared connections.
    pub fn open(path: &Path, declared: &[ConnectionId]) -> Result<Self, ReplayError>;
    /// The same from records already in memory, for tests.
    pub fn from_records<'a>(
        header: &[UpstreamConnection],
        records: impl IntoIterator<Item = UpstreamRecord<'a>>,
        declared: &[ConnectionId],
    ) -> Result<Self, ReplayError>;
    /// The steps, ticks included, in replay order.
    pub fn steps(&self) -> Steps<'_>;
    /// One input per declared connection, in declared order, the clock their
    /// drivers use, and the ticks the loop waits on. All share one cursor.
    pub fn into_parts(self) -> (Vec<RecordingInput>, RecordedClock, RecordedTickSource);
}
```

The cursor holds the step iterator with one step of lookahead, a waker per connection and one for the tick loop, the stamp of the step most recently taken, and a settle deadline set on first use to `SETTLE` after that moment. It is behind an `Arc<Mutex<_>>`, because `Input` is `Send` (`ingress/dz-ingress-core/src/input.rs:121`). No lock is held across an await.

A step is **taken** when its owner's call returns it. Taking a step advances the cursor and wakes the owner of the next step. Advancing at take is sound because the object replay runs on the inline model (D6): after `recv` returns inside a driver's poll, the driver calls `on_payload` and loops before that poll returns (`driver.rs:579-621`), and nothing else in the task runs in between.

**`RecordingInput`**, one per connection, implements `Input`:

- `connection()`: the declared `ConnectionId`.
- `stamp_source()`: `Kernel` for a header entry declaring kernel-software stamps, `Read` for application-fallback.
- `connect(_timeout)`: waits for the settle deadline, then for a `Connected` step of its own and takes it. While the connection is marked as passed over (below), its other steps are taken silently on its behalf until that `Connected`. If no `Connected` of its own remains, it waits until every step has been taken and then returns `IngressError::Fatal { detail: "a replay does not reconnect; the recording holds no further connect for `<name>`" }`. Waiting first means every closing `Disconnected` is delivered before any driver gives up and ends the process.
- `recv(_budget)`: waits for a `Payload` or `Disconnected` step of its own and takes it. A payload is `Received::Payload { bytes, ts_ns: Some(at_ns) }`. A disconnect is `IngressError::Ended { reason, detail }`. The budget is ignored, so a replay never reports `Received::Idle` (`input.rs:42`); a timeout is only ever a recorded `disconnected` with reason `timeout`.
- `send(message)`: kept, as `ReplayInput::send` keeps it (`replay.rs:205-220`), and always `Ok`.
- `shutdown()`: nothing.
- One stderr line per payload taken: `` replayed <n>/<total> on `<connection>` at <at_ns> (<len> bytes) ``, and one per connection step.

**A connection the driver drops while the recording holds it up.** The only way an object replay's driver tears a connection down on its own is `on_connected` returning an error (`driver.rs:469-479`); `send` never fails. The driver then calls `connect` again while the cursor's next step for that connection is a payload. The connection is then marked as passed over: its steps up to its next recorded `Connected` are taken silently, counted, and named in one stderr line, and that `Connected` is what the second `connect` returns. If there is no further `Connected`, the connect waits until every step is taken and is refused, as above. A live connection that is down delivers nothing, and this is the same, decided by the adapter's own deterministic answer.

**`RecordedClock`** implements `dz_ingress_core::Clock` for the replay's drivers. `wall_ns` and `steady_ns` both return the largest stamp taken so far (or `t0` before the first), so `steady_ns` never decreases as the trait requires (`ingress/dz-ingress-core/src/clock.rs:54-73`). `sleep` yields once and returns. So a backoff after a recorded disconnect costs no wall time, the backoff seed (`driver.rs:370`) is the same on every run, and `poll_upstream` is asked every `UPSTREAM_POLL` of recorded time, which makes its calls deterministic too.

**`RecordedTickSource`** is what the tick loop waits on in an object replay (see Time):

- Before the settle deadline: a tick every `TICK` of wall time, with no adapter time, `Listings::Skip` and `Snapshots::Skip`. These are today's `SETTLE` window: they publish definitions before market data (`replay.rs:177-190`). How many run depends on the host, so they do publisher work only and never call the adapter. `poll_listings` takes `&mut self` and need not be idempotent, so a varying number of calls could change what the first recorded payload sees.
- From the deadline until every step is taken: it waits for a `Tick { at_ns }` step, takes it, and returns that time as the adapter time. The tick polls listings (`Listings::Now`) when `LISTING_POLL` of recorded time has passed since the last poll (D5), and skips them otherwise. Its periodic snapshot rotation reads the step's time (`Snapshots::At`), so where a snapshot falls between payloads is the recording's, not the host's.
- After every step is taken: a tick every `TICK` of wall time again, with no adapter time, `Listings::Skip` and `Snapshots::Skip`, until the process exits, for the same reason as the settle ticks.

### Time

This section was written before Part 3 chose a tick method, and before the overview settled the seam. Read it with "How the parts fit together": the seam is the `TickSource` that #255 puts on `inline::publish`, and the hook is `Adapter::on_tick`.

The loop needs one seam, crate-private in `run.rs`:

```rust
pub(crate) struct Tick {
    /// When to say this tick happened to the adapter's time hook, or `None` to
    /// run the runtime's tick body without calling the hook.
    pub adapter_time_ns: Option<u64>,
}

pub(crate) trait TickSource {
    /// Wait for the next tick.
    fn next(&mut self) -> Pin<Box<dyn Future<Output = Tick> + '_>>;
}
```

The live implementation, `WallTicks`, sleeps `TICK` on the runtime clock and returns `adapter_time_ns: Some(clock.wall_ns())`. That is today's `tick_loop` exactly. `tick_loop` becomes `tick_loop(publisher, adapter, ticks: &mut dyn TickSource)`.

**If Part 3 adds a defaulted tick method on `Adapter`**, the runtime calls it from the tick body with `tick.adapter_time_ns` when that is `Some`, and not at all when it is `None`. The method must take its time from that argument, and decide whether it is due from that argument, never from a clock read of its own. A replay then calls the hook at `t0 + k * TICK`, interleaved with payloads as step 3 states, and two replays of one object call it at the same times between the same payloads.

**If Part 3 instead injects time payloads through a transport**, those payloads arrive on a connection like any other. A recording holds them as messages on that connection, with their stamps, and a replay hands them back as recorded. Nothing is derived: `Tick` steps still drive the runtime's tick body (listings, snapshots, `Publisher::tick`), and `adapter_time_ns` is ignored because there is no hook. The only change to this design is that the transport producing them is substituted in a replay like every other, so its connection must be a declared `[[source]]` name and appear in the object's header.

**If Part 3 restructures the loop for fairness**, the replay needs only that the wait for the next tick goes through `TickSource`, so an object replay can supply `RecordedTickSource`. Fairness itself is moot in a replay: every driver waits on the cursor, so none can hold the tick off.

### The composition

`compose_and_run` changes in four places.

1. **The substitution** (`run.rs:463-495`) moves into `fn replay_plan(config: &Config, venue: &Venue) -> Result<Option<ReplayPlan>, StartupError>`, where `ReplayPlan` is either `Directory(ReplayInput)` (today's branch, unchanged) or `Recording(Recording)`. `None` when replay is off.
2. **The inputs.** For a recording, `into_parts` gives one `RecordingInput` per declared connection. The `connection` list built at `run.rs:519-522` then holds every declared name, so `connection_state` and `messages_total` are pre-created for each, as a live run pre-creates them. The venue's own transports are held unused, as today, and a line names the object, the connections, the payload count per connection and the window from the smallest stamp to `t_last`.
3. **The model.** For a recording, the inline branch runs whatever `venue.threaded` holds, and `send_live_per_batch` (`run.rs:609-614`) is not called. A threaded venue with `[ingress] decode_threads` set gets one line saying the recording is replayed on the inline model and the key is not used. `DecodeThreadsInline` (`run.rs:458-462`) still applies to inline venues as today.
4. **The loop.** A recording runs `inline::publish` (#255), which is already generic over the event sink, the driver clock and the `TickSource`, so a unit test can drive it with a call-logging adapter and no publisher. A live run passes `SystemClock` and `WallTicks`. A recording passes `RecordedClock` and `RecordedTickSource`. No second loop is extracted. The startup poll (`run.rs:663-678`) stays where it is, before either branch.

**The replay order, against a live run**, for a recording:

| Live run (today) | Object replay |
|---|---|
| Startup listings poll, before any driver (`run.rs:663-678`) | The same call, unchanged |
| Ticks on a 10 ms wall grid, polling listings (`run.rs:1387-1451`) | Wall ticks until the settle deadline, then a tick per 10 ms of recorded time, interleaved by stamp (step 3) |
| `on_connected(c)` when `c`'s network answers | `on_connected(c)` for each connection up at the window start, in document order, at `t0` |
| `c`'s first payload after `on_connected(c)` | The same: a connection's payloads are only released while it is up |
| Payloads across connections in wake order | Record order, the order the recording saw them (step 2) |
| `on_disconnected(c, reason)` and a reconnect | At the recorded `disconnected` and `connected` steps |
| `poll_upstream` every 5 s of wall time after a payload | Every 5 s of recorded time after a payload |
| Runs until a guard or a signal | Closing disconnects in document order, then every reconnect is refused and the first primary or upstream-partition connection to give up ends the process through the consistency guard, as today's replay does |

**The exit code stays a failure**, for the reason `BRINGING-UP-A-FEED.md:372-382` gives. Making a spent recording a clean exit is a separate change: it adds an `Exit` variant and an `ExitReason` label.

### What a replay outputs, and how a test diffs it

`run()` replaying a recording outputs what it does today: datagrams on the configured sockets, the configured fan-out copies, and stderr. What is now a function of the object alone is **the sequence of adapter calls**: `poll_listings`, `on_connected`, `on_payload` (bytes, `recv_ts_ns`, connection), `on_disconnected`, `poll_upstream`, and the time hook. Therefore so is the sequence of events the adapter emits, and the market-data messages the lowering makes of them, at message grain. These stay timed by the wall clock and are not comparable between runs: datagram boundaries, `Sequence Number`, heartbeats, the definition cycle, the manifest cadence and the snapshots. That is the same exclusion the relower makes (`dz-recorder-relower/src/lib.rs:59-64`). `Instrument ID`s are comparable only across runs that share a state directory or derive their IDs.

The latency families compare recorded stamps against the wall clock at send, so `recv_to_send` and `venue_to_recv` are meaningless in a replay. They are not suppressed; `BRINGING-UP-A-FEED.md` says so.

**How a test diffs.** In-repo tests compare the event log, not datagrams: `inline::publish` driven with an `EventSink` that appends each event's `Debug` text, tagged with the connection and payload stamp it arrived under. Two logs are equal or they are not. A capture on the wire is diffed with `dz-recorder-relower`, which already compares at message grain.

**Out of scope:**

- Recording. Nothing in the publisher writes upstream objects in this change. Tests write them with `UpstreamSegmentWriter`.
- Reading a pcapng capture of a multicast upstream as payloads (#234).
- Replaying at a chosen speed.
- Replaying a subset of an object's connections.
- Aligning the relower and the venue derivation with this replay's listings cadence. They already share its record order. They keep their per-payload listings polls, and they ignore connection records. `next_message` skipping them is what keeps both working on version 2 objects.

### Errors

- `StartupError::ReplayRecording { path: PathBuf, #[source] cause: ReplayError }`, message: "the replay recording {path} cannot be used: {cause}".
- `pub enum ReplayError` in `replay.rs`, `#[non_exhaustive]`:
  - `Read { #[source] cause: std::io::Error }`
  - `Compressed`: "it is zstd-compressed; decompress it with `zstd -d` first"
  - `Format { #[source] cause: UpstreamFormatError }`
  - `ConnectionsDisagree { recorded: String, declared: String }`
  - `ConnectedTwice { connection: String, record: u64 }`
  - `RecordWhileDisconnected { connection: String, record: u64 }`
  - `NoPayload`
  - `WindowTooLong { smallest_ns: u64, largest_ns: u64 }`: names both stamps and the 24-hour bound
- `StartupError::Replay` and `ReplayWithoutPath` keep their meaning for a directory.

### Docs to update

- `BRINGING-UP-A-FEED.md` §4 (`:320-382`): two shapes; the object as the shape for several connections; how names map; the order table; that ticks and `poll_upstream` run on recorded time; that a threaded venue replays inline; the latency caveat; how to write a fixture object with `UpstreamSegmentWriter`. The bullets at `:332-357` stay, scoped to the directory shape. The paragraph at `:729-738` and the sentence at `:815-825` say a recording replays every connection.
- `replay.rs` module doc: the two shapes, the order, and why the cursor exists.
- `UPSTREAM-OBJECT-FORMAT.md`: version 2, the record kinds, the reason codes, that a version 1 object reads as every connection up.
- `README.md:98`, `RELEASING.md:64`, `rust/recorder/README.md:100`: the new crate.

### Breaks

For implementors of `Adapter`, `ThreadedAdapter`, `EventSink`, `ListingSink` and `Input`: **no signature changes.** One behavior is new and only under an object replay: a threaded venue is driven through its inline form, so its `Adapter::on_payload` must run the decode and `on_decoded` in place, as `dz-adapter-core/src/threaded.rs:51-57` already requires.

For document authors: **none.** A `path` naming a regular file was a startup error (`read_dir` on a file fails); it is now a recording. A directory means what it meant.

API breaks, all minor-release under 0.10.0:

1. Upstream objects are written at version 2. A reader built against an earlier tag refuses them by number, which is the format's designed behavior. Objects already written stay readable.
2. `UpstreamFormatError` gains two variants, and `UnsupportedVersion::known` means the newest known version. It is not `#[non_exhaustive]`, so an exhaustive match breaks.
3. `UPSTREAM_FORMAT_VERSION` changes from 1 to 2.
4. `StartupError` gains `ReplayRecording`. It is not `#[non_exhaustive]`.
5. The upstream object code moves to `dz-recorder-upstream`. Paths through `dz_recorder_archive::upstream` and the crate root re-exports (`dz-recorder-archive/src/lib.rs:28`) are unchanged.
6. Metrics in an object replay: the `connection` label carries every declared name, where today's replay carries one. The directory shape is unchanged.
7. `MAX_UPSTREAM_MESSAGE_BYTES` rises from 8 MiB to 1 GiB, the version 2 bound writers check. `MAX_UPSTREAM_MESSAGE_BYTES_V1` (8 MiB) and `max_upstream_message_bytes(version)` are added, and a version 1 record keeps 8 MiB on read. `UpstreamFormatError::MessageTooLarge` gains `bound`, so a struct pattern naming every field breaks.

## Part 5. Designed now, built later: stated Instrument IDs, the allocation rule, polled requests with a body

These three items are settled here and built later. Stated Instrument IDs are built by #257. The allocation rule and polled requests with a body are built by two new follow-up issues, named in the Plan as **follow-up A** and **follow-up B**. All citations are at `7b99f45`.

---

### Item 8: stated Instrument IDs

#### Background

The registry mints every `Instrument ID`. `IdAllocation` has three policies, `Sequential`, `Derived` and `DerivedKey` (`dz-publisher-refdata/src/state.rs:77-105`), and `admit` picks the ID from the policy alone (`registry.rs:1518-1525`). An adapter cannot state one. `InstrumentRef` is a handle, and its doc says the wire ID "never appears in this crate" because an adapter that could name one could name one that was never published (`dz-adapter-core/src/instrument.rs:8-21`).

Zero is refused on every path:

- it is never minted: `FIRST_INSTRUMENT_ID` is 1, because a zero-filled buffer, a short read and a half-decoded message all read as ID 0 (`state.rs:530-536`);
- a derived 0 is declined as `IdUnavailable` (`registry.rs:1535-1542`), and a recalled 0 is refused as `IdSpaceExhausted` (`registry.rs:1526-1528`);
- a seeded 0 is `SeedError::IdNotBelowNext` (`seed.rs:244-249`);
- a record line holding 0 fails the load as `RecordError::ZeroId` (`state.rs:522-527`, `state.rs:903-905`).

Nothing in the Rust crates below the refdata crate treats 0 as "none". A search of the publisher, codec and recorder crates for a comparison of an `instrument_id` with 0 finds only the five refdata sites above. The lowering's `InstrumentTable` indexes by handle, not by ID.

The in-repo Go consumers do treat 0 as "none", in three places, and #257 fixes all three before `"stated"` accepts 0:

- `go/marketbyorder-bot/shard.go:599` marks an instrument dirty only when its ID is not 0, so instrument 0's book snapshots are never written. The check becomes whether the event is instrument-scoped.
- Every parser and bot record tags `instrument_id` with `omitempty` (for example `marketbyorder-parser/parser.go:21`, `marketbyprice-parser/parser.go:28`, `topofbook-parser/tob/parser.go:21`), so 0 disappears from their output. The tag is dropped.
- Channel-scoped `events` rows carry `instrument_id` 0, in both depth bots (`marketbyorder-bot/events_writer.go:63-68`; `marketbyprice-bot/events_writer.go:86`, `:165`, `:184`), so instrument 0's rows cannot be told from them. Both `events` tables gain a `scope` column (`channel` or `instrument`), and queries filter on it rather than on the ID. The column's default is an expression on the row, `if(instrument_id = 0, 'channel', 'instrument')`. ClickHouse evaluates a `DEFAULT` expression for parts written before the `ADD COLUMN`, and every row written before `"stated"` can publish 0 has 0 only when it is channel-scoped, so old rows read right with no backfill. A plain `DEFAULT 'instrument'` would label every old channel-scoped row as instrument 0's.

Rejected: keeping 0 refused under `"stated"`. The venue that motivates the mode numbers its first instrument 0.

A venue that already publishes stable IDs, including 0 for its first instrument, cannot move onto this runtime and keep them. `seed` carries today's values across (`seed.rs:175-187`), but not the venue's rule, so the next listing gets a runtime number.

#### Decision 1: the ID travels on a new `ListingSink` method

```rust
// dz-adapter-core/src/sink.rs, on ListingSink
fn list_stated(
    &mut self,
    shard: &str,
    spec: &InstrumentSpec<'_>,
    instrument_id: u32,
) -> Option<InstrumentRef> {
    let _ = instrument_id;
    self.list_on(shard, spec)
}
```

**Why a method.** `InstrumentSpec` has public fields and no `#[non_exhaustive]` (`instrument.rs:57-133`), so a new field breaks every struct literal. The workspace has 20 such literals in 17 files (`dz-adapter-core/tests/adapter_is_usable.rs`, `dz-adapter-uds/src/lib.rs`, eleven files under `dz-publisher-refdata/tests/`, `dz-publisher-runtime/examples/loopback_publisher.rs`, `dz-publisher-runtime/tests/harness/mod.rs`, and the two recorder test helpers), and every venue's adapter has its own. A defaulted method breaks none of them. The sink is passed as `&mut dyn` so that "a sink can grow a method without breaking a venue that does not call it" (`sink.rs:3-10`), and `strike` was added the same way (`sink.rs:353-361`). There are nine `ListingSink` impls in the workspace (`registry.rs:1963`, `relower.rs:321`, `derive.rs:623`, two doctests in `sink.rs`, and four test doubles); all keep compiling.

A method also keeps the narrowed rule visible. The ID appears in one call, at listing, and nowhere in `Event` or `EventSink`. Events keep carrying `InstrumentRef`, so an adapter still cannot send an event for an ID that was never published.

**Rejected:** a field `instrument_id: Option<u32>` on `InstrumentSpec`. It breaks 20 workspace sites and every venue, and it puts a wire identifier on a type that `definition::compose` and `reoffer` read for other reasons (`registry.rs:1451`).

**The default forwards to `list_on`.** A test double that ignores the ID keeps working. The registry overrides it. The two recorder sinks (`relower.rs:330`, `derive.rs:624`) resolve offers by `Symbol` against an archive and mint nothing, so dropping the ID there is correct. Joining the relower on the stated ID is out of scope.

#### Decision 2: `[refdata] id_allocation = "stated"`

`IdAllocation` gains `Stated` (it is `#[non_exhaustive]`, `state.rs:78`). The runtime's `IdAllocationKey` gains `Stated` (`dz-publisher-runtime/src/config.rs:558-578`), token `"stated"`.

**Stated requires `identity = "venue_key"`.** The record is then always keyed, and the moved-ID rule is a rule per venue key. Under `identity = "symbol"`, two keys whose names agree on 64 bytes are one instrument to the registry (`registry.rs:1391-1405`), so the second key's stated ID would read as a moved ID for the first. A venue that states IDs keys them by its own names, which is what the venue key is. `venue_keys` may be either; under `"symbol"` the key is the untruncated `symbol` (`instrument.rs:63-72`). **Rejected:** an unkeyed stated layout. It is a fifth layout for a mode whose only users are publishers moving onto the runtime, and they need the venue key for the same reason the venue-key design gives (`docs/superpowers/specs/2026-10-20-refdata-venue-key-design.md`, "The failure").

Load refusals, at both `Config::resolve` (`config.rs:1083-1111`) and `Registry::open` (`registry.rs:564-576`):

| Configuration | `StartupError` | `RefdataError` |
|---|---|---|
| `"stated"` with `identity = "symbol"` | `StatedWithoutVenueKey` | `StatedWithoutVenueKey` |
| `"stated"` with `forget_delisted_after` | `ForgettingUnderStatedIds` | `ForgettingUnderStatedIds` |

**Why forgetting is refused.** The registry promises that an ID is never re-used (`registry.rs:395-397`). Under `"stated"` the only thing that stops a venue's re-use of a retired ID from reaching the wire is the retired entry, which makes the new key a collision. A forgotten entry would let the venue re-point a published ID.

#### Admission under `"stated"`

The registry gains `pub fn offer_stated(&mut self, shard: &str, spec: &InstrumentSpec<'_>, instrument_id: u32) -> Result<InstrumentRef, Refusal>`, and its `list_stated` is `self.offer_stated(...).ok()`, beside `list_on` (`registry.rs:1963-1966`). `offer` and `offer_stated` share one body, `offer_with(shard, spec, stated: Option<u32>)`.

In order, after the shard is resolved (unchanged, `registry.rs:1386-1390`):

1. **The declaration.** Under `"stated"`, an offer with no ID (`list_on`, or `list`, which forwards to it at `sink.rs:320-322`) is `Refusal::IdNotStated`. Under any other allocation, an offer through `list_stated` is `Refusal::StatedIdUndeclared`. Both follow the precedent of `VenueKeyNotDeclared` (`refusal.rs:172-180`): a declaration checked on every offer rather than trusted. An adapter that states IDs under a document that does not declare it gets nothing published and a loud count, not runtime-minted IDs its subscribers do not hold.
2. **The venue key**, as today (`registry.rs:1392-1401`).
3. **A published key** (`handles` hit, `registry.rs:1402-1405`): `reoffer` compares the stated ID with the published definition's `instrument_id` before the shard check at `registry.rs:1446`. A different ID is counted as `Refusal::IdMoved`, remembered for naming with `published: true`, and the published definition stands. The handle is returned, as it is for `ShardRestated`. Withdrawing a live instrument because the venue restated a number would tell every subscriber the instrument ended, a larger claim than the venue made; that is the reasoning `reoffer` already gives for a restatement it cannot represent (`registry.rs:1455-1462`).
4. **A new admission** (`admit`, `registry.rs:1497`). The ID is the recalled entry's when the record holds the key, else the stated ID. The definition is composed with the stated ID first, so an instrument that could never be published is refused for that, as now (`registry.rs:1529-1532`). Then:
   - the stated ID is `u32::MAX`: `Refusal::StatedIdReserved`. The order-intent specification reserves `0xFFFFFFFF` as "none" because "a real venue may have an instrument with id 0" (quoted in #257);
   - the record holds the key under a different ID: `Refusal::IdMoved`, remembered with `published: false`. Nothing is admitted;
   - another key holds the stated ID (`in_use`): `Refusal::IdUnavailable`, remembered through `remember_unavailable` with the holder named, exactly as for a derived collision (`registry.rs:1866-1890`);
   - otherwise the line is persisted and the instrument admitted. `next_id` does not move.

`instrument_id == 0` no longer means exhausted under `"stated"`: the guard at `registry.rs:1526` becomes `instrument_id == 0 && !derived && allocation != IdAllocation::Stated`.

`in_use` is built and maintained under `"stated"` as it is under a derived allocation (`registry.rs:650-658`, `registry.rs:1570-1572`). `remember_unavailable` sets `below_floor: false` under `"stated"`; today it reads `instrument_id == 0 || instrument_id < self.next_id` (`registry.rs:1888`), which would call a stated 0 below the floor.

**What the rules guarantee.** A collision is refused, never moved. A moved ID is refused, never followed. No host ever publishes a key under a stated ID while its record holds that key under another. Two publishers with no shared state agree on every ID while the venue's own IDs are stable, because both take them from the adapter. A venue that moves an ID splits a host whose record holds the old ID (it keeps publishing the old ID, or withholds the key after a restart) from a host started with no record (it publishes the new one). The host holding the record names the move. That split is between publishing and withholding, or between two hosts' IDs for a key the venue itself renumbered; it is reported, not prevented, because preventing it needs shared state.

**What an operator does about a moved ID.** Confirm with the venue. If the venue really renumbered the instrument, start every path from an empty `state_dir`. Under `"stated"` that loses no published ID: the adapter states every one again on the next poll. It does lose the retired entries, so a later re-use of one of those IDs is no longer caught. The record exists under `"stated"` only to catch collisions and moves.

#### Refusals, counts, lines and metrics

New `Refusal` variants, all not ordinary (`refusal.rs:235-240`):

| Refusal | Counted in | Metric (closed set) |
|---|---|---|
| `IdNotStated` | `Counts::declined_stated_id_mismatch` | `refdata_load_errors_total{reason="config"}` |
| `StatedIdUndeclared` | `Counts::declined_stated_id_mismatch` | `refdata_load_errors_total{reason="config"}` |
| `IdMoved` | `Counts::declined_id_moved` | `refdata_load_errors_total{reason="schema"}` |
| `IdUnavailable` (under `"stated"`) | `Counts::declined_id_unavailable` (existing) | `refdata_load_errors_total{reason="schema"}` |
| `StatedIdReserved` | `Counts::declined_unrepresentable` (existing) | `schema`, as today |

`count_refusal` (`registry.rs:1897-1921`) gains the branches. The runtime's forwarding loop (`dz-publisher-runtime/src/publisher.rs:1680-1700`) forwards the `declined_stated_id_mismatch` delta under `config`, the reason for "the adapter stated what the configuration did not declare" (`dz-publisher-metrics/src/labels.rs:263-265`). It forwards `declined_id_moved`, and `declined_id_unavailable` only when the allocation is `"stated"`, under `schema`: what failed is the venue's statement of the instrument, which is how `refusal.rs:24-27` defines that reason. Under a derived allocation a collision is the hash's, and the derived design deliberately maps it to no family; that stays.

The registry gains `pub struct MovedId { pub venue_key: Box<[u8]>, pub symbol: [u8; SYMBOL_LEN], pub recorded: u32, pub stated: u32, pub published: bool }` and `pub fn take_moved_ids(&mut self) -> Vec<MovedId>`, once per key, bounded at 64 as `MAX_REPORTED_UNAVAILABLE_IDS` is (`registry.rs:494-496`). The runtime writes one line per `MovedId` beside the unavailable-ID lines (`run.rs:1481-1483`), naming the key, both IDs and whether the instrument stays published under the recorded ID. The exit report gains a count line for `declined_id_moved` and one for `declined_stated_id_mismatch`, beside `run.rs:1313-1320`.

#### The record: version 6

Part 1 takes version 5 for its several-ID layout, so the stated record is version 6. The layout below is the one-ID form, built on version 4. In a process with several IDs it carries Part 1's shard map and per-line `Source ID` as version 5 does; #257 settles that header against the code #252 merged.

```text
dz-refdata-state 6 <source_id> 0 <base entries> stated <venue keys>
<instrument_id> <symbol, 128 hex digits> <venue key, hex | ->
<instrument_id> <symbol, 128 hex digits> <venue key, hex | -> <unix seconds>
```

Version 4's layout (`state.rs:340-348`) with three differences:

- **A new version number, 5,** so a build that does not know `"stated"` refuses the record as `UnsupportedVersion { found: 6 }` (`state.rs:761-767`). Reusing version 4 with a new tag would make an older build report `Malformed`, "a version 4 header does not name its allocation" (`state.rs:812-817`), which sends an operator after damage that is not there. The format tag exists to give the right refusal (venue-key design, "Compatibility"). `layout_version(Stated, true)` is 6; `IdAllocation::version` maps `Stated` to 6; `tag` and `from_tag` gain `"stated"`. The header still names the allocation, as #257 asks.
- **The second number is 0** and means nothing: nothing is minted under `"stated"`. A version-6 header with any other value is `Malformed { line: 1, what: "a stated header's second number is not 0" }`. `Registry::open` sets `next_id` to 0 when it opens no record under `"stated"`, where `StateRecord::empty` would give 1 (`state.rs:670-678`).
- **ID 0 is a valid entry, and `u32::MAX` is not.** The check at `state.rs:903-905` becomes `instrument_id == 0 && allocation != IdAllocation::Stated`. The header is parsed before any entry (`state.rs:802-827`), so the allocation is known there. A version-6 entry holding `u32::MAX` is a new `RecordError::ReservedId { line }`, since admission never writes one.

The zero-is-corruption rationale at `state.rs:530-536` is about wire bytes: a zeroed buffer reads as ID 0. It does not apply to the record, which writes the ID as decimal text; a zeroed record is not text and fails as `NotOurFormat` (`state.rs:749`). It does not apply to the wire under `"stated"` either, because the venue already publishes 0 and its subscribers already hold it. `FIRST_INSTRUMENT_ID` stays 1 and its doc gains one sentence saying so.

Line rules under version 6:

- **Base entries:** no `IdNotBelowNext` (the `else if instrument_id >= next_id` branch at `state.rs:943-948` does not apply), no derivation check. `DuplicateId` and `DuplicateVenueKey` hold as now (`state.rs:949-952`, `state.rs:1038-1058`).
- **Appended lines:** a known ID restates, as now (`state.rs:958-973`). An unknown ID mints if its key is not held (`hold`), in any order: a new branch beside the derived one at `state.rs:974-994`. `AppendedOutOfOrder` and `MintedBelowFloor` do not apply.
- A torn final line is dropped, as now.

**A record is never moved between allocations.** `Registry::open` refuses a version-6 record under any other allocation, and any other record under `"stated"`, as `RefdataError::StatedAllocationChanged { persisted, configured }`, beside the checks at `registry.rs:600-612`. A missing record is not a change. A record minted by this runtime holds IDs the venue did not state, and a stated record holds IDs no derivation or sequence produced, so either switch would re-point published IDs.

**`seed` refuses a stated record** as `SeedError::RecordIsStated`, before anything is written, beside `seed.rs:208-211`. A stated publisher takes no seed: its adapter states every ID. A seed into an empty directory writes a `sequential` record (`seed.rs:320-328`), which a stated open then refuses; the documentation says so.

#### Interaction with a Source ID per shard

Part 1 keeps one state record and one `Instrument ID` space per process, and scopes only recall per `Source ID`. Its `Channel ID` rule depends on IDs being unique across the process. So under `"stated"` the collision rule applies **across the process**: two keys stating one ID collide whatever shard or `Source ID` they are on, and `in_use` stays one map. The moved-ID rule applies per key, within the key's own recall scope. A venue that numbers each engine from 0 cannot state IDs for two engines in one process. `ShardRestated` keeps its meaning (`refusal.rs:110-123`).

#### Documentation

- `instrument.rs:8-21`: the wire ID is minted, persisted and published above this crate, **except that an adapter may state one when it lists, through `ListingSink::list_stated`, and never in an event**. The runtime still checks, stores and publishes it.
- `sink.rs`: `list_stated`'s doc, with the declaration rule, the moved and collision rules, and why it is defaulted.
- `dz-publisher-refdata/src/lib.rs` and `state.rs` (`IdAllocation::Stated`, version 6, `FIRST_INSTRUMENT_ID`).
- `dz-publisher-runtime/src/config.rs:472-491`: the `id_allocation` doc gains `"stated"`.
- `BRINGING-UP-A-FEED.md`, section 5 (the `[refdata]` example at line 414 and the notes after it): when to use `"stated"`, that it needs `identity = "venue_key"`, takes no seed and no `forget_delisted_after`, and what an operator does about a moved ID.

---

### Item 10: the allocation rule

#### Background

`Adapter::on_payload` "additionally may not allocate" (`dz-adapter-core/src/adapter.rs:25-29`; the method doc says "allocation-free" at `adapter.rs:254-256`; the crate doc says it "allocates nothing" at `lib.rs:47-54`; `rust/adapter/README.md:52` repeats it). The reason given is offline re-runnability: `on_payload` must be a pure function of its argument and the adapter's own state. Allocation does not affect that property. What allocation costs is latency on the loop every driver and the tick share. The workspace already relaxes the rule in places: the threaded `Decoder` is held to "no allocation **per payload**" (`threaded.rs:219-223`), the inline path "allocates only on the first payload" (`threaded.rs:137-138`), and the loop's dedupe is "allowed to allocate" when it grows (`threaded.rs:681-685`). The poll transport's documented use contradicts the absolute rule: its test adapter does `payload.bytes.to_vec()` in `on_payload` (`dz-ingress-poll/tests/polling.rs:371`), and #144 records that.

**Nothing measures allocation today.** A search of every `.rs` and `.toml` file under `rust/` for `GlobalAlloc`, `global_allocator`, `dhat`, `stats_alloc`, `alloc_counter` and `CountingAlloc` finds nothing. Thirty `lib.rs` files in the workspace carry `#![forbid(unsafe_code)]`, and a counting allocator needs one `unsafe impl GlobalAlloc`.

#### Decision: the rule

> **A catalogue payload may allocate. Every other payload may allocate only to grow the state the adapter keeps.** Precisely: between two calls that are not market-data payloads, a market-data payload that allocates must leave the adapter holding more heap, at its return, than at the return of every earlier call in that span.

Definitions, so an author can apply it:

- A **catalogue payload** carries the venue's statement of what it lists, which the adapter turns into listings at the next `poll_listings`. Every other payload is a **market-data payload**, whether or not it emits an event.
- **Heap the adapter holds** is the bytes allocated and not freed by the adapter's own code, counted across the run.
- **A call that is not a market-data payload** is a catalogue payload, `poll_listings`, `on_connected`, `on_disconnected` or `poll_upstream`. Each starts a new span, so freeing a whole table on a catalogue refresh or a delisting does not make later growth look like a violation.

The three cases:

1. **A payload that grows the adapter's own state** (orders, levels, per-instrument state). Allowed while the state reaches a new size, since a `Vec` or `HashMap` that grows is the adapter's state growing. Once the book's size settles, a payload that adds one order and removes another must not allocate. `Vec` and `HashMap` keep their capacity through `clear` and remove-then-insert, and pass. Node-based containers (`BTreeMap`, `LinkedList`) and a `Box` per order allocate on churn at a steady size, and fail; an adapter using one pools it or reserves a flat structure. A book cleared on a gap and rebuilt passes if it is cleared in place.
2. **Rows held until a join across connections completes.** Holding is state, so the same rule applies. A held-row buffer reused across joins passes. An owned `String` per held row fails once the number of rows held stops growing. Rows are held as fixed-size owned values, or in a reused byte buffer.
3. **A catalogue payload** (#144). Exempt. It allocates once per refresh, and a polled catalogue reaches the adapter only when it changed, because the poll transport turns an unchanged body into `Received::Liveness` (`dz-ingress-poll/src/poll.rs:462-467`). Allocation there is off the market-data path that the rule protects.

The rule replaces "may not allocate" in `adapter.rs:25-29`, `adapter.rs:254-256`, `lib.rs:47-54`, `rust/adapter/README.md:52`, the `Decoder` doc at `threaded.rs:219-223`, and `dz-ingress-core/src/driver.rs:5` and `driver.rs:41-46`. The poll crate's doc (`dz-ingress-poll/src/lib.rs:3-8`) says a catalogue payload is the exempt kind. The pure-function rule is unchanged and stays stated beside it.

**Rejected:** #144's "a payload that produces events may not allocate; a payload that produces listings may". `on_payload` produces no listings, only `poll_listings` does, and keying on "emits no event" would exempt every held-row payload of a join, which is market data. **Rejected:** a separate trait method for a catalogue payload. It breaks no one if defaulted, but it makes the runtime route payloads by kind, which it cannot do: it does not decode a venue's bytes. **Rejected:** zero allocation after an author-chosen warm-up count. It needs a number the test cannot check, and it fails an adapter whose book legitimately keeps deepening through a fixture.

#### Decision: how the workspace checks it

A new crate, **`rust/adapter/dz-adapter-check`**, depending only on `dz-adapter-core`. A venue takes it as a dev-dependency.

```rust
/// Install in a test binary:
/// #[global_allocator]
/// static ALLOCATOR: dz_adapter_check::CountingAllocator = dz_adapter_check::CountingAllocator::new();
pub struct CountingAllocator;
impl CountingAllocator { pub const fn new() -> Self; }
// unsafe impl GlobalAlloc: forwards every call to std::alloc::System. While the
// calling thread is counting, alloc, alloc_zeroed and realloc each add one
// allocation, and the byte delta goes into the thread's held-heap total.

pub enum Step<'a> {
    Payload(Payload<'a>),
    PollListings,
    Connected(ConnectionId),
    Disconnected(ConnectionId, DisconnectReason),
    /// `on_tick` at this `now_ns`. Held to the rule as a market-data payload is.
    Tick(u64),
}

pub fn check_allocations(
    adapter: &mut dyn Adapter,
    steps: &[Step<'_>],
    is_catalogue: &dyn Fn(&Payload<'_>) -> bool,
) -> AllocationReport;

pub struct AllocationReport { pub calls: Vec<Call> }
pub struct Call {
    pub step: usize,
    pub catalogue: bool,
    pub allocations: u64,
    pub held_bytes: i64,   // at the call's return
    pub high_water: i64,   // the most held at any earlier return in this span
}
impl AllocationReport {
    pub fn violations(&self) -> impl Iterator<Item = &Call>;
    pub fn assert_holds(&self); // panics naming the first violations
}
```

How it works, and why each part is there:

- **Per thread.** The counters are `thread_local!` with `const` initializers and `Cell` values, which neither allocate nor register a destructor, so the allocator can read them. Other test threads in the same binary are never counted. Access uses `try_with`, so thread teardown cannot panic inside the allocator.
- **Only the adapter is counted.** The harness's own sinks (a `ListingSink` that admits everything, an `EventSink` that counts events, an `UpstreamSink` that discards) stop counting while they run. The report's `Vec` is allocated with its full capacity before counting starts.
- **It cannot pass vacuously.** Before the run it counts one `Box::new(0u8)`. If the count is not 1, the allocator is not this binary's `#[global_allocator]`, and it panics saying so.
- **The rule is the check.** A call violates when it is a market-data payload or a tick, `allocations > 0`, and `held_bytes <= high_water`. Every other step resets `high_water` to its own `held_bytes`. A tick is held to the payload rule because Part 3 applies the rule to `on_tick`: an adapter that allocates scratch on every tick and frees it is reported, and one whose held heap grows (a new pending unit) passes. Ticks and payloads share one high-water mark, so heap a tick keeps counts against the next payload.

**The `unsafe`.** The crate carries `#![deny(unsafe_code)]` and one `#[allow(unsafe_code)]` on the `GlobalAlloc` impl, which only forwards to `System`. It is the first `unsafe` in a workspace member (the excluded `kernel-receiver` and `xdp-receiver` hold the others), and it is in a crate a venue links only into tests. **Rejected:** a third-party crate. `stats_alloc` counts globally, so parallel test threads pollute it. `assert_no_alloc` aborts or warns on any allocation and has no notion of growth. Both are unpinned dependencies with `unsafe` a reviewer of this public repository would have to audit anyway, and the forwarding impl here is shorter than either.

**The workspace uses it** on its own adapter: `dz-adapter-uds/tests/allocation.rs` replays records built with `RecordWriter` through `UdsAdapter`, whose `on_payload` reads borrowed slices and looks up a `HashMap<String, InstrumentRef>` by `&str` (`dz-adapter-uds/src/lib.rs:201-231`). `BRINGING-UP-A-FEED.md`'s checklist (line 1091 area) gains an item: run `check_allocations` over a fixture of the venue's own payloads.

---

### Item 11: polled requests with a body

#### Background

`dz-ingress-poll` sends a `GET` with no body. `PollConfig` is `endpoint` and `poll_interval`, `deny_unknown_fields` (`config.rs:263-273`). `HttpClient`'s client is typed on `http_body_util::Empty<Bytes>` (`client.rs:273-278`), `fetch` builds `hyper::Request::get` (`client.rs:459`) with an empty body (`client.rs:470-474`), and the manifest says "A request carries no body" (`Cargo.toml`, the `http-body-util` comment). `Request` carries the endpoint, the adapter's parameters, a validator and a budget (`client.rs:33-64`). The adapter's `send` text goes on the query string (`poll.rs:266-283`, `client.rs:390-426`). The design already anticipated this shape: "JSON-RPC over `POST`" is named as polled request/response (`docs/superpowers/specs/2026-09-09-polled-transport-design.md`, "Naming").

Some venues' info endpoints read the request from a `POST` JSON body. Today such a venue writes its own `Input`, which it can, because the venue's constructor builds its own inputs (`dz-publisher-runtime/src/run.rs:477-495` takes `venue.sources`). That means a second poller: the cadence, the liveness reading, the redaction and the failure mapping this crate exists to hold once (`dz-ingress-poll/src/lib.rs:10-29`).

#### Decision: the transport takes a method and a fixed body

**Rejected:** the venue supplies its own `Input`. It rebuilds everything the polled-transport design refused to have twice ("What this refuses": no second poller), for want of two keys.

**The document.** Two optional keys in the polled block's `[source.upstream]`:

```toml
[[source]]
name = "catalogue-engine-a"
ingress = "poll"
role = "upstream-partition"

[source.upstream]
endpoint = "https://192.0.2.10/info"
poll_interval = "30s"
method = "POST"
body = '{"type":"meta","engine":"a"}'
```

- `method`: `"GET"`, the default, or `"POST"`. Written as HTTP writes it: a method token is case-sensitive, so `"post"` is refused with a message naming the two values. This differs from the scheme, which is case-insensitive and which `check` accepts in any case (`config.rs:283-289`).
- `body`: a string, sent as the request body with `content-type: application/json`. Required with `"POST"`, refused with `"GET"`. Checked at load as JSON with `serde_json::from_str::<serde::de::IgnoredAny>`, which builds nothing, so a typo is a startup failure rather than a `400` on every probe. `serde_json` is already a workspace dependency (`rust/Cargo.toml`); it becomes one of this crate's.

`PollConfig` gains `pub method: Method` (`#[serde(default)]`) and `pub body: Option<String>`. `Method` is a new public enum in this crate, `#[non_exhaustive]`, `Get` and `Post`, so a `PollClient` implementor never names a `hyper` type. **Rejected:** a `content_type` key. No venue in view needs another media type, and a key is cheap to add later and expensive to remove. **Rejected:** letting the adapter write the body through `send`. `send` would then mean two things by method, and the connect probe, which carries no parameters (`poll.rs:186-194`), would ask a different question from every poll.

New `ConfigError` variants, each naming what is accepted and never rendering the body:

| Variant | When |
|---|---|
| `BodyWithoutPost` | `body` with `method = "GET"` |
| `PostWithoutBody` | `method = "POST"` with no `body` |
| `BodyNotJson { line, column }` | the body does not parse as JSON; the position only, from `serde_json::Error::line` and `column` |

**The request.** `Request` gains `pub method: Method` and `pub body: Option<&'a [u8]>`. `HttpClient`'s inner client becomes `Client<Connector, http_body_util::Full<Bytes>>`; `GET` sends `Full::new(Bytes::new())`, and `POST` sends the body with `content-type: application/json`. This is a private field, so no caller sees the type change. The connect probe sends the same method and body as every poll, without parameters: a JSON endpoint asked a bodiless `POST` answers `400`, which would fail every connect as `Rejected`.

**The conditional path.** Under `"POST"`, `PollInput` never offers a validator and never stores one. RFC 9110 defines `If-None-Match` on a method other than `GET` or `HEAD` to fail with `412`, not `304`. An endpoint that honors it would answer every unchanged poll `412`, which this transport ends as `remote_close` (`poll.rs:456-461`, `poll.rs:621-627`): a reconnect every interval on a working endpoint. An unchanged catalogue is still liveness, because the body comparison already covers an endpoint with no validator (`poll.rs:462-467`). A `304` to a `POST` is a `304` to a request that offered no validator, which already ends the connection (`poll.rs:429-451`). `PollInput::request` (`poll.rs:131-138`) passes `validator: None` under `"POST"`, and `recv` does not keep the answer's validator.

**Repeating a `POST`.** `hyper_util`'s legacy client resends a request cancelled on a reused pooled connection before it was written (`client.rs:263-272`), and the transport repeats every request each interval by design. So a polled `POST` must be safe to repeat. The crate doc and `BRINGING-UP-A-FEED.md` say an endpoint whose `POST` changes state upstream is not a polled endpoint.

**Redaction.** A body may carry a key, as a query string may (`config.rs:59-68`). `PollConfig`'s `Debug` (`config.rs:361-370`) gains `method` and `body: bool`. `Request`'s `Debug` (`client.rs:80-89`) gains `method` and `bodied: bool`. `PollInput`'s `Debug` (`poll.rs:158-168`) gains `method`. No `Display`, `Debug`, `ConfigError`, `RequestFailure` detail or fatal fault renders the body. `CredentialInEndpoint`'s message (`config.rs:156-164`) says a key may also go in the body of a `POST`.

#### Decision: one request per `[[source]]` block

One polled block is one request. A venue that needs one call per matching engine declares one block per engine, each with its own `name`. **Rejected:** several requests in one block, polled in turn. Three things in the code say no:

- `PollInput` holds one last body, one validator and one due time (`poll.rs:63-78`). Several requests would need one of each per request, and the unchanged-body reading would compare one engine's body with another's.
- "Connected" means the endpoint answered the last request (`poll.rs:23-31`), and "one instance is one connection" (`poll.rs:14-21`). With several requests, one failing request ends the connection for all, and `dz_publisher_ingress_connection_state{connection}` cannot say which engine's call is down.
- `Payload::connection` is the only thing that tells an adapter which upstream source a payload came from (`dz-adapter-core/src/payload.rs:20-34`). With several requests per connection, the adapter would decode a body to learn which request it answers.

The cost is one block and one driver per request. Blocks to one host share one connection pool, because one `PollClient` serves every `PollInput` (`client.rs:185-201`). Each per-engine block takes `role = "upstream-partition"`, since what it carries arrives on no other connection and its fatal error should end the process (`dz-publisher-runtime/src/config.rs:179-190`).

---

### Breaks

The workspace is at 0.10.0. Every break below is a minor-release break, named in the tag message as `RELEASING.md` requires.

**`Adapter`, `ThreadedAdapter`, `EventSink`, `Input`:** none.

**`ListingSink`:** none for implementors or callers. `list_stated` is defaulted.

**Document authors:** none. `id_allocation = "stated"`, `method` and `body` are new values and keys; every document valid on `main` keeps its meaning. A document using them is refused by an older build (an unknown `IdAllocationKey` variant, or `deny_unknown_fields` on `PollConfig` at `dz-ingress-poll/src/config.rs:264`), which is the right failure.

**Item 8 (`dz-publisher-refdata`, `dz-publisher-runtime`):**

- `Refusal` gains `IdNotStated`, `StatedIdUndeclared`, `IdMoved`, `StatedIdReserved`. It is not `#[non_exhaustive]` (`refusal.rs:35-36`), so an exhaustive `match` outside the crate breaks.
- `RecordError` gains `ReservedId`, `RefdataError` gains `StatedWithoutVenueKey`, `ForgettingUnderStatedIds`, `StatedAllocationChanged`, `SeedError` gains `RecordIsStated`, `StartupError` gains `StatedWithoutVenueKey`, `ForgettingUnderStatedIds`. None is `#[non_exhaustive]`; exhaustive matches break.
- `Counts` gains `declined_stated_id_mismatch` and `declined_id_moved`. A struct literal outside the crate breaks; the workspace has none (it uses `Default`).
- `IdAllocation` and `IdAllocationKey` gain `Stated`: no break, both are `#[non_exhaustive]`.
- On disk: a stated publisher writes version 6. Rolling it back to a build without `"stated"` is refused at open as `UnsupportedVersion { found: 6 }`, and needs an empty `state_dir`. Publishers not using `"stated"` write what they write today.

**Item 10:** no API break. The rule is narrower than "may not allocate", so every adapter that kept the old rule keeps the new one. `dz-adapter-check` is a new crate.

**Item 11 (`dz-ingress-poll`):**

- `PollConfig` gains two public fields; a struct literal breaks (the workspace has two, `tests/polling.rs:466` and `:1302`).
- `Request` gains two public fields; a struct literal breaks (16 in this crate: 15 in `client.rs`, 1 in `poll.rs`). A venue's `PollClient` that only reads `Request` does not break, unless it destructures it exhaustively.
- `ConfigError` gains three variants; it is not `#[non_exhaustive]`, so an exhaustive `match` breaks.
- `Method` is new.
