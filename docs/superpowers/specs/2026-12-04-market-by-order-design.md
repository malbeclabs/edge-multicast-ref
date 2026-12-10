# Market-by-order across the codec, the boundary, the lowering and the runtime: design

Status: proposed. Settles issue #250. Every citation of this repository is at `976922af`, the commit that merged #279 into `main`. Wire citations are `malbeclabs/edge-feed-spec` at `79b2ed8`: market-by-order `3.4.0`, top-of-book `3.3.0`, market-by-price `3.3.0`. Checker citations (`tools/conformance/...`) are edge-feed-spec at `2cc7b92`, the CI pin (`.github/workflows/rust-codec.yml:260-270`). Paths are relative to the repository root, except in Part 2, where a Rust path names the crate and drops the `rust/<group>/` prefix. In Part 3, a bare `spec.md:<line>` is `market-by-order/spec.md`.

## The gap

The subscriber half of market-by-order is built (the Go order parser and order book-builder under `go/`, and `docs/2026-04-23-marketbyorder-design.md`), and the wire format is settled. The publisher half is not. A venue that builds one order-level book and publishes top-of-book and market-by-order from it meets these limits:

| Limit | Where | Part | Built by |
|---|---|---|---|
| No codec crate encodes an order message | `rust/codec/` holds four crates | 1 | #258 |
| `BatchBoundary` has no type; `InstrumentReset` and `SnapshotEnd` live in the market-by-price crate | `rust/codec/dz-edge-mbp/src/instrument_reset.rs:47-56`, `snapshot.rs:146-150` | 1 | #258 |
| A feed checks Type IDs, not sizes, and `0x20` has two sizes | `rust/codec/dz-edge-core/src/feed.rs:33-42` | 1 | #258 |
| `Liquidation` is listed as carried and nothing encodes it | `rust/codec/dz-edge-tob/src/lib.rs:30-34`, `:42` | 1 | #259 |
| A trade cannot say it was a liquidation | `dz-adapter-core/src/event.rs:66-80` | 2 | #259 |
| Nothing lowers a liquidation or keeps it in its trade's datagram | `dz-publisher-runtime/src/publisher.rs:2400-2510` | 3 | #259 |
| `Event` has no order variants, "absent rather than guessed" | `dz-adapter-core/src/event.rs:17-22` | 2 | #260 |
| Nothing states that a set of events is one batch | `dz-adapter-core/src/sink.rs:17-232` | 2 | #260 |
| An adapter can lose one instrument's book, not the whole book | `sink.rs:229` names one instrument | 2 | #260 |
| A snapshot is written as levels only | `sink.rs:379-389`, `dz-adapter-core/src/adapter.rs:570-623` | 2 | #260 |
| `carried()` says nothing of order events | `dz-adapter-core/src/threaded.rs:325-379` | 2 | #260 |
| Nothing lowers order events or builds an order snapshot | `rust/publisher/dz-publisher-lowering/` | 3 | #261 |
| The egress labels do not know the order messages | `rust/publisher/dz-publisher-metrics/src/labels.rs:512-545` | 3 | #264 |
| Market-by-order is not a feed the runtime composes | `rust/venue/dz-venue-composition/src/config.rs:297-305` | 3 | #262 |
| No depth feed sends a `BatchBoundary`, which market-by-price requires of a batching publisher | `market-by-price/spec.md:511` | 3 | #262 |
| No pause after a reset | `publisher.rs:2205-2280` against `sink.rs:204-208` | 3 | #262, market-by-order only |
| A snapshot leaves whole, in the tick that took it | `rust/publisher/dz-publisher-runtime/src/rotation.rs:86-91`, `pipeline.rs:494-527` | 3 | #263 |
| CI does not judge market-by-order | `.github/workflows/rust-codec.yml:260-306` | 3 | #265 |

These interact, so one design settles them before any is built. They are built as eight stacked pull requests on top of this design's own (#250); the plan gives the order.

## Decisions at a glance

1. **The depth feeds' shared payloads live in `dz-edge-core`.** `BatchBoundary` (new), `InstrumentReset` and `SnapshotEnd` move there, and both depth crates re-export them.
2. **A feed states the size of each Type ID it carries.** `Feed::SIZES` is defaulted. A 40-byte `SnapshotBegin` pushed into a market-by-order datagram is refused with `EncodeError::NotCarriedAtSize`.
3. **`dz-edge-mbo`** holds the feed and its five messages. Its value sets are newtypes over the wire byte. Encode writes zero to reserved bytes; decode ignores them and keeps unassigned bytes; the push refuses an unassigned byte.
4. **One `Liquidation` type, in `dz-edge-tob`,** serves all three feeds, as one `Trade` does.
5. **Golden vectors are transcribed from the spec tables**, not captured from the encoder, and read by Rust and both Go depth parsers.
6. **Three order events on `Event`**, with flat fields and typed qualifiers. `full_fill` is the venue's statement, never derived.
7. **A liquidation is a field on `Event::Trade`.** This breaks every place that builds an `Event::Trade`, outside this repository too.
8. **A batch boundary is a defaulted `EventSink::batch_boundary(batch_id: Option<u64>, batch_ts_ns: u64)`.** It is channel-wide and names no instrument.
9. **A channel-wide loss is a defaulted `EventSink::book_lost(reason)`.** `desynchronised` names one instrument and cannot state it.
10. **An order snapshot is a second pull, `Adapter::snapshot_orders`**, defaulted to refuse. It writes the book as emitted, not as held.
11. **Order events never cross the threaded queue.**
12. **`OrderLowering`** is a new type with its own `Per-Instrument Seq`. It scales first and stamps last. It refuses an event by the five existing reasons, and a delta past `u32::MAX` with a separate `OrderLoweringError::SequenceExhausted`.
13. **A `Liquidation` is lowered from the lowered `Trade`** and packed with `push_pair`, on every feed of the shard that carries the trade.
14. **One depth feed per shard**, refused at load as `StartupError::TwoDepthFeedsOnOneShard`.
15. **Market-by-order's `Anchor Seq` is the last mktdata datagram sent.** Market-by-price keeps its rule, and a follow-up aligns it.
16. **The batch boundary goes on every shard's depth feed**, market-by-price and market-by-order. Each channel keeps `Batch ID` rising within the era: a stated ID goes out as its low 32 bits while they rise, and every other boundary gets the channel's last ID plus one.
17. **After a reset the instrument is held** until its recovery snapshot, which is sent whole. A refused capture is retried at the same anchor. A refused order delta is a reset with reason `RESET_PUBLISHER_INCONSISTENCY`, and a sequence that would pass `u32::MAX` ends the process.
18. **A channel-wide loss ends the process** through the consistency guard. The restart begins a new era.
19. **A snapshot is captured once and paced** at `[[feed]] snapshot_rate` datagrams per second per channel. Recoveries are exempt, and so is finishing a paced snapshot before a reset, which the pacer charges as debt.
20. **Six new egress message types**: `liquidation` with #259, five more with #264, which lands before #262. `event_kind` maps order events onto its two existing values.
21. **CI composes the runtime over the test harness** and judges the recording with `dz-conformance -feed mbo`.

## How the parts fit together

The three parts were drafted separately. These rules join them, and they override any part that reads otherwise.

### One liquidation path

The venue states the liquidation as `Event::Trade { .., liquidation: Some(..) }` (Part 2, Decision 2). The lowering lowers the trade first, then builds the `Liquidation` from the lowered `Trade`, so its `Trade ID`, `Instrument ID` and `Source ID` match by construction (Part 3, Decision 7). The pipeline packs the two with `ChannelEgress::push_pair`, `Trade` first, on every feed of the shard that carries the trade (Part 1, Decision 6). #259 builds the whole path for top-of-book and market-by-price. #262 adds market-by-order by the same rule.

A liquidation on a trade whose `trade_id` is `None` is sent, with `Trade ID` 0, right after its trade in one datagram. The codec does not refuse it. None of the five refusal reasons fits, since each sends the operator to a different fix (`dz-publisher-lowering/src/error.rs:12-23`). The wire is silent (open question 2).

### One batch boundary

- **The method** is Part 2's: `EventSink::batch_boundary(batch_id: Option<u64>, batch_ts_ns: u64)`, defaulted, built by #260.
- **Scope.** It closes everything the adapter emitted since its previous boundary, on every instrument and every shard. It is channel-wide, so it goes on every shard's depth feed: market-by-price or market-by-order, whichever the shard carries (Part 3, Decision 4). Top-of-book does not carry `0x13` (`rust/codec/dz-edge-tob/src/lib.rs:35-44`).
- **`Batch ID` rises within the era** (`market-by-order/spec.md:471`). Each depth feed's `FeedPipeline` keeps the last `Batch ID` it sent, beside its mktdata sequencer, one per channel instance. It resets only with the era, and the era is the process (Part 3, Decision 11), so a restart starts again at 1.
- **`None`.** The boundary gets the channel's last ID plus one, and 1 first.
- **`Some(id)`.** Truncated to its low 32 bits, as the wire asks of a venue that numbers batches by block (`:471`), and sent when those bits are greater than the last ID the channel sent in the era. Otherwise the boundary gets the last ID plus one, and the publisher counts the substitution (`Publisher::batch_ids_replaced`, a line in the exit report). That covers a stated ID that falls, and the one point where a block number's low bits wrap. So `None`, `Some(100)`, `None` give 1, 100, 101; `Some(100)`, `Some(50)` give 100, 101; and `Some(2^32 + 5)`, `Some(2^32 + 100)`, `Some(2^33 + 3)` give 5, 100, 101. The checker grades a falling ID (`BATCH.ID_MONOTONIC`, `tools/conformance/engine/mbo.go:26`).
- **No boundary is dropped.** Refusing one would drop the batch's one atomicity mark to protect its number.
- **One lowering function.** `dz_publisher_lowering::lower_batch_boundary` serves both depth feeds (#261). It takes the low 32 bits. The runtime has already picked the ID, so the lowering's truncation changes nothing.
- **Who sends what.** #262 builds the sending on both depth feeds, and the per-channel series. Market-by-price requires the boundary of a batching publisher (`market-by-price/spec.md:511`, `:828`), and the workspace sends it on neither feed today.

### One signal for a channel-wide loss

`EventSink::desynchronised(instrument, reason)` names one instrument (`dz-adapter-core/src/sink.rs:229`), so it cannot state that the whole book is gone. #260 adds a defaulted `EventSink::book_lost(reason: Desync)` and writes it out on every forwarder that forwards `batch_boundary` (Part 2, Decision 8). #262 gives the publisher its override: it records `Inconsistency::BookLost`, the next tick exits through the consistency guard, and the supervisor's restart begins a new era (Part 3, Decision 11).

### Who supplies each field of an order snapshot

| Field | Supplied by | From |
|---|---|---|
| The orders | the adapter | `snapshot_orders`, one `RestingOrder` per call, each resting order once |
| `Anchor Seq` | the runtime | `FeedPipeline::capture_anchor`: the last mktdata datagram sent (Part 3, Decision 6) |
| `Snapshot ID` | the lowering | one counter per `OrderLowering`, from 1 (Part 3, "`Snapshot ID`") |
| `Last Instrument Seq` | the lowering | the order feed's own series, read at open |
| `Total Orders` | the framer | the orders it wrote |
| `Timestamp` | the runtime | its clock at capture |

### Names

Part 2 owns the boundary's names, and Part 3 uses them: `Adapter::snapshot_orders`, `OrderSnapshotSink::order(&mut self, order: RestingOrder<'_>)`, `EventSink::batch_boundary`, `EventSink::book_lost`. Part 1 owns the codec's: `OrderAdd`, `OrderCancel`, `OrderExecute`, `SnapshotBegin`, `SnapshotOrder`, `Liquidation`. Where a boundary type and a codec type share a name (`Side`, `OrderFlags`, `CancelReason`, `ExecFlags`, `Liquidation`, `LiquidatedSide`, `LiquidationMethod`), they are two types in two crates. The boundary's are Rust `enum`s and `bool`s. The codec's are newtypes over the wire byte. The lowering maps one to the other through exhaustive `const fn`s and the codec's constants (Part 3, "Flags, reasons and the aggressor"). `dz-adapter-core/tests/wire_vocabularies.rs` holds each boundary type to the codec's `ALL` table (Part 2, "The vocabulary tests").

### One series per feed, one era per process

`Per-Instrument Seq` is one series per instrument per market-by-order channel instance. Only `OrderAdd`, `OrderCancel` and `OrderExecute` stamp it (Part 1, "Sequences on the wire"; Part 3, Decision 3). Each depth lowering owns its own series, and they never meet. The era is the process: `Reset Count` changes only with a restart, which builds new lowerings, new pipelines and new batch counters.

### Absent values

Part 1's table, "Absent values on the wire", is the one table. The lowering writes it: `None` and `Unknown` to `0`, a missing mark price to `0`, a missing liquidated account to twenty zero bytes, an unknown method to `0xFF`. Where the wire states no absent value, the design writes `0` and asks the wire spec (open questions 5 to 7).

### Labels before the send path

`ChannelEgress::push` takes an `EgressMessageType` for every message (`dz-publisher-egress/src/egress.rs:196-202`). So `Liquidation` gets its label in #259, and the five order messages get theirs in #264, which lands before #262.

### The recorder counts what it does not decode

The recorder's wire walk dispatches on the Type ID alone (`rust/recorder/dz-recorder-relower/src/wire.rs:402-480`). In this design it decodes no order message and no `Liquidation`. It counts them (`unknown_type`, and `undecodable` for the 36-byte `SnapshotBegin`), and the re-lowering counts order events as `events_not_lowerable`. #261 pins that over codec-built datagrams, and #265 over a recording. Decoding and re-lowering them is a follow-up.

## Out of scope

- The subscriber side: Go decoders, book-builders and the demo. Go changes are test files and the golden manifest only. No Go parser gains a `Liquidation` decoder.
- `OrderModify`. The wire has none at `3.4.0` (`market-by-order/spec.md:806`).
- A dedupe rule that lets order events cross the threaded queue.
- Two depth feeds on one shard, and a batch boundary scoped to one shard.
- An in-process `Reset Count` change.
- Order snapshots over the UDS record encoding, which carries no snapshot of either grain.
- The fixes to market-by-price's anchor and reset pause, and the recorder's re-lowering of market-by-order. They are follow-ups, listed at the end.

## Open questions for the wire spec

The code does not wait on any of these. Each states what this design does meanwhile.

1. **`Liquidation` is missing from two port tables.** `top-of-book/spec.md:59` and `market-by-order/spec.md:63` leave it off the `mktdata` row; their message tables put it there (`top-of-book/spec.md:125`, `market-by-order/spec.md:164`), as `market-by-price/spec.md:65` does. The design follows the message tables.
2. **A `Liquidation` for a `Trade` whose `Trade ID` is `0`.** `Trade ID` may be `0` "if unavailable" (`top-of-book/spec.md:286`), and subscribers join on it (`:315`). The design sends it, right after its trade.
3. **Order within the datagram.** The rule that the pair shares one datagram (`top-of-book/spec.md:315`) does not say the `Liquidation` follows its `Trade`. The design places it right after. A subscriber should not rely on that unless the spec says so.
4. **`Liquidation Flags` bits 2 to 7 and unlisted `Method` values** (`top-of-book/spec.md:322-323`): reserved, zero, ignored? The codec writes 0, keeps them on decode, and calls only an unlisted `Method` a defect.
5. **No absent value for `Mark Price`, `Liquidated User`, or the liquidated side** (`top-of-book/spec.md:322`, `:325-326`).
6. **No absent value for the order timestamps or `Batch Time`** (`market-by-order/spec.md:333`, `:384`, `:446`, `:472`, `:541`). Is `0` "unknown"? The Go parser's record writer already reads a `0` time as absent (`go/marketbyorder-parser/marketbyorder.go:330-337`).
7. **Flags cannot say "unknown".** `Order Flags` `0` claims each flag is clear (`market-by-order/spec.md:338-349`); `Exec Flags` bit 1 `0` claims no self-match (`:457`).
8. **`Side` outside 0 and 1, `Aggressor Side` outside 0 to 2.** Cancel Reason and Reset Reason say receivers accept any `u8` (`:401`, `:507`); `Side` (`:329`, `:538`) and `Aggressor Side` (`:441`) say nothing. The codec decodes them and the push refuses them.
9. **`Per-Instrument Seq` at `u32::MAX` within an era.** Widening is a future break (`:812`), but the spec does not say what a publisher does when the series runs out. Market-by-price's series saturates (`dz-publisher-lowering/src/seq.rs:62-69`). Market-by-order's refuses the delta, and the process ends so that the restart bumps `Reset Count` (Part 3, Decision 3, item 8). Bumping `Reset Count` is the likely answer.
10. **The snapshot flag bit.** Market-by-price makes header `Flags` bit 0 normative on the snapshot port (`market-by-price/spec.md:116`); market-by-order only defines it (`market-by-order/spec.md:112`). The builder sets it for every snapshot-port message.
11. **`Batch ID` past `2^32`, and "monotonically increasing".** "SHOULD be the block number truncated to `u32`" and "monotonically increasing within the current `Reset Count` era" (`:471`) disagree once a block number passes `2^32`. Is "increasing" strict? The design sends the low 32 bits while they rise strictly, and replaces any other stated ID, including one whose low bits wrapped, with the channel's last ID plus one ("One batch boundary").
12. **`Batch ID` across redundant paths.** Is it minted per channel instance, or must redundant instances agree? The per-instance table (`:130-137`) omits it.
13. **A batch with no delta for a channel.** Does it still owe that channel a `BatchBoundary`, and may a boundary close an empty batch (`:464`; `market-by-price/spec.md:511`)? The design sends one on every depth channel.
14. **An anchor inside a batch** (`:464`, `:584-586`). The design allows it: a capture may land between two payloads of one batch.
15. **An anchor before the first datagram.** No `Anchor Seq` means "before datagram 0" (`:584-586`). The design sends a `Heartbeat` first.
16. **The recovery anchor, exact or at least.** Market-by-order tells a subscriber to expect `Anchor Seq == S'` (`:492`, `:681`); market-by-price accepts `S'` or newer (`market-by-price/spec.md:794`), so a lost recovery heals at the next periodic snapshot. The design sends exactly `S'`.
17. **A replayed delta at or below `Last Instrument Seq` during cold start.** Market-by-order discards the book (`:651`); market-by-price drops the duplicate (`market-by-price/spec.md:731`).
18. **`SnapshotOrder` order.** Does the order of `SnapshotOrder`s carry queue priority (`:529-543`)?
19. **A `Trade` and its executions.** On `mktdata`, does the `Trade` come before or after the `OrderExecute`s that share its `Trade ID` (`:251`, `:405`)? The design keeps the adapter's order.
20. **`Order ID` reuse.** May an `OrderAdd` reuse the `Order ID` of an order cancelled earlier in the era, as a modify in place would want? "MUST be unique" (`:332`) does not say over what span.

## Part 1. The codec

Implements #250 item 1 and the wire half of item 5. Built by #258, and the codec tasks of #259.

### The need

`rust/codec/` has four crates and none encodes an order message. `BatchBoundary` has no Rust type. `dz-edge-tob` lists `Liquidation` (`0x08`) in `CARRIES` with a note that no type encodes it (`rust/codec/dz-edge-tob/src/lib.rs:30-34`, `:42`). `dz-edge-mbp` lists it too (`rust/codec/dz-edge-mbp/src/lib.rs:147`). No golden vector exists for any order message, for `BatchBoundary`, for `InstrumentReset` or for `Liquidation`.

This part settles where each shared message lives, what an encoder may state, how the wire states a missing value, and the sequencing rules the lowering keeps.

### What the three specifications share, byte for byte

| Type ID | Message | Market-by-order | Market-by-price | Top-of-book | Verdict |
|---|---|---|---|---|---|
| `0x04` | `Trade`, 52 | `market-by-order/spec.md:160`, `:255-266` | `market-by-price/spec.md:174` | `top-of-book/spec.md:278-287` | Identical. One type, `dz_edge_tob::Trade` (`rust/codec/dz-edge-tob/src/trade.rs:15-27`). |
| `0x08` | `Liquidation`, 48 | `market-by-order/spec.md:164`, layout by reference | `market-by-price/spec.md:318-331` | `top-of-book/spec.md:313-326` | Identical. One type, new, in `dz-edge-tob`. |
| `0x13` | `BatchBoundary`, 16 | `market-by-order/spec.md:468-472` | `market-by-price/spec.md:517-521` | not carried | Identical layout. When it is owed differs (MAY at `market-by-order/spec.md:462`, MUST at `market-by-price/spec.md:511`), which is not a codec matter. |
| `0x14` | `InstrumentReset`, 28 | `market-by-order/spec.md:480-487`, Reset Reason `:499-507` | `market-by-price/spec.md:529-556`; `:181` says byte-identical | not carried | Identical, reason table included. |
| `0x20` | `SnapshotBegin` | 36 bytes, `market-by-order/spec.md:513-521` | 40 bytes, `market-by-price/spec.md:562-570` | not carried | **Not identical.** Bytes 0 to 35 match, with `Total Orders` read as `Total Levels`; market-by-price appends `Depth Bound` at 36 (`market-by-price/spec.md:573`). Two types. |
| `0x22` | `SnapshotEnd`, 20 | `market-by-order/spec.md:549-554` | `market-by-price/spec.md:610-615`, `:183` | not carried | Identical. |
| `0x21` | `SnapshotOrder`, 44 | `market-by-order/spec.md:533-543` | not carried; `0x42 SnapshotLevel` differs (`market-by-price/spec.md:198`) | not carried | Market-by-order only. |
| `0x10`-`0x12` | `OrderAdd`, `OrderCancel`, `OrderExecute` | `market-by-order/spec.md:324-336`, `:375-384`, `:436-448` | not carried | not carried | Market-by-order only. |

`InstrumentReset` and `SnapshotEnd` are in `dz-edge-mbp` today (`rust/codec/dz-edge-mbp/src/instrument_reset.rs:47-56`, `snapshot.rs:146-150`). The `InstrumentReset` code already says it is the market-by-order feed's `0x14` (`instrument_reset.rs:101-102`). The approved crates design put `BatchBoundary`, `InstrumentReset` and `SnapshotEnd` in `dz-edge-core` and split `SnapshotBegin` across the two depth crates (`docs/superpowers/specs/2026-08-26-edge-publisher-crates-design.md:149-159`). The market-by-price pull request put the two it needed in its own crate instead.

### Decision 1: the depth feeds' shared payloads live in `dz-edge-core`

`BatchBoundary` (new), `InstrumentReset` and `SnapshotEnd` move to `dz-edge-core`, as the crates design says, each in its own module: `batch_boundary.rs`, `instrument_reset.rs`, `snapshot_end.rs`. `InstrumentReset` keeps its fields, `reason: u8`, the `RESET_*` constants and `anchored_at` (`instrument_reset.rs:3-12`, `:69-81`). `dz-edge-mbp` and `dz-edge-mbo` both re-export the three from their crate roots:

```rust
pub use dz_edge_core::{
    BatchBoundary, InstrumentReset, SnapshotEnd, RESET_OTHER, RESET_PUBLISHER_INCONSISTENCY,
    RESET_UNSPECIFIED, RESET_UPSTREAM_GAP, RESET_VENUE_RESYNC,
};
```

So `dz_edge_mbp::InstrumentReset`, `dz_edge_mbo::InstrumentReset` and `dz_edge_core::InstrumentReset` are one type. Every current import keeps compiling: `rust/publisher/dz-publisher-runtime/src/pipeline.rs:53`, `rust/publisher/dz-publisher-lowering/src/snapshot.rs:4`, `rust/recorder/dz-recorder-relower/src/wire.rs:19`, `rust/publisher/dz-publisher-metrics/src/labels.rs:653`.

`dz-edge-core` still constrains no feed's Type IDs: whether a feed carries one of these is its `CARRIES` table's answer. Top-of-book's table lacks `0x13`, `0x14` and `0x22` (`rust/codec/dz-edge-tob/src/lib.rs:35-44`), so the builder refuses them in a top-of-book datagram (`rust/codec/dz-edge-core/src/datagram.rs:253-258`).

Rejected:

- **Leave them in `dz-edge-mbp` and have `dz-edge-mbo` depend on it.** Ownership would follow the order the crates were written, not the specifications, and `BatchBoundary` would need an arbitrary home.
- **A fifth crate for depth payloads.** One crate per feed specification is the codec rule, because the specifications version independently (`2026-08-26-edge-publisher-crates-design.md:144-145`). Three messages do not earn a crate.
- **Define them again in `dz-edge-mbo`.** Two definitions of one layout is the drift the codec exists to prevent (`rust/codec/dz-edge-mbp/README.md:9-10`).
- **Re-export `Trade` and `Liquidation` the same way.** They live in a feed crate, and re-exporting them would make `dz-edge-mbo` depend on `dz-edge-tob`. `dz-edge-mbp` does not re-export `Trade` either (`rust/codec/dz-edge-mbp/src/lib.rs:10-14`).

### Decision 2: a feed states the size of each Type ID it carries

`CARRIES` checks Type IDs only (`rust/codec/dz-edge-core/src/feed.rs:33-42`), and two specifications give `0x20` two sizes. `dz_edge_mbp::SnapshotBegin` (40 bytes, `snapshot.rs:37-40`) would push into a market-by-order datagram unrefused. The Go market-by-order decoder requires a 32-byte body (`go/marketbyorder-parser/marketbyorder_wire.go:443-447`) and would fail the datagram. The mistake is one `use` line away.

`Feed` gains a defaulted associated constant:

```rust
/// The Size column of the same message table: the size of each Type ID in
/// `CARRIES`, for a feed that shares a Type ID with another feed in the family
/// at another size. Empty, the default, means the builder checks the Type ID
/// only.
const SIZES: &'static [(u8, usize)] = &[];
```

`DatagramBuilder::push` checks it after `carries` and before `validate` (`datagram.rs:253-261`). A listed Type ID at another `M::SIZE` is refused:

```rust
/// This feed carries the Type ID at another size: the message is another
/// feed's layout under a shared number.
#[error("the {feed} feed carries message type {type_id:#04x} at {carried} bytes, not {size}")]
NotCarriedAtSize { feed: &'static str, type_id: u8, size: usize, carried: usize },
```

`dz-publisher-egress` maps it to the existing `EgressErrorReason::NotCarriedByFeed` (`rust/publisher/dz-publisher-egress/src/error.rs:212`), so no label value appears. `MarketByPrice` and `MarketByOrder` state `SIZES` for their whole tables, and a test in each crate holds the keys equal to `CARRIES`. `TopOfBook` and the test feeds leave it empty.

Rejected: **`CARRIES` becomes `(type, size)` pairs.** Every `Feed` implementation would change, eight of them test feeds (`rust/codec/dz-edge-core/tests/datagram.rs:10`, `:25`, `walk.rs:9`, `channel.rs:8`, `rust/codec/dz-edge-refdata/tests/wire_layout.rs:14`, `rust/publisher/dz-publisher-egress/tests/common/mod.rs:81`, `:96`, `:111`), for a check that matters on two feeds. Rejected too: **naming the market-by-order type `OrderSnapshotBegin`.** The codec names types after the specification, and a name does not stop the wrong import.

### Decision 3: the `dz-edge-mbo` crate

`rust/codec/dz-edge-mbo/`, a workspace member after `dz-edge-mbp` in `rust/Cargo.toml:4-7`. It depends on `dz-edge-core` only, as `dz-edge-mbp` does (`rust/codec/dz-edge-mbp/Cargo.toml:10-11`). Dev-dependencies: `dz-edge-tob` (a `Trade` and a `Liquidation` in this feed's datagrams, the aggressor table), `dz-edge-mbp` (the 40-byte `SnapshotBegin` refused, the side table), `dz-edge-refdata` (`InstrumentDefinition` pushed, `StrikeInterval` refused), and `serde_json` for the manifest.

```rust
/// Datagram delimiter for the market-by-order feed.
pub const MAGIC_MBO: u16 = 0x4444;

pub struct MarketByOrder;

impl dz_edge_core::Feed for MarketByOrder {
    const MAGIC: u16 = MAGIC_MBO;
    const NAME: &'static str = "market-by-order";
    const CARRIES: &'static [u8] = &[
        0x01, 0x02, 0x04, 0x06, 0x07, 0x08, 0x10, 0x11, 0x12, 0x13, 0x14, 0x20, 0x21, 0x22,
    ];
    const SIZES: &'static [(u8, usize)] = &[
        (0x01, 16), (0x02, 130), (0x04, 52), (0x06, 12), (0x07, 24), (0x08, 48), (0x10, 52),
        (0x11, 32), (0x12, 56), (0x13, 16), (0x14, 28), (0x20, 36), (0x21, 44), (0x22, 20),
    ];
}
```

Transcribed from `market-by-order/spec.md:155-172`. `0x03` is absent because the spec reserves it against cross-decoding (`:159`), and `0x05` is absent (`:161`). `0x09` is absent because this feed reserves it and does not carry `StrikeInterval` (`:178`), unlike market-by-price (`rust/codec/dz-edge-mbp/src/lib.rs:148`). The magic is the Go decoder's (`go/marketbyorder-parser/marketbyorder_wire.go:15`) and the spec's (`market-by-order/spec.md:93`).

**Modules**, one per message as in `dz-edge-mbp` (`rust/codec/dz-edge-mbp/src/lib.rs:29-32`): `order_add.rs`, `order_cancel.rs`, `order_execute.rs`, `snapshot.rs` (`SnapshotBegin`, `SnapshotOrder`), and `vocabulary.rs` for Decision 4. The private helpers `check_header`, `u32_at`, `u64_at` and `i64_at` follow `rust/codec/dz-edge-mbp/src/lib.rs:73-117`.

**The messages.** Each implements `AppMessage` with the Type ID, size and port role of the spec's table, an empty `stamp_channel_id` (none carries a redundant `Channel ID`), and `decode(buf) -> Result<Self, DecodeError>`. Field names follow `dz-edge-mbp`: `_raw` for scaled integers, `_ns` for times.

| Message | Type, size, role | Fields at their offsets |
|---|---|---|
| `OrderAdd` | `0x10`, 52, mktdata | 4 `instrument_id: u32`, 8 `source_id: u16`, 10 `side: Side`, 11 `order_flags: OrderFlags`, 12 `per_instrument_seq: u32`, 16 `order_id: u64`, 24 `enter_timestamp_ns: u64`, 32 `price_raw: i64`, 40 `qty_raw: u64`, 48 reserved 4 |
| `OrderCancel` | `0x11`, 32, mktdata | 4 `instrument_id`, 8 `source_id`, 10 `reason: CancelReason`, 11 reserved 1, 12 `per_instrument_seq`, 16 `order_id`, 24 `timestamp_ns` |
| `OrderExecute` | `0x12`, 56, mktdata | 4 `instrument_id`, 8 `source_id`, 10 `aggressor: Aggressor`, 11 `exec_flags: ExecFlags`, 12 `per_instrument_seq`, 16 `order_id`, 24 `trade_id: u64`, 32 `timestamp_ns`, 40 `exec_price_raw: i64`, 48 `exec_qty_raw: u64` |
| `SnapshotBegin` | `0x20`, 36, snapshot | 4 `instrument_id`, 8 `anchor_seq: u64`, 16 `total_orders: u32`, 20 `snapshot_id: u32`, 24 `last_instrument_seq: u32`, 28 `timestamp_ns` |
| `SnapshotOrder` | `0x21`, 44, snapshot | 4 `snapshot_id`, 8 `order_id`, 16 `side: Side`, 17 `order_flags: OrderFlags`, 18 reserved 2, 20 `enter_timestamp_ns`, 28 `price_raw`, 36 `qty_raw` |
| `BatchBoundary` (core) | `0x13`, 16, mktdata | 4 `batch_id: u32`, 8 `batch_time_ns: u64` |
| `InstrumentReset` (core) | `0x14`, 28, mktdata | unchanged: 4 `instrument_id`, 8 `reason: u8`, 9 reserved 3, 12 `new_anchor_seq`, 20 `timestamp_ns` |
| `SnapshotEnd` (core) | `0x22`, 20, snapshot | unchanged: 4 `instrument_id`, 8 `anchor_seq`, 16 `snapshot_id` |

Offsets are from `market-by-order/spec.md:324-336`, `:375-384`, `:436-448`, `:468-472`, `:480-487`, `:513-521`, `:533-543` and `:549-554`. The snapshot flag in the message header is the builder's, set from the port role (`datagram.rs:262-267`, `:344-346`).

**`InstrumentReset` keeps `reason: u8`.** #258 does not list Reset Reason among the typed fields, and typing it would break the lowering's constructors.

### Decision 4: typed value sets

The five value sets #258 names are types an encoder can only name from the spec's table. Each is a newtype over its wire byte with a private field:

```rust
/// `OrderCancel`'s `Reason` (`market-by-order/spec.md:390-401`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CancelReason(u8);

impl CancelReason {
    pub const UNKNOWN: Self = Self(0);
    pub const USER_CANCEL: Self = Self(1);
    pub const VENUE_EXPIRE: Self = Self(2);
    pub const SELF_TRADE: Self = Self(3);
    pub const MARGIN: Self = Self(4);
    pub const RISK_LIMIT: Self = Self(5);
    pub const SIBLING_FILLED: Self = Self(6);
    pub const OTHER: Self = Self(255);
    /// Every value the table assigns, for a mirror to be held to.
    pub const ALL: [Self; 8] = [/* the eight above */];

    /// The table's value for this byte, or `None` for a byte it does not
    /// assign. The only public way to build one from a byte.
    pub const fn assigned(byte: u8) -> Option<Self>;
    pub const fn get(self) -> u8;
    pub const fn is_assigned(self) -> bool;
    /// What a subscriber acts on: an unassigned byte reads as `UNKNOWN`
    /// (`market-by-order/spec.md:401`).
    pub const fn or_unknown(self) -> Self;
}
```

| Type | Field | Values | Spec |
|---|---|---|---|
| `Side` | `OrderAdd` and `SnapshotOrder` `Side` | `BID` 0, `ASK` 1 | `market-by-order/spec.md:329`, `:538` |
| `Aggressor` | `OrderExecute` `Aggressor Side` | `UNKNOWN` 0, `BUY` 1, `SELL` 2 | `:441` |
| `CancelReason` | `OrderCancel` `Reason` | 0 to 6, 255 | `:390-401` |
| `OrderFlags` | `OrderAdd`, `SnapshotOrder` `Order Flags` | `POST_ONLY` bit 0, `REDUCE_ONLY` 1, `HIDDEN` 2, `STOP` 3, `TWAP_CHILD` 4; bits 5 to 7 reserved | `:338-349`, `:539` |
| `ExecFlags` | `OrderExecute` `Exec Flags` | `FULL_FILL` bit 0, `SELF_MATCH` 1; bits 2 to 7 reserved | `:452-458` |

The two flag types have `NONE`, the named bits, `ALL`, `BitOr`, `contains`, `get`, and `reserved_bits`. No public constructor sets a reserved bit.

`Side` and `Aggressor` are separate on purpose. `Side` numbers Bid from 0. `Aggressor` numbers Buy from 1 and gives 0 to Unknown. A `Side::BID` written into the aggressor field would read as Unknown, and both are `u8` on the wire. Tests hold `Side` to `dz_edge_mbp::SIDE_BID` and `SIDE_ASK` (`rust/codec/dz-edge-mbp/src/lib.rs:53-55`) and `Aggressor` to `dz_edge_tob::AGGRESSOR_*` (`rust/codec/dz-edge-tob/src/trade.rs:3-5`), so a trade and its executions state the aggressor with one table.

Why a newtype and not a Rust `enum`:

- **A decoder must keep bytes outside the table.** Receivers accept any `u8` for Cancel Reason, and new values may come without a Schema Version bump (`market-by-order/spec.md:401`, `:805`). Reserved flag bits are for receivers to ignore (`:347`, `:458`). The recorder decodes what a publisher sent (`rust/recorder/dz-recorder-relower/src/wire.rs:402-480`), and the codec's rule is that a decoder does not hide that (`rust/codec/dz-edge-refdata/src/strike_interval.rs:112-118`).
- **An `enum` that can hold any byte needs a catch-all variant**, and an encoder could then name it.
- With the newtype, an authored value comes only from a constant or `assigned`. A decoded one may carry an unassigned byte, and Decision 5 refuses it at the push. No path puts a value outside the table on the wire.

`ALL` exists for the boundary. `dz-adapter-core` depends on nothing but `thiserror` (`rust/adapter/dz-adapter-core/Cargo.toml:10-14`) and mirrors the codec's value sets, held to them by `tests/wire_vocabularies.rs` (`:100-118`). `ALL` lets that test check coverage both ways.

The codec's other value sets stay bare `u8` with constants, as in `dz-edge-tob` and `dz-edge-mbp`. Changing `Trade::aggressor_side` would break every caller for no wire change.

### Decision 5: encode, decode, reserved bytes and defects

The codec follows the `StrikeInterval` pattern (`rust/codec/dz-edge-refdata/src/strike_interval.rs:65-105`, `:169-177`):

- **`encode_into`** writes every field and writes zero to every reserved byte: `OrderAdd` 48 to 51, `OrderCancel` 11, `SnapshotOrder` 18 to 19, `InstrumentReset` 9 to 11 (already, `instrument_reset.rs:96`). It writes zero over old bytes, since a caller may reuse a scratch buffer (`rust/codec/dz-edge-core/src/message.rs:37-44`).
- **`decode`** refuses only framing: a short buffer, another Type ID, a declared length that is not this size (`rust/codec/dz-edge-mbp/src/lib.rs:73-91`). It ignores reserved bytes and keeps every enumerated byte as sent.
- **`defect(&self) -> Option<&'static str>`** names a publisher rule the fields break. **`AppMessage::validate`** refuses what `defect` names, so the builder rejects it at the push (`datagram.rs:259-261`) with `EncodeError::MalformedMessage`.

| Message | Defect | Spec |
|---|---|---|
| `OrderAdd`, `SnapshotOrder` | `Side` is not 0 or 1 | `market-by-order/spec.md:329`, `:538` |
| `OrderAdd`, `SnapshotOrder` | an `Order Flags` bit 5 to 7 is set | `:347` |
| `OrderCancel` | `Reason` is not in the `3.4.0` table | `:390-399` |
| `OrderExecute` | `Aggressor Side` is not 0, 1 or 2 | `:441` |
| `OrderExecute` | an `Exec Flags` bit 2 to 7 is set | `:458` |
| `OrderAdd`, `OrderCancel`, `OrderExecute` | `Per-Instrument Seq` is 0 | `:574`: the first delta of an era is 1 and each adds exactly 1, so 0 is never stamped |

**"Reserved bytes checked" therefore means: written as zero by the encoder, and pinned by a test that encodes into a buffer filled with `0xFF`.** It does not mean a decoder refuses a non-zero reserved byte. That would break the spec's "receivers MUST ignore" (`:347`, `:458`) and hide a message from the recorder.

The `Per-Instrument Seq` check guards the lowering: a delta built without its number is refused at the push, not sent as a gap every subscriber reads as loss.

### Absent values on the wire

How the wire states that a value is missing. Fields not listed have no absent value: the venue supplies them or the publisher derives them.

| Message | Field | Absent value | Spec |
|---|---|---|---|
| `OrderCancel` | `Reason` | `0`, Unknown, "No reason available" | `market-by-order/spec.md:392` |
| `OrderExecute` | `Aggressor Side` | `0`, Unknown | `:441` |
| `OrderExecute` | `Trade ID` | `0`: "this publisher does not group executions into trades" | `:445` |
| `Trade` | `Aggressor Side` | `0`, Unknown | `top-of-book/spec.md:281` |
| `Trade` | `Trade Flags` | `0`, "not applicable" | `:282` |
| `Trade` | `Trade ID` | `0`, "unavailable" | `:286` |
| `Trade` | `Cumulative Volume` | `0`, "unavailable" | `:287` |
| `Liquidation` | `Method` | `0xFF`, unknown | `:323` |
| `InstrumentReset` | `Reason` | `0`, Unspecified | `market-by-order/spec.md:501` |
| `SnapshotBegin` | `Last Instrument Seq` | `0`: no delta for this instrument this era. A value the publisher derives, not an absence | `:520` |

Fields with **no stated absent value**, carried as plain values with no constant:

- `Order ID` on every order message. It is required and "MUST be unique per `(channel_id, instrument_id)` within the current `Reset Count` era" (`:332`). A venue without order identifiers cannot publish this feed.
- `Side` on `OrderAdd` and `SnapshotOrder`: two values, no Unknown (`:329`, `:538`).
- `Price`, `Quantity`, `Exec Price`, `Exec Quantity`.
- `Enter Timestamp` (`:333`, `:541`), the `Timestamp` of `OrderCancel` and `OrderExecute` (`:384`, `:446`), and `Batch Time` (`:472`).
- `Order Flags` and `Exec Flags`. `0` says each flag is clear (`:338-349`, `:452-458`).
- `Liquidation`'s `Mark Price`, `Liquidated User`, and the liquidated-side bit (`top-of-book/spec.md:322`, `:325-326`).

The codec names the absent values where they exist: `CancelReason::UNKNOWN`, `Aggressor::UNKNOWN`, `LiquidationMethod::UNKNOWN`, and `OrderExecute::UNGROUPED: u64 = 0` for `Trade ID`. Fields stay wire-shaped (`trade_id: u64`), as `dz-edge-mbp` keeps `order_count: u16` with `U16_UNAVAILABLE` (`rust/codec/dz-edge-mbp/src/lib.rs:63`, `snapshot.rs:92-93`). Turning an `Option` from the boundary into these values is the lowering's job.

### Decision 6: `Liquidation` (`0x08`)

**What the spec says.** A `Liquidation` annotates a `Trade` that resulted from a forced liquidation or auto-deleveraging (ADL), and carries no size or price of its own. A publisher that emits one MUST put it in the same datagram as the `Trade` it annotates, and subscribers join the two on `Trade ID` (`top-of-book/spec.md:315`). Market-by-price restates the rule (`market-by-price/spec.md:320`). Market-by-order puts it in the same datagram as its `Trade` too, and says it is byte-identical (`market-by-order/spec.md:164`, `:178`). The spec does **not** require the `Liquidation` to follow its `Trade`, to be adjacent to it, or to be absent when the `Trade ID` is `0`. Compare `StrikeInterval`, which must come "immediately after" its definition (`top-of-book/spec.md:332`).

**One type, in `dz-edge-tob`**, `liquidation.rs`:

```rust
pub const LIQUIDATED_USER_LEN: usize = 20;

/// `0x08 Liquidation` (48 bytes). Annotates one forced `Trade`.
pub struct Liquidation {
    pub instrument_id: u32,           // 4
    pub source_id: u16,               // 8
    pub flags: LiquidationFlags,      // 10
    pub method: LiquidationMethod,    // 11
    pub trade_id: u64,                // 12
    pub mark_price: i64,              // 20
    pub liquidated_user: [u8; LIQUIDATED_USER_LEN], // 28
}

/// Bit 0 is the liquidated side; bit 1 is ADL.
pub struct LiquidationFlags(u8);
impl LiquidationFlags {
    pub const fn new(side: LiquidatedSide, adl: bool) -> Self;
    pub const fn liquidated_side(self) -> LiquidatedSide;
    pub const fn is_adl(self) -> bool;
    pub const fn get(self) -> u8;
}

/// Bit 0: `0` long liquidated, `1` short liquidated. Every value of the bit is
/// assigned, so a plain `enum` holds any byte's reading.
pub enum LiquidatedSide { Long, Short }

/// `MARKET` 0, `BACKSTOP` 1, `UNKNOWN` 0xFF, with `ALL` and `assigned`, as in
/// Decision 4.
pub struct LiquidationMethod(u8);

impl Liquidation {
    /// Whether this annotates `trade`: the same `Trade ID`, which is the
    /// spec's join key, and the same `Instrument ID` and `Source ID`.
    pub const fn annotates(&self, trade: &Trade) -> bool;
    /// `Method` outside its table.
    pub const fn defect(&self) -> Option<&'static str>;
}
```

`PORT_ROLES` is `[Mktdata]`, from every message table (`top-of-book/spec.md:125`, `market-by-price/spec.md:178`, `market-by-order/spec.md:164`). Field names follow `Trade`'s (`mark_price` beside `trade_price`, `trade.rs:21`). Decode keeps the flags byte whole, and `defect` does not name bits 2 to 7, because the spec does not reserve them (open question 4). The encoder can only set bits 0 and 1.

`0x08` is already in top-of-book's table (`rust/codec/dz-edge-tob/src/lib.rs:42`) and market-by-price's (`rust/codec/dz-edge-mbp/src/lib.rs:147`), and it is in market-by-order's above. One `dz_edge_tob::Liquidation` serves all three, as one `Trade` does (`rust/publisher/dz-publisher-runtime/src/publisher.rs:30-38`). The comment at `dz-edge-tob/src/lib.rs:30-34` goes.

**Keeping the pair in one datagram** is not a property of one message, so `validate` cannot hold it. `DatagramBuilder::push_pair` does: both go in, or neither and the builder is unchanged (`rust/codec/dz-edge-core/src/datagram.rs:290-303`). `ChannelEgress::push_pair` moves both to a fresh datagram when they do not fit (`rust/publisher/dz-publisher-egress/src/egress.rs:221`). The codec adds no API for it.

### Sequences on the wire

The wire half of #250 item 5. The lowering implements it (Part 3, Decision 3).

**`Per-Instrument Seq`**, a `u32` on `OrderAdd`, `OrderCancel` and `OrderExecute` only (`market-by-order/spec.md:574`):

- One series per instrument per market-by-order channel instance (`:134`, `:574`).
- The first delta of an instrument in an era is `1`. Each next delta of that instrument is exactly one more. No skips (`:574`, `:576`, `:707`).
- It restarts at `1` only when `Reset Count` changes (`:576`, `:707`). A snapshot does not reset it (`:576`). An `InstrumentReset` does not either: `Reset Count` is the only restart (`:576`), and the recovery snapshot states the unchanged series through `Last Instrument Seq` (`:520`, `:721`).
- `Trade`, `Liquidation`, `BatchBoundary`, `InstrumentReset` and `Heartbeat` carry no `Per-Instrument Seq` and do not consume one. Market-by-price says so of `InstrumentReset` (`market-by-price/spec.md:754`); market-by-order's message has no such field (`market-by-order/spec.md:480-487`).
- `SnapshotBegin`'s `Last Instrument Seq` is the last value stamped for the instrument at or before `Anchor Seq`, or `0` if none this era (`:520`, `:721`).
- Market-by-price and market-by-order are separate feeds with separate channel instances, so a process publishing both for one instrument keeps two series.

The lowering keeps such a series for market-by-price today: per instrument, from `1`, never reset by a snapshot, saturating at `u32::MAX` (`rust/publisher/dz-publisher-lowering/src/seq.rs:39-70`).

**Datagram `Sequence Number`**, a `u64` in the datagram header:

- One series per channel instance: per source IP address, channel and destination port (`market-by-order/spec.md:96`, `:132`). The `mktdata`, `refdata` and `snapshot` ports count separately (`:96`, `:566`).
- Each starts at `0` and returns to `0` when `Reset Count` changes, which the three ports share (`:96`, `:99`, `:566`).
- `Anchor Seq` and `New Anchor Seq` are `mktdata` numbers (`:590`). An `InstrumentReset`'s `New Anchor Seq` is the number of the `mktdata` datagram carrying it (`:734`), which `InstrumentReset::anchored_at` exists for (`instrument_reset.rs:58-81`).

The runtime numbers datagrams this way today: a `Sequencer` keyed by `ChannelInstance`, which includes the destination port, in one era per feed (`rust/publisher/dz-publisher-egress/src/sequencer.rs:36-39`, `instance.rs:30-34`, `era.rs:190`). A market-by-order feed registers three instances.

### Decision 7: golden vectors shared with the Go parsers

`testdata/golden/`, beside the existing vectors, each with a `manifest.json` entry (`testdata/golden/README.md:83-121`). One file per message, holding the 4-byte message header and `Flags` as on the wire.

| File | Message | Size | `flags_on_wire` | Rust asserts in | Go reads in | PR |
|---|---|---|---|---|---|---|
| `order-add-v3.bin` | `OrderAdd` | 52 | 0 | `dz-edge-mbo` | `go/marketbyorder-parser` | #258 |
| `order-cancel-v3.bin` | `OrderCancel` | 32 | 0 | `dz-edge-mbo` | `go/marketbyorder-parser` | #258 |
| `order-execute-v3.bin` | `OrderExecute` | 56 | 0 | `dz-edge-mbo` | `go/marketbyorder-parser` | #258 |
| `snapshot-begin-market-by-order-v3.bin` | `SnapshotBegin` | 36 | 1 | `dz-edge-mbo` | `go/marketbyorder-parser` | #258 |
| `snapshot-order-v3.bin` | `SnapshotOrder` | 44 | 1 | `dz-edge-mbo` | `go/marketbyorder-parser` | #258 |
| `batch-boundary-v3.bin` | `BatchBoundary` | 16 | 0 | `dz-edge-mbo` | both depth parsers | #258 |
| `instrument-reset-v3.bin` | `InstrumentReset` | 28 | 0 | `dz-edge-mbo` | both depth parsers | #258 |
| `liquidation-v3.bin` | `Liquidation` | 48 | 0 | `dz-edge-tob` | `go/marketbyprice-parser` | #259 |

**Naming.** A file is named for its message. `snapshot-begin-v3.bin` already names market-by-price's 40-byte layout, so the one Type ID with two layouts adds the feed's `NAME`. `snapshot-end-v3.bin` already serves both feeds (`go/marketbyorder-parser/golden_test.go:217-235`) and is not duplicated.

**Transcribed from the spec tables, not captured from the encoder.** The generator, an `#[ignore]`d test in `dz-edge-mbo` (and `dz-edge-tob` for `Liquidation`), writes each field at the offset the spec's table gives, with its own little-endian writer, and never calls `encode_into`. The encoder is then held to those bytes. That is the stronger guarantee the corpus README names (`testdata/golden/README.md:9-17`, `:37-38`); the market-by-price vectors were taken from the encoder (`:26-35`, `rust/codec/dz-edge-mbp/tests/generate_golden.rs:12-28`). The Go decoders were written independently against the same spec, so they are a second check.

**Canonical values** set every field to a distinct value and join across files: `order-execute-v3.bin` and `liquidation-v3.bin` carry `trade-v3.bin`'s `Trade ID`, `Instrument ID` and `Source ID`, so the three describe one trade, one fill and its annotation. The plan lists the values.

**`liquidated_user`** is 20 raw bytes, and the manifest's `fields` hold integers or strings (`go/internal/golden/golden.go:110-150`). It is a `0x`-prefixed 40-digit lowercase hex string, compared as text on both sides, as `dz-edge-tob`'s manifest check compares text rows (`rust/codec/dz-edge-tob/tests/golden.rs:162-216`).

**Readers.**

- Rust: `dz-edge-mbo/tests/golden.rs` and `dz-edge-tob/tests/golden.rs` assert encoder to bytes, bytes to decoder, file length, the snapshot flag, and `manifest_states` both ways, in the shape of `rust/codec/dz-edge-mbp/tests/golden.rs:121-409`. `on_the_wire` sets `Flags` from `PORT_ROLES` (`:86-118`).
- Go: `go/marketbyorder-parser/golden_test.go` gains a `goldenVectors` entry and a `TestGolden*` case for each of its seven (`:155-237`, `:297-309`); `TestGoldenManifestStatesWhatTheseCasesAssert` covers them unchanged (`:329-353`). `go/marketbyprice-parser/golden_test.go` gains cases for `batch-boundary-v3.bin`, `instrument-reset-v3.bin` and `liquidation-v3.bin` with its existing decoders (`go/marketbyprice-parser/marketbyprice_wire.go:401`, `:420`, `:472`). It names the five market-by-order-only files in `goldenVectorsReadElsewhere` (`golden_test.go:574-576`), or `TestGoldenManifestHasNoVectorNobodyReads` fails (`:582-609`).
- `go/marketbyorder-parser` has no `Liquidation` decoder (`marketbyorder_wire.go:24-38`) and skips `0x08` as unknown (`marketbyorder.go:281-284`); `go/topofbook-parser` has none either. Adding one is subscriber code, out of scope, so the market-by-price parser is `liquidation-v3.bin`'s one Go reader.

**The layout tests**, `rust/codec/dz-edge-mbo/tests/wire_layout.rs` and a `Liquidation` block in `rust/codec/dz-edge-tob/tests/wire_layout.rs`, follow `rust/codec/dz-edge-refdata/tests/wire_layout.rs`: encode a sample with asymmetric values and assert each field at its offset and width, naming the spec's offset and field (`:54-88`). They add the dirty-buffer check of Decision 5, round trips, the three framing refusals, port roles, and an empty `stamp_channel_id`. `BatchBoundary`'s layout test lives in `rust/codec/dz-edge-core/tests/`.

### Docs to update

- `rust/codec/README.md`: the crate table (`:5-10`) gains `dz-edge-mbo` and `Liquidation` on the `dz-edge-tob` row; the `dz-edge-mbp` row names `InstrumentReset`; the `dz-edge-core` row names the three shared depth payloads. "Feed crates and core" (`:14-30`) says core holds the payloads the depth feeds share, and describes `Feed::SIZES`. "Adding a feed" (`:32-38`) adds `SIZES` and the Go `goldenVectorsReadElsewhere` step.
- `rust/codec/dz-edge-mbo/README.md`, new, on the shape of `rust/codec/dz-edge-mbp/README.md`: the message table, where the shared messages live, the value sets, what a decoder keeps and what the push refuses, and how to regenerate the vectors.
- `rust/codec/dz-edge-mbp/README.md:3-10` and `src/lib.rs:10-14`: wrong today (`ManifestSummary` is in `dz-edge-refdata`, and `BatchBoundary` existed nowhere). They now say the three shared payloads live in core and are re-exported here.
- `rust/codec/dz-edge-tob/README.md`: the table gains `Liquidation`.
- `rust/codec/dz-edge-core/src/constants.rs:35-37` and `src/port_role.rs:7-13`: what core defines, and that the snapshot role's messages now come from two crates.
- `rust/publisher/README.md:104`: "Market-by-order support | `dz-edge-mbo`, which does not exist" becomes "the market-by-order boundary, lowering and runtime path | the codec exists; #259 to #265".
- `README.md:41-46` and `RELEASING.md:60`: the crate lists gain `dz-edge-mbo`.
- `testdata/golden/README.md`: provenance (`:9-38`) says the new vectors are transcribed from the tables; "who reads what" (`:73-81`) names the new readers; the Vectors table (`:85-97`) gains eight rows; `:102-104` notes the two new shared files. `manifest.json`'s `spec_revision` names `79b2ed8` for them.
- `go/marketbyorder-parser/golden_test.go:13-41` and `go/marketbyprice-parser/golden_test.go`'s header: the vector counts and what each reads.

### Breaks

All ship in one minor release. The workspace is pre-1.0 (`rust/Cargo.toml:42`).

| Who | Break |
|---|---|
| The wire | None. No existing golden vector changes. |
| `dz-edge-core` | `EncodeError` gains `NotCarriedAtSize`, which breaks an exhaustive `match`; the one in the workspace is `dz-publisher-egress/src/error.rs:206-214`. `Feed::SIZES` is defaulted. `BatchBoundary`, `InstrumentReset`, `SnapshotEnd` and the `RESET_*` constants are added. |
| `dz-edge-mbp` | None for callers: the moved types are re-exported at the same paths. `MarketByPrice` states `SIZES`, so a message of another layout under one of its Type IDs is now refused. None exists in the workspace. |
| `dz-edge-tob` | Additive: `Liquidation`, `LiquidationFlags`, `LiquidatedSide`, `LiquidationMethod`, `LIQUIDATED_USER_LEN`. |
| `dz-edge-mbo` | New crate. |
| `dz-publisher-egress` | Maps `NotCarriedAtSize` to `not_carried_by_feed`. No metric change. |
| Go modules | Test files and the manifest only. |

## Part 2. The boundary

In this part a Rust path names the crate and drops the `rust/<group>/` prefix (`dz-adapter-core/src/event.rs` is `rust/adapter/dz-adapter-core/src/event.rs`). Settles #250 items 2, 3, 4 (the adapter's half), 9 and 10 (what the boundary adds), and the boundary half of #259. Built by #260 and the boundary tasks of #259.

### The gap at the boundary

| Limit | Where | Decision |
|---|---|---|
| `Event` has no order variants | `dz-adapter-core/src/event.rs:17-22` | 1 |
| A trade cannot say it was a liquidation | `event.rs:66-80` | 2 |
| Nothing states that a set of events is one batch | `dz-adapter-core/src/sink.rs:17-232` | 3 |
| A snapshot is written as levels only | `sink.rs:379-389`, `dz-adapter-core/src/adapter.rs:570-623` | 4 |
| `carried()` refuses deltas, and says nothing of order events | `dz-adapter-core/src/threaded.rs:325-379` | 5 |
| The allocation rule says nothing of order books or order snapshots | `adapter.rs:25-35`; runtime-model design, Part 5, item 10 | 6 |
| Every forwarder must pass the new surface on | `run.rs`, `threaded.rs`, `registry.rs`, `driver.rs`, the recorder crates | 7 |
| An adapter cannot say its whole book is lost | `sink.rs:229` | 8 |

### Decision 1: three order events, flat fields, typed qualifiers

In `dz-adapter-core/src/event.rs`, after `Clear`:

```rust
/// A new order rests in the book.
OrderAdd {
    instrument: InstrumentRef,
    /// When the order entered the book, in the venue's time: the wire's
    /// `Enter Timestamp`. 0 where the venue states none.
    source_ts_ns: u64,
    /// The venue's own identifier for the order, copied and never minted.
    order_id: u64,
    side: Side,
    px: Scalar<'a>,
    /// The quantity resting at entry: after any fill on entry, never the
    /// size submitted.
    qty: Scalar<'a>,
    flags: OrderFlags,
},

/// An order left the book without a further execution.
OrderCancel {
    instrument: InstrumentRef,
    source_ts_ns: u64,
    order_id: u64,
    reason: CancelReason,
},

/// A resting order was hit, in part or in full.
OrderExecute {
    instrument: InstrumentRef,
    source_ts_ns: u64,
    /// The resting order this execution hit.
    order_id: u64,
    /// The execution price, which need not be the order's own.
    px: Scalar<'a>,
    /// The quantity this execution filled.
    qty: Scalar<'a>,
    aggressor: Aggressor,
    /// The venue's trade identifier that groups this execution with the
    /// others of one trade, and with that trade's `Event::Trade`.
    trade_id: Option<u64>,
    flags: ExecFlags,
},
```

New types beside them, re-exported from `lib.rs:128`:

```rust
/// The order qualifiers the spec defines. Five booleans, for the reason
/// `TradeFlags` is three.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct OrderFlags {
    pub post_only: bool,
    pub reduce_only: bool,
    /// Hidden or iceberg: the quantity stated is the visible part only.
    pub hidden: bool,
    /// Entered by a stop or trigger condition.
    pub stop: bool,
    pub twap_child: bool,
}
impl OrderFlags { pub const NONE: Self = /* all false */; }

/// Why an order left the book.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum CancelReason {
    #[default]
    Unknown,
    UserCancel,
    VenueExpire,
    SelfTrade,
    Margin,
    RiskLimit,
    SiblingFilled,
    /// A reason of the venue's own, documented out of band.
    Other,
}

/// The execution qualifiers the spec defines.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct ExecFlags {
    /// The execution consumed the order, and it has left the venue's book.
    pub full_fill: bool,
    /// The aggressor and the resting order belong to one account.
    pub self_match: bool,
}
impl ExecFlags { pub const NONE: Self = /* both false */; }
```

What each field is, and how a venue that lacks it says so. The wire value is Part 1's table.

| Field | Variants | Type | A venue that lacks it | Wire value |
|---|---|---|---|---|
| Order ID | all three, `RestingOrder` | `u64` | Cannot. A book without order identities is not a market-by-order book (`market-by-order/spec.md:332`) | as stated |
| Side | `OrderAdd`, `RestingOrder` | `Side` | Cannot | `0` bid, `1` ask (`:329`, `:538`) |
| Price, Quantity | `OrderAdd`, `OrderExecute`, `RestingOrder` | `Scalar` | Cannot | scaled |
| Order Flags | `OrderAdd`, `RestingOrder` | `OrderFlags` | `OrderFlags::NONE` | `0` |
| Cancel Reason | `OrderCancel` | `CancelReason` | `CancelReason::Unknown` | `0` (`:392`) |
| Exec Flags | `OrderExecute` | `ExecFlags` | `ExecFlags::NONE`; see `full_fill` below | `0` |
| Aggressor | `OrderExecute` | `Aggressor` | `Aggressor::Unknown` | `0` (`:441`) |
| Trade ID | `OrderExecute` | `Option<u64>` | `None` | `0`, "does not group executions into trades" (`:445`) |
| Timestamp | all three | `source_ts_ns: u64` | `0` | `0` (open question 6) |
| Enter Timestamp | `RestingOrder` | `enter_ts_ns: u64` | `0` | `0` (open question 6) |

Why this shape:

- **Flat fields, as `Level` has them** (`event.rs:88-98`). The lowering destructures every variant in one `match` (`dz-publisher-runtime/src/publisher.rs:2313-2623`, `dz-recorder-relower/src/relower.rs:568-664`), and a nested struct would be a second shape for the same reading.
- **`source_ts_ns` on all three, and on `OrderAdd` it is the `Enter Timestamp`.** The publisher reads `source_ts_ns` off every event for the venue-to-receive latency (`publisher.rs:1870`). For an add, the order enters the book at the event, so the two times are one (`market-by-order/spec.md:333`).
- **No field the wire cannot carry.** `OrderCancel` and `OrderExecute` carry no side and no resting price on the wire (`:375-384`, `:436-448`). A field stated here and dropped above is a field no test compares with anything, which is why `TradeFlags` is three booleans and not a byte (`event.rs:176-185`).
- **`full_fill` is stated, not derived.** The wire defines the bit as the order leaving the book (`:456`), and only the venue knows when its book removes an order. A venue whose book keeps an order executed to zero until a later cancel exists. Derived from a remaining quantity of zero, the bit would have subscribers drop that order at the execute while the venue's own snapshots still carry it at zero. This is the opposite call from `Presence`, where the wire defines removal by the quantity (`event.rs:205-221`).
- **`CancelReason::Other` is the venue's to state.** The wire's `255` is "venue-specific; documented out of band" (`:399`). The reset reason's extra values describe the publisher, and so are absent from `Desync` (`event.rs:337-348`).
- **`CancelReason` is not `#[non_exhaustive]`.** A venue only constructs it. The workspace matches it exhaustively, in the lowering and the record writer, so a new wire value (`:401`) is a compile error where a decision is due. `Aggressor` and `Presence` follow the same rule.
- **`Aggressor` and `Side` are reused.** `OrderExecute`'s aggressor table is the trade's (`:441`, `top-of-book/spec.md:281`), and the side table is `0` bid, `1` ask on both depth feeds.
- **No order modify.** The wire has none at `3.4.0` (`:806`). A venue that modifies in place states a cancel and an add (open question 20).
- **No `Trade` derived from executions.** The adapter states `Event::Trade` beside its `OrderExecute`s, sharing the `trade_id`, when the venue has a trade concept (`:710`). Grouping and the trade's aggressor and volume are the venue's to resolve (`event.rs:9-15`).

Each variant's doc states which fields a venue may leave unstated and what that publishes, which is #260's "Done when". The note at `event.rs:17-22` says the variants are present, their fields fixed by `dz-edge-mbo`.

### Decision 2: a liquidation is a field on `Event::Trade`

```rust
Trade {
    // ...the fields at event.rs:67-79, unchanged...
    /// Set when this trade was a forced liquidation or an auto-deleveraging.
    /// `None` for every other trade, which then publishes exactly what it
    /// publishes today.
    liquidation: Option<Liquidation<'a>>,
},

/// What the wire's `Liquidation` adds to its `Trade`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Liquidation<'a> {
    /// Which position was liquidated. Bit 0 of `Liquidation Flags`.
    pub liquidated: LiquidatedSide,
    /// An auto-deleveraging rather than a liquidation. Bit 1.
    pub adl: bool,
    pub method: LiquidationMethod,
    /// The mark price at liquidation, where the venue states one.
    pub mark_px: Option<Scalar<'a>>,
    /// The liquidated account, where the venue states one.
    pub user: Option<[u8; 20]>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LiquidatedSide { Long, Short }

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum LiquidationMethod { #[default] Unknown, Market, Backstop }
```

Fields from `top-of-book/spec.md:317-326`. `LiquidatedSide` has no unknown, because the wire bit has none (open question 5). The `Trade ID` is the trade's own `trade_id`, so it cannot disagree with it.

**Routing.** One lowered value, a `Trade` with an optional `Liquidation`, goes to every feed on the shard that carries `0x04`. All three carry `0x08` byte for byte (`top-of-book/spec.md:125`, `market-by-price/spec.md:178`, `market-by-order/spec.md:164`), so the rule at `publisher.rs:2423-2431`, "one value, both of the shard's feeds", extends to the pair without a second call site. Under the threaded model the pair is one event, deduped once under `Order::Identity(trade_id)`.

**A trade with no ID.** Subscribers join the two on `Trade ID` (`top-of-book/spec.md:315`). A liquidation on a trade whose `trade_id` is `None` is still sent, with `Trade ID` 0, right after its trade (rule "One liquidation path"; open question 2). The type does not forbid the pairing, because the trade must reach the tape either way.

**A venue that learns of the liquidation after the trade holds the trade** until it knows, as it holds a block, and releases it from `on_payload` or `on_tick`. The runtime holds nothing.

Rejected:

- **A separate event that must follow its trade.** The publisher sends or packs a trade as it arrives (`publisher.rs:2400-2510`), and `event()` opens by flushing a datagram that has waited too long (`publisher.rs:2305`). A liquidation that arrives next can find its trade's datagram gone. Under the threaded model it is worse: the liquidation's key is the trade's `trade_id`, and the loop's identity window drops a second event with a key it holds (`threaded.rs:742-745`). A liquidation with no trade would also be representable, which the wire forbids.
- **An `EventSink` method stated before the trade, as `upstream_identity` is.** It needs held state in every sink, an order nobody can check (`sink.rs:85-99` says so of `upstream_identity`), and a way across the threaded queue, which carries events only (`threaded.rs:256-261`).
- **A new variant, `Event::LiquidationTrade`.** Additive, but every consumer that does not learn it sends it to its `_` branch: the publisher counts it unroutable (`publisher.rs:2620-2623`), the re-lowering not lowerable (`relower.rs:656-660`). A liquidation trade would vanish from the tape in any build that had not caught up. A compile error is the better failure.

**The break.** Adding a field to a variant breaks every construction of `Event::Trade`, and every destructure without `..`, **outside this repository too**: every venue that emits trades adds `liquidation: None`. In the workspace, 14 files:

- `dz-adapter-core/tests/adapter_is_usable.rs`, `dz-adapter-core/tests/threaded.rs`
- `dz-adapter-uds/src/record.rs`, `dz-adapter-uds/examples/write_records.rs`, `dz-adapter-uds/tests/lossless_through_the_lowering.rs`
- `dz-ingress-core/tests/driver.rs`
- `dz-publisher-runtime/src/publisher.rs` (`:2400`), `dz-publisher-runtime/examples/loopback_publisher.rs`, `dz-publisher-runtime/tests/harness/mod.rs`, `dz-publisher-runtime/tests/threaded.rs`, `dz-publisher-runtime/tests/threaded_packing.rs`
- `dz-recorder-relower/src/relower.rs` (`:601`), `dz-recorder-relower/tests/common/mod.rs`
- `dz-recorder-venue/tests/common/mod.rs`

The precedent is `venue_update_id`, added to `Event::Quote` in `a3c5304` (#219). `RELEASING.md:92-100` says a minor release may break, and the tag message names it.

### Decision 3: the batch boundary is an `EventSink` method

In `dz-adapter-core/src/sink.rs`, after `event`:

```rust
/// The events this adapter has emitted since its previous boundary, or since
/// it started, are one atomic batch.
///
/// `batch_id` is the venue's own number for the batch, a block number for a
/// venue that has blocks, stated whole. `None` where the venue numbers none.
/// `batch_ts_ns` is the venue's time for the batch, 0 where it states none.
fn batch_boundary(&mut self, batch_id: Option<u64>, batch_ts_ns: u64) {
    let _ = (batch_id, batch_ts_ns);
}
```

**What it means.** The batch is everything the adapter emitted since its last boundary, across every instrument and every shard. The wire's boundary names no instrument and applies to the whole channel (`market-by-price/spec.md:769`). A boundary is stated after the batch's last event.

| Case | What happens |
|---|---|
| From `on_payload`, after the last event of a batch the payload completed | Forwarded by the driver's `PayloadSink`, then sent (Part 3, Decision 9) |
| From `on_tick`, after a block closed by its grace | Forwarded by `TickSink`. It leaves in the same tick, with the events, because `publisher.tick()` flushes later in that body (`run.rs:1698`, `:1763`) |
| From `on_decoded`, under the threaded model | Forwarded by `Applied`. A decoder cannot state one: `DecodedSink` has no such method |
| A batch spread over several payloads | Legal. The boundary closes what was emitted since the last one |
| Two boundaries with nothing between them | An empty batch, sent (Part 3, Decision 9; open question 13) |
| Never stated | No `BatchBoundary` reaches the wire. Legal on market-by-order (`market-by-order/spec.md:462`). On market-by-price, a venue whose upstream batches **must** state it (`market-by-price/spec.md:511`, `:828`), and nothing above the adapter can tell |
| A `batch_id` whose low 32 bits do not rise | The boundary is sent with the channel's last `Batch ID` plus one, and the substitution is counted. The adapter keeps the wire's rule (`market-by-order/spec.md:471`); the runtime keeps the series rising when it does not (rule "One batch boundary") |

`batch_id` is stated whole, and narrowed in one place, the runtime, as `venue_update_id` is (`event.rs:57-62`). Its low 32 bits go out while they rise, as the wire says for a block number (`:471`); any other boundary gets the channel's last plus one (rule "One batch boundary"). `None` lets the runtime number the boundaries itself, which the wire permits ("publisher-defined", `:471`). An adapter should state `Some` always or `None` always; one that mixes them still gets a rising series. `batch_ts_ns` follows `source_ts_ns`'s convention that 0 is "not available" (`adapter.rs:59-64`).

**Not market-by-order's alone.** `BatchBoundary` is byte-identical on market-by-price (`market-by-price/spec.md:180`) and required there of a batching publisher, and the workspace sends it on neither feed. So the method is named for the wire's message, and Part 3 sends it on both.

**Why a sink method and not an `Event` variant.** Every `Event` variant names an instrument, and four consumers depend on that:

- The publisher routes every event by `self.shard_of(instrument)` (`publisher.rs:2325`, `:2410`, `:2521`, `:2577`).
- `carried()` returns the event's `InstrumentRef` (`threaded.rs:337`), and the loop's dedupe keys on it (`threaded.rs:776-804`).
- A UDS record names its instrument's symbol before its body (`dz-adapter-uds/src/record.rs:334-338`).
- The recorder's venue derivation resolves every event to its instrument's book first (`dz-recorder-venue/src/derive.rs:745`, `:791`, `:834`).

A sink method is also the extension the sink module was shaped for: "a sink can grow a method without breaking a venue that does not call it" (`sink.rs:7-10`).

Rejected:

- **An implicit boundary after every payload.** A block written across several files ends by a later block or by a grace period (`adapter.rs:261-265`), not at a payload's end.
- **A boundary per shard.** No venue in view needs it. A defaulted `batch_boundary_on(shard, ..)` can be added later without breaking anyone.

### Decision 4: an order snapshot is a second pull

In `dz-adapter-core/src/adapter.rs`, after `snapshot`:

```rust
/// Write every order resting in this adapter's book for one instrument, for
/// a market-by-order snapshot.
fn snapshot_orders(
    &self,
    instrument: InstrumentRef,
    out: &mut dyn OrderSnapshotSink,
) -> Result<(), AdapterError> {
    let _ = (instrument, out);
    Err(AdapterError::Internal {
        detail: "this adapter holds no order book: `snapshot_orders` is not implemented",
    })
}
```

In `sink.rs`, beside `SnapshotSink`:

```rust
/// Where an adapter writes its resting orders, when asked for an order
/// snapshot. The framing is the runtime's, as `SnapshotSink`'s is.
pub trait OrderSnapshotSink {
    fn order(&mut self, order: RestingOrder<'_>);
}

/// One resting order, as a snapshot captures it.
///
/// Public fields and not `#[non_exhaustive]`, so a venue's own tests can
/// build one, as `Decoded` is (`threaded.rs:309-312`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RestingOrder<'a> {
    pub order_id: u64,
    pub side: Side,
    pub px: Scalar<'a>,
    /// What still rests, at capture.
    pub qty: Scalar<'a>,
    pub flags: OrderFlags,
    /// When the order entered the book, in the venue's time. 0 where unknown.
    pub enter_ts_ns: u64,
}
```

A struct, because six arguments would read badly at every call, and because `SnapshotOrder` is exactly these six (`market-by-order/spec.md:533-543`).

**No `DepthBound` is returned.** The market-by-order `SnapshotBegin` has none (`:513-521`): the snapshot is the whole book, and its count is the orders written. An adapter that holds only part of a book cannot serve this feed honestly.

**Who supplies each framing field** is the table in "How the parts fit together". The adapter supplies the orders and nothing else, as it does for levels (`dz-publisher-lowering/src/snapshot.rs:154-200`).

**The atomic capture rule, as the boundary states it:**

1. **One call holds the whole book, each resting order once.** The adapter writes every resting order of the instrument within one `snapshot_orders` call. The call takes `&self`, and the runtime holds the adapter's lock across the tick body (`run.rs:1642`), so no event is applied between the first order written and the last (`market-by-order/spec.md:719`).
2. **The book as emitted, not as held.** What is written is the instrument's state after the last order event the adapter emitted for it, and before the next. An adapter that holds a block's events until its grace ends writes the book without them. Written with them, a subscriber applies the snapshot and then the held deltas, and counts each change twice. This rule is true of `snapshot` today and written nowhere, so `snapshot`'s doc gains it too.
3. **Prefer a whole batch per call.** An adapter that emits each batch inside one `on_payload` or `on_tick` call, then states its boundary, never has a snapshot fall inside a batch, because the runtime snapshots only between calls (open question 14).

**An adapter that publishes both depth feeds** implements both pulls from its one book. The runtime calls `snapshot` for a market-by-price channel and `snapshot_orders` for a market-by-order one. How the adapter folds orders into levels is its own microstructure.

Rejected:

- **A defaulted `order` method on `SnapshotSink`.** An adapter written before it writes levels only. Asked for an order snapshot, it would publish `Total Orders = 0`, a positive claim that the book is empty. That is the failure `snapshot`'s refusing default replaced (`adapter.rs:605-613`).
- **One call that writes both grains.** Every snapshot of either feed would walk the book twice, and the two feeds are anchored on different series.
- **The runtime folding order snapshots into level snapshots.** The book state machine is the venue's (`event.rs:9-15`). Whether an order executed to zero still counts in a level's order count is the venue's call.

The defaulted refusal also makes a forwarder that forgets `snapshot_orders` loud: every order snapshot it serves is a counted refusal, not a silently empty book.

### Decision 5: order events never cross the threaded queue

| Variant | `carried()` |
|---|---|
| `OrderAdd`, `OrderCancel`, `OrderExecute` | `Err(ParseError::schema("the threaded model carries no order events: an order event is a delta"))` |
| `Trade` with `liquidation: Some(..)` | `Ok(instrument)`, unless a `Scalar::Text` appears in `px`, `qty`, `cumulative_volume` or `mark_px`, which is the existing text refusal |

`carried()` matches `Event` exhaustively inside its own crate, where `#[non_exhaustive]` does not apply, so a further variant fails to compile there until someone decides it.

Why, from the code:

- **No dedupe rule applies a delta exactly once, in order.** `Order::Supersedes` drops any key not above the last applied (`threaded.rs:784-794`); a dropped add is a lost order. `Order::Identity` admits each key once, but a copy below its window is dropped as late (`threaded.rs:738-747`). `Order::None` applies every copy from every connection, so a redundant upstream adds each order twice. The module already refuses levels and clears for this reason (`threaded.rs:41-49`).
- **The motivating venue is read inline.** Its transport is a file tail, one connection per stream and no thread (runtime-model design, decision 5).
- **The loop half still may.** A threaded adapter's `on_decoded` and `on_tick` write to the publisher's sink on the loop, serially (`threaded.rs:213-215`; `Applied`, `dz-publisher-runtime/src/threaded.rs:675-703`). An order event emitted there is not refused, because nothing reorders it. Only the queue refuses.

A dedupe rule for deltas would be a new `Order` variant. `Order` is `#[non_exhaustive]` (`threaded.rs:280-287`), so adding one breaks no decoder.

### Decision 6: what order events and the order snapshot add to the allocation rule

The runtime-model design's Part 5, item 10, states the rule: a catalogue payload may allocate, and any other payload may allocate only to grow the state the adapter keeps. Its case 1 already names orders. For the boundary's new surface:

1. **Emitting an order event allocates nothing.** The event borrows, and a `Scalar::Text` borrows the payload, as `Level` does. The batch boundary is two integers.
2. **A held order event keeps its text in a buffer the adapter reuses.** A block held until its grace outlives its payloads, so its `Scalar::Text` cannot borrow them. The adapter copies the text into a byte buffer it keeps and clears, or parses it to `Scalar::Fixed` at the venue's own exponent. An owned `String` per held price fails once the number held stops growing.
3. **An order book is case 1, and the trap is a container per price level.** A map from order ID to order that keeps its capacity passes. A new `Vec` or `BTreeMap` per new price fails on churn at a steady size. An adapter pools them.
4. **`snapshot` and `snapshot_orders` allocate nothing.** Both take `&self`. A book that must be sorted into scratch before it is written fails; the wire imposes no order on `SnapshotOrder`s (open question 18). What the runtime's framer buffers is the runtime's allocation, outside the rule (Part 3, Decision 5).

When follow-up A of the runtime-model plan builds `dz-adapter-check`, its `Step` gains `Snapshot(InstrumentRef)` and `SnapshotOrders(InstrumentRef)`. Either step violates on any allocation, and neither resets the span's high-water mark.

### Decision 7: every forwarder, written out

The rule is `run.rs:1860-1866`: a wrapper that defaults a method "compiles, runs, and silently drops whatever it forgot". Every implementor in the workspace, found by searching for `impl .* EventSink for`, `SnapshotSink for`, `DecodedSink for` and `Adapter for` under `rust/`:

| Implementor | Where | New methods | What it does |
|---|---|---|---|
| `PayloadSink` | `dz-ingress-core/src/driver.rs:288-352` | `batch_boundary`, `book_lost` | Forwards. Every inline payload's events pass through it, so a boundary stated in `on_payload` stops here if it does not. No issue names it |
| `SharedSink` | `dz-publisher-runtime/src/run.rs:1851-1887` | `batch_boundary`, `book_lost` | Forwards to the publisher |
| `TickSink` | `run.rs:1889-1946` | `batch_boundary`, `book_lost` | Forwards. A block closed by its grace states its boundary here |
| `Applied` | `dz-publisher-runtime/src/threaded.rs:665-703` | `batch_boundary`, `book_lost` | Forwards |
| `QueueSink` | `threaded.rs:368-394` | `batch_boundary`, `book_lost` | Written out, does nothing: unreachable, as its `event` and `desynchronised` are (`:393`) |
| `Publisher` | `publisher.rs:2175-2625` | order branches, `batch_boundary`, `book_lost` | Part 3 (#262). Until then order events reach `_ => self.unroutable += 1` (`:2620-2623`) and the two methods take the default |
| `TickCollector` | `dz-recorder-relower/src/relower.rs:380-395` | `batch_boundary`, `book_lost` | Forwards to `Collector`, which takes the defaults |
| `Collector` | `relower.rs:568-664` | none | Order events are counted under `events_not_lowerable` (`:656-660`). Re-lowering them is a follow-up |
| `Fold` | `dz-recorder-venue/src/derive.rs:698-895` | `book_lost` | Writes it out as a no-op, as its `desynchronised` (`:716`). Order events are counted as events (`:736`) and not folded: folding orders into the level map would apply one change twice for a venue that emits both. The `_` branch's comment says so |
| `SharedAdapter` | `run.rs:1969-2062` | `snapshot_orders` | Forwards |
| `ConnectionAdapter` | `threaded.rs:246-324` | `snapshot_orders` | Forwards. Never called: the runtime snapshots the shared box |
| `ThreadedAsInline` | `dz-venue-composition/src/registry.rs:288-355` | `snapshot_orders` | Forwards. This is the forward that matters for a threaded venue |
| `UdsAdapter` | `dz-adapter-uds/src/lib.rs:156-231` | none | A boundary record becomes `out.batch_boundary(..)`. It holds no book and keeps refusing both snapshots |
| `ConnectionSink`, `InPlace` | `threaded.rs:327-359`; `dz-adapter-core/src/threaded.rs:842-877` | none | `DecodedSink` gains nothing. `push` refuses order events through `carried()` |
| `SnapshotFramer` | `dz-publisher-lowering/src/snapshot.rs:44-152` | none | Levels only. The order framer is Part 3's |
| Test sinks (21 `EventSink`s in `tests/` and `#[cfg(test)]` modules) | | none | Inherit the defaults. Each that matches `Event` already has a `_` branch, because the type is `#[non_exhaustive]` outside its crate |

`Adapter::on_tick`'s table of what the sink does (`adapter.rs:337-345`) gains two rows: `batch_boundary`, "Taken. A block closed by its grace states its boundary here", and `book_lost`, "Taken".

**`dz-recorder-events` does not match on `dz_adapter_core::Event`.** It derives rows from recorded datagrams through the re-lowering's `MessageBody` (`dz-recorder-events/src/derive.rs:553-589`). Its totality over the new wire messages belongs to #261 and #265, not to the boundary.

### Decision 8: a channel-wide loss is a defaulted `EventSink` method

`desynchronised(instrument, reason)` names one instrument (`sink.rs:229`). The wire forbids answering a channel-wide loss with one reset per instrument (`market-by-order/spec.md:739`), and an adapter whose whole book is gone has no instrument to name. In `sink.rs`, after `desynchronised`:

```rust
/// This adapter no longer trusts any of its book: every instrument on every
/// shard. The runtime ends the session, and the restart begins a new era.
fn book_lost(&mut self, reason: Desync) {
    let _ = reason;
}
```

It takes `Desync` so the exit report says why, with the same three readings as `desynchronised`. It names no shard: the answer is the same for every shard of the process (Part 3, Decision 11). It is defaulted for the reason `desynchronised` is (`sink.rs:221-228`), and every forwarder writes it out (Decision 7). The UDS record encoding carries neither this nor `desynchronised`, and gains no kind for it.

Rejected: **inferring it above the boundary from many resets at once.** A threshold is a guess, and only the adapter knows its whole book is gone.

### The UDS record kinds

`record.rs` adds a kind per new shape. `VERSION` stays 1: a new kind is not a body that changed (`record.rs:46-49`), and an old reader skips it by length. For kind 6 that skip loses the trade, which sets a rollout order (below).

| Kind | Name | Body after `version`, `kind` | PR |
|---|---|---|---|
| 6 | `KIND_TRADE_LIQUIDATION` | `KIND_TRADE`'s body, then `u8` liquidated side (0 long, 1 short), `u8` ADL (0 or 1), `u8` method (0 unknown, 1 market, 2 backstop), an optional scalar mark price, and an optional 20 bytes of account | #259 |
| 7 | `KIND_ORDER_ADD` | symbol, `u64` timestamp, `u64` order ID, `u8` side, scalar price, scalar quantity, `u8` order flags | #260 |
| 8 | `KIND_ORDER_CANCEL` | symbol, `u64` timestamp, `u64` order ID, `u8` reason (0 to 6 in the wire's order, 7 other) | #260 |
| 9 | `KIND_ORDER_EXECUTE` | symbol, `u64` timestamp, `u64` order ID, scalar price, scalar quantity, `u8` aggressor, optional `u64` trade ID, `u8` exec flags | #260 |
| 10 | `KIND_BATCH_BOUNDARY` | an empty symbol, then optional `u64` batch ID, `u64` batch time | #260 |

Kind 6 follows `KIND_QUOTE_UPDATE_ID`'s precedent (`record.rs:59-70`): a trade without a liquidation is written as it always was, byte for byte. Flag bytes outside the defined bits are `Malformed`, as `trade_flags` is (`record.rs:267-279`). The record's codes for the method and the reason are this encoding's own, as its aggressor codes are, so a writer in another language names our types rather than a wire byte.

**Upgrade publishers before any writer emits kind 6.** A reader built before kind 6 loses the whole trade, not only its liquidation: `decode` returns `RecordError::Kind`, and `UdsAdapter::on_payload` skips the record without counting it. A writer upgraded before its publisher would silently lose every liquidation trade, the failure Decision 2 rejects `Event::LiquidationTrade` for. Kind 6 is still the right encoding, because a tail on a kind 2 record would make an old reader refuse the payload as `Malformed`. `record.rs` states the order at the kind, and the release's tag message carries it. From #259 on, `on_payload` also counts a record it skips for an unknown kind or version, on `upstream_message` under a label of its own, so the next writer ahead of its reader shows up in the upstream message counts. That needs no new sink method. A reader built before #259 still counts nothing.

**The boundary record names no instrument, and still carries the symbol field, empty.** A version-1 reader already deployed reads the kind and then the symbol before it looks at the kind (`record.rs:334-338`), and skips a record whose symbol it cannot resolve. With the field present and empty, that reader resolves nothing and skips the record. Without it, the reader would take the batch ID's bytes as a symbol length, refuse the payload as `Truncated`, and lose every record after it. So `VERSION` stays 1, and a test decodes kind 10 with the version-1 reader's logic. The new `decode` reads the empty symbol and does not resolve it for kind 10. This changes `dz_adapter_uds::decode`'s return type to `Result<Option<Record<'a>>, RecordError>`, with:

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Record<'a> {
    Event(Event<'a>),
    BatchBoundary { batch_id: Option<u64>, batch_ts_ns: u64 },
}
```

`RecordWriter` gains `write_batch_boundary(&mut self, batch_id: Option<u64>, batch_ts_ns: u64, out: &mut Vec<u8>)`. `RecordWriter::write` covers the three order variants and the liquidation trade, so `UnsupportedEvent` (`record.rs:545-558`) is reached by no variant this release defines.

The record encoding carries no snapshot. `UdsAdapter` holds no book (`dz-adapter-uds/src/lib.rs:58-63`) and refuses `snapshot` and `snapshot_orders` alike. That gap is already true of market-by-price over UDS.

### The vocabulary tests

`dz-adapter-core/tests/wire_vocabularies.rs` holds each new boundary type to the codec's constants, transcribed by hand:

- `side_matches_the_market_by_order_table` and `aggressor_matches_the_market_by_order_table`, dense from 0.
- `the_five_order_qualifiers_are_the_five_wire_bits` and `the_two_execution_qualifiers_are_the_two_wire_bits`, in the shape of the trade-flags test.
- `cancel_reason_matches_the_market_by_order_table`. The table is not dense: 0 to 6, then 255 for `Other`. `assert_distinct_and_dense` (`wire_vocabularies.rs:224-243`) gains a sibling, `assert_distinct_and_dense_below`, that checks 0 to n beside the named out-of-range values.
- `liquidation_method_and_flags_match_the_top_of_book_table` (#259): `Market` 0, `Backstop` 1, `Unknown` 255; `Short` is bit 0 set; ADL is bit 1.

`dz-edge-mbo` becomes a dev-dependency of `dz-adapter-core` in #260; `dz-edge-tob` already is one. Dev-dependencies are not inherited, and `tests/dependencies.rs` checks `[dependencies]` only.

### Docs to update

- `dz-adapter-core/src/event.rs`: the `Event` note at `:17-22`; a doc on each new variant saying what a venue may leave unstated; `Trade`'s doc for `liquidation` and the trade-ID rule.
- `dz-adapter-core/src/sink.rs`: `batch_boundary` (meaning, scope, when to call, the market-by-price requirement); `book_lost`; `OrderSnapshotSink` and `RestingOrder`.
- `dz-adapter-core/src/adapter.rs`: `snapshot_orders`; `snapshot` gains the as-emitted rule; the `on_tick` sink table gains its two rows.
- `dz-adapter-core/src/threaded.rs`: the module's "Only quotes and trades" (`:41-49`), `DecodedSink::push` (`:256-261`) and `carried` (`:325-336`) name order events.
- `dz-adapter-core/src/lib.rs`: a "What breaks an implementor" entry for `Event::Trade`'s new field, beside the `list_on` one (`:89-98`); the re-exports.
- `rust/adapter/README.md`: "writes its book in `snapshot`" gains `snapshot_orders` for a market-by-order feed.
- `dz-adapter-uds/src/record.rs` and `lib.rs`: the kinds, `Record`, that a boundary record names no instrument, and that publishers upgrade before any writer emits kind 6.
- `run.rs`: `TickSink`'s doc lists what it forwards.
- `relower.rs:656-659` and `publisher.rs:2620-2622`: the comments that say order variants arrive "with their codec crate" now say the publisher's arrive with #262 and the re-lowering's are a follow-up.
- `derive.rs:888-891`: why order events are not folded.
- `BRINGING-UP-A-FEED.md`, "1. Implement the adapter": the order events, `batch_boundary` and when a batching venue must call it, `book_lost`, `snapshot_orders`, and the as-emitted rule.

### Breaks

The workspace is pre-1.0 at 0.10.0. Every break fits a minor release and is named in the tag message.

- **`Event::Trade` gains `liquidation` (#259): compile break,** in and outside the workspace (Decision 2). `Event` grows by the size of `Option<Liquidation>`, which the threaded queue holds `QUEUE_DEPTH` of.
- **`Event` gains three variants (#260): no compile break.** It is `#[non_exhaustive]`. A consumer's `_` branch now receives order events.
- **`EventSink::batch_boundary` and `EventSink::book_lost` (#260): no compile break.** Defaulted. A forwarder outside the workspace that does not forward them drops them, silently.
- **`Adapter::snapshot_orders` (#260): no compile break.** Defaulted to refuse. A wrapper outside the workspace that does not forward it refuses every order snapshot, which is counted.
- **`carried()` (#260): behavior.** Three more variants are refused.
- **New types, additive:** `OrderFlags`, `CancelReason`, `ExecFlags`, `Liquidation`, `LiquidatedSide`, `LiquidationMethod`, `OrderSnapshotSink`, `RestingOrder`, `Record`.
- **`dz_adapter_uds::decode` (#260): return type.** It returns `Option<Record<'a>>` where it returned an `Event`. Callers: `UdsAdapter::on_payload` and `tests/lossless_through_the_lowering.rs`, and any outside caller.
- **The record format: additive, with a rollout order.** Kinds 6 to 10 are new; `VERSION` is unchanged. A reader built before them skips each by length. For kinds 7 to 10 it publishes without them. For kind 6 it loses the whole trade, uncounted, so publishers upgrade before any writer emits kind 6 ("The UDS record kinds").
- **`ThreadedAdapter`, `Decoder`, `DecodedSink`, `SnapshotSink`, `ListingSink`, `UpstreamSink`: none.**

## Part 3. The lowering and the runtime

Settles #250 items 5, 6, 7 and 8, the lowering half of #259, and the runtime, metrics and CI work of #261 to #265.

### Background

The market-by-price path is the model, and most of it is reused as it stands.

| Piece | What it does | Citation |
|---|---|---|
| `DepthLowering` | Holds `Per-Instrument Seq` and a `Snapshot ID` counter for the life of the era; lowers `Level`, `Clear`, `Trade` and the reset | `rust/publisher/dz-publisher-lowering/src/depth.rs:29-33`, `:47-58` |
| Stamp order | Scales the price and quantity first, then stamps, so a refused event spends no number | `depth.rs:120-130`, doc at `:97-104` |
| `PerInstrumentSeq` | One counter per instrument handle, dense from 1, saturating at `u32::MAX` in `stamp`, ended only by `end_era` | `rust/publisher/dz-publisher-lowering/src/seq.rs:39-44`, `:60-70`, `:90-92` |
| `end_era` | Never called outside tests. The era is the process: `Publisher::new` builds the lowering once | `publisher.rs:753-756`, `:876`; only caller `dz-publisher-runtime/tests/end_to_end.rs:293-294` |
| `SnapshotFramer` | Collects levels, keeps the first refusal, declares the count it wrote | `rust/publisher/dz-publisher-lowering/src/snapshot.rs:45-59`, `:62-96`, `:120-151` |
| `open_snapshot` | Reads `Last Instrument Seq` from the counter and mints the `Snapshot ID` | `snapshot.rs:179-200` |
| Scaling | `price_for` and `qty_for`, exact or refused, through a contract factor | `rust/publisher/dz-publisher-lowering/src/scale.rs:154-175`, `:183-217` |
| Refusal reasons | Five, kept apart, counted on `dz_publisher_lowering_refusals_total{reason}` | `error.rs:25-63`, `:68-78`; `publisher.rs:634-664` |
| One `Trade` value | Lowered once, the same value sent on each feed of the shard | `publisher.rs:20-38`, `:2400-2510`; `trade.rs:48-77` |
| Live packing | Market-by-price packs mktdata and flushes on drain, MTU, tick or `MAX_LIVE_HOLD` | `rust/publisher/dz-publisher-runtime/src/pipeline.rs:32-46`, `:300`, `:874-893` |
| Pair packing | `ChannelEgress::push_pair` keeps two messages in one datagram | `rust/publisher/dz-publisher-egress/src/egress.rs:221-233`, `:324-346`; `rust/codec/dz-edge-core/src/datagram.rs:290-303` |
| Snapshot flag | Set by the builder from the port role, never by a caller | `datagram.rs:262-267` |
| Recovery | `desynchronised` sends `InstrumentReset` anchored at its own datagram and owes a snapshot at that anchor | `publisher.rs:2205-2280`, `:940-949`; `rust/publisher/dz-publisher-runtime/src/run.rs:1704-1727` |
| Rotation | One rotation per shard; at most one snapshot per tick for the process | `rust/publisher/dz-publisher-runtime/src/rotation.rs:15-20`, `:205-246`; `publisher.rs:1399-1436` |
| Whole snapshot per tick | `send_snapshot` pushes begin, every level and end, then flushes | `pipeline.rs:494-527` |

Two gaps in that path matter for market-by-order:

- **No pause after a reset.** The boundary says "the runtime pauses the instrument" (`rust/adapter/dz-adapter-core/src/sink.rs:204-208`). `desynchronised` does not (`publisher.rs:2205-2280`), and the recovery snapshot goes out on the next tick (`run.rs:1722-1727`). Levels sent between are absolute and harmless to a market-by-price book. Order messages are not (Decision 10).
- **The periodic anchor is one ahead of the wire's definition.** `anchor_sequence` returns the number the *next* datagram will take (`pipeline.rs:843-858`, `rust/publisher/dz-publisher-egress/src/sequencer.rs:84-93`), and a test pins it (`dz-publisher-runtime/tests/snapshot.rs:162-185`). See Decision 6.

### 3.1 The order lowering (#261)

#### Decision 1: a new type, `OrderLowering`

`rust/publisher/dz-publisher-lowering/src/order.rs`:

```rust
/// The market-by-order feed's lowering, and the sequence it stamps.
#[derive(Debug)]
pub struct OrderLowering {
    seq: PerInstrumentSeq,
    next_snapshot_id: u32,
}

impl OrderLowering {
    pub const fn new() -> Self;                       // seq at the start, next_snapshot_id = 1
    pub fn sequence_mut(&mut self) -> &mut PerInstrumentSeq;

    pub fn lower_add(&mut self, instruments: &InstrumentTable, instrument: InstrumentRef,
        source_ts_ns: u64, order_id: u64, side: Side, px: Scalar<'_>, qty: Scalar<'_>,
        flags: OrderFlags) -> Result<OrderAdd, OrderLoweringError>;
    pub fn lower_cancel(&mut self, instruments: &InstrumentTable, instrument: InstrumentRef,
        source_ts_ns: u64, order_id: u64, reason: CancelReason)
        -> Result<OrderCancel, OrderLoweringError>;
    pub fn lower_execute(&mut self, instruments: &InstrumentTable, instrument: InstrumentRef,
        source_ts_ns: u64, order_id: u64, px: Scalar<'_>, qty: Scalar<'_>,
        aggressor: Aggressor, trade_id: Option<u64>, flags: ExecFlags)
        -> Result<OrderExecute, OrderLoweringError>;
    pub fn lower_trade(&self, /* the fields of Event::Trade */) -> Result<Trade, LoweringError>;
    pub fn lower_liquidation(&self, instruments: &InstrumentTable, instrument: InstrumentRef,
        trade: &Trade, liquidation: &dz_adapter_core::Liquidation<'_>)
        -> Result<Liquidation, LoweringError>;
    pub fn lower_instrument_reset(&mut self, instruments: &InstrumentTable,
        instrument: InstrumentRef, source_ts_ns: u64, reason: Desync, sequence_number: u64)
        -> Result<InstrumentReset, LoweringError>;
    pub fn open_snapshot<'b>(&mut self, instruments: &InstrumentTable, instrument: InstrumentRef,
        anchor_seq: u64, timestamp_ns: u64, orders: &'b mut Vec<SnapshotOrder>)
        -> Result<OrderSnapshotFramer<'b>, LoweringError>;
}

/// `0x13 BatchBoundary` for either depth feed. `Batch ID` is the low 32 bits.
pub const fn lower_batch_boundary(batch_id: u64, batch_ts_ns: u64) -> BatchBoundary;
```

`rust/publisher/dz-publisher-lowering/src/error.rs`, beside `LoweringError`:

```rust
/// Why an order add, cancel or execution was not lowered.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum OrderLoweringError {
    /// A refusal every lowered message can meet, counted under its reason.
    #[error(transparent)]
    Refused(#[from] LoweringError),
    /// The instrument's `Per-Instrument Seq` has stated `u32::MAX` in this era.
    SequenceExhausted { instrument_id: u32 },
}
```

Only the three methods that stamp return it. The rest return `LoweringError`, as on the other lowerings.

The parameters of each `lower_*` are exactly the fields of Part 2's variant, in its order, as `lower_level` takes `Event::Level`'s (`depth.rs:105-119`). A parameter struct would be a second definition of the variant, free to drift.

It holds no instrument table, for the reason `DepthLowering` gives (`depth.rs:25-28`, `publisher.rs:54-64`): rebuilding it to release a borrow would restart the sequence.

`lower_batch_boundary` is a free function in `src/batch.rs`, not a method, because both depth feeds send the boundary (rule "One batch boundary") and it needs no state of either lowering.

Rejected:

- **Extending `DepthLowering`.** Its counter is one series per instrument handle (`seq.rs:39-44`). A shard that published both depth feeds would stamp both from one counter, and every number one took would be a gap on the other. Decision 4 refuses that shard today, but the lowering's correctness should not depend on a load check in another crate.
- **A lowering generic over the feed.** The two feeds share the counter type and nothing else: market-by-price derives `Action` from the quantity (`depth.rs:330-339`), market-by-order takes flags and reasons from typed fields, and their snapshot messages differ. A generic would be two implementations behind one name.

#### Decision 2: scaling, refusal and the stamp order

Each method resolves the instrument, scales every price and quantity through `price_for` and `qty_for`, builds the message, and **stamps last**:

| Method | Scaled fields, as the refusal names them | Stamps |
|---|---|---|
| `lower_add` | `price`, `qty` | yes |
| `lower_cancel` | none | yes |
| `lower_execute` | `exec_price`, `exec_qty` | yes |
| `lower_batch_boundary` | none, and no instrument | no |
| `lower_trade` | as `trade.rs:61-73` | no |
| `lower_liquidation` | `mark_price` | no |
| `lower_instrument_reset` | none | no |

That is `lower_level`'s order (`depth.rs:120-130`): a refused event spends no number, because a number spent on a message that never reached the wire is a gap every subscriber reads as loss (`depth.rs:101-104`). `lower_cancel` can still fail, with `UnknownInstrument` (`instrument.rs:128-133`), and the resolution comes before the stamp there too.

The reasons are the five `LoweringError::reason` already has (`error.rs:68-78`). Each is a different operator action (`error.rs:12-23`), and an order event's refusal is one of the same five, carried as `OrderLoweringError::Refused`. `LoweringError`, `dz_publisher_lowering_refusals_total` and `Refusals` (`publisher.rs:613-686`) do not change shape.

The one other way an order delta fails is `OrderLoweringError::SequenceExhausted` (Decision 3, item 8). It is not a sixth `LoweringError` variant, for three reasons. It is not a refusal of one event: the runtime counts a `LoweringError` and takes the next event, while an exhausted series ends the book on this feed for the era. Counting it beside a value too precise for its exponent would send the operator to the reference data, when the only fix is a new era. And a sixth variant would need a sixth `reason()` token, and would break every exhaustive `match` on `LoweringError` outside the workspace, since the type is not `#[non_exhaustive]`. A separate type adds a type and breaks nothing.

**What a refusal leaves on the wire.** A refused `OrderAdd` is an order subscribers never see. Its later `OrderCancel` names an unknown `Order ID`, which the wire tells them to discard silently (`spec.md:386`). An `OrderExecute` against it cannot be applied. The book on the wire is short that order until it leaves the venue's book, and the instrument's snapshots refuse while it rests (Decision 5). So a refused order delta for an instrument is a reset: one `InstrumentReset` and the recovery hold, as `desynchronised` is (Decision 10), because the book on the wire is known to be wrong. The reset carries `RESET_PUBLISHER_INCONSISTENCY` (1), not the reason a `Desync` maps to: the publisher's book diverged, not the venue's. It goes through a private reset path that lowers with that reason, so `Desync` stays the adapter's vocabulary and gains nothing. A refused `OrderExecute` shows why silence is worse: an order published at 10 loses a fill of 4, subscribers keep 10 while the adapter holds 6, and no sequence gap tells them. Further refusals while the instrument is held cause no second reset. The recovery is retried at the same anchor each tick. If the refused order still rests, the capture refuses on it too (Decision 5), so the instrument stays held, and visibly reset, until that order leaves the book. The remedy is still the instrument's exponent, which is what `too_precise` sends the operator to. Rejected: tracking refused `Order ID`s to drop their later events. The lowering keeps no per-order state, and a set of refused IDs grows with no bound an operator can see.

#### Flags, reasons and the aggressor

Each byte is built by an exhaustive `const fn` from the boundary's typed field to the codec's constant, as `aggressor_byte` and `trade_flags_byte` are (`trade.rs:80-103`). A reserved bit has no input that reaches it.

| Wire field | From | Unstated |
|---|---|---|
| `Side` (`spec.md:329`) | `Side::Bid` to `Side::BID`, `Side::Ask` to `Side::ASK` | not representable |
| `Order Flags` (`spec.md:338-349`) | five booleans to bits 0 to 4 | all `false`, `0` |
| `Reason` (`spec.md:388-401`) | `CancelReason`, one variant per table row | `Unknown`, `0` |
| `Aggressor Side` (`spec.md:441`) | `Aggressor`, through the existing `aggressor_byte` | `Unknown`, `0` |
| `Exec Flags` (`spec.md:452-458`) | `full_fill` to bit 0, `self_match` to bit 1 | all `false`, `0` |
| `Trade ID` (`spec.md:445`) | `Option<u64>` | `None`, `0` |

`full_fill` is the adapter's statement. `Action` is derived for market-by-price because zero quantity means removal there (`depth.rs:325-339`). For an order, the remaining quantity after an execute is venue state the lowering does not hold.

`aggressor_byte` moves from `trade.rs` to a `pub(crate)` home both modules use, so there is one mapping.

#### The `Source ID` and the timestamps

`OrderAdd`, `OrderCancel` and `OrderExecute` carry `inst.source_id.get()`, read off the instrument the event names (`instrument.rs:22-45`, field at `:32`), as every message since #252 does (`depth.rs:127`, `trade.rs:68`). No method takes a `Source ID`. `BatchBoundary`, `InstrumentReset` and the three snapshot messages carry none (`spec.md:468-472`, `:480-487`, `:513-555`).

`Enter Timestamp` on `OrderAdd` and `Timestamp` on `OrderCancel` and `OrderExecute` are the event's `source_ts_ns`. A venue that publishes none states `0`, which the latency path already skips (`publisher.rs:2040-2045`).

#### `Trade`, the reset and the batch boundary

- **`lower_trade`** calls `crate::trade::lower`, as both other lowerings do (`depth.rs:222-245`). `tests/trade_is_one_implementation.rs` gains the order lowering.
- **`lower_liquidation`** calls `crate::liquidation::lower`, built in #259 (Decision 7).
- **`lower_instrument_reset`** builds the same `InstrumentReset` as `DepthLowering` (`depth.rs:283-298`). `reset_reason` (`depth.rs:348-354`) moves to `src/reset.rs` and both call it. It does not touch the sequence (`depth.rs:274-277`).
- **`lower_batch_boundary`** is infallible and `const`. `Batch ID` is `batch_id as u32`, the truncation the wire names for block numbers (`spec.md:471`). It does not check that the ID rises. The runtime does, before it calls the lowering (rule "One batch boundary").

#### Allocation

Lowering an order event allocates only when `PerInstrumentSeq::slot` grows to a handle it has not seen (`seq.rs:99-105`). That is retained state bounded by the admitted set, which Part 5 of the runtime design allows. The snapshot buffer is Decision 5.

### 3.2 `Per-Instrument Seq` (#250 item 5)

#### Decision 3: what stamps, and what does not

1. **Dense from 1 in each era** (`spec.md:574`, `:707`). `PerInstrumentSeq::stamp` returns 1 first and one more each call (`seq.rs:60-70`).
2. **Advanced by every order message of the instrument, and nothing else.** Not `Trade`, `Liquidation`, `BatchBoundary`, `InstrumentReset` or a snapshot. `Trade` has no such field (`spec.md:255-266`), and spending a number on a message without one is a gap (`depth.rs:213-216`).
3. **Not reset by a snapshot** (`spec.md:576`). `open_snapshot` reads `last` and never writes it, as `snapshot.rs:187` does.
4. **Not reset by an `InstrumentReset`** (`depth.rs:274-277`). The recovery snapshot declares the current value as `Last Instrument Seq`, and the next delta takes one more. That is what `RESET.NO_DANGLING_DELTAS_AT_OR_BELOW_ANCHOR` checks: the first post-reset delta is the recovery's `K + 1` (`tools/conformance/engine/gate.go:717-718`, `:950-967`).
5. **A refused event spends no number.** Decision 2.
6. **An event that never reaches the lowering spends no number.** The runtime checks routing and the hold (Decision 10) before it lowers, as the depth branches check routing first (`publisher.rs:2522-2529`).
7. **A message the egress loses has spent its number.** The datagram existed, so the gap is true (`sequencer.rs:95-105`).
8. **Never repeats.** `PerInstrumentSeq::stamp` saturates, which market-by-price keeps (`seq.rs:62-68`). `OrderLowering` stamps through a checked form instead, `PerInstrumentSeq::try_stamp`, which returns `None` once the series has stated `u32::MAX` and changes nothing. A delta that would need a number past `u32::MAX` is refused as `OrderLoweringError::SequenceExhausted`, stamping nothing. The runtime ends the process through the consistency guard, as `Inconsistency::SequenceExhausted`, so the restart begins a new era. Saturating would repeat `u32::MAX`; subscribers would discard every later delta as a duplicate, and the book would stop with no sign. A reset cannot help, because the recovery snapshot states the series where it is. Open question 9 asks the spec for the procedure.

#### The depth sequence and the era

`OrderLowering` and `DepthLowering` each own one `PerInstrumentSeq`, and the two never meet. Both are indexed by `InstrumentRef`, unique across the process because one instrument table mints every handle (`instrument.rs:92-103`, `publisher.rs:834-848`). So one `OrderLowering` serves every shard, as one `DepthLowering` does. `Per-Instrument Seq` is minted per channel instance and instrument (`spec.md:134`), so a shard's two depth feeds, if allowed, would be two series.

The era is the process for both. `EraStore::begin_era` runs once per feed at composition (`run.rs:1109`, `:1117`), the sequencer is told its era once (`sequencer.rs:12-18`), and the lowerings are built once in `Publisher::new` (`publisher.rs:875-876`). A new `Reset Count` comes only from a restart, which builds a new lowering. `sequence_mut` exists so an in-process era change could call `end_era`, as on `DepthLowering` (`depth.rs:60-66`). Nothing calls it, and Decision 11 keeps it that way. `Publisher::order_lowering_mut` mirrors `depth_lowering_mut` (`publisher.rs:1672-1679`) for tests.

#### Decision 4: one depth feed per shard, refused at load

A shard's blocks may name `top-of-book` and one of `market-by-price` or `market-by-order`. A shard naming both depth specs is refused with `StartupError::TwoDepthFeedsOnOneShard { shard, first, second }`, checked beside `ShardSpecsDisagree` (`rust/publisher/dz-publisher-runtime/src/config.rs:1794-1822`).

Why: the runtime keeps one snapshot rotation per shard (`publisher.rs:788-799`, built at `:862-870`), one list of owed recovery snapshots keyed by instrument (`publisher.rs:772-774`), and pulls one book shape per snapshot. Two depth feeds on a shard need each of those per feed, and the adapter would answer both snapshot calls from one book. No venue asks for that. The lowering is ready for it, so lifting the refusal later is a runtime change only.

**The remedy is separate processes.** Moving the second depth feed to a shard of its own does not work: every shard carries the same specifications, so market-by-price on one shard and market-by-order on another is refused as `ShardSpecsDisagree`. A venue that publishes both depth feeds runs market-by-order and market-by-price in separate processes, each with its own `[refdata] state_dir`. The error's text and `BRINGING-UP-A-FEED.md` say so. The rule that every shard carries the same specifications does not change.

Rejected: allowing it now. It doubles the rotation, the owed list, the hold and the in-flight slot for a configuration nobody runs.

#### `Snapshot ID`

One counter per `OrderLowering`, from 1, taken at `open_snapshot`, as `take_snapshot_id` does (`depth.rs:300-305`). One counter for every instrument and shard is monotonic per channel instance and instrument (`spec.md:519`), which is all the wire asks. It wraps at `u32::MAX`, as depth's does: at 100 snapshots a second, past a year of one process.

### 3.3 The order snapshot (#261)

#### Decision 5: the framer writes into a buffer the caller owns

`rust/publisher/dz-publisher-lowering/src/order_snapshot.rs`:

```rust
/// One instrument's resting orders, captured: the begin and the end. The
/// orders are in the buffer the framer was opened on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrderSnapshot {
    pub begin: SnapshotBegin,
    pub end: SnapshotEnd,
}

/// The `OrderSnapshotSink` an adapter writes its resting orders into.
pub struct OrderSnapshotFramer<'b> {
    instrument: Instrument,
    anchor_seq: u64,
    snapshot_id: u32,
    last_instrument_seq: u32,
    timestamp_ns: u64,
    orders: &'b mut Vec<SnapshotOrder>,  // cleared at open, capacity kept
    refused: Option<LoweringError>,      // the first, as `snapshot.rs:56-58`
}

impl OrderSnapshotSink for OrderSnapshotFramer<'_> {
    fn order(&mut self, order: RestingOrder<'_>);
}

impl OrderSnapshotFramer<'_> {
    pub fn finish(self) -> Result<OrderSnapshot, LoweringError>;
}
```

Reused from `SnapshotFramer`, and why:

- **The sink cannot fail, and the first refusal is kept** (`snapshot.rs:34-43`, `:62-80`). The adapter is inside its own loop over its book and has nothing to do with one refusal.
- **`finish` refuses the whole snapshot** for any refusal (`snapshot.rs:114-123`). A subscriber cannot tell a refused order from a lost one.
- **`Total Orders` is the count written**, with `u32` overflow refused as `total_orders`, as `total_levels` is (`snapshot.rs:125-132`).
- **`Last Instrument Seq` and the `Snapshot ID` are taken at open** (`snapshot.rs:186-188`).
- **The whole `Instrument` is held**, so a contract factor applies to a snapshot as to the deltas it anchors (`snapshot.rs:47-50`). The refusal fields are `snapshot_price` and `snapshot_qty` (`snapshot.rs:67`, `:74`).

What differs:

- **The buffer is borrowed, cleared at open, and keeps its capacity.** An order snapshot of a deep book is thousands of orders, and `SnapshotFramer` allocates its `Vec` per snapshot (`snapshot.rs:197`). With a buffer the runtime keeps per channel, a capture allocates only while that channel's deepest book grows, which is retained state. It also lets the runtime hold a captured snapshot across ticks (Decision 12).
- **No `Depth Bound`** (`spec.md:513-521`).
- **Each order carries its own `Order ID`, `Side`, `Order Flags` and `Enter Timestamp`** (`spec.md:533-543`), mapped by Decision 2's functions.
- **No duplicate-`Order ID` check.** `SNAP.SNAPSHOT_ORDER_NO_DUP_ORDER_ID` is a MUST (`tools/conformance/engine/mbo.go:38`), but checking it costs a set per capture. Each resting order once is the adapter's contract (Part 2, Decision 4), and the CI suite judges it.

#### Capture is atomic

The runtime captures by reading the anchor, opening the framer, and calling `snapshot_orders` once, in the tick body, under the adapter lock (`run.rs:1642`). No event can reach the publisher meanwhile: in the inline model the drivers and the tick share one task, and in the threaded model events are applied between batches under the same lock. So the book, the anchor and `Last Instrument Seq` describe one point (`spec.md:719`).

A capture may land between two payloads of one batch. The snapshot is the exact state after the deltas sent so far, and the wire promises consistency only at boundaries (`spec.md:464`; open question 14).

#### Into datagrams

`FeedPipeline::send_order_snapshot` pushes `begin`, each order and `end` through `ChannelEgress::push` on the snapshot role, as `send_snapshot` does (`pipeline.rs:494-527`). The egress decides every boundary: a message that does not fit flushes the open datagram and starts a new one (`egress.rs:286-320`). A datagram holds 1,208 bytes of messages (`MAX_DATAGRAM_SIZE` 1,232 less the 24-byte header, `rust/codec/dz-edge-core/src/constants.rs:33`), so 27 orders of 44 bytes fill one (`spec.md:772`). The begin takes 36 bytes and the end 20.

| Orders | Datagrams | Why |
|---|---|---|
| 0 | 1 | begin and end, 56 bytes (`spec.md:527`) |
| 26 | 1 | 36 + 26 x 44 + 20 = 1,200 |
| 27 | 2 | the 27th order does not fit beside the begin |
| 53 | 2 | the second holds 27 orders and the end: exactly 1,208 |
| 54 | 3 | the 54th order does not fit |
| 10,000 | 371 | 26, then 369 datagrams of 27, then 11 and the end |

The snapshot flag is the builder's (`datagram.rs:262-267`). No market-by-order code sets or reads it. The three snapshot messages list only the snapshot role (Part 1), so the builder refuses them anywhere else (`datagram.rs:324-329`). Groups for two instruments never interleave on one channel (`spec.md:523-525`), because a channel has one snapshot in flight (Decision 12).

#### Decision 6: `Anchor Seq` is the last mktdata datagram sent

The wire defines the anchor as the mktdata `Sequence Number` at capture: "every delta in datagrams with `Sequence Number <= Anchor Seq` has been applied, and none after" (`spec.md:584-586`). A subscriber discards buffered deltas at or below it (`spec.md:650`). So the anchor is the number of the last mktdata datagram that left before the capture.

`anchor_sequence` returns the next number instead (`pipeline.rs:843-858`). After a capture, the instrument's next delta lands in that datagram, and a subscriber applying the snapshot discards it, sees a per-instrument gap, and waits a cycle. The checker judges it too: `SNAP.ANCHOR_IS_MKTDATA_SEQ` is a violation when the anchor exceeds the highest mktdata `Sequence Number` seen and that series is gapless (`tools/conformance/engine/gate.go:1199-1214`).

So market-by-order uses a new `FeedPipeline::capture_anchor(now_mono_ns, send_ts_ns) -> Option<u64>`:

1. Flush the open mktdata datagram, as `anchor_sequence` does.
2. If the series is still at 0, nothing has been sent this era: send a `Heartbeat`, so datagram 0 exists before the capture.
3. Return the next number minus one.

Step 2 exists because the wire has no anchor that means "before datagram 0" (open question 15). An anchor of 0 with no datagram 0 sent would make a subscriber discard the first datagram's deltas, which come after the capture. It costs at most one heartbeat per channel per era.

A lost datagram does not change the rule: its number was spent before the send (`egress.rs:364-365`). The reset's anchor is unchanged: it is the datagram the reset takes (`publisher.rs:2218-2228`, `spec.md:734`), which is also the last mktdata datagram sent when the recovery is captured.

Market-by-price keeps `anchor_sequence` here. Changing it changes `tests/snapshot.rs:162-185` and `:420-444` and the market-by-price output, so it is a follow-up.

### 3.4 `Liquidation` packing (#259, the lowering half)

#### Decision 7: lowered from the lowered `Trade`, packed as a pair

`rust/publisher/dz-publisher-lowering/src/liquidation.rs`:

```rust
/// A `Liquidation` for a trade already lowered.
pub(crate) fn lower(instruments: &InstrumentTable, instrument: InstrumentRef,
    trade: &Trade, liquidation: &dz_adapter_core::Liquidation<'_>)
    -> Result<Liquidation, LoweringError>;
```

`Lowering::lower_liquidation` and `DepthLowering::lower_liquidation` call it in #259, as both call `trade::lower`; `OrderLowering::lower_liquidation` joins them in #261. It copies `Instrument ID`, `Source ID` and `Trade ID` from the lowered `Trade`, so the join key (`top-of-book/spec.md:315`) is equal by construction, not by two reads of one event. A trade with no ID gives `Trade ID` 0 (rule "One liquidation path"). `Mark Price` is scaled with `price_for`, named `mark_price`; `None` writes 0. `user: None` writes twenty zero bytes. The flags and method bytes come from Part 2's typed fields through exhaustive functions; `LiquidationMethod::Unknown` writes `0xFF`.

**Where the egress decides datagram boundaries.** In `ChannelEgress::push_inner`, a push that meets `DatagramFull` or `MessageCountExhausted` flushes and retries once on a new datagram (`egress.rs:286-320`). Two separate pushes cannot keep a pair together: the second can fail after the first went in, and the flush divides them (`datagram.rs:270-277`). `push_pair` already solves this for `InstrumentDefinition` and its `StrikeInterval` (`pipeline.rs:597-616`): `DatagramBuilder::push_pair` writes both or restores the builder (`datagram.rs:290-303`), and `ChannelEgress::push_pair_inner` retries the pair on a new datagram (`egress.rs:324-346`). `dz-publisher-egress/tests/pairs.rs` covers it.

**The pipeline.** `FeedPipeline::send_trade` gains `liquidation: Option<&Liquidation>`. With `None` it is today's call. With `Some`, a packing feed calls a new `pack_mktdata_pair`, which is `pack_mktdata` (`pipeline.rs:931-952`) over `push_pair`, keeping its rule that a sequence change means the open datagram left. A feed that sends at once (inline top-of-book) pushes the pair and flushes. The order is `Trade`, then `Liquidation`.

**Refusals.** The trade is lowered first. If it refuses, both are dropped and one refusal is counted, the trade's: a liquidation alone annotates nothing. If only the liquidation refuses, the trade is sent alone and the liquidation's refusal is counted, field `mark_price`. The tape stays whole.

**Which feeds.** Every feed of the shard that carries the trade. `0x08` is byte-identical across the family (`spec.md:178`), so sending it on one feed and not another would make two tapes of one venue differ. In #259 that is top-of-book and market-by-price. Market-by-order follows in #262.

A trade with no liquidation produces the bytes it does today, on every feed.

### 3.5 `Trade` and `Liquidation` routing (#250 item 6)

#### Decision 8: the shard's one value, on market-by-order too

The routing table in `publisher.rs:20-28` becomes:

| Event | Top-of-book | Market-by-price | Market-by-order |
|---|---|---|---|
| `Quote` | `0x03` | none | none |
| `Trade` | `0x04` | `0x04` | `0x04` |
| `Trade` with a liquidation | `0x04` + `0x08` in one datagram | the same | the same |
| `Level`, `Clear` | none | `0x40`, `0x41` | none |
| `OrderAdd`, `OrderCancel`, `OrderExecute` | none | none | `0x10`, `0x11`, `0x12` |
| `batch_boundary` | none | `0x13` | `0x13` |
| `desynchronised` | none | `0x14` | `0x14`, and the hold |
| `book_lost` | the process exits | the process exits | the process exits |
| a pulled snapshot | none | `0x20`/`0x42`/`0x22` | `0x20`/`0x21`/`0x22` |

The wire makes `Trade` on market-by-order byte-identical to top-of-book's (`spec.md:160`, `:178`), and requires it beside the executes where the venue has a trade concept (`spec.md:710`). So the trade is lowered once, as today (`publisher.rs:2410-2421`), and the same value goes to the shard's top-of-book feed and its depth feed, whichever that is. Rejected: deriving a `Trade` from a run of `OrderExecute`s. The adapter knows its venue's trade; a derived one would differ from top-of-book's.

Within a datagram, messages keep event order. Whether the `Trade` comes before or after its `OrderExecute`s is the adapter's order (open question 19).

**The threaded measurement.** Under the threaded model a trade on a shard with two feeds is measured once: on top-of-book where its copy left, on depth as a fallback (`publisher.rs:2433-2506`, `pipeline.rs:801-818`). "Depth" there means the shard's depth feed, whichever it is.

**Reference data on market-by-order.** The feed does not carry `0x09` (Part 1, Decision 3). `FeedPipeline::pack_definition` pushes a definition with a strike as a pair with its `StrikeInterval` (`pipeline.rs:597-616`), which the builder would refuse on market-by-order as `NotCarriedByFeed`, taking the definition with it. So on a feed whose `CARRIES` lacks `0x09`, `pack_definition` pushes the definition alone (#262).

### 3.6 Recovery (#250 item 7)

#### Decision 10: reset, hold, capture, send whole, release

`desynchronised(instrument, reason)` on a shard whose depth feed is market-by-order:

1. **Announce.** Read the anchor off the shard's market-by-order pipeline with `anchor_sequence` (flush, then the next number), lower the reset with that number, and send it alone, as today (`publisher.rs:2218-2261`; alone per `dz-publisher-runtime/tests/instrument_reset.rs:80`). `New Anchor Seq` is the reset's own datagram (`spec.md:734`).
2. **Owe and hold.** Push `(instrument, anchor)` onto `owed` (`publisher.rs:2263-2267`) and mark the instrument held.
3. **Drop while held.** An order add, cancel or execute for a held instrument is dropped before lowering and counted (`Publisher::held_for_recovery`, beside `unroutable`). It spends no number. `Trade` and its `Liquidation` still go out: they carry no `Per-Instrument Seq` and are not book deltas.
4. **Capture on the next tick**, in the owed loop (`run.rs:1722-1727`), at the owed anchor (`snapshot_anchored_at`, `publisher.rs:1208-1223`).
5. **Send it whole, in the same tick body.** No pacing for a recovery (Decision 12).
6. **Release the hold** once the `SnapshotEnd` has been pushed and flushed.

Why the hold is right and lossless. The publisher MUST pause deltas for `I` until the recovery snapshot is emitted, and resume after its `SnapshotEnd` (`spec.md:735-737`). The checker grades it: a delta for `I` before the recovery completes is a `RESET.SNAPSHOT_FOLLOWS` violation (`gate.go:922-945`). Dropping is lossless because the capture comes later and reads the adapter's book as emitted, which includes every dropped event. No number was spent on them, so `Last Instrument Seq` is still the counter's value at the reset, and the next delta after release is that plus one.

Why the recovery is sent whole. If it spread over ticks, events for `I` arriving between the capture and the `SnapshotEnd` could neither be sent (the rule above) nor dropped (the captured book lacks them). Capturing and sending in one tick body leaves no such point. Recoveries are rare and per instrument.

Market-by-price is unchanged: no hold, and its levels between reset and recovery are absolute. A follow-up applies the hold there too.

| Case | What happens | Why |
|---|---|---|
| The capture refuses (`NotReady`, a lowering refusal) | The debt stays owed with the same anchor and the hold stays. Retried next tick, reported on the decade schedule (`run.rs:1455-1480`) | The anchor stays valid while nothing for `I` is sent. Market-by-price drops the debt (`run.rs:1711-1715`); for market-by-order that would hold `I` forever |
| A second reset before the capture | A new reset, a new anchor. `owed_snapshots` keeps the later one (`publisher.rs:936-948`) | The second reset told subscribers to discard anything older |
| Another instrument's paced snapshot is in flight on the channel | In the tick body, `Publisher::recover_owed` leaves the debt owed and `I` held until that snapshot ends. A capture called directly that finds the slot busy sends the snapshot in flight whole first, charges it to the pacer (3.7), then captures. Either way the group ends before the recovery begins | Let it complete first (`spec.md:736`); groups never interleave (`spec.md:523`). The tick body seldom waits: a reset already finished whatever was in flight on its channel (next row) |
| Any paced snapshot is in flight on the channel when a reset is to be sent | That snapshot is finished whole first, then the `InstrumentReset` goes out. The finish is exempt from the pacing bound and charged to the pacer as debt (3.7) | The wire allows either order, but the pinned checker drops the channel's open snapshot on any reset (`2cc7b92`, `tools/conformance/engine/gate.go:460-462`) and would flag the group's rest. A follow-up raises that checker behavior upstream, and another holds the reset instrument's deltas instead of finishing at once |
| `I`'s own periodic snapshot is in flight when `I` is reset | By the row above, it is finished whole before the `InstrumentReset` goes out. Subscribers apply it as any snapshot, the reset then discards `I`'s book, and the recovery follows on the next tick | Neither option of `spec.md:495` arises, because no snapshot of `I` is in flight when the reset is sent. Aborting the group instead would leave it without an end, a `SNAP.BEGIN_ORDER_END_GROUPING` violation (`gate.go:1219-1230`) |
| The rotation reaches a held instrument | Skipped; it comes back next lap | The recovery covers it |
| The instrument is withdrawn while held | The debt and the hold are dropped | It left the manifest (`spec.md:694`) |
| The shard has no depth feed | Counted unroutable, as today (`publisher.rs:2209-2217`) | |

The hold is a `Vec<bool>` by handle, grown to the largest handle held: retained state bounded by the admitted set.

#### Decision 11: the channel-wide case

"For channel-wide inconsistency, the publisher MUST bump `Reset Count` and restart the session rather than emit many `InstrumentReset` messages" (`spec.md:739`).

`book_lost(reason)` (Part 2, Decision 8) records `Inconsistency::BookLost { reason }` in the consistency guard (`rust/publisher/dz-publisher-runtime/src/guard.rs:269-304`). The next tick returns `Exit::ConsistencyGuard` (`publisher.rs:1128-1134`), the teardown sends the final manifest and `EndOfSession` (`publisher.rs:1455-1498`), and the supervisor's restart begins a new era: `EraStore::begin_era` bumps `Reset Count` on every port of every feed, and the new lowerings, pipelines and batch counters start again. It applies whatever the depth feed: a market-by-price book that is wholly lost is the same case.

Rejected:

- **An in-process `Reset Count` bump.** The era is handed to the sequencer once (`sequencer.rs:12-18`). The era file, three sequencers per feed, both lowerings, the owed list, the hold, the in-flight snapshots and the reference-data cycle all assume one era per process, and the new era must be persisted before its first datagram. That is a redesign of the egress for a rare event.
- **One reset per instrument.** The wire forbids it for this case.

The exit ends every shard of the process, not only the shard whose book was lost. That is the cost of one process holding several engines, stated in `BRINGING-UP-A-FEED.md`.

### 3.7 Snapshot rotation and pacing (#250 item 8, #263)

The rotation paces *between* instruments: one per tick at most, from `cycle / published` (`rotation.rs:15-20`, `:125-128`). Each snapshot goes out whole in the tick that took it (`pipeline.rs:494-527`). The module note names the gap: "a single instrument whose book is enormous still goes out as one group" (`rotation.rs:86-91`). A book of 10,000 orders is 371 datagrams, about 450 KB in one burst from one sender. A buffer on the path drops part of it, the group arrives short, and a cold-starting subscriber waits a whole cycle.

#### Decision 12: capture once, send over ticks

Three rules keep the pacing honest. On the live path the pacer reads the clock after capture, so time a capture took is not spent as allowance twice. A lap counts as late only for the delay a busy snapshot slot caused, not for scheduler overhead, since raising `snapshot_rate` cannot fix the latter. When a replay's cursor is spent, its ticks drain: they finish the snapshot in flight and serve owed recoveries, and start no new periodic capture.


- **One snapshot in flight per channel.** Each depth feed holds an in-flight slot: the captured begin and end, the buffer of orders (or the `Snapshot` of levels), and a cursor. A shard with a snapshot in flight does not capture another.
- **A rate per channel.** `[[feed]] snapshot_rate`, in datagrams per second, on depth feeds only. Default 800. Refused at 0 and on a feed with no snapshot port (`StartupError::SnapshotRateWithoutPort`, beside `SnapshotCycleWithoutPort` at `config.rs:1595-1599`).
- **A debt on the clock.** A new `SnapshotPacer` accrues `rate x elapsed` and caps the allowance at one tick's worth, `B = max(1, ceil(rate x TICK))`, which is 8 at the default. Each tick sends whole datagrams while the allowance holds one. Over any window `W`, a channel sends at most `B + rate x W` snapshot datagrams. It reads the clock rather than counting ticks, for the reason the rotation does (`rotation.rs:230-233`): a late tick does not shift the schedule, and the cap stops it doubling up.
- **Per tick:** pack messages in order and stop before the one that would open datagram `allowance + 1`, then flush. Every datagram but a snapshot's last leaves full.
- **Live messages keep flowing.** The paced sends are on the snapshot port only.
- **Two exemptions from that bound.** Recovery snapshots are sent whole, through `send_recovery` (Decision 10). And a paced snapshot in flight is sent whole, at once, when its channel cannot wait for the pacer: a reset for any instrument on the channel (Decision 10's table), a capture that finds the slot busy, an exhausted channel, a teardown, or a replay's last tick. The second is a burst: for the 10,000-order book above, up to about 363 snapshot datagrams in one tick, the 371 less the first tick's 8. `pacing.rs` states the exemptions next to the bound.
- **A finish is charged as debt.** `finish_snapshot` charges what it sent with `SnapshotPacer::charge`, and the allowance goes below zero by that much. Later readings repay it at the rate before the channel sends another paced datagram: about 450 ms for 363 datagrams at 800 per second. So the next capture waits rather than adding a full burst on top. The bound, restated: over any window `W` that ends with the debt repaid, the channel sends at most `B + rate x W`, the finished datagrams included. A recovery goes through `send_recovery` and charges nothing: its exemption is its own.
- **Captures stay at most one per tick for the process** (`publisher.rs:1391-1398`). The sends of different channels proceed in parallel, each at its own rate.

Why per channel. Each channel's snapshot role is its own port and socket (`pipeline.rs:157-164`), and the wire separates the snapshot port so operators can rate-limit it per port (`spec.md:71`). A process-wide rate would let one deep book starve every other channel's rotation.

Why 800. It is 8 datagrams per tick, about 7.9 Mbit/s at full size. A market-by-price snapshot is a few datagrams (`SnapshotLevel` is 32 bytes, so 8 datagrams hold about 300 levels), and every snapshot up to that size still leaves in the tick that took it, byte for byte as today. The wire's reference scale is 100,000 orders over 350 instruments on a 15 s cycle (`spec.md:782-785`), about 4,050 datagrams per cycle or 270 a second. At 800, a 15 s cycle carries 12,000 datagrams, about 320,000 orders.

**Atomic capture still holds.** The anchor, `Last Instrument Seq` and `Snapshot ID` are fixed at capture, and sending later changes none of them. Deltas for the instrument keep going out on mktdata above the anchor, and a subscriber buffers them until `SnapshotEnd` and applies them after (`spec.md:636-652`). That is the arrangement the wire was written for (`spec.md:719-723`).

**Saying when the cycle cannot be met.** The rate cannot be checked against the cycle at load, because the divisor is the books' sizes and the published count (compare `rotation.rs:74-83`). So:

- **At startup**, each depth feed with a cycle prints its capacity: "`<feed>` on shard `<shard>`: `snapshot_rate` `R` carries at most `R x cycle` snapshot datagrams per `snapshot_cycle`, about `N` orders", with `N = R x cycle x 27` for market-by-order and the level equivalent for market-by-price.
- **At run time**, `SnapshotRotation` records when each lap starts. A lap longer than `cycle` is counted (`Publisher::snapshot_laps_late`), printed on the decade schedule, and named in the exit report, beside `snapshot_schedule_overruns` (`publisher.rs:1378-1389`).

**Where it runs.** The tick body's snapshot step becomes three steps, in order: the owed recoveries, captured and sent whole; at most one periodic capture, if the shard's slot is free; then the paced sends of every in-flight slot. All three follow `Tick::snapshots` (`run.rs:1739-1743`). Under `Snapshots::At(ns)` the pacer accrues on recorded time, so a replay's snapshot datagrams fall on recorded time too. Under `Snapshots::Skip` nothing is captured or sent. The recovery step runs whatever `Snapshots` says. The level path gets the same slot and pacer, holding the `Snapshot` value `finish` returns (`snapshot.rs:134-150`).

Memory: one order buffer per market-by-order channel, grown to the deepest book captured. At 100,000 orders that is about 4 MB.

### 3.8 The runtime feed (#262)

#### Decision 13: the specification and the shard

**`FeedSpec::MarketByOrder`** in `rust/venue/dz-venue-composition/src/config.rs:297-305`. `ALL` gains it, `SUPPORTED` becomes `"top-of-book, market-by-price, market-by-order"`, `as_str` reads `<MarketByOrder as WireFeed>::NAME`, `port_roles` is the three roles, and `has_snapshot_port` is `true` (`config.rs:309-352`). `FeedSpec` is not `#[non_exhaustive]`, so every match breaks until it handles the new value (`config.rs:286-296`), `compose_feeds` first (`run.rs:1100-1121`).

**`impl EmittedFeed for MarketByOrder`** beside the other two (`rust/publisher/dz-publisher-runtime/src/config.rs:862-873`).

**The document.** No new required key. The three ports and the cycle are the depth feed's:

```toml
[[feed]]
spec          = "market-by-order"
shard         = "default"
channel_id    = 0
source_id     = 32768
group         = "233.252.0.10"
mktdata_port  = 7000
refdata_port  = 7001
snapshot_port = 7002
snapshot_cycle = "15s"
# snapshot_rate = 800   # datagrams per second; #263
```

`SnapshotPortRequired`, `SnapshotPortNotCarried`, `PortsCollide`, `SnapshotCycleWithoutPort`, `ZeroPort` and `ShardSpecsDisagree` apply as they are, because they read `has_snapshot_port` (`config.rs:1544-1599`). `TwoDepthFeedsOnOneShard` is new (Decision 4).

**`ShardFeeds`** (`publisher.rs:149-161`) replaces `market_by_price: Option<FeedPipeline<MarketByPrice>>` with `depth: Option<DepthPipeline>`:

```rust
pub enum DepthPipeline {
    MarketByPrice(FeedPipeline<MarketByPrice>),
    MarketByOrder(FeedPipeline<MarketByOrder>),
}
```

The shared methods (`shard`, `channel_id`, `source_id`, `feed`, `snapshot_cycle`, `send_trade`, `send_batch_boundary`, `send_instrument_reset`, `flush_mktdata`, `live_held_since`, the arrival and token calls, `mktdata_route_down`, the heartbeat and manifest calls) dispatch through one private macro. `ShardFeeds::market_by_price()` stays as an accessor that matches the variant, and `market_by_order()` is added.

Why an enum when the type's doc rejects one (`publisher.rs:143-148`). That rejection was of an enum over every combination of feeds, where the variant holding both pads every entry. Here both variants hold a `FeedPipeline<F>` whose only `F`-typed field is `PhantomData` (`pipeline.rs:232`), so they are one size, and the enum makes Decision 4 a type fact.

**`compose_feeds`** gains the `MarketByOrder` branch, with `eras.begin_era::<MarketByOrder>(..)`, and builds `ShardFeeds::new(top_of_book, depth)`. A second depth block on one shard returns `TwoDepthFeedsOnOneShard`, unreachable from a resolved document, for the reason `ShardWithNoFeed` is returned rather than asserted (`run.rs:1075-1085`).

**The three ports.** `Ports { mktdata, refdata, snapshot: Some(..) }`, each its own `ChannelEgress` and series (`pipeline.rs:166-171`, `:286-288`), numbered in the feed's one era (`pipeline.rs:243-246`).

#### The pipeline

`packs_live` is true for `MarketByPrice` and `MarketByOrder` (`pipeline.rs:300`); the wire requires packing on market-by-order mktdata (`spec.md:708`). New methods: `send_order_add`, `send_order_cancel`, `send_order_execute`, each `live_mktdata` (`pipeline.rs:874-893`); `send_batch_boundary` and `take_batch_id`, generic over a depth feed (Decision 9); `send_order_snapshot` (3.3) and its paced form (3.7); `capture_anchor` (Decision 6). `send_trade` takes the optional liquidation (Decision 7). `send_instrument_reset`, the heartbeat, `EndOfSession`, the definitions and the manifest are already generic.

#### The publisher

`Publisher` gains `orders: OrderLowering`, built once beside `depth` (`publisher.rs:753-756`), the hold, the in-flight slots, and `held_for_recovery`. The order branches of `EventSink::event` (`publisher.rs:2302-2625`) follow the `Level` branch (`publisher.rs:2512-2570`):

1. Resolve the shard. If no market-by-order feed carries it, count unroutable and return.
2. If the instrument is held, count `held_for_recovery` and return.
3. Lower. On `OrderLoweringError::Refused`, `Refusals::record`, then reset and hold the instrument with `RESET_PUBLISHER_INCONSISTENCY` (3.1, "What a refusal leaves on the wire"). On `SequenceExhausted`, flush what the channel has packed, end the shard's depth feed, and record `Inconsistency::SequenceExhausted { channel_id, instrument_id }`. The next tick exits through the consistency guard, as for `BookLost` (Decision 11).
4. Send on the shard's market-by-order pipeline, record the arrival, and `settle_live`.

`flush_live`, `flush_expired_live`, `settle_live`, `depth_shard`, `market_by_price_carries` and the snapshot rotation's construction (`publisher.rs:1882-1987`, `:1265-1272`, `:1717-1720`, `:862-870`) read the shard's depth feed instead of its market-by-price feed.

`periodic_snapshot`, `periodic_snapshot_at` and `snapshot` return `Captured { instrument, anchor_seq, snapshot_id, count }` in place of the level `Snapshot`: with pacing a snapshot is captured in one tick and sent over several, and the two depth feeds capture different shapes.

#### Decision 9: the batch boundary on every shard's depth feed

The method names no shard (Part 2, Decision 3), so the publisher's `batch_boundary` sends one `BatchBoundary` on every shard's depth feed, market-by-price or market-by-order. For each channel:

- The channel picks the number with `FeedPipeline::take_batch_id(stated)`, by the rule "One batch boundary": `None` gets the last ID the channel sent plus one, 1 first; `Some(id)` goes out as its low 32 bits when they rise above the last, and otherwise gets the last plus one, which the publisher counts once per boundary in `batch_ids_replaced`. The last ID lives on the depth feed's `FeedPipeline`, beside its mktdata sequencer, because it belongs to the channel instance and its era as `Sequence Number` does. The last plus one wraps at `u32::MAX`, where no 32-bit series can rise further. Nothing resets it within the process, because the era is the process (Decision 11); the restart builds a new pipeline.
- The number is then lowered with `lower_batch_boundary`. Every channel sees the same boundaries, so a stated ID whose low bits rise is the same value on every channel.

Then each of those shards' packed live datagrams is flushed. The batch is complete, so holding its last datagram for `MAX_LIVE_HOLD` or for the next batch's events delays the whole batch for nothing.

A boundary on a shard the batch did not touch states an empty batch, which reads correctly: nothing on that channel changed (open question 13). Rejected: tracking which shards a batch touched. That needs per-batch state, and saves one 16-byte message on a quiet channel. With no depth feed in the process, the boundary is counted unroutable.

Market-by-price gains this send for the first time. An adapter that states no boundary sends none, so its output does not change. One that does now meets market-by-price's MUST (`market-by-price/spec.md:511`).

### 3.9 Metrics (#264)

#### Decision 14

**`EgressMessageType`** (`rust/publisher/dz-publisher-metrics/src/labels.rs:512-545`) gains `Liquidation` (`liquidation`) in #259, taking `ALL` from 13 to 14, and `OrderAdd`, `OrderCancel`, `OrderExecute`, `BatchBoundary` and `SnapshotOrder` (`order_add`, `order_cancel`, `order_execute`, `batch_boundary`, `snapshot_order`) in #264, taking it to 19. `SnapshotBegin`, `SnapshotEnd` and `InstrumentReset` are shared labels: the message types are the family's names, and the `feed` label on the per-channel series tells the two depth feeds apart.

**These land before #262.** `ChannelEgress::push` takes the label for every message (`egress.rs:196-202`), so the send path cannot compile without them.

**The port-role mirror** (`labels.rs:650-689`) checks each new value against its codec type, including `dz_edge_mbo::SnapshotBegin` and `SnapshotEnd` against the shared values. A message type added without a port role fails it.

**The feed label** is `Feed::NAME`, `market-by-order`, as `ChannelLabels::feed` already takes for the others (`rust/publisher/dz-publisher-metrics/src/lib.rs:114-121`, `:157-168`). No code change: a README change, and a test that pre-creates a market-by-order channel's sequence series on all three roles.

**`event_kind`.** The family has two values, `book_update` and `trade` (`labels.rs:452-469`), set by the normative playbook. An order add, cancel or execute is a `book_update`. A trade, with or without a liquidation, is a `trade`. A batch boundary records no arrival: it carries no venue event. `event_kind` (`publisher.rs:2076-2085`) names the new variants instead of reaching the wildcard. Rejected: new values such as `order_add`. That changes a normative family's label set for a split the per-message-type egress counters already give.

**The lowering refusals carry no `event_kind`.** #264 asks for "`event_kind` on the lowering refusals". That family carries `reason` only (`rust/publisher/dz-publisher-metrics/src/metrics/lowering.rs:23-38`), so the label has nowhere to land, and the reason, not the event, is what the operator acts on. #264 maps the order variants onto `event_kind`'s two values on the families that already carry it, and strikes the refusals item from the issue (Follow-ups).

**Buckets.** A datagram holds 1,208 bytes of messages. So a full datagram holds 20 quotes of 60 bytes, 23 trades of 52, 27 `SnapshotOrder`s of 44, 37 `OrderCancel`s of 32, and 21 `OrderExecute`s of 56. The quote and trade bounds today are 19, 20, 22 and 23 (`rust/publisher/dz-publisher-metrics/src/buckets.rs:43-73`). `messages_per_datagram_buckets` adds each capacity and one below it for `SnapshotOrder`, `OrderCancel` and `OrderExecute`, through three new constants derived from the codec sizes as `QUOTES_PER_DATAGRAM` is: `SNAPSHOT_ORDERS_PER_DATAGRAM`, `ORDER_CANCELS_PER_DATAGRAM` and `ORDER_EXECUTES_PER_DATAGRAM`. That is five new bounds, 21, 26, 27, 36 and 37, since 20 is already one. `OrderExecute` needs its own: without 21, a full datagram of 21 executes cannot be told from one of 20. `OrderAdd` is a `Trade`'s size, so 22 and 23 already bound it. The family is a proposal (`metrics/egress.rs:184-195`), so new bounds break no normative contract.

**Recovery.** `dz_publisher_book_recovery_total{outcome}` exists and nothing writes it (`metrics/book.rs:50`, `:109`). In #262 the owed loop writes `success` when a recovery's `SnapshotEnd` leaves and `failed` when its capture refuses, for both depth feeds. The family is normative and pre-created, so this adds no series.

`held_for_recovery`, `batch_ids_replaced` and `snapshot_laps_late` are counts on the publisher and lines in the exit report, as `unroutable` and `snapshot_schedule_overruns` are. No family: the normative set is closed (`publisher.rs:543-547`).

### 3.10 CI (#265)

#### Decision 15

A new suite, `rust/recorder/dz-recorder-e2e/tests/order_feed.rs`, composes the runtime over the harness's recording sinks, as `shared_channel_id.rs` does (`rust/recorder/dz-recorder-e2e/tests/shared_channel_id.rs:1-23`). It records each port role into an archive and, behind the `conformance` feature, runs `dz-conformance -feed mbo` with the three ports (`rust/recorder/dz-recorder-conformance/src/tool.rs:300-320`). The pinned tool already has the market-by-order checker (`rust-codec.yml:260-268`; `tools/conformance/engine/mbo.go`). The job runs `cargo test -p dz-recorder-e2e --features conformance` (`rust-codec.yml:302-306`), so the new file is picked up with no workflow change.

| Scenario | What the pinned checker judges |
|---|---|
| Adds, partial and full executes, cancels, with trades | `FIELD.ORDERADD_PRICE_BOUND`, `REF.EXEC_PRICE_BOUND` and `SNAP.RECONSTRUCTED_BOOK_MATCHES_SNAPSHOT` pass. `DELTA.PERINSTR_DENSITY` reports only violations; a negative control makes it fire. |
| Batch boundaries around each block | `BATCH.ID_MONOTONIC` reports only violations; a negative control, a falling `Batch ID`, makes it fire. v0.6.1 reports `BATCH.ATOMICITY_CONSISTENCY` only for an order left at zero remaining at a boundary, and reports nothing for it here. |
| A reset, events during the hold, the recovery | `RESET.SNAPSHOT_FOLLOWS`, `RESET.RECOVERY_SNAPSHOT_ANCHOR_MATCHES_RESET`, `RESET.NO_DANGLING_DELTAS_AT_OR_BELOW_ANCHOR` |
| A full cycle, with one book deep enough to pace over several ticks | `SNAP.*`, `SNAP.RECONSTRUCTED_BOOK_MATCHES_SNAPSHOT`, `SNAP.ROUND_ROBIN_COVERS_MANIFEST` |
| Two runs, the second in the next era, in one capture | `FIELD.ORDERADD_PRICE_BOUND` and `SNAP.RECONSTRUCTED_BOOK_MATCHES_SNAPSHOT` pass. `FRAME.MKTDATA_SEQ_START` and `DELTA.PERINSTR_NO_SNAPSHOT_RESET` report only violations, and v0.6.1 reports neither here. A tool-free test holds the restart. |

The reset scenario's checker test is checked in and ignored, with its reason, until the checker behavior in Follow-up 9 is fixed upstream. The runtime's own `order_recovery.rs` guards the reset, recovery, delta order meanwhile.

Two tests plant a violation. In one, the recorded mktdata datagram that holds one instrument's second order message is dropped and its successors renumbered down, so the per-instrument series skips while the datagram series stays gapless. The tool must report `DELTA.PERINSTR_DENSITY`, and the suite must fail on it. In the other, one batch boundary's `Batch ID` is rewritten below the last. The tool must report `BATCH.ID_MONOTONIC`, and the suite must fail on it. That rule is `should`, so the tool still exits 0, and only the suite's reading of the report catches it.

The harness gains an order-capable fake adapter, `market_by_order_feed()`, and a way to build the publisher in a stated era for the restart scenario, included by path from `dz-publisher-runtime/tests/harness/mod.rs` as the other suites include it.

**The recorder crates stay total.** Every `match` over `Event` there ends in a counting wildcard: the re-lowering counts `events_not_lowerable` (`rust/recorder/dz-recorder-relower/src/relower.rs:653-658`) and the venue derivation counts the event and writes no row (`rust/recorder/dz-recorder-venue/src/derive.rs:886-892`). The wire walk counts unknown Type IDs as `unknown_type` (`rust/recorder/dz-recorder-relower/src/wire.rs:480`), and a 36-byte `SnapshotBegin` as `undecodable`, since it dispatches on the Type ID alone. `dz-recorder-events` derives no row from them. #261 pins those counts over codec-built datagrams, and this suite asserts them over a recording, so the gap is visible.

### Docs to update

- `rust/publisher/dz-publisher-lowering/src/lib.rs:44-47`: the scope note names market-by-order, and the list at `:25-27` says each depth lowering stamps its own `Per-Instrument Seq`.
- `rust/publisher/dz-publisher-lowering/src/seq.rs:36-37`: which messages share each lowering's series.
- `rust/publisher/dz-publisher-runtime/src/publisher.rs:20-42`: the routing table (3.5), the hold, and the batch boundary.
- `rust/publisher/dz-publisher-runtime/src/pipeline.rs:32-46`: market-by-order packs live; a boundary flushes; a snapshot is paced.
- `rust/publisher/dz-publisher-runtime/src/rotation.rs:86-91`: the "what no arithmetic here survives" note, replaced by the pacing.
- `rust/adapter/dz-adapter-core/src/sink.rs:204-208`: the pause is true for market-by-order and pending for market-by-price.
- `rust/publisher/README.md:98-105`: remove the market-by-order row; rewrite the level-budget row as pacing within one snapshot, done. Add the one-depth-feed-per-shard rule, the batch boundary on both depth feeds, and the channel-wide exit.
- `rust/publisher/dz-publisher-metrics/README.md`: the new message types, `market-by-order` as a feed value, the `event_kind` mapping, the bucket bounds, the recovery family now written.
- `BRINGING-UP-A-FEED.md`: in "5. Configuration" (`:503`), the market-by-order block and `snapshot_rate` beside `snapshot_cycle` (`:524`); in "Checklists" (`:1349`), the market-by-order row; that a channel-wide loss restarts every shard; that a shard carries one depth feed, and a venue with both runs them in separate processes (Decision 4).

### Breaks

The workspace is pre-1.0 at 0.10.0. Everything below fits a minor release.

For implementors:

- **`dz_publisher_lowering`: additive.** `OrderLowering`, `OrderLoweringError`, `OrderSnapshot`, `OrderSnapshotFramer`, `lower_batch_boundary`, `lower_liquidation` on each lowering, `PerInstrumentSeq::try_stamp` and `set_last`. `LoweringError` does not change. Moving `reset_reason` and `aggressor_byte` is private.
- **`FeedSpec`: a new variant on a closed enum.** Every exhaustive match outside the workspace breaks, by design (`config.rs:286-296`).
- **`ShardFeeds::new`: signature.** `(top_of_book, market_by_price)` becomes `(top_of_book, depth: Option<DepthPipeline>)`. Callers: `compose_feeds` and the harness.
- **`FeedPipeline::send_trade`: signature.** Gains `Option<&Liquidation>`.
- **`Publisher::snapshot`, `periodic_snapshot`, `periodic_snapshot_at`: return type.** `Snapshot` becomes `Captured`.
- **`EgressMessageType`: new variants.** It is not `#[non_exhaustive]`; an outside match over it breaks.
- **Pacing (#263): additive.** `SnapshotPacer::charge` and `send_recovery` are new. `finish_snapshot` now charges what it sent to the channel's pacer as debt.
- **`StartupError`: new variants** `TwoDepthFeedsOnOneShard` and `SnapshotRateWithoutPort`. **`Inconsistency`: new variants** `BookLost` and `SequenceExhausted`.

For document authors: none. A document valid on `main` keeps its meaning. `market-by-order` and `snapshot_rate` were refused before, and a document with two depth feeds on one shard was refused as an unsupported spec, now by name.

For operators:

- A market-by-price snapshot larger than 8 datagrams now leaves over several ticks at the default rate. Its datagrams and anchor are unchanged.
- A reset on a channel with a paced snapshot in flight first sends the rest of that snapshot in one burst, above the `snapshot_rate` bound: about 360 datagrams in one tick for a 10,000-order book. The pacer charges the burst as debt, so the channel's next snapshot waits until the rate has repaid it, about 450 ms at the default. A buffer sized for `B` datagrams per tick on the snapshot port can drop part of such a burst.
- An adapter that states batch boundaries now puts `0x13` on market-by-price mktdata.
- `dz_publisher_book_recovery_total` starts counting.
- `dz_publisher_egress_messages_total{message_type}` and `dz_publisher_encode_duration_seconds{message_type}` gain six values, pre-created at 0. `dz_publisher_egress_messages_per_datagram` gains five bounds: 21, 26, 27, 36 and 37.

## Breaks

Every break in one table. All fit one minor release; each is named in its tag message.

| Who | Break | Kind | PR |
|---|---|---|---|
| `dz-edge-core` | `EncodeError::NotCarriedAtSize` breaks an exhaustive `match` | compile, outside the workspace | #258 |
| `dz-edge-mbp` | `MarketByPrice::SIZES` refuses a message of another layout under its Type IDs | behavior; none in the workspace | #258 |
| Every builder of `Event::Trade`, in and outside this repository | `liquidation` is a new field: every construction, and every destructure without `..`, adds it. 14 files in the workspace (Part 2, Decision 2) | compile | #259 |
| `Event` size | grows by `Option<Liquidation>`; the threaded queue holds `QUEUE_DEPTH` of them | memory | #259 |
| `FeedPipeline::send_trade` | gains `Option<&Liquidation>` | signature | #259 |
| `EgressMessageType` | gains `Liquidation` | compile, outside the workspace | #259 |
| `Event` | three order variants reach a consumer's `_` branch | behavior | #260 |
| `EventSink::batch_boundary`, `EventSink::book_lost` | an outside forwarder that does not forward them drops them silently | behavior | #260 |
| `Adapter::snapshot_orders` | an outside wrapper that does not forward it refuses every order snapshot, counted | behavior | #260 |
| `carried()` | refuses three more variants | behavior | #260 |
| `dz_adapter_uds::decode` | returns `Option<Record<'a>>` | signature | #260 |
| UDS records | kinds 6 (#259) and 7 to 10 (#260); an old reader skips them by length, and so loses a liquidation trade whole, uncounted. Upgrade publishers before any writer emits kind 6 | additive, rollout order | #259, #260 |
| `EgressMessageType` | five more variants | compile, outside the workspace | #264 |
| Operators | six new `message_type` values pre-created at 0; five new histogram bounds | exposition | #259, #264 |
| `FeedSpec` | `MarketByOrder` on a closed enum | compile, outside the workspace | #262 |
| `ShardFeeds::new` | takes `Option<DepthPipeline>` | signature | #262 |
| `Publisher::snapshot`, `periodic_snapshot`, `periodic_snapshot_at` | return `Captured` | signature | #262 |
| `StartupError`, `Inconsistency` | `TwoDepthFeedsOnOneShard`; `BookLost`, `SequenceExhausted` | compile, outside the workspace | #262 |
| Market-by-price mktdata | carries `0x13` when the adapter states boundaries | wire, additive | #262 |
| `dz_publisher_book_recovery_total` | starts counting | exposition | #262 |
| `StartupError` | `SnapshotRateWithoutPort` | compile, outside the workspace | #263 |
| Market-by-price snapshots above 8 datagrams | leave over several ticks | timing | #263 |
| Snapshot port, on a reset | the channel's paced snapshot in flight is finished in one burst before the reset, about 360 datagrams for a 10,000-order book, above the rate bound; the next snapshot waits for the debt | timing | #263 |
| `SnapshotPacer::charge`, `send_recovery` | new; `finish_snapshot` now charges what it sent to the pacer | additive; behavior | #263 |

## Follow-ups

Listed here, not opened by this design.

1. **Market-by-price's periodic anchor is one too high.** `anchor_sequence` returns the next datagram's number (`rust/publisher/dz-publisher-runtime/src/pipeline.rs:843-858`), pinned by `tests/snapshot.rs:162-185` and `:420-444`. Move market-by-price to `capture_anchor` (Part 3, Decision 6).
2. **The boundary docs promise a pause after a reset that the runtime never does.** `sink.rs:204-208` says "the runtime pauses the instrument". #262 makes it true for market-by-order and corrects the doc to say so. Apply the hold to market-by-price (Part 3, Decision 10).
3. **#264's "`event_kind` on the lowering refusals" has nowhere to go.** The refusals family carries `reason` only (`metrics/lowering.rs:23-38`). #264 should instead map the order variants onto `event_kind`'s two existing values (Part 3, Decision 14), strike the refusals item, and amend "Depends on #262", since it lands before #262. A per-event refusal view, if wanted, is a new label on a proposed family and its own issue.
4. **The recorder decodes and re-lowers market-by-order and `Liquidation`.** The wire walk dispatches on the magic as well as the Type ID, gains `MessageBody` variants, and the re-lowering runs `OrderLowering` and lowers the liquidation it now ignores.
5. **A dedupe rule that lets order events cross the threaded queue**, as a new `Order` variant (Part 2, Decision 5).
6. **Go `Liquidation` decoders** in `go/marketbyorder-parser` and `go/topofbook-parser`, which would make them readers of `liquidation-v3.bin`.
7. **`dz-adapter-check` snapshot steps.** If the runtime-model plan's follow-up A has not landed when #260 does, add `Snapshot` and `SnapshotOrders` to its issue text (Part 2, Decision 6).
8. **A batch boundary scoped to one shard**, `batch_boundary_on`, when a venue with several engines numbers their batches separately.
9. **Two behaviors of the pinned checker, raised in edge-feed-spec** (`2cc7b92`). It drops a channel's open snapshot on any `InstrumentReset`, including another instrument's (`tools/conformance/engine/gate.go:460-462`), which is why the runtime finishes a paced snapshot before sending a reset (Decision 10's table). And it judges the first delta after a reset while the recovery still sits in its snapshot-port reorder buffer, so a correct reset, recovery, delta sequence is flagged `RESET.SNAPSHOT_FOLLOWS` unless `-reorder-window` is 1. #265 checks that scenario in, ignored, until a checker release with a snapshot-port counterpart to its mktdata pending queue is pinned. Until then no checker test judges a reset during a paced snapshot; `pacing.rs` holds that order on the recording sinks.
10. **Hold the reset instrument's deltas rather than finish a paced snapshot at once.** From the moment a reset is detected, hold `I`'s deltas, let the channel's in-flight group complete at its pace, and send the `InstrumentReset` when it ends. That removes the second exemption from the pacing bound (Part 3, 3.7) and its burst. It is not built because it delays the reset by the rest of the group, about half a second for the 10,000-order book, while subscribers keep a book for `I` that the publisher knows is wrong, with no reset yet to tell them.
