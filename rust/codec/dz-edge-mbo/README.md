# dz-edge-mbo

The Market-by-Order feed's wire format: the six messages only this feed has,
the feed itself, and the value sets its order messages carry.

`Heartbeat` and `EndOfSession` belong to the family and live in
[`dz-edge-core`](../dz-edge-core). So do `BatchBoundary`, `InstrumentReset` and
`SnapshotEnd`, which market-by-price carries byte for byte; this crate
re-exports the three from its root, so `dz_edge_mbo::InstrumentReset` and
`dz_edge_mbp::InstrumentReset` are one type. `Trade`, `InstrumentDefinition`
and `ManifestSummary` are byte-identical to the other feeds' and live in
[`dz-edge-tob`](../dz-edge-tob) and [`dz-edge-refdata`](../dz-edge-refdata).
Duplicating any of them here would create two definitions of one layout, which
is the drift these crates exist to prevent.

| Message | Type ID | Size | Port role | Defined in |
| --- | --- | --- | --- | --- |
| `OrderAdd` | `0x10` | 52 | mktdata | this crate |
| `OrderCancel` | `0x11` | 32 | mktdata | this crate |
| `OrderExecute` | `0x12` | 56 | mktdata | this crate |
| `OrderReduce` | `0x15` | 40 | mktdata | this crate |
| `SnapshotBegin` | `0x20` | 36 | snapshot | this crate |
| `SnapshotOrder` | `0x21` | 44 | snapshot | this crate |
| `BatchBoundary` | `0x13` | 16 | mktdata | `dz-edge-core` |
| `InstrumentReset` | `0x14` | 28 | mktdata | `dz-edge-core` |
| `SnapshotEnd` | `0x22` | 20 | snapshot | `dz-edge-core` |

`MarketByOrder` is the feed: magic `0x4444`, and `CARRIES` and `SIZES`
transcribed from the specification's message table. `0x09` is absent from it.
This feed reserves the Type ID for `StrikeInterval` and does not carry it, unlike
market-by-price.

## One Type ID, two layouts

`0x20 SnapshotBegin` is 36 bytes here and 40 in market-by-price, which appends
`Depth Bound`. The two are separate types, and pushing the wrong one is one
`use` line away. `MarketByOrder::SIZES` is what catches it: the builder refuses
a 40-byte `0x20` from an order datagram with `EncodeError::NotCarriedAtSize`.

## The value sets

`Side`, `Aggressor`, `CancelReason`, `OrderFlags`, `ExecFlags` and `ReduceFlags`
are newtypes over the wire byte with a private field. An encoder can only name a
value from a constant, or from `assigned`, which returns `None` for a byte the
table does not assign. The flag types combine with `|` and have no constructor that sets a
reserved bit. Each type has `ALL`, every value its table assigns, so a mirror of
the table elsewhere can be held to it in both directions.

`Side` and `Aggressor` are two types on purpose. `Side` numbers Bid from 0;
`Aggressor` numbers Buy from 1 and gives 0 to Unknown. A `Side` written into the
aggressor field does not compile.

## What a decoder keeps and what the push refuses

**A decoder refuses framing only**: a short buffer, another Type ID, a declared
length that is not the message's size. It keeps every enumerated byte as it
arrived, including one outside its table, and it ignores reserved bytes. A
receiver must accept any `Cancel Reason` and ignore reserved flag bits, and the
recorder must see what a publisher sent.

**`defect` names what a publisher must not send**, and the builder refuses it at
the push with `EncodeError::MalformedMessage`:

- a `Side` outside 0 and 1, on `OrderAdd` and `SnapshotOrder`;
- an `Order Flags` bit 5 to 7, on the same two;
- a `Cancel Reason` outside its table, on `OrderCancel`;
- an `Aggressor Side` outside 0 to 2, or an `Exec Flags` bit 2 to 7, on
  `OrderExecute`;
- a `Reduce Flags` bit 1 to 7, or a `New Quantity` of 0, on `OrderReduce`. A
  decrease to zero is an `OrderCancel`. That `New Quantity` is below the order's
  remaining quantity takes the book to judge, so it is the lowering's check;
- a `Per-Instrument Seq` of 0 on any of the four deltas. The first delta of an
  era is 1, so 0 is a delta built without its number, and every subscriber would
  read it as a gap.

**The encoder writes zero to every reserved byte**, over whatever a reused
buffer held.

## Absent values

Where the wire has a value for "not known", the codec names it:
`CancelReason::UNKNOWN`, `Aggressor::UNKNOWN`, and `OrderExecute::UNGROUPED`, 0,
for a `Trade ID` from a publisher that does not group executions into trades.
Each field's doc says whether it has one. Fields stay wire-shaped; turning a
venue's missing value into these is the lowering's job.

## Golden vectors

Eight files in [`testdata/golden`](../../../testdata/golden) are this crate's.
They were written field by field from the specification's tables by
`tests/generate_golden.rs`, which never calls an encoder, and this crate holds
its encoder and decoder to them. `go/marketbyorder-parser` reads all eight with
its own decoder, and `go/marketbyprice-parser` reads `batch-boundary-v3.bin` and
`instrument-reset-v3.bin`, which its feed carries too.

Regenerate them with

```sh
cargo test -p dz-edge-mbo --test generate_golden -- --ignored
```

and treat the diff as what it is: a wire change, to be justified against
`edge-feed-spec` rather than committed to make a test pass.
