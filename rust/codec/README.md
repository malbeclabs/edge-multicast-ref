# Codec crates

The DoubleZero Edge wire format. One crate for what every feed shares, one per feed for its own messages.

| Crate | |
|---|---|
| [`dz-edge-core`](dz-edge-core/) | Datagram and message headers, sequencing, receive-side walk, decimal conversion, control messages, and the payloads the depth feeds share: `BatchBoundary` (`0x13`), `InstrumentReset` (`0x14`), `SnapshotEnd` (`0x22`) |
| [`dz-edge-tob`](dz-edge-tob/) | Top-of-Book: `Quote` (`0x03`), `Trade` (`0x04`), `Liquidation` (`0x08`) |
| [`dz-edge-refdata`](dz-edge-refdata/) | Reference data: `InstrumentDefinition` (`0x02`), `ManifestSummary` (`0x07`), `StrikeInterval` (`0x09`) |
| [`dz-edge-mbp`](dz-edge-mbp/) | Market-by-Price, the first depth feed: `LevelUpdate` (`0x40`), `BookClear` (`0x41`), `SnapshotBegin` (`0x20`, 40 bytes), `SnapshotLevel` (`0x42`); re-exports core's `BatchBoundary`, `InstrumentReset` and `SnapshotEnd` |
| [`dz-edge-mbo`](dz-edge-mbo/) | Market-by-Order: `OrderAdd` (`0x10`), `OrderCancel` (`0x11`), `OrderExecute` (`0x12`), `OrderReduce` (`0x15`), `SnapshotBegin` (`0x20`, 36 bytes), `SnapshotOrder` (`0x21`), and the typed value sets they carry; re-exports the same three from core |
| [`dz-edge-order-intent`](dz-edge-order-intent/) | Order-intent: `OrderNew` (`0x30`), `OrderCancel` (`0x31`), `OrderCancelByClientId` (`0x32`), `OrderModify` (`0x33`), `ScheduleCancel` (`0x34`), and the typed value sets they carry. No snapshot port and no `EndOfSession` |
| [`dz-edge-perp-stats`](dz-edge-perp-stats/) | Perp-stats: `PerpStats` (`0x30`), and `RATE_EXPONENT` and `NOTIONAL_EXPONENT`, the two scales the protocol fixes. No snapshot port |

The format is specified in [edge-feed-spec](https://github.com/malbeclabs/edge-feed-spec); where these crates disagree with it, they have a bug.

## Feed crates and core

A feed crate defines message types only. It reaches core through [`AppMessage`](dz-edge-core/src/message.rs):

```rust
pub trait AppMessage {
    const TYPE_ID: u8;
    const SIZE: usize;
    const PORT_ROLES: &'static [PortRole];
    const FEED_MAGIC: Option<u16> = None;
    fn encode_into(&self, dst: &mut [u8]);
    fn stamp_channel_id(dst: &mut [u8], channel_id: u8);
}
```

`stamp_channel_id` is required rather than defaulted: the offset differs per message, so a new type cannot silently omit it.

Type ID space is per feed. `0x05` is reserved on some feeds and decoded as `ChannelReset` on Top-of-Book, so core constrains no type ID. `0x30` is one Type ID with two meanings: `OrderNew` in order-intent and `PerpStats` in perp-stats, told apart only by the datagram's magic.

Core holds a payload only when one layout serves several feeds: the control messages, and the three the depth feeds share. Which feed carries one is that feed's `Feed::CARRIES` table's answer, so top-of-book still refuses `BatchBoundary`.

A feed that shares a Type ID with another feed at another size also states `Feed::SIZES`, the Size column of its table. `0x20 SnapshotBegin` is 40 bytes in market-by-price and 36 in market-by-order, and the builder refuses the other feed's layout with `EncodeError::NotCarriedAtSize`. A feed that states no sizes is checked by Type ID only.

A message whose Type ID and size another feed uses for a different payload states `FEED_MAGIC`, the magic of the one feed that defines it. `0x30` is `OrderNew` in order-intent and `PerpStats` in perp-stats, both 124 bytes, so neither table can tell them apart, and the builder refuses the other feed's payload with `EncodeError::AnotherFeedsPayload`. A message every feed that carries its Type ID shares keeps the default, `None`.

## Adding a feed

1. New crate under `codec/`, added to workspace `members`.
2. One type per message implementing `AppMessage`, offsets from that feed's spec table. `CARRIES` from the table's Type ID column, and `SIZES` from its Size column if any Type ID is shared with another feed at another size. `FEED_MAGIC` on each message whose Type ID another feed in the family uses for a different payload at the same size.
3. Golden vectors in [`testdata/golden/`](../../testdata/golden/), asserted from this crate and, where a Go parser for the feed exists, from Go. A vector `go/marketbyprice-parser` cannot decode goes in its `goldenVectorsReadElsewhere`, naming the suite that reads it, or `TestGoldenManifestHasNoVectorNobodyReads` fails. A feed with no Go parser names its Rust `tests/golden.rs` there.
4. New message types need entries in `EgressMessageType` in [`dz-publisher-metrics`](../publisher/dz-publisher-metrics/); a unit test there fails until they do.
