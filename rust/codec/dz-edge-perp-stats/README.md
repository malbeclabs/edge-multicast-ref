# dz-edge-perp-stats

The perp-stats feed's wire format: the one message only this feed has, the feed
itself, and the two scales the protocol fixes.

Each `PerpStats` message is a complete snapshot of one perpetual's derived
state, as one poll of the venue stated it: funding, mark, oracle and mid
prices, open interest, the day's volume. A publisher sends one per perpetual on
every poll, so the full pass is the recovery. There are no deltas and no
snapshot port.

`Heartbeat` and `EndOfSession` belong to the family and live in
[`dz-edge-core`](../dz-edge-core). `InstrumentDefinition` and
`ManifestSummary` are byte-identical to the other feeds' and live in
[`dz-edge-refdata`](../dz-edge-refdata).

| Message | Type ID | Size | Port role | Defined in |
| --- | --- | --- | --- | --- |
| `PerpStats` | `0x30` | 124 | mktdata | this crate |
| `Heartbeat` | `0x01` | 16 | mktdata | `dz-edge-core` |
| `EndOfSession` | `0x06` | 12 | mktdata | `dz-edge-core` |
| `InstrumentDefinition` | `0x02` | 130 | refdata | `dz-edge-refdata` |
| `ManifestSummary` | `0x07` | 24 | refdata | `dz-edge-refdata` |

`PerpStatsFeed` is the feed: magic `0x4450`, and `CARRIES` and `SIZES`
transcribed from the specification's message table. It is named for the feed
because its message already takes the specification's name. `0x03`, `0x04`,
`0x05` and `0x08` are absent on purpose, so a book feed's `Quote`, `Trade` or
`Liquidation` is refused rather than decoded here. `0x09` is absent too.

## The message

| Offset | Field | Rust field | Type | Scale |
| --- | --- | --- | --- | --- |
| 4 | Instrument ID | `instrument_id` | `u32` | |
| 8 | Source ID | `source_id` | `u16` | |
| 10 | Funding Interval Hours | `funding_interval_hours` | `u8` | whole hours |
| 11 | Reserved | | `u8` | written 0, ignored on decode |
| 12 | Source Timestamp | `fetched_ts_ns` | `u64` | ns, the publisher's fetch time |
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
| 116 | Next Funding Time | `next_funding_time_ns` | `u64` | ns |

`encode_into` writes every field, and 0 to byte 11 over whatever a reused
buffer held. `decode` refuses framing only: a short buffer, another Type ID, a
declared length that is not 124. The specification constrains no field and no
combination, so there is no `defect` and `validate` keeps its default.

Nine fit in one datagram, with 92 bytes left, which is the nine per datagram
the specification sizes a full pass by.

## The fixed exponents

A price field uses the instrument's Price Exponent and a quantity field its Qty
Exponent, both from its `InstrumentDefinition`. Two kinds of field do not:

- `RATE_EXPONENT`, -12, for funding, predicted funding and premium. They are
  dimensionless, so no instrument exponent describes them.
- `NOTIONAL_EXPONENT`, -2, for the day's notional volume, a quote-currency
  total. The Qty Exponent is for base units.

Both are protocol constants. They are stated here once, and the lowering reads
them from here.

## The marker for a missing value

The specification gives one marker for a value the venue did not state: `0`,
in every field. `PerpStats::UNAVAILABLE` names it, and
`PerpStats::unavailable(instrument_id, source_id, fetched_ts_ns)` builds the
message with only the identity and the fetch time stated. Fields stay
wire-shaped; turning a venue's missing value into the marker is the lowering's
job.

The marker is also a value. A rate or a day's volume can be exactly zero, and
the wire cannot tell the two apart.

## One Type ID, two payloads

`0x30` is `PerpStats` here and `OrderNew` in order-intent, both 124 bytes on
mktdata. Neither `CARRIES` nor `SIZES` can tell them apart. `PerpStats` states
`AppMessage::FEED_MAGIC` as `MAGIC_PERP_STATS`, and the builder refuses it in
any other feed's datagram with `EncodeError::AnotherFeedsPayload`, as it refuses
order-intent's `OrderNew` in this one's. A reader that decodes `0x30` must
check the datagram's magic first.

## Golden vectors

Two files in [`testdata/golden`](../../../testdata/golden) are this crate's:
`perp-stats-v3.bin`, every field stated, and `perp-stats-unavailable-v3.bin`,
every value unavailable. They were written field by field from the
specification's table by `tests/generate_golden.rs`, which never calls an
encoder, and this crate holds its encoder and decoder to them. No Go parser
decodes perp-stats, so Rust is their one reader; `go/marketbyprice-parser`
names each in `goldenVectorsReadElsewhere`.

Regenerate them with

```sh
cargo test -p dz-edge-perp-stats --test generate_golden -- --ignored
```

and treat the diff as what it is: a wire change, to be justified against
`edge-feed-spec` rather than committed to make a test pass.
