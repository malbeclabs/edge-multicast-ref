# dz-edge-order-intent

The order-intent feed's wire format: the five messages only this feed has, the
feed itself, and the value sets its messages carry.

Each message is one entry of a signed action the venue observed before it
accepted it. It is an intent, not book state and not an execution, and a
subscriber keeps no state from one message to the next. The feed has no
snapshot port.

`Heartbeat` belongs to the family and lives in [`dz-edge-core`](../dz-edge-core).
`InstrumentDefinition` and `ManifestSummary` are byte-identical to the other
feeds' and live in [`dz-edge-refdata`](../dz-edge-refdata).

| Message | Type ID | Size | Port role | Defined in |
| --- | --- | --- | --- | --- |
| `OrderNew` | `0x30` | 124 | mktdata | this crate |
| `OrderCancel` | `0x31` | 88 | mktdata | this crate |
| `OrderCancelByClientId` | `0x32` | 96 | mktdata | this crate |
| `OrderModify` | `0x33` | 148 | mktdata | this crate |
| `ScheduleCancel` | `0x34` | 88 | mktdata | this crate |
| `Heartbeat` | `0x01` | 16 | mktdata | `dz-edge-core` |
| `InstrumentDefinition` | `0x02` | 130 | refdata | `dz-edge-refdata` |
| `ManifestSummary` | `0x07` | 24 | refdata | `dz-edge-refdata` |

`OrderIntent` is the feed: magic `0x494F`, and `CARRIES` and `SIZES`
transcribed from the specification's message table. `0x03` to `0x06` are
reserved, so the builder refuses an `EndOfSession` (`0x06`) in this feed's
datagram: a publisher going away is signaled by a `Reset Count` change on its
return. `0x09` is absent too.

`OrderCancel` and `Side` share a name with market-by-order's types and are not
them. Market-by-order's `OrderCancel` says an order left the book; this one is a
cancel request. Code that names both names one by its crate path.

## One Type ID, two payloads

`0x30` is `OrderNew` here and `PerpStats` in perp-stats, both 124 bytes on
mktdata. Neither `CARRIES` nor `SIZES` can tell them apart. Every message of
this crate states `AppMessage::FEED_MAGIC` as `MAGIC_ORDER_INTENT`, and the
builder refuses it in any other feed's datagram with
`EncodeError::AnotherFeedsPayload`, and refuses the other feed's payload in
this one's.

## The value sets

`Side`, `OrderType`, `TimeInForce`, `Grouping` and `EventFlags` are newtypes
over the wire byte with a private field. An encoder can only name a value from a
constant, or from `assigned`, which returns `None` for a byte the table does not
assign. Each has `ALL`, every value its table assigns, so a mirror of the table
elsewhere can be held to it in both directions.

A receiver must not reject a message over an unrecognized value; it reads it as
the field's unknown member. `or_unknown` is that reading: `Side::UNKNOWN` (2,
because 0 is a real side here), `OrderType::UNKNOWN`, `TimeInForce::UNKNOWN`
and `Grouping::NA` (all 0). `Side` agrees with market-by-order's on 0 (bid) and
1 (ask), and a test holds the two equal. No flag is shared: reduce-only is bit 0
here and bit 1 in market-by-order.

`EventFlags` names all eight bits and reserves none. Which bits a message may
set depends on its type, so that is `defect`'s to judge.
`OrderType::is_trigger` is true for trigger-market and trigger-limit.

## The unused-field rule

A field whose condition is not met, every reserved byte, and every flag bit a
message type does not use must be sent zeroed. The codec holds the rule by
refusing, not by masking:

- **`encode_into` writes every field as held**, and zero to the reserved byte
  (19 on `OrderNew` and `OrderModify`, 11 on the three cancel types), over
  whatever a reused buffer held.
- **`decode` refuses framing only**: a short buffer, another Type ID, a declared
  length that is not the message's size. It keeps every enumerated byte and
  every conditional field as it arrived, and ignores the reserved byte. The
  recorder must see what a publisher sent.
- **The reader accessors apply the receiver's rule.** `signer()` is `None` when
  bit 3 (signer unverified) is set, whatever the bytes say, and for an
  all-zero `Signer` whatever bit 3 says; `vault()` is `None`
  when bit 4 is clear; `client_order_id()` and `new_client_order_id()` are
  `None` when bit 7 is clear; `target()` reads the target bit 6 selects;
  `trigger_price_raw()` is `None` unless the order type is a trigger type;
  `trigger_role()` reads bits 1 and 2, both set as neither; `fires_at_ms()` is
  `None` when the switch is cleared.
- **`defect` names a field set where its condition says it is absent**, and the
  builder refuses it at the push with `EncodeError::MalformedMessage`:
  - on all five, an `Event Flags` bit the type does not use (the cancel types
    use bits 3, 4 and 5; `OrderNew` all but 6; `OrderModify` all eight), a
    `Signer` that disagrees with bit 3 either way, or a `Vault` with bit 4
    clear;
  - on the four per-instrument messages, an `Instrument ID` of `NO_INSTRUMENT`,
    a `Batch Count` of 0, or a `Batch Index` not below it;
  - on `ScheduleCancel`, an `Instrument ID` other than `NO_INSTRUMENT`, or a
    batch position other than entry 0 of 1;
  - on `OrderNew` and `OrderModify`, a value outside its table, both trigger
    roles, a trigger role or a `Trigger Price` on an order that is not a
    trigger order, or a primary client order ID with bit 7 clear;
  - on `OrderModify`, the target bit 6 does not select, not zeroed.

A lowering that sets a client order ID and forgets bit 7 then fails the first
time it runs, rather than sending zeros with nothing counted, which is what
masking in the encoder would do.

## Absent values

| Field | Messages | Absent as |
| --- | --- | --- |
| `Signer` | all five | 20 zero bytes, bit 3 set |
| `Vault` | all five | 20 zero bytes, bit 4 clear |
| `Client Order ID`, `New Client Order ID` | `OrderNew`, `OrderModify` | 16 zero bytes, bit 7 clear |
| the target bit 6 does not select | `OrderModify` | zeroed |
| `Trigger Price` | `OrderNew`, `OrderModify` | 0, when the order type is not a trigger type |
| `Price` | `OrderNew`, `OrderModify` | 0, for a trigger-market order with no price |
| `Side` | `OrderNew`, `OrderModify` | `Side::UNKNOWN` |
| `Order Type`, `TIF` | `OrderNew`, `OrderModify` | `UNKNOWN` |
| `Grouping` | `OrderNew`, `OrderModify` | `Grouping::NA` |
| `Trigger Time` | `ScheduleCancel` | `ScheduleCancel::CLEAR`, 0: the switch is cleared |
| `Instrument ID` | `ScheduleCancel` | always `NO_INSTRUMENT`, `0xFFFFFFFF` |

`Action Tag`, `Nonce`, `Source Timestamp`, `Order ID`, `Quantity`, `Batch Index`
and `Batch Count` have no absent value. Each field's doc says which applies.
Fields stay wire-shaped; turning a venue's missing value into these is the
lowering's job.

## `NO_INSTRUMENT`

`ScheduleCancel` is account-wide. Its scope is a property of the message type,
and it writes `0xFFFFFFFF` in `Instrument ID` because a real instrument may be
0. A per-instrument message that states it is a defect, since a receiver would
read it as no instrument.

## Golden vectors

Eight files in [`testdata/golden`](../../../testdata/golden) are this crate's,
each named with the `order-intent-` prefix. They were written field by field
from the specification's tables by `tests/generate_golden.rs`, which never calls
an encoder, and this crate holds its encoder, decoder and accessors to them. No
Go parser for this feed exists, so Rust is their one reader;
`go/marketbyprice-parser` names each in `goldenVectorsReadElsewhere`.

Regenerate them with

```sh
cargo test -p dz-edge-order-intent --test generate_golden -- --ignored
```

and treat the diff as what it is: a wire change, to be justified against
`edge-feed-spec` rather than committed to make a test pass.
