# Bringing up a feed

From nothing to a feed that publishes, records and can be audited afterwards.

This is the path, in order, with the decision at each step and where the work
lands. It spans four places: this repository (the libraries), the venue's own
repository (the adapter and the binary), the feed specification
([edge-feed-spec](https://github.com/malbeclabs/edge-feed-spec)), and the
infrastructure repositories (addresses, hosts, rollout). Read
[GLOSSARY.md](https://github.com/malbeclabs/edge-feed-spec/blob/main/GLOSSARY.md)
first if `datagram`, `channel`, `era` and `port role` are not already fixed
terms for you.

## First: which of two jobs is this?

They share almost nothing, and starting the wrong one costs weeks.

| | **A venue on an existing feed** | **A new feed type** |
|---|---|---|
| Example | a second exchange on Top-of-Book | a feed with its own datagram magic and message table |
| Wire format | already specified and implemented | has to be specified, then implemented and cross-verified |
| Codec crate | none — reuse `dz-edge-tob` / `-mbp` / `-refdata` | a new one under [`rust/codec`](rust/codec/) |
| Subscriber | already exists | a new parser, and usually a book-builder |
| Golden vectors | already exist | new ones, asserted by both languages |
| Where the work is | the venue's repository, mostly | this repository, mostly |

Most work is the left-hand column. **If that is you, skip to
[The publisher](#the-publisher).** The right-hand column comes first only when
no existing feed can carry what the venue produces.

## A new feed type

Do these in order. Each step exists because the next one cannot be verified
without it.

1. **Specify it in `edge-feed-spec` and get that merged.** The message table,
   the field offsets, the port roles, the sequencing rules, the reset reasons.
   Nothing here may decide any of it, and a publisher that decided one of these
   for itself is the defect class this whole design exists to prevent.
2. **Write golden vectors** into [`testdata/golden/`](testdata/golden/). They
   are the cross-language contract: the Rust encoder and the Go decoder each
   assert against the bytes, and neither is checked against the other. Agreement
   between our own encoder and decoder proves nothing.
3. **Add the codec crate** under [`rust/codec`](rust/codec/), implementing
   `dz_edge_core::Feed`. Two constants carry the specification's own decisions:
   `MAGIC`, and `CARRIES` — the message table transcribed, which is what makes
   `DatagramBuilder::push` refuse a Type ID the feed does not list rather than
   emit a datagram no conformant subscriber can act on.
4. **Teach the lowering to build those messages**, in
   [`rust/publisher/dz-publisher-lowering`](rust/publisher/dz-publisher-lowering/).
   This is the only place events become wire messages, and it is deliberately
   the only place: `Per-Instrument Seq`, the flags byte and fixed-point scaling
   live here so that no venue can spell any of them differently.
5. **Add the normalized events the feed needs**, if the boundary cannot express
   them yet — in [`rust/adapter/dz-adapter-core`](rust/adapter/dz-adapter-core/).
   Adding a variant here is a deliberate widening of what every venue may say,
   so it wants the same review as a spec change.
6. **Write the Go parser** under [`go/`](go/), and a book-builder if the feed
   has book state. The parser is not optional: it is how a publisher is proven
   to be readable by something that was not written alongside it, and every
   end-to-end exercise in this repository reads its output. Order-intent and
   perp-stats ship without one, an exception this step does not otherwise
   allow: until a parser and the specification's checker land, a self-check
   suite in `dz-recorder-e2e` (`intent_feed.rs`, `perp_stats_feed.rs`) holds
   what a recording of each can show.
7. **Add the feed to the recorder's spec list** so a recorder can be configured
   for it. Nothing in the record path decodes a datagram, so this is naming and
   accounting rather than parsing.

## The publisher

A venue owns two things: **its upstream protocol, and its own book state
machine.** It owns nothing else. Everything a specification already decided —
the `Instrument ID`, the `Source ID`, the `Channel ID`, the sequence numbers,
the scaling, the `Update Flags` byte, the `Action`, the datagram and its
1,232-byte cap — belongs to the crates here and is not expressible through the
boundary. Not by convention: there is no parameter to pass one through.

See [`rust/adapter/README.md`](rust/adapter/README.md) for the trait and
[`rust/publisher/README.md`](rust/publisher/README.md) for what sits behind it.

### 1. Implement the adapter, in the venue's repository

One type implementing `dz_adapter_core::Adapter`:

| Method | What the venue answers |
|---|---|
| `message_types` | the upstream message names it will report, for one metric label |
| `poll_listings` | the instruments it knows about, as `InstrumentSpec`s |
| `on_connected` | the subscription it wants sent, after every connect — reconnects included, which is what makes a silently lost subscription come back |
| `poll_upstream` | whatever is still outstanding on a connection that is already open — optional, and what a venue needs when its instrument set changes without a reconnect |
| `on_payload` | one upstream payload, mapped onto normalized events |
| `on_disconnected` | the session ended, and why |
| `on_tick` | time has passed: release any unit of work whose deadline has come. Optional, and called every 10 ms |
| `snapshot` | the book it holds for one instrument, and how deep that book goes — depth feeds only |
| `snapshot_orders` | every order resting in its book for one instrument; market-by-order only |

Three rules that are easy to get wrong and expensive to get wrong:

- **An instrument admitted mid-session is not subscribed by admitting it.**
  `poll_listings` offers instruments to the publisher; it says nothing to the
  venue. A publisher whose venue lists a new instrument during a session will
  publish that instrument's definition, count it in the manifest, and receive
  nothing for it — the feed is healthy and the instrument is silent. If the
  venue's set can change without a reconnect, implement `poll_upstream` and
  write there what has not been written **on that connection**. Unlike
  re-offering a listing, this write is not deduplicated: what it queues reaches
  the venue every time it is queued.

- **`Update Flags` states presence, not change.** A side's *updated* and *gone*
  bits are mutually exclusive. This is the opposite of what the field's name
  suggests, and it is what conformant publishers do. The boundary expresses a
  side as `Gone` or `Present`, so a venue cannot state the combination the wire
  has no encoding for.
- **A quantity of zero is a removal and nothing else.** The `Action` is derived
  from the quantity plus a presence hint; a venue does not choose it.
- **`Depth Bound` of zero claims the complete book.** A depth adapter's
  `snapshot` returns a `DepthBound`, and `Complete` is a positive claim a
  subscriber is entitled to sum into available liquidity. An adapter that writes
  the top N of its book returns `DepthBound::levels(n)`; one that writes all of
  it returns `Complete`, and an empty book is legitimately complete. There is no
  default, because the value a default would pick is the strongest claim on the
  feed.
- **A forced trade states its liquidation on the trade.** A venue that
  reports liquidations or auto-deleveraging sets `liquidation: Some(..)` on
  that `Event::Trade`, and `None` on every other trade, which then publishes
  exactly what it did before the field existed. The `Trade ID` subscribers join
  the two on is the trade's own `trade_id`, so state it where the venue gives
  one. A venue that learns of the liquidation after the trade holds the trade
  until it knows, as it holds a block, and releases it from `on_payload` or
  `on_tick`: the runtime holds nothing, and a trade already sent cannot be
  annotated. A source process behind `[adapter] kind = "uds"` writes such a
  trade as record kind 6. Upgrade every publisher before that process writes
  one: a publisher built before kind 6 skips the record, and the trade is lost
  with it.
- **A batching venue states its batch boundary.** After the last event of a
  block, a matching round or a message group, call
  `out.batch_boundary(batch_id, batch_ts_ns)`: from `on_payload` when the
  payload completed the batch, from `on_tick` when its grace closed it, or from
  `on_decoded` under the threaded model. It closes everything emitted since the
  previous one, on every instrument and every shard. State the venue's own
  number whole, a block number for a chain, or `None` on every boundary and the
  runtime numbers them; never a mix. Market-by-price **requires** it of a
  publisher whose upstream batches, and nothing above the adapter can tell
  whether yours does, so a batching venue states it whichever depth feed it
  publishes.
- **A whole book lost is `book_lost`, not a reset per instrument.**
  `desynchronised(instrument, reason)` is for one instrument's book. When the
  adapter no longer trusts any of it, call `out.book_lost(reason)`: the runtime
  ends the session, and the restart begins a new era. The exit ends **every
  shard of the process**, not only the one whose engine lost its book: the era
  is the process. A venue whose engines fail independently and cannot afford
  that runs one process per engine.

**A market-by-order venue states order events.** `Event::OrderAdd`,
`Event::OrderCancel`, `Event::OrderExecute` and `Event::OrderReduce` state each
change its book makes to one order, with the venue's own `order_id`. Each variant's documentation
names what may be left unstated and what that publishes: `source_ts_ns` 0, no
time; `OrderFlags::NONE` and `ExecFlags::NONE`, every flag clear, since the
wire cannot say a flag is unknown; `CancelReason::Unknown` and
`Aggressor::Unknown`, the wire's unknown; an execution's `trade_id: None`, a
publisher that does not group executions into trades. The order ID, side,
price and quantity cannot be left out. `full_fill` is the venue's statement
that its book removed the order, never derived from a quantity of zero: a book
that keeps an order executed to zero until a later cancel says so by leaving it
clear. A venue with a trade concept emits its `Event::Trade` beside the
executions, with the same `trade_id`. A decrease in an order's quantity with no
trade is an `Event::OrderReduce` (market-by-order 3.6.0): `new_qty` is what
remains, above zero and below what rested, and `position_lost` is the venue's
statement that its engine moved the order to the back of its queue, which the
venue's own book and its order snapshot must then reflect. A venue that cannot
tell such a decrease from a fill sends an `Event::OrderExecute` with
`trade_id: None` and `Aggressor::Unknown` instead, and says so in its feed's
documentation. Subscribers' decoders must implement 3.6.0 before a venue
sends a reduction: an older decoder skips it and loses the instrument's book
to the gap until a snapshot. Order events never cross the threaded
queue: a decoder that pushes one has the payload counted as a parse error, so
a threaded venue emits them from its loop half.

**An order intent does cross the threaded queue, owned.** It is a point
event, not a delta, and decoding one can be the most expensive work a
publisher does. A decoder builds the `Intent<'static>` with fixed scalars only
and calls `out.push_intent(intent, Order::None)`; the loop hands it to
`on_decoded_intent`, which forwards it by default. Any other `Order`, or a
text scalar, is a parse error on the payload. **The runtime does not dedupe
intents; the adapter does, in its decoder.** Compute the venue's
full-precision identity for each action, claim it once in a table whose handle
`ThreadedAdapter::decoder` gives every decoder, and on a lost claim call
`out.duplicate()` and stop, before the signer recovery the claim exists to
save. Claim after what is likely to fail, and forget claims by the venue's
stated time in storage the table keeps. `Inline` builds its decoders from the
same `decoder`, so a replay of several connections dedupes as live does.
`rust/adapter/dz-adapter-core/tests/claimed_actions/mod.rs` is a worked
example. One connection is one decoder: a venue that needs more threads for
one connection runs a pool inside its decoder, built in `decoder`, and
`decode` returns only after it has pushed the payload's intents in
publication order.

**An order snapshot writes the book as emitted.** `snapshot_orders` writes each
resting order once, within the one call, and the runtime frames them. Write the
book as it stands after the last order event the adapter emitted, never with a
held block's changes in it: a subscriber applies the snapshot and then the held
events when they are released, and counts each change twice. The same rule
holds for `snapshot`. The runtime asks only between calls, so an adapter that
emits each whole batch inside one `on_payload` or `on_tick`, then states its
boundary, never has a snapshot fall inside a batch. An adapter with no order
book leaves `snapshot_orders` defaulted, and it refuses, which is counted;
writing no orders would claim the book is empty.
`rust/adapter/dz-adapter-core/tests/order_book.rs` is a worked example.

**A perp-stats venue states one event per perpetual per poll.** Each poll's
`on_payload` emits one `Event::PerpStats` for every perpetual the runtime
admitted, so a pass of many instruments is many events. A perpetual the
response omits is still emitted, from `PerpStats::fetched_at` alone with every
value unavailable, so each pass holds the whole published set and no
subscriber keeps an earlier pass's values for it. Offer only perpetuals: the
shard admits no other class, and refuses and counts each other offer on every
listing poll. Build each `PerpStats` from
`PerpStats::fetched_at(payload.recv_ts_ns)`, set what the response states, and
lend it to the event; then build the next. The fetch time is our clock, not
the venue's, and every event of one poll carries the same one, which is what
lets a subscriber tell passes apart and keeps a replay exact. A value the
response omits stays `None` and publishes the wire's unavailable. A stated
zero publishes the same, since the wire has one `0` for both. State a rate the
venue sends as decimal text as `Scalar::Text`: the lowering converts it
exactly at the specification's fixed exponent, and parsed to `f64` first it is
already rounded. A rate or a notional that still does not fit that exponent is
published unavailable and counted, and the rest of the message goes out.

Where the venue splits its values across two requests, one polled more slowly
than the other, the two reach the same adapter as two inputs, told apart by
`Payload::connection`. Hold the slow request's latest values, state them on
every pass of the fast one, and clear them in `on_disconnected`, so a value
the slow input can no longer refresh goes unavailable rather than stale. A
perp-stats payload is a market-data payload under the allocation rule, even
though the same body lists the instruments: every poll reaches the adapter,
so keep the listing table and parse buffers across polls, and emit without
allocating. Perp-stats never crosses the threaded queue: a decoder that
pushes one has the payload counted as a parse error, so read the feed inline.

**A unit of work that ends by time is closed in `on_tick`.** Some venues write
a block of events across several files, and a block is complete either when a
later one appears or when a grace period ends with nothing more written. The
first case is a payload. The second is `on_tick(now_ns, out)`, which the runtime
calls on every tick, every `dz_adapter_core::TICK_INTERVAL` (10 ms), whether a
payload arrived or not. `now_ns` is the wall clock, the same timeline as
`Payload::recv_ts_ns`, so hold a deadline and release the unit once `now_ns`
reaches it. Compute the deadline as `recv_ts_ns + grace`, and clamp it to the
last `now_ns` the hook was handed, plus the grace, only when the stamp sits
more than a step threshold below that `now_ns`. Pick the threshold well above
`TICK_INTERVAL` plus the longest a payload waits to be read; one second suits a
loop that keeps up. That case is a backward step of the host clock: the runtime
never lets `now_ns` go back, but it does not clamp receive stamps, so without
the clamp a unit opened after the step would close on the next tick. Do not
clamp on every payload. Live, a tick can fall while a payload waits on a queue
or in a buffer, and offline it cannot, so a clamp on every payload groups rows
into units differently in the two runs. A step shorter than the threshold is
not corrected and closes a unit up to the step's length early. The hook may
emit events, say
`desynchronised`, and scope a released event to the payload that opened it with
`payload_scope`. It may not list, block, sleep or do I/O, and an
`upstream_message` it names is dropped, because a tick is not an upstream
message. It runs 100 times a second, so it should cost next to nothing when no
unit is due. A threaded adapter holds the unit in its loop half, fed by
`on_decoded`: a decoder is never ticked.

**Close a unit on payload stamps too.** At the top of `on_payload`, release
every unit whose deadline is at or before `payload.recv_ts_ns`. Then a busy
market closes units from stamps alone, the same way live and offline unless a
backward step was clamped, and the tick only matters when nothing arrives. Live, a tick can fall between a
payload's receipt and its read; offline it cannot, so an adapter that closes
units only on ticks can differ between the two runs.

Keep the adapter's own book state machine and reuse the venue's existing decoder
if it has one. An adapter that folds the book a second way is validating itself.

### 2. Depend on these crates

A tag in this repository is the release; there is nothing on crates.io. See
[RELEASING.md](RELEASING.md) for the whole of it, including how to cut the next
one, but the two lines that matter here:

```toml
[workspace.dependencies]
dz-adapter-core = { git = "https://github.com/malbeclabs/edge-multicast-ref", tag = "v0.14.0" }
dz-publisher-runtime = { git = "https://github.com/malbeclabs/edge-multicast-ref", tag = "v0.14.0" }
dz-ingress-core = { git = "https://github.com/malbeclabs/edge-multicast-ref", tag = "v0.14.0", features = ["websocket"] }
# or, for a venue whose feed arrives over a session:
dz-ingress-fix = { git = "https://github.com/malbeclabs/edge-multicast-ref", tag = "v0.14.0" }
# or, for a venue whose own node writes its feed to local files:
dz-venue-composition = { git = "https://github.com/malbeclabs/edge-multicast-ref", tag = "v0.14.0", features = ["filetail"] }
```

**Every crate from the same tag, pinned in one place.** Two tags in one graph
means two copies of `dz-edge-core`, and then `Scalar` from one is not `Scalar`
from the other — a type mismatch between two types with the same name, which is
among the least legible errors cargo produces. The transport marker features are
not optional decoration either: `[ingress] kind` refuses a transport the binary
does not link.

### 3. Write the binary

It is a registry and nothing else — the one thing the runtime cannot know is
which adapters a binary contains:

```rust
fn main() -> std::process::ExitCode {
    dz_publisher_runtime::run(
        AdapterRegistry::new()
            .with("a-venue-tob", |cx| Ok(Venue::single(
                Box::new(VenueAdapter::new(cx)?),
                venue_input(cx)?,
            ))),
    )
}
```

A venue with several upstreams for one feed builds one `Input` per
`cx.sources()` entry and returns them together — see
[Several sources for one feed](#several-sources-for-one-feed).

`run()` owns configuration loading, the guards, the signals, the metrics, the
egress, the reference data and the teardown. There is no default adapter and no
fallback: a `[adapter] kind` this binary did not register is a startup error
naming every token it did, because *what is in this binary* is the question an
operator cannot answer from the config file in front of them.

The command line is the configuration path — bare, after `--config`, or joined
to it as `--config=<path>` — plus `--version`/`-V` and `--help`/`-h`, which are
answered wherever on the line they are written rather than in first position
only. The arguments are read in order and the first decisive one answers: an
option the command-line reader does not know is refused by name rather than
opened as a file, so a misspelled flag fails as the flag it is; two
configuration files are refused naming both rather than one of them being
dropped; an option left without its value is named as the option, in either
spelling; and a flag that publishes nothing is answered from the flag itself,
so `--version` reached before a misspelling prints the version and `--version`
reached after one reports the misspelling. `--help` prints the accepted forms
on stdout and exits 0.

**`--version` writes one line to stdout and exits 0: the version, alone.** That
is the string a deployment compares against the version it pinned, and the tag
with the `v` removed, so the comparison is an equality rather than a parse. A
version handed over with nothing in it, or with a line break inside it, is
reported as `unknown`: one line that fails every comparison is an answer, and
two lines are not a version.
`run()` answers with the runtime's own version. A venue that releases on its own
stream answers with its own — the whole of the change is which function `main`
calls:

```rust
fn main() -> std::process::ExitCode {
    dz_publisher_runtime::run_with_version(env!("CARGO_PKG_VERSION"), registry())
}
```

The same string reaches `dz_publisher_build_info{version}`, so what a scrape
reports and what the binary answers cannot disagree about which build is
deployed. The commit and the toolchain are on that gauge and deliberately not on
the line: a consumer of `--version` compares one string against one pin, and a
second field on the line is a field position for it to parse. A build handed no
version reports `unknown`, which compares equal to no pin anybody holds.

The transport comes from [`rust/ingress`](rust/ingress/). `[ingress] kind` names
one of a closed set — `websocket`, `fix`, `multicast`, `poll`, `filetail`,
`uds` — and the ones that are built are:

- **`websocket`**, for a venue that carries its book on a subscription. A venue
  that authenticates its upgrade passes a header provider, which runs on
  **every** connect attempt — a venue signing a fresh timestamp and headers
  computed once at startup gives a publisher that connects and can then never
  reconnect.
- **`fix`**, for a venue whose feed arrives over a session: the transport owns
  the framing, the outbound sequence, the heartbeat cadence, the logout and the
  close, and the venue composes only the fields of its own logon. TLS is on
  with no key anywhere to turn it off, and both halves of the endpoint are
  checked at load rather than at the first connect. It is the rest of this
  section.
- **`poll`**, for a venue whose instrument catalogue is a request rather than a
  subscription: the endpoint is asked on `poll_interval`, the body arrives as a
  payload, and no code in the venue's binary holds a timer, a backoff or a
  failure count. An unchanged response is liveness and not a payload, so the
  idle guard still fires on a catalogue that has stopped changing. `https` needs
  the crate's `tls` feature and is refused at load without it, and a credential
  goes on the query string rather than in a userinfo section — nothing sends
  one, so `http://user:secret@host/catalogue` is refused at load instead of
  going out unauthenticated and answering `401` to a document that looks right.

The other three — `multicast`, `filetail`, `uds` — are named by the set and
have no crate behind them yet. They are listed because an operator who has
misspelled a transport needs to be told the whole set rather than the part this
build happens to carry, which is the difference between *no such transport* and
*not built with it*; naming one in a document is the startup failure below and
not a feed. [`rust/ingress`](rust/ingress/) is the list of what exists.

A transport whose crate is not linked is refused at startup, so the binary
depends on `dz-ingress-core` with the marker feature for the transports it means
to allow.

**A venue on the session transport writes its logon where it writes its
subscriptions.** `[ingress] kind = "fix"` resolves to `dz-ingress-fix`, which
owns the framing, the outbound sequence, the heartbeat cadence, the logout and
the close — everything except the one part that is genuinely the venue's, which
is the logon's own fields. Those are composed in `on_connected`, beside the
subscriptions, as a body of `tag=value` fields with no `8`, `9`, `34`, `52`,
`141` or `10` in it: the transport frames it, numbers it 1, states the reset
flag on it, and **reads the heartbeat interval out of it** rather than from any
key. Write the logon first and the subscriptions after it — that order is the
only way to express it, and a subscription written first is refused with nothing
sent. A connect at which the adapter writes no logon is refused naming
`on_connected`, because a transport that logged on with a body it composed
itself would be signing for the venue.

**That refusal is a fatal error, and whether a fatal error ends the process is
that connection's `role`.** On the one connection most publishers run it is
exactly the startup failure it reads as, and the same on a `role = "primary"`
or `role = "upstream-partition"` connection. On a `role = "comparison"`
connection it is that connection's driver dropped and named on stderr, with its
`connection_state` left at 0 and the publisher carrying on — so an adapter with
a logon bug on a comparison connection gives a process that looks healthy while
one upstream never connects at all. Read
[Several sources for one feed](#several-sources-for-one-feed) before relying on
a startup failure to tell you, and watch
`dz_publisher_ingress_connection_state` per `connection` rather than the
process being up.

**A logon whose signature covers `34` or `52` cannot be composed here at all,
and that is a limitation and not a position.** The list above refuses both
tags, and what makes them unstatable is more than the refusal: the sending
time is stamped when the transport frames the message, the sequence belongs to
the session, and the transport takes both *after* `on_connected` has returned
— so nothing on that path can tell an adapter what either value is about to
be. A venue whose scheme signs a canonical string over `SendingTime` or
`MsgSeqNum` — `SendingTime | MsgType | MsgSeqNum | SenderCompID |
TargetCompID` into `RawData` is what several ask for — therefore composes a
signature the venue refuses, however correct the key and the canonical form in
the adapter are. What that looks like in production is the part worth knowing
before you meet it: a publisher that connects, logs on, is refused and
reconnects for the life of the process, with
`dz_publisher_ingress_connect_failures_total{reason="unauthorized"}` climbing,
`dz_publisher_ingress_connection_state` at 0, and nothing in any log line that
looks like a defect — the transport is behaving exactly as written and the
venue is behaving exactly as documented. So read what your venue's logon signs
before porting a `build_logon` into `on_connected`. `dz-ingress-fix`'s own
crate documentation holds the canonical statement of this, the seam it does
and does not reach, and why the narrower change that would close it has
ordering to settle rather than a parameter to add.

An instrument admitted mid-session reaches a subscription through
`poll_upstream`, which is what a session transport needs and a re-subscribing
one hides: subscriptions live on the session, so without it the instrument
waits for a reconnect while the feed looks healthy. Write only what is
outstanding there — nothing on that path is deduplicated.

The session's own keys are `[source.upstream.session]`, a subtable of the
venue's own `upstream`:

```toml
[source.upstream.session]
endpoint = "203.0.113.10:9443"        # host:port, no scheme
server_name = "session.example.com"   # what the certificate is verified against
```

TLS is on and there is no key to turn it off anywhere but a loopback endpoint.
Both halves of that endpoint are checked at load: `endpoint` for being
`host:port`, and the name the certificate is verified against — `server_name`,
or the endpoint's own host where the key is absent — for being a name a
certificate can name at all. A publisher that starts and then cannot connect is
the shape worth avoiding, and on a `role = "comparison"` source it is a process
that looks healthy with one upstream that never comes up.
The outbound sequence resets at every logon and nothing is persisted, because a
resend delivers deltas whose value has expired while the publisher's own
snapshot recovery is a sequence-correct repair; a document asking for
continuity with `persist_sequence = true` is refused at load, naming the key. A
venue that requires continuity is one this transport does not serve.

### 4. Prove it offline before you point it at anything

`[adapter.replay]` substitutes recorded upstream bytes for the transport. The
adapter cannot tell the difference, which is the property that makes the
exercise worth anything: the real config document, the real registry, the real
adapter, the real lowering, real sockets, real teardown.

`path` names one of two shapes, and what it names decides which:

| `path` names | What replays | Connections |
|---|---|---|
| A directory | One payload per file, in name order, stamped by the host clock | One, the primary's |
| A regular file | An upstream object, the format the recorder writes ([`UPSTREAM-OBJECT-FORMAT.md`](rust/recorder/dz-recorder-upstream/UPSTREAM-OBJECT-FORMAT.md)) | Every connection it holds, under the document's `[[source]]` names |

Either way, read the other end with this repository's own Go parser, asserting
*values*, not datagram counts. Every end-to-end exercise here does exactly that,
and each one has found bugs that no unit test did.

#### A recording of several connections

**An upstream object replays every connection it holds**, each under the
`[[source]]` block of the same name, so an adapter that joins several streams is
proven offline under the connection names it runs with live. The object's names
and the document's enabled blocks (or, with no block, the one transport the
venue built) must be the same set. A name on one side only is a startup error
naming both sides. A declared connection the object holds no record for is up
for the whole window and delivers nothing.

The object must be uncompressed. The recorder publishes `.dzus.zst` by default,
and the runtime does not link `zstd`: decompress with `zstd -d` first. A
compressed object is refused with that instruction. An object whose stamps span more
than 24 hours, from the smallest to the largest, is refused too: a replay ticks
through every 10 ms of its window, and one stamp from an unsynced clock would
make that window decades long.

**The order is a property of the recording, not of the scheduler.** Every input
and the tick take their turn from one cursor over these steps:

| Live run | Replay of a recording |
|---|---|
| A listings poll before any driver | The same call, unchanged |
| A listings poll every second of the publisher's clock | A listings poll at the first tick at least a second of recorded time after the last, counting from the startup poll at the first payload's stamp |
| Ticks on a 10 ms wall-clock grid | Wall ticks for 1.5 s while definitions go out, calling no adapter method, then a tick every 10 ms of recorded time, from the first payload's stamp, between the records |
| `on_connected(c)` when `c`'s network answers | `on_connected(c)` for each connection up at the window's start, in document order, at the first payload's stamp |
| Payloads across connections in wake order | Record order, the order the recorder wrote them, whatever their stamps say |
| `on_disconnected(c, reason)` and a reconnect | At the recorded `disconnected` and `connected` records |
| `poll_upstream` every 5 s after a payload | Every 5 s of recorded time |
| A periodic snapshot rotation on the publisher's clock | The same rotation on recorded time, from the first tick that carries it; none on a wall tick |
| Runs until a guard or a signal | Ticks through one second after the last stamp, closing disconnects in document order, then wall ticks with no hook, no listings poll and no periodic snapshot until the failing exit below |

A tick at exactly a payload's stamp comes before it, and `on_tick` is handed the
tick's recorded time, so an adapter that closes units by time sees the same
ticks between the same payloads as the recorder's re-lowering of that object,
whose grid also starts at the first message. The tail is where they part: the
replay ticks through one second after its last record, connection records
included, and the re-lowering through one second after its last payload. A
recording that ends with a `disconnected` stamped after its last payload, such
as an idle timeout's, therefore calls `on_tick` for longer at its end.
Because the listings are polled on recorded time too, a catalogue that arrives
as a payload is admitted at the next poll, at most a second of recorded time
later, as it would be live, and payloads before that poll are dropped as they
would be live. How fast the host runs the replay changes neither.

**The output can still differ from the re-lowering's where an instrument is
listed inside the window.** The re-lowering polls listings after every payload,
because the archive does not record the runtime's cadence. So a market-data
payload less than a second after the catalogue payload that lists its
instrument is dropped here, as live, and admitted there. The re-lowering
reports that case as the caveat `InstrumentAdmittedInsideWindow`.

**A threaded venue replays a recording on the inline model.** The order across
worker threads is the order they reach a queue, which no recording can fix, so
the venue's inline form runs, and `[ingress] decode_threads` is not used. A
threaded adapter's `on_payload` must already run the decode and `on_decoded` in
place, which is what the boundary requires.

**The latency families are meaningless in a replay.** `recv_to_send` and
`venue_to_recv` compare recorded stamps with the wall clock at send.

**Writing a fixture object** is `dz_recorder_upstream::UpstreamSegmentWriter`:
declare the connections, then `write_message`, `write_connected` and
`write_disconnected` in the order things happened. `dz-adapter-uds`'s
`write_records` example writes one with `--object`.

#### A fixture directory

Lay recorded payloads out in name order and point `[adapter.replay] path` at the
directory.

**A directory replay drives one connection, however many `[[source]]` blocks
the document declares.** A fixture directory is one recording and nothing in it
says which connection a payload arrived on, so one replaying input replaces
every enabled block and takes the primary's name. Replaying the directory once
per block would publish every payload as many times as there are enabled
blocks, and a race between two copies of one recording is not a race. So a
directory replay is a single-upstream exercise by construction, and a publisher
with several enabled blocks proves the rest with a recording:

- **Every payload reaches the adapter on the primary's connection**, so nothing
  that turns on *which* connection delivered a payload runs offline — the
  primary's own entry is exercised and nothing beside it is: a mapping from a
  connection to the part of the upstream subscribed there, a
  first-copy-wins discard across redundant paths — the second copy never
  arrives, so the discard never runs — or `on_connected` and `on_disconnected`
  for any block but the primary's. The per-`conn` state failure in
  [Several sources for one feed](#several-sources-for-one-feed) is exactly the
  failure a directory replay cannot reproduce.
- **Metric pre-creation reads the input list after the substitution**, so the
  two families labelled by `connection` —
  `dz_publisher_ingress_connection_state` and
  `dz_publisher_ingress_messages_total` — come up with one connection value in a
  directory replay rather than one per enabled block. This is the quiet one: the
  run publishes and nothing names the narrowing, and a venue checking that every
  series renders at startup gets a pass covering one connection out of however
  many it enabled. A recording's run pre-creates every declared name.
- **What a directory replay does settle for several blocks is the document and
  the composition**: the roles resolve, the venue's `main` builds one `Input` per
  enabled block, and the enabled set and the built set are held equal — so an
  enabled block the binary does not build is a startup failure offline too. A
  block carrying `enabled = false` is skipped before either set is formed, so it
  is declared, is not built, and is not a startup failure. Those
  transports are built and never connected, and a line on stderr names how many
  payloads are being replayed, from where, and under which connection.

**A directory replay ticks `on_tick` from the host clock, as a live run does.**
The replaying input stamps payloads with the time it read them, so an adapter
that closes units by time can give a different output on each run. Replay a
recording instead, or re-lower one with the recorder: both tick from the
recorded receive stamps, a tick at exactly a payload's stamp comes before that
payload, and ticks continue for one second
(`dz_adapter_core::RECORDED_TICK_TAIL`) after the last payload.

#### The exit

**A replay that reaches the end of its recording exits non-zero**, either shape,
so the exit code is not the thing to gate on. The recording runs out, the driver
reconnects, and the connect is refused, because a replay that reconnected would
fold the same deltas into the book twice. A recording refuses only once every
step, every closing disconnect included, has been delivered. That refusal is
fatal, and the first primary or upstream-partition connection to give up ends
the process through the consistency guard, which is a failing exit code.
`rust/publisher/dz-publisher-runtime/examples/replay.sh` runs the publisher
accordingly, over a directory and over a recording of two connections. What an
offline proof asserts on is what came out of the sockets (the records a
subscriber decoded, read with this repository's own Go parser) together with
the line stderr carries per replayed payload.

### 5. Configuration

One document, checked at startup, with unknown keys refused — so a misspelled
section is a startup failure rather than a default nobody noticed.

```toml
venue = "a-venue"

[egress]
pin = "192.0.2.10"      # the source address to send from, not discovered
ttl = 1                 # required; no default. 1 is the attached segment only
# snapshot_budget = 4000000 # periodic snapshot bytes per second, whole process

[[feed]]
spec = "top-of-book"
# shard = "alpha"           # optional; absent is the default shard
channel_id = 0
source_id = 1
multicast_group = "233.252.0.10"
mktdata_port = 41000
refdata_port = 41001
# snapshot_port = 41002     # depth feeds only
# snapshot_cycle = "5s"     # depth feeds only: one full rotation of the book
# snapshot_rate = 800       # depth feeds only: snapshot datagrams per second
# send_buffer_bytes = 4194304 # each socket's SO_SNDBUF; absent is the kernel default
heartbeat_interval = "1s"
definition_cycle = "30s"
manifest_cadence = "5s"
idle_guard = "30s"

# A depth feed on the same shard: market-by-price or market-by-order, never
# both. The three ports and the cycle are the same keys for either.
# [[feed]]
# spec = "market-by-order"
# channel_id = 1
# source_id = 1
# multicast_group = "233.252.0.10"
# mktdata_port = 41003
# refdata_port = 41004
# snapshot_port = 41005
# snapshot_cycle = "15s"
# snapshot_rate = 800       # 12,000 datagrams per 15 s cycle, about 324,000 orders

# Order-intent runs in a process of its own, with a document of its own;
# see the order-intent note below for that document.

# Perp-stats: two ports and no snapshot key, alone on its shard and, in
# practice, in a process of its own; see below. Its polled input states
# deliver_unchanged = true under [source.upstream], so every poll is a pass;
# a document without it is refused.
# [[feed]]
# spec = "perp-stats"
# shard = "perps"
# channel_id = 0
# source_id = 32768
# multicast_group = "233.252.0.20"
# mktdata_port = 7100
# refdata_port = 7101

# A second matching engine behind the same upstream: its own shard, its own
# source_id, the same channel_id, and destination ports of its own.
# [[feed]]
# spec = "top-of-book"
# shard = "engine-b"
# channel_id = 0
# source_id = 32769
# multicast_group = "233.252.0.11"
# mktdata_port = 41010
# refdata_port = 41011

[refdata]
state_dir = "/var/lib/a-venue-publisher"
# forget_delisted_after = "168h"   # absent keeps every Instrument ID for good
# id_allocation = "derived"        # or "derived_key" or "stated"; absent is "sequential"; see below
# identity = "venue_key"          # absent is "symbol"; see below before setting it
# venue_keys = "stated"            # absent is "symbol"; only under identity = "venue_key"

[refdata.selection]
bootstrap_top_n = 64
max_published = 256
warn_published_above = 200

[ingress]
kind = "websocket"

[adapter]
kind = "a-venue-tob"

[adapter.upstream]
# the venue's own keys, deserialized by the venue's own code

[adapter.credentials]
# paths, never secrets
```

- **`pin` is not optional in practice.** An egress that resolves its source
  address off the default route sends from the wrong interface the moment the
  feed lives on a tunnel — and the IGMP report leaves by the wrong path too, so
  the symptom is silence that reads as a clean feed.
- **`ttl` has no default, and a document that omits it is refused at load.**
  State the hop count the group's path actually takes; if the subscribers are on
  the attached segment, that value is `1`. It is required because a wrong hop
  count is invisible from every direction an operator can look: a locally
  attached subscriber receives, so a check on the publisher's own host passes;
  every datagram is sent successfully, so nothing in the egress series moves,
  because the kernel accepted each one and a router discarded it; and a
  subscriber that never joined has nothing to number, so gap detection reports
  nothing either. `ttl = 0` is refused as well: it is not a smaller hop count
  than `1` but a datagram the kernel accepts and no interface ever carries.
- **`source_id` and `channel_id` are identity on the wire.** Two publishers
  sharing a `Source ID` on one group are indistinguishable to a subscriber's gap
  detection. **`source_id` is the shard's**: it names the matching engine the
  shard publishes, every block of one shard states the same one, and a shard
  whose blocks disagree is refused at load naming it
  (`ShardSourceIdsDisagree`). Two shards may state two, which is how one
  process publishes two engines that sit behind one upstream stream. Two
  `[[feed]]` blocks may share a `channel_id` as one shard's two feeds,
  Top-of-Book and Market-by-Price, on five distinct destination ports, where the
  ID names one instrument set on both. Two shards may share one only when their
  `Source ID`s differ and no destination port is shared: a channel instance is
  keyed by source IP address, `Channel ID` and destination port, with no group in
  it, so the port is what keeps their channel instances apart, and a different
  group does not. Everything else on one ID is refused at load naming both
  blocks: two blocks of one specification and one `Source ID`
  (`DuplicateChannelId`), two shards of one `Source ID`
  (`ChannelIdOnTwoShards`), and a port two blocks have in common, whatever
  their shard or `Source ID` (`ChannelInstancePortShared`). Two engines may
  share a group but never a port on it, whatever their `channel_id`s
  (`SourceIdsShareAPort`): the recorder's feed and the parser in front of each
  in-repo subscriber read one group and one port per port role, so a shared
  port puts two engines in one archive and one subscriber's state. One
  engine's two shards may share a port set on two `channel_id`s.
- **`shard` is optional, and an operator needs it only when one process carries
  several channels of one specification.** Absent means the default shard, which
  is what a publisher with one channel per specification has always been, so a
  document that never names one keeps meaning what it always meant. Blocks
  sharing a `shard` carry one published set — one `Instrument Count`, one
  `Manifest Seq`, one definition cycle — while each block stays its own channel
  instance, with its own sequence series, `Reset Count` and era. The venue's
  adapter admits an instrument by shard name and still cannot name the
  `Channel ID` that shard resolves to; the mapping between the two is this
  document's. Every shard carries a block for every specification any shard
  carries, and a document leaving one out is refused at load naming the shard
  and the specification it has no block for: an instrument admitted to a shard
  with no top-of-book block would have quotes that reach no wire.

  A shard carries **at most one depth feed**: `market-by-price` or
  `market-by-order`, beside `top-of-book`. A shard naming both is refused at
  load as `TwoDepthFeedsOnOneShard`, naming the shard and both. The runtime
  keeps one snapshot rotation, one list of owed recoveries and one book shape
  per shard. Every shard carries the same specifications, so market-by-price
  on one shard and market-by-order on another is refused too, as
  `ShardSpecsDisagree`. A venue that publishes both depth feeds runs them in
  **separate processes**, each with its own `[refdata] state_dir`.

  A shard is one matching engine's partition of the instrument set, and it
  carries that engine's `source_id`: every definition, quote, trade, level and
  clear for an instrument admitted to it carries the shard's `Source ID`. Two
  engines may each list one ticker; each shard's offer is recalled among its
  own engine's instruments, so the two are two instruments with two
  `Instrument ID`s, from one ID space for the process. The rule that every shard
  carries every specification holds across engines too. An engine to be
  published on fewer feeds than another is either published on all of them, or
  run as a **second process** with its own `[refdata] state_dir`, which reads
  the upstream source again.

  A name is one lowercase path component of at most sixty-four bytes, because it
  becomes one. Spelling the default shard's own token is refused rather than
  taken as a synonym: two spellings of one shard would be two era files. And the
  default shard keeps `<spec>.era` under `[refdata] state_dir` rather than
  gaining a shard component, so adding the key to a document for the first time
  renames no state a running deployment reads — a renamed era file reads as *no*
  era file, and a publisher that has been on era 7 for months would restart on
  era 1 and announce nothing.
- **Order-intent runs in a process of its own, with a document of its own.**
  One `[[feed]]` block, and the sections every document has around it:

  ```toml
  venue = "a-venue"

  [egress]
  pin = "192.0.2.10"
  ttl = 1

  [[feed]]
  spec = "order-intent"
  channel_id = 0
  source_id = 32768
  multicast_group = "233.252.0.12"
  mktdata_port = 7100
  refdata_port = 7101
  heartbeat_interval = "1s"
  definition_cycle = "30s"
  manifest_cadence = "5s"
  idle_guard = "30s"

  [refdata]
  state_dir = "/var/lib/a-venue-intent-publisher"   # not the book publisher's

  [refdata.selection]
  bootstrap_top_n = 64
  max_published = 256
  warn_published_above = 200

  [[source]]
  name    = "actions"
  ingress = "filetail"
  role    = "primary"

  [source.upstream]
  path = "/var/lib/venue-node/data/actions/hourly/{yyyy}{mm}{dd}/{H}"
  start = "end"
  jump_after = "10s"

  [adapter]
  kind = "a-venue-intents"
  ```

  Its block takes `mktdata_port` and `refdata_port` and no snapshot key: a
  `snapshot_port`, `snapshot_cycle` or `snapshot_rate` on it is refused at
  load. Its `channel_id` is 0, the one channel this version of its
  specification defines, and any other is refused as
  `OrderIntentChannelNotZero`. It goes on one shard. The order-intent
  specification uses one `Source ID` per venue, which subscribers dedupe and
  compare accounts on, and two shards would need two, so a document naming
  the feed on two shards is refused as `OrderIntentOnTwoShards`. Run one
  order-intent process per venue. The runtime does not refuse the feed beside
  top-of-book and a depth feed on that one shard, but the documented
  deployment runs it alone, for four reasons.
  A process ends whole: a lost book or a consistency-guard exit ends every
  shard and feed, and would restart the intent feed and change its
  `Reset Count`. The load: recovering each action's signer costs CPU that
  belongs on a decoder thread of its own. The upstream source differs: a venue
  that writes its actions to their own files has its own dedupe window and
  live-edge rule. And the latency families would mix, since an intent counts as
  `book_update`.

  **A restart is a new era, and nothing from the downtime is published.** The
  feed sends no `EndOfSession`; a subscriber learns of the restart from the
  `Reset Count` change. For a file tail feeding an intent process, keep
  `start = "end"`, the default: a restart is a first connect, and
  `"beginning"` or `"offset"` re-emits old actions on every restart. Set a
  `jump_after`, so a reader that falls behind jumps to the live edge: late
  intents are worse than absent ones. The runtime cannot check either key,
  since it does not know which input feeds which feed.

  **The runtime does not dedupe intents.** The adapter claims each action once,
  in its decoder, by the venue's full-precision identity, before it recovers
  the signer, in a table every decoder shares.
- **Perp-stats runs in a process of its own, alone on its shard.** A shard
  that names it beside any other feed is refused as `PerpStatsNotAlone`:
  admission is per shard, the feed carries perpetuals only, and beside
  top-of-book either top-of-book would lose every spot instrument or
  perp-stats would be handed them. Its block takes `mktdata_port` and
  `refdata_port` and no snapshot key, since each poll is a full pass. Run one
  shard per matching engine, each with its own `source_id` and `channel_id`.
  Its polled input sets `deliver_unchanged = true`:

  ```toml
  [[source]]
  name    = "stats"
  ingress = "poll"
  role    = "primary"

  [source.upstream]
  endpoint          = "https://192.0.2.30/info"
  poll_interval     = "1s"
  deliver_unchanged = true
  ```

  Without it a poll whose body did not change is liveness, publishes nothing,
  and leaves a subscriber who joined during it waiting for a poll that did.
  So a perp-stats document whose polled input omits it, or states `false`, is
  refused as `PerpStatsPollSkipsUnchanged`. That holds for every enabled
  polled input, `[adapter.upstream]` for a publisher with one.
  A slower second request, where a venue splits its values, is a second
  `[[source]]` at its own `poll_interval` with `role = "upstream-partition"`,
  so a fatal error on it ends the process rather than leaving three fields
  unavailable with nothing to say so. **An upstream that takes its request in
  a `POST` body cannot be polled yet**: the polled transport sends a `GET`
  with an empty body, and the request body is a planned follow-up.
- **`definition_cycle` and `idle_guard` are one answer per publisher**, even
  though they are written per feed. One reference-data registry serves every
  feed, because `Instrument ID` identity can only be one thing, and the idle
  guard measures one publisher's silence. Two enabled feeds stating different
  values is a startup error naming both, rather than the first block's answer
  quietly winning.
- **`forget_delisted_after` is what bounds the state record, and it has a
  cost.** Each new instrument appends one line to `[refdata] state_dir`, and a
  delisted one keeps its entry so that a relisting gets its own `Instrument ID`
  back. For a venue that lists short-lived instruments, the entries have no end
  unless this key is set. Set, an entry is dropped by the first compaction
  written after the instrument has gone that long unpublished, and **a symbol
  the venue relists after it has been dropped is minted a new `Instrument ID`**: a
  subscriber holding the old one sees an instrument end and a different one
  begin. A relisting before that compaction keeps its own ID. State it longer than any gap after
  which the venue relists a symbol it delisted. No `Instrument ID` is ever
  re-issued, whatever it is set to. Anything under a second is refused, and a
  fraction of a second above that is rounded up. A compaction the disk has no
  room for leaves the record as it is, and the publisher goes on appending to
  it and serving every `Instrument ID` in it.
- **`id_allocation = "derived"` is for a channel published from more than one
  host.** Under the default, `"sequential"`, an `Instrument ID` is the next
  number in the order this process first saw each instrument, so two hosts
  carrying one channel agree only while they see every listing in the same
  order. Under `"derived"`, a symbol the record does not hold gets the CRC-32
  of its `Symbol`, at or above a floor that is the record's `next_id` when the
  key was first set. Two hosts then agree on every ID without sharing anything.
  A derived ID that is zero, below the floor, or already held is declined, not
  moved, and the publisher names the symbol, and the holder if there is one,
  in a log line. One divergence is left: two hosts that first admit a
  colliding pair in opposite orders hold the ID under different symbols. It
  needs a CRC-32 collision, and is reported on both hosts rather than
  prevented. Three rules come with it:
  - **Every host of the channel starts from the same record, or all of them
    start from none.** Seed a new host in two steps. First switch the host it
    is seeded from to `"derived"`, with a restart. Then copy that host's
    `instruments.state` into the new host's `state_dir` before the new host
    first starts: not the era file and not `writer.lock`. The copy can be
    taken while the source runs. A copy of a host still minting sequentially
    goes stale with its next mint, which is why the switch comes first. A
    host started cold derives IDs for symbols a seeded one holds below its
    floor, and disagrees on every one.
  - **It forgets nothing.** It is refused together with
    `forget_delisted_after`.
  - **There is no way back.** A record written under `"derived"` is refused by
    a later `"sequential"` start.
- **`identity = "venue_key"` is for a venue whose names outgrow the
  `Symbol`.** Under the default, `"symbol"`, the registry recalls an
  instrument by its padded 64-byte wire `Symbol`, so two tickers that agree on
  their first 64 bytes are one instrument and share a book. Under
  `"venue_key"` it recalls by the venue key: `InstrumentSpec::venue_key`, or
  the stated `symbol` untruncated where that is `None`. Two such tickers are
  then two instruments with two IDs, both carrying the same truncated
  `Symbol`, which a subscriber tells apart by `Instrument ID`. The record is
  rewritten in a keyed layout at the first start, and a later `"symbol"`
  start refuses it. Four rules come with it:
  - **Declare whether the adapter states its own keys.** `venue_keys =
    "symbol"`, the default, says every key is the stated `symbol`, and an
    offer stating a different `venue_key` is refused. `"stated"` takes the
    adapter's keys. A keyed record is refused under the other declaration,
    and the only way past that is a fresh record, with new IDs, so declare
    `"stated"` before the first start if the adapter will ever state keys.
  - **An unkeyed record opens only where every key is known.** An entry whose
    `Symbol` may have been cut from a longer name (fewer than four bytes of
    padding), and under `"stated"` every entry, is refused at the first start
    until a mapping resolves it. Nothing is claimed by offer order.
  - **A publisher moving from its own registry seeds before its first start.**
    `dz_publisher_refdata::seed` writes `(venue key, Instrument ID)` pairs and
    a `next_id` into the state directory, merging with what is there and
    refusing every disagreement. Kalshi's `instruments.json`, `{ "next_id": N,
    "tickers": { ticker: id } }`, is exactly such a mapping. The same call
    resolves the cut entries of an unkeyed record, or with `retire_unmapped`
    forgets the ones it does not name. A rollback exports with
    `StateRecord::load`, whose entries carry their keys, and the next import
    seeds again. The exported `next_id` must be above every ID the entries
    hold. A sequential record's is; a `"derived"` or `"derived_key"` record's
    is the floor under every derived ID, so a sequential registry handed it
    would mint IDs a derived key already holds. Export one more than the
    highest held ID instead. After a `StateError::Write` the outcome is not known: reload,
    and run the same seed again, which is safe.
  - **Seeding comes before `id_allocation = "derived_key"`, not after.**
    `"derived_key"` is `"derived"` with the venue key as its input, so two
    keys on one `Symbol` derive two IDs. A derived record takes only a seed
    that resolves entries it already holds, and a record is never moved
    between `"derived"` and `"derived_key"`. `"derived"` is refused with
    `venue_keys = "stated"`: it derives from the display `Symbol`, which a
    venue may rename under the same key, so a host that admitted the key
    before a rename and one started from no record after it would publish one
    instrument under two IDs. `"derived_key"` derives from the key, which a
    rename leaves alone.
- **`id_allocation = "stated"` is for a publisher moving onto this runtime
  whose subscribers already hold its venue's IDs.** The adapter states each
  instrument's ID when it lists it, through `ListingSink::list_stated`, and
  never in an event: events still name an instrument by the handle the
  listing returned. The runtime mints nothing. It checks each stated ID,
  stores it in the record and publishes it, so two hosts with no shared state
  agree on every ID while the venue's own IDs are stable. `0` is an ID like
  any other here, and `0xFFFFFFFF` is refused, because the order-intent
  specification reserves it as "no instrument". Five rules come with it:
  - **It needs `identity = "venue_key"`.** A moved ID is a rule per key, and
    under `"symbol"` two keys that agree on their first 64 bytes are one
    instrument, so the second key's ID would read as a move of the first's.
  - **Every offer states an ID, and only under this key.** An offer through
    `list` or `list_on` is declined under `"stated"`, and an offer through
    `list_stated` is declined under any other allocation. Both are counted
    under `dz_publisher_refdata_load_errors_total{reason="config"}`, and the
    exit report says how many.
  - **A collision is refused, never moved.** IDs are unique across the
    process, whatever the shard or its `source_id`, and whether the holder is
    published or delisted. A key stating an ID another key holds is declined,
    named in a log line with the key that holds it, and counted under
    `reason="schema"`. A venue that numbers each matching engine from 0
    cannot state IDs for two engines in one process.
  - **A moved ID is refused, never followed.** A key the record holds under
    one ID and the adapter states under another keeps publishing under the
    recorded ID if it is published, and is declined if it is not. Either way
    a log line names the key and both IDs, and it is counted under
    `reason="schema"`. Confirm with the venue. If the venue really renumbered
    the instrument, start every path from an empty `state_dir`: that loses no
    published ID, since the adapter states every one again on the next poll,
    but it loses the retired entries, so a later re-use of one of those IDs is
    no longer caught.
  - **It takes no seed, forgets nothing, and has no way in or out.** `seed`
    refuses a stated record (`RecordIsStated`), and a seed into an empty
    directory writes a sequential record, which a `"stated"` start refuses.
    `forget_delisted_after` is refused with it, because the retired entry is
    what turns a venue's re-use of a retired ID into a collision. A record is
    never moved to or from `"stated"` (`StatedAllocationChanged`). The record
    is layout 6, which a build that predates this release refuses at startup,
    so a rollback past it needs an empty `state_dir`.
- **The state record remembers which shard was served under which
  `source_id`.** There is still one record and one `Instrument ID` space per
  process. A process stating one `Source ID` writes the record as before. The
  first start that states several rewrites it in layout 5, which maps each
  shard to its `Source ID` and names the `Source ID` on every entry. A build
  that predates layout 5 then refuses the record at startup, so a rollback past
  this release needs the record from before that start. A shard restated under
  another `source_id` is refused (`ShardServedUnderAnotherSourceId`), because
  every `Instrument ID` it minted was published under the old one; restore the
  old value or start that publisher from an empty `state_dir`. A record minted
  under one `Source ID` that no shard states is another publisher's
  (`StateBelongsToNoConfiguredSourceId`). The first several-ID start cannot check
  shards an older record never named: a shard that served under one ID in a
  one-ID process and states another in its first several-ID start is not
  refused, and its instruments are minted new IDs under the new engine. Merging
  several one-engine publishers into one process keeps one engine's IDs:
  `seed` takes a seed for one `Source ID` the record serves
  (`SourceIdNotInRecord` otherwise), and the other engines' instruments whose
  IDs collide are minted again. Under `id_allocation = "derived"`, two engines
  listing one ticker derive one ID and the second is declined; a venue whose
  engines share tickers uses `identity = "venue_key"` with `"derived_key"` and
  keys that carry the engine.
- **A depth feed with no `snapshot_cycle` cannot be joined mid-session.** It
  still emits the recovery snapshots a reset obliges, but a subscriber that
  arrives after the deltas started has nothing to build a book from — a level
  update states the resting quantity at a price, so nothing later corrects a
  missing start. The publisher says so at startup; both shipped publishers run
  a periodic snapshot, both at five seconds.
- **A snapshot is paced at `snapshot_rate`, and a deep book stretches the
  lap.** A capture is held in its channel's slot and sent at most one tick's
  worth at a time (8 datagrams at the default 800 a second), and the rotation
  takes no other instrument on that channel until it ends. An order book of
  10,000 orders is 371 datagrams, about 470 ms at the default, so two such
  books cannot lap in a 500 ms cycle. The rate cannot be checked against the
  cycle at load, because the divisor is the books' sizes: the publisher prints
  each depth feed's capacity at startup, and counts a lap the rate could not
  carry, on the decade schedule and in the exit report. Raise the rate or
  lengthen the cycle. A recovery snapshot is never paced. One burst is
  allowed: a reset for any instrument on a channel first sends the rest of a
  paced snapshot in flight there at once, up to about 360 datagrams for a
  10,000-order book, so the reset never falls inside another instrument's
  group. Those datagrams are a debt the next ticks repay at the rate, and the
  rotation captures nothing on that channel until it is paid. So a channel
  owes at most one snapshot: a reset while it is paying finds nothing to
  finish, and a storm of resets stalls the channel no longer than one deep
  snapshot takes at the rate. A recovery does not wait for the debt.
- **Every channel's periodic snapshots share one budget, in bytes.** A tick
  serves as many due snapshots as `[egress] snapshot_budget` carries, 4,000,000
  bytes a second when absent: about 30,000 small books on 10 s cycles three
  times over. Each channel is still held to its own `snapshot_rate` beneath
  it, and a small book is one datagram, so a channel needs a rate of at
  least its published count over its cycle: 1,580 for 15,800 instruments on
  10 s. Set it a few percent above that. At 1,600, that channel laps in
  10.0 s on the 11 to 13 ms ticks a loaded loop runs, because the rate and
  the budget are credited for the time a tick actually took, up to two
  ticks; headroom beyond that only repays sooner the backlog a stall of more
  than 20 ms leaves. At the default 800 the same channel laps in 19.75 s.
  This is on by default: a process that upgrades goes from a hundred
  periodic snapshots a second to as many as its cycles ask for, within
  4,000,000 bytes a second. Deep groups in flight count against it at their
  channels' rates, so no more start together than the budget carries. The
  one exception is a channel whose own `snapshot_rate`, in full datagrams
  (about 1,232 bytes each), passes the budget: it sends at that rate while
  its group is in flight, alone, and the debt it leaves holds the rest back
  until repaid. Keep every channel's rate within the budget. The publisher
  states the budget at startup. A
  tick that runs out of budget with a snapshot still due is counted
  (`dz_publisher_snapshot_schedule_overruns_total`). A lap the budget held
  back past its cycle for the deep groups other channels had in flight is
  counted on `dz_publisher_snapshot_laps_held_total`, and a lap a channel's
  own rate held back past its cycle on
  `dz_publisher_snapshot_laps_late_total`; a lap is counted on one of the
  two, never both. Each depth channel's last pass
  is `dz_publisher_snapshot_pass_seconds`, its cycle
  `dz_publisher_snapshot_cycle_seconds`, and when its last pass closed
  `dz_publisher_snapshot_last_pass_timestamp_seconds`: alert on the pass
  above `1.1 x` the cycle, and on the last pass older than that, which is a
  rotation that has stopped. The metrics crate's README has both rules.
- **`send_buffer_bytes` sizes the bursts a socket absorbs.** The sockets are
  non-blocking, so a full send buffer loses the datagram and counts it on
  `dz_publisher_egress_errors_total{reason="send_would_block"}`, labelled with
  the feed; it never waits. The kernel default, about 208 KiB, loses
  datagrams in ordinary bursts: a gap until the next snapshot on a depth
  feed, and lost for good on order-intent, which has no snapshot. The key
  applies to every socket of its block: mktdata, refdata and snapshot. Linux
  caps the request at `net.core.wmem_max` without an error, so raise that
  sysctl on the host to at least the request. The publisher reads the size
  back at open, logs it once per socket, warns naming `net.core.wmem_max`
  when it is short, and exports it as
  `dz_publisher_egress_send_buffer_bytes`, one series per shard. Linux
  reports twice what it grants, so a whole grant of 4 MiB reads 8 MiB.
  Refused at 0 and above 1,073,741,823. A size below the kernel default
  shrinks the buffer, and the publisher warns about it: the key is in bytes.
  On macOS and the BSDs, a request above 8/9 of `kern.ipc.maxsockbuf` is
  refused by the kernel, so the socket keeps its default and the warning
  names that sysctl. Raise it to at least 9/8 of the request, as the warning
  says.
- **A bigger send buffer can move the loss down the stack.** Once the socket
  buffer stops filling, a burst can overflow the queue below it: the qdisc,
  or the `txqueuelen` of the egress or tunnel interface. Linux UDP then gets
  `ENOBUFS`. Without `IP_RECVERR` it drops the error, bumps
  `Udp SndbufErrors`, and the send reports success. So
  `send_would_block` can read 0 while datagrams are still lost. After you
  raise the buffer, watch `SndbufErrors` with `nstat`. If it rises while
  `send_would_block` stays flat, the queue below the socket drops. Check
  `tc -s qdisc` and the device's `txqueuelen`.
- **Addresses in examples are documentation ranges** (RFC 5737 and
  MCAST-TEST-NET). `scripts/check-public-repo-rules.sh` enforces that for code
  in this repository, and it is the same habit worth keeping in a config
  template: an address in an example is copied into production sooner or later.

### Several sources for one feed

A venue often carries the same book twice by different paths — a websocket and a
FIX session, a local socket and a remote stream, two validators of one chain.
They are **not the same stream**: conflation differs, per-connection sequencing
differs, and each arrives at its own moment. So which one publishes is a
decision, and `[[source]]` is where it is stated:

```toml
[[source]]
name = "ws"                 # the `connection` metric label, from the file
ingress = "websocket"
role = "primary"            # this one publishes

[source.upstream]
# the venue's own keys, for this source

[[source]]
name = "fix"
ingress = "fix"
role = "comparison"         # connected, driven, counted — for the race

[source.upstream]
```

- **Exactly one `primary`, publisher-wide, and it is a startup error
  otherwise.** Two primaries are two publishers' worth of events on the channel
  instances they reach: the `Sequence Number` series is per channel instance, so
  a subscriber's gap detection reads the two interleaved as its own losses and
  cannot tell which. None is a publisher whose data has no path to the wire at
  all, heartbeating channels it never fills.

  Publisher-wide and *not* per feed, and that is not a simplification. A per-feed
  rule would be a statement about routing this runtime does not do: every
  source's payloads reach one adapter, the adapter emits events, and no event
  carries the source it came from — so nothing here can confine one source's data
  to one feed. There is no `carries` key for the same reason. A key that reads as
  a partition while nothing partitions is worse than no key: it made two
  primaries with disjoint declarations resolve cleanly while both upstreams'
  events landed on one channel instance.
- **An upstream that arrives partitioned declares one `primary` and one
  `upstream-partition` per further connection.** A partitioned upstream is one
  whose connections each carry instruments no other connection carries — a
  venue that splits its subscriptions across sessions, or admits only so many
  instruments per connection. Losing one of those loses that subset entirely,
  so `role = "upstream-partition"` says one thing about a live run: **its fatal
  error ends the process**, exactly as the primary's does.

  ```toml
  [[source]]
  name = "ws-a"
  ingress = "websocket"
  role = "primary"              # the one the published set is defined against

  [[source]]
  name = "ws-b"
  ingress = "websocket"
  role = "upstream-partition"   # carries what `ws-a` does not
  ```

  Declare that second connection `comparison` instead — the only other role
  that is not a primary — and a fatal error on it is a driver dropped, a gauge
  at 0, and a publisher that carries on serving the instruments it still gets:
  half the published set goes stale while the process reports itself healthy,
  and the idle guard sees nothing because the surviving connections keep the
  aggregate busy.

  Which connection is nominated `primary` is the operator's choice, and the
  one-primary rule counts it and nothing else — so a partitioned upstream is
  one primary however many connections it arrives on. The role states **no
  routing**: it names no instruments, no feeds and no shards, every payload
  from it reaches the one adapter exactly as the primary's does, and the
  adapter is what knows which instruments arrive where. It is not a `carries`
  key under another name, and what makes it statable is that it describes
  nothing but which failures are fatal and, at load, whether two of these
  blocks may state one credential.

  **What it covers is a fatal error, and that is narrower than "the partition
  stopped working".** A driver returns only on `IngressError::Fatal`, which is
  any non-retryable connect, send or receive operation on that connection — a
  configuration fault found at connect most of all, and equally a message the
  transport cannot carry at all; `Connect` and `Ended` are the retryable cases,
  retried for ever with no attempt limit. So a partition whose session the venue
  stops accepting mid-run, or whose host stops resolving after start, reconnects
  at the backoff ceiling and the process does **not** end: its instruments go
  stale, its `connection_state` flaps or sits at 0, and the venue-wide idle
  guard stays quiet because the other connections keep the aggregate busy.
  Watch `dz_publisher_ingress_connection_state` and
  `dz_publisher_ingress_reconnects_total` per `connection`, and alert on a
  partition's gauge at 0 the same way you would on a single-connection
  publisher's.

  **One venue account across the partitions is statable**, which is the shape
  most of them arrive in. The shared-credential rule below refuses two enabled
  blocks when one's whole `credentials` table appears in the other's, and this
  is the one pair of roles it is not asked about: a `primary` beside an
  `upstream-partition`, or two `upstream-partition` blocks, may write the same
  `key_path` and the document loads. A venue that permits several sessions per
  credential and hands out one credential leaves no other way to write it, and
  the refusal's advice — give each block its own credential, or disable one of
  them — would have left you copying one key file to as many paths as you have
  connections.

  What the exemption does not do is promise the venue agrees. Whether one
  credential may hold several sessions is the venue's answer, not this file's:
  if it permits one and you write one, the second logon evicts the first, and
  the symptom is `dz_publisher_ingress_reconnects_total` climbing on two
  connections together with `dz_publisher_ingress_connection_state` alternating
  between them. Give each connection its own credential when the venue issues
  them, and read the exemption as the file getting out of your way rather than
  as a statement about the venue.

  **A `comparison` block is not exempt**, in either direction, and neither is a
  second `primary`. A block in either of those roles carries the whole book, so
  a second logon of it on one credential is the copy-paste the rule exists to
  refuse. A venue whose connections need no credential writes none, and several
  blocks with no `credentials` table are not two logons with one credential.
- **A block may state its own connection policy.** `connect_timeout`,
  `reconnect_backoff_initial`, `reconnect_backoff_max`, `rate_limit_per_second`
  and `idle_timeout` may each be written in a `[[source]]` block, in the same
  syntax and units as `[ingress]`, and override `[ingress]`'s value for that
  connection alone. A block that states none of them runs `[ingress]`'s policy.
  Connections differ for the same reason their transports do: a poll connects at
  once and may answer every few minutes, and a session to a far venue
  negotiates TLS.

  ```toml
  [ingress]
  idle_timeout = "60s"          # every block's, unless the block states its own

  [[source]]
  name = "catalogue"
  ingress = "poll"
  role = "comparison"
  idle_timeout = "15m"          # this connection's own: it polls every 5 minutes
  connect_timeout = "10s"
  ```

  The merged policy is checked per block, and a refusal names the block. A pair
  can be made wrong by one side alone: `reconnect_backoff_initial = "40s"` in a
  block under `[ingress]`'s default 30 s maximum is refused. `[ingress]` is not
  checked alone once there are blocks, since no connection then runs it
  unmerged: that same 40 s may sit in `[ingress]` when every block states a
  larger maximum. A block cannot turn
  off a guard `[ingress]` sets, since TOML has no null: state a long one, or move
  `idle_timeout` out of `[ingress]` into the blocks that want it.
  `decode_threads` stays in `[ingress]`, because it sizes one pool.
- **The transport is named once.** Either `[ingress] kind` for a publisher with
  one source, or `[[source]] ingress` per source. Both is refused: a key read
  only when another is absent is a key an operator cannot reason about. A
  document that names it per source need not write `[ingress]` at all.
- **A polled source states its own endpoint and cadence.** `dz-ingress-poll`
  reads `endpoint` and `poll_interval` out of that source's own
  `[source.upstream]` block — a transport's own keys are the transport crate's
  to parse, the same rule that keeps `[ingress]` in one crate — so the venue's
  `main` deserializes that block and builds the transport from it. It is an
  *interval* and not a cycle: `definition_cycle` and `snapshot_cycle` are one
  pass over a set divided by the set's size, and one tick here is one request
  with no set to divide by. A polled source that omits it does not parse, because
  a transport with no cadence polls in a loop or never. There is no default and
  there is a floor: `50ms` is the shortest cadence the transport runs, which
  refuses the unit slip — `"1ms"` where `"1m"` was meant is one character, and a
  catalogue asked a thousand times a second is how a publisher's address gets
  blocked rather than merely being wrong.

  **Keep `poll_interval` well under the `idle_timeout` in force for that
  block**, which is the block's own when it states one and `[ingress]`'s
  otherwise. The driver hands a receive what is left of the idle guard, so a
  cadence longer than the guard spends that budget and reports idle before the
  next request is due: the driver ends the connection with `timeout`,
  reconnects, polls once, and does it again. `poll_interval = "60s"` under
  `idle_timeout = "30s"` gives one payload per window with `connection_state`
  flapping and `reconnects_total{reason="timeout"}` climbing, on a document that
  reads as correct. Nothing refuses it at load — the transport cannot see the
  policy, and the policy does not know an input is polled — so this is the rule
  that has to be read rather than enforced. An unchanged catalogue is liveness
  and **does not reset the guard**, which is deliberate, so the guard has to be
  long enough for a poll that answers. A polled block beside a websocket that
  wants a short guard states its own longer `idle_timeout`, and the websocket
  keeps `[ingress]`'s.
- **A file-tail block states its own path pattern.** A venue whose node writes
  its market data to files it rotates declares one `ingress = "filetail"` block
  per file series, and `dz-ingress-filetail` reads that block's
  `[source.upstream]`. One line is one payload, without its `\n`.

  ```toml
  [[source]]
  name    = "book-a"
  ingress = "filetail"
  role    = "primary"

  [source.upstream]
  path = "/var/lib/venue-node/data/book-a/hourly/{yyyy}{mm}{dd}/{H}"
  # start          = "end"      # "end", "beginning" or "offset" (with start_file and start_byte)
  # max_line_bytes = 67108864   # a longer line ends the connection; never truncated
  # rotation_grace = "5s"       # how long the old file is read after the next one appears
  # jump_after     = "10s"      # "off" never jumps
  # at_end         = "wait"     # "stop" reads to the end once; a test vehicle
  ```

  Files are ordered by the pattern's fields read as numbers, never by name, so
  an unpadded `{H}` puts `9` before `10`. The venue registers the blocks with
  `dz_venue_composition::filetail::open(cx)`, which needs no venue code:

  ```rust,ignore
  let tails = dz_venue_composition::filetail::open(cx)?;
  Ok(Venue::new(Box::new(VenueAdapter::new(cx)?), tails.inputs)
      .with_collectors(vec![tails.collector]))
  ```

  Series the adapter joins are one `primary` and one `upstream-partition` per
  further series: each carries data no other carries, so a fatal error on any
  of them must end the process. Set each block's `idle_timeout` (or
  `[ingress]`'s, which a block inherits) above the longest quiet spell of that
  series, or a quiet series reconnects with `timeout` while it is healthy.

  **A late line** is one the writer finished in the old file after opening the
  next. It is delivered during the grace, after lines of the new file that were
  read first; that is the one exception to file order within a connection.
  **A jump** happens when the reader has spent `jump_after` connected and
  behind the end of the newest file, added up across connections and cleared
  only when it gets there. Time disconnected does not count. The connection
  ends, and the next connect attaches at the live edge. The adapter sees
  `on_disconnected` then `on_connected`, and the lines between are not
  delivered. Any other break, a truncated or replaced file, a line past
  `max_line_bytes`, or a writer that rotates so often that a fifth old file
  would be in its grace at once, also ends the connection, so an adapter
  applying deltas never reads across a gap.

  The transport's own series carry `connection`, and the venue registry adds
  `venue` and `source_id`: `dz_ingress_filetail_lines_total`,
  `bytes_read_total`, `rotations_total`, `late_lines_total`,
  `abandoned_bytes_total`, `jumps_total`, `skipped_bytes_total`,
  `oversize_lines_total`, `slow_reads_total`, and the gauges `lag_bytes` and
  `lag_files`. Read `jumps_total` beside the venue-to-receive latency: a
  backlog's lines are stale when published, and the histogram says so.
- **The name in the file is the metric label.** `dz_publisher_ingress_*` carries
  `connection`, pre-created at 0 for every declared source, so a second upstream
  that never came up is a series sitting at zero rather than no series at all. A
  name with leading or trailing whitespace is refused rather than trimmed —
  `"ws"` and `"ws "` would be two series a dashboard cannot tell apart. A
  replay of a recording pre-creates every declared name, as a live run does.
  A directory replay follows its one replaying input instead, so `connection`
  takes one value whatever the document declares — a narrower label, not a
  single series, since `dz_publisher_ingress_messages_total` keeps a child per
  `message_type` under it: see
  [Prove it offline before you point it at anything](#4-prove-it-offline-before-you-point-it-at-anything).
- **One session per source, and per nothing else.** One driver is opened per
  enabled `[[source]]`, so a publisher carrying sixty-two channel instances of
  one feed specification over one source opens **one** upstream connection: a
  shard partitions the published set and says nothing about how many upstream
  connections exist. That matters on a session transport, because a venue may
  permit one session per credential and answer a second logon by evicting the
  first.

  So **two enabled sources are refused at startup, naming both blocks, when one
  block's whole `credentials` table also appears in the other's.** That is the
  copy-paste failure: a second block with a new endpoint and the credential
  nobody changed — equal tables where it was copied and left alone, and one
  table inside the other where a `passphrase_path` was added afterwards and the
  `key_path` beside it was not.

  Containment, and not any key the two happen to agree on: the keys under
  `credentials` are the venue adapter's, so nothing in the runtime can tell an
  identity path from a trust root, and two accounts each holding their own
  `key_path` while pointing one `ca_path` at the same bundle are an ordinary
  deployment. The question the check can answer without reading a key's name is
  whether anybody edited one — a table that disagrees with another on a key
  they both write is one somebody edited, and a table lying wholly inside
  another is one nobody finished editing.

  What the check cannot see is two *different* paths holding the same account —
  nothing here can know that, and its symptom is both sources reconnecting in
  step, with `dz_publisher_ingress_connection_state` alternating between them.
  The venue's own logon refusal is the authority.

  **The one pair of roles this is not asked about** is a `primary` beside an
  `upstream-partition`, or two `upstream-partition` blocks: those are several
  sessions of one venue account by definition, and one credential between them
  loads. Every pair involving a `comparison` is refused as above, and a second
  `primary` is refused by the one-primary rule, so the copy-paste is intact — a
  block duplicated and left alone carries the role it was copied from, and
  reaching the exemption costs you the one line copy-paste is defined by not
  editing. See the `upstream-partition` bullet above for the limit of it.
- **Absent `[[source]]` is one source**, named by the transport the venue builds.
  Every document written before the array existed still means exactly that,
  including that its fatal errors end the process.

**The runtime does not merge two sources — the venue does.** Every source reaches
one adapter, and each payload carries the connection that delivered it, so the
adapter decides which of two prices is current and when to fail over. That is
the same rule as the book state machine, for the same reason: it follows the
venue's microstructure, and one shipped publisher already reconciles two
validator streams this way with a reorder window and a grace fallback.

Two consequences an operator has to know before configuring a second source.

**`role` is not a gate on what reaches the wire.** The runtime cannot keep a
`comparison` connection off it, because the adapter emits events and no event
carries the connection it arrived on. What it buys is the name in the file, the
startup check above, what an analysis tier reads to know which side of a race is
which — and one runtime behaviour: **whether a fatal error on that connection
ends the process.** A driver returns only on a fatal error, and those are the
non-retryable connect, send and receive operations: an invalid endpoint, a
missing credential path, an unsupported scheme, a message the transport cannot
carry at all. A fatal error on the `primary` ends the process, and so does one
on an `upstream-partition`, because what either carries the published set
depends on. A fatal error on a `comparison` does not: a mistyped URL on one is
that connection's driver dropped and named, with its `connection_state` left at
0 — the alert for exactly this case — and the primary carrying on.

**Nothing retries that source, and a restart is what does.** Some of those
causes are only fatal for one attempt — a credential path that does not exist
*yet*, under late secret injection, is the plain one — and before this the
process exited and both sources came back together. So the trade has a cost,
and it is this: a fault that used to clear on a restart the process took itself
now needs one somebody takes, and the gauge sitting at 0 is the only thing that
says so. Watch `dz_publisher_ingress_connection_state == 0` per `connection`,
not just the process being up.

**An adapter serving two sources must key its per-connection state by
`conn`.** One adapter object receives every source's `on_connected` and
`on_disconnected`, so an adapter that keeps one upstream sequence cursor, one
authentication token, or one "have I subscribed yet" flag is correct with one
source and silently wrong with two: a comparison connection flaps, the
primary's cursor is cleared, and the primary's next payload is read as a
discontinuity — which an adapter that answers discontinuities with a reset turns
into an `InstrumentReset` and a recovery snapshot on the live wire, from a
connection that publishes nothing. Migration is one config block and one line in
the venue's `main` with the adapter untouched, which is exactly why this is
worth reading first. A directory replay does not catch it, because it drives
one connection, the `primary`'s, and no other block's `on_connected` ever runs.
A replay of a recording does: every connection connects, flaps and delivers
where the recording says it did. See
[Prove it offline before you point it at anything](#4-prove-it-offline-before-you-point-it-at-anything).

## The recorder

The recorder is agnostic to the feed, to the venue, and to whether it is reading
a socket or a file, and **nothing in its record path decodes a datagram** — a
message a decoder would reject is exactly the message the archive must hold,
because the evidence needed to diagnose that bug is what the bug destroys. So
recording a new feed is configuration, not code.

See [`rust/recorder/README.md`](rust/recorder/README.md).

```toml
site = "a-site"
recorder = "recorder-1"
env = "prod"

[[feed]]
spec = "top-of-book"
multicast_group = "233.252.0.10"
interface = "dz0"          # the device, not the address, in AF_PACKET mode
mktdata_port = 41000
refdata_port = 41001
expected_sources = ["192.0.2.10"]
expected_channel_ids = [0]

[capture]
mode = "afpacket"          # the network's copy, not one socket's
buffer = "64MiB"

[archive]
# rotation, compression, staging budget, where objects land

[health]
[metrics]
```

Three things to know before the first run:

- **`afpacket` needs `CAP_NET_RAW` and an Ethernet capture device.** The parse
  reads a 14-byte Ethernet header, so a handle on any other datalink is refused
  at open rather than drained — a tunnel with no link layer of its own opens on
  bare IP, and without the refusal every frame fails the parse, nothing is
  archived, and the recorder reports itself healthy against a live feed. Point
  the feed at a device that has an Ethernet link layer, or run the recorder in
  socket mode, which records on any device and declares its synthesised headers
  as synthesised. Socket mode is recorder-wide, so it applies to every feed in
  that configuration.
- **`expected_sources` and `expected_channel_ids` gate counting and alerting,
  never the archive.** A wrongly recorded datagram is filterable afterwards on
  its source address; a wrongly dropped one is gone.
- **The staging budget is enforced, and it evicts.** A recorder that blocked on
  a full disk would stall its drain thread and turn an object-storage outage
  into a feed-loss incident. It gives up history instead, counts what it gave
  up, and never gives up the segment it is publishing.

### Pointing a feed at a mode

The configuration above is **archive mode**: `dz-recorder` writes objects and
`dz-recorder-load` derives rows from them. It is what a host recording a
production feed for evidence runs, and **the `[archive] staging_dir` and
`completed_dir` in that file are what select it** — there is no flag:

```bash
dz-recorder --config /etc/dz-recorder/recorder.toml
```

**Neither arrangement is a default and no flag names either.** Each is selected
by the resource only it can run on, and the four cases are all the cases there
are:

| `[archive]` directories | `--inline-config` | What runs |
|---|---|---|
| stated | not given | archive mode |
| not stated | given | inline mode |
| stated | given | **refused**, naming the key and the file |
| not stated | not given | **refused**, naming both |

So a host cannot drift between the two: changing arrangement takes an edit that
positively states the new one, and every half-finished edit is a non-zero exit
code before a socket is bound. Deleting the `[archive]` section to stop keeping
bytes for an afternoon reaches the fourth row and refuses — it does not become
inline mode. And nothing in any unit file, pipeline or runbook needs an edit for
this: an archive host selects its arrangement by saying what it already said.

**Inline mode** is the other arrangement — one process that captures the feed,
derives its rows and loads them, keeping no datagrams. It is for bringing a feed
up, for a host that was never going to keep the bytes, and for one deploy unit.
What it gives up is not small: a conformance rule written next month has nothing
to run against, a row cannot be re-derived, nothing verified the bytes the rows
came from, and **no market data rows are derived at all** — `event`,
`instrument` and `book_top` come from a codec walk that archive mode runs in the
loader. Read
[the two modes](rust/recorder/README.md#the-two-modes) before putting a host in
it.

**Two files, and neither has a password key.** The feed above stays in the
recorder's own file — group, ports, `expected_sources`, `site` and `recorder` —
because that file's `config_hash` is written into every row as provenance and a
database endpoint is not part of what a recorder does. Inline mode's own file
carries the window bound, the ring, the spool and its budget, the ledger and the
destination, and is passed beside it:

```bash
dz-recorder --config /etc/dz-recorder/recorder.toml \
            --inline-config /etc/dz-recorder/inline.toml
```

```toml
# /etc/dz-recorder/inline.toml — see rust/recorder/dz-recorder/inline.example.toml
[inline]
window_bytes    = "16MiB"
window_interval = "10s"
ring_datagrams  = 8192
spool_dir       = "/var/lib/dz-recorder-inline/spool"
spool_max       = "8GiB"
ledger          = "/var/lib/dz-recorder-inline/ledger.jsonl"

[clickhouse]
endpoint = "http://192.0.2.20:8123"
database = "recorder"
user     = "dz_loader"
```

- **The `[archive]` section comes out.** Nothing writes an object here, so a
  configuration stating both this file and a `staging_dir` or `completed_dir` is
  a contradiction rather than a mode, and is refused at startup naming the key
  and the file. Ignoring it quietly is how a host is believed to be keeping bytes
  for a year that it never kept for a second.
- **A configuration stating neither an archive nor this file is refused too**,
  naming both. Inline mode needs a spool directory, a ledger and a destination,
  archive mode needs its two directories, and there is no defensible value to
  invent for any of the five: a recorder that guessed a destination would load
  rows into a database nobody chose. Silence is not a mode.
- **No `[[market_data]]` entry is accepted**, and one is refused by name rather
  than ignored. `event`, `instrument` and `book_top` come from a codec walk, and
  nothing in the record path decodes a datagram — the rule that makes the
  transport grains trustworthy, since a message a decoder would reject still
  carries the sequence number whose absence is the finding. A feed whose market
  data rows are wanted runs archive mode, and the loader derives them.
- **`spool_dir` must exist and be writable by the service user**, and `ledger`
  must not be inside it. Both are refused at startup, the second for the reason
  the loader's ledger may not live inside its objects directory: a file the
  budget cannot classify is a file eviction cannot reach.
- **The password comes from `DZ_LOADER_CLICKHOUSE_PASSWORD_FILE`** — a systemd
  credential, readable by the service user alone — or from
  `DZ_LOADER_CLICKHOUSE_PASSWORD`, and from nowhere else. That is where the
  loader's already comes from; inline mode invents no second mechanism.
- **The build carries the mode by default.** `inline` is a default feature,
  because the arrangement is a property of a host's configuration and the
  released asset is one asset for the fleet — a build carrying one arrangement
  would have to be matched to configurations at deploy time. Add `--features tls`
  for an `https` destination: that endpoint is refused rather than silently
  downgraded to plain HTTP with the password on the wire. A binary built with
  `--no-default-features` is the record-only one and can only be in archive mode,
  so it refuses a configuration that selects inline mode by the feature's name.

**`--check` is what the deployment pipeline runs before it restarts anything**,
in either mode, and it is an `ExecStartPre` in the units:

```bash
dz-recorder --config /etc/dz-recorder/recorder.toml --check
dz-recorder --config /etc/dz-recorder/recorder.toml \
            --inline-config /etc/dz-recorder/inline.toml --check
```

It validates both files, plans the feeds — every refusal archive mode makes
about a group, a port role or an interface is made here too — prints which
arrangement is running and what it keeps, and asks the destination for
`SELECT 1`. **The arrangement is the first line of its output in both modes**, so
a deployment pipeline can read which one it has just deployed rather than infer
it from which keys were echoed back. It is also where a configuration stating
both arrangements, or neither, is caught: run as an `ExecStartPre`, an unclear
arrangement costs a failed pre-check rather than a recorder that will not
start. Nothing is bound, nothing is created and nothing is joined, and the
spool and the ledger are not touched, so it is safe against a host that is
already recording. A gate that passed without reaching the destination would let
a pipeline restart a recorder that cannot write.

**Alert on the age of the oldest unposted window, and never on the eviction
counter.** A full spool budget evicts on every window at steady state by design,
so the counter rises whether or not anything is wrong; one window older than the
eviction horizon is history already gone, and no re-run recovers it. This is the
same rule as
[`dz_loader_oldest_unloaded_age_seconds`](rust/recorder/dz-recorder-load/README.md#the-gate-on-that-arrangement)
in archive mode, over windows instead of objects. Size `spool_max` against the
column-store outage the host intends to survive.

### Auditing what was recorded

The point of keeping the bytes is answering *did the publisher send what the
spec says it must, and did it arrive?* after the fact. The analysis tier reads
an archive back and, for a feed whose publisher is built on these crates, can
re-lower the venue's own recorded events offline and join them to the recorded
multicast on `(Instrument ID, Per-Instrument Seq)` — a diff rather than a guess.
Two limits worth knowing before relying on it: a factor the publisher applied
that the wire does not carry cannot be recovered offline, and the join needs the
recorded reference data as well as the market data.

## The infrastructure repositories

This repository holds no addresses, no hosts and no inventory. What follows is
the shape of the work and the order that matters; the values live in the
infrastructure repositories, and each of those owns its own review.

1. **Allocate the multicast group and ports.** One group per feed, one port per
   port role, from the range your fleet owns. Two feeds sharing a group is the
   mistake that produces a subscriber decoding another feed's magic; write the
   allocation down where the next person will look for it, not only in the
   config that consumes it.
2. **Decide the publisher's egress interface and its source address**, and set
   `pin` to it. On a topology where the feed leaves over a tunnel, this is the
   difference between a live feed and silence.
3. **Provision the host**: the binary, a service unit, the state directory, the
   credentials as files with an owner and a mode, and — for a recorder —
   `CAP_NET_RAW`, the capture device and the staging disk. Publisher and
   recorder are separate concerns and usually separate hosts.
4. **Pin the version.** Deploy a version, not a branch. A pin that says which
   build is running is what makes an incident answerable; a role that installs
   *latest* is a fleet nobody can describe.
5. **Roll subscribers before publishers whenever the wire changes.** A
   subscriber implementing an older schema discards a datagram it cannot read
   rather than misreading it, so the symptom of the wrong order is **silence,
   not errors** — and silence is what a healthy feed also looks like from the
   publisher's side.
6. **Apply the schema before rolling a recorder that writes a new column.**
   The loader posts `FORMAT JSONEachRow` with the field names, and ClickHouse's
   `input_format_skip_unknown_fields` defaults to `1`: at that default an insert
   naming a column the table does not have is **accepted**, and the field is
   dropped. A binary rolled ahead of its migration would load rows whose new
   column holds a value nobody wrote, and a view that excludes that value —
   which is what a view over a hash column has to do, since there is no honest
   default for a hash — would read every one of those rows as a row nobody
   recorded. The loader therefore posts every insert with that setting at `0`,
   so the wrong order is a **refused batch and a loud error** naming the field
   and the objects, rather than the silence the rule above warns about. The
   objects stay unloaded and load by themselves once the migration is applied,
   which is why the rule is still the rule: a load that stops is a feed with a
   hole in it until somebody applies the file. Rolling a recorder *back* is
   unaffected — an older binary omits a field rather than sending an unknown
   one, which is a different setting the loader does not touch. The recorder's
   migrations are in
   [`rust/recorder/dz-recorder-clickhouse/db/clickhouse`](rust/recorder/dz-recorder-clickhouse/db/clickhouse/),
   numbered and applied in order, and each says what it costs a deployment that
   applies it late.
7. **Canary one publisher, then walk the rest.** Restarting an era is visible to
   every subscriber of that feed: a `Reset Count` change is a reset, and a
   subscriber is expected to drop its book and re-bootstrap. Doing that to a
   whole fleet at once is a decision, not a side effect of a deploy.
8. **Scrape the metrics before you need them.** The normative `dz_publisher_*`
   and `dz_recorder_*` sets are in
   [`rust/publisher/dz-publisher-metrics`](rust/publisher/dz-publisher-metrics/).
   The one series to alert on first is the connection-state gauge sitting at
   zero: a publisher whose upstream never came up looks identical, from the
   outside, to a market that is quiet.

## Checklists

**A venue on an existing feed**

- [ ] adapter implemented, with the venue's own book state machine reused rather than rewritten
- [ ] `poll_listings` produces the instruments, and can be told about ones that open later
- [ ] `on_connected` composes the subscription, and is idempotent across reconnects
- [ ] the binary registers the adapter under a `kind` token, and links the transports it allows
- [ ] for a venue with several upstreams: one `[[source]]` per connection, exactly one `primary` **publisher-wide** (not per feed), and one `Input` built per `cx.sources()` entry
- [ ] for a venue whose upstream arrives partitioned — each connection carrying instruments no other carries: every connection but the nominated `primary` is `role = "upstream-partition"`, so that a **fatal** error on one ends the process rather than dropping that connection and serving its instruments stale. A partition that reconnects for ever, or that stays connected and stops sending, is not a fatal error and ends nothing — watch `dz_publisher_ingress_connection_state` and `reconnects_total` per `connection`. One venue account across those blocks needs nothing said: the shared-credential refusal is not asked about this pair of roles, so the same `key_path` in each block loads
- [ ] for a venue with several upstreams: per-connection state in the adapter keyed by `conn`, and `on_payload` emitting from the connection it means to publish — the runtime cannot hold a `comparison` source's events back
- [ ] an offline replay run publishes, and this repository's Go parser reads the values back
- [ ] config reviewed for `pin`, `source_id`, `channel_id`, group and ports — and `shard`, for a venue whose instrument set is sharded across channels or which runs several matching engines, each shard stating its own engine's `source_id`
- [ ] for a depth feed: `snapshot_cycle` set, and the adapter's `DepthBound` checked against what its book actually holds
- [ ] for a depth feed: the startup capacity line compared with the deepest books, and no late snapshot laps in the exit report of a trial run
- [ ] for market-by-order: one depth feed per shard, beside top-of-book if the venue publishes it; `snapshot_orders` writes the book as emitted; `full_fill` is the venue's statement; a batching venue states `batch_boundary`; and the venue accepts that `book_lost` restarts every shard of the process
- [ ] for order-intent: one block alone in its own process, `channel_id = 0`, no snapshot key; a file tail at `start = "end"` with a `jump_after`; the adapter dedupes each action in its decoder, since the runtime does not; and no Go parser reads the feed yet, so the offline check is the recording's self-check suite, not a subscriber
- [ ] for perp-stats: one block alone on its shard in its own process; the adapter offers perpetuals only and emits one event per admitted perpetual per poll, every value unavailable where the response omits one, `fetched_ts_ns` from the payload, rates as text; the polled input has `deliver_unchanged = true`, which the runtime refuses to start without; a slower second request is `upstream-partition`, its values held and cleared on disconnect; each perpetual's price exponent is fine enough for a mid between two ticks; and no Go parser reads the feed yet, so the offline check is `perp_stats_feed.rs`, not a subscriber
- [ ] a recorder is configured for the feed before the publisher is pointed at production
- [ ] the recorder's arrangement is a decision, and the configuration states it: the two `[archive]` directories for a feed being recorded for evidence, `--inline-config` only where nobody was going to keep the bytes. `--check` prints which one on its first line, and refuses if the configuration states both or neither. In inline mode, the alert on the age of the oldest unposted window exists, and nothing on this host expects `event`, `instrument` or `book_top` rows
- [ ] metrics scraped, and the connection-state alert exists

**A new feed type**, additionally

- [ ] specified in `edge-feed-spec` and merged there first
- [ ] golden vectors in `testdata/golden/`, asserted by both languages
- [ ] codec crate with `MAGIC` and `CARRIES` transcribed from the message table
- [ ] the lowering builds every message the feed carries
- [ ] a Go parser exists, and a book-builder if the feed has book state. Order-intent and perp-stats have none yet, and their vectors are asserted by Rust alone; `dz-recorder-e2e/tests/intent_feed.rs` and `perp_stats_feed.rs` hold what a recording can show until the checker and a parser land
- [ ] the feed is nameable in a recorder configuration
