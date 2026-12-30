# Publisher crates

What a publisher needs that is not the wire format. The wire format is in [`codec/`](../codec/); the boundary a venue implements is in [`adapter/`](../adapter/) and the transports in [`ingress/`](../ingress/).

| Crate | |
|---|---|
| [`dz-publisher-metrics`](dz-publisher-metrics/) | The normative `dz_publisher_*` Prometheus set and the `/metrics` endpoint |
| [`dz-publisher-lowering`](dz-publisher-lowering/) | Normalized venue events to wire messages: the one implementation every venue shares |
| [`dz-publisher-refdata`](dz-publisher-refdata/) | Instrument identity, the selection policy, and the definition cycle |
| [`dz-publisher-egress`](dz-publisher-egress/) | The transmitter, the per-channel sequencer, `Reset Count` across restarts, and the `DatagramSink` |
| [`dz-publisher-runtime`](dz-publisher-runtime/) | The crate a venue links: config composition, the adapter registry, the guards, the wiring |

A fleet dashboard only works if every publisher emits the same names, so publishers inherit the metric set rather than reimplementing it. The same argument runs through the rest: each of these owns a decision that a publisher re-deciding is a defect class rather than a matter of taste.

## Where the decisions went

| Concern | Owner | Why not the venue |
|---|---|---|
| `Instrument ID` minting and persistence, `Manifest Seq` | `-refdata` | IDs must survive a restart and resolve to a published definition; two writers means published IDs resolve to nothing |
| Decimal and contract scaling | `-lowering` | The conversion has distinct failure modes and each is a different operator action; a venue doing it inline reports none of them |
| `Update Flags`, `Action`, `Per-Instrument Seq` | `-lowering` | Each is derived, and two of them are bytes a venue was allowed to author and got wrong |
| `Sequence Number`, `Reset Count`, the datagram | `-egress` | Per channel instance, persisted across restarts, and capped by the specification |
| The socket: source IP address, non-blocking sends, `[[feed]] send_buffer_bytes` | `-egress` | A full buffer is a counted loss, never a wait, so the buffer is the burst a socket absorbs. The size is read back at open, because Linux caps it at `net.core.wmem_max` without an error |
| Config, guards, shutdown, `EndOfSession` where the feed carries it | `-runtime` | Spec-timed, and the venue's `main` is one call into it |

## The shard and the channel instance

One `[[feed]]` block is one **channel instance**: its own `Channel ID`, its own group and ports, its own sequence series, its own `Reset Count`, its own era, its own snapshot cycle. `[[feed]] shard` names which partition of the instrument set the block carries, in the venue's own word, and several blocks may share one — a block of each specification for one shard is two channel instances carrying one published set. Absent is the default shard, which is what a publisher with one channel per specification has always been.

**A shard owns its `Source ID`.** A shard is one matching engine's partition of the instrument set, and every block of it states the engine's `source_id`. Two shards may state two, so one process can read one upstream stream once and publish each engine under its own ID. The ID is set on each instrument at admission, by the call that composes its definition, and every message the lowering composes for the instrument reads it from there; nothing per event looks a shard up.

**The shard is the unit of reference data, and the channel instance is the unit of sequencing.** The two are different, and that difference is what the rest of this turns on:

| The shard owns | The channel instance owns |
|---|---|
| the published set and its `Instrument Count` | the `Sequence Number` series |
| `Manifest Seq` | `Reset Count`, and the era it is persisted as |
| `Valid` | the snapshot cycle |
| one `DefinitionPacer`, and so one definition cycle | |

Neither is the process, and reading either as the process is a wrong answer rather than a slow one. `reference-data/spec.md` increments `Manifest Seq` "every time the published instrument set changes on this channel" and defines `Valid` against "channel state", so one process-wide published set packed onto every refdata port gives a subscriber a manifest that advances for an admission on a channel it cannot see and an `Instrument Count` it will never receive that many definitions for. `GLOSSARY.md` puts the sequence series, the `Reset Count` and the snapshot cycle on the channel instance, so channel instances drawing eras from one counter get an era decided by their position in the document — and eventually one they have published under before, which a subscriber reads as no restart at all and answers by applying fresh deltas onto a stale book.

What does not partition is identity. One `Registry`, one `Instrument ID` minting table, one writer, one `[refdata] state_dir`: a registry per shard would be N identity spaces over one state directory, and the single-writer claim refuses the second at startup. With several `Source ID`s that still holds: `Instrument ID`s are one space for the process, and only the key an offer is recalled by, which `[refdata] identity` configures, is scoped to the shard's `Source ID`, so two engines listing one ticker publish two instruments with two IDs. The one space is what keeps `(Channel ID, Instrument ID)` unique when two engines share a `Channel ID`. The record maps each shard to the `Source ID` it was served under once a process states several, and refuses a shard restated under another. The selection policy's caps stay publisher-wide too — they are a cap on what this publisher publishes — while each shard's `Instrument Count` is stated on its own channel, which is the combination that shows a shard approaching a cap that is not per shard.

**The default shard keeps the names it has**, and that is an upgrade property rather than a preference. Its era file is `<spec>.era` and not `<spec>.default.era`, because a renamed era file reads as *no* era file and resolves to the first era — a publisher on era 7 restarting on era 1 and announcing nothing is the corruption the corrupt-file refusal exists to prevent, delivered by the upgrade meant to be safe. And a document with no `shard` key means what it always meant, so there is no migration.

**A shard's two feeds may share a `channel_id`.** One ID then names one instrument set on both feeds, and the destination port is what keeps their channel instances apart; the sequence, heartbeat and last-published gauges carry `feed` for the same reason. **So may two shards with different `Source ID`s**, each engine keeping the `Channel ID` it is published on, as long as no destination port is shared: a channel instance is keyed by source IP address, `Channel ID` and destination port, one process sends from one address, and the group is not in the key. Two engines on one group share no port even on different `Channel ID`s, because what reads a feed takes one group and one port per role. In a process with several `Source ID`s, the seven per-channel metric families carry `source_id` per series; see the metrics crate's README.

Refused at load, each for a failure that is otherwise silent:

| Refused | The failure it prevents |
|---|---|
| two blocks naming one `(spec, shard)` pair | two channel instances publishing one partition, whose numbering a subscriber on either reads as its own gaps |
| two blocks of one shard stating different `source_id`s (`ShardSourceIdsDisagree`) | one engine's instruments published under another engine's identity on one of its feeds |
| two blocks of one specification and one `Source ID` sharing a `channel_id` | two writers of one feed's channel, into one set of metric series |
| a `channel_id` shared across two shards of one `Source ID` | one ID naming two instrument sets of one engine, and the reference-data gauges keyed on it one series for both |
| two blocks on one `channel_id` sharing a destination port, whatever their shard or `Source ID` | one channel instance carrying two `Sequence Number` series |
| two blocks of different `Source ID`s on one group sharing a destination port, whatever their `channel_id`s (`SourceIdsShareAPort`) | two matching engines in what one recorder feed archives and one parser reads, since both take one group and one port per port role and key on `Channel ID`. One engine's two shards may share a port set |
| a shard naming both depth feeds, `market-by-price` and `market-by-order` (`TwoDepthFeedsOnOneShard`) | a second rotation, owed list and book shape per shard that nothing keeps, and an adapter answering two snapshot pulls from one book |
| an `order-intent` block on a `channel_id` other than 0 (`OrderIntentChannelNotZero`) | a channel this version of the order-intent specification does not define, which a subscriber told the channel is constant may not handle |
| `order-intent` on two shards (`OrderIntentOnTwoShards`), checked before a shard missing a block | two `Source ID`s for one venue, which splits one signer's actions across two dedupe keys and sends one account-wide cancel as two events |
| a shard naming `perp-stats` beside any other feed (`PerpStatsNotAlone`) | admission is per shard and perp-stats admits perpetuals only, so the other feed would lose every other asset class, or perp-stats would be handed them |
| a polled input of a perp-stats process without `deliver_unchanged = true` (`PerpStatsPollSkipsUnchanged`) | an unchanged body or a `304` read as liveness, so no pass is published and a subscriber who joins waits for a body that changes |
| a shard with no block for a specification another shard has one for | an instrument admitted to it has quotes that reach no wire, which is the check that makes `list_on` total. It holds across engines: an engine published on fewer feeds runs as a second process with its own `state_dir` |
| a shard name that is not one lowercase path component of at most sixty-four bytes | the name becomes a path component later, and one with a slash in it writes somewhere nobody configured |
| a block spelling the default shard's own token | two spellings of one shard, and so two era files for one channel instance |

A venue names a shard and nothing else about where an instrument goes. `ListingSink::list_on` takes the name; the `Source ID`, the `Channel ID`, the group, the ports, the sequence series and the era that shard resolves to remain the configuration's, and the mapping between the two is the operator's. `list` is the defaulted method, forwarding to `list_on` with `DEFAULT_SHARD`, so an adapter with no partition to state never sees a shard — and the direction is deliberate, because a defaulted `list_on` would let an implementor who did not update admit every instrument to the default shard, every shard collapsed onto one channel with no error, no counter and no log. An unknown name is refused rather than defaulted, and the shard is fixed at admission: a re-offer naming a different one is refused too, since no message in the family says an instrument moved and a subscriber on the old channel would see it stop updating.

A venue also states the strike of a contract that pays on one, through `ListingSink::strike`, with the handle `list_on` returned and in the same poll. `Strike::Pending` is a strike the venue has not fixed yet; `Strike::Fixed` carries a lower bound, an upper bound or both, as the venue's own values. The registry publishes the `StrikeInterval` behind each definition of the instrument, in the same datagram, and sends the pair at once when a pending strike is fixed or a fixed one corrected, without advancing `Manifest Seq`. It chooses the one exponent both bounds share. Three statements are refused and counted, and leave what is published as it was: a fixed strike restated as pending, a strike for an instrument already published without one, and a strike the wire cannot carry. The last has one exception: where it is the first statement for an instrument not yet defined, the instrument is published with a pending strike, since the venue has said the contract pays on one. An adapter that never calls `strike` publishes what it published before.

## Composing one

`dz-publisher-runtime::run` takes an `AdapterRegistry` the venue's `main` populates. `[adapter] kind` resolves against it, and a `kind` naming an unregistered adapter is a startup error listing what *is* registered — never a fallback and never a default.

One name resolves without a venue registering it: `uds`, the built-in record adapter, for an integration that is not Rust and therefore cannot implement the trait. It is a registered kind and not a fallback — it is consulted after the venue's own entries, a venue registering the same name wins, and a `kind` naming neither is still the startup error. Its transport does not exist yet, so its `Input` refuses at connect and names `[adapter.replay]`, which is the path that works.

It serves a top-of-book feed and **refuses a depth one at startup**. The record encoding carries `Level` and `Clear`, so it is depth-capable on the delta path — but it holds no book by design, the source process having already applied the microstructure, so it can answer no snapshot. Run against a `market-by-price` feed it would publish deltas with no recovery snapshot after a reset and no periodic snapshot at all, which is the mid-session-join failure `snapshot_cycle` closes reopened one `kind` along. A depth feed needs an adapter that holds the book.

## Depth: the two things a snapshot needs

| Decision | Owner | Why there |
|---|---|---|
| `Depth Bound` — complete book, or top N | the **adapter**, returned from `snapshot` | The wire's `0` is a positive claim of completeness, so there is no honest default for a layer that does not hold the book. Returned rather than passed in, so it cannot be omitted |
| The cadence — `[[feed]] snapshot_cycle` | `-runtime` | One full pass over the published set, one instrument per derived tick. A recovery snapshot answers a reset; only a periodic one lets a subscriber join mid-session |
| The rate: `[[feed]] snapshot_rate` | `-runtime` | Snapshot datagrams per second per channel, 800 when absent. A capture is held in its channel's slot and sent one tick's worth at a time, so a deep book is not one burst |
| The budget: `[egress] snapshot_budget` | `-runtime` | Periodic snapshot bytes per second for the whole process, 4,000,000 (32 Mbit/s) when absent. A tick serves as many due snapshots as it carries, across every channel |

`snapshot_cycle` is optional, and absent means recovery snapshots and nothing else. Both shipped publishers run a periodic snapshot at five seconds; a depth feed configured without one says so at startup, because the symptom otherwise is a subscriber that can never build a book and a publisher that looks healthy throughout.

A snapshot is captured once and paced. The book, `Anchor Seq`, `Last Instrument Seq` and `Snapshot ID` are fixed at the capture; the datagrams then leave at `snapshot_rate`, `ceil(rate x 10 ms)` per 10 ms tick (8 at the default) and credited for the time a tick actually took, up to two ticks' worth, while deltas keep flowing on mktdata above the anchor. A snapshot of at most that many datagrams leaves in the tick that captured it, which is every level snapshot up to about 300 levels. A channel holds one snapshot in flight, and its rotation takes no other instrument until it ends. A recovery is never paced: it waits for a snapshot in flight on its channel, then goes out whole. A snapshot in flight that has to end now is sent whole too: on a reset for any instrument on its channel, a capture that finds the slot busy, an exhausted channel, a teardown or a replay's last tick. That burst is the one exemption from the rate. What it sent is charged to the channel's pacer as a debt that later ticks repay, and the rotation captures nothing on that channel until it is repaid, as while a snapshot is in flight. So the next capture waits rather than adding a burst on top, and a reset during the debt finds nothing to finish: a channel owes at most one snapshot however many resets arrive. A recovery does not wait for the debt. Both keys are refused on a feed with no snapshot port, and a rate of 0 is refused.

The rate cannot be checked against the cycle at load, because the divisor is the books' sizes. Each depth feed with a cycle states its capacity at startup (`snapshot_rate R carries at most R x cycle snapshot datagrams per snapshot_cycle, about N orders`), and a lap the rate could not carry is counted (`Publisher::snapshot_laps_late`, `dz_publisher_snapshot_laps_late_total`), printed on the decade schedule and named in the exit report.

A tick serves every instrument the rotations have due, one shard at a time, while the process's snapshot budget allows; it used to serve one for the whole process, a hundred a second, which left a set of tens of thousands of instruments lapping in minutes. Each rotation still yields only what its own `cycle / published` schedule has made due, so no channel's set leaves at once, and a rotation's backlog after a stall is bounded to 100 ms of its schedule. The budget is bytes on the wire, charged as each periodic snapshot datagram leaves, and a channel with a group in flight commits its rate in full datagrams against it, so no more deep groups start together than the budget carries: a group that crosses a tick's share is still captured whole and sent at its channel's rate, and the next ticks repay it. A channel whose pacer has spent its tick's worth waits for the next tick. A tick that spends the budget with an instrument still due is counted (`Publisher::snapshot_schedule_overruns`, `dz_publisher_snapshot_schedule_overruns_total`), and each depth channel's last full pass is `dz_publisher_snapshot_pass_seconds`, beside its cycle and when that pass closed. The default carries about 30,000 small books on 10 s cycles three times over; a channel of 15,800 on a 10 s cycle also needs a `snapshot_rate` a few percent above its 1,580 datagrams a second, such as 1,600. The rate and the budget are credited for the time a tick actually took, up to 20 ms, so the 11 to 13 ms ticks of a loaded loop cost a channel none of its rate.

## Market-by-order

A shard carries top-of-book and at most one depth feed, market-by-price or market-by-order; the shard's depth slot is a `DepthPipeline` holding one or the other. On market-by-order:

| | What the runtime does |
|---|---|
| Order events | `OrderAdd`, `OrderCancel`, `OrderExecute`, `OrderReduce` on the shard's order feed, packed. Routed before the lowering, so an event no order feed carries spends no `Per-Instrument Seq` |
| A trade | one lowered value on top-of-book and the depth feed, whichever it is, with its liquidation in the same datagram on each |
| A definition with a strike | alone: market-by-order carries no `StrikeInterval` |
| A snapshot | `snapshot_orders` into a buffer the channel keeps, anchored at the last mktdata datagram sent; a heartbeat first when nothing has been sent in the era. Sent from the buffer at `snapshot_rate`: 10,000 orders are 371 datagrams, 47 ticks at the default |
| `desynchronised` | the reset, then the instrument is **held**: its order events are dropped and counted (`held_for_recovery`) until the recovery, captured at the reset's anchor and sent whole on the next tick. A refused capture is retried at the same anchor. Market-by-price is not held |

**The batch boundary goes on every shard's depth feed**, market-by-price as well as market-by-order, because `EventSink::batch_boundary` names no shard. Each channel keeps `Batch ID` rising within its era until `u32::MAX`: a boundary with no stated ID gets the last ID plus one, from 1, and a stated ID goes out as its low 32 bits when they rise, as the wire asks of a venue that numbers batches by block. One that does not rise goes out as the last plus one instead and is counted in `Publisher::batch_ids_replaced`. Past `u32::MAX` the last plus one wraps to 0, as truncation would, so block numbers that run on through `2^32` go out as `u32::MAX`, 0, 1 and fall once. The wire sanctions that wrap, and the design's open question 11 asks about it. The boundary sends its feed's open datagram. An adapter that states no boundary sends none, so market-by-price output is unchanged for it.

**A lost book ends the process.** `EventSink::book_lost` records an inconsistency, the next tick exits through the consistency guard, and the restart begins a new era. It ends every shard of the process.

## Order-intent

`[[feed]] spec = "order-intent"` carries intent, not book state: the five intent messages on mktdata, reference data on refdata, and no snapshot port, so every snapshot key is refused on it. It is not a depth feed, so a shard may carry it beside top-of-book and one depth feed, in its own slot with its own ports and era. Its documented deployment is a process of its own; `BRINGING-UP-A-FEED.md` says why.

| | What the runtime does |
|---|---|
| An intent naming an instrument | `0x30` to `0x33` on its shard's order-intent feed, packed. Routed before the lowering, so an intent no order-intent feed carries is counted unroutable and never refused |
| An account-wide intent | one `0x34` on the order-intent feed, lowered with its `Source ID` |
| A refusal | counted by reason on `dz_publisher_lowering_refusals_total`, and nothing sent. The entry leaves a gap in its action's indexes, which the wire reads as withheld |
| Definitions, heartbeats, the manifest | as on the other feeds: paced definitions, a heartbeat on idle mktdata only, the manifest on its cadence |
| The teardown | the final manifest with `Valid = 0`, and **no `EndOfSession`**: the feed does not carry `0x06`. A restart is a new era, `Reset Count` one past the last and each port from 0 |

**One shard per process.** The order-intent specification uses one `Source ID` per venue, part of the subscriber's dedupe key and the scope account ids are compared in. The feed's `Channel ID` is 0, so two shards would need two `Source ID`s, and a document naming the feed on two shards is refused as `OrderIntentOnTwoShards`. `compose_feeds` and `Feeds::push` refuse a composition built without a document the same way. Run one order-intent process per venue.

**The runtime does not dedupe intents.** It holds no key, window or claim table for one, compares nothing across connections or shards, and keeps nothing across a restart. The adapter claims each action once, in its decoder, by the venue's own full-precision identity.

## Perp-stats

`[[feed]] spec = "perp-stats"` carries one `PerpStats` per admitted perpetual per poll on mktdata, reference data on refdata, and no snapshot port: each poll is a full pass, and the pass is the recovery. Every snapshot key is refused on it.

**Alone on its shard, perpetuals only.** A shard that names perp-stats names no other feed, refused at load otherwise. Its shard admits `AssetClass::PerpetualFuture` only: an offer of another class is refused as `AssetClassNotCarried` before anything is recalled or minted, counted as `declined_asset_class`, and printed in the exit report. A published perpetual re-offered as another class keeps its definition. The documented deployment is a process of its own, one shard per matching engine, each with its own `Source ID` and `Channel ID`.

| | What the runtime does |
|---|---|
| A perpetual's statistics | one `0x30` on its shard's perp-stats feed, **packed** nine to a datagram, flushed on the MTU, the drain, the tick and the hold. **Nothing paces a pass**: the specification asks for it promptly per poll |
| A field the wire cannot carry exactly | sent as `0`, the wire's marker for unavailable, and counted by reason on `dz_publisher_lowering_refusals_total`. The message is sent: its fields are independent statistics. An unknown instrument refuses the whole message |
| Latency | no arrival is recorded: the message carries our fetch time, not the venue's |
| Definitions, heartbeats, the manifest | as on the other feeds; a listing between two polls sends its manifest at once, before the next pass |
| The teardown | the final manifest, then `EndOfSession` on mktdata: the feed carries `0x06`. A restart is a new era on both ports, and the next poll is a full pass |

The adapter emits the whole pass from one payload, an unavailable event for a perpetual the response omits, and the payload's `recv_ts_ns` as every event's fetch time. Its polled input sets `deliver_unchanged = true`, so an unchanged body is still a pass, and the document is refused without it. The runtime keeps no state about a pass; `dz-recorder-e2e/tests/perp_stats_feed.rs` judges that each recorded pass is whole.

## The tick under a backlog

The tick sends heartbeats, manifests, definitions and snapshots, and flushes what the live path packed. An input that stays ready, such as a file the publisher is behind on, must not hold it off. Each driver ends its turn after `TURN_BUDGET` (1 ms) or `TURN_PAYLOADS` (256 payloads), whichever comes first, and yields. The bound that gives:

| Model | The tick body starts within | And between inputs |
|---|---|---|
| Inline | `TURN_BUDGET` plus one receive and its `on_payload` call of the moment it is due, however many inputs are ready: the loop checks the tick before every driver's turn | one input's backlog delays another input's next payload by at most one turn |
| Threaded | one batch of `BATCH` (32) `on_decoded` calls: the loop reads the clock between batches, where its timer alone waited on tokio's cooperative budget and a backlog held the tick for dozens of batches | connection tasks sharing a worker thread take turns, but the queue is shared and first in, first out: one connection's backlog can put up to `QUEUE_DEPTH` events ahead of another's |

No receive and no `on_payload` call is cut short, so the bound is only as tight as the longest of them; a transport whose one receive can run long, such as a file read, yields on its own. Once every `UPSTREAM_POLL` (5 s) the adapter's upstream ask and its writes join that step.

Under the inline model, two heartbeats on a channel with nothing else to send are at most `heartbeat_interval + TICK + one tick body + TURN_BUDGET + one receive + one on_payload` apart. A backlog drains slower than it would with the tick starved by what the tick bodies that now run between its turns cost, plus a task wake per turn. A venue that starts a file tail far behind under the threaded model will see the queue wait grow for every connection while it drains.

`dz_publisher_tick_lateness_seconds` measures how late each tick body started. Its README entry in [`dz-publisher-metrics`](dz-publisher-metrics/) carries the alerting rule.

## Still planned

| Crate | Waits on |
|---|---|
| `dz-ingress-fix` and the other transports | A venue that needs one; `dz-ingress-websocket` is the shape they follow |
| `dz-ingress-uds` | The production half of the non-Rust path; the adapter and the record encoding exist, the socket reader does not |

Design: [the publisher crates](../../docs/superpowers/specs/2026-08-26-edge-publisher-crates-design.md) and [the venue adapter interface](../../docs/superpowers/specs/2026-09-02-venue-adapter-interface-design.md).
