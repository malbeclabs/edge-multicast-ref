# dz-publisher-metrics

The normative Prometheus set every DoubleZero Edge publisher emits, so one dashboard and one alert set work across the fleet.

```rust
use dz_publisher_metrics::{ChannelLabels, PortRole, PublisherMetrics, PublisherMetricsConfig, serve};

let metrics = Arc::new(PublisherMetrics::new(&PublisherMetricsConfig {
    venue: "example",
    source_ids: &[7],
    port_roles: &[PortRole::Mktdata, PortRole::Refdata],
    connections: &["primary", "backup"],
    channels: &[
        ChannelLabels { source_id: 7, feed: "top-of-book", channel_id: 0 },
        ChannelLabels { source_id: 7, feed: "market-by-price", channel_id: 0 },
    ],
    ingress_message_types: &["trade", "book_delta"],
}));

let _server = serve(Arc::clone(&metrics), "127.0.0.1:9100".parse()?)?;

metrics.ingress().message("trade", "primary");
metrics.egress().datagram(PortRole::Mktdata);
```

Hold the value `serve` returns — it is a drop guard, and the endpoint stops when it is dropped. Bind it to a non-public interface: the exposition describes a live trading data path, its instrument set and its timing.

## Config

Every field names a set whose series are created at 0 up front, so an `== 0` alert can fire on a publisher that never started. Pre-creation is gated on what can actually happen: no `quote` on the refdata port, no heartbeat on a role the spec forbids one on, no manifest gauge without a refdata port.

`ingress_message_types` is the one open vocabulary; anything undeclared is counted under `other`, which is what bounds it.

`channels` is the set that can get long, and it should be sized rather than discovered. It holds one `ChannelLabels` per `[[feed]]` block: the block's `Source ID`, its feed (the codec's `Feed::NAME`: `top-of-book`, `market-by-price`, `market-by-order`, `order-intent` or `perp-stats`) and its `Channel ID`. An `order-intent` or `perp-stats` entry has no snapshot port, so a process carrying only that feed passes two port roles and pre-creates none of its series on snapshot. A shard's two feeds may share a `Channel ID`, and so may two shards publishing two matching engines; each is still a channel instance of its own, so the entry and not the ID is the unit. The sequence gauge pre-creates a series per entry and port role, the heartbeat and last-published gauges once per entry, and the manifest and instrument-count gauges once per distinct `(Source ID, Channel ID)`, because the published set behind one is one shard's whichever feed carries it — all before a single datagram is sent. Nothing else grows with them: the port-role and message-type families carry no `channel_id`, and a label value costs nothing, since the decimal string for every `Channel ID` is interned at first use and every configured `Source ID` at construction, rather than formatted per call.

`source_ids` is every distinct `Source ID` the process stamps. With one, `source_id` is a constant label on every series and the exposition is what it was before a process could hold several. With more than one, `source_id` labels the nine per-channel families per series (the sequence, heartbeat and last-published gauges, the manifest sequence, manifest validity and instrument-count gauges, and the snapshot pass, cycle and last-pass gauges) and no other family carries it. A per-connection, per-port-role or per-process count is the sum of every engine's traffic over one upstream stream and one set of sockets, and no single `Source ID` describes it. A per-channel panel selecting `{source_id="7"}` shows engine 7's channels either way. A process panel selecting `{source_id="7"}` matches nothing for a process with several; select by `venue` and the scrape target.

**A new `dz_publisher_*` family follows the same rule.** One that is per channel declares `source_id` as a variable label and is set with its channel's `Source ID`. Every other family takes the process's constant labels, which carry `source_id` only when the process stamps one. A `dz_ingress_*` family registered through `venue_registry` takes that registry's constant labels, which are the process's.

## Constraints

- No method accepts an `instrument_id`.
- Every `reason`, `kind` and `outcome` is an enum, not a string.
- `venue` is a constant label on every series. `source_id` is one too in a process that stamps one `Source ID`; in a process with several it labels the nine per-channel families per series and nothing else.
- [`venue_registry`](src/venue_registry.rs) takes venue-specific series but refuses the `dz_publisher_` prefix and the two label names `venue` and `source_id`, whether or not the process applies `source_id` as a constant; `render` re-checks what collectors gather, since a duplicate label or unencodable family would make Prometheus reject the whole scrape.

## Metrics

Thirty-six names across `ingress_*`, `book_*`, `refdata_*`, `egress_*`, latency histograms and process metrics; the source is the authority. Declared normative in the Feed Publisher Playbook, Phase 6.5.

Eighteen further families, two label values, one label and one form of `source_id` are **proposals the playbook does not yet carry**. Each exists because work in this workspace produced a number with nowhere to go and refused to invent a series for it. They say so in their own `HELP` text and are listed separately from the normative set in `tests/normative_names.rs`:

| Proposal | Counts what no existing family could |
| --- | --- |
| `dz_publisher_lowering_refusals_total{reason}` | An event refused between the payload and the datagram. Parse errors are about reading upstream; egress errors are about a datagram and a socket. |
| `dz_publisher_ingress_connect_failures_total{reason}` | A connect that never produced a connection. All four reconnect reasons describe a session that existed and then stopped. |
| `dz_publisher_ingress_adapter_errors_total{reason}` | An adapter method that failed when the driver called it. Neither a parse error nor a reconnect. |
| `dz_publisher_channel_last_published_timestamp_seconds{feed, channel_id}` | One channel's own silence. `dz_publisher_idle_guard_last_update_timestamp_seconds` is process-wide, so a busy feed holds it at *now* while a sibling is dead; the heartbeat gauge is per channel and paced by this publisher, so it is exactly what stays fresh on a dead one. |
| `feed` on `dz_publisher_egress_sequence_current`, `dz_publisher_egress_heartbeat_last_sent_timestamp_seconds` and `dz_publisher_channel_last_published_timestamp_seconds` | Which of a shard's two feeds a series is, when both share a `Channel ID`. Without it the two channel instances write one series. A publisher whose feeds have distinct IDs gains no series from it. |
| `dz_publisher_ingress_queue_depth`, `dz_publisher_ingress_batch_size` and `dz_publisher_ingress_queue_wait_seconds` | The queue between the connections and the publisher loop under the threaded model: how full it is, how many events each drain took, and how long an event waited in it. A connection's disconnect marker counts in the depth and the batch size, since it takes a slot, and not in the wait, since it comes from no payload. `recv_to_send` includes the queue and cannot say how much of it the queue is. A publisher that maps every payload inline has no queue and leaves all three at 0 or empty. |
| `dz_publisher_egress_messages_per_datagram{port_role}` | How full each datagram that left the host was. Messages over datagrams gives only the mean, and only a distribution separates a feed that fills its datagrams from one that sends most of them nearly empty. The bounds mark single-type capacity. Each message type's capacity and one below it are bounds of their own, derived from the codec's sizes: 19 and 20 for quotes, 22 and 23 for trades and order adds, 20 and 21 for order executes, 36 and 37 for order cancels, 26 and 27 for snapshot orders, and for order-intent 8 and 9 for order news, 7 and 8 for modifies, 11 and 12 for cancels by client ID, and 12 and 13 for cancels by order ID and schedule cancels. Perp-stats adds none: a `PerpStats` is an order new's size, 9 to a datagram, so 8 and 9 bound it too. The count between a capacity's two bounds is the datagrams of exactly that many messages. The series is labelled by `port_role` only, so it mixes every message type and every feed on the role. With top-of-book and market-by-order from one book, a datagram of 23 order messages counts at the trades' bound, and an order datagram mixes adds, cancels and executes. So a datagram at a capacity is a full one of that type only if every message in it is that type. A snapshot paced over ticks leaves every datagram but its last as full as one sent whole, so pacing moves nothing out of those buckets. |
| `dz_publisher_ingress_late_identities_total` | A point event dropped because its identity, such as a trade ID, fell below its instrument's dedupe window. Above zero, one connection lags another by more than the window on a busy instrument. |
| `dz_publisher_ingress_claims_lost_to_newer_generation_total` | A claim a decoder lost to a key from a newer counter generation. A few around an upstream counter restart are expected; a steady rate is a decoder stuck a generation behind. |
| `dz_publisher_ingress_record_waits_total{connection}` | A connection that stopped receiving because its venue records in flight reached their bound. A record names a slot of the venue's own storage, so the bound keeps that storage a fixed size. Pre-created at 0 for every declared connection. A steady rate is a loop that cannot keep up with that connection. |
| `dz_publisher_tick_lateness_seconds` | How late the tick body started: from the moment it was due to the moment it ran, once per tick. The tick sends heartbeats, manifests, definitions and snapshots, and an input that stays ready can delay all four together. No existing series measures the loop itself. |
| `dz_publisher_snapshot_schedule_overruns_total` | Ticks that spent the process's periodic snapshot budget (`[egress] snapshot_budget`) with a snapshot still due on a channel that could have sent it: the configured cycles, over the books they carry, want more bytes than the budget. It was a count the runtime printed and named in its exit report, with no series to alert on. |
| `dz_publisher_snapshot_laps_late_total` | Periodic snapshot laps a channel's own `[[feed]] snapshot_rate` held back. The same: a count and a journal line until now. Process-wide, because which channel is what the pass gauge says. |
| `dz_publisher_snapshot_laps_held_total` | Periodic snapshot laps the process's snapshot budget held back past their cycle for the deep groups other channels had in flight. A lap, not a tick, so it has its own series rather than adding laps to the per-tick overrun count. A lap is counted here or in `dz_publisher_snapshot_laps_late_total`, never in both. |
| `dz_publisher_snapshot_pass_seconds{feed, channel_id}` | How long each depth channel's last full snapshot pass took, which the market-by-price specification bounds by the configured cycle. The snapshot port's datagram counts say snapshots leave, not whether the set is covered in time. Pre-created at 0 per depth channel, meaning no pass has completed. |
| `dz_publisher_snapshot_cycle_seconds{feed, channel_id}` | Each depth channel's configured snapshot cycle, so one alert rule compares every channel's pass with its own cycle rather than having the cycle written into the rule per channel. 0 on a depth channel with no cycle. |
| `dz_publisher_snapshot_last_pass_timestamp_seconds{feed, channel_id}` | When each depth channel's last snapshot pass closed, and when its rotation was composed until one has. The pass gauge only moves when a pass closes, so a rotation that stops keeps its last value; this one's age grows instead. 0 on a depth channel with no cycle. |
| `dz_publisher_egress_send_buffer_bytes{port_role, feed, shard}` | Each feed socket's send buffer, per `[[feed]]` block, as `SO_SNDBUF` read back at open. The sockets are non-blocking, so this is the burst a socket absorbs before a loss, and Linux caps a request at `net.core.wmem_max` without an error. On Linux it reads twice the grant, so below twice `[[feed]] send_buffer_bytes` means the host capped it. |
| `feed` on `dz_publisher_egress_errors_total` | Which feed's socket lost a datagram. A full buffer on order-intent loses intents for good, and one on a depth feed is a gap until the next snapshot; without the label both read as one count. Feeds of one specification on several shards share a series. This changes the family's label set, so a dashboard or rule that matches its labels exactly must add `feed`. |
| `not_carried_by_feed`, `malformed_message` on `dz_publisher_egress_errors_total` | The two codec refusals that had no reason. Values rather than families, because both are per-message send failures on the same `port_role` as the other five. |
| `source_id` per series on the nine per-channel families, and on no other, in a process with several `Source ID`s | Which matching engine a channel's series is, when one process publishes several and two of them share a `Channel ID`. The playbook states `source_id` constant on every series; a constant cannot name two engines, and the process-wide families sum both. A one-ID process renders as before. |

Only the upstream's own activity sets the last-published gauge: a quote, a trade, a level update, a book clear or an instrument reset. Heartbeats, definitions, manifests and snapshots do not — all four are paced here, so all four go on being sent by a channel whose upstream has died.

`message_type` on `dz_publisher_egress_messages_total` and `dz_publisher_encode_duration_seconds` is the wire specifications' own vocabulary, a closed set: `heartbeat`, `end_of_session`, `quote`, `trade`, `liquidation`, `instrument_definition`, `manifest_summary`, `strike_interval`, `level_update`, `book_clear`, `instrument_reset`, `snapshot_begin`, `snapshot_level`, `snapshot_end`, for market-by-order `order_add`, `order_cancel`, `order_execute`, `order_reduce`, `batch_boundary` and `snapshot_order`, and for order-intent `order_new`, `order_cancel_by_order_id`, `order_cancel_by_client_id`, `order_modify` and `schedule_cancel`, and for perp-stats `perp_stats`. Each is pre-created on the port roles its specification permits it on, and on no other: `snapshot_order` on snapshot, the four order deltas, `batch_boundary`, the five intents and `perp_stats` on mktdata. `perp_stats` is `0x30`, the Type ID `order_new` has on another feed, and it has a token of its own for the same reason. Order-intent's `0x31` is `order_cancel_by_order_id` and not `order_cancel`, which is market-by-order's `0x11`: neither family carries `feed`, and a process may carry both feeds, so one token would sum a 32-byte book delta with an 88-byte cancel request. `snapshot_begin`, `snapshot_end` and `instrument_reset` are one value for both depth feeds, although market-by-order's `SnapshotBegin` is 4 bytes shorter; the message type is the family's name, and the `feed` label on the per-channel series tells the two feeds apart.

`event_kind` on `dz_publisher_recv_to_send_latency_seconds` keeps its two values. An order add, cancel, execute or reduce is a `book_update`, and a trade, with or without a liquidation, is a `trade`; an execute is not a `trade`, because the trade it belongs to arrives as its own trade event. A batch boundary records no arrival: it carries no venue event. An order intent is a `book_update` by name, although it changes no book: a new value would change the normative label set, so in an intent process `book_update` means intents. A perp-stats message records no arrival at all: it carries only the publisher's fetch time, and `venue_to_recv` needs the venue's, while filed under `book_update` a once-a-second pass would move a histogram an operator reads for book latency. The channel's last-published gauge still shows a dead feed. New values such as `order_add` were left out, because they would change a normative family's label set for a split that `dz_publisher_egress_messages_total{message_type}` already gives. `dz_publisher_lowering_refusals_total` carries no `event_kind`: it is labelled by `reason` only, and the reason is what an operator acts on.

`dz_publisher_book_recovery_total{outcome}` is written by the runtime's recovery step, on both depth feeds: `success` once a recovery snapshot's end has been sent, `failed` when its capture or its send was refused. Before market-by-order it was pre-created and never moved. A market-by-order recovery that fails is retried on the next tick at the same anchor, so one stuck instrument moves `failed` once per tick; the exit report names how many order events its hold dropped. A recovery is never paced. One that finds a periodic snapshot still in flight on its channel waits for that snapshot's end, and moves neither outcome until it is captured. It does not wait for the debt a reset's finished snapshot leaves on the channel's pacer.

A channel whose instruments are dormant is silent and healthy, so the rule for *this feed has died while its siblings have not* is a comparison between channels rather than a threshold on one:

```promql
  max without(channel_id, feed) (dz_publisher_channel_last_published_timestamp_seconds > 0)
- ignoring(channel_id, feed) group_right()
  (dz_publisher_channel_last_published_timestamp_seconds > 0)
> 900
```

It reads *this channel is fifteen minutes staler than the freshest channel of the same publisher*, whichever feed either one is. In a process with several `Source ID`s, `source_id` stays in both sides' keys, so it compares a channel with the freshest channel **of the same engine**. That is the right comparison: engines open, halt and reset on their own schedules, and comparing across them would page for an engine that halted legitimately while another traded. An engine with one channel is compared with itself and never fires, and once it has published, nothing else here covers it either: the never-published rule below matches only a 0, and `dz_publisher_egress_messages_total` carries no `source_id`, so another engine's traffic keeps that rate healthy. Give such an engine an age rule of its own, with a threshold set from its trading calendar:

```promql
time() - (dz_publisher_channel_last_published_timestamp_seconds{source_id="32769"} > 0) > 3600
```

`feed` is dropped on both sides along with `channel_id`: a publisher with one channel per feed, such as a single shard's Top-of-Book and Market-by-Price, has no second channel of either feed, so a per-feed comparison would measure each channel against itself and never fire. Across feeds, a dead Market-by-Price channel beside a live Top-of-Book one is stale relative to it.

**The fifteen minutes is the operator's number and the rule is a heuristic.** What separates a dead channel from a dormant one is whether its instruments would have traded, and no series a publisher emits knows that: a genuinely quiet instrument set on a busy venue meets this rule too, and the only thing the comparison buys is that it is not defeated by the venue being closed — when every channel goes quiet together, none of them is stale relative to the others. Set the threshold from the venue's calendar, at longer than the quietest channel's longest legitimate gap between prints, and read a firing as *go and look* rather than as proof.

**It is blind in the other direction too, and for a reason specific to this pair of feeds.** A trade is the one message both specifications carry: it is lowered once and handed to both send paths, so where a Top-of-Book channel and a Market-by-Price channel cover the same instruments, one trade refreshes both gauges. A venue whose level stream dies while its trades go on printing therefore keeps the two channels equally fresh and never makes this rule fire. Only the per-message-type egress rate separates them — `dz_publisher_egress_messages_total` carries it — so on a publisher with a depth feed, alert on that alongside this.

Two details of the expression are load-bearing. `ignoring(channel_id, feed)` rather than `on(venue, source_id)` on both joins, because two redundant paths of one channel carry the same `venue` and `source_id`: what tells them apart is the scrape's own target labels, and ignoring one label keeps them. And `> 0` on both sides, because the pre-created 0 is the whole Unix epoch away from a real timestamp — a rule that included it would page for every channel that had not yet published, at any uptime, which is why no `dz_publisher_uptime_seconds` guard appears here.

A channel that has published nothing at all is the other half of the condition and is its own rule, because only an operator knows how long their venue's calendar makes that normal:

```promql
  dz_publisher_channel_last_published_timestamp_seconds == 0
and ignoring(channel_id, feed, source_id) dz_publisher_uptime_seconds > 3600
```

`ignoring(channel_id, feed, source_id)` and not `ignoring(channel_id)` alone: `dz_publisher_uptime_seconds` is the process's and carries no `feed`, and in a process with several `Source ID`s no `source_id` either, so a join that kept either in its key would match nothing. On a one-ID publisher both sides carry the same `source_id`, so ignoring it changes nothing there.

`dz_publisher_egress_sequence_current` carries `feed` for the same reason it carries `port_role`: each value is one channel instance's own series. `sum by (channel_id)` over it adds a shard's two feeds' sequence numbers together, which is a number no datagram carries.

`dz_publisher_uptime_seconds` is maintained here and refreshed on every scrape, so the `and on() dz_publisher_uptime_seconds > 60` guard several `HELP` strings recommend cannot be forgotten.

That guard is also the whole of this rule's coverage, and it buys the silence at startup at a price worth saying out loud: uptime resets with the process, so a channel that has published nothing is invisible for the first hour of every process life, and on a publisher restarting more often than hourly it is invisible always. Pick the hour against how often this publisher actually restarts as well as against the venue's calendar, and treat a restart loop as hiding this rule rather than as a separate incident.

`dz_publisher_tick_lateness_seconds` is how late each tick body started. Under the inline model a driver ends its turn after a millisecond, so a healthy loop keeps nearly every observation at or below `le="0.002"`, and above `le="0.010"` a whole tick was lost. The suggested rule:

```promql
histogram_quantile(0.99, rate(dz_publisher_tick_lateness_seconds_bucket[5m])) > 0.005
```

It reads *more than one tick in a hundred started over five milliseconds late*. A firing is an input holding the loop, and heartbeats, manifests and snapshots are late by that much.

**It measures when a body starts, not how long one runs.** Both input models schedule the next tick one `TICK` after the last body ends, so a body that takes 100 ms stretches the period to 110 ms and records no lateness at all. A slow tick body, such as one capturing a deep book or sending a recovery whole, does not show here and needs its own measure. A periodic snapshot is paced at `[[feed]] snapshot_rate`, so its datagrams are spread over ticks; a lap the rate cannot carry is `dz_publisher_snapshot_laps_late_total`. Under the threaded model the bound is one batch of `on_decoded` calls rather than a millisecond, so set the threshold from what that batch costs.

Use `LATENCY_BUCKETS` and `REFDATA_LOAD_DURATION_BUCKETS` rather than local buckets, or two venues' percentiles will not compare.

`dz_publisher_snapshot_pass_seconds` is how long each depth channel's last snapshot pass took, which a subscriber that lost sync on it waits for its book. A pass lands within a 10 ms tick of the channel's `[[feed]] snapshot_cycle` when the budget and the channel's rate carry it, and `dz_publisher_snapshot_cycle_seconds` carries that cycle, so one rule covers every channel:

```promql
dz_publisher_snapshot_pass_seconds > 1.1 * dz_publisher_snapshot_cycle_seconds
  and dz_publisher_snapshot_cycle_seconds > 0
```

The pass gauge only moves when a pass closes, so a rotation that has stopped, with a slot that never frees or a snapshot step that no longer runs, keeps its last value and the rule above never fires. `dz_publisher_snapshot_last_pass_timestamp_seconds` is when the last pass closed, and a healthy rotation closes one every cycle, so its age is the second rule:

```promql
timestamp(dz_publisher_snapshot_last_pass_timestamp_seconds)
  - dz_publisher_snapshot_last_pass_timestamp_seconds
  > 1.1 * dz_publisher_snapshot_cycle_seconds
  and dz_publisher_snapshot_cycle_seconds > 0
```

`timestamp()` is the time the sample was scraped, so the age is the publisher's own and no scrape interval is added to it, as `time() - ...` would. Until the first pass closes the gauge holds when the rotation was composed, so a rotation that never completes one is caught as well; a channel that publishes nothing for longer than its cycle reads as stopped, which it is. `rate(dz_publisher_snapshot_schedule_overruns_total[5m]) > 0` says why the whole process is behind: its `[egress] snapshot_budget`. `rate(dz_publisher_snapshot_laps_late_total[5m]) > 0` says a channel's own `[[feed]] snapshot_rate` is.
