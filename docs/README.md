# Documents

Design documents and implementation plans, kept as a record. Each was written against the code as it stood at its date and is not updated afterwards — for current behaviour, read the component's README. On wire format, [edge-feed-spec](https://github.com/malbeclabs/edge-feed-spec) wins over anything here.

How-to material does not live here, for the reason above: a guide has to stay true. [BRINGING-UP-A-FEED.md](../BRINGING-UP-A-FEED.md) is the one for standing a feed up end to end.

`superpowers/specs/` and `superpowers/plans/` are the current convention: a spec argues a design and is reviewed before code, a plan turns it into ordered tasks, and they pair by name and date. The dated files at this level predate that split.

Older documents predate [GLOSSARY.md](https://github.com/malbeclabs/edge-feed-spec/blob/main/GLOSSARY.md). Their **prose** now follows it. **Fenced code blocks do not**, and are left as written: a block in a dated document is a record of the code, the command or the metric name as it stood that day, and rewriting it would make the document describe a tree that never existed. So a fence may still say `frame` where the prose beside it says `datagram`, and a `curl` line may still grep `dz_mbp_parser_frames_total` where the metric is now `dz_mbp_parser_datagrams_total`. The same holds for a metric named in prose in a document dated before the rename.

One word does not get that exemption. `arm` is banned by the glossary "in every sense and every place: specs, docs, plans, identifiers, CLI flags, config keys, metric names, log fields, and code comments alike", so a fenced Go comment saying `re-arm` was changed to say what it does — reset a window — while the `rearm` identifier in the same block was left alone, being real Go that the plan's own code still declares.

Names we do not own, or have not renamed, are left as written wherever they appear: `Frame Length`, which is the wire spec's own field name; and `bot`, which is still the name of the three Go module directories, the demo's compose service, and the `dz_mbo_bot` / `dz_mbp_bot` metric namespaces. Prose calls them book-builders.

## Publisher crates

| | |
|---|---|
| [Shared publisher crates](superpowers/specs/2026-08-26-edge-publisher-crates-design.md) | The design behind [`rust/codec`](../rust/codec/) and [`rust/publisher`](../rust/publisher/) |
| [Codec crates: Top-of-Book path](superpowers/plans/2026-08-26-codec-crates-top-of-book.md) | Plan for the first three codec crates |
| [The venue adapter interface](superpowers/specs/2026-09-02-venue-adapter-interface-design.md) · [plan](superpowers/plans/2026-09-02-venue-adapter-interface.md) | The trait a venue repository implements to turn its own upstream source into our messages, and how the recorder re-lowers it to compare against multicast |
| [Several channel instances of one feed specification](superpowers/specs/2026-09-09-publisher-feed-routes-design.md) · [plan](superpowers/plans/2026-09-09-publisher-feed-routes.md) | One process operating many channels of one feed spec: a `shard` on `[[feed]]`, reference data per channel, and the era keyed on the channel instance |
| [An upstream write that is not a connect](superpowers/specs/2026-09-09-upstream-write-after-a-listing-change-design.md) · [plan](superpowers/plans/2026-09-09-upstream-write-after-a-listing-change.md) | Why an instrument admitted mid-session was never subscribed, and why the write has to name the connection it goes out on |
| [A polled transport](superpowers/specs/2026-09-09-polled-transport-design.md) · [plan](superpowers/plans/2026-09-09-polled-transport.md) | `[ingress] kind = "poll"`: a catalogue that is a request rather than a subscription, why the token is not `rest`, and why an unchanged response is not a payload |
| [A session transport](superpowers/specs/2026-09-09-session-transport-design.md) · [plan](superpowers/plans/2026-09-09-session-transport.md) | `[ingress] kind = "fix"`: what a session layer owns, why the logon body is the adapter's, and why the sequence resets |
| [A document states its TTL](superpowers/specs/2026-09-09-egress-ttl-and-a-boundary-correction-design.md) · [plan](superpowers/plans/2026-09-09-egress-ttl-and-a-boundary-correction.md) | Why `[egress] ttl` loses its default, why the refusal cannot be conditioned on `expected_prefix`, and what a document that omits the key used to publish |
| [Minting an Instrument ID costs one line](superpowers/specs/2026-09-28-refdata-append-only-state-design.md) · [plan](superpowers/plans/2026-09-28-refdata-append-only-state.md) | The state record as a base with appended lines, compaction on a threshold, and `forget_delisted_after`: what forgetting a delisted instrument keeps and what it costs |
| [Instrument IDs two hosts agree on without talking](superpowers/specs/2026-10-09-refdata-derived-instrument-ids-design.md) · [plan](superpowers/plans/2026-10-09-refdata-derived-instrument-ids.md) | `[refdata] id_allocation = "derived"`: a new ID is the CRC-32 of its record key above a floor, a seed is a copied record, a collision is declined rather than moved, and every path of a channel starts from the same seed or none |
| [A threaded input model for the publisher runtime](superpowers/specs/2026-10-20-threaded-input-model-design.md) | `Venue::threaded`: decode on each connection's own task, a runtime-owned dedupe in two stages, a bounded queue, and one flush per batch on the publisher loop. The inline model stays the default |
| [One Channel ID for a shard's two feeds](superpowers/specs/2026-10-20-channel-id-shared-by-a-shards-feeds-design.md) · [plan](superpowers/plans/2026-10-20-channel-id-shared-by-a-shards-feeds.md) | Top-of-Book and Market-by-Price of one shard on one `Channel ID` in one process: what the refusal protected, the three cases that stay refused, a `feed` label on the three families that would collide, and the recorder's two book views keyed on `feed` |
| [A runtime for a venue that writes files and runs several matching engines](superpowers/specs/2026-12-03-runtime-model-for-a-file-writing-venue-design.md) · [plan](superpowers/plans/2026-12-03-runtime-model-for-a-file-writing-venue.md) | A `Source ID` per shard, so one process publishes several engines, each on its own `Channel ID` 0, with `source_id` labelled per channel and the state record mapping each shard to its ID; then a file-tail transport, an adapter hook on time, a turn budget for fairness, and a replay of several connections |
| [Market-by-order across the codec, the boundary, the lowering and the runtime](superpowers/specs/2026-12-04-market-by-order-design.md) · [plan](superpowers/plans/2026-12-04-market-by-order.md) | The publisher half of market-by-order: a `dz-edge-mbo` codec with the depth feeds' shared payloads in core, order events and a `Liquidation` on `Event::Trade` at the boundary, a channel-wide batch boundary sent on both depth feeds, an order lowering with its own `Per-Instrument Seq`, one depth feed per shard, a hold after a reset, and snapshots paced per channel |
| [Order-intent and perp-stats across the codec, the boundary, the lowering and the runtime](superpowers/specs/2026-12-04-order-intent-and-perp-stats-design.md) · [plan](superpowers/plans/2026-12-04-order-intent-and-perp-stats.md) | The two feeds that are not books: a codec crate for each, with the builder refusing another feed's payload under the shared `0x30`; borrowed events that keep `Event` at its size; order intents refused by reason and perp-stats fields published unavailable; order-intent on one shard, so an account-wide intent is sent once; dedupe left to the adapter, before signer recovery; an owned intent across the threaded queue; and perp-stats alone on its shard, perpetuals only, one full pass per poll |

## Feeds

| Feed | Design | Plan |
|---|---|---|
| Market-by-Order | [demo stack](2026-04-23-marketbyorder-design.md), [rename from depth-of-book](superpowers/specs/2026-06-05-marketbyorder-rename-design.md), [snapshot resilience](superpowers/specs/2026-06-06-marketbyorder-bot-snapshot-resilience-design.md), [shard dispatcher](2026-05-19-marketbyorder-bot-shard-dispatcher-design.md) | [demo stack](2026-04-23-marketbyorder-plan.md), [rename](superpowers/plans/2026-06-05-marketbyorder-rename.md), [snapshot resilience](superpowers/plans/2026-06-06-marketbyorder-bot-snapshot-resilience.md), [shard dispatcher](2026-05-19-marketbyorder-bot-shard-dispatcher-plan.md) |
| Market-by-Price | [parser, book-builder, demo stack](superpowers/specs/2026-08-02-marketbyprice-design.md), [persistence](superpowers/specs/2026-08-07-marketbyprice-bot-persistence-design.md) | [parser](superpowers/plans/2026-08-02-marketbyprice-parser.md), [book engine](superpowers/plans/2026-08-02-marketbyprice-bot-engine.md), [persistence](superpowers/plans/2026-08-07-marketbyprice-bot-persistence.md) |

## Recorder

| | |
|---|---|
| [A generic recorder](superpowers/specs/2026-08-28-edge-recorder-crates-design.md) · [record path plan](superpowers/plans/2026-08-30-edge-recorder-record-path.md) · [the rule set reads the segment](superpowers/plans/2026-09-24-conformance-reads-the-segment.md) | The design behind [`rust/recorder`](../rust/recorder/): what an archive has to hold for a gap in it to be attributable. The later plan is the seam where that guarantee is thinnest: a classic `pcap` has nowhere to carry `epb_dropcount`, so anything that converts an archive before judging it hands the rule set the recorder's own losses with the publisher's name on them |
| [Sequence loss and conformance rows](superpowers/specs/2026-08-31-sequence-loss-and-conformance-rows-design.md) · [plan](superpowers/plans/2026-09-03-recorder-clickhouse-rows.md) | Which sequence values nobody delivered, whose they are, and the rows an archive derives into |
| [Inline mode](superpowers/specs/2026-09-08-recorder-inline-mode-design.md) · [plan](superpowers/plans/2026-09-08-recorder-inline-mode.md) | One process from capture to rows, keeping no datagrams; why it is what a command line naming no mode is read as, and what that default costs |

## Cross-cutting

| | |
|---|---|
| [Dual-version refdata](superpowers/specs/2026-08-08-refdata-v3-dual-version-design.md) · [plan](superpowers/plans/2026-08-08-refdata-v3-dual-version.md) | Decoding `InstrumentDefinition` at schema versions 1 and 3, and watching a cutover |
| [Per-publisher sequence tracking](superpowers/specs/2026-08-10-per-channel-seq-tracking-design.md) · [plan](superpowers/plans/2026-08-10-per-publisher-seq-tracking.md) | Why gap detection keys on `(source IP address, Channel ID, destination port)` |
| [Channel-instance keying](2026-09-22-channel-instance-keying-design.md) · [plan](2026-09-22-channel-instance-keying-plan.md) | Carrying that same key across the parser-to-book-builder boundary: the identity the record gains, what each keyed structure in both book-builders becomes, and the order in which a schema, a parser and a book-builder may roll |
| [Cross-feed latency normalization](superpowers/specs/2026-06-06-cross-feed-latency-normalization-design.md) · [plan](superpowers/plans/2026-06-06-cross-feed-latency-normalization.md) | Comparing latency across feeds that timestamp differently |
| [A key a venue side can compute](superpowers/specs/2026-09-09-book-key-and-the-composition-seam-design.md) · [plan](superpowers/plans/2026-09-09-book-key-and-the-composition-seam.md) | `book_key` over a book alone, a venue's own message identity at the boundary, and the venue composition seam moved out of the publisher's crate |
| [The venue half of a feed race](superpowers/specs/2026-09-09-recorder-venue-observation-design.md) · [plan](superpowers/plans/2026-09-09-recorder-venue-observation.md) · [object format](../rust/recorder/dz-recorder-upstream/UPSTREAM-OBJECT-FORMAT.md) · [shipper contract](../rust/recorder/dz-recorder-archive/SHIPPER-CONTRACT.md) | Recording a venue's own upstream and pairing it against a channel's datagrams — why the join is a view on the symbol and not a row in `book_top`. The format document is the living one: the design and the plan are records of their date, and the layout is what the code holds itself to |

## Shred receivers

| | |
|---|---|
| [Rust kernel-socket receiver](2026-03-26-rust-kernel-receiver-design.md) · [plan](2026-03-26-rust-kernel-receiver-plan.md) | |
| [Rust XDP receiver](2026-03-26-rust-xdp-receiver-design.md) · [plan](2026-03-26-rust-xdp-receiver-plan.md) | |
| [Go receivers](2026-03-27-go-receivers-plan.md) | Kernel-socket and XDP |
| [XDP GRE decapsulator](2026-03-28-xdp-gre-decap-design.md) | The [gre-decap](../gre-decap/) program |

## Other

| | |
|---|---|
| [Receiving the Hyperliquid feed](hyperliquid.md) | Consuming one venue's feed over DoubleZero Edge |
