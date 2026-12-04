# Ingress crates

The transport half of the venue boundary: the half that waits.

| Crate | |
|---|---|
| [`dz-ingress-core`](dz-ingress-core/) | The `Input` trait, the driver that runs an `Adapter` against it, reconnection and backoff |
| [`dz-ingress-websocket`](dz-ingress-websocket/) | A WebSocket `Input` |
| [`dz-ingress-fix`](dz-ingress-fix/) | A session `Input`: tag-value framing, the session lifecycle, and the logon the adapter composes |
| [`dz-ingress-poll`](dz-ingress-poll/) | A polled request/response `Input`, for a catalogue that is a request rather than a subscription |
| [`dz-ingress-filetail`](dz-ingress-filetail/) | A file-tail `Input`: one line of a rotated file series per payload |

## Why this is not in `adapter/`

Two things vary independently, and only one of them is asynchronous.

An `Adapter` maps bytes onto normalized events. It is synchronous, does no I/O, and is a pure function of its payload and its own state — see [`adapter/`](../adapter/) for what that buys. An `Input` owns a connection, a subscription, a reconnect, a backoff and a rate limit, and every one of those waits.

Putting both in one crate would hand every adapter a websocket client's dependency tree whether it used one or not. And the two upstreams that motivated this boundary have nothing in common — one connects out to a websocket and a FIX session, the other tails a local directory — so a single trait assuming a connection would fit one and not the other.

## A feed can have several sources

A venue often carries the same book twice by different paths, and they are not
the same source. `[[source]]` in the publisher's document states one block per
upstream — its name, its transport, and whether it is the one that publishes —
and the runtime builds **one driver per source**, which is the shape this crate
was written for: the connection, the backoff and the rate limit are per upstream,
so a second source being rate limited must not pace the first.

The transport is named once, either at `[ingress] kind` or once per source, and
naming it in both places is refused. `[ingress]`'s remaining keys are the policy,
which every source shares.

What the runtime does **not** do is merge them. Every source reaches one adapter
and each payload carries its `ConnectionId`, so reconciling two views of one book
is the venue's — the same rule as the book state machine, and what one shipped
publisher already does with two validator sources.

## The driver is where the two halves meet

It connects, lets the adapter write its subscriptions, sends them, hands every payload to `on_payload`, and reports every disconnect. `on_connected` runs on **every** successful connect, reconnects included, which is what makes a subscription that was silently lost come back.

That driver is also what makes the adapter's synchronous purity possible: the adapter writes into a queue and the driver drains it afterwards.

## A connection that is a directory

For `dz-ingress-filetail`, a connection is one file series: the files one
writer rotates through, matched by one path pattern such as
`/data/book-a/hourly/{yyyy}{mm}{dd}/{H}`. Rotation happens inside the
connection, with the old file read through a grace for the lines a writer
finishes late. Any gap in what it delivers, such as a jump past a backlog, a
truncated file or a line too long to deliver, ends the connection, because
`on_disconnected` is the only way to tell an adapter its state may be stale.

Reads run on whichever task polls the driver, as plain `pread` calls of at most
256 KiB: the writer's newest data is in the page cache, so a read is a short
memory copy. The transport yields after 1 MiB or 1,024 lines, so a backlog
cannot hold the task that also runs every other connection and the tick. No
thread: the ingress crates start none, a helper thread would add a message
queue and a second buffer hand-off, and what it would buy is only on a cold or
remote filesystem this transport does not support. inotify wakes it on Linux; a
10 ms wait does elsewhere.

## Two HTTP clients in this workspace, and why they stay two

`dz-ingress-poll` is the family's first HTTP client and the workspace's second.
The other is `ureq`, in the column-store writer, and it is blocking — which is
right there: a separate process doing batched writes, one at a time, with
nothing else to get on with. `Input` is async, so calling that one from inside a
transport would block the runtime every driver in a publisher shares.

The cost is named rather than hidden: they belong to different processes,
different failure models and different tiers, and neither should migrate toward
the other because they look alike in a manifest. A change that makes the writer
async to share this client, or this client blocking to share that one, has to
answer for the runtime it blocks or the process it starts.

Design: [the venue adapter interface](../../docs/superpowers/specs/2026-09-02-venue-adapter-interface-design.md) for the split, [the publisher crates design](../../docs/superpowers/specs/2026-08-26-edge-publisher-crates-design.md) for `[ingress] kind`.
