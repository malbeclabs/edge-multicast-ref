# Receiving the Hyperliquid Feed over DoubleZero Edge

This guide walks you from nothing to a live Hyperliquid market-data feed delivered
over [DoubleZero](https://doublezero.xyz) Edge.

The Hyperliquid feed is published as UDP multicast over DoubleZero, one group per
product and feed: Top-of-Book & Trades (`edge-hyper-*-tob`) and Market-by-Order
(`edge-hyper-*-mbo`) for native perpetuals, the xyz, io and para DEX perpetuals, and
spot. The order-intent feed has its own group, **`tiredsolid-intent`**. This guide
targets mainnet-beta. See [Channel details](#channel-details-mainnet-beta) below for
the exact multicast addresses, ports, source IDs, and channel ID.

There are two steps that are yours and one that we do for you:

1. Connect your host to DoubleZero (you).
2. Get an access pass for each receiving IP (we grant it during beta).
3. Subscribe to the groups you want and read the feed (you).

## Before you start

- A **Linux host** with a stable **public IP** for each address you want to receive on.
- **GRE (IP protocol 47)** allowed inbound at your firewall or cloud security group.
  DoubleZero delivers data as GRE-encapsulated multicast. On AWS, also **disable the
  source/destination check** on the instance's ENI.
- A **DoubleZero identity keypair**. You create this during onboarding (see the connect
  guide linked below). Its public key is what we attach your access pass to.

## Step 1: Connect your host to DoubleZero

Follow the standard connect guide to install the `doublezero` client and onboard your
host:

➡️ **[How to connect to DoubleZero](https://docs.malbeclabs.com/setup/)**

Once the client is running, the tunnel appears as `doublezero1`:

```bash
ip a s doublezero1
```

The feed will arrive on this interface as plain UDP multicast once your access pass is in
place (Step 3) and you subscribe (Step 4). You then decode it yourself (Step 5).

We also ship
[`doublezero-edge-connect`](https://github.com/malbeclabs/doublezero-edge-connect), a
container that bundles the client, decodes the feed, and re-serves it as normalized JSON
over a WebSocket.

## Step 2: Find the feed

List the multicast groups available on your network:

```bash
doublezero multicast group list
```

The Hyperliquid groups have codes that start with **`edge-hyper-`**. Note the codes
you want; you will use them in Steps 3 and 4.

The [feed registry](https://get.doublezero.xyz/feeds/doublezero-edge-feeds-latest.json)
lists every group with its address and ports. It is the source of truth if this page
and the registry differ.

### Channel details (mainnet-beta)

| Product | Top-of-Book group | TOB mktdata / refdata | Market-by-Order group | MBO mktdata / refdata / snapshot | Source ID |
|---------|-------------------|-----------------------|-----------------------|----------------------------------|-----------|
| Native perpetuals | `edge-hyper-hl-tob` → `233.84.178.27` | `20000` / `20001` | `edge-hyper-hl-mbo` → `233.84.178.28` | `20010` / `20011` / `20012` | `1` |
| xyz DEX perpetuals (`xyz:`) | `edge-hyper-xyz-tob` → `233.84.178.29` | `20100` / `20101` | `edge-hyper-xyz-mbo` → `233.84.178.30` | `20110` / `20111` / `20112` | `7` |
| io DEX perpetuals | `edge-hyper-io-tob` → `233.84.178.38` | `20200` / `20201` | `edge-hyper-io-mbo` → `233.84.178.39` | `20210` / `20211` / `20212` | `11` |
| para DEX perpetuals | `edge-hyper-para-tob` → `233.84.178.40` | `20300` / `20301` | `edge-hyper-para-mbo` → `233.84.178.41` | `20310` / `20311` / `20312` | `12` |
| Spot | `edge-hyper-spot-tob` → `233.84.178.42` | `20400` / `20401` | `edge-hyper-spot-mbo` → `233.84.178.43` | `20410` / `20411` / `20412` | `13` |

Market-by-Order datagrams carry `channel_id=1`. A Market-by-Order group carries the
product's trades too, as copies of the ones on its Top-of-Book group.

A group can have more than one publisher, all on the same ports. They carry the same
data and race each other: the first copy of each update to reach you is the fastest. Tell them
apart by the datagram's source IP. On Market-by-Order, keep one book per source IP and
never apply one publisher's deltas to another publisher's book: each has its own
sequence numbers and book state.

The feeds send Schema Version `1` today. A move to Schema Version `3` is announced to
subscribers with a date, ahead of time.

Top-of-Book & Trades follows the
[top-of-book spec](https://github.com/malbeclabs/edge-feed-spec/blob/main/top-of-book/spec.md).
Market-by-Order follows the
[market-by-order spec](https://github.com/malbeclabs/edge-feed-spec/blob/main/market-by-order/spec.md).

> The `tiredsolid` group (`233.84.178.15`) that earlier versions of this page named
> carries none of our publishers now. Move to the groups above.

#### Order-intent feed

The order-intent feed publishes pre-consensus order flow on a **separate group**,
`tiredsolid-intent` → `233.84.178.19`. Datagrams carry `source_id=1`. Bind
these ports on `233.84.178.19`:

| Property | Value |
|----------|-------|
| Multicast group | `tiredsolid-intent` → `233.84.178.19` |
| Source ID | `1` |

| OI mktdata | OI refdata |
|------------|------------|
| `11301` | `11302` |

Order-intent follows the
[order-intent spec](https://github.com/malbeclabs/edge-feed-spec/blob/main/order-intent/spec.md).
Access to `tiredsolid-intent` is granted separately; request it the same way (Step 3),
naming the `tiredsolid-intent` group.


## Step 3: Get an access pass for each receiving IP

Multicast access is gated by an **access pass** tied to your identity and a specific
**client IP**, plus membership on the group's subscriber allow list. You need one access
pass per IP you intend to receive the feed on.

During the beta, the **DoubleZero Foundation creates the access pass and adds you to the
subscriber allow list of each group you name manually**. Send us, for each receiving IP:

- the **public IP** you will receive on, and
- your **DoubleZero identity public key** (the pubkey of the keypair you onboarded with).

For transparency, these are the commands we run on your behalf for each IP:

```bash
# Grant an access pass for your identity on this IP
doublezero access-pass set \
  --accesspass-type prepaid \
  --client-ip <YOUR_IP> \
  --user-payer <YOUR_IDENTITY_PUBKEY>

# Add you to a group's subscriber allow list, once per group
doublezero multicast group allowlist subscriber add \
  --code edge-hyper-hl-tob \
  --user-payer <YOUR_IDENTITY_PUBKEY> \
  --client-ip <YOUR_IP>
```

Repeat for every IP. We will confirm once your passes are active.

## Step 4: Subscribe and receive

With your access pass in place, subscribe to the groups, for example native
perpetuals:

```bash
doublezero connect multicast subscriber edge-hyper-hl-tob edge-hyper-hl-mbo
```

Confirm the feed is arriving on the tunnel interface:

```bash
# Tunnel is up
ip a s doublezero1

# Packets are flowing (native perpetuals Top-of-Book mktdata)
sudo tcpdump -ni doublezero1 host 233.84.178.27 and udp port 20000
```

## Step 5: Decode the feed

The feed is little-endian fixed-size binary datagrams on the multicast group. You decode it
yourself, in one of two ways.

### Use a reference parser from this repo

This repo ships multicast subscribers that decode the wire format and republish it as
JSON on a Unix socket. Use the one that matches the feed:

- [`go/topofbook-parser`](../go/topofbook-parser) for the
  [Top-of-Book & Trades](https://github.com/malbeclabs/edge-feed-spec/blob/main/top-of-book/spec.md) feed.
- [`go/marketbyorder-parser`](../go/marketbyorder-parser) for the
  [Market-by-Order](https://github.com/malbeclabs/edge-feed-spec/blob/main/market-by-order/spec.md) feed.

Pair a parser with its matching `*-bot` to build per-symbol state and persist to
ClickHouse, or read the parser's Unix socket directly from your own code. This is the
fastest way to usable data without writing a decoder. See the
[main README](../README.md#market-data-pipelines) for the full pipeline.

### Write your own decoder

To integrate directly into an existing trading system, decode against the
[edge-feed-spec](https://github.com/malbeclabs/edge-feed-spec). Start with the datagram
header, then the message layouts for the feed you are receiving. Two things to keep in
mind:

- Each datagram is at most **1,232 bytes**, which leaves room for the GRE headers
  used in last-mile delivery.
- Bind the ports of the group you read (see
  [Channel details](#channel-details-mainnet-beta)), and tell publishers apart by
  source IP. Each product has its own **`source_id`**; Market-by-Order datagrams carry
  **`channel_id=1`**.

## Getting help

For access passes, allow-list changes, or feed issues, contact the DoubleZero Foundation
with your identity pubkey and the IPs involved.
