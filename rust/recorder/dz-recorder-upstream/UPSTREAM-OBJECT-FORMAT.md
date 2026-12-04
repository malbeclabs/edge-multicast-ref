# The upstream-message object format

The second archive shape the recorder writes: a venue's own upstream messages,
length-delimited, as the evidence a venue-side observation is derived from.

This document states the layout. `src/lib.rs` in this crate is the
implementation and `tests/upstream_format.rs` holds it to what is written here.
The layout is in its own crate so that a publisher replaying a recording can
read one without linking `dz-recorder-archive`'s `zstd` and `pcap-file`.
Publication, compression and the object's name stay in `dz-recorder-archive`,
which re-exports everything here under `dz_recorder_archive::upstream`.

## Why there are two archive shapes

The first shape is pcapng, one Enhanced Packet Block per datagram, and it is
what a capture writes. A capture is a receive path over a socket that observes
datagrams, counts what the handle dropped, and records link headers.

A venue-side recording is none of those three. What arrives where a venue's own
bytes do is a websocket message, a tag-value message on a session, or a response
body — and it has no source address, no destination group, no port role, no
capture-handle drop count, and no wire length distinct from its own. There are
no link headers to record and no datagram boundaries to preserve. Every field a
pcapng block would need is one an upstream recording would have to invent, and
each of those inventions is a value a query cannot tell from a reading: channel
`0` is a channel, port `0` is a port a document can state, and `0.0.0.0` is an
address that reads as *unset* to a person and as a value to a query.

So this shape carries what there is, per message: the bytes exactly as they
arrived, the connection that delivered them, and a receive stamp. Those are
`dz_adapter_core::Payload`'s own fields, because that is what the adapter will
be handed and a second field set here would be a second definition of it.

## Why this is not the normalized-event record encoding

`dz-recorder-relower` compares what a publisher sent against what a venue said,
and it has a record encoding for the **normalized events** either side of that
diff. That encoding is deliberately not reused here, and the reason is not
convenience.

**It sits downstream of a venue's decode.** An archive of normalized events is
an archive of what one build of one adapter made of the venue's bytes. A mapping
defect found next month cannot be re-examined against it, because the evidence
has already been through the thing under suspicion: the events it holds are the
output of the mapping whose correctness is the question. Re-running a corrected
adapter over it would produce the same rows, and produce them from the same
mistake.

Keeping raw bytes is what makes that re-derivation possible, which is the whole
reason the offline re-lowering exists on the datagram side. The evidence has to
be what the venue sent.

The two coexist and neither substitutes for the other:

| | What it holds | What it is for |
|---|---|---|
| **This format** | The venue's upstream bytes, verbatim | Evidence: re-derivable with a corrected adapter, and the thing a row can be traced back to |
| The re-lowering's record encoding | Normalized events | The reference a re-lowering diffs against, on both sides of the comparison |

A reader that wants the second from an object of the first runs the derivation.
There is no path in the other direction, and that asymmetry is the point.

## What is not written twice

Four questions have one answer each in `dz-recorder-archive`, and this format
asks none of them again:

| Question | Where it is answered |
|---|---|
| When does a segment rotate? | `rotate::RotationPolicy` — size or age, whichever comes first. `UpstreamSegmentWriter` does not rotate: it accounts for the bytes it has written and states the window it covers, and the venue's own binary reads that count against this policy |
| How is an object compressed and digested? | `compress::seal` — zstd with its own per-frame checksum on, hashing the bytes that land |
| Where does an object land? | `object_key::object_key` — the Hive-partitioned key, with the site and the recorder in it |
| What is a re-derivation idempotent on? | `(object key, sha256)`, which the manifest states |

A second set of answers is how two archives in one repository come to disagree
about retention while both files still read as though they agree. What this
format adds is the record layout and the object's extension, and nothing else.

## The layout

Little-endian throughout, which is the byte order the datagram header on the
multicast side already uses. No padding and no alignment: every field is read at
a computed offset.

### The object header

Written once, when the segment is opened.

| Offset | Width | Field |
|---|---|---|
| 0 | 8 | Magic, `DZUPSTRM` |
| 8 | 2 | Format version (`u16`), currently `2`. Readers read `1` and `2` |
| 10 | 2 | Connection count (`u16`), at most 256 |

Then, for each connection, in the order records index them:

| Width | Field |
|---|---|
| 2 | Name length in bytes (`u16`) |
| 1 | Receive-stamp kind: `0` kernel-software, `1` application-fallback |
| *n* | The name, UTF-8, the venue's own label for the connection |

**The magic is eight bytes and not a bare version number** because the two
archive shapes land in one object store under one shipper. A reader handed the
wrong shape has to say so and name the object, rather than read a pcapng Section
Header Block as a record length.

**The format version is in the object and not only in the name.** A name is a
shipper's to change; the bytes are not. A reader that knows only version 1
refuses a version 2 object by number, and says both numbers, rather than
misreading its records.

**The connections are declared up front because they already are.** A
`ConnectionId` in the adapter boundary is a `&'static str` precisely so that a
transport's connections can be named at startup and pre-created as metric
labels. A table in the header therefore costs nothing and spells each name once
rather than once per message.

**A name is declared once, and both ends refuse a header that breaks it.** The
name is the whole of a connection's identity here: a record carries an index into
the table, a reader resolves the index to a name, and a derivation resolves the
name back to the caller's own `ConnectionId` — which is a `&'static str`, so a
name read out of a file cannot become one. Two entries sharing a name therefore
make that lookup ambiguous, every record on the second entry is attributed to the
first connection, and the two may declare different receive-stamp kinds while
they do it. The writer refuses to declare it and the reader refuses to read it,
naming both entries: the object is the only copy of the window it holds, so a
header nobody can read it back through cannot be repaired afterwards, and a
reader that resolved the ambiguity to *the first match* would be producing rows
rather than an error.

**The receive-stamp kind is per connection and not per message.** A transport
stamps every payload the same way — the kernel does it, or the transport does —
which is what `Payload` states in refusing to carry the distinction per payload.
Repeating it per record would be a third copy of that taxonomy and a place for
two of them to disagree inside one object.

The byte and the manifest's token are `dz_recorder_core::RecvTsKindLabel`, which
is the same type the `recv_ts_kind` column holds on the publisher side and is
derived from `dz_recorder_core::RecvTsKind`. One taxonomy of receive stamps, and
one place it is spelled: a second enumeration with the same variants agrees with
the first until one side is renamed, and a query filtering on the token across
the two archives then returns the rows of one of them and says nothing.

### A record

Repeated, in the order things happened: one per upstream message, in the order
the transport yielded them, and, from version 2, one each time a connection came
up or ended.

| Width | Field |
|---|---|
| 1 | Record kind (`u8`): `0` message, `1` connected, `2` disconnected |
| 2 | Connection index (`u16`) into the header's table |
| 8 | Receive stamp, nanoseconds since the Unix epoch (`u64`) |
| then, for kind `0` | 4: message length in bytes (`u32`), at most 1,073,741,824; *n*: the message, verbatim |
| then, for kind `1` | nothing |
| then, for kind `2` | 1: reason (`u8`), the position in `DisconnectReason::ALL` |

The reason codes:

| Byte | Reason |
|---|---|
| `0` | `timeout` |
| `1` | `remote_close` |
| `2` | `rate_limit` |
| `3` | `auth_expired` |

A version 1 record has no kind byte. It is always a message: the connection
index, the stamp, the length and the bytes, as in kind `0` above, except that
the length is at most 8,388,608.

**Version 2 exists so a replay can reproduce a connection that closes and
reopens mid-window.** Version 1 cannot state one. A silent gap is not the same
thing: a quiet connection and a closed one are different adapter calls, and
inferring a disconnect from a gap is a guess in the evidence. A sidecar file of
connection events was rejected for the same reason the header table exists: two
files that must agree about one window will someday disagree.

**A version 1 object reads as every connection up for the whole window.** It
states no connection record, so a reader yields its messages and nothing else.

**A connection record's stamp is the driver's wall clock** when it saw the
connect complete or the connection end, which is the clock a payload's receive
stamp falls back to when the transport has no stamp of its own.

**A connection record is not a message.** The writer's message count and its
first and last stamps, which the manifest states, count messages only.
`next_message` skips connection records, so a derivation that never calls
`on_connected` reads a version 2 object as it read version 1; `next_record`
yields every record.

**An unknown kind or reason byte is a refusal**, naming the object. The kind
decides the record's length, so a reader that skipped a kind it did not know
would read the next record header out of the middle of it. A reason added to
`DisconnectReason::ALL` is a new byte, and a reader built before it refuses
the record rather than telling an adapter a connection ended for another
reason.

**Order is receive order, and the writer is where that is fixed.** An adapter
keeps a book, so an object replayed out of order re-derives a different book and
every row that comes out of it is a statement about a market that never
happened.

**Nothing normalises the bytes.** A message the adapter refuses is evidence, and
repairing it destroys the evidence.

**A zero-length message is a message.** It is the case a length-delimited format
is most likely to lose: a reader that read a zero length as *no more records*
would end the object at the first empty keep-alive a venue sends, and report
every message after it as never having arrived.

**The length is bounded at 1 GiB in version 2, and at 8 MiB in version 1.**
The prefix is read out of a file that may be damaged, and an unbounded length is
an allocation that a half-written segment gets to choose. The reader grows its
buffer as the body arrives, so a damaged prefix over a short body costs only what
the body holds. Version 2's bound is the most a file-tail line may be
(`dz-ingress-filetail`'s `MOST_MAX_LINE_BYTES`): a line is one payload, and a
bound below it would let a recorder refuse a payload the publisher it records
delivered. A version 1 writer refused anything over 8 MiB, so a version 1 record
stating more is refused on read as damage.

### The end of an object

An object ends where a record ends. Anything else is a refusal that names the
object, and never a short read.

**This is the one property in the format worth stating twice.** A reader that
stopped quietly at a half-written record would hand a derivation fewer messages
than were written, with nothing anywhere saying so — and the rows that came out
would describe a venue that went quiet at the instant the segment was cut. A
silent stop and a genuine outage produce the same rows, so the reader has to be
the thing that can tell them apart.

The refusal states which place the object was cut in (a record header, a
message body or a connection record), how many whole messages had been read, and how many
bytes were wanted against how many were there. A reader that has refused stays
refused: a caller looping until it gets a clean end must not be able to walk
past a truncation by asking again, because the next call would be reading a
record header out of the middle of a message body.

## The object that lands

| | |
|---|---|
| Extension | `dzus`, or `dzus.zst` when compressed |
| Key | `feed=<feed>/env=<env>/site=<site>/recorder=<recorder>/date=<YYYY-MM-DD>/hour=<HH>/<start>-<end>-<segment>.dzus[.zst]` |
| Digest | `sha256` of the bytes that land, compression included |
| Manifest | `<object>.manifest.json` beside it |

**`dzus` and not `pcapng`.** The extension is the only cheap discriminator an
object store has, and a shipper that put one shape under the other's extension
would hand a pcapng reader bytes it cannot refuse gracefully. A test asserts the
two are different rather than leaving it to a reader to notice.

**The key is the datagram archive's own layout**, produced by the same function,
so a cross-site comparison is a partition prune on both shapes and a shipper has
to learn one scheme.

**The digest and the key are produced at publication and are not derived at read
time.** They are what a re-derivation is idempotent on. A reader that hashed the
bytes it had just decompressed would be answering a different question from the
one the manifest answers — and a truncated object would still have a digest.

The manifest carries, in addition to the key, the digest and the byte count: the
format version, the site, the recorder, the environment, the feed, the
observation, the connections, the segment sequence, the window's first and last
receive stamps, and the message count. Every one of those is computed from state
the writer already held while the segment was open. Nothing re-reads the object:
a manifest produced by reading the object back would be a second decode of the
same bytes, and the only thing it could add is a second opportunity to disagree.

## What the format does not carry

Named, so that nobody adds one of them by inferring it from an absence.

- **No `Channel ID`, `Sequence Number`, `Reset Count` or `segment_seq` per
  message.** Those belong to a channel instance, and a venue's upstream message
  is not on one. The publisher's `Reset Count` span is an era, and the venue side
  has none.
- **No drop count.** `epb_dropcount` is the quantity a capture handle lost, and
  charged to the handle rather than to a port role. A venue transport's loss is
  its session's, measured by the venue's own resend mechanism, and the two must
  not land in one field.
- **No link headers, no destination group, no port role.** There is no link
  layer here, no group and no port.
- **No venue timestamp.** It is a field inside the bytes and it reaches a row
  through the event the adapter produces. An archive that carried it separately
  would let a derivation read it from the wrong place.
- **No instrument identity.** The bytes are what the venue sent; resolving them
  to an instrument is the adapter's, and it happens in the derivation.

## Reading one

`UpstreamObjectReader` reads an object; it does not decompress one. The bytes
that land are compressed by default, so a caller holding an object out of the
store decodes it first — and the object's own key is what says whether to,
because the suffix is what the compressor wrote:

```rust
use dz_recorder_archive::open_sealed;
use dz_recorder_archive::upstream::UpstreamObjectReader;

let bytes = open_sealed(&object_key, bytes)?;
let mut reader = UpstreamObjectReader::open(object_key, bytes)?;
while let Some(message) = reader.next_message()? {
    // message.connection, message.recv_ts_kind, message.recv_ts_ns, message.bytes
}
```

A reader that needs the connection records too calls `next_record`, which
yields `UpstreamRecord::Message`, `Connected` and `Disconnected` in object
order.

`open_sealed` is the archive tier's own — the same module that wrote the suffix —
so the two archive shapes cannot come to disagree about what `.zst` means. Handed
a compressed object without it, the reader refuses the bytes as *not an upstream
object*, because the first eight bytes of one are a zstd frame magic and not
`DZUPSTRM`. `dz-recorder-venue`'s `ArchivedVenueObject::open_published` is the
same decision behind the constructor a derivation uses.

`dz-recorder-venue` is what drives a venue's own `Adapter` over that and
produces rows. Nothing in this repository links a venue: the adapter arrives as
an argument, from the venue's own binary.
