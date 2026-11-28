# multicast-fec

A dependency-free scalar Rust library for systematic Reed–Solomon erasure
coding over fixed-width cells. The caller manages packet framing, integrity
checks, block identity and deadlines.

## Wire-compatible rows

A code has `K` input rows, `R` repair rows and `C` bytes per cell.
All three dimensions are positive and `K + R ≤ 255`. Each byte position uses
GF(256) with polynomial 0x11d and the integer byte as polynomial coefficients.
Bits 0 through 7 represent powers 0 through 7. Input values at field points
0 through K−1 determine the unique polynomial of degree less than K. Repair j
evaluates it at K+j. Equivalently the generator is V times the inverse of its
first K rows, with V[i,j] = i^j and 0^0 = 1.

A block closed after n input cells implicitly assigns zero to input positions
n through K−1. It sends ceil(nR/K) repair rows beginning at index K. The
receiver needs any n distinct transmitted rows plus the known virtual zeros to
recover all n input cells. Every repair carries the same closed extent in the
caller's framing. For K=2, R=1 and one-byte cells, input cells 01 and 02 yield
repair 07 at index 2. Closing after 01 yields repair 03 at the same index.

## Reuse

```rust
use multicast_fec::{Code, Decoder, Encoder, Error, Insert};

let code = Code::new(2, 1, 1)?;
let mut encoder = Encoder::new(code.clone())?;
let mut decoder = Decoder::new(code.clone())?;
let mut scratch = vec![0; code.scratch_bytes()];

for block in [[1, 2], [8, 9]] {
    encoder.push(&block[..1])?; // input cell 0 lost in transit
    let index = encoder.push(&block[1..])?;
    decoder.insert(index, &block[1..], None)?;
    encoder.finish(|index, repair| {
        assert_eq!(decoder.insert(index, repair, Some(2)), Ok(Insert::New));
    });
    decoder.recover_into(&mut scratch, |index, input_cell| {
        assert_eq!(index, 0);
        assert_eq!(input_cell, &block[..1]);
    })?;
    decoder.reset();
}
# Ok::<(), Error>(())
```

The encoder consumes each input cell synchronously. A decoder copies inserted rows
and fixes the extent on the first valid announcement. A repair may arrive first.
Pass its n in `insert`, or call `shorten(n)` beforehand. The receiver can forward
an intact systematic input immediately. Recovery invokes its callback only for
missing input cells and in increasing order. It retains reconstructed bytes for
subsequent duplicate checks. A blocked attempt returns `Error::InsufficientRank`
and invokes zero callbacks. Repeating a successful attempt returns `Ok(0)`.
Borrowed callback slices last through the callback.

## Storage and verification

All codes share a 65,536-byte read-only field multiplication table and a
256-byte inverse table. A code owns K×R bytes of repair coefficients plus
fixed profile metadata. Its clones share that allocation. Encoder cell storage
takes R×C bytes. Decoder cell storage takes (K+R)×C bytes plus 255 inline
presence flags and fixed bookkeeping. The `encoder_bytes()` and
`decoder_bytes()` methods report the cell storage only. Reserve
`scratch_bytes()` (C bytes) separately for recovery. A single scratch buffer
can service several decoders sequentially. Each recovery uses three inline
255-byte interpolation arrays. Runtime stack and allocator overhead depend
on the target.

Constructors check sizing before reserving cell storage. Push, finish, insert,
shorten, recover and reset perform zero heap allocations. Reset retains storage
for the next block. The allocation test measures full and shortened cycles.

Run `cargo test --all-targets`, `cargo test --doc` and
`cargo run --example recover` from this directory.

## Using the same code with UDP and AF_XDP

Feed each input cell to `Encoder::push` and transmit it immediately. On block
close, `finish` supplies repair bytes. A UDP sender can submit the slice before
the callback returns. An AF_XDP sender writes it into a TX UMEM frame and
reuses that frame after completion. On receive, validate the enclosing
datagram and pass its cell slice, row index and closed extent (when known)
to `Decoder::insert`. Once it returns, either backend can reuse the receive
buffer. The decoder owns the bytes it needs to recover missing input cells.

The application supplies block identity and carries row metadata on the wire.
The three metadata bytes used by the interoperability fixture are local to
that test. Applications can keep their existing envelope.

### Linux interoperability test

On a Linux VM with sudo, Rust, Python 3, iproute2, ethtool, a C compiler,
Clang with a BPF target, and the libbpf and libxdp development packages, run
`bash tests/transport/ci.sh` from this directory. The script builds as the
calling user, then runs the network test in disposable namespaces.

Two peers exchange FEC rows over IPv4 multicast on a virtual Ethernet pair.
Each peer uses either a kernel UDP socket or an AF_XDP socket in copy mode.
All four sender/receiver combinations check the received bytes, duplicate
rows, recovery of full and shortened blocks, and insufficient rank when
repair rows are withheld. CI runs these tests offline from the extracted
Cargo package.
