//! Transmitter discipline: one socket per port role, and what it is allowed to
//! do to the caller.

use std::io;
use std::net::{Ipv4Addr, SocketAddrV4, UdpSocket};
use std::num::{NonZeroU32, NonZeroU8};
use std::time::{Duration, Instant};

use dz_edge_core::{PortRole, MAX_DATAGRAM_SIZE};
use nix::errno::Errno;
use nix::sys::socket::{getsockopt, setsockopt, sockopt::SndBuf};

use crate::error::SinkError;
use crate::instance::EgressEndpoint;
use crate::policy::{EgressPolicy, PolicyError, RouteLookup};
use crate::sink::{DatagramSink, FailureScope};

/// How long a transmitter's route may stay down before its failure stops
/// being transient.
///
/// The same span as the runtime's default `idle_guard`, and for the same
/// reason: long enough for a tunnel daemon restart, which took five seconds on
/// the host this was measured on, and short enough that an interface which
/// came back under a different address — and so never serves this socket
/// again — ends the process within a minute rather than leaving it counting
/// failures forever. The supervisor's restart is what re-derives the address.
pub const MAX_ROUTE_DOWN: Duration = Duration::from_secs(60);

/// The one socket operation egress needs, behind a trait so the layers above
/// it are tested with no privileges and no network.
///
/// Deliberately narrower than a socket: no bind, no options, no address. Those
/// are decided once, when the socket is opened, and a trait that exposed them
/// would let a caller re-decide the interface selection this crate exists to
/// keep unset.
pub trait DatagramSocket {
    /// Send one datagram to the address this socket was opened for.
    ///
    /// # Errors
    ///
    /// [`SinkError::WouldBlock`] for a full send buffer, which must never
    /// block, [`SinkError::RouteDown`] for a route that has gone, and
    /// [`SinkError::Socket`] for anything else.
    fn send(&self, datagram: &[u8]) -> Result<(), SinkError>;
}

/// The largest send buffer request a socket is opened with, in bytes.
///
/// Half of `i32::MAX`. `SO_SNDBUF` takes a C `int`, and Linux clamps a request
/// to this before it doubles it, so the doubled size fits the `int` the kernel
/// keeps it in. A larger request would not buy a larger buffer, and one above
/// `i32::MAX` would wrap negative on the way in.
pub const MAX_SEND_BUFFER_BYTES: u32 = i32::MAX.unsigned_abs() / 2;

/// How many times the request the kernel reports when it grants it whole.
///
/// Linux doubles the request to leave room for its own bookkeeping, and
/// reports the doubled value. Other kernels report what was asked.
const KERNEL_REPORTS: u64 = if cfg!(target_os = "linux") { 2 } else { 1 };

/// The sysctl that caps an unprivileged send buffer request on this kernel.
///
/// Linux caps a request at it without an error. macOS and the BSDs refuse a
/// request above 8/9 of it with `ENOBUFS`, and the socket keeps its default;
/// see [`KernelSocket::open`].
pub const SEND_BUFFER_CAP: &str = if cfg!(target_os = "linux") {
    "net.core.wmem_max"
} else {
    "kern.ipc.maxsockbuf"
};

/// What a socket's send buffer came to: what was asked for, and what the
/// kernel holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SendBuffer {
    /// The request, or `None` for the kernel default.
    pub requested: Option<NonZeroU32>,
    /// `SO_SNDBUF` as read back after the open. On Linux it is twice the
    /// request, capped at twice `net.core.wmem_max`.
    pub effective: usize,
    /// `SO_SNDBUF` as read back before any request: what a plain socket gets
    /// on this host. On Linux that is `net.core.wmem_default`.
    pub default: usize,
}

impl SendBuffer {
    /// Whether the kernel granted less than the request.
    ///
    /// **The rule:** short when the read-back is below what the kernel reports
    /// for a whole grant, which on Linux is twice the request. So a request of
    /// 4 MiB reading back 8 MiB is whole, and one reading back 4 MiB was capped
    /// at a `net.core.wmem_max` of 2 MiB. The default is never short: nothing
    /// was asked for.
    #[must_use]
    pub fn is_short(&self) -> bool {
        self.requested.is_some_and(|requested| {
            let whole = u64::from(requested.get()) * KERNEL_REPORTS;
            u64::try_from(self.effective).is_ok_and(|effective| effective < whole)
        })
    }

    /// Whether the request left the socket with less than a plain socket gets.
    ///
    /// A request below the kernel default shrinks the buffer, which is the
    /// opposite of what the key is for, and Linux raises anything below its
    /// floor, about 2 KiB of request, to the same few KiB. A size meant in KiB
    /// or MiB and written as bytes lands here. The default is never below
    /// itself: nothing was asked for.
    #[must_use]
    pub fn is_below_default(&self) -> bool {
        self.requested.is_some() && self.effective < self.default
    }
}

/// What a failed `SO_SNDBUF` request means, on a kernel that is or is not
/// Linux.
///
/// macOS and the BSDs refuse a request above 8/9 of `kern.ipc.maxsockbuf`
/// with `ENOBUFS` and leave the socket on its default. The kernel checks it
/// against `kern.ipc.maxsockbuf * MCLBYTES / (MSIZE + MCLBYTES)`, which with
/// 2048-byte clusters and 256-byte mbufs is 8/9. That is the same outcome as
/// Linux's silent cap, a smaller buffer than asked for, so it is treated the
/// same: the socket opens, the read-back shows the default, and
/// [`SendBuffer::is_short`] flags it. Linux never returns `ENOBUFS` here, so
/// on Linux it stays an error, as any other failure does everywhere.
fn send_buffer_set(result: nix::Result<()>, linux: bool) -> io::Result<()> {
    match result {
        Err(Errno::ENOBUFS) if !linux => Ok(()),
        other => other.map_err(io::Error::from),
    }
}

/// A real UDP socket, opened under the discipline the design settled on.
///
/// Five decisions, all made here so that nothing above can unmake them:
///
/// - **Bound to the route-derived source address.** The channel instance a
///   subscriber tracks is keyed on that address, so it is pinned by the bind
///   rather than left to per-datagram route selection. [`EgressPolicy`] is
///   where the address comes from.
/// - **`IP_MULTICAST_IF` unset.** See [`crate::policy`] for the outage that
///   settles this.
/// - **Connected.** The destination is fixed at open time, so the send path
///   carries no address and cannot send this port role's datagrams to another
///   role's port.
/// - **Non-blocking.** A full send buffer must be a counted loss, not a parked
///   publish loop: the datagram already has a number, and the messages queueing
///   behind a blocked send are for every other instrument this publisher
///   serves.
/// - **The send buffer is the operator's, and read back.** Non-blocking makes
///   the buffer's size the size of a burst this socket can absorb, and the
///   kernel default, about 208 KiB, is 35 to 50 ms of order-intent at its peak.
///   A stated size is applied with `SO_SNDBUF`; an unstated one leaves the
///   default, as before the option existed. Either way the size is read back,
///   because Linux caps a request at `net.core.wmem_max` without an error, and
///   a host nobody tuned would otherwise run on a fraction of what its document
///   says. The default is read first, so a request that shrinks the buffer can
///   be told apart. See [`SendBuffer`].
pub struct KernelSocket {
    socket: UdpSocket,
    send_buffer: SendBuffer,
}

impl KernelSocket {
    /// Open a socket for one port role's destination.
    ///
    /// # Errors
    ///
    /// The bind, the TTL, the send buffer, or the connect. A bind that fails
    /// because the source address does not exist is the tunnel-address-moved
    /// failure, and it is reported here rather than survived: the address is
    /// re-derived by opening a new socket, which is a decision for whatever
    /// supervises this publisher.
    ///
    /// `ttl` is a [`NonZeroU8`] because a hop count of zero is accepted by
    /// `set_multicast_ttl_v4` and carried by no interface. See
    /// [`EgressPolicy::ttl`].
    ///
    /// `send_buffer` is the `SO_SNDBUF` request in bytes, `None` for the
    /// kernel default. A request above [`MAX_SEND_BUFFER_BYTES`] is clamped to
    /// it. A request the kernel caps is not an error: it opens, and
    /// [`Self::send_buffer`] says what it got. Linux caps it at
    /// `net.core.wmem_max`. macOS and the BSDs refuse one above 8/9 of
    /// `kern.ipc.maxsockbuf` with `ENOBUFS`, and that opens too, on the
    /// default.
    pub fn open(
        source: Ipv4Addr,
        destination: SocketAddrV4,
        ttl: NonZeroU8,
        send_buffer: Option<NonZeroU32>,
    ) -> io::Result<Self> {
        let socket = UdpSocket::bind(SocketAddrV4::new(source, 0))?;
        socket.set_multicast_ttl_v4(u32::from(ttl.get()))?;
        // Read before the request, so a request below it can be named.
        let default = getsockopt(&socket, SndBuf)?;
        if let Some(requested) = send_buffer {
            let bytes = usize::try_from(requested.get().min(MAX_SEND_BUFFER_BYTES))
                .map_err(io::Error::other)?;
            send_buffer_set(
                setsockopt(&socket, SndBuf, &bytes),
                cfg!(target_os = "linux"),
            )?;
        }
        // Read back rather than assumed: the kernel caps the request at
        // `net.core.wmem_max` and says nothing, so the request is not evidence
        // of the size.
        let send_buffer = SendBuffer {
            requested: send_buffer,
            effective: getsockopt(&socket, SndBuf)?,
            default,
        };
        // Left at the kernel default, which is on. A subscriber co-located
        // with the publisher — a health checker, a local parser — receives the
        // group through it, and disabling it would make a publisher that is
        // demonstrably transmitting look silent to anything on the same host.
        // Stated rather than omitted, so that it reads as a decision.
        socket.set_nonblocking(true)?;
        socket.connect(destination)?;
        Ok(Self {
            socket,
            send_buffer,
        })
    }

    /// The send buffer this socket was opened with, as the kernel reported it
    /// at the open.
    #[must_use]
    pub const fn send_buffer(&self) -> SendBuffer {
        self.send_buffer
    }
}

impl DatagramSocket for KernelSocket {
    fn send(&self, datagram: &[u8]) -> Result<(), SinkError> {
        match self.socket.send(datagram) {
            Ok(sent) if sent == datagram.len() => Ok(()),
            // A datagram socket does not partially send: it takes the whole
            // datagram or none of it. If this is ever reached, the datagram on
            // the wire is truncated and its declared length disagrees with its
            // size, which every subscriber reads as a malformed datagram. Not
            // reported as success.
            Ok(sent) => Err(SinkError::Socket(io::Error::other(format!(
                "sent {sent} of {} bytes",
                datagram.len()
            )))),
            Err(error) => Err(classify(error)),
        }
    }
}

/// What a failed send on a [`KernelSocket`] means.
///
/// Measured in a network namespace against a socket bound as this crate binds
/// one: the interface deleted gives `ENETUNREACH` on every send, the interface
/// restored under the same address makes the same socket send again, and
/// restored under a different address gives `ENETUNREACH` for good. The other
/// three kinds are what the same event can surface as on another route shape.
fn classify(error: io::Error) -> SinkError {
    match error.kind() {
        io::ErrorKind::WouldBlock => SinkError::WouldBlock,
        io::ErrorKind::NetworkUnreachable
        | io::ErrorKind::NetworkDown
        | io::ErrorKind::HostUnreachable
        | io::ErrorKind::AddrNotAvailable => SinkError::RouteDown(error),
        _ => SinkError::Socket(error),
    }
}

/// One port role's transmitter: a socket, the identity it sends under, and
/// what its failure costs.
///
/// **One per port role.** The roles are separate channel instances with
/// independent sequence series, and one socket serving two of them could send
/// a snapshot datagram to the mktdata port — where its `Sequence Number`
/// belongs to a series subscribers track separately, so it lands as a
/// duplicate of a live datagram and is discarded, and the snapshot is simply
/// never delivered.
pub struct MulticastTransmitter<S: DatagramSocket> {
    name: &'static str,
    socket: S,
    endpoint: EgressEndpoint,
    scope: FailureScope,
    max_route_down: Duration,
    /// When the current run of [`SinkError::RouteDown`] began, and when its
    /// latest refusal was.
    route_down: Option<(Instant, Instant)>,
}

impl<S: DatagramSocket> MulticastTransmitter<S> {
    /// Wrap an already-opened socket.
    ///
    /// `endpoint` must describe what `socket` actually sends: it is what the
    /// sequencer keys the series on. See [`EgressEndpoint`].
    #[must_use]
    pub const fn new(
        name: &'static str,
        socket: S,
        endpoint: EgressEndpoint,
        scope: FailureScope,
    ) -> Self {
        Self {
            name,
            socket,
            endpoint,
            scope,
            max_route_down: MAX_ROUTE_DOWN,
            route_down: None,
        }
    }

    /// Replace [`MAX_ROUTE_DOWN`], for a test that cannot wait a minute.
    #[must_use]
    pub const fn with_max_route_down(mut self, max_route_down: Duration) -> Self {
        self.max_route_down = max_route_down;
        self
    }

    /// The identity this transmitter sends under, to hand to the composer so
    /// that the numbering and the socket cannot disagree.
    #[must_use]
    pub const fn endpoint(&self) -> EgressEndpoint {
        self.endpoint
    }
}

impl MulticastTransmitter<KernelSocket> {
    /// Resolve the source address, open the socket, and wrap it.
    ///
    /// The whole startup path for one port role, in one call, so that a
    /// publisher cannot perform three quarters of it: the address comes from
    /// the policy, the socket is opened under the discipline above, and the
    /// endpoint the sequencer will key on is taken from the address that was
    /// actually bound.
    ///
    /// `send_buffer` is the feed's `SO_SNDBUF` request; see
    /// [`KernelSocket::open`].
    ///
    /// # Errors
    ///
    /// [`OpenError`]: the source address was refused, or the socket would not
    /// open.
    pub fn open(
        name: &'static str,
        policy: &EgressPolicy,
        destination: SocketAddrV4,
        port_role: PortRole,
        scope: FailureScope,
        route: &dyn RouteLookup,
        send_buffer: Option<NonZeroU32>,
    ) -> Result<Self, OpenError> {
        let source = policy.resolve_source(destination, route)?;
        let socket = KernelSocket::open(source, destination, policy.ttl, send_buffer)
            .map_err(|source| OpenError::Socket { source })?;
        Ok(Self::new(
            name,
            socket,
            EgressEndpoint::new(port_role, source, destination.port()),
            scope,
        ))
    }

    /// The send buffer the socket was opened with; see
    /// [`KernelSocket::send_buffer`].
    #[must_use]
    pub const fn send_buffer(&self) -> SendBuffer {
        self.socket.send_buffer()
    }
}

impl<S: DatagramSocket> DatagramSink for MulticastTransmitter<S> {
    fn name(&self) -> &str {
        self.name
    }

    fn send(&mut self, datagram: &[u8]) -> Result<(), SinkError> {
        // The last gate before the wire. `DatagramBuilder` clamps its capacity
        // so it cannot compose one this long, but a builder is not the only
        // thing that can reach a sink, and an over-cap datagram is the defect
        // that has already reached production once — from a configuration key,
        // in a build whose builder did not clamp. Refused here rather than
        // truncated: truncating writes a declared length that disagrees with
        // the bytes, turning a size violation into a malformed datagram.
        if datagram.len() > MAX_DATAGRAM_SIZE {
            return Err(SinkError::TooLarge {
                len: datagram.len(),
            });
        }
        match self.socket.send(datagram) {
            Ok(()) => {
                self.route_down = None;
                Ok(())
            }
            Err(SinkError::RouteDown(error)) => {
                let now = Instant::now();
                // A run whose latest refusal is older than the window is over,
                // even with no send in between to say so: a port that sends
                // rarely must not carry one outage's clock into the next.
                let since = match self.route_down {
                    Some((since, last)) if now.duration_since(last) < self.max_route_down => since,
                    _ => now,
                };
                self.route_down = Some((since, now));
                if now.duration_since(since) >= self.max_route_down {
                    Err(SinkError::Socket(error))
                } else {
                    Err(SinkError::RouteDown(error))
                }
            }
            Err(error) => Err(error),
        }
    }

    fn failure_scope(&self) -> FailureScope {
        self.scope
    }
}

/// Why a transmitter could not be opened.
#[derive(Debug, thiserror::Error)]
pub enum OpenError {
    #[error(transparent)]
    Policy {
        #[from]
        source: PolicyError,
    },
    #[error("the egress socket would not open: {source}")]
    Socket {
        #[source]
        source: io::Error,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The errno the measurement found, and the kinds beside it, are a route
    /// that may come back; anything else about the socket is not.
    #[test]
    fn a_route_error_is_a_route_down_and_nothing_else_is() {
        for errno in [101, 100, 113, 99] {
            // ENETUNREACH, ENETDOWN, EHOSTUNREACH, EADDRNOTAVAIL on Linux.
            let error = classify(io::Error::from_raw_os_error(errno));
            assert!(matches!(error, SinkError::RouteDown(_)), "{errno}: {error}");
            assert!(error.is_transient());
        }
        let refused = classify(io::Error::from_raw_os_error(1));
        assert!(matches!(refused, SinkError::Socket(_)), "EPERM: {refused}");
        assert!(matches!(
            classify(io::Error::from(io::ErrorKind::WouldBlock)),
            SinkError::WouldBlock
        ));
    }

    use crate::policy::DEFAULT_TTL;

    /// A route that resolves the loopback address, so that the host's own
    /// routing table decides nothing here. See [`RouteLookup`].
    struct LoopbackRoute;

    impl RouteLookup for LoopbackRoute {
        fn source_for(&self, _destination: SocketAddrV4) -> io::Result<Ipv4Addr> {
            Ok(Ipv4Addr::LOCALHOST)
        }
    }

    /// The hop count a policy carries is the hop count the socket holds.
    ///
    /// Opened through [`MulticastTransmitter::open`], which is the whole path
    /// the runtime takes: the policy's value reaches `set_multicast_ttl_v4`
    /// through one argument, and a transmitter that passed a constant instead
    /// would send one hop while its document states 64. Read back off the
    /// kernel rather than inferred from a datagram arriving, because a
    /// subscriber on this host's own segment receives either way. Two values,
    /// so that a hop count hard-coded anywhere on that path fails here.
    ///
    /// Both of them are `NonZeroU8`, because that is the only thing the
    /// signature accepts — a zero reaching `set_multicast_ttl_v4` from a
    /// hand-composed policy is a compile error, and the compile-failure
    /// assertion for it is on [`EgressPolicy::ttl`].
    ///
    /// A real socket, and hermetic: the source address is the loopback one and
    /// the destination is a group in MCAST-TEST-NET, which the kernel resolves
    /// over `lo`. Nothing is sent, no group is joined, and no privilege is
    /// needed.
    #[test]
    fn the_hop_count_a_policy_carries_is_the_one_the_socket_holds() {
        let destination = SocketAddrV4::new(Ipv4Addr::new(233, 252, 0, 9), 41_003);

        for ttl in [DEFAULT_TTL, NonZeroU8::new(64).expect("a routed hop count")] {
            let policy = EgressPolicy {
                pin: None,
                expected_prefix: None,
                ttl,
            };

            let transmitter = MulticastTransmitter::open(
                "mktdata",
                &policy,
                destination,
                PortRole::Mktdata,
                FailureScope::Process,
                &LoopbackRoute,
                None,
            )
            .expect("a loopback source and a documentation group");

            assert_eq!(
                transmitter
                    .socket
                    .socket
                    .multicast_ttl_v4()
                    .expect("the kernel reports the option it was set"),
                u32::from(ttl.get()),
                "the socket holds the hop count the policy stated"
            );
        }
    }

    /// A documentation group the loopback route resolves, for the send buffer
    /// tests: nothing is sent and nothing is joined.
    fn open_on_loopback(send_buffer: Option<NonZeroU32>) -> KernelSocket {
        KernelSocket::open(
            Ipv4Addr::LOCALHOST,
            SocketAddrV4::new(Ipv4Addr::new(233, 252, 0, 9), 41_004),
            DEFAULT_TTL,
            send_buffer,
        )
        .expect("a loopback source and a documentation group")
    }

    /// `net.core.wmem_max`, which caps an unprivileged `SO_SNDBUF` request,
    /// or `None` where `/proc` does not have it.
    ///
    /// A container with its own network namespace may not: many kernels
    /// register the file for the initial namespace only.
    #[cfg(target_os = "linux")]
    fn wmem_max() -> Option<u32> {
        match std::fs::read_to_string("/proc/sys/net/core/wmem_max") {
            Ok(text) => Some(text.trim().parse().expect("a byte count")),
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => panic!("reading wmem_max: {error}"),
        }
    }

    /// A stated send buffer is the one the socket holds, read back off the
    /// kernel.
    ///
    /// 64 KiB, under the stock `wmem_max` of 208 KiB, so any host grants it
    /// whole. Its read-back is 128 KiB, and a socket that kept the stock
    /// default reads back 208 KiB, so the equality tells the two apart.
    ///
    /// **The revert:** skip the `setsockopt`. The read-back is the default.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_stated_send_buffer_is_the_one_the_socket_holds() {
        let requested = NonZeroU32::new(64 * 1024).expect("not zero");
        if let Some(cap) = wmem_max() {
            assert!(
                requested.get() <= cap,
                "this host's wmem_max is below 64 KiB"
            );
        }

        let send_buffer = open_on_loopback(Some(requested)).send_buffer();

        let asked = usize::try_from(requested.get()).expect("fits");
        assert!(send_buffer.effective >= asked, "{send_buffer:?}");
        assert_eq!(
            send_buffer.effective,
            2 * asked,
            "Linux reports twice a request it grants whole"
        );
        assert!(!send_buffer.is_short(), "{send_buffer:?}");
    }

    /// With no size stated, the socket keeps the kernel default: the same size
    /// a plain socket opened beside it reads back.
    ///
    /// **The revert:** set a size when none is stated. The two differ.
    #[test]
    fn with_no_send_buffer_stated_the_socket_keeps_the_kernel_default() {
        let plain =
            UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0)).expect("a loopback socket");
        let default: usize = getsockopt(&plain, SndBuf).expect("the kernel reports its default");

        let send_buffer = open_on_loopback(None).send_buffer();

        assert_eq!(
            send_buffer,
            SendBuffer {
                requested: None,
                effective: default,
                default,
            }
        );
        assert!(!send_buffer.is_short(), "nothing was asked for");
        assert!(!send_buffer.is_below_default(), "nothing was asked for");
    }

    /// A request below the kernel default leaves the socket smaller than a
    /// plain one, and says so.
    ///
    /// 4 KiB is below Linux's floor, so the kernel raises it to a few KiB, and
    /// it is below any stock default. It is the size a document gets when
    /// `4096` was meant as KiB.
    ///
    /// **The revert:** read the default after the request rather than
    /// before. The default is then the shrunken size, and nothing is below it.
    #[test]
    fn a_request_below_the_default_says_it_shrank_the_buffer() {
        let plain =
            UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0)).expect("a loopback socket");
        let default: usize = getsockopt(&plain, SndBuf).expect("the kernel reports its default");

        let send_buffer = open_on_loopback(NonZeroU32::new(4096)).send_buffer();

        assert_eq!(send_buffer.default, default, "{send_buffer:?}");
        assert!(send_buffer.effective < default, "{send_buffer:?}");
        assert!(send_buffer.is_below_default(), "{send_buffer:?}");
    }

    /// `ENOBUFS` from the request is the kernel default kept on macOS and the
    /// BSDs, and an error on Linux, which never returns it for a large
    /// request. Any other failure is an error everywhere.
    ///
    /// Run on Linux by naming the kernel, since a Linux host cannot be made to
    /// return `ENOBUFS` here.
    ///
    /// **The revert:** drop the `ENOBUFS` case. The request then fails the
    /// open on macOS and the BSDs.
    #[test]
    fn enobufs_from_the_request_keeps_the_default_off_linux() {
        assert!(send_buffer_set(Err(Errno::ENOBUFS), false).is_ok());
        assert!(send_buffer_set(Err(Errno::ENOBUFS), true).is_err());
        assert!(send_buffer_set(Err(Errno::EINVAL), false).is_err());
        assert!(send_buffer_set(Ok(()), true).is_ok());
    }

    /// A request above `wmem_max` opens, on the capped size, and says it is
    /// short.
    ///
    /// The request is read off this host, a MiB above its `wmem_max`, so the
    /// test holds on a stock host and on a tuned one alike.
    ///
    /// **The revert:** report the request as the effective size instead of
    /// the read-back. It is then neither the capped size nor short.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_request_above_wmem_max_opens_on_the_capped_size() {
        let Some(cap) = wmem_max() else {
            eprintln!("no /proc/sys/net/core/wmem_max in this network namespace");
            return;
        };
        let Some(above) = cap
            .checked_add(1024 * 1024)
            .filter(|above| *above <= MAX_SEND_BUFFER_BYTES)
        else {
            eprintln!("wmem_max {cap} leaves no request above it to make");
            return;
        };
        let requested = NonZeroU32::new(above).expect("not zero");

        let send_buffer = open_on_loopback(Some(requested)).send_buffer();

        assert_eq!(
            send_buffer.effective,
            2 * usize::try_from(cap).expect("fits"),
            "Linux caps the request at wmem_max and reports twice that"
        );
        assert!(send_buffer.is_short(), "{send_buffer:?}");
    }
}
