//! Why a send failed, in the taxonomy the metric label is drawn from.
//!
//! Every failure below carries the `reason` label value it is counted under, so
//! that the label a dashboard groups by is decided once, here, rather than at
//! each call site that catches the error. There is no exception: two of the
//! label values are additions the governing playbook does not yet carry, and
//! [`EgressError::reason`] states which and why.

use std::io;

use dz_edge_core::{EncodeError, MAX_DATAGRAM_SIZE};
use dz_publisher_metrics::EgressErrorReason;

use crate::instance::ChannelInstance;

/// Why a [`DatagramSink`](crate::DatagramSink) could not take a datagram.
///
/// Separate from [`EgressError`] because a sink is the boundary: a sink knows
/// what the socket said and nothing about the message that was being composed,
/// and the composer knows the opposite. Folding them would give every
/// implementor of the trait variants it cannot produce.
#[derive(Debug, thiserror::Error)]
pub enum SinkError {
    /// The send buffer is full. Transient by construction, and the reason the
    /// socket is non-blocking: the alternative is a publish loop parked in
    /// `sendmsg` while every other channel instance it serves goes quiet.
    #[error("the send buffer is full and the socket would have blocked")]
    WouldBlock,

    /// The route to the destination has gone: `ENETUNREACH`, `ENETDOWN`,
    /// `EHOSTUNREACH` or `EADDRNOTAVAIL`, which is what a send returns while the
    /// tunnel interface is being torn down and brought back.
    ///
    /// **Transient**, because the socket survives it: bound to an address that
    /// returns on the same interface, the next send after the route is back
    /// succeeds on the same socket, with no reopen. A client upgrade restarting
    /// the tunnel daemon is the ordinary cause, and ending the process over a
    /// few seconds of it costs every subscriber a new era. The case that does
    /// not come back — the interface returning under a different address — is
    /// bounded by [`MulticastTransmitter`](crate::MulticastTransmitter), which
    /// reports it as [`Self::Socket`] once it has lasted
    /// [`MAX_ROUTE_DOWN`](crate::transmitter::MAX_ROUTE_DOWN).
    #[error("the route to the destination is down: {0}")]
    RouteDown(#[source] io::Error),
    /// The socket refused the datagram for any other reason.
    ///
    /// Treated as **not** transient. A route that stays gone — a tunnel
    /// re-provisioned under a different address, which returns the same error
    /// forever — ends here too, after [`Self::RouteDown`] has been given its
    /// window; recovering from it means re-deriving the source IP address and
    /// opening a new socket, not retrying this one. See [`Self::is_transient`].
    #[error("send failed: {0}")]
    Socket(#[from] io::Error),

    /// Nothing is receiving at the destination *yet*: no socket file at the
    /// path (`ENOENT`), or a path whose socket nobody is bound to
    /// (`ECONNREFUSED`).
    ///
    /// **Transient**, and it is the whole reason this variant is not
    /// [`Self::Socket`]. A [`ReferenceStream`](crate::ReferenceStream) sends
    /// unconnected precisely so that a consumer which has not started, or which
    /// has restarted leaving a stale socket file behind, costs the datagrams it
    /// was not there for and nothing else — and a publisher starting before its
    /// recorder is the ordinary order, not an exception. Counted as
    /// non-transient it becomes the opposite: [`Tee`](crate::Tee) drops the
    /// member on its first send, nothing restores it, and the reference stream
    /// is over for the life of the process.
    ///
    /// It carries no metric label of its own. The `reason` set is closed by the
    /// governing playbook, `socket_error` is what a failed send to a socket is
    /// counted under, and the operator's action for both is the same — look at
    /// the far end of that socket. What the two must not share is
    /// [`Self::is_transient`], which is a decision about this process rather
    /// than a label on a dashboard.
    #[error("nothing is receiving at the destination: {0}")]
    ConsumerAbsent(#[source] io::Error),

    /// The datagram is longer than the mandated cap.
    ///
    /// Checked again where the bytes meet the socket, even though
    /// [`dz_edge_core::DatagramBuilder`] cannot produce one: a builder is not
    /// the only thing that can hand a sink bytes, and an over-cap datagram
    /// reaching the wire is a defect that has already shipped once — it is
    /// fragmented by the GRE encapsulation the cap exists to leave room for,
    /// and the loss is charged to the network rather than to the publisher.
    #[error("a datagram of {len} bytes exceeds the mandated cap of {MAX_DATAGRAM_SIZE}")]
    TooLarge { len: usize },

    /// There is nowhere left to send. A fan-out every member of which has been
    /// dropped, or a port role no transmitter was registered for.
    #[error("no live transmitter is registered to send on")]
    NotRegistered,
}

impl SinkError {
    /// The `reason` label value this failure is counted under.
    #[must_use]
    pub const fn reason(&self) -> EgressErrorReason {
        match self {
            Self::WouldBlock => EgressErrorReason::SendWouldBlock,
            // One label for three variants, deliberately: see `ConsumerAbsent`.
            Self::Socket(_) | Self::RouteDown(_) | Self::ConsumerAbsent(_) => {
                EgressErrorReason::SocketError
            }
            Self::TooLarge { .. } => EgressErrorReason::MtuExceeded,
            Self::NotRegistered => EgressErrorReason::NotRegistered,
        }
    }

    /// Whether the same socket may reasonably be tried with the next datagram.
    ///
    /// This decides whether a fan-out drops the member that produced it (see
    /// [`Tee`](crate::Tee)). A full send buffer drains; a socket whose route
    /// has gone for good does not, and a per-datagram syscall that has failed
    /// the same way for an hour is a cost paid to learn nothing. A route that is
    /// coming back is transient for as long as it is given to; see
    /// [`Self::RouteDown`].
    ///
    /// A consumer that is not there yet drains too, and that is the second
    /// value here rather than a special case: the thing on the other end of a
    /// local socket is a process, processes start and restart, and the
    /// unconnected send exists so that its absence costs the datagrams it was
    /// absent for. See [`Self::ConsumerAbsent`].
    #[must_use]
    pub const fn is_transient(&self) -> bool {
        matches!(
            self,
            Self::WouldBlock | Self::RouteDown(_) | Self::ConsumerAbsent(_)
        )
    }
}

/// Why a message did not reach the wire.
#[derive(Debug, thiserror::Error)]
pub enum EgressError {
    /// The codec refused the message.
    ///
    /// Carried verbatim rather than re-described, because the codec's own
    /// enumeration already separates the four cases for exactly the reasons a
    /// reader of a log line needs them separated, and a second vocabulary here
    /// would drift from it. [`Self::reason`] maps it to the metric label.
    ///
    /// Every case is per-message and recoverable: the message is dropped, the
    /// refusal is counted, and the next message is taken. A publisher that
    /// aborts on one malformed message goes dark on every instrument it serves.
    #[error(transparent)]
    Refused {
        #[from]
        source: EncodeError,
    },

    /// The datagram would have been numbered under a channel instance the
    /// sequencer does not hold.
    ///
    /// Refused rather than registered on demand. A `Channel ID` nobody
    /// registered is a configuration that does not match the code that reads
    /// it, and starting a fresh sequence series for it mid-run publishes a
    /// channel instance no subscriber was told to expect — beginning at
    /// sequence 0 in whatever era the process happens to be in, which every
    /// subscriber that *is* listening reads as a publisher restart.
    #[error("{instance} is not registered with the sequencer")]
    NotRegistered { instance: ChannelInstance },

    /// The sink refused the composed datagram.
    #[error(transparent)]
    Sink {
        #[from]
        source: SinkError,
    },
}

impl EgressError {
    /// The `reason` label value this failure is counted under.
    ///
    /// Total, and it did not used to be: this returned `Option` while
    /// [`EncodeError::NotCarriedByFeed`] and [`EncodeError::MalformedMessage`]
    /// had no label value between them, and a `None` here meant a failure that
    /// reached the wire's own error type and then reached no series at all.
    /// `EgressErrorReason` now carries a value for each, so every way a message
    /// can fail to reach the wire is counted, and the `Option` that existed
    /// only to hold the gap open is gone.
    ///
    /// Neither new value is folded into `wrong_port_role`, which is the nearest
    /// existing one — both are the specification refusing a placement — because
    /// they are three different mistakes and an operator acts differently on
    /// each: a wrong role is a send path wired to the wrong socket, a message
    /// the feed does not carry is a publisher composing for a feed it is not
    /// emitting, and a malformed message is a field combination its own
    /// specification forbids. They are label values on
    /// `dz_publisher_egress_errors_total` rather than families of their own,
    /// because both are per-message send failures carrying the same `port_role`
    /// as the other five: a separate family would split "a message did not
    /// reach the wire" in two and make every panel sum both.
    ///
    /// Both are proposed additions the governing playbook does not yet carry;
    /// see [`EgressErrorReason`].
    ///
    /// [`EncodeError::MessageCountExhausted`] maps to `mtu_exceeded` as the
    /// nearest existing value, and is unreachable through
    /// [`ChannelEgress`](crate::ChannelEgress): a datagram already holding 255
    /// messages is flushed and the message retried on a fresh one, so the only
    /// way to observe it is to drive a [`dz_edge_core::DatagramBuilder`]
    /// directly.
    #[must_use]
    pub const fn reason(&self) -> EgressErrorReason {
        match self {
            Self::Refused { source } => match source {
                EncodeError::DatagramFull { .. } | EncodeError::MessageCountExhausted { .. } => {
                    EgressErrorReason::MtuExceeded
                }
                EncodeError::WrongPortRole { .. } => EgressErrorReason::WrongPortRole,
                // Another feed's layout under a Type ID this feed shares is a
                // message this feed does not carry, and the operator's fix is
                // the same: compose with this feed's type. So is another
                // feed's payload under a Type ID and size this feed shares.
                EncodeError::NotCarriedByFeed { .. }
                | EncodeError::NotCarriedAtSize { .. }
                | EncodeError::AnotherFeedsPayload { .. } => EgressErrorReason::NotCarriedByFeed,
                EncodeError::MalformedMessage { .. } => EgressErrorReason::MalformedMessage,
            },
            Self::NotRegistered { .. } => EgressErrorReason::NotRegistered,
            Self::Sink { source } => source.reason(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn not_carried_at_size_counts_as_not_carried_by_feed() {
        // No new label value: a message of another feed's layout under a shared
        // Type ID is the same mistake as a Type ID the feed does not carry, and
        // a new value would split one panel in two.
        let refused = EgressError::from(EncodeError::NotCarriedAtSize {
            feed: "market-by-order",
            type_id: 0x20,
            size: 40,
            carried: 36,
        });
        assert_eq!(refused.reason(), EgressErrorReason::NotCarriedByFeed);
    }

    #[test]
    fn another_feeds_payload_counts_as_not_carried_by_feed() {
        // No new label value, for the same reason: another feed's payload under
        // a Type ID and size this feed shares is a message this feed does not
        // carry, and the operator's fix is the same.
        let refused = EgressError::from(EncodeError::AnotherFeedsPayload {
            feed: "order-intent",
            type_id: 0x30,
            owner: 0x4450,
        });
        assert_eq!(refused.reason(), EgressErrorReason::NotCarriedByFeed);
    }
}
