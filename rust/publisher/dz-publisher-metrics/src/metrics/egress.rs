use std::collections::HashMap;

use dz_edge_core::PortRole;
use prometheus::{GaugeVec, HistogramVec, IntCounterVec, IntGaugeVec, Registry};

use crate::buckets::{
    messages_per_datagram_buckets, CANCELS_BY_CLIENT_ID_PER_DATAGRAM, INTENT_CANCELS_PER_DATAGRAM,
    ORDER_CANCELS_PER_DATAGRAM, ORDER_EXECUTES_PER_DATAGRAM, ORDER_MODIFIES_PER_DATAGRAM,
    ORDER_NEWS_PER_DATAGRAM, PERP_STATS_PER_DATAGRAM, QUOTES_PER_DATAGRAM,
    SNAPSHOT_ORDERS_PER_DATAGRAM, TRADES_PER_DATAGRAM,
};
use crate::labels::{channel_id_label, EgressErrorReason, EgressMessageType, SourceIdLabels};
use crate::opts::{histogram_opts, opts};
use crate::ChannelLabels;

/// Metrics for the path from the publisher onto the wire.
///
/// Every series here carries `port_role`. The two roles a channel may use
/// (`mktdata`/`refdata` and `snapshot`) are separate channel instances with
/// independent sequence series; do not aggregate across them.
///
/// The sequence and heartbeat gauges are per channel and carry `source_id`
/// per series; the five port-role families sum every channel's traffic and
/// carry it only as the process's constant label, when there is one. See
/// [`PublisherMetricsConfig::source_ids`](crate::PublisherMetricsConfig::source_ids).
pub struct EgressMetrics {
    datagrams_total: IntCounterVec,
    messages_total: IntCounterVec,
    bytes_total: IntCounterVec,
    errors_total: IntCounterVec,
    sequence_current: IntGaugeVec,
    heartbeat_last_sent_timestamp_seconds: GaugeVec,
    messages_per_datagram: HistogramVec,
    source_ids: SourceIdLabels,
}

impl EgressMetrics {
    /// `port_roles` is exactly the set of port roles this publisher
    /// operates. Only those roles get pre-created children on the
    /// port_role-labelled families below: a series for a role the
    /// publisher does not operate would assert a channel that does not
    /// exist.
    pub(crate) fn new(
        registry: &Registry,
        labels: &HashMap<String, String>,
        channel_labels: &HashMap<String, String>,
        port_roles: &[PortRole],
        channels: &[ChannelLabels<'_>],
        source_ids: SourceIdLabels,
    ) -> Self {
        let datagrams_total = IntCounterVec::new(
            opts(
                "dz_publisher_egress_datagrams_total",
                "Datagrams sent, by port role. The mktdata/refdata role and the snapshot role are \
                 separate channel instances; do not aggregate across them.",
                labels,
            ),
            &["port_role"],
        )
        .expect("static metric definition");
        registry
            .register(Box::new(datagrams_total.clone()))
            .expect("static metric registration");
        for port_role in port_roles {
            datagrams_total.with_label_values(&[port_role.as_str()]);
        }

        let messages_total = IntCounterVec::new(
            opts(
                "dz_publisher_egress_messages_total",
                "Messages sent, by port role and message type.",
                labels,
            ),
            &["port_role", "message_type"],
        )
        .expect("static metric definition");
        registry
            .register(Box::new(messages_total.clone()))
            .expect("static metric registration");
        // Outbound `message_type` is this feed family's own vocabulary, so
        // both dimensions are closed sets. Only pairs the specification
        // permits are pre-created: a quote on the refdata port is not a
        // series that can ever be written to.
        for port_role in port_roles {
            for message_type in EgressMessageType::ALL {
                if message_type.is_valid_on(*port_role) {
                    messages_total.with_label_values(&[port_role.as_str(), message_type.as_str()]);
                }
            }
        }

        let bytes_total = IntCounterVec::new(
            opts(
                "dz_publisher_egress_bytes_total",
                "Bytes sent, by port role.",
                labels,
            ),
            &["port_role"],
        )
        .expect("static metric definition");
        registry
            .register(Box::new(bytes_total.clone()))
            .expect("static metric registration");
        for port_role in port_roles {
            bytes_total.with_label_values(&[port_role.as_str()]);
        }

        let errors_total = IntCounterVec::new(
            opts(
                "dz_publisher_egress_errors_total",
                "Egress send failures, by port role and reason.",
                labels,
            ),
            &["port_role", "reason"],
        )
        .expect("static metric definition");
        registry
            .register(Box::new(errors_total.clone()))
            .expect("static metric registration");
        // `reason` is a closed enum; crossed with the supplied port roles,
        // both label dimensions here are closed sets known at construction.
        for port_role in port_roles {
            for reason in EgressErrorReason::ALL {
                errors_total.with_label_values(&[port_role.as_str(), reason.as_str()]);
            }
        }

        let sequence_current = IntGaugeVec::new(
            opts(
                "dz_publisher_egress_sequence_current",
                "Current outbound sequence number, by port role, feed and Channel ID. The \
                 mktdata/refdata role and the snapshot role are separate channel instances with \
                 independent sequence series, and so are a shard's two feeds when they share a \
                 Channel ID; do not aggregate across them.",
                channel_labels,
            ),
            &["source_id", "port_role", "feed", "channel_id"],
        )
        .expect("static metric definition");
        registry
            .register(Box::new(sequence_current.clone()))
            .expect("static metric registration");
        for port_role in port_roles {
            for channel in channels {
                sequence_current.with_label_values(&[
                    &*source_ids.get(channel.source_id),
                    port_role.as_str(),
                    channel.feed,
                    channel_id_label(channel.channel_id),
                ]);
            }
        }

        let heartbeat_last_sent_timestamp_seconds = GaugeVec::new(
            opts(
                "dz_publisher_egress_heartbeat_last_sent_timestamp_seconds",
                "Unix timestamp the last heartbeat was sent, by port role, feed and Channel ID. This is \
                 pre-created at 0, so guard any staleness rule on the process having run long \
                 enough to have sent one, for example `and on() dz_publisher_uptime_seconds > 60`; \
                 without that, `time() - this` is an age of decades from startup until the first \
                 heartbeat.",
                channel_labels,
            ),
            &["source_id", "port_role", "feed", "channel_id"],
        )
        .expect("static metric definition");
        registry
            .register(Box::new(heartbeat_last_sent_timestamp_seconds.clone()))
            .expect("static metric registration");
        // Gated the same way `messages_total` is, and for a sharper
        // reason: this gauge stays 0 on a role no heartbeat is permitted
        // on, so the staleness rule in its own HELP text would fire on
        // that series permanently. The uptime guard suppresses the startup
        // window; it cannot suppress a series that is never set.
        for port_role in port_roles {
            if !EgressMessageType::Heartbeat.is_valid_on(*port_role) {
                continue;
            }
            for channel in channels {
                heartbeat_last_sent_timestamp_seconds.with_label_values(&[
                    &*source_ids.get(channel.source_id),
                    port_role.as_str(),
                    channel.feed,
                    channel_id_label(channel.channel_id),
                ]);
            }
        }

        let messages_per_datagram = HistogramVec::new(
            histogram_opts(
                "dz_publisher_egress_messages_per_datagram",
                &format!(
                    "Messages in each datagram that left the host, by port role. A lost \
                     datagram is not observed. A full mktdata datagram holds \
                     {QUOTES_PER_DATAGRAM} quotes or {TRADES_PER_DATAGRAM} trades: \
                     le={QUOTES_PER_DATAGRAM} less le={q_less} is a full one of quotes, \
                     le={TRADES_PER_DATAGRAM} less le={t_less} a full one of trades. On \
                     market-by-order, a full mktdata datagram holds {ORDER_CANCELS_PER_DATAGRAM} \
                     order cancels or {ORDER_EXECUTES_PER_DATAGRAM} order executes, each with a \
                     bound of its own and one below it, and order adds as many as trades; a full \
                     snapshot datagram holds {SNAPSHOT_ORDERS_PER_DATAGRAM} snapshot orders, \
                     le={SNAPSHOT_ORDERS_PER_DATAGRAM} less le={s_less}. On order-intent, a full \
                     mktdata datagram holds {ORDER_NEWS_PER_DATAGRAM} order news, \
                     {ORDER_MODIFIES_PER_DATAGRAM} order modifies, \
                     {CANCELS_BY_CLIENT_ID_PER_DATAGRAM} cancels by client ID, or \
                     {INTENT_CANCELS_PER_DATAGRAM} cancels by order ID or schedule cancels, each \
                     with a bound of its own and one below it. On perp-stats, a full mktdata \
                     datagram holds {PERP_STATS_PER_DATAGRAM} perp stats, the order news' \
                     bound. A proposed addition to the normative set, not yet in the governing \
                     playbook: messages over datagrams gives only the mean, and only a \
                     distribution separates a feed that fills its datagrams from one that sends \
                     most of them nearly empty.",
                    q_less = QUOTES_PER_DATAGRAM - 1,
                    t_less = TRADES_PER_DATAGRAM - 1,
                    s_less = SNAPSHOT_ORDERS_PER_DATAGRAM - 1,
                ),
                labels,
                &messages_per_datagram_buckets(),
            ),
            &["port_role"],
        )
        .expect("static metric definition");
        registry
            .register(Box::new(messages_per_datagram.clone()))
            .expect("static metric registration");
        for port_role in port_roles {
            messages_per_datagram.with_label_values(&[port_role.as_str()]);
        }

        Self {
            datagrams_total,
            messages_total,
            bytes_total,
            errors_total,
            sequence_current,
            heartbeat_last_sent_timestamp_seconds,
            messages_per_datagram,
            source_ids,
        }
    }

    /// Records one datagram sent on `port_role`.
    pub fn datagram(&self, port_role: PortRole) {
        self.datagrams_total
            .with_label_values(&[port_role.as_str()])
            .inc();
    }

    /// Records one message sent on `port_role`.
    pub fn message(&self, port_role: PortRole, message_type: EgressMessageType) {
        self.messages_total
            .with_label_values(&[port_role.as_str(), message_type.as_str()])
            .inc();
    }

    /// Records bytes sent on `port_role`.
    pub fn bytes(&self, port_role: PortRole, n: u64) {
        self.bytes_total
            .with_label_values(&[port_role.as_str()])
            .inc_by(n);
    }

    /// Records one egress send failure on `port_role`.
    pub fn error(&self, port_role: PortRole, reason: EgressErrorReason) {
        self.errors_total
            .with_label_values(&[port_role.as_str(), reason.as_str()])
            .inc();
    }

    /// Sets the current outbound sequence number for `port_role`, `feed` and
    /// Channel ID, under the `Source ID` that channel stamps.
    ///
    /// `source_id` is the channel's, first because it is the outermost key: two
    /// matching engines may each publish on one `Channel ID`, and each is a
    /// channel instance with a sequence series of its own.
    ///
    /// `feed` is the codec's `Feed::NAME`. It is a label because a shard's two
    /// feeds may share a Channel ID, and each is a channel instance with a
    /// sequence series of its own.
    ///
    /// `Sequence Number` is a `u64` on the wire; a Prometheus gauge is
    /// `i64`. The saturating conversion lives here so the lossy step is
    /// done once, by the crate that owns the contract, rather than as an
    /// `as i64` at every call site. A publisher would have to send 9.2
    /// quintillion datagrams on one channel instance to reach the clamp.
    pub fn set_sequence(
        &self,
        source_id: u16,
        port_role: PortRole,
        feed: &str,
        channel_id: u8,
        seq: u64,
    ) {
        self.sequence_current
            .with_label_values(&[
                &*self.source_ids.get(source_id),
                port_role.as_str(),
                feed,
                channel_id_label(channel_id),
            ])
            .set(i64::try_from(seq).unwrap_or(i64::MAX));
    }

    /// Sets the Unix timestamp the last heartbeat was sent, for `port_role`,
    /// `feed` and Channel ID, under the `Source ID` that channel stamps.
    ///
    /// Carries `port_role` like every other series here: a channel instance
    /// is keyed on the destination port, so once a Channel ID heartbeats on
    /// two port roles, one label would fold both onto one gauge and hide
    /// the staler port's age behind the fresher one.
    pub fn set_heartbeat_last_sent(
        &self,
        source_id: u16,
        port_role: PortRole,
        feed: &str,
        channel_id: u8,
        unix_seconds: f64,
    ) {
        self.heartbeat_last_sent_timestamp_seconds
            .with_label_values(&[
                &*self.source_ids.get(source_id),
                port_role.as_str(),
                feed,
                channel_id_label(channel_id),
            ])
            .set(unix_seconds);
    }

    /// Records how many messages one datagram that left the host on
    /// `port_role` carried.
    ///
    /// Once per datagram that reached the wire: a datagram a sink lost, or one
    /// sent while the route is down, is not observed. Counts the family this
    /// crate proposes rather than one the playbook carries.
    pub fn messages_in_datagram(&self, port_role: PortRole, messages: u64) {
        // A message count, exact in an `f64`.
        #[allow(clippy::cast_precision_loss)]
        self.messages_per_datagram
            .with_label_values(&[port_role.as_str()])
            .observe(messages as f64);
    }
}
