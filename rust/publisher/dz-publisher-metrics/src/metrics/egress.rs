use std::collections::HashMap;

use dz_edge_core::PortRole;
use prometheus::{GaugeVec, HistogramVec, IntCounterVec, IntGaugeVec, Registry};

use super::DEPTH_FEEDS;
use crate::buckets::{
    messages_per_datagram_buckets, CANCELS_BY_CLIENT_ID_PER_DATAGRAM, INTENT_CANCELS_PER_DATAGRAM,
    ORDER_CANCELS_PER_DATAGRAM, ORDER_EXECUTES_PER_DATAGRAM, ORDER_MODIFIES_PER_DATAGRAM,
    ORDER_NEWS_PER_DATAGRAM, ORDER_REDUCES_PER_DATAGRAM, PERP_STATS_PER_DATAGRAM,
    QUOTES_PER_DATAGRAM, SNAPSHOT_ORDERS_PER_DATAGRAM, TRADES_PER_DATAGRAM,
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
///
/// `errors_total` and the send buffer gauge also carry `feed`, the codec's
/// `Feed::NAME`, because both are about one feed's sockets: a full buffer on
/// order-intent's mktdata port and one on market-by-order's are different
/// losses with different costs. Neither carries `source_id` per series: the
/// sockets are a feed block's, and the constant label is the process's.
///
/// The send buffer gauge carries `shard` as well. Each `[[feed]]` block opens
/// its own sockets with its own `send_buffer_bytes`, so two shards of one
/// feed can hold different sizes, and a gauge cannot be summed: without the
/// shard, the series would show whichever shard opened last. The errors
/// counter sums across shards, which is still a true count.
pub struct EgressMetrics {
    datagrams_total: IntCounterVec,
    messages_total: IntCounterVec,
    bytes_total: IntCounterVec,
    errors_total: IntCounterVec,
    send_buffer_bytes: IntGaugeVec,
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
                "Egress send failures, by port role, feed and reason. `feed` is a proposed \
                 addition to the normative label set: it says which feed's socket lost the \
                 datagram. Feeds of one specification on several shards share a series.",
                labels,
            ),
            &["port_role", "feed", "reason"],
        )
        .expect("static metric definition");
        registry
            .register(Box::new(errors_total.clone()))
            .expect("static metric registration");
        // `reason` is a closed enum, and the feeds and port roles are the
        // supplied ones, so every dimension is a closed set known at
        // construction. See `sockets` for which pairs.
        let sockets = sockets(port_roles, channels);
        for (port_role, feed) in &sockets {
            for reason in EgressErrorReason::ALL {
                errors_total.with_label_values(&[port_role.as_str(), feed, reason.as_str()]);
            }
        }

        // Pre-created at 0 on the same sockets, per shard, as every closed
        // family is. The runtime sets each one when it opens that socket,
        // which is before the endpoint binds, so a running publisher is never
        // scraped at 0.
        let send_buffer_bytes = IntGaugeVec::new(
            opts(
                "dz_publisher_egress_send_buffer_bytes",
                "A proposed addition to the normative set. The send buffer of each feed's \
                 socket per port role, in bytes, as `SO_SNDBUF` read back after the socket \
                 opened. On Linux that is twice the request, capped at twice \
                 `net.core.wmem_max`; below twice the `[[feed]] send_buffer_bytes` request \
                 means the host capped it. The sockets are non-blocking, so this is the burst \
                 a socket absorbs before `errors_total{reason=\"send_would_block\"}` counts \
                 a loss. `shard` is the `[[feed]]` block's shard: each block opens its own \
                 sockets with its own request.",
                labels,
            ),
            &["port_role", "feed", "shard"],
        )
        .expect("static metric definition");
        registry
            .register(Box::new(send_buffer_bytes.clone()))
            .expect("static metric registration");
        for (port_role, feed, shard) in shard_sockets(port_roles, channels) {
            send_buffer_bytes.with_label_values(&[port_role.as_str(), feed, shard]);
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
                     datagram is not observed. The bounds mark single-type capacity: a \
                     mktdata datagram of one message type is full at {QUOTES_PER_DATAGRAM} \
                     quotes, {TRADES_PER_DATAGRAM} trades or order adds, \
                     {ORDER_EXECUTES_PER_DATAGRAM} order executes, \
                     {ORDER_REDUCES_PER_DATAGRAM} order reductions or \
                     {ORDER_CANCELS_PER_DATAGRAM} order cancels, and a snapshot datagram at \
                     {SNAPSHOT_ORDERS_PER_DATAGRAM} snapshot orders. On order-intent, a mktdata \
                     datagram of one message type is full at {ORDER_NEWS_PER_DATAGRAM} order \
                     news, {ORDER_MODIFIES_PER_DATAGRAM} order modifies, \
                     {CANCELS_BY_CLIENT_ID_PER_DATAGRAM} cancels by client ID, or \
                     {INTENT_CANCELS_PER_DATAGRAM} cancels by order ID or schedule cancels. On \
                     perp-stats, a mktdata datagram is full at {PERP_STATS_PER_DATAGRAM} perp \
                     stats, the order news' bound. Each \
                     capacity N and N-1 are bounds, so le=N less le=N-1 counts the datagrams of \
                     exactly N messages. The series mixes every message type and every feed on \
                     the port role, so a datagram counted there need not be a full one of that \
                     type. A proposed addition to the normative set, not yet in the governing \
                     playbook: messages over datagrams gives only the mean, and only a \
                     distribution separates a feed that fills its datagrams from one that sends \
                     most of them nearly empty.",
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
            send_buffer_bytes,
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

    /// Records one egress send failure on `feed`'s `port_role` socket.
    ///
    /// `feed` is the codec's `Feed::NAME`.
    pub fn error(&self, port_role: PortRole, feed: &str, reason: EgressErrorReason) {
        self.errors_total
            .with_label_values(&[port_role.as_str(), feed, reason.as_str()])
            .inc();
    }

    /// Sets the send buffer of `feed`'s `port_role` socket on `shard`, in
    /// bytes, as the kernel reported it at the open.
    ///
    /// `shard` is the block's shard name, as in
    /// [`ChannelLabels::shard`](crate::ChannelLabels::shard).
    ///
    /// The read-back, never the request: the gap between the two is the
    /// reason the series exists. The conversion saturates, as
    /// [`Self::set_sequence`]'s does; no kernel holds an `i64` of buffer.
    pub fn set_send_buffer(&self, port_role: PortRole, feed: &str, shard: &str, bytes: usize) {
        self.send_buffer_bytes
            .with_label_values(&[port_role.as_str(), feed, shard])
            .set(i64::try_from(bytes).unwrap_or(i64::MAX));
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

/// Every feed's sockets, one per port role it carries: the supplied port roles
/// crossed with the distinct feeds of `channels`.
///
/// A feed with no snapshot port role gets no snapshot pair, because a series
/// for it would assert a socket that does not exist. Shards of one feed are
/// one pair, because the errors counter carries no shard: it sums them.
fn sockets<'a>(
    port_roles: &[PortRole],
    channels: &[ChannelLabels<'a>],
) -> Vec<(PortRole, &'a str)> {
    let mut sockets: Vec<(PortRole, &str)> = shard_sockets(port_roles, channels)
        .into_iter()
        .map(|(port_role, feed, _)| (port_role, feed))
        .collect();
    sockets.dedup();
    sockets
}

/// Every block's sockets: [`sockets`], once per shard that carries the feed.
fn shard_sockets<'a>(
    port_roles: &[PortRole],
    channels: &[ChannelLabels<'a>],
) -> Vec<(PortRole, &'a str, &'a str)> {
    let mut blocks: Vec<(&str, &str)> = channels
        .iter()
        .map(|channel| (channel.feed, channel.shard))
        .collect();
    blocks.sort_unstable();
    blocks.dedup();
    port_roles
        .iter()
        .flat_map(|&port_role| {
            blocks
                .iter()
                .filter(move |&&(feed, _)| {
                    port_role != PortRole::Snapshot || DEPTH_FEEDS.contains(&feed)
                })
                .map(move |&(feed, shard)| (port_role, feed, shard))
        })
        .collect()
}
