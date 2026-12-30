use std::collections::{HashMap, HashSet};

use prometheus::{Histogram, IntCounter, IntCounterVec, IntGauge, IntGaugeVec, Registry};

use crate::buckets::{INGRESS_BATCH_SIZE_BUCKETS, LATENCY_BUCKETS};
use crate::labels::{AdapterErrorReason, ConnectFailureReason, ParseErrorReason, ReconnectReason};
use crate::opts::{histogram_opts, opts};

/// Metrics for the path from the upstream source into the publisher.
pub struct IngressMetrics {
    messages_total: IntCounterVec,
    bytes_total: IntCounter,
    duplicates_total: IntCounter,
    late_identities_total: IntCounter,
    claims_lost_to_newer_generation_total: IntCounter,
    parse_errors_total: IntCounterVec,
    connection_state: IntGaugeVec,
    reconnects_total: IntCounterVec,
    connect_failures_total: IntCounterVec,
    adapter_errors_total: IntCounterVec,
    rate_limited_total: IntCounter,
    queue_depth: IntGauge,
    batch_size: Histogram,
    queue_wait_seconds: Histogram,
    record_waits_total: IntCounterVec,
    message_types: HashSet<String>,
}

/// The bucket every message type the publisher did not declare is counted
/// under. See [`IngressMetrics::message`].
const OTHER_MESSAGE_TYPE: &str = "other";

impl IngressMetrics {
    pub(crate) fn new(
        registry: &Registry,
        labels: &HashMap<String, String>,
        connections: &[&str],
        message_types: &[&str],
    ) -> Self {
        let messages_total = IntCounterVec::new(
            opts(
                "dz_publisher_ingress_messages_total",
                "Upstream messages received, by the upstream source's own message_type vocabulary \
                 and by connection. Only the message types the publisher declared are counted \
                 under their own name; anything else falls to `other`.",
                labels,
            ),
            &["message_type", "connection"],
        )
        .expect("static metric definition");
        registry
            .register(Box::new(messages_total.clone()))
            .expect("static metric registration");
        // Pre-created over both declared sets, `other` included: a series
        // that only appears once something unexpected arrives is one
        // nobody has a panel for.
        //
        // Only `message_type` is enforced on record, and the asymmetry is
        // deliberate. It is the upstream source's vocabulary, so an
        // unexpected value is ordinary and unbounded. A `connection` name
        // is the publisher author's own, so an undeclared one is a typo in
        // their config rather than data they do not control - and there
        // the series naming the mistake is worth more than one folded into
        // a bucket, which would hide it.
        for connection in connections {
            for message_type in message_types
                .iter()
                .copied()
                .chain(std::iter::once(OTHER_MESSAGE_TYPE))
            {
                messages_total.with_label_values(&[message_type, connection]);
            }
        }

        let bytes_total = IntCounter::with_opts(opts(
            "dz_publisher_ingress_bytes_total",
            "Bytes received from the upstream source.",
            labels,
        ))
        .expect("static metric definition");
        registry
            .register(Box::new(bytes_total.clone()))
            .expect("static metric registration");

        let duplicates_total = IntCounter::with_opts(opts(
            "dz_publisher_ingress_duplicates_total",
            "Ingress messages discarded as duplicates of an already-published message. With several \
             connections taking first-copy-wins, every copy after the first is discarded, so the ratio \
             of this to published messages is the health signal for that redundancy: it should track \
             close to one less than the connection count (three connections give a ratio of two), and a \
             fall toward zero means the redundancy has silently stopped doing anything.",
            labels,
        ))
        .expect("static metric definition");
        registry
            .register(Box::new(duplicates_total.clone()))
            .expect("static metric registration");

        let late_identities_total = IntCounter::with_opts(opts(
            "dz_publisher_ingress_late_identities_total",
            "Point events dropped as late: their identity, such as a trade ID, fell below the \
             bottom of their instrument's dedupe window, so it could no longer be told from a \
             copy already published. A proposed addition to the normative set, not yet in the \
             governing playbook. Dropped rather than published again, because a point event \
             published twice is double-counted downstream. Above zero, one connection is lagging \
             another by more than the window on a busy instrument. Always 0 for a publisher that \
             maps every payload inline.",
            labels,
        ))
        .expect("static metric definition");
        registry
            .register(Box::new(late_identities_total.clone()))
            .expect("static metric registration");

        let claims_lost_to_newer_generation_total = IntCounter::with_opts(opts(
            "dz_publisher_ingress_claims_lost_to_newer_generation_total",
            "Claims a decoder lost to a key from a newer counter generation, on a counter that \
             did not fall, so it did not adopt that generation. A proposed addition to the \
             normative set, not yet in the governing playbook. A few around an upstream counter \
             restart are late copies from before it, dropped as they should be. A steady rate is \
             a decoder stuck a generation behind, delivering nothing for an instrument the \
             others still publish. Always 0 for a publisher that maps every payload inline.",
            labels,
        ))
        .expect("static metric definition");
        registry
            .register(Box::new(claims_lost_to_newer_generation_total.clone()))
            .expect("static metric registration");

        let parse_errors_total = IntCounterVec::new(
            opts(
                "dz_publisher_ingress_parse_errors_total",
                "Ingress messages that failed to parse, by reason.",
                labels,
            ),
            &["reason"],
        )
        .expect("static metric definition");
        registry
            .register(Box::new(parse_errors_total.clone()))
            .expect("static metric registration");
        // `reason` is a closed enum: pre-create every child so the family
        // exists at 0 from startup rather than appearing only after the
        // first parse error.
        for reason in ParseErrorReason::ALL {
            parse_errors_total.with_label_values(&[reason.as_str()]);
        }

        let connection_state = IntGaugeVec::new(
            opts(
                "dz_publisher_ingress_connection_state",
                "Whether an ingress connection is currently connected: 1 connected, 0 not.",
                labels,
            ),
            &["connection"],
        )
        .expect("static metric definition");
        registry
            .register(Box::new(connection_state.clone()))
            .expect("static metric registration");
        // Pre-created at 0 for every declared connection. This family is
        // the one an operator alerts on with `== 0`, and a publisher whose
        // upstream never came up at startup would otherwise never create
        // the series at all - so the alert would stay silent in exactly
        // the case it exists for.
        for connection in connections {
            connection_state.with_label_values(&[connection]);
        }

        let reconnects_total = IntCounterVec::new(
            opts(
                "dz_publisher_ingress_reconnects_total",
                "Ingress reconnects, by reason.",
                labels,
            ),
            &["reason"],
        )
        .expect("static metric definition");
        registry
            .register(Box::new(reconnects_total.clone()))
            .expect("static metric registration");
        // `reason` is a closed enum: pre-create every child so the family
        // exists at 0 from startup rather than appearing only after the
        // first reconnect.
        for reason in ReconnectReason::ALL {
            reconnects_total.with_label_values(&[reason.as_str()]);
        }

        let connect_failures_total = IntCounterVec::new(
            opts(
                "dz_publisher_ingress_connect_failures_total",
                "Ingress connect attempts that never produced a connection, by reason. A proposed \
                 addition to the normative set, not yet in the governing playbook: the four \
                 reasons `dz_publisher_ingress_reconnects_total` counts by all describe a session \
                 that existed and then stopped, so a refused connect, a host that did not \
                 resolve, a failed TLS negotiation and a rejected handshake are counted nowhere \
                 and only `dz_publisher_ingress_connection_state` staying at 0 says the upstream \
                 is down - never why.",
                labels,
            ),
            &["reason"],
        )
        .expect("static metric definition");
        registry
            .register(Box::new(connect_failures_total.clone()))
            .expect("static metric registration");
        // `reason` is a closed enum: pre-create every child so the family
        // exists at 0 from startup. Sharper here than elsewhere - a
        // publisher whose upstream never came up at all is the case this
        // family exists for, and it is exactly the case in which nothing
        // would ever touch the series.
        for reason in ConnectFailureReason::ALL {
            connect_failures_total.with_label_values(&[reason.as_str()]);
        }

        let adapter_errors_total = IntCounterVec::new(
            opts(
                "dz_publisher_ingress_adapter_errors_total",
                "Times an adapter method failed when the driver called it, by reason. A proposed \
                 addition to the normative set, not yet in the governing playbook: an adapter \
                 that cannot answer a connect - a subscription it could not compose, a credential \
                 it could not read yet - is retried under the reconnect backoff and fits no \
                 existing family, being neither a parse error (no payload was read) nor a \
                 reconnect (the connection is torn down before it was ever subscribed).",
                labels,
            ),
            &["reason"],
        )
        .expect("static metric definition");
        registry
            .register(Box::new(adapter_errors_total.clone()))
            .expect("static metric registration");
        // `reason` is a closed enum: pre-create every child so the family
        // exists at 0 from startup rather than appearing only after the
        // first adapter failure.
        for reason in AdapterErrorReason::ALL {
            adapter_errors_total.with_label_values(&[reason.as_str()]);
        }

        let rate_limited_total = IntCounter::with_opts(opts(
            "dz_publisher_ingress_rate_limited_total",
            "Times the upstream source rate-limited this publisher's ingress connection.",
            labels,
        ))
        .expect("static metric definition");
        registry
            .register(Box::new(rate_limited_total.clone()))
            .expect("static metric registration");

        // Both exist from startup, at zero, whichever input model the
        // publisher runs: an unlabelled family is its own one series, and an
        // inline publisher, which has no queue, leaves them there.
        let queue_depth = IntGauge::with_opts(opts(
            "dz_publisher_ingress_queue_depth",
            "Decoded events waiting between the connections and the publisher loop, sampled each \
             time the loop drains a batch. Counts every item on the queue, a connection's \
             disconnect marker included, since each takes a slot. A proposed addition to the normative set, not yet in \
             the governing playbook: a publisher that decodes on its connections' own threads \
             has a queue the loop drains, and a queue that stays near full is a loop that cannot \
             keep up - the state in which its connections stop reading. Always 0 for a publisher \
             that maps every payload inline, which has no queue.",
            labels,
        ))
        .expect("static metric definition");
        registry
            .register(Box::new(queue_depth.clone()))
            .expect("static metric registration");

        let batch_size = Histogram::with_opts(histogram_opts(
            "dz_publisher_ingress_batch_size",
            "Decoded events the publisher loop drained in one batch, each sent with one flush. \
             Counts every item the batch took, a connection's disconnect marker included, since \
             each takes one of the batch's places. A proposed addition to the normative set, not yet in the governing playbook: with the \
             queue depth it says whether the loop drains as events arrive, in batches of one, or \
             falls behind and drains full ones. Empty for a publisher that maps every payload \
             inline.",
            labels,
            INGRESS_BATCH_SIZE_BUCKETS,
        ))
        .expect("static metric definition");
        registry
            .register(Box::new(batch_size.clone()))
            .expect("static metric registration");

        let queue_wait_seconds = Histogram::with_opts(histogram_opts(
            "dz_publisher_ingress_queue_wait_seconds",
            "Seconds from a payload's receipt on its connection to the moment the publisher \
             loop took one of its decoded events off the queue, observed once per event \
             dequeued. A connection's disconnect marker comes from no payload, so it has no wait \
             and is not observed. A proposed addition to the normative set, not yet in the governing \
             playbook: under the threaded input model `recv_to_send` includes the queue, and \
             this is the part of it the queue accounts for. Exists only for a publisher whose \
             venue decodes on its connections' threads; a publisher that maps every payload \
             inline has no queue and leaves it empty.",
            labels,
            LATENCY_BUCKETS,
        ))
        .expect("static metric definition");
        registry
            .register(Box::new(queue_wait_seconds.clone()))
            .expect("static metric registration");

        let record_waits_total = IntCounterVec::new(
            opts(
                "dz_publisher_ingress_record_waits_total",
                "Times a connection stopped receiving because its venue records in flight, pushed \
                 by its decoder and not yet applied by the publisher loop, reached the bound, by \
                 connection. A proposed addition to the normative set, not yet in the governing \
                 playbook: a venue record names a slot of the venue's own storage, so the bound \
                 keeps that storage a fixed size, and a connection at it waits as it waits on a \
                 full queue. A steady rate is a loop that cannot keep up with that connection. \
                 Always 0 for a publisher whose venue pushes no record.",
                labels,
            ),
            &["connection"],
        )
        .expect("static metric definition");
        registry
            .register(Box::new(record_waits_total.clone()))
            .expect("static metric registration");
        // Pre-created at 0 for every declared connection, as
        // `connection_state` is: a rate over a series that appears only at
        // its first wait misses that wait.
        for connection in connections {
            record_waits_total.with_label_values(&[connection]);
        }

        Self {
            messages_total,
            bytes_total,
            duplicates_total,
            late_identities_total,
            claims_lost_to_newer_generation_total,
            parse_errors_total,
            connection_state,
            reconnects_total,
            connect_failures_total,
            adapter_errors_total,
            rate_limited_total,
            queue_depth,
            batch_size,
            queue_wait_seconds,
            record_waits_total,
            message_types: message_types.iter().map(|t| (*t).to_string()).collect(),
        }
    }

    /// Records one ingress message. `message_type` is the upstream source's
    /// own vocabulary, not a taxonomy this crate owns.
    /// A `message_type` the publisher did not declare is counted under
    /// `other` rather than creating a series of its own.
    ///
    /// The label is the upstream source's vocabulary, so this crate cannot
    /// enumerate it - but it also cannot leave it open. Many upstream APIs
    /// name a message after the subscription that carried it, so the
    /// natural call passes something like `trades.BTC-PERP`, which is one
    /// series per instrument on the highest-frequency path in the crate.
    /// That is the cardinality this crate refuses elsewhere by not
    /// offering an `instrument_id` parameter at all; declaring the set
    /// closes the same door here.
    pub fn message(&self, message_type: &str, connection: &str) {
        let message_type = if self.message_types.contains(message_type) {
            message_type
        } else {
            OTHER_MESSAGE_TYPE
        };
        self.messages_total
            .with_label_values(&[message_type, connection])
            .inc();
    }

    /// Records ingress bytes received.
    pub fn bytes(&self, n: u64) {
        self.bytes_total.inc_by(n);
    }

    /// Records one ingress message discarded as a duplicate.
    pub fn duplicate(&self) {
        self.duplicates_total.inc();
    }

    /// Records one point event dropped as late, below its instrument's dedupe
    /// window. Counts the family this crate proposes rather than one the
    /// playbook carries.
    pub fn late_identity(&self) {
        self.late_identities_total.inc();
    }

    /// Records one claim a decoder lost to a newer counter generation it did
    /// not adopt. Counts the family this crate proposes rather than one the
    /// playbook carries.
    pub fn claim_lost_to_newer_generation(&self) {
        self.claims_lost_to_newer_generation_total.inc();
    }

    /// Records one ingress parse error.
    pub fn parse_error(&self, reason: ParseErrorReason) {
        self.parse_errors_total
            .with_label_values(&[reason.as_str()])
            .inc();
    }

    /// Sets whether `connection` is currently connected.
    pub fn set_connection_state(&self, connection: &str, connected: bool) {
        self.connection_state
            .with_label_values(&[connection])
            .set(i64::from(connected));
    }

    /// Records one ingress reconnect.
    pub fn reconnect(&self, reason: ReconnectReason) {
        self.reconnects_total
            .with_label_values(&[reason.as_str()])
            .inc();
    }

    /// Records one connect attempt that never produced a connection.
    ///
    /// Not a reconnect: nothing was established, so nothing ended, and
    /// [`Self::reconnect`] would be counting a session that never existed.
    /// This is the counterpart to `connection_state` staying at 0 - the gauge
    /// says the upstream is down, this says why.
    ///
    /// Counts the family this crate proposes rather than one the playbook
    /// carries; see [`ConnectFailureReason`].
    pub fn connect_failure(&self, reason: ConnectFailureReason) {
        self.connect_failures_total
            .with_label_values(&[reason.as_str()])
            .inc();
    }

    /// Records one adapter method failure.
    ///
    /// Counts the family this crate proposes rather than one the playbook
    /// carries; see [`AdapterErrorReason`].
    pub fn adapter_error(&self, reason: AdapterErrorReason) {
        self.adapter_errors_total
            .with_label_values(&[reason.as_str()])
            .inc();
    }

    /// Records one instance of the upstream source rate-limiting ingress.
    pub fn rate_limited(&self) {
        self.rate_limited_total.inc();
    }

    /// Sets how many decoded events are waiting for the publisher loop.
    ///
    /// Sampled by a publisher running the threaded input model, each time its
    /// loop drains a batch. `depth` is every item on the queue, a
    /// connection's disconnect marker included, since each takes a slot. Counts the family this crate proposes rather than
    /// one the playbook carries.
    pub fn set_queue_depth(&self, depth: usize) {
        self.queue_depth
            .set(i64::try_from(depth).unwrap_or(i64::MAX));
    }

    /// Records one batch the publisher loop drained, of `size` events.
    ///
    /// `size` is every item the batch took, a connection's disconnect marker
    /// included, since each takes one of the batch's places.
    ///
    /// Counts the family this crate proposes rather than one the playbook
    /// carries.
    pub fn batch(&self, size: usize) {
        // An event count, exact in an `f64` far past any batch.
        #[allow(clippy::cast_precision_loss)]
        self.batch_size.observe(size as f64);
    }

    /// Records how long one decoded event waited between its payload's
    /// receipt and the loop taking it off the queue.
    ///
    /// Observed by a publisher running the threaded input model, once per
    /// event dequeued. A connection's disconnect marker comes from no
    /// payload, so it has no wait and is not observed. Counts the family this crate proposes rather than one
    /// the playbook carries.
    pub fn observe_queue_wait(&self, seconds: f64) {
        self.queue_wait_seconds.observe(seconds);
    }

    /// Records one wait by `connection` at the bound on its venue records in
    /// flight: it stopped receiving until the loop applied some.
    ///
    /// Counted by a publisher running the threaded input model, once per
    /// wait rather than per wake. Counts the family this crate proposes
    /// rather than one the playbook carries.
    pub fn record_wait(&self, connection: &str) {
        self.record_waits_total
            .with_label_values(&[connection])
            .inc();
    }
}
