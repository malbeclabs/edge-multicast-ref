use std::collections::HashMap;

use prometheus::{GaugeVec, Registry};

use crate::labels::{channel_id_label, SourceIdLabels};
use crate::opts::opts;
use crate::ChannelLabels;

/// Per-channel liveness: when each Channel ID last carried a message the
/// upstream's activity put there, rather than one this publisher paced.
///
/// # A proposed addition to the normative set
///
/// The governing playbook carries `dz_publisher_idle_guard_last_update_timestamp_seconds`,
/// which is one gauge for the whole process: any message reaching any wire
/// refreshes it. That is the right shape for the guard it is named after — the
/// idle guard ends the process, and a guard that ended it over one channel
/// would restart every other channel this publisher carries. It is the wrong
/// shape for a question an operator asks about one channel, and a publisher
/// emitting several feeds has no other series that answers it: a channel whose
/// upstream has died keeps heartbeating, keeps republishing a `Valid` manifest,
/// and keeps its instruments in the published set, while its sibling's traffic
/// holds the process-wide gauge at *now*.
///
/// No existing family could hold it.
/// `dz_publisher_egress_heartbeat_last_sent_timestamp_seconds` is per Channel
/// ID and measures the opposite thing: a heartbeat is paced by this publisher,
/// so it is exactly what stays fresh on a dead channel.
/// `dz_publisher_egress_datagrams_total` counts those heartbeats too, and
/// carries no Channel ID. `dz_publisher_egress_sequence_current` advances on
/// every datagram for the same reason. And the process-wide gauge above cannot
/// grow a `channel_id` label without changing what the playbook's own series
/// means.
///
/// # No `port_role` label
///
/// The messages that set this gauge — a quote, a trade, a level update, a book
/// clear, an instrument reset — are `mktdata` messages and the specification
/// permits them nowhere else. A label whose only value is `mktdata` is not a
/// dimension of what is being measured, and pre-creating the other two roles
/// would publish a series nothing can ever write to while its `HELP` text asks
/// for a staleness rule against it.
/// `dz_publisher_egress_heartbeat_last_sent_timestamp_seconds` gates its own
/// pre-creation on the roles a heartbeat is permitted on to avoid exactly that.
/// The three `channel_id`-keyed reference-data gauges carry no `port_role`
/// either, so this is the majority shape for a per-channel series and not an
/// exception to one.
///
/// # The pre-created 0, and what it costs an alert
///
/// Every declared Channel ID gets a series at 0 from startup, because the
/// condition this family exists for includes *a channel that has published
/// nothing at all* and an alert cannot fire on a series that is absent. The
/// cost is that no `dz_publisher_uptime_seconds` guard can suppress that 0: the
/// distance between it and a real timestamp is the whole Unix epoch rather than
/// a function of uptime, so a staleness rule has to **exclude** the 0 series
/// and alert on them separately. The crate `README` carries both rules.
///
/// # How long each channel's snapshot pass took
///
/// `dz_publisher_snapshot_pass_seconds` is the second family here, also a
/// proposal: how long the last full pass of a depth channel's periodic
/// snapshot rotation took, from the first instrument it snapshotted to the
/// first of the next pass. Against the channel's configured snapshot cycle it
/// is how long a subscriber that lost sync on that channel waits for its book,
/// which the market-by-price specification bounds (Snapshot Stream, item 4:
/// one full pass within the cycle). No existing family could hold it: the
/// snapshot port's datagram counts say snapshots are leaving and nothing about
/// whether the set is covered in time. Pre-created at 0 for every depth
/// channel, which reads as *no pass has completed*: a top-of-book channel has
/// no snapshot role, so it gets no series.
///
/// Two more proposals go with it, so that one rule covers every channel and a
/// rotation that stops is seen:
///
/// - `dz_publisher_snapshot_cycle_seconds` is the channel's configured cycle,
///   so an alert compares the pass with it, `pass > 1.1 x cycle`, without the
///   cycle written into the rule by hand per channel.
/// - `dz_publisher_snapshot_last_pass_timestamp_seconds` is when the last
///   pass closed, and when the rotation was composed until one has. The pass
///   gauge only moves when a lap closes, so a rotation that stops keeps its
///   last value forever; the age of this one grows instead.
///
/// Both are pre-created at 0 for every depth channel, as the pass is: a cycle
/// of 0 is a channel with no rotation, which no rule should alert on.
pub struct ChannelMetrics {
    last_published_timestamp_seconds: GaugeVec,
    snapshot_pass_seconds: GaugeVec,
    snapshot_cycle_seconds: GaugeVec,
    snapshot_last_pass_timestamp_seconds: GaugeVec,
    source_ids: SourceIdLabels,
}

/// The feeds that carry a snapshot rotation, as the codec names them.
const DEPTH_FEEDS: [&str; 2] = ["market-by-price", "market-by-order"];

impl ChannelMetrics {
    /// `channels` is every `[[feed]]` block's channel this publisher sends on,
    /// so the gauge exists at 0 for each of them from startup rather than
    /// appearing only once a channel has published something — which is the
    /// case the series most exists for.
    ///
    /// `labels` are the per-channel constant labels: `source_id` is a variable
    /// label here, set per series.
    pub(crate) fn new(
        registry: &Registry,
        labels: &HashMap<String, String>,
        channels: &[ChannelLabels<'_>],
        source_ids: SourceIdLabels,
    ) -> Self {
        let last_published_timestamp_seconds = GaugeVec::new(
            opts(
                "dz_publisher_channel_last_published_timestamp_seconds",
                "A proposed addition to the normative set. Unix timestamp the upstream's activity \
                 last put a message on this Channel ID: a quote, a trade, a level update, a book \
                 clear or an instrument reset. Nothing this publisher paces itself sets it — \
                 heartbeats, instrument definitions, manifests and snapshots all go on being sent \
                 by a channel whose upstream has died, which is why they are excluded. \
                 Pre-created at 0, and that 0 is the whole Unix epoch away from a real timestamp, \
                 so no `dz_publisher_uptime_seconds` guard can suppress it: a staleness rule must \
                 exclude `== 0` and alert on those separately. A channel whose instruments are \
                 dormant is silent and healthy, so alert on this channel being far staler than \
                 the freshest non-zero channel of the same publisher rather than on `time() - \
                 this` alone.",
                labels,
            ),
            &["source_id", "feed", "channel_id"],
        )
        .expect("static metric definition");
        registry
            .register(Box::new(last_published_timestamp_seconds.clone()))
            .expect("static metric registration");
        for channel in channels {
            last_published_timestamp_seconds.with_label_values(&[
                &*source_ids.get(channel.source_id),
                channel.feed,
                channel_id_label(channel.channel_id),
            ]);
        }

        let depth_gauge = |name: &str, help: &str| {
            let gauge = GaugeVec::new(
                opts(name, help, labels),
                &["source_id", "feed", "channel_id"],
            )
            .expect("static metric definition");
            registry
                .register(Box::new(gauge.clone()))
                .expect("static metric registration");
            for channel in channels
                .iter()
                .filter(|channel| DEPTH_FEEDS.contains(&channel.feed))
            {
                gauge.with_label_values(&[
                    &*source_ids.get(channel.source_id),
                    channel.feed,
                    channel_id_label(channel.channel_id),
                ]);
            }
            gauge
        };
        let snapshot_pass_seconds = depth_gauge(
            "dz_publisher_snapshot_pass_seconds",
            "A proposed addition to the normative set. Seconds the last full pass of this depth \
             channel's periodic snapshot rotation took, from the first instrument it snapshotted \
             to the first of the next pass: how long a subscriber that lost sync on the channel \
             waits for its book. A pass is due within the channel's configured snapshot cycle, \
             give or take one 10 ms tick; alert on this above 1.1 x \
             dz_publisher_snapshot_cycle_seconds. It only moves when a pass closes, so pair it \
             with dz_publisher_snapshot_last_pass_timestamp_seconds to see a rotation that has \
             stopped. 0 until a pass has completed, and on a depth channel with no cycle.",
        );
        let snapshot_cycle_seconds = depth_gauge(
            "dz_publisher_snapshot_cycle_seconds",
            "A proposed addition to the normative set. The snapshot cycle this depth channel is \
             configured with, in seconds: the time one full pass of its periodic snapshot \
             rotation is due within. Set at startup, so one rule compares every channel's \
             dz_publisher_snapshot_pass_seconds with its own cycle. 0 on a depth channel with \
             no cycle, which runs no rotation.",
        );
        let snapshot_last_pass_timestamp_seconds = depth_gauge(
            "dz_publisher_snapshot_last_pass_timestamp_seconds",
            "A proposed addition to the normative set. Unix timestamp the last full pass of this \
             depth channel's periodic snapshot rotation closed, and the time the rotation was \
             composed until one has. A healthy rotation closes a pass every cycle, so its age \
             stays within dz_publisher_snapshot_cycle_seconds; a rotation that has stopped \
             leaves it to grow. Read the age against the sample's own scrape time, \
             timestamp(this) - this, rather than time() - this, which adds the scrape interval. \
             0 on a depth channel with no cycle.",
        );

        Self {
            last_published_timestamp_seconds,
            snapshot_pass_seconds,
            snapshot_cycle_seconds,
            snapshot_last_pass_timestamp_seconds,
            source_ids,
        }
    }

    /// Sets the Unix timestamp the upstream's activity last put a message on
    /// `feed`'s channel `channel_id`, under the `Source ID` that channel
    /// stamps.
    pub fn set_last_published(
        &self,
        source_id: u16,
        feed: &str,
        channel_id: u8,
        unix_seconds: f64,
    ) {
        self.last_published_timestamp_seconds
            .with_label_values(&[
                &*self.source_ids.get(source_id),
                feed,
                channel_id_label(channel_id),
            ])
            .set(unix_seconds);
    }

    /// Sets how long the last full snapshot pass of `feed`'s channel
    /// `channel_id` took, in seconds, under the `Source ID` that channel
    /// stamps. Sets a family this crate proposes rather than one the
    /// playbook carries.
    pub fn set_snapshot_pass(&self, source_id: u16, feed: &str, channel_id: u8, seconds: f64) {
        self.snapshot_pass_seconds
            .with_label_values(&[
                &*self.source_ids.get(source_id),
                feed,
                channel_id_label(channel_id),
            ])
            .set(seconds);
    }

    /// Sets the snapshot cycle `feed`'s channel `channel_id` is configured
    /// with, in seconds, under the `Source ID` that channel stamps. Sets a
    /// family this crate proposes rather than one the playbook carries.
    pub fn set_snapshot_cycle(&self, source_id: u16, feed: &str, channel_id: u8, seconds: f64) {
        self.snapshot_cycle_seconds
            .with_label_values(&[
                &*self.source_ids.get(source_id),
                feed,
                channel_id_label(channel_id),
            ])
            .set(seconds);
    }

    /// Sets the Unix timestamp the last full snapshot pass of `feed`'s
    /// channel `channel_id` closed, or its rotation was composed, under the
    /// `Source ID` that channel stamps. Sets a family this crate proposes
    /// rather than one the playbook carries.
    pub fn set_snapshot_last_pass(
        &self,
        source_id: u16,
        feed: &str,
        channel_id: u8,
        unix_seconds: f64,
    ) {
        self.snapshot_last_pass_timestamp_seconds
            .with_label_values(&[
                &*self.source_ids.get(source_id),
                feed,
                channel_id_label(channel_id),
            ])
            .set(unix_seconds);
    }
}
