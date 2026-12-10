use std::collections::HashMap;

use prometheus::{Gauge, Histogram, IntCounter, IntCounterVec, IntGaugeVec, Registry};

use crate::buckets::TICK_LATENESS_BUCKETS;
use crate::labels::ExitReason;
use crate::opts::{histogram_opts, opts};

/// Process-level metrics: build identity, liveness, shutdown reason, how
/// late the tick runs, and whether the periodic snapshots keep their cycles.
pub struct ProcessMetrics {
    started: std::time::Instant,
    build_info: IntGaugeVec,
    uptime_seconds: Gauge,
    idle_guard_last_update_timestamp_seconds: Gauge,
    exit_reason_total: IntCounterVec,
    tick_lateness_seconds: Histogram,
    snapshot_schedule_overruns_total: IntCounter,
    snapshot_laps_late_total: IntCounter,
    snapshot_laps_held_total: IntCounter,
}

impl ProcessMetrics {
    pub(crate) fn new(registry: &Registry, labels: &HashMap<String, String>) -> Self {
        // Not pre-created: `version`, `commit`, and `toolchain` are values
        // the caller supplies, not a closed set known at construction. A
        // publisher registers this once at startup via `set_build_info`.
        let build_info = IntGaugeVec::new(
            opts(
                "dz_publisher_build_info",
                "Always 1. Build identity, in its labels: version, commit, toolchain.",
                labels,
            ),
            &["version", "commit", "toolchain"],
        )
        .expect("static metric definition");
        registry
            .register(Box::new(build_info.clone()))
            .expect("static metric registration");

        let uptime_seconds = Gauge::with_opts(opts(
            "dz_publisher_uptime_seconds",
            "Seconds since process start. Maintained by this crate and refreshed on every \
             scrape, so a staleness rule may rely on it as a guard.",
            labels,
        ))
        .expect("static metric definition");
        registry
            .register(Box::new(uptime_seconds.clone()))
            .expect("static metric registration");

        let idle_guard_last_update_timestamp_seconds = Gauge::with_opts(opts(
            "dz_publisher_idle_guard_last_update_timestamp_seconds",
            "Unix timestamp the idle guard last observed activity. Registered from startup and so 0 until the first is recorded; guard any staleness rule on `and on() dz_publisher_uptime_seconds > 60`, or `time() - this` reads as an age of decades before it has ever been set.",
            labels,
        ))
        .expect("static metric definition");
        registry
            .register(Box::new(idle_guard_last_update_timestamp_seconds.clone()))
            .expect("static metric registration");

        let exit_reason_total = IntCounterVec::new(
            opts(
                "dz_publisher_exit_reason_total",
                "Process exits, by reason.",
                labels,
            ),
            &["reason"],
        )
        .expect("static metric definition");
        registry
            .register(Box::new(exit_reason_total.clone()))
            .expect("static metric registration");
        // `reason` is a closed enum: pre-create every child so the family
        // exists at 0 from startup rather than appearing only after the
        // process has already exited once.
        for reason in ExitReason::ALL {
            exit_reason_total.with_label_values(&[reason.as_str()]);
        }

        // A process family: one tick per process, so it takes the constant
        // labels every process series takes and declares none of its own.
        let tick_lateness_seconds = Histogram::with_opts(histogram_opts(
            "dz_publisher_tick_lateness_seconds",
            "Seconds from the moment the publisher's tick was due to the moment its body \
             started, observed once per tick. A proposed addition to the normative set, not yet \
             in the governing playbook: the tick sends heartbeats, manifests, definitions and \
             snapshots, and an input that stays ready can delay it. Under the inline model it \
             stays within about a millisecond; a tail beyond that is an input holding the loop. \
             It measures the start only: the next tick is due one tick after the last body \
             ends, so a slow body lengthens the period and is not counted here.",
            labels,
            TICK_LATENESS_BUCKETS,
        ))
        .expect("static metric definition");
        registry
            .register(Box::new(tick_lateness_seconds.clone()))
            .expect("static metric registration");

        // Two process families for the periodic snapshot rotation, each a
        // count the runtime kept and printed before it had a series. Process
        // and not per channel: the budget the first measures is the whole
        // process's, and which channel a late lap was on is what the
        // per-channel pass gauge says.
        let snapshot_schedule_overruns_total = IntCounter::with_opts(opts(
            "dz_publisher_snapshot_schedule_overruns_total",
            "Ticks that spent the publisher's periodic snapshot budget with a snapshot still due \
             on a channel that could have sent it. A proposed addition to the normative set, not \
             yet in the governing playbook: the configured snapshot cycles, over the books they \
             carry, want more snapshot bytes per second than the budget allows, so channels lap \
             more slowly than their cycle states. Any steady rate is a shortfall; raise the \
             budget or lengthen a cycle.",
            labels,
        ))
        .expect("static metric definition");
        registry
            .register(Box::new(snapshot_schedule_overruns_total.clone()))
            .expect("static metric registration");

        let snapshot_laps_late_total = IntCounter::with_opts(opts(
            "dz_publisher_snapshot_laps_late_total",
            "Periodic snapshot laps a channel's own snapshot rate held back: an instrument fell \
             due while the channel was still sending or repaying an earlier snapshot, or had \
             already sent its rate's worth for the tick. A proposed addition to the normative set, not yet in the governing playbook: the \
             channel's snapshot rate cannot carry its books in its cycle. Raise that feed's rate \
             or lengthen its cycle.",
            labels,
        ))
        .expect("static metric definition");
        registry
            .register(Box::new(snapshot_laps_late_total.clone()))
            .expect("static metric registration");

        let snapshot_laps_held_total = IntCounter::with_opts(opts(
            "dz_publisher_snapshot_laps_held_total",
            "Periodic snapshot laps the publisher's snapshot budget held back past their cycle \
             for the deep groups other channels had in flight. A proposed addition to the \
             normative set, not yet in the governing playbook: the budget cannot take on a \
             channel's rate beside those groups. Raise the budget or lengthen a cycle.",
            labels,
        ))
        .expect("static metric definition");
        registry
            .register(Box::new(snapshot_laps_held_total.clone()))
            .expect("static metric registration");

        Self {
            started: std::time::Instant::now(),
            build_info,
            uptime_seconds,
            idle_guard_last_update_timestamp_seconds,
            exit_reason_total,
            tick_lateness_seconds,
            snapshot_schedule_overruns_total,
            snapshot_laps_late_total,
            snapshot_laps_held_total,
        }
    }

    /// Records build identity. Call once at startup; the value is always 1.
    pub fn set_build_info(&self, version: &str, commit: &str, toolchain: &str) {
        self.build_info
            .with_label_values(&[version, commit, toolchain])
            .set(1);
    }

    /// Brings `dz_publisher_uptime_seconds` up to date. Called on every
    /// render, so the gauge is correct at scrape time without a publisher
    /// having to run a ticker for it.
    pub(crate) fn refresh_uptime(&self) {
        self.uptime_seconds
            .set(self.started.elapsed().as_secs_f64());
    }

    /// Sets the Unix timestamp the idle guard last observed activity.
    pub fn set_idle_guard_last_update(&self, unix_seconds: f64) {
        self.idle_guard_last_update_timestamp_seconds
            .set(unix_seconds);
    }

    /// Records how late one tick body started: seconds from the moment it was
    /// due to the moment it began.
    ///
    /// Observed once per tick, in both input models. Counts the family this
    /// crate proposes rather than one the playbook carries.
    pub fn observe_tick_lateness(&self, seconds: f64) {
        self.tick_lateness_seconds.observe(seconds);
    }

    /// Records one tick that spent the periodic snapshot budget with a
    /// snapshot still due. Counts a family this crate proposes rather than
    /// one the playbook carries.
    pub fn snapshot_schedule_overrun(&self) {
        self.snapshot_schedule_overruns_total.inc();
    }

    /// Records `laps` periodic snapshot laps a channel's own snapshot rate
    /// held back. Counts a family this crate proposes rather than one the
    /// playbook carries.
    pub fn snapshot_laps_late(&self, laps: u64) {
        self.snapshot_laps_late_total.inc_by(laps);
    }

    /// Records `laps` periodic snapshot laps the snapshot budget held back
    /// for the groups other channels had in flight. Counts a family this
    /// crate proposes rather than one the playbook carries.
    pub fn snapshot_laps_held(&self, laps: u64) {
        self.snapshot_laps_held_total.inc_by(laps);
    }

    /// Records one process exit.
    pub fn exit(&self, reason: ExitReason) {
        self.exit_reason_total
            .with_label_values(&[reason.as_str()])
            .inc();
    }
}
