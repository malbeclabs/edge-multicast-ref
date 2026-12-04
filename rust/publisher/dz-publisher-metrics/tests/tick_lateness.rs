//! The README's rule for `dz_publisher_tick_lateness_seconds`, evaluated
//! against this crate's own exposition.
//!
//! The rule is read off the README, so the test fails if the README's rule
//! does: a quantile, the bucket series it reads, and the threshold.

use dz_edge_core::PortRole;
use dz_publisher_metrics::{PublisherMetrics, PublisherMetricsConfig};

/// The README's rule: `(quantile, bucket series, threshold)`.
fn readme_rule() -> (f64, &'static str, f64) {
    let readme = include_str!("../README.md");
    let rule = readme
        .split("```promql")
        .skip(1)
        .filter_map(|rest| rest.split_once("```").map(|(block, _)| block.trim()))
        .find(|block| block.contains("dz_publisher_tick_lateness_seconds"))
        .expect("a PromQL rule for tick lateness in the README");
    let quantile = rule
        .strip_prefix("histogram_quantile(")
        .and_then(|rest| rest.split_once(','))
        .and_then(|(q, _)| q.trim().parse().ok())
        .unwrap_or_else(|| panic!("no quantile in {rule}"));
    let series = rule
        .split_once("rate(")
        .and_then(|(_, rest)| rest.split_once('['))
        .map(|(name, _)| name.trim())
        .unwrap_or_else(|| panic!("no rate(...) in {rule}"));
    let threshold = rule
        .rsplit_once('>')
        .and_then(|(_, t)| t.trim().parse().ok())
        .unwrap_or_else(|| panic!("no threshold in {rule}"));
    (quantile, series, threshold)
}

/// Prometheus's `histogram_quantile` over the cumulative buckets of `series`
/// in `rendered`: the bucket the rank falls in, interpolated linearly. A rate
/// over one exposition scales every bucket alike, so the counts stand in for
/// it.
fn histogram_quantile(quantile: f64, series: &str, rendered: &str) -> f64 {
    let mut buckets: Vec<(f64, f64)> = rendered
        .lines()
        .filter(|line| line.starts_with(&format!("{series}{{")))
        .map(|line| {
            let le = line
                .split_once("le=\"")
                .and_then(|(_, rest)| rest.split_once('"'))
                .map(|(le, _)| le)
                .expect("an le label");
            let bound = if le == "+Inf" {
                f64::INFINITY
            } else {
                le.parse().expect("a bound")
            };
            let count = line
                .rsplit(' ')
                .next()
                .and_then(|count| count.parse().ok())
                .expect("a count");
            (bound, count)
        })
        .collect();
    buckets.sort_by(|a, b| a.0.total_cmp(&b.0));
    let total = buckets.last().expect("buckets").1;
    let rank = quantile * total;
    let mut lower = (0.0, 0.0);
    for &(bound, count) in &buckets {
        if count >= rank {
            if bound.is_infinite() {
                return lower.0;
            }
            return lower.0 + (bound - lower.0) * (rank - lower.1) / (count - lower.1);
        }
        lower = (bound, count);
    }
    unreachable!("the +Inf bucket holds every observation")
}

#[test]
fn the_readme_rule_is_quiet_within_one_turn_and_fires_when_ticks_run_a_tick_late() {
    let (quantile, series, threshold) = readme_rule();
    assert_eq!(series, "dz_publisher_tick_lateness_seconds_bucket");
    let metrics = PublisherMetrics::new(&PublisherMetricsConfig {
        venue: "test-venue",
        source_ids: &[7],
        port_roles: &[PortRole::Mktdata],
        connections: &[],
        channels: &[],
        ingress_message_types: &[],
    });

    // A loop an input keeps a turn behind: every tick within two
    // milliseconds of when it was due.
    for _ in 0..1_000 {
        metrics.process().observe_tick_lateness(0.001_5);
    }
    let healthy = histogram_quantile(quantile, series, &metrics.render());
    assert!(
        healthy <= threshold,
        "a loop within one turn reads {healthy}, above {threshold}"
    );

    // Two ticks in a hundred start two ticks late.
    for _ in 0..20 {
        metrics.process().observe_tick_lateness(0.020);
    }
    let held = histogram_quantile(quantile, series, &metrics.render());
    assert!(
        held > threshold,
        "a loop losing ticks reads {held}, not above {threshold}"
    );
}
