//! `source_id` in a process that stamps one `Source ID`, and in one that
//! stamps several.
//!
//! One: a constant label on every series, and the exposition is what it was
//! before a process could hold two. Several: a label per series on the nine
//! per-channel families, so two engines on one `Channel ID` write two series,
//! and on no other family, because a per-connection, per-port-role or
//! per-process count sums every engine's traffic and no one `Source ID`
//! describes it.

use std::collections::BTreeMap;

use dz_edge_core::PortRole;
use dz_publisher_metrics::{ChannelLabels, PublisherMetrics, PublisherMetricsConfig};

const TOP_OF_BOOK: &str = "top-of-book";
const MARKET_BY_PRICE: &str = "market-by-price";

/// One sample: its family, its labels, its value.
struct Sample {
    family: String,
    labels: BTreeMap<String, String>,
    value: f64,
}

/// Every sample line of an exposition, parsed. Label values here hold no
/// comma, quote or brace, so a split is a parse.
fn samples(rendered: &str) -> Vec<Sample> {
    rendered
        .lines()
        .filter(|line| !line.starts_with('#') && !line.is_empty())
        .filter_map(|line| {
            let (series, value) = line.rsplit_once(' ')?;
            let (family, labels) = match series.split_once('{') {
                Some((family, rest)) => (family, rest.strip_suffix('}')?),
                None => (series, ""),
            };
            let labels = labels
                .split(',')
                .filter(|pair| !pair.is_empty())
                .filter_map(|pair| {
                    let (k, v) = pair.split_once('=')?;
                    Some((k.to_owned(), v.trim_matches('"').to_owned()))
                })
                .collect();
            Some(Sample {
                family: family.to_owned(),
                labels,
                value: value.parse().ok()?,
            })
        })
        .collect()
}

/// The samples of `family` whose labels include every pair in `selector`.
fn select<'a>(all: &'a [Sample], family: &str, selector: &[(&str, &str)]) -> Vec<&'a Sample> {
    all.iter()
        .filter(|sample| sample.family == family)
        .filter(|sample| {
            selector
                .iter()
                .all(|(k, v)| sample.labels.get(*k).map(String::as_str) == Some(*v))
        })
        .collect()
}

/// The value of the one sample of `family` matching `selector`.
fn value(all: &[Sample], family: &str, selector: &[(&str, &str)]) -> f64 {
    let matched = select(all, family, selector);
    assert_eq!(matched.len(), 1, "{family}{selector:?} is one series");
    matched[0].value
}

#[test]
fn two_source_ids_on_one_channel_id_are_two_series_and_process_families_carry_neither() {
    let metrics = PublisherMetrics::new(&PublisherMetricsConfig {
        venue: "test-venue",
        source_ids: &[32_768, 32_769],
        port_roles: &[PortRole::Mktdata, PortRole::Refdata],
        connections: &["primary"],
        channels: &[
            ChannelLabels {
                source_id: 32_768,
                feed: TOP_OF_BOOK,
                channel_id: 0,
                shard: "default",
            },
            ChannelLabels {
                source_id: 32_769,
                feed: TOP_OF_BOOK,
                channel_id: 0,
                shard: "default",
            },
        ],
        ingress_message_types: &[],
    });
    metrics
        .egress()
        .set_sequence(32_768, PortRole::Mktdata, TOP_OF_BOOK, 0, 41);
    metrics.refdata().set_manifest_seq(32_769, 0, 3);
    metrics.egress().datagram(PortRole::Mktdata);
    metrics.ingress().set_connection_state("primary", true);
    let all = samples(&metrics.render());

    // Two engines on `Channel ID` 0 are two channel instances, with a series
    // each, and setting one leaves the other where it was.
    let sequence = "dz_publisher_egress_sequence_current";
    let instance = [
        ("port_role", "mktdata"),
        ("feed", TOP_OF_BOOK),
        ("channel_id", "0"),
    ];
    assert_eq!(select(&all, sequence, &instance).len(), 2);
    let engine = |id| [instance[0], instance[1], instance[2], ("source_id", id)];
    assert_eq!(value(&all, sequence, &engine("32768")), 41.0);
    assert_eq!(value(&all, sequence, &engine("32769")), 0.0);

    // The same for a shard's published set.
    let manifest = "dz_publisher_refdata_manifest_seq";
    assert_eq!(select(&all, manifest, &[("channel_id", "0")]).len(), 2);
    let set = |id| [("channel_id", "0"), ("source_id", id)];
    assert_eq!(value(&all, manifest, &set("32768")), 0.0);
    assert_eq!(value(&all, manifest, &set("32769")), 3.0);

    // Every other grain sums both engines, and carries neither.
    for family in [
        "dz_publisher_ingress_connection_state",
        "dz_publisher_egress_datagrams_total",
        "dz_publisher_uptime_seconds",
    ] {
        let rendered = select(&all, family, &[]);
        assert!(!rendered.is_empty(), "{family} renders");
        for sample in rendered {
            assert!(
                !sample.labels.contains_key("source_id"),
                "{family} carries {:?}",
                sample.labels
            );
            assert_eq!(
                sample.labels.get("venue").map(String::as_str),
                Some("test-venue")
            );
        }
    }
}

/// With one `Source ID`, every sample but uptime is the line `main` rendered
/// at 7b99f45 for the same configuration and the same setters, read from a
/// fixture captured there. Uptime is left out because it is the clock.
///
/// Two families differ from that capture, on purpose: `errors_total` gained
/// `feed`, and `send_buffer_bytes`, keyed on `port_role`, `feed` and `shard`,
/// is new. Their lines were re-captured with that change, and every other line
/// is still 7b99f45's.
#[test]
fn one_source_id_renders_as_before() {
    let channel = |feed, channel_id| ChannelLabels {
        source_id: 7,
        feed,
        channel_id,
        shard: "default",
    };
    let metrics = PublisherMetrics::new(&PublisherMetricsConfig {
        venue: "test-venue",
        source_ids: &[7],
        port_roles: &[PortRole::Mktdata, PortRole::Refdata, PortRole::Snapshot],
        connections: &["primary"],
        channels: &[
            channel(TOP_OF_BOOK, 0),
            channel(MARKET_BY_PRICE, 0),
            channel(TOP_OF_BOOK, 1),
        ],
        ingress_message_types: &["trade"],
    });
    metrics
        .egress()
        .set_sequence(7, PortRole::Mktdata, TOP_OF_BOOK, 0, 5);
    metrics.egress().set_heartbeat_last_sent(
        7,
        PortRole::Mktdata,
        MARKET_BY_PRICE,
        0,
        1_700_000_000.0,
    );
    metrics
        .channel()
        .set_last_published(7, TOP_OF_BOOK, 1, 1_700_000_100.0);
    metrics.refdata().set_manifest_seq(7, 0, 3);
    metrics.refdata().set_manifest_valid(7, 1, true);
    metrics.refdata().set_instruments_current(7, 0, 4);

    let rendered = metrics.render();
    let lines: Vec<&str> = rendered
        .lines()
        .filter(|line| {
            !line.starts_with('#')
                && !line.is_empty()
                && !line.starts_with("dz_publisher_uptime_seconds")
        })
        .collect();
    let expected: Vec<&str> = include_str!("fixtures/one-source-id.prom")
        .lines()
        .collect();
    assert_eq!(lines, expected);
}
