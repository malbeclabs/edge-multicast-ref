//! Every family whose labels are entirely a closed set (an enum, or the
//! port roles a publisher was constructed with) must render at 0 the
//! instant `PublisherMetrics::new` returns, before anything has been
//! recorded. A dashboard panel or a `== 0` alert on one of these series
//! must see an actual zero, not "no data" - and an operator must be able
//! to tell "this publisher has sent nothing yet" from "this publisher
//! does not implement this metric".
//!
//! Families whose labels are open-ended (the upstream source's own
//! `message_type` vocabulary, a deployment-chosen `connection` or
//! `channel_id`, or caller-supplied `build_info` values) are the
//! deliberate opposite: they must stay absent until first touched, so
//! their absence keeps meaning something.

use std::collections::BTreeMap;

use dz_edge_core::PortRole;
use dz_publisher_metrics::{PublisherMetrics, PublisherMetricsConfig};

/// Finds the sample line for `metric` (an exact family name, or a
/// histogram sub-series such as `..._count`) carrying every label in
/// `labels`, regardless of the order Prometheus renders labels in.
fn find_sample<'a>(rendered: &'a str, metric: &str, labels: &[(&str, &str)]) -> &'a str {
    rendered
        .lines()
        .find(|line| {
            line.strip_prefix(metric)
                .is_some_and(|rest| rest.starts_with('{'))
                && labels
                    .iter()
                    .all(|(k, v)| line.contains(&format!("{k}=\"{v}\"")))
        })
        .unwrap_or_else(|| {
            panic!("no sample line for {metric} with labels {labels:?} in:\n{rendered}")
        })
}

fn assert_zero(rendered: &str, metric: &str, labels: &[(&str, &str)]) {
    let line = find_sample(rendered, metric, labels);
    assert!(
        line.ends_with(" 0"),
        "expected {metric}{labels:?} to render 0 at construction, got: {line}"
    );
}

#[test]
fn every_closed_label_family_renders_zero_at_construction() {
    let metrics = PublisherMetrics::new(&PublisherMetricsConfig {
        venue: "test-venue",
        source_ids: &[1],
        port_roles: &[PortRole::Mktdata, PortRole::Refdata],
        connections: &[],
        channels: &[dz_publisher_metrics::ChannelLabels {
            source_id: 1,
            feed: "top-of-book",
            channel_id: 0,
            shard: "default",
        }],
        ingress_message_types: &[],
    });
    let rendered = metrics.render();

    for reason in ["schema", "unknown_field", "malformed", "truncated"] {
        assert_zero(
            &rendered,
            "dz_publisher_ingress_parse_errors_total",
            &[("reason", reason)],
        );
    }

    for reason in ["timeout", "remote_close", "rate_limit", "auth_expired"] {
        assert_zero(
            &rendered,
            "dz_publisher_ingress_reconnects_total",
            &[("reason", reason)],
        );
    }

    for reason in [
        "refused",
        "unresolved",
        "tls",
        "timeout",
        "unauthorized",
        "rate_limit",
        "rejected",
    ] {
        assert_zero(
            &rendered,
            "dz_publisher_ingress_connect_failures_total",
            &[("reason", reason)],
        );
    }

    for reason in ["not_ready", "unknown_instrument", "internal"] {
        assert_zero(
            &rendered,
            "dz_publisher_ingress_adapter_errors_total",
            &[("reason", reason)],
        );
    }

    for reason in [
        "unknown_instrument",
        "inexact_contract",
        "too_precise",
        "malformed",
        "overflow",
        "zero_quantity",
    ] {
        assert_zero(
            &rendered,
            "dz_publisher_lowering_refusals_total",
            &[("reason", reason)],
        );
    }

    for kind in [
        "missing_level",
        "crossed_book",
        "snapshot_mismatch",
        "sequence_gap",
    ] {
        assert_zero(
            &rendered,
            "dz_publisher_book_inconsistency_total",
            &[("kind", kind)],
        );
    }

    for outcome in ["success", "failed"] {
        assert_zero(
            &rendered,
            "dz_publisher_book_recovery_total",
            &[("outcome", outcome)],
        );
    }

    for reason in ["timeout", "rate_limit", "schema", "unavailable", "config"] {
        assert_zero(
            &rendered,
            "dz_publisher_refdata_load_errors_total",
            &[("reason", reason)],
        );
    }

    for reason in ["idle_guard", "consistency_guard", "signal", "panic"] {
        assert_zero(
            &rendered,
            "dz_publisher_exit_reason_total",
            &[("reason", reason)],
        );
    }

    for port_role in ["mktdata", "refdata"] {
        assert_zero(
            &rendered,
            "dz_publisher_egress_datagrams_total",
            &[("port_role", port_role)],
        );
        assert_zero(
            &rendered,
            "dz_publisher_egress_bytes_total",
            &[("port_role", port_role)],
        );
        for reason in [
            "mtu_exceeded",
            "send_would_block",
            "socket_error",
            "not_registered",
            "wrong_port_role",
            "not_carried_by_feed",
            "malformed_message",
        ] {
            assert_zero(
                &rendered,
                "dz_publisher_egress_errors_total",
                &[
                    ("port_role", port_role),
                    ("feed", "top-of-book"),
                    ("reason", reason),
                ],
            );
        }
        assert_zero(
            &rendered,
            "dz_publisher_egress_send_buffer_bytes",
            &[("port_role", port_role), ("feed", "top-of-book")],
        );
    }

    for timestamp_kind in [
        "exchange_recv",
        "matching_engine",
        "gateway_send",
        "block_time",
    ] {
        assert_zero(
            &rendered,
            "dz_publisher_venue_to_recv_latency_seconds_count",
            &[("timestamp_kind", timestamp_kind)],
        );
    }

    for event_kind in ["book_update", "trade"] {
        assert_zero(
            &rendered,
            "dz_publisher_recv_to_send_latency_seconds_count",
            &[("event_kind", event_kind)],
        );
    }
}

#[test]
fn egress_datagrams_total_only_covers_the_supplied_port_roles() {
    let metrics = PublisherMetrics::new(&PublisherMetricsConfig {
        venue: "test-venue",
        source_ids: &[1],
        port_roles: &[PortRole::Mktdata, PortRole::Refdata],
        connections: &[],
        channels: &[],
        ingress_message_types: &[],
    });
    let rendered = metrics.render();

    for port_role in ["mktdata", "refdata"] {
        assert_zero(
            &rendered,
            "dz_publisher_egress_datagrams_total",
            &[("port_role", port_role)],
        );
    }

    let has_snapshot = rendered.lines().any(|line| {
        line.starts_with("dz_publisher_egress_datagrams_total{")
            && line.contains("port_role=\"snapshot\"")
    });
    assert!(
        !has_snapshot,
        "snapshot was not supplied to PublisherMetrics::new and must not appear:\n{rendered}"
    );
}

#[test]
fn the_only_open_label_family_is_absent_until_touched_then_present() {
    // Everything else the config makes knowable. What is left is the build
    // labels, which only the caller can supply.
    const NAME: &str = "dz_publisher_build_info";

    let metrics = PublisherMetrics::new(&PublisherMetricsConfig {
        venue: "test-venue",
        source_ids: &[1],
        port_roles: &[PortRole::Mktdata],
        connections: &["primary"],
        channels: &[dz_publisher_metrics::ChannelLabels {
            source_id: 1,
            feed: "top-of-book",
            channel_id: 1,
            shard: "default",
        }],
        ingress_message_types: &["trade"],
    });

    let rendered = metrics.render();
    assert!(
        !rendered.contains(&format!("# TYPE {NAME} ")),
        "{NAME} is labelled by caller-supplied values and must be absent until touched, \
         but rendered:\n{rendered}"
    );

    metrics
        .process()
        .set_build_info("1.0.0", "abc123", "1.88.0");

    let rendered = metrics.render();
    assert!(
        rendered.contains(&format!("# TYPE {NAME} ")),
        "{NAME} should render once touched, but did not appear in:\n{rendered}"
    );
}

#[test]
fn declared_ingress_message_types_render_at_zero_and_the_rest_fall_to_other() {
    // The label is the upstream source's vocabulary, so the crate cannot
    // enumerate it - but leaving it open puts an unbounded label on the
    // highest-frequency path. Sources that name a message after the
    // subscription that carried it would give one series per instrument.
    let metrics = PublisherMetrics::new(&PublisherMetricsConfig {
        venue: "test-venue",
        source_ids: &[1],
        port_roles: &[PortRole::Mktdata],
        connections: &["primary"],
        channels: &[],
        ingress_message_types: &["trade", "book_delta"],
    });

    let rendered = metrics.render();
    for message_type in ["trade", "book_delta", "other"] {
        assert_zero(
            &rendered,
            "dz_publisher_ingress_messages_total",
            &[("message_type", message_type), ("connection", "primary")],
        );
    }

    metrics.ingress().message("trade", "primary");
    metrics.ingress().message("trades.BTC-PERP", "primary");
    metrics.ingress().message("trades.ETH-PERP", "primary");

    let rendered = metrics.render();
    let has_instrument_series = rendered
        .lines()
        .any(|line| line.contains("message_type=\"trades."));
    assert!(
        !has_instrument_series,
        "an undeclared message type must not create a series of its own:\n{rendered}"
    );

    let other = rendered
        .lines()
        .find(|line| {
            line.starts_with("dz_publisher_ingress_messages_total{")
                && line.contains("message_type=\"other\"")
        })
        .unwrap_or_else(|| panic!("the other bucket must render:\n{rendered}"));
    assert!(
        other.ends_with(" 2"),
        "both undeclared messages count: {other}"
    );
}

#[test]
fn declared_connections_render_at_zero_from_startup() {
    // The alert that means "my feed is down" is `== 0` on this series. A
    // publisher whose upstream never came up would never touch it, so
    // without pre-creation the series would not exist and the alert could
    // not fire in the one case it exists for.
    let metrics = PublisherMetrics::new(&PublisherMetricsConfig {
        venue: "test-venue",
        source_ids: &[1],
        port_roles: &[PortRole::Mktdata],
        connections: &["primary", "backup"],
        channels: &[],
        ingress_message_types: &[],
    });
    let rendered = metrics.render();

    for connection in ["primary", "backup"] {
        assert_zero(
            &rendered,
            "dz_publisher_ingress_connection_state",
            &[("connection", connection)],
        );
    }
}

#[test]
fn declared_channel_ids_render_at_zero_from_startup() {
    let metrics = PublisherMetrics::new(&PublisherMetricsConfig {
        venue: "test-venue",
        source_ids: &[1],
        port_roles: &[PortRole::Mktdata, PortRole::Refdata],
        connections: &[],
        channels: &[
            dz_publisher_metrics::ChannelLabels {
                source_id: 1,
                feed: "top-of-book",
                channel_id: 0,
                shard: "default",
            },
            dz_publisher_metrics::ChannelLabels {
                source_id: 1,
                feed: "top-of-book",
                channel_id: 7,
                shard: "default",
            },
        ],
        ingress_message_types: &[],
    });
    let rendered = metrics.render();

    for channel_id in ["0", "7"] {
        assert_zero(
            &rendered,
            "dz_publisher_egress_sequence_current",
            &[
                ("port_role", "mktdata"),
                ("feed", "top-of-book"),
                ("channel_id", channel_id),
            ],
        );
        assert_zero(
            &rendered,
            "dz_publisher_egress_heartbeat_last_sent_timestamp_seconds",
            &[
                ("port_role", "mktdata"),
                ("feed", "top-of-book"),
                ("channel_id", channel_id),
            ],
        );
        assert_zero(
            &rendered,
            "dz_publisher_refdata_manifest_seq",
            &[("channel_id", channel_id)],
        );
        assert_zero(
            &rendered,
            "dz_publisher_refdata_manifest_valid",
            &[("channel_id", channel_id)],
        );
        assert_zero(
            &rendered,
            "dz_publisher_refdata_instruments_current",
            &[("channel_id", channel_id)],
        );
        assert_zero(
            &rendered,
            "dz_publisher_channel_last_published_timestamp_seconds",
            &[("feed", "top-of-book"), ("channel_id", channel_id)],
        );
    }
}

/// Every sample line carrying a `channel_id` label, counted per family.
///
/// Read off the exposition rather than worked out from the config, because a
/// test that computes the number the same way the code does passes against
/// both of them being wrong. It also names families rather than looking for
/// the ones it expects, so a family that starts carrying `channel_id` without
/// being listed arrives here as a key nothing asserted.
fn channel_keyed_series(rendered: &str) -> BTreeMap<&str, usize> {
    let mut counts = BTreeMap::new();
    for line in rendered.lines() {
        if line.starts_with('#') || !line.contains("channel_id=\"") {
            continue;
        }
        let Some((family, _)) = line.split_once('{') else {
            continue;
        };
        *counts.entry(family).or_default() += 1;
    }
    counts
}

fn precreated_channel_keyed(channels: &[(&str, u8)]) -> BTreeMap<&'static str, usize> {
    let metrics = PublisherMetrics::new(&PublisherMetricsConfig {
        venue: "test-venue",
        source_ids: &[1],
        port_roles: &[PortRole::Mktdata, PortRole::Refdata, PortRole::Snapshot],
        connections: &[],
        channels: &labelled(channels),
        ingress_message_types: &[],
    });
    // The keys borrow the rendered exposition, which does not outlive this
    // call, so each is re-borrowed as the static name it matches. The lookup
    // is also the check: a family carrying `channel_id` that nobody sized
    // panics here instead of quietly inflating a total.
    channel_keyed_series(&metrics.render())
        .into_iter()
        .map(|(family, count)| {
            let family = CHANNEL_KEYED_FAMILIES
                .iter()
                .find(|known| **known == family)
                .unwrap_or_else(|| panic!("{family} carries channel_id and nothing sized it"));
            (*family, count)
        })
        .collect()
}

/// The families a declared Channel ID pre-creates a series on. Adding one is a
/// sizing decision, so it is written down rather than discovered.
const CHANNEL_KEYED_FAMILIES: &[&str] = &[
    "dz_publisher_egress_sequence_current",
    "dz_publisher_egress_heartbeat_last_sent_timestamp_seconds",
    "dz_publisher_channel_last_published_timestamp_seconds",
    "dz_publisher_refdata_manifest_seq",
    "dz_publisher_refdata_manifest_valid",
    "dz_publisher_refdata_instruments_current",
    "dz_publisher_snapshot_pass_seconds",
    "dz_publisher_snapshot_cycle_seconds",
    "dz_publisher_snapshot_last_pass_timestamp_seconds",
];

#[test]
fn nine_channel_keyed_series_and_one_instrument_count_are_precreated_per_channel_id() {
    // The pre-created surface is sized rather than discovered: it is entirely
    // built at startup, so a publisher that declares many channel instances
    // pays all of it before its first datagram. The two sizes below are a
    // publisher operating all three port roles, at two declared Channel IDs
    // and at a worked 62 — 31 shards of two feed specifications. Both totals
    // are counted off the gathered exposition; neither is arithmetic this test
    // performs, because arithmetic here would agree with the same mistake in
    // the code.
    let at_two = precreated_channel_keyed(&[("top-of-book", 0), ("market-by-price", 1)]);
    assert_eq!(
        at_two,
        BTreeMap::from([
            ("dz_publisher_egress_sequence_current", 6),
            (
                "dz_publisher_egress_heartbeat_last_sent_timestamp_seconds",
                2
            ),
            ("dz_publisher_channel_last_published_timestamp_seconds", 2),
            ("dz_publisher_refdata_manifest_seq", 2),
            ("dz_publisher_refdata_manifest_valid", 2),
            ("dz_publisher_refdata_instruments_current", 2),
            ("dz_publisher_snapshot_pass_seconds", 1),
            ("dz_publisher_snapshot_cycle_seconds", 1),
            ("dz_publisher_snapshot_last_pass_timestamp_seconds", 1),
        ]),
        "14 channel-keyed series plus 2 for the instrument count and 3 snapshot gauges for the \
         one depth channel"
    );

    let sixty_two: Vec<(&str, u8)> = (0..62)
        .map(|channel_id| {
            let feed = if channel_id % 2 == 0 {
                "top-of-book"
            } else {
                "market-by-price"
            };
            (feed, channel_id)
        })
        .collect();
    let at_sixty_two = precreated_channel_keyed(&sixty_two);
    assert_eq!(
        at_sixty_two,
        BTreeMap::from([
            ("dz_publisher_egress_sequence_current", 186),
            (
                "dz_publisher_egress_heartbeat_last_sent_timestamp_seconds",
                62
            ),
            ("dz_publisher_channel_last_published_timestamp_seconds", 62),
            ("dz_publisher_refdata_manifest_seq", 62),
            ("dz_publisher_refdata_manifest_valid", 62),
            ("dz_publisher_refdata_instruments_current", 62),
            ("dz_publisher_snapshot_pass_seconds", 31),
            ("dz_publisher_snapshot_cycle_seconds", 31),
            ("dz_publisher_snapshot_last_pass_timestamp_seconds", 31),
        ]),
        "434 channel-keyed series plus 62 for the instrument count and 93 snapshot gauges"
    );

    // Stated as the two totals as well: the tables above are what a reader
    // checks line by line, and the totals are what an operator sizes a scrape
    // on.
    //
    // The snapshot gauges are per depth channel only, so they are counted
    // apart: a top-of-book channel has no snapshot rotation to time.
    const INSTRUMENT_COUNT: &str = "dz_publisher_refdata_instruments_current";
    const SNAPSHOT_PASS: &str = "dz_publisher_snapshot_pass_seconds";
    const SNAPSHOT: [&str; 3] = [
        SNAPSHOT_PASS,
        "dz_publisher_snapshot_cycle_seconds",
        "dz_publisher_snapshot_last_pass_timestamp_seconds",
    ];
    let five_families = |counts: &BTreeMap<&str, usize>| {
        counts
            .iter()
            .filter(|(family, _)| **family != INSTRUMENT_COUNT && !SNAPSHOT.contains(*family))
            .map(|(_, count)| *count)
            .sum::<usize>()
    };
    assert_eq!(five_families(&at_two), 14);
    assert_eq!(at_two[INSTRUMENT_COUNT], 2);
    assert_eq!(five_families(&at_sixty_two), 434);
    assert_eq!(at_sixty_two[INSTRUMENT_COUNT], 62);
    for family in SNAPSHOT {
        assert_eq!(at_two[family], 1, "{family}");
        assert_eq!(at_sixty_two[family], 31, "{family}");
    }
}

#[test]
fn the_instrument_count_is_per_channel_and_a_write_to_one_leaves_the_others_alone() {
    // The gauge mirrors the wire's `Instrument Count`, which the specification
    // counts per channel. A process-wide gauge would report the whole
    // process's published set against every channel, and an operator reading
    // it as the channel's would see a number no datagram carries.
    let metrics = PublisherMetrics::new(&PublisherMetricsConfig {
        venue: "test-venue",
        source_ids: &[1],
        port_roles: &[PortRole::Mktdata, PortRole::Refdata],
        connections: &[],
        channels: &[
            dz_publisher_metrics::ChannelLabels {
                source_id: 1,
                feed: "top-of-book",
                channel_id: 4,
                shard: "default",
            },
            dz_publisher_metrics::ChannelLabels {
                source_id: 1,
                feed: "top-of-book",
                channel_id: 9,
                shard: "default",
            },
        ],
        ingress_message_types: &[],
    });
    metrics.refdata().set_instruments_current(1, 4, 3);

    let rendered = metrics.render();
    let line = find_sample(
        &rendered,
        "dz_publisher_refdata_instruments_current",
        &[("channel_id", "4")],
    );
    assert!(line.ends_with(" 3"), "channel 4 holds three: {line}");
    assert_zero(
        &rendered,
        "dz_publisher_refdata_instruments_current",
        &[("channel_id", "9")],
    );
}

#[test]
fn egress_message_types_are_precreated_only_on_the_port_roles_that_permit_them() {
    let metrics = PublisherMetrics::new(&PublisherMetricsConfig {
        venue: "test-venue",
        source_ids: &[1],
        port_roles: &[PortRole::Mktdata, PortRole::Refdata],
        connections: &[],
        channels: &[],
        ingress_message_types: &[],
    });
    let rendered = metrics.render();

    for message_type in [
        "heartbeat",
        "end_of_session",
        "quote",
        "trade",
        "liquidation",
        "order_add",
        "order_cancel",
        "order_execute",
        "order_reduce",
        "batch_boundary",
        "order_new",
        "order_cancel_by_order_id",
        "order_cancel_by_client_id",
        "order_modify",
        "schedule_cancel",
        "perp_stats",
    ] {
        assert_zero(
            &rendered,
            "dz_publisher_egress_messages_total",
            &[("port_role", "mktdata"), ("message_type", message_type)],
        );
    }
    for message_type in [
        "instrument_definition",
        "manifest_summary",
        "strike_interval",
    ] {
        assert_zero(
            &rendered,
            "dz_publisher_egress_messages_total",
            &[("port_role", "refdata"), ("message_type", message_type)],
        );
    }

    // A quote on the refdata port is not a series that can ever be written
    // to, so pre-creation must not assert one.
    let has_impossible_pair = rendered.lines().any(|line| {
        line.starts_with("dz_publisher_egress_messages_total{")
            && line.contains("port_role=\"refdata\"")
            && line.contains("message_type=\"quote\"")
    });
    assert!(
        !has_impossible_pair,
        "the specification does not permit a quote on the refdata port:\n{rendered}"
    );
}

/// The order feed's snapshot message is pre-created on the snapshot port and
/// nowhere else, and its deltas and the batch boundary on mktdata and nowhere
/// else. A `snapshot_order` on mktdata is a series nothing can write to, and a
/// panel summing the family by port role would show a role that carries no
/// such message.
///
/// **The revert:** pre-create every message type on every supplied role, and
/// `snapshot_order` appears on mktdata.
#[test]
fn every_message_type_is_precreated_on_its_own_port_only() {
    let metrics = PublisherMetrics::new(&PublisherMetricsConfig {
        venue: "test-venue",
        source_ids: &[1],
        port_roles: &[PortRole::Mktdata, PortRole::Refdata, PortRole::Snapshot],
        connections: &[],
        channels: &[],
        ingress_message_types: &[],
    });
    let rendered = metrics.render();
    let present = |port_role: &str, message_type: &str| {
        rendered.lines().any(|line| {
            line.starts_with("dz_publisher_egress_messages_total{")
                && line.contains(&format!("port_role=\"{port_role}\""))
                && line.contains(&format!("message_type=\"{message_type}\""))
        })
    };

    let on = |message_type: &str, own: &str| {
        for port_role in ["mktdata", "refdata", "snapshot"] {
            assert_eq!(
                present(port_role, message_type),
                port_role == own,
                "{message_type} on {port_role}:\n{rendered}"
            );
        }
    };
    on("snapshot_order", "snapshot");
    on("snapshot_begin", "snapshot");
    on("snapshot_end", "snapshot");
    for message_type in [
        "order_add",
        "order_cancel",
        "order_execute",
        "order_reduce",
        "batch_boundary",
        "order_new",
        "order_cancel_by_order_id",
        "order_cancel_by_client_id",
        "order_modify",
        "schedule_cancel",
        "perp_stats",
    ] {
        on(message_type, "mktdata");
    }
}

#[test]
fn every_egress_message_type_precreates_an_encode_duration_series() {
    let metrics = PublisherMetrics::new(&PublisherMetricsConfig {
        venue: "test-venue",
        source_ids: &[1],
        port_roles: &[PortRole::Mktdata],
        connections: &[],
        channels: &[],
        ingress_message_types: &[],
    });
    let rendered = metrics.render();

    for message_type in [
        "heartbeat",
        "end_of_session",
        "quote",
        "trade",
        "liquidation",
        "order_add",
        "order_cancel",
        "order_execute",
        "order_reduce",
        "batch_boundary",
        "order_new",
        "order_cancel_by_order_id",
        "order_cancel_by_client_id",
        "order_modify",
        "schedule_cancel",
        "perp_stats",
        "instrument_definition",
        "manifest_summary",
        "strike_interval",
        "snapshot_order",
    ] {
        assert_zero(
            &rendered,
            "dz_publisher_encode_duration_seconds_count",
            &[("message_type", message_type)],
        );
    }
}

#[test]
fn set_build_info_renders_the_gauge_at_one_with_its_labels() {
    let metrics = PublisherMetrics::new(&PublisherMetricsConfig {
        venue: "test-venue",
        source_ids: &[1],
        port_roles: &[],
        connections: &[],
        channels: &[],
        ingress_message_types: &[],
    });
    metrics
        .process()
        .set_build_info("1.2.3", "deadbeef", "1.88.0");

    let rendered = metrics.render();
    let line = find_sample(
        &rendered,
        "dz_publisher_build_info",
        &[
            ("version", "1.2.3"),
            ("commit", "deadbeef"),
            ("toolchain", "1.88.0"),
        ],
    );
    assert!(line.ends_with(" 1"), "expected build_info to be 1: {line}");
}

#[test]
fn the_heartbeat_gauge_is_precreated_only_where_a_heartbeat_is_permitted() {
    // The gauge carries port_role so that a Channel ID heartbeating on two
    // port roles does not fold onto one series. Pre-creation still has to
    // respect where a heartbeat can go: on a role that never receives one
    // the gauge stays 0 forever, and the staleness rule in its own HELP
    // text would fire on that series permanently. The uptime guard
    // suppresses the startup window, not a series that is never set.
    //
    // The other half of why this gauge carries `port_role` - that two
    // roles on one Channel ID must not fold onto one series and hide the
    // staler port's age - has no test yet, because `is_valid_on` permits a
    // heartbeat on `mktdata` alone and the two-role case cannot be built
    // without going around the guard above. It comes back with the guard,
    // when a depth feed permits heartbeats on the snapshot role.
    let metrics = PublisherMetrics::new(&PublisherMetricsConfig {
        venue: "test-venue",
        source_ids: &[1],
        port_roles: &[PortRole::Mktdata, PortRole::Refdata, PortRole::Snapshot],
        connections: &[],
        channels: &[dz_publisher_metrics::ChannelLabels {
            source_id: 1,
            feed: "top-of-book",
            channel_id: 1,
            shard: "default",
        }],
        ingress_message_types: &[],
    });
    let rendered = metrics.render();

    assert_zero(
        &rendered,
        "dz_publisher_egress_heartbeat_last_sent_timestamp_seconds",
        &[("port_role", "mktdata"), ("channel_id", "1")],
    );

    for port_role in ["refdata", "snapshot"] {
        let present = rendered.lines().any(|line| {
            line.starts_with("dz_publisher_egress_heartbeat_last_sent_timestamp_seconds{")
                && line.contains(&format!("port_role=\"{port_role}\""))
        });
        assert!(
            !present,
            "no heartbeat is permitted on {port_role}, so pre-creating the series would leave \
             it at 0 forever:\n{rendered}"
        );
    }
}

#[test]
fn the_manifest_gauges_are_absent_without_a_refdata_port() {
    // The manifest belongs to the refdata port. A publisher that does not
    // operate one has no manifest to report, and `manifest_valid`
    // pre-created at 0 is a wrong value rather than a missing one: `== 0`
    // on a gauge whose HELP reads "1 valid, 0 not" is the obvious alert,
    // and it would fire forever on a publisher with nothing to be invalid
    // about.
    let metrics = PublisherMetrics::new(&PublisherMetricsConfig {
        venue: "test-venue",
        source_ids: &[1],
        port_roles: &[PortRole::Mktdata],
        connections: &[],
        channels: &[dz_publisher_metrics::ChannelLabels {
            source_id: 1,
            feed: "top-of-book",
            channel_id: 3,
            shard: "default",
        }],
        ingress_message_types: &[],
    });
    let rendered = metrics.render();

    for name in [
        "dz_publisher_refdata_manifest_seq",
        "dz_publisher_refdata_manifest_valid",
    ] {
        let present = rendered
            .lines()
            .any(|line| line.starts_with(&format!("{name}{{")));
        assert!(!present, "{name} must not be pre-created here:\n{rendered}");
    }
}

#[test]
fn the_proposed_egress_reasons_are_precreated_only_on_the_supplied_port_roles() {
    // The two proposed values are pre-created on exactly the roles the
    // publisher operates, like the five before them. A `malformed_message` on
    // the snapshot port of a publisher with no snapshot port is a series
    // nothing can ever write to, and a panel that stays empty for a reason
    // nobody can find.
    let metrics = PublisherMetrics::new(&PublisherMetricsConfig {
        venue: "test-venue",
        source_ids: &[1],
        port_roles: &[PortRole::Mktdata],
        connections: &[],
        channels: &[dz_publisher_metrics::ChannelLabels {
            source_id: 1,
            feed: "market-by-price",
            channel_id: 0,
            shard: "default",
        }],
        ingress_message_types: &[],
    });
    let rendered = metrics.render();

    for reason in ["not_carried_by_feed", "malformed_message"] {
        assert_zero(
            &rendered,
            "dz_publisher_egress_errors_total",
            &[("port_role", "mktdata"), ("reason", reason)],
        );

        let has_snapshot = rendered.lines().any(|line| {
            line.starts_with("dz_publisher_egress_errors_total{")
                && line.contains("port_role=\"snapshot\"")
                && line.contains(&format!("reason=\"{reason}\""))
        });
        assert!(
            !has_snapshot,
            "snapshot was not supplied to PublisherMetrics::new, so {reason} on it can never be \
             written:\n{rendered}"
        );
    }
}

/// The per-socket families are pre-created on each feed's own sockets: the
/// snapshot port role for a depth feed and for no other. Every channel here is
/// on one shard, so a feed on two channels is still one series.
///
/// **The revert:** drop the depth filter in `sockets`. Top-of-book then has a
/// snapshot series, for a socket it never opens.
#[test]
fn the_per_socket_families_are_precreated_on_each_feeds_own_sockets() {
    let channel = |feed, channel_id| dz_publisher_metrics::ChannelLabels {
        source_id: 1,
        feed,
        channel_id,
        shard: "default",
    };
    let metrics = PublisherMetrics::new(&PublisherMetricsConfig {
        venue: "test-venue",
        source_ids: &[1],
        port_roles: &[PortRole::Mktdata, PortRole::Refdata, PortRole::Snapshot],
        connections: &[],
        channels: &[
            channel("top-of-book", 0),
            channel("market-by-order", 1),
            channel("top-of-book", 2),
        ],
        ingress_message_types: &[],
    });
    let rendered = metrics.render();

    for family in [
        "dz_publisher_egress_send_buffer_bytes",
        "dz_publisher_egress_errors_total",
    ] {
        let mut sockets: Vec<(String, String)> = rendered
            .lines()
            .filter(|line| line.starts_with(&format!("{family}{{")))
            .filter(|line| {
                family != "dz_publisher_egress_errors_total"
                    || line.contains("reason=\"socket_error\"")
            })
            .map(|line| {
                let label = |name: &str| {
                    let start =
                        line.find(&format!("{name}=\"")).expect("the label") + name.len() + 2;
                    line[start..].split('"').next().expect("a value").to_owned()
                };
                (label("feed"), label("port_role"))
            })
            .collect();
        sockets.sort();
        let expected: Vec<(String, String)> = [
            ("market-by-order", "mktdata"),
            ("market-by-order", "refdata"),
            ("market-by-order", "snapshot"),
            ("top-of-book", "mktdata"),
            ("top-of-book", "refdata"),
        ]
        .iter()
        .map(|(feed, role)| ((*feed).to_owned(), (*role).to_owned()))
        .collect();
        assert_eq!(sockets, expected, "{family}:\n{rendered}");
    }
}

/// Two shards of one feed hold two send buffer series, each at its own size,
/// and the errors counter still holds one, because a count sums across
/// shards and a size does not.
///
/// Each `[[feed]]` block opens its own sockets with its own
/// `send_buffer_bytes`. Without `shard`, the second shard to open would
/// overwrite the first, and a capped shard could hide behind a healthy one.
///
/// **The revert:** drop `shard` from the gauge. The two shards then share one
/// series, which shows the last size set.
#[test]
fn two_shards_of_one_feed_hold_two_send_buffer_series() {
    let channel = |shard, channel_id| dz_publisher_metrics::ChannelLabels {
        source_id: 1,
        feed: "market-by-order",
        channel_id,
        shard,
    };
    let metrics = PublisherMetrics::new(&PublisherMetricsConfig {
        venue: "test-venue",
        source_ids: &[1],
        port_roles: &[PortRole::Mktdata, PortRole::Refdata, PortRole::Snapshot],
        connections: &[],
        channels: &[channel("alpha", 0), channel("beta", 1)],
        ingress_message_types: &[],
    });
    for shard in ["alpha", "beta"] {
        assert_zero(
            &metrics.render(),
            "dz_publisher_egress_send_buffer_bytes",
            &[
                ("port_role", "mktdata"),
                ("feed", "market-by-order"),
                ("shard", shard),
            ],
        );
    }

    metrics
        .egress()
        .set_send_buffer(PortRole::Mktdata, "market-by-order", "alpha", 8_388_608);
    metrics
        .egress()
        .set_send_buffer(PortRole::Mktdata, "market-by-order", "beta", 425_984);

    let rendered = metrics.render();
    let mut mktdata: Vec<&str> = rendered
        .lines()
        .filter(|line| {
            line.starts_with("dz_publisher_egress_send_buffer_bytes{")
                && line.contains("port_role=\"mktdata\"")
        })
        .collect();
    mktdata.sort_unstable();
    assert_eq!(mktdata.len(), 2, "one series per shard:\n{rendered}");
    assert!(
        mktdata[0].contains("shard=\"alpha\"") && mktdata[0].ends_with(" 8388608"),
        "{}",
        mktdata[0]
    );
    assert!(
        mktdata[1].contains("shard=\"beta\"") && mktdata[1].ends_with(" 425984"),
        "{}",
        mktdata[1]
    );

    let errors = rendered
        .lines()
        .filter(|line| {
            line.starts_with("dz_publisher_egress_errors_total{")
                && line.contains("port_role=\"mktdata\"")
                && line.contains("reason=\"send_would_block\"")
        })
        .count();
    assert_eq!(errors, 1, "the counter sums shards:\n{rendered}");
}

#[test]
fn the_proposed_families_carry_no_port_role_or_connection_label() {
    // Sized deliberately. A connect failure is a property of the upstream and
    // a lowering refusal is a property of an instrument's exponents; neither
    // is a property of a port role, and a label that is not a dimension of
    // what is being counted multiplies the series for nothing. `connection`
    // is left off `connect_failures_total` for the same reason it is left off
    // `reconnects_total`, which is its sibling: the two must aggregate the
    // same way.
    let metrics = PublisherMetrics::new(&PublisherMetricsConfig {
        venue: "test-venue",
        source_ids: &[1],
        port_roles: &[PortRole::Mktdata],
        connections: &["primary"],
        channels: &[],
        ingress_message_types: &[],
    });
    let rendered = metrics.render();

    for name in [
        "dz_publisher_ingress_connect_failures_total",
        "dz_publisher_ingress_adapter_errors_total",
        "dz_publisher_lowering_refusals_total",
    ] {
        for line in rendered
            .lines()
            .filter(|line| line.starts_with(&format!("{name}{{")))
        {
            for label in ["port_role=", "connection=", "channel_id=", "instrument_id="] {
                assert!(
                    !line.contains(label),
                    "{name} must not carry {label}: {line}"
                );
            }
        }
    }
}

/// The pairs as the per-channel families label them, under the one
/// `Source ID` these tests configure.
fn labelled<'a>(channels: &[(&'a str, u8)]) -> Vec<dz_publisher_metrics::ChannelLabels<'a>> {
    channels
        .iter()
        .map(|&(feed, channel_id)| dz_publisher_metrics::ChannelLabels {
            source_id: 1,
            feed,
            channel_id,
            shard: "default",
        })
        .collect()
}
