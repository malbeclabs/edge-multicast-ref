//! Every metric family in the normative set must render under its exact
//! name. This is the test that stops a rename: change any name below in the
//! implementation without updating this list, and this test fails.
//!
//! `PROPOSED_NAMES` is the same check for the families this crate proposes and
//! the governing playbook does not yet carry. They are a separate list rather
//! than appended to the normative one so that the two cannot be confused: what
//! is normative is a fixed set somebody else owns, and a proposal that quietly
//! joined that list would be indistinguishable from one that had been accepted.

use dz_edge_core::PortRole;
use dz_publisher_metrics::{
    AdapterErrorReason, ConnectFailureReason, EgressErrorReason, EgressMessageType, EventKind,
    ExitReason, InconsistencyKind, LoweringRefusalReason, ParseErrorReason, PublisherMetrics,
    PublisherMetricsConfig, ReconnectReason, RecoveryOutcome, RefdataLoadErrorReason,
    TimestampKind,
};

const NORMATIVE_NAMES: &[&str] = &[
    "dz_publisher_ingress_messages_total",
    "dz_publisher_ingress_bytes_total",
    "dz_publisher_ingress_duplicates_total",
    "dz_publisher_ingress_parse_errors_total",
    "dz_publisher_ingress_connection_state",
    "dz_publisher_ingress_reconnects_total",
    "dz_publisher_ingress_rate_limited_total",
    "dz_publisher_book_updates_total",
    "dz_publisher_book_inconsistency_total",
    "dz_publisher_book_recovery_total",
    "dz_publisher_instruments_tracked",
    "dz_publisher_instruments_published",
    "dz_publisher_refdata_definitions_emitted_total",
    "dz_publisher_refdata_instruments_current",
    "dz_publisher_refdata_load_duration_seconds",
    "dz_publisher_refdata_load_errors_total",
    "dz_publisher_refdata_last_refresh_timestamp_seconds",
    "dz_publisher_refdata_new_listings_total",
    "dz_publisher_refdata_delistings_total",
    "dz_publisher_refdata_manifest_seq",
    "dz_publisher_refdata_manifest_valid",
    "dz_publisher_egress_datagrams_total",
    "dz_publisher_egress_messages_total",
    "dz_publisher_egress_bytes_total",
    "dz_publisher_egress_errors_total",
    "dz_publisher_egress_sequence_current",
    "dz_publisher_egress_heartbeat_last_sent_timestamp_seconds",
    "dz_publisher_venue_to_recv_latency_seconds",
    "dz_publisher_venue_timestamps_available",
    "dz_publisher_recv_to_send_latency_seconds",
    "dz_publisher_book_update_duration_seconds",
    "dz_publisher_encode_duration_seconds",
    "dz_publisher_build_info",
    "dz_publisher_uptime_seconds",
    "dz_publisher_idle_guard_last_update_timestamp_seconds",
    "dz_publisher_exit_reason_total",
];

/// Families this crate proposes as additions to the normative set. Each is
/// named as a proposal in its own documentation and in its `HELP` text.
const PROPOSED_NAMES: &[&str] = &[
    "dz_publisher_ingress_connect_failures_total",
    "dz_publisher_ingress_adapter_errors_total",
    "dz_publisher_lowering_refusals_total",
    "dz_publisher_channel_last_published_timestamp_seconds",
    "dz_publisher_ingress_queue_depth",
    "dz_publisher_ingress_batch_size",
    "dz_publisher_ingress_queue_wait_seconds",
    "dz_publisher_egress_messages_per_datagram",
    "dz_publisher_ingress_late_identities_total",
    "dz_publisher_ingress_claims_lost_to_newer_generation_total",
    "dz_publisher_ingress_record_waits_total",
    "dz_publisher_tick_lateness_seconds",
    "dz_publisher_snapshot_schedule_overruns_total",
    "dz_publisher_snapshot_laps_late_total",
    "dz_publisher_snapshot_laps_held_total",
    "dz_publisher_snapshot_pass_seconds",
    "dz_publisher_snapshot_cycle_seconds",
    "dz_publisher_snapshot_last_pass_timestamp_seconds",
    "dz_publisher_egress_send_buffer_bytes",
];

/// The `feed` label this crate proposes on three families keyed on `Channel
/// ID`, two of them normative: a shard's two feeds may share an ID, and each
/// is a channel instance of its own. And on the two keyed on a feed's sockets,
/// one of them normative: a full buffer costs order-intent something different
/// from what it costs market-by-order. Listed as a proposal until the playbook
/// carries it.
const PROPOSED_FEED_LABEL_ON: &[&str] = &[
    "dz_publisher_egress_sequence_current",
    "dz_publisher_egress_heartbeat_last_sent_timestamp_seconds",
    "dz_publisher_channel_last_published_timestamp_seconds",
    "dz_publisher_egress_errors_total",
    "dz_publisher_egress_send_buffer_bytes",
];

#[test]
fn the_proposed_feed_label_is_on_exactly_its_five_families() {
    let metrics = PublisherMetrics::new(&PublisherMetricsConfig {
        venue: "test-venue",
        source_ids: &[7],
        port_roles: &[PortRole::Mktdata, PortRole::Refdata],
        connections: &[],
        channels: &[dz_publisher_metrics::ChannelLabels {
            source_id: 7,
            feed: "top-of-book",
            channel_id: 1,
            shard: "default",
        }],
        ingress_message_types: &[],
    });
    let rendered = metrics.render();
    let carrying: std::collections::BTreeSet<&str> = rendered
        .lines()
        .filter(|line| !line.starts_with('#') && line.contains("feed=\""))
        .filter_map(|line| line.split_once('{').map(|(family, _)| family))
        .collect();
    assert_eq!(
        carrying,
        PROPOSED_FEED_LABEL_ON.iter().copied().collect(),
        "{rendered}"
    );
}

/// The families that carry `source_id` per series in a process that stamps
/// several `Source ID`s: the nine per-channel ones. The playbook states
/// `source_id` constant on every series, so this form is a proposal until it
/// carries it. In a one-ID process `source_id` is constant on every series, as
/// the playbook states.
const PROPOSED_SOURCE_ID_LABEL_ON: &[&str] = &[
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
fn with_several_source_ids_the_label_is_on_exactly_its_six_families() {
    let channel = |source_id| dz_publisher_metrics::ChannelLabels {
        source_id,
        feed: "top-of-book",
        channel_id: 1,
        shard: "default",
    };
    let metrics = PublisherMetrics::new(&PublisherMetricsConfig {
        venue: "test-venue",
        source_ids: &[32_768, 32_769],
        port_roles: &[PortRole::Mktdata, PortRole::Refdata, PortRole::Snapshot],
        connections: &["primary"],
        channels: &[channel(32_768), channel(32_769)],
        ingress_message_types: &["trade"],
    });
    touch_every_family(&metrics);
    let rendered = metrics.render();
    let carrying: std::collections::BTreeSet<&str> = rendered
        .lines()
        .filter(|line| !line.starts_with('#') && line.contains("source_id=\""))
        .filter_map(|line| line.split_once('{').map(|(family, _)| family))
        .collect();
    assert_eq!(
        carrying,
        PROPOSED_SOURCE_ID_LABEL_ON.iter().copied().collect(),
        "{rendered}"
    );
}

fn touch_every_family(m: &PublisherMetrics) {
    m.ingress().message("trade", "primary");
    m.ingress().bytes(1);
    m.ingress().duplicate();
    m.ingress().parse_error(ParseErrorReason::Malformed);
    m.ingress().set_connection_state("primary", true);
    m.ingress().reconnect(ReconnectReason::Timeout);
    m.ingress().rate_limited();
    m.ingress().connect_failure(ConnectFailureReason::Refused);
    m.ingress().adapter_error(AdapterErrorReason::NotReady);
    m.ingress().set_queue_depth(3);
    m.ingress().batch(32);
    m.ingress().observe_queue_wait(0.000_1);
    m.ingress().late_identity();
    m.ingress().claim_lost_to_newer_generation();
    m.ingress().record_wait("primary");
    m.egress().messages_in_datagram(PortRole::Mktdata, 3);

    m.lowering()
        .refusal(LoweringRefusalReason::UnknownInstrument);

    m.book().update();
    m.book().inconsistency(InconsistencyKind::SequenceGap);
    m.book().recovery(RecoveryOutcome::Success);
    m.book().set_instruments_tracked(1);
    m.book().set_instruments_published(1);

    m.refdata().definition_emitted();
    m.refdata().set_instruments_current(7, 1, 1);
    m.refdata().observe_load_duration(0.5);
    m.refdata().load_error(RefdataLoadErrorReason::Timeout);
    m.refdata().set_last_refresh_timestamp(1.0);
    m.refdata().new_listing();
    m.refdata().delisting();
    m.refdata().set_manifest_seq(7, 1, 1);
    m.refdata().set_manifest_valid(7, 1, true);

    m.egress().datagram(PortRole::Mktdata);
    m.egress()
        .message(PortRole::Mktdata, EgressMessageType::Trade);
    m.egress().bytes(PortRole::Mktdata, 1);
    m.egress().error(
        PortRole::Mktdata,
        "top-of-book",
        EgressErrorReason::SocketError,
    );
    m.egress()
        .set_send_buffer(PortRole::Mktdata, "top-of-book", "default", 425_984);
    m.egress()
        .set_sequence(7, PortRole::Mktdata, "top-of-book", 1, 1);
    m.egress()
        .set_heartbeat_last_sent(7, PortRole::Mktdata, "top-of-book", 1, 1.0);

    m.channel().set_last_published(7, "top-of-book", 1, 1.0);
    m.channel().set_snapshot_pass(7, "market-by-price", 2, 10.0);
    m.channel()
        .set_snapshot_cycle(7, "market-by-price", 2, 10.0);
    m.channel()
        .set_snapshot_last_pass(7, "market-by-price", 2, 1.0);

    m.latency()
        .observe_venue_to_recv(TimestampKind::ExchangeRecv, 0.001);
    m.latency().set_venue_timestamps_available(1);
    m.latency()
        .observe_recv_to_send(EventKind::BookUpdate, 0.001);
    m.latency().observe_book_update_duration(0.001);
    m.latency()
        .observe_encode_duration(EgressMessageType::Trade, 0.001);

    m.process().set_build_info("1.0.0", "abc123", "1.88.0");

    m.process().set_idle_guard_last_update(1.0);
    m.process().exit(ExitReason::Signal);
    m.process().observe_tick_lateness(0.000_5);
    m.process().snapshot_schedule_overrun();
    m.process().snapshot_laps_late(1);
}

#[test]
fn every_normative_family_renders_under_its_exact_name() {
    let metrics = PublisherMetrics::new(&PublisherMetricsConfig {
        venue: "test-venue",
        source_ids: &[7],
        port_roles: &[PortRole::Mktdata],
        connections: &[],
        channels: &[],
        ingress_message_types: &[],
    });
    touch_every_family(&metrics);
    let rendered = metrics.render();

    for name in NORMATIVE_NAMES {
        assert!(
            rendered.contains(&format!("# TYPE {name} ")),
            "missing normative metric family {name} in:\n{rendered}"
        );
    }
}

#[test]
fn every_proposed_family_renders_under_its_exact_name() {
    let metrics = PublisherMetrics::new(&PublisherMetricsConfig {
        venue: "test-venue",
        source_ids: &[7],
        port_roles: &[PortRole::Mktdata],
        connections: &[],
        channels: &[],
        ingress_message_types: &[],
    });
    touch_every_family(&metrics);
    let rendered = metrics.render();

    for name in PROPOSED_NAMES {
        assert!(
            rendered.contains(&format!("# TYPE {name} ")),
            "missing proposed metric family {name} in:\n{rendered}"
        );
    }
}

#[test]
fn every_proposed_family_says_in_its_help_that_it_is_a_proposal() {
    // A family the playbook does not carry, rendered with no sign of that, is
    // one somebody reads off a scrape and writes into a dashboard as though it
    // were part of the shared contract.
    //
    // Nothing is touched: every proposal has to say so from startup, which is
    // when an operator first reads the exposition. One Channel ID is declared
    // because a registry renders no family that has no series, and
    // `dz_publisher_channel_last_published_timestamp_seconds` is keyed on the
    // declared set the way the manifest gauges are. A depth channel is declared
    // too, because the snapshot pass, cycle and last-pass gauges are
    // pre-created only for a feed with a snapshot rotation. A connection is
    // declared for the same reason: `dz_publisher_ingress_record_waits_total`
    // is keyed on the declared connections.
    let metrics = PublisherMetrics::new(&PublisherMetricsConfig {
        venue: "test-venue",
        source_ids: &[7],
        port_roles: &[PortRole::Mktdata],
        connections: &["primary"],
        channels: &[
            dz_publisher_metrics::ChannelLabels {
                source_id: 7,
                feed: "top-of-book",
                channel_id: 1,
                shard: "default",
            },
            dz_publisher_metrics::ChannelLabels {
                source_id: 7,
                feed: "market-by-price",
                channel_id: 2,
                shard: "default",
            },
        ],
        ingress_message_types: &[],
    });
    let rendered = metrics.render();

    for name in PROPOSED_NAMES {
        let help = rendered
            .lines()
            .find(|line| line.starts_with(&format!("# HELP {name} ")))
            .unwrap_or_else(|| panic!("no HELP line for {name} in:\n{rendered}"));
        assert!(
            help.contains("A proposed addition to the normative set"),
            "the HELP of {name} must name it as a proposal: {help}"
        );
    }
}

#[test]
fn a_proposed_family_is_not_in_the_normative_list() {
    // The two lists are disjoint by construction, and stay that way only if
    // something says so: a proposal moved into `NORMATIVE_NAMES` without the
    // playbook having accepted it is the mistake this guards.
    for name in PROPOSED_NAMES {
        assert!(
            !NORMATIVE_NAMES.contains(name),
            "{name} is a proposal and must not be listed as normative"
        );
    }
}
