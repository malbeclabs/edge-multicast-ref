//! The configuration document: what it accepts, and everything it refuses.
//!
//! Every refusal in here is the same finding from a different angle. A
//! publisher had a misspelled section parse cleanly, fall back to a default, and
//! run the wrong transport while its operator believed otherwise — so a key
//! nobody reads is a load error in every table this crate owns, and a value
//! that is wrong about the wire is a refusal to start rather than a number
//! carried on with.

mod harness;

use std::time::Duration;

use dz_adapter_core::ConnectionId;
use dz_edge_core::PortRole;
use dz_publisher_egress::DEFAULT_TTL;
use dz_publisher_refdata::{IdAllocation, Identity, VenueKeys};
use dz_publisher_runtime::config::ShardName;
use dz_publisher_runtime::{Document, FeedSpec, StartupError, TeeConfig};
use harness::{Doc, CHANNEL_ID, DEPTH_CHANNEL_ID, GROUP, MKTDATA_PORT, REFDATA_PORT, SOURCE_ID};

// ---------------------------------------------------------------------------
// `[adapter.tee]`
// ---------------------------------------------------------------------------

#[test]
fn the_adapter_tee_defaults_off_when_the_section_is_absent() {
    let document = Document::parse(&Doc::valid().render()).expect("valid");
    assert!(
        !document.adapter.tee.enabled,
        "a fan-out nobody asked for must not be on"
    );
    assert_eq!(document.adapter.tee.path, None);
}

#[test]
fn the_adapter_tee_defaults_off_when_the_section_is_present_without_the_key() {
    let mut doc = Doc::valid();
    doc.adapter = "[adapter]\nkind = \"a-venue\"\n\n[adapter.tee]\n".to_owned();
    let document = Document::parse(&doc.render()).expect("valid");
    assert!(!document.adapter.tee.enabled);
}

#[test]
fn the_adapter_tee_parses_when_it_is_present() {
    let mut doc = Doc::valid();
    doc.adapter = "[adapter]\n\
                   kind = \"a-venue\"\n\
                   \n\
                   [adapter.tee]\n\
                   enabled = true\n\
                   path = \"/run/a-publisher/fan-out.sock\"\n"
        .to_owned();
    let document = Document::parse(&doc.render()).expect("valid");
    assert!(document.adapter.tee.enabled);
    assert_eq!(
        document.adapter.tee.path.as_deref(),
        Some(std::path::Path::new("/run/a-publisher/fan-out.sock"))
    );
}

#[test]
fn the_adapter_tee_refuses_a_key_it_does_not_know() {
    // `[adapter.tee]` is under `[adapter]`, and task 7 asks for
    // `deny_unknown_fields` on `[adapter]` *and every section under it*. A
    // section with a misspelled `path` would otherwise be an enabled fan-out
    // with no destination.
    let mut doc = Doc::valid();
    doc.adapter =
        "[adapter]\nkind = \"a-venue\"\n\n[adapter.tee]\nenabled = true\nsocket = \"/x\"\n"
            .to_owned();
    let error =
        Document::parse(&doc.render()).expect_err("`socket` is not a key of `[adapter.tee]`");
    assert!(error.to_string().contains("socket"));
}

#[test]
fn the_tee_is_configured_under_adapter_and_not_under_egress() {
    // The placement is the design's and it is not cosmetic: the fan-out darkens
    // nothing when it fails and must never be able to end a send, so it does
    // not belong beside the keys an operator reads as *this can take the feed
    // down*. Written as a test because the wrong placement would parse
    // perfectly well.
    let mut doc = Doc::valid();
    doc.egress = "[egress]\nttl = 1\n\n[egress.tee]\nenabled = true\n".to_owned();
    let error = Document::parse(&doc.render()).expect_err("`tee` is not an egress key");
    assert!(error.to_string().contains("tee"));
}

// ---------------------------------------------------------------------------
// `deny_unknown_fields`, section by section.
// ---------------------------------------------------------------------------

#[test]
fn an_unknown_key_is_refused_in_every_section_this_crate_owns() {
    // A table over the sections rather than one test each, so that a section
    // added to the document without the attribute fails here — the list below
    // is the whole document, and a reader comparing it to `config.rs` can see
    // if one is missing.
    /// One case: the section's name, how to break it, and the key the message
    /// must name.
    type Case = (&'static str, fn(&mut Doc), &'static str);

    let cases: [Case; 8] = [
        (
            "the document root",
            |doc| doc.root.push_str("venu = \"a-venue\"\n"),
            "venu",
        ),
        (
            "[egress]",
            |doc| doc.egress.push_str("interface = \"dz0\"\n"),
            "interface",
        ),
        ("[[feed]]", |doc| doc.feed.push_str("mtu = 1448\n"), "mtu"),
        (
            "[refdata]",
            |doc| doc.refdata = doc.refdata.replace("state_dir =", "state_directory ="),
            "state_directory",
        ),
        (
            "[refdata.selection]",
            |doc| doc.refdata.push_str("evict_below = 1\n"),
            "evict_below",
        ),
        (
            "[metrics]",
            |doc| doc.metrics.push_str("path = \"/metrics\"\n"),
            "path",
        ),
        (
            "[ingress]",
            |doc| doc.ingress.push_str("reconnect_backoff = \"1s\"\n"),
            "reconnect_backoff",
        ),
        (
            "[adapter]",
            |doc| doc.adapter.push_str("credential = \"/x\"\n"),
            "credential",
        ),
    ];

    for (section, break_it, key) in cases {
        let mut doc = Doc::valid();
        break_it(&mut doc);
        let error = match Document::parse(&doc.render()) {
            Err(error) => error,
            Ok(_) => panic!("{section} accepted the unknown key `{key}`"),
        };
        let message = error.to_string();
        assert!(
            message.contains(key),
            "{section} refused the document without naming `{key}`: {message}"
        );
    }
}

#[test]
fn a_top_level_venue_key_is_a_load_error() {
    // The design's fourth adapter rule: everything venue-specific lives under
    // `[adapter.*]`, and a top-level venue key is a load error. It is
    // `deny_unknown_fields` on the document root that makes that a mechanism
    // rather than a request.
    let mut doc = Doc::valid();
    doc.root
        .push_str("api_key_path = \"/etc/a-publisher/key\"\n");
    let error = Document::parse(&doc.render()).expect_err("a top-level venue key is refused");
    assert!(error.to_string().contains("api_key_path"));
}

#[test]
fn the_free_tables_under_adapter_stay_free() {
    // The other half of the rule. An adapter reading a local directory, one
    // holding two credentialed APIs and one reading a chain RPC plus a local
    // socket have nothing useful in common, so forcing a shape on
    // `[adapter.upstream]` would move the sprawl up a level. What is checked is
    // the *name* `upstream`, which is what makes `[adapter.upstrem]` a refusal.
    let mut doc = Doc::valid();
    doc.adapter = "[adapter]\n\
                   kind = \"a-venue\"\n\
                   \n\
                   [adapter.upstream]\n\
                   whatever_this_venue_calls_it = 7\n\
                   nested = { deeper = [1, 2, 3] }\n"
        .to_owned();
    let document = Document::parse(&doc.render()).expect("the adapter's keys are the adapter's");
    assert_eq!(document.adapter.upstream.len(), 2);
}

// ---------------------------------------------------------------------------
// Values that are wrong about the wire.
// ---------------------------------------------------------------------------

#[test]
fn a_valid_document_resolves_end_to_end() {
    // The control for every refusal below, and the one test that proves the
    // composition actually composes: each section reaches the constructor of
    // whichever crate owns it, and what comes back is checked values rather
    // than written ones.
    let config = Document::parse(&Doc::valid().render())
        .expect("valid")
        .resolve()
        .expect("every section is acceptable to its owner");

    assert_eq!(config.venue, "a-venue");
    assert_eq!(config.feeds.len(), 1);
    let feed = &config.feeds[0];
    assert_eq!(feed.spec, FeedSpec::TopOfBook);
    assert_eq!(feed.channel_id, CHANNEL_ID);
    assert_eq!(feed.source_id.get(), SOURCE_ID);
    assert_eq!(feed.group, GROUP);
    assert_eq!(feed.mktdata_port, MKTDATA_PORT);
    assert_eq!(feed.refdata_port, REFDATA_PORT);
    assert_eq!(feed.heartbeat_interval, Duration::from_secs(1));
    assert_eq!(feed.definition_cycle, Duration::from_secs(30));
    assert_eq!(feed.manifest_cadence, Duration::from_secs(1));
    assert_eq!(feed.idle_guard, Duration::from_secs(60));
    // The TTL this document states, not a default: `Doc::valid` writes
    // `ttl = 1`, and a document that omitted the key would not resolve at all.
    assert_eq!(config.egress.ttl.get(), 1);
    assert_eq!(config.egress.pin, None);
    assert_eq!(config.refdata.selection.bootstrap_top_n(), 8);
    assert_eq!(config.refdata.selection.max_published(), 16);
    // Exactly the roles a top-of-book feed operates, and not the snapshot role
    // it does not: passing a role this publisher does not operate would assert
    // a channel that does not exist.
    assert_eq!(
        config.port_roles(),
        [
            dz_edge_core::PortRole::Mktdata,
            dz_edge_core::PortRole::Refdata
        ]
    );
    assert_eq!(feed_channels(&config), [("top-of-book", CHANNEL_ID)]);
}

#[test]
fn the_durations_default_to_the_values_the_design_states() {
    // Transcribed from the design's own configuration block, which is where a
    // reader would go to check them.
    let mut doc = Doc::valid();
    doc.feed = format!(
        "[[feed]]\n\
         spec = \"top-of-book\"\n\
         channel_id = {CHANNEL_ID}\n\
         source_id = {SOURCE_ID}\n\
         multicast_group = \"{GROUP}\"\n\
         mktdata_port = {MKTDATA_PORT}\n\
         refdata_port = {REFDATA_PORT}\n"
    );
    let config = Document::parse(&doc.render())
        .expect("valid")
        .resolve()
        .expect("resolvable");
    let feed = &config.feeds[0];
    assert_eq!(feed.heartbeat_interval, Duration::from_secs(1));
    assert_eq!(feed.definition_cycle, Duration::from_secs(30));
    assert_eq!(feed.manifest_cadence, Duration::from_secs(1));
    assert_eq!(feed.idle_guard, Duration::from_secs(60));
    // A feed with no `enabled` key is enabled, so a document that names one
    // feed publishes it.
    assert_eq!(config.feeds.len(), 1);
}

#[test]
fn a_duration_without_a_unit_is_refused_rather_than_guessed_at() {
    // One publisher suffixes its duration keys `_seconds` and takes integers,
    // so `30` is thirty of something and picking a unit for it is how a
    // heartbeat interval becomes thirty milliseconds.
    let mut doc = Doc::valid();
    doc.feed = doc
        .feed
        .replace("heartbeat_interval = \"1s\"", "heartbeat_interval = \"1\"");
    let error = Document::parse(&doc.render()).expect_err("`1` has no unit");
    assert!(error.to_string().contains("no unit"), "{error}");
}

#[test]
fn a_depth_feed_resolves_with_the_three_port_roles_it_operates() {
    // The other half of `a_valid_document_resolves_end_to_end`. The depth
    // specification is named by `dz_edge_mbp::MarketByPrice`'s own
    // `Feed::NAME`, and what distinguishes it here is the third port role: a
    // subscriber to a depth feed holds a book that only exists because it
    // applied every message in order, so it needs somewhere to recover from.
    let config = Document::parse(&Doc::valid().feed(Doc::depth_feed_block()).render())
        .expect("valid")
        .resolve()
        .expect("resolvable");

    let feed = &config.feeds[0];
    assert_eq!(feed.spec, FeedSpec::MarketByPrice);
    assert_eq!(feed.spec.as_str(), "market-by-price");
    assert_eq!(feed.snapshot_port, Some(harness::DEPTH_SNAPSHOT_PORT));
    assert!(feed.spec.has_snapshot_port());
    assert_eq!(
        config.port_roles(),
        [PortRole::Mktdata, PortRole::Refdata, PortRole::Snapshot]
    );
    assert_eq!(
        feed_channels(&config),
        [("market-by-price", harness::DEPTH_CHANNEL_ID)]
    );
}

/// A market-by-order block resolves with its three ports and its cycle, and
/// the snapshot port rules apply to it as they do to market-by-price.
///
/// **The revert:** `has_snapshot_port` false for `MarketByOrder`. The first
/// document is refused as `SnapshotPortNotCarried`.
#[test]
fn a_market_by_order_block_resolves_with_three_ports_and_is_refused_without_its_snapshot_port() {
    let resolve = |block: String| {
        Document::parse(&Doc::valid().feed(block).render())
            .expect("parses")
            .resolve()
    };

    let config = resolve(Doc::order_feed_block()).expect("three ports and a cycle");
    let feed = &config.feeds[0];
    assert_eq!(feed.spec, FeedSpec::MarketByOrder);
    assert_eq!(feed.spec.as_str(), "market-by-order");
    assert_eq!(feed.snapshot_port, Some(harness::DEPTH_SNAPSHOT_PORT));
    assert_eq!(feed.snapshot_cycle, Some(Duration::from_secs(15)));
    assert_eq!(
        config.port_roles(),
        [PortRole::Mktdata, PortRole::Refdata, PortRole::Snapshot]
    );

    let without_snapshot_port = Doc::order_feed_block()
        .lines()
        .filter(|line| !line.starts_with("snapshot_port") && !line.starts_with("snapshot_cycle"))
        .fold(String::new(), |mut text, line| {
            text.push_str(line);
            text.push('\n');
            text
        });
    let error = resolve(without_snapshot_port).unwrap_err();
    assert!(
        matches!(
            error,
            StartupError::SnapshotPortRequired {
                spec: "market-by-order"
            }
        ),
        "{error}"
    );

    let colliding = Doc::order_feed_block().replace(
        &format!("snapshot_port = {}", harness::DEPTH_SNAPSHOT_PORT),
        &format!("snapshot_port = {}", harness::DEPTH_MKTDATA_PORT),
    );
    let error = resolve(colliding).unwrap_err();
    assert!(
        matches!(
            error,
            StartupError::PortsCollide {
                left: "mktdata_port",
                right: "snapshot_port",
                ..
            }
        ),
        "{error}"
    );
}

/// A shard carries at most one depth feed, and the refusal names the shard
/// and both specifications. Top-of-book beside market-by-order resolves.
///
/// **The revert:** count only market-by-price blocks per shard. The first
/// document resolves.
#[test]
fn a_shard_naming_both_depth_feeds_is_refused_by_name() {
    // The order block on ports and a `Channel ID` of its own, so nothing but
    // the shard rule is in its way.
    let order_block = Doc::order_feed_block()
        .replace(
            &format!("channel_id = {DEPTH_CHANNEL_ID}"),
            "channel_id = 7",
        )
        .replace(
            &format!("mktdata_port = {}", harness::DEPTH_MKTDATA_PORT),
            "mktdata_port = 30041",
        )
        .replace(
            &format!("refdata_port = {}", harness::DEPTH_REFDATA_PORT),
            "refdata_port = 30042",
        )
        .replace(
            &format!("snapshot_port = {}", harness::DEPTH_SNAPSHOT_PORT),
            "snapshot_port = 30043",
        );
    let resolve = |blocks: String| {
        Document::parse(&Doc::valid().feed(blocks).render())
            .expect("parses")
            .resolve()
    };

    let error = resolve(format!("{}\n{order_block}", Doc::depth_feed_block())).unwrap_err();
    let message = error.to_string();
    assert!(
        matches!(
            &error,
            StartupError::TwoDepthFeedsOnOneShard {
                shard,
                first: "market-by-price",
                second: "market-by-order",
            } if shard == "default"
        ),
        "{error}"
    );
    for named in ["default", "market-by-price", "market-by-order"] {
        assert!(message.contains(named), "{message}");
    }

    let config = resolve(format!("{}\n{order_block}", Doc::valid().feed))
        .expect("top-of-book and one depth feed on one shard");
    let specs: Vec<FeedSpec> = config.feeds.iter().map(|feed| feed.spec).collect();
    assert_eq!(specs, [FeedSpec::TopOfBook, FeedSpec::MarketByOrder]);
}

/// An order-intent block resolves with its two ports, and each snapshot key is
/// refused on it by the rule that already reads `has_snapshot_port`: a port,
/// a cycle and a rate for a role the feed does not carry are keys nobody
/// reads. No check is new; the feed only has to answer `false`.
///
/// **The revert:** `has_snapshot_port` true for `OrderIntent`. The first
/// document is refused as `SnapshotPortRequired`.
#[test]
fn an_order_intent_block_resolves_with_two_ports_and_refuses_every_snapshot_key() {
    let resolve = |block: String| {
        Document::parse(&Doc::valid().feed(block).render())
            .expect("parses")
            .resolve()
    };

    let config = resolve(Doc::order_intent_block()).expect("two ports");
    let feed = &config.feeds[0];
    assert_eq!(feed.spec, FeedSpec::OrderIntent);
    assert_eq!(feed.spec.as_str(), "order-intent");
    assert_eq!(feed.channel_id, harness::INTENT_CHANNEL_ID);
    assert_eq!(feed.mktdata_port, harness::INTENT_MKTDATA_PORT);
    assert_eq!(feed.refdata_port, harness::INTENT_REFDATA_PORT);
    assert_eq!(feed.snapshot_port, None);
    assert_eq!(feed.snapshot_cycle, None);
    assert_eq!(config.port_roles(), [PortRole::Mktdata, PortRole::Refdata]);
    assert_eq!(
        feed_channels(&config),
        [("order-intent", harness::INTENT_CHANNEL_ID)]
    );

    let error = resolve(format!(
        "{}snapshot_port = 30053\n",
        Doc::order_intent_block()
    ))
    .unwrap_err();
    assert!(
        matches!(
            error,
            StartupError::SnapshotPortNotCarried {
                spec: "order-intent",
                port: 30053,
            }
        ),
        "{error}"
    );
    let error = resolve(format!(
        "{}snapshot_cycle = \"5s\"\n",
        Doc::order_intent_block()
    ))
    .unwrap_err();
    assert!(
        matches!(
            error,
            StartupError::SnapshotCycleWithoutPort {
                spec: "order-intent"
            }
        ),
        "{error}"
    );
    let error = resolve(format!(
        "{}snapshot_rate = 800\n",
        Doc::order_intent_block()
    ))
    .unwrap_err();
    assert!(
        matches!(
            error,
            StartupError::SnapshotRateWithoutPort {
                spec: "order-intent"
            }
        ),
        "{error}"
    );
}

/// An order-intent block off `Channel ID` 0 is refused, naming the shard and
/// the ID. On 0 it resolves, and a top-of-book block on 1 beside it still
/// does: the rule is order-intent's alone.
///
/// **The revert:** check `channel_id` against 0 for every specification. The
/// top-of-book block on 1 is refused.
#[test]
fn an_order_intent_block_off_channel_zero_is_refused_by_name() {
    let resolve = |blocks: String| {
        Document::parse(&Doc::valid().feed(blocks).render())
            .expect("parses")
            .resolve()
    };
    let off_zero = Doc::order_intent_block().replace(
        &format!("channel_id = {}", harness::INTENT_CHANNEL_ID),
        "channel_id = 1",
    );
    let error = resolve(off_zero).unwrap_err();
    assert!(
        matches!(
            &error,
            StartupError::OrderIntentChannelNotZero { shard, channel_id: 1 } if shard == "default"
        ),
        "{error}"
    );
    let message = error.to_string();
    for named in [
        "order-intent",
        "default",
        "channel_id = 1",
        "channel_id = 0",
    ] {
        assert!(message.contains(named), "{message}");
    }

    let top_of_book_on_one = Doc::valid()
        .feed
        .replace(&format!("channel_id = {CHANNEL_ID}"), "channel_id = 1");
    let config = resolve(format!(
        "{top_of_book_on_one}\n{}",
        Doc::order_intent_block()
    ))
    .expect("order-intent on 0 beside top-of-book on 1");
    let channels: Vec<(FeedSpec, u8)> = config
        .feeds
        .iter()
        .map(|feed| (feed.spec, feed.channel_id))
        .collect();
    assert_eq!(
        channels,
        [(FeedSpec::TopOfBook, 1), (FeedSpec::OrderIntent, 0)]
    );
}

/// One `[[feed]]` block for `order-intent` on a named shard.
fn intent_block_on(shard: &str, source_id: u16, mktdata: u16, refdata: u16) -> String {
    format!(
        "[[feed]]\n\
         spec = \"order-intent\"\n\
         enabled = true\n\
         shard = \"{shard}\"\n\
         channel_id = 0\n\
         source_id = {source_id}\n\
         multicast_group = \"{GROUP}\"\n\
         mktdata_port = {mktdata}\n\
         refdata_port = {refdata}\n"
    )
}

/// Order-intent on two shards is refused, naming both, whatever their
/// `Source ID`s. The specification uses one `Source ID` per venue, so a
/// second shard would split a signer's actions across two and send an
/// account-wide cancel as two events. The message says why and what to do.
///
/// Under one `Source ID` the second shard's claim on `Channel ID` 0 would be
/// refused anyway, as `DuplicateChannelId`. This refusal comes first,
/// because it names the remedy.
///
/// **The revert:** drop the order-intent check from `Config::resolve`. The
/// two shards under two `Source ID`s resolve, and the pair under one is
/// refused as `DuplicateChannelId`.
#[test]
fn a_second_order_intent_shard_is_refused_naming_both_shards() {
    let resolve = |blocks: String| {
        Document::parse(&Doc::valid().feed(blocks).render())
            .expect("parses")
            .resolve()
    };

    for (a, b) in [
        (harness::ENGINE_A_SOURCE_ID, harness::ENGINE_B_SOURCE_ID),
        (SOURCE_ID, SOURCE_ID),
    ] {
        let blocks = format!(
            "{}\n{}",
            intent_block_on(harness::SHARD_A, a, 30051, 30052),
            intent_block_on(harness::SHARD_B, b, 30061, 30062)
        );
        let error = resolve(blocks).unwrap_err();
        assert!(
            matches!(
                &error,
                StartupError::OrderIntentOnTwoShards { first_shard, second_shard }
                    if first_shard == harness::SHARD_A && second_shard == harness::SHARD_B
            ),
            "{error}"
        );
        let message = error.to_string();
        for named in [
            harness::SHARD_A,
            harness::SHARD_B,
            "`order-intent`",
            "one `Source ID` per venue",
            "on one shard only",
        ] {
            assert!(message.contains(named), "{message}");
        }
    }
}

/// A document with order-intent on two shards, one of which lacks a block
/// the other has, is told about the order-intent shards and not about the
/// missing block. Adding the missing block would only lead to this refusal,
/// so it is the one worth hearing first.
///
/// **The revert:** run the order-intent check after
/// `check_shards_carry_the_same_specifications`. The document is refused as
/// `ShardSpecsDisagree`, naming `beta` and `top-of-book`.
#[test]
fn order_intent_on_two_shards_is_named_before_a_shard_missing_a_feed() {
    // The default shard carries top-of-book and order-intent; `beta` carries
    // order-intent alone, under its own `Source ID` and ports, so no
    // `Source ID` or `Channel ID` rule refuses it first.
    let blocks = format!(
        "{}\n{}\n{}",
        Doc::valid().feed,
        Doc::order_intent_block(),
        intent_block_on(harness::SHARD_B, harness::ENGINE_B_SOURCE_ID, 30061, 30062)
    );
    let error = Document::parse(&Doc::valid().feed(blocks).render())
        .expect("parses")
        .resolve()
        .unwrap_err();
    assert!(
        matches!(
            &error,
            StartupError::OrderIntentOnTwoShards { first_shard, second_shard }
                if first_shard == "default" && second_shard == harness::SHARD_B
        ),
        "{error}"
    );
}

/// The order-intent document `BRINGING-UP-A-FEED.md` shows loads as
/// written: one order-intent block on the default shard and one file-tail
/// input. The guide presents it as a process's whole document, so an
/// operator copying it gets a document that resolves.
///
/// **The revert:** give the sample's block `channel_id = 1`, or add a second
/// order-intent block on a named shard. The load refuses it.
#[test]
fn the_guides_order_intent_document_loads() {
    let guide = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../BRINGING-UP-A-FEED.md"
    ))
    .expect("the guide at the repository root");
    // The one TOML block in the guide that names the feed, with the list
    // item's two-space indent taken off.
    let sample: Vec<&str> = guide
        .split("```toml\n")
        .skip(1)
        .filter_map(|after| after.split_once("```").map(|(block, _)| block))
        .filter(|block| block.contains("spec = \"order-intent\""))
        .collect();
    assert_eq!(sample.len(), 1, "one order-intent document in the guide");
    let document: String = sample[0]
        .lines()
        .map(|line| line.strip_prefix("  ").unwrap_or(line))
        .collect::<Vec<_>>()
        .join("\n");

    let config = Document::parse(&document)
        .expect("parses")
        .resolve()
        .expect("resolves");
    let feeds: Vec<(FeedSpec, &str, u8)> = config
        .feeds
        .iter()
        .map(|feed| (feed.spec, feed.shard.as_str(), feed.channel_id))
        .collect();
    assert_eq!(feeds, [(FeedSpec::OrderIntent, "default", 0)]);
    assert_eq!(config.sources.len(), 1);
}

/// Order-intent is not a depth feed: one shard with top-of-book,
/// market-by-order and order-intent resolves, and the one-depth-feed rule does
/// not count it.
///
/// **The revert:** count `OrderIntent` in the one-depth-feed pass. The
/// document is refused as `TwoDepthFeedsOnOneShard`.
#[test]
fn order_intent_is_not_a_depth_feed() {
    let blocks = format!(
        "{}\n{}\n{}",
        Doc::valid().feed,
        Doc::order_feed_block(),
        Doc::order_intent_block()
    );
    let config = Document::parse(&Doc::valid().feed(blocks).render())
        .expect("parses")
        .resolve()
        .expect("top-of-book, one depth feed and order-intent on one shard");
    let specs: Vec<FeedSpec> = config.feeds.iter().map(|feed| feed.spec).collect();
    assert_eq!(
        specs,
        [
            FeedSpec::TopOfBook,
            FeedSpec::MarketByOrder,
            FeedSpec::OrderIntent
        ]
    );
    assert!(config.feeds.iter().all(|feed| feed.shard.is_default()));
}

/// A perp-stats block resolves with its two ports, and each snapshot key is
/// refused on it by the rules that already read `has_snapshot_port`: the pass
/// is the recovery, so there is no snapshot port role to configure.
///
/// **The revert:** `has_snapshot_port` true for `PerpStats`. The first
/// document is refused as `SnapshotPortRequired`.
#[test]
fn a_perp_stats_block_resolves_with_two_ports_and_refuses_the_snapshot_keys() {
    let resolve = |block: String| {
        Document::parse(&Doc::valid().feed(block).render())
            .expect("parses")
            .resolve()
    };

    let config = resolve(Doc::perp_stats_block()).expect("two ports");
    let feed = &config.feeds[0];
    assert_eq!(feed.spec, FeedSpec::PerpStats);
    assert_eq!(feed.spec.as_str(), "perp-stats");
    assert_eq!(feed.channel_id, harness::PERP_STATS_CHANNEL_ID);
    assert_eq!(feed.mktdata_port, harness::PERP_STATS_MKTDATA_PORT);
    assert_eq!(feed.refdata_port, harness::PERP_STATS_REFDATA_PORT);
    assert_eq!(feed.snapshot_port, None);
    assert_eq!(feed.snapshot_cycle, None);
    assert_eq!(config.port_roles(), [PortRole::Mktdata, PortRole::Refdata]);
    assert_eq!(
        feed_channels(&config),
        [("perp-stats", harness::PERP_STATS_CHANNEL_ID)]
    );

    let error = resolve(format!(
        "{}snapshot_port = 30073\n",
        Doc::perp_stats_block()
    ))
    .unwrap_err();
    assert!(
        matches!(
            error,
            StartupError::SnapshotPortNotCarried {
                spec: "perp-stats",
                port: 30073,
            }
        ),
        "{error}"
    );
    let error = resolve(format!(
        "{}snapshot_cycle = \"5s\"\n",
        Doc::perp_stats_block()
    ))
    .unwrap_err();
    assert!(
        matches!(
            error,
            StartupError::SnapshotCycleWithoutPort { spec: "perp-stats" }
        ),
        "{error}"
    );
}

/// A shard that names perp-stats names no other feed: beside top-of-book the
/// refusal names the shard and `top-of-book`, and beside order-intent it
/// names `order-intent`. Two shards each naming perp-stats alone resolve,
/// one engine each under its own `Source ID`, which is the documented
/// deployment.
///
/// **The revert:** skip the check. Both mixed documents resolve.
#[test]
fn a_shard_naming_perp_stats_and_another_feed_is_refused_by_name() {
    let resolve = |blocks: String| {
        Document::parse(&Doc::valid().feed(blocks).render())
            .expect("parses")
            .resolve()
    };

    let beside_top_of_book = format!("{}\n{}", Doc::valid().feed, Doc::perp_stats_block());
    let error = resolve(beside_top_of_book).unwrap_err();
    assert!(
        matches!(
            &error,
            StartupError::PerpStatsNotAlone { shard, other: "top-of-book" } if shard == "default"
        ),
        "{error}"
    );
    let message = error.to_string();
    for named in ["default", "perp-stats", "top-of-book"] {
        assert!(message.contains(named), "{message}");
    }

    let beside_order_intent = format!("{}\n{}", Doc::perp_stats_block(), Doc::order_intent_block());
    let error = resolve(beside_order_intent).unwrap_err();
    assert!(
        matches!(
            &error,
            StartupError::PerpStatsNotAlone { shard, other: "order-intent" } if shard == "default"
        ),
        "{error}"
    );

    let block = |shard: &str, source_id: u16, mktdata: u16, refdata: u16| {
        format!(
            "[[feed]]\n\
             spec = \"perp-stats\"\n\
             enabled = true\n\
             shard = \"{shard}\"\n\
             channel_id = 0\n\
             source_id = {source_id}\n\
             multicast_group = \"{GROUP}\"\n\
             mktdata_port = {mktdata}\n\
             refdata_port = {refdata}\n"
        )
    };
    let two_engines = format!(
        "{}\n{}",
        block(harness::ENGINE_A, harness::ENGINE_A_SOURCE_ID, 30071, 30072),
        block(harness::ENGINE_B, harness::ENGINE_B_SOURCE_ID, 30081, 30082)
    );
    let config = resolve(two_engines).expect("two shards, each carrying perp-stats alone");
    let claims: Vec<(FeedSpec, &str, u16)> = config
        .feeds
        .iter()
        .map(|feed| (feed.spec, feed.shard.as_str(), feed.source_id.get()))
        .collect();
    assert_eq!(
        claims,
        [
            (
                FeedSpec::PerpStats,
                harness::ENGINE_A,
                harness::ENGINE_A_SOURCE_ID
            ),
            (
                FeedSpec::PerpStats,
                harness::ENGINE_B,
                harness::ENGINE_B_SOURCE_ID
            ),
        ]
    );
}

/// A perp-stats process's polled input states `deliver_unchanged = true`,
/// or the publisher refuses, naming where the key goes. A `[[source]]` block
/// that omits it, one that states `false`, and `[adapter.upstream]` without
/// it are each refused; stated `true`, each resolves. A top-of-book process
/// polling without the key still resolves, since a catalogue's rule is the
/// transport's default.
///
/// **The revert:** skip `check_perp_stats_polls`. Every document resolves.
#[test]
fn a_perp_stats_poll_without_deliver_unchanged_is_refused() {
    let poll = |name: &str, keys: &str| {
        format!(
            "[[source]]\nname = \"{name}\"\ningress = \"poll\"\nrole = \"primary\"\n\
             [source.upstream]\nendpoint = \"https://192.0.2.30/info\"\n\
             poll_interval = \"1s\"\n{keys}\n"
        )
    };
    let blocks = |keys: &str| {
        with_blocks("connect_timeout = \"5s\"\n", &poll("stats", keys))
            .feed(Doc::perp_stats_block())
    };

    for keys in ["", "deliver_unchanged = false\n"] {
        let error = resolve(&blocks(keys)).unwrap_err();
        assert!(
            matches!(
                &error,
                StartupError::PerpStatsPollSkipsUnchanged { table }
                    if table.contains("[source.upstream]") && table.contains("`stats`")
            ),
            "{keys:?}: {error}"
        );
        let message = error.to_string();
        for named in ["deliver_unchanged = true", "perp-stats", "liveness"] {
            assert!(message.contains(named), "{message}");
        }
    }
    resolve(&blocks("deliver_unchanged = true\n")).expect("every poll a pass");

    let one_input = |keys: &str| {
        Doc::valid()
            .feed(Doc::perp_stats_block())
            .ingress("[ingress]\nkind = \"poll\"\n")
            .adapter(format!(
                "[adapter]\nkind = \"a-venue\"\n\n[adapter.upstream]\n\
                 endpoint = \"https://192.0.2.30/info\"\npoll_interval = \"1s\"\n{keys}"
            ))
    };
    let error = resolve(&one_input("")).unwrap_err();
    assert!(
        matches!(
            &error,
            StartupError::PerpStatsPollSkipsUnchanged { table } if table == "`[adapter.upstream]`"
        ),
        "{error}"
    );
    resolve(&one_input("deliver_unchanged = true\n")).expect("every poll a pass");

    let catalogue =
        with_blocks("connect_timeout = \"5s\"\n", &poll("catalogue", "")).feed(Doc::valid().feed);
    resolve(&catalogue).expect("top-of-book keeps the transport's default");
}

#[test]
fn a_depth_feed_with_no_snapshot_port_is_refused() {
    // Refused rather than run without one. A subscriber that lost a datagram
    // would have nowhere to recover from, and the publisher would look healthy
    // the whole time.
    let block = Doc::depth_feed_block()
        .lines()
        .filter(|line| !line.starts_with("snapshot_port"))
        .fold(String::new(), |mut text, line| {
            text.push_str(line);
            text.push('\n');
            text
        });
    let error = Document::parse(&Doc::valid().feed(block).render())
        .expect("parses")
        .resolve()
        .unwrap_err();
    assert!(
        matches!(
            error,
            StartupError::SnapshotPortRequired {
                spec: "market-by-price"
            }
        ),
        "{error}"
    );
}

#[test]
fn a_top_of_book_feed_with_a_snapshot_port_is_refused() {
    // The other direction, and it is the audit's failure in miniature: a key
    // nobody reads. An operator who wrote a port believes something is
    // listening on it, and top-of-book has no snapshot port role at all.
    let error = Document::parse(
        &Doc::valid()
            .feed(format!("{}snapshot_port = 30003\n", Doc::valid().feed))
            .render(),
    )
    .expect("parses")
    .resolve()
    .unwrap_err();
    assert!(
        matches!(
            error,
            StartupError::SnapshotPortNotCarried {
                spec: "top-of-book",
                port: 30003
            }
        ),
        "{error}"
    );
}

#[test]
fn both_feeds_in_one_document_resolve() {
    // `[[feed]]` is an array because a publisher may emit several, which one
    // existing publisher expresses as repeated blocks and another as four
    // differently-named sections.
    let doc = Doc::valid();
    let both = format!("{}\n{}", doc.feed, Doc::depth_feed_block());
    let config = Document::parse(&doc.feed(both).render())
        .expect("valid")
        .resolve()
        .expect("two feeds is what the array is for");

    assert_eq!(config.feeds.len(), 2);
    assert_eq!(config.feeds[0].spec, FeedSpec::TopOfBook);
    assert_eq!(config.feeds[1].spec, FeedSpec::MarketByPrice);
    // The union, deduplicated: the metrics crate pre-creates one child series
    // per role and per channel, so an omission leaves a panel blank and an
    // extra asserts a channel that does not exist.
    assert_eq!(
        config.port_roles(),
        [PortRole::Mktdata, PortRole::Refdata, PortRole::Snapshot]
    );
    assert_eq!(
        feed_channels(&config),
        [
            ("top-of-book", harness::CHANNEL_ID),
            ("market-by-price", harness::DEPTH_CHANNEL_ID)
        ]
    );
}

/// Two matching engines, each on `Channel ID` 0 with ports of their own,
/// resolve; a port in common between them, the two `Channel ID` rules within
/// one `Source ID`, and a shard stating two `Source ID`s are each refused.
#[test]
fn two_engines_on_one_channel_id_resolve_and_a_shared_port_between_them_is_refused() {
    let resolve = |blocks: String| {
        Document::parse(&Doc::valid().feed(blocks).render())
            .expect("parses")
            .resolve()
    };
    let blocks = harness::two_source_id_blocks();

    let config = resolve(blocks.clone()).expect("two engines on Channel ID 0 resolve");
    assert_eq!(config.feeds.len(), 4);
    let ids: Vec<u16> = config.source_ids().iter().map(|id| id.get()).collect();
    assert_eq!(
        ids,
        [harness::ENGINE_A_SOURCE_ID, harness::ENGINE_B_SOURCE_ID]
    );

    // `engine-b`'s Top-of-Book market-data port is `engine-a`'s. The group
    // differs, and does not help: it is not in a channel instance's key.
    let shared = blocks.replacen(
        &format!("mktdata_port = {}", harness::ENGINE_B_MKTDATA_PORT),
        &format!("mktdata_port = {}", harness::ENGINE_A_MKTDATA_PORT),
        1,
    );
    match resolve(shared) {
        Err(StartupError::ChannelInstancePortShared {
            channel_id,
            port,
            first_shard,
            second_shard,
            ..
        }) => {
            assert_eq!(channel_id, harness::ENGINE_CHANNEL_ID);
            assert_eq!(port, harness::ENGINE_A_MKTDATA_PORT);
            assert_eq!(&*first_shard, harness::ENGINE_A);
            assert_eq!(&*second_shard, harness::ENGINE_B);
        }
        other => panic!("expected the shared port, got {other:?}"),
    }

    // Both shards on 32768: one engine's two instrument sets on one ID. As
    // the blocks are ordered, `engine-b`'s Top-of-Book meets `engine-a`'s
    // first, one feed written twice; with `engine-b`'s depth block first, it
    // meets `engine-a`'s Top-of-Book, two shards on one ID. Both carry the
    // `Source ID` they share.
    let one_engine = |blocks: String| {
        blocks.replace(
            &format!("source_id = {}", harness::ENGINE_B_SOURCE_ID),
            &format!("source_id = {}", harness::ENGINE_A_SOURCE_ID),
        )
    };
    match resolve(one_engine(blocks.clone())) {
        Err(StartupError::DuplicateChannelId { source_id, .. }) => {
            assert_eq!(source_id, harness::ENGINE_A_SOURCE_ID);
        }
        other => panic!("expected one feed's channel written twice, got {other:?}"),
    }
    let mut reordered = harness::two_source_id_block_list();
    reordered.swap(2, 3);
    match resolve(one_engine(reordered.join("\n"))) {
        Err(StartupError::ChannelIdOnTwoShards { source_id, .. }) => {
            assert_eq!(source_id, harness::ENGINE_A_SOURCE_ID);
        }
        other => panic!("expected two shards on one Channel ID, got {other:?}"),
    }

    // `engine-b`'s two blocks on 32769 and 32770.
    let last = blocks
        .rfind(&format!("source_id = {}", harness::ENGINE_B_SOURCE_ID))
        .expect("engine-b's depth block");
    let mut disagreeing = blocks.clone();
    disagreeing.replace_range(
        last..last + "source_id = 32769".len(),
        &format!("source_id = {}", harness::ENGINE_B_SOURCE_ID + 1),
    );
    match resolve(disagreeing) {
        Err(StartupError::ShardSourceIdsDisagree {
            shard,
            one,
            another,
            ..
        }) => {
            assert_eq!(shard, harness::ENGINE_B);
            assert_eq!((one, another), (32_769, 32_770));
        }
        other => panic!("expected a shard stating two Source IDs, got {other:?}"),
    }
}

/// Two engines on one group, each a Top-of-Book block on a `Channel ID` of
/// its own, with one port in common, are refused; one engine's two shards so
/// placed, and two engines on distinct ports, resolve.
///
/// The wire tells the two apart by `Channel ID`. The recorder feed and the
/// in-repo parsers take one group and one port per role, so a shared port
/// would put both engines in one archive and one subscriber's state.
///
/// **The revert:** drop the group check, and the shared port resolves.
/// Check it before the `Channel ID` rules, and a port shared on one ID is
/// misnamed.
#[test]
fn two_engines_on_one_group_may_not_share_a_port_whatever_their_channel_id() {
    use harness::{ENGINE_A, ENGINE_A_SOURCE_ID, ENGINE_B, ENGINE_B_SOURCE_ID};

    let block = |shard: &str, source_id: u16, channel_id: u8, ports: [u16; 2]| {
        format!(
            "[[feed]]\n\
             spec = \"top-of-book\"\n\
             enabled = true\n\
             shard = \"{shard}\"\n\
             channel_id = {channel_id}\n\
             source_id = {source_id}\n\
             multicast_group = \"{GROUP}\"\n\
             mktdata_port = {}\n\
             refdata_port = {}\n",
            ports[0], ports[1]
        )
    };
    let on = |b_channel_id: u8, b_source_id: u16, b_ports: [u16; 2]| {
        let blocks = format!(
            "{}\n{}",
            block(ENGINE_A, ENGINE_A_SOURCE_ID, 0, [30_101, 30_102]),
            block(ENGINE_B, b_source_id, b_channel_id, b_ports),
        );
        Document::parse(&Doc::valid().feed(blocks).render())
            .expect("parses")
            .resolve()
    };
    let resolve = |b_source_id: u16, b_ports: [u16; 2]| on(1, b_source_id, b_ports);

    // `engine-b`'s refdata port is `engine-a`'s market-data port.
    let shared = [30_201, 30_101];
    let error = resolve(ENGINE_B_SOURCE_ID, shared).expect_err("two engines on one port");
    let message = error.to_string();
    match error {
        StartupError::SourceIdsShareAPort {
            group,
            port,
            first_shard,
            one,
            second_shard,
            another,
            ..
        } => {
            assert_eq!(group, GROUP);
            assert_eq!(port, 30_101);
            assert_eq!(first_shard, ENGINE_A);
            assert_eq!(second_shard, ENGINE_B);
            assert_eq!((one, another), (ENGINE_A_SOURCE_ID, ENGINE_B_SOURCE_ID));
        }
        other => panic!("expected two engines sharing a port, got {other:?}"),
    }
    assert!(
        message.contains("give one of them its own ports"),
        "{message}"
    );

    // One engine may put two shards on one port set: one archive, one engine.
    resolve(ENGINE_A_SOURCE_ID, shared).expect("one engine's two shards share a port");
    // Two engines on one group, each on ports of its own.
    resolve(ENGINE_B_SOURCE_ID, [30_201, 30_202]).expect("two engines on distinct ports");

    // On one `Channel ID` the shared port is one channel instance, the worse
    // failure, and is named as that.
    assert!(
        matches!(
            on(0, ENGINE_B_SOURCE_ID, shared),
            Err(StartupError::ChannelInstancePortShared { port: 30_101, .. })
        ),
        "a port shared on one Channel ID is a channel instance's"
    );
}

#[test]
fn two_feeds_naming_different_source_ids_are_refused() {
    // Two blocks of the default shard. A shard publishes one matching engine,
    // so obeying either of two would put one engine's instruments under
    // another engine's identity on one of its feeds.
    let doc = Doc::valid();
    let other = Doc::depth_feed_block().replace(
        &format!("source_id = {SOURCE_ID}"),
        &format!("source_id = {}", SOURCE_ID + 1),
    );
    let both = format!("{}\n{other}", doc.feed);
    let error = Document::parse(&doc.feed(both).render())
        .expect("parses")
        .resolve()
        .unwrap_err();
    assert!(
        matches!(
            &error,
            StartupError::ShardSourceIdsDisagree { shard, .. } if shard == "default"
        ),
        "{error}"
    );
}

#[test]
fn a_feed_specification_this_build_has_no_codec_for_names_the_ones_it_has() {
    // A token no codec crate spells. Named rather than defaulted, and the
    // message lists every specification that does resolve. Market-by-order
    // was this test's example until it became a feed this build composes.
    let error = Document::parse(
        &Doc::valid()
            .edit_feed("spec = \"top-of-book\"", "spec = \"market-by-quote\"")
            .render(),
    )
    .expect("the document parses")
    .resolve()
    .expect_err("this build has no such codec");
    let message = error.to_string();
    assert!(message.contains("market-by-quote"), "{message}");
    assert!(message.contains("top-of-book"), "{message}");
    assert!(message.contains("market-by-price"), "{message}");
    assert!(message.contains("market-by-order"), "{message}");
    assert!(matches!(error, StartupError::UnsupportedFeedSpec { .. }));
}

#[test]
fn a_source_id_the_registry_reserves_is_refused() {
    // Zero is reserved and MUST NOT reach the wire, and it is exactly what a
    // half-read configuration file hands you. A publisher with no valid
    // identity must fail at startup rather than fail conformance on every
    // message it ever sends.
    for reserved in [0, 1024, 32767] {
        let mut doc = Doc::valid();
        doc.feed = doc.feed.replace(
            &format!("source_id = {SOURCE_ID}"),
            &format!("source_id = {reserved}"),
        );
        let error = Document::parse(&doc.render())
            .expect("parses")
            .resolve()
            .unwrap_err();
        assert!(
            matches!(error, StartupError::BadSourceId { source_id } if source_id == reserved),
            "source_id {reserved} was accepted: {error}"
        );
        // The message names the ranges, because the operator's next question is
        // which value to write.
        let message = error.to_string();
        assert!(message.contains("1-1023"), "{message}");
        assert!(message.contains("32768-65535"), "{message}");
    }
}

#[test]
fn a_group_that_is_not_a_multicast_address_is_refused() {
    let mut doc = Doc::valid();
    doc.feed = doc.feed.replace(
        &format!("multicast_group = \"{GROUP}\""),
        "multicast_group = \"203.0.113.9\"",
    );
    let error = Document::parse(&doc.render())
        .expect("parses")
        .resolve()
        .unwrap_err();
    assert!(
        matches!(error, StartupError::NotMulticast { .. }),
        "{error}"
    );
}

#[test]
fn two_port_roles_on_one_port_are_refused() {
    // The port is what separates the roles - the specification mandates one
    // group with distinct destination ports - and the channel instance a
    // subscriber tracks is keyed on it. Two roles on one port interleave two
    // independent sequence series into one that goes backwards on every
    // alternation.
    let mut doc = Doc::valid();
    doc.feed = doc.feed.replace(
        &format!("refdata_port = {REFDATA_PORT}"),
        &format!("refdata_port = {MKTDATA_PORT}"),
    );
    let error = Document::parse(&doc.render())
        .expect("parses")
        .resolve()
        .unwrap_err();
    assert!(
        matches!(error, StartupError::PortsCollide { port, .. } if port == MKTDATA_PORT),
        "{error}"
    );
}

#[test]
fn a_zero_port_is_refused() {
    let mut doc = Doc::valid();
    doc.feed = doc.feed.replace(
        &format!("mktdata_port = {MKTDATA_PORT}"),
        "mktdata_port = 0",
    );
    let error = Document::parse(&doc.render())
        .expect("parses")
        .resolve()
        .unwrap_err();
    assert!(
        matches!(
            error,
            StartupError::ZeroPort {
                key: "mktdata_port"
            }
        ),
        "{error}"
    );
}

#[test]
fn a_document_with_no_enabled_feed_is_refused() {
    let mut doc = Doc::valid();
    doc.feed = doc.feed.replace("enabled = true", "enabled = false");
    let error = Document::parse(&doc.render())
        .expect("parses")
        .resolve()
        .unwrap_err();
    assert!(matches!(error, StartupError::NoEnabledFeed), "{error}");
}

#[test]
fn two_feed_blocks_naming_one_specification_are_refused() {
    let mut doc = Doc::valid();
    let one = doc.feed.clone();
    doc.feed = format!("{one}\n{one}");
    let error = Document::parse(&doc.render())
        .expect("parses")
        .resolve()
        .unwrap_err();
    assert!(
        matches!(error, StartupError::DuplicateFeedShard { .. }),
        "{error}"
    );
}

/// Two blocks of one specification on **different** shards resolve.
///
/// The whole change, in one assertion. This was refused outright until the gate
/// lifted, and everything before it was ordered so that lifting it would not
/// produce a publisher that starts and is wrong on the wire.
#[test]
fn two_blocks_of_one_specification_on_different_shards_resolve() {
    let mut doc = Doc::valid();
    let second = doc
        .feed
        .replace(
            &format!("channel_id = {CHANNEL_ID}"),
            "channel_id = 9\nshard = \"beta\"",
        )
        .replace(
            &format!("mktdata_port = {MKTDATA_PORT}"),
            &format!("mktdata_port = {}", MKTDATA_PORT + 20),
        )
        .replace(
            &format!("refdata_port = {REFDATA_PORT}"),
            &format!("refdata_port = {}", REFDATA_PORT + 20),
        );
    doc.feed = format!("{}\n{second}", doc.feed);

    let config = Document::parse(&doc.render())
        .expect("parses")
        .resolve()
        .expect("two shards of one specification is what this change is for");
    assert_eq!(config.feeds.len(), 2);
    assert_eq!(config.shards().len(), 2, "two distinct shards");
    assert_eq!(
        config.feed_specs().len(),
        1,
        "and one specification, however many shards carry it"
    );
}

/// One `(feed, Channel ID)` pair per block, in the document's order.
///
/// The second block's ID is the lower one, so a list sorted by ID, as
/// `channel_ids()` was, puts them the other way round.
#[test]
fn channels_are_one_pair_per_block_in_document_order() {
    let mut doc = Doc::valid();
    let second = doc
        .feed
        .replace(
            &format!("channel_id = {CHANNEL_ID}"),
            &format!("channel_id = {}\nshard = \"beta\"", CHANNEL_ID - 1),
        )
        .replace(
            &format!("mktdata_port = {MKTDATA_PORT}"),
            &format!("mktdata_port = {}", MKTDATA_PORT + 20),
        )
        .replace(
            &format!("refdata_port = {REFDATA_PORT}"),
            &format!("refdata_port = {}", REFDATA_PORT + 20),
        );
    doc.feed = format!("{}\n{second}", doc.feed);

    let config = Document::parse(&doc.render())
        .expect("parses")
        .resolve()
        .expect("two shards of one specification resolve");
    assert_eq!(
        feed_channels(&config),
        [("top-of-book", CHANNEL_ID), ("top-of-book", CHANNEL_ID - 1)]
    );
}

/// The document at the scale this change exists for: 31 shards, both
/// specifications, 62 channel instances, and it starts.
///
/// The acceptance criterion, as a test rather than as a hand-run. Everything
/// else about shards is asserted on two of them, which is enough to make a
/// partition falsifiable and not enough to say the document scales: `channel_id`
/// is a `u8`, so 62 is well inside the ceiling but the *set* checks — one shard
/// missing a specification, two blocks on one `(spec, shard)` pair, a repeated
/// `Channel ID` — are the ones that would quietly turn quadratic or, worse,
/// disagree with themselves at size.
///
/// One shard is the default, named by the absence of the key, because a
/// deployment that grows into shards grows out of a document that had none and
/// the block it already had keeps meaning what it meant.
#[test]
fn thirty_one_shards_of_both_specifications_resolve_as_sixty_two_channel_instances() {
    const SHARDS: u8 = 31;

    let mut blocks = String::new();
    for index in 0..SHARDS {
        // Index 0 states no shard: it is the default one, and the era file and
        // the reference-copy socket it keeps are the upgrade this document
        // shape has to survive.
        let shard = if index == 0 {
            String::new()
        } else {
            format!("shard = \"shard-{index:02}\"\n")
        };
        // Two blocks per shard, and every port distinct across the document.
        // Distinct because an operator writing 62 blocks by hand is exactly who
        // collides two, and a test that shared them would be asserting against
        // a document nobody would deploy.
        let base = 41_000 + u16::from(index) * 10;
        blocks.push_str(&format!(
            "[[feed]]\n\
             spec = \"top-of-book\"\n\
             {shard}\
             channel_id = {tob}\n\
             source_id = {SOURCE_ID}\n\
             multicast_group = \"{GROUP}\"\n\
             mktdata_port = {mktdata}\n\
             refdata_port = {refdata}\n\
             heartbeat_interval = \"1s\"\n\
             definition_cycle = \"30s\"\n\
             manifest_cadence = \"1s\"\n\
             idle_guard = \"60s\"\n\
             \n\
             [[feed]]\n\
             spec = \"market-by-price\"\n\
             {shard}\
             channel_id = {mbp}\n\
             source_id = {SOURCE_ID}\n\
             multicast_group = \"{GROUP}\"\n\
             mktdata_port = {depth_mktdata}\n\
             refdata_port = {depth_refdata}\n\
             snapshot_port = {snapshot}\n\
             heartbeat_interval = \"1s\"\n\
             definition_cycle = \"30s\"\n\
             manifest_cadence = \"1s\"\n\
             idle_guard = \"60s\"\n\
             \n",
            tob = index * 2,
            mbp = index * 2 + 1,
            mktdata = base,
            refdata = base + 1,
            depth_mktdata = base + 2,
            depth_refdata = base + 3,
            snapshot = base + 4,
        ));
    }

    let config = Document::parse(&Doc::valid().feed(blocks).render())
        .expect("parses")
        .resolve()
        .expect("31 shards of both specifications is the deployment this is for");

    assert_eq!(config.feeds.len(), 62, "62 channel instances");
    assert_eq!(config.shards().len(), usize::from(SHARDS), "31 shards");
    assert_eq!(
        config.feed_specs().len(),
        2,
        "and two specifications, however many shards carry them"
    );

    // 62 distinct `Channel ID`s, counted rather than assumed. A document this
    // long is one an operator writes with a generator, and the duplicate a
    // generator produces is the one nothing on the wire can tell apart.
    let mut ids: Vec<u8> = config.feeds.iter().map(|feed| feed.channel_id).collect();
    ids.sort_unstable();
    ids.dedup();
    assert_eq!(ids.len(), 62, "62 distinct channel ids");

    // Every shard carries a block for every specification. That is the property
    // making `list_on` total, asserted here across the whole set rather than on
    // the pair a refusal test uses.
    for shard in config.shards() {
        let carried = config
            .feeds
            .iter()
            .filter(|feed| feed.shard == shard)
            .count();
        assert_eq!(carried, 2, "shard `{shard}` carries {carried} blocks");
    }
}

/// A shard with a block for one specification and not another is refused.
///
/// **This is the check that makes `list_on` total.** An instrument admitted to a
/// shard with no block for a specification another shard has would have messages
/// that reach no wire and are counted only as unroutable — the venue doing
/// exactly what the interface asked, and a feed silently missing for part of the
/// instrument set.
#[test]
fn a_shard_missing_a_specification_another_shard_has_is_refused_naming_both() {
    let mut doc = Doc::valid();
    // Shard beta carries market-by-price and nothing else; the default shard
    // carries top-of-book. Neither covers what the other does.
    let second = Doc::depth_feed_block().replace(
        &format!("channel_id = {DEPTH_CHANNEL_ID}"),
        "channel_id = 9\nshard = \"beta\"",
    );
    doc.feed = format!("{}\n{second}", doc.feed);

    let error = Document::parse(&doc.render())
        .expect("parses")
        .resolve()
        .unwrap_err();
    let message = error.to_string();
    assert!(
        matches!(error, StartupError::ShardSpecsDisagree { .. }),
        "a shard with no block for a specification another has was accepted: {message}"
    );
    assert!(
        message.contains("beta") || message.contains("default"),
        "{message}"
    );
    assert!(
        message.contains("top-of-book") || message.contains("market-by-price"),
        "{message}"
    );
}

#[test]
fn an_incoherent_selection_policy_is_refused() {
    // A cap below the seed, which is the policy's own refusal reported against
    // the keys an operator wrote.
    let mut doc = Doc::valid();
    doc.refdata = doc
        .refdata
        .replace("max_published = 16", "max_published = 4");
    let error = Document::parse(&doc.render())
        .expect("parses")
        .resolve()
        .unwrap_err();
    assert!(matches!(error, StartupError::Selection { .. }), "{error}");
    assert!(error.to_string().contains("[refdata.selection]"));
}

#[test]
fn an_expected_prefix_that_is_not_a_prefix_is_refused() {
    let mut doc = Doc::valid();
    // `ttl` is stated so that this document has exactly one thing wrong with
    // it. Without it the refusal below also has a second cause, and the test
    // would pass on whichever `resolve` happens to check first.
    doc.egress = "[egress]\nttl = 1\nexpected_prefix = \"203.0.113.0\"\n".to_owned();
    let error = Document::parse(&doc.render())
        .expect("parses")
        .resolve()
        .unwrap_err();
    assert!(matches!(error, StartupError::BadPrefix { .. }), "{error}");
}

/// A document that states no TTL does not start.
///
/// **The key lost its default because being wrong about it is silent in every
/// direction an operator can look.** A locally attached subscriber receives, so
/// a smoke test on the publisher's own host passes. Every datagram is sent
/// successfully, so nothing in the egress series moves — the kernel accepted
/// each one and a router discarded it. A subscriber that never joined has
/// nothing to number, so gap detection reports nothing either. The publisher is
/// healthy and the feed is empty.
#[test]
fn a_document_that_states_no_ttl_is_refused() {
    let mut doc = Doc::valid();
    // No `[egress]` section at all, which is the shape a document that never
    // thought about the hop count has.
    doc.egress = String::new();
    let error = Document::parse(&doc.render())
        .expect("parses")
        .resolve()
        .unwrap_err();
    assert!(matches!(error, StartupError::TtlUnstated), "{error}");
}

/// An `[egress]` section that states everything except the TTL is the same
/// mistake as no section at all, and gets the same refusal.
///
/// Both cases are asserted because the refusal is in `resolve` rather than in
/// serde. A required *field* would have made the section required too, and this
/// repository has already recorded what that costs: `missing field` at line 1,
/// column 1 — an error pointing at the whole file rather than at the section
/// nobody wrote.
#[test]
fn an_egress_section_without_a_ttl_is_refused_like_an_absent_one() {
    let mut doc = Doc::valid();
    doc.egress =
        "[egress]\nexpected_prefix = \"203.0.113.0/24\"\npin = \"203.0.113.7\"\n".to_owned();
    let error = Document::parse(&doc.render())
        .expect("parses")
        .resolve()
        .unwrap_err();
    assert!(matches!(error, StartupError::TtlUnstated), "{error}");
}

/// The message carries the line an operator has to write.
///
/// Asserted as substrings because the message **is** the remedy: an operator
/// upgrading has one key to add, and a message that stopped naming the value
/// would leave them to guess which number reproduces what they had.
///
/// The value is asserted through `DEFAULT_TTL` rather than as the literal in
/// the message's own text, because that constant's documentation claims this
/// refusal names its value. A message that retyped the number would let the two
/// disagree — `EgressPolicy::default` sending one hop count while an operator
/// is told to write another — with the suite still green.
#[test]
fn the_refusal_names_the_key_and_the_value_that_reproduces_one_hop() {
    let message = StartupError::TtlUnstated.to_string();
    assert!(message.contains("[egress] ttl"), "{message}");
    assert!(
        message.contains(&format!("ttl = {DEFAULT_TTL}")),
        "the line to write carries the constant's own value: {message}"
    );
    assert!(
        message.contains("attached segment"),
        "the message says what one hop means: {message}"
    );
}

/// Zero is refused, because it is not a smaller hop count.
///
/// **The value this key's own refusal invites.** That message says `ttl = 1`
/// publishes on the attached segment only, so an operator who wants exactly
/// that learns the key is a hop count and has no reason to read `0` as anything
/// but *fewer hops than one*.
///
/// And it satisfies every clause of the argument for requiring the key, plus
/// one more: the kernel accepts every datagram so the egress series stay green,
/// nothing joined so gap detection reports nothing, and the one check that
/// catches a hop count set too low — a subscriber on the publisher's own
/// segment — fails too, because at zero the datagram never leaves the host.
#[test]
fn a_ttl_of_zero_is_refused_because_it_is_no_hop_at_all() {
    let mut doc = Doc::valid();
    doc.egress = "[egress]\nttl = 0\n".to_owned();
    let error = Document::parse(&doc.render())
        .expect("parses")
        .resolve()
        .unwrap_err();
    assert!(matches!(error, StartupError::TtlZero), "{error}");
    let message = error.to_string();
    assert!(message.contains("[egress] ttl = 0"), "{message}");
    assert!(
        message.contains("inside this host"),
        "the refusal has to say what zero does, not only that it is refused: {message}"
    );
}

/// One hop is still expressible, and now it is stated.
#[test]
fn a_stated_ttl_of_one_resolves_to_one_hop() {
    let mut doc = Doc::valid();
    doc.egress = "[egress]\nttl = 1\n".to_owned();
    let config = Document::parse(&doc.render())
        .expect("parses")
        .resolve()
        .expect("one hop is a value, not a default");
    assert_eq!(config.egress.ttl.get(), 1);
}

/// And the value a deployment that exists uses.
///
/// 64 rather than 2: a publisher in production states it because its groups
/// cross several hops, which is the whole reason the default was not the
/// operating value.
#[test]
fn a_stated_ttl_of_sixty_four_reaches_the_policy() {
    let mut doc = Doc::valid();
    doc.egress = "[egress]\nttl = 64\n".to_owned();
    let config = Document::parse(&doc.render())
        .expect("parses")
        .resolve()
        .expect("a routed group is the case this key exists for");
    assert_eq!(config.egress.ttl.get(), 64);
}

#[test]
fn a_pinned_source_address_that_is_not_an_address_is_refused() {
    let mut doc = Doc::valid();
    // Stated, for the reason above.
    doc.egress = "[egress]\nttl = 1\npin = \"the-tunnel\"\n".to_owned();
    let error = Document::parse(&doc.render())
        .expect("parses")
        .resolve()
        .unwrap_err();
    assert!(
        matches!(
            error,
            StartupError::NotAnAddress {
                key: "[egress] pin",
                ..
            }
        ),
        "{error}"
    );
}

// ---------------------------------------------------------------------------
// Credentials.
// ---------------------------------------------------------------------------

#[test]
fn a_credential_that_is_a_path_is_accepted() {
    let mut doc = Doc::valid();
    doc.adapter = "[adapter]\n\
                   kind = \"a-venue\"\n\
                   \n\
                   [adapter.credentials]\n\
                   api_key = \"/etc/a-publisher/api.key\"\n\
                   signing_key = \"/etc/a-publisher/signing.pem\"\n"
        .to_owned();
    let config = Document::parse(&doc.render())
        .expect("parses")
        .resolve()
        .expect("paths are what credentials are");
    assert_eq!(config.adapter.credentials.len(), 2);
}

#[test]
fn an_inline_secret_is_refused() {
    // Whether a string is a secret is not decidable, and the two shapes that
    // are decidable are the ones worth failing a startup over: a value that is
    // not a string at all, and a string carrying a line break - which is a
    // private key or a certificate somebody pasted into a configuration file.
    let mut doc = Doc::valid();
    doc.adapter = "[adapter]\n\
                   kind = \"a-venue\"\n\
                   \n\
                   [adapter.credentials]\n\
                   signing_key = \"\"\"\n\
                   -----BEGIN PRIVATE KEY-----\n\
                   not-a-real-key\n\
                   -----END PRIVATE KEY-----\n\
                   \"\"\"\n"
        .to_owned();
    let error = Document::parse(&doc.render())
        .expect("parses")
        .resolve()
        .unwrap_err();
    assert!(
        matches!(&error, StartupError::NotACredentialPath { key, .. } if key == "signing_key"),
        "{error}"
    );
}

#[test]
fn a_credential_that_is_not_a_string_is_refused() {
    let mut doc = Doc::valid();
    doc.adapter = "[adapter]\n\
                   kind = \"a-venue\"\n\
                   \n\
                   [adapter.credentials]\n\
                   api_key = 12345\n"
        .to_owned();
    let error = Document::parse(&doc.render())
        .expect("parses")
        .resolve()
        .unwrap_err();
    assert!(
        matches!(&error, StartupError::NotACredentialPath { what, .. } if *what == "not a string"),
        "{error}"
    );
}

// ---------------------------------------------------------------------------
// `[ingress]`, which this crate composes and does not own.
// ---------------------------------------------------------------------------

#[test]
fn a_transport_this_binary_was_not_built_with_is_a_different_error() {
    // Two distinguishable failures, and the difference is the operator's next
    // action: an unknown kind is a typo to fix in the file, and a kind in the
    // family that this binary was not built with is a build to redo. Collapsing
    // them would send someone hunting for a spelling mistake in a value that is
    // spelled correctly.
    //
    // `multicast`, because no crate in this repository implements it. A token a
    // member crate does implement is linked whenever that crate is in the
    // build, which cargo's feature unification makes true of every
    // whole-workspace run — so a test asserting the unlinked case over
    // `websocket` or `fix` would pass alone and fail in CI. This crate's own
    // harness turns on the markers for `uds` and `filetail` and nothing else.
    let mut doc = Doc::valid();
    doc.ingress = "[ingress]\nkind = \"multicast\"\n".to_owned();
    let error = Document::parse(&doc.render())
        .expect("parses")
        .resolve()
        .unwrap_err();
    let message = error.to_string();
    assert!(message.contains("not built with it"), "{message}");

    doc.ingress = "[ingress]\nkind = \"web-socket\"\n".to_owned();
    let error = Document::parse(&doc.render())
        .expect("parses")
        .resolve()
        .unwrap_err();
    let message = error.to_string();
    assert!(message.contains("names no transport"), "{message}");
    // And it names the built-in set, for the same reason the adapter registry
    // names itself.
    for kind in ["websocket", "fix", "multicast", "poll", "filetail", "uds"] {
        assert!(message.contains(kind), "{message}");
    }
}

// ---------------------------------------------------------------------------
// `[[feed]] snapshot_cycle`: the periodic rotation.
// ---------------------------------------------------------------------------

#[test]
fn a_depth_feed_resolves_a_snapshot_cycle() {
    let config = Document::parse(
        &Doc::valid()
            .feed(format!(
                "{}snapshot_cycle = \"5s\"\n",
                Doc::depth_feed_block()
            ))
            .render(),
    )
    .expect("valid")
    .resolve()
    .expect("resolvable");

    assert_eq!(config.feeds[0].snapshot_cycle, Some(Duration::from_secs(5)));
}

#[test]
fn a_depth_feed_without_the_key_rotates_nothing() {
    // Absent is a real answer and the one every existing configuration gives:
    // recovery snapshots and nothing else. It is `None` rather than a default
    // cadence because a cadence nobody asked for would put datagrams on the
    // snapshot port of every depth publisher that upgrades.
    let config = Document::parse(&Doc::valid().feed(Doc::depth_feed_block()).render())
        .expect("valid")
        .resolve()
        .expect("resolvable");

    assert_eq!(config.feeds[0].snapshot_cycle, None);
}

#[test]
fn a_snapshot_cycle_on_a_feed_with_no_snapshot_port_is_refused() {
    // The same rule as `snapshot_port` itself, one key along: a cadence for a
    // port role the feed does not carry is a key nobody reads, and an operator
    // who wrote it believes snapshots are going out.
    let error = Document::parse(
        &Doc::valid()
            .feed(format!("{}snapshot_cycle = \"5s\"\n", Doc::valid().feed))
            .render(),
    )
    .expect("parses")
    .resolve()
    .unwrap_err();

    assert!(
        matches!(
            error,
            StartupError::SnapshotCycleWithoutPort {
                spec: "top-of-book"
            }
        ),
        "{error}"
    );
}

#[test]
fn a_zero_snapshot_cycle_is_refused_rather_than_run_every_tick() {
    let error = Document::parse(
        &Doc::valid()
            .feed(format!(
                "{}snapshot_cycle = \"0s\"\n",
                Doc::depth_feed_block()
            ))
            .render(),
    )
    .expect("parses")
    .resolve()
    .unwrap_err();

    assert!(
        matches!(
            error,
            StartupError::ZeroDuration {
                key: "[[feed]] snapshot_cycle"
            }
        ),
        "{error}"
    );
}

// ---------------------------------------------------------------------------
// `[[feed]] snapshot_rate`: how fast a captured snapshot leaves.
// ---------------------------------------------------------------------------

/// A stated rate resolves and an absent one is the default. Zero is refused,
/// because it sends no snapshot datagram ever, and so is a rate on a feed
/// with no snapshot port role, which is a key nobody reads.
///
/// **The revert:** accept 0 as the default. The first document resolves.
#[test]
fn a_zero_rate_and_a_rate_without_a_snapshot_port_are_refused() {
    let resolve = |feed: String| {
        Document::parse(&Doc::valid().feed(feed).render())
            .expect("parses")
            .resolve()
    };

    let error = resolve(format!("{}snapshot_rate = 0\n", Doc::depth_feed_block())).unwrap_err();
    assert!(matches!(error, StartupError::ZeroSnapshotRate), "{error}");

    let error = resolve(format!("{}snapshot_rate = 800\n", Doc::valid().feed)).unwrap_err();
    assert!(
        matches!(
            error,
            StartupError::SnapshotRateWithoutPort {
                spec: "top-of-book"
            }
        ),
        "{error}"
    );

    let config =
        resolve(format!("{}snapshot_rate = 400\n", Doc::depth_feed_block())).expect("resolvable");
    assert_eq!(
        config.feeds[0].snapshot_rate.map(std::num::NonZeroU32::get),
        Some(400)
    );
    let config = resolve(Doc::depth_feed_block()).expect("resolvable");
    assert_eq!(config.feeds[0].snapshot_rate, None);
}

// ---------------------------------------------------------------------------
// `[[feed]] send_buffer_bytes`: the send buffer of each socket a block opens.
// ---------------------------------------------------------------------------

/// A stated size resolves, on any feed, and an absent one is the kernel
/// default. Zero is refused with its own error, and so is a size above what
/// the kernel acts on.
///
/// **The revert:** drop the zero arm. Zero is then refused as too large,
/// which names a bound that has nothing to do with it.
#[test]
fn a_send_buffer_resolves_and_zero_and_too_large_are_refused() {
    let resolve = |feed: String| {
        Document::parse(&Doc::valid().feed(feed).render())
            .expect("parses")
            .resolve()
    };

    let config = resolve(format!(
        "{}send_buffer_bytes = 4194304\n",
        Doc::valid().feed
    ))
    .expect("resolvable");
    assert_eq!(
        config.feeds[0]
            .send_buffer_bytes
            .map(std::num::NonZeroU32::get),
        Some(4_194_304)
    );
    let config = resolve(format!(
        "{}send_buffer_bytes = 8388608\n",
        Doc::depth_feed_block()
    ))
    .expect("a depth feed takes it too");
    assert_eq!(
        config.feeds[0]
            .send_buffer_bytes
            .map(std::num::NonZeroU32::get),
        Some(8_388_608)
    );
    let config = resolve(Doc::valid().feed).expect("resolvable");
    assert_eq!(config.feeds[0].send_buffer_bytes, None);

    let error = resolve(format!("{}send_buffer_bytes = 0\n", Doc::valid().feed)).unwrap_err();
    assert!(matches!(error, StartupError::ZeroSendBuffer), "{error}");

    let max = dz_publisher_egress::MAX_SEND_BUFFER_BYTES;
    let config = resolve(format!("{}send_buffer_bytes = {max}\n", Doc::valid().feed))
        .expect("the bound itself is taken");
    assert_eq!(
        config.feeds[0]
            .send_buffer_bytes
            .map(std::num::NonZeroU32::get),
        Some(max)
    );
    for above in [u64::from(max) + 1, u64::from(u32::MAX) + 1] {
        let error = resolve(format!(
            "{}send_buffer_bytes = {above}\n",
            Doc::valid().feed
        ))
        .unwrap_err();
        assert!(
            matches!(error, StartupError::SendBufferTooLarge { bytes, max: stated } if bytes == above && stated == max),
            "{error}"
        );
    }
}

// ---------------------------------------------------------------------------
// `[egress] snapshot_budget`: the process's periodic snapshot bytes a second.
// ---------------------------------------------------------------------------

/// A stated budget resolves, an absent one is the default, 4,000,000 bytes a
/// second, and zero is refused: it would capture no periodic snapshot ever
/// while every `snapshot_cycle` still read as configured.
///
/// **The revert:** accept 0 as the default. The last document resolves.
#[test]
fn a_snapshot_budget_defaults_and_zero_is_refused() {
    let with = |budget: &str| {
        let mut doc = Doc::valid().feed(Doc::depth_feed_block());
        doc.egress = format!("[egress]\nttl = 1\n{budget}");
        Document::parse(&doc.render()).expect("parses").resolve()
    };

    let config = with("").expect("resolvable");
    assert_eq!(
        config.snapshot_budget,
        dz_publisher_runtime::DEFAULT_SNAPSHOT_BUDGET
    );
    assert_eq!(config.snapshot_budget.get(), 4_000_000);

    let config = with("snapshot_budget = 12500000\n").expect("resolvable");
    assert_eq!(config.snapshot_budget.get(), 12_500_000);

    let error = with("snapshot_budget = 0\n").unwrap_err();
    assert!(matches!(error, StartupError::ZeroSnapshotBudget), "{error}");
}

/// A document whose `[refdata]` section also states `forget_delisted_after`.
fn with_forget_delisted_after(value: &str) -> String {
    let mut doc = Doc::valid();
    doc.refdata = doc.refdata.replacen(
        "[refdata]\n",
        &format!("[refdata]\nforget_delisted_after = \"{value}\"\n"),
        1,
    );
    doc.render()
}

#[test]
fn forget_delisted_after_is_absent_unless_stated_and_read_when_it_is() {
    // Absent keeps every entry for good, which is what a document that has
    // never heard of the key must get.
    let absent = Document::parse(&Doc::valid().render())
        .expect("valid")
        .resolve()
        .expect("resolvable");
    assert_eq!(absent.refdata.forget_delisted_after, None);

    let stated = Document::parse(&with_forget_delisted_after("168h"))
        .expect("valid")
        .resolve()
        .expect("resolvable");
    assert_eq!(
        stated.refdata.forget_delisted_after,
        Some(Duration::from_secs(168 * 3600))
    );
}

#[test]
fn a_forget_delisted_after_under_a_second_is_refused() {
    // Zero forgets an instrument the moment it is delisted, and the record
    // counts in whole seconds, so anything under one rounds to that.
    for value in ["0s", "500ms"] {
        let error = Document::parse(&with_forget_delisted_after(value))
            .expect("parses")
            .resolve()
            .unwrap_err();
        assert!(
            matches!(
                error,
                StartupError::DurationUnderASecond {
                    key: "[refdata] forget_delisted_after"
                }
            ),
            "{value}: {error}"
        );
    }
}

fn with_refdata_lines(lines: &str) -> String {
    let mut doc = Doc::valid();
    doc.refdata = doc
        .refdata
        .replacen("[refdata]\n", &format!("[refdata]\n{lines}"), 1);
    doc.render()
}

#[test]
fn id_allocation_is_sequential_unless_derived_is_stated() {
    // Absent is what every document written before the key must get.
    let absent = Document::parse(&Doc::valid().render())
        .expect("valid")
        .resolve()
        .expect("resolvable");
    assert_eq!(absent.refdata.id_allocation, IdAllocation::Sequential);

    let derived = Document::parse(&with_refdata_lines("id_allocation = \"derived\"\n"))
        .expect("valid")
        .resolve()
        .expect("resolvable");
    assert_eq!(derived.refdata.id_allocation, IdAllocation::Derived);

    let sequential = Document::parse(&with_refdata_lines("id_allocation = \"sequential\"\n"))
        .expect("valid")
        .resolve()
        .expect("resolvable");
    assert_eq!(sequential.refdata.id_allocation, IdAllocation::Sequential);
}

#[test]
fn an_id_allocation_this_build_does_not_know_is_refused() {
    // A misspelling would otherwise fall back to sequential, and a host meant
    // to agree with its peers would mint from its own history instead.
    assert!(Document::parse(&with_refdata_lines("id_allocation = \"derive\"\n")).is_err());
}

#[test]
fn derived_allocation_with_forget_delisted_after_is_refused() {
    let error = Document::parse(&with_refdata_lines(
        "id_allocation = \"derived\"\nforget_delisted_after = \"168h\"\n",
    ))
    .expect("parses")
    .resolve()
    .unwrap_err();
    assert!(
        matches!(error, StartupError::ForgettingUnderDerivedIds),
        "{error}"
    );
}

#[test]
fn identity_and_venue_keys_are_symbol_unless_stated() {
    // Absent is what every document written before the keys must get.
    let absent = Document::parse(&Doc::valid().render())
        .expect("valid")
        .resolve()
        .expect("resolvable");
    assert_eq!(absent.refdata.identity, Identity::Symbol);
    assert_eq!(absent.refdata.venue_keys, VenueKeys::Symbol);

    let keyed = Document::parse(&with_refdata_lines("identity = \"venue_key\"\n"))
        .expect("valid")
        .resolve()
        .expect("resolvable");
    assert_eq!(keyed.refdata.identity, Identity::VenueKey);
    assert_eq!(keyed.refdata.venue_keys, VenueKeys::Symbol);

    let stated = Document::parse(&with_refdata_lines(
        "identity = \"venue_key\"\nvenue_keys = \"stated\"\n",
    ))
    .expect("valid")
    .resolve()
    .expect("resolvable");
    assert_eq!(stated.refdata.identity, Identity::VenueKey);
    assert_eq!(stated.refdata.venue_keys, VenueKeys::Stated);

    let spelled = Document::parse(&with_refdata_lines(
        "identity = \"symbol\"\nvenue_keys = \"symbol\"\n",
    ))
    .expect("valid")
    .resolve()
    .expect("resolvable");
    assert_eq!(spelled.refdata.identity, Identity::Symbol);
    assert_eq!(spelled.refdata.venue_keys, VenueKeys::Symbol);
}

#[test]
fn an_identity_or_venue_keys_this_build_does_not_know_is_refused() {
    // A misspelling would otherwise fall back to the symbol, and a feed meant
    // to keep its full tickers apart would merge them again.
    assert!(Document::parse(&with_refdata_lines("identity = \"venuekey\"\n")).is_err());
    assert!(Document::parse(&with_refdata_lines("identity = \"ticker\"\n")).is_err());
    assert!(Document::parse(&with_refdata_lines(
        "identity = \"venue_key\"\nvenue_keys = \"own\"\n"
    ))
    .is_err());
}

#[test]
fn derived_key_is_read_and_refused_without_the_venue_key_identity_or_with_forgetting() {
    let keyed = Document::parse(&with_refdata_lines(
        "identity = \"venue_key\"\nid_allocation = \"derived_key\"\n",
    ))
    .expect("valid")
    .resolve()
    .expect("resolvable");
    assert_eq!(keyed.refdata.id_allocation, IdAllocation::DerivedKey);

    let error = Document::parse(&with_refdata_lines("id_allocation = \"derived_key\"\n"))
        .expect("parses")
        .resolve()
        .unwrap_err();
    assert!(
        matches!(error, StartupError::DerivedKeyWithoutVenueKey),
        "{error}"
    );

    let error = Document::parse(&with_refdata_lines(
        "identity = \"venue_key\"\nid_allocation = \"derived_key\"\nforget_delisted_after = \"168h\"\n",
    ))
    .expect("parses")
    .resolve()
    .unwrap_err();
    assert!(
        matches!(error, StartupError::ForgettingUnderDerivedIds),
        "{error}"
    );
}

#[test]
fn id_allocation_stated_resolves_only_under_the_venue_key() {
    let keyed = Document::parse(&with_refdata_lines(
        "identity = \"venue_key\"\nid_allocation = \"stated\"\n",
    ))
    .expect("valid")
    .resolve()
    .expect("resolvable");
    assert_eq!(keyed.refdata.id_allocation, IdAllocation::Stated);

    let error = Document::parse(&with_refdata_lines("id_allocation = \"stated\"\n"))
        .expect("parses")
        .resolve()
        .unwrap_err();
    assert!(
        matches!(error, StartupError::StatedWithoutVenueKey),
        "{error}"
    );
}

#[test]
fn id_allocation_stated_with_forget_delisted_after_is_refused() {
    let error = Document::parse(&with_refdata_lines(
        "identity = \"venue_key\"\nid_allocation = \"stated\"\nforget_delisted_after = \"168h\"\n",
    ))
    .expect("parses")
    .resolve()
    .unwrap_err();
    assert!(
        matches!(error, StartupError::ForgettingUnderStatedIds),
        "{error}"
    );
}

#[test]
fn stated_venue_keys_under_the_symbol_identity_are_refused() {
    let error = Document::parse(&with_refdata_lines("venue_keys = \"stated\"\n"))
        .expect("parses")
        .resolve()
        .unwrap_err();
    assert!(
        matches!(error, StartupError::VenueKeysWithoutVenueKey),
        "{error}"
    );
}

#[test]
fn derived_ids_with_stated_venue_keys_are_refused() {
    let error = Document::parse(&with_refdata_lines(
        "identity = \"venue_key\"\nvenue_keys = \"stated\"\nid_allocation = \"derived\"\n",
    ))
    .expect("parses")
    .resolve()
    .unwrap_err();
    assert!(
        matches!(error, StartupError::DerivedWithStatedVenueKeys),
        "{error}"
    );

    let keyed = Document::parse(&with_refdata_lines(
        "identity = \"venue_key\"\nvenue_keys = \"stated\"\nid_allocation = \"derived_key\"\n",
    ))
    .expect("valid")
    .resolve()
    .expect("derived_key derives from the key, which a rename leaves alone");
    assert_eq!(keyed.refdata.id_allocation, IdAllocation::DerivedKey);
}

// ---------------------------------------------------------------------------
// Two feeds, one publisher: the keys that cannot differ.
// ---------------------------------------------------------------------------

#[test]
fn two_feeds_disagreeing_on_the_definition_cycle_are_refused() {
    // **This runtime used to take the first block's answer and ignore the
    // second.** One reference-data registry serves every feed, because
    // `Instrument ID` identity is the one thing there can only be one of - so
    // there is one cadence to pace it with, and a document stating two is a
    // document that cannot be obeyed. An operator who set the second was being
    // ignored in fact while being obeyed on paper.
    // The first block states 30s, which is also the default; the second states
    // 10s, so the two disagree.
    let two = format!(
        "{}\n{}definition_cycle = \"10s\"\n",
        Doc::valid().feed,
        Doc::depth_feed_block()
    );
    let error = Document::parse(&Doc::valid().feed(two).render())
        .expect("parses")
        .resolve()
        .unwrap_err();

    match error {
        StartupError::FeedsDisagree { key, one, another } => {
            assert_eq!(key, "[[feed]] definition_cycle");
            // Both values are named, because the operator has to be told which
            // two of their own keys are in conflict.
            assert_eq!(one, Duration::from_secs(30));
            assert_eq!(another, Duration::from_secs(10));
        }
        other => panic!("expected a disagreement, got {other}"),
    }
}

#[test]
fn two_feeds_disagreeing_on_the_idle_guard_are_refused() {
    // One guard, because the silence it measures is the publisher's: upstream
    // delivering and nothing reaching any wire. The shipped publisher that once
    // had one guard per feed now has exactly one venue-wide guard with a
    // fallback to its first feed's key, and the fallback is the trap this
    // refuses instead.
    let two = format!(
        "{}\n{}idle_guard = \"5m\"\n",
        Doc::valid().feed,
        Doc::depth_feed_block()
    );
    let error = Document::parse(&Doc::valid().feed(two).render())
        .expect("parses")
        .resolve()
        .unwrap_err();

    match error {
        StartupError::FeedsDisagree { key, one, another } => {
            assert_eq!(key, "[[feed]] idle_guard");
            assert_eq!(one, Duration::from_secs(60));
            assert_eq!(another, Duration::from_secs(300));
        }
        other => panic!("expected a disagreement, got {other}"),
    }
}

#[test]
fn two_feeds_agreeing_on_both_resolve() {
    // The control. Two feeds are the ordinary case - it is what `[[feed]]`
    // being an array is for - and the refusal above must be about the values
    // rather than about there being two blocks.
    // The depth block states neither key, so it takes the defaults - which are
    // what the first block states. Agreement by default is still agreement, and
    // it is the path every existing single-feed document already takes.
    let two = format!("{}\n{}", Doc::valid().feed, Doc::depth_feed_block());
    let config = Document::parse(&Doc::valid().feed(two).render())
        .expect("parses")
        .resolve()
        .expect("two feeds that agree are one publisher");

    assert_eq!(config.feeds.len(), 2);
    // And a snapshot cycle stated on the depth feed only is not a
    // disagreement: it is a key the other feed cannot carry at all.
    assert_eq!(config.feeds[0].snapshot_cycle, None);
}

#[test]
fn a_value_stated_on_one_feed_and_omitted_on_the_other_governs_both() {
    // **A key the file does not contain cannot be one of two conflicting
    // values.** Both keys were serde-defaulted, so `feeds[0]` carried a value
    // whether or not that block stated one - and a document setting
    // `idle_guard = "300s"` on its depth feed and omitting it on its
    // top-of-book feed was refused for a conflict between 300s and a 60s
    // default the operator never typed. A publisher that started yesterday
    // would refuse to start today, naming two values one of which is not in
    // the file.
    //
    // Absent is absent: one stated value settles it, and it governs every feed
    // rather than only the block it appears in.
    let top_of_book_without_the_keys = Doc::valid()
        .feed
        .replace("definition_cycle = \"30s\"\n", "")
        .replace("idle_guard = \"60s\"\n", "");
    let two = format!(
        "{}\n{}definition_cycle = \"45s\"\nidle_guard = \"300s\"\n",
        top_of_book_without_the_keys,
        Doc::depth_feed_block()
    );
    let config = Document::parse(&Doc::valid().feed(two).render())
        .expect("parses")
        .resolve()
        .expect("one stated value is not a disagreement");

    assert_eq!(config.feeds.len(), 2);
    for feed in &config.feeds {
        assert_eq!(
            (feed.definition_cycle, feed.idle_guard),
            (Duration::from_secs(45), Duration::from_secs(300)),
            "the stated value governs the feed that omitted it too: {:?}",
            feed.spec
        );
    }
}

#[test]
fn a_zero_stated_for_a_publisher_wide_cadence_is_still_refused() {
    // The zero check moved with the key, and zero is what an unset integer
    // reads as in a document that spells its durations as bare numbers.
    let error = Document::parse(
        &Doc::valid()
            .feed(
                Doc::valid()
                    .feed
                    .replace("definition_cycle = \"30s\"", "definition_cycle = \"0s\""),
            )
            .render(),
    )
    .expect("parses")
    .resolve()
    .unwrap_err();

    assert!(
        matches!(
            error,
            StartupError::ZeroDuration {
                key: "[[feed]] definition_cycle"
            }
        ),
        "{error}"
    );
}

#[test]
fn a_snapshot_cycle_on_one_of_two_feeds_is_not_a_disagreement() {
    let two = format!(
        "{}\n{}snapshot_cycle = \"5s\"\n",
        Doc::valid().feed,
        Doc::depth_feed_block()
    );
    let config = Document::parse(&Doc::valid().feed(two).render())
        .expect("parses")
        .resolve()
        .expect("resolvable");

    assert_eq!(config.feeds.len(), 2);
    let depth = config
        .feeds
        .iter()
        .find(|feed| feed.spec == FeedSpec::MarketByPrice)
        .expect("the depth feed");
    assert_eq!(depth.snapshot_cycle, Some(Duration::from_secs(5)));
}

#[test]
fn a_fan_out_enabled_with_no_path_is_refused_at_load() {
    // The same shape as `[adapter.replay]`: a section switched on and left
    // incomplete is an operator who believes copies are being archived. Refused
    // before a socket is opened, because nothing about it needs one.
    let error = Document::parse(
        &Doc::valid()
            .adapter("[adapter]\nkind = \"a-venue\"\n\n[adapter.tee]\nenabled = true\n")
            .render(),
    )
    .expect("parses")
    .resolve()
    .unwrap_err();

    assert!(matches!(error, StartupError::TeeWithoutPath), "{error}");
}

#[test]
fn a_fan_out_with_a_path_resolves() {
    let config = Document::parse(
        &Doc::valid()
            .adapter(
                "[adapter]\nkind = \"a-venue\"\n\n[adapter.tee]\nenabled = true\n\
                 path = \"/run/a-publisher/fan-out\"\n",
            )
            .render(),
    )
    .expect("parses")
    .resolve()
    .expect("resolvable");

    assert!(config.adapter.tee.enabled);
    // A prefix, not a socket: the feed's `spec` and the port role's token are
    // appended per socket. See the test below.
    assert_eq!(
        config.adapter.tee.path.as_deref(),
        Some(std::path::Path::new("/run/a-publisher/fan-out"))
    );
}

#[test]
fn a_fan_out_socket_is_named_by_the_feed_as_well_as_the_port_role() {
    // **The feed is in the name because a publisher emits more than one.** A
    // Unix datagram carries neither a destination port nor a group, and the diff
    // this fan-out exists for is keyed on both - so two feeds' mktdata copies
    // arriving on one socket are datagrams a recorder cannot attribute without
    // decoding them, which is the one thing a record path does not do. Keyed on
    // the port role alone, that is exactly what a two-feed publisher produced,
    // and the per-role split was for this very problem.
    let fan_out = TeeConfig {
        enabled: true,
        path: Some(std::path::PathBuf::from("/run/a-publisher/fan-out")),
    };

    let named = |spec: FeedSpec, role: PortRole| {
        fan_out
            .destination(spec, &ShardName::default_shard(), role)
            .expect("the path is stated")
            .display()
            .to_string()
    };

    // The five sockets a publisher emitting both feeds of the default shard
    // opens, in full. Stated as literals rather than composed, because the
    // whole point of the name is that a recorder's configuration spells it the
    // same way by hand.
    assert_eq!(
        named(FeedSpec::TopOfBook, PortRole::Mktdata),
        "/run/a-publisher/fan-out.top-of-book.mktdata"
    );
    assert_eq!(
        named(FeedSpec::TopOfBook, PortRole::Refdata),
        "/run/a-publisher/fan-out.top-of-book.refdata"
    );
    assert_eq!(
        named(FeedSpec::MarketByPrice, PortRole::Mktdata),
        "/run/a-publisher/fan-out.market-by-price.mktdata"
    );
    assert_eq!(
        named(FeedSpec::MarketByPrice, PortRole::Refdata),
        "/run/a-publisher/fan-out.market-by-price.refdata"
    );
    assert_eq!(
        named(FeedSpec::MarketByPrice, PortRole::Snapshot),
        "/run/a-publisher/fan-out.market-by-price.snapshot"
    );

    // The property, stated as one: every socket a publisher emitting both feeds
    // opens is distinct. A name missing either half collapses two of these.
    let mut sockets: Vec<String> = FeedSpec::ALL
        .into_iter()
        .flat_map(|spec| {
            spec.port_roles()
                .iter()
                .map(move |role| named(spec, *role))
                .collect::<Vec<_>>()
        })
        .collect();
    let opened = sockets.len();
    sockets.sort();
    sockets.dedup();
    assert_eq!(
        sockets.len(),
        opened,
        "two port roles of two feeds share a socket: {sockets:?}"
    );
}

/// And by the shard, because two channel instances of one specification are
/// ordinary now.
///
/// The same argument one noun further along: a Unix datagram carries neither a
/// destination port nor a group, so two shards' copies of one feed's one role
/// arriving on one socket are datagrams a recorder cannot attribute without
/// decoding them. Before this, four channel instances fanned out to five
/// sockets.
#[test]
fn a_fan_out_socket_is_named_by_the_shard_as_well_as_the_feed_and_the_role() {
    let fan_out = TeeConfig {
        enabled: true,
        path: Some(std::path::PathBuf::from("/run/a-publisher/fan-out")),
    };
    let named = |spec: FeedSpec, shard: &ShardName, role: PortRole| {
        fan_out
            .destination(spec, shard, role)
            .expect("the path is stated")
            .display()
            .to_string()
    };
    let alpha = ShardName::new("alpha").expect("one path component");
    let beta = ShardName::new("beta").expect("one path component");

    assert_eq!(
        named(FeedSpec::TopOfBook, &alpha, PortRole::Mktdata),
        "/run/a-publisher/fan-out.top-of-book.alpha.mktdata"
    );
    assert_eq!(
        named(FeedSpec::MarketByPrice, &beta, PortRole::Snapshot),
        "/run/a-publisher/fan-out.market-by-price.beta.snapshot"
    );

    // **The default shard is spelled by its absence**, as its era file is. A
    // shard segment for it renames the socket every existing deployment's
    // recorder is bound to, and the fan-out then writes to a path with nobody
    // on it - which is the upgrade meant to be safe taking the fan-out down.
    assert_eq!(
        named(
            FeedSpec::TopOfBook,
            &ShardName::default_shard(),
            PortRole::Mktdata
        ),
        "/run/a-publisher/fan-out.top-of-book.mktdata"
    );

    // Every socket three shards of every specification open, distinct. A
    // name missing the shard collapses them to a third, which is channel
    // instances of one feed on different shards writing to one socket.
    let shards = [alpha, beta, ShardName::default_shard()];
    let mut sockets: Vec<String> = shards
        .iter()
        .flat_map(|shard| {
            FeedSpec::ALL.into_iter().flat_map(move |spec| {
                spec.port_roles()
                    .iter()
                    .map(move |role| named(spec, shard, *role))
                    .collect::<Vec<_>>()
            })
        })
        .collect();
    let opened = sockets.len();
    assert_eq!(
        opened, 36,
        "three shards of the five feeds open twelve sockets each"
    );
    sockets.sort();
    sockets.dedup();
    assert_eq!(
        sockets.len(),
        opened,
        "two channel instances share a socket: {sockets:?}"
    );

    // The suffix lands on the last component rather than becoming a child
    // directory, which is what the `OsString` construction exists for and what
    // a `join` or a `set_extension` would each get wrong in its own way.
    assert_eq!(
        named(FeedSpec::TopOfBook, &shards[0], PortRole::Refdata),
        "/run/a-publisher/fan-out.top-of-book.alpha.refdata"
    );
}

#[test]
fn a_fan_out_that_is_on_with_no_path_names_no_socket() {
    // The same refusal the load already produced, checked again where the
    // socket is named: a prefix is not something to default, and a fan-out
    // quietly writing to a relative path is an operator believing copies are
    // archived.
    let fan_out = TeeConfig {
        enabled: true,
        path: None,
    };
    let error = fan_out
        .destination(
            FeedSpec::TopOfBook,
            &ShardName::default_shard(),
            PortRole::Mktdata,
        )
        .expect_err("no path was stated");
    assert!(matches!(error, StartupError::TeeWithoutPath), "{error}");
}

/// A shard name that cannot be a path component is refused at load.
///
/// The name reaches a path in two places — the block's era file and its
/// reference-copy socket — so it is checked where the value enters the process
/// rather than at each use, where the third use is the one that forgets. A
/// slash writes somewhere nobody configured; a name differing from another only
/// past the length bound shares its era file.
#[test]
fn a_shard_name_that_cannot_be_a_path_component_is_refused() {
    for bad in [
        "sports_events", // an underscore
        "sports/events", // a path separator
        "Sports",        // an upper-case letter
        &"s".repeat(65), // one byte past the bound
        "",              // and nothing at all
    ] {
        let mut doc = Doc::valid();
        doc.feed = doc.feed.replace(
            &format!("channel_id = {CHANNEL_ID}"),
            &format!("channel_id = {CHANNEL_ID}\nshard = \"{bad}\""),
        );
        let error = Document::parse(&doc.render())
            .expect("parses")
            .resolve()
            .unwrap_err();
        assert!(
            matches!(error, StartupError::UnsafeShardName { .. }),
            "`{bad}` was accepted: {error}"
        );
        // The message has to say what would have been accepted, or an operator
        // is left guessing which of four rules they broke.
        let message = error.to_string();
        assert!(
            message.contains("lower-case letters, digits and hyphens"),
            "the refusal does not say what a shard name may be: {message}"
        );
    }
}

/// A name at the bound is accepted, so the refusal is a bound and not a mood.
#[test]
fn a_shard_name_of_exactly_the_bound_is_accepted() {
    let mut doc = Doc::valid();
    let name = "s".repeat(64);
    doc.feed = doc.feed.replace(
        &format!("channel_id = {CHANNEL_ID}"),
        &format!("channel_id = {CHANNEL_ID}\nshard = \"{name}\""),
    );
    let config = Document::parse(&doc.render())
        .expect("parses")
        .resolve()
        .expect("sixty-four bytes is the bound, not one past it");
    assert_eq!(config.feeds[0].shard.as_str(), name);
}

/// Spelling the default shard's own token is refused.
///
/// Two spellings of one shard are two era files and two published sets, for one
/// channel. Leaving the key out is how a block says it carries the default.
#[test]
fn a_block_may_not_spell_the_default_shard() {
    let mut doc = Doc::valid();
    doc.feed = doc.feed.replace(
        &format!("channel_id = {CHANNEL_ID}"),
        &format!(
            "channel_id = {CHANNEL_ID}\nshard = \"{}\"",
            dz_adapter_core::DEFAULT_SHARD
        ),
    );
    let error = Document::parse(&doc.render())
        .expect("parses")
        .resolve()
        .unwrap_err();
    assert!(
        matches!(error, StartupError::ReservedShardName { .. }),
        "{error}"
    );
    assert!(
        error.to_string().contains("Leave the key out"),
        "the refusal has to say what to do instead: {error}"
    );
}

/// A document naming no shard resolves every block to the default.
///
/// This is what a publisher with one channel per specification has always been,
/// and it has to keep being it: the change is additive or it is a migration.
#[test]
fn a_document_with_no_shard_key_resolves_to_the_default_shard() {
    let config = Document::parse(&Doc::valid().render())
        .expect("parses")
        .resolve()
        .expect("the fixture is a document a publisher can start on");
    for feed in &config.feeds {
        assert_eq!(feed.shard.as_str(), dz_adapter_core::DEFAULT_SHARD);
    }
    assert_eq!(
        config.shards().len(),
        1,
        "one shard, however many blocks carry it"
    );
}

/// The harness's depth block, moved onto the top-of-book block's `Channel ID`
/// and, with `shard`, onto a shard of its own. Its ports stay its own.
fn depth_on_the_shared_id(shard: Option<&str>) -> String {
    let block = Doc::depth_feed_block().replace(
        &format!("channel_id = {DEPTH_CHANNEL_ID}"),
        &format!("channel_id = {CHANNEL_ID}"),
    );
    match shard {
        Some(shard) => block.replace(
            &format!("channel_id = {CHANNEL_ID}"),
            &format!("channel_id = {CHANNEL_ID}\nshard = \"{shard}\""),
        ),
        None => block,
    }
}

/// A shard's two feeds on one `Channel ID`, with five distinct ports, resolve.
///
/// This case was refused as `DuplicateChannelId` until the rule was keyed on
/// the specification. The contract is that one ID names one instrument set on
/// both feeds, and a shard's two feeds carry exactly that.
///
/// With the ID shared, `channels()` yields one pair per feed, and the metrics
/// built from them hold one sequence series per feed.
#[test]
fn a_shards_two_feeds_on_one_channel_id_resolve() {
    let mut doc = Doc::valid();
    doc.feed = format!("{}\n{}", doc.feed, depth_on_the_shared_id(None));

    let config = Document::parse(&doc.render())
        .expect("parses")
        .resolve()
        .expect("a shard's two feeds may share a Channel ID");
    assert_eq!(
        feed_channels(&config),
        [("top-of-book", CHANNEL_ID), ("market-by-price", CHANNEL_ID)]
    );

    let metrics = dz_publisher_metrics::PublisherMetrics::new(
        &dz_publisher_metrics::PublisherMetricsConfig {
            venue: "a-venue",
            source_ids: &[SOURCE_ID],
            port_roles: &config.port_roles(),
            connections: &[],
            channels: &config.channels(),
            ingress_message_types: &[],
        },
    );
    let rendered = metrics.render();
    for feed in ["top-of-book", "market-by-price"] {
        let series = rendered
            .lines()
            .filter(|line| {
                line.starts_with("dz_publisher_egress_sequence_current{")
                    && line.contains("port_role=\"mktdata\"")
                    && line.contains(&format!("channel_id=\"{CHANNEL_ID}\""))
                    && line.contains(&format!("feed=\"{feed}\""))
            })
            .count();
        assert_eq!(
            series, 1,
            "one mktdata sequence series for {feed}:\n{rendered}"
        );
    }
}

/// The same two blocks on two shards are refused, naming both shards.
///
/// **The revert:** drop the two-shards check, and this resolves.
#[test]
fn two_feeds_on_one_channel_id_across_two_shards_are_refused_naming_both() {
    let mut doc = Doc::valid();
    doc.feed = format!("{}\n{}", doc.feed, depth_on_the_shared_id(Some("beta")));

    let error = Document::parse(&doc.render())
        .expect("parses")
        .resolve()
        .unwrap_err();
    let message = error.to_string();
    assert!(
        matches!(error, StartupError::ChannelIdOnTwoShards { .. }),
        "{message}"
    );
    assert!(message.contains("`default`"), "{message}");
    assert!(message.contains("`beta`"), "{message}");
    assert!(message.contains("top-of-book"), "{message}");
    assert!(message.contains("market-by-price"), "{message}");
}

/// A shard's two feeds on one `Channel ID` sharing any destination port are
/// refused, naming both keys. Every pair of keys, one from each block.
///
/// **The revert:** drop the shared-port check, and each of these resolves.
#[test]
fn two_feeds_on_one_channel_id_sharing_a_port_are_refused_naming_both_keys() {
    use harness::{DEPTH_MKTDATA_PORT, DEPTH_REFDATA_PORT, DEPTH_SNAPSHOT_PORT};

    for (top_key, top_port) in [
        ("mktdata_port", MKTDATA_PORT),
        ("refdata_port", REFDATA_PORT),
    ] {
        for (depth_key, depth_port) in [
            ("mktdata_port", DEPTH_MKTDATA_PORT),
            ("refdata_port", DEPTH_REFDATA_PORT),
            ("snapshot_port", DEPTH_SNAPSHOT_PORT),
        ] {
            let mut doc = Doc::valid();
            let depth = depth_on_the_shared_id(None).replace(
                &format!("{depth_key} = {depth_port}"),
                &format!("{depth_key} = {top_port}"),
            );
            doc.feed = format!("{}\n{depth}", doc.feed);

            let error = Document::parse(&doc.render())
                .expect("parses")
                .resolve()
                .unwrap_err();
            let message = error.to_string();
            match &error {
                StartupError::ChannelInstancePortShared {
                    port,
                    first_key,
                    second_key,
                    ..
                } => {
                    assert_eq!(*port, top_port, "{message}");
                    assert_eq!(*first_key, top_key, "{message}");
                    assert_eq!(*second_key, depth_key, "{message}");
                }
                other => panic!("{top_key} = {depth_key}: {other}"),
            }
            assert!(message.contains(top_key), "{message}");
            assert!(message.contains(depth_key), "{message}");
        }
    }
}

/// Two blocks on different `Channel ID`s with one port in common still
/// resolve: they are two channel instances, told apart by the ID.
#[test]
fn two_feeds_on_different_channel_ids_sharing_a_port_resolve() {
    use harness::DEPTH_MKTDATA_PORT;

    let mut doc = Doc::valid();
    let depth = Doc::depth_feed_block().replace(
        &format!("mktdata_port = {DEPTH_MKTDATA_PORT}"),
        &format!("mktdata_port = {MKTDATA_PORT}"),
    );
    doc.feed = format!("{}\n{depth}", doc.feed);

    Document::parse(&doc.render())
        .expect("parses")
        .resolve()
        .expect("different Channel IDs are different channel instances");
}

/// And the shard, because the specification alone stopped identifying a block.
///
/// **This is the likely shape of the mistake now.** Two blocks of one
/// specification on different shards are ordinary, so a `Channel ID` collision
/// between them is what an operator will actually produce — and a message
/// naming only the specification prints the same word twice and sends them
/// looking for a duplicate that reads as one block.
#[test]
fn two_shards_of_one_specification_sharing_a_channel_id_are_refused_naming_both_shards() {
    let mut doc = Doc::valid();
    let second = doc
        .feed
        .replace(
            &format!("channel_id = {CHANNEL_ID}"),
            &format!("channel_id = {CHANNEL_ID}\nshard = \"beta\""),
        )
        .replace(
            &format!("mktdata_port = {MKTDATA_PORT}"),
            &format!("mktdata_port = {}", MKTDATA_PORT + 20),
        )
        .replace(
            &format!("refdata_port = {REFDATA_PORT}"),
            &format!("refdata_port = {}", REFDATA_PORT + 20),
        );
    doc.feed = format!("{}\n{second}", doc.feed);

    let error = Document::parse(&doc.render())
        .expect("parses")
        .resolve()
        .unwrap_err();
    let message = error.to_string();
    assert!(
        matches!(error, StartupError::DuplicateChannelId { .. }),
        "{message}"
    );
    // Both shards named. Without them the message says `top-of-book` twice and
    // identifies neither block.
    assert!(message.contains("`default`"), "{message}");
    assert!(message.contains("`beta`"), "{message}");
}

/// `Config::channels` as `(feed, Channel ID)` pairs, which is what these
/// documents state and these assertions compare.
fn feed_channels(config: &dz_publisher_runtime::Config) -> Vec<(&'static str, u8)> {
    config
        .channels()
        .iter()
        .map(|channel| (channel.feed, channel.channel_id))
        .collect()
}

// ---------------------------------------------------------------------------
// Connection policy per `[[source]]` block
// ---------------------------------------------------------------------------

/// A document whose transports are named per block, with `ingress` as its
/// `[ingress]` section and `blocks` after the adapter's.
fn with_blocks(ingress: &str, blocks: &str) -> Doc {
    Doc::valid()
        .ingress(format!("[ingress]\n{ingress}"))
        .adapter(format!("{}\n{blocks}", Doc::valid().adapter))
}

/// A `[[source]]` block on the local-socket transport, with `keys` added.
fn block(name: &str, role: &str, keys: &str) -> String {
    format!("[[source]]\nname = \"{name}\"\ningress = \"uds\"\nrole = \"{role}\"\n{keys}\n")
}

fn resolve(doc: &Doc) -> Result<dz_publisher_runtime::Config, StartupError> {
    Document::parse(&doc.render())?.resolve()
}

#[test]
fn a_block_overrides_ingress_for_its_own_connection_and_no_other() {
    let doc = with_blocks(
        "idle_timeout = \"60s\"\n",
        &format!(
            "{}{}",
            block("a", "primary", ""),
            block(
                "b",
                "comparison",
                "idle_timeout = \"15m\"\nconnect_timeout = \"10s\"\n"
            )
        ),
    );
    let config = resolve(&doc).expect("resolvable");
    // What `[ingress]` did not state is its default.
    let defaults = dz_ingress_core::IngressConfig::default()
        .policy()
        .expect("the defaults are a policy");

    let a = config.policy_for(ConnectionId::new("a")).expect("a block");
    assert_eq!(a.idle_timeout, Some(Duration::from_secs(60)));
    assert_eq!(a.connect_timeout, defaults.connect_timeout);

    let b = config.policy_for(ConnectionId::new("b")).expect("a block");
    assert_eq!(b.idle_timeout, Some(Duration::from_secs(15 * 60)));
    assert_eq!(b.connect_timeout, Duration::from_secs(10));
    // What `b` did not state, it inherits.
    assert_eq!(b.backoff, defaults.backoff);
    assert_eq!(b.rate_limit_per_second, defaults.rate_limit_per_second);
}

#[test]
fn keys_stated_once_in_ingress_reach_every_block() {
    // The document every publisher with blocks had before a block could state
    // its own: each connection runs `[ingress]`'s policy, as it always did.
    let doc = with_blocks(
        "connect_timeout = \"7s\"\nreconnect_backoff_initial = \"1s\"\n\
         reconnect_backoff_max = \"20s\"\nrate_limit_per_second = 4\nidle_timeout = \"90s\"\n",
        &format!(
            "{}{}",
            block("a", "primary", ""),
            block("b", "comparison", "")
        ),
    );
    let config = resolve(&doc).expect("resolvable");

    for name in ["a", "b"] {
        let policy = config.policy_for(ConnectionId::new(name)).expect("a block");
        assert_eq!(policy.connect_timeout, Duration::from_secs(7), "{name}");
        assert_eq!(policy.backoff.initial(), Duration::from_secs(1), "{name}");
        assert_eq!(policy.backoff.max(), Duration::from_secs(20), "{name}");
        assert_eq!(policy.rate_limit_per_second, 4, "{name}");
        assert_eq!(policy.idle_timeout, Some(Duration::from_secs(90)), "{name}");
    }
}

#[test]
fn a_backoff_pair_made_wrong_by_one_blocks_override_is_refused_naming_that_block() {
    // Both values are fine where they were written: 40 s in the block, and
    // the 30 s default maximum in `[ingress]`. Merged, the pair is the wrong
    // way round.
    let doc = with_blocks(
        "connect_timeout = \"5s\"\n",
        &format!(
            "{}{}",
            block("a", "primary", ""),
            block(
                "slow",
                "comparison",
                "reconnect_backoff_initial = \"40s\"\n"
            )
        ),
    );
    let error = resolve(&doc).expect_err("an inverted pair");

    assert!(
        matches!(&error, StartupError::ConnectionPolicy { name, .. } if name == "slow"),
        "{error:?}"
    );
    let message = error.to_string();
    assert!(message.contains("`slow`"), "{message}");
    assert!(message.contains("reconnect_backoff_initial"), "{message}");
}

#[test]
fn an_ingress_pair_that_every_block_completes_is_accepted() {
    // Wrong in `[ingress]` alone, 40 s under the 30 s default maximum, and
    // right in every block, which states a 60 s maximum. No input runs
    // `[ingress]`'s policy unmerged once blocks exist, so the merges are what
    // is validated.
    let doc = with_blocks(
        "reconnect_backoff_initial = \"40s\"\n",
        &format!(
            "{}{}",
            block("a", "primary", "reconnect_backoff_max = \"60s\"\n"),
            block("b", "comparison", "reconnect_backoff_max = \"60s\"\n")
        ),
    );
    let config = resolve(&doc).expect("every merged policy is valid");

    assert!(config.ingress.is_none());
    for name in ["a", "b"] {
        let policy = config.policy_for(ConnectionId::new(name)).expect("a block");
        assert_eq!(policy.backoff.initial(), Duration::from_secs(40), "{name}");
        assert_eq!(policy.backoff.max(), Duration::from_secs(60), "{name}");
    }
    // A name no block carries has no policy: `check_sources` refuses such an
    // input before any driver starts.
    assert!(config.policy_for(ConnectionId::new("c")).is_none());

    // Without blocks, `[ingress]` is the policy, and the same pair is refused.
    let alone = Doc::valid()
        .ingress("[ingress]\nkind = \"uds\"\nreconnect_backoff_initial = \"40s\"\n".to_owned());
    let error = resolve(&alone).expect_err("an inverted pair");
    assert!(
        error.to_string().contains("reconnect_backoff_initial"),
        "{error}"
    );
}

#[test]
fn a_zero_idle_timeout_in_a_block_is_refused_naming_that_block() {
    let doc = with_blocks(
        "connect_timeout = \"5s\"\n",
        &format!(
            "{}{}",
            block("a", "primary", ""),
            block("quiet", "comparison", "idle_timeout = \"0s\"\n")
        ),
    );
    let error = resolve(&doc).expect_err("a zero guard");

    assert!(
        matches!(&error, StartupError::ConnectionPolicy { name, .. } if name == "quiet"),
        "{error:?}"
    );
    assert!(error.to_string().contains("idle_timeout"), "{error}");
}

#[test]
fn a_key_a_block_does_not_know_is_still_refused() {
    // The five policy keys are new to a block; anything else still is not a
    // key, so a misspelling is a load error rather than a default.
    let doc = with_blocks(
        "connect_timeout = \"5s\"\n",
        &block("a", "primary", "idle_timout = \"15m\"\n"),
    );
    let error = resolve(&doc).expect_err("an unknown key");

    assert!(matches!(error, StartupError::Document { .. }), "{error:?}");
    assert!(error.to_string().contains("idle_timout"), "{error}");
}

#[test]
fn the_lockstep_line_names_each_block_whose_own_pair_is_equal() {
    let doc = with_blocks(
        "connect_timeout = \"5s\"\n",
        &format!(
            "{}{}",
            block("a", "primary", ""),
            block(
                "fixed",
                "comparison",
                "reconnect_backoff_initial = \"2s\"\nreconnect_backoff_max = \"2s\"\n"
            )
        ),
    );
    let config = resolve(&doc).expect("resolvable");

    let lines = config.lockstep_lines();
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(
        lines[0].starts_with("`[[source]]` block `fixed`:"),
        "{lines:?}"
    );
}
