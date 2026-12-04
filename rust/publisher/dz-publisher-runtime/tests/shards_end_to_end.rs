//! Four channel instances from one process, and what each of them carries.
//!
//! Two shards, both specifications: the arrangement the whole change exists for,
//! and the one the duplicate-specification gate refused until it lifted.
//!
//! # Every assertion here is written as an exclusion
//!
//! *Shard A's reference-data port carries A's definitions* passes against a
//! publisher that packs everything onto everything. So does *A's manifest
//! advanced*. The only form that fails against that publisher is **and none of
//! B's** — which is why every test below asserts what a channel did **not**
//! carry beside what it did, and why the two shards are given different
//! instruments rather than the same ones.
//!
//! # The era is not asserted here, deliberately
//!
//! Each channel instance owning its own `Reset Count` is the property, and it is
//! covered where it can actually be observed: the era store's own suite, which
//! advances two shards independently and shows that adding or removing one moves
//! nobody else's. This harness hands each pipeline a literal era rather than
//! resolving one, so an assertion here would be about the harness. Coverage that
//! looks like coverage and tests a fixture is worse than none.
//!
//! Nothing here needs a socket, a privilege or a venue.
#![forbid(unsafe_code)]

mod harness;
use harness::Arrive as _;

use dz_edge_refdata::InstrumentDefinition;
use harness::{harness_two_shards, quote, FakeAdapter, SHARD_A, SHARD_B};

/// `InstrumentDefinition`, on the reference-data port.
const DEFINITION: u8 = 0x02;

/// The one schema generation this build emits, as `end_to_end.rs` states it: a
/// publisher speaks one, and a mixture would make the version byte meaningless.
const SCHEMA: u8 = 3;

/// The symbol a definition names, with the NUL padding of the fixed field cut.
fn symbol_of(bytes: &[u8]) -> String {
    let definition =
        InstrumentDefinition::decode(bytes, SCHEMA).expect("this publisher composed it");
    String::from_utf8_lossy(&definition.symbol)
        .trim_end_matches('\0')
        .to_owned()
}

/// The distinct symbols a reference-data port published a definition for,
/// sorted.
///
/// Distinct because a full lap of a two-instrument set repeats, and the
/// question here is *which* instruments a channel described, not how often.
fn symbols_on(recorders: &harness::FeedRecorders) -> Vec<String> {
    let mut symbols: Vec<String> = recorders
        .refdata
        .messages()
        .iter()
        .filter(|(type_id, _)| *type_id == DEFINITION)
        .map(|(_, bytes)| symbol_of(bytes))
        .collect();
    symbols.sort();
    symbols.dedup();
    symbols
}

/// An admission on one shard moves that shard's manifest and no other.
///
/// `Manifest Seq` is defined per channel — "increments every time the published
/// instrument set changes **on this channel**" — so a subscriber on a quiet
/// shard must not see its manifest advance for an admission it can never
/// receive a message for. A process-wide sequence would advance all four.
#[test]
fn an_admission_on_one_shard_moves_one_manifest_and_leaves_the_others() {
    let mut h = harness_two_shards();
    let mut adapter = FakeAdapter::on_shards(&[("A-B", SHARD_A)]);
    assert!(h.publisher.poll_listings(&mut adapter));

    let before: Vec<Option<u16>> = [SHARD_A, SHARD_B]
        .iter()
        .map(|shard| h.publisher.refdata().manifest_seq(shard))
        .collect();

    // The poll is due-gated on `LISTING_POLL`, so a second call on the same
    // instant is a no-op that returns `false`. Asserting the gate rather than
    // ignoring it is what stops this test from reading a manifest that never
    // saw the admission and calling the result a per-shard property.
    let mut second = FakeAdapter::on_shards(&[("A-B", SHARD_A), ("C-D", SHARD_A)]);
    h.clock.advance(dz_publisher_runtime::LISTING_POLL);
    assert!(h.publisher.poll_listings(&mut second));

    let after: Vec<Option<u16>> = [SHARD_A, SHARD_B]
        .iter()
        .map(|shard| h.publisher.refdata().manifest_seq(shard))
        .collect();

    assert!(
        after[0] > before[0],
        "the admitting shard's manifest did not advance: {before:?} -> {after:?}"
    );
    assert_eq!(
        after[1], before[1],
        "the other shard's manifest advanced for an admission it cannot see: \
         {before:?} -> {after:?}"
    );
}

/// **The plan's centre.** Each reference-data port carries its own shard's
/// definitions and none of the other's.
///
/// Written as an exclusion on purpose. A publisher that packed the whole
/// published set onto every reference-data port would satisfy *A carries A*, and
/// that is exactly the publisher this change exists to stop being: it would make
/// `Instrument Count` describe the process, and a subscriber would collect
/// definitions for instruments no message will ever arrive for on the channel it
/// is bound to.
#[test]
fn each_reference_data_port_carries_its_own_shards_definitions_and_none_of_the_others() {
    let mut h = harness_two_shards();
    // Two instruments per shard, not one. With a single instrument each, the
    // pacer owes one definition per lap and a publisher that packed everything
    // onto everything would still put exactly one symbol on each port — so the
    // failure would surface as "carries none of its own" and the exclusion
    // below would never be reached. Two per shard is what makes a packing
    // publisher show up as four symbols where two belong.
    let mut adapter = FakeAdapter::on_shards(&[
        ("A-B", SHARD_A),
        ("A-C", SHARD_A),
        ("B-D", SHARD_B),
        ("B-E", SHARD_B),
    ]);
    assert!(h.publisher.poll_listings(&mut adapter));

    // Two ticks with time between them, for the pacer's reason: the first tick
    // with a published set starts the lap and owes nothing, so a single tick
    // would read as "no definitions" for a publisher that is working. The gap
    // is wide enough for a whole lap of a two-instrument set.
    let _ = h.publisher.tick();
    h.clock.advance(std::time::Duration::from_secs(20));
    let _ = h.publisher.tick();

    // Stated as equality, which is the inclusion and the exclusion in one
    // assertion: A's port carries A's two and nothing else, B's carries B's.
    let expected: [Vec<String>; 2] = [
        vec!["A-B".to_owned(), "A-C".to_owned()],
        vec!["B-D".to_owned(), "B-E".to_owned()],
    ];
    let mut ports = 0;
    for (index, shard) in h.shards.iter().enumerate() {
        for recorders in [shard.tob.as_ref(), shard.mbp.as_ref()]
            .into_iter()
            .flatten()
        {
            ports += 1;
            assert_eq!(
                symbols_on(recorders),
                expected[index],
                "shard {index}'s reference-data port does not carry exactly its \
                 own published set"
            );
        }
    }
    assert_eq!(
        ports, 4,
        "four channel instances is the arrangement under test; {ports} ports \
         means the harness changed and every assertion above narrowed with it"
    );
}

/// A quote reaches its own shard's channel and no other.
///
/// The routing half of the same property. Off the wrong shard's pipeline a
/// message leaves by a channel whose sequence series belongs to somebody else,
/// which a subscriber reads as its own.
#[test]
fn a_quote_reaches_its_own_shards_channel_and_no_other() {
    let mut h = harness_two_shards();
    let mut adapter = FakeAdapter::on_shards(&[("A-B", SHARD_A), ("C-D", SHARD_B)]);
    assert!(h.publisher.poll_listings(&mut adapter));
    // The second shard deliberately: a routing bug that always reaches for the
    // first would be invisible against the first.
    let on_b = adapter.handles()[1];

    h.publisher.arrive(quote(on_b, 1));

    let mut reached: Vec<usize> = Vec::new();
    for (index, shard) in h.shards.iter().enumerate() {
        for recorders in [shard.tob.as_ref(), shard.mbp.as_ref()]
            .into_iter()
            .flatten()
        {
            if recorders.mktdata.type_ids().contains(&0x03) {
                reached.push(index);
            }
        }
    }
    assert_eq!(
        reached,
        vec![1],
        "a quote for an instrument on the second shard reached {reached:?}"
    );
}

/// A manifest names the count of its own shard, not of the process.
#[test]
fn a_manifest_states_its_own_shards_instrument_count() {
    let mut h = harness_two_shards();
    // Unequal sets, or a process-wide count passes.
    let mut adapter =
        FakeAdapter::on_shards(&[("A-B", SHARD_A), ("C-D", SHARD_B), ("E-F", SHARD_B)]);
    assert!(h.publisher.poll_listings(&mut adapter));

    assert_eq!(h.publisher.refdata().published_on(SHARD_A), Some(1));
    assert_eq!(h.publisher.refdata().published_on(SHARD_B), Some(2));
    assert_eq!(
        h.publisher.refdata().published(),
        3,
        "the process-wide count is still the cap's number, and still three"
    );
}

/// A shard name this document has no channel for reaches the runtime, once.
///
/// The refusal itself was already right: the instrument is declined, the count
/// climbs, and nothing is published on a channel nobody chose. What was missing
/// was anybody seeing it. `dz-publisher-refdata` collects the distinct names and
/// writes no line — it constructs no metric and it logs nothing — so those names
/// are a signal only if the runtime drains them, and until this test nothing
/// did.
///
/// **What this asserts, and what it does not.** It asserts the drain: the
/// publisher hands the name up, once, and never again for the same name. It does
/// **not** assert the `eprintln!` in `tick_loop` that writes it, because no test
/// in this workspace runs that function and none captures stderr. That gap is
/// named here rather than papered over with an assertion that would pass either
/// way; the line's own composition is asserted in `run.rs`'s unit tests.
#[test]
fn a_shard_the_document_has_no_channel_for_is_named_once_however_often_it_is_offered() {
    let mut h = harness_two_shards();
    // Two instruments under one misspelling, so a drain reporting per offer
    // rather than per distinct name would hand back two.
    let mut adapter = FakeAdapter::on_shards(&[("A-B", "gamma"), ("C-D", "gamma")]);
    assert!(h.publisher.poll_listings(&mut adapter));

    assert_eq!(
        h.publisher.take_unknown_shards(),
        vec!["gamma".to_owned()],
        "the runtime did not drain the name the venue offered"
    );
    assert_eq!(
        h.publisher.refdata().published(),
        0,
        "an instrument on a shard this publisher has no channel for was published anyway"
    );
    assert_eq!(
        h.publisher.refdata().counts().declined_unknown_shard,
        2,
        "both offers are counted even though one name is reported"
    );

    // The whole set again, which is what the boundary promises an adapter may
    // do. A name already reported must not be reported twice: a venue
    // re-offering every second would otherwise be a line a second.
    h.clock.advance(dz_publisher_runtime::LISTING_POLL);
    let mut again = FakeAdapter::on_shards(&[("A-B", "gamma"), ("C-D", "gamma")]);
    assert!(h.publisher.poll_listings(&mut again));
    assert!(
        h.publisher.take_unknown_shards().is_empty(),
        "a name already reported was reported again"
    );
}

/// One poll is one step of `Manifest Seq` on the wire, on each shard it
/// changed, however many instruments it admitted or withdrew there.
///
/// Read off the reference-data port rather than off the registry, because the
/// manifests are what a subscriber and the specification's rule set see: the
/// first `Valid` one carries 1 whatever the size of the seed, and no two in a
/// row are further apart than one. An advance for each admission put the first
/// at the size of the set and each later poll's step at the number of
/// instruments it moved.
#[test]
fn a_poll_moves_the_manifest_on_the_wire_by_one_however_many_instruments_it_moved() {
    use dz_edge_refdata::ManifestSummary;

    /// `ManifestSummary`, on the reference-data port.
    const MANIFEST: u8 = 0x07;

    let mut h = harness_two_shards();
    let valid_seqs = |recorders: &harness::FeedRecorders| -> Vec<(u16, u32)> {
        recorders
            .refdata
            .messages()
            .iter()
            .filter(|(type_id, _)| *type_id == MANIFEST)
            .map(|(_, bytes)| ManifestSummary::decode(bytes).expect("composed"))
            .filter(|manifest| manifest.valid == 1)
            .map(|manifest| (manifest.manifest_seq, manifest.instrument_count))
            .collect()
    };
    let second = std::time::Duration::from_secs(1);

    // The seed: three instruments on A and two on B, in one poll.
    let mut seed = FakeAdapter::on_shards(&[
        ("A-B", SHARD_A),
        ("A-C", SHARD_A),
        ("A-D", SHARD_A),
        ("B-E", SHARD_B),
        ("B-F", SHARD_B),
    ]);
    assert!(h.publisher.poll_listings(&mut seed));
    let withdrawn = [seed.handles()[0], seed.handles()[1]];
    let _ = h.publisher.tick();
    h.clock.advance(second);
    let _ = h.publisher.tick();

    // A roll on A — two instruments out and three in, in one poll — while B's
    // set is offered again unchanged.
    let mut roll = FakeAdapter::on_shards(&[
        ("A-D", SHARD_A),
        ("A-G", SHARD_A),
        ("A-H", SHARD_A),
        ("A-I", SHARD_A),
        ("B-E", SHARD_B),
        ("B-F", SHARD_B),
    ]);
    for handle in withdrawn {
        roll.withdraw(handle);
    }
    h.clock.advance(dz_publisher_runtime::LISTING_POLL);
    assert!(h.publisher.poll_listings(&mut roll));
    for _ in 0..3 {
        let _ = h.publisher.tick();
        h.clock.advance(second);
    }

    for (shard, last) in [(&h.shards[0], (2, 4)), (&h.shards[1], (1, 2))] {
        for recorders in [&shard.tob, &shard.mbp] {
            let recorders = recorders.as_ref().expect("both specifications are carried");
            let seen = valid_seqs(recorders);
            assert_eq!(
                seen.first().map(|(seq, _)| *seq),
                Some(1),
                "the first `Valid` manifest states one change, not the size of the seed: {seen:?}"
            );
            assert_eq!(seen.last(), Some(&last), "{seen:?}");
            for pair in seen.windows(2) {
                assert!(
                    pair[1].0 == pair[0].0 || pair[1].0 == pair[0].0 + 1,
                    "two manifests in a row are more than one change apart: {seen:?}"
                );
            }
        }
    }
}

/// A manifest leaves with the advance, so the step a subscriber sees is one
/// whatever the manifest cadence is.
///
/// The listings poll runs every second and an operator may set
/// `manifest_cadence` longer; the bring-up guide uses five. Left to the
/// cadence, three polls that each change the set fall between two manifests,
/// and the second states a sequence three past the first. One poll per manifest,
/// as the test above has it, never meets that.
///
/// The second half is the order on the port: every definition is tagged with a
/// sequence a manifest before it has already stated, because a subscriber
/// discards one that is not.
#[test]
fn a_manifest_leaves_with_each_advance_so_a_long_cadence_does_not_skip_one() {
    use dz_edge_refdata::{InstrumentDefinition, ManifestSummary};

    const DEFINITION: u8 = 0x02;
    const MANIFEST: u8 = 0x07;
    const SCHEMA: u8 = 3;

    let mut h = harness::harness(dz_publisher_runtime::Feed {
        manifest_cadence: std::time::Duration::from_secs(5),
        ..harness::feed()
    });
    let second = std::time::Duration::from_secs(1);

    // The seed, then three polls a second apart that each admit one more. All
    // four fall inside one manifest cadence.
    let symbols = ["A-B", "A-C", "A-D", "A-E"];
    for listed in 1..=symbols.len() {
        let mut adapter = FakeAdapter::new(&symbols[..listed]);
        assert!(h.publisher.poll_listings(&mut adapter));
        let _ = h.publisher.tick();
        h.clock.advance(second);
    }
    // And long enough after for the cycle to define the set.
    for _ in 0..30 {
        let _ = h.publisher.tick();
        h.clock.advance(second);
    }

    let recorders = h.tob.as_ref().expect("top-of-book is carried");
    let mut stated: Vec<u16> = Vec::new();
    let mut definitions = 0;
    for (type_id, bytes) in recorders.refdata.messages() {
        match type_id {
            MANIFEST => {
                let manifest = ManifestSummary::decode(&bytes).expect("composed");
                if manifest.valid == 1 {
                    stated.push(manifest.manifest_seq);
                }
            }
            DEFINITION => {
                let definition = InstrumentDefinition::decode(&bytes, SCHEMA).expect("composed");
                definitions += 1;
                assert_eq!(
                    stated.last(),
                    Some(&definition.manifest_seq),
                    "a definition is tagged with a sequence the last manifest did not state"
                );
            }
            _ => {}
        }
    }

    assert!(definitions >= symbols.len(), "the set was defined");
    assert_eq!(stated.first(), Some(&1), "{stated:?}");
    assert_eq!(
        stated.last(),
        Some(&4),
        "four polls changed the set: {stated:?}"
    );
    for pair in stated.windows(2) {
        assert!(
            pair[1] == pair[0] || pair[1] == pair[0] + 1,
            "two manifests in a row are more than one change apart: {stated:?}"
        );
    }
}

/// Two matching engines on `Channel ID` 0, one ticker on each: every message
/// that carries a `Source ID` carries its own engine's.
///
/// What a subscriber joining both engines' groups keys on is `(Channel ID,
/// Instrument ID)`, so the two instruments must have different `Instrument
/// ID`s, and each engine's market data and definitions must name the engine
/// whose instrument they describe.
#[test]
fn each_shards_quotes_trades_levels_and_definitions_carry_its_own_source_id() {
    use dz_adapter_core::{
        Adapter, EventSink, InstrumentRef, ListingSink, ParseError, Payload, Strike,
    };
    use dz_edge_mbp::{BookClear, LevelUpdate};
    use dz_edge_refdata::StrikeInterval;
    use dz_edge_tob::{Quote, Trade};
    use harness::{
        bid_level, clear, harness_two_source_ids, spec, trade, ENGINE_A, ENGINE_A_SOURCE_ID,
        ENGINE_B, ENGINE_B_SOURCE_ID,
    };

    /// One ticker listed by both engines, each with a strike still pending.
    struct Engines {
        handles: Vec<InstrumentRef>,
    }

    impl Adapter for Engines {
        fn message_types(&self) -> &[&'static str] {
            &[]
        }

        fn poll_listings(&mut self, out: &mut dyn ListingSink) {
            self.handles.clear();
            for shard in [ENGINE_A, ENGINE_B] {
                let handle = out
                    .list_on(shard, &spec("A-B"))
                    .expect("each engine admits its own A-B");
                out.strike(handle, &Strike::Pending);
                self.handles.push(handle);
            }
        }

        fn on_payload(
            &mut self,
            _payload: &Payload<'_>,
            _out: &mut dyn EventSink,
        ) -> Result<(), ParseError> {
            Ok(())
        }

        fn snapshot(
            &self,
            _instrument: InstrumentRef,
            _out: &mut dyn dz_adapter_core::SnapshotSink,
        ) -> Result<dz_adapter_core::DepthBound, dz_adapter_core::AdapterError> {
            Err(dz_adapter_core::AdapterError::NotReady {
                detail: "no book in this test",
            })
        }
    }

    const QUOTE: u8 = 0x03;
    const TRADE: u8 = 0x04;
    const STRIKE: u8 = 0x09;
    const LEVEL: u8 = 0x40;
    const CLEAR: u8 = 0x41;

    let mut h = harness_two_source_ids();
    let mut adapter = Engines {
        handles: Vec::new(),
    };
    assert!(h.publisher.poll_listings(&mut adapter));
    for (at, &handle) in (1..).zip(&adapter.handles) {
        h.publisher.arrive(quote(handle, at));
        h.publisher.arrive(trade(handle, at));
        h.publisher.arrive(bid_level(handle, at));
        h.publisher.arrive(clear(handle, at));
    }
    // A whole lap of the definition cycle, for the pacer's reason.
    let _ = h.publisher.tick();
    h.clock.advance(std::time::Duration::from_secs(20));
    let _ = h.publisher.tick();

    let expected = [ENGINE_A_SOURCE_ID, ENGINE_B_SOURCE_ID];
    let mut instrument_ids: Vec<u32> = Vec::new();
    for (index, shard) in h.shards.iter().enumerate() {
        let expected = expected[index];
        let mut seen: Vec<u8> = Vec::new();
        let mut trades: Vec<Vec<u8>> = Vec::new();
        for recorders in [shard.tob.as_ref(), shard.mbp.as_ref()]
            .into_iter()
            .flatten()
        {
            let recorded = [Some(&recorders.mktdata), Some(&recorders.refdata)]
                .into_iter()
                .chain([recorders.snapshot.as_ref()])
                .flatten();
            for recorder in recorded {
                for (type_id, bytes) in recorder.messages() {
                    let source_id = match type_id {
                        QUOTE => Quote::decode(&bytes).expect("composed").source_id,
                        TRADE => {
                            trades.push(bytes.clone());
                            Trade::decode(&bytes).expect("composed").source_id
                        }
                        LEVEL => LevelUpdate::decode(&bytes).expect("composed").source_id,
                        CLEAR => BookClear::decode(&bytes).expect("composed").source_id,
                        DEFINITION => {
                            let definition =
                                InstrumentDefinition::decode(&bytes, SCHEMA).expect("composed");
                            instrument_ids.push(definition.instrument_id);
                            definition.source_id
                        }
                        STRIKE => StrikeInterval::decode(&bytes).expect("composed").source_id,
                        // Heartbeats, manifests and the rest carry no `Source ID`.
                        _ => continue,
                    };
                    assert_eq!(
                        source_id, expected,
                        "message 0x{type_id:02x} on engine {index}'s channels"
                    );
                    seen.push(type_id);
                }
            }
        }
        seen.sort_unstable();
        seen.dedup();
        assert_eq!(
            seen,
            [DEFINITION, QUOTE, TRADE, STRIKE, LEVEL, CLEAR],
            "engine {index} published every kind of message under test"
        );
        // One trade, lowered once, on both of the engine's feeds.
        assert_eq!(trades.len(), 2, "engine {index}'s trade on its two feeds");
        assert_eq!(trades[0], trades[1], "engine {index}'s trade bytes differ");
    }

    // One ticker on two engines is two instruments.
    instrument_ids.sort_unstable();
    instrument_ids.dedup();
    assert_eq!(instrument_ids.len(), 2, "{instrument_ids:?}");

    // One sequence series per engine, feed and port role on `Channel ID` 0,
    // and each engine's market data advanced its own.
    let rendered = h.metrics.render();
    let series: Vec<&str> = rendered
        .lines()
        .filter(|line| {
            line.starts_with("dz_publisher_egress_sequence_current{")
                && line.contains("channel_id=\"0\"")
        })
        .collect();
    let mut keys: Vec<(String, String, String, f64)> = series
        .iter()
        .map(|line| {
            let label = |name: &str| {
                let start = line.find(&format!("{name}=\"")).expect("labelled") + name.len() + 2;
                let end = start + line[start..].find('"').expect("closed");
                line[start..end].to_owned()
            };
            let value = line
                .rsplit_once(' ')
                .and_then(|(_, value)| value.parse().ok())
                .expect("a sample value");
            (label("source_id"), label("feed"), label("port_role"), value)
        })
        .collect();
    let total = keys.len();
    keys.sort_by(|a, b| (&a.0, &a.1, &a.2).cmp(&(&b.0, &b.1, &b.2)));
    keys.dedup_by(|a, b| (&a.0, &a.1, &a.2) == (&b.0, &b.1, &b.2));
    assert_eq!(keys.len(), total, "a series repeated a key: {series:?}");
    for source_id in ["32768", "32769"] {
        for feed in ["top-of-book", "market-by-price"] {
            let sent = keys
                .iter()
                .find(|(s, f, role, _)| s == source_id && f == feed && role == "mktdata")
                .unwrap_or_else(|| panic!("no mktdata series for {source_id} {feed}: {keys:?}"));
            assert!(
                sent.3 > 0.0,
                "{source_id}'s {feed} sequence never moved: {keys:?}"
            );
        }
        // And each engine's published set, on the `Channel ID` they share.
        let count = format!(
            "dz_publisher_refdata_instruments_current{{channel_id=\"0\",source_id=\"{source_id}\",venue=\"a-venue\"}} 1"
        );
        assert!(
            rendered.lines().any(|line| line == count),
            "{source_id}'s set is not one instrument:\n{rendered}"
        );
        // And its own channel's freshness, which its quote set.
        let fresh = format!(
            "dz_publisher_channel_last_published_timestamp_seconds{{channel_id=\"0\",feed=\"top-of-book\",source_id=\"{source_id}\",venue=\"a-venue\"}} "
        );
        let published: f64 = rendered
            .lines()
            .find_map(|line| line.strip_prefix(fresh.as_str()))
            .and_then(|value| value.parse().ok())
            .expect("the last-published series renders");
        assert!(published > 0.0, "{source_id}'s channel never published");
    }
}
