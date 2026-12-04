//! Shards that publish two matching engines from one registry: each shard's
//! `Source ID` on what it publishes, recall scoped to the engine, one
//! `Instrument ID` space, and the record that remembers which shard was served
//! under which ID.
//!
//! The IDs are in the private range, 32768 and up, which the Source ID
//! Registry lets a publisher use for testing.

use std::collections::BTreeMap;
use std::time::Duration;

use dz_adapter_core::{
    AssetClass, InstrumentRef, InstrumentSpec, ListingSink, MarketModel, PriceBound, Scalar,
    SettleType, Strike,
};
use dz_publisher_lowering::SourceId;
use dz_publisher_refdata::{
    encode_line, seed, seed_engines, symbol_field, Admits, CycleSchedule, Entry, IdAllocation,
    ManualClock, MemoryStore, PublishedDefinition, RecordError, RecordSourceIds, RefdataError,
    Refusal, Registry, RegistryConfig, Seed, SeedError, SelectionPolicy, ShardConfig, StateRecord,
    VenueKeys, COMPACTION_FLOOR,
};

const ALPHA: &str = "alpha";
const BETA: &str = "beta";

type TestRegistry = Registry<MemoryStore, ManualClock>;

fn private(value: u16) -> SourceId {
    SourceId::new(value).expect("in the private range")
}

fn spec(symbol: &str) -> InstrumentSpec<'_> {
    InstrumentSpec {
        symbol,
        venue_key: None,
        leg1: None,
        leg2: None,
        asset_class: AssetClass::PredictionBinary,
        price_exponent: -4,
        qty_exponent: -2,
        market_model: MarketModel::Clob,
        tick_size: Scalar::text("0.0001"),
        lot_size: Scalar::text("0.01"),
        contract_value: None,
        quoted_per_contract: None,
        expiry_ns: None,
        settle_type: SettleType::Cash,
        price_bound: PriceBound::UnitInterval,
    }
}

fn shard(name: &str, channel_id: u8, source_id: u16) -> ShardConfig {
    ShardConfig {
        name: name.to_string(),
        channel_id,
        source_id: private(source_id),
        admits: Admits::Any,
    }
}

/// `alpha` on 32768 and `beta` on `beta_source_id`, both on `Channel ID` 0, as
/// two engines that keep their own `Channel ID` 0 are configured.
fn two_engines(beta_source_id: u16) -> Vec<ShardConfig> {
    vec![shard(ALPHA, 0, 32_768), shard(BETA, 0, beta_source_id)]
}

fn config(shards: Vec<ShardConfig>) -> RegistryConfig {
    RegistryConfig {
        shards,
        selection: SelectionPolicy::from_seed(8).expect("8 is a seed"),
        schedule: CycleSchedule::new(Duration::from_secs(30), 1232, 1),
        forget_delisted_after: None,
        id_allocation: IdAllocation::Sequential,
        identity: dz_publisher_refdata::Identity::Symbol,
        venue_keys: VenueKeys::Symbol,
    }
}

fn open(store: &MemoryStore, shards: Vec<ShardConfig>) -> Result<TestRegistry, RefdataError> {
    Registry::open(config(shards), store.clone(), ManualClock::new())
}

fn opened(store: &MemoryStore, shards: Vec<ShardConfig>) -> TestRegistry {
    let mut registry = open(store, shards).expect("the record is this configuration's");
    registry.seeding_complete();
    registry
}

fn id_of(registry: &TestRegistry, handle: InstrumentRef) -> u32 {
    registry
        .definition(handle)
        .expect("published")
        .instrument_id
}

fn admit(registry: &mut TestRegistry, shard: &str, symbol: &str) -> u32 {
    let handle = registry
        .offer(shard, &spec(symbol))
        .unwrap_or_else(|refusal| panic!("{symbol} on {shard} was refused: {refusal:?}"));
    id_of(registry, handle)
}

fn record_of(store: &MemoryStore) -> StateRecord {
    StateRecord::decode(&store.record().expect("a record")).expect("it reads back")
}

/// The wire `Symbol` field of `symbol`, as a record line writes it.
fn symbol_hex(symbol: &str) -> String {
    symbol_field(symbol)
        .0
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// Everything one shard's cycle emits over a whole lap.
fn lap(registry: &mut TestRegistry, clock: &ManualClock, shard: &str) -> Vec<PublishedDefinition> {
    let mut out = Vec::new();
    let mut seen = Vec::new();
    registry.definition_tick(shard, &mut out);
    seen.extend(out.iter().copied());
    for _ in 0..30 {
        clock.advance(Duration::from_secs(1));
        registry.definition_tick(shard, &mut out);
        seen.extend(out.iter().copied());
    }
    seen
}

#[test]
fn a_shard_restated_under_another_source_id_is_refused_naming_it() {
    let store = MemoryStore::new();
    let mut registry = opened(&store, two_engines(32_769));
    let on_alpha = admit(&mut registry, ALPHA, "AAA");
    let on_beta = admit(&mut registry, BETA, "BBB");
    drop(registry);

    // `beta`'s instruments were published under 32769. Opening with it at
    // 32770 would restate every one of them under another engine's identity.
    let refused = open(&store, two_engines(32_770));
    assert!(
        matches!(
            &refused,
            Err(RefdataError::ShardServedUnderAnotherSourceId {
                shard,
                persisted: 32_769,
                configured: 32_770,
            }) if shard == BETA
        ),
        "{refused:?}"
    );

    // As first stated, it opens and each shard recalls its own.
    let mut registry = opened(&store, two_engines(32_769));
    assert_eq!(admit(&mut registry, ALPHA, "AAA"), on_alpha);
    assert_eq!(admit(&mut registry, BETA, "BBB"), on_beta);
}

#[test]
fn each_shards_definitions_carry_its_source_id() {
    let clock = ManualClock::new();
    let mut registry = Registry::open(
        config(two_engines(32_769)),
        MemoryStore::new(),
        clock.clone(),
    )
    .expect("an empty directory is a cold start");
    registry.seeding_complete();

    for (shard, symbol, expected) in [(ALPHA, "AAA", 32_768), (BETA, "BBB", 32_769)] {
        let handle = registry.offer(shard, &spec(symbol)).expect("admitted");
        // Pending at listing, so the strike follows the first definition; then
        // fixed, which is a change sent on its own.
        registry.strike(handle, &Strike::Pending);
        assert_eq!(
            registry
                .instruments()
                .get(handle)
                .expect("admitted")
                .source_id
                .get(),
            expected,
            "the lowering's instrument on {shard}"
        );

        let seen = lap(&mut registry, &clock, shard);
        assert!(!seen.is_empty(), "{shard} defined nothing");
        for entry in &seen {
            assert_eq!(
                entry.definition.source_id, expected,
                "definition on {shard}"
            );
            let strike = entry
                .strike
                .expect("a pending strike follows the definition");
            assert_eq!(strike.source_id, expected, "pending strike on {shard}");
        }

        registry.strike(
            handle,
            &Strike::Fixed {
                lower: Some(dz_adapter_core::StrikeBound::inclusive(Scalar::text("0.5"))),
                upper: None,
                fixing_time_ns: None,
            },
        );
        let mut changes = Vec::new();
        registry.strike_changes(shard, &mut changes);
        assert_eq!(changes.len(), 1, "the fixed strike on {shard}");
        assert_eq!(changes[0].definition.source_id, expected);
        assert_eq!(
            changes[0].strike.expect("fixed").source_id,
            expected,
            "fixed strike on {shard}"
        );
    }
}

#[test]
fn one_ticker_on_two_engines_is_two_instruments() {
    // Two engines may list one ticker. With one recall map, the second offer
    // would find the first engine's instrument and be refused as a shard
    // restatement, and which engine published it would depend on the poll.
    let store = MemoryStore::new();
    let mut registry = opened(&store, two_engines(32_769));
    let on_alpha = admit(&mut registry, ALPHA, "A-B");
    let on_beta = admit(&mut registry, BETA, "A-B");
    assert_ne!(on_alpha, on_beta, "one ID space for the process");
    assert_eq!(registry.published_on(ALPHA), Some(1));
    assert_eq!(registry.published_on(BETA), Some(1));
    drop(registry);

    let mut registry = opened(&store, two_engines(32_769));
    assert_eq!(admit(&mut registry, BETA, "A-B"), on_beta);
    assert_eq!(admit(&mut registry, ALPHA, "A-B"), on_alpha);
}

#[test]
fn a_one_source_id_record_is_written_as_before() {
    // A process that states one `Source ID` writes layout 2, byte for byte:
    // the base its first mint writes, and the line its second appends.
    let store = MemoryStore::new();
    let mut registry = opened(&store, vec![shard(ALPHA, 0, 32_768)]);
    admit(&mut registry, ALPHA, "AAA");
    admit(&mut registry, ALPHA, "BBB");

    // Transcribed by hand: each `Symbol` is its three bytes and 61 bytes of NUL
    // padding.
    let expected = concat!(
        "dz-refdata-state 2 32768 2 1\n",
        "1 4141410000000000000000000000000000000000000000000000000000000000",
        "0000000000000000000000000000000000000000000000000000000000000000\n",
        "2 4242420000000000000000000000000000000000000000000000000000000000",
        "0000000000000000000000000000000000000000000000000000000000000000\n",
    );
    assert_eq!(
        String::from_utf8(store.record().expect("persisted")).expect("ASCII"),
        expected
    );
}

#[test]
fn a_one_source_id_record_is_continued_by_several() {
    let layout_2 = format!("dz-refdata-state 2 32768 2 1\n1 {}\n", symbol_hex("AAA"));
    let store = MemoryStore::new();
    store.set_record(layout_2.clone().into_bytes());

    let mut registry = opened(&store, two_engines(32_769));
    // Rewritten before the first mint, so no line is appended under a
    // `Source ID` the header does not name.
    let rewritten = record_of(&store);
    assert_eq!(
        rewritten.source_ids,
        RecordSourceIds::PerShard(BTreeMap::from([
            (ALPHA.to_string(), 32_768),
            (BETA.to_string(), 32_769),
        ]))
    );
    assert!(store
        .record()
        .expect("persisted")
        .starts_with(b"dz-refdata-state 5 "));

    // `alpha` states the record's ID and recalls its entry; `beta` mints above
    // `next_id`, under its own.
    assert_eq!(admit(&mut registry, ALPHA, "AAA"), 1);
    assert_eq!(admit(&mut registry, BETA, "AAA"), 2);
    let record = record_of(&store);
    let mut entries: Vec<(u32, u16)> = record
        .entries
        .iter()
        .map(|entry| (entry.instrument_id, entry.source_id))
        .collect();
    entries.sort_unstable();
    assert_eq!(entries, [(1, 32_768), (2, 32_769)]);
    drop(registry);

    // No shard states the record's ID: another publisher's record.
    let elsewhere = MemoryStore::new();
    elsewhere.set_record(layout_2.into_bytes());
    let refused = open(
        &elsewhere,
        vec![shard(ALPHA, 0, 32_769), shard(BETA, 0, 32_770)],
    );
    assert!(
        matches!(
            &refused,
            Err(RefdataError::StateBelongsToNoConfiguredSourceId {
                persisted: 32_768,
                configured,
            }) if configured == &[32_769, 32_770]
        ),
        "{refused:?}"
    );
}

#[test]
fn a_shard_the_record_has_not_served_is_mapped_before_its_first_mint() {
    let store = MemoryStore::new();
    let mut registry = opened(&store, two_engines(32_769));
    admit(&mut registry, ALPHA, "AAA");
    drop(registry);

    // A third engine joins. The header maps it before anything is minted for
    // it, so its first line names a `Source ID` the header knows.
    let three = || {
        let mut shards = two_engines(32_769);
        shards.push(shard("gamma", 0, 32_770));
        shards
    };
    let mut registry = opened(&store, three());
    assert_eq!(
        record_of(&store).source_ids,
        RecordSourceIds::PerShard(BTreeMap::from([
            (ALPHA.to_string(), 32_768),
            (BETA.to_string(), 32_769),
            ("gamma".to_string(), 32_770),
        ]))
    );
    let on_gamma = admit(&mut registry, "gamma", "GGG");
    drop(registry);

    // And a shard no longer configured is kept: naming it again under another
    // ID is still refused.
    let mut registry = opened(
        &store,
        vec![shard(ALPHA, 0, 32_768), shard("gamma", 0, 32_770)],
    );
    assert_eq!(admit(&mut registry, "gamma", "GGG"), on_gamma);
    drop(registry);
    assert!(matches!(
        open(&store, two_engines(32_771)),
        Err(RefdataError::ShardServedUnderAnotherSourceId {
            persisted: 32_769,
            configured: 32_771,
            ..
        })
    ));
}

#[test]
fn a_seed_names_a_source_id_the_record_holds() {
    let store = MemoryStore::new();
    let mut registry = opened(&store, two_engines(32_769));
    admit(&mut registry, ALPHA, "AAA");
    admit(&mut registry, BETA, "BBB");
    drop(registry);
    let before = store.record();

    let refused = seed(
        store.clone(),
        &Seed {
            source_id: 32_770,
            next_id: 10,
            entries: vec![("CCC".to_string(), 5)],
            retire_unmapped: false,
            venue_keys: VenueKeys::Symbol,
        },
    );
    assert!(
        matches!(
            &refused,
            Err(SeedError::SourceIdNotInRecord {
                seeded: 32_770,
                persisted,
            }) if persisted == &[32_768, 32_769]
        ),
        "{refused:?}"
    );
    assert_eq!(store.record(), before, "a refused seed writes nothing");
}

#[test]
fn a_version_5_record_reads_back_what_it_wrote_keyed_or_not() {
    let map = RecordSourceIds::PerShard(BTreeMap::from([
        (ALPHA.to_string(), 32_768),
        (BETA.to_string(), 32_769),
    ]));
    // One ticker under each engine, which only the `Source ID` tells apart.
    let entries = [
        Entry::keyed(1, 32_768, "A-B", None),
        Entry::keyed(2, 32_769, "A-B", Some(1_700_000_000)),
    ];
    for keyed in [None, Some(VenueKeys::Symbol)] {
        let entries = entries
            .iter()
            .map(|entry| Entry {
                venue_key: None,
                ..entry.clone()
            })
            .collect();
        let record = StateRecord {
            source_ids: map.clone(),
            next_id: 3,
            entries,
            allocation: IdAllocation::Sequential,
            keyed,
        };
        let bytes = record.encode();
        assert_eq!(StateRecord::decode(&bytes).expect("reads back"), record);

        // A mint under `beta` appended and cut inside its `Source ID` is an
        // append that never completed: dropped, and the record still reads.
        let mut torn = bytes.clone();
        torn.extend_from_slice(b"3 327");
        let loaded = StateRecord::load(&torn).expect("a torn final line is dropped");
        assert!(loaded.torn, "keyed: {keyed:?}");
        assert_eq!(loaded.record, record);

        // A whole line under a `Source ID` no shard was served under is not
        // one this build wrote.
        let mut stray = bytes;
        stray.extend_from_slice(&encode_line(Some(32_770), 3, &symbol_field("C-D").0));
        if keyed.is_none() {
            assert!(matches!(
                StateRecord::load(&stray),
                Err(RecordError::Malformed { .. })
            ));
        }
    }
}

#[test]
fn a_torn_layout_5_append_is_dropped() {
    // A crash mid-append leaves a final line with no newline. In layout 5 the
    // `Source ID` sits between the `Instrument ID` and the `Symbol`, so a cut
    // may land inside the `Source ID`, right after it, or inside the
    // `Symbol`. Each is an append that never completed, and each is dropped.
    // Read as an older layout, the `Source ID` would be taken for the
    // `Symbol` and the `Symbol` for a venue key, and the cut inside the
    // `Symbol` would be refused as damage.
    let record = |keyed| StateRecord {
        source_ids: RecordSourceIds::PerShard(BTreeMap::from([
            (ALPHA.to_string(), 32_768),
            (BETA.to_string(), 32_769),
        ])),
        next_id: 17,
        entries: vec![
            Entry::keyed(15, 32_768, "A-B", None),
            Entry::keyed(16, 32_769, "A-B", None),
        ],
        allocation: IdAllocation::Sequential,
        keyed,
    };
    for keyed in [None, Some(VenueKeys::Symbol)] {
        let record = record(keyed);
        for cut in ["17 327", "17 32768 ", "17 32768 ab12"] {
            let mut torn = record.encode();
            torn.extend_from_slice(cut.as_bytes());
            let loaded = StateRecord::load(&torn)
                .unwrap_or_else(|error| panic!("`{cut}` (keyed: {keyed:?}): {error}"));
            assert!(loaded.torn, "`{cut}` (keyed: {keyed:?})");
            assert_eq!(loaded.record, record, "`{cut}` (keyed: {keyed:?})");
        }
        // An empty `Source ID` before a `Symbol` is two spaces in a row, which
        // no append writes: damage, refused rather than dropped.
        let mut damaged = record.encode();
        damaged.extend_from_slice(b"17  ab12");
        assert!(
            matches!(
                StateRecord::load(&damaged),
                Err(RecordError::Malformed { .. })
            ),
            "keyed: {keyed:?}"
        );
    }
}

/// Two symbols whose derived IDs collide, as `derived.rs` finds them.
const COLLIDES: (&str, &str) = ("plumless", "buckeroo");

#[test]
fn a_shard_dropped_and_restored_recalls_its_ids() {
    // An operator takes `beta` out of the document for a while and puts it
    // back. Its entries stay in the record under 32769, in a space no offer
    // is recalled in, and a base written meanwhile keeps them. Dropping them
    // at open would hand `beta`'s instruments new IDs on its return, while
    // subscribers still hold books keyed on the old ones.
    let store = MemoryStore::new();
    let mut registry = opened(&store, two_engines(32_769));
    let on_alpha = admit(&mut registry, ALPHA, "AAA");
    let on_beta = admit(&mut registry, BETA, "BBB");
    drop(registry);

    // `alpha` alone, listing and delisting until the appended lines set a
    // compaction off, which writes the base.
    let mut registry = opened(&store, vec![shard(ALPHA, 0, 32_768)]);
    let stores = store.stores();
    for n in 0..=COMPACTION_FLOOR {
        let handle = registry
            .offer(ALPHA, &spec(&format!("W-{n}")))
            .expect("admitted");
        registry.delist(handle);
    }
    assert!(store.stores() > stores, "a base was written");
    drop(registry);

    let mut registry = opened(&store, two_engines(32_769));
    assert_eq!(admit(&mut registry, BETA, "BBB"), on_beta);
    assert_eq!(admit(&mut registry, ALPHA, "AAA"), on_alpha);
    drop(registry);

    // Under derived allocation the held ID stays taken while `beta` is out:
    // `alpha` offering a symbol that derives it is declined, not issued, or
    // one ID would name two instruments once `beta` is back.
    let derived = |shards| RegistryConfig {
        id_allocation: IdAllocation::Derived,
        ..config(shards)
    };
    let (held, newcomer) = COLLIDES;
    let store = MemoryStore::new();
    let mut registry = Registry::open(
        derived(two_engines(32_769)),
        store.clone(),
        ManualClock::new(),
    )
    .expect("a cold start");
    registry.seeding_complete();
    let held_id = admit(&mut registry, BETA, held);
    drop(registry);

    let mut registry = Registry::open(
        derived(vec![shard(ALPHA, 0, 32_768)]),
        store.clone(),
        ManualClock::new(),
    )
    .expect("the record is this configuration's");
    registry.seeding_complete();
    assert_eq!(
        registry.offer(ALPHA, &spec(newcomer)),
        Err(Refusal::IdUnavailable)
    );
    let reported = registry.take_unavailable_ids();
    assert_eq!(reported.len(), 1);
    assert_eq!(reported[0].instrument_id, held_id);
    assert_eq!(reported[0].holder, Some(symbol_field(held).0));
    drop(registry);

    let mut registry = Registry::open(
        derived(two_engines(32_769)),
        store.clone(),
        ManualClock::new(),
    )
    .expect("the record is this configuration's");
    registry.seeding_complete();
    assert_eq!(admit(&mut registry, BETA, held), held_id);
}

/// A registry over `two_engines(32_769)` that recalls by venue key.
fn by_key(store: &MemoryStore, venue_keys: VenueKeys) -> TestRegistry {
    let config = RegistryConfig {
        identity: dz_publisher_refdata::Identity::VenueKey,
        venue_keys,
        ..config(two_engines(32_769))
    };
    let mut registry =
        Registry::open(config, store.clone(), ManualClock::new()).expect("the record opens");
    registry.seeding_complete();
    registry
}

/// The ID `shard` recalls for `symbol` stated under `venue_key`.
fn admit_keyed(registry: &mut TestRegistry, shard: &str, symbol: &str, venue_key: &str) -> u32 {
    let spec = InstrumentSpec {
        venue_key: Some(venue_key),
        ..spec(symbol)
    };
    let handle = registry
        .offer(shard, &spec)
        .unwrap_or_else(|refusal| panic!("{venue_key} on {shard} was refused: {refusal:?}"));
    id_of(registry, handle)
}

fn stated(source_id: u16, next_id: u32, entries: &[(&str, u32)], retire: bool) -> Seed {
    Seed {
        source_id,
        next_id,
        entries: entries
            .iter()
            .map(|(key, id)| ((*key).to_string(), *id))
            .collect(),
        retire_unmapped: retire,
        venue_keys: VenueKeys::Stated,
    }
}

#[test]
fn an_unkeyed_two_engine_record_moves_to_stated_keys_in_one_call() {
    // Written under `identity = "symbol"`, so no entry has a known key under
    // stated keys, and each engine's entries can be resolved only by a seed
    // under its own `Source ID`.
    let store = MemoryStore::new();
    let mut registry = opened(&store, two_engines(32_769));
    let on_alpha = admit(&mut registry, ALPHA, "AAA");
    let on_beta = admit(&mut registry, BETA, "BBB");
    drop(registry);
    let before = store.record();
    let next_id = record_of(&store).next_id;

    // One engine alone is refused, naming the other engine's entry. Retiring
    // does not reach it: a seed retires only its own engine's entries.
    for retire in [false, true] {
        let refused = seed(
            store.clone(),
            &stated(32_768, next_id, &[("alpha:AAA", on_alpha)], retire),
        );
        assert!(
            matches!(
                &refused,
                Err(SeedError::Unresolved { entries })
                    if entries.iter().map(|(id, _)| *id).eq([on_beta])
            ),
            "retire_unmapped = {retire}: {refused:?}"
        );
        assert_eq!(store.record(), before, "a refused seed writes nothing");
    }

    seed_engines(
        store.clone(),
        &[
            stated(32_768, next_id, &[("alpha:AAA", on_alpha)], false),
            stated(32_769, next_id, &[("beta:BBB", on_beta)], false),
        ],
    )
    .expect("every engine's entries are resolved");
    let record = record_of(&store);
    assert_eq!(record.keyed, Some(VenueKeys::Stated));
    assert_eq!(record.entries.len(), 2);

    let mut registry = by_key(&store, VenueKeys::Stated);
    assert_eq!(
        admit_keyed(&mut registry, ALPHA, "AAA", "alpha:AAA"),
        on_alpha
    );
    assert_eq!(admit_keyed(&mut registry, BETA, "BBB", "beta:BBB"), on_beta);
}

#[test]
fn a_second_engine_seeded_with_the_first_engines_key_keeps_both() {
    // `alpha` holds `K` as 1. `beta` is a second engine listing a ticker of
    // the same name, under its own ID.
    let record = StateRecord {
        source_ids: RecordSourceIds::PerShard(BTreeMap::from([
            (ALPHA.to_string(), 32_768),
            (BETA.to_string(), 32_769),
        ])),
        next_id: 2,
        entries: vec![Entry::keyed(1, 32_768, "K", None)],
        allocation: IdAllocation::Sequential,
        keyed: Some(VenueKeys::Symbol),
    };
    let store = MemoryStore::new();
    store.set_record(record.encode());
    let before = store.record();
    let seed_beta = |entries: &[(&str, u32)]| Seed {
        venue_keys: VenueKeys::Symbol,
        ..stated(32_769, 3, entries, false)
    };

    // `Instrument ID`s are one space for the process: `beta` cannot claim
    // `alpha`'s, under any key.
    for key in ["K", "L"] {
        let refused = seed(store.clone(), &seed_beta(&[(key, 1)]));
        assert!(
            matches!(
                &refused,
                Err(SeedError::Conflict { seeded_id: 1, held_key, held_id: 1, .. })
                    if held_key == "K"
            ),
            "{key}: {refused:?}"
        );
        assert_eq!(store.record(), before, "a refused seed writes nothing");
    }

    seed(store.clone(), &seed_beta(&[("K", 2)])).expect("one key, two engines");
    let record = record_of(&store);
    assert_eq!(
        record
            .entries
            .iter()
            .map(|entry| (entry.instrument_id, entry.source_id, entry.key()))
            .collect::<Vec<_>>(),
        [(1, 32_768, &b"K"[..]), (2, 32_769, &b"K"[..])]
    );

    let mut registry = by_key(&store, VenueKeys::Symbol);
    assert_eq!(admit(&mut registry, ALPHA, "K"), 1);
    assert_eq!(admit(&mut registry, BETA, "K"), 2);
}

#[test]
fn one_call_seeds_each_engine_once_under_one_declaration() {
    let store = MemoryStore::new();
    let mut registry = opened(&store, two_engines(32_769));
    admit(&mut registry, ALPHA, "AAA");
    drop(registry);
    let before = store.record();

    let twice = seed_engines(
        store.clone(),
        &[
            stated(32_768, 5, &[("a", 3)], false),
            stated(32_768, 5, &[("b", 4)], false),
        ],
    );
    assert!(
        matches!(
            twice,
            Err(SeedError::SourceIdSeededTwice { source_id: 32_768 })
        ),
        "{twice:?}"
    );
    let differ = seed_engines(
        store.clone(),
        &[
            stated(32_768, 5, &[("a", 3)], false),
            Seed {
                venue_keys: VenueKeys::Symbol,
                ..stated(32_769, 5, &[("b", 4)], false)
            },
        ],
    );
    assert!(
        matches!(
            differ,
            Err(SeedError::VenueKeysDiffer {
                first: VenueKeys::Stated,
                other: VenueKeys::Symbol,
            })
        ),
        "{differ:?}"
    );
    seed_engines(store.clone(), &[]).expect("no seed writes nothing");
    assert_eq!(store.record(), before);
}

#[test]
fn a_shard_name_a_record_cannot_carry_is_refused_before_the_claim() {
    // The record reads back only lowercase letters, digits and hyphens. A
    // registry that wrote `Book_A` would write a record the next open
    // refuses, and `,` and `=` would break the header's own grammar.
    let store = MemoryStore::new();
    for name in ["Book_A", "a,b", "a=b", ""] {
        let refused = open(&store, vec![shard(name, 0, 32_768), shard(BETA, 1, 32_769)]);
        assert!(
            matches!(
                &refused,
                Err(RefdataError::ShardNameNotRecordable { shard }) if shard == name
            ),
            "`{name}`: {:?}",
            refused.err()
        );
        // Under one `Source ID` too: a second rewrites the record in layout 5.
        let refused = open(&store, vec![shard(name, 0, 32_768)]);
        assert!(
            matches!(&refused, Err(RefdataError::ShardNameNotRecordable { .. })),
            "`{name}`: {:?}",
            refused.err()
        );
    }
    assert_eq!(store.record(), None, "nothing was written");
    opened(&store, two_engines(32_769));
}
