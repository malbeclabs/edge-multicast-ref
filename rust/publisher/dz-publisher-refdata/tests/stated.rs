//! Stated `Instrument ID`s: the adapter states the ID its venue already
//! publishes, and the registry checks, stores and publishes it.
//!
//! These hold what `"stated"` promises: a stated ID survives a restart, `0`
//! included; two publishers with no shared state agree on every ID; and a
//! collision or a moved ID is refused, counted and named, never followed.

use std::time::Duration;

use dz_adapter_core::{
    AssetClass, InstrumentRef, InstrumentSpec, ListingSink, MarketModel, PriceBound, Scalar,
    SettleType, DEFAULT_SHARD,
};
use dz_publisher_lowering::SourceId;
use dz_publisher_refdata::{
    symbol_field, Admits, CycleSchedule, IdAllocation, Identity, ManualClock, MemoryStore, MovedId,
    RefdataError, Refusal, Registry, RegistryConfig, SelectionPolicy, ShardConfig, StateRecord,
    VenueKeys,
};

const SOURCE_ID: u16 = 7;

type TestRegistry = Registry<MemoryStore, ManualClock>;

fn spec(key: &str) -> InstrumentSpec<'_> {
    InstrumentSpec {
        symbol: key,
        venue_key: None,
        leg1: None,
        leg2: None,
        asset_class: AssetClass::CryptoSpot,
        price_exponent: -4,
        qty_exponent: -2,
        market_model: MarketModel::Clob,
        tick_size: Scalar::text("0.0001"),
        lot_size: Scalar::text("0.01"),
        contract_value: None,
        quoted_per_contract: None,
        expiry_ns: None,
        settle_type: SettleType::NotApplicable,
        price_bound: PriceBound::Unbounded,
    }
}

fn config(id_allocation: IdAllocation) -> RegistryConfig {
    RegistryConfig {
        shards: vec![ShardConfig::default_shard(
            3,
            SourceId::new(SOURCE_ID).expect("7 is an assigned production id"),
        )],
        selection: SelectionPolicy::from_seed(16).expect("16 is a seed"),
        schedule: CycleSchedule::new(Duration::from_secs(30), 1232, 8),
        forget_delisted_after: None,
        id_allocation,
        identity: Identity::VenueKey,
        venue_keys: VenueKeys::Symbol,
    }
}

fn stated() -> RegistryConfig {
    config(IdAllocation::Stated)
}

fn opened(store: &MemoryStore, config: RegistryConfig, clock: &ManualClock) -> TestRegistry {
    let mut registry =
        Registry::open(config, store.clone(), clock.clone()).expect("the directory is usable");
    registry.seeding_complete();
    registry
}

fn id_of(registry: &TestRegistry, handle: InstrumentRef) -> u32 {
    registry
        .definition(handle)
        .expect("published")
        .instrument_id
}

/// Every `Instrument ID` one lap of the definition cycle puts on the wire.
fn emitted(registry: &mut TestRegistry, clock: &ManualClock) -> Vec<u32> {
    let mut out = Vec::new();
    let mut seen = Vec::new();
    for _ in 0..24 {
        clock.advance(Duration::from_secs(1));
        registry.definition_tick(DEFAULT_SHARD, &mut out);
        seen.extend(out.iter().map(|owed| owed.definition.instrument_id));
    }
    seen.sort_unstable();
    seen
}

// ---------------------------------------------------------------------------
// Published, persisted and reloaded
// ---------------------------------------------------------------------------

#[test]
fn a_stated_id_survives_a_restart() {
    let store = MemoryStore::new();
    let clock = ManualClock::new();
    {
        let mut registry = opened(&store, stated(), &clock);
        let handle = registry
            .offer_stated(DEFAULT_SHARD, &spec("a"), 41)
            .expect("admitted under its stated ID");
        assert_eq!(id_of(&registry, handle), 41);
    }
    let record = StateRecord::load(&store.record().expect("written")).expect("readable");
    assert_eq!(record.version, 6);
    assert_eq!(record.record.next_id, 0, "nothing is minted under stated");

    let mut registry = opened(&store, stated(), &clock);
    let handle = registry
        .offer_stated(DEFAULT_SHARD, &spec("a"), 41)
        .expect("recalled under its stated ID");
    assert_eq!(id_of(&registry, handle), 41);
    assert_eq!(registry.counts().declined_id_moved, 0);
}

#[test]
fn instrument_id_0_is_published_persisted_and_reloaded() {
    let store = MemoryStore::new();
    let clock = ManualClock::new();
    {
        let mut registry = opened(&store, stated(), &clock);
        let handle = registry
            .list_stated(DEFAULT_SHARD, &spec("a"), 0)
            .expect("0 is the venue's own ID under stated");
        assert_eq!(id_of(&registry, handle), 0);
        assert_eq!(emitted(&mut registry, &clock), vec![0]);
    }
    let record = StateRecord::decode(&store.record().expect("written")).expect("readable");
    assert_eq!(record.entries.len(), 1);
    assert_eq!(record.entries[0].instrument_id, 0);

    let mut registry = opened(&store, stated(), &clock);
    let handle = registry
        .list_stated(DEFAULT_SHARD, &spec("a"), 0)
        .expect("recalled");
    assert_eq!(id_of(&registry, handle), 0);
    assert_eq!(emitted(&mut registry, &clock), vec![0]);
    assert_eq!(registry.counts().declined_unrepresentable, 0);
}

#[test]
fn two_registries_with_no_shared_state_agree_on_every_id() {
    let listings = [("a", 0), ("b", 5), ("c", 9)];
    let clock = ManualClock::new();
    let mut first = opened(&MemoryStore::new(), stated(), &clock);
    let mut second = opened(&MemoryStore::new(), stated(), &clock);
    let published = |registry: &mut TestRegistry, order: &[(&str, u32)]| {
        let mut ids: Vec<(String, u32)> = order
            .iter()
            .map(|&(key, id)| {
                let handle = registry
                    .offer_stated(DEFAULT_SHARD, &spec(key), id)
                    .expect("admitted");
                (key.to_owned(), id_of(registry, handle))
            })
            .collect();
        ids.sort();
        ids
    };
    let mut reversed = listings;
    reversed.reverse();
    let forwards = published(&mut first, &listings);
    let backwards = published(&mut second, &reversed);
    assert_eq!(forwards, backwards);
    assert_eq!(
        forwards,
        vec![
            ("a".to_owned(), 0),
            ("b".to_owned(), 5),
            ("c".to_owned(), 9)
        ]
    );
}

// ---------------------------------------------------------------------------
// A collision is refused, never moved
// ---------------------------------------------------------------------------

#[test]
fn a_collision_is_refused_and_names_the_holder() {
    let clock = ManualClock::new();
    let mut registry = opened(&MemoryStore::new(), stated(), &clock);
    let a = registry
        .offer_stated(DEFAULT_SHARD, &spec("a"), 7)
        .expect("the first to state 7");
    assert_eq!(
        registry.offer_stated(DEFAULT_SHARD, &spec("b"), 7),
        Err(Refusal::IdUnavailable)
    );
    assert_eq!(id_of(&registry, a), 7, "the holder keeps its ID");
    assert_eq!(registry.counts().declined_id_unavailable, 1);

    let named = registry.take_unavailable_ids();
    assert_eq!(named.len(), 1);
    assert_eq!(named[0].venue_key.as_deref(), Some(&b"b"[..]));
    assert_eq!(named[0].holder_venue_key.as_deref(), Some(&b"a"[..]));
    assert_eq!(named[0].holder, Some(symbol_field("a").0));
    assert_eq!(named[0].instrument_id, 7);
    assert!(!named[0].below_floor, "stated IDs have no floor");
}

#[test]
fn a_collision_with_a_delisted_instrument_is_refused() {
    // The retired entry is what stops a venue's re-use of a retired ID from
    // reaching the wire, which is why forgetting is refused under stated.
    let clock = ManualClock::new();
    let mut registry = opened(&MemoryStore::new(), stated(), &clock);
    let a = registry
        .offer_stated(DEFAULT_SHARD, &spec("a"), 0)
        .expect("admitted");
    registry.delist(a);
    assert_eq!(
        registry.offer_stated(DEFAULT_SHARD, &spec("b"), 0),
        Err(Refusal::IdUnavailable)
    );
    let named = registry.take_unavailable_ids();
    assert_eq!(named[0].holder_venue_key.as_deref(), Some(&b"a"[..]));
    assert!(
        !named[0].below_floor,
        "0 is an ID like any other under stated, not one below a floor"
    );
}

#[test]
fn two_engines_stating_one_id_collide() {
    // `Instrument ID`s are one space for the process, so the collision rule
    // is too, whatever the shard or its `Source ID`.
    let shard = |name: &str, source_id: u16| ShardConfig {
        name: name.to_owned(),
        channel_id: 0,
        source_id: SourceId::new(source_id).expect("in the private range"),
        admits: Admits::Any,
    };
    let clock = ManualClock::new();
    let mut registry = opened(
        &MemoryStore::new(),
        RegistryConfig {
            shards: vec![shard("engine-a", 32_768), shard("engine-b", 32_769)],
            ..stated()
        },
        &clock,
    );
    registry
        .offer_stated("engine-a", &spec("a"), 0)
        .expect("engine-a's first instrument");
    assert_eq!(
        registry.offer_stated("engine-b", &spec("b"), 0),
        Err(Refusal::IdUnavailable)
    );
}

// ---------------------------------------------------------------------------
// A moved ID is refused, never followed
// ---------------------------------------------------------------------------

#[test]
fn a_moved_id_is_refused_after_a_restart() {
    let store = MemoryStore::new();
    let clock = ManualClock::new();
    {
        let mut registry = opened(&store, stated(), &clock);
        registry
            .offer_stated(DEFAULT_SHARD, &spec("a"), 5)
            .expect("admitted as 5");
    }
    let mut registry = opened(&store, stated(), &clock);
    assert_eq!(
        registry.offer_stated(DEFAULT_SHARD, &spec("a"), 6),
        Err(Refusal::IdMoved)
    );
    assert_eq!(
        registry.published(),
        0,
        "nothing is admitted under either ID"
    );
    assert_eq!(registry.counts().declined_id_moved, 1);
    assert_eq!(
        registry.take_moved_ids(),
        vec![MovedId {
            venue_key: b"a".to_vec().into_boxed_slice(),
            symbol: symbol_field("a").0,
            recorded: 5,
            stated: 6,
            published: false,
        }]
    );
    // Named once per key, however often the venue offers it.
    let _ = registry.offer_stated(DEFAULT_SHARD, &spec("a"), 6);
    assert_eq!(registry.counts().declined_id_moved, 2);
    assert!(registry.take_moved_ids().is_empty());
}

#[test]
fn a_moved_id_on_a_published_instrument_stands_and_is_counted() {
    let clock = ManualClock::new();
    let mut registry = opened(&MemoryStore::new(), stated(), &clock);
    let a = registry
        .offer_stated(DEFAULT_SHARD, &spec("a"), 5)
        .expect("admitted as 5");
    let again = registry
        .offer_stated(DEFAULT_SHARD, &spec("a"), 6)
        .expect("the handle is returned, as for a restated shard");
    assert_eq!(again, a);
    assert_eq!(id_of(&registry, a), 5, "the published definition stands");
    assert_eq!(registry.counts().declined_id_moved, 1);
    assert_eq!(
        registry.take_moved_ids(),
        vec![MovedId {
            venue_key: b"a".to_vec().into_boxed_slice(),
            symbol: symbol_field("a").0,
            recorded: 5,
            stated: 6,
            published: true,
        }]
    );
}

#[test]
fn one_key_moved_on_two_engines_is_named_for_each() {
    // A venue key is scoped to its `Source ID`, so two engines hold one key
    // under two IDs, and a move on each is two refusals to name.
    let shard = |name: &str, source_id: u16| ShardConfig {
        name: name.to_owned(),
        channel_id: 0,
        source_id: SourceId::new(source_id).expect("in the private range"),
        admits: Admits::Any,
    };
    let clock = ManualClock::new();
    let mut registry = opened(
        &MemoryStore::new(),
        RegistryConfig {
            shards: vec![shard("engine-a", 32_768), shard("engine-b", 32_769)],
            ..stated()
        },
        &clock,
    );
    registry
        .offer_stated("engine-a", &spec("a"), 5)
        .expect("engine-a's a, as 5");
    registry
        .offer_stated("engine-b", &spec("a"), 6)
        .expect("engine-b's a, as 6");
    registry
        .offer_stated("engine-a", &spec("a"), 15)
        .expect("the published definition stands");
    registry
        .offer_stated("engine-b", &spec("a"), 16)
        .expect("the published definition stands");
    assert_eq!(registry.counts().declined_id_moved, 2);
    let moved = |recorded, stated| MovedId {
        venue_key: b"a".to_vec().into_boxed_slice(),
        symbol: symbol_field("a").0,
        recorded,
        stated,
        published: true,
    };
    assert_eq!(registry.take_moved_ids(), vec![moved(5, 15), moved(6, 16)]);
}

// ---------------------------------------------------------------------------
// The declaration
// ---------------------------------------------------------------------------

#[test]
fn an_offer_with_no_id_is_refused_under_stated() {
    let clock = ManualClock::new();
    let mut registry = opened(&MemoryStore::new(), stated(), &clock);
    assert_eq!(
        registry.offer(DEFAULT_SHARD, &spec("a")),
        Err(Refusal::IdNotStated)
    );
    assert!(registry.list(&spec("a")).is_none());
    assert_eq!(registry.counts().declined_stated_id_mismatch, 2);
    assert_eq!(registry.published(), 0);
}

#[test]
fn a_stated_id_is_refused_under_another_allocation() {
    for allocation in [
        IdAllocation::Sequential,
        IdAllocation::Derived,
        IdAllocation::DerivedKey,
    ] {
        let clock = ManualClock::new();
        let mut registry = opened(&MemoryStore::new(), config(allocation), &clock);
        assert_eq!(
            registry.offer_stated(DEFAULT_SHARD, &spec("a"), 5),
            Err(Refusal::StatedIdUndeclared),
            "{allocation:?}"
        );
        assert_eq!(registry.counts().declined_stated_id_mismatch, 1);
        assert_eq!(registry.published(), 0);
    }
}

#[test]
fn u32_max_is_refused_as_reserved() {
    let clock = ManualClock::new();
    let store = MemoryStore::new();
    let mut registry = opened(&store, stated(), &clock);
    assert_eq!(
        registry.offer_stated(DEFAULT_SHARD, &spec("a"), u32::MAX),
        Err(Refusal::StatedIdReserved)
    );
    assert_eq!(registry.counts().declined_unrepresentable, 1);
    assert!(store.record().is_none(), "nothing was written");
}

// ---------------------------------------------------------------------------
// At open
// ---------------------------------------------------------------------------

#[test]
fn stated_ids_without_the_venue_key_are_refused_at_open() {
    let error = Registry::open(
        RegistryConfig {
            identity: Identity::Symbol,
            ..stated()
        },
        MemoryStore::new(),
        ManualClock::new(),
    )
    .unwrap_err();
    assert!(
        matches!(error, RefdataError::StatedWithoutVenueKey),
        "{error}"
    );
}

#[test]
fn forgetting_under_stated_ids_is_refused_at_open() {
    let error = Registry::open(
        RegistryConfig {
            forget_delisted_after: Some(Duration::from_secs(3_600)),
            ..stated()
        },
        MemoryStore::new(),
        ManualClock::new(),
    )
    .unwrap_err();
    assert!(
        matches!(error, RefdataError::ForgettingUnderStatedIds),
        "{error}"
    );
}

#[test]
fn a_record_is_never_moved_to_or_from_stated() {
    let clock = ManualClock::new();
    // A sequential record, opened under stated.
    let sequential = MemoryStore::new();
    opened(&sequential, config(IdAllocation::Sequential), &clock)
        .offer(DEFAULT_SHARD, &spec("a"))
        .expect("minted");
    let error = Registry::open(stated(), sequential, clock.clone()).unwrap_err();
    assert!(
        matches!(
            error,
            RefdataError::StatedAllocationChanged {
                persisted: IdAllocation::Sequential,
                configured: IdAllocation::Stated
            }
        ),
        "{error}"
    );

    // A stated record, opened under each of the others.
    let record = MemoryStore::new();
    opened(&record, stated(), &clock)
        .offer_stated(DEFAULT_SHARD, &spec("a"), 0)
        .expect("admitted");
    for allocation in [
        IdAllocation::Sequential,
        IdAllocation::Derived,
        IdAllocation::DerivedKey,
    ] {
        let error = Registry::open(config(allocation), record.clone(), clock.clone()).unwrap_err();
        assert!(
            matches!(
                error,
                RefdataError::StatedAllocationChanged {
                    persisted: IdAllocation::Stated,
                    ..
                }
            ),
            "{allocation:?}: {error}"
        );
    }
}
