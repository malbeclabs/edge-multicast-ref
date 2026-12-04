//! Seeding a record from another publisher's `Instrument ID`s, without
//! depending on the layout it is written in.

use std::collections::HashMap;

use dz_edge_refdata::SYMBOL_LEN;

use crate::error::NamedEntries;
use crate::state::{
    is_venue_key, symbol_is_whole, unpadded, venue_key_field, Entry, IdAllocation, RecordError,
    RecordSourceIds, StateRecord, VenueKeys, FIRST_INSTRUMENT_ID,
};
use crate::store::{StateError, StateStore};

/// What [`seed`] writes into a state directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Seed {
    /// The `Source ID` the IDs were published under. A one-ID record already
    /// in the directory must have been minted under the same one; a version-5
    /// record must map some shard to it. Seeded entries are minted under it.
    pub source_id: u16,
    /// The `next_id` the other publisher would have minted next. Every ID in
    /// `entries` is below it, and the record keeps the larger of it and its
    /// own.
    pub next_id: u32,
    /// `(venue key, Instrument ID)` pairs: each key's ID as the other
    /// publisher published it. Each entry's `Symbol` is the key's wire field.
    pub entries: Vec<(String, u32)>,
    /// Forget every entry of an unkeyed record that `entries` does not
    /// resolve, rather than refusing the seed. Its ID stays below `next_id`
    /// and is never issued again, and the instrument, if listed, gets a new
    /// one.
    pub retire_unmapped: bool,
    /// The `[refdata] venue_keys` declaration the record will be opened
    /// under. It decides which entries of an unkeyed record have a known key,
    /// and how a pair matches one that does not.
    pub venue_keys: VenueKeys,
}

/// Why [`seed`] wrote nothing.
///
/// Every refusal but [`Store`](Self::Store) leaves the directory as it was.
#[derive(Debug, thiserror::Error)]
pub enum SeedError {
    /// The record in the directory was minted under another `Source ID`.
    #[error("the persisted state was minted under Source ID {persisted}, not {seeded}")]
    SourceIdMismatch { persisted: u16, seeded: u16 },

    /// The record in the directory serves several `Source ID`s, and no shard
    /// of it was served under the seed's.
    ///
    /// The seeded IDs would be minted under a matching engine no shard
    /// publishes, so no offer would ever recall them. Seed under the `Source
    /// ID` of the shard that publishes those instruments.
    #[error(
        "the seed's Source ID {seeded} is not one the persisted state serves a shard under \
         (it serves {persisted:?})"
    )]
    SourceIdNotInRecord { seeded: u16, persisted: Vec<u16> },

    /// Two seeds of one [`seed_engines`] call name one `Source ID`.
    ///
    /// Each engine's pairs are one seed. Two would each state a `next_id` and
    /// a `retire_unmapped` for the same engine, and nothing says which wins.
    #[error("two seeds of one call name Source ID {source_id}")]
    SourceIdSeededTwice { source_id: u16 },

    /// The seeds of one [`seed_engines`] call state different `venue_keys`
    /// declarations. The record is keyed under one.
    #[error("the seeds of one call state venue_keys = {first:?} and {other:?}")]
    VenueKeysDiffer { first: VenueKeys, other: VenueKeys },

    /// A key the record holds under another ID, or an ID it holds under
    /// another key. Both sides are named: the pair the seed states and what
    /// the record, or an earlier pair of the same seed, holds.
    #[error(
        "the seed names venue key {seeded_key:?} as Instrument ID {seeded_id}, and the record \
         holds {held_key:?} as Instrument ID {held_id}"
    )]
    Conflict {
        seeded_key: String,
        seeded_id: u32,
        held_key: String,
        held_id: u32,
    },

    /// An ID of `0`, or at or above the seed's own `next_id`.
    #[error("Instrument ID {instrument_id} is not between 1 and the seed's next_id {next_id}")]
    IdNotBelowNext { instrument_id: u32, next_id: u32 },

    /// An ID the record does not hold, below the record's `next_id`.
    ///
    /// The record may have issued it and forgotten it, and `next_id` is the
    /// only thing that keeps an ID from being issued twice. Below it, "not
    /// held" does not mean "never issued".
    #[error(
        "Instrument ID {instrument_id} is not in the record and is below its next_id \
         {next_id}, so it may have been issued and forgotten"
    )]
    IdMayBeForgotten { instrument_id: u32, next_id: u32 },

    /// Entries of an unkeyed record whose key the seed neither maps nor
    /// retires, named by ID and `Symbol`.
    ///
    /// A seed retires only its own engine's entries. Another engine's
    /// entries need a seed of their own, in the same [`seed_engines`] call.
    #[error(
        "{} entries of the record have no known venue key, and the seed neither maps nor \
         retires them: {}",
        entries.len(),
        NamedEntries(entries)
    )]
    Unresolved {
        entries: Vec<(u32, [u8; SYMBOL_LEN])>,
    },

    /// A key that is empty, over 256 bytes, or holds a NUL.
    #[error("{venue_key:?} is not a venue key: it is empty, over 256 bytes, or holds a NUL")]
    BadVenueKey { venue_key: String },

    /// The record allocates derived IDs, and the seed is not resolve-only.
    ///
    /// A derived record takes a seed that maps unresolved entries it already
    /// holds and does nothing else. Any other seed's IDs belong below a floor,
    /// so seeding comes before the switch to a derived allocation, not after.
    /// Retiring is refused too: the derivation would give a retired entry's
    /// ID back to its instrument the next time it is listed.
    #[error("the record allocates derived Instrument IDs, and only a seed that resolves entries it holds can be written into it")]
    RecordIsDerived,

    /// The record allocates IDs as `"derived"`, and the seed states its keys.
    ///
    /// No registry opens what that would write: `"derived"` derives from the
    /// `Symbol`, which a stated key may change, so the combination is refused
    /// at open as [`RefdataError::DerivedWithStatedVenueKeys`](crate::RefdataError::DerivedWithStatedVenueKeys),
    /// and the record could no longer be read under the declaration it was
    /// written under either. Refused here before anything is written, so the
    /// record in the directory is left as it was. `"derived_key"` derives from
    /// the key and takes a stated seed.
    #[error(
        "the record allocates derived Instrument IDs from the Symbol, and a seed with \
         venue_keys = \"stated\" would write a record no registry opens; use \"derived_key\""
    )]
    DerivedWithStatedVenueKeys,

    /// The record holds stated `Instrument ID`s, written under
    /// `id_allocation = "stated"`.
    ///
    /// A stated publisher takes no seed: its adapter states every ID on the
    /// next poll, and the record exists only to catch a collision or a moved
    /// ID. A seed's IDs are another publisher's numbering, which the venue did
    /// not state. Refused before anything is written.
    #[error(
        "the record holds stated Instrument IDs, and a stated publisher takes no seed: its \
         adapter states every ID"
    )]
    RecordIsStated,

    /// The record is keyed under the other `venue_keys` declaration. Neither
    /// can be read as the other; see
    /// [`RefdataError::VenueKeysChanged`](crate::RefdataError::VenueKeysChanged).
    #[error(
        "the record is keyed under venue_keys = {persisted:?}, and the seed states {seeded:?}"
    )]
    VenueKeysChanged {
        persisted: VenueKeys,
        seeded: VenueKeys,
    },

    /// The record in the directory is not one this build can read.
    #[error("the persisted state is damaged")]
    Record(#[from] RecordError),

    /// The directory could not be claimed, read or written, unchanged.
    ///
    /// **After [`StateError::Write`], reload before acting.** The store's
    /// contract calls that outcome unknown: a directory sync that fails after
    /// the rename leaves either the old record or the merged one. After
    /// [`StateError::NotReplaced`] nothing changed. Since the merge is a union
    /// that refuses every disagreement, the same seed run again over either
    /// record gives the same result, so retrying is safe.
    #[error("the state directory could not be used")]
    Store(#[source] StateError),
}

/// Write another publisher's `(venue key, Instrument ID)` pairs into a state
/// directory, as a keyed record a registry under `identity = "venue_key"`
/// opens.
///
/// For a publisher moving onto this runtime from its own registry, which
/// would otherwise write a record in a format it does not own. Kalshi's
/// shipped publisher's `instruments.json`, `{ "next_id": N, "tickers": {
/// ticker: id } }`, is exactly a [`Seed`].
///
/// **It merges into a record that is there**, which is what a handover in
/// both directions needs: import before the first start, export on a
/// rollback, import again. The export needs no API: in a keyed record every
/// entry carries its key, and [`StateRecord::load`] returns them. The merge
/// is the union of the two, and refuses every disagreement rather than
/// choosing a side; see [`SeedError`]. It also resolves the entries of an
/// unkeyed record whose key is not known, which is the only way such a record
/// opens under the venue key.
///
/// A record allocating derived IDs takes only a seed that resolves entries it
/// already holds: no new entries, no retiring, and a `next_id` equal to its
/// floor, which is not moved. A record holding stated IDs takes none; see
/// [`SeedError::RecordIsStated`]. A seed into an empty directory writes a
/// sequential record, which a registry under `"stated"` then refuses to open.
///
/// A version-5 record, one that serves several `Source ID`s, takes a seed for
/// one of them. Its keys are matched only against the entries minted under
/// that `Source ID`, and its IDs against every entry, since `Instrument ID`s
/// are one space for the process. Merging several one-engine publishers is
/// therefore one seed, for one engine; another engine's instruments whose IDs
/// collide are minted again. A seed retires only its own engine's entries, so
/// an unkeyed record whose other engines hold entries with no known key is
/// refused rather than losing them; [`seed_engines`] resolves every engine in
/// one write.
///
/// The store is claimed for the call and released when it returns, so a
/// registry can open the same directory afterwards. The result is one base,
/// written through [`StateStore::store`].
///
/// # Errors
///
/// Every [`SeedError`]. See [`SeedError::Store`] for the one whose outcome is
/// not known.
pub fn seed<S: StateStore>(store: S, seed: &Seed) -> Result<(), SeedError> {
    seed_engines(store, core::slice::from_ref(seed))
}

/// [`seed`] for several engines at once: one seed per `Source ID`, merged in
/// order and written as one base.
///
/// This is how an unkeyed version-5 record moves to the venue key. Each
/// engine's entries are resolved only by that engine's seed, and the record
/// is keyed only once every entry is resolved or retired, so seeding the
/// engines one call at a time cannot do it: each call would find the others'
/// entries unresolved. Here every engine's seed is applied before that check.
///
/// Every seed states the same `venue_keys`, and no two name one `Source ID`.
/// An empty slice writes nothing. A directory with no record takes a single
/// seed only: a record serving several `Source ID`s is begun by a registry,
/// which knows each shard's.
///
/// # Errors
///
/// As [`seed`], plus [`SeedError::SourceIdSeededTwice`] and
/// [`SeedError::VenueKeysDiffer`]. Any refusal writes nothing.
pub fn seed_engines<S: StateStore>(mut store: S, seeds: &[Seed]) -> Result<(), SeedError> {
    let Some(first) = seeds.first() else {
        return Ok(());
    };
    for (index, seed) in seeds.iter().enumerate() {
        if seed.venue_keys != first.venue_keys {
            return Err(SeedError::VenueKeysDiffer {
                first: first.venue_keys,
                other: seed.venue_keys,
            });
        }
        if seeds[..index]
            .iter()
            .any(|earlier| earlier.source_id == seed.source_id)
        {
            return Err(SeedError::SourceIdSeededTwice {
                source_id: seed.source_id,
            });
        }
    }
    store.claim().map_err(SeedError::Store)?;
    let record = match store.load().map_err(SeedError::Store)? {
        Some(bytes) => StateRecord::decode(&bytes)?,
        None => StateRecord::empty(first.source_id),
    };
    let merged = merge(record, seeds)?;
    let bytes = merged.encode();
    // The merge writes nothing a load would refuse; this is the check that it
    // did not, before the record is replaced by it.
    StateRecord::decode(&bytes)?;
    store.store(&bytes).map_err(SeedError::Store)
}

/// The record the seeds make of `record`, or why they make none. The seeds
/// share one `venue_keys` and name distinct `Source ID`s.
fn merge(record: StateRecord, seeds: &[Seed]) -> Result<StateRecord, SeedError> {
    for seed in seeds {
        admits(&record, seed)?;
    }
    let venue_keys = seeds[0].venue_keys;
    let derived = record.allocation.is_derived();

    // Each entry's key, where it is known. In a keyed record every one is; in
    // an unkeyed one only a whole Symbol under the symbol declaration.
    let mut keys: Vec<Option<Box<[u8]>>> = record
        .entries
        .iter()
        .map(|entry| {
            let known = record.keyed.is_some()
                || (venue_keys == VenueKeys::Symbol && symbol_is_whole(&entry.symbol));
            known.then(|| entry.key().into())
        })
        .collect();
    let mut entries = record.entries;
    // IDs are one space, so every entry can hold one.
    let mut by_id: HashMap<u32, usize> = entries
        .iter()
        .enumerate()
        .map(|(index, entry)| (entry.instrument_id, index))
        .collect();
    for seed in seeds {
        add_pairs(
            seed,
            record.next_id,
            derived,
            &mut entries,
            &mut keys,
            &mut by_id,
        )?;
    }

    // An entry with no known key is retired if its own engine's seed says
    // so. Another engine's seed does not speak for it.
    let retires = |source_id: u16| {
        seeds
            .iter()
            .any(|seed| seed.source_id == source_id && seed.retire_unmapped)
    };
    let unresolved: Vec<(u32, [u8; SYMBOL_LEN])> = entries
        .iter()
        .zip(&keys)
        .filter(|(entry, key)| key.is_none() && !retires(entry.source_id))
        .map(|(entry, _)| (entry.instrument_id, entry.symbol))
        .collect();
    if !unresolved.is_empty() {
        return Err(SeedError::Unresolved {
            entries: unresolved,
        });
    }
    let entries: Vec<Entry> = entries
        .into_iter()
        .zip(keys)
        .filter_map(|(entry, key)| {
            let key = key?;
            Some(Entry {
                venue_key: venue_key_field(&key, &entry.symbol),
                ..entry
            })
        })
        .collect();
    let seeded_next = seeds.iter().map(|seed| seed.next_id).max().unwrap_or(0);

    Ok(StateRecord {
        source_ids: record.source_ids,
        // A derived record's floor does not move; `admits` made each seed's
        // equal to it.
        next_id: record.next_id.max(seeded_next).max(FIRST_INSTRUMENT_ID),
        entries,
        allocation: record.allocation,
        keyed: Some(venue_keys),
    })
}

/// Merge one seed's pairs into the entries, refusing every disagreement.
///
/// `keys` is each entry's key where known, and gains the keys this seed
/// states. `record_next` is the `next_id` of the record as loaded.
fn add_pairs(
    seed: &Seed,
    record_next: u32,
    derived: bool,
    entries: &mut Vec<Entry>,
    keys: &mut Vec<Option<Box<[u8]>>>,
    by_id: &mut HashMap<u32, usize>,
) -> Result<(), SeedError> {
    // Keys are recalled per `Source ID`, so only the seed's engine's entries
    // can match one.
    let mut by_key: HashMap<Box<[u8]>, usize> = keys
        .iter()
        .enumerate()
        .filter(|(index, _)| entries[*index].source_id == seed.source_id)
        .filter_map(|(index, key)| Some((key.clone()?, index)))
        .collect();

    for (venue_key, instrument_id) in &seed.entries {
        let (venue_key, instrument_id) = (venue_key.as_str(), *instrument_id);
        let key = venue_key.as_bytes();
        if !is_venue_key(key) {
            return Err(SeedError::BadVenueKey {
                venue_key: venue_key.to_owned(),
            });
        }
        if !derived && (instrument_id == 0 || instrument_id >= seed.next_id) {
            return Err(SeedError::IdNotBelowNext {
                instrument_id,
                next_id: seed.next_id,
            });
        }
        let conflict = |entry: &Entry, held: &[u8]| SeedError::Conflict {
            seeded_key: venue_key.to_owned(),
            seeded_id: instrument_id,
            held_key: String::from_utf8_lossy(held).into_owned(),
            held_id: entry.instrument_id,
        };
        if let Some(&index) = by_key.get(key) {
            if entries[index].instrument_id != instrument_id {
                return Err(conflict(&entries[index], key));
            }
            continue;
        }
        match by_id.get(&instrument_id) {
            Some(&index) => {
                let entry = &entries[index];
                if let Some(held) = &keys[index] {
                    return Err(conflict(entry, held));
                }
                // Another engine's entry, whose key this seed cannot state.
                if entry.source_id != seed.source_id {
                    return Err(conflict(entry, unpadded(&entry.symbol)));
                }
                // An unresolved entry. Under the symbol declaration the key
                // is the one whose wire field is the entry's Symbol; under
                // stated keys it need not be, and the ID alone matches.
                let symbol = dz_edge_core::pad_ascii::<SYMBOL_LEN>(venue_key).0;
                if seed.venue_keys == VenueKeys::Symbol && symbol != entry.symbol {
                    return Err(conflict(entry, unpadded(&entry.symbol)));
                }
                entries[index].venue_key = venue_key_field(key, &entries[index].symbol);
                keys[index] = Some(key.into());
                by_key.insert(key.into(), index);
            }
            None => {
                if derived {
                    return Err(SeedError::RecordIsDerived);
                }
                if instrument_id < record_next {
                    return Err(SeedError::IdMayBeForgotten {
                        instrument_id,
                        next_id: record_next,
                    });
                }
                by_id.insert(instrument_id, entries.len());
                by_key.insert(key.into(), entries.len());
                keys.push(Some(key.into()));
                entries.push(Entry::keyed(instrument_id, seed.source_id, venue_key, None));
            }
        }
    }

    Ok(())
}

/// Why `record` takes no seed like `seed` at all, whatever its pairs.
fn admits(record: &StateRecord, seed: &Seed) -> Result<(), SeedError> {
    if record.allocation == IdAllocation::Stated {
        return Err(SeedError::RecordIsStated);
    }
    match &record.source_ids {
        RecordSourceIds::One(persisted) if *persisted != seed.source_id => {
            return Err(SeedError::SourceIdMismatch {
                persisted: *persisted,
                seeded: seed.source_id,
            });
        }
        RecordSourceIds::PerShard(_) if !record.source_ids.holds(seed.source_id) => {
            return Err(SeedError::SourceIdNotInRecord {
                seeded: seed.source_id,
                persisted: record.source_ids.source_ids(),
            });
        }
        RecordSourceIds::One(_) | RecordSourceIds::PerShard(_) => {}
    }
    if record.allocation == IdAllocation::Derived && seed.venue_keys == VenueKeys::Stated {
        return Err(SeedError::DerivedWithStatedVenueKeys);
    }
    if let Some(persisted) = record.keyed {
        if persisted != seed.venue_keys {
            return Err(SeedError::VenueKeysChanged {
                persisted,
                seeded: seed.venue_keys,
            });
        }
    }
    if record.allocation.is_derived() && (seed.retire_unmapped || seed.next_id != record.next_id) {
        return Err(SeedError::RecordIsDerived);
    }
    Ok(())
}
