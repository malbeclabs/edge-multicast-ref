//! What is persisted, and what refusing to read it prevents.

use std::collections::{BTreeMap, HashMap};

use dz_edge_refdata::SYMBOL_LEN;

/// The tag every record starts with, so a file that is not one of ours is told
/// apart from one of ours that is damaged.
const FORMAT_TAG: &str = "dz-refdata-state";

/// The record layout this build writes under [`IdAllocation::Sequential`].
///
/// A version rather than a guess: a later layout is refused by name, and a
/// refusal at startup is the only safe answer to a state file this build cannot
/// read — see [`StateRecord::load`].
const FORMAT_VERSION: u32 = 2;

/// The record layout this build writes under [`IdAllocation::Derived`].
///
/// Version 2 with the allocation named in the header, where the second number
/// is the floor rather than a `next_id` that advances. Only a derived
/// publisher writes it, so a sequential one keeps writing version 2 and can
/// still roll back to a build that reads nothing later.
const FORMAT_VERSION_DERIVED: u32 = 3;

/// The header's last field in version 3.
const DERIVED_TAG: &str = "derived";

/// The record layout this build writes under [`Identity::VenueKey`], whatever
/// the allocation.
///
/// Version 2 or 3 with a third field on every line, the venue key, and a
/// header naming the allocation and [`VenueKeys`]. Only a keyed publisher
/// writes it, so one that never sets `identity` keeps writing what an older
/// build reads.
const FORMAT_VERSION_KEYED: u32 = 4;

/// The allocation as a version-4 header names it.
const SEQUENTIAL_TAG: &str = "sequential";

/// [`IdAllocation::DerivedKey`] as a version-4 header names it.
const DERIVED_KEY_TAG: &str = "derived_key";

/// How a version-4 line says the venue key is its `Symbol` with the padding
/// removed. Allowed only where [`symbol_is_whole`] holds.
const SYMBOL_IS_KEY: &str = "-";

/// The longest venue key, in bytes. Four times the wire field, and refused
/// rather than truncated past it, because a truncated key would merge two
/// instruments again.
pub(crate) const MAX_VENUE_KEY_LEN: usize = 256;

/// The fewest bytes of padding that prove a `Symbol` was not cut.
///
/// `pad_ascii` cuts at the field's width but never inside a UTF-8 character:
/// when the cut lands inside one it backs up to that character's first byte,
/// and the one to three bytes it gives up become padding. Four bytes of
/// padding is more than any cut leaves.
const WHOLE_SYMBOL_PADDING: usize = 4;

/// The record layout a registry writes once it has been opened with more than
/// one distinct `Source ID`, whatever the allocation and the identity.
///
/// The version-4 header with the process-wide `Source ID` replaced by a map of
/// each shard to the `Source ID` it was served under, and a `Source ID` on
/// every line after the `Instrument ID`. Only a process with several IDs writes
/// it, so one that never states two keeps writing what an older build reads.
/// It is never written back down to an older layout: the map is what refuses a
/// shard restated under another `Source ID`, and an older layout cannot hold
/// it.
const FORMAT_VERSION_PER_SHARD: u32 = 5;

/// How a version-5 header says the record keys on the `Symbol`, where a
/// keyed one names its [`VenueKeys`] declaration.
const UNKEYED_TAG: &str = "-";

/// The record layout this build writes under [`IdAllocation::Stated`], whatever
/// the process's `Source ID`s.
///
/// Version 4's layout in a process with one `Source ID`, and version 5's in a
/// process with several, with three differences: the header names `stated`,
/// its second number is always 0, and an entry may hold `Instrument ID` 0. A
/// number of its own rather than a new tag on version 4 or 5, so that a build
/// that does not know `"stated"` refuses the record as
/// [`RecordError::UnsupportedVersion`]. Under version 4 it would report a
/// header that does not name its allocation, which sends an operator after
/// damage that is not there.
const FORMAT_VERSION_STATED: u32 = 6;

/// [`IdAllocation::Stated`] as a version-6 header names it.
const STATED_TAG: &str = "stated";

/// The last field of a version-6 header in a process with one `Source ID`,
/// where a process with several writes its shard map.
const ONE_SOURCE_ID_TAG: &str = "-";

/// The layout before appended lines, which this build still reads.
///
/// A base with no entry count and no timestamps. Every entry in it is read
/// as recorded published, and the registry rewrites it as the current version
/// when it opens, since a line appended to it could not be told apart from the
/// base.
const FORMAT_VERSION_V1: u32 = 1;

/// How a symbol the record does not hold is given its `Instrument ID`.
///
/// A symbol the record holds keeps its ID under either. The two differ only in
/// what a new symbol gets, and so in whether two publishers that never
/// exchange anything can agree.
///
/// `#[non_exhaustive]` so that a third policy does not break a caller that
/// matches on this one.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum IdAllocation {
    /// The next number, `next_id`, in the order the venue first offers each
    /// instrument. A fact about this process's history, so two publishers
    /// agree only while they see every listing in the same order.
    #[default]
    Sequential,
    /// [`derive_instrument_id`] of the `Symbol`, at or above the record's
    /// floor. A fact about the instrument, so two publishers that start from
    /// the same record agree on every ID with no coordination, except where a
    /// colliding pair is first admitted in different orders, which
    /// [`Refusal::IdUnavailable`](crate::Refusal::IdUnavailable) describes.
    ///
    /// **Every path of a channel starts from the same record, or all of them
    /// start from none.** A publisher started cold derives IDs for symbols that
    /// a seeded one holds below its floor, and disagrees on every one of them.
    Derived,
    /// [`derive_instrument_id_from_key`] of the venue key, under
    /// [`Identity::VenueKey`] only: [`Derived`](Self::Derived) with the key as
    /// its input, and the same floor, the same decline-never-move rule, the
    /// same refusal of forgetting and the same seeding rule.
    ///
    /// A different input derives different IDs, so it is a name of its own,
    /// and a record is never moved between it and `Derived`. Under
    /// `Derived`, two keys that share a `Symbol` derive one ID and the second
    /// is declined; under this, each derives its own.
    DerivedKey,
    /// The ID the adapter states when it lists, through
    /// [`ListingSink::list_stated`](dz_adapter_core::ListingSink::list_stated),
    /// under [`Identity::VenueKey`] only. Nothing is minted: the venue's own
    /// IDs are kept, `0` included, so a publisher moving onto this runtime
    /// keeps the IDs its subscribers hold. Two publishers agree on every ID
    /// while the venue's IDs are stable, because both take them from the
    /// adapter.
    ///
    /// The registry still checks, stores and publishes each one. A stated ID
    /// another key holds is declined as a collision, and a key the record
    /// holds under one ID, stated under another, is declined as a moved ID.
    /// Neither is ever followed. The record is written in version 6, and a
    /// record is never moved between this and any other allocation.
    Stated,
}

/// What the registry recalls an instrument by: `[refdata] identity`.
///
/// `#[non_exhaustive]` for the reason [`IdAllocation`] is.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Identity {
    /// The padded wire `Symbol`, as before. The venue key is ignored, and the
    /// record is written in version 2 or 3.
    #[default]
    Symbol,
    /// The venue key: [`InstrumentSpec::venue_key`](dz_adapter_core::InstrumentSpec::venue_key),
    /// or the stated `symbol` untruncated where it is `None`. Two instruments
    /// may share a `Symbol` and never a key. The record is written in version
    /// 4, which carries the key beside the `Symbol`.
    VenueKey,
}

/// Whether the adapter states keys of its own: `[refdata] venue_keys`.
///
/// Declared rather than inferred because the open has to know it before the
/// first offer: it decides which entries of an unkeyed record have a known key.
/// Read only under [`Identity::VenueKey`], and refused under
/// [`Identity::Symbol`].
///
/// `#[non_exhaustive]` for the reason [`IdAllocation`] is.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum VenueKeys {
    /// Every key is the stated `symbol`. An offer stating a `venue_key` that
    /// differs from its `symbol` is refused as
    /// [`Refusal::VenueKeyNotDeclared`](crate::Refusal::VenueKeyNotDeclared).
    #[default]
    Symbol,
    /// The adapter states its keys, and they need not be its `Symbol`s.
    Stated,
}

impl IdAllocation {
    /// The record layout written under this allocation by a publisher that
    /// keys on the `Symbol`.
    const fn version(self) -> u32 {
        match self {
            Self::Sequential => FORMAT_VERSION,
            Self::Derived => FORMAT_VERSION_DERIVED,
            // Refused under the symbol identity, so only ever keyed.
            Self::DerivedKey => FORMAT_VERSION_KEYED,
            Self::Stated => FORMAT_VERSION_STATED,
        }
    }

    /// Whether a new instrument's ID is derived rather than the next number:
    /// what decides that the header's number is a floor.
    #[must_use]
    pub const fn is_derived(self) -> bool {
        matches!(self, Self::Derived | Self::DerivedKey)
    }

    /// The allocation's name in a version-4, 5 or 6 header.
    const fn tag(self) -> &'static str {
        match self {
            Self::Sequential => SEQUENTIAL_TAG,
            Self::Derived => DERIVED_TAG,
            Self::DerivedKey => DERIVED_KEY_TAG,
            Self::Stated => STATED_TAG,
        }
    }

    fn from_tag(tag: &str) -> Option<Self> {
        match tag {
            SEQUENTIAL_TAG => Some(Self::Sequential),
            DERIVED_TAG => Some(Self::Derived),
            DERIVED_KEY_TAG => Some(Self::DerivedKey),
            STATED_TAG => Some(Self::Stated),
            _ => None,
        }
    }
}

impl VenueKeys {
    /// The declaration's name in a version-4 header.
    const fn tag(self) -> &'static str {
        match self {
            Self::Symbol => "symbol",
            Self::Stated => "stated",
        }
    }

    fn from_tag(tag: &str) -> Option<Self> {
        match tag {
            "symbol" => Some(Self::Symbol),
            "stated" => Some(Self::Stated),
            _ => None,
        }
    }
}

/// The record layout a record with this allocation, this keying and these
/// `Source ID`s is written in.
///
/// A stated record is version 6 in both forms: its header's last field says
/// which, so the version does not have to.
const fn layout_version(allocation: IdAllocation, keyed: bool, per_shard: bool) -> u32 {
    if matches!(allocation, IdAllocation::Stated) {
        FORMAT_VERSION_STATED
    } else if per_shard {
        FORMAT_VERSION_PER_SHARD
    } else if keyed {
        FORMAT_VERSION_KEYED
    } else {
        allocation.version()
    }
}

/// Whether a venue key is one this crate accepts: 1 to
/// [`MAX_VENUE_KEY_LEN`] bytes, none of them NUL.
///
/// A NUL is refused because the `Symbol` is NUL-padded: a key ending in one
/// would have the same `Symbol` as the key without it, and a record line
/// saying "the key is the `Symbol`" could not say which was meant.
#[must_use]
pub(crate) fn is_venue_key(key: &[u8]) -> bool {
    (1..=MAX_VENUE_KEY_LEN).contains(&key.len()) && !key.contains(&0)
}

/// A `Symbol` with its trailing NUL padding removed.
#[must_use]
pub(crate) fn unpadded(symbol: &[u8; SYMBOL_LEN]) -> &[u8] {
    let end = symbol
        .iter()
        .rposition(|&byte| byte != 0)
        .map_or(0, |last| last + 1);
    &symbol[..end]
}

/// Whether a `Symbol` cannot have been cut from a longer name, and is a key:
/// at least four bytes of padding, no NUL before them, and at least one byte
/// that is not padding.
///
/// Padding alone does not prove it. A ticker of 63 ASCII bytes followed by `é`
/// is 65 bytes, and its `Symbol` is the 63 bytes and one NUL, the same field as
/// the 63-byte ticker alone: the cut backed up out of the two-byte character.
/// No cut leaves four bytes of padding. A NUL before the padding is no key at
/// all, since a key holds none.
#[must_use]
pub(crate) fn symbol_is_whole(symbol: &[u8; SYMBOL_LEN]) -> bool {
    let kept = unpadded(symbol);
    !kept.is_empty() && SYMBOL_LEN - kept.len() >= WHOLE_SYMBOL_PADDING && !kept.contains(&0)
}

/// Whether `name` can be a shard in a version-5 header: lowercase letters,
/// digits and hyphens, as the document's own shard names are, so neither `=`
/// nor `,` nor a space can occur in one.
pub(crate) fn is_shard_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
}

/// One instrument's persisted identity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    /// The `Instrument ID` minted for this symbol, once, ever.
    pub instrument_id: u32,
    /// The `Source ID` this entry was minted under: the matching engine whose
    /// instrument it is.
    ///
    /// What an entry is recalled by is scoped to it, so two engines may each
    /// hold an entry for one ticker, under two `Instrument ID`s. Written on the
    /// line in version 5, and in version 6 when its header maps shards.
    /// Versions 1 to 4 carry one `Source ID` in the header, and every entry
    /// read from one takes it.
    pub source_id: u16,
    /// The wire's `Symbol` field, NUL-padded, exactly as it was published.
    ///
    /// The venue's own ticker is *not* what is keyed on. The field is 64 bytes
    /// on the wire, so two venue tickers that differ only past that width are
    /// one symbol to every subscriber, and keying on the venue's string would
    /// mint them two `Instrument ID`s that publish as the same instrument.
    pub symbol: [u8; SYMBOL_LEN],
    /// The venue key, in a keyed record. `None` is a key that is the `Symbol`
    /// with its padding removed, and allowed only where the `Symbol` cannot
    /// have been cut from a longer name: at least four bytes of padding and no
    /// NUL before them. Always `None` in versions 1 to 3, which carry no key.
    pub venue_key: Option<Box<[u8]>>,
    /// `None` when the instrument was published at the time this entry was
    /// written. Otherwise the Unix second it was last published, which is what
    /// `forget_delisted_after` is measured from.
    pub delisted_at: Option<u64>,
}

impl Entry {
    /// An entry for a venue key, minted under `source_id`, with the `Symbol`
    /// the wire carries for it and the key written as `-` wherever that says
    /// the same thing.
    #[must_use]
    pub fn keyed(
        instrument_id: u32,
        source_id: u16,
        venue_key: &str,
        delisted_at: Option<u64>,
    ) -> Self {
        let symbol = dz_edge_core::pad_ascii::<SYMBOL_LEN>(venue_key).0;
        Self {
            instrument_id,
            source_id,
            symbol,
            venue_key: venue_key_field(venue_key.as_bytes(), &symbol),
            delisted_at,
        }
    }

    /// The venue key this entry is recalled by in a keyed record: the one it
    /// carries, or its `Symbol` with the padding removed.
    #[must_use]
    pub fn key(&self) -> &[u8] {
        self.venue_key
            .as_deref()
            .unwrap_or_else(|| unpadded(&self.symbol))
    }
}

/// What a keyed record holds for `key` beside `symbol`: `None`, written `-`,
/// where the key is the whole `Symbol` with its padding removed, and the key
/// itself otherwise. A key of 61 bytes or more is therefore always held, even
/// one equal to its `Symbol`, so the record never has to guess whether a
/// `Symbol` is a whole key or a cut prefix.
#[must_use]
pub(crate) fn venue_key_field(key: &[u8], symbol: &[u8; SYMBOL_LEN]) -> Option<Box<[u8]>> {
    if symbol_is_whole(symbol) && unpadded(symbol) == key {
        None
    } else {
        Some(key.into())
    }
}

/// Everything that has to survive a restart.
///
/// Three fields, and each is here because losing it breaks a promise a
/// subscriber is already relying on:
///
/// - The **entries** are the promise that an `Instrument ID` names the same
///   instrument tomorrow. A subscriber keys a book on one.
/// - **`next_id`** is the promise that an `Instrument ID` is never re-issued.
///   It is never derived as `max(entries) + 1`: a delisted entry can be
///   forgotten, and a `next_id` computed from what is left would hand a retired
///   ID to a new instrument. `next_id` is the only thing standing between the
///   two.
/// - The **`Source ID`**, or in a process with several the `Source ID` each
///   shard was served under, is what makes the other two checkable. A state
///   directory belongs to one publisher, and reading another publisher's ID
///   map would publish its IDs under our own `Source ID`. See
///   [`RecordSourceIds`].
///
/// `Manifest Seq` is **not** here. It could be, and carrying it would be worse
/// than useless: a restart cannot honour the continuity that would imply, since
/// the published set is rebuilt from whatever the venue offers on the next poll.
/// A subscriber is told about the restart by `Valid` passing through 0 and by
/// the channel's own `Reset Count`, and both of those are truthful. Persisting
/// it would also put a flush on the delisting path, which needs none.
///
/// # The layout
///
/// ```text
/// dz-refdata-state 2 <source_id> <next_id> <base entries>
/// <instrument_id> <symbol, 128 hex digits>
/// <instrument_id> <symbol, 128 hex digits> <unix seconds>
/// ...
/// <instrument_id> <symbol, 128 hex digits>
/// ```
///
/// Version 4, which a keyed publisher writes, names the allocation and the
/// [`VenueKeys`] declaration in its header and carries the venue key as a third
/// field on every line, in hexadecimal or as `-`:
///
/// ```text
/// dz-refdata-state 4 <source_id> <next_id> <base entries> <allocation> <venue keys>
/// <instrument_id> <symbol, 128 hex digits> <venue key, hex | ->
/// <instrument_id> <symbol, 128 hex digits> <venue key, hex | -> <unix seconds>
/// ```
///
/// Version 5, which a registry opened with more than one distinct `Source ID`
/// writes, names the allocation as version 4 does, then the [`VenueKeys`]
/// declaration or `-` for a record keyed on the `Symbol`, then each shard with
/// the `Source ID` it was served under, sorted by shard name. Every line carries
/// its entry's `Source ID` after the `Instrument ID`, and the venue key field
/// is present exactly when the header names a declaration:
///
/// ```text
/// dz-refdata-state 5 <next_id> <base entries> <allocation> <venue keys | -> <shard>=<source_id>[,<shard>=<source_id>...]
/// <instrument_id> <source_id> <symbol, 128 hex digits> [<venue key, hex | ->] [<unix seconds>]
/// ```
///
/// Version 6, which a registry under [`IdAllocation::Stated`] writes, always
/// ends its header with the shard-map field. In a process with one `Source ID`
/// that field is `-`, and the rest is version 4's header and lines. In a
/// process with several it is the shard map, and the rest is version 5's. A
/// line carries a `Source ID` exactly when the field is not `-`. The second
/// number is always 0, since nothing is minted, and an entry may hold
/// `Instrument ID` 0:
///
/// ```text
/// dz-refdata-state 6 <source_id> 0 <base entries> stated <venue keys> -
/// <instrument_id> <symbol, 128 hex digits> <venue key, hex | -> [<unix seconds>]
///
/// dz-refdata-state 6 0 <base entries> stated <venue keys> <shard>=<source_id>[,<shard>=<source_id>...]
/// <instrument_id> <source_id> <symbol, 128 hex digits> <venue key, hex | -> [<unix seconds>]
/// ```
///
/// A **base** — the header and as many entries as it counts — followed by
/// **appended lines**. [`encode`](Self::encode) writes a base and
/// [`encode_line`] writes one appended line, which is what makes a mint cost a
/// line rather than the whole history. [`load`](Self::load) reads both and
/// folds the appended lines into the entries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StateRecord {
    /// Which `Source ID` the record's entries were minted under. Decides
    /// whether it is written in version 5.
    pub source_ids: RecordSourceIds,
    /// Under [`IdAllocation::Derived`], the **floor**: no derived ID below it
    /// is ever minted, and it never advances. It is the `next_id` of the
    /// sequential record the allocation was switched on over, which is what
    /// stops a derived ID from landing on one that was minted and forgotten.
    /// Always 0 under [`IdAllocation::Stated`], which mints nothing.
    pub next_id: u32,
    pub entries: Vec<Entry>,
    /// Which rule the record was written under. Decides the layout and what a
    /// line may carry; see [`IdAllocation`].
    pub allocation: IdAllocation,
    /// `Some` for a keyed record, version 4 or 6, with the declaration it was
    /// written under. `None` for versions 1 to 3, which key on the `Symbol`.
    pub keyed: Option<VenueKeys>,
}

/// The `Source ID`s a record was minted under.
///
/// One `Instrument ID` space either way: an ID is never held by two entries,
/// whatever their `Source ID`. What is scoped to the `Source ID` is what an
/// entry is recalled by.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecordSourceIds {
    /// Layouts 1 to 4, and layout 6 whose header ends in `-`: every entry was
    /// minted under this one.
    One(u16),
    /// Layout 5, and layout 6 with a shard map: each shard the record has
    /// served, with the `Source ID` it was served under. A shard the configuration no longer names is kept, so
    /// naming it again under another ID is still refused.
    PerShard(BTreeMap<String, u16>),
}

impl RecordSourceIds {
    /// Whether `source_id` is one the record's entries may be minted under:
    /// the one, or a value of the shard map.
    #[must_use]
    pub fn holds(&self, source_id: u16) -> bool {
        match self {
            Self::One(one) => *one == source_id,
            Self::PerShard(map) => map.values().any(|&value| value == source_id),
        }
    }

    /// Every distinct `Source ID` the record names, in ascending order.
    #[must_use]
    pub fn source_ids(&self) -> Vec<u16> {
        let mut ids: Vec<u16> = match self {
            Self::One(one) => vec![*one],
            Self::PerShard(map) => map.values().copied().collect(),
        };
        ids.sort_unstable();
        ids.dedup();
        ids
    }

    /// Whether the record is written with a `Source ID` on every line:
    /// version 5, or version 6 with a shard map.
    #[must_use]
    pub const fn is_per_shard(&self) -> bool {
        matches!(self, Self::PerShard(_))
    }
}

/// A record as read back, and what reading it found besides the entries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Loaded {
    /// The base with every appended line folded in.
    pub record: StateRecord,
    /// The layout it was written in. Anything but the layout of the record's
    /// own [`allocation`](StateRecord::allocation) is rewritten when the
    /// registry opens, and so is a record opened under another allocation or
    /// whose [`RecordSourceIds`] the configuration changes.
    pub version: u32,
    /// How many entries the base held.
    pub base: usize,
    /// How many complete appended lines followed the base.
    pub appended: usize,
    /// Whether a final appended line with no newline was dropped: an append
    /// that never completed, whose admission therefore never happened.
    pub torn: bool,
    /// How many bytes of the record were read, which is every byte but a torn
    /// final line: what the record is cut back to, to take that line off.
    pub complete: usize,
}

impl Loaded {
    /// Whether the record has to be rewritten before a line can be appended to
    /// it under `identity`, by a registry that will write `source_ids`: a layout
    /// this build does not append to, an unkeyed record opened by a keyed
    /// publisher, or a shard map that must change.
    ///
    /// The last is a one-ID record first opened with several `Source ID`s,
    /// which becomes version 5, or a version-5 record opened with a shard it
    /// does not map yet. Both are rewritten before the first mint, so no line
    /// is appended under a `Source ID` the header does not name.
    ///
    /// A torn final line is not one. Cutting it off is enough, and needs no
    /// free space, where a rewrite needs room for the whole record.
    #[must_use]
    pub fn needs_rewrite(&self, identity: Identity, source_ids: &RecordSourceIds) -> bool {
        let keyed = identity == Identity::VenueKey;
        self.version != layout_version(self.record.allocation, keyed, source_ids.is_per_shard())
            // Version 5 is one number for a keyed record and an unkeyed one.
            || self.record.keyed.is_some() != keyed
            || self.record.source_ids != *source_ids
    }
}

/// Why a persisted record could not be read.
///
/// Every one of these is a startup refusal and none is recoverable by
/// continuing. The alternative — treating an unreadable record as an empty one
/// — is the specific failure the persistence exists to prevent: minting from
/// the start of the ID space again hands `Instrument ID` 1 to whatever the
/// venue happens to offer first, while subscribers still hold books keyed on
/// the ID 1 that was published yesterday.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RecordError {
    #[error("not a reference-data state record: it does not begin with {FORMAT_TAG}")]
    NotOurFormat,

    /// A record written by a later build.
    ///
    /// Refused rather than read on a best-effort basis: a layout this build
    /// does not know may hold a field whose absence changes what the fields it
    /// does know mean.
    #[error(
        "state record format {found} is not one this build reads (it writes {FORMAT_VERSION})"
    )]
    UnsupportedVersion { found: u32 },

    #[error("state record line {line}: {what}")]
    Malformed { line: usize, what: &'static str },

    /// Two entries claim one `Instrument ID`.
    #[error("state record: Instrument ID {instrument_id} appears twice")]
    DuplicateId { instrument_id: u32 },

    /// Two entries claim one `Symbol`, in a record that keys on it. A keyed
    /// record allows it: two keys may share a `Symbol`.
    #[error("state record: a Symbol appears twice, under IDs {first} and {second}")]
    DuplicateSymbol { first: u32, second: u32 },

    /// Two entries of a keyed record claim one venue key.
    #[error("state record: a venue key appears twice, under IDs {first} and {second}")]
    DuplicateVenueKey { first: u32, second: u32 },

    /// A venue key that is not hexadecimal, not 1 to 256 bytes, or holds a
    /// NUL.
    #[error(
        "state record line {line}: the venue key is not 1 to 256 bytes of hexadecimal with no NUL"
    )]
    BadVenueKey { line: usize },

    /// A `-` where the `Symbol` may have been cut, so it does not say what
    /// the key is: fewer than four bytes of padding, or a NUL before them.
    #[error(
        "state record line {line}: Instrument ID {instrument_id} gives its Symbol as its venue \
         key, and that Symbol may have been cut"
    )]
    UnresolvedVenueKey { line: usize, instrument_id: u32 },

    /// An appended line that restates a known `Instrument ID` under a
    /// different venue key.
    #[error(
        "state record line {line}: Instrument ID {instrument_id} is restated under a \
         different venue key"
    )]
    RestatedUnderAnotherVenueKey { line: usize, instrument_id: u32 },

    /// An entry holds an ID that minting would hand out again.
    ///
    /// `next_id` is the whole guarantee against re-issue, so a record where it
    /// does not exceed every ID already minted is a record that would produce
    /// a collision on the next admission.
    #[error("state record: Instrument ID {instrument_id} is not below next_id {next_id}")]
    IdNotBelowNext { instrument_id: u32, next_id: u32 },

    /// An appended line that neither mints the next ID nor restates a known
    /// one.
    ///
    /// Mints are appended in order, one ID at a time, so a line that skips
    /// ahead or names an ID that was never minted was not written by a mint.
    #[error(
        "state record line {line}: Instrument ID {instrument_id} is neither the next ID \
         ({next_id}) nor one already in the record"
    )]
    AppendedOutOfOrder {
        line: usize,
        instrument_id: u32,
        next_id: u32,
    },

    /// An appended line that restates a known `Instrument ID` under a
    /// different `Symbol`.
    #[error(
        "state record line {line}: Instrument ID {instrument_id} is restated under a \
         different Symbol"
    )]
    RestatedUnderAnotherSymbol { line: usize, instrument_id: u32 },

    /// An entry at or above the floor of a derived record whose `Instrument
    /// ID` is not [`derive_instrument_id`] of its `Symbol`.
    ///
    /// Recomputed rather than trusted, which a sequential record cannot do:
    /// there the only check is that a line names the next number.
    #[error(
        "state record line {line}: Instrument ID {instrument_id} is not the derivation of its \
         Symbol"
    )]
    NotDerived { line: usize, instrument_id: u32 },
    /// An appended line in a derived record that mints below the floor.
    ///
    /// The floor is what keeps a derived ID off one a sequential record
    /// minted and later forgot, so nothing is minted under it.
    #[error(
        "state record line {line}: Instrument ID {instrument_id} is minted below the floor \
         ({floor})"
    )]
    MintedBelowFloor {
        line: usize,
        instrument_id: u32,
        floor: u32,
    },
    /// `Instrument ID` 0 was persisted, in a record not written under
    /// [`IdAllocation::Stated`].
    ///
    /// Zero is not minted (see [`FIRST_INSTRUMENT_ID`]), so a record holding it
    /// was not written by this crate. Under `"stated"` it is the venue's own
    /// ID and is kept.
    #[error("state record: Instrument ID 0 is not one this crate mints")]
    ZeroId,

    /// A version-6 entry holds `Instrument ID` `0xFFFFFFFF`.
    ///
    /// The order-intent specification reserves that value as "no instrument",
    /// and admission refuses a stated one, so a record holding it was not
    /// written by this crate.
    #[error(
        "state record line {line}: Instrument ID 4294967295 is reserved as no instrument, and \
         no stated ID may be it"
    )]
    ReservedId { line: usize },
}

/// The first `Instrument ID` ever minted.
///
/// One, not zero. A zero-filled buffer, a short read, or a message a decoder
/// gave up on part way through all present as an `Instrument ID` of 0, so a
/// real instrument must never own it — the ID that means "nothing was set"
/// cannot also mean "the first thing the venue listed".
///
/// It stays 1 for every allocation that mints. [`IdAllocation::Stated`] mints
/// nothing: it keeps the IDs the venue already publishes, and a venue whose
/// first instrument is 0 has published 0 for as long as it has had a feed.
pub const FIRST_INSTRUMENT_ID: u32 = 1;

/// CRC-32/ISO-HDLC, one entry per byte value: IEEE 802.3, reflected,
/// polynomial `0xEDB88320`. Built at compile time from the polynomial rather
/// than pasted, so the polynomial is the whole statement of it.
const CRC32_TABLE: [u32; 256] = {
    let mut table = [0u32; 256];
    let mut index = 0usize;
    while index < 256 {
        #[allow(clippy::cast_possible_truncation)]
        let mut crc = index as u32;
        let mut bit = 0;
        while bit < 8 {
            crc = if crc & 1 == 1 {
                (crc >> 1) ^ 0xEDB8_8320
            } else {
                crc >> 1
            };
            bit += 1;
        }
        table[index] = crc;
        index += 1;
    }
    table
};

/// The `Instrument ID` [`IdAllocation::Derived`] gives a symbol: CRC-32/ISO-HDLC
/// (initial value and final XOR `0xFFFFFFFF`) over the wire `Symbol` with its
/// trailing NULs removed.
///
/// The wire field, not the venue's own ticker, because it is what the record
/// keys on: two tickers that are one symbol on the wire are one input here
/// too. Only the trailing padding is removed, not everything after the first
/// NUL: a ticker with an interior NUL is still admitted, and the record keys on
/// all 64 bytes, so stopping at the first NUL would give two distinct keys one
/// input and decline the second for ever.
///
/// Stated in full so the derivation can be audited. It does not let a consumer
/// recompute IDs: a seeded symbol keeps its sequential ID and the floor is not
/// on the wire. The result may be `0`, `u32::MAX`, below a record's floor, or
/// already held, and the registry declines all four rather than moving the
/// ID. `u32::MAX` is order-intent's "no instrument", so no new instrument on
/// any feed is given it. One a record already holds is recalled unchanged.
#[must_use]
pub fn derive_instrument_id(symbol: &[u8; SYMBOL_LEN]) -> u32 {
    crc32(unpadded(symbol))
}

/// The `Instrument ID` [`IdAllocation::DerivedKey`] gives a venue key:
/// CRC-32/ISO-HDLC over the key's bytes, through the same table as
/// [`derive_instrument_id`].
///
/// The key, not its `Symbol`: two keys that share a `Symbol` derive two IDs.
/// The result may be `0`, `u32::MAX`, below a record's floor, or already
/// held, and the registry declines all four rather than moving the ID, as it
/// does under [`IdAllocation::Derived`].
#[must_use]
pub fn derive_instrument_id_from_key(venue_key: &[u8]) -> u32 {
    crc32(venue_key)
}

fn crc32(bytes: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &byte in bytes {
        crc = (crc >> 8) ^ CRC32_TABLE[((crc ^ u32::from(byte)) & 0xFF) as usize];
    }
    !crc
}

/// The ID `allocation` derives for `entry`, where it derives one.
fn derivation(allocation: IdAllocation, entry: &Entry) -> Option<u32> {
    match allocation {
        IdAllocation::Sequential | IdAllocation::Stated => None,
        IdAllocation::Derived => Some(derive_instrument_id(&entry.symbol)),
        IdAllocation::DerivedKey => Some(derive_instrument_id_from_key(entry.key())),
    }
}

/// One appended line: this `Instrument ID` is this `Symbol`, and the
/// instrument is published as it is written.
///
/// Used both to mint an ID and to restate one the record holds with a
/// timestamp, which the reader tells apart by whether the ID is already known.
///
/// `source_id` is `Some` only in a version-5 record, or a version-6 record
/// with a shard map, where every line names the `Source ID` its entry was
/// minted under. `None` writes the line of versions 2 and 3, byte for byte.
#[must_use]
pub fn encode_line(
    source_id: Option<u16>,
    instrument_id: u32,
    symbol: &[u8; SYMBOL_LEN],
) -> Vec<u8> {
    let mut out = String::with_capacity(18 + SYMBOL_LEN * 2);
    push_entry(&mut out, instrument_id, source_id, symbol);
    out.push('\n');
    out.into_bytes()
}

/// One appended line of a keyed record: [`encode_line`] with the venue key
/// after the `Symbol`, `-` for `None`.
#[must_use]
pub fn encode_keyed_line(
    source_id: Option<u16>,
    instrument_id: u32,
    symbol: &[u8; SYMBOL_LEN],
    venue_key: Option<&[u8]>,
) -> Vec<u8> {
    let mut out = String::with_capacity(22 + SYMBOL_LEN * 2);
    push_entry(&mut out, instrument_id, source_id, symbol);
    push_venue_key(&mut out, venue_key);
    out.push('\n');
    out.into_bytes()
}

fn push_venue_key(out: &mut String, venue_key: Option<&[u8]>) {
    out.push(' ');
    match venue_key {
        None => out.push_str(SYMBOL_IS_KEY),
        Some(key) => {
            for byte in key {
                out.push_str(&format!("{byte:02x}"));
            }
        }
    }
}

fn push_entry(
    out: &mut String,
    instrument_id: u32,
    source_id: Option<u16>,
    symbol: &[u8; SYMBOL_LEN],
) {
    out.push_str(&instrument_id.to_string());
    out.push(' ');
    if let Some(source_id) = source_id {
        out.push_str(&source_id.to_string());
        out.push(' ');
    }
    for byte in symbol {
        // Hexadecimal rather than the symbol's own text. `Symbol` is a
        // fixed-width NUL-padded field, and the specification's own
        // `Fit::Unrepresentable` case says a venue can put bytes in it that are
        // not ASCII — including an interior NUL. A text format cannot
        // round-trip those, and a persisted identity that does not round-trip
        // is an `Instrument ID` that resolves to a different symbol after a
        // restart.
        out.push_str(&format!("{byte:02x}"));
    }
}

impl StateRecord {
    /// An empty record for a publisher that has never minted anything.
    #[must_use]
    pub const fn empty(source_id: u16) -> Self {
        Self {
            source_ids: RecordSourceIds::One(source_id),
            next_id: FIRST_INSTRUMENT_ID,
            entries: Vec::new(),
            allocation: IdAllocation::Sequential,
            keyed: None,
        }
    }

    /// The bytes of a base.
    ///
    /// Entries are written in `Instrument ID` order, so the same set of
    /// admissions produces the same bytes whatever order the venue offered them
    /// in. That is what makes a diff of two state directories mean something.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut entries = self.entries.clone();
        entries.sort_unstable_by_key(|entry| entry.instrument_id);

        let version = layout_version(
            self.allocation,
            self.keyed.is_some(),
            self.source_ids.is_per_shard(),
        );
        let (mut out, per_shard) = match &self.source_ids {
            RecordSourceIds::One(source_id) => {
                let mut out = format!(
                    "{FORMAT_TAG} {version} {source_id} {} {}",
                    self.next_id,
                    entries.len()
                );
                if self.allocation == IdAllocation::Stated {
                    // Always the allocation, the declaration and the field
                    // that says this process holds one `Source ID`. A
                    // stated record with no declaration is refused at open,
                    // and written here as `-`, which the loader refuses too.
                    out.push(' ');
                    out.push_str(STATED_TAG);
                    out.push(' ');
                    out.push_str(self.keyed.map_or(UNKEYED_TAG, VenueKeys::tag));
                    out.push(' ');
                    out.push_str(ONE_SOURCE_ID_TAG);
                } else if let Some(venue_keys) = self.keyed {
                    out.push(' ');
                    out.push_str(self.allocation.tag());
                    out.push(' ');
                    out.push_str(venue_keys.tag());
                } else if self.allocation == IdAllocation::Derived {
                    out.push(' ');
                    out.push_str(DERIVED_TAG);
                }
                (out, false)
            }
            RecordSourceIds::PerShard(map) => {
                let mut out = format!(
                    "{FORMAT_TAG} {version} {} {} {} {}",
                    self.next_id,
                    entries.len(),
                    self.allocation.tag(),
                    self.keyed.map_or(UNKEYED_TAG, VenueKeys::tag),
                );
                // Sorted by name, because the map is a `BTreeMap`: the same
                // shards give the same header whatever order they were added.
                for (index, (shard, source_id)) in map.iter().enumerate() {
                    out.push(if index == 0 { ' ' } else { ',' });
                    out.push_str(shard);
                    out.push('=');
                    out.push_str(&source_id.to_string());
                }
                (out, true)
            }
        };
        out.push('\n');
        for entry in &entries {
            push_entry(
                &mut out,
                entry.instrument_id,
                per_shard.then_some(entry.source_id),
                &entry.symbol,
            );
            if self.keyed.is_some() {
                // Canonical whatever the entry says: a key that is its whole
                // Symbol is `-`, and every other key is written out.
                let field = venue_key_field(entry.key(), &entry.symbol);
                push_venue_key(&mut out, field.as_deref());
            }
            if let Some(at) = entry.delisted_at {
                out.push(' ');
                out.push_str(&at.to_string());
            }
            out.push('\n');
        }
        out.into_bytes()
    }

    /// Read a persisted record with its appended lines folded in, or refuse it.
    ///
    /// # Errors
    ///
    /// Every [`RecordError`]. All of them are startup failures; see that type
    /// for why none of them may be swallowed.
    pub fn decode(bytes: &[u8]) -> Result<Self, RecordError> {
        Self::load(bytes).map(|loaded| loaded.record)
    }

    /// Read a persisted record, and what reading it found, or refuse it.
    ///
    /// **A final appended line with no newline is dropped**, and only that.
    /// It is an append that never completed: an instrument is admitted only
    /// after its line is flushed, so nothing published depends on it. A
    /// base line with no newline is not the same thing — a base is
    /// written whole and renamed into place, so a torn one is damage — and a
    /// line that is complete and wrong was written by something this build did
    /// not write. Both are refusals.
    ///
    /// # Errors
    ///
    /// Every [`RecordError`]. All of them are startup failures; see that type
    /// for why none of them may be swallowed.
    pub fn load(bytes: &[u8]) -> Result<Loaded, RecordError> {
        let text = std::str::from_utf8(bytes).map_err(|_| RecordError::NotOurFormat)?;
        let mut lines = text.split_inclusive('\n').enumerate();

        let (_, header) = lines.next().ok_or(RecordError::NotOurFormat)?;
        let mut fields = header.trim_end_matches('\n').split(' ');
        if fields.next() != Some(FORMAT_TAG) {
            return Err(RecordError::NotOurFormat);
        }
        let version: u32 = fields
            .next()
            .and_then(|field| field.parse().ok())
            .ok_or(RecordError::NotOurFormat)?;
        if version != FORMAT_VERSION
            && version != FORMAT_VERSION_V1
            && version != FORMAT_VERSION_DERIVED
            && version != FORMAT_VERSION_KEYED
            && version != FORMAT_VERSION_PER_SHARD
            && version != FORMAT_VERSION_STATED
        {
            return Err(RecordError::UnsupportedVersion { found: version });
        }
        if !header.ends_with('\n') {
            return Err(RecordError::Malformed {
                line: 1,
                what: "the header is not a complete line",
            });
        }
        let stated = version == FORMAT_VERSION_STATED;
        // A version-6 header says which form it is in its last field, read
        // first: `-` for one `Source ID`, else the shard map. The two forms
        // are told apart by that field and never by guessing from a line.
        let per_shard = version == FORMAT_VERSION_PER_SHARD
            || (stated
                && header.trim_end_matches('\n').rsplit(' ').next() != Some(ONE_SOURCE_ID_TAG));
        // Version 5 names its `Source ID`s at the end of the header, per shard.
        let header_source_id: Option<u16> = if per_shard {
            None
        } else {
            Some(fields.next().and_then(|field| field.parse().ok()).ok_or(
                RecordError::Malformed {
                    line: 1,
                    what: "the header has no readable Source ID",
                },
            )?)
        };
        let next_id: u32 =
            fields
                .next()
                .and_then(|field| field.parse().ok())
                .ok_or(RecordError::Malformed {
                    line: 1,
                    what: "the header has no readable next_id",
                })?;
        // Version 1 has no count: every line is the base.
        let base: Option<usize> = if version == FORMAT_VERSION_V1 {
            None
        } else {
            Some(fields.next().and_then(|field| field.parse().ok()).ok_or(
                RecordError::Malformed {
                    line: 1,
                    what: "the header has no readable entry count",
                },
            )?)
        };
        let mut keyed = None;
        let allocation =
            if stated {
                if fields.next() != Some(STATED_TAG) {
                    return Err(RecordError::Malformed {
                        line: 1,
                        what: "a version 6 header does not name the stated allocation",
                    });
                }
                keyed = Some(fields.next().and_then(VenueKeys::from_tag).ok_or(
                    RecordError::Malformed {
                        line: 1,
                        what: "a version 6 header does not name its venue keys",
                    },
                )?);
                if next_id != 0 {
                    return Err(RecordError::Malformed {
                        line: 1,
                        what: "a stated header's second number is not 0",
                    });
                }
                if !per_shard && fields.next() != Some(ONE_SOURCE_ID_TAG) {
                    return Err(RecordError::Malformed {
                        line: 1,
                        what: "the header carries more fields than this format has",
                    });
                }
                IdAllocation::Stated
            } else if version == FORMAT_VERSION_DERIVED {
                if fields.next() != Some(DERIVED_TAG) {
                    return Err(RecordError::Malformed {
                        line: 1,
                        what: "a version 3 header does not name its allocation",
                    });
                }
                IdAllocation::Derived
            } else if version == FORMAT_VERSION_KEYED {
                let allocation = fields.next().and_then(IdAllocation::from_tag).ok_or(
                    RecordError::Malformed {
                        line: 1,
                        what: "a version 4 header does not name its allocation",
                    },
                )?;
                keyed = Some(fields.next().and_then(VenueKeys::from_tag).ok_or(
                    RecordError::Malformed {
                        line: 1,
                        what: "a version 4 header does not name its venue keys",
                    },
                )?);
                allocation
            } else if per_shard {
                let allocation = fields.next().and_then(IdAllocation::from_tag).ok_or(
                    RecordError::Malformed {
                        line: 1,
                        what: "a version 5 header does not name its allocation",
                    },
                )?;
                keyed = match fields.next() {
                    Some(UNKEYED_TAG) => None,
                    Some(tag) => Some(VenueKeys::from_tag(tag).ok_or(RecordError::Malformed {
                        line: 1,
                        what: "a version 5 header names venue keys this build does not know",
                    })?),
                    None => {
                        return Err(RecordError::Malformed {
                            line: 1,
                            what: "a version 5 header does not name its venue keys",
                        })
                    }
                };
                allocation
            } else {
                IdAllocation::Sequential
            };
        // Only version 6 holds stated IDs. A version 4 or 5 header naming
        // them was not written by this build, and reading it would accept
        // `Instrument ID` 0 from a layout an older build also reads.
        if allocation == IdAllocation::Stated && !stated {
            return Err(RecordError::Malformed {
                line: 1,
                what: "only a version 6 header names the stated allocation",
            });
        }
        let source_ids = match header_source_id {
            Some(source_id) => RecordSourceIds::One(source_id),
            None => RecordSourceIds::PerShard(decode_shard_map(fields.next())?),
        };
        let derived = allocation.is_derived();
        if fields.next().is_some() {
            return Err(RecordError::Malformed {
                line: 1,
                what: "the header carries more fields than this format has",
            });
        }

        let mut entries: Vec<Entry> = Vec::new();
        // Hashed rather than scanned: the record can hold every ID the venue
        // has ever had listed, and a linear scan per entry would make startup
        // quadratic in the venue's whole history.
        let mut ids: HashMap<u32, usize> = HashMap::new();
        // Scoped to the entry's `Source ID`: two matching engines may each
        // hold an entry for one ticker. Under versions 1 to 4 every entry has
        // the header's, so the scope is the whole record, as it always was.
        let mut symbols: HashMap<(u16, [u8; SYMBOL_LEN]), u32> = HashMap::new();
        // Under versions 4 and 5 two entries may share a Symbol and never a key.
        let mut keys: HashMap<(u16, Box<[u8]>), u32> = HashMap::new();
        let mut running_next = next_id;
        let mut read = 0usize;
        let mut appended = 0usize;
        let mut torn = false;
        let mut complete = header.len();
        for (index, raw) in lines {
            let line_number = index + 1;
            let malformed = |what| RecordError::Malformed {
                line: line_number,
                what,
            };
            let in_base = base.is_none_or(|count| read < count);
            let Some(line) = raw.strip_suffix('\n') else {
                if in_base {
                    return Err(malformed("a base entry is not a complete line"));
                }
                if !starts_an_appended_line(raw, keyed.is_some(), per_shard) {
                    return Err(malformed(
                        "a final line with no newline is not the start of an appended line",
                    ));
                }
                torn = true;
                break;
            };
            read += 1;
            complete += raw.len();
            let mut fields = line.split(' ');
            let id = fields.next().unwrap_or_default();
            let source_id: u16 = match header_source_id {
                Some(source_id) => source_id,
                None => {
                    let source_id = fields
                        .next()
                        .and_then(|field| field.parse().ok())
                        .ok_or_else(|| {
                            malformed(
                                "an entry of a record with a shard map has no readable Source ID",
                            )
                        })?;
                    if !source_ids.holds(source_id) {
                        return Err(malformed(
                            "an entry names a Source ID the header maps no shard to",
                        ));
                    }
                    source_id
                }
            };
            let symbol = fields
                .next()
                .ok_or_else(|| malformed("an entry is not `Instrument ID` then `Symbol`"))?;
            let venue_key_text = if keyed.is_some() {
                Some(fields.next().ok_or_else(|| {
                    malformed("a version 4 entry is not `Instrument ID`, `Symbol` then venue key")
                })?)
            } else {
                None
            };
            let delisted_at: Option<u64> = match fields.next() {
                None => None,
                Some(_) if version == FORMAT_VERSION_V1 => {
                    return Err(malformed("a version 1 entry carries a timestamp"));
                }
                Some(_) if !in_base => {
                    return Err(malformed("an appended line carries a timestamp"));
                }
                Some(at) => Some(
                    at.parse()
                        .map_err(|_| malformed("an entry's timestamp is not a number"))?,
                ),
            };
            if fields.next().is_some() {
                return Err(malformed(
                    "an entry carries more fields than this format has",
                ));
            }
            let instrument_id: u32 = id
                .parse()
                .map_err(|_| malformed("an entry's Instrument ID is not a number"))?;
            // The header was read first, so the allocation is known here:
            // under `"stated"` 0 is the venue's own ID.
            if instrument_id == 0 && allocation != IdAllocation::Stated {
                return Err(RecordError::ZeroId);
            }
            if stated && instrument_id == u32::MAX {
                return Err(RecordError::ReservedId { line: line_number });
            }
            let symbol = decode_symbol(symbol)
                .ok_or_else(|| malformed("an entry's Symbol is not 64 hexadecimal bytes"))?;
            let venue_key = match venue_key_text {
                None => None,
                Some(SYMBOL_IS_KEY) => {
                    if !symbol_is_whole(&symbol) {
                        return Err(RecordError::UnresolvedVenueKey {
                            line: line_number,
                            instrument_id,
                        });
                    }
                    None
                }
                Some(text) => Some(
                    decode_venue_key(text).ok_or(RecordError::BadVenueKey { line: line_number })?,
                ),
            };
            let entry = Entry {
                instrument_id,
                source_id,
                symbol,
                venue_key,
                delisted_at,
            };

            if in_base {
                // Under derived allocation the header's number is the floor:
                // an entry below it was minted before the switch, and one at or
                // above it was derived, which is checked rather than trusted.
                if derived {
                    if instrument_id >= next_id
                        && Some(instrument_id) != derivation(allocation, &entry)
                    {
                        return Err(RecordError::NotDerived {
                            line: line_number,
                            instrument_id,
                        });
                    }
                } else if !stated && instrument_id >= next_id {
                    // Under `"stated"` nothing is minted, so there is no
                    // `next_id` for an entry to be below.
                    return Err(RecordError::IdNotBelowNext {
                        instrument_id,
                        next_id,
                    });
                }
                if ids.insert(instrument_id, entries.len()).is_some() {
                    return Err(RecordError::DuplicateId { instrument_id });
                }
                hold(keyed.is_some(), &mut symbols, &mut keys, &entry)?;
                entries.push(entry);
                continue;
            }

            appended += 1;
            if let Some(&at) = ids.get(&instrument_id) {
                // A restatement: the instrument was relisted after a base
                // recorded it as delisted.
                if entries[at].symbol != symbol {
                    return Err(RecordError::RestatedUnderAnotherSymbol {
                        line: line_number,
                        instrument_id,
                    });
                }
                if entries[at].key() != entry.key() {
                    return Err(RecordError::RestatedUnderAnotherVenueKey {
                        line: line_number,
                        instrument_id,
                    });
                }
                if entries[at].source_id != entry.source_id {
                    return Err(malformed(
                        "an appended line restates an Instrument ID under another Source ID",
                    ));
                }
                entries[at].delisted_at = None;
            } else if derived {
                // A derived mint: its own symbol's derivation, at or above the
                // floor. A held ID is the restatement branch above, which
                // refuses it under another symbol; a held symbol is refused
                // here. `next_id` is the floor and does not move.
                if Some(instrument_id) != derivation(allocation, &entry) {
                    return Err(RecordError::NotDerived {
                        line: line_number,
                        instrument_id,
                    });
                }
                if instrument_id < next_id {
                    return Err(RecordError::MintedBelowFloor {
                        line: line_number,
                        instrument_id,
                        floor: next_id,
                    });
                }
                hold(keyed.is_some(), &mut symbols, &mut keys, &entry)?;
                ids.insert(instrument_id, entries.len());
                entries.push(entry);
            } else if stated {
                // A stated admission: any ID no entry holds, in any order,
                // for a key no entry holds. `next_id` stays 0.
                hold(keyed.is_some(), &mut symbols, &mut keys, &entry)?;
                ids.insert(instrument_id, entries.len());
                entries.push(entry);
            } else if instrument_id == running_next {
                hold(keyed.is_some(), &mut symbols, &mut keys, &entry)?;
                ids.insert(instrument_id, entries.len());
                entries.push(entry);
                running_next = running_next
                    .checked_add(1)
                    .ok_or_else(|| malformed("an appended line mints past the ID space"))?;
            } else {
                return Err(RecordError::AppendedOutOfOrder {
                    line: line_number,
                    instrument_id,
                    next_id: running_next,
                });
            }
        }
        if let Some(count) = base {
            if read < count {
                return Err(RecordError::Malformed {
                    line: read + 2,
                    what: "the base is shorter than its header counts",
                });
            }
        }

        Ok(Loaded {
            record: Self {
                source_ids,
                next_id: running_next,
                entries,
                allocation,
                keyed,
            },
            version,
            base: read - appended,
            appended,
            torn,
            complete,
        })
    }
}

/// Record an entry's `Symbol` and, in a keyed record, its venue key, refusing
/// whichever of the two the record already holds under another ID with the
/// same `Source ID`.
fn hold(
    keyed: bool,
    symbols: &mut HashMap<(u16, [u8; SYMBOL_LEN]), u32>,
    keys: &mut HashMap<(u16, Box<[u8]>), u32>,
    entry: &Entry,
) -> Result<(), RecordError> {
    if keyed {
        if let Some(first) = keys.insert((entry.source_id, entry.key().into()), entry.instrument_id)
        {
            return Err(RecordError::DuplicateVenueKey {
                first,
                second: entry.instrument_id,
            });
        }
    } else if let Some(first) = symbols.insert((entry.source_id, entry.symbol), entry.instrument_id)
    {
        return Err(RecordError::DuplicateSymbol {
            first,
            second: entry.instrument_id,
        });
    }
    Ok(())
}

/// Whether `tail` is what [`encode_line`] or, in a keyed record,
/// [`encode_keyed_line`] writes, cut short before its newline: digits, then a
/// space and at most `SYMBOL_LEN * 2` lowercase hexadecimal digits, and in a
/// keyed record after all of them a space and a prefix of the venue key. In a
/// version-5 record the digits are the `Instrument ID`, a space and the
/// `Source ID`.
///
/// Only a prefix of a line this build appends can be an append that never
/// completed. Anything else with no newline was written by something else, and
/// cutting it off would hide the damage rather than refuse it.
fn starts_an_appended_line(tail: &str, keyed: bool, per_shard: bool) -> bool {
    let digits = |text: &str| text.bytes().all(|byte| byte.is_ascii_digit());
    if per_shard {
        let (id, rest) = tail.split_once(' ').unwrap_or((tail, ""));
        let id_fits = !id.is_empty() && id.len() <= u32::MAX.to_string().len() && digits(id);
        if !id_fits {
            return false;
        }
        let (source_id, rest) = rest.split_once(' ').unwrap_or((rest, ""));
        if source_id.len() > u16::MAX.to_string().len() || !digits(source_id) {
            return false;
        }
        // Cut inside the `Source ID`, or right after it: nothing of the
        // `Symbol` was written, and the prefix so far is a line's.
        if rest.is_empty() {
            return true;
        }
        // A `Symbol` after an empty `Source ID` is two spaces in a row, which
        // no line this build appends holds.
        if source_id.is_empty() {
            return false;
        }
        // The rest is a line of an older layout from the `Symbol` on, which
        // the check below reads with a stand-in `Instrument ID`.
        return starts_an_appended_line(&format!("0 {rest}"), keyed, false);
    }
    let mut fields = tail.splitn(3, ' ');
    let id = fields.next().unwrap_or_default();
    let symbol = fields.next().unwrap_or_default();
    let key = fields.next();
    let hex = |text: &str| text.bytes().all(|byte| nibble(byte).is_some());
    let id_fits = !id.is_empty() && id.len() <= u32::MAX.to_string().len() && digits(id);
    let symbol_fits = symbol.len() <= SYMBOL_LEN * 2 && hex(symbol);
    let key_fits = match key {
        None => true,
        Some(_) if !keyed || symbol.len() != SYMBOL_LEN * 2 => false,
        Some(key) => key == SYMBOL_IS_KEY || (key.len() <= MAX_VENUE_KEY_LEN * 2 && hex(key)),
    };
    id_fits && symbol_fits && key_fits
}

/// A version-5 header's shard map: `<shard>=<source_id>` pairs joined by `,`,
/// each name one [`is_shard_name`] admits and none twice.
fn decode_shard_map(field: Option<&str>) -> Result<BTreeMap<String, u16>, RecordError> {
    let malformed = |what| RecordError::Malformed { line: 1, what };
    let field = field.ok_or_else(|| malformed("a version 5 header does not map its shards"))?;
    let mut map = BTreeMap::new();
    for pair in field.split(',') {
        let (shard, source_id) = pair
            .split_once('=')
            .ok_or_else(|| malformed("a version 5 header's shard map is not `shard=Source ID`"))?;
        if !is_shard_name(shard) {
            return Err(malformed(
                "a version 5 header maps a shard name that is not lowercase letters, digits and hyphens",
            ));
        }
        let source_id: u16 = source_id
            .parse()
            .map_err(|_| malformed("a version 5 header maps a shard to no readable Source ID"))?;
        if map.insert(shard.to_owned(), source_id).is_some() {
            return Err(malformed("a version 5 header maps one shard twice"));
        }
    }
    Ok(map)
}

/// The bytes behind a venue key's hexadecimal digits, or `None` for anything
/// [`is_venue_key`] refuses or that is not lowercase hexadecimal.
fn decode_venue_key(text: &str) -> Option<Box<[u8]>> {
    let digits = text.as_bytes();
    if !digits.len().is_multiple_of(2) {
        return None;
    }
    let (pairs, _) = digits.as_chunks::<2>();
    let key = pairs
        .iter()
        .map(|pair| Some((nibble(pair[0])? << 4) | nibble(pair[1])?))
        .collect::<Option<Vec<u8>>>()?;
    is_venue_key(&key).then(|| key.into_boxed_slice())
}

/// The 64 bytes behind `SYMBOL_LEN * 2` hexadecimal digits, or `None`.
fn decode_symbol(text: &str) -> Option<[u8; SYMBOL_LEN]> {
    let digits = text.as_bytes();
    if digits.len() != SYMBOL_LEN * 2 {
        return None;
    }
    let mut symbol = [0u8; SYMBOL_LEN];
    // `as_chunks` rather than `chunks_exact`: the pair arrives as `[u8; 2]`, so
    // the two indexes below cannot panic and the length check above is the only
    // thing standing between the input and the output.
    let (pairs, rest) = digits.as_chunks::<2>();
    debug_assert!(rest.is_empty(), "the length was checked above");
    for (byte, pair) in symbol.iter_mut().zip(pairs) {
        let high = nibble(pair[0])?;
        let low = nibble(pair[1])?;
        *byte = (high << 4) | low;
    }
    Some(symbol)
}

/// One lowercase hexadecimal digit's value.
///
/// Lowercase only, because that is what [`encode_line`] writes and a
/// reader that accepted more than its writer emits would be accepting somebody
/// else's format by accident.
fn nibble(digit: u8) -> Option<u8> {
    match digit {
        b'0'..=b'9' => Some(digit - b'0'),
        b'a'..=b'f' => Some(digit - b'a' + 10),
        _ => None,
    }
}
