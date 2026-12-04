//! Why an offered instrument was not admitted.

use dz_publisher_lowering::LoweringError;

/// The reasons
/// [`ListingSink::list_on`](dz_adapter_core::ListingSink::list_on) answers
/// `None`.
///
/// The boundary documents a `None` as ordinary rather than as an error, and for
/// [`Capped`](Self::Capped) that is exactly right: a venue whose universe
/// exceeds what a feed publishes is the normal case. The others are not
/// ordinary, and keeping them apart from it is the point of this type — an
/// instrument declined because a number it stated cannot be represented is a
/// misconfiguration somebody has to see, and it would be invisible if it were
/// counted next to the ones the cap declined.
///
/// # Where these are counted
///
/// This crate constructs no metric. The normative set has no family for a
/// declined listing, and inventing one is not this crate's to do; what it owes
/// is that the reasons stay distinguishable, which is what
/// [`Registry::counts`](crate::Registry::counts) and
/// [`Registry::last_refusal`](crate::Registry::last_refusal) hand the runtime.
/// A refusal about the instrument's own numbers is a reference-data load that
/// did not fully load, and the runtime records it under the load-error family's
/// `schema` reason, since what failed is the venue's statement of the
/// instrument rather than the transport that carried it.
///
/// The two shard refusals are counted apart from those, because what they
/// describe is where an instrument was to be published rather than whether it
/// could be. Neither invents a family: the signal for a shard the venue cannot
/// reach is `dz_publisher_refdata_instruments_current` sitting at 0 for that
/// shard's `Channel ID`, which is pre-created at startup and needs no datagram
/// to be true.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Refusal {
    /// The published cap is reached, and admission is sticky, so nothing is
    /// evicted to make room. Ordinary.
    #[error("the published set is at its cap")]
    Capped,

    /// The venue stated a `quoted_per_contract` that is not a strictly positive
    /// value stateable at nine decimal places.
    ///
    /// Refused at admission rather than per message, which is the whole
    /// argument for the field existing above the venue boundary: an instrument
    /// whose contract size we cannot represent must not be published at all,
    /// because every price and quantity for it would be refused one at a time
    /// while the manifest went on claiming it.
    #[error("the stated contract size is not a positive value we can represent exactly")]
    ContractSize,

    /// A scalar the venue stated could not be converted exactly at the
    /// instrument's own exponent.
    ///
    /// The three [`LoweringError`] cases are carried through rather than folded
    /// together, because each is a different operator action: too precise means
    /// the exponent is wrong for this instrument, malformed means the upstream
    /// changed its format, and an inexact contract means the contract size does
    /// not divide what the venue quoted.
    #[error("{0}")]
    Field(#[source] LoweringError),

    /// The venue restated an exponent or a contract factor for an instrument
    /// that is already published.
    ///
    /// Those three numbers are the ones the lowering converts every price and
    /// quantity against, and they are also published in the definition. The
    /// admitted set holds no replacement in place, so accepting the
    /// restatement would leave the definition declaring one scale while every
    /// quote for the instrument went out at the other — self-consistent on
    /// each side, and invisible to any test that encodes and then decodes.
    /// Re-admitting instead would move the instrument to a new slot and strand
    /// the handle the adapter is carrying.
    ///
    /// So the published definition stands and the restatement is counted. An
    /// instrument whose exponent has genuinely changed is a delisting and a
    /// relisting, which is what it is to a subscriber holding its book.
    #[error("an exponent or contract factor was restated for a published instrument")]
    ScaleRestated,

    /// The venue stated a dated future without an expiry, or without a settle
    /// type.
    ///
    /// Top-of-book requires both for `Asset Class` `6`, and market-by-price
    /// and market-by-order take the value as top-of-book defines it. Published
    /// without them, the definition reads to a subscriber as a contract that
    /// never expires, or as one whose settlement means nothing. That is wrong
    /// in a way nothing downstream detects, so the instrument is not admitted.
    #[error("a dated future was stated without an expiry or a settle type")]
    DatedFutureTerms,

    /// The venue named a shard this publisher was not configured with.
    ///
    /// Refused rather than defaulted. Falling back to the default shard would
    /// put the instrument on a channel nobody chose, in a way that reads as a
    /// working publisher: definitions on the wire, a manifest that counts them,
    /// and a subscriber to the channel the operator meant seeing an instrument
    /// that never arrives. Nothing is minted and nothing is admitted, so the
    /// offer costs an `Instrument ID` only once the shard exists.
    ///
    /// The name is not carried here — this type is `Copy` and the shard is the
    /// venue's own string. It is reported by
    /// [`Registry::take_unknown_shards`](crate::Registry::take_unknown_shards),
    /// once per distinct value rather than once per poll, because an adapter
    /// may re-offer its whole set every second.
    #[error("the venue named a shard this publisher was not configured with")]
    UnknownShard,

    /// The offer states an asset class its shard does not carry.
    ///
    /// A perp-stats shard admits perpetuals only (`perp-stats/spec.md`,
    /// "Instrument scope"), and its `Instrument Count` must count only them.
    /// Checked before the recall, so nothing is minted for the offer, and a
    /// published perpetual re-offered as another class keeps its definition.
    /// Not a fault in the instrument: the shard's feed does not carry it. An
    /// adapter that offers only what `AdapterContext::feeds` says it serves
    /// never meets it.
    #[error("the offer's asset class is not one its shard's feed carries")]
    AssetClassNotCarried,

    /// The venue named a different shard for an instrument that is already
    /// published.
    ///
    /// The shard is fixed at admission, exactly as an exponent is. Honouring
    /// the restatement would be a *move* between channel instances, and no
    /// message in the family says that an instrument moved: a subscriber on the
    /// channel it left would see it stop updating, which is indistinguishable
    /// from a market that went quiet. So the instrument stays where it was
    /// published and the restatement is counted.
    ///
    /// An instrument that genuinely belongs on another shard is a delisting and
    /// a relisting, which is what it is to a subscriber holding its book.
    #[error("a different shard was named for a published instrument")]
    ShardRestated,

    /// A stated strike cannot be carried: a bound that is not a decimal or does
    /// not fit, or a fixed strike with neither bound.
    ///
    /// The strike the instrument publishes is unchanged. An instrument with
    /// no strike yet, whose first definition has not gone out, is given a
    /// pending one: the venue has said the contract pays on a strike, and the
    /// supplement requires one from the first definition. Published bare, it
    /// would read as a contract that pays on no strike, and the valid strike
    /// the venue states a poll later would be refused as
    /// [`StrikePresence`](Self::StrikePresence). A strike that stays pending is
    /// what `Registry::strikes_pending_on` shows.
    #[error("the stated strike cannot be represented")]
    StrikeUnrepresentable,

    /// A stated strike is an interval no value is inside: a lower bound above
    /// the upper one, or equal bounds with an exclusive end. The contract could
    /// never pay, so the statement is refused rather than published.
    #[error("the stated strike is an empty interval")]
    StrikeEmpty,

    /// A strike that was published as fixed was restated as pending.
    ///
    /// The supplement forbids it: after a fixed `StrikeInterval`, each later
    /// one for the instrument in the era is fixed. The published strike stands.
    /// A venue that has genuinely withdrawn a strike has ended the contract it
    /// defined, which is a delisting.
    #[error("a fixed strike was restated as pending")]
    StrikeUnfixed,

    /// A strike was stated for an instrument already published without one.
    ///
    /// Whether an instrument has a strike is read off the datagram that carries
    /// its definition, from the first one, and a subscriber that joined then
    /// has it as a contract that pays on no strike. So presence is fixed by
    /// what the first definition carried. The other direction cannot be stated
    /// at all: nothing withdraws a strike.
    #[error("a strike was stated for an instrument already published without one")]
    StrikePresence,

    /// Under `identity = "venue_key"`, the offer's venue key is empty, over
    /// 256 bytes, or holds a NUL.
    ///
    /// Refused rather than truncated, because a truncated key would merge two
    /// instruments again, which is what the key is for.
    #[error("the venue key is empty, over 256 bytes, or holds a NUL")]
    BadVenueKey,

    /// Under `venue_keys = "symbol"`, the offer states a venue key that
    /// differs from its `symbol`.
    ///
    /// The declaration says every key is the stated symbol, and the open read
    /// the record by it. An adapter that started stating its own keys without
    /// declaring it would otherwise be handed a new `Instrument ID` for every
    /// instrument it has, with the old ones held and never recalled.
    #[error("the offer states a venue key, and venue_keys does not declare stated keys")]
    VenueKeyNotDeclared,

    /// The `Instrument ID` space is exhausted.
    ///
    /// Unreachable in practice and refused rather than wrapped: the next ID
    /// after `u32::MAX` is one already published, and publishing a definition
    /// that re-points a live `Instrument ID` at a different instrument is worse
    /// than declining a listing.
    #[error("the Instrument ID space is exhausted")]
    IdSpaceExhausted,

    /// Under [`IdAllocation::Derived`](crate::IdAllocation::Derived), the ID
    /// this symbol derives is `0`, `u32::MAX`, below the record's floor, or
    /// held by another symbol. `u32::MAX` is reserved: order-intent states it
    /// as the `Instrument ID` of an account-wide message, and one published set
    /// serves every feed of a shard. Under
    /// [`IdAllocation::Stated`](crate::IdAllocation::Stated), the ID the adapter
    /// states is held by another key, published or delisted, on any shard:
    /// `Instrument ID`s are unique across the process.
    ///
    /// **Declined, never moved.** The instrument holding the ID keeps it, and
    /// nothing probes to a free neighbour: which neighbour is free depends on
    /// what this publisher admitted first, and that is exactly how two
    /// publishers of one channel would come to disagree. Declining is not
    /// order-free either: the holder is whichever symbol was admitted first,
    /// so two publishers that admit a colliding pair in opposite orders hold
    /// the ID under different symbols. No rule that keeps a published ID
    /// resolvable avoids that, so it is reported rather than prevented. Not
    /// ordinary — a
    /// collision is rare enough to be worth a line, and
    /// [`Registry::take_unavailable_ids`](crate::Registry::take_unavailable_ids)
    /// names the symbol that holds the ID.
    ///
    /// A stated collision is the venue's, not the hash's, so it is the one
    /// the runtime records under the load-error family's `schema` reason: what
    /// failed is the venue's statement of the instrument.
    #[error("the Instrument ID this instrument derives or states is held by another")]
    IdUnavailable,

    /// Under [`IdAllocation::Stated`](crate::IdAllocation::Stated), an offer
    /// stated no `Instrument ID`: it came through
    /// [`ListingSink::list_on`](dz_adapter_core::ListingSink::list_on) or
    /// [`list`](dz_adapter_core::ListingSink::list).
    ///
    /// Checked on every offer rather than trusted, as
    /// [`VenueKeyNotDeclared`](Self::VenueKeyNotDeclared) is. Nothing is minted
    /// under `"stated"`, so there is no ID to give it, and a runtime number
    /// would be one the venue's subscribers do not hold.
    #[error("the offer states no Instrument ID, and id_allocation = \"stated\" mints none")]
    IdNotStated,

    /// An offer stated an `Instrument ID` through
    /// [`ListingSink::list_stated`](dz_adapter_core::ListingSink::list_stated),
    /// and `id_allocation` does not declare `"stated"`.
    ///
    /// Refused rather than minted: an adapter that states IDs under a document
    /// that does not declare them would otherwise publish runtime-minted IDs
    /// its subscribers do not hold, with nothing said anywhere.
    #[error("the offer states an Instrument ID, and id_allocation does not declare \"stated\"")]
    StatedIdUndeclared,

    /// Under [`IdAllocation::Stated`](crate::IdAllocation::Stated), a key the
    /// record holds under one `Instrument ID` was stated under another.
    ///
    /// **Refused, never followed.** A published instrument keeps publishing
    /// under the ID it has, and the handle is returned: withdrawing it would
    /// tell every subscriber the instrument ended, a larger claim than the
    /// venue made. One not yet published in this process is declined, so no
    /// host ever publishes a key under a stated ID while its record holds the
    /// key under another.
    /// [`Registry::take_moved_ids`](crate::Registry::take_moved_ids) names the
    /// key and both IDs, since the instrument stays as it is until an operator
    /// acts.
    #[error("the offer states an Instrument ID other than the one the record holds for its key")]
    IdMoved,

    /// Under [`IdAllocation::Stated`](crate::IdAllocation::Stated), the stated
    /// `Instrument ID` is `0xFFFFFFFF`.
    ///
    /// The order-intent specification reserves that value as "no instrument",
    /// because a real venue may have an instrument with ID 0, so no instrument
    /// may hold it.
    #[error("the stated Instrument ID 4294967295 is reserved as no instrument")]
    StatedIdReserved,

    /// The persisted state could not be written, so no further ID is minted.
    ///
    /// An `Instrument ID` that was published and not persisted resolves to
    /// nothing after a restart, so a publisher that cannot persist stops
    /// minting. It does not stop publishing what it has already minted; see
    /// [`Registry::fault`](crate::Registry::fault) for who decides what happens
    /// next.
    #[error("the minted Instrument ID could not be persisted")]
    Unpersistable,

    /// The publisher is shutting down.
    ///
    /// An admission during shutdown mints and persists an ID that no definition
    /// cycle will ever publish, which is the one way this crate can create the
    /// unresolvable ID it exists to prevent.
    #[error("the publisher is shutting down")]
    ShuttingDown,
}

impl From<LoweringError> for Refusal {
    fn from(error: LoweringError) -> Self {
        Self::Field(error)
    }
}

impl Refusal {
    /// Whether this is the ordinary refusal the boundary documents.
    #[must_use]
    pub const fn is_ordinary(self) -> bool {
        matches!(self, Self::Capped)
    }
}
