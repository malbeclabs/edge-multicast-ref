//! The per-instrument delta sequence, stamped here and nowhere else.

/// Dense index of one wire `Instrument ID`'s series.
///
/// Assigned once, when [`InstrumentTable`](crate::InstrumentTable) admits that
/// ID, and reused when the same ID is admitted again. It is not the wire ID.
/// Those are sparse, and a `Vec` indexed by one would not be bounded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SeriesSlot(u32);

impl SeriesSlot {
    pub(crate) const fn from_index(index: u32) -> Self {
        Self(index)
    }

    /// The index into the series `Vec`.
    #[must_use]
    pub const fn index(self) -> u32 {
        self.0
    }
}

/// `Per-Instrument Seq` for every admitted instrument.
///
/// **The runtime's counter, not the adapter's**, and there is no field on any
/// event to pass one through. Two reasons, and the second is the one that
/// decides it.
///
/// The first is what the field is for: it narrows the blast radius of a channel
/// gap. A subscriber that saw a sequence gap knows a datagram is missing but
/// not which instruments were in it; on the next delta for each instrument it
/// compares this number to what it last applied, and continuity means that
/// instrument is clean. That only works if the series is **dense** — the
/// specification requires no skips — which is a property of the publisher's
/// emit path and not of anything a venue knows.
///
/// The second is the recorder. Re-running an adapter offline over an archive of
/// what its upstream sent, lowering the result, and diffing against the
/// messages decoded from the capture is a *join* rather than a heuristic
/// alignment only if both sides carry the same number for the same upstream
/// event. A counter the adapter kept would have to be reconstructed identically
/// offline; a counter the runtime keeps is reconstructed by re-running the
/// runtime's own lowering, which is what the re-lowering does anyway.
///
/// # The era, and the two things that do not end one
///
/// The series restarts at `1` on a `Reset Count` change and at no other time.
/// It is explicitly **not** reset at a snapshot boundary: a subscriber that
/// missed a snapshot and then saw a delta numbered `1` could not tell a fresh
/// post-snapshot delta from a late duplicate of an old one. Keeping it
/// monotonic within the era is what makes "at or below what I applied" mean
/// *duplicate* and "more than one above" mean *gap*, unambiguously.
///
/// # Which messages share a series
///
/// On market by price, `LevelUpdate` and `BookClear` share one series,
/// because both mutate the book and their relative order is significant. On
/// market by order, `OrderAdd`, `OrderCancel` and `OrderExecute` share one, for
/// the same reason. Nothing else takes a number: not `Trade`, `Liquidation`,
/// `BatchBoundary`, `InstrumentReset` or a snapshot.
///
/// The two feeds' series are two values of this type, one in each lowering,
/// and never one. The wire mints the field per channel instance and
/// instrument, so a number one feed took would be a gap on the other, read by
/// every subscriber as loss.
#[derive(Debug, Clone, Default)]
pub struct PerInstrumentSeq {
    /// The last value stamped for each instrument, indexed by the dense
    /// [`SeriesSlot`] its wire `Instrument ID` was given at admission. Zero
    /// means none yet, which is also what a snapshot declares for an
    /// instrument with no deltas in this era: the same sentinel, and not a
    /// coincidence.
    ///
    /// The slot is reused when that ID is admitted again, so an instrument
    /// that is delisted and later relisted under its recalled ID continues
    /// its sequence in the same era instead of restarting at `1`. The wire
    /// ID itself is not the index: it stays the reference-data owner's.
    last: Vec<u32>,
}

impl PerInstrumentSeq {
    /// A counter with every instrument at the start of an era.
    #[must_use]
    pub const fn new() -> Self {
        Self { last: Vec::new() }
    }

    /// The next number for this series slot.
    ///
    /// The first call after an era change returns `1`, and each subsequent call
    /// returns exactly one more. Called once per message that reaches the wire
    /// and never speculatively: a number consumed by a message that then failed
    /// to encode is a gap every subscriber reads as packet loss, so the caller
    /// takes it only once the message is known to be constructible.
    pub fn stamp(&mut self, slot: SeriesSlot) -> u32 {
        let cell = self.slot(slot);
        // Saturating rather than wrapping: an instrument that has taken 2^32
        // deltas in one era is past what this field can express, and wrapping
        // would restate a number a subscriber already applied — read as a
        // duplicate, and the delta silently discarded. Repeating the last
        // number instead is read as a duplicate too, but it stops climbing,
        // which is at least visible.
        *cell = cell.saturating_add(1);
        *cell
    }

    /// The next number for this series slot, or `None` once the series
    /// has stated `u32::MAX` in this era.
    ///
    /// For a feed that must refuse a delta rather than repeat a number. A
    /// repeated number is read by every subscriber as a duplicate, so each
    /// delta after the last number would be discarded and the subscriber's
    /// book would silently stop moving. `None` takes nothing and changes
    /// nothing, so every later call returns `None` too until
    /// [`end_era`](Self::end_era).
    pub fn try_stamp(&mut self, slot: SeriesSlot) -> Option<u32> {
        let cell = self.slot(slot);
        *cell = cell.checked_add(1)?;
        Some(*cell)
    }

    /// Set the last number stamped for this series slot, so the next
    /// is one more.
    ///
    /// For tests only. Production code must never call it, because it can
    /// rewind or jump a series, which is what this type exists to prevent.
    /// It is for a test that has to reach the end of a series, which no test
    /// can do by stamping 2^32 times. It is public and hidden, not
    /// `#[cfg(test)]`, because integration tests in other crates need it.
    /// Nothing in the publisher calls it: the series starts at an era and
    /// only [`stamp`](Self::stamp), [`try_stamp`](Self::try_stamp) and
    /// [`end_era`](Self::end_era) move it.
    #[doc(hidden)]
    pub fn set_last(&mut self, slot: SeriesSlot, last: u32) {
        *self.slot(slot) = last;
    }

    /// The last number stamped for this series slot, or `0` for none
    /// in this era.
    ///
    /// This is what a snapshot declares as its `Last Instrument Seq`, which is
    /// the value a subscriber initialises its own tracker to after applying the
    /// snapshot.
    #[must_use]
    pub fn last(&self, slot: SeriesSlot) -> u32 {
        self.last.get(slot.index() as usize).copied().unwrap_or(0)
    }

    /// End the era: every instrument's series restarts at `1`.
    ///
    /// For a `Reset Count` change and nothing else — in particular not for a
    /// snapshot, and not for a reconnect that did not change the reset count.
    pub fn end_era(&mut self) {
        self.last.clear();
    }

    /// The slot for this series index, grown to reach it.
    ///
    /// The index is a dense slot the instrument table assigned for one wire
    /// `Instrument ID`, so growing to the largest one seen is bounded by the
    /// admitted set rather than by anything an adapter chooses.
    fn slot(&mut self, slot: SeriesSlot) -> &mut u32 {
        let index = slot.index() as usize;
        if index >= self.last.len() {
            self.last.resize(index + 1, 0);
        }
        &mut self.last[index]
    }
}
