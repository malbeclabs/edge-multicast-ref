//! The snapshot rotation: which instrument is snapshotted next, and when.
//!
//! # Why a cycle and not an interval
//!
//! `[[feed]] snapshot_cycle` is *one full pass over the published set*, and the
//! per-instrument tick is derived from it and the instrument count. The
//! alternative — an interval each instrument is snapshotted at — has the whole
//! set falling due at the same moment, which is the burst the reference-data
//! specification forbids for definitions and which a snapshot, being a
//! multi-datagram group per instrument, would produce at a far worse scale. The
//! definition cycle in `dz-publisher-refdata` is paced for exactly this reason;
//! this is the same rule for the same hazard, and it is also the shape the one
//! shipped depth publisher runs.
//!
//! # One instrument per derived tick, as many as are due per runtime tick
//!
//! A snapshot is one book state a subscriber applies whole, so the unit of
//! progress is an instrument and never a level. Each call to
//! [`SnapshotRotation::due`] returns at most one, and a rotation owes one per
//! *derived* tick, `cycle / published`. That is the pacing: a channel's set
//! leaves spread across its cycle and never as one burst.
//!
//! The runtime's own tick is a different clock, and it is no longer a
//! ceiling. A shard of 15,800 instruments on a 10 s cycle derives a 0.63 ms
//! tick, so about sixteen of its instruments fall due in every 10 ms runtime
//! tick, and the tick body asks the rotation again until none is: the next
//! instrument is due a derived tick after **the last was due**, not after the
//! call that took it. Scheduled from the call, a derived tick below the
//! runtime's would quietly become the runtime's, one instrument per 10 ms,
//! and the channel would lap sixteen times slower than its key states. How
//! many a tick may take across every shard is the process's snapshot budget,
//! stated in bytes; see [`crate::budget`].
//!
//! **A backlog is bounded, so a stall slows a lap rather than bursting one.**
//! Read off the clock, a rotation that was not asked for a second would owe a
//! second's worth of its set at once. It owes at most what its schedule
//! accrues in [`CATCH_UP`], 100 ms: enough to absorb a late tick, a scheduler
//! delay or a tick whose budget ran out, and little enough that what a stall
//! leaves due is a tenth of a second of the channel's set and not the set.
//! Beyond that the lap is pushed out. The budget bounds what the catch-up
//! costs on the wire in any case.
//!
//! **O(1) is a claim about two calls, and both had to be made true for it.**
//! [`InstrumentTable::holds`] is a bounds check, and the published count
//! [`SnapshotRotation::due`] divides the cycle by is a cached number rather
//! than a walk of the slots. It was the walk, which made the pacing arithmetic
//! the most expensive thing in a tick that says here it is constant, and this
//! is the invariant a maintainer would size a large published set against.
//!
//! # One rotation per shard, over slots every shard shares
//!
//! A rotation belongs to one channel instance, so the cycle it divides is
//! divided by *its shard's* published count and the slots it accepts are its
//! shard's. Both are the caller's to supply, because the instrument table is
//! one table for the process — the lowering's — and putting the shard on it
//! would drag a crate that publishes nothing into knowing where publication
//! goes. What that costs is the one place the tick is not constant: a rotation
//! walks past the slots of shards that are not its own, so the search for the
//! next instrument is linear in the number of shards rather than in one.
//!
//! The definition cycle pays the same walk over the same shared table, and
//! `Registry::definition_tick` states its own version of this ceiling with the
//! arithmetic worked through. A shard count is sized against both of them or
//! against neither.
//!
//! # The ceiling is a sum over shards, and it is stated in bytes
//!
//! Stated at length because the per-shard form of it was wrong the moment there
//! was more than one rotation, and wrong in the direction that reads as fine.
//!
//! Each rotation divides *its own* cycle by *its own* published count, which is
//! what makes each channel's `[[feed]] snapshot_cycle` mean what it says. The
//! **serving** capacity is not per shard: every shard's rotation draws on the
//! one process's [`SnapshotBudget`](crate::budget::SnapshotBudget), so the
//! demand adds up across shards and the supply does not.
//!
//! The ceiling used to be one snapshot per runtime tick for the whole
//! process, because the tick body captured at most one. That was a hundred a
//! second whatever the books were, shared by every channel, and it is what
//! made six channels of 29,000 instruments on 10 s cycles lap in 72 s to 17
//! minutes. At about 430 bytes a group, that set's measured average:
//!
//! | | Wanted | One per tick gave | The budget gives |
//! |---|---|---|---|
//! | 1 shard, 1,000 instruments, 5 s cycle | 200 snapshots a second | 100: a 10 s lap | 5 s, at about 100 KB a second |
//! | 31 shards, 100 instruments each, 5 s cycle | 620 a second | 100: every channel laps in 31 s | 5 s, at about 300 KB a second |
//! | 6 shards, 29,000 instruments, 10 s cycles | 2,900 a second | 100: laps of 72 s to 17 min | 10 s, at about 1.3 MB a second, once the largest channel's `snapshot_rate` carries its 1,580 a second: 1,600 laps it in 10.0 s on 11 to 13 ms ticks |
//!
//! The last row's footnote is the per-channel term. A channel's snapshot
//! datagrams are still held to its own `[[feed]] snapshot_rate`, 800 a
//! second when absent, and a small book is one datagram, so a channel whose
//! cycle wants more than its rate laps late however much budget the process
//! has. That is [`SnapshotRotation::laps_late`], counted separately.
//!
//! The true condition is now over the sum of what the books cost:
//! `Σ (published_i x bytes per group_i / cycle_i) ≤ [egress] snapshot_budget`,
//! with each channel's own share also within its `[[feed]] snapshot_rate`.
//! Neither term is known at load — the divisor is the published counts and
//! the books' sizes — so it is **measured rather than computed**: a tick that
//! spends the budget with an instrument still due on some rotation is a tick
//! the cycles asked for more than the budget carries.
//!
//! It is **counted rather than refused**, and that is a decision rather than an
//! omission: there is nothing to check at load, and a refusal on the first
//! tick that could measure it would darken a publisher that is already
//! sending — over a shortfall that degrades into a slower lap and never into
//! a wrong answer, and whose remedy is a configuration edit an operator has to
//! be told about rather than one the process can make. So
//! [`Publisher::snapshot_schedule_overruns`](crate::publisher::Publisher::snapshot_schedule_overruns)
//! counts the ticks, and `dz_publisher_snapshot_schedule_overruns_total`
//! carries them. The laps the budget held back past their cycle for the
//! groups other channels had in flight ([`SnapshotRotation::laps_held`]) are
//! a different unit, so they are counted apart, on
//! `dz_publisher_snapshot_laps_held_total`. The exit report names both. What each channel's laps actually
//! took is `dz_publisher_snapshot_pass_seconds`, per channel; see
//! [`SnapshotRotation::take_pass`].
//!
//! # A deep book is paced, and a lap it slows is counted
//!
//! A single instrument whose book is enormous no longer goes out as one
//! group in one tick. Its capture is held in its channel's slot and sent at
//! `[[feed]] snapshot_rate` (see [`crate::pacing`]), and the rotation takes
//! no other instrument on that shard until the slot is free. So a deep book
//! stretches its lap, and how far cannot be checked at load either: the
//! divisor is the books' sizes as well as the published count.
//!
//! So each rotation counts the laps a busy slot held back:
//! [`Publisher::snapshot_laps_late`](crate::publisher::Publisher::snapshot_laps_late).
//! A lap is late when the rotation had an instrument due and could not take
//! it because its channel's slot still held a paced snapshot, or its pacer
//! still owed for one a reset finished whole or had spent the tick's worth,
//! and the lap then took longer than its cycle and [`CATCH_UP`], leaving out
//! the time the loop stalled. A wait the catch-up absorbs is not the rate's:
//! after a loop gap, the backlog can want more than the pacer holds, the slot
//! waits a tick or two, and the lap still closes on its cycle. Nor is a stall
//! longer than the catch-up: its excess is dropped from the schedule and
//! lengthens the lap at any rate, so the caller reports it
//! ([`SnapshotRotation::loop_gap`]) and it is subtracted before the lap is
//! judged. The debt is the
//! time the rate needs for what that snapshot sent, so it holds the lap back
//! as the snapshot would have.
//! The lap's wall length is not the measure of lateness. The loop finds an
//! instrument due on the first tick at or after its time, so a lap's length
//! moves by up to a tick either way on a healthy feed, and a stall the
//! catch-up cannot absorb lengthens it. That is the loop's granularity and
//! scheduler delay, which no `[[feed]] snapshot_rate` can fix, and counting
//! it would tell an operator to raise a rate that is not the cause. The
//! length is still worth having, as a number rather than a verdict: it is
//! what a subscriber that lost sync waits, and it is the metric.

use std::time::Duration;

use dz_adapter_core::InstrumentRef;
use dz_publisher_lowering::InstrumentTable;

/// The floor under a derived tick.
///
/// A cycle divided by a large published set rounds towards zero, and a tick of
/// zero is not a cycle at all — it is *every call*, which would put the whole
/// set on the wire as fast as the loop asks and turn the anti-burst pacing
/// into the burst it exists to prevent. One microsecond is far below any
/// derived tick a real set and cycle produce — 30,000 instruments on a 1 s
/// cycle are 33 us — so the clamp never slows a schedule that was
/// achievable; it only stops an unachievable one from collapsing.
///
/// It was a millisecond while the runtime served one snapshot per 10 ms tick,
/// when nothing below that could be served anyway. Now that a tick serves as
/// many as are due, a millisecond floor would itself cap a shard at a
/// thousand a second.
const MIN_TICK: Duration = Duration::from_micros(1);

/// The most a rotation owes at once, in its own schedule's time.
///
/// A late tick finds its instruments due immediately rather than a tick
/// later, which is what keeps a lap on its cycle, but a stall of seconds
/// would otherwise leave seconds of the channel's set due at once. Ten
/// runtime ticks absorbs a late tick, scheduler delay and a tick or two whose
/// budget ran out without losing pace, and bounds what is left due after a
/// stall to a tenth of a second's worth. See this module's note.
pub const CATCH_UP: Duration = Duration::from_millis(100);

/// Where the rotation is, and when the next instrument falls due.
#[derive(Debug)]
pub struct SnapshotRotation {
    cycle_ns: u64,
    /// The next slot to consider. An index into the instrument table's slots,
    /// not a count of instruments: a handle is its slot for the lifetime of the
    /// table, so this walks holes and skips them.
    cursor: u32,
    /// Where the walk in progress ends: the table's slot count when the
    /// cursor last stood at slot 0. A slot admitted since lies beyond it, so
    /// the instrument it holds joins the next walk rather than this one. See
    /// [`step`].
    walk_end: u32,
    /// Monotonic. `None` until the first pass is scheduled, which happens on the
    /// first call rather than at construction so that a publisher does not owe a
    /// snapshot for the instant it started.
    next_due_ns: Option<u64>,
    /// A lap is in progress: an instrument has been taken.
    lap_started: bool,
    /// Monotonic. When the caller first found an instrument due and the
    /// channel's slot busy, until the rotation is next asked with the slot
    /// free. See [`slot_busy`](Self::slot_busy).
    waiting_since_ns: Option<u64>,
    /// How long the lap in progress waited on a busy slot.
    lap_waited_ns: u64,
    /// How much of the lap in progress the loop spent stalled, as the caller
    /// [reports](Self::loop_gap) it.
    lap_gaps_ns: u64,
    /// The cursor has passed the last slot since the lap in progress began,
    /// so the next instrument taken begins the next lap.
    wrapped: bool,
    /// Laps a busy slot held back. See [`laps_late`](Self::laps_late).
    laps_late: u64,
    /// Monotonic. When the caller first found an instrument due in the lap
    /// in progress and the process's budget held it back, for the groups
    /// other channels have in flight, until the rotation is next asked. See
    /// [`commitment_held`](Self::commitment_held).
    held_since_ns: Option<u64>,
    /// How much of the hold in progress the loop spent stalled, as the
    /// caller [reports](Self::loop_gap) it. Left out of the hold, as it is
    /// left out of the lap.
    held_gaps_ns: u64,
    /// How long the lap in progress was held back that way.
    lap_held_ns: u64,
    /// Whether the lap in progress was held for a book no group has shown
    /// the size of yet. See [`first_capture_held`](Self::first_capture_held).
    lap_held_unproven: bool,
    /// Laps that hold delayed. See [`laps_held`](Self::laps_held).
    laps_held: u64,
    /// Monotonic. When the lap in progress took its first instrument.
    lap_began_ns: Option<u64>,
    /// The length of the last lap to close, until it is
    /// [taken](Self::take_pass).
    pass: Option<Duration>,
}

/// The interval between per-instrument snapshots, from the cycle and the count.
///
/// Separate from the type so it can be asserted directly: the arithmetic is the
/// whole of the pacing.
#[must_use]
pub fn tick(cycle: Duration, instruments: usize) -> Duration {
    let instruments = u32::try_from(instruments.max(1)).unwrap_or(u32::MAX);
    (cycle / instruments).max(MIN_TICK)
}

impl SnapshotRotation {
    /// A rotation that completes one pass over the published set every `cycle`.
    #[must_use]
    pub const fn new(cycle: Duration) -> Self {
        Self {
            cycle_ns: cycle.as_nanos() as u64,
            cursor: 0,
            walk_end: 0,
            next_due_ns: None,
            lap_started: false,
            waiting_since_ns: None,
            lap_waited_ns: 0,
            lap_gaps_ns: 0,
            wrapped: false,
            laps_late: 0,
            held_since_ns: None,
            held_gaps_ns: 0,
            lap_held_ns: 0,
            lap_held_unproven: false,
            laps_held: 0,
            lap_began_ns: None,
            pass: None,
        }
    }

    /// Laps a busy slot held back: the rotation had an instrument due, and
    /// its channel's slot still held a paced snapshot, or its pacer still
    /// owed for one or had spent the tick's worth, and the lap took longer
    /// than its cycle and [`CATCH_UP`], less the time the loop
    /// [stalled](Self::loop_gap) during it, by more than the
    /// [commitment holds](Self::laps_held) in it.
    ///
    /// A lap the holds account for is the budget's and not counted here,
    /// though the backlog a hold leaves can make the next capture wait on
    /// its slot: that wait is the hold's, not the rate's.
    ///
    /// Both, because neither alone is the rate's fault. A wait the catch-up
    /// absorbs is a backlog after a loop gap that wanted more than a tick's
    /// worth at once: the slot waits a tick or two and the lap still closes
    /// on its cycle. A long lap with no wait is the loop's delay.
    ///
    /// A lap runs from the instrument it took first to the first instrument
    /// of the next, and the wait before that one is the lap's it closes. On a
    /// depth feed a wait means `[[feed]] snapshot_rate` cannot carry the books
    /// in the cycle. How long a lap took on the wall is not counted: the
    /// loop's granularity and its scheduler's delay lengthen every lap a
    /// little, and no rate fixes either. See this module's note.
    #[must_use]
    pub const fn laps_late(&self) -> u64 {
        self.laps_late
    }

    /// Laps the process's budget held back for the groups other channels had
    /// in flight: the rotation had an instrument due that the budget could
    /// not take on beside them, and the lap took longer than its cycle and
    /// [`CATCH_UP`], less the time the loop [stalled](Self::loop_gap), as
    /// [`laps_late`](Self::laps_late) judges a lap, by at most the time it
    /// was held.
    ///
    /// A hold the lap absorbs is not counted: the next instrument is taken
    /// once a group in flight ends, and the catch-up brings the lap back on
    /// its cycle. Nor is a lap whose excess is longer than every hold in it:
    /// the holds alone did not make it late, so something else did, most
    /// often the channel's own rate, which [`laps_late`](Self::laps_late)
    /// counts. Only a hold that accounts for the delay is the budget's
    /// shortfall.
    #[must_use]
    pub const fn laps_held(&self) -> u64 {
        self.laps_held
    }

    /// The caller could not ask for an instrument at `now_ns`, because the
    /// process's budget could not take on this channel's rate beside the
    /// groups other channels have in flight.
    ///
    /// If an instrument is due in a lap that has begun, the lap is held from
    /// here, and the hold counts against it when the rotation is next asked.
    /// If none is due yet, the budget held nothing back. Before the first
    /// lap begins there is no lap to delay: the first lap is measured from
    /// the first instrument taken.
    pub fn commitment_held(&mut self, now_ns: u64) {
        if self.lap_started && self.is_due(now_ns) {
            self.held_since_ns.get_or_insert(now_ns);
        }
    }

    /// As [`commitment_held`](Self::commitment_held), for a book whose
    /// group has not been captured yet, so the caller held it as if the
    /// group stays in flight.
    ///
    /// The hold still explains the lap's delay, so the lap is not counted
    /// [late](Self::laps_late) for it. But it is not counted
    /// [held](Self::laps_held) either: it ends once the book's first group
    /// shows its size, so it is not a shortfall a larger budget is the
    /// remedy for, and counting it would make the first lap after every
    /// start an overrun.
    pub fn first_capture_held(&mut self, now_ns: u64) {
        if self.lap_started && self.is_due(now_ns) {
            self.held_since_ns.get_or_insert(now_ns);
            self.lap_held_unproven = true;
        }
    }

    /// The caller could not ask for an instrument at `now_ns`, because its
    /// channel's slot still holds a paced snapshot, or its pacer still owes
    /// for one that was finished whole.
    ///
    /// If an instrument is due, the rotation is waiting from here, and the
    /// wait counts against the lap when the rotation is next asked. If none is
    /// due yet, the slot held nothing back.
    pub fn slot_busy(&mut self, now_ns: u64) {
        if self.next_due_ns.is_some_and(|due| now_ns >= due) {
            self.waiting_since_ns.get_or_insert(now_ns);
        }
    }

    /// The instrument just taken begins a lap if the cursor has wrapped
    /// since the last began, and closes that one, which is late if it waited
    /// on a busy slot and took longer than its cycle and [`CATCH_UP`].
    fn took(&mut self, now_ns: u64) {
        if self.lap_started && self.wrapped {
            let pass = self
                .lap_began_ns
                .map(|began| Duration::from_nanos(now_ns.saturating_sub(began)));
            // A wait the catch-up absorbed is not the rate's: after a loop
            // gap a backlog can want more than one tick's worth, the slot
            // waits a tick or two, and the lap still closes on its cycle. Nor
            // is the time the loop itself stalled: past `CATCH_UP` it is
            // dropped from the schedule and lengthens the lap whatever the
            // rate, so it is left out before the lap is judged.
            let gaps = Duration::from_nanos(self.lap_gaps_ns);
            let excess = pass.map_or(Duration::ZERO, |pass| {
                pass.saturating_sub(gaps)
                    .saturating_sub(self.cycle() + CATCH_UP)
            });
            let held = Duration::from_nanos(self.lap_held_ns);
            // One verdict per lap. The budget's if the holds account for the
            // whole excess: the backlog a hold leaves can make the next
            // capture wait on its slot, and that wait is the hold's, not the
            // rate's. The rate's if the excess is longer than every hold in
            // the lap and the lap waited on its slot: a hold the catch-up
            // absorbed, before a delay of the channel's own rate, did not
            // make the lap late.
            if excess > Duration::ZERO {
                if held >= excess {
                    if !self.lap_held_unproven {
                        self.laps_held = self.laps_held.saturating_add(1);
                    }
                } else if self.lap_waited_ns > 0 {
                    self.laps_late = self.laps_late.saturating_add(1);
                }
            }
            if pass.is_some() {
                self.pass = pass;
            }
            self.lap_began_ns = Some(now_ns);
            self.lap_waited_ns = 0;
            self.lap_held_ns = 0;
            self.lap_held_unproven = false;
            self.lap_gaps_ns = 0;
            self.wrapped = false;
        }
        if !self.lap_started {
            self.lap_began_ns = Some(now_ns);
        }
        self.lap_started = true;
    }

    /// The loop stalled for `gap` beyond its own tick: the caller saw that
    /// much more time pass between two of its ticks than a tick takes.
    ///
    /// Counted against the lap in progress and left out of its length when
    /// the lap is judged [late](Self::laps_late): a stall lengthens a lap by
    /// what `CATCH_UP` could not absorb whatever the channel's rate, so it
    /// is the loop's and not the rate's. The [pass](Self::take_pass) is still
    /// the wall length, which is what a subscriber waited.
    pub fn loop_gap(&mut self, gap: Duration) {
        let gap = u64::try_from(gap.as_nanos()).unwrap_or(u64::MAX);
        self.lap_gaps_ns = self.lap_gaps_ns.saturating_add(gap);
        if self.held_since_ns.is_some() {
            self.held_gaps_ns = self.held_gaps_ns.saturating_add(gap);
        }
    }

    /// How long the last lap took, from the first instrument it took to the
    /// first of the next, if one has closed since the last call.
    ///
    /// Taken rather than read, so a caller setting a gauge from it sets it
    /// once per lap. It is a length and not a verdict: the loop's granularity
    /// moves it by a tick either way, and only a lap a busy slot held back is
    /// [late](Self::laps_late). Against `[[feed]] snapshot_cycle` it is how
    /// long a subscriber that lost sync on this channel waits for its book.
    pub fn take_pass(&mut self) -> Option<Duration> {
        self.pass.take()
    }

    /// Whether an instrument is due at `now_ns`, without taking it.
    ///
    /// For the caller that stopped asking because the process's budget ran
    /// out and has to know whether that held anything back. Before the first
    /// [`due`](Self::due) nothing is scheduled, so nothing is due.
    #[must_use]
    pub fn is_due(&self, now_ns: u64) -> bool {
        self.next_due_ns.is_some_and(|due| now_ns >= due)
    }

    /// The instrument [`due`](Self::due) would take next, without taking it.
    ///
    /// For the caller that has to know what the next capture is before it
    /// asks for one: whether that book's group stays in flight decides
    /// whether the process's budget can take it on. Walks the slots from the
    /// cursor as `due` does, with the same `on_shard`, and moves nothing.
    #[must_use]
    pub fn peek(
        &self,
        instruments: &InstrumentTable,
        on_shard: impl Fn(InstrumentRef) -> bool,
    ) -> Option<InstrumentRef> {
        let slots = u32::try_from(instruments.slots()).unwrap_or(u32::MAX);
        let (mut cursor, mut walk_end) = (self.cursor, self.walk_end);
        for _ in 0..walk_bound(slots) {
            let candidate;
            (candidate, cursor, walk_end) = step(cursor, walk_end, slots);
            if instruments.holds(candidate) && on_shard(candidate) {
                return Some(candidate);
            }
        }
        None
    }

    /// The cycle this rotation was configured with.
    #[must_use]
    pub const fn cycle(&self) -> Duration {
        Duration::from_nanos(self.cycle_ns)
    }

    /// The next instrument due a snapshot, or `None` if none is yet.
    ///
    /// Advances the cursor past the instrument it returns, so an instrument the
    /// caller cannot snapshot — a book that has not bootstrapped — is skipped
    /// and comes back on the next lap rather than holding the rotation on one
    /// slot. That is the difference between one dormant instrument and a feed
    /// whose snapshots stop.
    ///
    /// An empty table is `None` and schedules nothing: there is no pass to make.
    ///
    /// `published` is **this rotation's own shard's** published count, and
    /// `on_shard` is what says whether a slot holds one of its instruments. The
    /// slots are shared across every shard, so both are the caller's to supply
    /// and neither can be read off the table: divided by the process's count a
    /// shard is paced as slowly as there are shards, and walking every shard's
    /// slots spends most of a rotation's ticks on instruments another channel
    /// serves. Both errors leave `[[feed]] snapshot_cycle` reading as honoured
    /// and lap the channel's own set many times too slowly.
    pub fn due(
        &mut self,
        now_ns: u64,
        instruments: &InstrumentTable,
        published: usize,
        on_shard: impl Fn(InstrumentRef) -> bool,
    ) -> Option<InstrumentRef> {
        let slots = u32::try_from(instruments.slots()).unwrap_or(u32::MAX);
        if slots == 0 {
            return None;
        }
        let tick = tick(self.cycle(), published);

        match self.next_due_ns {
            // The first call schedules the first snapshot rather than taking
            // one: a publisher that has just admitted its instruments has not
            // yet published a delta for any of them, and a snapshot anchored
            // before the first one is a datagram spent to say nothing.
            None => {
                self.next_due_ns = Some(now_ns.saturating_add(tick.as_nanos() as u64));
                return None;
            }
            Some(due) if now_ns < due => return None,
            Some(_) => {}
        }
        // Read off the clock as a debt, not counted in ticks, and from when
        // this instrument **was due**, not from now: a tick the process was
        // too busy to serve leaves the next one due immediately rather than
        // pushing the whole lap out by a tick, and a derived tick shorter than
        // the runtime's makes several due in one runtime tick instead of
        // being rounded up to it. The backlog is bounded by `CATCH_UP`; see
        // this module's note.
        let due = self.next_due_ns.unwrap_or(now_ns);
        let floor = now_ns.saturating_sub(CATCH_UP.as_nanos() as u64);
        self.next_due_ns = Some(due.max(floor).saturating_add(tick.as_nanos() as u64));
        // The slot is free again. What it held back counts against the lap
        // in progress, which the instrument taken below may close.
        if let Some(since) = self.waiting_since_ns.take() {
            self.lap_waited_ns = self
                .lap_waited_ns
                .saturating_add(now_ns.saturating_sub(since));
        }
        // Less the time the loop stalled during the hold: the lap is judged
        // without it, so the hold is measured without it too.
        if let Some(since) = self.held_since_ns.take() {
            let gaps = std::mem::take(&mut self.held_gaps_ns);
            self.lap_held_ns = self
                .lap_held_ns
                .saturating_add(now_ns.saturating_sub(since).saturating_sub(gaps));
        }

        // At most the rest of this walk and one whole walk after it. A table
        // of nothing but holes cannot be walked into progress, and an
        // unbounded search for a held slot would be a tick that never returns.
        for _ in 0..walk_bound(slots) {
            let candidate;
            (candidate, self.cursor, self.walk_end) = step(self.cursor, self.walk_end, slots);
            let taken = instruments.holds(candidate) && on_shard(candidate);
            if taken {
                self.took(now_ns);
            }
            // After the lap check: passing the last slot ends the lap the
            // candidate belonged to, and the next instrument taken begins one.
            self.wrapped |= self.cursor == 0;
            if taken {
                return Some(candidate);
            }
        }
        None
    }
}

/// One step of a walk over `slots` slots: the slot at `cursor`, and the cursor
/// and walk end after it.
///
/// **A walk covers the slots the table held when it began.** Admission appends
/// a slot, so a walk bounded by the table's current length would take every
/// instrument a set change adds before it wraps, ahead of the instruments the
/// walk wraps to. Those last had a snapshot a lap ago, and the additions push
/// the next one out by as many ticks as there are: a channel of 94 that gains
/// 21 near the end of a walk snapshots the instruments after the wrap about
/// 3 s past a 15 s cycle. Bounded by where it began, the walk wraps on schedule
/// and the additions are the last slots of the next one: snapshotted within
/// the cycle after the one in progress, which is what the specification asks
/// of a set change (Session Lifecycle, item 6), while every instrument already
/// in the lap keeps its own cycle.
///
/// The end is taken afresh whenever the cursor stands at slot 0, so the walk
/// that begins there covers every slot admitted until then.
fn step(cursor: u32, walk_end: u32, slots: u32) -> (InstrumentRef, u32, u32) {
    let walk_end = if cursor == 0 {
        slots
    } else {
        walk_end.min(slots)
    };
    let next = cursor + 1;
    let next = if next >= walk_end { 0 } else { next };
    (InstrumentRef::from_admission(cursor), next, walk_end)
}

/// The most slots a search for the next instrument steps over: what is left of
/// the walk in progress and one whole walk after it, which visits every slot
/// the table holds.
const fn walk_bound(slots: u32) -> u64 {
    2 * slots as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use dz_publisher_lowering::{Instrument, InstrumentTable, SourceId};

    /// A table of `n` admitted instruments. Nothing here reads their fields;
    /// what a rotation walks is slots.
    fn table(n: usize) -> InstrumentTable {
        let mut table = InstrumentTable::new();
        for index in 0..n {
            table.admit(instrument(index as u32));
        }
        table
    }

    /// One shard's rotation over a table that is all its own, which is what
    /// every test here but the two shard tests is about: the published count is
    /// the table's and every slot is a member.
    fn due(
        rotation: &mut SnapshotRotation,
        at_ns: u64,
        table: &InstrumentTable,
    ) -> Option<InstrumentRef> {
        rotation.due(at_ns, table, table.len(), |_| true)
    }

    fn instrument(instrument_id: u32) -> Instrument {
        Instrument {
            instrument_id,
            source_id: SourceId::new(7).expect("7 is an assigned production id"),
            price_exponent: -2,
            qty_exponent: -2,
            quoted_per_contract: None,
        }
    }

    #[test]
    fn the_tick_is_the_cycle_divided_by_the_published_set() {
        // The whole of the pacing, asserted as arithmetic: one pass over `n`
        // instruments takes `cycle`, so a tick is `cycle / n`.
        assert_eq!(tick(Duration::from_secs(5), 5), Duration::from_secs(1));
        assert_eq!(tick(Duration::from_secs(5), 50), Duration::from_millis(100));
    }

    #[test]
    fn a_shards_rotation_is_paced_by_its_own_published_count() {
        // Five instruments in one table: four on one shard and one on the
        // other. Divided by the process's five, the shard holding one would
        // wait five ticks to snapshot it and its `[[feed]] snapshot_cycle`
        // would still read as honoured - which is the whole of the bug.
        let table = table(5);
        let shard_a = |instrument: InstrumentRef| instrument.index() < 4;
        let shard_b = |instrument: InstrumentRef| instrument.index() >= 4;
        let mut a = SnapshotRotation::new(Duration::from_secs(4));
        let mut b = SnapshotRotation::new(Duration::from_secs(4));
        assert_eq!(a.due(0, &table, 4, shard_a), None);
        assert_eq!(b.due(0, &table, 1, shard_b), None);

        // Four seconds over four instruments is one a second.
        assert!(
            a.due(1_000_000_000, &table, 4, shard_a).is_some(),
            "the larger shard laps its four instruments in its own cycle"
        );
        // Four seconds over one instrument is one every four seconds, and a
        // divisor of five would have made it one every 800ms.
        assert_eq!(
            b.due(1_000_000_000, &table, 1, shard_b),
            None,
            "the smaller shard is paced by the one instrument it publishes, not by the five the \
             process does"
        );
        assert!(b.due(4_000_000_000, &table, 1, shard_b).is_some());
    }

    /// The runtime's own tick, which the loop in these tests calls at.
    const PROCESS_TICK: Duration = crate::run::TICK;

    #[test]
    fn a_derived_tick_below_the_runtimes_makes_several_due_in_one_runtime_tick() {
        // 15,800 instruments on a 10 s cycle derive a 633 us tick, so a
        // 10 ms runtime tick owes fifteen or sixteen of them. Scheduled from
        // the call rather than from when each was due, every runtime tick
        // would take one and the lap would be 158 s.
        //
        // The revert: schedule the next from `now`. One per runtime tick.
        let table = table(15_800);
        let mut rotation = SnapshotRotation::new(Duration::from_secs(10));
        let tick_ns = PROCESS_TICK.as_nanos() as u64;
        assert_eq!(due(&mut rotation, 0, &table), None);
        let mut per_tick = Vec::new();
        for n in 1..=1_000u64 {
            let mut taken = 0;
            while due(&mut rotation, n * tick_ns, &table).is_some() {
                taken += 1;
            }
            per_tick.push(taken);
        }
        assert!(
            per_tick.iter().all(|taken| (15..=16).contains(taken)),
            "{per_tick:?}"
        );
        // A full lap in the cycle, give or take the loop's granularity.
        let total: u64 = per_tick.iter().sum();
        assert!((15_790..=15_800).contains(&total), "{total}");
    }

    #[test]
    fn a_stall_leaves_at_most_the_catch_up_due() {
        // A 2 s stall on the same shard would leave 3,160 instruments due,
        // a fifth of the set at once. The rotation owes at most what its
        // schedule accrues in `CATCH_UP`: 158, and one for the call.
        //
        // The revert: no floor under the backlog. 3,160 are taken.
        let table = table(15_800);
        let mut rotation = SnapshotRotation::new(Duration::from_secs(10));
        assert_eq!(due(&mut rotation, 0, &table), None);
        let mut taken = 0;
        while due(&mut rotation, 2_000_000_000, &table).is_some() {
            taken += 1;
        }
        assert!((158..=159).contains(&taken), "{taken}");
    }

    #[test]
    fn a_lap_is_measured_from_its_first_instrument_to_the_next_laps_first() {
        // Three instruments on a 3 s cycle, asked every 10 ms: each lap is
        // three seconds, and is handed over once.
        let table = table(3);
        let mut rotation = SnapshotRotation::new(Duration::from_secs(3));
        let tick_ns = PROCESS_TICK.as_nanos() as u64;
        let mut passes = Vec::new();
        for n in 0..1_000u64 {
            let _ = due(&mut rotation, n * tick_ns, &table);
            passes.extend(rotation.take_pass());
        }
        assert_eq!(passes, [Duration::from_secs(3); 2], "{passes:?}");
        assert_eq!(rotation.take_pass(), None, "a pass is taken once");
    }

    #[test]
    fn a_rotation_takes_only_its_own_shards_instruments() {
        // The slots are one table for the process, so a rotation that took
        // whatever it found would snapshot another channel's instruments on
        // this channel's port and lap its own set half as often.
        let table = table(4);
        let odd_slots = |instrument: InstrumentRef| instrument.index() % 2 == 1;
        let mut rotation = SnapshotRotation::new(Duration::from_secs(2));
        assert_eq!(rotation.due(0, &table, 2, odd_slots), None);

        let mut taken = Vec::new();
        for second in 1..=4u64 {
            taken.push(
                rotation
                    .due(second * 1_000_000_000, &table, 2, odd_slots)
                    .map(InstrumentRef::index),
            );
        }
        assert_eq!(
            taken,
            [Some(1), Some(3), Some(1), Some(3)],
            "the rotation walks past the other shard's slots and laps its own two"
        );
    }

    #[test]
    fn an_empty_set_does_not_divide_by_zero() {
        assert_eq!(tick(Duration::from_secs(5), 0), Duration::from_secs(5));
    }

    #[test]
    fn a_set_too_large_for_the_cycle_is_clamped_rather_than_collapsed() {
        // `5ms / 10_000_000` rounds to zero, and a tick of zero is not a
        // slower cycle - it is every call, which is the burst the pacing
        // exists to prevent.
        assert_eq!(tick(Duration::from_millis(5), 10_000_000), MIN_TICK);
        // A real set's derived tick is well above the floor.
        assert!(tick(Duration::from_secs(1), 30_000) > MIN_TICK);
    }

    #[test]
    fn the_first_call_schedules_rather_than_snapshots() {
        // A publisher that has just admitted its instruments has published no
        // delta for any of them, and a snapshot anchored before the first one
        // is a datagram spent to say nothing.
        let mut rotation = SnapshotRotation::new(Duration::from_secs(1));
        assert_eq!(due(&mut rotation, 0, &table(1)), None);
    }

    #[test]
    fn one_instrument_per_tick_and_the_pass_wraps() {
        let mut rotation = SnapshotRotation::new(Duration::from_secs(3));
        let table = table(3);
        // One pass over three instruments in three seconds is one per second.
        assert_eq!(due(&mut rotation, 0, &table), None);
        let mut taken = Vec::new();
        for second in 1..=6u64 {
            let at = second * 1_000_000_000;
            // Exactly one instrument per due tick, never a batch: a snapshot is
            // several datagrams, so the unit of progress is an instrument.
            taken.push(due(&mut rotation, at, &table).map(InstrumentRef::index));
        }
        assert_eq!(
            taken,
            [Some(0), Some(1), Some(2), Some(0), Some(1), Some(2)],
            "the rotation covers the set in order and laps"
        );
    }

    #[test]
    fn an_instrument_admitted_mid_walk_joins_the_next_and_delays_none_already_in_it() {
        // Four instruments on a 4 s cycle, one a second. Two are taken, then a
        // set change admits two more. Walked to the table's new end, the walk
        // would take 2, 3, 4 and 5 before it wrapped, and instrument 0, taken
        // at the first second, would wait for four others where its cycle
        // allows three.
        let mut table = table(4);
        let mut rotation = SnapshotRotation::new(Duration::from_secs(4));
        assert_eq!(due(&mut rotation, 0, &table), None);
        let mut taken = Vec::new();
        let mut at = 0;
        for _ in 0..2 {
            at += 1_000_000_000;
            taken.push(due(&mut rotation, at, &table).map(InstrumentRef::index));
        }
        table.admit(instrument(4));
        table.admit(instrument(5));
        // Six now share the cycle, so the tick is two thirds of a second and
        // every call a second apart finds one due.
        for _ in 0..8 {
            at += 1_000_000_000;
            taken.push(due(&mut rotation, at, &table).map(InstrumentRef::index));
        }
        assert_eq!(
            taken,
            [0, 1, 2, 3, 0, 1, 2, 3, 4, 5].map(Some),
            "the walk in progress ends where it began, and the additions close the next"
        );
    }

    #[test]
    fn peek_names_what_due_takes_across_a_walk_and_an_admission() {
        let mut table = table(3);
        let mut rotation = SnapshotRotation::new(Duration::from_secs(3));
        assert_eq!(due(&mut rotation, 0, &table), None);
        assert_eq!(
            due(&mut rotation, 1_000_000_000, &table).map(InstrumentRef::index),
            Some(0)
        );
        table.admit(instrument(3));
        let mut at = 1_000_000_000;
        for _ in 0..6 {
            at += 1_000_000_000;
            let peeked = rotation.peek(&table, |_| true);
            assert_eq!(due(&mut rotation, at, &table), peeked);
        }
    }

    #[test]
    fn nothing_is_due_before_the_tick_elapses() {
        let mut rotation = SnapshotRotation::new(Duration::from_secs(2));
        let table = table(2);
        assert_eq!(due(&mut rotation, 0, &table), None);
        // The tick is one second; half of one is not due.
        assert_eq!(due(&mut rotation, 500_000_000, &table), None);
        assert!(due(&mut rotation, 1_000_000_000, &table).is_some());
    }

    #[test]
    fn a_withdrawn_instrument_is_skipped_and_its_handle_is_not_reused() {
        // A hole in the table is not the end of the pass: handles are slots for
        // the lifetime of the table, so a delisted instrument leaves one behind
        // and the rotation has to walk past it.
        let mut table = table(3);
        table.withdraw(InstrumentRef::from_admission(1));
        let mut rotation = SnapshotRotation::new(Duration::from_secs(2));
        assert_eq!(due(&mut rotation, 0, &table), None);
        let first = due(&mut rotation, 1_000_000_000, &table).map(InstrumentRef::index);
        let second = due(&mut rotation, 2_000_000_000, &table).map(InstrumentRef::index);
        assert_eq!((first, second), (Some(0), Some(2)));
    }

    #[test]
    fn a_table_of_nothing_but_holes_returns_and_does_not_spin() {
        // The bound on the search. An unbounded walk for a held slot would be a
        // tick that never returns, which is a publisher that stops publishing
        // rather than a rotation that finds nothing.
        let mut table = table(2);
        table.withdraw(InstrumentRef::from_admission(0));
        table.withdraw(InstrumentRef::from_admission(1));
        let mut rotation = SnapshotRotation::new(Duration::from_secs(1));
        assert_eq!(due(&mut rotation, 0, &table), None);
        assert_eq!(due(&mut rotation, 10_000_000_000, &table), None);
    }

    #[test]
    fn an_empty_table_schedules_nothing_at_all() {
        // Distinct from the case above: there are no slots, so there is no pass
        // to make and nothing to schedule for later either.
        let mut rotation = SnapshotRotation::new(Duration::from_secs(1));
        assert_eq!(due(&mut rotation, 0, &InstrumentTable::new()), None);
        assert_eq!(
            due(&mut rotation, 10_000_000_000, &InstrumentTable::new()),
            None
        );
    }

    /// When each instrument was taken, calling `due` on every runtime tick
    /// for `ticks` ticks from 0, as the loop does, except while a snapshot
    /// taken less than `busy` ago would still be in flight.
    fn taken_at(
        rotation: &mut SnapshotRotation,
        table: &InstrumentTable,
        ticks: u64,
        busy: u64,
    ) -> Vec<u64> {
        let tick = PROCESS_TICK.as_nanos() as u64;
        let mut taken: Vec<u64> = Vec::new();
        for n in 0..ticks {
            let at = n * tick;
            let in_flight = taken.last().is_some_and(|last| at < last + busy);
            if in_flight {
                rotation.slot_busy(at);
            } else if due(rotation, at, table).is_some() {
                taken.push(at);
            }
        }
        taken
    }

    #[test]
    fn a_lap_on_its_own_schedule_is_not_late() {
        // Five seconds over three instruments is 1.667 s each, which the
        // loop finds due on the next 10 ms tick: a lap within a tick of 5 s
        // either way. That is the loop's granularity, not a shortfall, and
        // no slot was busy, so no lap is late.
        //
        // The revert: count a lap whose wall length passes the cycle. A lap
        // that starts on a rounded-down tick is late.
        let table = table(3);
        let mut rotation = SnapshotRotation::new(Duration::from_secs(5));
        let taken = taken_at(&mut rotation, &table, 1_600, 0);
        assert!(taken.len() >= 9, "{taken:?}");
        let tick_ns = PROCESS_TICK.as_nanos() as u64;
        for lap in taken.windows(4) {
            let length = lap[3] - lap[0];
            assert!(length.abs_diff(5_000_000_000) <= tick_ns, "{taken:?}");
        }
        assert_eq!(rotation.laps_late(), 0);
    }

    #[test]
    fn a_lap_that_waits_on_its_slot_is_late() {
        // The same rotation, with each capture's slot busy for two seconds,
        // longer than the 1.667 s tick: every lap is held past its
        // schedule, and each is counted once.
        //
        // The revert: never count. Nothing is late.
        let table = table(3);
        let mut rotation = SnapshotRotation::new(Duration::from_secs(5));
        let taken = taken_at(&mut rotation, &table, 1_600, 2_000_000_000);
        assert_eq!(taken.len(), 8, "{taken:?}");
        // Laps begin at the first, fourth and seventh capture.
        assert_eq!(rotation.laps_late(), 2);
    }

    /// Drive a rotation on 10 ms ticks: on a tick `held` says, the budget's
    /// commitment holds it back; otherwise, while the last capture is still
    /// in flight for `busy` ns, its slot is busy; otherwise it is asked.
    fn taken_holding(
        rotation: &mut SnapshotRotation,
        table: &InstrumentTable,
        ticks: u64,
        busy: u64,
        held: impl Fn(u64) -> bool,
    ) -> Vec<u64> {
        let tick = PROCESS_TICK.as_nanos() as u64;
        let mut taken: Vec<u64> = Vec::new();
        for n in 0..ticks {
            let at = n * tick;
            // The order `due_snapshot` asks in: a busy slot first, and the
            // budget only for a free one.
            let in_flight = taken.last().is_some_and(|last| at < last + busy);
            if in_flight {
                rotation.slot_busy(at);
            } else if held(at) {
                rotation.commitment_held(at);
            } else if due(rotation, at, table).is_some() {
                taken.push(at);
            }
        }
        taken
    }

    #[test]
    fn a_hold_before_the_first_lap_is_not_counted_against_it() {
        // Three instruments on 5 s, held by the commitment for three seconds
        // before the first is taken, then each capture busy for 1.8 s: the
        // laps are a few hundred milliseconds late, less than the hold, and
        // that is the channel's own rate.
        //
        // The revert: mark the hold before any lap has begun. The first lap
        // carries it and is counted against the budget as well.
        let table = table(3);
        let mut rotation = SnapshotRotation::new(Duration::from_secs(5));
        let start = 1_670_000_000;
        let taken = taken_holding(&mut rotation, &table, 2_000, 1_800_000_000, |at| {
            (start..start + 3_000_000_000).contains(&at)
        });
        assert!(taken.len() >= 6, "{taken:?}");
        assert!(rotation.laps_late() > 0);
        assert_eq!(rotation.laps_held(), 0);
    }

    #[test]
    fn a_hold_the_lap_absorbed_is_not_blamed_for_a_late_rate() {
        // Three instruments on 5 s, every capture busy for two seconds, which
        // makes the lap about a second late on its own. The second instrument
        // of the first lap is due at 3.33 s, behind the first capture's slot
        // until 3.67 s; once the slot is free the budget holds it 50 ms. The
        // hold is the budget's to answer only on a free slot, as in
        // `due_snapshot`, so it starts there.
        //
        // The revert: blame every late lap with a hold in it. The lap is
        // counted against the budget for a delay that was the rate's.
        let table = table(3);
        let mut rotation = SnapshotRotation::new(Duration::from_secs(5));
        let start = 3_670_000_000;
        let taken = taken_holding(&mut rotation, &table, 1_600, 2_000_000_000, |at| {
            (start..start + 50_000_000).contains(&at)
        });
        assert_eq!(
            taken.get(..2),
            Some(&[1_670_000_000, start + 50_000_000][..]),
            "{taken:?}"
        );
        assert!(taken.len() >= 6, "{taken:?}");
        assert!(rotation.laps_late() > 0);
        assert_eq!(rotation.laps_held(), 0);
    }

    #[test]
    fn a_wait_a_hold_leaves_behind_is_not_blamed_on_the_rate() {
        // Three instruments on 5 s, each capture busy for 1.6 s, less than
        // the 1.667 s tick: on its own the rate keeps every lap on its cycle.
        // The second instrument of the first lap is held for two seconds;
        // the third is then due at once, waits on the slot the second still
        // holds, and the lap closes about two seconds late. The hold is the
        // whole of that.
        //
        // The revert: count a lap late whenever it waited and slipped. The
        // lap is counted against the rate as well as the budget.
        let table = table(3);
        let mut rotation = SnapshotRotation::new(Duration::from_secs(5));
        let start = 3_340_000_000;
        let taken = taken_holding(&mut rotation, &table, 1_600, 1_600_000_000, |at| {
            (start..start + 2_000_000_000).contains(&at)
        });
        assert!(taken.len() >= 6, "{taken:?}");
        assert_eq!(rotation.laps_held(), 1);
        assert_eq!(rotation.laps_late(), 0);

        // Without the hold, the same rate is never late.
        let mut rotation = SnapshotRotation::new(Duration::from_secs(5));
        let _ = taken_holding(&mut rotation, &table, 1_600, 1_600_000_000, |_| false);
        assert_eq!((rotation.laps_held(), rotation.laps_late()), (0, 0));
    }

    #[test]
    fn a_hold_for_a_book_not_captured_yet_is_neither_held_nor_late() {
        // As above, but the held instrument has no group captured yet, so the
        // caller held it as if its group stays. The hold still explains the
        // lap's two seconds, so the rate is not blamed, and it is not an
        // overrun, since the book's first group ends it.
        //
        // The revert: count it as a commitment hold. The first lap after
        // every start is an overrun.
        let table = table(3);
        let mut rotation = SnapshotRotation::new(Duration::from_secs(5));
        let start = 3_340_000_000;
        let tick = PROCESS_TICK.as_nanos() as u64;
        let busy = 1_600_000_000;
        let mut taken: Vec<u64> = Vec::new();
        for n in 0..1_600 {
            let at = n * tick;
            let in_flight = taken.last().is_some_and(|last| at < last + busy);
            if (start..start + 2_000_000_000).contains(&at) {
                rotation.first_capture_held(at);
            } else if in_flight {
                rotation.slot_busy(at);
            } else if due(&mut rotation, at, &table).is_some() {
                taken.push(at);
            }
        }
        assert!(taken.len() >= 6, "{taken:?}");
        assert_eq!((rotation.laps_held(), rotation.laps_late()), (0, 0));
    }

    #[test]
    fn a_loop_stall_during_a_hold_is_not_part_of_the_hold() {
        // Three instruments on 5 s. The second instrument of the first lap is
        // due at 3.34 s, behind the first capture's slot until 3.58 s; once
        // the slot is free the budget holds it for 20 ms, and during that hold
        // the loop stalls for a second. Every capture is busy for 1.9 s, which
        // makes the lap late by a few hundred milliseconds of the channel's
        // own rate. Measured
        // without the stall, as the lap is, the hold is 20 ms and cannot
        // account for that.
        //
        // The revert: measure the hold on the wall. It reads about 1.02 s,
        // longer than the excess, and the lap is blamed on the budget.
        let table = table(3);
        let tick = PROCESS_TICK.as_nanos() as u64;
        let busy = 1_900_000_000;
        let held = 3_580_000_000..3_600_000_000;
        let stall_at = 3_590_000_000;
        let stall = 1_000_000_000;
        let mut rotation = SnapshotRotation::new(Duration::from_secs(5));
        let mut taken: Vec<u64> = Vec::new();
        let mut at = 0;
        while at < 16_000_000_000 {
            at += tick;
            if at == stall_at {
                at += stall;
                rotation.loop_gap(Duration::from_nanos(stall));
            }
            let in_flight = taken.last().is_some_and(|last| at < last + busy);
            if in_flight {
                rotation.slot_busy(at);
            } else if held.contains(&at) {
                rotation.commitment_held(at);
            } else if due(&mut rotation, at, &table).is_some() {
                taken.push(at);
            }
        }
        // The first capture holds the slot until 3.58 s, the hold starts
        // then, and the second instrument is taken after the stall.
        assert_eq!(taken.first(), Some(&(held.start - busy)), "{taken:?}");
        assert_eq!(taken.get(1), Some(&(stall_at + stall)), "{taken:?}");
        assert_eq!(rotation.laps_held(), 0, "{taken:?}");
        assert!(rotation.laps_late() > 0, "{taken:?}");
    }

    #[test]
    fn a_hold_that_makes_the_lap_late_is_counted() {
        // Three instruments on 5 s, a free slot, and the second instrument of
        // the first lap held for two seconds: the lap is late by the hold.
        let table = table(3);
        let mut rotation = SnapshotRotation::new(Duration::from_secs(5));
        let start = 3_340_000_000;
        let _ = taken_holding(&mut rotation, &table, 1_200, 0, |at| {
            (start..start + 2_000_000_000).contains(&at)
        });
        assert_eq!(rotation.laps_held(), 1);
        assert_eq!(rotation.laps_late(), 0);
    }

    /// A sufficient rate and a loop gap: 100 instruments on a 1 s cycle, a 10 ms derived
    /// tick, and a channel that sends two a tick, twice what the cycle asks.
    /// A 30 ms loop gap leaves three due at once; the first tick after it
    /// takes two and waits on the spent channel; the next takes the rest.
    /// Every lap still closes within a tick of 1 s, so none is late. Then
    /// the same channel at one a tick behind a 1 s cycle that wants more:
    /// its laps do stretch, and they are counted.
    ///
    /// **The revert:** count every lap that waited. The gap's lap is late.
    #[test]
    fn a_wait_the_catch_up_absorbs_is_not_a_late_lap() {
        let tick = PROCESS_TICK.as_nanos() as u64;
        let run = |per_tick: usize, instruments: usize, gap_at: u64| {
            let table = table(instruments);
            let mut rotation = SnapshotRotation::new(Duration::from_secs(1));
            let mut taken = Vec::new();
            let mut at = 0;
            for n in 0..500u64 {
                at += if n == gap_at { 3 * tick } else { tick };
                let mut sent = 0;
                loop {
                    if sent == per_tick {
                        rotation.slot_busy(at);
                        break;
                    }
                    if due(&mut rotation, at, &table).is_none() {
                        break;
                    }
                    taken.push(at);
                    sent += 1;
                }
                if let Some(pass) = rotation.take_pass() {
                    assert!(
                        per_tick == 1
                            || pass.as_nanos().abs_diff(1_000_000_000) <= u128::from(tick),
                        "a lap of {pass:?}"
                    );
                }
            }
            (rotation.laps_late(), taken.len())
        };

        let (late, taken) = run(2, 100, 150);
        assert!(taken >= 450, "{taken}");
        assert_eq!(late, 0, "a gap the catch-up absorbed");

        // 150 instruments on 1 s want 1.5 a tick; one a tick laps in 1.5 s.
        let (late, _) = run(1, 150, 150);
        assert!(late >= 2, "a rate short of the cycle: {late}");
    }

    #[test]
    fn a_late_tick_is_due_immediately_rather_than_pushing_the_lap_out() {
        // The debt is read off the clock. A tick the process was too busy to
        // serve leaves the next one due now, so a stall makes the lap denser
        // instead of shifting every later instrument by a tick.
        let mut rotation = SnapshotRotation::new(Duration::from_secs(2));
        let table = table(2);
        assert_eq!(due(&mut rotation, 0, &table), None);
        assert!(due(&mut rotation, 9_000_000_000, &table).is_some());
        assert!(
            due(&mut rotation, 10_000_000_000, &table).is_some(),
            "a second instrument is due one tick after the late one, not one tick after when it \
             should have been"
        );
    }
}
