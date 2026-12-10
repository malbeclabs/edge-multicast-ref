//! How many periodic snapshots one process may capture now, stated in the
//! bytes they put on the wire.
//!
//! # Why the process has a budget at all
//!
//! The tick body used to capture at most one periodic snapshot, for every
//! channel the process publishes together. That made the process's snapshot
//! rate a constant, one per [`TICK`], a hundred a second, whatever the books
//! were and however many channels shared it. A process carrying about 29,000
//! market-by-price instruments over six channels on 10 s cycles asks for
//! about 2,900 snapshots a second; at a hundred, its channels lapped in 72 s
//! to 17 minutes instead of 10 s, and a subscriber that lost sync on the
//! largest waited that long for its book. The market-by-price specification
//! says a publisher MUST complete one full pass within its configured cycle
//! (Snapshot Stream, item 4).
//!
//! A count of snapshots was never what limited anything. What a snapshot
//! costs is what it puts on the wire, and a book of three levels and a book of
//! three hundred differ by two orders of magnitude. So the budget is stated in
//! **bytes**: a tick captures as many whole snapshot groups as its share of
//! the budget allows, and a process of many small books serves many of them
//! per tick while a process of a few deep ones serves few.
//!
//! # A debt on the clock, capped as the pacer is
//!
//! [`SnapshotBudget`] is the shape of [`SnapshotPacer`](crate::SnapshotPacer)
//! one level up. It accrues `rate x elapsed`, and holds at most what the time
//! since its last reading earned: at least one tick's worth,
//! `B = ceil(rate x TICK)`, and at most two, [`CREDIT_WINDOW`]. A live tick
//! runs past [`TICK`] by its body and the timer's slop, and a cap of one
//! tick's worth would make the process's real budget `B` per real tick, a
//! sixth short on 12 ms ticks; see [`crate::pacing`]. A capture is allowed
//! while anything is held, and every periodic snapshot datagram that leaves is charged its
//! bytes, header included. One the fan-out took and lost, to a full send
//! buffer or a route that is down, is not: it never reached the wire, and an
//! unroutable channel would otherwise hold every healthy one back. Its
//! channel's pacer is still charged for it, so that channel stays paced. So
//! the group that crosses the tick's share is still captured whole and still sent as its channel's pacer allows, and
//! what it overran is a debt the next ticks repay before another capture is
//! allowed. That is the carry: a group is never cut to fit a tick, and its
//! overrun is not forgiven.
//!
//! **The budget admits captures; the channel's pacer sends them.** A captured
//! group sits in its channel's slot and leaves at `[[feed]] snapshot_rate`,
//! as a deep book's pacing has it (see [`crate::pacing`]). The rest of a
//! group already in flight is charged as it leaves and never refused, since
//! a subscriber is already assembling it; its cost holds back the next
//! captures instead.
//!
//! **What stays in flight is committed, at its channel's rate.** Charging what
//! leaves bounds the captures but not the groups already sending: several
//! deep groups admitted on the same tick would each go on at its own rate,
//! and seven channels at 800 full datagrams a second send about 6.9 MB a
//! second against the default budget's 4. So a capture is also admitted only
//! while its channel's rate, in full datagrams a second, fits beside the
//! rates of the channels with a group in flight
//! ([`Publisher::committed_beyond_budget`](crate::Publisher)), and always
//! when nothing is in flight, so a channel whose own rate passes the budget
//! is not starved; while its group is in flight it is the only one. Only a
//! group that stays in flight commits a rate: a small book is one datagram
//! and leaves in the call that captured it, so a book whose last group did
//! not stay is admitted on the budget alone. This is decided per book, not
//! per channel, because a channel can carry small books beside deep ones. A
//! book with no group captured yet commits its channel's rate, so on the
//! first lap after a start a channel of small books can wait on the deep
//! groups in flight; that hold is not counted. A capture the adapter refuses,
//! such as a book not ready yet, leaves nothing in flight, so it answers as
//! a book whose group did not stay: a dormant book holds its channel on no
//! lap after the first. A channel the commitment
//! holds back is the budget's shortfall, counted as a held lap
//! ([`Publisher::snapshot_laps_held`](crate::Publisher::snapshot_laps_held))
//! when it delays the lap past its cycle, not as that channel's late lap. A hold the
//! lap absorbs is not counted.
//!
//! So over any window `W`, with every channel's rate within the budget, the
//! periodic snapshot bytes sent are at most `2B + rate x W` plus one tick's
//! excess: the first datagrams of the capture that crossed the share, and
//! up to two ticks' worth of each channel with a group in flight. A small
//! book is one datagram and leaves in the tick that captured it, so for a
//! set of small books that excess is one group. A channel whose own rate
//! passes the budget sends at that rate while its group is in flight, the
//! one case the budget is not a ceiling over a short window; the debt it
//! leaves holds every capture back until it is repaid, so over a window
//! that ends with the debt repaid the bound holds again. A book that
//! changes from small to deep is the other: admitted as small, its first
//! deep group can send beside groups that already fill the budget, until
//! that group ends; the book's next capture is weighed against the
//! commitment again. When a channel's books grow together, and on every
//! channel at once, each of them is let through once, so the excess can
//! last about one lap of the books that grew: up to one deep group beside
//! the budget per channel at a time, until each such book has been
//! captured deep once.
//!
//! The budget reads the clock rather than counting ticks, for the reason the
//! rotation and the pacer do: a late tick does not shift the schedule, and the
//! cap stops it doubling up.
//!
//! # Many per tick, and still paced per instrument
//!
//! The budget does not make a rotation burst. Each rotation still owes one
//! instrument per derived tick, `cycle / published`, read off the clock (see
//! [`crate::rotation`]); a tick takes from a rotation only what its schedule
//! has already made due, and goes round the shards one instrument at a time,
//! so no channel's set leaves at once and none starves another. What the
//! budget removes is the ceiling that sat above every schedule: a shard whose
//! derived tick is 0.6 ms now takes its sixteen instruments in a 10 ms tick
//! rather than one.
//!
//! # When the budget cannot carry the cycles, it is counted
//!
//! A tick that runs out of budget while a rotation still has an instrument
//! due is a tick the configured cycles asked for more than `[egress]
//! snapshot_budget` allows. It is counted rather than refused, for the reason
//! the old ceiling was: the demand depends on the published counts and the
//! books' sizes, neither known at load, and a shortfall degrades into a
//! slower lap and never into a wrong answer. See
//! [`Publisher::snapshot_schedule_overruns`](crate::Publisher::snapshot_schedule_overruns).
//!
//! A recovery snapshot draws nothing from the budget, as it draws nothing from
//! the pacer: it is owed, not scheduled, and its instrument is held until it
//! is sent. Nor does the rest of a paced snapshot that has to end now, on a
//! reset or a teardown: that burst is the pacer's one exemption, and it is
//! charged to its channel's pacer as a debt, which already holds that
//! channel's next capture back.

use std::num::NonZeroU64;

use crate::pacing::window_ns;
#[cfg(doc)]
use crate::pacing::CREDIT_WINDOW;
use crate::run::TICK;

/// `[egress] snapshot_budget` when the key is absent: periodic snapshot bytes
/// per second, for the whole process.
///
/// 4,000,000 bytes a second is 32 Mbit/s, 40,000 bytes a tick: about 32
/// full datagrams, or some 90 groups the size of the reference set's
/// average, about 430 bytes. The reference load it is
/// sized against is about 30,000 market-by-price instruments on 10 s cycles,
/// which on the wire is about 1.24 MB a second (10 Mbit/s): the default
/// carries that three times over, so books deeper than that set's average and
/// a cycle a third as long still fit. It stays a small fraction of the links
/// a publisher sends on, and each channel is still held to its own
/// `[[feed]] snapshot_rate` beneath it, so a process with one channel cannot
/// use it to burst.
pub const DEFAULT_SNAPSHOT_BUDGET: NonZeroU64 = match NonZeroU64::new(4_000_000) {
    Some(budget) => budget,
    None => unreachable!(),
};

const NANOS_PER_SECOND: u64 = 1_000_000_000;

/// The process's periodic snapshot allowance: whether another group may be
/// captured now.
#[derive(Debug, Clone)]
pub struct SnapshotBudget {
    rate_per_s: u64,
    /// One tick's worth in bytes: what the budget starts with, and the least
    /// its cap ever is.
    per_tick: u64,
    /// What is held, in byte-nanoseconds per second: bytes scaled by
    /// `NANOS_PER_SECOND`, so `rate x elapsed_ns` accrues without rounding
    /// and no fraction of a byte is lost between readings. Below zero it is
    /// a debt.
    held: i128,
    /// The last reading credited. `None` before the first: the budget starts
    /// full.
    last_ns: Option<u64>,
}

impl SnapshotBudget {
    /// A budget of `rate` bytes per second, starting with one tick's worth.
    #[must_use]
    pub fn new(rate: NonZeroU64) -> Self {
        let rate_per_s = rate.get();
        let tick_ns = u64::try_from(TICK.as_nanos()).unwrap_or(u64::MAX);
        let per_tick =
            (u128::from(rate_per_s) * u128::from(tick_ns)).div_ceil(u128::from(NANOS_PER_SECOND));
        let per_tick = u64::try_from(per_tick).unwrap_or(u64::MAX).max(1);
        Self {
            rate_per_s,
            per_tick,
            held: scaled(per_tick),
            last_ns: None,
        }
    }

    /// The rate this budget was built with, in bytes per second.
    #[must_use]
    pub const fn rate_per_s(&self) -> u64 {
        self.rate_per_s
    }

    /// One tick's worth of bytes: what the budget starts with, and the most it
    /// holds on ticks of [`TICK`] exactly. A reading after a longer interval
    /// may hold up to [`CREDIT_WINDOW`]'s worth.
    #[must_use]
    pub const fn per_tick(&self) -> u64 {
        self.per_tick
    }

    /// Whether another group may be captured at `now_ns`, after crediting the
    /// time since the last reading.
    ///
    /// True while anything is held, however little: the group that crosses
    /// the tick's share is taken whole and [charged](Self::charge) as a debt.
    /// Readings come from one timeline, as the pacer's do, and a reading
    /// earlier than the last credits nothing.
    pub fn available(&mut self, now_ns: u64) -> bool {
        self.credit(now_ns);
        self.held > 0
    }

    /// Record a captured group of `bytes`. What runs past zero is a debt that
    /// later readings repay at the rate before another capture is allowed.
    pub fn charge(&mut self, bytes: u64) {
        self.held = self.held.saturating_sub(scaled(bytes));
    }

    fn credit(&mut self, now_ns: u64) {
        let Some(last) = self.last_ns else {
            self.last_ns = Some(now_ns);
            return;
        };
        let elapsed = now_ns.saturating_sub(last);
        self.last_ns = Some(last.max(now_ns));
        let accrued = i128::from(elapsed) * i128::from(self.rate_per_s);
        // What this reading's interval earned, up to two ticks, and never
        // less than one tick's worth. Time beyond the cap is not owed to
        // anyone.
        let window = i128::from(elapsed.min(window_ns())) * i128::from(self.rate_per_s);
        let cap = window.max(scaled(self.per_tick));
        if self.held < cap {
            self.held = self.held.saturating_add(accrued).min(cap);
        }
    }
}

fn scaled(bytes: u64) -> i128 {
    i128::from(bytes) * i128::from(NANOS_PER_SECOND)
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: u64 = 1_000_000;

    fn budget(rate: u64) -> SnapshotBudget {
        SnapshotBudget::new(NonZeroU64::new(rate).expect("a rate"))
    }

    /// The default holds 40,000 bytes, one tick of 4,000,000 a second.
    #[test]
    fn the_default_holds_one_tick_of_its_rate() {
        let budget = SnapshotBudget::new(DEFAULT_SNAPSHOT_BUDGET);
        assert_eq!(budget.per_tick(), 40_000);
    }

    /// A small deterministic generator, as the pacer's tests use.
    struct XorShift(u64);

    impl XorShift {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }
    }

    /// Over every window `W` of 10,000 readings at random steps of 0 to
    /// 30 ms, capturing groups of 100 to 5,000 bytes while the budget allows,
    /// the bytes captured are at most `2B + rate x W + G`, the largest group.
    ///
    /// **The revert:** forgive the debt, as a spend at zero would. After a
    /// group that overran, the next reading allows a full tick again, and a
    /// window over the two passes the bound.
    #[test]
    fn captures_never_pass_the_rate_plus_one_tick_and_one_group() {
        const RATE: u64 = 1_000_000;
        const LARGEST: u64 = 5_000;
        let mut budget = budget(RATE);
        let per_tick = budget.per_tick();
        let mut steps = XorShift(0x9E37_79B9_7F4A_7C15);
        let mut now_ns = 0u64;
        let mut taken: Vec<(u64, u64)> = Vec::new();
        for _ in 0..10_000 {
            now_ns += steps.next() % (30 * MS + 1);
            let mut bytes = 0;
            while budget.available(now_ns) {
                let group = 100 + steps.next() % (LARGEST - 100 + 1);
                budget.charge(group);
                bytes += group;
            }
            taken.push((now_ns, bytes));
        }
        assert!(
            taken.iter().any(|(_, bytes)| *bytes > per_tick),
            "the fixture must overrun a tick's share"
        );

        // As the pacer's test: for each window ending at `j`, the worst start
        // maximises `rate x t_i - 1e9 x taken before i`.
        let scale = i128::from(NANOS_PER_SECOND);
        let rate = i128::from(RATE);
        let mut before = 0i128;
        let mut best_start = i128::MIN;
        for (t, bytes) in &taken {
            let start = rate * i128::from(*t) - before * scale;
            best_start = best_start.max(start);
            before += i128::from(*bytes);
            let window = before * scale - rate * i128::from(*t) + best_start;
            assert!(
                window <= i128::from(2 * per_tick + LARGEST) * scale,
                "a window ending at {t} ns captured more than 2B + rate x W + G"
            );
        }
    }

    /// On ticks of 12 ms, the budget takes its rate, not one tick's worth per
    /// tick; after a 100 ms stall it holds two ticks' worth.
    ///
    /// **The revert:** cap what is held at one tick's worth. Each 12 ms tick
    /// takes 10,000 bytes, and the process's budget is a sixth short.
    #[test]
    fn a_long_tick_loses_none_of_the_rate() {
        let mut late = budget(1_000_000);
        let mut taken = 0u64;
        let mut now_ns = 0;
        assert!(late.available(now_ns));
        late.charge(10_000);
        for _ in 0..1_000 {
            now_ns += 12 * MS;
            while late.available(now_ns) {
                late.charge(100);
                taken += 100;
            }
        }
        // 12 s at 1,000,000 a second; the start's 10,000 were taken first.
        assert!(taken.abs_diff(12_000_000) <= 100, "{taken} bytes in 12 s");

        let mut stalled = budget(1_000_000);
        assert!(stalled.available(0));
        stalled.charge(10_000);
        assert!(stalled.available(100 * MS));
        assert_eq!(stalled.held, scaled(20_000), "a stall earns two ticks");
    }

    /// A group larger than a tick's share is taken whole, and nothing more is
    /// taken until the rate has repaid it.
    ///
    /// **The revert:** refuse a group that does not fit what is held. A book
    /// deeper than one tick's share is never snapshotted at all.
    #[test]
    fn a_group_larger_than_a_tick_is_taken_whole_and_repaid() {
        let mut budget = budget(1_000_000);
        assert_eq!(budget.per_tick(), 10_000);
        assert!(budget.available(0));
        budget.charge(25_000);
        // 15,000 bytes owed at 1,000,000 a second is 15 ms, and a capture
        // needs something held as well, so the first is at 15 ms and a hair.
        assert!(!budget.available(10 * MS));
        assert!(!budget.available(15 * MS));
        assert!(budget.available(15 * MS + 1));
    }
}
