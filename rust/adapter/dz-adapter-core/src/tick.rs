//! Time, as the runtime hands it to [`Adapter::on_tick`](crate::Adapter::on_tick),
//! and as an offline run derives it from what was recorded.
//!
//! The call rate lives here rather than in the runtime because it is part of
//! the adapter's contract: an adapter whose grace period is shorter than the
//! rate cannot keep it, and the recorder's re-lowering links this crate and not
//! the runtime. [`RecordedTicks`] lives here for the same reason. It is the one
//! definition of when an offline run ticks, and every offline driver calls it
//! rather than writing its own schedule, so one recording gives one output
//! whichever tool replays it.

use core::time::Duration;

/// How often the runtime calls [`Adapter::on_tick`](crate::Adapter::on_tick),
/// and how far apart an offline run spaces the ticks it derives.
///
/// Ten milliseconds, the runtime's tick. A unit of work whose deadline is `d`
/// is released by the first tick at or after `d`, so this is the error an
/// adapter's grace period is measured with, plus however late the tick runs.
pub const TICK_INTERVAL: Duration = Duration::from_millis(10);

/// How long an offline run goes on ticking after the last recorded payload.
///
/// One second, twice the 500 ms grace of the venue that motivated the hook.
/// Without a tail, a unit an adapter held at the end of a recording would never
/// be released, and the last block of every recording would be missing from
/// its re-run. A caller whose adapter holds a unit for longer passes a longer
/// tail to [`RecordedTicks::tail`].
pub const RECORDED_TICK_TAIL: Duration = Duration::from_secs(1);

/// The ticks an offline run hands an adapter, derived from recorded receive
/// stamps at a fixed interval.
///
/// A live run reads the wall clock on every tick. An offline run has only the
/// receive stamps, so it derives every tick from them, and the run becomes a
/// function of the recording. The rules, which every offline driver gets by
/// calling this type and no other:
///
/// 1. The schedule starts at the first stamp `t0`. Ticks fall at
///    `t0 + k * interval` for `k >= 1`. The first call to
///    [`up_to`](Self::up_to) yields nothing.
/// 2. Before handing over a payload stamped `r`, the run calls `on_tick` for
///    every tick [`up_to`](Self::up_to) yields for `r`. A tick at exactly `r`
///    comes before the payload, so an adapter that closes a unit at its
///    deadline closes it before a payload stamped at that deadline is read.
/// 3. Ticks never go backwards. A payload stamped below the last tick, as
///    happens when several connections are merged in their own receive orders,
///    gets no ticks before it.
/// 4. After the last payload, [`tail`](Self::tail) yields every tick through
///    the latest stamp plus the tail, so a unit held at the end of the
///    recording is released.
/// 5. A gap in the recording is ticked through in full. An hour is 360,000
///    ticks at [`TICK_INTERVAL`], a few milliseconds of work. Nothing above the
///    adapter can know which ticks change its state, so none is skipped.
///
/// No sum wraps: a tail saturates at `u64::MAX`, and a tick that would pass it
/// ends the schedule rather than wrapping back to the start of the clock.
///
/// ```
/// use dz_adapter_core::{RecordedTicks, RECORDED_TICK_TAIL, TICK_INTERVAL};
///
/// let mut ticks = RecordedTicks::new(TICK_INTERVAL);
/// let t0 = 1_700_000_000_000_000_000;
/// assert_eq!(ticks.up_to(t0).count(), 0);
/// // A payload 25 ms later: the ticks at 10 ms and 20 ms come before it.
/// assert_eq!(
///     ticks.up_to(t0 + 25_000_000).collect::<Vec<_>>(),
///     [t0 + 10_000_000, t0 + 20_000_000],
/// );
/// // After the last payload, the tail runs through 25 ms plus one second.
/// assert_eq!(ticks.tail(RECORDED_TICK_TAIL).last(), Some(t0 + 1_020_000_000));
/// ```
#[derive(Debug, Clone)]
pub struct RecordedTicks {
    interval_ns: u64,
    next: Next,
    /// The highest stamp seen, which the tail is measured from. Not the last
    /// one: a merged recording can step back, and the tail must still cover
    /// the latest receipt.
    latest_ns: u64,
}

/// Where the schedule stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Next {
    /// No stamp seen yet, so no `t0`.
    Unstarted,
    /// The next tick not yet handed out.
    At(u64),
    /// The next tick would pass `u64::MAX`. Nothing more is handed out, rather
    /// than one tick at `u64::MAX` handed out for ever.
    Spent,
}

impl RecordedTicks {
    /// A schedule at `interval`, started by the first stamp
    /// [`up_to`](Self::up_to) is given.
    ///
    /// An interval longer than `u64::MAX` nanoseconds is taken as `u64::MAX`.
    ///
    /// # Panics
    ///
    /// When `interval` is zero. Every tick would fall at `t0`, and a caller
    /// asking for the ticks up to any later stamp would never be answered.
    #[must_use]
    pub const fn new(interval: Duration) -> Self {
        let nanos = interval.as_nanos();
        let interval_ns = if nanos > u64::MAX as u128 {
            u64::MAX
        } else {
            nanos as u64
        };
        assert!(interval_ns > 0, "a recorded tick interval must not be zero");
        Self {
            interval_ns,
            next: Next::Unstarted,
            latest_ns: 0,
        }
    }

    /// Every tick due at or before `recv_ts_ns` not yet handed out, in order.
    ///
    /// Call it with each payload's stamp, in the order the payloads are handed
    /// over, and call `on_tick` for each tick it yields before handing that
    /// payload over. The first call starts the schedule and yields nothing.
    ///
    /// The iterator is lazy: a tick it has not yet yielded when it is dropped
    /// is still owed, and the next call yields it first.
    pub fn up_to(&mut self, recv_ts_ns: u64) -> impl Iterator<Item = u64> + '_ {
        if self.next == Next::Unstarted {
            self.next = self.one_interval_after(recv_ts_ns);
            self.latest_ns = recv_ts_ns;
        } else {
            self.latest_ns = self.latest_ns.max(recv_ts_ns);
        }
        Due {
            ticks: self,
            through_ns: recv_ts_ns,
        }
    }

    /// The ticks after the last payload, through the latest stamp plus `tail`.
    ///
    /// Yields nothing when no payload was recorded: with no stamp there is no
    /// time to tick from. A tail longer than `u64::MAX` nanoseconds is taken
    /// as `u64::MAX`.
    pub fn tail(&mut self, tail: Duration) -> impl Iterator<Item = u64> + '_ {
        let tail_ns = u64::try_from(tail.as_nanos()).unwrap_or(u64::MAX);
        let through_ns = self.latest_ns.saturating_add(tail_ns);
        Due {
            ticks: self,
            through_ns,
        }
    }

    /// The tick one interval after `at_ns`, or [`Next::Spent`] when that
    /// passes the end of the clock.
    const fn one_interval_after(&self, at_ns: u64) -> Next {
        match at_ns.checked_add(self.interval_ns) {
            Some(next_ns) => Next::At(next_ns),
            None => Next::Spent,
        }
    }
}

/// The ticks of one [`RecordedTicks::up_to`] or [`RecordedTicks::tail`] call.
struct Due<'a> {
    ticks: &'a mut RecordedTicks,
    through_ns: u64,
}

impl Iterator for Due<'_> {
    type Item = u64;

    fn next(&mut self) -> Option<u64> {
        let Next::At(at_ns) = self.ticks.next else {
            return None;
        };
        // At or before: a tick at exactly a payload's stamp comes before it.
        if at_ns <= self.through_ns {
            self.ticks.next = self.ticks.one_interval_after(at_ns);
            Some(at_ns)
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: u64 = 1_000_000;
    const T0: u64 = 1_700_000_000_000_000_000;

    #[test]
    fn recorded_ticks_hand_out_each_tick_once_and_a_tick_at_a_stamp_comes_before_it() {
        let mut ticks = RecordedTicks::new(TICK_INTERVAL);

        assert_eq!(
            ticks.up_to(T0).collect::<Vec<_>>(),
            [],
            "the first stamp starts the schedule"
        );
        assert_eq!(
            ticks.up_to(T0 + 35 * MS).collect::<Vec<_>>(),
            [T0 + 10 * MS, T0 + 20 * MS, T0 + 30 * MS],
        );
        // The tick at exactly the stamp is handed out before the payload.
        assert_eq!(
            ticks.up_to(T0 + 50 * MS).collect::<Vec<_>>(),
            [T0 + 40 * MS, T0 + 50 * MS],
        );
        // A stamp below the last tick, as a merge of two connections gives:
        // nothing, and nothing handed out twice.
        assert_eq!(ticks.up_to(T0 + 20 * MS).collect::<Vec<_>>(), []);

        // The tail runs from the latest stamp, 50 ms, and not from the last
        // one, 20 ms.
        let tail: Vec<u64> = ticks.tail(RECORDED_TICK_TAIL).collect();
        assert_eq!(tail.len(), 100);
        assert_eq!(tail.first(), Some(&(T0 + 60 * MS)));
        assert_eq!(tail.last(), Some(&(T0 + 1_050 * MS)));
        assert!(tail.windows(2).all(|pair| pair[1] == pair[0] + 10 * MS));
    }

    #[test]
    fn a_schedule_at_the_end_of_the_clock_ends_rather_than_repeating() {
        let interval = Duration::from_nanos(10);
        let mut ticks = RecordedTicks::new(interval);
        let _ = ticks.up_to(u64::MAX - 15).count();

        // Bounded, so a schedule that repeats `u64::MAX` fails here rather
        // than hanging the suite.
        assert_eq!(
            ticks.up_to(u64::MAX).take(10).collect::<Vec<_>>(),
            [u64::MAX - 5]
        );
        assert_eq!(ticks.tail(RECORDED_TICK_TAIL).take(10).count(), 0);
    }

    #[test]
    fn a_recording_with_no_payload_has_no_tail() {
        let mut ticks = RecordedTicks::new(TICK_INTERVAL);
        assert_eq!(ticks.tail(RECORDED_TICK_TAIL).count(), 0);
    }
}
