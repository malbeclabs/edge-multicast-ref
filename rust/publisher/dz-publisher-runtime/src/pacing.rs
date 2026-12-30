//! How many snapshot datagrams one channel may send now.
//!
//! # Why a snapshot is paced at all
//!
//! The rotation paces *between* instruments, one capture per derived tick
//! (see [`crate::rotation`]), as many in a runtime tick as the process's
//! snapshot budget carries (see [`crate::budget`]). It says nothing about
//! the size of one capture.
//! A level snapshot is a few datagrams, and an order snapshot of a deep book
//! is hundreds: 10,000 orders are 371 datagrams, about 450 KB. Sent back to
//! back they are a line-rate burst from one sender, a buffer on the path
//! drops part of it, the group arrives short, and a subscriber that is
//! cold-starting waits a whole cycle for the next one. So a captured snapshot
//! is held in its channel's slot and sent over as many ticks as its rate
//! needs (design, Part 3, Decision 12).
//!
//! # A debt on the clock, capped at what the last tick earned
//!
//! [`SnapshotPacer`] accrues `rate x elapsed`. One tick's worth is
//! `B = max(1, ceil(rate x TICK))`, which is 8 at the default rate. What the
//! pacer holds is capped at what the time since its last reading earned, at
//! least `B` and at most [`CREDIT_WINDOW`], two ticks' worth: `2B`, plus the
//! fraction of a datagram it has not sent yet. It reads
//! the clock rather than counting ticks, for the reason the rotation does: a
//! late tick does not shift the schedule, and the cap stops it doubling up.
//!
//! The cap follows the reading's interval because a live tick is longer than
//! [`TICK`]: each loop starts the next tick one `TICK` after the last body
//! ended, so a tick is `TICK` plus the body plus the timer's slop, 11 to
//! 13 ms on a loaded host. A cap of one `TICK`'s worth dropped the rest, and a
//! channel spending all it held sent `B` per real tick: at 12 ms, five sixths
//! of its rate, and a set its rate carried exactly lapped 20% late. Credited
//! by the time that passed, a channel sends its rate whatever the tick's
//! length, up to two ticks; a tick longer than that, a stall, loses what is
//! beyond it, so the burst after one stays bounded. Over any window `W`, a
//! channel sends at most `2B + 1 + rate x W` snapshot datagrams, and on ticks of
//! `TICK` exactly it holds no more than `B`, as before. (The fraction it
//! carries adds at most one datagram to the bound.)
//!
//! The pacer starts full, so a snapshot of at most `B` datagrams leaves in the
//! tick that captured it, byte for byte as it did before pacing existed. At
//! the default that is every level snapshot up to about 300 levels.
//!
//! # One exemption: a snapshot that has to end now
//!
//! A paced snapshot is sent to its end at once, whole, when its channel
//! cannot wait for the pacer: a reset for any instrument on the channel, a
//! capture that finds the slot busy, an exhausted channel, a teardown or a
//! replay's last tick. That send is not bounded by `B`. A deep book can put
//! some 360 datagrams on the wire in one tick. What it sent is
//! [charged](SnapshotPacer::charge) to the pacer as a debt, which later
//! readings repay at the rate before the channel may send anything more. So
//! over any window that ends with the debt repaid, the channel still sends
//! at most `2B + 1 + rate x W`, the finished datagrams included.
//!
//! While the debt is owed, the rotation captures nothing on the channel, as
//! while a snapshot is in flight (see
//! [`FeedPipeline::snapshot_in_debt`](crate::FeedPipeline::snapshot_in_debt)).
//! So the next periodic snapshot waits rather than adding a full burst on
//! top, and a reset in that time finds nothing in flight: it sends no burst
//! and adds no debt. What a channel owes is then at most one snapshot, and
//! repeated resets cannot stall it for longer than one snapshot takes at the
//! rate. The rotation keeps its place: the instrument due is taken on the
//! first tick the debt is repaid.
//!
//! # A spent channel waits for the next tick
//!
//! A tick may take several instruments from one channel now, so the pacer is
//! read before each capture as well as after. A channel whose pacer has
//! spent the tick's worth captures nothing more until the next tick (see
//! [`FeedPipeline::snapshot_spent`](crate::FeedPipeline::snapshot_spent)): a
//! capture then would send nothing, hold the slot, and cost the channel the
//! next tick too. So a channel of small books sends its rate, `B` of them a
//! tick, and a cycle that wants more than its rate laps late and is counted.
//!
//! # Per channel, and never for a recovery
//!
//! Each channel's snapshot role is its own port and socket, and the wire
//! separates the snapshot port so operators can rate-limit it per port. A rate
//! for the process would let one deep book starve every other channel's
//! rotation. A recovery snapshot does not draw on the pacer at all: it is sent
//! whole, in the tick that captured it, because its instrument is held until
//! its end leaves (see [`Publisher::recover_owed`](crate::Publisher::recover_owed)).

use std::num::NonZeroU32;
use std::time::Duration;

use dz_edge_core::{AppMessage, DATAGRAM_HEADER_SIZE, MAX_DATAGRAM_SIZE};

use crate::config::{Feed, FeedSpec};
use crate::run::TICK;

/// `[[feed]] snapshot_rate` when the key is absent: snapshot datagrams per
/// second, per channel.
///
/// 800 is 8 datagrams per tick, about 7.9 Mbit/s at full size. The wire's
/// reference scale is 100,000 orders over 350 instruments on a 15 s cycle,
/// about 270 datagrams a second; at 800 a 15 s cycle carries 12,000
/// datagrams, about 320,000 orders.
pub const DEFAULT_SNAPSHOT_RATE: NonZeroU32 = match NonZeroU32::new(800) {
    Some(rate) => rate,
    None => unreachable!(),
};

/// The longest interval between two readings that is credited in full: two
/// ticks. A pacer, or the process's [budget](crate::budget), holds at most
/// what the time since its last reading earned, at least one [`TICK`]'s worth
/// and at most this. A live tick runs past `TICK` by its body and the timer's
/// slop, and that time is owed; a stall beyond two ticks is not, so the burst
/// after it stays bounded.
pub const CREDIT_WINDOW: Duration = TICK.saturating_mul(2);

/// Thousandths of a datagram, so a rate below one datagram per tick keeps
/// the fraction it accrued instead of rounding it away each tick.
const MILLI: u64 = 1_000;

const NANOS_PER_SECOND: u64 = 1_000_000_000;

/// One channel's snapshot allowance: how many datagrams it may send now.
#[derive(Debug, Clone)]
pub struct SnapshotPacer {
    rate_per_s: u64,
    /// One tick's worth: what the pacer starts with, and the least its cap
    /// ever is.
    burst: usize,
    /// What may be sent now, in thousandths of a datagram. Below zero it is
    /// a debt: datagrams [charged](Self::charge) after they left whole, which
    /// later readings repay before anything more is allowed.
    allowance_milli: i64,
    /// The reading up to which time has been credited. `None` before the
    /// first reading, which credits nothing: the pacer starts full.
    last_ns: Option<u64>,
}

impl SnapshotPacer {
    /// A pacer for `rate` datagrams per second, starting with one tick's worth.
    #[must_use]
    pub fn new(rate: NonZeroU32) -> Self {
        let rate_per_s = u64::from(rate.get());
        let tick_ns = u64::try_from(TICK.as_nanos()).unwrap_or(u64::MAX);
        let per_tick =
            (u128::from(rate_per_s) * u128::from(tick_ns)).div_ceil(u128::from(NANOS_PER_SECOND));
        let burst = usize::try_from(per_tick).unwrap_or(usize::MAX).max(1);
        Self {
            rate_per_s,
            burst,
            allowance_milli: milli(burst),
            last_ns: None,
        }
    }

    /// The rate this pacer was built with, in datagrams per second.
    #[must_use]
    pub const fn rate_per_s(&self) -> u64 {
        self.rate_per_s
    }

    /// One tick's worth, at least one: what the pacer starts with, and what it
    /// holds at most on ticks of [`TICK`] exactly. A reading after a longer
    /// interval may hold up to [`CREDIT_WINDOW`]'s worth.
    #[must_use]
    pub const fn burst(&self) -> usize {
        self.burst
    }

    /// Whole datagrams the channel may send at `now_ns`, after crediting the
    /// time since the last reading.
    ///
    /// Readings come from one timeline: the publisher's monotonic clock live,
    /// or a recording's time in a replay. A reading earlier than the last
    /// credits nothing.
    ///
    /// Only the time a whole thousandth of a datagram was credited for is
    /// consumed, so a rate below one datagram per tick accrues across calls
    /// rather than losing its fraction on each.
    ///
    /// A debt is repaid first, at the same rate: nothing is allowed until
    /// what was [charged](Self::charge) has accrued.
    ///
    /// What is held is capped at what the interval since the last reading
    /// earned, at least one tick's worth and at most [`CREDIT_WINDOW`]'s: see
    /// the module's cap.
    pub fn allowance(&mut self, now_ns: u64) -> usize {
        let Some(last) = self.last_ns else {
            self.last_ns = Some(now_ns);
            return self.whole();
        };
        let elapsed = now_ns.saturating_sub(last);
        let accrued = u128::from(elapsed) * u128::from(self.rate_per_s)
            / u128::from(NANOS_PER_SECOND / MILLI);
        let window = u128::from(elapsed.min(window_ns())) * u128::from(self.rate_per_s)
            / u128::from(NANOS_PER_SECOND / MILLI);
        // A fraction of a datagram not yet sent is kept on top, so a tick that
        // earns 8.8 and sends 8 does not lose the 0.8: the whole datagrams
        // allowed are still at most the cap's.
        let cap = milli(self.burst)
            .max(i64::try_from(window).unwrap_or(i64::MAX))
            .saturating_add(MILLI as i64 - 1);
        let held = i128::from(self.allowance_milli) + i128::try_from(accrued).unwrap_or(i128::MAX);
        if held >= i128::from(cap) {
            // Full: time beyond the cap is not owed to anyone. A reading soon
            // after a long one has a lower cap, and does not take back what
            // the long one credited.
            self.allowance_milli = self.allowance_milli.max(cap);
            self.last_ns = Some(last.max(now_ns));
        } else {
            // Between what was held and the cap, so it fits.
            self.allowance_milli = i64::try_from(held).unwrap_or(cap);
            // Rounded up, so what is left uncredited is never more than the
            // fraction that was not counted, and the pacer never pays more
            // than `rate x elapsed`.
            let credited_ns = (accrued * u128::from(NANOS_PER_SECOND / MILLI))
                .div_ceil(u128::from(self.rate_per_s));
            let credited_ns = u64::try_from(credited_ns).unwrap_or(elapsed).min(elapsed);
            self.last_ns = Some(last + credited_ns);
        }
        self.whole()
    }

    /// Record `datagrams` sent against what [`allowance`](Self::allowance)
    /// allowed. It never takes the pacer below zero, or deeper into a debt it
    /// holds: only a [charge](Self::charge) does that.
    pub fn spend(&mut self, datagrams: usize) {
        let floor = self.allowance_milli.min(0);
        self.allowance_milli = self
            .allowance_milli
            .saturating_sub(milli(datagrams))
            .max(floor);
    }

    /// Record `datagrams` sent whole, without asking
    /// [`allowance`](Self::allowance): the rest of a paced snapshot that had
    /// to end now. What runs past zero is a debt that later readings repay
    /// at the rate, so the burst is paid for by the sends after it. See the
    /// module's exemption.
    pub fn charge(&mut self, datagrams: usize) {
        self.allowance_milli = self.allowance_milli.saturating_sub(milli(datagrams));
    }

    /// Whether a [charge](Self::charge) is still owed at `now_ns`, after
    /// crediting the time since the last reading as
    /// [`allowance`](Self::allowance) does.
    ///
    /// Only a charge puts the pacer below zero, so this is true from a
    /// finish until the rate has repaid it, and never for a pacer that only
    /// [spent](Self::spend).
    pub fn in_debt(&mut self, now_ns: u64) -> bool {
        self.allowance(now_ns);
        self.allowance_milli < 0
    }

    fn whole(&self) -> usize {
        u64::try_from(self.allowance_milli).map_or(0, |held| {
            usize::try_from(held / MILLI).unwrap_or(usize::MAX)
        })
    }
}

/// [`CREDIT_WINDOW`] in nanoseconds.
pub(crate) fn window_ns() -> u64 {
    u64::try_from(CREDIT_WINDOW.as_nanos()).unwrap_or(u64::MAX)
}

/// `datagrams` in thousandths of a datagram, saturating.
fn milli(datagrams: usize) -> i64 {
    i64::try_from(datagrams)
        .unwrap_or(i64::MAX)
        .saturating_mul(MILLI as i64)
}

/// The startup line stating what a depth feed's rate carries in its cycle,
/// or `None` for a feed with no cycle.
///
/// The rate cannot be checked against the cycle at load: the divisor is the
/// books' sizes and the published count, neither known until the venue
/// lists. So the ceiling is stated, in datagrams and in the orders or levels
/// they hold, for an operator to compare with the books, and a lap the rate
/// cannot carry is counted at run time
/// ([`Publisher::snapshot_laps_late`](crate::Publisher::snapshot_laps_late)).
#[must_use]
pub fn capacity_line(feed: &Feed) -> Option<String> {
    let cycle = feed.snapshot_cycle?;
    let (unit, size) = match feed.spec {
        FeedSpec::MarketByOrder => ("orders", dz_edge_mbo::SnapshotOrder::SIZE),
        FeedSpec::MarketByPrice => ("levels", dz_edge_mbp::SnapshotLevel::SIZE),
        // None of these has a snapshot port, so none states a cycle; the `?`
        // above has already returned. Stated so a feed added later decides.
        FeedSpec::TopOfBook | FeedSpec::OrderIntent | FeedSpec::PerpStats => return None,
    };
    let rate = feed.snapshot_rate.unwrap_or(DEFAULT_SNAPSHOT_RATE).get();
    let datagrams = u128::from(rate) * cycle.as_nanos() / u128::from(NANOS_PER_SECOND);
    let per_datagram = (MAX_DATAGRAM_SIZE - DATAGRAM_HEADER_SIZE) / size;
    let held = datagrams * per_datagram as u128;
    Some(format!(
        "`{}` on shard `{}`: `snapshot_rate` {rate} carries at most {datagrams} snapshot \
         datagrams per `snapshot_cycle` of {cycle:?}, about {held} {unit}",
        feed.spec.as_str(),
        feed.shard
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: u64 = 1_000_000;

    fn pacer(rate: u32) -> SnapshotPacer {
        SnapshotPacer::new(NonZeroU32::new(rate).expect("a rate"))
    }

    /// A small deterministic generator, so the steps are random in shape and
    /// the same on every run.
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
    /// 50 ms, spending all it allows each time, a channel at 800 sends at most
    /// `17 + 800 x W`: two ticks' worth, a fraction of a datagram carried, and
    /// the rate.
    ///
    /// **The revert:** drop the cap. After a 50 ms step the pacer allows 40,
    /// which no window of one reading permits.
    #[test]
    fn a_channel_never_sends_more_than_its_rate_plus_two_ticks() {
        let mut pacer = pacer(800);
        assert_eq!(pacer.burst(), 8);
        let mut steps = XorShift(0x9E37_79B9_7F4A_7C15);
        let mut now_ns = 0u64;
        let mut sent = Vec::with_capacity(10_000);
        for _ in 0..10_000 {
            now_ns += steps.next() % (50 * MS + 1);
            let allowed = pacer.allowance(now_ns);
            pacer.spend(allowed);
            sent.push((now_ns, allowed as u128));
        }
        assert!(
            sent.iter().any(|(_, n)| *n == 16),
            "the fixture must reach the cap"
        );

        // For each window ending at `j`, the worst start `i` is the one that
        // maximises `800 x t_i - 1e9 x sent before i`, tracked as a running
        // maximum, so every window is checked in one pass. In nanoseconds and
        // whole datagrams, scaled by 1e9: `1e9 x sent <= 17e9 + 800 x W_ns`.
        let scale = u128::from(NANOS_PER_SECOND);
        let mut before = 0u128;
        let mut best_start = i128::MIN;
        for (t, n) in &sent {
            let start = 800 * *t as i128 - (before * scale) as i128;
            best_start = best_start.max(start);
            before += n;
            let window = (before * scale) as i128 - 800 * *t as i128 + best_start;
            assert!(
                window <= (17 * scale) as i128,
                "a window ending at {t} ns sent more than 17 + 800 x W"
            );
        }
    }

    /// The same walk, with a snapshot finished whole now and then: up to 400
    /// datagrams charged after a reading. The burst itself passes the bound,
    /// which is the exemption. But every window that ends with the debt
    /// repaid sends at most `17 + 800 x W`, the charged datagrams included,
    /// and while a debt is held nothing is allowed.
    ///
    /// **The revert:** let a charge stop at zero, as a spend does. The debt
    /// is forgiven, the next readings allow a full tick's worth at once, and
    /// a window over a charge and the sends after it passes the bound.
    #[test]
    fn a_charged_burst_is_repaid_before_the_channel_sends_again() {
        let mut pacer = pacer(800);
        let mut steps = XorShift(0x2545_F491_4F6C_DD1D);
        let mut now_ns = 0u64;
        // Each reading: its time, what it sent, and whether the pacer ended
        // it out of debt.
        let mut sent = Vec::with_capacity(10_000);
        let mut charges = 0;
        for _ in 0..10_000 {
            now_ns += steps.next() % (50 * MS + 1);
            let allowed = pacer.allowance(now_ns);
            if pacer.allowance_milli < 0 {
                assert_eq!(allowed, 0, "a pacer in debt allowed {allowed}");
            }
            pacer.spend(allowed);
            let mut n = allowed as u128;
            if steps.next().is_multiple_of(50) {
                let burst = (steps.next() % 400) as usize + 1;
                pacer.charge(burst);
                n += burst as u128;
                charges += 1;
            }
            sent.push((now_ns, n, pacer.allowance_milli >= 0));
        }
        assert!(charges > 100, "the fixture must charge often");

        let scale = u128::from(NANOS_PER_SECOND);
        let mut before = 0u128;
        let mut best_start = i128::MIN;
        let mut checked = 0;
        for (t, n, repaid) in &sent {
            let start = 800 * *t as i128 - (before * scale) as i128;
            best_start = best_start.max(start);
            before += n;
            if !*repaid {
                continue;
            }
            checked += 1;
            let window = (before * scale) as i128 - 800 * *t as i128 + best_start;
            assert!(
                window <= (17 * scale) as i128,
                "a window ending at {t} ns, out of debt, sent more than 17 + 800 x W"
            );
        }
        assert!(checked > 1_000, "too few windows ended out of debt");
        assert!(
            sent.iter().any(|(_, n, repaid)| *n > 16 && !*repaid),
            "the fixture must hold a debt"
        );
    }

    /// A pacer that spent all it held owes nothing. One holding 8 and
    /// charged 16 owes 8, still owes a fraction 9 ms on, and owes nothing at
    /// 10 ms, when the rate has repaid it exactly.
    ///
    /// **The revert:** count a pacer at zero as in debt. The spent pacer and
    /// the one repaid to zero both read as owing.
    #[test]
    fn only_a_charge_puts_a_pacer_in_debt_until_the_rate_repays_it() {
        let mut spent = pacer(800);
        let allowed = spent.allowance(0);
        spent.spend(allowed);
        assert!(!spent.in_debt(0), "a spend is not a debt");

        let mut charged = pacer(800);
        let _ = charged.allowance(0);
        charged.charge(16);
        assert!(charged.in_debt(0));
        assert!(charged.in_debt(9 * MS), "a fraction is still owed");
        assert!(!charged.in_debt(10 * MS), "repaid at the rate");
    }

    fn feed(spec: FeedSpec, cycle: Option<std::time::Duration>, rate: Option<u32>) -> Feed {
        Feed {
            spec,
            shard: crate::config::ShardName::default_shard(),
            channel_id: 4,
            source_id: dz_publisher_lowering::SourceId::new(41).expect("assigned"),
            group: std::net::Ipv4Addr::new(233, 252, 0, 4),
            mktdata_port: 30011,
            refdata_port: 30012,
            snapshot_port: Some(30013),
            snapshot_cycle: cycle,
            snapshot_rate: rate.and_then(NonZeroU32::new),
            send_buffer_bytes: None,
            heartbeat_interval: std::time::Duration::from_secs(1),
            definition_cycle: std::time::Duration::from_secs(30),
            manifest_cadence: std::time::Duration::from_secs(1),
            idle_guard: std::time::Duration::from_secs(60),
        }
    }

    /// At 800 a second a 15 s cycle carries 12,000 datagrams: 27 orders
    /// each on market-by-order, 37 levels on market-by-price. A feed with no
    /// cycle has no capacity to state.
    ///
    /// **The revert:** state every feed's capacity in levels. The order
    /// feed's line reads 444,000.
    #[test]
    fn the_startup_line_states_what_the_rate_carries_in_the_cycle() {
        let cycle = Some(std::time::Duration::from_secs(15));
        let orders = capacity_line(&feed(FeedSpec::MarketByOrder, cycle, None)).expect("a cycle");
        assert!(orders.contains("`market-by-order`"), "{orders}");
        assert!(orders.contains("`snapshot_rate` 800"), "{orders}");
        assert!(
            orders.contains("at most 12000 snapshot datagrams"),
            "{orders}"
        );
        assert!(orders.contains("about 324000 orders"), "{orders}");

        let levels =
            capacity_line(&feed(FeedSpec::MarketByPrice, cycle, Some(400))).expect("a cycle");
        assert!(
            levels.contains("at most 6000 snapshot datagrams"),
            "{levels}"
        );
        assert!(levels.contains("about 222000 levels"), "{levels}");

        assert_eq!(
            capacity_line(&feed(FeedSpec::MarketByOrder, None, None)),
            None
        );
    }

    /// A live tick is longer than [`TICK`]: the next starts one `TICK` after
    /// the last body ended. Spending all it holds at every reading, on ticks
    /// of 11, 12 and 13 ms and on a mix of them, a channel at 800 sends its
    /// rate, within a datagram; on ticks of 10 ms it never holds more than 8;
    /// and after a 100 ms stall it holds two ticks' worth, not ten.
    ///
    /// **The revert:** cap what is held at one tick's worth. A channel on
    /// 12 ms ticks sends 8 per tick, 667 a second, and a cycle its rate
    /// carries exactly laps 20% late.
    #[test]
    fn a_long_tick_loses_no_rate_and_a_stall_earns_at_most_two_ticks() {
        let mut steps = XorShift(0x5DEE_CE66_D1CE_4E5B);
        for step in [Some(11), Some(12), Some(13), None] {
            let mut pacer = pacer(800);
            let mut now_ns = 0u64;
            let mut sent = 0u64;
            let _ = pacer.allowance(now_ns);
            pacer.spend(8);
            for _ in 0..10_000 {
                now_ns += step.unwrap_or_else(|| 10 + steps.next() % 4) * MS;
                let allowed = pacer.allowance(now_ns);
                assert!(allowed <= 16, "{step:?}: allowed {allowed}");
                pacer.spend(allowed);
                sent += allowed as u64;
            }
            let owed = 800 * now_ns / NANOS_PER_SECOND;
            assert!(
                owed - sent <= 1,
                "{step:?}: sent {sent} of {owed} over {now_ns} ns"
            );
        }

        let mut on_time = pacer(800);
        for tick in 0..100u64 {
            let allowed = on_time.allowance(tick * 10 * MS);
            assert!(allowed <= 8, "on 10 ms ticks: {allowed}");
            on_time.spend(allowed.min(3));
        }
        let mut stalled = pacer(800);
        let _ = stalled.allowance(0);
        assert_eq!(stalled.allowance(100 * MS), 16, "a stall earns two ticks");
        assert_eq!(
            stalled.allowance(100 * MS),
            16,
            "a second reading in the same tick keeps it"
        );
    }

    /// At 10 a second a tick's share is a tenth of a datagram. The pacer
    /// keeps the fraction, so one datagram leaves every 100 ms.
    ///
    /// **The revert:** credit whole datagrams per reading and drop the rest
    /// of the time. Each 10 ms tick credits 0, and nothing leaves after the
    /// first.
    #[test]
    fn a_rate_below_one_per_tick_still_makes_progress() {
        let mut pacer = pacer(10);
        assert_eq!(pacer.burst(), 1);
        let mut sent_at = Vec::new();
        for tick in 0..100u64 {
            let now_ns = tick * 10 * MS;
            let allowed = pacer.allowance(now_ns);
            pacer.spend(allowed);
            if allowed > 0 {
                assert_eq!(allowed, 1);
                sent_at.push(now_ns / MS);
            }
        }
        assert_eq!(
            sent_at,
            [0, 100, 200, 300, 400, 500, 600, 700, 800, 900],
            "one datagram every 100 ms"
        );
    }
}
