//! How many snapshot datagrams one channel may send now.
//!
//! # Why a snapshot is paced at all
//!
//! The rotation paces *between* instruments, one capture per tick at most
//! (see [`crate::rotation`]). It says nothing about the size of one capture.
//! A level snapshot is a few datagrams, and an order snapshot of a deep book
//! is hundreds: 10,000 orders are 371 datagrams, about 450 KB. Sent back to
//! back they are a line-rate burst from one sender, a buffer on the path
//! drops part of it, the group arrives short, and a subscriber that is
//! cold-starting waits a whole cycle for the next one. So a captured snapshot
//! is held in its channel's slot and sent over as many ticks as its rate
//! needs (design, Part 3, Decision 12).
//!
//! # A debt on the clock, capped at one tick
//!
//! [`SnapshotPacer`] accrues `rate x elapsed` and caps what it holds at one
//! tick's worth, `B = max(1, ceil(rate x TICK))`, which is 8 at the default
//! rate. Over any window `W`, a channel then sends at most `B + rate x W`
//! snapshot datagrams. It reads the clock rather than counting ticks, for the
//! reason the rotation does: a late tick does not shift the schedule, and the
//! cap stops it doubling up.
//!
//! The pacer starts full, so a snapshot of at most `B` datagrams leaves in the
//! tick that captured it, byte for byte as it did before pacing existed. At
//! the default that is every level snapshot up to about 300 levels.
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

/// Thousandths of a datagram, so a rate below one datagram per tick keeps
/// the fraction it accrued instead of rounding it away each tick.
const MILLI: u64 = 1_000;

const NANOS_PER_SECOND: u64 = 1_000_000_000;

/// One channel's snapshot allowance: how many datagrams it may send now.
#[derive(Debug, Clone)]
pub struct SnapshotPacer {
    rate_per_s: u64,
    /// One tick's worth, and the most the pacer ever holds.
    burst: usize,
    /// What may be sent now, in thousandths of a datagram.
    allowance_milli: u64,
    /// The reading up to which time has been credited. `None` before the
    /// first reading, which credits nothing: the pacer starts full.
    last_ns: Option<u64>,
}

impl SnapshotPacer {
    /// A pacer for `rate` datagrams per second, holding one tick's worth.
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
            allowance_milli: burst as u64 * MILLI,
            last_ns: None,
        }
    }

    /// The rate this pacer was built with, in datagrams per second.
    #[must_use]
    pub const fn rate_per_s(&self) -> u64 {
        self.rate_per_s
    }

    /// The most this pacer allows at once: one tick's worth, at least one.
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
    pub fn allowance(&mut self, now_ns: u64) -> usize {
        let cap = self.burst as u64 * MILLI;
        let Some(last) = self.last_ns else {
            self.last_ns = Some(now_ns);
            return self.whole();
        };
        let elapsed = now_ns.saturating_sub(last);
        let accrued = u128::from(elapsed) * u128::from(self.rate_per_s)
            / u128::from(NANOS_PER_SECOND / MILLI);
        let held = u128::from(self.allowance_milli) + accrued;
        if held >= u128::from(cap) {
            // Full: time beyond the cap is not owed to anyone.
            self.allowance_milli = cap;
            self.last_ns = Some(last.max(now_ns));
        } else {
            self.allowance_milli = u64::try_from(held).unwrap_or(cap);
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
    /// allowed.
    pub fn spend(&mut self, datagrams: usize) {
        let spent = (datagrams as u64).saturating_mul(MILLI);
        self.allowance_milli = self.allowance_milli.saturating_sub(spent);
    }

    fn whole(&self) -> usize {
        usize::try_from(self.allowance_milli / MILLI).unwrap_or(usize::MAX)
    }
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
    /// `8 + 800 x W`.
    ///
    /// **The revert:** drop the cap at `burst`. After a 50 ms step the pacer
    /// allows 40, which no window of one reading permits.
    #[test]
    fn a_channel_never_sends_more_than_its_rate_plus_one_burst() {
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
            sent.iter().any(|(_, n)| *n == 8),
            "the fixture must reach the cap"
        );

        // For each window ending at `j`, the worst start `i` is the one that
        // maximises `800 x t_i - 1e9 x sent before i`, tracked as a running
        // maximum, so every window is checked in one pass. In nanoseconds and
        // whole datagrams, scaled by 1e9: `1e9 x sent <= 8e9 + 800 x W_ns`.
        let scale = u128::from(NANOS_PER_SECOND);
        let mut before = 0u128;
        let mut best_start = i128::MIN;
        for (t, n) in &sent {
            let start = 800 * *t as i128 - (before * scale) as i128;
            best_start = best_start.max(start);
            before += n;
            let window = (before * scale) as i128 - 800 * *t as i128 + best_start;
            assert!(
                window <= (8 * scale) as i128,
                "a window ending at {t} ns sent more than 8 + 800 x W"
            );
        }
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
