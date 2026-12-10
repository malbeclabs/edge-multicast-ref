//! A perp-stats event, built where a venue builds one: outside this crate.
//!
//! `PerpStats` is `#[non_exhaustive]`, which binds only outside the crate
//! that defines it. So this is the one place that shows a venue can build the
//! struct at all, through `fetched_at`, and lend it to an event.

use core::num::NonZeroU8;

use dz_adapter_core::{Event, EventSink, InstrumentRef, PerpStats, Scalar};

/// What the sink was handed, copied out of the borrowed struct.
#[derive(Debug, PartialEq, Eq)]
struct Seen {
    instrument: InstrumentRef,
    fetched_ts_ns: u64,
    funding_interval_hours: Option<NonZeroU8>,
    funding: Option<String>,
    mark_px: Option<String>,
}

#[derive(Default)]
struct Recording {
    seen: Vec<Seen>,
}

impl EventSink for Recording {
    fn upstream_message(&mut self, _message_type: &'static str) {}

    fn event(&mut self, event: Event<'_>) {
        let Event::PerpStats { instrument, stats } = event else {
            panic!("expected perp-stats, got {event:?}");
        };
        let text = |value: Option<Scalar<'_>>| {
            value.map(|scalar| match scalar {
                Scalar::Text(text) => text.to_string(),
                Scalar::Fixed { mantissa, exponent } => format!("{mantissa}e{exponent}"),
            })
        };
        self.seen.push(Seen {
            instrument,
            fetched_ts_ns: stats.fetched_ts_ns,
            funding_interval_hours: stats.funding_interval_hours,
            funding: text(stats.funding),
            mark_px: text(stats.mark_px),
        });
    }
}

#[test]
fn a_venue_outside_the_crate_builds_one_from_fetched_at() {
    // A struct literal does not compile here, and neither does `..` from
    // another value: `fetched_at` is the way in, and fields are set on it.
    let mut stats = PerpStats::fetched_at(1_700_000_000_000_000_013);
    stats.funding_interval_hours = NonZeroU8::new(1);
    stats.funding = Some(Scalar::text("0.0000125"));

    let instrument = InstrumentRef::from_admission(3);
    let mut sink = Recording::default();
    sink.event(Event::PerpStats {
        instrument,
        stats: &stats,
    });

    assert_eq!(
        sink.seen,
        vec![Seen {
            instrument,
            fetched_ts_ns: 1_700_000_000_000_000_013,
            funding_interval_hours: NonZeroU8::new(1),
            funding: Some("0.0000125".to_string()),
            mark_px: None,
        }]
    );
}
