//! Internal helpers for building `prometheus::Opts` / `HistogramOpts` that
//! always carry the `venue` constant label, and `source_id` either as a
//! constant label or, on the seven per-channel families, as a variable one.
//! Nothing outside this crate builds an `Opts` directly, which is what makes
//! it impossible for a publisher to emit a series that skips them.

use std::collections::HashMap;

use prometheus::{HistogramOpts, Opts};

/// The constant labels of every family that is not per channel: `venue`, and
/// `source_id` when the process stamps exactly one.
///
/// A process with several `Source ID`s gives these families no `source_id`. A
/// per-connection, per-port-role or per-process count is the sum of every
/// engine's traffic over one upstream stream and one set of sockets, and no
/// single `Source ID` describes it.
pub(crate) fn process_labels(venue: &str, source_ids: &[u16]) -> HashMap<String, String> {
    let mut labels = HashMap::with_capacity(2);
    labels.insert("venue".to_string(), venue.to_string());
    if let [source_id] = source_ids {
        labels.insert("source_id".to_string(), source_id.to_string());
    }
    labels
}

/// The constant labels of the seven per-channel families: `venue` alone.
///
/// They declare `source_id` as a variable label instead, set per series. The
/// prometheus crate merges constant and variable labels and sorts them before
/// encoding, so with one `Source ID` the series renders exactly as it did when
/// `source_id` was constant.
pub(crate) fn channel_labels(venue: &str) -> HashMap<String, String> {
    HashMap::from([("venue".to_string(), venue.to_string())])
}

pub(crate) fn opts(name: &str, help: &str, const_labels: &HashMap<String, String>) -> Opts {
    Opts::new(name, help).const_labels(const_labels.clone())
}

pub(crate) fn histogram_opts(
    name: &str,
    help: &str,
    const_labels: &HashMap<String, String>,
    buckets: &[f64],
) -> HistogramOpts {
    HistogramOpts::new(name, help)
        .const_labels(const_labels.clone())
        .buckets(buckets.to_vec())
}
