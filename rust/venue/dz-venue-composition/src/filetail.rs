//! Every `ingress = "filetail"` block, built from the document with no venue
//! code.
//!
//! A file-tail block has no keys of the venue's: its `[source.upstream]`
//! table is the transport's own, and the adapter tells two series apart by
//! the block's name. So the inputs can be built here, and a venue registers
//! them in three lines:
//!
//! ```ignore
//! registry.with("a-venue", |cx| {
//!     let tails = dz_venue_composition::filetail::open(cx)?;
//!     Ok(Venue::new(Box::new(VenueAdapter::new(cx)?), tails.inputs)
//!         .with_collectors(vec![tails.collector]))
//! })
//! ```
//!
//! Behind the `filetail` feature, because a transport is linked exactly when
//! its crate is, and a publisher that tails no files must not link this one.
//! A venue mixing file-tail blocks with others builds the others itself and
//! appends them; the runtime already holds the built names to the document's.

use std::sync::Arc;

use dz_adapter_core::ConnectionId;
use dz_ingress_core::{Clock, Input, Kind, TokioClock};
use dz_ingress_filetail::{FileTailConfig, FileTailInput, FileTailStats};
use prometheus::core::{Collector, Desc};
use prometheus::proto::{Counter, Gauge, LabelPair, Metric, MetricFamily, MetricType};

use crate::context::AdapterContext;
use crate::registry::AdapterInitError;

/// What [`open`] builds.
pub struct FileTailInputs {
    /// One input per enabled file-tail block, in document order.
    pub inputs: Vec<Box<dyn Input>>,
    /// The `dz_ingress_filetail_*` series of all of them.
    pub collector: Box<dyn Collector>,
}

impl std::fmt::Debug for FileTailInputs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileTailInputs")
            .field(
                "inputs",
                &self
                    .inputs
                    .iter()
                    .map(|input| input.connection().as_str())
                    .collect::<Vec<_>>(),
            )
            .finish_non_exhaustive()
    }
}

/// Builds one [`FileTailInput`] per enabled `[[source]]` block whose
/// `ingress` is `filetail`, with that block's name as its
/// [`ConnectionId`], and a collector over all of them.
///
/// # Errors
///
/// As an [`AdapterInitError`] naming the block: a `[source.upstream]` table
/// that does not deserialize (the message names the key), one the transport
/// refuses, two blocks tailing one file series, and `[ingress] kind =
/// "filetail"` with no `[[source]]` block at all.
pub fn open(cx: &AdapterContext<'_>) -> Result<FileTailInputs, AdapterInitError> {
    if cx.ingress_kind() == Some(Kind::FileTail) {
        return Err(
            "`[ingress] kind = \"filetail\"` declares no `[[source]]` block; a file \
                    series is always a `[[source]]` block with `ingress = \"filetail\"` and its \
                    own `[source.upstream] path`"
                .into(),
        );
    }
    let clock: Arc<dyn Clock> = Arc::new(TokioClock::new());
    let mut inputs: Vec<Box<dyn Input>> = Vec::new();
    let mut stats = Vec::new();
    let mut paths: Vec<(ConnectionId, String)> = Vec::new();
    for block in cx
        .sources()
        .iter()
        .filter(|block| block.kind == Kind::FileTail)
    {
        let name = block.connection;
        let config: FileTailConfig = block
            .upstream
            .clone()
            .try_into()
            .map_err(|error| format!("`[[source]] \"{name}\"` `[source.upstream]`: {error}"))?;
        if let Some((first, _)) = paths.iter().find(|(_, path)| *path == config.path) {
            // The copy-paste failure: two connections delivering every line
            // twice, which an adapter joining series cannot tell from data.
            return Err(format!(
                "`[[source]] \"{first}\"` and `\"{name}\"` tail one file series ({}); give each \
                 block its own `path`",
                config.path
            )
            .into());
        }
        let input = FileTailInput::new(name, &config, Arc::clone(&clock))
            .map_err(|error| format!("`[[source]] \"{name}\"`: {error}"))?;
        paths.push((name, config.path.clone()));
        stats.push((name, input.stats()));
        inputs.push(Box::new(input));
    }
    Ok(FileTailInputs {
        inputs,
        collector: Box::new(FileTailCollector::new(stats)),
    })
}

/// One series: its name, its help, whether it is a gauge, and how to read
/// it.
struct Series {
    name: &'static str,
    help: &'static str,
    gauge: bool,
    read: fn(&dz_ingress_filetail::FileTailCounts) -> u64,
}

/// The eleven series, in the design's order.
const SERIES: [Series; 11] = [
    Series {
        name: "dz_ingress_filetail_bytes_read_total",
        help: "Bytes read from files, delimiters, empty lines and skipped bytes included.",
        gauge: false,
        read: |c| c.bytes_read,
    },
    Series {
        name: "dz_ingress_filetail_lines_total",
        help: "Whole lines delivered.",
        gauge: false,
        read: |c| c.lines,
    },
    Series {
        name: "dz_ingress_filetail_rotations_total",
        help: "Moves to the next file in key order.",
        gauge: false,
        read: |c| c.rotations,
    },
    Series {
        name: "dz_ingress_filetail_late_lines_total",
        help: "Lines read from a file rotated away from, during its grace.",
        gauge: false,
        read: |c| c.late_lines,
    },
    Series {
        name: "dz_ingress_filetail_abandoned_bytes_total",
        help: "Bytes left unread in a file closed at the end of its grace, or at the end of a \
               stopped series.",
        gauge: false,
        read: |c| c.abandoned_bytes,
    },
    Series {
        name: "dz_ingress_filetail_jumps_total",
        help: "Jumps to the live edge after a stall.",
        gauge: false,
        read: |c| c.jumps,
    },
    Series {
        name: "dz_ingress_filetail_skipped_bytes_total",
        help: "Bytes a jump passed over.",
        gauge: false,
        read: |c| c.skipped_bytes,
    },
    Series {
        name: "dz_ingress_filetail_oversize_lines_total",
        help: "Lines dropped as longer than max_line_bytes.",
        gauge: false,
        read: |c| c.oversize_lines,
    },
    Series {
        name: "dz_ingress_filetail_slow_reads_total",
        help: "Reads that took longer than 1 ms.",
        gauge: false,
        read: |c| c.slow_reads,
    },
    Series {
        name: "dz_ingress_filetail_lag_bytes",
        help: "Bytes written and not yet read, as of the last rescan.",
        gauge: true,
        read: |c| c.lag_bytes,
    },
    Series {
        name: "dz_ingress_filetail_lag_files",
        help: "Matching files newer than the one being read, as of the last rescan.",
        gauge: true,
        read: |c| c.lag_files,
    },
];

/// The `dz_ingress_filetail_*` families, read from each input's counters at
/// scrape time.
///
/// One label, `connection`, and every series pre-created at 0 for every
/// file-tail block, so an alert on a series that never moved has a series to
/// fire on. `venue` and `source_id` are not labels of its own: the venue
/// registry adds them as constant labels, and refuses a collector that
/// carries either.
pub struct FileTailCollector {
    descs: Vec<Desc>,
    inputs: Vec<(ConnectionId, FileTailStats)>,
}

impl FileTailCollector {
    /// A collector over these connections' counters.
    ///
    /// # Panics
    ///
    /// Never for the fixed names and label here, which are valid metric
    /// names; `Desc::new` refuses only invalid ones.
    #[must_use]
    pub fn new(inputs: Vec<(ConnectionId, FileTailStats)>) -> Self {
        let descs = SERIES
            .iter()
            .map(|series| {
                Desc::new(
                    series.name.to_string(),
                    series.help.to_string(),
                    vec!["connection".to_string()],
                    std::collections::HashMap::new(),
                )
                .expect("a valid metric name and label")
            })
            .collect();
        Self { descs, inputs }
    }
}

impl std::fmt::Debug for FileTailCollector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileTailCollector")
            .field(
                "connections",
                &self
                    .inputs
                    .iter()
                    .map(|(connection, _)| connection.as_str())
                    .collect::<Vec<_>>(),
            )
            .finish()
    }
}

impl Collector for FileTailCollector {
    fn desc(&self) -> Vec<&Desc> {
        self.descs.iter().collect()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let counts: Vec<_> = self
            .inputs
            .iter()
            .map(|(connection, stats)| (connection.as_str(), stats.read()))
            .collect();
        SERIES
            .iter()
            .map(|series| {
                let metrics = counts
                    .iter()
                    .map(|(connection, counts)| {
                        let mut label = LabelPair::default();
                        label.set_name("connection".to_string());
                        label.set_value((*connection).to_string());
                        let mut metric = Metric::default();
                        metric.set_label(vec![label]);
                        // As `f64`, which is what the exposition carries; a
                        // count past 2^53 loses its low bits, which no
                        // dashboard reads.
                        #[allow(clippy::cast_precision_loss)]
                        let value = (series.read)(counts) as f64;
                        if series.gauge {
                            let mut gauge = Gauge::default();
                            gauge.set_value(value);
                            metric.set_gauge(gauge);
                        } else {
                            let mut counter = Counter::default();
                            counter.set_value(value);
                            metric.set_counter(counter);
                        }
                        metric
                    })
                    .collect();
                let mut family = MetricFamily::default();
                family.set_name(series.name.to_string());
                family.set_help(series.help.to_string());
                family.set_field_type(if series.gauge {
                    MetricType::GAUGE
                } else {
                    MetricType::COUNTER
                });
                family.set_metric(metrics);
                family
            })
            .collect()
    }
}
