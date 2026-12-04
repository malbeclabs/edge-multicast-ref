//! Write recorded payloads, one record each: a directory of files, or one
//! upstream object holding several connections.
//!
//! What a source process in another language would send, written by this one so
//! that an offline run has something to replay. The values are the
//! cross-language golden vector's, so a subscriber's output can be read against
//! `testdata/golden/manifest.json`.
//!
//! ```text
//! write_records [--symbol S]... --dir <dir>
//! write_records --object <path> --connection <name>=<S>,<S>... [--connection ...]
//! ```
//!
//! With `--object`, each `--connection` names a connection and the symbols it
//! carries, and the records of every connection are written into one upstream
//! object, interleaved by receive stamp, as a recorder that read them live
//! would have written them.

use std::path::PathBuf;

use dz_adapter_core::{Aggressor, Event, InstrumentRef, Scalar, SideUpdate, TradeFlags};
use dz_adapter_uds::RecordWriter;
use dz_recorder_core::RecvTsKind;
use dz_recorder_upstream::{UpstreamConnection, UpstreamSegmentWriter};

/// The first receive stamp an object's records carry.
const FIRST_STAMP_NS: u64 = 1_700_000_000_000_000_000;

/// How far apart two consecutive records of an object are stamped: one
/// millisecond, so a few records fall between two of the replay's ticks.
const STAMP_STEP_NS: u64 = 1_000_000;

fn arg(name: &str) -> Option<String> {
    args(name).into_iter().next()
}

/// Every value given for a flag, in the order they were written.
///
/// `--symbol` is repeatable because a publisher carrying several shards needs a
/// recording that names more than one instrument, and one file per symbol would
/// make the replay's name order — which is its receive order — depend on how a
/// script happened to interleave two invocations.
fn args(name: &str) -> Vec<String> {
    let mut found = Vec::new();
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        if a == name {
            if let Some(value) = args.next() {
                found.push(value);
            }
        }
    }
    found
}

/// One record's bytes per event, for `symbol`. A refused event is named and
/// costs that record, not the whole recording: what a recorder does with one is
/// count it and keep going.
fn records(writer: &mut RecordWriter, symbol: &str, events: &[Event<'_>]) -> Vec<Vec<u8>> {
    events
        .iter()
        .filter_map(|event| {
            let mut bytes = Vec::new();
            match writer.write(symbol, event, &mut bytes) {
                Ok(()) => Some(bytes),
                Err(refused) => {
                    eprintln!("dz-adapter-uds: {refused}");
                    None
                }
            }
        })
        .collect()
}

/// Every connection's records in one upstream object.
///
/// Connection `c` of `n`'s `i`-th record is stamped `FIRST_STAMP_NS + (i * n +
/// c) * STAMP_STEP_NS`, and the records are written in stamp order, so the
/// connections interleave and no two records share a stamp.
fn write_object(path: &PathBuf, connections: &[(String, Vec<Vec<u8>>)]) -> std::io::Result<()> {
    let header: Vec<UpstreamConnection> = connections
        .iter()
        .map(|(name, _)| UpstreamConnection::new(name.clone(), RecvTsKind::ApplicationFallback))
        .collect();
    let encode = |e: dz_recorder_core::SinkError| std::io::Error::other(e.to_string());
    let mut object = UpstreamSegmentWriter::open(Vec::new(), &header).map_err(encode)?;
    let n = connections.len() as u64;
    let mut stamped: Vec<(u64, u16, &[u8])> = Vec::new();
    for (c, (_, records)) in connections.iter().enumerate() {
        let index = u16::try_from(c).map_err(std::io::Error::other)?;
        for (i, bytes) in records.iter().enumerate() {
            let stamp = FIRST_STAMP_NS + (i as u64 * n + c as u64) * STAMP_STEP_NS;
            stamped.push((stamp, index, bytes));
        }
    }
    stamped.sort_by_key(|(stamp, _, _)| *stamp);
    for (stamp, index, bytes) in &stamped {
        object
            .write_message(*index, *stamp, bytes)
            .map_err(encode)?;
    }
    std::fs::write(path, object.finish().map_err(encode)?)?;
    for (name, records) in connections {
        println!("{} ({} records) on `{name}`", path.display(), records.len());
    }
    Ok(())
}

fn main() -> std::io::Result<()> {
    let mut symbols = args("--symbol");
    if symbols.is_empty() {
        symbols.push("REPLAY-1".to_string());
    }
    let dir = PathBuf::from(arg("--dir").unwrap_or_else(|| ".".to_string()));
    std::fs::create_dir_all(&dir)?;

    // The handle is a placeholder: a record names the instrument by symbol, and
    // the reader resolves it against what its own runtime admitted. This value
    // is never encoded.
    let instrument = InstrumentRef::from_admission(0);

    let events = [
        Event::Quote {
            instrument,
            source_ts_ns: 1_700_000_000_000_000_000,
            bid: SideUpdate::Present {
                px: Scalar::text("999.95"),
                qty: Scalar::text("125.00"),
                source_count: Some(3),
            },
            ask: SideUpdate::Present {
                px: Scalar::text("1000.05"),
                qty: Scalar::text("72.50"),
                source_count: Some(4),
            },
            venue_update_id: None,
        },
        Event::Trade {
            instrument,
            source_ts_ns: 1_700_000_000_000_000_001,
            px: Scalar::text("1000.00"),
            qty: Scalar::text("5.00"),
            aggressor: Aggressor::Buy,
            trade_id: Some(987_654_321),
            cumulative_volume: Some(Scalar::text("10000.00")),
            flags: TradeFlags {
                sweep: true,
                ..TradeFlags::NONE
            },
            liquidation: None,
        },
        Event::Quote {
            instrument,
            source_ts_ns: 1_700_000_000_000_000_002,
            bid: SideUpdate::Gone,
            ask: SideUpdate::Present {
                px: Scalar::text("1000.05"),
                qty: Scalar::text("72.50"),
                source_count: None,
            },
            venue_update_id: None,
        },
    ];

    // Every symbol carries the same three events, so that what a subscriber
    // reads on one channel instance can be read against what another read on
    // its own: a difference between two outputs is then the publisher's
    // partitioning and not the recording's.
    let mut writer = RecordWriter::new();

    if let Some(object) = arg("--object") {
        let mut connections: Vec<(String, Vec<Vec<u8>>)> = Vec::new();
        for spec in args("--connection") {
            let (name, symbols) = spec.split_once('=').ok_or_else(|| {
                std::io::Error::other(format!(
                    "--connection {spec}: write it as <name>=<symbol>,<symbol>"
                ))
            })?;
            let records = symbols
                .split(',')
                .filter(|symbol| !symbol.is_empty())
                .flat_map(|symbol| records(&mut writer, symbol, &events))
                .collect();
            connections.push((name.to_owned(), records));
        }
        if connections.is_empty() {
            return Err(std::io::Error::other(
                "--object needs at least one --connection <name>=<symbol>,<symbol>",
            ));
        }
        return write_object(&PathBuf::from(object), &connections);
    }

    let mut n = 0;
    for symbol in &symbols {
        for event in &events {
            let mut bytes = Vec::new();
            // A refusal names the event and costs that record, not the whole
            // recording: what a recorder does with one is count it and keep
            // going. **And it writes no file.** `write` appends nothing when it
            // refuses, so writing the buffer anyway would leave a zero-length
            // `.record` that a reader cannot decode — a refusal that cost the
            // replay rather than the record.
            if let Err(refused) = writer.write(symbol, event, &mut bytes) {
                eprintln!("dz-adapter-uds: {refused}");
                continue;
            }
            // Zero-padded, because a replay reads its directory in name order
            // and `10` sorts before `9`. A refused event leaves a gap in the
            // numbering, which costs nothing: the order is what the names carry
            // and a reader takes the files that exist.
            let path = dir.join(format!("{n:04}.record"));
            std::fs::write(&path, &bytes)?;
            println!("{} ({} bytes) {symbol}", path.display(), bytes.len());
            n += 1;
        }
    }
    Ok(())
}
