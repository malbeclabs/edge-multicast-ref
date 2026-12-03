//! How fast one connection drains a backlog.
//!
//! `#[ignore]`, because it writes a gigabyte and only means something in a
//! release build. Run it by hand:
//!
//! ```text
//! cargo test --release -p dz-ingress-filetail --test throughput -- --ignored --nocapture
//! ```

mod common;

use std::io::Write;
use std::time::Instant;

use dz_ingress_core::{Input, Received};

use common::{connect, Harness, Series, TestClock};

/// Lines in the backlog, split evenly across two files of the series.
const LINES: usize = 10_000_000;

/// Bytes per line, `\n` included.
const WIDTH: usize = 100;

/// The floor: about 16 times the 60,000 lines a second the motivating venue
/// writes across all of its series together.
const FLOOR_LINES_PER_SECOND: f64 = 1_000_000.0;

#[test]
#[ignore = "writes 1 GB; run with --release -- --ignored"]
fn drains_at_least_a_million_lines_a_second() {
    let series = Series::new();
    let mut line = [b'x'; WIDTH];
    line[WIDTH - 1] = b'\n';
    let block: Vec<u8> = line.repeat(10_000);
    for name in ["20261203/14", "20261203/15"] {
        series.append(name, b"");
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(series.file(name))
            .expect("opens");
        for _ in 0..LINES / 2 / 10_000 {
            file.write_all(&block).expect("writes");
        }
    }

    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(
        &clock,
        &format!(
            "start = \"offset\"\nstart_file = \"{}\"\nstart_byte = 0\nat_end = \"stop\"\n\
             jump_after = \"off\"",
            series.file("20261203/14").display()
        ),
    );
    connect(&mut harness, &mut input).expect("connects");

    let started = Instant::now();
    let mut lines = 0usize;
    let mut bytes = 0usize;
    loop {
        let received = harness.block_on(async {
            match input.recv(None).await {
                Ok(Received::Payload { bytes, .. }) => Some(bytes.len()),
                Ok(other) => panic!("expected the backlog, got {other:?}"),
                Err(_) => None,
            }
        });
        let Some(len) = received else { break };
        lines += 1;
        bytes += len + 1;
    }
    let seconds = started.elapsed().as_secs_f64();
    let lines_per_second = lines as f64 / seconds;
    let bytes_per_second = bytes as f64 / seconds;
    println!(
        "{lines} lines, {bytes} bytes in {seconds:.3} s: {lines_per_second:.0} lines/s, \
         {:.0} MB/s",
        bytes_per_second / 1e6
    );
    assert_eq!(lines, LINES);
    assert_eq!(input.stats().read().rotations, 1);
    assert!(
        lines_per_second >= FLOOR_LINES_PER_SECOND,
        "{lines_per_second:.0} lines/s is below the floor of {FLOOR_LINES_PER_SECOND:.0}"
    );
}
