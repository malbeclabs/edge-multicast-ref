//! One file that does not rotate: where a connection starts, what it
//! receives, and how it ends.

mod common;

use std::io::Write;
use std::sync::Arc;
use std::time::Duration;

use dz_adapter_core::DisconnectReason;
use dz_ingress_core::{Clock, ConnectFailureReason, IngressError, Input, UpstreamMessage};
use dz_ingress_filetail::{FileTailConfig, FileTailInput};

use common::{
    connect, next_line, recv, recv_stamped, shutdown, truncate, Got, Harness, Series, TestClock,
};

const FILE: &str = "20261203/14";

fn assert_unresolved(result: Result<(), IngressError>, words: &[&str]) {
    match result {
        Err(IngressError::Connect {
            reason: ConnectFailureReason::Unresolved,
            detail,
        }) => {
            for word in words {
                assert!(detail.contains(word), "`{word}` missing from: {detail}");
            }
        }
        other => panic!("expected an unresolved connect, got {other:?}"),
    }
}

fn assert_remote_close(result: Result<Got, IngressError>, words: &[&str]) -> String {
    match result {
        Err(IngressError::Ended {
            reason: DisconnectReason::RemoteClose,
            detail,
        }) => {
            for word in words {
                assert!(detail.contains(word), "`{word}` missing from: {detail}");
            }
            detail
        }
        other => panic!("expected the connection to end, got {other:?}"),
    }
}

#[test]
fn start_end_attaches_at_the_next_line_boundary() {
    // A publisher that starts while the writer is mid-line must not hand the
    // adapter the back half of that line as if it were a record.
    let series = Series::new();
    series.append(FILE, b"one\ntw");
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(&clock, "start = \"end\"");
    connect(&mut harness, &mut input).expect("connects");

    series.append(FILE, b"o\nthree\n");
    assert_eq!(next_line(&mut harness, &mut input), "three");
}

#[test]
fn start_end_on_a_line_boundary_delivers_the_next_line_whole() {
    let series = Series::new();
    series.append(FILE, b"one\n");
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(&clock, "");
    connect(&mut harness, &mut input).expect("connects");

    series.append(FILE, b"two\n");
    assert_eq!(next_line(&mut harness, &mut input), "two");
}

#[test]
fn start_beginning_reads_the_newest_file_from_byte_zero() {
    let series = Series::new();
    series.append("20261203/13", b"older\n");
    series.append(FILE, b"one\ntwo\n");
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(&clock, "start = \"beginning\"");
    connect(&mut harness, &mut input).expect("connects");

    assert_eq!(next_line(&mut harness, &mut input), "one");
    assert_eq!(next_line(&mut harness, &mut input), "two");
}

#[test]
fn start_offset_inside_a_line_moves_to_the_next_line_start() {
    let series = Series::new();
    series.append(FILE, b"one\ntwo\nthree\n");
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let path = series.file(FILE);

    // Byte 5 is inside `two`.
    let extra = format!(
        "start = \"offset\"\nstart_file = \"{}\"\nstart_byte = 5",
        path.display()
    );
    let mut input = series.input(&clock, &extra);
    connect(&mut harness, &mut input).expect("connects");
    assert_eq!(next_line(&mut harness, &mut input), "three");

    // Byte 4 is the start of `two`, so nothing is passed over.
    let extra = format!(
        "start = \"offset\"\nstart_file = \"{}\"\nstart_byte = 4",
        path.display()
    );
    let mut input = series.input(&clock, &extra);
    connect(&mut harness, &mut input).expect("connects");
    assert_eq!(next_line(&mut harness, &mut input), "two");
}

#[test]
fn start_offset_past_the_end_is_unresolved_and_retried() {
    let series = Series::new();
    series.append(FILE, b"one\n");
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let extra = format!(
        "start = \"offset\"\nstart_file = \"{}\"\nstart_byte = 5",
        series.file(FILE).display()
    );
    let mut input = series.input(&clock, &extra);
    assert_unresolved(
        connect(&mut harness, &mut input),
        &["start_byte 5", "4 bytes"],
    );

    // The writer catches up, and the same input connects. Byte 5 is inside
    // `two`, so the first line delivered is the one after it.
    series.append(FILE, b"two\nthree\n");
    connect(&mut harness, &mut input).expect("connects once the byte exists");
    assert_eq!(next_line(&mut harness, &mut input), "three");
}

#[test]
fn a_missing_root_is_unresolved_and_the_same_input_connects_once_the_file_exists() {
    // A writer that starts after the publisher must be picked up at the next
    // attempt, not need a restart.
    let series = Series::new();
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(&clock, "start = \"beginning\"");
    let root = series.root().display().to_string();
    assert_unresolved(connect(&mut harness, &mut input), &[&root]);

    std::fs::create_dir_all(series.root()).expect("the root");
    assert_unresolved(connect(&mut harness, &mut input), &["no file under", &root]);

    series.append(FILE, b"first\n");
    connect(&mut harness, &mut input).expect("connects once the file exists");
    assert_eq!(next_line(&mut harness, &mut input), "first");
}

#[test]
fn a_file_truncated_below_the_cursor_ends_and_the_next_connect_reads_from_byte_zero() {
    let series = Series::new();
    series.append(FILE, b"a\nb\n");
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(&clock, "start = \"beginning\"");
    connect(&mut harness, &mut input).expect("connects");
    assert_eq!(next_line(&mut harness, &mut input), "a");
    assert_eq!(next_line(&mut harness, &mut input), "b");

    truncate(&series.file(FILE), 0);
    series.append(FILE, b"c\n");
    assert_remote_close(recv(&mut harness, &mut input, None), &[FILE, "truncated"]);
    shutdown(&mut harness, &mut input);

    // The writer has passed the old cursor again by the time the next connect
    // runs, so the file's size alone no longer shows the truncation. The
    // restart the ending recorded is what still reads it from byte 0.
    series.append(FILE, b"dd\neee\n");
    connect(&mut harness, &mut input).expect("reconnects");
    assert_eq!(next_line(&mut harness, &mut input), "c");
    assert_eq!(next_line(&mut harness, &mut input), "dd");
}

#[test]
fn the_file_removed_with_no_newer_file_ends_the_connection() {
    let series = Series::new();
    series.append(FILE, b"a\n");
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(&clock, "start = \"beginning\"");
    connect(&mut harness, &mut input).expect("connects");
    assert_eq!(next_line(&mut harness, &mut input), "a");

    std::fs::remove_file(series.file(FILE)).expect("removed");
    assert_remote_close(recv(&mut harness, &mut input, None), &[FILE, "removed"]);
    shutdown(&mut harness, &mut input);
    assert_unresolved(connect(&mut harness, &mut input), &[FILE, "gone"]);
}

#[test]
fn a_quiet_file_answers_liveness_each_second_and_a_shorter_budget_idle() {
    // With no idle guard the budget is `None`, and a transport that neither
    // delivers nor says it is alive would hold the driver inside one receive
    // for the life of the connection.
    let series = Series::new();
    series.append(FILE, b"a\n");
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(&clock, "");
    connect(&mut harness, &mut input).expect("connects");

    let started = clock.steady_ns_now();
    assert_eq!(
        recv(&mut harness, &mut input, None).ok(),
        Some(Got::Liveness)
    );
    assert_eq!(clock.steady_ns_now() - started, 1_000_000_000);
    assert_eq!(
        recv(&mut harness, &mut input, None).ok(),
        Some(Got::Liveness)
    );
    assert_eq!(clock.steady_ns_now() - started, 2_000_000_000);

    let before = clock.steady_ns_now();
    assert_eq!(
        recv(&mut harness, &mut input, Some(Duration::from_millis(250))).ok(),
        Some(Got::Idle)
    );
    assert_eq!(clock.steady_ns_now() - before, 250_000_000);
}

#[test]
fn at_end_stop_delivers_every_line_then_ends_and_refuses_to_reconnect() {
    let series = Series::new();
    series.append(FILE, b"one\ntwo\npartial");
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(&clock, "start = \"beginning\"\nat_end = \"stop\"");
    connect(&mut harness, &mut input).expect("connects");
    assert_eq!(next_line(&mut harness, &mut input), "one");
    assert_eq!(next_line(&mut harness, &mut input), "two");
    assert_remote_close(
        recv(&mut harness, &mut input, None),
        &["read to the end", FILE],
    );
    assert_eq!(
        input.stats().read().abandoned_bytes,
        7,
        "`partial` was never finished"
    );
    shutdown(&mut harness, &mut input);

    match connect(&mut harness, &mut input) {
        Err(IngressError::Fatal { detail }) => assert!(detail.contains("does not reconnect")),
        other => panic!("expected a fatal connect, got {other:?}"),
    }
}

#[test]
fn send_is_fatal_naming_the_connection() {
    let series = Series::new();
    series.append(FILE, b"a\n");
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(&clock, "");
    connect(&mut harness, &mut input).expect("connects");
    match harness.block_on(input.send(UpstreamMessage::Text("subscribe"))) {
        Err(IngressError::Fatal { detail }) => {
            assert!(detail.contains("book-a"), "{detail}");
            assert!(detail.contains("carries nothing upstream"), "{detail}");
        }
        other => panic!("expected a fatal send, got {other:?}"),
    }
}

#[test]
fn lines_of_one_read_share_its_stamp_and_a_line_another_read_completes_carries_that_one() {
    // The stamp is when the line reached this process, which is the read that
    // brought its `\n`, not the read that brought its first byte.
    let series = Series::new();
    series.append(FILE, b"one\ntwo\nthr");
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(&clock, "start = \"beginning\"");
    connect(&mut harness, &mut input).expect("connects");

    let (one, first_stamp) = recv_stamped(&mut harness, &mut input);
    let (two, second_stamp) = recv_stamped(&mut harness, &mut input);
    assert_eq!((one.as_str(), two.as_str()), ("one", "two"));
    assert!(first_stamp.is_some());
    assert_eq!(first_stamp, second_stamp, "one read, one stamp");

    series.append(FILE, b"ee\n");
    let (three, third_stamp) = recv_stamped(&mut harness, &mut input);
    assert_eq!(three, "three");
    assert!(
        third_stamp > first_stamp,
        "the line `thr` began in the first read carries the read that finished it"
    );
}

#[test]
fn a_fixed_file_with_no_field_connects_and_delivers_its_lines() {
    // A `path` with no field is one file whose directory is the root. Taking
    // the file name into the root would list the file as a directory, and
    // the series would never connect.
    let series = Series::new();
    let path = series.dir.path().join("current.log");
    std::fs::write(&path, b"one\n").expect("written");
    let config: FileTailConfig = toml::from_str(&format!(
        "path = \"{}\"\nstart = \"beginning\"",
        path.display()
    ))
    .expect("the table parses");
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = FileTailInput::new(
        common::CONNECTION,
        &config,
        Arc::clone(&clock) as Arc<dyn Clock>,
    )
    .expect("the table is valid");
    connect(&mut harness, &mut input).expect("connects");
    assert_eq!(next_line(&mut harness, &mut input), "one");

    std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .and_then(|mut file| file.write_all(b"two\n"))
        .expect("appended");
    assert_eq!(next_line(&mut harness, &mut input), "two");
}
