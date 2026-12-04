//! The walk that finds the files of a series, and what happens when it
//! cannot read what it lists.

mod common;

use std::sync::Arc;

use dz_adapter_core::DisconnectReason;
use dz_ingress_core::{Clock, ConnectFailureReason, IngressError};
use dz_ingress_filetail::{FileTailConfig, FileTailInput};

use common::{
    connect, next_line, past_liveness, permissions_bind, shutdown, Chmod, Got, Harness, Series,
    TestClock,
};

/// A series named `part-{seq}.log` directly in the temporary directory.
fn seq_input(series: &Series, clock: &Arc<TestClock>, extra: &str) -> FileTailInput {
    let text = format!(
        "path = \"{}/part-{{seq}}.log\"\n{extra}",
        series.dir.path().display()
    );
    let config: FileTailConfig = toml::from_str(&text).expect("the table parses");
    let clock: Arc<dyn Clock> = Arc::clone(clock) as Arc<dyn Clock>;
    FileTailInput::new(common::CONNECTION, &config, clock).expect("the table is valid")
}

fn write(series: &Series, name: &str, bytes: &[u8]) {
    std::fs::write(series.dir.path().join(name), bytes).expect("written");
}

fn assert_ended(result: Result<Got, IngressError>, words: &[&str]) -> String {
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
fn a_directory_the_walk_cannot_read_ends_the_connection_and_is_not_rotated_past() {
    // Passing over a directory that cannot be listed would rotate to a newer
    // day's file, and the next walk lists only files newer than that one: the
    // files of the day skipped would never be read, and no ending would say
    // so.
    let series = Series::new();
    if !permissions_bind(&series) {
        return;
    }
    series.append("20261203/23", b"a\n");
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(&clock, "start = \"beginning\"");
    connect(&mut harness, &mut input).expect("connects");
    assert_eq!(next_line(&mut harness, &mut input), "a");

    series.append("20261204/0", b"b\n");
    series.append("20261205/0", b"c\n");
    let closed = Chmod::new(&series.file("20261204"), 0o000);
    assert_ended(
        past_liveness(&mut harness, &mut input, 5),
        &["20261204", "Permission denied"],
    );
    shutdown(&mut harness, &mut input);

    drop(closed);
    connect(&mut harness, &mut input).expect("reconnects");
    assert_eq!(next_line(&mut harness, &mut input), "b");
    assert_eq!(next_line(&mut harness, &mut input), "c");
}

#[test]
fn a_root_the_walk_cannot_read_does_not_spend_a_stopped_series() {
    // With `at_end = "stop"`, a walk that found nothing newer is the end of
    // the series. A walk that failed found nothing either, and taking it for
    // the end would refuse every later connect with a file still unread.
    let series = Series::new();
    if !permissions_bind(&series) {
        return;
    }
    series.append("20261203/14", b"a\n");
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(&clock, "start = \"beginning\"\nat_end = \"stop\"");
    connect(&mut harness, &mut input).expect("connects");
    assert_eq!(next_line(&mut harness, &mut input), "a");

    series.append("20261203/15", b"b\n");
    let closed = Chmod::new(&series.root(), 0o000);
    assert_ended(
        common::recv(&mut harness, &mut input, None),
        &["Permission denied"],
    );
    shutdown(&mut harness, &mut input);

    drop(closed);
    connect(&mut harness, &mut input).expect("the series is not spent");
    assert_eq!(next_line(&mut harness, &mut input), "b");
}

#[test]
fn a_second_name_for_the_current_files_place_ends_the_connection() {
    // `{seq}` takes leading zeros, so `part-9.log` and `part-09.log` are one
    // place in the series. The walk lists only files newer than the current
    // one, so a second name for its place would never be read, and nothing
    // would say so.
    let series = Series::new();
    write(&series, "part-9.log", b"a\n");
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = seq_input(&series, &clock, "start = \"beginning\"");
    connect(&mut harness, &mut input).expect("connects");
    assert_eq!(next_line(&mut harness, &mut input), "a");

    write(&series, "part-09.log", b"b\n");
    assert_ended(
        past_liveness(&mut harness, &mut input, 5),
        &["part-9.log", "part-09.log", "one place"],
    );
}

#[test]
fn two_names_for_one_newer_place_end_the_connection() {
    // Followed in name order, `part-09.log` would be read and `part-9.log`
    // never: once one is current, the other is not newer than it.
    let series = Series::new();
    write(&series, "part-8.log", b"a\n");
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = seq_input(&series, &clock, "start = \"beginning\"");
    connect(&mut harness, &mut input).expect("connects");
    assert_eq!(next_line(&mut harness, &mut input), "a");

    write(&series, "part-9.log", b"b\n");
    write(&series, "part-09.log", b"c\n");
    assert_ended(
        past_liveness(&mut harness, &mut input, 5),
        &["part-9.log", "part-09.log", "one place"],
    );
}

#[test]
fn two_names_for_the_newest_place_refuse_the_connect() {
    // Which of the two the writer is on is unknown, so `start = "end"` has
    // no file to attach to.
    let series = Series::new();
    write(&series, "part-8.log", b"a\n");
    write(&series, "part-9.log", b"b\n");
    write(&series, "part-09.log", b"c\n");
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = seq_input(&series, &clock, "start = \"end\"");
    match connect(&mut harness, &mut input) {
        Err(IngressError::Connect {
            reason: ConnectFailureReason::Refused,
            detail,
        }) => {
            for word in ["part-9.log", "part-09.log", "one place"] {
                assert!(detail.contains(word), "`{word}` missing from: {detail}");
            }
        }
        other => panic!("expected a refused connect, got {other:?}"),
    }
}

#[test]
fn two_names_for_one_place_ahead_of_a_resumed_cursor_refuse_the_reconnect() {
    // A resume opens the cursor's file by name and does not walk, so the
    // walk at connect is the first to see the two names. Its failure is a
    // connect failure, which the driver counts and logs. As an ending it was
    // retried at the backoff ceiling with nothing to say why.
    let series = Series::new();
    write(&series, "part-8.log", b"a\n");
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = seq_input(&series, &clock, "start = \"beginning\"");
    connect(&mut harness, &mut input).expect("connects");
    assert_eq!(next_line(&mut harness, &mut input), "a");
    shutdown(&mut harness, &mut input);

    write(&series, "part-9.log", b"b\n");
    write(&series, "part-09.log", b"c\n");
    match connect(&mut harness, &mut input) {
        Err(IngressError::Connect {
            reason: ConnectFailureReason::Refused,
            detail,
        }) => {
            for word in ["part-9.log", "part-09.log", "one place"] {
                assert!(detail.contains(word), "`{word}` missing from: {detail}");
            }
        }
        other => panic!("expected a refused connect, got {other:?}"),
    }

    std::fs::remove_file(series.dir.path().join("part-09.log")).expect("removed");
    connect(&mut harness, &mut input).expect("reconnects once one name is gone");
    assert_eq!(next_line(&mut harness, &mut input), "b");
}
