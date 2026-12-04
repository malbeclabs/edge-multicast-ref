//! The walk that finds the files of a series, and what happens when it
//! cannot read what it lists.

mod common;

use dz_adapter_core::DisconnectReason;
use dz_ingress_core::IngressError;

use common::{
    connect, next_line, past_liveness, permissions_bind, shutdown, Chmod, Got, Harness, Series,
    TestClock,
};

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
