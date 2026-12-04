//! Following the writer to the next file, reading the old one through its
//! grace, and the wake.

mod common;

use std::sync::Arc;
use std::time::Duration;

use dz_adapter_core::DisconnectReason;
use dz_ingress_core::{BoxFuture, Clock, IngressError, Input, Received};

use common::{connect, next_line, shutdown, Got, Harness, Series, TestClock};

/// `start = "offset"` at byte 0 of a file, so a test can stand the reader in
/// an older file while newer ones exist.
fn from_start_of(series: &Series, below_root: &str, extra: &str) -> String {
    format!(
        "start = \"offset\"\nstart_file = \"{}\"\nstart_byte = 0\n{extra}",
        series.file(below_root).display()
    )
}

#[test]
fn late_lines_in_the_previous_file_are_delivered_during_the_grace() {
    // A writer can finish a line in the old file after it opens the next one.
    // Closing the old file at the switch would lose that line with nothing but
    // a counter to say so.
    let series = Series::new();
    series.append("20261203/14", b"a\n");
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(&clock, "start = \"beginning\"\nrotation_grace = \"5s\"");
    connect(&mut harness, &mut input).expect("connects");
    assert_eq!(next_line(&mut harness, &mut input), "a");

    series.append("20261203/15", b"b\n");
    assert_eq!(next_line(&mut harness, &mut input), "b");

    let rotated_at = clock.steady_ns_now();
    series.append("20261203/14", b"c\n");
    assert_eq!(next_line(&mut harness, &mut input), "c");
    assert!(
        clock.steady_ns_now() - rotated_at < 5_000_000_000,
        "read within the grace"
    );
    let counts = input.stats().read();
    assert_eq!(counts.late_lines, 1);
    assert_eq!(counts.rotations, 1);
    assert_eq!(counts.lines, 3);
}

#[test]
fn a_line_finished_late_in_a_file_two_rotations_back_is_delivered() {
    // A writer can rotate twice inside one grace. Closing the older file at
    // the second rotation would lose a line the writer finishes in it late,
    // with nothing but a counter to say so.
    let series = Series::new();
    series.append("20261203/14", b"a\n");
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(&clock, "start = \"beginning\"\nrotation_grace = \"30s\"");
    connect(&mut harness, &mut input).expect("connects");
    assert_eq!(next_line(&mut harness, &mut input), "a");
    series.append("20261203/15", b"b\n");
    assert_eq!(next_line(&mut harness, &mut input), "b");
    series.append("20261203/16", b"c\n");
    assert_eq!(next_line(&mut harness, &mut input), "c");

    // Written newest file first, read oldest file first.
    series.append("20261203/15", b"late in 15\n");
    series.append("20261203/14", b"late in 14\n");
    assert_eq!(next_line(&mut harness, &mut input), "late in 14");
    assert_eq!(next_line(&mut harness, &mut input), "late in 15");
    let counts = input.stats().read();
    assert_eq!(counts.rotations, 2);
    assert_eq!(counts.late_lines, 2);
}

#[test]
fn one_more_file_in_grace_than_the_cap_ends_the_connection() {
    // Six files read inside one grace: the fifth rotation would put a fifth
    // file in grace. Closing the oldest early could lose a line silently, so
    // the connection ends and the adapter is told.
    assert_eq!(dz_ingress_filetail::MAX_FILES_IN_GRACE, 4);
    let series = Series::new();
    for hour in 14..=19 {
        series.append(
            &format!("20261203/{hour}"),
            format!("hour {hour}\n").as_bytes(),
        );
    }
    // Written just now by the test clock's wall: a writer may still be
    // using each of them.
    for hour in 14..=19 {
        common::set_mtime(&series.file(&format!("20261203/{hour}")), common::WALL_NS);
    }
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(&clock, &from_start_of(&series, "20261203/14", ""));
    connect(&mut harness, &mut input).expect("connects");
    for hour in 14..=18 {
        assert_eq!(next_line(&mut harness, &mut input), format!("hour {hour}"));
    }
    match common::recv(&mut harness, &mut input, None) {
        Err(IngressError::Ended {
            reason: DisconnectReason::RemoteClose,
            detail,
        }) => {
            assert!(detail.contains("5 files"), "{detail}");
            assert!(detail.contains("rotation_grace (5s)"), "{detail}");
        }
        other => panic!("expected the connection to end, got {other:?}"),
    }
    assert_eq!(input.stats().read().rotations, 4);

    // The next connect resumes at the cursor, with no file in grace.
    shutdown(&mut harness, &mut input);
    connect(&mut harness, &mut input).expect("reconnects");
    assert_eq!(next_line(&mut harness, &mut input), "hour 19");
}

#[test]
fn a_backlog_of_finished_files_is_read_through_without_filling_the_grace() {
    // The reader gets through finished files far faster than the grace. Were
    // each to enter grace, the cap would end the connection every five files
    // and the adapter would mark a gap where nothing was lost. Files last
    // written an hour before the clock's wall close at rotation.
    let series = Series::new();
    for hour in 14..=21 {
        let below_root = format!("20261203/{hour}");
        series.append(&below_root, format!("hour {hour}\n").as_bytes());
        common::set_mtime(
            &series.file(&below_root),
            common::WALL_NS - 3_600_000_000_000,
        );
    }
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(&clock, &from_start_of(&series, "20261203/14", ""));
    connect(&mut harness, &mut input).expect("connects");
    for hour in 14..=21 {
        assert_eq!(next_line(&mut harness, &mut input), format!("hour {hour}"));
    }
    assert_eq!(
        common::recv(&mut harness, &mut input, None).ok(),
        Some(Got::Liveness)
    );

    // Nothing is in grace: a line added to an old file is not read.
    series.append("20261203/14", b"late\n");
    series.append("20261203/21", b"next\n");
    assert_eq!(next_line(&mut harness, &mut input), "next");
    let counts = input.stats().read();
    assert_eq!(counts.rotations, 7);
    assert_eq!(counts.late_lines, 0);
    assert_eq!(counts.abandoned_bytes, 0);
}

#[test]
fn a_day_boundary_is_followed_into_a_directory_created_after_the_old_file_ended() {
    let series = Series::new();
    series.append("20261203/23", b"last of the day\n");
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(&clock, "start = \"beginning\"");
    connect(&mut harness, &mut input).expect("connects");
    assert_eq!(next_line(&mut harness, &mut input), "last of the day");
    // At the live edge: nothing newer exists yet.
    assert_eq!(
        common::recv(&mut harness, &mut input, None).ok(),
        Some(Got::Liveness)
    );

    series.append("20261204/0", b"first of the next\n");
    assert_eq!(next_line(&mut harness, &mut input), "first of the next");
    assert_eq!(input.stats().read().rotations, 1);
}

#[test]
fn files_are_followed_in_key_order_and_never_in_name_order() {
    // In name order `10` and `11` come before `9`. A reader that followed it
    // would read the tenth hour before the ninth.
    let series = Series::new();
    for hour in 8..=11 {
        series.append(
            &format!("20261203/{hour}"),
            format!("hour {hour}\n").as_bytes(),
        );
    }
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(&clock, &from_start_of(&series, "20261203/8", ""));
    connect(&mut harness, &mut input).expect("connects");
    let lines: Vec<String> = (0..4)
        .map(|_| next_line(&mut harness, &mut input))
        .collect();
    assert_eq!(lines, ["hour 8", "hour 9", "hour 10", "hour 11"]);
}

#[test]
fn a_late_line_in_a_graced_file_is_read_while_the_current_file_keeps_the_reader_busy() {
    // Only a wake cleared a graced file's end, and a reader kept busy by the
    // newer file never waits. The old file was then never read again, and
    // closed when its grace ran out with the late line in it.
    let series = Series::new();
    series.append("20261203/14", b"a1\n");
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(&clock, "start = \"beginning\"");
    connect(&mut harness, &mut input).expect("connects");
    assert_eq!(next_line(&mut harness, &mut input), "a1");

    // 500 KB of backlog, so the reader reads it without ever finding the
    // newer file's end, while the clock passes the 5 s grace.
    let backlog: Vec<String> = (0..5_000).map(|n| format!("b{n:098}")).collect();
    series.append(
        "20261203/15",
        format!("{}\n", backlog.join("\n")).as_bytes(),
    );
    assert_eq!(next_line(&mut harness, &mut input), backlog[0]);
    series.append("20261203/14", b"a2\n");

    let mut late = None;
    let mut rest = Vec::new();
    for n in 0..5_000 {
        clock.advance(Duration::from_millis(2));
        let line = next_line(&mut harness, &mut input);
        if line == "a2" {
            late = Some(n);
        } else {
            rest.push(line);
        }
        if rest.len() == backlog.len() - 1 && late.is_some() {
            break;
        }
    }
    assert_eq!(rest, backlog[1..], "the newer file's lines, in order");
    assert!(late.is_some(), "the late line in 14 was never delivered");
    let counts = input.stats().read();
    assert_eq!(counts.late_lines, 1);
    assert_eq!(counts.abandoned_bytes, 0);
}

#[test]
fn a_line_added_to_the_old_file_after_its_grace_is_abandoned() {
    let series = Series::new();
    series.append("20261203/14", b"a\n");
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(&clock, "start = \"beginning\"\nrotation_grace = \"2s\"");
    connect(&mut harness, &mut input).expect("connects");
    assert_eq!(next_line(&mut harness, &mut input), "a");
    series.append("20261203/15", b"b\n");
    assert_eq!(next_line(&mut harness, &mut input), "b");

    // Quiet past the grace: the receive waits through it, and the old file
    // closes.
    clock.advance(Duration::from_secs(3));
    assert_eq!(
        common::recv(&mut harness, &mut input, None).ok(),
        Some(Got::Liveness)
    );
    series.append("20261203/14", b"too late\n");
    series.append("20261203/15", b"next\n");
    assert_eq!(next_line(&mut harness, &mut input), "next");
    let counts = input.stats().read();
    assert_eq!(counts.late_lines, 0);
    assert_eq!(counts.abandoned_bytes, 0, "closed with nothing unread");

    // Abandoned bytes are counted when the file closes holding them. A
    // partial line written during the grace is read, which moves the
    // deadline, and held; the file closes holding it once it has then been
    // quiet for a whole grace.
    let series = Series::new();
    series.append("20261203/14", b"a\n");
    let mut input = series.input(&clock, "start = \"beginning\"\nrotation_grace = \"2s\"");
    connect(&mut harness, &mut input).expect("connects");
    assert_eq!(next_line(&mut harness, &mut input), "a");
    series.append("20261203/15", b"b\n");
    assert_eq!(next_line(&mut harness, &mut input), "b");
    series.append("20261203/14", b"unfinished");
    clock.advance(Duration::from_secs(3));
    assert_eq!(
        common::recv(&mut harness, &mut input, None).ok(),
        Some(Got::Liveness)
    );
    assert_eq!(input.stats().read().abandoned_bytes, 0, "read and held");
    clock.advance(Duration::from_secs(3));
    assert_eq!(
        common::recv(&mut harness, &mut input, None).ok(),
        Some(Got::Liveness)
    );
    assert_eq!(input.stats().read().abandoned_bytes, 10);
}

#[test]
fn a_writer_that_keeps_writing_the_old_file_past_the_grace_is_followed_while_it_writes() {
    // Some writers create the next file ahead of time and keep writing the
    // old one. Each byte the old file yields moves its deadline, so it is read
    // for as long as it is written.
    let series = Series::new();
    series.append("20261203/14", b"a\n");
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(&clock, "start = \"beginning\"\nrotation_grace = \"2s\"");
    connect(&mut harness, &mut input).expect("connects");
    assert_eq!(next_line(&mut harness, &mut input), "a");
    series.append("20261203/15", b"new-0\n");
    assert_eq!(next_line(&mut harness, &mut input), "new-0");

    for round in 1..=6 {
        clock.advance(Duration::from_millis(1500));
        series.append("20261203/14", format!("old-{round}\n").as_bytes());
        series.append("20261203/15", format!("new-{round}\n").as_bytes());
        let mut got = [
            next_line(&mut harness, &mut input),
            next_line(&mut harness, &mut input),
        ];
        got.sort();
        assert_eq!(got, [format!("new-{round}"), format!("old-{round}")]);
    }
    assert_eq!(input.stats().read().late_lines, 6);
}

#[test]
fn a_partial_line_at_the_old_files_end_completed_during_the_grace_arrives_whole() {
    let series = Series::new();
    series.append("20261203/14", b"a\npar");
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(&clock, "start = \"beginning\"");
    connect(&mut harness, &mut input).expect("connects");
    assert_eq!(next_line(&mut harness, &mut input), "a");
    series.append("20261203/15", b"b\n");
    assert_eq!(next_line(&mut harness, &mut input), "b");

    series.append("20261203/14", b"tial\n");
    assert_eq!(next_line(&mut harness, &mut input), "partial");
}

#[test]
fn the_current_file_removed_while_a_newer_one_exists_is_drained_then_followed() {
    let series = Series::new();
    series.append("20261203/14", b"a\n");
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(&clock, "start = \"beginning\"");
    connect(&mut harness, &mut input).expect("connects");
    assert_eq!(next_line(&mut harness, &mut input), "a");

    series.append("20261203/14", b"b\n");
    std::fs::remove_file(series.file("20261203/14")).expect("removed");
    series.append("20261203/15", b"c\n");
    // No ending in between: the rest of the removed file is read through the
    // open descriptor, then the newer one.
    assert_eq!(next_line(&mut harness, &mut input), "b");
    assert_eq!(next_line(&mut harness, &mut input), "c");
}

#[test]
fn a_file_replaced_under_the_same_name_ends_the_connection_and_restarts_at_byte_zero() {
    let series = Series::new();
    series.append("20261203/14", b"a\nb\n");
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(&clock, "start = \"beginning\"");
    connect(&mut harness, &mut input).expect("connects");
    assert_eq!(next_line(&mut harness, &mut input), "a");
    assert_eq!(next_line(&mut harness, &mut input), "b");

    let replacement = series.dir.path().join("replacement");
    std::fs::write(&replacement, b"x\ny\nz\n").expect("written");
    std::fs::rename(&replacement, series.file("20261203/14")).expect("renamed over");
    let ended = loop {
        match common::recv(&mut harness, &mut input, None) {
            Ok(Got::Liveness) => continue,
            other => break other,
        }
    };
    match ended {
        Err(dz_ingress_core::IngressError::Ended { detail, .. }) => {
            assert!(detail.contains("replaced"), "{detail}");
        }
        other => panic!("expected the connection to end, got {other:?}"),
    }
    shutdown(&mut harness, &mut input);
    connect(&mut harness, &mut input).expect("reconnects");
    assert_eq!(next_line(&mut harness, &mut input), "x");
}

/// A clock that never lets a wait end, and appends a line the first time it
/// is asked to wait: the only thing that can then end the wait is inotify.
struct WritesThenNeverWakes {
    path: std::path::PathBuf,
}

impl Clock for WritesThenNeverWakes {
    fn wall_ns(&self) -> u64 {
        common::WALL_NS
    }

    fn steady_ns(&self) -> u64 {
        0
    }

    fn sleep(&self, _duration: Duration) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            use std::io::Write;
            let mut file = std::fs::OpenOptions::new()
                .append(true)
                .open(&self.path)
                .expect("opens");
            file.write_all(b"woken\n").expect("writes");
            std::future::pending::<()>().await;
        })
    }
}

#[cfg(target_os = "linux")]
#[test]
fn a_line_written_to_a_caught_up_file_is_delivered_without_the_clock_advancing() {
    // A timer cannot wake below the tokio timer's millisecond, and on a quiet
    // market that is a millisecond on every line. inotify reports the write
    // itself. This clock never ends a wait, so the line can only arrive
    // through the directory watch.
    let series = Series::new();
    series.append("20261203/14", b"a\n");
    let clock: Arc<dyn Clock> = Arc::new(WritesThenNeverWakes {
        path: series.file("20261203/14"),
    });
    let mut input =
        dz_ingress_filetail::FileTailInput::new(common::CONNECTION, &series.config(""), clock)
            .expect("valid");
    let harness = Harness::new();
    let line = harness.runtime().block_on(async {
        input
            .connect(Duration::from_secs(5))
            .await
            .expect("connects");
        // A real deadline, so a wake that never comes fails the test instead
        // of hanging it.
        tokio::time::timeout(Duration::from_secs(10), async {
            match input.recv(None).await.expect("receives") {
                Received::Payload { bytes, .. } => bytes.to_vec(),
                other => panic!("expected a line, got {other:?}"),
            }
        })
        .await
        .expect("inotify woke the receive")
    });
    assert_eq!(line, b"woken");
}

#[test]
fn a_next_file_that_cannot_be_opened_ends_the_connection_and_is_not_passed_over() {
    // Passing over it to the file after would lose every line in it: once
    // the later file is current, the walk lists only files newer than that.
    let series = Series::new();
    if !common::permissions_bind(&series) {
        return;
    }
    series.append("20261203/14", b"a\n");
    series.append("20261203/15", b"b\n");
    series.append("20261203/16", b"c\n");
    let closed = common::Chmod::new(&series.file("20261203/15"), 0o000);
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(&clock, &from_start_of(&series, "20261203/14", ""));
    connect(&mut harness, &mut input).expect("connects");
    assert_eq!(next_line(&mut harness, &mut input), "a");
    match common::recv(&mut harness, &mut input, None) {
        Err(IngressError::Ended {
            reason: DisconnectReason::RemoteClose,
            detail,
        }) => {
            assert!(detail.contains("20261203/15"), "{detail}");
            assert!(detail.contains("Permission denied"), "{detail}");
        }
        other => panic!("expected the connection to end, got {other:?}"),
    }
    shutdown(&mut harness, &mut input);

    drop(closed);
    connect(&mut harness, &mut input).expect("reconnects");
    assert_eq!(next_line(&mut harness, &mut input), "b");
    assert_eq!(next_line(&mut harness, &mut input), "c");
}

#[test]
fn a_current_file_truncated_as_a_newer_one_appears_ends_before_the_newer_one_is_read() {
    // Rotating first would put the truncated file in grace and check only
    // the new one, and the new file's lines would arrive across the bytes
    // the truncation took.
    let series = Series::new();
    series.append("20261203/14", b"a\nb\n");
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(&clock, "start = \"beginning\"");
    connect(&mut harness, &mut input).expect("connects");
    assert_eq!(next_line(&mut harness, &mut input), "a");
    assert_eq!(next_line(&mut harness, &mut input), "b");

    common::truncate(&series.file("20261203/14"), 0);
    series.append("20261203/15", b"c\n");
    // A rescan falls due, so the walk finds the newer file at once.
    clock.advance(Duration::from_secs(2));
    match common::recv(&mut harness, &mut input, None) {
        Err(IngressError::Ended {
            reason: DisconnectReason::RemoteClose,
            detail,
        }) => {
            assert!(detail.contains("20261203/14"), "{detail}");
            assert!(detail.contains("truncated"), "{detail}");
        }
        other => panic!("expected the connection to end, got {other:?}"),
    }
    shutdown(&mut harness, &mut input);

    connect(&mut harness, &mut input).expect("reconnects");
    assert_eq!(next_line(&mut harness, &mut input), "c");
}

#[test]
fn a_file_truncated_during_its_grace_ends_the_connection() {
    // The current file's truncation ends the connection, and a file in grace
    // is read the same way: what the truncation took is lost, and a line the
    // writer adds after it would be read from the old offset, mid-line.
    let series = Series::new();
    series.append("20261203/14", b"a\n");
    let clock = TestClock::new();
    let mut harness = Harness::new();
    let mut input = series.input(&clock, "start = \"beginning\"\nrotation_grace = \"30s\"");
    connect(&mut harness, &mut input).expect("connects");
    assert_eq!(next_line(&mut harness, &mut input), "a");
    series.append("20261203/15", b"b\n");
    assert_eq!(next_line(&mut harness, &mut input), "b");

    common::truncate(&series.file("20261203/14"), 0);
    match common::past_liveness(&mut harness, &mut input, 5) {
        Err(IngressError::Ended {
            reason: DisconnectReason::RemoteClose,
            detail,
        }) => {
            assert!(detail.contains("20261203/14"), "{detail}");
            assert!(detail.contains("truncated"), "{detail}");
        }
        other => panic!("expected the connection to end, got {other:?}"),
    }
    shutdown(&mut harness, &mut input);

    // A file in grace is the connection's, not the series' position, so the
    // next connect resumes at the current file's cursor.
    series.append("20261203/15", b"c\n");
    connect(&mut harness, &mut input).expect("reconnects");
    assert_eq!(next_line(&mut harness, &mut input), "c");
}
