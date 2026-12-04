//! Every refusal of a `[source.upstream]` table, from the text an operator
//! writes.
//!
//! Each test asserts that the message names the key and what would have been
//! accepted, because that is the operator's next edit.

use std::time::Duration;

use dz_ingress_filetail::config::MOST_MAX_LINE_BYTES;
use dz_ingress_filetail::{AtEnd, ConfigError, FileTailConfig, JumpAfter, Start};

/// Parses a table and runs its checks, rendering any refusal as the operator
/// reads it.
fn load(text: &str) -> Result<FileTailConfig, String> {
    let config: FileTailConfig = toml::from_str(text).map_err(|error| error.to_string())?;
    config.check().map_err(|error| error.to_string())?;
    Ok(config)
}

fn refused(text: &str) -> String {
    match load(text) {
        Ok(config) => panic!("the table was accepted: {config:?}"),
        Err(message) => message,
    }
}

fn assert_names(message: &str, words: &[&str]) {
    for word in words {
        assert!(message.contains(word), "`{word}` missing from: {message}");
    }
}

const PATH: &str = r#"path = "/srv/series/hourly/{yyyy}{mm}{dd}/{H}""#;

/// **The most a line may be is 1 GiB**, the bound of the upstream object a
/// recorder writes each payload into
/// (`dz_recorder_upstream::MAX_UPSTREAM_MESSAGE_BYTES`). Pinned here and
/// there, because neither crate depends on the other: raising this one alone
/// would let a publisher deliver a line its recorder refuses.
#[test]
fn the_most_a_line_may_be_is_the_upstream_objects_bound() {
    assert_eq!(MOST_MAX_LINE_BYTES, 1 << 30);
}

#[test]
fn a_table_stating_only_the_path_takes_every_default() {
    let config = load(PATH).expect("the table loads");
    assert_eq!(config.start, Start::End);
    assert_eq!(config.start_file, None);
    assert_eq!(config.start_byte, None);
    assert_eq!(config.max_line_bytes, 64 * 1024 * 1024);
    assert_eq!(config.rotation_grace, Duration::from_secs(5));
    assert_eq!(config.jump_after, JumpAfter::After(Duration::from_secs(10)));
    assert_eq!(config.at_end, AtEnd::Wait);
}

#[test]
fn every_key_parses_as_documented() {
    let config = load(&format!(
        "{PATH}\n\
         start = \"offset\"\n\
         start_file = \"/srv/series/hourly/20261203/14\"\n\
         start_byte = 4096\n\
         max_line_bytes = 1024\n\
         rotation_grace = \"250ms\"\n\
         jump_after = \"off\"\n\
         at_end = \"stop\"\n"
    ))
    .expect("the table loads");
    assert_eq!(config.start, Start::Offset);
    assert_eq!(config.start_byte, Some(4096));
    assert_eq!(config.max_line_bytes, 1024);
    assert_eq!(config.rotation_grace, Duration::from_millis(250));
    assert_eq!(config.jump_after, JumpAfter::Off);
    assert_eq!(config.at_end, AtEnd::Stop);
}

#[test]
fn a_missing_path_is_refused_naming_the_key() {
    assert_names(&refused("start = \"end\""), &["path"]);
}

#[test]
fn an_unknown_key_is_refused_naming_it_and_the_keys_there_are() {
    let message = refused(&format!("{PATH}\nmax_line = 10"));
    assert_names(&message, &["max_line", "max_line_bytes", "rotation_grace"]);
}

#[test]
fn a_relative_path_is_refused() {
    let message = refused(r#"path = "series/{H}""#);
    assert_names(&message, &["path", "series/{H}", "absolute"]);
    // Refused as a path that is not absolute, before the pattern rules: the
    // operator's edit is to the start of the value, not to a field.
    let config: FileTailConfig = toml::from_str(r#"path = "series/{H}""#).expect("parses");
    assert_eq!(
        config.check(),
        Err(ConfigError::PathNotAbsolute {
            key: "path",
            path: "series/{H}".to_string()
        })
    );
}

#[test]
fn a_pattern_breaking_a_rule_is_refused_naming_the_rule_and_the_fields() {
    let cases = [
        ("/s/{H}/{yyyy}", "out of order"),
        ("/s/{yyyy}/{yyyy}{mm}", "more than once"),
        ("/s/{HH}/{H}", "hour twice"),
        ("/s/{H}{seq}", "variable-width"),
        ("/s/{seq}0.log", "variable-width"),
        ("/s/../{H}", "`..`"),
        ("/s//{H}", "empty component"),
        ("/s/{H}/", "empty component"),
        ("/s/{hour}", "opens no field"),
        ("/s/{H", "opens no field"),
    ];
    for (path, rule) in cases {
        let message = refused(&format!("path = \"{path}\""));
        assert_names(
            &message,
            &[
                "path", path, rule, "{yyyy}", "{mm}", "{dd}", "{HH}", "{H}", "{seq}",
            ],
        );
    }
}

#[test]
fn a_fixed_file_with_no_field_is_a_series() {
    load(r#"path = "/srv/series/current.log""#).expect("one fixed file is a series");
}

#[test]
fn an_unknown_start_is_refused_naming_the_accepted_values() {
    let message = refused(&format!("{PATH}\nstart = \"newest\""));
    assert_names(&message, &["newest", "end", "beginning", "offset"]);
}

#[test]
fn offset_without_both_keys_is_refused() {
    for extra in [
        "",
        "start_byte = 0",
        "start_file = \"/srv/series/hourly/20261203/14\"",
    ] {
        let message = refused(&format!("{PATH}\nstart = \"offset\"\n{extra}"));
        assert_names(
            &message,
            &[
                "start = \"offset\"",
                "start_file",
                "start_byte",
                "end",
                "beginning",
            ],
        );
    }
}

#[test]
fn offset_keys_without_offset_are_refused() {
    for start in ["", "start = \"end\"", "start = \"beginning\""] {
        let message = refused(&format!("{PATH}\n{start}\nstart_byte = 0"));
        assert_names(
            &message,
            &["start_file", "start_byte", "start = \"offset\""],
        );
    }
}

#[test]
fn a_relative_start_file_is_refused_naming_the_key() {
    let message = refused(&format!(
        "{PATH}\nstart = \"offset\"\nstart_file = \"hourly/20261203/14\"\nstart_byte = 0"
    ));
    assert_names(&message, &["start_file", "hourly/20261203/14", "absolute"]);
}

#[test]
fn a_start_file_outside_the_pattern_is_refused() {
    let message = refused(&format!(
        "{PATH}\nstart = \"offset\"\nstart_file = \"/srv/series/hourly/20261203/09\"\nstart_byte = 0"
    ));
    assert_names(
        &message,
        &[
            "start_file",
            "/srv/series/hourly/20261203/09",
            "path",
            "pattern",
        ],
    );
}

#[test]
fn a_zero_max_line_is_refused_with_the_range() {
    let message = refused(&format!("{PATH}\nmax_line_bytes = 0"));
    assert_names(
        &message,
        &["max_line_bytes", "greater than 0", "1073741824"],
    );
}

#[test]
fn a_max_line_past_a_gibibyte_is_refused_with_the_most() {
    let message = refused(&format!("{PATH}\nmax_line_bytes = 1073741825"));
    assert_names(&message, &["max_line_bytes", "1073741825", "1073741824"]);
    load(&format!("{PATH}\nmax_line_bytes = 1073741824")).expect("exactly 1 GiB is accepted");
}

#[test]
fn a_zero_grace_is_refused() {
    let message = refused(&format!("{PATH}\nrotation_grace = \"0s\""));
    assert_names(&message, &["rotation_grace", "greater than zero", "5s"]);
}

#[test]
fn a_duration_with_no_unit_is_refused_naming_the_units() {
    let message = refused(&format!("{PATH}\nrotation_grace = \"5\""));
    assert_names(&message, &["rotation_grace", "no unit", "ms", "s"]);
}

#[test]
fn a_jump_after_below_a_second_is_refused_with_the_floor() {
    let message = refused(&format!("{PATH}\njump_after = \"10ms\""));
    assert_names(&message, &["jump_after", "10ms", "1s", "off"]);
    load(&format!("{PATH}\njump_after = \"1s\"")).expect("exactly the floor is accepted");
}

#[test]
fn a_jump_after_that_is_neither_off_nor_a_duration_is_refused() {
    let message = refused(&format!("{PATH}\njump_after = \"never\""));
    assert_names(&message, &["jump_after", "never", "off", "10s"]);
}

#[test]
fn an_unknown_at_end_is_refused_naming_the_accepted_values() {
    let message = refused(&format!("{PATH}\nat_end = \"exit\""));
    assert_names(&message, &["exit", "wait", "stop"]);
}

#[test]
fn the_error_type_carries_the_values_it_names() {
    let config: FileTailConfig =
        toml::from_str(&format!("{PATH}\nmax_line_bytes = 2147483648")).expect("the table parses");
    assert_eq!(
        config.check(),
        Err(ConfigError::MaxLineTooLarge {
            stated: 2_147_483_648,
            most: 1_073_741_824
        })
    );
}
