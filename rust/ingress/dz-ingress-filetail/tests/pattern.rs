//! File order comes from the fields of the pattern, read as numbers.

use std::path::Path;

use dz_ingress_filetail::{FileKey, PathPattern};

const PATTERN: &str = "/series/hourly/{yyyy}{mm}{dd}/{H}";

fn key(pattern: &PathPattern, below_root: &str) -> Option<FileKey> {
    pattern.key_of(&Path::new("/series/hourly").join(below_root))
}

#[test]
fn unpadded_hours_order_by_value_and_days_order_before_hours() {
    // Name order is the trap: `10` sorts before `9` as a string, so a reader
    // that followed it would read the tenth hour before the ninth, and the
    // last hour of one day after the first hour of the next would depend on
    // nothing but how the digits happen to compare.
    let pattern = PathPattern::parse(PATTERN).expect("the pattern parses");
    let names = ["20261203/9", "20261203/10", "20261203/23", "20261204/0"];
    let keys: Vec<FileKey> = names
        .iter()
        .map(|name| key(&pattern, name).unwrap_or_else(|| panic!("`{name}` matches")))
        .collect();
    let mut sorted = keys.clone();
    sorted.sort();
    assert_eq!(sorted, keys, "the keys of {names:?} sort in that order");
    assert!(
        keys.windows(2).all(|pair| pair[0] < pair[1]),
        "no two keys are equal"
    );

    // `{H}` is unpadded, so a padded hour is a different writer's name and not
    // a second spelling of the same file; and there is no hour 24.
    assert_eq!(
        key(&pattern, "20261203/09"),
        None,
        "`09` is not an unpadded hour"
    );
    assert_eq!(key(&pattern, "20261203/24"), None, "there is no hour 24");
}

#[test]
fn names_beside_the_series_are_passed_over() {
    let pattern = PathPattern::parse(PATTERN).expect("the pattern parses");
    for name in [
        "20261203/9.tmp",
        "20261203/.9",
        "2026120/9",
        "20261303/9",
        "20261203/x",
    ] {
        assert_eq!(
            key(&pattern, name),
            None,
            "`{name}` is not a file of the series"
        );
    }
    assert_eq!(
        pattern.key_of(Path::new("/elsewhere/20261203/9")),
        None,
        "a path outside the root is not a file of the series"
    );
}

#[test]
fn a_sequence_compares_as_a_number_and_a_padded_hour_as_its_value() {
    let pattern = PathPattern::parse("/s/{yyyy}-{mm}-{dd}T{HH}/part-{seq}.log").expect("parses");
    let nine = pattern
        .key_of(Path::new("/s/2026-12-03T09/part-9.log"))
        .expect("matches");
    let ten = pattern
        .key_of(Path::new("/s/2026-12-03T09/part-10.log"))
        .expect("matches");
    let next_hour = pattern
        .key_of(Path::new("/s/2026-12-03T10/part-1.log"))
        .expect("matches");
    assert!(nine < ten && ten < next_hour);
}
