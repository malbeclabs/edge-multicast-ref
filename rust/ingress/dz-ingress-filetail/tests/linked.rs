//! The marker feature: `kind = "filetail"` resolves in a binary that links
//! this crate.
//!
//! # Why this is a test and not a comment
//!
//! `Kind::is_linked` answers *is that transport built into this binary?* from
//! a crate which, being the one every transport depends on, can depend on none
//! of them. The mechanism is that the transport crate turns the marker on:
//! this crate's manifest says
//! `dz-ingress-core = { features = ["filetail", "tokio"] }`. Nothing in the
//! code refers to that feature, so nothing in the code breaks if it is
//! dropped. What breaks is a publisher, at startup, with
//! `ConfigError::KindNotLinked`.

use dz_ingress_core::Kind;

// The transport is what makes the token resolve, so linking it is the point of
// the test.
use dz_ingress_filetail::FileTailInput;

#[test]
fn linking_this_crate_is_what_makes_the_filetail_token_resolve() {
    assert!(
        Kind::FileTail.is_linked(),
        "a binary that links dz-ingress-filetail must answer that `filetail` is built into \
         it; the marker comes from this crate's own dependency on dz-ingress-core with \
         `features = [\"filetail\"]`"
    );
    assert!(
        matches!(Kind::resolve("filetail"), Ok(Kind::FileTail)),
        "and `ingress = \"filetail\"` must therefore resolve rather than being refused as a \
         transport this build does not carry"
    );
    // The type that makes the claim true. Without this the test would pass in a
    // binary that links only the core with the feature turned on by hand.
    assert_eq!(
        core::mem::size_of::<Option<Box<FileTailInput>>>(),
        core::mem::size_of::<usize>(),
        "the transport is a type in this link, not a name in a comment"
    );
}
