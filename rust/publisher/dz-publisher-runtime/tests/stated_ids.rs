//! Stated `Instrument ID`s, from the registry's counts to the load-error
//! family.
//!
//! The registry's own tests hold what is refused and why. These hold where
//! each refusal is recorded: a moved ID, and under `"stated"` a collision, is
//! the venue's statement of the instrument failing, so `schema`; an adapter
//! and a configuration that disagree on whether IDs are stated is `config`; a
//! collision under a derived allocation is the hash's, and is neither.

#![forbid(unsafe_code)]

mod harness;

use dz_adapter_core::{Adapter, EventSink, ListingSink, ParseError, Payload, DEFAULT_SHARD};
use dz_publisher_refdata::{IdAllocation, Identity};
use harness::{feed, harness_with_allocation, spec};

/// An adapter whose one poll is a script of offers.
struct Scripted(fn(&mut dyn ListingSink));

impl Adapter for Scripted {
    fn message_types(&self) -> &[&'static str] {
        &[]
    }

    fn poll_listings(&mut self, out: &mut dyn ListingSink) {
        (self.0)(out);
    }

    fn on_payload(
        &mut self,
        _payload: &Payload<'_>,
        _out: &mut dyn EventSink,
    ) -> Result<(), ParseError> {
        Ok(())
    }
}

/// The value of `dz_publisher_refdata_load_errors_total` for one reason.
fn load_errors(exposition: &str, reason: &str) -> u64 {
    let label = format!("reason=\"{reason}\"");
    exposition
        .lines()
        .find(|line| {
            line.starts_with("dz_publisher_refdata_load_errors_total{") && line.contains(&label)
        })
        .and_then(|line| line.rsplit(' ').next())
        .and_then(|value| value.parse().ok())
        .unwrap_or_else(|| panic!("no load-error series for {reason}:\n{exposition}"))
}

#[test]
fn a_moved_id_moves_the_schema_load_error_and_a_mismatch_moves_config() {
    let mut h = harness_with_allocation(feed(), IdAllocation::Stated, Identity::VenueKey);
    let mut adapter = Scripted(|out| {
        // Admitted as 5, then restated as 6: a moved ID on a published
        // instrument, which keeps 5.
        out.list_stated(DEFAULT_SHARD, &spec("a"), 5)
            .expect("admitted");
        out.list_stated(DEFAULT_SHARD, &spec("a"), 6)
            .expect("the handle is returned");
        // An offer stating no ID under "stated".
        assert!(out.list(&spec("b")).is_none());
    });
    assert!(h.publisher.poll_listings(&mut adapter));
    let _ = h.publisher.tick();

    let exposition = h.metrics.render();
    assert_eq!(load_errors(&exposition, "schema"), 1, "the moved ID");
    assert_eq!(
        load_errors(&exposition, "config"),
        1,
        "the offer with no ID"
    );
    assert_eq!(h.publisher.take_moved_ids().len(), 1);
}

#[test]
fn a_stated_collision_moves_the_schema_load_error() {
    let mut h = harness_with_allocation(feed(), IdAllocation::Stated, Identity::VenueKey);
    let mut adapter = Scripted(|out| {
        out.list_stated(DEFAULT_SHARD, &spec("a"), 0)
            .expect("admitted");
        assert!(out.list_stated(DEFAULT_SHARD, &spec("b"), 0).is_none());
    });
    assert!(h.publisher.poll_listings(&mut adapter));
    let _ = h.publisher.tick();

    let exposition = h.metrics.render();
    assert_eq!(load_errors(&exposition, "schema"), 1, "the collision");
    assert_eq!(load_errors(&exposition, "config"), 0);
}

#[test]
fn a_derived_collision_still_moves_neither() {
    // CRC-32/ISO-HDLC gives these two keys one ID, 1620312393.
    let mut h = harness_with_allocation(feed(), IdAllocation::DerivedKey, Identity::VenueKey);
    let mut adapter = Scripted(|out| {
        out.list(&spec("k97872"))
            .expect("the first to derive the ID");
        assert!(out.list(&spec("k15860000")).is_none());
    });
    assert!(h.publisher.poll_listings(&mut adapter));
    let _ = h.publisher.tick();

    assert_eq!(h.publisher.refdata().counts().declined_id_unavailable, 1);
    let exposition = h.metrics.render();
    assert_eq!(load_errors(&exposition, "schema"), 0);
    assert_eq!(load_errors(&exposition, "config"), 0);
}
