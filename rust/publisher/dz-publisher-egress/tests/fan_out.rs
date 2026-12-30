//! The fan-out: what a member's failure costs, and what it must never cost.

mod common;

use std::sync::Arc;

use dz_edge_core::{Feed, PortRole, ResetCount};
use dz_publisher_egress::{
    ChannelEgress, DatagramSink, EgressEndpoint, EgressError, FailureScope, MulticastTransmitter,
    ReferenceStream, SinkError, Tee,
};
use dz_publisher_metrics::{EgressErrorReason, EgressMessageType};

use common::{
    doc_source, metrics, sample, Big, FakeSink, FakeSocket, OtherFeed, Small, TestFeed, Verdict,
};

const MTU: u16 = 1232;

#[test]
fn a_failing_member_is_counted_and_dropped_and_the_send_still_succeeds() {
    // Non-negotiable, and the reason is upstream of this call: above the sink
    // boundary sits the only code that advances `Sequence Number`. If one
    // member's refusal were the outcome of the send, then whatever the caller
    // did about it — retry, abort, exit — would be done on behalf of every
    // other member, all of which took the datagram. The retry re-sends a
    // number the live members already have and is discarded as a duplicate;
    // the abort leaves the number spent with nothing sent under it. One
    // auxiliary consumer's broken pipe would have become a defect in the series
    // every subscriber tracks.
    let metrics = metrics(&[PortRole::Mktdata], &[7]);
    let healthy = FakeSink::new("wire");
    let broken = FakeSink::new("reference-stream");
    broken.always(Verdict::Broken);

    let mut tee = Tee::new(TestFeed::NAME, PortRole::Mktdata, Arc::clone(&metrics));
    tee.add(healthy.boxed());
    tee.add(broken.boxed());

    tee.send(b"first").expect("a member's failure is absorbed");
    tee.send(b"second")
        .expect("and the next send is unaffected");

    assert_eq!(healthy.accepted().len(), 2, "the live member saw both");
    assert_eq!(broken.accepted_count(), 0);
    assert_eq!(tee.live(), 1);
    assert_eq!(tee.dropped().collect::<Vec<_>>(), vec!["reference-stream"]);
    assert_eq!(
        tee.absorbed_failures(),
        1,
        "offered once, then dropped rather than retried per datagram",
    );
    assert_eq!(
        sample(
            &metrics,
            "dz_publisher_egress_errors_total",
            &[("port_role", "mktdata"), ("reason", "socket_error")],
        ),
        1,
    );
}

#[test]
fn a_transient_refusal_does_not_drop_the_member() {
    // A full send buffer drains. Dropping the mktdata transmitter over one
    // would turn a microsecond of backpressure into a permanent outage, and
    // nothing would say so: `datagrams_total` would simply stop climbing.
    let metrics = metrics(&[PortRole::Mktdata], &[7]);
    let sink = FakeSink::new("wire");
    sink.script([Verdict::WouldBlock]);

    let mut tee = Tee::new(TestFeed::NAME, PortRole::Mktdata, Arc::clone(&metrics));
    tee.add(sink.boxed());

    tee.send(b"lost").expect("absorbed");
    tee.send(b"sent").expect("and the buffer has drained");

    assert_eq!(sink.accepted().len(), 1);
    assert_eq!(tee.live(), 1);
    assert_eq!(tee.dropped().count(), 0);
    assert_eq!(
        sample(
            &metrics,
            "dz_publisher_egress_errors_total",
            &[("port_role", "mktdata"), ("reason", "send_would_block")],
        ),
        1,
    );
}

/// A full send buffer is counted under the feed whose socket lost the
/// datagram, so a drop says which feed lost it without a recorder to ask.
///
/// Through a transmitter on a socket that reports `EWOULDBLOCK`, which is the
/// path a real full buffer takes, and with a second feed's fan-out on the same
/// metrics, so a count that landed on the wrong feed is seen too.
///
/// **The revert:** count under `""` in `Tee::send` rather than under its
/// feed. The feed's own series stays at its pre-created 0.
#[test]
fn a_full_buffer_is_counted_under_the_feed_that_lost_the_datagram() {
    let metrics = metrics(&[PortRole::Mktdata], &[7]);
    let full = FakeSocket::new();
    full.always(Verdict::WouldBlock);
    let open = |feed: &'static str, socket: &FakeSocket| {
        let mut tee = Tee::new(feed, PortRole::Mktdata, Arc::clone(&metrics));
        tee.add(Box::new(MulticastTransmitter::new(
            "mktdata",
            socket.clone(),
            EgressEndpoint::new(PortRole::Mktdata, doc_source(), 13_000),
            FailureScope::Process,
        )));
        tee
    };
    let mut lost = open(TestFeed::NAME, &full);
    let mut sent = open(OtherFeed::NAME, &FakeSocket::new());

    lost.send(b"lost").expect("a full buffer is absorbed");
    sent.send(b"sent")
        .expect("and the other feed's socket has room");

    let would_block = |feed| {
        sample(
            &metrics,
            "dz_publisher_egress_errors_total",
            &[
                ("port_role", "mktdata"),
                ("feed", feed),
                ("reason", "send_would_block"),
            ],
        )
    };
    assert_eq!(would_block(TestFeed::NAME), 1, "counted under its feed");
    assert_eq!(
        sent.live(),
        1,
        "the other feed's member took its datagram and is still live"
    );
    let rendered = metrics.render();
    assert!(
        !rendered
            .lines()
            .any(|line| line.contains("feed=\"other-feed\"") && line.contains("send_would_block")),
        "nothing was lost on the other feed, so nothing is counted there:\n{rendered}"
    );
}

#[test]
fn an_essential_members_failure_is_reported_between_ticks_rather_than_returned() {
    // The design distinguishes a transmitter whose failure ends the process
    // from one that darkens only its own channel. The distinction survives the
    // absorbing: the failure is not the send's outcome, and it is not lost
    // either — it waits where the runtime's guard reads it, between ticks,
    // rather than exiting halfway through a fan-out and abandoning the
    // datagrams the other members already took.
    let metrics = metrics(&[PortRole::Mktdata], &[7]);
    let wire = FakeSink::essential("wire");
    let copy = FakeSink::new("reference-stream");
    wire.always(Verdict::Broken);

    let mut tee = Tee::new(TestFeed::NAME, PortRole::Mktdata, Arc::clone(&metrics));
    tee.add(wire.boxed());
    tee.add(copy.boxed());
    assert_eq!(tee.failure_scope(), FailureScope::Process);

    tee.send(b"datagram").expect("absorbed");

    assert_eq!(tee.process_failure(), Some("wire"));
    assert_eq!(copy.accepted().len(), 1, "the other member still got it");
}

#[test]
fn a_channel_scoped_members_failure_is_not_reported_as_a_process_failure() {
    let metrics = metrics(&[PortRole::Mktdata], &[7]);
    let copy = FakeSink::new("reference-stream");
    copy.always(Verdict::Broken);

    let mut tee = Tee::new(TestFeed::NAME, PortRole::Mktdata, Arc::clone(&metrics));
    tee.add(copy.boxed());
    assert_eq!(tee.failure_scope(), FailureScope::Channel);

    tee.send(b"datagram").expect("absorbed");

    assert_eq!(tee.process_failure(), None);
}

#[test]
fn a_fan_out_with_nothing_live_left_reports_that_it_has_nowhere_to_send() {
    // The one outcome that *is* returned, because it is not a member's failure
    // but the absence of any destination: there is no other member whose
    // delivery a caller's reaction could damage.
    let metrics = metrics(&[PortRole::Mktdata], &[7]);
    let only = FakeSink::new("wire");
    only.always(Verdict::Broken);

    let mut tee = Tee::new(TestFeed::NAME, PortRole::Mktdata, Arc::clone(&metrics));
    tee.add(only.boxed());

    tee.send(b"first").expect("the failure itself is absorbed");
    let error = tee
        .send(b"second")
        .expect_err("with nothing live, there is nowhere to send");

    assert!(matches!(error, SinkError::NotRegistered));
    assert_eq!(error.reason(), EgressErrorReason::NotRegistered);
    assert_eq!(tee.live(), 0);
}

#[test]
fn an_empty_fan_out_reports_that_it_has_nowhere_to_send() {
    let metrics = metrics(&[PortRole::Mktdata], &[7]);
    let mut tee = Tee::new(TestFeed::NAME, PortRole::Mktdata, metrics);

    assert!(matches!(
        tee.send(b"datagram"),
        Err(SinkError::NotRegistered)
    ));
}

#[test]
fn every_live_member_receives_the_same_bytes() {
    // The seam a reference stream hangs off is only useful if the copy is the
    // datagram, byte for byte: a consumer of the copy decodes it with the same
    // decoder a subscriber uses.
    let metrics = metrics(&[PortRole::Mktdata], &[7]);
    let wire = FakeSink::new("wire");
    let copy = FakeSink::new("reference-stream");

    let mut tee = Tee::new(TestFeed::NAME, PortRole::Mktdata, Arc::clone(&metrics));
    tee.add(wire.boxed());
    tee.add(copy.boxed());

    let mut egress = ChannelEgress::<TestFeed, _>::new(
        EgressEndpoint::new(PortRole::Mktdata, doc_source(), 13_000),
        tee,
        Arc::clone(&metrics),
        common::SOURCE_ID,
        ResetCount(1),
        MTU,
    );
    assert!(egress.register(7));
    egress
        .push(7, &Small, EgressMessageType::Quote, 0)
        .expect("push");
    egress.flush(7, 0).expect("flush");

    assert_eq!(wire.accepted(), copy.accepted());
    assert_eq!(wire.accepted().len(), 1);
}

#[test]
fn a_fan_out_collapse_reaches_the_composer_as_a_countable_error() {
    // The composer counts what it receives, and the fan-out counts what it
    // absorbs, so nothing is counted twice: one `socket_error` from the
    // member's failure, one `not_registered` from the send that then had
    // nowhere to go.
    let metrics = metrics(&[PortRole::Mktdata], &[7]);
    let only = FakeSink::new("wire");
    only.always(Verdict::Broken);
    let mut tee = Tee::new(TestFeed::NAME, PortRole::Mktdata, Arc::clone(&metrics));
    tee.add(only.boxed());

    let mut egress = ChannelEgress::<TestFeed, _>::new(
        EgressEndpoint::new(PortRole::Mktdata, doc_source(), 13_000),
        tee,
        Arc::clone(&metrics),
        common::SOURCE_ID,
        ResetCount(1),
        MTU,
    );
    assert!(egress.register(7));

    egress
        .push(7, &Small, EgressMessageType::Quote, 0)
        .expect("push");
    egress.flush(7, 0).expect("the first failure is absorbed");
    egress
        .push(7, &Small, EgressMessageType::Quote, 0)
        .expect("push");
    let error = egress
        .flush(7, 0)
        .expect_err("the second has nowhere to go");

    assert!(matches!(
        error,
        EgressError::Sink {
            source: SinkError::NotRegistered
        }
    ));
    assert_eq!(
        sample(
            &metrics,
            "dz_publisher_egress_errors_total",
            &[("port_role", "mktdata"), ("reason", "socket_error")],
        ),
        1,
    );
    assert_eq!(
        sample(
            &metrics,
            "dz_publisher_egress_errors_total",
            &[("port_role", "mktdata"), ("reason", "not_registered")],
        ),
        1,
    );
}

#[test]
fn a_reference_stream_whose_consumer_has_not_started_keeps_its_place_in_the_fan_out() {
    // **The startup order this stream is built for.** A recorder that is not
    // running yet answers every `sendto` with `ENOENT`, and one that restarted
    // leaving its socket file behind answers `ECONNREFUSED`. Both used to be
    // counted as non-transient, so the member was dropped on the publisher's
    // first datagram and nothing ever restored it: the reference stream was over
    // for the life of the process, silently, in exactly the case the module
    // documentation says costs only the datagrams that were missed.
    let metrics = metrics(&[PortRole::Mktdata], &[7]);
    let wire = FakeSink::new("wire");
    let absent = std::env::temp_dir().join(format!(
        "dz-fanout-absent-{}-{:?}.sock",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_file(&absent);

    let mut tee = Tee::new(TestFeed::NAME, PortRole::Mktdata, Arc::clone(&metrics));
    tee.add(wire.boxed());
    tee.add(Box::new(
        ReferenceStream::open("reference-stream", &absent).expect("an unbound socket"),
    ));

    for _ in 0..3 {
        tee.send(b"datagram")
            .expect("a member's failure is absorbed");
    }

    assert_eq!(
        tee.live(),
        2,
        "the recorder has not gone away; it is not up"
    );
    assert_eq!(tee.dropped().count(), 0);
    assert_eq!(
        tee.absorbed_failures(),
        3,
        "offered on every datagram, because the next one may arrive",
    );
    assert_eq!(wire.accepted().len(), 3, "the wire is untouched by it");
    assert_eq!(
        sample(
            &metrics,
            "dz_publisher_egress_errors_total",
            &[("port_role", "mktdata"), ("reason", "socket_error")],
        ),
        3,
        "counted every time, under the label a failed send to a socket has",
    );
}

#[test]
fn a_datagram_an_absorbed_would_block_lost_is_not_a_packed_datagram() {
    // The fan-out absorbs a full send buffer and answers `Ok`, with the route
    // up. The datagram never left the host, so the messages-per-datagram
    // histogram must not count it; the one after it, accepted, it must.
    let metrics = metrics(&[PortRole::Mktdata], &[7]);
    let wire = FakeSink::essential("wire");
    wire.script([Verdict::WouldBlock, Verdict::Accept]);
    let mut tee = Tee::new(TestFeed::NAME, PortRole::Mktdata, Arc::clone(&metrics));
    tee.add(wire.boxed());
    let mut egress = ChannelEgress::<TestFeed, _>::new(
        EgressEndpoint::new(PortRole::Mktdata, doc_source(), 30001),
        tee,
        Arc::clone(&metrics),
        common::SOURCE_ID,
        ResetCount(1),
        MTU,
    );
    assert!(egress.register(7));
    let observed = |metrics: &dz_publisher_metrics::PublisherMetrics| {
        sample(
            metrics,
            "dz_publisher_egress_messages_per_datagram_count",
            &[("port_role", "mktdata")],
        )
    };

    egress
        .push(7, &Small, EgressMessageType::Quote, 0)
        .expect("push");
    egress
        .flush(7, 0)
        .expect("the fan-out absorbs the full buffer");
    assert_eq!(wire.accepted_count(), 0, "nothing left the host");
    assert_eq!(
        observed(&metrics),
        0,
        "a datagram that never left was counted"
    );

    egress
        .push(7, &Small, EgressMessageType::Quote, 0)
        .expect("push");
    egress.flush(7, 0).expect("sent");
    assert_eq!(wire.accepted_count(), 1);
    assert_eq!(observed(&metrics), 1);
}

#[test]
fn a_datagram_lost_inside_a_push_is_counted_as_undelivered() {
    // A push that does not fit sends the open datagram from inside the call,
    // so its caller never sees the fan-out's word on that datagram. The
    // composer keeps the count instead, for a caller whose datagrams must all
    // arrive. The recovery snapshot that releases a hold is the one that
    // reads it.
    let metrics = metrics(&[PortRole::Mktdata], &[7]);
    let wire = FakeSink::essential("wire");
    wire.script([Verdict::WouldBlock, Verdict::Accept]);
    let mut tee = Tee::new(TestFeed::NAME, PortRole::Mktdata, Arc::clone(&metrics));
    tee.add(wire.boxed());
    let mut egress = ChannelEgress::<TestFeed, _>::new(
        EgressEndpoint::new(PortRole::Mktdata, doc_source(), 30001),
        tee,
        Arc::clone(&metrics),
        common::SOURCE_ID,
        ResetCount(1),
        MTU,
    );
    assert!(egress.register(7));

    // Four fill a datagram; the fifth sends it, into a full buffer.
    for _ in 0..5 {
        egress
            .push(7, &Big, EgressMessageType::Quote, 0)
            .expect("the fan-out absorbs the full buffer");
    }
    assert_eq!(wire.accepted_count(), 0, "nothing left the host");
    assert_eq!(egress.undelivered(), 1);
    assert_eq!(egress.delivered_bytes(), 0, "a lost datagram's bytes");

    egress.flush(7, 0).expect("sent");
    assert_eq!(wire.accepted_count(), 1);
    assert_eq!(egress.undelivered(), 1, "a delivered datagram was counted");
    assert_eq!(
        egress.delivered_bytes(),
        wire.accepted()[0].len() as u64,
        "the delivered datagram's bytes, header included"
    );
}

#[test]
fn a_nested_fan_out_that_absorbed_a_full_buffer_did_not_deliver() {
    // A member that is itself a fan-out answers `Ok` for a datagram it lost to
    // a full buffer. The parent must take its member's word on delivery, not
    // its `Ok`, or a datagram that reached no destination counts as sent.
    let metrics = metrics(&[PortRole::Mktdata], &[7]);
    let wire = FakeSink::essential("wire");
    wire.script([Verdict::WouldBlock, Verdict::Accept]);
    let mut inner = Tee::new(TestFeed::NAME, PortRole::Mktdata, Arc::clone(&metrics));
    inner.add(wire.boxed());
    let mut outer = Tee::new(TestFeed::NAME, PortRole::Mktdata, Arc::clone(&metrics));
    outer.add(Box::new(inner));

    outer.send(b"lost").expect("absorbed twice over");
    assert_eq!(wire.accepted_count(), 0);
    assert!(!outer.delivered(), "the nested fan-out delivered nothing");

    outer.send(b"sent").expect("sent");
    assert_eq!(wire.accepted_count(), 1);
    assert!(outer.delivered());
}

#[test]
fn a_dropped_essential_member_is_not_delivery_by_a_surviving_auxiliary_one() {
    // The essential member fails hard and is dropped. An auxiliary member
    // still takes every datagram, but nothing reaches the wire: the fan-out
    // must not say it delivered, or that the datagram reached the wire, while
    // the runtime's guard has yet to stop the publisher.
    let metrics = metrics(&[PortRole::Mktdata], &[7]);
    let wire = FakeSink::essential("wire");
    wire.always(Verdict::Broken);
    let recording = FakeSink::new("recording");
    let mut tee = Tee::new(TestFeed::NAME, PortRole::Mktdata, Arc::clone(&metrics));
    tee.add(wire.boxed());
    tee.add(recording.boxed());

    tee.send(b"first").expect("absorbed");
    assert!(!tee.delivered(), "the essential member refused it");
    tee.send(b"second")
        .expect("the auxiliary member is still live");
    assert_eq!(recording.accepted_count(), 2);
    assert!(!tee.delivered(), "only the auxiliary member took it");
    assert!(!tee.reached_wire(), "nothing reached the wire");
}
