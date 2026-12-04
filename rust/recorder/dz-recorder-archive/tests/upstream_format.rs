//! The venue-side archive shape: its name, its rotation and its publication.
//!
//! The layout itself, round-tripped and refused, is held by
//! `dz-recorder-upstream`'s own tests. These write into a `Vec<u8>` through the
//! re-exported writer, and the publication tests need a directory to move a
//! file into. No socket, no privilege, no venue.
#![forbid(unsafe_code)]

use dz_recorder_archive::upstream::{
    publish, upstream_object_extension, UpstreamConnection, UpstreamFormatError, UpstreamManifest,
    UpstreamObjectReader, UpstreamRecord, UpstreamSegmentWriter, OLDEST_UPSTREAM_FORMAT_VERSION,
    UPSTREAM_FORMAT_VERSION, UPSTREAM_OBJECT_EXTENSION,
};
use dz_recorder_archive::{Compression, RotationPolicy};
use dz_recorder_core::{RecvTsKind, SinkError};

const KEY: &str = "feed=top-of-book/env=test/site=site-1/recorder=recorder-1/\
                   date=2026-09-09/hour=12/1-2-3.dzus";

/// The digest of some bytes, in the manifest's own notation.
fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    let mut out = String::with_capacity(64);
    for byte in Sha256::digest(bytes) {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

fn connections() -> Vec<UpstreamConnection> {
    vec![
        UpstreamConnection::new("mktdata", RecvTsKind::KernelSoftware),
        UpstreamConnection::new("catalogue", RecvTsKind::ApplicationFallback),
    ]
}

/// One message and everything the format states about it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Read {
    connection: String,
    recv_ts_kind: RecvTsKind,
    recv_ts_ns: u64,
    bytes: Vec<u8>,
}

fn write(messages: &[(u16, u64, Vec<u8>)]) -> Vec<u8> {
    let mut writer =
        UpstreamSegmentWriter::open(Vec::new(), &connections()).expect("the header is writable");
    for (connection, recv_ts_ns, bytes) in messages {
        writer
            .write_message(*connection, *recv_ts_ns, bytes)
            .expect("the message is writable");
    }
    writer.finish().expect("the segment flushes")
}

fn read_all(object: &[u8]) -> Result<Vec<Read>, UpstreamFormatError> {
    let mut reader = UpstreamObjectReader::open(KEY, object)?;
    let mut out = Vec::new();
    while let Some(message) = reader.next_message()? {
        out.push(Read {
            connection: message.connection.to_owned(),
            recv_ts_kind: message.recv_ts_kind,
            recv_ts_ns: message.recv_ts_ns,
            bytes: message.bytes.to_vec(),
        });
    }
    Ok(out)
}

/// This shape is not the pcapng one, and its name says so.
///
/// The extension is the only cheap discriminator an object store has, so a
/// shipper that put one shape under the other's extension would hand a pcapng
/// reader bytes it cannot refuse gracefully.
#[test]
fn the_object_extension_is_not_the_pcapng_one() {
    assert_eq!(UPSTREAM_OBJECT_EXTENSION, "dzus");
    assert_eq!(upstream_object_extension(Compression::None), "dzus");
    assert_eq!(
        upstream_object_extension(Compression::Zstd { level: 3 }),
        "dzus.zst"
    );
    for compression in [Compression::None, Compression::Zstd { level: 3 }] {
        assert_ne!(
            upstream_object_extension(compression),
            compression.extension(),
            "the two archive shapes land under one name"
        );
        // And the compression suffix itself is the same word in both, so the
        // two names cannot come to disagree about what zstd is called.
        assert!(
            compression.extension().ends_with(compression.suffix()),
            "{}",
            compression.extension()
        );
    }
}

/// **`next_record` can be matched through this crate alone.** The layout moved
/// to `dz-recorder-upstream`, and this module re-exports it so a path through
/// `dz_recorder_archive::upstream` names what it always did. A reader that
/// calls `next_record` has to match `UpstreamRecord` and may check a version
/// against `OLDEST_UPSTREAM_FORMAT_VERSION`; without either here it would need
/// the layout crate as a second dependency.
#[test]
fn next_record_is_matched_through_the_archive_facade() {
    let mut writer =
        UpstreamSegmentWriter::open(Vec::new(), &connections()).expect("the header is writable");
    writer
        .write_connected(0, 10)
        .expect("the record is writable");
    writer
        .write_message(0, 11, b"quote")
        .expect("the message is writable");
    let object = writer.finish().expect("the segment flushes");

    let mut reader = UpstreamObjectReader::open(KEY, &object[..]).expect("a readable header");
    // A reader that accepts every version from the oldest on accepts this one.
    assert!((OLDEST_UPSTREAM_FORMAT_VERSION..=UPSTREAM_FORMAT_VERSION)
        .contains(&reader.format_version()));
    let mut kinds = Vec::new();
    while let Some(record) = reader.next_record().expect("a readable record") {
        kinds.push(match record {
            UpstreamRecord::Connected { connection, .. } => format!("connected {connection}"),
            UpstreamRecord::Disconnected { connection, .. } => {
                format!("disconnected {connection}")
            }
            UpstreamRecord::Message(message) => format!("message {}", message.connection),
        });
    }
    assert_eq!(kinds, ["connected mktdata", "message mktdata"]);
}

/// Rotation is the datagram archive's own rule, and this writer keeps the number
/// the rule reads.
///
/// **The writer does not rotate.** It accounts for the bytes it has put on the
/// disk and states the window it covers, and the decision is the venue's own
/// binary's — which applies [`RotationPolicy`] rather than declaring a second
/// rule. So there are two halves and this holds them meeting: the policy's own
/// bounds, size or age whichever comes first, and the writer's accounting, which
/// is the value the size bound is read against.
///
/// The mutant the second half kills is a count that has drifted from the bytes
/// on the disk. The policy would then be exactly right about the wrong number:
/// a segment rotating at a size nobody configured, and objects whose uniformity
/// the analysis tier is entitled to assume.
#[test]
fn rotation_is_the_archive_tiers_own_policy_over_this_writers_own_count() {
    let policy = RotationPolicy {
        rotate_bytes: 1_000,
        rotate_interval: std::time::Duration::from_secs(60),
    };
    assert!(!policy.due(999, 0, 59_999_999_999));
    assert!(policy.due(1_000, 0, 0), "the size bound");
    assert!(policy.due(0, 0, 60_000_000_000), "the age bound");

    let mut writer =
        UpstreamSegmentWriter::open(Vec::new(), &connections()).expect("the header is writable");
    // The header is bytes on the disk too, and a segment holding only its header
    // is not due: an empty rotation is not published, so a policy that fired on
    // one would publish a window nobody observed.
    let header_only = writer.bytes_written();
    assert!(header_only > 0, "the header was not accounted for");
    assert!(!policy.due(header_only, 0, 0));

    let mut written = 0u64;
    while !policy.due(writer.bytes_written(), 0, 0) {
        writer
            .write_message(0, 1_700_000_000_000_000_000 + written, &[0x5Au8; 100])
            .expect("the message is writable");
        written += 1;
        assert!(written < 1_000, "the writer's own count is not moving");
    }
    // The window the manifest states, from the same accounting.
    assert_eq!(writer.start_ns(), Some(1_700_000_000_000_000_000));
    assert_eq!(
        writer.end_ns(),
        Some(1_700_000_000_000_000_000 + written - 1)
    );
    assert_eq!(writer.message_count(), written);

    let accounted = writer.bytes_written();
    let object = writer.finish().expect("the segment flushes");
    assert_eq!(
        accounted,
        object.len() as u64,
        "the size bound is read against a number that is not the bytes on the disk"
    );
    // And the object the rule fired on is one the reader reads whole.
    assert_eq!(
        read_all(&object).expect("a whole object reads").len() as u64,
        written
    );
}

/// A published object carries the key and the digest a derivation is idempotent
/// on, and the digest is of the bytes that landed.
///
/// **Both compressions, because the digest is of the object that lands.** Run
/// uncompressed only, this passes over a `seal` that hashed the segment instead
/// of the object: the two are the same bytes there, so a reader checking a
/// fetched `.dzus.zst` against the manifest would be the first to find out. The
/// zstd half is also where the frame checksum is, which is the difference
/// between an archive that can tell it has been damaged and one that decodes to
/// a different buffer with no error at all.
#[test]
fn a_published_object_carries_its_key_and_its_digest() {
    for compression in [Compression::None, Compression::Zstd { level: 3 }] {
        a_published_object_carries_its_key_and_its_digest_under(compression);
    }
}

fn a_published_object_carries_its_key_and_its_digest_under(compression: Compression) {
    let dir = tempfile::tempdir().expect("a temporary directory");
    let segment = dir.path().join("open.dzus");
    // Compressible and not tiny, so that the zstd path is a real encode rather
    // than a frame around three bytes.
    let object = write(&[
        (0, 1_700_000_000_000_000_000, b"one".to_vec()),
        (1, 1_700_000_000_000_000_000, vec![0x5Au8; 64 << 10]),
    ]);
    std::fs::write(&segment, &object).expect("the segment is writable");

    let completed = dir.path().join("completed");
    let published = publish(
        &segment,
        &completed,
        UpstreamManifest {
            format_version: UPSTREAM_FORMAT_VERSION,
            site: "site-1".to_owned(),
            recorder: "recorder-1".to_owned(),
            env: "test".to_owned(),
            feed: "top-of-book".to_owned(),
            observation: "site-1/recorder-1".to_owned(),
            connections: connections(),
            segment_seq: 3,
            start_ns: 1_700_000_000_000_000_000,
            end_ns: 1_700_000_000_000_000_000,
            message_count: 2,
            object_key: String::new(),
            sha256: String::new(),
            byte_count: 0,
        },
        compression,
    )
    .expect("the object publishes");

    // The Hive-partitioned key the datagram archive already produces, with this
    // shape's own extension on the end — and the compression suffix on that,
    // because the key names the object that landed.
    assert_eq!(
        published.manifest.object_key,
        format!(
            "feed=top-of-book/env=test/site=site-1/recorder=recorder-1/\
             date=2023-11-14/hour=22/1700000000000000000-1700000000000000000-3.{}",
            upstream_object_extension(compression)
        )
    );

    let landed = std::fs::read(&published.path).expect("the object landed");
    assert_eq!(
        published.manifest.byte_count,
        landed.len() as u64,
        "the byte count is not of the object that landed"
    );
    assert_eq!(published.manifest.sha256.len(), 64);
    assert!(
        published
            .manifest
            .sha256
            .chars()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()),
        "{}",
        published.manifest.sha256
    );
    // Of the bytes that landed, so a reader can check the object it fetched
    // without decompressing it first.
    assert_eq!(
        published.manifest.sha256,
        sha256_hex(&landed),
        "the digest is not of the object that landed"
    );

    match compression {
        Compression::None => assert_eq!(landed, object),
        Compression::Zstd { .. } => {
            assert!(
                landed.len() < object.len(),
                "the object landed uncompressed under a compression that declares zstd"
            );
            // The frame checksum, which is what lets a damaged object be
            // refused rather than decoded to a different buffer. Bit 2 of the
            // frame header descriptor, which is the byte after the magic.
            assert_eq!(&landed[..4], &[0x28, 0xB5, 0x2F, 0xFD], "a zstd frame");
            assert_eq!(
                landed[4] & 0x04,
                0x04,
                "the frame carries no content checksum"
            );
            // And it decompresses to the object the writer produced, message
            // for message.
            let decoded = zstd::stream::decode_all(&landed[..]).expect("the object decompresses");
            assert_eq!(decoded, object);
            assert_eq!(read_all(&decoded).expect("a whole object reads").len(), 2);
        }
    }

    // And the manifest is beside it, with the same key and digest, so a shipper
    // needs to know nothing about the layout.
    let manifest_path = published.path.with_file_name(format!(
        "{}.manifest.json",
        published
            .path
            .file_name()
            .expect("a file name")
            .to_string_lossy()
    ));
    let beside: UpstreamManifest = serde_json::from_str(
        &std::fs::read_to_string(&manifest_path).expect("the manifest landed"),
    )
    .expect("the manifest parses");
    assert_eq!(beside, published.manifest);
}

/// **Two objects of one window are told apart by their keys and never ordered
/// by them**, which is the property `009`'s occurrence window rests on and the
/// one it must not overstate.
///
/// `009` breaks a tie on equal receive stamps with `object_key` ahead of
/// `message_index`, because the record index restarts at zero in every object
/// and so orders nothing across two of them. What the key buys there is a
/// **total** order: it names one object and cannot collide, because the site
/// and the recorder are in it. What it does not buy is the objects' own order,
/// and this is the case that says so — the name's last component is
/// `segment_seq` written without padding, so a pair that reaches it compares
/// `1` against `9` and puts segment 10 ahead of segment 9.
///
/// The pair reaches it exactly where that tie-break is needed. `start_ns` and
/// `end_ns` are the smallest and the largest receive stamp the window saw, so
/// an object whose whole window fits inside one clock tick states one stamp for
/// both — and a rotation inside that tick hands the next object the same two,
/// leaving the sequence the only component that differs.
///
/// The mutant this kills is padding the component and leaving `009`'s paragraph
/// as it stands. The keys would then collate in the objects' order for objects
/// minted after the change and for no others, and the view would be resting on
/// which commit wrote an object — which is the dependence that paragraph exists
/// to refuse.
#[test]
fn two_objects_of_one_window_are_told_apart_by_their_keys_and_not_ordered_by_them() {
    let dir = tempfile::tempdir().expect("a temporary directory");
    let completed = dir.path().join("completed");
    // One stamp for the whole window, which is what a clock coarser than the
    // rotation produces and what makes both objects state the same two.
    let at = 1_700_000_000_000_000_000;

    let key_of = |segment_seq: u64| -> String {
        let segment = dir.path().join(format!("open-{segment_seq}.dzus"));
        std::fs::write(&segment, write(&[(0, at, b"one".to_vec())]))
            .expect("the segment is writable");
        publish(
            &segment,
            &completed,
            UpstreamManifest {
                format_version: UPSTREAM_FORMAT_VERSION,
                site: "site-1".to_owned(),
                recorder: "recorder-1".to_owned(),
                env: "test".to_owned(),
                feed: "top-of-book".to_owned(),
                observation: "site-1/recorder-1".to_owned(),
                connections: connections(),
                segment_seq,
                start_ns: at,
                end_ns: at,
                message_count: 1,
                object_key: String::new(),
                sha256: String::new(),
                byte_count: 0,
            },
            Compression::None,
        )
        .expect("the object publishes")
        .manifest
        .object_key
    };

    // In the order the recorder wrote them.
    let ninth = key_of(9);
    let tenth = key_of(10);

    // Everything ahead of the sequence agrees, because everything ahead of it
    // is the partition prefix and the window — which is what leaves the
    // comparison to the one unpadded component.
    assert_eq!(
        ninth.strip_suffix("-9.dzus"),
        tenth.strip_suffix("-10.dzus"),
        "the two keys differ in more than the sequence: {ninth} and {tenth}"
    );
    // And the object written second sorts first.
    assert!(
        tenth < ninth,
        "the sequence collates numerically after all: {tenth} then {ninth}"
    );
}

/// The draft a publication is handed, so a test that is about the failure path
/// does not restate twelve fields to get there.
fn draft() -> UpstreamManifest {
    UpstreamManifest {
        format_version: UPSTREAM_FORMAT_VERSION,
        site: "site-1".to_owned(),
        recorder: "recorder-1".to_owned(),
        env: "test".to_owned(),
        feed: "top-of-book".to_owned(),
        observation: "site-1/recorder-1".to_owned(),
        connections: connections(),
        segment_seq: 3,
        start_ns: 1_700_000_000_000_000_000,
        end_ns: 1_700_000_000_000_000_000,
        message_count: 1,
        object_key: String::new(),
        sha256: String::new(),
        byte_count: 0,
    }
}

/// **A publication that cannot land leaves nothing behind.**
///
/// The temporary object is a sealed, full-size copy of the segment, inside
/// `completed_dir` itself and under a name no manifest points at. One failed
/// rotation leaks one of them, so a storage outage leaks one per rotation for as
/// long as it lasts: files the watermark does not account for and eviction
/// cannot reach, which is an unbounded disk out of the outage the watermark
/// exists to survive — the failure the pcapng side's own `clean_up` says it is
/// there to prevent.
///
/// The fault is forced where a real one falls, between the seal and the moves,
/// by putting a *directory* where the manifest has to land: the rename that
/// publishes it then cannot succeed. The mutant this kills is any early return
/// between those two points — each one left the sealed object and the temporary
/// manifest in place, and the object rename was the only failure with a cleanup
/// of its own.
#[test]
fn a_publication_that_cannot_land_leaves_no_sealed_object_behind() {
    let dir = tempfile::tempdir().expect("a temporary directory");
    let segment = dir.path().join("open.dzus");
    // Not tiny, so that what a leak would cost is what a leak really costs.
    let object = write(&[(0, 1_700_000_000_000_000_000, vec![0x5Au8; 64 << 10])]);
    std::fs::write(&segment, &object).expect("the segment is writable");

    let completed = dir.path().join("completed");
    std::fs::create_dir_all(&completed).expect("the completed directory");
    let blocked = format!(
        "1700000000000000000-1700000000000000000-3.{}.manifest.json",
        upstream_object_extension(Compression::None)
    );
    std::fs::create_dir(completed.join(&blocked)).expect("the blocking directory");

    let error = publish(&segment, &completed, draft(), Compression::None)
        .expect_err("the manifest cannot be moved onto a directory");
    assert!(matches!(error, SinkError::Io(_)), "{error:?}");

    let mut left: Vec<String> = std::fs::read_dir(&completed)
        .expect("the completed directory reads")
        .map(|entry| {
            entry
                .expect("an entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .collect();
    left.sort();
    assert_eq!(
        left,
        vec![blocked],
        "a failed publication left files in completed_dir"
    );

    // And the segment is still where it was, which is the one thing the failure
    // path must never take: it is the only copy of the window.
    assert!(
        segment.exists(),
        "a failed publication removed the segment, which is the only copy of the window"
    );
}

/// **A failed retry does not take the manifest of the publication that landed.**
///
/// A publication's name is `(start_ns, end_ns, segment_seq, compression)`, so a
/// second publication of the same window computes the same final manifest name
/// as the first. That is not a corner: re-publication of one window is what
/// this crate's idempotent reprocessing is built around, and a retry after a
/// transient failure reaches it directly.
///
/// The cleanup therefore cannot treat that name as its own. Removing it
/// unconditionally deleted the manifest of the publication that had already
/// succeeded, while leaving that publication's object where it was — a
/// full-size object no manifest points at, which to a reader is a window that
/// never happened and to the watermark is bytes it does not account for. The
/// failure that triggered it was transient; the loss was not.
///
/// THE MUTANT THIS KILLS is the `installed.manifest` condition removed from
/// `clean_up`, which is how the code read before: the assertions below then
/// find the first publication's manifest gone and its object still there.
/// `a_publication_that_cannot_land_leaves_no_sealed_object_behind` does not
/// notice, because it publishes into an empty `completed_dir` where the name
/// this one is about belongs to nobody.
#[test]
fn a_failed_retry_leaves_an_earlier_publications_manifest_alone() {
    let dir = tempfile::tempdir().expect("a temporary directory");
    let segment = dir.path().join("open.dzus");
    let object = write(&[(0, 1_700_000_000_000_000_000, vec![0x5Au8; 4 << 10])]);
    std::fs::write(&segment, &object).expect("the segment is writable");

    let completed = dir.path().join("completed");

    // The publication that lands, and the manifest a reader now depends on.
    let published = publish(&segment, &completed, draft(), Compression::None)
        .expect("the first publication lands");
    let manifest_path = completed.join(format!(
        "1700000000000000000-1700000000000000000-3.{}.manifest.json",
        upstream_object_extension(Compression::None)
    ));
    let manifest_before =
        std::fs::read(&manifest_path).expect("the first publication wrote its manifest");
    assert!(
        published.path.exists(),
        "the first publication's object is the thing the manifest points at"
    );

    // The retry, failing before its own manifest could be written: the segment
    // it is told to read is not there. Same draft, so the same names.
    let error = publish(
        &dir.path().join("gone.dzus"),
        &completed,
        draft(),
        Compression::None,
    )
    .expect_err("a segment that is not there cannot be sealed");
    assert!(matches!(error, SinkError::Io(_)), "{error:?}");

    assert_eq!(
        std::fs::read(&manifest_path).ok().as_deref(),
        Some(manifest_before.as_slice()),
        "a failed retry removed the manifest of the publication that had landed, \
         leaving its object unreachable"
    );
    assert!(
        published.path.exists(),
        "a failed retry removed the object of the publication that had landed"
    );
}
