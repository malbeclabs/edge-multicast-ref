//! The second archive shape: a venue's own upstream messages, length-delimited.
//!
//! The rest of this crate writes pcapng, one Enhanced Packet Block per
//! datagram. That shape cannot hold what arrives where a venue's own bytes do:
//! there are no link headers to record, no destination group, no port role, no
//! capture-handle drop count, and no datagram boundaries to preserve. What
//! there is, per message, is the bytes exactly as they arrived, the connection
//! that delivered them, and a receive stamp.
//!
//! # The layout is `dz-recorder-upstream`'s
//!
//! The record layout, the writer and the reader live in `dz-recorder-upstream`,
//! with `UPSTREAM-OBJECT-FORMAT.md` beside it, so that a publisher replaying a
//! recording can read one without linking this crate's `zstd` and
//! `pcap-file`. Every item there is re-exported here, so a path through
//! `dz_recorder_archive::upstream` names the same type it always did. What
//! stays here is what uses this crate's own policy: [`publish`], the
//! [`UpstreamManifest`] beside the object, and [`upstream_object_extension`].
//!
//! # What is reused rather than written twice
//!
//! [`Compression`], [`RotationPolicy`](crate::rotate::RotationPolicy),
//! [`object_key`](crate::object_key::object_key) and
//! [`seal`](crate::compress::seal) are the archive tier's own policy for how an
//! object is compressed, when a segment rotates, where the object lands and how
//! it is digested. A second set of answers to those four questions is how two
//! archives in one repository come to disagree about retention, so neither
//! this module nor the layout crate declares any of them.
//! The manifest beside the object is written through the same
//! `write_and_sync` the pcapng side publishes with, so there is one place the
//! `sync_all` before the rename can be forgotten rather than two.
//!
//! The object key and its `sha256` are what a derivation is idempotent on, so
//! they are produced by [`publish`] at publication and are **not** derived at
//! read time: a reader that hashed the bytes it had just decompressed would be
//! answering a different question from the one the manifest answers, and a
//! truncated object would still have a digest.

use std::fs;
use std::path::{Path, PathBuf};

use dz_recorder_core::SinkError;
use serde::{Deserialize, Serialize};

use crate::compress::{seal, write_and_sync, Compression};
use crate::object_key::object_key;

pub use dz_recorder_upstream::{
    max_upstream_message_bytes, RecvTsKindLabel, UpstreamConnection, UpstreamFormatError,
    UpstreamMessage, UpstreamObjectReader, UpstreamRecord, UpstreamSegmentWriter,
    MAX_UPSTREAM_CONNECTIONS, MAX_UPSTREAM_MESSAGE_BYTES, MAX_UPSTREAM_MESSAGE_BYTES_V1,
    OLDEST_UPSTREAM_FORMAT_VERSION, UPSTREAM_FORMAT_VERSION, UPSTREAM_MAGIC,
    UPSTREAM_OBJECT_EXTENSION,
};

/// The extension of the object that lands, compression included.
#[must_use]
pub fn upstream_object_extension(compression: Compression) -> String {
    format!("{UPSTREAM_OBJECT_EXTENSION}{}", compression.suffix())
}

/// What a reader can answer about an upstream object without opening it.
///
/// The same arrangement as the pcapng side's [`SegmentManifest`](crate::SegmentManifest):
/// every field is computed from state the writer already held while the segment
/// was open, and the key, the digest and the byte count are filled in at
/// publication. Nothing here re-reads the object — a manifest produced by
/// reading the object back would be a second decode of the same bytes, and the
/// only thing it could add is a second opportunity to disagree.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpstreamManifest {
    /// The layout the object is written in, restated where a reader deciding
    /// whether it can read the object at all will look.
    pub format_version: u16,
    pub site: String,
    pub recorder: String,
    pub env: String,
    /// The feed specification's name — never a venue. It is the first partition
    /// of the object key, so it is the recorder's to state and not a shipper's
    /// to infer.
    pub feed: String,
    /// Which observation point this recording is, as `site` names a host.
    ///
    /// Carried in the manifest so that a derivation is handed it rather than
    /// composing it from two other fields in a way each caller could compose
    /// differently.
    pub observation: String,
    /// The connections the object declares, in the order its records index
    /// them.
    pub connections: Vec<UpstreamConnection>,
    pub segment_seq: u64,
    pub start_ns: u64,
    pub end_ns: u64,
    pub message_count: u64,
    /// Filled in at publication.
    pub object_key: String,
    /// Filled in at publication. Hex, lower case, of the bytes that landed.
    pub sha256: String,
    /// Filled in at publication.
    pub byte_count: u64,
}

impl UpstreamManifest {
    /// The manifest as the file beside the object holds it.
    ///
    /// # Errors
    ///
    /// [`SinkError::Encode`] when the manifest cannot be serialised.
    pub fn to_json(&self) -> Result<String, SinkError> {
        serde_json::to_string_pretty(self).map_err(|e| SinkError::Encode(e.to_string()))
    }
}

/// A published upstream object and the manifest that describes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishedUpstreamObject {
    /// Where the object landed.
    pub path: PathBuf,
    /// The manifest, with the key, the digest and the byte count filled in.
    pub manifest: UpstreamManifest,
}

/// Compresses, digests and publishes one closed upstream segment.
///
/// Reuses [`seal`](crate::compress::seal) — the archive tier's own
/// compress-and-hash — and [`object_key`], its own layout, so that the two
/// archive shapes cannot come to disagree about either. What is added is the
/// name: [`upstream_object_extension`] rather than the pcapng one.
///
/// The digest is of the object **that lands**, compression included, because
/// integrity and idempotent reprocessing key on `(object key, sha256)`.
///
/// # Errors
///
/// [`SinkError`] when the segment cannot be read, the object cannot be written,
/// or the manifest cannot be serialised or moved. The segment is left where it
/// is on failure: a partial publication that also removed the segment
/// would destroy the only copy of the window. Everything the attempt itself
/// created is removed, which is [`clean_up`]'s whole job.
pub fn publish(
    source: &Path,
    completed_dir: &Path,
    draft: UpstreamManifest,
    compression: Compression,
) -> Result<PublishedUpstreamObject, SinkError> {
    fs::create_dir_all(completed_dir).map_err(SinkError::Io)?;
    let names = Names::of(&draft, completed_dir, compression);
    // What the failure path is allowed to remove under the *final* manifest
    // name, which is the one name a previous publication can also be holding.
    let mut installed = Installed::default();
    match assemble(
        source,
        completed_dir,
        draft,
        compression,
        &names,
        &mut installed,
    ) {
        Ok(published) => Ok(published),
        Err(e) => {
            clean_up(completed_dir, &names, &installed);
            Err(e)
        }
    }
}

/// What one publication attempt has put under a name that outlives it.
///
/// Only the final manifest needs recording. The temporaries are this attempt's
/// by construction — their names carry a leading dot and are rebuilt from the
/// same draft — so no other publication can be holding them, and removing them
/// is unconditional. The final manifest is the one name a *previous*
/// publication of the same window can already be holding, and
/// [`clean_up`] says what that costs.
#[derive(Default)]
struct Installed {
    /// Set the moment the manifest rename returns, and never otherwise.
    manifest: bool,
}

/// Every name one publication touches, built once so the failure path can reach
/// the same files the success path made.
///
/// The pcapng side's arrangement, and for the reason it has one: a cleanup that
/// spelled these a second time is a cleanup that can come to spell one of them
/// differently, and the file it then fails to remove is a full-size object.
struct Names {
    /// The name the object carries inside `completed_dir`. The key it lands
    /// under in object storage is the manifest's, and it is not this.
    file_name: String,
    manifest_name: String,
    object_tmp: PathBuf,
    manifest_tmp: PathBuf,
}

impl Names {
    fn of(draft: &UpstreamManifest, completed_dir: &Path, compression: Compression) -> Self {
        let file_name = format!(
            "{}-{}-{}.{}",
            draft.start_ns,
            draft.end_ns,
            draft.segment_seq,
            upstream_object_extension(compression)
        );
        let manifest_name = format!("{file_name}.manifest.json");
        Self {
            object_tmp: completed_dir.join(format!(".{file_name}.tmp")),
            manifest_tmp: completed_dir.join(format!(".{manifest_name}.tmp")),
            file_name,
            manifest_name,
        }
    }
}

/// Seals the object, writes the manifest, and publishes both by moving.
///
/// Split out so that [`publish`] has exactly one failure path and
/// [`clean_up`] covers all of it. Inline, every `?` between the seal and the
/// last move was an exit of its own that left the sealed object behind.
fn assemble(
    source: &Path,
    completed_dir: &Path,
    draft: UpstreamManifest,
    compression: Compression,
    names: &Names,
    installed: &mut Installed,
) -> Result<PublishedUpstreamObject, SinkError> {
    let (byte_count, sha256) = seal(source, &names.object_tmp, compression)?;

    let mut manifest = draft;
    manifest.object_key = object_key(
        &manifest.feed,
        &manifest.env,
        &manifest.site,
        &manifest.recorder,
        manifest.start_ns,
        &names.file_name,
    );
    manifest.byte_count = byte_count;
    manifest.sha256 = crate::compress::hex(&sha256);

    let json = manifest.to_json()?;
    write_and_sync(&names.manifest_tmp, json.as_bytes())?;

    // The manifest lands first and the object second, as the pcapng side does
    // it, so a manifest that survives a failed object move is cleaned up rather
    // than left as a row pointing at nothing.
    fs::rename(
        &names.manifest_tmp,
        completed_dir.join(&names.manifest_name),
    )
    .map_err(SinkError::Io)?;
    // From here the final manifest is this attempt's, so the failure path may
    // remove it. Before this line it belongs to whatever was already there.
    installed.manifest = true;
    let path = completed_dir.join(&names.file_name);
    fs::rename(&names.object_tmp, &path).map_err(SinkError::Io)?;

    Ok(PublishedUpstreamObject { path, manifest })
}

/// Removes what a publication that could not land would otherwise leave.
///
/// Without this, a `completed_dir` that cannot be written to leaks one **sealed
/// full-size object** per rotation, and the temporary manifest beside it: files
/// the watermark does not account for and eviction cannot reach, which is an
/// unbounded disk out of a storage outage. That is the failure the pcapng
/// side's own `clean_up` says it exists to prevent, and the way it was reached
/// here is that every `?` between the seal and the final move was an exit of
/// its own.
///
/// One thing the pcapng side does is deliberately absent here: it retains the
/// segment under the name the budget accounts for, because its success path
/// *removes* the segment and its failure path is the only place the window
/// survives. This path never removes the segment at all — [`publish`] states as
/// much — so there is nothing to retain and no second name to give it.
///
/// # It removes only what this attempt created
///
/// THE FINAL MANIFEST IS REMOVED ONLY WHEN THIS ATTEMPT INSTALLED IT, and that
/// condition is the whole of [`Installed`]. A publication's name is
/// `(start_ns, end_ns, segment_seq, compression)` and nothing else, so a second
/// publication of the same window — a retry after a transient failure, the
/// thing this crate's own idempotent reprocessing is built around — computes
/// the *same* final manifest name as the publication that already succeeded.
///
/// Unconditionally removing that name meant a retry that failed anywhere before
/// its own manifest rename deleted the manifest of the publication that had
/// landed, while leaving that publication's object in place. What is left is a
/// full-size object with no manifest: to a reader the window never happened,
/// and the bytes are unreachable and unaccounted, which is the same leak this
/// function exists to prevent reached from the other direction. The failure was
/// transient and the loss was not.
///
/// The temporaries need no such condition: their names carry a leading dot and
/// are this attempt's by construction, so removing them is unconditional.
fn clean_up(completed_dir: &Path, names: &Names, installed: &Installed) {
    let _ = fs::remove_file(&names.object_tmp);
    let _ = fs::remove_file(&names.manifest_tmp);
    // A manifest lands before its object, so one that survives a failed object
    // move is a row pointing at nothing — but only this attempt's. One a
    // previous publication installed is that publication's metadata, and its
    // object is still beside it.
    if installed.manifest {
        let _ = fs::remove_file(completed_dir.join(&names.manifest_name));
    }
}
