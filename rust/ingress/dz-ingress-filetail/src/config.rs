//! A file-tail block's `[source.upstream]` table, and its checks.
//!
//! The transport owns the table outright, as the polled transport owns its
//! own: `deny_unknown_fields`, so a misspelled key is a startup refusal and not
//! a default an operator did not know was in force. A file-tail block has no
//! keys of the venue's, because the adapter tells two series apart by the
//! block's name.

use std::path::Path;
use std::time::Duration;

use dz_ingress_core::{de_duration, parse_duration};
use serde::de::Error as _;
use serde::{Deserialize, Deserializer};

use crate::pattern::PathPattern;

/// `max_line_bytes` when the table does not state it: 64 MiB.
pub const DEFAULT_MAX_LINE_BYTES: u64 = 64 * 1024 * 1024;

/// The most `max_line_bytes` accepts: 1 GiB. Past that the number is a slip,
/// such as a byte count typed where a kilobyte count was meant, and honoring
/// it would let one line take a gigabyte of memory per buffer.
///
/// A line is one payload, and a recorder writes each payload into an upstream
/// object, whose bound is `dz_recorder_upstream::MAX_UPSTREAM_MESSAGE_BYTES`,
/// also 1 GiB. Raising this past that bound would let a publisher deliver a
/// line its recorder refuses. Neither crate depends on the other, so each pins
/// the number with a test that names the other.
pub const MOST_MAX_LINE_BYTES: u64 = 1024 * 1024 * 1024;

/// The shortest `jump_after` accepts. Below a second a value is a unit slip,
/// `"10ms"` for `"10s"`, and would jump on every scheduling hiccup.
pub const JUMP_AFTER_FLOOR: Duration = Duration::from_secs(1);

/// The `[source.upstream]` table of one `ingress = "filetail"` block.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileTailConfig {
    /// The path pattern naming every file of the series. Absolute. See
    /// [`PathPattern`].
    pub path: String,

    /// Where the first connect attaches. See [`Start`].
    #[serde(default)]
    pub start: Start,

    /// With `start = "offset"`, the file to attach to. Absolute, and a file of
    /// the series `path` describes.
    #[serde(default)]
    pub start_file: Option<String>,

    /// With `start = "offset"`, the byte of `start_file` to attach at. A byte
    /// inside a line moves forward to the start of the next one.
    #[serde(default)]
    pub start_byte: Option<u64>,

    /// The longest line delivered. A longer one ends the connection rather
    /// than arriving truncated: a payload is a whole line or nothing.
    #[serde(default = "default_max_line_bytes")]
    pub max_line_bytes: u64,

    /// How long the previous file is still read after the writer opens the
    /// next, measured from the last byte it yielded.
    #[serde(default = "default_rotation_grace", deserialize_with = "de_duration")]
    pub rotation_grace: Duration,

    /// How long the reader may spend connected and behind the live edge
    /// before the next connect jumps to it. See [`JumpAfter`].
    #[serde(default)]
    pub jump_after: JumpAfter,

    /// What happens at the live edge. See [`AtEnd`].
    #[serde(default)]
    pub at_end: AtEnd,
}

/// Where the first connect of a series attaches.
///
/// Only the first: a reconnect resumes at the cursor, because a short fault
/// should lose nothing and repeat nothing.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Start {
    /// The end of the newest file, moved forward to the next line start when
    /// the writer is mid-line. The default: a publisher that starts late
    /// publishes from now, not from the start of the hour.
    #[default]
    End,
    /// Byte 0 of the newest file.
    Beginning,
    /// `start_file` at `start_byte`.
    Offset,
}

/// What a connection does once it has read everything the writer wrote.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AtEnd {
    /// Wait for more. The default, and the only choice for a live writer.
    #[default]
    Wait,
    /// End the connection, and refuse the next connect. A test vehicle, and a
    /// way to read a copied series once.
    Stop,
}

/// `jump_after`: `"off"`, or a duration of at least a second.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JumpAfter {
    /// Never jump. A reader behind the writer reads everything, however
    /// late.
    Off,
    /// Jump to the live edge at the next connect once the reader has spent
    /// this long connected and behind it. The time adds up across
    /// connections and clears only at the live edge and at a jump, so a
    /// reader whose connection keeps ending while it is behind still jumps.
    /// Time disconnected does not count, so a reconnect after a backoff of
    /// any length resumes at the cursor.
    After(Duration),
}

impl Default for JumpAfter {
    fn default() -> Self {
        Self::After(Duration::from_secs(10))
    }
}

impl JumpAfter {
    /// The duration, when there is one.
    #[must_use]
    pub const fn duration(self) -> Option<Duration> {
        match self {
            Self::Off => None,
            Self::After(duration) => Some(duration),
        }
    }
}

impl<'de> Deserialize<'de> for JumpAfter {
    fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(de)?;
        if raw == "off" {
            return Ok(Self::Off);
        }
        parse_duration(&raw).map(Self::After).map_err(|reason| {
            D::Error::custom(format!(
                "{reason}; `jump_after` takes \"off\" or a duration such as \"10s\""
            ))
        })
    }
}

fn default_max_line_bytes() -> u64 {
    DEFAULT_MAX_LINE_BYTES
}

fn default_rotation_grace() -> Duration {
    Duration::from_secs(5)
}

/// A table this transport cannot run, refused at load.
///
/// Every message names the key and what would have been accepted, so the
/// operator's next edit is in the message.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ConfigError {
    /// A path key that is not absolute. The publisher's working directory is
    /// not the writer's, so a relative path names a file nobody meant.
    #[error("`[source.upstream] {key} = \"{path}\"` is not an absolute path; state it from `/`")]
    PathNotAbsolute { key: &'static str, path: String },

    /// A `path` that does not parse as a pattern.
    #[error(
        "`[source.upstream] path = \"{path}\"` is not a usable pattern: {reason}. A pattern is an \
         absolute path whose components may hold `{{yyyy}}`, `{{mm}}`, `{{dd}}`, `{{HH}}` or \
         `{{H}}`, and `{{seq}}`, each at most once and in that order"
    )]
    PathInvalid { path: String, reason: &'static str },

    /// A `start_file` the pattern does not match: the reader would wait on a
    /// file it never considers part of the series.
    #[error(
        "`[source.upstream] start_file = \"{start_file}\"` is not a file of the series \
         `path = \"{path}\"` describes; name a file the pattern matches"
    )]
    StartFileOutsidePattern { start_file: String, path: String },

    /// `start = "offset"` without both keys it reads.
    #[error(
        "`[source.upstream] start = \"offset\"` needs both `start_file` and `start_byte`; state \
         both, or use `start = \"end\"` or `\"beginning\"`"
    )]
    OffsetKeysMissing,

    /// `start_file` or `start_byte` where nothing reads them. A key nobody
    /// reads is one an operator believes is doing something.
    #[error(
        "`[source.upstream] start_file` and `start_byte` are read only with \
         `start = \"offset\"`; remove them, or set `start = \"offset\"`"
    )]
    OffsetKeysWithoutOffset,

    /// `max_line_bytes = 0`, which would refuse every line.
    #[error(
        "`[source.upstream] max_line_bytes` must be greater than 0 and at most 1073741824 \
         (1 GiB); the default is 67108864 (64 MiB)"
    )]
    ZeroMaxLine,

    /// `max_line_bytes` above [`MOST_MAX_LINE_BYTES`].
    #[error(
        "`[source.upstream] max_line_bytes = {stated}` is above the most accepted, {most} \
         (1 GiB); a larger value is taken for a slip"
    )]
    MaxLineTooLarge { stated: u64, most: u64 },

    /// `rotation_grace = "0s"`, which would drop every line a writer finishes
    /// in the old file after opening the next.
    #[error("`[source.upstream] rotation_grace` must be greater than zero; the default is \"5s\"")]
    ZeroGrace,

    /// `jump_after` below [`JUMP_AFTER_FLOOR`].
    #[error(
        "`[source.upstream] jump_after = {stated:?}` is below the floor of 1s; state \"off\" or a \
         duration of at least \"1s\""
    )]
    JumpAfterBelowFloor { stated: Duration },
}

impl FileTailConfig {
    /// Checks every rule the table states, in the order of its keys.
    ///
    /// # Errors
    ///
    /// The first [`ConfigError`] found.
    pub fn check(&self) -> Result<(), ConfigError> {
        self.pattern().map(drop)
    }

    /// Checks the table and returns its parsed pattern, which the transport
    /// keeps.
    pub(crate) fn pattern(&self) -> Result<PathPattern, ConfigError> {
        if !Path::new(&self.path).is_absolute() {
            return Err(ConfigError::PathNotAbsolute {
                key: "path",
                path: self.path.clone(),
            });
        }
        let pattern =
            PathPattern::parse(&self.path).map_err(|reason| ConfigError::PathInvalid {
                path: self.path.clone(),
                reason,
            })?;
        match (self.start, &self.start_file, self.start_byte) {
            (Start::Offset, Some(start_file), Some(_)) => {
                if !Path::new(start_file).is_absolute() {
                    return Err(ConfigError::PathNotAbsolute {
                        key: "start_file",
                        path: start_file.clone(),
                    });
                }
                if pattern.key_of(Path::new(start_file)).is_none() {
                    return Err(ConfigError::StartFileOutsidePattern {
                        start_file: start_file.clone(),
                        path: self.path.clone(),
                    });
                }
            }
            (Start::Offset, _, _) => return Err(ConfigError::OffsetKeysMissing),
            (_, None, None) => {}
            (_, _, _) => return Err(ConfigError::OffsetKeysWithoutOffset),
        }
        if self.max_line_bytes == 0 {
            return Err(ConfigError::ZeroMaxLine);
        }
        if self.max_line_bytes > MOST_MAX_LINE_BYTES {
            return Err(ConfigError::MaxLineTooLarge {
                stated: self.max_line_bytes,
                most: MOST_MAX_LINE_BYTES,
            });
        }
        if self.rotation_grace.is_zero() {
            return Err(ConfigError::ZeroGrace);
        }
        if let JumpAfter::After(stated) = self.jump_after {
            if stated < JUMP_AFTER_FLOOR {
                return Err(ConfigError::JumpAfterBelowFloor { stated });
            }
        }
        Ok(pattern)
    }
}
