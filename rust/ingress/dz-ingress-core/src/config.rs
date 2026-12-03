//! The `[ingress]` section, parsed here so that it cannot be spelled two ways.
//!
//! Six values appear in every existing publisher and most are spelled two or
//! three ways each. The rule that fixes it is that each shared crate parses its
//! own section: keys, types and defaults then cannot drift between venues,
//! because there is one implementation of them.
//!
//! What this crate does *not* do is load a file. The runtime owns the document
//! and hands this section over, so nothing here needs a TOML parser — only a
//! deserializer.

use std::num::NonZeroUsize;
use std::time::Duration;

use serde::de::Error as _;
use serde::{Deserialize, Deserializer};

use crate::backoff::BackoffPolicy;
use crate::error::ConfigError;
use crate::kind::Kind;
use crate::limit::RateLimiter;

/// The `[ingress]` table.
///
/// `deny_unknown_fields`, and that is the load-bearing attribute rather than a
/// tidiness one: a publisher in the audit had a misspelled section parse
/// cleanly, fall back to a default, and run a transport its operator did not
/// believe it was running. A key nobody reads is the same failure one level
/// down.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IngressConfig {
    /// Which transport, for a publisher with one source.
    ///
    /// **Optional, and still with no default.** A publisher may name its
    /// transport here or once per `[[source]]` block, and naming it in both
    /// places is refused rather than resolved in favour of one — a key that is
    /// read only when another is absent is a key an operator cannot reason
    /// about. Naming it in neither is refused too, and the error says both
    /// ways of stating it. See [`Self::resolve`] and [`Self::policy`].
    #[serde(default)]
    pub kind: Option<String>,

    /// How long a connect attempt may take before it counts as failed.
    #[serde(default = "default_connect_timeout", deserialize_with = "de_duration")]
    pub connect_timeout: Duration,

    /// The shortest a retry ever waits, and the base the delay ceiling doubles
    /// from: the first delay is drawn between this and twice it — or between
    /// this and `reconnect_backoff_max`, wherever the maximum is lower — and a
    /// proven connection returns to that window. See
    /// [`Backoff`](crate::Backoff) for what is drawn and why.
    #[serde(default = "default_backoff_initial", deserialize_with = "de_duration")]
    pub reconnect_backoff_initial: Duration,

    /// The ceiling on that delay.
    ///
    /// Equal to `reconnect_backoff_initial` is a fixed delay rather than a
    /// refusal: the window is a single point, so every retry waits that one
    /// value and the connections of one publisher retry in lockstep. It is
    /// stated at startup rather than left to be inferred from the delays — see
    /// [`BackoffPolicy::lockstep_line`](crate::BackoffPolicy::lockstep_line) —
    /// because it is a configuration to mean and not one to arrive at by
    /// accident.
    #[serde(default = "default_backoff_max", deserialize_with = "de_duration")]
    pub reconnect_backoff_max: Duration,

    /// Messages per second this publisher may send upstream. `0` disables the
    /// pacing. See [`RateLimiter`](crate::RateLimiter) for what it does and does
    /// not limit.
    #[serde(default)]
    pub rate_limit_per_second: u32,

    /// How long a connection may go without delivering a payload before it is
    /// treated as dead and reconnected. Absent disables the guard.
    ///
    /// # Why this key is here and why it is not `idle_guard`
    ///
    /// Two silences exist and conflating them lets one quiet channel restart
    /// every other. `[[feed]] idle_guard` is *feed* silence — a property of one
    /// channel's published set, where a channel whose instruments are dormant is
    /// silent and healthy. This is *upstream* silence, a property of the
    /// connection, and it alone justifies a reconnect. They are deliberately
    /// spelled differently so that neither can be read as the other.
    ///
    /// The guard is what catches an adapter that connects and subscribes to
    /// nothing, and — the case it is really for — a venue that has quietly
    /// dropped a subscription while keeping the socket up. See
    /// [`Received::Liveness`](crate::Received) for why the socket being up is
    /// no evidence at all.
    #[serde(default, deserialize_with = "de_optional_duration")]
    pub idle_timeout: Option<Duration>,

    /// How many worker threads decode on, for a venue composed for the
    /// threaded input model. Absent is the runtime's default: one per
    /// connection, and never more than this host has cores to spare beside the
    /// publisher loop's own.
    ///
    /// Read by the runtime, which is where the threads are, and parsed here
    /// because this is where every other `[ingress]` key is. A publisher whose
    /// venue decodes inline has no such threads, and the runtime refuses the key
    /// there rather than reading past it: a key that changes nothing is one an
    /// operator believes is doing something.
    #[serde(default)]
    pub decode_threads: Option<NonZeroUsize>,
}

/// Every key's own default, so the whole section may be absent.
///
/// A publisher that names its transport once per `[[source]]` has nothing to
/// state in `[ingress]` at all, and without this the document fails at parse
/// with `missing field \`ingress\`` reported at line 1, column 1 — which points
/// an operator at the whole file rather than at the section they did not write.
///
/// **This cannot hide a missing transport.** `kind` defaults to `None` here as
/// it does in the deserializer, so a document that names a transport in neither
/// place still reaches [`ConfigError::NoKind`], which is the error that names
/// both ways of stating it. Each field below calls the same function the serde
/// attribute above it does, so there is one value per key and not two.
impl Default for IngressConfig {
    fn default() -> Self {
        Self {
            kind: None,
            connect_timeout: default_connect_timeout(),
            reconnect_backoff_initial: default_backoff_initial(),
            reconnect_backoff_max: default_backoff_max(),
            rate_limit_per_second: 0,
            idle_timeout: None,
            decode_threads: None,
        }
    }
}

/// Everything the driver needs to run, validated.
///
/// Separate from [`IngressConfig`] because the driver takes what has been
/// checked, not what was written: a backoff pair that is the wrong way round
/// cannot reach a [`Policy`], so the driver has no case for it. It is also
/// constructible directly, which is what lets a test state a policy without a
/// document.
#[derive(Debug, Clone, Copy)]
pub struct Policy {
    /// Passed to [`Input::connect`](crate::Input::connect).
    pub connect_timeout: Duration,
    /// The reconnect delay sequence.
    pub backoff: BackoffPolicy,
    /// Outbound pacing; `0` for none.
    pub rate_limit_per_second: u32,
    /// The upstream silence guard; `None` for none.
    pub idle_timeout: Option<Duration>,
}

/// The connection policy keys one `[[source]]` block states for itself, each
/// overriding the same key in `[ingress]` for that block's connection.
///
/// `None` inherits. There is no way to turn off a guard `[ingress]` sets: TOML
/// has no null, and a token meaning *off* would be a second spelling of
/// absent. A block that wants no idle guard states a long one, or the document
/// moves `idle_timeout` out of `[ingress]` and into the blocks that want it.
///
/// No serde here: the runtime's `[[source]]` block owns the spelling of its
/// keys, and hands this over already parsed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PolicyOverrides {
    /// Overrides `[ingress] connect_timeout`.
    pub connect_timeout: Option<Duration>,
    /// Overrides `[ingress] reconnect_backoff_initial`.
    pub reconnect_backoff_initial: Option<Duration>,
    /// Overrides `[ingress] reconnect_backoff_max`.
    pub reconnect_backoff_max: Option<Duration>,
    /// Overrides `[ingress] rate_limit_per_second`.
    pub rate_limit_per_second: Option<u32>,
    /// Overrides `[ingress] idle_timeout`.
    pub idle_timeout: Option<Duration>,
}

impl IngressConfig {
    /// Resolve the transport and validate the policy, together.
    ///
    /// Together on purpose: a policy is of no use without a transport to apply
    /// it to, and returning one without the other invites a caller that builds
    /// a policy and then resolves the kind somewhere else, where a second
    /// default can appear.
    ///
    /// # Errors
    ///
    /// [`ConfigError`], naming both the value that was refused and the values
    /// that would have been accepted.
    pub fn resolve(&self) -> Result<(Kind, Policy), ConfigError> {
        let policy = self.policy()?;
        let kind = Kind::resolve(self.kind.as_deref().ok_or(ConfigError::NoKind)?)?;
        Ok((kind, policy))
    }

    /// The policy alone, for a document whose transports are named per source.
    ///
    /// Split out rather than duplicated: every check below applies whichever
    /// way the transport is named, and a second copy of them is a second place
    /// for a rule to be forgotten. [`resolve`](Self::resolve) is this plus the
    /// document-level `kind`, and the two are deliberately not offered as one
    /// function that sometimes returns a transport — a caller that has sources
    /// must not be handed a `Kind` it has no use for.
    ///
    /// # Errors
    ///
    /// [`ConfigError`], naming both the value that was refused and what would
    /// have been accepted.
    pub fn policy(&self) -> Result<Policy, ConfigError> {
        self.policy_with(&PolicyOverrides::default())
    }

    /// The policy with one `[[source]]` block's own keys laid over this
    /// section's, validated as merged.
    ///
    /// Validated after the merge and not per side, because a pair can be made
    /// wrong by one side alone: a block's `reconnect_backoff_initial = "40s"`
    /// under this section's default 30 s maximum is refused, though both
    /// values are fine where they were written. The checks are
    /// [`policy`](Self::policy)'s, which is this with nothing overridden.
    ///
    /// # Errors
    ///
    /// [`ConfigError`], naming the key and the value that was refused.
    pub fn policy_with(&self, overrides: &PolicyOverrides) -> Result<Policy, ConfigError> {
        let merged = Self {
            kind: None,
            connect_timeout: overrides.connect_timeout.unwrap_or(self.connect_timeout),
            reconnect_backoff_initial: overrides
                .reconnect_backoff_initial
                .unwrap_or(self.reconnect_backoff_initial),
            reconnect_backoff_max: overrides
                .reconnect_backoff_max
                .unwrap_or(self.reconnect_backoff_max),
            rate_limit_per_second: overrides
                .rate_limit_per_second
                .unwrap_or(self.rate_limit_per_second),
            idle_timeout: overrides.idle_timeout.or(self.idle_timeout),
            decode_threads: None,
        };
        merged.checked()
    }

    /// The checks every policy passes, on this section as it stands.
    fn checked(&self) -> Result<Policy, ConfigError> {
        // The durations first, and the transport second. Both are reported one
        // at a time, so the order decides which an operator sees: a backoff
        // pair that is the wrong way round is wrong whichever transport runs,
        // and reporting the transport ahead of it would hide a bad value behind
        // a build that has to be redone first.
        if self.connect_timeout.is_zero() {
            return Err(ConfigError::ZeroDuration {
                key: "connect_timeout",
            });
        }
        if self.idle_timeout == Some(Duration::ZERO) {
            // A zero guard would end every connection the instant it came up,
            // which reads in the metrics exactly like a venue refusing us.
            return Err(ConfigError::ZeroDuration {
                key: "idle_timeout",
            });
        }
        // After the durations and before the transport, for the same reason
        // they are in that order: a rate the clock cannot express is wrong
        // whichever transport runs.
        if self.rate_limit_per_second > RateLimiter::FINEST_PER_SECOND {
            return Err(ConfigError::RateTooFine {
                key: "rate_limit_per_second",
                stated: self.rate_limit_per_second,
                most: RateLimiter::FINEST_PER_SECOND,
            });
        }
        let backoff =
            BackoffPolicy::new(self.reconnect_backoff_initial, self.reconnect_backoff_max)?;
        Ok(Policy {
            connect_timeout: self.connect_timeout,
            backoff,
            rate_limit_per_second: self.rate_limit_per_second,
            idle_timeout: self.idle_timeout,
        })
    }
}

fn default_connect_timeout() -> Duration {
    Duration::from_secs(5)
}

fn default_backoff_initial() -> Duration {
    Duration::from_millis(500)
}

fn default_backoff_max() -> Duration {
    Duration::from_secs(30)
}

/// Durations are written with a unit — `"500ms"` — and the unit is not
/// optional.
///
/// The units and the spelling are the recorder's, on purpose. One publisher
/// suffixes its duration keys `_seconds` and takes integers while others parse
/// strings, and a second syntax in this repository would be the same divergence
/// arriving from the other direction. This is the second implementation of it
/// in this repository, and it should be the last: the third is the point at
/// which it needs one home rather than a copy per crate that parses a section.
///
/// **This is that home.** It is public so that a transport crate parsing its
/// own table takes the grammar from here: `dz-ingress-filetail` does, rather
/// than adding a sixth copy. The copies that predate it are not moved here,
/// because each move changes another crate's parsing and is its own task.
///
/// # Errors
///
/// A message naming what is wrong with `raw` and the units accepted.
pub fn parse_duration(raw: &str) -> Result<Duration, String> {
    let digits = raw
        .find(|c: char| !c.is_ascii_digit())
        .ok_or_else(|| format!("`{raw}` has no unit (ns, us, ms, s, m, h)"))?;
    if digits == 0 {
        return Err(format!("`{raw}` does not start with a number"));
    }
    let (value, unit) = raw.split_at(digits);
    let value: u64 = value
        .parse()
        .map_err(|_| format!("`{value}` is not a whole number"))?;
    let nanos = match unit {
        "ns" => 1,
        "us" => 1_000,
        "ms" => 1_000_000,
        "s" => 1_000_000_000,
        "m" => 60 * 1_000_000_000,
        "h" => 3_600 * 1_000_000_000,
        _ => {
            return Err(format!(
                "`{unit}` is not a duration unit (ns, us, ms, s, m, h)"
            ))
        }
    };
    value
        .checked_mul(nanos)
        .map(Duration::from_nanos)
        .ok_or_else(|| format!("`{raw}` does not fit in a 64-bit nanosecond count"))
}

/// A serde `deserialize_with` over [`parse_duration`], for a transport's own
/// duration keys.
///
/// # Errors
///
/// The deserializer's error, carrying [`parse_duration`]'s message.
pub fn de_duration<'de, D: Deserializer<'de>>(de: D) -> Result<Duration, D::Error> {
    let raw = String::deserialize(de)?;
    parse_duration(&raw).map_err(D::Error::custom)
}

fn de_optional_duration<'de, D: Deserializer<'de>>(de: D) -> Result<Option<Duration>, D::Error> {
    let raw = Option::<String>::deserialize(de)?;
    raw.map(|raw| parse_duration(&raw).map_err(D::Error::custom))
        .transpose()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_unit_the_error_message_offers_is_a_unit_the_parser_takes() {
        // The message and the match branches are two lists, and a unit named
        // in one and missing from the other is a documented syntax that does
        // not parse.
        for unit in ["ns", "us", "ms", "s", "m", "h"] {
            assert!(
                parse_duration(&format!("1{unit}")).is_ok(),
                "`1{unit}` was offered by the error message and refused"
            );
        }
    }

    #[test]
    fn a_bare_number_is_refused_rather_than_guessed_at() {
        // The publisher that spells its keys `_seconds` and takes integers is
        // the reason: `30` is thirty of something, and picking a unit for it is
        // how a heartbeat interval becomes thirty milliseconds.
        let error = parse_duration("30").expect_err("a bare number has no unit");
        assert!(error.contains("no unit"), "{error}");
    }

    #[test]
    fn the_units_convert_as_they_are_spelled() {
        assert_eq!(parse_duration("500ms"), Ok(Duration::from_millis(500)));
        assert_eq!(parse_duration("30s"), Ok(Duration::from_secs(30)));
        assert_eq!(parse_duration("2m"), Ok(Duration::from_secs(120)));
        assert_eq!(parse_duration("1h"), Ok(Duration::from_secs(3_600)));
        assert_eq!(parse_duration("250us"), Ok(Duration::from_micros(250)));
        assert_eq!(parse_duration("40ns"), Ok(Duration::from_nanos(40)));
    }

    #[test]
    fn a_unit_that_is_not_one_names_the_units_that_are() {
        let error = parse_duration("5sec").expect_err("`sec` is not a unit");
        for unit in ["ns", "us", "ms", "s", "m", "h"] {
            assert!(error.contains(unit), "{error}");
        }
    }
}
