//! A worked example of the dedupe an order-intent adapter owns.
//!
//! The runtime holds no key, window or claim table for an intent, and no
//! [`Order`] can dedupe one: `Order::Identity` drops any key at or below the
//! highest its window let go, and an action tag is a hash. So the adapter
//! claims each action itself, in its decoder:
//!
//! 1. It computes the venue's identity for the action, at full precision,
//!    from what it has parsed. The wire's `Action Tag` is only its low 64
//!    bits.
//! 2. It claims that identity once across every connection, in one table
//!    whose handle [`ThreadedAdapter::decoder`] gives each decoder.
//! 3. On a lost claim it calls [`DecodedSink::duplicate`] and stops, before
//!    the expensive recovery the claim exists to save.
//! 4. It claims after what is likely to fail: a claim that wins and then
//!    fails loses that action on every connection.
//! 5. The table forgets a claim by the venue's stated time, not by a count,
//!    and keeps its storage, so it is retained state rather than an
//!    allocation per payload. That time must be one the venue assigns,
//!    such as block or exchange time, never one a user supplies. The
//!    table's floor only moves forward, so one stated time far ahead
//!    forgets every claim, and each redundant copy after it is published.
//! 6. [`Inline`] builds its decoders from the same `decoder`, so a replay of
//!    several connections dedupes as live does.
//!
//! Shared by `dz-adapter-core`'s and `dz-publisher-runtime`'s threaded tests,
//! so both drive one example rather than two copies that could drift.

#![allow(dead_code)]

use std::collections::{HashSet, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use dz_adapter_core::threaded::{DecodedSink, Decoder, Inline, Order, ThreadedAdapter};
use dz_adapter_core::{
    ActionEntry, ActionTag, Adapter, ClaimTable, ConnectionId, EventSink, Grouping, InstrumentRef,
    Intent, IntentKind, ListingSink, OrderTerms, OrderType, ParseError, Payload, Scalar, Side,
    Signer, TimeInForce,
};

/// How long a claim is held, on the venue's own clock: longer than the skew
/// between two redundant connections delivering one action.
pub const WINDOW_NS: u64 = 5_000_000_000;

/// The venue's full-precision identity for one action. Its low 64 bits are
/// the wire's `Action Tag`.
pub type ActionId = u128;

/// The claims every decoder shares: each action once, inside the window.
#[derive(Debug, Default)]
pub struct Claims {
    claimed: HashSet<ActionId>,
    /// Each claim with its stated time, in the order claimed, for eviction.
    by_time: VecDeque<(u64, ActionId)>,
    /// The latest stated time any claim has carried.
    newest_ns: u64,
}

impl Claims {
    /// Claim `id`, stated at `source_ts_ns`: `true` when no decoder has, and
    /// it is now claimed.
    ///
    /// Forgets every claim more than [`WINDOW_NS`] older than the newest
    /// stated time first. A claim held behind a newer one is forgotten when
    /// that one is: later than its time, never earlier. Neither collection
    /// gives its storage back, so the table grows to its busiest window and
    /// stays there.
    ///
    /// `source_ts_ns` must be venue-assigned, such as block or exchange
    /// time, never a time or nonce the user chose. The newest stated time
    /// never moves back, so a time far in the future sets the floor past
    /// every later claim until the venue's clock reaches it.
    pub fn claim(&mut self, id: ActionId, source_ts_ns: u64) -> bool {
        self.newest_ns = self.newest_ns.max(source_ts_ns);
        let floor = self.newest_ns.saturating_sub(WINDOW_NS);
        while let Some(&(stated_ns, old)) = self.by_time.front() {
            if stated_ns >= floor {
                break;
            }
            self.by_time.pop_front();
            self.claimed.remove(&old);
        }
        if !self.claimed.insert(id) {
            return false;
        }
        self.by_time.push_back((source_ts_ns, id));
        true
    }

    /// How many claims are held.
    #[must_use]
    pub fn len(&self) -> usize {
        self.claimed.len()
    }

    /// How many claims the eviction order holds without growing. The set's
    /// own figure counts removed slots as used until it next grows, so it is
    /// no measure of the storage kept; neither collection shrinks.
    #[must_use]
    pub fn capacity(&self) -> usize {
        self.by_time.capacity()
    }
}

/// One handle on the shared table.
pub type SharedClaims = Arc<Mutex<Claims>>;

/// Payloads of space-separated actions:
///
/// - `a:<id>:<stated ns>:<instrument>:<entries>`: an action of `entries`
///   new orders, each its own intent, entry `i` of `entries`.
/// - `x:<id>:<stated ns>:<instrument>`: an action of one order whose price
///   is left as text, which the threaded model refuses.
///
/// The recovery each action needs, a stand-in for a signature check, is
/// counted, so a test can tell whether a lost claim saved it.
pub struct Actions {
    inline: Option<Inline>,
    claims: SharedClaims,
    recoveries: Arc<AtomicUsize>,
}

impl Actions {
    #[must_use]
    pub fn new() -> Self {
        Self {
            inline: None,
            claims: SharedClaims::default(),
            recoveries: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// How many times the stand-in recovery ran, across every decoder.
    #[must_use]
    pub fn recoveries(&self) -> Arc<AtomicUsize> {
        Arc::clone(&self.recoveries)
    }

    /// The table every decoder shares.
    #[must_use]
    pub fn claims(&self) -> SharedClaims {
        Arc::clone(&self.claims)
    }
}

impl Default for Actions {
    fn default() -> Self {
        Self::new()
    }
}

struct ActionDecoder {
    claims: SharedClaims,
    recoveries: Arc<AtomicUsize>,
}

/// The intent for entry `index` of `count` of action `id`: a limit bid at
/// `100.00 + index` cents for one unit, or with its price left as text.
#[must_use]
pub fn action_intent(
    id: ActionId,
    source_ts_ns: u64,
    instrument: InstrumentRef,
    entry: ActionEntry,
    signer: Option<Signer>,
    text_price: bool,
) -> Intent<'static> {
    let px = if text_price {
        Scalar::text("100.00")
    } else {
        Scalar::fixed(10_000 + i64::from(entry.index()), -2)
    };
    Intent {
        source_ts_ns,
        // The wire's tag is the identity's low 64 bits.
        action_tag: ActionTag::Primary(id as u64),
        nonce: source_ts_ns / 1_000_000,
        signer,
        vault: None,
        kind: IntentKind::New {
            instrument,
            entry,
            terms: OrderTerms {
                side: Some(Side::Bid),
                order_type: OrderType::Limit { px },
                tif: TimeInForce::Gtc,
                grouping: Grouping::NotApplicable,
                reduce_only: false,
                qty: Scalar::fixed(1_000, -3),
            },
            client_order_id: None,
        },
    }
}

/// The stand-in for signer recovery: the expensive part of a decode, run once
/// per action that won its claim.
fn recover(id: ActionId, recoveries: &AtomicUsize) -> Option<Signer> {
    recoveries.fetch_add(1, Ordering::SeqCst);
    let mut bytes = [0u8; 20];
    bytes[..16].copy_from_slice(&id.to_be_bytes());
    bytes[19] = 1;
    Signer::new(bytes)
}

impl Decoder for ActionDecoder {
    fn decode(
        &mut self,
        payload: &Payload<'_>,
        out: &mut dyn DecodedSink,
    ) -> Result<(), ParseError> {
        let text =
            std::str::from_utf8(payload.bytes).map_err(|_| ParseError::malformed("utf-8"))?;
        for action in text.split(' ') {
            let mut fields = action.split(':');
            let kind = fields.next().ok_or(ParseError::truncated("kind"))?;
            let mut number = || {
                fields
                    .next()
                    .and_then(|field| field.parse::<u128>().ok())
                    .ok_or(ParseError::malformed("field"))
            };
            let id = number()?;
            let source_ts_ns =
                u64::try_from(number()?).map_err(|_| ParseError::malformed("stated time"))?;
            let instrument = InstrumentRef::from_admission(
                u32::try_from(number()?).map_err(|_| ParseError::malformed("instrument"))?,
            );
            let (entries, text_price) = match kind {
                "a" => (
                    u16::try_from(number()?).map_err(|_| ParseError::malformed("entries"))?,
                    false,
                ),
                "x" => (1, true),
                _ => return Err(ParseError::schema("kind")),
            };
            out.upstream_message("action");
            // Everything that can fail to parse has. An `x:` action still
            // breaks rule 4 here, on purpose: its text price is refused by
            // `push_intent`, after the claim and the recovery. So the action
            // is lost on every connection: the copy that won fails its
            // payload, and every other copy is counted as a duplicate. The
            // fixture needs a refused intent to reach the sink. A real
            // decoder checks that each price is fixed before it claims.
            let won = self
                .claims
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .claim(id, source_ts_ns);
            if !won {
                // Another connection delivered it: stop before the recovery.
                out.duplicate();
                continue;
            }
            let signer = recover(id, &self.recoveries);
            for index in 0..entries {
                let entry =
                    ActionEntry::new(index, entries).ok_or(ParseError::malformed("entry"))?;
                out.push_intent(
                    action_intent(id, source_ts_ns, instrument, entry, signer, text_price),
                    Order::None,
                );
            }
        }
        Ok(())
    }
}

impl ThreadedAdapter for Actions {
    /// Every decoder gets a handle on the one table: that is what lets a
    /// decoder learn that another has already delivered an action.
    fn decoder(&self, _conn: ConnectionId, _claims: ClaimTable) -> Box<dyn Decoder> {
        Box::new(ActionDecoder {
            claims: Arc::clone(&self.claims),
            recoveries: Arc::clone(&self.recoveries),
        })
    }
}

impl Adapter for Actions {
    fn message_types(&self) -> &[&'static str] {
        &["action"]
    }

    fn poll_listings(&mut self, _out: &mut dyn ListingSink) {}

    fn on_payload(
        &mut self,
        payload: &Payload<'_>,
        out: &mut dyn EventSink,
    ) -> Result<(), ParseError> {
        let mut inline = self.inline.take().unwrap_or_default();
        let result = inline.on_payload(self, payload, out);
        self.inline = Some(inline);
        result
    }
}
