//! The record encoding: one normalized event, length-delimited and versioned.
//!
//! # Why an encoding exists at all
//!
//! Two things need one, and they are the same thing pointed in opposite
//! directions.
//!
//! A venue whose integration is not Rust cannot implement the adapter trait, so
//! the boundary would exclude it. `[adapter] kind = "uds"` lets that
//! integration be another process in any language: it writes these records, and
//! the built-in adapter reads them. It costs a serialization format and a copy
//! per event, which is exactly why a Rust venue should not use it.
//!
//! And a reference stream for the offline comparison needs the publisher's own
//! normalized events written down somewhere. That is the same records, written
//! rather than read.
//!
//! # The shape
//!
//! ```text
//! u32  length      bytes that follow, so a reader can skip a record it cannot read
//! u8   version     this module's own, not the feed's
//! u8   kind        which event
//! ...  body
//! ```
//!
//! Length first and version second is deliberate: a reader that does not know
//! the version can still find the next record. A version inside a
//! self-describing body would make an unknown version unskippable, which turns
//! one bad record into the end of the stream.
//!
//! # Instruments are named by symbol, not by handle
//!
//! An `InstrumentRef` is a dense index into one runtime's admitted table. A
//! record carrying one would only mean anything inside the process that minted
//! it — and the whole point of this encoding is that the writer is somewhere
//! else. So a record names the venue's own symbol, and the reader resolves it
//! against the handles it holds. That is the same conclusion the offline
//! re-lowering reached for the same reason: the symbol is the only identity two
//! sides can both state.
//!
//! # Except the batch boundary and the schedule-cancel, which name none
//!
//! A batch boundary closes everything emitted since the one before, on every
//! instrument, so it has no symbol to name. An account-wide schedule-cancel,
//! kind 15, sets or clears a switch on the whole account, so it has none
//! either. Each record still carries one, empty, in the place every other
//! record carries its symbol. That keeps the envelope every reader already
//! deployed walks: version, kind, symbol. Such a reader reads the symbol
//! before it looks at the kind, so a record with no symbol would have it take
//! the next field's bytes as a symbol length, report the record truncated, and
//! fail the whole payload, losing every record after it. With the empty symbol
//! it resolves `""` to no instrument and skips the record, as it skips any
//! record for an instrument it did not admit.
//!
//! [`decode`] returns a [`Record`] rather than an [`Event`], because a boundary
//! is not an event and an intent is lent to one, and it never resolves an
//! empty symbol.
//!
//! # The five intent kinds
//!
//! Kinds 11 to 15, one per [`IntentKind`], share three parts, written in this
//! order after the symbol where a kind has them:
//!
//! ```text
//! common   u64 source timestamp, u8 action tag rule (0 primary, 1 fallback),
//!          u64 action tag, u64 nonce,
//!          opt signer (presence tag, then 20 bytes; present and all zero is
//!            malformed),
//!          opt vault (presence tag, then 20 bytes)
//! entry    u16 batch index, u16 batch count (count 0, or index not below
//!            count, is malformed)
//! terms    u8 side (0 bid, 1 ask, 2 not stated),
//!          u8 order type (0 unknown, 1 limit, 2 trigger-market,
//!            3 trigger-limit),
//!          the prices that type holds: unknown opt scalar; limit scalar;
//!            trigger-market opt scalar, scalar trigger, u8 role;
//!            trigger-limit scalar, scalar trigger, u8 role
//!            (role 0 unspecified, 1 take-profit, 2 stop-loss),
//!          u8 time in force (0 unknown, 1 GTC, 2 IOC, 3 ALO),
//!          u8 grouping (0 not applicable, 1 normal TP/SL, 2 position TP/SL),
//!          u8 reduce-only (0 or 1), scalar quantity
//! ```
//!
//! The codes are this encoding's own, as its aggressor and reason codes are,
//! and a byte outside its table is malformed. Each kind's layout is on its
//! constant.
//!
//! # The perp-stats kind
//!
//! Kind 16 is one perpetual's statistics from one poll, named by symbol like
//! every kind with an instrument. [`decode`] returns it as
//! [`Record::PerpStats`], holding the struct by value, and the caller lends it
//! to `Event::PerpStats`, as for an intent. Its layout is on its constant.

use core::num::{NonZeroU64, NonZeroU8};

use dz_adapter_core::{
    ActionEntry, ActionTag, Aggressor, CancelReason, CancelSchedule, ClearScope, Event, ExecFlags,
    Grouping, InstrumentRef, Intent, IntentKind, LiquidatedSide, Liquidation, LiquidationMethod,
    ModifyTarget, OrderFlags, OrderTerms, OrderType, PerpStats, Presence, ReduceFlags, Scalar,
    Side, SideUpdate, Signer, TimeInForce, TradeFlags, TriggerRole,
};

/// This encoding's version. Bumped when a body changes shape, never when a new
/// event kind is added — a reader that does not know a kind skips the record
/// and stays in the stream.
pub const VERSION: u8 = 1;

/// The header a reader needs before it can do anything: the length and the
/// version.
pub const HEADER: usize = 4 + 1 + 1;

const KIND_QUOTE: u8 = 1;
const KIND_TRADE: u8 = 2;
const KIND_LEVEL: u8 = 3;
const KIND_CLEAR: u8 = 4;
/// A quote that carries the venue's update counter: [`KIND_QUOTE`]'s body
/// followed by the counter as a `u64`.
///
/// **A kind of its own rather than a field in [`KIND_QUOTE`]'s body**, so that
/// nothing already written changes. A quote with no counter is written as it
/// always was, byte for byte, and a writer in another language that never
/// states one needs no change at all. A reader that predates the field reports
/// this kind as one it does not know, which the length prefix makes
/// skippable, rather than as a malformed quote, which would not be. The
/// alternative, a presence tag appended to every quote under a new
/// [`VERSION`], would have rewritten every existing record to say nothing new.
const KIND_QUOTE_UPDATE_ID: u8 = 5;
/// A trade that was a liquidation: [`KIND_TRADE`]'s body, then the
/// liquidation.
///
/// ```text
/// u8      liquidated side   0 long, 1 short
/// u8      ADL               0 or 1
/// u8      method            0 unknown, 1 market, 2 backstop
/// opt     mark price        presence tag, then a scalar
/// opt     account           presence tag, then 20 bytes
/// ```
///
/// A kind of its own, for the reason [`KIND_QUOTE_UPDATE_ID`] is: a trade
/// with no liquidation is written as it always was, byte for byte, and a
/// reader that predates this kind skips the record by its length. The method
/// codes are this encoding's own, as its aggressor codes are, so a writer in
/// another language names our variants rather than a wire byte.
///
/// **Upgrade every publisher before any writer emits this kind.** Skipping
/// keeps the stream readable, but the record it skips is the whole trade, not
/// only its liquidation. A publisher built before this kind drops every
/// liquidation trade from the tape. The built-in adapter counts what it skips
/// under the `skipped` message type, so the loss shows in
/// `dz_publisher_ingress_messages_total`, but only on a publisher built after
/// that count was added.
const KIND_TRADE_LIQUIDATION: u8 = 6;
/// An order that rests in the book.
///
/// ```text
/// str     symbol
/// u64     timestamp     the time the order entered the book
/// u64     order ID
/// u8      side          0 bid, 1 ask
/// scalar  price
/// scalar  quantity
/// u8      order flags   bit 0 post-only, 1 reduce-only, 2 hidden, 3 stop,
///                       4 TWAP child; bits 5 to 7 are malformed
/// ```
const KIND_ORDER_ADD: u8 = 7;
/// An order that left the book without a further execution.
///
/// ```text
/// str     symbol
/// u64     timestamp
/// u64     order ID
/// u8      reason        0 unknown, 1 user cancel, 2 venue expire,
///                       3 self-trade, 4 margin, 5 risk limit,
///                       6 sibling filled, 7 other
/// ```
///
/// The reason codes are this encoding's own, as its aggressor codes are: the
/// wire's 255 for `Other` is 7 here, so the table is dense and a writer in
/// another language names our variants rather than a wire byte.
const KIND_ORDER_CANCEL: u8 = 8;
/// A resting order that was hit.
///
/// ```text
/// str     symbol
/// u64     timestamp
/// u64     order ID
/// scalar  price
/// scalar  quantity
/// u8      aggressor     0 unknown, 1 buy, 2 sell
/// opt     trade ID      presence tag, then a u64
/// u8      exec flags    bit 0 full fill, 1 self-match; bits 2 to 7 are
///                       malformed
/// ```
const KIND_ORDER_EXECUTE: u8 = 9;
/// The end of an atomic batch.
///
/// ```text
/// str     symbol        always empty
/// opt     batch ID      presence tag, then a u64
/// u64     batch time
/// ```
///
/// **An empty symbol.** A boundary spans every instrument, so there is none to
/// name, but the field stays where every other kind carries it. A version-1
/// reader that predates this kind reads the symbol before the kind, resolves
/// `""` to no instrument and skips the record. Without the field it would read
/// the batch ID as a symbol length and fail the payload as truncated. A
/// non-empty symbol here is malformed.
const KIND_BATCH_BOUNDARY: u8 = 10;
/// A new order submitted: [`IntentKind::New`].
///
/// ```text
/// str     symbol
/// common
/// entry
/// terms
/// opt     client order ID   presence tag, then 16 bytes
/// ```
const KIND_INTENT_NEW: u8 = 11;
/// A cancel by the venue's order ID: [`IntentKind::Cancel`].
///
/// ```text
/// str     symbol
/// common
/// entry
/// u64     order ID
/// ```
const KIND_INTENT_CANCEL: u8 = 12;
/// A cancel by the client's order ID: [`IntentKind::CancelByClientId`].
///
/// ```text
/// str     symbol
/// common
/// entry
/// 16B     client order ID
/// ```
const KIND_INTENT_CANCEL_BY_CLIENT_ID: u8 = 13;
/// A replacement of a resting order: [`IntentKind::Modify`].
///
/// ```text
/// str     symbol
/// common
/// entry
/// u8      target            0 then a u64 order ID; 1 then a 16-byte client
///                           order ID
/// terms
/// opt     new client order ID   presence tag, then 16 bytes
/// ```
const KIND_INTENT_MODIFY: u8 = 14;
/// The account's dead-man switch, set or cleared:
/// [`IntentKind::ScheduleCancel`].
///
/// ```text
/// str     symbol            always empty
/// common
/// u64     fires at          the venue's milliseconds; 0 clears the switch
/// ```
///
/// **An empty symbol**, for the reason [`KIND_BATCH_BOUNDARY`] has one: the
/// intent is account-wide and names no instrument, and a version-1 reader
/// reads the symbol before the kind. A non-empty symbol here is malformed.
/// No entry: a schedule-cancel is a single entry by construction.
const KIND_INTENT_SCHEDULE_CANCEL: u8 = 15;
/// One perpetual's statistics from one poll: [`Event::PerpStats`].
///
/// ```text
/// str     symbol
/// u64     fetched time
/// opt u8  funding interval hours     presence tag, then the hours; 0 is malformed
/// opt     mark price                 presence tag, then a scalar
/// opt     oracle price
/// opt     mid price
/// opt     prev day price
/// opt     impact bid price
/// opt     impact ask price
/// opt     open interest
/// opt     day base volume
/// opt     day notional volume
/// opt     funding
/// opt     predicted funding
/// opt     premium
/// opt u64 next funding time          presence tag, then the time; 0 is malformed
/// ```
///
/// A zero behind a presence tag is malformed, not absent: the boundary holds
/// both integers as `NonZero`, so a writer that sent one meant something the
/// event cannot say. Absent is the tag.
const KIND_PERP_STATS: u8 = 16;
/// A resting order whose quantity decreased with no trade:
/// [`Event::OrderReduce`].
///
/// ```text
/// str     symbol
/// u64     timestamp
/// u64     order ID
/// scalar  new quantity  what remains after the decrease
/// u8      reduce flags  bit 0 position lost; bits 1 to 7 are malformed
/// ```
///
/// A kind of its own, after the intent and perp-stats kinds, so a reader that
/// predates it skips the record by its length. **Upgrade every publisher
/// before any writer emits this kind**: one built before it skips every
/// reduction, and its subscribers' books keep the quantity the reduction took
/// off.
const KIND_ORDER_REDUCE: u8 = 17;

/// The width of a liquidated account, a signer and a vault.
const ACCOUNT_LEN: usize = 20;
/// The width of a client order ID.
const CLIENT_ORDER_ID_LEN: usize = 16;

const TAG_PRIMARY: u8 = 0;
const TAG_FALLBACK: u8 = 1;

const ORDER_TYPE_UNKNOWN: u8 = 0;
const ORDER_TYPE_LIMIT: u8 = 1;
const ORDER_TYPE_TRIGGER_MARKET: u8 = 2;
const ORDER_TYPE_TRIGGER_LIMIT: u8 = 3;

const TARGET_ORDER_ID: u8 = 0;
const TARGET_CLIENT_ORDER_ID: u8 = 1;

const SCALAR_TEXT: u8 = 0;
const SCALAR_FIXED: u8 = 1;

const SIDE_GONE: u8 = 0;
const SIDE_PRESENT: u8 = 1;

const SCOPE_ENTIRE_SIDE: u8 = 0;
const SCOPE_BOTH_SIDES: u8 = 1;
const SCOPE_FROM_PRICE: u8 = 2;

const ABSENT: u8 = 0;
const PRESENT: u8 = 1;

/// Why a record could not be read.
///
/// Deliberately not [`ParseError`](dz_adapter_core::ParseError): that one is
/// the taxonomy a *venue's* upstream parse reports, and this is our own
/// encoding. The built-in adapter maps these onto it at the boundary, which is
/// where the two vocabularies meet.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RecordError {
    /// Fewer bytes than the header needs, or than the length declared.
    #[error("record is shorter than it declared")]
    Truncated,
    /// A version this reader does not implement. The record is skippable —
    /// its length was readable, which is why the length comes first.
    #[error("record states version {found}, and this reader implements {VERSION}")]
    Version { found: u8 },
    /// An event kind this reader does not implement. Also skippable, and
    /// ordinary rather than an error for a stream written by a newer writer.
    #[error("record states event kind {found}")]
    Kind { found: u8 },
    /// Structurally present and unusable: a tag outside its range, a symbol
    /// that is not UTF-8, a body that ended early.
    #[error("record is malformed: {detail}")]
    Malformed { detail: &'static str },
}

/// Why one event could not be written down.
///
/// Separate from [`RecordError`], which is the read side, for the reason the
/// codec crates keep their two apart: a writer's caller should not have to name
/// a decode type, and neither enum should carry a variant the other direction
/// cannot reach.
#[derive(thiserror::Error, Debug, Clone, PartialEq, Eq)]
pub enum RecordWriteError {
    /// An [`Event`] variant this encoding does not cover.
    ///
    /// `Event` is `#[non_exhaustive]` and this crate is not the one that
    /// defines it, so a variant added there compiles here and arrives at the
    /// wildcard branch — a runtime case, not the build failure this method's
    /// documentation used to claim.
    ///
    /// Recoverable, and it used to be a `todo!`. Three things could happen to
    /// an event this cannot write, and the panic was the worst of them: a
    /// recorder that panics stops recording every feed it holds, over one event
    /// kind. Silently skipping is the second worst, and is what the old comment
    /// was right to reject — a reference stream missing an event kind reads
    /// exactly like a publisher that never emitted one. So it is refused,
    /// named, and left for the caller to count, which is what the codec crates
    /// do with a message a feed does not carry.
    #[error("this encoding does not cover the {kind} event")]
    UnsupportedEvent { kind: String },
}

/// One record, read.
///
/// Most records are an [`Event`]. A batch boundary is not one, because every
/// event names an instrument and a boundary names none. An intent is held by
/// value, because [`Event::Intent`] borrows its struct and a decoded record
/// cannot lend out a reference to a local: the caller lends it. Perp-stats is
/// held by value for the same reason.
///
/// `#[non_exhaustive]`, so a record shape added later is not a break for a
/// caller that matches on this one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Record<'a> {
    /// A market event, its symbol resolved to the reader's handle.
    Event(Event<'a>),
    /// The events since the previous boundary are one atomic batch: what
    /// [`EventSink::batch_boundary`](dz_adapter_core::EventSink::batch_boundary)
    /// states.
    BatchBoundary {
        batch_id: Option<u64>,
        batch_ts_ns: u64,
    },
    /// An order intent, its symbol resolved to the reader's handle, or none
    /// for an account-wide one. The caller emits
    /// `Event::Intent(&intent)`.
    Intent(Intent<'a>),
    /// One perpetual's statistics, its symbol resolved to the reader's
    /// handle. The caller emits `Event::PerpStats { instrument, stats: &stats }`.
    PerpStats {
        instrument: InstrumentRef,
        stats: PerpStats<'a>,
    },
}

/// A reader over one record's bytes.
struct Reader<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], RecordError> {
        let end = self.at.checked_add(n).ok_or(RecordError::Truncated)?;
        let slice = self.bytes.get(self.at..end).ok_or(RecordError::Truncated)?;
        self.at = end;
        Ok(slice)
    }

    fn u8(&mut self) -> Result<u8, RecordError> {
        Ok(self.take(1)?[0])
    }

    fn u16(&mut self) -> Result<u16, RecordError> {
        let b = self.take(2)?;
        Ok(u16::from_le_bytes([b[0], b[1]]))
    }

    fn u64(&mut self) -> Result<u64, RecordError> {
        let b = self.take(8)?;
        Ok(u64::from_le_bytes(b.try_into().expect("eight bytes")))
    }

    fn i64(&mut self) -> Result<i64, RecordError> {
        Ok(self.u64()? as i64)
    }

    fn str(&mut self) -> Result<&'a str, RecordError> {
        let len = usize::from(self.u16()?);
        let bytes = self.take(len)?;
        core::str::from_utf8(bytes).map_err(|_| RecordError::Malformed {
            detail: "a text field is not utf-8",
        })
    }

    fn scalar(&mut self) -> Result<Scalar<'a>, RecordError> {
        match self.u8()? {
            SCALAR_TEXT => Ok(Scalar::Text(self.str()?)),
            SCALAR_FIXED => {
                let mantissa = self.i64()?;
                let exponent = self.u8()? as i8;
                Ok(Scalar::Fixed { mantissa, exponent })
            }
            _ => Err(RecordError::Malformed {
                detail: "a scalar tag is outside its range",
            }),
        }
    }

    fn optional_u16(&mut self) -> Result<Option<u16>, RecordError> {
        match self.u8()? {
            ABSENT => Ok(None),
            PRESENT => Ok(Some(self.u16()?)),
            _ => Err(RecordError::Malformed {
                detail: "a presence tag is outside its range",
            }),
        }
    }

    fn optional_u64(&mut self) -> Result<Option<u64>, RecordError> {
        match self.u8()? {
            ABSENT => Ok(None),
            PRESENT => Ok(Some(self.u64()?)),
            _ => Err(RecordError::Malformed {
                detail: "a presence tag is outside its range",
            }),
        }
    }

    fn optional_scalar(&mut self) -> Result<Option<Scalar<'a>>, RecordError> {
        match self.u8()? {
            ABSENT => Ok(None),
            PRESENT => Ok(Some(self.scalar()?)),
            _ => Err(RecordError::Malformed {
                detail: "a presence tag is outside its range",
            }),
        }
    }

    fn optional_u8(&mut self) -> Result<Option<u8>, RecordError> {
        match self.u8()? {
            ABSENT => Ok(None),
            PRESENT => Ok(Some(self.u8()?)),
            _ => Err(RecordError::Malformed {
                detail: "a presence tag is outside its range",
            }),
        }
    }

    /// Kind 16's body, after its symbol, in field order.
    fn perp_stats(&mut self) -> Result<PerpStats<'a>, RecordError> {
        let mut stats = PerpStats::fetched_at(self.u64()?);
        stats.funding_interval_hours = match self.optional_u8()? {
            None => None,
            Some(hours) => Some(NonZeroU8::new(hours).ok_or(RecordError::Malformed {
                detail: "a present funding interval is zero",
            })?),
        };
        stats.mark_px = self.optional_scalar()?;
        stats.oracle_px = self.optional_scalar()?;
        stats.mid_px = self.optional_scalar()?;
        stats.prev_day_px = self.optional_scalar()?;
        stats.impact_bid_px = self.optional_scalar()?;
        stats.impact_ask_px = self.optional_scalar()?;
        stats.open_interest = self.optional_scalar()?;
        stats.day_base_volume = self.optional_scalar()?;
        stats.day_notional_volume = self.optional_scalar()?;
        stats.funding = self.optional_scalar()?;
        stats.predicted_funding = self.optional_scalar()?;
        stats.premium = self.optional_scalar()?;
        stats.next_funding_ts_ns = match self.optional_u64()? {
            None => None,
            Some(time) => Some(NonZeroU64::new(time).ok_or(RecordError::Malformed {
                detail: "a present next funding time is zero",
            })?),
        };
        Ok(stats)
    }

    fn side_update(&mut self) -> Result<SideUpdate<'a>, RecordError> {
        match self.u8()? {
            SIDE_GONE => Ok(SideUpdate::Gone),
            SIDE_PRESENT => Ok(SideUpdate::Present {
                px: self.scalar()?,
                qty: self.scalar()?,
                source_count: self.optional_u16()?,
            }),
            _ => Err(RecordError::Malformed {
                detail: "a side tag is outside its range",
            }),
        }
    }

    fn side(&mut self) -> Result<Side, RecordError> {
        match self.u8()? {
            0 => Ok(Side::Bid),
            1 => Ok(Side::Ask),
            _ => Err(RecordError::Malformed {
                detail: "a side is outside its range",
            }),
        }
    }

    fn aggressor(&mut self) -> Result<Aggressor, RecordError> {
        match self.u8()? {
            0 => Ok(Aggressor::Unknown),
            1 => Ok(Aggressor::Buy),
            2 => Ok(Aggressor::Sell),
            _ => Err(RecordError::Malformed {
                detail: "an aggressor is outside its range",
            }),
        }
    }

    fn presence(&mut self) -> Result<Presence, RecordError> {
        match self.u8()? {
            0 => Ok(Presence::Unknown),
            1 => Ok(Presence::New),
            2 => Ok(Presence::Change),
            _ => Err(RecordError::Malformed {
                detail: "a presence is outside its range",
            }),
        }
    }

    fn trade_flags(&mut self) -> Result<TradeFlags, RecordError> {
        let byte = self.u8()?;
        if byte & 0xF8 != 0 {
            return Err(RecordError::Malformed {
                detail: "a trade flags byte sets a bit nobody defined",
            });
        }
        Ok(TradeFlags {
            block: byte & 0x01 != 0,
            sweep: byte & 0x02 != 0,
            cross: byte & 0x04 != 0,
        })
    }

    fn liquidation(&mut self) -> Result<Liquidation<'a>, RecordError> {
        let liquidated = match self.u8()? {
            0 => LiquidatedSide::Long,
            1 => LiquidatedSide::Short,
            _ => {
                return Err(RecordError::Malformed {
                    detail: "a liquidated side is outside its range",
                })
            }
        };
        let adl = match self.u8()? {
            0 => false,
            1 => true,
            _ => {
                return Err(RecordError::Malformed {
                    detail: "an ADL byte is neither 0 nor 1",
                })
            }
        };
        let method = match self.u8()? {
            0 => LiquidationMethod::Unknown,
            1 => LiquidationMethod::Market,
            2 => LiquidationMethod::Backstop,
            _ => {
                return Err(RecordError::Malformed {
                    detail: "a liquidation method is outside its range",
                })
            }
        };
        let mark_px = self.optional_scalar()?;
        let user = match self.u8()? {
            ABSENT => None,
            PRESENT => Some(
                self.take(ACCOUNT_LEN)?
                    .try_into()
                    .expect("take returned the width it was asked for"),
            ),
            _ => {
                return Err(RecordError::Malformed {
                    detail: "a presence tag is outside its range",
                })
            }
        };
        Ok(Liquidation {
            liquidated,
            adl,
            method,
            mark_px,
            user,
        })
    }

    fn order_flags(&mut self) -> Result<OrderFlags, RecordError> {
        let byte = self.u8()?;
        if byte & 0xE0 != 0 {
            return Err(RecordError::Malformed {
                detail: "an order flags byte sets a bit nobody defined",
            });
        }
        Ok(OrderFlags {
            post_only: byte & 0x01 != 0,
            reduce_only: byte & 0x02 != 0,
            hidden: byte & 0x04 != 0,
            stop: byte & 0x08 != 0,
            twap_child: byte & 0x10 != 0,
        })
    }

    fn exec_flags(&mut self) -> Result<ExecFlags, RecordError> {
        let byte = self.u8()?;
        if byte & 0xFC != 0 {
            return Err(RecordError::Malformed {
                detail: "an exec flags byte sets a bit nobody defined",
            });
        }
        Ok(ExecFlags {
            full_fill: byte & 0x01 != 0,
            self_match: byte & 0x02 != 0,
        })
    }

    fn reduce_flags(&mut self) -> Result<ReduceFlags, RecordError> {
        let byte = self.u8()?;
        if byte & 0xFE != 0 {
            return Err(RecordError::Malformed {
                detail: "a reduce flags byte sets a bit nobody defined",
            });
        }
        Ok(ReduceFlags {
            position_lost: byte & 0x01 != 0,
        })
    }

    fn cancel_reason(&mut self) -> Result<CancelReason, RecordError> {
        match self.u8()? {
            0 => Ok(CancelReason::Unknown),
            1 => Ok(CancelReason::UserCancel),
            2 => Ok(CancelReason::VenueExpire),
            3 => Ok(CancelReason::SelfTrade),
            4 => Ok(CancelReason::Margin),
            5 => Ok(CancelReason::RiskLimit),
            6 => Ok(CancelReason::SiblingFilled),
            7 => Ok(CancelReason::Other),
            _ => Err(RecordError::Malformed {
                detail: "a cancel reason is outside its range",
            }),
        }
    }

    fn clear_scope(&mut self) -> Result<ClearScope<'a>, RecordError> {
        match self.u8()? {
            SCOPE_ENTIRE_SIDE => Ok(ClearScope::EntireSide(self.side()?)),
            SCOPE_BOTH_SIDES => Ok(ClearScope::BothSides),
            SCOPE_FROM_PRICE => Ok(ClearScope::FromPrice {
                side: self.side()?,
                px: self.scalar()?,
            }),
            _ => Err(RecordError::Malformed {
                detail: "a clear scope tag is outside its range",
            }),
        }
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], RecordError> {
        Ok(self
            .take(N)?
            .try_into()
            .expect("take returned the width it was asked for"))
    }

    fn optional_array<const N: usize>(&mut self) -> Result<Option<[u8; N]>, RecordError> {
        match self.u8()? {
            ABSENT => Ok(None),
            PRESENT => Ok(Some(self.array()?)),
            _ => Err(RecordError::Malformed {
                detail: "a presence tag is outside its range",
            }),
        }
    }

    /// `common`, and the kind it is the start of.
    fn intent(&mut self, kind: IntentKind<'a>) -> Result<Intent<'a>, RecordError> {
        let source_ts_ns = self.u64()?;
        let action_tag = match self.u8()? {
            TAG_PRIMARY => ActionTag::Primary(self.u64()?),
            TAG_FALLBACK => ActionTag::Fallback(self.u64()?),
            _ => {
                return Err(RecordError::Malformed {
                    detail: "an action tag rule is outside its range",
                })
            }
        };
        let nonce = self.u64()?;
        // A recovered signer is never zero, so a present zero is a writer
        // that meant "not recovered" and said "recovered".
        let signer = match self.optional_array::<ACCOUNT_LEN>()? {
            None => None,
            Some(bytes) => Some(Signer::new(bytes).ok_or(RecordError::Malformed {
                detail: "a present signer is all zero",
            })?),
        };
        let vault = self.optional_array::<ACCOUNT_LEN>()?;
        Ok(Intent {
            source_ts_ns,
            action_tag,
            nonce,
            signer,
            vault,
            kind,
        })
    }

    fn entry(&mut self) -> Result<ActionEntry, RecordError> {
        let index = self.u16()?;
        let count = self.u16()?;
        ActionEntry::new(index, count).ok_or(RecordError::Malformed {
            detail: "an entry's index is not below its count",
        })
    }

    fn terms(&mut self) -> Result<OrderTerms<'a>, RecordError> {
        let side = match self.u8()? {
            0 => Some(Side::Bid),
            1 => Some(Side::Ask),
            2 => None,
            _ => {
                return Err(RecordError::Malformed {
                    detail: "an intent's side is outside its range",
                })
            }
        };
        let order_type = match self.u8()? {
            ORDER_TYPE_UNKNOWN => OrderType::Unknown {
                px: self.optional_scalar()?,
            },
            ORDER_TYPE_LIMIT => OrderType::Limit { px: self.scalar()? },
            ORDER_TYPE_TRIGGER_MARKET => OrderType::TriggerMarket {
                px: self.optional_scalar()?,
                trigger_px: self.scalar()?,
                role: self.trigger_role()?,
            },
            ORDER_TYPE_TRIGGER_LIMIT => OrderType::TriggerLimit {
                px: self.scalar()?,
                trigger_px: self.scalar()?,
                role: self.trigger_role()?,
            },
            _ => {
                return Err(RecordError::Malformed {
                    detail: "an order type is outside its range",
                })
            }
        };
        let tif = match self.u8()? {
            0 => TimeInForce::Unknown,
            1 => TimeInForce::Gtc,
            2 => TimeInForce::Ioc,
            3 => TimeInForce::Alo,
            _ => {
                return Err(RecordError::Malformed {
                    detail: "a time in force is outside its range",
                })
            }
        };
        let grouping = match self.u8()? {
            0 => Grouping::NotApplicable,
            1 => Grouping::NormalTpsl,
            2 => Grouping::PositionTpsl,
            _ => {
                return Err(RecordError::Malformed {
                    detail: "a grouping is outside its range",
                })
            }
        };
        let reduce_only = match self.u8()? {
            0 => false,
            1 => true,
            _ => {
                return Err(RecordError::Malformed {
                    detail: "a reduce-only byte is neither 0 nor 1",
                })
            }
        };
        Ok(OrderTerms {
            side,
            order_type,
            tif,
            grouping,
            reduce_only,
            qty: self.scalar()?,
        })
    }

    fn trigger_role(&mut self) -> Result<TriggerRole, RecordError> {
        match self.u8()? {
            0 => Ok(TriggerRole::Unspecified),
            1 => Ok(TriggerRole::TakeProfit),
            2 => Ok(TriggerRole::StopLoss),
            _ => Err(RecordError::Malformed {
                detail: "a trigger role is outside its range",
            }),
        }
    }

    fn target(&mut self) -> Result<ModifyTarget, RecordError> {
        match self.u8()? {
            TARGET_ORDER_ID => Ok(ModifyTarget::OrderId(self.u64()?)),
            TARGET_CLIENT_ORDER_ID => Ok(ModifyTarget::ClientOrderId(self.array()?)),
            _ => Err(RecordError::Malformed {
                detail: "a modify target tag is outside its range",
            }),
        }
    }
}

/// How many bytes the record at the front of `bytes` occupies, if all of it is
/// there.
///
/// `None` means the buffer holds part of a record and the caller should read
/// more — which is the whole reason the length comes first.
#[must_use]
pub fn record_len(bytes: &[u8]) -> Option<usize> {
    let declared = u32::from_le_bytes(bytes.get(..4)?.try_into().ok()?) as usize;
    let total = declared.checked_add(4)?;
    (bytes.len() >= total).then_some(total)
}

/// Read one record, resolving its symbol to a handle.
///
/// `resolve` is how the reader's own admitted set enters: the record names a
/// symbol and only the reader knows what it admitted it as. `Ok(None)` is a
/// record for an instrument this reader holds no handle for, which is ordinary
/// — an upstream source may offer more than a runtime's selection policy
/// admits. A batch boundary and an account-wide schedule-cancel name no
/// instrument, so neither is ever `None`: the symbol is empty and is not
/// resolved.
///
/// The kind is read before the symbol, so a kind this reader does not know is
/// reported as `Kind` whatever follows it.
///
/// # Errors
///
/// [`RecordError`]. `Version` and `Kind` are skippable: the record's length was
/// readable, so the caller can step past it and stay in the stream.
pub fn decode<'a>(
    bytes: &'a [u8],
    mut resolve: impl FnMut(&str) -> Option<InstrumentRef>,
) -> Result<Option<Record<'a>>, RecordError> {
    if bytes.len() < HEADER {
        return Err(RecordError::Truncated);
    }
    let declared = u32::from_le_bytes(bytes[..4].try_into().expect("four bytes")) as usize;
    let body = bytes.get(4..4 + declared).ok_or(RecordError::Truncated)?;

    let mut r = Reader { bytes: body, at: 0 };
    let version = r.u8()?;
    if version != VERSION {
        return Err(RecordError::Version { found: version });
    }
    let kind = r.u8()?;
    let record = match kind {
        KIND_BATCH_BOUNDARY => {
            // The empty symbol that keeps the envelope an older reader walks.
            // Anything in it is a writer that thinks a boundary belongs to an
            // instrument, which this encoding has no way to state.
            if !r.str()?.is_empty() {
                return Err(RecordError::Malformed {
                    detail: "a batch boundary names a symbol",
                });
            }
            Record::BatchBoundary {
                batch_id: r.optional_u64()?,
                batch_ts_ns: r.u64()?,
            }
        }
        KIND_INTENT_SCHEDULE_CANCEL => {
            // Account-wide, so the symbol is empty for the reason a
            // boundary's is, and never resolved.
            if !r.str()?.is_empty() {
                return Err(RecordError::Malformed {
                    detail: "an account-wide schedule-cancel names a symbol",
                });
            }
            // Read in field order: the common part, then the time, which the
            // kind holds. A placeholder kind keeps `intent` the one reader of
            // the common part.
            let mut intent = r.intent(IntentKind::ScheduleCancel {
                schedule: CancelSchedule::Clear,
            })?;
            let schedule = match NonZeroU64::new(r.u64()?) {
                Some(fires_at_ms) => CancelSchedule::Set { fires_at_ms },
                None => CancelSchedule::Clear,
            };
            intent.kind = IntentKind::ScheduleCancel { schedule };
            Record::Intent(intent)
        }
        KIND_INTENT_NEW
        | KIND_INTENT_CANCEL
        | KIND_INTENT_CANCEL_BY_CLIENT_ID
        | KIND_INTENT_MODIFY => {
            let symbol = r.str()?;
            let Some(instrument) = resolve(symbol) else {
                return Ok(None);
            };
            Record::Intent(intent(&mut r, kind, instrument)?)
        }
        KIND_PERP_STATS => {
            let symbol = r.str()?;
            let Some(instrument) = resolve(symbol) else {
                return Ok(None);
            };
            Record::PerpStats {
                instrument,
                stats: r.perp_stats()?,
            }
        }
        KIND_QUOTE
        | KIND_QUOTE_UPDATE_ID
        | KIND_TRADE
        | KIND_TRADE_LIQUIDATION
        | KIND_LEVEL
        | KIND_CLEAR
        | KIND_ORDER_ADD
        | KIND_ORDER_CANCEL
        | KIND_ORDER_EXECUTE
        | KIND_ORDER_REDUCE => {
            let symbol = r.str()?;
            let Some(instrument) = resolve(symbol) else {
                return Ok(None);
            };
            Record::Event(event(&mut r, kind, instrument)?)
        }
        found => return Err(RecordError::Kind { found }),
    };

    // A body with bytes left over is a writer and a reader that disagree about
    // this record's shape, which is exactly what the version exists to catch —
    // so it is malformed rather than tolerated. Tolerating it would let a
    // writer add a field silently and have half the fleet ignore it.
    if r.at != body.len() {
        return Err(RecordError::Malformed {
            detail: "the body carries more bytes than this event's shape",
        });
    }
    Ok(Some(record))
}

/// The body of a record that names an instrument, after its symbol.
fn event<'a>(
    r: &mut Reader<'a>,
    kind: u8,
    instrument: InstrumentRef,
) -> Result<Event<'a>, RecordError> {
    let source_ts_ns = r.u64()?;

    let event = match kind {
        KIND_QUOTE => Event::Quote {
            instrument,
            source_ts_ns,
            bid: r.side_update()?,
            ask: r.side_update()?,
            venue_update_id: None,
        },
        KIND_QUOTE_UPDATE_ID => Event::Quote {
            instrument,
            source_ts_ns,
            bid: r.side_update()?,
            ask: r.side_update()?,
            venue_update_id: Some(r.u64()?),
        },
        KIND_TRADE | KIND_TRADE_LIQUIDATION => Event::Trade {
            instrument,
            source_ts_ns,
            px: r.scalar()?,
            qty: r.scalar()?,
            aggressor: r.aggressor()?,
            trade_id: r.optional_u64()?,
            cumulative_volume: r.optional_scalar()?,
            flags: r.trade_flags()?,
            liquidation: if kind == KIND_TRADE_LIQUIDATION {
                Some(r.liquidation()?)
            } else {
                None
            },
        },
        KIND_LEVEL => Event::Level {
            instrument,
            source_ts_ns,
            side: r.side()?,
            px: r.scalar()?,
            qty: r.scalar()?,
            order_count: r.optional_u16()?,
            presence: r.presence()?,
        },
        KIND_CLEAR => Event::Clear {
            instrument,
            source_ts_ns,
            scope: r.clear_scope()?,
        },
        KIND_ORDER_ADD => Event::OrderAdd {
            instrument,
            source_ts_ns,
            order_id: r.u64()?,
            side: r.side()?,
            px: r.scalar()?,
            qty: r.scalar()?,
            flags: r.order_flags()?,
        },
        KIND_ORDER_CANCEL => Event::OrderCancel {
            instrument,
            source_ts_ns,
            order_id: r.u64()?,
            reason: r.cancel_reason()?,
        },
        KIND_ORDER_EXECUTE => Event::OrderExecute {
            instrument,
            source_ts_ns,
            order_id: r.u64()?,
            px: r.scalar()?,
            qty: r.scalar()?,
            aggressor: r.aggressor()?,
            trade_id: r.optional_u64()?,
            flags: r.exec_flags()?,
        },
        KIND_ORDER_REDUCE => Event::OrderReduce {
            instrument,
            source_ts_ns,
            order_id: r.u64()?,
            new_qty: r.scalar()?,
            flags: r.reduce_flags()?,
        },
        found => return Err(RecordError::Kind { found }),
    };
    Ok(event)
}

/// The body of an intent record that names an instrument, after its symbol.
///
/// The common part comes first on the wire and the kind's own fields after,
/// so the kind is read into a placeholder and replaced: the common part has
/// one reader.
fn intent<'a>(
    r: &mut Reader<'a>,
    kind: u8,
    instrument: InstrumentRef,
) -> Result<Intent<'a>, RecordError> {
    let mut intent = r.intent(IntentKind::ScheduleCancel {
        schedule: CancelSchedule::Clear,
    })?;
    let entry = r.entry()?;
    intent.kind = match kind {
        KIND_INTENT_NEW => IntentKind::New {
            instrument,
            entry,
            terms: r.terms()?,
            client_order_id: r.optional_array::<CLIENT_ORDER_ID_LEN>()?,
        },
        KIND_INTENT_CANCEL => IntentKind::Cancel {
            instrument,
            entry,
            order_id: r.u64()?,
        },
        KIND_INTENT_CANCEL_BY_CLIENT_ID => IntentKind::CancelByClientId {
            instrument,
            entry,
            client_order_id: r.array()?,
        },
        KIND_INTENT_MODIFY => IntentKind::Modify {
            instrument,
            entry,
            target: r.target()?,
            terms: r.terms()?,
            new_client_order_id: r.optional_array::<CLIENT_ORDER_ID_LEN>()?,
        },
        found => return Err(RecordError::Kind { found }),
    };
    Ok(intent)
}

/// Writes records, for the reference stream and for a source written in Rust.
///
/// The symbol is a parameter rather than read off the event, because an event
/// carries a handle and a handle means nothing outside the process that minted
/// it. Whoever writes has the table; this does not.
#[derive(Debug, Default)]
pub struct RecordWriter {
    body: Vec<u8>,
}

impl RecordWriter {
    /// A writer with nothing buffered.
    #[must_use]
    pub const fn new() -> Self {
        Self { body: Vec::new() }
    }

    /// Encode one event, appending the whole record to `out`.
    ///
    /// An account-wide intent is written with an empty symbol, whatever
    /// `symbol` says: it names no instrument.
    ///
    /// # Errors
    ///
    /// [`RecordWriteError::UnsupportedEvent`] for an `Event` variant this
    /// encoding does not cover. `Event` is `#[non_exhaustive]` and lives in
    /// another crate, so a variant added to it does *not* fail this build — it
    /// reaches the wildcard branch at runtime. Nothing is appended to `out` in
    /// that case, so a refused event leaves no partial record behind.
    pub fn write(
        &mut self,
        symbol: &str,
        event: &Event<'_>,
        out: &mut Vec<u8>,
    ) -> Result<(), RecordWriteError> {
        self.body.clear();
        self.body.push(VERSION);

        match event {
            Event::Quote {
                source_ts_ns,
                bid,
                ask,
                venue_update_id,
                ..
            } => {
                self.body.push(match venue_update_id {
                    None => KIND_QUOTE,
                    Some(_) => KIND_QUOTE_UPDATE_ID,
                });
                self.str(symbol);
                self.body.extend_from_slice(&source_ts_ns.to_le_bytes());
                self.side_update(bid);
                self.side_update(ask);
                if let Some(id) = venue_update_id {
                    self.body.extend_from_slice(&id.to_le_bytes());
                }
            }
            Event::Trade {
                source_ts_ns,
                px,
                qty,
                aggressor,
                trade_id,
                cumulative_volume,
                flags,
                liquidation,
                ..
            } => {
                // As the two quote kinds are picked: a trade with no
                // liquidation is the record it always was.
                self.body.push(match liquidation {
                    None => KIND_TRADE,
                    Some(_) => KIND_TRADE_LIQUIDATION,
                });
                self.str(symbol);
                self.body.extend_from_slice(&source_ts_ns.to_le_bytes());
                self.scalar(px);
                self.scalar(qty);
                self.body.push(match aggressor {
                    Aggressor::Unknown => 0,
                    Aggressor::Buy => 1,
                    Aggressor::Sell => 2,
                });
                match trade_id {
                    None => self.body.push(ABSENT),
                    Some(id) => {
                        self.body.push(PRESENT);
                        self.body.extend_from_slice(&id.to_le_bytes());
                    }
                }
                match cumulative_volume {
                    None => self.body.push(ABSENT),
                    Some(volume) => {
                        self.body.push(PRESENT);
                        self.scalar(volume);
                    }
                }
                let mut byte = 0u8;
                if flags.block {
                    byte |= 0x01;
                }
                if flags.sweep {
                    byte |= 0x02;
                }
                if flags.cross {
                    byte |= 0x04;
                }
                self.body.push(byte);
                if let Some(liquidation) = liquidation {
                    self.liquidation(liquidation);
                }
            }
            Event::Level {
                source_ts_ns,
                side,
                px,
                qty,
                order_count,
                presence,
                ..
            } => {
                self.body.push(KIND_LEVEL);
                self.str(symbol);
                self.body.extend_from_slice(&source_ts_ns.to_le_bytes());
                self.side(*side);
                self.scalar(px);
                self.scalar(qty);
                match order_count {
                    None => self.body.push(ABSENT),
                    Some(count) => {
                        self.body.push(PRESENT);
                        self.body.extend_from_slice(&count.to_le_bytes());
                    }
                }
                self.body.push(match presence {
                    Presence::Unknown => 0,
                    Presence::New => 1,
                    Presence::Change => 2,
                });
            }
            Event::Clear {
                source_ts_ns,
                scope,
                ..
            } => {
                self.body.push(KIND_CLEAR);
                self.str(symbol);
                self.body.extend_from_slice(&source_ts_ns.to_le_bytes());
                match scope {
                    ClearScope::EntireSide(side) => {
                        self.body.push(SCOPE_ENTIRE_SIDE);
                        self.side(*side);
                    }
                    ClearScope::BothSides => self.body.push(SCOPE_BOTH_SIDES),
                    ClearScope::FromPrice { side, px } => {
                        self.body.push(SCOPE_FROM_PRICE);
                        self.side(*side);
                        self.scalar(px);
                    }
                }
            }
            Event::OrderAdd {
                source_ts_ns,
                order_id,
                side,
                px,
                qty,
                flags,
                ..
            } => {
                self.body.push(KIND_ORDER_ADD);
                self.str(symbol);
                self.body.extend_from_slice(&source_ts_ns.to_le_bytes());
                self.body.extend_from_slice(&order_id.to_le_bytes());
                self.side(*side);
                self.scalar(px);
                self.scalar(qty);
                let mut byte = 0u8;
                if flags.post_only {
                    byte |= 0x01;
                }
                if flags.reduce_only {
                    byte |= 0x02;
                }
                if flags.hidden {
                    byte |= 0x04;
                }
                if flags.stop {
                    byte |= 0x08;
                }
                if flags.twap_child {
                    byte |= 0x10;
                }
                self.body.push(byte);
            }
            Event::OrderCancel {
                source_ts_ns,
                order_id,
                reason,
                ..
            } => {
                self.body.push(KIND_ORDER_CANCEL);
                self.str(symbol);
                self.body.extend_from_slice(&source_ts_ns.to_le_bytes());
                self.body.extend_from_slice(&order_id.to_le_bytes());
                self.body.push(match reason {
                    CancelReason::Unknown => 0,
                    CancelReason::UserCancel => 1,
                    CancelReason::VenueExpire => 2,
                    CancelReason::SelfTrade => 3,
                    CancelReason::Margin => 4,
                    CancelReason::RiskLimit => 5,
                    CancelReason::SiblingFilled => 6,
                    CancelReason::Other => 7,
                });
            }
            Event::OrderExecute {
                source_ts_ns,
                order_id,
                px,
                qty,
                aggressor,
                trade_id,
                flags,
                ..
            } => {
                self.body.push(KIND_ORDER_EXECUTE);
                self.str(symbol);
                self.body.extend_from_slice(&source_ts_ns.to_le_bytes());
                self.body.extend_from_slice(&order_id.to_le_bytes());
                self.scalar(px);
                self.scalar(qty);
                self.body.push(match aggressor {
                    Aggressor::Unknown => 0,
                    Aggressor::Buy => 1,
                    Aggressor::Sell => 2,
                });
                self.optional_u64(*trade_id);
                let mut byte = 0u8;
                if flags.full_fill {
                    byte |= 0x01;
                }
                if flags.self_match {
                    byte |= 0x02;
                }
                self.body.push(byte);
            }
            Event::OrderReduce {
                source_ts_ns,
                order_id,
                new_qty,
                flags,
                ..
            } => {
                self.body.push(KIND_ORDER_REDUCE);
                self.str(symbol);
                self.body.extend_from_slice(&source_ts_ns.to_le_bytes());
                self.body.extend_from_slice(&order_id.to_le_bytes());
                self.scalar(new_qty);
                self.body.push(u8::from(flags.position_lost));
            }
            Event::Intent(intent) => self.intent(symbol, intent),
            Event::PerpStats { stats, .. } => self.perp_stats(symbol, stats),
            // `Event` is `#[non_exhaustive]`, so a variant added upstream lands
            // here rather than being written as something else. No variant
            // this release defines reaches it. Refused rather
            // than skipped, because a reference stream missing an event kind
            // reports the publisher dropping every one of them — and rather
            // than panicked, because a recorder that goes down over one event
            // kind stops recording every feed it holds. See
            // [`RecordWriteError::UnsupportedEvent`].
            other => {
                // Nothing has reached `out`, so there is no partial record to
                // take back.
                return Err(RecordWriteError::UnsupportedEvent {
                    kind: format!("{other:?}"),
                });
            }
        }

        self.finish(out);
        Ok(())
    }

    /// Encode a batch boundary, appending the whole record to `out`.
    ///
    /// The symbol is empty: a boundary closes everything emitted since the one
    /// before, on every instrument. It is written at all so that a reader
    /// that predates this kind skips the record rather than failing the
    /// payload. What
    /// [`EventSink::batch_boundary`](dz_adapter_core::EventSink::batch_boundary)
    /// states, written down for a reader on the other side.
    pub fn write_batch_boundary(
        &mut self,
        batch_id: Option<u64>,
        batch_ts_ns: u64,
        out: &mut Vec<u8>,
    ) {
        self.body.clear();
        self.body.push(VERSION);
        self.body.push(KIND_BATCH_BOUNDARY);
        self.str("");
        self.optional_u64(batch_id);
        self.body.extend_from_slice(&batch_ts_ns.to_le_bytes());
        self.finish(out);
    }

    /// Kinds 11 to 15, after the version: the kind, the symbol, `common`, and
    /// the kind's own fields.
    fn intent(&mut self, symbol: &str, intent: &Intent<'_>) {
        let (kind, symbol) = match intent.kind {
            IntentKind::New { .. } => (KIND_INTENT_NEW, symbol),
            IntentKind::Cancel { .. } => (KIND_INTENT_CANCEL, symbol),
            IntentKind::CancelByClientId { .. } => (KIND_INTENT_CANCEL_BY_CLIENT_ID, symbol),
            IntentKind::Modify { .. } => (KIND_INTENT_MODIFY, symbol),
            IntentKind::ScheduleCancel { .. } => (KIND_INTENT_SCHEDULE_CANCEL, ""),
        };
        self.body.push(kind);
        self.str(symbol);
        self.body
            .extend_from_slice(&intent.source_ts_ns.to_le_bytes());
        let (rule, tag) = match intent.action_tag {
            ActionTag::Primary(tag) => (TAG_PRIMARY, tag),
            ActionTag::Fallback(tag) => (TAG_FALLBACK, tag),
        };
        self.body.push(rule);
        self.body.extend_from_slice(&tag.to_le_bytes());
        self.body.extend_from_slice(&intent.nonce.to_le_bytes());
        self.optional_array(intent.signer.map(Signer::bytes).as_ref());
        self.optional_array(intent.vault.as_ref());
        match &intent.kind {
            IntentKind::New {
                entry,
                terms,
                client_order_id,
                ..
            } => {
                self.entry(*entry);
                self.terms(terms);
                self.optional_array(client_order_id.as_ref());
            }
            IntentKind::Cancel {
                entry, order_id, ..
            } => {
                self.entry(*entry);
                self.body.extend_from_slice(&order_id.to_le_bytes());
            }
            IntentKind::CancelByClientId {
                entry,
                client_order_id,
                ..
            } => {
                self.entry(*entry);
                self.body.extend_from_slice(client_order_id);
            }
            IntentKind::Modify {
                entry,
                target,
                terms,
                new_client_order_id,
                ..
            } => {
                self.entry(*entry);
                match target {
                    ModifyTarget::OrderId(order_id) => {
                        self.body.push(TARGET_ORDER_ID);
                        self.body.extend_from_slice(&order_id.to_le_bytes());
                    }
                    ModifyTarget::ClientOrderId(client_order_id) => {
                        self.body.push(TARGET_CLIENT_ORDER_ID);
                        self.body.extend_from_slice(client_order_id);
                    }
                }
                self.terms(terms);
                self.optional_array(new_client_order_id.as_ref());
            }
            IntentKind::ScheduleCancel { schedule } => {
                let fires_at_ms = match schedule {
                    CancelSchedule::Set { fires_at_ms } => fires_at_ms.get(),
                    CancelSchedule::Clear => 0,
                };
                self.body.extend_from_slice(&fires_at_ms.to_le_bytes());
            }
        }
    }

    /// Kind 16, after the version: the kind, the symbol, and the body in
    /// field order.
    fn perp_stats(&mut self, symbol: &str, stats: &PerpStats<'_>) {
        self.body.push(KIND_PERP_STATS);
        self.str(symbol);
        self.body
            .extend_from_slice(&stats.fetched_ts_ns.to_le_bytes());
        match stats.funding_interval_hours {
            None => self.body.push(ABSENT),
            Some(hours) => {
                self.body.push(PRESENT);
                self.body.push(hours.get());
            }
        }
        for value in [
            stats.mark_px,
            stats.oracle_px,
            stats.mid_px,
            stats.prev_day_px,
            stats.impact_bid_px,
            stats.impact_ask_px,
            stats.open_interest,
            stats.day_base_volume,
            stats.day_notional_volume,
            stats.funding,
            stats.predicted_funding,
            stats.premium,
        ] {
            self.optional_scalar(value.as_ref());
        }
        self.optional_u64(stats.next_funding_ts_ns.map(NonZeroU64::get));
    }

    fn entry(&mut self, entry: ActionEntry) {
        self.body.extend_from_slice(&entry.index().to_le_bytes());
        self.body.extend_from_slice(&entry.count().to_le_bytes());
    }

    fn terms(&mut self, terms: &OrderTerms<'_>) {
        self.body.push(match terms.side {
            Some(Side::Bid) => 0,
            Some(Side::Ask) => 1,
            None => 2,
        });
        match &terms.order_type {
            OrderType::Unknown { px } => {
                self.body.push(ORDER_TYPE_UNKNOWN);
                self.optional_scalar(px.as_ref());
            }
            OrderType::Limit { px } => {
                self.body.push(ORDER_TYPE_LIMIT);
                self.scalar(px);
            }
            OrderType::TriggerMarket {
                px,
                trigger_px,
                role,
            } => {
                self.body.push(ORDER_TYPE_TRIGGER_MARKET);
                self.optional_scalar(px.as_ref());
                self.scalar(trigger_px);
                self.trigger_role(*role);
            }
            OrderType::TriggerLimit {
                px,
                trigger_px,
                role,
            } => {
                self.body.push(ORDER_TYPE_TRIGGER_LIMIT);
                self.scalar(px);
                self.scalar(trigger_px);
                self.trigger_role(*role);
            }
        }
        self.body.push(match terms.tif {
            TimeInForce::Unknown => 0,
            TimeInForce::Gtc => 1,
            TimeInForce::Ioc => 2,
            TimeInForce::Alo => 3,
        });
        self.body.push(match terms.grouping {
            Grouping::NotApplicable => 0,
            Grouping::NormalTpsl => 1,
            Grouping::PositionTpsl => 2,
        });
        self.body.push(u8::from(terms.reduce_only));
        self.scalar(&terms.qty);
    }

    fn trigger_role(&mut self, role: TriggerRole) {
        self.body.push(match role {
            TriggerRole::Unspecified => 0,
            TriggerRole::TakeProfit => 1,
            TriggerRole::StopLoss => 2,
        });
    }

    fn optional_scalar(&mut self, value: Option<&Scalar<'_>>) {
        match value {
            None => self.body.push(ABSENT),
            Some(scalar) => {
                self.body.push(PRESENT);
                self.scalar(scalar);
            }
        }
    }

    fn optional_array<const N: usize>(&mut self, value: Option<&[u8; N]>) {
        match value {
            None => self.body.push(ABSENT),
            Some(bytes) => {
                self.body.push(PRESENT);
                self.body.extend_from_slice(bytes);
            }
        }
    }

    /// Append the length and the buffered body to `out`.
    fn finish(&self, out: &mut Vec<u8>) {
        let len = u32::try_from(self.body.len()).expect("one record is far below 4 GiB");
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(&self.body);
    }

    fn optional_u64(&mut self, value: Option<u64>) {
        match value {
            None => self.body.push(ABSENT),
            Some(value) => {
                self.body.push(PRESENT);
                self.body.extend_from_slice(&value.to_le_bytes());
            }
        }
    }

    fn str(&mut self, text: &str) {
        let len = u16::try_from(text.len()).unwrap_or(u16::MAX);
        self.body.extend_from_slice(&len.to_le_bytes());
        self.body
            .extend_from_slice(&text.as_bytes()[..usize::from(len)]);
    }

    fn scalar(&mut self, scalar: &Scalar<'_>) {
        match scalar {
            Scalar::Text(text) => {
                self.body.push(SCALAR_TEXT);
                self.str(text);
            }
            Scalar::Fixed { mantissa, exponent } => {
                self.body.push(SCALAR_FIXED);
                self.body.extend_from_slice(&mantissa.to_le_bytes());
                self.body.push(*exponent as u8);
            }
        }
    }

    fn side(&mut self, side: Side) {
        self.body.push(match side {
            Side::Bid => 0,
            Side::Ask => 1,
        });
    }

    fn liquidation(&mut self, liquidation: &Liquidation<'_>) {
        self.body.push(match liquidation.liquidated {
            LiquidatedSide::Long => 0,
            LiquidatedSide::Short => 1,
        });
        self.body.push(u8::from(liquidation.adl));
        self.body.push(match liquidation.method {
            LiquidationMethod::Unknown => 0,
            LiquidationMethod::Market => 1,
            LiquidationMethod::Backstop => 2,
        });
        match &liquidation.mark_px {
            None => self.body.push(ABSENT),
            Some(px) => {
                self.body.push(PRESENT);
                self.scalar(px);
            }
        }
        match &liquidation.user {
            None => self.body.push(ABSENT),
            Some(account) => {
                self.body.push(PRESENT);
                self.body.extend_from_slice(account);
            }
        }
    }

    fn side_update(&mut self, side: &SideUpdate<'_>) {
        match side {
            SideUpdate::Gone => self.body.push(SIDE_GONE),
            SideUpdate::Present {
                px,
                qty,
                source_count,
            } => {
                self.body.push(SIDE_PRESENT);
                self.scalar(px);
                self.scalar(qty);
                match source_count {
                    None => self.body.push(ABSENT),
                    Some(count) => {
                        self.body.push(PRESENT);
                        self.body.extend_from_slice(&count.to_le_bytes());
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SYMBOL: &str = "EXAMPLE-1";

    fn handle() -> InstrumentRef {
        InstrumentRef::from_admission(3)
    }

    fn admitted(symbol: &str) -> Option<InstrumentRef> {
        (symbol == SYMBOL).then(handle)
    }

    fn written(intent: &Intent<'_>) -> Vec<u8> {
        let mut bytes = Vec::new();
        RecordWriter::new()
            .write(SYMBOL, &Event::Intent(intent), &mut bytes)
            .expect("the encoding covers every intent");
        bytes
    }

    fn signer() -> Signer {
        Signer::new(core::array::from_fn(|i| 0x21 + i as u8)).expect("not all zero")
    }

    /// One of each order type, each trigger with each role, and each optional
    /// price present and absent. Every value differs from every other, so a
    /// field read into its neighbor's place cannot pass.
    fn every_order_type() -> Vec<OrderType<'static>> {
        let mut types = vec![
            OrderType::Unknown { px: None },
            OrderType::Unknown {
                px: Some(Scalar::text("100.25")),
            },
            OrderType::Limit {
                px: Scalar::fixed(-10_025, -2),
            },
        ];
        for role in [
            TriggerRole::Unspecified,
            TriggerRole::TakeProfit,
            TriggerRole::StopLoss,
        ] {
            types.extend([
                OrderType::TriggerMarket {
                    px: None,
                    trigger_px: Scalar::text("101.5"),
                    role,
                },
                OrderType::TriggerMarket {
                    px: Some(Scalar::fixed(10_200, -2)),
                    trigger_px: Scalar::text("101.5"),
                    role,
                },
                OrderType::TriggerLimit {
                    px: Scalar::text("103"),
                    trigger_px: Scalar::fixed(10_400, -2),
                    role,
                },
            ]);
        }
        types
    }

    /// Every kind, over every order type, side, time in force, grouping and
    /// optional field, present and absent.
    fn every_intent_kind() -> Vec<IntentKind<'static>> {
        let entry = ActionEntry::new(2, 5).expect("2 of 5");
        let mut kinds = Vec::new();
        let sides = [Some(Side::Bid), Some(Side::Ask), None];
        let tifs = [
            TimeInForce::Unknown,
            TimeInForce::Gtc,
            TimeInForce::Ioc,
            TimeInForce::Alo,
        ];
        let groupings = [
            Grouping::NotApplicable,
            Grouping::NormalTpsl,
            Grouping::PositionTpsl,
        ];
        for (n, order_type) in every_order_type().into_iter().enumerate() {
            let terms = OrderTerms {
                side: sides[n % sides.len()],
                order_type,
                tif: tifs[n % tifs.len()],
                grouping: groupings[n % groupings.len()],
                reduce_only: n % 2 == 0,
                qty: Scalar::fixed(1_500 + n as i64, -3),
            };
            for client_order_id in [None, Some([0x61; 16]), Some([0; 16])] {
                kinds.push(IntentKind::New {
                    instrument: handle(),
                    entry,
                    terms,
                    client_order_id,
                });
                for target in [
                    ModifyTarget::OrderId(5_000_000_001),
                    ModifyTarget::ClientOrderId([0x71; 16]),
                ] {
                    kinds.push(IntentKind::Modify {
                        instrument: handle(),
                        entry,
                        target,
                        terms,
                        new_client_order_id: client_order_id,
                    });
                }
            }
        }
        kinds.extend([
            IntentKind::Cancel {
                instrument: handle(),
                entry,
                order_id: 5_000_000_002,
            },
            IntentKind::CancelByClientId {
                instrument: handle(),
                entry: ActionEntry::SINGLE,
                client_order_id: [0x62; 16],
            },
            IntentKind::ScheduleCancel {
                schedule: CancelSchedule::Clear,
            },
            IntentKind::ScheduleCancel {
                schedule: CancelSchedule::Set {
                    fires_at_ms: NonZeroU64::new(1_700_000_060_000).expect("not zero"),
                },
            },
        ]);
        kinds
    }

    fn intent(kind: IntentKind<'static>) -> Intent<'static> {
        Intent {
            source_ts_ns: 1_700_000_000_000_000_021,
            action_tag: ActionTag::Primary(0x1122_3344_5566_7788),
            nonce: 1_700_000_000_123,
            signer: Some(signer()),
            vault: None,
            kind,
        }
    }

    #[test]
    fn every_intent_kind_round_trips_through_a_record() {
        let mut cases = 0;
        for kind in every_intent_kind() {
            for signer in [Some(signer()), None] {
                for vault in [None, Some([0x41; 20]), Some([0; 20])] {
                    for action_tag in [ActionTag::Primary(7), ActionTag::Fallback(8)] {
                        let case = Intent {
                            signer,
                            vault,
                            action_tag,
                            ..intent(kind)
                        };
                        let bytes = written(&case);
                        assert_eq!(
                            decode(&bytes, admitted),
                            Ok(Some(Record::Intent(case))),
                            "{case:?}"
                        );
                        cases += 1;
                    }
                }
            }
        }
        assert!(cases > 1_000, "{cases} cases");
    }

    #[test]
    fn an_account_wide_record_is_never_unresolved() {
        let asked = std::cell::RefCell::new(Vec::new());
        let resolves_nothing = |symbol: &str| {
            asked.borrow_mut().push(symbol.to_owned());
            None
        };

        let schedule_cancel = intent(IntentKind::ScheduleCancel {
            schedule: CancelSchedule::Clear,
        });
        let bytes = written(&schedule_cancel);
        assert_eq!(
            decode(&bytes, resolves_nothing),
            Ok(Some(Record::Intent(schedule_cancel)))
        );
        assert!(
            asked.borrow().is_empty(),
            "the resolver was asked for {asked:?}"
        );

        // A per-instrument intent is resolved, and with nothing to resolve to
        // it is a record for an instrument this reader did not admit.
        let new = every_intent_kind()[0];
        assert!(matches!(new, IntentKind::New { .. }));
        assert_eq!(decode(&written(&intent(new)), resolves_nothing), Ok(None));
        assert_eq!(*asked.borrow(), [SYMBOL]);

        // Kind 15 with a symbol where its empty one belongs.
        let mut body = vec![VERSION, KIND_INTENT_SCHEDULE_CANCEL];
        body.extend_from_slice(&(SYMBOL.len() as u16).to_le_bytes());
        body.extend_from_slice(SYMBOL.as_bytes());
        // The rest of the record as the writer puts it, after its symbol.
        body.extend_from_slice(&bytes[HEADER + 2..]);
        let mut named = (body.len() as u32).to_le_bytes().to_vec();
        named.extend_from_slice(&body);
        assert_eq!(
            decode(&named, admitted),
            Err(RecordError::Malformed {
                detail: "an account-wide schedule-cancel names a symbol"
            })
        );
    }

    /// Where `common`'s signer begins in a record naming [`SYMBOL`]: the
    /// header, the symbol, the timestamp, the tag's rule and value, and the
    /// nonce.
    const SIGNER_AT: usize = HEADER + 2 + SYMBOL.len() + 8 + 1 + 8 + 8;

    #[test]
    fn a_present_all_zero_signer_is_malformed() {
        let cancel = intent(IntentKind::Cancel {
            instrument: handle(),
            entry: ActionEntry::SINGLE,
            order_id: 9,
        });
        let mut bytes = written(&cancel);
        assert_eq!(bytes[SIGNER_AT], PRESENT);
        assert_eq!(bytes[SIGNER_AT + 1..SIGNER_AT + 21], signer().bytes());
        bytes[SIGNER_AT + 1..SIGNER_AT + 21].fill(0);
        assert_eq!(
            decode(&bytes, admitted),
            Err(RecordError::Malformed {
                detail: "a present signer is all zero"
            })
        );
    }

    #[test]
    fn an_entry_index_at_its_count_is_malformed() {
        let cancel = Intent {
            signer: None,
            vault: None,
            ..intent(IntentKind::Cancel {
                instrument: handle(),
                entry: ActionEntry::new(2, 3).expect("2 of 3"),
                order_id: 9,
            })
        };
        let mut bytes = written(&cancel);
        // Two absent tags, then the index and the count.
        let entry_at = SIGNER_AT + 2;
        assert_eq!(bytes[entry_at..entry_at + 4], [2, 0, 3, 0]);
        bytes[entry_at] = 3;
        assert_eq!(
            decode(&bytes, admitted),
            Err(RecordError::Malformed {
                detail: "an entry's index is not below its count"
            })
        );
        bytes[entry_at..entry_at + 4].copy_from_slice(&[0, 0, 0, 0]);
        assert_eq!(
            decode(&bytes, admitted),
            Err(RecordError::Malformed {
                detail: "an entry's index is not below its count"
            }),
            "a count of 0"
        );
    }

    #[test]
    fn a_schedule_at_zero_reads_as_the_clear() {
        // The record has no tag for set or cleared: 0 clears, as on the wire.
        // So a set switch at time 0 has no encoding to arrive in, and a zero
        // always reads back as the clear.
        let set = intent(IntentKind::ScheduleCancel {
            schedule: CancelSchedule::Set {
                fires_at_ms: NonZeroU64::MIN,
            },
        });
        let mut bytes = written(&set);
        let at = bytes.len() - 8;
        assert_eq!(bytes[at..], 1u64.to_le_bytes());
        bytes[at..].fill(0);
        let cleared = intent(IntentKind::ScheduleCancel {
            schedule: CancelSchedule::Clear,
        });
        assert_eq!(decode(&bytes, admitted), Ok(Some(Record::Intent(cleared))));
    }

    /// A perp-stats record for `SYMBOL` with its funding interval and next
    /// funding time present, and the offset of each value behind its tag.
    fn perp_stats_written() -> (Vec<u8>, usize, usize) {
        let mut stats = PerpStats::fetched_at(7);
        stats.funding_interval_hours = NonZeroU8::new(8);
        stats.next_funding_ts_ns = NonZeroU64::new(9);
        let mut bytes = Vec::new();
        RecordWriter::new()
            .write(
                SYMBOL,
                &Event::PerpStats {
                    instrument: handle(),
                    stats: &stats,
                },
                &mut bytes,
            )
            .expect("the encoding covers perp-stats");
        // Length, version, kind, the symbol's length and bytes, the fetched
        // time, then the interval's tag. The twelve absent scalars after the
        // hours are one tag each, then the next funding time's tag.
        let hours_at = 4 + 1 + 1 + 2 + SYMBOL.len() + 8 + 1;
        let next_funding_at = hours_at + 1 + 12 + 1;
        assert_eq!(bytes[hours_at - 1], PRESENT);
        assert_eq!(bytes[hours_at], 8);
        assert_eq!(bytes[next_funding_at - 1], PRESENT);
        assert_eq!(
            bytes[next_funding_at..next_funding_at + 8],
            9u64.to_le_bytes()
        );
        (bytes, hours_at, next_funding_at)
    }

    #[test]
    fn a_zero_funding_interval_behind_its_presence_tag_is_malformed() {
        // The boundary holds the interval as NonZeroU8, so a present zero is
        // a writer saying something the event cannot. Absent is the tag.
        let (mut bytes, hours_at, _) = perp_stats_written();
        bytes[hours_at] = 0;
        assert_eq!(
            decode(&bytes, admitted),
            Err(RecordError::Malformed {
                detail: "a present funding interval is zero"
            })
        );
    }

    #[test]
    fn a_zero_next_funding_time_behind_its_presence_tag_is_malformed() {
        let (mut bytes, _, next_funding_at) = perp_stats_written();
        bytes[next_funding_at..next_funding_at + 8].fill(0);
        assert_eq!(
            decode(&bytes, admitted),
            Err(RecordError::Malformed {
                detail: "a present next funding time is zero"
            })
        );
    }
}
