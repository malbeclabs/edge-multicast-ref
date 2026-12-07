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
//! # Except the batch boundary, which names none
//!
//! A batch boundary closes everything emitted since the one before, on every
//! instrument, so it has no symbol to name. Its record still carries one, empty,
//! in the place every other record carries its symbol. That keeps the envelope
//! every reader already deployed walks: version, kind, symbol. Such a reader
//! reads the symbol before it looks at the kind, so a boundary record with no
//! symbol would have it take the batch ID's bytes as a symbol length, report
//! the record truncated, and fail the whole payload, losing every record after
//! it. With the empty symbol it resolves `""` to no instrument and skips the
//! record, as it skips any record for an instrument it did not admit.
//!
//! [`decode`] returns a [`Record`] rather than an [`Event`], because a boundary
//! is not an event, and it never resolves the boundary's empty symbol.

use dz_adapter_core::{
    Aggressor, CancelReason, ClearScope, Event, ExecFlags, InstrumentRef, LiquidatedSide,
    Liquidation, LiquidationMethod, OrderFlags, Presence, Scalar, Side, SideUpdate, TradeFlags,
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

/// The width of a liquidated account.
const ACCOUNT_LEN: usize = 20;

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
/// event names an instrument and a boundary names none.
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
/// admits. A batch boundary names no instrument, so it is never `None`: its
/// symbol is empty and is not resolved.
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
        KIND_QUOTE
        | KIND_QUOTE_UPDATE_ID
        | KIND_TRADE
        | KIND_TRADE_LIQUIDATION
        | KIND_LEVEL
        | KIND_CLEAR
        | KIND_ORDER_ADD
        | KIND_ORDER_CANCEL
        | KIND_ORDER_EXECUTE => {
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
        found => return Err(RecordError::Kind { found }),
    };
    Ok(event)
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
