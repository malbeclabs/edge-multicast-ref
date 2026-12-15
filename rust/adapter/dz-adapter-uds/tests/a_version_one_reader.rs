//! A record written today against the reader already deployed.
//!
//! `decode` and the adapter's payload loop below are frozen copies of this
//! crate's version-1 reader at 7b99f45, before kinds 6 to 10 existed, so a
//! change to the writer is judged against what an older publisher in the
//! field will do with it, not against this build's own reader. That reader
//! reads the symbol before it looks at the kind, and returns `Ok(None)` for a
//! symbol it cannot resolve, which is how it skips a record it does not know.
//! A boundary record without a symbol in that place would have it read the
//! batch ID as a symbol length and fail the payload as truncated, and an
//! account-wide schedule-cancel, kind 15, would fail the same way on its
//! timestamp.
//!
//! Do not update the frozen copy when the encoding changes. It stands for
//! readers nobody can redeploy.

use core::num::NonZeroU64;

use dz_adapter_core::{
    ActionEntry, ActionTag, Aggressor, CancelSchedule, ClearScope, Event, Grouping, InstrumentRef,
    Intent, IntentKind, ModifyTarget, OrderTerms, OrderType, PerpStats, Presence, ReduceFlags,
    Scalar, Side, SideUpdate, Signer, TimeInForce, TradeFlags, TriggerRole,
};
use dz_adapter_uds::{decode, Record, RecordError, RecordWriter};

const SYMBOL: &str = "EXAMPLE-1";

fn handle() -> InstrumentRef {
    InstrumentRef::from_admission(0)
}

fn admitted(symbol: &str) -> Option<InstrumentRef> {
    (symbol == SYMBOL).then(handle)
}

// The frozen version-1 reader, from `record.rs` at 7b99f45.

const VERSION: u8 = 1;
const HEADER: usize = 4 + 1 + 1;
const KIND_QUOTE: u8 = 1;
const KIND_TRADE: u8 = 2;
const KIND_LEVEL: u8 = 3;
const KIND_CLEAR: u8 = 4;
const KIND_QUOTE_UPDATE_ID: u8 = 5;

const SCALAR_TEXT: u8 = 0;
const SCALAR_FIXED: u8 = 1;

const SIDE_GONE: u8 = 0;
const SIDE_PRESENT: u8 = 1;

const SCOPE_ENTIRE_SIDE: u8 = 0;
const SCOPE_BOTH_SIDES: u8 = 1;
const SCOPE_FROM_PRICE: u8 = 2;

const ABSENT: u8 = 0;
const PRESENT: u8 = 1;

struct V1Reader<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl<'a> V1Reader<'a> {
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

fn version_one_decode<'a>(
    bytes: &'a [u8],
    mut resolve: impl FnMut(&str) -> Option<InstrumentRef>,
) -> Result<Option<Event<'a>>, RecordError> {
    if bytes.len() < HEADER {
        return Err(RecordError::Truncated);
    }
    let declared = u32::from_le_bytes(bytes[..4].try_into().expect("four bytes")) as usize;
    let body = bytes.get(4..4 + declared).ok_or(RecordError::Truncated)?;

    let mut r = V1Reader { bytes: body, at: 0 };
    let version = r.u8()?;
    if version != VERSION {
        return Err(RecordError::Version { found: version });
    }
    let kind = r.u8()?;
    let symbol = r.str()?;
    let Some(instrument) = resolve(symbol) else {
        return Ok(None);
    };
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
        KIND_TRADE => Event::Trade {
            instrument,
            source_ts_ns,
            px: r.scalar()?,
            qty: r.scalar()?,
            aggressor: r.aggressor()?,
            trade_id: r.optional_u64()?,
            cumulative_volume: r.optional_scalar()?,
            flags: r.trade_flags()?,
            // The one line that is not the frozen reader's: `Event::Trade`
            // grew this field after it, and no liquidation is what that
            // reader decoded.
            liquidation: None,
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
        found => return Err(RecordError::Kind { found }),
    };

    // A body with bytes left over is a writer and a reader that disagree about
    // this event's shape, which is exactly what the version exists to catch —
    // so it is malformed rather than tolerated. Tolerating it would let a
    // writer add a field silently and have half the fleet ignore it.
    if r.at != body.len() {
        return Err(RecordError::Malformed {
            detail: "the body carries more bytes than this event's shape",
        });
    }
    Ok(Some(event))
}

fn version_one_record_len(bytes: &[u8]) -> Option<usize> {
    let declared = u32::from_le_bytes(bytes.get(..4)?.try_into().ok()?) as usize;
    let total = declared.checked_add(4)?;
    (bytes.len() >= total).then_some(total)
}

/// The frozen version-1 adapter's payload loop: what `UdsAdapter::on_payload`
/// did with each record, minus the sink. A skipped record is `Ok(None)`, an
/// unknown version or kind; truncated or malformed fails the whole payload.
fn version_one_payload<'a>(mut rest: &'a [u8]) -> Result<Vec<Event<'a>>, RecordError> {
    let mut events = Vec::new();
    while !rest.is_empty() {
        let len = version_one_record_len(rest).ok_or(RecordError::Truncated)?;
        let (record, tail) = rest.split_at(len);
        rest = tail;
        match version_one_decode(record, admitted) {
            Ok(Some(event)) => events.push(event),
            Ok(None) | Err(RecordError::Version { .. } | RecordError::Kind { .. }) => {}
            Err(error @ (RecordError::Truncated | RecordError::Malformed { .. })) => {
                return Err(error)
            }
        }
    }
    Ok(events)
}

fn quote() -> Event<'static> {
    Event::Quote {
        instrument: handle(),
        source_ts_ns: 1_700_000_000_000_000_000,
        bid: SideUpdate::Present {
            px: Scalar::text("101.5"),
            qty: Scalar::text("2"),
            source_count: None,
        },
        ask: SideUpdate::Gone,
        venue_update_id: None,
    }
}

#[test]
fn a_version_one_reader_skips_a_batch_boundary_and_reads_on() {
    let mut writer = RecordWriter::new();
    for (batch_id, batch_ts_ns) in [(Some(0x1_0000_0009), 5), (None, 0)] {
        let mut boundary = Vec::new();
        writer.write_batch_boundary(batch_id, batch_ts_ns, &mut boundary);
        assert_eq!(
            version_one_decode(&boundary, admitted),
            Ok(None),
            "{batch_id:?}: the boundary is skipped as a record for no admitted instrument"
        );

        let mut payload = boundary;
        writer
            .write(SYMBOL, &quote(), &mut payload)
            .expect("the encoding covers a quote");
        assert_eq!(
            version_one_payload(&payload),
            Ok(vec![quote()]),
            "{batch_id:?}: the quote after the boundary is read"
        );
    }
}

/// The byte layout a writer in another language follows: the version-1
/// envelope with an empty symbol, then the boundary's own fields.
#[test]
fn a_batch_boundary_record_is_the_version_one_envelope_with_an_empty_symbol() {
    let mut bytes = Vec::new();
    RecordWriter::new().write_batch_boundary(Some(9), 5, &mut bytes);

    let mut expected = Vec::new();
    expected.extend_from_slice(&21u32.to_le_bytes()); // length
    expected.push(VERSION);
    expected.push(10); // kind
    expected.extend_from_slice(&0u16.to_le_bytes()); // symbol, empty
    expected.push(1); // batch ID present
    expected.extend_from_slice(&9u64.to_le_bytes());
    expected.extend_from_slice(&5u64.to_le_bytes()); // batch time
    assert_eq!(bytes, expected);
}

/// This build's reader holds the symbol to empty. A boundary has no
/// instrument, so a writer that names one has misread the encoding, and
/// accepting it would let that writer believe its symbol meant something.
#[test]
fn a_batch_boundary_that_names_a_symbol_is_malformed() {
    let mut body = vec![VERSION, 10];
    body.extend_from_slice(&u16::try_from(SYMBOL.len()).unwrap().to_le_bytes());
    body.extend_from_slice(SYMBOL.as_bytes());
    body.push(0); // no batch ID
    body.extend_from_slice(&5u64.to_le_bytes());
    let mut bytes = u32::try_from(body.len()).unwrap().to_le_bytes().to_vec();
    bytes.extend_from_slice(&body);

    assert_eq!(
        decode(&bytes, admitted),
        Err(RecordError::Malformed {
            detail: "a batch boundary names a symbol"
        })
    );

    // The same record with the symbol emptied is a boundary, which is what
    // makes the refusal about the symbol and not the setup.
    let mut writer_bytes = Vec::new();
    RecordWriter::new().write_batch_boundary(None, 5, &mut writer_bytes);
    assert_eq!(
        decode(&writer_bytes, admitted),
        Ok(Some(Record::BatchBoundary {
            batch_id: None,
            batch_ts_ns: 5
        }))
    );
}

/// One intent of each kind, kinds 11 to 15, each naming [`SYMBOL`] where
/// its kind names an instrument.
fn one_intent_of_each_kind() -> [Intent<'static>; 5] {
    let terms = OrderTerms {
        side: Some(Side::Ask),
        order_type: OrderType::TriggerLimit {
            px: Scalar::text("101.5"),
            trigger_px: Scalar::text("101"),
            role: TriggerRole::StopLoss,
        },
        tif: TimeInForce::Gtc,
        grouping: Grouping::NormalTpsl,
        reduce_only: true,
        qty: Scalar::text("2"),
    };
    let entry = ActionEntry::new(1, 4).expect("1 of 4");
    let kinds = [
        IntentKind::New {
            instrument: handle(),
            entry,
            terms,
            client_order_id: Some([0x61; 16]),
        },
        IntentKind::Cancel {
            instrument: handle(),
            entry,
            order_id: 9,
        },
        IntentKind::CancelByClientId {
            instrument: handle(),
            entry,
            client_order_id: [0x61; 16],
        },
        IntentKind::Modify {
            instrument: handle(),
            entry,
            target: ModifyTarget::OrderId(9),
            terms,
            new_client_order_id: None,
        },
        IntentKind::ScheduleCancel {
            schedule: CancelSchedule::Set {
                fires_at_ms: NonZeroU64::new(1_700_000_060_000).expect("not zero"),
            },
        },
    ];
    kinds.map(|kind| Intent {
        // Low 16 bits all set, so a record missing its symbol has the old
        // reader take the timestamp's first two bytes as a symbol length of
        // 65,535 and report the record truncated. A timestamp whose low bits
        // were zero would read as an empty symbol and hide the mistake.
        source_ts_ns: 1_700_000_000_000_065_535,
        action_tag: ActionTag::Primary(7),
        nonce: 1_700_000_000_123,
        signer: Signer::new([0x21; 20]),
        vault: Some([0x41; 20]),
        kind,
    })
}

#[test]
fn an_old_reader_skips_every_intent_record() {
    // The four that name an instrument resolve, then fail on the kind, which
    // the old reader skips. The account-wide one resolves its empty symbol to
    // nothing and is skipped before its kind is read.
    let mut writer = RecordWriter::new();
    let mut payload = Vec::new();
    for intent in one_intent_of_each_kind() {
        writer
            .write(SYMBOL, &Event::Intent(&intent), &mut payload)
            .expect("the encoding covers every intent");
    }
    writer
        .write(SYMBOL, &quote(), &mut payload)
        .expect("the encoding covers a quote");
    assert_eq!(
        version_one_payload(&payload),
        Ok(vec![quote()]),
        "the old reader skips the five intents and reads the quote"
    );
}

#[test]
fn an_old_reader_skips_a_perp_stats_record() {
    // Kind 16 names its instrument by symbol where every kind does, so the
    // old reader resolves it, reads the fetched time as a timestamp, fails on
    // the kind, and skips the record by its length.
    let mut stats = PerpStats::fetched_at(1_700_000_000_000_000_013);
    stats.funding = Some(Scalar::text("0.0000125"));
    let mut writer = RecordWriter::new();
    let mut payload = Vec::new();
    writer
        .write(
            SYMBOL,
            &Event::PerpStats {
                instrument: handle(),
                stats: &stats,
            },
            &mut payload,
        )
        .expect("the encoding covers perp-stats");
    writer
        .write(SYMBOL, &quote(), &mut payload)
        .expect("the encoding covers a quote");
    assert_eq!(
        version_one_payload(&payload),
        Ok(vec![quote()]),
        "the old reader skips the perp-stats record and reads the quote"
    );
}

#[test]
fn an_old_reader_skips_an_order_reduce_record() {
    // Kind 17 names its instrument by symbol where every kind does, so the
    // old reader resolves it, reads the timestamp, fails on the kind, and
    // skips the record by its length.
    let mut writer = RecordWriter::new();
    let mut payload = Vec::new();
    writer
        .write(
            SYMBOL,
            &Event::OrderReduce {
                instrument: handle(),
                source_ts_ns: 1_700_000_000_000_000_014,
                order_id: 7,
                new_qty: Scalar::text("1.5"),
                flags: ReduceFlags {
                    position_lost: true,
                },
            },
            &mut payload,
        )
        .expect("the encoding covers a reduction");
    writer
        .write(SYMBOL, &quote(), &mut payload)
        .expect("the encoding covers a quote");
    assert_eq!(
        version_one_payload(&payload),
        Ok(vec![quote()]),
        "the old reader skips the reduction and reads the quote"
    );
}
