//! A normalized-event record encoding, and the built-in adapter that reads it.
//!
//! Two things want the same encoding, pointed in opposite directions.
//!
//! **A venue whose integration is not Rust** cannot implement the adapter
//! trait, and would therefore be outside this whole boundary.
//! `[adapter] kind = "uds"` lets that integration be another process in any
//! language: it writes records, and [`UdsAdapter`] reads them. It costs a
//! serialization format and a copy per event, which is exactly why a Rust
//! venue should not use it — the design says so in as many words, and this
//! crate existing is not an argument against that.
//!
//! **A reference stream for the offline comparison** needs a publisher's own
//! normalized events written down. That is [`RecordWriter`], the same encoding
//! written rather than read.
//!
//! It is **not** what `[adapter.tee]` carries, and the distinction matters
//! because the two answer different questions. That fan-out carries
//! byte-identical copies of composed *wire* datagrams, so what it feeds a
//! recorder can be diffed against a subscriber-site archive datagram for
//! datagram — that stream exists today. This encoding is a publisher's
//! *normalized events*, upstream of the lowering, which is what makes a mapping
//! defect visible at all: a fanned-out datagram reproduces the defect
//! faithfully on both sides. Neither replaces the other, and the offline
//! re-lowering is the reason this half exists.
//!
//! # What this crate is not
//!
//! It opens no socket. Reading bytes off a Unix socket is a transport's job and
//! belongs to `dz-ingress-*`; [`UdsAdapter`] is an [`Adapter`], so it is handed
//! payloads and asked what they mean. That split is the same one the boundary
//! rests on everywhere else, and it is why this adapter is testable with no
//! socket at all.

#![forbid(unsafe_code)]

pub mod record;

pub use record::{
    decode, record_len, Record, RecordError, RecordWriteError, RecordWriter, HEADER, VERSION,
};

use std::collections::HashMap;

use dz_adapter_core::{
    Adapter, ConnectionId, DisconnectReason, Event, EventSink, InstrumentRef, InstrumentSpec,
    ListingSink, ParseError, Payload,
};

/// The upstream message types this adapter counts.
///
/// This encoding's own names rather than a venue's: whatever the process on
/// the other end calls its messages, what arrives here is a record. A record
/// this build read is a `record`.
const RECORD: &str = "record";
/// A record skipped because its version or kind is one this build does not
/// know. Counted apart, because a skipped record is an event that never
/// reached the lowering: a writer upgraded before its publisher drops every
/// record of the new kind, and under `record` that loss would not show.
const SKIPPED: &str = "skipped";
const MESSAGE_TYPES: &[&str] = &[RECORD, SKIPPED];

/// The built-in adapter for a source that is another process.
///
/// # What it decides, which is almost nothing
///
/// It resolves a record's symbol to the handle the runtime minted, and hands
/// the event on, and a batch boundary record on as a batch boundary. It holds
/// no book, applies no microstructure and refuses no value — because the
/// process on the other side already did all of that, and this is the seam it
/// crosses rather than a second opinion about it.
///
/// Holding no book, it refuses both snapshot pulls, `snapshot` and
/// `snapshot_orders`, by their defaults. The record encoding carries no
/// snapshot of either grain.
///
/// # The listings are the caller's
///
/// A record names a symbol, so this adapter can only resolve symbols it was
/// told to offer. Which instruments those are is configuration — the source
/// process and the publisher have to agree out of band, and there is no
/// discovery in this encoding. Stated because it is the one thing a reader
/// will expect and not find.
pub struct UdsAdapter {
    /// The specifications this adapter offers, from configuration.
    listings: Vec<UdsListing>,
    /// How many have been offered. Offering is idempotent at the sink, but
    /// re-walking the set every poll is work proportional to the set rather
    /// than to what changed.
    offered: usize,
    /// Symbol to the handle the runtime minted for it.
    admitted: HashMap<String, InstrumentRef>,
}

/// One instrument a source process will send records for, as configuration
/// states it.
///
/// An owned mirror of [`InstrumentSpec`] and the one place in this family where
/// such a mirror is right: the spec borrows, and this has to outlive the poll
/// that offers it.
#[derive(Debug, Clone)]
pub struct UdsListing {
    pub symbol: String,
    /// Which shard this instrument is admitted to, or `None` for the default.
    ///
    /// `Option` rather than a `String` defaulted to
    /// [`DEFAULT_SHARD`](dz_adapter_core::DEFAULT_SHARD): a source process with
    /// no partition to state says nothing here, and `poll_listings` then calls
    /// `list` rather than naming the token itself. One spelling of the default,
    /// and it stays in the crate that owns it.
    pub shard: Option<String>,
    pub leg1: Option<String>,
    pub leg2: Option<String>,
    pub asset_class: dz_adapter_core::AssetClass,
    pub price_exponent: i8,
    pub qty_exponent: i8,
    pub market_model: dz_adapter_core::MarketModel,
    pub tick_size: String,
    pub lot_size: String,
    pub contract_value: Option<String>,
    pub quoted_per_contract: Option<String>,
    pub expiry_ns: Option<u64>,
    pub settle_type: dz_adapter_core::SettleType,
    pub price_bound: dz_adapter_core::PriceBound,
}

impl UdsListing {
    fn spec(&self) -> InstrumentSpec<'_> {
        use dz_adapter_core::Scalar;
        InstrumentSpec {
            symbol: &self.symbol,
            venue_key: None,
            leg1: self.leg1.as_deref(),
            leg2: self.leg2.as_deref(),
            asset_class: self.asset_class,
            price_exponent: self.price_exponent,
            qty_exponent: self.qty_exponent,
            market_model: self.market_model,
            tick_size: Scalar::Text(&self.tick_size),
            lot_size: Scalar::Text(&self.lot_size),
            contract_value: self.contract_value.as_deref().map(Scalar::Text),
            quoted_per_contract: self.quoted_per_contract.as_deref().map(Scalar::Text),
            expiry_ns: self.expiry_ns,
            settle_type: self.settle_type,
            price_bound: self.price_bound,
        }
    }
}

impl UdsAdapter {
    /// An adapter that will offer `listings` and read records for them.
    #[must_use]
    pub fn new(listings: Vec<UdsListing>) -> Self {
        Self {
            listings,
            offered: 0,
            admitted: HashMap::new(),
        }
    }

    /// The handle for a symbol, if the runtime admitted it.
    #[must_use]
    pub fn handle(&self, symbol: &str) -> Option<InstrumentRef> {
        self.admitted.get(symbol).copied()
    }
}

impl Adapter for UdsAdapter {
    fn message_types(&self) -> &[&'static str] {
        MESSAGE_TYPES
    }

    /// Offer the configured set, each entry on the shard it names.
    ///
    /// A listing with no shard is offered through `list`, which is the default
    /// shard: this adapter computes no partition of its own, and the one it
    /// passes on is the one configuration stated. A `None` back is ordinary —
    /// over the cap, or a shard this publisher was not configured with — and
    /// costs that listing rather than the poll, so the symbol simply resolves to
    /// no handle and its records are counted as unroutable.
    fn poll_listings(&mut self, out: &mut dyn ListingSink) {
        while self.offered < self.listings.len() {
            let listing = &self.listings[self.offered];
            self.offered += 1;
            let admitted = match &listing.shard {
                Some(shard) => out.list_on(shard, &listing.spec()),
                None => out.list(&listing.spec()),
            };
            if let Some(handle) = admitted {
                self.admitted.insert(listing.symbol.clone(), handle);
            }
        }
    }

    fn on_disconnected(&mut self, _conn: ConnectionId, _reason: DisconnectReason) {
        // Nothing to invalidate. This adapter holds no book, and the handles it
        // holds are the runtime's and survive a reconnect — a source process
        // restarting does not un-admit an instrument.
    }

    /// One payload, which is **one or more** records.
    ///
    /// A transport that reads a byte stream hands over whatever arrived, so a
    /// payload may hold several records or the caller may have already split
    /// them. Both work: the loop steps by each record's declared length, and a
    /// trailing partial record is [`ParseError::Truncated`] rather than a
    /// silent stop — a reader that quietly ignored a partial tail would lose
    /// one event per read on a stream that never aligns.
    ///
    /// A record whose version or kind this build does not know is **skipped**,
    /// not failed. That is the reason the length comes first: a newer writer
    /// stays readable, and one unknown record does not end the stream. It is
    /// counted as a `skipped` message rather than a `record`, because the
    /// event it held is lost.
    fn on_payload(
        &mut self,
        payload: &Payload<'_>,
        out: &mut dyn EventSink,
    ) -> Result<(), ParseError> {
        let mut rest = payload.bytes;
        while !rest.is_empty() {
            let Some(len) = record_len(rest) else {
                return Err(ParseError::truncated("a record is split across payloads"));
            };
            let (record, tail) = rest.split_at(len);
            rest = tail;

            // Decoded before the message is counted, so the count can say
            // whether this build read it. The sink still sees the message
            // before its event.
            let decoded = decode(record, |symbol| self.admitted.get(symbol).copied());
            out.upstream_message(match decoded {
                Err(RecordError::Version { .. } | RecordError::Kind { .. }) => SKIPPED,
                _ => RECORD,
            });
            match decoded {
                Ok(Some(Record::Event(event))) => out.event(event),
                // Lent to the event, as an adapter lends the one it built on
                // its stack. An account-wide one names no instrument and is
                // never a record this runtime did not admit.
                Ok(Some(Record::Intent(intent))) => out.event(Event::Intent(&intent)),
                // Lent the same way.
                Ok(Some(Record::PerpStats { instrument, stats })) => out.event(Event::PerpStats {
                    instrument,
                    stats: &stats,
                }),
                // Channel-wide: it names no instrument, so it is never a
                // record this runtime did not admit.
                Ok(Some(Record::BatchBoundary {
                    batch_id,
                    batch_ts_ns,
                })) => out.batch_boundary(batch_id, batch_ts_ns),
                // A record for an instrument this runtime did not admit. The
                // selection policy is the runtime's, and a source offering more
                // than it admits is the normal case.
                Ok(None) => {}
                Err(RecordError::Version { .. } | RecordError::Kind { .. }) => {}
                Err(RecordError::Truncated) => {
                    return Err(ParseError::truncated("a record declared more than it held"))
                }
                Err(RecordError::Malformed { detail }) => {
                    return Err(ParseError::malformed(detail))
                }
            }
        }
        Ok(())
    }
}
