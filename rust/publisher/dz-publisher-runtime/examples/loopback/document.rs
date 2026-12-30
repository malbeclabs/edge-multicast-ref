//! The loopback example's document and adapter.
//!
//! A module of its own so that `tests/order_feed.rs` composes the same blocks
//! and drives the same adapter over recording sinks: what the example sends
//! over a socket is then also what a test asserts, with no second copy of
//! either to drift.
//!
//! Four forms. Top-of-book alone, which is what `loopback.sh` has always read.
//! Top-of-book with market-by-order on the same shard, from the same adapter,
//! which states orders, an execution with its trade, a cancel and a batch
//! boundary. Order-intent alone, as its documented deployment runs it, which
//! states the feed's eight canonical intents, so what leaves the socket is the
//! golden vectors' bytes. `tests/order_intent.rs` runs that form. And
//! perp-stats alone, on a shard of its own, which states one poll's full pass
//! of a dozen perpetuals with some values absent. `tests/perp_stats.rs` runs
//! that form.

#![allow(dead_code)]

use std::net::Ipv4Addr;
use std::time::Duration;

use dz_adapter_core::{
    Adapter, AdapterError, Aggressor, AssetClass, CancelReason, EventSink, ExecFlags,
    InstrumentRef, InstrumentSpec, ListingSink, MarketModel, OrderFlags, OrderSnapshotSink,
    ParseError, Payload, PriceBound, RestingOrder, Scalar, SettleType, Side, SideUpdate,
    TradeFlags,
};
use dz_publisher_lowering::SourceId;
use dz_publisher_runtime::config::{Feed, FeedSpec, ShardName};

/// The order-intent feed's canonical intents, which the order-intent form
/// publishes. The test harness loads the same file; see its `canonical`.
#[allow(clippy::duplicate_mod)]
#[path = "intents.rs"]
pub mod intents;

/// The one instrument this publishes, and the values a subscriber will see.
pub const SYMBOL: &str = "LOOPBACK-1";
pub const INSTRUMENT_ID: u32 = 1;
pub const SOURCE_ID: u16 = 1;
pub const CHANNEL_ID: u8 = 0;
/// The market-by-order block's `Channel ID`, beside top-of-book's.
pub const ORDER_CHANNEL_ID: u8 = 1;
pub const PRICE_EXPONENT: i8 = -4;
pub const QTY_EXPONENT: i8 = -2;

/// Which feeds the document names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Form {
    /// One top-of-book block.
    TopOfBook,
    /// Top-of-book and market-by-order on one shard.
    WithOrders,
    /// One order-intent block, alone, under the vectors' `Source ID`.
    OrderIntent,
    /// One perp-stats block, alone on its shard, perpetuals only.
    PerpStats,
}

/// The perp-stats form's perpetuals: a dozen, so one pass is two datagrams,
/// nine and three.
pub const PERP_SYMBOLS: [&str; 12] = [
    "LOOPBACK-PERP-1",
    "LOOPBACK-PERP-2",
    "LOOPBACK-PERP-3",
    "LOOPBACK-PERP-4",
    "LOOPBACK-PERP-5",
    "LOOPBACK-PERP-6",
    "LOOPBACK-PERP-7",
    "LOOPBACK-PERP-8",
    "LOOPBACK-PERP-9",
    "LOOPBACK-PERP-10",
    "LOOPBACK-PERP-11",
    "LOOPBACK-PERP-12",
];

/// The order-intent form's instrument, at the vectors' exponents.
pub const INTENT_SYMBOL: &str = "LOOPBACK-INTENT-1";

/// Where the document's blocks send.
#[derive(Debug, Clone, Copy)]
pub struct Destinations {
    pub group: Ipv4Addr,
    pub mktdata_port: u16,
    pub refdata_port: u16,
    pub order_mktdata_port: u16,
    pub order_refdata_port: u16,
    pub order_snapshot_port: u16,
    pub intent_mktdata_port: u16,
    pub intent_refdata_port: u16,
    pub perp_stats_mktdata_port: u16,
    pub perp_stats_refdata_port: u16,
}

/// The document's `[[feed]]` blocks, resolved.
#[must_use]
pub fn feeds(form: Form, to: Destinations) -> Vec<Feed> {
    let source_id = SourceId::new(SOURCE_ID).expect("in the assigned range");
    let top_of_book = Feed {
        spec: FeedSpec::TopOfBook,
        shard: ShardName::default_shard(),
        channel_id: CHANNEL_ID,
        source_id,
        group: to.group,
        mktdata_port: to.mktdata_port,
        refdata_port: to.refdata_port,
        snapshot_port: None,
        // Top-of-book carries no snapshot port, so there is no rotation to
        // configure; a cycle here would be refused at load.
        snapshot_cycle: None,
        snapshot_rate: None,
        send_buffer_bytes: None,
        heartbeat_interval: Duration::from_secs(1),
        definition_cycle: Duration::from_secs(1),
        manifest_cadence: Duration::from_millis(200),
        idle_guard: Duration::from_secs(3600),
    };
    match form {
        Form::TopOfBook => vec![top_of_book],
        Form::WithOrders => {
            let orders = Feed {
                spec: FeedSpec::MarketByOrder,
                channel_id: ORDER_CHANNEL_ID,
                mktdata_port: to.order_mktdata_port,
                refdata_port: to.order_refdata_port,
                snapshot_port: Some(to.order_snapshot_port),
                // The example takes the one snapshot it sends itself, so no
                // rotation runs under it.
                snapshot_cycle: None,
                ..top_of_book.clone()
            };
            vec![top_of_book, orders]
        }
        // `Channel ID` 0, the one channel its specification defines, two
        // ports, and no snapshot key.
        Form::OrderIntent => vec![Feed {
            spec: FeedSpec::OrderIntent,
            channel_id: 0,
            source_id: SourceId::new(intents::SOURCE_ID).expect("in the assigned range"),
            mktdata_port: to.intent_mktdata_port,
            refdata_port: to.intent_refdata_port,
            ..top_of_book
        }],
        // Alone: a perp-stats shard names no other feed, because its
        // admission is perpetuals only. Two ports and no snapshot key, since
        // each poll is a full pass.
        Form::PerpStats => vec![Feed {
            spec: FeedSpec::PerpStats,
            mktdata_port: to.perp_stats_mktdata_port,
            refdata_port: to.perp_stats_refdata_port,
            ..top_of_book
        }],
    }
}

/// An adapter that offers one instrument and emits a fixed set of events.
///
/// A real venue's adapter in place of this is the only difference between this
/// example and a publisher: everything below it is the shared runtime.
pub struct Fixture {
    form: Form,
    offered: bool,
    handle: Option<InstrumentRef>,
    /// The perp-stats form's perpetuals, in listing order.
    perpetuals: Vec<InstrumentRef>,
    emitted: bool,
}

impl Fixture {
    #[must_use]
    pub const fn new(form: Form) -> Self {
        Self {
            form,
            offered: false,
            handle: None,
            perpetuals: Vec::new(),
            emitted: false,
        }
    }

    /// The perp-stats form's perpetuals the runtime admitted, in listing
    /// order.
    #[must_use]
    pub fn perpetuals(&self) -> &[InstrumentRef] {
        &self.perpetuals
    }

    /// The instrument, once the runtime has admitted it.
    #[must_use]
    pub const fn handle(&self) -> Option<InstrumentRef> {
        self.handle
    }
}

impl Adapter for Fixture {
    fn message_types(&self) -> &[&'static str] {
        &["fixture"]
    }

    fn poll_listings(&mut self, out: &mut dyn ListingSink) {
        if self.offered {
            return;
        }
        self.offered = true;
        if self.form == Form::PerpStats {
            for symbol in PERP_SYMBOLS {
                if let Some(handle) = out.list(&InstrumentSpec {
                    symbol,
                    asset_class: AssetClass::PerpetualFuture,
                    ..spot(symbol)
                }) {
                    self.perpetuals.push(handle);
                }
            }
            return;
        }
        if self.form == Form::OrderIntent {
            self.handle = out.list(&InstrumentSpec {
                symbol: INTENT_SYMBOL,
                venue_key: None,
                leg1: None,
                leg2: None,
                asset_class: AssetClass::CryptoSpot,
                price_exponent: intents::PRICE_EXPONENT,
                qty_exponent: intents::QTY_EXPONENT,
                market_model: MarketModel::Clob,
                tick_size: Scalar::text("0.01"),
                lot_size: Scalar::text("0.001"),
                contract_value: None,
                quoted_per_contract: None,
                expiry_ns: None,
                settle_type: SettleType::Cash,
                price_bound: PriceBound::NonNegative,
            });
            return;
        }
        self.handle = out.list(&spot(SYMBOL));
    }

    fn on_payload(
        &mut self,
        payload: &Payload<'_>,
        out: &mut dyn EventSink,
    ) -> Result<(), ParseError> {
        if self.form == Form::PerpStats {
            // One poll, one full pass: every admitted perpetual, each with
            // the payload's receive stamp as its fetch time. Repeated on
            // every payload, as a poll is.
            out.upstream_message("fixture");
            for (index, instrument) in self.perpetuals.iter().copied().enumerate() {
                let stats = perp_stats(index, payload.recv_ts_ns);
                out.event(dz_adapter_core::Event::PerpStats {
                    instrument,
                    stats: &stats,
                });
            }
            return Ok(());
        }
        let Some(instrument) = self.handle else {
            return Ok(());
        };
        if self.emitted {
            return Ok(());
        }
        self.emitted = true;
        out.upstream_message("fixture");

        if self.form == Form::OrderIntent {
            // The eight canonical intents, in the corpus's order: two order
            // news, a cancel, a cancel by client ID, two modifies and two
            // schedule-cancels, one setting the dead-man switch and one
            // clearing it.
            for (_, intent) in intents::canonical(instrument) {
                out.event(dz_adapter_core::Event::Intent(&intent));
            }
            return Ok(());
        }

        // A two-sided quote. 999.95 / 1000.05 at the price exponent, 125.00 /
        // 72.50 at the quantity exponent - the same values the cross-language
        // golden vector carries, so a subscriber's output can be read against
        // `testdata/golden/manifest.json`.
        out.event(dz_adapter_core::Event::Quote {
            instrument,
            source_ts_ns: 1_700_000_000_000_000_000,
            bid: SideUpdate::Present {
                px: Scalar::text("999.95"),
                qty: Scalar::text("125.00"),
                source_count: Some(3),
            },
            ask: SideUpdate::Present {
                px: Scalar::text("1000.05"),
                qty: Scalar::text("72.50"),
                source_count: Some(4),
            },
            venue_update_id: None,
        });

        // A one-sided quote, so the gone flag reaches a subscriber that has
        // never been sent one.
        out.event(dz_adapter_core::Event::Quote {
            instrument,
            source_ts_ns: 1_700_000_000_000_000_002,
            bid: SideUpdate::Gone,
            ask: SideUpdate::Present {
                px: Scalar::text("1000.05"),
                qty: Scalar::text("72.50"),
                source_count: None,
            },
            venue_update_id: None,
        });

        if self.form == Form::WithOrders {
            // The book behind the quote: a bid, an ask, and an ask at the
            // trade's price that the trade fills.
            for (order_id, side, px, qty) in [
                (1, Side::Bid, "999.95", "125.00"),
                (2, Side::Ask, "1000.05", "72.50"),
                (3, Side::Ask, "1000.00", "5.00"),
            ] {
                out.event(dz_adapter_core::Event::OrderAdd {
                    instrument,
                    source_ts_ns: 1_700_000_000_000_000_000,
                    order_id,
                    side,
                    px: Scalar::text(px),
                    qty: Scalar::text(qty),
                    flags: OrderFlags::NONE,
                });
            }
            out.event(dz_adapter_core::Event::OrderExecute {
                instrument,
                source_ts_ns: 1_700_000_000_000_000_001,
                order_id: 3,
                px: Scalar::text("1000.00"),
                qty: Scalar::text("5.00"),
                aggressor: Aggressor::Buy,
                trade_id: Some(987_654_321),
                flags: ExecFlags {
                    full_fill: true,
                    ..ExecFlags::NONE
                },
            });
        }

        out.event(dz_adapter_core::Event::Trade {
            instrument,
            source_ts_ns: 1_700_000_000_000_000_001,
            px: Scalar::text("1000.00"),
            qty: Scalar::text("5.00"),
            aggressor: Aggressor::Buy,
            trade_id: Some(987_654_321),
            cumulative_volume: Some(Scalar::text("10000.00")),
            flags: TradeFlags {
                sweep: true,
                ..TradeFlags::NONE
            },
            liquidation: None,
        });

        if self.form == Form::WithOrders {
            out.event(dz_adapter_core::Event::OrderCancel {
                instrument,
                source_ts_ns: 1_700_000_000_000_000_003,
                order_id: 1,
                reason: CancelReason::UserCancel,
            });
            // The batch is complete: one boundary, channel-wide, numbered by
            // the venue.
            out.batch_boundary(Some(1), 1_700_000_000_000_000_003);
        }
        Ok(())
    }

    /// What rests once the events above have happened: the ask the trade did
    /// not reach.
    fn snapshot_orders(
        &self,
        _instrument: InstrumentRef,
        out: &mut dyn OrderSnapshotSink,
    ) -> Result<(), AdapterError> {
        if !self.emitted {
            return Err(AdapterError::NotReady {
                detail: "the fixture has emitted no orders yet",
            });
        }
        out.order(RestingOrder {
            order_id: 2,
            side: Side::Ask,
            px: Scalar::text("1000.05"),
            qty: Scalar::text("72.50"),
            flags: OrderFlags::NONE,
            enter_ts_ns: 1_700_000_000_000_000_000,
        });
        Ok(())
    }
}

/// The example's spot instrument, at the example's exponents. The
/// perp-stats form states its perpetuals from it.
fn spot(symbol: &str) -> InstrumentSpec<'_> {
    InstrumentSpec {
        symbol,
        venue_key: None,
        leg1: None,
        leg2: None,
        asset_class: AssetClass::CryptoSpot,
        price_exponent: PRICE_EXPONENT,
        qty_exponent: QTY_EXPONENT,
        market_model: MarketModel::Clob,
        tick_size: Scalar::text("0.0001"),
        lot_size: Scalar::text("0.01"),
        contract_value: None,
        quoted_per_contract: None,
        expiry_ns: None,
        settle_type: SettleType::Cash,
        price_bound: PriceBound::NonNegative,
    }
}

/// What the `index`th perpetual states in one poll fetched at
/// `fetched_ts_ns`.
///
/// Prices and quantities at the example's exponents; the day's notional and
/// the rates as decimal text, which the lowering scales at the spec's fixed
/// exponents. Some values are absent, as a venue's response may leave them:
/// every fourth perpetual states no impact prices, and every sixth no
/// premium. An absent value leaves as `0`, the wire's marker.
#[must_use]
pub fn perp_stats(index: usize, fetched_ts_ns: u64) -> dz_adapter_core::PerpStats<'static> {
    let step = i64::try_from(index).unwrap_or(0) * 10_000;
    let mut stats = dz_adapter_core::PerpStats::fetched_at(fetched_ts_ns);
    stats.funding_interval_hours = std::num::NonZeroU8::new(1);
    stats.mark_px = Some(Scalar::fixed(10_000_250 + step, PRICE_EXPONENT));
    stats.oracle_px = Some(Scalar::fixed(10_000_100 + step, PRICE_EXPONENT));
    stats.mid_px = Some(Scalar::fixed(10_000_000 + step, PRICE_EXPONENT));
    stats.prev_day_px = Some(Scalar::fixed(9_800_000 + step, PRICE_EXPONENT));
    if index % 4 != 3 {
        stats.impact_bid_px = Some(Scalar::fixed(9_999_000 + step, PRICE_EXPONENT));
        stats.impact_ask_px = Some(Scalar::fixed(10_001_000 + step, PRICE_EXPONENT));
    }
    stats.open_interest = Some(Scalar::fixed(1_234_567, QTY_EXPONENT));
    stats.day_base_volume = Some(Scalar::fixed(7_654_321, QTY_EXPONENT));
    stats.day_notional_volume = Some(Scalar::text("987654321.01"));
    stats.funding = Some(Scalar::text("0.0000125"));
    stats.predicted_funding = Some(Scalar::text("-0.00000625"));
    if index % 6 != 5 {
        stats.premium = Some(Scalar::text("-0.00031"));
    }
    stats.next_funding_ts_ns =
        std::num::NonZeroU64::new(fetched_ts_ns.saturating_add(3_600_000_000_000));
    stats
}
