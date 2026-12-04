//! The loopback example's document and adapter.
//!
//! A module of its own so that `tests/order_feed.rs` composes the same blocks
//! and drives the same adapter over recording sinks: what the example sends
//! over a socket is then also what a test asserts, with no second copy of
//! either to drift.
//!
//! Three forms. Top-of-book alone, which is what `loopback.sh` has always read.
//! Top-of-book with market-by-order on the same shard, from the same adapter,
//! which states orders, an execution with its trade, a cancel and a batch
//! boundary. And order-intent alone, as its documented deployment runs it,
//! which states the feed's eight canonical intents, so what leaves the socket
//! is the golden vectors' bytes. `tests/order_intent.rs` runs that form.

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
}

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
    emitted: bool,
}

impl Fixture {
    #[must_use]
    pub const fn new(form: Form) -> Self {
        Self {
            form,
            offered: false,
            handle: None,
            emitted: false,
        }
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
        self.handle = out.list(&InstrumentSpec {
            symbol: SYMBOL,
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
        });
    }

    fn on_payload(
        &mut self,
        _payload: &Payload<'_>,
        out: &mut dyn EventSink,
    ) -> Result<(), ParseError> {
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
