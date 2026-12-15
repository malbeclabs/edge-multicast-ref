//! An order-book adapter, written against the public boundary and nothing else.
//!
//! The shape the market-by-order surface was built for: a venue whose upstream
//! writes each block across several payloads, whose block is complete when a
//! later block appears or when its grace ends, and which holds every resting
//! order. The adapter here holds a block's rows until one of those, then
//! applies them to its book and emits them as order events, a trade beside the
//! execution that made it, and the block's boundary. Its order snapshot writes
//! the book it has emitted, never the one it holds.
//!
//! A payload is taken whole or not at all: a row it cannot read drops every
//! row it carried, and the payload is a parse error. Dropping its rows means
//! the book has diverged from upstream, so the adapter says `desynchronised`
//! before it returns the error. It cannot wait for a later row to show the
//! gap: a dropped add shows when a later row names its order, but a dropped
//! cancel leaves an order resting for good, and a dropped execute leaves its
//! quantity wrong, and no later row says so. An execute or a cancel for an
//! order the book does not hold has diverged too, and says the same rather
//! than publishing on.
//!
//! It is also the worked example `Adapter::snapshot_orders` points to.

use dz_adapter_core::{
    Adapter, AdapterError, Aggressor, CancelReason, ConnectionId, Desync, Event, EventSink,
    ExecFlags, InstrumentRef, ListingSink, OrderFlags, OrderSnapshotSink, ParseError, Payload,
    ReduceFlags, RestingOrder, Scalar, Side, TradeFlags,
};

/// How long a block stays open after its first payload.
const GRACE_NS: u64 = 500_000_000;
/// The venue's price and quantity exponents, stated with every scalar.
const PX_EXP: i8 = -2;
const QTY_EXP: i8 = 0;

/// One row of a block, parsed to fixed values, so a held row borrows nothing
/// from the payload it came in.
#[derive(Debug, Clone, Copy)]
enum Row {
    Add {
        order_id: u64,
        side: Side,
        px: i64,
        qty: i64,
    },
    Execute {
        order_id: u64,
        px: i64,
        qty: i64,
        trade_id: u64,
    },
    Cancel {
        order_id: u64,
    },
    Reduce {
        order_id: u64,
        new_qty: i64,
        position_lost: bool,
    },
}

/// One order resting in the venue's book.
#[derive(Debug, Clone, Copy)]
struct Resting {
    order_id: u64,
    side: Side,
    px: i64,
    qty: i64,
    enter_ts_ns: u64,
}

/// The block being held: its number, its time, its rows and its deadline.
#[derive(Debug, Default)]
struct Held {
    block: Option<(u64, u64, u64)>,
    /// Kept and cleared rather than rebuilt, so a steady block size allocates
    /// nothing.
    rows: Vec<Row>,
}

/// An adapter over a line format: `block <n> <ts_ns>`, then rows separated by
/// `;`, each `add <id> <bid|ask> <px> <qty>`, `exec <id> <px> <qty> <trade>`,
/// `cancel <id>` or `reduce <id> <new qty> <keep|lost>`.
///
/// The book is a `Vec` in queue order: an add goes to the back, and so does a
/// reduction the venue says lost the order its place, so the snapshot writes
/// each price's orders front first.
struct OrderBook {
    instrument: InstrumentRef,
    /// The book as emitted: every order event this adapter has emitted is
    /// applied here, and nothing it holds is.
    book: Vec<Resting>,
    held: Held,
    /// One payload's rows, parsed here first and moved to the held block only
    /// when every row read. Kept and cleared, as the held rows are.
    scratch: Vec<Row>,
    last_now_ns: u64,
}

impl OrderBook {
    fn new() -> Self {
        Self {
            instrument: InstrumentRef::from_admission(0),
            book: Vec::new(),
            held: Held::default(),
            scratch: Vec::new(),
            last_now_ns: 0,
        }
    }

    fn parse(text: &str) -> Result<Row, ParseError> {
        let mut fields = text.split_whitespace();
        let kind = fields.next().ok_or(ParseError::truncated("row"))?;
        let mut number = |what| {
            fields
                .next()
                .and_then(|field| field.parse::<i64>().ok())
                .ok_or(ParseError::malformed(what))
        };
        match kind {
            "add" => {
                let order_id = number("order id")? as u64;
                let side = match text.split_whitespace().nth(2) {
                    Some("bid") => Side::Bid,
                    Some("ask") => Side::Ask,
                    _ => return Err(ParseError::malformed("side")),
                };
                // The side was read by position; step past it.
                let _side = number("side");
                Ok(Row::Add {
                    order_id,
                    side,
                    px: number("px")?,
                    qty: number("qty")?,
                })
            }
            "exec" => Ok(Row::Execute {
                order_id: number("order id")? as u64,
                px: number("px")?,
                qty: number("qty")?,
                trade_id: number("trade id")? as u64,
            }),
            "cancel" => Ok(Row::Cancel {
                order_id: number("order id")? as u64,
            }),
            "reduce" => {
                let order_id = number("order id")? as u64;
                let new_qty = number("new qty")?;
                let position_lost = match text.split_whitespace().nth(3) {
                    Some("keep") => false,
                    Some("lost") => true,
                    _ => return Err(ParseError::malformed("position")),
                };
                Ok(Row::Reduce {
                    order_id,
                    new_qty,
                    position_lost,
                })
            }
            _ => Err(ParseError::schema("row")),
        }
    }

    /// Release the held block if its grace has ended by `now_ns`.
    fn release_if_due(&mut self, now_ns: u64, out: &mut dyn EventSink) {
        if self
            .held
            .block
            .is_some_and(|(_, _, deadline_ns)| now_ns >= deadline_ns)
        {
            self.release(out);
        }
    }

    /// Apply the held block's rows, emit them, then state its boundary.
    fn release(&mut self, out: &mut dyn EventSink) {
        let Some((block, block_ts_ns, _)) = self.held.block.take() else {
            return;
        };
        let rows = std::mem::take(&mut self.held.rows);
        for row in &rows {
            self.apply(*row, block_ts_ns, out);
        }
        // The buffer goes back, cleared, so the next block reuses it.
        self.held.rows = rows;
        self.held.rows.clear();
        // After the batch's last event, as the method's contract says.
        out.batch_boundary(Some(block), block_ts_ns);
    }

    /// Apply one row to the book and emit what it did, in that one step, so
    /// the book never holds what no event has stated.
    fn apply(&mut self, row: Row, ts_ns: u64, out: &mut dyn EventSink) {
        let instrument = self.instrument;
        match row {
            Row::Add {
                order_id,
                side,
                px,
                qty,
            } => {
                self.book.push(Resting {
                    order_id,
                    side,
                    px,
                    qty,
                    enter_ts_ns: ts_ns,
                });
                out.event(Event::OrderAdd {
                    instrument,
                    source_ts_ns: ts_ns,
                    order_id,
                    side,
                    px: Scalar::fixed(px, PX_EXP),
                    qty: Scalar::fixed(qty, QTY_EXP),
                    flags: OrderFlags::NONE,
                });
            }
            Row::Execute {
                order_id,
                px,
                qty,
                trade_id,
            } => {
                // The venue keeps an order executed to zero until a cancel
                // removes it, so `full_fill` is never stated here.
                let Some(resting) = self.book.iter_mut().find(|o| o.order_id == order_id) else {
                    // Upstream executed an order this book never held, so the
                    // book has diverged. Nothing is emitted for the row: the
                    // execute names an order no subscriber holds, and the
                    // trade's aggressor is the resting side, which is unknown.
                    out.desynchronised(instrument, Desync::UpstreamGap);
                    return;
                };
                resting.qty -= qty;
                let aggressor = match resting.side {
                    Side::Bid => Aggressor::Sell,
                    Side::Ask => Aggressor::Buy,
                };
                out.event(Event::OrderExecute {
                    instrument,
                    source_ts_ns: ts_ns,
                    order_id,
                    px: Scalar::fixed(px, PX_EXP),
                    qty: Scalar::fixed(qty, QTY_EXP),
                    aggressor,
                    trade_id: Some(trade_id),
                    flags: ExecFlags::NONE,
                });
                // The venue has a trade concept, so the trade goes beside its
                // execution and shares its identifier.
                out.event(Event::Trade {
                    instrument,
                    source_ts_ns: ts_ns,
                    px: Scalar::fixed(px, PX_EXP),
                    qty: Scalar::fixed(qty, QTY_EXP),
                    aggressor,
                    trade_id: Some(trade_id),
                    cumulative_volume: None,
                    flags: TradeFlags::NONE,
                    liquidation: None,
                });
            }
            Row::Cancel { order_id } => {
                let Some(at) = self.book.iter().position(|o| o.order_id == order_id) else {
                    // Diverged, as for an execute. A cancel for an order no
                    // subscriber holds is not emitted: none could match it.
                    out.desynchronised(instrument, Desync::UpstreamGap);
                    return;
                };
                self.book.remove(at);
                out.event(Event::OrderCancel {
                    instrument,
                    source_ts_ns: ts_ns,
                    order_id,
                    reason: CancelReason::UserCancel,
                });
            }
            Row::Reduce {
                order_id,
                new_qty,
                position_lost,
            } => {
                let Some(at) = self.book.iter().position(|o| o.order_id == order_id) else {
                    // Diverged, as for an execute or a cancel.
                    out.desynchronised(instrument, Desync::UpstreamGap);
                    return;
                };
                if new_qty <= 0 || new_qty >= self.book[at].qty {
                    // Not a decrease to more than zero, which is all a
                    // reduction may state; the venue's own book disagrees
                    // with this one.
                    out.desynchronised(instrument, Desync::UpstreamGap);
                    return;
                }
                let mut resting = self.book.remove(at);
                resting.qty = new_qty;
                if position_lost {
                    self.book.push(resting);
                } else {
                    self.book.insert(at, resting);
                }
                out.event(Event::OrderReduce {
                    instrument,
                    source_ts_ns: ts_ns,
                    order_id,
                    new_qty: Scalar::fixed(new_qty, QTY_EXP),
                    flags: ReduceFlags { position_lost },
                });
            }
        }
    }

    /// Read one payload and hold its rows, or hold none of them.
    fn hold(&mut self, payload: &Payload<'_>, out: &mut dyn EventSink) -> Result<(), ParseError> {
        let text =
            std::str::from_utf8(payload.bytes).map_err(|_| ParseError::malformed("utf-8"))?;
        let mut rows = text.split(';');
        let mut header = rows
            .next()
            .ok_or(ParseError::truncated("header"))?
            .split_whitespace();
        if header.next() != Some("block") {
            return Err(ParseError::schema("header"));
        }
        let mut number = || {
            header
                .next()
                .and_then(|field| field.parse::<u64>().ok())
                .ok_or(ParseError::malformed("block"))
        };
        let (block, block_ts_ns) = (number()?, number()?);
        out.upstream_message("block");

        // Held whole or not at all, so a row that does not read cannot leave
        // the rows before it to go out in an atomic batch. Parsed here, and
        // moved to the held block only when every row read.
        self.scratch.clear();
        for row in rows {
            self.scratch.push(Self::parse(row.trim())?);
        }

        // A later block closes the held one, whatever its grace has left. The
        // format writes blocks in order, so any other number is a later block.
        if self.held.block.is_some_and(|(held, _, _)| held != block) {
            self.release(out);
        }
        if self.held.block.is_none() {
            let opened_ns = payload.recv_ts_ns.max(self.last_now_ns);
            self.held.block = Some((block, block_ts_ns, opened_ns.saturating_add(GRACE_NS)));
        }
        // Held, and not applied: the book moves only when an event says so.
        self.held.rows.append(&mut self.scratch);
        Ok(())
    }
}

impl Adapter for OrderBook {
    fn message_types(&self) -> &[&'static str] {
        &["block"]
    }

    fn poll_listings(&mut self, _out: &mut dyn ListingSink) {}

    fn on_payload(
        &mut self,
        payload: &Payload<'_>,
        out: &mut dyn EventSink,
    ) -> Result<(), ParseError> {
        // Close on the stamp first, so a busy market closes blocks the same way
        // live and offline.
        self.release_if_due(payload.recv_ts_ns, out);

        let read = self.hold(payload, out);
        if read.is_err() {
            // Whatever rows the payload carried are dropped, and no later row
            // is sure to show it: a dropped cancel or execute names an order
            // the book still holds. So the gap is said here, where it is known.
            out.desynchronised(self.instrument, Desync::UpstreamGap);
        }
        read
    }

    fn on_tick(&mut self, now_ns: u64, out: &mut dyn EventSink) {
        self.last_now_ns = now_ns;
        self.release_if_due(now_ns, out);
    }

    /// The book as emitted: what the held block will do is not in it yet.
    fn snapshot_orders(
        &self,
        instrument: InstrumentRef,
        out: &mut dyn OrderSnapshotSink,
    ) -> Result<(), AdapterError> {
        if instrument != self.instrument {
            return Err(AdapterError::UnknownInstrument);
        }
        for resting in &self.book {
            out.order(RestingOrder {
                order_id: resting.order_id,
                side: resting.side,
                px: Scalar::fixed(resting.px, PX_EXP),
                qty: Scalar::fixed(resting.qty, QTY_EXP),
                flags: OrderFlags::NONE,
                enter_ts_ns: resting.enter_ts_ns,
            });
        }
        Ok(())
    }
}

/// Every event and boundary, rendered, in the order they arrived.
#[derive(Default)]
struct Emitted(Vec<String>);

impl EventSink for Emitted {
    fn upstream_message(&mut self, _message_type: &'static str) {}

    fn event(&mut self, event: Event<'_>) {
        let rendered = match event {
            Event::OrderAdd { order_id, .. } => format!("add {order_id}"),
            Event::OrderExecute {
                order_id, trade_id, ..
            } => format!("execute {order_id} trade {trade_id:?}"),
            Event::Trade { trade_id, .. } => format!("trade {trade_id:?}"),
            Event::OrderCancel { order_id, .. } => format!("cancel {order_id}"),
            Event::OrderReduce {
                order_id,
                new_qty: Scalar::Fixed { mantissa, .. },
                flags,
                ..
            } => format!(
                "reduce {order_id} to {mantissa} lost {}",
                flags.position_lost
            ),
            other => format!("{other:?}"),
        };
        self.0.push(rendered);
    }

    fn batch_boundary(&mut self, batch_id: Option<u64>, batch_ts_ns: u64) {
        self.0.push(format!("boundary {batch_id:?} {batch_ts_ns}"));
    }

    fn desynchronised(&mut self, _instrument: InstrumentRef, reason: Desync) {
        self.0.push(format!("desynchronised {reason:?}"));
    }
}

/// The order IDs and resting quantities an order snapshot wrote.
#[derive(Default)]
struct Snapshot(Vec<(u64, i64)>);

impl OrderSnapshotSink for Snapshot {
    fn order(&mut self, order: RestingOrder<'_>) {
        let Scalar::Fixed { mantissa, .. } = order.qty else {
            panic!("the adapter writes fixed quantities");
        };
        self.0.push((order.order_id, mantissa));
    }
}

fn payload(bytes: &str, recv_ts_ns: u64) -> Payload<'_> {
    Payload {
        bytes: bytes.as_bytes(),
        recv_ts_ns,
        connection: ConnectionId::new("primary"),
    }
}

fn snapshot(adapter: &OrderBook) -> Vec<(u64, i64)> {
    let mut written = Snapshot::default();
    adapter
        .snapshot_orders(adapter.instrument, &mut written)
        .expect("the adapter holds this instrument's book");
    written.0
}

fn a_block_held_to_its_grace(adapter: &mut OrderBook) {
    const T0: u64 = 1_000_000_000;
    let mut ignored = Emitted::default();

    // Block 1 rests two orders, and is released by its grace.
    adapter
        .on_payload(
            &payload("block 1 900;add 1 bid 100 5;add 2 ask 102 4", T0),
            &mut ignored,
        )
        .expect("block 1 reads");
    adapter.on_tick(T0 + GRACE_NS, &mut ignored);
    assert_eq!(snapshot(adapter), [(1, 5), (2, 4)], "block 1 was emitted");

    // Block 2: a new order, a partial fill of order 1, and order 2 leaves.
    let mut emitted = Emitted::default();
    let opened = T0 + 2 * GRACE_NS;
    adapter
        .on_payload(
            &payload(
                "block 2 1900;add 3 bid 99 7;exec 1 100 2 77;cancel 2",
                opened,
            ),
            &mut emitted,
        )
        .expect("block 2 reads");

    // Before the grace: nothing emitted, and the snapshot is block 1's book.
    adapter.on_tick(opened + GRACE_NS - 1, &mut emitted);
    assert!(emitted.0.is_empty(), "{:?}", emitted.0);
    assert_eq!(
        snapshot(adapter),
        [(1, 5), (2, 4)],
        "the snapshot holds an order no event has stated, or lacks one no event removed"
    );

    // After it: the block's events, the trade beside its execution, then the
    // boundary; and the snapshot is what the block left resting.
    adapter.on_tick(opened + GRACE_NS, &mut emitted);
    assert_eq!(
        emitted.0,
        [
            "add 3",
            "execute 1 trade Some(77)",
            "trade Some(77)",
            "cancel 2",
            "boundary Some(2) 1900",
        ]
    );
    assert_eq!(snapshot(adapter), [(1, 3), (3, 7)]);
}

#[test]
fn a_block_held_to_its_grace_is_emitted_with_its_boundary_and_snapshotted_as_emitted() {
    a_block_held_to_its_grace(&mut OrderBook::new());
}

#[test]
fn a_later_block_closes_the_held_one_before_its_rows_are_held() {
    const T0: u64 = 1_000_000_000;
    let mut adapter = OrderBook::new();
    let mut emitted = Emitted::default();

    adapter
        .on_payload(&payload("block 1 900;add 1 bid 100 5", T0), &mut emitted)
        .expect("block 1 reads");
    // Block 2 arrives well inside block 1's grace, and closes block 1.
    adapter
        .on_payload(
            &payload("block 2 1900;add 2 ask 102 4", T0 + 10),
            &mut emitted,
        )
        .expect("block 2 reads");
    assert_eq!(emitted.0, ["add 1", "boundary Some(1) 900"]);

    // Block 2 has its own grace, from its own first payload.
    adapter.on_tick(T0 + GRACE_NS, &mut emitted);
    assert_eq!(emitted.0, ["add 1", "boundary Some(1) 900"]);
    adapter.on_tick(T0 + 10 + GRACE_NS, &mut emitted);
    assert_eq!(
        emitted.0,
        [
            "add 1",
            "boundary Some(1) 900",
            "add 2",
            "boundary Some(2) 1900",
        ]
    );
}

#[test]
fn a_payload_with_a_row_that_does_not_read_holds_none_of_its_rows() {
    const T0: u64 = 1_000_000_000;
    let mut adapter = OrderBook::new();
    let mut emitted = Emitted::default();

    adapter
        .on_payload(
            &payload("block 1 900;add 1 bid 100 5;garbage", T0),
            &mut emitted,
        )
        .expect_err("a row that does not read is a parse error");
    adapter.on_tick(T0 + GRACE_NS, &mut emitted);
    assert_eq!(emitted.0, ["desynchronised UpstreamGap"]);
    assert_eq!(snapshot(&adapter), []);

    // The next payload holds only its own rows.
    adapter
        .on_payload(
            &payload("block 2 1900;add 2 ask 102 4", T0 + GRACE_NS),
            &mut emitted,
        )
        .expect("block 2 reads");
    adapter.on_tick(T0 + 2 * GRACE_NS, &mut emitted);
    assert_eq!(
        emitted.0,
        [
            "desynchronised UpstreamGap",
            "add 2",
            "boundary Some(2) 1900"
        ]
    );
}

#[test]
fn a_dropped_payload_desynchronises_the_instrument_when_no_later_row_would_show_it() {
    const T0: u64 = 1_000_000_000;
    let mut adapter = OrderBook::new();
    let mut emitted = Emitted::default();

    adapter
        .on_payload(&payload("block 1 900;add 1 bid 100 5", T0), &mut emitted)
        .expect("block 1 reads");
    adapter.on_tick(T0 + GRACE_NS, &mut emitted);
    // Block 2 cancels order 1, but a row after the cancel does not read, so
    // the cancel is dropped with it. No later row names order 1, so only
    // the adapter, at the drop, can say the book has diverged.
    adapter
        .on_payload(
            &payload("block 2 1900;cancel 1;garbage", T0 + GRACE_NS),
            &mut emitted,
        )
        .expect_err("a row that does not read is a parse error");
    adapter
        .on_payload(
            &payload("block 3 2900;add 2 ask 102 4", T0 + 2 * GRACE_NS),
            &mut emitted,
        )
        .expect("block 3 reads");
    adapter.on_tick(T0 + 3 * GRACE_NS, &mut emitted);
    assert_eq!(
        emitted.0,
        [
            "add 1",
            "boundary Some(1) 900",
            "desynchronised UpstreamGap",
            "add 2",
            "boundary Some(3) 2900",
        ]
    );
    // Order 1 still rests: the adapter cannot apply a cancel it never read,
    // so its book stays wrong. The desynchronised call says so; it does not
    // repair the book.
    assert_eq!(snapshot(&adapter), [(1, 5), (2, 4)]);

    // A payload whose header does not read drops its rows too.
    let mut emitted = Emitted::default();
    adapter
        .on_payload(
            &payload("block four;cancel 2", T0 + 3 * GRACE_NS),
            &mut emitted,
        )
        .expect_err("a header that does not read is a parse error");
    assert_eq!(emitted.0, ["desynchronised UpstreamGap"]);
}

#[test]
fn an_execute_or_a_cancel_for_an_order_the_book_does_not_hold_desynchronises_the_instrument() {
    const T0: u64 = 1_000_000_000;
    let mut adapter = OrderBook::new();
    let mut emitted = Emitted::default();

    adapter
        .on_payload(
            &payload("block 1 900;add 1 bid 100 5;exec 9 100 2 77;cancel 8", T0),
            &mut emitted,
        )
        .expect("block 1 reads");
    adapter.on_tick(T0 + GRACE_NS, &mut emitted);
    // Neither unknown order is emitted, and each says the book diverged.
    assert_eq!(
        emitted.0,
        [
            "add 1",
            "desynchronised UpstreamGap",
            "desynchronised UpstreamGap",
            "boundary Some(1) 900",
        ]
    );
    assert_eq!(snapshot(&adapter), [(1, 5)]);
}

#[test]
fn a_reduction_sets_the_new_quantity_and_moves_the_order_back_only_when_it_lost_its_place() {
    const T0: u64 = 1_000_000_000;
    let mut adapter = OrderBook::new();
    let mut emitted = Emitted::default();

    adapter
        .on_payload(
            &payload(
                "block 1 900;add 1 bid 100 5;add 2 bid 100 6;add 3 bid 100 7",
                T0,
            ),
            &mut emitted,
        )
        .expect("block 1 reads");
    adapter.on_tick(T0 + GRACE_NS, &mut emitted);

    // Order 1 keeps its place at the front; order 2 goes to the back.
    let mut emitted = Emitted::default();
    adapter
        .on_payload(
            &payload(
                "block 2 1900;reduce 1 4 keep;reduce 2 1 lost",
                T0 + GRACE_NS,
            ),
            &mut emitted,
        )
        .expect("block 2 reads");
    adapter.on_tick(T0 + 2 * GRACE_NS, &mut emitted);
    assert_eq!(
        emitted.0,
        [
            "reduce 1 to 4 lost false",
            "reduce 2 to 1 lost true",
            "boundary Some(2) 1900",
        ]
    );
    assert_eq!(snapshot(&adapter), [(1, 4), (3, 7), (2, 1)]);

    // Not a decrease, to zero, and an order the book does not hold: none is
    // emitted, and each says the book diverged.
    let mut emitted = Emitted::default();
    adapter
        .on_payload(
            &payload(
                "block 3 2900;reduce 1 4 keep;reduce 3 0 keep;reduce 9 1 lost",
                T0 + 2 * GRACE_NS,
            ),
            &mut emitted,
        )
        .expect("block 3 reads");
    adapter.on_tick(T0 + 3 * GRACE_NS, &mut emitted);
    assert_eq!(
        emitted.0,
        [
            "desynchronised UpstreamGap",
            "desynchronised UpstreamGap",
            "desynchronised UpstreamGap",
            "boundary Some(3) 2900",
        ]
    );
    assert_eq!(snapshot(&adapter), [(1, 4), (3, 7), (2, 1)]);
}
