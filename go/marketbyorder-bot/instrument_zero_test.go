package main

import (
	"encoding/json"
	"testing"
	"time"
)

// A publisher keeping its venue's own Instrument IDs may publish instrument
// 0. It is an instrument: an applied delta for it marks it dirty, its book
// snapshot is written, and its events rows say so in `scope`, where a batch
// boundary's say `channel`. The instrument_id column alone cannot tell the
// two apart, since both hold 0.
func TestInstrumentZeroIsAnInstrument(t *testing.T) {
	events := newTableStub()
	snapshots := &captureWriter{}
	metrics := stubMetrics()
	s := NewShard(0, 1, NewEventsWriter(events), nil, metrics)
	s.sw = NewSnapshotWriter(nil, 5, 0, metrics, 0, func(id uint32, fn func(*Instrument)) {
		s.mu.Lock()
		defer s.mu.Unlock()
		fn(s.instruments[instKey{0, id}])
	})
	s.sw.ch = snapshots

	s.handle(sr("instrument_definition", "refdata", 1, 0, map[string]any{
		"symbol": "FIRST", "price_exponent": float64(-2), "qty_exponent": float64(-8),
	}))
	s.handle(sr("snapshot_begin", "snapshot", 1, 0, map[string]any{
		"anchor_seq": float64(0), "total_orders": float64(0),
		"snapshot_id": float64(1), "last_instrument_seq": float64(0),
	}))
	s.handle(sr("snapshot_end", "snapshot", 2, 0, map[string]any{
		"anchor_seq": float64(0), "snapshot_id": float64(1),
	}))
	// The snapshot dirtied it; start the delta from a clean slate so the
	// assertion below is about the delta alone.
	s.sw.mu.Lock()
	delete(s.sw.dirty, 0)
	s.sw.mu.Unlock()

	s.handle(sr("order_add", "mktdata", 100, 0, map[string]any{
		"side": "bid", "order_flags": float64(0), "per_instrument_seq": float64(1),
		"order_id": float64(1), "enter_ts": time.Unix(1700000000, 0).Format(time.RFC3339Nano),
		"price_raw": float64(82446), "qty_raw": float64(3000),
	}))

	s.sw.mu.Lock()
	_, dirty := s.sw.dirty[0]
	s.sw.mu.Unlock()
	if !dirty {
		t.Fatal("an applied delta for instrument 0 must mark it dirty")
	}
	s.sw.flushDue()
	rows := snapshots.captured()
	if len(rows) == 0 {
		t.Fatal("instrument 0's book snapshot was never written")
	}
	for _, row := range rows {
		if row["instrument_id"] != uint32(0) || row["symbol"] != "FIRST" {
			t.Errorf("snapshot row: instrument_id %#v symbol %#v", row["instrument_id"], row["symbol"])
		}
	}

	var add map[string]any
	for _, row := range events.rows["events"] {
		if row["kind"] == "order_add" {
			add = row
		}
	}
	if add == nil {
		t.Fatal("no events row for instrument 0's order_add")
	}
	if add["scope"] != "instrument" || add["instrument_id"] != uint32(0) {
		t.Errorf("order_add row: scope %#v instrument_id %#v", add["scope"], add["instrument_id"])
	}

	boundary := newTableStub()
	NewEventsWriter(boundary).Write(ChannelEvent{
		Kind:   "applied_delta",
		Record: Record{Type: "batch_boundary", Port: "mktdata", Fields: map[string]any{}},
	}, 0, "", 0, 0)
	if got := boundary.only(t, "events")["scope"]; got != "channel" {
		t.Errorf("batch_boundary row: scope %#v, want channel", got)
	}
}

// A trade resolves its own instrument's symbol and exponents, not instrument
// 0's, and still marks no book dirty: it has no book effect.
func TestATradeResolvesItsOwnInstrumentBesideInstrumentZero(t *testing.T) {
	events := newTableStub()
	metrics := stubMetrics()
	s := NewShard(0, 1, NewEventsWriter(events), nil, metrics)
	s.sw = NewSnapshotWriter(nil, 5, 0, metrics, 0, func(id uint32, fn func(*Instrument)) {
		s.mu.Lock()
		defer s.mu.Unlock()
		fn(s.instruments[instKey{0, id}])
	})
	s.sw.ch = &captureWriter{}

	s.handle(sr("instrument_definition", "refdata", 1, 0, map[string]any{
		"symbol": "FIRST", "price_exponent": float64(-2), "qty_exponent": float64(-8),
	}))
	s.handle(sr("instrument_definition", "refdata", 2, 5, map[string]any{
		"symbol": "FIFTH", "price_exponent": float64(-4), "qty_exponent": float64(-1),
	}))
	s.sw.mu.Lock()
	clear(s.sw.dirty)
	s.sw.mu.Unlock()

	s.handle(sr("trade", "mktdata", 100, 5, map[string]any{
		"source_id": float64(1), "aggressor_side": "buy", "trade_id": float64(7),
		"trade_price_raw": float64(123456), "trade_qty_raw": float64(30),
		"cumulative_volume_raw": float64(90),
	}))

	var trade map[string]any
	for _, row := range events.rows["events"] {
		if row["kind"] == "trade" {
			trade = row
		}
	}
	if trade == nil {
		t.Fatal("no events row for the trade")
	}
	if trade["instrument_id"] != uint32(5) || trade["symbol"] != "FIFTH" {
		t.Errorf("trade row: instrument_id %#v symbol %#v, want 5 FIFTH", trade["instrument_id"], trade["symbol"])
	}
	if trade["price"] != scalePrice(123456, -4) || trade["qty"] != scaleQty(30, -1) {
		t.Errorf("trade row: price %#v qty %#v, want instrument 5's exponents", trade["price"], trade["qty"])
	}
	s.sw.mu.Lock()
	n := len(s.sw.dirty)
	s.sw.mu.Unlock()
	if n != 0 {
		t.Errorf("a trade marked %d books dirty, want none", n)
	}
}

// A parser writes instrument_id only for a message that carries an
// Instrument ID. A line without the key names no instrument and decodes to
// a nil field, which instrument() reads as 0; a line with
// "instrument_id":0 names instrument 0.
func TestARecordNamesAnInstrumentOnlyWhenItsLineHasTheKey(t *testing.T) {
	for _, tc := range []struct {
		line  string
		named bool
		want  uint32
	}{
		{`{"type":"heartbeat"}`, false, 0},
		{`{"type":"trade","instrument_id":0}`, true, 0},
		{`{"type":"trade","instrument_id":4242}`, true, 4242},
	} {
		var rec Record
		if err := json.Unmarshal([]byte(tc.line), &rec); err != nil {
			t.Fatal(err)
		}
		if named := rec.InstrumentID != nil; named != tc.named {
			t.Errorf("%s: names an instrument %v, want %v", tc.line, named, tc.named)
		}
		if got := rec.instrument(); got != tc.want {
			t.Errorf("%s: instrument() = %d, want %d", tc.line, got, tc.want)
		}
	}
}
