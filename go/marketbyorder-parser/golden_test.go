package main

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/malbeclabs/edge-multicast-ref/go/internal/golden"
)

// The golden vectors are the cross-language contract. This parser reads thirteen
// of them. Four of the five shared ones were transcribed by hand from the field
// tables in edge-feed-spec rather than captured from an encoder, and the fifth,
// snapshot-end-v3.bin, is written by the Rust market-by-price codec. The eight
// market-by-order vectors were written field by field from this feed's tables
// by dz-edge-mbo's generator, which never calls an encoder. The Rust crates
// assert the same field values against all of them, and this side reads them
// with this parser's own decoder.
//
// That is what makes them worth having. Two implementations tested only against
// themselves agree with themselves — including when both are wrong in the same
// way. A layout change made on one side alone fails here.
//
// One limit, because a test that overstates its reach is worse than a smaller
// one: two fields a vector gives the same value cannot be told apart by any
// assertion over decoded values. The InstrumentDefinition vectors carry
// asset_class and market_model both as 1, and contract_value, expiry_ns,
// settle_type and price_bound all as 0, so a decoder exchanging either pair
// passes. Separating them means changing a vector, which is a wire change. The
// eight market-by-order vectors give every field within a message a distinct
// value, so none of them has this limit.
//
// Trade, InstrumentDefinition and ManifestSummary are byte-identical across the
// family, so this decoder has to read the same bytes the top-of-book one does.
// SnapshotEnd, BatchBoundary and InstrumentReset are byte-identical between this
// feed and market-by-price, so go/marketbyprice-parser reads those three files
// too. The manifest tags snapshot-end-v3.bin `"feed": "market-by-price"`
// because that is the feed whose encoder wrote the bytes, not because this
// parser may read them differently.
//
// The remaining eleven are outside that set, each for its own reason.
// snapshot-begin-v3.bin carries Total Levels and Depth Bound in a 36-byte body
// against this feed's Total Orders and 32; this feed's own layout is
// snapshot-begin-market-by-order-v3.bin. SnapshotLevel is 0x42, where this feed
// sends SnapshotOrder at 0x21. LevelUpdate, BookClear and the five lowered
// vectors have no market-by-order message at all, Quote is top-of-book's, and
// this feed reserves StrikeInterval's 0x09.
//
// The expected values are the `fields` block of testdata/golden/manifest.json,
// which is where an implementation in any language reads them from, and the
// names below are the manifest's names so a failure points straight at the row
// that disagrees. That is a binding and not a claim:
// TestGoldenManifestStatesWhatTheseCasesAssert compares every row below with
// the manifest's own, in both directions. Where the manifest's name and this
// parser's field spelling differ, the difference is the `Raw` suffix this parser
// puts on a value still in wire units, or the `_ns` the wire structs drop
// because they hold a time.Time:
//
//	trade_price         -> TradePriceRaw        tick_size          -> TickSizeRaw
//	trade_qty           -> TradeQtyRaw          lot_size           -> LotSizeRaw
//	cumulative_volume   -> CumulativeVolumeRaw  price_raw          -> PriceRaw
//	source_timestamp_ns -> SourceTimestamp      qty_raw            -> QtyRaw
//	timestamp_ns        -> Timestamp            exec_price_raw     -> ExecPriceRaw
//	expiry_ns           -> Expiry               exec_qty_raw       -> ExecQtyRaw
//	batch_time_ns       -> BatchTime            enter_timestamp_ns -> EnterTimestamp
//	aggressor           -> AggressorSide
//
// aggressor is the one row that is not a spelling difference: the Rust codec
// names the field for its type, Aggressor, and this decoder for the wire's
// "Aggressor Side".
//
// Every other field is the manifest's name in Go's capitalisation, and every
// time.Time is compared as the nanoseconds the manifest states.
//
// The files carry the application message including its 4-byte header; the
// Parse* functions take the body, so each case slices past it.
const goldenDir = "../../testdata/golden"

func goldenBytes(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(goldenDir, name))
	if err != nil {
		// A missing vector fails the test rather than skipping it. A suite that
		// asserts nothing because it found nothing reports the same "ok" as one
		// that checked every byte, which is the one outcome worse than no suite.
		t.Fatalf("read %s: %v", name, err)
	}
	return b
}

// header asserts the 4-byte application message header and returns the body.
//
// wantFlags is the on-wire Flags field, recorded as flags_on_wire in the
// manifest. Bit 0 marks a message travelling the `snapshot` port, so it is 0 on
// the Trade, the three order deltas, the BatchBoundary and the InstrumentReset,
// which arrive on `mktdata`, and on the InstrumentDefinition and
// ManifestSummary, which arrive on `refdata`, and set on the SnapshotBegin,
// SnapshotOrder and SnapshotEnd. The
// value is asserted rather than assumed because it is the one part of these
// bytes the encoder does not decide — the builder stamps it at push, from the
// port.
func header(t *testing.T, buf []byte, wantType uint8, wantSize int, wantFlags uint16) []byte {
	t.Helper()
	if len(buf) != wantSize {
		t.Fatalf("golden is %d bytes, want %d", len(buf), wantSize)
	}
	if buf[0] != wantType {
		t.Fatalf("type id 0x%02x, want 0x%02x", buf[0], wantType)
	}
	if int(buf[1]) != wantSize {
		t.Fatalf("declared length %d, want %d", buf[1], wantSize)
	}
	if got := binary.LittleEndian.Uint16(buf[2:4]); got != wantFlags {
		t.Fatalf("flags 0x%04x, want 0x%04x", got, wantFlags)
	}
	return buf[messageHeaderSize:]
}

// goldenField is one row of a vector's `fields` block: the manifest's name for
// it, the value this parser decoded, and the value the manifest states.
type goldenField = golden.Field

func checkFields(t *testing.T, fields []goldenField) {
	t.Helper()
	for _, f := range fields {
		if f.Got != f.Want {
			t.Errorf("%s = %d, want %d", f.Name, f.Got, f.Want)
		}
	}
}

// goldenText is a goldenField for the fixed-width ASCII fields, which
// fixedString has already trimmed of their null padding by the time they get
// here.
type goldenText = golden.Text

func checkText(t *testing.T, fields []goldenText) {
	t.Helper()
	for _, f := range fields {
		if f.Got != f.Want {
			t.Errorf("%s = %q, want %q", f.Name, f.Got, f.Want)
		}
	}
}

// goldenVector is one vector's whole expectation: the header values the
// manifest records as `type_id`, `size`, `flags_on_wire` and `schema_version`,
// and a decode of the body that yields the `fields` rows.
//
// The expectation is a table rather than a statement inside a test body because
// two tests need it. The case below asserts the rows against the bytes; the
// manifest test asserts the same rows against manifest.json. Stated once, they
// cannot disagree with each other, which is the only way a comment naming the
// manifest as the authority for these values can be true of the code.
type goldenVector struct {
	file   string
	typeID uint8
	size   int
	flags  uint16
	schema uint8
	rows   func(t *testing.T, body []byte) ([]goldenField, []goldenText)
}

// goldenVectors is every vector this parser reads: the four the family shares,
// snapshot-end-v3.bin, whose bytes this feed and market-by-price both send, and
// the eight market-by-order vectors. The eleven it does not are read by
// go/marketbyprice-parser or go/topofbook-parser, and the market-by-price
// parser's manifest test is what holds the corpus to having no vector nobody
// reads.
func goldenVectors() []goldenVector {
	return []goldenVector{
		{
			file: "trade-v3.bin", typeID: msgTypeTrade, size: 52, flags: 0, schema: mboSchemaVersionV3,
			rows: func(t *testing.T, body []byte) ([]goldenField, []goldenText) {
				tr, err := ParseTrade(body)
				if err != nil {
					t.Fatalf("ParseTrade: %v", err)
				}
				return []goldenField{
					{Name: "instrument_id", Got: int64(tr.InstrumentID), Want: 1},
					{Name: "source_id", Got: int64(tr.SourceID), Want: 2},
					{Name: "aggressor_side", Got: int64(tr.AggressorSide), Want: 1},
					{Name: "trade_flags", Got: int64(tr.TradeFlags), Want: 2},
					{Name: "source_timestamp_ns", Got: tr.SourceTimestamp.UnixNano(), Want: 1700000000000000001},
					{Name: "trade_price", Got: tr.TradePriceRaw, Want: 10000000},
					{Name: "trade_qty", Got: int64(tr.TradeQtyRaw), Want: 500},
					{Name: "trade_id", Got: int64(tr.TradeID), Want: 987654321},
					{Name: "cumulative_volume", Got: int64(tr.CumulativeVolumeRaw), Want: 1000000},
				}, nil
			},
		},
		{
			file: "instrument-definition-v3.bin", typeID: msgTypeInstrumentDefinition, size: 130, flags: 0, schema: mboSchemaVersionV3,
			rows: func(t *testing.T, body []byte) ([]goldenField, []goldenText) {
				d, err := ParseInstrumentDefinition(body, mboSchemaVersionV3)
				if err != nil {
					t.Fatalf("ParseInstrumentDefinition: %v", err)
				}
				return instDefFields(d, 2), instDefText(d)
			},
		},
		{
			// The schema 1 vector is decode-only: nothing here emits that
			// layout, and InstrumentDefinition is the one message in this
			// family whose layout changed between schema generations, so it is
			// the one most likely to drift.
			file: "instrument-definition-v1.bin", typeID: msgTypeInstrumentDefinition, size: 80, flags: 0, schema: mboSchemaVersionV1,
			rows: func(t *testing.T, body []byte) ([]goldenField, []goldenText) {
				d, err := ParseInstrumentDefinition(body, mboSchemaVersionV1)
				if err != nil {
					t.Fatalf("ParseInstrumentDefinition: %v", err)
				}
				return instDefFields(d, 0), instDefText(d)
			},
		},
		{
			file: "manifest-summary-v3.bin", typeID: msgTypeManifestSummary, size: 24, flags: 0, schema: mboSchemaVersionV3,
			rows: func(t *testing.T, body []byte) ([]goldenField, []goldenText) {
				m, err := ParseManifestSummary(body)
				if err != nil {
					t.Fatalf("ParseManifestSummary: %v", err)
				}
				return []goldenField{
					{Name: "channel_id", Got: int64(m.ChannelID), Want: 7},
					{Name: "valid", Got: int64(m.Valid), Want: 1},
					{Name: "manifest_seq", Got: int64(m.ManifestSeq), Want: 9},
					{Name: "instrument_count", Got: int64(m.InstrumentCount), Want: 1234},
					{Name: "timestamp_ns", Got: m.Timestamp.UnixNano(), Want: 1700000000000000002},
				}, nil
			},
		},
		{
			// SnapshotEnd is the one depth message whose bytes this feed and
			// market-by-price share: the same three fields in the same 16-byte
			// body under type id 0x22. The vector was captured from the
			// market-by-price encoder, so binding it here is what keeps the two
			// decoders from drifting apart over a message neither owns alone.
			file: "snapshot-end-v3.bin", typeID: msgTypeSnapshotEnd, size: 20, flags: flagSnapshot, schema: mboSchemaVersionV3,
			rows: func(t *testing.T, body []byte) ([]goldenField, []goldenText) {
				e, err := ParseSnapshotEnd(body)
				if err != nil {
					t.Fatalf("ParseSnapshotEnd: %v", err)
				}
				return []goldenField{
					{Name: "instrument_id", Got: int64(e.InstrumentID), Want: 1},
					{Name: "anchor_seq", Got: int64(e.AnchorSeq), Want: 918273645},
					{Name: "snapshot_id", Got: int64(e.SnapshotID), Want: 77},
				}, nil
			},
		},
		{
			file: "order-add-v3.bin", typeID: msgTypeOrderAdd, size: 52, flags: 0, schema: mboSchemaVersionV3,
			rows: func(t *testing.T, body []byte) ([]goldenField, []goldenText) {
				a, err := ParseOrderAdd(body)
				if err != nil {
					t.Fatalf("ParseOrderAdd: %v", err)
				}
				return []goldenField{
					{Name: "instrument_id", Got: int64(a.InstrumentID), Want: 1},
					{Name: "source_id", Got: int64(a.SourceID), Want: 2},
					{Name: "side", Got: int64(a.Side), Want: 1},
					{Name: "order_flags", Got: int64(a.OrderFlags), Want: 9},
					{Name: "per_instrument_seq", Got: int64(a.PerInstrumentSeq), Want: 4244},
					{Name: "order_id", Got: int64(a.OrderID), Want: 5000000001},
					{Name: "enter_timestamp_ns", Got: a.EnterTimestamp.UnixNano(), Want: 1700000000000000006},
					// trade-v3.bin's price and quantity: order-execute-v3.bin fills all of it.
					{Name: "price_raw", Got: a.PriceRaw, Want: 10000000},
					{Name: "qty_raw", Got: int64(a.QtyRaw), Want: 500},
				}, nil
			},
		},
		{
			file: "order-cancel-v3.bin", typeID: msgTypeOrderCancel, size: 32, flags: 0, schema: mboSchemaVersionV3,
			rows: func(t *testing.T, body []byte) ([]goldenField, []goldenText) {
				c, err := ParseOrderCancel(body)
				if err != nil {
					t.Fatalf("ParseOrderCancel: %v", err)
				}
				return []goldenField{
					{Name: "instrument_id", Got: int64(c.InstrumentID), Want: 1},
					{Name: "source_id", Got: int64(c.SourceID), Want: 2},
					{Name: "reason", Got: int64(c.Reason), Want: 3},
					{Name: "per_instrument_seq", Got: int64(c.PerInstrumentSeq), Want: 4245},
					{Name: "order_id", Got: int64(c.OrderID), Want: 5000000002},
					{Name: "timestamp_ns", Got: c.Timestamp.UnixNano(), Want: 1700000000000000007},
				}, nil
			},
		},
		{
			file: "order-execute-v3.bin", typeID: msgTypeOrderExecute, size: 56, flags: 0, schema: mboSchemaVersionV3,
			rows: func(t *testing.T, body []byte) ([]goldenField, []goldenText) {
				x, err := ParseOrderExecute(body)
				if err != nil {
					t.Fatalf("ParseOrderExecute: %v", err)
				}
				return []goldenField{
					{Name: "instrument_id", Got: int64(x.InstrumentID), Want: 1},
					{Name: "source_id", Got: int64(x.SourceID), Want: 2},
					// Buy, as trade-v3.bin states it: the buyer hits the ask order-add-v3.bin adds.
					{Name: "aggressor", Got: int64(x.AggressorSide), Want: 1},
					{Name: "exec_flags", Got: int64(x.ExecFlags), Want: 3},
					{Name: "per_instrument_seq", Got: int64(x.PerInstrumentSeq), Want: 4246},
					{Name: "order_id", Got: int64(x.OrderID), Want: 5000000001},
					// trade-v3.bin's Trade ID: this is one fill of that trade.
					{Name: "trade_id", Got: int64(x.TradeID), Want: 987654321},
					{Name: "timestamp_ns", Got: x.Timestamp.UnixNano(), Want: 1700000000000000008},
					{Name: "exec_price_raw", Got: x.ExecPriceRaw, Want: 10000000},
					{Name: "exec_qty_raw", Got: int64(x.ExecQtyRaw), Want: 500},
				}, nil
			},
		},
		{
			file: "order-reduce-v3.bin", typeID: msgTypeOrderReduce, size: 40, flags: 0, schema: mboSchemaVersionV3,
			rows: func(t *testing.T, body []byte) ([]goldenField, []goldenText) {
				r, err := ParseOrderReduce(body)
				if err != nil {
					t.Fatalf("ParseOrderReduce: %v", err)
				}
				return []goldenField{
					{Name: "instrument_id", Got: int64(r.InstrumentID), Want: 1},
					{Name: "source_id", Got: int64(r.SourceID), Want: 2},
					// Position-lost: the order goes to the back of its queue.
					{Name: "reduce_flags", Got: int64(r.ReduceFlags), Want: 1},
					{Name: "per_instrument_seq", Got: int64(r.PerInstrumentSeq), Want: 4247},
					// The bid snapshot-order-v3.bin rests, decreased from 12500.
					{Name: "order_id", Got: int64(r.OrderID), Want: 5000000003},
					{Name: "timestamp_ns", Got: r.Timestamp.UnixNano(), Want: 1700000000000000013},
					{Name: "new_qty_raw", Got: int64(r.NewQtyRaw), Want: 4000},
				}, nil
			},
		},
		{
			file: "batch-boundary-v3.bin", typeID: msgTypeBatchBoundary, size: 16, flags: 0, schema: mboSchemaVersionV3,
			rows: func(t *testing.T, body []byte) ([]goldenField, []goldenText) {
				b, err := ParseBatchBoundary(body)
				if err != nil {
					t.Fatalf("ParseBatchBoundary: %v", err)
				}
				return []goldenField{
					{Name: "batch_id", Got: int64(b.BatchID), Want: 123456},
					{Name: "batch_time_ns", Got: b.BatchTime.UnixNano(), Want: 1700000000000000009},
				}, nil
			},
		},
		{
			file: "instrument-reset-v3.bin", typeID: msgTypeInstrumentReset, size: 28, flags: 0, schema: mboSchemaVersionV3,
			rows: func(t *testing.T, body []byte) ([]goldenField, []goldenText) {
				r, err := ParseInstrumentReset(body)
				if err != nil {
					t.Fatalf("ParseInstrumentReset: %v", err)
				}
				return []goldenField{
					{Name: "instrument_id", Got: int64(r.InstrumentID), Want: 1},
					{Name: "reason", Got: int64(r.Reason), Want: 3},
					{Name: "new_anchor_seq", Got: int64(r.NewAnchorSeq), Want: 918273700},
					{Name: "timestamp_ns", Got: r.Timestamp.UnixNano(), Want: 1700000000000000010},
				}, nil
			},
		},
		{
			file: "snapshot-begin-market-by-order-v3.bin", typeID: msgTypeSnapshotBegin, size: 36, flags: flagSnapshot, schema: mboSchemaVersionV3,
			rows: func(t *testing.T, body []byte) ([]goldenField, []goldenText) {
				b, err := ParseSnapshotBegin(body)
				if err != nil {
					t.Fatalf("ParseSnapshotBegin: %v", err)
				}
				return []goldenField{
					{Name: "instrument_id", Got: int64(b.InstrumentID), Want: 1},
					{Name: "anchor_seq", Got: int64(b.AnchorSeq), Want: 918273645},
					{Name: "total_orders", Got: int64(b.TotalOrders), Want: 2},
					{Name: "snapshot_id", Got: int64(b.SnapshotID), Want: 78},
					{Name: "last_instrument_seq", Got: int64(b.LastInstrumentSeq), Want: 4243},
					{Name: "timestamp_ns", Got: b.Timestamp.UnixNano(), Want: 1700000000000000011},
				}, nil
			},
		},
		{
			file: "snapshot-order-v3.bin", typeID: msgTypeSnapshotOrder, size: 44, flags: flagSnapshot, schema: mboSchemaVersionV3,
			rows: func(t *testing.T, body []byte) ([]goldenField, []goldenText) {
				o, err := ParseSnapshotOrder(body)
				if err != nil {
					t.Fatalf("ParseSnapshotOrder: %v", err)
				}
				return []goldenField{
					{Name: "snapshot_id", Got: int64(o.SnapshotID), Want: 78},
					{Name: "order_id", Got: int64(o.OrderID), Want: 5000000003},
					{Name: "side", Got: int64(o.Side), Want: 0},
					{Name: "order_flags", Got: int64(o.OrderFlags), Want: 20},
					{Name: "enter_timestamp_ns", Got: o.EnterTimestamp.UnixNano(), Want: 1700000000000000012},
					{Name: "price_raw", Got: o.PriceRaw, Want: 9999500},
					{Name: "qty_raw", Got: int64(o.QtyRaw), Want: 12500},
				}, nil
			},
		},
	}
}

// instDefFields is the InstrumentDefinition expectation both schema generations
// share. Only source_id differs: schema 1 has no field for it and the manifest
// states it decodes as 0, which is the Source ID Registry's Unknown value.
func instDefFields(d InstrumentDefinitionBody, wantSourceID int64) []goldenField {
	return []goldenField{
		{Name: "instrument_id", Got: int64(d.InstrumentID), Want: 1},
		{Name: "source_id", Got: int64(d.SourceID), Want: wantSourceID},
		{Name: "asset_class", Got: int64(d.AssetClass), Want: 1},
		{Name: "price_exponent", Got: int64(d.PriceExponent), Want: -2},
		{Name: "qty_exponent", Got: int64(d.QtyExponent), Want: -8},
		{Name: "market_model", Got: int64(d.MarketModel), Want: 1},
		{Name: "tick_size", Got: d.TickSizeRaw, Want: 1},
		{Name: "lot_size", Got: int64(d.LotSizeRaw), Want: 1000},
		{Name: "contract_value", Got: int64(d.ContractValue), Want: 0},
		{Name: "expiry_ns", Got: d.Expiry.UnixNano(), Want: 0},
		{Name: "settle_type", Got: int64(d.SettleType), Want: 0},
		{Name: "price_bound", Got: int64(d.PriceBound), Want: 0},
		{Name: "manifest_seq", Got: int64(d.ManifestSeq), Want: 9},
	}
}

func instDefText(d InstrumentDefinitionBody) []goldenText {
	return []goldenText{
		{Name: "symbol", Got: d.Symbol, Want: "BTC-USDT"},
		{Name: "leg1", Got: d.Leg1, Want: "BTC"},
		{Name: "leg2", Got: d.Leg2, Want: "USDT"},
	}
}

// goldenVectorNamed returns the one table entry for a file, so each case below
// keeps its own name in the test output instead of becoming a subtest.
func goldenVectorNamed(t *testing.T, file string) goldenVector {
	t.Helper()
	for _, v := range goldenVectors() {
		if v.file == file {
			return v
		}
	}
	t.Fatalf("no golden vector named %s in this suite's table", file)
	return goldenVector{}
}

// decodeRows asserts the vector's header and returns the rows its body decodes
// to, paired with the values the case expects.
func (v goldenVector) decodeRows(t *testing.T) ([]goldenField, []goldenText) {
	t.Helper()
	return v.rows(t, header(t, goldenBytes(t, v.file), v.typeID, v.size, v.flags))
}

// runGoldenVector is one case: decode the vector and compare every row.
func runGoldenVector(t *testing.T, file string) {
	t.Helper()
	v := goldenVectorNamed(t, file)
	fields, text := v.decodeRows(t)
	checkFields(t, fields)
	checkText(t, text)
}

func TestGoldenTrade(t *testing.T) { runGoldenVector(t, "trade-v3.bin") }

func TestGoldenInstrumentDefinitionV3(t *testing.T) {
	runGoldenVector(t, "instrument-definition-v3.bin")
}

func TestGoldenInstrumentDefinitionV1(t *testing.T) {
	runGoldenVector(t, "instrument-definition-v1.bin")
}

func TestGoldenManifestSummary(t *testing.T) { runGoldenVector(t, "manifest-summary-v3.bin") }

func TestGoldenSnapshotEnd(t *testing.T) { runGoldenVector(t, "snapshot-end-v3.bin") }

func TestGoldenOrderAdd(t *testing.T) { runGoldenVector(t, "order-add-v3.bin") }

func TestGoldenOrderCancel(t *testing.T) { runGoldenVector(t, "order-cancel-v3.bin") }

func TestGoldenOrderExecute(t *testing.T) { runGoldenVector(t, "order-execute-v3.bin") }

func TestGoldenOrderReduce(t *testing.T) { runGoldenVector(t, "order-reduce-v3.bin") }

func TestGoldenBatchBoundary(t *testing.T) { runGoldenVector(t, "batch-boundary-v3.bin") }

func TestGoldenInstrumentReset(t *testing.T) { runGoldenVector(t, "instrument-reset-v3.bin") }

func TestGoldenSnapshotBeginMarketByOrder(t *testing.T) {
	runGoldenVector(t, "snapshot-begin-market-by-order-v3.bin")
}

func TestGoldenSnapshotOrder(t *testing.T) { runGoldenVector(t, "snapshot-order-v3.bin") }

// ---------------------------------------------------------------------------
// The manifest, made load-bearing
// ---------------------------------------------------------------------------

// TestGoldenManifestStatesWhatTheseCasesAssert is what makes the manifest the
// source of truth this file's header calls it.
//
// Every case above states its expectation as a literal. Without this test, the
// sentence "the expected values are the `fields` block of manifest.json" is a
// claim the code does not hold: the manifest could drift from the bytes and
// from these literals in either direction with every suite still green.
//
// So each row is compared with the manifest's own, by the manifest's name for
// it, in both directions — a value the manifest states differently fails, and
// so does a field named on one side and not the other. The reverse drift is
// already covered: a literal edited here disagrees with the decoded vector and
// fails its own case. Between the two, the only arrangement that passes is one
// where the manifest, the bytes and these assertions all say the same thing.
func TestGoldenManifestStatesWhatTheseCasesAssert(t *testing.T) {
	stated := golden.Read(t, goldenDir)
	for _, v := range goldenVectors() {
		t.Run(v.file, func(t *testing.T) {
			m, ok := stated[v.file]
			if !ok {
				t.Fatalf("manifest.json carries no entry for %s", v.file)
			}
			if m.Size != v.size {
				t.Errorf("size = %d, want %d", m.Size, v.size)
			}
			if want := fmt.Sprintf("0x%02x", v.typeID); m.TypeID != want {
				t.Errorf("type_id = %q, want %q", m.TypeID, want)
			}
			if m.FlagsOnWire != v.flags {
				t.Errorf("flags_on_wire = %d, want %d", m.FlagsOnWire, v.flags)
			}
			if m.SchemaVersion != v.schema {
				t.Errorf("schema_version = %d, want %d", m.SchemaVersion, v.schema)
			}
			fields, text := v.decodeRows(t)
			golden.CheckFields(t, m, fields, text)
		})
	}
}
