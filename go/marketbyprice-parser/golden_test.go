package main

import (
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/malbeclabs/edge-multicast-ref/go/internal/golden"
)

// The golden vectors are the cross-language contract. The Rust codec crate
// writes the five depth files and asserts the same field values against them;
// the five below them — Trade, both InstrumentDefinition generations,
// ManifestSummary and StrikeInterval — were transcribed by hand from the field
// tables in edge-feed-spec. Liquidation was transcribed from the top-of-book
// table by a Rust generator that writes each field at its offset and never
// calls the encoder, and this parser is its one Go reader: neither the
// top-of-book nor the market-by-order parser decodes 0x08. The five
// `-from-event-` files are the shared lowering's output for a normalized
// event, written by dz-publisher-lowering. BatchBoundary and InstrumentReset
// were written field by field from the market-by-order tables by dz-edge-mbo's
// generator, which never calls an encoder; this feed carries both byte for
// byte. This side reads all eighteen with this parser's own decoder.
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
// passes. Separating them means changing a vector, which is a wire change.
//
// Trade, InstrumentDefinition and ManifestSummary are byte-identical across the
// family and this parser decodes its own copy of each, so the vectors bind them
// here as well as in the top-of-book and market-by-order parsers. Liquidation
// is byte-identical across the family too, and is bound here only.
// StrikeInterval is byte-identical in the two feeds that carry it, this one and
// top-of-book, and is bound in both; market-by-order reserves 0x09. The depth
// vectors are this feed's, and three are market-by-order's as much as this
// feed's: SnapshotEnd, BatchBoundary and InstrumentReset are the same bodies
// under the same type ids there, and that parser binds snapshot-end-v3.bin,
// batch-boundary-v3.bin and instrument-reset-v3.bin too.
//
// The expected values are the `fields` block of testdata/golden/manifest.json,
// which is where an implementation in any language reads them from, and the
// names below are the manifest's names so a failure points straight at the row
// that disagrees. That is a binding and not a claim:
// TestGoldenManifestStatesWhatTheseCasesAssert compares every row below with
// the manifest's own, in both directions, and
// TestGoldenManifestHasNoVectorNobodyReads holds the corpus to having no vector
// no suite asserts. Where the manifest's name and this parser's field spelling
// differ, the difference is the `Raw` suffix this parser puts on a value still
// in wire units, or the `_ns` the wire structs drop because they hold a
// time.Time:
//
//	trade_price         -> TradePriceRaw        tick_size      -> TickSizeRaw
//	trade_qty           -> TradeQtyRaw          lot_size       -> LotSizeRaw
//	cumulative_volume   -> CumulativeVolumeRaw  lower_bound    -> LowerBoundRaw
//	source_timestamp_ns -> SourceTimestamp      upper_bound    -> UpperBoundRaw
//	timestamp_ns        -> Timestamp            expiry_ns      -> Expiry
//	batch_time_ns       -> BatchTime            fixing_time_ns -> FixingTime
//	mark_price          -> MarkPriceRaw
//	liquidation_flags   -> Flags
//
// Every other field is the manifest's name in Go's capitalisation, and every
// time.Time is compared as the nanoseconds the manifest states.
//
// The files carry the application message including its 4-byte header; the
// Parse* functions below take the body, so each case slices past it.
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
// wantFlags is the on-wire Flags field, which is not decoration: bit 0 is set on
// every message travelling the snapshot port, and a message carrying the wrong
// value is one this parser counts as a SnapshotFlagMismatch defect. The vectors
// have to state it or an implementation transcribing them inherits the bug.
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

// goldenVectors is every vector this parser reads: its own five depth messages,
// the six the family shares, the five the shared lowering produced from a
// normalized event, and the two depth payloads market-by-order shares. The six
// it does not read are quote-v3.bin and the five vectors only market-by-order
// carries, which this feed has no message type for. goldenVectorsReadElsewhere
// names each and the suite that reads it.
func goldenVectors() []goldenVector {
	vectors := append(goldenDepthVectors(), goldenSharedVectors()...)
	vectors = append(vectors, goldenLoweredVectors()...)
	return append(vectors, goldenSharedDepthVectors()...)
}

// goldenSharedDepthVectors are the two depth payloads this feed carries byte
// for byte as market-by-order does, written from that feed's tables by
// dz-edge-mbo. go/marketbyorder-parser reads the same two files, so the two
// decoders cannot drift apart over a message neither owns alone.
func goldenSharedDepthVectors() []goldenVector {
	return []goldenVector{
		{
			file: "batch-boundary-v3.bin", typeID: msgTypeBatchBoundary, size: 16, flags: 0, schema: mbpSchemaVersionV3,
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
			file: "instrument-reset-v3.bin", typeID: msgTypeInstrumentReset, size: 28, flags: 0, schema: mbpSchemaVersionV3,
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
	}
}

// goldenDepthVectors are the depth-grain messages only this feed has, written
// by the Rust codec crate from a hand-written wire struct.
func goldenDepthVectors() []goldenVector {
	return []goldenVector{
		{
			file: "level-update-v3.bin", typeID: msgTypeLevelUpdate, size: 48, flags: 0, schema: mbpSchemaVersionV3,
			rows: levelUpdateRows(1, 2, 4242, 10000500, 7250, 1700000000000000003, 5, 6, 2, 8),
		},
		{
			file: "book-clear-v3.bin", typeID: msgTypeBookClear, size: 36, flags: 0, schema: mbpSchemaVersionV3,
			rows: bookClearRows(1, 2, 4243, 10000500, 1700000000000000004, 3),
		},
		{
			file: "snapshot-begin-v3.bin", typeID: msgTypeSnapshotBegin, size: 40, flags: flagSnapshot, schema: mbpSchemaVersionV3,
			rows: snapshotBeginRows(918273645, 2, 77, 4241, 1700000000000000005, 50),
		},
		{
			file: "snapshot-level-v3.bin", typeID: msgTypeSnapshotLevel, size: 32, flags: flagSnapshot, schema: mbpSchemaVersionV3,
			rows: snapshotLevelRows(77, 9999500, 12500, 3, 4),
		},
		{
			file: "snapshot-end-v3.bin", typeID: msgTypeSnapshotEnd, size: 20, flags: flagSnapshot, schema: mbpSchemaVersionV3,
			rows: snapshotEndRows(918273645, 77),
		},
	}
}

// goldenLoweredVectors are the five the shared lowering produced from a
// normalized event, asserted on the Rust side by dz-publisher-lowering and read
// here with this parser's decoder — which is the same cross-language statement
// the codec's own vectors make, and the reason these are not left to one
// language.
//
// Their Flags is 0 on all five, including the three snapshot messages, because
// these files are what the lowering encodes rather than what leaves the
// publisher: bit 0 is stamped at push, from the port, after the body is
// encoded. The manifest records that as flags_on_wire and this suite asserts
// it, so an implementation reading these bytes is told the bit is still to come
// rather than left to notice. The codec's own snapshot vectors carry it.
func goldenLoweredVectors() []goldenVector {
	return []goldenVector{
		{
			file: "level-update-from-event-v3.bin", typeID: msgTypeLevelUpdate, size: 48, flags: 0, schema: mbpSchemaVersionV3,
			// per_instrument_seq is 1 rather than 4242: the boundary numbers
			// its own series and this is the first delta of an era. level_index
			// is 65535 — the unavailable value — and update_reason and
			// level_flags are 0, because a normalized event has nowhere for a
			// rank in the publisher's book or a reason to come from.
			rows: levelUpdateRows(1, 2, 1, 10000500, 7250, 1700000000000000003, 5, 65535, 0, 0),
		},
		{
			file: "book-clear-from-event-v3.bin", typeID: msgTypeBookClear, size: 36, flags: 0, schema: mbpSchemaVersionV3,
			// Second in the same per-instrument series, and clear_reason 0 for
			// the reason level_update's is: the boundary states none.
			rows: bookClearRows(1, 2, 2, 10000500, 1700000000000000004, 0),
		},
		{
			file: "snapshot-begin-from-event-v3.bin", typeID: msgTypeSnapshotBegin, size: 40, flags: 0, schema: mbpSchemaVersionV3,
			// last_instrument_seq is 0: no delta was lowered for this
			// instrument in this era.
			rows: snapshotBeginRows(918273645, 2, 1, 0, 1700000000000000005, 50),
		},
		{
			file: "snapshot-level-from-event-v3.bin", typeID: msgTypeSnapshotLevel, size: 32, flags: 0, schema: mbpSchemaVersionV3,
			rows: snapshotLevelRows(1, 9999500, 12500, 3, 0),
		},
		{
			file: "snapshot-end-from-event-v3.bin", typeID: msgTypeSnapshotEnd, size: 20, flags: 0, schema: mbpSchemaVersionV3,
			rows: snapshotEndRows(918273645, 1),
		},
	}
}

// goldenSharedVectors are the messages byte-identical across the family, which
// this parser decodes with its own copy of each layout.
func goldenSharedVectors() []goldenVector {
	return []goldenVector{
		{
			file: "trade-v3.bin", typeID: msgTypeTrade, size: 52, flags: 0, schema: mbpSchemaVersionV3,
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
			// The annotation of trade-v3.bin: the same trade_id, instrument_id
			// and source_id. Both flag bits are set and Method is backstop, so
			// neither byte reads as its zero. liquidated_user is twenty raw
			// bytes, which the manifest states as hex text.
			file: "liquidation-v3.bin", typeID: msgTypeLiquidation, size: 48, flags: 0, schema: mbpSchemaVersionV3,
			rows: func(t *testing.T, body []byte) ([]goldenField, []goldenText) {
				l, err := ParseLiquidation(body)
				if err != nil {
					t.Fatalf("ParseLiquidation: %v", err)
				}
				return []goldenField{
						{Name: "instrument_id", Got: int64(l.InstrumentID), Want: 1},
						{Name: "source_id", Got: int64(l.SourceID), Want: 2},
						{Name: "liquidation_flags", Got: int64(l.Flags), Want: 3},
						{Name: "method", Got: int64(l.Method), Want: 1},
						{Name: "trade_id", Got: int64(l.TradeID), Want: 987654321},
						{Name: "mark_price", Got: l.MarkPriceRaw, Want: 10000250},
					}, []goldenText{
						{Name: "liquidated_user", Got: "0x" + hex.EncodeToString(l.LiquidatedUser[:]), Want: "0x0102030405060708090a0b0c0d0e0f1011121314"},
					}
			},
		},
		{
			file: "instrument-definition-v3.bin", typeID: msgTypeInstrumentDefinition, size: 130, flags: 0, schema: mbpSchemaVersionV3,
			rows: func(t *testing.T, body []byte) ([]goldenField, []goldenText) {
				d, err := ParseInstrumentDefinition(body, mbpSchemaVersionV3)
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
			file: "instrument-definition-v1.bin", typeID: msgTypeInstrumentDefinition, size: 80, flags: 0, schema: mbpSchemaVersionV1,
			rows: func(t *testing.T, body []byte) ([]goldenField, []goldenText) {
				d, err := ParseInstrumentDefinition(body, mbpSchemaVersionV1)
				if err != nil {
					t.Fatalf("ParseInstrumentDefinition: %v", err)
				}
				return instDefFields(d, 0), instDefText(d)
			},
		},
		{
			file: "manifest-summary-v3.bin", typeID: msgTypeManifestSummary, size: 24, flags: 0, schema: mbpSchemaVersionV3,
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
			// Bound Flags 7 is a lower bound that is present and inclusive and
			// an upper bound that is present and exclusive, so the two bounds
			// and the two halves of the flag byte each carry a value of their
			// own and a decoder exchanging either pair fails.
			file: "strike-interval-v3.bin", typeID: msgTypeStrikeInterval, size: 40, flags: 0, schema: mbpSchemaVersionV3,
			rows: func(t *testing.T, body []byte) ([]goldenField, []goldenText) {
				s, err := ParseStrikeInterval(body)
				if err != nil {
					t.Fatalf("ParseStrikeInterval: %v", err)
				}
				return []goldenField{
					{Name: "instrument_id", Got: int64(s.InstrumentID), Want: 1},
					{Name: "source_id", Got: int64(s.SourceID), Want: 2},
					{Name: "strike_exponent", Got: int64(s.StrikeExponent), Want: -2},
					{Name: "bound_flags", Got: int64(s.BoundFlags), Want: 7},
					{Name: "lower_bound", Got: s.LowerBoundRaw, Want: 9270000},
					{Name: "upper_bound", Got: s.UpperBoundRaw, Want: 9279999},
					{Name: "fixing_time_ns", Got: s.FixingTime.UnixNano(), Want: 1700000000000000003},
				}, nil
			},
		},
	}
}

// The five depth messages' expectations, parameterised by the values that
// differ between a vector built from a wire struct and the same message lowered
// from a normalized event. Every field is named and asserted in both; what the
// arguments carry is the values, so that the two provenances cannot drift into
// asserting different sets of fields.

func levelUpdateRows(instrumentID, sourceID, seq, priceRaw, qtyRaw, timestampNs, orderCount, levelIndex, updateReason, levelFlags int64) func(*testing.T, []byte) ([]goldenField, []goldenText) {
	return func(t *testing.T, body []byte) ([]goldenField, []goldenText) {
		b, err := ParseLevelUpdate(body)
		if err != nil {
			t.Fatalf("ParseLevelUpdate: %v", err)
		}
		return []goldenField{
			{Name: "instrument_id", Got: int64(b.InstrumentID), Want: instrumentID},
			{Name: "source_id", Got: int64(b.SourceID), Want: sourceID},
			{Name: "side", Got: int64(b.Side), Want: 1},
			{Name: "action", Got: int64(b.Action), Want: 1},
			{Name: "per_instrument_seq", Got: int64(b.PerInstrumentSeq), Want: seq},
			{Name: "price_raw", Got: b.PriceRaw, Want: priceRaw},
			{Name: "qty_raw", Got: int64(b.QtyRaw), Want: qtyRaw},
			{Name: "timestamp_ns", Got: b.Timestamp.UnixNano(), Want: timestampNs},
			{Name: "order_count", Got: int64(b.OrderCount), Want: orderCount},
			{Name: "level_index", Got: int64(b.LevelIndex), Want: levelIndex},
			{Name: "update_reason", Got: int64(b.UpdateReason), Want: updateReason},
			{Name: "level_flags", Got: int64(b.LevelFlags), Want: levelFlags},
		}, nil
	}
}

func bookClearRows(instrumentID, sourceID, seq, fromPriceRaw, timestampNs, clearReason int64) func(*testing.T, []byte) ([]goldenField, []goldenText) {
	return func(t *testing.T, body []byte) ([]goldenField, []goldenText) {
		b, err := ParseBookClear(body)
		if err != nil {
			t.Fatalf("ParseBookClear: %v", err)
		}
		return []goldenField{
			{Name: "instrument_id", Got: int64(b.InstrumentID), Want: instrumentID},
			{Name: "source_id", Got: int64(b.SourceID), Want: sourceID},
			{Name: "clear_side", Got: int64(b.ClearSide), Want: 1},
			{Name: "scope", Got: int64(b.Scope), Want: 1},
			{Name: "per_instrument_seq", Got: int64(b.PerInstrumentSeq), Want: seq},
			{Name: "from_price_raw", Got: b.FromPriceRaw, Want: fromPriceRaw},
			{Name: "timestamp_ns", Got: b.Timestamp.UnixNano(), Want: timestampNs},
			{Name: "clear_reason", Got: int64(b.ClearReason), Want: clearReason},
		}, nil
	}
}

func snapshotBeginRows(anchorSeq, totalLevels, snapshotID, lastInstrumentSeq, timestampNs, depthBound int64) func(*testing.T, []byte) ([]goldenField, []goldenText) {
	return func(t *testing.T, body []byte) ([]goldenField, []goldenText) {
		b, err := ParseSnapshotBegin(body)
		if err != nil {
			t.Fatalf("ParseSnapshotBegin: %v", err)
		}
		return []goldenField{
			{Name: "instrument_id", Got: int64(b.InstrumentID), Want: 1},
			{Name: "anchor_seq", Got: int64(b.AnchorSeq), Want: anchorSeq},
			{Name: "total_levels", Got: int64(b.TotalLevels), Want: totalLevels},
			{Name: "snapshot_id", Got: int64(b.SnapshotID), Want: snapshotID},
			{Name: "last_instrument_seq", Got: int64(b.LastInstrumentSeq), Want: lastInstrumentSeq},
			{Name: "timestamp_ns", Got: b.Timestamp.UnixNano(), Want: timestampNs},
			{Name: "depth_bound", Got: int64(b.DepthBound), Want: depthBound},
		}, nil
	}
}

func snapshotLevelRows(snapshotID, priceRaw, qtyRaw, orderCount, levelFlags int64) func(*testing.T, []byte) ([]goldenField, []goldenText) {
	return func(t *testing.T, body []byte) ([]goldenField, []goldenText) {
		b, err := ParseSnapshotLevel(body)
		if err != nil {
			t.Fatalf("ParseSnapshotLevel: %v", err)
		}
		return []goldenField{
			{Name: "snapshot_id", Got: int64(b.SnapshotID), Want: snapshotID},
			{Name: "price_raw", Got: b.PriceRaw, Want: priceRaw},
			{Name: "qty_raw", Got: int64(b.QtyRaw), Want: qtyRaw},
			{Name: "order_count", Got: int64(b.OrderCount), Want: orderCount},
			{Name: "side", Got: int64(b.Side), Want: 0},
			{Name: "level_flags", Got: int64(b.LevelFlags), Want: levelFlags},
		}, nil
	}
}

func snapshotEndRows(anchorSeq, snapshotID int64) func(*testing.T, []byte) ([]goldenField, []goldenText) {
	return func(t *testing.T, body []byte) ([]goldenField, []goldenText) {
		b, err := ParseSnapshotEnd(body)
		if err != nil {
			t.Fatalf("ParseSnapshotEnd: %v", err)
		}
		return []goldenField{
			{Name: "instrument_id", Got: int64(b.InstrumentID), Want: 1},
			{Name: "anchor_seq", Got: int64(b.AnchorSeq), Want: anchorSeq},
			{Name: "snapshot_id", Got: int64(b.SnapshotID), Want: snapshotID},
		}, nil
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

func TestGoldenLevelUpdate(t *testing.T) { runGoldenVector(t, "level-update-v3.bin") }

func TestGoldenBookClear(t *testing.T) { runGoldenVector(t, "book-clear-v3.bin") }

func TestGoldenSnapshotBegin(t *testing.T) { runGoldenVector(t, "snapshot-begin-v3.bin") }

func TestGoldenSnapshotLevel(t *testing.T) { runGoldenVector(t, "snapshot-level-v3.bin") }

func TestGoldenSnapshotEnd(t *testing.T) { runGoldenVector(t, "snapshot-end-v3.bin") }

func TestGoldenTrade(t *testing.T) { runGoldenVector(t, "trade-v3.bin") }

func TestGoldenLiquidation(t *testing.T) { runGoldenVector(t, "liquidation-v3.bin") }

func TestGoldenInstrumentDefinitionV3(t *testing.T) {
	runGoldenVector(t, "instrument-definition-v3.bin")
}

func TestGoldenInstrumentDefinitionV1(t *testing.T) {
	runGoldenVector(t, "instrument-definition-v1.bin")
}

func TestGoldenManifestSummary(t *testing.T) { runGoldenVector(t, "manifest-summary-v3.bin") }

func TestGoldenStrikeInterval(t *testing.T) { runGoldenVector(t, "strike-interval-v3.bin") }

// The lowered vectors. One case each, named like the rest, because a file read
// only inside a loop over a table is a file whose failure names a subtest and
// not a message.

func TestGoldenLoweredLevelUpdate(t *testing.T) {
	runGoldenVector(t, "level-update-from-event-v3.bin")
}

func TestGoldenLoweredBookClear(t *testing.T) {
	runGoldenVector(t, "book-clear-from-event-v3.bin")
}

func TestGoldenLoweredSnapshotBegin(t *testing.T) {
	runGoldenVector(t, "snapshot-begin-from-event-v3.bin")
}

func TestGoldenLoweredSnapshotLevel(t *testing.T) {
	runGoldenVector(t, "snapshot-level-from-event-v3.bin")
}

func TestGoldenLoweredSnapshotEnd(t *testing.T) {
	runGoldenVector(t, "snapshot-end-from-event-v3.bin")
}

// The two depth payloads this feed shares with market-by-order.

func TestGoldenBatchBoundary(t *testing.T) { runGoldenVector(t, "batch-boundary-v3.bin") }

func TestGoldenInstrumentReset(t *testing.T) { runGoldenVector(t, "instrument-reset-v3.bin") }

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

// goldenVectorsReadElsewhere names the vectors the manifest carries that this
// parser has no message type for, and the suite that reads each.
//
// This parser decodes eighteen of the thirty-five, which makes it the one
// place a vector nobody reads can be noticed at all. That is what the list is
// for: a vector no suite reads and no document mentions is invisible rather
// than merely unbound, and it stays that way until someone counts the files by
// hand.
var goldenVectorsReadElsewhere = map[string]string{
	"quote-v3.bin":                          "go/topofbook-parser's tob.TestGoldenQuote; market-by-price carries no Quote",
	"order-add-v3.bin":                      "go/marketbyorder-parser's TestGoldenOrderAdd; market-by-price carries no OrderAdd",
	"order-cancel-v3.bin":                   "go/marketbyorder-parser's TestGoldenOrderCancel; market-by-price carries no OrderCancel",
	"order-execute-v3.bin":                  "go/marketbyorder-parser's TestGoldenOrderExecute; market-by-price carries no OrderExecute",
	"order-reduce-v3.bin":                   "go/marketbyorder-parser's TestGoldenOrderReduce; market-by-price carries no OrderReduce",
	"snapshot-begin-market-by-order-v3.bin": "go/marketbyorder-parser's TestGoldenSnapshotBeginMarketByOrder; this feed's SnapshotBegin is 40 bytes, not 36",
	"snapshot-order-v3.bin":                 "go/marketbyorder-parser's TestGoldenSnapshotOrder; market-by-price carries no SnapshotOrder",

	// The order-intent feed's eight, read by Rust only.
	"order-intent-order-new-v3.bin":                 "rust/codec/dz-edge-order-intent's tests/golden.rs; no Go parser for this feed exists",
	"order-intent-order-new-absent-v3.bin":          "rust/codec/dz-edge-order-intent's tests/golden.rs; no Go parser for this feed exists",
	"order-intent-order-cancel-v3.bin":              "rust/codec/dz-edge-order-intent's tests/golden.rs; no Go parser for this feed exists",
	"order-intent-order-cancel-by-client-id-v3.bin": "rust/codec/dz-edge-order-intent's tests/golden.rs; no Go parser for this feed exists",
	"order-intent-order-modify-v3.bin":              "rust/codec/dz-edge-order-intent's tests/golden.rs; no Go parser for this feed exists",
	"order-intent-order-modify-absent-v3.bin":       "rust/codec/dz-edge-order-intent's tests/golden.rs; no Go parser for this feed exists",
	"order-intent-schedule-cancel-v3.bin":           "rust/codec/dz-edge-order-intent's tests/golden.rs; no Go parser for this feed exists",
	"order-intent-schedule-cancel-clear-v3.bin":     "rust/codec/dz-edge-order-intent's tests/golden.rs; no Go parser for this feed exists",

	// The perp-stats feed's two, read by Rust only.
	"perp-stats-v3.bin":             "rust/codec/dz-edge-perp-stats/tests/golden.rs; no Go parser decodes perp-stats",
	"perp-stats-unavailable-v3.bin": "rust/codec/dz-edge-perp-stats/tests/golden.rs; no Go parser decodes perp-stats",
}

// TestGoldenManifestHasNoVectorNobodyReads holds the corpus to being wholly
// accounted for: every vector the manifest carries is read by a case above or
// named in goldenVectorsReadElsewhere with the suite that reads it. Adding a
// vector and binding it nowhere fails here.
func TestGoldenManifestHasNoVectorNobodyReads(t *testing.T) {
	read := make(map[string]bool)
	for _, v := range goldenVectors() {
		read[v.file] = true
	}
	stated := golden.Read(t, goldenDir)
	for _, m := range stated {
		if read[m.File] {
			if where, ok := goldenVectorsReadElsewhere[m.File]; ok {
				t.Errorf("%s is read here and also listed as read by %s; the list is for the ones this parser cannot read", m.File, where)
			}
			continue
		}
		if _, ok := goldenVectorsReadElsewhere[m.File]; !ok {
			t.Errorf("no suite is named for %s: add a case for it, or name the suite that asserts it in goldenVectorsReadElsewhere", m.File)
		}
	}
	// And the list may not name a vector the manifest dropped, which would
	// leave it claiming coverage of a file that no longer exists.
	for file := range goldenVectorsReadElsewhere {
		if _, ok := stated[file]; !ok {
			t.Errorf("goldenVectorsReadElsewhere names %s, which the manifest no longer carries", file)
		}
	}
	// And the directory may not hold a vector the manifest does not state.
	// Every loop above walks the manifest, so a `.bin` committed with no row
	// is bound by nothing in either language and fails nothing without this.
	golden.RequireEveryVectorIsStated(t, goldenDir, stated)
}

// TestParseDatagramDecodesTheStrikeIntervalVector is the strike on the datagram
// a publisher sends it in: the reference-data supplement puts a StrikeInterval
// directly behind its InstrumentDefinition. The definition before it and the
// ManifestSummary after it are the golden vectors too, so the three are real
// messages at their real lengths.
//
// A valid StrikeInterval is a message of this feed and not a Type ID this
// parser has yet to learn, so it is a record and it is not counted: before this
// parser decoded 0x09 every strike a publisher sent added one to UnknownType,
// which the runner exports as skipped_messages_total.
func TestParseDatagramDecodesTheStrikeIntervalVector(t *testing.T) {
	definition := goldenBytes(t, "instrument-definition-v3.bin")
	strike := goldenBytes(t, "strike-interval-v3.bin")
	summary := goldenBytes(t, "manifest-summary-v3.bin")

	total := datagramHeaderSize + len(definition) + len(strike) + len(summary)
	datagram := buildDatagramHeader(mbpMagic, mbpSchemaVersionV3, 7, 1, time.Unix(1700000300, 0), 3, 0, uint16(total))
	datagram = append(datagram, definition...)
	datagram = append(datagram, strike...)
	datagram = append(datagram, summary...)

	p := &marketByPriceParser{}
	recs, defects, err := p.ParseDatagram("refdata", datagram)
	if err != nil {
		t.Fatalf("a datagram carrying a StrikeInterval failed to parse: %v", err)
	}
	if len(recs) != 3 {
		t.Fatalf("got %d records, want the definition, its strike and the summary: %+v", len(recs), recs)
	}
	for i, want := range []string{"instrument_definition", "strike_interval", "manifest_summary"} {
		if recs[i].Type != want {
			t.Errorf("record %d is %q, want %q", i, recs[i].Type, want)
		}
	}
	if defects != (Defects{}) {
		t.Errorf("defects = %+v, want none: a valid StrikeInterval is not an unknown type and not a publisher defect", defects)
	}

	// The pair is one instrument's, from one matching engine, in one datagram:
	// the three things a book-builder compares before it holds the strike.
	def, st := recs[0], recs[1]
	if idString(st.InstrumentID) != idString(def.InstrumentID) {
		t.Errorf("strike instrument_id = %s, definition's = %s", idString(st.InstrumentID), idString(def.InstrumentID))
	}
	if got, want := st.Fields["source_id"], def.Fields["source_id"]; got != want {
		t.Errorf("strike source_id = %v, definition's = %v", got, want)
	}
	if st.SequenceNumber != def.SequenceNumber || st.Port != def.Port || st.ChannelID != def.ChannelID {
		t.Errorf("strike is from datagram (%d, %q, %d), definition from (%d, %q, %d)",
			st.ChannelID, st.Port, st.SequenceNumber, def.ChannelID, def.Port, def.SequenceNumber)
	}
}
