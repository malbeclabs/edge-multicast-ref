package main

import (
	"encoding/json"
	"strconv"
	"testing"
	"time"
)

// namesInstrument reports whether id is set and names instrument want.
func namesInstrument(id *uint32, want uint32) bool { return id != nil && *id == want }

// idString renders id for a failure message: its value, or "none" when the
// record names no instrument.
func idString(id *uint32) string {
	if id == nil {
		return "none"
	}
	return strconv.FormatUint(uint64(*id), 10)
}

// instrumentIDKey parses a datagram of one zero-filled message of msgType and
// returns the instrument_id value of the JSON line the parser writes for it,
// and whether the key is there at all.
func instrumentIDKey(t *testing.T, msgType uint8, bodyLen int) (string, bool) {
	t.Helper()
	datagram := buildDatagram(t, 1, 100, time.Unix(1700000020, 0), 0, buildMsg(msgType, 0, make([]byte, bodyLen)))
	recs, _, err := (&marketByPriceParser{}).ParseDatagram("mktdata", datagram)
	if err != nil {
		t.Fatalf("type 0x%02x: %v", msgType, err)
	}
	if len(recs) != 1 {
		t.Fatalf("type 0x%02x: got %d records, want 1", msgType, len(recs))
	}
	line, err := json.Marshal(recs[0])
	if err != nil {
		t.Fatal(err)
	}
	var keys map[string]json.RawMessage
	if err := json.Unmarshal(line, &keys); err != nil {
		t.Fatal(err)
	}
	v, ok := keys["instrument_id"]
	return string(v), ok
}

// A publisher keeping its venue's own Instrument IDs may publish instrument
// 0, and a record for it names it. Every message type that carries an
// Instrument ID is decoded here with the field at 0.
func TestInstrumentZeroIsAnInstrument(t *testing.T) {
	for _, tc := range []struct {
		name    string
		msgType uint8
		bodyLen int
	}{
		{"instrument_definition", msgTypeInstrumentDefinition, instDefBodyLenV1},
		{"trade", msgTypeTrade, 48},
		{"liquidation", msgTypeLiquidation, 44},
		{"strike_interval", msgTypeStrikeInterval, 36},
		{"level_update", msgTypeLevelUpdate, 44},
		{"book_clear", msgTypeBookClear, 32},
		{"instrument_reset", msgTypeInstrumentReset, 24},
		{"snapshot_begin", msgTypeSnapshotBegin, 36},
		{"snapshot_end", msgTypeSnapshotEnd, 16},
	} {
		got, ok := instrumentIDKey(t, tc.msgType, tc.bodyLen)
		if !ok || got != "0" {
			t.Errorf("%s for instrument 0: instrument_id = %q (present %v), want 0", tc.name, got, ok)
		}
	}
}

// A message type with no Instrument ID on the wire names no instrument, so
// its record has no instrument_id key. Writing 0 there would name instrument
// 0, which a publisher keeping its venue's own IDs may publish.
func TestARecordWithNoInstrumentIDOnTheWireHasNoInstrumentIDKey(t *testing.T) {
	for _, tc := range []struct {
		name    string
		msgType uint8
		bodyLen int
	}{
		{"heartbeat", msgTypeHeartbeat, 12},
		{"end_of_session", msgTypeEndOfSession, 8},
		{"manifest_summary", msgTypeManifestSummary, 20},
		{"batch_boundary", msgTypeBatchBoundary, 12},
		{"snapshot_level", msgTypeSnapshotLevel, 28},
	} {
		if got, ok := instrumentIDKey(t, tc.msgType, tc.bodyLen); ok {
			t.Errorf("%s: instrument_id = %s, want no key", tc.name, got)
		}
	}
}
