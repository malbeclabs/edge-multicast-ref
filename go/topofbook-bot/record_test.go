package main

import (
	"encoding/json"
	"testing"
)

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
