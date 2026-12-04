package main

import (
	"encoding/json"
	"strings"
	"testing"
)

// A publisher keeping its venue's own Instrument IDs may publish instrument
// 0, and a record for it names it. With `omitempty` the key vanished, and a
// consumer read the record as naming no instrument.
func TestInstrumentZeroIsAnInstrument(t *testing.T) {
	line, err := json.Marshal(Record{Type: "level_update", InstrumentID: 0})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(line), `"instrument_id":0`) {
		t.Errorf("instrument 0's record does not name it: %s", line)
	}
}
