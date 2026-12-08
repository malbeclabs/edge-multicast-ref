package main

import (
	"encoding/json"
	"testing"
)

// A publisher keeping its venue's own Instrument IDs may publish instrument
// 0. It is an instrument: an applied delta for it marks it dirty, its book
// snapshot is written, and its events rows say so in `scope`, where a batch
// boundary's say `channel`. The instrument_id column alone cannot tell the
// two apart, since both hold 0.
func TestInstrumentZeroIsAnInstrument(t *testing.T) {
	st := newStubEnqueuer()
	m := NewMetrics("t", "t")
	s := NewShard(0, 1, NewEventsWriter(st), m)
	s.sw = NewSnapshotWriter(st, 5, 0, m, func(k instKey, fn func(*Instrument)) {
		s.mu.Lock()
		defer s.mu.Unlock()
		fn(s.instruments[k])
	}, nil)

	s.handle(instDefRec(0, "FIRST", 1))
	s.instruments[instKey{0, 0}].Status = StatusReady
	s.handle(levelUpdateRec(0, 900, 1, "bid", 1000, 50))
	// A boundary reaches the writer from the coordinator, never through a
	// shard, so it is written the way the coordinator writes it.
	NewEventsWriter(st).Write(ChannelEvent{
		Kind:   KindBatchBoundary,
		Record: Record{Type: "batch_boundary", Port: "mktdata", Fields: map[string]any{}},
	}, 0, "", 0, 0)

	s.sw.mu.Lock()
	_, dirty := s.sw.dirty[instKey{0, 0}]
	s.sw.mu.Unlock()
	if !dirty {
		t.Fatal("an applied delta for instrument 0 must mark it dirty")
	}
	s.sw.flushDue()
	snapshots := st.rows["level_snapshots"]
	if len(snapshots) == 0 {
		t.Fatal("instrument 0's book snapshot was never written")
	}
	for _, row := range snapshots {
		if row["instrument_id"] != uint32(0) {
			t.Errorf("snapshot row: instrument_id %#v", row["instrument_id"])
		}
	}

	scopes := map[string]any{}
	for _, row := range st.rows["events"] {
		scopes[row["kind"].(string)] = row["scope"]
	}
	if scopes["level_update"] != "instrument" {
		t.Errorf("level_update row for instrument 0: scope %#v, want instrument", scopes["level_update"])
	}
	if scopes["batch_boundary"] != "channel" {
		t.Errorf("batch_boundary row: scope %#v, want channel", scopes["batch_boundary"])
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
