package tob

import (
	"encoding/binary"
	"encoding/json"
	"strconv"
	"testing"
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

// instrumentIDKeys returns, per record type, the instrument_id value of the
// JSON line the parser writes for it, and whether the key is there at all.
func instrumentIDKeys(t *testing.T, recs []Record) map[string]*string {
	t.Helper()
	out := map[string]*string{}
	for _, r := range recs {
		line, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		var keys map[string]json.RawMessage
		if err := json.Unmarshal(line, &keys); err != nil {
			t.Fatal(err)
		}
		if v, ok := keys["instrument_id"]; ok {
			s := string(v)
			out[r.Type] = &s
		} else {
			out[r.Type] = nil
		}
	}
	return out
}

// A publisher keeping its venue's own Instrument IDs may publish instrument
// 0, and a record for it names it. Every message type that carries an
// Instrument ID is decoded here with the field at 0.
func TestInstrumentZeroIsAnInstrument(t *testing.T) {
	p := NewTopOfBookParser()
	recs := parseOne(t, p, buildDatagramWithVersion(3, 1, 100, strikeTestTS(),
		buildInstrumentDefMsgV3(0, "BTC-ABOVE-92700", "BTC", "USD"),
		buildStrikeIntervalMsg(0, strikeTestSourceID, -2, 0x07, 9270000, 9279999, 1700000000000000003)))
	recs = append(recs, parseOne(t, p, buildDatagram(1, 101, strikeTestTS(),
		buildQuote(0, 1, strikeTestTS(), 100, 1, 101, 1, 0),
		buildTrade(0, 1, strikeTestTS(), 100, 1, 1)))...)

	got := instrumentIDKeys(t, recs)
	for _, typ := range []string{"instrument_definition", "strike_interval", "quote", "trade"} {
		v, decoded := got[typ]
		switch {
		case !decoded:
			t.Errorf("%s: no record", typ)
		case v == nil || *v != "0":
			t.Errorf("%s for instrument 0: instrument_id = %v, want 0", typ, v)
		}
	}
}

// A message type with no Instrument ID on the wire names no instrument, so
// its record has no instrument_id key. Writing 0 there would name instrument
// 0, which a publisher keeping its venue's own IDs may publish.
func TestARecordWithNoInstrumentIDOnTheWireHasNoInstrumentIDKey(t *testing.T) {
	endOfSession := make([]byte, messageHeaderSize+endOfSessionBodyLen)
	endOfSession[0] = msgEndOfSession
	endOfSession[1] = uint8(len(endOfSession))
	binary.LittleEndian.PutUint64(endOfSession[messageHeaderSize:], strikeTestTS())

	p := NewTopOfBookParser()
	recs := parseOne(t, p, buildDatagram(1, 100, strikeTestTS(),
		buildHeartbeat(1, strikeTestTS()),
		buildChannelReset(strikeTestTS()),
		endOfSession,
		buildManifestSummaryMsg(1, 1, 1, 0, strikeTestTS())))

	got := instrumentIDKeys(t, recs)
	for _, typ := range []string{"heartbeat", "channel_reset", "end_of_session", "manifest_summary"} {
		v, decoded := got[typ]
		switch {
		case !decoded:
			t.Errorf("%s: no record", typ)
		case v != nil:
			t.Errorf("%s: instrument_id = %s, want no key", typ, *v)
		}
	}
}
