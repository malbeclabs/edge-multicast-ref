package main

import (
	"fmt"
	"time"
)

// Record is the JSON-serialised envelope emitted by the parser for every
// wire message. The book-builder consumes these one per line on the parser socket.
//
// MessageIndex is the position of the record's message among the application
// messages of its datagram, from 0. It counts every message, the ones this
// parser skips or drops included, so two records of one datagram whose indexes
// differ by one were neighbours on the wire, and two that are neighbours here
// with a gap between their indexes were not.
//
// InstrumentID is set only for a message type that carries an Instrument ID
// on the wire, and is nil for the rest, so the JSON has an instrument_id key
// exactly when the message names an instrument. 0 names a real instrument: a
// publisher keeping its venue's own IDs may publish one.
type Record struct {
	Type           string         `json:"type"`
	Timestamp      time.Time      `json:"ts"`
	SourceTSNS     uint64         `json:"source_ts_ns,omitempty"`
	SendTSNS       uint64         `json:"send_ts_ns,omitempty"`
	RecvTSNS       uint64         `json:"parser_kernel_recv_ts_ns,omitempty"`
	RecvTSKind     string         `json:"recv_ts_kind,omitempty"`
	ChannelID      uint8          `json:"channel_id"`
	Port           string         `json:"port"`
	SequenceNumber uint64         `json:"seq"`
	MessageIndex   uint8          `json:"msg_index"`
	ResetCount     uint8          `json:"reset_count"`
	InstrumentID   *uint32        `json:"instrument_id,omitempty"`
	Fields         map[string]any `json:"fields,omitempty"`
}

// instrumentID points at id, for a Record whose wire message carries an
// Instrument ID. A Record for any other type leaves InstrumentID nil.
func instrumentID(id uint32) *uint32 { return &id }

// Parser decodes a wire datagram received on a given port and returns zero or
// more Records, plus any publisher defects observed in that datagram.
//
// Defects are returned per datagram rather than accumulated on the Parser because
// the Runner shares one Parser across all three port goroutines; a counter
// field on the Parser would be a data race. This is why the signature differs
// from the topofbook and marketbyorder parsers, which surface no defect counts.
//
// On success the returned slice is non-nil but may be empty, meaning the datagram
// was valid and every message in it was skipped or dropped; callers must test
// len, not nil. A non-nil error indicates the datagram should be dropped and a
// counter incremented, and the record slice is then nil.
type Parser interface {
	Name() string
	ParseDatagram(port string, datagram []byte) ([]Record, Defects, error)
}

var parserRegistry = map[string]func() Parser{}

func registerParser(name string, ctor func() Parser) {
	parserRegistry[name] = ctor
}

func newParser(name string) (Parser, error) {
	ctor, ok := parserRegistry[name]
	if !ok {
		return nil, fmt.Errorf("unknown parser: %q", name)
	}
	return ctor(), nil
}
