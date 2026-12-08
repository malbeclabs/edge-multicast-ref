package main

import (
	"fmt"
	"time"
)

// Record is the JSON-serialised envelope emitted by the parser for every
// wire message. The book-builder consumes these one per line on the parser socket.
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
	ResetCount     uint8          `json:"reset_count"`
	InstrumentID   *uint32        `json:"instrument_id,omitempty"`
	Fields         map[string]any `json:"fields,omitempty"`
}

// instrumentID points at id, for a Record whose wire message carries an
// Instrument ID. A Record for any other type leaves InstrumentID nil.
func instrumentID(id uint32) *uint32 { return &id }

// Parser decodes a wire datagram received on a given port and returns zero or
// more Records. A return of (nil, nil) means the datagram was valid but produced
// no records (e.g., padding-only). A non-nil error indicates the datagram should
// be dropped and an error counter incremented.
type Parser interface {
	Name() string
	ParseDatagram(port string, datagram []byte) ([]Record, error)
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
