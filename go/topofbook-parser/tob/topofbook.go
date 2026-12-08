package tob

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"strings"
	"sync"
	"time"
)

// instrumentInfo holds refdata needed to interpret Quote/Trade messages.
type instrumentInfo struct {
	Symbol        string
	PriceExponent int8
	QtyExponent   int8

	// Strike is the instrument's strike, or nil when its contract does not pay
	// on one. It is the Reference Data supplement's state.strikes, held inside
	// the definition so that the two cannot have different lifetimes: every
	// definition starts with none, the StrikeInterval directly behind it in the
	// same datagram sets it, and a channel reset drops both.
	Strike *topOfBookStrikeInterval

	// def is the decoded message this entry was stored from. A StrikeInterval
	// is held only on the entry stored from the very message before it, and
	// the pointer is how that is told: the mktdata goroutine can clear or
	// replace the entry between the two, since the lock is taken per message.
	def *topOfBookInstrumentDef
}

// bufferedMsg holds a raw datagram message that arrived before its
// instrument definition was available.
type bufferedMsg struct {
	channelID uint8
	seq       uint64
	reset     uint8
	sendTS    uint64
	meta      PacketMeta
	msg       *topOfBookAppMessage
}

// TopOfBookParser decodes DoubleZero Top-of-Book v0.1.0 datagrams.
type TopOfBookParser struct {
	mu          sync.RWMutex
	instruments map[uint32]*instrumentInfo
	// buffer holds at most one pending message per unknown instrument_id.
	// Newer messages for the same instrument overwrite older ones, so we
	// only ever retain the most recent state per instrument. Capped at
	// maxBufferedInstruments to bound memory during the refdata gap.
	buffer map[uint32]bufferedMsg
	// bufferDropped counts messages dropped because buffer was full.
	bufferDropped uint64
	// bufferingLogged tracks instruments for which we've already emitted
	// an INFO log about first-time buffering, to avoid log spam.
	bufferingLogged map[uint32]bool
	// bufferFullLogged records whether we've already emitted an INFO log
	// about hitting the cap; further drops log at DEBUG.
	bufferFullLogged bool
	// strikesIgnored counts StrikeInterval messages ignored under the
	// supplement's Strike State rule 5. A conforming publisher sends none.
	strikesIgnored uint64
}

func NewTopOfBookParser() *TopOfBookParser {
	return &TopOfBookParser{
		instruments:     make(map[uint32]*instrumentInfo),
		buffer:          make(map[uint32]bufferedMsg),
		bufferingLogged: make(map[uint32]bool),
	}
}

func (p *TopOfBookParser) Name() string { return "topofbook" }

func (p *TopOfBookParser) Buffered() int {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return len(p.buffer)
}

func (p *TopOfBookParser) InstrumentCount() int {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return len(p.instruments)
}

const (
	datagramHeaderSize = 24

	// Accepted wire schema versions, as a set rather than a range. There is no
	// version 2: a 128-byte InstrumentDefinition carrying the widened Symbol
	// without Source ID was specified upstream and superseded before any
	// publisher emitted it. A ceiling check (version <= max) would admit those
	// datagrams into the decoder, where they would fail later on a length mismatch
	// and be counted as truncation rather than as an unsupported version.
	schemaVersionV1 = 1
	schemaVersionV3 = 3

	maxReasonableMsgs = 200

	// maxBufferedInstruments caps the number of distinct instruments for
	// which we hold a pending marketdata message while awaiting refdata.
	// Exceeding this cap causes new unknown-instrument messages to be
	// dropped.
	maxBufferedInstruments = 1000
)

func (p *TopOfBookParser) Parse(data []byte, meta PacketMeta) ([]Record, error) {
	datagram, err := decodeTopOfBookDatagram(data)
	if err != nil {
		return nil, fmt.Errorf("decoding datagram: %w", err)
	}

	if err := p.validateHeader(datagram, len(data)); err != nil {
		return nil, err
	}

	channelID := datagram.Header.ChannelID
	seq := datagram.Header.SequenceNumber
	reset := datagram.Header.ResetCount
	sendTS := datagram.Header.SendTimestamp

	var records []Record
	// prevDef is the InstrumentDefinition the message before this one was, if it
	// was one. A StrikeInterval is its instrument's strike only directly behind
	// that instrument's definition, in the same datagram; a message of any other
	// type in between, one this decoder skips included, ends that.
	var prevDef *topOfBookInstrumentDef
	for i := range datagram.Messages {
		msg := &datagram.Messages[i]
		var recs []Record
		if strike, ok := msg.Body.(*topOfBookStrikeInterval); ok {
			recs = p.handleStrikeInterval(channelID, seq, reset, sendTS, meta, strike, prevDef, datagram.Header.SchemaVersion)
		} else {
			recs, err = p.processMessage(channelID, seq, reset, sendTS, meta, msg)
			if err != nil {
				return records, fmt.Errorf("processing message type 0x%02x: %w", msg.MsgType, err)
			}
		}
		prevDef, _ = msg.Body.(*topOfBookInstrumentDef)
		records = append(records, recs...)
	}

	// Try to flush buffered messages now that we may have new definitions.
	flushed := p.flushBuffer()
	records = append(records, flushed...)

	return records, nil
}

// validateHeader performs sanity checks on the datagram header that go beyond
// what the wire-format decoder validates (magic bytes only).
func (p *TopOfBookParser) validateHeader(datagram *topOfBookDatagram, datagramLen int) error {
	h := datagram.Header

	if h.SchemaVersion != schemaVersionV1 && h.SchemaVersion != schemaVersionV3 {
		return fmt.Errorf("unsupported schema version %d (expected %d or %d)",
			h.SchemaVersion, schemaVersionV1, schemaVersionV3)
	}

	if int(h.FrameLength) != datagramLen {
		return fmt.Errorf("frame length mismatch: header says %d, datagram is %d bytes", h.FrameLength, datagramLen)
	}

	if h.MsgCount == 0 {
		return fmt.Errorf("datagram has zero messages")
	}
	if h.MsgCount > maxReasonableMsgs {
		return fmt.Errorf("datagram claims %d messages (max %d)", h.MsgCount, maxReasonableMsgs)
	}

	return nil
}

func (p *TopOfBookParser) processMessage(channelID uint8, seq uint64, reset uint8, sendTS uint64, meta PacketMeta, msg *topOfBookAppMessage) ([]Record, error) {
	switch body := msg.Body.(type) {
	case *topOfBookInstrumentDef:
		return p.handleInstrumentDef(channelID, seq, reset, sendTS, meta, msg, body), nil
	case *topOfBookQuote:
		return p.handleQuote(channelID, seq, reset, sendTS, meta, msg, body), nil
	case *topOfBookTrade:
		return p.handleTrade(channelID, seq, reset, sendTS, meta, msg, body), nil
	case *topOfBookHeartbeat:
		return applyMeta(p.handleHeartbeat(channelID, seq, reset, body), meta), nil
	case *topOfBookChannelReset:
		return applyMeta(p.handleChannelReset(channelID, seq, reset, body), meta), nil
	case *topOfBookEndOfSession:
		return applyMeta(p.handleEndOfSession(channelID, seq, reset, body), meta), nil
	case *topOfBookManifestSummary:
		return applyMeta(p.handleManifestSummary(channelID, seq, reset, body), meta), nil
	default:
		// Unknown message type — skip per spec.
		return nil, nil
	}
}

func (p *TopOfBookParser) handleInstrumentDef(channelID uint8, seq uint64, reset uint8, sendTS uint64, meta PacketMeta, msg *topOfBookAppMessage, body *topOfBookInstrumentDef) []Record {
	info := &instrumentInfo{
		Symbol:        trimNull(body.Symbol),
		PriceExponent: body.PriceExponent,
		QtyExponent:   body.QtyExponent,
		def:           body,
	}

	p.mu.Lock()
	_, existed := p.instruments[body.InstrumentID]
	p.instruments[body.InstrumentID] = info
	// Clear the first-time-buffering flag so a future gap is logged again.
	delete(p.bufferingLogged, body.InstrumentID)
	p.mu.Unlock()

	if existed {
		slog.Debug("edge: instrument redefined",
			"parser", "topofbook",
			"instrument_id", body.InstrumentID,
			"symbol", info.Symbol)
	} else {
		slog.Info("edge: instrument defined",
			"parser", "topofbook",
			"instrument_id", body.InstrumentID,
			"symbol", info.Symbol)
	}

	return applyMeta([]Record{{
		Type:           "instrument_definition",
		Timestamp:      nsToTime(sendTS),
		ChannelID:      channelID,
		SequenceNumber: seq,
		ResetCount:     reset,
		InstrumentID:   instrumentID(body.InstrumentID),
		Symbol:         info.Symbol,
		Fields: map[string]any{
			"source_id":      body.SourceID,
			"leg1":           trimNull(body.Leg1),
			"leg2":           trimNull(body.Leg2),
			"asset_class":    body.AssetClass,
			"price_exponent": body.PriceExponent,
			"qty_exponent":   body.QtyExponent,
			"market_model":   body.MarketModel,
			"tick_size":      body.TickSize,
			"lot_size":       body.LotSize,
			"contract_value": body.ContractValue,
			"settle_type":    body.SettleType,
			"price_bound":    body.PriceBound,
			"manifest_seq":   body.ManifestSeq,
		},
	}}, meta)
}

// handleStrikeInterval holds a strike on the definition it arrived behind and
// surfaces it as a record. prevDef is the InstrumentDefinition immediately
// before it in the datagram, or nil when the message before it was anything
// else or there was none.
//
// Strike State rule 5 of the Reference Data supplement: a subscriber MUST
// ignore a StrikeInterval that does not immediately follow an
// InstrumentDefinition with the same Instrument ID, and one whose Source ID
// differs from that definition's where the definition carries one — which a
// schema 1 definition does not. Ignored means it changes nothing and yields no
// record: the strike held for the instrument, if any, stays.
func (p *TopOfBookParser) handleStrikeInterval(channelID uint8, seq uint64, reset uint8, sendTS uint64, meta PacketMeta, body *topOfBookStrikeInterval, prevDef *topOfBookInstrumentDef, schemaVersion uint8) []Record {
	var why string
	switch {
	case prevDef == nil || prevDef.InstrumentID != body.InstrumentID:
		why = "not directly behind the definition of its instrument"
	case schemaVersion == schemaVersionV3 && prevDef.SourceID != body.SourceID:
		why = "Source ID differs from its definition's"
	}

	// The last StrikeInterval for an instrument is its current strike, held on
	// the definition it arrived behind and on no other. That definition was
	// stored a moment ago by handleInstrumentDef, under a lock released since:
	// the refdata and mktdata ports are read by two goroutines sharing this
	// parser, and a ChannelReset travels either port. One that lands in between
	// has cleared the definition, and the strike of a definition this parser no
	// longer holds is nobody's: holding it is impossible and emitting it would
	// tell a consumer of a strike on an instrument the parser has just told it
	// to forget. So the check and the store are one critical section, and the
	// record is emitted only if the store happened.
	held := *body
	p.mu.Lock()
	if why == "" {
		if info, ok := p.instruments[body.InstrumentID]; ok && info.def == prevDef {
			info.Strike = &held
		} else {
			why = "its definition is no longer held"
		}
	}
	var ignored uint64
	if why != "" {
		p.strikesIgnored++
		ignored = p.strikesIgnored
	}
	p.mu.Unlock()

	if why != "" {
		// The first one is the news; a publisher that does this does it for
		// every instrument on every definition cycle.
		level := slog.LevelDebug
		if ignored == 1 {
			level = slog.LevelWarn
		}
		slog.Log(context.Background(), level, "edge: strike interval ignored",
			"parser", "topofbook",
			"reason", why,
			"instrument_id", body.InstrumentID,
			"source_id", body.SourceID,
			"channel_id", channelID,
			"seq", seq,
			"ignored_total", ignored)
		return nil
	}

	fields := map[string]any{
		"source_id":       body.SourceID,
		"strike_exponent": body.StrikeExponent,
		"bound_flags":     body.BoundFlags,
		"pending":         body.pending(),
		"lower_present":   body.BoundFlags&boundLowerPresent != 0,
		"lower_inclusive": body.BoundFlags&boundLowerInclusive != 0,
		"upper_present":   body.BoundFlags&boundUpperPresent != 0,
		"upper_inclusive": body.BoundFlags&boundUpperInclusive != 0,
	}
	// Raw, in units of 10^strike_exponent, as tick_size is in a definition:
	// scaled to a float64 a strike of fifteen or more digits would not survive.
	// A bound that is not present is no limit on that side, and the wire's 0
	// there is padding, so it is omitted rather than read as a strike of zero.
	if body.BoundFlags&boundLowerPresent != 0 {
		fields["lower_bound"] = body.LowerBound
	}
	if body.BoundFlags&boundUpperPresent != 0 {
		fields["upper_bound"] = body.UpperBound
	}
	// 0 means pending, fixed at listing, or not available: no time either way.
	if body.FixingTime != 0 {
		fields["fixing_time_ns"] = body.FixingTime
	}

	return applyMeta([]Record{{
		Type:           "strike_interval",
		Timestamp:      nsToTime(sendTS),
		ChannelID:      channelID,
		SequenceNumber: seq,
		ResetCount:     reset,
		InstrumentID:   instrumentID(body.InstrumentID),
		Symbol:         trimNull(prevDef.Symbol),
		Fields:         fields,
	}}, meta)
}

func (p *TopOfBookParser) handleQuote(channelID uint8, seq uint64, reset uint8, sendTS uint64, meta PacketMeta, msg *topOfBookAppMessage, body *topOfBookQuote) []Record {
	p.mu.RLock()
	info, ok := p.instruments[body.InstrumentID]
	p.mu.RUnlock()

	if !ok {
		p.mu.Lock()
		ev := p.bufferPendingLocked(body.InstrumentID, "quote", bufferedMsg{
			channelID: channelID,
			seq:       seq,
			reset:     reset,
			sendTS:    sendTS,
			meta:      meta,
			msg:       msg,
		})
		p.mu.Unlock()
		ev.emit()
		return nil
	}

	return applyMeta([]Record{{
		Type:           "quote",
		Timestamp:      nsToTime(body.SourceTimestamp),
		SourceTSNS:     body.SourceTimestamp,
		SendTSNS:       sendTS,
		ChannelID:      channelID,
		SequenceNumber: seq,
		ResetCount:     reset,
		InstrumentID:   instrumentID(body.InstrumentID),
		Symbol:         info.Symbol,
		Fields: map[string]any{
			"send_timestamp_ns": sendTS,
			"source_ts_ns":      body.SourceTimestamp,
			"source_ts_ms":      body.SourceTimestamp / uint64(time.Millisecond),
			"bid_px_raw":        body.BidPrice,
			"bid_sz_raw":        body.BidQty,
			"ask_px_raw":        body.AskPrice,
			"ask_sz_raw":        body.AskQty,
			"bid_n":             body.BidSourceCount,
			"ask_n":             body.AskSourceCount,
			"price_exponent":    info.PriceExponent,
			"qty_exponent":      info.QtyExponent,
			"source_id":         body.SourceID,
			"bid_price":         applyExponent(body.BidPrice, info.PriceExponent),
			"bid_qty":           applyExponentUnsigned(body.BidQty, info.QtyExponent),
			"ask_price":         applyExponent(body.AskPrice, info.PriceExponent),
			"ask_qty":           applyExponentUnsigned(body.AskQty, info.QtyExponent),
			"bid_source_count":  body.BidSourceCount,
			"ask_source_count":  body.AskSourceCount,
			"update_flags":      body.UpdateFlags,
			"snapshot":          msg.Flags&1 == 1,
		},
	}}, meta)
}

func (p *TopOfBookParser) handleTrade(channelID uint8, seq uint64, reset uint8, sendTS uint64, meta PacketMeta, msg *topOfBookAppMessage, body *topOfBookTrade) []Record {
	p.mu.RLock()
	info, ok := p.instruments[body.InstrumentID]
	p.mu.RUnlock()

	if !ok {
		p.mu.Lock()
		ev := p.bufferPendingLocked(body.InstrumentID, "trade", bufferedMsg{
			channelID: channelID,
			seq:       seq,
			reset:     reset,
			sendTS:    sendTS,
			meta:      meta,
			msg:       msg,
		})
		p.mu.Unlock()
		ev.emit()
		return nil
	}

	side := "unknown"
	switch body.AggressorSide {
	case 1:
		side = "buy"
	case 2:
		side = "sell"
	}

	return applyMeta([]Record{{
		Type:           "trade",
		Timestamp:      nsToTime(body.SourceTimestamp),
		SourceTSNS:     body.SourceTimestamp,
		SendTSNS:       sendTS,
		ChannelID:      channelID,
		SequenceNumber: seq,
		ResetCount:     reset,
		InstrumentID:   instrumentID(body.InstrumentID),
		Symbol:         info.Symbol,
		Fields: map[string]any{
			"source_id":         body.SourceID,
			"trade_price":       applyExponent(body.TradePrice, info.PriceExponent),
			"trade_qty":         applyExponentUnsigned(body.TradeQty, info.QtyExponent),
			"aggressor_side":    side,
			"trade_id":          body.TradeID,
			"cumulative_volume": applyExponentUnsigned(body.CumulativeVolume, info.QtyExponent),
			"snapshot":          msg.Flags&1 == 1,
		},
	}}, meta)
}

func (p *TopOfBookParser) handleHeartbeat(channelID uint8, seq uint64, reset uint8, body *topOfBookHeartbeat) []Record {
	return []Record{{
		Type:           "heartbeat",
		Timestamp:      nsToTime(body.Timestamp),
		ChannelID:      channelID,
		SequenceNumber: seq,
		ResetCount:     reset,
	}}
}

func (p *TopOfBookParser) handleChannelReset(channelID uint8, seq uint64, reset uint8, body *topOfBookChannelReset) []Record {
	p.mu.Lock()
	p.instruments = make(map[uint32]*instrumentInfo)
	p.buffer = make(map[uint32]bufferedMsg)
	p.bufferingLogged = make(map[uint32]bool)
	p.bufferFullLogged = false
	p.mu.Unlock()

	return []Record{{
		Type:           "channel_reset",
		Timestamp:      nsToTime(body.Timestamp),
		ChannelID:      channelID,
		SequenceNumber: seq,
		ResetCount:     reset,
	}}
}

func (p *TopOfBookParser) handleEndOfSession(channelID uint8, seq uint64, reset uint8, body *topOfBookEndOfSession) []Record {
	return []Record{{
		Type:           "end_of_session",
		Timestamp:      nsToTime(body.Timestamp),
		ChannelID:      channelID,
		SequenceNumber: seq,
		ResetCount:     reset,
	}}
}

func (p *TopOfBookParser) handleManifestSummary(channelID uint8, seq uint64, reset uint8, body *topOfBookManifestSummary) []Record {
	return []Record{{
		Type:           "manifest_summary",
		Timestamp:      nsToTime(body.Timestamp),
		ChannelID:      channelID,
		SequenceNumber: seq,
		ResetCount:     reset,
		Fields: map[string]any{
			"valid":            body.Valid,
			"manifest_seq":     body.ManifestSeq,
			"instrument_count": body.InstrumentCount,
		},
	}}
}

// bufferPendingLocked stores a pending marketdata message for an unknown
// instrument. If a message for that instrument is already buffered, it is
// overwritten (keeping only the most recent). If the buffer is at capacity
// and this is a new instrument, the message is dropped.
//
// Caller must hold p.mu.
//
// Returns a pendingLogEvent describing what should be logged once the
// lock is released. Callers must emit the log outside the critical
// section to keep slog off the hot path while the mutex is held.
func (p *TopOfBookParser) bufferPendingLocked(instrumentID uint32, msgType string, bm bufferedMsg) pendingLogEvent {
	if _, exists := p.buffer[instrumentID]; exists {
		p.buffer[instrumentID] = bm
		return pendingLogEvent{
			kind:         logBufferReplaced,
			instrumentID: instrumentID,
			msgType:      msgType,
			bufferDepth:  len(p.buffer),
		}
	}
	if len(p.buffer) >= maxBufferedInstruments {
		p.bufferDropped++
		first := !p.bufferFullLogged
		p.bufferFullLogged = true
		return pendingLogEvent{
			kind:         logBufferFull,
			instrumentID: instrumentID,
			msgType:      msgType,
			bufferDepth:  len(p.buffer),
			dropCount:    p.bufferDropped,
			firstTime:    first,
		}
	}
	p.buffer[instrumentID] = bm
	firstTime := !p.bufferingLogged[instrumentID]
	if firstTime {
		p.bufferingLogged[instrumentID] = true
	}
	return pendingLogEvent{
		kind:         logBufferInserted,
		instrumentID: instrumentID,
		msgType:      msgType,
		bufferDepth:  len(p.buffer),
		firstTime:    firstTime,
	}
}

// pendingLogEvent carries data about a buffer-transition event that the
// caller of bufferPendingLocked should log after releasing p.mu.
type pendingLogEvent struct {
	kind         pendingLogKind
	instrumentID uint32
	msgType      string
	bufferDepth  int
	dropCount    uint64
	firstTime    bool
}

type pendingLogKind int

const (
	logBufferInserted pendingLogKind = iota
	logBufferReplaced
	logBufferFull
)

func (e pendingLogEvent) emit() {
	switch e.kind {
	case logBufferInserted:
		if e.firstTime {
			slog.Info("edge: buffering messages, awaiting instrument definition",
				"parser", "topofbook",
				"msg_type", e.msgType,
				"instrument_id", e.instrumentID,
				"buffer_depth", e.bufferDepth)
		} else {
			slog.Debug("edge: buffering message",
				"parser", "topofbook",
				"msg_type", e.msgType,
				"instrument_id", e.instrumentID,
				"buffer_depth", e.bufferDepth)
		}
	case logBufferReplaced:
		slog.Debug("edge: buffered message replaced",
			"parser", "topofbook",
			"msg_type", e.msgType,
			"instrument_id", e.instrumentID,
			"buffer_depth", e.bufferDepth)
	case logBufferFull:
		if e.firstTime {
			slog.Warn("edge: buffer full, dropping message",
				"parser", "topofbook",
				"msg_type", e.msgType,
				"instrument_id", e.instrumentID,
				"buffer_depth", e.bufferDepth,
				"cap", maxBufferedInstruments,
				"total_dropped", e.dropCount)
		} else {
			slog.Debug("edge: buffer full, dropping message",
				"parser", "topofbook",
				"msg_type", e.msgType,
				"instrument_id", e.instrumentID,
				"total_dropped", e.dropCount)
		}
	}
}

func (p *TopOfBookParser) flushBuffer() []Record {
	p.mu.Lock()
	var records []Record
	for instrumentID, bm := range p.buffer {
		recs, err := p.processBufferedMessage(bm)
		if err != nil || recs == nil {
			continue
		}
		records = append(records, recs...)
		delete(p.buffer, instrumentID)
	}
	remaining := len(p.buffer)
	p.mu.Unlock()

	if len(records) > 0 {
		slog.Info("edge: flushed buffered messages",
			"parser", "topofbook",
			"flushed", len(records),
			"remaining", remaining)
	}
	return records
}

// processBufferedMessage processes a buffered message without acquiring locks
// (caller must hold p.mu).
func (p *TopOfBookParser) processBufferedMessage(bm bufferedMsg) ([]Record, error) {
	switch body := bm.msg.Body.(type) {
	case *topOfBookQuote:
		info, ok := p.instruments[body.InstrumentID]
		if !ok {
			return nil, nil
		}
		return applyMeta([]Record{{
			Type:           "quote",
			Timestamp:      nsToTime(body.SourceTimestamp),
			SourceTSNS:     body.SourceTimestamp,
			SendTSNS:       bm.sendTS,
			ChannelID:      bm.channelID,
			SequenceNumber: bm.seq,
			ResetCount:     bm.reset,
			InstrumentID:   instrumentID(body.InstrumentID),
			Symbol:         info.Symbol,
			Fields: map[string]any{
				"send_timestamp_ns": bm.sendTS,
				"source_ts_ns":      body.SourceTimestamp,
				"source_ts_ms":      body.SourceTimestamp / uint64(time.Millisecond),
				"bid_px_raw":        body.BidPrice,
				"bid_sz_raw":        body.BidQty,
				"ask_px_raw":        body.AskPrice,
				"ask_sz_raw":        body.AskQty,
				"bid_n":             body.BidSourceCount,
				"ask_n":             body.AskSourceCount,
				"price_exponent":    info.PriceExponent,
				"qty_exponent":      info.QtyExponent,
				"buffered":          true,
				"source_id":         body.SourceID,
				"bid_price":         applyExponent(body.BidPrice, info.PriceExponent),
				"bid_qty":           applyExponentUnsigned(body.BidQty, info.QtyExponent),
				"ask_price":         applyExponent(body.AskPrice, info.PriceExponent),
				"ask_qty":           applyExponentUnsigned(body.AskQty, info.QtyExponent),
				"bid_source_count":  body.BidSourceCount,
				"ask_source_count":  body.AskSourceCount,
				"update_flags":      body.UpdateFlags,
				"snapshot":          bm.msg.Flags&1 == 1,
			},
		}}, bm.meta), nil
	case *topOfBookTrade:
		info, ok := p.instruments[body.InstrumentID]
		if !ok {
			return nil, nil
		}
		side := "unknown"
		switch body.AggressorSide {
		case 1:
			side = "buy"
		case 2:
			side = "sell"
		}
		return applyMeta([]Record{{
			Type:           "trade",
			Timestamp:      nsToTime(body.SourceTimestamp),
			SourceTSNS:     body.SourceTimestamp,
			SendTSNS:       bm.sendTS,
			ChannelID:      bm.channelID,
			SequenceNumber: bm.seq,
			ResetCount:     bm.reset,
			InstrumentID:   instrumentID(body.InstrumentID),
			Symbol:         info.Symbol,
			Fields: map[string]any{
				"source_id":         body.SourceID,
				"buffered":          true,
				"trade_price":       applyExponent(body.TradePrice, info.PriceExponent),
				"trade_qty":         applyExponentUnsigned(body.TradeQty, info.QtyExponent),
				"aggressor_side":    side,
				"trade_id":          body.TradeID,
				"cumulative_volume": applyExponentUnsigned(body.CumulativeVolume, info.QtyExponent),
				"snapshot":          bm.msg.Flags&1 == 1,
			},
		}}, bm.meta), nil
	default:
		return nil, nil
	}
}

func applyMeta(records []Record, meta PacketMeta) []Record {
	recvTime := meta.RecvTimestamp.UTC()
	recvNS := meta.RecvTimestampNS
	if recvNS == 0 && !recvTime.IsZero() {
		recvNS = uint64(recvTime.UnixNano())
	}
	for i := range records {
		if !recvTime.IsZero() {
			records[i].RecvTimestamp = recvTime
		}
		records[i].RecvTimestampNS = recvNS
		records[i].RecvTSKind = meta.RecvTSKind
		records[i].PublisherSource = meta.PublisherSource
		records[i].MulticastGroup = meta.MulticastGroup
		records[i].Port = meta.Port
		records[i].Channel = meta.Channel
	}
	return records
}

// trimNull removes trailing null bytes from a fixed-size ASCII string.
func trimNull(s string) string {
	return strings.TrimRight(s, "\x00")
}

// nsToTime converts nanoseconds since Unix epoch to time.Time.
func nsToTime(ns uint64) time.Time {
	return time.Unix(0, int64(ns)).UTC()
}

// maxExponent is the largest exponent we accept. Financial instruments
// use small exponents (typically -8 to +2). Anything outside [-18, 18]
// is almost certainly garbage and would produce unreasonable float values.
const maxExponent = 18

// applyExponent converts a raw signed integer with an implied decimal exponent
// to a float64. For example, raw=6743250 with exponent=-2 yields 67432.50.
// Returns 0 if the exponent is out of the reasonable range or the result
// would be Inf or NaN.
func applyExponent(raw int64, exp int8) float64 {
	if exp > maxExponent || exp < -maxExponent {
		return 0
	}
	v := float64(raw) * math.Pow(10, float64(exp))
	if math.IsInf(v, 0) || math.IsNaN(v) {
		return 0
	}
	return v
}

// applyExponentUnsigned is the unsigned variant of applyExponent.
func applyExponentUnsigned(raw uint64, exp int8) float64 {
	if exp > maxExponent || exp < -maxExponent {
		return 0
	}
	v := float64(raw) * math.Pow(10, float64(exp))
	if math.IsInf(v, 0) || math.IsNaN(v) {
		return 0
	}
	return v
}
