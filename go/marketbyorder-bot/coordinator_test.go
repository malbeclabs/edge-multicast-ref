package main

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

// collectShards builds n shards whose inboxes we drain into a slice for assertions.
func newCoordWithCapture(n int) (*Coordinator, []chan shardMsg) {
	metrics := stubMetrics()
	shards := make([]*Shard, n)
	inboxes := make([]chan shardMsg, n)
	for i := 0; i < n; i++ {
		s := NewShard(i, n, NewEventsWriter(nil), nil, metrics)
		shards[i] = s
		inboxes[i] = s.inbox
	}
	return NewCoordinator(context.Background(), shards, NewEventsWriter(nil), metrics), inboxes
}

func TestCoordinator_RoutesInstrumentRecordByMod(t *testing.T) {
	c, inboxes := newCoordWithCapture(4)
	rec := Record{Type: "order_add", ChannelID: 0, InstrumentID: instrumentID(6), ResetCount: 1,
		Timestamp: time.Unix(1700000000, 0), Fields: map[string]any{}}
	c.Dispatch(rec)
	// 6 % 4 == 2
	select {
	case m := <-inboxes[2]:
		if m.kind != msgRecord || m.rec.instrument() != 6 {
			t.Fatalf("wrong msg on shard 2: %+v", m)
		}
	case <-time.After(time.Second):
		t.Fatal("expected record on shard 2")
	}
	for i, in := range inboxes {
		if i == 2 {
			continue
		}
		select {
		case m := <-in:
			t.Fatalf("unexpected msg on shard %d: %+v", i, m)
		default:
		}
	}
}

func TestCoordinator_SnapshotOrderFollowsBeginRoute(t *testing.T) {
	c, inboxes := newCoordWithCapture(4)
	begin := Record{Type: "snapshot_begin", ChannelID: 0, InstrumentID: instrumentID(9), ResetCount: 1,
		Timestamp: time.Unix(1700000000, 0), Fields: map[string]any{"snapshot_id": float64(42)}}
	c.Dispatch(begin) // 9 % 4 == 1
	order := Record{Type: "snapshot_order", ChannelID: 0, ResetCount: 1,
		Timestamp: time.Unix(1700000000, 0), Fields: map[string]any{"snapshot_id": float64(42)}}
	c.Dispatch(order)

	// begin + order both land on shard 1, in order.
	m1 := <-inboxes[1]
	if m1.rec.Type != "snapshot_begin" {
		t.Fatalf("shard1 first msg: %s", m1.rec.Type)
	}
	m2 := <-inboxes[1]
	if m2.rec.Type != "snapshot_order" {
		t.Fatalf("shard1 second msg: %s", m2.rec.Type)
	}
}

func TestCoordinator_SnapshotOrderNoRouteDropsAndCounts(t *testing.T) {
	c, _ := newCoordWithCapture(2)
	order := Record{Type: "snapshot_order", ChannelID: 0, ResetCount: 1,
		Timestamp: time.Unix(1700000000, 0), Fields: map[string]any{"snapshot_id": float64(7)}}
	c.Dispatch(order)
	if got := testCounter(t, c.metrics.SnapshotOrderDroppedTotal); got != 1 {
		t.Errorf("snapshot_order_dropped_total = %v, want 1", got)
	}
}

func TestCoordinator_ResetBarrierWipesShardsThenRoutesHeldRecord(t *testing.T) {
	metrics := stubMetrics()
	n := 3
	shards := make([]*Shard, n)
	for i := 0; i < n; i++ {
		s := NewShard(i, n, NewEventsWriter(nil), nil, metrics)
		s.sw = NewSnapshotWriter(nil, 5, 50, metrics, 0, func(id uint32, fn func(*Instrument)) {
			s.mu.Lock()
			defer s.mu.Unlock()
			fn(s.instruments[instKey{0, id}])
		})
		shards[i] = s
	}
	ctx, cancel := context.WithCancel(context.Background())
	c := NewCoordinator(ctx, shards, NewEventsWriter(nil), metrics)
	defer cancel()
	for _, s := range shards {
		go s.sw.Run(ctx)
		go s.Run(ctx)
	}

	// Era 1: define instrument 3 (3 % 3 == 0).
	c.Dispatch(Record{Type: "instrument_definition", ChannelID: 0, InstrumentID: instrumentID(3), ResetCount: 1,
		Timestamp: time.Unix(1700000000, 0), Fields: map[string]any{
			"symbol": "A", "price_exponent": float64(-2), "qty_exponent": float64(-8)}})
	time.Sleep(50 * time.Millisecond)

	// Era 2: reset_count bump on a new instrument_definition (the held first new-era datagram).
	c.Dispatch(Record{Type: "instrument_definition", ChannelID: 0, InstrumentID: instrumentID(5), ResetCount: 2,
		Timestamp: time.Unix(1700000000, 0), Fields: map[string]any{
			"symbol": "B", "price_exponent": float64(-2), "qty_exponent": float64(-8)}})
	time.Sleep(50 * time.Millisecond)

	shards[0].mu.Lock()
	_, oldGone := shards[0].instruments[instKey{0, 3}]
	shards[0].mu.Unlock()
	if oldGone {
		t.Error("old-era instrument 3 should have been wiped by reset barrier")
	}
	shards[2].mu.Lock()
	_, newHere := shards[2].instruments[instKey{0, 5}] // 5 % 3 == 2
	shards[2].mu.Unlock()
	if !newHere {
		t.Error("held first new-era record (instrument 5) not applied to shard 2")
	}
	if c.resetCount[0] != 2 {
		t.Errorf("coordinator resetCount[0] = %d, want 2", c.resetCount[0])
	}
	if got := testCounter(t, metrics.ChannelResetsTotal); got != 1 {
		t.Errorf("channel_resets_total = %v, want 1", got)
	}
}

// This test is deterministic (no sleeps-as-assertions): with shards PAUSED
// (Run not started), a correct fence blocks on shard acks; the stub returns
// immediately. We assert "blocked while paused" then "unblocks once shards run".
func TestCoordinator_FenceBlocksUntilShardsDrain(t *testing.T) {
	metrics := stubMetrics()
	n := 3
	shards := make([]*Shard, n)
	for i := 0; i < n; i++ {
		s := NewShard(i, n, NewEventsWriter(nil), nil, metrics)
		s.sw = NewSnapshotWriter(nil, 5, 50, metrics, 0, func(s *Shard) func(uint32, func(*Instrument)) {
			return func(id uint32, fn func(*Instrument)) {
				s.mu.Lock()
				defer s.mu.Unlock()
				fn(s.instruments[instKey{0, id}])
			}
		}(s))
		shards[i] = s
	}
	ctx, cancel := context.WithCancel(context.Background())
	c := NewCoordinator(ctx, shards, NewEventsWriter(nil), metrics)
	defer cancel()
	// SnapshotWriters can run; shard.Run is intentionally NOT started yet.
	for _, s := range shards {
		go s.sw.Run(ctx)
	}

	// Pre-load instrument records into shard inboxes (buffered, won't block).
	for id := uint32(1); id <= 9; id++ {
		c.Dispatch(Record{Type: "instrument_definition", ChannelID: 0, InstrumentID: instrumentID(id), ResetCount: 1,
			Timestamp: time.Unix(1700000000, 0), Fields: map[string]any{
				"symbol": "S", "price_exponent": float64(-2), "qty_exponent": float64(-8)}})
	}

	done := make(chan struct{})
	go func() {
		c.Dispatch(Record{Type: "end_of_session", ChannelID: 0, ResetCount: 1,
			Timestamp: time.Unix(1700000000, 0), Fields: map[string]any{}})
		close(done)
	}()

	// While shards are paused a correct fence MUST still be blocked on acks.
	// The stub runFence writes immediately and returns -> done closes here -> FAIL.
	select {
	case <-done:
		t.Fatal("fence returned while shards were paused: it did not drain/ack")
	case <-time.After(200 * time.Millisecond):
	}

	// Start the shards; they drain FIFO (9 records then the fence marker) and ack.
	for _, s := range shards {
		go s.Run(ctx)
	}
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("fence did not return after shards started draining")
	}
	for i, s := range shards {
		if len(s.inbox) != 0 {
			t.Errorf("shard %d inbox not drained after fence: %d", i, len(s.inbox))
		}
	}
}

func TestCoordinator_HeartbeatNotFenced(t *testing.T) {
	c, inboxes := newCoordWithCapture(2)
	c.Dispatch(Record{Type: "heartbeat", ChannelID: 0, ResetCount: 1,
		Timestamp: time.Unix(1700000000, 0), Fields: map[string]any{}})
	for i, in := range inboxes {
		select {
		case m := <-in:
			t.Fatalf("heartbeat must not reach shard %d: %+v", i, m)
		default:
		}
	}
}

func TestCoordinator_ResetBarrierHandlesChannelScopedFirstDatagram(t *testing.T) {
	metrics := stubMetrics()
	n := 2
	shards := make([]*Shard, n)
	for i := 0; i < n; i++ {
		s := NewShard(i, n, NewEventsWriter(nil), nil, metrics)
		s.sw = NewSnapshotWriter(nil, 5, 50, metrics, 0, func(id uint32, fn func(*Instrument)) {
			s.mu.Lock()
			defer s.mu.Unlock()
			fn(s.instruments[instKey{0, id}])
		})
		shards[i] = s
	}
	ctx, cancel := context.WithCancel(context.Background())
	c := NewCoordinator(ctx, shards, NewEventsWriter(nil), metrics)
	defer cancel()
	for _, s := range shards {
		go s.sw.Run(ctx)
		go s.Run(ctx)
	}
	c.Dispatch(Record{Type: "heartbeat", ChannelID: 0, ResetCount: 1,
		Timestamp: time.Unix(1700000000, 0), Fields: map[string]any{}})
	// First new-era datagram is channel-scoped (manifest_summary) — must not panic / not hash.
	c.Dispatch(Record{Type: "manifest_summary", ChannelID: 0, ResetCount: 2,
		Timestamp: time.Unix(1700000000, 0), Fields: map[string]any{
			"manifest_seq": float64(1), "valid": float64(1), "instrument_count": float64(0)}})
	if c.resetCount[0] != 2 {
		t.Errorf("resetCount[0] = %d, want 2", c.resetCount[0])
	}
}

// Closes the shutdown-during-reset hazard: if ctx is cancelled mid-barrier
// (shards/SnapshotWriters already exiting), the coordinator must abandon the
// barrier instead of hanging forever on the ack-wait.
func TestCoordinator_ResetBarrierEscapesOnCtxCancel(t *testing.T) {
	metrics := stubMetrics()
	n := 2
	shards := make([]*Shard, n)
	for i := 0; i < n; i++ {
		s := NewShard(i, n, NewEventsWriter(nil), nil, metrics)
		shards[i] = s
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := NewCoordinator(ctx, shards, NewEventsWriter(nil), metrics)
	// Prime the barrier predicate. Do NOT start shard.Run, so no acks can arrive.
	c.resetCount[0] = 1

	dispatchDone := make(chan struct{})
	go func() {
		c.Dispatch(Record{Type: "heartbeat", ChannelID: 0, ResetCount: 2,
			Timestamp: time.Unix(1700000000, 0), Fields: map[string]any{}})
		close(dispatchDone)
	}()

	// Barrier must be blocked (no shards draining).
	select {
	case <-dispatchDone:
		t.Fatal("Dispatch returned without acks — barrier did not actually block")
	case <-time.After(100 * time.Millisecond):
	}

	cancel()
	select {
	case <-dispatchDone:
	case <-time.After(2 * time.Second):
		t.Fatal("coordinator barrier hung after ctx cancel")
	}
}

// Closes the same hazard for the fence path.
func TestCoordinator_FenceEscapesOnCtxCancel(t *testing.T) {
	metrics := stubMetrics()
	n := 2
	shards := make([]*Shard, n)
	for i := 0; i < n; i++ {
		s := NewShard(i, n, NewEventsWriter(nil), nil, metrics)
		shards[i] = s
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := NewCoordinator(ctx, shards, NewEventsWriter(nil), metrics)

	dispatchDone := make(chan struct{})
	go func() {
		c.Dispatch(Record{Type: "end_of_session", ChannelID: 0, ResetCount: 1,
			Timestamp: time.Unix(1700000000, 0), Fields: map[string]any{}})
		close(dispatchDone)
	}()
	select {
	case <-dispatchDone:
		t.Fatal("Dispatch returned before ctx cancelled — fence did not block")
	case <-time.After(100 * time.Millisecond):
	}
	cancel()
	select {
	case <-dispatchDone:
	case <-time.After(2 * time.Second):
		t.Fatal("coordinator fence hung after ctx cancel")
	}
}

// newCoordWithShards is newCoordWithCapture's sibling, returning the shards
// themselves so a test can assert on the state a barrier did or did not wipe.
func newCoordWithShards(n int) (*Coordinator, []*Shard) {
	metrics := stubMetrics()
	shards := make([]*Shard, n)
	for i := 0; i < n; i++ {
		shards[i] = NewShard(i, n, NewEventsWriter(nil), nil, metrics)
	}
	return NewCoordinator(context.Background(), shards, NewEventsWriter(nil), metrics), shards
}

// countResetBarriers dispatches recs and reports how many reset barriers fired,
// acking each one so a barrier that does fire cannot wedge the ack wait, and
// applying the wipe the barrier orders so shard state reflects it.
func countResetBarriers(t *testing.T, c *Coordinator, shards []*Shard, recs []Record) int {
	t.Helper()
	var n int64
	done := make(chan struct{})
	stop := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
			}
			for i := range shards {
				select {
				case m := <-shards[i].inbox:
					if m.kind == msgReset {
						atomic.AddInt64(&n, 1)
						shards[i].resetChannel(m.ch)
						m.ack <- i
					}
				default:
				}
			}
		}
	}()
	for _, r := range recs {
		c.Dispatch(r)
	}
	close(stop)
	<-done
	return int(atomic.LoadInt64(&n))
}

// A group can carry two redundant publishers interleaved on the same ports,
// distinguished only by channel_id. Reset Count is per publisher and is stable
// while neither is resetting, so the differing values must NOT be read as a
// reset.
func TestDispatch_InterleavedChannelsWithDistinctResetCountsRunNoBarrier(t *testing.T) {
	c, shards := newCoordWithShards(2)

	var recs []Record
	for i := 0; i < 8; i++ {
		a := Record{Type: "trade", Port: "mktdata", ChannelID: 10, InstrumentID: instrumentID(2),
			ResetCount: 200, Fields: map[string]any{}}
		b := Record{Type: "trade", Port: "mktdata", ChannelID: 110, InstrumentID: instrumentID(2),
			ResetCount: 194, Fields: map[string]any{}}
		recs = append(recs, a, b)
	}

	if got := countResetBarriers(t, c, shards, recs); got != 0 {
		t.Errorf("interleaving two steady channels ran %d reset barriers, want 0", got)
	}
}

// A genuine Reset Count change on one channel must still run a barrier, and must
// leave the other channel's instruments, refdata and snapshot contexts intact.
func TestDispatch_ResetOnOneChannelSparesTheOther(t *testing.T) {
	c, shards := newCoordWithShards(1)
	s := shards[0]

	keep := instKey{ch: 110, id: 2}
	wipe := instKey{ch: 10, id: 2}
	s.instruments[keep] = NewInstrument(2, "KEEP", -2, -8)
	s.instruments[wipe] = NewInstrument(2, "WIPE", -2, -8)
	s.refdata[keep] = InstrumentDef{Symbol: "KEEP"}
	s.refdata[wipe] = InstrumentDef{Symbol: "WIPE"}
	s.snapCtx[keep] = SnapshotContext{}
	s.snapCtx[wipe] = SnapshotContext{}
	s.open[110] = openGroup{inst: keep, snapID: 1}
	s.open[10] = openGroup{inst: wipe, snapID: 1}

	steady := Record{Type: "trade", Port: "mktdata", ChannelID: 10, InstrumentID: instrumentID(2),
		ResetCount: 200, Fields: map[string]any{}}
	bumped := Record{Type: "trade", Port: "mktdata", ChannelID: 10, InstrumentID: instrumentID(2),
		ResetCount: 201, Fields: map[string]any{}}

	if got := countResetBarriers(t, c, shards, []Record{steady, bumped}); got != 1 {
		t.Fatalf("a real Reset Count change ran %d barriers, want 1", got)
	}
	if _, ok := s.instruments[keep]; !ok {
		t.Error("channel 110 instrument was wiped by a channel 10 reset")
	}
	if _, ok := s.refdata[keep]; !ok {
		t.Error("channel 110 refdata was wiped by a channel 10 reset")
	}
	if _, ok := s.snapCtx[keep]; !ok {
		t.Error("channel 110 snapshot context was wiped by a channel 10 reset")
	}
	if _, ok := s.open[110]; !ok {
		t.Error("channel 110 open snapshot group was wiped by a channel 10 reset")
	}
	if _, ok := s.instruments[wipe]; ok {
		t.Error("channel 10 instrument survived its own channel's reset")
	}
	if _, ok := s.snapCtx[wipe]; ok {
		t.Error("channel 10 snapshot context survived its own channel's reset")
	}
	if _, ok := s.open[10]; ok {
		t.Error("channel 10 open snapshot group survived its own channel's reset")
	}
}

// Two sequential, complete snapshot groups sharing a Snapshot ID — the ordinary
// case, since the id advances once per instrument per cycle — reach the shards
// that own them, and each instrument commits its own book from its own orders.
//
// This guards the route, not the association: the two groups land on different
// shards and each shard holds only its own instrument, so it passes however the
// shard picks the instrument. The association is guarded in shard_test.go. What
// this pins down is that the route stays keyed (channel, snapshot_id) because it
// only has to survive from a SnapshotBegin to its own SnapshotEnd: publishers
// MUST NOT interleave groups, so the group that claimed an id last is the group
// whose orders follow, and an order with no route is dropped and counted rather
// than guessed at.
func TestDispatch_SequentialGroupsSharingSnapshotIDEachCommitsItsOwnBook(t *testing.T) {
	c, shards := newCoordWithShards(2)
	const snapID = 7

	for _, rec := range []Record{
		snapshotBeginRec(0, 4, snapID, 1, 1000, 10),
		snapshotOrderRec(0, snapID, 41, 0, 100, 5),
		snapshotEndRec(0, 4, snapID, 1000),
		snapshotBeginRec(0, 5, snapID, 1, 2000, 20),
		snapshotOrderRec(0, snapID, 51, 0, 200, 6),
		snapshotEndRec(0, 5, snapID, 2000),
	} {
		c.Dispatch(rec)
	}

	drain := func(s *Shard) {
		for {
			select {
			case m := <-s.inbox:
				s.handle(*m.rec)
			default:
				return
			}
		}
	}
	for _, s := range shards {
		drain(s)
	}

	// 4 % 2 == 0, 5 % 2 == 1.
	for shardIdx, instID := range []uint32{4, 5} {
		inst, ok := shards[shardIdx].instruments[instKey{0, instID}]
		if !ok {
			t.Fatalf("shard %d does not hold instrument %d", shardIdx, instID)
		}
		if inst.Status != StatusReady {
			t.Errorf("instrument %d status %v, want ready", instID, inst.Status)
		}
		if len(inst.Bids) != 1 {
			t.Errorf("instrument %d committed %d bids, want its own group's 1", instID, len(inst.Bids))
		}
	}
	if got := shards[0].instruments[instKey{0, 4}].Bids[41]; got == nil {
		t.Error("instrument 4 committed an order that is not its own")
	}
	if got := shards[1].instruments[instKey{0, 5}].Bids[51]; got == nil {
		t.Error("instrument 5 committed an order that is not its own")
	}
	if got := testCounter(t, c.metrics.SnapshotOrderDroppedTotal); got != 0 {
		t.Errorf("snapshot_order_dropped_total = %v for two complete groups, want 0", got)
	}
}

// A SnapshotEnd delayed behind the next group's SnapshotBegin at the same
// Snapshot ID must not release that group's route. Ids are monotonic per
// instrument, so the group that claims an id after another instrument used it
// belongs to a different instrument, and the late end names the instrument it
// closes: the route it would delete is no longer its own. Deleting it anyway
// leaves the live group's remaining orders with no route, so every one of them
// is dropped and the instrument loses the recovery cycle it is in the middle of.
func TestDispatch_DelayedSnapshotEndLeavesTheLiveGroupsRoute(t *testing.T) {
	c, shards := newCoordWithShards(2)
	const snapID = 7

	for _, rec := range []Record{
		// Instrument 4 opens id 7 and its one order arrives.
		snapshotBeginRec(0, 4, snapID, 1, 1000, 10),
		snapshotOrderRec(0, snapID, 41, 0, 100, 5),
		// Instrument 5 opens id 7 next, claiming the same route key.
		snapshotBeginRec(0, 5, snapID, 2, 2000, 20),
		// Instrument 4's end arrives now, behind instrument 5's begin.
		snapshotEndRec(0, 4, snapID, 1000),
		// Instrument 5's orders still have to reach instrument 5.
		snapshotOrderRec(0, snapID, 51, 0, 200, 6),
		snapshotOrderRec(0, snapID, 52, 1, 201, 7),
		snapshotEndRec(0, 5, snapID, 2000),
	} {
		c.Dispatch(rec)
	}

	for _, s := range shards {
		for drained := false; !drained; {
			select {
			case m := <-s.inbox:
				s.handle(*m.rec)
			default:
				drained = true
			}
		}
	}

	// 5 % 2 == 1.
	inst, ok := shards[1].instruments[instKey{0, 5}]
	if !ok {
		t.Fatal("shard 1 does not hold instrument 5")
	}
	if inst.Status != StatusReady {
		t.Fatalf("instrument 5 status %v, want ready: the delayed end took its route", inst.Status)
	}
	if len(inst.Bids) != 1 || len(inst.Asks) != 1 {
		t.Fatalf("instrument 5 committed %d bids / %d asks, want its own group's 1 and 1",
			len(inst.Bids), len(inst.Asks))
	}
	if inst.Bids[51] == nil || inst.Asks[52] == nil {
		t.Error("instrument 5 committed a book that is not its own group's orders")
	}

	// The group whose end was delayed still commits its own book.
	if a, ok := shards[0].instruments[instKey{0, 4}]; !ok {
		t.Error("shard 0 does not hold instrument 4")
	} else if a.Status != StatusReady || len(a.Bids) != 1 || a.Bids[41] == nil {
		t.Errorf("instrument 4 = status %v, %d bids, want ready with its own order 41",
			a.Status, len(a.Bids))
	}

	if got := testCounter(t, c.metrics.SnapshotOrderDroppedTotal); got != 0 {
		t.Errorf("snapshot_order_dropped_total = %v, want 0: the live group's orders lost their route", got)
	}
	if got := testCounterVec(t, c.metrics.SnapshotDiscardedTotal, "mismatch"); got != 0 {
		t.Errorf("snapshot_discarded_total{reason=\"mismatch\"} = %v, want 0", got)
	}
	if got := len(c.open); got != 0 {
		t.Errorf("the live group's own end left %d routes in place, want 0", got)
	}
}

// drainShards applies everything queued on each shard's inbox, in FIFO order,
// the way Shard.Run would.
func drainShards(shards []*Shard) {
	for _, s := range shards {
		for drained := false; !drained; {
			select {
			case m := <-s.inbox:
				switch m.kind {
				case msgRecord:
					s.handle(*m.rec)
				case msgClearShadows:
					s.clearShadows()
				}
			default:
				drained = true
			}
		}
	}
}

// snapInstDefRec builds an instrument_definition carrying the same Reset Count
// as the snapshot record builders, so a test can mix the two without tripping
// the reset barrier.
func snapInstDefRec(ch uint8, instID uint32, symbol string) Record {
	return Record{
		Type: "instrument_definition", ChannelID: ch, InstrumentID: instrumentID(instID),
		Fields: map[string]any{
			"symbol": symbol, "price_exponent": float64(-2), "qty_exponent": float64(-8),
		},
	}
}

// A parser socket drop must not leave the open snapshot group behind. The
// reader resumes after reconnecting with no other signal, and a socket-only
// drop leaves Reset Count untouched, so the reset barrier does not cover it.
//
// Without OnDisconnect the coordinator still names the group that was in flight
// when the socket died. The first snapshot_order after the reconnect carries no
// instrument_id and its own snapshot_begin was lost in the outage, so it is
// routed to that stale group's shard and filed into that instrument's shadow:
// instrument 4's shadow absorbs two of instrument 6's orders, reaches the
// total_orders instrument 4 declared, and commits a book of another
// instrument's orders with nothing dropped and nothing discarded.
func TestDispatch_ReconnectDoesNotFileAnotherInstrumentsOrdersIntoTheOpenShadow(t *testing.T) {
	c, shards := newCoordWithShards(2)
	s := shards[0] // 4 % 2 == 0 and 6 % 2 == 0: one shard holds both instruments

	for _, rec := range []Record{
		snapInstDefRec(0, 4, "INST-4"),
		snapInstDefRec(0, 6, "INST-6"),
		// Instrument 4 opens a two-order group at its own id 7.
		snapshotBeginRec(0, 4, 7, 2, 1000, 10),
	} {
		c.Dispatch(rec)
	}
	drainShards(shards)

	// The socket drops here, taking instrument 4's own two orders and
	// instrument 6's snapshot_begin with it.
	c.OnDisconnect()
	drainShards(shards)

	for _, rec := range []Record{
		// Instrument 6's group resumes mid-flight, at its own id 7.
		snapshotOrderRec(0, 7, 61, 0, 600, 6),
		snapshotOrderRec(0, 7, 62, 1, 601, 7),
		// The snapshot port re-sends instrument 4's end for the group the
		// outage interrupted.
		snapshotEndRec(0, 4, 7, 1000),
	} {
		c.Dispatch(rec)
	}
	drainShards(shards)

	inst, ok := s.instruments[instKey{0, 4}]
	if !ok {
		t.Fatal("shard 0 does not hold instrument 4")
	}
	if inst.Bids[61] != nil || inst.Asks[62] != nil {
		t.Errorf("instrument 4 took instrument 6's orders into its book: %d bids / %d asks",
			len(inst.Bids), len(inst.Asks))
	}
	if inst.Status == StatusReady {
		t.Error("instrument 4 went ready on a book it never received")
	}
	if got := testCounter(t, c.metrics.SnapshotOrderDroppedTotal); got != 2 {
		t.Errorf("snapshot_order_dropped_total = %v, want 2: the reconnect ended the group "+
			"those orders would have been filed into", got)
	}
}

// OnDisconnect clears the coordinator's open groups and tells every shard to
// abandon the groups it had in flight, so an order arriving before the next
// snapshot_begin is discarded rather than misfiled.
func TestOnDisconnect_ClearsTheOpenGroupAndTellsEveryShard(t *testing.T) {
	c, shards := newCoordWithShards(2)

	c.Dispatch(snapshotBeginRec(0, 7, 3, 1, 1000, 10)) // 7 % 2 == 1
	if len(c.open) == 0 {
		t.Fatal("setup: a group should be open")
	}
	drainShards(shards)

	c.OnDisconnect()

	if len(c.open) != 0 {
		t.Errorf("the open group must not survive a disconnect: %+v", c.open)
	}
	for i, s := range shards {
		var sawClear bool
		for drained := false; !drained; {
			select {
			case m := <-s.inbox:
				if m.kind == msgClearShadows {
					sawClear = true
					s.clearShadows()
				}
			default:
				drained = true
			}
		}
		if !sawClear {
			t.Errorf("shard %d was not told to clear its in-flight groups", i)
		}
	}

	// An order arriving before the next begin is now discarded, not misrouted.
	c.Dispatch(snapshotOrderRec(0, 3, 31, 0, 300, 3))
	for i, s := range shards {
		select {
		case m := <-s.inbox:
			t.Errorf("shard %d received an orphaned order: %+v", i, m.rec)
		default:
		}
	}
	if got := testCounter(t, c.metrics.SnapshotOrderDroppedTotal); got != 1 {
		t.Errorf("snapshot_order_dropped_total = %v, want 1", got)
	}
}

// Snapshot routing is one open group per channel, never one entry per
// Snapshot ID. Ids are monotonic per (channel_id, instrument_id), so a map
// keyed by id gains an entry on every snapshot_begin and gives it back only to
// a matching end: each lost SnapshotEnd leaves its key behind for good, since
// the next cycle writes a different key and nothing ever overwrites the dead
// one, and only a Reset Count barrier clears the accumulation.
func TestDispatch_LostSnapshotEndsLeaveOneOpenGroupPerChannel(t *testing.T) {
	c, shards := newCoordWithShards(2)

	const lost = 5000
	for i := uint32(0); i < lost; i++ {
		// A fresh cycle at a fresh id, every one of them losing its end.
		c.Dispatch(snapshotBeginRec(0, 4, 7+i, 1, uint64(1000+i), 10))
		drainShards(shards)
	}
	if got := len(c.open); got != 1 {
		t.Errorf("%d lost snapshot ends left %d open groups, want 1 per channel", lost, got)
	}

	// A second channel is a second entry, and still one per channel.
	c.Dispatch(snapshotBeginRec(1, 5, 7, 1, 1000, 10))
	drainShards(shards)
	if got := len(c.open); got != 2 {
		t.Errorf("two channels left %d open groups, want 2", got)
	}
}

// An order left over from a group the channel has since replaced must be
// dropped and counted, not routed by the id its own group used. Keyed by
// Snapshot ID the replaced group's route outlives it, so the late order is
// handed back to the shard that still holds that instrument's open group and is
// filed into its shadow — orders of one instrument counted toward another's
// total_orders.
func TestDispatch_OrderOfAReplacedGroupIsDroppedNotRoutedByItsOldID(t *testing.T) {
	c, shards := newCoordWithShards(2)

	for _, rec := range []Record{
		snapInstDefRec(0, 4, "INST-4"),
		snapInstDefRec(0, 5, "INST-5"),
		// Instrument 4 opens id 7 on shard 0 and loses its end.
		snapshotBeginRec(0, 4, 7, 2, 1000, 10),
		// Instrument 5 opens id 8 on shard 1, replacing the channel's group.
		snapshotBeginRec(0, 5, 8, 1, 2000, 20),
		// An order of the replaced id-7 group arrives late.
		snapshotOrderRec(0, 7, 41, 0, 100, 5),
	} {
		c.Dispatch(rec)
	}
	drainShards(shards)

	shadow := shards[0].instruments[instKey{0, 4}].OpenSnapshot
	if shadow == nil {
		t.Fatal("setup: instrument 4's shadow should still be open")
	}
	if shadow.ReceivedOrders != 0 || shadow.Bids[41] != nil {
		t.Errorf("the replaced group's shadow absorbed %d late orders, want 0", shadow.ReceivedOrders)
	}
	if got := testCounter(t, c.metrics.SnapshotOrderDroppedTotal); got != 1 {
		t.Errorf("snapshot_order_dropped_total = %v, want 1 for an order no open group can place", got)
	}
}

func TestCoordinator_RoutesOrderReduceByMod(t *testing.T) {
	c, inboxes := newCoordWithCapture(4)
	c.Dispatch(Record{Type: "order_reduce", ChannelID: 0, InstrumentID: instrumentID(7), ResetCount: 1,
		Timestamp: time.Unix(1700000000, 0), Fields: map[string]any{}})
	// 7 % 4 == 3
	select {
	case m := <-inboxes[3]:
		if m.kind != msgRecord || m.rec.Type != "order_reduce" {
			t.Fatalf("wrong msg on shard 3: %+v", m)
		}
	case <-time.After(time.Second):
		t.Fatal("expected order_reduce on shard 3")
	}
}
