package kistape

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mgh3326/fillwire/internal/gokis/kis/ws"
	"github.com/mgh3326/fillwire/internal/recording"
)

func TestContinuityRestartAppendsAttachBeforeBook(t *testing.T) {
	dir := t.TempDir()
	for attempt := 0; attempt < 2; attempt++ {
		at := day1.Add(time.Duration(attempt) * time.Minute)
		sink, err := recording.NewSink(dir, StreamBook, StreamTrade)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { sink.Close() })
		lane, err := New(Config{
			Targets: []Target{{Market: MarketKR, Venue: "KRX", Symbol: "005930"}},
			Slots:   sharedBudget(t, 40, "fills"), Session: "live",
			Sink: sink, Now: func() time.Time { return at }, Buffer: 1,
		})
		if err != nil {
			t.Fatal(err)
		}
		lane.Attach(context.Background(), &fakeSession{})
		lane.Handle(ws.Event{TR: TRKRBook, Raw: krBookFrame(t, "005930", "093015"), ReceivedAt: at})
		lane.Close()
		if err := sink.Close(); err != nil {
			t.Fatal(err)
		}
	}
	lines := readDayFile(t, dir, StreamBook, day1.Format(time.DateOnly), MarketKR)
	if len(lines) != 4 {
		t.Fatalf("lines = %+v", lines)
	}
	for i := 0; i < len(lines); i += 2 {
		marker := lines[i]
		if marker.Kind != "resync" || marker.Reason != "attach" || marker.Symbol != "005930" ||
			marker.Venue != "KRX" || marker.Market != MarketKR || lines[i+1].Kind != "book" {
			t.Fatalf("rows %d and %d = %+v, %+v", i, i+1, marker, lines[i+1])
		}
	}
}

func TestContinuityDropBurstDrainsToOneGap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		targets := []Target{{Market: MarketKR, Venue: "KRX", Symbol: "005930"},
			{Market: MarketKR, Venue: "KRX", Symbol: "000660"}}
		lane, _, dir := newLane(t, targets, sharedBudget(t, 40, "fills"), func() time.Time { return day1 })
		lane.cfg.Buffer = 1
		lane.Attach(context.Background(), &fakeSession{})
		defer lane.Close()
		synctest.Wait()

		// Block the writer at the first book by making its new partition
		// unwritable. The second book fills the queue and the next three drop.
		next := day2.Format(time.DateOnly)
		block := filepath.Join(dir, StreamBook, next)
		if err := os.WriteFile(block, nil, 0600); err != nil {
			t.Fatal(err)
		}
		send := func(symbol string, at time.Time) {
			lane.Handle(ws.Event{TR: TRKRBook, Raw: krBookFrame(t, symbol, "093015"), ReceivedAt: at})
		}
		send("005930", day2)
		synctest.Wait()
		send("005930", day2.Add(time.Nanosecond))
		first, last := day2.Add(2*time.Nanosecond), day2.Add(4*time.Nanosecond)
		send("005930", first)
		send("000660", last)
		send("005930", day2.Add(3*time.Nanosecond))
		if got := lane.Stats().Dropped; got != 3 {
			t.Fatalf("dropped = %d", got)
		}
		if err := os.Remove(block); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		// The writer must emit the gap without another frame or shutdown.
		lines := readDayFile(t, dir, StreamBook, next, MarketKR)
		if len(lines) != 3 || lines[0].Kind != "book" || lines[1].Kind != "book" {
			t.Fatalf("lines = %+v", lines)
		}
		gap := lines[2]
		if gap.Kind != "gap" || gap.Reason != "queue_drop" || gap.Venue != "KRX" ||
			gap.DroppedRows != 3 || !reflect.DeepEqual(gap.Symbols, []string{"000660", "005930"}) ||
			gap.FirstDroppedReceiptNS == nil || *gap.FirstDroppedReceiptNS != first.UnixNano() ||
			gap.LastDroppedReceiptNS == nil || *gap.LastDroppedReceiptNS != last.UnixNano() {
			t.Fatalf("gap = %+v", gap)
		}
	})
}

func TestContinuityHeartbeatCadenceAndWriterStall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		at := day2.Truncate(24 * time.Hour).Add(-12 * time.Second)
		now := func() time.Time { return at.Add(time.Since(start)) }
		targets := []Target{{Market: MarketKR, Venue: "KRX", Symbol: "005930"}}
		lane, _, dir := newLane(t, targets, sharedBudget(t, 40, "fills"), now)
		lane.Attach(context.Background(), &fakeSession{})
		defer lane.Close()
		synctest.Wait()

		time.Sleep(5 * time.Second)
		synctest.Wait()
		received := now()
		lane.Handle(ws.Event{TR: TRKRBook, Raw: krBookFrame(t, "005930", "093015"), ReceivedAt: received})
		time.Sleep(5 * time.Second)
		synctest.Wait()
		lines := readDayFile(t, dir, StreamBook, at.Format(time.DateOnly), MarketKR)
		if len(lines) != 4 || lines[0].Kind != "resync" || lines[2].Kind != "book" {
			t.Fatalf("lines = %+v", lines)
		}
		first, second := lines[1], lines[3]
		if first.Kind != "heartbeat" || !first.ReceivedAt.Equal(at.Add(5*time.Second)) ||
			first.Sequence == 0 || first.LastBookReceiptAt != nil || second.Kind != "heartbeat" ||
			second.ReceivedAt.Sub(first.ReceivedAt) != 5*time.Second || second.Sequence <= first.Sequence ||
			second.LastBookReceiptAt == nil || !second.LastBookReceiptAt.Equal(received) {
			t.Fatalf("heartbeats = %+v, %+v", first, second)
		}

		next := day2.Format(time.DateOnly)
		block := filepath.Join(dir, StreamBook, next)
		if err := os.WriteFile(block, nil, 0600); err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * time.Second)
		lane.Handle(ws.Event{TR: TRKRBook, Raw: krBookFrame(t, "005930", "093016"), ReceivedAt: now()})
		synctest.Wait()
		written := lane.Stats().Written
		time.Sleep(18 * time.Second)
		synctest.Wait()
		if got := lane.Stats().Written; got != written {
			t.Fatalf("writer advanced from %d to %d during stall", written, got)
		}
		resumed := now()
		if err := os.Remove(block); err != nil {
			t.Fatal(err)
		}
		time.Sleep(5 * time.Second)
		synctest.Wait()
		lines = readDayFile(t, dir, StreamBook, next, MarketKR)
		if len(lines) < 2 || lines[0].Kind != "book" {
			t.Fatalf("after recovery = %+v", lines)
		}
		last := second
		for _, heartbeat := range lines[1:] {
			if heartbeat.Kind != "heartbeat" || heartbeat.ReceivedAt.Before(resumed) ||
				!heartbeat.ReceivedAt.After(last.ReceivedAt) ||
				heartbeat.Sequence <= last.Sequence || heartbeat.Symbol != "005930" {
				t.Fatalf("heartbeat after stall = %+v; previous = %+v", heartbeat, last)
			}
			last = heartbeat
		}
	})
}

type continuitySession struct {
	fakeSession
	mu          sync.Mutex
	defaultACK  time.Time
	status      map[string][2]time.Time // ACK and loss
	onSubscribe func(tr, key string)
}

func (s *continuitySession) Subscribe(ctx context.Context, tr, key string) error {
	if err := s.fakeSession.Subscribe(ctx, tr, key); err != nil {
		return err
	}
	if s.onSubscribe != nil {
		s.onSubscribe(tr, key)
	}
	return nil
}

func (s *continuitySession) SubscriptionStatus(_, key string) (time.Time, time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if proof, ok := s.status[key]; ok {
		return proof[0], proof[1]
	}
	return s.defaultACK, time.Time{}
}

func (s *continuitySession) setStatus(key string, ackedAt, lostAt time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.status == nil {
		s.status = make(map[string][2]time.Time)
	}
	s.status[key] = [2]time.Time{ackedAt, lostAt}
}

func TestContinuityHeartbeatRequiresLiveSubscription(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		now := func() time.Time { return day1.Add(time.Since(start)) }
		targets := []Target{{Market: MarketKR, Venue: "KRX", Symbol: "005930"},
			{Market: MarketKR, Venue: "KRX", Symbol: "000660"}}
		lane, _, dir := newLane(t, targets, sharedBudget(t, 40, "fills"), now)
		session := &continuitySession{defaultACK: day1}
		lane.Attach(context.Background(), session)
		defer lane.Close()
		time.Sleep(6 * time.Second)
		synctest.Wait()
		lostAt := now()
		session.setStatus("005930", time.Time{}, lostAt)
		session.setStatus("000660", time.Time{}, lostAt)
		time.Sleep(10 * time.Second)
		synctest.Wait()
		restoredAt := now()
		session.setStatus("005930", restoredAt, lostAt)
		lane.Reconnected()
		time.Sleep(5 * time.Second)
		synctest.Wait()

		lines := readDayFile(t, dir, StreamBook, day1.Format(time.DateOnly), MarketKR)
		disconnects := map[string]bool{}
		restored := false
		for _, row := range lines {
			if row.Kind == "resync" && row.Reason == "disconnect" && row.ReceivedAt.Equal(lostAt) {
				disconnects[row.Symbol] = true
			}
			if row.Kind == "heartbeat" && row.ReceivedAt.After(lostAt) {
				if row.ReceivedAt.Before(restoredAt) || row.Symbol != "005930" {
					t.Fatalf("heartbeat without live subscription: %+v", row)
				}
				restored = true
			}
		}
		if len(disconnects) != 2 || !restored {
			t.Fatalf("disconnects = %v; restored heartbeat = %v", disconnects, restored)
		}
	})
}

func TestContinuityCapturesFirstAcknowledgedFrame(t *testing.T) {
	targets := []Target{{Market: MarketKR, Venue: "KRX", Symbol: "005930"}}
	lane, _, dir := newLane(t, targets, sharedBudget(t, 40, "fills"), func() time.Time { return day1 })
	session := &continuitySession{defaultACK: day1, onSubscribe: func(tr, key string) {
		if tr == TRKRBook {
			// Model the reader dispatching immediately after the wire ACK,
			// ahead of the goroutine returning from Subscribe.
			lane.Handle(ws.Event{TR: tr, Raw: krBookFrame(t, key, "093015"), ReceivedAt: day1})
		}
	}}
	lane.Attach(context.Background(), session)
	lane.Close()
	lines := readDayFile(t, dir, StreamBook, day1.Format(time.DateOnly), MarketKR)
	if len(lines) != 2 || lines[0].Kind != "resync" || lines[0].Reason != "attach" || lines[1].Kind != "book" {
		t.Fatalf("first acknowledged frame and marker = %+v", lines)
	}
}

func TestContinuityWriteFailureIsolatesDestination(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		now := func() time.Time { return day1.Add(time.Since(start)) }
		targets := []Target{{Market: MarketUS, Venue: "NASD", Symbol: "AAPL"},
			{Market: MarketKR, Venue: "KRX", Symbol: "005930"}}
		lane, _, dir := newLane(t, targets, sharedBudget(t, 40, "fills"), now)
		day := day1.Format(time.DateOnly)
		bookDir := filepath.Join(dir, StreamBook, day)
		if err := os.MkdirAll(filepath.Join(bookDir, "us.jsonl"), 0750); err != nil {
			t.Fatal(err)
		}
		lane.Attach(context.Background(), &fakeSession{})
		defer lane.Close()
		lane.Handle(ws.Event{TR: TRKRBook, Raw: krBookFrame(t, "005930", "093015"), ReceivedAt: now()})
		lane.Handle(ws.Event{TR: TRKRTrade, Raw: krTradeFrame(t, "005930", "093016"), ReceivedAt: now()})
		time.Sleep(5 * time.Second)
		synctest.Wait()
		books := readDayFile(t, dir, StreamBook, day, MarketKR)
		trades := readDayFile(t, dir, StreamTrade, day, MarketKR)
		if len(books) != 3 || books[1].Kind != "book" || books[2].Kind != "heartbeat" ||
			len(trades) != 2 || trades[1].Kind != "trade" {
			t.Fatalf("healthy books = %+v; healthy trades = %+v", books, trades)
		}
		// The blocked destination recovers its own attach boundary first.
		if err := os.Remove(filepath.Join(bookDir, "us.jsonl")); err != nil {
			t.Fatal(err)
		}
		time.Sleep(5 * time.Second)
		synctest.Wait()
		us := readDayFile(t, dir, StreamBook, day, MarketUS)
		if len(us) < 2 || us[0].Kind != "resync" || us[0].Reason != "attach" || us[1].Kind != "heartbeat" {
			t.Fatalf("recovered destination = %+v", us)
		}
	})
}

func TestContinuityHeartbeatDoesNotSplitFullQueueBurst(t *testing.T) {
	targets := []Target{{Market: MarketKR, Venue: "KRX", Symbol: "005930"}}
	lane, _, dir := newLane(t, targets, sharedBudget(t, 40, "fills"), func() time.Time { return day1 })
	lane.cfg.Buffer = 1
	reg := &registration{tr: TRKRBook, id: "005930", key: "005930",
		stream: StreamBook, market: MarketKR, venue: "KRX", symbol: "005930"}
	lane.regs[regKey{reg.tr, reg.id}] = reg
	frame := krBookFrame(t, reg.symbol, "093015")
	for i := range 3 {
		if i == 2 {
			lane.queueHeartbeats(lane.queues[tapeDestination{StreamBook, MarketKR}])
		}
		lane.Handle(ws.Event{TR: reg.tr, Raw: frame, ReceivedAt: day1.Add(time.Duration(i))})
	}
	lane.Close()
	lane.drain(lane.queues[tapeDestination{StreamBook, MarketKR}])
	lines := readDayFile(t, dir, StreamBook, day1.Format(time.DateOnly), MarketKR)
	var drops []uint64
	for _, row := range lines {
		if row.Kind == "gap" {
			drops = append(drops, row.DroppedRows)
		}
	}
	if !reflect.DeepEqual(drops, []uint64{2}) {
		t.Fatalf("gap counts = %v, want [2]", drops)
	}
}

func TestContinuityLateDropRemainsVisibleAcrossPartitionRoll(t *testing.T) {
	before := day2.Truncate(24 * time.Hour).Add(-time.Second)
	after := before.Add(2 * time.Second)
	now := before
	targets := []Target{{Market: MarketKR, Venue: "KRX", Symbol: "005930"}}
	lane, sink, dir := newLane(t, targets, sharedBudget(t, 40, "fills"), func() time.Time { return now })
	lane.cfg.Buffer = 1
	reg := &registration{tr: TRKRBook, id: "005930", key: "005930",
		stream: StreamBook, market: MarketKR, venue: "KRX", symbol: "005930"}
	lane.regs[regKey{reg.tr, reg.id}] = reg
	queue := lane.queues[tapeDestination{StreamBook, MarketKR}]
	frame := krBookFrame(t, reg.symbol, "235959")
	send := func(at time.Time) {
		lane.Handle(ws.Event{TR: reg.tr, Raw: frame, ReceivedAt: at})
	}
	send(before)
	lane.drain(queue)
	now = after
	lane.queueHeartbeats(queue)
	lane.drain(queue)
	priorPath := filepath.Join(dir, StreamBook, before.Format(time.DateOnly), MarketKR+".jsonl.gz")
	if _, err := os.Stat(priorPath); err != nil {
		t.Fatal(err)
	}

	// The upstream dispatch delivers two pre-midnight books after the
	// heartbeat. Only the first fits in the destination queue.
	send(before.Add(time.Nanosecond))
	droppedAt := before.Add(2 * time.Nanosecond)
	send(droppedAt)
	lane.drain(queue)
	lane.Close()
	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}
	compressed, err := gzip.NewReader(mustOpen(t, priorPath))
	if err != nil {
		t.Fatal(err)
	}
	defer compressed.Close()
	data, err := io.ReadAll(compressed)
	if err != nil {
		t.Fatal(err)
	}
	rows := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(rows) != 2 {
		t.Fatalf("prior partition rows = %d, want attach and book", len(rows))
	}
	var attach recordLine
	if err := json.Unmarshal([]byte(rows[0]), &attach); err != nil || attach.Reason != "attach" {
		t.Fatalf("prior attach = %+v; error = %v", attach, err)
	}
	today := readDayFile(t, dir, StreamBook, after.Format(time.DateOnly), MarketKR)
	if len(today) != 3 || today[0].Kind != "heartbeat" || today[1].Kind != "book" {
		t.Fatalf("next-day partition rows = %+v", today)
	}
	gap := today[2]
	if gap.Kind != "gap" || gap.DroppedRows != 1 || gap.FirstDroppedReceiptNS == nil ||
		*gap.FirstDroppedReceiptNS != droppedAt.UnixNano() || !gap.ReceivedAt.Equal(droppedAt) {
		t.Fatalf("prior-day gap in next partition = %+v", gap)
	}
}

func TestContinuityAnUnprovenInstalledSubscriptionKeepsFrames(t *testing.T) {
	targets := []Target{{Market: MarketKR, Venue: "KRX", Symbol: "005930"}}
	lane, _, dir := newLane(t, targets, sharedBudget(t, 40, "fills"), func() time.Time { return day1 })
	session := &continuitySession{defaultACK: day1}
	lane.Attach(context.Background(), session)
	session.setStatus("005930", time.Time{}, time.Time{})
	lane.Handle(ws.Event{TR: TRKRBook, Raw: krBookFrame(t, "005930", "093015"), ReceivedAt: day1})
	lane.Close()
	lines := readDayFile(t, dir, StreamBook, day1.Format(time.DateOnly), MarketKR)
	if len(lines) != 2 || lines[1].Kind != "book" {
		t.Fatalf("unproven subscription rows = %+v", lines)
	}
}

func TestContinuityMidnightFrameFollowsWireACKBoundary(t *testing.T) {
	before := day2.Truncate(24 * time.Hour).Add(-2 * time.Second)
	after := before.Add(3 * time.Second)
	var dispatched atomic.Bool
	now := func() time.Time {
		if dispatched.Load() {
			return after
		}
		return before
	}
	targets := []Target{{Market: MarketKR, Venue: "KRX", Symbol: "005930"}}
	lane, _, dir := newLane(t, targets, sharedBudget(t, 40, "fills"), now)
	ack := before.Add(time.Second)
	received := ack.Add(time.Nanosecond)
	session := &continuitySession{defaultACK: ack, onSubscribe: func(tr, key string) {
		if tr == TRKRBook {
			dispatched.Store(true)
			lane.Handle(ws.Event{TR: tr, Raw: krBookFrame(t, key, "235959"), ReceivedAt: received})
		}
	}}
	// The writer's wall-clock ticker does not run within this fake interval.
	lane.Attach(context.Background(), session)
	lane.Close()
	rows := readDayFile(t, dir, StreamBook, before.Format(time.DateOnly), MarketKR)
	if len(rows) != 2 || rows[0].Reason != "attach" || !rows[0].ReceivedAt.Equal(ack) ||
		rows[1].Kind != "book" || !rows[1].ReceivedAt.Equal(received) {
		t.Fatalf("midnight rows = %+v", rows)
	}
}

func TestContinuityResyncDoesNotSplitUnrelatedFullQueueBurst(t *testing.T) {
	targets := []Target{{Market: MarketKR, Venue: "KRX", Symbol: "005930"}}
	lane, _, dir := newLane(t, targets, sharedBudget(t, 40, "fills"), func() time.Time { return day1 })
	lane.cfg.Buffer = 1
	krx := &registration{tr: TRKRBook, id: "005930", key: "005930",
		stream: StreamBook, market: MarketKR, venue: "KRX", symbol: "005930"}
	nxt := &registration{tr: TRNXTBook, id: "005930", key: "005930",
		stream: StreamBook, market: MarketKR, venue: "NXT", symbol: "005930"}
	lane.regs[regKey{krx.tr, krx.id}] = krx
	frame := krBookFrame(t, krx.symbol, "093015")
	for i := range 3 {
		if i == 2 {
			lane.resyncLocked(nxt, day1, "attach")
		}
		lane.Handle(ws.Event{TR: krx.tr, Raw: frame, ReceivedAt: day1.Add(time.Duration(i))})
	}
	lane.drain(lane.queues[tapeDestination{StreamBook, MarketKR}])
	lines := readDayFile(t, dir, StreamBook, day1.Format(time.DateOnly), MarketKR)
	var drops []uint64
	for _, row := range lines {
		if row.Kind == "gap" {
			drops = append(drops, row.DroppedRows)
		}
	}
	if !reflect.DeepEqual(drops, []uint64{2}) {
		t.Fatalf("gap counts = %v, want [2]", drops)
	}
}

func TestContinuityBoundsQueuedResyncsDuringWriteFailure(t *testing.T) {
	targets := []Target{{Market: MarketKR, Venue: "KRX", Symbol: "005930"}}
	lane, _, _ := newLane(t, targets, sharedBudget(t, 40, "fills"), func() time.Time { return day1 })
	reg := &registration{tr: TRKRBook, id: "005930", key: "005930",
		stream: StreamBook, market: MarketKR, venue: "KRX", symbol: "005930"}
	queue := lane.queues[tapeDestination{StreamBook, MarketKR}]
	lane.resyncLocked(reg, day1, "attach")
	for i := range 1000 {
		at := day1.Add(time.Duration(i+1) * time.Second)
		lane.resyncLocked(reg, at, "disconnect")
		lane.resyncLocked(reg, at, "reconnect")
	}
	if queue.items.Len() != 2 {
		t.Fatalf("queued boundaries = %d, want 2", queue.items.Len())
	}
	first, _ := lane.nextWrite(queue)
	last, _ := lane.nextWrite(queue)
	if first.line.Reason != "attach" || last.line.Reason != "reconnect" ||
		!last.line.ReceivedAt.Equal(day1.Add(1000*time.Second)) {
		t.Fatalf("boundaries = %+v, %+v", first, last)
	}
}

func TestContinuityLateRowsDoNotOpenClosedArchive(t *testing.T) {
	before := day2.Truncate(24 * time.Hour).Add(-time.Second)
	after := before.Add(2 * time.Second)
	targets := []Target{{Market: MarketKR, Venue: "KRX", Symbol: "005930"}}
	lane, _, dir := newLane(t, targets, sharedBudget(t, 40, "fills"), func() time.Time { return after })
	day := after.Format(time.DateOnly)
	archive := filepath.Join(dir, StreamBook, before.Format(time.DateOnly), MarketKR+".jsonl.gz")
	if err := os.MkdirAll(filepath.Dir(archive), 0750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(archive, []byte("unreadable gzip fixture"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, row := range []recordLine{
		{Kind: "heartbeat", ReceivedAt: after},
		{Kind: "gap", ReceivedAt: before},
		{Kind: "heartbeat", ReceivedAt: after.Add(time.Second)},
	} {
		if !lane.writeOne(writeItem{StreamBook, MarketKR, row}) {
			t.Fatalf("live append failed at %s: %+v", day, row)
		}
	}
	rows := readDayFile(t, dir, StreamBook, day, MarketKR)
	if len(rows) != 3 || rows[1].Kind != "gap" || !rows[1].ReceivedAt.Equal(before) {
		t.Fatalf("live rows = %+v", rows)
	}
}

func TestContinuityQueuedBookKeepsItsAttachAcrossLaterReconnect(t *testing.T) {
	at := nxtAt(8, 10).UTC()
	targets := []Target{{Market: MarketKR, Venue: "KRX", Symbol: "005930", NXTEligible: true}}
	lane, _, dir := newLane(t, targets, sharedBudget(t, 40, "fills"), func() time.Time { return at })
	reg := &registration{tr: TRNXTBook, id: "005930", key: "005930",
		stream: StreamBook, market: MarketKR, venue: "NXT", symbol: "005930", started: true}
	lane.regs[regKey{reg.tr, reg.id}] = reg
	queue := lane.queues[tapeDestination{StreamBook, MarketKR}]
	lane.resyncLocked(reg, at.Add(-2*time.Second), "disconnect")
	lane.resyncLocked(reg, at.Add(-time.Second), "reconnect")
	lane.resyncLocked(reg, at, "attach")
	received := at.Add(time.Nanosecond)
	frame := "0|H0NXASP0|001|" + nxtBookRecord("005930", "081000")
	lane.Handle(ws.Event{TR: reg.tr, Raw: []byte(frame), ReceivedAt: received})
	lane.resyncLocked(reg, at.Add(time.Second), "disconnect")
	lane.resyncLocked(reg, at.Add(2*time.Second), "reconnect")

	lane.drain(queue)
	rows := readDayFile(t, dir, StreamBook, at.Format(time.DateOnly), MarketKR)
	for i, row := range rows {
		if row.Kind == "book" {
			if i == 0 || rows[i-1].Reason != "attach" || !rows[i-1].ReceivedAt.Equal(at) {
				t.Fatalf("book has no preceding attach: %+v", rows)
			}
			if i == len(rows)-1 || !rows[i+1].ReceivedAt.After(received) {
				t.Fatalf("later boundaries did not follow book: %+v", rows)
			}
			return
		}
	}
	t.Fatalf("queued NXT book missing: %+v", rows)
}

func TestContinuityLaterBoundaryCannotRollAheadOfQueuedBook(t *testing.T) {
	targets := []Target{{Market: MarketKR, Venue: "KRX", Symbol: "005930"}}
	lane, _, dir := newLane(t, targets, sharedBudget(t, 40, "fills"), func() time.Time { return day1 })
	reg := &registration{tr: TRKRBook, id: "005930", key: "005930",
		stream: StreamBook, market: MarketKR, venue: "KRX", symbol: "005930", started: true}
	lane.regs[regKey{reg.tr, reg.id}] = reg
	queue := lane.queues[tapeDestination{StreamBook, MarketKR}]
	lane.resyncLocked(reg, day1, "disconnect")
	lane.resyncLocked(reg, day1.Add(time.Second), "reconnect")
	lane.Handle(ws.Event{TR: reg.tr, Raw: krBookFrame(t, reg.symbol, "093015"), ReceivedAt: day1.Add(2 * time.Second)})
	later := day1.Add(48 * time.Hour)
	lane.resyncLocked(reg, later, "reconnect")
	lane.drain(queue)

	priorPath := filepath.Join(dir, StreamBook, day1.Format(time.DateOnly), MarketKR+".jsonl.gz")
	reader, err := gzip.NewReader(mustOpen(t, priorPath))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	data, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"kind":"book"`) {
		t.Fatalf("book missing from original partition: %s", data)
	}
	rows := readDayFile(t, dir, StreamBook, later.Format(time.DateOnly), MarketKR)
	if len(rows) != 1 || rows[0].Reason != "reconnect" {
		t.Fatalf("later partition = %+v", rows)
	}
}
