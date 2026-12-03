package kistape

import (
	"cmp"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/mgh3326/fillwire/internal/gokis/kis/ws"
)

func readHeartbeatMaps(t *testing.T, dir, stream string) []map[string]any {
	return readHeartbeatMapsAt(t, dir, stream, day1)
}

func readHeartbeatMapsAt(t *testing.T, dir, stream string, at time.Time) []map[string]any {
	t.Helper()
	path := filepath.Join(dir, stream, at.Format(time.DateOnly), MarketKR+".jsonl")
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(string(data)) == "" {
		return nil
	}
	var rows []map[string]any
	for _, raw := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		var row map[string]any
		if err := json.Unmarshal([]byte(raw), &row); err != nil {
			t.Fatal(err)
		}
		if row["kind"] == "heartbeat" {
			rows = append(rows, row)
		}
	}
	return rows
}

func TestHeartbeatPerRegistrationWithOneSlotQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		target := Target{Market: MarketKR, Venue: "KRX", Symbol: "005930"}
		lane, _, dir := newLane(t, []Target{target}, sharedBudget(t, 40, "fills"), func() time.Time { return day1.Add(time.Since(start)) })
		lane.queue = make(chan writeItem, 1)
		if result := lane.Attach(context.Background(), &fakeSession{}); result.Admitted != 2 {
			t.Fatalf("attach = %+v", result)
		}
		defer lane.Close()
		synctest.Wait()
		time.Sleep(5 * time.Second)
		synctest.Wait()
		book, trade := readHeartbeatMaps(t, dir, StreamBook), readHeartbeatMaps(t, dir, StreamTrade)
		if len(book) != 1 || len(trade) != 1 || lane.dropped.Load() != 0 {
			t.Fatalf("heartbeat rows with one queue slot: book=%v trade=%v dropped=%d", len(book), len(trade), lane.dropped.Load())
		}
	})
}

func TestHeartbeatIdentityAndSequenceAreSharedByProcess(t *testing.T) {
	target := Target{Market: MarketKR, Venue: "KRX", Symbol: "005930"}
	var rows []map[string]any
	for range 2 {
		lane, _, dir := newLane(t, []Target{target}, sharedBudget(t, 40, "fills"), func() time.Time { return day1 })
		if err := lane.subscribe(context.Background(), &fakeSession{}, target, TRKRBook, target.Symbol); err != nil {
			t.Fatal(err)
		}
		lane.queueHeartbeats(context.Background(), day1)
		lane.drain()
		rows = append(rows, readHeartbeatMaps(t, dir, StreamBook)[0])
	}
	idString, ok := rows[0]["process_id"].(string)
	if !ok {
		t.Fatalf("missing process identity: %v", rows[0])
	}
	id, err := uuid.Parse(idString)
	if err != nil || id.Version() != 4 || rows[0]["process_id"] != rows[1]["process_id"] {
		t.Fatalf("process identity = %v / %v, error %v", rows[0]["process_id"], rows[1]["process_id"], err)
	}
	if rows[1]["sequence"].(float64) != rows[0]["sequence"].(float64)+1 {
		t.Fatalf("process sequence = %v, %v", rows[0]["sequence"], rows[1]["sequence"])
	}
	for _, row := range rows {
		if _, ok := row["last_frame_at"]; !ok || row["last_frame_at"] != nil || row["connected"] != false {
			t.Fatalf("missing connection evidence must be explicit: %v", row)
		}
		if _, ok := row["last_book_receipt_at"]; !ok || row["last_book_receipt_at"] != nil {
			t.Fatalf("missing book receipt must be explicit: %v", row)
		}
	}
}

func TestHeartbeatWriterRecordsProcessSequenceAndDrops(t *testing.T) {
	baseline := processDroppedRows.Load()
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		now := func() time.Time { return day1.Add(time.Since(start)) }
		targets := []Target{{Market: MarketKR, Venue: "KRX", Symbol: "005930"}}
		lane, _, dir := newLane(t, targets, sharedBudget(t, 40, "fills"), now)
		session := &heartbeatEvidenceSession{connected: true, lastFrame: day1}
		if result := lane.Attach(context.Background(), session); result.Admitted != 2 {
			t.Fatalf("attach = %+v", result)
		}
		defer lane.Close()
		synctest.Wait()
		received := day1.Add(-time.Second)
		lane.Handle(ws.Event{TR: TRKRBook, Raw: krBookFrame(t, "005930", "005959"), ReceivedAt: received})
		time.Sleep(5 * time.Second)
		synctest.Wait()
		bookRows, tradeRows := readHeartbeatMaps(t, dir, StreamBook), readHeartbeatMaps(t, dir, StreamTrade)
		if len(bookRows) != 1 || len(tradeRows) != 1 {
			t.Fatalf("heartbeats after 5s: book=%v trade=%v", bookRows, tradeRows)
		}
		book, trade := bookRows[0], tradeRows[0]
		if book["process_id"] == "" || book["process_id"] == nil || book["process_id"] != trade["process_id"] {
			t.Fatalf("process ids: book=%v trade=%v", book["process_id"], trade["process_id"])
		}
		if book["dropped_rows"] != float64(baseline) || trade["dropped_rows"] != float64(baseline) {
			t.Fatalf("dropped counters: book=%v trade=%v", book["dropped_rows"], trade["dropped_rows"])
		}
		for _, row := range []map[string]any{book, trade} {
			if row["connected"] != true || row["last_frame_at"] != day1.Format(time.RFC3339Nano) {
				t.Fatalf("socket evidence = %v", row)
			}
			if row["last_book_receipt_at"] != received.Format(time.RFC3339Nano) {
				t.Fatalf("last book receipt = %v, want %v", row["last_book_receipt_at"], received)
			}
			if row["received_at"] != day1.Add(5*time.Second).Format(time.RFC3339Nano) {
				t.Fatalf("heartbeat time = %v, want 5s cadence", row["received_at"])
			}
		}
		bookSeq, okBook := book["sequence"].(float64)
		tradeSeq, okTrade := trade["sequence"].(float64)
		if !okBook || !okTrade || bookSeq == 0 || tradeSeq == 0 || (bookSeq+1 != tradeSeq && tradeSeq+1 != bookSeq) {
			t.Fatalf("process sequences: book=%v trade=%v", book["sequence"], trade["sequence"])
		}
	})
}

func TestHeartbeatReportsDroppedRowsInNormalFIFO(t *testing.T) {
	baseline := processDroppedRows.Load()
	target := Target{Market: MarketKR, Venue: "KRX", Symbol: "005930"}
	lane, _, dir := newLane(t, []Target{target}, sharedBudget(t, 40, "fills"), func() time.Time { return day1 })
	session := &fakeSession{}
	for _, pair := range target.registrations() {
		if err := lane.subscribe(context.Background(), session, target, pair[0], pair[1]); err != nil {
			t.Fatal(err)
		}
	}
	lane.queue = make(chan writeItem, 1)
	for i := range 3 {
		at := day1.Add(time.Duration(i) * time.Second)
		lane.Handle(ws.Event{TR: TRKRBook, Raw: krBookFrame(t, "005930", "010000"), ReceivedAt: at})
	}
	if dropped := lane.dropped.Load(); dropped != 2 {
		t.Fatalf("dropped frames = %d, want 2", dropped)
	}
	lane.drain()
	lane.queue = make(chan writeItem, 4)
	lane.queueHeartbeats(context.Background(), day1.Add(5*time.Second))
	lane.drain()
	lane.queueHeartbeats(context.Background(), day1.Add(10*time.Second))
	lane.drain()
	book, trade := readHeartbeatMaps(t, dir, StreamBook), readHeartbeatMaps(t, dir, StreamTrade)
	if len(book) != 2 || len(trade) != 2 {
		t.Fatalf("heartbeat rows: book=%v trade=%v", book, trade)
	}
	all := append(append([]map[string]any{}, book...), trade...)
	sequences := make(map[float64]bool)
	for _, row := range all {
		if row["dropped_rows"] != float64(baseline+2) || row["process_id"] != book[0]["process_id"] {
			t.Fatalf("heartbeat after drops = %v", row)
		}
		if row["last_book_receipt_at"] != day1.Add(2*time.Second).Format(time.RFC3339Nano) {
			t.Fatalf("last receipt after dropped book = %v", row)
		}
		sequences[row["sequence"].(float64)] = true
	}
	min := book[0]["sequence"].(float64)
	for seq := range sequences {
		if seq < min {
			min = seq
		}
	}
	for i := range 4 {
		if !sequences[min+float64(i)] {
			t.Fatalf("process-wide heartbeat sequence has a gap: %v", sequences)
		}
	}
}

func TestHeartbeatCountsEarlierWriteFailure(t *testing.T) {
	baseline := processDroppedRows.Load()
	target := Target{Market: MarketKR, Venue: "KRX", Symbol: "005930"}
	lane, _, dir := newLane(t, []Target{target}, sharedBudget(t, 40, "fills"), func() time.Time { return day1 })
	if err := lane.subscribe(context.Background(), &fakeSession{}, target, TRKRTrade, target.Symbol); err != nil {
		t.Fatal(err)
	}
	// The first item fails sink validation; the later heartbeat must sample
	// the counter after that failed append, not when the heartbeat was queued.
	lane.queue <- writeItem{StreamBook, "invalid/name", recordLine{Kind: "book", ReceivedAt: day1}}
	lane.queueHeartbeats(context.Background(), day1.Add(5*time.Second))
	lane.drain()
	rows := readHeartbeatMaps(t, dir, StreamTrade)
	if len(rows) != 1 || rows[0]["dropped_rows"] != float64(baseline+1) {
		t.Fatalf("heartbeat after failed append = %v, want dropped_rows=%d", rows, baseline+1)
	}
}

func TestHeartbeatDroppedRowsSurviveLaneReplacement(t *testing.T) {
	target := Target{Market: MarketKR, Venue: "KRX", Symbol: "005930"}
	var rows []map[string]any
	for range 2 {
		lane, _, dir := newLane(t, []Target{target}, sharedBudget(t, 40, "fills"), func() time.Time { return day1 })
		if err := lane.subscribe(context.Background(), &fakeSession{}, target, TRKRBook, target.Symbol); err != nil {
			t.Fatal(err)
		}
		lane.queue = make(chan writeItem, 1)
		for range 2 {
			lane.Handle(ws.Event{TR: TRKRBook, Raw: krBookFrame(t, "005930", "010000"), ReceivedAt: day1})
		}
		lane.drain()
		lane.queueHeartbeats(context.Background(), day1)
		lane.drain()
		rows = append(rows, readHeartbeatMaps(t, dir, StreamBook)[0])
	}
	first, second := rows[0]["dropped_rows"].(float64), rows[1]["dropped_rows"].(float64)
	if second != first+1 {
		t.Fatalf("drops before and after replacement = %v, %v; the new drop must be cumulative", first, second)
	}
}

func TestHeartbeatDoesNotOutliveItsRegistration(t *testing.T) {
	target := Target{Market: MarketKR, Venue: "KRX", Symbol: "005930"}
	lane, _, dir := newLane(t, []Target{target}, sharedBudget(t, 40, "fills"), func() time.Time { return day1 })
	session := &fakeSession{}
	if err := lane.subscribe(context.Background(), session, target, TRKRBook, target.Symbol); err != nil {
		t.Fatal(err)
	}
	lane.queueHeartbeats(context.Background(), day1)
	lane.mu.Lock()
	delete(lane.regs, regKey{TRKRBook, target.Symbol})
	lane.mu.Unlock()
	if err := lane.subscribe(context.Background(), session, target, TRKRBook, target.Symbol); err != nil {
		t.Fatal(err)
	}
	lane.drain()
	if rows := readHeartbeatMaps(t, dir, StreamBook); len(rows) != 0 {
		t.Fatalf("ended registration produced a delayed heartbeat: %v", rows)
	}
	lane.queueHeartbeats(context.Background(), day1)
	lane.drain()
	if rows := readHeartbeatMaps(t, dir, StreamBook); len(rows) != 1 {
		t.Fatalf("replacement registration heartbeat = %v", rows)
	}
}

type blockedHeartbeatRecord struct {
	started chan struct{}
	release <-chan struct{}
}

func (r blockedHeartbeatRecord) MarshalJSON() ([]byte, error) {
	close(r.started)
	<-r.release
	return []byte(`{"kind":"fixture"}`), nil
}

func TestHeartbeatWriterStallDoesNotBackdateLiveness(t *testing.T) {
	var offset atomic.Int64
	now := func() time.Time { return day1.Add(time.Duration(offset.Load())) }
	target := Target{Market: MarketKR, Venue: "KRX", Symbol: "005930"}
	lane, sink, dir := newLane(t, []Target{target}, sharedBudget(t, 40, "fills"), now)
	session := &fakeSession{}
	for _, pair := range target.registrations() {
		if err := lane.subscribe(context.Background(), session, target, pair[0], pair[1]); err != nil {
			t.Fatal(err)
		}
	}
	started, release, finished := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	go func() { finished <- sink.Append(StreamBook, MarketKR, day1, blockedHeartbeatRecord{started, release}) }()
	<-started
	ticks := make(chan time.Time, 1)
	ctx, cancel := context.WithCancel(context.Background())
	writerDone := make(chan struct{})
	go func() { defer close(writerDone); lane.writeLoopTicks(ctx, ticks) }()
	defer func() {
		releaseOnce.Do(func() { close(release) })
		cancel()
		<-writerDone
	}()
	lane.Handle(ws.Event{TR: TRKRBook, Raw: krBookFrame(t, "005930", "010000"), ReceivedAt: now()})
	deadline := time.Now().Add(time.Second)
	for len(lane.queue) != 0 {
		if time.Now().After(deadline) {
			t.Fatal("writer did not begin the blocked append")
		}
		time.Sleep(time.Millisecond)
	}
	offset.Store(int64(20 * time.Second))
	ticks <- now()
	if written := lane.written.Load(); written != 0 {
		t.Fatalf("writer advanced during stall: %d", written)
	}
	resumed := now()
	releaseOnce.Do(func() { close(release) })
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(time.Second)
	for lane.written.Load() < 3 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	rows := readHeartbeatMaps(t, dir, StreamBook)
	if len(rows) == 0 {
		t.Fatal("writer did not resume heartbeats")
	}
	for _, row := range rows {
		at, err := time.Parse(time.RFC3339Nano, row["received_at"].(string))
		if err != nil || at.Before(resumed) {
			t.Fatalf("backdated heartbeat after stall: %v", row)
		}
	}
}

// heartbeatSocket is an in-memory websocket: closing it breaks Read just as a
// socket cut would. Subscribe and unsubscribe requests receive normal ACKs.
type heartbeatSocket struct {
	frames chan []byte
	closed chan struct{}
	once   sync.Once
}

type heartbeatEvidenceSession struct {
	fakeSession
	mu        sync.Mutex
	connected bool
	lastFrame time.Time
}

func (s *heartbeatEvidenceSession) ConnectionEvidence() (bool, time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.connected, s.lastFrame
}

func (s *heartbeatEvidenceSession) setEvidence(connected bool, at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.connected, s.lastFrame = connected, at
}

func (s *heartbeatSocket) Read(ctx context.Context) ([]byte, error) {
	select {
	case frame := <-s.frames:
		return frame, nil
	case <-s.closed:
		return nil, io.EOF
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *heartbeatSocket) Write(ctx context.Context, data []byte) error {
	var request struct {
		Body struct {
			Input struct {
				TR string `json:"tr_id"`
			} `json:"input"`
		} `json:"body"`
	}
	if err := json.Unmarshal(data, &request); err != nil {
		return err
	}
	ack, _ := json.Marshal(map[string]any{"header": map[string]string{"tr_id": request.Body.Input.TR}, "body": map[string]string{"rt_cd": "0"}})
	select {
	case s.frames <- ack:
		return nil
	case <-s.closed:
		return io.ErrClosedPipe
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *heartbeatSocket) WriteControl(context.Context, int, []byte) error { return nil }
func (s *heartbeatSocket) Close() error                                    { s.once.Do(func() { close(s.closed) }); return nil }

type heartbeatDialer struct{ sockets chan *heartbeatSocket }

func (d heartbeatDialer) Dial(context.Context, string) (ws.Transport, error) {
	socket := &heartbeatSocket{frames: make(chan []byte, 32), closed: make(chan struct{})}
	d.sockets <- socket
	return socket, nil
}

type heartbeatApproval struct{}

func (heartbeatApproval) ApprovalKey(context.Context) (string, error) { return "test-key", nil }
func (heartbeatApproval) Reissue(context.Context) (string, error)     { return "test-key", nil }

type heartbeatClock struct {
	start time.Time
	wake  chan time.Time
}

func (c heartbeatClock) Now() time.Time                       { return day1.Add(time.Since(c.start)) }
func (c heartbeatClock) After(time.Duration) <-chan time.Time { return c.wake }

type heartbeatWireSession struct{ *ws.Conn }

func (s heartbeatWireSession) UnsubscribeUnheld(ctx context.Context, tr, key string) error {
	return s.Unsubscribe(ctx, tr, key)
}

// continuousHeartbeats applies the documented reader rule to adjacent rows
// after all process heartbeats are merged by sequence.
func continuousHeartbeats(a, b map[string]any) bool {
	if a["process_id"] != b["process_id"] || a["dropped_rows"] != b["dropped_rows"] || a["connected"] != true || b["connected"] != true {
		return false
	}
	aseq, aok := a["sequence"].(float64)
	bseq, bok := b["sequence"].(float64)
	if !aok || !bok || bseq != aseq+1 {
		return false
	}
	for _, row := range []map[string]any{a, b} {
		received, rok := row["received_at"].(string)
		frame, fok := row["last_frame_at"].(string)
		if !rok || !fok {
			return false
		}
		t, terr := time.Parse(time.RFC3339Nano, received)
		f, ferr := time.Parse(time.RFC3339Nano, frame)
		if terr != nil || ferr != nil || t.Before(f) || t.Sub(f) > 10*time.Second {
			return false
		}
	}
	return true
}

func TestHeartbeatDetectsTenSecondSocketCut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		now := func() time.Time { return day1.Add(time.Since(start)) }
		target := Target{Market: MarketKR, Venue: "KRX", Symbol: "005930"}
		lane, _, dir := newLane(t, []Target{target}, sharedBudget(t, 40, "fills"), now)
		dialer := heartbeatDialer{sockets: make(chan *heartbeatSocket, 2)}
		clock := heartbeatClock{start: start, wake: make(chan time.Time, 1)}
		conn, err := ws.Dial(context.Background(), ws.Config{Endpoint: ws.EndpointVTS, Dialer: dialer, Approval: heartbeatApproval{}, Clock: clock})
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		socket := <-dialer.sockets
		if result := lane.Attach(context.Background(), heartbeatWireSession{conn}); result.Admitted != 2 {
			t.Fatalf("attach = %+v", result)
		}
		defer lane.Close()
		synctest.Wait()
		time.Sleep(5 * time.Second)
		synctest.Wait()
		if err := socket.Close(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		time.Sleep(10 * time.Second)
		synctest.Wait()
		clock.wake <- now()
		synctest.Wait()
		time.Sleep(5 * time.Second)
		synctest.Wait()
		rows := append(readHeartbeatMaps(t, dir, StreamBook), readHeartbeatMaps(t, dir, StreamTrade)...)
		slices.SortFunc(rows, func(a, b map[string]any) int {
			return cmp.Compare(a["sequence"].(float64), b["sequence"].(float64))
		})
		if len(rows) != 8 {
			t.Fatalf("heartbeats across cut = %v", rows)
		}
		if !continuousHeartbeats(rows[0], rows[1]) {
			t.Fatalf("healthy heartbeats must be continuous: %v", rows[:2])
		}
		for i := 1; i < 6; i++ {
			if continuousHeartbeats(rows[i], rows[i+1]) {
				t.Fatalf("socket cut must be a gap: %v, %v", rows[i], rows[i+1])
			}
		}
		if !continuousHeartbeats(rows[6], rows[7]) {
			t.Fatalf("healthy heartbeats after reconnect must be continuous: %v", rows[6:])
		}
	})
}

func TestHeartbeatStaleFrameAndMissingEvidenceAreGaps(t *testing.T) {
	base := map[string]any{"process_id": "p", "sequence": float64(1), "dropped_rows": float64(0), "connected": true,
		"received_at": day1.Format(time.RFC3339Nano), "last_frame_at": day1.Format(time.RFC3339Nano)}
	other := map[string]any{"process_id": "p", "sequence": float64(2), "dropped_rows": float64(0), "connected": true,
		"received_at": day1.Add(10 * time.Second).Format(time.RFC3339Nano), "last_frame_at": day1.Format(time.RFC3339Nano)}
	if !continuousHeartbeats(base, other) {
		t.Fatal("a frame exactly 10 seconds old should be fresh")
	}
	other["received_at"] = day1.Add(10*time.Second + time.Nanosecond).Format(time.RFC3339Nano)
	if continuousHeartbeats(base, other) {
		t.Fatal("a frame over 10 seconds old should be a gap")
	}
	other["last_frame_at"] = nil
	if continuousHeartbeats(base, other) {
		t.Fatal("missing last frame evidence should be a gap")
	}
}

func TestHeartbeatRecordsStaleFrameEvidence(t *testing.T) {
	at := day1
	target := Target{Market: MarketKR, Venue: "KRX", Symbol: "005930"}
	lane, _, dir := newLane(t, []Target{target}, sharedBudget(t, 40, "fills"), func() time.Time { return at })
	session := &heartbeatEvidenceSession{connected: true, lastFrame: day1}
	lane.session = session
	if err := lane.subscribe(context.Background(), session, target, TRKRBook, target.Symbol); err != nil {
		t.Fatal(err)
	}
	for _, seconds := range []int{5, 10, 15} {
		at = day1.Add(time.Duration(seconds) * time.Second)
		lane.queueHeartbeats(context.Background(), at)
		lane.drain()
	}
	rows := readHeartbeatMaps(t, dir, StreamBook)
	if len(rows) != 3 || !continuousHeartbeats(rows[0], rows[1]) || continuousHeartbeats(rows[1], rows[2]) {
		t.Fatalf("fresh and stale socket evidence = %v", rows)
	}
}

func TestHeartbeatSamplesSocketAfterSinkStall(t *testing.T) {
	for _, tc := range []struct {
		name  string
		start time.Time
	}{
		{"same day", day1},
		{"across midnight", day1.Truncate(24 * time.Hour).Add(24*time.Hour - 10*time.Second)},
	} {
		t.Run(tc.name, func(t *testing.T) { testHeartbeatSamplesSocketAfterSinkStall(t, tc.start) })
	}
}

func testHeartbeatSamplesSocketAfterSinkStall(t *testing.T, start time.Time) {
	t.Helper()
	var offset atomic.Int64
	attempted := make(chan struct{}, 1)
	now := func() time.Time {
		select {
		case attempted <- struct{}{}:
		default:
		}
		return start.Add(time.Duration(offset.Load()))
	}
	target := Target{Market: MarketKR, Venue: "KRX", Symbol: "005930"}
	lane, sink, dir := newLane(t, []Target{target}, sharedBudget(t, 40, "fills"), now)
	session := &heartbeatEvidenceSession{connected: true, lastFrame: start}
	lane.session = session
	if err := lane.subscribe(context.Background(), session, target, TRKRBook, target.Symbol); err != nil {
		t.Fatal(err)
	}
	started, release, finished := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	go func() { finished <- sink.Append(StreamBook, MarketKR, start, blockedHeartbeatRecord{started, release}) }()
	<-started
	lane.queueHeartbeats(context.Background(), start)
	done := make(chan struct{})
	go func() { defer close(done); lane.drain() }()
	deadline := time.Now().Add(time.Second)
	for len(lane.queue) != 0 {
		if time.Now().After(deadline) {
			t.Fatal("heartbeat did not reach the stalled sink")
		}
		time.Sleep(time.Millisecond)
	}
	// The writer has begun this heartbeat while the sink lock is held.
	<-attempted
	offset.Store(int64(20 * time.Second))
	bookAt := start.Add(10 * time.Second)
	lane.Handle(ws.Event{TR: TRKRBook, Raw: krBookFrame(t, "005930", "010000"), ReceivedAt: bookAt})
	session.setEvidence(false, start)
	releaseOnce.Do(func() { close(release) })
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
	<-done
	rows := readHeartbeatMapsAt(t, dir, StreamBook, now())
	if len(rows) != 1 || rows[0]["connected"] != false || rows[0]["received_at"] != now().Format(time.RFC3339Nano) || rows[0]["last_book_receipt_at"] != bookAt.Format(time.RFC3339Nano) {
		t.Fatalf("heartbeat after sink stall = %v", rows)
	}
}

func TestHeartbeatBatchStopsWhenCanceled(t *testing.T) {
	targets := []Target{{Market: MarketKR, Venue: "KRX", Symbol: "005930"}, {Market: MarketKR, Venue: "KRX", Symbol: "000660"}}
	attempted := make(chan struct{}, 1)
	lane, sink, dir := newLane(t, targets, sharedBudget(t, 40, "fills"), func() time.Time {
		select {
		case attempted <- struct{}{}:
		default:
		}
		return day1
	})
	lane.queue = make(chan writeItem, 1)
	for _, target := range targets {
		if err := lane.subscribe(context.Background(), &fakeSession{}, target, TRKRBook, target.Symbol); err != nil {
			t.Fatal(err)
		}
	}
	started, release, finished := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	go func() { finished <- sink.Append(StreamBook, MarketKR, day1, blockedHeartbeatRecord{started, release}) }()
	<-started
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); lane.queueHeartbeats(ctx, day1) }()
	<-attempted
	cancel()
	releaseOnce.Do(func() { close(release) })
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
	<-done
	lane.drain()
	rows := readHeartbeatMaps(t, dir, StreamBook)
	if len(rows) != 1 || lane.dropped.Load() != 1 {
		t.Fatalf("canceled heartbeat batch: rows=%v dropped=%d", rows, lane.dropped.Load())
	}
}
