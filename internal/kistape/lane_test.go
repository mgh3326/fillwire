package kistape

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/gokis/kis/ws"
	"github.com/mgh3326/fillwire/internal/kisquote"
	"github.com/mgh3326/fillwire/internal/ratebudget"
	"github.com/mgh3326/fillwire/internal/recording"
	"github.com/mgh3326/fillwire/internal/testutil"
)

// The fixture frames below are synthetic: their field layout matches the
// official KIS samples, and every value is invented.
//
//   - Domestic H0STASP0/H0STCNT0: the envelope and field positions are the
//     ones internal/book cites from the official domestic websocket sample.
//   - Overseas HDFSASP0/HDFSCNT0: the column lists returned by the official
//     sample's asking_price and delayed_ccnl functions at
//     https://github.com/koreainvestment/open-trading-api/blob/main/examples_user/overseas_stock/overseas_stock_functions_ws.py
//     (checked 2026-11-29).

func krBookFrame(t *testing.T, symbol, hour string) []byte {
	t.Helper()
	// H0STASP0 record: symbol, hour, unused, then 10 ask prices, 10 bid
	// prices, 10 ask qtys, 10 bid qtys, total ask, total bid (>=45 fields).
	fields := []string{symbol, hour, "0"}
	for i := 0; i < 10; i++ {
		fields = append(fields, "72100") // ask prices
	}
	for i := 0; i < 10; i++ {
		fields = append(fields, "72000") // bid prices
	}
	for i := 0; i < 20; i++ {
		fields = append(fields, "100")
	}
	fields = append(fields, "5000", "6000")
	return []byte("0|H0STASP0|1|" + strings.Join(fields, "^"))
}

func krTradeFrame(t *testing.T, symbol, hour string) []byte {
	t.Helper()
	// H0STCNT0 record: symbol(0), hour(1), price(2), qty(12), acml_vol(13),
	// side code(21).
	fields := make([]string, 22)
	fields[0] = symbol
	fields[1] = hour
	fields[2] = "71900"
	fields[12] = "10"
	fields[13] = "1000"
	fields[21] = "5"
	return []byte("0|H0STCNT0|1|" + strings.Join(fields, "^"))
}

func usBookFrame(t *testing.T, rsym, symb string) []byte {
	t.Helper()
	// HDFSASP0 record: RSYM, SYMB, ZDIV, XYMD, XHMS, KYMD, KHMS, BVOL, AVOL,
	// BDVL, ADVL, then ten levels of PBID/PASK/VBID/VASK/DBID/DASK (71
	// fields), matching the asking_price columns list.
	fields := []string{rsym, symb, "4", "20261128", "160015", "20261129", "060015", "100", "200", "1000", "2000"}
	for i := 0; i < 10; i++ {
		fields = append(fields, "187.10", "187.20", "50", "60", "1871000", "1872000")
	}
	return []byte("0|HDFSASP0|1|" + strings.Join(fields, "^"))
}

func usTradeFrame(t *testing.T, rsym, symb string) []byte {
	t.Helper()
	// HDFSCNT0 record: RSYM, SYMB, ZDIV, TYMD, XYMD, XHMS, KYMD, KHMS, OPEN,
	// HIGH, LOW, LAST, SIGN, DIFF, RATE, PBID, PASK, VBID, VASK, EVOL, TVOL,
	// TAMT, BIVL, ASVL, STRN, MTYP (26 fields), matching delayed_ccnl. The
	// four date/time fields all differ so a field-offset mixup fails.
	fields := []string{
		rsym, symb, "4", "20261127", "20261128", "160020", "20261129", "060020",
		"187.00", "187.50", "186.90", "187.15", "2", "0.15", "0.08",
		"187.10", "187.20", "50", "60",
		"100", "123456", "23000000", "70000", "53456", "120.5", "1",
	}
	return []byte("0|HDFSCNT0|1|" + strings.Join(fields, "^"))
}

type fakeSession struct {
	mu             sync.Mutex
	subscribed     []string
	unsubscribed   []string
	subscribeErr   error
	unsubscribeErr error
}

func (f *fakeSession) Subscribe(ctx context.Context, tr, key string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.subscribeErr != nil {
		return f.subscribeErr
	}
	f.subscribed = append(f.subscribed, tr+":"+key)
	return nil
}

func (f *fakeSession) Unsubscribe(ctx context.Context, tr, key string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.unsubscribeErr != nil {
		return f.unsubscribeErr
	}
	f.unsubscribed = append(f.unsubscribed, tr+":"+key)
	return nil
}

func (f *fakeSession) UnsubscribeUnheld(ctx context.Context, tr, key string) error {
	return f.Unsubscribe(ctx, tr, key)
}

func (f *fakeSession) unsubs() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.unsubscribed...)
}

func (f *fakeSession) calls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.subscribed...)
}

type fixedClock struct{ at time.Time }

func newLane(t *testing.T, targets []Target, slots *ratebudget.Slots, now func() time.Time) (*Lane, *recording.Sink, string) {
	t.Helper()
	dir := t.TempDir()
	sink, err := recording.NewSink(dir, StreamBook, StreamTrade)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { sink.Close() })
	lane, err := New(Config{
		Targets: targets, Slots: slots, Session: "live", Sink: sink, Now: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	return lane, sink, dir
}

func sharedBudget(t *testing.T, capacity int, fixed ...string) *ratebudget.Slots {
	t.Helper()
	slots, err := ratebudget.NewSlots(capacity)
	if err != nil {
		t.Fatal(err)
	}
	if err := kisquote.ReserveSession(slots, fixed); err != nil {
		t.Fatal(err)
	}
	return slots
}

func readDayFile(t *testing.T, dir, stream, day, market string) []recordLine {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, stream, day, market+".jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	var lines []recordLine
	for _, raw := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		var line recordLine
		if err := json.Unmarshal([]byte(raw), &line); err != nil {
			t.Fatalf("line %q: %v", raw, err)
		}
		lines = append(lines, line)
	}
	return lines
}

var day1 = time.Date(2026, 11, 28, 1, 0, 0, 0, time.UTC)
var day2 = time.Date(2026, 11, 29, 1, 0, 0, 0, time.UTC)

func TestDecodeOverseasFrames(t *testing.T) {
	tr, records, err := parseOverseasFrame(usBookFrame(t, "DNASAAPL", "AAPL"))
	if err != nil {
		t.Fatal(err)
	}
	if tr != TRUSBook || len(records) != 1 {
		t.Fatalf("tr=%s records=%d", tr, len(records))
	}
	r := records[0]
	if r.RSYM != "DNASAAPL" || r.SYMB != "AAPL" || !r.books {
		t.Fatalf("record = %+v", r)
	}
	pt := r.providerTime()
	if pt["xymd"] != "20261128" || pt["xhms"] != "160015" || pt["kymd"] != "20261129" || pt["khms"] != "060015" {
		t.Fatalf("provider time = %v", pt)
	}
	if _, ok := pt["tymd"]; ok {
		t.Fatal("book record must not carry tymd")
	}

	tr, records, err = parseOverseasFrame(usTradeFrame(t, "DNYSBRK/B", "BRK/B"))
	if err != nil {
		t.Fatal(err)
	}
	if tr != TRUSTrade || len(records) != 1 {
		t.Fatalf("tr=%s records=%d", tr, len(records))
	}
	r = records[0]
	if r.TYMD != "20261127" || r.books {
		t.Fatalf("record = %+v", r)
	}
	pt = r.providerTime()
	for key, want := range map[string]string{
		"tymd": "20261127", "xymd": "20261128", "xhms": "160020",
		"kymd": "20261129", "khms": "060020",
	} {
		if pt[key] != want {
			t.Fatalf("provider time %s = %q, want %q (%v)", key, pt[key], want, pt)
		}
	}

	if _, _, err := parseOverseasFrame([]byte("0|H0STASP0|1|x")); !errors.Is(err, ErrUnsupportedTR) {
		t.Fatalf("domestic TR: %v", err)
	}
	if _, _, err := parseOverseasFrame([]byte("1|HDFSASP0|1|x")); !errors.Is(err, ErrEncrypted) {
		t.Fatalf("encrypted: %v", err)
	}
	if _, _, err := parseOverseasFrame([]byte("0|HDFSASP0|1|a^b")); !errors.Is(err, ErrMalformed) {
		t.Fatalf("short record: %v", err)
	}
}

func TestKRBookAndTradeLines(t *testing.T) {
	slots := sharedBudget(t, 40, "fills", "books")
	targets := []Target{{Market: MarketKR, Symbol: "005930", Venue: "KRX"}}
	lane, _, dir := newLane(t, targets, slots, func() time.Time { return day1 })
	session := &fakeSession{}
	lane.Attach(context.Background(), session)
	calls := session.calls()
	if len(calls) != 2 || calls[0] != "H0STASP0:005930" || calls[1] != "H0STCNT0:005930" {
		t.Fatalf("subscriptions = %v", calls)
	}
	lane.Handle(ws.Event{TR: TRKRBook, Raw: krBookFrame(t, "005930", "093015"), ReceivedAt: day1})
	lane.Handle(ws.Event{TR: TRKRTrade, Raw: krTradeFrame(t, "005930", "093016"), ReceivedAt: day1})
	lane.Close()

	books := readDayFile(t, dir, StreamBook, "2026-11-28", MarketKR)
	if len(books) != 2 || books[0].Kind != "resync" || books[0].Reason != "attach" || books[1].Kind != "book" || books[1].Symbol != "005930" || books[1].Venue != "KRX" ||
		books[1].Session != "live" || books[1].TR != TRKRBook || books[1].ProviderTime["hour"] != "093015" ||
		!strings.HasPrefix(books[1].Raw, "0|H0STASP0|") || books[1].ReceivedAt.IsZero() {
		t.Fatalf("book lines = %+v", books)
	}
	trades := readDayFile(t, dir, StreamTrade, "2026-11-28", MarketKR)
	if len(trades) != 2 || trades[0].Reason != "attach" || trades[1].Kind != "trade" || trades[1].ProviderTime["hour"] != "093016" {
		t.Fatalf("trade lines = %+v", trades)
	}
	stats := lane.Stats()
	if stats.Written != 4 || stats.Dropped != 0 {
		t.Fatalf("stats = %+v", stats)
	}
	if s := stats.Symbols["H0STASP0:005930"]; s == nil || s.FramesMinute != 1 || s.LastReceive.IsZero() {
		t.Fatalf("symbol stats = %+v", stats.Symbols)
	}
}

func TestUSSymbolDBDotFormat(t *testing.T) {
	slots := sharedBudget(t, 40, "fills")
	targets := []Target{{Market: MarketUS, Symbol: "BRK.B", Venue: "NYSE"}}
	lane, _, dir := newLane(t, targets, slots, func() time.Time { return day1 })
	session := &fakeSession{}
	lane.Attach(context.Background(), session)
	// The realtime key is D + three-letter venue + KIS-form symbol.
	calls := session.calls()
	if len(calls) != 2 || calls[0] != "HDFSASP0:DNYSBRK/B" || calls[1] != "HDFSCNT0:DNYSBRK/B" {
		t.Fatalf("subscriptions = %v", calls)
	}
	lane.Handle(ws.Event{TR: TRUSBook, Raw: usBookFrame(t, "DNYSBRK/B", "BRK/B"), ReceivedAt: day1})
	lane.Handle(ws.Event{TR: TRUSTrade, Raw: usTradeFrame(t, "DNYSBRK/B", "BRK/B"), ReceivedAt: day1})
	lane.Close()

	books := readDayFile(t, dir, StreamBook, "2026-11-28", MarketUS)
	if len(books) != 2 || books[0].Kind != "resync" || books[0].Reason != "attach" ||
		books[1].Symbol != "BRK.B" || books[1].Venue != "NYSE" || books[1].Kind != "book" {
		t.Fatalf("book lines = %+v", books)
	}
	trades := readDayFile(t, dir, StreamTrade, "2026-11-28", MarketUS)
	if len(trades) != 2 || trades[0].Reason != "attach" || trades[1].Symbol != "BRK.B" || trades[1].ProviderTime["tymd"] != "20261127" ||
		trades[1].ProviderTime["xhms"] != "160020" {
		t.Fatalf("trade lines = %+v", trades)
	}
}

func TestBudgetRefusalKeepsExistingSlots(t *testing.T) {
	// Capacity 4: fills + safety 2 leave one free slot. A promoted quote
	// symbol holds it; the recorder's two registrations must be refused, and
	// nothing else may lose its slot.
	slots := sharedBudget(t, 4, "fills")
	promoted, err := slots.Admit("quotes-005930", 5)
	if err != nil || promoted != "" {
		t.Fatalf("promoted admit: %v %q", err, promoted)
	}
	targets := []Target{{Market: MarketKR, Symbol: "005930", Venue: "KRX"}}
	lane, _, _ := newLane(t, targets, slots, time.Now)
	session := &fakeSession{}
	lane.Attach(context.Background(), session)
	lane.Close()

	if got := session.calls(); len(got) != 0 {
		t.Fatalf("subscriptions = %v, want none", got)
	}
	if stats := lane.Stats(); stats.Refused != 2 {
		t.Fatalf("stats = %+v, want 2 refusals", stats)
	}
	held := map[string]bool{}
	for _, h := range slots.Held() {
		held[h.ID] = true
	}
	for _, want := range []string{"fills", "safety-1", "safety-2", "quotes-005930"} {
		if !held[want] {
			t.Fatalf("slot %s lost; held = %v", want, slots.Held())
		}
	}
}

func TestTapeAdmissionNeverDemotes(t *testing.T) {
	// Capacity 4: fills + the two safety slots leave one free slot, which the
	// recorder's first registration takes at priority 0; the second is
	// refused, and no fixed or promoted entry loses its slot.
	slots := sharedBudget(t, 4, "fills")
	targets := []Target{{Market: MarketKR, Symbol: "005930", Venue: "KRX"}}
	lane, _, _ := newLane(t, targets, slots, time.Now)
	session := &fakeSession{}
	lane.Attach(context.Background(), session)
	if got := session.calls(); len(got) != 1 || got[0] != "H0STASP0:005930" {
		t.Fatalf("subscriptions = %v, want the book TR only", got)
	}
	if stats := lane.Stats(); stats.Refused != 1 {
		t.Fatalf("stats = %+v, want 1 refusal", stats)
	}
	held := map[string]bool{}
	for _, h := range slots.Held() {
		held[h.ID] = true
	}
	for _, want := range []string{"fills", "safety-1", "safety-2"} {
		if !held[want] {
			t.Fatalf("fixed slot %s lost; held = %v", want, slots.Held())
		}
	}
	lane.Close()
}

func TestDayRollGzipsClosedDay(t *testing.T) {
	slots := sharedBudget(t, 40, "fills")
	targets := []Target{{Market: MarketKR, Symbol: "005930", Venue: "KRX"}}
	lane, _, dir := newLane(t, targets, slots, func() time.Time { return day1 })
	lane.Attach(context.Background(), &fakeSession{})
	lane.Handle(ws.Event{TR: TRKRTrade, Raw: krTradeFrame(t, "005930", "093016"), ReceivedAt: day1})
	lane.Handle(ws.Event{TR: TRKRTrade, Raw: krTradeFrame(t, "005930", "093017"), ReceivedAt: day2})
	lane.Close()

	raw := filepath.Join(dir, StreamTrade, "2026-11-28", MarketKR+".jsonl")
	if _, err := os.Stat(raw); !os.IsNotExist(err) {
		t.Fatalf("day1 plain file should be gone, err=%v", err)
	}
	gz, err := gzip.NewReader(mustOpen(t, raw+".gz"))
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(gz)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), "\"hour\":\"093016\"") {
		t.Fatalf("gzipped day1 = %s", data)
	}
	readDayFile(t, dir, StreamTrade, "2026-11-29", MarketKR)
}

func mustOpen(t *testing.T, path string) *os.File {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })
	return f
}

func TestReconnectWritesResyncLine(t *testing.T) {
	slots := sharedBudget(t, 40, "fills")
	targets := []Target{{Market: MarketKR, Symbol: "005930", Venue: "KRX"}}
	lane, _, dir := newLane(t, targets, slots, func() time.Time { return day1 })
	lane.Attach(context.Background(), &fakeSession{})
	lane.Reconnected()
	lane.Close()

	for _, stream := range []string{StreamBook, StreamTrade} {
		lines := readDayFile(t, dir, stream, day1.Format(time.DateOnly), MarketKR)
		if len(lines) != 2 || lines[0].Kind != "resync" || lines[0].Reason != "attach" || lines[1].Kind != "resync" || lines[1].Reason != "reconnect" || lines[1].Symbol != "005930" {
			t.Fatalf("%s lines = %+v", stream, lines)
		}
	}
	if lane.Stats().Reconnects != 1 {
		t.Fatal("reconnect count")
	}
}

func TestMalformedFrameRecordedAsEvidence(t *testing.T) {
	slots := sharedBudget(t, 40, "fills")
	targets := []Target{{Market: MarketKR, Symbol: "005930", Venue: "KRX"}}
	lane, _, dir := newLane(t, targets, slots, func() time.Time { return day1 })
	lane.Attach(context.Background(), &fakeSession{})
	lane.Handle(ws.Event{TR: TRKRBook, Raw: []byte("0|H0STASP0|1|bad^fields"), ReceivedAt: day1})
	lane.Close()
	lines := readDayFile(t, dir, StreamBook, "2026-11-28", MarketKR)
	if len(lines) != 2 || lines[0].Reason != "attach" || lines[1].Kind != "frame_error" {
		t.Fatalf("lines = %+v", lines)
	}
	if lines[1].Raw == "" {
		t.Fatal("frame_error line must carry the raw frame for triage")
	}
}

func TestLaneDemotionEvictsWireRegistration(t *testing.T) {
	slots := sharedBudget(t, 5, "fills")
	targets := []Target{{Market: MarketKR, Symbol: "005930", Venue: "KRX"}}
	lane, _, _ := newLane(t, targets, slots, func() time.Time { return day1 })
	session := &fakeSession{}
	result := lane.Attach(context.Background(), session)
	if result.Admitted != 2 {
		t.Fatalf("attach result = %+v", result)
	}
	// A higher-priority lane joins: the budget demotes one tape slot, and the
	// lane must remove that wire registration instead of ghost-listening.
	if _, err := slots.Admit("higher-priority", 1); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		if unsubs := session.unsubs(); len(unsubs) == 1 &&
			(unsubs[0] == TRKRBook+":005930" || unsubs[0] == TRKRTrade+":005930") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("demoted registration never left the wire: %v", session.unsubs())
		}
		time.Sleep(5 * time.Millisecond)
	}
	if evicted := lane.Stats().Evicted; evicted != 1 {
		t.Fatalf("evicted = %d", evicted)
	}
	lane.Close()
}

func TestLaneSubscribeRollbackFailureRetainsSlot(t *testing.T) {
	slots := sharedBudget(t, 4, "fills")
	targets := []Target{{Market: MarketKR, Symbol: "005930", Venue: "KRX"}}
	lane, _, _ := newLane(t, targets, slots, func() time.Time { return day1 })
	session := &fakeSession{
		subscribeErr:   errors.New("subscribe refused"),
		unsubscribeErr: errors.New("unsubscribe refused"),
	}
	result := lane.Attach(context.Background(), session)
	if result.Admitted != 0 || result.Failed == 0 {
		t.Fatalf("attach result = %+v", result)
	}
	// The failed rollback unsubscribe leaves the slot charged, so the shared
	// budget cannot hand out capacity the broker may still hold.
	var held []string
	for _, h := range slots.Held() {
		held = append(held, h.ID)
	}
	found := false
	for _, h := range held {
		if h == slotID(TRKRBook, "005930") {
			found = true
		}
	}
	if !found {
		t.Fatalf("slot released though rollback unsubscribe failed: %v", held)
	}
	lane.Close()
}

func TestLaneCloseRetainsSlotOnUnsubscribeFailure(t *testing.T) {
	slots := sharedBudget(t, 5, "fills")
	targets := []Target{{Market: MarketKR, Symbol: "005930", Venue: "KRX"}}
	lane, _, _ := newLane(t, targets, slots, func() time.Time { return day1 })
	session := &fakeSession{unsubscribeErr: errors.New("session gone")}
	lane.Attach(context.Background(), session)
	lane.Close()
	// Both wire unsubscribes failed: the registrations may still be live on
	// the broker, so the slots stay charged instead of freeing capacity the
	// broker could be holding.
	var held []string
	for _, h := range slots.Held() {
		held = append(held, h.ID)
	}
	for _, id := range []string{slotID(TRKRBook, "005930"), slotID(TRKRTrade, "005930")} {
		found := false
		for _, h := range held {
			if h == id {
				found = true
			}
		}
		if !found {
			t.Fatalf("slot %s released though Close's unsubscribe failed: %v", id, held)
		}
	}
}

func TestLaneAttachReportsRefusals(t *testing.T) {
	slots := sharedBudget(t, 3, "fills")
	targets := []Target{{Market: MarketKR, Symbol: "005930", Venue: "KRX"}}
	lane, _, _ := newLane(t, targets, slots, func() time.Time { return day1 })
	result := lane.Attach(context.Background(), &fakeSession{})
	if result.Admitted != 0 || result.Refused != 2 || result.Failed != 0 {
		t.Fatalf("attach result = %+v", result)
	}
	lane.Close()
}

func TestLaneMirrorNilRedisIsSafe(t *testing.T) {
	lane, _, _ := newLane(t, []Target{{Market: MarketKR, Symbol: "005930", Venue: "KRX"}},
		sharedBudget(t, 40, "fills"), func() time.Time { return day1 })
	lane.mirrorOne(writeItem{StreamBook, MarketKR, recordLine{Kind: "book", ReceivedAt: day1}})
}

func TestLaneMirrorQueueFullDrops(t *testing.T) {
	dir := t.TempDir()
	sink, err := recording.NewSink(dir, StreamBook, StreamTrade)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { sink.Close() })
	mr, r := testutil.Redis(t)
	t.Cleanup(func() { r.Close(); mr.Close() })
	lane, err := New(Config{
		Targets: []Target{{Market: MarketKR, Symbol: "005930", Venue: "KRX"}},
		Slots:   sharedBudget(t, 40, "fills"),
		Session: "live", Sink: sink, Buffer: 1, Redis: r,
		Now: func() time.Time { return day1 },
	})
	if err != nil {
		t.Fatal(err)
	}
	item := writeItem{StreamBook, MarketKR, recordLine{Kind: "book", ReceivedAt: day1}}
	lane.writeOne(item)
	lane.writeOne(item)
	if got := lane.Stats().MirrorDropped; got != 1 {
		t.Fatalf("mirror dropped = %d", got)
	}
	lane.mirrorOne(item)
}

// startupSocket and startupDialer exercise the lane through a real ws.Conn
// while keeping all traffic in memory.
type startupSocket struct {
	server *startupDialer
	index  int
	in     chan []byte
	closed chan struct{}
	once   sync.Once
}

func (s *startupSocket) Read(ctx context.Context) ([]byte, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-s.closed:
		return nil, io.EOF
	case frame := <-s.in:
		return frame, nil
	}
}

func (s *startupSocket) Write(_ context.Context, frame []byte) error {
	var request struct {
		Header struct {
			TRType string `json:"tr_type"`
		} `json:"header"`
		Body struct {
			Input struct {
				TR  string `json:"tr_id"`
				Key string `json:"tr_key"`
			} `json:"input"`
		} `json:"body"`
	}
	if err := json.Unmarshal(frame, &request); err != nil {
		return err
	}
	s.server.mu.Lock()
	s.server.writes = append(s.server.writes, startupWrite{s.index, request.Header.TRType, request.Body.Input.TR, request.Body.Input.Key})
	cancel := s.server.cancelFirst
	s.server.mu.Unlock()
	if s.index == 0 && request.Body.Input.TR == TRKRBook && request.Body.Input.Key == "005930" {
		cancel()
		return nil
	}
	ack := []byte(`{"header":{"tr_id":"` + request.Body.Input.TR + `"},"body":{"rt_cd":"0"}}`)
	select {
	case s.in <- ack:
	case <-s.closed:
	}
	return nil
}
func (s *startupSocket) WriteControl(context.Context, int, []byte) error { return nil }
func (s *startupSocket) Close() error {
	s.once.Do(func() { close(s.closed) })
	return nil
}

type startupWrite struct {
	socket        int
	kind, tr, key string
}

type startupDialer struct {
	mu          sync.Mutex
	count       int
	writes      []startupWrite
	cancelFirst context.CancelFunc
}

func (d *startupDialer) Dial(context.Context, string) (ws.Transport, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	s := &startupSocket{server: d, index: d.count, in: make(chan []byte, 16), closed: make(chan struct{})}
	d.count++
	return s, nil
}

type startupApproval struct{}

func (startupApproval) ApprovalKey(context.Context) (string, error) { return "fixture", nil }
func (startupApproval) Reissue(context.Context) (string, error)     { return "fixture", nil }

type startupClock struct {
	started chan struct{}
	release chan time.Time
	once    sync.Once
}

func (c *startupClock) Now() time.Time { return time.Now() }
func (c *startupClock) After(time.Duration) <-chan time.Time {
	c.once.Do(func() { close(c.started) })
	return c.release
}

type startupSession struct {
	*ws.Conn
	server       *startupDialer
	retryStarted chan struct{}
	mu           sync.Mutex
	tradeCalls   int
}

func (s *startupSession) Subscribe(ctx context.Context, tr, key string) error {
	if tr == TRKRBook && key == "005930" {
		var cancel context.CancelFunc
		ctx, cancel = context.WithCancel(ctx)
		defer cancel()
		s.server.mu.Lock()
		s.server.cancelFirst = cancel
		s.server.mu.Unlock()
	}
	if tr == TRKRTrade && key == "005930" {
		s.mu.Lock()
		s.tradeCalls++
		if s.tradeCalls == 2 {
			close(s.retryStarted)
		}
		s.mu.Unlock()
	}
	return s.Conn.Subscribe(ctx, tr, key)
}
func (s *startupSession) UnsubscribeUnheld(ctx context.Context, tr, key string) error {
	return s.Conn.Unsubscribe(ctx, tr, key)
}

func TestAttachContinuesAfterReconnectOutlastsSubscribeTimeout(t *testing.T) {
	server := &startupDialer{}
	clock := &startupClock{started: make(chan struct{}), release: make(chan time.Time, 1)}
	conn, err := ws.Dial(t.Context(), ws.Config{Endpoint: ws.EndpointVTS, Approval: startupApproval{}, Dialer: server, Clock: clock})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	slots := sharedBudget(t, 6)
	targets := []Target{{Market: MarketKR, Venue: "KRX", Symbol: "005930"}, {Market: MarketKR, Venue: "KRX", Symbol: "000660"}}
	lane, _, _ := newLane(t, targets, slots, time.Now)
	t.Cleanup(lane.Close)
	done := make(chan AttachResult, 1)
	session := &startupSession{Conn: conn, server: server, retryStarted: make(chan struct{})}
	go func() { done <- lane.Attach(t.Context(), session) }()
	select {
	case <-clock.started:
	case <-time.After(time.Second):
		t.Fatal("reconnect backoff did not start")
	}
	// Wait until the next pair's first per-request timeout has expired and
	// the lane actually starts another attempt, with the socket still away.
	select {
	case <-session.retryStarted:
	case result := <-done:
		t.Fatalf("attach stopped during reconnect: %+v", result)
	case <-time.After(subscribeTimeout + 2*time.Second):
		t.Fatal("the never-sent subscription was not retried")
	}
	for _, held := range slots.Held() {
		if held.ID == slotID(TRKRBook, "005930") {
			t.Fatal("the failed first subscription retained its rollback slot")
		}
	}
	clock.release <- time.Now()
	select {
	case result := <-done:
		if result.Failed != 1 || result.Admitted != 3 || result.Refused != 0 {
			t.Fatalf("attach result = %+v, want one failure and three admitted", result)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("attach did not resume on the replacement socket")
	}
	server.mu.Lock()
	writes := append([]startupWrite(nil), server.writes...)
	server.mu.Unlock()
	for _, pair := range [][2]string{{TRKRTrade, "005930"}, {TRKRBook, "000660"}, {TRKRTrade, "000660"}} {
		found := false
		for _, write := range writes {
			if write.socket == 1 && write.kind == "1" && write.tr == pair[0] && write.key == pair[1] {
				found = true
			}
		}
		if !found {
			t.Errorf("replacement socket never subscribed %s %s", pair[0], pair[1])
		}
	}
}
