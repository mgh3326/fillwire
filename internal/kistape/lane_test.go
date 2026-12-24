package kistape

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mgh3326/fillwire/internal/bookfeed"
	"github.com/mgh3326/fillwire/internal/gokis/kis/ws"
	"github.com/mgh3326/fillwire/internal/kisquote"
	"github.com/mgh3326/fillwire/internal/ratebudget"
	"github.com/mgh3326/fillwire/internal/recording"
	"github.com/mgh3326/fillwire/internal/testutil"
	"github.com/redis/go-redis/v9"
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
	if len(books) != 1 || books[0].Kind != "book" || books[0].Symbol != "005930" || books[0].Venue != "KRX" ||
		books[0].Session != "live" || books[0].TR != TRKRBook || books[0].ProviderTime["hour"] != "093015" ||
		!strings.HasPrefix(books[0].Raw, "0|H0STASP0|") || books[0].ReceivedAt.IsZero() {
		t.Fatalf("book lines = %+v", books)
	}
	trades := readDayFile(t, dir, StreamTrade, "2026-11-28", MarketKR)
	if len(trades) != 1 || trades[0].Kind != "trade" || trades[0].ProviderTime["hour"] != "093016" {
		t.Fatalf("trade lines = %+v", trades)
	}
	stats := lane.Stats()
	if stats.Written != 2 || stats.Dropped != 0 {
		t.Fatalf("stats = %+v", stats)
	}
	if s := stats.Symbols["H0STASP0:005930"]; s == nil || s.FramesMinute != 1 || s.LastReceive.IsZero() {
		t.Fatalf("symbol stats = %+v", stats.Symbols)
	}
}

func TestUSSymbolDBDotFormat(t *testing.T) {
	slots := sharedBudget(t, 40, "fills")
	targets := []Target{{Market: MarketUS, Symbol: "BRK.B", Venue: "NYSE"}}
	lane, _, dir := newLane(t, targets, slots, time.Now)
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
	if len(books) != 1 || books[0].Symbol != "BRK.B" || books[0].Venue != "NYSE" || books[0].Kind != "book" {
		t.Fatalf("book lines = %+v", books)
	}
	trades := readDayFile(t, dir, StreamTrade, "2026-11-28", MarketUS)
	if len(trades) != 1 || trades[0].Symbol != "BRK.B" || trades[0].ProviderTime["tymd"] != "20261127" ||
		trades[0].ProviderTime["xhms"] != "160020" {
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
	lane, _, dir := newLane(t, targets, slots, time.Now)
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
	lane, _, dir := newLane(t, targets, slots, time.Now)
	lane.Attach(context.Background(), &fakeSession{})
	lane.Reconnected()
	lane.Close()

	for _, stream := range []string{StreamBook, StreamTrade} {
		lines := readDayFile(t, dir, stream, time.Now().UTC().Format("2006-01-02"), MarketKR)
		if len(lines) != 1 || lines[0].Kind != "resync" || lines[0].Reason != "reconnect" || lines[0].Symbol != "005930" {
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
	lane, _, dir := newLane(t, targets, slots, time.Now)
	lane.Attach(context.Background(), &fakeSession{})
	lane.Handle(ws.Event{TR: TRKRBook, Raw: []byte("0|H0STASP0|1|bad^fields"), ReceivedAt: day1})
	lane.Close()
	lines := readDayFile(t, dir, StreamBook, "2026-11-28", MarketKR)
	if len(lines) != 1 || lines[0].Kind != "frame_error" {
		t.Fatalf("lines = %+v", lines)
	}
	if lines[0].Raw == "" {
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

func TestRefreshTargetsDiff(t *testing.T) {
	ctx := context.Background()
	targets := []Target{
		{Market: MarketKR, Venue: "KRX", Symbol: "005930"},
		{Market: MarketKR, Venue: "KRX", Symbol: "000660"},
	}
	responses := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("market") == MarketUS {
			response := <-responses
			if response == "" {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			_, _ = io.WriteString(w, response)
			return
		}
		_, _ = io.WriteString(w, `{"targeted_symbols":["000660","041510","035420"]}`)
	}))
	defer server.Close()
	slots := sharedBudget(t, 8, "fills")
	if _, err := slots.Admit("auction", 0); err != nil {
		t.Fatal(err)
	}
	lane, _, _ := newLane(t, targets, slots, func() time.Time {
		return time.Date(2026, 12, 4, 3, 0, 0, 0, time.UTC)
	})
	lane.cfg.FetchTargets = func(ctx context.Context) ([]Target, error) {
		return FetchTargets(ctx, nil, server.URL, "", "", nil, nil)
	}
	lane.cfg.RefreshInterval = time.Hour
	session := &fakeSession{}
	defer lane.Close()
	if got := lane.Attach(ctx, session); got.Admitted != 4 {
		t.Fatalf("initial attach = %+v", got)
	}

	refresh := func(response string) {
		t.Helper()
		responses <- response
		targets = lane.refreshTargets(ctx, session, targets)
	}
	checkCalls := func(added, removed []string) {
		t.Helper()
		if got := session.calls()[4:]; !slices.Equal(got, added) {
			t.Errorf("refresh subscribe calls = %v, want %v", got, added)
		}
		got := session.unsubs()
		slices.Sort(got)
		if !slices.Equal(got, removed) {
			t.Errorf("refresh unsubscribe calls = %v, want %v", got, removed)
		}
		held := slots.Held()
		if len(held) != 8 || !slices.ContainsFunc(held, func(h ratebudget.Held) bool { return h.ID == "auction" }) {
			t.Errorf("shared slots = %+v, want full budget including auction", held)
		}
	}

	// A partial fetch must leave both the previous list and subscriptions in place.
	refresh("")
	checkCalls(nil, nil)
	if targets[0].Symbol != "005930" {
		t.Fatalf("failed refresh changed targets: %+v", targets)
	}

	added := []string{TRKRBook + ":041510", TRKRTrade + ":041510"}
	removed := []string{TRKRBook + ":005930", TRKRTrade + ":005930"}
	refresh(`{"targeted_symbols":[]}`)
	checkCalls(added, removed)
	if len(targets) != 3 || targets[1].Symbol != "041510" {
		t.Fatalf("valid refresh did not update targets: %+v", targets)
	}

	refresh(`{"targeted_symbols":[]}`)
	checkCalls(added, removed)
	refresh(`{"targets":[{"market":"kr","symbol":"000660","venue":"KRX"}]}`)
	checkCalls(added, removed)
	if len(targets) != 3 {
		t.Fatalf("duplicate response changed targets: %+v", targets)
	}
}

func TestURLTapeRefreshRunsDuringSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		initial := []Target{{Market: MarketKR, Venue: "KRX", Symbol: "005930"}}
		slots := sharedBudget(t, 8, "fills")
		lane, _, _ := newLane(t, initial, slots, func() time.Time {
			return time.Date(2026, 12, 4, 3, 0, 0, 0, time.UTC)
		})
		lane.cfg.RefreshInterval = time.Minute
		lane.cfg.FetchTargets = func(context.Context) ([]Target, error) {
			return []Target{{Market: MarketKR, Venue: "KRX", Symbol: "041510"}}, nil
		}
		session := &fakeSession{}
		defer lane.Close()
		lane.Attach(t.Context(), session)
		synctest.Wait()

		time.Sleep(time.Minute - time.Second)
		synctest.Wait()
		if got := session.calls(); len(got) != 2 {
			t.Fatalf("subscriptions before refresh = %v", got)
		}

		time.Sleep(time.Second)
		synctest.Wait()
		want := []string{TRKRBook + ":005930", TRKRTrade + ":005930", TRKRBook + ":041510", TRKRTrade + ":041510"}
		if got := session.calls(); !slices.Equal(got, want) {
			t.Fatalf("subscriptions after refresh = %v, want %v", got, want)
		}
		if got := session.unsubs(); len(got) != 2 {
			t.Fatalf("unsubscriptions after refresh = %v", got)
		}
	})
}

type recoverySession struct {
	fakeSession
	rejectUnheld bool
}

func (s *recoverySession) UnsubscribeUnheld(ctx context.Context, tr, key string) error {
	s.mu.Lock()
	reject := s.rejectUnheld
	s.mu.Unlock()
	if reject && tr == TRKRBook && key == "005930" {
		return &ws.SubscribeError{TR: tr, RTCD: "1"}
	}
	return s.fakeSession.UnsubscribeUnheld(ctx, tr, key)
}

func TestRefreshRecoversUnconfirmedSubscriptions(t *testing.T) {
	for _, tc := range []struct {
		name         string
		reconnect    bool
		rejectUnheld bool
	}{
		{name: "next refresh"},
		{name: "reconnect", reconnect: true},
		{name: "rejection proof", rejectUnheld: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				initial := []Target{{Market: MarketKR, Venue: "KRX", Symbol: "005930"}}
				replacement := []Target{{Market: MarketKR, Venue: "KRX", Symbol: "041510"}}
				slots := sharedBudget(t, 7, "fills")
				lane, _, _ := newLane(t, initial, slots, func() time.Time {
					return time.Date(2026, 12, 4, 3, 0, 0, 0, time.UTC)
				})
				lane.cfg.FetchTargets = func(context.Context) ([]Target, error) { return replacement, nil }
				lane.cfg.RefreshInterval = time.Minute
				session := &recoverySession{}
				defer lane.Close()
				lane.Attach(t.Context(), session)
				synctest.Wait()

				session.mu.Lock()
				session.subscribeErr = errors.New("connection closed")
				session.unsubscribeErr = session.subscribeErr
				session.mu.Unlock()
				time.Sleep(time.Minute)
				synctest.Wait()
				if got := len(slots.Held()); got != 7 {
					t.Fatalf("during outage held slots = %d, want 7", got)
				}

				session.mu.Lock()
				session.subscribeErr, session.unsubscribeErr = nil, nil
				session.rejectUnheld = tc.rejectUnheld
				session.mu.Unlock()
				if tc.reconnect {
					lane.Reconnected()
					synctest.Wait()
					if got := len(slots.Held()); got != 3 {
						t.Errorf("after reconnect held slots = %d, want only 3 reservations", got)
					}
				}
				time.Sleep(time.Minute)
				synctest.Wait()

				want := []string{TRKRBook + ":005930", TRKRTrade + ":005930", TRKRBook + ":041510", TRKRTrade + ":041510"}
				if tc.rejectUnheld {
					want = slices.Insert(want, 2, TRKRBook+":005930")
				}
				if got := session.calls(); !slices.Equal(got, want) {
					t.Errorf("subscriptions after recovery = %v, want %v", got, want)
				}
				if got := len(slots.Held()); got != 5 {
					t.Errorf("after recovery held slots = %d, want 5", got)
				}
			})
		})
	}
}

func TestRefreshRegularSubscriptionsReclaimOwnNXTSlots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		initial := []Target{
			{Market: MarketKR, Venue: "KRX", Symbol: "005930", NXTEligible: true},
			{Market: MarketKR, Venue: "KRX", Symbol: "000660", NXTEligible: true},
		}
		slots := sharedBudget(t, 10, "fills")
		if _, err := slots.Admit("auction", 0); err != nil {
			t.Fatal(err)
		}
		lane, _, _ := newLane(t, initial, slots, func() time.Time { return nxtAt(15, 40) })
		lane.cfg.PreserveAfternoonTrades = true
		lane.cfg.FetchTargets = func(context.Context) ([]Target, error) {
			return append(initial, Target{Market: MarketKR, Venue: "KRX", Symbol: "041510"}), nil
		}
		lane.cfg.RefreshInterval = time.Minute
		session := &fakeSession{}
		defer lane.Close()
		lane.Attach(t.Context(), session)
		synctest.Wait()
		if got := len(slots.Held()); got != 10 {
			t.Fatalf("before refresh held slots = %d, want 10 including NXT", got)
		}

		time.Sleep(time.Minute)
		synctest.Wait()

		want := []string{TRKRBook + ":041510", TRKRTrade + ":041510"}
		if got := session.calls()[6:]; !slices.Equal(got, want) {
			t.Errorf("refresh subscribe calls = %v, want %v", got, want)
		}
		removed := session.unsubs()
		slices.Sort(removed)
		wantRemoved := []string{TRNXTBook + ":000660", TRNXTBook + ":005930"}
		if !slices.Equal(removed, wantRemoved) {
			t.Errorf("refresh unsubscribe calls = %v, want %v", removed, wantRemoved)
		}
		held := slots.Held()
		if len(held) != 10 || !slices.ContainsFunc(held, func(h ratebudget.Held) bool { return h.ID == "auction" }) {
			t.Errorf("shared slots = %+v, want full budget including auction", held)
		}
	})
}

// unsubscribeOutageSession fails every unsubscribe while outage is set and
// records each attempt, so a test can count releases that were tried.
type unsubscribeOutageSession struct {
	fakeSession
	outage   bool
	attempts []string
}

func (s *unsubscribeOutageSession) Unsubscribe(ctx context.Context, tr, key string) error {
	s.mu.Lock()
	s.attempts = append(s.attempts, tr+":"+key)
	down := s.outage
	s.mu.Unlock()
	if down {
		return errors.New("connection closed")
	}
	return s.fakeSession.Unsubscribe(ctx, tr, key)
}

func (s *unsubscribeOutageSession) UnsubscribeUnheld(ctx context.Context, tr, key string) error {
	return s.Unsubscribe(ctx, tr, key)
}

func (s *unsubscribeOutageSession) setOutage(down bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.outage = down
}

func (s *unsubscribeOutageSession) attemptLog() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.attempts...)
}

// A failed NXT release for room ends the NXT releases for that refresh: the
// other NXT books stay registered, and the next refresh gives the slot back.
func TestRefreshStopsNXTReleasesAfterFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		initial := []Target{
			{Market: MarketKR, Venue: "KRX", Symbol: "005930", NXTEligible: true},
			{Market: MarketKR, Venue: "KRX", Symbol: "000660", NXTEligible: true},
		}
		grown := append(slices.Clone(initial),
			Target{Market: MarketKR, Venue: "KRX", Symbol: "041510"},
			Target{Market: MarketKR, Venue: "KRX", Symbol: "035420"},
		)
		// 3 reserved for the session, plus two regular pairs and two NXT books.
		slots := sharedBudget(t, 9, "fills")
		lane, _, _ := newLane(t, initial, slots, func() time.Time { return nxtAt(15, 40) })
		lane.cfg.PreserveAfternoonTrades = true
		lane.cfg.FetchTargets = func(context.Context) ([]Target, error) { return grown, nil }
		lane.cfg.RefreshInterval = time.Minute
		session := &unsubscribeOutageSession{}
		defer lane.Close()
		lane.Attach(t.Context(), session)
		synctest.Wait()
		if got := len(slots.Held()); got != 9 {
			t.Fatalf("before refresh held slots = %d, want 9", got)
		}
		initialCalls := len(session.calls())

		session.setOutage(true)
		time.Sleep(time.Minute)
		synctest.Wait()

		// Exactly one NXT release is tried: the first victim, 005930, fails.
		if got, want := session.attemptLog(), []string{TRNXTBook + ":005930"}; !slices.Equal(got, want) {
			t.Errorf("unsubscribe attempts during outage = %v, want %v", got, want)
		}
		if got := len(session.calls()); got != initialCalls {
			t.Errorf("subscribe calls during outage = %d, want %d (no new regular subscription admitted)", got, initialCalls)
		}
		held := slots.Held()
		if !slices.ContainsFunc(held, func(h ratebudget.Held) bool { return h.ID == slotID(TRNXTBook, "000660") }) {
			t.Errorf("NXT 000660 released after a failed release; held = %+v", held)
		}
		if got := len(held); got != 9 {
			t.Errorf("during outage held slots = %d, want 9", got)
		}

		session.setOutage(false)
		time.Sleep(time.Minute)
		synctest.Wait()

		// The next refresh's sweep confirms 005930's removal and gives its slot
		// back; the regular C trade then releases 000660 for room, and C's book
		// takes the freed slot.
		wantAttempts := []string{TRNXTBook + ":005930", TRNXTBook + ":005930", TRNXTBook + ":000660"}
		if got := session.attemptLog(); !slices.Equal(got, wantAttempts) {
			t.Errorf("unsubscribe attempts after recovery = %v, want %v", got, wantAttempts)
		}
		want := []string{TRKRBook + ":041510", TRKRTrade + ":041510"}
		if got := session.calls()[initialCalls:]; !slices.Equal(got, want) {
			t.Errorf("subscriptions after recovery = %v, want %v", got, want)
		}
		if got := len(slots.Held()); got != 9 {
			t.Errorf("after recovery held slots = %d, want 9", got)
		}
	})
}

// Only a domestic book that stratrun's reader can decode reaches
// book:kis:<symbol>, bounded by the mirror's MAXLEN; the tape keeps every line.
func TestMirrorPublishesBooksBounded(t *testing.T) {
	sink, err := recording.NewSink(t.TempDir(), StreamBook, StreamTrade)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { sink.Close() })
	mr, r := testutil.Redis(t)
	t.Cleanup(func() { r.Close(); mr.Close() })
	lane, err := New(Config{
		Targets: []Target{
			{Market: MarketKR, Symbol: "005930", Venue: "KRX"},
			{Market: MarketUS, Symbol: "AAPL", Venue: "NASD"},
		},
		Slots: sharedBudget(t, 40, "fills"), Session: "mock", Sink: sink, Redis: r, MaxLen: 2,
		Now: func() time.Time { return day1 },
	})
	if err != nil {
		t.Fatal(err)
	}
	session := &fakeSession{}
	if got := lane.Attach(context.Background(), session); got.Admitted != 4 {
		t.Fatalf("attach = %+v", got)
	}
	defer lane.Close()
	// Before the open every price and size is zero: recorded, not published.
	empty := "0|H0STASP0|1|005930^085959^0" + strings.Repeat("^0", 42)
	lane.Handle(ws.Event{TR: TRKRBook, Raw: []byte(empty), ReceivedAt: day1})
	lane.Handle(ws.Event{TR: TRKRTrade, Raw: krTradeFrame(t, "005930", "100000"), ReceivedAt: day1})
	lane.Handle(ws.Event{TR: TRUSBook, Raw: usBookFrame(t, "DNASAAPL", "AAPL"), ReceivedAt: day1})
	for _, hour := range []string{"100001", "100002", "100003"} {
		lane.Handle(ws.Event{TR: TRKRBook, Raw: krBookFrame(t, "005930", hour), ReceivedAt: day1})
	}
	ctx := context.Background()
	deadline := time.Now().Add(2 * time.Second)
	for r.XLen(ctx, "kistape:kis-book:kr").Val() < 2 || !latestExchangeHour(t, r, "100003") {
		if time.Now().After(deadline) {
			t.Fatalf("mirror did not catch up: keys %v", mr.Keys())
		}
		time.Sleep(5 * time.Millisecond)
	}
	var books []string
	for _, key := range mr.Keys() {
		if strings.HasPrefix(key, "book:") {
			books = append(books, key)
		}
	}
	rows := r.XRange(ctx, "book:kis:005930", "-", "+").Val()
	if !slices.Equal(books, []string{"book:kis:005930"}) || len(rows) != 2 ||
		rows[0].Values["venue"] != "KRX" || rows[0].Values["session"] != "mock" {
		t.Fatalf("book streams %v entries %v", books, rows)
	}
}

func latestExchangeHour(t *testing.T, r *redis.Client, hour string) bool {
	t.Helper()
	snapshot, ok, err := bookfeed.Latest(context.Background(), r, "005930")
	if err != nil {
		t.Fatal(err)
	}
	return ok && snapshot.Exchange.In(bookfeed.KST).Format("150405") == hour
}
