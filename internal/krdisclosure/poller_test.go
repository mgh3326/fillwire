package krdisclosure

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
)

type fakeReceipts struct {
	rows   []Receipt
	err    error
	calls  int
	onRead func()
}

func (f *fakeReceipts) readNewest(_ context.Context, _ time.Time, _ func(string) bool) ([]Receipt, error) {
	f.calls++
	if f.onRead != nil {
		f.onRead()
	}
	return f.rows, f.err
}

type fakeFilings struct {
	head      []map[string]any
	corps     map[string][]map[string]any
	headCalls int
	corpCalls []string
	corpErr   error
	corpErrs  map[string]error
}

func (f *fakeFilings) dayHead(context.Context, time.Time) ([]map[string]any, error) {
	f.headCalls++
	return f.head, nil
}

func (f *fakeFilings) corpDay(_ context.Context, _ time.Time, corp string) ([]map[string]any, error) {
	f.corpCalls = append(f.corpCalls, corp)
	if f.corpErr != nil {
		return nil, f.corpErr
	}
	if err := f.corpErrs[corp]; err != nil {
		return nil, err
	}
	return f.corps[corp], nil
}

type fakeSink struct {
	stored  map[string]bool
	written []Event
	failN   int
}

func (s *fakeSink) existing(_ context.Context, receipts []string) (map[string]bool, error) {
	if s.stored == nil {
		return nil, nil
	}
	out := map[string]bool{}
	for _, r := range receipts {
		if s.stored[r] {
			out[r] = true
		}
	}
	return out, nil
}

func (s *fakeSink) write(_ context.Context, ev Event) (bool, error) {
	if s.failN > 0 {
		s.failN--
		return false, errors.New("insert DART filing: SQLSTATE 40001")
	}
	s.written = append(s.written, ev)
	return true, nil
}

func recordedReceipts(t *testing.T) []Receipt {
	page, err := parseReceiptPage(readFixture(t, "dsac001_20261201_p1.html"))
	if err != nil {
		t.Fatal(err)
	}
	return page.rows
}

func fixtureList(t *testing.T, name string) []map[string]any {
	rows := listRows(t, name)
	out := make([]map[string]any, 0, len(rows))
	for _, r := range rows {
		out = append(out, r)
	}
	return out
}

func newTestPoller(t *testing.T, receipts receiptSource, filings filingSource, out sink, now *time.Time) *poller {
	return &poller{
		receipts: receipts, filings: filings, out: out,
		logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),
		now:            func() time.Time { return *now },
		startCutoff:    time.Date(2026, 12, 1, 8, 30, 0, 0, kst.Zone),
		corpCallsCycle: 10, maxMisses: 3, budget: &memBudget{limit: 100, now: func() time.Time { return *now }},
	}
}

func written(s *fakeSink) map[string]Event {
	out := map[string]Event{}
	for _, ev := range s.written {
		out[ev.SourceEventID] = ev
	}
	return out
}

// The recorded 09:47 page with a 08:30 start window: the evidence filing is
// written with its 08:42 receipt time and the first-receipt clock.
func TestCycleWritesNewFilingsOnceWithReceiptTimes(t *testing.T) {
	now := time.Date(2026, 12, 1, 9, 48, 0, 0, kst.Zone)
	filings := &fakeFilings{
		head:  fixtureList(t, "list_day_20261201_p1.json"),
		corps: map[string][]map[string]any{"00126478": fixtureList(t, "list_corp_00126478_20261201.json")},
	}
	out := &fakeSink{}
	p := newTestPoller(t, &fakeReceipts{rows: recordedReceipts(t)}, filings, out, &now)

	sum, err := p.cycle(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	got := written(out)
	evidence, ok := got["20261201800134"]
	if !ok || evidence.RawPayload["rcept_dt"] != "2026-12-01 08:42:00" || !evidence.FirstReceivedAt.Equal(now) || *evidence.Symbol != "439260" {
		t.Fatalf("evidence filing %+v", evidence)
	}
	if ev := got["20261201000057"]; ev.RawPayload["rcept_dt"] != "2026-12-01 09:47:00" {
		t.Fatalf("newest row %+v", ev)
	}
	if _, ok := got["20261201800196"]; ok || len(out.written) != 4 || sum.Inserted != 4 || sum.Timed != 4 {
		t.Fatalf("written %d, summary %+v", len(out.written), sum)
	}
	// 68 rows: 19 are receipts of other days listed at 07:30 (20261130,
	// 20261109, 20261117, 20261123), 16 are timed before the 08:30 window,
	// 33 are new.
	if sum.OtherDay != 19 || sum.BeforeWindow != 16 || sum.New != 33 || sum.Scraped != 68 || sum.New+sum.BeforeWindow+sum.OtherDay != 68 {
		t.Fatalf("summary %+v", sum)
	}
	// Newest unresolved first: 09:46 has two receipts, the higher number first.
	if filings.headCalls != 1 || len(filings.corpCalls) != 10 || filings.corpCalls[0] != "01060735" || filings.corpCalls[1] != "01210677" {
		t.Fatalf("head %d, corp %v", filings.headCalls, filings.corpCalls)
	}

	// The same page again: nothing is rewritten.
	before := len(out.written)
	for i := 0; i < 5; i++ {
		if _, err := p.cycle(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	// The filer cap left 삼성중공업 (09:06) for a later cycle; it is written
	// once from its filer list, with its own receipt time.
	if len(out.written) != before+1 {
		t.Fatalf("written %d -> %d", before, len(out.written))
	}
	if ev := written(out)["20261201800196"]; ev.RawPayload["rcept_dt"] != "2026-12-01 09:06:00" || *ev.Symbol != "010140" {
		t.Fatalf("filer fallback row %+v", ev)
	}
	// Receipts missing from the official list are dropped after maxMisses
	// cycles, then no keyed call is made.
	if len(p.pending) != 0 {
		t.Fatalf("pending %d", len(p.pending))
	}
	head, corp := filings.headCalls, len(filings.corpCalls)
	if _, err := p.cycle(context.Background()); err != nil {
		t.Fatal(err)
	}
	if filings.headCalls != head || len(filings.corpCalls) != corp {
		t.Fatal("keyed call with nothing pending")
	}
}

func TestCycleSkipsReceiptsTheStoreHolds(t *testing.T) {
	now := time.Date(2026, 12, 1, 8, 43, 0, 0, kst.Zone)
	filings := &fakeFilings{head: fixtureList(t, "list_day_20261201_p1.json")}
	out := &fakeSink{stored: map[string]bool{"20261201800134": true}}
	p := newTestPoller(t, &fakeReceipts{rows: []Receipt{{"20261201800134", "08:42", "00182696"}}}, filings, out, &now)
	sum, err := p.cycle(context.Background())
	if err != nil || sum.AlreadyStored != 1 || len(out.written) != 0 || filings.headCalls != 0 {
		t.Fatalf("summary %+v, written %d, head %d, err %v", sum, len(out.written), filings.headCalls, err)
	}
}

// A failed write keeps the row as first normalized: the retry needs no new
// keyed call and first_received_at stays the first official response time.
func TestCycleRetriesAFailedWrite(t *testing.T) {
	now := time.Date(2026, 12, 1, 8, 43, 0, 0, kst.Zone)
	first := now
	filings := &fakeFilings{head: fixtureList(t, "list_day_20261201_p1.json")}
	out := &fakeSink{failN: 1}
	p := newTestPoller(t, &fakeReceipts{rows: []Receipt{{"20261201800134", "08:42", "00182696"}}}, filings, out, &now)
	sum, err := p.cycle(context.Background())
	if err != nil || sum.Failures["store"] != 1 || len(out.written) != 0 || len(p.queue) != 1 || sum.Unwritten != 1 {
		t.Fatalf("summary %+v, err %v", sum, err)
	}
	now = now.Add(time.Minute)
	sum, err = p.cycle(context.Background())
	if err != nil || len(out.written) != 1 || !out.written[0].FirstReceivedAt.Equal(first) || sum.Inserted != 1 {
		t.Fatalf("summary %+v, written %+v, err %v", sum, out.written, err)
	}
	if filings.headCalls != 1 {
		t.Fatalf("keyed calls on retry: head %d", filings.headCalls)
	}
}

// A row an official response returned is never counted as missing from the
// official list, however long the store refuses it.
func TestFailedWriteIsNeverAMiss(t *testing.T) {
	now := time.Date(2026, 12, 1, 9, 7, 0, 0, kst.Zone)
	filings := &fakeFilings{corps: map[string][]map[string]any{"00126478": fixtureList(t, "list_corp_00126478_20261201.json")}}
	out := &fakeSink{failN: 3}
	p := newTestPoller(t, &fakeReceipts{rows: []Receipt{{"20261201800196", "09:06", "00126478"}}}, filings, out, &now)
	p.maxMisses = 1
	for i := 0; i < 4; i++ {
		sum, err := p.cycle(context.Background())
		if err != nil || sum.GaveUp != 0 {
			t.Fatalf("cycle %d: summary %+v, err %v", i, sum, err)
		}
		now = now.Add(time.Minute)
	}
	if len(out.written) != 1 || out.written[0].SourceEventID != "20261201800196" || len(p.pending) != 0 {
		t.Fatalf("written %+v, pending %d", out.written, len(p.pending))
	}
	if len(filings.corpCalls) != 1 {
		t.Fatalf("filer looked up %d times", len(filings.corpCalls))
	}
}

// A filer whose lookup keeps failing yields the per-cycle slot to the others.
func TestFailingFilerDoesNotStarveOlderReceipts(t *testing.T) {
	now := time.Date(2026, 12, 1, 9, 10, 0, 0, kst.Zone)
	filings := &fakeFilings{
		corps:    map[string][]map[string]any{"00126478": fixtureList(t, "list_corp_00126478_20261201.json")},
		corpErrs: map[string]error{"99999999": failure(codeHTTP4xx, "OpenDART status \"100\"")},
	}
	out := &fakeSink{}
	p := newTestPoller(t, &fakeReceipts{rows: []Receipt{
		{"20261201000999", "09:09", "99999999"},
		{"20261201800196", "09:06", "00126478"},
	}}, filings, out, &now)
	p.corpCallsCycle, p.maxMisses = 1, 60
	for i := 0; i < 2; i++ {
		if _, err := p.cycle(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if len(out.written) != 1 || out.written[0].SourceEventID != "20261201800196" {
		t.Fatalf("written %+v, filer calls %v", out.written, filings.corpCalls)
	}
	if want := []string{"99999999", "00126478"}; len(filings.corpCalls) != 2 || filings.corpCalls[0] != want[0] || filings.corpCalls[1] != want[1] {
		t.Fatalf("filer calls %v, want %v", filings.corpCalls, want)
	}
}

// A row fetched in the last cycle of a day whose write fails is written on the
// next day with its original first_received_at.
func TestQueuedRowSurvivesTheDayChange(t *testing.T) {
	now := time.Date(2026, 12, 1, 19, 59, 0, 0, kst.Zone)
	first := now
	receipts := &fakeReceipts{rows: []Receipt{{"20261201800134", "19:58", "00182696"}}}
	filings := &fakeFilings{head: fixtureList(t, "list_day_20261201_p1.json")}
	out := &fakeSink{failN: 1}
	p := newTestPoller(t, receipts, filings, out, &now)
	if _, err := p.cycle(context.Background()); err != nil || len(out.written) != 0 {
		t.Fatalf("written %d, err %v", len(out.written), err)
	}
	now = time.Date(2026, 12, 2, 7, 0, 0, 0, kst.Zone)
	receipts.rows = nil
	sum, err := p.cycle(context.Background())
	if err != nil || len(out.written) != 1 || !out.written[0].FirstReceivedAt.Equal(first) || sum.Day != "2026-12-02" || sum.Unwritten != 0 {
		t.Fatalf("summary %+v, written %+v, err %v", sum, out.written, err)
	}
}

// Queued rows reach a recovered store even while the receipt scrape fails.
func TestQueuedRowIsWrittenWhenTheScrapeFails(t *testing.T) {
	now := time.Date(2026, 12, 1, 8, 43, 0, 0, kst.Zone)
	receipts := &fakeReceipts{rows: []Receipt{{"20261201800134", "08:42", "00182696"}}}
	filings := &fakeFilings{head: fixtureList(t, "list_day_20261201_p1.json")}
	out := &fakeSink{failN: 1}
	p := newTestPoller(t, receipts, filings, out, &now)
	if _, err := p.cycle(context.Background()); err != nil || len(out.written) != 0 {
		t.Fatalf("written %d, err %v", len(out.written), err)
	}
	now = now.Add(time.Minute)
	receipts.rows, receipts.err = nil, failure(codeHTTP5xx, "receipt page HTTP 503")
	sum, err := p.cycle(context.Background())
	if err != nil || len(out.written) != 1 || sum.Failures[codeHTTP5xx] != 1 || sum.Inserted != 1 {
		t.Fatalf("summary %+v, written %d, err %v", sum, len(out.written), err)
	}
}

func TestCycleProviderFailureIsCountedNotFatal(t *testing.T) {
	now := time.Date(2026, 12, 1, 8, 43, 0, 0, kst.Zone)
	p := newTestPoller(t, &fakeReceipts{err: failure(codeHTTP5xx, "receipt page HTTP 503")}, &fakeFilings{}, &fakeSink{}, &now)
	sum, err := p.cycle(context.Background())
	if err != nil || sum.Failures[codeHTTP5xx] != 1 {
		t.Fatalf("%+v %v", sum, err)
	}
}

func TestQuotaStopsFilerLookupsForTheCycle(t *testing.T) {
	now := time.Date(2026, 12, 1, 9, 48, 0, 0, kst.Zone)
	filings := &fakeFilings{corpErr: failure(codeQuota, "OpenDART status 020")}
	p := newTestPoller(t, &fakeReceipts{rows: recordedReceipts(t)}, filings, &fakeSink{}, &now)
	sum, err := p.cycle(context.Background())
	if err != nil || len(filings.corpCalls) != 1 || sum.Failures[codeQuota] != 1 {
		t.Fatalf("corp calls %v, summary %+v", filings.corpCalls, sum)
	}
	// A failed filer read is not a miss.
	for _, pr := range p.pending {
		if pr.misses != 0 && pr.CorpCode != "" {
			t.Fatalf("miss counted for %+v", pr)
		}
	}
}

// The daily budget is enforced on real HTTP attempts and resets at the KST day.
func TestDailyBudgetAndDayRollover(t *testing.T) {
	hits := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		w.Write(readFixture(t, "list_day_20261201_p1.json"))
	}))
	defer srv.Close()
	now := time.Date(2026, 12, 1, 8, 43, 0, 0, kst.Zone)
	receipts := &fakeReceipts{rows: []Receipt{{"20261201800134", "08:42", "00182696"}, {"20261201000999", "08:42", "09999999"}}}
	out := &fakeSink{}
	p := newTestPoller(t, receipts, nil, out, &now)
	p.budget = &memBudget{limit: 2, now: func() time.Time { return now }}
	lc := newListClient(testKey, p.spend)
	lc.base, lc.sleep = srv.URL, func(context.Context, time.Duration) error { return nil }
	p.filings = lc

	sum, _ := p.cycle(context.Background()) // head + one filer call
	if hits != 2 || len(out.written) != 1 || sum.ListCalls != 2 {
		t.Fatalf("hits %d, written %d, summary %+v", hits, len(out.written), sum)
	}
	sum, _ = p.cycle(context.Background())
	if hits != 2 || sum.Failures["budget"] != 1 {
		t.Fatalf("hits %d, summary %+v", hits, sum)
	}
	now = time.Date(2026, 12, 2, 7, 0, 0, 0, kst.Zone)
	receipts.rows = []Receipt{{"20261202000001", "07:00", "00182696"}}
	sum, _ = p.cycle(context.Background())
	// A new day: budget and state reset; the head page and one filer call.
	if hits != 4 || sum.Day != "2026-12-02" || sum.ListCalls != 2 || p.known("20261201800134") {
		t.Fatalf("hits %d, summary %+v", hits, sum)
	}
}

func TestRunHonoursTheActiveWindow(t *testing.T) {
	now := time.Date(2026, 12, 1, 6, 59, 0, 0, kst.Zone)
	receipts := &fakeReceipts{}
	p := newTestPoller(t, receipts, &fakeFilings{}, &fakeSink{}, &now)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := p.run(ctx, time.Millisecond, 7*time.Hour, 20*time.Hour); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	if receipts.calls != 0 {
		t.Fatalf("read %d times outside the window", receipts.calls)
	}
	now = time.Date(2026, 12, 1, 7, 0, 0, 0, kst.Zone)
	ctx2, cancel2 := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel2()
	_ = p.run(ctx2, time.Millisecond, 7*time.Hour, 20*time.Hour)
	if receipts.calls == 0 {
		t.Fatal("no read inside the window")
	}
}

func TestParseWindow(t *testing.T) {
	if from, to, ok := parseWindow("07:00-20:00"); !ok || from != 7*time.Hour || to != 20*time.Hour {
		t.Fatal(from, to, ok)
	}
	for _, bad := range []string{"20:00-07:00", "7:00-20:00", "07:00-24:01", "x"} {
		if _, _, ok := parseWindow(bad); ok {
			t.Errorf("%q accepted", bad)
		}
	}
}

// timedSink advances the poller's clock by took on every write.
type timedSink struct {
	now      *time.Time
	took     time.Duration
	fail     bool
	attempts []string
	written  []Event
}

func (s *timedSink) existing(context.Context, []string) (map[string]bool, error) { return nil, nil }

func (s *timedSink) write(_ context.Context, ev Event) (bool, error) {
	s.attempts = append(s.attempts, ev.SourceEventID)
	*s.now = s.now.Add(s.took)
	if s.fail {
		return false, errors.New("insert DART filing: timeout")
	}
	s.written = append(s.written, ev)
	return true, nil
}

// dayHeadReceipts returns n copies of a recorded day-page row under their own
// receipt numbers, highest first as DART lists them, and their receipts.
func dayHeadReceipts(t *testing.T, n int) ([]map[string]any, []Receipt) {
	recorded := fixtureList(t, "list_day_20261201_p1.json")[0]
	rows := make([]map[string]any, 0, n)
	receipts := make([]Receipt, 0, n)
	for i := n; i > 0; i-- {
		row := maps.Clone(recorded)
		no := fmt.Sprintf("20261201%06d", i)
		row["rcept_no"] = no
		rows = append(rows, row)
		receipts = append(receipts, Receipt{no, "09:00", field(row, "corp_code")})
	}
	return rows, receipts
}

// With a store that only times out, a cycle stops starting writes after 10
// seconds of them and reads on; retries rotate through the whole queue.
func TestSlowFailingStoreDoesNotHoldTheListRead(t *testing.T) {
	now := time.Date(2026, 12, 1, 9, 1, 0, 0, kst.Zone)
	rows, listed := dayHeadReceipts(t, 13)
	receipts := &fakeReceipts{rows: listed}
	out := &timedSink{now: &now, took: 5 * time.Second, fail: true}
	p := newTestPoller(t, receipts, &fakeFilings{head: rows}, out, &now)
	var before, atRead int // writes before this cycle, and at its list read
	receipts.onRead = func() { atRead = len(out.attempts) }
	for i := 0; i < 8; i++ {
		before = len(out.attempts)
		sum, err := p.cycle(context.Background())
		if err != nil || sum.Unwritten != 13 || sum.GaveUp != 0 {
			t.Fatalf("cycle %d: summary %+v, err %v", i, sum, err)
		}
		if atRead-before > 3 || len(out.attempts)-before > 3 {
			t.Errorf("cycle %d: %d writes before the list read, %d in all", i, atRead-before, len(out.attempts)-before)
		}
		now = now.Add(time.Minute)
	}
	// The first cycle tries the first rows of the page. Then come the rows not
	// yet tried, by receipt number, then the least recently tried.
	first := []string{listed[0].No, listed[1].No}
	var untried []string
	for _, r := range listed[2:] {
		untried = append(untried, r.No)
	}
	slices.Sort(untried)
	want := slices.Concat(first, untried, first, untried[:1])
	if !slices.Equal(out.attempts, want) {
		t.Fatalf("attempts %v\nwant     %v", out.attempts, want)
	}
}

// A healthy store takes the whole queue before the list read, each row with
// the first_received_at of its first official response.
func TestHealthyStoreTakesTheQueueBeforeTheListRead(t *testing.T) {
	now := time.Date(2026, 12, 1, 9, 1, 0, 0, kst.Zone)
	first := now
	rows, listed := dayHeadReceipts(t, 13)
	receipts := &fakeReceipts{rows: listed}
	out := &timedSink{now: &now, took: 5 * time.Second, fail: true}
	p := newTestPoller(t, receipts, &fakeFilings{head: rows}, out, &now)
	if sum, err := p.cycle(context.Background()); err != nil || sum.Unwritten != 13 {
		t.Fatalf("summary %+v, err %v", sum, err)
	}
	now = now.Add(time.Minute)
	out.took, out.fail = 100*time.Millisecond, false
	writtenAtRead := 0
	receipts.onRead = func() { writtenAtRead = len(out.written) }
	sum, err := p.cycle(context.Background())
	if err != nil || writtenAtRead != 13 || sum.Inserted != 13 || sum.Unwritten != 0 {
		t.Fatalf("written before the list read %d, summary %+v, err %v", writtenAtRead, sum, err)
	}
	for _, ev := range out.written {
		if !ev.FirstReceivedAt.Equal(first) {
			t.Fatalf("%s first_received_at %v, want %v", ev.SourceEventID, ev.FirstReceivedAt, first)
		}
	}
}

// The allowance counts time spent writing only, and retries and new rows of one
// cycle share it.
func TestWriteAllowanceIsSharedAndCountsOnlyWrites(t *testing.T) {
	now := time.Date(2026, 12, 1, 9, 1, 0, 0, kst.Zone)
	rows, listed := dayHeadReceipts(t, 3)
	receipts := &fakeReceipts{rows: listed[:1]}
	filings := &fakeFilings{head: rows[:1]}
	out := &timedSink{now: &now, took: 5 * time.Second, fail: true}
	p := newTestPoller(t, receipts, filings, out, &now)
	if _, err := p.cycle(context.Background()); err != nil || len(out.attempts) != 1 {
		t.Fatalf("attempts %v, err %v", out.attempts, err)
	}
	now = now.Add(time.Minute)
	receipts.rows, filings.head = listed, rows
	receipts.onRead = func() { now = now.Add(time.Minute) }
	sum, err := p.cycle(context.Background())
	want := []string{listed[0].No, listed[0].No, listed[1].No}
	if err != nil || sum.Unwritten != 3 || !slices.Equal(out.attempts, want) {
		t.Fatalf("attempts %v, want %v; summary %+v, err %v", out.attempts, want, sum, err)
	}
}
