package krsrc

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/ratebudget"
	"github.com/mgh3326/fillwire/internal/sourcepool"
)

// Monday 2026-11-30 09:00 KST is 00:00 UTC.
var (
	open0900 = time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
	// 09:20:00 KST: minutes 09:00..09:08 are final (their +70 s is past).
	clockAfter = open0900.Add(20 * time.Minute)
)

type clock struct {
	mu sync.Mutex
	at time.Time
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.at
}

func (c *clock) set(at time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.at = at
}

func newCalendar(t *testing.T, doc string) *marketminute.Calendar {
	t.Helper()
	calendar, err := marketminute.LoadCalendar([]byte(doc))
	if err != nil {
		t.Fatal(err)
	}
	return calendar
}

type fixtureFile struct {
	Symbol string                  `json:"symbol"`
	Venue  string                  `json:"venue"`
	Frame  []marketminute.FrameRow `json:"frame"`
}

func loadFixture(t *testing.T) fixtureFile {
	t.Helper()
	data, err := os.ReadFile("testdata/kis_frame_005930_20261130.json")
	if err != nil {
		t.Fatal(err)
	}
	var f fixtureFile
	if err := json.Unmarshal(data, &f); err != nil {
		t.Fatal(err)
	}
	return f
}

// kisReplay is a sourcepool KIS reference that replays the recorded page
// through the same BarsFromFrame the production source uses.
type kisReplay struct {
	rows     []marketminute.FrameRow
	calendar *marketminute.Calendar
	clk      *clock
	calls    atomic.Int64
	// leakForming returns the forming minute too, to prove the service
	// itself never writes a bar that is not final.
	leakForming bool
	limit       ratebudget.Limit
}

func (k *kisReplay) Name() string             { return sourcepool.SourceKIS }
func (k *kisReplay) Host() sourcepool.Host    { return sourcepool.HostLive }
func (k *kisReplay) Pools() []sourcepool.Pool { return sourcepool.Pools() }
func (k *kisReplay) Budget() ratebudget.Provider {
	limit := k.limit
	if limit == (ratebudget.Limit{}) {
		limit = ratebudget.Limit{Rate: 1000, Burst: 1000}
	}
	return ratebudget.Provider{Name: "kis", AccountRef: "test", Limit: limit,
		Endpoints: []ratebudget.Endpoint{{Name: "CHART|/chart", Limit: limit}}}
}
func (k *kisReplay) Key(sourcepool.Item) (ratebudget.Key, error) {
	return ratebudget.Key{Provider: "kis", AccountRef: "test", Endpoint: "CHART|/chart"}, nil
}
func (k *kisReplay) Fetch(_ context.Context, item sourcepool.Item) sourcepool.Result {
	k.calls.Add(1)
	observed := k.clk.Now()
	if k.leakForming {
		observed = observed.Add(24 * time.Hour)
	}
	frame := marketminute.BarsFromFrame(k.rows, "kr", item.Symbol, item.Venue, observed, k.calendar)
	var bars []marketminute.Bar
	for _, bar := range frame.Bars {
		if !bar.TimeUTC.Before(item.From) && bar.TimeUTC.Before(item.To) {
			bar.ReceivedAt = k.clk.Now()
			bars = append(bars, bar)
		}
	}
	return sourcepool.Result{StatusCode: 200, Bars: bars}
}

// memDB is the store and the writer in one: Write is INSERT ... DO NOTHING.
type memDB struct {
	mu      sync.Mutex
	rows    map[string]chartapi.Bar
	written []chartapi.Bar
	writes  int
}

func (m *memDB) Mode() chartapi.WriteMode { return chartapi.WriteDB }

func (m *memDB) Write(_ context.Context, s chartapi.Series, bars []chartapi.Bar) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.writes++
	n := 0
	for _, b := range bars {
		key := s.Key() + "|" + b.Time.Format(time.RFC3339)
		if _, ok := m.rows[key]; ok {
			continue
		}
		if m.rows == nil {
			m.rows = map[string]chartapi.Bar{}
		}
		m.rows[key] = b
		m.written = append(m.written, b)
		n++
	}
	return n, nil
}

func (m *memDB) Read(_ context.Context, s chartapi.Series, r chartapi.Range) (chartapi.StoredRead, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out chartapi.StoredRead
	for key, b := range m.rows {
		if strings.HasPrefix(key, s.Key()+"|") && r.Contains(b.Time) {
			out.Bars = append(out.Bars, b)
		}
	}
	return out, nil
}

type harness struct {
	svc      *chartapi.Service
	db       *memDB
	kis      *kisReplay
	clk      *clock
	cal      *marketminute.Calendar
	sleeps   atomic.Int64
	registry *chartapi.Registry
}

func newHarness(t *testing.T, mutate func(*kisReplay)) *harness {
	t.Helper()
	return newHarnessWithCalendar(t, newCalendar(t, `{}`), mutate)
}

func newHarnessWithCalendar(t *testing.T, calendar *marketminute.Calendar, mutate func(*kisReplay)) *harness {
	t.Helper()
	h := &harness{clk: &clock{at: clockAfter}, db: &memDB{}, cal: calendar}
	fixture := loadFixture(t)
	h.kis = &kisReplay{rows: fixture.Frame, calendar: h.cal, clk: h.clk}
	if mutate != nil {
		mutate(h.kis)
	}
	sources := []sourcepool.Source{h.kis}
	limiter, err := sourcepool.NewLimiter(sources, ratebudget.Config{ResearchShare: 1, Clock: h.clk})
	if err != nil {
		t.Fatal(err)
	}
	gate, err := sourcepool.NewGate(nil, sources, nil)
	if err != nil {
		t.Fatal(err)
	}
	runner := &sourcepool.Runner{
		Gate: gate, Limiter: limiter, Sources: sources,
		SlowAfter: 5 * time.Second, MaxWait: 200 * time.Millisecond,
		Sleep: func(context.Context, time.Duration) error { h.sleeps.Add(1); return nil },
	}
	client := &Client{Calendar: h.cal, Minutes: PoolRunner{Runner: runner}, Now: h.clk.Now}
	h.registry, err = chartapi.NewRegistry(client.Adapters()...)
	if err != nil {
		t.Fatal(err)
	}
	h.svc, err = chartapi.New(chartapi.Config{Registry: h.registry, Store: h.db, Writer: h.db, Now: h.clk.Now})
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func (h *harness) bars(t *testing.T, venue string, from, to time.Time) *chartapi.Response {
	t.Helper()
	resp, err := h.svc.Bars(context.Background(), chartapi.Query{Market: "kr", Venue: venue, Symbol: "005930", Interval: chartapi.Interval1m, From: from, To: to})
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func statuses(resp *chartapi.Response) map[chartapi.Status]int {
	out := map[chartapi.Status]int{}
	for _, b := range resp.Bars {
		out[b.Status]++
	}
	return out
}

func TestGapFilledOnceAndWritten(t *testing.T) {
	h := newHarness(t, nil)
	from, to := open0900, open0900.Add(8*time.Minute) // 09:00..09:07, all final
	first := h.bars(t, "KRX", from, to)
	if first.Fill.State != chartapi.FillOK || first.Fill.Inserted != 8 {
		t.Fatalf("first read: fill %+v", first.Fill)
	}
	if got := statuses(first); got[chartapi.StatusConfirmed] != 8 || len(first.Bars) != 8 {
		t.Fatalf("first read statuses %v", got)
	}
	if h.kis.calls.Load() != 1 {
		t.Fatalf("source calls after the fill = %d, want 1 (one day item)", h.kis.calls.Load())
	}
	if len(h.db.written) != 8 {
		t.Fatalf("written %d rows, want 8", len(h.db.written))
	}
	for _, b := range h.db.written {
		if !b.Closed || b.Source != "KIS" || b.FirstReceivedAt.IsZero() {
			t.Fatalf("written bar %+v breaks the writer rules", b)
		}
	}

	second := h.bars(t, "KRX", from, to)
	if h.kis.calls.Load() != 1 {
		t.Fatalf("second read of the same window made %d source calls in total, want 0 new", h.kis.calls.Load()-1)
	}
	if second.Fill.State != chartapi.FillNone || h.db.writes != 1 {
		t.Fatalf("second read: fill %+v writes %d", second.Fill, h.db.writes)
	}
	for _, b := range second.Bars {
		if !b.Stored || b.Status != chartapi.StatusConfirmed {
			t.Fatalf("second read bar %+v is not a stored confirmed bar", b)
		}
	}
}

func TestOutsideSessionMinutesAreNotExpected(t *testing.T) {
	h := newHarness(t, nil)
	// 08:30..09:10 KST: KRX opens at 09:00, so the first 30 minutes are not
	// slots and are not reported at all.
	from := open0900.Add(-30 * time.Minute)
	resp := h.bars(t, "KRX", from, open0900.Add(10*time.Minute))
	if len(resp.Bars) != 10 || !resp.Bars[0].Time.Equal(open0900) {
		t.Fatalf("KRX slots = %d starting %v, want 10 from 09:00", len(resp.Bars), resp.Bars[0].Time)
	}
	for _, b := range resp.Bars {
		if b.Status == chartapi.StatusNotCollected {
			t.Fatalf("minute %v reported not_collected", b.Time)
		}
	}
	// NXT has a premarket 08:00-08:50 and a gap 08:50-09:00: the gap is not a
	// slot, the premarket is (and no source holds it, so it is not_collected).
	nxt := h.bars(t, "NTX", open0900.Add(-60*time.Minute), open0900.Add(5*time.Minute))
	var times []string
	for _, b := range nxt.Bars {
		times = append(times, b.Time.In(time.FixedZone("KST", 9*3600)).Format("15:04"))
	}
	if len(nxt.Bars) != 50+5 || times[0] != "08:00" || times[49] != "08:49" || times[50] != "09:00" {
		t.Fatalf("NTX slots = %d %v, want 08:00-08:49 then 09:00-09:04", len(nxt.Bars), times)
	}
	// After the regular close, a closed day and a weekend are not slots.
	for name, from := range map[string]time.Time{
		"after close": time.Date(2026, 11, 30, 6, 30, 0, 0, time.UTC), // 15:30 KST
		"saturday":    time.Date(2026, 11, 28, 0, 0, 0, 0, time.UTC),  // 09:00 KST Sat
	} {
		resp, err := h.svc.Bars(context.Background(), chartapi.Query{Market: "kr", Venue: "KRX", Symbol: "005930", Interval: chartapi.Interval1m, From: from, To: from.Add(30 * time.Minute)})
		if err != nil || len(resp.Bars) != 0 {
			t.Fatalf("%s: %d bars, err %v; want none", name, len(resp.Bars), err)
		}
	}
}

func TestClosedDayIsNotExpected(t *testing.T) {
	cal := newCalendar(t, `{"kr_closed":["2026-11-30"]}`)
	for _, venue := range []string{"KRX", "NTX"} {
		slots, ok := MinuteSchedule{Venue: venue, Calendar: cal}.Slots(chartapi.Range{From: open0900.Add(-2 * time.Hour), Until: open0900.Add(12 * time.Hour)}, 5000)
		if !ok || len(slots) != 0 {
			t.Fatalf("%s on a closed day: %d slots", venue, len(slots))
		}
	}
}

func TestBudgetExhaustionLeavesNotCollectedWithoutRetryLoop(t *testing.T) {
	h := newHarness(t, func(k *kisReplay) { k.limit = ratebudget.Limit{Rate: 0.001, Burst: 1} })
	// Spend the single token of the KIS bucket; the fixed test clock never
	// refills it. The service is rebuilt on a limiter this test holds.
	key, _ := h.kis.Key(sourcepool.Item{})
	sources := []sourcepool.Source{h.kis}
	limiter, err := sourcepool.NewLimiter(sources, ratebudget.Config{ResearchShare: 1, Clock: h.clk})
	if err != nil {
		t.Fatal(err)
	}
	if err := limiter.Acquire(key); err != nil {
		t.Fatal(err)
	}
	gate, _ := sourcepool.NewGate(nil, sources, nil)
	runner := &sourcepool.Runner{Gate: gate, Limiter: limiter, Sources: sources, SlowAfter: time.Second, MaxWait: 200 * time.Millisecond,
		Sleep: func(context.Context, time.Duration) error { h.sleeps.Add(1); return nil }}
	client := &Client{Calendar: h.cal, Minutes: PoolRunner{Runner: runner}, Now: h.clk.Now}
	registry, _ := chartapi.NewRegistry(client.Adapters()...)
	svc, err := chartapi.New(chartapi.Config{Registry: registry, Store: h.db, Writer: h.db, Now: h.clk.Now})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := svc.Bars(context.Background(), chartapi.Query{Market: "kr", Venue: "KRX", Symbol: "005930", Interval: chartapi.Interval1m, From: open0900, To: open0900.Add(5 * time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	if got := statuses(resp); got[chartapi.StatusNotCollected] != 5 || len(resp.Bars) != 5 {
		t.Fatalf("statuses %v, want 5 not_collected", got)
	}
	if resp.Fill.State == chartapi.FillOK || resp.Fill.State == chartapi.FillNone {
		t.Fatalf("fill state %q after an exhausted budget", resp.Fill.State)
	}
	if h.kis.calls.Load() != 0 || len(h.db.written) != 0 {
		t.Fatalf("source calls %d, rows written %d; an exhausted budget must call nothing", h.kis.calls.Load(), len(h.db.written))
	}
	// Bounded: the runner waits at most MaxWait (200 ms) in slices of the
	// refusal's retry delay, then gives the shard up. No loop around it.
	if n := h.sleeps.Load(); n > 10 {
		t.Fatalf("%d budget waits for one request: the pass kept retrying", n)
	}
}

func TestFormingLastBarIsNotWritten(t *testing.T) {
	for _, leak := range []bool{false, true} {
		name := "source drops the forming minute"
		if leak {
			name = "source returns the forming minute"
		}
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, func(k *kisReplay) { k.leakForming = leak })
			// 09:10:30 KST: 09:09 ended 09:10:00 and is final at 09:10:10; 09:10
			// is still forming.
			h.clk.set(open0900.Add(10*time.Minute + 30*time.Second))
			resp := h.bars(t, "KRX", open0900.Add(8*time.Minute), open0900.Add(12*time.Minute))
			if len(resp.Bars) != 3 { // 09:08, 09:09, 09:10; 09:11 has not started
				t.Fatalf("%d slots, want 3", len(resp.Bars))
			}
			last := resp.Bars[2]
			if last.Status != chartapi.StatusForming {
				t.Fatalf("09:10 status %s, want forming", last.Status)
			}
			if leak && last.Bar == nil {
				t.Fatal("the forming bar the source returned should be answered with its values")
			}
			for _, b := range h.db.written {
				if !b.Time.Before(open0900.Add(10 * time.Minute)) {
					t.Fatalf("forming bar %v was written", b.Time)
				}
			}
			if len(h.db.written) != 2 {
				t.Fatalf("written %d bars, want the two final ones", len(h.db.written))
			}
		})
	}
}

func TestSeriesForAnotherVenueIsRefused(t *testing.T) {
	h := newHarness(t, nil)
	// No adapter serves other venues or a us market.
	for _, venue := range []string{"NASD", "KRX_AFTER", "", "krx"} {
		_, err := h.svc.Bars(context.Background(), chartapi.Query{Market: "kr", Venue: venue, Symbol: "005930", Interval: chartapi.Interval1m, From: open0900})
		if !errors.Is(err, chartapi.ErrUnsupported) {
			t.Fatalf("venue %q: err %v, want ErrUnsupported", venue, err)
		}
	}
	// A fetcher built for KRX refuses an NTX series, and one that is handed
	// bars of another venue by the pool refuses the whole read.
	fetcher := &MinuteFetcher{Venue: "KRX", Pool: sourcepool.PoolKRXRegular, Schedule: MinuteSchedule{Venue: "KRX", Calendar: h.cal}, Reader: PoolRunner{}, Now: h.clk.Now}
	_, err := fetcher.Fetch(context.Background(), chartapi.Series{Market: "kr", Venue: "NTX", Symbol: "005930", Interval: chartapi.Interval1m}, chartapi.Range{From: open0900, Until: open0900.Add(time.Minute)})
	if !errors.Is(err, ErrWrongSeries) {
		t.Fatalf("NTX series on the KRX fetcher: %v", err)
	}
	stray := &MinuteFetcher{Venue: "KRX", Pool: sourcepool.PoolKRXRegular, Schedule: MinuteSchedule{Venue: "KRX", Calendar: h.cal}, Now: h.clk.Now,
		Reader: strayReader{}}
	fetched, err := stray.Fetch(context.Background(), chartapi.Series{Market: "kr", Venue: "KRX", Symbol: "005930", Interval: chartapi.Interval1m}, chartapi.Range{From: open0900, Until: open0900.Add(time.Minute)})
	if !errors.Is(err, ErrWrongSeries) || len(fetched.Bars) != 0 {
		t.Fatalf("pool answered another venue: err %v bars %d", err, len(fetched.Bars))
	}
}

type strayReader struct{}

func (strayReader) ReadMinutes(_ context.Context, _ sourcepool.Pool, items []sourcepool.Item) (MinuteRead, error) {
	return MinuteRead{Bars: []marketminute.Bar{{TimeUTC: items[0].From, Symbol: items[0].Symbol, Venue: "NTX", Open: "1", High: "1", Low: "1", Close: "1", Volume: "1", Source: "KIS"}}}, nil
}

func TestScheduleSessions(t *testing.T) {
	cal := newCalendar(t, `{"kr_closed":["2027-01-01"]}`)
	count := func(venue string, from, until time.Time) []time.Time {
		slots, ok := MinuteSchedule{Venue: venue, Calendar: cal}.Slots(chartapi.Range{From: from, Until: until}, 5000)
		if !ok {
			t.Fatalf("%s: slots refused", venue)
		}
		return slots
	}
	day := time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC) // KST midnight is 2026-11-29T15:00Z
	kstMidnight := day.Add(-9 * time.Hour)
	if got := len(count("KRX", kstMidnight, kstMidnight.Add(24*time.Hour))); got != 390 {
		t.Fatalf("KRX day = %d slots, want 390 (09:00-15:30)", got)
	}
	if got := len(count("NTX", kstMidnight, kstMidnight.Add(24*time.Hour))); got != 50+380+260 {
		t.Fatalf("NTX day = %d slots, want 690 (08:00-08:50, 09:00-15:20, 15:40-20:00)", got)
	}
	// The first trading day of the year opens at 10:00 for KRX regular
	// (2027-01-01 is closed in this calendar, so 2027-01-04 is the first).
	first := time.Date(2027, 1, 4, 0, 0, 0, 0, time.UTC).Add(-9 * time.Hour)
	slots := count("KRX", first, first.Add(24*time.Hour))
	if len(slots) != 330 || slots[0] != first.Add(10*time.Hour) {
		t.Fatalf("first trading day: %d slots from %v, want 330 from 10:00 KST", len(slots), slots[0])
	}
	if _, ok := (MinuteSchedule{Venue: "KRX", Calendar: cal}).Slots(chartapi.Range{From: first, Until: first.Add(5 * 24 * time.Hour)}, 100); ok {
		t.Fatal("a range over the cap must be refused")
	}
	if got := (MinuteSchedule{}).FinalAt(open0900); !got.Equal(open0900.Add(70 * time.Second)) {
		t.Fatalf("FinalAt = %v", got)
	}
}
