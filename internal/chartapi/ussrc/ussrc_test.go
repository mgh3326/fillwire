package ussrc_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi"
	"github.com/mgh3326/fillwire/internal/chartapi/ussrc"
	"github.com/mgh3326/fillwire/internal/dailycandle"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/ratebudget"
	"github.com/mgh3326/fillwire/internal/sourcepool"
	"github.com/mgh3326/fillwire/internal/sourcepool/kissource"
)

// calendarJSON: Christmas closed, Christmas Eve closes at 13:00 ET, and one KIS
// day-market window on 2026-12-11, 10:00 to 18:00 KST.
const calendarJSON = `{
 "us_closed": ["2026-12-25"],
 "us_early_close": {"2026-12-24": "13:00"},
 "us_day_market": [{"start": "2026-12-11T01:00:00Z", "end": "2026-12-11T09:00:00Z"}]
}`

func mustCalendar(t *testing.T) *marketminute.Calendar {
	t.Helper()
	calendar, err := marketminute.LoadCalendar([]byte(calendarJSON))
	if err != nil {
		t.Fatal(err)
	}
	return calendar
}

func at(t *testing.T, raw string) time.Time {
	t.Helper()
	parsed, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		t.Fatal(err)
	}
	return parsed.UTC()
}

func loadFrame(t *testing.T, name string) []marketminute.FrameRow {
	t.Helper()
	data, err := os.ReadFile("testdata/" + name)
	if err != nil {
		t.Fatal(err)
	}
	var rows []marketminute.FrameRow
	if err := json.Unmarshal(data, &rows); err != nil {
		t.Fatal(err)
	}
	return rows
}

// kisReader serves a recorded frame per (venue) and counts its calls.
type kisReader struct {
	frames map[string][]marketminute.FrameRow
	calls  atomic.Int64
	mu     sync.Mutex
	asked  []marketminute.Target
}

func (r *kisReader) Fetch(_ context.Context, target marketminute.Target) marketminute.FetchResult {
	r.calls.Add(1)
	r.mu.Lock()
	r.asked = append(r.asked, target)
	r.mu.Unlock()
	return marketminute.FetchResult{StatusCode: 200, Rows: r.frames[target.Venue]}
}

// KISHost makes the test reader stand for the live host.
func (*kisReader) KISHost() string { return marketminute.DefaultHost }

// memStore is the table: the Store the service reads and the Writer it fills.
type memStore struct {
	mu      sync.Mutex
	bars    map[string]chartapi.Bar
	written []chartapi.Bar
	writes  int
}

func newMem() *memStore { return &memStore{bars: map[string]chartapi.Bar{}} }

func (m *memStore) Read(_ context.Context, s chartapi.Series, r chartapi.Range) (chartapi.StoredRead, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []chartapi.Bar
	for key, bar := range m.bars {
		if len(key) > len(s.Key()) && key[:len(s.Key())] == s.Key() && r.Contains(bar.Time) {
			out = append(out, bar)
		}
	}
	return chartapi.StoredRead{Bars: out}, nil
}

func (m *memStore) Mode() chartapi.WriteMode { return chartapi.WriteDB }

func (m *memStore) Write(_ context.Context, s chartapi.Series, bars []chartapi.Bar) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.writes++
	inserted := 0
	for _, bar := range bars {
		key := s.Key() + "|" + bar.Time.Format(time.RFC3339)
		if _, held := m.bars[key]; held {
			continue // ON CONFLICT DO NOTHING
		}
		bar.Closed = true
		m.bars[key] = bar
		m.written = append(m.written, bar)
		inserted++
	}
	return inserted, nil
}

type rig struct {
	reader  *kisReader
	store   *memStore
	service *chartapi.Service
	limiter *ratebudget.Limiter
	kis     *kissource.Source
}

// newRig wires KIS (the reference, the only admitted source) through the source
// pool into a chart service whose clock is now.
func newRig(t *testing.T, now time.Time, limit ratebudget.Limit) *rig {
	t.Helper()
	calendar := mustCalendar(t)
	reader := &kisReader{frames: map[string][]marketminute.FrameRow{
		"NASD": loadFrame(t, "kis_nasd_aapl_20261211.json"),
		"BAQ":  loadFrame(t, "kis_baq_aapl_20261211.json"),
	}}
	kis := &kissource.Source{Reader: reader, Calendar: calendar, Clock: func() time.Time { return now }, Limit: limit, EndpointLimit: limit}
	sources := []sourcepool.Source{kis}
	limiter, err := sourcepool.NewLimiter(sources, ratebudget.Config{ResearchShare: 1})
	if err != nil {
		t.Fatal(err)
	}
	gate, err := sourcepool.NewGate(nil, sources, nil)
	if err != nil {
		t.Fatal(err)
	}
	minutes := &ussrc.Minutes{
		Runner:   sourcepool.Runner{Gate: gate, Limiter: limiter, Sources: sources},
		Calendar: calendar, Now: func() time.Time { return now },
	}
	registry, err := chartapi.NewRegistry(ussrc.MinuteAdapters(minutes)...)
	if err != nil {
		t.Fatal(err)
	}
	store := newMem()
	service, err := chartapi.New(chartapi.Config{Registry: registry, Store: store, Writer: store, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	return &rig{reader: reader, store: store, service: service, limiter: limiter, kis: kis}
}

func count(resp *chartapi.Response, status chartapi.Status) int {
	n := 0
	for _, bar := range resp.Bars {
		if bar.Status == status {
			n++
		}
	}
	return n
}

func TestGapIsFilledOnceWrittenAndTheSecondReadMakesNoSourceCall(t *testing.T) {
	now := at(t, "2026-12-11T14:50:30Z") // 09:50:30 ET: the last fixture minute, 09:49, is final
	r := newRig(t, now, ratebudget.Limit{})
	q := chartapi.Query{Market: "us", Venue: "NASD", Symbol: "aapl", Interval: chartapi.Interval1m,
		From: at(t, "2026-12-11T14:30:00Z"), To: at(t, "2026-12-11T14:50:00Z")}

	first, err := r.service.Bars(context.Background(), q)
	if err != nil {
		t.Fatal(err)
	}
	if first.Fill.State != chartapi.FillOK || count(first, chartapi.StatusConfirmed) != 20 || len(first.Bars) != 20 {
		t.Fatalf("first read: fill %+v, %d confirmed of %d", first.Fill, count(first, chartapi.StatusConfirmed), len(first.Bars))
	}
	if first.Fill.Inserted != 20 || len(r.store.written) != 20 {
		t.Fatalf("inserted %d, written %d, want 20", first.Fill.Inserted, len(r.store.written))
	}
	for _, bar := range r.store.written {
		if bar.Source != "KIS" || !bar.FirstReceivedAt.Equal(now) || bar.Value == "" {
			t.Fatalf("written bar %+v: want source KIS, first receipt = the page receipt and a value", bar)
		}
	}
	if len(r.reader.asked) != 1 || r.reader.asked[0] != (marketminute.Target{Market: "us", Symbol: "AAPL", Venue: "NASD"}) {
		t.Fatalf("source asked %+v, want one NASD read of AAPL", r.reader.asked)
	}

	second, err := r.service.Bars(context.Background(), q)
	if err != nil {
		t.Fatal(err)
	}
	if second.Fill.State != chartapi.FillNone || count(second, chartapi.StatusConfirmed) != 20 {
		t.Fatalf("second read: fill %+v, %d confirmed", second.Fill, count(second, chartapi.StatusConfirmed))
	}
	if got := r.reader.calls.Load(); got != 1 {
		t.Fatalf("source calls after the second read = %d, want 1 (the first read's)", got)
	}
	if r.store.writes != 1 {
		t.Fatalf("writes = %d, want 1", r.store.writes)
	}
}

func TestMinutesOutsideTheSessionAreNotExpectedAndOmittedMinutesAreNotInvented(t *testing.T) {
	now := at(t, "2026-12-11T15:00:30Z") // 10:00:30 ET
	r := newRig(t, now, ratebudget.Limit{})
	resp, err := r.service.Bars(context.Background(), chartapi.Query{Market: "us", Venue: "NASD", Symbol: "AAPL", Interval: chartapi.Interval1m,
		From: at(t, "2026-12-11T14:00:00Z"), To: at(t, "2026-12-11T15:00:00Z")}) // 09:00-10:00 ET
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Bars) != 30 || !resp.Bars[0].Time.Equal(at(t, "2026-12-11T14:30:00Z")) {
		t.Fatalf("expected the 30 session minutes from 09:30 ET, got %d starting %v", len(resp.Bars), resp.Bars[0].Time)
	}
	if count(resp, chartapi.StatusConfirmed) != 20 || count(resp, chartapi.StatusNotCollected) != 10 {
		t.Fatalf("confirmed %d, not_collected %d; the ten final minutes the source did not return must be not_collected, not no_trade",
			count(resp, chartapi.StatusConfirmed), count(resp, chartapi.StatusNotCollected))
	}
	if count(resp, chartapi.StatusNoTrade) != 0 {
		t.Fatal("a minute the source omitted was reported no_trade without proof")
	}
	// The premarket half hour is not in the series at all.
	for _, bar := range resp.Bars {
		if bar.Time.Before(at(t, "2026-12-11T14:30:00Z")) {
			t.Fatalf("premarket minute %v is in the regular series", bar.Time)
		}
	}
}

func TestFormingLastMinuteIsAnsweredAndNotWritten(t *testing.T) {
	now := at(t, "2026-12-11T14:40:30Z") // 09:40:30 ET: the 09:40 minute is still forming
	r := newRig(t, now, ratebudget.Limit{})
	resp, err := r.service.Bars(context.Background(), chartapi.Query{Market: "us", Venue: "NASD", Symbol: "AAPL", Interval: chartapi.Interval1m,
		From: at(t, "2026-12-11T14:30:00Z")})
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Bars) != 11 {
		t.Fatalf("%d slots, want 11 (09:30 through the forming 09:40)", len(resp.Bars))
	}
	last := resp.Bars[len(resp.Bars)-1]
	if last.Status != chartapi.StatusForming {
		t.Fatalf("last minute %v is %s, want forming", last.Time, last.Status)
	}
	if len(r.store.written) != 10 {
		t.Fatalf("written %d bars, want the 10 final ones", len(r.store.written))
	}
	for _, bar := range r.store.written {
		if !bar.Time.Before(at(t, "2026-12-11T14:40:00Z")) {
			t.Fatalf("forming minute %v was written", bar.Time)
		}
	}
}

func TestBudgetExhaustionLeavesBarsNotCollectedWithoutARetryLoop(t *testing.T) {
	now := at(t, "2026-12-11T14:50:30Z")
	// One token, refilled every 1000 s: after it is spent the pool is out of budget.
	r := newRig(t, now, ratebudget.Limit{Rate: 0.001, Burst: 1})
	key, err := r.kis.Key(sourcepool.Item{Pool: sourcepool.PoolUSRegular, Venue: "NASD", Symbol: "AAPL"})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.limiter.Acquire(key); err != nil {
		t.Fatalf("draining the budget: %v", err)
	}
	started := time.Now()
	resp, err := r.service.Bars(context.Background(), chartapi.Query{Market: "us", Venue: "NASD", Symbol: "AAPL", Interval: chartapi.Interval1m,
		From: at(t, "2026-12-11T14:30:00Z"), To: at(t, "2026-12-11T14:50:00Z")})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Fill.State != chartapi.FillRateLimited {
		t.Fatalf("fill state %q (%s), want rate_limited", resp.Fill.State, resp.Fill.Error)
	}
	if count(resp, chartapi.StatusNotCollected) != 20 {
		t.Fatalf("%d not_collected, want 20", count(resp, chartapi.StatusNotCollected))
	}
	if got := r.reader.calls.Load(); got != 0 {
		t.Fatalf("source calls = %d, want 0: no request may go out without budget", got)
	}
	if time.Since(started) > 2*time.Second {
		t.Fatal("the fill waited on the budget instead of reporting it")
	}
	if len(r.store.written) != 0 {
		t.Fatal("bars were written without a source answer")
	}
	// A second request does not start a retry loop behind the first.
	if _, err := r.service.Bars(context.Background(), chartapi.Query{Market: "us", Venue: "NASD", Symbol: "AAPL", Interval: chartapi.Interval1m,
		From: at(t, "2026-12-11T14:30:00Z"), To: at(t, "2026-12-11T14:50:00Z")}); err != nil {
		t.Fatal(err)
	}
	if got := r.reader.calls.Load(); got != 0 {
		t.Fatalf("source calls after the second request = %d, want 0", got)
	}
}

func TestAWindowTheSourceCannotProveStaysNotCollected(t *testing.T) {
	// Yesterday's session: the KIS trailing page cannot reach back to it, so
	// the pool reports the item unserved and the minutes are not invented.
	now := at(t, "2026-12-14T15:00:30Z") // Monday 10:00:30 ET
	r := newRig(t, now, ratebudget.Limit{})
	// KIS's trailing page holds today's rows only.
	today := loadFrame(t, "kis_nasd_aapl_20261211.json")
	for i := range today {
		today[i].DateTime = "2026-12-14" + today[i].DateTime[len("2026-12-11"):]
	}
	r.reader.frames["NASD"] = today
	resp, err := r.service.Bars(context.Background(), chartapi.Query{Market: "us", Venue: "NASD", Symbol: "AAPL", Interval: chartapi.Interval1m,
		From: at(t, "2026-12-11T14:30:00Z"), To: at(t, "2026-12-11T14:50:00Z")})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Fill.State != chartapi.FillError || count(resp, chartapi.StatusNotCollected) != 20 {
		t.Fatalf("fill %+v, %d not_collected, want an error fill and 20 not_collected", resp.Fill, count(resp, chartapi.StatusNotCollected))
	}
	if got := r.reader.calls.Load(); got != 1 {
		t.Fatalf("source calls = %d, want 1 (no retry)", got)
	}
}

func TestDayMarketSeriesIsItsOwnSessionAndPool(t *testing.T) {
	now := at(t, "2026-12-11T03:00:30Z") // 12:00:30 KST, inside the window
	r := newRig(t, now, ratebudget.Limit{})
	resp, err := r.service.Bars(context.Background(), chartapi.Query{Market: "us", Venue: "BAQ", Symbol: "AAPL", Interval: chartapi.Interval1m,
		From: at(t, "2026-12-11T00:30:00Z"), To: at(t, "2026-12-11T01:10:00Z")})
	if err != nil {
		t.Fatal(err)
	}
	// 00:30-01:00Z is outside the listed window: not expected.
	if len(resp.Bars) != 10 || !resp.Bars[0].Time.Equal(at(t, "2026-12-11T01:00:00Z")) || count(resp, chartapi.StatusConfirmed) != 10 {
		t.Fatalf("day series: %d slots, %d confirmed, first %v; want the 10 window minutes", len(resp.Bars), count(resp, chartapi.StatusConfirmed), resp.Bars[0].Time)
	}
	if len(r.reader.asked) != 1 || r.reader.asked[0].Venue != "BAQ" {
		t.Fatalf("source asked %+v, want one BAQ read", r.reader.asked)
	}
	if r.store.written[0].Source != "KIS" || r.store.written[0].Time.Before(at(t, "2026-12-11T01:00:00Z")) {
		t.Fatalf("written %+v", r.store.written[0])
	}
}

func TestSeriesOfAnotherVenueIsRefused(t *testing.T) {
	now := at(t, "2026-12-11T14:50:30Z")
	r := newRig(t, now, ratebudget.Limit{})
	for _, q := range []chartapi.Query{
		{Market: "us", Venue: "TOSS_INTEGRATED", Symbol: "AAPL", Interval: chartapi.Interval1m},
		{Market: "us", Venue: "KIS_DAY", Symbol: "AAPL", Interval: chartapi.Interval1m},
		{Market: "us", Venue: "BAQ", Symbol: "AAPL", Interval: chartapi.Interval1d},
		{Market: "kr", Venue: "KRX", Symbol: "005930", Interval: chartapi.Interval1m},
	} {
		q.From = at(t, "2026-12-11T14:30:00Z")
		if _, err := r.service.Bars(context.Background(), q); !errors.Is(err, chartapi.ErrUnsupported) {
			t.Errorf("%s/%s/%s: err = %v, want unsupported", q.Market, q.Venue, q.Interval, err)
		}
	}
	// A mis-wired route is refused by the fetcher itself.
	minutes := &ussrc.Minutes{Calendar: mustCalendar(t)}
	for _, s := range []chartapi.Series{
		{Market: "us", Venue: "TOSS_INTEGRATED", Symbol: "AAPL", Interval: chartapi.Interval1m},
		{Market: "us", Venue: "NASD", Symbol: "AAPL", Interval: chartapi.Interval1d},
		{Market: "kr", Venue: "NASD", Symbol: "AAPL", Interval: chartapi.Interval1m},
	} {
		if _, err := minutes.Fetch(context.Background(), s, chartapi.Range{From: now.Add(-time.Hour), Until: now}); !errors.Is(err, ussrc.ErrSeries) {
			t.Errorf("minute fetcher accepted %s: %v", s.Key(), err)
		}
	}
	daily := &ussrc.Daily{Calendar: mustCalendar(t)}
	for _, s := range []chartapi.Series{
		{Market: "us", Venue: "BAQ", Symbol: "AAPL", Interval: chartapi.Interval1d},
		{Market: "us", Venue: "NASD", Symbol: "AAPL", Interval: chartapi.Interval1m},
	} {
		if _, err := daily.Fetch(context.Background(), s, chartapi.Range{From: now.Add(-48 * time.Hour), Until: now}); !errors.Is(err, ussrc.ErrSeries) {
			t.Errorf("daily fetcher accepted %s: %v", s.Key(), err)
		}
	}
	if r.reader.calls.Load() != 0 {
		t.Fatal("a refused series reached a source")
	}
}

func TestSymbolIsCanonicalisedToDBDotNotation(t *testing.T) {
	for raw, want := range map[string]string{"aapl": "AAPL", " brk-b ": "BRK.B", "BRK/B": "BRK.B", "BF.B": "BF.B"} {
		if got, err := ussrc.Symbol(raw); err != nil || got != want {
			t.Errorf("Symbol(%q) = %q, %v; want %q", raw, got, err, want)
		}
	}
	for _, raw := range []string{"", "AA PL", "'; DROP", "WAYTOOLONGSYMBOLNAME1"} {
		if _, err := ussrc.Symbol(raw); err == nil {
			t.Errorf("Symbol(%q) was accepted", raw)
		}
	}
}

func TestMinuteScheduleHonoursHolidaysEarlyClosesAndDST(t *testing.T) {
	calendar := mustCalendar(t)
	regular := ussrc.MinuteSchedule{Calendar: calendar}
	slots := func(s ussrc.MinuteSchedule, from, until string) []time.Time {
		out, ok := s.Slots(chartapi.Range{From: at(t, from), Until: at(t, until)}, 5000)
		if !ok {
			t.Fatalf("Slots(%s, %s) refused", from, until)
		}
		return out
	}
	cases := map[string]struct {
		from, until string
		want        int
		first       string
	}{
		"ordinary Friday":        {"2026-12-11T00:00:00Z", "2026-12-12T00:00:00Z", 390, "2026-12-11T14:30:00Z"},
		"Saturday":               {"2026-12-12T00:00:00Z", "2026-12-13T00:00:00Z", 0, ""},
		"Christmas Eve 13:00":    {"2026-12-24T00:00:00Z", "2026-12-25T00:00:00Z", 210, "2026-12-24T14:30:00Z"},
		"Christmas":              {"2026-12-25T00:00:00Z", "2026-12-26T00:00:00Z", 0, ""},
		"first day on EDT":       {"2026-03-09T00:00:00Z", "2026-03-10T00:00:00Z", 390, "2026-03-09T13:30:00Z"},
		"last day on EST":        {"2026-03-06T00:00:00Z", "2026-03-07T00:00:00Z", 390, "2026-03-06T14:30:00Z"},
		"window from 09:45 ET":   {"2026-12-11T14:45:00Z", "2026-12-11T15:00:00Z", 15, "2026-12-11T14:45:00Z"},
		"two sessions, one slot": {"2026-12-10T20:59:00Z", "2026-12-11T14:31:00Z", 2, "2026-12-10T20:59:00Z"},
	}
	for name, tc := range cases {
		got := slots(regular, tc.from, tc.until)
		if len(got) != tc.want || (tc.want > 0 && !got[0].Equal(at(t, tc.first))) {
			t.Errorf("%s: %d slots (first %v), want %d from %s", name, len(got), got, tc.want, tc.first)
		}
	}
	day := ussrc.MinuteSchedule{Calendar: calendar, Day: true}
	if got := slots(day, "2026-12-11T00:00:00Z", "2026-12-11T12:00:00Z"); len(got) != 480 || !got[0].Equal(at(t, "2026-12-11T01:00:00Z")) {
		t.Errorf("day market: %d slots, want 480 from 01:00Z", len(got))
	}
	if got := slots(day, "2026-12-10T00:00:00Z", "2026-12-10T12:00:00Z"); len(got) != 0 {
		t.Errorf("day market on an unlisted day: %d slots, want none", len(got))
	}
	if _, ok := regular.Slots(chartapi.Range{From: at(t, "2026-12-01T00:00:00Z"), Until: at(t, "2026-12-30T00:00:00Z")}, 100); ok {
		t.Error("a range over the slot cap was accepted")
	}
	// Next: the next minute inside a session, else the next session's first minute.
	nextCases := map[string]string{
		"2026-12-11T14:40:30Z": "2026-12-11T14:41:00Z",
		"2026-12-11T20:59:30Z": "2026-12-14T14:30:00Z", // last minute of Friday -> Monday open
		"2026-12-11T10:00:00Z": "2026-12-11T14:30:00Z", // before the open
		"2026-12-12T15:00:00Z": "2026-12-14T14:30:00Z", // Saturday
	}
	for now, want := range nextCases {
		if got := regular.Next(at(t, now)); !got.Equal(at(t, want)) {
			t.Errorf("Next(%s) = %v, want %s", now, got, want)
		}
	}
	if got, want := regular.FinalAt(at(t, "2026-12-11T14:30:00Z")), at(t, "2026-12-11T14:31:10Z"); !got.Equal(want) {
		t.Errorf("FinalAt = %v, want %v (start + 70 s)", got, want)
	}
}

// dailyReader returns the same rows for every read and counts the reads.
type dailyReader struct {
	bars  []dailycandle.Bar
	calls atomic.Int64
	asked []dailycandle.Target
}

func (d *dailyReader) USDaily(_ context.Context, target dailycandle.Target, _ int) ([]dailycandle.Bar, error) {
	d.calls.Add(1)
	d.asked = append(d.asked, target)
	return d.bars, nil
}

func dayBar(date, source string) dailycandle.Bar {
	return dailycandle.Bar{Market: dailycandle.MarketUS, Symbol: "AAPL", Partition: "NASD", Date: date,
		Open: "212.4", High: "214.1", Low: "211.9", Close: "213.7", Volume: "1000", Value: "213700", Source: source}
}

func TestDailySeriesUsesTheDailySourceAndSettlesAtTheRegularClose(t *testing.T) {
	calendar := mustCalendar(t)
	reader := &dailyReader{bars: []dailycandle.Bar{
		dayBar("2026-12-07", "kis"), dayBar("2026-12-08", "kis"), dayBar("2026-12-09", "kis"), dayBar("2026-12-10", "kis"), dayBar("2026-12-11", "kis"),
	}}
	build := func(now time.Time) (*chartapi.Service, *memStore) {
		daily := &ussrc.Daily{Reader: reader, Calendar: calendar, Now: func() time.Time { return now }}
		registry, err := chartapi.NewRegistry(ussrc.DailyAdapters(daily)...)
		if err != nil {
			t.Fatal(err)
		}
		store := newMem()
		service, err := chartapi.New(chartapi.Config{Registry: registry, Store: store, Writer: store, Now: func() time.Time { return now }})
		if err != nil {
			t.Fatal(err)
		}
		return service, store
	}
	q := chartapi.Query{Market: "us", Venue: "NASD", Symbol: "brk-b", Interval: chartapi.Interval1d, From: at(t, "2026-12-07T00:00:00Z")}

	// 17:00 ET on Friday: the 11th closed at 16:00 ET.
	service, store := build(at(t, "2026-12-11T22:00:00Z"))
	resp, err := service.Bars(context.Background(), q)
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Bars) != 5 || count(resp, chartapi.StatusConfirmed) != 5 || len(store.written) != 5 {
		t.Fatalf("after the close: %d slots, %d confirmed, %d written; want 5 each", len(resp.Bars), count(resp, chartapi.StatusConfirmed), len(store.written))
	}
	if reader.asked[0].Symbol != "BRK.B" || reader.asked[0].Partition != "NASD" {
		t.Fatalf("daily source asked %+v", reader.asked[0])
	}
	if _, err := service.Bars(context.Background(), q); err != nil {
		t.Fatal(err)
	}
	if reader.calls.Load() != 1 {
		t.Fatalf("daily source calls = %d, want 1: the second read comes from the table", reader.calls.Load())
	}

	// 10:00 ET on Friday: the 11th is not final, so it is answered and not written.
	service, store = build(at(t, "2026-12-11T15:00:00Z"))
	resp, err = service.Bars(context.Background(), q)
	if err != nil {
		t.Fatal(err)
	}
	last := resp.Bars[len(resp.Bars)-1]
	if last.Status != chartapi.StatusForming || len(store.written) != 4 {
		t.Fatalf("before the close: last bar %s, %d written; want forming and 4", last.Status, len(store.written))
	}
}

func TestDayScheduleSkipsWeekendsAndHolidays(t *testing.T) {
	daily := ussrc.DaySchedule{Calendar: mustCalendar(t)}
	slots, ok := daily.Slots(chartapi.Range{From: at(t, "2026-12-21T00:00:00Z"), Until: at(t, "2026-12-29T00:00:00Z")}, 100)
	if !ok || len(slots) != 5 { // 21, 22, 23, 24, 28 (25 closed, weekend)
		t.Fatalf("slots %v", slots)
	}
	if got := daily.FinalAt(at(t, "2026-12-24T00:00:00Z")); !got.Equal(at(t, "2026-12-24T18:00:00Z")) {
		t.Errorf("early-close settle = %v, want 13:00 ET", got)
	}
	for in, want := range map[string]string{
		"2026-12-11T23:00:00Z": "2026-12-14T00:00:00Z", // Friday evening ET -> Monday
		"2026-12-12T02:00:00Z": "2026-12-14T00:00:00Z", // Friday 21:00 ET, already Saturday UTC
		"2026-12-11T00:00:00Z": "2026-12-14T00:00:00Z", // the Friday bar's own open
		"2026-12-14T02:00:00Z": "2026-12-14T00:00:00Z", // Sunday 21:00 ET: Monday has not opened
	} {
		if got := daily.Next(at(t, in)); !got.Equal(at(t, want)) {
			t.Errorf("Next(%s) = %v, want %s", in, got, want)
		}
	}
}
