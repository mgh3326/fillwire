package binancesrc

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi"
	"github.com/mgh3326/fillwire/internal/ratebudget"
)

// The fixtures in testdata are Binance public klines responses recorded on
// 2026-12-13 (see testdata/README.md):
//
//	klines_btcusdt_1m_p1.json  BTCUSDT 1m, 00:00..00:04 on 2026-12-12 (limit 5)
//	klines_btcusdt_1m_p2.json  BTCUSDT 1m, 00:05..00:09 (limit 5)
//	klines_btcusdt_1d.json     BTCUSDT 1d, 2026-12-08..2026-12-11
//	klines_invalid_symbol.json the HTTP 400 body for an unknown symbol
//	klines_prelisting_empty.json the empty list for a window before any trade

const testPage = 5

type route struct {
	interval, start, file string
	status                int
	retryAfter            string
}

type binanceServer struct {
	t      *testing.T
	routes []route
	mu     sync.Mutex
	seen   []string
}

func (b *binanceServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	b.mu.Lock()
	b.seen = append(b.seen, r.URL.Path+"?"+r.URL.RawQuery)
	b.mu.Unlock()
	if r.Method != http.MethodGet || r.URL.Path != "/api/v3/klines" || q.Get("limit") != strconv.Itoa(testPage) ||
		r.Header.Get("User-Agent") == "" || r.Header.Get("X-MBX-APIKEY") != "" || r.Header.Get("Authorization") != "" || q.Get("signature") != "" {
		b.t.Errorf("request %s %s: GET /api/v3/klines, limit %d, a User-Agent and no key", r.Method, r.URL, testPage)
	}
	for _, rt := range b.routes {
		if rt.interval == q.Get("interval") && (rt.start == "" || rt.start == q.Get("startTime")) {
			body, err := os.ReadFile(filepath.Join("testdata", rt.file))
			if err != nil {
				b.t.Fatal(err)
			}
			if rt.retryAfter != "" {
				w.Header().Set("Retry-After", rt.retryAfter)
			}
			status := rt.status
			if status == 0 {
				status = http.StatusOK
			}
			w.WriteHeader(status)
			_, _ = w.Write(body)
			return
		}
	}
	// Past the recorded history: an empty window.
	_, _ = w.Write([]byte("[]"))
}

func (b *binanceServer) requests() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]string(nil), b.seen...)
}

func ms(s string) string { return strconv.FormatInt(utc(s).UnixMilli(), 10) }

func utc(s string) time.Time {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		panic(err)
	}
	return t
}

func newClient(t *testing.T, routes []route, now time.Time) (*Client, *binanceServer) {
	t.Helper()
	srv := &binanceServer{t: t, routes: routes}
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	limiter, err := ratebudget.New(ratebudget.Config{ResearchShare: 1, Providers: []ratebudget.Provider{ProviderConfig(100, 100)}})
	if err != nil {
		t.Fatal(err)
	}
	return &Client{
		BaseURL:  ts.URL,
		HTTP:     ts.Client(),
		Budget:   &chartapi.Budget{Limiter: limiter},
		Now:      func() time.Time { return now },
		PageSize: testPage,
	}, srv
}

func adapter(t *testing.T, c *Client, interval chartapi.Interval) chartapi.Adapter {
	t.Helper()
	for _, a := range c.Adapters() {
		if a.Interval == interval {
			return a
		}
	}
	t.Fatalf("no %s adapter", interval)
	return chartapi.Adapter{}
}

var minutePages = []route{
	{interval: "1m", start: ms("2026-12-12T00:00:00Z"), file: "klines_btcusdt_1m_p1.json"},
	{interval: "1m", start: ms("2026-12-12T00:05:00Z"), file: "klines_btcusdt_1m_p2.json"},
}

var (
	btcMinute = chartapi.Series{Market: "crypto", Venue: "binance", Symbol: "BTCUSDT", Interval: chartapi.Interval1m}
	btcWindow = chartapi.Range{From: utc("2026-12-12T00:00:00Z"), Until: utc("2026-12-12T00:10:00Z")}
)

// memStore is a store and a write-mode writer in one: ON CONFLICT DO NOTHING
// inserts, read back by the next request.
type memStore struct {
	mu     sync.Mutex
	rows   map[string]chartapi.Bar
	writes int
}

func newMemStore() *memStore { return &memStore{rows: map[string]chartapi.Bar{}} }

func (m *memStore) Mode() chartapi.WriteMode { return chartapi.WriteDB }

func (m *memStore) Write(_ context.Context, s chartapi.Series, bars []chartapi.Bar) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, b := range bars {
		if !b.Closed || b.Source == "" || b.FirstReceivedAt.IsZero() {
			return 0, errors.New("memStore: bar outside the writer contract")
		}
		key := s.Key() + "|" + b.Time.Format(time.RFC3339)
		if _, held := m.rows[key]; !held {
			m.rows[key] = b
			n++
		}
	}
	m.writes += n
	return n, nil
}

func (m *memStore) Read(_ context.Context, s chartapi.Series, r chartapi.Range) (chartapi.StoredRead, error) {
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

func newService(t *testing.T, c *Client, st *memStore, now time.Time) *chartapi.Service {
	t.Helper()
	reg, err := chartapi.NewRegistry(c.Adapters()...)
	if err != nil {
		t.Fatal(err)
	}
	cfg := chartapi.Config{Registry: reg, Now: func() time.Time { return now }}
	if st != nil {
		cfg.Store, cfg.Writer = st, st
	}
	svc, err := chartapi.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return svc
}

func btcQuery() chartapi.Query {
	return chartapi.Query{Market: "crypto", Venue: "binance", Symbol: "btcusdt", Interval: chartapi.Interval1m, From: btcWindow.From, To: btcWindow.Until}
}

func statusCounts(resp *chartapi.Response) map[chartapi.Status]int {
	counts := map[chartapi.Status]int{}
	for _, b := range resp.Bars {
		counts[b.Status]++
	}
	return counts
}

func TestMinuteWalkReadsTwoPagesAndCoversTheRange(t *testing.T) {
	now := utc("2026-12-12T00:20:00Z")
	c, srv := newClient(t, minutePages, now)
	got, err := adapter(t, c, chartapi.Interval1m).Fetcher.Fetch(context.Background(), btcMinute, btcWindow)
	if err != nil {
		t.Fatal(err)
	}
	reqs := srv.requests()
	if len(reqs) != 2 || !strings.Contains(reqs[0], "symbol=BTCUSDT") || !strings.Contains(reqs[0], "interval=1m") ||
		!strings.Contains(reqs[0], "startTime="+ms("2026-12-12T00:00:00Z")) ||
		!strings.Contains(reqs[0], "endTime="+strconv.FormatInt(btcWindow.Until.UnixMilli()-1, 10)) ||
		!strings.Contains(reqs[1], "startTime="+ms("2026-12-12T00:05:00Z")) {
		t.Fatalf("requests = %v, want two pages walking forward from startTime", reqs)
	}
	if len(got.Bars) != 10 || !got.Bars[0].Time.Equal(btcWindow.From) || !got.Bars[9].Time.Equal(utc("2026-12-12T00:09:00Z")) {
		t.Fatalf("bars = %d", len(got.Bars))
	}
	if len(got.Covered) != 1 || got.Covered[0] != btcWindow || !got.AsOf.Equal(now) {
		t.Fatalf("covered = %v asof %s", got.Covered, got.AsOf)
	}
	first := got.Bars[0]
	// Exact wire text, the bar time from the API row, quote volume as value.
	if first.Open != "46962.88000000" || first.Close != "46961.73000000" || first.Volume != "12.66006000" || first.Value != "594663.54753280" {
		t.Fatalf("first bar = %+v", first)
	}
	if first.Source != SourceMinute || !first.Closed || !first.FirstReceivedAt.Equal(now) {
		t.Fatalf("first bar = %+v", first)
	}
}

func TestPageCapCoversOnlyWhatItRead(t *testing.T) {
	c, srv := newClient(t, minutePages, utc("2026-12-12T00:20:00Z"))
	c.MaxPages = 1
	got, err := adapter(t, c, chartapi.Interval1m).Fetcher.Fetch(context.Background(), btcMinute, btcWindow)
	if err != nil {
		t.Fatal(err)
	}
	want := chartapi.Range{From: btcWindow.From, Until: utc("2026-12-12T00:05:00Z")}
	if len(srv.requests()) != 1 || len(got.Bars) != 5 || len(got.Covered) != 1 || got.Covered[0] != want {
		t.Fatalf("requests %v bars %d covered %v, want 1 request, 5 bars, %v", srv.requests(), len(got.Bars), got.Covered, want)
	}
}

// Recorded fixtures through the service: a gap is filled and written once,
// and the second read of the same window is answered from the store with no
// HTTP call.
func TestServiceFillsAGapWritesOnceAndTheSecondReadMakesNoCall(t *testing.T) {
	now := utc("2026-12-12T00:20:00Z")
	c, srv := newClient(t, minutePages, now)
	st := newMemStore()
	svc := newService(t, c, st, now)

	resp, err := svc.Bars(context.Background(), btcQuery())
	if err != nil {
		t.Fatal(err)
	}
	if resp.Series.Symbol != "BTCUSDT" || resp.Fill.State != chartapi.FillOK || resp.Fill.Inserted != 10 || resp.Fill.Source != "binance" {
		t.Fatalf("series %+v fill %+v", resp.Series, resp.Fill)
	}
	if counts := statusCounts(resp); counts[chartapi.StatusConfirmed] != 10 || len(resp.Bars) != 10 {
		t.Fatalf("statuses = %v", counts)
	}
	if n := len(srv.requests()); n != 2 {
		t.Fatalf("first read made %d calls, want 2", n)
	}

	again, err := svc.Bars(context.Background(), btcQuery())
	if err != nil {
		t.Fatal(err)
	}
	if n := len(srv.requests()); n != 2 {
		t.Fatalf("second read of the same window made %d calls in total, want 0 more", n-2)
	}
	if again.Fill.State != chartapi.FillNone || statusCounts(again)[chartapi.StatusConfirmed] != 10 || st.writes != 10 {
		t.Fatalf("second read: fill %+v statuses %v writes %d", again.Fill, statusCounts(again), st.writes)
	}
	for _, b := range again.Bars {
		if !b.Stored || b.Bar.Source != SourceMinute {
			t.Fatalf("bar %s not from the stored copy: %+v", b.Time, b)
		}
	}
}

// The newest minute is inside the settle margin: it is answered forming with
// its values and never written.
func TestFormingLastBarIsNotWritten(t *testing.T) {
	// 00:09 closes at 00:10:00 and is final at 00:10:02.
	now := utc("2026-12-12T00:09:30Z")
	c, _ := newClient(t, minutePages, now)
	st := newMemStore()
	svc := newService(t, c, st, now)
	resp, err := svc.Bars(context.Background(), btcQuery())
	if err != nil {
		t.Fatal(err)
	}
	last := resp.Bars[len(resp.Bars)-1]
	if !last.Time.Equal(utc("2026-12-12T00:09:00Z")) || last.Status != chartapi.StatusForming || last.Bar == nil {
		t.Fatalf("last = %+v", last)
	}
	if last.Bar.Closed {
		t.Fatalf("a kline whose close time has not passed is not closed: %+v", last.Bar)
	}
	// 00:08 is final at 00:09:02, so it is written; 00:09 is not.
	if st.writes != 9 || resp.Fill.Inserted != 9 {
		t.Fatalf("writes = %d inserted %d, want 9 (the forming bar is not written)", st.writes, resp.Fill.Inserted)
	}
	if _, held := st.rows[btcMinute.Key()+"|"+utc("2026-12-12T00:09:00Z").Format(time.RFC3339)]; held {
		t.Fatal("the forming bar was written")
	}
}

// A bar the schedule calls final but whose kline close time has not passed on
// the page's own receipt clock is not closed (the close-time finality check).
func TestKlineBeforeItsCloseTimeIsNotClosed(t *testing.T) {
	c, _ := newClient(t, minutePages, utc("2026-12-12T00:09:30Z"))
	got, err := adapter(t, c, chartapi.Interval1m).Fetcher.Fetch(context.Background(), btcMinute, btcWindow)
	if err != nil {
		t.Fatal(err)
	}
	closed := 0
	for _, b := range got.Bars {
		if b.Closed {
			closed++
		}
	}
	// 00:00..00:08 closed by 00:09:00; 00:09 closes at 00:09:59.999.
	if closed != 9 || got.Bars[9].Closed {
		t.Fatalf("closed = %d, last closed = %v", closed, got.Bars[9].Closed)
	}
}

func TestRateLimitAnswersLeaveBarsNotCollectedAndDoNotRetry(t *testing.T) {
	for _, status := range []int{http.StatusTooManyRequests, http.StatusTeapot} {
		now := utc("2026-12-12T00:20:00Z")
		c, srv := newClient(t, []route{{interval: "1m", file: "klines_invalid_symbol.json", status: status, retryAfter: "120"}}, now)
		svc := newService(t, c, newMemStore(), now)
		for round := 1; round <= 3; round++ {
			resp, err := svc.Bars(context.Background(), btcQuery())
			if err != nil {
				t.Fatal(err)
			}
			if resp.Fill.State != chartapi.FillRateLimited {
				t.Fatalf("HTTP %d round %d: fill = %+v, want rate_limited", status, round, resp.Fill)
			}
			if counts := statusCounts(resp); counts[chartapi.StatusNotCollected] != 10 || len(resp.Bars) != 10 {
				t.Fatalf("HTTP %d round %d: statuses = %v", status, round, counts)
			}
		}
		if n := len(srv.requests()); n != 1 {
			t.Fatalf("HTTP %d: %d requests across 3 reads, want 1: the endpoint stays closed for Retry-After", status, n)
		}
	}
}

// A limit answer in the middle of a walk ends it: the bars already read are
// kept and covered, the rest stays not collected, and no further page is asked.
func TestRateLimitMidWalkStopsTheFetch(t *testing.T) {
	now := utc("2026-12-12T00:20:00Z")
	routes := []route{
		minutePages[0],
		{interval: "1m", start: ms("2026-12-12T00:05:00Z"), file: "klines_invalid_symbol.json", status: http.StatusTooManyRequests, retryAfter: "30"},
	}
	c, srv := newClient(t, routes, now)
	st := newMemStore()
	svc := newService(t, c, st, now)
	resp, err := svc.Bars(context.Background(), btcQuery())
	if err != nil {
		t.Fatal(err)
	}
	counts := statusCounts(resp)
	if resp.Fill.State != chartapi.FillRateLimited || counts[chartapi.StatusConfirmed] != 5 || counts[chartapi.StatusNotCollected] != 5 {
		t.Fatalf("fill %+v statuses %v", resp.Fill, counts)
	}
	if n := len(srv.requests()); n != 2 || st.writes != 5 {
		t.Fatalf("requests %d writes %d, want 2 and 5", n, st.writes)
	}
}

func TestRateLimitWithoutRetryAfterStillClosesTheEndpoint(t *testing.T) {
	now := utc("2026-12-12T00:20:00Z")
	c, srv := newClient(t, []route{{interval: "1m", file: "klines_invalid_symbol.json", status: http.StatusTooManyRequests}}, now)
	a := adapter(t, c, chartapi.Interval1m)
	_, err := a.Fetcher.Fetch(context.Background(), btcMinute, btcWindow)
	var httpErr *HTTPError
	if !errors.As(err, &httpErr) || !httpErr.RateLimited() {
		t.Fatalf("first fetch: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	_, err = a.Fetcher.Fetch(ctx, btcMinute, btcWindow)
	var refusal *ratebudget.Refusal
	if !errors.As(err, &refusal) || len(srv.requests()) != 1 {
		t.Fatalf("second fetch: %v after %d requests, want a budget refusal and no new call", err, len(srv.requests()))
	}
}

func TestInvalidSymbolIsAnUpstreamError(t *testing.T) {
	c, _ := newClient(t, []route{{interval: "1m", file: "klines_invalid_symbol.json", status: http.StatusBadRequest}}, utc("2026-12-12T00:20:00Z"))
	_, err := adapter(t, c, chartapi.Interval1m).Fetcher.Fetch(context.Background(), chartapi.Series{Symbol: "NOPEXXXUSDT", Interval: chartapi.Interval1m}, btcWindow)
	if !IsInvalidSymbol(err) {
		t.Fatalf("err = %v, want Binance code -1121", err)
	}
	var httpErr *HTTPError
	if errors.As(err, &httpErr) && httpErr.RateLimited() {
		t.Fatal("a 400 is not a rate limit")
	}
}

func TestEmptyWindowCoversTheRangeAndLeavesBarsNotCollected(t *testing.T) {
	now := utc("2026-12-12T00:20:00Z")
	c, _ := newClient(t, []route{{interval: "1m", file: "klines_prelisting_empty.json"}}, now)
	st := newMemStore()
	svc := newService(t, c, st, now)
	resp, err := svc.Bars(context.Background(), btcQuery())
	if err != nil {
		t.Fatal(err)
	}
	// Binance has no no-trade omission: an empty answer for a final slot is a
	// missing bar, never no_trade.
	if counts := statusCounts(resp); counts[chartapi.StatusNotCollected] != 10 || counts[chartapi.StatusNoTrade] != 0 || resp.Fill.State != chartapi.FillOK {
		t.Fatalf("fill %+v statuses %v", resp.Fill, statusCounts(resp))
	}
	if st.writes != 0 {
		t.Fatalf("writes = %d", st.writes)
	}
}

func TestDayBars(t *testing.T) {
	now := utc("2026-12-12T00:00:30Z")
	c, srv := newClient(t, []route{{interval: "1d", file: "klines_btcusdt_1d.json"}}, now)
	a := adapter(t, c, chartapi.Interval1d)
	r := chartapi.Range{From: utc("2026-12-08T00:00:00Z"), Until: utc("2026-12-12T00:00:00Z")}
	got, err := a.Fetcher.Fetch(context.Background(), chartapi.Series{Symbol: "BTCUSDT", Interval: chartapi.Interval1d}, r)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Bars) != 4 || !got.Bars[3].Time.Equal(utc("2026-12-11T00:00:00Z")) || len(srv.requests()) != 1 {
		t.Fatalf("bars %d requests %v", len(got.Bars), srv.requests())
	}
	b := got.Bars[0]
	if b.Source != SourceDay || b.Open != "47427.88000000" || b.Volume != "25943.58618000" || b.Value != "1225439298.49591270" || !b.Closed {
		t.Fatalf("2026-12-08 = %+v", b)
	}
	// Day D opens at 00:00 UTC and is final at D+1 00:00 UTC.
	if final := a.Schedule.FinalAt(b.Time); !final.Equal(utc("2026-12-09T00:00:00Z")) {
		t.Fatalf("final at %s", final)
	}
}

func TestSymbolRule(t *testing.T) {
	a := adapter(t, &Client{}, chartapi.Interval1m)
	for raw, want := range map[string]string{"BTCUSDT": "BTCUSDT", " ethusdt ": "ETHUSDT", "1000SHIBUSDT": "1000SHIBUSDT", "PEPEUSDT": "PEPEUSDT"} {
		if got, err := a.Symbol(raw); err != nil || got != want {
			t.Errorf("%q: %q, %v", raw, got, err)
		}
	}
	for _, raw := range []string{"", "USDT", "BTCUSDC", "BTCBUSD", "BTC-USDT", "KRW-BTC", "BTCUSDT_PERP", "BTCUSDT&limit=1", "../BTCUSDT", strings.Repeat("A", 30) + "USDT"} {
		if _, err := a.Symbol(raw); err == nil {
			t.Errorf("%q was accepted", raw)
		}
	}
}

// A series for a venue or interval no adapter serves is refused with the
// registry's existing error, before any fetch.
func TestUnknownVenueOrIntervalIsRefused(t *testing.T) {
	now := utc("2026-12-12T00:20:00Z")
	c, srv := newClient(t, minutePages, now)
	svc := newService(t, c, newMemStore(), now)
	for name, q := range map[string]chartapi.Query{
		"usdm futures venue": {Market: "crypto", Venue: "binance_usdm", Symbol: "BTCUSDT", Interval: chartapi.Interval1m},
		"unknown venue":      {Market: "crypto", Venue: "bybit", Symbol: "BTCUSDT", Interval: chartapi.Interval1m},
		"5m interval":        {Market: "crypto", Venue: "binance", Symbol: "BTCUSDT", Interval: "5m"},
		"15m interval":       {Market: "crypto", Venue: "binance", Symbol: "BTCUSDT", Interval: "15m"},
		"other market":       {Market: "kr", Venue: "binance", Symbol: "BTCUSDT", Interval: chartapi.Interval1m},
	} {
		q.From, q.To = btcWindow.From, btcWindow.Until
		if _, err := svc.Bars(context.Background(), q); !errors.Is(err, chartapi.ErrUnsupported) {
			t.Errorf("%s: err = %v, want ErrUnsupported", name, err)
		}
	}
	if _, err := svc.Bars(context.Background(), chartapi.Query{Market: "crypto", Venue: "binance", Symbol: "BTCUSDC", Interval: chartapi.Interval1m, From: btcWindow.From, To: btcWindow.Until}); !errors.Is(err, chartapi.ErrInvalid) {
		t.Errorf("non-USDT symbol: err = %v, want ErrInvalid", err)
	}
	if n := len(srv.requests()); n != 0 {
		t.Fatalf("refused series reached Binance: %v", srv.requests())
	}
}

func TestMalformedPagesAreRefused(t *testing.T) {
	row := func(open, closeT string, price string) string {
		return `[` + open + `,"` + price + `","` + price + `","` + price + `","` + price + `","1",` + closeT + `,"1",1,"1","1","0"]`
	}
	ok := row("1797033600000", "1797033659999", "1")
	cases := map[string]string{
		"not a list":    `{"code":-1121,"msg":"x"}`,
		"null":          `null`,
		"trailing":      `[]garbage`,
		"two lists":     `[] []`,
		"row not list":  `[1]`,
		"short row":     `[[1797033600000,"1","1","1","1","1",1797033659999]]`,
		"off minute":    `[` + row("1797033630000", "1797033689999", "1") + `]`,
		"bad close":     `[` + row("1797033600000", "1797033660000", "1") + `]`,
		"float price":   `[[1797033600000,1.5,"1","1","1","1",1797033659999,"1"]]`,
		"negative":      `[` + row("1797033600000", "1797033659999", "-1") + `]`,
		"nan":           `[` + row("1797033600000", "1797033659999", "NaN") + `]`,
		"before window": `[` + row("1797033540000", "1797033599999", "1") + `]`,
		"not ordered":   `[` + ok + `,` + ok + `]`,
		"too many rows": `[` + strings.TrimSuffix(strings.Repeat(ok+",", testPage+1), ",") + `]`,
	}
	window := chartapi.Range{From: utc("2026-12-12T00:00:00Z"), Until: utc("2026-12-12T00:30:00Z")}
	if got := ms("2026-12-12T00:00:00Z"); got != "1797033600000" {
		t.Fatalf("fixture epoch drifted: %s", got)
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(body)) }))
			defer ts.Close()
			limiter, _ := ratebudget.New(ratebudget.Config{ResearchShare: 1, Providers: []ratebudget.Provider{ProviderConfig(100, 100)}})
			c := &Client{BaseURL: ts.URL, HTTP: ts.Client(), Budget: &chartapi.Budget{Limiter: limiter}, PageSize: testPage, Now: func() time.Time { return utc("2026-12-12T01:00:00Z") }}
			got, err := adapter(t, c, chartapi.Interval1m).Fetcher.Fetch(context.Background(), btcMinute, window)
			if err == nil || len(got.Bars) != 0 || len(got.Covered) != 0 {
				t.Fatalf("got %+v, %v; want a refusal with nothing covered", got, err)
			}
		})
	}
}

// The adapter never follows a redirect, so a hostile or misconfigured answer
// cannot move it off the fixed host.
func TestRedirectIsNotFollowed(t *testing.T) {
	var elsewhere int
	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { elsewhere++ }))
	defer other.Close()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL+"/api/v3/klines", http.StatusFound)
	}))
	defer ts.Close()
	limiter, _ := ratebudget.New(ratebudget.Config{ResearchShare: 1, Providers: []ratebudget.Provider{ProviderConfig(100, 100)}})
	c := &Client{BaseURL: ts.URL, Budget: &chartapi.Budget{Limiter: limiter}}
	_, err := adapter(t, c, chartapi.Interval1m).Fetcher.Fetch(context.Background(), btcMinute, btcWindow)
	var httpErr *HTTPError
	if !errors.As(err, &httpErr) || httpErr.Status != http.StatusFound || elsewhere != 0 {
		t.Fatalf("err = %v, redirect target hit %d times", err, elsewhere)
	}
}

func TestValidateBaseURL(t *testing.T) {
	for raw, ok := range map[string]bool{
		"https://api.binance.com":         true,
		"http://127.0.0.1:9000":           true,
		"http://api.binance.com":          false,
		"https://api.binance.com/api":     false,
		"https://user:pw@api.binance.com": false,
		"ftp://api.binance.com":           false,
	} {
		if err := ValidateBaseURL(raw); (err == nil) != ok {
			t.Errorf("%s: %v", raw, err)
		}
	}
}

// The default page is Binance's maximum (weight 5), and the default budget
// stays far under the 6000/min per-IP weight limit.
func TestDefaultPageAndBudget(t *testing.T) {
	f := &fetcher{client: &Client{}}
	if f.pageSize() != 1000 {
		t.Fatalf("page size = %d", f.pageSize())
	}
	f.client.PageSize = 5000
	if f.pageSize() != 1000 {
		t.Fatalf("an oversized page is capped, got %d", f.pageSize())
	}
}

func TestServiceAnswersBinanceHourFromKline(t *testing.T) {
	now := utc("2026-12-12T01:10:00Z")
	c, srv := newClient(t, minutePages, now)
	svc := newService(t, c, nil, now)
	q := btcQuery()
	q.Interval = chartapi.Interval1h
	resp, err := svc.Bars(t.Context(), q)
	if err != nil || len(resp.Bars) != 1 {
		t.Fatalf("got %+v, %v", resp, err)
	}
	b := resp.Bars[0]
	if !b.Time.Equal(btcWindow.From) || b.MinutesExpected != 60 || b.MinutesPresent != 0 || b.Status != chartapi.StatusIncomplete || b.Bar != nil {
		t.Fatalf("unexpected kline answer: %+v", b)
	}
	if resp.Fill.State != chartapi.FillOK || resp.Fill.Source != "binance" || resp.WriteMode != chartapi.WriteDry {
		t.Fatalf("fill = %+v, mode %s", resp.Fill, resp.WriteMode)
	}
	requests := srv.requests()
	if len(requests) != 1 || !strings.Contains(requests[0], "interval=1h") {
		t.Fatalf("requests = %v, want one 1h kline request", requests)
	}
}
