package binancebars

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// klineServer serves synthetic closed 1m klines for every minute in the
// requested range (capped at limit), or a recorded body when fixed is set.
type klineServer struct {
	mu      sync.Mutex
	paths   []string
	queries []string
	missing map[int64]bool
	noTrade map[int64]bool
	invalid map[int64]bool
	// untimed prepends a member without a usable open time to every page.
	untimed bool
	// after runs once each request has been answered.
	after    func()
	status   int
	fixed    []byte
	requests int
}

func (s *klineServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests++
	s.paths = append(s.paths, r.URL.Path)
	s.queries = append(s.queries, r.URL.RawQuery)
	if r.Header.Get("X-MBX-APIKEY") != "" {
		http.Error(w, "credential sent", http.StatusBadRequest)
		return
	}
	if s.status != 0 {
		w.Header().Set("Retry-After", "7")
		w.WriteHeader(s.status)
		return
	}
	if s.fixed != nil {
		_, _ = w.Write(s.fixed)
		return
	}
	start, _ := strconv.ParseInt(r.URL.Query().Get("startTime"), 10, 64)
	end, _ := strconv.ParseInt(r.URL.Query().Get("endTime"), 10, 64)
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	var rows []string
	for t := start; t <= end && len(rows) < limit; t += 60000 {
		if s.missing[t] {
			continue
		}
		if s.noTrade[t] { // Binance carry-forward kline: no trades, zero volume
			rows = append(rows, fmt.Sprintf(`[%d,"100.5","100.5","100.5","100.5","0",%d,"0",0,"0","0","0"]`, t, t+59999))
			continue
		}
		if s.invalid[t] {
			rows = append(rows, fmt.Sprintf(`[%d,"101.0","99.0","100.0","100.0","1",%d,"100",3,"0","0","0"]`, t, t+59999))
			continue
		}
		rows = append(rows, fmt.Sprintf(`[%d,"100.0","101.0","99.0","100.5","2.5",%d,"250.0",7,"1","100","0"]`, t, t+59999))
	}
	if s.untimed {
		rows = append([]string{`[null]`}, rows...)
	}
	_, _ = w.Write([]byte("[" + strings.Join(rows, ",") + "]"))
	if s.after != nil {
		s.after()
	}
}

func newTestREST(t *testing.T, venue Venue, srv *klineServer, now func() time.Time) *RESTClient {
	t.Helper()
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	c, err := NewRESTClient(venue, ts.URL, true)
	if err != nil {
		t.Fatal(err)
	}
	c.spacing = 0
	c.now = now
	return c
}

func fixedClock(at time.Time) func() time.Time { return func() time.Time { return at } }

func TestKlinesUsesTheVenuePathAndRecordedBody(t *testing.T) {
	for venue, tc := range map[Venue]struct{ path, fixture string }{
		Spot: {"/api/v3/klines", "rest_spot_btcusdt.json"},
		USDM: {"/fapi/v1/klines", "rest_usdm_btcusdt.json"},
	} {
		srv := &klineServer{fixed: readFixture(t, tc.fixture)}
		// Observed just after the last recorded kline opened: it is forming.
		last := time.UnixMilli(1796012280000).UTC()
		c := newTestREST(t, venue, srv, fixedClock(last.Add(30*time.Second)))
		from := time.UnixMilli(1796012040000).UTC()
		res, err := c.Klines(t.Context(), "BTCUSDT", from, from.Add(10*time.Minute))
		bars, reached := res.Bars, res.Reached
		if err != nil {
			t.Fatal(err)
		}
		if srv.paths[0] != tc.path || !strings.Contains(srv.queries[0], "interval=1m") || !strings.Contains(srv.queries[0], "limit=1000") {
			t.Fatalf("%s request %s?%s", venue, srv.paths[0], srv.queries[0])
		}
		if len(bars) != 4 || !reached.Equal(last) {
			t.Fatalf("%s: %d bars, reached %s; want 4 closed and resume at the forming bar", venue, len(bars), reached)
		}
		for _, b := range bars {
			if b.Venue != venue || b.Source != venue.RESTSource() || b.ReceivedAt.IsZero() {
				t.Fatalf("%s bar %+v", venue, b)
			}
		}
	}
}

func TestKlinesPagesForwardAndStopsAtTheCap(t *testing.T) {
	from := time.Date(2026, 11, 20, 0, 0, 0, 0, time.UTC)
	now := from.Add(30 * 24 * time.Hour)
	srv := &klineServer{}
	c := newTestREST(t, Spot, srv, fixedClock(now))
	to := from.Add(2500 * time.Minute)
	res, err := c.Klines(t.Context(), "BTCUSDT", from, to)
	bars, reached := res.Bars, res.Reached
	if err != nil || len(bars) != 2500 || !reached.Equal(to) || srv.requests != 3 {
		t.Fatalf("bars %d reached %s requests %d err %v", len(bars), reached, srv.requests, err)
	}
	for i, b := range bars {
		if !b.OpenTime.Equal(from.Add(time.Duration(i) * time.Minute)) {
			t.Fatalf("bar %d at %s", i, b.OpenTime)
		}
	}
	srv.requests = 0
	far := from.Add(RESTMaxPages*RESTPageLimit*time.Minute + 5*time.Minute)
	res, err = c.Klines(t.Context(), "BTCUSDT", from, far)
	bars, reached = res.Bars, res.Reached
	if err != nil || srv.requests != RESTMaxPages || len(bars) != RESTMaxPages*RESTPageLimit ||
		!reached.Equal(from.Add(RESTMaxPages*RESTPageLimit*time.Minute)) {
		t.Fatalf("capped: bars %d reached %s requests %d err %v", len(bars), reached, srv.requests, err)
	}
}

func TestKlinesRateLimitIsReturnedNotRetried(t *testing.T) {
	for _, status := range []int{http.StatusTooManyRequests, http.StatusTeapot} {
		srv := &klineServer{status: status}
		now := time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
		c := newTestREST(t, USDM, srv, fixedClock(now))
		var slept []time.Duration
		c.sleep = func(_ context.Context, d time.Duration) error { slept = append(slept, d); return nil }
		res, err := c.Klines(t.Context(), "BTCUSDT", now.Add(-time.Hour), now)
		reached := res.Reached
		var limited *RateLimitedError
		if !errors.As(err, &limited) || limited.RetryAfter != 7*time.Second || srv.requests != 1 || !reached.Equal(now.Add(-time.Hour)) {
			t.Fatalf("%d: err %v requests %d", status, err, srv.requests)
		}
		// The next request waits out Retry-After.
		_, _ = c.Klines(t.Context(), "BTCUSDT", now.Add(-time.Hour), now)
		if slept[len(slept)-1] != 7*time.Second {
			t.Fatalf("%d: next wait %v", status, slept)
		}
	}
}

// One malformed row and Binance's zero-trade carry-forward rows are skipped
// without losing the page's valid rows, and paging follows the raw page so a
// full page of skipped rows still moves on to later traded minutes.
func TestKlinesSkipsBadAndNoTradeRowsButKeepsPaging(t *testing.T) {
	from := time.Date(2026, 11, 20, 0, 0, 0, 0, time.UTC)
	srv := &klineServer{noTrade: map[int64]bool{}, invalid: map[int64]bool{from.Add(3 * time.Minute).UnixMilli(): true}}
	for m := 1000; m < 2000; m++ { // the whole second page has no trades
		srv.noTrade[from.Add(time.Duration(m)*time.Minute).UnixMilli()] = true
	}
	c := newTestREST(t, Spot, srv, fixedClock(from.Add(30*24*time.Hour)))
	to := from.Add(2100 * time.Minute)
	res, err := c.Klines(t.Context(), "BTCUSDT", from, to)
	if err != nil || !res.Reached.Equal(to) || srv.requests != 3 {
		t.Fatalf("reached %s requests %d err %v", res.Reached, srv.requests, err)
	}
	if len(res.Bars) != 999+100 || res.Invalid != 1 || res.NoTrade != 1000 {
		t.Fatalf("bars %d invalid %d noTrade %d", len(res.Bars), res.Invalid, res.NoTrade)
	}
	for _, b := range res.Bars {
		if b.TradeCount == 0 || b.OpenTime.Equal(from.Add(3*time.Minute)) {
			t.Fatalf("written %+v", b)
		}
	}
}

// A row outside the requested range is dropped and makes the call uncertain.
func TestKlinesDropsRowsOutsideTheRequestedRange(t *testing.T) {
	srv := &klineServer{fixed: readFixture(t, "rest_spot_btcusdt.json")}
	first := time.UnixMilli(1796012040000).UTC()
	c := newTestREST(t, Spot, srv, fixedClock(first.Add(time.Hour)))
	res, err := c.Klines(t.Context(), "BTCUSDT", first.Add(time.Minute), first.Add(3*time.Minute))
	if err != nil || !res.Uncertain || len(res.Bars) != 2 || !res.Bars[0].OpenTime.Equal(first.Add(time.Minute)) {
		t.Fatalf("%+v %v", res, err)
	}
}
