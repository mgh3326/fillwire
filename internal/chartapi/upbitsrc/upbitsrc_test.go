package upbitsrc

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi"
	"github.com/mgh3326/fillwire/internal/ratebudget"
)

// The fixtures in testdata are Upbit public quotation responses recorded on
// 2026-11-30 (see testdata/README.md):
//
//	minutes_krw_btc_page1.json  KRW-BTC 1m, to=2026-11-30T03:00:00Z, 200 bars 23:40..02:59
//	minutes_krw_btc_page2.json  KRW-BTC 1m, to=2026-11-29T23:40:00Z, 200 bars 20:20..23:39
//	minutes_krw_moc.json        KRW-MOC 1m, to=2026-11-30T03:00:00Z, 30 bars with no-trade gaps
//	days_krw_btc.json           KRW-BTC 1d, to=2026-11-29T00:00:00Z, 4 bars 11-25..11-28
//	minutes_unknown_market.json the 404 body for an unknown market

type recorded struct {
	path, market, to, file string
	status                 int
}

type upbitServer struct {
	t      *testing.T
	routes []recorded
	mu     sync.Mutex
	seen   []string
}

func (u *upbitServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	u.mu.Lock()
	u.seen = append(u.seen, r.URL.Path+"?"+r.URL.RawQuery)
	u.mu.Unlock()
	if q.Get("count") != "200" || r.Header.Get("User-Agent") == "" {
		u.t.Errorf("request %s: count must be 200 and a User-Agent set", r.URL)
	}
	for _, route := range u.routes {
		if route.path == r.URL.Path && route.market == q.Get("market") && (route.to == "" || route.to == q.Get("to")) {
			body, err := os.ReadFile(filepath.Join("testdata", route.file))
			if err != nil {
				u.t.Fatal(err)
			}
			status := route.status
			if status == 0 {
				status = http.StatusOK
			}
			w.WriteHeader(status)
			_, _ = w.Write(body)
			return
		}
	}
	// Past the recorded history: Upbit answers an empty list.
	_, _ = w.Write([]byte("[]"))
}

func (u *upbitServer) requests() []string {
	u.mu.Lock()
	defer u.mu.Unlock()
	return append([]string(nil), u.seen...)
}

func newClient(t *testing.T, routes []recorded, now time.Time) (*Client, *upbitServer) {
	t.Helper()
	srv := &upbitServer{t: t, routes: routes}
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	limiter, err := ratebudget.New(ratebudget.Config{ResearchShare: 1, Providers: []ratebudget.Provider{ProviderConfig(100, 100)}})
	if err != nil {
		t.Fatal(err)
	}
	return &Client{
		BaseURL: ts.URL,
		HTTP:    ts.Client(),
		Budget:  &chartapi.Budget{Limiter: limiter},
		Now:     func() time.Time { return now },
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

func utc(s string) time.Time {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		panic(err)
	}
	return t
}

var btcPages = []recorded{
	{path: "/v1/candles/minutes/1", market: "KRW-BTC", to: "2026-11-30T03:00:00Z", file: "minutes_krw_btc_page1.json"},
	{path: "/v1/candles/minutes/1", market: "KRW-BTC", to: "2026-11-29T23:40:00Z", file: "minutes_krw_btc_page2.json"},
}

func TestMinuteWalkReadsTwoPagesAndCoversTheRange(t *testing.T) {
	now := utc("2026-11-30T03:05:00Z")
	c, srv := newClient(t, btcPages, now)
	a := adapter(t, c, chartapi.Interval1m)
	r := chartapi.Range{From: utc("2026-11-29T21:00:00Z"), Until: utc("2026-11-30T03:00:00Z")}
	got, err := a.Fetcher.Fetch(context.Background(), chartapi.Series{Market: "crypto", Venue: "upbit", Symbol: "KRW-BTC", Interval: chartapi.Interval1m}, r)
	if err != nil {
		t.Fatal(err)
	}
	if n := len(srv.requests()); n != 2 {
		t.Fatalf("requests = %d %v, want 2 pages", n, srv.requests())
	}
	if len(got.Bars) != 360 {
		t.Fatalf("bars = %d, want the 360 minutes 21:00..02:59 (BTC traded every minute)", len(got.Bars))
	}
	if !got.Bars[0].Time.Equal(r.From) || !got.Bars[359].Time.Equal(utc("2026-11-30T02:59:00Z")) {
		t.Fatalf("bars span %s..%s", got.Bars[0].Time, got.Bars[359].Time)
	}
	if len(got.Covered) != 1 || got.Covered[0] != r {
		t.Fatalf("covered = %v, want the whole range", got.Covered)
	}
	last := got.Bars[359]
	// Exact wire text, not a float round trip.
	if last.Open != "81769000.00000000" || last.Close != "81776000.00000000" || last.Volume != "0.34502106" || last.Value != "28197340.53279000" {
		t.Fatalf("last bar = %+v", last)
	}
	if last.Source != SourceMinute || !last.Closed || !last.FirstReceivedAt.Equal(now) || !got.AsOf.Equal(now) {
		t.Fatalf("last bar = %+v asof %s", last, got.AsOf)
	}
}

func TestMinuteWalkPageCapCoversOnlyWhatItRead(t *testing.T) {
	c, _ := newClient(t, btcPages, utc("2026-11-30T03:05:00Z"))
	c.MaxPages = 1
	a := adapter(t, c, chartapi.Interval1m)
	r := chartapi.Range{From: utc("2026-11-29T21:00:00Z"), Until: utc("2026-11-30T03:00:00Z")}
	got, err := a.Fetcher.Fetch(context.Background(), chartapi.Series{Symbol: "KRW-BTC", Interval: chartapi.Interval1m}, r)
	if err != nil {
		t.Fatal(err)
	}
	want := chartapi.Range{From: utc("2026-11-29T23:40:00Z"), Until: r.Until}
	if len(got.Bars) != 200 || len(got.Covered) != 1 || got.Covered[0] != want {
		t.Fatalf("bars %d covered %v, want 200 and %v", len(got.Bars), got.Covered, want)
	}
}

// End to end through the service: an illiquid market's missing minutes come
// back as confirmed bars and certified no-trade minutes, and the final ones
// are written.
func TestServiceFillsAnIlliquidMarketWithNoTradeMinutes(t *testing.T) {
	now := utc("2026-11-30T03:05:00Z")
	c, _ := newClient(t, []recorded{{path: "/v1/candles/minutes/1", market: "KRW-MOC", to: "2026-11-30T03:00:00Z", file: "minutes_krw_moc.json"}}, now)
	reg, err := chartapi.NewRegistry(c.Adapters()...)
	if err != nil {
		t.Fatal(err)
	}
	w := &captureWriter{}
	svc, err := chartapi.New(chartapi.Config{Registry: reg, Writer: w, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := svc.Bars(context.Background(), chartapi.Query{Market: "crypto", Venue: "upbit", Symbol: "krw-moc", Interval: chartapi.Interval1m, From: utc("2026-11-30T02:30:00Z"), To: utc("2026-11-30T03:00:00Z")})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Series.Symbol != "KRW-MOC" || resp.Fill.State != chartapi.FillOK {
		t.Fatalf("series %+v fill %+v", resp.Series, resp.Fill)
	}
	counts := map[chartapi.Status]int{}
	for _, b := range resp.Bars {
		counts[b.Status]++
	}
	// The page holds one bar in 02:30..02:59 (02:59); the short page certifies the rest.
	if counts[chartapi.StatusConfirmed] != 1 || counts[chartapi.StatusNoTrade] != 29 || len(resp.Bars) != 30 {
		t.Fatalf("statuses = %v", counts)
	}
	if last := resp.Bars[29]; last.Status != chartapi.StatusConfirmed || last.Bar.Source != SourceMinute {
		t.Fatalf("02:59 = %+v", last)
	}
	if len(w.bars) != 1 || !w.bars[0].Time.Equal(utc("2026-11-30T02:59:00Z")) {
		t.Fatalf("written = %+v", w.bars)
	}
}

type captureWriter struct {
	mu   sync.Mutex
	bars []chartapi.Bar
}

func (w *captureWriter) Mode() chartapi.WriteMode { return chartapi.WriteShadow }
func (w *captureWriter) Write(_ context.Context, _ chartapi.Series, bars []chartapi.Bar) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.bars = append(w.bars, bars...)
	return 0, nil
}

func TestMinuteBarInsideTheSettleMarginIsForming(t *testing.T) {
	// 02:59 opened, closed at 03:00:00, final at 03:00:02.
	now := utc("2026-11-30T03:00:01Z")
	c, _ := newClient(t, btcPages, now)
	reg, _ := chartapi.NewRegistry(c.Adapters()...)
	svc, _ := chartapi.New(chartapi.Config{Registry: reg, Now: func() time.Time { return now }})
	resp, err := svc.Bars(context.Background(), chartapi.Query{Market: "crypto", Venue: "upbit", Symbol: "KRW-BTC", Interval: chartapi.Interval1m, From: utc("2026-11-30T02:58:00Z"), To: utc("2026-11-30T03:00:00Z")})
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Bars) != 2 || resp.Bars[0].Status != chartapi.StatusConfirmed || resp.Bars[1].Status != chartapi.StatusForming || resp.Bars[1].Bar == nil {
		t.Fatalf("bars = %+v", resp.Bars)
	}
}

func TestDayBars(t *testing.T) {
	now := utc("2026-11-29T00:00:30Z")
	c, _ := newClient(t, []recorded{{path: "/v1/candles/days", market: "KRW-BTC", to: "2026-11-29T00:00:00Z", file: "days_krw_btc.json"}}, now)
	a := adapter(t, c, chartapi.Interval1d)
	r := chartapi.Range{From: utc("2026-11-26T00:00:00Z"), Until: utc("2026-11-29T00:00:00Z")}
	got, err := a.Fetcher.Fetch(context.Background(), chartapi.Series{Symbol: "KRW-BTC", Interval: chartapi.Interval1d}, r)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Bars) != 3 || !got.Bars[2].Time.Equal(utc("2026-11-28T00:00:00Z")) {
		t.Fatalf("bars = %+v", got.Bars)
	}
	b := got.Bars[2]
	if b.Source != SourceDay || b.Open != "81240000.00000000" || b.Value != "39816182334.02867000" || b.Volume != "492.37680474" {
		t.Fatalf("2026-11-28 = %+v", b)
	}
	// Day D (opened 00:00 UTC = 09:00 KST) is final at D+1 00:00 UTC, the
	// Python get_last_closed_bucket_kst rule.
	if final := a.Schedule.FinalAt(b.Time); !final.Equal(utc("2026-11-29T00:00:00Z")) {
		t.Fatalf("final at %s", final)
	}
	if _, err := a.Symbol("USDT-BTC"); err != nil {
		t.Fatalf("1d serves USDT- markets: %v", err)
	}
	m := adapter(t, c, chartapi.Interval1m)
	if _, err := m.Symbol("USDT-BTC"); err == nil {
		t.Fatal("1m serves KRW- markets only")
	}
	if _, err := a.Symbol("BTC-ETH"); err == nil {
		t.Fatal("1d refuses BTC- markets")
	}
}

func TestUnknownMarketIsAnUpstreamError(t *testing.T) {
	c, _ := newClient(t, []recorded{{path: "/v1/candles/minutes/1", market: "KRW-NOPE", file: "minutes_unknown_market.json", status: http.StatusNotFound}}, utc("2026-11-30T03:05:00Z"))
	a := adapter(t, c, chartapi.Interval1m)
	_, err := a.Fetcher.Fetch(context.Background(), chartapi.Series{Symbol: "KRW-NOPE", Interval: chartapi.Interval1m}, chartapi.Range{From: utc("2026-11-30T02:00:00Z"), Until: utc("2026-11-30T03:00:00Z")})
	if !IsNotFound(err) {
		t.Fatalf("err = %v, want a 404", err)
	}
}

func TestTooManyRequestsClosesTheEndpoint(t *testing.T) {
	c, srv := newClient(t, []recorded{{path: "/v1/candles/minutes/1", market: "KRW-BTC", file: "minutes_unknown_market.json", status: http.StatusTooManyRequests}}, utc("2026-11-30T03:05:00Z"))
	a := adapter(t, c, chartapi.Interval1m)
	s := chartapi.Series{Symbol: "KRW-BTC", Interval: chartapi.Interval1m}
	r := chartapi.Range{From: utc("2026-11-30T02:00:00Z"), Until: utc("2026-11-30T03:00:00Z")}
	_, err := a.Fetcher.Fetch(context.Background(), s, r)
	var httpErr *HTTPError
	if !errors.As(err, &httpErr) || httpErr.Status != http.StatusTooManyRequests {
		t.Fatalf("first fetch: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	_, err = a.Fetcher.Fetch(ctx, s, r)
	var refusal *ratebudget.Refusal
	if !errors.As(err, &refusal) {
		t.Fatalf("second fetch: %v, want a refusal while the endpoint backs off", err)
	}
	if n := len(srv.requests()); n != 1 {
		t.Fatalf("requests = %d; the refused fetch must not reach Upbit", n)
	}
}

func TestMalformedPagesAreRefused(t *testing.T) {
	cases := map[string]string{
		"not a list":  `{"error":"x"}`,
		"null":        `null`,
		"trailing":    `[]garbage`,
		"two lists":   `[] []`,
		"other mkt":   `[{"market":"KRW-ETH","candle_date_time_utc":"2026-11-30T02:59:00","unit":1,"opening_price":1,"high_price":1,"low_price":1,"trade_price":1,"candle_acc_trade_volume":1,"candle_acc_trade_price":1}]`,
		"off minute":  `[{"market":"KRW-BTC","candle_date_time_utc":"2026-11-30T02:59:30","unit":1,"opening_price":1,"high_price":1,"low_price":1,"trade_price":1,"candle_acc_trade_volume":1,"candle_acc_trade_price":1}]`,
		"wrong unit":  `[{"market":"KRW-BTC","candle_date_time_utc":"2026-11-30T02:59:00","unit":3,"opening_price":1,"high_price":1,"low_price":1,"trade_price":1,"candle_acc_trade_volume":1,"candle_acc_trade_price":1}]`,
		"negative":    `[{"market":"KRW-BTC","candle_date_time_utc":"2026-11-30T02:59:00","unit":1,"opening_price":-1,"high_price":1,"low_price":1,"trade_price":1,"candle_acc_trade_volume":1,"candle_acc_trade_price":1}]`,
		"not ordered": `[{"market":"KRW-BTC","candle_date_time_utc":"2026-11-30T03:00:00","unit":1,"opening_price":1,"high_price":1,"low_price":1,"trade_price":1,"candle_acc_trade_volume":1,"candle_acc_trade_price":1}]`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(body)) }))
			defer ts.Close()
			limiter, _ := ratebudget.New(ratebudget.Config{ResearchShare: 1, Providers: []ratebudget.Provider{ProviderConfig(100, 100)}})
			c := &Client{BaseURL: ts.URL, HTTP: ts.Client(), Budget: &chartapi.Budget{Limiter: limiter}}
			a := adapter(t, c, chartapi.Interval1m)
			got, err := a.Fetcher.Fetch(context.Background(), chartapi.Series{Symbol: "KRW-BTC", Interval: chartapi.Interval1m}, chartapi.Range{From: utc("2026-11-30T02:00:00Z"), Until: utc("2026-11-30T03:00:00Z")})
			if err == nil || len(got.Bars) != 0 || len(got.Covered) != 0 {
				t.Fatalf("got %+v, %v; want a refusal with nothing covered", got, err)
			}
		})
	}
}

func TestValidateBaseURL(t *testing.T) {
	for raw, ok := range map[string]bool{
		"https://api.upbit.com":         true,
		"http://127.0.0.1:9000":         true,
		"http://api.upbit.com":          false,
		"https://api.upbit.com/v1":      false,
		"https://user:pw@api.upbit.com": false,
		"ftp://api.upbit.com":           false,
	} {
		if err := ValidateBaseURL(raw); (err == nil) != ok {
			t.Errorf("%s: %v", raw, err)
		}
	}
}

// The request that itself receives Upbit's rate-limit answer reports
// rate_limited, not a generic error.
func TestFirstRateLimitAnswerIsRateLimited(t *testing.T) {
	for _, status := range []int{http.StatusTooManyRequests, http.StatusTeapot} {
		c, _ := newClient(t, []recorded{{path: "/v1/candles/minutes/1", market: "KRW-BTC", file: "minutes_unknown_market.json", status: status}}, utc("2026-11-30T03:05:00Z"))
		reg, _ := chartapi.NewRegistry(c.Adapters()...)
		svc, _ := chartapi.New(chartapi.Config{Registry: reg, Now: func() time.Time { return utc("2026-11-30T03:05:00Z") }})
		resp, err := svc.Bars(context.Background(), chartapi.Query{Market: "crypto", Venue: "upbit", Symbol: "KRW-BTC", Interval: chartapi.Interval1m, From: utc("2026-11-30T02:00:00Z"), To: utc("2026-11-30T03:00:00Z")})
		if err != nil {
			t.Fatal(err)
		}
		if resp.Fill.State != chartapi.FillRateLimited {
			t.Fatalf("HTTP %d: fill = %+v, want rate_limited", status, resp.Fill)
		}
	}
}

// Any KRW market is served, not only the coins a collector walks: the symbol
// rule is the quote prefix, not a list. (KRW-MOC is an illiquid market the
// service test above fills end to end.)
func TestAnyKRWMarketIsServed(t *testing.T) {
	c, _ := newClient(t, nil, utc("2026-11-30T03:05:00Z"))
	for _, interval := range []chartapi.Interval{chartapi.Interval1m, chartapi.Interval1d} {
		a := adapter(t, c, interval)
		for raw, want := range map[string]string{"KRW-BTC": "KRW-BTC", "krw-moc": "KRW-MOC", " KRW-1INCH ": "KRW-1INCH", "KRW-NEWCOIN": "KRW-NEWCOIN"} {
			if got, err := a.Symbol(raw); err != nil || got != want {
				t.Errorf("%s %q: %q, %v", interval, raw, got, err)
			}
		}
		for _, raw := range []string{"", "KRW-", "BTC-ETH", "KRW-BTC&to=1", "KRW BTC", "BTCKRW"} {
			if _, err := a.Symbol(raw); err == nil {
				t.Errorf("%s %q was accepted", interval, raw)
			}
		}
	}
}
