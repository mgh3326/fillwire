package binancesrc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi"
	"github.com/mgh3326/fillwire/internal/ratebudget"
)

const hourTestToken = "test-token-0123456789"

// countingServer records every Binance request and serves a test handler.
type countingServer struct {
	mu      sync.Mutex
	reqs    []url.Values
	handler http.HandlerFunc
	started chan struct{}
	once    sync.Once
}

func (s *countingServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.reqs = append(s.reqs, r.URL.Query())
	s.mu.Unlock()
	if s.started != nil {
		s.once.Do(func() { close(s.started) })
	}
	s.handler(w, r)
}

func (s *countingServer) requests() []url.Values {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]url.Values(nil), s.reqs...)
}

func (s *countingServer) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.reqs)
}

func newHourClient(t *testing.T, now time.Time, srv *countingServer, pageSize int) *Client {
	t.Helper()
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	limiter, err := ratebudget.New(ratebudget.Config{ResearchShare: 1, Providers: []ratebudget.Provider{ProviderConfig(1000, 1000)}})
	if err != nil {
		t.Fatal(err)
	}
	return &Client{
		BaseURL:  ts.URL,
		HTTP:     ts.Client(),
		Budget:   &chartapi.Budget{Limiter: limiter},
		Now:      func() time.Time { return now },
		PageSize: pageSize,
	}
}

func newBinanceService(t *testing.T, c *Client, now time.Time, cfg chartapi.Config, adapters ...chartapi.Adapter) *chartapi.Service {
	t.Helper()
	if len(adapters) == 0 {
		adapters = c.Adapters()
	}
	reg, err := chartapi.NewRegistry(adapters...)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Registry = reg
	if cfg.Now == nil {
		cfg.Now = func() time.Time { return now }
	}
	svc, err := chartapi.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(svc.Close)
	return svc
}

type countingStore struct {
	mu    sync.Mutex
	reads int
	bars  []chartapi.Bar
}

func (s *countingStore) Read(_ context.Context, _ chartapi.Series, r chartapi.Range) (chartapi.StoredRead, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reads++
	var out chartapi.StoredRead
	for _, b := range s.bars {
		if r.Contains(b.Time) {
			out.Bars = append(out.Bars, b)
		}
	}
	return out, nil
}

func (s *countingStore) readCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reads
}

type countingWriter struct {
	mu       sync.Mutex
	mode     chartapi.WriteMode
	writes   int
	attempts int
}

func (w *countingWriter) Mode() chartapi.WriteMode { return w.mode }

func (w *countingWriter) Write(_ context.Context, _ chartapi.Series, _ []chartapi.Bar) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.writes++
	return 0, nil
}

func (w *countingWriter) RecordAttempt(_ context.Context, _ chartapi.Series, _ []time.Time) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.attempts++
	return nil
}

func (w *countingWriter) counts() (writes, attempts int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.writes, w.attempts
}

func rowJSON(open time.Time, step time.Duration, o, h, l, c, v, qv string) string {
	openMS := open.UnixMilli()
	closeMS := openMS + step.Milliseconds() - 1
	return fmt.Sprintf(`[%d,%q,%q,%q,%q,%q,%d,%q,1,"1","1","0"]`,
		openMS, o, h, l, c, v, closeMS, qv)
}

// bucketRows builds one kline row per bucket from start; the values vary by
// index so a wrong row or ordering fails a value check.
func bucketRows(start time.Time, n int, step time.Duration) string {
	rows := make([]string, 0, n)
	for i := range n {
		at := start.Add(time.Duration(i) * step)
		p := 100 + i
		rows = append(rows, rowJSON(at, step,
			fmt.Sprintf("%d.00000000", p),
			fmt.Sprintf("%d.00000000", p+1),
			fmt.Sprintf("%d.00000000", p-1),
			fmt.Sprintf("%d.50000000", p),
			"1.00000000",
			fmt.Sprintf("%d.00000000", p*10)))
	}
	return "[" + strings.Join(rows, ",") + "]"
}

// matchingSeries builds the 1m klines and the aggregate kline of one bucket
// from the same minutes: the two inputs agree by construction.
func matchingSeries(start time.Time, minutes int) (minuteKlines string, kline string, want aggregated) {
	rows := make([]string, 0, minutes)
	var volume, value big.Rat
	var high, low *big.Rat
	for i := range minutes {
		at := start.Add(time.Duration(i) * time.Minute)
		p := 100 + i
		o := fmt.Sprintf("%d.00", p)
		h := fmt.Sprintf("%d.00", p+1)
		l := fmt.Sprintf("%d.00", p-1)
		c := fmt.Sprintf("%d.50", p)
		v := "1.00"
		q := fmt.Sprintf("%d.00", p)
		rows = append(rows, rowJSON(at, time.Minute, o, h, l, c, v, q))
		if i == 0 {
			want.Open = o
			want.Low = l
			low = mustRat(l)
		}
		hi := mustRat(h)
		lo := mustRat(l)
		if high == nil || hi.Cmp(high) > 0 {
			high, want.High = hi, h
		}
		if lo.Cmp(low) < 0 {
			low, want.Low = lo, l
		}
		want.Close = c
		volume.Add(&volume, mustRat(v))
		value.Add(&value, mustRat(q))
	}
	want.Volume = volume.FloatString(2)
	want.Value = value.FloatString(2)
	width := time.Duration(minutes) * time.Minute
	kline = "[" + rowJSON(start, width, want.Open, want.High, want.Low, want.Close, want.Volume, want.Value) + "]"
	return "[" + strings.Join(rows, ",") + "]", kline, want
}

type aggregated struct {
	Open, High, Low, Close, Volume, Value string
}

func mustRat(s string) *big.Rat {
	r, ok := new(big.Rat).SetString(s)
	if !ok {
		panic("not a decimal: " + s)
	}
	return r
}

func assertDecimalEqual(t *testing.T, field, got, want string) {
	t.Helper()
	if got == "" {
		t.Fatalf("%s is empty, want %s", field, want)
	}
	if mustRat(got).Cmp(mustRat(want)) != 0 {
		t.Fatalf("%s = %s, want %s", field, got, want)
	}
}

func hourQuery(from, to time.Time, interval chartapi.Interval) chartapi.Query {
	return chartapi.Query{
		Market:   "crypto",
		Venue:    "binance",
		Symbol:   "BTCUSDT",
		Interval: interval,
		From:     from,
		To:       to,
	}
}

// Acceptance 1: 330 closed 4h bars and 1000 closed 1h bars are answered by
// one kline request each, with no store read and no write; 1001 bars is 400.
func TestKlineBarsOneRequestNoStoreNoWrite(t *testing.T) {
	start := utc("2026-12-01T00:00:00Z")
	for _, tc := range []struct {
		name     string
		interval chartapi.Interval
		width    time.Duration
		n        int
		source   string
	}{
		{"4h 330", chartapi.Interval4h, 4 * time.Hour, 330, SourceFourHour},
		{"1h 1000", chartapi.Interval1h, time.Hour, 1000, SourceHour},
	} {
		t.Run(tc.name, func(t *testing.T) {
			to := start.Add(time.Duration(tc.n) * tc.width)
			now := start.Add(1002 * tc.width)
			body := bucketRows(start, tc.n, tc.width)
			srv := &countingServer{handler: func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.WriteString(w, body)
			}}
			c := newHourClient(t, now, srv, 0)
			store := &countingStore{}
			writer := &countingWriter{mode: chartapi.WriteDB}
			svc := newBinanceService(t, c, now, chartapi.Config{Store: store, Writer: writer})

			resp, err := svc.Bars(context.Background(), hourQuery(start, to, tc.interval))
			if err != nil {
				t.Fatal(err)
			}
			if resp.WriteMode != chartapi.WriteDry || resp.Fill.State != chartapi.FillOK ||
				resp.Fill.Source != "binance" || resp.Fill.Inserted != 0 || resp.Fill.Continuing {
				t.Fatalf("fill = %+v, write mode %s", resp.Fill, resp.WriteMode)
			}
			if len(resp.Bars) != tc.n {
				t.Fatalf("bars = %d, want %d", len(resp.Bars), tc.n)
			}
			per := int(tc.width / time.Minute)
			for i, b := range resp.Bars {
				if b.Time != start.Add(time.Duration(i)*tc.width) || b.Status != chartapi.StatusConfirmed ||
					b.Stored || b.MinutesExpected != per || b.MinutesPresent != per ||
					b.Bar == nil || b.Bar.Source != tc.source {
					t.Fatalf("bar %d = %+v (%+v)", i, b, b.Bar)
				}
			}
			if store.readCount() != 0 {
				t.Fatalf("store reads = %d, want 0", store.readCount())
			}
			if writes, attempts := writer.counts(); writes != 0 || attempts != 0 {
				t.Fatalf("writes = %d attempts = %d, want 0 and 0", writes, attempts)
			}
			reqs := srv.requests()
			if len(reqs) != 1 || reqs[0].Get("interval") != string(tc.interval) ||
				reqs[0].Get("limit") != "1000" || reqs[0].Get("symbol") != "BTCUSDT" {
				t.Fatalf("requests = %v, want one %s request with limit 1000", reqs, tc.interval)
			}

			over := start.Add(1001 * tc.width)
			vals := url.Values{
				"market": {"crypto"}, "venue": {"binance"}, "symbol": {"BTCUSDT"},
				"interval": {string(tc.interval)}, "from": {start.Format(time.RFC3339)}, "to": {over.Format(time.RFC3339)},
			}
			req := httptest.NewRequest(http.MethodGet, "/v1/bars?"+vals.Encode(), nil)
			req.Header.Set("Authorization", "Bearer "+hourTestToken)
			rec := httptest.NewRecorder()
			chartapi.Handler(svc, hourTestToken).ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("1001 bars: HTTP %d %s, want 400", rec.Code, rec.Body.String())
			}
			if srv.count() != 1 {
				t.Fatalf("refused range reached Binance: %v", srv.requests())
			}
		})
	}
}

// Acceptance 2: one subtest per decision-table row, with the open bucket at
// its first minute, its last minute, and one second before and after final.
func TestKlineDecisionTable(t *testing.T) {
	start := utc("2026-12-12T00:00:00Z")
	for _, tc := range []struct {
		interval chartapi.Interval
		width    time.Duration
		per      int
	}{
		{chartapi.Interval1h, time.Hour, 60},
		{chartapi.Interval4h, 4 * time.Hour, 240},
	} {
		end := start.Add(tc.width)
		final := end.Add(2 * time.Second)
		body := bucketRows(start, 1, tc.width)
		for _, sc := range []struct {
			name       string
			now        time.Time
			present    bool
			status     chartapi.Status
			presentMin int
		}{
			{"closed row present", end.Add(time.Hour), true, chartapi.StatusConfirmed, tc.per},
			{"open first minute", start.Add(30 * time.Second), true, chartapi.StatusIncomplete, 1},
			{"open last minute", end.Add(-30 * time.Second), true, chartapi.StatusForming, tc.per},
			{"open one second before final", final.Add(-time.Second), true, chartapi.StatusForming, tc.per},
			{"open one second after final", final.Add(time.Second), true, chartapi.StatusConfirmed, tc.per},
			{"closed without row", end.Add(time.Hour), false, chartapi.StatusIncomplete, 0},
			{"open without row", start.Add(30 * time.Second), false, chartapi.StatusIncomplete, 0},
		} {
			t.Run(string(tc.interval)+"/"+sc.name, func(t *testing.T) {
				answer := body
				if !sc.present {
					answer = "[]"
				}
				srv := &countingServer{handler: func(w http.ResponseWriter, r *http.Request) {
					_, _ = io.WriteString(w, answer)
				}}
				c := newHourClient(t, sc.now, srv, 0)
				store := &countingStore{}
				writer := &countingWriter{mode: chartapi.WriteDB}
				svc := newBinanceService(t, c, sc.now, chartapi.Config{Store: store, Writer: writer})
				resp, err := svc.Bars(context.Background(), hourQuery(start, end, tc.interval))
				if err != nil {
					t.Fatal(err)
				}
				if len(resp.Bars) != 1 || resp.Fill.State != chartapi.FillOK {
					t.Fatalf("bars = %d, fill = %+v", len(resp.Bars), resp.Fill)
				}
				b := resp.Bars[0]
				if !b.Time.Equal(start) || b.Status != sc.status || b.MinutesExpected != tc.per ||
					b.MinutesPresent != sc.presentMin || b.Stored {
					t.Fatalf("bar = %+v, want status %s minutes %d/%d", b, sc.status, sc.presentMin, tc.per)
				}
				if sc.present {
					if b.Bar == nil || b.Bar.Source != sourceFor(tc.interval) || b.Bar.Close != "100.50000000" {
						t.Fatalf("bar values = %+v", b.Bar)
					}
				} else if b.Bar != nil {
					t.Fatalf("bar without row carries values: %+v", b.Bar)
				}
				if store.readCount() != 0 {
					t.Fatalf("store reads = %d, want 0", store.readCount())
				}
			})
		}
	}
}

func sourceFor(interval chartapi.Interval) string {
	if interval == chartapi.Interval4h {
		return SourceFourHour
	}
	return SourceHour
}

// Acceptance 3: the same closed bucket answered by the fold (from its 1m
// klines) and by the 1h/4h kline is numerically equal. The 1m and kline
// inputs of this test agree by construction (matchingSeries builds both from
// the same minutes).
func TestFoldAndKlineAgree(t *testing.T) {
	start := utc("2026-12-12T00:00:00Z")
	for _, tc := range []struct {
		interval chartapi.Interval
		width    time.Duration
		minutes  int
	}{
		{chartapi.Interval1h, time.Hour, 60},
		{chartapi.Interval4h, 4 * time.Hour, 240},
	} {
		t.Run(string(tc.interval), func(t *testing.T) {
			end := start.Add(tc.width)
			now := end.Add(time.Hour)
			minuteBody, klineBody, want := matchingSeries(start, tc.minutes)
			srv := &countingServer{handler: func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Query().Get("interval") {
				case "1m":
					_, _ = io.WriteString(w, minuteBody)
				case string(tc.interval):
					_, _ = io.WriteString(w, klineBody)
				default:
					t.Errorf("unexpected interval %q", r.URL.Query().Get("interval"))
				}
			}}
			c := newHourClient(t, now, srv, 0)

			foldAdapters := make([]chartapi.Adapter, 0, 1)
			for _, a := range c.Adapters() {
				if a.Interval == chartapi.Interval1m {
					foldAdapters = append(foldAdapters, a)
				}
			}
			fold := newBinanceService(t, c, now, chartapi.Config{}, foldAdapters...)
			kline := newBinanceService(t, c, now, chartapi.Config{})

			foldResp, err := fold.Bars(context.Background(), hourQuery(start, end, tc.interval))
			if err != nil {
				t.Fatal(err)
			}
			klineResp, err := kline.Bars(context.Background(), hourQuery(start, end, tc.interval))
			if err != nil {
				t.Fatal(err)
			}
			for name, resp := range map[string]*chartapi.Response{"fold": foldResp, "kline": klineResp} {
				if len(resp.Bars) != 1 {
					t.Fatalf("%s bars = %d", name, len(resp.Bars))
				}
				b := resp.Bars[0]
				if b.Status != chartapi.StatusConfirmed || b.MinutesExpected != tc.minutes || b.MinutesPresent != tc.minutes || b.Bar == nil {
					t.Fatalf("%s bar = %+v", name, b)
				}
				assertDecimalEqual(t, name+" open", b.Bar.Open, want.Open)
				assertDecimalEqual(t, name+" high", b.Bar.High, want.High)
				assertDecimalEqual(t, name+" low", b.Bar.Low, want.Low)
				assertDecimalEqual(t, name+" close", b.Bar.Close, want.Close)
				assertDecimalEqual(t, name+" volume", b.Bar.Volume, want.Volume)
				assertDecimalEqual(t, name+" value", b.Bar.Value, want.Value)
			}
			fb, kb := foldResp.Bars[0].Bar, klineResp.Bars[0].Bar
			for _, f := range []struct{ name, a, b string }{
				{"open", fb.Open, kb.Open}, {"high", fb.High, kb.High}, {"low", fb.Low, kb.Low},
				{"close", fb.Close, kb.Close}, {"volume", fb.Volume, kb.Volume}, {"value", fb.Value, kb.Value},
			} {
				assertDecimalEqual(t, "fold vs kline "+f.name, f.a, f.b)
			}
			var sawMinute, sawKline bool
			for _, q := range srv.requests() {
				switch q.Get("interval") {
				case "1m":
					sawMinute = true
				case string(tc.interval):
					sawKline = true
				}
			}
			if !sawMinute || !sawKline {
				t.Fatalf("requests = %v; want both the 1m fold and the %s kline", srv.requests(), tc.interval)
			}
		})
	}
}

// Acceptance 4: HTTP 429, HTTP 500, a malformed page and a wait timeout, each
// with a window inside the 1440-minute budget and one beyond it.
func TestKlineFailureRule(t *testing.T) {
	start := utc("2026-12-12T00:00:00Z")
	failures := []struct {
		name  string
		state chartapi.FillState
		setup func(srv *countingServer, gate chan struct{}, started chan struct{}) http.HandlerFunc
	}{
		{
			name:  "http 429",
			state: chartapi.FillRateLimited,
			setup: func(*countingServer, chan struct{}, chan struct{}) http.HandlerFunc {
				return func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Retry-After", "1")
					w.WriteHeader(http.StatusTooManyRequests)
					_, _ = io.WriteString(w, `{"code":-1003,"msg":"too many"}`)
				}
			},
		},
		{
			name:  "http 500",
			state: chartapi.FillError,
			setup: func(*countingServer, chan struct{}, chan struct{}) http.HandlerFunc {
				return func(w http.ResponseWriter, r *http.Request) {
					w.WriteHeader(http.StatusInternalServerError)
					_, _ = io.WriteString(w, `{}`)
				}
			},
		},
		{
			name:  "malformed page",
			state: chartapi.FillError,
			setup: func(*countingServer, chan struct{}, chan struct{}) http.HandlerFunc {
				return func(w http.ResponseWriter, r *http.Request) {
					_, _ = io.WriteString(w, `{}`)
				}
			},
		},
		{
			name:  "wait timeout",
			state: chartapi.FillTimeout,
			setup: func(srv *countingServer, gate chan struct{}, started chan struct{}) http.HandlerFunc {
				srv.started = started
				return func(w http.ResponseWriter, r *http.Request) {
					select {
					case <-gate:
					case <-r.Context().Done():
					}
				}
			},
		},
	}
	windows := []struct {
		interval chartapi.Interval
		width    time.Duration
		buckets  int
	}{{chartapi.Interval1h, time.Hour, 1}, {chartapi.Interval1h, time.Hour, 25}, {chartapi.Interval4h, 4 * time.Hour, 1}, {chartapi.Interval4h, 4 * time.Hour, 7}}
	for _, f := range failures {
		for _, win := range windows {
			name := fmt.Sprintf("%s/%s %d", f.name, win.interval, win.buckets)
			t.Run(name, func(t *testing.T) {
				end := start.Add(time.Duration(win.buckets) * win.width)
				now := end.Add(time.Hour)
				gate := make(chan struct{})
				started := make(chan struct{})
				srv := &countingServer{}
				srv.handler = f.setup(srv, gate, started)
				if f.state == chartapi.FillTimeout {
					t.Cleanup(func() { close(gate) })
				}
				c := newHourClient(t, now, srv, 0)
				store := &countingStore{bars: []chartapi.Bar{{
					Time: start, Open: "1", High: "1", Low: "1", Close: "1",
					Volume: "1", Value: "1", Source: "stored", FirstReceivedAt: start.Add(70 * time.Second), Closed: true,
				}}}
				writer := &countingWriter{mode: chartapi.WriteDB}
				svc := newBinanceService(t, c, now, chartapi.Config{
					Store: store, Writer: writer, MaxWait: 50 * time.Millisecond, FillTimeout: 2 * time.Second,
				})
				resp, err := svc.Bars(context.Background(), hourQuery(start, end, win.interval))
				if err != nil {
					t.Fatal(err)
				}
				if resp.Fill.State != f.state || resp.Fill.State == chartapi.FillNone || resp.Fill.State == chartapi.FillOK {
					t.Fatalf("fill = %+v, want state %s", resp.Fill, f.state)
				}
				if resp.WriteMode != chartapi.WriteDry || resp.Fill.Inserted != 0 || resp.Fill.Continuing {
					t.Fatalf("fill = %+v, write mode %s", resp.Fill, resp.WriteMode)
				}
				inside := win.buckets == 1
				if inside {
					if len(resp.Bars) != 1 {
						t.Fatalf("bars = %d", len(resp.Bars))
					}
					b := resp.Bars[0]
					if b.Status != chartapi.StatusIncomplete || b.MinutesExpected != int(win.width/time.Minute) ||
						b.MinutesPresent != 1 || b.Bar == nil || b.Stored {
						t.Fatalf("folded bar = %+v (%+v)", b, b.Bar)
					}
					if store.readCount() == 0 {
						t.Fatal("the inside-budget fallback did not read stored minutes")
					}
				} else {
					if len(resp.Bars) != win.buckets {
						t.Fatalf("bars = %d, want %d", len(resp.Bars), win.buckets)
					}
					for i, b := range resp.Bars {
						if b.Status != chartapi.StatusIncomplete || b.Bar != nil || b.Stored ||
							b.MinutesExpected != int(win.width/time.Minute) || b.MinutesPresent != 0 {
							t.Fatalf("bar %d = %+v (%+v)", i, b, b.Bar)
						}
					}
					if store.readCount() != 0 {
						t.Fatalf("beyond-budget fallback read the store %d times", store.readCount())
					}
				}
				if writes, attempts := writer.counts(); writes != 0 || attempts != 0 {
					t.Fatalf("writes = %d attempts = %d, want 0 and 0", writes, attempts)
				}
				reqs := srv.requests()
				if len(reqs) != 1 || reqs[0].Get("interval") != string(win.interval) {
					t.Fatalf("requests = %v, want one %s kline request and no minute fetch", reqs, win.interval)
				}
				if f.state == chartapi.FillTimeout {
					select {
					case <-started:
					default:
						t.Fatal("the timed-out kline request never reached the exchange")
					}
				}
			})
		}
	}
}

// Acceptance 5: fill=none keeps the fold path, its 24/6 cap and makes no HTTP
// request.
func TestNoFillKeepsFoldAndOldCap(t *testing.T) {
	start := utc("2026-12-12T00:00:00Z")
	srv := &countingServer{handler: func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("fill=none reached the exchange: %s", r.URL)
	}}
	c := newHourClient(t, start.Add(48*time.Hour), srv, 0)
	store := &countingStore{bars: []chartapi.Bar{{
		Time: start, Open: "10", High: "10", Low: "10", Close: "10",
		Volume: "1", Value: "10", Source: "stored", FirstReceivedAt: start.Add(70 * time.Second), Closed: true,
	}}}
	writer := &countingWriter{mode: chartapi.WriteDB}
	svc := newBinanceService(t, c, start.Add(48*time.Hour), chartapi.Config{Store: store, Writer: writer})

	for _, tc := range []struct {
		interval chartapi.Interval
		width    time.Duration
		buckets  int
	}{
		{chartapi.Interval1h, time.Hour, 25},
		{chartapi.Interval4h, 4 * time.Hour, 7},
	} {
		q := hourQuery(start, start.Add(time.Duration(tc.buckets)*tc.width), tc.interval)
		q.NoFill = true
		if _, err := svc.Bars(context.Background(), q); !errors.Is(err, chartapi.ErrInvalid) {
			t.Fatalf("%s %d bars: err = %v, want ErrInvalid", tc.interval, tc.buckets, err)
		}
	}
	q := hourQuery(start, start.Add(time.Hour), chartapi.Interval1h)
	q.NoFill = true
	resp, err := svc.Bars(context.Background(), q)
	if err != nil {
		t.Fatal(err)
	}
	if resp.Fill.State != chartapi.FillSkipped || len(resp.Bars) != 1 {
		t.Fatalf("fill = %+v, bars = %d", resp.Fill, len(resp.Bars))
	}
	b := resp.Bars[0]
	if b.Status != chartapi.StatusIncomplete || b.MinutesExpected != 60 || b.MinutesPresent != 1 || b.Bar == nil {
		t.Fatalf("folded bar = %+v", b)
	}
	if srv.count() != 0 {
		t.Fatalf("fill=none made %d HTTP requests", srv.count())
	}
}

// Acceptance 7: two identical concurrent requests cause one exchange request.
func TestIdenticalKlineRequestsShareOneExchangeRequest(t *testing.T) {
	start := utc("2026-12-12T00:00:00Z")
	end := start.Add(4 * time.Hour)
	now := end.Add(time.Hour)
	body := bucketRows(start, 1, 4*time.Hour)
	gate := make(chan struct{})
	started := make(chan struct{})
	srv := &countingServer{started: started, handler: func(w http.ResponseWriter, r *http.Request) {
		<-gate
		_, _ = io.WriteString(w, body)
	}}
	c := newHourClient(t, now, srv, 0)
	store := &countingStore{}
	writer := &countingWriter{mode: chartapi.WriteDB}
	svc := newBinanceService(t, c, now, chartapi.Config{Store: store, Writer: writer, MaxWait: 5 * time.Second})

	type outcome struct {
		resp *chartapi.Response
		err  error
	}
	results := make(chan outcome, 2)
	run := func() {
		resp, err := svc.Bars(context.Background(), hourQuery(start, end, chartapi.Interval4h))
		results <- outcome{resp, err}
	}
	go run()
	<-started
	go run()
	time.Sleep(50 * time.Millisecond)
	close(gate)
	for range 2 {
		o := <-results
		if o.err != nil || len(o.resp.Bars) != 1 || o.resp.Bars[0].Status != chartapi.StatusConfirmed {
			t.Fatalf("result = %+v, %v", o.resp, o.err)
		}
	}
	if srv.count() != 1 {
		t.Fatalf("requests = %d, want one shared exchange request", srv.count())
	}
	if store.readCount() != 0 {
		t.Fatalf("store reads = %d, want 0", store.readCount())
	}
}

// A registered 1h/4h adapter without a fetcher is unavailable, not a panic,
// and follows the same failure fallback.
func TestNilFetcherKlineAdapterIsUnavailable(t *testing.T) {
	start := utc("2026-12-12T00:00:00Z")
	for _, tc := range []struct {
		name    string
		buckets int
	}{
		{"inside budget", 1},
		{"beyond budget", 7},
	} {
		t.Run(tc.name, func(t *testing.T) {
			end := start.Add(time.Duration(tc.buckets) * 4 * time.Hour)
			now := end.Add(time.Hour)
			srv := &countingServer{handler: func(w http.ResponseWriter, r *http.Request) {
				t.Errorf("unavailable adapter reached the exchange: %s", r.URL)
			}}
			c := newHourClient(t, now, srv, 0)
			adapters := c.Adapters()
			for i := range adapters {
				if adapters[i].Interval == chartapi.Interval4h {
					adapters[i].Fetcher = nil
				}
			}
			store := &countingStore{bars: []chartapi.Bar{{
				Time: start, Open: "1", High: "1", Low: "1", Close: "1",
				Volume: "1", Value: "1", Source: "stored", FirstReceivedAt: start.Add(70 * time.Second), Closed: true,
			}}}
			writer := &countingWriter{mode: chartapi.WriteDB}
			svc := newBinanceService(t, c, now, chartapi.Config{Store: store, Writer: writer}, adapters...)
			resp, err := svc.Bars(context.Background(), hourQuery(start, end, chartapi.Interval4h))
			if err != nil {
				t.Fatal(err)
			}
			if resp.Fill.State != chartapi.FillUnavailable || resp.WriteMode != chartapi.WriteDry || resp.Fill.Inserted != 0 {
				t.Fatalf("fill = %+v, write mode %s", resp.Fill, resp.WriteMode)
			}
			if len(resp.Bars) != tc.buckets {
				t.Fatalf("bars = %d, want %d", len(resp.Bars), tc.buckets)
			}
			if tc.buckets == 1 {
				b := resp.Bars[0]
				if b.Status != chartapi.StatusIncomplete || b.MinutesPresent != 1 || b.Bar == nil {
					t.Fatalf("folded bar = %+v (%+v)", b, b.Bar)
				}
			} else {
				for i, b := range resp.Bars {
					if b.Status != chartapi.StatusIncomplete || b.MinutesPresent != 0 || b.Bar != nil {
						t.Fatalf("bar %d = %+v (%+v)", i, b, b.Bar)
					}
				}
			}
			if writes, attempts := writer.counts(); writes != 0 || attempts != 0 {
				t.Fatalf("writes = %d attempts = %d, want 0 and 0", writes, attempts)
			}
			if srv.count() != 0 {
				t.Fatalf("unavailable adapter made %d HTTP requests", srv.count())
			}
		})
	}
}

// When from lands after the clipped to, the response keeps to = from instead
// of an inverted range.
func TestKlineInvertedRangeToEqualsFrom(t *testing.T) {
	start := utc("2026-12-12T00:00:00Z")
	now := start.Add(30 * time.Second)
	from := start.Add(5 * time.Hour)
	for _, tc := range []struct {
		name string
		to   time.Time
	}{
		{"explicit future to", start.Add(6 * time.Hour)},
		{"omitted to", time.Time{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := &countingServer{handler: func(w http.ResponseWriter, r *http.Request) {
				t.Errorf("empty range reached the exchange: %s", r.URL)
			}}
			c := newHourClient(t, now, srv, 0)
			store := &countingStore{}
			svc := newBinanceService(t, c, now, chartapi.Config{Store: store})
			resp, err := svc.Bars(context.Background(), hourQuery(from, tc.to, chartapi.Interval4h))
			if err != nil {
				t.Fatal(err)
			}
			if !resp.From.Equal(from) || !resp.To.Equal(from) || resp.Fill.State != chartapi.FillNone || len(resp.Bars) != 0 {
				t.Fatalf("resp = from %s to %s fill %+v bars %d, want to = from", resp.From, resp.To, resp.Fill, len(resp.Bars))
			}
			if store.readCount() != 0 || srv.count() != 0 {
				t.Fatalf("store reads = %d requests = %d, want 0 and 0", store.readCount(), srv.count())
			}
		})
	}
}

func keyPaths(v any, prefix string, out map[string]struct{}) {
	switch x := v.(type) {
	case map[string]any:
		for k, val := range x {
			p := prefix + "." + k
			out[p] = struct{}{}
			keyPaths(val, p, out)
		}
	case []any:
		for _, item := range x {
			keyPaths(item, prefix+"[]", out)
		}
	}
}

// Acceptance 8: the JSON keys of a Binance 4h response equal those of the
// fold's response.
func TestBinance4hResponseKeysMatchFold(t *testing.T) {
	start := utc("2026-12-12T00:00:00Z")
	end := start.Add(4 * time.Hour)
	now := end.Add(time.Hour)
	minuteBody, klineBody, _ := matchingSeries(start, 240)
	srv := &countingServer{handler: func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("interval") {
		case "1m":
			_, _ = io.WriteString(w, minuteBody)
		case "4h":
			_, _ = io.WriteString(w, klineBody)
		default:
			t.Errorf("unexpected interval %q", r.URL.Query().Get("interval"))
		}
	}}
	c := newHourClient(t, now, srv, 0)
	var one []chartapi.Adapter
	for _, a := range c.Adapters() {
		if a.Interval == chartapi.Interval1m {
			one = append(one, a)
		}
	}
	fold := newBinanceService(t, c, now, chartapi.Config{}, one...)
	kline := newBinanceService(t, c, now, chartapi.Config{})

	target := "/v1/bars?market=crypto&venue=binance&symbol=BTCUSDT&interval=4h&fill=wait&from=" +
		url.QueryEscape(start.Format(time.RFC3339)) + "&to=" + url.QueryEscape(end.Format(time.RFC3339))
	get := func(h http.Handler) map[string]any {
		req := httptest.NewRequest(http.MethodGet, target, nil)
		req.Header.Set("Authorization", "Bearer "+hourTestToken)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("HTTP %d %s", rec.Code, rec.Body.String())
		}
		var body map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		return body
	}
	foldKeys, klineKeys := map[string]struct{}{}, map[string]struct{}{}
	keyPaths(get(chartapi.Handler(fold, hourTestToken)), "", foldKeys)
	keyPaths(get(chartapi.Handler(kline, hourTestToken)), "", klineKeys)
	if len(foldKeys) == 0 || len(klineKeys) == 0 {
		t.Fatal("empty key sets")
	}
	if len(foldKeys) != len(klineKeys) {
		t.Fatalf("key counts differ: fold %d kline %d\nfold=%v\nkline=%v", len(foldKeys), len(klineKeys), foldKeys, klineKeys)
	}
	for k := range foldKeys {
		if _, ok := klineKeys[k]; !ok {
			t.Fatalf("kline response lacks fold key %q\nfold=%v\nkline=%v", k, foldKeys, klineKeys)
		}
	}
}

// A kline fetch that stopped at its page cap (partial) keeps the failure rule:
// the Upbit partial answer does not apply, so even the covered bucket has no
// values beyond the fold budget.
func TestKlinePartialKeepsFailureRule(t *testing.T) {
	start := utc("2026-12-12T00:00:00Z")
	end := start.Add(25 * time.Hour)
	now := end.Add(time.Hour)
	body := bucketRows(start, 1, time.Hour)
	srv := &countingServer{handler: func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, body)
	}}
	c := newHourClient(t, now, srv, 1)
	c.MaxPages = 1
	svc := newBinanceService(t, c, now, chartapi.Config{})
	resp, err := svc.Bars(context.Background(), hourQuery(start, end, chartapi.Interval1h))
	if err != nil {
		t.Fatal(err)
	}
	if resp.Fill.State != chartapi.FillPartial || len(resp.Bars) != 25 {
		t.Fatalf("fill = %+v, bars = %d", resp.Fill, len(resp.Bars))
	}
	for i, b := range resp.Bars {
		if b.Status != chartapi.StatusIncomplete || b.Bar != nil || b.MinutesPresent != 0 {
			t.Fatalf("bar %d = %+v (%+v)", i, b, b.Bar)
		}
	}
}
