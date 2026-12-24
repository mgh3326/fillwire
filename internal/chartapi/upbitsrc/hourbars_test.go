package upbitsrc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi"
	"github.com/mgh3326/fillwire/internal/ratebudget"
)

const (
	hourTestToken = "test-token-0123456789"

	path1m = "/v1/candles/minutes/1"
	path1h = "/v1/candles/minutes/60"
	path4h = "/v1/candles/minutes/240"
)

// candle is one row the fake exchange holds; values are decimal literals.
type candle struct {
	at               time.Time
	o, h, l, c, v, q string
}

// exchange is a fake Upbit: it serves the rows of a path that are strictly
// before "to", newest first, at most "count" of them. override, when set,
// answers request n (from 1) instead and returns true.
type exchange struct {
	t        *testing.T
	rows     map[string][]candle // by path, ascending
	override func(n int, w http.ResponseWriter, r *http.Request) bool

	mu   sync.Mutex
	seen []string // paths, in order
}

func (e *exchange) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	e.mu.Lock()
	e.seen = append(e.seen, r.URL.Path)
	n := len(e.seen)
	e.mu.Unlock()
	if e.override != nil && e.override(n, w, r) {
		return
	}
	q := r.URL.Query()
	to, err := time.Parse(time.RFC3339, q.Get("to"))
	count, countErr := strconv.Atoi(q.Get("count"))
	if err != nil || countErr != nil || count != PageSize {
		e.t.Errorf("request %s: to and count=%d expected", r.URL, PageSize)
	}
	unit := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
	var out []string
	rows := e.rows[r.URL.Path]
	for i := len(rows) - 1; i >= 0 && len(out) < count; i-- {
		if rows[i].at.Before(to) {
			out = append(out, rowJSON(q.Get("market"), unit, rows[i]))
		}
	}
	_, _ = io.WriteString(w, "["+strings.Join(out, ",")+"]")
}

func (e *exchange) paths() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.seen...)
}

// only fails unless exactly n requests reached the exchange, all on path.
func (e *exchange) only(t *testing.T, path string, n int) {
	t.Helper()
	got := e.paths()
	if len(got) != n || slices.ContainsFunc(got, func(p string) bool { return p != path }) {
		t.Fatalf("requests = %v, want %d on %s", got, n, path)
	}
}

func rowJSON(market, unit string, c candle) string {
	return fmt.Sprintf(`{"market":%q,"candle_date_time_utc":%q,"unit":%s,"opening_price":%s,"high_price":%s,"low_price":%s,"trade_price":%s,"candle_acc_trade_volume":%s,"candle_acc_trade_price":%s}`,
		market, c.at.UTC().Format("2006-01-02T15:04:05"), unit, c.o, c.h, c.l, c.c, c.v, c.q)
}

// candles builds one row per step from start; the values vary by index so a
// wrong row or order fails a value check.
func candles(start time.Time, n int, step time.Duration) []candle {
	out := make([]candle, 0, n)
	for i := range n {
		p := 100 + i
		out = append(out, candle{
			at: start.Add(time.Duration(i) * step),
			o:  fmt.Sprintf("%d.00000000", p), h: fmt.Sprintf("%d.00000000", p+1),
			l: fmt.Sprintf("%d.00000000", p-1), c: fmt.Sprintf("%d.50000000", p),
			v: "1.00000000", q: fmt.Sprintf("%d.00000000", p*10),
		})
	}
	return out
}

type width struct {
	interval chartapi.Interval
	step     time.Duration
	minutes  int
	path     string
	source   string
}

var (
	oneHour  = width{chartapi.Interval1h, time.Hour, 60, path1h, "upbit_rest_1h"}
	fourHour = width{chartapi.Interval4h, 4 * time.Hour, 240, path4h, "upbit_rest_4h"}
)

func hourClient(t *testing.T, e *exchange, now time.Time, rate float64, burst int) *Client {
	t.Helper()
	e.t = t
	ts := httptest.NewServer(e)
	t.Cleanup(ts.Close)
	limiter, err := ratebudget.New(ratebudget.Config{ResearchShare: 1, Providers: []ratebudget.Provider{ProviderConfig(rate, burst)}})
	if err != nil {
		t.Fatal(err)
	}
	return &Client{
		BaseURL: ts.URL,
		HTTP:    ts.Client(),
		Budget:  &chartapi.Budget{Limiter: limiter},
		Now:     func() time.Time { return now },
	}
}

func hourService(t *testing.T, c *Client, cfg chartapi.Config, adapters ...chartapi.Adapter) *chartapi.Service {
	t.Helper()
	if len(adapters) == 0 {
		adapters = c.Adapters()
	}
	reg, err := chartapi.NewRegistry(adapters...)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Registry = reg
	cfg.Now = c.Now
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

// countingWriter is a write-mode writer that counts every call it gets.
type countingWriter struct {
	mu    sync.Mutex
	calls int
}

func (w *countingWriter) Mode() chartapi.WriteMode { return chartapi.WriteDB }

func (w *countingWriter) Write(context.Context, chartapi.Series, []chartapi.Bar) (int, error) {
	w.count()
	return 0, nil
}

func (w *countingWriter) RecordAttempt(context.Context, chartapi.Series, []time.Time) error {
	w.count()
	return nil
}

func (w *countingWriter) count() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.calls++
}

func (w *countingWriter) callCount() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.calls
}

func btcQuery(from, to time.Time, interval chartapi.Interval) chartapi.Query {
	return chartapi.Query{Market: "crypto", Venue: "upbit", Symbol: "KRW-BTC", Interval: interval, From: from, To: to}
}

// wantNothingStored checks the answer of a path that stores nothing.
func wantNothingStored(t *testing.T, resp *chartapi.Response, w *countingWriter) {
	t.Helper()
	if resp.WriteMode != chartapi.WriteDry || resp.Fill.Inserted != 0 || resp.Fill.Continuing || resp.Fill.WriteError != "" {
		t.Fatalf("fill = %+v, write mode %s", resp.Fill, resp.WriteMode)
	}
	if n := w.callCount(); n != 0 {
		t.Fatalf("writer calls = %d, want 0", n)
	}
}

// Acceptance 1: 330 closed 4h bars and 1000 closed 1h bars come from the
// exchange's own candles, with no store read and no write; 1001 bars is 400.
func TestHourBarsComeFromExchangeCandles(t *testing.T) {
	start := utc("2026-12-01T00:00:00Z")
	for _, tc := range []struct {
		name string
		w    width
		n    int
		// held is how many buckets from start the exchange has rows for,
		// skip how many of the first of them had no trade.
		skip     int
		older    int
		requests int
	}{
		{"4h 330", fourHour, 330, 0, 0, 2},
		{"1h 1000", oneHour, 1000, 0, 0, 5},
		// The first bucket had no trade: the fifth page still proves the
		// start, by reaching an older row or by coming back short.
		{"1h 1000 older history", oneHour, 1000, 1, 3, 5},
		{"1h 1000 no older history", oneHour, 1000, 1, 0, 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			to := start.Add(time.Duration(tc.n) * tc.w.step)
			now := to.Add(2 * tc.w.step)
			rows := candles(start.Add(-time.Duration(tc.older)*tc.w.step), tc.older, tc.w.step)
			rows = append(rows, candles(start, tc.n, tc.w.step)[tc.skip:]...)
			e := &exchange{rows: map[string][]candle{tc.w.path: rows}}
			c := hourClient(t, e, now, 1000, 1000)
			store := &countingStore{}
			writer := &countingWriter{}
			svc := hourService(t, c, chartapi.Config{Store: store, Writer: writer})

			resp, err := svc.Bars(context.Background(), btcQuery(start, to, tc.w.interval))
			if err != nil {
				t.Fatal(err)
			}
			if resp.Fill.State != chartapi.FillOK || resp.Fill.Source != "upbit" {
				t.Fatalf("fill = %+v", resp.Fill)
			}
			wantNothingStored(t, resp, writer)
			if len(resp.Bars) != tc.n {
				t.Fatalf("bars = %d, want %d", len(resp.Bars), tc.n)
			}
			for i, b := range resp.Bars {
				if !b.Time.Equal(start.Add(time.Duration(i)*tc.w.step)) || b.Stored || b.MinutesExpected != tc.w.minutes {
					t.Fatalf("bar %d = %+v", i, b)
				}
				if i < tc.skip {
					if b.Status != chartapi.StatusNoTrade || b.Bar != nil || b.MinutesPresent != 0 {
						t.Fatalf("bar %d = %+v (%+v), want no_trade", i, b, b.Bar)
					}
					continue
				}
				if b.Status != chartapi.StatusConfirmed || b.MinutesPresent != tc.w.minutes ||
					b.Bar == nil || b.Bar.Source != tc.w.source {
					t.Fatalf("bar %d = %+v (%+v)", i, b, b.Bar)
				}
			}
			if store.readCount() != 0 {
				t.Fatalf("store reads = %d, want 0", store.readCount())
			}
			e.only(t, tc.w.path, tc.requests)

			vals := url.Values{
				"market": {"crypto"}, "venue": {"upbit"}, "symbol": {"KRW-BTC"}, "interval": {string(tc.w.interval)},
				"from": {start.Format(time.RFC3339)}, "to": {start.Add(1001 * tc.w.step).Format(time.RFC3339)},
			}
			// The clock must be past the 1001st open, or "to" is clipped.
			c.Now = func() time.Time { return start.Add(1002 * tc.w.step) }
			req := httptest.NewRequest(http.MethodGet, "/v1/bars?"+vals.Encode(), nil)
			req.Header.Set("Authorization", "Bearer "+hourTestToken)
			rec := httptest.NewRecorder()
			chartapi.Handler(hourService(t, c, chartapi.Config{}), hourTestToken).ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("1001 bars: HTTP %d %s, want 400", rec.Code, rec.Body.String())
			}
			e.only(t, tc.w.path, tc.requests)
		})
	}
}

// Acceptance 2: one subtest per decision-table row, the open bucket at its
// first minute, its last minute and one second before and after it is final.
// "any | not covered" is TestPageCapAnswersCoveredBuckets: a walk reads the
// newest rows first, so an open bucket is uncovered only when the fetch failed.
func TestHourDecisionTable(t *testing.T) {
	start := utc("2026-12-12T00:00:00Z")
	for _, w := range []width{oneHour, fourHour} {
		end := start.Add(w.step)
		final := end.Add(2 * time.Second)
		for _, sc := range []struct {
			name    string
			now     time.Time
			row     bool
			status  chartapi.Status
			present int
		}{
			{"closed, row", end.Add(time.Hour), true, chartapi.StatusConfirmed, w.minutes},
			{"closed, no row", end.Add(time.Hour), false, chartapi.StatusNoTrade, 0},
			{"open first minute, row", start.Add(30 * time.Second), true, chartapi.StatusIncomplete, 1},
			{"open last minute, row", end.Add(-30 * time.Second), true, chartapi.StatusForming, w.minutes},
			{"one second before final, row", final.Add(-time.Second), true, chartapi.StatusForming, w.minutes},
			{"one second after final, row", final.Add(time.Second), true, chartapi.StatusConfirmed, w.minutes},
			{"open first minute, no row", start.Add(30 * time.Second), false, chartapi.StatusForming, 0},
			{"open last minute, no row", end.Add(-30 * time.Second), false, chartapi.StatusForming, 0},
			{"one second before final, no row", final.Add(-time.Second), false, chartapi.StatusForming, 0},
			{"one second after final, no row", final.Add(time.Second), false, chartapi.StatusNoTrade, 0},
		} {
			t.Run(string(w.interval)+"/"+sc.name, func(t *testing.T) {
				e := &exchange{rows: map[string][]candle{}}
				if sc.row {
					e.rows[w.path] = candles(start, 1, w.step)
				}
				c := hourClient(t, e, sc.now, 1000, 1000)
				store := &countingStore{}
				writer := &countingWriter{}
				svc := hourService(t, c, chartapi.Config{Store: store, Writer: writer})
				resp, err := svc.Bars(context.Background(), btcQuery(start, end, w.interval))
				if err != nil {
					t.Fatal(err)
				}
				if len(resp.Bars) != 1 || resp.Fill.State != chartapi.FillOK {
					t.Fatalf("bars = %d, fill = %+v", len(resp.Bars), resp.Fill)
				}
				b := resp.Bars[0]
				if !b.Time.Equal(start) || b.Status != sc.status || b.MinutesExpected != w.minutes ||
					b.MinutesPresent != sc.present || b.Stored {
					t.Fatalf("bar = %+v, want %s %d/%d", b, sc.status, sc.present, w.minutes)
				}
				if sc.row {
					if b.Bar == nil || b.Bar.Source != w.source || b.Bar.Open != "100.00000000" || b.Bar.Close != "100.50000000" {
						t.Fatalf("bar values = %+v", b.Bar)
					}
				} else if b.Bar != nil {
					t.Fatalf("bar without a row carries values: %+v", b.Bar)
				}
				wantNothingStored(t, resp, writer)
				if store.readCount() != 0 {
					t.Fatalf("store reads = %d, want 0", store.readCount())
				}
				e.only(t, w.path, 1)
			})
		}
	}
}

// Acceptance 3: a closed bucket with a trade in every minute, answered by the
// fold of its 1m candles and by the 60/240-minute candle, is numerically
// equal. The two inputs agree by construction: the wide candle below is
// computed from the very minute rows the fake exchange serves.
func TestHourFoldAndCandleAgree(t *testing.T) {
	start := utc("2026-12-12T00:00:00Z")
	for _, w := range []width{oneHour, fourHour} {
		t.Run(string(w.interval), func(t *testing.T) {
			end := start.Add(w.step)
			minutes := make([]candle, 0, w.minutes)
			var volume, value big.Rat
			for i := range w.minutes {
				// A price walk that puts neither extreme at an end.
				p := 1000 + (i*37)%101
				m := candle{
					at: start.Add(time.Duration(i) * time.Minute),
					o:  fmt.Sprintf("%d.00000000", p), h: fmt.Sprintf("%d.10000000", p+2),
					l: fmt.Sprintf("%d.90000000", p-3), c: fmt.Sprintf("%d.00000000", p+1),
					v: fmt.Sprintf("0.%08d", 12345+i), q: fmt.Sprintf("%d.12345678", 500+i),
				}
				volume.Add(&volume, rat(t, m.v))
				value.Add(&value, rat(t, m.q))
				minutes = append(minutes, m)
			}
			wide := candle{at: start, o: minutes[0].o, h: minutes[0].h, l: minutes[0].l, c: minutes[len(minutes)-1].c,
				v: volume.FloatString(8), q: value.FloatString(8)}
			for _, m := range minutes {
				if rat(t, m.h).Cmp(rat(t, wide.h)) > 0 {
					wide.h = m.h
				}
				if rat(t, m.l).Cmp(rat(t, wide.l)) < 0 {
					wide.l = m.l
				}
			}
			e := &exchange{rows: map[string][]candle{path1m: minutes, w.path: {wide}}}
			c := hourClient(t, e, end.Add(time.Hour), 1000, 1000)
			var minuteOnly []chartapi.Adapter
			for _, a := range c.Adapters() {
				if a.Interval == chartapi.Interval1m {
					minuteOnly = append(minuteOnly, a)
				}
			}
			var bars []*chartapi.Bar
			for _, svc := range []*chartapi.Service{
				hourService(t, c, chartapi.Config{}, minuteOnly...),
				hourService(t, c, chartapi.Config{}),
			} {
				resp, err := svc.Bars(context.Background(), btcQuery(start, end, w.interval))
				if err != nil {
					t.Fatal(err)
				}
				if len(resp.Bars) != 1 {
					t.Fatalf("bars = %d", len(resp.Bars))
				}
				b := resp.Bars[0]
				if b.Status != chartapi.StatusConfirmed || b.MinutesExpected != w.minutes || b.MinutesPresent != w.minutes || b.Bar == nil {
					t.Fatalf("bar = %+v", b)
				}
				bars = append(bars, b.Bar)
			}
			fold, direct := bars[0], bars[1]
			if fold.Source != SourceMinute || direct.Source != w.source {
				t.Fatalf("sources = %q, %q: want the fold and the wide candle", fold.Source, direct.Source)
			}
			for _, f := range []struct{ name, fold, direct string }{
				{"open", fold.Open, direct.Open}, {"high", fold.High, direct.High}, {"low", fold.Low, direct.Low},
				{"close", fold.Close, direct.Close}, {"volume", fold.Volume, direct.Volume}, {"value", fold.Value, direct.Value},
			} {
				if rat(t, f.fold).Cmp(rat(t, f.direct)) != 0 {
					t.Errorf("%s: fold %s, candle %s", f.name, f.fold, f.direct)
				}
			}
		})
	}
}

func rat(t *testing.T, s string) *big.Rat {
	t.Helper()
	r, ok := new(big.Rat).SetString(s)
	if !ok {
		t.Fatalf("not a decimal: %q", s)
	}
	return r
}

// Acceptance 4: the newest pages come and the walk ends at the page cap with
// no error. The covered buckets are answered by the table, older ones are
// incomplete and the fill is partial, inside the 1440-minute fold budget too.
func TestPageCapAnswersCoveredBuckets(t *testing.T) {
	start := utc("2026-12-01T00:00:00Z")
	for _, tc := range []struct {
		name    string
		w       width
		buckets int
		pages   int
	}{
		{"1h", oneHour, 450, 2},
		{"4h", fourHour, 250, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			end := start.Add(time.Duration(tc.buckets) * tc.w.step)
			// The last bucket is in its last minute.
			now := end.Add(-30 * time.Second)
			rows := candles(start, tc.buckets, tc.w.step)
			// One covered closed bucket and the open one had no trade.
			quiet, open := tc.buckets-10, tc.buckets-1
			rows = slices.Delete(rows, open, open+1)
			rows = slices.Delete(rows, quiet, quiet+1)
			e := &exchange{rows: map[string][]candle{tc.w.path: rows}}
			c := hourClient(t, e, now, 1000, 1000)
			c.MaxPages = tc.pages
			store := &countingStore{}
			writer := &countingWriter{}
			svc := hourService(t, c, chartapi.Config{Store: store, Writer: writer})
			resp, err := svc.Bars(context.Background(), btcQuery(start, end, tc.w.interval))
			if err != nil {
				t.Fatal(err)
			}
			if resp.Fill.State != chartapi.FillPartial || resp.Fill.Error != "" {
				t.Fatalf("fill = %+v", resp.Fill)
			}
			wantNothingStored(t, resp, writer)
			if len(resp.Bars) != tc.buckets || store.readCount() != 0 {
				t.Fatalf("bars = %d, store reads = %d", len(resp.Bars), store.readCount())
			}
			// The oldest row read bounds what the walk covered.
			oldest := rows[len(rows)-tc.pages*PageSize].at
			for i, b := range resp.Bars {
				at := start.Add(time.Duration(i) * tc.w.step)
				want, present, values := chartapi.StatusConfirmed, tc.w.minutes, true
				switch {
				case at.Before(oldest):
					want, present, values = chartapi.StatusIncomplete, 0, false
				case i == quiet:
					want, present, values = chartapi.StatusNoTrade, 0, false
				case i == open:
					want, present, values = chartapi.StatusForming, 0, false
				}
				if !b.Time.Equal(at) || b.Status != want || b.MinutesExpected != tc.w.minutes ||
					b.MinutesPresent != present || (b.Bar != nil) != values {
					t.Fatalf("bar %d = %+v (%+v), want %s %d values=%t", i, b, b.Bar, want, present, values)
				}
			}
			e.only(t, tc.w.path, tc.pages)
		})
	}
}

// Acceptance 5: a fetch that failed keeps the existing failure rule, also when
// earlier pages of the walk came: inside the 1440-minute budget the stored
// minutes are folded, beyond it every bucket is incomplete without values. No
// minute is fetched and nothing is queued.
func TestHourFailureRule(t *testing.T) {
	start := utc("2026-12-01T00:00:00Z")
	// answer serves a fixed status and body in place of the exchange.
	answer := func(status int, body string) func(http.ResponseWriter, *http.Request, string, chan struct{}) {
		return func(w http.ResponseWriter, _ *http.Request, _ string, _ chan struct{}) {
			w.WriteHeader(status)
			_, _ = io.WriteString(w, body)
		}
	}
	for _, f := range []struct {
		name  string
		state chartapi.FillState
		fail  func(w http.ResponseWriter, r *http.Request, unit string, gate chan struct{})
	}{
		{"http 429", chartapi.FillRateLimited, answer(http.StatusTooManyRequests, `{}`)},
		{"http 500", chartapi.FillError, answer(http.StatusInternalServerError, `{}`)},
		{"malformed page", chartapi.FillError, answer(http.StatusOK, `{}`)},
		{"wrong unit", chartapi.FillError, func(w http.ResponseWriter, r *http.Request, _ string, _ chan struct{}) {
			row := candles(start, 1, time.Hour)[0]
			_, _ = io.WriteString(w, "["+rowJSON(r.URL.Query().Get("market"), "1", row)+"]")
		}},
		{"wait timeout", chartapi.FillTimeout, func(_ http.ResponseWriter, r *http.Request, _ string, gate chan struct{}) {
			select {
			case <-gate:
			case <-r.Context().Done():
			}
		}},
	} {
		for _, win := range []struct {
			w       width
			buckets int
			// failing is the first request of the walk that fails.
			failing int
		}{
			{oneHour, 1, 1}, {oneHour, 25, 1}, {fourHour, 1, 1}, {fourHour, 7, 1},
			{oneHour, 250, 2}, {fourHour, 250, 2},
		} {
			name := fmt.Sprintf("%s/%s %d page %d", f.name, win.w.interval, win.buckets, win.failing)
			t.Run(name, func(t *testing.T) {
				end := start.Add(time.Duration(win.buckets) * win.w.step)
				gate := make(chan struct{})
				e := &exchange{rows: map[string][]candle{win.w.path: candles(start, win.buckets, win.w.step)}}
				e.override = func(n int, w http.ResponseWriter, r *http.Request) bool {
					if n < win.failing {
						return false
					}
					f.fail(w, r, r.URL.Path, gate)
					return true
				}
				c := hourClient(t, e, end.Add(time.Hour), 1000, 1000)
				// Runs before the server closes, so a held request returns.
				t.Cleanup(func() { close(gate) })
				store := &countingStore{bars: []chartapi.Bar{{
					Time: start, Open: "1", High: "1", Low: "1", Close: "1",
					Volume: "1", Value: "1", Source: "stored", FirstReceivedAt: start.Add(70 * time.Second), Closed: true,
				}}}
				writer := &countingWriter{}
				cfg := chartapi.Config{Store: store, Writer: writer}
				if f.state == chartapi.FillTimeout {
					cfg.MaxWait, cfg.FillTimeout = 100*time.Millisecond, 2*time.Second
				}
				resp, err := hourService(t, c, cfg).Bars(context.Background(), btcQuery(start, end, win.w.interval))
				if err != nil {
					t.Fatal(err)
				}
				if resp.Fill.State != f.state || resp.Fill.Source != "upbit" {
					t.Fatalf("fill = %+v, want state %s", resp.Fill, f.state)
				}
				wantNothingStored(t, resp, writer)
				if len(resp.Bars) != win.buckets {
					t.Fatalf("bars = %d, want %d", len(resp.Bars), win.buckets)
				}
				if win.buckets*win.w.minutes <= MaxMinuteBars {
					b := resp.Bars[0]
					if b.Status != chartapi.StatusIncomplete || b.MinutesExpected != win.w.minutes ||
						b.MinutesPresent != 1 || b.Bar == nil || b.Bar.Source != "stored" || b.Stored {
						t.Fatalf("folded bar = %+v (%+v)", b, b.Bar)
					}
					if store.readCount() == 0 {
						t.Fatal("the inside-budget fallback did not read stored minutes")
					}
				} else {
					for i, b := range resp.Bars {
						if b.Status != chartapi.StatusIncomplete || b.Bar != nil || b.Stored ||
							b.MinutesExpected != win.w.minutes || b.MinutesPresent != 0 {
							t.Fatalf("bar %d = %+v (%+v)", i, b, b.Bar)
						}
					}
					if store.readCount() != 0 {
						t.Fatalf("beyond-budget fallback read the store %d times", store.readCount())
					}
				}
				e.only(t, win.w.path, win.failing)
			})
		}
	}
}

// Acceptance 6: fill=none keeps the fold path and its 24/6 cap and makes no
// HTTP request.
func TestHourNoFillKeepsOldCap(t *testing.T) {
	start := utc("2026-12-12T00:00:00Z")
	e := &exchange{}
	c := hourClient(t, e, start.Add(48*time.Hour), 1000, 1000)
	svc := hourService(t, c, chartapi.Config{Store: &countingStore{}, Writer: &countingWriter{}})
	for _, tc := range []struct {
		w    width
		most int
	}{{oneHour, 24}, {fourHour, 6}} {
		q := btcQuery(start, start.Add(time.Duration(tc.most+1)*tc.w.step), tc.w.interval)
		q.NoFill = true
		if _, err := svc.Bars(context.Background(), q); !errors.Is(err, chartapi.ErrInvalid) {
			t.Fatalf("%s %d bars: err = %v, want ErrInvalid", tc.w.interval, tc.most+1, err)
		}
		q.To = start.Add(time.Duration(tc.most) * tc.w.step)
		resp, err := svc.Bars(context.Background(), q)
		if err != nil {
			t.Fatal(err)
		}
		if resp.Fill.State != chartapi.FillSkipped || len(resp.Bars) != tc.most {
			t.Fatalf("%s: fill = %+v, bars = %d", tc.w.interval, resp.Fill, len(resp.Bars))
		}
	}
	if got := e.paths(); len(got) != 0 {
		t.Fatalf("fill=none requests = %v", got)
	}
}

// Acceptance 8: two identical concurrent requests cause one walk.
func TestIdenticalHourRequestsShareOneWalk(t *testing.T) {
	start := utc("2026-12-01T00:00:00Z")
	end := start.Add(330 * 4 * time.Hour)
	gate, started := make(chan struct{}), make(chan struct{})
	e := &exchange{rows: map[string][]candle{path4h: candles(start, 330, 4*time.Hour)}}
	e.override = func(n int, _ http.ResponseWriter, _ *http.Request) bool {
		if n == 1 {
			close(started)
			<-gate
		}
		return false
	}
	c := hourClient(t, e, end.Add(time.Hour), 1000, 1000)
	svc := hourService(t, c, chartapi.Config{MaxWait: 5 * time.Second})

	type outcome struct {
		resp *chartapi.Response
		err  error
	}
	results := make(chan outcome, 2)
	run := func() {
		resp, err := svc.Bars(context.Background(), btcQuery(start, end, chartapi.Interval4h))
		results <- outcome{resp, err}
	}
	go run()
	<-started
	go run()
	// The second request has nothing to signal; give it time to join.
	time.Sleep(50 * time.Millisecond)
	close(gate)
	for range 2 {
		o := <-results
		if o.err != nil || o.resp.Fill.State != chartapi.FillOK || len(o.resp.Bars) != 330 {
			t.Fatalf("result = %+v, %v", o.resp, o.err)
		}
	}
	e.only(t, path4h, 2)
}

// Acceptance 8: 1h and 4h spend the 1m candles' budget. The minute endpoint
// holds one token and nothing else is limited, so after a 1m request spent it
// they are refused.
func TestHourBarsDrawFromMinuteBudget(t *testing.T) {
	start := utc("2026-12-12T00:00:00Z")
	for _, w := range []width{oneHour, fourHour} {
		t.Run(string(w.interval), func(t *testing.T) {
			end := start.Add(w.step)
			e := &exchange{rows: map[string][]candle{path1m: candles(start, 1, time.Minute), w.path: candles(start, 1, w.step)}}
			c := hourClient(t, e, end.Add(time.Hour), 1000, 1000)
			wide := ratebudget.Limit{Rate: 1000, Burst: 1000}
			provider := ProviderConfig(1000, 1000)
			provider.Endpoints = []ratebudget.Endpoint{
				{Name: EndpointMinutes, Limit: ratebudget.Limit{Rate: 0.001, Burst: 1}},
				{Name: EndpointDays, Limit: wide},
			}
			limiter, err := ratebudget.New(ratebudget.Config{ResearchShare: 1, Providers: []ratebudget.Provider{provider}})
			if err != nil {
				t.Fatal(err)
			}
			c.Budget = &chartapi.Budget{Limiter: limiter}
			svc := hourService(t, c, chartapi.Config{})
			minute, err := svc.Bars(context.Background(), btcQuery(start, start.Add(time.Minute), chartapi.Interval1m))
			if err != nil || minute.Fill.State != chartapi.FillOK {
				t.Fatalf("1m: %+v, %v", minute, err)
			}
			resp, err := svc.Bars(context.Background(), btcQuery(start, end, w.interval))
			if err != nil {
				t.Fatal(err)
			}
			if resp.Fill.State != chartapi.FillRateLimited {
				t.Fatalf("fill = %+v, want rate_limited", resp.Fill)
			}
			e.only(t, path1m, 1)
		})
	}
}

func TestHourAdaptersServeKRWOnly(t *testing.T) {
	c := &Client{}
	for _, interval := range []chartapi.Interval{chartapi.Interval1h, chartapi.Interval4h} {
		a := adapter(t, c, interval)
		if got, err := a.Symbol(" krw-moc "); err != nil || got != "KRW-MOC" {
			t.Errorf("%s: %q, %v", interval, got, err)
		}
		for _, raw := range []string{"", "KRW-", "USDT-BTC", "BTC-ETH", "BTCKRW"} {
			if _, err := a.Symbol(raw); err == nil {
				t.Errorf("%s %q was accepted", interval, raw)
			}
		}
	}
}
