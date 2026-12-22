package chartapicmd

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/sourcepool"
	"github.com/mgh3326/fillwire/internal/sourcepool/kissource"
)

func startEquityServe(t *testing.T, flags []string, now func() time.Time, pilot string) *http.Server {
	t.Helper()
	cal := filepath.Join(t.TempDir(), "calendar.json")
	if err := os.WriteFile(cal, []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	args := append([]string{"-enabled", "-no-db", "-equity-calendar", cal}, flags...)
	o, err := parseServe(args, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	srv, cleanup, err := buildWithClock(t.Context(), o, env(map[string]string{
		defaultTokenEnv: token, "KIS_APP_KEY": "fixture-key", "KIS_APP_SECRET": "fixture-secret",
		"BACKFILL_TOKEN_REDIS_URL": equityRedis(t, pilot),
	}), slog.New(slog.DiscardHandler), now)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cleanup)
	return srv
}

func askBars(t *testing.T, srv *http.Server, path string) (int, []byte) {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, path, nil)
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(rec, req)
	return rec.Code, rec.Body.Bytes()
}

type wireBars struct {
	WriteMode string `json:"write_mode"`
	Fill      struct {
		State  string `json:"state"`
		Source string `json:"source"`
	}
	Bars []struct {
		Status          string  `json:"status"`
		Close           string  `json:"close"`
		Source          string  `json:"source"`
		Stored          bool    `json:"stored"`
		Store           *string `json:"store"`
		FirstReceivedAt *string `json:"first_received_at"`
		MinutesExpected int     `json:"minutes_expected"`
		MinutesPresent  *int    `json:"minutes_present"`
	} `json:"bars"`
}

func fixedNow(t time.Time) func() time.Time { return func() time.Time { return t } }

type recordingOverseas struct {
	mu       sync.Mutex
	requests []struct{ keyb, next string }
	body     []byte
}

func (f *recordingOverseas) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Method != http.MethodGet || r.Header.Get("tr_id") != marketminute.OverseasTR || r.URL.Path != marketminute.OverseasPath {
		return nil, fmt.Errorf("unexpected overseas request %s %s %s", r.Method, r.URL.Path, r.Header.Get("tr_id"))
	}
	query := r.URL.Query()
	f.mu.Lock()
	f.requests = append(f.requests, struct{ keyb, next string }{query.Get("KEYB"), query.Get("NEXT")})
	f.mu.Unlock()
	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(bytes.NewReader(f.body)), Request: r}, nil
}

func TestUSKISRoutingAtLatestClosedMinuteBoundary(t *testing.T) {
	latestClosed := time.Date(2026, 12, 10, 15, 0, 0, 0, time.UTC)
	now := fixedNow(latestClosed.Add(70 * time.Second))
	calendar, err := marketminute.LoadCalendar([]byte(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	from := time.Date(2026, 12, 10, 14, 59, 0, 0, time.UTC)
	var rows []map[string]string
	for i := range 2 {
		local := from.Add(time.Duration(i) * time.Minute).In(marketminute.Eastern)
		rows = append(rows, map[string]string{
			"xymd": local.Format("20060102"), "xhms": local.Format("150405"),
			"open": "1", "high": "1", "low": "1", "last": "1", "evol": "1", "eamt": "1",
		})
	}
	body, err := json.Marshal(map[string]any{"rt_cd": "0", "output2": rows})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		to   time.Time
		keyb string
		next string
	}{
		{"boundary uses the paged read", latestClosed.Add(time.Minute), "20261210100000", "1"},
		{"one minute later uses the live read", latestClosed.Add(2 * time.Minute), "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recorder := &recordingOverseas{body: body}
			client := &marketminute.Client{
				Token:     func(context.Context) (string, error) { return "fixture-token", nil },
				AppKey:    "fixture-key",
				AppSecret: "fixture-secret",
				Host:      marketminute.DefaultHost,
				HTTP:      &http.Client{Transport: recorder},
				Now:       now,
			}
			source := equityKIS{
				Source:  &kissource.Source{Reader: client, Calendar: calendar, Clock: now},
				minutes: client,
			}
			result := source.Fetch(t.Context(), sourcepool.Item{
				Pool: sourcepool.PoolUSRegular, Symbol: "AAPL", Venue: "NASD",
				From: from, To: tc.to,
			})
			if result.Err != nil || len(result.Bars) != 2 {
				t.Fatalf("Fetch bars=%d err=%v", len(result.Bars), result.Err)
			}
			if len(recorder.requests) != 1 {
				t.Fatalf("requests = %d, want 1", len(recorder.requests))
			}
			if got := recorder.requests[0]; got.keyb != tc.keyb || got.next != tc.next {
				t.Fatalf("request KEYB=%q NEXT=%q, want KEYB=%q NEXT=%q", got.keyb, got.next, tc.keyb, tc.next)
			}
		})
	}
}

// fakeDatedPages serves KR dated minute pages (FHKST03010230) by end cursor.
type fakeDatedPages struct {
	mu        sync.Mutex
	bars      []time.Time
	prices    []string
	pageSize  int
	cursors   []string
	dates     []string
	requested atomic.Int64
}

func (f *fakeDatedPages) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Method != http.MethodGet || r.Header.Get("tr_id") != marketminute.DomesticDatedTR {
		return nil, fmt.Errorf("unexpected dated request %s %s", r.Method, r.Header.Get("tr_id"))
	}
	q := r.URL.Query()
	if q.Get("FID_COND_MRKT_DIV_CODE") != "J" || q.Get("FID_INPUT_ISCD") != "005930" || q.Get("FID_INPUT_DATE_1") != "20261210" {
		return nil, fmt.Errorf("unexpected dated query %v", q)
	}
	cursorRaw := q.Get("FID_INPUT_HOUR_1")
	f.requested.Add(1)
	f.mu.Lock()
	f.cursors = append(f.cursors, cursorRaw)
	f.dates = append(f.dates, q.Get("FID_INPUT_DATE_1"))
	bars := append([]time.Time(nil), f.bars...)
	prices := append([]string(nil), f.prices...)
	pageSize := f.pageSize
	f.mu.Unlock()
	cursor, err := time.ParseInLocation("20060102150405", q.Get("FID_INPUT_DATE_1")+cursorRaw, time.FixedZone("KST", 9*60*60))
	if err != nil {
		return nil, fmt.Errorf("dated cursor %q: %w", cursorRaw, err)
	}
	var rows []map[string]string
	for i := len(bars) - 1; i >= 0 && len(rows) < pageSize; i-- {
		if bars[i].After(cursor) {
			continue
		}
		local := bars[i].In(time.FixedZone("KST", 9*60*60))
		rows = append(rows, map[string]string{
			"stck_bsop_date": local.Format("20060102"),
			"stck_cntg_hour": local.Format("150405"),
			"stck_oprc":      prices[i],
			"stck_hgpr":      prices[i],
			"stck_lwpr":      prices[i],
			"stck_prpr":      prices[i],
			"cntg_vol":       "1",
			"acml_tr_pbmn":   strconv.Itoa(i + 1),
		})
	}
	body, err := json.Marshal(map[string]any{"rt_cd": "0", "output2": rows})
	if err != nil {
		return nil, err
	}
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(body))}, nil
}

// fakeOverseasPages serves US overseas minute pages (HHDFS76950200) by KEYB.
type fakeOverseasPages struct {
	mu          sync.Mutex
	bars        []time.Time
	prices      []string
	pageSize    int
	cursors     []string
	nexts       []string
	pincs       []string
	blockCursor string
	blocked     chan struct{}
	requested   atomic.Int64
}

func newFakeOverseas(t *testing.T, count int, pageSize int) *fakeOverseasPages {
	t.Helper()
	start := time.Date(2026, 12, 10, 9, 30, 0, 0, marketminute.Eastern)
	f := &fakeOverseasPages{pageSize: pageSize}
	for i := range count {
		f.bars = append(f.bars, start.Add(time.Duration(i)*time.Minute).UTC())
		f.prices = append(f.prices, strconv.Itoa(100+i))
	}
	return f
}

func (f *fakeOverseasPages) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Method != http.MethodGet || r.URL.Host != "openapi.koreainvestment.com:9443" ||
		r.Header.Get("Authorization") != "Bearer fixture-kis-token" ||
		r.Header.Get("tr_id") != marketminute.OverseasTR ||
		r.URL.Path != marketminute.OverseasPath {
		return nil, fmt.Errorf("unexpected overseas request %s %s tr=%s", r.Method, r.URL, r.Header.Get("tr_id"))
	}
	q := r.URL.Query()
	if q.Get("EXCD") != "NAS" || q.Get("SYMB") != "AAPL" || q.Get("NMIN") != "1" || q.Get("PINC") != "1" || q.Get("NEXT") != "1" {
		return nil, fmt.Errorf("unexpected overseas query %v", q)
	}
	keyb := q.Get("KEYB")
	f.requested.Add(1)
	f.mu.Lock()
	f.cursors = append(f.cursors, keyb)
	f.nexts = append(f.nexts, q.Get("NEXT"))
	f.pincs = append(f.pincs, q.Get("PINC"))
	block := f.blockCursor != "" && keyb == f.blockCursor
	bars := append([]time.Time(nil), f.bars...)
	prices := append([]string(nil), f.prices...)
	pageSize := f.pageSize
	blocked := f.blocked
	f.mu.Unlock()
	if block {
		if blocked != nil {
			close(blocked)
		}
		<-r.Context().Done()
		return nil, r.Context().Err()
	}
	cursor, err := time.ParseInLocation("20060102150405", keyb, marketminute.Eastern)
	if err != nil {
		return nil, fmt.Errorf("overseas keyb %q: %w", keyb, err)
	}
	var rows []map[string]string
	for i := len(bars) - 1; i >= 0 && len(rows) < pageSize; i-- {
		if bars[i].After(cursor) {
			continue
		}
		local := bars[i].In(marketminute.Eastern)
		rows = append(rows, map[string]string{
			"xymd": local.Format("20060102"), "xhms": local.Format("150405"),
			"open": prices[i], "high": prices[i], "low": prices[i], "last": prices[i],
			"evol": "1", "eamt": "1",
		})
	}
	body, err := json.Marshal(map[string]any{"rt_cd": "0", "output2": rows})
	if err != nil {
		return nil, err
	}
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(body))}, nil
}

func TestKRPriorSessionFillsFromDatedPages(t *testing.T) {
	now := fixedNow(time.Date(2026, 12, 11, 15, 0, 0, 0, time.UTC))
	fake := &fakeDatedPages{pageSize: 3}
	start := time.Date(2026, 12, 10, 9, 0, 0, 0, time.FixedZone("KST", 9*60*60))
	for i := range 6 {
		fake.bars = append(fake.bars, start.Add(time.Duration(i)*time.Minute).UTC())
		fake.prices = append(fake.prices, strconv.Itoa(200+i))
	}
	previous := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = previous })
	http.DefaultTransport = fake

	srv := startEquityServe(t, []string{"-enable-kr", "-max-wait", "2s", "-fill-timeout", "5s", "-kis-rate", "20", "-kis-burst", "20"}, now, "$-1\r\n")
	code, raw := askBars(t, srv, "/v1/bars?market=kr&venue=KRX&symbol=005930&interval=1m&from=2026-12-10T00:00:00Z&to=2026-12-10T00:06:00Z")
	if code != http.StatusOK {
		t.Fatalf("HTTP %d: %s", code, raw)
	}
	var body wireBars
	if err := json.Unmarshal(raw, &body); err != nil {
		t.Fatal(err)
	}
	if body.WriteMode != "dry" || body.Fill.State != "ok" || body.Fill.Source != "sourcepool:krx_regular" {
		t.Fatalf("mode=%s fill=%+v", body.WriteMode, body.Fill)
	}
	if len(body.Bars) != 6 {
		t.Fatalf("%d bars, want 6: %s", len(body.Bars), raw)
	}
	for i, bar := range body.Bars {
		if bar.Status != "confirmed" || bar.Stored || bar.Source != "KIS" || bar.Close != strconv.Itoa(200+i) {
			t.Fatalf("bar %d = %+v, want confirmed KIS close %d stored=false", i, bar, 200+i)
		}
		if bar.FirstReceivedAt == nil || *bar.FirstReceivedAt != "2026-12-11T15:00:00Z" {
			t.Fatalf("bar %d first_received_at = %v", i, bar.FirstReceivedAt)
		}
	}
	if fake.requested.Load() != 2 || len(fake.cursors) != 2 ||
		fake.cursors[0] != "090500" || fake.cursors[1] != "090200" {
		t.Fatalf("dated requests = %d, cursors %v; want 2 pages at 090500, 090200", fake.requested.Load(), fake.cursors)
	}
}

func TestUSPriorSessionFillsFromKeybPages(t *testing.T) {
	now := fixedNow(time.Date(2026, 12, 11, 17, 1, 0, 0, time.UTC))
	fake := newFakeOverseas(t, 10, 4)
	previous := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = previous })
	http.DefaultTransport = fake

	srv := startEquityServe(t, []string{"-enable-us", "-max-wait", "2s", "-fill-timeout", "5s", "-kis-rate", "20", "-kis-burst", "20"}, now, "$-1\r\n")
	code, raw := askBars(t, srv, "/v1/bars?market=us&venue=NASD&symbol=AAPL&interval=1m&from=2026-12-10T14:30:00Z&to=2026-12-10T14:40:00Z")
	if code != http.StatusOK {
		t.Fatalf("HTTP %d: %s", code, raw)
	}
	var body wireBars
	if err := json.Unmarshal(raw, &body); err != nil {
		t.Fatal(err)
	}
	if body.WriteMode != "dry" || body.Fill.State != "ok" || body.Fill.Source != "us-source-pool" {
		t.Fatalf("mode=%s fill=%+v", body.WriteMode, body.Fill)
	}
	if len(body.Bars) != 10 {
		t.Fatalf("%d bars, want 10: %s", len(body.Bars), raw)
	}
	for i, bar := range body.Bars {
		if bar.Status != "confirmed" || bar.Stored || bar.Source != "KIS" || bar.Close != strconv.Itoa(100+i) {
			t.Fatalf("bar %d = %+v, want confirmed KIS close %d stored=false", i, bar, 100+i)
		}
		if bar.FirstReceivedAt == nil || *bar.FirstReceivedAt != "2026-12-11T17:01:00Z" {
			t.Fatalf("bar %d first_received_at = %v", i, bar.FirstReceivedAt)
		}
	}
	want := []string{"20261210093900", "20261210093500", "20261210093100"}
	if fake.requested.Load() != 3 || len(fake.cursors) != 3 {
		t.Fatalf("overseas requests = %d, cursors %v; want 3 pages %v", fake.requested.Load(), fake.cursors, want)
	}
	for i := range want {
		if fake.cursors[i] != want[i] || fake.nexts[i] != "1" || fake.pincs[i] != "1" {
			t.Fatalf("page %d keyb=%s next=%s pinc=%s, want keyb=%s next=1 pinc=1",
				i, fake.cursors[i], fake.nexts[i], fake.pincs[i], want[i])
		}
	}
}

func TestUSPriorSessionHourlyRequestFillsFromKeybPages(t *testing.T) {
	now := fixedNow(time.Date(2026, 12, 11, 17, 1, 0, 0, time.UTC))
	fake := newFakeOverseas(t, 60, 25)
	previous := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = previous })
	http.DefaultTransport = fake

	srv := startEquityServe(t, []string{"-enable-us", "-max-wait", "2s", "-fill-timeout", "5s", "-kis-rate", "20", "-kis-burst", "20"}, now, "$-1\r\n")
	code, raw := askBars(t, srv, "/v1/bars?market=us&venue=NASD&symbol=AAPL&interval=1h&from=2026-12-10T14:30:00Z&to=2026-12-10T15:30:00Z")
	if code != http.StatusOK {
		t.Fatalf("HTTP %d: %s", code, raw)
	}
	var body wireBars
	if err := json.Unmarshal(raw, &body); err != nil {
		t.Fatal(err)
	}
	if body.WriteMode != "dry" || body.Fill.State != "ok" || len(body.Bars) != 1 {
		t.Fatalf("mode=%s fill=%+v bars=%d: %s", body.WriteMode, body.Fill, len(body.Bars), raw)
	}
	bar := body.Bars[0]
	if bar.Status != "confirmed" || bar.MinutesExpected != 60 || bar.MinutesPresent == nil || *bar.MinutesPresent != 60 ||
		bar.Close != "159" || bar.Source != "KIS" {
		t.Fatalf("aggregate bar = %+v: %s", bar, raw)
	}
	if fake.requested.Load() != 3 || fake.cursors[0] != "20261210102900" {
		t.Fatalf("keyb requests = %d, cursors %v", fake.requested.Load(), fake.cursors)
	}
}

type emptyEquityStore struct{}

func (emptyEquityStore) Read(context.Context, chartapi.Series, chartapi.Range) (chartapi.StoredRead, error) {
	return chartapi.StoredRead{}, nil
}

// A dry route returns fetched prior-session bars with store=rest and stored=false
// and never calls the writer, even when one is wired behind a dry route filter.
func TestDryPriorSessionBarsAreNotWritten(t *testing.T) {
	now := fixedNow(time.Date(2026, 12, 11, 17, 1, 0, 0, time.UTC))
	fake := newFakeOverseas(t, 10, 4)
	previous := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = previous })
	http.DefaultTransport = fake

	dir := t.TempDir()
	cal := filepath.Join(dir, "calendar.json")
	if err := os.WriteFile(cal, []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	o := equityOptions{us: true, calendarPath: cal, kisRate: 20, kisBurst: 20}
	adapters, _, err := o.adapters(env(map[string]string{
		"KIS_APP_KEY": "fixture-key", "KIS_APP_SECRET": "fixture-secret", "BACKFILL_TOKEN_REDIS_URL": equityRedis(t, "$-1\r\n"),
	}), now, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	registry, err := chartapi.NewRegistry(adapters...)
	if err != nil {
		t.Fatal(err)
	}
	writer := &equityWriter{}
	history := emptyEquityStore{}
	svc, err := chartapi.New(chartapi.Config{
		Registry: registry, Store: emptyEquityStore{}, History: history, Writer: writer,
		Writes: func(chartapi.Series) bool { return false }, Now: now,
		MaxWait: 2 * time.Second, FillTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := svc.Bars(t.Context(), chartapi.Query{Market: "us", Venue: "NASD", Symbol: "AAPL", Interval: chartapi.Interval1m,
		From: time.Date(2026, 12, 10, 14, 30, 0, 0, time.UTC), To: time.Date(2026, 12, 10, 14, 40, 0, 0, time.UTC)})
	if err != nil {
		t.Fatal(err)
	}
	if resp.WriteMode != chartapi.WriteDry || resp.Fill.State != chartapi.FillOK || len(resp.Bars) != 10 {
		t.Fatalf("mode=%s fill=%+v bars=%d", resp.WriteMode, resp.Fill, len(resp.Bars))
	}
	for i, bar := range resp.Bars {
		if bar.Status != chartapi.StatusConfirmed || bar.Stored || bar.Store != "rest" || bar.Bar == nil || bar.Bar.Source != "KIS" {
			t.Fatalf("bar %d = %+v, want confirmed store=rest stored=false KIS", i, bar)
		}
	}
	if len(writer.bars) != 0 || fake.requested.Load() != 3 {
		t.Fatalf("writes=%d KIS requests=%d; dry must write nothing while walking pages", len(writer.bars), fake.requested.Load())
	}
}

func TestPastDaysOutsideKISReachStayNotCollected(t *testing.T) {
	now := fixedNow(time.Date(2026, 12, 11, 15, 0, 0, 0, time.UTC))
	t.Run("KR", func(t *testing.T) {
		fake := &fakeDatedPages{pageSize: 3}
		previous := http.DefaultTransport
		t.Cleanup(func() { http.DefaultTransport = previous })
		http.DefaultTransport = fake
		srv := startEquityServe(t, []string{"-enable-kr", "-max-wait", "2s", "-fill-timeout", "5s", "-kis-rate", "20", "-kis-burst", "20"}, now, "$-1\r\n")
		code, raw := askBars(t, srv, "/v1/bars?market=kr&venue=KRX&symbol=005930&interval=1m&from=2025-12-10T00:00:00Z&to=2025-12-10T00:06:00Z")
		if code != http.StatusOK {
			t.Fatalf("HTTP %d: %s", code, raw)
		}
		var body wireBars
		if err := json.Unmarshal(raw, &body); err != nil {
			t.Fatal(err)
		}
		if len(body.Bars) != 6 {
			t.Fatalf("%d bars, want 6", len(body.Bars))
		}
		for i, bar := range body.Bars {
			if bar.Status != "not_collected" {
				t.Fatalf("bar %d status %q, want not_collected outside KIS reach", i, bar.Status)
			}
		}
		if fake.requested.Load() != 0 {
			t.Fatalf("out-of-reach KR day sent %d KIS requests, want 0", fake.requested.Load())
		}
	})

	t.Run("US", func(t *testing.T) {
		fake := newFakeOverseas(t, 0, 4)
		previous := http.DefaultTransport
		t.Cleanup(func() { http.DefaultTransport = previous })
		http.DefaultTransport = fake
		srv := startEquityServe(t, []string{"-enable-us", "-max-wait", "2s", "-fill-timeout", "5s", "-kis-rate", "20", "-kis-burst", "20"}, now, "$-1\r\n")
		code, raw := askBars(t, srv, "/v1/bars?market=us&venue=NASD&symbol=AAPL&interval=1m&from=2025-12-10T14:30:00Z&to=2025-12-10T14:40:00Z")
		if code != http.StatusOK {
			t.Fatalf("HTTP %d: %s", code, raw)
		}
		var body wireBars
		if err := json.Unmarshal(raw, &body); err != nil {
			t.Fatal(err)
		}
		if len(body.Bars) != 10 {
			t.Fatalf("%d bars, want 10", len(body.Bars))
		}
		for i, bar := range body.Bars {
			if bar.Status != "not_collected" {
				t.Fatalf("bar %d status %q, want not_collected when KIS returns no page", i, bar.Status)
			}
		}
		if fake.requested.Load() != 1 {
			t.Fatalf("KIS requests = %d, want 1 empty page", fake.requested.Load())
		}
	})
}

func TestUSPriorSessionBudgetAndTimeoutLimits(t *testing.T) {
	requestPath := "/v1/bars?market=us&venue=NASD&symbol=AAPL&interval=1m&from=2026-12-10T14:30:00Z&to=2026-12-10T14:40:00Z"

	t.Run("budget", func(t *testing.T) {
		now := fixedNow(time.Date(2026, 12, 11, 17, 1, 0, 0, time.UTC))
		fake := newFakeOverseas(t, 10, 4)
		previous := http.DefaultTransport
		t.Cleanup(func() { http.DefaultTransport = previous })
		http.DefaultTransport = fake

		srv := startEquityServe(t, []string{"-enable-us", "-max-wait", "300ms", "-fill-timeout", "300ms", "-kis-rate", "1", "-kis-burst", "1"}, now, "$-1\r\n")
		code, raw := askBars(t, srv, requestPath)
		if code != http.StatusOK {
			t.Fatalf("HTTP %d: %s", code, raw)
		}
		var body wireBars
		if err := json.Unmarshal(raw, &body); err != nil {
			t.Fatal(err)
		}
		if body.WriteMode != "dry" || body.Fill.State != "rate_limited" {
			t.Fatalf("mode=%s fill=%+v: %s", body.WriteMode, body.Fill, raw)
		}
		confirmed, notCollected := 0, 0
		for i, bar := range body.Bars {
			switch bar.Status {
			case "confirmed":
				confirmed++
				if i < 6 || bar.Close != strconv.Itoa(100+i) {
					t.Fatalf("confirmed bar %d = %+v, want the first page's later minutes", i, bar)
				}
			case "not_collected":
				notCollected++
			default:
				t.Fatalf("bar %d status %q", i, bar.Status)
			}
		}
		if confirmed != 4 || notCollected != 6 {
			t.Fatalf("confirmed=%d not_collected=%d, want 4 and 6: %s", confirmed, notCollected, raw)
		}
		if fake.requested.Load() != 1 || len(fake.cursors) != 1 || fake.cursors[0] != "20261210093900" {
			t.Fatalf("KIS requests = %d, cursors %v; budget must stop after the first page", fake.requested.Load(), fake.cursors)
		}
	})

	t.Run("timeout", func(t *testing.T) {
		now := fixedNow(time.Date(2026, 12, 11, 17, 1, 0, 0, time.UTC))
		fake := newFakeOverseas(t, 10, 4)
		fake.blockCursor = "20261210093500"
		fake.blocked = make(chan struct{})
		previous := http.DefaultTransport
		t.Cleanup(func() { http.DefaultTransport = previous })
		http.DefaultTransport = fake

		srv := startEquityServe(t, []string{"-enable-us", "-max-wait", "200ms", "-fill-timeout", "400ms"}, now, "$-1\r\n")
		started := time.Now()
		code, raw := askBars(t, srv, requestPath)
		elapsed := time.Since(started)
		if code != http.StatusOK {
			t.Fatalf("HTTP %d: %s", code, raw)
		}
		var body wireBars
		if err := json.Unmarshal(raw, &body); err != nil {
			t.Fatal(err)
		}
		if body.WriteMode != "dry" || body.Fill.State != "timeout" {
			t.Fatalf("mode=%s fill=%+v: %s", body.WriteMode, body.Fill, raw)
		}
		if len(body.Bars) != 10 {
			t.Fatalf("%d bars, want 10", len(body.Bars))
		}
		for i, bar := range body.Bars {
			if bar.Status != "not_collected" {
				t.Fatalf("bar %d status %q, want not_collected when the request stops waiting", i, bar.Status)
			}
		}
		if elapsed > 450*time.Millisecond {
			t.Fatalf("response took %s, want the -max-wait bound", elapsed)
		}
		select {
		case <-fake.blocked:
		case <-time.After(2 * time.Second):
			t.Fatal("continuation page was not requested")
		}
		deadline := time.Now().Add(2 * time.Second)
		for fake.requested.Load() != 2 && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		if fake.requested.Load() != 2 {
			t.Fatalf("KIS requests = %d, want 2 (the blocked continuation)", fake.requested.Load())
		}
	})
}
