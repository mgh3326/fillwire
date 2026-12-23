package chartapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/ratebudget"
)

const testToken = "0123456789abcdef-token"

func get(t *testing.T, h http.Handler, target, token string) (*httptest.ResponseRecorder, map[string]any) {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, target, nil)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("body is not JSON: %v\n%s", err, rec.Body.String())
	}
	return rec, body
}

func TestHandlerAuthAndErrors(t *testing.T) {
	store := &fakeStore{}
	svc := newService(t, Config{Store: store, Now: func() time.Time { return minute(10) }}, testAdapter(&fakeFetcher{result: Fetched{AsOf: minute(10)}}))
	h := Handler(svc, testToken)
	ok := "/v1/bars?market=crypto&venue=test&symbol=X&interval=1m&from=2026-11-30T03:00:00Z&to=2026-11-30T03:02:00Z"

	if rec, _ := get(t, h, ok, ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("no token: %d", rec.Code)
	}
	if rec, _ := get(t, h, ok, "wrong-token-wrong-token"); rec.Code != http.StatusUnauthorized {
		t.Fatalf("wrong token: %d", rec.Code)
	}
	if rec, _ := get(t, Handler(svc, ""), ok, ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("an empty configured token must refuse everyone: %d", rec.Code)
	}
	for target, want := range map[string]int{
		ok: http.StatusOK,
		"/v1/bars?market=crypto&venue=test&symbol=X&interval=1m":                                  http.StatusBadRequest,
		"/v1/bars?market=crypto&venue=test&symbol=X&interval=1m&from=2026-11-30":                  http.StatusBadRequest,
		"/v1/bars?market=crypto&venue=test&symbol=X&interval=1m&from=2026-11-30T03:00:00Z&x=1":    http.StatusBadRequest,
		"/v1/bars?market=crypto&venue=upbit2&symbol=X&interval=1m&from=2026-11-30T03:00:00Z":      http.StatusNotFound,
		"/v1/bars?market=crypto&venue=test&symbol=X&interval=1m&from=2026-11-30T00:00:00Z":        http.StatusBadRequest, // 190 bars > 100
		"/v1/bars?market=crypto&venue=test&symbol=X&interval=1m&from=2026-11-30T12:00:00%2B09:00": http.StatusOK,
	} {
		if rec, body := get(t, h, target, testToken); rec.Code != want {
			t.Errorf("%s: %d %v, want %d", target, rec.Code, body, want)
		}
	}
	store.err = errors.New("down")
	if rec, body := get(t, h, ok, testToken); rec.Code != http.StatusServiceUnavailable || body["error"] != "store_unavailable" {
		t.Fatalf("store down: %d %v", rec.Code, body)
	}
	if rec, body := get(t, h, "/healthz", ""); rec.Code != http.StatusOK || body["write_mode"] != "dry" {
		t.Fatalf("healthz: %d %v", rec.Code, body)
	}
}

func TestHandlerResponseShape(t *testing.T) {
	now := minute(2).Add(30 * time.Second)
	stored := bar(minute(0), "81769000.0", "upbit_rest_1m")
	stored.FirstReceivedAt = time.Date(2026, 11, 30, 3, 1, 3, 500_000_000, time.UTC)
	fetcher := &fakeFetcher{result: Fetched{AsOf: now, Covered: []Range{{From: minute(1), Until: minute(3)}}}}
	svc := newService(t, Config{Store: &fakeStore{read: StoredRead{Bars: []Bar{stored}}}, Now: func() time.Time { return now }}, testAdapter(fetcher))
	rec, body := get(t, Handler(svc, testToken), "/v1/bars?market=crypto&venue=test&symbol=X&interval=1m&from=2026-11-30T03:00:00Z", testToken)
	if rec.Code != http.StatusOK {
		t.Fatalf("%d %v", rec.Code, body)
	}
	var resp wireResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if resp.To != "2026-11-30T03:03:00Z" || resp.AsOf != "2026-11-30T03:02:30Z" || resp.WriteMode != WriteDry || resp.Fill.State != FillOK || resp.Fill.Source != "fake" {
		t.Fatalf("envelope = %+v", resp)
	}
	if len(resp.Bars) != 3 {
		t.Fatalf("bars = %+v", resp.Bars)
	}
	b0 := resp.Bars[0]
	if b0.Status != StatusConfirmed || *b0.Close != "81769000.0" || *b0.Source != "upbit_rest_1m" || *b0.FirstReceivedAt != "2026-11-30T03:01:03.5Z" || !b0.Stored {
		t.Fatalf("bar 0 = %+v", b0)
	}
	if b := resp.Bars[1]; b.Status != StatusNoTrade || b.Close != nil || b.Source != nil {
		t.Fatalf("bar 1 = %+v", b)
	}
	if b := resp.Bars[2]; b.Status != StatusForming || b.Close != nil {
		t.Fatalf("bar 2 = %+v", b)
	}
	// Null fields are present, not omitted: a reader sees every key.
	if !strings.Contains(rec.Body.String(), `"close":null`) {
		t.Fatalf("null values must be explicit: %s", rec.Body.String())
	}
}

func TestBudgetWaitStopsAtTheDeadline(t *testing.T) {
	limiter, err := ratebudget.New(ratebudget.Config{
		ResearchShare: 1,
		Providers: []ratebudget.Provider{{
			Name: "p", AccountRef: "a", Limit: ratebudget.Limit{Rate: 0.1, Burst: 1},
			Endpoints: []ratebudget.Endpoint{{Name: "e|/x", Limit: ratebudget.Limit{Rate: 0.1, Burst: 1}}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	b := &Budget{Limiter: limiter}
	key := ratebudget.Key{Provider: "p", AccountRef: "a", Endpoint: "e|/x"}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if err := b.Wait(ctx, key); err != nil {
		t.Fatalf("first token: %v", err)
	}
	start := time.Now()
	err = b.Wait(ctx, key)
	var refusal *ratebudget.Refusal
	if !errors.As(err, &refusal) || refusal.Code != ratebudget.CodeRateLimited {
		t.Fatalf("second token: %v, want a rate_limited refusal", err)
	}
	if time.Since(start) > 100*time.Millisecond {
		t.Fatal("Wait slept although the refill (10s) is past the deadline")
	}

	var slept []time.Duration
	fast, _ := ratebudget.New(ratebudget.Config{
		ResearchShare: 1,
		Providers: []ratebudget.Provider{{
			Name: "p", AccountRef: "a", Limit: ratebudget.Limit{Rate: 100, Burst: 1},
			Endpoints: []ratebudget.Endpoint{{Name: "e|/x", Limit: ratebudget.Limit{Rate: 100, Burst: 1}}},
		}},
	})
	b = &Budget{Limiter: fast, Sleep: func(ctx context.Context, d time.Duration) error {
		slept = append(slept, d)
		time.Sleep(d)
		return nil
	}}
	_ = b.Wait(context.Background(), key)
	if err := b.Wait(context.Background(), key); err != nil || len(slept) == 0 {
		t.Fatalf("a short refill is waited out: err=%v slept=%v", err, slept)
	}
}

// fill is wait (the default) or none, each at most once; anything else is 400.
func TestHandlerFillParameter(t *testing.T) {
	svc := newService(t, Config{Store: &fakeStore{}, Now: func() time.Time { return minute(10) }}, testAdapter(&fakeFetcher{result: Fetched{AsOf: minute(10)}}))
	h := Handler(svc, testToken)
	base := "/v1/bars?market=crypto&venue=test&symbol=X&interval=1m&from=2026-11-30T03:00:00Z&to=2026-11-30T03:02:00Z"

	for _, suffix := range []string{"&fill=now", "&fill=", "&fill=none&fill=none", "&fill=wait&fill=none", "&fill=NONE"} {
		if rec, body := get(t, h, base+suffix, testToken); rec.Code != http.StatusBadRequest || body["error"] != "invalid_request" {
			t.Errorf("%s: %d %v, want 400 invalid_request", suffix, rec.Code, body)
		}
	}
	// Without the parameter and with fill=wait the fill runs: the fake upstream
	// covers nothing, so the answer is partial, as before the parameter existed.
	for _, suffix := range []string{"", "&fill=wait"} {
		rec, body := get(t, h, base+suffix, testToken)
		if rec.Code != http.StatusOK || body["fill"].(map[string]any)["state"] != "partial" {
			t.Errorf("%s: %d %v, want 200 and state partial", suffix, rec.Code, body)
		}
	}
	if rec, body := get(t, h, base+"&fill=none", testToken); rec.Code != http.StatusOK || body["fill"].(map[string]any)["state"] != "skipped" {
		t.Fatalf("fill=none: %d %v, want 200 and skipped", rec.Code, body)
	}
}

// fill=none on a 4h request aggregates the stored minutes, reads the history
// store, and marks a bucket with a missing minute incomplete, with no fetch.
func TestAggregateNoFillUsesStoresWithoutFetching(t *testing.T) {
	start := t0.Truncate(4 * time.Hour)
	now := start.Add(12 * time.Hour)
	candle := func(offset int, price, volume, source string) Bar {
		b := bar(start.Add(time.Duration(offset)*time.Minute), price, source)
		b.Volume = volume
		return b
	}
	operational := &fakeStore{read: StoredRead{Bars: []Bar{candle(0, "10", "0.1", "pi")}}}
	history := &fakeStore{read: StoredRead{Bars: []Bar{candle(5, "2.5", "2e-1", "research")}}}
	fetch := &fakeFetcher{result: Fetched{AsOf: now, Bars: []Bar{candle(239, "13", "1", "rest")}}}
	a := testAdapter(fetch)
	a.MaxBars = 1440
	svc := newService(t, Config{Store: operational, History: history, Now: func() time.Time { return now }}, a)
	req := httptest.NewRequest(http.MethodGet,
		"/v1/bars?market=crypto&venue=test&symbol=X&interval=4h&from=2026-11-30T00:00:00Z&to=2026-11-30T04:01:00Z&fill=none", nil)
	req.Header.Set("Authorization", "Bearer test-token")
	rec := httptest.NewRecorder()
	Handler(svc, "test-token").ServeHTTP(rec, req)
	var resp wireResponse
	if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &resp) != nil {
		t.Fatalf("HTTP %d %s", rec.Code, rec.Body.String())
	}
	if n := fetch.calls.Load(); n != 0 {
		t.Fatalf("fetches = %d, want 0", n)
	}
	if resp.Fill.State != FillSkipped || resp.Fill.Source != "" || resp.Fill.SpanFrom != "" {
		t.Fatalf("fill = %+v, want bare skipped", resp.Fill)
	}
	b := resp.Bars[0]
	if b.Time != stamp(start) || b.Status != StatusIncomplete || b.MinutesExpected != 240 || b.MinutesPresent == nil || *b.MinutesPresent != 2 ||
		b.Low == nil || *b.Low != "2.5" || b.Open == nil || *b.Open != "10" {
		t.Fatalf("unexpected aggregate: %s", rec.Body.String())
	}
}
