package stratruncmd

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/exec"
	"github.com/mgh3326/fillwire/internal/exec/e1"
)

func TestDryBreakout(t *testing.T) {
	var log, stderr bytes.Buffer
	args := []string{"-watchlist-fixture", "testdata/watchlist.json", "-qty", "10",
		"-gateway-url", "http://example.invalid", "-gateway-token-env", "UNSET_TOKEN"}
	data := fixture(t, "testdata/breakout.jsonl")
	input := bytes.NewReader(append(bytes.Clone(data), data...))
	if code := Run(t.Context(), args, input, &log, &stderr); code != 0 {
		t.Fatalf("exit %d: %s", code, &stderr)
	}
	want := "{\"dry_run\":true,\"strategy\":\"trend-breakout\",\"market\":\"kr\",\"venue\":\"KRX\",\"symbol\":\"005930\",\"at\":\"2026-11-24T00:02:00Z\",\"side\":\"buy\",\"limit_price\":\"70300\",\"quantity\":\"2\",\"reason\":\"close above previous minute high\"}\n"
	if log.String() != want {
		t.Fatalf("decisions = %s", &log)
	}
}

func TestWatchlistBounds(t *testing.T) {
	entry := watchEntry{Sides: []exec.Side{exec.Buy, exec.Sell}, Budget: "0.1",
		QuantityStep: "0.01", MaxBuy: "0.03", MinSell: "0.02"}
	for _, tc := range []struct {
		side             exec.Side
		price, qty, want string
	}{
		{exec.Buy, "0.03", "10", "3.33"},
		{exec.Buy, "0.030000000000000001", "10", ""},
		{exec.Sell, "0.019", "10", ""},
		{exec.Sell, "0.02", "0.009", ""},
		{exec.Sell, "0.02", "3.019", "3.01"},
		{"short", "0.02", "10", ""},
		{exec.Buy, "1e-2", "10", ""},
		{exec.Buy, "0.01", "NaN", ""},
	} {
		got, ok := entry.clamp(Desired{tc.side, tc.price, tc.qty, "test"})
		if ok != (tc.want != "") || got.Qty != tc.want {
			t.Errorf("%+v gave %+v (ok=%v)", tc, got, ok)
		}
	}
	if _, ok := (watchEntry{}).clamp(Desired{exec.Buy, "1", "1", "test"}); ok {
		t.Fatal("unlisted instrument accepted")
	}
}

func TestRecordedFeedShapes(t *testing.T) {
	for _, tc := range []struct {
		path, market string
		bar          bool
	}{
		{"../marketminute/testdata/bars/kr_accumulated_difference.golden.jsonl", "kr", true},
		{"../bookfeed/testdata/stream.jsonl", "kr", false},
		{"../../cmd/execupbit/testdata/books.jsonl", "upbit", false},
	} {
		t.Run(tc.market+tc.path, func(t *testing.T) {
			line, _, _ := bytes.Cut(fixture(t, tc.path), []byte("\n"))
			ev, err := decodeLine(line)
			if err != nil {
				t.Fatal(err)
			}
			if tc.bar {
				if ev.bar == nil || ev.bar.Market != tc.market {
					t.Fatalf("unexpected event %+v", ev)
				}
			} else if ev.book == nil || ev.book.Market != tc.market {
				t.Fatalf("unexpected event %+v", ev)
			}
		})
	}
	line, _, _ := bytes.Cut(fixture(t, "testdata/breakout.jsonl"), []byte("\n"))
	day := strings.NewReplacer("005930", "AAPL", "KRX_REGULAR", "US_DAY", "KRX", "BAQ").Replace(string(line))
	ev, err := decodeLine([]byte(day))
	if err != nil || ev.bar == nil || ev.bar.Market != "us_day" || ev.bar.Venue != "BAQ" {
		t.Fatalf("US day event %+v, %v", ev, err)
	}
	for _, kind := range []string{"aggTrade", "bookTicker", "depth20"} {
		payload := bytes.TrimSpace(fixture(t, "../binancedemo/testdata/"+kind+".json"))
		data := []byte(`{"kind":"market_frame","received_at":"2026-11-24T00:00:00Z","stream":"btcusdt@` + kind +
			`","symbol":"BTCUSDT","payload":` + string(payload) + "}")
		ev, err := decodeLine(data)
		if err != nil || (ev.book != nil) != (kind == "bookTicker") || (ev.trade != nil) != (kind == "aggTrade") {
			t.Fatalf("%s event %+v, %v", kind, ev, err)
		}
	}
}

func TestCryptoTradeBars(t *testing.T) {
	const payload = `{"kind":"trade","market":"KRW-BTC","received_at":"2026-11-24T00:03:00Z","raw":{"type":"trade","code":"KRW-BTC","timestamp":%d,"trade_price":%d,"trade_volume":0.1,"stream_type":"REALTIME"}}`
	at := time.Date(2026, 11, 24, 0, 0, 0, 0, time.UTC)
	var input, log, stderr bytes.Buffer
	for i, price := range []int{100000, 101000, 102000} {
		fmt.Fprintf(&input, payload+"\n", at.Add(time.Duration(i)*time.Minute).UnixMilli(), price)
	}
	if code := Run(t.Context(), []string{"-watchlist-fixture", "testdata/watchlist.json"}, &input, &log, &stderr); code != 0 {
		t.Fatalf("exit %d: %s", code, &stderr)
	}
	if !strings.Contains(log.String(), `"market":"upbit","venue":"UPBIT","symbol":"KRW-BTC"`) ||
		!strings.Contains(log.String(), `"limit_price":"101000","quantity":"0.99009900"`) {
		t.Fatalf("decisions = %s", &log)
	}
}

func TestE1MockDoesNotResendUncertainChild(t *testing.T) {
	testMockRun(t, false)
}

func TestE1MockPersistsOutcomeAndPreservesQuantityStep(t *testing.T) {
	testMockRun(t, true)
}

func testMockRun(t *testing.T, definitive bool) {
	t.Helper()
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		calls.Add(1)
		var child exec.Child
		if err := json.NewDecoder(req.Body).Decode(&child); err != nil {
			t.Error(err)
		}
		if req.URL.Path != "/execution-intents/children" || req.Method != http.MethodPost ||
			child.Key != child.IntentID+":1" || req.Header.Get(e1.ConfirmHeader) != child.Key ||
			req.Header.Get(e1.DefaultTokenHeader) != "fixture-token" || child.Price != 70300 || child.Qty != 2 {
			t.Errorf("unexpected E1 request: %+v", child)
		}
		if definitive {
			io.WriteString(w, `{"status":"accepted","broker_order_id":"123","outcome_not_recorded":false}`)
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()
	t.Setenv("STRATRUN_TEST_TOKEN", "fixture-token")
	now := time.Now().UTC()
	mandateData := fixture(t, "../exec/testdata/e1_intent.json")
	mandate, err := exec.ParseIntent(mandateData)
	if err != nil {
		t.Fatal(err)
	}
	mandate.ExpiresAt, mandate.Strategy = now.Add(time.Hour), strategyName
	if definitive {
		mandate.MaxQuantity = 3
	}
	mandateData, err = json.Marshal(mandate)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "mandate.json")
	if err := os.WriteFile(path, mandateData, 0o600); err != nil {
		t.Fatal(err)
	}
	start := now.Truncate(time.Minute).Add(-2 * time.Minute)
	input := strings.NewReplacer(
		"2026-11-24T00:00:00Z", start.Format(time.RFC3339),
		"2026-11-24T00:01:00Z", start.Add(time.Minute).Format(time.RFC3339),
	).Replace(string(fixture(t, "testdata/breakout.jsonl")))
	watchPath := "testdata/watchlist.json"
	if definitive {
		watchPath = filepath.Join(dir, "watch.json")
		watch := strings.NewReplacer(`"budget":"140600"`, `"budget":"281200"`,
			`"quantity_step":"1"`, `"quantity_step":"2"`).Replace(string(fixture(t, "testdata/watchlist.json")))
		if err := os.WriteFile(watchPath, []byte(watch), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	gatewayURL := server.URL
	if os.Getenv("STRATRUN_TEST_ENDPOINT") != "" {
		gatewayURL = strings.Replace(gatewayURL, "127.0.0.1", "localhost.", 1)
	}
	args := []string{"-mode", "mock", "-watchlist-fixture", watchPath,
		"-qty", "10", "-gateway-url", gatewayURL + "/execution-intents/children",
		"-gateway-token-env", "STRATRUN_TEST_TOKEN", "-mandate", path, "-journal-dir", dir}
	var stderr bytes.Buffer
	wantCode := 1
	if definitive {
		wantCode = 0
	}
	if code := Run(t.Context(), args, strings.NewReader(input), io.Discard, &stderr); code != wantCode || (!definitive && !strings.Contains(stderr.String(), "uncertain")) {
		t.Fatalf("first exit %d: %s", code, &stderr)
	}
	reservation := fixture(t, filepath.Join(dir, mandate.IntentID+".json"))
	if !bytes.Contains(reservation, []byte(mandate.IntentID+":1")) {
		t.Fatalf("reservation = %s", reservation)
	}
	if definitive && !bytes.Contains(reservation, []byte(`"status":"accepted"`)) {
		t.Fatalf("outcome missing from reservation: %s", reservation)
	}
	stderr.Reset()
	if code := Run(t.Context(), args, strings.NewReader(""), io.Discard, &stderr); code != wantCode ||
		(!definitive && !strings.Contains(stderr.String(), "requires gateway reconciliation")) {
		t.Fatalf("restart exit %d: %s", code, &stderr)
	}
	if definitive {
		if code := Run(t.Context(), args, strings.NewReader(input), io.Discard, &stderr); code != 0 {
			t.Fatalf("replay exit %d: %s", code, &stderr)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("gateway called %d times", calls.Load())
	}
}

func TestRegistryHTTPAndLiveRefusal(t *testing.T) {
	data := fixture(t, "testdata/watchlist.json")
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		calls.Add(1)
		if req.Method != http.MethodGet || req.Header.Get("Authorization") != "Bearer fixture" {
			t.Error("unexpected registry request")
		}
		w.Write(data)
	}))
	defer server.Close()
	watch, err := loadWatchlist(context.Background(), server.URL, "", "fixture")
	if err != nil || len(watch) != 4 {
		t.Fatalf("watchlist length %d, %v", len(watch), err)
	}
	for _, allow := range [][]string{nil, {"-allow-live"}} {
		var stderr bytes.Buffer
		args := append([]string{"-mode", "live", "-registry-url", server.URL}, allow...)
		if code := Run(t.Context(), args, strings.NewReader(""), io.Discard, &stderr); code == 0 {
			t.Fatal("live allowed")
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("registry called %d times", calls.Load())
	}
}

func fixture(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestRedisFeedKeysAndIdentity(t *testing.T) {
	watch, err := loadWatchlist(t.Context(), "", "testdata/watchlist.json", "")
	if err != nil {
		t.Fatal(err)
	}
	want := "book:kis:005930,minute:kis:BAQ:AAPL,minute:kis:KRX:005930"
	if got := strings.Join(redisStreams(watch), ","); got != want {
		t.Fatalf("streams = %s", got)
	}
	line, _, _ := bytes.Cut(fixture(t, "testdata/breakout.jsonl"), []byte("\n"))
	var values map[string]any
	if err := json.Unmarshal(line, &values); err != nil {
		t.Fatal(err)
	}
	ev, err := decodeRedis("minute:kis:KRX:005930", values)
	if err != nil || ev.bar == nil || ev.bar.Close != "70100" {
		t.Fatalf("Redis event %+v, %v", ev, err)
	}
	if _, err := decodeRedis("minute:kis:KRX:005935", values); err == nil {
		t.Fatal("accepted a row under a different symbol's key")
	}
}
