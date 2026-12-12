package chartapicmd

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi"
	"github.com/mgh3326/fillwire/internal/chartstore"
)

const token = "test-token-0123456789"

func env(values map[string]string) func(string) string {
	return func(k string) string { return values[k] }
}

func TestServeIsOffByDefault(t *testing.T) {
	var out, errOut bytes.Buffer
	if code := run([]string{"serve"}, &out, &errOut, env(nil)); code != 0 || !strings.Contains(out.String(), "disabled") {
		t.Fatalf("code %d out %q err %q", code, out.String(), errOut.String())
	}
	if code := run(nil, &out, &errOut, env(nil)); code != 2 {
		t.Fatalf("no subcommand: %d", code)
	}
	out.Reset()
	if code := run([]string{"--help"}, &out, &errOut, env(nil)); code != 0 || !strings.Contains(out.String(), "usage") {
		t.Fatalf("help: %d %q", code, out.String())
	}
}

func TestServeRefusesUnsafeConfiguration(t *testing.T) {
	good := map[string]string{defaultTokenEnv: token}
	shadow := filepath.Join(t.TempDir(), "s.jsonl")
	cases := map[string]struct {
		args []string
		env  map[string]string
	}{
		"public listen":         {[]string{"-enabled", "-no-db", "-listen", "0.0.0.0:8793"}, good},
		"no token":              {[]string{"-enabled", "-no-db"}, nil},
		"short token":           {[]string{"-enabled", "-no-db"}, map[string]string{defaultTokenEnv: "short"}},
		"unknown mode":          {[]string{"-enabled", "-no-db", "-write-mode", "upsert"}, good},
		"shadow without file":   {[]string{"-enabled", "-no-db", "-write-mode", "shadow"}, good},
		"file without shadow":   {[]string{"-enabled", "-no-db", "-shadow-out", shadow}, good},
		"write without db":      {[]string{"-enabled", "-no-db", "-write-mode", "write"}, good},
		"minutes outside write": {[]string{"-enabled", "-no-db", "-write-mode", "shadow", "-shadow-out", shadow, "-write-minutes"}, good},
		"no dsn":                {[]string{"-enabled"}, good},
		"plaintext upbit":       {[]string{"-enabled", "-no-db", "-upbit-base-url", "http://api.upbit.com"}, good},
		"plaintext binance":     {[]string{"-enabled", "-no-db", "-binance-base-url", "http://api.binance.com"}, good},
		"zero binance rate":     {[]string{"-enabled", "-no-db", "-binance-rate", "0"}, good},
		"wait over fill":        {[]string{"-enabled", "-no-db", "-max-wait", "30s", "-fill-timeout", "10s"}, good},
		"non-positive rate":     {[]string{"-enabled", "-no-db", "-upbit-rate", "0"}, good},
		"listen without a port": {[]string{"-enabled", "-no-db", "-listen", "127.0.0.1"}, good},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			var out, errOut bytes.Buffer
			if code := run(append([]string{"serve"}, c.args...), &out, &errOut, env(c.env)); code != ExitConfiguration {
				t.Fatalf("code %d, want %d: %s", code, ExitConfiguration, errOut.String())
			}
			if strings.Contains(errOut.String(), token) {
				t.Fatal("the token leaked into the error output")
			}
		})
	}
}

// A dry, database-less service answers from a (fake) Upbit and refuses
// requests without the token.
func TestServeSmokeWithoutDatabase(t *testing.T) {
	upbit := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`[{"market":"KRW-BTC","candle_date_time_utc":"2026-11-28T00:00:00","opening_price":1.0,"high_price":2.0,"low_price":0.5,"trade_price":1.5,"candle_acc_trade_volume":3,"candle_acc_trade_price":4.5}]`))
	}))
	defer upbit.Close()
	o, err := parseServe([]string{"-enabled", "-no-db", "-upbit-base-url", upbit.URL}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	srv, cleanup, err := build(context.Background(), o, env(map[string]string{defaultTokenEnv: token}), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	api := httptest.NewServer(srv.Handler)
	defer api.Close()

	target := api.URL + "/v1/bars?market=crypto&venue=upbit&symbol=KRW-BTC&interval=1d&from=2026-11-27T00:00:00Z&to=2026-11-29T00:00:00Z"
	resp, err := http.Get(target)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("no token: %d", resp.StatusCode)
	}
	req, _ := http.NewRequest(http.MethodGet, target, nil)
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var body struct {
		WriteMode string `json:"write_mode"`
		Fill      struct {
			State string `json:"state"`
		} `json:"fill"`
		Bars []struct {
			Time   string  `json:"time"`
			Status string  `json:"status"`
			Close  *string `json:"close"`
			Source *string `json:"source"`
		} `json:"bars"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	// 11-27 has no bar in a short page (certified no trade); 11-28 is confirmed.
	if resp.StatusCode != http.StatusOK || body.WriteMode != "dry" || body.Fill.State != "ok" || len(body.Bars) != 2 {
		t.Fatalf("%d %+v", resp.StatusCode, body)
	}
	if b := body.Bars[1]; b.Status != "confirmed" || *b.Close != "1.5" || *b.Source != "upbit" {
		t.Fatalf("11-28 = %+v", b)
	}
	if body.Bars[0].Status != "no_trade" {
		t.Fatalf("11-27 = %+v", body.Bars[0])
	}
}

// The built service serves Binance spot next to Upbit, and an unknown Binance
// venue or interval is the existing 404.
func TestServeSmokeBinanceSpot(t *testing.T) {
	var gotQuery string
	binance := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotQuery = r.URL.Path + "?" + r.URL.RawQuery
		_, _ = w.Write([]byte(`[[1796688000000,"47427.88000000","48168.00000000","46191.05000000","47328.08000000","25943.58618000",1796774399999,"1225439298.49591270",4378037,"12658.83701000","598152560.91629380","0"]]`))
	}))
	defer binance.Close()
	o, err := parseServe([]string{"-enabled", "-no-db", "-binance-base-url", binance.URL}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	srv, cleanup, err := build(context.Background(), o, env(map[string]string{defaultTokenEnv: token}), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	api := httptest.NewServer(srv.Handler)
	defer api.Close()
	get := func(query string) (int, string) {
		req, _ := http.NewRequest(http.MethodGet, api.URL+"/v1/bars?"+query, nil)
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(raw)
	}
	code, body := get("market=crypto&venue=binance&symbol=btcusdt&interval=1d&from=2026-12-08T00:00:00Z&to=2026-12-09T00:00:00Z")
	if code != http.StatusOK || !strings.Contains(body, `"symbol":"BTCUSDT"`) || !strings.Contains(body, `"status":"confirmed"`) ||
		!strings.Contains(body, `"source":"binance_rest_1d"`) || !strings.Contains(body, `"close":"47328.08000000"`) {
		t.Fatalf("%d %s", code, body)
	}
	if !strings.HasPrefix(gotQuery, "/api/v3/klines?") || !strings.Contains(gotQuery, "symbol=BTCUSDT") || !strings.Contains(gotQuery, "interval=1d") {
		t.Fatalf("upstream request = %s", gotQuery)
	}
	for _, q := range []string{
		"market=crypto&venue=binance_usdm&symbol=BTCUSDT&interval=1d&from=2026-12-08T00:00:00Z",
		"market=crypto&venue=binance&symbol=BTCUSDT&interval=5m&from=2026-12-08T00:00:00Z",
	} {
		if code, body := get(q); code != http.StatusNotFound || !strings.Contains(body, "unsupported_series") {
			t.Fatalf("%s: %d %s", q, code, body)
		}
	}
}

type mapStore map[chartapi.Series][]chartapi.Bar

func (m mapStore) Read(_ context.Context, s chartapi.Series, r chartapi.Range) (chartapi.StoredRead, error) {
	var out chartapi.StoredRead
	for _, b := range m[s] {
		if r.Contains(b.Time) {
			out.Bars = append(out.Bars, b)
		}
	}
	return out, nil
}

func TestCompareAllGroupsBySeries(t *testing.T) {
	t0 := time.Date(2026, 11, 30, 2, 0, 0, 0, time.UTC)
	minute := chartapi.Series{Market: "crypto", Venue: "upbit", Symbol: "KRW-BTC", Interval: chartapi.Interval1m}
	day := chartapi.Series{Market: "crypto", Venue: "upbit", Symbol: "KRW-BTC", Interval: chartapi.Interval1d}
	row := func(s chartapi.Series, at time.Time, v string) chartstore.ShadowRow {
		return chartstore.ShadowRow{Market: s.Market, Venue: s.Venue, Symbol: s.Symbol, Interval: string(s.Interval), Time: at.Format(time.RFC3339), Open: v, High: v, Low: v, Close: v, Volume: "1", Source: "x", FirstReceivedAt: at.Add(time.Minute).Format(time.RFC3339Nano)}
	}
	store := mapStore{
		minute: {{Time: t0, Open: "1", High: "1", Low: "1", Close: "1", Volume: "1", Source: "upbit_rest_1m", Closed: true}},
		day:    {{Time: t0.Truncate(24 * time.Hour), Open: "9", High: "9", Low: "9", Close: "9", Volume: "1", Source: "upbit", Closed: true}},
	}
	reports, err := compareAll(context.Background(), store, []chartstore.ShadowRow{
		row(minute, t0, "1.0"),
		row(day, t0.Truncate(24*time.Hour), "8"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(reports) != 2 || reports[0].Series != day.Key() || reports[1].Series != minute.Key() {
		t.Fatalf("reports = %+v", reports)
	}
	if reports[0].OK() || !reports[1].OK() {
		t.Fatalf("day differs, minute matches: %+v", reports)
	}
}

// Write mode keeps Upbit 1m dry unless -write-minutes: the Python collector's
// upbit_rest_1m checkpoint cannot advance through minutes another source
// stored first.
func TestWriteModeKeepsUpbitMinutesDryByDefault(t *testing.T) {
	minute := chartapi.Series{Market: "crypto", Venue: "upbit", Symbol: "KRW-BTC", Interval: chartapi.Interval1m}
	day := chartapi.Series{Market: "crypto", Venue: "upbit", Symbol: "KRW-BTC", Interval: chartapi.Interval1d}
	if writes := dbWrites(false); writes(minute) || !writes(day) {
		t.Fatal("default write mode writes day bars only")
	}
	if writes := dbWrites(true); !writes(minute) || !writes(day) {
		t.Fatal("-write-minutes writes both")
	}
	// Binance has no Python 1m checkpoint to protect: both intervals write.
	binanceMinute := chartapi.Series{Market: "crypto", Venue: "binance", Symbol: "BTCUSDT", Interval: chartapi.Interval1m}
	if !dbWrites(false)(binanceMinute) {
		t.Fatal("Binance 1m writes in write mode without -write-minutes")
	}
}
