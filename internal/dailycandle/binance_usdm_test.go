package dailycandle

import (
	"context"
	"encoding/json"
	"errors"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// usdmRunAt is the goldens' run time (gen_usdm_goldens.py NOW): 2026-11-30
// 12:00 UTC, so the 2026-11-30 bar is still in progress.
var usdmRunAt = time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

// usdmGoldenLimit is the goldens' --limit.
const usdmGoldenLimit = 5

type usdmRequest struct {
	Method string            `json:"method"`
	Host   string            `json:"host"`
	Path   string            `json:"path"`
	Query  map[string]string `json:"query"`
}

type usdmRun struct {
	Selected   []string            `json:"selected"`
	Discovered int                 `json:"discovered"`
	Errors     map[string]string   `json:"errors"`
	Bars       map[string][]string `json:"bars"`
	Requests   []usdmRequest       `json:"requests"`
}

type usdmStatement struct {
	SQL    string          `json:"sql"`
	Params json.RawMessage `json:"params"`
}

type usdmNumeric struct {
	Numeric string `json:"numeric"`
	Scale   int    `json:"scale"`
}

type usdmGoldens struct {
	Tradable      map[string]string `json:"tradable"`
	DefaultTop3   usdmRun           `json:"default_top3"`
	DefaultTop200 usdmRun           `json:"default_top200"`
	Explicit      usdmRun           `json:"explicit"`
	Store         struct {
		Submitted  int             `json:"submitted"`
		Statements []usdmStatement `json:"statements"`
	} `json:"store"`
	InProgressMalformedDates []string `json:"in_progress_malformed_dates"`
	Refused                  struct {
		Cases    map[string]json.RawMessage `json:"cases"`
		Outcomes map[string]string          `json:"outcomes"`
	} `json:"refused"`
}

func loadUSDMGoldens(t *testing.T) usdmGoldens {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", "usdm_goldens.json"))
	if err != nil {
		t.Fatal(err)
	}
	var goldens usdmGoldens
	if err := json.Unmarshal(data, &goldens); err != nil {
		t.Fatal(err)
	}
	if len(goldens.Tradable) == 0 || len(goldens.Store.Statements) == 0 {
		t.Fatal("usdm goldens are empty; the comparison would pass vacuously")
	}
	return goldens
}

// usdmServer serves the fixtures exactly as gen_usdm_goldens.py's mock
// transport does, and records every request.
func usdmServer(t *testing.T) (*httptest.Server, func() []usdmRequest) {
	t.Helper()
	klines := map[string]string{
		"BTCUSDT": "usdm_klines_btcusdt.json", "1000PEPEUSDT": "usdm_klines_1000pepeusdt.json",
		"ETHUSDT": "usdm_klines_empty.json", "ADAUSDT": "usdm_klines_empty.json",
		"LINKUSDT": "usdm_klines_empty.json", "DOGEUSDT": "usdm_klines_empty.json",
	}
	var mu sync.Mutex
	var seen []usdmRequest
	serveFile := func(w http.ResponseWriter, name string) {
		data, err := os.ReadFile(filepath.Join("testdata", name))
		if err != nil {
			t.Error(err)
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write(data)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		query := map[string]string{}
		for key, values := range r.URL.Query() {
			query[key] = values[0]
		}
		if r.Header.Get("X-MBX-APIKEY") != "" || r.Header.Get("Authorization") != "" {
			t.Errorf("request carried a credential header: %v", r.Header)
		}
		mu.Lock()
		seen = append(seen, usdmRequest{Method: r.Method, Host: r.Host, Path: r.URL.Path, Query: query})
		mu.Unlock()
		switch r.URL.Path {
		case usdmExchangeInfoPath:
			serveFile(w, "usdm_exchange_info.json")
		case usdmTickerPath:
			serveFile(w, "usdm_ticker_24hr.json")
		case usdmKlinesPath:
			switch symbol := query["symbol"]; symbol {
			case "XRPUSDT":
				w.WriteHeader(http.StatusServiceUnavailable)
				w.Write([]byte(`{"code":-1001,"msg":"Internal error"}`))
			case "SOLUSDT":
				w.Write([]byte(`[[1795651200000,"1.0","1.0","1.0","1.0"]]`))
			default:
				serveFile(w, klines[symbol])
			}
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(server.Close)
	return server, func() []usdmRequest {
		mu.Lock()
		defer mu.Unlock()
		return append([]usdmRequest(nil), seen...)
	}
}

// usdmStore records the seed and insert calls a write run makes.
type usdmStore struct {
	fakeStore
	ids       map[string]int64
	seedLog   [][2]string
	insertLog []usdmInsert
}

type usdmInsert struct {
	bars        []Bar
	instruments map[string]int64
}

func (s *usdmStore) USDMInstrument(_ context.Context, symbol, base string) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.seedErr[symbol]; err != nil {
		return 0, err
	}
	s.seedLog = append(s.seedLog, [2]string{symbol, base})
	return s.ids[symbol], nil
}

func (s *usdmStore) Insert(_ context.Context, _ Market, bars []Bar, instruments map[string]int64) (WriteResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.insertLog = append(s.insertLog, usdmInsert{bars: append([]Bar(nil), bars...), instruments: instruments})
	return WriteResult{Inserted: len(bars)}, nil
}

// collectorClass maps the collector's error names to fillwire's closed
// vocabulary: its HTTP status error is a refused read, a ValueError a
// malformed answer.
var collectorClass = map[string]string{
	"HTTPStatusError":             "fetch_error",
	"ValueError":                  "malformed_response",
	"not_tradable_usdt_perpetual": "not_tradable_usdt_perpetual",
}

// runUSDM runs the lane as the command does: resolve, then the runner.
func runUSDM(t *testing.T, host string, exchange bool, maxSymbols int, explicit []string, store Store) (Summary, []string, map[string]string) {
	t.Helper()
	client := &USDMClient{Host: host, Cutoff: usdmRunAt}
	tradable, selected, err := ResolveUSDM(context.Background(), client, exchange, maxSymbols)
	if err != nil {
		t.Fatal(err)
	}
	selectedSymbols := make([]string, len(selected))
	for index, target := range selected {
		selectedSymbols[index] = target.Symbol
	}
	targets := append([]Target(nil), selected...)
	for _, symbol := range explicit {
		targets = append(targets, Target{Market: MarketBinanceUSDM, Symbol: symbol, Partition: PartitionBinance})
	}
	mode := ModeDry
	if store != nil {
		mode = ModeWrite
	}
	runner, err := NewRunner(Config{Market: MarketBinanceUSDM, Mode: mode, Horizon: usdmGoldenLimit, Store: store,
		USDM: client, USDMTradable: tradable})
	if err != nil {
		t.Fatal(err)
	}
	summary, err := runner.Run(context.Background(), targets)
	if err != nil {
		t.Fatal(err)
	}
	return summary, selectedSymbols, tradable
}

func failures(summary Summary) map[string]string {
	out := map[string]string{}
	for _, failure := range summary.FailedSymbols {
		out[failure.Symbol] = failure.ErrorClass
	}
	return out
}

func checkRequests(t *testing.T, label string, got []usdmRequest, want []usdmRequest) {
	t.Helper()
	allowed := map[string]bool{usdmExchangeInfoPath: true, usdmTickerPath: true, usdmKlinesPath: true}
	for _, request := range got {
		if request.Method != http.MethodGet || !allowed[request.Path] {
			t.Errorf("%s: request %+v outside the GET allowlist", label, request)
		}
	}
	if len(got) != len(want) {
		t.Fatalf("%s: %d requests, the collector made %d", label, len(got), len(want))
	}
	for index := range want {
		if got[index].Path != want[index].Path || len(got[index].Query) != len(want[index].Query) {
			t.Errorf("%s request %d: %+v, collector %+v", label, index, got[index], want[index])
			continue
		}
		for key, value := range want[index].Query {
			if got[index].Query[key] != value {
				t.Errorf("%s request %d: %s=%q, collector %q", label, index, key, got[index].Query[key], value)
			}
		}
	}
}

// TestUSDMUniverseAndBarsMatchTheCollector runs the lane against the fixtures
// and compares, per case, what the hk 7584 collector did with the same
// fixtures: selected symbols in order, requests, failed symbols and kept bar
// dates.
func TestUSDMUniverseAndBarsMatchTheCollector(t *testing.T) {
	goldens := loadUSDMGoldens(t)
	cases := []struct {
		label    string
		golden   usdmRun
		exchange bool
		max      int
		explicit []string
	}{
		{"default_top3", goldens.DefaultTop3, true, 3, nil},
		{"default_top200", goldens.DefaultTop200, true, 200, nil},
		// The collector upper-cases --symbols ("ethusdt"); a fillwire target
		// file is refused unless upper case, so the operator gives it so.
		{"explicit", goldens.Explicit, false, 200, []string{"1000PEPEUSDT", "BTCUSDT", "ETHUSDT", "NOPEUSDT", "OLDUSDT"}},
	}
	for _, c := range cases {
		server, requests := usdmServer(t)
		store := &usdmStore{ids: map[string]int64{}}
		summary, selected, tradable := runUSDM(t, server.URL, c.exchange, c.max, c.explicit, store)

		if len(tradable) != c.golden.Discovered || len(tradable) != len(goldens.Tradable) {
			t.Errorf("%s: %d tradable, collector discovered %d", c.label, len(tradable), c.golden.Discovered)
		}
		for symbol, base := range goldens.Tradable {
			if tradable[symbol] != base {
				t.Errorf("%s: tradable[%s] = %q, collector %q", c.label, symbol, tradable[symbol], base)
			}
		}
		if c.exchange && strings.Join(selected, ",") != strings.Join(c.golden.Selected, ",") {
			t.Errorf("%s: selected %v, collector %v", c.label, selected, c.golden.Selected)
		}
		// Requests: fillwire fetches targets in symbol order (Union), the
		// collector in volume order; compare the kline requests as a set.
		got, want := requests(), c.golden.Requests
		sortRequests(got)
		sortRequests(want)
		checkRequests(t, c.label, got, want)

		wantFailures := map[string]string{}
		for symbol, class := range c.golden.Errors {
			wantFailures[symbol] = collectorClass[class]
		}
		if gotFailures := failures(summary); !equalMaps(gotFailures, wantFailures) {
			t.Errorf("%s: failures %v, collector %v", c.label, gotFailures, wantFailures)
		}
		inserted := map[string][]string{}
		for _, insert := range store.insertLog {
			for _, bar := range insert.bars {
				inserted[bar.Symbol] = append(inserted[bar.Symbol], bar.Date)
			}
		}
		for symbol, dates := range c.golden.Bars {
			if strings.Join(inserted[symbol], ",") != strings.Join(dates, ",") {
				t.Errorf("%s %s: wrote %v, collector %v", c.label, symbol, inserted[symbol], dates)
			}
		}
		for symbol := range inserted {
			if _, ok := c.golden.Bars[symbol]; !ok {
				t.Errorf("%s: wrote %s, which the collector did not", c.label, symbol)
			}
		}
		if summary.Status != map[bool]string{true: "partial", false: "ok"}[len(wantFailures) > 0] {
			t.Errorf("%s: status %s", c.label, summary.Status)
		}
	}
}

func sortRequests(requests []usdmRequest) {
	key := func(r usdmRequest) string { return r.Path + "?" + r.Query["symbol"] }
	for i := 1; i < len(requests); i++ {
		for j := i; j > 0 && key(requests[j]) < key(requests[j-1]); j-- {
			requests[j], requests[j-1] = requests[j-1], requests[j]
		}
	}
}

func equalMaps(left, right map[string]string) bool {
	if len(left) != len(right) {
		return false
	}
	for key, value := range left {
		if right[key] != value {
			return false
		}
	}
	return true
}

var placeholder = regexp.MustCompile(`:(venue|product|symbol|base)\b`)

// collectorSQL turns a recorded collector statement into fillwire's
// placeholders ($1 venue, $2 product, $3 venue_symbol, $4 base_asset).
func collectorSQL(sql string) string {
	numbers := map[string]string{"venue": "$1", "product": "$2", "symbol": "$3", "base": "$4"}
	return placeholder.ReplaceAllStringFunc(sql, func(match string) string { return numbers[match[1:]] })
}

func oneLine(sql string) string { return strings.Join(strings.Fields(sql), " ") }

// pgScale is the display scale PostgreSQL's numeric input keeps for a
// decimal text: digits after the point, less a positive exponent, at least 0.
func pgScale(text string) int {
	mantissa, exponent, _ := strings.Cut(strings.ToLower(text), "e")
	scale := 0
	if _, fraction, ok := strings.Cut(mantissa, "."); ok {
		scale = len(fraction)
	}
	if exponent != "" {
		if power, err := strconv.Atoi(exponent); err == nil {
			scale -= power
		}
	}
	return max(scale, 0)
}

// TestUSDMRowsEqualTheCollectorsWrites compares the rows a write run binds
// with the statements and parameters the collector's store_usdm_daily sent
// for the same fixture: the instrument seed and lookup (SQL text and
// values), and every column of every candle row, numbers by value and by the
// scale PostgreSQL stores. The collector's second statement (the repository's
// change or settlement confirmation, which needs UPDATE) is the only one
// fillwire does not send.
func TestUSDMRowsEqualTheCollectorsWrites(t *testing.T) {
	goldens := loadUSDMGoldens(t)
	server, _ := usdmServer(t)
	store := &usdmStore{ids: map[string]int64{"BTCUSDT": 502, "1000PEPEUSDT": 501}}
	summary, _, _ := runUSDM(t, server.URL, false, 200, []string{"1000PEPEUSDT", "BTCUSDT", "ETHUSDT", "NOPEUSDT", "OLDUSDT"}, store)
	if summary.RowsKept != goldens.Store.Submitted {
		t.Fatalf("kept %d rows, the collector submitted %d", summary.RowsKept, goldens.Store.Submitted)
	}

	var seeds [][2]string
	var batches [][]map[string]json.RawMessage
	for _, statement := range goldens.Store.Statements {
		switch {
		case strings.HasPrefix(statement.SQL, "INSERT INTO public.crypto_instruments"):
			if oneLine(collectorSQL(statement.SQL)) != oneLine(usdmSeedSQL) {
				t.Errorf("seed SQL differs:\ncollector %s\nfillwire  %s", oneLine(collectorSQL(statement.SQL)), oneLine(usdmSeedSQL))
			}
			var params map[string]string
			if err := json.Unmarshal(statement.Params, &params); err != nil {
				t.Fatal(err)
			}
			if params["venue"] != USDMVenue || params["product"] != USDMProduct {
				t.Errorf("seed identity %v", params)
			}
			seeds = append(seeds, [2]string{params["symbol"], params["base"]})
		case strings.HasPrefix(statement.SQL, "SELECT id FROM public.crypto_instruments"):
			if oneLine(collectorSQL(statement.SQL)) != oneLine(usdmInstrumentSQL) {
				t.Errorf("lookup SQL differs:\ncollector %s\nfillwire  %s", oneLine(collectorSQL(statement.SQL)), oneLine(usdmInstrumentSQL))
			}
		case strings.HasPrefix(statement.SQL, "INSERT INTO public.crypto_candles_1d"):
			if !strings.Contains(statement.SQL, "statement_timestamp(), statement_timestamp() ) ON CONFLICT (instrument_id, time) DO NOTHING") {
				t.Errorf("collector insert lost its receipt or conflict rule: %s", statement.SQL)
			}
			var batch []map[string]json.RawMessage
			if err := json.Unmarshal(statement.Params, &batch); err != nil {
				t.Fatal(err)
			}
			batches = append(batches, batch)
		case strings.HasPrefix(statement.SQL, "WITH held AS"):
			// The UPDATE-and-revision statement; insert-only fillwire never sends it.
		default:
			t.Errorf("unexpected collector statement %s", statement.SQL)
		}
	}
	if len(seeds) != len(store.seedLog) {
		t.Fatalf("seeded %v, collector %v", store.seedLog, seeds)
	}
	for index := range seeds {
		if seeds[index] != store.seedLog[index] {
			t.Errorf("seed %d: %v, collector %v", index, store.seedLog[index], seeds[index])
		}
	}
	if len(batches) != len(store.insertLog) {
		t.Fatalf("%d insert batches, collector %d", len(store.insertLog), len(batches))
	}
	plan := writePlans[MarketBinanceUSDM]
	columns := plan.columns()
	compared := 0
	for index, insert := range store.insertLog {
		args, err := plan.args(insert.bars, insert.instruments)
		if err != nil {
			t.Fatal(err)
		}
		batch := batches[index]
		if len(batch) != len(insert.bars) {
			t.Fatalf("batch %d: %d rows, collector %d", index, len(insert.bars), len(batch))
		}
		for row := range batch {
			for column, spec := range columns {
				got := *args[column].([]*string)[row]
				raw := batch[row][spec.name]
				switch spec.kind {
				case "numeric":
					var want usdmNumeric
					if err := json.Unmarshal(raw, &want); err != nil {
						t.Fatalf("%s: %v", spec.name, err)
					}
					gotValue, ok1 := new(big.Rat).SetString(got)
					wantValue, ok2 := new(big.Rat).SetString(want.Numeric)
					if !ok1 || !ok2 || gotValue.Cmp(wantValue) != 0 || pgScale(got) != want.Scale {
						t.Errorf("row %d %s: %q (scale %d), collector %q (scale %d)", row, spec.name, got, pgScale(got), want.Numeric, want.Scale)
					}
				case "timestamptz":
					var want string
					json.Unmarshal(raw, &want)
					gotTime, err1 := time.Parse(time.RFC3339, got)
					wantTime, err2 := time.Parse(time.RFC3339, want)
					if err1 != nil || err2 != nil || !gotTime.Equal(wantTime) {
						t.Errorf("row %d time %q, collector %q", row, got, want)
					}
				default:
					// instrument_id (number), is_closed (bool), source (string):
					// JSON text equals fillwire's text once quotes are dropped.
					if want := strings.Trim(string(raw), `"`); got != want {
						t.Errorf("row %d %s: %q, collector %q", row, spec.name, got, want)
					}
				}
				compared++
			}
		}
	}
	if compared != goldens.Store.Submitted*len(columns) {
		t.Fatalf("compared %d values, want %d", compared, goldens.Store.Submitted*len(columns))
	}
}

func TestUSDMParseRefusesWhatTheCollectorRefuses(t *testing.T) {
	goldens := loadUSDMGoldens(t)
	target := Target{Market: MarketBinanceUSDM, Symbol: "BTCUSDT", Partition: PartitionBinance}
	if len(goldens.Refused.Cases) != len(goldens.Refused.Outcomes) || len(goldens.Refused.Cases) == 0 {
		t.Fatal("refused goldens are incomplete")
	}
	for label, raw := range goldens.Refused.Cases {
		var payload any
		if err := decodeJSON(raw, &payload); err != nil {
			t.Fatal(err)
		}
		_, err := ParseUSDMKlines(target, payload, usdmRunAt, usdmRunAt)
		got := map[bool]string{true: "refused", false: "accepted"}[err != nil]
		if got != goldens.Refused.Outcomes[label] {
			t.Errorf("%s: %s, collector %s", label, got, goldens.Refused.Outcomes[label])
		}
		if err != nil && ErrorClass(err) != "malformed_response" {
			t.Errorf("%s: class %s", label, ErrorClass(err))
		}
	}

	// The in-progress row is dropped before its numbers are read.
	data, err := os.ReadFile(filepath.Join("testdata", "usdm_klines_btcusdt.json"))
	if err != nil {
		t.Fatal(err)
	}
	var rows []any
	if err := decodeJSON(data, &rows); err != nil {
		t.Fatal(err)
	}
	rows[len(rows)-1].([]any)[1] = "not-a-number"
	bars, err := ParseUSDMKlines(target, rows, usdmRunAt, usdmRunAt)
	if err != nil {
		t.Fatal(err)
	}
	var dates []string
	for _, bar := range bars {
		dates = append(dates, bar.Date)
		if bar.Time() != time.Date(bar.Time().Year(), bar.Time().Month(), bar.Time().Day(), 0, 0, 0, 0, time.UTC) {
			t.Fatalf("bar time %v is not 00:00 UTC", bar.Time())
		}
	}
	if strings.Join(dates, ",") != strings.Join(goldens.InProgressMalformedDates, ",") {
		t.Fatalf("kept %v, collector %v", dates, goldens.InProgressMalformedDates)
	}

	// The cutoff is close_time <= now: a day whose last millisecond is the
	// cutoff is closed; one millisecond earlier it is not.
	closeAt := time.Date(2026, 11, 29, 23, 59, 59, 999_000_000, time.UTC)
	for cutoff, want := range map[time.Time]int{closeAt: 4, closeAt.Add(-time.Millisecond): 3} {
		bars, err := ParseUSDMKlines(target, rows, cutoff, cutoff)
		if err != nil || len(bars) != want {
			t.Errorf("cutoff %v: %d bars (%v), want %d", cutoff, len(bars), err, want)
		}
	}
}

func TestUSDMSelectionComparesDecimalsExactly(t *testing.T) {
	tradable := map[string]string{"AAAUSDT": "AAA", "BBBUSDT": "BBB", "CCCUSDT": "CCC"}
	// The collector's own test.
	volumes := map[string]*big.Rat{"BBBUSDT": big.NewRat(5, 1), "CCCUSDT": big.NewRat(9, 1)}
	for top, want := range map[int]string{2: "CCCUSDT,BBBUSDT", 3: "CCCUSDT,BBBUSDT,AAAUSDT"} {
		got, err := SelectUSDMSymbols(tradable, volumes, top)
		if err != nil || strings.Join(got, ",") != want {
			t.Errorf("top %d: %v %v, want %s", top, got, err, want)
		}
	}
	if _, err := SelectUSDMSymbols(tradable, volumes, 0); err == nil {
		t.Fatal("max symbols 0 must be refused")
	}
	for _, refused := range []any{"", "abc", "-1", "NaN", "Infinity", "0x10", "1/3", "1_0", nil, true, "1e9999"} {
		if _, err := exactDecimal(refused); err == nil {
			t.Errorf("exactDecimal(%v) accepted", refused)
		}
	}
	for _, accepted := range []any{"0", "-0", "1.", ".5", "+2", "1e+5", json.Number("12.50")} {
		if _, err := exactDecimal(accepted); err != nil {
			t.Errorf("exactDecimal(%v) refused", accepted)
		}
	}
}

func TestUSDMHostAllowlistIsExact(t *testing.T) {
	for _, host := range []string{USDMHost, USDMHost + "/", "http://127.0.0.1:8080", "http://localhost:1"} {
		if err := ValidateUSDMHost(host); err != nil {
			t.Errorf("%s refused: %v", host, err)
		}
	}
	for _, host := range []string{
		"https://fapi.binance.com", "https://testnet.binancefuture.com", "https://api.binance.com",
		"https://demo-fapi.binance.com.evil.example", "https://x.demo-fapi.binance.com",
		"https://demo-fapi.binance.com:8443", "http://demo-fapi.binance.com", "https://user@demo-fapi.binance.com",
		"https://demo-fapi.binance.com/fapi", "https://demo-fapi.binance.com?x=1", "http://10.0.0.1", "",
	} {
		if err := ValidateUSDMHost(host); !errors.Is(err, ErrUSDMHost) {
			t.Errorf("%q accepted", host)
		}
	}
	client := &USDMClient{Host: "https://fapi.binance.com"}
	if _, err := client.Tradable(context.Background()); !errors.Is(err, ErrUSDMHost) {
		t.Fatalf("a client with another host must not send: %v", err)
	}
}

// TestUSDMSourceHasNoSignedOrOrderPath pins the lane's request surface: the
// one host literal, the three public GET paths, nothing that signs or
// carries a key, and no other Binance REST path or host in the package.
func TestUSDMSourceHasNoSignedOrOrderPath(t *testing.T) {
	source, err := os.ReadFile("binance_usdm.go")
	if err != nil {
		t.Fatal(err)
	}
	text := string(source)
	paths := regexp.MustCompile(`"(/(?:fapi|dapi|api|sapi|papi)/[^"]*)"`).FindAllStringSubmatch(text, -1)
	if len(paths) != 3 {
		t.Fatalf("binance_usdm.go names %d API paths, want the 3 public reads: %v", len(paths), paths)
	}
	for _, path := range paths {
		switch path[1] {
		case usdmExchangeInfoPath, usdmTickerPath, usdmKlinesPath:
		default:
			t.Errorf("path %s is outside the read allowlist", path[1])
		}
	}
	lower := strings.ToLower(text)
	for _, forbidden := range []string{"signature", "x-mbx-apikey", "hmac", "secret", "listenkey", "/order", "methodpost",
		"methodput", "methoddelete", "\"post\"", "\"delete\"", "\"put\""} {
		if strings.Contains(lower, forbidden) {
			t.Errorf("binance_usdm.go contains %q", forbidden)
		}
	}
	if !strings.Contains(text, "getJSON(ctx") {
		t.Fatal("binance_usdm.go no longer reads through getJSON (GET only); the scan would pass vacuously")
	}
	// No other daily-candle source names a Binance host or API path.
	files, _ := filepath.Glob("*.go")
	cmdFiles, _ := filepath.Glob(filepath.Join("..", "dailycandlecmd", "*.go"))
	for _, file := range append(files, cmdFiles...) {
		if strings.HasSuffix(file, "_test.go") || filepath.Base(file) == "binance_usdm.go" {
			continue
		}
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(data), "binance.com") || strings.Contains(string(data), "/fapi/") {
			t.Errorf("%s names a Binance host or path outside binance_usdm.go", file)
		}
	}
}

func TestUSDMRunnerSeedsOnlySymbolsWithBars(t *testing.T) {
	bar := Bar{Market: MarketBinanceUSDM, Symbol: "BTCUSDT", Partition: PartitionBinance, Date: "2026-11-29",
		Open: "1.0", High: "1.0", Low: "1.0", Close: "1.0", Volume: "1.0", Value: "1.0", Source: SourceBinanceUSDMDemoKlines}
	reader := &fakeDaily{rows: map[string][]Bar{"BTCUSDT": {bar}}}
	tradable := map[string]string{"BTCUSDT": "BTC", "ETHUSDT": "ETH", "SOLUSDT": "SOL", "XRPUSDT": "XRP"}
	target := func(symbol string) Target {
		return Target{Market: MarketBinanceUSDM, Symbol: symbol, Partition: PartitionBinance}
	}

	// Write: BTC seeded and written; ETH has no bar (no seed, no failure);
	// NOPE is not tradable.
	store := &usdmStore{ids: map[string]int64{"BTCUSDT": 9}}
	runner, err := NewRunner(Config{Market: MarketBinanceUSDM, Mode: ModeWrite, Horizon: 100, Store: store, USDM: reader, USDMTradable: tradable})
	if err != nil {
		t.Fatal(err)
	}
	summary, err := runner.Run(context.Background(), []Target{target("BTCUSDT"), target("ETHUSDT"), target("NOPEUSDT")})
	if err != nil {
		t.Fatal(err)
	}
	if len(store.seedLog) != 1 || store.seedLog[0] != [2]string{"BTCUSDT", "BTC"} || len(store.insertLog) != 1 ||
		store.insertLog[0].instruments["BTCUSDT"] != 9 {
		t.Fatalf("seeds %v inserts %v", store.seedLog, store.insertLog)
	}
	if got := failures(summary); !equalMaps(got, map[string]string{"NOPEUSDT": "not_tradable_usdt_perpetual"}) || summary.ExitCode() != 3 {
		t.Fatalf("failures %v exit %d", got, summary.ExitCode())
	}

	// A statement error while seeding fails the symbol; a lost connection
	// fails the job.
	reader.rows["SOLUSDT"] = []Bar{bar}
	reader.rows["XRPUSDT"] = []Bar{bar}
	store = &usdmStore{ids: map[string]int64{}}
	store.seedErr = map[string]error{"SOLUSDT": &pgconn.PgError{Code: "42501"}}
	runner, _ = NewRunner(Config{Market: MarketBinanceUSDM, Mode: ModeWrite, Horizon: 100, Store: store, USDM: reader, USDMTradable: tradable})
	summary, err = runner.Run(context.Background(), []Target{target("SOLUSDT")})
	if err != nil || failures(summary)["SOLUSDT"] != "fetch_error" {
		t.Fatalf("seed permission error: %v %v", err, summary.FailedSymbols)
	}
	store.seedErr = map[string]error{"XRPUSDT": &pgconn.PgError{Code: "08006"}}
	if summary, err := runner.Run(context.Background(), []Target{target("XRPUSDT")}); err == nil || summary.Status != "failed" {
		t.Fatalf("a lost connection must fail the job: %v %s", err, summary.Status)
	}

	// Dry: nothing is seeded or written.
	runner, _ = NewRunner(Config{Market: MarketBinanceUSDM, Mode: ModeDry, Horizon: 100, USDM: reader, USDMTradable: tradable})
	if summary, err := runner.Run(context.Background(), []Target{target("BTCUSDT")}); err != nil || summary.RowsKept != 1 || summary.Write != nil {
		t.Fatalf("dry: %+v %v", summary, err)
	}

	// Configuration: the reader, exchangeInfo and the 100-kline bound.
	for name, cfg := range map[string]Config{
		"no reader":   {Market: MarketBinanceUSDM, Mode: ModeDry, USDMTradable: tradable},
		"no tradable": {Market: MarketBinanceUSDM, Mode: ModeDry, USDM: reader},
		"horizon 101": {Market: MarketBinanceUSDM, Mode: ModeDry, Horizon: 101, USDM: reader, USDMTradable: tradable},
	} {
		if _, err := NewRunner(cfg); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if err := (Target{Market: MarketBinanceUSDM, Symbol: "btcusdt", Partition: PartitionBinance}).Validate(); err == nil {
		t.Error("a lower-case symbol must be refused")
	}
	if err := (Target{Market: MarketBinanceUSDM, Symbol: "BTCUSDT", Partition: "upbit_krw"}).Validate(); err == nil {
		t.Error("another partition must be refused")
	}
}

func TestUSDMSessionsAreUTCDays(t *testing.T) {
	sessions := Sessions{Market: MarketBinanceUSDM}
	if err := sessions.Validate(); err != nil {
		t.Fatal(err)
	}
	// The 09:10 KST run (00:10 UTC) expects the UTC day that just closed.
	if got := sessions.ExpectedLastSession(time.Date(2026, 12, 1, 0, 10, 0, 0, time.UTC)); got != "2026-11-30" {
		t.Fatalf("expected last session %s", got)
	}
	if settle, ok := sessions.Settle("2026-11-30"); !ok || !settle.Equal(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("settle %v %v", settle, ok)
	}
	read := writePlans[MarketBinanceUSDM].readSQL()
	if !strings.Contains(read, "ci.venue = 'binance' AND ci.product = 'usdm_futures'") {
		t.Fatalf("compare read is not scoped to Binance USD-M:\n%s", read)
	}
}
