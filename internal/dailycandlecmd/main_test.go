package dailycandlecmd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/dailycandle"
)

type fakeStore struct {
	universe    []dailycandle.Target
	instruments map[string]int64
	inserted    []dailycandle.Bar
	rows        []dailycandle.StoredBar
	closed      bool
	seeded      map[string]int
	upbitSeeded map[string]int
}

func (f *fakeStore) Universe(context.Context, dailycandle.Market) ([]dailycandle.Target, error) {
	return f.universe, nil
}
func (f *fakeStore) CryptoInstruments(context.Context, []string) (map[string]int64, error) {
	return f.instruments, nil
}
func (f *fakeStore) Insert(_ context.Context, _ dailycandle.Market, bars []dailycandle.Bar, _ map[string]int64) (dailycandle.WriteResult, error) {
	f.inserted = append(f.inserted, bars...)
	return dailycandle.WriteResult{Inserted: len(bars)}, nil
}

// Rows answers only the queried symbols, as PGStore does, so a test proves
// which targets compare asked for.
func (f *fakeStore) Rows(_ context.Context, _ dailycandle.Market, symbols []string, _, _ string) ([]dailycandle.StoredBar, error) {
	want := map[string]bool{}
	for _, symbol := range symbols {
		want[symbol] = true
	}
	var out []dailycandle.StoredBar
	for _, row := range f.rows {
		if want[row.Symbol] {
			out = append(out, row)
		}
	}
	return out, nil
}
func (f *fakeStore) Close() { f.closed = true }
func (f *fakeStore) USDMInstrument(_ context.Context, symbol, _ string) (int64, error) {
	if f.seeded == nil {
		f.seeded = map[string]int{}
	}
	f.seeded[symbol]++
	return 77, nil
}
func (f *fakeStore) UpbitInstrument(_ context.Context, symbol, _ string) (int64, bool, error) {
	if f.upbitSeeded == nil {
		f.upbitSeeded = map[string]int{}
	}
	f.upbitSeeded[symbol]++
	return 88, true, nil
}

func opener(store dailycandle.Store) storeOpener {
	return func(context.Context, string) (dailycandle.Store, error) {
		if store == nil {
			return nil, errors.New("database must not be opened")
		}
		return store, nil
	}
}

func run(t *testing.T, open storeOpener, args ...string) (int, string, string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	var code int
	switch args[0] {
	case "sync":
		code = runSync(context.Background(), args[1:], &stdout, &stderr, open)
	case "compare":
		code = runCompare(context.Background(), args[1:], &stdout, &stderr, open)
	default:
		code = Run(args, &stdout, &stderr)
	}
	return code, stdout.String(), stderr.String()
}

func TestSyncIsOffByDefault(t *testing.T) {
	code, stdout, _ := run(t, opener(nil), "sync", "-market", "kr")
	if code != 0 || !strings.Contains(stdout, "disabled") {
		t.Fatalf("exit %d stdout %q", code, stdout)
	}
	if code, _, _ := run(t, opener(nil), "bogus"); code != 2 {
		t.Fatalf("unknown subcommand exit %d", code)
	}
	if code, stdout, _ := run(t, opener(nil), "--help"); code != 0 || !strings.Contains(stdout, "usage") {
		t.Fatalf("help exit %d", code)
	}
}

func writeTargets(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "targets.json")
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestSyncRefusesIncompleteConfiguration(t *testing.T) {
	mixed := writeTargets(t, `{"targets":[{"market":"kr","symbol":"005930","partition":"KRX"},{"market":"us","symbol":"AAPL","partition":"NASD"}]}`)
	ntx := writeTargets(t, `{"targets":[{"market":"kr","symbol":"005930","partition":"NTX"}]}`)
	cryptoTargets := writeTargets(t, `{"targets":[{"market":"crypto","symbol":"KRW-BTC","partition":"upbit_krw"}]}`)
	t.Setenv("DAILY_TEST_EMPTY", "")
	for name, args := range map[string][]string{
		"bad market":      {"sync", "-market", "jp", "-mode", "dry"},
		"bad mode":        {"sync", "-market", "kr", "-mode", "live"},
		"shadow no out":   {"sync", "-market", "kr", "-mode", "shadow"},
		"universe none":   {"sync", "-market", "kr", "-mode", "dry", "-universe", "none"},
		"mixed markets":   {"sync", "-market", "kr", "-mode", "dry", "-targets", mixed},
		"NTX target":      {"sync", "-market", "kr", "-mode", "dry", "-targets", ntx},
		"KIS keys unset":  {"sync", "-market", "kr", "-mode", "dry", "-universe", "none", "-targets", writeTargets(t, `{"targets":[{"market":"kr","symbol":"005930","partition":"KRX"}]}`), "-app-key-env", "DAILY_TEST_EMPTY"},
		"cleartext host":  {"sync", "-market", "crypto", "-mode", "dry", "-universe", "none", "-targets", cryptoTargets, "-upbit-host", "http://example.com"},
		"horizon too big": {"sync", "-market", "crypto", "-mode", "dry", "-horizon", "401"},
	} {
		code, _, stderr := run(t, opener(nil), args...)
		if code != ExitConfiguration {
			t.Errorf("%s: exit %d (stderr %q), want %d", name, code, stderr, ExitConfiguration)
		}
	}
}

func upbitServer(t *testing.T) *httptest.Server {
	t.Helper()
	body, err := os.ReadFile(filepath.Join("..", "dailycandle", "testdata", "upbit_days_krw_btc.json"))
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if request.URL.Path != "/v1/candles/days" {
			http.NotFound(w, request)
			return
		}
		_, _ = w.Write(body)
	}))
	t.Cleanup(server.Close)
	return server
}

func readOut(t *testing.T, path string) (dailycandle.RunRecord, []dailycandle.Bar) {
	t.Helper()
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	record, bars, err := dailycandle.ReadRun(file)
	if err != nil {
		t.Fatal(err)
	}
	return record, bars
}

func TestCryptoShadowRunWritesJSONLWithoutTheDatabase(t *testing.T) {
	server := upbitServer(t)
	targets := writeTargets(t, `{"targets":[{"market":"crypto","symbol":"KRW-BTC","partition":"upbit_krw"}]}`)
	dir := t.TempDir()
	code, stdout, stderr := run(t, opener(nil), "sync", "-market", "crypto", "-mode", "shadow", "-universe", "none",
		"-targets", targets, "-out", dir, "-upbit-host", server.URL)
	if code != 0 {
		t.Fatalf("exit %d stderr %q", code, stderr)
	}
	var summary dailycandle.Summary
	if err := json.Unmarshal([]byte(stdout), &summary); err != nil {
		t.Fatalf("summary %q: %v", stdout, err)
	}
	if summary.Status != "ok" || summary.Mode != dailycandle.ModeShadow || summary.RowsKept == 0 || summary.Write != nil ||
		summary.OutFile != filepath.Join(dir, "crypto-"+summary.RunID+".jsonl") {
		t.Fatalf("summary %+v", summary)
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 1 {
		t.Fatalf("output directory holds %d files; want the one published run (no .partial left)", len(entries))
	}
	record, bars := readOut(t, summary.OutFile)
	if len(bars) != summary.RowsKept || record.Status != "ok" || record.RunID != summary.RunID ||
		len(record.Targets) != 1 || record.Targets[0].Symbol != "KRW-BTC" {
		t.Fatalf("run %+v: %d shadow rows, summary kept %d", record, len(bars), summary.RowsKept)
	}
	today := dailycandle.LastClosedUpbitDay(time.Now())
	for _, bar := range bars {
		if bar.Source != dailycandle.SourceUpbit || bar.Partition != "upbit_krw" || bar.Date > today {
			t.Fatalf("bar %+v", bar)
		}
	}
	// A second run publishes its own file; the first is untouched.
	if code, _, _ := run(t, opener(nil), "sync", "-market", "crypto", "-mode", "shadow", "-universe", "none",
		"-targets", targets, "-out", dir, "-upbit-host", server.URL); code != 0 {
		t.Fatalf("second run exit %d", code)
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 2 {
		t.Fatalf("two runs left %d files", len(entries))
	}
	if again, _ := readOut(t, summary.OutFile); again.RunID != summary.RunID {
		t.Fatal("the first run's file changed")
	}
}

func TestCryptoWriteRunUsesTheStore(t *testing.T) {
	server := upbitServer(t)
	store := &fakeStore{
		universe:    []dailycandle.Target{{Market: dailycandle.MarketCrypto, Symbol: "KRW-BTC", Partition: "upbit_krw"}},
		instruments: map[string]int64{"KRW-BTC": 7},
	}
	code, stdout, stderr := run(t, opener(store), "sync", "-market", "crypto", "-mode", "write", "-upbit-host", server.URL)
	if code != 0 || len(store.inserted) == 0 || !store.closed {
		t.Fatalf("exit %d inserted %d closed %v stderr %q", code, len(store.inserted), store.closed, stderr)
	}
	var summary dailycandle.Summary
	if err := json.Unmarshal([]byte(stdout), &summary); err != nil || summary.Write == nil || summary.Write.Inserted != len(store.inserted) {
		t.Fatalf("summary %q %v", stdout, err)
	}
}

func TestSyncFailsWhenTheDatabaseIsUnreachable(t *testing.T) {
	code, _, _ := run(t, opener(nil), "sync", "-market", "crypto", "-mode", "dry")
	if code != exitFailed {
		t.Fatalf("exit %d, want %d", code, exitFailed)
	}
}

var krBar = dailycandle.Bar{Market: dailycandle.MarketKR, Symbol: "005930", Partition: "KRX", Date: "2026-11-27",
	Open: "1.0", High: "2.0", Low: "0.5", Close: "1.5", Volume: "10.0", Value: "15.0", Source: "kis",
	FetchStartedAt: time.Date(2026, 11, 30, 7, 30, 0, 0, time.UTC)}

type shadowRun struct {
	id      string
	bars    []dailycandle.Bar
	targets []dailycandle.Target
	failed  []dailycandle.Failure
	status  string
}

// writeShadow publishes one run's file, as sync -out does.
func writeShadow(t *testing.T, run shadowRun) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "kr-"+run.id+".jsonl")
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	sink := dailycandle.NewJSONLSink(file, run.id)
	if err := sink.WriteBars(run.bars); err != nil {
		t.Fatal(err)
	}
	status := run.status
	if status == "" {
		status = "ok"
	}
	// Monday 2026-11-30 16:30 KST: the expected last session is 11-27.
	if err := sink.WriteRun(dailycandle.RunRecord{Market: dailycandle.MarketKR, Status: status,
		StartedAt: time.Date(2026, 11, 30, 7, 30, 0, 0, time.UTC),
		Targets:   run.targets, FailedSymbols: run.failed}); err != nil || sink.Flush() != nil {
		t.Fatal(err)
	}
	return path
}

// calendarFile is the operator calendar for the KR compare tests.
func calendarFile(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "calendar.json")
	if err := os.WriteFile(path, []byte(`{"kr_closed":[],"us_closed":["2026-11-26"],"us_early_close":{"2026-11-27":"13:00"}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func compareKR(t *testing.T, store dailycandle.Store, path string, extra ...string) (int, string, string) {
	t.Helper()
	return run(t, opener(store), append([]string{"compare", "-market", "kr", "-shadow", path, "-calendar", calendarFile(t)}, extra...)...)
}

var (
	samsung = dailycandle.Target{Market: dailycandle.MarketKR, Symbol: "005930", Partition: "KRX"}
	hynix   = dailycandle.Target{Market: dailycandle.MarketKR, Symbol: "000660", Partition: "KRX"}
)

func storedRow(bar dailycandle.Bar) dailycandle.StoredBar {
	received := time.Date(2026, 11, 30, 7, 31, 0, 0, time.UTC)
	return dailycandle.StoredBar{Bar: bar, IngestedAt: received, FirstReceivedAt: &received}
}

// compare reports quality: a value that differs from the stored (Python) row
// is reported, and the run still passes when fillwire's own coverage is
// complete.
// compare reports quality: a value that differs from the stored (Python) row
// is reported, and the run still passes when fillwire's own coverage is
// complete.
func TestCompareExitCodes(t *testing.T) {
	path := writeShadow(t, shadowRun{id: "r1", bars: []dailycandle.Bar{krBar}, targets: []dailycandle.Target{samsung}})
	equal := &fakeStore{rows: []dailycandle.StoredBar{storedRow(krBar)}}
	code, stdout, stderr := compareKR(t, equal, path)
	if code != 0 || !strings.Contains(stdout, `"exact_text": 1`) || !strings.Contains(stdout, `"run_id": "r1"`) ||
		!strings.Contains(stdout, `"quality_ok": true`) {
		t.Fatalf("exit %d stdout %s stderr %s", code, stdout, stderr)
	}
	changed := krBar
	changed.Close = "1.6"
	differs := &fakeStore{rows: []dailycandle.StoredBar{storedRow(changed)}}
	if code, stdout, _ := compareKR(t, differs, path); code != 0 || !strings.Contains(stdout, `"value_mismatch": 1`) {
		t.Fatalf("a difference from Python failed the run: exit %d stdout %s", code, stdout)
	}
	if code, _, _ := run(t, opener(equal), "compare", "-market", "us", "-shadow", path, "-calendar", calendarFile(t)); code != exitFailed {
		t.Fatalf("another market's run exit %d", code)
	}
}

// compare needs the calendar for KR and US, refuses an unfinished .partial
// file and a file of another run id.
func TestCompareRefusesUnfitInput(t *testing.T) {
	path := writeShadow(t, shadowRun{id: "r1", bars: []dailycandle.Bar{krBar}, targets: []dailycandle.Target{samsung}})
	store := &fakeStore{rows: []dailycandle.StoredBar{storedRow(krBar)}}
	if code, _, stderr := run(t, opener(store), "compare", "-market", "kr", "-shadow", path); code != exitFailed || !strings.Contains(stderr, "calendar") {
		t.Fatalf("no calendar: exit %d %s", code, stderr)
	}
	partial := path + ".partial"
	if err := os.Rename(path, partial); err != nil {
		t.Fatal(err)
	}
	if code, _, stderr := compareKR(t, store, partial); code != exitFailed || !strings.Contains(stderr, ".partial") {
		t.Fatalf(".partial: exit %d %s", code, stderr)
	}
	if err := os.Rename(partial, path); err != nil {
		t.Fatal(err)
	}
	if code, _, _ := compareKR(t, store, path, "-run-id", "other"); code != exitFailed {
		t.Fatalf("run-id mismatch exit %d", code)
	}
	if code, _, _ := compareKR(t, store, path, "-run-id", "r1"); code != 0 {
		t.Fatalf("run-id match exit %d", code)
	}
}

// A target that failed or produced no bar is still looked up, and its missing
// expected bars fail the run unless it is exempted with -expect-empty.
func TestCompareCoversTargetsWithoutBars(t *testing.T) {
	hynixBar := krBar
	hynixBar.Symbol = "000660"
	store := &fakeStore{rows: []dailycandle.StoredBar{storedRow(krBar), storedRow(hynixBar)}}
	path := writeShadow(t, shadowRun{id: "r1", bars: []dailycandle.Bar{krBar}, status: "partial",
		targets: []dailycandle.Target{samsung, hynix}, failed: []dailycandle.Failure{{Symbol: "000660", ErrorClass: "fetch_error"}}})
	code, stdout, _ := compareKR(t, store, path)
	if code != exitAttention || !strings.Contains(stdout, `"fillwire_missing": 1`) || !strings.Contains(stdout, `"000660"`) {
		t.Fatalf("exit %d stdout %s", code, stdout)
	}
	// Zero bars without a failure (an empty answer) is the same gap.
	path = writeShadow(t, shadowRun{id: "r2", bars: []dailycandle.Bar{krBar}, targets: []dailycandle.Target{samsung, hynix}})
	if code, stdout, _ := compareKR(t, store, path); code != exitAttention || !strings.Contains(stdout, `"fillwire_missing": 1`) {
		t.Fatalf("exit %d stdout %s", code, stdout)
	}
	if code, stdout, _ := compareKR(t, store, path, "-expect-empty", "000660"); code != 0 {
		t.Fatalf("exempt target: exit %d stdout %s", code, stdout)
	}
}

// The default end is the expected last session from the calendar, not the
// run's newest bar: a run that returned only older bars cannot hide the
// newest session.
func TestCompareEndsAtTheExpectedSession(t *testing.T) {
	older := krBar
	older.Date = "2026-11-26"
	store := &fakeStore{rows: []dailycandle.StoredBar{storedRow(older), storedRow(krBar)}}
	path := writeShadow(t, shadowRun{id: "r1", bars: []dailycandle.Bar{older}, targets: []dailycandle.Target{samsung}})
	code, stdout, _ := compareKR(t, store, path)
	if code != exitAttention || !strings.Contains(stdout, `"to": "2026-11-27"`) || !strings.Contains(stdout, `"2026-11-27": 1`) {
		t.Fatalf("exit %d stdout %s", code, stdout)
	}
}

// A run that cannot reach the database still publishes its file with a
// failed record and prints its run id and out_file.
func TestSyncRecordsAFailedRunWhenTheDatabaseIsUnreachable(t *testing.T) {
	dir := t.TempDir()
	code, stdout, _ := run(t, opener(nil), "sync", "-market", "crypto", "-mode", "shadow", "-out", dir)
	if code != exitFailed {
		t.Fatalf("exit %d", code)
	}
	var summary dailycandle.Summary
	if err := json.Unmarshal([]byte(stdout), &summary); err != nil || summary.RunID == "" || summary.Status != "failed" || summary.OutFile == "" {
		t.Fatalf("summary %q %v", stdout, err)
	}
	record, _ := readOut(t, summary.OutFile)
	if record.RunID != summary.RunID || record.Status != "failed" || record.JobError != "database_unavailable" {
		t.Fatalf("record %+v", record)
	}
}

func TestSyncNeedsAnOutputDirectory(t *testing.T) {
	file := filepath.Join(t.TempDir(), "not-a-dir.jsonl")
	if err := os.WriteFile(file, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if code, _, stderr := run(t, opener(nil), "sync", "-market", "crypto", "-mode", "shadow", "-out", file); code != ExitConfiguration || !strings.Contains(stderr, "directory") {
		t.Fatalf("exit %d %s", code, stderr)
	}
}

func TestCompareRefusesAnInvertedRange(t *testing.T) {
	path := writeShadow(t, shadowRun{id: "r1", bars: []dailycandle.Bar{krBar}, targets: []dailycandle.Target{samsung}})
	store := &fakeStore{rows: []dailycandle.StoredBar{storedRow(krBar)}}
	code, _, stderr := compareKR(t, store, path, "-from", "2026-11-28", "-to", "2026-11-27")
	if code != exitFailed || !strings.Contains(stderr, "-from is after -to") {
		t.Fatalf("exit %d stderr %s", code, stderr)
	}
	if code, _, _ := compareKR(t, store, path, "-to", "2026-11-26"); code != exitFailed {
		t.Fatalf("a -to before the run's first bar exit %d", code)
	}
}

func TestUnionKeepsTheUniversePartition(t *testing.T) {
	universe := []dailycandle.Target{{Market: dailycandle.MarketUS, Symbol: "AAPL", Partition: "NASD"}}
	extra := []dailycandle.Target{
		{Market: dailycandle.MarketUS, Symbol: "AAPL", Partition: "NYSE"},
		{Market: dailycandle.MarketUS, Symbol: "AAA", Partition: "AMEX"},
	}
	got := Union(universe, extra)
	if len(got) != 2 || got[0].Symbol != "AAA" || got[1].Partition != "NASD" {
		t.Fatalf("union %+v", got)
	}
}

// The Toss origin cannot be configured: the shared Toss bearer token only
// ever goes to openapi.tossinvest.com.
func TestTossHostCannotBeConfigured(t *testing.T) {
	targets := writeTargets(t, `{"targets":[{"market":"us","symbol":"AAPL","partition":"NASD"}]}`)
	code, _, stderr := run(t, opener(nil), "sync", "-market", "us", "-mode", "dry", "-universe", "none", "-targets", targets,
		"-toss-token-source", "gatewayd-fetch", "-toss-host", "https://attacker.example")
	if code != 2 || !strings.Contains(stderr, "toss-host") {
		t.Fatalf("-toss-host accepted: exit %d %s", code, stderr)
	}
}

// The KIS token comes from gatewayd only: the redis token source (whose
// owner fillwire would have to wait on after a rejection) is gone.
func TestKISTokenComesFromGatewaydOnly(t *testing.T) {
	targets := writeTargets(t, `{"targets":[{"market":"kr","symbol":"005930","partition":"KRX"}]}`)
	t.Setenv("DAILY_TEST_KEY", "key")
	t.Setenv("DAILY_TEST_SECRET", "secret")
	base := []string{"sync", "-market", "kr", "-mode", "dry", "-universe", "none", "-targets", targets,
		"-app-key-env", "DAILY_TEST_KEY", "-app-secret-env", "DAILY_TEST_SECRET"}
	if code, _, stderr := run(t, opener(nil), append(base, "-kis-token-source", "redis")...); code != 2 || !strings.Contains(stderr, "kis-token-source") {
		t.Fatalf("-kis-token-source redis accepted: exit %d %s", code, stderr)
	}
	if code, _, stderr := run(t, opener(nil), base...); code != ExitConfiguration || !strings.Contains(stderr, "gatewayd") {
		t.Fatalf("KR without gatewayd: exit %d %s", code, stderr)
	}
}

// usdmServer serves the documented-shape Binance USD-M fixtures: BTCUSDT has
// bars, every other symbol none.
func usdmServer(t *testing.T) (*httptest.Server, *[]string) {
	t.Helper()
	read := func(name string) []byte {
		body, err := os.ReadFile(filepath.Join("..", "dailycandle", "testdata", name))
		if err != nil {
			t.Fatal(err)
		}
		return body
	}
	var seen []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		seen = append(seen, request.Method+" "+request.URL.Path+"?"+request.URL.Query().Get("symbol"))
		switch request.URL.Path {
		case "/fapi/v1/exchangeInfo":
			_, _ = w.Write(read("usdm_exchange_info.json"))
		case "/fapi/v1/ticker/24hr":
			_, _ = w.Write(read("usdm_ticker_24hr.json"))
		case "/fapi/v1/klines":
			if request.URL.Query().Get("symbol") == "BTCUSDT" {
				_, _ = w.Write(read("usdm_klines_btcusdt.json"))
				return
			}
			_, _ = w.Write([]byte("[]"))
		default:
			http.NotFound(w, request)
		}
	}))
	t.Cleanup(server.Close)
	return server, &seen
}

func TestUSDMShadowRunReadsTheExchangeUniverseWithoutTheDatabase(t *testing.T) {
	server, seen := usdmServer(t)
	dir := t.TempDir()
	code, stdout, stderr := run(t, opener(nil), "sync", "-market", "binance-usdm", "-mode", "shadow", "-out", dir,
		"-usdm-host", server.URL, "-max-symbols", "3")
	if code != 0 {
		t.Fatalf("exit %d stderr %q stdout %q", code, stderr, stdout)
	}
	var summary dailycandle.Summary
	if err := json.Unmarshal([]byte(stdout), &summary); err != nil {
		t.Fatal(err)
	}
	if summary.Status != "ok" || summary.TargetsTotal != 3 || summary.RowsKept == 0 ||
		summary.SourceCounts[dailycandle.SourceBinanceUSDMDemoKlines] != summary.RowsKept ||
		summary.OutFile != filepath.Join(dir, "binance-usdm-"+summary.RunID+".jsonl") {
		t.Fatalf("summary %+v", summary)
	}
	record, bars := readOut(t, summary.OutFile)
	if record.Market != dailycandle.MarketBinanceUSDM || len(record.Targets) != 3 || len(bars) != summary.RowsKept {
		t.Fatalf("record %+v, %d bars", record, len(bars))
	}
	lastClosed := time.Now().UTC().AddDate(0, 0, -1).Format("2006-01-02")
	for _, bar := range bars {
		if bar.Symbol != "BTCUSDT" || bar.Partition != dailycandle.PartitionBinance || bar.Date > lastClosed {
			t.Fatalf("bar %+v", bar)
		}
	}
	// exchangeInfo, the ticker, then one kline read per selected symbol;
	// every request a GET.
	want := []string{"GET /fapi/v1/exchangeInfo?", "GET /fapi/v1/ticker/24hr?", "GET /fapi/v1/klines?ADAUSDT",
		"GET /fapi/v1/klines?BTCUSDT", "GET /fapi/v1/klines?XRPUSDT"}
	if strings.Join(*seen, ",") != strings.Join(want, ",") {
		t.Fatalf("requests %v, want %v", *seen, want)
	}
}

func TestUSDMWriteRunSeedsAndInserts(t *testing.T) {
	server, seen := usdmServer(t)
	targets := writeTargets(t, `{"targets":[{"market":"binance-usdm","symbol":"BTCUSDT","partition":"binance"},`+
		`{"market":"binance-usdm","symbol":"NOPEUSDT","partition":"binance"}]}`)
	store := &fakeStore{}
	code, stdout, stderr := run(t, opener(store), "sync", "-market", "binance-usdm", "-mode", "write", "-universe", "none",
		"-targets", targets, "-usdm-host", server.URL)
	if code != exitAttention || store.seeded["BTCUSDT"] != 1 || len(store.seeded) != 1 || len(store.inserted) == 0 || !store.closed {
		t.Fatalf("exit %d seeded %v inserted %d stderr %q", code, store.seeded, len(store.inserted), stderr)
	}
	var summary dailycandle.Summary
	if err := json.Unmarshal([]byte(stdout), &summary); err != nil || summary.FailedCount != 1 ||
		summary.FailedSymbols[0] != (dailycandle.Failure{Symbol: "NOPEUSDT", ErrorClass: "not_tradable_usdt_perpetual"}) {
		t.Fatalf("summary %q %v", stdout, err)
	}
	// -universe none reads exchangeInfo but never the ticker, as --symbols.
	for _, request := range *seen {
		if strings.Contains(request, "ticker") {
			t.Fatalf("requests %v", *seen)
		}
	}
}

func TestUSDMRefusesUnfitConfiguration(t *testing.T) {
	lower := writeTargets(t, `{"targets":[{"market":"binance-usdm","symbol":"btcusdt","partition":"binance"}]}`)
	for name, args := range map[string][]string{
		"db universe":     {"sync", "-market", "binance-usdm", "-mode", "dry", "-universe", "db"},
		"limit over 100":  {"sync", "-market", "binance-usdm", "-mode", "dry", "-horizon", "101"},
		"max symbols 0":   {"sync", "-market", "binance-usdm", "-mode", "dry", "-max-symbols", "0"},
		"production host": {"sync", "-market", "binance-usdm", "-mode", "dry", "-usdm-host", "https://fapi.binance.com"},
		"lookalike host":  {"sync", "-market", "binance-usdm", "-mode", "dry", "-usdm-host", "https://demo-fapi.binance.com.example"},
		"lower-case":      {"sync", "-market", "binance-usdm", "-mode", "dry", "-universe", "none", "-targets", lower},
		"exchange for kr": {"sync", "-market", "kr", "-mode", "dry", "-universe", "exchange"},
	} {
		if code, _, stderr := run(t, opener(nil), args...); code != ExitConfiguration {
			t.Errorf("%s: exit %d (stderr %q), want %d", name, code, stderr, ExitConfiguration)
		}
	}
	// Off by default: no request, exit 0.
	if code, stdout, _ := run(t, opener(nil), "sync", "-market", "binance-usdm"); code != 0 || !strings.Contains(stdout, "disabled") {
		t.Fatalf("default: exit %d %q", code, stdout)
	}
}

func TestUSDMUniverseFailureFailsTheJob(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusTeapot)
	}))
	t.Cleanup(server.Close)
	dir := t.TempDir()
	code, stdout, _ := run(t, opener(nil), "sync", "-market", "binance-usdm", "-mode", "shadow", "-out", dir, "-usdm-host", server.URL)
	var summary dailycandle.Summary
	if code != exitFailed || json.Unmarshal([]byte(stdout), &summary) != nil || summary.Status != "failed" || summary.OutFile == "" {
		t.Fatalf("exit %d summary %q", code, stdout)
	}
}
