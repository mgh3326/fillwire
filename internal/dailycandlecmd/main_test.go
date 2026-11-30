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

func TestCryptoShadowRunWritesJSONLWithoutTheDatabase(t *testing.T) {
	server := upbitServer(t)
	targets := writeTargets(t, `{"targets":[{"market":"crypto","symbol":"KRW-BTC","partition":"upbit_krw"}]}`)
	out := filepath.Join(t.TempDir(), "crypto.jsonl")
	code, stdout, stderr := run(t, opener(nil), "sync", "-market", "crypto", "-mode", "shadow", "-universe", "none",
		"-targets", targets, "-out", out, "-upbit-host", server.URL)
	if code != 0 {
		t.Fatalf("exit %d stderr %q", code, stderr)
	}
	var summary dailycandle.Summary
	if err := json.Unmarshal([]byte(stdout), &summary); err != nil {
		t.Fatalf("summary %q: %v", stdout, err)
	}
	if summary.Status != "ok" || summary.Mode != dailycandle.ModeShadow || summary.RowsKept == 0 || summary.Write != nil {
		t.Fatalf("summary %+v", summary)
	}
	file, err := os.Open(out)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	parsed, err := dailycandle.ReadShadow(file)
	if err != nil {
		t.Fatal(err)
	}
	run, bars, err := parsed.Run(dailycandle.MarketCrypto, "")
	if err != nil || len(bars) != summary.RowsKept || run.Status != "ok" || len(run.Targets) != 1 || run.Targets[0].Symbol != "KRW-BTC" {
		t.Fatalf("run %+v: %d shadow rows, summary kept %d (%v)", run, len(bars), summary.RowsKept, err)
	}
	today := dailycandle.LastClosedUpbitDay(time.Now())
	for _, bar := range bars {
		if bar.Source != dailycandle.SourceUpbit || bar.Partition != "upbit_krw" || bar.Date > today {
			t.Fatalf("bar %+v", bar)
		}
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

// writeShadow appends runs to one JSONL file, the way repeated scheduled
// sync runs do.
func writeShadow(t *testing.T, runs ...shadowRun) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "kr.jsonl")
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	for _, run := range runs {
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
	}
	return path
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
func TestCompareExitCodes(t *testing.T) {
	path := writeShadow(t, shadowRun{id: "r1", bars: []dailycandle.Bar{krBar}, targets: []dailycandle.Target{samsung}})
	equal := &fakeStore{rows: []dailycandle.StoredBar{storedRow(krBar)}}
	code, stdout, stderr := run(t, opener(equal), "compare", "-market", "kr", "-shadow", path)
	if code != 0 || !strings.Contains(stdout, `"exact_text": 1`) || !strings.Contains(stdout, `"run_id": "r1"`) ||
		!strings.Contains(stdout, `"quality_ok": true`) {
		t.Fatalf("exit %d stdout %s stderr %s", code, stdout, stderr)
	}
	changed := krBar
	changed.Close = "1.6"
	differs := &fakeStore{rows: []dailycandle.StoredBar{storedRow(changed)}}
	if code, stdout, _ := run(t, opener(differs), "compare", "-market", "kr", "-shadow", path); code != 0 || !strings.Contains(stdout, `"value_mismatch": 1`) {
		t.Fatalf("a difference from Python failed the run: exit %d stdout %s", code, stdout)
	}
	if code, _, _ := run(t, opener(equal), "compare", "-market", "us", "-shadow", path); code != exitFailed {
		t.Fatalf("a shadow file without the market's run exit %d", code)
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
	code, stdout, _ := run(t, opener(store), "compare", "-market", "kr", "-shadow", path)
	if code != exitAttention || !strings.Contains(stdout, `"fillwire_missing": 1`) || !strings.Contains(stdout, `"000660"`) {
		t.Fatalf("exit %d stdout %s", code, stdout)
	}
	// Zero bars without a failure (an empty answer) is the same gap.
	path = writeShadow(t, shadowRun{id: "r2", bars: []dailycandle.Bar{krBar}, targets: []dailycandle.Target{samsung, hynix}})
	if code, stdout, _ := run(t, opener(store), "compare", "-market", "kr", "-shadow", path); code != exitAttention || !strings.Contains(stdout, `"fillwire_missing": 1`) {
		t.Fatalf("exit %d stdout %s", code, stdout)
	}
	if code, stdout, _ := run(t, opener(store), "compare", "-market", "kr", "-shadow", path, "-expect-empty", "000660"); code != 0 {
		t.Fatalf("exempt target: exit %d stdout %s", code, stdout)
	}
}

// The default end is the expected last session, not the run's newest bar: a
// run that returned only older bars cannot hide the newest session.
func TestCompareEndsAtTheExpectedSession(t *testing.T) {
	older := krBar
	older.Date = "2026-11-26"
	store := &fakeStore{rows: []dailycandle.StoredBar{storedRow(older), storedRow(krBar)}}
	path := writeShadow(t, shadowRun{id: "r1", bars: []dailycandle.Bar{older}, targets: []dailycandle.Target{samsung}})
	code, stdout, _ := run(t, opener(store), "compare", "-market", "kr", "-shadow", path)
	if code != exitAttention || !strings.Contains(stdout, `"to": "2026-11-27"`) || !strings.Contains(stdout, `"2026-11-27": 1`) {
		t.Fatalf("exit %d stdout %s", code, stdout)
	}
}

// Repeated runs append to one file; compare reads one run only (the newest,
// or -run-id), so an older observation never stands in for the newest.
func TestCompareUsesTheNewestRun(t *testing.T) {
	changed := krBar
	changed.Close = "1.6"
	path := writeShadow(t,
		shadowRun{id: "old", bars: []dailycandle.Bar{krBar}, targets: []dailycandle.Target{samsung}},
		shadowRun{id: "new", bars: []dailycandle.Bar{changed}, targets: []dailycandle.Target{samsung}})
	store := &fakeStore{rows: []dailycandle.StoredBar{storedRow(krBar)}}
	if code, stdout, _ := run(t, opener(store), "compare", "-market", "kr", "-shadow", path); code != 0 ||
		!strings.Contains(stdout, `"run_id": "new"`) || !strings.Contains(stdout, `"value_mismatch": 1`) {
		t.Fatalf("exit %d stdout %s", code, stdout)
	}
	if code, stdout, _ := run(t, opener(store), "compare", "-market", "kr", "-shadow", path, "-run-id", "old"); code != 0 ||
		!strings.Contains(stdout, `"value_mismatch": 0`) {
		t.Fatalf("selected old run exit %d stdout %s", code, stdout)
	}
}

// A run that cannot reach the database still closes with a failed record and
// prints its run id, so a scheduled check never falls back to an older run.
func TestSyncRecordsAFailedRunWhenTheDatabaseIsUnreachable(t *testing.T) {
	out := filepath.Join(t.TempDir(), "crypto.jsonl")
	code, stdout, _ := run(t, opener(nil), "sync", "-market", "crypto", "-mode", "shadow", "-out", out)
	if code != exitFailed {
		t.Fatalf("exit %d", code)
	}
	var summary dailycandle.Summary
	if err := json.Unmarshal([]byte(stdout), &summary); err != nil || summary.RunID == "" || summary.Status != "failed" {
		t.Fatalf("summary %q %v", stdout, err)
	}
	file, err := os.Open(out)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	parsed, err := dailycandle.ReadShadow(file)
	if err != nil {
		t.Fatal(err)
	}
	record, _, err := parsed.Run(dailycandle.MarketCrypto, summary.RunID)
	if err != nil || record.Status != "failed" || record.JobError != "database_unavailable" {
		t.Fatalf("record %+v err %v", record, err)
	}
}

func TestCompareRefusesAnInvertedRange(t *testing.T) {
	path := writeShadow(t, shadowRun{id: "r1", bars: []dailycandle.Bar{krBar}, targets: []dailycandle.Target{samsung}})
	store := &fakeStore{rows: []dailycandle.StoredBar{storedRow(krBar)}}
	code, _, stderr := run(t, opener(store), "compare", "-market", "kr", "-shadow", path, "-from", "2026-11-28", "-to", "2026-11-27")
	if code != exitFailed || !strings.Contains(stderr, "-from is after -to") {
		t.Fatalf("exit %d stderr %s", code, stderr)
	}
	if code, _, _ := run(t, opener(store), "compare", "-market", "kr", "-shadow", path, "-to", "2026-11-26"); code != exitFailed {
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
