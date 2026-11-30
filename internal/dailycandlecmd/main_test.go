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
func (f *fakeStore) Rows(context.Context, dailycandle.Market, []string, string, string) ([]dailycandle.StoredBar, error) {
	return f.rows, nil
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
	bars, err := dailycandle.ReadShadow(file)
	if err != nil || len(bars) != summary.RowsKept {
		t.Fatalf("%d shadow rows, summary kept %d (%v)", len(bars), summary.RowsKept, err)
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

func TestCompareExitCodes(t *testing.T) {
	bar := dailycandle.Bar{Market: dailycandle.MarketKR, Symbol: "005930", Partition: "KRX", Date: "2026-11-27",
		Open: "1.0", High: "2.0", Low: "0.5", Close: "1.5", Volume: "10.0", Value: "15.0", Source: "kis",
		FetchStartedAt: time.Date(2026, 11, 30, 7, 30, 0, 0, time.UTC)}
	path := filepath.Join(t.TempDir(), "kr.jsonl")
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	sink := dailycandle.NewJSONLSink(file)
	if err := sink.WriteBars([]dailycandle.Bar{bar}); err != nil || sink.Flush() != nil {
		t.Fatal(err)
	}
	file.Close()
	received := time.Date(2026, 11, 30, 7, 31, 0, 0, time.UTC)
	equal := &fakeStore{rows: []dailycandle.StoredBar{{Bar: bar, IngestedAt: received, FirstReceivedAt: &received}}}
	code, stdout, stderr := run(t, opener(equal), "compare", "-market", "kr", "-shadow", path)
	if code != 0 || !strings.Contains(stdout, `"exact_text": 1`) {
		t.Fatalf("exit %d stdout %s stderr %s", code, stdout, stderr)
	}
	changed := bar
	changed.Close = "1.6"
	differs := &fakeStore{rows: []dailycandle.StoredBar{{Bar: changed, IngestedAt: received}}}
	if code, _, _ := run(t, opener(differs), "compare", "-market", "kr", "-shadow", path); code != exitAttention {
		t.Fatalf("differing compare exit %d", code)
	}
	if code, _, _ := run(t, opener(equal), "compare", "-market", "us", "-shadow", path); code != exitFailed {
		t.Fatalf("a shadow file without the market's bars exit %d", code)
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
