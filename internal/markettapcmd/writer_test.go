package markettapcmd

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/mgh3326/fillwire/internal/kisread"
	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/usminute"
)

// One -once poll with the targets read from a fake auto_trader targets API,
// venues from a file, KIS from a fake host and the writer in shadow mode.
func TestShadowWriterPollsTheTargetsAPI(t *testing.T) {
	regularLabel := time.Now().Add(-5 * time.Minute).In(marketminute.Eastern)
	dayLabel := time.Now().Add(-5 * time.Minute).In(kst.Zone)
	var mu sync.Mutex
	var reads []string
	kis := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		query := request.URL.Query()
		mu.Lock()
		reads = append(reads, query.Get("EXCD")+" "+query.Get("SYMB"))
		mu.Unlock()
		if strings.HasPrefix(query.Get("EXCD"), "BA") {
			fmt.Fprintf(writer, `{"rt_cd":"0","output2":[{"kymd":%q,"khms":%q,"open":"2","high":"2","low":"2","last":"2","evol":"3","eamt":"6"}]}`,
				dayLabel.Format("20060102"), dayLabel.Format("150405"))
			return
		}
		fmt.Fprintf(writer, `{"rt_cd":"0","output2":[{"xymd":%q,"xhms":%q,"open":"1","high":"1","low":"1","last":"1","evol":"1","eamt":"1"}]}`,
			regularLabel.Format("20060102"), regularLabel.Format("150405"))
	}))
	t.Cleanup(kis.Close)
	var targetToken, targetMarket string
	at := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		mu.Lock()
		targetToken, targetMarket = request.Header.Get(usminute.DefaultTargetsTokenHeader), request.URL.Query().Get("market")
		mu.Unlock()
		writer.Write([]byte(`{"market":"us","targeted_symbols":["NVDA","BRK.B","ZZZZ"],"errors":[],"backfill":["NVDA"],"computed_at":"2026-12-15T00:00:00Z","age_seconds":12.5}`))
	}))
	t.Cleanup(at.Close)

	mini := miniredis.RunT(t)
	if err := mini.Set(kisread.AccessTokenLiveKey,
		fmt.Sprintf(`{"access_token":"fixture-token","expires_at":%d}`, time.Now().Add(time.Hour).Unix())); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	calendar := filepath.Join(dir, "calendar.json")
	venues := filepath.Join(dir, "venues.json")
	shadow := filepath.Join(dir, "us_candles_1m.jsonl")
	writeFile(t, calendar, fmt.Sprintf(`{"us_day_market":[{"start":%q,"end":%q}]}`,
		time.Now().Add(-time.Hour).Format(time.RFC3339), time.Now().Add(time.Hour).Format(time.RFC3339)))
	writeFile(t, venues, `{"NVDA":"NASD","BRK.B":"NYSE"}`)
	t.Setenv("FILLWIRE_TEST_APP_KEY", "fixture-app-key")
	t.Setenv("FILLWIRE_TEST_APP_SECRET", "fixture-app-secret")
	t.Setenv("FILLWIRE_TEST_TARGETS_TOKEN", "fixture-targets-token")

	var stdout, stderr bytes.Buffer
	code := Run([]string{
		"-enabled", "-once", "-calendar", calendar, "-us-day-market",
		"-targets-url", at.URL + "/trading/api/research-minutes/targets", "-targets-token-env", "FILLWIRE_TEST_TARGETS_TOKEN",
		"-us-venues", venues, "-db-writer", "shadow", "-db-shadow-out", shadow,
		"-host", kis.URL, "-token-redis", "redis://" + mini.Addr(),
		"-app-key-env", "FILLWIRE_TEST_APP_KEY", "-app-secret-env", "FILLWIRE_TEST_APP_SECRET",
	}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit = %d, stderr %q", code, stderr.String())
	}
	mu.Lock()
	slices.Sort(reads)
	if want := []string{"BAQ NVDA", "BAY BRK/B", "NAS NVDA", "NYS BRK/B"}; !slices.Equal(reads, want) {
		t.Fatalf("reads = %q, want %q", reads, want)
	}
	if targetToken != "fixture-targets-token" || targetMarket != "us" {
		t.Fatalf("targets request token=%q market=%q", targetToken, targetMarket)
	}
	mu.Unlock()
	if !strings.Contains(stderr.String(), "ZZZZ") {
		t.Fatalf("an unresolved symbol is not reported: %q", stderr.String())
	}
	file, err := os.Open(shadow)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	rows, err := usminute.ReadRows(file)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]usminute.Row{}
	for _, row := range rows {
		got[row.Venue+" "+row.Symbol] = row
	}
	if len(rows) != 4 || got["KIS_DAY NVDA"].SessionSegment != "US_DAY" || *got["KIS_DAY BRK.B"].Value != "6" ||
		got["NASD NVDA"].Source != "KIS" || got["NYSE BRK.B"].Venue != "NYSE" || !usminute.IsFillwireBatch(got["NASD NVDA"].BatchID) {
		t.Fatalf("rows = %+v", rows)
	}
	if !strings.Contains(stderr.String(), "market-tap us_candles_1m") || !strings.Contains(stderr.String(), `\"shadowed\":4`) {
		t.Fatalf("no writer report: %q", stderr.String())
	}
	if !strings.Contains(stderr.String(), `\"target_snapshot\":{\"computed_at\":\"2026-12-15T00:00:00Z\"`) || !strings.Contains(stderr.String(), `\"age_seconds\":12.5`) {
		t.Fatalf("the poll report does not carry the targets snapshot: %q", stderr.String())
	}
	if strings.Contains(stderr.String(), `\"backfill_pages\"`) {
		t.Fatalf("the live poll still reports promotion recovery: %q", stderr.String())
	}
}

func TestWriterFlagRefusals(t *testing.T) {
	dir := t.TempDir()
	targets := filepath.Join(dir, "targets.json")
	calendar := filepath.Join(dir, "calendar.json")
	writeFile(t, targets, `{"targets":[{"market":"us","symbol":"NVDA","venue":"NASD"}]}`)
	writeFile(t, calendar, `{}`)
	base := []string{"-enabled", "-once", "-calendar", calendar}
	cases := map[string][]string{
		"unknown mode":             {"-targets", targets, "-db-writer", "on"},
		"shadow without file":      {"-targets", targets, "-db-writer", "shadow"},
		"dry with file":            {"-targets", targets, "-db-writer", "dry", "-db-shadow-out", filepath.Join(dir, "x")},
		"both target sources":      {"-targets", targets, "-targets-url", "https://at.example.invalid/t", "-db-writer", "dry"},
		"url without token":        {"-targets-url", "https://at.example.invalid/t", "-us-venues", targets, "-db-writer", "dry"},
		"url without venues":       {"-targets-url", "https://at.example.invalid/t", "-targets-token-env", "X", "-db-writer", "dry"},
		"venues without url":       {"-targets", targets, "-us-venues", targets, "-db-writer", "dry"},
		"no sink":                  {"-targets", targets},
		"two venue sources":        {"-targets-url", "https://at.example.invalid/t", "-targets-token-env", "X", "-us-venues", targets, "-us-venues-db", "-db-writer", "dry"},
		"write without dsn":        {"-targets", targets, "-db-writer", "write", "-db-dsn-env", "FILLWIRE_TEST_UNSET_DSN"},
		"cleartext targets remote": {"-targets-url", "http://at.example.invalid/t", "-targets-token-env", "X", "-us-venues", targets, "-db-writer", "dry"},
	}
	t.Setenv("FILLWIRE_TEST_UNSET_DSN", "")
	t.Setenv("FILLWIRE_TEST_APP_KEY", "k")
	t.Setenv("FILLWIRE_TEST_APP_SECRET", "s")
	for name, extra := range cases {
		var stdout, stderr bytes.Buffer
		args := append(append(slices.Clone(base), extra...), "-token-redis", "redis://127.0.0.1:1",
			"-app-key-env", "FILLWIRE_TEST_APP_KEY", "-app-secret-env", "FILLWIRE_TEST_APP_SECRET")
		if code := Run(args, &stdout, &stderr); code != 2 && code != ExitConfiguration {
			t.Errorf("%s: exit %d, stderr %q", name, code, stderr.String())
		}
	}
}

// compare with -python reads both sides from files: the recorded fixture rows
// agree with themselves, and a changed close makes the exit 3.
func TestCompareCommand(t *testing.T) {
	python := filepath.Join("..", "usminute", "testdata", "python_rows.jsonl")
	data, err := os.ReadFile(python)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	same := filepath.Join(dir, "same.jsonl")
	writeFile(t, same, strings.ReplaceAll(string(data), "session-minutes-us-", "fillwire-minutes-us-"))
	var stdout, stderr bytes.Buffer
	if code := Run([]string{"compare", "-shadow", same, "-python", python}, &stdout, &stderr); code != 0 {
		t.Fatalf("exit %d stderr %q", code, stderr.String())
	}
	var report usminute.CompareReport
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil || !report.OK || len(report.Venues) != 2 {
		t.Fatalf("report %s err %v", stdout.String(), err)
	}
	changed := filepath.Join(dir, "changed.jsonl")
	writeFile(t, changed, strings.Replace(strings.ReplaceAll(string(data), "session-minutes-us-", "fillwire-minutes-us-"), `"close":"229.5"`, `"close":"229.6"`, 1))
	stdout.Reset()
	if code := Run([]string{"compare", "-shadow", changed, "-python", python}, &stdout, &stderr); code != 3 {
		t.Fatalf("exit %d, want 3: %s", code, stdout.String())
	}
	if code := Run([]string{"compare", "-shadow", same}, &stdout, &stderr); code != 2 {
		t.Fatalf("compare without a Python side: exit %d", code)
	}
}

func TestUSCompareReadsCompleteRowsFromPartialShadow(t *testing.T) {
	var complete bytes.Buffer
	start := time.Date(2026, 11, 27, 9, 0, 0, 0, time.UTC)
	encoder := json.NewEncoder(&complete)
	for i := range 10000 {
		at := start.Add(time.Duration(i) * time.Minute)
		if err := encoder.Encode(usminute.Row{
			TimeUTC: at, RetrievedAt: at.Add(time.Minute), SessionDate: at.Format(time.DateOnly),
			Symbol: "AAPL", Venue: "NASD", Source: "KIS", SessionSegment: "US_REGULAR",
			Open: "100", High: "101", Low: "99", Close: "100", Volume: "1",
		}); err != nil {
			t.Fatal(err)
		}
	}
	dir := t.TempDir()
	shadow := filepath.Join(dir, "shadow.jsonl.20261127.partial")
	python := filepath.Join(dir, "reference.jsonl")
	writeFile(t, python, complete.String())
	args := []string{"compare", "-shadow", shadow, "-python", python}
	t.Run("unterminated tail", func(t *testing.T) {
		writeFile(t, shadow, complete.String()+`{"time_utc":`)
		var stdout, stderr bytes.Buffer
		if code := Run(args, &stdout, &stderr); code != 0 {
			t.Fatalf("exit = %d, stderr = %s", code, &stderr)
		}
		var report struct {
			usminute.CompareReport
			TruncatedTail int `json:"truncated_tail"`
		}
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatal(err)
		}
		if report.TruncatedTail != 1 || len(report.Venues) != 1 || report.Venues[0].Fillwire != 10000 || report.Venues[0].Matched != 10000 {
			t.Fatalf("unexpected compare report: %+v", report)
		}
	})
	t.Run("malformed interior line", func(t *testing.T) {
		first, rest, _ := strings.Cut(complete.String(), "\n")
		writeFile(t, shadow, first+"\n{\"time_utc\":\n"+rest)
		var stdout, stderr bytes.Buffer
		if code := Run(args, &stdout, &stderr); code != 1 || !strings.Contains(stderr.String(), "line 2") {
			t.Fatalf("exit = %d, stderr = %s, want read error at line 2", code, &stderr)
		}
	})
}

func TestUSCompareChecksTheLastRowWithoutANewline(t *testing.T) {
	shadow, python := usCompareMismatchRows(t)
	dir := t.TempDir()
	shadowPath := filepath.Join(dir, "shadow.jsonl")
	pythonPath := filepath.Join(dir, "reference.jsonl")
	writeFile(t, shadowPath, shadow)
	writeFile(t, pythonPath, strings.TrimSuffix(python, "\n"))
	var stdout, stderr bytes.Buffer
	code := Run([]string{"compare", "-shadow", shadowPath, "-python", pythonPath}, &stdout, &stderr)
	checkUSLastRowMismatch(t, code, &stdout, &stderr)
}

func TestUSCompareReadsReferenceFromFIFO(t *testing.T) {
	shadow, python := usCompareMismatchRows(t)
	dir := t.TempDir()
	shadowPath := filepath.Join(dir, "shadow.jsonl")
	pythonPath := filepath.Join(dir, "reference.fifo")
	writeFile(t, shadowPath, shadow)
	if err := syscall.Mkfifo(pythonPath, 0o600); err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	producer := make(chan error, 1)
	go func() {
		for {
			file, err := os.OpenFile(pythonPath, os.O_WRONLY|syscall.O_NONBLOCK, 0)
			if err == nil {
				_, err = file.WriteString(python)
				producer <- errors.Join(err, file.Close())
				return
			}
			if !errors.Is(err, syscall.ENXIO) {
				producer <- err
				return
			}
			select {
			case <-stop:
				producer <- err
				return
			case <-time.After(time.Millisecond):
			}
		}
	}()
	var stdout, stderr bytes.Buffer
	code := Run([]string{"compare", "-shadow", shadowPath, "-python", pythonPath}, &stdout, &stderr)
	close(stop)
	producerErr := <-producer
	checkUSLastRowMismatch(t, code, &stdout, &stderr)
	if producerErr != nil {
		t.Fatal(producerErr)
	}
}

func usCompareMismatchRows(t *testing.T) (shadow, python string) {
	t.Helper()
	fixture := filepath.Join("..", "usminute", "testdata", "python_rows.jsonl")
	data, err := os.ReadFile(fixture)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(string(data), "\n")
	shadow = strings.Join(lines[:2], "\n") + "\n"
	second := strings.Replace(lines[1], `"close":"229.5"`, `"close":"229.6"`, 1)
	if second == lines[1] {
		t.Fatal("fixture did not change the final close")
	}
	python = lines[0] + "\n" + second + "\n"
	return shadow, python
}

func checkUSLastRowMismatch(t *testing.T, code int, stdout, stderr *bytes.Buffer) {
	t.Helper()
	if code != 3 {
		t.Fatalf("exit = %d, want 3, stdout=%s stderr=%s", code, stdout, stderr)
	}
	var report usminute.CompareReport
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	if report.OK || len(report.Venues) != 1 || report.Venues[0].Matched != 2 ||
		report.Venues[0].Mismatched != 1 || report.TruncatedTail != 0 {
		t.Fatalf("unexpected report: %s", stdout)
	}
}

func TestOneShotFailsWithUnwrittenRowsOrAFailedRefresh(t *testing.T) {
	if onceFailure(false, 0) != "" {
		t.Fatal("a clean run failed")
	}
	if !strings.Contains(onceFailure(false, 3), "3 rows were not written") || onceFailure(true, 0) == "" {
		t.Fatal("pending rows or a failed refresh exit 0")
	}
}

// A -once run whose targets refresh fails polls nothing and must not exit 0.
func TestOneShotWithAFailedTargetsRefreshExitsNonZero(t *testing.T) {
	at := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		http.Error(writer, "down", http.StatusServiceUnavailable)
	}))
	t.Cleanup(at.Close)
	mini := miniredis.RunT(t)
	dir := t.TempDir()
	calendar := filepath.Join(dir, "calendar.json")
	venues := filepath.Join(dir, "venues.json")
	writeFile(t, calendar, `{}`)
	writeFile(t, venues, `{"NVDA":"NASD"}`)
	t.Setenv("FILLWIRE_TEST_APP_KEY", "k")
	t.Setenv("FILLWIRE_TEST_APP_SECRET", "s")
	t.Setenv("FILLWIRE_TEST_TARGETS_TOKEN", "t")
	var stdout, stderr bytes.Buffer
	code := Run([]string{
		"-enabled", "-once", "-calendar", calendar, "-db-writer", "dry",
		"-targets-url", at.URL, "-targets-token-env", "FILLWIRE_TEST_TARGETS_TOKEN", "-us-venues", venues,
		"-host", "http://127.0.0.1:1", "-token-redis", "redis://" + mini.Addr(),
		"-app-key-env", "FILLWIRE_TEST_APP_KEY", "-app-secret-env", "FILLWIRE_TEST_APP_SECRET",
	}, &stdout, &stderr)
	if code != 1 || !strings.Contains(stderr.String(), "targets refresh failed") {
		t.Fatalf("exit %d stderr %q", code, stderr.String())
	}
}

func TestCompareRefusesAnEmptyWindow(t *testing.T) {
	python := filepath.Join("..", "usminute", "testdata", "python_rows.jsonl")
	var stdout, stderr bytes.Buffer
	code := Run([]string{"compare", "-shadow", python, "-python", python, "-from", "2026-11-30T00:00:00Z", "-to", "2026-11-29T00:00:00Z"}, &stdout, &stderr)
	if code != 2 || stdout.Len() != 0 {
		t.Fatalf("exit %d stdout %q", code, stdout.String())
	}
}
