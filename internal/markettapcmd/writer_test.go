package markettapcmd

import (
	"bytes"
	"encoding/json"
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
		writer.Write([]byte(`{"market":"us","targeted_symbols":["NVDA","BRK.B","ZZZZ"],"errors":[],"computed_at":"2026-12-15T00:00:00Z","age_seconds":12.5}`))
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
	const oldShadow = "{\"time_utc\":\"2001-01-02T00:00:00Z\"}\n"
	writeFile(t, shadow, oldShadow)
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
	assertRotatedRows(t, shadow, oldShadow)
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

func TestWriteModeRequiresDBRoleBeforeConnection(t *testing.T) {
	dir := t.TempDir()
	targets := filepath.Join(dir, "targets.json")
	calendar := filepath.Join(dir, "calendar.json")
	writeFile(t, targets, `{"targets":[{"market":"us","symbol":"NVDA","venue":"NASD"}]}`)
	writeFile(t, calendar, `{}`)
	t.Setenv("FILLWIRE_TEST_INVALID_DSN", "not-a-postgres-dsn")
	for _, role := range []string{"", " \t"} {
		var stdout, stderr bytes.Buffer
		code := Run([]string{"-enabled", "-once", "-calendar", calendar, "-targets", targets,
			"-db-writer", "write", "-db-role", role, "-db-dsn-env", "FILLWIRE_TEST_INVALID_DSN"}, &stdout, &stderr)
		if code != ExitConfiguration || !strings.Contains(stderr.String(), "non-empty -db-role") || strings.Contains(stderr.String(), "DSN variable") {
			t.Fatalf("role=%q exit=%d stderr=%q; wanted role refusal before connection", role, code, stderr.String())
		}
	}
}

func TestCompareAllowsEmptyDBRole(t *testing.T) {
	python := filepath.Join("..", "usminute", "testdata", "python_rows.jsonl")
	var stdout, stderr bytes.Buffer
	code := Run([]string{"compare", "-shadow", python, "-python", python, "-db-role", ""}, &stdout, &stderr)
	if code != 0 || !strings.Contains(stdout.String(), `"ok": true`) {
		t.Fatalf("exit=%d stdout=%q stderr=%q", code, stdout.String(), stderr.String())
	}
}

func TestCompareCommandReportsInconclusiveWindows(t *testing.T) {
	python := filepath.Join("..", "usminute", "testdata", "python_rows.jsonl")
	data, err := os.ReadFile(python)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	shadow := filepath.Join(dir, "shadow.jsonl")
	empty := filepath.Join(dir, "empty.jsonl")
	writeFile(t, shadow, strings.ReplaceAll(string(data), "session-minutes-us-", "fillwire-minutes-us-"))
	writeFile(t, empty, "")
	for name, args := range map[string][]string{
		"window without rows": {"-shadow", shadow, "-python", python, "-from", "2030-01-01T00:00:00Z", "-to", "2030-01-02T00:00:00Z"},
		"one side only":       {"-shadow", shadow, "-python", empty},
	} {
		t.Run(name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			code := Run(append([]string{"compare"}, args...), &stdout, &stderr)
			if code != 3 || !strings.Contains(stdout.String(), `"ok": false`) || !strings.Contains(stdout.String(), `"inconclusive": true`) {
				t.Fatalf("exit=%d stdout=%q stderr=%q", code, stdout.String(), stderr.String())
			}
		})
	}
}

func TestOneShotUSFailureReasonsCarryCounts(t *testing.T) {
	report := marketminute.Report{Errors: []marketminute.TargetError{
		{Market: "us", Symbol: "AAPL"},
		{Market: "us", Symbol: "NVDA"},
		{Market: "kr", Symbol: "005930"},
	}}
	reasons := onceUSFailures(report, 3)
	if len(reasons) != 2 || !strings.Contains(reasons[0], "2건") || !strings.Contains(reasons[1], "3건") {
		t.Fatalf("US one-shot reasons = %q", reasons)
	}
	if reasons := onceUSFailures(marketminute.Report{Errors: []marketminute.TargetError{{Market: "kr"}}}, 0); len(reasons) != 0 {
		t.Fatalf("KR-only error changed the US result: %q", reasons)
	}
	code, droppedReasons := onceUSExit(marketminute.Report{}, 3)
	if code != 1 || len(droppedReasons) != 1 || !strings.Contains(droppedReasons[0], "3건") {
		t.Fatalf("retry-drop exit=%d reasons=%q", code, droppedReasons)
	}
}

func TestOneShotFailedUSReadStillFlushesSuccessfulRows(t *testing.T) {
	label := time.Now().Add(-5 * time.Minute).In(marketminute.Eastern)
	kis := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Query().Get("SYMB") == "AAPL" {
			http.Error(writer, "upstream unavailable", http.StatusServiceUnavailable)
			return
		}
		fmt.Fprintf(writer, `{"rt_cd":"0","output2":[{"xymd":%q,"xhms":%q,"open":"1","high":"1","low":"1","last":"1","evol":"1","eamt":"1"}]}`,
			label.Format("20060102"), label.Format("150405"))
	}))
	t.Cleanup(kis.Close)
	mini := miniredis.RunT(t)
	if err := mini.Set(kisread.AccessTokenLiveKey,
		fmt.Sprintf(`{"access_token":"fixture-token","expires_at":%d}`, time.Now().Add(time.Hour).Unix())); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	calendar, targets, shadow := filepath.Join(dir, "calendar.json"), filepath.Join(dir, "targets.json"), filepath.Join(dir, "shadow.jsonl")
	writeFile(t, calendar, `{}`)
	writeFile(t, targets, `{"targets":[{"market":"us","symbol":"NVDA","venue":"NASD"},{"market":"us","symbol":"AAPL","venue":"NASD"}]}`)
	t.Setenv("FILLWIRE_TEST_APP_KEY", "k")
	t.Setenv("FILLWIRE_TEST_APP_SECRET", "s")
	var stdout, stderr bytes.Buffer
	code := Run([]string{"-enabled", "-once", "-calendar", calendar, "-targets", targets,
		"-db-writer", "shadow", "-db-shadow-out", shadow, "-host", kis.URL,
		"-token-redis", "redis://" + mini.Addr(), "-app-key-env", "FILLWIRE_TEST_APP_KEY", "-app-secret-env", "FILLWIRE_TEST_APP_SECRET"}, &stdout, &stderr)
	file, err := os.Open(shadow)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := usminute.ReadRows(file)
	file.Close()
	if err != nil || code != 1 || len(rows) != 1 || rows[0].Symbol != "NVDA" || !strings.Contains(stderr.String(), "미국 종목 읽기 실패 1건") {
		t.Fatalf("exit=%d rows=%+v err=%v stderr=%q", code, rows, err, stderr.String())
	}
}

func TestOneShotFailedUSReadWithoutWriterKeepsExitCode(t *testing.T) {
	kis := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		http.Error(writer, "upstream unavailable", http.StatusServiceUnavailable)
	}))
	t.Cleanup(kis.Close)
	mini := miniredis.RunT(t)
	if err := mini.Set(kisread.AccessTokenLiveKey,
		fmt.Sprintf(`{"access_token":"fixture-token","expires_at":%d}`, time.Now().Add(time.Hour).Unix())); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	calendar, targets, output := filepath.Join(dir, "calendar.json"), filepath.Join(dir, "targets.json"), filepath.Join(dir, "rows.jsonl")
	writeFile(t, calendar, `{}`)
	writeFile(t, targets, `{"targets":[{"market":"us","symbol":"NVDA","venue":"NASD"}]}`)
	t.Setenv("FILLWIRE_TEST_APP_KEY", "k")
	t.Setenv("FILLWIRE_TEST_APP_SECRET", "s")
	var stdout, stderr bytes.Buffer
	code := Run([]string{"-enabled", "-once", "-calendar", calendar, "-targets", targets, "-out", output,
		"-host", kis.URL, "-token-redis", "redis://" + mini.Addr(),
		"-app-key-env", "FILLWIRE_TEST_APP_KEY", "-app-secret-env", "FILLWIRE_TEST_APP_SECRET"}, &stdout, &stderr)
	if code != 0 || strings.Contains(stderr.String(), "미국 종목 읽기 실패") {
		t.Fatalf("exit=%d stderr=%q", code, stderr.String())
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

func TestCompareFinalJSONLRow(t *testing.T) {
	data, err := os.ReadFile("../usminute/testdata/python_rows.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	shadow := filepath.Join(t.TempDir(), "shadow")
	writeFile(t, shadow, strings.Join(lines[:2], "\n")+"\n")
	prefix := lines[0] + "\n"
	// Replace the close without changing the key or the batch.
	changed := strings.Replace(lines[1], `"close":"`, `"close":"9`, 1)
	closeValue := strings.Split(strings.Split(lines[1], `"close":"`)[1], `"`)[0]
	badType := strings.Replace(lines[1], `"close":"`+closeValue+`"`, `"close":0`, 1)
	for _, tc := range []struct {
		name, suffix   string
		code, tails    int
		mismatch, fifo bool
	}{
		{"complete", changed, 3, 0, true, false},
		{"torn", `{"close":`, 0, 1, false, false},
		{"invalid schema", badType, 1, 0, false, false},
		{"invalid syntax", `{"close":]`, 1, 0, false, false},
		{"terminated corruption", "{\n", 1, 0, false, false},
		{"interior corruption", "{\n" + changed, 1, 0, false, false},
		{"fifo", changed + "\n", 3, 0, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "reference")
			payload := []byte(prefix + tc.suffix)
			var sent chan error
			if tc.fifo {
				if err := syscall.Mkfifo(path, 0o600); err != nil {
					t.Fatal(err)
				}
				sent = make(chan error, 1)
				go func() {
					f, err := os.OpenFile(path, os.O_WRONLY, 0)
					if err == nil {
						_, err = f.Write(payload)
						f.Close()
					}
					sent <- err
				}()
			} else if err := os.WriteFile(path, payload, 0o600); err != nil {
				t.Fatal(err)
			}
			var stdout, stderr bytes.Buffer
			got := Run([]string{"compare", "-shadow", shadow, "-python", path}, &stdout, &stderr)
			if sent != nil {
				if err := <-sent; err != nil {
					t.Fatal(err)
				}
			}
			if got != tc.code {
				t.Fatalf("exit %d, want %d: %s\n%s", got, tc.code, &stderr, &stdout)
			}
			if got == 1 {
				return
			}
			var report usminute.CompareReport
			if err := json.Unmarshal(stdout.Bytes(), &report); err != nil || report.TruncatedTail != tc.tails || report.OK == tc.mismatch {
				t.Fatalf("report: %s, decode: %v", &stdout, err)
			}
		})
	}
}
