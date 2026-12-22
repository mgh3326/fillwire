package binancebarscmd

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/binancebars"
)

func noEnv(string) string { return "" }

func TestDefaultOffAndArgumentRefusals(t *testing.T) {
	for _, tc := range []struct {
		args []string
		code int
		out  string
	}{
		{[]string{"run"}, 0, "disabled (default off)"},
		{[]string{"run", "-mode", "write"}, 0, "disabled (default off)"},
		{[]string{"run", "-enabled", "-mode", "shadow"}, 2, "needs -out"},
		{[]string{"run", "-enabled", "-mode", "live"}, 2, "-mode must be"},
		{[]string{"run", "-enabled", "-venues", "spot,coinm"}, 2, "unknown venue"},
		{[]string{"run", "-enabled", "-symbols", "BTCBUSD"}, 2, "invalid symbol"},
		{[]string{"run", "-enabled", "-retry", "1s"}, 2, "-retry"},
		{[]string{"run", "-enabled", "-once"}, 2, "flag provided but not defined"},
		{[]string{"run", "-enabled", "-mode", "write"}, ExitConfiguration, "AT_MARKETDATA_WRITER_DSN is not set"},
		{[]string{"run", "-enabled", "-watchlist"}, ExitConfiguration, "is not set"},
		{[]string{"compare", "-shadow", "x"}, 2, "usage"},
		{[]string{"nope"}, 2, "usage"},
	} {
		var stdout, stderr bytes.Buffer
		code := run(tc.args, &stdout, &stderr, noEnv)
		if code != tc.code || !strings.Contains(stdout.String()+stderr.String(), tc.out) {
			t.Errorf("%v: code %d\n%s%s", tc.args, code, stdout.String(), stderr.String())
		}
	}
}

func TestWriteModeNeverPrintsTheDSN(t *testing.T) {
	var stdout, stderr bytes.Buffer
	secret := "postgres://u:hunter2@[::1:bad"
	code := run([]string{"run", "-enabled", "-mode", "write", "-dsn-env", "X"}, &stdout, &stderr,
		func(k string) string {
			if k == "X" {
				return secret
			}
			return ""
		})
	if code != ExitConfiguration || strings.Contains(stdout.String()+stderr.String(), "hunter2") {
		t.Fatalf("code %d output %s%s", code, stdout.String(), stderr.String())
	}
}

func writeShadow(t *testing.T, name string, bars []binancebars.Bar) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := binancebars.NewJSONLSink(f).Write(t.Context(), bars); err != nil {
		t.Fatal(err)
	}
	f.Close()
	return path
}

func recorded(t *testing.T) []binancebars.Bar {
	t.Helper()
	data, err := os.ReadFile("../binancebars/testdata/ws_spot_kline.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	var out []binancebars.Bar
	for _, line := range bytes.Split(bytes.TrimSpace(data), []byte("\n")) {
		b, closed, err := binancebars.ParseStreamFrame(binancebars.Spot, line, map[string]bool{"BTCUSDT": true, "ETHUSDT": true}, time.UnixMilli(1796012340100))
		if err != nil {
			t.Fatal(err)
		}
		if closed {
			out = append(out, b)
		}
	}
	return out
}

func TestCompareAgainstAReferenceFile(t *testing.T) {
	bars := recorded(t)
	fill := writeShadow(t, "fill.jsonl", bars)
	ref := bars[0]
	ref.Source = "binance_rest_1m"
	refPath := writeShadow(t, "ref.jsonl", []binancebars.Bar{ref})
	from := bars[0].OpenTime.Format(time.RFC3339)
	to := bars[0].OpenTime.Add(time.Minute).Format(time.RFC3339)

	var stdout, stderr bytes.Buffer
	scope := []string{"-venues", "spot", "-symbols", "BTCUSDT"}
	code := run(append([]string{"compare", "-shadow", fill, "-ref", refPath, "-from", from, "-to", to}, scope...), &stdout, &stderr, noEnv)
	if code != 0 {
		t.Fatalf("code %d: %s", code, stderr.String())
	}
	var rep compareReport
	if err := json.Unmarshal(stdout.Bytes(), &rep); err != nil {
		t.Fatal(err)
	}
	if !rep.OK || rep.Compared != 1 || len(rep.Series) != 2 || rep.Series[0].Symbol != "BTCUSDT" || rep.Series[0].Matched != 1 || rep.Series[1].OnlyFill != 1 {
		t.Fatalf("report %s", stdout.String())
	}

	// A reference row with a different close fails the run.
	ref.Close = "60340.00000000"
	ref.Low = "60340.00000000"
	refPath = writeShadow(t, "ref2.jsonl", []binancebars.Bar{ref})
	stdout.Reset()
	if code := run(append([]string{"compare", "-shadow", fill, "-ref", refPath, "-day", bars[0].OpenTime.Format(time.DateOnly)}, scope...), &stdout, &stderr, noEnv); code != 1 {
		t.Fatalf("mismatch exit %d: %s", code, stdout.String())
	}
	// A source filter that excludes the reference leaves nothing compared:
	// the run is inconclusive and fails rather than reporting parity.
	stdout.Reset()
	code = run(append([]string{"compare", "-shadow", fill, "-ref", refPath, "-ref-sources", "binance_sdk_ws", "-from", from, "-to", to}, scope...), &stdout, &stderr, noEnv)
	if code != 1 || !strings.Contains(stdout.String(), `"inconclusive": true`) || !strings.Contains(stdout.String(), `"reference_rows": 0`) {
		t.Fatalf("filtered: %d %s", code, stdout.String())
	}
}

// A series the shadow file lacks is still reported (from the reference and
// from the expected watch set), and an empty shadow file never passes.
func TestCompareReportsSeriesMissingFromTheShadowFile(t *testing.T) {
	bars := recorded(t) // spot BTCUSDT and ETHUSDT, same minute
	fill := writeShadow(t, "fill.jsonl", bars[:1])
	refPath := writeShadow(t, "ref.jsonl", bars)
	from := bars[0].OpenTime.Format(time.RFC3339)
	to := bars[0].OpenTime.Add(time.Minute).Format(time.RFC3339)
	var stdout, stderr bytes.Buffer
	code := run([]string{"compare", "-shadow", fill, "-ref", refPath, "-from", from, "-to", to, "-venues", "spot", "-symbols", "SOLUSDT"}, &stdout, &stderr, noEnv)
	var rep compareReport
	// SOLUSDT is expected but has no rows on either side: the run fails.
	if err := json.Unmarshal(stdout.Bytes(), &rep); err != nil || code != 1 || len(rep.MissingRequired) != 1 || rep.MissingRequired[0] != "spot SOLUSDT" {
		t.Fatalf("code %d %v missing %v %s", code, err, rep.MissingRequired, stderr.String())
	}
	got := map[string]binancebars.SeriesReport{}
	for _, s := range rep.Series {
		got[s.Symbol] = s
	}
	if len(rep.Series) != 3 || got["ETHUSDT"].OnlyRef != 1 || got["ETHUSDT"].FillRows != 0 || !got["SOLUSDT"].Inconclusive || rep.Compared != 1 {
		t.Fatalf("report %s", stdout.String())
	}

	empty := writeShadow(t, "empty.jsonl", nil)
	stdout.Reset()
	code = run([]string{"compare", "-shadow", empty, "-ref", refPath, "-from", from, "-to", to}, &stdout, &stderr, noEnv)
	if code != 1 || !strings.Contains(stdout.String(), `"ohlcv_equal": false`) || !strings.Contains(stdout.String(), `"only_reference": 1`) {
		t.Fatalf("empty shadow: %d %s", code, stdout.String())
	}
}

func TestRetryFloorIsCheckedBeforeAnyIO(t *testing.T) {
	out := filepath.Join(t.TempDir(), "s.jsonl")
	var stdout, stderr bytes.Buffer
	code := run([]string{"run", "-enabled", "-mode", "shadow", "-out", out, "-venues", "spot", "-retry", "1s"}, &stdout, &stderr, noEnv)
	if _, err := os.Stat(out); code != 2 || !strings.Contains(stderr.String(), "-retry") || err == nil {
		t.Fatalf("code %d %s (out created: %v)", code, stderr.String(), err == nil)
	}
}

// The binary must not link order, signing, token or execution packages.
func TestBinaryLinksNoOrderPath(t *testing.T) {
	cmd := exec.Command("go", "list", "-deps", "-f", "{{if not .Standard}}{{.ImportPath}}{{end}}", "../../cmd/binance-bars")
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	out, err := cmd.Output()
	if err != nil {
		t.Fatal(err)
	}
	deps := strings.Fields(string(out))
	if len(deps) == 0 {
		t.Fatal("go list returned nothing")
	}
	for _, d := range deps {
		if strings.HasPrefix(d, "github.com/mgh3326/fillwire/internal/") &&
			d != "github.com/mgh3326/fillwire/internal/binancebars" && d != "github.com/mgh3326/fillwire/internal/binancebarscmd" {
			t.Errorf("binance-bars links %s", d)
		}
		if strings.HasPrefix(d, "github.com/mgh3326/fillwire/internal/gokis") {
			t.Errorf("binance-bars links %s", d)
		}
	}
}

// A second writer on the same -out is refused before it reads or cuts the
// tail, so it cannot truncate rows the first writer appended.
func TestShadowOutputHasOneWriter(t *testing.T) {
	out := filepath.Join(t.TempDir(), "s.jsonl")
	if err := os.WriteFile(out, []byte("{\"torn"), 0o644); err != nil {
		t.Fatal(err)
	}
	holder, err := os.OpenFile(out, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer holder.Close()
	if err := syscall.Flock(int(holder.Fd()), syscall.LOCK_EX); err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	code := run([]string{"run", "-enabled", "-mode", "shadow", "-out", out}, &stdout, &stderr, noEnv)
	got, _ := os.ReadFile(out)
	if code != ExitConfiguration || !strings.Contains(stderr.String(), "in use") || string(got) != "{\"torn" {
		t.Fatalf("code %d stderr %s file %q", code, stderr.String(), got)
	}
}

// A shadow series with rows only outside the window is not reported.
func TestCompareIgnoresShadowSeriesOutsideTheWindow(t *testing.T) {
	bars := recorded(t)
	old := bars[1] // ETHUSDT, moved an hour before the window
	old.OpenTime, old.CloseTime = old.OpenTime.Add(-time.Hour), old.CloseTime.Add(-time.Hour)
	fill := writeShadow(t, "fill.jsonl", []binancebars.Bar{bars[0], old})
	ref := writeShadow(t, "ref.jsonl", bars[:1])
	from := bars[0].OpenTime.Format(time.RFC3339)
	to := bars[0].OpenTime.Add(time.Minute).Format(time.RFC3339)
	var stdout, stderr bytes.Buffer
	code := run([]string{"compare", "-shadow", fill, "-ref", ref, "-from", from, "-to", to, "-venues", "spot", "-symbols", "BTCUSDT"}, &stdout, &stderr, noEnv)
	var rep compareReport
	if err := json.Unmarshal(stdout.Bytes(), &rep); err != nil || code != 0 || len(rep.Series) != 1 || rep.Series[0].Symbol != "BTCUSDT" {
		t.Fatalf("code %d %v %s", code, err, stdout.String())
	}
}

// Connection teardown cannot stretch shutdown past its budget: a close that
// stalls (pgx cancelling a stuck INSERT on a silent network) is abandoned
// after poolCloseWait, and the default drain plus that wait stays below a
// 10 s supervisor stop grace (the two high findings on f17cf2b).
func TestConnectionTeardownIsBounded(t *testing.T) {
	stalled := make(chan struct{})
	defer close(stalled)
	start := time.Now()
	if closeBounded(func() { <-stalled }, 100*time.Millisecond) {
		t.Fatal("a stalled close reported as finished")
	}
	if waited := time.Since(start); waited > time.Second {
		t.Fatalf("waited %s for a stalled close", waited)
	}
	if !closeBounded(func() {}, time.Second) {
		t.Fatal("a quick close reported as unfinished")
	}
	src, err := os.ReadFile("main.go")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(src), "defer closeBounded(pool.Close, poolCloseWait)") {
		t.Fatal("the writer's pool is not closed through closeBounded")
	}
	if budget := 8*time.Second + poolCloseWait; budget >= 10*time.Second {
		t.Fatalf("default shutdown budget %s is not below a 10s stop grace", budget)
	}
}

// With both venues expected and a spot-only reference, a matching spot
// minute cannot pass the check for the futures series (the first high
// finding on #81).
func TestCompareFailsWhenAnExpectedVenueHasNoOverlap(t *testing.T) {
	bars := recorded(t)
	fill := writeShadow(t, "fill.jsonl", bars[:1])
	ref := writeShadow(t, "ref.jsonl", bars[:1])
	from := bars[0].OpenTime.Format(time.RFC3339)
	to := bars[0].OpenTime.Add(time.Minute).Format(time.RFC3339)
	var stdout, stderr bytes.Buffer
	code := run([]string{"compare", "-shadow", fill, "-ref", ref, "-from", from, "-to", to, "-symbols", "BTCUSDT"}, &stdout, &stderr, noEnv)
	var rep compareReport
	if err := json.Unmarshal(stdout.Bytes(), &rep); err != nil || code != 1 || rep.OK ||
		len(rep.MissingRequired) != 1 || rep.MissingRequired[0] != "usdm_futures BTCUSDT" {
		t.Fatalf("code %d ok %v missing %v err %v", code, rep.OK, rep.MissingRequired, err)
	}
	// Scoped to spot, the same files pass.
	stdout.Reset()
	if code := run([]string{"compare", "-shadow", fill, "-ref", ref, "-from", from, "-to", to, "-venues", "spot", "-symbols", "BTCUSDT"}, &stdout, &stderr, noEnv); code != 0 {
		t.Fatalf("spot-scoped code %d %s", code, stdout.String())
	}
}

// An existing -out that is not a shadow log is refused and left byte for
// byte as it was (the second high finding on #81).
func TestShadowRefusesAForeignOutputFile(t *testing.T) {
	for name, body := range map[string]string{
		"one json line, no newline": `{"some":"other file"}`,
		"text":                      "hello\nworld\n",
	} {
		out := filepath.Join(t.TempDir(), "s.jsonl")
		if err := os.WriteFile(out, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		var stdout, stderr bytes.Buffer
		code := run([]string{"run", "-enabled", "-mode", "shadow", "-out", out}, &stdout, &stderr, noEnv)
		got, _ := os.ReadFile(out)
		if code != ExitConfiguration || string(got) != body || !strings.Contains(stderr.String(), "not a shadow log") {
			t.Fatalf("%s: code %d file %q stderr %s", name, code, got, stderr.String())
		}
	}
}

// The report prints the window with its nanoseconds; a whole-second window
// keeps the RFC3339 form.
func TestCompareReportPrintsTheWindowWithNanoseconds(t *testing.T) {
	bars := recorded(t)
	fill := writeShadow(t, "fill.jsonl", bars)
	refPath := writeShadow(t, "ref.jsonl", nil)
	start := bars[0].OpenTime
	from := start.Format(time.RFC3339)
	to := start.Add(time.Minute + time.Nanosecond).Format(time.RFC3339Nano)
	scope := []string{"-venues", "spot", "-symbols", "BTCUSDT"}
	var stdout, stderr bytes.Buffer
	run(append([]string{"compare", "-shadow", fill, "-ref", refPath, "-from", from, "-to", to}, scope...), &stdout, &stderr, noEnv)
	var rep compareReport
	if err := json.Unmarshal(stdout.Bytes(), &rep); err != nil {
		t.Fatalf("%v: %s%s", err, stdout.String(), stderr.String())
	}
	if rep.To != to || rep.From != from {
		t.Fatalf("report window %q..%q, want %q..%q", rep.From, rep.To, from, to)
	}

	stdout.Reset()
	whole := start.Add(time.Minute).Format(time.RFC3339)
	run(append([]string{"compare", "-shadow", fill, "-ref", refPath, "-from", from, "-to", whole}, scope...), &stdout, &stderr, noEnv)
	if err := json.Unmarshal(stdout.Bytes(), &rep); err != nil {
		t.Fatal(err)
	}
	if rep.To != whole || rep.From != from {
		t.Fatalf("whole-second report window %q..%q", rep.From, rep.To)
	}
}
