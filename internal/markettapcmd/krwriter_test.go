package markettapcmd

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/mgh3326/fillwire/internal/kisread"
	"github.com/mgh3326/fillwire/internal/krcandles"
	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/ratebudget"
)

type krFixture struct {
	kis      *httptest.Server
	at       *httptest.Server
	redis    string
	calendar string
	dir      string

	mu       sync.Mutex
	requests []string
	// open is the open price the fake KIS serves; "0" makes every bar one
	// the writer refuses.
	open string
}

// newKRFixture serves a fake KIS domestic minute chart (two closed bars and
// the forming minute, for both J and NX) and a fake auto_trader targets GET.
func newKRFixture(t *testing.T, targetsBody string, frameTimes ...time.Time) *krFixture {
	t.Helper()
	f := &krFixture{dir: t.TempDir(), open: "100"}
	if len(frameTimes) == 0 {
		now := time.Now().In(kst.Zone).Truncate(time.Minute)
		frameTimes = []time.Time{now, now.Add(-2 * time.Minute), now.Add(-3 * time.Minute)}
	}
	f.kis = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.requests = append(f.requests, r.Method+" "+r.Header.Get("tr_id")+" "+r.URL.Query().Get("FID_COND_MRKT_DIV_CODE")+" "+r.URL.Query().Get("FID_INPUT_ISCD"))
		f.mu.Unlock()
		var rows []string
		for i, at := range frameTimes {
			f.mu.Lock()
			open := f.open
			f.mu.Unlock()
			rows = append(rows, fmt.Sprintf(`{"stck_bsop_date":%q,"stck_cntg_hour":%q,"stck_oprc":%q,"stck_hgpr":"101","stck_lwpr":"99","stck_prpr":"100","cntg_vol":"5","acml_tr_pbmn":"%d"}`,
				at.Format("20060102"), at.Format("150405"), open, 3000-i*500))
		}
		fmt.Fprintf(w, `{"rt_cd":"0","output2":[%s]}`, strings.Join(rows, ","))
	}))
	t.Cleanup(f.kis.Close)
	f.at = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("market") != "kr" || r.Header.Get("X-Research-Minutes-Ingest-Token") != "fixture-targets-token" {
			http.Error(w, "denied", http.StatusUnauthorized)
			return
		}
		w.Write([]byte(targetsBody))
	}))
	t.Cleanup(f.at.Close)
	mini := miniredis.RunT(t)
	if err := mini.Set(kisread.AccessTokenLiveKey, fmt.Sprintf(`{"access_token":"fixture-token","expires_at":%d}`, time.Now().Add(time.Hour).Unix())); err != nil {
		t.Fatal(err)
	}
	f.redis = "redis://" + mini.Addr()
	f.calendar = filepath.Join(f.dir, "calendar.json")
	writeFile(t, f.calendar, `{}`)
	t.Setenv("FILLWIRE_TEST_APP_KEY", "fixture-app-key")
	t.Setenv("FILLWIRE_TEST_APP_SECRET", "fixture-app-secret")
	t.Setenv("FILLWIRE_TEST_TARGETS_TOKEN", "fixture-targets-token")
	return f
}

func (f *krFixture) run(t *testing.T, extra ...string) (int, string, string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	code := Run(append([]string{
		"-enabled", "-once", "-calendar", f.calendar,
		"-host", f.kis.URL, "-token-redis", f.redis,
		"-app-key-env", "FILLWIRE_TEST_APP_KEY", "-app-secret-env", "FILLWIRE_TEST_APP_SECRET",
	}, extra...), &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

type shadowRow struct {
	TimeUTC        string  `json:"time_utc"`
	SessionDateKST string  `json:"session_date_kst"`
	Symbol         string  `json:"symbol"`
	Venue          string  `json:"venue"`
	SessionSegment string  `json:"session_segment"`
	Source         string  `json:"source"`
	Volume         string  `json:"volume"`
	Value          *string `json:"value"`
	RetrievedAt    string  `json:"retrieved_at"`
	BatchID        string  `json:"batch_id"`
}

func TestKRWriterShadowFromTargetsURL(t *testing.T) {
	f := newKRFixture(t, `{"market":"kr","targeted_symbols":["005930","000660"],"nxt_eligible":["005930"],"targets_tiers":[],"computed_at":"2026-12-15T00:00:00Z","age_seconds":12.5}`)
	out := filepath.Join(f.dir, "shadow.jsonl")
	code, _, stderr := f.run(t, "-kr-writer", "shadow", "-kr-writer-out", out,
		"-kr-targets-url", f.at.URL+"/trading/api/research-minutes/targets", "-kr-targets-token-env", "FILLWIRE_TEST_TARGETS_TOKEN")
	if code != 0 {
		t.Fatalf("exit %d stderr %q", code, stderr)
	}
	f.mu.Lock()
	requests := slices.Clone(f.requests)
	f.mu.Unlock()
	slices.Sort(requests)
	want := []string{"GET FHKST03010200 J 000660", "GET FHKST03010200 J 005930", "GET FHKST03010200 NX 005930"}
	if !slices.Equal(requests, want) {
		t.Fatalf("requests %q, want %q (NX only for nxt_eligible)", requests, want)
	}
	data, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) != 6 {
		t.Fatalf("%d shadow rows, want 2 closed bars x 3 reads (forming minute dropped):\n%s", len(lines), data)
	}
	batches := map[string]bool{}
	venues := map[string]int{}
	for _, line := range lines {
		var row shadowRow
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			t.Fatal(err)
		}
		batches[row.BatchID] = true
		venues[row.Symbol+"/"+row.Venue]++
		if row.Source != "KIS" || row.RetrievedAt == "" || !strings.HasPrefix(row.BatchID, "fillwire-minutes-kr-") {
			t.Fatalf("row %s", line)
		}
		if row.Venue == "KRX" && strings.HasPrefix(row.SessionSegment, "NXT") || row.Venue == "NTX" && strings.HasPrefix(row.SessionSegment, "KRX") {
			t.Fatalf("venue/session mix: %s", line)
		}
	}
	if len(batches) != 1 || venues["005930/KRX"] != 2 || venues["005930/NTX"] != 2 || venues["000660/KRX"] != 2 {
		t.Fatalf("batches %v venues %v", batches, venues)
	}
	if !strings.Contains(stderr, `\"nxt_source\":\"payload\"`) || !strings.Contains(stderr, `\"would_write\":6`) {
		t.Fatalf("writer report missing: %q", stderr)
	}
	if !strings.Contains(stderr, `\"target_snapshot\":{\"computed_at\":\"2026-12-15T00:00:00Z\"`) || !strings.Contains(stderr, `\"age_seconds\":12.5`) {
		t.Fatalf("the poll report does not carry the targets snapshot: %q", stderr)
	}
}

func TestMarketTapRejectsAnAliasedShadowOutput(t *testing.T) {
	f := newKRFixture(t, `{"market":"kr","targeted_symbols":["005930"],"nxt_eligible":[]}`)
	path := filepath.Join(f.dir, "shadow.jsonl")
	const partial = "{\"incomplete\""
	writeFile(t, path, partial)
	alias := filepath.Join(f.dir, "alias.jsonl")
	if err := os.Symlink(path, alias); err != nil {
		t.Fatal(err)
	}
	code, _, stderr := f.run(t, "-out", path, "-kr-writer", "shadow", "-kr-writer-out", alias,
		"-kr-targets-url", f.at.URL+"/trading/api/research-minutes/targets", "-kr-targets-token-env", "FILLWIRE_TEST_TARGETS_TOKEN")
	if code != ExitConfiguration || !strings.Contains(stderr, "shadow output must be different files") {
		t.Fatalf("exit = %d, stderr = %q, want aliased-output refusal", code, stderr)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != partial {
		t.Fatalf("aliased shadow changed before refusal: %q (%v)", got, err)
	}
}

func TestMarketTapRejectsOutputAliasingAnInputBeforeOpening(t *testing.T) {
	f := newKRFixture(t, `{}`)
	const targetsJSON = `{"targets":[{"market":"kr","symbol":"005930","venue":"KRX"}]}`
	targets := filepath.Join(f.dir, "targets.json")
	writeFile(t, targets, targetsJSON)
	for _, test := range []struct {
		name     string
		makeLink func(string, string) error
		flags    []string
	}{
		{name: "primary output is a symlink", makeLink: os.Symlink, flags: []string{"-out"}},
		{name: "KR shadow is a hard link", makeLink: os.Link, flags: []string{"-kr-writer", "shadow", "-kr-writer-out"}},
		{name: "US shadow is a hard link", makeLink: os.Link, flags: []string{"-db-writer", "shadow", "-db-shadow-out"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			writeFile(t, targets, targetsJSON)
			alias := filepath.Join(t.TempDir(), "alias.jsonl")
			if err := test.makeLink(targets, alias); err != nil {
				t.Fatal(err)
			}
			code, _, stderr := f.run(t, append([]string{"-targets", targets}, append(test.flags, alias)...)...)
			if code != ExitConfiguration || !strings.Contains(stderr, "aliases -targets") {
				t.Errorf("exit = %d, stderr = %q, want input alias refusal", code, stderr)
			}
			if got, err := os.ReadFile(targets); err != nil || string(got) != targetsJSON {
				t.Fatalf("targets changed before refusal: %q (%v)", got, err)
			}
		})
	}
}

func TestMarketTapRejectsTheSameMissingOutputThroughLinkedDirectories(t *testing.T) {
	f := newKRFixture(t, `{"market":"kr","targeted_symbols":["005930"],"nxt_eligible":[]}`)
	path := filepath.Join(f.dir, "shadow.jsonl")
	dirAlias := filepath.Join(t.TempDir(), "dir")
	if err := os.Symlink(f.dir, dirAlias); err != nil {
		t.Fatal(err)
	}
	code, _, stderr := f.run(t, "-out", path, "-kr-writer", "shadow", "-kr-writer-out", filepath.Join(dirAlias, "shadow.jsonl"),
		"-kr-targets-url", f.at.URL+"/trading/api/research-minutes/targets", "-kr-targets-token-env", "FILLWIRE_TEST_TARGETS_TOKEN")
	if code != ExitConfiguration || !strings.Contains(stderr, "shadow output must be different files") {
		t.Errorf("exit = %d, stderr = %q, want aliased-output refusal", code, stderr)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("output was opened before refusal: %v", err)
	}
}

func TestKRWriterShadowNXTPostStartsAt1540(t *testing.T) {
	start := time.Date(2026, 11, 24, 15, 40, 0, 0, kst.Zone)
	f := newKRFixture(t, `{"market":"kr","targeted_symbols":["005930"],"nxt_eligible":["005930"]}`,
		start.Add(20*time.Minute), start.Add(19*time.Minute), start, start.Add(-time.Minute))
	out := filepath.Join(f.dir, "shadow.jsonl")
	code, _, stderr := f.run(t, "-kr-writer", "shadow", "-kr-writer-out", out,
		"-kr-targets-url", f.at.URL, "-kr-targets-token-env", "FILLWIRE_TEST_TARGETS_TOKEN")
	if code != 0 {
		t.Fatalf("exit %d stderr %q", code, stderr)
	}
	data, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	type rowKey struct{ venue, stamp string }
	want := map[rowKey]string{
		{"KRX", "2026-11-24T06:39:00Z"}: "UNKNOWN",
		{"KRX", "2026-11-24T06:40:00Z"}: "UNKNOWN",
		{"KRX", "2026-11-24T06:59:00Z"}: "UNKNOWN",
		{"KRX", "2026-11-24T07:00:00Z"}: "KRX_AFTER",
		{"NTX", "2026-11-24T06:39:00Z"}: "UNKNOWN",
		{"NTX", "2026-11-24T06:40:00Z"}: "NXT_POST",
		{"NTX", "2026-11-24T06:59:00Z"}: "NXT_POST",
		{"NTX", "2026-11-24T07:00:00Z"}: "NXT_POST",
	}
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		var row shadowRow
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			t.Fatal(err)
		}
		key := rowKey{row.Venue, row.TimeUTC}
		if segment := want[key]; row.SessionSegment != segment {
			t.Errorf("%s %s segment = %q, want %q", row.Venue, row.TimeUTC, row.SessionSegment, segment)
		}
		delete(want, key)
	}
	if len(want) > 0 {
		t.Errorf("missing shadow rows: %v", want)
	}
}

func TestKRWriterDryWithStaticTargetsWritesNothing(t *testing.T) {
	f := newKRFixture(t, `{}`)
	targets := filepath.Join(f.dir, "targets.json")
	writeFile(t, targets, `{"targets":[{"market":"kr","symbol":"005930","venue":"KRX"}]}`)
	code, _, stderr := f.run(t, "-kr-writer", "dry", "-targets", targets)
	if code != 0 || !strings.Contains(stderr, `\"would_write\":2`) {
		t.Fatalf("exit %d stderr %q", code, stderr)
	}
	entries, _ := os.ReadDir(f.dir)
	if len(entries) != 2 {
		t.Fatalf("dry run created files: %v", entries)
	}
}

func TestKRWriterWithoutNXTSourceReadsKRXOnly(t *testing.T) {
	f := newKRFixture(t, `{"market":"kr","targeted_symbols":["005930"]}`)
	code, _, stderr := f.run(t, "-kr-writer", "dry",
		"-kr-targets-url", f.at.URL+"/targets", "-kr-targets-token-env", "FILLWIRE_TEST_TARGETS_TOKEN")
	if code != 0 || !strings.Contains(stderr, `\"nxt_source\":\"unavailable\"`) {
		t.Fatalf("exit %d stderr %q", code, stderr)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if !slices.Equal(f.requests, []string{"GET FHKST03010200 J 005930"}) {
		t.Fatalf("requests %q", f.requests)
	}
}

func TestKRWriterTargetsFailureExitsOnce(t *testing.T) {
	f := newKRFixture(t, `{}`)
	t.Setenv("FILLWIRE_TEST_TARGETS_TOKEN", "wrong")
	code, _, stderr := f.run(t, "-kr-writer", "dry",
		"-kr-targets-url", f.at.URL+"/targets", "-kr-targets-token-env", "FILLWIRE_TEST_TARGETS_TOKEN")
	if code != 1 || !strings.Contains(stderr, "status 401") || strings.Contains(stderr, "denied") {
		t.Fatalf("exit %d stderr %q", code, stderr)
	}
}

func TestKRWriterConfigurationRefusals(t *testing.T) {
	dir := t.TempDir()
	calendar := filepath.Join(dir, "calendar.json")
	kr := filepath.Join(dir, "kr.json")
	us := filepath.Join(dir, "us.json")
	ntx := filepath.Join(dir, "ntx.json")
	writeFile(t, calendar, `{}`)
	writeFile(t, kr, `{"targets":[{"market":"kr","symbol":"005930","venue":"KRX"}]}`)
	writeFile(t, us, `{"targets":[{"market":"kr","symbol":"005930","venue":"KRX"},{"market":"us","symbol":"NVDA","venue":"NASD"}]}`)
	writeFile(t, ntx, `{"targets":[{"market":"kr","symbol":"005930","venue":"KRX"},{"market":"kr","symbol":"005930","venue":"NTX"}]}`)
	t.Setenv("FILLWIRE_TEST_EMPTY", "")
	base := []string{"-enabled", "-once", "-calendar", calendar}
	cases := []struct {
		name string
		args []string
		code int
		want string
	}{
		{"unknown mode", []string{"-targets", kr, "-kr-writer", "live"}, 2, "usage"},
		{"kr targets url without writer", []string{"-kr-targets-url", "https://at.example.invalid/t", "-out", filepath.Join(dir, "o")}, 2, "KR writer only"},
		{"both target sources", []string{"-targets", kr, "-kr-targets-url", "https://at.example.invalid/t", "-kr-writer", "dry"}, 2, "usage"},
		{"with the US targets url", []string{"-targets-url", "https://at.example.invalid/t", "-kr-writer", "dry"}, ExitConfiguration, "-db-writer, -targets-url"},
		{"with the US writer", []string{"-targets", kr, "-kr-writer", "dry", "-db-writer", "dry"}, ExitConfiguration, "-db-writer, -targets-url"},
		{"write without dsn", []string{"-targets", kr, "-kr-writer", "write"}, ExitConfiguration, "-kr-writer-dsn-env"},
		{"dsn env unset", []string{"-targets", kr, "-kr-writer", "write", "-kr-writer-dsn-env", "FILLWIRE_TEST_EMPTY"}, ExitConfiguration, "unset"},
		{"shadow without out", []string{"-targets", kr, "-kr-writer", "shadow"}, ExitConfiguration, "-kr-writer-out"},
		{"out without shadow", []string{"-targets", kr, "-kr-writer", "dry", "-kr-writer-out", filepath.Join(dir, "x")}, ExitConfiguration, "only for"},
		{"plaintext remote targets", []string{"-kr-targets-url", "http://at.example.invalid/t", "-kr-writer", "dry"}, ExitConfiguration, "https"},
		{"US target", []string{"-targets", us, "-kr-writer", "dry"}, ExitConfiguration, "KR targets only"},
		{"with US day market", []string{"-targets", kr, "-kr-writer", "dry", "-us-day-market"}, ExitConfiguration, "us-day-market"},
		{"NTX file target without eligibility source", []string{"-targets", ntx, "-kr-writer", "dry"}, ExitConfiguration, "nxt_eligible"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			code := Run(append(slices.Clone(base), tc.args...), &stdout, &stderr)
			if code != tc.code || !strings.Contains(stderr.String(), tc.want) {
				t.Fatalf("exit %d stderr %q, want %d containing %q", code, stderr.String(), tc.code, tc.want)
			}
		})
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 4 {
		t.Fatalf("a refused configuration created files: %v", entries)
	}
}

// With an eligibility source that cannot answer, a file-backed NTX target is
// dropped before any NX request (exercised without a database: pool nil).
func TestStaticNTXTargetsNeedEligibility(t *testing.T) {
	calendar, err := marketminute.LoadCalendar([]byte(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	f := newKRFixture(t, `{}`)
	static := []marketminute.Target{
		{Market: "kr", Symbol: "005930", Venue: "KRX"},
		{Market: "kr", Symbol: "005930", Venue: "NTX"},
	}
	w := &krWriter{sink: krcandles.NewPollerSink(krcandles.DryWriter{}), static: static}
	poller, err := marketminute.NewPoller(marketminute.Config{
		Targets: static, Reader: &marketminute.Client{Host: f.kis.URL, AppKey: "k", AppSecret: "s",
			Token: func(context.Context) (string, error) { return "t", nil }},
		Limiter: mustLimiter(t), Reads: w.sink, Calendar: calendar, Provider: "kis", AccountRef: "live",
	})
	if err != nil {
		t.Fatal(err)
	}
	report, err := w.prepare(context.Background(), poller, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if report == nil || report.NXTSource != "unavailable" || report.Targets != 1 || report.NXT != 0 {
		t.Fatalf("report %+v", report)
	}
	if _, err := poller.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, request := range f.requests {
		if strings.Contains(request, " NX ") {
			t.Fatalf("NX request without eligibility: %q", f.requests)
		}
	}
}

func mustLimiter(t *testing.T) *ratebudget.Limiter {
	t.Helper()
	limiter, err := newLimiter(&options{provider: "kis", accountRef: "live", rate: 100, burst: 100, endpointRate: 100, endpointBurst: 100, researchShare: 1})
	if err != nil {
		t.Fatal(err)
	}
	return limiter
}

// A one-shot run whose reads were all refused (or rolled back) must not exit 0.
func TestKRWriterOnceFailsWhenReadsWereNotWritten(t *testing.T) {
	f := newKRFixture(t, `{}`)
	targets := filepath.Join(f.dir, "targets.json")
	writeFile(t, targets, `{"targets":[{"market":"kr","symbol":"005930","venue":"KRX"}]}`)
	f.mu.Lock()
	f.open = "0"
	f.mu.Unlock()
	code, _, stderr := f.run(t, "-kr-writer", "dry", "-targets", targets)
	if code != 1 || !strings.Contains(stderr, "1 KR reads were not written") || !strings.Contains(stderr, `\"failed_reads\":1`) {
		t.Fatalf("exit %d stderr %q", code, stderr)
	}
	f.mu.Lock()
	f.open = "100"
	f.mu.Unlock()
	if code, _, stderr := f.run(t, "-kr-writer", "dry", "-targets", targets); code != 0 {
		t.Fatalf("clean run: exit %d stderr %q", code, stderr)
	}
}
