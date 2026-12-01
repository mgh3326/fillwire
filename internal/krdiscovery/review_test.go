package krdiscovery

// Regression tests for the PR #92 review round 1 findings.

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/ratebudget"
)

// rankRow is one fluctuation row with the fields the parser reads.
func rankRow(symbol string, price, change int) string {
	sign := "2"
	if change < 0 {
		sign, change = "5", -change
	}
	return fmt.Sprintf(`{"stck_shrn_iscd":%q,"hts_kor_isnm":"n","stck_prpr":"%d","prdy_vrss":"%d","prdy_vrss_sign":%q,"prdy_ctrt":"0"}`, symbol, price, change, sign)
}

// scriptedKIS answers each (market, direction, continuation) with a body
// and a tr_cont header the test sets; anything unset is an empty page.
type scriptedKIS struct {
	mu       sync.Mutex
	answers  map[string]string // "J:up", "J:up:N" -> output rows joined
	more     map[string]bool   // key -> answer tr_cont M
	refused  map[string]bool   // key -> rt_cd 1
	requests []string
	delay    time.Duration
}

func (k *scriptedKIS) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	direction := "up"
	if q.Get("FID_RANK_SORT_CLS_CODE") == "3" {
		direction = "down"
	}
	key := q.Get("FID_COND_MRKT_DIV_CODE") + ":" + direction
	if r.Header.Get("tr_cont") == "N" {
		key += ":N"
	}
	k.mu.Lock()
	k.requests = append(k.requests, key)
	body, more, refused, delay := k.answers[key], k.more[key], k.refused[key], k.delay
	k.mu.Unlock()
	if delay > 0 {
		time.Sleep(delay)
	}
	if refused {
		w.Write([]byte(`{"rt_cd":"1","msg_cd":"EGW00000","msg1":"refused"}`))
		return
	}
	if more {
		w.Header().Set("tr_cont", "M")
	} else {
		w.Header().Set("tr_cont", "D")
	}
	fmt.Fprintf(w, `{"rt_cd":"0","msg_cd":"MCA00000","output":[%s]}`, body)
}

func (k *scriptedKIS) set(f func(k *scriptedKIS)) {
	k.mu.Lock()
	defer k.mu.Unlock()
	f(k)
}

func scriptedRunner(t *testing.T, server *httptest.Server, now *time.Time, records *failingWriter, state string) *Runner {
	t.Helper()
	limiter, err := ratebudget.New(ratebudget.Config{
		Providers: []ratebudget.Provider{{
			Name: "kis", AccountRef: "live", Limit: ratebudget.Limit{Rate: 1000, Burst: 1000},
			Endpoints: []ratebudget.Endpoint{{Name: RankEndpoint, Limit: ratebudget.Limit{Rate: 1000, Burst: 1000}}},
		}},
		ResearchShare: 1,
		Clock:         testClock{now},
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg := RunnerConfig{
		Fetcher:   &RankClient{Token: func(context.Context) (string, error) { return "t", nil }, AppKey: "k", AppSecret: "s", Host: server.URL},
		Limiter:   limiter,
		Key:       ratebudget.Key{Provider: "kis", AccountRef: "live", Endpoint: RankEndpoint},
		Bands:     []Band{{}},
		Rule:      Config{Threshold: 3, QuietAfter: 30 * time.Minute},
		StatePath: state,
		Now:       func() time.Time { return *now },
		Sleep:     func(_ context.Context, d time.Duration) error { *now = now.Add(d); return nil },
	}
	if records != nil {
		cfg.Records = records
	}
	runner, err := NewRunner(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return runner
}

type failingWriter struct {
	mu   sync.Mutex
	fail bool
	data strings.Builder
}

func (w *failingWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.fail {
		return 0, errors.New("disk full")
	}
	return w.data.Write(p)
}

func activeSymbols(r *Runner) string {
	var out []string
	for _, p := range r.Active() {
		out = append(out, p.Symbol)
	}
	return strings.Join(out, ",")
}

// r4747963019: 51,550 against 50,050 is +2.997%; it must not count as +3%.
func TestChangeIsComparedUnrounded(t *testing.T) {
	movers, _ := ParseRows(Surface{Venue: VenueKRX, Direction: Up}, []map[string]any{
		{"stck_shrn_iscd": "005930", "stck_prpr": "51550", "prdy_vrss": "1500", "prdy_vrss_sign": "2"},
	})
	if len(movers) != 1 || movers[0].ChangePrev >= 3 {
		t.Fatalf("change %v counts as a 3%% crossing", movers[0].ChangePrev)
	}
}

// r4747962989: a continuation page (tr_cont M) is read, and a mover on it
// is promoted.
func TestRunnerReadsContinuationPages(t *testing.T) {
	kis := &scriptedKIS{
		answers: map[string]string{"J:up": rankRow("005930", 10100, 100), "J:up:N": rankRow("454910", 88400, 4300)},
		more:    map[string]bool{"J:up": true},
	}
	server := httptest.NewServer(kis)
	defer server.Close()
	now := kstTime("2026-12-01", "10:00:02")
	runner := scriptedRunner(t, server, &now, nil, "")
	if _, err := runner.Pass(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := activeSymbols(runner); got != "454910" {
		t.Fatalf("promoted %q, want the page-two mover 454910 (requests %v)", got, kis.requests)
	}
}

// r4747962995 / r4747816579: a refused NXT ranking holds only symbols the
// NXT ranking listed; a KRX-only mover is demoted on schedule, and the held
// one leaves after twice QuietAfter.
func TestFailedVenueHoldsOnlyItsSymbols(t *testing.T) {
	kis := &scriptedKIS{
		answers: map[string]string{"J:up": rankRow("454910", 88400, 4300), "NX:up": rankRow("034020", 77100, 3800)},
		more:    map[string]bool{},
		refused: map[string]bool{},
	}
	server := httptest.NewServer(kis)
	defer server.Close()
	now := kstTime("2026-12-01", "09:00:02")
	runner := scriptedRunner(t, server, &now, nil, "")
	runner.Pass(context.Background())
	if got := activeSymbols(runner); got != "034020,454910" {
		t.Fatalf("promoted %q", got)
	}
	kis.set(func(k *scriptedKIS) {
		k.answers = map[string]string{}
		k.refused["NX:up"] = true
	})
	now = kstTime("2026-12-01", "09:31:02")
	report, _ := runner.Pass(context.Background())
	if report.Complete {
		t.Fatal("pass with a refused surface reported complete")
	}
	if got := activeSymbols(runner); got != "034020" {
		t.Fatalf("after 31 quiet minutes with NXT refused: %q, want only the NXT-listed 034020 held", got)
	}
	now = kstTime("2026-12-01", "10:00:02")
	runner.Pass(context.Background())
	if got := activeSymbols(runner); got != "" {
		t.Fatalf("after twice QuietAfter: %q still promoted", got)
	}
}

// r4747963007 / r4747816569: a promotion whose record cannot be written is
// not published; once the writer recovers it is recorded with its original
// time and reason, then published.
func TestPromotionIsPublishedOnlyAfterItsRecord(t *testing.T) {
	kis := &scriptedKIS{answers: map[string]string{"J:up": rankRow("454910", 88400, 4300)}}
	server := httptest.NewServer(kis)
	defer server.Close()
	state := filepath.Join(t.TempDir(), "state.json")
	records := &failingWriter{fail: true}
	first := kstTime("2026-12-01", "10:00:02")
	now := first
	runner := scriptedRunner(t, server, &now, records, state)
	if _, err := runner.Pass(context.Background()); err == nil {
		t.Fatal("record failure not reported")
	}
	if got := activeSymbols(runner); got != "" {
		t.Fatalf("unrecorded promotion published to the writer: %q", got)
	}
	if s, err := ReadState(state, now, 0); err != nil || len(s.Promoted) != 0 {
		t.Fatalf("unrecorded promotion published to the tape: %+v %v", s, err)
	}
	records.mu.Lock()
	records.fail = false
	records.mu.Unlock()
	kis.set(func(k *scriptedKIS) { k.answers = map[string]string{} })
	now = first.Add(time.Minute)
	if _, err := runner.Pass(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := activeSymbols(runner); got != "454910" {
		t.Fatalf("recorded promotion not published: %q", got)
	}
	want := `"kind":"promote","at":"2026-12-01T01:00:02Z","symbol":"454910","name":"n","reason":"crossed_prev_close"`
	if !strings.Contains(records.data.String(), want) {
		t.Fatalf("records %s\nwant a line with %s", records.data.String(), want)
	}
}

// r4747816587 / r4747963014: the pass budget bounds the HTTP reads, not
// only limiter waits. Each read takes 400ms; a 1s budget stops the pass
// after at most three reads of its 16 surfaces, and the rest are budget
// errors instead of reads that run into the next minute.
func TestPassBudgetBoundsTheReads(t *testing.T) {
	kis := &scriptedKIS{delay: 400 * time.Millisecond}
	server := httptest.NewServer(kis)
	defer server.Close()
	limiter, err := ratebudget.New(ratebudget.Config{
		Providers: []ratebudget.Provider{{
			Name: "kis", AccountRef: "live", Limit: ratebudget.Limit{Rate: 1000, Burst: 1000},
			Endpoints: []ratebudget.Endpoint{{Name: RankEndpoint, Limit: ratebudget.Limit{Rate: 1000, Burst: 1000}}},
		}},
		ResearchShare: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	var requests atomic.Int32
	runner, err := NewRunner(RunnerConfig{
		Fetcher: fetcherFunc(func(ctx context.Context, s Surface, next bool) RankResult {
			requests.Add(1)
			return (&RankClient{Token: func(context.Context) (string, error) { return "t", nil }, AppKey: "k", AppSecret: "s", Host: server.URL}).Fetch(ctx, s, next)
		}),
		Limiter:    limiter,
		Key:        ratebudget.Key{Provider: "kis", AccountRef: "live", Endpoint: RankEndpoint},
		Calendar:   nil,
		PassBudget: time.Second,
		Bands:      DefaultBands, // 16 surfaces in the regular window
		Now: func() time.Time {
			return kstTime("2026-12-01", "10:00:02").Add(time.Since(startWall))
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	startWall = time.Now()
	began := time.Now()
	report, _ := runner.Pass(context.Background())
	if elapsed := time.Since(began); elapsed > 2*time.Second {
		t.Fatalf("pass took %v with a 1s budget", elapsed)
	}
	if n := requests.Load(); n > 4 {
		t.Fatalf("%d reads started in a 1s budget of 400ms reads", n)
	}
	last := report.Surfaces[len(report.Surfaces)-1]
	if report.Complete || last.Status != "error" || last.Error != "budget" {
		t.Fatalf("last surface %+v complete %v", last, report.Complete)
	}
}

var startWall time.Time

type fetcherFunc func(ctx context.Context, s Surface, next bool) RankResult

func (f fetcherFunc) Fetch(ctx context.Context, s Surface, next bool) RankResult {
	return f(ctx, s, next)
}

// The next pass keeps the minute cadence of the pass that started it.
func TestNextPassKeepsTheCadence(t *testing.T) {
	start := kstTime("2026-12-01", "10:00:02")
	for _, tc := range []struct{ now, want string }{
		{"10:00:30", "10:01:02"},
		{"10:01:01", "10:01:02"},
		{"10:01:02", "10:02:02"},
		{"10:02:30", "10:03:02"},
	} {
		if got := nextPass(start, kstTime("2026-12-01", tc.now)); !got.Equal(kstTime("2026-12-01", tc.want)) {
			t.Errorf("now %s: next %s, want %s", tc.now, got.Format("15:04:05"), tc.want)
		}
	}
}
