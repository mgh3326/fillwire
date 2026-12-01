package krdiscovery

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/ratebudget"
)

func kstTime(day, clock string) time.Time {
	at, err := time.ParseInLocation("2006-01-02 15:04:05", day+" "+clock, kst.Zone)
	if err != nil {
		panic(err)
	}
	return at
}

func fixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func fixtureRows(t *testing.T, name string) []map[string]any {
	t.Helper()
	var envelope struct {
		Output []map[string]any `json:"output"`
	}
	if err := json.Unmarshal(fixture(t, name), &envelope); err != nil {
		t.Fatal(err)
	}
	return envelope.Output
}

func TestParseRowsComputesBothChanges(t *testing.T) {
	surface := Surface{Venue: VenueNXT, Direction: Up, Band: Band{0, 5000}}
	movers, skipped := ParseRows(surface, fixtureRows(t, "fluctuation_nx_up.json"))
	if skipped != 1 || len(movers) != 4 {
		t.Fatalf("movers %d skipped %d, want 4 and 1 (invalid code)", len(movers), skipped)
	}
	doosan := movers[0]
	if doosan.Symbol != "034020" || doosan.Name != "두산에너빌리티" || doosan.Venue != VenueNXT || doosan.Rank != 1 {
		t.Fatalf("first row %+v", doosan)
	}
	if doosan.PrevClose != 73300 || round2(doosan.ChangePrev) != 5.18 || doosan.KISRate != "5.18" {
		t.Fatalf("previous close %v change %v (KIS %s)", doosan.PrevClose, doosan.ChangePrev, doosan.KISRate)
	}
	if !doosan.HasOpen || doosan.Open != 75600 || round2(doosan.ChangeOpen) != 1.98 {
		t.Fatalf("open %v change %v", doosan.Open, doosan.ChangeOpen)
	}
	if doosan.Surface != "NXT:up:0-5000" {
		t.Fatalf("surface %q", doosan.Surface)
	}
	openOnly := movers[3]
	if openOnly.ChangePrev != 1 || round2(openOnly.ChangeOpen) != 3.59 {
		t.Fatalf("open-only row %+v", openOnly)
	}
}

func TestParseRowsReadsSignCodeAndNegativeValue(t *testing.T) {
	movers, _ := ParseRows(Surface{Venue: VenueKRX, Direction: Down}, fixtureRows(t, "fluctuation_j_down.json"))
	if len(movers) != 2 {
		t.Fatalf("movers %d", len(movers))
	}
	kakao := movers[0]
	if kakao.PrevClose != 49950 || round2(kakao.ChangePrev) != -3.4 || kakao.Open != 48650 || round2(kakao.ChangeOpen) != -0.82 {
		t.Fatalf("falling row %+v", kakao)
	}
	// Without a sign code the value's own sign is used; an unknown code is refused.
	row := map[string]any{"stck_shrn_iscd": "000660", "stck_prpr": "100", "prdy_vrss": "-5"}
	if m, ok := parseRow(Surface{}, 1, row); !ok || m.PrevClose != 105 {
		t.Fatalf("unsigned row %+v %v", m, ok)
	}
	row["prdy_vrss_sign"] = "9"
	if _, ok := parseRow(Surface{}, 1, row); ok {
		t.Fatal("unknown sign code accepted")
	}
	// auto_trader's fallback code key.
	if m, ok := parseRow(Surface{}, 1, map[string]any{"mksc_shrn_iscd": "0009k0", "stck_prpr": "2000", "prdy_vrss": "0", "prdy_vrss_sign": "3"}); !ok || m.Symbol != "0009K0" || m.HasOpen {
		t.Fatalf("fallback key row %+v %v", m, ok)
	}
}

func TestWindowAt(t *testing.T) {
	day := "2026-12-01" // Tuesday
	for _, tc := range []struct {
		clock  string
		label  string
		venues []Venue
	}{
		{"07:59:59", "closed", nil},
		{"08:09:02", "nxt_pre", []Venue{VenueNXT}},
		{"08:50:00", "closed", nil},
		{"09:00:02", "regular", []Venue{VenueKRX, VenueNXT}},
		{"15:25:02", "regular", []Venue{VenueKRX}},
		{"15:35:02", "closed", nil},
		{"15:40:02", "after", []Venue{VenueNXT}},
		{"16:30:02", "after", []Venue{VenueNXT, VenueKRX}},
		// The KRX after-market runs to 20:00 (marketminute KRX_AFTER).
		{"18:00:02", "after", []Venue{VenueNXT, VenueKRX}},
		{"19:59:02", "after", []Venue{VenueNXT, VenueKRX}},
		{"20:00:00", "closed", nil},
	} {
		got := WindowAt(kstTime(day, tc.clock), nil)
		if got.Label != tc.label || len(got.Venues) != len(tc.venues) {
			t.Fatalf("%s: %+v, want %s %v", tc.clock, got, tc.label, tc.venues)
		}
		for i := range tc.venues {
			if got.Venues[i] != tc.venues[i] {
				t.Fatalf("%s: venues %v want %v", tc.clock, got.Venues, tc.venues)
			}
		}
	}
	if got := WindowAt(kstTime("2026-12-05", "10:00:00"), nil); got.Label != "closed" {
		t.Fatalf("Saturday %+v", got)
	}
	calendar, err := marketminute.LoadCalendar([]byte(`{"kr_closed":["2026-12-25"]}`))
	if err != nil {
		t.Fatal(err)
	}
	if got := WindowAt(kstTime("2026-12-25", "10:00:00"), calendar); got.Label != "closed" {
		t.Fatalf("holiday %+v", got)
	}
	if n := len(Surfaces(WindowAt(kstTime(day, "10:00:00"), calendar), DefaultBands)); n != 16 {
		t.Fatalf("regular surfaces %d, want 2 venues x 2 directions x 4 bands", n)
	}
}

func mover(symbol string, venue Venue, prev, open float64) Mover {
	return Mover{Symbol: symbol, Venue: venue, Price: 100, PrevClose: 100, ChangePrev: prev, HasOpen: true, Open: 100, ChangeOpen: open}
}

func kinds(events []Event) []string {
	var out []string
	for _, e := range events {
		out = append(out, e.Kind+":"+e.Symbol+":"+e.Reason)
	}
	return out
}

func TestPromoterRule(t *testing.T) {
	p := NewPromoter(Config{Threshold: 3, QuietAfter: 10 * time.Minute, Max: 2})
	start := kstTime("2026-12-01", "08:09:02")
	events := p.Observe(start, Window{Label: "nxt_pre", Venues: []Venue{VenueNXT}}, []Mover{
		mover("034020", VenueNXT, 5.18, 1.98),
		mover("010140", VenueNXT, 1, 3.59),
		mover("011200", VenueNXT, 2.99, 2.99),
		mover("439260", VenueNXT, -3, 0),
	}, nil)
	want := []string{"promote:034020:crossed_prev_close", "promote:010140:crossed_open", "capped:439260:max_promoted"}
	if got := kinds(events); strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("events %v, want %v", got, want)
	}
	if e := events[0]; e.ChangeVsPrevClose == nil || *e.ChangeVsPrevClose != 5.18 || e.Threshold != 3 || !e.At.Equal(start) {
		t.Fatalf("promote record %+v", e)
	}
	active := p.Active()
	if len(active) != 2 || active[0].Symbol != "034020" || !active[0].NXT {
		t.Fatalf("active %+v", active)
	}
	// Capped is recorded once, not every minute.
	if events := p.Observe(start.Add(time.Minute), Window{Label: "nxt_pre", Venues: []Venue{VenueNXT}}, []Mover{mover("439260", VenueNXT, -3.5, 0)}, nil); len(events) != 0 {
		t.Fatalf("repeated capped %v", kinds(events))
	}
	// A failed read of the venue the symbols were listed on never demotes
	// them, however quiet (until twice QuietAfter).
	if events := p.Observe(start.Add(19*time.Minute), Window{Label: "regular", Venues: []Venue{VenueKRX, VenueNXT}}, nil, map[Venue]bool{VenueNXT: true}); len(events) != 0 {
		t.Fatalf("incomplete pass demoted %v", kinds(events))
	}
	// 034020 crosses again at +8m, so only 010140 is quiet for 10 minutes.
	if events := p.Observe(start.Add(8*time.Minute), Window{Label: "regular", Venues: []Venue{VenueKRX, VenueNXT}}, []Mover{mover("034020", VenueKRX, 4, 1)}, nil); len(events) != 0 {
		t.Fatalf("early demotion %v", kinds(events))
	}
	events = p.Observe(start.Add(12*time.Minute), Window{Label: "regular", Venues: []Venue{VenueKRX, VenueNXT}}, nil, nil)
	if got := kinds(events); len(got) != 1 || got[0] != "demote:010140:quiet" || events[0].QuietMinutes != 12 {
		t.Fatalf("demotion %v %+v", got, events)
	}
	// Room again: the capped symbol is promoted when it crosses.
	events = p.Observe(start.Add(22*time.Minute), Window{Label: "regular", Venues: []Venue{VenueKRX, VenueNXT}}, []Mover{mover("439260", VenueKRX, 3, 0)}, nil)
	if got := kinds(events); len(got) != 2 || got[0] != "promote:439260:crossed_prev_close" || got[1] != "demote:034020:quiet" {
		t.Fatalf("after room %v", got)
	}
	// The next KST day drops everything.
	events = p.Observe(kstTime("2026-12-02", "08:00:02"), Window{Label: "nxt_pre", Venues: []Venue{VenueNXT}}, nil, nil)
	if got := kinds(events); len(got) != 1 || got[0] != "demote:439260:session_day" {
		t.Fatalf("day change %v", got)
	}
	if len(p.Active()) != 0 {
		t.Fatal("active after day change")
	}
}

// fakeKIS serves the fixtures by venue and direction for the 0-5000 band;
// every other band answers the same rows again, so the pass must not count
// a symbol twice.
type fakeKIS struct {
	mu       sync.Mutex
	t        *testing.T
	requests []*http.Request
	fail     map[string]string // "NX:up" -> fixture answered instead
}

func (f *fakeKIS) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.requests = append(f.requests, r)
	f.mu.Unlock()
	if r.Method != http.MethodGet || r.URL.Path != RankPath || r.Header.Get("tr_id") != RankTR {
		f.t.Errorf("unexpected request %s %s tr_id=%s", r.Method, r.URL.Path, r.Header.Get("tr_id"))
		http.Error(w, "no", http.StatusNotFound)
		return
	}
	q := r.URL.Query()
	direction := "up"
	if q.Get("FID_RANK_SORT_CLS_CODE") == "3" {
		direction = "down"
	}
	key := q.Get("FID_COND_MRKT_DIV_CODE") + ":" + direction
	name := map[string]string{
		"NX:up": "fluctuation_nx_up.json", "J:up": "fluctuation_j_up.json",
		"J:down": "fluctuation_j_down.json", "NX:down": "fluctuation_empty.json",
	}[key]
	f.mu.Lock()
	if override, ok := f.fail[key]; ok {
		name = override
	}
	f.mu.Unlock()
	w.Header().Set("content-type", "application/json")
	w.Write(fixture(f.t, name))
}

func newTestRunner(t *testing.T, server *httptest.Server, now *time.Time, dir string) (*Runner, *os.File) {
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
	records, err := os.Create(filepath.Join(dir, "records.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { records.Close() })
	sink, err := NewFileSink(records)
	if err != nil {
		t.Fatal(err)
	}
	runner, err := NewRunner(RunnerConfig{
		Fetcher: &RankClient{
			Token:  func(context.Context) (string, error) { return "token", nil },
			AppKey: "key", AppSecret: "secret", Host: server.URL,
		},
		Limiter:   limiter,
		Key:       ratebudget.Key{Provider: "kis", AccountRef: "live", Endpoint: RankEndpoint},
		Rule:      Config{Threshold: 3, QuietAfter: 30 * time.Minute},
		Records:   sink,
		StatePath: filepath.Join(dir, "state.json"),
		Now:       func() time.Time { return *now },
		Sleep:     func(_ context.Context, d time.Duration) error { *now = now.Add(d); return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	return runner, records
}

type testClock struct{ now *time.Time }

func (c testClock) Now() time.Time { return *c.now }

func readRecords(t *testing.T, path string) []map[string]any {
	t.Helper()
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	var out []map[string]any
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		var line map[string]any
		if err := json.Unmarshal(scanner.Bytes(), &line); err != nil {
			t.Fatalf("record line %q: %v", scanner.Text(), err)
		}
		out = append(out, line)
	}
	return out
}

// TestRunnerReplaysTheMorning replays the 2026-12-01 shape: 두산에너빌리티
// and 대한조선 cross in the NXT pre-market at 08:09, the KRX movers at 09:00,
// and the quiet ones leave 30 minutes after their last crossing.
func TestRunnerReplaysTheMorning(t *testing.T) {
	kis := &fakeKIS{t: t, fail: map[string]string{}}
	server := httptest.NewServer(kis)
	defer server.Close()
	dir := t.TempDir()
	now := kstTime("2026-12-01", "08:09:02")
	runner, _ := newTestRunner(t, server, &now, dir)

	report, err := runner.Pass(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if report.Window != "nxt_pre" || !report.Complete || len(report.Surfaces) != 8 || report.Movers != 4 || report.Promoted != 3 {
		t.Fatalf("pre-market pass %+v", report)
	}
	for _, r := range kis.requests {
		if r.URL.Query().Get("FID_COND_MRKT_DIV_CODE") != "NX" || r.Header.Get("authorization") != "Bearer token" || r.Header.Get("appkey") != "key" {
			t.Fatalf("pre-market request %s %v", r.URL.RawQuery, r.Header)
		}
	}
	if q := kis.requests[1].URL.Query(); q.Get("FID_INPUT_PRICE_1") != "5000" || q.Get("FID_INPUT_PRICE_2") != "20000" || q.Get("FID_COND_SCR_DIV_CODE") != "20170" {
		t.Fatalf("band query %v", q)
	}
	state, err := ReadState(filepath.Join(dir, "state.json"), now, DefaultStateMaxAge)
	if err != nil {
		t.Fatal(err)
	}
	var symbols []string
	for _, p := range state.Promoted {
		symbols = append(symbols, p.Symbol)
		if !p.NXT {
			t.Fatalf("%s read on NX is not marked nxt_eligible", p.Symbol)
		}
	}
	if strings.Join(symbols, ",") != "034020,439260,010140" || state.Window != "nxt_pre" || state.Day != "2026-12-01" {
		t.Fatalf("state %+v", state)
	}

	now = kstTime("2026-12-01", "09:00:02")
	report, _ = runner.Pass(context.Background())
	if report.Window != "regular" || len(report.Surfaces) != 16 || report.Promoted != 7 {
		t.Fatalf("regular pass %+v", report)
	}
	// The NX up surface is refused at 09:40: nothing is demoted, the pass is
	// incomplete.
	kis.fail["NX:up"] = "fluctuation_refused.json"
	now = kstTime("2026-12-01", "09:40:02")
	report, _ = runner.Pass(context.Background())
	if report.Complete || report.Promoted != 7 {
		t.Fatalf("failed pass %+v", report)
	}
	if report.Surfaces[8].Status != "error" || report.Surfaces[8].Error != "fetch_error" {
		t.Fatalf("failed surface %+v", report.Surfaces[8])
	}
	// Back to complete: the NXT names last crossed at 09:00 and leave at 09:40;
	// the KRX names keep crossing.
	kis.fail["NX:up"] = "fluctuation_empty.json"
	report, _ = runner.Pass(context.Background())
	if !report.Complete || report.Promoted != 4 {
		t.Fatalf("after demotion %+v", report)
	}

	lines := readRecords(t, filepath.Join(dir, "records.jsonl"))
	var promotes, demotes []string
	for _, line := range lines {
		switch line["kind"] {
		case KindPromote:
			promotes = append(promotes, line["symbol"].(string)+"@"+line["at"].(string)+"/"+line["venue"].(string)+"/"+line["reason"].(string))
		case KindDemote:
			demotes = append(demotes, line["symbol"].(string)+"/"+line["reason"].(string))
		}
	}
	wantPromotes := []string{
		"034020@2026-11-30T23:09:02Z/NXT/crossed_prev_close",
		"439260@2026-11-30T23:09:02Z/NXT/crossed_prev_close",
		"010140@2026-11-30T23:09:02Z/NXT/crossed_open",
		"454910@2026-12-01T00:00:02Z/KRX/crossed_prev_close",
		"006400@2026-12-01T00:00:02Z/KRX/crossed_prev_close",
		"105560@2026-12-01T00:00:02Z/KRX/crossed_prev_close",
		"035720@2026-12-01T00:00:02Z/KRX/crossed_prev_close",
	}
	if strings.Join(promotes, "\n") != strings.Join(wantPromotes, "\n") {
		t.Fatalf("promotions\n%s\nwant\n%s", strings.Join(promotes, "\n"), strings.Join(wantPromotes, "\n"))
	}
	if strings.Join(demotes, ",") != "010140/quiet,034020/quiet,439260/quiet" {
		t.Fatalf("demotions %v", demotes)
	}
	passes := 0
	for _, line := range lines {
		if line["kind"] == "pass" {
			passes++
		}
	}
	if passes != 4 {
		t.Fatalf("pass lines %d", passes)
	}
}

func TestRankClientRetriesAnExpiredTokenOnce(t *testing.T) {
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Header.Get("authorization") == "Bearer old" {
			w.Write(fixture(t, "fluctuation_token_expired.json"))
			return
		}
		w.Write(fixture(t, "fluctuation_j_up.json"))
	}))
	defer server.Close()
	token := "old"
	rejected := ""
	client := &RankClient{
		Token:  func(context.Context) (string, error) { return token, nil },
		Reject: func(_ context.Context, presented string) error { rejected, token = presented, "new"; return nil },
		AppKey: "k", AppSecret: "s", Host: server.URL,
	}
	result := client.Fetch(context.Background(), Surface{Venue: VenueKRX, Direction: Up}, false)
	if result.Err != nil || len(result.Rows) != 4 || calls != 2 || rejected != "old" {
		t.Fatalf("result %+v calls %d rejected %q", result, calls, rejected)
	}
}

func TestRankClientRefusesRedirectsAndCleartextHosts(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "https://example.invalid/steal", http.StatusFound)
	}))
	defer server.Close()
	client := &RankClient{Token: func(context.Context) (string, error) { return "t", nil }, AppKey: "k", AppSecret: "s", Host: server.URL}
	if result := client.Fetch(context.Background(), Surface{Venue: VenueKRX, Direction: Up}, false); result.StatusCode != http.StatusFound || result.Err == nil {
		t.Fatalf("redirect followed: %+v", result)
	}
	client.Host = "http://kis.example.invalid"
	if result := client.Fetch(context.Background(), Surface{}, false); !errors.Is(result.Err, marketminute.ErrCredentialHost) {
		t.Fatalf("cleartext host %+v", result)
	}
}

func TestReadStateRefusesStaleAndMalformedFiles(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")
	at := kstTime("2026-12-01", "08:09:02")
	if err := WriteState(path, State{GeneratedAt: at, Promoted: []Promoted{{Symbol: "034020", NXT: true}}}); err != nil {
		t.Fatal(err)
	}
	if state, err := ReadState(path, at.Add(time.Minute), DefaultStateMaxAge); err != nil || len(state.Promoted) != 1 {
		t.Fatalf("fresh %+v %v", state, err)
	}
	if _, err := ReadState(path, at.Add(6*time.Minute), DefaultStateMaxAge); !errors.Is(err, ErrStateStale) {
		t.Fatalf("stale read %v", err)
	}
	for _, body := range []string{
		`{"generated_at":"2026-12-01T00:00:00Z","promoted":[{"symbol":"bad"}]}`,
		`{"generated_at":"2026-12-01T00:00:00Z","promoted":[],"extra":1}`,
		`{"promoted":[]}`,
	} {
		os.WriteFile(path, []byte(body), 0o644)
		if _, err := ReadState(path, at, 0); err == nil {
			t.Fatalf("accepted %s", body)
		}
	}
}

// A pass that cannot get budget gives up at PassBudget: the surfaces it could
// not read are "budget" errors, and the pass is incomplete so nothing is
// demoted for being quiet.
func TestRunnerStopsWaitingAtThePassBudget(t *testing.T) {
	kis := &fakeKIS{t: t, fail: map[string]string{}}
	server := httptest.NewServer(kis)
	defer server.Close()
	now := kstTime("2026-12-01", "08:09:02")
	limiter, err := ratebudget.New(ratebudget.Config{
		Providers: []ratebudget.Provider{{
			Name: "kis", AccountRef: "live", Limit: ratebudget.Limit{Rate: 0.01, Burst: 1},
			Endpoints: []ratebudget.Endpoint{{Name: RankEndpoint, Limit: ratebudget.Limit{Rate: 0.01, Burst: 1}}},
		}},
		ResearchShare: 1,
		Clock:         testClock{&now},
	})
	if err != nil {
		t.Fatal(err)
	}
	runner, err := NewRunner(RunnerConfig{
		Fetcher:    &RankClient{Token: func(context.Context) (string, error) { return "t", nil }, AppKey: "k", AppSecret: "s", Host: server.URL},
		Limiter:    limiter,
		Key:        ratebudget.Key{Provider: "kis", AccountRef: "live", Endpoint: RankEndpoint},
		PassBudget: 10 * time.Second,
		Now:        func() time.Time { return now },
		Sleep:      func(_ context.Context, d time.Duration) error { now = now.Add(d); return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	report, err := runner.Pass(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if report.Complete || len(kis.requests) != 1 || report.Surfaces[0].Status != "ok" {
		t.Fatalf("report %+v after %d requests", report, len(kis.requests))
	}
	for _, s := range report.Surfaces[1:] {
		if s.Status != "error" || s.Error != "budget" {
			t.Fatalf("surface %+v", s)
		}
	}
}

// EGW00201 (rate limit) and HTTP 429 reach the limiter as rate limits.
func TestRankClientReportsRateLimits(t *testing.T) {
	status := http.StatusOK
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if status != http.StatusOK {
			w.Header().Set("Retry-After", "3")
			w.WriteHeader(status)
			return
		}
		w.Write(fixture(t, "fluctuation_ratelimited.json"))
	}))
	defer server.Close()
	client := &RankClient{Token: func(context.Context) (string, error) { return "t", nil }, AppKey: "k", AppSecret: "s", Host: server.URL}
	if result := client.Fetch(context.Background(), Surface{}, false); !result.RateLimited || !errors.Is(result.Err, marketminute.ErrRateLimited) {
		t.Fatalf("EGW00201 %+v", result)
	}
	status = http.StatusTooManyRequests
	if result := client.Fetch(context.Background(), Surface{}, false); !result.RateLimited || result.RetryAfter != 3*time.Second {
		t.Fatalf("429 %+v", result)
	}
}
