package stratruncmd

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/exec"
)

const (
	testRegistrySHA   = "0123456789abcdef0123456789abcdef01234567"
	testRegistryID    = "level_plan_v3"
	testRegistryToken = "registry-token"
)

// fakeRegistry is the AT strategy-registry config route. Its state changes
// between reads, as the operator's board does.
type fakeRegistry struct {
	mu     sync.Mutex
	stage  string // "" lists no strategy
	sha    string
	status int // 0 serves 200
	dup    bool
	budget string
	reads  int
}

func (f *fakeRegistry) set(update func(*fakeRegistry)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	update(f)
}

func (f *fakeRegistry) handler(t *testing.T) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.reads++
		if r.Method != http.MethodGet || r.URL.Path != strategyRegistryPath || r.URL.RawQuery != "market=kr" ||
			r.Header.Get(strategyRegistryTokenHeader) != testRegistryToken || r.Header.Get("Authorization") != "" {
			t.Errorf("wrong registry request: %s %s %v", r.Method, r.URL, r.Header)
		}
		if f.status != 0 {
			w.WriteHeader(f.status)
			return
		}
		strategies := `[{"strategy_id":"other","code_sha":"ff","markets":["kr"],"price_inputs":{},"non_price_inputs":{},"stage":"live","version":1}]`
		if f.stage != "" {
			one := fmt.Sprintf(`{"strategy_id":%q,"code_sha":%q,"markets":["kr","us_day"],"price_inputs":{},"non_price_inputs":{},"stage":%q,"version":3}`,
				testRegistryID, f.sha, f.stage)
			strategies = `[` + one + `,` + strategies[1:]
			if f.dup {
				strategies = `[` + one + `,` + strategies
			}
		}
		fmt.Fprintf(w, `{"market":"kr","market_budget_krw":%q,"watchlist":[{"symbol":"005930","budget_krw":"100000","allowed_side":"buy","max_buy_price":null,"min_sell_price":null,"version":1}],"strategies":%s}`,
			f.budget, strategies)
	})
}

func newFakeRegistry(t *testing.T, stage string) (*fakeRegistry, string) {
	t.Helper()
	f := &fakeRegistry{stage: stage, sha: testRegistrySHA, budget: "1000000"}
	srv := httptest.NewServer(f.handler(t))
	t.Cleanup(srv.Close)
	return f, srv.URL + strategyRegistryPath
}

func testRegistryGate(t *testing.T, url, mode string) *registryGate {
	t.Helper()
	old := strategyCodeSHA
	strategyCodeSHA = testRegistrySHA
	t.Cleanup(func() { strategyCodeSHA = old })
	t.Setenv("STRATRUN_TEST_REGISTRY_TOKEN", testRegistryToken)
	g, err := newRegistryGate(options{mode: mode, strategyRegistry: url, strategyRegistryTokenEnv: "STRATRUN_TEST_REGISTRY_TOKEN", strategyID: testRegistryID})
	if err != nil {
		t.Fatal(err)
	}
	return g
}

func TestRegistryGateClosedReasons(t *testing.T) {
	f, url := newFakeRegistry(t, stageMockRunning)
	mock, live, shadow := testRegistryGate(t, url, "mock"), testRegistryGate(t, url, "live"), testRegistryGate(t, url, "shadow")
	ctx := context.Background()
	check := func(name string, g *registryGate, want string) {
		t.Helper()
		if got := g.check(ctx); got != want {
			t.Errorf("%s: reason %q, want %q", name, got, want)
		}
	}
	check("mock_running in mock", mock, "")
	check("mock_running in shadow", shadow, "")
	check("mock_running in live", live, reasonStageChanged)

	f.set(func(f *fakeRegistry) { f.stage = stageLive })
	check("live in live", live, "")
	check("live in shadow", shadow, "")
	check("live in mock", mock, reasonStageChanged)

	for _, stage := range []string{"", "paused", "live_candidate", "backtest_passed"} {
		f.set(func(f *fakeRegistry) { f.stage = stage })
		check("stage "+stage, live, reasonStageChanged)
		check("stage "+stage, shadow, reasonStageChanged)
	}

	f.set(func(f *fakeRegistry) { f.stage, f.sha = stageLive, strings.Repeat("0", 40) })
	check("other code", live, reasonSHAMismatch)
	strategyCodeSHA = ""
	check("binary without sha", live, reasonSHAMismatch)
	strategyCodeSHA = testRegistrySHA

	f.set(func(f *fakeRegistry) { f.sha, f.dup = testRegistrySHA, true })
	check("duplicate record", live, reasonUnreadable)
	f.set(func(f *fakeRegistry) { f.dup, f.status = false, http.StatusInternalServerError })
	check("http 500", live, reasonUnreadable)
	f.set(func(f *fakeRegistry) { f.status = http.StatusUnauthorized })
	check("http 401", live, reasonUnreadable)
	f.set(func(f *fakeRegistry) { f.status = 0 })
	check("recovered", live, "")
}

func TestRegistryGateUnreachableAndMalformed(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, `{"market":"upbit","strategies":[]}`) }))
	g := testRegistryGate(t, srv.URL+strategyRegistryPath, "live")
	if got := g.check(context.Background()); got != reasonUnreadable {
		t.Fatalf("wrong market answer: %q", got)
	}
	srv.Close()
	if got := g.check(context.Background()); got != reasonUnreadable {
		t.Fatalf("unreachable registry: %q", got)
	}
}

func TestRegistryGateRejectsBadConfig(t *testing.T) {
	t.Setenv("STRATRUN_TEST_REGISTRY_TOKEN", testRegistryToken)
	good := options{mode: "live", strategyRegistry: "http://127.0.0.1:1" + strategyRegistryPath, strategyRegistryTokenEnv: "STRATRUN_TEST_REGISTRY_TOKEN", strategyID: "x"}
	if _, err := newRegistryGate(good); err != nil {
		t.Fatal(err)
	}
	for name, edit := range map[string]func(*options){
		"no id":         func(o *options) { o.strategyID = "" },
		"no token env":  func(o *options) { o.strategyRegistryTokenEnv = "" },
		"unset token":   func(o *options) { o.strategyRegistryTokenEnv = "STRATRUN_TEST_UNSET_TOKEN" },
		"wrong path":    func(o *options) { o.strategyRegistry = "http://127.0.0.1:1/other" },
		"preset query":  func(o *options) { o.strategyRegistry += "?market=upbit" },
		"no endpoint":   func(o *options) { o.strategyRegistry = "" },
		"plain http":    func(o *options) { o.strategyRegistry = "http://example.com" + strategyRegistryPath },
		"userinfo host": func(o *options) { o.strategyRegistry = "https://u:p@example.com" + strategyRegistryPath },
	} {
		o := good
		edit(&o)
		g, err := newRegistryGate(o)
		if err == nil {
			// A bad endpoint surfaces at the first read, as a refusal.
			if r := g.check(context.Background()); r != reasonUnreadable {
				t.Errorf("%s: check = %q, want %q", name, r, reasonUnreadable)
			}
		}
	}
}

func TestRegistryAccountLimitPassThrough(t *testing.T) {
	f, url := newFakeRegistry(t, stageMockRunning)
	g := testRegistryGate(t, url, "mock")
	ctx := context.Background()
	for _, c := range []struct {
		budget string
		limit  int64
		want   int64
	}{{"1000000", 0, 1_000_000}, {"1000000.50", 0, 1_000_000}, {"1000000", 500_000, 500_000}, {"1000000", 2_000_000, 1_000_000}, {"0", 700, 700}, {"bad", 700, 700}} {
		f.set(func(f *fakeRegistry) { f.budget = c.budget })
		if got := g.accountLimit(ctx, c.limit); got != c.want {
			t.Errorf("budget %s limit %d: got %d, want %d", c.budget, c.limit, got, c.want)
		}
	}
	f.set(func(f *fakeRegistry) { f.status = http.StatusServiceUnavailable })
	if got := g.accountLimit(ctx, 700); got != 700 {
		t.Errorf("unreadable registry changed the cap: %d", got)
	}
}

// gatedHarness runs the level_plan runner against fake AT E1 routes and a fake
// registry, counting every request that could reach a broker.
type gatedHarness struct {
	t                *testing.T
	reg              *fakeRegistry
	gate             *registryGate
	runner           *levelPlanRunner
	plan             v3LevelPlan
	now              time.Time
	dir              string
	log              bytes.Buffer
	issues, children atomic.Int32
	onIssue          func()
	issueHTTP        atomic.Int32 // non-zero answers the issue route with this HTTP status
	issueRefusal     atomic.Value // string: answers the issue route with status refused
	childAnswer      atomic.Value // string: the child route body
}

func newGatedHarness(t *testing.T, stage, mode string) *gatedHarness {
	t.Helper()
	h := &gatedHarness{t: t, plan: levelV3TestPlan(t, "buy"), now: time.Date(2026, 12, 3, 1, 0, 0, 0, time.UTC), dir: t.TempDir()}
	h.childAnswer.Store(`{"status":"accepted"}`)
	var url string
	h.reg, url = newFakeRegistry(t, stage)
	h.gate = testRegistryGate(t, url, mode)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/execution-intents/level-plans/4/versions/2/intents":
			h.issues.Add(1)
			if h.onIssue != nil {
				h.onIssue()
			}
			if status := int(h.issueHTTP.Load()); status != 0 {
				w.WriteHeader(status)
				return
			}
			const prefix = `{"plan_id":4,"plan_version":2,"market":"kr","symbol":"005930","side":"buy","intents":[`
			if reason, _ := h.issueRefusal.Load().(string); reason != "" {
				fmt.Fprintf(w, prefix+`{"leg":null,"status":"refused","reason":%q,"detail":{}}]}`, reason)
				return
			}
			fmt.Fprintf(w, prefix+`{"leg":null,"status":"issued","intent_id":%q,"journal_key":"lps:%s","expires_at":"2026-12-03T06:30:00Z","max_quantity":1,"limit_price_krw":70000,"order_price":null}]}`,
				testLevelIntentID, testLevelIntentID)
		case levelChildrenPath:
			h.children.Add(1)
			_, _ = io.Copy(io.Discard, req.Body)
			fmt.Fprint(w, h.childAnswer.Load().(string))
		default:
			t.Errorf("unexpected route %s", req.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	at, err := newLevelPlanAT(srv.URL+levelChildrenPath, "gateway-token")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(at.http.CloseIdleConnections)
	h.runner = &levelPlanRunner{at: at, gate: h.gate, journal: h.dir, maxAge: 3 * time.Second, warn: io.Discard,
		log: json.NewEncoder(&h.log), superseded: make(map[string]int64), now: func() time.Time { return h.now }}
	return h
}

func (h *gatedHarness) touch() {
	h.t.Helper()
	quote := Book{Instrument: h.plan.Instrument, At: h.now, Bid: "69900", Ask: "70000"}
	if err := h.runner.handle(context.Background(), h.plan, feedEvent{book: &quote, bookAskDepth: 1}); err != nil {
		h.t.Fatal(err)
	}
}

func (h *gatedHarness) outcomes() []string {
	var out []string
	for _, line := range strings.Split(strings.TrimSpace(h.log.String()), "\n") {
		if line == "" {
			continue
		}
		var rec levelPlanRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			h.t.Fatal(err)
		}
		out = append(out, rec.Outcome+":"+rec.Reason)
	}
	return out
}

func (h *gatedHarness) marker() bool {
	_, err := os.Stat(filepath.Join(h.dir, "lps:"+testLevelIntentID))
	return err == nil
}

func (h *gatedHarness) assertNothingSent(what string) {
	h.t.Helper()
	if h.children.Load() != 0 || h.marker() {
		h.t.Fatalf("%s: child POSTs %d, reservation %v", what, h.children.Load(), h.marker())
	}
}

func TestRegistryAbsentOrPausedStrategyDoesNotSend(t *testing.T) {
	for _, stage := range []string{"", "paused", "live_candidate"} {
		h := newGatedHarness(t, stage, "mock")
		h.touch()
		if h.issues.Load() != 0 {
			t.Errorf("stage %q reached issuance", stage)
		}
		h.assertNothingSent("stage " + stage)
		if got := h.outcomes(); len(got) != 1 || got[0] != reasonStageChanged+":" {
			t.Errorf("stage %q outcomes = %v", stage, got)
		}
		h.touch() // a duplicate quote inside the retry gap neither asks again nor logs again
		if h.reg.reads != 1 || len(h.outcomes()) != 1 {
			t.Errorf("stage %q: reads %d, records %v", stage, h.reg.reads, h.outcomes())
		}
	}
}

func TestRegistryStageChangeBetweenPlanAndSendIsRefused(t *testing.T) {
	h := newGatedHarness(t, stageMockRunning, "mock")
	// The operator pauses the strategy while the issuance request is in flight.
	h.onIssue = func() { h.reg.set(func(f *fakeRegistry) { f.stage = "paused" }) }
	h.touch()
	if h.issues.Load() != 1 {
		t.Fatalf("plan-time check did not pass: issues %d", h.issues.Load())
	}
	h.assertNothingSent("stage changed after planning")
	if got := h.outcomes(); len(got) != 1 || got[0] != reasonStageChanged+":" {
		t.Fatalf("outcomes = %v", got)
	}
	// Approved again and past the retry gap: the same issued intent is sent once.
	h.onIssue = nil
	h.reg.set(func(f *fakeRegistry) { f.stage = stageMockRunning })
	h.now = h.now.Add(registryRetry + time.Second)
	h.touch()
	if h.children.Load() != 1 {
		t.Fatalf("restored strategy sent %d children", h.children.Load())
	}
	h.now = h.now.Add(registryRetry + time.Second)
	h.touch()
	if h.children.Load() != 1 {
		t.Fatal("child resent")
	}
}

func TestRegistrySHAMismatchIsRefused(t *testing.T) {
	h := newGatedHarness(t, stageMockRunning, "mock")
	h.reg.set(func(f *fakeRegistry) { f.sha = strings.Repeat("a", 40) })
	h.touch()
	if h.issues.Load() != 0 {
		t.Fatal("mismatched code reached issuance")
	}
	h.assertNothingSent("sha mismatch")
	if got := h.outcomes(); len(got) != 1 || got[0] != reasonSHAMismatch+":" {
		t.Fatalf("outcomes = %v", got)
	}
	// Re-approval of other code between plan and send is refused as well.
	h = newGatedHarness(t, stageMockRunning, "mock")
	h.onIssue = func() { h.reg.set(func(f *fakeRegistry) { f.sha = strings.Repeat("b", 40) }) }
	h.touch()
	h.assertNothingSent("sha changed after planning")
	if got := h.outcomes(); len(got) != 1 || got[0] != reasonSHAMismatch+":" {
		t.Fatalf("outcomes = %v", got)
	}
}

func TestRegistryUnreadableRefusesNewSends(t *testing.T) {
	h := newGatedHarness(t, stageMockRunning, "mock")
	h.reg.set(func(f *fakeRegistry) { f.status = http.StatusBadGateway })
	h.touch()
	h.assertNothingSent("registry down before planning")
	if h.issues.Load() != 0 {
		t.Fatal("unreadable registry reached issuance")
	}
	h = newGatedHarness(t, stageMockRunning, "mock")
	h.onIssue = func() { h.reg.set(func(f *fakeRegistry) { f.status = http.StatusBadGateway }) }
	h.touch()
	h.assertNothingSent("registry down before the send")
	if got := h.outcomes(); len(got) != 1 || got[0] != reasonUnreadable+":" {
		t.Fatalf("outcomes = %v", got)
	}
}

func TestRegistryStageNeverReachesTheOtherRoute(t *testing.T) {
	// A mock run never sends for a live strategy, and a live run (with a live
	// plan) never sends for a mock_running one: no issuance, no child POST.
	for _, c := range []struct{ mode, stage string }{{"mock", stageLive}, {"live", stageMockRunning}} {
		h := newGatedHarness(t, c.stage, c.mode)
		if c.mode == "live" {
			h.plan = levelV3LivePlan(t)
		}
		h.touch()
		if h.issues.Load() != 0 {
			t.Errorf("%s run with stage %s reached issuance", c.mode, c.stage)
		}
		h.assertNothingSent(c.mode + " with " + c.stage)
	}
}

func levelV3LivePlan(t *testing.T) v3LevelPlan {
	t.Helper()
	return levelV3LivePlanAt(t, "70000")
}

// levelV3LivePlanAt is the live buy plan with its trigger and lower bound at price.
func levelV3LivePlanAt(t *testing.T, price string) v3LevelPlan {
	t.Helper()
	body := `{"plan_id":4,"batch_id":1,"plan_version":2,"symbol":"005930","state":"active","quote_currency":"KRW","session":"krx_regular","venue":"KRX","side":"buy","account_type":"live","horizon":"short","mock_only":false,"v2_source":"stored","expiry":"2026-12-10T06:30:00Z","quantity":"2","trigger":{"kind":"ask_at_or_below","params":{"session":"krx_regular","venue":"KRX","max_quote_age_seconds":"2","price":"` + price + `"}},"order_price":{"method":"limit_at_plan","lower_bound":"` + price + `","upper_bound":"70200"}}`
	var row planRowV2
	if err := json.Unmarshal([]byte(body), &row); err != nil {
		t.Fatal(err)
	}
	if _, ok := compileV3LevelPlan(row); ok {
		t.Fatal("a live plan compiled as a mock plan")
	}
	p, ok := compileV3LevelPlanFor(row, true)
	if !ok {
		t.Fatal("live plan did not compile")
	}
	mock := levelV3TestPlan(t, "buy")
	if _, ok := compileV3LevelPlanFor(mock.row, true); ok {
		t.Fatal("a mock plan compiled as a live plan")
	}
	return p
}

func TestRegistryLiveStageSendsThroughE1(t *testing.T) {
	h := newGatedHarness(t, stageLive, "live")
	h.plan = levelV3LivePlan(t)
	h.touch()
	if h.issues.Load() != 1 || h.children.Load() != 1 {
		t.Fatalf("approved live strategy: issues %d, children %d", h.issues.Load(), h.children.Load())
	}
}

func TestRegistryE1GateOffRefusalIsRecordedAndNeverResent(t *testing.T) {
	t.Run("child refused", func(t *testing.T) {
		h := newGatedHarness(t, stageLive, "live")
		h.plan = levelV3LivePlan(t)
		h.childAnswer.Store(`{"status":"refused","reason":"kis_live_gate_disabled"}`)
		h.touch()
		for range 3 {
			h.now = h.now.Add(registryRetry + time.Second)
			h.touch()
		}
		if h.children.Load() != 1 || h.issues.Load() != 1 {
			t.Fatalf("refused child resent: issues %d, children %d", h.issues.Load(), h.children.Load())
		}
		if got := h.outcomes(); len(got) != 1 || got[0] != "e1_refused:kis_live_gate_disabled" {
			t.Fatalf("outcomes = %v", got)
		}
		if !h.marker() {
			t.Fatal("the consumed child reservation was released")
		}
	})
	t.Run("issuance refused", func(t *testing.T) {
		h := newGatedHarness(t, stageLive, "live")
		h.plan = levelV3LivePlan(t)
		h.issueRefusal.Store("account_type_not_mock")
		h.touch()
		for range 3 {
			h.now = h.now.Add(registryRetry + time.Second)
			h.touch()
		}
		if h.issues.Load() != 1 {
			t.Fatalf("refused issuance retried %d times", h.issues.Load())
		}
		h.assertNothingSent("issuance refused")
		if got := h.outcomes(); len(got) != 1 || got[0] != "e1_refused:account_type_not_mock" {
			t.Fatalf("outcomes = %v", got)
		}
	})
	t.Run("gate closed at the route", func(t *testing.T) {
		h := newGatedHarness(t, stageLive, "live")
		h.plan = levelV3LivePlan(t)
		h.issueHTTP.Store(http.StatusForbidden)
		h.touch()
		for range 3 {
			h.now = h.now.Add(registryRetry + time.Second)
			h.touch()
		}
		if h.issues.Load() != 1 {
			t.Fatalf("HTTP 403 issuance retried %d times", h.issues.Load())
		}
		h.assertNothingSent("HTTP 403")
		if got := h.outcomes(); len(got) != 1 || got[0] != "e1_refused:http_403" {
			t.Fatalf("outcomes = %v", got)
		}
	})
	t.Run("transport failure is still retried", func(t *testing.T) {
		h := newGatedHarness(t, stageLive, "live")
		h.plan = levelV3LivePlan(t)
		h.issueHTTP.Store(http.StatusServiceUnavailable)
		h.touch()
		h.now = h.now.Add(2 * time.Second)
		h.issueHTTP.Store(0)
		h.touch()
		if h.issues.Load() != 2 || h.children.Load() != 1 {
			t.Fatalf("issues %d, children %d", h.issues.Load(), h.children.Load())
		}
	})
}

func TestRegistryShadowRecordsRefusalAndNeverSends(t *testing.T) {
	h := newGatedHarness(t, "paused", "shadow")
	h.runner.at = nil
	h.touch()
	if got := h.outcomes(); len(got) != 1 || got[0] != reasonStageChanged+":" {
		t.Fatalf("outcomes = %v", got)
	}
	h.reg.set(func(f *fakeRegistry) { f.stage = stageLive })
	h.now = h.now.Add(registryRetry + time.Second)
	h.touch()
	if got := h.outcomes(); len(got) != 2 || got[1] != "shadow:" || h.issues.Load()+h.children.Load() != 0 {
		t.Fatalf("outcomes = %v, requests %d", got, h.issues.Load()+h.children.Load())
	}
}

// Cancels and exit sells only reduce exposure, so a registry that cannot be
// read stops new entries and nothing else.
func TestRegistryUnreadableStillCancelsAndExits(t *testing.T) {
	p, books := levelFixtures(t)
	inner := &scriptedLevelGateway{}
	f, url := newFakeRegistry(t, stageMockRunning)
	e := testLevelExecutor(p, inner)
	e.gateway = gatedLevelGateway{inner, testRegistryGate(t, url, "mock")}
	ctx := context.Background()
	step := func(index int, silent bool, count int) {
		t.Helper()
		book := &books[index]
		if silent {
			book = nil
		}
		if err := e.stepSolo(ctx, books[index].At, book); err != nil {
			t.Fatal(err)
		}
		if len(inner.sent) != count {
			t.Fatalf("book %d: children = %+v, want %d", index, inner.sent, count)
		}
	}
	step(1, false, 1) // the entry is approved and sent
	inner.views[entryLeg].FilledQty = 2
	f.set(func(f *fakeRegistry) { f.status = http.StatusInternalServerError })
	step(2, false, 2) // the target sell for the filled shares
	step(5, true, 3)  // expiry cancels the working entry
	if inner.sent[2].Action != exec.ActCancel {
		t.Fatalf("expiry child = %+v", inner.sent[2])
	}
	inner.terminal[entryLeg] = true
	step(6, false, 4) // the stop cancels the working target
	if inner.sent[3].Action != exec.ActCancel {
		t.Fatalf("stop cancellation = %+v", inner.sent[3])
	}
	inner.views[targetLeg].FilledQty, inner.terminal[targetLeg] = 1, true
	step(8, false, 5) // the stop sell
	if c := inner.sent[4]; c.Action != exec.ActSubmit || c.Price < testStopFloor {
		t.Fatalf("stop child = %+v", c)
	}
}

func TestRegistryUnreadableHoldsLevelEntryUntilReadable(t *testing.T) {
	p, books := levelFixtures(t)
	inner := &scriptedLevelGateway{unknown: true}
	f, url := newFakeRegistry(t, stageMockRunning)
	f.set(func(f *fakeRegistry) { f.status = http.StatusInternalServerError })
	e := testLevelExecutor(p, inner)
	e.gateway = gatedLevelGateway{inner, testRegistryGate(t, url, "mock")}
	ctx := context.Background()
	for range 2 {
		if err := e.stepSolo(ctx, books[1].At, &books[1]); err != nil {
			t.Fatal(err)
		}
	}
	if len(inner.sent) != 0 {
		t.Fatalf("entry sent with an unreadable registry: %+v", inner.sent)
	}
	f.set(func(f *fakeRegistry) { f.status = 0 })
	if err := e.stepSolo(ctx, books[1].At, &books[1]); err != nil {
		t.Fatal(err)
	}
	if len(inner.sent) != 1 || inner.sent[0].Action != exec.ActSubmit {
		t.Fatalf("held entry was not sent once the registry answered: %+v", inner.sent)
	}
}

func TestRegistryRefusedLevelEntryIsNotSent(t *testing.T) {
	for name, edit := range map[string]func(*fakeRegistry){
		"paused":       func(f *fakeRegistry) { f.stage = "paused" },
		"other code":   func(f *fakeRegistry) { f.sha = strings.Repeat("c", 40) },
		"live stage":   func(f *fakeRegistry) { f.stage = stageLive },
		"not listed":   func(f *fakeRegistry) { f.stage = "" },
		"stage change": func(f *fakeRegistry) { f.stage = "backtest_passed" },
	} {
		p, books := levelFixtures(t)
		inner := &scriptedLevelGateway{}
		f, url := newFakeRegistry(t, stageMockRunning)
		edit(f)
		e := testLevelExecutor(p, inner)
		e.gateway = gatedLevelGateway{inner, testRegistryGate(t, url, "mock")}
		if err := e.stepSolo(context.Background(), books[1].At, &books[1]); err != nil {
			t.Fatal(err)
		}
		if len(inner.sent) != 0 || !e.legs()[entryLeg].SubmitRefused {
			t.Errorf("%s: sent %+v, state %+v", name, inner.sent, e.state)
		}
	}
}

func TestRunRegistryFlags(t *testing.T) {
	run := func(args ...string) (int, string) {
		var out, errOut bytes.Buffer
		rc := Run(context.Background(), args, strings.NewReader(""), &out, &errOut)
		return rc, errOut.String()
	}
	if rc, msg := run("-strategy-id", "x", "-qty", "1", "-watchlist-fixture", "testdata/watchlist.json"); rc != 1 || !strings.Contains(msg, "level and level_plan only") {
		t.Errorf("trend-breakout with registry flags: rc %d %q", rc, msg)
	}
	if rc, msg := run("-strategy", "level_plan", "-mode", "dry", "-strategy-id", "x", "-level-plans-fixture", "testdata/level-plans.json"); rc != 1 || !strings.Contains(msg, "shadow, mock and live") {
		t.Errorf("dry with registry flags: rc %d %q", rc, msg)
	}
	if rc, msg := run("-strategy", "level_plan", "-mode", "shadow", "-strategy-id", "x", "-level-plans-fixture", "testdata/level-plans.json"); rc != 1 || !strings.Contains(msg, "strategy registry requires") {
		t.Errorf("incomplete registry flags: rc %d %q", rc, msg)
	}
	// Live sends need the confirm flag, the live opt-in and the registry.
	t.Setenv("STRATRUN_TEST_REGISTRY_TOKEN", testRegistryToken)
	registry := []string{"-strategy-registry-url", "http://127.0.0.1:1" + strategyRegistryPath, "-strategy-registry-token-env", "STRATRUN_TEST_REGISTRY_TOKEN", "-strategy-id", "x"}
	base := []string{"-strategy", "level_plan", "-mode", "live", "-redis", "redis://127.0.0.1:1", "-level-plans-url", "http://127.0.0.1:1" + levelPlansPath,
		"-journal-dir", t.TempDir(), "-gateway-url", "http://127.0.0.1:1" + levelChildrenPath, "-gateway-token-env", "STRATRUN_TEST_REGISTRY_TOKEN"}
	for name, args := range map[string][]string{
		"no confirm":    append(append(append([]string{}, base...), "-allow-live"), registry...),
		"no allow-live": append(append(append([]string{}, base...), "-confirm"), registry...),
		"no registry":   append(append([]string{}, base...), "-confirm", "-allow-live"),
	} {
		if rc, msg := run(args...); rc != 1 || !strings.Contains(msg, "level_plan live requires") {
			t.Errorf("live %s: rc %d %q", name, rc, msg)
		}
	}
}
