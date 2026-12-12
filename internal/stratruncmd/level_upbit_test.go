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
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/exec/e1"
)

// The fake AT below speaks the hk 8500 contract (auto_trader #3014): the v2
// plans read and registry config for market=upbit, the level plan issue route
// and the upbit_live child on /execution-intents/children.

const (
	upbitIssuePath   = "/execution-intents/level-plans/7/versions/2/intents"
	upbitIssueOK     = "lp:7:2"
	upbitBuyID       = "aaaaaaaa-1111-5222-8333-123456789abc"
	upbitStopID      = "bbbbbbbb-1111-5222-8333-123456789abc"
	upbitTargetID    = "cccccccc-1111-5222-8333-123456789abc"
	upbitAccepted    = `{"status":"accepted","reason":null,"child_id":"c","broker_order_id":"uuid-1","result":null,"outcome_not_recorded":false}`
	upbitBuyTrigger  = `"trigger":{"kind":"ask_at_or_below","params":{"quote_field":"best_ask","comparison":"lte","price":"100000000","session":"crypto_24h","venue":"UPBIT","max_quote_age_seconds":"5"}},"order_price":{"method":"limit_at_plan","lower_bound":"100000000","upper_bound":"102000000","params":{}},"invalidation_price":"94000000","stop_price":null,"sell_target_price":null`
	upbitSellTrigger = `"trigger":{"kind":"bid_target_or_stop","params":{"quote_field":"best_bid","target_price":"110000000","stop_price":"97000000","min_bid_depth":"0.01","session":"crypto_24h","venue":"UPBIT","max_quote_age_seconds":"5"}},"order_price":{"method":"limit_at_bid","lower_bound":"96030000","upper_bound":"110000000","params":{"stop_price":"97000000","max_slippage_bps":"100"}},"invalidation_price":null,"stop_price":"97000000","sell_target_price":"110000000"`
)

func upbitRowJSON(side string, expiry time.Time) string {
	rule := upbitBuyTrigger
	if side == "reduce" {
		rule = upbitSellTrigger
	}
	return fmt.Sprintf(`{"plan_id":7,"batch_id":3,"plan_version":2,"scoring_run_id":"11111111-1111-4111-8111-111111111111","scoring_board":"buy","scoring_rank":1,"scoring_score":"0.9","symbol":"KRW-BTC","state":"active","reason_code":null,"rationale_codes":[],"quote_currency":"KRW","session":"crypto_24h","venue":"UPBIT","account_type":"live","side":%q,"rule_version":"level-plan-v1","horizon":"short","v2_source":"stored",%s,"quantity":"0.01","notional":"1000000","expiry":%q,"long_horizon":null,"mock_only":false,"budget":"1000000","budget_source":"watchlist","data_cutoff":"2026-12-01T00:00:00Z","last_bar_at":null,"atr":null,"support_price":null,"resistance_price":null,"reason_detail":null,"held":null,"input_sha256":"00"}`,
		side, rule, expiry.UTC().Format(time.RFC3339))
}

// upbitEntry is one issued or replayed intent as the Upbit issue route lists it.
func upbitEntry(leg, status, id, quantity string, limit int64, orderPrice string, expires time.Time) string {
	if leg != "null" {
		leg = fmt.Sprintf("%q", leg)
	}
	return fmt.Sprintf(`{"leg":%s,"status":%q,"intent_id":%q,"journal_key":"lps:%s","expires_at":%q,"max_quantity":%q,"limit_price_krw":%d,"order_price":%s,"max_quantity_decimal":%q}`,
		leg, status, id, id, expires.UTC().Format(time.RFC3339Nano), quantity, limit, orderPrice, quantity)
}

func upbitRefusal(leg, reason string) string {
	if leg != "null" {
		leg = fmt.Sprintf("%q", leg)
	}
	return fmt.Sprintf(`{"leg":%s,"status":"refused","reason":%q,"detail":{}}`, leg, reason)
}

// upbitBook is one recorder orderbook line, in the venue's double notation.
func upbitBook(symbol string, at time.Time, bid, bidSize, ask, askSize string) string {
	return fmt.Sprintf(`{"kind":"orderbook","market":%q,"exchange_timestamp":%d,"received_at":%q,"raw":{"type":"orderbook","code":%q,"timestamp":%d,"orderbook_units":[{"ask_price":%s,"bid_price":%s,"ask_size":%s,"bid_size":%s}],"stream_type":"REALTIME"}}`,
		symbol, at.UnixMilli(), at.UTC().Format(time.RFC3339Nano), symbol, at.UnixMilli(), ask, bid, askSize, bidSize)
}

type fakeUpbitAT struct {
	t   *testing.T
	url string

	mu                   sync.Mutex
	side, row, stage     string
	market               string // the registry entry's markets list
	entry                func(leg string) string
	issueHTTP, childHTTP int
	childAnswer          string
	issues, children     []string // request bodies
	childKeys            []string
	reads                int // plans and registry GETs
}

func newFakeUpbitAT(t *testing.T, side string, expiry time.Time) *fakeUpbitAT {
	t.Helper()
	f := &fakeUpbitAT{t: t, side: side, row: upbitRowJSON(side, expiry), stage: stageLive, market: "upbit", childAnswer: upbitAccepted}
	srv := httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(srv.Close)
	f.url = srv.URL
	old := strategyCodeSHA
	strategyCodeSHA = testRegistrySHA
	t.Cleanup(func() { strategyCodeSHA = old })
	t.Setenv("STRATRUN_TEST_PLANS_TOKEN", "plans-token")
	t.Setenv("STRATRUN_TEST_REGISTRY_TOKEN", testRegistryToken)
	t.Setenv("STRATRUN_TEST_GATEWAY_TOKEN", "gateway-token")
	return f
}

func (f *fakeUpbitAT) serve(w http.ResponseWriter, req *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	body, _ := io.ReadAll(req.Body)
	route := req.Method + " " + req.URL.RequestURI()
	switch route {
	case "GET " + levelPlansPath + "?market=upbit":
		f.reads++
		if req.Header.Get(levelPlansTokenHeader) != "plans-token" {
			f.t.Error("wrong plans token")
		}
		fmt.Fprintf(w, `{"success":true,"schema_version":"level-plans/v2","market":"upbit","batch_id":3,"scoring_run_id":null,"generated_at":"2026-12-01T00:00:00Z","cutoff_at":"2026-12-01T00:00:00Z","session_date":"2026-12-01","rules_version":"level-plan-v1","params":{},"watchlist_state":"ok","warnings":[],"plan_count":1,"plans":[%s]}`, f.row)
	case "GET " + strategyRegistryPath + "?market=upbit":
		f.reads++
		if req.Header.Get(strategyRegistryTokenHeader) != testRegistryToken {
			f.t.Error("wrong registry token")
		}
		strategies := ""
		if f.stage != "" {
			strategies = fmt.Sprintf(`{"strategy_id":%q,"code_sha":%q,"markets":[%q],"stage":%q,"version":1}`, testRegistryID, testRegistrySHA, f.market, f.stage)
		}
		fmt.Fprintf(w, `{"market":"upbit","market_budget_krw":"1000000","watchlist":[],"strategies":[%s]}`, strategies)
	case "POST " + upbitIssuePath:
		if req.Header.Get(e1.DefaultTokenHeader) != "gateway-token" || req.Header.Get(e1.ConfirmHeader) != upbitIssueOK ||
			req.Header.Get("Content-Type") != "application/json" {
			f.t.Errorf("wrong issue headers: %v", req.Header)
		}
		f.issues = append(f.issues, string(body))
		if f.issueHTTP != 0 {
			w.WriteHeader(f.issueHTTP)
			return
		}
		leg := "null"
		var in levelIssueBody
		if err := json.Unmarshal(body, &in); err != nil {
			f.t.Errorf("issue body %s: %v", body, err)
		} else if len(in.Legs) == 1 {
			leg = in.Legs[0].Leg
		}
		fmt.Fprintf(w, `{"plan_id":7,"plan_version":2,"market":"upbit","symbol":"KRW-BTC","side":%q,"intents":[%s]}`, f.side, f.entry(leg))
	case "POST " + levelChildrenPath:
		if req.Header.Get(e1.DefaultTokenHeader) != "gateway-token" || req.Header.Get("Content-Type") != "application/json" {
			f.t.Errorf("wrong child headers: %v", req.Header)
		}
		f.children = append(f.children, string(body))
		f.childKeys = append(f.childKeys, req.Header.Get(e1.ConfirmHeader))
		if f.childHTTP != 0 {
			w.WriteHeader(f.childHTTP)
			return
		}
		fmt.Fprint(w, f.childAnswer)
	default:
		f.t.Errorf("unexpected request %s", route)
		w.WriteHeader(http.StatusNotFound)
	}
}

func (f *fakeUpbitAT) set(change func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	change()
}

func (f *fakeUpbitAT) sent() (issues, children, keys []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.issues), slices.Clone(f.children), slices.Clone(f.childKeys)
}

// args is a complete live command line against the fake.
func (f *fakeUpbitAT) args(journal string) []string {
	return []string{"-strategy", "level", "-market", "upbit",
		"-level-plans-url", f.url + levelPlansPath, "-registry-token-env", "STRATRUN_TEST_PLANS_TOKEN",
		"-strategy-registry-url", f.url + strategyRegistryPath, "-strategy-registry-token-env", "STRATRUN_TEST_REGISTRY_TOKEN",
		"-strategy-id", testRegistryID, "-gateway-url", f.url + levelChildrenPath,
		"-gateway-token-env", "STRATRUN_TEST_GATEWAY_TOKEN", "-journal-dir", journal,
		"-mode", "live", "-confirm", "-allow-live"}
}

// upbitHarness drives the runner with recorder lines on a controlled clock.
type upbitHarness struct {
	t       *testing.T
	at      *fakeUpbitAT
	plan    v3LevelPlan
	now     time.Time
	journal string
	log     bytes.Buffer
	runner  *levelPlanRunner
}

var upbitStart = time.Date(2026, 12, 6, 3, 0, 0, 0, time.UTC) // a Sunday: Upbit trades

func newUpbitHarness(t *testing.T, side string) *upbitHarness {
	t.Helper()
	h := &upbitHarness{t: t, at: newFakeUpbitAT(t, side, upbitStart.Add(72*time.Hour)), now: upbitStart, journal: t.TempDir()}
	var row planRowV2
	if err := json.Unmarshal([]byte(h.at.row), &row); err != nil {
		t.Fatal(err)
	}
	var ok bool
	if h.plan, ok = compileUpbitLevelPlan(row); !ok {
		t.Fatal("upbit plan did not compile")
	}
	h.restart()
	return h
}

// restart replaces the runner, keeping the journal directory and the fake AT.
func (h *upbitHarness) restart() {
	h.t.Helper()
	client, err := newLevelPlanAT(h.at.url+levelChildrenPath, "gateway-token")
	if err != nil {
		h.t.Fatal(err)
	}
	h.t.Cleanup(client.http.CloseIdleConnections)
	gate, err := newRegistryGate(options{market: upbitMarket, mode: "live", strategyID: testRegistryID,
		strategyRegistry: h.at.url + strategyRegistryPath, strategyRegistryTokenEnv: "STRATRUN_TEST_REGISTRY_TOKEN"})
	if err != nil {
		h.t.Fatal(err)
	}
	h.runner = &levelPlanRunner{at: client, gate: gate, journal: h.journal, maxAge: 3 * time.Second, warn: io.Discard,
		log: json.NewEncoder(&h.log), superseded: make(map[string]int64), now: func() time.Time { return h.now }}
}

func (h *upbitHarness) handle(line string) error {
	h.t.Helper()
	event, err := decodeLine([]byte(line))
	if err != nil || event.book == nil {
		h.t.Fatalf("recorder line did not decode to a book: %v", err)
	}
	return h.runner.handle(context.Background(), h.plan, event)
}

// quote advances the clock by step and delivers a book observed at that instant.
func (h *upbitHarness) quote(step time.Duration, bid, bidSize, ask string) {
	h.t.Helper()
	h.now = h.now.Add(step)
	if err := h.handle(upbitBook("KRW-BTC", h.now, bid, bidSize, ask, "0.5")); err != nil {
		h.t.Fatal(err)
	}
}

// buy and stop are quotes that fire the buy row and the reduce row's stop leg.
func (h *upbitHarness) buy(step time.Duration) {
	h.quote(step, "99998000.0", "0.25", "99999000.0")
}

func (h *upbitHarness) stop(step time.Duration) {
	h.quote(step, "96900000.0", "0.25", "96901000.0")
}

func (h *upbitHarness) records() []string {
	h.t.Helper()
	var out []string
	for _, line := range strings.Split(strings.TrimSpace(h.log.String()), "\n") {
		if line == "" {
			continue
		}
		var rec levelPlanRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			h.t.Fatal(err)
		}
		out = append(out, strings.Join([]string{rec.Leg, rec.Outcome, rec.Reason}, ":"))
	}
	return out
}

func (h *upbitHarness) want(issues, children int, records ...string) {
	h.t.Helper()
	gotIssues, gotChildren, _ := h.at.sent()
	if len(gotIssues) != issues || len(gotChildren) != children || !slices.Equal(h.records(), records) {
		h.t.Fatalf("issues %d children %d records %v; want %d %d %v",
			len(gotIssues), len(gotChildren), h.records(), issues, children, records)
	}
}

func TestUpbitLiveBuyOverTheRecorderSendsOneChild(t *testing.T) {
	now := time.Now()
	f := newFakeUpbitAT(t, "buy", now.Add(72*time.Hour))
	expires := now.Add(time.Hour)
	issued := false
	f.entry = func(string) string {
		status := "issued"
		if issued {
			status = "existing"
		}
		issued = true
		// AT binds its own fresh best ask, floored to the tick, below the plan.
		return upbitEntry("null", status, upbitBuyID, "0.01000000", 99_998_000, "null", expires)
	}
	journal := t.TempDir()
	feed := func() string {
		at := time.Now().Add(-100 * time.Millisecond)
		trigger := func() string {
			at = at.Add(time.Millisecond)
			return upbitBook("KRW-BTC", at, "99998000.0", "0.25", "99999000.0", "0.5")
		}
		mark := func(kind string) string {
			return fmt.Sprintf(`{"kind":%q,"market":"KRW-BTC","received_at":%q}`, kind, at.UTC().Format(time.RFC3339Nano))
		}
		// A duplicate trigger, then a recorder reconnect and the trigger again.
		return strings.Join([]string{mark("connected"), trigger(), trigger(), mark("gap"), mark("connected"), mark("heartbeat"), trigger()}, "\n") + "\n"
	}
	var out, warn bytes.Buffer
	if code := Run(t.Context(), f.args(journal), strings.NewReader(feed()), &out, &warn); code != 0 {
		t.Fatalf("exit %d: %s", code, &warn)
	}
	issues, children, keys := f.sent()
	want := `{"action":"submit","intent_id":"` + upbitBuyID + `","idempotency_key":"lps:` + upbitBuyID +
		`","quantity_decimal":"0.01000000","limit_price_krw":99998000}`
	if !slices.Equal(issues, []string{"{}"}) || !slices.Equal(children, []string{want}) ||
		!slices.Equal(keys, []string{"lps:" + upbitBuyID}) || out.Len() != 0 || !strings.Contains(warn.String(), "accepted") {
		t.Fatalf("issues %q children %q keys %q records %s warnings %s", issues, children, keys, &out, &warn)
	}
	if _, err := os.Stat(filepath.Join(journal, "lps:"+upbitBuyID)); err != nil {
		t.Fatalf("no reservation for the sent child: %v", err)
	}
	// A restarted runner asks again, gets the same key and sends nothing.
	if code := Run(t.Context(), f.args(journal), strings.NewReader(feed()), &out, &warn); code != 0 {
		t.Fatalf("restart exit %d: %s", code, &warn)
	}
	if issues, children, _ := f.sent(); len(issues) != 2 || len(children) != 1 {
		t.Fatalf("after restart: issues %d, children %d", len(issues), len(children))
	}
}

func TestUpbitReduceLegsIssueAndSend(t *testing.T) {
	for _, c := range []struct {
		leg, bid, bidSize, issueBid, issueSize, id string
		limit                                      int64
	}{
		{"stop", "96900000.0", "0.0025", "96900000", "0.0025", upbitStopID, 96_900_000},
		// Below the plan's order price floor the stop rests at the floor.
		{"stop", "95000000.0", "0.25", "95000000", "0.25", upbitStopID, 96_030_000},
		{"target", "110005000.0", "0.0125", "110005000", "0.0125", upbitTargetID, 110_000_000},
	} {
		t.Run(c.leg+" "+c.bid, func(t *testing.T) {
			h := newUpbitHarness(t, "reduce")
			h.at.entry = func(leg string) string {
				// Less than the plan quantity: AT caps by the sellable holding.
				return upbitEntry(leg, "issued", c.id, "0.00750000", c.limit, fmt.Sprint(c.limit), h.now.Add(time.Hour))
			}
			h.quote(0, c.bid, c.bidSize, "111000000.0")
			h.quote(time.Second, c.bid, c.bidSize, "111000000.0")
			h.restart()
			h.quote(time.Second, c.bid, c.bidSize, "111000000.0")
			h.want(2, 1)
			issues, children, keys := h.at.sent()
			body := fmt.Sprintf(`{"delivery":"trigger","legs":[{"leg":%q,"quote":{"session":"crypto_24h","venue":"UPBIT","observed_at":%q,"best_bid":%q,"bid_depth":%q}}]}`,
				c.leg, upbitStart.Format(time.RFC3339Nano), c.issueBid, c.issueSize)
			child := fmt.Sprintf(`{"action":"submit","intent_id":%q,"idempotency_key":"lps:%s","quantity_decimal":"0.00750000","limit_price_krw":%d}`, c.id, c.id, c.limit)
			if issues[0] != body || children[0] != child || keys[0] != "lps:"+c.id {
				t.Fatalf("issue %s\nchild %s key %s", issues[0], children[0], keys[0])
			}
		})
	}
}

func TestUpbitReplayedStopIsSentAtItsStoredPrice(t *testing.T) {
	h := newUpbitHarness(t, "reduce")
	// An earlier quote stored the intent at 96,950,000; the bid has since fallen.
	h.at.entry = func(leg string) string {
		return upbitEntry(leg, "existing", upbitStopID, "0.01000000", 96_950_000, "96950000", h.now.Add(time.Hour))
	}
	h.stop(0)
	h.want(1, 1)
	if _, children, _ := h.at.sent(); !strings.HasSuffix(children[0], `"limit_price_krw":96950000}`) {
		t.Fatalf("child %s", children[0])
	}
}

func TestUpbitIssueRefusalIsRecordedAndNotRetried(t *testing.T) {
	for _, reason := range []string{"strategy_not_live", "strategy_unavailable", "upbit_live_disabled", "cash_unknown",
		"not_funded", "plan_version_stale", "prior_intent_unsettled", "prior_order_status_unknown", "account_busy", "quote_stale", "http_403"} {
		t.Run(reason, func(t *testing.T) {
			h := newUpbitHarness(t, "buy")
			h.at.entry = func(string) string { return upbitRefusal("null", reason) }
			if reason == "http_403" {
				h.at.issueHTTP = http.StatusForbidden
			}
			h.buy(0)
			h.buy(time.Second)
			h.buy(registryRetry)
			h.buy(time.Hour)
			h.want(1, 0, "entry:e1_refused:"+reason)
		})
	}
}

func TestUpbitReduceRefusalSendsNothingAndReusesTheKey(t *testing.T) {
	h := newUpbitHarness(t, "reduce")
	h.at.entry = func(leg string) string { return upbitRefusal(leg, "prior_intent_unsettled") }
	h.stop(0)
	h.stop(time.Second)
	h.stop(time.Second)
	// AT's cancel-then-retry order: the leg asks again on the same issue path,
	// writes the reason once and sends nothing until AT issues.
	h.want(3, 0, "stop:e1_refused:prior_intent_unsettled")
	h.at.set(func() {
		h.at.entry = func(leg string) string {
			return upbitEntry(leg, "issued", upbitStopID, "0.01000000", 96_900_000, "96900000", h.now.Add(time.Hour))
		}
	})
	h.stop(time.Second)
	h.want(4, 1, "stop:e1_refused:prior_intent_unsettled")
}

// Reading the recorder's receive time for the level runner must not change how
// trend-breakout orders Upbit books: by exchange time, as before.
func TestUpbitBooksKeepExchangeOrderForOtherStrategies(t *testing.T) {
	w := &bookWitness{}
	i := Instrument{"upbit", "UPBIT", "KRW-BTC"}
	r := runner{strategy: w, watch: watchlist{i: {}}, lastBook: make(map[Instrument]time.Time)}
	line := upbitBook("KRW-BTC", upbitStart, "99998000.0", "0.25", "99999000.0", "0.5")
	later := strings.Replace(line, `"received_at":"`+upbitStart.Format(time.RFC3339Nano),
		`"received_at":"`+upbitStart.Add(time.Second).Format(time.RFC3339Nano), 1)
	if later == line {
		t.Fatal("received_at was not moved")
	}
	for _, input := range []string{line, later} {
		event, err := decodeLine([]byte(input))
		if err != nil {
			t.Fatal(err)
		}
		if err := r.handle(event); err != nil {
			t.Fatal(err)
		}
	}
	if len(w.books) != 1 {
		t.Fatalf("books = %+v", w.books)
	}
}

func TestUpbitLostStopAnswerHoldsTheTarget(t *testing.T) {
	h := newUpbitHarness(t, "reduce")
	h.at.issueHTTP = http.StatusServiceUnavailable
	h.at.entry = func(string) string { return "" }
	h.stop(0)
	h.at.set(func() { h.at.issueHTTP = 0 })
	target := func(step time.Duration) { h.quote(step, "110000000.0", "1", "110001000.0") }
	target(time.Second)
	reads := h.at.reads
	for range 5 {
		target(100 * time.Millisecond)
	}
	h.want(1, 0, "target:target_held:stop_unsent")
	if h.at.reads != reads {
		t.Fatalf("a held target read the registry %d more times within a second", h.at.reads-reads)
	}
}

func TestUpbitChildIsNeverSentTwice(t *testing.T) {
	for _, c := range []struct {
		name, answer string
		status       int
		records      []string
	}{
		{"refused", `{"status":"refused","reason":"upbit_live_disabled","outcome_not_recorded":false}`, 0, []string{"entry:e1_refused:upbit_live_disabled"}},
		{"gate closed at the route", "", http.StatusForbidden, []string{"entry:e1_refused:http_403"}},
		{"uncertain", `{"status":"uncertain","reason":null,"outcome_not_recorded":false}`, 0, nil},
		{"accepted but unrecorded", `{"status":"accepted","outcome_not_recorded":true}`, 0, nil},
		{"server error", "", http.StatusServiceUnavailable, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newUpbitHarness(t, "buy")
			h.at.entry = func(string) string {
				return upbitEntry("null", "existing", upbitBuyID, "0.01000000", 100_000_000, "null", upbitStart.Add(time.Hour))
			}
			h.at.childAnswer, h.at.childHTTP = c.answer, c.status
			h.buy(0)
			h.buy(time.Second)
			h.buy(registryRetry)
			h.want(1, 1, c.records...)
			h.restart()
			h.buy(time.Second)
			h.buy(registryRetry)
			if _, children, _ := h.at.sent(); len(children) != 1 {
				t.Fatalf("restart resent the child: %d POSTs", len(children))
			}
			if _, err := os.Stat(filepath.Join(h.journal, "lps:"+upbitBuyID)); err != nil {
				t.Fatalf("the reservation was released: %v", err)
			}
		})
	}
}

func TestUpbitUnapprovedStrategyMakesNoRequest(t *testing.T) {
	for _, side := range []string{"buy", "reduce"} {
		for _, c := range []struct{ stage, market string }{
			{"", "upbit"}, {"paused", "upbit"}, {stageMockRunning, "upbit"}, {"live_candidate", "upbit"}, {stageLive, "kr"},
		} {
			t.Run(side+" "+c.stage+" "+c.market, func(t *testing.T) {
				h := newUpbitHarness(t, side)
				h.at.stage, h.at.market = c.stage, c.market
				fire, leg := h.buy, "entry"
				if side == "reduce" {
					fire, leg = h.stop, "stop"
				}
				fire(0)
				fire(time.Second)
				fire(registryRetry)
				h.want(0, 0, leg+":"+reasonStageChanged+":")
			})
		}
	}
}

func TestUpbitRegistryChangeAfterIssueHoldsTheReduceChild(t *testing.T) {
	h := newUpbitHarness(t, "reduce")
	h.at.entry = func(leg string) string {
		h.at.stage = "paused" // the operator pauses while AT answers
		return upbitEntry(leg, "issued", upbitStopID, "0.01000000", 96_900_000, "96900000", h.now.Add(time.Hour))
	}
	h.stop(0)
	h.want(1, 0, "stop:"+reasonStageChanged+":")
	if _, err := os.Stat(filepath.Join(h.journal, "lps:"+upbitStopID)); err == nil {
		t.Fatal("an unsent child kept its reservation")
	}
}

func TestUpbitIntentOutsideThePlanIsNotSent(t *testing.T) {
	later := upbitStart.Add(time.Hour)
	for _, c := range []struct{ name, side, entry string }{
		{"buy above the plan", "buy", upbitEntry("null", "issued", upbitBuyID, "0.01000000", 100_001_000, "null", later)},
		{"buy off the tick", "buy", upbitEntry("null", "issued", upbitBuyID, "0.01000000", 99_999_500, "null", later)},
		{"size above the plan", "buy", upbitEntry("null", "issued", upbitBuyID, "0.01000001", 100_000_000, "null", later)},
		{"expiry past a day", "buy", upbitEntry("null", "issued", upbitBuyID, "0.01000000", 100_000_000, "null", upbitStart.Add(25*time.Hour))},
		{"new stop at another price", "reduce", upbitEntry("stop", "issued", upbitStopID, "0.01000000", 96_950_000, "96950000", later)},
		{"stop below the floor", "reduce", upbitEntry("stop", "existing", upbitStopID, "0.01000000", 96_020_000, "96020000", later)},
		{"stop above the stop price", "reduce", upbitEntry("stop", "existing", upbitStopID, "0.01000000", 97_001_000, "97001000", later)},
		{"order price beside the limit", "reduce", upbitEntry("stop", "existing", upbitStopID, "0.01000000", 96_900_000, "96800000", later)},
		{"integer quantity", "buy", `{"leg":null,"status":"issued","intent_id":"` + upbitBuyID + `","journal_key":"lps:` + upbitBuyID + `","expires_at":"2026-12-06T04:00:00Z","max_quantity":1,"limit_price_krw":100000000,"order_price":null}`},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newUpbitHarness(t, c.side)
			h.at.entry = func(string) string { return c.entry }
			line := upbitBook("KRW-BTC", h.now, "99998000.0", "0.25", "99999000.0", "0.5")
			if c.side == "reduce" {
				line = upbitBook("KRW-BTC", h.now, "96900000.0", "0.25", "96901000.0", "0.5")
			}
			err := h.handle(line)
			if _, children, _ := h.at.sent(); len(children) != 0 {
				t.Fatalf("sent %s", children[0])
			}
			// A wrong intent stops the runner; a response AT never shapes that
			// way is an unreadable issuance, retried on a later quote.
			if (err == nil) != (c.name == "integer quantity") {
				t.Fatalf("handle = %v", err)
			}
		})
	}
}

// Upbit has no session close. An authorization that ended at AT's midnight must
// not close the leg for the next KST day on a runner whose clock runs ahead.
func TestUpbitExpiredIntentAsksAgain(t *testing.T) {
	h := newUpbitHarness(t, "buy")
	h.at.entry = func(string) string {
		return upbitEntry("null", "existing", upbitBuyID, "0.01000000", 100_000_000, "null", upbitStart)
	}
	h.buy(0)
	h.want(1, 0)
	h.at.set(func() {
		h.at.entry = func(string) string {
			return upbitEntry("null", "issued", upbitStopID, "0.01000000", 99_999_000, "null", upbitStart.Add(12*time.Hour))
		}
	})
	h.buy(time.Second)
	h.want(2, 1)
}

func TestUpbitQuoteTrigger(t *testing.T) {
	buy, reduce := newUpbitHarness(t, "buy").plan, newUpbitHarness(t, "reduce").plan
	now := upbitStart
	for _, c := range []struct {
		name   string
		plan   v3LevelPlan
		line   string
		want   string
		price  int64
		maxAge time.Duration
	}{
		{"entry", buy, upbitBook("KRW-BTC", now, "99999000.0", "1", "100000000.0", "0.00000001"), "entry", 100_000_000, 0},
		{"ask above", buy, upbitBook("KRW-BTC", now, "99999000.0", "1", "100001000.0", "1"), "", 0, 0},
		{"stale", buy, upbitBook("KRW-BTC", now.Add(-4*time.Second), "99998000.0", "1", "99999000.0", "1"), "", 0, 0},
		{"plan age bounds a looser flag", buy, upbitBook("KRW-BTC", now.Add(-6*time.Second), "99998000.0", "1", "99999000.0", "1"), "", 0, time.Hour},
		{"future", buy, upbitBook("KRW-BTC", now.Add(time.Second), "99998000.0", "1", "99999000.0", "1"), "", 0, 0},
		{"other market", buy, upbitBook("KRW-ETH", now, "99998000.0", "1", "99999000.0", "1"), "", 0, 0},
		{"empty ask", buy, upbitBook("KRW-BTC", now, "99998000.0", "1", "99999000.0", "0"), "", 0, 0},
		{"fraction", buy, upbitBook("KRW-BTC", now, "99998000.0", "1", "99999000.5", "1"), "", 0, 0},
		{"target", reduce, upbitBook("KRW-BTC", now, "110000000.0", "0.01", "110001000.0", "1"), "target", 110_000_000, 0},
		{"target without depth", reduce, upbitBook("KRW-BTC", now, "110000000.0", "0.00999999", "110001000.0", "1"), "", 0, 0},
		{"stop needs no depth", reduce, upbitBook("KRW-BTC", now, "97000000.0", "0.00000001", "97001000.0", "1"), "stop", 97_000_000, 0},
		{"empty bid", reduce, upbitBook("KRW-BTC", now, "97000000.0", "0", "97001000.0", "1"), "", 0, 0},
		{"between", reduce, upbitBook("KRW-BTC", now, "100000000.0", "1", "100001000.0", "1"), "", 0, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			event, err := decodeLine([]byte(c.line))
			if err != nil || event.book == nil {
				t.Fatalf("decode: %v", err)
			}
			if c.maxAge == 0 {
				c.maxAge = 3 * time.Second
			}
			if leg, price := c.plan.trigger(event, now, c.maxAge); leg != c.want || price != c.price {
				t.Fatalf("trigger = %q at %d, want %q at %d", leg, price, c.want, c.price)
			}
			// The same prices from another venue's feed never fire.
			other := *event.book
			other.Instrument = Instrument{"binance", "BINANCE_SPOT_DEMO", other.Symbol}
			event.book = &other
			if leg, _ := c.plan.trigger(event, now, c.maxAge); leg != "" {
				t.Fatal("another venue's quote fired")
			}
		})
	}
}

func TestUpbitCompilesOnlyUpbitLiveRows(t *testing.T) {
	var row planRowV2
	if err := json.Unmarshal([]byte(upbitRowJSON("buy", upbitStart)), &row); err != nil {
		t.Fatal(err)
	}
	if _, ok := compileUpbitLevelPlan(row); !ok {
		t.Fatal("upbit live row did not compile")
	}
	if _, ok := compileV3LevelPlanFor(row, true); ok {
		t.Fatal("an upbit row compiled for KRX")
	}
	mock := row
	mock.AccountType, mock.MockOnly = "mock", true
	if _, ok := compileUpbitLevelPlan(mock); ok {
		t.Fatal("a mock-only upbit row compiled")
	}
	if _, ok := compileUpbitLevelPlan(levelV3LivePlan(t).row); ok {
		t.Fatal("a KRX row compiled for Upbit")
	}
}

func TestUpbitStaysDryWithoutAllowLive(t *testing.T) {
	now := time.Now()
	f := newFakeUpbitAT(t, "buy", now.Add(72*time.Hour))
	f.entry = func(string) string { t.Error("issue reached"); return "" }
	line := func(at time.Time) string {
		return upbitBook("KRW-BTC", at, "99998000.0", "0.25", "99999000.0", "0.5") + "\n"
	}
	base := []string{"-strategy", "level", "-market", "upbit", "-level-plans-url", f.url + levelPlansPath,
		"-registry-token-env", "STRATRUN_TEST_PLANS_TOKEN"}
	run := func(args []string, input string) (int, string, string) {
		var out, warn bytes.Buffer
		code := Run(t.Context(), args, strings.NewReader(input), &out, &warn)
		return code, out.String(), warn.String()
	}
	// The default is dry, even with every write setting supplied.
	gateway := append(slices.Clone(base), "-gateway-url", f.url+levelChildrenPath,
		"-gateway-token-env", "STRATRUN_TEST_GATEWAY_TOKEN", "-journal-dir", t.TempDir())
	if code, out, warn := run(gateway, line(now.Add(-24*time.Hour))); code != 0 || !strings.Contains(out, `"outcome":"shadow"`) {
		t.Fatalf("dry replay: code %d out %s warn %s", code, out, warn)
	}
	live := slices.DeleteFunc(f.args(t.TempDir()), func(a string) bool { return a == "-allow-live" })
	for _, c := range []struct {
		name, want string
		args       []string
	}{
		{"live without allow-live", "requires -allow-live", live},
		{"mock", "no mock account", append(slices.Clone(gateway), "-mode", "mock", "-confirm")},
		{"redis", "without -redis", append(slices.Clone(base), "-redis", "redis://127.0.0.1:1")},
		{"level_plan stays KRX", "-market takes", []string{"-strategy", "level_plan", "-market", "upbit"}},
		{"unknown market", "-market takes", []string{"-strategy", "level", "-market", "unknown"}},
	} {
		before := f.reads
		if code, out, warn := run(c.args, line(time.Now())); code != 1 || !strings.Contains(warn, c.want) || out != "" || f.reads != before {
			t.Errorf("%s: code %d out %q warn %q reads %d", c.name, code, out, warn, f.reads-before)
		}
	}
	// Live judges age on the wall clock: yesterday's lines trigger nothing.
	f.entry = func(string) string { t.Error("a stale quote was issued"); return "" }
	if code, out, warn := run(f.args(t.TempDir()), line(now.Add(-24*time.Hour))+line(now.Add(-10*time.Second))); code != 0 || out != "" {
		t.Fatalf("stale live lines: code %d out %s warn %s", code, out, warn)
	}
	if issues, children, _ := f.sent(); len(issues)+len(children) != 0 {
		t.Fatalf("POSTs: %d issues, %d children", len(issues), len(children))
	}
}
