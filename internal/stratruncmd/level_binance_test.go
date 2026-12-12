package stratruncmd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/mgh3326/fillwire/internal/exec/e1"
)

// The fake AT below speaks the contract this runner assumes for the Binance
// Spot Demo account (hk 8793): the v2 plans read and registry config for
// market=binance, the level plan issue route answering USDT decimals, and the
// child on /execution-intents/children. There is no network and no venue.

const (
	binIssuePath = "/execution-intents/level-plans/9/versions/4/intents"
	binIssueOK   = "lp:9:4"
	binBuyID     = "dddddddd-1111-5222-8333-123456789abc"
	binStopID    = "eeeeeeee-1111-5222-8333-123456789abc"
	binTargetID  = "ffffffff-1111-5222-8333-123456789abc"
	// binStrategy is the registry strategy AT derives from the row (level_plan_e1.<rule_version>).
	binStrategy = "level_plan_e1.level-plan-v2-rule-1"
	binAccepted = `{"status":"accepted","reason":null,"child_id":"c","broker_order_id":"1","result":null,"outcome_not_recorded":false}`
	binBuyRule  = `"trigger":{"kind":"ask_at_or_below","params":{"quote_field":"best_ask","comparison":"lte","price":"67000.5","session":"crypto_24h","venue":"BINANCE","max_quote_age_seconds":"5"}},"order_price":{"method":"limit_at_plan","lower_bound":"67000.5","upper_bound":"67100","params":{}},"invalidation_price":"66000","stop_price":null,"sell_target_price":null`
	binSellRule = `"trigger":{"kind":"bid_target_or_stop","params":{"quote_field":"best_bid","target_price":"68500","stop_price":"66000","min_bid_depth":"0.002","session":"crypto_24h","venue":"BINANCE","max_quote_age_seconds":"5"}},"order_price":{"method":"limit_at_bid","lower_bound":"65340","upper_bound":"68500","params":{"stop_price":"66000","max_slippage_bps":"100"}},"invalidation_price":null,"stop_price":"66000","sell_target_price":"68500"`
)

func binanceRowJSON(side string, expiry time.Time) string {
	rule := binBuyRule
	if side == "reduce" {
		rule = binSellRule
	}
	return fmt.Sprintf(`{"plan_id":9,"batch_id":5,"plan_version":4,"scoring_run_id":null,"scoring_board":null,"scoring_rank":null,"scoring_score":null,"symbol":"BTCUSDT","state":"active","reason_code":null,"rationale_codes":[],"quote_currency":"USDT","session":"crypto_24h","venue":"BINANCE","account_type":"demo","side":%q,"rule_version":"level-plan-v2-rule-1","horizon":"short","v2_source":"stored",%s,"quantity":"0.002","notional":"134","expiry":%q,"long_horizon":null,"mock_only":true,"budget":"1000","budget_source":"default","data_cutoff":"2026-12-12T00:00:00Z","last_bar_at":null,"atr":null,"support_price":null,"resistance_price":null,"reason_detail":null,"held":null,"input_sha256":"00"}`,
		side, rule, expiry.UTC().Format(time.RFC3339))
}

func binanceRow(t *testing.T, side string, expiry time.Time) planRowV2 {
	t.Helper()
	var row planRowV2
	if err := json.Unmarshal([]byte(binanceRowJSON(side, expiry)), &row); err != nil {
		t.Fatal(err)
	}
	return row
}

// binanceEntry is one issued or replayed intent as the issue route lists it.
func binanceEntry(leg, status, id, quantity, limit string, expires time.Time) string {
	if leg != "null" {
		leg = fmt.Sprintf("%q", leg)
	}
	return fmt.Sprintf(`{"leg":%s,"status":%q,"intent_id":%q,"journal_key":"lps:%s","expires_at":%q,"max_quantity":%q,"max_quantity_decimal":%q,"limit_price_usdt":%q,"order_price_usdt":null}`,
		leg, status, id, id, expires.UTC().Format(time.RFC3339Nano), quantity, quantity, limit)
}

// binanceReduceEntry is a reduce intent as AT answers it: the floor in
// limit_price_usdt and the price the order goes at in order_price_usdt (null for
// an intent that already existed).
func binanceReduceEntry(leg, status, id, quantity, floor, order string, expires time.Time) string {
	entry := binanceEntry(leg, status, id, quantity, floor, expires)
	if order == "" {
		return entry
	}
	return strings.Replace(entry, `"order_price_usdt":null`, fmt.Sprintf(`"order_price_usdt":%q`, order), 1)
}

func binanceRefusal(leg, reason string) string {
	if leg != "null" {
		leg = fmt.Sprintf("%q", leg)
	}
	return fmt.Sprintf(`{"leg":%s,"status":"refused","reason":%q,"detail":{}}`, leg, reason)
}

// binanceFields is one book:binance_spot_demo:<SYM> entry as the collector
// writes it (auto_trader scripts/binance_spot_demo_streams.py).
func binanceFields(at time.Time, bid, bidQty, ask, askQty string) map[string]any {
	record := fmt.Sprintf(`{"kind":"bookticker","symbol":"BTCUSDT","update_id":1,"bid":%q,"bid_qty":%q,"ask":%q,"ask_qty":%q}`,
		bid, bidQty, ask, askQty)
	return map[string]any{"ts_received_ms": strconv.FormatInt(at.UnixMilli(), 10), "kind": "bookticker", "json": record}
}

type fakeBinanceAT struct {
	t   *testing.T
	url string

	mu                   sync.Mutex
	side, row, stage     string
	entry                func(leg string) string
	issueHTTP, childHTTP int
	childAnswer          string
	issues, children     []string
	childKeys            []string
	onRegistry           func() // runs while a registry read is served
	onIssue              func() // runs when an issue request arrives
	registryID           string // the strategy the registry lists; binStrategy when empty
}

func newFakeBinanceAT(t *testing.T, side string, expiry time.Time) *fakeBinanceAT {
	t.Helper()
	f := &fakeBinanceAT{t: t, side: side, row: binanceRowJSON(side, expiry), stage: stageMockRunning, childAnswer: binAccepted}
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

func (f *fakeBinanceAT) serve(w http.ResponseWriter, req *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	body, _ := io.ReadAll(req.Body)
	switch route := req.Method + " " + req.URL.RequestURI(); route {
	case "GET " + levelPlansPath + "?market=binance":
		if req.Header.Get(levelPlansTokenHeader) != "plans-token" {
			f.t.Error("wrong plans token")
		}
		fmt.Fprintf(w, `{"success":true,"schema_version":"level-plans/v2","market":"binance","batch_id":5,"scoring_run_id":null,"generated_at":"2026-12-12T00:00:00Z","cutoff_at":"2026-12-12T00:00:00Z","session_date":"2026-12-12","rules_version":"level-plan-v2-rule-1","params":{},"watchlist_state":"ok","warnings":[],"plan_count":1,"plans":[%s]}`, f.row)
	case "GET " + strategyRegistryPath + "?market=binance":
		if req.Header.Get(strategyRegistryTokenHeader) != testRegistryToken {
			f.t.Error("wrong registry token")
		}
		if f.onRegistry != nil {
			f.onRegistry()
		}
		strategies := ""
		if f.stage != "" {
			id := cmpOr(f.registryID, binStrategy)
			strategies = fmt.Sprintf(`{"strategy_id":%q,"code_sha":%q,"markets":["binance"],"stage":%q,"version":1}`, id, testRegistrySHA, f.stage)
		}
		fmt.Fprintf(w, `{"market":"binance","market_budget_krw":"0","watchlist":[],"strategies":[%s]}`, strategies)
	case "POST " + binIssuePath:
		if req.Header.Get(e1.DefaultTokenHeader) != "gateway-token" || req.Header.Get(e1.ConfirmHeader) != binIssueOK ||
			req.Header.Get("Content-Type") != "application/json" {
			f.t.Errorf("wrong issue headers: %v", req.Header)
		}
		f.issues = append(f.issues, string(body))
		if f.onIssue != nil {
			f.onIssue()
		}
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
		fmt.Fprintf(w, `{"plan_id":9,"plan_version":4,"market":"binance","symbol":"BTCUSDT","side":%q,"intents":[%s]}`, f.side, f.entry(leg))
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

func (f *fakeBinanceAT) set(change func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	change()
}

func (f *fakeBinanceAT) sent() (issues, children, keys []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.issues), slices.Clone(f.children), slices.Clone(f.childKeys)
}

// binanceHarness drives the runner with Redis book entries on a controlled clock.
type binanceHarness struct {
	t       *testing.T
	at      *fakeBinanceAT
	plan    v3LevelPlan
	now     time.Time
	journal string
	log     bytes.Buffer
	runner  *levelPlanRunner
	skew    atomic.Int64 // time the runner's clock runs ahead of now, in nanoseconds
}

var binanceStart = time.Date(2026, 12, 12, 3, 0, 0, 0, time.UTC) // a Saturday: crypto trades

func newBinanceHarness(t *testing.T, side string) *binanceHarness {
	t.Helper()
	h := &binanceHarness{t: t, at: newFakeBinanceAT(t, side, binanceStart.Add(72*time.Hour)), now: binanceStart, journal: t.TempDir()}
	var ok bool
	if h.plan, ok = compileBinanceLevelPlan(binanceRow(t, side, binanceStart.Add(72*time.Hour))); !ok {
		t.Fatal("binance plan did not compile")
	}
	h.restart()
	return h
}

// restart replaces the runner, keeping the journal directory and the fake AT.
func (h *binanceHarness) restart() {
	h.t.Helper()
	client, err := newLevelPlanAT(h.at.url+levelChildrenPath, "gateway-token")
	if err != nil {
		h.t.Fatal(err)
	}
	h.t.Cleanup(client.http.CloseIdleConnections)
	gate, err := newRegistryGate(options{market: binanceMarket, mode: "mock", strategyID: binStrategy,
		strategyRegistry: h.at.url + strategyRegistryPath, strategyRegistryTokenEnv: "STRATRUN_TEST_REGISTRY_TOKEN"})
	if err != nil {
		h.t.Fatal(err)
	}
	h.runner = &levelPlanRunner{at: client, gate: gate, journal: h.journal, maxAge: 3 * time.Second, warn: io.Discard,
		log: json.NewEncoder(&h.log), superseded: make(map[string]int64),
		now: func() time.Time { return h.now.Add(time.Duration(h.skew.Load())) }}
}

// quote advances the clock by step and delivers a book received at that instant.
func (h *binanceHarness) quote(step time.Duration, bid, bidQty, ask, askQty string) error {
	h.t.Helper()
	h.now = h.now.Add(step)
	event, err := decodeRedis(binanceBookKey+"BTCUSDT", binanceFields(h.now, bid, bidQty, ask, askQty))
	if err != nil || event.book == nil {
		h.t.Fatalf("entry did not decode to a book: %v", err)
	}
	return h.runner.handle(context.Background(), h.plan, event)
}

func (h *binanceHarness) buy(step time.Duration) {
	h.t.Helper()
	if err := h.quote(step, "67000", "0.5", "67000.5", "0.3"); err != nil {
		h.t.Fatal(err)
	}
}

func (h *binanceHarness) records() []string {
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
		out = append(out, strings.Join([]string{rec.Leg, rec.Outcome, rec.Reason, rec.USDT}, ":"))
	}
	return out
}

func (h *binanceHarness) want(issues, children int, records ...string) {
	h.t.Helper()
	gotIssues, gotChildren, _ := h.at.sent()
	if len(gotIssues) != issues || len(gotChildren) != children || !slices.Equal(h.records(), records) {
		h.t.Fatalf("issues %d children %d records %v; want %d %d %v",
			len(gotIssues), len(gotChildren), h.records(), issues, children, records)
	}
}

func binanceChild(id, quantity, price string) string {
	return `{"action":"submit","intent_id":"` + id + `","idempotency_key":"lps:` + id + `","quantity_decimal":"` + quantity + `","limit_price_usdt":"` + price + `"}`
}

func TestBinanceRecordedFramesDecode(t *testing.T) {
	raw, err := os.ReadFile("testdata/binance_spot_demo_book.json")
	if err != nil {
		t.Fatal(err)
	}
	var frames []struct {
		Key    string
		Fields map[string]any
	}
	if err := json.Unmarshal(raw, &frames); err != nil {
		t.Fatal(err)
	}
	var books []Book
	var sizes [][2]string
	var failures []string
	for _, f := range frames {
		event, err := decodeRedis(f.Key, f.Fields)
		if err != nil {
			failures = append(failures, err.Error())
			continue
		}
		if event.book != nil {
			books = append(books, *event.book)
			sizes = append(sizes, [2]string{event.bookBidSize.String(), event.bookAskSize.String()})
			if !event.bookReceived.Equal(event.book.At) {
				t.Errorf("book %v: received %v", event.book, event.bookReceived)
			}
		}
	}
	// The depth and trade entries carry no touch; the two good bookticker
	// entries decode. A symbol that is not the stream's, and a crossed book, fail.
	want := Instrument{binanceMarket, binanceFeedVenue, "BTCUSDT"}
	if len(books) != 2 || books[0] != (Book{want, time.UnixMilli(1765508400100).UTC(), "67000.00000000", "67000.50000000"}) ||
		books[1].Bid != "66999.99000000" || books[1].Ask != "67000.00000000" ||
		sizes[0] != [2]string{"0.5", "0.3"} || sizes[1] != [2]string{"0.001", "0"} {
		t.Fatalf("books %+v sizes %v", books, sizes)
	}
	if len(failures) != 2 || failures[0] != "invalid Binance book entry" || failures[1] != "invalid book touch" {
		t.Fatalf("failures %q", failures)
	}
}

func TestBinanceRecorderLinesCarryTheTouchSizes(t *testing.T) {
	line := `{"kind":"market_frame","received_at":"2026-12-12T03:00:00.250Z","stream":"btcusdt@bookTicker","symbol":"BTCUSDT","payload":{"stream":"btcusdt@bookTicker","data":{"u":9,"s":"BTCUSDT","b":"67000.00000000","B":"0.50000000","a":"67000.50000000","A":"0.30000000"}}}`
	event, err := decodeLine([]byte(line))
	if err != nil || event.book == nil {
		t.Fatalf("decode: %v", err)
	}
	at := time.Date(2026, 12, 12, 3, 0, 0, 250_000_000, time.UTC)
	if event.book.Instrument != (Instrument{binanceMarket, binanceFeedVenue, "BTCUSDT"}) || !event.book.At.Equal(at) ||
		!event.bookReceived.Equal(at) || event.bookBidSize.String() != "0.5" || event.bookAskSize.String() != "0.3" {
		t.Fatalf("book %+v received %v sizes %s %s", event.book, event.bookReceived, event.bookBidSize.String(), event.bookAskSize.String())
	}
}

func TestBinanceUSDTUnits(t *testing.T) {
	for text, want := range map[string]int64{
		"67000.01000000": 6_700_001_000_000, "67000.5": 6_700_050_000_000, "0.00000001": 1, "1": 100_000_000,
		"0.000000001": 0, "1e3": 0, "-1": 0, "0": 0, "": 0, "67000.": 0,
	} {
		if got := usdtUnits(text); got != want {
			t.Errorf("usdtUnits(%q) = %d; want %d", text, got, want)
		}
	}
	for units, want := range map[int64]string{6_700_001_000_000: "67000.01", 6_700_050_000_000: "67000.5", 1: "0.00000001", 100_000_000: "1"} {
		if got := formatUSDT(units); got != want || usdtUnits(got) != units {
			t.Errorf("formatUSDT(%d) = %q; want %q", units, got, want)
		}
	}
}

func TestBinanceCompilesOnlyDemoUSDTRows(t *testing.T) {
	expiry := binanceStart.Add(time.Hour)
	for _, side := range []string{"buy", "reduce"} {
		p, ok := compileBinanceLevelPlan(binanceRow(t, side, expiry))
		if !ok || p.Instrument != (Instrument{binanceMarket, binanceFeedVenue, "BTCUSDT"}) || p.size.String() != "0.002" ||
			p.Buy != 6_700_050_000_000 && side == "buy" {
			t.Fatalf("%s: ok %v plan %+v", side, ok, p)
		}
	}
	for name, edit := range map[string]func(*planRowV2){
		"live account":      func(r *planRowV2) { r.AccountType = "live" },
		"not mock only":     func(r *planRowV2) { r.MockOnly = false },
		"quoted in KRW":     func(r *planRowV2) { r.QuoteCurrency = "KRW" },
		"other venue":       func(r *planRowV2) { r.Venue = "UPBIT" },
		"other session":     func(r *planRowV2) { r.Session = "us_regular" },
		"derived row":       func(r *planRowV2) { r.V2Source = "derived" },
		"inactive":          func(r *planRowV2) { r.State = "watch" },
		"long horizon":      func(r *planRowV2) { r.Horizon = "long" },
		"no quantity":       func(r *planRowV2) { r.Quantity = nil },
		"nine decimals":     func(r *planRowV2) { r.OrderPrice.LowerBound = "67000.500000001" },
		"exponent price":    func(r *planRowV2) { r.OrderPrice.LowerBound = "6.70005e4" },
		"trigger off limit": func(r *planRowV2) { r.Trigger.Params["price"] = "67000.6" },
		"bounds inverted":   func(r *planRowV2) { r.OrderPrice.UpperBound = "67000" },
		"no quote age":      func(r *planRowV2) { delete(r.Trigger.Params, "max_quote_age_seconds") },
		"no rule version":   func(r *planRowV2) { r.RuleVersion = "" },
		"trigger venue":     func(r *planRowV2) { r.Trigger.Params["venue"] = "UPBIT" },
		"trigger session":   func(r *planRowV2) { r.Trigger.Params["session"] = "us_regular" },
	} {
		row := binanceRow(t, "buy", expiry)
		edit(&row)
		if _, ok := compileBinanceLevelPlan(row); ok {
			t.Errorf("%s compiled", name)
		}
	}
	// A KRW or Upbit row never compiles as a Binance plan, nor the reverse.
	if _, ok := compileV3LevelPlanFor(binanceRow(t, "buy", expiry), false); ok {
		t.Error("a binance row compiled as a KRX plan")
	}
	if _, ok := compileUpbitLevelPlan(binanceRow(t, "buy", expiry)); ok {
		t.Error("a binance row compiled as an Upbit plan")
	}
}

func TestBinanceBuyIssuesAndSendsOneChildThenNeverResends(t *testing.T) {
	h := newBinanceHarness(t, "buy")
	expires := h.now.Add(time.Hour)
	issued := false
	h.at.entry = func(string) string {
		status := "issued"
		if issued {
			status = "existing"
		}
		issued = true
		return binanceEntry("null", status, binBuyID, "0.002", "67000.5", expires)
	}
	h.buy(time.Second)
	h.buy(time.Second)
	h.want(1, 1)
	issues, children, keys := h.at.sent()
	if issues[0] != "{}" || children[0] != binanceChild(binBuyID, "0.002", "67000.5") || keys[0] != "lps:"+binBuyID {
		t.Fatalf("issue %q child %q key %q", issues[0], children[0], keys[0])
	}
	if _, err := os.Stat(filepath.Join(h.journal, "lps:"+binBuyID)); err != nil {
		t.Fatalf("no reservation for the sent child: %v", err)
	}
	// A restarted runner asks again, gets the same key and sends nothing.
	h.restart()
	h.buy(time.Second)
	h.want(2, 1)
}

func TestBinanceBuyNeedsAFreshSizedAskAtOrBelowTheTrigger(t *testing.T) {
	h := newBinanceHarness(t, "buy")
	h.at.entry = func(string) string {
		return binanceEntry("null", "issued", binBuyID, "0.002", "67000.5", h.now.Add(time.Hour))
	}
	for name, c := range map[string]struct {
		step                  time.Duration
		bid, bidQty, ask, qty string
	}{
		"ask above the trigger": {time.Second, "67000", "0.5", "67000.51", "0.3"},
		"ask without size":      {time.Second, "67000", "0.5", "67000.5", "0"},
		"ask in exponent form":  {time.Second, "67000", "0.5", "6.70005e4", "0.3"},
	} {
		event, err := decodeRedis(binanceBookKey+"BTCUSDT", binanceFields(h.now.Add(c.step), c.bid, c.bidQty, c.ask, c.qty))
		if name == "ask in exponent form" {
			if err == nil {
				t.Errorf("%s decoded", name)
			}
			continue
		}
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		h.now = h.now.Add(c.step)
		if err := h.runner.handle(context.Background(), h.plan, event); err != nil {
			t.Fatal(err)
		}
	}
	// A book received longer ago than -max-age fires nothing.
	event, err := decodeRedis(binanceBookKey+"BTCUSDT", binanceFields(h.now.Add(-4*time.Second), "67000", "0.5", "67000.5", "0.3"))
	if err != nil {
		t.Fatal(err)
	}
	if err := h.runner.handle(context.Background(), h.plan, event); err != nil {
		t.Fatal(err)
	}
	// A book of another symbol or venue is not this plan's.
	other := *event.book
	other.Symbol = "ETHUSDT"
	event.book = &other
	if err := h.runner.handle(context.Background(), h.plan, event); err != nil {
		t.Fatal(err)
	}
	h.want(0, 0)
}

func TestBinanceIntentBelowThePlanIsSentAndOutsideItStops(t *testing.T) {
	h := newBinanceHarness(t, "buy")
	h.at.entry = func(string) string {
		return binanceEntry("null", "issued", binBuyID, "0.001", "66999.5", h.now.Add(time.Hour))
	}
	h.buy(time.Second)
	_, children, _ := h.at.sent()
	if len(children) != 1 || children[0] != binanceChild(binBuyID, "0.001", "66999.5") {
		t.Fatalf("children %q", children)
	}
	for name, entry := range map[string]string{
		"above the buy limit": binanceEntry("null", "issued", binBuyID, "0.002", "67000.51", binanceStart.Add(time.Hour)),
		"more than the plan":  binanceEntry("null", "issued", binBuyID, "0.003", "67000.5", binanceStart.Add(time.Hour)),
		"expires after plan":  binanceEntry("null", "issued", binBuyID, "0.002", "67000.5", binanceStart.Add(73*time.Hour)),
		"price in won":        strings.Replace(binanceEntry("null", "issued", binBuyID, "0.002", "67000.5", binanceStart.Add(time.Hour)), `"limit_price_usdt":"67000.5"`, `"limit_price_krw":67000,"limit_price_usdt":"67000.5"`, 1),
	} {
		g := newBinanceHarness(t, "buy")
		g.at.entry = func(string) string { return entry }
		err := g.quote(time.Second, "67000", "0.5", "67000.5", "0.3")
		_, kids, _ := g.at.sent()
		if name == "price in won" {
			// Not an intent at all: nothing is sent and the leg is asked again later.
			if err != nil || len(kids) != 0 {
				t.Errorf("%s: err %v children %q", name, err, kids)
			}
			continue
		}
		if err == nil || !strings.Contains(err.Error(), "does not match the triggered plan") || len(kids) != 0 {
			t.Errorf("%s: err %v children %q", name, err, kids)
		}
	}
}

func TestBinanceRegistryRefusalMakesNoRequest(t *testing.T) {
	h := newBinanceHarness(t, "buy")
	h.at.entry = func(string) string {
		return binanceEntry("null", "issued", binBuyID, "0.002", "67000.5", h.now.Add(time.Hour))
	}
	for _, stage := range []string{"paused", "live", ""} {
		h.at.set(func() { h.at.stage = stage })
		h.buy(11 * time.Second)
	}
	// "live" is not a stage a mock run may send at; only mock_running is.
	h.want(0, 0, "entry:"+reasonStageChanged+"::67000.5")
	h.at.set(func() { h.at.stage = stageMockRunning })
	h.buy(11 * time.Second)
	h.want(1, 1, "entry:"+reasonStageChanged+"::67000.5")
}

func TestBinanceRefusalsAreRecordedInUSDT(t *testing.T) {
	t.Run("issue refused ends the leg for the day", func(t *testing.T) {
		h := newBinanceHarness(t, "buy")
		h.at.entry = func(string) string { return binanceRefusal("null", "demo_cash_insufficient") }
		h.buy(time.Second)
		h.buy(2 * time.Second)
		h.want(1, 0, "entry:e1_refused:demo_cash_insufficient:67000.5")
	})
	t.Run("closed issue route", func(t *testing.T) {
		h := newBinanceHarness(t, "buy")
		h.at.set(func() { h.at.issueHTTP = http.StatusForbidden })
		h.buy(time.Second)
		h.want(1, 0, "entry:e1_refused:http_403:67000.5")
	})
	t.Run("refused child is never resent", func(t *testing.T) {
		h := newBinanceHarness(t, "buy")
		h.at.entry = func(string) string {
			return binanceEntry("null", "issued", binBuyID, "0.002", "67000.5", h.now.Add(time.Hour))
		}
		h.at.set(func() { h.at.childAnswer = `{"status":"refused","reason":"cap_exceeded"}` })
		h.buy(time.Second)
		h.restart()
		h.buy(time.Second)
		h.want(2, 1, "entry:e1_refused:cap_exceeded:67000.5")
	})
	t.Run("closed children route", func(t *testing.T) {
		h := newBinanceHarness(t, "buy")
		h.at.entry = func(string) string {
			return binanceEntry("null", "issued", binBuyID, "0.002", "67000.5", h.now.Add(time.Hour))
		}
		h.at.set(func() { h.at.childHTTP = http.StatusForbidden })
		h.buy(time.Second)
		h.want(1, 1, "entry:e1_refused:http_403:67000.5")
	})
	t.Run("uncertain child is never resent", func(t *testing.T) {
		h := newBinanceHarness(t, "buy")
		h.at.entry = func(string) string {
			return binanceEntry("null", "issued", binBuyID, "0.002", "67000.5", h.now.Add(time.Hour))
		}
		h.at.set(func() { h.at.childHTTP = http.StatusInternalServerError })
		h.buy(time.Second)
		h.at.set(func() { h.at.childHTTP = 0 })
		h.restart()
		h.buy(time.Second)
		h.want(2, 1)
	})
}

func TestBinanceReduceLegsIssueAndSend(t *testing.T) {
	// AT's answers for the plan's floor 65340, stop 66000 and target 68500, as
	// binance_demo_issuer returns them: the floor is the intent's limit, the
	// order price is the firing bid lifted to the floor.
	for name, c := range map[string]struct {
		leg, bid, bidQty, floor, order, id, sentAt string
	}{
		"stop above the floor":      {"stop", "65900", "0.5", "65340", "65900", binStopID, "65900"},
		"stop below the floor":      {"stop", "65000", "0.5", "65340", "65340", binStopID, "65340"},
		"stop with a rounded floor": {"stop", "65900", "0.5", "65340.01", "65900", binStopID, "65900"},
		"target":                    {"target", "68500.1", "0.002", "68500", "68500", binTargetID, "68500"},
		"target on a coarse grid":   {"target", "68500.1", "0.002", "68500.05", "68500.05", binTargetID, "68500.05"},
	} {
		t.Run(name, func(t *testing.T) {
			h := newBinanceHarness(t, "reduce")
			h.at.entry = func(leg string) string {
				if leg != c.leg {
					t.Errorf("asked for leg %q", leg)
				}
				return binanceReduceEntry(leg, "issued", c.id, "0.002", c.floor, c.order, h.now.Add(time.Hour))
			}
			if err := h.quote(time.Second, c.bid, c.bidQty, "70000", "1"); err != nil {
				t.Fatal(err)
			}
			h.want(1, 1)
			issues, children, keys := h.at.sent()
			var body levelIssueBody
			if err := json.Unmarshal([]byte(issues[0]), &body); err != nil || body.Delivery != "trigger" || len(body.Legs) != 1 {
				t.Fatalf("issue %s: %v", issues[0], err)
			}
			quote := body.Legs[0].Quote
			bidDepth, _ := quote.BidDepth.(string)
			bestBid := formatUSDT(usdtUnits(c.bid))
			if body.Legs[0].Leg != c.leg || quote.Session != "crypto_24h" || quote.Venue != "BINANCE" || quote.BestBid != bestBid ||
				bidDepth != strings.TrimRight(strings.TrimRight(c.bidQty, "0"), ".") || !quote.ObservedAt.Equal(h.now) {
				t.Fatalf("issue body %s", issues[0])
			}
			if children[0] != binanceChild(c.id, "0.002", c.sentAt) || keys[0] != "lps:"+c.id {
				t.Fatalf("child %s key %s", children[0], keys[0])
			}
		})
	}
	t.Run("a replayed intent is sent at the later quote's price", func(t *testing.T) {
		for bid, sentAt := range map[string]string{"65900": "65900", "65000": "65340"} {
			h := newBinanceHarness(t, "reduce")
			h.at.entry = func(leg string) string {
				return binanceReduceEntry(leg, "existing", binStopID, "0.002", "65340", "", h.now.Add(time.Hour))
			}
			if err := h.quote(time.Second, bid, "0.5", "70000", "1"); err != nil {
				t.Fatal(err)
			}
			if _, children, _ := h.at.sent(); !slices.Equal(children, []string{binanceChild(binStopID, "0.002", sentAt)}) {
				t.Errorf("bid %s: children %q", bid, children)
			}
		}
	})
	t.Run("an intent outside the plan stops the runner", func(t *testing.T) {
		for name, c := range map[string]struct{ leg, bid, floor, order string }{
			"floor under the plan's lower bound": {"stop", "65900", "65339.99", "65900"},
			"floor above the stop":               {"stop", "65900", "66000.01", "66000.01"},
			"order not the lifted bid":           {"stop", "65900", "65340", "65901"},
			"order under the floor":              {"stop", "65000", "65340", "65000"},
			"target under the plan's":            {"target", "68500.1", "68499.99", "68499.99"},
			"target far above the plan's":        {"target", "68500.1", "69300", "69300"},
			"target order off the floor":         {"target", "68500.1", "68500", "68501"},
		} {
			h := newBinanceHarness(t, "reduce")
			h.at.entry = func(leg string) string {
				return binanceReduceEntry(leg, "issued", binStopID, "0.002", c.floor, c.order, h.now.Add(time.Hour))
			}
			qty := "0.5"
			if c.leg == "target" {
				qty = "0.002"
			}
			err := h.quote(time.Second, c.bid, qty, "70000", "1")
			if _, children, _ := h.at.sent(); err == nil || !strings.Contains(err.Error(), "does not match the triggered plan") || len(children) != 0 {
				t.Errorf("%s: err %v children %q", name, err, children)
			}
		}
	})
	t.Run("target needs the depth", func(t *testing.T) {
		h := newBinanceHarness(t, "reduce")
		if err := h.quote(time.Second, "68500.1", "0.001", "70000", "1"); err != nil {
			t.Fatal(err)
		}
		h.want(0, 0)
	})
	t.Run("a refused leg is recorded and asked again", func(t *testing.T) {
		h := newBinanceHarness(t, "reduce")
		h.at.entry = func(leg string) string { return binanceRefusal(leg, "prior_order_working") }
		for range 3 {
			if err := h.quote(2*time.Second, "65900", "0.5", "70000", "1"); err != nil {
				t.Fatal(err)
			}
		}
		h.want(3, 0, "stop:e1_refused:prior_order_working:65900")
	})
}

// binanceRun is a whole runLevelPlan against the fake AT and an in-process Redis.
type binanceRun struct {
	t       *testing.T
	at      *fakeBinanceAT
	mini    *miniredis.Miniredis
	journal string
	now     time.Time
	mode    string
	gate    *registryGate
	out     lockedBuffer
	warn    lockedBuffer
}

func newBinanceRun(t *testing.T, mode string) *binanceRun {
	t.Helper()
	r := &binanceRun{t: t, journal: t.TempDir(), now: binanceStart, mini: miniredis.RunT(t), mode: mode}
	r.at = newFakeBinanceAT(t, "buy", binanceStart.Add(72*time.Hour))
	r.at.entry = func(string) string {
		return binanceEntry("null", "issued", binBuyID, "0.002", "67000.5", r.now.Add(time.Hour))
	}
	if mode != "shadow" {
		r.gate = testRegistryGateFor(t, r.at.url+strategyRegistryPath, binanceMarket, mode, binStrategy)
	}
	return r
}

func testRegistryGateFor(t *testing.T, url, market, mode, strategy string) *registryGate {
	t.Helper()
	g, err := newRegistryGate(options{market: market, mode: mode, strategyRegistry: url,
		strategyRegistryTokenEnv: "STRATRUN_TEST_REGISTRY_TOKEN", strategyID: strategy})
	if err != nil {
		t.Fatal(err)
	}
	return g
}

func (r *binanceRun) start() (stop func()) {
	r.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	opts := options{market: binanceMarket, mode: r.mode, gate: r.gate, strategyID: binStrategy, redisURL: "redis://" + r.mini.Addr(),
		plansURL: r.at.url + levelPlansPath, registryTokenEnv: "STRATRUN_TEST_PLANS_TOKEN", plansRefresh: time.Hour,
		maxAge: 3 * time.Second, clock: func() time.Time { return r.now }}
	if r.mode == "mock" {
		opts.confirm, opts.journal = true, r.journal
		opts.gateway, opts.gatewayTokenEnv = r.at.url+levelChildrenPath, "STRATRUN_TEST_GATEWAY_TOKEN"
	}
	go func() { done <- runLevelPlan(ctx, opts, nil, &r.out, &r.warn) }()
	return func() {
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			r.t.Errorf("run ended: %v", err)
		}
	}
}

func (r *binanceRun) publish(ask string) {
	r.t.Helper()
	f := binanceFields(r.now.Add(-100*time.Millisecond), "67000", "0.5", ask, "0.3")
	if _, err := r.mini.XAdd(binanceBookKey+"BTCUSDT", "*", []string{"ts_received_ms", f["ts_received_ms"].(string), "kind", "bookticker", "json", f["json"].(string)}); err != nil {
		r.t.Error(err)
	}
}

func (r *binanceRun) until(what, ask string, ok func() bool) {
	r.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			r.t.Fatalf("no %s; output %s; warnings %s", what, r.out.String(), r.warn.String())
		}
		r.publish(ask)
		time.Sleep(20 * time.Millisecond)
	}
}

func (r *binanceRun) counts() (issues, children int) {
	i, c, _ := r.at.sent()
	return len(i), len(c)
}

func TestBinanceMockRunOverRedisSendsOneChildAcrossQuotesAndRestart(t *testing.T) {
	r := newBinanceRun(t, "mock")
	stop := r.start()
	defer func() { stop() }()
	// An ask above the trigger fires nothing.
	for range 10 {
		r.publish("67000.51")
		time.Sleep(20 * time.Millisecond)
	}
	if issues, children := r.counts(); issues != 0 || children != 0 {
		t.Fatalf("a quote above the trigger fired: issues %d children %d", issues, children)
	}
	r.until("child", "67000.5", func() bool { _, c := r.counts(); return c == 1 })
	for range 20 {
		r.publish("67000.5")
	}
	time.Sleep(200 * time.Millisecond)
	issues, children, keys := r.at.sent()
	if !slices.Equal(issues, []string{"{}"}) || !slices.Equal(children, []string{binanceChild(binBuyID, "0.002", "67000.5")}) ||
		!slices.Equal(keys, []string{"lps:" + binBuyID}) || r.out.String() != "" {
		t.Fatalf("issues %q children %q keys %q output %s warnings %s", issues, children, keys, r.out.String(), r.warn.String())
	}
	if _, err := os.Stat(filepath.Join(r.journal, "lps:"+binBuyID)); err != nil {
		t.Fatalf("no reservation: %v", err)
	}
	// A restarted run shares the journal: AT answers the same intent, nothing is POSTed.
	stop()
	stop = r.start()
	r.until("second ask", "67000.5", func() bool { i, _ := r.counts(); return i >= 2 })
	for range 20 {
		r.publish("67000.5")
	}
	time.Sleep(200 * time.Millisecond)
	if _, children := r.counts(); children != 1 {
		t.Fatalf("restart sent %d children", children)
	}
}

func TestBinanceShadowOverRedisWritesADecisionAndSendsNothing(t *testing.T) {
	r := newBinanceRun(t, "shadow")
	stop := r.start()
	defer stop()
	r.until("decision", "67000.5", func() bool { return strings.Contains(r.out.String(), `"outcome":"shadow"`) })
	time.Sleep(100 * time.Millisecond)
	if got := strings.Count(r.out.String(), "\n"); got != 1 ||
		!strings.Contains(r.out.String(), `{"strategy":"level_plan","symbol":"BTCUSDT","plan_version":4,"leg":"entry","limit_price_usdt":"67000.5","outcome":"shadow"}`) {
		t.Fatalf("decisions %q", r.out.String())
	}
	if issues, children := r.counts(); issues != 0 || children != 0 {
		t.Fatalf("shadow made requests: issues %d children %d", issues, children)
	}
}

func TestBinanceDryReplaysRecorderLinesFromAFixture(t *testing.T) {
	dir := t.TempDir()
	fixture := filepath.Join(dir, "plans.json")
	body := fmt.Sprintf(`{"success":true,"schema_version":"level-plans/v2","market":"binance","batch_id":5,"scoring_run_id":null,"generated_at":"2026-12-12T00:00:00Z","cutoff_at":"2026-12-12T00:00:00Z","session_date":"2026-12-12","rules_version":"level-plan-v2-rule-1","params":{},"watchlist_state":"ok","warnings":[],"plan_count":1,"plans":[%s]}`,
		binanceRowJSON("buy", binanceStart.Add(72*time.Hour)))
	if err := os.WriteFile(fixture, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	line := func(at time.Time, ask string) string {
		return fmt.Sprintf(`{"kind":"market_frame","received_at":%q,"stream":"btcusdt@bookTicker","symbol":"BTCUSDT","payload":{"stream":"btcusdt@bookTicker","data":{"u":9,"s":"BTCUSDT","b":"67000.00000000","B":"0.50000000","a":%q,"A":"0.30000000"}}}`,
			at.UTC().Format(time.RFC3339Nano), ask)
	}
	feed := strings.Join([]string{
		line(binanceStart, "67000.51000000"), line(binanceStart.Add(time.Second), "67000.50000000"), line(binanceStart.Add(2*time.Second), "67000.50000000"),
	}, "\n") + "\n"
	for _, strategy := range []string{"level_plan", "level"} {
		var out, warn bytes.Buffer
		args := []string{"-strategy", strategy, "-market", "binance", "-mode", "dry", "-level-plans-fixture", fixture}
		if code := Run(t.Context(), args, strings.NewReader(feed), &out, &warn); code != 0 {
			t.Fatalf("%s: exit %d: %s", strategy, code, &warn)
		}
		if got := out.String(); got != `{"strategy":"level_plan","symbol":"BTCUSDT","plan_version":4,"leg":"entry","limit_price_usdt":"67000.5","outcome":"shadow"}`+"\n" {
			t.Fatalf("%s: decisions %q", strategy, got)
		}
	}
}

func TestBinanceStartRefusals(t *testing.T) {
	var hits int
	var mu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		hits++
		mu.Unlock()
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()
	t.Setenv("STRATRUN_TEST_REGISTRY_TOKEN", testRegistryToken)
	t.Setenv("STRATRUN_TEST_PLANS_TOKEN", "plans-token")
	journal := t.TempDir()
	order := []string{"-strategy", "-market", "-mode", "-confirm", "-allow-live", "-redis", "-level-plans-url", "-registry-token-env",
		"-strategy-registry-url", "-strategy-registry-token-env", "-strategy-id", "-gateway-url", "-gateway-token-env", "-journal-dir",
		"-mandate", "-account-limit-krw"}
	full := func() map[string]string {
		return map[string]string{
			"-strategy": "level_plan", "-market": "binance", "-mode": "mock", "-confirm": "",
			"-redis": "redis://127.0.0.1:1", "-level-plans-url": srv.URL + levelPlansPath, "-registry-token-env": "STRATRUN_TEST_PLANS_TOKEN",
			"-strategy-registry-url": srv.URL + strategyRegistryPath, "-strategy-registry-token-env": "STRATRUN_TEST_REGISTRY_TOKEN",
			"-strategy-id": binStrategy, "-gateway-url": srv.URL + levelChildrenPath, "-gateway-token-env": "STRATRUN_TEST_REGISTRY_TOKEN",
			"-journal-dir": journal,
		}
	}
	for name, c := range map[string]struct {
		edit func(map[string]string)
		want string
	}{
		"no confirm": {func(m map[string]string) { delete(m, "-confirm") }, "level_plan mock requires -confirm"},
		"no redis":   {func(m map[string]string) { delete(m, "-redis") }, "level_plan mock requires -confirm, Redis"},
		"no registry flags": {func(m map[string]string) {
			delete(m, "-strategy-registry-url")
			delete(m, "-strategy-registry-token-env")
			delete(m, "-strategy-id")
		}, "level_plan -market binance mock requires the strategy registry"},
		"no registry url":              {func(m map[string]string) { delete(m, "-strategy-registry-url") }, "strategy registry requires"},
		"no strategy id":               {func(m map[string]string) { delete(m, "-strategy-id") }, "strategy registry requires"},
		"strategy id of another shape": {func(m map[string]string) { m["-strategy-id"] = "level_plan_v3" }, "-strategy-id level_plan_e1."},
		"no plans url":                 {func(m map[string]string) { delete(m, "-level-plans-url") }, "level_plan requires one level plan source"},
		"no journal":                   {func(m map[string]string) { delete(m, "-journal-dir") }, "shared journal directory"},
		"journal is not a dir":         {func(m map[string]string) { m["-journal-dir"] = filepath.Join(journal, "missing") }, "existing journal directory"},
		"gateway on a remote host":     {func(m map[string]string) { m["-gateway-url"] = "https://example.com" + levelChildrenPath }, "loopback E1 children URL"},
		"gateway on another path":      {func(m map[string]string) { m["-gateway-url"] = srv.URL + "/execution-intents" }, "loopback E1 children URL"},
		"no gateway token":             {func(m map[string]string) { m["-gateway-token-env"] = "STRATRUN_TEST_UNSET" }, "loopback E1 children URL"},
		"live mode":                    {func(m map[string]string) { m["-mode"], m["-allow-live"] = "live", "" }, "-market binance has no live account"},
		"allow-live in mock":           {func(m map[string]string) { m["-allow-live"] = "" }, "level_plan requires one level plan source"},
		"with a mandate":               {func(m map[string]string) { m["-mandate"] = "mandate.json" }, "level_plan requires one level plan source"},
		"with an account cap":          {func(m map[string]string) { m["-account-limit-krw"] = "1000000" }, "level_plan requires one level plan source"},
		"confirm without mock":         {func(m map[string]string) { m["-mode"] = "shadow" }, "level_plan -confirm requires -mode mock"},
		"upbit level_plan":             {func(m map[string]string) { m["-market"] = "upbit" }, "-market takes kr"},
	} {
		t.Run(name, func(t *testing.T) {
			args := full()
			c.edit(args)
			var argv []string
			for _, flag := range order {
				value, ok := args[flag]
				if !ok {
					continue
				}
				argv = append(argv, flag)
				if value != "" {
					argv = append(argv, value)
				}
			}
			var out, errOut bytes.Buffer
			mu.Lock()
			before := hits
			mu.Unlock()
			// A run that wrongly starts would wait on Redis for ever: bound it.
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			rc := Run(ctx, argv, strings.NewReader(""), &out, &errOut)
			mu.Lock()
			after := hits
			mu.Unlock()
			if rc == 0 || !strings.Contains(errOut.String(), c.want) || out.Len() != 0 || after != before {
				t.Fatalf("rc %d, output %q, error %q (want %q), requests %d", rc, out.String(), errOut.String(), c.want, after-before)
			}
		})
	}
}

func TestBinancePlanQuoteAgeTightensTheFlag(t *testing.T) {
	h := newBinanceHarness(t, "buy")
	h.at.entry = func(string) string {
		return binanceEntry("null", "issued", binBuyID, "0.002", "67000.5", h.now.Add(time.Hour))
	}
	h.plan.MaxQuoteAge = time.Second // the plan's own limit, under -max-age 3s
	h.now = h.now.Add(time.Second)
	event, err := decodeRedis(binanceBookKey+"BTCUSDT", binanceFields(h.now.Add(-2*time.Second), "67000", "0.5", "67000.5", "0.3"))
	if err != nil {
		t.Fatal(err)
	}
	if err := h.runner.handle(context.Background(), h.plan, event); err != nil {
		t.Fatal(err)
	}
	h.want(0, 0)
	h.buy(time.Second) // a book received at the clock's instant is fresh
	h.want(1, 1)
}

func TestBinanceRegistryGatesReduceLegsBeforeIssueAndBeforeTheChild(t *testing.T) {
	for _, c := range []struct {
		leg, bid, bidQty, limit, price, id string
	}{
		{"stop", "65900", "0.5", "65900", "65900", binStopID},
		{"target", "68500.1", "0.002", "68500", "68500", binTargetID},
	} {
		t.Run(c.leg+" refused before AT is asked", func(t *testing.T) {
			h := newBinanceHarness(t, "reduce")
			h.at.entry = func(leg string) string {
				return binanceEntry(leg, "issued", c.id, "0.002", c.limit, h.now.Add(time.Hour))
			}
			h.at.set(func() { h.at.stage = "paused" })
			if err := h.quote(time.Second, c.bid, c.bidQty, "70000", "1"); err != nil {
				t.Fatal(err)
			}
			h.want(0, 0, c.leg+":"+reasonStageChanged+"::"+c.price)
		})
		t.Run(c.leg+" refused at the last look", func(t *testing.T) {
			h := newBinanceHarness(t, "reduce")
			// The registry is withdrawn while AT answers the issue request.
			h.at.entry = func(leg string) string {
				h.at.stage = "paused"
				return binanceEntry(leg, "issued", c.id, "0.002", c.limit, h.now.Add(time.Hour))
			}
			if err := h.quote(time.Second, c.bid, c.bidQty, "70000", "1"); err != nil {
				t.Fatal(err)
			}
			h.want(1, 0, c.leg+":"+reasonStageChanged+"::"+c.price)
			if _, err := os.Stat(filepath.Join(h.journal, "lps:"+c.id)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("a reservation was kept for an unsent child: %v", err)
			}
		})
	}
}

func TestBinanceQuoteThatTurnsStaleDuringTheRegistryReadAsksAtNothing(t *testing.T) {
	for _, side := range []string{"buy", "reduce"} {
		t.Run(side, func(t *testing.T) {
			h := newBinanceHarness(t, side)
			h.at.entry = func(leg string) string {
				if leg == "null" {
					return binanceEntry("null", "issued", binBuyID, "0.002", "67000.5", h.now.Add(time.Hour))
				}
				return binanceEntry(leg, "issued", binStopID, "0.002", "65900", h.now.Add(time.Hour))
			}
			// The registry approves, but its answer arrives after the quote's age limit.
			h.at.set(func() { h.at.onRegistry = func() { h.skew.Store(int64(4 * time.Second)) } })
			bid, ask := "67000", "67000.5"
			if side == "reduce" {
				bid, ask = "65900", "70000"
			}
			if err := h.quote(time.Second, bid, "0.5", ask, "0.3"); err != nil {
				t.Fatal(err)
			}
			h.want(0, 0)
			// No stop-asked or child marker: only a reduce leg's lock file may exist.
			entries, err := os.ReadDir(h.journal)
			for _, e := range entries {
				if e.Name() != "lp-reduce-BTCUSDT.lock" {
					t.Fatalf("journal entry %s", e.Name())
				}
			}
			if err != nil {
				t.Fatal(err)
			}
			// A fresh quote after the read is asked about as usual.
			h.at.set(func() { h.at.onRegistry = nil })
			h.skew.Store(0)
			if err := h.quote(11*time.Second, bid, "0.5", ask, "0.3"); err != nil {
				t.Fatal(err)
			}
			h.want(1, 1)
		})
	}
}

// TestBinanceQuoteThatTurnsStaleAfterTheReservationAsksAtNothing expires the
// quote on the last clock reading before the issue request, which comes after
// the stop-asked reservation has synced the journal.
func TestBinanceQuoteThatTurnsStaleAfterTheReservationAsksAtNothing(t *testing.T) {
	type scenario struct {
		leg, side, bid, bidQty, ask string
		earlierMarker               bool
	}
	for name, c := range map[string]scenario{
		"buy":                   {"entry", "buy", "67000", "0.5", "67000.5", false},
		"target":                {"target", "reduce", "68500.1", "0.002", "70000", false},
		"stop":                  {"stop", "reduce", "65900", "0.5", "70000", false},
		"stop with earlier ask": {"stop", "reduce", "65900", "0.5", "70000", true},
	} {
		t.Run(name, func(t *testing.T) {
			var reads, trip, last, afterMarker, markerAtIssue atomic.Int64 // trip: the reading from which the clock is past the quote's age
			run := func(h *binanceHarness) {
				h.at.entry = func(leg string) string {
					id, limit := binBuyID, "67000.5"
					switch leg {
					case "stop":
						id, limit = binStopID, "65900"
					case "target":
						id, limit = binTargetID, "68500"
					}
					return binanceEntry(leg, "issued", id, "0.002", limit, h.now.Add(time.Hour))
				}
				base := h.runner.now
				asked, _ := stopMarkers(h.plan, "2026-12-12")
				h.runner.now = func() time.Time {
					n := reads.Add(1)
					if _, err := os.Stat(filepath.Join(h.journal, asked)); err == nil {
						afterMarker.Store(n) // the latest reading made while the marker exists
					}
					if trip.Load() != 0 && n >= trip.Load() {
						return base().Add(4 * time.Second)
					}
					return base()
				}
				if c.earlierMarker {
					asked, _ := stopMarkers(h.plan, "2026-12-12")
					if _, err := reserveLevelPlanChild(h.journal, asked); err != nil {
						t.Fatal(err)
					}
				}
			}
			// A first run finds which clock reading precedes the issue request.
			calibrate := newBinanceHarness(t, c.side)
			run(calibrate)
			calibrate.at.set(func() {
				calibrate.at.onIssue = func() { last.Store(reads.Load()); markerAtIssue.Store(afterMarker.Load()) }
			})
			if err := calibrate.quote(time.Second, c.bid, c.bidQty, c.ask, "0.3"); err != nil {
				t.Fatal(err)
			}
			calibrate.want(1, 1)
			if last.Load() == 0 {
				t.Fatal("no issue request in the calibration run")
			}
			// The clock is read once more after the marker is written and before AT is
			// asked: that reading is the one the tripped clock expires.
			if c.leg == "stop" && !c.earlierMarker && markerAtIssue.Load() != last.Load() {
				t.Fatalf("no clock reading between the stop-asked marker and the issue request (%d, %d)", markerAtIssue.Load(), last.Load())
			}
			trip.Store(last.Load())
			reads.Store(0)
			h := newBinanceHarness(t, c.side)
			run(h)
			if err := h.quote(time.Second, c.bid, c.bidQty, c.ask, "0.3"); err != nil {
				t.Fatal(err)
			}
			h.want(0, 0)
			markers, err := filepath.Glob(filepath.Join(h.journal, "lp-stop-asked:*"))
			if err != nil || len(markers) != btoi(c.earlierMarker) {
				t.Fatalf("stop-asked markers %v: %v", markers, err)
			}
			// The retry window is not used up: the very next quote asks, and a marker
			// of an earlier request is still there.
			h.runner.now = func() time.Time { return h.now }
			if err := h.quote(100*time.Millisecond, c.bid, c.bidQty, c.ask, "0.3"); err != nil {
				t.Fatal(err)
			}
			h.want(1, 1)
		})
	}
}

func btoi(b bool) int {
	if b {
		return 1
	}
	return 0
}

func cmpOr(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

// TestBinanceRunsOnlyRowsOfTheStrategyTheRegistryApproved: AT authorizes the
// strategy it derives from a row's rule version, at mock_running or live and
// without the binary's SHA. The run's -strategy-id must be that strategy, or the
// registry check the runner makes would approve a different one.
func TestBinanceRunsOnlyRowsOfTheStrategyTheRegistryApproved(t *testing.T) {
	r := newBinanceRun(t, "mock")
	other := "level_plan_e1.some-other-rule"
	r.at.set(func() { r.at.registryID = other })
	r.gate = testRegistryGateFor(t, r.at.url+strategyRegistryPath, binanceMarket, "mock", other)
	opts := options{market: binanceMarket, mode: "mock", gate: r.gate, strategyID: other, redisURL: "redis://" + r.mini.Addr(),
		plansURL: r.at.url + levelPlansPath, registryTokenEnv: "STRATRUN_TEST_PLANS_TOKEN", plansRefresh: time.Hour, confirm: true,
		journal: r.journal, gateway: r.at.url + levelChildrenPath, gatewayTokenEnv: "STRATRUN_TEST_GATEWAY_TOKEN",
		maxAge: 3 * time.Second, clock: func() time.Time { return r.now }}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runLevelPlan(ctx, opts, nil, &r.out, &r.warn) }()
	for range 40 {
		r.publish("67000.5")
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("run ended: %v", err)
	}
	if issues, children := r.counts(); issues != 0 || children != 0 || r.out.String() != "" {
		t.Fatalf("a row of another strategy was run: issues %d children %d output %s", issues, children, r.out.String())
	}
}
