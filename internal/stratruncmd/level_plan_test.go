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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/mgh3326/fillwire/internal/exec/e1"
)

func levelV3TestPlan(t *testing.T, side string) v3LevelPlan {
	t.Helper()
	rule := `"trigger":{"kind":"ask_at_or_below","params":{"session":"krx_regular","venue":"KRX","max_quote_age_seconds":"2","price":"70000"}},"order_price":{"method":"limit_at_plan","lower_bound":"70000","upper_bound":"70200"}`
	if side == "reduce" {
		rule = `"trigger":{"kind":"bid_target_or_stop","params":{"session":"krx_regular","venue":"KRX","max_quote_age_seconds":"2","target_price":"72000","stop_price":"69500","min_bid_depth":"2"}},"order_price":{"method":"limit_at_bid","lower_bound":"69000","upper_bound":"72000"}`
	}
	body := fmt.Sprintf(`{"plan_id":4,"batch_id":1,"plan_version":2,"symbol":"005930","state":"active","quote_currency":"KRW","session":"krx_regular","venue":"KRX","side":%q,"account_type":"mock","horizon":"short","mock_only":true,"v2_source":"stored","expiry":"2026-12-10T06:30:00Z","quantity":"2",%s}`, side, rule)
	var row planRowV2
	if err := json.Unmarshal([]byte(body), &row); err != nil {
		t.Fatal(err)
	}
	p, ok := compileV3LevelPlan(row)
	if !ok {
		t.Fatal("failed to compile test plan")
	}
	return p
}

func TestLevelPlanQuoteTrigger(t *testing.T) {
	buy, reduce := levelV3TestPlan(t, "buy"), levelV3TestPlan(t, "reduce")
	now := time.Date(2026, 12, 3, 1, 0, 0, 0, time.UTC)
	tests := []struct {
		name     string
		plan     v3LevelPlan
		bid, ask string
		depth    int64
		age      time.Duration
		venue    string
		want     string
		price    int64
	}{
		{"entry", buy, "69900", "70000", 10, time.Second, "KRX", "entry", 70000},
		{"bid touch is not ask touch", buy, "69900", "70100", 10, 0, "KRX", "", 0},
		{"stale", buy, "69900", "70000", 10, 3 * time.Second, "KRX", "", 0},
		{"future", buy, "69900", "70000", 10, -time.Second, "KRX", "", 0},
		{"other venue", buy, "69900", "70000", 10, 0, "NTX", "", 0},
		{"target without depth", reduce, "72100", "72200", 1, 0, "KRX", "", 0},
		{"target", reduce, "72100", "72200", 2, 0, "KRX", "target", 72000},
		{"stop clamped to floor", reduce, "68500", "68600", 1, 0, "KRX", "stop", 69000},
		{"zero bid cannot stop", reduce, "68500", "68600", 0, 0, "KRX", "", 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			book := Book{Instrument: Instrument{"kr", tt.venue, buy.Symbol}, At: now.Add(-tt.age), Bid: tt.bid, Ask: tt.ask}
			event := feedEvent{book: &book, bookBidDepth: tt.depth, bookAskDepth: 1}
			if leg, price := tt.plan.trigger(event, now, 3*time.Second); leg != tt.want || price != tt.price {
				t.Fatalf("trigger = %s at %d, want %s at %d", leg, price, tt.want, tt.price)
			}
			if leg, _ := tt.plan.trigger(event, now.Add(6*time.Hour), 24*time.Hour); leg != "" {
				t.Fatal("triggered outside regular session")
			}
		})
	}
}

func TestLevelPlanChildUncertainAcrossRestartAndSession(t *testing.T) {
	const secondID = "87654321-abcd-4321-aaaa-123456789abc"
	p := levelV3TestPlan(t, "buy")
	ctx := context.Background()
	now := time.Date(2026, 12, 3, 1, 0, 0, 0, time.UTC)
	var nextSession, stale atomic.Bool
	var issues, children atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		id, expiry := testLevelIntentID, "2026-12-03T06:30:00Z"
		if nextSession.Load() {
			id, expiry = secondID, "2026-12-04T06:30:00Z"
		}
		switch req.URL.Path {
		case "/execution-intents/level-plans/4/versions/2/intents":
			n := issues.Add(1)
			const prefix = `{"plan_id":4,"plan_version":2,"market":"kr","symbol":"005930","side":"buy","intents":[`
			if stale.Load() {
				fmt.Fprint(w, prefix+`{"leg":null,"status":"refused","reason":"plan_version_stale","detail":{}}]}`)
				return
			}
			status := "issued"
			if n == 3 {
				status = "existing"
			}
			fmt.Fprintf(w, prefix+`{"leg":null,"status":%q,"intent_id":%q,"journal_key":"lps:%s","expires_at":%q,"max_quantity":1,"limit_price_krw":70000,"order_price":null}]}`, status, id, id, expiry)
		case levelChildrenPath:
			children.Add(1)
			body, _ := io.ReadAll(req.Body)
			want := fmt.Sprintf(`{"action":"submit","intent_id":%q,"idempotency_key":"lps:%s","quantity":1,"limit_price_krw":70000}`, id, id)
			if req.Header.Get(e1.ConfirmHeader) != "lps:"+id || string(body) != want {
				t.Errorf("wrong child request: %s", body)
			}
			w.WriteHeader(http.StatusServiceUnavailable)
		default:
			t.Error("unexpected route")
		}
	}))
	defer srv.Close()
	at, err := newLevelPlanAT(srv.URL+levelChildrenPath, "gateway-token")
	if err != nil {
		t.Fatal(err)
	}
	defer at.http.CloseIdleConnections()
	dir := t.TempDir()
	newRunner := func() *levelPlanRunner {
		return &levelPlanRunner{at: at, now: func() time.Time { return now }, maxAge: 3 * time.Second, journal: dir,
			log: json.NewEncoder(io.Discard), warn: io.Discard, superseded: make(map[string]int64)}
	}
	r := newRunner()
	touch := func(age time.Duration) {
		t.Helper()
		book := Book{Instrument: p.Instrument, At: now.Add(-age), Bid: "69900", Ask: "70000"}
		if err := r.handle(ctx, p, feedEvent{book: &book, bookAskDepth: 1}); err != nil {
			t.Fatal(err)
		}
	}
	touch(3 * time.Second)
	if issues.Load() != 0 {
		t.Fatal("stale quote reached issuance")
	}
	stale.Store(true)
	touch(time.Second)
	now = now.Add(3 * time.Second)
	touch(time.Second)
	if issues.Load() != 1 || children.Load() != 0 {
		t.Fatal("superseded version retried or submitted")
	}
	stale.Store(false)
	r = newRunner()
	touch(time.Second)
	touch(time.Second)
	r = newRunner()
	touch(time.Second)
	if issues.Load() != 3 || children.Load() != 1 {
		t.Fatal("uncertain child resent after duplicate quote or restart")
	}
	nextSession.Store(true)
	now = now.AddDate(0, 0, 1)
	touch(time.Second)
	if issues.Load() != 4 || children.Load() != 2 {
		t.Fatal("active plan did not issue and use new session's key")
	}
}

func TestLevelPlanCLIShadowDefault(t *testing.T) {
	p := levelV3TestPlan(t, "buy")
	wire := plansResponseV2{Success: true, Market: "kr", SchemaVersion: levelPlansSchema, BatchID: 1,
		PlanCount: 1, Plans: []planRowV2{p.row}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method != "GET" || req.URL.Path != levelPlansPath || req.Header.Get(levelPlansTokenHeader) != "test-token" {
			t.Errorf("unexpected request %s %s", req.Method, req.URL)
		}
		_ = json.NewEncoder(w).Encode(wire)
	}))
	defer srv.Close()
	t.Setenv("STRATRUN_TEST_TOKEN", "test-token")
	raw, err := os.ReadFile("testdata/level-books.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	// Make the fixture's ask meet the plan while retaining its book topology.
	p.row.Trigger.Params["price"] = "70100"
	p.row.OrderPrice.LowerBound = "70100"
	var out, warn bytes.Buffer
	args := []string{"-strategy", "level_plan", "-level-plans-url", srv.URL + levelPlansPath,
		"-registry-token-env", "STRATRUN_TEST_TOKEN", "-gateway-url", srv.URL + levelChildrenPath}
	if code := Run(context.Background(), args, bytes.NewReader(raw), &out, &warn); code != 0 ||
		!strings.Contains(out.String(), `"outcome":"shadow"`) {
		t.Fatalf("shadow default: code=%d output=%s warnings=%s", code, &out, &warn)
	}
	if code := Run(context.Background(), append(args, "-mode", "mock"), bytes.NewReader(raw), &out, &warn); code == 0 ||
		!strings.Contains(warn.String(), "-confirm") {
		t.Fatalf("mock without confirm: code=%d warnings=%s", code, &warn)
	}
}

func TestLevelPlanMockHoldsReduceWithoutSellableEvidence(t *testing.T) {
	p := levelV3TestPlan(t, "reduce")
	now := time.Date(2026, 12, 3, 1, 0, 0, 0, time.UTC)
	var out bytes.Buffer
	// An uninitialized client will fail the test if the reduce reaches any POST.
	r := levelPlanRunner{at: &levelPlanAT{}, now: func() time.Time { return now },
		maxAge: 3 * time.Second, log: json.NewEncoder(&out)}
	book := Book{Instrument: p.Instrument, At: now, Bid: "68500", Ask: "68600"}
	if err := r.handle(context.Background(), p, feedEvent{book: &book, bookAskDepth: 1, bookBidDepth: 1}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), `"outcome":"sellable_unproven"`) || !strings.Contains(out.String(), `"leg":"stop"`) {
		t.Fatalf("expected held stop decision, got %s", &out)
	}
}

func TestLevelPlanExpiryDuringIssueSkipsChild(t *testing.T) {
	p := levelV3TestPlan(t, "buy")
	expiry := time.Date(2026, 12, 3, 6, 30, 0, 0, time.UTC)
	var replied atomic.Bool
	at := testLevelPlanIssueServer(t, expiry, func() { replied.Store(true) }, func() {
		t.Error("child POST after issuance expired")
	})
	var warning bytes.Buffer
	r := levelPlanRunner{at: at, maxAge: 3 * time.Second, journal: t.TempDir(), warn: &warning,
		now: func() time.Time {
			if replied.Load() {
				return expiry
			}
			return expiry.Add(-time.Second)
		}}
	quote := Book{Instrument: p.Instrument, At: expiry.Add(-time.Second), Bid: "69900", Ask: "70000"}
	if err := r.handle(context.Background(), p, feedEvent{book: &quote, bookAskDepth: 1}); err != nil {
		t.Fatalf("elapsed expiry stopped the runner: %v", err)
	}
	if !strings.Contains(warning.String(), "expired before submit") {
		t.Fatalf("expiry was not reported: %s", &warning)
	}
}

func TestLevelPlanReleasesUnsentReservationForFreshQuote(t *testing.T) {
	p := levelV3TestPlan(t, "buy")
	now := time.Date(2026, 12, 3, 1, 0, 0, 0, time.UTC)
	dir := t.TempDir()
	marker := filepath.Join(dir, "lps:"+testLevelIntentID)
	var children atomic.Int32
	at := testLevelPlanIssueServer(t, now.Add(5*time.Hour), func() {}, func() { children.Add(1) })
	r := levelPlanRunner{at: at, journal: dir, maxAge: 3 * time.Second, warn: io.Discard,
		now: func() time.Time {
			if _, err := os.Stat(marker); err == nil {
				return now.Add(3 * time.Second)
			}
			return now
		}}
	touch := func() {
		t.Helper()
		quote := Book{Instrument: p.Instrument, At: now, Bid: "69900", Ask: "70000"}
		if err := r.handle(context.Background(), p, feedEvent{book: &quote, bookAskDepth: 1}); err != nil {
			t.Fatal(err)
		}
	}
	touch()
	if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) || children.Load() != 0 {
		t.Fatalf("unsent reservation persisted or attempted a POST: marker stat %v, children %d", err, children.Load())
	}
	now = now.Add(4 * time.Second)
	r.now = func() time.Time { return now }
	touch()
	if children.Load() != 1 {
		t.Fatal("fresh quote did not submit the released child")
	}
}

func testLevelPlanIssueServer(t *testing.T, expiry time.Time, issue, child func()) *levelPlanAT {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/execution-intents/level-plans/4/versions/2/intents":
			issue()
			fmt.Fprintf(w, `{"plan_id":4,"plan_version":2,"market":"kr","symbol":"005930","side":"buy","intents":[{"leg":null,"status":"existing","intent_id":%q,"journal_key":"lps:%s","expires_at":%q,"max_quantity":1,"limit_price_krw":70000,"order_price":null}]}`,
				testLevelIntentID, testLevelIntentID, expiry.Format(time.RFC3339))
		case levelChildrenPath:
			child()
			fmt.Fprint(w, `{"status":"accepted"}`)
		default:
			t.Error("unexpected route")
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	at, err := newLevelPlanAT(srv.URL+levelChildrenPath, "token")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(at.http.CloseIdleConnections)
	return at
}

func TestLevelPlanStopUsesBidWhenAskEmpty(t *testing.T) {
	raw, err := os.ReadFile("testdata/level-books.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	line, _, _ := bytes.Cut(raw, []byte("\n"))
	line = bytes.Replace(line, []byte(`"ask_qty_1":"20"`), []byte(`"ask_qty_1":"0"`), 1)
	for i, price := range []int{69500, 69400, 69300, 69200, 69100} {
		before := fmt.Sprintf(`"bid_price_%d":"%d"`, i+1, 70300-100*i)
		after := fmt.Sprintf(`"bid_price_%d":"%d"`, i+1, price)
		line = bytes.Replace(line, []byte(before), []byte(after), 1)
	}
	event, err := decodeLine(line)
	if err != nil || !event.bookEmpty || event.bookBidDepth != 20 {
		t.Fatalf("expected decoded empty ask and usable bid, got %+v, %v", event, err)
	}
	p := levelV3TestPlan(t, "reduce")
	if leg, _ := p.trigger(event, event.book.At, 3*time.Second); leg != "stop" {
		t.Fatalf("empty ask suppressed stop: %q", leg)
	}
}

func TestLevelPlanRedisRetainsUnreadQuoteOnSubscriptionChange(t *testing.T) {
	testLevelPlanRedisRetainedQuote(t, false)
}

func TestLevelPlanRedisSkipsMalformedEntryInOrder(t *testing.T) {
	testLevelPlanRedisRetainedQuote(t, true)
}

func testLevelPlanRedisRetainedQuote(t *testing.T, malformed bool) {
	t.Helper()
	mini := miniredis.RunT(t)
	raw, err := os.ReadFile("testdata/level-books.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	line, _, _ := bytes.Cut(raw, []byte("\n"))
	var row struct{ Values map[string]string }
	if err := json.Unmarshal(line, &row); err != nil {
		t.Fatal(err)
	}
	fields := make([]string, 0, 2*len(row.Values))
	for key, value := range row.Values {
		fields = append(fields, key, value)
	}
	const retained = "book:kis:005930"
	if _, err := mini.XAdd(retained, "100-0", fields); err != nil {
		t.Fatal(err)
	}
	var cursors sync.Map
	cursors.Store(retained, "100-0")
	// The quote arrived after the last consumed ID but before the replacement
	// subscription started. A tail lookup on a retained stream loses it.
	if _, err := mini.XAdd(retained, "101-0", fields); err != nil {
		t.Fatal(err)
	}
	if malformed {
		if _, err := mini.XAdd(retained, "102-0", []string{"symbol", "invalid"}); err != nil {
			t.Fatal(err)
		}
		if _, err := mini.XAdd(retained, "103-0", fields); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	observed := errors.New("received unread quote")
	var ids []string
	err = readRedisStreamsFrom(ctx, "redis://"+mini.Addr(), []string{retained, "book:kis:000660"}, &cursors, func(event feedEvent) error {
		if event.redisStream != retained {
			t.Fatalf("unexpected retained quote: %s %s", event.redisStream, event.redisID)
		}
		ids = append(ids, event.redisID)
		if event.redisID == "102-0" && (event.book != nil || event.redisError == nil) {
			t.Fatal("malformed entry was not reported as a rejected quote")
		}
		if malformed && event.redisID != "103-0" {
			return nil
		}
		return observed
	})
	want := "101-0"
	if malformed {
		want = "101-0,102-0,103-0"
	}
	if !errors.Is(err, observed) || strings.Join(ids, ",") != want {
		t.Fatalf("retained subscription received IDs %v; want %s: %v", ids, want, err)
	}
}

func TestLevelPlanReusesIssuedIntentAfterSlowResponse(t *testing.T) {
	p := levelV3TestPlan(t, "buy")
	start := time.Date(2026, 12, 3, 1, 0, 0, 0, time.UTC)
	var issues, children atomic.Int32
	at := testLevelPlanIssueServer(t, start.Add(5*time.Hour), func() { issues.Add(1) }, func() { children.Add(1) })
	r := levelPlanRunner{at: at, journal: t.TempDir(), maxAge: 3 * time.Second, warn: io.Discard,
		now: func() time.Time { return start.Add(time.Duration(issues.Load()) * 3 * time.Second) }}
	touch := func(at time.Time) {
		t.Helper()
		quote := Book{Instrument: p.Instrument, At: at, Bid: "69900", Ask: "70000"}
		if err := r.handle(context.Background(), p, feedEvent{book: &quote, bookAskDepth: 1}); err != nil {
			t.Fatal(err)
		}
	}
	touch(start)
	if issues.Load() != 1 || children.Load() != 0 {
		t.Fatalf("slow issue used stale quote: issues=%d children=%d", issues.Load(), children.Load())
	}
	touch(start.Add(3 * time.Second))
	if issues.Load() != 1 || children.Load() != 1 {
		t.Fatalf("fresh quote did not use retained intent: issues=%d children=%d", issues.Load(), children.Load())
	}
}
