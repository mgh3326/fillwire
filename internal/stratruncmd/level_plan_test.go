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
	"strings"
	"sync/atomic"
	"testing"
	"time"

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
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			book := Book{Instrument: Instrument{"kr", tt.venue, buy.Symbol}, At: now.Add(-tt.age), Bid: tt.bid, Ask: tt.ask}
			event := feedEvent{book: &book, bookBidDepth: tt.depth}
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
		if err := r.handle(ctx, p, feedEvent{book: &book}); err != nil {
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
	if err := r.handle(context.Background(), p, feedEvent{book: &book}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), `"outcome":"sellable_unproven"`) || !strings.Contains(out.String(), `"leg":"stop"`) {
		t.Fatalf("expected held stop decision, got %s", &out)
	}
}
