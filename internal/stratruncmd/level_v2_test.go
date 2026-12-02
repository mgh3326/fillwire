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
	"testing"
	"time"

	"go.yaml.in/yaml/v2"

	"github.com/mgh3326/fillwire/internal/exec"
)

const contractDir = "../../contracts/level-plans/v2/"

func yamlToJSON(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var doc any
	if err := yaml.Unmarshal(data, &doc); err != nil {
		t.Fatal(err)
	}
	var convert func(any) any
	convert = func(v any) any {
		switch v := v.(type) {
		case map[any]any:
			m := map[string]any{}
			for k, x := range v {
				m[fmt.Sprint(k)] = convert(x)
			}
			return m
		case []any:
			for i := range v {
				v[i] = convert(v[i])
			}
		}
		return v
	}
	out, err := json.Marshal(convert(doc))
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestLevelLoadsVendoredV2Examples(t *testing.T) {
	plans, skipped, err := parseLevelPlans(yamlToJSON(t, contractDir+"examples/active_kr.yaml"))
	if err != nil || len(plans) != 1 {
		t.Fatalf("plans=%+v err=%v", plans, err)
	}
	p := plans[0]
	if p.ID != "90001" || p.Version != 3 || p.Symbol != "123456" || p.Quantity != 150 || p.TriggerPrice != 10000 ||
		p.Buy != 10000 || p.BuyMax != 10200 || p.Target != 10900 || p.Stop != 9500 || p.Invalidation != 9400 ||
		p.ScoringRun != "11111111-1111-4111-8111-111111111111" || p.Batch != 4101 ||
		!p.Expires.Equal(time.Date(2026, 12, 8, 14, 59, 0, 0, time.UTC)) {
		t.Fatalf("plan = %+v", p)
	}
	if len(skipped) != 1 || !strings.Contains(skipped[0], "654321") || !strings.Contains(skipped[0], "state watch") {
		t.Fatalf("watch row not skipped with a reason: %v", skipped)
	}
	// The reduce example is a US batch: this runner is KRX only.
	if _, _, err := parseLevelPlans(yamlToJSON(t, contractDir+"examples/long_horizon_reduce.yaml")); err == nil {
		t.Fatal("a US batch loaded as a KRX batch")
	}
}

func TestLevelPlanLoaderIsStrictAndSkipsUnsupportedRows(t *testing.T) {
	good := yamlToJSON(t, contractDir+"examples/active_kr.yaml")
	mutate := func(edit func(m map[string]any)) []byte {
		var m map[string]any
		if err := json.Unmarshal(good, &m); err != nil {
			t.Fatal(err)
		}
		edit(m)
		out, _ := json.Marshal(m)
		return out
	}
	row := func(m map[string]any) map[string]any { return m["plans"].([]any)[0].(map[string]any) }
	for name, data := range map[string][]byte{
		"unknown top-level field": mutate(func(m map[string]any) { m["extra"] = 1 }),
		"unknown row field":       mutate(func(m map[string]any) { row(m)["extra"] = 1 }),
		"wrong schema":            mutate(func(m map[string]any) { m["schema_version"] = "level-plans/v1" }),
		"wrong market":            mutate(func(m map[string]any) { m["market"] = "us" }),
		"plan count":              mutate(func(m map[string]any) { m["plan_count"] = 5 }),
		"duplicate version": mutate(func(m map[string]any) {
			plans := m["plans"].([]any)
			dup := map[string]any{}
			for k, v := range row(m) {
				dup[k] = v
			}
			dup["plan_id"] = 90099
			m["plans"], m["plan_count"] = append(plans, dup), 3
		}),
		"failure response": []byte(`{"success":false,"error":"other","market":"kr"}`),
	} {
		if _, _, err := parseLevelPlans(data); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
	if plans, _, err := parseLevelPlans([]byte(`{"success":false,"error":"no_batch","market":"kr"}`)); !errors.Is(err, errNoBatch) || len(plans) != 0 {
		t.Fatalf("no_batch: %v %v", plans, err)
	}
	for name, edit := range map[string]func(r map[string]any){
		"reduce side":    func(r map[string]any) { r["side"] = "reduce" },
		"long horizon":   func(r map[string]any) { r["horizon"] = "long" },
		"other venue":    func(r map[string]any) { r["venue"] = "NXT" },
		"other session":  func(r map[string]any) { r["session"] = "nxt_pre" },
		"live account":   func(r map[string]any) { r["account_type"] = "live" },
		"not mock only":  func(r map[string]any) { r["mock_only"] = false },
		"above trigger":  func(r map[string]any) { r["trigger"].(map[string]any)["kind"] = "price_at_or_above" },
		"fractional":     func(r map[string]any) { r["quantity"] = "1.5" },
		"stop above buy": func(r map[string]any) { r["stop_price"] = "10100" },
		"zone inverted":  func(r map[string]any) { r["order_price"].(map[string]any)["upper_bound"] = "9900" },
		"no expiry":      func(r map[string]any) { r["expiry"] = nil },
		"bad max age": func(r map[string]any) {
			r["trigger"].(map[string]any)["params"].(map[string]any)["max_quote_age_seconds"] = "0"
		},
		"bad score": func(r map[string]any) {
			r["trigger"].(map[string]any)["params"].(map[string]any)["scoring_score"] = "high"
		},
		"off-tick target": func(r map[string]any) { r["sell_target_price"] = "10905" },
	} {
		plans, skipped, err := parseLevelPlans(mutate(func(m map[string]any) { edit(row(m)) }))
		if err != nil || len(plans) != 0 || len(skipped) < 1 {
			t.Errorf("%s: plans=%v skipped=%v err=%v", name, plans, skipped, err)
		}
	}
}

func TestLevelOlderVersionNeverLoads(t *testing.T) {
	good := yamlToJSON(t, contractDir+"examples/active_kr.yaml")
	var m map[string]any
	if err := json.Unmarshal(good, &m); err != nil {
		t.Fatal(err)
	}
	rows := m["plans"].([]any)
	older := map[string]any{}
	for k, v := range rows[0].(map[string]any) {
		older[k] = v
	}
	older["plan_id"], older["plan_version"] = 90000, 2
	newer := map[string]any{}
	for k, v := range rows[0].(map[string]any) {
		newer[k] = v
	}
	newer["plan_id"], newer["plan_version"], newer["state"] = 90005, 4, "watch"
	newer["trigger"], newer["order_price"], newer["expiry"] = nil, nil, nil
	m["plans"], m["plan_count"] = []any{older, rows[0], newer}, 3
	data, _ := json.Marshal(m)
	plans, skipped, err := parseLevelPlans(data)
	if err != nil || len(plans) != 0 {
		t.Fatalf("a superseded version loaded because the newest row is a watch row: %+v %v", plans, err)
	}
	if len(skipped) != 3 {
		t.Fatalf("skipped = %v", skipped)
	}
}

func TestLevelPlansHTTPContract(t *testing.T) {
	body := yamlToJSON(t, contractDir+"examples/active_kr.yaml")
	var seen *http.Request
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = r
		w.Write(body)
	}))
	defer srv.Close()
	t.Setenv("LEVEL_TOKEN_TEST", "secret")
	opts := options{plansURL: srv.URL + "/trading/api/level-plans/v2", registryTokenEnv: "LEVEL_TOKEN_TEST"}
	plans, _, err := loadLevelPlans(context.Background(), opts)
	if err != nil || len(plans) != 1 {
		t.Fatalf("plans=%v err=%v", plans, err)
	}
	if seen.URL.Path != "/trading/api/level-plans/v2" || seen.URL.RawQuery != "market=kr" ||
		seen.Header.Get("X-Level-Plans-Token") != "secret" || seen.Header.Get("Authorization") != "" {
		t.Fatalf("request = %s %v", seen.URL, seen.Header)
	}
	for _, bad := range []string{"/trading/api/level-plans", "/trading/api/level-plans/v2?market=us"} {
		opts.plansURL = srv.URL + bad
		if _, _, err := loadLevelPlans(context.Background(), opts); err == nil {
			t.Errorf("%s accepted", bad)
		}
	}
	opts.plansURL, opts.registryTokenEnv = srv.URL+"/trading/api/level-plans/v2", ""
	if _, _, err := loadLevelPlans(context.Background(), opts); err == nil {
		t.Error("endpoint accepted without a token")
	}
}

func TestLevelQuoteUsableRules(t *testing.T) {
	p, books := levelFixtures(t) // 2026-11-30 (Monday) 10:00 KST
	book := books[1]
	now := book.At.Add(time.Second)
	if !quoteUsable(p, &book, now, 3*time.Second) {
		t.Fatal("a fresh in-session KRX quote was refused")
	}
	other := book
	other.Venue = "NTX"
	early := book
	early.At = time.Date(2026, 11, 29, 23, 59, 59, 0, time.UTC) // 08:59:59 KST
	close := book
	close.At = time.Date(2026, 11, 30, 6, 30, 0, 0, time.UTC) // 15:30:00 KST
	weekend := book
	weekend.At = time.Date(2026, 11, 28, 1, 0, 0, 0, time.UTC)
	tight := p
	tight.MaxQuoteAge = time.Second
	for name, c := range map[string]struct {
		plan levelPlan
		book *Book
		ref  time.Time
	}{
		"other venue":       {p, &other, now},
		"before open":       {p, &early, early.At.Add(time.Second)},
		"after close":       {p, &close, close.At.Add(time.Second)},
		"weekend":           {p, &weekend, weekend.At.Add(time.Second)},
		"stale":             {p, &book, book.At.Add(4 * time.Second)},
		"plan max age":      {tight, &book, book.At.Add(2 * time.Second)},
		"quote from future": {p, &book, book.At.Add(-time.Second)},
		"no book":           {p, nil, now},
	} {
		if quoteUsable(c.plan, c.book, c.ref, 3*time.Second) {
			t.Errorf("%s: quote accepted", name)
		}
	}
	// The plan can tighten the operator's age but never loosen it.
	loose := p
	loose.MaxQuoteAge = time.Minute
	if quoteUsable(loose, &book, book.At.Add(10*time.Second), 3*time.Second) {
		t.Error("plan max age loosened the operator's limit")
	}
}

func TestLevelStaleQuoteNeverTriggersEntryOrStop(t *testing.T) {
	p, books := levelFixtures(t)
	g := &scriptedLevelGateway{}
	e := testLevelExecutor(p, g)
	e.maxAge, e.clock = time.Second, func() time.Time { return books[1].At.Add(2 * time.Second) }
	ctx := context.Background()
	if err := e.stepSolo(ctx, books[1].At, &books[1]); err != nil || len(g.sent) != 0 {
		t.Fatalf("stale book triggered an entry: %+v %v", g.sent, err)
	}
	e.clock = func() time.Time { return books[1].At.Add(500 * time.Millisecond) }
	if err := e.stepSolo(ctx, books[1].At, &books[1]); err != nil || len(g.sent) != 1 {
		t.Fatalf("fresh book did not trigger: %+v %v", g.sent, err)
	}
	g.views[entryLeg].FilledQty = p.Quantity
	e.clock = func() time.Time { return books[6].At.Add(2 * time.Second) }
	if err := e.stepSolo(ctx, e.clock(), &books[6]); err != nil || e.state.Triggered {
		t.Fatalf("stale bid triggered the stop: %v", err)
	}
}

func TestLevelInvalidationPriceVoidsEntry(t *testing.T) {
	p, books := levelFixtures(t)
	p.Invalidation = 70300
	e := testLevelExecutor(p, &scriptedLevelGateway{})
	if err := e.step(context.Background(), books[1].At, &books[1]); err != nil || e.wants {
		t.Fatalf("a quote at the invalidation price wanted an entry: wants=%v err=%v", e.wants, err)
	}
}

func TestLevelSupersededVersionNeverEnters(t *testing.T) {
	p, books := levelFixtures(t)
	ctx := context.Background()
	g := &scriptedLevelGateway{}
	e := testLevelExecutor(p, g)
	e.state.Superseded = true
	if err := e.stepSolo(ctx, books[1].At, &books[1]); err != nil || len(g.sent) != 0 || !e.state.Done {
		t.Fatalf("superseded version entered: sent=%+v done=%v err=%v", g.sent, e.state.Done, err)
	}
	// A version superseded after its entry is working cancels the entry and
	// keeps managing what filled.
	g = &scriptedLevelGateway{}
	e = testLevelExecutor(p, g)
	if err := e.stepSolo(ctx, books[1].At, &books[1]); err != nil || len(g.sent) != 1 {
		t.Fatal(err)
	}
	e.state.Superseded = true
	g.views[entryLeg].FilledQty = 1
	if err := e.stepSolo(ctx, books[2].At, &books[2]); err != nil {
		t.Fatal(err)
	}
	if len(g.sent) < 2 || g.sent[1].Action != exec.ActCancel || g.sent[1].TargetKey != g.sent[0].Key {
		t.Fatalf("superseded entry was not cancelled: %+v", g.sent)
	}
}

func TestLevelRefreshSupersedesAndLapses(t *testing.T) {
	p, books := levelFixtures(t)
	e := testLevelExecutor(p, &scriptedLevelGateway{})
	r := newLevelRefresher(options{plansRefresh: time.Second}, []*levelExecutor{e}, &bytes.Buffer{})
	now := books[1].At
	r.apply([]levelPlan{p}, now)
	if e.state.Superseded || !e.planCurrent(now.Add(2*time.Second)) || e.planCurrent(now.Add(3*time.Second)) {
		t.Fatalf("confirmation window wrong: %+v until %v", e.state, e.currentUntil)
	}
	// A lapsed confirmation holds the entry back, not the exits.
	if err := e.step(context.Background(), now.Add(3*time.Second), &books[1]); err != nil || e.wants {
		t.Fatalf("an unconfirmed version wanted an entry: %v", err)
	}
	newer := p
	newer.ID, newer.Version = "90002", p.Version+1
	e = testLevelExecutor(p, &scriptedLevelGateway{})
	r.executors = []*levelExecutor{e}
	r.apply([]levelPlan{newer}, now)
	if !e.state.Superseded {
		t.Fatal("a newer served version did not supersede")
	}
	other := testLevelExecutor(p, &scriptedLevelGateway{})
	r.executors = []*levelExecutor{other}
	r.apply(nil, now)
	if !other.state.Superseded {
		t.Fatal("a plan the batch no longer carries stayed current")
	}
}

func TestLevelRankingFiltersThenOrdersByScore(t *testing.T) {
	p, books := levelFixtures(t)
	mk := func(symbol, id, score string, quantity int64) *levelExecutor {
		q := p
		q.Symbol, q.ID, q.Score, q.Quantity = symbol, id, score, quantity
		e := testLevelExecutor(q, &scriptedLevelGateway{})
		book := books[1]
		book.Instrument = q.Instrument
		if err := e.step(context.Background(), book.At, &book); err != nil || !e.wants {
			t.Fatalf("%s did not want an entry: %v", symbol, err)
		}
		return e
	}
	sent := func(es ...*levelExecutor) (out []string) {
		for _, e := range es {
			if len(e.gateway.(*scriptedLevelGateway).sent) > 0 {
				out = append(out, e.state.Plan.Symbol)
			}
		}
		return out
	}
	notional := p.Buy * 4
	// Without a limit every wanting plan sends.
	a, b, c := mk("000010", "11", "1.5", 4), mk("000020", "12", "9", 4), mk("000030", "13", "", 4)
	if err := (&levelRanker{executors: []*levelExecutor{a, b, c}}).admit(context.Background(), books[1].At); err != nil {
		t.Fatal(err)
	}
	if got := sent(a, b, c); len(got) != 3 {
		t.Fatalf("sent %v", got)
	}
	// With room for two entries the two best scores win; the unscored plan
	// ranks last and the one over the per-plan limit never competes.
	a, b, c = mk("000010", "11", "1.5", 4), mk("000020", "12", "9", 4), mk("000030", "13", "", 4)
	huge := mk("000040", "14", "100", 40)
	if err := (&levelRanker{limit: 2 * notional, executors: []*levelExecutor{a, b, c, huge}}).admit(context.Background(), books[1].At); err != nil {
		t.Fatal(err)
	}
	if got := sent(a, b, c, huge); len(got) != 2 || got[0] != "000010" || got[1] != "000020" {
		t.Fatalf("sent %v, want the two best-scored plans within the limit", got)
	}
	// An already committed entry counts against the limit.
	a, b = mk("000010", "11", "1.5", 4), mk("000020", "12", "9", 4)
	committed := testLevelExecutor(p, &scriptedLevelGateway{})
	committed.state.Entry.Seq = 1
	if err := (&levelRanker{limit: 2 * notional, executors: []*levelExecutor{committed, a, b}}).admit(context.Background(), books[1].At); err != nil {
		t.Fatal(err)
	}
	if got := sent(a, b); len(got) != 1 || got[0] != "000020" {
		t.Fatalf("sent %v, want only the best score", got)
	}
	// Ties on score fall back to plan id, then symbol.
	x, y := mk("000050", "21", "3", 4), mk("000060", "20", "3", 4)
	if err := (&levelRanker{limit: notional, executors: []*levelExecutor{x, y}}).admit(context.Background(), books[1].At); err != nil {
		t.Fatal(err)
	}
	if got := sent(x, y); len(got) != 1 || got[0] != "000060" {
		t.Fatalf("sent %v, want the lower plan id", got)
	}
}

func TestLevelDuplicateAndReconnectSendOnce(t *testing.T) {
	p, books := levelFixtures(t)
	ctx := context.Background()
	g := &scriptedLevelGateway{}
	dir := t.TempDir()
	ids := [3]string{"entry", "target", "stop"}
	e := testLevelExecutor(p, g)
	closeJournal, err := openLevelJournal(e, dir, ids)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ { // the same trigger event, delivered repeatedly
		if err := e.stepSolo(ctx, books[1].At, &books[1]); err != nil {
			t.Fatal(err)
		}
	}
	if len(g.sent) != 1 {
		t.Fatalf("duplicate event sent %d children", len(g.sent))
	}
	closeJournal()
	// Reconnect: the process restarts from the journal and the feed replays
	// the same and earlier events.
	e = testLevelExecutor(p, g)
	if closeJournal, err = openLevelJournal(e, dir, ids); err != nil {
		t.Fatal(err)
	}
	defer closeJournal()
	for _, i := range []int{0, 1, 1, 2} {
		if err := e.stepSolo(ctx, books[i].At, &books[i]); err != nil {
			t.Fatal(err)
		}
	}
	if len(g.sent) != 1 || e.state.Entry.Seq != 1 {
		t.Fatalf("reconnect resent: %+v", g.sent)
	}
	// A reservation whose response was lost reuses its child key: the child
	// is recovered by lookup, never POSTed again.
	g2 := &scriptedLevelGateway{uncertain: true}
	e = testLevelExecutor(levelPlan{}, g2)
	e = testLevelExecutor(p, g2)
	if err := e.stepSolo(ctx, books[1].At, &books[1]); err != nil {
		t.Fatal(err)
	}
	key := g2.sent[0].Key
	g2.recovered, g2.uncertain = true, false
	if err := e.stepSolo(ctx, books[1].At, &books[1]); err != nil || len(g2.sent) != 1 || e.state.Entry.Working != key {
		t.Fatalf("lost response was resent: %+v err=%v", g2.sent, err)
	}
}

// dryReplay runs the CLI on a v2 plan file and book lines.
func dryReplay(t *testing.T, plans []byte, books string, extra ...string) (children []exec.Child, planIDs []string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "plans.json")
	if err := os.WriteFile(path, plans, 0o600); err != nil {
		t.Fatal(err)
	}
	var out, errBuf bytes.Buffer
	args := append([]string{"-strategy", "level", "-level-plans-fixture", path}, extra...)
	if code := Run(context.Background(), args, strings.NewReader(books), &out, &errBuf); code != 0 {
		t.Fatalf("code=%d stderr=%s", code, &errBuf)
	}
	dec := json.NewDecoder(&out)
	for dec.More() {
		var line struct {
			PlanID string     `json:"plan_id"`
			Dry    bool       `json:"dry_run"`
			Child  exec.Child `json:"child"`
		}
		if err := dec.Decode(&line); err != nil || !line.Dry {
			t.Fatalf("output line: %+v %v", line, err)
		}
		children, planIDs = append(children, line.Child), append(planIDs, line.PlanID)
	}
	return children, planIDs
}

func bookLine(symbol string, at time.Time, bid, ask int) string {
	var levels strings.Builder
	for i := 1; i <= 5; i++ { // one-won steps keep every level a valid price
		fmt.Fprintf(&levels, `,"bid_price_%d":"%d","ask_price_%d":"%d","bid_qty_%d":"500","ask_qty_%d":"500"`,
			i, bid-(i-1), i, ask+(i-1), i, i)
	}
	return fmt.Sprintf(`{"values":{"symbol":%q,"source":"ws","ts_exchange":%q,"ts_received":%q%s}}`+"\n",
		symbol, at.Format(time.RFC3339), at.Format(time.RFC3339), levels.String())
}

func TestLevelDryReplayFromV2Example(t *testing.T) {
	plans := yamlToJSON(t, contractDir+"examples/active_kr.yaml")
	t0 := time.Date(2026, 12, 2, 1, 0, 0, 0, time.UTC) // 10:00 KST
	var books strings.Builder
	for i, q := range [][2]int{{9950, 10100}, {9900, 10000}, {9890, 9990}, {9600, 9700}, {9490, 9500}, {9480, 9490}} {
		books.WriteString(bookLine("123456", t0.Add(time.Duration(i)*time.Second), q[0], q[1]))
	}
	children, _ := dryReplay(t, plans, books.String())
	type step struct {
		action     string
		qty, price int64
	}
	want := []step{{exec.ActSubmit, 150, 10000}, {exec.ActSubmit, 150, 10900}, {exec.ActCancel, 0, 0}, {exec.ActSubmit, 150, 9490}}
	if len(children) != len(want) {
		t.Fatalf("children = %+v", children)
	}
	for i, w := range want {
		c := children[i]
		if c.Action != w.action || c.Qty != w.qty || c.Price != w.price {
			t.Errorf("child %d = %+v, want %+v", i, c, w)
		}
	}
	if children[2].TargetKey != children[1].Key {
		t.Errorf("cancel targets %q, want the target %q", children[2].TargetKey, children[1].Key)
	}
	// The same events delivered twice, then the whole feed replayed, send nothing more.
	again, _ := dryReplay(t, plans, books.String()+books.String())
	if len(again) != len(want) {
		t.Fatalf("duplicate and reconnect replay sent %d children, want %d", len(again), len(want))
	}
}

func TestLevelDryReplayRefusesOtherSessionAndStaleQuotes(t *testing.T) {
	plans := yamlToJSON(t, contractDir+"examples/active_kr.yaml")
	t0 := time.Date(2026, 12, 2, 1, 0, 0, 0, time.UTC)
	for name, at := range map[string]time.Time{
		"before the open": time.Date(2026, 12, 1, 23, 30, 0, 0, time.UTC), // 08:30 KST
		"after the close": time.Date(2026, 12, 2, 7, 0, 0, 0, time.UTC),   // 16:00 KST
		"on a weekend":    time.Date(2026, 12, 5, 1, 0, 0, 0, time.UTC),
	} {
		if children, _ := dryReplay(t, plans, bookLine("123456", at, 9900, 10000)); len(children) != 0 {
			t.Errorf("%s: %+v", name, children)
		}
	}
	// A quote one minute behind its receipt time is stale under -max-age.
	stale := strings.Replace(bookLine("123456", t0, 9900, 10000), `"ts_exchange":"`+t0.Format(time.RFC3339), `"ts_exchange":"`+t0.Add(-time.Minute).Format(time.RFC3339), 1)
	if children, _ := dryReplay(t, plans, stale); len(children) != 0 {
		t.Errorf("stale: %+v", children)
	}
	if children, _ := dryReplay(t, plans, bookLine("123456", t0, 9900, 10000)); len(children) != 1 {
		t.Errorf("control quote did not trigger: %+v", children)
	}
}

func TestLevelDryReplayRanksPlansTriggeredTogether(t *testing.T) {
	var m map[string]any
	if err := json.Unmarshal(yamlToJSON(t, contractDir+"examples/active_kr.yaml"), &m); err != nil {
		t.Fatal(err)
	}
	base := m["plans"].([]any)[0].(map[string]any)
	var rows []any
	for i, c := range []struct{ symbol, score string }{{"100001", "1"}, {"100002", "5"}, {"100003", "3"}} {
		r := map[string]any{}
		for k, v := range base {
			r[k] = v
		}
		trigger := map[string]any{"kind": "price_at_or_below", "params": map[string]any{"price": "10000", "scoring_score": c.score}}
		r["plan_id"], r["symbol"], r["trigger"] = 91000+i, c.symbol, trigger
		rows = append(rows, r)
	}
	m["plans"], m["plan_count"] = rows, 3
	plans, _ := json.Marshal(m)
	t0 := time.Date(2026, 12, 2, 1, 0, 0, 0, time.UTC)
	var books strings.Builder
	for _, s := range []string{"100001", "100002", "100003"} {
		books.WriteString(bookLine(s, t0, 9900, 10000))
	}
	// Room for two entries of 150 x 10000: the best two scores send.
	children, ids := dryReplay(t, plans, books.String(), "-account-limit-krw", "3000000")
	var got []string
	for i, c := range children {
		if c.Action == exec.ActSubmit && c.Key != "" && strings.HasSuffix(c.Key, ":0:1") {
			got = append(got, ids[i])
		}
	}
	if len(got) != 2 || got[0] != "91001" || got[1] != "91002" {
		t.Fatalf("entries for plans %v, want 91001 (score 5) then 91002 (score 3); children %+v", got, children)
	}
}

func TestLevelNoBatchOnRefreshDoesNotSupersede(t *testing.T) {
	_, books := levelFixtures(t)
	p, _ := levelFixtures(t)
	e := testLevelExecutor(p, &scriptedLevelGateway{})
	dir := t.TempDir()
	path := filepath.Join(dir, "plans.json")
	if err := os.WriteFile(path, []byte(`{"success":false,"error":"no_batch","market":"kr"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	var warn bytes.Buffer
	r := newLevelRefresher(options{plansRefresh: time.Second, plansFixture: path}, []*levelExecutor{e}, &warn)
	r.poll(context.Background(), books[1].At)
	var res levelRefreshResult
	select {
	case res = <-r.results:
	case <-time.After(5 * time.Second):
		t.Fatal("refresh did not answer")
	}
	if !errors.Is(res.err, errNoBatch) {
		t.Fatalf("no_batch refresh result = %+v", res)
	}
	r.results <- res
	r.poll(context.Background(), books[1].At)
	if e.state.Superseded || e.state.Done {
		t.Fatal("an empty answer withdrew a watched plan")
	}
}

func TestLevelReservationUnknownToGatewayIsResentWithSameKey(t *testing.T) {
	p, books := levelFixtures(t)
	ctx := context.Background()
	g := &scriptedLevelGateway{uncertain: true}
	e := testLevelExecutor(p, g)
	if err := e.stepSolo(ctx, books[1].At, &books[1]); err != nil || e.state.Pending == nil {
		t.Fatalf("setup: pending=%v err=%v", e.state.Pending, err)
	}
	key := e.state.Pending.Key
	// The first POST never recorded anything: lookup answers "unknown key".
	g.unknown = true
	if err := e.step(ctx, books[2].At, &books[2]); err != nil || e.state.Pending == nil || len(g.sent) != 2 {
		t.Fatalf("still failing transport must keep the reservation: pending=%v sent=%d err=%v", e.state.Pending, len(g.sent), err)
	}
	g.uncertain = false
	if err := e.step(ctx, books[3].At, &books[3]); err != nil {
		t.Fatal(err)
	}
	if e.state.Pending != nil || e.state.Entry.Working != key || len(g.sent) != 3 {
		t.Fatalf("reservation stuck: pending=%v working=%q sent=%d", e.state.Pending, e.state.Entry.Working, len(g.sent))
	}
	for _, c := range g.sent {
		if c.Key != key {
			t.Fatalf("resend used a new key: %+v", g.sent)
		}
	}
	// A pending cancel is delivered the same way, so expiry is not blocked.
	g.unknown, g.uncertain = false, true
	if err := e.step(ctx, p.Expires, nil); err != nil || e.state.Pending == nil || e.state.Pending.Action != exec.ActCancel {
		t.Fatalf("expiry cancel did not reserve: %+v %v", e.state.Pending, err)
	}
	cancelKey := e.state.Pending.Key
	g.unknown, g.uncertain = true, false
	if err := e.step(ctx, p.Expires.Add(time.Second), nil); err != nil || e.state.Pending != nil || !e.state.Entry.CancelSent {
		t.Fatalf("pending cancel never delivered: pending=%v state=%+v err=%v", e.state.Pending, e.state.Entry, err)
	}
	if last := g.sent[len(g.sent)-1]; last.Key != cancelKey || last.Action != exec.ActCancel {
		t.Fatalf("cancel resend = %+v", last)
	}
}

func TestLevelStartupKeepsJournaledPlansDuringPlanOutage(t *testing.T) {
	p, _ := levelFixtures(t)
	dir := t.TempDir()
	closeJournal, err := openLevelJournal(testLevelExecutor(p, &scriptedLevelGateway{}), dir, [3]string{"entry", "target", "stop"})
	if err != nil {
		t.Fatal(err)
	}
	closeJournal()
	missing := filepath.Join(dir, "absent.json")
	var warn bytes.Buffer
	opts := options{mode: "mock", plansFixture: missing, journal: dir}
	plans, retained, unconfirmed, err := startupLevelPlans(context.Background(), opts, &warn)
	if err != nil || len(plans) != 1 || plans[0].key() != p.key() || !unconfirmed || retained[p.Symbol] {
		t.Fatalf("outage dropped the journaled plan: plans=%+v retained=%v unconfirmed=%v err=%v", plans, retained, unconfirmed, err)
	}
	if !strings.Contains(warn.String(), "managing journaled plans only") {
		t.Fatalf("no warning: %q", &warn)
	}
	// Nothing journaled: the failure is the answer. Dry never hides it.
	if _, _, _, err := startupLevelPlans(context.Background(), options{mode: "mock", plansFixture: missing, journal: t.TempDir()}, &warn); err == nil {
		t.Fatal("plan outage with no journal was hidden")
	}
	opts.mode = "dry"
	if _, _, _, err := startupLevelPlans(context.Background(), opts, &warn); err == nil {
		t.Fatal("dry mode hid a plan source failure")
	}
}

func TestLevelRankingIsATotalOrder(t *testing.T) {
	a := levelPlan{ID: "30", Symbol: "A", Rank: 1}
	b := levelPlan{ID: "20", Symbol: "B"}
	c := levelPlan{ID: "10", Symbol: "C", Rank: 2}
	plans := []levelPlan{a, b, c}
	for _, x := range plans {
		if rankBefore(x, x) {
			t.Fatalf("%s before itself", x.Symbol)
		}
		for _, y := range plans {
			for _, z := range plans {
				if rankBefore(x, y) && rankBefore(y, z) && !rankBefore(x, z) {
					t.Fatalf("not transitive: %s < %s < %s", x.Symbol, y.Symbol, z.Symbol)
				}
			}
		}
	}
	if !rankBefore(a, c) || !rankBefore(c, b) || !rankBefore(a, b) {
		t.Fatal("ranked plans must precede the unranked one, by rank")
	}
}

func TestLevelInvalidatedBookCancelsWantedEntry(t *testing.T) {
	p, books := levelFixtures(t)
	ctx := context.Background()
	for name, invalidate := range map[string]func(*levelExecutor, time.Time) error{
		"empty book": func(e *levelExecutor, now time.Time) error {
			return e.redisBook(ctx, feedEvent{book: &books[1], bookEmpty: true}, now)
		},
		"disconnect": func(e *levelExecutor, _ time.Time) error { e.dropBook(); return nil },
	} {
		g := &scriptedLevelGateway{}
		e := testLevelExecutor(p, g)
		e.maxAge = 3 * time.Second
		now := books[1].At.Add(100 * time.Millisecond)
		if err := e.redisBook(ctx, feedEvent{book: &books[1]}, now); err != nil || !e.wants {
			t.Fatalf("%s: eligible book did not want an entry: %v", name, err)
		}
		if err := invalidate(e, now); err != nil {
			t.Fatal(err)
		}
		if err := (&levelRanker{executors: []*levelExecutor{e}}).admit(ctx, now); err != nil || len(g.sent) != 0 {
			t.Fatalf("%s: an invalidated quote still sent: %+v %v", name, g.sent, err)
		}
		// A later eligible book can set the signal again.
		if err := e.redisBook(ctx, feedEvent{book: &books[2]}, books[2].At); err != nil || !e.wants {
			t.Fatalf("%s: later book did not want an entry: %v", name, err)
		}
	}
}

func TestLevelRankerRechecksBeforeEachEntry(t *testing.T) {
	p, books := levelFixtures(t)
	ctx := context.Background()
	mk := func(symbol, id, score string) *levelExecutor {
		q := p
		q.Symbol, q.ID, q.Score = symbol, id, score
		g := &scriptedLevelGateway{}
		e := testLevelExecutor(q, g)
		e.maxAge = time.Second
		book := books[1]
		book.Instrument = q.Instrument
		if err := e.step(ctx, book.At, &book); err != nil || !e.wants {
			t.Fatalf("%s did not want an entry: %v", symbol, err)
		}
		return e
	}
	first, second := mk("000010", "11", "9"), mk("000020", "12", "1")
	calls := 0
	r := &levelRanker{executors: []*levelExecutor{first, second}, clock: func() time.Time {
		calls++
		return books[1].At.Add(time.Duration(calls) * 600 * time.Millisecond) // the second send is 1.2s after the quote
	}}
	if err := r.admit(ctx, books[1].At); err != nil {
		t.Fatal(err)
	}
	if len(first.gateway.(*scriptedLevelGateway).sent) != 1 || len(second.gateway.(*scriptedLevelGateway).sent) != 0 {
		t.Fatal("the second candidate was sent with a quote past its age limit")
	}
	// A skipped candidate does not use the account limit.
	a, b, c := mk("000030", "13", "9"), mk("000040", "14", "5"), mk("000050", "15", "1")
	calls = 0
	r = &levelRanker{limit: 2 * p.notional(), executors: []*levelExecutor{a, b, c}, clock: func() time.Time {
		calls++
		if calls == 2 {
			return books[1].At.Add(5 * time.Second)
		}
		return books[1].At.Add(100 * time.Millisecond)
	}}
	if err := r.admit(ctx, books[1].At); err != nil {
		t.Fatal(err)
	}
	sent := func(e *levelExecutor) int { return len(e.gateway.(*scriptedLevelGateway).sent) }
	if sent(a) != 1 || sent(b) != 0 || sent(c) != 1 {
		t.Fatalf("sent a=%d b=%d c=%d, want the stale candidate skipped and the budget kept for the next", sent(a), sent(b), sent(c))
	}
}

func TestLevelStaleRefreshResultDoesNotReenableEntry(t *testing.T) {
	p, books := levelFixtures(t)
	e := testLevelExecutor(p, &scriptedLevelGateway{})
	r := newLevelRefresher(options{plansRefresh: time.Second}, []*levelExecutor{e}, &bytes.Buffer{})
	fetched := books[1].At
	consumed := fetched.Add(4 * time.Second)
	r.next = consumed.Add(time.Hour)
	r.inflight = true
	r.results <- levelRefreshResult{plans: []levelPlan{p}, at: fetched}
	r.poll(context.Background(), consumed)
	if e.planCurrent(consumed) {
		t.Fatalf("a result fetched 4s earlier extended confirmation to %v", e.currentUntil)
	}
	if !e.planCurrent(fetched.Add(2 * time.Second)) {
		t.Fatal("the confirmation window did not start at the fetch time")
	}
}

func TestLevelFeedServesTimerUnderContinuousBooks(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	book := &Book{}
	ticks := 0
	err := runLevelFeed(ctx, func(ctx context.Context, deliver func(feedEvent) error) error {
		for {
			if err := deliver(feedEvent{book: book}); err != nil {
				return err
			}
		}
	}, func(feedEvent) error { time.Sleep(50 * time.Microsecond); return nil }, func() {}, func() error {
		ticks++
		if ticks == 4 {
			cancel()
		}
		return nil
	}, func() error { return nil }, time.Millisecond)
	if !errors.Is(err, context.Canceled) || ticks < 4 {
		t.Fatalf("timer starved under continuous books: ticks=%d err=%v", ticks, err)
	}
}

func TestLevelUnknownReservationIsResentOnlyWhileAllowed(t *testing.T) {
	p, books := levelFixtures(t)
	ctx := context.Background()
	reserve := func() (*levelExecutor, *scriptedLevelGateway) {
		g := &scriptedLevelGateway{uncertain: true}
		e := testLevelExecutor(p, g)
		if err := e.stepSolo(ctx, books[1].At, &books[1]); err != nil || e.state.Pending == nil {
			t.Fatalf("setup: %v %v", e.state.Pending, err)
		}
		g.unknown, g.uncertain = true, false
		return e, g
	}
	for name, c := range map[string]struct {
		prepare func(*levelExecutor)
		at      time.Time
	}{
		"plan expired":    {func(*levelExecutor) {}, p.Expires},
		"superseded":      {func(e *levelExecutor) { e.state.Superseded = true }, books[2].At},
		"unconfirmed":     {func(e *levelExecutor) { e.currentUntil = books[1].At }, books[2].At},
		"mandate expired": {func(e *levelExecutor) { e.mandates[entryLeg].ExpiresAt = books[1].At }, books[2].At},
	} {
		e, g := reserve()
		c.prepare(e)
		if err := e.step(ctx, c.at, nil); err != nil {
			t.Fatal(err)
		}
		if len(g.sent) != 1 || e.state.Pending != nil || e.state.Entry.Working != "" || e.state.Entry.Seq != 1 {
			t.Errorf("%s: sent=%d pending=%v working=%q seq=%d, want the unsent buy dropped with its sequence consumed",
				name, len(g.sent), e.state.Pending, e.state.Entry.Working, e.state.Entry.Seq)
		}
	}
	// A reserved exit is not an entry: plan expiry does not stop it, an expired mandate does.
	e, g := reserve()
	g.uncertain = false
	e.state.Pending = &exec.Child{Action: exec.ActSubmit, IntentID: "target", Key: "level:x:1:1", Qty: 1, Price: p.Target}
	e.state.Target.Seq = 1
	e.state.Entry = levelLeg{Seq: 1, Filled: 1}
	g.sent = nil
	if err := e.step(ctx, p.Expires.Add(time.Second), nil); err != nil || len(g.sent) != 1 || g.sent[0].Key != "level:x:1:1" {
		t.Fatalf("an exit reservation after plan expiry: sent=%+v err=%v", g.sent, err)
	}
	e, g = reserve()
	e.state.Pending = &exec.Child{Action: exec.ActSubmit, IntentID: "target", Key: "level:x:1:1", Qty: 1, Price: p.Target}
	e.state.Entry = levelLeg{Seq: 1, Filled: 1}
	e.mandates[targetLeg].ExpiresAt = books[1].At
	g.sent = nil
	if err := e.step(ctx, books[2].At, nil); err != nil || len(g.sent) != 0 || e.state.Pending != nil {
		t.Fatalf("an exit past its mandate was resent: sent=%+v pending=%v err=%v", g.sent, e.state.Pending, err)
	}
}

func TestLevelStartupNoBatchKeepsUnenteredJournal(t *testing.T) {
	p, _ := levelFixtures(t)
	dir := t.TempDir()
	closeJournal, err := openLevelJournal(testLevelExecutor(p, &scriptedLevelGateway{}), dir, [3]string{"entry", "target", "stop"})
	if err != nil {
		t.Fatal(err)
	}
	closeJournal()
	empty := filepath.Join(dir, "empty.json")
	if err := os.WriteFile(empty, []byte(`{"success":false,"error":"no_batch","market":"kr"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	plans, retained, unconfirmed, err := startupLevelPlans(context.Background(), options{mode: "mock", plansFixture: empty, journal: dir}, io.Discard)
	if err != nil || len(plans) != 1 || plans[0].key() != p.key() || retained[p.Symbol] || !unconfirmed {
		t.Fatalf("no_batch withdrew the journaled plan: plans=%+v retained=%v unconfirmed=%v err=%v", plans, retained, unconfirmed, err)
	}
	// Nothing journaled: an empty batch is simply no work.
	plans, _, _, err = startupLevelPlans(context.Background(), options{mode: "mock", plansFixture: empty, journal: t.TempDir()}, io.Discard)
	if err != nil || len(plans) != 0 {
		t.Fatalf("empty batch with no journal: %+v %v", plans, err)
	}
}
