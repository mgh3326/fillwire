package stratruncmd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"
)

// statusHarness judges Upbit plan rows against recorder books on a controlled
// clock, with a fake registry and no gateway: a run that can send nothing.
type statusHarness struct {
	t        *testing.T
	runner   *levelPlanRunner
	log      bytes.Buffer
	now      time.Time
	rows     map[string]planRowV2
	registry func() (registrySnapshot, error)
}

func newStatusHarness(t *testing.T) *statusHarness {
	t.Helper()
	h := &statusHarness{t: t, now: upbitStart, rows: map[string]planRowV2{}}
	h.registry = func() (registrySnapshot, error) { return h.snapshot(stageLive, testRegistrySHA), nil }
	gate := &registryGate{market: upbitMarket, id: testRegistryID, sha: testRegistrySHA, stages: registryStagesFor("shadow"),
		read: func(context.Context) (registrySnapshot, error) { return h.registry() }}
	h.runner = &levelPlanRunner{gate: gate, maxAge: 3 * time.Second, warn: io.Discard, status: newLevelStatus(),
		journal: t.TempDir(), log: json.NewEncoder(&h.log), superseded: make(map[string]int64),
		now: func() time.Time { return h.now }}
	return h
}

func (h *statusHarness) snapshot(stage, sha string) registrySnapshot {
	return registrySnapshot{Market: upbitMarket, Strategies: []registryStrategy{
		{ID: testRegistryID, SHA: sha, Markets: []string{upbitMarket}, Stage: stage}}}
}

func (h *statusHarness) row(side string, change func(*planRowV2)) {
	h.t.Helper()
	var row planRowV2
	if err := json.Unmarshal([]byte(upbitRowJSON(side, upbitStart.Add(72*time.Hour))), &row); err != nil {
		h.t.Fatal(err)
	}
	if change != nil {
		change(&row)
	}
	h.rows[row.Symbol] = row
}

// refresh is a plan refresh cycle over the current rows.
func (h *statusHarness) refresh() {
	h.t.Helper()
	var rows []planRowV2
	plans := map[Instrument]v3LevelPlan{}
	for _, row := range h.rows {
		rows = append(rows, row)
		if p, ok := compileUpbitLevelPlan(row); ok {
			plans[p.Instrument] = p
		}
	}
	h.runner.statusLoad(rows, plans, true)
}

func (h *statusHarness) book(symbol, bid, bidSize, ask, askSize string, age time.Duration) {
	h.t.Helper()
	event, err := decodeLine([]byte(upbitBook(symbol, h.now.Add(-age), bid, bidSize, ask, askSize)))
	if err != nil || event.book == nil {
		h.t.Fatalf("book line: %v", err)
	}
	h.runner.statusSee(event)
}

// cycle runs one status cycle and returns the records it wrote.
func (h *statusHarness) cycle() []levelStatusRecord {
	h.t.Helper()
	h.log.Reset()
	if err := h.runner.statusCycle(context.Background()); err != nil {
		h.t.Fatal(err)
	}
	var out []levelStatusRecord
	for _, line := range strings.Split(strings.TrimSpace(h.log.String()), "\n") {
		if line == "" {
			continue
		}
		var rec levelStatusRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			h.t.Fatal(err)
		}
		out = append(out, rec)
	}
	return out
}

func TestUpbitShadowStatusEachStatusOnceAndOnChange(t *testing.T) {
	h := newStatusHarness(t)
	h.refresh()
	if got := h.cycle(); len(got) != 0 {
		t.Fatalf("nothing is watched yet: %+v", got)
	}

	// A symbol on the feed with no row.
	h.book("KRW-ETH", "4000000.0", "1", "4001000.0", "1", 0)
	if rec := h.nextFor("KRW-ETH", statusNoPlan, ""); rec.Symbol != "KRW-ETH" || rec.PlanID != 0 || rec.BestAsk != "4001000.0" {
		t.Fatalf("no_plan record %+v", rec)
	}

	// A runnable plan that has seen no book.
	h.row("buy", nil)
	h.refresh()
	if rec := h.nextFor("KRW-BTC", statusBookUnverified, "missing"); rec.PlanID != 7 || rec.Version != 2 || rec.Leg != "entry" || rec.QuoteExchangeAt != nil {
		t.Fatalf("missing record %+v", rec)
	}

	// A book older than the quote may be, then a one-sided book.
	h.book("KRW-BTC", "99998000.0", "0.25", "99999000.0", "0.5", 4*time.Second)
	h.nextFor("KRW-BTC", statusBookUnverified, "stale")
	h.book("KRW-BTC", "99998000.0", "0.25", "99999000.0", "0", 0)
	h.nextFor("KRW-BTC", statusBookUnverified, "missing")

	// A two-sided book above the trigger, with the quote's evidence.
	h.book("KRW-BTC", "100998000.0", "0.25", "101000000.0", "0.5", time.Second)
	rec := h.nextFor("KRW-BTC", statusPriceNotReached, "")
	exchange, received := h.now.Add(-time.Second), h.now.Add(-time.Second)
	if rec.QuoteExchangeAt == nil || !rec.QuoteExchangeAt.Equal(exchange) || rec.QuoteReceivedAt == nil || !rec.QuoteReceivedAt.Equal(received) ||
		rec.BestBid != "100998000.0" || rec.BidSize != "0.25" || rec.BestAsk != "101000000.0" || rec.AskSize != "0.5" {
		t.Fatalf("quote evidence %+v", rec)
	}

	// The ask reaches the trigger.
	h.book("KRW-BTC", "99998000.0", "0.25", "100000000.0", "0.5", 0)
	if rec := h.nextFor("KRW-BTC", statusWouldSubmit, ""); rec.Leg != "entry" {
		t.Fatalf("would_submit record %+v", rec)
	}

	// The registry blocks it, for each of its reasons.
	h.registry = func() (registrySnapshot, error) { return h.snapshot("mock_pending", testRegistrySHA), nil }
	h.nextFor("KRW-BTC", statusPolicyBlocked, reasonStageChanged)
	h.registry = func() (registrySnapshot, error) { return h.snapshot(stageLive, "other"), nil }
	h.nextFor("KRW-BTC", statusPolicyBlocked, reasonSHAMismatch)
	h.registry = func() (registrySnapshot, error) { return registrySnapshot{}, errors.New("down") }
	h.nextFor("KRW-BTC", statusPolicyBlocked, reasonUnreadable)
	h.registry = func() (registrySnapshot, error) { return h.snapshot(stageLive, testRegistrySHA), nil }
	h.nextFor("KRW-BTC", statusWouldSubmit, "")

	// A newer version that is not runnable, each way.
	for _, c := range []struct {
		name, reason, planReason string
		change                   func(*planRowV2)
	}{
		{"watch", "state_watch", "no_level", func(r *planRowV2) {
			r.State, r.PlanVersion = "watch", 3
			code := "no_level"
			r.ReasonCode = &code
		}},
		{"mock only", "mock_only", "", func(r *planRowV2) { r.MockOnly, r.AccountType, r.PlanVersion = true, "mock", 4 }},
	} {
		h.row("buy", c.change)
		h.refresh()
		rec := h.nextFor("KRW-BTC", statusPlanNotRunnable, c.reason)
		if rec.PlanReason != c.planReason || rec.PlanID != 7 || rec.Version != h.rows["KRW-BTC"].PlanVersion {
			t.Fatalf("%s: %+v", c.name, rec)
		}
	}

	// An expired plan, then the batch drops it.
	h.row("buy", func(r *planRowV2) {
		expiry := h.now.Add(time.Minute)
		r.Expiry, r.PlanVersion = &expiry, 5
	})
	h.refresh()
	h.nextFor("KRW-BTC", statusWouldSubmit, "")
	h.now = h.now.Add(time.Minute)
	h.book("KRW-BTC", "99998000.0", "0.25", "100000000.0", "0.5", 0)
	h.nextFor("KRW-BTC", statusPlanNotRunnable, "expired")
	delete(h.rows, "KRW-BTC")
	h.refresh()
	if rec := h.nextFor("KRW-BTC", statusPlanNotRunnable, "superseded"); rec.Version != 5 {
		t.Fatalf("superseded record %+v", rec)
	}

	// A failed refresh judges nothing, and nothing was ever sent.
	h.runner.statusLoad(nil, nil, false)
	h.book("KRW-ETH", "1.0", "1", "2.0", "1", 0)
	if got := h.cycle(); len(got) != 0 {
		t.Fatalf("a failed refresh wrote %+v", got)
	}
}

// nextFor is next for one symbol among several.
func (h *statusHarness) nextFor(symbol, status, reason string) levelStatusRecord {
	h.t.Helper()
	var mine []levelStatusRecord
	for _, rec := range h.cycle() {
		if rec.Symbol == symbol {
			mine = append(mine, rec)
		}
	}
	if len(mine) != 1 || mine[0].Status != status || mine[0].Reason != reason {
		h.t.Fatalf("%s: cycle wrote %+v; want one %s (%s)", symbol, mine, status, reason)
	}
	if again := h.cycle(); len(again) != 0 {
		h.t.Fatalf("an unchanged status was written again: %+v", again)
	}
	return mine[0]
}

func TestUpbitShadowStatusReduceRowAndFiredLeg(t *testing.T) {
	h := newStatusHarness(t)
	h.row("reduce", nil)
	h.refresh()
	h.book("KRW-BTC", "100000000.0", "1", "100001000.0", "1", 0)
	if rec := h.nextFor("KRW-BTC", statusPriceNotReached, ""); rec.Leg != "exit" {
		t.Fatalf("%+v", rec)
	}
	h.book("KRW-BTC", "96900000.0", "0.25", "96901000.0", "1", 0)
	if rec := h.nextFor("KRW-BTC", statusWouldSubmit, ""); rec.Leg != "stop" {
		t.Fatalf("%+v", rec)
	}
}

// A fired leg writes would_submit at once, beside its shadow decision, and the
// next cycle does not repeat it.
func TestUpbitShadowFiredLegWritesStatusBesideDecision(t *testing.T) {
	h := newStatusHarness(t)
	h.row("buy", nil)
	h.refresh()
	line := upbitBook("KRW-BTC", h.now, "99998000.0", "0.25", "99999000.0", "0.5")
	event, err := decodeLine([]byte(line))
	if err != nil {
		t.Fatal(err)
	}
	h.runner.statusSee(event)
	p, _ := compileUpbitLevelPlan(h.rows["KRW-BTC"])
	if err := h.runner.handle(context.Background(), p, event); err != nil {
		t.Fatal(err)
	}
	out := h.log.String()
	if strings.Count(out, `"outcome":"shadow"`) != 1 || strings.Count(out, `"status":"would_submit"`) != 1 {
		t.Fatalf("records:\n%s", out)
	}
	if got := h.cycle(); len(got) != 0 {
		t.Fatalf("the cycle repeated it: %+v", got)
	}
}

// statusBuffer is a writer the test can read while the run still writes.
type statusBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *statusBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *statusBuffer) statuses() []levelStatusRecord {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []levelStatusRecord
	for _, line := range strings.Split(l.b.String(), "\n") {
		var rec levelStatusRecord
		if json.Unmarshal([]byte(line), &rec) == nil && rec.Strategy == "level_plan_status" {
			out = append(out, rec)
		}
	}
	return out
}

// The whole command in shadow mode against the fake AT: statuses follow the
// plan refresh and nothing is posted to the issue or child routes.
func TestUpbitShadowRunWritesStatusAndSendsNothing(t *testing.T) {
	f := newFakeUpbitAT(t, "buy", time.Now().Add(72*time.Hour))
	f.entry = func(string) string { t.Error("issue reached"); return "" }
	input, writer := io.Pipe()
	defer writer.Close()
	var out statusBuffer
	done := make(chan int, 1)
	args := []string{"-strategy", "level", "-market", "upbit", "-mode", "shadow", "-level-plans-refresh", "100ms",
		"-level-plans-url", f.url + levelPlansPath, "-registry-token-env", "STRATRUN_TEST_PLANS_TOKEN",
		"-strategy-registry-url", f.url + strategyRegistryPath, "-strategy-registry-token-env", "STRATRUN_TEST_REGISTRY_TOKEN",
		"-strategy-id", testRegistryID}
	ctx, cancel := context.WithCancel(t.Context())
	go func() { done <- Run(ctx, args, input, &out, io.Discard) }()
	wait := func(n int) []levelStatusRecord {
		t.Helper()
		for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
			if got := out.statuses(); len(got) >= n {
				return got
			}
		}
		t.Fatalf("timed out for %d status records, have %+v", n, out.statuses())
		return nil
	}
	if got := wait(1); got[0].Status != statusBookUnverified || got[0].Reason != "missing" {
		t.Fatalf("first status %+v", got[0])
	}
	if _, err := io.WriteString(writer, upbitBook("KRW-BTC", time.Now(), "100998000.0", "0.25", "101000000.0", "0.5")+"\n"); err != nil {
		t.Fatal(err)
	}
	if got := wait(2); got[1].Status != statusPriceNotReached || got[1].BestAsk != "101000000.0" {
		t.Fatalf("second status %+v", got[1])
	}
	f.set(func() { f.row = strings.Replace(f.row, `"state":"active"`, `"state":"watch"`, 1) })
	if got := wait(3); got[2].Status != statusPlanNotRunnable || got[2].Reason != "state_watch" {
		t.Fatalf("third status %+v", got[2])
	}
	cancel()
	if code := <-done; code != 0 {
		t.Fatalf("exit code %d", code)
	}
	if issues, children, _ := f.sent(); len(issues)+len(children) != 0 {
		t.Fatalf("POSTs: %d issues, %d children", len(issues), len(children))
	}
	if n := len(out.statuses()); n != 3 {
		t.Fatalf("%d status records, want 3 (each once)", n)
	}
}

// A dry replay judges each symbol on its books, on the recorded clock.
func TestUpbitDryReplayWritesStatusOnChange(t *testing.T) {
	now := time.Now()
	f := newFakeUpbitAT(t, "buy", now.Add(72*time.Hour))
	f.entry = func(string) string { t.Error("issue reached"); return "" }
	lines := upbitBook("KRW-BTC", now.Add(-time.Hour), "100998000.0", "0.25", "101000000.0", "0.5") + "\n" +
		upbitBook("KRW-BTC", now.Add(-time.Hour+time.Second), "100998000.0", "0.25", "101001000.0", "0.5") + "\n" +
		upbitBook("KRW-BTC", now.Add(-time.Hour+2*time.Second), "99998000.0", "0.25", "99999000.0", "0.5") + "\n" +
		upbitBook("KRW-ETH", now.Add(-time.Hour+3*time.Second), "4000000.0", "1", "4001000.0", "1") + "\n"
	var out bytes.Buffer
	code := Run(t.Context(), []string{"-strategy", "level", "-market", "upbit", "-level-plans-url", f.url + levelPlansPath,
		"-registry-token-env", "STRATRUN_TEST_PLANS_TOKEN"}, strings.NewReader(lines), &out, io.Discard)
	if code != 0 {
		t.Fatalf("exit %d", code)
	}
	var got []string
	for _, line := range strings.Split(strings.TrimSpace(out.String()), "\n") {
		var rec struct {
			levelStatusRecord
			Outcome string `json:"outcome"`
		}
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatal(err)
		}
		got = append(got, rec.Symbol+":"+rec.Status+rec.Outcome)
	}
	want := []string{"KRW-BTC:price_not_reached", "KRW-BTC:shadow", "KRW-BTC:would_submit", "KRW-ETH:no_plan"}
	if strings.Join(got, " ") != strings.Join(want, " ") {
		t.Fatalf("records %v; want %v", got, want)
	}
	if issues, children, _ := f.sent(); len(issues)+len(children) != 0 {
		t.Fatalf("POSTs: %d issues, %d children", len(issues), len(children))
	}
}
