package stratruncmd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/exec"
)

type scriptedLevelGateway struct {
	cancelRefusals int
	recovered      bool
	sent           []exec.Child
	views          [3]exec.View
	terminal       [3]bool
	uncertain      bool
	unknown        bool // the gateway has no record of any reserved child
}

func (g *scriptedLevelGateway) send(i int, child exec.Child) (exec.Outcome, error) {
	g.sent = append(g.sent, child)
	if g.uncertain {
		return exec.Outcome{}, errors.New("response lost")
	}
	if child.Action == exec.ActCancel && g.cancelRefusals > 0 {
		g.cancelRefusals--
		return exec.Outcome{Key: child.Key, Status: exec.StatusRefused}, nil
	}
	if child.Action == exec.ActSubmit {
		g.views[i].Order = &exec.Order{Key: child.Key, Price: child.Price, Qty: child.Qty}
	} else {
		g.views[i].Order = nil
	}
	return exec.Outcome{Key: child.Key, Status: exec.StatusAccepted}, nil
}

func (g *scriptedLevelGateway) lookup(_ context.Context, i int, child exec.Child) (exec.Outcome, error) {
	if g.unknown {
		return exec.Outcome{}, errChildUnknown
	}
	if !g.recovered {
		return exec.Outcome{}, errors.New("not yet recorded")
	}
	g.views[i].Order = &exec.Order{Key: child.Key, Price: child.Price, Qty: child.Qty}
	return exec.Outcome{Key: child.Key, Status: exec.StatusAccepted}, nil
}

func (g *scriptedLevelGateway) status(_ context.Context, i int, _ string, _ int64) (exec.View, bool, error) {
	return g.views[i], g.terminal[i], nil
}

const testStopFloor = 69500

// stepSolo is step plus an immediate release of a wanted entry, as the ranker
// does for a single plan.
func (e *levelExecutor) stepSolo(ctx context.Context, now time.Time, book *Book) error {
	if err := e.step(ctx, now, book); err != nil || !e.wants {
		return err
	}
	return e.submitEntry(ctx, now)
}

func levelFixtures(t *testing.T) (levelPlan, []Book) {
	t.Helper()
	plans, _, err := loadLevelPlans(context.Background(), options{plansFixture: "testdata/level-plans.json"})
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.Open("testdata/level-books.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var book []Book
	if err := readJSONL(context.Background(), levelPlansMarket, f, func(ev feedEvent) error {
		book = append(book, *ev.book)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return plans[0], book
}

func testLevelExecutor(p levelPlan, g *scriptedLevelGateway) *levelExecutor {
	e := &levelExecutor{state: levelState{Plan: p}, gateway: g, log: json.NewEncoder(io.Discard), warn: io.Discard,
		save: func(levelState) error { return nil }}
	for i := range e.mandates {
		in := exec.Intent{Side: exec.Sell, MaxQuantity: p.Quantity, MaxNotionalKRW: 1_000_000,
			LimitPriceKRW: testStopFloor, ExpiresAt: p.Expires.Add(time.Hour),
			Inventory: exec.Inventory{PositionAtAuthorization: 10, MaxPositionAfter: 20}}
		if i == entryLeg {
			in.Side, in.LimitPriceKRW = exec.Buy, p.Buy
		}
		in.IntentID = [3]string{"entry", "target", "stop"}[i]
		e.state.MandateIDs[i] = in.IntentID
		e.mandates[i] = in
	}
	return e
}

func TestLevelTouchAndGap(t *testing.T) {
	p, books := levelFixtures(t)
	for _, index := range []int{1, 2} {
		g := &scriptedLevelGateway{}
		e := testLevelExecutor(p, g)
		for _, tick := range []Book{books[0], books[index], books[3]} {
			if err := e.stepSolo(context.Background(), tick.At, &tick); err != nil {
				t.Fatal(err)
			}
		}
		if len(g.sent) != 1 || g.sent[0].Qty != p.Quantity || g.sent[0].Price != p.Buy || g.sent[0].Action != exec.ActSubmit {
			t.Fatalf("entry children = %+v", g.sent)
		}
	}
}

func TestLevelPartialExpiryAndStop(t *testing.T) {
	p, books := levelFixtures(t)
	g := &scriptedLevelGateway{}
	e := testLevelExecutor(p, g)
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
		if len(g.sent) != count {
			t.Fatalf("book %d: children = %+v, want %d", index, g.sent, count)
		}
	}
	step(1, false, 1)
	g.views[entryLeg].FilledQty = 2
	step(2, false, 2)
	if c := g.sent[1]; c.Action != exec.ActSubmit || c.Price != p.Target || c.Qty != 2 {
		t.Fatalf("target child = %+v", c)
	}
	step(5, true, 3)
	if c := g.sent[2]; c.Action != exec.ActCancel || c.TargetKey != g.sent[0].Key {
		t.Fatalf("expiry child = %+v", c)
	}
	g.terminal[entryLeg] = true
	step(6, false, 4)
	if c := g.sent[3]; c.Action != exec.ActCancel || c.TargetKey != g.sent[1].Key {
		t.Fatalf("stop cancellation = %+v", c)
	}
	step(7, false, 4) // Marketable price, but the cancel's last fill is still in flight.
	g.views[targetLeg].FilledQty, g.terminal[targetLeg] = 1, true
	step(6, false, 4) // The bid is through the permitted stop floor.
	step(8, false, 5)
	if c := g.sent[4]; c.Action != exec.ActSubmit || c.Qty != 1 || c.Price != 69600 || c.Price < testStopFloor {
		t.Fatalf("stop child = %+v", c)
	}
	g.views[stopLeg] = exec.View{FilledQty: 1}
	step(8, true, 5)
	if !e.state.Done {
		t.Fatal("plan remains active")
	}
}

func TestLevelUncertainChildSurvivesRestart(t *testing.T) {
	p, books := levelFixtures(t)
	g := &scriptedLevelGateway{uncertain: true}
	dir := t.TempDir()
	ids := [3]string{"entry", "target", "stop"}
	e := testLevelExecutor(p, g)
	done, err := openLevelJournal(e, dir, ids)
	if err != nil {
		t.Fatal(err)
	}
	defer done()
	if _, err := openLevelJournal(testLevelExecutor(p, g), dir, ids); err == nil {
		t.Fatal("another process acquired the symbol")
	}
	if err := e.stepSolo(context.Background(), books[1].At, &books[1]); err != nil {
		t.Fatal(err)
	}
	done()
	e = testLevelExecutor(p, g)
	done, err = openLevelJournal(e, dir, ids)
	if err != nil {
		t.Fatal(err)
	}
	defer done()
	if err := e.stepSolo(context.Background(), books[2].At, &books[2]); err != nil || len(g.sent) != 1 || e.state.Pending == nil {
		t.Fatalf("restart resent the child: %+v, err=%v", g.sent, err)
	}
	other := p
	other.ID, other.Symbol = "other-level", "000660"
	otherGateway := &scriptedLevelGateway{}
	otherExecutor := testLevelExecutor(other, otherGateway)
	otherBook := books[2]
	otherBook.Instrument = other.Instrument
	if err := otherExecutor.stepSolo(context.Background(), otherBook.At, &otherBook); err != nil || len(otherGateway.sent) != 1 {
		t.Fatalf("another symbol did not make progress: sent=%+v err=%v", otherGateway.sent, err)
	}
	g.recovered, g.uncertain = true, false
	if err := e.stepSolo(context.Background(), p.Expires, nil); err != nil {
		t.Fatal(err)
	}
	if len(g.sent) != 2 || g.sent[1].Action != exec.ActCancel || g.sent[1].TargetKey != g.sent[0].Key || e.state.Pending != nil {
		t.Fatalf("recovered order did not resume expiry: %+v", g.sent)
	}
}

func TestLevelDryCLI(t *testing.T) {
	f, err := os.Open("testdata/level-books.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var out, stderr bytes.Buffer
	args := []string{"-strategy", "level", "-level-plans-fixture", "testdata/level-plans.json"}
	if code := Run(context.Background(), args, f, &out, &stderr); code != 0 {
		t.Fatalf("code=%d stderr=%s", code, &stderr)
	}
	if bytes.Count(out.Bytes(), []byte(`"dry_run":true`)) != 4 {
		t.Fatalf("unexpected dry actions: %s", &out)
	}
}

func TestLevelLiveRequiresOptInAndCompatibleGateway(t *testing.T) {
	args := []string{"-strategy", "level", "-mode", "live", "-level-plans-fixture", "testdata/level-plans.json"}
	for _, want := range []string{"requires -allow-live", "requires a KRX live gateway mandate"} {
		var stderr bytes.Buffer
		if code := Run(context.Background(), args, nil, io.Discard, &stderr); code == 0 || !bytes.Contains(stderr.Bytes(), []byte(want)) {
			t.Fatalf("code=%d stderr=%s", code, stderr.String())
		}
		args = append(args, "-allow-live")
	}
}

func TestLevelExpiryReadsFullFillBeforeCancel(t *testing.T) {
	p, books := levelFixtures(t)
	g := &scriptedLevelGateway{}
	e := testLevelExecutor(p, g)
	ctx := context.Background()
	if err := e.stepSolo(ctx, books[1].At, &books[1]); err != nil {
		t.Fatal(err)
	}
	g.views[entryLeg] = exec.View{FilledQty: p.Quantity}
	if err := e.stepSolo(ctx, p.Expires, nil); err != nil {
		t.Fatal(err)
	}
	if len(g.sent) != 2 || g.sent[1].Action != exec.ActSubmit || g.sent[1].Price != p.Target {
		t.Fatalf("expiry sent %+v", g.sent)
	}
}

func TestLevelRefusedCancelRetriesAfterOpenStatus(t *testing.T) {
	p, books := levelFixtures(t)
	g := &scriptedLevelGateway{cancelRefusals: 1}
	e := testLevelExecutor(p, g)
	ctx := context.Background()
	if err := e.stepSolo(ctx, books[1].At, &books[1]); err != nil {
		t.Fatal(err)
	}
	for _, at := range []time.Time{p.Expires, p.Expires.Add(time.Second)} {
		if err := e.stepSolo(ctx, at, nil); err != nil {
			t.Fatal(err)
		}
	}
	if len(g.sent) != 2 {
		t.Fatalf("retry before cooldown: %+v", g.sent)
	}
	if err := e.stepSolo(ctx, p.Expires.Add(5*time.Second), nil); err != nil {
		t.Fatal(err)
	}
	if len(g.sent) != 3 || g.sent[2].Key == g.sent[1].Key || g.sent[2].TargetKey != g.sent[0].Key {
		t.Fatalf("expected fresh cancel against same working child: %+v", g.sent)
	}
}

func TestLevelOmittedUnsettledJournalStaysManaged(t *testing.T) {
	p, _ := levelFixtures(t)
	dir := t.TempDir()
	closeJournal, err := openLevelJournal(testLevelExecutor(p, &scriptedLevelGateway{}), dir, [3]string{"entry", "target", "stop"})
	if err != nil {
		t.Fatal(err)
	}
	closeJournal()
	var warn bytes.Buffer
	plans, retained, err := resolveLevelJournals(dir, nil, true, &warn)
	if err != nil || len(plans) != 1 || plans[0].key() != p.key() || !retained[p.Symbol] {
		t.Fatalf("omitted journal was dropped: plans=%+v retained=%v err=%v", plans, retained, err)
	}
	// A newer served version waits; the journaled version is kept without new entries.
	newer := p
	newer.ID, newer.Version = "90002", p.Version+1
	plans, retained, err = resolveLevelJournals(dir, []levelPlan{newer}, true, &warn)
	if err != nil || len(plans) != 1 || plans[0].key() != p.key() || !retained[p.Symbol] {
		t.Fatalf("newer version displaced the journal: plans=%+v retained=%v err=%v", plans, retained, err)
	}
	// An older served version never replaces the journaled one.
	older := p
	older.ID, older.Version = "90000", p.Version-1
	plans, retained, err = resolveLevelJournals(dir, []levelPlan{older}, true, &warn)
	if err != nil || len(plans) != 1 || plans[0].key() != p.key() || retained[p.Symbol] {
		t.Fatalf("older version displaced the journal: plans=%+v retained=%v err=%v", plans, retained, err)
	}
	same := p
	same.ID = "90009"
	if _, _, err = resolveLevelJournals(dir, []levelPlan{same}, true, &warn); err == nil {
		t.Fatal("two plan ids with one version were accepted")
	}
	plans, _, err = resolveLevelJournals(dir, []levelPlan{p}, true, &warn)
	if err != nil || len(plans) != 1 {
		t.Fatalf("matching plan: %+v err=%v", plans, err)
	}
}

func TestLevelResidualStopsReplacementAtCumulativeCap(t *testing.T) {
	p, books := levelFixtures(t)
	for _, index := range []int{targetLeg, stopLeg} {
		g := &scriptedLevelGateway{}
		e := testLevelExecutor(p, g)
		e.state.Entry = levelLeg{Seq: 1, Filled: p.Quantity}
		e.state.Triggered = index == stopLeg
		ctx := context.Background()
		tick := books[7]
		if index == targetLeg {
			tick = books[3]
		}
		if err := e.stepSolo(ctx, tick.At, &tick); err != nil {
			t.Fatal(err)
		}
		g.views[index] = exec.View{FilledQty: 1}
		g.terminal[index] = true
		if err := e.stepSolo(ctx, tick.At, nil); err != nil {
			t.Fatal(err)
		}
		if len(g.sent) != 1 || e.state.Residual == "" || e.state.Done {
			t.Fatalf("leg %d: expected residual with no automatic replacement, sent %+v state %+v", index, g.sent, e.state)
		}
	}
}

func TestLevelDryReplayRejectsStaleBook(t *testing.T) {
	_, books := levelFixtures(t)
	data, err := os.ReadFile("testdata/level-books.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	row := bytes.Split(data, []byte("\n"))[1]
	actual := books[1].At.Format(time.RFC3339)
	stale := books[1].At.Add(-time.Minute).Format(time.RFC3339)
	row = bytes.Replace(row, []byte(`"ts_exchange":"`+actual), []byte(`"ts_exchange":"`+stale), 1)
	var out, stderr bytes.Buffer
	args := []string{"-strategy", "level", "-level-plans-fixture", "testdata/level-plans.json", "-max-age", "3s"}
	if code := Run(context.Background(), args, bytes.NewReader(row), &out, &stderr); code != 0 || out.Len() != 0 {
		t.Fatalf("stale replay code=%d stdout=%s stderr=%s", code, &out, &stderr)
	}
}

func TestLevelExpiryTicksDuringBlockedFeedStartup(t *testing.T) {
	p, books := levelFixtures(t)
	g := &scriptedLevelGateway{}
	e := testLevelExecutor(p, g)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := e.stepSolo(ctx, books[1].At, &books[1]); err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	ticks := 0
	err := runLevelFeed(ctx, func(ctx context.Context, _ func(feedEvent) error) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	}, func(feedEvent) error { return nil }, func() {}, func() error {
		ticks++
		if ticks == 1 {
			return nil
		}
		select {
		case <-started:
		case <-ctx.Done():
			return ctx.Err()
		}
		err := e.stepSolo(ctx, p.Expires, nil)
		cancel()
		return err
	}, func() error { return nil }, time.Millisecond)
	if !errors.Is(err, context.Canceled) || len(g.sent) != 2 || g.sent[1].Action != exec.ActCancel {
		t.Fatalf("expiry during feed startup: sent=%+v err=%v", g.sent, err)
	}
}

func TestLevelDryTickDoesNotFillWithCachedBook(t *testing.T) {
	p, books := levelFixtures(t)
	e := testLevelExecutor(p, &scriptedLevelGateway{})
	e.gateway = nil
	e.book = &books[1]
	ctx := context.Background()
	if err := e.stepSolo(ctx, e.book.At, e.book); err != nil {
		t.Fatal(err)
	}
	if err := e.tick(ctx, e.book.At.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if e.state.Entry.Filled != 0 || e.state.Target.Seq != 0 {
		t.Fatal("timer matched the cached entry book")
	}
	if err := e.stepSolo(ctx, books[2].At, &books[2]); err != nil {
		t.Fatal(err)
	}
	if e.state.Entry.Filled != p.Quantity || e.state.Target.Seq != 1 {
		t.Fatal("distinct book did not fill the entry")
	}
}
