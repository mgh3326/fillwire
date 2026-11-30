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
	sent      []exec.Child
	views     [3]exec.View
	terminal  [3]bool
	uncertain bool
}

func (g *scriptedLevelGateway) send(i int, child exec.Child) (exec.Outcome, error) {
	g.sent = append(g.sent, child)
	if g.uncertain {
		return exec.Outcome{}, errors.New("response lost")
	}
	if child.Action == exec.ActSubmit {
		g.views[i].Order = &exec.Order{Key: child.Key, Price: child.Price, Qty: child.Qty}
	} else {
		g.views[i].Order = nil
	}
	return exec.Outcome{Key: child.Key, Status: exec.StatusAccepted}, nil
}

func (g *scriptedLevelGateway) status(_ context.Context, i int, _ string) (exec.View, bool, error) {
	return g.views[i], g.terminal[i], nil
}

func levelFixtures(t *testing.T) (levelPlan, []Book) {
	t.Helper()
	plans, err := loadLevelPlans(context.Background(), options{plansFixture: "testdata/level-plans.json"})
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.Open("testdata/level-books.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var book []Book
	if err := readJSONL(context.Background(), f, func(ev feedEvent) error {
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
			LimitPriceKRW: p.stopFloor(), ExpiresAt: p.Expires.Add(time.Hour),
			Inventory: exec.Inventory{PositionAtAuthorization: 10, MaxPositionAfter: 20}}
		if i == entryLeg {
			in.Side, in.LimitPriceKRW = exec.Buy, p.Buy
		}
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
			if err := e.step(context.Background(), tick.At, &tick); err != nil {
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
		if err := e.step(ctx, books[index].At, book); err != nil {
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
	if c := g.sent[4]; c.Action != exec.ActSubmit || c.Qty != 1 || c.Price != 69600 || c.Price < p.stopFloor() {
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
	if err := e.step(context.Background(), books[1].At, &books[1]); err == nil {
		t.Fatal("ambiguous submit reported success")
	}
	done()
	e = testLevelExecutor(p, g)
	done, err = openLevelJournal(e, dir, ids)
	if err != nil {
		t.Fatal(err)
	}
	defer done()
	if err := e.step(context.Background(), books[2].At, &books[2]); err == nil || len(g.sent) != 1 {
		t.Fatalf("restart resent the child: %+v, err=%v", g.sent, err)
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
