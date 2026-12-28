package zonedemo

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/binancespotdemo"
	"github.com/mgh3326/fillwire/internal/zoneorders"
	"github.com/mgh3326/fillwire/internal/zoneplan"
)

func TestPassBalance(t *testing.T) {
	b := newBench(t)
	b.ex.free = "600"
	b.publish(t0, symbol("SOLUSDT", zone()), symbol("BTCUSDT", zone()))
	b.start().pass()
	if b.ex.count("Account") != 1 {
		t.Fatal(b.ex.calls)
	}
	b.wantNote(btcZone, noteAdmitted, true)
	b.wantNote(solZone, noteAdmitted, false)
	if !strings.Contains(b.out.String(), "insufficient_balance") {
		t.Fatal(b.out.String())
	}
	b.restart()
	b.pass()
	b.wantNote(solZone, noteAdmitted, true) // BTC buys are now locked and excluded from free.
	for _, name := range []string{btcZone, solZone} {
		wantFields(t, b.result(name), fields{"planned_total": "2000", "used_total": "588"})
	}
}

func TestPassSubtractsRoundedOrderCosts(t *testing.T) {
	b := newBench(t)
	b.ex.free = "2600"
	b.publish(t0, symbol("BTCUSDT", zone()), symbol("SOLUSDT", zone()))
	b.start().pass()
	// 4.878 * (105 + 103 + 2 * 101) = 1999.98.
	wantFields(t, b.result(solZone), fields{"planned_total": "2000", "used_total": "588.0196"})
}

func TestReservedBuysAfterRestart(t *testing.T) {
	b := admittedWithoutOrders(t)
	b.ex.free = "1600"
	b.ex.fail = func(method, symbol string) error {
		if method == "Place" && symbol == "SOLUSDT" && b.ex.count("Place") == 2 {
			return binancespotdemo.ErrNotSent
		}
		return nil
	}
	b.publish(t0, symbol("BTCUSDT", zone()))
	b.pass()
	b.wantOrders(solZone, "entry1 4.878@105 accepted", "entry2 4.878@103 not_sent")
	// 1600 less 103*4.878 and 101*9.756 leaves 112.21.
	wantFields(t, b.result(btcZone), fields{"used_total": "109.9658"})
}

func TestAccountFailureOnlyBlocksNewEntries(t *testing.T) {
	b := entered(t)
	b.fillBuy(solZone, zoneorders.Entry1)
	b.ex.bids["SOLUSDT"] = "99"
	b.ex.fail = func(method, symbol string) error {
		if method == "Account" {
			return errors.New("balance unavailable")
		}
		return nil
	}
	b.publish(t0, symbol("BTCUSDT", zone()), symbol("ETHUSDT", zone()))
	b.passes(2)
	b.wantNote(solZone, noteFinished, true)
	b.wantNote(btcZone, noteAdmitted, false)
	if b.ex.count("Account") != 3 || len(b.logged("account")) != 1 || !strings.Contains(b.out.String(), "balance_unknown") {
		t.Fatal(b.out.String(), b.ex.calls)
	}
	b.ex.fail = nil
	b.pass()
	b.wantNote(btcZone, noteAdmitted, true)
}

func TestNoAccountBeforeEligibility(t *testing.T) {
	b := newBench(t)
	b.publish(t0, symbol("SOLUSDT", zone(fields{"eligible": false})))
	b.start().pass()
	if b.ex.count("Account") != 0 {
		t.Fatal(b.ex.calls)
	}
}

func TestAWaitingZoneIsAdmittedAndBuysEachLegOnce(t *testing.T) {
	b := entered(t)
	note, ok := b.note(solZone, noteAdmitted)
	for _, want := range []string{
		`"symbol":"SOLUSDT"`, `"formed_open":"2027-03-01T11:00:00Z"`, `"confirmed_at":"2027-03-01T12:00:00Z"`,
		`"expires_at":"2027-03-03T12:00:00Z"`, `"top":"105"`, `"mid":"103"`, `"bottom":"101"`, `"stop":"100.45"`,
		`{"leg":"entry1","price":"105","quantity":"4.878"}`, `{"leg":"entry2","price":"103","quantity":"4.878"}`,
		`{"leg":"entry3","price":"101","quantity":"9.756"}`, `"target":{"t1":"110","final":false,"as_of":"2027-03-01T12:00:00Z"}`,
		`"at":"2027-03-01T12:05:05Z"`,
	} {
		if !ok || !strings.Contains(note, want) {
			t.Errorf("admitted note %s lacks %s", note, want)
		}
	}
	b.passes(5)
	b.restart()
	b.passes(5)
	b.onceEach(3)
	b.wantOrders(solZone,
		"entry1 4.878@105 accepted", "entry2 4.878@103 accepted", "entry3 9.756@101 accepted")
	if got := len(b.logged("admitted")); got != 1 {
		t.Errorf("admitted logged %d times", got)
	}
	// The note is written before the first order.
	lines, err := os.ReadFile(filepath.Join(b.state, "orders.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if note, claim := strings.Index(string(lines), `"key":"admitted"`), strings.Index(string(lines), `"kind":"claim"`); note < 0 || note > claim {
		t.Errorf("the admitted note does not precede the first claim:\n%s", lines)
	}
}

func TestAStopCancelsTheBuysAndSellsWhatIsHeld(t *testing.T) {
	b := entered(t)
	b.fillBuy(solZone, zoneorders.Entry1)
	b.pass()
	b.wantNote(solZone, noteMarkExit, false)

	b.ex.bids["SOLUSDT"] = "100.4" // under the stop, 100.45
	b.pass()
	// The sale is 4.873122 held, down to the step, at 100.4 × 0.997 down to
	// the tick.
	b.wantOrders(solZone,
		"entry1 4.878@105 done", "entry2 4.878@103 done", "entry3 9.756@101 done", "exit 4.873@100.09 accepted")
	b.wantNote(solZone, noteMarkExit, true)
	b.wantNote(solZone, noteFinished, false)
	b.passes(2)
	b.wantOrders(solZone,
		"entry1 4.878@105 done", "entry2 4.878@103 done", "entry3 9.756@101 done", "exit 4.873@100.09 done")
	note, _ := b.note(solZone, noteFinished)
	if !strings.Contains(note, `"unsold":"0.000122"`) || !strings.Contains(note, `"at":"2027-03-01T12:05:20Z"`) {
		t.Errorf("finished note %s", note)
	}
	b.onceEach(4)
	if got := b.ex.count("Cancel"); got != 2 {
		t.Errorf("%d cancels, want the two open buys", got)
	}

	z := b.result(solZone)
	wantFields(t, z, fields{
		"symbol": "SOLUSDT", "state": "finished", "admitted_at": "2027-03-01T12:05:05Z", "finished_at": "2027-03-01T12:05:20Z",
		"top": "105", "mid": "103", "bottom": "101", "stop": "100.45", "t1": "110",
		"bought": "4.878", "sold": "4.873", "average_buy": "105", "average_sell": "100.4",
		// Sold 4.873 at 100.4 that cost 105; commissions 0.004878 SOL at 105
		// and 0.1 % of the sale.
		"gross": "-22.4158", "commissions": "1.0014392", "net": "-23.4172392",
		"planned_loss": "22.1949", "r": "-1.05507298",
		"buys": []fields{
			{"leg": "entry1", "price": "105", "quantity": "4.878"}, {"leg": "entry2", "price": "103", "quantity": "4.878"},
			{"leg": "entry3", "price": "101", "quantity": "9.756"},
		},
	})
	orders := z["orders"].([]any)
	if len(orders) != 4 {
		t.Fatalf("%d orders in the results", len(orders))
	}
	sale := orders[3].(map[string]any)
	wantFields(t, sale, fields{"leg": "exit", "side": "SELL", "state": "done", "status": "FILLED", "reason": nil,
		"fills": []fields{{"time": "2027-03-01T12:05:15Z", "price": "100.4", "quantity": "4.873",
			"commission": "0.4892492", "commission_asset": "USDT"}}})
	wantFields(t, orders[1].(map[string]any), fields{"status": "CANCELED", "fills": []fields{}})
	exit := z["marks"].(map[string]any)["exit"].(map[string]any)
	wantFields(t, exit, fields{"reason": "stopped", "bid": "100.4", "quantity": nil, "t1": nil})
	wantFields(t, z["marks"].(map[string]any), fields{"t1": nil, "half": nil})
	wantFields(t, b.results(), fields{"paused": false, "signal_as_of": "2027-03-01T12:00:00Z"})

	var steps []string
	for _, line := range b.logged("step") {
		steps = append(steps, line["action"].(string))
	}
	if want := []string{"buy", "buy", "buy", "mark_exit", "cancel", "cancel", "sell", "finish"}; !slices.Equal(steps, want) {
		t.Errorf("logged steps %v, want %v", steps, want)
	}
}

func TestFirstTargetSellsHalfAndTheRestAtBreakeven(t *testing.T) {
	b := entered(t)
	b.fillBuy(solZone, zoneorders.Entry1)
	b.pass()
	b.ex.bids["SOLUSDT"] = "110" // t1
	b.pass()
	b.wantNote(solZone, noteMarkT1, true)
	b.wantNote(solZone, noteMarkHalf, true)
	b.wantOrders(solZone,
		"entry1 4.878@105 done", "entry2 4.878@103 done", "entry3 9.756@101 done", "exit 2.436@109.67 accepted")
	b.passes(3)
	b.ex.bids["SOLUSDT"] = "105.01" // over the average paid, 105
	b.passes(3)
	b.wantNote(solZone, noteMarkExit, false)
	b.onceEach(4)

	b.ex.bids["SOLUSDT"] = "105"
	b.passes(3)
	b.wantOrders(solZone,
		"entry1 4.878@105 done", "entry2 4.878@103 done", "entry3 9.756@101 done",
		"exit 2.436@109.67 done", "exit 2.437@104.68 done")
	b.wantNote(solZone, noteFinished, true)
	b.onceEach(5)
	z := b.result(solZone)
	// 2.436 at 110 and 2.437 at 105, both paid 105.
	wantFields(t, z, fields{"state": "finished", "sold": "4.873", "gross": "12.18", "t1": "110"})
	wantFields(t, z["marks"].(map[string]any)["half"].(map[string]any), fields{"quantity": "2.436561", "bid": "110"})
	wantFields(t, z["marks"].(map[string]any)["t1"].(map[string]any), fields{"t1": "110", "quantity": nil})
	wantFields(t, z["marks"].(map[string]any)["exit"].(map[string]any), fields{"reason": "breakeven", "bid": "105"})
}

func TestASymbolOfTheReportThatIsNotTradingIsNotEntered(t *testing.T) {
	b := newBench(t)
	b.ex.status["BTCUSDT"] = "BREAK"
	b.publish(t0, symbol("BTCUSDT", zone()), symbol("SOLUSDT", zone()))
	b.start().passes(3)
	b.wantNote(btcZone, noteAdmitted, false)
	b.wantNote(solZone, noteAdmitted, true)
	if got := b.ex.count("BookTicker BTCUSDT"); got != 0 {
		t.Errorf("%d quotes of a symbol that is not trading", got)
	}
	var refusals []string
	for _, line := range b.logged("refused") {
		refusals = append(refusals, line["zone"].(string)+" "+line["refusal"].(string))
	}
	if want := []string{btcZone + " symbol_not_trading"}; !slices.Equal(refusals, want) {
		t.Errorf("refusals %v, want %v once", refusals, want)
	}
}

func TestPauseStopsNewEntriesOnly(t *testing.T) {
	b := entered(t)
	b.fillBuy(solZone, zoneorders.Entry1)
	pause := filepath.Join(b.state, "PAUSE")
	if err := os.WriteFile(pause, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	b.publish(t0, symbol("SOLUSDT", zone()), symbol("BTCUSDT", zone()))
	b.pass()
	b.wantNote(btcZone, noteAdmitted, false)
	wantFields(t, b.results(), fields{"paused": true})

	b.ex.bids["SOLUSDT"] = "100.4"
	b.passes(3)
	b.wantNote(solZone, noteFinished, true)
	b.wantNote(btcZone, noteAdmitted, false)

	if err := os.Remove(pause); err != nil {
		t.Fatal(err)
	}
	b.pass()
	b.wantNote(btcZone, noteAdmitted, true)
	wantFields(t, b.results(), fields{"paused": false})
}

func TestASignalFileThatIsNotGoodEntersNothingAndLeavesExits(t *testing.T) {
	both := []fields{symbol("SOLUSDT", zone()), symbol("BTCUSDT", zone())}
	for _, c := range []struct {
		name string
		make func(b *bench)
		says string
	}{
		{"missing", func(b *bench) {
			if err := os.Remove(b.signal); err != nil {
				b.t.Fatal(err)
			}
		}, "no such file"},
		{"unparseable", func(b *bench) { b.write(signalText(b.t, t0, nil, both...)[:80]) }, "not a zone report"},
		{"two values", func(b *bench) { b.write(append(signalText(b.t, t0, nil, both...), '{', '}')) }, "more than one value"},
		{"another rule", func(b *bench) { b.write(signalText(b.t, t0, fields{"rule": "zone-fvg-1h-short-v1"}, both...)) }, "the rule is"},
		{"a dry run", func(b *bench) { b.write(signalText(b.t, t0, fields{"dry_run": true}, both...)) }, "dry run"},
		{"no as_of", func(b *bench) { b.write(signalText(b.t, t0, fields{"as_of": ""}, both...)) }, "as_of"},
	} {
		// A restarted process has no earlier report either.
		t.Run(c.name+", from the start", func(t *testing.T) {
			b := entered(t)
			b.fillBuy(solZone, zoneorders.Entry1)
			c.make(b)
			b.restart()
			b.pass()
			b.wantNote(btcZone, noteAdmitted, false)
			b.ex.bids["SOLUSDT"] = "100.4"
			b.passes(3)
			b.wantNote(solZone, noteFinished, true)
			b.wantNote(btcZone, noteAdmitted, false)
			lines := b.logged("signal")
			if len(lines) != 1 || !strings.Contains(lines[0]["error"].(string), c.says) {
				t.Errorf("signal log %v, want one line with %q", lines, c.says)
			}
		})
	}
}

func TestTheLastGoodReportStaysUntilItIsStale(t *testing.T) {
	b := newBench(t)
	b.ex.bids["BTCUSDT"] = "104" // under top: not yet admitted is final
	b.publish(t0, symbol("SOLUSDT", zone()), symbol("ETHUSDT", zone(fields{"eligible": false})))
	b.start().pass()
	b.wantNote(solZone, noteAdmitted, true)
	if err := os.Remove(b.signal); err != nil {
		t.Fatal(err)
	}
	b.pass()
	if refused := b.logged("refused"); len(refused) != 1 || refused[0]["refusal"] != string(zoneplan.NotEligible) {
		t.Errorf("refusals %v", refused)
	}
	b.clock.now = t0.Add(91 * time.Minute)
	b.pass()
	if refused := b.logged("refused"); len(refused) != 2 || refused[1]["refusal"] != string(zoneplan.SignalStale) {
		t.Errorf("refusals %v, want the last good report to be stale", refused)
	}
}

func TestAReportOlderThanNinetyMinutesEntersNothing(t *testing.T) {
	b := newBench(t)
	b.publish(b.clock.now.Add(-91*time.Minute), symbol("SOLUSDT", zone()))
	b.start().passes(2)
	b.wantNote(solZone, noteAdmitted, false)
	b.onceEach(0)
}

// Two zones: BTC is asked first because it was confirmed first.
func twoEntered(t *testing.T) *bench {
	t.Helper()
	b := newBench(t)
	b.publish(t0, symbol("SOLUSDT", zone()),
		symbol("BTCUSDT", zone(fields{"confirmed_at": t0.Add(-time.Minute)})))
	b.start().pass()
	b.onceEach(6)
	return b
}

func TestAFailingZoneDoesNotHoldUpTheOthers(t *testing.T) {
	b := twoEntered(t)
	b.fillBuy(btcZone, zoneorders.Entry1)
	b.fillBuy(solZone, zoneorders.Entry1)
	b.pass()
	b.ex.fail = func(method, symbol string) error {
		if symbol == "BTCUSDT" {
			return errors.New("network is down")
		}
		return nil
	}
	b.ex.bids["BTCUSDT"], b.ex.bids["SOLUSDT"] = "100.4", "100.4"
	b.passes(3)
	b.wantNote(btcZone, noteFinished, false)
	b.wantNote(solZone, noteFinished, true)
	// The failing zone's quote and refreshes failed, and each was logged.
	for _, msg := range []string{"quote", "refresh"} {
		if len(b.logged(msg)) == 0 {
			t.Errorf("no %q error logged", msg)
		}
	}
}

func TestARefusedOrderEndsTheZonesStepsForThePass(t *testing.T) {
	b := newBench(t)
	b.ex.rejected["SOLUSDT"] = true
	b.publish(t0, symbol("SOLUSDT", zone()))
	b.start().pass()
	b.wantOrders(solZone, "entry1 4.878@105 rejected")
	b.pass()
	b.wantOrders(solZone, "entry1 4.878@105 rejected", "entry1 4.878@105 rejected")
	b.passes(10)
	// Three tries of each leg and then the zone ends unfilled.
	b.onceEach(9)
	b.wantNote(solZone, noteFinished, true)
}

func TestNoExchangeCallAfterAStopUntilThePauseIsOver(t *testing.T) {
	for _, c := range []struct {
		name  string
		stop  *binancespotdemo.Stop
		pause time.Duration
	}{
		{"429 with a long retry after", &binancespotdemo.Stop{Status: 429, RetryAfter: 2 * time.Minute, HasRetryAfter: true}, 2 * time.Minute},
		{"429 with a short one", &binancespotdemo.Stop{Status: 429, RetryAfter: time.Second, HasRetryAfter: true}, time.Minute},
		{"418 without one", &binancespotdemo.Stop{Status: 418}, time.Minute},
		{"401", &binancespotdemo.Stop{Status: 401}, 5 * time.Minute},
		{"403 with a short one", &binancespotdemo.Stop{Status: 403, RetryAfter: time.Minute}, 5 * time.Minute},
		{"403 with a long one", &binancespotdemo.Stop{Status: 403, RetryAfter: 10 * time.Minute}, 10 * time.Minute},
	} {
		for _, method := range []string{"BookTicker", "Lookup", "Place"} {
			t.Run(c.name+" from "+method, func(t *testing.T) {
				b := twoEntered(t)
				if method == "Place" {
					b.ex.bids["BTCUSDT"] = "100.4"
					b.fillBuy(btcZone, zoneorders.Entry1)
				}
				stopped, atStop := false, 0
				b.ex.fail = func(m, _ string) error {
					if m == method && !stopped {
						stopped, atStop = true, len(b.ex.calls)
						return c.stop
					}
					return nil
				}
				b.pass()
				if !stopped {
					t.Fatalf("no %s call: %v", method, b.ex.calls)
				}
				at, calls := b.clock.now, len(b.ex.calls)
				// The call that stopped is the last one.
				if calls != atStop {
					t.Fatalf("calls after the stop: %v", b.ex.calls[atStop:])
				}
				for b.clock.now.Before(at.Add(c.pause - 2*passEvery)) {
					b.pass()
				}
				if len(b.ex.calls) != calls {
					t.Fatalf("calls during the pause: %v", b.ex.calls[calls:])
				}
				b.clock.now = at.Add(c.pause)
				b.pass()
				if len(b.ex.calls) == calls {
					t.Fatal("no call after the pause")
				}
			})
		}
	}
}

func TestFiltersAreReadAgainEachHourAndAFailureKeepsTheOldOnes(t *testing.T) {
	b := newBench(t)
	b.publish(t0, symbol("SOLUSDT", zone()))
	b.ex.bids["SOLUSDT"] = "104" // nothing is admitted yet
	b.start().passes(3)
	if got := b.ex.count("Filters "); got != len(symbols) {
		t.Fatalf("%d filter reads at the start, want %d", got, len(symbols))
	}
	b.ex.status["SOLUSDT"] = "BREAK"
	b.ex.fail = func(method, _ string) error {
		if method == "Filters" {
			return errors.New("network is down")
		}
		return nil
	}
	b.clock.now = b.clock.now.Add(time.Hour)
	b.publish(t0.Add(time.Hour), symbol("BTCUSDT", zone()))
	b.pass()
	b.wantNote(btcZone, noteAdmitted, true) // with the old filters
	if got := b.ex.count("Filters "); got != 2*len(symbols) {
		t.Fatalf("%d filter reads, want %d", got, 2*len(symbols))
	}
	b.ex.fail = nil
	b.passes(3)
	if got := b.ex.count("Filters "); got != 2*len(symbols) {
		t.Fatalf("filters read again within the hour: %d", got)
	}
}

func TestAFailedFirstFilterReadIsARuntimeFailure(t *testing.T) {
	b := newBench(t)
	b.ex.fail = func(method, symbol string) error {
		if symbol == "SOLUSDT" {
			return errors.New("network is down")
		}
		return nil
	}
	if _, err := Open(context.Background(), b.options(), b.ex); err == nil {
		t.Fatal("Open succeeded without the filters")
	}
	// The journal is released.
	b.ex.fail = nil
	b.start()
}

func TestTheSymbolsAreThoseAdmitAllows(t *testing.T) {
	fake := newFake(&testClock{})
	for _, name := range append(slices.Clone(symbols), "BNBUSDT") {
		z := zoneplan.Zone{Symbol: name, FormedOpen: t0, ConfirmedAt: t0, ExpiresAt: t0.Add(time.Hour),
			Top: dec("105"), Mid: dec("103"), Bottom: dec("101"), Stop: dec("100")}
		got, err := zoneplan.Admit(zoneplan.Candidate{Zone: z}, zoneplan.Quote{}, zoneplan.Portfolio{}, fake.filters(name), t0)
		if err != nil || (got.Refusal == zoneplan.SymbolNotAllowed) != (name == "BNBUSDT") {
			t.Errorf("Admit of %s: %v %v", name, got.Refusal, err)
		}
	}
}

func TestAResultsFileThatCannotBeWrittenIsNotFatal(t *testing.T) {
	b := newBench(t)
	if err := os.Mkdir(filepath.Join(b.state, resultsFile), 0o700); err != nil {
		t.Fatal(err)
	}
	b.publish(t0, symbol("SOLUSDT", zone()))
	b.start().passes(2)
	b.wantNote(solZone, noteAdmitted, true)
	if len(b.logged("results")) == 0 {
		t.Error("the failed write is not logged")
	}
}

func TestResultsAreWrittenOnAChangeAndOnceAMinute(t *testing.T) {
	b := newBench(t)
	b.start().pass()
	written := func() string { return b.results()["updated_at"].(string) }
	first := written()
	wantFields(t, b.results(), fields{"signal_as_of": nil, "zones": []any{}})
	b.passes(5)
	if got := written(); got != first {
		t.Fatalf("written again without a change: %s then %s", first, got)
	}
	for range 7 {
		b.pass()
	}
	if got := written(); got == first {
		t.Fatal("not written again within a minute")
	}
	b.publish(t0, symbol("SOLUSDT", zone()))
	before := written()
	b.pass()
	if got := written(); got == before {
		t.Fatal("not written after a change")
	}
	// Unknown values are null, never 0.
	wantFields(t, b.result(solZone), fields{
		"state": "entered", "finished_at": nil, "average_buy": nil, "average_sell": nil, "r": nil, "t1": "110",
		"bought": "0", "gross": "0", "planned_loss": "0",
		"marks": fields{"t1": nil, "half": nil, "exit": nil},
	})
}

func TestNothingNewStartsAfterASignal(t *testing.T) {
	// pass does one pass that a signal can end.
	pass := func(t *testing.T, b *bench, at func(stop func())) {
		t.Helper()
		ctx, stop := context.WithCancel(context.Background())
		t.Cleanup(stop)
		at(stop)
		b.clock.now = b.clock.now.Add(passEvery)
		if err := b.runner.Pass(ctx); err != nil {
			t.Fatal(err)
		}
		b.ex.onQuote = nil
	}
	t.Run("during the quote of a candidate", func(t *testing.T) {
		b := newBench(t)
		b.publish(t0, symbol("SOLUSDT", zone()))
		b.start()
		pass(t, b, func(stop func()) { b.ex.onQuote = stop })
		b.wantNote(solZone, noteAdmitted, false)
		b.onceEach(0)
	})
	t.Run("during the quote of an entered zone", func(t *testing.T) {
		b := admittedWithoutOrders(t)
		pass(t, b, func(stop func()) { b.ex.onQuote = stop })
		b.wantOrders(solZone)
		b.onceEach(0)
	})
	t.Run("after the step is chosen", func(t *testing.T) {
		b := newBench(t)
		b.publish(t0, symbol("SOLUSDT", zone()))
		b.start()
		// The buy is logged, then claimed, then sent.
		pass(t, b, func(stop func()) { b.onLog(`"action":"buy"`, stop) })
		b.wantOrders(solZone, "entry1 4.878@105 not_sent")
		if b.ex.count("Place") != 0 {
			t.Fatalf("calls %v", b.ex.calls)
		}
		// The leg still has its other tries.
		b.restart()
		b.pass()
		b.wantOrders(solZone, "entry1 4.878@105 not_sent",
			"entry1 4.878@105 accepted", "entry2 4.878@103 accepted", "entry3 9.756@101 accepted")
		b.onceEach(3)
	})
}

func TestPauseBetweenAdmissions(t *testing.T) {
	b := newBench(t)
	b.publish(t0, symbol("BTCUSDT", zone()), symbol("SOLUSDT", zone()))
	b.start()
	b.onLog(`"msg":"admitted"`, func() {
		if err := os.WriteFile(filepath.Join(b.state, "PAUSE"), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	})
	b.pass()
	b.wantNote(btcZone, noteAdmitted, true)
	b.wantOrders(btcZone, "entry1 4.878@105 accepted", "entry2 4.878@103 accepted", "entry3 9.756@101 accepted")
	b.wantNote(solZone, noteAdmitted, false)
	wantFields(t, b.results(), fields{"paused": true})
}
