package zonedemo

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/binancespotdemo"
	"github.com/mgh3326/fillwire/internal/zoneorders"
	"github.com/mgh3326/fillwire/internal/zoneplan"
)

// Each restart closes the journal and opens it again, so that only the journal
// and the signal file are left.

func TestRestartWithOldAndNewTotals(t *testing.T) {
	source := admittedWithoutOrders(t)
	content, _ := source.note(solZone, noteAdmitted)
	var old fields
	if err := json.Unmarshal([]byte(content), &old); err != nil {
		t.Fatal(err)
	}
	wantFields(t, old, fields{"planned_total": "2000", "used_total": "2000"})
	delete(old, "planned_total")
	delete(old, "used_total")
	b := newBench(t).start()
	if err := b.runner.note(solZone, noteAdmitted, old); err != nil {
		t.Fatal(err)
	}
	b.runner.writeResults(false)
	legacy := b.results()
	for _, row := range legacy["zones"].([]any) {
		z := row.(map[string]any)
		delete(z, "planned_total")
		delete(z, "used_total")
	}
	data, err := json.Marshal(legacy)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(b.state, resultsFile), data, 0600); err != nil {
		t.Fatal(err)
	}
	b.publish(t0, symbol("BTCUSDT", zone()))
	b.ex.free = "600"
	b.restart()
	wantFields(t, b.result(solZone), fields{"name": solZone})
	b.pass()
	b.restart()
	b.pass()
	b.wantOrders(solZone, "entry1 4.878@105 accepted", "entry2 4.878@103 accepted", "entry3 9.756@101 accepted")
	wantFields(t, b.result(solZone), fields{"planned_total": nil, "used_total": nil})
	wantFields(t, b.result(btcZone), fields{"planned_total": "2000", "used_total": "588"})
}

func TestRestartAfterTheAdmittedNoteAndBeforeAnyOrder(t *testing.T) {
	b := admittedWithoutOrders(t)
	b.passes(3)
	b.wantOrders(solZone,
		"entry1 4.878@105 accepted", "entry2 4.878@103 accepted", "entry3 9.756@101 accepted")
	b.onceEach(3)
}

func TestReserveRetryAfterLostBuy(t *testing.T) {
	for _, tc := range []struct {
		name          string
		lostAttempt   int
		priorFailures int
		free          string
		wantTotal     string
	}{
		{"first buy", 1, 0, "2050", ""},                     // 2050 - 1999.98 leaves less than 100.
		{"third buy", 3, 0, "1100", "112.35112"},            // (1100 - 101*9.756) * 0.98
		{"last try of first buy", 3, 2, "2050", "550.9658"}, // only entry2 and entry3 can be sent later.
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newBench(t)
			b.publish(t0, symbol("SOLUSDT", zone()))
			b.ex.fail = func(method, _ string) error {
				if method != "Place" {
					return nil
				}
				if b.ex.count("Place") == tc.lostAttempt {
					return errors.New("connection reset")
				}
				if b.ex.count("Place") <= tc.priorFailures {
					return binancespotdemo.ErrNotSent
				}
				return nil
			}
			b.start()
			b.passes(tc.priorFailures + 1)
			b.ex.fail = nil
			b.restart()
			b.ex.free = tc.free
			b.publish(t0, symbol("BTCUSDT", zone()))
			b.pass()
			if tc.wantTotal == "" {
				b.wantNote(btcZone, noteAdmitted, false)
				if !strings.Contains(b.out.String(), "insufficient_balance") {
					t.Fatal(b.out.String())
				}
			} else {
				wantFields(t, b.result(btcZone), fields{"used_total": tc.wantTotal})
			}
		})
	}
}

func TestRestartAfterAnUncertainClaim(t *testing.T) {
	t.Run("the order never reached the exchange", func(t *testing.T) {
		b := newBench(t)
		b.publish(t0, symbol("SOLUSDT", zone()))
		b.ex.fail = func(method, _ string) error {
			if method == "Place" {
				return errors.New("connection reset")
			}
			return nil
		}
		b.start().pass()
		b.wantOrders(solZone, "entry1 4.878@105 uncertain")
		b.ex.fail = nil
		b.restart()
		// Within five minutes of the claim the order stays unknown, is asked
		// about once a pass, and nothing else is sent.
		calls := b.ex.count("Lookup")
		b.pass()
		if got := b.ex.count("Lookup") - calls; got != 1 {
			t.Errorf("%d lookups in one pass, want 1", got)
		}
		b.passes(3)
		b.wantOrders(solZone, "entry1 4.878@105 uncertain")
		b.clock.now = b.clock.now.Add(5 * time.Minute)
		b.pass()
		b.wantOrders(solZone, "entry1 4.878@105 absent", "entry1 4.878@105 accepted",
			"entry2 4.878@103 accepted", "entry3 9.756@101 accepted")
		// The lost attempt was sent once, and the next one has its own id.
		b.onceEach(4)
	})
	t.Run("the exchange took the order", func(t *testing.T) {
		b := newBench(t)
		b.publish(t0, symbol("SOLUSDT", zone()))
		b.ex.lost = true
		b.start().pass()
		b.wantOrders(solZone, "entry1 4.878@105 uncertain")
		b.restart()
		b.passes(3)
		b.wantOrders(solZone,
			"entry1 4.878@105 accepted", "entry2 4.878@103 accepted", "entry3 9.756@101 accepted")
		b.onceEach(3)
	})
	t.Run("the process died between the claim and the answer", func(t *testing.T) {
		b := newBench(t)
		b.publish(t0, symbol("SOLUSDT", zone()))
		b.ex.fail = func(method, _ string) error {
			if method == "Place" {
				runtime.Goexit()
			}
			return nil
		}
		b.start()
		done := make(chan struct{})
		b.clock.now = b.clock.now.Add(passEvery)
		go func() {
			defer close(done)
			_ = b.runner.Pass(context.Background())
		}()
		<-done
		b.ex.fail = nil
		b.restart()
		b.wantOrders(solZone, "entry1 4.878@105 uncertain")
		b.clock.now = b.clock.now.Add(5 * time.Minute)
		b.pass()
		// The claim that died was never sent; the next attempt is.
		b.wantOrders(solZone, "entry1 4.878@105 absent", "entry1 4.878@105 accepted",
			"entry2 4.878@103 accepted", "entry3 9.756@101 accepted")
		b.onceEach(3)
	})
}

func TestRestartAfterAStoredTarget(t *testing.T) {
	b := entered(t)
	// Before the first fill the newest report's t1 is kept.
	b.publish(t0, symbol("SOLUSDT", zone(fields{"t1": "108"})))
	b.passes(2)
	if note, _ := b.note(solZone, "target/1"); !strings.Contains(note, `"t1":"108","final":false`) {
		t.Fatalf("target/1 %s", note)
	}
	b.wantNote(solZone, "target/2", false)

	t.Run("not final, and the report is gone", func(t *testing.T) {
		c := entered(t)
		c.publish(t0, symbol("SOLUSDT", zone(fields{"t1": "108"})))
		c.pass()
		c.write([]byte("{"))
		c.restart()
		c.passes(2)
		c.fillBuy(solZone, zoneorders.Entry1)
		c.pass()
		c.ex.bids["SOLUSDT"] = "108"
		c.pass()
		wantFields(t, c.result(solZone), fields{"t1": "108"})
		c.wantNote(solZone, noteMarkT1, true)
	})

	// The first fill's hour has a report: its t1 is final.
	b.fillBuy(solZone, zoneorders.Entry1)
	b.passes(2)
	if note, _ := b.note(solZone, "target/2"); !strings.Contains(note, `"t1":"108","final":true`) {
		t.Fatalf("target/2 %s", note)
	}
	b.clock.now = t0.Add(time.Hour)
	b.publish(b.clock.now, symbol("SOLUSDT", zone(fields{"t1": "111", "touch_open": t0})))
	b.restart()
	b.passes(3)
	b.wantNote(solZone, "target/3", false)
	wantFields(t, b.result(solZone), fields{"t1": "108"})
	b.ex.bids["SOLUSDT"] = "108"
	b.pass()
	if note, _ := b.note(solZone, noteMarkT1); !strings.Contains(note, `"t1":"108"`) {
		t.Fatalf("t1 mark %s", note)
	}
}

// afterMark makes a mark, stops the exchange at the cancel that follows it and
// restarts with a quote that would make no mark.
func afterMark(t *testing.T, bid, key string) *bench {
	t.Helper()
	b := entered(t)
	b.fillBuy(solZone, zoneorders.Entry1)
	b.pass()
	b.ex.fail = func(method, _ string) error {
		if method == "Cancel" {
			return &binancespotdemo.Stop{Status: 429}
		}
		return nil
	}
	b.ex.bids["SOLUSDT"] = bid
	b.pass()
	b.wantNote(solZone, key, true)
	b.onceEach(3)
	b.ex.fail = nil
	b.ex.bids["SOLUSDT"] = "106"
	b.restart()
	b.passes(4)
	return b
}

func TestRestartAfterAMark(t *testing.T) {
	t.Run("exit", func(t *testing.T) {
		b := afterMark(t, "100.4", noteMarkExit)
		// The zone leaves although the price is back.
		b.wantOrders(solZone, "entry1 4.878@105 done", "entry2 4.878@103 done", "entry3 9.756@101 done",
			"exit 4.873@105.68 done")
		b.wantNote(solZone, noteFinished, true)
		b.onceEach(4)
		if note, _ := b.note(solZone, noteMarkExit); !strings.Contains(note, `"reason":"stopped"`) {
			t.Errorf("exit mark %s", note)
		}
	})
	t.Run("t1", func(t *testing.T) {
		b := afterMark(t, "110", noteMarkT1)
		// No buy is sent again, and half is sold once.
		b.wantOrders(solZone, "entry1 4.878@105 done", "entry2 4.878@103 done", "entry3 9.756@101 done",
			"exit 2.436@105.68 done")
		b.onceEach(4)
		b.wantNote(solZone, noteFinished, false)
		var marks []string
		for _, line := range b.logged("step") {
			if action := line["action"].(string); strings.HasPrefix(action, "mark_") {
				marks = append(marks, action)
			}
		}
		if want := []string{"mark_t1", "mark_half"}; !slices.Equal(marks, want) {
			t.Errorf("marks %v, want %v", marks, want)
		}
	})
}

func TestAFinalRefusalIsStoredAndNotAskedAgain(t *testing.T) {
	b := newBench(t)
	b.ex.bids["SOLUSDT"] = "104.99" // the ask is 105, at top
	b.publish(t0, symbol("SOLUSDT", zone()))
	b.start().pass()
	if note, _ := b.note(solZone, noteDeclined); !strings.Contains(note, `"refusal":"already_touched"`) ||
		!strings.Contains(note, `"at":"2027-03-01T12:05:05Z"`) {
		t.Fatalf("declined note %q", note)
	}
	b.ex.bids["SOLUSDT"] = "106"
	quotes := b.ex.count("BookTicker")
	b.passes(3)
	b.restart()
	b.passes(3)
	b.wantNote(solZone, noteAdmitted, false)
	b.onceEach(0)
	if got := b.ex.count("BookTicker"); got != quotes {
		t.Errorf("%d quotes after the refusal", got-quotes)
	}
	// A refusal that may change is not stored.
	b.publish(t0, symbol("ETHUSDT", zone(fields{"eligible": false})))
	b.pass()
	b.wantNote(ethZone, noteDeclined, false)
}

// buys are the quantities of the zone's admission.
func (b *bench) buys(zone string) string {
	b.t.Helper()
	b.wantNote(zone, noteAdmitted, true)
	var out []string
	for _, buy := range b.runner.read(zone).facts.Buys {
		out = append(out, buy.Quantity.String())
	}
	return strings.Join(out, " ")
}

const (
	fullSize = "4.878 4.878 9.756"
	halfSize = "2.439 2.439 4.878"
)

func threeZones(t *testing.T) *bench {
	t.Helper()
	b := newBench(t)
	b.publish(t0, symbol("BTCUSDT", zone(fields{"confirmed_at": t0.Add(-2 * time.Minute)})),
		symbol("SOLUSDT", zone(fields{"confirmed_at": t0.Add(-time.Minute)})), symbol("ETHUSDT", zone()))
	b.start().pass()
	for _, z := range []string{btcZone, solZone, ethZone} {
		b.fillBuy(z, zoneorders.Entry1)
	}
	b.pass()
	return b
}

// stopLoss finishes a zone at a loss.
func (b *bench) stopLoss(symbolName, zoneName string) {
	b.t.Helper()
	b.ex.bids[symbolName] = "100.4"
	b.passes(3)
	b.wantNote(zoneName, noteFinished, true)
}

func TestTwoLossesHalveTheNextZone(t *testing.T) {
	b := threeZones(t)
	next := func(name string) string {
		t.Helper()
		b.publish(t0, symbol(name, zone()))
		b.pass()
		return b.buys(name + "/2027-03-01T11:00:00Z")
	}
	b.stopLoss("BTCUSDT", btcZone)
	if got := next("XRPUSDT"); got != fullSize {
		t.Errorf("after one loss: %s, want %s", got, fullSize)
	}
	b.stopLoss("SOLUSDT", solZone)
	b.restart()
	if got := next("DOGEUSDT"); got != halfSize {
		t.Errorf("after two losses: %s, want %s", got, halfSize)
	}
}

func TestTheLossStreakFollowsTheOrderZonesFinished(t *testing.T) {
	b := threeZones(t)
	b.stopLoss("SOLUSDT", solZone)
	b.stopLoss("ETHUSDT", ethZone)
	// The zone admitted first finishes last, with a gain.
	b.ex.bids["BTCUSDT"] = "110"
	b.passes(3)
	b.ex.bids["BTCUSDT"] = "105"
	b.passes(3)
	b.wantNote(btcZone, noteFinished, true)
	b.publish(t0, symbol("XRPUSDT", zone()))
	b.pass()
	if got := b.buys("XRPUSDT/2027-03-01T11:00:00Z"); got != fullSize {
		t.Errorf("after a gain: %s, want %s", got, fullSize)
	}
}

func TestOnlyJournalFailuresAreRuntimeFailures(t *testing.T) {
	b := newBench(t).start()
	for _, err := range []error{zoneorders.ErrJournalFailed, zoneorders.ErrCorruptJournal, zoneorders.ErrLocked} {
		if got := b.runner.failed(solZone, "step", errors.Join(errors.New("wrapped"), err)); got == nil {
			t.Errorf("%v is not a runtime failure", err)
		}
	}
	for _, err := range []error{zoneorders.ErrThreeFailures, zoneorders.ErrZoneUnresolved, errors.New("network is down")} {
		if got := b.runner.failed(solZone, "step", err); got != nil {
			t.Errorf("%v is a runtime failure: %v", err, got)
		}
	}
}

// laterZone is formed an hour after the fixture zone, at lower prices, so that
// a price that ends the first does not touch it.
func laterZone() fields {
	return zone(fields{"formed_open": t0, "top": "95", "mid": "93", "bottom": "91", "stop": "90.45"})
}

func TestAnEnteredZoneKeepsItsSymbolBusyAfterARestart(t *testing.T) {
	b := entered(t)
	b.publish(t0, symbol("SOLUSDT", zone(), laterZone()))
	b.restart()
	b.pass()
	later := "SOLUSDT/2027-03-01T12:00:00Z"
	b.wantNote(later, noteAdmitted, false)
	if refused := b.logged("refused"); len(refused) != 1 || refused[0]["refusal"] != "symbol_busy" {
		t.Errorf("refusals %v", refused)
	}
	b.ex.bids["SOLUSDT"] = "100.4"
	b.pass()
	b.ex.bids["SOLUSDT"] = "106"
	b.passes(2)
	b.wantNote(solZone, noteFinished, true)
	b.wantNote(later, noteAdmitted, true)
}

func TestFiveAdmissionsInAnHourAreTheMost(t *testing.T) {
	b := newBench(t)
	var report []fields
	for _, name := range symbols {
		report = append(report, symbol(name, zone()))
	}
	b.publish(t0, report...)
	b.start().pass()
	b.onceEach(15)
	// All five end unfilled: the price falls under the stop before any fill.
	for _, name := range symbols {
		b.ex.bids[name] = "100.4"
	}
	b.passes(3)
	for _, name := range symbols {
		b.wantNote(name+"/2027-03-01T11:00:00Z", noteFinished, true)
		b.ex.bids[name] = "106"
	}
	b.publish(t0, symbol("SOLUSDT", laterZone()))
	b.restart()
	b.pass()
	later := "SOLUSDT/2027-03-01T12:00:00Z"
	b.wantNote(later, noteAdmitted, false)
	if refused := b.logged("refused"); len(refused) != 1 || refused[0]["refusal"] != "too_many_entries" {
		t.Errorf("refusals %v", refused)
	}
	b.clock.now = t0.Add(5*time.Minute + time.Hour + time.Minute)
	b.publish(t0.Add(time.Hour), symbol("SOLUSDT", laterZone()))
	b.pass()
	b.wantNote(later, noteAdmitted, true)
}

func TestAZoneAdmittedInThisPassCountsForTheNext(t *testing.T) {
	b := newBench(t)
	b.publish(t0, symbol("SOLUSDT", zone(), laterZone()))
	b.start().pass()
	b.wantNote(solZone, noteAdmitted, true)
	b.wantNote("SOLUSDT/2027-03-01T12:00:00Z", noteAdmitted, false)
	if refused := b.logged("refused"); len(refused) != 1 || refused[0]["refusal"] != "symbol_busy" {
		t.Errorf("refusals %v", refused)
	}
}

// While a fill of the zone is missing from the journal, a later report must not
// be read as one from before any fill: it would replace the target for good.
func TestAFillNotYetReadKeepsTheStoredTarget(t *testing.T) {
	// The first fill is at 13:20. The report of 14:00 has another t1 and no
	// touch_open, so the target of 110 stays.
	later := func(b *bench) {
		b.clock.now = t0.Add(2 * time.Hour)
		b.publish(t0.Add(2*time.Hour), symbol("SOLUSDT", zone(fields{"t1": "113"})))
	}
	keeps := func(t *testing.T, b *bench) {
		t.Helper()
		if note, _ := b.note(solZone, "target/1"); !strings.Contains(note, `"t1":"110","final":true`) {
			t.Fatalf("target/1 %s\n%s", note, b.out.String())
		}
		b.wantNote(solZone, "target/2", false)
	}
	t.Run("filled while the process was down", func(t *testing.T) {
		b := entered(t)
		b.clock.now = t0.Add(80 * time.Minute)
		b.fillBuy(solZone, zoneorders.Entry1)
		later(b)
		b.restart()
		b.passes(2)
		keeps(t, b)
	})
	t.Run("an order of unknown outcome, filled while down", func(t *testing.T) {
		b := newBench(t)
		b.publish(t0, symbol("SOLUSDT", zone()))
		b.ex.lost = true
		b.start().pass()
		b.wantOrders(solZone, "entry1 4.878@105 uncertain")
		b.clock.now = t0.Add(80 * time.Minute)
		b.fillBuy(solZone, zoneorders.Entry1)
		later(b)
		b.restart()
		b.passes(2)
		keeps(t, b)
	})
	t.Run("the read of the orders fails", func(t *testing.T) {
		b := entered(t)
		b.clock.now = t0.Add(80 * time.Minute)
		b.fillBuy(solZone, zoneorders.Entry1)
		later(b)
		b.ex.fail = func(method, _ string) error {
			if method == "Lookup" {
				return errors.New("connection reset")
			}
			return nil
		}
		b.passes(3)
		b.wantNote(solZone, "target/1", false)
		b.ex.fail = nil
		b.passes(2)
		keeps(t, b)
	})
}

// With its orders read, an unfilled zone takes the newest t1 after a restart
// too.
func TestAnUnfilledZoneTakesTheNewestTargetAfterARestart(t *testing.T) {
	b := entered(t)
	b.clock.now = t0.Add(2 * time.Hour)
	b.publish(t0.Add(2*time.Hour), symbol("SOLUSDT", zone(fields{"t1": "113"})))
	b.restart()
	b.passes(2)
	if note, _ := b.note(solZone, "target/1"); !strings.Contains(note, `"t1":"113","final":false`) {
		t.Fatalf("target/1 %s\n%s", note, b.out.String())
	}
}

func TestNewerTargetBeforeT1(t *testing.T) {
	for _, scenario := range []string{"restart", "exchange pause", "failed read", "uncertain buy"} {
		t.Run(scenario, func(t *testing.T) {
			var b *bench
			if scenario == "uncertain buy" {
				b = newBench(t)
				b.publish(t0, symbol("SOLUSDT", zone()))
				b.ex.lost = true
				b.start().pass()
			} else {
				b = entered(t)
			}
			b.clock.now = t0.Add(70 * time.Minute)
			b.fillBuy(solZone, zoneorders.Entry1)
			b.clock.now = t0.Add(80 * time.Minute)
			b.publish(t0.Add(time.Hour), symbol("SOLUSDT", zone(fields{"t1": "113"})))
			b.ex.bids["SOLUSDT"] = "111"
			assertNoT1 := func() {
				t.Helper()
				b.wantNote(solZone, noteMarkT1, false)
				hasSell := slices.ContainsFunc(b.runner.manager.Orders(), func(order zoneorders.Order) bool {
					return order.Leg == zoneorders.Exit
				})
				if b.ex.count("Cancel") != 0 || hasSell {
					t.Fatalf("acted at the old target: %v", b.ex.calls)
				}
			}
			switch scenario {
			case "restart", "uncertain buy":
				b.restart()
			case "exchange pause":
				b.ex.fail = func(method, _ string) error {
					if method == "Lookup" {
						return &binancespotdemo.Stop{Status: 429}
					}
					return nil
				}
				b.pass()
				assertNoT1()
				b.clock.now = b.clock.now.Add(time.Minute)
			case "failed read":
				// Know the fill, but fail to read the other open orders
				// after the newer report's timestamp.
				lookups := 0
				b.ex.fail = func(method, _ string) error {
					if method == "Lookup" {
						lookups++
						if lookups > 1 {
							return errors.New("connection reset")
						}
					}
					return nil
				}
				b.passes(2)
				assertNoT1()
				if held := b.logged("target held back"); len(held) != 1 {
					t.Fatalf("held-back log entries: %v", held)
				}
			}
			b.ex.fail = nil
			b.pass()
			assertNoT1()
			wantFields(t, b.result(solZone), fields{"t1": "113"})
			b.ex.bids["SOLUSDT"] = "113"
			b.passes(2)
			marks := 0
			for _, step := range b.logged("step") {
				if step["action"] == string(zoneplan.StepMarkT1) {
					marks++
				}
			}
			if note, _ := b.note(solZone, noteMarkT1); marks != 1 || !strings.Contains(note, `"t1":"113"`) {
				t.Fatalf("T1 marks: %d, note: %s", marks, note)
			}
		})
	}
}

func TestHeldBackTargetAllowsStop(t *testing.T) {
	b := entered(t)
	b.clock.now = t0.Add(70 * time.Minute)
	b.fillBuy(solZone, zoneorders.Entry1)
	b.pass()
	b.publish(t0.Add(time.Hour), symbol("SOLUSDT", zone(fields{"t1": "113"})))
	b.restart()
	first := true
	b.ex.fail = func(method, _ string) error {
		if method == "Lookup" && first {
			first = false
			return errors.New("connection reset")
		}
		return nil
	}
	b.ex.bids["SOLUSDT"] = "100.4"
	b.pass()
	b.wantNote(solZone, noteMarkT1, false)
	b.wantNote(solZone, noteMarkExit, true)
	b.wantOrders(solZone,
		"entry1 4.878@105 done", "entry2 4.878@103 done", "entry3 9.756@101 done", "exit 4.873@100.09 accepted")
}

// A final target no longer changes, so a later report must not keep the zone
// from T1 while one of its orders cannot be read.
func TestAFinalTargetIsNotHeldBack(t *testing.T) {
	b := entered(t)
	b.clock.now = t0.Add(70 * time.Minute)
	b.fillBuy(solZone, zoneorders.Entry1)
	// The report of the hour of the first fill makes 108 final.
	b.publish(t0.Add(time.Hour), symbol("SOLUSDT", zone(fields{"t1": "108"})))
	b.pass()
	if note, _ := b.note(solZone, "target/1"); !strings.Contains(note, `"t1":"108","final":true`) {
		t.Fatalf("target/1 %s\n%s", note, b.out.String())
	}
	b.wantNote(solZone, noteMarkT1, false)
	b.wantOrders(solZone,
		"entry1 4.878@105 done", "entry2 4.878@103 accepted", "entry3 9.756@101 accepted")

	b.clock.now = t0.Add(2 * time.Hour)
	b.publish(t0.Add(2*time.Hour), symbol("SOLUSDT", zone(fields{"t1": "113"})))
	b.ex.unreadable = b.order(solZone, zoneorders.Entry2).ClientOrderID
	b.ex.bids["SOLUSDT"] = "108"
	b.pass()
	if len(b.logged("refresh")) == 0 {
		t.Fatalf("entry2 was read\n%s", b.out.String())
	}
	if note, _ := b.note(solZone, noteMarkT1); !strings.Contains(note, `"t1":"108"`) {
		t.Fatalf("mark/t1 %s\n%s", note, b.out.String())
	}
	if held := b.logged("target held back"); len(held) != 0 {
		t.Fatalf("held-back log entries: %v", held)
	}
}

// A marked target no longer changes either, final or not.
func TestAMarkedTargetIsNotHeldBack(t *testing.T) {
	b := entered(t)
	b.clock.now = t0.Add(70 * time.Minute)
	b.fillBuy(solZone, zoneorders.Entry1)
	b.ex.unreadable = b.order(solZone, zoneorders.Entry2).ClientOrderID
	b.ex.bids["SOLUSDT"] = "110"
	b.pass() // the report of t0 is older than the hour of the fill: 110 is not final
	b.wantNote(solZone, noteMarkT1, true)
	b.wantNote(solZone, "target/1", false)

	b.publish(t0.Add(time.Hour), symbol("SOLUSDT", zone(fields{"t1": "113"})))
	b.pass()
	if got := b.order(solZone, zoneorders.Entry2).State; got != zoneorders.StateAccepted {
		t.Fatalf("entry2 is %s, want it still unread", got)
	}
	if held := b.logged("target held back"); len(held) != 0 {
		t.Fatalf("held-back log entries: %v", held)
	}
}

func TestStoredTargetWithoutAReportRecord(t *testing.T) {
	for _, missing := range []bool{true, false} {
		b := entered(t)
		b.fillBuy(solZone, zoneorders.Entry1)
		if missing {
			b.write([]byte("{"))
		} else {
			b.publish(t0, symbol("SOLUSDT"))
		}
		b.restart()
		b.ex.bids["SOLUSDT"] = "110"
		b.pass()
		b.wantNote(solZone, noteMarkT1, true)
	}
}
