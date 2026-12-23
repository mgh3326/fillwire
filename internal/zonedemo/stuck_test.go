package zonedemo

import (
	"bytes"
	"context"
	"errors"
	"math/big"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/binancespotdemo"
	"github.com/mgh3326/fillwire/internal/zoneorders"
)

// A stuck buy is one whose resolve or cancel failed in this pass. It holds up no
// sale of what the journal proves is held.

// stuckOpen are three open buys of which one cannot be read while another one is
// filled and proven.
var stuckOpen = []struct {
	stuck, filled zoneorders.Leg
	states        [3]zoneorders.State // of entry1 to entry3 after the first pass
}{
	{zoneorders.Entry1, zoneorders.Entry2, [3]zoneorders.State{"accepted", "done", "done"}},
	{zoneorders.Entry2, zoneorders.Entry1, [3]zoneorders.State{"done", "accepted", "done"}},
	{zoneorders.Entry3, zoneorders.Entry1, [3]zoneorders.State{"done", "done", "accepted"}},
}

func buyStates(states [3]zoneorders.State, more ...string) []string {
	return append([]string{"entry1 4.878@105 " + string(states[0]), "entry2 4.878@103 " + string(states[1]),
		"entry3 9.756@101 " + string(states[2])}, more...)
}

func TestAStuckBuyDoesNotHoldUpTheStop(t *testing.T) {
	for _, c := range stuckOpen {
		t.Run(string(c.stuck), func(t *testing.T) {
			b := entered(t)
			b.fillBuy(solZone, c.filled)
			b.pass()
			b.ex.unreadable = b.order(solZone, c.stuck).ClientOrderID
			b.ex.bids["SOLUSDT"] = "100.4"
			b.pass()
			// The first pass cancels the other open buy and sells what is held.
			b.wantNote(solZone, noteMarkExit, true)
			b.wantOrders(solZone, buyStates(c.states, "exit 4.873@100.09 accepted")...)
			if got := b.ex.count("Cancel"); got != 2 {
				t.Fatalf("%d cancels, want the stuck buy's and the other open one's", got)
			}
			// Each later pass tries the stuck buy once, sells nothing more and
			// does not finish the zone.
			for pass := range 5 {
				b.pass()
				if got := b.ex.count("Cancel"); got != 3+pass {
					t.Fatalf("%d cancels after %d later passes", got, pass+1)
				}
			}
			b.wantOrders(solZone, buyStates(c.states, "exit 4.873@100.09 done")...)
			b.wantNote(solZone, noteFinished, false)
			b.onceEach(4)
		})
	}
}

func TestAStuckBuyDoesNotHoldUpTheHalf(t *testing.T) {
	for _, c := range stuckOpen {
		t.Run(string(c.stuck), func(t *testing.T) {
			b := entered(t)
			b.fillBuy(solZone, c.filled)
			b.pass()
			b.ex.unreadable = b.order(solZone, c.stuck).ClientOrderID
			b.ex.bids["SOLUSDT"] = "110"
			b.pass()
			b.wantNote(solZone, noteMarkT1, true)
			b.wantNote(solZone, noteMarkHalf, true)
			b.wantOrders(solZone, buyStates(c.states, "exit 2.436@109.67 accepted")...)
			b.passes(5)
			b.wantOrders(solZone, buyStates(c.states, "exit 2.436@109.67 done")...)
			b.wantNote(solZone, noteMarkExit, false)
			b.wantNote(solZone, noteFinished, false)
			b.onceEach(4)
		})
	}
}

// unknownSecondBuy starts a zone whose entry2 has an unknown result, so that
// entry3 was never sent, with entry1 filled. taken says that the exchange has
// entry2. Every read of entry2 fails.
func unknownSecondBuy(t *testing.T, taken bool) *bench {
	t.Helper()
	b := newBench(t)
	b.publish(t0, symbol("SOLUSDT", zone()))
	b.start()
	b.onLog(`"action":"buy","leg":"entry2"`, func() {
		if taken {
			b.ex.lost = true
			return
		}
		b.ex.fail = func(method, _ string) error {
			if method == "Place" {
				return errors.New("connection reset")
			}
			return nil
		}
	})
	b.pass()
	b.wantOrders(solZone, "entry1 4.878@105 accepted", "entry2 4.878@103 uncertain")
	b.ex.fail = nil
	b.ex.unreadable = b.order(solZone, zoneorders.Entry2).ClientOrderID
	return b
}

func TestAnUnknownStuckBuyDoesNotHoldUpTheSales(t *testing.T) {
	for _, c := range []struct{ name, bid, mark, sale string }{
		{"stop", "100.4", noteMarkExit, "exit 4.873@100.09"},
		{"t1", "110", noteMarkT1, "exit 2.436@109.67"},
	} {
		t.Run(c.name, func(t *testing.T) {
			b := unknownSecondBuy(t, false)
			b.fillBuy(solZone, zoneorders.Entry1)
			b.ex.bids["SOLUSDT"] = c.bid
			b.pass()
			b.wantNote(solZone, c.mark, true)
			b.wantOrders(solZone, "entry1 4.878@105 done", "entry2 4.878@103 uncertain", c.sale+" accepted")
			// Past five minutes the buy is still unreadable, so it stays
			// unknown: nothing more is sent.
			b.passes(70)
			b.wantOrders(solZone, "entry1 4.878@105 done", "entry2 4.878@103 uncertain", c.sale+" done")
			b.wantNote(solZone, noteFinished, false)
			b.onceEach(3)
		})
	}
}

// A read that fails by the client's timeout takes longer than a quote stays
// usable, and every pass makes it again. The quote is read again after it.
func TestASlowStuckBuyDoesNotHoldUpTheSales(t *testing.T) {
	// The client's timeout of one call, and the rest of the round trip.
	const timeout = 15*time.Second + time.Millisecond
	for _, c := range []struct{ name, bid, mark, sale string }{
		{"stop", "100.4", noteMarkExit, "exit 4.873@100.09 accepted"},
		{"t1", "110", noteMarkT1, "exit 2.436@109.67 accepted"},
	} {
		t.Run(c.name+", a slow cancel", func(t *testing.T) {
			b := entered(t)
			b.fillBuy(solZone, zoneorders.Entry1)
			b.pass()
			b.ex.unreadable, b.ex.slow = b.order(solZone, zoneorders.Entry2).ClientOrderID, timeout
			b.ex.bids["SOLUSDT"] = c.bid
			b.pass()
			b.wantNote(solZone, c.mark, true)
			b.wantOrders(solZone, buyStates([3]zoneorders.State{"done", "accepted", "done"}, c.sale)...)
		})
		t.Run(c.name+", a slow resolve", func(t *testing.T) {
			b := unknownSecondBuy(t, false)
			b.fillBuy(solZone, zoneorders.Entry1)
			b.ex.slow = timeout
			b.ex.bids["SOLUSDT"] = c.bid
			b.pass()
			b.wantNote(solZone, c.mark, true)
			b.wantOrders(solZone, "entry1 4.878@105 done", "entry2 4.878@103 uncertain", c.sale)
		})
	}
}

// A quote is read once a pass while it is usable, and a failed read is not
// tried again in the pass.
func TestAQuoteIsReadOnceAPass(t *testing.T) {
	for name, c := range map[string]struct {
		slow   time.Duration // of the stuck buy's reads
		failAt int           // this read of the pass and later ones fail
		want   int           // reads in the pass
	}{
		"read":                        {0, 0, 1},
		"failed":                      {0, 1, 1},
		"failed again after too long": {time.Minute, 2, 2},
	} {
		t.Run(name, func(t *testing.T) {
			b := entered(t)
			b.fillBuy(solZone, zoneorders.Entry1)
			b.pass()
			b.ex.unreadable, b.ex.slow = b.order(solZone, zoneorders.Entry2).ClientOrderID, c.slow
			reads := 0
			b.ex.fail = func(method, _ string) error {
				if method != "BookTicker" {
					return nil
				}
				if reads++; c.failAt != 0 && reads >= c.failAt {
					return errors.New("connection reset")
				}
				return nil
			}
			b.clock.now = t0.Add(49 * time.Hour) // expired: the mark needs no quote
			b.pass()
			b.wantNote(solZone, noteMarkExit, true)
			if reads != c.want {
				t.Errorf("%d quotes in a pass of several steps, want %d\n%s", reads, c.want, b.out.String())
			}
		})
	}
}

// With nothing held a stuck buy still keeps the zone: it is neither finished nor
// bought again.
func TestAStuckBuyKeepsAZoneThatHoldsNothing(t *testing.T) {
	t.Run("no mark", func(t *testing.T) {
		b := unknownSecondBuy(t, false)
		b.passes(5)
		b.wantOrders(solZone, "entry1 4.878@105 accepted", "entry2 4.878@103 uncertain")
		b.wantNote(solZone, noteFinished, false)
		b.onceEach(2)
	})
	t.Run("stop", func(t *testing.T) {
		b := entered(t)
		b.ex.unreadable = b.order(solZone, zoneorders.Entry2).ClientOrderID
		b.ex.bids["SOLUSDT"] = "100.4"
		b.passes(5)
		if note, _ := b.note(solZone, noteMarkExit); !strings.Contains(note, `"reason":"unfilled"`) {
			t.Fatalf("exit mark %s\n%s", note, b.out.String())
		}
		b.wantOrders(solZone, "entry1 4.878@105 done", "entry2 4.878@103 accepted", "entry3 9.756@101 done")
		b.wantNote(solZone, noteFinished, false)
		b.onceEach(3)
	})
}

// allSold checks that the sales are the buys, less the commissions in SOL,
// within the minimum quantity.
func (b *bench) allSold(zone string) {
	b.t.Helper()
	left := new(big.Rat)
	for _, o := range b.runner.manager.Orders() {
		for _, f := range o.Fills {
			if o.Zone != zone {
				continue
			}
			if o.Side == binancespotdemo.Sell {
				left.Sub(left, f.Quantity.Rat())
				continue
			}
			left.Add(left, f.Quantity.Rat())
			left.Sub(left, f.Commission.Rat())
		}
	}
	if left.Sign() < 0 || left.Cmp(dec("0.001").Rat()) >= 0 {
		b.t.Fatalf("%s of %s is left unsold\n%s", left.FloatString(6), zone, b.out.String())
	}
}

// fillAtExchange fills quantity of an order, which the journal does not see.
func (b *bench) fillAtExchange(zone string, leg zoneorders.Leg, quantity string) {
	b.t.Helper()
	o := b.ex.find(b.order(zone, leg).ClientOrderID)
	b.ex.fill(o, o.Price, dec(quantity))
}

func TestTheFillsOfAStuckBuyAreSoldWhenItIsReadAgain(t *testing.T) {
	// The stuck buy fills partly, or in whole, while it cannot be read.
	for name, c := range map[string]struct{ fill, second, unsold string }{
		"canceled after a part":    {"2", "1.998", "0.000122"},
		"filled before the cancel": {"4.878", "4.873", "0.000244"},
	} {
		t.Run(name, func(t *testing.T) {
			b := entered(t)
			b.fillBuy(solZone, zoneorders.Entry1)
			b.pass()
			b.ex.unreadable = b.order(solZone, zoneorders.Entry2).ClientOrderID
			b.fillAtExchange(solZone, zoneorders.Entry2, c.fill)
			b.ex.bids["SOLUSDT"] = "100.4"
			b.passes(3)
			b.wantOrders(solZone, "entry1 4.878@105 done", "entry2 4.878@103 accepted", "entry3 9.756@101 done",
				"exit 4.873@100.09 done")
			b.ex.unreadable = ""
			b.passes(4)
			b.wantOrders(solZone, "entry1 4.878@105 done", "entry2 4.878@103 done", "entry3 9.756@101 done",
				"exit 4.873@100.09 done", "exit "+c.second+"@100.09 done")
			if note, _ := b.note(solZone, noteFinished); !strings.Contains(note, `"unsold":"`+c.unsold+`"`) {
				t.Fatalf("finished note %q\n%s", note, b.out.String())
			}
			b.allSold(solZone)
			b.onceEach(5)
		})
	}
	t.Run("an unknown buy the exchange took", func(t *testing.T) {
		b := unknownSecondBuy(t, true)
		b.fillBuy(solZone, zoneorders.Entry1)
		b.fillAtExchange(solZone, zoneorders.Entry2, "4.878")
		b.ex.bids["SOLUSDT"] = "100.4"
		b.passes(3)
		b.wantOrders(solZone, "entry1 4.878@105 done", "entry2 4.878@103 uncertain", "exit 4.873@100.09 done")
		b.ex.unreadable = ""
		b.passes(4)
		b.wantOrders(solZone, "entry1 4.878@105 done", "entry2 4.878@103 done",
			"exit 4.873@100.09 done", "exit 4.873@100.09 done")
		b.wantNote(solZone, noteFinished, true)
		b.allSold(solZone)
		b.onceEach(4)
	})
	// The half stays as it was marked; the rest waits for an exit mark.
	t.Run("after t1", func(t *testing.T) {
		b := entered(t)
		b.fillBuy(solZone, zoneorders.Entry1)
		b.pass()
		b.ex.unreadable = b.order(solZone, zoneorders.Entry2).ClientOrderID
		b.fillAtExchange(solZone, zoneorders.Entry2, "2")
		b.ex.bids["SOLUSDT"] = "110"
		b.passes(3)
		half, _ := b.note(solZone, noteMarkHalf)
		b.ex.unreadable = ""
		b.passes(4)
		b.wantOrders(solZone, "entry1 4.878@105 done", "entry2 4.878@103 done", "entry3 9.756@101 done",
			"exit 2.436@109.67 done")
		if got, _ := b.note(solZone, noteMarkHalf); got != half || !strings.Contains(half, `"quantity":"2.436561"`) {
			t.Fatalf("half mark %s, was %s", got, half)
		}
		b.ex.bids["SOLUSDT"] = "104" // under the average paid
		b.passes(4)
		b.wantOrders(solZone, "entry1 4.878@105 done", "entry2 4.878@103 done", "entry3 9.756@101 done",
			"exit 2.436@109.67 done", "exit 4.435@103.68 done")
		b.wantNote(solZone, noteFinished, true)
		b.allSold(solZone)
		b.onceEach(5)
	})
}

// stepsOf are the actions of the steps logged since from, and the log's length.
func (b *bench) stepsOf(from int) (string, int) {
	b.t.Helper()
	var out []string
	lines := b.logged("step")
	for _, line := range lines[from:] {
		out = append(out, line["action"].(string))
	}
	return strings.Join(out, " "), len(lines)
}

func TestAFailingSellSendsNoOtherSell(t *testing.T) {
	// openSale leaves a sale of the stop open at the exchange.
	openSale := func(t *testing.T) *bench {
		t.Helper()
		b := entered(t)
		b.fillBuy(solZone, zoneorders.Entry1)
		b.pass()
		b.ex.rest = true
		b.ex.bids["SOLUSDT"] = "100.4"
		b.pass()
		b.wantOrders(solZone,
			"entry1 4.878@105 done", "entry2 4.878@103 done", "entry3 9.756@101 done", "exit 4.873@100.09 accepted")
		return b
	}
	// onlyOnce checks that each pass tries the sell's call once and takes no
	// other step.
	onlyOnce := func(t *testing.T, b *bench, step, state string) {
		t.Helper()
		b.passes(2)
		for range 3 {
			_, from := b.stepsOf(0)
			b.pass()
			if got, _ := b.stepsOf(from); got != step {
				t.Fatalf("steps %q, want %q\n%s", got, step, b.out.String())
			}
		}
		b.wantOrders(solZone,
			"entry1 4.878@105 done", "entry2 4.878@103 done", "entry3 9.756@101 done", "exit 4.873@100.09 "+state)
		b.wantNote(solZone, noteFinished, false)
		b.onceEach(4)
	}
	t.Run("the cancel", func(t *testing.T) {
		b := openSale(t)
		b.ex.fail = func(method, _ string) error {
			if method == "Cancel" {
				return errors.New("connection reset")
			}
			return nil
		}
		onlyOnce(t, b, "cancel", "accepted")
	})
	t.Run("the read after the cancel", func(t *testing.T) {
		b := openSale(t)
		b.ex.unreadable = b.order(solZone, zoneorders.Exit).ClientOrderID
		onlyOnce(t, b, "cancel", "accepted")
	})
	t.Run("the resolve", func(t *testing.T) {
		b := entered(t)
		b.fillBuy(solZone, zoneorders.Entry1)
		b.pass()
		b.onLog(`"action":"sell"`, func() { b.ex.lost = true })
		b.ex.bids["SOLUSDT"] = "100.4"
		b.pass()
		b.ex.unreadable = b.order(solZone, zoneorders.Exit).ClientOrderID
		onlyOnce(t, b, "resolve", "uncertain")
	})
}

func TestAStopDuringACancelOrAResolveEndsTheCalls(t *testing.T) {
	stop := &binancespotdemo.Stop{Status: 429}
	// heldWithOpenBuys has entry1 proven, and entry2 and entry3 open.
	heldWithOpenBuys := func(t *testing.T) *bench {
		t.Helper()
		b := entered(t)
		b.fillBuy(solZone, zoneorders.Entry1)
		b.pass()
		return b
	}
	for name, c := range map[string]struct {
		start         func(t *testing.T) *bench
		after, method string // the first method call after one of after stops
	}{
		"the cancel":                {heldWithOpenBuys, "BookTicker", "Cancel"},
		"the read after the cancel": {heldWithOpenBuys, "Cancel", "Lookup"},
		"the resolve": {func(t *testing.T) *bench {
			b := unknownSecondBuy(t, false)
			b.fillBuy(solZone, zoneorders.Entry1)
			b.ex.unreadable = ""
			return b
		}, "BookTicker", "Lookup"},
	} {
		t.Run(name, func(t *testing.T) {
			b := c.start(t)
			armed, atStop := false, 0
			b.ex.fail = func(method, _ string) error {
				if method == c.method && armed && atStop == 0 {
					atStop = len(b.ex.calls)
					return stop
				}
				armed = armed || method == c.after
				return nil
			}
			b.ex.bids["SOLUSDT"] = "100.4"
			b.pass()
			if atStop == 0 || len(b.ex.calls) != atStop {
				t.Fatalf("stop at call %d of %v", atStop, b.ex.calls)
			}
			b.passes(5)
			if len(b.ex.calls) != atStop {
				t.Fatalf("calls during the pause: %v", b.ex.calls[atStop:])
			}
			b.clock.now = b.clock.now.Add(stopAtLeast)
			b.pass()
			if len(b.ex.calls) == atStop {
				t.Fatal("no call after the pause")
			}
		})
	}
}

const journalChildEnv = "ZONE_DEMO_JOURNAL_CHILD"

// The case runs in a child process, which lets no file grow once the call named
// by the environment is made: the journal write that follows it fails.
func TestAJournalFailureDuringACancelOrAResolveEndsTheRun(t *testing.T) {
	name := os.Getenv(journalChildEnv)
	if name == "" {
		for _, name := range []string{"cancel", "resolve"} {
			cmd := exec.CommandContext(t.Context(), os.Args[0],
				"-test.run=^TestAJournalFailureDuringACancelOrAResolveEndsTheRun$", "-test.v")
			cmd.Env = append(os.Environ(), journalChildEnv+"="+name)
			if out, err := cmd.CombinedOutput(); err != nil || !bytes.Contains(out, []byte("--- PASS")) {
				t.Errorf("%s: %v\n%s", name, err, out)
			}
		}
		return
	}
	var b *bench
	method := "Cancel"
	if name == "cancel" {
		b = entered(t)
		b.fillBuy(solZone, zoneorders.Entry1)
		b.pass()
		b.ex.bids["SOLUSDT"] = "100.4"
	} else {
		b = unknownSecondBuy(t, true)
		b.ex.unreadable, method = "", "Lookup"
	}
	quoted, atFailure := false, 0
	b.ex.fail = func(m, _ string) error {
		if m == method && quoted && atFailure == 0 {
			atFailure = len(b.ex.calls)
			var limit syscall.Rlimit
			if err := syscall.Getrlimit(syscall.RLIMIT_FSIZE, &limit); err != nil {
				t.Fatal(err)
			}
			limit.Cur = 0
			if err := syscall.Setrlimit(syscall.RLIMIT_FSIZE, &limit); err != nil {
				t.Fatal(err)
			}
		}
		quoted = quoted || m == "BookTicker"
		return nil
	}
	b.clock.now = b.clock.now.Add(passEvery)
	err := b.runner.Pass(context.Background())
	if !errors.Is(err, zoneorders.ErrJournalFailed) {
		t.Fatalf("Pass: %v, want a journal failure\n%s", err, b.out.String())
	}
	// The failed step is the last one, and nothing is asked of the exchange
	// after it but the reads of the same order.
	if steps := b.logged("step"); steps[len(steps)-1]["action"] != name {
		t.Fatalf("steps after the journal failed:\n%s", b.out.String())
	}
	for _, call := range b.ex.calls[atFailure:] {
		if !strings.HasPrefix(call, "Lookup") {
			t.Fatalf("calls after the journal failed: %v", b.ex.calls[atFailure:])
		}
	}
}
