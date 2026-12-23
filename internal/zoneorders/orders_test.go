package zoneorders

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/binancespotdemo"
)

var ctx = context.Background()

var errDisk = errors.New("disk failed")

type rig struct {
	t     *testing.T
	dir   string
	ex    *fake
	clock *testClock
	m     *Manager
	next  int64
}

func newRig(t *testing.T) *rig {
	t.Helper()
	r := &rig{t: t, dir: t.TempDir(), ex: &fake{}, clock: &testClock{now: start}}
	r.m = openManager(t, r.dir, r.ex, r.clock)
	return r
}

func (r *rig) reopen() {
	r.t.Helper()
	_ = r.m.Close()
	r.m = openManager(r.t, r.dir, r.ex, r.clock)
}

func request(t *testing.T, zone string, leg Leg, quantity string) Request {
	t.Helper()
	side := binancespotdemo.Buy
	if leg == Exit {
		side = binancespotdemo.Sell
	}
	return Request{Zone: zone, Leg: leg, Symbol: "BTCUSDT", Side: side, Price: dec(t, "100"), Quantity: dec(t, quantity)}
}

func (r *rig) place(request Request) (Order, error) {
	return r.m.Place(ctx, binancespotdemo.Filters{}, request)
}

func (r *rig) accept(request Request) Order {
	r.t.Helper()
	r.ex.place = accepts(&r.next)
	o, err := r.place(request)
	if err != nil || o.State != StateAccepted {
		r.t.Fatalf("Place: %+v, %v", o, err)
	}
	return o
}

func (r *rig) refused(request Request) Order {
	r.t.Helper()
	r.ex.place = func(binancespotdemo.NewOrder) (binancespotdemo.PlaceResult, error) {
		return binancespotdemo.PlaceResult{Outcome: binancespotdemo.Rejected,
			Cause: &binancespotdemo.APIError{Status: 400, Code: -2010, Message: "Account has insufficient balance."}}, nil
	}
	o, err := r.place(request)
	if err != nil || o.State != StateRejected {
		r.t.Fatalf("Place: %+v, %v", o, err)
	}
	return o
}

func (r *rig) uncertain(request Request) Order {
	r.t.Helper()
	r.ex.place = func(binancespotdemo.NewOrder) (binancespotdemo.PlaceResult, error) {
		return binancespotdemo.PlaceResult{Cause: errors.New("timeout")}, nil
	}
	o, err := r.place(request)
	if err != nil || o.State != StateUncertain {
		r.t.Fatalf("Place: %+v, %v", o, err)
	}
	return o
}

// order returns the journal's order now.
func (r *rig) order(id string) Order {
	r.t.Helper()
	for _, o := range r.m.Orders() {
		if o.ClientOrderID == id {
			return o
		}
	}
	r.t.Fatalf("no order %s", id)
	return Order{}
}

// view is the exchange's view of the journal's order.
func (r *rig) view(o Order, status, executed string) binancespotdemo.Order {
	orderID := o.ExchangeOrderID
	if orderID == 0 {
		orderID = 900
	}
	return binancespotdemo.Order{Symbol: o.Symbol, OrderID: orderID, ClientOrderID: o.ClientOrderID, Side: o.Side,
		Type: "LIMIT", Status: status, Price: o.Price, Quantity: o.Quantity, Executed: dec(r.t, executed)}
}

func (r *rig) trade(o Order, id int64, quantity string) binancespotdemo.Trade {
	return binancespotdemo.Trade{Symbol: o.Symbol, ID: id, OrderID: o.ExchangeOrderID, Price: o.Price,
		Quantity: dec(r.t, quantity), QuoteQuantity: dec(r.t, "1"), CommissionAsset: "BNB",
		Time: start, IsBuyer: o.Side == binancespotdemo.Buy}
}

// answers makes the exchange report the order as status with these trades.
func (r *rig) answers(view binancespotdemo.Order, trades ...binancespotdemo.Trade) {
	r.ex.lookup = func(string, string) (binancespotdemo.Order, error) { return view, nil }
	r.ex.byOrder = func(string, int64) (binancespotdemo.TradePage, error) {
		return binancespotdemo.TradePage{Trades: trades, Complete: true}, nil
	}
}

func (r *rig) refresh(id string) Order {
	r.t.Helper()
	o, err := r.m.Refresh(ctx, id)
	if err != nil {
		r.t.Fatalf("Refresh: %v", err)
	}
	return o
}

// filled accepts an order and fills all of it in one trade.
func (r *rig) filled(request Request, tradeID int64) Order {
	r.t.Helper()
	o := r.accept(request)
	r.answers(r.view(o, "FILLED", o.Quantity.String()), r.trade(o, tradeID, o.Quantity.String()))
	return r.refresh(o.ClientOrderID)
}

func (r *rig) held(zone string) string {
	r.t.Helper()
	held, err := r.m.Held(zone)
	if err != nil {
		r.t.Fatal(err)
	}
	return held.String()
}

// Acceptance 1.

func TestClaimIsOnDiskBeforePlace(t *testing.T) {
	r := newRig(t)
	var events []string
	r.m.journal.file = &spyFile{appendFile: r.m.journal.file, events: &events}
	r.ex.place = func(order binancespotdemo.NewOrder) (binancespotdemo.PlaceResult, error) {
		events = append(events, "place")
		records := readLines(t, r.dir)
		if last := records[len(records)-1]; last.Kind != kindClaim || last.ClientOrderID != order.ClientOrderID {
			t.Errorf("at Place the last line is %+v, want the claim of %s", last, order.ClientOrderID)
		}
		if order.Symbol != "BTCUSDT" || order.Side != binancespotdemo.Buy || order.Price != "100" || order.Quantity != "0.5" {
			t.Errorf("sent %+v", order)
		}
		return binancespotdemo.PlaceResult{Outcome: binancespotdemo.Accepted, Order: binancespotdemo.Order{OrderID: 7}}, nil
	}
	o, err := r.place(request(t, "z", Entry1, "0.5"))
	if err != nil {
		t.Fatal(err)
	}
	if want := "zn1-363e73cfc3bdb48eae90e610ef27e5bb"; o.ClientOrderID != want || o.Attempt != 1 {
		t.Fatalf("client order id %s attempt %d, want %s attempt 1", o.ClientOrderID, o.Attempt, want)
	}
	if want := []string{"write", "sync", "place", "write", "sync"}; !slices.Equal(events, want) {
		t.Fatalf("events %v, want %v", events, want)
	}
}

type spyFile struct {
	appendFile
	events              *[]string
	failWrite, failSync bool
}

func (s *spyFile) Write(p []byte) (int, error) {
	*s.events = append(*s.events, "write")
	if s.failWrite {
		n, _ := s.appendFile.Write(p[:len(p)/2])
		return n, errDisk
	}
	return s.appendFile.Write(p)
}

func (s *spyFile) Sync() error {
	*s.events = append(*s.events, "sync")
	if s.failSync {
		return errDisk
	}
	return s.appendFile.Sync()
}

func TestAFailedAppendSendsNothingAndLatches(t *testing.T) {
	for name, failWrite := range map[string]bool{"write": true, "fsync": false} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			accepted := r.accept(request(t, "other", Entry1, "1"))
			uncertain := r.uncertain(request(t, "third", Entry1, "1"))
			r.ex.seen()
			healthy := r.m.journal.file
			var events []string
			r.m.journal.file = &spyFile{appendFile: healthy, events: &events, failWrite: failWrite, failSync: !failWrite}

			if _, err := r.place(request(t, "z", Entry1, "1")); !errors.Is(err, ErrJournalFailed) || !errors.Is(err, errDisk) {
				t.Fatalf("Place: %v", err)
			}
			// The disk works again; the manager still refuses until reopened.
			r.m.journal.file = healthy
			before := readFile(t, r.dir)
			_, errPlace := r.place(request(t, "fourth", Entry1, "1"))
			_, errResolve := r.m.Resolve(ctx, uncertain.ClientOrderID)
			_, errRefresh := r.m.Refresh(ctx, accepted.ClientOrderID)
			_, errCancel := r.m.Cancel(ctx, accepted.ClientOrderID)
			errNote := r.m.Note("z", "k", []byte(`1`))
			for i, err := range []error{errPlace, errResolve, errRefresh, errCancel, errNote} {
				if !errors.Is(err, ErrJournalFailed) {
					t.Errorf("operation %d: %v, want ErrJournalFailed", i, err)
				}
			}
			if calls := r.ex.seen(); len(calls) != 0 {
				t.Errorf("exchange calls %v, want none", calls)
			}
			if !bytes.Equal(before, readFile(t, r.dir)) {
				t.Error("a line was written after the failure")
			}

			r.reopen()
			// The half line is cut. The line whose fsync failed is there, has
			// no result and so is uncertain.
			records := readLines(t, r.dir)
			last := records[len(records)-1]
			if failWrite && last.Kind != kindTornTail || !failWrite && last.Kind != string(StateUncertain) {
				t.Errorf("last line %+v", last)
			}
			r.accept(request(t, "fourth", Entry1, "1"))
		})
	}
}

// Acceptance 2.

// crashFile loses every write after the first left ones, as a process that
// died there would.
type crashFile struct {
	appendFile
	left int
}

func (c *crashFile) Write(p []byte) (int, error) {
	if c.left == 0 {
		return 0, errDisk
	}
	c.left--
	return c.appendFile.Write(p)
}

func TestReopenAtEachCutPoint(t *testing.T) {
	for name, c := range map[string]struct {
		lines    int // written before the crash
		reached  bool
		state    State
		gate     error
		resolved State
	}{
		"after the claim":                 {1, false, StateUncertain, ErrZoneUnresolved, StateAbsent},
		"answered before the result line": {1, true, StateUncertain, ErrZoneUnresolved, StateAccepted},
		"after the result":                {2, true, StateAccepted, ErrLegOpen, StateDone},
		"after a fill line":               {3, true, StateAccepted, ErrLegOpen, StateDone},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			r.m.journal.file = &crashFile{appendFile: r.m.journal.file, left: c.lines}
			r.ex.place = accepts(&r.next)
			o, _ := r.place(request(t, "z", Entry1, "1"))
			if c.lines >= 2 { // the fill line, then the done line
				o = r.order(o.ClientOrderID)
				r.answers(r.view(o, "FILLED", "1"), r.trade(o, 5, "1"))
				if c.lines == 3 {
					if _, err := r.m.Refresh(ctx, o.ClientOrderID); !errors.Is(err, ErrJournalFailed) {
						t.Fatalf("Refresh: %v", err)
					}
				}
			}
			id := clientOrderID("z", Entry1, 1)
			r.ex.seen()
			r.reopen()

			if got := r.order(id); got.State != c.state {
				t.Fatalf("after reopen %s, want %s", got.State, c.state)
			}
			if _, err := r.place(request(t, "z", Entry1, "1")); !errors.Is(err, c.gate) {
				t.Fatalf("Place again: %v, want %v", err, c.gate)
			}
			if calls := r.ex.seen(); len(calls) != 0 {
				t.Fatalf("exchange calls on reopen %v", calls)
			}

			// The order can still be finished, and is never sent again.
			o = r.order(id)
			switch {
			case c.state == StateUncertain && !c.reached:
				r.ex.lookup = notFound
				r.ex.since = func(string, time.Time) (binancespotdemo.TradePage, error) {
					return binancespotdemo.TradePage{Complete: true}, nil
				}
				r.clock.advance(absentAfter)
				o, _ = r.m.Resolve(ctx, id)
			case c.state == StateUncertain:
				r.answers(r.view(o, "NEW", "0"))
				o, _ = r.m.Resolve(ctx, id)
			default:
				r.answers(r.view(o, "FILLED", "1"), r.trade(o, 5, "1"))
				o = r.refresh(id)
				if o.State == StateDone && len(o.Fills) != 1 {
					t.Fatalf("fills %+v", o.Fills)
				}
			}
			if o.State != c.resolved {
				t.Fatalf("finished as %s, want %s", o.State, c.resolved)
			}
			if n := r.ex.count("Place"); n != 0 {
				t.Fatalf("%d Place calls after the reopen", n)
			}
			if c.lines == 3 && r.ex.count("TradesByOrder") != 0 {
				t.Fatal("journaled fills were read again")
			}
		})
	}
}

func notFound(string, string) (binancespotdemo.Order, error) {
	return binancespotdemo.Order{}, fmt.Errorf("%w: -2013", binancespotdemo.ErrNotFound)
}

// Acceptance 3.

func TestPlaceAnswers(t *testing.T) {
	stop := &binancespotdemo.Stop{Status: 429, RetryAfter: time.Minute, HasRetryAfter: true}
	api := func(message string) error {
		return &binancespotdemo.APIError{Status: 400, Code: -2010, Message: message}
	}
	order := binancespotdemo.Order{OrderID: 42}
	for name, c := range map[string]struct {
		result binancespotdemo.PlaceResult
		err    error
		state  State
		stops  bool
	}{
		"not sent":  {err: fmt.Errorf("%w: price is off the tick", binancespotdemo.ErrNotSent), state: StateNotSent},
		"rejected":  {result: binancespotdemo.PlaceResult{Outcome: binancespotdemo.Rejected, Cause: api("Account has insufficient balance.")}, state: StateRejected},
		"duplicate": {result: binancespotdemo.PlaceResult{Outcome: binancespotdemo.Rejected, Cause: api("Duplicate order sent.")}, state: StateUncertain},
		"accepted":  {result: binancespotdemo.PlaceResult{Outcome: binancespotdemo.Accepted, Order: order}, state: StateAccepted},
		"uncertain": {result: binancespotdemo.PlaceResult{Cause: errors.New("timeout")}, state: StateUncertain},
		"stop":      {result: binancespotdemo.PlaceResult{Cause: stop}, err: stop, state: StateUncertain, stops: true},
		// Everything else is uncertain.
		"another error":           {err: errors.New("boom"), state: StateUncertain},
		"an error with accepted":  {result: binancespotdemo.PlaceResult{Outcome: binancespotdemo.Accepted, Order: order}, err: errors.New("boom"), state: StateUncertain},
		"an unknown outcome":      {result: binancespotdemo.PlaceResult{Outcome: binancespotdemo.Outcome(9)}, state: StateUncertain},
		"rejected without reason": {result: binancespotdemo.PlaceResult{Outcome: binancespotdemo.Rejected}, state: StateRejected},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			r.ex.place = func(binancespotdemo.NewOrder) (binancespotdemo.PlaceResult, error) { return c.result, c.err }
			o, err := r.place(request(t, "z", Entry1, "1"))
			var got *binancespotdemo.Stop
			if c.stops != errors.As(err, &got) || c.stops && got != stop || !c.stops && err != nil {
				t.Fatalf("error %v", err)
			}
			if o.State != c.state {
				t.Fatalf("state %s, want %s", o.State, c.state)
			}
			wantID := int64(0)
			if c.state == StateAccepted {
				wantID = 42
			}
			if o.ExchangeOrderID != wantID {
				t.Fatalf("exchange order id %d, want %d", o.ExchangeOrderID, wantID)
			}
			wantKinds(t, r.dir, kindClaim, string(c.state))
			r.reopen()
			if again := r.order(o.ClientOrderID); again.State != c.state || again.Reason != o.Reason || again.ExchangeOrderID != wantID {
				t.Fatalf("after reopen %+v, was %+v", again, o)
			}
		})
	}
}

// Acceptance 4.

// refusesPlace asserts the gate: the named error, no new line, no call.
func (r *rig) refusesPlace(request Request, want error) {
	r.t.Helper()
	before := readFile(r.t, r.dir)
	r.ex.seen()
	if _, err := r.place(request); !errors.Is(err, want) {
		r.t.Fatalf("Place(%+v): %v, want %v", request, err, want)
	}
	if !bytes.Equal(before, readFile(r.t, r.dir)) {
		r.t.Fatal("a refused claim wrote a line")
	}
	if calls := r.ex.seen(); len(calls) != 0 {
		r.t.Fatalf("exchange calls %v, want none", calls)
	}
}

func TestGates(t *testing.T) {
	t.Run("zone has an uncertain order", func(t *testing.T) {
		r := newRig(t)
		r.uncertain(request(t, "z", Entry1, "1"))
		for _, leg := range []Leg{Entry1, Entry2} {
			r.refusesPlace(request(t, "z", leg, "1"), ErrZoneUnresolved)
		}
		// The sale gate that follows: nothing is held.
		r.refusesPlace(request(t, "z", Exit, "1"), ErrExceedsHeld)
		r.accept(request(t, "other", Entry1, "1"))
	})
	t.Run("leg has an accepted order", func(t *testing.T) {
		r := newRig(t)
		r.accept(request(t, "z", Entry1, "1"))
		r.refusesPlace(request(t, "z", Entry1, "1"), ErrLegOpen)
		r.filled(request(t, "z", Entry2, "1"), 1)
		r.accept(request(t, "z", Exit, "0.5"))
		r.refusesPlace(request(t, "z", Exit, "0.5"), ErrLegOpen)
	})
	t.Run("entry leg already had an order", func(t *testing.T) {
		r := newRig(t)
		r.filled(request(t, "z", Entry1, "1"), 1)
		r.refusesPlace(request(t, "z", Entry1, "1"), ErrEntryUsed)
		// Done with nothing filled still used the leg.
		o := r.accept(request(t, "z", Entry2, "1"))
		r.answers(r.view(o, "CANCELED", "0"))
		r.refresh(o.ClientOrderID)
		r.refusesPlace(request(t, "z", Entry2, "1"), ErrEntryUsed)
	})
	t.Run("exit is larger than the held quantity", func(t *testing.T) {
		r := newRig(t)
		r.refusesPlace(request(t, "z", Exit, "0.1"), ErrExceedsHeld)
		r.filled(request(t, "z", Entry1, "1"), 1)
		r.refusesPlace(request(t, "z", Exit, "1.00000000000000000001"), ErrExceedsHeld)
		r.refusesPlace(request(t, "other", Exit, "1"), ErrExceedsHeld)
		// Exit may be used again, one after another.
		r.filled(request(t, "z", Exit, "0.4"), 2)
		r.refusesPlace(request(t, "z", Exit, "0.7"), ErrExceedsHeld)
		second := r.filled(request(t, "z", Exit, "0.6"), 3)
		if second.Attempt != 2 || second.ClientOrderID != clientOrderID("z", Exit, 2) || r.held("z") != "0" {
			t.Fatalf("second exit %+v, held %s", second, r.held("z"))
		}
	})
	t.Run("three failures in a row", func(t *testing.T) {
		r := newRig(t)
		first := r.refused(request(t, "z", Entry1, "1"))
		// The second is not sent, the third proven absent.
		r.ex.place = func(binancespotdemo.NewOrder) (binancespotdemo.PlaceResult, error) {
			return binancespotdemo.PlaceResult{}, binancespotdemo.ErrNotSent
		}
		if _, err := r.place(request(t, "z", Entry1, "1")); err != nil {
			t.Fatal(err)
		}
		third := r.uncertain(request(t, "z", Entry1, "1"))
		if first.ClientOrderID != "zn1-363e73cfc3bdb48eae90e610ef27e5bb" || third.Attempt != 3 ||
			r.order(clientOrderID("z", Entry1, 2)).ClientOrderID != "zn1-7ac9996e27a6c4d160d35ebb87b4359c" {
			t.Fatalf("ids %s attempt %d", first.ClientOrderID, third.Attempt)
		}
		r.ex.lookup = notFound
		r.ex.since = func(string, time.Time) (binancespotdemo.TradePage, error) {
			return binancespotdemo.TradePage{Complete: true}, nil
		}
		r.clock.advance(absentAfter)
		if o, err := r.m.Resolve(ctx, third.ClientOrderID); err != nil || o.State != StateAbsent {
			t.Fatalf("Resolve: %+v %v", o, err)
		}
		r.refusesPlace(request(t, "z", Entry1, "1"), ErrThreeFailures)
		r.accept(request(t, "z", Entry2, "1"))
	})
	t.Run("an accepted order ends the run of failures", func(t *testing.T) {
		r := newRig(t)
		r.filled(request(t, "z", Entry1, "1"), 1)
		r.refused(request(t, "z", Exit, "0.1"))
		r.refused(request(t, "z", Exit, "0.1"))
		r.filled(request(t, "z", Exit, "0.1"), 2)
		for range 3 {
			r.refused(request(t, "z", Exit, "0.1"))
		}
		r.refusesPlace(request(t, "z", Exit, "0.1"), ErrThreeFailures)
	})
	t.Run("zone holds one symbol", func(t *testing.T) {
		r := newRig(t)
		refused := request(t, "z", Entry1, "1")
		refused.Symbol = "ETHUSDT"
		r.refused(refused) // an order that never existed binds nothing
		r.filled(request(t, "z", Entry1, "1"), 1)
		other := request(t, "z", Exit, "1")
		other.Symbol = "ETHUSDT"
		r.refusesPlace(other, ErrZoneSymbol)
	})
	t.Run("invalid request", func(t *testing.T) {
		r := newRig(t)
		good := request(t, "z", Entry1, "1")
		for name, change := range map[string]func(*Request){
			"no zone":           func(q *Request) { q.Zone = "" },
			"long zone":         func(q *Request) { q.Zone = strings.Repeat("é", 61) },
			"zone not UTF-8":    func(q *Request) { q.Zone = "z\xff" },
			"unknown leg":       func(q *Request) { q.Leg = "entry4" },
			"entry that sells":  func(q *Request) { q.Side = binancespotdemo.Sell },
			"exit that buys":    func(q *Request) { q.Leg = Exit },
			"not a USDT pair":   func(q *Request) { q.Symbol = "BTCUSDC" },
			"no base asset":     func(q *Request) { q.Symbol = "USDT" },
			"lower case symbol": func(q *Request) { q.Symbol = "btcUSDT" },
			"zero price":        func(q *Request) { q.Price = binancespotdemo.Decimal{} },
			"zero quantity":     func(q *Request) { q.Quantity = binancespotdemo.Decimal{} },
		} {
			bad := good
			change(&bad)
			t.Log(name)
			r.refusesPlace(bad, ErrInvalidRequest)
		}
		good.Zone = strings.Repeat("é", 60)
		r.accept(good)
	})
}

// fails makes one claim of the request end as state. The line that says so is
// written after the claim line, so that the two have different times.
func (r *rig) fails(request Request, state State) {
	r.t.Helper()
	r.ex.place = func(binancespotdemo.NewOrder) (binancespotdemo.PlaceResult, error) {
		r.clock.advance(time.Second)
		switch state {
		case StateRejected:
			return binancespotdemo.PlaceResult{Outcome: binancespotdemo.Rejected}, nil
		case StateNotSent:
			return binancespotdemo.PlaceResult{}, binancespotdemo.ErrNotSent
		}
		return binancespotdemo.PlaceResult{Cause: errors.New("timeout")}, nil
	}
	o, err := r.place(request)
	if err == nil && state == StateAbsent {
		r.ex.lookup = notFound
		r.ex.since = func(string, time.Time) (binancespotdemo.TradePage, error) {
			return binancespotdemo.TradePage{Complete: true}, nil
		}
		r.clock.advance(absentAfter)
		o, err = r.m.Resolve(ctx, o.ClientOrderID)
	}
	if err != nil || o.State != state {
		r.t.Fatalf("claim: %+v, %v, want %s", o, err, state)
	}
}

// waitsAMinute asserts that the request is refused until 60 seconds after now,
// the time of the leg's latest failure, and leaves the clock there.
func (r *rig) waitsAMinute(request Request, reopen bool) {
	r.t.Helper()
	r.refusesPlace(request, ErrThreeFailures)
	if reopen {
		r.reopen()
	}
	r.clock.advance(59999 * time.Millisecond)
	r.refusesPlace(request, ErrThreeFailures)
	r.clock.advance(time.Millisecond)
}

func TestExitIsClaimedAgainAMinuteAfterItsLatestFailure(t *testing.T) {
	for name, states := range map[string][]State{
		"rejected last": {StateNotSent, StateAbsent, StateRejected},
		"not_sent last": {StateAbsent, StateRejected, StateNotSent},
		"absent last":   {StateRejected, StateNotSent, StateAbsent},
	} {
		for how, reopen := range map[string]bool{"one manager": false, "opened again": true} {
			t.Run(name+", "+how, func(t *testing.T) {
				r := newRig(t)
				r.filled(request(t, "z", Entry1, "1"), 1)
				exit := request(t, "z", Exit, "1")
				for _, state := range states {
					r.fails(exit, state)
				}
				r.waitsAMinute(exit, reopen)
				// The fourth claim is sent, fails and starts another minute.
				r.ex.seen()
				r.fails(exit, states[2])
				if n := r.ex.count("Place"); n != 1 {
					t.Fatalf("%d Place calls for the fourth claim, want 1", n)
				}
				r.waitsAMinute(exit, reopen)
				if fifth := r.accept(exit); fifth.Attempt != 5 {
					t.Fatalf("attempt %d, want 5", fifth.Attempt)
				}
				// The journal with the two later claims opens.
				r.reopen()
			})
		}
	}
}

func TestExitRetryKeepsTheOtherGates(t *testing.T) {
	r := newRig(t)
	r.filled(request(t, "z", Entry1, "1"), 1)
	exit := request(t, "z", Exit, "1")
	for range 3 {
		r.fails(exit, StateRejected)
	}
	// A clock that is before the latest failure refuses.
	r.clock.advance(-time.Hour)
	r.refusesPlace(exit, ErrThreeFailures)
	r.clock.advance(time.Hour + time.Minute)
	r.refusesPlace(request(t, "z", Exit, "1.1"), ErrExceedsHeld)
	other := exit
	other.Symbol = "ETHUSDT"
	r.refusesPlace(other, ErrZoneSymbol)
	r.uncertain(exit)
	r.clock.advance(24 * time.Hour)
	r.refusesPlace(exit, ErrZoneUnresolved)
}

// A sale is at most what the fills prove, so a buy of unknown outcome does not
// hold it up. A sale of unknown outcome does, and so does a buy being sent.
func TestAnUncertainBuyDoesNotRefuseASale(t *testing.T) {
	r := newRig(t)
	r.filled(request(t, "z", Entry1, "1"), 1)
	r.ex.place = func(binancespotdemo.NewOrder) (binancespotdemo.PlaceResult, error) {
		if _, err := r.place(request(t, "z", Exit, "1")); !errors.Is(err, ErrZoneUnresolved) {
			t.Errorf("sale while a buy is being sent: %v", err)
		}
		return binancespotdemo.PlaceResult{Cause: errors.New("timeout")}, nil
	}
	if o, err := r.place(request(t, "z", Entry2, "1")); err != nil || o.State != StateUncertain {
		t.Fatalf("Place: %+v, %v", o, err)
	}
	r.refusesPlace(request(t, "z", Entry3, "1"), ErrZoneUnresolved)
	r.refusesPlace(request(t, "z", Exit, "1.1"), ErrExceedsHeld)
	r.uncertain(request(t, "z", Exit, "0.4"))
	r.refusesPlace(request(t, "z", Exit, "0.4"), ErrZoneUnresolved)
	// The journal with a sale after an unknown buy replays.
	r.reopen()
	r.refusesPlace(request(t, "z", Exit, "0.4"), ErrZoneUnresolved)
}

func TestEntryStaysRefusedAfterThreeFailures(t *testing.T) {
	r := newRig(t)
	entry := request(t, "z", Entry1, "1")
	for _, state := range []State{StateRejected, StateNotSent, StateAbsent} {
		r.fails(entry, state)
	}
	r.clock.advance(24 * time.Hour)
	r.refusesPlace(entry, ErrThreeFailures)
	r.reopen()
	r.refusesPlace(entry, ErrThreeFailures)
}

func TestTwoClaimsAtOnceSendOnce(t *testing.T) {
	r := newRig(t)
	release := make(chan struct{})
	free := sync.OnceFunc(func() { close(release) })
	defer free()
	r.ex.place = func(binancespotdemo.NewOrder) (binancespotdemo.PlaceResult, error) {
		<-release
		return binancespotdemo.PlaceResult{Outcome: binancespotdemo.Accepted, Order: binancespotdemo.Order{OrderID: 1}}, nil
	}
	req := request(t, "z", Entry1, "1")
	results := make(chan error, 2)
	begin := make(chan struct{})
	for range 2 {
		go func() {
			<-begin
			_, err := r.place(req)
			results <- err
		}()
	}
	close(begin)
	// The loser answers while the winner is still inside Place.
	select {
	case err := <-results:
		if !errors.Is(err, ErrZoneUnresolved) {
			t.Fatalf("second claim: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the second claim did not answer while the first order was being sent")
	}
	// A claimed order is not yet anyone's to resolve.
	if _, err := r.m.Resolve(ctx, clientOrderID("z", Entry1, 1)); !errors.Is(err, ErrWrongState) {
		t.Fatalf("Resolve in flight: %v", err)
	}
	free()
	if err := <-results; err != nil {
		t.Fatalf("first claim: %v", err)
	}
	if n := r.ex.count("Place"); n != 1 {
		t.Fatalf("%d Place calls", n)
	}
	wantKinds(t, r.dir, kindClaim, string(StateAccepted))
}

// Acceptance 5.

func TestResolveFound(t *testing.T) {
	r := newRig(t)
	o := r.uncertain(request(t, "z", Entry1, "1"))
	r.ex.seen()
	r.answers(r.view(o, "NEW", "0"))
	got, err := r.m.Resolve(ctx, o.ClientOrderID)
	if err != nil || got.State != StateAccepted || got.ExchangeOrderID != 900 {
		t.Fatalf("Resolve: %+v %v", got, err)
	}
	wantKinds(t, r.dir, kindClaim, string(StateUncertain), string(StateAccepted))
	if calls := r.ex.seen(); !slices.Equal(calls, []string{"Lookup"}) {
		t.Fatalf("calls %v", calls)
	}
}

func TestResolveFoundAndFinal(t *testing.T) {
	r := newRig(t)
	o := r.uncertain(request(t, "z", Entry1, "1"))
	r.ex.seen()
	o.ExchangeOrderID = 900
	r.answers(r.view(o, "FILLED", "1"), r.trade(o, 3, "1"))
	got, err := r.m.Resolve(ctx, o.ClientOrderID)
	if err != nil || got.State != StateDone || len(got.Fills) != 1 || got.Status != "FILLED" {
		t.Fatalf("Resolve: %+v %v", got, err)
	}
	wantKinds(t, r.dir, kindClaim, string(StateUncertain), string(StateAccepted), kindFills, string(StateDone))
	if n := r.ex.count("Place"); n != 0 {
		t.Fatalf("%d Place calls", n)
	}
}

func TestResolveFoundButDifferent(t *testing.T) {
	for name, change := range map[string]func(*binancespotdemo.Order){
		"price":    func(o *binancespotdemo.Order) { o.Price, _ = binancespotdemo.ParseDecimal("101") },
		"quantity": func(o *binancespotdemo.Order) { o.Quantity, _ = binancespotdemo.ParseDecimal("2") },
		"side":     func(o *binancespotdemo.Order) { o.Side = binancespotdemo.Sell },
		"symbol":   func(o *binancespotdemo.Order) { o.Symbol = "ETHUSDT" },
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			o := r.uncertain(request(t, "z", Entry1, "1"))
			view := r.view(o, "NEW", "0")
			change(&view)
			r.answers(view)
			r.unchanged(o.ClientOrderID, ErrMismatch, "Lookup")
		})
	}
}

// unchanged resolves and asserts the error, the calls and that nothing moved.
func (r *rig) unchanged(id string, want error, calls ...string) {
	r.t.Helper()
	before := readFile(r.t, r.dir)
	r.ex.seen()
	o, err := r.m.Resolve(ctx, id)
	if !errors.Is(err, want) || o.State != StateUncertain {
		r.t.Fatalf("Resolve: %+v %v, want uncertain and %v", o, err, want)
	}
	if !bytes.Equal(before, readFile(r.t, r.dir)) {
		r.t.Fatal("Resolve wrote a line")
	}
	if got := r.ex.seen(); !slices.Equal(got, calls) {
		r.t.Fatalf("calls %v, want %v", got, calls)
	}
}

func TestResolveLeavesAnOrderUncertain(t *testing.T) {
	r := newRig(t)
	o := r.uncertain(request(t, "z", Entry1, "1"))
	r.ex.lookup = notFound
	r.clock.advance(absentAfter - time.Nanosecond)
	r.unchanged(o.ClientOrderID, nil, "Lookup")

	r.clock.advance(time.Nanosecond)
	var from time.Time
	r.ex.since = func(symbol string, at time.Time) (binancespotdemo.TradePage, error) {
		from = at
		return binancespotdemo.TradePage{Complete: false}, nil
	}
	r.unchanged(o.ClientOrderID, nil, "Lookup", "TradesSince")
	if !from.Equal(start.Add(-time.Minute)) {
		t.Fatalf("trades read from %v", from)
	}

	broken := errors.New("broken")
	r.ex.since = func(string, time.Time) (binancespotdemo.TradePage, error) { return binancespotdemo.TradePage{}, broken }
	r.unchanged(o.ClientOrderID, broken, "Lookup", "TradesSince")

	stop := &binancespotdemo.Stop{Status: 418}
	r.ex.lookup = func(string, string) (binancespotdemo.Order, error) { return binancespotdemo.Order{}, stop }
	r.unchanged(o.ClientOrderID, stop, "Lookup")
}

func TestResolveReadsTheTradesBeforeSayingAbsent(t *testing.T) {
	for name, c := range map[string]struct {
		leg      Leg
		price    string
		quantity string
		buyer    bool
		at       time.Duration
		absent   bool
	}{
		"at the limit":              {Entry1, "100", "1", true, 0, false},
		"a better price":            {Entry1, "99.99", "1", true, 0, false},
		"a worse price":             {Entry1, "100.01", "1", true, 0, true},
		"a part of it":              {Entry1, "100", "0.3", true, 0, false},
		"more than it":              {Entry1, "100", "1.00000001", true, 0, true},
		"the other side":            {Entry1, "100", "1", false, 0, true},
		"first moment of window":    {Entry1, "100", "1", true, -time.Minute, false},
		"before the window":         {Entry1, "100", "1", true, -time.Minute - time.Millisecond, true},
		"last moment of window":     {Entry1, "100", "1", true, 5 * time.Minute, false},
		"after the window":          {Entry1, "100", "1", true, 5*time.Minute + time.Millisecond, true},
		"sell at the limit":         {Exit, "100", "1", false, 0, false},
		"sell at a better price":    {Exit, "100.01", "1", false, 0, false},
		"sell at a worse price":     {Exit, "99.99", "1", false, 0, true},
		"a buy beside a sell order": {Exit, "100", "1", true, 0, true},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			r.filled(request(t, "z", Entry2, "1"), 1)
			o := r.uncertain(request(t, "z", c.leg, "1"))
			r.ex.lookup = notFound
			r.ex.since = func(string, time.Time) (binancespotdemo.TradePage, error) {
				return binancespotdemo.TradePage{Complete: true, Trades: []binancespotdemo.Trade{{
					Symbol: "BTCUSDT", ID: 9, OrderID: 500, Price: dec(t, c.price), Quantity: dec(t, c.quantity),
					IsBuyer: c.buyer, Time: start.Add(c.at),
				}}}, nil
			}
			r.clock.advance(absentAfter)
			r.ex.seen()
			got, err := r.m.Resolve(ctx, o.ClientOrderID)
			want := StateUncertain
			if c.absent {
				want = StateAbsent
			}
			if err != nil || got.State != want {
				t.Fatalf("Resolve: %s %v, want %s", got.State, err, want)
			}
			if n := r.ex.count("Place"); n != 0 {
				t.Fatalf("%d Place calls", n)
			}
		})
	}
}

func TestResolveIgnoresTradesOfOtherJournalOrders(t *testing.T) {
	for name, finished := range map[string]bool{"accepted": false, "done": true} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			var other Order
			if finished {
				other = r.filled(request(t, "other", Entry1, "1"), 1)
			} else {
				other = r.accept(request(t, "other", Entry1, "1"))
			}
			o := r.uncertain(request(t, "z", Entry1, "1"))
			theirs := r.trade(other, 2, "1")
			r.ex.lookup = notFound
			r.ex.since = func(string, time.Time) (binancespotdemo.TradePage, error) {
				return binancespotdemo.TradePage{Complete: true, Trades: []binancespotdemo.Trade{theirs}}, nil
			}
			r.clock.advance(absentAfter)
			r.ex.seen()
			got, err := r.m.Resolve(ctx, o.ClientOrderID)
			if err != nil || got.State != StateAbsent {
				t.Fatalf("Resolve: %s %v", got.State, err)
			}
			wantKinds := kinds(t, r.dir)
			if wantKinds[len(wantKinds)-1] != string(StateAbsent) || r.ex.count("Place") != 0 {
				t.Fatalf("kinds %v", wantKinds)
			}
			// Absent frees the leg, under a new client order id.
			if next := r.accept(request(t, "z", Entry1, "1")); next.Attempt != 2 || next.ClientOrderID == o.ClientOrderID {
				t.Fatalf("next claim %+v", next)
			}
		})
	}
}

func TestResolveNeedsAnUncertainOrder(t *testing.T) {
	r := newRig(t)
	o := r.accept(request(t, "z", Entry1, "1"))
	r.ex.seen()
	if _, err := r.m.Resolve(ctx, o.ClientOrderID); !errors.Is(err, ErrWrongState) {
		t.Fatalf("Resolve accepted: %v", err)
	}
	if _, err := r.m.Resolve(ctx, "zn1-none"); !errors.Is(err, ErrUnknownOrder) {
		t.Fatalf("Resolve unknown: %v", err)
	}
	if calls := r.ex.seen(); len(calls) != 0 {
		t.Fatalf("calls %v", calls)
	}
}

// Acceptance 6.

func tradeIDs(fills []Fill) []int64 {
	var ids []int64
	for _, f := range fills {
		ids = append(ids, f.TradeID)
	}
	return ids
}

func TestRefreshWritesEachTradeOnce(t *testing.T) {
	r := newRig(t)
	o := r.accept(request(t, "z", Entry1, "1"))

	r.answers(r.view(o, "PARTIALLY_FILLED", "0.4"), r.trade(o, 11, "0.4"))
	got := r.refresh(o.ClientOrderID)
	if got.State != StateAccepted || !slices.Equal(tradeIDs(got.Fills), []int64{11}) || r.held("z") != "0.4" {
		t.Fatalf("partial: %+v", got)
	}
	before := readFile(t, r.dir)
	r.ex.seen()
	r.refresh(o.ClientOrderID)
	if !bytes.Equal(before, readFile(t, r.dir)) {
		t.Fatal("a repeated read wrote a line")
	}
	if calls := r.ex.seen(); !slices.Equal(calls, []string{"Lookup"}) {
		t.Fatalf("calls %v", calls)
	}

	// The page lists the new trades out of order and repeats the old one.
	r.answers(r.view(o, "FILLED", "1"), r.trade(o, 13, "0.5"), r.trade(o, 11, "0.4"), r.trade(o, 12, "0.1"))
	got = r.refresh(o.ClientOrderID)
	if got.State != StateDone || !slices.Equal(tradeIDs(got.Fills), []int64{11, 12, 13}) || r.held("z") != "1" {
		t.Fatalf("rest: %+v", got)
	}
	wantKinds(t, r.dir, kindClaim, string(StateAccepted), kindFills, kindFills, string(StateDone))
	if line := readLines(t, r.dir)[3]; !slices.Equal(tradeIDs(line.Trades), []int64{12, 13}) {
		t.Fatalf("second fills line holds %v", tradeIDs(line.Trades))
	}
	before = readFile(t, r.dir)
	if _, err := r.m.Refresh(ctx, o.ClientOrderID); !errors.Is(err, ErrWrongState) {
		t.Fatalf("Refresh of a done order: %v", err)
	}
	if !bytes.Equal(before, readFile(t, r.dir)) {
		t.Fatal("wrote to a done order")
	}
	r.reopen()
	if again := r.order(o.ClientOrderID); again.State != StateDone || !slices.Equal(tradeIDs(again.Fills), []int64{11, 12, 13}) {
		t.Fatalf("after reopen %+v", again)
	}
}

func TestRefreshRefusesWhatTheTradesDoNotProve(t *testing.T) {
	type answer struct {
		view     binancespotdemo.Order
		trades   []binancespotdemo.Trade
		complete bool
	}
	for name, c := range map[string]struct {
		change func(*rig, Order, *answer)
		want   error
	}{
		"trades add up to less": {func(r *rig, o Order, a *answer) { a.trades[1] = r.trade(o, 22, "0.1") }, ErrUnprovenFills},
		"trades add up to more": {func(r *rig, o Order, a *answer) { a.trades[1] = r.trade(o, 22, "0.3") }, ErrUnprovenFills},
		"no trades yet":         {func(r *rig, o Order, a *answer) { a.trades = nil }, ErrUnprovenFills},
		"journaled trade gone":  {func(r *rig, o Order, a *answer) { a.trades = []binancespotdemo.Trade{r.trade(o, 22, "0.6")} }, ErrUnprovenFills},
		// The journal's fill and the new one add up, but the page does not.
		"page without the journaled trade": {func(r *rig, o Order, a *answer) { a.trades = a.trades[1:] }, ErrUnprovenFills},
		"same trade twice": {func(r *rig, o Order, a *answer) {
			a.trades = []binancespotdemo.Trade{r.trade(o, 21, "0.4"), r.trade(o, 22, "0.1"), r.trade(o, 22, "0.1")}
		}, ErrUnprovenFills},
		"page not complete":              {func(r *rig, o Order, a *answer) { a.complete = false }, ErrUnprovenFills},
		"trade of another order":         {func(r *rig, o Order, a *answer) { a.trades[1].OrderID++ }, ErrUnprovenFills},
		"trade of another symbol":        {func(r *rig, o Order, a *answer) { a.trades[1].Symbol = "ETHUSDT" }, ErrUnprovenFills},
		"trade of the other side":        {func(r *rig, o Order, a *answer) { a.trades[1].IsBuyer = false }, ErrUnprovenFills},
		"trade without commission asset": {func(r *rig, o Order, a *answer) { a.trades[1].CommissionAsset = "" }, ErrUnprovenFills},
		"executed above the order": {func(r *rig, o Order, a *answer) {
			a.view.Executed = dec(r.t, "1.4")
			a.trades[1] = r.trade(o, 22, "1")
		}, ErrUnprovenFills},
		"lower executed":      {func(r *rig, o Order, a *answer) { a.view.Executed = dec(r.t, "0.3") }, ErrExecutedBehind},
		"lower and canceled":  {func(r *rig, o Order, a *answer) { a.view.Executed, a.view.Status = dec(r.t, "0"), "CANCELED" }, ErrExecutedBehind},
		"unknown status":      {func(r *rig, o Order, a *answer) { a.view.Status = "HALTED" }, ErrUnknownStatus},
		"another exchange id": {func(r *rig, o Order, a *answer) { a.view.OrderID++ }, ErrMismatch},
		"another price":       {func(r *rig, o Order, a *answer) { a.view.Price = dec(r.t, "99") }, ErrMismatch},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			o := r.accept(request(t, "z", Entry1, "1"))
			r.answers(r.view(o, "PARTIALLY_FILLED", "0.4"), r.trade(o, 21, "0.4"))
			r.refresh(o.ClientOrderID)

			a := &answer{view: r.view(o, "FILLED", "0.6"), complete: true,
				trades: []binancespotdemo.Trade{r.trade(o, 21, "0.4"), r.trade(o, 22, "0.2")}}
			c.change(r, o, a)
			r.answers(a.view)
			r.ex.byOrder = func(string, int64) (binancespotdemo.TradePage, error) {
				return binancespotdemo.TradePage{Trades: a.trades, Complete: a.complete}, nil
			}
			before := readFile(t, r.dir)
			got, err := r.m.Refresh(ctx, o.ClientOrderID)
			if !errors.Is(err, c.want) {
				t.Fatalf("Refresh: %v, want %v", err, c.want)
			}
			if got.State != StateAccepted || !slices.Equal(tradeIDs(got.Fills), []int64{21}) {
				t.Fatalf("order %+v", got)
			}
			if !bytes.Equal(before, readFile(t, r.dir)) {
				t.Fatal("wrote unproven fills")
			}
		})
	}
}

func TestRefreshFinalStatuses(t *testing.T) {
	for _, status := range []string{"CANCELED", "EXPIRED", "EXPIRED_IN_MATCH", "REJECTED"} {
		t.Run(status, func(t *testing.T) {
			r := newRig(t)
			part := r.accept(request(t, "z", Entry1, "1"))
			r.answers(r.view(part, status, "0.25"), r.trade(part, 31, "0.25"))
			got := r.refresh(part.ClientOrderID)
			if got.State != StateDone || got.Status != status || r.held("z") != "0.25" {
				t.Fatalf("partial %s: %+v", status, got)
			}
			none := r.accept(request(t, "z", Entry2, "1"))
			r.answers(r.view(none, status, "0"))
			r.ex.seen()
			if got := r.refresh(none.ClientOrderID); got.State != StateDone || len(got.Fills) != 0 {
				t.Fatalf("empty %s: %+v", status, got)
			}
			if calls := r.ex.seen(); !slices.Equal(calls, []string{"Lookup"}) {
				t.Fatalf("calls %v", calls)
			}
		})
	}
	for _, status := range []string{"NEW", "PENDING_NEW", "PENDING_CANCEL", "PARTIALLY_FILLED"} {
		t.Run(status, func(t *testing.T) {
			r := newRig(t)
			o := r.accept(request(t, "z", Entry1, "1"))
			r.answers(r.view(o, status, "0"))
			if got := r.refresh(o.ClientOrderID); got.State != StateAccepted {
				t.Fatalf("%s: %+v", status, got)
			}
		})
	}
}

func TestCancel(t *testing.T) {
	notOpen := func(string, string) (binancespotdemo.Order, error) {
		return binancespotdemo.Order{}, fmt.Errorf("%w: -2011", binancespotdemo.ErrNotOpen)
	}
	canceled := func(string, string) (binancespotdemo.Order, error) { return binancespotdemo.Order{}, nil }
	for name, c := range map[string]struct {
		cancel   func(string, string) (binancespotdemo.Order, error)
		status   string
		executed string
		trades   []string
		state    State
		want     error
	}{
		"canceled with a part":   {canceled, "CANCELED", "0.4", []string{"0.4"}, StateDone, nil},
		"not open because full":  {notOpen, "FILLED", "1", []string{"1"}, StateDone, nil},
		"not open yet open":      {notOpen, "NEW", "0", nil, StateAccepted, nil},
		"canceled, trades later": {canceled, "CANCELED", "0.4", nil, StateAccepted, ErrUnprovenFills},
		"not open, trades later": {notOpen, "FILLED", "1", nil, StateAccepted, ErrUnprovenFills},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			o := r.accept(request(t, "z", Entry1, "1"))
			var trades []binancespotdemo.Trade
			for i, q := range c.trades {
				trades = append(trades, r.trade(o, int64(i+1), q))
			}
			r.answers(r.view(o, c.status, c.executed), trades...)
			r.ex.cancel = c.cancel
			r.ex.seen()
			got, err := r.m.Cancel(ctx, o.ClientOrderID)
			if !errors.Is(err, c.want) || got.State != c.state || len(got.Fills) != len(c.trades) {
				t.Fatalf("Cancel: %+v %v, want %s %v", got, err, c.state, c.want)
			}
			if calls := r.ex.seen(); len(calls) < 2 || calls[0] != "Cancel" || calls[1] != "Lookup" {
				t.Fatalf("calls %v", calls)
			}
		})
	}
	t.Run("another cancel error", func(t *testing.T) {
		for _, failure := range []error{errors.New("timeout"), &binancespotdemo.Stop{Status: 429}, binancespotdemo.ErrNotSent} {
			r := newRig(t)
			o := r.accept(request(t, "z", Entry1, "1"))
			r.ex.cancel = func(string, string) (binancespotdemo.Order, error) { return binancespotdemo.Order{}, failure }
			r.ex.seen()
			before := readFile(t, r.dir)
			got, err := r.m.Cancel(ctx, o.ClientOrderID)
			if !errors.Is(err, failure) || got.State != StateAccepted || !bytes.Equal(before, readFile(t, r.dir)) {
				t.Fatalf("Cancel: %+v %v", got, err)
			}
			if calls := r.ex.seen(); !slices.Equal(calls, []string{"Cancel"}) {
				t.Fatalf("calls %v", calls)
			}
		}
	})
	t.Run("needs an accepted order", func(t *testing.T) {
		r := newRig(t)
		o := r.uncertain(request(t, "z", Entry1, "1"))
		r.ex.seen()
		if _, err := r.m.Cancel(ctx, o.ClientOrderID); !errors.Is(err, ErrWrongState) || len(r.ex.seen()) != 0 {
			t.Fatalf("Cancel uncertain: %v", err)
		}
	})
}

// Acceptance 7.

func TestHeldQuantity(t *testing.T) {
	r := newRig(t)
	first := r.accept(request(t, "z", Entry1, "1234567.89012345678"))
	big := r.trade(first, 1, "1234567.89012345678")
	big.Commission, big.CommissionAsset = dec(t, "0.00000000000000001"), "BTC"
	r.answers(r.view(first, "FILLED", "1234567.89012345678"), big)
	r.refresh(first.ClientOrderID)
	if got := r.held("z"); got != "1234567.89012345677999999" {
		t.Fatalf("commission in the base asset: %s", got)
	}

	second := r.accept(request(t, "z", Entry2, "2.5"))
	bnb, usdt := r.trade(second, 2, "0.5"), r.trade(second, 3, "2")
	bnb.Commission, bnb.CommissionAsset = dec(t, "0.1"), "BNB"
	usdt.Commission, usdt.CommissionAsset = dec(t, "3"), "USDT"
	r.answers(r.view(second, "FILLED", "2.5"), bnb, usdt)
	r.refresh(second.ClientOrderID)
	if got := r.held("z"); got != "1234570.39012345677999999" {
		t.Fatalf("commission in BNB and USDT: %s", got)
	}

	exit := r.accept(request(t, "z", Exit, "0.39012345677999999"))
	sold := r.trade(exit, 4, "0.39012345677999999")
	sold.Commission, sold.CommissionAsset = dec(t, "0.04"), "USDT"
	r.answers(r.view(exit, "FILLED", "0.39012345677999999"), sold)
	r.refresh(exit.ClientOrderID)
	if got := r.held("z"); got != "1234570" {
		t.Fatalf("after a sell: %s", got)
	}
	r.reopen()
	if got := r.held("z"); got != "1234570" || r.held("nothing") != "0" {
		t.Fatalf("after reopen: %s", got)
	}
}

// A sell that pays its commission in the base asset can leave less than
// nothing, which Held reports rather than hides.
func TestHeldBelowZero(t *testing.T) {
	r := newRig(t)
	r.filled(request(t, "z", Entry1, "1"), 1)
	exit := r.accept(request(t, "z", Exit, "1"))
	sold := r.trade(exit, 2, "1")
	sold.Commission, sold.CommissionAsset = dec(t, "0.001"), "BTC"
	r.answers(r.view(exit, "FILLED", "1"), sold)
	r.refresh(exit.ClientOrderID)
	if held, err := r.m.Held("z"); !errors.Is(err, ErrNegativeHeld) {
		t.Fatalf("Held: %s %v", held, err)
	}
	r.refusesPlace(request(t, "z", Exit, "0.00000001"), ErrExceedsHeld)
}
