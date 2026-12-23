package zoneplan

import (
	"errors"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/binancespotdemo"
)

// nextNow is an hour into the fixture zone's life.
var nextNow = base.Add(time.Hour)

// entered is a zone of top 105, mid 103, bottom 101 and stop 100.45 whose t1 is
// 110, with a quote of 106 / 106.01, nothing bought and no order.
func entered(change ...func(*Entered)) Entered {
	e := Entered{
		Zone:    testZone("105", "103", "101", "100.45"),
		T1:      dec("110"),
		Quote:   quoteAt("106", "106.01", nextNow),
		Filters: solFilters(),
	}
	for _, c := range change {
		c(&e)
	}
	return e
}

func holding(quantity, average string) func(*Entered) {
	return func(e *Entered) { e.Held, e.AveragePaid = dec(quantity), rat(average) }
}

func bidding(bid, ask string) func(*Entered) {
	return func(e *Entered) { e.Quote.Bid, e.Quote.Ask = dec(bid), dec(ask) }
}

func staleQuote(e *Entered) { e.Quote.ReceivedAt = nextNow.Add(-16 * time.Second) }

func expired(e *Entered) { e.Zone.ExpiresAt = nextNow }

func t1Marked(e *Entered) {
	e.Marks.T1 = &Mark{Reason: ReasonT1, At: base, Bid: dec("110"), T1: dec("110")}
}

func halfMarked(quantity string) func(*Entered) {
	return func(e *Entered) { e.Marks.Half = &Mark{Reason: ReasonHalf, At: base, Quantity: dec(quantity)} }
}

func exitMarked(e *Entered) { e.Marks.Exit = &Mark{Reason: ReasonExpiry, At: base} }

func with(orders ...Order) func(*Entered) {
	return func(e *Entered) { e.Orders = append(e.Orders, orders...) }
}

func openOrder(id string, leg Leg, since time.Duration) Order {
	return Order{ID: id, Leg: leg, State: OrderOpen, OpenedAt: nextNow.Add(-since)}
}

func finalOrder(id string, leg Leg, filled string) Order {
	return Order{ID: id, Leg: leg, State: OrderFinal, Filled: dec(filled)}
}

func neverAccepted(leg Leg, tries int) Order {
	return Order{Leg: leg, State: OrderNeverAccepted, Tries: tries}
}

// boughtAll has all three legs accepted and finished.
var boughtAll = with(finalOrder("b1", Entry1, "4.878"), finalOrder("b2", Entry2, "4.878"), finalOrder("b3", Entry3, "9.756"))

func mark(action Action, reason Reason, bid string) Step {
	return Step{Action: action, Mark: Mark{Reason: reason, At: nextNow, Bid: dec(bid)}}
}

func sell(price, quantity string) Step {
	return Step{Action: StepSell, Price: dec(price), Quantity: dec(quantity)}
}

func finish(unsold string) Step { return Step{Action: StepFinish, Quantity: dec(unsold)} }

var (
	waitStep = Step{Action: StepWait}
	t1Step   = Step{Action: StepMarkT1, Mark: Mark{Reason: ReasonT1, At: nextNow, Bid: dec("110"), T1: dec("110")}}
)

type nextCase struct {
	name string
	e    Entered
	want Step
}

func checkNext(t *testing.T, cases []nextCase) {
	t.Helper()
	for _, c := range cases {
		got, err := Next(c.e, nextNow)
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		if got != c.want {
			t.Errorf("%s: step = %+v, want %+v", c.name, got, c.want)
		}
	}
}

func TestNextRows(t *testing.T) {
	held := holding("4.878", "105")
	checkNext(t, []nextCase{
		{"row 1", entered(with(openOrder("b1", Entry1, time.Minute), Order{ID: "b2", Leg: Entry2, State: OrderUnknown})),
			Step{Action: StepResolve, OrderID: "b2"}},
		{"row 1 before an exit", entered(expired, held, with(Order{ID: "s1", Leg: Exit, State: OrderUnknown})),
			Step{Action: StepResolve, OrderID: "s1"}},

		{"row 2 holding", entered(expired, held), mark(StepMarkExit, ReasonExpiry, "106")},
		{"row 2 holding nothing", entered(expired), mark(StepMarkExit, ReasonUnfilled, "106")},
		{"row 2 without a quote", entered(expired, held, staleQuote), mark(StepMarkExit, ReasonExpiry, "0")},

		{"row 3", entered(held, t1Marked, bidding("104", "104.01")), mark(StepMarkExit, ReasonBreakeven, "104")},
		{"row 3 at the average", entered(held, t1Marked, bidding("105", "105.01")), mark(StepMarkExit, ReasonBreakeven, "105")},

		// 105 + 2 × (110 − 105) = 115.
		{"row 4", entered(held, t1Marked, bidding("115", "115.01")), mark(StepMarkExit, ReasonTarget2, "115")},
		{"row 4 just below", entered(held, t1Marked, halfMarked("0"), boughtAll, bidding("114.99", "115")), waitStep},
		{"row 4 uses the mark's t1", entered(held, t1Marked, func(e *Entered) { e.T1 = binancespotdemo.Decimal{} },
			bidding("115", "115.01")), mark(StepMarkExit, ReasonTarget2, "115")},

		{"row 5 holding", entered(held, bidding("100", "100.01")), mark(StepMarkExit, ReasonStopped, "100")},
		{"row 5 at the stop", entered(held, bidding("100.45", "100.46")), mark(StepMarkExit, ReasonStopped, "100.45")},
		{"row 5 holding nothing", entered(bidding("100", "100.01")), mark(StepMarkExit, ReasonUnfilled, "100")},

		{"row 6", entered(held, bidding("110", "110.01")), t1Step},
		{"row 6 holding nothing", entered(boughtAll, bidding("110", "110.01")), finish("0")},
		{"row 6 without a target", entered(held, boughtAll, bidding("110", "110.01"),
			func(e *Entered) { e.T1 = binancespotdemo.Decimal{} }), waitStep},

		{"row 7 after an exit mark", entered(exitMarked, held, with(finalOrder("b1", Entry1, "4.878"), openOrder("b2", Entry2, 0), openOrder("b3", Entry3, 0))),
			Step{Action: StepCancel, OrderID: "b2"}},
		{"row 7 after the t1 mark", entered(t1Marked, held, with(openOrder("b3", Entry3, time.Hour))),
			Step{Action: StepCancel, OrderID: "b3"}},

		{"row 8", entered(exitMarked, held, with(openOrder("s1", Exit, 5*time.Second))), Step{Action: StepCancel, OrderID: "s1"}},
		{"row 9", entered(exitMarked, held, with(openOrder("s1", Exit, 5*time.Second-time.Nanosecond))), waitStep},

		// 106 × 0.997 = 105.682, down to the tick.
		{"row 10", entered(exitMarked, held, boughtAll), sell("105.68", "4.878")},
		{"row 10 cuts to the step", entered(exitMarked, holding("4.8779", "105"), boughtAll), sell("105.68", "4.877")},
		{"row 10 without a quote", entered(exitMarked, held, boughtAll, staleQuote), waitStep},

		{"row 11 holding nothing", entered(exitMarked, boughtAll), finish("0")},
		{"row 11 below the minimum quantity", entered(exitMarked, holding("0.0005", "105")), finish("0.0005")},
		{"row 11 below the minimum notional", entered(exitMarked, holding("0.04", "105")), finish("0.04")},
		// 0.049 × 105.68 is above 5 USDT and 0.049 × 100.45 is below it.
		{"row 11 decides at the bid with a quote", entered(exitMarked, holding("0.049", "105")), sell("105.68", "0.049")},
		{"row 11 decides at the stop without one", entered(exitMarked, holding("0.049", "105"), staleQuote), finish("0.049")},

		{"row 12", entered(t1Marked, held, boughtAll),
			Step{Action: StepMarkHalf, Mark: Mark{Reason: ReasonHalf, At: nextNow, Bid: dec("106"), Quantity: dec("2.439")}}},
		{"row 12 keeps the exact half", entered(t1Marked, holding("4.877", "105"), boughtAll),
			Step{Action: StepMarkHalf, Mark: Mark{Reason: ReasonHalf, At: nextNow, Bid: dec("106"), Quantity: dec("2.4385")}}},
		// The half of 18 places has 19.
		{"row 12 keeps every place of the half", entered(t1Marked, holding("4.000000000000000001", "105"), boughtAll),
			Step{Action: StepMarkHalf, Mark: Mark{Reason: ReasonHalf, At: nextNow, Bid: dec("106"), Quantity: dec("2.0000000000000000005")}}},
		{"row 12 takes all when the half is too small", entered(t1Marked, holding("0.08", "105"), boughtAll),
			Step{Action: StepMarkHalf, Mark: Mark{Reason: ReasonHalf, At: nextNow, Bid: dec("106"), Quantity: dec("0.08")}}},
		{"row 12 without a quote", entered(t1Marked, held, boughtAll, staleQuote),
			Step{Action: StepMarkHalf, Mark: Mark{Reason: ReasonHalf, At: nextNow, Quantity: dec("2.439")}}},

		{"row 13", entered(t1Marked, halfMarked("2.439"), held, boughtAll), sell("105.68", "2.439")},
		{"row 13 sells the rest", entered(t1Marked, halfMarked("2.439"), holding("3.878", "105"), boughtAll,
			with(finalOrder("s1", Exit, "0.6"), finalOrder("s2", Exit, "0.4"))), sell("105.68", "1.439")},
		{"row 13 sells at most what is held", entered(t1Marked, halfMarked("2.439"), holding("1", "105"), boughtAll), sell("105.68", "1")},
		{"row 13 without a quote", entered(t1Marked, halfMarked("2.439"), held, boughtAll, staleQuote), waitStep},
		{"row 13 rest below a minimum", entered(t1Marked, halfMarked("2.439"), holding("2.478", "105"), boughtAll,
			with(finalOrder("s1", Exit, "2.4"))), waitStep},
		{"row 13 nothing left to sell", entered(t1Marked, halfMarked("4.878"), boughtAll,
			with(finalOrder("s1", Exit, "4.878"))), finish("0")},

		{"row 14 first leg", entered(), Step{Action: StepBuy, Leg: Entry1}},
		{"row 14 next leg", entered(with(openOrder("b1", Entry1, 0))), Step{Action: StepBuy, Leg: Entry2}},
		{"row 14 third leg", entered(with(finalOrder("b1", Entry1, "0"), openOrder("b2", Entry2, 0))), Step{Action: StepBuy, Leg: Entry3}},
		{"row 14 tries again", entered(with(neverAccepted(Entry1, 2))), Step{Action: StepBuy, Leg: Entry1}},
		{"row 14 gives a leg up", entered(with(neverAccepted(Entry1, 3))), Step{Action: StepBuy, Leg: Entry2}},
		{"row 14 counts every entry", entered(with(neverAccepted(Entry1, 1), neverAccepted(Entry1, 2))), Step{Action: StepBuy, Leg: Entry2}},
		{"row 14 never buys an accepted leg again", entered(with(neverAccepted(Entry1, 1), finalOrder("b1", Entry1, "0"),
			openOrder("b2", Entry2, 0), openOrder("b3", Entry3, 0))), waitStep},

		{"row 15 canceled without a fill", entered(with(finalOrder("b1", Entry1, "0"), finalOrder("b2", Entry2, "0"), finalOrder("b3", Entry3, "0"))), finish("0")},
		{"row 15 no leg left", entered(with(neverAccepted(Entry1, 3), neverAccepted(Entry2, 3), neverAccepted(Entry3, 3))), finish("0")},
		{"row 15 after the t1 mark", entered(t1Marked, halfMarked("4.878"), with(finalOrder("b1", Entry1, "4.878"),
			finalOrder("s1", Exit, "4.878"))), finish("0")},

		{"row 16 open buys", entered(with(openOrder("b1", Entry1, 0), openOrder("b2", Entry2, 0), openOrder("b3", Entry3, 0))), waitStep},
		{"row 16 holding", entered(held, boughtAll), waitStep},
		{"row 16 no buy after the t1 mark", entered(t1Marked, halfMarked("0"), held), waitStep},
	})
}

// A stuck buy is skipped by rows 1 and 7 and still counts as outstanding.
func TestNextStuckBuy(t *testing.T) {
	held := holding("4.878", "105")
	stuck := func(o Order) Order { o.Stuck = true; return o }
	unknown := stuck(Order{ID: "u1", Leg: Entry1, State: OrderUnknown})
	open := stuck(openOrder("b1", Entry1, 0))
	checkNext(t, []nextCase{
		{"row 1 skips it", entered(with(unknown, Order{ID: "s1", Leg: Exit, State: OrderUnknown})),
			Step{Action: StepResolve, OrderID: "s1"}},
		{"row 2 with it", entered(expired, held, with(unknown)), mark(StepMarkExit, ReasonExpiry, "106")},
		{"row 3 with it", entered(held, t1Marked, bidding("104", "104.01"), with(unknown)), mark(StepMarkExit, ReasonBreakeven, "104")},
		{"row 5 with it", entered(held, bidding("100", "100.01"), with(unknown)), mark(StepMarkExit, ReasonStopped, "100")},
		{"row 5 holding nothing", entered(bidding("100", "100.01"), with(unknown)), mark(StepMarkExit, ReasonUnfilled, "100")},
		{"row 6 with it", entered(held, bidding("110", "110.01"), with(open)), t1Step},
		{"row 7 skips it", entered(exitMarked, held, with(open, openOrder("b2", Entry2, 0))),
			Step{Action: StepCancel, OrderID: "b2"}},
		{"row 8 with it", entered(exitMarked, held, with(open, openOrder("s1", Exit, 5*time.Second))),
			Step{Action: StepCancel, OrderID: "s1"}},
		{"row 9 with it", entered(exitMarked, held, with(open, openOrder("s1", Exit, 0))), waitStep},
		{"row 10 with an open one", entered(exitMarked, held, with(open)), sell("105.68", "4.878")},
		{"row 10 with an unknown one", entered(exitMarked, held, with(unknown)), sell("105.68", "4.878")},
		{"row 11 holding nothing", entered(exitMarked, with(unknown)), waitStep},
		{"row 11 below a minimum", entered(exitMarked, holding("0.04", "105"), with(open)), waitStep},
		{"row 12 with it", entered(t1Marked, held, with(open)),
			Step{Action: StepMarkHalf, Mark: Mark{Reason: ReasonHalf, At: nextNow, Bid: dec("106"), Quantity: dec("2.439")}}},
		{"row 13 with it", entered(t1Marked, halfMarked("2.439"), held, with(unknown)), sell("105.68", "2.439")},
		{"row 14 buys nothing beside an unknown one", entered(with(unknown)), waitStep},
		{"row 14 buys nothing beside an open one", entered(with(open)), waitStep},
		{"row 15 does not finish", entered(t1Marked, halfMarked("4.878"), with(unknown, finalOrder("s1", Exit, "4.878"))), waitStep},

		{"a sell is never stuck when unknown", entered(exitMarked, held, with(stuck(Order{ID: "s1", Leg: Exit, State: OrderUnknown}))),
			Step{Action: StepResolve, OrderID: "s1"}},
		{"a sell is never stuck when open", entered(exitMarked, held, with(stuck(openOrder("s1", Exit, 5*time.Second)))),
			Step{Action: StepCancel, OrderID: "s1"}},
		{"a sell does not keep a zone as stuck", entered(exitMarked, with(stuck(finalOrder("s1", Exit, "4.878")))), finish("0")},
	})
}

// Both rows of each case hold; the earlier one is the step.
func TestNextEarlierRowWins(t *testing.T) {
	held := holding("4.878", "105")
	// An average above t1 makes a bid both a breakeven and a second target.
	lowTarget := func(e *Entered) { e.Marks.T1 = &Mark{Reason: ReasonT1, At: base, T1: dec("103")} }
	// A t1 below the stop makes a bid both stopped and at the target.
	belowStop := func(e *Entered) { e.T1 = dec("100") }
	checkNext(t, []nextCase{
		{"3 before 4", entered(held, lowTarget, bidding("104", "104.01")), mark(StepMarkExit, ReasonBreakeven, "104")},
		{"5 before 6", entered(held, belowStop, bidding("100.2", "100.21")), mark(StepMarkExit, ReasonStopped, "100.2")},
		{"2 before 3", entered(expired, held, t1Marked, bidding("104", "104.01")), mark(StepMarkExit, ReasonExpiry, "104")},
		{"2 before 4", entered(expired, held, t1Marked, bidding("115", "115.01")), mark(StepMarkExit, ReasonExpiry, "115")},
		{"2 before 5", entered(expired, held, bidding("100", "100.01")), mark(StepMarkExit, ReasonExpiry, "100")},
		{"2 before 6", entered(expired, held, bidding("110", "110.01")), mark(StepMarkExit, ReasonExpiry, "110")},
	})
}

// A stale or missing quote produces no mark of rows 3 to 6 and no sell.
func TestNextUnusableQuote(t *testing.T) {
	held := holding("4.878", "105")
	setups := map[string]Entered{
		"row 3":  entered(held, t1Marked, boughtAll, bidding("104", "104.01")),
		"row 4":  entered(held, t1Marked, boughtAll, bidding("115", "115.01")),
		"row 5":  entered(held, boughtAll, bidding("100", "100.01")),
		"row 5b": entered(bidding("100", "100.01")),
		"row 6":  entered(held, boughtAll, bidding("110", "110.01")),
		"row 10": entered(exitMarked, held, boughtAll),
		"row 13": entered(t1Marked, halfMarked("2.439"), held, boughtAll),
	}
	quotes := map[string]func(*Quote){
		"stale":   func(q *Quote) { q.ReceivedAt = nextNow.Add(-15*time.Second - time.Nanosecond) },
		"future":  func(q *Quote) { q.ReceivedAt = nextNow.Add(time.Nanosecond) },
		"missing": func(q *Quote) { *q = Quote{} },
		"no bid":  func(q *Quote) { q.Bid = dec("0") },
		"crossed": func(q *Quote) { q.Bid = dec("200") },
	}
	for setup, e := range setups {
		for name, spoil := range quotes {
			in := e
			spoil(&in.Quote)
			got, err := Next(in, nextNow)
			if err != nil {
				t.Fatalf("%s, %s quote: %v", setup, name, err)
			}
			switch got.Action {
			case StepSell, StepMarkExit, StepMarkT1:
				t.Errorf("%s, %s quote: step = %+v", setup, name, got)
			}
		}
	}
}

func TestNextErrors(t *testing.T) {
	held := holding("4.878", "105")
	for name, e := range map[string]Entered{
		"invalid zone":               entered(func(e *Entered) { e.Zone.Stop = e.Zone.Bottom }),
		"unknown leg":                entered(with(Order{ID: "x", Leg: "entry4", State: OrderOpen})),
		"unknown state":              entered(with(Order{ID: "x", Leg: Entry1, State: "claimed"})),
		"held without an average":    entered(held, func(e *Entered) { e.AveragePaid = nil }),
		"filters of another symbol":  entered(exitMarked, held, func(e *Entered) { e.Filters.Symbol = "BTCUSDT" }),
		"no filters":                 entered(exitMarked, held, func(e *Entered) { e.Filters = binancespotdemo.Filters{} }),
		"above the maximum notional": entered(exitMarked, held, func(e *Entered) { e.Filters.MaxNotional = dec("100") }),
		"above the maximum quantity": entered(exitMarked, held, func(e *Entered) { e.Filters.MaxQuantity = dec("1") }),
		"below the minimum price":    entered(exitMarked, held, func(e *Entered) { e.Filters.MinPrice = dec("200") }),
		"the half is refused":        entered(t1Marked, held, func(e *Entered) { e.Filters.MaxNotional = dec("100") }),
		"the rest is refused":        entered(t1Marked, halfMarked("2.439"), held, func(e *Entered) { e.Filters.MaxNotional = dec("100") }),
	} {
		got, err := Next(e, nextNow)
		if err == nil {
			t.Errorf("%s: step = %+v, want an error", name, got)
		}
	}
	_, err := Next(entered(func(e *Entered) { e.Zone.Stop = dec("0") }), nextNow)
	if !errors.Is(err, ErrInvalidZone) {
		t.Errorf("error = %v, want ErrInvalidZone", err)
	}
}
