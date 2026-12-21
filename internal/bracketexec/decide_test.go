package bracketexec

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/mgh3326/fillwire/internal/bracketjournal"
	"github.com/mgh3326/fillwire/internal/bracketplan"
	"github.com/mgh3326/fillwire/internal/kisread"
)

func at(clock string) time.Time {
	parsed, err := time.Parse(time.RFC3339, "2026-12-21T"+clock+"+09:00")
	if err != nil {
		panic(err)
	}
	return parsed
}

func wirePlan() bracketplan.Plan {
	return bracketplan.Plan{ID: "6f8656e0-9960-4541-a719-d3696f5994bf", Version: 1, CreatedAt: "2026-12-21T00:00:00Z",
		CreatedBy: "pickle", State: "approved", Account: "kis_mock", Market: "kr", Venue: "KRX", Symbol: "005930",
		Side: "buy", Quantity: "10", Entry: bracketplan.Entry{Type: "limit", Price: "71000", Trigger: "ask_at_or_below"},
		StopPrice: "69000", TargetPrice: "75000", ValidUntil: "2026-12-23T06:00:00Z"}
}

func testPlan(t *testing.T, change func(*bracketplan.Plan)) Plan {
	t.Helper()
	wire := wirePlan()
	if change != nil {
		change(&wire)
	}
	plan, err := ParsePlan(wire)
	if err != nil {
		t.Fatal(err)
	}
	return plan
}

var decisionNoon = at("12:00:00")

func input(quote *kisread.Orderbook) Input {
	return Input{Now: decisionNoon, Session: Session{Open: at("09:00:00"), Close: at("15:30:00")}, Quote: quote, AutoStop: true}
}

func quote(bid, ask int64) *kisread.Orderbook {
	return &kisread.Orderbook{Bid: bid, Ask: ask, At: decisionNoon.Add(-time.Second)}
}

type orderOption func(*Order)

func order(leg bracketjournal.Leg, seq int64, status bracketjournal.OutcomeKind, qty, filled, price int64, options ...orderOption) Order {
	o := Order{Claim: uuid.New(), Leg: leg, Seq: seq, Symbol: "005930", Side: "sell", Qty: qty, Price: price,
		ClaimedAt: decisionNoon.Add(-time.Minute), Status: status, BrokerID: "0000000001", Filled: filled}
	if leg == bracketjournal.Entry {
		o.Side = "buy"
	}
	for _, option := range options {
		option(&o)
	}
	return o
}

func yesterday(o *Order) { o.ClaimedAt = o.ClaimedAt.AddDate(0, 0, -1) }
func cancelOf(target Order) orderOption {
	return func(o *Order) { o.CancelOf = target.Claim }
}

// want is the comparable part of an action.
type want struct {
	kind  ActionKind
	leg   bracketjournal.Leg // for a cancel, the leg of the order it closes
	seq   int64
	side  string
	qty   int64
	price int64
	event Reason
}

func check(t *testing.T, e Episode, in Input, expected ...want) {
	t.Helper()
	var got []want
	decision := Decide(e, in)
	for _, a := range decision.Actions {
		w := want{kind: a.Kind, leg: a.Leg, seq: a.Seq, side: a.Side, qty: a.Qty, price: a.Price, event: a.Event}
		if a.Kind == CancelOrder {
			w.leg = a.Target.Leg
		}
		got = append(got, w)
	}
	if !slices.Equal(got, expected) {
		t.Fatalf("actions = %+v, want %+v (%s)", got, expected, decision.Reason)
	}
}

const (
	entry     = bracketjournal.Entry
	target    = bracketjournal.Target
	stop      = bracketjournal.Stop
	cancelLeg = bracketjournal.Cancel

	accepted  = bracketjournal.Accepted
	partial   = bracketjournal.Partial
	filled    = bracketjournal.Filled
	cancelled = bracketjournal.Cancelled
	expired   = bracketjournal.Expired
	rejected  = bracketjournal.Rejected
	uncertain = bracketjournal.Uncertain
)

var buy = want{kind: Place, leg: entry, side: "buy", qty: 10, price: 71000}

func TestDecideArmed(t *testing.T) {
	for _, tc := range []struct {
		name   string
		plan   func(*bracketplan.Plan)
		input  func(*Input)
		quote  *kisread.Orderbook
		expect []want
	}{
		{name: "trigger none waits without a book", plan: func(p *bracketplan.Plan) { p.Entry.Trigger = "none" }},
		{name: "trigger none waits for the open", plan: func(p *bracketplan.Plan) { p.Entry.Trigger = "none" },
			input: func(in *Input) { in.Now = at("08:59:59") }},
		{name: "trigger none sends at the open", plan: func(p *bracketplan.Plan) { p.Entry.Trigger = "none" },
			input: func(in *Input) {
				in.Now = at("09:00:00")
				in.Quote = &kisread.Orderbook{Bid: 70900, Ask: 71000, At: in.Now}
			}, expect: []want{buy}},
		{name: "closed day", plan: func(p *bracketplan.Plan) { p.Entry.Trigger = "none" }, input: func(in *Input) { in.Session = Session{} }},
		{name: "ask at entry", quote: quote(70900, 71000), expect: []want{buy}},
		{name: "ask below entry never lowers or raises the limit", quote: quote(70000, 70100), expect: []want{buy}},
		{name: "ask above entry", quote: quote(71000, 71100)},
		{name: "off-tick entry rounds down", plan: func(p *bracketplan.Plan) { p.Entry.Price = "71099.5" }, quote: quote(70900, 71000), expect: []want{buy}},
		{name: "no book"},
		{name: "no ask quantity", quote: quote(70900, 0)},
		{name: "bid already at the stop", quote: quote(69000, 69100)},
		{name: "book exactly 5 seconds old", quote: &kisread.Orderbook{Bid: 70900, Ask: 71000, At: decisionNoon.Add(-5 * time.Second)}, expect: []want{buy}},
		{name: "stale book", quote: &kisread.Orderbook{Bid: 70900, Ask: 71000, At: decisionNoon.Add(-5*time.Second - time.Millisecond)}},
		{name: "book from the future", quote: &kisread.Orderbook{Bid: 70900, Ask: 71000, At: decisionNoon.Add(3 * time.Second)}},
		{name: "book from before the open", quote: &kisread.Orderbook{Bid: 70900, Ask: 71000, At: at("08:59:59")}, input: func(in *Input) { in.Now = at("09:00:01") }},
		{name: "after the close", quote: &kisread.Orderbook{Bid: 70900, Ask: 71000, At: at("15:29:59")}, input: func(in *Input) { in.Now = at("15:30:00") }},
		{name: "expired plan", plan: func(p *bracketplan.Plan) { p.ValidUntil = "2026-12-21T03:00:00Z" }, quote: quote(70900, 71000)},
		{name: "blocked plan", quote: quote(70900, 71000), input: func(in *Input) { in.EntryBlock = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := input(tc.quote)
			if tc.input != nil {
				tc.input(&in)
			}
			check(t, Episode{Plan: testPlan(t, tc.plan)}, in, tc.expect...)
		})
	}
}

func TestDecideEntryAfterClaim(t *testing.T) {
	cancelEntry := want{kind: CancelOrder, leg: entry}
	expiredPlan := func(p *bracketplan.Plan) { p.ValidUntil = "2026-12-21T03:00:00Z" }
	for _, tc := range []struct {
		name   string
		plan   func(*bracketplan.Plan)
		orders []Order
		block  string
		expect []want
	}{
		{name: "duplicate trigger sends nothing", orders: []Order{order(entry, 0, accepted, 10, 0, 71000)}},
		{name: "refused entry is not sent again", orders: []Order{order(entry, 0, rejected, 10, 0, 71000)}},
		{name: "unfilled expired entry is not sent again", orders: []Order{order(entry, 0, expired, 10, 0, 71000, yesterday)}},
		{name: "claim without an answer blocks", orders: []Order{order(entry, 0, "", 10, 0, 71000)}, block: "cancelled"},
		{name: "uncertain entry blocks", orders: []Order{order(entry, 0, uncertain, 10, 0, 71000)}, block: "cancelled"},
		{name: "expiry cancels a working entry", plan: expiredPlan, orders: []Order{order(entry, 0, accepted, 10, 0, 71000)}, expect: []want{cancelEntry}},
		{name: "cancelled plan cancels a working entry", block: "cancelled", orders: []Order{order(entry, 0, partial, 10, 3, 71000)}, expect: []want{cancelEntry}},
		{name: "newer version cancels a working entry", block: "superseded", orders: []Order{order(entry, 0, accepted, 10, 0, 71000)}, expect: []want{cancelEntry}},
		{name: "yesterday's DAY entry waits for a readback", block: "cancelled", orders: []Order{order(entry, 0, accepted, 10, 0, 71000, yesterday)}},
		{name: "expiry keeps the target", plan: expiredPlan, orders: []Order{order(entry, 0, filled, 10, 10, 71000), order(target, 0, accepted, 10, 0, 75000)}},
		{name: "cancelled plan keeps the target", block: "cancelled", orders: []Order{order(entry, 0, filled, 10, 10, 71000), order(target, 0, accepted, 10, 0, 75000)}},
		{name: "cancelled plan still places the target", block: "cancelled", orders: []Order{order(entry, 0, cancelled, 10, 4, 71000)},
			expect: []want{{kind: Place, leg: target, side: "sell", qty: 4, price: 75000}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := input(quote(70900, 71000))
			in.EntryBlock = tc.block != ""
			check(t, Episode{Plan: testPlan(t, tc.plan), Orders: tc.orders}, in, tc.expect...)
		})
	}

	t.Run("one open cancel at a time, three refusals at most", func(t *testing.T) {
		working := order(entry, 0, accepted, 10, 0, 71000)
		e := Episode{Plan: testPlan(t, expiredPlan), Orders: []Order{working}}
		for seq := range int64(MaxCancels) {
			check(t, e, input(nil), want{kind: CancelOrder, leg: entry, seq: seq})
			open := e
			open.Orders = append(slices.Clone(e.Orders), order(cancelLeg, seq, accepted, 10, 0, 71000, cancelOf(working)))
			check(t, open, input(nil))
			open.Orders[len(open.Orders)-1].Status = uncertain
			check(t, open, input(nil))
			e.Orders = append(e.Orders, order(cancelLeg, seq, rejected, 10, 0, 71000, cancelOf(working)))
		}
		check(t, e, input(nil))
	})
}

func TestDecideTarget(t *testing.T) {
	sell := func(seq, qty int64) want {
		return want{kind: Place, leg: target, seq: seq, side: "sell", qty: qty, price: 75000}
	}
	entryDone := order(entry, 0, filled, 10, 10, 71000, yesterday)
	for _, tc := range []struct {
		name   string
		plan   func(*bracketplan.Plan)
		orders []Order
		expect []want
	}{
		{name: "waits while the entry is partly filled and working", orders: []Order{order(entry, 0, partial, 10, 4, 71000)}},
		{name: "filled entry", orders: []Order{order(entry, 0, filled, 10, 10, 71000)}, expect: []want{sell(0, 10)}},
		{name: "partial fill then expired", orders: []Order{order(entry, 0, expired, 10, 4, 71000, yesterday)}, expect: []want{sell(0, 4)}},
		{name: "off-tick target rounds up", plan: func(p *bracketplan.Plan) { p.TargetPrice = "74900.5" },
			orders: []Order{order(entry, 0, filled, 10, 10, 71000)}, expect: []want{sell(0, 10)}},
		{name: "expired target gets a new leg next session", orders: []Order{entryDone, order(target, 0, expired, 10, 3, 75000, yesterday)}, expect: []want{sell(1, 7)}},
		{name: "refused target waits for the next session", orders: []Order{entryDone, order(target, 0, rejected, 10, 0, 75000)}},
		{name: "filled target ends the plan", orders: []Order{entryDone, order(target, 0, filled, 10, 10, 75000)}},
		{name: "uncertain target blocks", orders: []Order{entryDone, order(target, 0, uncertain, 10, 0, 75000, yesterday)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			check(t, Episode{Plan: testPlan(t, tc.plan), Orders: tc.orders}, input(quote(72000, 72100)), tc.expect...)
		})
	}
}

func TestDecideStop(t *testing.T) {
	latch := want{kind: RecordEvent, event: StopLatched}
	sell := func(seq, qty, price int64) want {
		return want{kind: Place, leg: stop, seq: seq, side: "sell", qty: qty, price: price}
	}
	closeOrder := func(leg bracketjournal.Leg, seq int64) want { return want{kind: CancelOrder, leg: leg, seq: seq} }
	held := order(entry, 0, filled, 10, 10, 71000)
	working := order(target, 0, accepted, 10, 0, 75000)
	gone := order(target, 0, cancelled, 10, 4, 75000)
	restingStop := order(stop, 0, accepted, 6, 0, 69000)
	for _, tc := range []struct {
		name    string
		orders  []Order
		latched bool
		quote   *kisread.Orderbook
		input   func(*Input)
		expect  []want
	}{
		{name: "bid above the stop", orders: []Order{held, working}, quote: quote(69100, 69200)},
		{name: "no proven fill, no watch", orders: []Order{order(entry, 0, accepted, 10, 0, 71000)}, quote: quote(68000, 68100)},
		{name: "trigger latches and cancels the target first", orders: []Order{held, working}, quote: quote(69000, 69100), expect: []want{latch, closeOrder(target, 0)}},
		{name: "partial entry latches and cancels the entry first", orders: []Order{order(entry, 0, partial, 10, 4, 71000)}, quote: quote(68900, 69000), expect: []want{latch, closeOrder(entry, 0)}},
		{name: "partial entry sells only the proven quantity", latched: true, orders: []Order{order(entry, 0, cancelled, 10, 4, 71000)}, quote: quote(68900, 69000), expect: []want{sell(0, 4, 68900)}},
		{name: "cancel not confirmed yet", latched: true, orders: []Order{held, working, order(cancelLeg, 0, accepted, 10, 0, 75000, cancelOf(working))}, quote: quote(68900, 69000)},
		{name: "remainder after target fills, at the bid", latched: true, orders: []Order{held, gone}, quote: quote(68950, 69000), expect: []want{sell(0, 6, 68900)}},
		{name: "recovered bid stays latched and sells at the stop", latched: true, orders: []Order{held, gone}, quote: quote(70000, 70100), expect: []want{sell(0, 6, 69000)}},
		{name: "stale book never prices a stop", latched: true, orders: []Order{held, gone}, quote: &kisread.Orderbook{Bid: 68900, Ask: 69000, At: decisionNoon.Add(-6 * time.Second)}},
		{name: "stale book never latches", orders: []Order{held, working}, quote: &kisread.Orderbook{Bid: 68900, Ask: 69000, At: decisionNoon.Add(-6 * time.Second)}},
		{name: "unfilled leg below the market is cancelled first", latched: true, orders: []Order{held, gone, restingStop}, quote: quote(68500, 68600), expect: []want{closeOrder(stop, 0)}},
		{name: "marketable leg is left to fill", latched: true, orders: []Order{held, gone, restingStop}, quote: quote(69000, 69100)},
		{name: "next leg needs a newer book", latched: true, orders: []Order{held, gone, order(stop, 0, cancelled, 6, 2, 69000, func(o *Order) { o.ClaimedAt = decisionNoon })}, quote: quote(68500, 68600)},
		{name: "next leg sells the new remainder", latched: true, orders: []Order{held, gone, order(stop, 0, cancelled, 6, 2, 69000)}, quote: quote(68500, 68600), expect: []want{sell(1, 4, 68500)}},
		{name: "third leg keeps resting", latched: true, orders: []Order{held, gone, order(stop, 0, cancelled, 6, 0, 69000), order(stop, 1, cancelled, 6, 0, 68900), order(stop, 2, accepted, 6, 0, 68800)}, quote: quote(68000, 68100)},
		{name: "three legs at most", latched: true, orders: []Order{held, gone, order(stop, 0, cancelled, 6, 0, 69000), order(stop, 1, cancelled, 6, 0, 68900), order(stop, 2, expired, 6, 0, 68800, yesterday)}, quote: quote(68000, 68100)},
		{name: "an unsent claim does not spend a stop leg", latched: true, orders: []Order{held, gone, order(stop, 0, cancelled, 6, 0, 69000), order(stop, 1, cancelled, 6, 0, 68900), order(stop, 2, rejected, 6, 0, 68800, func(o *Order) { o.Unsent = true })}, quote: quote(68000, 68100), expect: []want{sell(3, 6, 68000)}},
		{name: "uncertain stop is never followed", latched: true, orders: []Order{held, gone, order(stop, 0, uncertain, 6, 0, 69000)}, quote: quote(68000, 68100)},
		{name: "trigger is recorded while an order is unresolved", orders: []Order{held, order(target, 0, uncertain, 10, 0, 75000)}, quote: quote(69000, 69100), expect: []want{latch}},
		{name: "sold out", latched: true, orders: []Order{held, gone, order(stop, 0, filled, 6, 6, 69000)}, quote: quote(68000, 68100)},
		{name: "auto_stop off records and sends nothing", orders: []Order{held, working}, quote: quote(68000, 68100),
			input: func(in *Input) { in.AutoStop = false }, expect: []want{{kind: RecordEvent, event: StopManual}}},
		{name: "auto_stop turned off after a latch sends nothing", latched: true, orders: []Order{held, gone}, quote: quote(70000, 70100),
			input: func(in *Input) { in.AutoStop = false }},
		{name: "outside the session nothing is sent", latched: true, orders: []Order{held, working}, input: func(in *Input) { in.Now = at("15:30:00") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := input(tc.quote)
			if tc.input != nil {
				tc.input(&in)
			}
			check(t, Episode{Plan: testPlan(t, nil), Orders: tc.orders, Latched: tc.latched}, in, tc.expect...)
		})
	}

	t.Run("manual trigger is recorded once", func(t *testing.T) {
		in := input(quote(68000, 68100))
		in.AutoStop = false
		check(t, Episode{Plan: testPlan(t, nil), Orders: []Order{held, working}, ManualStop: true}, in)
	})
}

func TestParsePlanRefusesPricesThatCollapseOnATick(t *testing.T) {
	wire := wirePlan()
	wire.StopPrice, wire.Entry.Price = "71000", "71050"
	if _, err := ParsePlan(wire); err == nil {
		t.Fatal("entry rounded down onto the stop was accepted")
	}
	wire = wirePlan()
	wire.TargetPrice = "99999999999999999999"
	if _, err := ParsePlan(wire); err == nil {
		t.Fatal("price outside the integer range was accepted")
	}
}

func TestClosedDecisionReasons(t *testing.T) {
	held := order(entry, 0, filled, 10, 10, 71000)
	restingTarget := order(target, 0, accepted, 10, 0, 75000)
	restingStop := order(stop, 0, accepted, 10, 0, 69000)
	oldStop := order(stop, 0, cancelled, 10, 0, 69000, func(o *Order) { o.ClaimedAt = decisionNoon })
	exit := func(orders ...Order) func(*Episode, *Input) {
		return func(e *Episode, _ *Input) { e.Orders = orders }
	}
	bookErr := func(err error) func(*Episode, *Input) {
		return func(_ *Episode, in *Input) { in.QuoteErr = err }
	}
	latched := func(orders ...Order) func(*Episode, *Input) {
		return func(e *Episode, _ *Input) { e.Orders, e.Latched = orders, true }
	}
	for _, tc := range []struct {
		want Reason
		edit func(*Episode, *Input)
	}{
		{EntryReady, func(e *Episode, _ *Input) { e.Plan.Trigger = "none" }},
		{EntryExpired, func(e *Episode, in *Input) { e.Plan.ValidUntil = in.Now }},
		{ExpirySkew, func(e *Episode, in *Input) { e.Plan.ValidUntil = in.Now.Add(kisread.BookClockSkew) }},
		{EntryBlocked, func(_ *Episode, in *Input) { in.EntryBlock = true }},
		{EntryWorking, exit(order(entry, 0, accepted, 10, 0, 71000))},
		{SessionClosed, func(_ *Episode, in *Input) { in.Session = Session{} }},
		{UnknownTrigger, func(e *Episode, _ *Input) { e.Plan.Trigger = "other" }},
		{QuoteReadFailed, bookErr(errors.New("upstream"))},
		{NoQuote, func(_ *Episode, in *Input) { in.Quote = nil }},
		{NoBookTime, bookErr(kisread.ErrBookTime)},
		{QuoteAhead, func(_ *Episode, in *Input) { in.Quote.At = in.Now.Add(time.Nanosecond) }},
		{QuoteStale, func(_ *Episode, in *Input) { in.Quote.At = in.Now.Add(-QuoteMaxAge - time.Nanosecond) }},
		{QuoteOtherSession, func(_ *Episode, in *Input) { in.Session.Open = in.Now }},
		{MissingAsk, bookErr(kisread.ErrBookNoAsk)},
		{MissingBid, bookErr(kisread.ErrBookNoBid)},
		{InvalidLevel, bookErr(kisread.ErrBookLevel)},
		{CrossedBook, bookErr(kisread.ErrBookCrossed)},
		{AskAboveLimit, func(_ *Episode, in *Input) { in.Quote.Ask = 71100 }},
		{BidAtStop, func(_ *Episode, in *Input) { in.Quote.Bid = 69000 }},
		{OrderUnresolved, exit(order(entry, 0, uncertain, 10, 0, 71000))},
		{CancelPending, func(e *Episode, in *Input) {
			e.Orders = []Order{order(entry, 0, accepted, 10, 0, 71000)}
			in.EntryBlock = true
		}},
		{CancelLimit, func(e *Episode, in *Input) {
			working := order(entry, 0, accepted, 10, 0, 71000)
			e.Orders = []Order{working}
			for seq := range int64(MaxCancels) {
				e.Orders = append(e.Orders, order(cancelLeg, seq, rejected, 10, 0, 71000, cancelOf(working)))
			}
			in.EntryBlock = true
		}},
		{NoPosition, exit(order(entry, 0, rejected, 10, 0, 71000))},
		{TargetReady, exit(held)},
		{TargetWorking, exit(held, restingTarget)},
		{TargetNextSession, exit(held, order(target, 0, rejected, 10, 0, 75000))},
		{StopReady, func(e *Episode, in *Input) { e.Orders = []Order{held}; in.Quote.Bid = 69000 }},
		{StopManual, func(e *Episode, in *Input) { e.Orders = []Order{held}; in.Quote.Bid = 69000; in.AutoStop = false }},
		{StopDisabled, func(e *Episode, in *Input) { latched(held)(e, in); in.AutoStop = false }},
		{StopWorking, latched(held, restingStop)},
		{StopLimit, latched(held, oldStop, oldStop, oldStop)},
		{StopNeedsNewQuote, latched(held, oldStop)},
	} {
		t.Run(string(tc.want), func(t *testing.T) {
			e, in := Episode{Plan: testPlan(t, nil)}, input(quote(70900, 71000))
			tc.edit(&e, &in)
			if got := Decide(e, in); got.Reason != tc.want {
				t.Fatalf("decision reason %q, want %q", got.Reason, tc.want)
			}
		})
	}
	t.Run(string(StopLatched), func(t *testing.T) {
		e := Episode{Plan: testPlan(t, nil), Orders: []Order{held, restingTarget}}
		got := Decide(e, input(quote(69000, 69100)))
		if len(got.Actions) == 0 || got.Actions[0].Event != StopLatched {
			t.Fatalf("stop signal missing: %+v", got)
		}
	})
}
