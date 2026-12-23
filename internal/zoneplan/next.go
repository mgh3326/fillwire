package zoneplan

import (
	"errors"
	"fmt"
	"math/big"
	"slices"
	"time"

	"github.com/mgh3326/fillwire/internal/binancespotdemo"
)

// OrderState is where one order stands, as far as Next needs to know.
type OrderState string

// The order states.
const (
	// OrderNeverAccepted: the exchange never took it. Tries says how often it
	// was tried.
	OrderNeverAccepted OrderState = "never_accepted"
	// OrderUnknown: it may or may not exist.
	OrderUnknown OrderState = "unknown"
	OrderOpen    OrderState = "open"
	// OrderFinal: it was accepted and can no longer fill.
	OrderFinal OrderState = "final"
)

// Order is what the caller knows of one order of the zone.
type Order struct {
	ID       string // names the order in a resolve or cancel step
	Leg      Leg
	State    OrderState
	Tries    int                     // never accepted: how often it was tried
	OpenedAt time.Time               // open: since when
	Filled   binancespotdemo.Decimal // what its fills add up to
	Stuck    bool                    // its resolve or cancel failed; read for a buy only
}

// Reason is why a mark was made.
type Reason string

// The reasons. An exit mark has one of the first five.
const (
	ReasonExpiry    Reason = "expiry"
	ReasonUnfilled  Reason = "unfilled"
	ReasonBreakeven Reason = "breakeven"
	ReasonTarget2   Reason = "target2"
	ReasonStopped   Reason = "stopped"
	ReasonT1        Reason = "t1"
	ReasonHalf      Reason = "half"
)

// Mark is one fact about an entered zone. The caller stores it once and never
// removes or replaces it.
type Mark struct {
	Reason   Reason                  `json:"reason"`
	At       time.Time               `json:"at"`
	Bid      binancespotdemo.Decimal `json:"bid"`      // zero without a usable quote
	Quantity binancespotdemo.Decimal `json:"quantity"` // the half mark's
	T1       binancespotdemo.Decimal `json:"t1"`       // the t1 mark's: the target it reached
}

// Marks are the marks stored so far; nil is none.
type Marks struct {
	T1   *Mark
	Half *Mark
	Exit *Mark
}

// Action is what a step does.
type Action string

// The actions.
const (
	StepResolve  Action = "resolve"
	StepMarkExit Action = "mark_exit"
	StepMarkT1   Action = "mark_t1"
	StepMarkHalf Action = "mark_half"
	StepCancel   Action = "cancel"
	StepBuy      Action = "buy"
	StepSell     Action = "sell"
	StepWait     Action = "wait"
	StepFinish   Action = "finish"
)

// Step is the one thing to do next.
type Step struct {
	Action   Action
	OrderID  string                  // resolve and cancel
	Leg      Leg                     // buy: send the admitted Buy of this leg
	Price    binancespotdemo.Decimal // sell
	Quantity binancespotdemo.Decimal // sell; finish: what is left unsold
	Mark     Mark                    // the mark actions: what to store
}

// Entered is what the caller knows of a zone it admitted.
type Entered struct {
	Zone        Zone
	T1          binancespotdemo.Decimal // Target.T1
	Marks       Marks
	Orders      []Order
	Held        binancespotdemo.Decimal // from the zone's own fills
	AveragePaid *big.Rat                // Result.AverageBuy; nil before any fill
	Quote       Quote
	Filters     binancespotdemo.Filters
}

const (
	sellLife = 5 * time.Second
	maxTries = 3
)

// Next returns the single next step of an entered zone: the first row of the
// table in the package comment that applies. It returns an error for facts that
// are not valid, and for a sale that Filters.Fit refuses for another reason
// than a minimum quantity or a minimum notional.
func Next(e Entered, now time.Time) (Step, error) {
	if err := e.check(); err != nil {
		return Step{}, err
	}
	wait := Step{Action: StepWait}
	cancel := func(o Order) (Step, error) { return Step{Action: StepCancel, OrderID: o.ID}, nil }
	openBuy := func(o Order) bool { return o.Leg != Exit && o.State == OrderOpen }
	openSell := func(o Order) bool { return o.Leg == Exit && o.State == OrderOpen }
	// A sell is never stuck: a second sale could sell twice.
	stuckBuy := func(o Order) bool { return o.Leg != Exit && o.Stuck }
	_, stuck := e.find(stuckBuy)

	// Row 1.
	if o, ok := e.find(func(o Order) bool { return o.State == OrderUnknown && !stuckBuy(o) }); ok {
		return Step{Action: StepResolve, OrderID: o.ID}, nil
	}
	usable := e.Quote.usable(now)
	// Rows 2 to 6.
	if e.Marks.Exit == nil {
		if step, ok := e.newMark(now, usable); ok {
			return step, nil
		}
	}
	exiting, reached := e.Marks.Exit != nil, e.Marks.T1 != nil
	// Row 7.
	if exiting || reached {
		if o, ok := e.find(func(o Order) bool { return openBuy(o) && !o.Stuck }); ok {
			return cancel(o)
		}
	}
	// Rows 8 and 9.
	if o, ok := e.find(func(o Order) bool { return openSell(o) && now.Sub(o.OpenedAt) >= sellLife }); ok {
		return cancel(o)
	}
	if _, ok := e.find(openSell); ok {
		return wait, nil
	}
	// Rows 10 and 11.
	if exiting {
		step, err := e.leave(usable)
		if stuck && step.Action == StepFinish {
			return wait, nil // row 11 does not apply
		}
		return step, err
	}
	// Rows 12 and 13.
	if reached {
		step, ok, err := e.takeHalf(now, usable)
		if err != nil || ok {
			return step, err
		}
	}
	// Row 14.
	if !reached && !stuck {
		for _, leg := range []Leg{Entry1, Entry2, Entry3} {
			if e.mayBuy(leg) {
				return Step{Action: StepBuy, Leg: leg}, nil
			}
		}
	}
	// Row 15.
	if _, open := e.find(openBuy); !open && !stuck && e.Held.Sign() == 0 {
		return Step{Action: StepFinish}, nil
	}
	// Row 16.
	return wait, nil
}

func (e Entered) check() error {
	if err := e.Zone.check(); err != nil {
		return err
	}
	for _, o := range e.Orders {
		switch o.Leg {
		case Entry1, Entry2, Entry3, Exit:
		default:
			return fmt.Errorf("zoneplan: order %q has the leg %q", o.ID, o.Leg)
		}
		switch o.State {
		case OrderNeverAccepted, OrderUnknown, OrderOpen, OrderFinal:
		default:
			return fmt.Errorf("zoneplan: order %q has the state %q", o.ID, o.State)
		}
	}
	if e.Held.Sign() > 0 && (e.AveragePaid == nil || e.AveragePaid.Sign() <= 0) {
		return errors.New("zoneplan: the zone holds something without an average price paid")
	}
	return nil
}

func (e Entered) find(match func(Order) bool) (Order, bool) {
	if i := slices.IndexFunc(e.Orders, match); i >= 0 {
		return e.Orders[i], true
	}
	return Order{}, false
}

// target is the t1 in force: the t1 mark's once there is one.
func (e Entered) target() binancespotdemo.Decimal {
	if m := e.Marks.T1; m != nil && m.T1.Sign() > 0 {
		return m.T1
	}
	return e.T1
}

// newMark applies rows 2 to 6, for a zone without an exit mark.
func (e Entered) newMark(now time.Time, usable bool) (Step, bool) {
	holds := e.Held.Sign() > 0
	var bid binancespotdemo.Decimal
	if usable {
		bid = e.Quote.Bid
	}
	mark := func(action Action, reason Reason) (Step, bool) {
		return Step{Action: action, Mark: Mark{Reason: reason, At: now, Bid: bid}}, true
	}
	// A zone that holds nothing leaves as unfilled.
	leave := func(reason Reason) (Step, bool) {
		if !holds {
			reason = ReasonUnfilled
		}
		return mark(StepMarkExit, reason)
	}
	switch {
	case !now.Before(e.Zone.ExpiresAt): // row 2
		return leave(ReasonExpiry)
	case !usable:
	case e.Marks.T1 != nil:
		if !holds {
			break
		}
		price := bid.Rat()
		if price.Cmp(e.AveragePaid) <= 0 { // row 3
			return mark(StepMarkExit, ReasonBreakeven)
		}
		// Row 4: average + 2 × (t1 − average) is 2 × t1 − average.
		if t1 := e.target(); t1.Sign() > 0 {
			second := new(big.Rat).Add(t1.Rat(), t1.Rat())
			if price.Cmp(second.Sub(second, e.AveragePaid)) >= 0 {
				return mark(StepMarkExit, ReasonTarget2)
			}
		}
	case bid.Cmp(e.Zone.Stop) <= 0: // row 5
		return leave(ReasonStopped)
	default:
		if t1 := e.target(); holds && t1.Sign() > 0 && bid.Cmp(t1) >= 0 { // row 6
			step, ok := mark(StepMarkT1, ReasonT1)
			step.Mark.T1 = t1
			return step, ok
		}
	}
	return Step{}, false
}

// leave applies rows 10 and 11.
func (e Entered) leave(usable bool) (Step, error) {
	price, quantity, enough, err := e.sale(e.Held.Rat(), usable)
	switch {
	case err != nil:
		return Step{}, err
	case !enough:
		return Step{Action: StepFinish, Quantity: e.Held}, nil
	case !usable:
		return Step{Action: StepWait}, nil
	}
	return Step{Action: StepSell, Price: price, Quantity: quantity}, nil
}

// takeHalf applies rows 12 and 13. ok is false when the half counts as sold.
func (e Entered) takeHalf(now time.Time, usable bool) (Step, bool, error) {
	if e.Marks.Half == nil {
		step, err := e.halfMark(now, usable)
		return step, err == nil, err
	}
	// Every sale of a zone without an exit mark is one of its half.
	rest := e.Marks.Half.Quantity.Rat()
	for _, o := range e.Orders {
		if o.Leg == Exit {
			rest.Sub(rest, o.Filled.Rat())
		}
	}
	if held := e.Held.Rat(); rest.Cmp(held) > 0 {
		rest = held
	}
	price, quantity, enough, err := e.sale(rest, usable)
	switch {
	case err != nil:
		return Step{}, false, err
	case !enough:
		return Step{}, false, nil
	case !usable:
		return Step{Action: StepWait}, true, nil
	}
	return Step{Action: StepSell, Price: price, Quantity: quantity}, true, nil
}

// halfMark is row 12: half of what is held, or all of it when that half is
// below a minimum.
func (e Entered) halfMark(now time.Time, usable bool) (Step, error) {
	half := new(big.Rat).Quo(e.Held.Rat(), big.NewRat(2, 1))
	_, _, enough, err := e.sale(half, usable)
	if err != nil {
		return Step{}, err
	}
	if !enough {
		half = e.Held.Rat()
	}
	// Half of a decimal is a decimal, so the mark keeps every place of it.
	places, _ := half.FloatPrec()
	quantity, err := binancespotdemo.ParseDecimal(half.FloatString(places))
	if err != nil {
		return Step{}, fmt.Errorf("zoneplan: half quantity: %w", err)
	}
	mark := Mark{Reason: ReasonHalf, At: now, Quantity: quantity}
	if usable {
		mark.Bid = e.Quote.Bid
	}
	return Step{Action: StepMarkHalf, Mark: mark}, nil
}

// sale fits a sale of quantity at the bid × 0.997. Without a usable quote it
// uses the stop price, which then only decides the minimums. enough is false
// when there is nothing to sell or the sale is below the minimum quantity or
// the minimum notional.
func (e Entered) sale(quantity *big.Rat, usable bool) (price, fitted binancespotdemo.Decimal, enough bool, err error) {
	fail := func(err error) (binancespotdemo.Decimal, binancespotdemo.Decimal, bool, error) {
		return binancespotdemo.Decimal{}, binancespotdemo.Decimal{}, false, err
	}
	if quantity.Sign() <= 0 {
		return fail(nil)
	}
	if err := sameSymbol(e.Filters, e.Zone); err != nil {
		return fail(err)
	}
	at := e.Zone.Stop.Rat()
	if usable {
		at = new(big.Rat).Mul(e.Quote.Bid.Rat(), big.NewRat(997, 1000))
	}
	if price, err = decimal(at); err != nil {
		return fail(fmt.Errorf("zoneplan: sell price: %w", err))
	}
	if fitted, err = decimal(quantity); err != nil {
		return fail(fmt.Errorf("zoneplan: sell quantity: %w", err))
	}
	price, fitted, err = e.Filters.Fit(price, fitted)
	var refused *binancespotdemo.FilterError
	switch {
	case errors.As(err, &refused) &&
		(refused.Rule == binancespotdemo.RuleMinQuantity || refused.Rule == binancespotdemo.RuleMinNotional):
		return fail(nil)
	case err != nil:
		return fail(fmt.Errorf("zoneplan: sale: %w", err))
	}
	return price, fitted, true, nil
}

// mayBuy reports that the leg was never accepted and was tried fewer than
// three times.
func (e Entered) mayBuy(leg Leg) bool {
	tries := 0
	for _, o := range e.Orders {
		if o.Leg != leg {
			continue
		}
		if o.State != OrderNeverAccepted {
			return false
		}
		tries += o.Tries
	}
	return tries < maxTries
}
