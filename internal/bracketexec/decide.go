package bracketexec

import (
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/mgh3326/fillwire/internal/bracketjournal"
	"github.com/mgh3326/fillwire/internal/kisread"
	"github.com/mgh3326/fillwire/internal/kst"
)

const (
	QuoteMaxAge = 5 * time.Second
	MaxStopLegs = 3
	MaxCancels  = 3
)

// Order is one journal claim with the state its observations prove.
type Order struct {
	Claim           uuid.UUID
	Leg             bracketjournal.Leg
	Seq             int64
	Price           int64
	Symbol, Side    string
	Qty             int64
	BrokerID, OrgNo string
	UpdatedAt       time.Time
	ClaimedAt       time.Time
	// Status is the latest outcome. Empty means the claim has no outcome: the
	// process may have stopped between the claim and the answer.
	Status   bracketjournal.OutcomeKind
	Filled   int64
	CancelOf uuid.UUID
	// Unsent marks a claim that became ineligible before its only POST.
	Unsent bool
}

func (o Order) unresolved() bool { return o.Status == "" || o.Status == bracketjournal.Uncertain }
func (o Order) terminal() bool   { return !o.unresolved() && !o.working() }

func (o Order) working() bool {
	return o.Status == bracketjournal.Accepted || o.Status == bracketjournal.Partial
}
func (o Order) day() string { return day(o.ClaimedAt) }

func day(at time.Time) string { return at.In(kst.Zone).Format("20060102") }

// Episode is one plan version with its journal.
type Episode struct {
	Plan   Plan
	SHA256 string
	Orders []Order // claim order
	// Latched: an automatic stop started. ManualStop: a stop condition was
	// recorded while automatic stops were off.
	Latched, ManualStop bool
}

func (e Episode) legs(leg bracketjournal.Leg) []Order {
	var out []Order
	for _, o := range e.Orders {
		if o.Leg == leg {
			out = append(out, o)
		}
	}
	return out
}

// Position is the proven entry quantity less every proven sale.
func (e Episode) Position() int64 {
	var held int64
	for _, o := range e.Orders {
		switch o.Leg {
		case bracketjournal.Entry:
			held += o.Filled
		case bracketjournal.Target, bracketjournal.Stop:
			held -= o.Filled
		}
	}
	return held
}

// Session is today's KRX regular session. The zero value is a closed day.
type Session struct{ Open, Close time.Time }

func (s Session) Contains(at time.Time) bool { return !at.Before(s.Open) && at.Before(s.Close) }

// Input is everything outside the journal that a decision depends on.
type Input struct {
	Now      time.Time
	Session  Session
	Quote    *kisread.Orderbook
	QuoteErr error
	// AutoStop selects the automatic stop rules for this decision.
	AutoStop bool
	// EntryBlock marks an episode that may not open or keep a working entry:
	// for example, a cancelled or superseded plan.
	EntryBlock bool
}

// quoteProblem checks acceptance time against the decision clock, after the GET.
func (in Input) quoteProblem() Reason {
	switch {
	case errors.Is(in.QuoteErr, kisread.ErrBookLevel):
		return InvalidLevel
	case errors.Is(in.QuoteErr, kisread.ErrBookNoAsk):
		return MissingAsk
	case errors.Is(in.QuoteErr, kisread.ErrBookNoBid):
		return MissingBid
	case errors.Is(in.QuoteErr, kisread.ErrBookCrossed):
		return CrossedBook
	case errors.Is(in.QuoteErr, kisread.ErrBookTime):
		return NoBookTime
	case errors.Is(in.QuoteErr, kisread.ErrBookAhead):
		return QuoteAhead
	case in.QuoteErr != nil:
		return QuoteReadFailed
	case in.Quote == nil:
		return NoQuote
	case in.Quote.At.IsZero():
		return NoBookTime
	case in.Quote.At.After(in.Now):
		return QuoteAhead
	case in.Now.Sub(in.Quote.At) > QuoteMaxAge:
		return QuoteStale
	case !in.Session.Contains(in.Quote.At):
		return QuoteOtherSession
	case in.Quote.Ask <= 0:
		return MissingAsk
	case in.Quote.Bid <= 0:
		return MissingBid
	case in.Quote.Bid >= in.Quote.Ask:
		return CrossedBook
	default:
		return ""
	}
}

type Reason string

const ClaimedVersionNotJudged Reason = "claimed_version_not_judged"

const (
	EntryReady          Reason = "entry_ready"
	EntryExpired        Reason = "entry_expired"
	ExpirySkew          Reason = "entry_expiry_skew"
	EntryBlocked        Reason = "entry_blocked"
	EntryWorking        Reason = "entry_working"
	SessionClosed       Reason = "krx_session_closed"
	CalendarUnavailable Reason = "calendar_unavailable"
	UnknownTrigger      Reason = "unsupported_trigger"
	QuoteReadFailed     Reason = "quote_read_failed"
	NoQuote             Reason = "quote_unavailable"
	NoBookTime          Reason = "no_book_time"
	QuoteAhead          Reason = "quote_ahead"
	QuoteStale          Reason = "quote_stale"
	QuoteOtherSession   Reason = "quote_other_session"
	MissingAsk          Reason = "best_ask_missing"
	MissingBid          Reason = "best_bid_missing"
	InvalidLevel        Reason = "invalid_level"
	CrossedBook         Reason = "crossed_book"
	AskAboveLimit       Reason = "ask_above_limit"
	BidAtStop           Reason = "bid_at_or_below_stop"
	OrderUnresolved     Reason = "order_unresolved"
	CancelPending       Reason = "cancel_pending"
	CancelLimit         Reason = "cancel_limit"
	NoPosition          Reason = "no_position"
	TargetReady         Reason = "target_ready"
	TargetWorking       Reason = "target_working"
	TargetNextSession   Reason = "target_next_session"
	StopReady           Reason = "stop_ready"
	StopManual          Reason = "stop_manual"
	StopLatched         Reason = "stop_latched"
	StopDisabled        Reason = "stop_disabled"
	StopWorking         Reason = "stop_working"
	StopLimit           Reason = "stop_limit"
	StopNeedsNewQuote   Reason = "stop_needs_new_quote"
)

type ActionKind int

const (
	Place ActionKind = iota + 1
	CancelOrder
	RecordEvent
)

// Action is one step for the runner, performed in order.
type Action struct {
	Kind   ActionKind
	Leg    bracketjournal.Leg
	Seq    int64
	Side   string
	Qty    int64
	Price  int64
	Target Order // CancelOrder
	Event  Reason
	Reason Reason
}

// TickDecision is the next actions, or the reason there are none.
type TickDecision struct {
	Actions []Action
	Reason  Reason
}

// Decide applies the decision table to one plan version.
func Decide(e Episode, in Input) TickDecision {
	entries := e.legs(bracketjournal.Entry)
	if len(entries) == 0 {
		return decideArmed(e.Plan, in)
	}
	entry := entries[0]
	var d TickDecision

	// The stop watch runs even while an order is unresolved: recording the
	// trigger sends nothing, and the bid may be gone when the order resolves.
	problem := in.quoteProblem()
	fresh := problem == "" && in.Session.Contains(in.Now)
	if e.Position() > 0 && fresh && in.Quote.Bid > 0 && in.Quote.Bid <= e.Plan.Stop {
		if in.AutoStop && !e.Latched {
			d.Actions = append(d.Actions, Action{Kind: RecordEvent, Event: StopLatched})
			e.Latched = true
		} else if !in.AutoStop && !e.ManualStop {
			d.Actions = append(d.Actions, Action{Kind: RecordEvent, Event: StopManual})
		}
	}
	for _, o := range e.Orders {
		if o.unresolved() {
			return d.hold(OrderUnresolved)
		}
	}
	if !in.Session.Contains(in.Now) {
		return d.hold(SessionClosed)
	}
	if problem == QuoteAhead {
		// Cancel a stale entry using its journaled order number, even when
		// the quote cannot be used to decide an entry or exit.
		switch {
		case entry.working() && in.EntryBlock:
			return d.cancel(e, in, entry, EntryBlocked)
		case entry.working() && !in.Now.Before(e.Plan.ValidUntil):
			return d.cancel(e, in, entry, EntryExpired)
		default:
			return d.hold(QuoteAhead)
		}
	}
	if e.Latched && in.AutoStop {
		return d.stop(e, in, entry, problem)
	}
	if entry.working() {
		switch {
		case in.EntryBlock:
			return d.cancel(e, in, entry, EntryBlocked)
		case !in.Now.Before(e.Plan.ValidUntil):
			return d.cancel(e, in, entry, EntryExpired)
		}
		return d.hold(EntryWorking)
	}
	if e.Latched {
		return d.hold(StopDisabled)
	}
	if e.Position() > 0 {
		if problem != "" {
			return d.hold(problem)
		}
		if in.Quote.Bid <= e.Plan.Stop && !in.AutoStop {
			return d.hold(StopManual)
		}
	}
	return d.target(e, in)
}

func decideArmed(p Plan, in Input) TickDecision {
	switch {
	case in.EntryBlock:
		return TickDecision{Reason: EntryBlocked}
	case !in.Now.Before(p.ValidUntil):
		return TickDecision{Reason: EntryExpired}
	case !in.Now.Add(kisread.BookClockSkew).Before(p.ValidUntil):
		return TickDecision{Reason: ExpirySkew}
	case !in.Session.Contains(in.Now):
		return TickDecision{Reason: SessionClosed}
	case p.Trigger != "none" && p.Trigger != "ask_at_or_below":
		return TickDecision{Reason: UnknownTrigger}
	}
	if reason := in.quoteProblem(); reason != "" {
		return TickDecision{Reason: reason}
	}
	switch {
	case in.Quote.Ask > p.Entry:
		return TickDecision{Reason: AskAboveLimit}
	case in.Quote.Bid <= p.Stop:
		return TickDecision{Reason: BidAtStop}
	}
	buy := Action{Kind: Place, Leg: bracketjournal.Entry, Side: "buy", Qty: p.Quantity, Price: p.Entry,
		Reason: EntryReady}
	return TickDecision{Actions: []Action{buy}, Reason: EntryReady}
}

func (d TickDecision) hold(reason Reason) TickDecision {
	d.Reason = reason
	return d
}

// cancel adds one cancel unless this order already has an open one. A DAY
// order from an earlier date is already dead; only a readback closes it.
func (d TickDecision) cancel(e Episode, in Input, o Order, reason Reason) TickDecision {
	d.Reason = CancelPending
	if o.day() != day(in.Now) {
		return d
	}
	cancels := e.legs(bracketjournal.Cancel)
	sent := 0
	for _, c := range cancels {
		if c.CancelOf != o.Claim {
			continue
		}
		if c.Status != bracketjournal.Rejected {
			return d
		}
		sent++
	}
	if sent >= MaxCancels {
		d.Reason = CancelLimit
		return d
	}
	seq := int64(len(cancels))
	for _, a := range d.Actions {
		if a.Kind == CancelOrder {
			seq++
		}
	}
	d.Actions = append(d.Actions, Action{Kind: CancelOrder, Leg: bracketjournal.Cancel, Seq: seq, Target: o, Reason: reason})
	return d
}

// target keeps one DAY target working for the whole proven position.
func (d TickDecision) target(e Episode, in Input) TickDecision {
	position := e.Position()
	if position <= 0 {
		return d.hold(NoPosition)
	}
	targets := e.legs(bracketjournal.Target)
	if n := len(targets); n > 0 {
		if targets[n-1].working() {
			return d.hold(TargetWorking)
		}
		// One target a day: a refused or cancelled target must not loop.
		if targets[n-1].day() == day(in.Now) {
			return d.hold(TargetNextSession)
		}
	}
	d.Actions = append(d.Actions, Action{Kind: Place, Leg: bracketjournal.Target, Seq: int64(len(targets)), Side: "sell",
		Qty: position, Price: e.Plan.Target, Reason: TargetReady})
	return d.hold(TargetReady)
}

// stop closes every working order first and sells only the proven remainder.
func (d TickDecision) stop(e Episode, in Input, entry Order, problem Reason) TickDecision {
	waiting := false
	for _, o := range append([]Order{entry}, e.legs(bracketjournal.Target)...) {
		if o.working() {
			d, waiting = d.cancel(e, in, o, StopLatched), true
		}
	}
	if waiting {
		return d
	}
	stops := e.legs(bracketjournal.Stop)
	sent := 0
	for _, o := range stops {
		if !o.Unsent {
			sent++
		}
	}
	var last *Order
	if n := len(stops); n > 0 {
		last = &stops[n-1]
	}
	if problem == "" && last != nil && !in.Quote.At.After(last.ClaimedAt) {
		problem = StopNeedsNewQuote
	}
	fresh := problem == ""
	var price int64
	if fresh {
		price = tick(min(in.Quote.Bid, e.Plan.Stop), false)
	}
	if last != nil && last.working() {
		// Chase only a bid that fell below the resting limit, and leave the
		// final leg on the book.
		if fresh && price < last.Price && sent < MaxStopLegs {
			return d.cancel(e, in, *last, StopReady)
		}
		return d.hold(StopWorking)
	}
	position := e.Position()
	switch {
	case position <= 0:
		return d.hold(NoPosition)
	case sent >= MaxStopLegs:
		return d.hold(StopLimit)
	case !fresh:
		return d.hold(problem)
	}
	d.Actions = append(d.Actions, Action{Kind: Place, Leg: bracketjournal.Stop, Seq: int64(len(stops)), Side: "sell",
		Qty: position, Price: price, Reason: StopReady})
	return d.hold(StopReady)
}
