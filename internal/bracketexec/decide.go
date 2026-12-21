// Package bracketexec runs approved bracket plans on the KIS mock account.
//
// Decide is the whole rule set as a pure function of the plan, its journal and
// a quote. Runner performs the actions: it commits a claim, sends once, and
// learns fills only by reading the order back from the broker.
package bracketexec

import (
	"errors"
	"fmt"
	"math/big"
	"time"

	"github.com/google/uuid"
	"github.com/mgh3326/fillwire/internal/bracketjournal"
	"github.com/mgh3326/fillwire/internal/bracketplan"
	"github.com/mgh3326/fillwire/internal/kismockedge"
	"github.com/mgh3326/fillwire/internal/kst"
)

const (
	// QuoteMaxAge is the oldest book that may start an order.
	QuoteMaxAge = 5 * time.Second
	// quoteClockSkew tolerates a broker clock slightly ahead of this host.
	quoteClockSkew = 2 * time.Second
	// MaxStopLegs and MaxCancels are fixed; no configuration changes them.
	MaxStopLegs = 3
	MaxCancels  = 3 // per order, counting refused cancels
)

// Plan is a bracket plan in whole won and whole shares.
type Plan struct {
	Key        bracketjournal.PlanKey
	Symbol     string
	Quantity   int64
	Entry      int64 // rounded down to a tick
	Stop       int64 // highest whole-won bid that triggers the stop
	Target     int64 // rounded up to a tick
	Trigger    string
	ValidUntil time.Time
	Source     bracketplan.Plan
}

// ParsePlan converts the wire plan. It does not decide whether the plan may
// arm; bracketplan.Plan.Refusal does.
func ParsePlan(p bracketplan.Plan) (Plan, error) {
	id, err := uuid.Parse(p.ID)
	if err != nil {
		return Plan{}, errors.New("계획 ID가 올바르지 않습니다")
	}
	until, err := time.Parse(time.RFC3339, p.ValidUntil)
	if err != nil {
		return Plan{}, errors.New("만료 시각이 올바르지 않습니다")
	}
	out := Plan{Key: bracketjournal.PlanKey{ID: id, Version: p.Version}, Symbol: p.Symbol,
		Trigger: p.Entry.Trigger, ValidUntil: until, Source: p}
	for _, field := range []struct {
		raw string
		up  bool
		dst *int64
	}{{p.Quantity, false, &out.Quantity}, {p.Entry.Price, false, &out.Entry},
		{p.StopPrice, false, &out.Stop}, {p.TargetPrice, true, &out.Target}} {
		value, ok := wholeNumber(field.raw, field.up)
		if !ok || value <= 0 {
			return Plan{}, errors.New("계획 수량 또는 가격을 원·주 단위로 바꿀 수 없습니다")
		}
		*field.dst = value
	}
	out.Entry, out.Target = tick(out.Entry, false), tick(out.Target, true)
	if !(out.Stop < out.Entry && out.Entry < out.Target) {
		return Plan{}, errors.New("호가 단위 적용 후 가격은 목표가 > 진입가 > 손절가여야 합니다")
	}
	return out, nil
}

// maxPrice keeps every price and notional far from integer overflow.
const maxPrice = 1_000_000_000_000

func wholeNumber(raw string, up bool) (int64, bool) {
	value, ok := new(big.Rat).SetString(raw)
	if !ok || value.Sign() < 0 {
		return 0, false
	}
	quotient, remainder := new(big.Int).QuoRem(value.Num(), value.Denom(), new(big.Int))
	if up && remainder.Sign() != 0 {
		quotient.Add(quotient, big.NewInt(1))
	}
	if !quotient.IsInt64() || quotient.Int64() > maxPrice {
		return 0, false
	}
	return quotient.Int64(), true
}

// tick rounds a price to the KRX tick, up or down.
func tick(price int64, up bool) int64 {
	side := "buy"
	if up {
		side = "sell"
	}
	adjusted, ok := kismockedge.AdjustTickSizeKR(big.NewInt(price), side)
	if !ok {
		return 0
	}
	return adjusted.Int64()
}

// Order is one journal claim with the state its observations prove.
type Order struct {
	Claim     uuid.UUID
	Leg       bracketjournal.Leg
	Seq       int64
	Symbol    string
	Side      string
	Qty       int64
	Price     int64
	ClaimedAt time.Time
	// Status is the latest outcome. Empty means the claim has no outcome: the
	// process may have stopped between the claim and the answer.
	Status   bracketjournal.OutcomeKind
	BrokerID string
	OrgNo    string
	Filled   int64
	CancelOf uuid.UUID
	// UpdatedAt is the last observation; FilledAt the first proven fill.
	UpdatedAt, FilledAt time.Time
	// Unsent marks a claim that became ineligible before its only POST.
	Unsent bool
}

func (o Order) unresolved() bool { return o.Status == "" || o.Status == bracketjournal.Uncertain }
func (o Order) working() bool {
	return o.Status == bracketjournal.Accepted || o.Status == bracketjournal.Partial
}
func (o Order) terminal() bool { return !o.unresolved() && !o.working() }
func (o Order) day() string    { return day(o.ClaimedAt) }

func day(at time.Time) string { return at.In(kst.Zone).Format("20060102") }

// Episode is one plan version with its journal.
type Episode struct {
	Plan   Plan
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

// Quote is the best level of a KRX book. A side without quantity is zero.
type Quote struct {
	Bid, Ask int64
	At       time.Time
}

// Session is today's KRX regular session. The zero value is a closed day.
type Session struct{ Open, Close time.Time }

func (s Session) contains(at time.Time) bool { return !at.Before(s.Open) && at.Before(s.Close) }

// Input is everything outside the journal that a decision depends on.
type Input struct {
	Now     time.Time
	Session Session
	Quote   *Quote
	// Crossing is the earliest book since the first fill whose bid reached
	// the stop, even when a later book has recovered.
	Crossing *Quote
	// AutoStop is the default-off switch for sending stop orders.
	AutoStop bool
	// EntryBlock, when set, is why this plan must not hold a working entry:
	// it was cancelled or a newer version replaced it.
	EntryBlock string
}

// quoteFresh reports whether the book may start an order: read in today's
// regular session and at most QuoteMaxAge old.
func (in Input) quoteFresh() bool {
	if in.Quote == nil {
		return false
	}
	age := in.Now.Sub(in.Quote.At)
	return in.Session.contains(in.Now) && in.Session.contains(in.Quote.At) &&
		age >= -quoteClockSkew && age <= QuoteMaxAge
}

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
	Event  bracketjournal.EventKind
	Quote  Quote // RecordEvent: the book that reached the stop
	Reason string
	// QuoteAt is the book that authorized a Place, zero when none was needed.
	// The runner checks its age again just before it claims.
	QuoteAt time.Time
}

// Decision is the next actions, or the reason there are none.
type Decision struct {
	Actions []Action
	Reason  string
}

// Decide applies the decision table to one plan version.
func Decide(e Episode, in Input) Decision {
	entries := e.legs(bracketjournal.Entry)
	if len(entries) == 0 {
		return decideArmed(e.Plan, in)
	}
	entry := entries[0]
	var d Decision

	// The stop watch runs even while an order is unresolved: recording the
	// trigger sends nothing, and the bid may be gone when the order resolves.
	fresh := in.quoteFresh()
	crossing := in.Crossing
	if crossing == nil && fresh && in.Quote.Bid > 0 && in.Quote.Bid <= e.Plan.Stop {
		crossing = in.Quote
	}
	if e.Position() > 0 && crossing != nil {
		if in.AutoStop && !e.Latched {
			d.Actions = append(d.Actions, Action{Kind: RecordEvent, Event: bracketjournal.StopLatched, Quote: *crossing})
			e.Latched = true
		} else if !in.AutoStop && !e.ManualStop {
			d.Actions = append(d.Actions, Action{Kind: RecordEvent, Event: bracketjournal.StopManual, Quote: *crossing})
		}
	}
	for _, o := range e.Orders {
		if o.unresolved() {
			return d.hold(fmt.Sprintf("%s/%d 주문 결과 미확정", o.Leg, o.Seq))
		}
	}
	if !in.Session.contains(in.Now) {
		return d.hold("KRX 정규장 아님")
	}
	if e.Latched && in.AutoStop {
		return d.stop(e, in, entry, fresh)
	}
	if entry.working() {
		switch {
		case in.EntryBlock != "":
			return d.cancel(e, in, entry, in.EntryBlock)
		case !in.Now.Before(e.Plan.ValidUntil):
			return d.cancel(e, in, entry, "expired")
		}
		return d.hold("진입 주문 대기")
	}
	if e.Latched {
		return d.hold("손절이 시작되었지만 auto_stop이 꺼져 있음")
	}
	return d.target(e, in)
}

func decideArmed(p Plan, in Input) Decision {
	switch {
	case in.EntryBlock != "":
		return Decision{Reason: "진입 보류: " + in.EntryBlock}
	case !in.Now.Before(p.ValidUntil):
		return Decision{Reason: "계획 만료"}
	case !in.Session.contains(in.Now):
		return Decision{Reason: "KRX 정규장 아님"}
	}
	buy := Action{Kind: Place, Leg: bracketjournal.Entry, Side: "buy", Qty: p.Quantity, Price: tick(p.Entry, false), Reason: p.Trigger}
	switch p.Trigger {
	case "none":
		return Decision{Actions: []Action{buy}, Reason: "정규장 진입"}
	case "ask_at_or_below":
		if !in.quoteFresh() {
			return Decision{Reason: "5초 이내 KRX 호가 없음"}
		}
		if in.Quote.Ask <= 0 || in.Quote.Ask > p.Entry {
			return Decision{Reason: "매도호가가 진입가보다 높음"}
		}
		// Reference rule: a buy that would meet its own stop at once never starts.
		if in.Quote.Bid <= p.Stop {
			return Decision{Reason: "매수호가가 이미 손절가 이하"}
		}
		buy.QuoteAt = in.Quote.At
		return Decision{Actions: []Action{buy}, Reason: "진입 조건 충족"}
	default:
		return Decision{Reason: "지원하지 않는 진입 조건"}
	}
}

func (d Decision) hold(reason string) Decision {
	d.Reason = reason
	return d
}

// cancel adds one cancel unless this order already has an open one. A DAY
// order from an earlier date is already dead; only a readback closes it.
func (d Decision) cancel(e Episode, in Input, o Order, reason string) Decision {
	d.Reason = fmt.Sprintf("%s/%d 취소 확인 대기: %s", o.Leg, o.Seq, reason)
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
		d.Reason = fmt.Sprintf("%s/%d 취소 %d회 거절: 운영자 확인 필요", o.Leg, o.Seq, sent)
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
func (d Decision) target(e Episode, in Input) Decision {
	position := e.Position()
	if position <= 0 {
		return d.hold("보유 수량 없음")
	}
	targets := e.legs(bracketjournal.Target)
	if n := len(targets); n > 0 {
		if targets[n-1].working() {
			return d.hold("익절 주문 대기")
		}
		// One target a day: a refused or cancelled target must not loop.
		if targets[n-1].day() == day(in.Now) {
			return d.hold("다음 거래일에 익절 주문 재발행")
		}
	}
	d.Actions = append(d.Actions, Action{Kind: Place, Leg: bracketjournal.Target, Seq: int64(len(targets)), Side: "sell",
		Qty: position, Price: tick(e.Plan.Target, true), Reason: "target"})
	return d
}

// stop closes every working order first and sells only the proven remainder.
func (d Decision) stop(e Episode, in Input, entry Order, fresh bool) Decision {
	waiting := false
	for _, o := range append([]Order{entry}, e.legs(bracketjournal.Target)...) {
		if o.working() {
			d, waiting = d.cancel(e, in, o, "stop"), true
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
	fresh = fresh && in.Quote.Bid > 0 && (last == nil || in.Quote.At.After(last.ClaimedAt))
	var price int64
	if fresh {
		price = tick(min(in.Quote.Bid, e.Plan.Stop), false)
	}
	if last != nil && last.working() {
		// Chase only a bid that fell below the resting limit, and leave the
		// final leg on the book.
		if fresh && price < last.Price && sent < MaxStopLegs {
			return d.cancel(e, in, *last, "stop_reprice")
		}
		return d.hold("손절 주문 대기")
	}
	position := e.Position()
	switch {
	case position <= 0:
		return d.hold("보유 수량 없음")
	case sent >= MaxStopLegs:
		return d.hold("손절 주문 3회 소진: 운영자 확인 필요")
	case !fresh:
		return d.hold("손절 주문에 쓸 새 호가 대기")
	}
	d.Actions = append(d.Actions, Action{Kind: Place, Leg: bracketjournal.Stop, Seq: int64(len(stops)), Side: "sell",
		Qty: position, Price: price, Reason: "stop", QuoteAt: in.Quote.At})
	return d.hold("손절 주문")
}
