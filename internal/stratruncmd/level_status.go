package stratruncmd

import (
	"context"
	"fmt"
	"slices"
	"time"
)

// A dry or shadow Upbit run sends nothing, and a decision is written only when
// a leg fires. The status record below says why a watched symbol did not trade
// (hk 8593): one line per symbol, written when the status changes.

// The closed set of statuses.
const (
	statusNoPlan          = "no_plan"
	statusPlanNotRunnable = "plan_not_runnable"
	statusPriceNotReached = "price_not_reached"
	statusBookUnverified  = "book_unverifiable"
	statusPolicyBlocked   = "policy_blocked"
	statusWouldSubmit     = "would_submit"
)

type levelStatusRecord struct {
	Strategy        string     `json:"strategy"`
	Symbol          string     `json:"symbol"`
	PlanID          int64      `json:"plan_id,omitempty"`
	Version         int64      `json:"plan_version,omitempty"`
	Leg             string     `json:"leg,omitempty"`
	Status          string     `json:"status"`
	Reason          string     `json:"reason,omitempty"`
	PlanReason      string     `json:"plan_reason,omitempty"`
	QuoteExchangeAt *time.Time `json:"quote_exchange_at,omitempty"`
	QuoteReceivedAt *time.Time `json:"quote_received_at,omitempty"`
	BestBid         string     `json:"best_bid,omitempty"`
	BidSize         string     `json:"bid_size,omitempty"`
	BestAsk         string     `json:"best_ask,omitempty"`
	AskSize         string     `json:"ask_size,omitempty"`
}

// levelStatus is what the status records are judged from: the newest row per
// symbol of the last successful plan refresh, the plans compiled from them, and
// the last Upbit book seen on the feed for each symbol.
type levelStatus struct {
	known bool // the last refresh succeeded
	rows  map[string]planRowV2
	plans map[Instrument]v3LevelPlan
	books map[string]feedEvent
	// runnable is the last row of each symbol that compiled: when the batch
	// drops it, the plan is superseded.
	runnable map[string]planRowV2
	last     map[string]string // the key of the record written for a symbol
}

func newLevelStatus() *levelStatus {
	return &levelStatus{books: map[string]feedEvent{}, runnable: map[string]planRowV2{}, last: map[string]string{}}
}

// statusLoad records a refresh. A refresh that failed leaves the symbols
// unjudged until the next one.
func (r *levelPlanRunner) statusLoad(rows []planRowV2, plans map[Instrument]v3LevelPlan, ok bool) {
	if r.status == nil {
		return
	}
	r.status.known = ok
	if !ok {
		return
	}
	r.status.rows = make(map[string]planRowV2, len(rows))
	for _, row := range rows {
		r.status.rows[row.Symbol] = row
	}
	r.status.plans = plans
}

// statusSee remembers the newest Upbit book of its symbol.
func (r *levelPlanRunner) statusSee(event feedEvent) {
	if r.status != nil && event.book != nil && event.book.Market == upbitMarket {
		r.status.books[event.book.Symbol] = event
	}
}

// statusRegistry is the registry's answer, read at most once for a call.
func (r *levelPlanRunner) statusRegistry(ctx context.Context) func() string {
	read, reason := false, ""
	return func() string {
		if !read && r.gate != nil {
			read, reason = true, r.gate.check(ctx)
		}
		return reason
	}
}

// statusCycle judges every symbol the run knows after a plan refresh.
func (r *levelPlanRunner) statusCycle(ctx context.Context) error {
	s := r.status
	if s == nil || !s.known {
		return nil
	}
	symbols := map[string]bool{}
	for symbol := range s.rows {
		symbols[symbol] = true
	}
	for symbol := range s.books {
		symbols[symbol] = true
	}
	for symbol := range s.runnable {
		symbols[symbol] = true
	}
	registry, now := r.statusRegistry(ctx), r.now()
	order := make([]string, 0, len(symbols))
	for symbol := range symbols {
		order = append(order, symbol)
	}
	slices.Sort(order)
	for _, symbol := range order {
		if err := r.statusWrite(r.statusOf(symbol, now, registry)); err != nil {
			return err
		}
	}
	return nil
}

// statusSymbol judges one symbol after its book, for a replay that has no
// refresh cycle.
func (r *levelPlanRunner) statusSymbol(ctx context.Context, symbol string) error {
	if r.status == nil || !r.status.known {
		return nil
	}
	return r.statusWrite(r.statusOf(symbol, r.now(), r.statusRegistry(ctx)))
}

// statusFired writes would_submit for a leg that just fired.
func (r *levelPlanRunner) statusFired(p v3LevelPlan, leg string, event feedEvent) error {
	if r.status == nil {
		return nil
	}
	rec := levelStatusRecord{Symbol: p.Symbol, PlanID: p.row.PlanID, Version: p.Version, Leg: leg, Status: statusWouldSubmit}
	return r.statusWrite(rec.quote(event))
}

func (q levelStatusRecord) quote(event feedEvent) levelStatusRecord {
	if event.book == nil {
		return q
	}
	exchange, received := event.book.At, event.recordedAt
	q.QuoteExchangeAt, q.QuoteReceivedAt = &exchange, &received
	q.BestBid, q.BidSize = event.book.Bid, event.bookBidSize.String()
	q.BestAsk, q.AskSize = event.book.Ask, event.bookAskSize.String()
	return q
}

// statusWrite writes a record unless it repeats the last one of its symbol.
func (r *levelPlanRunner) statusWrite(rec levelStatusRecord) error {
	key := fmt.Sprintf("%s|%s|%s|%d|%d|%s", rec.Status, rec.Reason, rec.PlanReason, rec.PlanID, rec.Version, rec.Leg)
	if r.status.last[rec.Symbol] == key {
		return nil
	}
	r.status.last[rec.Symbol] = key
	rec.Strategy = "level_plan_status"
	return r.log.Encode(rec)
}

// notRunnableReason says why a row is not run, from the row alone.
func notRunnableReason(row planRowV2) string {
	switch {
	case row.State != "active":
		return "state_" + row.State
	case row.MockOnly:
		return "mock_only"
	}
	return "unsupported_row"
}

func (r *levelPlanRunner) statusOf(symbol string, now time.Time, registry func() string) levelStatusRecord {
	s := r.status
	rec := levelStatusRecord{Symbol: symbol}
	row, hasRow := s.rows[symbol]
	event, hasBook := s.books[symbol]
	withRow := func(row planRowV2) {
		rec.PlanID, rec.Version = row.PlanID, row.PlanVersion
		if row.ReasonCode != nil {
			rec.PlanReason = *row.ReasonCode
		}
	}
	if !hasRow {
		if old, had := s.runnable[symbol]; had {
			// The batch no longer carries a plan this run was watching.
			withRow(old)
			rec.Status, rec.Reason = statusPlanNotRunnable, "superseded"
			return rec
		}
		rec.Status = statusNoPlan
		return rec.quote(event)
	}
	withRow(row)
	p, ok := s.plans[Instrument{upbitMarket, upbitVenue, symbol}]
	if !ok {
		rec.Status, rec.Reason = statusPlanNotRunnable, notRunnableReason(row)
		return rec.quote(event)
	}
	s.runnable[symbol] = row
	rec.Leg = "entry"
	if row.Side == "reduce" {
		rec.Leg = "exit"
	}
	if !now.Before(p.Expires) {
		rec.Status, rec.Reason = statusPlanNotRunnable, "expired"
		return rec.quote(event)
	}
	if reason := registry(); reason != "" {
		rec.Status, rec.Reason = statusPolicyBlocked, reason
		return rec.quote(event)
	}
	rec.Status = statusBookUnverified
	if !hasBook {
		rec.Reason = "missing"
		return rec
	}
	switch t := p.touch(event); {
	case !quoteUsable(p.levelPlan, event.book, now, r.maxAge):
		rec.Reason = "stale"
	case t.bid == 0 || t.ask == 0 || !t.bidSized || !t.askSized:
		rec.Reason = "missing"
	default:
		rec.Status = statusPriceNotReached
		if leg, _ := p.trigger(event, now, r.maxAge); leg != "" {
			rec.Status, rec.Leg = statusWouldSubmit, leg
		}
	}
	return rec.quote(event)
}
