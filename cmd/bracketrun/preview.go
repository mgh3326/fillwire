package main

import (
	"context"
	"errors"
	"math/big"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/mgh3326/fillwire/internal/bracketexec"
	"github.com/mgh3326/fillwire/internal/bracketjournal"
	"github.com/mgh3326/fillwire/internal/kisread"
	"github.com/mgh3326/fillwire/internal/marketminute"
)

type quoteReader func(context.Context, string, func() time.Time) (kisread.Orderbook, error)

func previewPlans(ctx context.Context, decisions []bracketexec.Decision, read quoteReader,
	calendar *marketminute.Calendar, now func() time.Time) ([]bracketjournal.Preview, error) {
	type sample struct {
		book kisread.Orderbook
		err  error
	}
	books := make(map[string]sample)
	var previews []bracketjournal.Preview
	for _, d := range decisions {
		if d.Refusal != nil && !d.Claimed {
			continue
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		at := now()
		if d.Claimed && d.Plan.Symbol == "" {
			previews = append(previews, previewRecord(d.Plan.Key, bracketexec.Input{Now: at},
				bracketexec.TickDecision{Reason: bracketexec.RecordedPlanUnavailable}))
			continue
		}
		var session bracketexec.Session
		if calendar != nil {
			session.Open, session.Close, _ = calendar.KRRegularBounds(at)
		}
		in := bracketexec.Input{Now: at, Session: session, EntryBlock: d.EntryBlock || (d.Claimed && len(d.Orders) == 0),
			// Preview the automatic stop rule. No stop event or order is written.
			AutoStop: true,
		}
		if read != nil && session.Contains(at) && (d.Claimed || at.Before(d.Plan.ValidUntil)) {
			quote, seen := books[d.Plan.Symbol]
			if !seen {
				quote.book, quote.err = read(ctx, d.Plan.Symbol, now)
				books[d.Plan.Symbol] = quote
			}
			in.QuoteErr = quote.err
			if quote.err == nil {
				in.Quote = &quote.book
			}
			// The read budget can delay the GET. Recheck both the session and
			// the deadline at the instant this plan is judged.
			in.Now = now()
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		episode := bracketexec.Episode{Plan: d.Plan, Orders: d.Orders}
		for _, order := range d.Orders {
			episode.Latched = episode.Latched || order.Leg == bracketjournal.Stop
		}
		result := bracketexec.Decide(episode, in)
		if calendar == nil && result.Reason == bracketexec.SessionClosed {
			result.Reason = bracketexec.CalendarUnavailable
		}
		previews = append(previews, previewRecord(d.Plan.Key, in, result))
	}
	return previews, nil
}

func previewRecord(key bracketjournal.PlanKey, in bracketexec.Input, result bracketexec.TickDecision) bracketjournal.Preview {
	out := bracketjournal.Preview{PlanID: key.ID, Version: key.Version, At: in.Now, Kind: "wait", Reason: string(result.Reason)}
	if q := in.Quote; q != nil && !q.At.IsZero() && q.Bid > 0 && q.Ask > q.Bid {
		out.QuoteAt, out.Bid, out.Ask = &q.At, q.Bid, q.Ask
	}
	for _, action := range result.Actions {
		switch {
		case action.Kind == bracketexec.RecordEvent:
			out.Kind, out.Reason = "would_stop", string(action.Event)
		case action.Kind == bracketexec.Place:
			switch action.Leg {
			case bracketjournal.Entry:
				out.Kind = "would_enter"
			case bracketjournal.Target:
				out.Kind = "would_place_target"
			case bracketjournal.Stop:
				out.Kind = "would_stop"
			}
			out.Reason, out.Quantity, out.Price = string(action.Reason), action.Qty, action.Price
		}
	}
	return out
}

// previewOrders projects confirmed cancels onto the order they close. A cancel
// quantity is a cumulative observation of its target, never a second fill.
func previewOrders(evidence []bracketjournal.OrderEvidence, plan bracketexec.Plan) ([]bracketexec.Order, error) {
	type confirmation struct {
		evidence bracketjournal.OrderEvidence
		filled   int64
	}
	confirmed := make(map[uuid.UUID]confirmation)
	for _, row := range evidence {
		if row.Leg != bracketjournal.Cancel || row.Status != bracketjournal.Cancelled {
			continue
		}
		if row.CancelOf == nil {
			return nil, errors.New("취소 기록에 대상 주문이 없습니다")
		}
		filled, err := previewFillQuantity(row.Filled, plan.Quantity)
		if err != nil {
			return nil, err
		}
		current, seen := confirmed[*row.CancelOf]
		if !seen || (filled > 0 && (current.filled == 0 || laterCancelFill(row, current.evidence))) {
			confirmed[*row.CancelOf] = confirmation{evidence: row, filled: filled}
		}
	}
	var orders []bracketexec.Order
	var bought, sold int64
	var entries int
	for _, row := range evidence {
		filled, err := previewFillQuantity(row.Filled, plan.Quantity)
		if err != nil {
			return nil, err
		}
		if cancel, ok := confirmed[row.Claim]; ok && row.Leg != bracketjournal.Cancel && row.Status != bracketjournal.Filled {
			row.Status = bracketjournal.Cancelled
			if cancel.filled > 0 && (filled == 0 || laterCancelFill(cancel.evidence, row)) {
				filled = cancel.filled
			}
		}
		o := bracketexec.Order{Claim: row.Claim, Leg: row.Leg, Seq: row.Seq, Status: row.Status,
			ClaimedAt: row.ClaimedAt, Filled: filled, Unsent: row.Unsent}
		switch row.Leg {
		case bracketjournal.Entry:
			entries++
			bought = o.Filled
		case bracketjournal.Target, bracketjournal.Stop:
			if o.Filled > plan.Quantity-sold {
				return nil, errors.New("모의 판정용 누적 매도 수량이 계획 수량을 넘습니다")
			}
			sold += o.Filled
		case bracketjournal.Cancel:
			if row.CancelOf != nil {
				o.CancelOf = *row.CancelOf
			}
			o.Filled = 0 // attributed solely to the closed order
		}
		if o.Leg == bracketjournal.Stop && (o.Status == bracketjournal.Accepted || o.Status == bracketjournal.Partial) {
			price, err := strconv.ParseInt(row.Price, 10, 64)
			if err != nil || price <= 0 {
				return nil, errors.New("모의 판정용 손절 주문 가격이 올바르지 않습니다")
			}
			o.Price = price
		}
		orders = append(orders, o)
	}
	if entries != 1 || sold > bought {
		return nil, errors.New("모의 판정용 진입 클레임 또는 누적 체결 수량이 올바르지 않습니다")
	}
	return orders, nil
}

func previewFillQuantity(raw string, limit int64) (int64, error) {
	filled, ok := new(big.Rat).SetString(raw)
	if !ok || !filled.IsInt() || !filled.Num().IsInt64() || filled.Sign() < 0 || filled.Num().Int64() > limit {
		return 0, errors.New("모의 판정용 체결 수량이 올바르지 않습니다")
	}
	return filled.Num().Int64(), nil
}

func laterCancelFill(candidate, current bracketjournal.OrderEvidence) bool {
	if candidate.FillAt == nil {
		return false
	}
	if current.FillAt == nil || candidate.FillAt.After(*current.FillAt) {
		return true
	}
	return candidate.FillAt.Equal(*current.FillAt) && candidate.FillObservationID != nil &&
		current.FillObservationID != nil && *candidate.FillObservationID > *current.FillObservationID
}
