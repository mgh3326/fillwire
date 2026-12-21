package main

import (
	"context"
	"time"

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
		if d.Claimed {
			previews = append(previews, bracketjournal.Preview{
				PlanID: d.Plan.Key.ID, Version: d.Plan.Key.Version, At: at,
				Kind: "wait", Reason: string(bracketexec.ClaimedVersionNotJudged),
			})
			continue
		}
		var session bracketexec.Session
		if calendar != nil {
			session.Open, session.Close, _ = calendar.KRRegularBounds(at)
		}
		in := bracketexec.Input{Now: at, Session: session}
		if read != nil && session.Contains(at) && at.Before(d.Plan.ValidUntil) {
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
		result := bracketexec.Decide(bracketexec.Episode{Plan: d.Plan}, in)
		if calendar == nil && result.Reason == bracketexec.SessionClosed {
			result.Reason = bracketexec.CalendarUnavailable
		}
		previews = append(previews, previewRecord(d.Plan, in, result))
	}
	return previews, nil
}

func previewRecord(plan bracketexec.Plan, in bracketexec.Input, result bracketexec.TickDecision) bracketjournal.Preview {
	out := bracketjournal.Preview{
		PlanID: plan.Key.ID, Version: plan.Key.Version, At: in.Now, Kind: "wait", Reason: string(result.Reason),
		TargetPrice: plan.Target, StopPrice: plan.Stop,
	}
	if q := in.Quote; q != nil && !q.At.IsZero() && q.Bid > 0 && q.Ask > q.Bid {
		out.QuoteAt, out.Bid, out.Ask = &q.At, q.Bid, q.Ask
	}
	for _, action := range result.Actions {
		if action.Kind == bracketexec.Place && action.Leg == bracketjournal.Entry {
			out.Kind, out.Quantity, out.Price = "would_enter", action.Qty, action.Price
		}
	}
	return out
}
