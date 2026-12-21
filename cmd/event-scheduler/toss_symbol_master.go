package main

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/mgh3326/fillwire/internal/quote"
	"github.com/mgh3326/fillwire/internal/ratebudget"
	"github.com/mgh3326/fillwire/internal/tossapi"
)

type tossTokenSource struct{ token *quote.FetchedToken }

func (s tossTokenSource) AccessToken(ctx context.Context) (string, error) { return s.token.Token(ctx) }

type tossAPIAdapter struct{ stocks, prices *tossapi.Client }

func (a *tossAPIAdapter) Stocks(ctx context.Context, symbols []string) (json.RawMessage, error) {
	return tossRetry(ctx, func() (json.RawMessage, error) { return a.stocks.Stocks(ctx, symbols) })
}
func (a *tossAPIAdapter) Prices(ctx context.Context, symbols []string) (json.RawMessage, error) {
	return tossRetry(ctx, func() (json.RawMessage, error) { return a.prices.Prices(ctx, symbols) })
}

func tossRetry(ctx context.Context, call func() (json.RawMessage, error)) (json.RawMessage, error) {
	backoff := [...]time.Duration{5 * time.Second, 15 * time.Second, 30 * time.Second}
	for attempt := 0; ; attempt++ {
		payload, err := call()
		if err == nil || !errors.Is(err, tossapi.ErrTransportFailure) || attempt == len(backoff) {
			return payload, err
		}
		timer := time.NewTimer(backoff[attempt])
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		}
	}
}

type tossGroupBudget struct {
	limiter *ratebudget.Limiter
	key     ratebudget.Key
}

func (b tossGroupBudget) Wait(ctx context.Context) error {
	for ctx.Err() == nil {
		err := b.limiter.Acquire(b.key)
		var refusal *ratebudget.Refusal
		if !errors.As(err, &refusal) || refusal.RetryAfter <= 0 {
			return err
		}
		timer := time.NewTimer(refusal.RetryAfter)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}
	}
	return ctx.Err()
}

func tossSymbolMasterBudget() (*ratebudget.Limiter, error) {
	return ratebudget.New(ratebudget.Config{
		ResearchShare: 1,
		Providers: []ratebudget.Provider{{Name: "toss", AccountRef: "live-readonly", Limit: ratebudget.Limit{Rate: 20, Burst: 5}, Endpoints: []ratebudget.Endpoint{
			{Name: "STOCK|/api/v1/stocks", Limit: ratebudget.Limit{Rate: 4, Burst: 1}},
			{Name: "MARKET_DATA|/api/v1/prices", Limit: ratebudget.Limit{Rate: 10, Burst: 1}},
		}}},
	})
}
