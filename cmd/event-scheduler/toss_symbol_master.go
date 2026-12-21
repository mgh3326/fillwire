package main

import (
	"context"
	"errors"
	"time"

	"github.com/mgh3326/fillwire/internal/ratebudget"
	"github.com/mgh3326/fillwire/internal/tossflows"
)

type tossTokenSource struct {
	token interface {
		Token(context.Context) (string, error)
		TokenRejected(string)
	}
}

func (s tossTokenSource) AccessToken(ctx context.Context) (string, error) { return s.token.Token(ctx) }
func (s tossTokenSource) TokenRejected(token string)                      { s.token.TokenRejected(token) }

type tossAPIAdapter = tossflows.SymbolMasterClient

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
