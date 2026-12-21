package tossflows

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/mgh3326/fillwire/internal/tossapi"
)

// SymbolMasterClient exposes only the stock and price reads needed by the
// symbol-master collector through the gatewayd-backed Toss read boundary.
type SymbolMasterClient struct{ stocks, prices *tossapi.FlowClient }

func NewSymbolMasterClient(tokens tossapi.TokenProvider, stockLimiter, priceLimiter tossapi.Limiter) *SymbolMasterClient {
	return &SymbolMasterClient{
		stocks: tossapi.NewFlowClient(tokens, tossapi.WithLimiter(stockLimiter)),
		prices: tossapi.NewFlowClient(tokens, tossapi.WithLimiter(priceLimiter)),
	}
}

func (c *SymbolMasterClient) Stocks(ctx context.Context, symbols []string) (json.RawMessage, error) {
	return symbolMasterRetry(ctx, func() (json.RawMessage, error) { return c.stocks.Stocks(ctx, symbols) })
}

func (c *SymbolMasterClient) Prices(ctx context.Context, symbols []string) (json.RawMessage, error) {
	return symbolMasterRetry(ctx, func() (json.RawMessage, error) { return c.prices.Prices(ctx, symbols) })
}

func symbolMasterRetry(ctx context.Context, call func() (json.RawMessage, error)) (json.RawMessage, error) {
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
