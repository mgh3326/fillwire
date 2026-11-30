package chartapi

import (
	"context"
	"errors"
	"time"

	"github.com/mgh3326/fillwire/internal/ratebudget"
)

// Budget paces upstream requests through the shared ratebudget limiter. One
// Budget serves every adapter; each upstream is its own provider there, so a
// slow or limited source never spends another source's budget.
type Budget struct {
	Limiter *ratebudget.Limiter
	// Sleep waits d or until ctx ends; nil uses a timer.
	Sleep func(ctx context.Context, d time.Duration) error
}

// Wait takes one request slot for key. A refusal waits for its RetryAfter and
// tries again, unless the wait would pass the context deadline: then it
// returns the refusal at once, so a request answers not_collected instead of
// sleeping past its latency bound.
func (b *Budget) Wait(ctx context.Context, key ratebudget.Key) error {
	for {
		err := b.Limiter.Acquire(key)
		if err == nil {
			return nil
		}
		var refusal *ratebudget.Refusal
		if !errors.As(err, &refusal) {
			return err
		}
		wait := refusal.RetryAfter
		if wait <= 0 {
			wait = 10 * time.Millisecond
		}
		if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) < wait {
			return err
		}
		if err := b.sleep(ctx, wait); err != nil {
			return err
		}
	}
}

// Observe reports one request's outcome to the limiter.
func (b *Budget) Observe(key ratebudget.Key, outcome ratebudget.Outcome) {
	b.Limiter.Observe(key, outcome)
}

func (b *Budget) sleep(ctx context.Context, d time.Duration) error {
	if b.Sleep != nil {
		return b.Sleep(ctx, d)
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
