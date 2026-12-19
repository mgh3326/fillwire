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

type waitBoundKey struct{}

// WithWaitBound marks ctx with the instant a caller stops waiting for the
// answer. A fill runs on its own longer deadline (so its writes finish), but
// Budget.Wait does not sleep on a refusal past this bound: the request then
// reports rate_limited instead of timing out behind a cooldown.
func WithWaitBound(ctx context.Context, bound time.Time) context.Context {
	return context.WithValue(ctx, waitBoundKey{}, bound)
}

// FillReadDeadline leaves a portion of the background fill for its writer.
func FillReadDeadline(ctx context.Context) (time.Time, bool) {
	deadline, ok := ctx.Deadline()
	if !ok {
		return time.Time{}, false
	}
	return deadline.Add(-min(25*time.Millisecond, max(0, time.Until(deadline)/8))), true
}

// waitDeadline is the earlier of ctx's deadline and its wait bound.
func waitDeadline(ctx context.Context) (time.Time, bool) {
	deadline, ok := ctx.Deadline()
	if bound, has := ctx.Value(waitBoundKey{}).(time.Time); has && (!ok || bound.Before(deadline)) {
		return bound, true
	}
	return deadline, ok
}

// Wait takes one request slot for key. A refusal waits for its RetryAfter and
// tries again, unless the wait would pass the context deadline or its wait
// bound (WithWaitBound): then it returns the refusal at once, so a request
// answers rate_limited instead of sleeping past its latency bound.
func (b *Budget) Wait(ctx context.Context, key ratebudget.Key) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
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
		if deadline, ok := waitDeadline(ctx); ok && time.Until(deadline) < wait {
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
