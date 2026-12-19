package sourcepool

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/mgh3326/fillwire/internal/ratebudget"
)

var (
	// ErrCircuitOpen reports a request refused because the endpoint or
	// provider circuit is open with a window still to wait out.
	ErrCircuitOpen = errors.New("sourcepool: the endpoint circuit is open")
	// ErrBudgetWait reports a request that would wait past MaxWait for a
	// ratebudget slot.
	ErrBudgetWait = errors.New("sourcepool: no ratebudget slot within the wait limit")
)

// budgetRefusal preserves the limiter's delay while keeping the existing
// source-pool error and failure classification.
type budgetRefusal struct {
	class   error
	refusal *ratebudget.Refusal
}

func (e budgetRefusal) Error() string   { return e.class.Error() }
func (e budgetRefusal) Unwrap() []error { return []error{e.class, e.refusal} }

// budget is the ratebudget handle one Fetch runs under. Every HTTP request an
// adapter sends, continuation pages and token retries included, takes its
// own slot through AcquireRequest and reports its own outcome through
// ObserveRequest. The runner takes the first slot before Fetch starts, so an
// adapter that sends one request and never calls either function is still
// paced and observed.
type budget struct {
	limiter *ratebudget.Limiter
	key     ratebudget.Key
	maxWait time.Duration
	sleep   func(context.Context, time.Duration) error
	before  func() error
	history *HistoryStats

	mu       sync.Mutex
	prepaid  bool // the runner's first slot is not yet used
	open     bool // a slot is held whose request has no outcome yet
	waited   time.Duration
	requests int
	observed int
}

type budgetKey struct{}
type budgetDeadlineKey struct{}

// RequestContext bounds slot admission and page reads, leaving time for
// the source to hand a partial result back to the runner.
func RequestContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if deadline, ok := ctx.Value(budgetDeadlineKey{}).(time.Time); ok {
		return context.WithDeadline(ctx, deadline)
	}
	return context.WithCancel(ctx)
}

func withBudget(ctx context.Context, b *budget) context.Context {
	return context.WithValue(ctx, budgetKey{}, b)
}

// AcquireRequest takes the ratebudget slot for the next HTTP request of the
// Fetch running under ctx, waiting out rate refusals up to the runner's
// MaxWait. Outside a runner (a direct Fetch) it does nothing. A refusal is
// ErrCircuitOpen or ErrBudgetWait; return it as a Local result.
func AcquireRequest(ctx context.Context) error {
	b, ok := ctx.Value(budgetKey{}).(*budget)
	if !ok {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	b.mu.Lock()
	if b.history != nil {
		// A historical read may pace many pages of the same job.
		b.waited = 0
	}
	b.requests++
	if b.prepaid {
		b.prepaid = false
		b.open = true
		b.mu.Unlock()
		return nil
	}
	b.mu.Unlock()
	requestCtx, cancel := RequestContext(ctx)
	defer cancel()
	if err := b.take(requestCtx); err != nil {
		return err
	}
	b.mu.Lock()
	b.open = true
	b.mu.Unlock()
	return nil
}

// ObserveRequest reports the outcome of the HTTP request AcquireRequest
// admitted. A Local result (the process's own failure) records nothing.
func ObserveRequest(ctx context.Context, result Result) {
	b, ok := ctx.Value(budgetKey{}).(*budget)
	if !ok {
		return
	}
	b.mu.Lock()
	b.open = false
	b.observed++
	b.mu.Unlock()
	if result.Local {
		b.limiter.Release(b.key)
		return
	}
	b.limiter.Observe(b.key, ratebudget.Outcome{StatusCode: result.StatusCode, Err: result.Err, RetryAfter: result.RetryAfter, RateLimited: result.RateLimited})
}

// take acquires one slot, sleeping through rate refusals.
func (b *budget) take(ctx context.Context) error {
	deadline, bounded := ctx.Value(budgetDeadlineKey{}).(time.Time)
	var lastRefusal *ratebudget.Refusal
	for {
		if err := ctx.Err(); err != nil {
			if lastRefusal != nil && errors.Is(err, context.DeadlineExceeded) {
				return budgetRefusal{ErrBudgetWait, lastRefusal}
			}
			return err
		}
		if b.before != nil {
			if err := b.before(); err != nil {
				return err
			}
		}
		err := b.limiter.Acquire(b.key)
		if err == nil {
			return nil
		}
		var refusal *ratebudget.Refusal
		if !errors.As(err, &refusal) {
			return err
		}
		if refusal.Code == ratebudget.CodeCircuitOpen && refusal.RetryAfter > 0 {
			return budgetRefusal{ErrCircuitOpen, refusal}
		}
		lastRefusal = refusal
		wait := max(refusal.RetryAfter, time.Millisecond)
		if refusal.RetryAfter == 0 {
			wait = 100 * time.Millisecond
		}
		b.mu.Lock()
		over := wait > b.maxWait-b.waited || bounded && !time.Now().Add(wait).Before(deadline)
		if !over {
			b.waited += wait
		}
		b.mu.Unlock()
		if over {
			return budgetRefusal{ErrBudgetWait, refusal}
		}
		if err := b.sleep(ctx, wait); err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				return budgetRefusal{ErrBudgetWait, refusal}
			}
			return err
		}
	}
}

// finish settles the handle after Fetch: when the adapter observed nothing,
// the final result is the outcome of its one request; a slot still held when
// the caller cancelled or a local guard refused is released without recording
// a broker outcome.
func (b *budget) finish(result Result, cancelled bool) {
	b.mu.Lock()
	open, observed, unused := b.open, b.observed, b.prepaid
	b.open, b.prepaid = false, false
	b.mu.Unlock()
	switch {
	case cancelled || result.Local:
		if open || unused {
			b.limiter.Release(b.key)
		}
	case observed == 0:
		b.limiter.Observe(b.key, ratebudget.Outcome{StatusCode: result.StatusCode, Err: result.Err, RetryAfter: result.RetryAfter, RateLimited: result.RateLimited})
	}
}

// slow settles a Fetch cut off by SlowAfter: the request in flight (or the
// one request of an adapter that does not report per request) counts as a
// broker timeout.
func (b *budget) slow() {
	b.mu.Lock()
	inFlight := b.open || b.prepaid
	b.open, b.prepaid = false, false
	b.mu.Unlock()
	if inFlight {
		b.limiter.Observe(b.key, ratebudget.Outcome{Err: context.DeadlineExceeded})
	}
}

// WithRequestBudget runs a paginated read using one slot per AcquireRequest.
// The callback must report each request via ObserveRequest. The returned
// count includes retries and excludes refused slots.
func WithRequestBudget(ctx context.Context, limiter *ratebudget.Limiter, key ratebudget.Key,
	maxWait time.Duration, sleep func(context.Context, time.Duration) error, before func() error,
	read func(context.Context),
) HistoryStats {
	stats := HistoryStats{}
	b := &budget{limiter: limiter, key: key, maxWait: maxWait, sleep: sleep, before: before, history: &stats}
	read(withBudget(ctx, b))
	b.finish(Result{Local: true}, ctx.Err() != nil)
	stats.Calls = b.observed
	return stats
}

// HistoryStats describes the raw chart response before BuildBars cuts it to
// the requested day. Chart serving does not collect these statistics.
type HistoryStats struct {
	Calls, Pages, Raw, OtherDate int
	Oldest                       string
}

// RecordHistoryPage observes one parsed page, including an empty last page.
func RecordHistoryPage(ctx context.Context, rows []Row, label Label, item Item) {
	b, ok := ctx.Value(budgetKey{}).(*budget)
	if !ok || b.history == nil {
		return
	}
	target := item.From.Format(time.DateOnly)
	stats := b.history
	stats.Pages++
	stats.Raw += len(rows)
	for _, row := range rows {
		at := row.At
		if label == LabelEnd {
			at = at.Add(-time.Minute)
		}
		date := at.In(item.From.Location()).Format(time.DateOnly)
		if date != target {
			stats.OtherDate++
		}
		if stats.Oldest == "" || date < stats.Oldest {
			stats.Oldest = date
		}
	}
}
