package sourcepool

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"sort"
	"time"

	"github.com/mgh3326/fillwire/internal/ctxwait"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/ratebudget"
)

// Defaults for Runner.
const (
	DefaultSlowAfter = 20 * time.Second
	DefaultMaxWait   = 30 * time.Second
)

// Failure classes a source is removed from a pass for. They never carry a
// broker message.
const (
	FailError       = "fetch_error"
	FailSlow        = "slow"
	FailCircuitOpen = "circuit_open"
	FailBudget      = "budget_wait"
	FailWrongBars   = "wrong_bars"
	FailIncomplete  = "incomplete"
)

// Runner shards items across the sources the gate admits for a pool.
type Runner struct {
	Gate    *Gate
	Limiter *ratebudget.Limiter
	Sources []Source
	Sink    marketminute.Sink
	// SlowAfter bounds one Fetch. A source that takes longer is cancelled,
	// its late result is discarded, and the rest of its shard moves on.
	SlowAfter time.Duration
	// MaxWait bounds how long one item waits out ratebudget refusals before
	// its source counts as out of budget for the pass.
	MaxWait time.Duration
	// ReadDeadline limits all source work, including fallbacks, while the
	// caller's context is still available for delivering verified bars.
	ReadDeadline time.Time
	// Horizon is the refill horizon of Weight. Zero takes DefaultHorizon.
	Horizon time.Duration
	Sleep   func(context.Context, time.Duration) error
	Logger  *slog.Logger
}

// RunReport summarises one pass.
type RunReport struct {
	Pool  Pool `json:"pool"`
	Items int  `json:"items"`
	// Delivered and Bars count items and bars per source that produced them.
	Delivered map[string]int `json:"delivered"`
	Bars      map[string]int `json:"bars"`
	// Reassigned counts items moved off a failed source to another.
	Reassigned int `json:"reassigned"`
	// Removed names each source taken out of the pass and why.
	Removed map[string]string `json:"removed,omitempty"`
	// Unserved are item keys no admitted source could serve.
	Unserved []string `json:"unserved,omitempty"`
	// UnservedBudget lists still-unserved items that encountered a budget refusal.
	UnservedBudget []string `json:"unserved_budget,omitempty"`
	// BudgetRetryAfter is the earliest known delay for still-unserved work.
	BudgetRetryAfter time.Duration `json:"-"`
	// UnservedTimeout indicates a timeout on a source for still-unserved work.
	UnservedTimeout bool `json:"-"`
	// FeedDelay is the longest feed delay among the sources that delivered
	// items.
	FeedDelay time.Duration `json:"-"`
}

type delivery struct {
	index  int
	source string
	bars   []marketminute.Bar
}

type shardResult struct {
	source    string
	delivered []delivery
	orphans   []int
	failure   string
	err       error
	partial   delivery
}

// Run reads every item of pool once. Each admitted source gets a contiguous
// share of the items in proportion to its Weight and works through it on its
// own goroutine. When a source fails, is too slow, or runs out of budget, its
// unfinished items are shared again among the sources still healthy, until
// every item is delivered or no source is left. Bars are written to the sink
// in item order after each wave, so a minute is delivered once, from the one
// source that served it, and every bar names that source.
func (r *Runner) Run(ctx context.Context, pool Pool, items []Item) (RunReport, error) {
	report := RunReport{Pool: pool, Items: len(items), Delivered: map[string]int{}, Bars: map[string]int{}, Removed: map[string]string{}}
	if r.Gate == nil || r.Limiter == nil || r.Sink == nil {
		return report, fmt.Errorf("%w: runner needs a gate, a limiter and a sink", ErrConfig)
	}
	for _, item := range items {
		if item.Pool != pool {
			return report, fmt.Errorf("%w: item %s is not in pool %s", ErrConfig, item.Key(), pool)
		}
		if err := item.Validate(); err != nil {
			return report, err
		}
	}
	if err := refuseOverlaps(items); err != nil {
		return report, err
	}
	healthy := r.admitted(pool)
	if len(healthy) == 0 {
		return report, ErrNoSource
	}
	delays := make(map[string]time.Duration, len(healthy))
	for _, source := range healthy {
		delays[source.Name()] = FeedDelay(source, pool)
	}
	pending := make([]int, len(items))
	for index := range pending {
		pending[index] = index
	}
	workCtx := ctx
	if !r.ReadDeadline.IsZero() {
		var cancel context.CancelFunc
		workCtx, cancel = context.WithDeadline(ctx, r.ReadDeadline)
		defer cancel()
		// Give paginated sources time to convert and return a partial response.
		reserve := min(25*time.Millisecond, max(0, time.Until(r.ReadDeadline)/8))
		workCtx = context.WithValue(workCtx, budgetDeadlineKey{}, r.ReadDeadline.Add(-reserve))
	}
	budgetDenied := make(map[int]time.Duration)
	timedOut := make(map[int]bool)
	partials := make(map[int]shardResult)
	for wave := 0; len(pending) > 0 && len(healthy) > 0; wave++ {
		waveItems := make([]Item, len(pending))
		for position, index := range pending {
			waveItems[position] = items[index]
		}
		names := make([]string, len(healthy))
		weights := make(map[string]float64, len(healthy))
		for position, source := range healthy {
			names[position] = source.Name()
			if key, err := source.Key(waveItems[0]); err == nil {
				weights[source.Name()] = Weight(r.Limiter, key, r.horizon())
			}
		}
		shards := Assign(waveItems, names, weights)
		// Map each shard back to the original item indexes.
		indexOf := make(map[string][]int, len(shards))
		next := 0
		for _, name := range names {
			count := len(shards[name])
			indexOf[name] = pending[next : next+count]
			next += count
		}

		results := make(chan shardResult, len(healthy))
		for _, source := range healthy {
			go func(source Source, indexes []int) {
				results <- r.work(workCtx, source, items, indexes)
			}(source, indexOf[source.Name()])
		}
		var deliveries []delivery
		var orphans []int
		failed := map[string]bool{}
		for range healthy {
			result := <-results
			deliveries = append(deliveries, result.delivered...)
			if result.failure != "" {
				failed[result.source] = true
				report.Removed[result.source] = result.failure
				orphans = append(orphans, result.orphans...)
				if result.failure == FailBudget || result.failure == FailCircuitOpen {
					var refusal *ratebudget.Refusal
					var delay time.Duration
					if errors.As(result.err, &refusal) {
						delay = refusal.RetryAfter
					}
					for _, index := range result.orphans {
						budgetDenied[index] = earlierRetry(budgetDenied[index], delay)
					}
				}
				if result.failure == FailSlow {
					for _, index := range result.orphans {
						timedOut[index] = true
					}
				}
				if len(result.partial.bars) > 0 {
					partials[result.partial.index] = result
				}
				r.logger().Warn("source pool removed a source for this pass", "pool", pool, "source", result.source, "class", result.failure, "items_moved", len(result.orphans))
			}
		}
		if err := ctx.Err(); err != nil {
			return report, err
		}
		sort.Slice(deliveries, func(i, j int) bool { return deliveries[i].index < deliveries[j].index })
		for _, delivered := range deliveries {
			for _, bar := range delivered.bars {
				if err := r.Sink.Write(ctx, bar); err != nil {
					return report, err
				}
			}
			report.Bars[delivered.source] += len(delivered.bars)
			report.Delivered[delivered.source]++
			report.FeedDelay = max(report.FeedDelay, delays[delivered.source])
		}
		kept := healthy[:0]
		for _, source := range healthy {
			if !failed[source.Name()] {
				kept = append(kept, source)
			}
		}
		healthy = kept
		sort.Ints(orphans)
		if len(orphans) > 0 && len(healthy) > 0 {
			report.Reassigned += len(orphans)
		}
		pending = orphans
	}
	for _, index := range pending {
		key := items[index].Key()
		report.Unserved = append(report.Unserved, key)
		if delay, denied := budgetDenied[index]; denied {
			report.UnservedBudget = append(report.UnservedBudget, key)
			report.BudgetRetryAfter = earlierRetry(report.BudgetRetryAfter, delay)
		}
		report.UnservedTimeout = report.UnservedTimeout || timedOut[index]
		if result, ok := partials[index]; ok {
			for _, bar := range result.partial.bars {
				if err := r.Sink.Write(ctx, bar); err != nil {
					return report, err
				}
			}
			report.Bars[result.source] += len(result.partial.bars)
		}
	}
	return report, nil
}

// Exhausted returns the Unserved keys the report shows every source was really
// asked about, answered, and could not serve. It is conservative, because the
// report does not say why one item stayed unserved:
//
//   - every removed source must have answered that its read was incomplete; an
//     error, a budget or circuit refusal or a timeout anywhere in the pass
//     leaves nothing;
//   - a removed source hands back the items after the failed one unasked, so
//     only a one-item pass, or the first unserved item of a one-source pass,
//     is known to have been asked.
func (r RunReport) Exhausted() []string {
	if len(r.Unserved) == 0 || len(r.Removed) == 0 || r.UnservedTimeout {
		return nil
	}
	for _, why := range r.Removed {
		if why != FailIncomplete {
			return nil
		}
	}
	var asked []string
	switch {
	case r.Items == 1:
		asked = r.Unserved
	case len(r.Removed) == 1:
		asked = r.Unserved[:1]
	}
	var out []string
	for _, key := range asked {
		if !slices.Contains(r.UnservedBudget, key) {
			out = append(out, key)
		}
	}
	return out
}

func earlierRetry(a, b time.Duration) time.Duration {
	if a <= 0 || b <= 0 {
		return max(a, b)
	}
	return min(a, b)
}

// refuseOverlaps rejects two items of one venue and symbol whose windows
// overlap: each would write the shared minutes, possibly from different
// sources.
func refuseOverlaps(items []Item) error {
	byInstrument := map[string][]Item{}
	for _, item := range items {
		key := item.Venue + "|" + item.Symbol
		for _, other := range byInstrument[key] {
			if item.From.Before(other.To) && other.From.Before(item.To) {
				return fmt.Errorf("%w: items %s and %s overlap", ErrConfig, other.Key(), item.Key())
			}
		}
		byInstrument[key] = append(byInstrument[key], item)
	}
	return nil
}

func (r *Runner) admitted(pool Pool) []Source {
	var out []Source
	for _, source := range r.Sources {
		if r.Gate.Admitted(source, pool) {
			out = append(out, source)
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		if (out[i].Name() == ReferenceSource) != (out[j].Name() == ReferenceSource) {
			return out[i].Name() == ReferenceSource
		}
		return out[i].Name() < out[j].Name()
	})
	return out
}

// work serves one shard in order. On the first failure it stops and hands
// back the failed item and every item it did not start.
func (r *Runner) work(ctx context.Context, source Source, items []Item, indexes []int) shardResult {
	result := shardResult{source: source.Name()}
	for position, index := range indexes {
		var retainPartial bool
		bars, failure, err := fetchBudgeted(ctx, r.Limiter, source, items[index], r.slowAfter(), r.maxWait(), r.sleep(), &retainPartial)
		if failure != "" {
			result.failure = failure
			result.err = err
			if retainPartial {
				result.partial = delivery{index: index, source: source.Name(), bars: bars}
			}
			result.orphans = append([]int(nil), indexes[position:]...)
			return result
		}
		result.delivered = append(result.delivered, delivery{index: index, source: source.Name(), bars: bars})
	}
	return result
}

// fetchBudgeted is the one read path every caller shares. It takes the first
// ratebudget slot (waiting out rate refusals up to maxWait) and runs Fetch
// under a slowAfter deadline on its own goroutine, with a budget handle in
// its context so every further HTTP request of the read takes and reports
// its own slot (AcquireRequest, ObserveRequest). It then checks that every
// bar belongs to the item, drops bars outside the pool's session segments,
// and stamps the source on each bar.
//
// A caller cancellation is never recorded as a broker failure: the held slot
// is released instead, so cancelled passes cannot open a healthy circuit.
func fetchBudgeted(ctx context.Context, limiter *ratebudget.Limiter, source Source, item Item, slowAfter, maxWait time.Duration, sleep func(context.Context, time.Duration) error, retainPartial *bool) ([]marketminute.Bar, string, error) {
	key, err := source.Key(item)
	if err != nil {
		return nil, FailError, err
	}
	handle := &budget{limiter: limiter, key: key, maxWait: maxWait, sleep: sleep}
	requestCtx, cancelRequest := RequestContext(ctx)
	err = handle.take(requestCtx)
	cancelRequest()
	if err != nil {
		return nil, failureOf(err), err
	}
	handle.prepaid = true
	callCtx, cancel := context.WithTimeout(withBudget(ctx, handle), slowAfter)
	defer cancel()
	done := make(chan Result, 1)
	go func() { done <- source.Fetch(callCtx, item) }()
	var response Result
	select {
	case response = <-done:
	case <-callCtx.Done():
		// The source may still answer; that answer is dropped so the item
		// is served once, by whichever source takes it next.
		if ctx.Err() != nil {
			handle.finish(Result{}, true)
			return nil, failureOf(ctx.Err()), ctx.Err()
		}
		handle.slow()
		return nil, FailSlow, context.DeadlineExceeded
	}
	if ctx.Err() != nil {
		handle.finish(response, true)
		return nil, failureOf(ctx.Err()), ctx.Err()
	}
	handle.finish(response, false)
	failure := failureOf(response.Err)
	switch {
	case response.RateLimited || response.StatusCode == http.StatusTooManyRequests:
		failure = FailBudget
		if response.Err == nil {
			response.Err = ErrBudgetWait
		}
	case errors.Is(response.Err, context.DeadlineExceeded):
		failure = FailSlow
	}
	if response.Incomplete && response.Err == nil {
		failure, response.Err = FailIncomplete, ErrIncomplete
	}
	partial := retainPartial != nil && response.Partial && len(response.Bars) > 0 && response.Err != nil
	if response.Err != nil && !partial {
		return nil, failure, response.Err
	}
	bars := make([]marketminute.Bar, 0, len(response.Bars))
	for _, bar := range response.Bars {
		if bar.Symbol != item.Symbol || bar.Venue != item.Venue || bar.TimeUTC.Before(item.From) || !bar.TimeUTC.Before(item.To) {
			return nil, FailWrongBars, ErrMalformed
		}
		if !item.Pool.AcceptsSegment(bar.SessionSegment) {
			// An extended-hours or unlabelled minute of a regular-session
			// venue is not this pool's bar.
			continue
		}
		bar.Source = source.Name()
		bars = append(bars, bar)
	}
	if partial {
		*retainPartial = true
		return bars, failure, response.Err
	}
	return bars, "", nil
}

func failureOf(err error) string {
	switch {
	case errors.Is(err, ErrCircuitOpen):
		return FailCircuitOpen
	case errors.Is(err, ErrBudgetWait):
		return FailBudget
	case errors.Is(err, context.DeadlineExceeded):
		return FailSlow
	default:
		return FailError
	}
}

func (r *Runner) slowAfter() time.Duration {
	if r.SlowAfter > 0 {
		return r.SlowAfter
	}
	return DefaultSlowAfter
}

func (r *Runner) maxWait() time.Duration {
	if r.MaxWait > 0 {
		return r.MaxWait
	}
	return DefaultMaxWait
}

func (r *Runner) horizon() time.Duration {
	if r.Horizon > 0 {
		return r.Horizon
	}
	return DefaultHorizon
}

func (r *Runner) sleep() func(context.Context, time.Duration) error {
	if r.Sleep != nil {
		return r.Sleep
	}
	return ctxwait.Sleep
}

func (r *Runner) logger() *slog.Logger {
	if r.Logger != nil {
		return r.Logger
	}
	return slog.Default()
}
