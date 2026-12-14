package sourcepool

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/mgh3326/fillwire/internal/ctxwait"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/ratebudget"
)

// Equivalence is one overlap run of a candidate source against KIS. It reads
// every item from both, through the shared ratebudget, and judges the result
// with Compare. The report is evidence for an operator's gate decision; the
// run never changes the gate.
type Equivalence struct {
	Reference  Source
	Candidate  Source
	Limiter    *ratebudget.Limiter
	MinOverlap int
	SlowAfter  time.Duration
	MaxWait    time.Duration
	Sleep      func(context.Context, time.Duration) error
	Now        func() time.Time
}

// Run reads items from both sources and returns the report. A read error is
// recorded in FetchErrors and fails the run: a partial overlap is not proof.
func (e *Equivalence) Run(ctx context.Context, pool Pool, items []Item) (Report, error) {
	if e.Reference == nil || e.Candidate == nil || e.Limiter == nil {
		return Report{}, fmt.Errorf("%w: equivalence run needs both sources and a limiter", ErrConfig)
	}
	if e.Reference.Name() != ReferenceSource || e.Reference.Host() != HostLive {
		return Report{}, fmt.Errorf("%w: the reference must be %s on its live host", ErrConfig, ReferenceSource)
	}
	if !Serves(e.Candidate, pool) || !Serves(e.Reference, pool) {
		return Report{}, fmt.Errorf("%w: both sources must serve pool %s", ErrConfig, pool)
	}
	slow, wait, sleep := e.SlowAfter, e.MaxWait, e.Sleep
	if slow <= 0 {
		slow = DefaultSlowAfter
	}
	if wait <= 0 {
		wait = DefaultMaxWait
	}
	if sleep == nil {
		sleep = ctxwait.Sleep
	}
	var reference, candidate []marketminute.Bar
	var fetchErrors []string
	for _, item := range items {
		if item.Pool != pool {
			return Report{}, fmt.Errorf("%w: item %s is not in pool %s", ErrConfig, item.Key(), pool)
		}
		if err := item.Validate(); err != nil {
			return Report{}, err
		}
		refBars, refFailure, refErr := fetchBudgeted(ctx, e.Limiter, e.Reference, item, slow, wait, sleep, nil)
		candBars, candFailure, candErr := fetchBudgeted(ctx, e.Limiter, e.Candidate, item, slow, wait, sleep, nil)
		if err := ctx.Err(); err != nil {
			return Report{}, err
		}
		if refFailure != "" || candFailure != "" {
			fetchErrors = append(fetchErrors, fmt.Sprintf("%s %s: reference=%s candidate=%s", item.Symbol, item.From.UTC().Format(time.RFC3339), reportFailure(refFailure, refErr), reportFailure(candFailure, candErr)))
			continue
		}
		reference = append(reference, refBars...)
		candidate = append(candidate, candBars...)
	}
	report := Compare(e.Candidate.Name(), e.Candidate.Host(), pool, reference, candidate, e.MinOverlap)
	report.FetchErrors = fetchErrors
	if len(fetchErrors) > 0 {
		report.Verdict = VerdictFail
		report.Reasons = append(report.Reasons, fmt.Sprintf("%d items could not be read from both sources", len(fetchErrors)))
	}
	now := time.Now
	if e.Now != nil {
		now = e.Now
	}
	report.GeneratedAt = now().UTC()
	return report, nil
}

func reportFailure(failure string, err error) string {
	if failure == "" {
		return "ok"
	}
	var diagnostic interface {
		DiagnosticStage() string
		DiagnosticClass() string
	}
	if errors.As(err, &diagnostic) {
		return fmt.Sprintf("%s stage=%s error_class=%s", failure, diagnostic.DiagnosticStage(), diagnostic.DiagnosticClass())
	}
	return failure
}

func orNone(class string) string {
	if class == "" {
		return "ok"
	}
	return class
}
