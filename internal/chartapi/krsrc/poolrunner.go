package krsrc

import (
	"context"
	"errors"
	"sync"

	"github.com/mgh3326/fillwire/internal/chartapi"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/ratebudget"
	"github.com/mgh3326/fillwire/internal/sourcepool"
)

// PoolRunner reads minute items through a sourcepool.Runner: the pool's KIS
// reference plus the sources the gate admits for it. The runner's budget
// handling is the chart API's: it waits for a source's rate budget up to its
// MaxWait, then moves the rest of that source's shard to another admitted
// source, and an item no source can serve is reported unserved (the chart
// answers those minutes not_collected). Nothing here retries a pass.
type PoolRunner struct {
	// Runner supplies the gate, limiter, sources and bounds. Its Sink is
	// ignored: each call collects into its own sink, so concurrent fills
	// never share bars.
	Runner *sourcepool.Runner
	// ReportRateLimit exposes unserved budget refusals to chart-api serve.
	ReportRateLimit bool
}

var _ MinuteReader = PoolRunner{}

// collector is the per-call sink.
type collector struct {
	mu   sync.Mutex
	bars []marketminute.Bar
}

func (c *collector) Write(_ context.Context, bar marketminute.Bar) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.bars = append(c.bars, bar)
	return nil
}

// ReadMinutes runs one pass over items.
func (p PoolRunner) ReadMinutes(ctx context.Context, pool sourcepool.Pool, items []sourcepool.Item) (MinuteRead, error) {
	if p.Runner == nil {
		return MinuteRead{}, errors.New("krsrc: no source pool runner")
	}
	sink := &collector{}
	run := *p.Runner
	run.Sink = sink
	if deadline, ok := chartapi.FillReadDeadline(ctx); ok {
		run.ReadDeadline = deadline
	}
	report, err := run.Run(ctx, pool, items)
	if err != nil {
		return MinuteRead{}, err
	}
	read := MinuteRead{Bars: sink.bars, Unserved: report.Unserved, Exhausted: report.Exhausted()}
	if p.ReportRateLimit && len(report.UnservedBudget) > 0 {
		read.RateLimit = &ratebudget.Refusal{Code: ratebudget.CodeRateLimited, RetryAfter: report.BudgetRetryAfter}
	}
	return read, nil
}
