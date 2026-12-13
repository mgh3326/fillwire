package krsrc

import (
	"context"
	"errors"

	"github.com/mgh3326/fillwire/internal/ratebudget"
	"sync"

	"github.com/mgh3326/fillwire/internal/marketminute"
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
	report, err := run.Run(ctx, pool, items)
	if err != nil {
		return MinuteRead{}, err
	}
	read := MinuteRead{Bars: sink.bars, Unserved: report.Unserved}
	if p.ReportRateLimit && len(report.Unserved) > 0 && len(report.Removed) > 0 {
		limited := true
		for _, why := range report.Removed {
			if why != sourcepool.FailBudget && why != sourcepool.FailCircuitOpen {
				limited = false
				break
			}
		}
		if limited {
			read.RateLimit = &ratebudget.Refusal{Code: ratebudget.CodeRateLimited}
		}
	}
	return read, nil
}
