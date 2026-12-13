package ussrc

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/sourcepool"
)

// Minutes is the 1m Fetcher: it reads a span through the source pool.
type Minutes struct {
	// Runner carries the gate, the shared limiter, the sources and the
	// pool's timing (SlowAfter, MaxWait, Horizon). Its Sink is replaced per
	// fill, so one Minutes serves every request.
	Runner   sourcepool.Runner
	Calendar *marketminute.Calendar
	// Now is the clock of AsOf; nil is time.Now.
	Now func() time.Time
}

var _ chartapi.Fetcher = (*Minutes)(nil)

// Source names the upstream in responses and logs.
func (m *Minutes) Source() string { return "us-source-pool" }

func (m *Minutes) now() time.Time {
	if m.Now != nil {
		return m.Now().UTC()
	}
	return time.Now().UTC()
}

// FillError is a fill the pool could not finish: some items stayed unserved.
type FillError struct {
	Pool sourcepool.Pool
	// Items counts the pool items of the fill; Unserved lists the keys of
	// those no admitted source served.
	Items    int
	Unserved []string
	// Removed names each source taken out of the pass and why.
	Removed map[string]string
}

func (e *FillError) Error() string {
	reasons := make([]string, 0, len(e.Removed))
	for source, why := range e.Removed {
		reasons = append(reasons, source+": "+why)
	}
	sort.Strings(reasons)
	return fmt.Sprintf("ussrc: %d of %d %s items not served (%s)", len(e.Unserved), e.Items, e.Pool, strings.Join(reasons, ", "))
}

// RateLimited is true when every source the pass lost was lost to its rate
// budget or an open circuit: the fill then reports rate_limited, as for a
// local budget refusal.
func (e *FillError) RateLimited() bool {
	if len(e.Removed) == 0 {
		return false
	}
	for _, why := range e.Removed {
		if why != sourcepool.FailBudget && why != sourcepool.FailCircuitOpen {
			return false
		}
	}
	return true
}

// collector keeps the bars the runner writes.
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

// waitLimit is how long the pool may wait on a rate refusal: its own MaxWait,
// cut to what is left of the request's wait bound. It is never zero (a zero
// MaxWait would take the pool's 30 second default); a refusal longer than it is
// reported at once, not slept through.
func waitLimit(ctx context.Context, configured time.Duration) time.Duration {
	if configured <= 0 {
		configured = sourcepool.DefaultMaxWait
	}
	if deadline, ok := chartapi.WaitDeadline(ctx); ok {
		if left := time.Until(deadline); left < configured {
			configured = left
		}
	}
	return max(configured, time.Millisecond)
}

// Fetch implements chartapi.Fetcher.
func (m *Minutes) Fetch(ctx context.Context, s chartapi.Series, r chartapi.Range) (chartapi.Fetched, error) {
	pool, ok := PoolOf(s.Venue)
	if s.Market != Market || s.Interval != chartapi.Interval1m || !ok {
		return chartapi.Fetched{}, fmt.Errorf("%w: %s", ErrSeries, s.Key())
	}
	if m.Calendar == nil {
		return chartapi.Fetched{}, fmt.Errorf("%w: the US minute fetcher needs a calendar", sourcepool.ErrConfig)
	}
	fetched := chartapi.Fetched{AsOf: m.now()}
	schedule := MinuteSchedule{Calendar: m.Calendar, Day: pool == sourcepool.PoolUSDay}
	var items []sourcepool.Item
	for _, window := range schedule.Windows(r.From, r.Until) {
		from, to := ceilMinute(laterOf(window[0], r.From)), earlierOf(window[1], r.Until)
		if !from.Before(to) {
			continue
		}
		items = append(items, sourcepool.Item{Pool: pool, Symbol: s.Symbol, Venue: s.Venue, From: from, To: to})
	}
	if len(items) == 0 {
		// No session minute in the span: nothing is expected, nothing to read.
		fetched.Covered = []chartapi.Range{r}
		return fetched, nil
	}

	sink := &collector{}
	run := m.Runner
	run.Sink = sink
	run.MaxWait = waitLimit(ctx, run.MaxWait)
	report, err := run.Run(ctx, pool, items)
	sink.mu.Lock()
	for _, bar := range sink.bars {
		fetched.Bars = append(fetched.Bars, convert(bar))
	}
	sink.mu.Unlock()
	sort.Slice(fetched.Bars, func(i, j int) bool { return fetched.Bars[i].Time.Before(fetched.Bars[j].Time) })
	if err != nil {
		return fetched, err
	}
	if len(report.Unserved) == 0 {
		fetched.Covered = []chartapi.Range{r}
		return fetched, nil
	}
	unserved := make(map[string]bool, len(report.Unserved))
	for _, key := range report.Unserved {
		unserved[key] = true
	}
	for _, item := range items {
		if !unserved[item.Key()] {
			fetched.Covered = append(fetched.Covered, chartapi.Range{From: item.From, Until: item.To})
		}
	}
	return fetched, &FillError{Pool: pool, Items: len(items), Unserved: report.Unserved, Removed: report.Removed}
}

// convert turns a pool bar into the API's bar. The first receipt is the page
// receipt the source stamped; a source that did not (zero) leaves it unset, and
// chartstore writes such a bar as a cache fill without receipt evidence.
func convert(bar marketminute.Bar) chartapi.Bar {
	out := chartapi.Bar{
		Time: bar.TimeUTC.UTC(), Open: bar.Open, High: bar.High, Low: bar.Low, Close: bar.Close,
		Volume: bar.Volume, Source: bar.Source, Closed: true,
	}
	if bar.Value != nil {
		out.Value = *bar.Value
	}
	if !bar.ReceivedAt.IsZero() {
		out.FirstReceivedAt = bar.ReceivedAt.UTC()
	}
	return out
}
