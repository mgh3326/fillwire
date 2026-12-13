package sourcepool

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/mgh3326/fillwire/internal/ctxwait"
	"github.com/mgh3326/fillwire/internal/ratebudget"
)

// Defaults for CrossChecker.
const (
	DefaultSampleSize  = 2
	DefaultDemoteAfter = 3
)

// Cross-check sample results, the closed label set of the metric.
const (
	CrossMatch    = "match"
	CrossMismatch = "mismatch"
	CrossError    = "error"
	// CrossNoOverlap: neither source had a closed bar in the window, so the
	// sample proves nothing either way and leaves the streak alone.
	CrossNoOverlap = "no_overlap"
)

// CrossMetrics counts cross-check samples per source, pool and result, and
// demotions per source and pool. Register Collectors on the caller's
// registry; nothing registers on the process default.
type CrossMetrics struct {
	samples *prometheus.CounterVec
	demoted *prometheus.CounterVec
	mu      sync.Mutex
	counts  map[string]int
}

// NewCrossMetrics builds the two counters.
func NewCrossMetrics() *CrossMetrics {
	return &CrossMetrics{
		samples: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "sourcepool_crosscheck_samples_total",
			Help: "Cross-check samples of a source against KIS by source, pool and result (match, mismatch, error).",
		}, []string{"source", "pool", "result"}),
		demoted: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "sourcepool_demotions_total",
			Help: "Sources demoted from a pool after repeated cross-check mismatches.",
		}, []string{"source", "pool"}),
		counts: map[string]int{},
	}
}

// Collectors returns the counters to register.
func (m *CrossMetrics) Collectors() []prometheus.Collector {
	return []prometheus.Collector{m.samples, m.demoted}
}

func (m *CrossMetrics) sample(source string, pool Pool, result string) {
	m.samples.WithLabelValues(source, string(pool), result).Inc()
	m.mu.Lock()
	m.counts[source+"|"+string(pool)+"|"+result]++
	m.mu.Unlock()
}

// Count returns how many samples of source in pool ended with result.
func (m *CrossMetrics) Count(source string, pool Pool, result string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.counts[source+"|"+string(pool)+"|"+result]
}

// CrossSample is one cross-check: one item read from KIS and from one other
// admitted source.
type CrossSample struct {
	Item       Item   `json:"item"`
	Candidate  string `json:"candidate"`
	Result     string `json:"result"`
	Overlap    int    `json:"overlap"`
	Mismatched int    `json:"mismatched"`
	Demoted    bool   `json:"demoted,omitempty"`
}

// CrossChecker keeps comparing the non-reference sources with KIS on a small
// rotating sample. Each Check takes SampleSize samples; each sample goes to
// the next admitted candidate in turn, and each candidate takes the next item
// on its own cursor, so over successive checks every item/candidate pair is
// sampled. A sample mismatches when
// an overlapping minute differs or a KIS minute is missing at the candidate.
// A candidate whose samples mismatch DemoteAfter times in a row is demoted
// from the pool for the rest of the process. A read error, or a window where
// neither source has a bar, is counted but neither demotes nor clears the
// streak.
type CrossChecker struct {
	Gate        *Gate
	Limiter     *ratebudget.Limiter
	Sources     []Source
	Metrics     *CrossMetrics
	SampleSize  int
	DemoteAfter int
	SlowAfter   time.Duration
	MaxWait     time.Duration
	Sleep       func(context.Context, time.Duration) error
	Logger      *slog.Logger

	mu       sync.Mutex
	itemNext map[string]int
	candNext map[Pool]int
	streak   map[string]int
}

// Check runs one sample round for pool over items.
func (c *CrossChecker) Check(ctx context.Context, pool Pool, items []Item) ([]CrossSample, error) {
	if c.Gate == nil || c.Limiter == nil || c.Metrics == nil {
		return nil, fmt.Errorf("%w: cross-checker needs a gate, a limiter and metrics", ErrConfig)
	}
	var reference Source
	var candidates []Source
	for _, source := range c.Sources {
		if !c.Gate.Admitted(source, pool) {
			continue
		}
		if source.Name() == ReferenceSource {
			reference = source
		} else {
			candidates = append(candidates, source)
		}
	}
	if reference == nil || len(candidates) == 0 || len(items) == 0 {
		return nil, nil
	}
	sampleSize := c.SampleSize
	if sampleSize <= 0 {
		sampleSize = DefaultSampleSize
	}
	sampleSize = min(sampleSize, len(items))

	c.mu.Lock()
	if c.itemNext == nil {
		c.itemNext, c.candNext, c.streak = map[string]int{}, map[Pool]int{}, map[string]int{}
	}
	type pair struct {
		item      Item
		candidate Source
	}
	pairs := make([]pair, 0, sampleSize)
	for range sampleSize {
		// Each candidate walks the item list on its own cursor, so every
		// item/candidate pair is sampled whatever the two lengths are.
		candidate := candidates[c.candNext[pool]%len(candidates)]
		c.candNext[pool]++
		cursor := gateKey(candidate.Name(), pool)
		item := items[c.itemNext[cursor]%len(items)]
		c.itemNext[cursor]++
		pairs = append(pairs, pair{item: item, candidate: candidate})
	}
	c.mu.Unlock()

	samples := make([]CrossSample, 0, len(pairs))
	for _, p := range pairs {
		if err := ctx.Err(); err != nil {
			return samples, err
		}
		if !c.Gate.Admitted(p.candidate, pool) {
			continue // demoted earlier in this round
		}
		sample := CrossSample{Item: p.item, Candidate: p.candidate.Name()}
		refBars, _, refErr := fetchBudgeted(ctx, c.Limiter, reference, p.item, c.slowAfter(), c.maxWait(), c.sleep(), nil)
		candBars, _, candErr := fetchBudgeted(ctx, c.Limiter, p.candidate, p.item, c.slowAfter(), c.maxWait(), c.sleep(), nil)
		if refErr != nil || candErr != nil {
			sample.Result = CrossError
			c.Metrics.sample(p.candidate.Name(), pool, CrossError)
			c.logger().Warn("source pool cross-check read failed", "pool", pool, "source", p.candidate.Name(), "symbol", p.item.Symbol, "reference_failed", refErr != nil, "candidate_failed", candErr != nil)
			samples = append(samples, sample)
			continue
		}
		t := compareShifted(refBars, candBars, 0)
		// A KIS minute the candidate lacks is a disagreement too.
		sample.Overlap, sample.Mismatched = t.overlap, len(t.mismatches)+t.missing
		key := gateKey(p.candidate.Name(), pool)
		if t.overlap == 0 && t.missing == 0 {
			sample.Result = CrossNoOverlap
			c.Metrics.sample(p.candidate.Name(), pool, CrossNoOverlap)
			samples = append(samples, sample)
			continue
		}
		if sample.Mismatched == 0 {
			sample.Result = CrossMatch
			c.Metrics.sample(p.candidate.Name(), pool, CrossMatch)
			c.mu.Lock()
			c.streak[key] = 0
			c.mu.Unlock()
			samples = append(samples, sample)
			continue
		}
		sample.Result = CrossMismatch
		c.Metrics.sample(p.candidate.Name(), pool, CrossMismatch)
		first, fields := "", []string{"missing"}
		if len(t.mismatches) > 0 {
			first, fields = t.mismatches[0].TimeUTC, t.mismatches[0].Fields
		}
		c.logger().Warn("source pool cross-check mismatch", "pool", pool, "source", p.candidate.Name(), "symbol", p.item.Symbol, "overlap", sample.Overlap, "mismatched", sample.Mismatched, "missing_at_candidate", t.missing, "first_time_utc", first, "fields", fields)
		c.mu.Lock()
		c.streak[key]++
		streak := c.streak[key]
		c.mu.Unlock()
		if streak >= c.demoteAfter() {
			c.Gate.Demote(p.candidate.Name(), pool, fmt.Sprintf("%d consecutive cross-check mismatches against %s", streak, ReferenceSource))
			c.Metrics.demoted.WithLabelValues(p.candidate.Name(), string(pool)).Inc()
			c.logger().Error("source pool demoted a source", "pool", pool, "source", p.candidate.Name(), "mismatching_samples", streak)
			sample.Demoted = true
		}
		samples = append(samples, sample)
	}
	return samples, nil
}

func (c *CrossChecker) demoteAfter() int {
	if c.DemoteAfter > 0 {
		return c.DemoteAfter
	}
	return DefaultDemoteAfter
}

func (c *CrossChecker) slowAfter() time.Duration {
	if c.SlowAfter > 0 {
		return c.SlowAfter
	}
	return DefaultSlowAfter
}

func (c *CrossChecker) maxWait() time.Duration {
	if c.MaxWait > 0 {
		return c.MaxWait
	}
	return DefaultMaxWait
}

func (c *CrossChecker) sleep() func(context.Context, time.Duration) error {
	if c.Sleep != nil {
		return c.Sleep
	}
	return ctxwait.Sleep
}

func (c *CrossChecker) logger() *slog.Logger {
	if c.Logger != nil {
		return c.Logger
	}
	return slog.Default()
}
