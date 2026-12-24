// Package sourcepool shares minute-bar reads across several brokers.
//
// A pool is one (market, venue, session): KRX regular, NXT, US regular, US
// day, US premarket or US aftermarket. Each Source declares the pools it can
// serve and the ratebudget provider it spends. Live KIS serves every pool
// and needs no gate. Any other source serves a pool only when the gate
// configuration says it passed an equivalence run for that pool and the report
// file proves it (see Gate). The Runner shards work items across the admitted
// sources in proportion to their remaining budget, one goroutine per source,
// and moves the rest of a failing or slow source's shard to the others. Every
// bar carries the source that actually produced it. The CrossChecker keeps
// re-reading a small rotating sample from KIS and from one other admitted
// source and demotes a source that keeps disagreeing.
//
// The package reads market data only. It imports no order, account or ledger
// code, and the adapters under it pin their hosts and paths. Nothing here is
// started by fillwire serve: the KR/US minute writers (hk 7492/7493) and the
// chart API (hk 7490) wire it, default off. See docs/source-pool.md.
package sourcepool

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/ratebudget"
)

// Pool is one (market, venue, session) a writer fills. The six values are
// the only pools; a source never mixes bars of two pools.
type Pool string

const (
	PoolKRXRegular Pool = "krx_regular"
	PoolNXT        Pool = "nxt"
	PoolUSRegular  Pool = "us_regular"
	PoolUSDay      Pool = "us_day"
	// PoolUSPre and PoolUSPost are the premarket (04:00 ET to the regular
	// open) and aftermarket (the regular close to 20:00 ET, 17:00 ET on an
	// early-close day) minutes of NASD, NYSE and AMEX. Only KIS declares them:
	// no other source serves them until an equivalence run exists for the pool.
	PoolUSPre  Pool = "us_pre"
	PoolUSPost Pool = "us_post"
)

// Pools lists every pool in a fixed order.
func Pools() []Pool {
	return []Pool{PoolKRXRegular, PoolNXT, PoolUSRegular, PoolUSDay, PoolUSPre, PoolUSPost}
}

// Market is "kr" or "us".
func (p Pool) Market() string {
	switch p {
	case PoolKRXRegular, PoolNXT:
		return "kr"
	case PoolUSRegular, PoolUSDay, PoolUSPre, PoolUSPost:
		return "us"
	default:
		return ""
	}
}

// Valid reports whether p is one of the six pools.
func (p Pool) Valid() bool { return p.Market() != "" }

// AcceptsVenue reports whether a marketminute venue belongs to the pool:
// KRX for KRX regular, NTX for NXT, NASD/NYSE/AMEX for US regular, US pre and
// US post, and the KIS day-market codes BAQ/BAY/BAA for US day.
func (p Pool) AcceptsVenue(venue string) bool {
	switch p {
	case PoolKRXRegular:
		return venue == "KRX"
	case PoolNXT:
		return venue == "NTX"
	case PoolUSRegular, PoolUSPre, PoolUSPost:
		return venue == "NASD" || venue == "NYSE" || venue == "AMEX"
	case PoolUSDay:
		return venue == marketminute.VenueDayNASD || venue == marketminute.VenueDayNYSE || venue == marketminute.VenueDayAMEX
	default:
		return false
	}
}

// AcceptsSegment reports whether a bar's session segment belongs to the pool.
// A regular-session venue code also labels extended hours (KRX_AFTER,
// US_PRE, US_POST), and those bars are not the pool's.
func (p Pool) AcceptsSegment(segment string) bool {
	switch p {
	case PoolKRXRegular:
		return segment == marketminute.SegmentKRXRegular
	case PoolNXT:
		return segment == marketminute.SegmentNXTPre || segment == marketminute.SegmentNXTOverlap || segment == marketminute.SegmentNXTPost
	case PoolUSRegular:
		return segment == marketminute.SegmentUSRegular
	case PoolUSDay:
		return segment == marketminute.SegmentUSDay
	case PoolUSPre:
		return segment == marketminute.SegmentUSPre
	case PoolUSPost:
		return segment == marketminute.SegmentUSPost
	default:
		return false
	}
}

// Source labels written into Bar.Source. KIS keeps marketminute.Source so the
// rows it writes through the pool are byte-identical to the shadow poller's.
const (
	SourceKIS    = marketminute.Source
	SourceKiwoom = "KIWOOM"
	SourceKB     = "KB"
	SourceNH     = "NH"
	SourceToss   = "TOSS"
	// SourceAlpaca is comparison-only: alpacachart is never admitted to a
	// pool that writes bars (run and chart-api refuse it).
	SourceAlpaca = "ALPACA"
)

// ReferenceSource is the always-admitted live source and KIS-only baseline.
const ReferenceSource = SourceKIS

// Host says whether a source reads a live or a mock broker host. Mock-host
// data is never real data: such a source is admitted only through the gate,
// like any other non-reference source, and its report records the host.
type Host string

const (
	HostLive Host = "live"
	HostMock Host = "mock"
)

// Item is one unit of work: one symbol of one pool over [From, To). A live
// poll uses the trailing window; a backfill uses one item per symbol per
// day (SplitDays). Class is the per-symbol market class some brokers need
// (KB: "kospi" or "kosdaq"); empty when the source does not need it.
type Item struct {
	Pool   Pool      `json:"pool"`
	Symbol string    `json:"symbol"`
	Venue  string    `json:"venue"`
	Class  string    `json:"class,omitempty"`
	From   time.Time `json:"from"`
	To     time.Time `json:"to"`
}

// Key identifies an item in reports and dedup maps.
func (i Item) Key() string {
	return fmt.Sprintf("%s|%s|%s|%s|%s", i.Pool, i.Venue, i.Symbol, i.From.UTC().Format(time.RFC3339), i.To.UTC().Format(time.RFC3339))
}

// Validate refuses an item a source must never be asked for.
func (i Item) Validate() error {
	if !i.Pool.Valid() {
		return fmt.Errorf("%w: unknown pool %q", ErrConfig, i.Pool)
	}
	if !i.Pool.AcceptsVenue(i.Venue) {
		return fmt.Errorf("%w: venue %q is not in pool %s", ErrConfig, i.Venue, i.Pool)
	}
	if i.Symbol == "" {
		return fmt.Errorf("%w: empty symbol", ErrConfig)
	}
	if !i.From.Before(i.To) {
		return fmt.Errorf("%w: window [%s, %s) is empty", ErrConfig, i.From, i.To)
	}
	return nil
}

// Result is one Fetch. Bars are closed one-minute bars inside the item's
// window, oldest first, each labelled with the bar START and the source.
// StatusCode, RetryAfter and RateLimited feed ratebudget.Observe.
type Result struct {
	// Partial marks verified bars from an unfinished read. A successful
	// fallback supersedes them.
	Partial     bool
	Bars        []marketminute.Bar
	StatusCode  int
	RetryAfter  time.Duration
	RateLimited bool
	// Local marks a failure of this process's own inputs (no token, refused
	// host), which must not change the broker endpoint's health.
	Local bool
	// Incomplete marks a read whose rows could not reach back to the
	// item's From: a full page whose oldest row is later, a page limit
	// reached with more to read, or (KIS domestic) a window before today.
	// The bars returned are true but not the whole window, so the runner
	// moves the item to another source.
	Incomplete bool
	Err        error
}

// Source is one broker's minute-bar reader.
type Source interface {
	// Name is the label every bar of this source carries.
	Name() string
	// Host says whether the source reads a live or a mock broker host.
	Host() Host
	// Pools lists the pools the source can serve at all. The gate decides
	// which of them it may serve now.
	Pools() []Pool
	// Budget is the ratebudget provider the source spends. Its Name is the
	// provider of every Key the source returns.
	Budget() ratebudget.Provider
	// Key is the ratebudget key one Fetch of the item spends.
	Key(Item) (ratebudget.Key, error)
	// Fetch performs the reads for one item. It must honour ctx.
	Fetch(context.Context, Item) Result
}

// ReachSource optionally limits how far back a source can read for a pool.
// A zero or negative reach means unlimited. The window is measured back from
// the request time, and only minute bars starting at or after that boundary
// can be judged by an equivalence report.
type ReachSource interface {
	Reach(Pool) time.Duration
}

// Reach reports the source's declared lookback, or zero when it has no limit.
func Reach(s Source, pool Pool) time.Duration {
	if bounded, ok := s.(ReachSource); ok {
		return bounded.Reach(pool)
	}
	return 0
}

// DelayedSource optionally names how far a source's feed lags for a pool. Such
// a source leaves out bars newer than that on purpose, so a read without them
// says nothing about those minutes.
type DelayedSource interface {
	FeedDelay(Pool) time.Duration
}

// FeedDelay reports the source's declared feed delay, or zero when it has none.
func FeedDelay(s Source, p Pool) time.Duration {
	if delayed, ok := s.(DelayedSource); ok {
		return delayed.FeedDelay(p)
	}
	return 0
}

// Serves reports whether s declares pool p.
func Serves(s Source, p Pool) bool {
	for _, pool := range s.Pools() {
		if pool == p {
			return true
		}
	}
	return false
}

var (
	// ErrConfig is wrapped by every configuration this package refuses.
	ErrConfig = errors.New("sourcepool: invalid configuration")
	// ErrNoSource reports a pool with no admitted source.
	ErrNoSource = errors.New("sourcepool: no admitted source for the pool")
	// ErrIncomplete reports a read that did not cover its window.
	ErrIncomplete = errors.New("sourcepool: the read did not reach the window start")
)

// NewLimiter builds one ratebudget limiter from the budgets the sources
// declare. base supplies the shared settings (research share, circuit,
// clock); its Providers must be empty.
func NewLimiter(sources []Source, base ratebudget.Config) (*ratebudget.Limiter, error) {
	if len(base.Providers) > 0 {
		return nil, fmt.Errorf("%w: providers come from the sources", ErrConfig)
	}
	for _, source := range sources {
		base.Providers = append(base.Providers, source.Budget())
	}
	return ratebudget.New(base)
}
