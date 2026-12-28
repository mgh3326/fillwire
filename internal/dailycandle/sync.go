package dailycandle

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/mgh3326/fillwire/internal/exitcode"
	"github.com/mgh3326/fillwire/internal/kst"
)

// DefaultHorizon is DAILY_CANDLE_SYNC_BARS_{KR,US,CRYPTO}.
const DefaultHorizon = 10

// usChunk is the Python US fetch-and-persist chunk size.
const usChunk = 100

// Mode selects what a run does with the bars it fetched.
type Mode string

const (
	ModeOff    Mode = "off"
	ModeDry    Mode = "dry"
	ModeShadow Mode = "shadow"
	ModeWrite  Mode = "write"
)

// KRReader, USReader, TossReader and DailyReader (Upbit, Yahoo) are the provider calls the runner
// makes. The concrete clients satisfy them; tests use recorded fixtures.
type (
	KRReader interface {
		KRDaily(ctx context.Context, target Target, n int, runDate time.Time) ([]Bar, error)
	}
	USReader interface {
		USDaily(ctx context.Context, target Target, n int) ([]Bar, error)
	}
	TossReader interface {
		Daily(ctx context.Context, target Target, n int, source string) ([]Bar, error)
	}
	DailyReader interface {
		Daily(ctx context.Context, target Target, n int) ([]Bar, error)
	}
)

// Sink receives the bars a run keeps for one target (shadow JSONL).
type Sink interface {
	WriteBars(bars []Bar) error
}

// Lane is one US source with its own concurrency and rate.
type Lane struct {
	Name        string
	Source      string
	Fetch       func(ctx context.Context, target Target, n int) ([]Bar, error)
	Concurrency int
	Limiter     *Limiter
	slots       chan struct{}
}

// Config wires a run.
type Config struct {
	Market  Market
	Mode    Mode
	Horizon int
	// Store is required in write mode; its Insert is never called otherwise.
	Store Store
	// Sink receives kept bars in shadow mode (and in write mode when set).
	Sink Sink

	KIS interface {
		KRReader
		USReader
	}
	Toss  TossReader // the US Toss lane (toss_fallback); nil disables it. KR never uses Toss.
	Yahoo DailyReader
	Upbit DailyReader
	// USDM reads Binance USD-M klines; USDMTradable is exchangeInfo's
	// trading USDT perpetuals (symbol -> baseAsset) for the same run. A
	// target outside it fails as not_tradable_usdt_perpetual.
	USDM         DailyReader
	USDMTradable map[string]string

	// USLanes overrides the default [kis, toss] lanes (tests).
	USLanes []*Lane
	// YahooConcurrency is the Yahoo semaphore (Python: 5).
	YahooConcurrency int
	// Now is the clock; the KR cutoff uses its KST date.
	Now func() time.Time
}

// Failure is one failed target.
type Failure struct {
	Symbol     string `json:"symbol"`
	ErrorClass string `json:"error_class"`
}

// LaneCount is the Python lane_counts entry.
type LaneCount struct {
	Attempted int `json:"attempted"`
	Rows      int `json:"rows"`
	Empty     int `json:"empty"`
	Errors    int `json:"errors"`
}

// Summary is the run result: the Python sync result keys plus the writer's
// insert classification.
type Summary struct {
	Status            string               `json:"status"`
	Market            Market               `json:"market"`
	Mode              Mode                 `json:"mode"`
	TargetsTotal      int                  `json:"targets_total"`
	RowsFetched       int                  `json:"rows_fetched"`
	RowsKept          int                  `json:"rows_kept"`
	FallbackCount     int                  `json:"fallback_count"`
	Skipped           int                  `json:"skipped"`
	InProgressDropped int                  `json:"in_progress_dropped,omitempty"`
	FailedSymbols     []Failure            `json:"failed_symbols"`
	FailedCount       int                  `json:"failed_count"`
	LaneCounts        map[string]LaneCount `json:"lane_counts,omitempty"`
	LaneFallbacks     map[string]int       `json:"lane_fallbacks,omitempty"`
	SourceCounts      map[string]int       `json:"source_counts"`
	Write             *WriteResult         `json:"write,omitempty"`
	RunKSTDate        string               `json:"run_kst_date"`
	// RunID names the run; OutFile is its published JSONL file (compare
	// -shadow), set only when the file was published.
	RunID   string `json:"run_id,omitempty"`
	OutFile string `json:"out_file,omitempty"`
}

// ExitCode is scripts/sync_daily_candles.py's: 0 ok, 3 partial (attention),
// 1 job failed.
func (s Summary) ExitCode() int {
	switch s.Status {
	case "ok":
		return 0
	case "partial":
		if s.FailedCount > 0 {
			return exitcode.Attention
		}
	}
	return exitcode.Failure
}

// Runner runs one market's sync.
type Runner struct {
	cfg     Config
	mu      sync.Mutex
	summary Summary
}

// NewRunner validates cfg.
func NewRunner(cfg Config) (*Runner, error) {
	switch cfg.Mode {
	case ModeDry, ModeShadow, ModeWrite:
	default:
		return nil, errors.New("dailycandle: mode must be dry, shadow or write")
	}
	if cfg.Mode == ModeWrite && cfg.Store == nil {
		return nil, errors.New("dailycandle: write mode needs a database")
	}
	if cfg.Mode == ModeShadow && cfg.Sink == nil {
		return nil, errors.New("dailycandle: shadow mode needs a JSONL output")
	}
	if cfg.Horizon <= 0 {
		cfg.Horizon = DefaultHorizon
	}
	if cfg.YahooConcurrency <= 0 {
		cfg.YahooConcurrency = 5
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	switch cfg.Market {
	case MarketKR, MarketUS:
		if cfg.KIS == nil {
			return nil, errors.New("dailycandle: KR and US need the KIS reader")
		}
		if cfg.Market == MarketUS && cfg.Yahoo == nil {
			return nil, errors.New("dailycandle: US needs the Yahoo reader")
		}
	case MarketCrypto:
		if cfg.Upbit == nil {
			return nil, errors.New("dailycandle: crypto needs the Upbit reader")
		}
	case MarketBinanceUSDM:
		if cfg.USDM == nil || cfg.USDMTradable == nil {
			return nil, errors.New("dailycandle: binance-usdm needs the klines reader and exchangeInfo")
		}
		if cfg.Horizon > USDMMaxLimit {
			return nil, fmt.Errorf("dailycandle: binance-usdm horizon must be 1..%d", USDMMaxLimit)
		}
	default:
		return nil, errors.New("dailycandle: unknown market")
	}
	return &Runner{cfg: cfg}, nil
}

// runDate is the KST calendar date of the run, as a UTC midnight.
func (r *Runner) runDate() time.Time {
	local := r.cfg.Now().In(kst.Zone)
	return time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, time.UTC)
}

// Run syncs targets. An error return is a job-wide failure (Python
// status=failed with an error): the database is unreachable, or the context
// ended.
func (r *Runner) Run(ctx context.Context, targets []Target) (Summary, error) {
	summary, err := r.run(ctx, targets)
	if err != nil {
		// A job-wide failure is never reported as ok or partial, whatever
		// the symbols before it did.
		summary.Status = "failed"
	}
	return summary, err
}

func (r *Runner) run(ctx context.Context, targets []Target) (Summary, error) {
	r.summary = Summary{
		Market: r.cfg.Market, Mode: r.cfg.Mode, TargetsTotal: len(targets),
		FailedSymbols: []Failure{}, SourceCounts: map[string]int{},
		RunKSTDate: r.runDate().Format("2006-01-02"),
	}
	if r.cfg.Mode == ModeWrite {
		r.summary.Write = &WriteResult{}
	}
	for _, target := range targets {
		if target.Market != r.cfg.Market {
			return r.summary, errors.New("dailycandle: a target of another market was given")
		}
	}
	var err error
	switch r.cfg.Market {
	case MarketKR:
		err = r.runSequential(ctx, targets, r.syncKR)
	case MarketCrypto:
		// The ids of the rows that exist; syncCrypto adds the ones it seeds.
		instruments := map[string]int64{}
		if r.cfg.Mode == ModeWrite && len(targets) > 0 {
			symbols := make([]string, len(targets))
			for index, target := range targets {
				symbols[index] = target.Symbol
			}
			found, lookupErr := r.cfg.Store.CryptoInstruments(ctx, symbols)
			if lookupErr != nil {
				return r.finish(len(targets)), fmt.Errorf("dailycandle: crypto instrument lookup failed: %w", lookupErr)
			}
			for symbol, id := range found {
				instruments[symbol] = id
			}
		}
		err = r.runSequential(ctx, targets, func(ctx context.Context, target Target) error {
			return r.syncCrypto(ctx, target, instruments)
		})
	case MarketUS:
		err = r.runUS(ctx, targets)
	case MarketBinanceUSDM:
		err = r.runSequential(ctx, targets, r.syncUSDM)
	}
	return r.finish(len(targets)), err
}

func (r *Runner) finish(total int) Summary {
	r.summary.FailedCount = len(r.summary.FailedSymbols)
	sort.Slice(r.summary.FailedSymbols, func(i, j int) bool {
		return r.summary.FailedSymbols[i].Symbol < r.summary.FailedSymbols[j].Symbol
	})
	switch {
	case total > 0 && r.summary.FailedCount == total:
		r.summary.Status = "failed"
	case r.summary.FailedCount > 0:
		r.summary.Status = "partial"
	default:
		r.summary.Status = "ok"
	}
	return r.summary
}

func (r *Runner) runSequential(ctx context.Context, targets []Target, sync func(context.Context, Target) error) error {
	for _, target := range targets {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := target.Validate(); err != nil {
			r.fail(target, ErrMalformed)
			continue
		}
		if err := sync(ctx, target); err != nil {
			if errors.Is(err, errJobWide) {
				return err
			}
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			r.fail(target, err)
		}
	}
	return nil
}

// errJobWide wraps a database failure that must stop the run.
var errJobWide = errors.New("dailycandle: database failure")

func (r *Runner) fail(target Target, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.summary.FailedSymbols = append(r.summary.FailedSymbols, Failure{Symbol: target.Symbol, ErrorClass: ErrorClass(err)})
}

// syncKR is _sync_kr without the Toss fallback: KR daily is KIS only
// (owner scope for hk 7495; Toss KR candles are KRX+NXT integrated, not KRX
// daily, and public.kr_candles_1d is all source=kis). A KIS error fails the
// symbol; then the KST same-day cutoff.
func (r *Runner) syncKR(ctx context.Context, target Target) error {
	runDate := r.runDate()
	bars, err := r.cfg.KIS.KRDaily(ctx, target, r.cfg.Horizon, runDate)
	if err != nil {
		return err
	}
	fetched := len(bars)
	kept, dropped := DropNotYetFinal(bars, runDate)
	r.mu.Lock()
	r.summary.InProgressDropped += dropped
	r.summary.RowsFetched += fetched
	r.mu.Unlock()
	return r.persist(ctx, target, kept, nil)
}

// DropNotYetFinal is _drop_bars_not_yet_final: a KR bar whose KST date is on
// or after the run's KST date is still trading and is dropped.
func DropNotYetFinal(bars []Bar, runDate time.Time) ([]Bar, int) {
	cutoff := runDate.Format("2006-01-02")
	kept := bars[:0:0]
	for _, bar := range bars {
		// time = date 00:00 UTC, which is 09:00 KST on the same date.
		if bar.Time().In(kst.Zone).Format("2006-01-02") >= cutoff {
			continue
		}
		kept = append(kept, bar)
	}
	return kept, len(bars) - len(kept)
}

// syncCrypto is _sync_crypto: the partition must be the canonical Upbit one.
// In write mode a KRW target with a closed bar and no crypto_instruments row
// is seeded first, so its bars reference a row this run made. instruments is
// the run's map and is updated in place; crypto targets run one at a time.
func (r *Runner) syncCrypto(ctx context.Context, target Target, instruments map[string]int64) error {
	bars, err := r.cfg.Upbit.Daily(ctx, target, r.cfg.Horizon)
	if err != nil {
		return err
	}
	r.mu.Lock()
	r.summary.RowsFetched += len(bars)
	r.mu.Unlock()
	if r.cfg.Mode == ModeWrite && len(bars) > 0 {
		if _, ok := instruments[target.Symbol]; !ok {
			if target.Partition != PartitionUpbitKRW {
				return ErrNotSeeded
			}
			if err := r.seedUpbit(ctx, target, instruments); err != nil {
				return err
			}
		}
	}
	return r.persist(ctx, target, bars, instruments)
}

// seedUpbit inserts the missing Upbit KRW instrument of target (base asset =
// the part after KRW-) and records its id. A created row counts toward
// instruments_seeded even when the symbol then fails. A job-wide database
// failure stops the run; any other error is this symbol's.
func (r *Runner) seedUpbit(ctx context.Context, target Target, instruments map[string]int64) error {
	if !strings.HasPrefix(target.Symbol, "KRW-") || !upbitBaseRaw.MatchString(strings.TrimPrefix(target.Symbol, "KRW-")) {
		return ErrNotSeeded
	}
	base := strings.TrimPrefix(target.Symbol, "KRW-")
	id, created, err := r.cfg.Store.UpbitInstrument(ctx, target.Symbol, base)
	if created {
		r.mu.Lock()
		r.summary.Write.InstrumentsSeeded++
		r.mu.Unlock()
	}
	if err != nil {
		if IsJobWideDBFailure(err) {
			return fmt.Errorf("%w: %w", errJobWide, err)
		}
		return err
	}
	instruments[target.Symbol] = id
	return nil
}

// syncUSDM is the hk 7584 collector's per-symbol step: a symbol exchangeInfo
// does not list as a trading USDT perpetual fails; a symbol with no closed
// bar writes nothing and does not fail; in write mode the instrument is
// seeded (venue binance, product usdm_futures) before its bars, as
// store_usdm_daily does.
func (r *Runner) syncUSDM(ctx context.Context, target Target) error {
	base, ok := r.cfg.USDMTradable[target.Symbol]
	if !ok {
		return ErrNotTradable
	}
	bars, err := r.cfg.USDM.Daily(ctx, target, r.cfg.Horizon)
	if err != nil {
		return err
	}
	r.mu.Lock()
	r.summary.RowsFetched += len(bars)
	r.mu.Unlock()
	var instruments map[string]int64
	if r.cfg.Mode == ModeWrite && len(bars) > 0 {
		id, err := r.cfg.Store.USDMInstrument(ctx, target.Symbol, base)
		if err != nil {
			if IsJobWideDBFailure(err) {
				return fmt.Errorf("%w: %w", errJobWide, err)
			}
			return err
		}
		instruments = map[string]int64{target.Symbol: id}
	}
	return r.persist(ctx, target, bars, instruments)
}

// persist hands kept bars to the sink and, in write mode, to the store.
func (r *Runner) persist(ctx context.Context, target Target, bars []Bar, instruments map[string]int64) error {
	r.mu.Lock()
	r.summary.RowsKept += len(bars)
	for _, bar := range bars {
		r.summary.SourceCounts[bar.Source]++
	}
	r.mu.Unlock()
	if len(bars) == 0 {
		return nil
	}
	if r.cfg.Sink != nil {
		r.mu.Lock()
		err := r.cfg.Sink.WriteBars(bars)
		r.mu.Unlock()
		if err != nil {
			return fmt.Errorf("%w: shadow output: %v", errJobWide, err)
		}
	}
	if r.cfg.Mode != ModeWrite {
		return nil
	}
	result, err := r.cfg.Store.Insert(ctx, target.Market, bars, instruments)
	if err != nil {
		if IsJobWideDBFailure(err) {
			return fmt.Errorf("%w: %w", errJobWide, err)
		}
		return err
	}
	r.mu.Lock()
	r.summary.Write.add(result)
	r.mu.Unlock()
	return nil
}

// AssignedLane is _assigned_lane_index: the first 8 bytes of sha256(symbol),
// big-endian, modulo the lane count.
func AssignedLane(symbol string, lanes int) int {
	digest := sha256.Sum256([]byte(symbol))
	return int(binary.BigEndian.Uint64(digest[:8]) % uint64(lanes))
}

// DefaultUSLanes are [kis] or [kis, toss]: KIS at 10 concurrent and 10/s,
// Toss at 15 concurrent and 5/s, labelled toss_fallback.
func DefaultUSLanes(kis USReader, toss TossReader) []*Lane {
	lanes := []*Lane{{
		Name: "kis", Source: SourceKIS, Concurrency: 10, Limiter: NewLimiter(10),
		Fetch: kis.USDaily,
	}}
	if toss != nil {
		lanes = append(lanes, &Lane{
			Name: "toss", Source: SourceTossFallback, Concurrency: 15, Limiter: NewLimiter(5),
			Fetch: func(ctx context.Context, target Target, n int) ([]Bar, error) {
				return toss.Daily(ctx, target, n, SourceTossFallback)
			},
		})
	}
	return lanes
}

type usOutcome struct {
	target   Target
	bars     []Bar
	fallback bool
	skipped  bool
	err      error
}

// runUS is _sync_us_universe: chunks of 100 targets fetched concurrently,
// each from one source, then persisted per symbol.
func (r *Runner) runUS(ctx context.Context, targets []Target) error {
	lanes := r.cfg.USLanes
	if lanes == nil {
		lanes = DefaultUSLanes(r.cfg.KIS, r.cfg.Toss)
	}
	if len(lanes) == 0 {
		return errors.New("dailycandle: US daily sync requires at least one source lane")
	}
	r.summary.LaneCounts = map[string]LaneCount{}
	r.summary.LaneFallbacks = map[string]int{}
	for _, lane := range lanes {
		if lane.Concurrency < 1 {
			return errors.New("dailycandle: lane concurrency must be positive")
		}
		lane.slots = make(chan struct{}, lane.Concurrency)
		r.summary.LaneCounts[lane.Name] = LaneCount{}
		r.summary.LaneFallbacks[lane.Name] = 0
	}
	yahooSlots := make(chan struct{}, r.cfg.YahooConcurrency)
	for offset := 0; offset < len(targets); offset += usChunk {
		chunk := targets[offset:min(offset+usChunk, len(targets))]
		outcomes := make([]usOutcome, len(chunk))
		var wait sync.WaitGroup
		for index, target := range chunk {
			wait.Add(1)
			go func() {
				defer wait.Done()
				outcomes[index] = r.fetchUS(ctx, target, lanes, yahooSlots)
			}()
		}
		wait.Wait()
		if err := ctx.Err(); err != nil {
			return err
		}
		for _, outcome := range outcomes {
			if outcome.skipped {
				r.mu.Lock()
				r.summary.Skipped++
				if outcome.fallback {
					r.summary.FallbackCount++
				}
				r.mu.Unlock()
				continue
			}
			if outcome.err != nil && len(outcome.bars) == 0 {
				r.fail(outcome.target, outcome.err)
				continue
			}
			r.mu.Lock()
			r.summary.RowsFetched += len(outcome.bars)
			if outcome.fallback {
				r.summary.FallbackCount++
			}
			r.mu.Unlock()
			if err := r.persist(ctx, outcome.target, outcome.bars, nil); err != nil {
				if errors.Is(err, errJobWide) {
					return err
				}
				r.fail(outcome.target, err)
			}
		}
	}
	return nil
}

// fetchUS is _fetch_us_target.
func (r *Runner) fetchUS(ctx context.Context, target Target, lanes []*Lane, yahooSlots chan struct{}) usOutcome {
	if err := target.Validate(); err != nil {
		return usOutcome{target: target, err: ErrMalformed}
	}
	first := AssignedLane(target.Symbol, len(lanes))
	var lastErr error
	for offset := range lanes {
		lane := lanes[(first+offset)%len(lanes)]
		r.countLane(lane.Name, func(count *LaneCount) { count.Attempted++ })
		if offset > 0 {
			r.mu.Lock()
			r.summary.LaneFallbacks[lane.Name]++
			r.mu.Unlock()
		}
		bars, err := r.laneFetch(ctx, lane, target)
		if err != nil {
			if ctx.Err() != nil {
				return usOutcome{target: target, err: ctx.Err()}
			}
			r.countLane(lane.Name, func(count *LaneCount) { count.Errors++ })
			lastErr = err
			continue
		}
		if len(bars) > 0 {
			r.countLane(lane.Name, func(count *LaneCount) { count.Rows += len(bars) })
			return usOutcome{target: target, bars: bars, fallback: offset > 0}
		}
		r.countLane(lane.Name, func(count *LaneCount) { count.Empty++ })
	}
	select {
	case yahooSlots <- struct{}{}:
	case <-ctx.Done():
		return usOutcome{target: target, err: ctx.Err()}
	}
	bars, err := r.cfg.Yahoo.Daily(ctx, target, r.cfg.Horizon)
	<-yahooSlots
	if err != nil {
		return usOutcome{target: target, fallback: true, err: err}
	}
	if len(bars) > 0 {
		return usOutcome{target: target, bars: bars, fallback: true}
	}
	if lastErr == nil {
		return usOutcome{target: target, fallback: true, skipped: true}
	}
	return usOutcome{target: target, fallback: true, err: lastErr}
}

func (r *Runner) laneFetch(ctx context.Context, lane *Lane, target Target) ([]Bar, error) {
	select {
	case lane.slots <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	defer func() { <-lane.slots }()
	if err := lane.Limiter.Wait(ctx); err != nil {
		return nil, err
	}
	bars, err := lane.Fetch(ctx, target, r.cfg.Horizon)
	if err != nil {
		return nil, err
	}
	for index := range bars {
		bars[index].Source = lane.Source
	}
	return bars, nil
}

func (r *Runner) countLane(name string, update func(*LaneCount)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	count := r.summary.LaneCounts[name]
	update(&count)
	r.summary.LaneCounts[name] = count
}
