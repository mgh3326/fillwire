package marketminute

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/mgh3326/fillwire/internal/ctxwait"
	"github.com/mgh3326/fillwire/internal/ratebudget"
)

// Target is one symbol x venue minute-chart read. The target list itself comes
// from auto_trader (build_targets); this poller never selects symbols.
type Target struct {
	Market string `json:"market"`
	Symbol string `json:"symbol"`
	Venue  string `json:"venue"`
}

func (t Target) validate() error {
	switch t.Market {
	case "kr":
		if t.Venue != "KRX" && t.Venue != "NTX" {
			return fmt.Errorf("%w: KR venue %q must be KRX or NTX", ErrConfig, t.Venue)
		}
	case "us":
		switch t.Venue {
		case "NASD", "NYSE", "AMEX", VenueDayNASD, VenueDayNYSE, VenueDayAMEX:
		default:
			return fmt.Errorf("%w: US venue %q is not NASD, NYSE or AMEX", ErrConfig, t.Venue)
		}
	default:
		return fmt.Errorf("%w: market %q must be kr or us", ErrConfig, t.Market)
	}
	if t.Symbol == "" {
		return fmt.Errorf("%w: empty symbol", ErrConfig)
	}
	return nil
}

// ErrConfig is wrapped by every poller configuration the constructor refuses.
var ErrConfig = errors.New("marketminute: invalid configuration")

// KIS minute-chart transactions. Both are GET quotations paths; the domestic
// TR and parameters match auto_trader's inquire_minute_chart, and the overseas
// TR and parameters match inquire_overseas_minute_chart.
const (
	DomesticTR   = "FHKST03010200"
	DomesticPath = "/uapi/domestic-stock/v1/quotations/inquire-time-itemchartprice"
	OverseasTR   = "HHDFS76950200"
	OverseasPath = "/uapi/overseas-price/v1/quotations/inquire-time-itemchartprice"
)

// Endpoint is the ratebudget endpoint name ("TR_ID|path") for a venue.
func Endpoint(venue string) (string, error) {
	switch venue {
	case "KRX", "NTX":
		return DomesticTR + "|" + DomesticPath, nil
	case "NASD", "NYSE", "AMEX":
		return OverseasTR + "|" + OverseasPath, nil
	case VenueDayNASD, VenueDayNYSE, VenueDayAMEX:
		return DayMarketEndpoint, nil
	default:
		return "", fmt.Errorf("%w: unknown venue %q", ErrConfig, venue)
	}
}

// FetchResult is one minute-chart read. Err is the transport or protocol
// failure; StatusCode, RetryAfter and RateLimited are what the limiter records.
type FetchResult struct {
	HasMore     bool
	Rows        []FrameRow
	StatusCode  int
	RetryAfter  time.Duration
	RateLimited bool
	Err         error
}

// ReadSink receives every closed bar of one target read, before the
// fingerprint dedup that keeps the JSONL and Redis sinks from repeating rows,
// together with the instant observed BEFORE the request went out. It is
// called from the worker that made the read, as soon as the read returns
// (concurrently across targets), so it must be safe for concurrent use. A database
// writer needs both: re-read bars are what the first-receipt conflict rule and
// the KRX auction revision rule are about. An error is recorded for that target only
// (class from an error that has a Class() string method, else write_failed),
// the way one symbol x venue failure never stops auto_trader's run.
type ReadSink interface {
	WriteRead(ctx context.Context, target Target, observedBefore time.Time, bars []Bar) error
}

// ClosingReadSink optionally reports whether the 15:30 bar was refused. A
// sink without this capability keeps the historical closing-pass behavior.
type ClosingReadSink interface {
	WriteClosingRead(ctx context.Context, target Target, observedBefore time.Time, bar Bar) (refused bool, err error)
}

// HeldReadSink optionally names the bars of a held-minute recovery write that
// it refused, so that those minutes stay held. Without it a nil error accepts
// every bar.
type HeldReadSink interface {
	WriteHeldRead(ctx context.Context, target Target, observedBefore time.Time, bars []Bar) (refused []time.Time, err error)
}

// Reader performs exactly one minute-chart GET for a target.
type Reader interface {
	Fetch(context.Context, Target) FetchResult
}

// TargetError reports one target that produced no rows. Class is a closed
// reason word; it never carries an upstream message.
type TargetError struct {
	Market string `json:"market"`
	Symbol string `json:"symbol"`
	Venue  string `json:"venue"`
	Class  string `json:"class"`
}

// Report is the run summary the command prints.
type Report struct {
	BackfillIncomplete  int `json:"backfill_incomplete,omitempty"`
	BackfillWriteFailed int `json:"backfill_write_failed,omitempty"`
	BackfillCompleted   int `json:"backfill_completed,omitempty"`
	Targets             int `json:"targets"`
	Reads               int `json:"reads"`
	Rows                int `json:"rows"`
	SkippedForming      int `json:"skipped_forming"`
	SkippedInvalid      int `json:"skipped_invalid"`
	HeldEmpty           int `json:"held_empty"`
	HeldEmptyPending    int `json:"held_empty_pending,omitempty"`
	HeldEmptyExpired    int `json:"held_empty_expired,omitempty"`
	NullValue           int `json:"null_value"`
	EmptyReads          int `json:"empty_reads"`
	Duplicates          int `json:"duplicates"`
	// TargetSnapshot identifies the targets answer this poll used when the
	// list came from auto_trader.
	TargetSnapshot *TargetSnapshot `json:"target_snapshot,omitempty"`
	Refusals       map[string]int  `json:"refusals,omitempty"`
	Errors         []TargetError   `json:"errors,omitempty"`
	// USDayMarket is absent unless the day-market source is on.
	USDayMarket *DayMarketReport `json:"us_day_market,omitempty"`
	// Closing is present only in a poll inside the KRX closing window (hk 9770).
	Closing *ClosingReport `json:"closing,omitempty"`
}

// DayMarketReport says why the day-market source did or did not read, so a run
// with no day rows is never silent. Report.Targets counts the listed targets
// only; the other Report counters include the day-market reads.
type DayMarketReport struct {
	State DayMarketState `json:"state"`
	// Targets is the number of day-market targets derived from the list.
	Targets int `json:"targets"`
	// Read is true when the targets were polled: the market is open, or a
	// window ended within the trail.
	Read bool `json:"read"`
	Rows int  `json:"rows"`
}

// Config wires one poll run.
type Config struct {
	Targets []Target
	Reader  Reader
	Limiter *ratebudget.Limiter
	Sink    Sink
	// Reads, when set, receives each target's closed bars per read. Sink may
	// be nil when Reads is set.
	Reads      ReadSink
	Calendar   *Calendar
	Provider   string
	AccountRef string
	Clock      func() time.Time
	// Workers is the concurrent request count. Zero takes 4.
	Workers int
	// Sleep is the cancellable wait used between ratebudget refusals. Zero
	// takes ctxwait.Sleep.
	Sleep func(context.Context, time.Duration) error
	// USDayMarket turns on the KIS US day-market source: every listed US target
	// is also read under its day-market code while the calendar's day-market
	// window allows it. Off by default.
	USDayMarket bool
	// DayMarketTrail is how long after a window ends the day targets are still
	// read. Zero takes DefaultDayMarketTrail.
	DayMarketTrail time.Duration
	// DayMarketBudget caps one day-market pass: a day target that would start
	// or wait past it is recorded as day_budget, so a slow or rate-limited day
	// source cannot hold the next regular poll. Zero takes
	// DefaultDayMarketBudget.
	DayMarketBudget time.Duration
}

// Poller runs one concurrent shadow poll over a target list.
type Poller struct {
	config   Config
	endpoint map[string]string
	// emitted holds the latest written fingerprint per target and minute.
	emitted map[string]map[time.Time]BarFingerprint
	// targetSnapshot is the metadata of the targets answer currently planned.
	targetSnapshot *TargetSnapshot
	// dayTargets are derived from the listed US targets; empty when the
	// day-market source is off.
	dayTargets []Target
	// dayProbe indexes the day target that probes the half-open day circuit
	// on the next day pass. It advances after every day pass that reads, so a
	// target that always fails cannot hold the probe.
	dayProbe          int
	heldEmpty         map[Target]map[time.Time]bool
	heldRetry         map[Target]heldRetry
	backfillBaseline  bool
	backfillPending   []backfillEntry
	backfillCompleted map[backfillEntry]bool
	// closing holds, per listed KRX target and KST day, whether its closing
	// read is pending, refused, or finished. hk 9770.
	closing map[closingKey]closingState
}

const (
	defaultWorkers = 4
	// emittedRetention bounds the dedupe memory of a long-lived process. A KR
	// or US session is far shorter than two days; older minute keys can never
	// collide with the current session.
	emittedRetention = 48 * time.Hour
)

// NewPoller validates the configuration. A nil sink, reader, limiter or
// calendar is refused rather than silently dropping rows.
func NewPoller(config Config) (*Poller, error) {
	if config.Reader == nil {
		return nil, fmt.Errorf("%w: reader is required", ErrConfig)
	}
	if config.Limiter == nil {
		return nil, fmt.Errorf("%w: ratebudget limiter is required", ErrConfig)
	}
	if config.Sink == nil && config.Reads == nil {
		return nil, ErrNoSink
	}
	if config.Calendar == nil {
		return nil, fmt.Errorf("%w: exchange calendar is required", ErrConfig)
	}
	if config.Provider == "" || config.AccountRef == "" {
		return nil, fmt.Errorf("%w: provider and account_ref are required", ErrConfig)
	}
	if config.Clock == nil {
		config.Clock = time.Now
	}
	if config.Sleep == nil {
		config.Sleep = ctxwait.Sleep
	}
	if config.Workers == 0 {
		config.Workers = defaultWorkers
	}
	if config.Workers < 0 {
		return nil, fmt.Errorf("%w: workers must not be negative", ErrConfig)
	}
	if config.USDayMarket && !config.Calendar.HasUSDayMarket() {
		return nil, fmt.Errorf("%w: the US day-market source needs us_day_market windows in the calendar", ErrConfig)
	}
	if config.DayMarketTrail == 0 {
		config.DayMarketTrail = DefaultDayMarketTrail
	}
	if config.DayMarketTrail < 0 {
		return nil, fmt.Errorf("%w: day-market trail must not be negative", ErrConfig)
	}
	if config.DayMarketBudget == 0 {
		config.DayMarketBudget = DefaultDayMarketBudget
	}
	if config.DayMarketBudget < 0 {
		return nil, fmt.Errorf("%w: day-market budget must not be negative", ErrConfig)
	}
	dayTargets, endpoints, err := planTargets(config.Targets, config.USDayMarket)
	if err != nil {
		return nil, err
	}
	return &Poller{
		config:            config,
		endpoint:          endpoints,
		emitted:           make(map[string]map[time.Time]BarFingerprint),
		dayTargets:        dayTargets,
		heldEmpty:         make(map[Target]map[time.Time]bool),
		heldRetry:         make(map[Target]heldRetry),
		backfillBaseline:  len(config.Targets) > 0,
		backfillCompleted: make(map[backfillEntry]bool),
		closing:           make(map[closingKey]closingState),
	}, nil
}

// planTargets validates a listed target set and derives its day-market
// targets and ratebudget endpoints.
func planTargets(targets []Target, usDayMarket bool) ([]Target, map[string]string, error) {
	var dayTargets []Target
	for _, target := range targets {
		if err := target.validate(); err != nil {
			return nil, nil, err
		}
		if isDayVenue(target.Venue) {
			return nil, nil, fmt.Errorf("%w: day-market venue %q is derived by the US day-market source and must not be listed", ErrConfig, target.Venue)
		}
		if venue, ok := dayVenueOf[target.Venue]; ok && usDayMarket {
			dayTargets = append(dayTargets, Target{Market: target.Market, Symbol: target.Symbol, Venue: venue})
		}
	}
	endpoints := make(map[string]string, 6)
	for _, list := range [][]Target{targets, dayTargets} {
		for _, target := range list {
			name, err := Endpoint(target.Venue)
			if err != nil {
				return nil, nil, err
			}
			endpoints[target.Venue] = name
		}
	}
	return dayTargets, endpoints, nil
}

// SetTargets replaces the listed targets between runs, for a target list that
// is re-read every poll (auto_trader's targets API). Every per-target emission
// fingerprint is kept, also for a target that leaves the list and comes back,
// so the JSONL and Redis sinks never receive an unchanged minute twice. An
// invalid list is refused and the current one stays. It must not be called
// while Run is in progress.
func (p *Poller) SetTargets(targets []Target) error {
	return p.SetTargetsWithSnapshot(targets, nil)
}

// SetTargetsWithSnapshot is SetTargets with the target answer's snapshot
// metadata.
func (p *Poller) SetTargetsWithSnapshot(targets []Target, snapshot *TargetSnapshot) error {
	return p.SetTargetPlan(targets, snapshot, nil)
}

// SetTargetPlan replaces the target list and requests session recovery for the listed symbols.
func (p *Poller) SetTargetPlan(targets []Target, snapshot *TargetSnapshot, backfill []string) error {
	dayTargets, endpoints, err := planTargets(targets, p.config.USDayMarket)
	if err != nil {
		return err
	}
	p.queuePromotions(targets, backfill)
	// A target that leaves with held minutes is still read for them, under the
	// endpoint it was held on.
	for target := range p.heldEmpty {
		endpoints[target.Venue] = p.endpoint[target.Venue]
	}
	p.config.Targets = append([]Target(nil), targets...)
	p.targetSnapshot = cloneTargetSnapshot(snapshot)
	p.endpoint = endpoints
	p.dayTargets = dayTargets
	if len(dayTargets) == 0 {
		p.dayProbe = 0
	} else {
		p.dayProbe %= len(dayTargets)
	}
	return nil
}

// Key is the ratebudget key for a target.
func (p *Poller) Key(target Target) ratebudget.Key {
	return ratebudget.Key{Provider: p.config.Provider, AccountRef: p.config.AccountRef, Endpoint: p.endpoint[target.Venue]}
}

type jobResult struct {
	page    livePage
	bars    []Bar
	held    []time.Time
	refused bool
	// readErr is the ReadSink's failure for this read. The sink is called
	// by the worker right after the read, so retrieved_at is that read's
	// receipt, not the end of the pass.
	readErr        error
	skippedForming int
	skippedInvalid int
	nullValue      int
	empty          bool
	refusals       []string
	targetError    *TargetError
	// made is true once a closing read's request went out (hk 9770).
	made bool
}

// Run polls every target with a bounded worker pool. Bars are written in target
// order so the JSONL output is deterministic. The reader's ratebudget outcome
// is recorded for every request; a refusal is retried after its RetryAfter.
//
// With the day-market source on, its targets are polled after the listed ones
// are written, and only while the day market's own windows allow it. The day
// pass polls one target alone first, as the half-open probe, and the rest
// after it, so they see the probe's outcome instead of racing it. A day target
// is skipped only when its circuit reports a window still to wait out, and
// the whole day pass stops at DayMarketBudget.
//
// The sink is flushed between the two passes and before Run returns, so rows
// the regular pass wrote are not held in a buffer while the day pass runs or
// when it fails.
func (p *Poller) Run(ctx context.Context) (report Report, err error) {
	p.pruneEmitted()
	report = Report{Targets: len(p.config.Targets), TargetSnapshot: cloneTargetSnapshot(p.targetSnapshot), Refusals: map[string]int{}}
	selected := p.selectBackfills()
	seeds := make(map[Target]livePage, len(selected))
	for _, entry := range selected {
		seeds[entry.target] = livePage{}
	}
	liveFlushed := false
	defer func() {
		if len(selected) == 0 || !liveFlushed {
			err = errors.Join(err, p.flushSink())
		}
		if err == nil && len(selected) != 0 {
			p.runBackfills(ctx, selected, seeds, &report)
		}
		if err == nil {
			p.recoverHeldEmpties(ctx, &report)
		}
		report.BackfillIncomplete = len(p.backfillPending)
	}()
	if len(p.config.Targets) == 0 {
		return report, nil
	}
	if err := p.pass(ctx, p.config.Targets, -1, time.Time{}, &report, seeds); err != nil {
		return report, err
	}
	if err := p.flushSink(); err != nil {
		return report, err
	}
	liveFlushed = true
	if err := p.closingPass(ctx, &report); err != nil {
		return report, err
	}
	if !p.config.USDayMarket {
		return report, nil
	}
	at := p.config.Clock()
	day := &DayMarketReport{State: p.config.Calendar.USDayMarket(at), Targets: len(p.dayTargets)}
	report.USDayMarket = day
	if len(p.dayTargets) == 0 || !p.config.Calendar.inUSDayWindow(at, p.config.DayMarketTrail) {
		return report, nil
	}
	day.Read = true
	liveFlushed = false
	before := report.Rows
	probe := p.dayProbe
	p.dayProbe = (p.dayProbe + 1) % len(p.dayTargets)
	err = p.pass(ctx, p.dayTargets, probe, at.Add(p.config.DayMarketBudget), &report, nil)
	day.Rows = report.Rows - before
	return report, err
}

// pass polls one target list and writes its closed bars in list order. When
// probe is an index, that target is polled alone first and the rest follow.
// A zero deadline takes no time cap.
func (p *Poller) pass(ctx context.Context, targets []Target, probe int, deadline time.Time, report *Report, seeds map[Target]livePage) error {
	results := make([]jobResult, len(targets))
	if probe >= 0 {
		results[probe] = p.pollOne(ctx, targets[probe], deadline, false)
	}
	if err := p.fanOut(ctx, targets, probe, deadline, results, seeds); err != nil {
		return err
	}

	for index, result := range results {
		report.Reads++
		report.SkippedForming += result.skippedForming
		report.SkippedInvalid += result.skippedInvalid
		report.NullValue += result.nullValue
		for _, code := range result.refusals {
			report.Refusals[code]++
		}
		if result.empty {
			report.EmptyReads++
		}
		if result.targetError != nil {
			report.Errors = append(report.Errors, *result.targetError)
			continue
		}
		target := targets[index]
		if _, selected := seeds[target]; selected {
			seeds[target] = result.page
		}
		if result.readErr != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			// The ReadSink and the Sink are independent: a database failure
			// is recorded for this target, and the read still reaches the
			// JSONL/Redis sink (whose rows a later re-read cannot restore).
			report.Errors = append(report.Errors, TargetError{Market: target.Market, Symbol: target.Symbol, Venue: target.Venue, Class: readSinkClass(result.readErr)})
		}
		p.recordHeldEmpties(target, result.held, report)
		fresh := p.unemittedBars(target, result.bars)
		report.Duplicates += len(result.bars) - len(fresh)
		if err := p.write(ctx, fresh); err != nil {
			return err
		}
		report.Rows += len(fresh)
		p.markEmitted(target, fresh)
		if result.readErr == nil {
			for _, bar := range result.bars {
				p.clearHeld(target, bar.TimeUTC)
			}
		}
	}
	return nil
}

// unemittedBars suppresses a reread of the latest value. A correction can
// return to a value emitted earlier in the session.
func (p *Poller) unemittedBars(target Target, bars []Bar) []Bar {
	emitted := p.emitted[targetKey(target)]
	fresh := make([]Bar, 0, len(bars))
	for _, bar := range bars {
		if previous, seen := emitted[bar.TimeUTC]; seen && bar.Fingerprint().IsRepeat(previous) {
			continue
		}
		fresh = append(fresh, bar)
	}
	return fresh
}

func (p *Poller) markEmitted(target Target, bars []Bar) {
	if len(bars) == 0 {
		return
	}
	key := targetKey(target)
	emitted := p.emitted[key]
	if emitted == nil {
		emitted = make(map[time.Time]BarFingerprint, len(bars))
		p.emitted[key] = emitted
	}
	for _, bar := range bars {
		emitted[bar.TimeUTC] = bar.Fingerprint()
	}
}

func (p *Poller) pruneEmitted() {
	var newest time.Time
	for _, minutes := range p.emitted {
		for minute := range minutes {
			if minute.After(newest) {
				newest = minute
			}
		}
	}
	if newest.IsZero() {
		return
	}
	cutoff := newest.Add(-emittedRetention)
	for key, minutes := range p.emitted {
		for minute := range minutes {
			if minute.Before(cutoff) {
				delete(minutes, minute)
			}
		}
		if len(minutes) == 0 {
			delete(p.emitted, key)
		}
	}
}

// readSinkClass names a ReadSink failure by a closed word: the error's own
// Class() when it has one, else write_failed. The message is never reported.
func readSinkClass(err error) string {
	var classed interface{ Class() string }
	if errors.As(err, &classed) {
		return classed.Class()
	}
	return "write_failed"
}

func targetKey(target Target) string {
	return target.Market + "|" + target.Venue + "|" + target.Symbol
}

func (p *Poller) write(ctx context.Context, bars []Bar) error {
	if p.config.Sink == nil {
		return nil
	}
	for _, bar := range bars {
		if err := p.config.Sink.Write(ctx, bar); err != nil {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	return nil
}

// fanOut polls every target except skip with a bounded worker pool, storing
// each result at the target's own index. A negative skip skips nothing.
func (p *Poller) fanOut(ctx context.Context, targets []Target, skip int, deadline time.Time, results []jobResult, seeds map[Target]livePage) error {
	return runPool(ctx, p.config.Workers, len(targets), skip, func(index int) {
		target := targets[index]
		_, captureSeed := seeds[target]
		results[index] = p.pollOne(ctx, target, deadline, captureSeed)
	})
}

// runPool calls work for every index in [0, count) except skip, on at most
// workers goroutines, and returns once they have all finished. It returns the
// context's error when the context ends before every index was handed out.
func runPool(ctx context.Context, workers, count, skip int, work func(index int)) error {
	workers = min(workers, count)
	jobs := make(chan int)
	var wait sync.WaitGroup
	for range workers {
		wait.Add(1)
		go func() {
			defer wait.Done()
			for index := range jobs {
				work(index)
			}
		}()
	}
	for index := range count {
		if index == skip {
			continue
		}
		select {
		case jobs <- index:
		case <-ctx.Done():
			close(jobs)
			wait.Wait()
			return ctx.Err()
		}
	}
	close(jobs)
	wait.Wait()
	return ctx.Err()
}

// flusher is implemented by a sink that buffers rows, such as JSONLSink.
type flusher interface {
	Flush() error
}

// flushSink pushes the sink's buffered rows out. A sink that does not buffer
// is left alone.
func (p *Poller) flushSink() error {
	if f, ok := p.config.Sink.(flusher); ok {
		return f.Flush()
	}
	return nil
}

// pollOne performs one target's read, waiting out ratebudget refusals. A day
// target is skipped only when its circuit refuses with a wait; a refusal with
// no wait means a probe is in flight, so the target waits and tries again.
// A non-zero deadline stops the waiting once the day pass is over budget.
func (p *Poller) pollOne(ctx context.Context, target Target, deadline time.Time, captureSeed bool) jobResult {
	result := jobResult{}
	key := p.Key(target)
	for {
		observedBefore := p.config.Clock()
		if !deadline.IsZero() && !observedBefore.Before(deadline) {
			result.targetError = &TargetError{Market: target.Market, Symbol: target.Symbol, Venue: target.Venue, Class: classDayBudget}
			return result
		}
		err := p.config.Limiter.Acquire(key)
		if err == nil {
			return p.fetch(ctx, target, key, observedBefore, result, captureSeed)
		}
		code := ratebudget.CodeOf(err)
		if code == "" {
			result.targetError = &TargetError{Market: target.Market, Symbol: target.Symbol, Venue: target.Venue, Class: ErrorClass(err)}
			return result
		}
		result.refusals = append(result.refusals, string(code))
		wait := time.Second
		var refusal *ratebudget.Refusal
		hasWait := errors.As(err, &refusal) && refusal.RetryAfter > 0
		if hasWait {
			wait = max(refusal.RetryAfter, time.Millisecond)
		}
		if code == ratebudget.CodeCircuitOpen && isDayVenue(target.Venue) && hasWait {
			// The day circuit is holding its window: waiting would admit one
			// probe per window and hold the next regular poll behind a failing
			// day source.
			result.targetError = &TargetError{Market: target.Market, Symbol: target.Symbol, Venue: target.Venue, Class: classCircuitOpen}
			return result
		}
		if !deadline.IsZero() && p.config.Clock().Add(wait).After(deadline) {
			result.targetError = &TargetError{Market: target.Market, Symbol: target.Symbol, Venue: target.Venue, Class: classDayBudget}
			return result
		}
		if sleepErr := p.config.Sleep(ctx, wait); sleepErr != nil {
			result.targetError = &TargetError{Market: target.Market, Symbol: target.Symbol, Venue: target.Venue, Class: ErrorClass(sleepErr)}
			return result
		}
	}
}

// localFailure reports a failure of this process's own inputs (no token, a
// refused credential host), which must not change ratebudget's endpoint health.
func localFailure(err error) bool {
	return errors.Is(err, ErrTokenUnavailable) || errors.Is(err, errTokenExpired) || errors.Is(err, ErrCredentialHost)
}

func (p *Poller) fetch(ctx context.Context, target Target, key ratebudget.Key, observedBefore time.Time, result jobResult, captureSeed bool) jobResult {
	response := p.config.Reader.Fetch(ctx, target)
	if response.Err != nil && localFailure(response.Err) {
		// A missing token or a refused credential host is not an upstream
		// failure: recording it would open the endpoint circuit and blame KIS.
		result.targetError = &TargetError{Market: target.Market, Symbol: target.Symbol, Venue: target.Venue, Class: ErrorClass(response.Err)}
		return result
	}
	p.config.Limiter.Observe(key, ratebudget.Outcome{
		StatusCode:  response.StatusCode,
		Err:         response.Err,
		RetryAfter:  response.RetryAfter,
		RateLimited: response.RateLimited,
	})
	if response.Err != nil {
		result.targetError = &TargetError{Market: target.Market, Symbol: target.Symbol, Venue: target.Venue, Class: ErrorClass(response.Err)}
		return result
	}
	receivedAt := p.config.Clock()
	if captureSeed {
		result.page = livePage{response: response, observed: observedBefore, received: receivedAt}
	}
	if len(response.Rows) == 0 {
		result.empty = true
		return result
	}
	// A seed reaches the live writer before recovery. Apply the same
	// adjacency rule so that a gap cannot first be stored as turnover.
	recovering := captureSeed
	if target.Market == "kr" && !recovering {
		recovering = slices.Contains(p.backfillPending, backfillEntry{target, backfillDay(target, observedBefore)})
	}
	frame := barsFromFrame(response.Rows, target.Market, target.Symbol, target.Venue, observedBefore, p.config.Calendar, recovering)
	for index := range frame.Bars {
		frame.Bars[index].ReceivedAt = receivedAt
	}
	result.bars = frame.Bars
	var unfilteredEdge time.Time
	if len(frame.Bars) > 0 {
		unfilteredEdge = frame.Bars[0].TimeUTC
	}
	if target.Market == "kr" {
		result.bars, result.held = holdEmptyBars(frame.Bars, func(Bar) time.Time { return observedBefore })
	}
	if p.config.Reads != nil && len(result.bars) > 0 {
		provisionalEdge := recovering && result.bars[0].TimeUTC.Equal(unfilteredEdge)
		result.readErr = p.writeLiveRead(ctx, target, observedBefore, result.bars, provisionalEdge)
	}
	result.skippedForming = frame.SkippedForming
	result.skippedInvalid = frame.SkippedInvalid
	result.nullValue = frame.NullValue
	return result
}

// writeLiveRead stores an unproven edge provisionally while preserving the
// normal live write for every other row, even if the historical walk fails.
func (p *Poller) writeLiveRead(ctx context.Context, target Target, observed time.Time, bars []Bar, recovering bool) error {
	if writer, ok := p.config.Reads.(interface {
		WriteBackfillSeed(context.Context, Target, time.Time, Bar) error
	}); ok && recovering && target.Market == "kr" && bars[0].Value == nil {
		entry := backfillEntry{target, backfillDay(target, observed)}
		// At or before the floor, recovery cannot provide a predecessor.
		// In particular, the pre-open KRX auction is a genuine live receipt.
		if !bars[0].TimeUTC.After(entry.floor()) {
			return p.config.Reads.WriteRead(ctx, target, observed, bars)
		}
		edgeErr := writer.WriteBackfillSeed(ctx, target, observed, bars[0])
		if len(bars) == 1 {
			return edgeErr
		}
		return errors.Join(edgeErr, p.config.Reads.WriteRead(ctx, target, observed, bars[1:]))
	}
	return p.config.Reads.WriteRead(ctx, target, observed, bars)
}
