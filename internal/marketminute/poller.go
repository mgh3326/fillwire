package marketminute

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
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
	Rows        []FrameRow
	StatusCode  int
	RetryAfter  time.Duration
	RateLimited bool
	// HasMore is the overseas minute endpoint's output1 next/more flag. It is
	// false for domestic pages and for responses without pagination metadata.
	HasMore bool
	Err     error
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
	// Origin is "backfill" for a promotion-recovery page; empty for the live
	// trailing read.
	Origin string `json:"origin,omitempty"`
}

// Report is the run summary the command prints.
type Report struct {
	Targets        int `json:"targets"`
	Reads          int `json:"reads"`
	Rows           int `json:"rows"`
	SkippedForming int `json:"skipped_forming"`
	SkippedInvalid int `json:"skipped_invalid"`
	NullValue      int `json:"null_value"`
	EmptyReads     int `json:"empty_reads"`
	Duplicates     int `json:"duplicates"`
	// BackfillPages counts time-cursor/keyb page reads in this poll. Completed and
	// Incomplete count promotion backfills, not pages.
	BackfillPages      int `json:"backfill_pages"`
	BackfillCompleted  int `json:"backfill_completed"`
	BackfillIncomplete int `json:"backfill_incomplete"`
	// TargetSnapshot identifies the targets answer this poll used when the
	// list came from auto_trader.
	TargetSnapshot *TargetSnapshot `json:"target_snapshot,omitempty"`
	Refusals       map[string]int  `json:"refusals,omitempty"`
	Errors         []TargetError   `json:"errors,omitempty"`
	// USDayMarket is absent unless the day-market source is on.
	USDayMarket *DayMarketReport `json:"us_day_market,omitempty"`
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
	// KRBackfillPageBudget and USBackfillPageBudget cap one promoted target's
	// recovery pages in one poll. Zero takes the auto_trader-shaped defaults
	// (one KR time-cursor page, eight overseas keyb pages); an incomplete walk resumes
	// on the next poll.
	KRBackfillPageBudget int
	USBackfillPageBudget int
}

// Poller runs one concurrent shadow poll over a target list.
type Poller struct {
	config   Config
	endpoint map[string]string
	// emitted is the latest value fingerprint and the latest live/backfill
	// receipt fingerprint of each minute per target. A poll re-reads the same
	// trailing KIS page, and promotion backfill reads minutes below that page,
	// so exact fingerprints (not a high watermark) are what keep repeated rows
	// out while still admitting each corrected value once. The latest
	// fingerprint is what matters for ordinary output: a correction back to a
	// value seen before the current one is a change and is emitted once.
	emitted map[string]map[time.Time]emittedMinuteState
	// targetSnapshot is the metadata of the targets answer currently planned.
	targetSnapshot *TargetSnapshot
	// seenTargets and targetsBaseline tell a mid-session addition from the
	// process's initial target list. A target that leaves and returns is not an
	// addition again.
	seenTargets     map[string]bool
	targetsBaseline bool
	backfills       map[string]*targetBackfill
	// backfillOffset rotates which incomplete recovery is walked first on each
	// poll, so a symbol cannot monopolize the shared rate limiter merely by
	// appearing first in the target list.
	backfillOffset int
	// dayTargets are derived from the listed US targets; empty when the
	// day-market source is off.
	dayTargets []Target
	// dayProbe indexes the day target that probes the half-open day circuit
	// on the next day pass. It advances after every day pass that reads, so a
	// target that always fails cannot hold the probe.
	dayProbe int
}

const (
	defaultWorkers = 4
	// emittedRetention bounds the dedupe memory of a long-lived process. A KR
	// or US session is far shorter than two days; older minute keys can never
	// collide with the current session.
	emittedRetention = 48 * time.Hour
	// DefaultKRBackfillPageBudget mirrors auto_trader's one extra KR page per
	// promoted target and run; DefaultUSBackfillPageBudget mirrors its overseas
	// keyb walk budget. Both resume on the next poll when the session is longer.
	DefaultKRBackfillPageBudget = 1
	DefaultUSBackfillPageBudget = 8
)

type barFingerprint [32]byte

type emittedMinuteState struct {
	hasLatest           bool
	latestFingerprint   barFingerprint
	latestBackfill      bool
	hasLive             bool
	liveFingerprint     barFingerprint
	liveSince           time.Time
	liveValueUnproven   bool
	hasBackfill         bool
	backfillFingerprint barFingerprint
}

func noteLiveFingerprint(state emittedMinuteState, fingerprint barFingerprint, bar Bar) emittedMinuteState {
	if !state.hasLive || state.liveFingerprint != fingerprint {
		// The first receipt of this live value is its evidence time. Unchanged
		// rereads must not move it forward, or an honestly newer recovery page
		// could never correct the live value back.
		state.liveSince = bar.ReceivedAt
		state.liveValueUnproven = bar.Value == nil
	}
	state.hasLive = true
	state.liveFingerprint = fingerprint
	return state
}

func staleRecoveredCopy(bar Bar, state emittedMinuteState) bool {
	if !state.hasLive || state.liveSince.IsZero() || bar.ReceivedAt.IsZero() {
		return false
	}
	if !bar.ReceivedAt.Before(state.liveSince) {
		return false
	}
	// KR's chain-edge live bar can carry the right OHLCV with an unproven NULL
	// turnover. Recovery exists to fill exactly that value, even when the page
	// that carries the proof was received before the live reread.
	if state.liveValueUnproven && bar.Value != nil {
		withoutValue := bar
		withoutValue.Value = nil
		if fingerprintBar(withoutValue) == state.liveFingerprint {
			return false
		}
	}
	return true
}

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
	if config.KRBackfillPageBudget == 0 {
		config.KRBackfillPageBudget = DefaultKRBackfillPageBudget
	}
	if config.USBackfillPageBudget == 0 {
		config.USBackfillPageBudget = DefaultUSBackfillPageBudget
	}
	if config.KRBackfillPageBudget < 0 || config.USBackfillPageBudget < 0 {
		return nil, fmt.Errorf("%w: backfill page budgets must not be negative", ErrConfig)
	}
	dayTargets, endpoints, err := planTargets(config.Targets, config.USDayMarket)
	if err != nil {
		return nil, err
	}
	seen := make(map[string]bool, len(config.Targets))
	for _, target := range config.Targets {
		seen[targetKey(target)] = true
	}
	return &Poller{
		config:          config,
		endpoint:        endpoints,
		emitted:         make(map[string]map[time.Time]emittedMinuteState),
		seenTargets:     seen,
		targetsBaseline: len(config.Targets) > 0,
		backfills:       make(map[string]*targetBackfill),
		dayTargets:      dayTargets,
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
	return p.SetTargetsWithSnapshot(targets, nil, nil)
}

// SetTargetsWithSnapshot is SetTargets with the target answer's snapshot
// metadata and the symbols auto_trader marked for promotion backfill.
func (p *Poller) SetTargetsWithSnapshot(targets []Target, snapshot *TargetSnapshot, backfillSymbols []string) error {
	dayTargets, endpoints, err := planTargets(targets, p.config.USDayMarket)
	if err != nil {
		return err
	}
	p.noteTargetUpdate(targets, backfillSymbols)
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
	bars []Bar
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
	// Every run gets at most one pre-day/pass-level flush attempt, even when a
	// pass fails or the target list is empty. The deferred flush is reserved for
	// rows written after that point (the day pass), so a full retry queue is not
	// scanned twice back-to-back in one poll.
	flushPending := true
	defer func() {
		if flushPending {
			err = errors.Join(err, p.flushSink())
		}
	}()
	p.pruneEmitted()
	report = Report{Targets: len(p.config.Targets), TargetSnapshot: cloneTargetSnapshot(p.targetSnapshot), Refusals: map[string]int{}}
	if len(p.config.Targets) == 0 {
		return report, nil
	}
	if err := p.pass(ctx, p.config.Targets, -1, time.Time{}, &report); err != nil {
		return report, err
	}
	waiting, err := p.runBackfills(ctx, &report)
	if err != nil {
		return report, err
	}
	flushErr := p.flushSink()
	flushPending = false
	if flushErr != nil {
		return report, flushErr
	}
	p.completeBackfills(waiting, &report)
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
	before := report.Rows
	probe := p.dayProbe
	p.dayProbe = (p.dayProbe + 1) % len(p.dayTargets)
	err = p.pass(ctx, p.dayTargets, probe, at.Add(p.config.DayMarketBudget), &report)
	day.Rows = report.Rows - before
	if err != nil || report.Rows > before {
		flushPending = true
	}
	return report, err
}

// pass polls one target list and writes its closed bars in list order. When
// probe is an index, that target is polled alone first and the rest follow.
// A zero deadline takes no time cap.
func (p *Poller) pass(ctx context.Context, targets []Target, probe int, deadline time.Time, report *Report) error {
	results := make([]jobResult, len(targets))
	if probe >= 0 {
		results[probe] = p.pollOne(ctx, targets[probe], deadline)
	}
	if err := p.fanOut(ctx, targets, probe, deadline, results); err != nil {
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
		p.seedBackfillFromLive(target, result.bars)
		if result.readErr != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			// The ReadSink and the Sink are independent: a database failure
			// is recorded for this target, and the read still reaches the
			// JSONL/Redis sink (whose rows a later re-read cannot restore).
			report.Errors = append(report.Errors, TargetError{Market: target.Market, Symbol: target.Symbol, Venue: target.Venue, Class: readSinkClass(result.readErr)})
		}
		fresh := p.unemittedBars(target, result.bars)
		report.Duplicates += len(result.bars) - len(fresh)
		if err := p.write(ctx, fresh); err != nil {
			return err
		}
		report.Rows += len(fresh)
		p.markEmitted(target, fresh)
	}
	return nil
}

// seedBackfillFromLive starts a recovery walk at the oldest minute the live
// trailing page already proved, inclusive. That one overlap is deliberate: KR
// values are cumulative, and the overlap lets the completed chain correct the
// live frame's unproven edge value instead of guessing it.
func (p *Poller) seedBackfillFromLive(target Target, bars []Bar) {
	state := p.backfills[targetKey(target)]
	if state == nil || !state.cursor.IsZero() || len(bars) == 0 {
		return
	}
	oldest := bars[0].TimeUTC
	for _, bar := range bars[1:] {
		if bar.TimeUTC.Before(oldest) {
			oldest = bar.TimeUTC
		}
	}
	if target.Market == "us" {
		// Overseas KEYB continues before the oldest bar already read.
		state.cursor = oldest.Add(-time.Minute)
	} else {
		// The KR time cursor is the oldest known minute itself (auto_trader's
		// inclusive overlap, which also proves the cumulative-value chain).
		state.cursor = oldest
	}
	if state.startCursor.IsZero() {
		state.startCursor = state.cursor
	}
}

// unemittedBars drops minutes whose exact value fingerprint was already
// emitted for the target. KIS returns the same trailing page every poll and a
// backfill overlaps it, so a high watermark would either repeat old rows or
// suppress them forever; exact fingerprints admit a correction once and an
// unchanged row never.
func (p *Poller) unemittedBars(target Target, bars []Bar) []Bar {
	key := targetKey(target)
	emitted := p.emitted[key]
	fresh := make([]Bar, 0, len(bars))
	pending := make(map[time.Time]emittedMinuteState, len(bars))
	for _, bar := range bars {
		fingerprint := fingerprintBar(bar)
		state, seen := pending[bar.TimeUTC]
		if !seen {
			state = emitted[bar.TimeUTC]
		}
		emit := false
		if bar.Backfill {
			// A row already received live needs no backfill replacement, and a
			// recovered row already emitted is historical evidence rather than a
			// new correction. Re-emitting it would move consumers backwards when
			// the live page has already corrected the minute. The one exception
			// is durable recovery delivery: when the earlier copy never landed,
			// the re-walk offers the same values once more as a delivery retry.
			// Ordinary outputs skip that flag; idempotent database writers absorb
			// any copy that had in fact landed.
			liveSame := state.hasLive && state.liveFingerprint == fingerprint
			backfillSame := state.hasBackfill && state.backfillFingerprint == fingerprint
			emit = !liveSame && !backfillSame && !staleRecoveredCopy(bar, state)
			if !emit && backfillSame && !deliveryAcknowledged(p.config.Sink, bar) {
				bar.DeliveryRetry = true
				emit = true
			}
		} else if state.hasLive && state.liveFingerprint == fingerprint {
			// This exact live value was already emitted. In particular, the
			// trailing page may keep returning its own unproven chain-edge value
			// after a completed backfill corrected that overlap minute; that is
			// not a new correction and must not oscillate against the recovery.
			emit = false
		} else if !state.hasLatest || state.latestFingerprint != fingerprint {
			// A value that differs from the minute's latest emitted value is a
			// correction, even when it equals a value emitted before that latest
			// one (A -> B -> A).
			emit = true
		} else if state.latestBackfill {
			// The first live reread of the same values after a backfill is not
			// new minute data, but it is genuine first-receipt evidence. Offer
			// it once for the writer and keep it out of ordinary outputs.
			if !state.hasLive || state.liveFingerprint != fingerprint {
				bar.ReceiptReplacement = true
				emit = true
			}
		}
		if !emit {
			continue
		}
		fresh = append(fresh, bar)
		state.hasLatest = true
		state.latestFingerprint = fingerprint
		state.latestBackfill = bar.Backfill
		if bar.Backfill {
			state.hasBackfill = true
			state.backfillFingerprint = fingerprint
		} else {
			state = noteLiveFingerprint(state, fingerprint, bar)
		}
		pending[bar.TimeUTC] = state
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
		emitted = make(map[time.Time]emittedMinuteState, len(bars))
		p.emitted[key] = emitted
	}
	for _, bar := range bars {
		fingerprint := fingerprintBar(bar)
		state := emitted[bar.TimeUTC]
		state.hasLatest = true
		state.latestFingerprint = fingerprint
		state.latestBackfill = bar.Backfill
		if bar.Backfill {
			state.hasBackfill = true
			state.backfillFingerprint = fingerprint
		} else {
			state = noteLiveFingerprint(state, fingerprint, bar)
		}
		emitted[bar.TimeUTC] = state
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

func fingerprintBar(bar Bar) barFingerprint {
	value := "<nil>"
	if bar.Value != nil {
		value = *bar.Value
	}
	parts := []string{bar.Open, bar.High, bar.Low, bar.Close, bar.Volume, value, bar.Source, bar.SessionSegment}
	sum := sha256.Sum256([]byte(strings.Join(parts, "\x1f")))
	var fingerprint barFingerprint
	copy(fingerprint[:], sum[:len(fingerprint)])
	return fingerprint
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

func deliveryAcknowledged(sink Sink, bar Bar) bool {
	ack, ok := sink.(DeliveryAcknowledger)
	return !ok || ack.DeliveryAcknowledged(bar)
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
func (p *Poller) fanOut(ctx context.Context, targets []Target, skip int, deadline time.Time, results []jobResult) error {
	workers := min(p.config.Workers, len(targets))
	jobs := make(chan int)
	var wait sync.WaitGroup
	for range workers {
		wait.Add(1)
		go func() {
			defer wait.Done()
			for index := range jobs {
				results[index] = p.pollOne(ctx, targets[index], deadline)
			}
		}()
	}
	for index := range targets {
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
func (p *Poller) pollOne(ctx context.Context, target Target, deadline time.Time) jobResult {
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
			return p.fetch(ctx, target, key, observedBefore, result)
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

func (p *Poller) fetch(ctx context.Context, target Target, key ratebudget.Key, observedBefore time.Time, result jobResult) jobResult {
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
	if len(response.Rows) == 0 {
		result.empty = true
		return result
	}
	receivedAt := p.config.Clock()
	frame := BarsFromFrame(response.Rows, target.Market, target.Symbol, target.Venue, observedBefore, p.config.Calendar)
	for index := range frame.Bars {
		frame.Bars[index].ReceivedAt = receivedAt
	}
	result.bars = frame.Bars
	if p.config.Reads != nil && len(frame.Bars) > 0 {
		result.readErr = p.config.Reads.WriteRead(ctx, target, observedBefore, frame.Bars)
	}
	result.skippedForming = frame.SkippedForming
	result.skippedInvalid = frame.SkippedInvalid
	result.nullValue = frame.NullValue
	return result
}
