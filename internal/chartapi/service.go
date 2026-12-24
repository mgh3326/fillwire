package chartapi

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/mgh3326/fillwire/internal/ratebudget"
)

// Defaults for Config zero values.
const (
	DefaultMaxWait            = 3 * time.Second
	DefaultFillTimeout        = 20 * time.Second
	DefaultMaxConcurrentFills = 8
	DefaultMaxQueuedSpans     = 16
	DefaultMaxQueuedMinutes   = 16_000
)

// ErrInvalid marks a request the caller must fix (HTTP 400).
var ErrInvalid = errors.New("chartapi: invalid request")

// ErrStore marks a database read failure (HTTP 503). The caller's fallback is
// its own database read, so the service does not guess around it.
var ErrStore = errors.New("chartapi: store unavailable")

// Config wires a Service.
type Config struct {
	Registry *Registry
	// Store is read first. Nil means nothing is stored (a dry smoke run).
	Store Store
	// History provides confirmed 1m bars absent from Store.
	History Store
	// Writer records filled bars. Nil writes nothing (dry).
	Writer Writer
	// Writes, when set, says which series the Writer may write; the others
	// are dry. Nil lets the Writer write every series. A route stays dry while
	// another writer that the fills would interfere with still owns it (the
	// Python Upbit 1m collector, until its cutover).
	Writes func(Series) bool
	// Now is the clock; nil is time.Now.
	Now func() time.Time
	// MaxWait bounds how long one request waits for a fill before it answers
	// with what exists and not_collected for the rest.
	MaxWait time.Duration
	// FillTimeout bounds one fill, which keeps running (and writing) after a
	// request stopped waiting for it, so the next request finds the bars.
	FillTimeout time.Duration
	// MaxConcurrentFills caps fills in flight across all series; a fill over
	// the cap is answered busy at once instead of queueing.
	MaxConcurrentFills int
	// MaxQueuedSpans and MaxQueuedMinutes bound the waiting minute fills.
	MaxQueuedSpans   int
	MaxQueuedMinutes int
	Logger           *slog.Logger
}

// Service answers chart requests.
type Service struct {
	registry          *Registry
	store             Store
	history           Store
	writer            Writer
	writes            func(Series) bool
	now               func() time.Time
	maxWait           time.Duration
	fillTimeout       time.Duration
	fillSlots         chan struct{}
	equityMinuteSlots chan struct{}
	logger            *slog.Logger
	ctx               context.Context
	cancel            context.CancelFunc
	workers           sync.WaitGroup
	fillMu            sync.Mutex
	foreground        map[fillKey]*fillJob
	background        *fillJob
	draining          bool
	queueChanged      chan struct{}
	queue             []*fillJob
	queuedMinutes     int
	// memory holds the slots a fetch answered without a bar (absent.go).
	memory           *slotMemory
	maxQueuedSpans   int
	maxQueuedMinutes int
	// onFillStart, when set (tests), runs as a request asks for a fill.
	onFillStart func()
}

// New validates cfg and builds a Service.
func New(cfg Config) (*Service, error) {
	if cfg.Registry == nil {
		return nil, errors.New("chartapi: registry is required")
	}
	s := &Service{
		registry:    cfg.Registry,
		store:       cfg.Store,
		history:     cfg.History,
		writer:      cfg.Writer,
		writes:      cfg.Writes,
		now:         cfg.Now,
		maxWait:     cfg.MaxWait,
		fillTimeout: cfg.FillTimeout,
		logger:      cfg.Logger,
		memory:      newSlotMemory(maxRememberedSlots),
	}
	if s.now == nil {
		s.now = time.Now
	}
	if s.maxWait <= 0 {
		s.maxWait = DefaultMaxWait
	}
	if s.fillTimeout <= 0 {
		s.fillTimeout = DefaultFillTimeout
	}
	if s.fillTimeout < s.maxWait {
		return nil, fmt.Errorf("chartapi: fill timeout %s is shorter than max wait %s", s.fillTimeout, s.maxWait)
	}
	n := cfg.MaxConcurrentFills
	if n <= 0 {
		n = DefaultMaxConcurrentFills
	}
	s.fillSlots = make(chan struct{}, n)
	s.equityMinuteSlots = make(chan struct{}, n)
	if s.logger == nil {
		s.logger = slog.New(slog.DiscardHandler)
	}
	s.ctx, s.cancel = context.WithCancel(context.Background())
	s.foreground = make(map[fillKey]*fillJob)
	s.queueChanged = make(chan struct{}, 1)
	s.maxQueuedSpans = cfg.MaxQueuedSpans
	if s.maxQueuedSpans <= 0 {
		s.maxQueuedSpans = DefaultMaxQueuedSpans
	}
	s.maxQueuedMinutes = cfg.MaxQueuedMinutes
	if s.maxQueuedMinutes <= 0 {
		s.maxQueuedMinutes = DefaultMaxQueuedMinutes
	}
	return s, nil
}

// Close cancels fills, discards queued work and waits for workers to exit.
func (s *Service) Close() {
	s.fillMu.Lock()
	s.cancel()
	for _, job := range s.queue {
		job.continuing = false
	}
	s.queue = nil
	s.queuedMinutes = 0
	s.fillMu.Unlock()
	s.workers.Wait()
}

// WriteMode reports the writer's mode (dry without a writer).
func (s *Service) WriteMode() WriteMode {
	if s.writer == nil {
		return WriteDry
	}
	return s.writer.Mode()
}

// writerFor returns the writer for a series, or nil when the series is dry.
func (s *Service) writerFor(series Series) Writer {
	if s.writer == nil || (s.writes != nil && !s.writes(series)) {
		return nil
	}
	return s.writer
}

func (s *Service) modeFor(series Series) WriteMode {
	if w := s.writerFor(series); w != nil {
		return w.Mode()
	}
	return WriteDry
}

// Query is one chart request. To may be zero for "up to now".
type Query struct {
	Market   string
	Venue    string
	Symbol   string
	Interval Interval
	// Session is the optional session parameter: only market us, a minute-based interval
	// takes it (SessionRegular, SessionPre or SessionPost).
	Session string
	From    time.Time
	To      time.Time
	// NoFill asks for the stored bars only: no fill is started, queued or
	// waited for, and missing bars are reported with fill state skipped. The
	// zero value fills as before.
	NoFill bool
}

// checkSession refuses a session parameter that is not allowed: any value
// other than the three, and any value at all outside minute-based US series.
func checkSession(q Query) error {
	if q.Session == "" {
		return nil
	}
	switch q.Session {
	case SessionRegular, SessionPre, SessionPost:
	default:
		return fmt.Errorf("%w: session must be regular, pre or post", ErrInvalid)
	}
	if q.Market != "us" || (q.Interval != Interval1m && aggregateWidth(q.Interval) == 0) {
		return fmt.Errorf("%w: session applies to market us intervals 1m, 1h and 4h only", ErrInvalid)
	}
	return nil
}

// BarStatus is one expected bar and its answer. Bar is nil when there are no
// values (no_trade, not_collected, a forming slot the upstream had no bar
// for).
type BarStatus struct {
	Time   time.Time
	Status Status
	Bar    *Bar
	// Stored is true when the values come from the database.
	Stored          bool
	Store           string
	MinutesExpected int
	MinutesPresent  int
}

// FillState is the closed set of fill outcomes in a response.
type FillState string

const (
	FillNone        FillState = "none"         // nothing was missing
	FillOK          FillState = "ok"           // the upstream answered the whole missing span
	FillPartial     FillState = "partial"      // the upstream answered part of it (page cap)
	FillTimeout     FillState = "timeout"      // the request stopped waiting; the fill continues
	FillRateLimited FillState = "rate_limited" // the source's rate budget refused within the bound
	FillBusy        FillState = "busy"         // too many fills in flight
	FillError       FillState = "error"        // the upstream failed
	FillUnavailable FillState = "unavailable"  // no fetcher serves this series
	FillSkipped     FillState = "skipped"      // bars were missing and the request asked for no fill (NoFill)
)

// FillReport describes the fill behind a response.
type FillReport struct {
	State  FillState
	Source string
	// Span is the range the fill asked the upstream for.
	Span *Range
	// Inserted is how many bars this fill inserted (write mode only).
	Inserted int
	Error    string
	// WriteError is set when the fetched bars could not be written.
	WriteError string
	// Continuing indicates a minute fill is active or queued behind this response.
	Continuing bool
}

// Response answers one Query.
type Response struct {
	Series    Series
	From      time.Time
	To        time.Time
	AsOf      time.Time
	WriteMode WriteMode
	Fill      FillReport
	Bars      []BarStatus

	// The optional history tier enables per-minute store provenance on the wire.
	includeStore bool
}

type fillResult struct {
	fetched  Fetched
	fetchErr error
	busy     bool
	inserted int
	writeErr error
	reread   *StoredRead
}

// Bars answers q: stored bars first, then a bounded, coalesced fill of the
// missing ones. A 1h or 4h request for a series with its own kline adapter
// (Binance, Upbit) is answered from that adapter in one fetch; everything else
// folds 1m bars.
func (s *Service) Bars(ctx context.Context, q Query) (*Response, error) {
	if err := checkSession(q); err != nil {
		return nil, err
	}
	width := aggregateWidth(q.Interval)
	if width != 0 && !q.NoFill {
		if adapter, err := s.registry.Lookup(q.Market, q.Venue, q.Interval, q.Session); err == nil {
			return s.barsFromKline(ctx, q, adapter, width)
		}
	}
	inputInterval := q.Interval
	if width != 0 {
		inputInterval = Interval1m
	}
	adapter, err := s.registry.Lookup(q.Market, q.Venue, inputInterval, q.Session)
	if err != nil {
		return nil, err
	}
	return s.barsFold(ctx, q, adapter, width, q.NoFill, s.now().UTC())
}

// barsFold is the minute read-and-fold path for 1h and 4h (and the direct
// path for every other interval).
func (s *Service) barsFold(ctx context.Context, q Query, adapter Adapter, width time.Duration, noFill bool, now time.Time) (*Response, error) {
	now = now.UTC()
	symbol, err := adapter.Symbol(q.Symbol)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	if q.From.IsZero() {
		return nil, fmt.Errorf("%w: from is required", ErrInvalid)
	}
	sched := adapter.Schedule
	to := q.To.UTC()
	// Bars that have not opened yet are not expected.
	started := now.Truncate(time.Minute).Add(time.Minute)
	if width == 0 {
		started = sched.Next(now)
	}
	if to.IsZero() || to.After(started) {
		to = started
	}
	from := q.From.UTC()
	if !q.To.IsZero() && !from.Before(q.To) {
		return nil, fmt.Errorf("%w: from must be before to", ErrInvalid)
	}
	series := Series{Market: adapter.Market, Venue: adapter.Venue, Symbol: symbol, Interval: adapter.Interval, Session: adapter.Session}
	resp := &Response{Series: series, From: from, To: to, AsOf: now, WriteMode: s.modeFor(series)}
	resp.Series.Interval = q.Interval
	resp.includeStore = s.history != nil && q.Interval == Interval1m
	if !from.Before(to) {
		resp.To = from
		resp.Fill.State = FillNone
		return resp, nil
	}
	window := Range{From: from, Until: to}
	var buckets []Range
	if width != 0 {
		buckets, err = aggregateBuckets(adapter, window, width)
		if err != nil {
			return nil, err
		}
		if len(buckets) == 0 {
			resp.Fill.State = FillNone
			return resp, nil
		}
		window = Range{From: buckets[0].From, Until: buckets[len(buckets)-1].Until}
		// The expected count includes the full bucket, while the minute
		// pipeline can only read minutes that have started.
		nextMinute := now.Truncate(time.Minute).Add(time.Minute)
		if window.Until.After(nextMinute) {
			window.Until = nextMinute
		}
	}

	slots, ok := sched.Slots(window, adapter.MaxBars)
	if !ok {
		return nil, fmt.Errorf("%w: range holds more than %d %s bars", ErrInvalid, adapter.MaxBars, adapter.Interval)
	}

	waitBound := time.Now().Add(s.maxWait)
	waitCtx, cancel := context.WithDeadline(ctx, waitBound)
	defer cancel()
	var stored StoredRead
	if s.store != nil {
		stored, err = s.store.Read(waitCtx, series, window)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrStore, err)
		}
	}
	storedAt := indexBars(stored.Bars)

	var historyAt map[int64]Bar
	if s.history != nil && series.Interval == Interval1m {
		historyAt, err = s.readHistory(waitCtx, series, slots, storedAt, stored.NoTrade, sched, now)
		if err != nil {
			return nil, fmt.Errorf("%w: history: %v", ErrStore, err)
		}
	}

	var missing []time.Time
	for _, slot := range slots {
		if _, ok := storedAt[slot.UnixNano()]; ok {
			continue
		}
		if _, ok := historyAt[slot.UnixNano()]; ok || inRanges(stored.NoTrade, slot) {
			continue
		}
		missing = append(missing, slot)
	}

	// A slot a recent fetch already answered without a bar is not asked again.
	// A request for stored bars only does not read that memory.
	var remembered map[int64]bool
	var unserved bool
	if !noFill {
		missing, remembered, unserved = s.memory.split(series, missing, sched.Next, now)
	}

	var fill *fillResult
	switch {
	case len(missing) == 0:
		resp.Fill.State = FillNone
		if unserved {
			resp.Fill.State = FillPartial
		}
	case noFill:
		resp.Fill.State = FillSkipped
	case adapter.Fetcher == nil:
		resp.Fill.State = FillUnavailable
	default:
		span := Range{From: missing[0], Until: sched.Next(missing[len(missing)-1])}
		resp.Fill.Source = adapter.Fetcher.Source()
		job := s.startFill(adapter, series, span, missing, waitBound)
		resp.Fill.Span = &job.key.span
		select {
		case <-job.done:
		case <-waitCtx.Done():
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		s.fillMu.Lock()
		select {
		case <-job.done:
			result := job.result
			fill = &result
			resp.Fill.State, resp.Fill.Error = fillState(result, job.key.span)
			resp.Fill.Inserted = result.inserted
			resp.Fill.WriteError = errString(result.writeErr)
		default:
			resp.Fill.State = FillTimeout
		}
		resp.Fill.Continuing = job.continuing
		s.fillMu.Unlock()
		if unserved && (resp.Fill.State == FillNone || resp.Fill.State == FillOK) {
			resp.Fill.State = FillPartial
		}
	}

	resp.Bars = s.assemble(adapter, slots, stored, storedAt, historyAt, remembered, fill, now)
	if width != 0 {
		resp.Bars = aggregateBars(buckets, resp.Bars)
	}
	return resp, nil
}

// barsFromKline answers a 1h or 4h request from the series' own kline
// adapter: one upstream fetch, no store read and nothing stored. A fetch that
// covered only part of the range without an error is still answered when the
// adapter omits no-trade bars (Upbit). On a failed request it falls back to
// stored minutes when the window fits the 1440-minute fold budget, otherwise
// every bucket is incomplete without values.
func (s *Service) barsFromKline(ctx context.Context, q Query, adapter Adapter, width time.Duration) (*Response, error) {
	now := s.now().UTC()
	symbol, err := adapter.Symbol(q.Symbol)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	if q.From.IsZero() {
		return nil, fmt.Errorf("%w: from is required", ErrInvalid)
	}
	to := q.To.UTC()
	started := now.Truncate(time.Minute).Add(time.Minute)
	if to.IsZero() || to.After(started) {
		to = started
	}
	from := q.From.UTC()
	if !q.To.IsZero() && !from.Before(q.To) {
		return nil, fmt.Errorf("%w: from must be before to", ErrInvalid)
	}
	series := Series{Market: adapter.Market, Venue: adapter.Venue, Symbol: symbol, Interval: adapter.Interval, Session: adapter.Session}
	resp := &Response{Series: series, From: from, To: to, AsOf: now, WriteMode: WriteDry}
	if !from.Before(to) {
		resp.To = from
		resp.Fill.State = FillNone
		return resp, nil
	}
	buckets, err := klineBuckets(adapter, Range{From: from, Until: to}, width)
	if err != nil {
		return nil, err
	}
	if len(buckets) == 0 {
		resp.Fill.State = FillNone
		return resp, nil
	}
	if adapter.Fetcher == nil {
		resp.Fill.State = FillUnavailable
		return s.klineFailureFallback(ctx, q, width, buckets, now, resp)
	}
	span := Range{From: buckets[0].From, Until: buckets[len(buckets)-1].Until}
	waitBound := time.Now().Add(s.maxWait)
	waitCtx, cancel := context.WithDeadline(ctx, waitBound)
	defer cancel()
	resp.Fill.Source = adapter.Fetcher.Source()
	starts := make([]time.Time, len(buckets))
	for i, bucket := range buckets {
		starts[i] = bucket.From
	}
	job := s.startFill(adapter, series, span, starts, waitBound)
	resp.Fill.Span = &job.key.span
	select {
	case <-job.done:
	case <-waitCtx.Done():
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	var result fillResult
	state := FillTimeout
	s.fillMu.Lock()
	select {
	case <-job.done:
		result = job.result
		state, resp.Fill.Error = fillState(result, job.key.span)
		resp.Fill.Inserted = result.inserted
		resp.Fill.WriteError = errString(result.writeErr)
	default:
		resp.Fill.State = FillTimeout
	}
	resp.Fill.Continuing = job.continuing
	s.fillMu.Unlock()
	resp.Fill.State = state
	// For an upstream that omits no-trade bars, a walk stopped by its page cap
	// still answers the buckets it covered. Others take the failure rule.
	if state == FillOK || (state == FillPartial && adapter.OmitsNoTrade) {
		resp.Bars = klineBars(adapter, buckets, result.fetched)
		return resp, nil
	}
	return s.klineFailureFallback(ctx, q, width, buckets, now, resp)
}

// klineFailureFallback answers a failed or unavailable kline request: stored
// minutes folded without a fill when the window fits the 1440-minute budget,
// otherwise every bucket incomplete without values.
func (s *Service) klineFailureFallback(ctx context.Context, q Query, width time.Duration, buckets []Range, now time.Time, resp *Response) (*Response, error) {
	state := resp.Fill.State
	foldAdapter, foldErr := s.registry.Lookup(q.Market, q.Venue, Interval1m, q.Session)
	if foldErr == nil && fitsMinuteBudget(buckets, foldAdapter.MaxBars) {
		folded, err := s.barsFold(ctx, q, foldAdapter, width, true, now)
		if err != nil {
			return nil, err
		}
		folded.WriteMode = WriteDry
		folded.Fill.State = state
		folded.Fill.Error = resp.Fill.Error
		folded.Fill.Source = resp.Fill.Source
		folded.Fill.Span = resp.Fill.Span
		folded.Fill.Inserted = 0
		folded.Fill.Continuing = false
		return folded, nil
	}
	resp.Bars = incompleteKlineBars(buckets)
	return resp, nil
}

// klineBuckets selects bucket starts on the UTC grid exactly as
// aggregateBuckets does for crypto, capped at the kline adapter's MaxBars.
func klineBuckets(adapter Adapter, window Range, width time.Duration) ([]Range, error) {
	limitError := fmt.Errorf("%w: range holds more than %d %s bars", ErrInvalid, adapter.MaxBars, adapter.Interval)
	start := window.From.Truncate(width)
	if start.Before(window.From) {
		start = start.Add((window.From.Sub(start) / width) * width)
		if start.Before(window.From) {
			start = start.Add(width)
		}
	}
	var out []Range
	for ; start.Before(window.Until); start = start.Add(width) {
		if len(out) >= adapter.MaxBars {
			return nil, limitError
		}
		out = append(out, Range{From: start, Until: start.Add(width)})
	}
	return out, nil
}

// fitsMinuteBudget reports whether the buckets' expected minutes fit the
// fold path's minute budget.
func fitsMinuteBudget(buckets []Range, max int) bool {
	total := 0
	for _, bucket := range buckets {
		total += minuteStarts(bucket)
		if total > max {
			return false
		}
	}
	return total <= max
}

func incompleteKlineBars(buckets []Range) []BarStatus {
	out := make([]BarStatus, 0, len(buckets))
	for _, bucket := range buckets {
		out = append(out, BarStatus{Time: bucket.From, Status: StatusIncomplete, MinutesExpected: minuteStarts(bucket)})
	}
	return out
}

// klineBars builds the decision-table answer for one kline fetch: confirmed
// for a final bucket, incomplete while fewer minutes started than expected,
// forming in the last minute and until final. A bucket without a row is
// incomplete without values, except when the adapter omits no-trade bars and
// the fetch covered the bucket: then it is no_trade once final and forming
// before that.
func klineBars(adapter Adapter, buckets []Range, fetched Fetched) []BarStatus {
	rows := indexBars(fetched.Bars)
	out := make([]BarStatus, 0, len(buckets))
	for _, bucket := range buckets {
		expected := minuteStarts(bucket)
		item := BarStatus{Time: bucket.From, MinutesExpected: expected}
		row, ok := rows[bucket.From.UnixNano()]
		if !ok {
			item.Status = StatusIncomplete
			if adapter.OmitsNoTrade && inRanges(fetched.Covered, bucket.From) {
				item.Status = StatusNoTrade
				if adapter.Schedule.FinalAt(bucket.From).After(fetched.AsOf) {
					item.Status = StatusForming
				}
			}
			out = append(out, item)
			continue
		}
		bar := row
		item.Bar = &bar
		if !adapter.Schedule.FinalAt(bucket.From).After(fetched.AsOf) {
			item.Status = StatusConfirmed
			item.MinutesPresent = expected
		} else {
			nextMinute := fetched.AsOf.Truncate(time.Minute).Add(time.Minute)
			until := bucket.Until
			if nextMinute.Before(until) {
				until = nextMinute
			}
			present := 0
			if bucket.From.Before(until) {
				present = minuteStarts(Range{From: bucket.From, Until: until})
			}
			if present > expected {
				present = expected
			}
			item.MinutesPresent = present
			if present < expected {
				item.Status = StatusIncomplete
			} else {
				item.Status = StatusForming
			}
		}
		out = append(out, item)
	}
	return out
}

// readHistory bounds the study database read to the confirmed operational gaps.
func (s *Service) readHistory(ctx context.Context, series Series, slots []time.Time, stored map[int64]Bar, noTrade []Range, sched Schedule, now time.Time) (map[int64]Bar, error) {
	var span Range
	want := make(map[int64]struct{})
	for _, slot := range slots {
		key := slot.UnixNano()
		if _, ok := stored[key]; ok || inRanges(noTrade, slot) || sched.FinalAt(slot).After(now) {
			continue
		}
		if span.From.IsZero() {
			span.From = slot
		}
		span.Until = slot.Add(time.Minute)
		want[key] = struct{}{}
	}
	if span.Empty() {
		return nil, nil
	}
	read, err := s.history.Read(ctx, series, span)
	if err != nil {
		return nil, err
	}
	out := make(map[int64]Bar, len(read.Bars))
	for _, bar := range read.Bars {
		key := bar.Time.UnixNano()
		if _, ok := want[key]; ok {
			bar.Closed = true
			out[key] = bar
		}
	}
	return out, nil
}

func fillState(r fillResult, span Range) (FillState, string) {
	if r.busy {
		return FillBusy, ""
	}
	if r.fetchErr != nil {
		msg := r.fetchErr.Error()
		var refusal *ratebudget.Refusal
		var upstream RateLimitError
		switch {
		case errors.As(r.fetchErr, &refusal):
			return FillRateLimited, msg
		case errors.As(r.fetchErr, &upstream) && upstream.RateLimited():
			return FillRateLimited, msg
		case errors.Is(r.fetchErr, context.DeadlineExceeded):
			return FillTimeout, msg
		}
		return FillError, msg
	}
	if !coversRange(r.fetched.Covered, span) {
		return FillPartial, ""
	}
	return FillOK, ""
}

func (s *Service) fill(adapter Adapter, series Series, span Range, missing []time.Time, waitBound time.Time) (result fillResult) {
	slots := s.fillSlots
	if series.Interval == Interval1m && (series.Market == "kr" || series.Market == "us") {
		slots = s.equityMinuteSlots
	}
	select {
	case slots <- struct{}{}:
	default:
		return fillResult{busy: true}
	}
	defer func() { <-slots }()
	if err := s.ctx.Err(); err != nil {
		return fillResult{fetchErr: err}
	}
	defer func() {
		if r := recover(); r != nil {
			s.logger.Error("chart fill panicked", "series", series.Key(), "panic", fmt.Sprint(r))
			result = fillResult{fetchErr: fmt.Errorf("chartapi: fill panicked: %v", r)}
		}
	}()
	ctx, cancel := context.WithTimeout(s.ctx, s.fillTimeout)
	defer cancel()
	background := waitBound.IsZero()
	// The dispatcher waits on refusals so other providers can run meanwhile.
	if background {
		waitBound = time.Now()
	}
	fetched, err := adapter.Fetcher.Fetch(WithWaitBound(ctx, waitBound), series, span)
	result = fillResult{fetched: fetched, fetchErr: err}
	// Recorded once the writes are done, so an identical request arriving
	// before then still joins this fill. The kline path records nothing.
	if aggregateWidth(adapter.Interval) == 0 {
		defer s.recordFetch(adapter, series, missing, fetched)
	}
	if background {
		cancel()
		// Partial pages remain writable after the fetch deadline.
		writeCtx, finishWrite := context.WithTimeout(s.ctx, s.fillTimeout)
		defer finishWrite()
		ctx = writeCtx
	}

	want := make(map[int64]struct{}, len(missing))
	for _, t := range missing {
		want[t.UnixNano()] = struct{}{}
	}
	var final []Bar
	for _, bar := range fetched.Bars {
		if _, ok := want[bar.Time.UnixNano()]; !ok {
			continue
		}
		if adapter.Schedule.FinalAt(bar.Time).After(fetched.AsOf) {
			continue
		}
		final = append(final, bar)
	}
	// A 1h/4h kline adapter answers directly: there is no table for these
	// bars, so no writer and no attempt recording.
	mode := s.modeFor(series)
	if aggregateWidth(adapter.Interval) == 0 {
		writer := s.writerFor(series)
		if recorder, ok := writer.(AttemptRecorder); ok {
			finalAt := make(map[int64]bool, len(final))
			for _, b := range final {
				finalAt[b.Time.UnixNano()] = true
			}
			var attempted []time.Time
			for _, t := range missing {
				certain := !adapter.Schedule.FinalAt(t).After(fetched.AsOf) && inRanges(fetched.Covered, t)
				if certain || finalAt[t.UnixNano()] {
					attempted = append(attempted, t)
				}
			}
			if len(attempted) > 0 {
				if err := recorder.RecordAttempt(ctx, series, attempted); err != nil {
					result.writeErr = err
				}
			}
		}
		if writer != nil && len(final) > 0 && result.writeErr == nil {
			result.inserted, result.writeErr = writer.Write(ctx, series, final)
			if result.writeErr == nil && writer.Mode() == WriteDB && s.store != nil {
				// Another writer may hold some of these bars already (ON CONFLICT
				// DO NOTHING kept its row), so answer from what is stored.
				if again, err := s.store.Read(ctx, series, span); err == nil {
					result.reread = &again
				}
			}
		}
	} else {
		mode = WriteDry
	}
	s.logger.Info("chart fill",
		"series", series.Key(),
		"span_from", span.From, "span_until", span.Until,
		"fetched", len(fetched.Bars), "final", len(final), "inserted", result.inserted,
		"mode", mode, "fetch_error", errString(err), "write_error", errString(result.writeErr))
	return result
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func (s *Service) assemble(adapter Adapter, slots []time.Time, stored StoredRead, storedAt, historyAt map[int64]Bar, remembered map[int64]bool, fill *fillResult, now time.Time) []BarStatus {
	var fetchedAt, rereadAt map[int64]Bar
	if fill != nil {
		fetchedAt = indexBars(fill.fetched.Bars)
		if fill.reread != nil {
			rereadAt = indexBars(fill.reread.Bars)
		}
	}
	sched := adapter.Schedule
	out := make([]BarStatus, 0, len(slots))
	for _, slot := range slots {
		key := slot.UnixNano()
		if bar, ok := storedAt[key]; ok {
			out = append(out, storedStatus(slot, bar, "operational"))
			continue
		}
		if inRanges(stored.NoTrade, slot) {
			out = append(out, BarStatus{Time: slot, Status: StatusNoTrade})
			continue
		}
		if bar, ok := historyAt[key]; ok {
			out = append(out, storedStatus(slot, bar, "history"))
			continue
		}
		if bar, ok := rereadAt[key]; ok {
			out = append(out, storedStatus(slot, bar, "operational"))
			continue
		}
		if bar, ok := fetchedAt[key]; ok {
			status := StatusConfirmed
			if sched.FinalAt(slot).After(fill.fetched.AsOf) {
				status = StatusForming
			}
			b := bar
			out = append(out, BarStatus{Time: slot, Status: status, Bar: &b, Store: "rest"})
			continue
		}
		if fill != nil && adapter.OmitsNoTrade && inRanges(fill.fetched.Covered, slot) && !sched.FinalAt(slot).After(fill.fetched.AsOf) {
			out = append(out, BarStatus{Time: slot, Status: StatusNoTrade})
			continue
		}
		// A remembered absent slot answers as right after the covering fetch.
		// A remembered unserved slot falls through to not_collected.
		if unserved, ok := remembered[key]; ok && !unserved && adapter.OmitsNoTrade {
			out = append(out, BarStatus{Time: slot, Status: StatusNoTrade})
			continue
		}
		if sched.FinalAt(slot).After(now) {
			out = append(out, BarStatus{Time: slot, Status: StatusForming})
			continue
		}
		out = append(out, BarStatus{Time: slot, Status: StatusNotCollected})
	}
	return out
}

func storedStatus(slot time.Time, bar Bar, store string) BarStatus {
	status := StatusConfirmed
	if !bar.Closed {
		status = StatusForming
	}
	b := bar
	return BarStatus{Time: slot, Status: status, Bar: &b, Stored: true, Store: store}
}

func indexBars(bars []Bar) map[int64]Bar {
	out := make(map[int64]Bar, len(bars))
	for _, b := range bars {
		out[b.Time.UnixNano()] = b
	}
	return out
}

func inRanges(ranges []Range, t time.Time) bool {
	for _, r := range ranges {
		if r.Contains(t) {
			return true
		}
	}
	return false
}

// coversRange reports whether the union of ranges contains all of want.
func coversRange(ranges []Range, want Range) bool {
	cursor := want.From
	for progressed := true; progressed && cursor.Before(want.Until); {
		progressed = false
		for _, r := range ranges {
			if r.Contains(cursor) && r.Until.After(cursor) {
				cursor = r.Until
				progressed = true
			}
		}
	}
	return !cursor.Before(want.Until)
}
