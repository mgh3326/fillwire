package binancebars

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Config wires a Runner. Symbols holds each venue's watch set separately.
type Config struct {
	Symbols map[Venue][]string
	Sink    Sink
	REST    map[Venue]*RESTClient
	Dial    DialFunc
	// Stored, when set, returns the minutes of a series already stored in
	// [from, to); write mode reads the table. They are not refetched, and
	// every other minute of the window is filled, so a hole behind the
	// newest stored row is repaired after a restart.
	Stored func(ctx context.Context, venue Venue, symbol string, from, to time.Time) ([]time.Time, error)
	// Backfill is the look-back window: at start, and on every fill, minutes
	// older than now - Backfill are not filled (outage lookback bound).
	Backfill time.Duration
	// Sweep is how often every series is checked for missing minutes.
	Sweep  time.Duration
	Now    func() time.Time
	Sleep  func(context.Context, time.Duration) error
	Logger *slog.Logger
}

type series struct {
	venue  Venue
	symbol string
}

type minuteState uint8

const (
	stateWritten minuteState = iota + 1
	// stateEmpty is a minute REST answered without a kline.
	stateEmpty
	// statePending is a traded bar this process holds but the sink has not
	// acknowledged. It is never resolved by a later REST omission: the bar
	// is kept in pendingBars and written again until the sink accepts it.
	statePending
)

// Stats are cumulative counters of one run.
type Stats struct {
	WSBars, RESTBars, Written, Duplicates, Malformed, NoTrade, WriteErrors, FillErrors int64
}

// Runner streams closed bars for every configured series and fills missing
// minutes from REST. All sink writes happen on one goroutine.
type Runner struct {
	cfg Config

	mu       sync.Mutex
	frontier map[series]time.Time
	state    map[Key]minuteState
	// pendingBars holds the bars of statePending minutes.
	pendingBars map[Key]Bar
	// pinned, when set, fixes the fill window [pinFrom, pinTo) for RunOnce
	// so a retry pass cannot slide past a minute the first pass missed.
	pinned         bool
	pinFrom, pinTo time.Time

	wsBars, restBars, written, duplicates, malformed, noTrade, writeErrors, fillErrors atomic.Int64
}

// NewRunner validates cfg.
func NewRunner(cfg Config) (*Runner, error) {
	if cfg.Sink == nil || len(cfg.Symbols) == 0 {
		return nil, errors.New("binancebars: runner needs a sink and at least one venue")
	}
	for venue, symbols := range cfg.Symbols {
		if _, err := ParseVenue(string(venue)); err != nil {
			return nil, err
		}
		if len(symbols) == 0 || cfg.REST[venue] == nil {
			return nil, fmt.Errorf("binancebars: %s needs symbols and a REST client", venue)
		}
		if cfg.REST[venue].venue != venue {
			return nil, fmt.Errorf("binancebars: %s REST client belongs to another venue", venue)
		}
		for _, s := range symbols {
			if !ValidSymbol(s) {
				return nil, fmt.Errorf("binancebars: invalid symbol %q", s)
			}
		}
	}
	if cfg.Backfill <= 0 {
		cfg.Backfill = time.Hour
	}
	if cfg.Sweep <= 0 {
		cfg.Sweep = 30 * time.Second
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Sleep == nil {
		cfg.Sleep = sleepContext
	}
	if cfg.Dial == nil {
		cfg.Dial = Dial
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	return &Runner{cfg: cfg, frontier: map[series]time.Time{}, state: map[Key]minuteState{}, pendingBars: map[Key]Bar{}}, nil
}

// Stats returns the counters so far.
func (r *Runner) Stats() Stats {
	return Stats{
		WSBars: r.wsBars.Load(), RESTBars: r.restBars.Load(), Written: r.written.Load(),
		Duplicates: r.duplicates.Load(), Malformed: r.malformed.Load(), NoTrade: r.noTrade.Load(),
		WriteErrors: r.writeErrors.Load(), FillErrors: r.fillErrors.Load(),
	}
}

func (r *Runner) venues() []Venue {
	out := make([]Venue, 0, len(r.cfg.Symbols))
	for v := range r.cfg.Symbols {
		out = append(out, v)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func (r *Runner) floor() time.Time {
	if r.pinned {
		return r.pinFrom
	}
	return r.cfg.Now().UTC().Add(-r.cfg.Backfill).Truncate(time.Minute)
}

// target is the exclusive end of a fill: the minute after the newest
// REST-closed bar less slack, or the pinned end.
func (r *Runner) target(slack time.Duration) time.Time {
	if r.pinned {
		return r.pinTo
	}
	return r.cfg.Now().UTC().Add(-RESTCloseMargin - slack).Truncate(time.Minute).Add(time.Minute)
}

func (r *Runner) init(ctx context.Context) error {
	floor := r.floor()
	now := r.cfg.Now().UTC()
	for _, venue := range r.venues() {
		for _, symbol := range r.cfg.Symbols[venue] {
			r.frontier[series{venue, symbol}] = floor
			if r.cfg.Stored == nil {
				continue
			}
			stored, err := r.cfg.Stored(ctx, venue, symbol, floor, now)
			if err != nil {
				return fmt.Errorf("binancebars: stored minutes of %s %s: %w", venue, symbol, err)
			}
			for _, t := range stored {
				r.state[Key{venue, symbol, t.UTC()}] = stateWritten
			}
		}
	}
	return nil
}

// resolved reports whether a minute needs no more work: written, stored or
// confirmed absent. A pending (fetched, unacknowledged) minute is not.
func resolved(st minuteState) bool { return st == stateWritten || st == stateEmpty }

// advance moves a series' frontier over minutes already written or known
// empty and prunes state well behind it. Callers hold r.mu.
func (r *Runner) advance(s series) time.Time {
	f := r.frontier[s]
	if floor := r.floor(); f.Before(floor) {
		f = floor
	}
	for resolved(r.state[Key{s.venue, s.symbol, f}]) {
		f = f.Add(time.Minute)
	}
	r.frontier[s] = f
	horizon := f.Add(-3 * time.Hour)
	for k := range r.state {
		if k.Venue == s.venue && k.Symbol == s.symbol && k.Time.Before(horizon) && r.state[k] != statePending {
			delete(r.state, k)
		}
	}
	return f
}

// fill reads from REST every minute of venue's series between its frontier
// and the newest REST-closed bar, less slack. The slack leaves the newest
// minute to the websocket, which delivers it first in normal operation. It
// pages on past RESTMaxPages until the range is covered or stops moving.
func (r *Runner) fill(ctx context.Context, venue Venue, slack time.Duration) ([]Bar, error) {
	var out []Bar
	var errs []error
	for _, symbol := range r.cfg.Symbols[venue] {
		s := series{venue, symbol}
		to := r.target(slack)
		r.mu.Lock()
		from := r.advance(s)
		r.mu.Unlock()
		for from.Before(to) {
			res, err := r.cfg.REST[venue].Klines(ctx, symbol, from, to)
			r.noTrade.Add(int64(res.NoTrade))
			r.malformed.Add(int64(res.Invalid))
			// A minute is empty only when REST answered for it without a
			// row. A malformed row's minute, or every minute of a call that
			// had an untimed row, stays unmarked so the frontier stops there
			// and a later sweep asks for it again.
			got := make(map[time.Time]bool, len(res.Bars)+len(res.Retry))
			for _, b := range res.Bars {
				got[b.OpenTime] = true
			}
			r.mu.Lock()
			// A fetched traded bar is held as pending until the sink
			// acknowledges it, so a later response that omits the minute
			// cannot turn it into "empty".
			for _, b := range res.Bars {
				if r.state[b.Key()] != stateWritten {
					r.state[b.Key()] = statePending
					if _, held := r.pendingBars[b.Key()]; !held {
						r.pendingBars[b.Key()] = b
					}
				}
			}
			for _, m := range res.Retry {
				got[m] = true
				// REST now has a row here, so an earlier "empty" answer is
				// stale; a written minute is left as it is.
				if r.state[Key{venue, symbol, m}] == stateEmpty {
					delete(r.state, Key{venue, symbol, m})
				}
			}
			// Without positive evidence for a minute, an uncertain call
			// also withdraws an earlier "empty" answer within its span.
			for m := from; m.Before(res.Reached); m = m.Add(time.Minute) {
				k := Key{venue, symbol, m}
				switch {
				case got[m]:
				case res.Uncertain:
					if r.state[k] == stateEmpty {
						delete(r.state, k)
					}
				case r.state[k] == 0:
					r.state[k] = stateEmpty
				}
			}
			r.mu.Unlock()
			r.restBars.Add(int64(len(res.Bars)))
			out = append(out, res.Bars...)
			if err == nil && (len(res.Retry) > 0 || res.Uncertain) {
				errs = append(errs, fmt.Errorf("%s %s: %w: %d malformed minute(s), untimed rows %v",
					venue, symbol, ErrIncompleteFill, len(res.Retry), res.Uncertain))
			}
			if err != nil {
				r.fillErrors.Add(1)
				errs = append(errs, fmt.Errorf("%s %s: %w", venue, symbol, err))
				break
			}
			if !res.Reached.After(from) {
				break
			}
			from = res.Reached
		}
	}
	return out, errors.Join(errs...)
}

// write drops bars already written, writes the rest and marks them written
// only when the sink succeeded. On failure they stay pending, with their
// bars held, so a later pass or sweep writes them again; no REST answer can
// resolve them meanwhile.
func (r *Runner) write(ctx context.Context, bars []Bar) error {
	r.mu.Lock()
	fresh := bars[:0:0]
	batch := map[Key]bool{}
	for _, b := range bars {
		k := b.Key()
		if r.state[k] == stateWritten || batch[k] {
			r.duplicates.Add(1)
			continue
		}
		batch[k] = true
		fresh = append(fresh, b)
	}
	r.mu.Unlock()
	if len(fresh) == 0 {
		return nil
	}
	n, err := r.cfg.Sink.Write(ctx, fresh)
	r.mu.Lock()
	defer r.mu.Unlock()
	if err != nil {
		r.writeErrors.Add(1)
		for _, b := range fresh {
			r.state[b.Key()] = statePending
			if _, held := r.pendingBars[b.Key()]; !held {
				r.pendingBars[b.Key()] = b
			}
		}
		return err
	}
	r.written.Add(int64(n))
	for k := range batch {
		r.state[k] = stateWritten
		delete(r.pendingBars, k)
	}
	return nil
}

// heldBars returns the bars still waiting for a sink acknowledgement.
func (r *Runner) heldBars() []Bar {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]Bar, 0, len(r.pendingBars))
	for _, b := range r.pendingBars {
		out = append(out, b)
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.Venue != b.Venue {
			return a.Venue < b.Venue
		}
		if a.Symbol != b.Symbol {
			return a.Symbol < b.Symbol
		}
		return a.OpenTime.Before(b.OpenTime)
	})
	return out
}

// ErrIncompleteFill marks a fill that left minutes unresolved (malformed or
// untimed REST rows); a later fill asks for them again.
var ErrIncompleteFill = errors.New("binancebars: fill left minutes unresolved")

// onceAttempts bounds how often RunOnce reads the pinned window.
const onceAttempts = 3

// RunOnce fills every series from REST over one window fixed at start,
// [now - Backfill, newest REST-closed minute], and writes the result
// without opening a websocket. Each pass rereads only what is unresolved.
// It returns nil only when every minute of the window is written, stored or
// confirmed absent; otherwise the error names the remaining ranges.
func (r *Runner) RunOnce(ctx context.Context) error {
	r.pinFrom = r.cfg.Now().UTC().Add(-r.cfg.Backfill).Truncate(time.Minute)
	r.pinTo = r.cfg.Now().UTC().Add(-RESTCloseMargin).Truncate(time.Minute).Add(time.Minute)
	r.pinned = true
	if err := r.init(ctx); err != nil {
		return err
	}
	var errs []error
	for attempt := 0; attempt < onceAttempts; attempt++ {
		errs = errs[:0]
		for _, venue := range r.venues() {
			if _, err := r.fill(ctx, venue, 0); err != nil {
				errs = append(errs, err)
			}
		}
		// Everything fetched is held until written: this pass writes the
		// bars just read and retries every earlier failed write.
		if err := r.write(ctx, r.heldBars()); err != nil {
			errs = append(errs, err)
		}
		if len(r.unresolved()) == 0 || ctx.Err() != nil {
			break
		}
	}
	if gaps := r.unresolved(); len(gaps) > 0 {
		errs = append(errs, fmt.Errorf("%w: %s", ErrIncompleteFill, strings.Join(gaps, "; ")))
		return errors.Join(errs...)
	}
	// Every minute is resolved: transient errors that a later pass
	// recovered from do not fail the run.
	return nil
}

// unresolved lists, per series, the minute ranges of the pinned window that
// are neither written, stored nor confirmed absent.
func (r *Runner) unresolved() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for _, venue := range r.venues() {
		for _, symbol := range r.cfg.Symbols[venue] {
			s := series{venue, symbol}
			start := r.advance(s) // minutes before the frontier are resolved
			var runFrom time.Time
			flush := func(end time.Time) {
				if !runFrom.IsZero() {
					out = append(out, fmt.Sprintf("%s %s %s..%s", venue, symbol,
						runFrom.Format(time.RFC3339), end.Add(-time.Minute).Format(time.RFC3339)))
					runFrom = time.Time{}
				}
			}
			for m := start; m.Before(r.pinTo); m = m.Add(time.Minute) {
				if !resolved(r.state[Key{venue, symbol, m}]) {
					if runFrom.IsZero() {
						runFrom = m
					}
				} else {
					flush(m)
				}
			}
			flush(r.pinTo)
		}
	}
	return out
}

// Run streams and fills until ctx ends. Sink errors are logged and the bars
// are refilled later; start-up errors and ErrSinkFatal (also from the final
// drain) are returned.
func (r *Runner) Run(ctx context.Context) error {
	if err := r.init(ctx); err != nil {
		return err
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	bars := make(chan Bar, 1024)
	triggers := map[Venue]chan struct{}{}
	var wg sync.WaitGroup
	for _, venue := range r.venues() {
		trigger := make(chan struct{}, 1)
		triggers[venue] = trigger
		poke := func() {
			select {
			case trigger <- struct{}{}:
			default:
			}
		}
		symbols := r.cfg.Symbols[venue]
		subscribed := make(map[string]bool, len(symbols))
		for _, s := range symbols {
			subscribed[s] = true
		}
		st := &stream{
			venue: venue, symbols: symbols, subscribed: subscribed,
			dial: r.cfg.Dial, now: r.cfg.Now, sleep: r.cfg.Sleep, log: r.cfg.Logger,
			connected: poke, bars: bars, malformed: func() { r.malformed.Add(1) },
			noTrade: func() { r.noTrade.Add(1) },
		}
		wg.Add(2)
		go func() { defer wg.Done(); st.run(runCtx) }()
		go func() {
			defer wg.Done()
			r.fillLoop(runCtx, venue, trigger, bars)
		}()
	}
	var pending []Bar // a batch interrupted by shutdown, for the drain
	sweep := time.NewTicker(r.cfg.Sweep)
	defer sweep.Stop()
	report := time.NewTicker(5 * time.Minute)
	defer report.Stop()
	for {
		select {
		case <-ctx.Done():
			cancel()
			wg.Wait()
			return r.drain(pending, bars)
		case <-sweep.C:
			// Retry bars whose write failed; they stay pending until the
			// sink accepts them.
			if held := r.heldBars(); len(held) > 0 {
				if err := r.write(ctx, held); err != nil {
					if errors.Is(err, ErrSinkFatal) {
						cancel()
						wg.Wait()
						return err
					}
					r.cfg.Logger.Warn("binance bars retry write failed; still held", "bars", len(held), "err", err)
				}
			}
			for _, t := range triggers {
				select {
				case t <- struct{}{}:
				default:
				}
			}
		case <-report.C:
			r.cfg.Logger.Info("binance bars", "stats", r.Stats())
		case b := <-bars:
			batch := []Bar{b}
		more:
			for len(batch) < insertBatch {
				select {
				case b := <-bars:
					batch = append(batch, b)
				default:
					break more
				}
			}
			for _, b := range batch {
				if b.Source == b.Venue.WSSource() {
					r.wsBars.Add(1)
				}
			}
			if err := r.write(ctx, batch); err != nil {
				if ctx.Err() != nil {
					// Shutdown interrupted this batch: the final drain
					// writes it again under its own deadline.
					pending = append(pending, batch...)
					continue
				}
				if errors.Is(err, ErrSinkFatal) {
					cancel()
					wg.Wait()
					return err
				}
				r.cfg.Logger.Warn("binance bars write failed; minutes will be refilled", "bars", len(batch), "err", err)
			}
		}
	}
}

func (r *Runner) fillLoop(ctx context.Context, venue Venue, trigger <-chan struct{}, out chan<- Bar) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-trigger:
		}
		bars, err := r.fill(ctx, venue, time.Minute)
		if err != nil && ctx.Err() == nil {
			r.cfg.Logger.Warn("binance REST fill incomplete", "venue", venue, "err", err)
			var limited *RateLimitedError
			if errors.As(err, &limited) {
				_ = r.cfg.Sleep(ctx, limited.RetryAfter)
			}
		}
		for _, b := range bars {
			select {
			case out <- b:
			case <-ctx.Done():
				return
			}
		}
	}
}

// drain writes, under a short deadline, the batch shutdown interrupted and
// the bars still buffered. It returns any write error so a failed final
// write is not reported as success.
func (r *Runner) drain(pending []Bar, bars chan Bar) error {
	rest := pending
	for {
		select {
		case b := <-bars:
			rest = append(rest, b)
			continue
		default:
		}
		break
	}
	if len(rest) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := r.write(ctx, rest); err != nil {
		r.cfg.Logger.Warn("binance bars lost at shutdown", "bars", len(rest), "err", err)
		return err
	}
	return nil
}
