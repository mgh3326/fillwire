package binancebars

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Config wires a Runner. Symbols holds each venue's watch set separately.
//
// This writer takes closed klines from the public websockets only. Minutes
// a stream misses (a reconnect, an outage) are not recovered here; REST gap
// recovery is the follow-up hk 7526.
type Config struct {
	Symbols map[Venue][]string
	Sink    Sink
	Dial    DialFunc
	// Retry is how often bars whose write failed are written again.
	Retry time.Duration
	// DrainTimeout bounds the whole shutdown drain, so a write blocked on a
	// lock cannot hang shutdown; keep it below the supervisor's stop grace
	// period so the incomplete-drain error is reported before a kill.
	DrainTimeout time.Duration
	Now          func() time.Time
	Sleep        func(context.Context, time.Duration) error
	Logger       *slog.Logger
}

// Stats are cumulative counters of one run.
type Stats struct {
	WSBars, Written, Duplicates, Malformed, NoTrade, WriteErrors, Held int64
}

// Runner streams closed bars for every configured series. All sink writes
// happen on one goroutine. A bar whose write fails is held and written again
// every Retry until the sink accepts it; it is never dropped.
type Runner struct {
	cfg Config

	mu      sync.Mutex
	written map[Key]time.Time // key -> when written, for de-duplication
	held    map[Key]Bar       // bars whose write has not succeeded yet

	wsBars, writtenN, duplicates, malformed, noTrade, writeErrors atomic.Int64
}

// dedupWindow is how long a written key is remembered. Binance sends one
// closed frame per minute; a reconnect can repeat only recent ones.
const dedupWindow = 3 * time.Hour

// NewRunner validates cfg.
func NewRunner(cfg Config) (*Runner, error) {
	if cfg.Sink == nil || len(cfg.Symbols) == 0 {
		return nil, errors.New("binancebars: runner needs a sink and at least one venue")
	}
	for venue, symbols := range cfg.Symbols {
		if _, err := ParseVenue(string(venue)); err != nil {
			return nil, err
		}
		if len(symbols) == 0 {
			return nil, fmt.Errorf("binancebars: %s needs symbols", venue)
		}
		for _, s := range symbols {
			if !ValidSymbol(s) {
				return nil, fmt.Errorf("binancebars: invalid symbol %q", s)
			}
		}
	}
	if cfg.Retry <= 0 {
		cfg.Retry = 30 * time.Second
	}
	if cfg.DrainTimeout <= 0 {
		cfg.DrainTimeout = 8 * time.Second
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
	return &Runner{cfg: cfg, written: map[Key]time.Time{}, held: map[Key]Bar{}}, nil
}

// Stats returns the counters so far.
func (r *Runner) Stats() Stats {
	r.mu.Lock()
	held := int64(len(r.held))
	r.mu.Unlock()
	return Stats{
		WSBars: r.wsBars.Load(), Written: r.writtenN.Load(), Duplicates: r.duplicates.Load(),
		Malformed: r.malformed.Load(), NoTrade: r.noTrade.Load(), WriteErrors: r.writeErrors.Load(), Held: held,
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

// write writes bars, skipping keys already written, one venue after the
// other in chunks of at most insertBatch rows. Each chunk is one sink call
// (one PostgreSQL INSERT) and is acknowledged as soon as it commits: marked
// written and dropped from held, so a backlog progresses chunk by chunk and
// a committed chunk is never resent. A failed chunk is held for the next
// retry and the remaining chunks, of either venue, are still tried. It
// returns the errors of all failed chunks, stopping early only on
// ErrSinkFatal.
func (r *Runner) write(ctx context.Context, bars []Bar) error {
	r.mu.Lock()
	byVenue := map[Venue][]Bar{}
	seen := map[Key]bool{}
	for _, b := range bars {
		k := b.Key()
		if _, done := r.written[k]; done || seen[k] {
			r.duplicates.Add(1)
			continue
		}
		seen[k] = true
		byVenue[b.Venue] = append(byVenue[b.Venue], b)
	}
	r.mu.Unlock()
	var errs []error
	for _, venue := range Venues {
		fresh := byVenue[venue]
		for start := 0; start < len(fresh); start += insertBatch {
			chunk := fresh[start:min(start+insertBatch, len(fresh))]
			n, err := r.cfg.Sink.Write(ctx, chunk)
			r.mu.Lock()
			if err != nil {
				r.writeErrors.Add(1)
				for _, b := range chunk {
					if _, already := r.held[b.Key()]; !already {
						r.held[b.Key()] = b
					}
				}
			} else {
				r.writtenN.Add(int64(n))
				now := r.cfg.Now()
				for _, b := range chunk {
					r.written[b.Key()] = now
					delete(r.held, b.Key())
				}
			}
			r.mu.Unlock()
			if err != nil {
				errs = append(errs, fmt.Errorf("%s: %w", venue, err))
				if errors.Is(err, ErrSinkFatal) {
					return errors.Join(errs...)
				}
			}
		}
	}
	return errors.Join(errs...)
}

// hold keeps a bar for the next write attempt unless it is already written.
func (r *Runner) hold(b Bar) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, done := r.written[b.Key()]; !done {
		r.held[b.Key()] = b
	}
}

// heldBars returns the bars still waiting for a successful write, in order.
func (r *Runner) heldBars() []Bar {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]Bar, 0, len(r.held))
	for _, b := range r.held {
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

// prune forgets written keys older than dedupWindow.
func (r *Runner) prune() {
	r.mu.Lock()
	defer r.mu.Unlock()
	horizon := r.cfg.Now().Add(-dedupWindow)
	for k, at := range r.written {
		if at.Before(horizon) {
			delete(r.written, k)
		}
	}
}

// Run streams until ctx ends. One writer loop writes every venue's bars in
// sequence and retries held bars every Retry. A failed write is held and
// retried; it is logged, not returned. Run returns ErrSinkFatal, and at
// shutdown any error of the final drain, so a lost bar is never reported as
// success.
func (r *Runner) Run(ctx context.Context) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	bars := make(chan Bar, 1024)
	var streams sync.WaitGroup
	for _, venue := range r.venues() {
		symbols := r.cfg.Symbols[venue]
		subscribed := make(map[string]bool, len(symbols))
		for _, s := range symbols {
			subscribed[s] = true
		}
		st := &stream{
			venue: venue, symbols: symbols, subscribed: subscribed,
			dial: r.cfg.Dial, now: r.cfg.Now, sleep: r.cfg.Sleep, log: r.cfg.Logger,
			bars: bars, malformed: func() { r.malformed.Add(1) }, noTrade: func() { r.noTrade.Add(1) },
			// A bar parsed but not handed off before shutdown is held, so
			// the drain (after the producers stop) writes it.
			unsent: func(b Bar) { r.wsBars.Add(1); r.hold(b) },
		}
		streams.Add(1)
		go func() { defer streams.Done(); st.run(runCtx) }()
	}
	stop := func() {
		cancel()
		streams.Wait()
	}
	retry := time.NewTicker(r.cfg.Retry)
	defer retry.Stop()
	report := time.NewTicker(5 * time.Minute)
	defer report.Stop()
	handle := func(err error, n int, what string) error {
		if err == nil {
			return nil
		}
		if errors.Is(err, ErrSinkFatal) {
			stop()
			return err
		}
		if ctx.Err() == nil {
			r.cfg.Logger.Warn("binance bars "+what+" failed; held for retry", "bars", n, "err", err)
		}
		return nil
	}
	for {
		select {
		case <-ctx.Done():
			stop()
			return r.drain(bars)
		case <-retry.C:
			r.prune()
			if held := r.heldBars(); len(held) > 0 {
				if err := handle(r.write(ctx, held), len(held), "retry"); err != nil {
					return err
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
			r.wsBars.Add(int64(len(batch)))
			if err := handle(r.write(ctx, batch), len(batch), "write"); err != nil {
				return err
			}
		}
	}
}

// ErrIncompleteDrain reports bars still unwritten when shutdown ended.
var ErrIncompleteDrain = errors.New("binancebars: shutdown left bars unwritten")

// drain runs after the streams have stopped. It writes the held bars (a
// write cut short by shutdown and a bar a stream could not hand off
// included) and the bars still queued, in acknowledged chunks, all within
// one DrainTimeout. Any bar left unwritten (a failed write or the deadline)
// is reported as ErrIncompleteDrain, so shutdown neither hangs nor reports
// success with bars lost.
func (r *Runner) drain(bars chan Bar) error {
	for {
		select {
		case b := <-bars:
			r.wsBars.Add(1)
			r.hold(b)
			continue
		default:
		}
		break
	}
	rest := r.heldBars()
	if len(rest) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), r.cfg.DrainTimeout)
	defer cancel()
	err := r.write(ctx, rest)
	if left := len(r.heldBars()); left > 0 {
		r.cfg.Logger.Warn("binance bars lost at shutdown", "bars", left, "err", err)
		return fmt.Errorf("%w: %d bar(s): %w", ErrIncompleteDrain, left, err)
	}
	return err
}

func sleepContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
