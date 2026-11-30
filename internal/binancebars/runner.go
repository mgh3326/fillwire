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
	// WriteTimeout bounds each venue's sink call, so a blocked key on one
	// venue times out (and is held) instead of stalling the writer.
	WriteTimeout time.Duration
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
	if cfg.WriteTimeout <= 0 {
		cfg.WriteTimeout = 10 * time.Second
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

// write groups bars by venue and writes each venue's share concurrently
// with writeVenue, so one venue's failure or delay never affects the other.
// The errors of all failed venues are returned together.
func (r *Runner) write(ctx context.Context, bars []Bar) error {
	byVenue := map[Venue][]Bar{}
	for _, b := range bars {
		byVenue[b.Venue] = append(byVenue[b.Venue], b)
	}
	errs := make([]error, len(Venues))
	var wg sync.WaitGroup
	for i, venue := range Venues {
		if len(byVenue[venue]) == 0 {
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := r.writeVenue(ctx, venue, byVenue[venue]); err != nil {
				errs[i] = fmt.Errorf("%s: %w", venue, err)
			}
		}()
	}
	wg.Wait()
	return errors.Join(errs...)
}

// writeVenue writes one venue's bars, skipping keys already written, in
// chunks of at most insertBatch rows. Each chunk is one sink call (one
// PostgreSQL INSERT) under its own WriteTimeout and is acknowledged as soon
// as it commits, so a large backlog makes progress chunk by chunk and an
// already committed chunk is never resent. A failed chunk is held for the
// next retry; later chunks are still tried. It returns the first error.
func (r *Runner) writeVenue(ctx context.Context, venue Venue, bars []Bar) error {
	r.mu.Lock()
	var fresh []Bar
	seen := map[Key]bool{}
	for _, b := range bars {
		k := b.Key()
		if _, done := r.written[k]; done || seen[k] || b.Venue != venue {
			r.duplicates.Add(1)
			continue
		}
		seen[k] = true
		fresh = append(fresh, b)
	}
	r.mu.Unlock()
	var first error
	for start := 0; start < len(fresh); start += insertBatch {
		chunk := fresh[start:min(start+insertBatch, len(fresh))]
		wctx, cancel := context.WithTimeout(ctx, r.cfg.WriteTimeout)
		n, err := r.cfg.Sink.Write(wctx, chunk)
		cancel()
		r.mu.Lock()
		if err != nil {
			r.writeErrors.Add(1)
			for _, b := range chunk {
				if _, already := r.held[b.Key()]; !already {
					r.held[b.Key()] = b
				}
			}
			if first == nil {
				first = err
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
		if errors.Is(err, ErrSinkFatal) {
			return err
		}
	}
	return first
}

// hold keeps a bar for the next write attempt unless it is already written.
func (r *Runner) hold(b Bar) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, done := r.written[b.Key()]; !done {
		r.held[b.Key()] = b
	}
}

// heldBars returns the held bars of venue (all venues when venue is ""),
// in order.
func (r *Runner) heldBars(venue Venue) []Bar {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]Bar, 0, len(r.held))
	for _, b := range r.held {
		if venue == "" || b.Venue == venue {
			out = append(out, b)
		}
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

// Run streams until ctx ends. Each venue is its own pipeline: a stream,
// a queue and a writer loop with its own retries, so a blocked write on one
// venue never keeps the other from reading, queueing or writing. A failed
// write is held and retried; it is logged, not returned. Run returns
// ErrSinkFatal, and at shutdown any error of the final drain, so a lost bar
// is never reported as success.
func (r *Runner) Run(ctx context.Context) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	venues := r.venues()
	queues := make(map[Venue]chan Bar, len(venues))
	fatal := make(chan error, len(venues))
	var streams, writers sync.WaitGroup
	for _, venue := range venues {
		queue := make(chan Bar, 1024)
		queues[venue] = queue
		symbols := r.cfg.Symbols[venue]
		subscribed := make(map[string]bool, len(symbols))
		for _, s := range symbols {
			subscribed[s] = true
		}
		st := &stream{
			venue: venue, symbols: symbols, subscribed: subscribed,
			dial: r.cfg.Dial, now: r.cfg.Now, sleep: r.cfg.Sleep, log: r.cfg.Logger,
			bars: queue, malformed: func() { r.malformed.Add(1) }, noTrade: func() { r.noTrade.Add(1) },
			// A bar parsed but not handed off before shutdown is held, so
			// the drain (after the producers stop) writes it.
			unsent: func(b Bar) { r.wsBars.Add(1); r.hold(b) },
		}
		streams.Add(1)
		go func() { defer streams.Done(); st.run(runCtx) }()
		writers.Add(1)
		go func() { defer writers.Done(); r.writerLoop(runCtx, venue, queue, fatal) }()
	}
	stop := func() {
		cancel()
		streams.Wait()
		writers.Wait()
	}
	report := time.NewTicker(5 * time.Minute)
	defer report.Stop()
	for {
		select {
		case <-ctx.Done():
			stop()
			return r.drain(queues)
		case err := <-fatal:
			stop()
			return err
		case <-report.C:
			r.cfg.Logger.Info("binance bars", "stats", r.Stats())
		}
	}
}

// writerLoop writes one venue's queued bars and retries its held bars every
// Retry. It stops when ctx ends; a write cut short then stays held for the
// drain. A fatal sink error is sent to fatal and ends the loop.
func (r *Runner) writerLoop(ctx context.Context, venue Venue, queue <-chan Bar, fatal chan<- error) {
	retry := time.NewTicker(r.cfg.Retry)
	defer retry.Stop()
	handle := func(err error, bars int, what string) bool {
		if err == nil {
			return true
		}
		if errors.Is(err, ErrSinkFatal) {
			fatal <- err
			return false
		}
		if ctx.Err() == nil {
			r.cfg.Logger.Warn("binance bars "+what+" failed; held for retry", "venue", venue, "bars", bars, "err", err)
		}
		return true
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-retry.C:
			r.prune()
			if held := r.heldBars(venue); len(held) > 0 {
				if !handle(r.writeVenue(ctx, venue, held), len(held), "retry") {
					return
				}
			}
		case b := <-queue:
			batch := []Bar{b}
		more:
			for len(batch) < insertBatch {
				select {
				case b := <-queue:
					batch = append(batch, b)
				default:
					break more
				}
			}
			r.wsBars.Add(int64(len(batch)))
			if !handle(r.writeVenue(ctx, venue, batch), len(batch), "write") {
				return
			}
		}
	}
}

// drain runs after the streams and writer loops have stopped. For every
// venue, concurrently, it writes the held bars (a write cut short by
// shutdown and a bar a stream could not hand off included) and the bars
// still queued, in acknowledged chunks under their own deadlines. It returns
// any write error so a failed final write is not reported as success.
func (r *Runner) drain(queues map[Venue]chan Bar) error {
	for _, queue := range queues {
		for {
			select {
			case b := <-queue:
				r.wsBars.Add(1)
				r.hold(b)
				continue
			default:
			}
			break
		}
	}
	rest := r.heldBars("")
	if len(rest) == 0 {
		return nil
	}
	if err := r.write(context.Background(), rest); err != nil {
		r.cfg.Logger.Warn("binance bars lost at shutdown", "bars", len(r.heldBars("")), "err", err)
		return err
	}
	return nil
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
