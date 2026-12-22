package upbitminute

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"time"
)

type candleSink func(context.Context, Bar) error

// marketSink delivers one market's closed bars together with the minute spans
// they complete. It returns how many leading bars were delivered, so a failed
// delivery retries only the rest.
type marketSink func(ctx context.Context, market string, bars []Bar, covered []minuteWindow) (int, error)

// eachBar adapts a bar-at-a-time output, which records no coverage.
func eachBar(write candleSink) marketSink {
	return func(ctx context.Context, _ string, bars []Bar, _ []minuteWindow) (int, error) {
		for i, bar := range bars {
			if err := ctx.Err(); err != nil {
				return i, err
			}
			bar.PublishedAt = time.Now().UTC()
			if err := write(ctx, bar); err != nil {
				return i, err
			}
		}
		return len(bars), nil
	}
}

type holdingsSource func(context.Context) ([]string, error)
type candleSource func(context.Context, string, time.Time, time.Time) (map[time.Time]Bar, error)

const closeMargin = 2 * time.Second

type collector struct {
	public   *publicClient
	held     holdingsSource
	write    marketSink
	logger   *slog.Logger
	endpoint string
	topN     int
	lookback time.Duration
	refresh  time.Duration
	verify   bool
}

type minuteWindow struct{ from, until time.Time }

type restRequest struct {
	market    string
	window    minuteWindow
	verify    bool
	ws        Bar
	hasTrades bool
}

type restResult struct {
	request restRequest
	rows    map[time.Time]Bar
	err     error
}

// A single worker owns the candle REST budget. Window classification and
// websocket publication continue while an older candle request is in flight.
func startREST(ctx context.Context, fetch candleSource) (chan<- restRequest, <-chan restResult, func()) {
	ctx, cancel := context.WithCancel(ctx)
	requests := make(chan restRequest)
	results := make(chan restResult)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-ctx.Done():
				return
			case req := <-requests:
				rows, err := fetch(ctx, req.market, req.window.from, req.window.until)
				select {
				case <-ctx.Done():
					return
				case results <- restResult{req, rows, err}:
				}
			}
		}
	}()
	return requests, results, func() { cancel(); <-done }
}

func (c collector) run(ctx context.Context) error {
	var markets []string
	var stream tradeStream
	progress := make(map[string]*marketProgress)
	var stopStream func()
	defer func() {
		if stopStream != nil {
			stopStream()
		}
	}()

	// Market/ticker and candle endpoints have separate Upbit rate groups.
	selectionClient := *c.public
	requests, results, stopREST := startREST(ctx, c.public.candles)
	defer stopREST()
	var rest restState
	var nextRefresh time.Time
	tick := time.NewTicker(time.Second)
	defer tick.Stop()

	for ctx.Err() == nil {
		now := time.Now().UTC()
		if !now.Before(nextRefresh) {
			held, err := c.held(ctx)
			var next []string
			if err == nil {
				next, err = selectionClient.targets(ctx, held, c.topN)
			}
			now = time.Now().UTC()
			if err != nil {
				c.logger.Warn("Upbit target refresh failed", "error", err)
				nextRefresh = now.Add(10 * time.Second)
			} else {
				if !slices.Equal(markets, next) {
					// Preserve closed websocket evidence before changing
					// subscriptions. Unproven boundary minutes use REST.
					closedUntil := now.Add(-closeMargin).Truncate(time.Minute)
					for _, m := range markets {
						progress[m].collect(&stream, m, closedUntil, now)
					}
					updateTargets(progress, markets, next, now, c.lookback)
					if stopStream != nil {
						stopStream()
					}
					markets = next
					streamCtx, cancel := context.WithCancel(ctx)
					done := make(chan struct{})
					go func(targets []string) {
						defer close(done)
						stream.run(streamCtx, c.endpoint, targets, c.logger)
					}(markets)
					stopStream = func() { cancel(); <-done }
					c.logger.Info("Upbit minute targets refreshed", "count", len(markets))
				}
				nextRefresh = now.Add(c.refresh)
			}
		}

		until := now.Add(-closeMargin).Truncate(time.Minute)
		var verifyMarket string
		if c.verify && len(markets) > 0 {
			verifyMarket = markets[(until.Unix()/60)%int64(len(markets))]
		}
		names := make([]string, 0, len(progress))
		for market, state := range progress {
			sample := state.collect(&stream, market, until, now)
			if market == verifyMarket && sample != nil {
				rest.verification = sample
			}
			if err := state.flush(ctx, market, c.write); err != nil && ctx.Err() == nil {
				c.logger.Warn("Upbit minute delivery failed", "market", market, "error", err)
			}
			if state.finished() {
				delete(progress, market)
			} else {
				names = append(names, market)
			}
		}
		stream.prune(now)
		if !rest.busy {
			if req, ok := rest.next(progress, names); ok {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case requests <- req:
					rest.dispatched(req)
				}
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		case result := <-results:
			req := result.request
			verify := rest.finished(req, result.err)
			if result.err != nil {
				c.logger.Warn("Upbit candle REST request failed", "market", req.market, "from", req.window.from, "verify", req.verify, "error", result.err)
				// A fast HTTP error must not turn into a tight retry loop.
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-tick.C:
				}
			} else if verify {
				verifyMinute(c.logger, req, result.rows)
			} else if state := progress[req.market]; state != nil {
				state.recovered(req.window, result.rows)
			}
		}
	}
	return ctx.Err()
}

// restState is the collector's single REST turn: the in-flight request, the
// last market served, and a verification sample waiting for its turn. A
// request that returns in the shared client's cooldown before any HTTP request
// was sent leaves the sample queued for the next allowed turn.
type restState struct {
	busy               bool
	preferVerification bool
	lastMarket         string
	verification       *restRequest
}

func (s *restState) next(states map[string]*marketProgress, names []string) (restRequest, bool) {
	return nextRESTRequest(states, names, s.lastMarket, s.verification, s.preferVerification)
}

func (s *restState) dispatched(req restRequest) {
	s.busy = true
	s.preferVerification = !req.verify
	if req.verify {
		s.verification = nil
	} else {
		s.lastMarket = req.market
	}
}

// finished releases the REST turn and reports whether a verification request
// succeeded. A cooldown error before the request left keeps the sample.
func (s *restState) finished(req restRequest, err error) bool {
	s.busy = false
	if req.verify && errors.Is(err, errRESTCooldown) {
		if s.verification == nil {
			s.verification = &req
		}
		s.preferVerification = true
		return false
	}
	return req.verify && err == nil
}

func updateTargets(states map[string]*marketProgress, previous, next []string, now time.Time, lookback time.Duration) {
	boundary := minuteCeil(now)
	for _, market := range previous {
		if !slices.Contains(next, market) {
			states[market].stopAt = boundary
		}
	}
	for _, market := range next {
		if state := states[market]; state != nil {
			// If selected again during retirement, retain pending work.
			state.stopAt = time.Time{}
		} else {
			states[market] = &marketProgress{next: now.Truncate(time.Minute).Add(-lookback)}
		}
	}
}

func minuteCeil(t time.Time) time.Time {
	at := t.Truncate(time.Minute)
	if at.Before(t) {
		return at.Add(time.Minute)
	}
	return at
}

func nextRESTRequest(states map[string]*marketProgress, names []string, after string, verification *restRequest, preferVerification bool) (restRequest, bool) {
	// Give a waiting sample the turn after recovery, even if the last gap
	// request failed and the same gap remains pending.
	if preferVerification && verification != nil {
		return *verification, true
	}
	slices.Sort(names)
	i, found := slices.BinarySearch(names, after)
	if found {
		i++
	}
	for n := range names {
		market := names[(i+n)%len(names)]
		state := states[market]
		if len(state.gaps) == 0 || len(state.pending) != 0 {
			continue
		}
		gap := state.gaps[0]
		if maxUntil := gap.from.Add(pageSize * time.Minute); gap.until.After(maxUntil) {
			gap.until = maxUntil
		}
		return restRequest{market: market, window: gap}, true
	}
	if verification != nil {
		return *verification, true
	}
	return restRequest{}, false
}

type marketProgress struct {
	next, stopAt time.Time
	gaps         []minuteWindow
	pending      []Bar
	// Minutes settled but not yet delivered as coverage. Each one's candle, if
	// it traded, is in pending or already delivered.
	proven []minuteWindow
}

func (p *marketProgress) prove(at time.Time) {
	if last := len(p.proven) - 1; last >= 0 && p.proven[last].until == at {
		p.proven[last].until = at.Add(time.Minute)
		return
	}
	p.proven = append(p.proven, minuteWindow{at, at.Add(time.Minute)})
}

func (p *marketProgress) finished() bool {
	return !p.stopAt.IsZero() && !p.next.Before(p.stopAt) && len(p.gaps) == 0 && len(p.pending) == 0 && len(p.proven) == 0
}

func (p *marketProgress) flush(ctx context.Context, market string, write marketSink) error {
	if !slices.Contains(fixedMarkets, market) {
		p.proven = nil
	}
	// Quiet minutes have spans to deliver and no bars.
	if len(p.pending) == 0 && len(p.proven) == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	written, err := write(ctx, market, p.pending, p.proven)
	clear(p.pending[:written])
	p.pending = p.pending[written:]
	if err != nil {
		return err
	}
	p.pending, p.proven = nil, nil
	return nil
}

// collect records coverage without waiting for historical gaps to be fetched.
func (p *marketProgress) collect(stream *tradeStream, market string, until, now time.Time) *restRequest {
	var sample *restRequest
	// A local timeout starts a REST request but does not discard the pending
	// websocket minute. Either source can still settle it while retained.
	p.resolveGaps(minuteWindow{minuteCeil(now.Add(-wsRetention)), p.next}, func(at time.Time) bool {
		if len(p.pending) >= pageSize {
			return false
		}
		coveredFrom, bar, hasTrades, awaiting := stream.snapshot(market, at, now)
		if awaiting || coveredFrom != at {
			return false
		}
		if hasTrades {
			p.pending = append(p.pending, bar)
		}
		p.prove(at)
		sample = &restRequest{market, minuteWindow{at, at.Add(time.Minute)}, true, bar, hasTrades}
		return true
	})
	if !p.stopAt.IsZero() && p.stopAt.Before(until) {
		until = p.stopAt
	}
	for p.next.Before(until) && len(p.pending) < pageSize {
		from := p.next
		coveredFrom, bar, hasTrades, awaiting := stream.snapshot(market, from, now)
		if awaiting {
			break
		}
		if from.Before(coveredFrom) {
			end := coveredFrom.Truncate(time.Minute)
			if end.After(until) {
				end = until
			}
			if end.Before(from.Add(time.Minute)) {
				end = from.Add(time.Minute)
			}
			last := len(p.gaps) - 1
			if last >= 0 && p.gaps[last].until == from {
				p.gaps[last].until = end
			} else {
				p.gaps = append(p.gaps, minuteWindow{from, end})
			}
			p.next = end
			continue
		}
		p.next = from.Add(time.Minute)
		if hasTrades {
			p.pending = append(p.pending, bar)
		}
		p.prove(from)
		if p.next == until {
			return &restRequest{market, minuteWindow{from, p.next}, true, bar, hasTrades}
		}
	}
	return sample
}

func (p *marketProgress) recovered(window minuteWindow, rows map[time.Time]Bar) {
	p.resolveGaps(window, func(at time.Time) bool {
		if bar, exists := rows[at]; exists {
			p.pending = append(p.pending, bar)
		}
		p.prove(at)
		return true
	})
}

// Resolve only minutes still in the gap list. An in-flight REST page can
// overlap a gap already settled by the socket, including quiet minutes.
func (p *marketProgress) resolveGaps(window minuteWindow, settle func(time.Time) bool) {
	if len(p.gaps) == 0 || !window.from.Before(window.until) ||
		!p.gaps[0].from.Before(window.until) || !window.from.Before(p.gaps[len(p.gaps)-1].until) {
		return
	}
	remaining := make([]minuteWindow, 0, len(p.gaps))
	for _, gap := range p.gaps {
		from, until := window.from, window.until
		if gap.from.After(from) {
			from = gap.from
		}
		if gap.until.Before(until) {
			until = gap.until
		}
		for at := from; at.Before(until); at = at.Add(time.Minute) {
			if !settle(at) {
				continue
			}
			if gap.from.Before(at) {
				remaining = append(remaining, minuteWindow{gap.from, at})
			}
			gap.from = at.Add(time.Minute)
		}
		if gap.from.Before(gap.until) {
			remaining = append(remaining, gap)
		}
	}
	p.gaps = remaining
}

func verifyMinute(logger *slog.Logger, req restRequest, rows map[time.Time]Bar) {
	rest, hasCandle := rows[req.window.from]
	if hasCandle != req.hasTrades || hasCandle && !sameOHLCV(req.ws, rest) {
		logger.Warn("Upbit websocket and REST candles differ", "market", req.market, "minute", req.window.from, "websocket", req.ws, "rest", rest)
	} else {
		logger.Debug("Upbit websocket candle verified", "market", req.market, "minute", req.window.from, "has_trades", req.hasTrades)
	}
}
