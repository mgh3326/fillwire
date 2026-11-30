package upbitminute

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"time"
)

type candleSink func(context.Context, Bar) error
type holdingsSource func(context.Context) ([]string, error)
type candleSource func(context.Context, string, time.Time, time.Time) (map[time.Time]Bar, error)

const closeMargin = 2 * time.Second

type collector struct {
	public   *publicClient
	held     holdingsSource
	write    candleSink
	logger   *slog.Logger
	endpoint string
	topN     int
	lookback time.Duration
	refresh  time.Duration
	verify   bool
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
	var nextRefresh time.Time
	tick := time.NewTicker(time.Second)
	defer tick.Stop()

	for ctx.Err() == nil {
		now := time.Now().UTC()
		if !now.Before(nextRefresh) {
			held, err := c.held(ctx)
			var next []string
			if err == nil {
				next, err = c.public.targets(ctx, held, c.topN)
			}
			if err != nil {
				c.logger.Warn("Upbit target refresh failed", "error", err)
				nextRefresh = now.Add(10 * time.Second)
			} else {
				if !slices.Equal(markets, next) {
					if stopStream != nil {
						stopStream()
					}
					for _, m := range markets {
						if !slices.Contains(next, m) {
							delete(progress, m)
						}
					}
					for _, m := range next {
						if _, ok := progress[m]; !ok {
							progress[m] = &marketProgress{next: now.Truncate(time.Minute).Add(-c.lookback)}
						}
					}
					markets = next
					streamCtx, cancel := context.WithCancel(ctx)
					done := make(chan struct{})
					go func(targets []string) {
						defer close(done)
						stream.run(streamCtx, c.endpoint, targets, c.logger)
					}(markets)
					stopStream = func() {
						cancel()
						<-done
					}
					c.logger.Info("Upbit minute targets refreshed", "count", len(markets))
				}
				nextRefresh = now.Add(c.refresh)
			}
		}
		stream.prune(now)
		availableUntil := now.Add(-closeMargin).Truncate(time.Minute)
		var verifyMarket string
		if c.verify && len(markets) > 0 {
			// Select one pair for each closed minute across the target set.
			verifyMarket = markets[(availableUntil.Unix()/60)%int64(len(markets))]
		}
		for _, market := range markets {
			state := progress[market]
			err := state.reconcile(ctx, &stream, c.public.candles, c.write, c.logger,
				market, availableUntil, now, market == verifyMarket)
			if err != nil {
				c.logger.Warn("Upbit minute reconciliation failed", "market", market, "from", state.next, "error", err)
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
	return ctx.Err()
}

// A staged page survives delivery failures, preserving the original local
// receipt time. The cursor advances across each successful row or quiet minute.
type marketProgress struct {
	next, pageEnd time.Time
	page          map[time.Time]Bar
}

func (p *marketProgress) flush(ctx context.Context, write candleSink) error {
	for p.next.Before(p.pageEnd) {
		if err := ctx.Err(); err != nil {
			return err
		}
		if bar, exists := p.page[p.next]; exists {
			bar.PublishedAt = time.Now().UTC()
			if err := write(ctx, bar); err != nil {
				return err
			}
		}
		p.next = p.next.Add(time.Minute)
	}
	p.page = nil
	return nil
}

// REST is authoritative for uncovered spans and can certify quiet minutes.
func (p *marketProgress) reconcile(ctx context.Context, stream *tradeStream, fetch candleSource, write candleSink, logger *slog.Logger, market string, until, now time.Time, verify bool) error {
	if err := p.flush(ctx, write); err != nil {
		return err
	}
	for p.next.Before(until) {
		if err := ctx.Err(); err != nil {
			return err
		}
		from := p.next
		coveredFrom, ws, hasTrades, awaitingProof := stream.snapshot(market, from, now)
		if awaitingProof {
			return nil
		}
		if from.Before(coveredFrom) {
			end := until
			for _, boundary := range []time.Time{coveredFrom.Truncate(time.Minute), from.Add(pageSize * time.Minute)} {
				if boundary.Before(end) {
					end = boundary
				}
			}
			if !from.Before(end) {
				return errors.New("invalid Upbit recovery window")
			}
			rows, err := fetch(ctx, market, from, end)
			if err != nil {
				return err
			}
			p.page, p.pageEnd = rows, end
			// Yield after each recovery page so other markets make progress.
			return p.flush(ctx, write)
		}
		p.pageEnd = from.Add(time.Minute)
		if hasTrades {
			p.page = map[time.Time]Bar{from: ws}
		}
		if err := p.flush(ctx, write); err != nil {
			return err
		}
		if verify && p.next == until {
			verifyMinute(ctx, fetch, logger, market, from, p.next, ws, hasTrades)
		}
	}
	return nil
}

func verifyMinute(ctx context.Context, fetch candleSource, logger *slog.Logger, market string, from, until time.Time, ws Bar, hasTrades bool) {
	rows, err := fetch(ctx, market, from, until)
	if err != nil {
		logger.Warn("Upbit REST verification failed", "market", market, "minute", from, "error", err)
		return
	}
	rest, hasCandle := rows[from]
	if hasCandle != hasTrades || hasCandle && !sameOHLCV(ws, rest) {
		logger.Warn("Upbit websocket and REST candles differ", "market", market, "minute", from, "websocket", ws, "rest", rest)
	} else {
		logger.Debug("Upbit websocket candle verified", "market", market, "minute", from, "has_trades", hasTrades)
	}
}
