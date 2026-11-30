package upbitminute

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/mgh3326/fillwire/internal/upbit"
)

type tradeStream struct {
	mu          sync.Mutex
	since       time.Time
	confirmedAt time.Time
	buckets     map[string]map[time.Time]*bucket
}

func (s *tradeStream) add(t trade) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.since.IsZero() {
		s.since = t.received
	}
	if t.received.After(s.confirmedAt) {
		s.confirmedAt = t.received
	}
	at := time.UnixMilli(t.stamp).UTC().Truncate(time.Minute)
	// Older buckets can be recovered from REST. Bound state during failures
	// and ignore implausibly future-dated data.
	if at.Before(t.received.Add(-wsRetention)) || at.After(t.received.Truncate(time.Minute)) {
		return
	}
	buckets, ok := s.buckets[t.market]
	if !ok {
		return
	}
	b := buckets[at]
	if b == nil {
		b = &bucket{}
		buckets[at] = b
	}
	b.add(t)
}

const wsRetention = 5 * time.Minute

func (s *tradeStream) prune(now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, buckets := range s.buckets {
		for at := range buckets {
			if at.Before(now.Add(-wsRetention)) {
				delete(buckets, at)
			}
		}
	}
}

// snapshot reports the first minute the current connection covered completely,
// retaining that distinction even for a market with no trades.
func (s *tradeStream) snapshot(market string, from time.Time, now time.Time) (coverageTo time.Time, bar Bar, hasTrade, awaitingProof bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.since.IsZero() {
		return now, Bar{}, false, false
	}
	firstPossible := now.Add(-wsRetention)
	if s.since.After(firstPossible) {
		firstPossible = s.since
	}
	first := firstPossible.Truncate(time.Minute)
	if first.Before(firstPossible) {
		first = first.Add(time.Minute)
	}
	if from.Before(first) {
		return first, Bar{}, false, false
	}
	// Evidence must arrive through the socket after the close margin. A
	// half-open connection otherwise looks like an illiquid market.
	proofDue := from.Add(time.Minute + closeMargin)
	if s.confirmedAt.Before(proofDue) {
		return from.Add(time.Minute), Bar{}, false, now.Before(proofDue.Add(2 * time.Second))
	}
	if b := s.buckets[market][from]; b != nil {
		if b.closed.IsZero() {
			b.closed = now
		}
		return from, b.bar(market, from), true, false
	}
	return from, Bar{}, false, false
}

func (s *tradeStream) run(ctx context.Context, endpoint string, markets []string, logger *slog.Logger) {
	const minDelay = time.Second
	delay := minDelay
	for ctx.Err() == nil {
		start := time.Now()
		err := s.session(ctx, endpoint, markets)
		if ctx.Err() != nil {
			return
		}
		if time.Since(start) >= time.Minute {
			delay = minDelay
		}
		logger.Warn("Upbit trade stream disconnected", "error", err, "retry", delay)
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		delay = min(2*delay, 30*time.Second)
	}
}

func (s *tradeStream) session(ctx context.Context, endpoint string, markets []string) error {
	connectCtx, stop := context.WithTimeout(ctx, 10*time.Second)
	c, _, err := websocket.Dial(connectCtx, endpoint, nil)
	if err != nil {
		stop()
		return err
	}
	defer c.CloseNow()
	subscription, _ := json.Marshal([]any{
		map[string]string{"ticket": "fillwire-upbit-minute"},
		map[string]any{"type": "trade", "codes": markets, "is_only_realtime": true},
	})
	err = c.Write(connectCtx, websocket.MessageText, subscription)
	stop()
	if err != nil {
		return err
	}
	c.SetReadLimit(64 << 10)

	sessionCtx, cancel := context.WithCancel(ctx)
	pingDone := make(chan struct{})
	go func() {
		defer close(pingDone)
		timer := time.NewTimer(untilPing())
		defer timer.Stop()
		for {
			select {
			case <-sessionCtx.Done():
				return
			case <-timer.C:
				pingCtx, stop := context.WithTimeout(sessionCtx, 10*time.Second)
				err := c.Ping(pingCtx)
				stop()
				if err != nil {
					cancel()
					return
				}
				now := time.Now().UTC()
				s.mu.Lock()
				if now.After(s.confirmedAt) {
					s.confirmedAt = now
				}
				s.mu.Unlock()
				timer.Reset(untilPing())
			}
		}
	}()
	defer func() {
		cancel()
		<-pingDone
		s.mu.Lock()
		s.since, s.confirmedAt = time.Time{}, time.Time{}
		s.mu.Unlock()
	}()

	buckets := make(map[string]map[time.Time]*bucket, len(markets))
	for _, m := range markets {
		buckets[m] = make(map[time.Time]*bucket)
	}
	s.mu.Lock()
	s.buckets = buckets
	s.mu.Unlock()

	// A first valid trade proves the stream accepted the subscription. An
	// error frame or silent connection cannot certify a no-trade minute.
	for {
		_, raw, err := c.Read(sessionCtx)
		received := time.Now().UTC()
		if err != nil {
			return err
		}
		t, err := decodeTrade(raw, received)
		if err != nil {
			return err
		}
		if _, subscribed := buckets[t.market]; !subscribed {
			return errors.New("Upbit sent a trade for an unsubscribed pair")
		}
		s.add(t)
	}
}

// Probe at seconds 02 and 32 so a quiet minute can be certified soon after
// its closing margin without relying on instrument liquidity.
func untilPing() time.Duration {
	now := time.Now()
	const interval = 30 * time.Second
	next := now.Add(-closeMargin).Truncate(interval).Add(interval + closeMargin)
	return next.Sub(now)
}

const defaultWS = upbit.Endpoint
