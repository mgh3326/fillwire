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

func (s *tradeStream) add(t trade) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	stamp := time.UnixMilli(t.stamp).UTC()
	at := stamp.Truncate(time.Minute)
	// Allow a small exchange/local skew across a minute boundary. A larger
	// future skew invalidates this connection's unsettled coverage immediately.
	latestExchangeTime := t.received.Add(maxExchangeLead)
	if stamp.After(latestExchangeTime) {
		s.since, s.confirmedAt = time.Time{}, time.Time{}
		return errors.New("Upbit trade timestamp is too far ahead of the receive clock")
	}
	if at.Before(t.received.Add(-wsRetention)) {
		return nil
	}
	buckets, ok := s.buckets[t.market]
	if !ok {
		return errors.New("Upbit sent a trade for an unsubscribed pair")
	}
	if s.since.IsZero() {
		// The subscription might have begun as late as this bound in
		// exchange time. Recover any minute it could have joined midway.
		s.since = latestExchangeTime
	}
	b := buckets[at]
	if b == nil {
		b = &bucket{}
		buckets[at] = b
	}
	b.add(t)
	return nil
}

const (
	wsRetention     = 5 * time.Minute
	maxExchangeLead = 5 * time.Second
)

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
	if _, subscribed := s.buckets[market]; s.since.IsZero() || !subscribed {
		return now, Bar{}, false, false
	}
	firstPossible := now.Add(-wsRetention)
	if s.since.After(firstPossible) {
		firstPossible = s.since
	}
	first := minuteCeil(firstPossible)
	if from.Before(first) {
		return first, Bar{}, false, false
	}
	// Evidence must arrive through the socket after the close margin. A
	// half-open connection otherwise looks like an illiquid market.
	proofDue := from.Add(time.Minute + closeMargin)
	// A pong proves read progress only back to the time its probe was sent.
	if s.confirmedAt.Before(proofDue) {
		return from.Add(time.Minute), Bar{}, false, now.Before(proofDue.Add(2 * time.Second))
	}
	if b := s.buckets[market][from]; b != nil {
		if b.closed.IsZero() {
			b.closed = time.Now().UTC()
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
				probedAt := time.Now().UTC()
				err := c.Ping(pingCtx)
				stop()
				if err != nil {
					cancel()
					return
				}
				s.confirmProbe(probedAt)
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
		if err := s.add(t); err != nil {
			return err
		}
	}
}

func (s *tradeStream) confirmProbe(sent time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.since.IsZero() && sent.After(s.confirmedAt) {
		s.confirmedAt = sent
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
