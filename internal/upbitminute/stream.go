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
	mu      sync.Mutex
	since   time.Time
	buckets map[string]map[time.Time]*bucket
}

func (s *tradeStream) add(t trade) {
	at := time.UnixMilli(t.stamp).UTC().Truncate(time.Minute)
	// Older buckets can be recovered from REST. Bound state during failures
	// and ignore implausibly future-dated data.
	if at.Before(t.received.Add(-wsRetention)) || at.After(t.received.Truncate(time.Minute)) {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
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
func (s *tradeStream) snapshot(market string, from time.Time, now time.Time) (time.Time, Bar, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.since.IsZero() {
		return now, Bar{}, false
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
		return first, Bar{}, false
	}
	if b := s.buckets[market][from]; b != nil {
		if b.closed.IsZero() {
			b.closed = now
		}
		return from, b.bar(market, from), true
	}
	return from, Bar{}, false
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
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-sessionCtx.Done():
				return
			case <-ticker.C:
				pingCtx, stop := context.WithTimeout(sessionCtx, 10*time.Second)
				err := c.Ping(pingCtx)
				stop()
				if err != nil {
					cancel()
					return
				}
			}
		}
	}()
	defer func() {
		s.mu.Lock()
		s.since = time.Time{}
		s.mu.Unlock()
		cancel()
		<-pingDone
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
		s.mu.Lock()
		if s.since.IsZero() {
			s.since = received
		}
		s.mu.Unlock()
		s.add(t)
	}
}

const defaultWS = upbit.Endpoint
