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
	confirmedAt time.Time // exchange timestamp witnessed before the acknowledged probe
	lastTradeAt time.Time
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
		s.since, s.confirmedAt, s.lastTradeAt = time.Time{}, time.Time{}, time.Time{}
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
	if stamp.After(s.lastTradeAt) {
		s.lastTradeAt = stamp
	}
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
	// The pong covers an exchange timestamp observed before sending the probe.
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
	probeDue := make(chan struct{}, 1)
	go func() {
		defer close(pingDone)
		timer := time.NewTimer(untilPing())
		defer timer.Stop()
		for {
			select {
			case <-sessionCtx.Done():
				return
			case <-timer.C:
			case <-probeDue:
			}
			pingCtx, stop := context.WithTimeout(sessionCtx, 10*time.Second)
			err := s.probe(pingCtx, c.Ping)
			stop()
			if err != nil {
				cancel()
				return
			}
			timer.Reset(untilPing())
		}
	}()
	defer func() {
		cancel()
		<-pingDone
		s.mu.Lock()
		s.since, s.confirmedAt, s.lastTradeAt = time.Time{}, time.Time{}, time.Time{}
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
	var requestedThrough time.Time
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
		closedThrough := time.UnixMilli(t.stamp).UTC().Add(-closeMargin).Truncate(time.Minute)
		if closedThrough.After(requestedThrough) {
			requestedThrough = closedThrough
			select {
			case probeDue <- struct{}{}:
			default: // The pending probe will observe at least this trade.
			}
		}
	}
}

// Capture the exchange clock witness before the ping. Trades read while the
// ping is in flight belong to a later probe.
func (s *tradeStream) probe(ctx context.Context, ping func(context.Context) error) error {
	s.mu.Lock()
	witness := s.lastTradeAt
	s.mu.Unlock()
	if err := ping(ctx); err != nil {
		return err
	}
	s.confirmProbe(witness)
	return nil
}

func (s *tradeStream) confirmProbe(sent time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.since.IsZero() && sent.After(s.confirmedAt) {
		s.confirmedAt = sent
	}
}

// Keep the connection live in quiet periods. Exchange trades trigger an
// additional probe when they first witness the closing margin.
func untilPing() time.Duration {
	now := time.Now()
	const interval = 30 * time.Second
	next := now.Add(-closeMargin).Truncate(interval).Add(interval + closeMargin)
	return next.Sub(now)
}

const defaultWS = upbit.Endpoint
