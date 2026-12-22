// Package naverbudget provides one host-scoped request gate for Naver Finance.
package naverbudget

import (
	"context"
	"sync"
	"time"
)

// Gate serializes requests and spaces their start times by interval.
type Gate struct {
	interval time.Duration
	sem      chan struct{}
	mu       sync.Mutex
	next     time.Time
	last     time.Time
}

var defaultGate = New(2 * time.Second)

// Default returns the process-wide Naver Finance host gate.
func Default() *Gate { return defaultGate }

func New(interval time.Duration) *Gate {
	if interval <= 0 {
		interval = 2 * time.Second
	}
	return &Gate{interval: interval, sem: make(chan struct{}, 1)}
}

// Acquire waits for the shared host slot and request interval. The caller must
// call the returned release function after the HTTP request completes.
func (g *Gate) Acquire(ctx context.Context) (func(), error) {
	return g.AcquireAtInterval(ctx, g.interval)
}

// AcquireAtInterval shares the same request slot with callers using the default interval.
// The stricter of the previous and current request intervals governs their spacing.
func (g *Gate) AcquireAtInterval(ctx context.Context, interval time.Duration) (func(), error) {
	select {
	case g.sem <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if err := g.wait(ctx, interval); err != nil {
		<-g.sem
		return nil, err
	}
	return func() { <-g.sem }, nil
}

func (g *Gate) wait(ctx context.Context, interval time.Duration) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if wait := max(time.Until(g.next), time.Until(g.last.Add(interval))); wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		}
	}
	g.last = time.Now()
	g.next = g.last.Add(interval)
	return nil
}
