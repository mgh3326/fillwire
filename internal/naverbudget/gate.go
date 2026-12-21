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
	select {
	case g.sem <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if err := g.wait(ctx); err != nil {
		<-g.sem
		return nil, err
	}
	return func() { <-g.sem }, nil
}

func (g *Gate) wait(ctx context.Context) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if wait := time.Until(g.next); wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		}
	}
	g.next = time.Now().Add(g.interval)
	return nil
}
