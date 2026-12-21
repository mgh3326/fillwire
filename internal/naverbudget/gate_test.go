package naverbudget

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

func TestGateSpacesAndSerializesSharedRequests(t *testing.T) {
	gate := New(20 * time.Millisecond)
	var active, maximum atomic.Int32
	starts := make(chan time.Time, 2)
	done := make(chan struct{}, 2)
	for range 2 {
		go func() {
			release, err := gate.Acquire(context.Background())
			if err != nil {
				t.Error(err)
				return
			}
			current := active.Add(1)
			for seen := maximum.Load(); current > seen && !maximum.CompareAndSwap(seen, current); seen = maximum.Load() {
			}
			starts <- time.Now()
			time.Sleep(5 * time.Millisecond)
			active.Add(-1)
			release()
			done <- struct{}{}
		}()
	}
	first, second := <-starts, <-starts
	<-done
	<-done
	if second.Sub(first) < 18*time.Millisecond {
		t.Fatalf("request start spacing=%s", second.Sub(first))
	}
	if got := maximum.Load(); got != 1 {
		t.Fatalf("maximum concurrent requests=%d", got)
	}
}
