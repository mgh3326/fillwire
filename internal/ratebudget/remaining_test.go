package ratebudget_test

import (
	"errors"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/ratebudget"
)

func TestRemainingReportsTheSmallerBucketWithoutSpending(t *testing.T) {
	clock := newTestClock()
	l := newLimiter(t, clock, 1, ratebudget.Limit{Rate: 10, Burst: 10},
		ratebudget.Endpoint{Name: testQuote, Limit: ratebudget.Limit{Rate: 2, Burst: 3}})

	got, err := l.Remaining(quoteKey())
	if err != nil {
		t.Fatalf("Remaining: %v", err)
	}
	if got.Tokens != 3 || got.Rate != 2 {
		t.Fatalf("Remaining = %+v, want 3 tokens at rate 2", got)
	}
	// Reading twice spends nothing: three requests still pass.
	if again, _ := l.Remaining(quoteKey()); again.Tokens != 3 {
		t.Fatalf("second Remaining = %+v, want 3 tokens", again)
	}
	for range 3 {
		mustAcquire(t, l, quoteKey())
	}
	if got, _ := l.Remaining(quoteKey()); got.Tokens != 0 || got.Blocked {
		t.Fatalf("after spending the burst Remaining = %+v, want 0 tokens, not blocked", got)
	}
	clock.advance(500 * time.Millisecond)
	if got, _ := l.Remaining(quoteKey()); got.Tokens != 1 {
		t.Fatalf("after 0.5s at rate 2 Remaining = %+v, want 1 token", got)
	}
}

func TestRemainingIsZeroWhileClosedOrCircuitOpen(t *testing.T) {
	clock := newTestClock()
	l := newLimiter(t, clock, 1, ratebudget.Limit{Rate: 10, Burst: 10},
		ratebudget.Endpoint{Name: testQuote, Limit: ratebudget.Limit{Rate: 5, Burst: 5}},
		ratebudget.Endpoint{Name: testCandles, Limit: ratebudget.Limit{Rate: 5, Burst: 5}},
		ratebudget.Endpoint{Name: testDaily, Limit: ratebudget.Limit{Rate: 5, Burst: 5}})

	l.Observe(quoteKey(), ratebudget.Outcome{StatusCode: 429, RetryAfter: 7 * time.Second})
	if got, _ := l.Remaining(quoteKey()); got.Tokens != 0 || got.Rate != 5 || !got.Blocked {
		t.Fatalf("after 429 Remaining = %+v, want blocked with 0 tokens at rate 5", got)
	}
	clock.advance(8 * time.Second)
	if got, _ := l.Remaining(quoteKey()); got.Tokens == 0 || got.Blocked {
		t.Fatalf("after the Retry-After window Remaining = %+v, want tokens", got)
	}

	candles := ratebudget.Key{Provider: testProvider, AccountRef: testAccount, Endpoint: testCandles}
	for range 5 {
		l.Observe(candles, ratebudget.Outcome{StatusCode: 503})
	}
	if got, _ := l.Remaining(candles); got.Tokens != 0 || !got.Blocked {
		t.Fatalf("with the circuit open Remaining = %+v, want 0 tokens", got)
	}
	// Past the open window the half-open probe is due: the key must not read
	// as blocked, or a caller sharing work by Remaining never sends it.
	clock.advance(31 * time.Second)
	if got, _ := l.Remaining(candles); got.Blocked || got.Tokens == 0 {
		t.Fatalf("with the probe due Remaining = %+v, want unblocked", got)
	}
	mustAcquire(t, l, candles)
	if got, _ := l.Remaining(candles); !got.Blocked {
		t.Fatalf("with the probe in flight Remaining = %+v, want blocked", got)
	}
	l.Observe(candles, ratebudget.Outcome{StatusCode: 200})
	if got, _ := l.Remaining(candles); got.Blocked {
		t.Fatalf("after a successful probe Remaining = %+v, want unblocked", got)
	}
}

func TestRemainingRefusesAnUnknownKey(t *testing.T) {
	l := newLimiter(t, newTestClock(), 1, ratebudget.Limit{Rate: 1, Burst: 1},
		ratebudget.Endpoint{Name: testQuote, Limit: ratebudget.Limit{Rate: 1, Burst: 1}})
	_, err := l.Remaining(ratebudget.Key{Provider: "toss", AccountRef: testAccount, Endpoint: testQuote})
	if !errors.Is(err, ratebudget.ErrUnknownKey) {
		t.Fatalf("Remaining(unknown) err = %v, want ErrUnknownKey", err)
	}
}

func TestReleaseFreesAProbeWithoutCountingAFailure(t *testing.T) {
	clock := newTestClock()
	l := newLimiter(t, clock, 1, ratebudget.Limit{Rate: 100, Burst: 100},
		ratebudget.Endpoint{Name: testQuote, Limit: ratebudget.Limit{Rate: 100, Burst: 100}},
		ratebudget.Endpoint{Name: testCandles, Limit: ratebudget.Limit{Rate: 100, Burst: 100}},
		ratebudget.Endpoint{Name: testDaily, Limit: ratebudget.Limit{Rate: 100, Burst: 100}})
	for range 5 {
		l.Observe(quoteKey(), ratebudget.Outcome{StatusCode: 503})
	}
	clock.advance(31 * time.Second)
	mustAcquire(t, l, quoteKey()) // the probe
	mustRefuse(t, l.Acquire(quoteKey()), ratebudget.CodeCircuitOpen)
	l.Release(quoteKey())
	mustAcquire(t, l, quoteKey()) // a fresh probe, not a reopened circuit
	l.Release(ratebudget.Key{Provider: "nobody"})
}
