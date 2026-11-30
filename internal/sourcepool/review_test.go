package sourcepool

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/ratebudget"
)

// Regression tests for the PR #79 review (head e6298f4).

// pagedSource sends pages HTTP requests per Fetch through the budget handle.
type pagedSource struct {
	fakeSource
	pages int
	sent  int
}

func (p *pagedSource) Budget() ratebudget.Provider {
	return ratebudget.Provider{Name: p.name, AccountRef: "test", Limit: ratebudget.Limit{Rate: 100, Burst: 100},
		Endpoints: []ratebudget.Endpoint{{Name: "CHART|/chart", Limit: ratebudget.Limit{Rate: 0.5, Burst: 1}}}}
}

func (p *pagedSource) Fetch(ctx context.Context, item Item) Result {
	for range p.pages {
		if err := AcquireRequest(ctx); err != nil {
			return Result{Err: err, Local: true}
		}
		p.sent++
		ObserveRequest(ctx, Result{StatusCode: 200})
	}
	return barsFor(p.name)(ctx, item)
}

func TestEveryHTTPRequestOfAFetchTakesItsOwnSlot(t *testing.T) {
	paged := &pagedSource{fakeSource: fakeSource{name: SourceKIS, pools: Pools()}, pages: 3}
	var waits []time.Duration
	runner := newRunner(t, admitAll(t, paged), &memorySink{}, paged)
	runner.Sleep = func(ctx context.Context, wait time.Duration) error {
		waits = append(waits, wait)
		return noSleep(ctx, wait)
	}
	if _, err := runner.Run(context.Background(), PoolKRXRegular, krxItems(1, day0, 2)); err != nil {
		t.Fatal(err)
	}
	total := time.Duration(0)
	for _, wait := range waits {
		total += wait
	}
	// 0.5 requests per second, burst 1: the second and third page each wait
	// about two seconds.
	if paged.sent != 3 || total < 3900*time.Millisecond {
		t.Fatalf("sent %d pages after waiting %s, want 3 pages paced about 4s apart", paged.sent, total)
	}
}

func TestBarsOutsideThePoolSegmentsAreNotWritten(t *testing.T) {
	afterHours := day0.Add(7 * time.Hour) // 16:00 KST, KRX_AFTER
	kis := &fakeSource{name: SourceKIS, pools: Pools(), fetch: func(_ context.Context, item Item) Result {
		bars := minuteBars(item.Symbol, SourceKIS, item.From, 2)
		late := minuteBars(item.Symbol, SourceKIS, afterHours, 1)[0]
		late.SessionSegment = marketminute.SegmentKRXAfter
		return Result{Bars: append(bars, late)}
	}}
	sink := &memorySink{}
	runner := newRunner(t, admitAll(t, kis), sink, kis)
	items := []Item{{Pool: PoolKRXRegular, Symbol: "005930", Venue: "KRX", From: day0, To: day0.Add(8 * time.Hour)}}
	if _, err := runner.Run(context.Background(), PoolKRXRegular, items); err != nil {
		t.Fatal(err)
	}
	if len(sink.bars) != 2 {
		t.Fatalf("wrote %d bars, want the 2 regular-session ones", len(sink.bars))
	}
	for _, bar := range sink.bars {
		if bar.SessionSegment != marketminute.SegmentKRXRegular {
			t.Fatalf("wrote a %s bar into the KRX regular pool", bar.SessionSegment)
		}
	}
}

func TestRepeatedWindowsDoNotInflateTheOverlap(t *testing.T) {
	reference := minuteBars("005930", SourceKIS, day0, 30)
	candidate := minuteBars("005930", SourceKiwoom, day0, 30)
	report := Compare(SourceKiwoom, HostLive, PoolKRXRegular, append(reference, reference...), append(candidate, candidate...), 0)
	if report.Verdict != VerdictFail || report.Overlap != 30 || report.ReferenceBars != 30 {
		t.Fatalf("two copies of one 30-minute window: %+v", report)
	}
	conflicting := minuteBars("005930", SourceKiwoom, day0, 60)
	twice := append(append([]marketminute.Bar(nil), conflicting...), conflicting[5])
	twice[len(twice)-1].Close = "1"
	report = Compare(SourceKiwoom, HostLive, PoolKRXRegular, minuteBars("005930", SourceKIS, day0, 60), twice, 0)
	if report.Verdict != VerdictFail || report.DuplicateConflicts != 1 {
		t.Fatalf("a minute read twice with different values: %+v", report)
	}
}

func TestCrossCheckSamplesEveryItemCandidatePair(t *testing.T) {
	kis := &fakeSource{name: SourceKIS, pools: Pools(), fetch: barsFor(SourceKIS)}
	x := &fakeSource{name: SourceKiwoom, pools: []Pool{PoolKRXRegular}, fetch: barsFor(SourceKiwoom)}
	y := &fakeSource{name: SourceKB, pools: []Pool{PoolKRXRegular}, fetch: barsFor(SourceKB)}
	checker := &CrossChecker{Gate: admitAll(t, kis, x, y), Limiter: testLimiter(t, kis, x, y), Sources: []Source{kis, x, y}, Metrics: NewCrossMetrics(), SampleSize: 2, Sleep: noSleep}
	items := krxItems(2, day0, 2)
	seen := map[string]bool{}
	for range 4 {
		samples, err := checker.Check(context.Background(), PoolKRXRegular, items)
		if err != nil {
			t.Fatal(err)
		}
		for _, sample := range samples {
			seen[sample.Item.Symbol+"/"+sample.Candidate] = true
		}
	}
	for _, pair := range []string{"000001/KIWOOM", "000002/KIWOOM", "000001/KB", "000002/KB"} {
		if !seen[pair] {
			t.Fatalf("pair %s never sampled; saw %v", pair, seen)
		}
	}
}

func TestCallerCancellationDoesNotOpenTheCircuit(t *testing.T) {
	started := make(chan struct{}, 1)
	hang := &fakeSource{name: SourceKIS, pools: Pools(), fetch: func(ctx context.Context, _ Item) Result {
		started <- struct{}{}
		<-ctx.Done()
		return Result{Err: ctx.Err()}
	}}
	runner := newRunner(t, admitAll(t, hang), &memorySink{}, hang)
	runner.SlowAfter = time.Minute
	// Five failures open the circuit by default.
	for range 5 {
		ctx, cancel := context.WithCancel(context.Background())
		go func() { <-started; cancel() }()
		if _, err := runner.Run(ctx, PoolKRXRegular, krxItems(1, day0, 2)); !errors.Is(err, context.Canceled) {
			t.Fatalf("Run err = %v, want context.Canceled", err)
		}
	}
	key, _ := hang.Key(Item{})
	if remaining, _ := runner.Limiter.Remaining(key); remaining.Blocked {
		t.Fatal("caller cancellations opened the endpoint circuit")
	}
}

func TestOverlappingItemsAreRefused(t *testing.T) {
	kis := &fakeSource{name: SourceKIS, pools: Pools(), fetch: barsFor("")}
	runner := newRunner(t, admitAll(t, kis), &memorySink{}, kis)
	items := []Item{
		{Pool: PoolKRXRegular, Symbol: "005930", Venue: "KRX", From: day0, To: day0.Add(10 * time.Minute)},
		{Pool: PoolKRXRegular, Symbol: "005930", Venue: "KRX", From: day0.Add(5 * time.Minute), To: day0.Add(15 * time.Minute)},
	}
	if _, err := runner.Run(context.Background(), PoolKRXRegular, items); !errors.Is(err, ErrConfig) || !strings.Contains(err.Error(), "overlap") {
		t.Fatalf("overlapping items: err = %v", err)
	}
	items[1].From = day0.Add(10 * time.Minute) // adjacent is fine
	if _, err := runner.Run(context.Background(), PoolKRXRegular, items); err != nil {
		t.Fatalf("adjacent items: %v", err)
	}
}
