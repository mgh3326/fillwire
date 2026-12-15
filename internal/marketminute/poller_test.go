package marketminute

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/ratebudget"
)

type testClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *testClock) advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func testLimiter(t *testing.T, clock *testClock, global ratebudget.Limit) *ratebudget.Limiter {
	t.Helper()
	domestic, _ := Endpoint("KRX")
	overseas, _ := Endpoint("NASD")
	endpoint := ratebudget.Endpoint{Name: domestic, Limit: ratebudget.Limit{Rate: 1000, Burst: 100}}
	limiter, err := ratebudget.New(ratebudget.Config{
		Providers: []ratebudget.Provider{{
			Name:       "kis",
			AccountRef: "live",
			Limit:      global,
			Endpoints:  []ratebudget.Endpoint{endpoint, {Name: overseas, Limit: ratebudget.Limit{Rate: 1000, Burst: 100}}},
		}},
		ResearchShare: 1,
		Clock:         clock,
		Jitter:        func(d time.Duration) time.Duration { return d },
	})
	if err != nil {
		t.Fatalf("limiter: %v", err)
	}
	return limiter
}

type recordSink struct {
	mu   sync.Mutex
	bars []Bar
	err  error
}

func (s *recordSink) Write(_ context.Context, bar Bar) error {
	if s.err != nil {
		return s.err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.bars = append(s.bars, bar)
	return nil
}

type scriptedReader struct {
	mu      sync.Mutex
	results map[string]FetchResult
	calls   []Target
}

func (r *scriptedReader) Fetch(_ context.Context, target Target) FetchResult {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, target)
	return r.results[target.Symbol]
}

func oneBar(symbol string) []FrameRow {
	return []FrameRow{{
		DateTime: "2026-11-24 09:00",
		Open:     new("100"), High: new("101"), Low: new("99"), Close: new("100"),
		Volume: new("10"), Value: new("100"),
	}}
}

func newTestPoller(t *testing.T, reader Reader, sink Sink, clock *testClock, targets []Target, workers int) *Poller {
	t.Helper()
	calendar, err := LoadCalendar([]byte(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	poller, err := NewPoller(Config{
		Targets:    targets,
		Reader:     reader,
		Limiter:    testLimiter(t, clock, ratebudget.Limit{Rate: 1000, Burst: 100}),
		Sink:       sink,
		Calendar:   calendar,
		Provider:   "kis",
		AccountRef: "live",
		Clock:      clock.Now,
		Workers:    workers,
	})
	if err != nil {
		t.Fatalf("poller: %v", err)
	}
	return poller
}

func TestPollerWritesTargetOrderAndCounts(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)}
	reader := &scriptedReader{results: map[string]FetchResult{
		"005930": {Rows: oneBar("005930")},
		"000660": {Rows: oneBar("000660")},
	}}
	sink := &recordSink{}
	targets := []Target{
		{Market: "kr", Symbol: "005930", Venue: "KRX"},
		{Market: "kr", Symbol: "000660", Venue: "KRX"},
	}
	report, err := newTestPoller(t, reader, sink, clock, targets, 2).Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if report.Rows != 2 || report.Targets != 2 || report.SkippedInvalid != 0 {
		t.Fatalf("report = %+v", report)
	}
	if len(sink.bars) != 2 || sink.bars[0].Symbol != "005930" || sink.bars[1].Symbol != "000660" {
		t.Fatalf("bars are not in target order: %+v", sink.bars)
	}
	if sink.bars[0].SessionSegment != SegmentKRXRegular {
		t.Fatalf("segment = %s", sink.bars[0].SessionSegment)
	}
}

func TestPollerRetriesARefusalAndCountsIt(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)}
	reader := &scriptedReader{results: map[string]FetchResult{"005930": {Rows: oneBar("005930")}}}
	sink := &recordSink{}
	calendar, _ := LoadCalendar([]byte(`{}`))
	limiter := testLimiter(t, clock, ratebudget.Limit{Rate: 1, Burst: 1})
	poller, err := NewPoller(Config{
		Targets:    []Target{{Market: "kr", Symbol: "005930", Venue: "KRX"}, {Market: "kr", Symbol: "000660", Venue: "KRX"}},
		Reader:     reader,
		Limiter:    limiter,
		Sink:       sink,
		Calendar:   calendar,
		Provider:   "kis",
		AccountRef: "live",
		Clock:      clock.Now,
		Workers:    1,
		Sleep: func(_ context.Context, d time.Duration) error {
			clock.advance(d)
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	reader.results["000660"] = FetchResult{Rows: oneBar("000660")}
	report, err := poller.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if report.Refusals[string(ratebudget.CodeRateLimited)] == 0 {
		t.Fatalf("no refusal counted: %+v", report.Refusals)
	}
	if report.Rows != 2 {
		t.Fatalf("rows = %d, want 2 (a refusal must be retried)", report.Rows)
	}
}

func TestPollerReportsOnlyAClosedClass(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)}
	reader := &scriptedReader{results: map[string]FetchResult{
		"005930": {Err: fmt.Errorf("%w: secret-token-abc", ErrTokenUnavailable)},
	}}
	report, err := newTestPoller(t, reader, &recordSink{}, clock, []Target{{Market: "kr", Symbol: "005930", Venue: "KRX"}}, 1).Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Errors) != 1 || report.Errors[0].Class != classTokenUnavailable {
		t.Fatalf("errors = %+v", report.Errors)
	}
	if strings.Contains(fmt.Sprintf("%+v", report), "secret-token") {
		t.Fatal("the report leaked the reader message")
	}
}

func TestPollerPropagatesSinkFailure(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)}
	reader := &scriptedReader{results: map[string]FetchResult{"005930": {Rows: oneBar("005930")}}}
	sink := &recordSink{err: errors.New("disk full")}
	_, err := newTestPoller(t, reader, sink, clock, []Target{{Market: "kr", Symbol: "005930", Venue: "KRX"}}, 1).Run(context.Background())
	if err == nil {
		t.Fatal("sink failure was swallowed")
	}
}

func TestPollerSkipsRowsAlreadyWritten(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)}
	reader := &scriptedReader{results: map[string]FetchResult{"005930": {Rows: oneBar("005930")}}}
	sink := &recordSink{}
	poller := newTestPoller(t, reader, sink, clock, []Target{{Market: "kr", Symbol: "005930", Venue: "KRX"}}, 1)
	first, err := poller.Run(context.Background())
	if err != nil || first.Rows != 1 {
		t.Fatalf("first run = %+v, %v", first, err)
	}
	second, err := poller.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if second.Rows != 0 || second.Duplicates != 1 {
		t.Fatalf("second run = %+v, want 0 rows and 1 duplicate", second)
	}
	if len(sink.bars) != 1 {
		t.Fatalf("sink has %d bars, want 1 (the repeated page must not be appended)", len(sink.bars))
	}
}

func TestPollerEmitsAChangedBarOnce(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)}
	reader := &scriptedReader{results: map[string]FetchResult{"005930": {Rows: oneBar("005930")}}}
	sink := &recordSink{}
	poller := newTestPoller(t, reader, sink, clock, []Target{{Market: "kr", Symbol: "005930", Venue: "KRX"}}, 1)
	if _, err := poller.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := poller.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	changed := oneBar("005930")
	*changed[0].Close = "101"
	reader.results["005930"] = FetchResult{Rows: changed}
	third, err := poller.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if third.Rows != 1 || len(sink.bars) != 2 || sink.bars[1].Close != "101" {
		t.Fatalf("changed bar was not emitted once: report=%+v bars=%+v", third, sink.bars)
	}
	fourth, err := poller.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if fourth.Rows != 0 || fourth.Duplicates != 1 || len(sink.bars) != 2 {
		t.Fatalf("the corrected bar repeated: report=%+v bars=%+v", fourth, sink.bars)
	}
}

func TestTokenFailureDoesNotOpenTheEndpointCircuit(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)}
	reader := &scriptedReader{results: map[string]FetchResult{
		"005930": {Err: ErrTokenUnavailable},
		"000660": {Rows: oneBar("000660")},
	}}
	calendar, _ := LoadCalendar([]byte(`{}`))
	limiter, err := ratebudget.New(ratebudget.Config{
		Providers: []ratebudget.Provider{{
			Name:       "kis",
			AccountRef: "live",
			Limit:      ratebudget.Limit{Rate: 1000, Burst: 100},
			Endpoints:  []ratebudget.Endpoint{{Name: mustEndpoint(t), Limit: ratebudget.Limit{Rate: 1000, Burst: 100}}},
		}},
		ResearchShare: 1,
		Circuit:       ratebudget.Circuit{OpenAfter: 1, OpenFor: 30 * time.Second},
		Clock:         clock,
	})
	if err != nil {
		t.Fatal(err)
	}
	sink := &recordSink{}
	poller, err := NewPoller(Config{
		Targets:    []Target{{Market: "kr", Symbol: "005930", Venue: "KRX"}, {Market: "kr", Symbol: "000660", Venue: "KRX"}},
		Reader:     reader,
		Limiter:    limiter,
		Sink:       sink,
		Calendar:   calendar,
		Provider:   "kis",
		AccountRef: "live",
		Clock:      clock.Now,
		Workers:    1,
		Sleep: func(_ context.Context, d time.Duration) error {
			clock.advance(d)
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	report, err := poller.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if report.Rows != 1 || len(report.Refusals) != 0 {
		t.Fatalf("report = %+v, want one row and no circuit refusal", report)
	}
	if len(report.Errors) != 1 || report.Errors[0].Class != classTokenUnavailable {
		t.Fatalf("errors = %+v", report.Errors)
	}
}

func mustEndpoint(t *testing.T) string {
	t.Helper()
	name, err := Endpoint("KRX")
	if err != nil {
		t.Fatal(err)
	}
	return name
}

func TestSetTargetsKeepsEmissionStateAndRefusesABadList(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 11, 24, 0, 5, 0, 0, time.UTC)}
	reader := &scriptedReader{results: map[string]FetchResult{"005930": {Rows: oneBar("005930")}, "000660": {Rows: oneBar("000660")}}}
	sink := &recordSink{}
	poller := newTestPoller(t, reader, sink, clock, []Target{{Market: "kr", Symbol: "005930", Venue: "KRX"}}, 1)
	if _, err := poller.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := poller.SetTargets([]Target{{Market: "kr", Symbol: "005930", Venue: "KRX"}, {Market: "kr", Symbol: "000660", Venue: "KRX"}}); err != nil {
		t.Fatal(err)
	}
	report, err := poller.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if report.Targets != 2 || report.Rows != 1 || report.Duplicates != 1 || len(sink.bars) != 2 || sink.bars[1].Symbol != "000660" {
		t.Fatalf("report = %+v bars = %+v", report, sink.bars)
	}
	if err := poller.SetTargets([]Target{{Market: "us", Symbol: "NVDA", Venue: "BAQ"}}); err == nil {
		t.Fatal("a listed day-market venue was accepted")
	}
	if report, _ := poller.Run(context.Background()); report.Targets != 2 {
		t.Fatalf("a refused list replaced the targets: %+v", report)
	}
}

func TestBarsCarryTheirReceipt(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 11, 24, 0, 5, 0, 0, time.UTC)}
	reader := &scriptedReader{results: map[string]FetchResult{"005930": {Rows: oneBar("005930")}}}
	sink := &recordSink{}
	poller := newTestPoller(t, reader, sink, clock, []Target{{Market: "kr", Symbol: "005930", Venue: "KRX"}}, 1)
	if _, err := poller.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(sink.bars) != 1 || !sink.bars[0].ReceivedAt.Equal(clock.Now()) {
		t.Fatalf("bars = %+v", sink.bars)
	}
}

func TestPruneEmittedDropsOnlyOldMinutes(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)}
	poller := newTestPoller(t, &scriptedReader{}, &recordSink{}, clock, nil, 1)
	target := Target{Market: "kr", Symbol: "005930", Venue: "KRX"}
	oldBar := Bar{TimeUTC: clock.Now().Add(-49 * time.Hour), Symbol: target.Symbol, Venue: target.Venue, Open: "1", High: "1", Low: "1", Close: "1", Volume: "1"}
	newBar := oldBar
	newBar.TimeUTC = clock.Now()
	poller.markEmitted(target, []Bar{oldBar, newBar})
	poller.pruneEmitted()
	minutes := poller.emitted[targetKey(target)]
	if len(minutes) != 1 {
		t.Fatalf("emitted minutes after prune = %+v, want only the current minute", minutes)
	}
	if _, ok := minutes[newBar.TimeUTC]; !ok {
		t.Fatalf("current minute was pruned: %+v", minutes)
	}
}

func TestValueReturningToAnEarlierFingerprintIsEmittedOnce(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 1, 0, 5, 0, 0, time.UTC)}
	poller := newTestPoller(t, &scriptedReader{}, &recordSink{}, clock, nil, 1)
	target := Target{Market: "kr", Symbol: "005930", Venue: "KRX"}
	minute := time.Date(2026, 11, 24, 0, 0, 0, 0, time.UTC)
	barA := Bar{TimeUTC: minute, Symbol: target.Symbol, Venue: target.Venue, Open: "1", High: "1", Low: "1", Close: "1", Volume: "1"}
	barB := barA
	barB.Close = "2"

	emit := func(bar Bar) int {
		fresh := poller.unemittedBars(target, []Bar{bar})
		poller.markEmitted(target, fresh)
		return len(fresh)
	}
	if emit(barA) != 1 || emit(barA) != 0 || emit(barB) != 1 || emit(barA) != 1 || emit(barA) != 0 {
		t.Fatal("an A -> unchanged A -> B -> A correction sequence must emit A, suppress the repeat, emit B, emit the return to A once, then suppress it")
	}
}

func TestStaleBackfillDoesNotOverrunANewerLiveCorrection(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 1, 0, 5, 0, 0, time.UTC)}
	poller := newTestPoller(t, &scriptedReader{}, &recordSink{}, clock, nil, 1)
	target := Target{Market: "us", Symbol: "NVDA", Venue: "NASD"}
	minute := time.Date(2026, 11, 24, 0, 0, 0, 0, time.UTC)
	value := "210"
	liveA := Bar{TimeUTC: minute, Symbol: target.Symbol, Venue: target.Venue, Open: "1", High: "1", Low: "1", Close: "1", Volume: "1", Value: &value, ReceivedAt: minute.Add(2 * time.Minute)}
	liveB := liveA
	liveB.Close = "2"
	liveB.ReceivedAt = minute.Add(3 * time.Minute)

	emit := func(bar Bar) []Bar {
		fresh := poller.unemittedBars(target, []Bar{bar})
		poller.markEmitted(target, fresh)
		return fresh
	}
	if len(emit(liveA)) != 1 || len(emit(liveB)) != 1 {
		t.Fatal("the live A -> B setup did not emit both values")
	}
	staleA := liveA
	staleA.Backfill = true
	staleA.ReceivedAt = minute.Add(time.Minute)
	if fresh := poller.unemittedBars(target, []Bar{staleA}); len(fresh) != 0 {
		t.Fatalf("a recovered copy received before live correction B was emitted after it: %+v", fresh)
	}
	newerA := staleA
	newerA.ReceivedAt = minute.Add(4 * time.Minute)
	if fresh := poller.unemittedBars(target, []Bar{newerA}); len(fresh) != 1 {
		t.Fatal("a recovered copy received after the live correction must still be able to correct it back")
	}
}

func TestStaleKRBackfillMayFillAnUnprovenLiveTurnoverValue(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 1, 0, 5, 0, 0, time.UTC)}
	poller := newTestPoller(t, &scriptedReader{}, &recordSink{}, clock, nil, 1)
	target := Target{Market: "kr", Symbol: "005930", Venue: "KRX"}
	minute := time.Date(2026, 11, 24, 0, 0, 0, 0, time.UTC)
	live := Bar{TimeUTC: minute, Symbol: target.Symbol, Venue: target.Venue, Open: "1", High: "1", Low: "1", Close: "1", Volume: "1", ReceivedAt: minute.Add(2 * time.Minute)}
	fresh := poller.unemittedBars(target, []Bar{live})
	if len(fresh) != 1 {
		t.Fatal("the unproven live edge did not emit")
	}
	poller.markEmitted(target, fresh)
	proven := "10"
	backfill := live
	backfill.Value = &proven
	backfill.Backfill = true
	backfill.ReceivedAt = minute.Add(time.Minute)
	if fresh := poller.unemittedBars(target, []Bar{backfill}); len(fresh) != 1 {
		t.Fatal("KR recovery did not fill the live edge's unproven turnover value")
	}
	stalePrice := backfill
	stalePrice.Close = "2"
	if fresh := poller.unemittedBars(target, []Bar{stalePrice}); len(fresh) != 0 {
		t.Fatal("the unproven-value exception admitted a stale price correction")
	}
}

func TestLiveCatchUpToABackfillCorrectionIsReceiptReplacement(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 1, 0, 5, 0, 0, time.UTC)}
	poller := newTestPoller(t, &scriptedReader{}, &recordSink{}, clock, nil, 1)
	target := Target{Market: "kr", Symbol: "005930", Venue: "KRX"}
	minute := time.Date(2026, 11, 24, 0, 0, 0, 0, time.UTC)
	liveA := Bar{TimeUTC: minute, Symbol: target.Symbol, Venue: target.Venue, Open: "1", High: "1", Low: "1", Close: "1", Volume: "1"}
	backfillB := liveA
	backfillB.Close = "2"
	backfillB.Backfill = true
	liveB := backfillB
	liveB.Backfill = false

	for _, bar := range []Bar{liveA, backfillB} {
		fresh := poller.unemittedBars(target, []Bar{bar})
		if len(fresh) != 1 {
			t.Fatalf("setup emission of %+v was suppressed", bar)
		}
		poller.markEmitted(target, fresh)
	}
	fresh := poller.unemittedBars(target, []Bar{liveB})
	if len(fresh) != 1 || !fresh[0].ReceiptReplacement {
		t.Fatalf("the first live read of the backfill-corrected value = %+v, want one receipt replacement", fresh)
	}
	poller.markEmitted(target, fresh)
	if again := poller.unemittedBars(target, []Bar{liveB}); len(again) != 0 {
		t.Fatalf("the receipt replacement repeated: %+v", again)
	}
}
