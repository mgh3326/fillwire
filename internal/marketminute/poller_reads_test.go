package marketminute

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/ratebudget"
)

type readCall struct {
	target         Target
	observedBefore time.Time
	bars           int
}

type recordReads struct {
	mu    sync.Mutex
	calls []readCall
	fail  map[string]error
}

func (r *recordReads) WriteRead(_ context.Context, target Target, observedBefore time.Time, bars []Bar) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.fail[target.Symbol]; err != nil {
		return err
	}
	r.calls = append(r.calls, readCall{target, observedBefore, len(bars)})
	return nil
}

type classed struct{}

func (classed) Error() string { return "refused row detail that must not be reported" }
func (classed) Class() string { return "refused" }

func newReadsPoller(t *testing.T, reader Reader, sink Sink, reads ReadSink, clock *testClock, targets []Target) *Poller {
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
		Reads:      reads,
		Calendar:   calendar,
		Provider:   "kis",
		AccountRef: "live",
		Clock:      clock.Now,
		Workers:    1,
	})
	if err != nil {
		t.Fatalf("poller: %v", err)
	}
	return poller
}

// The read sink sees every closed bar of every read, re-reads included, with
// the observation taken before the request; the JSONL sink still sees only
// fresh bars.
func TestReadSinkSeesRereadsBeforeWatermark(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)}
	reader := &scriptedReader{results: map[string]FetchResult{"005930": {Rows: oneBar("005930")}}}
	sink := &recordSink{}
	reads := &recordReads{}
	targets := []Target{{Market: "kr", Symbol: "005930", Venue: "KRX"}}
	poller := newReadsPoller(t, reader, sink, reads, clock, targets)
	for range 2 {
		if _, err := poller.Run(context.Background()); err != nil {
			t.Fatal(err)
		}
		clock.advance(5 * time.Minute)
	}
	if len(reads.calls) != 2 || reads.calls[0].bars != 1 || reads.calls[1].bars != 1 {
		t.Fatalf("read sink calls %+v, want the bar on both polls", reads.calls)
	}
	if !reads.calls[0].observedBefore.Equal(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)) || !reads.calls[1].observedBefore.Equal(time.Date(2026, 12, 1, 0, 5, 0, 0, time.UTC)) {
		t.Fatalf("observed_before %v %v", reads.calls[0].observedBefore, reads.calls[1].observedBefore)
	}
	if len(sink.bars) != 1 {
		t.Fatalf("deduplicated sink got %d bars, want 1", len(sink.bars))
	}
}

func TestReadSinkFailureIsOneTargetError(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)}
	reader := &scriptedReader{results: map[string]FetchResult{
		"005930": {Rows: oneBar("005930")},
		"000660": {Rows: oneBar("000660")},
		"035420": {Rows: oneBar("035420")},
	}}
	reads := &recordReads{fail: map[string]error{"005930": classed{}, "000660": errors.New("db down")}}
	targets := []Target{
		{Market: "kr", Symbol: "005930", Venue: "KRX"},
		{Market: "kr", Symbol: "000660", Venue: "KRX"},
		{Market: "kr", Symbol: "035420", Venue: "KRX"},
	}
	sink := &recordSink{}
	poller := newReadsPoller(t, reader, sink, reads, clock, targets)
	report, err := poller.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Errors) != 2 || report.Errors[0].Class != "refused" || report.Errors[1].Class != "write_failed" {
		t.Fatalf("errors %+v", report.Errors)
	}
	if len(reads.calls) != 1 || reads.calls[0].target.Symbol != "035420" {
		t.Fatalf("the run must continue past a failed write: %+v", reads.calls)
	}
	// The JSONL/Redis sink is independent of the read sink: all three reads
	// reach it, and a second poll does not repeat them.
	if len(sink.bars) != 3 || report.Rows != 3 {
		t.Fatalf("sink got %d bars (rows %d), want 3", len(sink.bars), report.Rows)
	}
	clock.advance(5 * time.Minute)
	if _, err := poller.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(sink.bars) != 3 {
		t.Fatalf("fingerprint state not advanced after a read-sink failure: %d bars", len(sink.bars))
	}
}

func TestSetTargetsRevalidatesAndKeepsOldListOnError(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)}
	reader := &scriptedReader{results: map[string]FetchResult{"000660": {Rows: oneBar("000660")}}}
	reads := &recordReads{}
	poller := newReadsPoller(t, reader, nil, reads, clock, []Target{{Market: "kr", Symbol: "005930", Venue: "KRX"}})
	if err := poller.SetTargets([]Target{{Market: "kr", Symbol: "000660", Venue: "NASD"}}); !errors.Is(err, ErrConfig) {
		t.Fatalf("want ErrConfig, got %v", err)
	}
	if err := poller.SetTargets([]Target{{Market: "kr", Symbol: "000660", Venue: "NTX"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := poller.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(reader.calls) != 1 || reader.calls[0] != (Target{Market: "kr", Symbol: "000660", Venue: "NTX"}) {
		t.Fatalf("calls %+v", reader.calls)
	}
}

func TestPollerNeedsSinkOrReads(t *testing.T) {
	calendar, _ := LoadCalendar([]byte(`{}`))
	clock := &testClock{now: time.Now()}
	_, err := NewPoller(Config{
		Reader: &scriptedReader{}, Limiter: testLimiter(t, clock, ratebudget.Limit{Rate: 1, Burst: 1}),
		Calendar: calendar, Provider: "kis", AccountRef: "live",
	})
	if !errors.Is(err, ErrNoSink) {
		t.Fatalf("want ErrNoSink, got %v", err)
	}
}

type slowReader struct {
	clock *testClock
	rows  []FrameRow
}

func (r *slowReader) Fetch(context.Context, Target) FetchResult {
	r.clock.advance(10 * time.Second)
	return FetchResult{Rows: r.rows}
}

type stampReads struct {
	clock *testClock
	mu    sync.Mutex
	at    []time.Duration
}

func (s *stampReads) WriteRead(_ context.Context, _ Target, observedBefore time.Time, _ []Bar) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.at = append(s.at, s.clock.Now().Sub(observedBefore))
	return nil
}

// Each read is written as soon as it returns, so the writer's retrieved_at is
// that read's receipt (auto_trader stamps right after each read), not the end
// of the pass.
func TestReadSinkWritesEachReadWhenItReturns(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)}
	reads := &stampReads{clock: clock}
	targets := []Target{
		{Market: "kr", Symbol: "005930", Venue: "KRX"},
		{Market: "kr", Symbol: "000660", Venue: "KRX"},
		{Market: "kr", Symbol: "035420", Venue: "KRX"},
	}
	poller := newReadsPoller(t, &slowReader{clock: clock, rows: oneBar("x")}, nil, reads, clock, targets)
	if _, err := poller.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(reads.at) != 3 {
		t.Fatalf("calls %v", reads.at)
	}
	for i, lag := range reads.at {
		if lag != 10*time.Second {
			t.Fatalf("read %d written %v after its observation, want 10s (one fetch)", i, lag)
		}
	}
}

// A target that leaves the list and comes back keeps its emission fingerprints, so the
// JSONL/Redis sink does not receive its minutes twice.
func TestSetTargetsKeepsEmissionStateOfTargetsThatReturn(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)}
	reader := &scriptedReader{results: map[string]FetchResult{"005930": {Rows: oneBar("005930")}, "000660": {Rows: oneBar("000660")}}}
	sink := &recordSink{}
	a := Target{Market: "kr", Symbol: "005930", Venue: "KRX"}
	b := Target{Market: "kr", Symbol: "000660", Venue: "KRX"}
	poller := newReadsPoller(t, reader, sink, &recordReads{}, clock, []Target{a})
	for _, list := range [][]Target{{a}, {b}, {a}} {
		if err := poller.SetTargets(list); err != nil {
			t.Fatal(err)
		}
		if _, err := poller.Run(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if len(sink.bars) != 2 {
		t.Fatalf("sink got %d bars, want 2 (005930 once, 000660 once)", len(sink.bars))
	}
}
