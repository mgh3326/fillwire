package marketminute

import (
	"bytes"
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

func TestPollerKeepsProvenValueAcrossPageEdges(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 11, 24, 0, 10, 0, 0, time.UTC)}
	target := Target{Market: "kr", Symbol: "005930", Venue: "KRX"}
	reader := &scriptedReader{results: make(map[string]FetchResult)}
	sink := &recordSink{}
	poller := newTestPoller(t, reader, sink, clock, []Target{target}, 1)
	open := oneBar(target.Symbol)[0]
	edge := open
	edge.DateTime = "2026-11-24 09:01"
	edge.Value = new("120")
	priceCorrection := edge
	priceCorrection.Close = new("101")
	valueCorrection := priceCorrection
	valueCorrection.Value = new("125")
	for i, step := range []struct {
		rows []FrameRow
		want int
	}{
		{[]FrameRow{edge}, 1},
		{[]FrameRow{open, edge}, 2},
		{[]FrameRow{edge}, 0},
		{[]FrameRow{priceCorrection}, 1},
		{[]FrameRow{open, priceCorrection}, 1},
		{[]FrameRow{open, priceCorrection}, 0},
		{[]FrameRow{open, valueCorrection}, 1},
		{[]FrameRow{open, valueCorrection}, 0},
	} {
		reader.results[target.Symbol] = FetchResult{Rows: step.rows}
		report, err := poller.Run(context.Background())
		if err != nil || report.Rows != step.want {
			t.Fatalf("poll %d: rows=%d, want %d, err=%v", i+1, report.Rows, step.want, err)
		}
	}
	restored := sink.bars[len(sink.bars)-2]
	if restored.Close != "101" || restored.Value == nil || *restored.Value != "20" {
		t.Fatalf("restored bar = %+v, want close 101 and proven value 20", restored)
	}
	if last := sink.bars[len(sink.bars)-1]; last.Close != "101" || last.Value == nil || *last.Value != "25" {
		t.Fatalf("latest correction = %+v, want close 101 and proven value 25", last)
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

func TestTargetSnapshotIsReportedAndFallsBackToAHash(t *testing.T) {
	fetched := time.Date(2026, 12, 15, 1, 0, 0, 0, time.UTC)
	fallback := NewTargetSnapshot(nil, nil, []string{"005930"}, fetched)
	if fallback.SymbolsSHA256 == "" || len(fallback.SymbolsSHA256) != 64 || fallback.FetchedAt == nil || !fallback.FetchedAt.Equal(fetched) {
		t.Fatalf("fallback snapshot = %+v", fallback)
	}

	computed := time.Date(2026, 12, 15, 0, 59, 30, 0, time.UTC)
	age := 30.5
	snapshot := NewTargetSnapshot(&computed, &age, []string{"005930"}, fetched)
	clock := &testClock{now: time.Date(2026, 12, 15, 0, 40, 30, 0, time.UTC)}
	reader := &scriptedReader{results: map[string]FetchResult{"005930": {Rows: oneBar("005930")}}}
	target := Target{Market: "kr", Symbol: "005930", Venue: "KRX"}
	poller := newTestPoller(t, reader, &recordSink{}, clock, []Target{target}, 1)
	if err := poller.SetTargetsWithSnapshot([]Target{target}, snapshot); err != nil {
		t.Fatal(err)
	}
	report, err := poller.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if report.TargetSnapshot == nil || report.TargetSnapshot.ComputedAt == nil || !report.TargetSnapshot.ComputedAt.Equal(computed) ||
		report.TargetSnapshot.AgeSeconds == nil || *report.TargetSnapshot.AgeSeconds != age {
		t.Fatalf("report target snapshot = %+v", report.TargetSnapshot)
	}

	fallbackPoller := newTestPoller(t, reader, &recordSink{}, clock, []Target{target}, 1)
	if err := fallbackPoller.SetTargetsWithSnapshot([]Target{target}, fallback); err != nil {
		t.Fatal(err)
	}
	fallbackReport, err := fallbackPoller.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if fallbackReport.TargetSnapshot == nil || fallbackReport.TargetSnapshot.SymbolsSHA256 != fallback.SymbolsSHA256 ||
		fallbackReport.TargetSnapshot.FetchedAt == nil || !fallbackReport.TargetSnapshot.FetchedAt.Equal(fetched) {
		t.Fatalf("report fallback target snapshot = %+v", fallbackReport.TargetSnapshot)
	}
}

func TestKRFirstReceiptAfterEmptyHold(t *testing.T) {
	end := closingTestAt(t, "2026-12-22 15:20:00")
	clock := &testClock{now: end.Add(48 * time.Second)}
	target := Target{"kr", "005930", "KRX"}
	row := krRow("2026-12-22 15:19", "0")
	reader := &scriptedReader{results: map[string]FetchResult{target.Symbol: {Rows: []FrameRow{row}}}}
	output := &recordSink{}
	reads := &readRecorder{}
	p := newTestPoller(t, reader, output, clock, []Target{target}, 1)
	p.config.Reads = reads

	runCycle(t, p)
	row.Volume = new("9")
	reader.results[target.Symbol] = FetchResult{Rows: []FrameRow{row}}
	clock.now = end.Add(350 * time.Second)
	runCycle(t, p)

	calls := reads.take()
	if len(calls) != 1 || len(calls[0].bars) != 1 || len(output.bars) != 1 {
		t.Fatalf("want one first receipt at both sinks, got reads=%+v output=%+v", calls, output.bars)
	}
	for _, bar := range []Bar{calls[0].bars[0], output.bars[0]} {
		if bar.Volume != "9" || !bar.ReceivedAt.Equal(clock.now) {
			t.Fatalf("want filled bar with second receipt, got %+v", bar)
		}
	}
}

func TestKREmptyHoldKeepsTurnoverProof(t *testing.T) {
	clock := &testClock{now: closingTestAt(t, "2026-12-22 10:03:10")}
	target := Target{"kr", "005930", "KRX"}
	rows := []FrameRow{krRow("2026-12-22 10:01", "0.00"), krRow("2026-12-22 10:02", "9")}
	rows[0].Value, rows[1].Value = new("1000"), new("1200")
	reader := &scriptedReader{results: map[string]FetchResult{target.Symbol: {Rows: rows}}}
	output := &recordSink{}
	p := newTestPoller(t, reader, output, clock, []Target{target}, 1)
	report := runCycle(t, p)
	if report.HeldEmpty != 1 || report.Rows != 1 || len(output.bars) != 1 {
		t.Fatalf("first closed positive bar should pass while predecessor is held: %+v", report)
	}
	bar := output.bars[0]
	if bar.Volume != "9" || bar.Value == nil || *bar.Value != "200" {
		t.Fatalf("positive bar lost turnover proof from held predecessor: %+v", bar)
	}
}

func TestKREmptySessionTailsReachMaturityOnRegularPolls(t *testing.T) {
	for _, test := range []struct {
		venue, start, end, segment string
	}{
		{"KRX", "15:19", "15:20", SegmentKRXRegular},
		{"KRX", "15:29", "15:30", SegmentKRXRegular},
		{"KRX", "19:59", "20:00", SegmentKRXAfter},
		{"NTX", "19:59", "20:00", SegmentNXTPost},
	} {
		t.Run(test.segment+"/"+test.start, func(t *testing.T) {
			end := closingTestAt(t, "2026-12-22 "+test.end+":00")
			clock := &testClock{}
			target := Target{"kr", "005930", test.venue}
			reader := &scriptedReader{results: map[string]FetchResult{target.Symbol: {
				Rows: []FrameRow{krRow("2026-12-22 "+test.start, "0")},
			}}}
			var jsonl bytes.Buffer
			p := newTestPoller(t, reader, NewJSONLSink(&jsonl), clock, []Target{target}, 1)
			clock.now = end.Add(599 * time.Second)
			if report := runCycle(t, p); report.HeldEmpty != 1 || jsonl.Len() != 0 {
				t.Fatalf("599 s = %+v, JSONL %s", report, jsonl.String())
			}
			clock.now = end.Add(600 * time.Second)
			if report := runCycle(t, p); report.HeldEmpty != 0 || report.Rows != 1 {
				t.Fatalf("600 s = %+v", report)
			}
			clock.advance(time.Minute)
			if report := runCycle(t, p); report.Rows != 0 || report.Duplicates != 1 {
				t.Fatalf("repeat = %+v", report)
			}
			if body := jsonl.String(); strings.Count(body, "\n") != 1 ||
				!strings.Contains(body, `"session_segment":"`+test.segment+`"`) || !strings.Contains(body, `"volume":"0"`) {
				t.Fatalf("want one mature empty JSONL bar, got %s", body)
			}
		})
	}
}
