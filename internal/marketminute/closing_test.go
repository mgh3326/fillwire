package marketminute

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/ratebudget"
)

// closingFake is a KIS reader with a scripted live page per symbol and a
// scripted closing page per symbol. The test sets both before each poll.
type closingFake struct {
	mu      sync.Mutex
	live    map[string][]FrameRow
	closing map[string]FetchResult
	calls   []closingCall
}

type closingCall struct {
	target Target
	cursor time.Time
}

func (f *closingFake) Fetch(_ context.Context, target Target) FetchResult {
	f.mu.Lock()
	defer f.mu.Unlock()
	return FetchResult{Rows: f.live[target.Symbol]}
}

// FetchDomesticMinutePage records the cursor, then admits through the rate
// budget the way the KIS client does before it sends.
func (f *closingFake) FetchDomesticMinutePage(ctx context.Context, target Target, cursor time.Time, admit func(context.Context) error) FetchResult {
	f.mu.Lock()
	f.calls = append(f.calls, closingCall{target: target, cursor: cursor})
	result := f.closing[target.Symbol]
	f.mu.Unlock()
	if admit != nil {
		if err := admit(ctx); err != nil {
			return FetchResult{Err: err}
		}
	}
	return result
}

func (f *closingFake) closingCalls() []closingCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]closingCall(nil), f.calls...)
}

// readRecorder is the ReadSink. failures is how many writes to refuse, when
// the bars hold the 15:30 closing bar.
type readRecorder struct {
	mu       sync.Mutex
	calls    []writeRecord
	failures int
}

type writeRecord struct {
	target   Target
	observed time.Time
	bars     []Bar
}

func (r *readRecorder) WriteRead(_ context.Context, target Target, observed time.Time, bars []Bar) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.failures > 0 && holdsClosingBar(bars) {
		r.failures--
		return errors.New("writer refused the closing bar")
	}
	r.calls = append(r.calls, writeRecord{target: target, observed: observed, bars: append([]Bar(nil), bars...)})
	return nil
}

// take returns the writes since the last take and clears them.
func (r *readRecorder) take() []writeRecord {
	r.mu.Lock()
	defer r.mu.Unlock()
	calls := r.calls
	r.calls = nil
	return calls
}

func holdsClosingBar(bars []Bar) bool {
	for _, bar := range bars {
		if bar.TimeUTC.Equal(closingAt(bar.TimeUTC)) {
			return true
		}
	}
	return false
}

// closingAt is the 15:30 KST bar of the KST date of at.
func closingAt(at time.Time) time.Time {
	return closingBarStart(kstMidnight(at))
}

func closingTestAt(t *testing.T, raw string) time.Time {
	t.Helper()
	at, err := time.ParseInLocation("2006-01-02 15:04:05", raw, kst.Zone)
	if err != nil {
		t.Fatal(err)
	}
	return at.UTC()
}

func krRow(label, volume string) FrameRow {
	return FrameRow{
		DateTime: label,
		Open:     new("100"), High: new("101"), Low: new("99"), Close: new("100"),
		Volume: new(volume), Value: new("1000"),
	}
}

func closingPoller(t *testing.T, fake *closingFake, reads ReadSink, clock *testClock, calendar *Calendar, targets []Target) *Poller {
	t.Helper()
	poller, err := NewPoller(Config{
		Targets:    targets,
		Reader:     fake,
		Limiter:    testLimiter(t, clock, ratebudget.Limit{Rate: 1000, Burst: 100}),
		Reads:      reads,
		Calendar:   calendar,
		Provider:   "kis",
		AccountRef: "live",
		Clock:      clock.Now,
		Workers:    2,
		Sleep:      func(context.Context, time.Duration) error { return nil },
	})
	if err != nil {
		t.Fatalf("poller: %v", err)
	}
	return poller
}

func tradingCalendar(t *testing.T) *Calendar {
	t.Helper()
	calendar, err := LoadCalendar([]byte(`{"kr_closed":["2026-12-25"]}`))
	if err != nil {
		t.Fatal(err)
	}
	return calendar
}

var samsung = Target{Market: "kr", Symbol: "005930", Venue: "KRX"}

// closingPage is the closing read's page: the 15:19 and 15:30 bars, plus a
// 15:31 bar that a closing page must not hand on.
func closingPage(volume1530 string) FetchResult {
	return FetchResult{Rows: []FrameRow{
		krRow("2026-12-22 15:19", "4"),
		krRow("2026-12-22 15:30", volume1530),
		krRow("2026-12-22 15:31", "6"),
	}}
}

func runCycle(t *testing.T, poller *Poller) Report {
	t.Helper()
	report, err := poller.Run(context.Background())
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	return report
}

func TestClosingReadRevisesOnceAt1605(t *testing.T) {
	clock := &testClock{now: closingTestAt(t, "2026-12-22 15:32:00")}
	fake := &closingFake{live: map[string][]FrameRow{"005930": {krRow("2026-12-22 15:30", "0")}}}
	reads := &readRecorder{}
	poller := closingPoller(t, fake, reads, clock, tradingCalendar(t), []Target{samsung})

	if report := runCycle(t, poller); report.HeldEmpty != 1 || len(reads.take()) != 0 {
		t.Fatalf("15:32 live read should hold the empty 15:30 bar: %+v", report)
	}
	clock.now = closingTestAt(t, "2026-12-22 15:41:00")
	runCycle(t, poller)
	if calls := reads.take(); len(calls) != 1 || calls[0].bars[0].Volume != "0" {
		t.Fatalf("15:41 live read should store the mature empty 15:30 bar, got %+v", calls)
	}
	if len(fake.closingCalls()) != 0 {
		t.Fatal("no closing read before 16:05")
	}

	fake.live = nil
	clock.now = closingTestAt(t, "2026-12-22 16:05:00")
	fake.closing = map[string]FetchResult{"005930": closingPage("9")}
	report := runCycle(t, poller)

	calls := fake.closingCalls()
	if len(calls) != 1 {
		t.Fatalf("closing reads at 16:05 = %d, want 1", len(calls))
	}
	if want := closingTestAt(t, "2026-12-22 15:30:00"); !calls[0].cursor.Equal(want) {
		t.Fatalf("closing cursor = %v, want the 15:30:00 KST page end %v", calls[0].cursor, want)
	}
	writes := reads.take()
	if len(writes) != 1 || len(writes[0].bars) != 1 {
		t.Fatalf("writer calls = %+v, want one call with one bar", writes)
	}
	bar := writes[0].bars[0]
	if !bar.TimeUTC.Equal(closingTestAt(t, "2026-12-22 15:30:00")) || bar.Volume != "9" || bar.Close != "100" {
		t.Fatalf("revised bar = %+v, want the 15:30 bar with volume 9", bar)
	}
	if report.Closing == nil || report.Closing.Reads != 1 || report.Closing.Revised != 1 {
		t.Fatalf("closing report = %+v, want 1 read, 1 revised", report.Closing)
	}

	clock.now = closingTestAt(t, "2026-12-22 16:06:00")
	report = runCycle(t, poller)
	if n := len(fake.closingCalls()); n != 1 {
		t.Fatalf("closing reads after the target finished = %d, want still 1", n)
	}
	if report.Closing == nil || report.Closing.Reads != 0 {
		t.Fatalf("closing report at 16:06 = %+v, want no read", report.Closing)
	}
}

func TestClosingRepeatsWhileZeroAndRevisesAtTheLaterCycle(t *testing.T) {
	clock := &testClock{now: closingTestAt(t, "2026-12-22 16:05:00")}
	fake := &closingFake{closing: map[string]FetchResult{"005930": closingPage("0")}}
	reads := &readRecorder{}
	poller := closingPoller(t, fake, reads, clock, tradingCalendar(t), []Target{samsung})

	report := runCycle(t, poller)
	if report.Closing.Reads != 1 || report.Closing.Revised != 0 {
		t.Fatalf("16:05 with volume 0 = %+v, want 1 read, nothing revised", report.Closing)
	}
	if calls := reads.take(); len(calls) != 1 || calls[0].bars[0].Volume != "0" {
		t.Fatalf("16:05 zero page should still hand the 15:30 bar to the writer, got %+v", calls)
	}

	clock.now = closingTestAt(t, "2026-12-22 16:10:00")
	fake.closing = map[string]FetchResult{"005930": closingPage("7")}
	report = runCycle(t, poller)
	if n := len(fake.closingCalls()); n != 2 {
		t.Fatalf("closing reads = %d, want 2", n)
	}
	if report.Closing.Revised != 1 {
		t.Fatalf("16:10 closing report = %+v, want revised at 16:10", report.Closing)
	}
	if calls := reads.take(); len(calls) != 1 || calls[0].bars[0].Volume != "7" || !calls[0].observed.Equal(clock.now) {
		t.Fatalf("16:10 writer calls = %+v, want the positive 15:30 bar observed at 16:10", calls)
	}

	clock.now = closingTestAt(t, "2026-12-22 16:15:00")
	runCycle(t, poller)
	if n := len(fake.closingCalls()); n != 2 {
		t.Fatalf("closing reads after revision = %d, want still 2", n)
	}
}

func TestClosingStopsAt1630AndCountsStillEmpty(t *testing.T) {
	clock := &testClock{now: closingTestAt(t, "2026-12-22 16:05:00")}
	fake := &closingFake{closing: map[string]FetchResult{"005930": closingPage("0")}}
	poller := closingPoller(t, fake, &readRecorder{}, clock, tradingCalendar(t), []Target{samsung})

	runCycle(t, poller)
	clock.now = closingTestAt(t, "2026-12-22 16:10:00")
	runCycle(t, poller)
	clock.now = closingTestAt(t, "2026-12-22 16:25:00")
	runCycle(t, poller)
	if n := len(fake.closingCalls()); n != 3 {
		t.Fatalf("closing reads through 16:25 = %d, want 3", n)
	}

	clock.now = closingTestAt(t, "2026-12-22 16:30:00")
	report := runCycle(t, poller)
	if n := len(fake.closingCalls()); n != 3 {
		t.Fatalf("a closing read started at 16:30: total %d, want 3", n)
	}
	if report.Closing == nil || report.Closing.StillEmpty != 1 || report.Closing.Reads != 0 {
		t.Fatalf("16:30 closing report = %+v, want still_empty 1 and no read", report.Closing)
	}

	clock.now = closingTestAt(t, "2026-12-22 16:31:00")
	report = runCycle(t, poller)
	if report.Closing != nil {
		t.Fatalf("16:31 closing report = %+v, want none after the window", report.Closing)
	}
}

func TestClosingFailedReadIsRetriedAndLeavesLiveReads(t *testing.T) {
	clock := &testClock{now: closingTestAt(t, "2026-12-22 16:05:00")}
	fake := &closingFake{
		live:    map[string][]FrameRow{"005930": {krRow("2026-12-22 16:03", "3")}},
		closing: map[string]FetchResult{"005930": {Err: ErrResponseRefused}},
	}
	reads := &readRecorder{}
	poller := closingPoller(t, fake, reads, clock, tradingCalendar(t), []Target{samsung})

	report := runCycle(t, poller)
	if report.Rows != 1 {
		t.Fatalf("live rows = %d, want the 16:03 bar written despite the failed closing read", report.Rows)
	}
	if report.Closing == nil || report.Closing.Failed != 1 || report.Closing.Revised != 0 {
		t.Fatalf("16:05 closing report = %+v, want 1 failed", report.Closing)
	}
	if len(report.Errors) != 1 || report.Errors[0].Class != classFetchError {
		t.Fatalf("errors = %+v, want the closing read's class", report.Errors)
	}

	clock.now = closingTestAt(t, "2026-12-22 16:10:00")
	fake.live = nil
	fake.closing = map[string]FetchResult{"005930": closingPage("5")}
	report = runCycle(t, poller)
	if report.Closing.Revised != 1 {
		t.Fatalf("16:10 closing report = %+v, want the failed read retried and revised", report.Closing)
	}
}

func TestClosingFailedWriteIsRetriedNextCycle(t *testing.T) {
	clock := &testClock{now: closingTestAt(t, "2026-12-22 16:05:00")}
	fake := &closingFake{
		live:    map[string][]FrameRow{"005930": {krRow("2026-12-22 16:03", "3")}},
		closing: map[string]FetchResult{"005930": closingPage("5")},
	}
	reads := &readRecorder{failures: 1}
	poller := closingPoller(t, fake, reads, clock, tradingCalendar(t), []Target{samsung})

	report, err := poller.Run(context.Background())
	if err != nil {
		t.Fatalf("a refused closing write must not fail the cycle: %v", err)
	}
	if report.Rows != 1 || report.Closing == nil || report.Closing.Failed != 1 || report.Closing.Revised != 0 {
		t.Fatalf("16:05 report = %+v closing %+v, want live row kept and closing failed", report, report.Closing)
	}

	clock.now = closingTestAt(t, "2026-12-22 16:10:00")
	report = runCycle(t, poller)
	if report.Closing.Revised != 1 {
		t.Fatalf("16:10 closing report = %+v, want the write retried and revised", report.Closing)
	}
	if n := len(fake.closingCalls()); n != 2 {
		t.Fatalf("closing reads = %d, want the failed write to read again", n)
	}
}

func TestClosingReadIsOnlyForListedKRXOnTradingDaysInWindow(t *testing.T) {
	ntx := Target{Market: "kr", Symbol: "005930", Venue: "NTX"}
	zeroPage := map[string]FetchResult{"005930": closingPage("0"), "000660": closingPage("0")}

	t.Run("NXT not read", func(t *testing.T) {
		clock := &testClock{now: closingTestAt(t, "2026-12-22 16:05:00")}
		fake := &closingFake{closing: zeroPage}
		poller := closingPoller(t, fake, &readRecorder{}, clock, tradingCalendar(t), []Target{ntx})
		report := runCycle(t, poller)
		if n := len(fake.closingCalls()); n != 0 || report.Closing != nil {
			t.Fatalf("NTX closing reads = %d, report %+v; want none and no closing block", n, report.Closing)
		}
	})

	t.Run("non-trading day", func(t *testing.T) {
		clock := &testClock{now: closingTestAt(t, "2026-12-25 16:05:00")}
		fake := &closingFake{closing: zeroPage}
		poller := closingPoller(t, fake, &readRecorder{}, clock, tradingCalendar(t), []Target{samsung})
		report := runCycle(t, poller)
		if n := len(fake.closingCalls()); n != 0 || report.Closing != nil {
			t.Fatalf("holiday closing reads = %d report %+v, want none", n, report.Closing)
		}
	})

	t.Run("before 16:05", func(t *testing.T) {
		clock := &testClock{now: closingTestAt(t, "2026-12-22 16:04:00")}
		fake := &closingFake{closing: zeroPage}
		poller := closingPoller(t, fake, &readRecorder{}, clock, tradingCalendar(t), []Target{samsung})
		report := runCycle(t, poller)
		if n := len(fake.closingCalls()); n != 0 || report.Closing != nil {
			t.Fatalf("16:04 closing reads = %d report %+v, want none", n, report.Closing)
		}
	})

	t.Run("removed target", func(t *testing.T) {
		hynix := Target{Market: "kr", Symbol: "000660", Venue: "KRX"}
		clock := &testClock{now: closingTestAt(t, "2026-12-22 16:05:00")}
		fake := &closingFake{closing: zeroPage}
		poller := closingPoller(t, fake, &readRecorder{}, clock, tradingCalendar(t), []Target{samsung})
		runCycle(t, poller)
		if err := poller.SetTargets([]Target{hynix}); err != nil {
			t.Fatal(err)
		}
		clock.now = closingTestAt(t, "2026-12-22 16:10:00")
		runCycle(t, poller)
		for _, call := range fake.closingCalls()[1:] {
			if call.target != hynix {
				t.Fatalf("closing read for %v after it left the list", call.target)
			}
		}
		if n := len(fake.closingCalls()); n != 2 {
			t.Fatalf("closing reads = %d, want samsung at 16:05 and hynix at 16:10", n)
		}
	})
}

func TestClosingPageHandsOnlyTheClosingBarToTheWriter(t *testing.T) {
	clock := &testClock{now: closingTestAt(t, "2026-12-22 16:05:00")}
	fake := &closingFake{closing: map[string]FetchResult{"005930": closingPage("5")}}
	reads := &readRecorder{}
	poller := closingPoller(t, fake, reads, clock, tradingCalendar(t), []Target{samsung})

	runCycle(t, poller)
	calls := reads.take()
	if len(calls) != 1 || len(calls[0].bars) != 1 {
		t.Fatalf("writer calls = %+v, want one call with one bar", calls)
	}
	if !calls[0].bars[0].TimeUTC.Equal(closingTestAt(t, "2026-12-22 15:30:00")) {
		t.Fatalf("writer got %v, want only the 15:30 bar", calls[0].bars[0].TimeUTC)
	}
}

// closingOutcome is what the closing sink does with one closing write: refuse
// the 15:30 bar, or fail. The zero value accepts it.
type closingOutcome struct {
	refused bool
	err     error
}

// closingSink is a ReadSink that also reports a refused 15:30 bar. Each
// closing write takes the outcome set for its step; live writes always pass.
type closingSink struct {
	mu      sync.Mutex
	outcome closingOutcome
}

func (s *closingSink) WriteRead(context.Context, Target, time.Time, []Bar) error { return nil }

func (s *closingSink) WriteClosingRead(context.Context, Target, time.Time, Bar) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.outcome.refused, s.outcome.err
}

// closingStep is one poll in the window: the page the provider returns and
// the outcome of the closing write, if the read reaches the sink.
type closingStep struct {
	at      string
	page    FetchResult
	outcome closingOutcome
}

// closingWindowEnd runs the steps as 16:05-to-16:25 polls, then the 16:30
// poll, and returns the 16:30 report.
func closingWindowEnd(t *testing.T, steps []closingStep) Report {
	t.Helper()
	clock := &testClock{now: closingTestAt(t, steps[0].at)}
	fake := &closingFake{closing: map[string]FetchResult{}}
	sink := &closingSink{}
	poller := closingPoller(t, fake, sink, clock, tradingCalendar(t), []Target{samsung})
	for _, step := range steps {
		clock.now = closingTestAt(t, step.at)
		fake.closing = map[string]FetchResult{"005930": step.page}
		sink.mu.Lock()
		sink.outcome = step.outcome
		sink.mu.Unlock()
		runCycle(t, poller)
	}
	clock.now = closingTestAt(t, "2026-12-22 16:30:00")
	return runCycle(t, poller)
}

func TestClosingLastCompletedReadDecidesTheStateAt1630(t *testing.T) {
	refused := closingOutcome{refused: true}
	providerError := FetchResult{Err: ErrResponseRefused}
	sinkError := closingOutcome{err: errors.New("writer down")}
	cases := []struct {
		name          string
		steps         []closingStep
		wantEmpty     int
		wantRefusedAt int
	}{
		{
			name:          "refused then accepted with volume 0 counts still_empty",
			steps:         []closingStep{{at: "2026-12-22 16:05:00", page: closingPage("7"), outcome: refused}, {at: "2026-12-22 16:10:00", page: closingPage("0")}},
			wantEmpty:     1,
			wantRefusedAt: 0,
		},
		{
			name:          "accepted with volume 0 then refused counts refused_at_close",
			steps:         []closingStep{{at: "2026-12-22 16:05:00", page: closingPage("0")}, {at: "2026-12-22 16:10:00", page: closingPage("0"), outcome: refused}},
			wantEmpty:     0,
			wantRefusedAt: 1,
		},
		{
			name:          "refused then a provider error keeps refused_at_close",
			steps:         []closingStep{{at: "2026-12-22 16:05:00", page: closingPage("7"), outcome: refused}, {at: "2026-12-22 16:10:00", page: providerError}},
			wantEmpty:     0,
			wantRefusedAt: 1,
		},
		{
			name:          "refused then a sink error keeps refused_at_close",
			steps:         []closingStep{{at: "2026-12-22 16:05:00", page: closingPage("7"), outcome: refused}, {at: "2026-12-22 16:10:00", page: closingPage("7"), outcome: sinkError}},
			wantEmpty:     0,
			wantRefusedAt: 1,
		},
		{
			name:          "refused then a page without the 15:30 bar counts still_empty",
			steps:         []closingStep{{at: "2026-12-22 16:05:00", page: closingPage("7"), outcome: refused}, {at: "2026-12-22 16:10:00", page: FetchResult{Rows: []FrameRow{krRow("2026-12-22 15:19", "4")}}}},
			wantEmpty:     1,
			wantRefusedAt: 0,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			report := closingWindowEnd(t, tc.steps)
			if report.Closing == nil || report.Closing.StillEmpty != tc.wantEmpty || report.Closing.RefusedAtClose != tc.wantRefusedAt {
				t.Fatalf("16:30 closing report = %+v, want still_empty %d and refused_at_close %d", report.Closing, tc.wantEmpty, tc.wantRefusedAt)
			}
		})
	}
}
