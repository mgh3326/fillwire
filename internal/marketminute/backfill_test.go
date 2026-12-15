package marketminute

import (
	"bytes"
	"context"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/ratebudget"
)

type promotionPageReader struct {
	mu        sync.Mutex
	latestKR  time.Time
	latestUS  time.Time
	pageSize  int
	krCursors []time.Time
	usKeybs   []string
	krOrder   []string
	usOrder   []string
}

func (r *promotionPageReader) pages() int {
	if r.pageSize > 0 {
		return r.pageSize
	}
	return 10
}

func (r *promotionPageReader) Fetch(_ context.Context, target Target) FetchResult {
	if target.Market == "kr" {
		return FetchResult{Rows: krMinuteRows(target, r.latestKR.Add(-4*time.Minute), r.latestKR)}
	}
	return FetchResult{Rows: usMinuteRows(target, r.latestUS.Add(-4*time.Minute), r.latestUS)}
}

func (r *promotionPageReader) FetchDomesticMinutePage(_ context.Context, target Target, cursor time.Time, _ func(context.Context) error) FetchResult {
	r.mu.Lock()
	r.krCursors = append(r.krCursors, cursor)
	r.krOrder = append(r.krOrder, target.Symbol)
	r.mu.Unlock()
	end := cursor
	if end.After(r.latestKR) {
		end = r.latestKR
	}
	start := end.Add(-time.Duration(r.pages()-1) * time.Minute)
	return FetchResult{Rows: krMinuteRows(target, start, end)}
}

func (r *promotionPageReader) FetchOverseasPage(_ context.Context, target Target, keyb string, _ func(context.Context) error) FetchResult {
	r.mu.Lock()
	r.usKeybs = append(r.usKeybs, keyb)
	r.usOrder = append(r.usOrder, target.Symbol)
	r.mu.Unlock()
	cursor, err := time.ParseInLocation("20060102150405", keyb, Eastern)
	if err != nil {
		return FetchResult{Err: ErrMalformedResponse}
	}
	end := cursor.UTC()
	if end.After(r.latestUS) {
		end = r.latestUS
	}
	start := end.Add(-time.Duration(r.pages()-1) * time.Minute)
	return FetchResult{Rows: usMinuteRows(target, start, end), HasMore: true}
}

func krMinuteRows(target Target, start, end time.Time) []FrameRow {
	if start.IsZero() || end.Before(start) {
		return nil
	}
	var rows []FrameRow
	for at := start; !at.After(end); at = at.Add(time.Minute) {
		local := at.In(kst.Zone)
		minuteOfDay := local.Hour()*60 + local.Minute()
		value := strconv.Itoa((minuteOfDay + 1) * 10)
		open, high, low, closeAt, volume := "100", "101", "99", "100", "10"
		rows = append(rows, FrameRow{
			DateTime: local.Format("2006-01-02 15:04"),
			Open:     &open, High: &high, Low: &low, Close: &closeAt,
			Volume: &volume, Value: &value,
		})
	}
	_ = target
	return rows
}

func usMinuteRows(target Target, start, end time.Time) []FrameRow {
	if start.IsZero() || end.Before(start) {
		return nil
	}
	var rows []FrameRow
	for at := start; !at.After(end); at = at.Add(time.Minute) {
		local := at.In(Eastern)
		open, high, low, closeAt, volume, value := "10", "11", "9", "10.5", "20", "210"
		rows = append(rows, FrameRow{
			DateTime: local.Format("2006-01-02 15:04"),
			Open:     &open, High: &high, Low: &low, Close: &closeAt,
			Volume: &volume, Value: &value,
		})
	}
	_ = target
	return rows
}

func newPromotionPoller(t *testing.T, reader Reader, sink Sink, clock *testClock, initial []Target, krBudget, usBudget int) *Poller {
	t.Helper()
	calendar, err := LoadCalendar([]byte(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	poller, err := NewPoller(Config{
		Targets:              initial,
		Reader:               reader,
		Limiter:              testLimiter(t, clock, ratebudget.Limit{Rate: 1000, Burst: 1000}),
		Sink:                 sink,
		Calendar:             calendar,
		Provider:             "kis",
		AccountRef:           "live",
		Clock:                clock.Now,
		Workers:              1,
		KRBackfillPageBudget: krBudget,
		USBackfillPageBudget: usBudget,
	})
	if err != nil {
		t.Fatalf("poller: %v", err)
	}
	return poller
}

func uniqueMinuteCount(bars []Bar) (int, time.Time) {
	seen := map[string]bool{}
	var earliest time.Time
	for _, bar := range bars {
		key := bar.Symbol + "|" + bar.Venue + "|" + bar.TimeUTC.String()
		seen[key] = true
		if earliest.IsZero() || bar.TimeUTC.Before(earliest) {
			earliest = bar.TimeUTC
		}
	}
	return len(seen), earliest
}

func TestKRMidSessionTargetBackfillsToSessionOpenOnce(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 15, 0, 40, 30, 0, time.UTC)} // 09:40:30 KST
	reader := &promotionPageReader{latestKR: time.Date(2026, 12, 15, 0, 39, 0, 0, time.UTC)}
	sink := &recordSink{}
	initial := []Target{{Market: "kr", Symbol: "005930", Venue: "KRX"}}
	promoted := Target{Market: "kr", Symbol: "000660", Venue: "KRX"}
	poller := newPromotionPoller(t, reader, sink, clock, initial, 4, 1)
	if err := poller.SetTargets([]Target{promoted}); err != nil {
		t.Fatal(err)
	}
	report, err := poller.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if report.BackfillPages != 4 || report.BackfillCompleted != 1 || report.BackfillIncomplete != 0 {
		t.Fatalf("backfill report = %+v", report)
	}
	wantCursors := []time.Time{
		time.Date(2026, 12, 15, 0, 35, 0, 0, time.UTC),
		time.Date(2026, 12, 15, 0, 26, 0, 0, time.UTC),
		time.Date(2026, 12, 15, 0, 17, 0, 0, time.UTC),
		time.Date(2026, 12, 15, 0, 8, 0, 0, time.UTC),
	}
	if len(reader.krCursors) != 4 {
		t.Fatalf("KR page cursors = %v", reader.krCursors)
	}
	for index, want := range wantCursors {
		if !reader.krCursors[index].Equal(want) {
			t.Fatalf("KR page cursors = %v, want the inclusive oldest-minute cursor sequence %v", reader.krCursors, wantCursors)
		}
	}
	count, earliest := uniqueMinuteCount(sink.bars)
	if count != 40 || len(sink.bars) != 41 || earliest != time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC) {
		t.Fatalf("bars count=%d len=%d earliest=%s, want forty unique minutes from 09:00 KST plus one corrected chain-edge row", count, len(sink.bars), earliest)
	}
	values := make(map[time.Time]string, len(sink.bars))
	for _, bar := range sink.bars {
		if bar.Value != nil {
			values[bar.TimeUTC] = *bar.Value
		}
	}
	if len(values) != 40 {
		t.Fatalf("a complete KR backfill left %d minute values, want 40", len(values))
	}
	for at := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC); at.Before(time.Date(2026, 12, 15, 0, 40, 0, 0, time.UTC)); at = at.Add(time.Minute) {
		want := "10"
		if at.Equal(time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)) {
			want = "5410" // the first minute uses the raw accumulated value
		}
		if values[at] != want {
			t.Fatalf("KR value at %s = %q, want %q (cumulative rows must be differenced exactly once)", at, values[at], want)
		}
	}

	calls := len(reader.krCursors)
	second, err := poller.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(reader.krCursors) != calls || second.BackfillCompleted != 0 || second.BackfillIncomplete != 0 {
		t.Fatalf("completed backfill ran again: cursors=%v report=%+v", reader.krCursors, second)
	}
	if count, _ := uniqueMinuteCount(sink.bars); count != 40 || len(sink.bars) != 41 {
		t.Fatalf("the second poll repeated rows: count=%d len=%d", count, len(sink.bars))
	}
}

func TestKRCappedBackfillStartsOverAndLaterCompletes(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 15, 0, 40, 30, 0, time.UTC)}
	reader := &promotionPageReader{latestKR: time.Date(2026, 12, 15, 0, 39, 0, 0, time.UTC)}
	sink := &recordSink{}
	promoted := Target{Market: "kr", Symbol: "000660", Venue: "KRX"}
	poller := newPromotionPoller(t, reader, sink, clock, []Target{{Market: "kr", Symbol: "005930", Venue: "KRX"}}, 1, 1)
	if err := poller.SetTargets([]Target{promoted}); err != nil {
		t.Fatal(err)
	}

	first, err := poller.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if first.BackfillPages != 1 || first.BackfillCompleted != 0 || first.BackfillIncomplete != 1 || len(sink.bars) != 5 {
		t.Fatalf("first report=%+v bars=%d", first, len(sink.bars))
	}
	firstCursor := reader.krCursors[0]
	second, err := poller.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if second.BackfillPages != 1 || second.BackfillIncomplete != 1 || len(reader.krCursors) != 2 || !reader.krCursors[1].Equal(firstCursor) {
		t.Fatalf("the capped retry did not start over: report=%+v cursors=%v", second, reader.krCursors)
	}
	if len(sink.bars) != 5 {
		t.Fatalf("a capped partial walk staged output rows: %d", len(sink.bars))
	}

	poller.config.KRBackfillPageBudget = 4
	final, err := poller.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if final.BackfillPages != 4 || final.BackfillCompleted != 1 || final.BackfillIncomplete != 0 {
		t.Fatalf("final report=%+v", final)
	}
	if len(reader.krCursors) != 6 {
		t.Fatalf("cursors=%v, want one capped page twice and a four-page complete walk", reader.krCursors)
	}
	if count, earliest := uniqueMinuteCount(sink.bars); count != 40 || len(sink.bars) != 41 || earliest != time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC) {
		t.Fatalf("count=%d len=%d earliest=%s", count, len(sink.bars), earliest)
	}
}

func TestUSMidSessionTargetBackfillsWithKeybToSessionOpen(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 15, 4, 40, 30, 0, Eastern)}
	reader := &promotionPageReader{latestUS: time.Date(2026, 12, 15, 4, 39, 0, 0, Eastern)}
	sink := &recordSink{}
	initial := []Target{{Market: "us", Symbol: "MSFT", Venue: "NASD"}}
	promoted := Target{Market: "us", Symbol: "NVDA", Venue: "NASD"}
	poller := newPromotionPoller(t, reader, sink, clock, initial, 1, 4)
	if err := poller.SetTargets([]Target{promoted}); err != nil {
		t.Fatal(err)
	}
	report, err := poller.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if report.BackfillPages != 4 || report.BackfillCompleted != 1 || report.BackfillIncomplete != 0 {
		t.Fatalf("backfill report = %+v", report)
	}
	if len(reader.usKeybs) != 4 || reader.usKeybs[0] != "20261215043400" {
		t.Fatalf("US keyb cursors = %v", reader.usKeybs)
	}
	for index := 1; index < len(reader.usKeybs); index++ {
		if reader.usKeybs[index] >= reader.usKeybs[index-1] {
			t.Fatalf("keyb cursors did not walk backwards: %v", reader.usKeybs)
		}
	}
	count, earliest := uniqueMinuteCount(sink.bars)
	wantEarliest := time.Date(2026, 12, 15, 4, 0, 0, 0, Eastern).UTC()
	if count != 40 || len(sink.bars) != 40 || !earliest.Equal(wantEarliest) {
		t.Fatalf("bars count=%d len=%d earliest=%s, want forty unique minutes from 04:00 ET", count, len(sink.bars), earliest)
	}
}

func TestUSCappedBackfillStartsOverAndLaterCompletes(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 15, 4, 40, 30, 0, Eastern)}
	reader := &promotionPageReader{latestUS: time.Date(2026, 12, 15, 4, 39, 0, 0, Eastern)}
	sink := &recordSink{}
	promoted := Target{Market: "us", Symbol: "NVDA", Venue: "NASD"}
	poller := newPromotionPoller(t, reader, sink, clock, []Target{{Market: "us", Symbol: "MSFT", Venue: "NASD"}}, 1, 1)
	if err := poller.SetTargets([]Target{promoted}); err != nil {
		t.Fatal(err)
	}

	first, err := poller.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if first.BackfillPages != 1 || first.BackfillCompleted != 0 || first.BackfillIncomplete != 1 {
		t.Fatalf("first report=%+v", first)
	}
	firstKeyb := reader.usKeybs[0]
	second, err := poller.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if second.BackfillPages != 1 || second.BackfillIncomplete != 1 || len(reader.usKeybs) != 2 || reader.usKeybs[1] != firstKeyb {
		t.Fatalf("the capped retry did not start over: report=%+v keybs=%v", second, reader.usKeybs)
	}

	poller.config.USBackfillPageBudget = 4
	final, err := poller.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if final.BackfillPages != 4 || final.BackfillCompleted != 1 || final.BackfillIncomplete != 0 {
		t.Fatalf("final report=%+v", final)
	}
	if len(reader.usKeybs) != 6 {
		t.Fatalf("keybs=%v, want one capped page twice and a four-page complete walk", reader.usKeybs)
	}
	for index := 3; index < len(reader.usKeybs); index++ {
		if reader.usKeybs[index] >= reader.usKeybs[index-1] {
			t.Fatalf("the complete walk did not move backwards after restarting: %v", reader.usKeybs)
		}
	}
	if count, earliest := uniqueMinuteCount(sink.bars); count != 40 || earliest != time.Date(2026, 12, 15, 4, 0, 0, 0, Eastern).UTC() {
		t.Fatalf("count=%d earliest=%s, want forty unique minutes from 04:00 ET", count, earliest)
	}
}

func TestTargetsBackfillPayloadCanTriggerABaselineSymbol(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 15, 0, 40, 30, 0, time.UTC)}
	reader := &promotionPageReader{latestKR: time.Date(2026, 12, 15, 0, 39, 0, 0, time.UTC)}
	sink := &recordSink{}
	promoted := Target{Market: "kr", Symbol: "000660", Venue: "KRX"}
	poller := newPromotionPoller(t, reader, sink, clock, []Target{promoted}, 4, 1)
	if err := poller.SetTargetsWithSnapshot([]Target{promoted}, nil, []string{"000660"}); err != nil {
		t.Fatal(err)
	}
	report, err := poller.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if report.BackfillPages == 0 || report.BackfillCompleted != 1 {
		t.Fatalf("payload backfill did not run: %+v", report)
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
	reader := &promotionPageReader{latestKR: time.Date(2026, 12, 15, 0, 39, 0, 0, time.UTC)}
	target := Target{Market: "kr", Symbol: "005930", Venue: "KRX"}
	poller := newPromotionPoller(t, reader, &recordSink{}, clock, []Target{target}, 1, 1)
	if err := poller.SetTargetsWithSnapshot([]Target{target}, snapshot, nil); err != nil {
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

	fallbackPoller := newPromotionPoller(t, reader, &recordSink{}, clock, []Target{target}, 1, 1)
	if err := fallbackPoller.SetTargetsWithSnapshot([]Target{target}, fallback, nil); err != nil {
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

func TestALiveRereadAfterABackfillIsOfferedOnceForReceiptReplacement(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 15, 0, 40, 30, 0, time.UTC)}
	target := Target{Market: "kr", Symbol: "000660", Venue: "KRX"}
	poller := newPromotionPoller(t, &promotionPageReader{}, &recordSink{}, clock, []Target{target}, 1, 1)
	rows := krMinuteRows(target, time.Date(2026, 12, 15, 0, 30, 0, 0, time.UTC), time.Date(2026, 12, 15, 0, 30, 0, 0, time.UTC))
	frame := BarsFromFrame(rows, target.Market, target.Symbol, target.Venue, clock.now, poller.config.Calendar)
	if len(frame.Bars) != 1 {
		t.Fatalf("fixture bars = %+v", frame.Bars)
	}
	recovered := frame.Bars[0]
	recovered.Backfill = true
	live := recovered
	live.Backfill = false

	if got := poller.unemittedBars(target, []Bar{recovered}); len(got) != 1 {
		t.Fatalf("the recovered row was not offered: %+v", got)
	}
	poller.markEmitted(target, []Bar{recovered})
	if got := poller.unemittedBars(target, []Bar{live}); len(got) != 1 || !got[0].ReceiptReplacement {
		t.Fatalf("the first live reread after the backfill was not marked for receipt replacement: %+v", got)
	}
	poller.markEmitted(target, []Bar{live})
	for _, bar := range []Bar{live, recovered} {
		if got := poller.unemittedBars(target, []Bar{bar}); len(got) != 0 {
			t.Fatalf("an unchanged reread was repeated (backfill=%v): %+v", bar.Backfill, got)
		}
	}
}

func TestBackfillPagesUseTheExistingRateLimiter(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 15, 0, 40, 30, 0, time.UTC)}
	reader := &promotionPageReader{latestKR: time.Date(2026, 12, 15, 0, 39, 0, 0, time.UTC)}
	calendar, err := LoadCalendar([]byte(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	promoted := Target{Market: "kr", Symbol: "000660", Venue: "KRX"}
	poller, err := NewPoller(Config{
		Targets:              []Target{{Market: "kr", Symbol: "005930", Venue: "KRX"}},
		Reader:               reader,
		Limiter:              testLimiter(t, clock, ratebudget.Limit{Rate: 1, Burst: 2}),
		Sink:                 &recordSink{},
		Calendar:             calendar,
		Provider:             "kis",
		AccountRef:           "live",
		Clock:                clock.Now,
		Workers:              1,
		KRBackfillPageBudget: 4,
		USBackfillPageBudget: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := poller.SetTargets([]Target{promoted}); err != nil {
		t.Fatal(err)
	}
	// The bucket needs one second to refill, beyond this poll's deadline.
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	report, err := poller.Run(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if report.BackfillPages != 1 || len(reader.krCursors) != 1 || report.BackfillIncomplete != 1 {
		t.Fatalf("backfill did not stop at the rate limiter: report=%+v cursors=%v", report, reader.krCursors)
	}
	if report.Refusals[string(ratebudget.CodeRateLimited)] != 1 {
		t.Fatalf("the refused page was not counted by the existing limiter: %+v", report.Refusals)
	}
}

type retryingBackfillReads struct {
	calls         []readCall
	backfillCalls int
	failed        bool
}

func (r *retryingBackfillReads) WriteRead(_ context.Context, target Target, observedBefore time.Time, bars []Bar) error {
	if len(bars) > 10 {
		if !r.failed {
			r.failed = true
			return classed{}
		}
		r.backfillCalls++
	}
	r.calls = append(r.calls, readCall{target, observedBefore, len(bars)})
	return nil
}

func TestAFailedBackfillReadWriteRewalksWithoutRepeatingOutput(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 15, 0, 40, 30, 0, time.UTC)}
	reader := &promotionPageReader{latestKR: time.Date(2026, 12, 15, 0, 39, 0, 0, time.UTC)}
	sink := &recordSink{}
	reads := &retryingBackfillReads{}
	promoted := Target{Market: "kr", Symbol: "000660", Venue: "KRX"}
	poller := newReadsPoller(t, reader, sink, reads, clock, []Target{{Market: "kr", Symbol: "005930", Venue: "KRX"}})
	poller.config.KRBackfillPageBudget = 10
	if err := poller.SetTargets([]Target{promoted}); err != nil {
		t.Fatal(err)
	}
	first, err := poller.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if first.BackfillCompleted != 0 || first.BackfillIncomplete != 1 || len(reader.krCursors) != 4 {
		t.Fatalf("a failed backfill write was retired: report=%+v cursors=%v", first, reader.krCursors)
	}
	foundWriteError := false
	for _, targetErr := range first.Errors {
		if targetErr.Origin == "backfill" && targetErr.Class == "refused" {
			foundWriteError = true
		}
	}
	if !foundWriteError {
		t.Fatalf("backfill write failure is missing a closed error class: %+v", first.Errors)
	}
	firstRows := len(sink.bars)
	if firstRows != 41 {
		// Five live rows, thirty-five older recovered rows, and one corrected
		// cumulative-value row at the deliberate overlap minute.
		t.Fatalf("first generic rows=%d, want 41", firstRows)
	}

	second, err := poller.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if second.BackfillCompleted != 1 || reads.backfillCalls != 1 {
		t.Fatalf("the retained frame was not retried: report=%+v reads=%+v", second, reads)
	}
	if len(reader.krCursors) != 8 {
		t.Fatalf("the retry did not re-read the whole walk: cursors=%v", reader.krCursors)
	}
	if len(sink.bars) != firstRows {
		t.Fatalf("the retry repeated generic output rows: first=%d second=%d", firstRows, len(sink.bars))
	}
}

func TestOnlyLaterTargetAdditionsStartBackfill(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 15, 0, 40, 30, 0, time.UTC)}
	reader := &promotionPageReader{latestKR: time.Date(2026, 12, 15, 0, 39, 0, 0, time.UTC)}
	promoted := Target{Market: "kr", Symbol: "000660", Venue: "KRX"}

	baseline := newPromotionPoller(t, reader, &recordSink{}, clock, []Target{promoted}, 1, 1)
	if len(baseline.backfills) != 0 {
		t.Fatalf("the initial target list started a backfill: %+v", baseline.backfills)
	}
	if err := baseline.SetTargets(nil); err != nil {
		t.Fatal(err)
	}
	if err := baseline.SetTargets([]Target{promoted}); err != nil {
		t.Fatal(err)
	}
	if len(baseline.backfills) != 0 {
		t.Fatalf("a target that left and returned started a second backfill: %+v", baseline.backfills)
	}

	firstRefresh := newPromotionPoller(t, reader, &recordSink{}, clock, nil, 1, 1)
	if err := firstRefresh.SetTargets([]Target{promoted}); err != nil {
		t.Fatal(err)
	}
	if len(firstRefresh.backfills) != 0 {
		t.Fatalf("the first refreshed target list was not the baseline: %+v", firstRefresh.backfills)
	}

	added := Target{Market: "kr", Symbol: "005930", Venue: "KRX"}
	if err := firstRefresh.SetTargets([]Target{promoted, added}); err != nil {
		t.Fatal(err)
	}
	if len(firstRefresh.backfills) != 1 || firstRefresh.backfills[targetKey(added)] == nil {
		t.Fatalf("the later addition did not start exactly one backfill: %+v", firstRefresh.backfills)
	}
}

func TestAReenteringTargetKeepsItsWaitingBackfillEntry(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 15, 0, 40, 30, 0, time.UTC)}
	promoted := Target{Market: "kr", Symbol: "000660", Venue: "KRX"}
	poller := newPromotionPoller(t, &promotionPageReader{}, &recordSink{}, clock, []Target{{Market: "kr", Symbol: "005930", Venue: "KRX"}}, 1, 1)
	if err := poller.SetTargets([]Target{promoted}); err != nil {
		t.Fatal(err)
	}
	entry := poller.backfills[targetKey(promoted)]
	if entry == nil || len(poller.backfillOrder) != 1 {
		t.Fatalf("the promotion did not join the waiting list: %+v order=%v", poller.backfills, poller.backfillOrder)
	}
	if err := poller.SetTargets(nil); err != nil {
		t.Fatal(err)
	}
	if err := poller.SetTargets([]Target{promoted}); err != nil {
		t.Fatal(err)
	}
	if len(poller.backfills) != 1 || poller.backfills[targetKey(promoted)] != entry || len(poller.backfillOrder) != 1 {
		t.Fatalf("the re-entering target reset or duplicated its waiting entry: %+v order=%v", poller.backfills, poller.backfillOrder)
	}
}

func TestKRBackfillFloorUsesTheVenueFirstMinute(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 15, 1, 0, 30, 0, time.UTC)}
	poller := newPromotionPoller(t, &promotionPageReader{}, &recordSink{}, clock, nil, 1, 1)
	addedAt := clock.Now()
	for _, test := range []struct {
		venue string
		want  time.Time
	}{
		{"KRX", time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)},  // 09:00 KST
		{"NTX", time.Date(2026, 12, 14, 23, 0, 0, 0, time.UTC)}, // 08:00 KST
	} {
		floor, ok := poller.backfillFloor(Target{Market: "kr", Symbol: "000660", Venue: test.venue}, addedAt)
		if !ok || !floor.Equal(test.want) {
			t.Fatalf("%s floor=%s ok=%v, want %s", test.venue, floor, ok, test.want)
		}
	}
}

type failOnceBackfillReader struct {
	*promotionPageReader
	calls int
}

func (r *failOnceBackfillReader) FetchDomesticMinutePage(ctx context.Context, target Target, cursor time.Time, admit func(context.Context) error) FetchResult {
	r.calls++
	if r.calls == 2 {
		return FetchResult{Err: ErrTokenUnavailable}
	}
	return r.promotionPageReader.FetchDomesticMinutePage(ctx, target, cursor, admit)
}

func TestAFailedBackfillPageDiscardsThePartialWalkAndStartsOver(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 15, 0, 40, 30, 0, time.UTC)}
	reader := &failOnceBackfillReader{promotionPageReader: &promotionPageReader{latestKR: time.Date(2026, 12, 15, 0, 39, 0, 0, time.UTC)}}
	sink := &recordSink{}
	promoted := Target{Market: "kr", Symbol: "000660", Venue: "KRX"}
	poller := newPromotionPoller(t, reader, sink, clock, []Target{{Market: "kr", Symbol: "005930", Venue: "KRX"}}, 4, 1)
	if err := poller.SetTargets([]Target{promoted}); err != nil {
		t.Fatal(err)
	}
	first, err := poller.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if first.BackfillPages != 1 || first.BackfillIncomplete != 1 || len(sink.bars) != 5 {
		t.Fatalf("the failed page did not discard its partial walk: report=%+v rows=%d", first, len(sink.bars))
	}
	if len(first.Errors) != 1 || first.Errors[0].Origin != "backfill" || first.Errors[0].Class == "" {
		t.Fatalf("the failed page is missing its closed backfill error: %+v", first.Errors)
	}

	second, err := poller.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if second.BackfillCompleted != 1 || len(reader.krCursors) != 5 || !reader.krCursors[1].Equal(reader.krCursors[0]) {
		t.Fatalf("the failed walk did not start over at the first cursor: report=%+v cursors=%v", second, reader.krCursors)
	}
	if count, earliest := uniqueMinuteCount(sink.bars); count != 40 || len(sink.bars) != 41 || earliest != time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC) {
		t.Fatalf("restart coverage count=%d len=%d earliest=%s", count, len(sink.bars), earliest)
	}
}

type noMoreUSReader struct{ *promotionPageReader }

func (r *noMoreUSReader) FetchOverseasPage(ctx context.Context, target Target, keyb string, admit func(context.Context) error) FetchResult {
	result := r.promotionPageReader.FetchOverseasPage(ctx, target, keyb, admit)
	result.HasMore = false
	return result
}

func TestUSBackfillStopsWhenTheEndpointHasNoMoreHistory(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 15, 4, 40, 30, 0, Eastern)}
	reader := &noMoreUSReader{promotionPageReader: &promotionPageReader{latestUS: time.Date(2026, 12, 15, 4, 39, 0, 0, Eastern)}}
	sink := &recordSink{}
	promoted := Target{Market: "us", Symbol: "NVDA", Venue: "NASD"}
	poller := newPromotionPoller(t, reader, sink, clock, []Target{{Market: "us", Symbol: "MSFT", Venue: "NASD"}}, 1, 8)
	if err := poller.SetTargets([]Target{promoted}); err != nil {
		t.Fatal(err)
	}
	report, err := poller.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if report.BackfillPages != 1 || report.BackfillCompleted != 1 || report.BackfillIncomplete != 0 || len(reader.usKeybs) != 1 {
		t.Fatalf("no-more-history did not finish after one page: report=%+v keybs=%v", report, reader.usKeybs)
	}
	if count, earliest := uniqueMinuteCount(sink.bars); count != 15 || earliest != time.Date(2026, 12, 15, 4, 25, 0, 0, Eastern).UTC() {
		t.Fatalf("partial no-more coverage count=%d earliest=%s, want 04:25-04:39 ET", count, earliest)
	}
}

func TestMalformedBackfillPageDoesNotCommitEarlierRows(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 15, 0, 40, 30, 0, time.UTC)}
	newPromotionPoller(t, &promotionPageReader{}, &recordSink{}, clock, nil, 1, 1)
	floor := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)
	existingMinute := floor.Add(time.Minute)
	target := Target{Market: "kr", Symbol: "000660", Venue: "KRX"}
	existing := krMinuteRows(target, existingMinute, existingMinute)[0]
	state := &backfillWalk{
		floor:    floor,
		frames:   map[time.Time]FrameRow{existingMinute: existing},
		receipts: map[time.Time]time.Time{},
	}
	newer := krMinuteRows(target, floor, floor)[0]
	invalid := newer
	invalid.DateTime = "2026-13-15 09:20"
	oldest, malformed := state.addRows([]FrameRow{newer, invalid}, kst.Zone, floor.Add(2*time.Minute), floor, clock.Now())
	if !malformed || oldest.IsZero() {
		t.Fatalf("addRows malformed=%v oldest=%s", malformed, oldest)
	}
	if len(state.frames) != 1 {
		t.Fatalf("a malformed page committed its earlier rows: %+v", state.frames)
	}
	if got := *state.frames[existingMinute].Close; got != "100" {
		t.Fatalf("the stored overlap row changed to close %q", got)
	}
}

func TestSparseKRBackfillNullsTheFirstValueAfterAGap(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 15, 0, 40, 30, 0, time.UTC)}
	sink := &recordSink{}
	poller := newPromotionPoller(t, &promotionPageReader{}, sink, clock, nil, 1, 1)
	target := Target{Market: "kr", Symbol: "000660", Venue: "KRX"}
	floor := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)
	rows := append(krMinuteRows(target, floor, floor.Add(time.Minute)), krMinuteRows(target, floor.Add(3*time.Minute), floor.Add(3*time.Minute))...)
	state := &backfillWalk{
		frames:         make(map[time.Time]FrameRow, len(rows)),
		receipts:       make(map[time.Time]time.Time, len(rows)),
		observedBefore: clock.Now(),
	}
	for _, row := range rows {
		at, ok := parseBarLabel(row.DateTime, kst.Zone)
		if !ok {
			t.Fatalf("bad fixture minute %q", row.DateTime)
		}
		state.frames[at] = row
		state.receipts[at] = clock.Now()
	}
	report := &Report{}
	if _, err := poller.offerBackfill(context.Background(), target, state, report); err != nil {
		t.Fatal(err)
	}
	values := make(map[time.Time]*string, len(sink.bars))
	for _, bar := range sink.bars {
		if bar.Backfill {
			values[bar.TimeUTC] = bar.Value
		}
	}
	if values[floor.Add(3*time.Minute)] != nil {
		got := "<nil>"
		if values[floor.Add(3*time.Minute)] != nil {
			got = *values[floor.Add(3*time.Minute)]
		}
		t.Fatalf("the first bar after the missing minute kept value %q", got)
	}
	if values[floor.Add(time.Minute)] == nil || *values[floor.Add(time.Minute)] != "10" {
		t.Fatalf("a contiguous minute lost its differenced value: %+v", values)
	}
}

func TestBackfillBarsKeepTheirPageReceipts(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 15, 0, 40, 30, 0, time.UTC)}
	sink := &recordSink{}
	poller := newPromotionPoller(t, &promotionPageReader{}, sink, clock, nil, 1, 1)
	target := Target{Market: "kr", Symbol: "000660", Venue: "KRX"}
	floor := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)
	rows := krMinuteRows(target, floor, floor.Add(time.Minute))
	firstReceipt := clock.Now().Add(-10 * time.Minute)
	secondReceipt := clock.Now().Add(-5 * time.Minute)
	state := &backfillWalk{
		frames:         make(map[time.Time]FrameRow, len(rows)),
		receipts:       map[time.Time]time.Time{floor: firstReceipt, floor.Add(time.Minute): secondReceipt},
		observedBefore: clock.Now(),
	}
	for _, row := range rows {
		at, _ := parseBarLabel(row.DateTime, kst.Zone)
		state.frames[at] = row
	}
	report := &Report{}
	if _, err := poller.offerBackfill(context.Background(), target, state, report); err != nil {
		t.Fatal(err)
	}
	got := make(map[time.Time]time.Time, len(sink.bars))
	for _, bar := range sink.bars {
		if bar.Backfill {
			got[bar.TimeUTC] = bar.ReceivedAt
		}
	}
	if !got[floor].Equal(firstReceipt) || !got[floor.Add(time.Minute)].Equal(secondReceipt) {
		t.Fatalf("page receipts = %+v, want %s and %s", got, firstReceipt, secondReceipt)
	}
}

type durableGateSink struct {
	mu           sync.Mutex
	bars         []Bar
	acknowledged bool
}

func (s *durableGateSink) Write(_ context.Context, bar Bar) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.bars = append(s.bars, bar)
	return nil
}

func (s *durableGateSink) DeliveryAcknowledged(Bar) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.acknowledged
}

func (s *durableGateSink) acknowledge() {
	s.mu.Lock()
	s.acknowledged = true
	s.mu.Unlock()
}

func TestUSBackfillCompletionWaitsForDurableDelivery(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 15, 4, 40, 30, 0, Eastern)}
	reader := &promotionPageReader{latestUS: time.Date(2026, 12, 15, 4, 39, 0, 0, Eastern)}
	sink := &durableGateSink{}
	promoted := Target{Market: "us", Symbol: "NVDA", Venue: "NASD"}
	poller := newPromotionPoller(t, reader, sink, clock, []Target{{Market: "us", Symbol: "MSFT", Venue: "NASD"}}, 1, 4)
	if err := poller.SetTargets([]Target{promoted}); err != nil {
		t.Fatal(err)
	}
	first, err := poller.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if first.BackfillCompleted != 0 || first.BackfillIncomplete != 1 {
		t.Fatalf("undelivered recovery completed: %+v", first)
	}
	beforePages := len(reader.usKeybs)
	sink.acknowledge()
	second, err := poller.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(reader.usKeybs) == beforePages {
		t.Fatal("the acknowledged recovery completed without re-reading its failed walk")
	}
	if second.BackfillCompleted != 1 || second.BackfillIncomplete != 0 {
		t.Fatalf("acknowledged recovery did not complete: %+v", second)
	}
}

type flushCountingGateSink struct {
	mu           sync.Mutex
	bars         []Bar
	acknowledged bool
	flushes      int
}

func (s *flushCountingGateSink) Write(_ context.Context, bar Bar) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.bars = append(s.bars, bar)
	return nil
}

func (s *flushCountingGateSink) Flush() error {
	s.mu.Lock()
	s.flushes++
	s.mu.Unlock()
	return nil
}

func (s *flushCountingGateSink) DeliveryAcknowledged(Bar) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.acknowledged
}

func (s *flushCountingGateSink) flushCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.flushes
}

func countBackfillBars(bars []Bar) int {
	count := 0
	for _, bar := range bars {
		if bar.Backfill {
			count++
		}
	}
	return count
}

func TestFinishedBackfillsFlushTheSinkOncePerPoll(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 15, 4, 40, 30, 0, Eastern)}
	reader := &promotionPageReader{latestUS: time.Date(2026, 12, 15, 4, 39, 0, 0, Eastern)}
	sink := &flushCountingGateSink{}
	promoted := []Target{
		{Market: "us", Symbol: "NVDA", Venue: "NASD"},
		{Market: "us", Symbol: "AMD", Venue: "NASD"},
	}
	poller := newPromotionPoller(t, reader, sink, clock, []Target{{Market: "us", Symbol: "MSFT", Venue: "NASD"}}, 1, 4)
	if err := poller.SetTargets(promoted); err != nil {
		t.Fatal(err)
	}
	first, err := poller.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if first.BackfillIncomplete != 2 || first.BackfillCompleted != 0 {
		t.Fatalf("the gated recoveries did not stay open: %+v", first)
	}
	if got := sink.flushCount(); got != 1 {
		t.Fatalf("two finished recoveries caused %d flushes in one poll, want one pass-level flush", got)
	}
	if _, err := poller.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := sink.flushCount(); got != 2 {
		t.Fatalf("two already-staged recoveries caused %d total flushes after two polls, want one per poll", got)
	}
}

func TestUndeliveredBackfillReoffersOutputWithoutRepeatingOrdinaryRows(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 15, 4, 40, 30, 0, Eastern)}
	reader := &promotionPageReader{latestUS: time.Date(2026, 12, 15, 4, 39, 0, 0, Eastern)}
	gate := &durableGateSink{}
	var shadow bytes.Buffer
	jsonl := NewJSONLSink(&shadow)
	sink := MultiSink{gate, jsonl}
	promoted := Target{Market: "us", Symbol: "NVDA", Venue: "NASD"}
	poller := newPromotionPoller(t, reader, sink, clock, []Target{{Market: "us", Symbol: "MSFT", Venue: "NASD"}}, 1, 4)
	if err := poller.SetTargets([]Target{promoted}); err != nil {
		t.Fatal(err)
	}
	if _, err := poller.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	initial := countBackfillBars(gate.bars)
	if initial == 0 {
		t.Fatal("the initial recovery produced no backfill rows")
	}
	beforePages := len(reader.usKeybs)
	shadowBefore := shadow.Len()

	if _, err := poller.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(reader.usKeybs) == beforePages {
		t.Fatal("an undelivered recovery did not re-read KIS on the next poll")
	}
	if got := countBackfillBars(gate.bars); got <= initial {
		t.Fatalf("an undelivered recovery did not re-offer its output: before=%d after=%d", initial, got)
	}
	if got := shadow.Len(); got != shadowBefore {
		t.Fatalf("the delivery re-offer repeated ordinary shadow bytes: before=%d after=%d", shadowBefore, got)
	}
}

func TestKRBackfillStopsWhenTheRewalkReachesAnotherTradingDate(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 14, 0, 40, 30, 0, time.UTC)}
	reader := &promotionPageReader{latestKR: time.Date(2026, 12, 14, 0, 39, 0, 0, time.UTC)}
	sink := &durableGateSink{}
	promoted := Target{Market: "kr", Symbol: "000660", Venue: "KRX"}
	poller := newPromotionPoller(t, reader, sink, clock, []Target{{Market: "kr", Symbol: "005930", Venue: "KRX"}}, 4, 1)
	if err := poller.SetTargets([]Target{promoted}); err != nil {
		t.Fatal(err)
	}
	if _, err := poller.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	before := len(reader.krCursors)
	if before == 0 {
		t.Fatal("the initial walk read no cursor pages")
	}

	clock.advance(24 * time.Hour)
	reader.latestKR = reader.latestKR.Add(24 * time.Hour)
	report, err := poller.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(reader.krCursors) != before {
		t.Fatalf("a next-day retry read Tuesday instead of abandoning Monday's recovery: before=%d after=%d", before, len(reader.krCursors))
	}
	if report.BackfillIncomplete != 0 || report.BackfillCompleted != 0 {
		t.Fatalf("an out-of-scope previous-session recovery remains counted: %+v", report)
	}
}

func TestACappedBackfillStartsOverFromTheFirstPageOnItsNextTurn(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 15, 0, 40, 30, 0, time.UTC)}
	reader := &promotionPageReader{latestKR: time.Date(2026, 12, 15, 0, 39, 0, 0, time.UTC)}
	promoted := Target{Market: "kr", Symbol: "000660", Venue: "KRX"}
	poller := newPromotionPoller(t, reader, &recordSink{}, clock, []Target{{Market: "kr", Symbol: "005930", Venue: "KRX"}}, 1, 1)
	if err := poller.SetTargets([]Target{promoted}); err != nil {
		t.Fatal(err)
	}
	if _, err := poller.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(reader.krCursors) != 1 {
		t.Fatalf("the capped first walk read %d pages, want one", len(reader.krCursors))
	}
	first := reader.krCursors[0]
	if _, err := poller.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(reader.krCursors) != 2 || !reader.krCursors[1].Equal(first) {
		t.Fatalf("the retry did not start over at the first cursor: cursors=%v, first=%s", reader.krCursors, first)
	}
}

type correctingOverlapReader struct {
	*promotionPageReader
	calls int
}

func (r *correctingOverlapReader) FetchDomesticMinutePage(ctx context.Context, target Target, cursor time.Time, admit func(context.Context) error) FetchResult {
	r.calls++
	result := r.promotionPageReader.FetchDomesticMinutePage(ctx, target, cursor, admit)
	if r.calls != 2 {
		return result
	}
	closeValue := "200"
	label := cursor.In(kst.Zone).Format("2006-01-02 15:04")
	for index := range result.Rows {
		if result.Rows[index].DateTime == label {
			result.Rows[index].Close = &closeValue
		}
	}
	return result
}

func TestBackfillOverlapUsesTheLaterPageValue(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 15, 0, 40, 30, 0, time.UTC)}
	reader := &correctingOverlapReader{promotionPageReader: &promotionPageReader{latestKR: time.Date(2026, 12, 15, 0, 39, 0, 0, time.UTC)}}
	sink := &recordSink{}
	promoted := Target{Market: "kr", Symbol: "000660", Venue: "KRX"}
	poller := newPromotionPoller(t, reader, sink, clock, []Target{{Market: "kr", Symbol: "005930", Venue: "KRX"}}, 4, 1)
	if err := poller.SetTargets([]Target{promoted}); err != nil {
		t.Fatal(err)
	}
	report, err := poller.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if report.BackfillCompleted != 1 || report.BackfillIncomplete != 0 {
		t.Fatalf("a corrected overlap minute stopped the walk: %+v", report)
	}
	overlap := time.Date(2026, 12, 15, 0, 26, 0, 0, time.UTC)
	for _, bar := range sink.bars {
		if bar.Backfill && bar.TimeUTC.Equal(overlap) {
			if bar.Close != "200" {
				t.Fatalf("the overlap close = %q, want the later page correction 200", bar.Close)
			}
			return
		}
	}
	t.Fatalf("the overlap minute %s is missing from %+v", overlap, sink.bars)
}

func TestBackfillWalkCapsAndFailureRotation(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 15, 0, 40, 30, 0, time.UTC)}
	reader := &promotionPageReader{
		latestKR: time.Date(2026, 12, 15, 0, 39, 0, 0, time.UTC),
		latestUS: time.Date(2026, 12, 15, 4, 39, 0, 0, Eastern),
	}
	targets := []Target{
		{Market: "kr", Symbol: "000660", Venue: "KRX"},
		{Market: "kr", Symbol: "000020", Venue: "KRX"},
		{Market: "us", Symbol: "NVDA", Venue: "NASD"},
		{Market: "us", Symbol: "AMD", Venue: "NASD"},
		{Market: "us", Symbol: "AAPL", Venue: "NASD"},
	}
	poller := newPromotionPoller(t, reader, &recordSink{}, clock, targets, 1, 1)
	symbols := []string{"000660", "000020", "NVDA", "AMD", "AAPL"}
	if err := poller.SetTargetsWithSnapshot(targets, nil, symbols); err != nil {
		t.Fatal(err)
	}
	if _, err := poller.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(reader.krOrder) != 1 || reader.krOrder[0] != "000660" {
		t.Fatalf("the first poll did not cap KR walks at the first waiting symbol: %v", reader.krOrder)
	}
	if len(reader.usOrder) != 2 || reader.usOrder[0] != "NVDA" || reader.usOrder[1] != "AMD" {
		t.Fatalf("the first poll did not cap US walks at the first two waiting symbols: %v", reader.usOrder)
	}
	if _, err := poller.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(reader.krOrder) < 2 || reader.krOrder[1] != "000020" {
		t.Fatalf("a failed KR walk did not move behind the next waiting symbol: %v", reader.krOrder)
	}
	if len(reader.usOrder) < 4 || reader.usOrder[2] != "AAPL" || reader.usOrder[3] != "NVDA" {
		t.Fatalf("failed US walks did not rotate behind the uncalled symbol: %v", reader.usOrder)
	}
}

func TestBackfillExpiresBeforeAnExplicitRequeueOnANewDate(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 14, 0, 40, 30, 0, time.UTC)}
	reader := &promotionPageReader{latestKR: time.Date(2026, 12, 14, 0, 39, 0, 0, time.UTC)}
	promoted := Target{Market: "kr", Symbol: "000660", Venue: "KRX"}
	poller := newPromotionPoller(t, reader, &recordSink{}, clock, []Target{{Market: "kr", Symbol: "005930", Venue: "KRX"}}, 1, 1)
	if err := poller.SetTargetsWithSnapshot([]Target{promoted}, nil, []string{"000660"}); err != nil {
		t.Fatal(err)
	}
	if _, err := poller.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := poller.SetTargets(nil); err != nil {
		t.Fatal(err)
	}
	before := len(reader.krCursors)

	clock.advance(24 * time.Hour)
	reader.latestKR = reader.latestKR.Add(24 * time.Hour)
	if err := poller.SetTargetsWithSnapshot([]Target{promoted}, nil, []string{"000660"}); err != nil {
		t.Fatal(err)
	}
	if _, err := poller.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(reader.krCursors) == before {
		t.Fatal("the explicit Tuesday request was swallowed by the expired Monday entry")
	}
	want := time.Date(2026, 12, 15, 0, 35, 0, 0, time.UTC)
	if !reader.krCursors[before].Equal(want) {
		t.Fatalf("the Tuesday requeue cursor = %s, want %s", reader.krCursors[before], want)
	}
}

func TestUSBackfillExpiresAtTheSessionRollover(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 15, 19, 30, 30, 0, Eastern)}
	reader := &promotionPageReader{latestUS: time.Date(2026, 12, 15, 19, 29, 0, 0, Eastern)}
	promoted := Target{Market: "us", Symbol: "NVDA", Venue: "NASD"}
	poller := newPromotionPoller(t, reader, &recordSink{}, clock, []Target{{Market: "us", Symbol: "MSFT", Venue: "NASD"}}, 1, 1)
	if err := poller.SetTargets([]Target{promoted}); err != nil {
		t.Fatal(err)
	}
	if _, err := poller.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	before := len(reader.usKeybs)
	clock.advance(30 * time.Minute)
	reader.latestUS = reader.latestUS.Add(30 * time.Minute)
	report, err := poller.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(reader.usKeybs) != before || report.BackfillIncomplete != 0 || report.BackfillCompleted != 0 {
		t.Fatalf("the prior session survived the 20:00 ET rollover: pages=%v report=%+v", reader.usKeybs, report)
	}
}

func TestBackfillWaitingEntriesExpireWhenTheTargetListIsEmpty(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 14, 0, 40, 30, 0, time.UTC)}
	reader := &promotionPageReader{latestKR: time.Date(2026, 12, 14, 0, 39, 0, 0, time.UTC)}
	promoted := Target{Market: "kr", Symbol: "000660", Venue: "KRX"}
	poller := newPromotionPoller(t, reader, &recordSink{}, clock, []Target{{Market: "kr", Symbol: "005930", Venue: "KRX"}}, 1, 1)
	if err := poller.SetTargets([]Target{promoted}); err != nil {
		t.Fatal(err)
	}
	if _, err := poller.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := poller.SetTargets(nil); err != nil {
		t.Fatal(err)
	}
	before := len(reader.krCursors)
	clock.advance(24 * time.Hour)
	report, err := poller.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(reader.krCursors) != before || report.BackfillIncomplete != 0 || len(poller.backfills) != 0 {
		t.Fatalf("an empty target list kept the expired waiting entry: pages=%v report=%+v waiting=%+v", reader.krCursors, report, poller.backfills)
	}
}

func TestBackfillWaitsForSlotsWithoutRestartingTheWalk(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 15, 1, 40, 30, 0, time.UTC)}
	reader := &promotionPageReader{latestKR: clock.Now().Truncate(time.Minute).Add(-time.Minute)}
	target := Target{Market: "kr", Symbol: "000660", Venue: "KRX"}
	poller := newPromotionPoller(t, reader, &recordSink{}, clock, []Target{target}, 26, 1)
	poller.config.Limiter = testLimiter(t, clock, ratebudget.Limit{Rate: 5, Burst: 5})
	poller.config.Sleep = func(_ context.Context, wait time.Duration) error {
		clock.advance(wait)
		return nil
	}
	if err := poller.SetTargetsWithSnapshot([]Target{target}, nil, []string{target.Symbol}); err != nil {
		t.Fatal(err)
	}

	report, err := poller.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if report.BackfillPages != 11 || report.BackfillCompleted != 1 || report.BackfillIncomplete != 0 || len(report.Errors) != 0 {
		t.Fatalf("backfill did not finish through the burst limit: %+v, cursors=%v", report, reader.krCursors)
	}
	if report.Refusals[string(ratebudget.CodeRateLimited)] == 0 {
		t.Fatal("the walk did not exercise a slot refusal")
	}
	for i := 1; i < len(reader.krCursors); i++ {
		if reader.krCursors[i-1].Sub(reader.krCursors[i]) != 9*time.Minute {
			t.Fatalf("the walk did not continue from the same cursor: %v", reader.krCursors)
		}
	}
}

func TestUSLivePageAtFloorCompletesRecoveryWithoutPageReads(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 15, 4, 5, 30, 0, Eastern)}
	reader := &promotionPageReader{latestUS: clock.Now().Truncate(time.Minute).Add(-time.Minute)}
	sink := &durableGateSink{}
	target := Target{Market: "us", Symbol: "NVDA", Venue: "NASD"}
	poller := newPromotionPoller(t, reader, sink, clock, []Target{target}, 1, 4)
	if err := poller.SetTargetsWithSnapshot([]Target{target}, nil, []string{target.Symbol}); err != nil {
		t.Fatal(err)
	}

	first, err := poller.Run(context.Background())
	if err != nil || first.BackfillCompleted != 0 || first.BackfillIncomplete != 1 {
		t.Fatalf("recovery completed without acknowledgement: %+v, err=%v", first, err)
	}
	sink.acknowledge()
	second, err := poller.Run(context.Background())
	if err != nil || second.BackfillPages != 0 || second.BackfillCompleted != 1 || second.BackfillIncomplete != 0 || len(reader.usKeybs) != 0 {
		t.Fatalf("live floor coverage did not complete recovery: %+v, err=%v, cursors=%v", second, err, reader.usKeybs)
	}
}

func TestWaitingBackfillsUseCurrentTargetAndVenuePlan(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 15, 0, 40, 30, 0, time.UTC)}
	reader := &promotionPageReader{latestKR: clock.Now().Truncate(time.Minute).Add(-time.Minute)}
	lostVenue := Target{Market: "kr", Symbol: "000660", Venue: "NTX"}
	stillEligible := Target{Market: "kr", Symbol: "000660", Venue: "KRX"}
	removed := Target{Market: "kr", Symbol: "005930", Venue: "KRX"}
	poller := newPromotionPoller(t, reader, &recordSink{}, clock, nil, 26, 1)
	if err := poller.SetTargetsWithSnapshot([]Target{lostVenue, removed, stillEligible}, nil, []string{lostVenue.Symbol, removed.Symbol}); err != nil {
		t.Fatal(err)
	}
	if err := poller.SetTargets([]Target{stillEligible}); err != nil {
		t.Fatal(err)
	}

	report, err := poller.Run(context.Background())
	if err != nil || report.BackfillCompleted != 1 || report.BackfillIncomplete != 0 || len(reader.krCursors) != 4 {
		t.Fatalf("only KRX should use the recovery slot: %+v, err=%v, cursors=%v", report, err, reader.krCursors)
	}
	if reader.krCursors[0].In(kst.Zone).Format("15:04") != "09:35" {
		t.Fatalf("the recovery did not use the current KRX live seed: %v", reader.krCursors)
	}
}

func TestExplicitBackfillCompletesAtMostOncePerTargetSession(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 12, 14, 0, 40, 30, 0, time.UTC)}
	reader := &promotionPageReader{latestKR: clock.Now().Truncate(time.Minute).Add(-time.Minute)}
	target := Target{Market: "kr", Symbol: "000660", Venue: "KRX"}
	poller := newPromotionPoller(t, reader, &recordSink{}, clock, []Target{target}, 26, 1)

	refreshAndRun := func() Report {
		t.Helper()
		if err := poller.SetTargetsWithSnapshot([]Target{target}, nil, []string{target.Symbol}); err != nil {
			t.Fatal(err)
		}
		report, err := poller.Run(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		return report
	}
	if report := refreshAndRun(); report.BackfillCompleted != 1 || report.BackfillPages == 0 {
		t.Fatalf("the initial explicit request did not complete: %+v", report)
	}
	if report := refreshAndRun(); report.BackfillCompleted != 0 || report.BackfillPages != 0 || report.BackfillIncomplete != 0 {
		t.Errorf("the same request repeated within one session: %+v", report)
	}
	clock.advance(24 * time.Hour)
	reader.latestKR = reader.latestKR.Add(24 * time.Hour)
	if report := refreshAndRun(); report.BackfillCompleted != 1 || report.BackfillPages == 0 {
		t.Fatalf("the explicit request did not run in the new session: %+v", report)
	}
}
