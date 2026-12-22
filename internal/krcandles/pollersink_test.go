package krcandles

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/ratebudget"
)

type closingTestClock struct{ now time.Time }

func (c *closingTestClock) Now() time.Time { return c.now }

type closingTestReader struct {
	live []marketminute.FrameRow
	rows []marketminute.FrameRow
	// closingCalls counts every closing page fetch that starts, admitted or not.
	closingCalls int
}

func (r *closingTestReader) Fetch(context.Context, marketminute.Target) marketminute.FetchResult {
	return marketminute.FetchResult{Rows: r.live}
}

func (r *closingTestReader) FetchDomesticMinutePage(_ context.Context, _ marketminute.Target, _ time.Time, admit func(context.Context) error) marketminute.FetchResult {
	r.closingCalls++
	if err := admit(context.Background()); err != nil {
		return marketminute.FetchResult{Err: err}
	}
	return marketminute.FetchResult{Rows: r.rows}
}

type closingTestWriter struct {
	refuse int
	writes int
}

func (w *closingTestWriter) WriteRead(_ context.Context, read Read, _ string) (Result, error) {
	w.writes++
	if w.refuse > 0 {
		w.refuse--
		return Result{Unstored: []time.Time{read.Bars[0].TimeUTC}}, nil
	}
	return Result{Inserted: len(read.Bars)}, nil
}

func closingPollerWithSink(t *testing.T, now *closingTestClock, reader *closingTestReader, sink *PollerSink) *marketminute.Poller {
	t.Helper()
	calendar, err := marketminute.LoadCalendar([]byte(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	domestic, _ := marketminute.Endpoint(VenueKRX)
	limiter, err := ratebudget.New(ratebudget.Config{Providers: []ratebudget.Provider{{Name: "kis", AccountRef: "live", Limit: ratebudget.Limit{Rate: 1000, Burst: 100}, Endpoints: []ratebudget.Endpoint{{Name: domestic, Limit: ratebudget.Limit{Rate: 1000, Burst: 100}}}}}, ResearchShare: 1, Clock: now})
	if err != nil {
		t.Fatal(err)
	}
	poller, err := marketminute.NewPoller(marketminute.Config{Targets: []marketminute.Target{krxTarget}, Reader: reader, Limiter: limiter, Reads: sink, Calendar: calendar, Provider: "kis", AccountRef: "live", Clock: now.Now, Workers: 1, Sleep: func(context.Context, time.Duration) error { return nil }})
	if err != nil {
		t.Fatal(err)
	}
	return poller
}

func closingTestRows() []marketminute.FrameRow {
	return []marketminute.FrameRow{{DateTime: "2026-12-22 15:30", Open: new("100"), High: new("101"), Low: new("99"), Close: new("100"), Volume: new("5"), Value: new("500")}}
}

func closingTestTime(t *testing.T, hour, minute int) time.Time {
	t.Helper()
	return time.Date(2026, 12, 22, hour, minute, 0, 0, kst.Zone).UTC()
}

func TestPollerRetriesClosingBarRefusedByWriter(t *testing.T) {
	clock := &closingTestClock{now: closingTestTime(t, 16, 5)}
	reader := &closingTestReader{rows: closingTestRows()}
	writer := &closingTestWriter{refuse: 1}
	sink := NewPollerSink(writer)
	poller := closingPollerWithSink(t, clock, reader, sink)

	first, err := poller.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if first.Closing == nil || first.Closing.Reads != 1 || first.Closing.Refused != 1 || first.Closing.Revised != 0 || writer.writes != 1 || reader.closingCalls != 1 {
		t.Fatalf("16:05 report %+v writes %d reads %d, want one closing read, refused 1 and revised 0", first.Closing, writer.writes, reader.closingCalls)
	}
	clock.now = closingTestTime(t, 16, 10)
	second, err := poller.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if second.Closing == nil || second.Closing.Reads != 1 || second.Closing.Refused != 0 || second.Closing.Revised != 1 || writer.writes != 2 || reader.closingCalls != 2 {
		t.Fatalf("16:10 report %+v writes %d reads %d, want one closing read and revised 1 after retry", second.Closing, writer.writes, reader.closingCalls)
	}
	clock.now = closingTestTime(t, 16, 15)
	third, err := poller.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if third.Closing == nil || third.Closing.Reads != 0 || writer.writes != 2 || reader.closingCalls != 2 {
		t.Fatalf("16:15 report %+v writes %d reads %d, want no closing read after success", third.Closing, writer.writes, reader.closingCalls)
	}
	clock.now = closingTestTime(t, 16, 30)
	windowEnd, err := poller.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if windowEnd.Closing == nil || windowEnd.Closing.Reads != 0 || windowEnd.Closing.StillEmpty != 0 || windowEnd.Closing.RefusedAtClose != 0 || reader.closingCalls != 2 {
		t.Fatalf("16:30 report %+v reads %d, want no closing read at or after 16:30 and nothing counted", windowEnd.Closing, reader.closingCalls)
	}
}

func TestPollerCountsLastRefusedClosingBarAtWindowEnd(t *testing.T) {
	clock := &closingTestClock{now: closingTestTime(t, 16, 5)}
	reader := &closingTestReader{rows: closingTestRows()}
	writer := &closingTestWriter{refuse: 10}
	sink := NewPollerSink(writer)
	poller := closingPollerWithSink(t, clock, reader, sink)
	for _, minute := range []int{5, 10, 15, 20, 25} {
		clock.now = closingTestTime(t, 16, minute)
		if _, err := poller.Run(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	clock.now = closingTestTime(t, 16, 30)
	report, err := poller.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if report.Closing == nil || report.Closing.RefusedAtClose != 1 || report.Closing.StillEmpty != 0 || writer.writes != 5 {
		t.Fatalf("16:30 report %+v writes %d, want refused_at_close 1, still_empty 0, no late read", report.Closing, writer.writes)
	}
}

func TestWriteClosingReadReportsGuardAndTableRefusals(t *testing.T) {
	ctx := context.Background()
	invalidBar := bar(t, VenueKRX, "2026-11-30 15:30:00", marketminute.SegmentKRXRegular, "1")
	invalidBar.Volume = "invalid"
	guardSink := NewPollerSink(DryWriter{})
	wasRefused, err := guardSink.WriteClosingRead(ctx, krxTarget, invalidBar.TimeUTC.Add(time.Hour), invalidBar)
	if err != nil || !wasRefused {
		t.Fatalf("guard refusal = %v, %v; want true, nil", wasRefused, err)
	}

	for _, code := range []string{"22003", "23514"} {
		t.Run(code, func(t *testing.T) {
			db := newScriptDB()
			valid := barForClosing(t)
			db.fail[valid.TimeUTC] = refused(code)
			writer, err := NewPGWriter(db, calendar(t), nil)
			if err != nil {
				t.Fatal(err)
			}
			sink := NewPollerSink(writer)
			wasRefused, err := sink.WriteClosingRead(ctx, krxTarget, valid.TimeUTC.Add(time.Hour), valid)
			if err != nil || !wasRefused {
				t.Fatalf("table refusal = %v, %v; want true, nil", wasRefused, err)
			}
		})
	}
}

func barForClosing(t *testing.T) marketminute.Bar {
	t.Helper()
	return bar(t, VenueKRX, "2026-11-30 15:30:00", marketminute.SegmentKRXRegular, "1")
}

type captureWriter struct {
	attempts []Read
	reads    []Read
	batches  []string
	err      error
}

func (c *captureWriter) WriteRead(_ context.Context, read Read, batch string) (Result, error) {
	c.attempts = append(c.attempts, read)
	if c.err != nil {
		return Result{}, c.err
	}
	c.reads = append(c.reads, read)
	c.batches = append(c.batches, batch)
	return Result{Inserted: len(read.Bars)}, nil
}

func TestPollerSinkBatchesAndRevisesKRXOnly(t *testing.T) {
	w := &captureWriter{}
	sink := NewPollerSink(w)
	batch := sink.StartBatch(time.Date(2026, 11, 30, 1, 0, 0, 0, time.UTC))
	krx := bar(t, VenueKRX, "2026-11-30 10:00:00", marketminute.SegmentKRXRegular, "1")
	ntx := bar(t, VenueNTX, "2026-11-30 10:00:00", marketminute.SegmentNXTOverlap, "1")
	ctx := context.Background()
	if err := sink.WriteRead(ctx, marketminute.Target{Market: "kr", Symbol: "005930", Venue: VenueKRX}, krx.TimeUTC, []marketminute.Bar{krx}); err != nil {
		t.Fatal(err)
	}
	if err := sink.WriteRead(ctx, marketminute.Target{Market: "kr", Symbol: "005930", Venue: VenueNTX}, ntx.TimeUTC, []marketminute.Bar{ntx}); err != nil {
		t.Fatal(err)
	}
	if !w.reads[0].Revise || w.reads[1].Revise {
		t.Fatalf("revise flags %v %v", w.reads[0].Revise, w.reads[1].Revise)
	}
	if w.batches[0] != batch || w.batches[1] != batch {
		t.Fatalf("batches %v, want %s", w.batches, batch)
	}
	if sink.Result().Inserted != 2 {
		t.Fatalf("result %+v", sink.Result())
	}
	err := sink.WriteRead(ctx, marketminute.Target{Market: "us", Symbol: "NVDA", Venue: "NASD"}, krx.TimeUTC, []marketminute.Bar{krx})
	var c interface{ Class() string }
	if !errors.As(err, &c) || c.Class() != ClassRefused || len(w.reads) != 2 {
		t.Fatalf("US target must be refused before the writer: %v", err)
	}
	w.err = errors.New("db")
	unwritten := krx
	unwritten.TimeUTC = unwritten.TimeUTC.Add(time.Minute)
	err = sink.WriteRead(ctx, marketminute.Target{Market: "kr", Symbol: "005930", Venue: VenueKRX}, unwritten.TimeUTC, []marketminute.Bar{unwritten})
	if !errors.As(err, &c) || c.Class() != ClassWriteFailed {
		t.Fatalf("class %v", err)
	}
}

func TestPollerSinkWithoutStartBatchKeepsCounters(t *testing.T) {
	w := &captureWriter{}
	sink := NewPollerSink(w)
	krx := bar(t, VenueKRX, "2026-11-30 10:00:00", marketminute.SegmentKRXRegular, "1")
	target := marketminute.Target{Market: "kr", Symbol: "005930", Venue: VenueKRX}
	second := krx
	second.TimeUTC = second.TimeUTC.Add(time.Minute)
	for _, bar := range []marketminute.Bar{krx, second} {
		if err := sink.WriteRead(context.Background(), target, bar.TimeUTC, []marketminute.Bar{bar}); err != nil {
			t.Fatal(err)
		}
	}
	if sink.Result().Inserted != 2 || w.batches[0] == "" || w.batches[0] != w.batches[1] {
		t.Fatalf("result %+v batches %v", sink.Result(), w.batches)
	}
}

func TestPollerSinkSuppressesRepeatedRowsAndRetriesFailedWrites(t *testing.T) {
	w := &captureWriter{}
	sink := NewPollerSink(w)
	first := bar(t, VenueKRX, "2026-11-30 10:00:00", marketminute.SegmentKRXRegular, "1")
	target := marketminute.Target{Market: "kr", Symbol: "005930", Venue: VenueKRX}
	for range 2 {
		if err := sink.WriteRead(context.Background(), target, first.TimeUTC, []marketminute.Bar{first}); err != nil {
			t.Fatal(err)
		}
	}
	if len(w.reads) != 1 || len(w.reads[0].Bars) != 1 || sink.Result().Inserted != 1 {
		t.Fatalf("an unchanged re-read reached the writer: reads=%d result=%+v", len(w.reads), sink.Result())
	}

	changed := first
	changed.Close = "101"
	if err := sink.WriteRead(context.Background(), target, first.TimeUTC, []marketminute.Bar{changed}); err != nil {
		t.Fatal(err)
	}
	if len(w.reads) != 2 || len(w.reads[1].Bars) != 1 || w.reads[1].Bars[0].Close != "101" {
		t.Fatalf("a changed value was not written once: %+v", w.reads)
	}

	failingWriter := &captureWriter{err: errors.New("db")}
	failingSink := NewPollerSink(failingWriter)
	failed := bar(t, VenueKRX, "2026-11-30 10:00:00", marketminute.SegmentKRXRegular, "1")
	if err := failingSink.WriteRead(context.Background(), target, failed.TimeUTC, []marketminute.Bar{failed}); err == nil {
		t.Fatal("the first write must fail")
	}
	failingWriter.err = nil
	if err := failingSink.WriteRead(context.Background(), target, failed.TimeUTC, []marketminute.Bar{failed}); err != nil {
		t.Fatal(err)
	}
	if len(failingWriter.attempts) != 2 || len(failingWriter.reads) != 1 || len(failingWriter.reads[0].Bars) != 1 {
		t.Fatalf("the re-read did not retry the failed write: attempts=%+v reads=%+v", failingWriter.attempts, failingWriter.reads)
	}
}

func TestPollerSinkWritesAReturnToAnEarlierValueOnce(t *testing.T) {
	w := &captureWriter{}
	sink := NewPollerSink(w)
	first := bar(t, VenueKRX, "2026-11-30 10:00:00", marketminute.SegmentKRXRegular, "1")
	changed := first
	changed.Close = "101"
	target := marketminute.Target{Market: "kr", Symbol: "005930", Venue: VenueKRX}
	for _, write := range []marketminute.Bar{first, first, changed, first, first} {
		if err := sink.WriteRead(context.Background(), target, first.TimeUTC, []marketminute.Bar{write}); err != nil {
			t.Fatal(err)
		}
	}
	if len(w.reads) != 3 {
		t.Fatalf("A -> unchanged A -> B -> A reached the writer %d times, want 3", len(w.reads))
	}
	if w.reads[2].Bars[0].Close != "100.5" {
		t.Fatalf("the third written correction = %+v, want the return to A", w.reads[2].Bars)
	}
}

func TestPollerSinkForwardsAuctionRereadsUntilWindowCloses(t *testing.T) {
	w := &captureWriter{}
	sink := NewPollerSink(w)
	original := bar(t, VenueKRX, "2026-11-30 15:20:00", marketminute.SegmentKRXRegular, "5")
	corrected := original
	corrected.Close = "101"
	corrected.Volume = "20"
	target := marketminute.Target{Market: "kr", Symbol: "005930", Venue: VenueKRX}
	beforeCorrection := kstAt(t, "2026-11-30 15:20:05")
	beforeWindow := kstAt(t, "2026-11-30 15:32:00")
	inWindow := kstAt(t, "2026-11-30 15:37:00")
	for _, step := range []struct {
		observed time.Time
		bar      marketminute.Bar
	}{
		{beforeCorrection, original},
		{beforeWindow, corrected},
		{inWindow, corrected},
		{inWindow.Add(time.Minute), corrected},
		{kstAt(t, "2026-11-30 15:59:00"), corrected},
		{kstAt(t, "2026-11-30 16:00:00"), corrected},
	} {
		if err := sink.WriteRead(context.Background(), target, step.observed, []marketminute.Bar{step.bar}); err != nil {
			t.Fatal(err)
		}
	}
	if len(w.reads) != 5 || !w.reads[4].ObservedBefore.Equal(kstAt(t, "2026-11-30 15:59:00")) {
		t.Fatalf("expected three in-window rereads and no write after the window closed: %+v", w.reads)
	}
}

func TestPollerSinkKeepsProvenValueAcrossPageEdges(t *testing.T) {
	writer := &captureWriter{}
	sink := NewPollerSink(writer)
	proven := bar(t, VenueKRX, "2026-11-30 10:01:00", marketminute.SegmentKRXRegular, "1")
	target := marketminute.Target{Market: "kr", Symbol: "005930", Venue: VenueKRX}
	edge := proven
	edge.Value = nil
	correctedPrice := edge
	correctedPrice.Close = "101"
	restoredValue := correctedPrice
	restoredValue.Value = proven.Value
	correctedValue := correctedPrice
	correctedValue.Value = strp("1100")
	for _, step := range []struct {
		bar    marketminute.Bar
		writes int
	}{
		{edge, 1},
		{proven, 2},
		{edge, 2},
		{correctedPrice, 3},
		{restoredValue, 4},
		{restoredValue, 4},
		{correctedValue, 5},
		{correctedValue, 5},
	} {
		if err := sink.WriteRead(context.Background(), target, proven.TimeUTC, []marketminute.Bar{step.bar}); err != nil {
			t.Fatal(err)
		}
		if len(writer.reads) != step.writes {
			t.Fatalf("writes after %+v = %d, want %d", step.bar, len(writer.reads), step.writes)
		}
	}
	restored := writer.reads[3].Bars[0]
	if restored.Close != "101" || restored.Value == nil || *restored.Value != *proven.Value {
		t.Fatalf("restored bar = %+v, want close 101 and the newly proven value", restored)
	}
}

func TestHistoricalBatchDoesNotSuppressFirstKRLiveRead(t *testing.T) {
	ctx := context.Background()
	writer := &captureWriter{}
	sink := NewPollerSink(writer)
	now := kstAt(t, "2026-12-16 10:00:00")
	liveBatch := sink.StartBatch(now)
	bars := []marketminute.Bar{bar(t, VenueKRX, "2026-12-16 09:45:00", marketminute.SegmentKRXRegular, "1")}
	target := marketminute.Target{Market: "kr", Symbol: bars[0].Symbol, Venue: VenueKRX}
	if err := sink.WriteBackfillRead(ctx, target, now, bars); err != nil {
		t.Fatal(err)
	}
	if err := sink.WriteRead(ctx, target, now, bars); err != nil {
		t.Fatal(err)
	}
	if len(writer.reads) != 2 || !strings.Contains(writer.batches[0], "backfill") ||
		writer.reads[0].Revise || writer.batches[1] != liveBatch || !writer.reads[1].Revise {
		t.Fatalf("historical and live receipts must be distinct: reads=%+v batches=%v", writer.reads, writer.batches)
	}
}

func TestProvisionalSeedDedupeDoesNotSuppressEnrichmentOrLive(t *testing.T) {
	ctx := context.Background()
	writer := &captureWriter{}
	sink := NewPollerSink(writer)
	now := kstAt(t, "2026-12-16 10:00:00")
	edge := bar(t, VenueKRX, "2026-12-16 09:58:00", marketminute.SegmentKRXRegular, "10")
	edge.Value = nil
	target := marketminute.Target{Market: "kr", Symbol: edge.Symbol, Venue: VenueKRX}
	writer.err = errors.New("fixture write failure")
	if err := sink.WriteBackfillSeed(ctx, target, now, edge); err == nil {
		t.Fatal("fixture failure was not returned")
	}
	writer.err = nil
	for i := range 2 {
		observed := now.Add(time.Duration(i) * time.Minute)
		sink.StartBatch(observed)
		if err := sink.WriteBackfillSeed(ctx, target, observed, edge); err != nil {
			t.Fatal(err)
		}
	}
	if len(writer.reads) != 1 {
		t.Fatalf("successful provisional writes = %d, want 1", len(writer.reads))
	}
	enriched := edge
	enriched.Value = strp("50")
	if err := sink.WriteBackfillRead(ctx, target, now, []marketminute.Bar{enriched}); err != nil {
		t.Fatal(err)
	}
	if err := sink.WriteRead(ctx, target, now, []marketminute.Bar{edge}); err != nil {
		t.Fatal(err)
	}
	if len(writer.reads) != 3 || writer.reads[1].Bars[0].Value == nil || writer.reads[2].Backfill {
		t.Fatalf("expected provisional, enriched, and genuine writes: %+v", writer.reads)
	}
}

func TestHeldKRAuctionBarInWriteAndShadowModes(t *testing.T) {
	for _, volume := range []string{"0", "5"} {
		t.Run("released-volume-"+volume, func(t *testing.T) {
			ctx := context.Background()
			end := closingTestTime(t, 15, 20)
			clock := &closingTestClock{now: end.Add(48 * time.Second)}
			// Distinguish the receipt of the page from the writer's own clock.
			writerClock := func() time.Time { return clock.Now().Add(time.Second) }
			table := newFakeTable()
			writer, err := NewPGWriter(table, calendar(t), writerClock)
			if err != nil {
				t.Fatal(err)
			}
			var shadow bytes.Buffer
			writeSink := NewPollerSink(writer)
			shadowSink := NewPollerSink(NewShadowWriter(&shadow, writerClock))
			row := closingTestRows()[0]
			row.DateTime = "2026-12-22 15:19"
			row.Volume = new("0")
			reader := &closingTestReader{live: []marketminute.FrameRow{row}}
			pollers := []*marketminute.Poller{
				closingPollerWithSink(t, clock, reader, writeSink),
				closingPollerWithSink(t, clock, reader, shadowSink),
			}
			poll := func(at time.Time, held int) {
				t.Helper()
				clock.now = at
				for _, poller := range pollers {
					report, err := poller.Run(ctx)
					if err != nil || report.HeldEmpty != held {
						t.Fatalf("poll at %v = %+v, %v, want %d held", at, report, err, held)
					}
				}
			}
			poll(clock.now, 1)
			if volume == "0" {
				poll(end.Add(599*time.Second), 1)
			}
			if table.began != 0 || shadow.Len() != 0 {
				t.Fatal("young empty bar reached a writer")
			}
			released := end.Add(600 * time.Second)
			if volume != "0" {
				released = end.Add(350 * time.Second)
			}
			reader.live[0].Volume = &volume
			poll(released, 0)
			if volume == "0" {
				poll(released.Add(time.Minute), 0)
			}
			for _, row := range table.rows {
				if row.args[10] != volume || !row.retrieved.Equal(released) {
					t.Fatalf("stored receipt = %+v", row)
				}
			}
			if len(table.rows) != 1 || len(table.revisions) != 0 ||
				strings.Count(shadow.String(), "\n") != 1 {
				t.Fatalf("want one ordinary insert and one shadow row, got rows=%v revisions=%v shadow=%s", table.rows, table.revisions, &shadow)
			}
			var captured struct {
				Volume  string    `json:"volume"`
				Receipt time.Time `json:"retrieved_at"`
			}
			if err := json.Unmarshal(shadow.Bytes(), &captured); err != nil || captured.Volume != volume || !captured.Receipt.Equal(released) {
				t.Fatalf("shadow receipt = %+v, %v", captured, err)
			}
		})
	}
}

// A held minute the writer refuses stays held, also after its target has left
// the plan, until a later recovery read is accepted.
func TestRefusedHeldMinuteStaysPendingUntilAccepted(t *testing.T) {
	ctx := context.Background()
	clock := &closingTestClock{now: closingTestTime(t, 10, 1).Add(48 * time.Second)}
	row := func(at, volume string) marketminute.FrameRow {
		return marketminute.FrameRow{DateTime: "2026-12-22 " + at, Open: new("100"), High: new("101"), Low: new("99"), Close: new("100"), Volume: &volume, Value: new("500")}
	}
	table := newFakeTable()
	writer, err := NewPGWriter(table, calendar(t), clock.Now)
	if err != nil {
		t.Fatal(err)
	}
	reader := &closingTestReader{live: []marketminute.FrameRow{row("09:58", "0"), row("10:00", "0")}}
	poller := closingPollerWithSink(t, clock, reader, NewPollerSink(writer))
	poll := func(pages, pending int) {
		t.Helper()
		report, err := poller.Run(ctx)
		if err != nil || reader.closingCalls != pages || report.HeldEmptyPending != pending {
			t.Fatalf("poll at %v = %+v, %v; pages %d, want %d pages and %d pending", clock.now, report, err, reader.closingCalls, pages, pending)
		}
	}
	poll(0, 2)
	if err := poller.SetTargets(nil); err != nil {
		t.Fatal(err)
	}
	refused := row("10:00", "0")
	refused.Open = new("0")
	reader.rows = []marketminute.FrameRow{row("09:57", "5"), row("09:58", "0"), row("09:59", "5"), refused}
	stored := func(minute int) bool {
		_, ok := table.rows[key(closingTestTime(t, 10, 0).Add(time.Duration(minute)*time.Minute), krxTarget.Symbol, krxTarget.Venue)]
		return ok
	}

	clock.now = closingTestTime(t, 10, 11)
	poll(1, 1)
	if !stored(-2) || stored(0) {
		t.Fatalf("want only the accepted minute stored: %v", table.rows)
	}
	// The accepted minute cleared the wait; the next refusal alone starts one.
	poll(2, 1)
	reader.rows[3] = row("10:00", "0")
	poll(2, 1)
	clock.now = clock.now.Add(time.Minute)
	poll(3, 0)
	if !stored(0) || len(table.rows) != 2 {
		t.Fatalf("want the corrected minute stored: %v", table.rows)
	}
}
