package krcandles

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/marketminute"
)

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

func TestPollerSinkMarksBackfillBatchesAsNonReceiptEvidence(t *testing.T) {
	w := &captureWriter{}
	sink := NewPollerSink(w)
	batch := sink.StartBatch(time.Date(2026, 11, 30, 1, 0, 0, 0, time.UTC))
	krx := bar(t, VenueKRX, "2026-11-30 10:00:00", marketminute.SegmentKRXRegular, "1")
	krx.Backfill = true
	target := marketminute.Target{Market: "kr", Symbol: "005930", Venue: VenueKRX}
	if err := sink.WriteRead(context.Background(), target, krx.TimeUTC, []marketminute.Bar{krx}); err != nil {
		t.Fatal(err)
	}
	if len(w.batches) != 1 || w.batches[0] == batch || !strings.Contains(w.batches[0], "backfill") {
		t.Fatalf("backfill batch %v, want a distinct batch containing backfill", w.batches)
	}

	live := bar(t, VenueKRX, "2026-11-30 10:01:00", marketminute.SegmentKRXRegular, "1")
	mixed := live
	mixed.TimeUTC = mixed.TimeUTC.Add(time.Minute)
	mixed.Backfill = true
	if err := sink.WriteRead(context.Background(), target, mixed.TimeUTC, []marketminute.Bar{live, mixed}); err != nil {
		t.Fatal(err)
	}
	if len(w.batches) != 2 || !strings.Contains(w.batches[1], "backfill") {
		t.Fatalf("a mixed read must not make its recovered row genuine: batches=%v", w.batches)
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

func TestPollerSinkAllowsALiveReceiptAfterTheSameBackfillValues(t *testing.T) {
	w := &captureWriter{}
	sink := NewPollerSink(w)
	recovered := bar(t, VenueKRX, "2026-11-30 10:00:00", marketminute.SegmentKRXRegular, "1")
	recovered.Backfill = true
	live := recovered
	live.Backfill = false
	target := marketminute.Target{Market: "kr", Symbol: "005930", Venue: VenueKRX}
	if err := sink.WriteRead(context.Background(), target, recovered.TimeUTC, []marketminute.Bar{recovered}); err != nil {
		t.Fatal(err)
	}
	if err := sink.WriteRead(context.Background(), target, live.TimeUTC, []marketminute.Bar{live}); err != nil {
		t.Fatal(err)
	}
	if len(w.reads) != 2 || len(w.reads[1].Bars) != 1 || w.reads[1].Bars[0].Backfill {
		t.Fatalf("the live receipt after a backfill was not written once: %+v", w.reads)
	}
	if err := sink.WriteRead(context.Background(), target, live.TimeUTC, []marketminute.Bar{live}); err != nil {
		t.Fatal(err)
	}
	if len(w.reads) != 2 {
		t.Fatalf("the repeated live receipt reached the writer: %+v", w.reads)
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

func TestPollerSinkForwardsAnAuctionCorrectionRereadInWindow(t *testing.T) {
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
	} {
		if err := sink.WriteRead(context.Background(), target, step.observed, []marketminute.Bar{step.bar}); err != nil {
			t.Fatal(err)
		}
	}
	if len(w.reads) != 3 {
		t.Fatalf("the correction reread inside its revision window reached the writer %d times, want 3 total writes", len(w.reads))
	}
	if err := sink.WriteRead(context.Background(), target, inWindow.Add(time.Minute), []marketminute.Bar{corrected}); err != nil {
		t.Fatal(err)
	}
	if len(w.reads) != 3 {
		t.Fatalf("the repeated revision reread was not deduped after its successful window write: %+v", w.reads)
	}
}
