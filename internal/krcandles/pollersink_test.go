package krcandles

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/marketminute"
)

type captureWriter struct {
	reads   []Read
	batches []string
	err     error
}

func (c *captureWriter) WriteRead(_ context.Context, read Read, batch string) (Result, error) {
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
	err = sink.WriteRead(ctx, marketminute.Target{Market: "kr", Symbol: "005930", Venue: VenueKRX}, krx.TimeUTC, []marketminute.Bar{krx})
	if !errors.As(err, &c) || c.Class() != ClassWriteFailed {
		t.Fatalf("class %v", err)
	}
}

func TestPollerSinkWithoutStartBatchKeepsCounters(t *testing.T) {
	w := &captureWriter{}
	sink := NewPollerSink(w)
	krx := bar(t, VenueKRX, "2026-11-30 10:00:00", marketminute.SegmentKRXRegular, "1")
	target := marketminute.Target{Market: "kr", Symbol: "005930", Venue: VenueKRX}
	for range 2 {
		if err := sink.WriteRead(context.Background(), target, krx.TimeUTC, []marketminute.Bar{krx}); err != nil {
			t.Fatal(err)
		}
	}
	if sink.Result().Inserted != 2 || w.batches[0] == "" || w.batches[0] != w.batches[1] {
		t.Fatalf("result %+v batches %v", sink.Result(), w.batches)
	}
}
