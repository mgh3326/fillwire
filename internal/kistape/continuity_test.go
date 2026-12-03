package kistape

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mgh3326/fillwire/internal/gokis/kis/ws"
	"github.com/mgh3326/fillwire/internal/recording"
)

func TestContinuityRestartAppendsAttachBeforeBook(t *testing.T) {
	dir := t.TempDir()
	for attempt := 0; attempt < 2; attempt++ {
		at := day1.Add(time.Duration(attempt) * time.Minute)
		sink, err := recording.NewSink(dir, StreamBook, StreamTrade)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { sink.Close() })
		lane, err := New(Config{
			Targets: []Target{{Market: MarketKR, Venue: "KRX", Symbol: "005930"}},
			Slots:   sharedBudget(t, 40, "fills"), Session: "live",
			Sink: sink, Now: func() time.Time { return at }, Buffer: 1,
		})
		if err != nil {
			t.Fatal(err)
		}
		lane.Attach(context.Background(), &fakeSession{})
		lane.Handle(ws.Event{TR: TRKRBook, Raw: krBookFrame(t, "005930", "093015"), ReceivedAt: at})
		lane.Close()
		if err := sink.Close(); err != nil {
			t.Fatal(err)
		}
	}
	lines := readDayFile(t, dir, StreamBook, day1.Format(time.DateOnly), MarketKR)
	if len(lines) != 4 {
		t.Fatalf("lines = %+v", lines)
	}
	for i := 0; i < len(lines); i += 2 {
		marker := lines[i]
		if marker.Kind != "resync" || marker.Reason != "attach" || marker.Symbol != "005930" ||
			marker.Venue != "KRX" || marker.Market != MarketKR || lines[i+1].Kind != "book" {
			t.Fatalf("rows %d and %d = %+v, %+v", i, i+1, marker, lines[i+1])
		}
	}
}

func TestContinuityDropBurstDrainsToOneGap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		targets := []Target{{Market: MarketKR, Venue: "KRX", Symbol: "005930"},
			{Market: MarketKR, Venue: "KRX", Symbol: "000660"}}
		lane, _, dir := newLane(t, targets, sharedBudget(t, 40, "fills"), func() time.Time { return day1 })
		lane.cfg.Buffer = 1
		lane.Attach(context.Background(), &fakeSession{})
		defer lane.Close()
		synctest.Wait()

		// Block the writer at the first book by making its new partition
		// unwritable. The second book fills the queue and the next three drop.
		next := day2.Format(time.DateOnly)
		block := filepath.Join(dir, StreamBook, next)
		if err := os.WriteFile(block, nil, 0600); err != nil {
			t.Fatal(err)
		}
		send := func(symbol string, at time.Time) {
			lane.Handle(ws.Event{TR: TRKRBook, Raw: krBookFrame(t, symbol, "093015"), ReceivedAt: at})
		}
		send("005930", day2)
		synctest.Wait()
		send("005930", day2.Add(time.Nanosecond))
		first, last := day2.Add(2*time.Nanosecond), day2.Add(4*time.Nanosecond)
		send("005930", first)
		send("000660", last)
		send("005930", day2.Add(3*time.Nanosecond))
		if got := lane.Stats().Dropped; got != 3 {
			t.Fatalf("dropped = %d", got)
		}
		if err := os.Remove(block); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		// The writer must emit the gap without another frame or shutdown.
		lines := readDayFile(t, dir, StreamBook, next, MarketKR)
		if len(lines) != 3 || lines[0].Kind != "book" || lines[1].Kind != "book" {
			t.Fatalf("lines = %+v", lines)
		}
		gap := lines[2]
		if gap.Kind != "gap" || gap.Reason != "queue_drop" || gap.Venue != "KRX" ||
			gap.DroppedRows != 3 || !reflect.DeepEqual(gap.Symbols, []string{"000660", "005930"}) ||
			gap.FirstDroppedReceiptNS == nil || *gap.FirstDroppedReceiptNS != first.UnixNano() ||
			gap.LastDroppedReceiptNS == nil || *gap.LastDroppedReceiptNS != last.UnixNano() {
			t.Fatalf("gap = %+v", gap)
		}
	})
}

func TestContinuityHeartbeatCadenceAndWriterStall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		at := day2.Truncate(24 * time.Hour).Add(-12 * time.Second)
		now := func() time.Time { return at.Add(time.Since(start)) }
		targets := []Target{{Market: MarketKR, Venue: "KRX", Symbol: "005930"}}
		lane, _, dir := newLane(t, targets, sharedBudget(t, 40, "fills"), now)
		lane.Attach(context.Background(), &fakeSession{})
		defer lane.Close()
		synctest.Wait()

		time.Sleep(5 * time.Second)
		synctest.Wait()
		received := now()
		lane.Handle(ws.Event{TR: TRKRBook, Raw: krBookFrame(t, "005930", "093015"), ReceivedAt: received})
		time.Sleep(5 * time.Second)
		synctest.Wait()
		lines := readDayFile(t, dir, StreamBook, at.Format(time.DateOnly), MarketKR)
		if len(lines) != 4 || lines[0].Kind != "resync" || lines[2].Kind != "book" {
			t.Fatalf("lines = %+v", lines)
		}
		first, second := lines[1], lines[3]
		if first.Kind != "heartbeat" || !first.ReceivedAt.Equal(at.Add(5*time.Second)) ||
			first.Sequence == 0 || first.LastBookReceiptAt != nil || second.Kind != "heartbeat" ||
			second.ReceivedAt.Sub(first.ReceivedAt) != 5*time.Second || second.Sequence <= first.Sequence ||
			second.LastBookReceiptAt == nil || !second.LastBookReceiptAt.Equal(received) {
			t.Fatalf("heartbeats = %+v, %+v", first, second)
		}

		next := day2.Format(time.DateOnly)
		block := filepath.Join(dir, StreamBook, next)
		if err := os.WriteFile(block, nil, 0600); err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * time.Second)
		lane.Handle(ws.Event{TR: TRKRBook, Raw: krBookFrame(t, "005930", "093016"), ReceivedAt: now()})
		synctest.Wait()
		written := lane.Stats().Written
		time.Sleep(18 * time.Second)
		synctest.Wait()
		if got := lane.Stats().Written; got != written {
			t.Fatalf("writer advanced from %d to %d during stall", written, got)
		}
		resumed := now()
		if err := os.Remove(block); err != nil {
			t.Fatal(err)
		}
		time.Sleep(5 * time.Second)
		synctest.Wait()
		lines = readDayFile(t, dir, StreamBook, next, MarketKR)
		if len(lines) < 2 || lines[0].Kind != "book" {
			t.Fatalf("after recovery = %+v", lines)
		}
		last := second
		for _, heartbeat := range lines[1:] {
			if heartbeat.Kind != "heartbeat" || heartbeat.ReceivedAt.Before(resumed) ||
				!heartbeat.ReceivedAt.After(last.ReceivedAt) ||
				heartbeat.Sequence <= last.Sequence || heartbeat.Symbol != "005930" {
				t.Fatalf("heartbeat after stall = %+v; previous = %+v", heartbeat, last)
			}
			last = heartbeat
		}
	})
}
