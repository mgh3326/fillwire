package krsrc

import (
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi"
)

func TestAggregateNXTStartsAtEverySegmentAndClipsTails(t *testing.T) {
	cal := newCalendar(t, `{}`)
	reg, err := chartapi.NewRegistry((&Client{Calendar: cal}).Adapters()...)
	if err != nil {
		t.Fatal(err)
	}
	svc, err := chartapi.New(chartapi.Config{Registry: reg, Now: func() time.Time { return open0900.Add(24 * time.Hour) }})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := svc.Bars(t.Context(), chartapi.Query{
		Market: "kr", Venue: "NTX", Symbol: "005930", Interval: chartapi.Interval4h,
		From: open0900.Add(-time.Hour), To: open0900.Add(11 * time.Hour),
	})
	want := []struct {
		offset time.Duration
		count  int
	}{{-time.Hour, 50}, {0, 240}, {4 * time.Hour, 140}, {6*time.Hour + 40*time.Minute, 240}, {10*time.Hour + 40*time.Minute, 20}}
	if err != nil || len(resp.Bars) != len(want) {
		t.Fatalf("got %+v, %v", resp, err)
	}
	for i, b := range resp.Bars {
		if !b.Time.Equal(open0900.Add(want[i].offset)) || b.MinutesExpected != want[i].count ||
			b.MinutesPresent != 0 || b.Status != chartapi.StatusIncomplete {
			t.Fatalf("bucket %d = %+v, want %+v", i, b, want[i])
		}
	}
}

func TestAggregateKRXUsesExtendedCalendarClose(t *testing.T) {
	cal := newCalendar(t, `{"kr_sessions":{"2026-11-30":{"open":"10:00","close":"16:30"}}}`)
	reg, err := chartapi.NewRegistry((&Client{Calendar: cal}).Adapters()...)
	if err != nil {
		t.Fatal(err)
	}
	svc, err := chartapi.New(chartapi.Config{Registry: reg, Now: func() time.Time { return open0900.Add(24 * time.Hour) }})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := svc.Bars(t.Context(), chartapi.Query{
		Market: "kr", Venue: "KRX", Symbol: "005930", Interval: chartapi.Interval4h,
		From: open0900, To: open0900.Add(8 * time.Hour),
	})
	if err != nil || len(resp.Bars) != 2 {
		t.Fatalf("got %+v, %v", resp, err)
	}
	if !resp.Bars[0].Time.Equal(open0900.Add(time.Hour)) || resp.Bars[0].MinutesExpected != 240 ||
		!resp.Bars[1].Time.Equal(open0900.Add(5*time.Hour)) || resp.Bars[1].MinutesExpected != 150 {
		t.Fatalf("want 10:00–14:00 and 14:00–16:30 KST, got %+v", resp.Bars)
	}
}
