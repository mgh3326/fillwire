package krsrc

import (
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi"
	"github.com/mgh3326/fillwire/internal/marketminute"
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

func TestAggregateKRXExtendedCloseIncludesPoolOHLCV(t *testing.T) {
	cal := newCalendar(t, `{"kr_sessions":{"2026-11-30":{"open":"10:00","close":"16:30"}}}`)
	start := open0900.Add(5 * time.Hour)
	h := newHarnessWithCalendar(t, cal, func(k *kisReplay) {
		k.clk.set(start.Add(3 * time.Hour))
		k.rows = nil
		for i := 0; i < 150; i++ {
			label := start.Add(time.Duration(i) * time.Minute).In(time.FixedZone("KST", 9*60*60))
			price, high, low, vol := "100", "102", "98", "1"
			if i >= 90 {
				price, high, low, vol = "110", "120", "97", "2"
			}
			k.rows = append(k.rows, marketminute.FrameRow{
				DateTime: label.Format("2006-01-02 15:04"), Open: &price, Close: &price,
				High: &high, Low: &low, Volume: &vol,
			})
		}
	})
	resp, err := h.svc.Bars(t.Context(), chartapi.Query{
		Market: "kr", Venue: "KRX", Symbol: "005930", Interval: chartapi.Interval4h,
		From: start, To: start.Add(time.Minute),
	})
	if err != nil || len(resp.Bars) != 1 || h.kis.calls.Load() != 1 {
		t.Fatalf("got %+v, %v, pool source calls=%d", resp, err, h.kis.calls.Load())
	}
	b := resp.Bars[0]
	if b.MinutesPresent != 150 || b.MinutesExpected != 150 || b.Status != chartapi.StatusConfirmed ||
		b.Bar == nil || b.Bar.Open != "100" || b.Bar.High != "120" || b.Bar.Low != "97" ||
		b.Bar.Close != "110" || b.Bar.Volume != "210" {
		t.Fatalf("got %+v (%+v), want complete OHLCV including the last hour", b, b.Bar)
	}
}
