package binancebars

import (
	"testing"
	"time"
)

func TestCompareSeries(t *testing.T) {
	spot, _ := recordedBars(t)
	btc := spot[0] // recorded closed BTCUSDT spot bar
	from := btc.OpenTime.Add(-2 * time.Minute)
	to := btc.OpenTime.Add(3 * time.Minute)
	shift := func(b Bar, m int) Bar {
		b.OpenTime = b.OpenTime.Add(time.Duration(m) * time.Minute)
		b.CloseTime = b.OpenTime.Add(time.Minute - time.Millisecond)
		b.ReceivedAt = b.OpenTime.Add(time.Minute + 500*time.Millisecond)
		return b
	}
	fill := []Bar{shift(btc, -2), shift(btc, -1), shift(btc, 0), shift(btc, 1), shift(btc, 1)}
	// Reference: same values with different decimal scale for -2, a close
	// mismatch at -1, no row at 0, a row at +2 fillwire lacks, and one
	// outside the window.
	r2 := RefFromBar(shift(btc, -2))
	r2.Open = "60357.08"
	r2.IngestedAt = r2.Time.Add(time.Minute + 4*time.Second)
	r1 := RefFromBar(shift(btc, -1))
	r1.Close = "60340.02"
	r1.IngestedAt = r1.Time.Add(time.Minute + 8*time.Second)
	rp1 := RefFromBar(shift(btc, 1))
	rp1.TradeCount = nil // Python rows may lack a trade count
	rp1.IngestedAt = rp1.Time.Add(time.Minute + 2*time.Second)
	rp2 := RefFromBar(shift(btc, 2))
	rp2.IngestedAt = rp2.Time.Add(time.Minute + 6*time.Second)
	outside := RefFromBar(shift(btc, 10))
	other := shift(btc, 0)
	other.Venue = USDM // another venue's bar must be ignored

	rep := CompareSeries(Spot, "BTCUSDT", append(fill, other), []RefRow{r2, r1, rp1, rp2, outside}, from, to)
	if rep.Minutes != 5 || rep.FillRows != 4 || rep.RefRows != 4 {
		t.Fatalf("counts %+v", rep)
	}
	if rep.Matched != 2 || rep.Mismatched != 1 || rep.OnlyFill != 1 || rep.OnlyRef != 1 {
		t.Fatalf("match %+v", rep)
	}
	if rep.OHLCVEqual || rep.NoMissingRow {
		t.Fatal("flags must reflect the mismatch and the missing rows")
	}
	if m := rep.Mismatches[0]; len(m.Fields) != 1 || m.Fields[0] != "close" || m.Ref[0] != "60340.02" {
		t.Fatalf("mismatch %+v", m)
	}
	if len(rep.FillGaps) != 1 || rep.FillGaps[0].Minutes != 1 || len(rep.RefGaps) != 1 || rep.RefGaps[0].From != btc.OpenTime.Format(time.RFC3339) {
		t.Fatalf("gaps fill %+v ref %+v", rep.FillGaps, rep.RefGaps)
	}
	if rep.FillLatency.Count != 4 || rep.FillLatency.MaxMs != 500 {
		t.Fatalf("fill latency %+v", rep.FillLatency)
	}
	if rep.RefLatency.Count != 4 || rep.RefLatency.P50ms != 6000 || rep.RefLatency.MaxMs != 8000 {
		t.Fatalf("ref latency %+v", rep.RefLatency)
	}
	if len(rep.FillSources) != 1 || rep.FillSources[0] != "binance_sdk_ws" {
		t.Fatalf("sources %v", rep.FillSources)
	}
}

func TestCompareSeriesCleanAndGapRuns(t *testing.T) {
	spot, _ := recordedBars(t)
	btc := spot[0]
	from, to := btc.OpenTime, btc.OpenTime.Add(time.Minute)
	rep := CompareSeries(Spot, "BTCUSDT", []Bar{btc}, []RefRow{RefFromBar(btc)}, from, to)
	if !rep.OHLCVEqual || !rep.NoMissingRow || rep.Matched != 1 || len(rep.FillGaps) != 0 {
		t.Fatalf("clean %+v", rep)
	}
	rep = CompareSeries(Spot, "BTCUSDT", nil, nil, from, from.Add(4*time.Minute))
	if len(rep.FillGaps) != 1 || rep.FillGaps[0].Minutes != 4 {
		t.Fatalf("gap run %+v", rep.FillGaps)
	}
}

// Bounds are applied exactly: [12:00:30, 12:01:30) holds only the 12:01 bar.
func TestCompareUsesTheExactWindow(t *testing.T) {
	spot, _ := recordedBars(t)
	btc := spot[0]
	next := btc
	next.OpenTime, next.CloseTime = btc.OpenTime.Add(time.Minute), btc.CloseTime.Add(time.Minute)
	ref := RefFromBar(next)
	ref.Close = "1" // differs: must not be hidden by flooring the window
	from := btc.OpenTime.Add(30 * time.Second)
	rep := CompareSeries(Spot, "BTCUSDT", []Bar{btc, next}, []RefRow{RefFromBar(btc), ref}, from, from.Add(time.Minute))
	if rep.Minutes != 1 || rep.FillRows != 1 || rep.Mismatched != 1 || rep.OnlyFill != 0 {
		t.Fatalf("%+v", rep)
	}
}

// Duplicate reference minutes keep the first row for values and latency.
func TestCompareKeepsTheFirstReferenceRow(t *testing.T) {
	spot, _ := recordedBars(t)
	btc := spot[0]
	first := RefFromBar(btc)
	first.IngestedAt = btc.OpenTime.Add(time.Minute + time.Second)
	later := first
	later.Close = "1"
	later.IngestedAt = btc.OpenTime.Add(time.Hour)
	rep := CompareSeries(Spot, "BTCUSDT", []Bar{btc}, []RefRow{first, later}, btc.OpenTime, btc.OpenTime.Add(time.Minute))
	if rep.RefRows != 1 || rep.Matched != 1 || rep.RefLatency.Count != 1 || rep.RefLatency.MaxMs != 1000 || rep.Inconclusive {
		t.Fatalf("%+v", rep)
	}
}
