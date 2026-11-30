package dailycandle

import (
	"testing"
	"time"
)

func stored(bar Bar, firstReceived time.Time) StoredBar {
	return StoredBar{Bar: bar, IngestedAt: firstReceived, FirstReceivedAt: &firstReceived}
}

func TestCompareClassifiesEveryBar(t *testing.T) {
	target := kr("005930")
	fetched := time.Date(2026, 11, 30, 7, 30, 0, 0, time.UTC) // 16:30 KST
	mine := bars(target, SourceKIS, "2026-11-24", "2026-11-25", "2026-11-26", "2026-11-27", "2026-11-28")
	for index := range mine {
		mine[index].FetchStartedAt = fetched
	}
	theirs := bars(target, SourceKIS, "2026-11-23", "2026-11-24", "2026-11-25", "2026-11-26", "2026-11-27")
	theirs[1].Open = "1"                                                          // 11-24: same number, other scale
	theirs[2].Close = "1.5000000000000000000001"                                  // 11-25: rounds to the same float64
	theirs[3].High, theirs[3].Volume = "2.5", "11.0"                              // 11-26: differs
	theirs[4].Source = SourceToss                                                 // 11-27: other source
	settle := time.Date(2026, 11, 23, 20, 0, 0, 0, time.FixedZone("KST", 9*3600)) // 11-23 20:00 KST
	var rows []StoredBar
	for index, bar := range theirs {
		day, _ := time.Parse("2006-01-02", bar.Date)
		rows = append(rows, stored(bar, settle.AddDate(0, 0, int(day.Sub(time.Date(2026, 11, 23, 0, 0, 0, 0, time.UTC)).Hours()/24)).Add(time.Duration(index+1)*time.Hour)))
	}
	report := Compare(MarketKR, "2026-11-23", "2026-11-28", mine, rows)
	if report.Matched != 4 || report.ExactText != 1 || report.NumericEqual != 1 || report.FloatEqual != 1 ||
		report.ValueMismatch != 1 || report.SourceMismatch != 1 || report.OnlyFillwire != 1 || report.OnlyStored != 1 {
		t.Fatalf("report %+v", report)
	}
	if report.MismatchFields["high"] != 1 || report.MismatchFields["volume"] != 1 || len(report.MismatchFields) != 2 {
		t.Fatalf("fields %v", report.MismatchFields)
	}
	if report.Equal() {
		t.Fatal("a differing report claims equality")
	}
	// The stored rows were first received 1..5 hours after their settle.
	if report.LatencyStored.Count != 5 || report.LatencyStored.MinSeconds != 3600 || report.LatencyStored.MaxSeconds != 5*3600 {
		t.Fatalf("stored latency %+v", report.LatencyStored)
	}
	if report.LatencyFillwire.Count != 5 {
		t.Fatalf("fillwire latency %+v", report.LatencyFillwire)
	}
	kinds := map[string]int{}
	for _, diff := range report.Differences {
		kinds[diff.Kind]++
	}
	if kinds["only_fillwire"] != 1 || kinds["only_stored"] != 1 || kinds["mismatch"] != 1 || kinds["source_mismatch"] != 1 {
		t.Fatalf("differences %+v", report.Differences)
	}
}

func TestCompareEqualSides(t *testing.T) {
	target := crypto("KRW-BTC")
	mine := bars(target, SourceUpbit, "2026-11-28", "2026-11-29")
	var rows []StoredBar
	for _, bar := range mine {
		rows = append(rows, stored(bar, time.Date(2026, 11, 30, 0, 5, 0, 0, time.UTC)))
	}
	report := Compare(MarketCrypto, "2026-11-28", "2026-11-29", mine, rows)
	if !report.Equal() || report.ExactText != 2 {
		t.Fatalf("report %+v", report)
	}
	// 11-29 settles at 11-30 00:00 UTC: five minutes.
	if report.LatencyStored.MinSeconds != 300 {
		t.Fatalf("latency %+v", report.LatencyStored)
	}
}

func TestCompareIgnoresOtherMarketsAndDates(t *testing.T) {
	mine := append(bars(kr("005930"), SourceKIS, "2026-11-27"), bars(us("AAPL"), SourceKIS, "2026-11-27")...)
	mine = append(mine, bars(kr("005930"), SourceKIS, "2026-12-01")...)
	report := Compare(MarketKR, "2026-11-27", "2026-11-27", mine, nil)
	if report.FillwireRows != 1 || report.OnlyFillwire != 1 {
		t.Fatalf("report %+v", report)
	}
}

func TestSettle(t *testing.T) {
	cases := []struct {
		market Market
		want   time.Time
	}{
		{MarketKR, time.Date(2026, 11, 27, 11, 0, 0, 0, time.UTC)},    // 20:00 KST
		{MarketUS, time.Date(2026, 11, 27, 21, 0, 0, 0, time.UTC)},    // 16:00 EST
		{MarketCrypto, time.Date(2026, 11, 28, 0, 0, 0, 0, time.UTC)}, // next UTC midnight
	}
	for _, c := range cases {
		got, ok := Settle(c.market, "2026-11-27")
		if !ok || !got.Equal(c.want) {
			t.Errorf("Settle(%s) = %s, want %s", c.market, got, c.want)
		}
	}
	if got, _ := Settle(MarketUS, "2026-07-01"); !got.Equal(time.Date(2026, 7, 1, 20, 0, 0, 0, time.UTC)) {
		t.Errorf("US summer close = %s, want 16:00 EDT", got)
	}
}

func TestLastClosedNYSEDay(t *testing.T) {
	for _, c := range []struct {
		now  time.Time
		want string
	}{
		{time.Date(2026, 11, 30, 15, 0, 0, 0, time.UTC), "2026-11-27"}, // Monday 10:00 ET: Friday
		{time.Date(2026, 11, 30, 21, 0, 0, 0, time.UTC), "2026-11-30"}, // Monday 16:00 ET
		{time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC), "2026-11-27"}, // Sunday
	} {
		if got := LastClosedNYSEDay(c.now); got != c.want {
			t.Errorf("LastClosedNYSEDay(%s) = %s, want %s", c.now, got, c.want)
		}
	}
}
