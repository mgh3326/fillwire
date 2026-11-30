package dailycandle

import (
	"bytes"
	"errors"
	"testing"
	"time"
)

func okRun(targets ...Target) RunRecord {
	return RunRecord{Kind: "run", RunID: "run-1", Status: "ok", Targets: targets}
}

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
	report := Compare(MarketKR, "2026-11-23", "2026-11-28", okRun(target), mine, rows)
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
	report := Compare(MarketCrypto, "2026-11-28", "2026-11-29", okRun(target), mine, rows)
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
	report := Compare(MarketKR, "2026-11-27", "2026-11-27", okRun(kr("005930")), mine, nil)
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

// A target that the run attempted but that produced no bar is still looked
// up on the stored side: its stored rows are only_stored, never silently
// skipped, and a failed target or a non-ok run is never equal.
func TestCompareCountsTargetsWithoutBars(t *testing.T) {
	samsung, hynix := kr("005930"), kr("000660")
	mine := bars(samsung, SourceKIS, "2026-11-27")
	rows := []StoredBar{
		stored(mine[0], time.Date(2026, 11, 28, 0, 0, 0, 0, time.UTC)),
		stored(bars(hynix, SourceKIS, "2026-11-27")[0], time.Date(2026, 11, 28, 0, 0, 0, 0, time.UTC)),
	}
	run := RunRecord{RunID: "run-2", Status: "partial", Targets: []Target{samsung, hynix},
		FailedSymbols: []Failure{{Symbol: "000660", ErrorClass: "fetch_error"}}}
	report := Compare(MarketKR, "2026-11-27", "2026-11-27", run, mine, rows)
	if report.OnlyStored != 1 || report.Equal() || len(report.FailedTargets) != 1 ||
		len(report.TargetsWithoutBars) != 1 || report.TargetsWithoutBars[0] != "000660" || report.TargetsTotal != 2 {
		t.Fatalf("report %+v", report)
	}
	equalButFailed := Compare(MarketKR, "2026-11-27", "2026-11-27", RunRecord{Status: "ok", JobError: "fetch_error", Targets: []Target{samsung}}, mine, rows[:1])
	if equalButFailed.Equal() || equalButFailed.RunStatus != "failed" {
		t.Fatalf("a run with a job error compared equal: %+v", equalButFailed)
	}
}

func TestShadowFileSelectsOneRun(t *testing.T) {
	var buffer bytes.Buffer
	target := kr("005930")
	older := bars(target, SourceKIS, "2026-11-27")
	newer := bars(target, SourceToss, "2026-11-27")
	for _, run := range []struct {
		id   string
		bars []Bar
	}{{"old", older}, {"new", newer}} {
		sink := NewJSONLSink(&buffer, run.id)
		if err := sink.WriteBars(run.bars); err != nil {
			t.Fatal(err)
		}
		if err := sink.WriteRun(RunRecord{Market: MarketKR, Status: "ok", Targets: []Target{target}}); err != nil {
			t.Fatal(err)
		}
		if err := sink.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	// A run without its closing record (interrupted) is never selected.
	sink := NewJSONLSink(&buffer, "interrupted")
	_ = sink.WriteBars(bars(target, SourceKIS, "2026-11-28"))
	_ = sink.Flush()
	file, err := ReadShadow(&buffer)
	if err != nil {
		t.Fatal(err)
	}
	run, selected, err := file.Run(MarketKR, "")
	if err != nil || run.RunID != "new" || len(selected) != 1 || selected[0].Source != SourceToss {
		t.Fatalf("run %+v bars %+v err %v", run, selected, err)
	}
	run, selected, err = file.Run(MarketKR, "old")
	if err != nil || run.RunID != "old" || selected[0].Source != SourceKIS {
		t.Fatalf("run %+v bars %+v err %v", run, selected, err)
	}
	if _, _, err := file.Run(MarketUS, ""); !errors.Is(err, ErrNoRun) {
		t.Fatalf("a market without a run: %v", err)
	}
}
