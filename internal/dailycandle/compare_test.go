package dailycandle

import (
	"bytes"
	"errors"
	"strings"
	"testing"
	"time"
)

// krStart is a KR run on Monday 2026-11-30 16:30 KST: its expected last
// session is Friday 2026-11-27.
var krStart = time.Date(2026, 11, 30, 7, 30, 0, 0, time.UTC)

func okRun(targets ...Target) RunRecord {
	return RunRecord{Kind: "run", RunID: "run-1", Status: "ok", StartedAt: krStart, Targets: targets}
}

func stored(bar Bar, firstReceived time.Time) StoredBar {
	return StoredBar{Bar: bar, IngestedAt: firstReceived, FirstReceivedAt: &firstReceived}
}

func fetchedAt(bars []Bar, at time.Time) []Bar {
	for index := range bars {
		bars[index].FetchStartedAt = at
	}
	return bars
}

// Quality first: differences from the stored (Python) rows are reported with
// which side confirmed the bar after settle, and do not fail the run.
func TestCompareReportsAgreementWithoutFailing(t *testing.T) {
	target := kr("005930")
	mine := fetchedAt(bars(target, SourceKIS, "2026-11-24", "2026-11-25", "2026-11-26", "2026-11-27"), krStart)
	theirs := bars(target, SourceKIS, "2026-11-24", "2026-11-25", "2026-11-26", "2026-11-27")
	theirs[0].Open = "1"                             // same number, other scale
	theirs[1].Close = "1.5000000000000000000001"     // rounds to the same float64
	theirs[2].High, theirs[2].Volume = "2.5", "11.0" // differs
	theirs[3].Source = SourceYahooFallback           // other source
	// Stored rows were first received at 16:00 KST on their date, before the
	// 20:00 KST settle: unconfirmed. fillwire fetched them all after settle.
	var rows []StoredBar
	for _, bar := range theirs {
		day, _ := time.Parse("2006-01-02", bar.Date)
		rows = append(rows, stored(bar, day.Add(7*time.Hour)))
	}
	report := Compare(MarketKR, "2026-11-24", "2026-11-27", okRun(target), mine, rows, nil)
	if !report.QualityOK || len(report.Problems) != 0 {
		t.Fatalf("differences from stored rows failed the run: %+v", report.Problems)
	}
	if report.Matched != 4 || report.ExactText != 1 || report.NumericEqual != 1 || report.FloatEqual != 1 ||
		report.ValueMismatch != 1 || report.SourceDiffers != 1 {
		t.Fatalf("agreement %+v", report)
	}
	if report.MismatchFields["high"] != 1 || report.MismatchFields["volume"] != 1 || len(report.MismatchFields) != 2 {
		t.Fatalf("fields %v", report.MismatchFields)
	}
	if report.FillwireConfirmed != 4 || report.StoredConfirmed != 0 || report.LatencyStored.MaxSeconds >= 0 {
		t.Fatalf("confirmation %+v latency %+v", report, report.LatencyStored)
	}
	for _, diff := range report.Differences {
		if diff.Kind == "mismatch" && diff.Confirmed != "fillwire" {
			t.Fatalf("difference %+v: fillwire's observation is the confirmed one", diff)
		}
	}
	if report.ExpectedLastSession != "2026-11-27" || report.Coverage.Expected != 4 || report.Coverage.FillwireMissing != 0 {
		t.Fatalf("coverage %+v", report.Coverage)
	}
}

// A whole session the stored table lacks is reported per date (the US
// 2026-11-27 half day), and the bars fillwire holds for it are recovery.
// A weekday neither side has is a non-session (2026-11-26 Thanksgiving).
func TestCompareReportsAMissingStoredSession(t *testing.T) {
	aapl, msft := us("AAPL"), us("MSFT")
	start := time.Date(2026, 11, 29, 22, 0, 0, 0, time.UTC) // Monday 07:00 KST
	mine := append(bars(aapl, SourceKIS, "2026-11-24", "2026-11-25", "2026-11-27"), bars(msft, SourceKIS, "2026-11-24", "2026-11-25", "2026-11-27")...)
	at := time.Date(2026, 11, 26, 0, 0, 0, 0, time.UTC)
	var rows []StoredBar
	for _, bar := range mine {
		if bar.Date != "2026-11-27" {
			rows = append(rows, stored(bar, at))
		}
	}
	run := okRun(aapl, msft)
	run.StartedAt = start
	report := Compare(MarketUS, "2026-11-24", "2026-11-27", run, mine, rows, nil)
	if report.ExpectedLastSession != "2026-11-27" {
		t.Fatalf("expected last session %s", report.ExpectedLastSession)
	}
	if strings.Join(report.NonSessionDates, ",") != "2026-11-26" || strings.Join(report.SessionDates, ",") != "2026-11-24,2026-11-25,2026-11-27" {
		t.Fatalf("sessions %v non-sessions %v", report.SessionDates, report.NonSessionDates)
	}
	if report.Coverage.StoredMissing != 2 || report.Coverage.StoredMissingByDate["2026-11-27"] != 2 ||
		report.Coverage.RecoveredByFillwire != 2 || report.Coverage.FillwireMissing != 0 || !report.QualityOK {
		t.Fatalf("coverage %+v ok %v %v", report.Coverage, report.QualityOK, report.Problems)
	}
}

// fillwire's own gaps fail the run: a target without bars, a failed target,
// a missing expected session, or nothing compared at all.
func TestCompareFailsOnFillwireGaps(t *testing.T) {
	samsung, hynix := kr("005930"), kr("000660")
	mine := fetchedAt(bars(samsung, SourceKIS, "2026-11-26", "2026-11-27"), krStart)
	at := time.Date(2026, 11, 28, 0, 0, 0, 0, time.UTC)
	rows := []StoredBar{stored(mine[0], at), stored(mine[1], at), stored(bars(hynix, SourceKIS, "2026-11-27")[0], at)}

	// hynix produced no bar without failing (an empty answer).
	report := Compare(MarketKR, "2026-11-26", "2026-11-27", okRun(samsung, hynix), mine, rows, nil)
	if report.QualityOK || report.Coverage.FillwireMissing != 2 || report.Coverage.FillwireMissingByDate["2026-11-27"] != 1 ||
		strings.Join(report.TargetsWithoutBars, ",") != "000660" {
		t.Fatalf("report %+v", report.Coverage)
	}
	// Exempting it (a new listing) restores the run.
	if exempt := Compare(MarketKR, "2026-11-26", "2026-11-27", okRun(samsung, hynix), mine, rows, []string{"000660"}); !exempt.QualityOK {
		t.Fatalf("exempt run failed: %v", exempt.Problems)
	}
	// A failed target fails the run.
	failedRun := okRun(samsung, hynix)
	failedRun.Status, failedRun.FailedSymbols = "partial", []Failure{{Symbol: "000660", ErrorClass: "fetch_error"}}
	if got := Compare(MarketKR, "2026-11-26", "2026-11-27", failedRun, mine, rows, []string{"000660"}); got.QualityOK {
		t.Fatal("a run with a failed target passed")
	}
	// The newest expected session missing on the fillwire side.
	older := mine[:1]
	if got := Compare(MarketKR, "2026-11-26", "2026-11-27", okRun(samsung), older, rows, nil); got.QualityOK || got.Coverage.FillwireMissingByDate["2026-11-27"] != 1 {
		t.Fatalf("missing newest session passed: %+v", got.Coverage)
	}
	// An ok run with zero bars and an empty stored side compares nothing.
	if got := Compare(MarketKR, "2026-11-30", "2026-11-30", okRun(samsung), nil, nil, nil); got.QualityOK || got.Coverage.Expected != 0 {
		t.Fatalf("an empty comparison passed: %+v", got)
	}
	// A run with a job error never passes.
	jobFailed := okRun(samsung)
	jobFailed.JobError = "database_unavailable"
	if got := Compare(MarketKR, "2026-11-26", "2026-11-27", jobFailed, mine, rows, nil); got.QualityOK || got.RunStatus != "failed" {
		t.Fatalf("a failed run passed: %+v", got)
	}
}

func TestExpectedLastSession(t *testing.T) {
	for _, c := range []struct {
		market Market
		at     time.Time
		want   string
	}{
		{MarketKR, time.Date(2026, 11, 30, 7, 30, 0, 0, time.UTC), "2026-11-27"},  // Mon 16:30 KST
		{MarketKR, time.Date(2026, 11, 30, 22, 10, 0, 0, time.UTC), "2026-11-30"}, // Tue 07:10 KST
		{MarketUS, time.Date(2026, 11, 30, 22, 0, 0, 0, time.UTC), "2026-11-30"},  // Tue 07:00 KST
		{MarketCrypto, time.Date(2026, 11, 30, 0, 5, 0, 0, time.UTC), "2026-11-29"},
	} {
		if got := ExpectedLastSession(c.market, c.at); got != c.want {
			t.Errorf("ExpectedLastSession(%s, %s) = %s, want %s", c.market, c.at, got, c.want)
		}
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

// Targets and failures are written in bounded chunk lines: a large universe
// never produces a line the reader refuses, and a run whose chunks do not add
// up is not complete.
func TestRunRecordIsChunked(t *testing.T) {
	var buffer bytes.Buffer
	sink := NewJSONLSink(&buffer, "big")
	targets := make([]Target, 0, 17000)
	for index := range 17000 {
		targets = append(targets, Target{Market: MarketUS, Symbol: strings.Repeat("A", 10) + string(rune('A'+index%26)) + strings.Repeat("B", index%5), Partition: "NASD"})
	}
	if err := sink.WriteRun(RunRecord{Market: MarketUS, Status: "ok", Targets: targets,
		FailedSymbols: []Failure{{Symbol: "X", ErrorClass: "fetch_error"}}}); err != nil || sink.Flush() != nil {
		t.Fatal(err)
	}
	for _, line := range bytes.Split(buffer.Bytes(), []byte("\n")) {
		if len(line) > 256*1024 {
			t.Fatalf("a %d-byte line", len(line))
		}
	}
	file, err := ReadShadow(bytes.NewReader(buffer.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	run, _, err := file.Run(MarketUS, "big")
	if err != nil || len(run.Targets) != 17000 || len(run.FailedSymbols) != 1 {
		t.Fatalf("run %d targets %d failures, err %v", len(run.Targets), len(run.FailedSymbols), err)
	}
	// Drop one chunk line: the run is incomplete and is not selected.
	lines := bytes.Split(buffer.Bytes(), []byte("\n"))
	truncated := bytes.Join(append(append([][]byte{}, lines[:1]...), lines[2:]...), []byte("\n"))
	file, err = ReadShadow(bytes.NewReader(truncated))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := file.Run(MarketUS, "big"); !errors.Is(err, ErrNoRun) {
		t.Fatalf("an incomplete run was selected: %v", err)
	}
}
