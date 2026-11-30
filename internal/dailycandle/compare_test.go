package dailycandle

import (
	"bytes"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/marketminute"
)

// testCalendar is the operator calendar the compare tests read: Thanksgiving
// 2026-11-26 closed, 2026-11-27 closing at 13:00 ET, and a KRX holiday.
func testCalendar(t *testing.T) *marketminute.Calendar {
	t.Helper()
	calendar, err := marketminute.LoadCalendar([]byte(`{"kr_closed":["2026-11-25"],"us_closed":["2026-11-26"],"us_early_close":{"2026-11-27":"13:00"}}`))
	if err != nil {
		t.Fatal(err)
	}
	return calendar
}

func sessionsFor(t *testing.T, market Market) Sessions {
	if market == MarketCrypto {
		return Sessions{Market: market}
	}
	return Sessions{Market: market, Calendar: testCalendar(t)}
}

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

// Quality first: differences from the stored (Python) rows are reported and
// do not fail the run; the stored side's confirmation is unknown.
func TestCompareReportsAgreementWithoutFailing(t *testing.T) {
	target := kr("005930")
	mine := fetchedAt(bars(target, SourceKIS, "2026-11-23", "2026-11-24", "2026-11-26", "2026-11-27"), krStart)
	theirs := bars(target, SourceKIS, "2026-11-23", "2026-11-24", "2026-11-26", "2026-11-27")
	theirs[0].Open = "1"                             // same number, other scale
	theirs[1].Close = "1.5000000000000000000001"     // rounds to the same float64
	theirs[2].High, theirs[2].Volume = "2.5", "11.0" // differs
	theirs[3].Source = SourceYahooFallback           // other source
	// Stored rows were first received at 16:00 KST on their date, before the
	// 20:00 KST settle. fillwire fetched them all after settle.
	var rows []StoredBar
	for _, bar := range theirs {
		day, _ := time.Parse("2006-01-02", bar.Date)
		rows = append(rows, stored(bar, day.Add(7*time.Hour)))
	}
	report := Compare(sessionsFor(t, MarketKR), "2026-11-23", "2026-11-27", okRun(target), mine, rows, nil)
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
	if report.FillwireConfirmed != 4 || report.StoredReceivedAfterSettle != 0 || report.LatencyStored.MaxSeconds >= 0 {
		t.Fatalf("confirmation %+v latency %+v", report, report.LatencyStored)
	}
	for _, diff := range report.Differences {
		if diff.Kind == "mismatch" && (!diff.FillwireConfirmed || diff.StoredConfirmed != "unknown") {
			t.Fatalf("difference %+v: the stored side's confirmation is unknown", diff)
		}
	}
	// 2026-11-25 is a KRX holiday in the calendar: not a session.
	if strings.Join(report.SessionDates, ",") != "2026-11-23,2026-11-24,2026-11-26,2026-11-27" ||
		report.ExpectedLastSession != "2026-11-27" || report.Coverage.Expected != 4 || report.Coverage.FillwireMissing != 0 {
		t.Fatalf("sessions %v coverage %+v", report.SessionDates, report.Coverage)
	}
}

// A whole session the stored table lacks is reported per date (the US
// 2026-11-27 half day), and the bars fillwire holds for it are recovery.
// Thanksgiving 2026-11-26 is a calendar holiday, not expected.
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
	report := Compare(sessionsFor(t, MarketUS), "2026-11-24", "2026-11-27", run, mine, rows, nil)
	if report.ExpectedLastSession != "2026-11-27" || strings.Join(report.SessionDates, ",") != "2026-11-24,2026-11-25,2026-11-27" {
		t.Fatalf("expected %s sessions %v", report.ExpectedLastSession, report.SessionDates)
	}
	if report.Coverage.StoredMissing != 2 || report.Coverage.StoredMissingByDate["2026-11-27"] != 2 ||
		report.Coverage.RecoveredByFillwire != 2 || report.Coverage.FillwireMissing != 0 || !report.QualityOK {
		t.Fatalf("coverage %+v ok %v %v", report.Coverage, report.QualityOK, report.Problems)
	}
}

// Crypto has no holiday: the last closed bucket is expected even when both
// sides lack it.
func TestCompareCryptoExpectsEveryClosedDay(t *testing.T) {
	btc := crypto("KRW-BTC")
	start := time.Date(2026, 11, 30, 0, 5, 0, 0, time.UTC) // 09:05 KST: 11-29 closed
	mine := bars(btc, SourceUpbit, "2026-11-27", "2026-11-28")
	var rows []StoredBar
	for _, bar := range mine {
		rows = append(rows, stored(bar, time.Date(2026, 11, 29, 0, 1, 0, 0, time.UTC)))
	}
	run := okRun(btc)
	run.StartedAt = start
	report := Compare(sessionsFor(t, MarketCrypto), "2026-11-27", "2026-11-29", run, mine, rows, nil)
	if report.QualityOK || report.Coverage.FillwireMissingByDate["2026-11-29"] != 1 || report.Coverage.StoredMissingByDate["2026-11-29"] != 1 {
		t.Fatalf("a closed bucket missing on both sides passed: %+v", report.Coverage)
	}
}

// An open crypto row occupies the key: it is a stored gap, but an INSERT
// cannot fill it, so it is blocked, not recovered.
func TestCompareCountsOpenRowsAsBlocked(t *testing.T) {
	btc := crypto("KRW-BTC")
	mine := bars(btc, SourceUpbit, "2026-11-28", "2026-11-29")
	open := false
	rows := []StoredBar{
		stored(mine[0], time.Date(2026, 11, 29, 0, 1, 0, 0, time.UTC)),
		{Bar: mine[1], IngestedAt: time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC), Closed: &open},
	}
	run := okRun(btc)
	run.StartedAt = time.Date(2026, 11, 30, 0, 5, 0, 0, time.UTC)
	report := Compare(sessionsFor(t, MarketCrypto), "2026-11-28", "2026-11-29", run, mine, rows, nil)
	if report.Coverage.BlockedByOpenRow != 1 || report.Coverage.RecoveredByFillwire != 0 || report.Coverage.StoredMissing != 1 ||
		len(report.Coverage.BlockedByOpenRowKeys) != 1 || report.Matched != 1 || !report.QualityOK {
		t.Fatalf("coverage %+v matched %d", report.Coverage, report.Matched)
	}
}

// -expect-empty relaxes coverage only: a newly listed pair's closed candle
// whose key holds an open row is still counted as blocked.
func TestBlockedRowsCountForExemptTargets(t *testing.T) {
	btc, fresh := crypto("KRW-BTC"), crypto("KRW-NEW")
	mine := append(bars(btc, SourceUpbit, "2026-11-28", "2026-11-29"), bars(fresh, SourceUpbit, "2026-11-29")...)
	open := false
	at := time.Date(2026, 11, 29, 0, 1, 0, 0, time.UTC)
	rows := []StoredBar{stored(mine[0], at), stored(mine[1], at),
		{Bar: mine[2], IngestedAt: time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC), Closed: &open}}
	run := okRun(btc, fresh)
	run.StartedAt = time.Date(2026, 11, 30, 0, 5, 0, 0, time.UTC)
	report := Compare(sessionsFor(t, MarketCrypto), "2026-11-28", "2026-11-29", run, mine, rows, []string{"KRW-NEW"})
	if report.Coverage.BlockedByOpenRow != 1 || len(report.Coverage.BlockedByOpenRowKeys) != 1 ||
		report.Coverage.BlockedByOpenRowKeys[0] != "KRW-NEW|upbit_krw|2026-11-29" {
		t.Fatalf("an exempt target's blocked key was skipped: %+v", report.Coverage)
	}
}

// A bucket that closed during the run (the 09:00 KST rollover) is after the
// run-start cutoff, so it is not an expected session; its candle's key held
// by an open row is still blocked, counted once.
func TestBlockedRowsIncludeBucketsClosedDuringTheRun(t *testing.T) {
	fresh := crypto("KRW-NEW")
	mine := bars(fresh, SourceUpbit, "2026-11-28", "2026-11-29")
	open := false
	at := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	rows := []StoredBar{stored(mine[0], at), {Bar: mine[1], IngestedAt: at, Closed: &open}}
	run := okRun(fresh)
	run.StartedAt = time.Date(2026, 11, 29, 23, 59, 0, 0, time.UTC) // 08:59 KST 11-30: 11-29 still open
	report := Compare(sessionsFor(t, MarketCrypto), "2026-11-28", "2026-11-29", run, mine, rows, []string{"KRW-NEW"})
	if strings.Join(report.SessionDates, ",") != "2026-11-28" {
		t.Fatalf("sessions %v: coverage must keep the run-start cutoff", report.SessionDates)
	}
	if report.Coverage.BlockedByOpenRow != 1 || len(report.Coverage.BlockedByOpenRowKeys) != 1 ||
		report.Coverage.BlockedByOpenRowKeys[0] != "KRW-NEW|upbit_krw|2026-11-29" {
		t.Fatalf("blocked %+v", report.Coverage)
	}
}

// The US settle is the calendar's close: 13:00 ET on 2026-11-27, so a 14:00
// ET fetch is an hour after settle and confirmed.
func TestCompareUsesTheEarlyClose(t *testing.T) {
	aapl := us("AAPL")
	mine := fetchedAt(bars(aapl, SourceKIS, "2026-11-27"), time.Date(2026, 11, 27, 19, 0, 0, 0, time.UTC))
	run := okRun(aapl)
	run.StartedAt = time.Date(2026, 11, 27, 19, 0, 0, 0, time.UTC)
	report := Compare(sessionsFor(t, MarketUS), "2026-11-27", "2026-11-27", run, mine, nil, nil)
	if report.FillwireConfirmed != 1 || report.LatencyFillwire.MinSeconds != 3600 || report.ExpectedLastSession != "2026-11-27" {
		t.Fatalf("early close: confirmed %d latency %+v expected %s", report.FillwireConfirmed, report.LatencyFillwire, report.ExpectedLastSession)
	}
}

// fillwire's own gaps fail the run: a target without bars, a failed target,
// a missing expected session, or nothing compared at all.
func TestCompareFailsOnFillwireGaps(t *testing.T) {
	samsung, hynix := kr("005930"), kr("000660")
	sessions := sessionsFor(t, MarketKR)
	mine := fetchedAt(bars(samsung, SourceKIS, "2026-11-26", "2026-11-27"), krStart)
	at := time.Date(2026, 11, 28, 0, 0, 0, 0, time.UTC)
	rows := []StoredBar{stored(mine[0], at), stored(mine[1], at), stored(bars(hynix, SourceKIS, "2026-11-27")[0], at)}

	// hynix produced no bar without failing (an empty answer).
	report := Compare(sessions, "2026-11-26", "2026-11-27", okRun(samsung, hynix), mine, rows, nil)
	if report.QualityOK || report.Coverage.FillwireMissing != 2 || report.Coverage.FillwireMissingByDate["2026-11-27"] != 1 ||
		strings.Join(report.TargetsWithoutBars, ",") != "000660" {
		t.Fatalf("report %+v", report.Coverage)
	}
	// Exempting it (a new listing) restores the run.
	if exempt := Compare(sessions, "2026-11-26", "2026-11-27", okRun(samsung, hynix), mine, rows, []string{"000660"}); !exempt.QualityOK {
		t.Fatalf("exempt run failed: %v", exempt.Problems)
	}
	// A failed target fails the run.
	failedRun := okRun(samsung, hynix)
	failedRun.Status, failedRun.FailedSymbols = "partial", []Failure{{Symbol: "000660", ErrorClass: "fetch_error"}}
	if got := Compare(sessions, "2026-11-26", "2026-11-27", failedRun, mine, rows, []string{"000660"}); got.QualityOK {
		t.Fatal("a run with a failed target passed")
	}
	// The newest expected session missing on the fillwire side.
	if got := Compare(sessions, "2026-11-26", "2026-11-27", okRun(samsung), mine[:1], rows, nil); got.QualityOK || got.Coverage.FillwireMissingByDate["2026-11-27"] != 1 {
		t.Fatalf("missing newest session passed: %+v", got.Coverage)
	}
	// Nothing expected in range (the run's own trading day is not closed).
	if got := Compare(sessions, "2026-11-30", "2026-11-30", okRun(samsung), nil, nil, nil); got.QualityOK || got.Coverage.Expected != 0 {
		t.Fatalf("an empty comparison passed: %+v", got)
	}
	// A run with a job error never passes.
	jobFailed := okRun(samsung)
	jobFailed.JobError = "database_unavailable"
	if got := Compare(sessions, "2026-11-26", "2026-11-27", jobFailed, mine, rows, nil); got.QualityOK || got.RunStatus != "failed" {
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
		{MarketKR, time.Date(2026, 11, 26, 7, 30, 0, 0, time.UTC), "2026-11-24"},  // Thu: 11-25 is a KRX holiday
		{MarketUS, time.Date(2026, 11, 30, 22, 0, 0, 0, time.UTC), "2026-11-30"},  // Tue 07:00 KST
		{MarketUS, time.Date(2026, 11, 27, 18, 30, 0, 0, time.UTC), "2026-11-27"}, // after the 13:00 ET early close
		{MarketUS, time.Date(2026, 11, 27, 17, 30, 0, 0, time.UTC), "2026-11-25"}, // before it; 11-26 closed
		{MarketCrypto, time.Date(2026, 11, 30, 0, 5, 0, 0, time.UTC), "2026-11-29"},
	} {
		if got := sessionsFor(t, c.market).ExpectedLastSession(c.at); got != c.want {
			t.Errorf("ExpectedLastSession(%s, %s) = %s, want %s", c.market, c.at, got, c.want)
		}
	}
}

func TestSettle(t *testing.T) {
	cases := []struct {
		market Market
		date   string
		want   time.Time
	}{
		{MarketKR, "2026-11-27", time.Date(2026, 11, 27, 11, 0, 0, 0, time.UTC)},    // 20:00 KST
		{MarketUS, "2026-11-25", time.Date(2026, 11, 25, 21, 0, 0, 0, time.UTC)},    // 16:00 EST
		{MarketUS, "2026-11-27", time.Date(2026, 11, 27, 18, 0, 0, 0, time.UTC)},    // 13:00 EST early close
		{MarketCrypto, "2026-11-27", time.Date(2026, 11, 28, 0, 0, 0, 0, time.UTC)}, // next UTC midnight
	}
	for _, c := range cases {
		got, ok := sessionsFor(t, c.market).Settle(c.date)
		if !ok || !got.Equal(c.want) {
			t.Errorf("Settle(%s, %s) = %s, want %s", c.market, c.date, got, c.want)
		}
	}
	if _, ok := sessionsFor(t, MarketUS).Settle("2026-11-26"); ok {
		t.Error("a closed day has a settle")
	}
	if err := (Sessions{Market: MarketUS}).Validate(); !errors.Is(err, ErrNoCalendar) {
		t.Errorf("US without a calendar: %v", err)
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

func writeRun(t *testing.T, buffer *bytes.Buffer, runID string, market Market, bars []Bar, targets []Target) {
	t.Helper()
	sink := NewJSONLSink(buffer, runID)
	if err := sink.WriteBars(bars); err != nil {
		t.Fatal(err)
	}
	if err := sink.WriteRun(RunRecord{Market: market, Status: "ok", Targets: targets}); err != nil || sink.Flush() != nil {
		t.Fatal(err)
	}
}

// A shadow file holds exactly one completed run: two runs, or a run without
// its closing record, are refused.
func TestReadRunNeedsExactlyOneCompletedRun(t *testing.T) {
	target := kr("005930")
	var one bytes.Buffer
	writeRun(t, &one, "r1", MarketKR, bars(target, SourceKIS, "2026-11-27"), []Target{target})
	run, got, err := ReadRun(bytes.NewReader(one.Bytes()))
	if err != nil || run.RunID != "r1" || len(got) != 1 || len(run.Targets) != 1 {
		t.Fatalf("run %+v bars %d err %v", run, len(got), err)
	}
	var two bytes.Buffer
	two.Write(one.Bytes())
	writeRun(t, &two, "r2", MarketKR, nil, []Target{target})
	if _, _, err := ReadRun(&two); !errors.Is(err, ErrMixedRun) {
		t.Fatalf("two runs: %v", err)
	}
	var unfinished bytes.Buffer
	sink := NewJSONLSink(&unfinished, "r3")
	_ = sink.WriteBars(bars(target, SourceKIS, "2026-11-27"))
	_ = sink.Flush()
	if _, _, err := ReadRun(&unfinished); !errors.Is(err, ErrNoRun) {
		t.Fatalf("unfinished run: %v", err)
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
	run, _, err := ReadRun(bytes.NewReader(buffer.Bytes()))
	if err != nil || len(run.Targets) != 17000 || len(run.FailedSymbols) != 1 {
		t.Fatalf("run %d targets %d failures, err %v", len(run.Targets), len(run.FailedSymbols), err)
	}
	// Drop one chunk line: the run is incomplete.
	lines := bytes.Split(buffer.Bytes(), []byte("\n"))
	truncated := bytes.Join(append(append([][]byte{}, lines[:1]...), lines[2:]...), []byte("\n"))
	if _, _, err := ReadRun(bytes.NewReader(truncated)); !errors.Is(err, ErrNoRun) {
		t.Fatalf("an incomplete run was read: %v", err)
	}
}
