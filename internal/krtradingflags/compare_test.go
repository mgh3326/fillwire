package krtradingflags

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

var (
	windowFrom = time.Date(2026, 12, 21, 7, 0, 0, 0, time.UTC)
	windowTo   = time.Date(2026, 12, 21, 8, 0, 0, 0, time.UTC)
	window     = CompareWindow{From: windowFrom, To: windowTo}
)

func sampleRow(symbol, category, state, source string, observedAt time.Time) Row {
	return Row{
		Symbol: symbol, Category: category, State: state, Source: source, ObservedAt: observedAt,
		RawCode: strPtr("Y"), EffectiveDate: strPtr("2026-06-10"), ReasonCode: strPtr("6045"),
	}
}

func TestCompareRowsParityNeedsBothSidesAndCoverage(t *testing.T) {
	at := windowFrom.Add(time.Minute)
	rows := []Row{
		sampleRow("005930", CategoryTradingHalt, "halted", SourceNaverIntraday, at),
		sampleRow("005930", CategoryManagement, "designated", SourceNaverIntraday, at),
		sampleRow("224060", CategoryMarketAlert, "caution", SourceNaverIntraday, at),
	}
	report := CompareRows(rows, rows, window, []string{SourceNaverIntraday})
	if !report.Parity || !report.CoverageComplete || report.Inconclusive {
		t.Fatalf("self compare report %+v", report)
	}
	if report.ReferenceRows != 3 || report.CandidateRows != 3 {
		t.Fatalf("counts %+v", report)
	}
	if len(report.PythonOnly) != 0 || len(report.GoOnly) != 0 || len(report.Differences) != 0 {
		t.Fatalf("unexpected diffs %+v", report)
	}
	if len(report.Coverage) != 1 || report.Coverage[0].Source != SourceNaverIntraday ||
		report.Coverage[0].ReferenceRows != 3 || report.Coverage[0].CandidateRows != 3 || !report.Coverage[0].Complete {
		t.Fatalf("coverage %+v", report.Coverage)
	}

	empty := CompareRows(nil, nil, window, []string{SourceKISMaster, SourceNaverIntraday})
	if empty.Parity || empty.CoverageComplete || !empty.Inconclusive {
		t.Fatalf("empty compare must be inconclusive: %+v", empty)
	}

	partial := CompareRows(rows, rows, window, []string{SourceKISMaster, SourceNaverIntraday})
	if partial.Parity || partial.CoverageComplete || !partial.Inconclusive {
		t.Fatalf("missing source must be inconclusive: %+v", partial)
	}
	if partial.Coverage[0].Complete || !partial.Coverage[1].Complete {
		t.Fatalf("coverage complete flags %+v", partial.Coverage)
	}
}

func TestCompareRowsReportsKeysAndFieldDifferences(t *testing.T) {
	at := windowFrom.Add(time.Minute)
	reference := []Row{
		sampleRow("005930", CategoryTradingHalt, "halted", SourceNaverIntraday, at),
		sampleRow("005931", CategoryManagement, "designated", SourceNaverIntraday, at),
	}
	candidateRow := Row{
		Symbol: "005930", Category: CategoryTradingHalt, State: "none", Source: SourceKISMaster,
		RawCode: strPtr("N"), ReasonCode: nil, EffectiveDate: nil, ObservedAt: at.Add(30 * time.Second),
	}
	candidate := []Row{
		candidateRow,
		sampleRow("005932", CategoryTradingHalt, "halted", SourceNaverIntraday, at),
	}
	report := CompareRows(reference, candidate, window, []string{SourceNaverIntraday, SourceKISMaster})
	if report.Parity {
		t.Fatalf("report %+v", report)
	}
	if !reflect.DeepEqual(report.PythonOnly, []RowKey{{Symbol: "005931", Category: CategoryManagement}}) {
		t.Fatalf("python_only %+v", report.PythonOnly)
	}
	if !reflect.DeepEqual(report.GoOnly, []RowKey{{Symbol: "005932", Category: CategoryTradingHalt}}) {
		t.Fatalf("go_only %+v", report.GoOnly)
	}
	if len(report.Differences) != 1 || report.Differences[0].Symbol != "005930" || report.Differences[0].Category != CategoryTradingHalt {
		t.Fatalf("differences %+v", report.Differences)
	}
	fields := map[string][2]any{}
	for _, field := range report.Differences[0].Fields {
		fields[field.Field] = [2]any{field.Reference, field.Candidate}
	}
	wantFields := []string{"state", "raw_code", "reason_code", "effective_date", "source"}
	if len(fields) != len(wantFields) {
		t.Fatalf("fields %+v", fields)
	}
	for _, name := range wantFields {
		if _, ok := fields[name]; !ok {
			t.Fatalf("field %s missing from %+v", name, fields)
		}
	}
	if fields["state"] != [2]any{"halted", "none"} || fields["raw_code"] != [2]any{"Y", "N"} {
		t.Fatalf("field values %+v", fields)
	}
}

func TestCompareRowsIgnoresObservedAtValueButFiltersWindow(t *testing.T) {
	reference := []Row{sampleRow("005930", CategoryTradingHalt, "halted", SourceNaverIntraday, windowFrom)}
	candidate := []Row{sampleRow("005930", CategoryTradingHalt, "halted", SourceNaverIntraday, windowTo.Add(-time.Second))}
	if report := CompareRows(reference, candidate, window, []string{SourceNaverIntraday}); !report.Parity {
		t.Fatalf("observed_at value changed parity: %+v", report)
	}
	outside := []Row{sampleRow("005930", CategoryTradingHalt, "halted", SourceNaverIntraday, windowTo)}
	report := CompareRows(reference, outside, window, []string{SourceNaverIntraday})
	if report.CandidateRows != 0 || report.CandidateOutsideWindow != 1 || report.Parity || report.CoverageComplete || report.Inconclusive {
		t.Fatalf("window boundary report %+v", report)
	}
	if !reflect.DeepEqual(report.PythonOnly, []RowKey{{Symbol: "005930", Category: CategoryTradingHalt}}) {
		t.Fatalf("window boundary python_only %+v", report.PythonOnly)
	}
	before := []Row{sampleRow("005930", CategoryTradingHalt, "halted", SourceNaverIntraday, windowFrom.Add(-time.Nanosecond))}
	if report := CompareRows(before, nil, window, []string{SourceNaverIntraday}); report.ReferenceRows != 0 || report.ReferenceOutsideWindow != 1 {
		t.Fatalf("row before window kept: %+v", report)
	}
}

// TestCompareRowsWindowEdgesAreHalfOpen pins the [From, To) contract at both
// edges without PostgreSQL: a row exactly at From is in, a row exactly at To is
// out, and a row one nanosecond either side of an edge follows the same rule.
// Rows outside the window are counted as outside_window on their own side and
// are neither matched nor missing, so they never change parity.
func TestCompareRowsWindowEdgesAreHalfOpen(t *testing.T) {
	before := sampleRow("000001", CategoryManagement, "none", SourceNaverIntraday, windowFrom.Add(-time.Nanosecond))
	atFrom := sampleRow("000002", CategoryMarketAlert, "caution", SourceNaverIntraday, windowFrom)
	justBeforeTo := sampleRow("000003", CategoryTradingHalt, "halted", SourceNaverIntraday, windowTo.Add(-time.Nanosecond))
	atTo := sampleRow("000004", CategoryTradingHalt, "halted", SourceNaverIntraday, windowTo)
	after := sampleRow("000005", CategoryTradingHalt, "halted", SourceNaverIntraday, windowTo.Add(time.Nanosecond))
	all := []Row{before, atFrom, justBeforeTo, atTo, after}
	inOnly := []Row{atFrom, justBeforeTo}
	sources := []string{SourceNaverIntraday}

	// Identical sides: the two in-window rows match; the three outside rows
	// are counted on their side only.
	report := CompareRows(all, all, window, sources)
	if !report.Parity || report.Inconclusive || !report.CoverageComplete {
		t.Fatalf("identical edge rows not parity: %+v", report)
	}
	if report.ReferenceRows != 2 || report.ReferenceOutsideWindow != 3 || report.CandidateRows != 2 || report.CandidateOutsideWindow != 3 {
		t.Fatalf("edge counters %+v", report)
	}

	// Outside rows present on one side only are neither missing nor extra.
	if report := CompareRows(all, inOnly, window, sources); !report.Parity || len(report.PythonOnly) != 0 || report.ReferenceOutsideWindow != 3 || report.CandidateOutsideWindow != 0 {
		t.Fatalf("outside reference rows counted as missing: %+v", report)
	}
	if report := CompareRows(inOnly, all, window, sources); !report.Parity || len(report.GoOnly) != 0 || report.CandidateOutsideWindow != 3 {
		t.Fatalf("outside candidate rows counted as extra: %+v", report)
	}

	// One nanosecond across each edge moves both rows out of the window, so
	// the in-window reference rows become python_only and nothing is counted
	// as go_only.
	shifted := []Row{
		sampleRow("000002", CategoryMarketAlert, "caution", SourceNaverIntraday, windowFrom.Add(-time.Nanosecond)),
		sampleRow("000003", CategoryTradingHalt, "halted", SourceNaverIntraday, windowTo),
	}
	report = CompareRows(inOnly, shifted, window, sources)
	wantMissing := []RowKey{{Symbol: "000002", Category: CategoryMarketAlert}, {Symbol: "000003", Category: CategoryTradingHalt}}
	if report.Parity || !reflect.DeepEqual(report.PythonOnly, wantMissing) || len(report.GoOnly) != 0 || report.CandidateRows != 0 || report.CandidateOutsideWindow != 2 {
		t.Fatalf("edge-shifted rows %+v", report)
	}
}

func TestCompareRowsScopesKeysAndCountsToRequestedSources(t *testing.T) {
	at := windowFrom.Add(time.Minute)
	naverRows := []Row{
		sampleRow("005930", CategoryTradingHalt, "halted", SourceNaverIntraday, at),
		sampleRow("005930", CategoryManagement, "designated", SourceNaverIntraday, at),
	}
	// The reference also holds the morning KIS baseline; a single-source Naver
	// compare must not report its rows as Python-only.
	kisRows := []Row{
		sampleRow("224060", CategoryDelistingTrade, "none", SourceKISMaster, at),
		sampleRow("005930", CategoryMarketAlert, "caution", SourceKISMaster, at),
	}
	report := CompareRows(append(append([]Row{}, naverRows...), kisRows...), naverRows, window, []string{SourceNaverIntraday})
	if !report.Parity || !report.CoverageComplete || report.Inconclusive {
		t.Fatalf("single-source compare failed on mixed reference: %+v", report)
	}
	if report.ReferenceRows != 2 || report.CandidateRows != 2 {
		t.Fatalf("mixed-source counts %+v", report)
	}
	if len(report.PythonOnly) != 0 || len(report.GoOnly) != 0 || len(report.Differences) != 0 {
		t.Fatalf("unrequested source leaked into keys: %+v", report)
	}
	if len(report.Coverage) != 1 || report.Coverage[0].ReferenceRows != 2 || report.Coverage[0].CandidateRows != 2 || !report.Coverage[0].Complete {
		t.Fatalf("coverage %+v", report.Coverage)
	}

	both := CompareRows(append(append([]Row{}, naverRows...), kisRows...), naverRows, window, []string{SourceNaverIntraday, SourceKISMaster})
	if both.Parity || both.CoverageComplete {
		t.Fatalf("missing KIS candidate must not be parity: %+v", both)
	}
	wantMissing := []RowKey{
		{Symbol: "005930", Category: CategoryMarketAlert},
		{Symbol: "224060", Category: CategoryDelistingTrade},
	}
	if !reflect.DeepEqual(both.PythonOnly, wantMissing) {
		t.Fatalf("both-source python_only %+v", both.PythonOnly)
	}
}

func TestCompareRowsCountsOutsideWindowOnlyForRequestedSources(t *testing.T) {
	at := windowFrom.Add(time.Minute)
	outside := windowTo.Add(time.Hour)
	reference := []Row{sampleRow("005930", CategoryTradingHalt, "halted", SourceNaverIntraday, at)}
	candidate := []Row{
		sampleRow("005930", CategoryTradingHalt, "halted", SourceNaverIntraday, outside),
		sampleRow("224060", CategoryDelistingTrade, "none", SourceKISMaster, outside),
	}
	report := CompareRows(reference, candidate, window, []string{SourceNaverIntraday})
	if report.CandidateOutsideWindow != 1 || report.CandidateRows != 0 {
		t.Fatalf("outside-window counts %+v", report)
	}
	if report.Parity || report.CoverageComplete || report.Inconclusive {
		t.Fatalf("out-of-window capture report %+v", report)
	}
}

func TestCompareRowsTreatsNullAndEmptyRawCodeAsDifferent(t *testing.T) {
	at := windowFrom.Add(time.Minute)
	reference := Row{Symbol: "005930", Category: CategoryTradingHalt, State: "none", Source: SourceKISMaster, ObservedAt: at}
	candidate := reference
	candidate.RawCode = strPtr("")
	report := CompareRows([]Row{reference}, []Row{candidate}, window, []string{SourceKISMaster})
	if len(report.Differences) != 1 || len(report.Differences[0].Fields) != 1 || report.Differences[0].Fields[0].Field != "raw_code" {
		t.Fatalf("differences %+v", report.Differences)
	}
}

func TestDryRunOutputRoundTripsThroughCompare(t *testing.T) {
	summary, err := SyncNaverIntraday(context.Background(), fixtureFetcher(t), newFakeWriter(), testObservedAt, DefaultNaverPageSize, true)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(summary)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "naver-dry-run.json")
	if err := os.WriteFile(path, encoded, 0o600); err != nil {
		t.Fatal(err)
	}
	rows, err := LoadDryRunRows(path)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(rows, summary.Rows) {
		t.Fatalf("loaded rows differ: %+v", rows)
	}
	sources := RowSources(rows)
	if !reflect.DeepEqual(sources, []string{SourceNaverIntraday}) {
		t.Fatalf("sources %v", sources)
	}
	compareWindow := CompareWindow{From: testObservedAt.Add(-time.Minute), To: testObservedAt.Add(time.Minute)}
	report := CompareRows(summary.Rows, rows, compareWindow, sources)
	if !report.Parity || !report.CoverageComplete || report.Inconclusive {
		t.Fatalf("dry-run parity report %+v", report)
	}
}

func TestLoadDryRunRowsRefusesBadFiles(t *testing.T) {
	dir := t.TempDir()
	write := func(name, content string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	writeSummary, err := SyncNaverIntraday(context.Background(), fixtureFetcher(t), newFakeWriter(), testObservedAt, DefaultNaverPageSize, false)
	if err != nil {
		t.Fatal(err)
	}
	writeEncoded, err := json.Marshal(writeSummary)
	if err != nil {
		t.Fatal(err)
	}
	cases := map[string]struct {
		path   string
		reason string
	}{
		"missing file": {filepath.Join(dir, "missing.json"), "bad_dry_run_file"},
		"not json":     {write("bad.json", "not json"), "bad_dry_run_file"},
		"write output": {write("write.json", string(writeEncoded)), "bad_dry_run_file"},
		"no rows":      {write("norows.json", `{"dry_run":true}`), "bad_dry_run_file"},
		"null rows":    {write("nullrows.json", `{"dry_run":true,"rows":null}`), "bad_dry_run_file"},
		"invalid row":  {write("badrow.json", `{"dry_run":true,"rows":[{"symbol":"12","category":"trading_halt","state":"halted","source":"kis_master","observed_at":"2026-12-21T07:00:00Z"}]}`), "invalid_row"},
	}
	for name, tc := range cases {
		_, err := LoadDryRunRows(tc.path)
		var flagErr *Error
		if !errors.As(err, &flagErr) || flagErr.Reason != tc.reason {
			t.Errorf("%s: error %v", name, err)
		}
	}
}

func TestCompareDryRunValidatesBeforeDatabase(t *testing.T) {
	summary, err := SyncNaverIntraday(context.Background(), fixtureFetcher(t), newFakeWriter(), testObservedAt, DefaultNaverPageSize, true)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(summary)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "dry.json")
	if err := os.WriteFile(path, encoded, 0o600); err != nil {
		t.Fatal(err)
	}
	_, err = CompareDryRun(context.Background(), nil, path, CompareWindow{From: testObservedAt, To: testObservedAt}, nil)
	var flagErr *Error
	if !errors.As(err, &flagErr) || flagErr.Reason != "bad_window" {
		t.Fatalf("bad window error %v", err)
	}
	emptyPath := filepath.Join(t.TempDir(), "empty.json")
	if err := os.WriteFile(emptyPath, []byte(`{"dry_run":true,"rows":[]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err = CompareDryRun(context.Background(), nil, emptyPath, window, nil)
	if !errors.As(err, &flagErr) || flagErr.Reason != "bad_sources" {
		t.Fatalf("empty dry-run error %v", err)
	}
	withSource := filepath.Join(t.TempDir(), "empty-with-source.json")
	if err := os.WriteFile(withSource, []byte(`{"source":"naver_intraday","dry_run":true,"rows":[]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err = CompareDryRun(context.Background(), nil, withSource, window, nil)
	if !errors.As(err, &flagErr) || flagErr.Reason != "compare_read" {
		t.Fatalf("empty dry-run with summary source should reach the database: %v", err)
	}
}

func TestEmptyDryRunCaptureInfersSummarySource(t *testing.T) {
	fetcher := fixtureFetcher(t)
	fetcher.naverPayload = []byte(`[]`)
	summary, err := SyncNaverIntraday(context.Background(), fetcher, newFakeWriter(), testObservedAt, DefaultNaverPageSize, true)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(summary)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "empty.json")
	if err := os.WriteFile(path, encoded, 0o600); err != nil {
		t.Fatal(err)
	}
	capture, err := LoadDryRunCapture(path)
	if err != nil {
		t.Fatal(err)
	}
	if capture.Source != SourceNaverIntraday || capture.Rows == nil || len(capture.Rows) != 0 || !capture.ObservedAt.Equal(testObservedAt) {
		t.Fatalf("capture %+v", capture)
	}
	if sources := dryRunSources(capture, nil); !reflect.DeepEqual(sources, []string{SourceNaverIntraday}) {
		t.Fatalf("inferred sources %v", sources)
	}
	if sources := dryRunSources(capture, []string{SourceKISMaster}); !reflect.DeepEqual(sources, []string{SourceKISMaster}) {
		t.Fatalf("explicit sources overridden %v", sources)
	}
	compareWindow := CompareWindow{From: testObservedAt.Add(-time.Minute), To: testObservedAt.Add(time.Minute)}
	reference := []Row{sampleRow("724900", CategoryManagement, "designated", SourceNaverIntraday, testObservedAt)}
	report := applyCaptureEnvelope(CompareRows(reference, capture.Rows, compareWindow, dryRunSources(capture, nil)), capture, compareWindow)
	if report.CandidateRows != 0 || len(report.PythonOnly) != 1 || report.Parity || report.CoverageComplete || report.Inconclusive {
		t.Fatalf("empty capture with reference report %+v", report)
	}
	if report.CandidateCaptureAt == nil || !report.CandidateCaptureAt.Equal(testObservedAt) || report.CandidateCaptureOutsideWindow {
		t.Fatalf("in-window empty capture envelope %+v", report)
	}
	empty := applyCaptureEnvelope(CompareRows(nil, capture.Rows, compareWindow, dryRunSources(capture, nil)), capture, compareWindow)
	if empty.Parity || empty.CoverageComplete || !empty.Inconclusive || empty.CandidateCaptureOutsideWindow {
		t.Fatalf("in-window empty capture stays a normal zero-row result: %+v", empty)
	}
}

func TestApplyCaptureEnvelopeDiagnosesOutOfWindowEmptyCapture(t *testing.T) {
	compareWindow := CompareWindow{From: testObservedAt.Add(-time.Minute), To: testObservedAt.Add(time.Minute)}
	empty := []Row{}
	base := func(at time.Time) CompareReport {
		capture := DryRunCapture{Source: SourceNaverIntraday, DryRun: true, ObservedAt: at, Rows: empty}
		return applyCaptureEnvelope(CompareRows(nil, capture.Rows, compareWindow, []string{SourceNaverIntraday}), capture, compareWindow)
	}
	after := base(compareWindow.To.Add(time.Minute))
	if !after.CandidateCaptureOutsideWindow || after.CandidateCaptureAt == nil || !after.CandidateCaptureAt.Equal(compareWindow.To.Add(time.Minute)) {
		t.Fatalf("late empty capture envelope %+v", after)
	}
	if after.CandidateOutsideWindow != 0 || after.Parity || after.CoverageComplete || !after.Inconclusive {
		t.Fatalf("late empty capture result %+v", after)
	}
	before := base(compareWindow.From.Add(-time.Nanosecond))
	if !before.CandidateCaptureOutsideWindow {
		t.Fatalf("early empty capture envelope %+v", before)
	}
	unset := base(time.Time{})
	if unset.CandidateCaptureAt != nil || unset.CandidateCaptureOutsideWindow {
		t.Fatalf("missing envelope timestamp flagged %+v", unset)
	}
}
