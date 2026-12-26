package krcompare

import (
	"os"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/decimaltext"
	"github.com/mgh3326/fillwire/internal/marketminute"
)

func load(t *testing.T, path string) []Row {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := DecodeJSONL(data)
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

// The fixtures are one KRX and one NTX session of 005930 on 2026-11-27 (plus
// a Python-only session on 2026-11-28):
// identical except a volume difference at 00:03Z, a NULL-vs-number value at
// 00:04Z, a minute only Python has (00:05Z, which fillwire also lacks inside
// its own run: one gap minute) and a fillwire-only NTX minute.
func TestRecordedSessions(t *testing.T) {
	fw := load(t, "testdata/fillwire.jsonl")
	py := load(t, "testdata/python.jsonl")
	report := Compare(fw, py, Options{})
	if report.Verdict != Reported {
		t.Fatalf("verdict %s %v", report.Verdict, report.Reasons)
	}
	if report.OHLCVMismatch != 1 || report.ValueMismatch != 1 || report.Matched != 7 {
		t.Fatalf("report %+v", report)
	}
	krx := report.Sessions[0]
	if krx.Venue != "KRX" || krx.OnlyPythonCount != 1 || krx.OnlyPython[0] != "2026-11-27T00:05:00Z" || krx.FillwireGapMinutes != 1 || krx.PythonGapMinutes != 0 {
		t.Fatalf("krx session %+v", krx)
	}
	if len(krx.Mismatches) != 2 || krx.Mismatches[0].Fields[0] != "volume" || krx.Mismatches[1].Fields[0] != "value" {
		t.Fatalf("mismatches %+v", krx.Mismatches)
	}
	ntx := report.Sessions[1]
	if ntx.Venue != "NTX" || ntx.OnlyFillwireCount != 1 || ntx.Matched != 2 {
		t.Fatalf("ntx session %+v", ntx)
	}
	// fillwire receipts are 11 s after close, Python's 3 min 20 s.
	if report.FillwireLatency.P50 != 11 || report.PythonLatency.Max != 200 || report.MatchedDelta.P50 != -189 {
		t.Fatalf("latency fw %+v py %+v delta %+v", report.FillwireLatency, report.PythonLatency, report.MatchedDelta)
	}
}

func TestPassAndInconclusive(t *testing.T) {
	fw := load(t, "testdata/fillwire.jsonl")
	if got := Compare(fw, fw, Options{}); got.Verdict != Reported || got.Matched != 9 {
		t.Fatalf("self compare %+v", got)
	}
	if got := Compare(fw, nil, Options{}); got.Verdict != Inconclusive || got.Reasons[0] != "python_rows_empty" {
		t.Fatalf("empty python %+v", got)
	}
	other := Filter(load(t, "testdata/python.jsonl"), "2026-11-28", "2026-11-28", nil, nil)
	if got := Compare(fw, other, Options{}); got.Verdict != Inconclusive {
		t.Fatalf("no overlap %+v", got)
	}
}

func TestOneSidedSessionIsReported(t *testing.T) {
	fw := load(t, "testdata/fillwire.jsonl")
	py := Filter(fw, "2026-11-27", "2026-11-27", map[string]bool{"005930": true}, nil)
	var krxOnly []Row
	for _, r := range py {
		if r.Venue == "KRX" {
			krxOnly = append(krxOnly, r)
		}
	}
	got := Compare(fw, krxOnly, Options{})
	if got.Verdict != Reported || !strings.Contains(strings.Join(got.Reasons, ","), "missing_sessions=1") {
		t.Fatalf("%+v", got)
	}
}

func TestDecimalEqualityIsNumeric(t *testing.T) {
	if !decimaltext.Equal("100", "100.00") || decimaltext.Equal("100", "100.01") {
		t.Fatal("decimal compare")
	}
}

func TestDecodeRefusesIncompleteRows(t *testing.T) {
	if _, err := DecodeJSONL([]byte(`{"symbol":"005930"}`)); err == nil {
		t.Fatal("row without times accepted")
	}
}

func TestLabelDifferenceIsReported(t *testing.T) {
	fw := load(t, "testdata/fillwire.jsonl")
	relabelled := make([]Row, len(fw))
	copy(relabelled, fw)
	relabelled[0].SessionSegment = "UNKNOWN"
	got := Compare(fw, relabelled, Options{})
	if got.Verdict != Reported || got.OHLCVMismatch != 1 || got.Sessions[0].Mismatches[0].Fields[0] != "session_segment" {
		t.Fatalf("%+v", got)
	}
}

// A shadow file repeats a minute on every poll; only the earliest receipt
// counts for rows, latency and matching.
func TestRepeatedShadowLinesCountOnce(t *testing.T) {
	fw := load(t, "testdata/fillwire.jsonl")
	var repeated []Row
	for poll := range 30 {
		for _, r := range fw {
			r.RetrievedAt = r.RetrievedAt.Add(time.Duration(poll) * time.Minute)
			repeated = append(repeated, r)
		}
	}
	got := Compare(repeated, fw, Options{})
	if got.Verdict != Reported || got.FillwireDuplicates != 29*len(fw) || got.FillwireLatency.Count != len(fw) || got.FillwireLatency.Max != 11 || got.Sessions[0].FillwireRows != 6 {
		t.Fatalf("%+v", got)
	}
}

func TestVenueFilter(t *testing.T) {
	py := load(t, "testdata/python.jsonl")
	krx := Filter(py, "2026-11-27", "2026-11-27", nil, map[string]bool{"KRX": true})
	for _, r := range krx {
		if r.Venue != "KRX" {
			t.Fatalf("row %+v", r)
		}
	}
	if len(krx) != 6 {
		t.Fatalf("%d rows", len(krx))
	}
}

func TestVolumeAndValueDifferenceCountsInBoth(t *testing.T) {
	fw := load(t, "testdata/fillwire.jsonl")
	other := make([]Row, len(fw))
	copy(other, fw)
	other[0].Volume = "999"
	other[0].Value = nil
	got := Compare(fw, other, Options{})
	if got.OHLCVMismatch != 1 || got.ValueMismatch != 1 || len(got.Sessions[0].Mismatches[0].Fields) != 2 {
		t.Fatalf("%+v", got)
	}
}

// With a calendar each session gets its expected labelled minutes: coverage
// and the gaps no poll recovered. 2026-11-27 is a Friday trading day: KRX has
// 390 KRX_REGULAR + 240 KRX_AFTER minutes, NTX 50 + 380 + 260.
func TestCoverageAgainstExpectedMinutes(t *testing.T) {
	calendar, err := marketminute.LoadCalendar([]byte(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	fw := Filter(load(t, "testdata/fillwire.jsonl"), "2026-11-27", "2026-11-27", nil, nil)
	py := Filter(load(t, "testdata/python.jsonl"), "2026-11-27", "2026-11-27", nil, nil)
	got := Compare(fw, py, Options{Calendar: calendar})
	if got.Verdict != Reported {
		t.Fatalf("%+v", got)
	}
	want := map[string][3]int{ // expected, fillwire, python
		"KRX/KRX_AFTER":   {240, 0, 0},
		"KRX/KRX_REGULAR": {390, 6, 6},
		"NTX/NXT_OVERLAP": {380, 3, 2},
		"NTX/NXT_POST":    {260, 0, 0},
		"NTX/NXT_PRE":     {50, 0, 0},
	}
	if len(got.Coverage) != len(want) {
		t.Fatalf("coverage %+v", got.Coverage)
	}
	for _, c := range got.Coverage {
		w := want[c.Venue+"/"+c.Segment]
		if c.Expected != w[0] || c.Fillwire != w[1] || c.Python != w[2] {
			t.Fatalf("coverage %+v, want %v", c, w)
		}
	}
	krx := got.Sessions[0]
	if krx.Expected != 630 || krx.FillwireMissingExpected != 624 || krx.PythonMissingExpected != 624 {
		t.Fatalf("krx session %+v", krx)
	}
	// A calendar makes a coverage report possible without any reference.
	if alone := Compare(fw, nil, Options{Calendar: calendar}); alone.Verdict != Reported {
		t.Fatalf("subject-only coverage report: %+v", alone)
	}
	closed, _ := marketminute.LoadCalendar([]byte(`{"kr_closed":["2026-11-27"]}`))
	if got := Compare(fw, py, Options{Calendar: closed}); got.Sessions[0].Expected != 0 || len(got.Coverage) != 0 {
		t.Fatalf("a closed day expects nothing: %+v", got.Sessions[0])
	}
}

// A first receipt later than LateAfter is a gap a later poll recovered.
func TestLateReceiptsCountRecoveredGaps(t *testing.T) {
	fw := load(t, "testdata/fillwire.jsonl")
	fw[0].RetrievedAt = fw[0].TimeUTC.Add(20 * time.Minute)
	got := Compare(fw, load(t, "testdata/python.jsonl"), Options{LateAfter: 10 * time.Minute})
	if got.FillwireLateReceipts != 1 || got.PythonLateReceipts != 0 || got.Sessions[0].FillwireLateReceipts != 1 {
		t.Fatalf("%+v", got)
	}
	if got := Compare(fw, load(t, "testdata/python.jsonl"), Options{LateAfter: 30 * time.Minute}); got.FillwireLateReceipts != 0 {
		t.Fatalf("threshold ignored: %+v", got)
	}
}

// The reviewer's case: 005930/KRX over two open days, both sides have rows
// only on the first. The second day's 630 expected minutes must be in the
// denominator and missing on both sides, with or without an explicit scope.
func TestCoverageCountsADayBothSidesLost(t *testing.T) {
	calendar, _ := marketminute.LoadCalendar([]byte(`{}`))
	fw := Filter(load(t, "testdata/fillwire.jsonl"), "2026-11-27", "2026-11-27", nil, map[string]bool{"KRX": true})
	py := Filter(load(t, "testdata/python.jsonl"), "2026-11-27", "2026-11-27", nil, map[string]bool{"KRX": true})
	// 2026-11-27 is a Friday and 2026-11-30 a Monday; the weekend expects nothing.
	for name, options := range map[string]Options{
		"requested": {Calendar: calendar, From: "2026-11-27", To: "2026-11-30", Symbols: []string{"005930"}, Venues: []string{"KRX"}},
		"observed":  {Calendar: calendar, From: "2026-11-27", To: "2026-11-30"},
	} {
		got := Compare(fw, py, options)
		if got.CoverageScope != map[string]string{"requested": "requested", "observed": "observed_pairs"}[name] {
			t.Fatalf("%s: scope %q", name, got.CoverageScope)
		}
		var lost *Session
		for i := range got.Sessions {
			if got.Sessions[i].SessionDate == "2026-11-30" {
				lost = &got.Sessions[i]
			}
		}
		if lost == nil || lost.Missing != "both" || lost.Expected != 630 || lost.FillwireMissingExpected != 630 || lost.PythonMissingExpected != 630 {
			t.Fatalf("%s: lost day %+v", name, lost)
		}
		var expected, have int
		for _, c := range got.Coverage {
			expected += c.Expected
			have += c.Fillwire
		}
		if expected != 1260 || have != 6 || len(got.Sessions) != 2 {
			t.Fatalf("%s: expected %d have %d sessions %d", name, expected, have, len(got.Sessions))
		}
		if !strings.Contains(strings.Join(got.Reasons, ","), "missing_sessions=1") {
			t.Fatalf("%s: reasons %v", name, got.Reasons)
		}
	}
	// A requested symbol with no rows at all is seen only with the explicit scope.
	got := Compare(fw, py, Options{Calendar: calendar, From: "2026-11-27", To: "2026-11-27", Symbols: []string{"005930", "000660"}, Venues: []string{"KRX"}})
	if len(got.Sessions) != 2 || got.Sessions[0].Symbol != "000660" || got.Sessions[0].FillwireMissingExpected != 630 {
		t.Fatalf("requested symbol without rows: %+v", got.Sessions)
	}
}
