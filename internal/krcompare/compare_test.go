package krcompare

import (
	"os"
	"strings"
	"testing"
	"time"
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
	report := Compare(fw, py)
	if report.Verdict != Block {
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
	if got := Compare(fw, fw); got.Verdict != Pass || got.Matched != 9 {
		t.Fatalf("self compare %+v", got)
	}
	if got := Compare(fw, nil); got.Verdict != Inconclusive || got.Reasons[0] != "python_rows_empty" {
		t.Fatalf("empty python %+v", got)
	}
	other := Filter(load(t, "testdata/python.jsonl"), "2026-11-28", "2026-11-28", nil, nil)
	if got := Compare(fw, other); got.Verdict != Inconclusive {
		t.Fatalf("no overlap %+v", got)
	}
}

func TestOneSidedSessionBlocks(t *testing.T) {
	fw := load(t, "testdata/fillwire.jsonl")
	py := Filter(fw, "2026-11-27", "2026-11-27", map[string]bool{"005930": true}, nil)
	var krxOnly []Row
	for _, r := range py {
		if r.Venue == "KRX" {
			krxOnly = append(krxOnly, r)
		}
	}
	got := Compare(fw, krxOnly)
	if got.Verdict != Block || !strings.Contains(strings.Join(got.Reasons, ","), "one_sided_sessions=1") {
		t.Fatalf("%+v", got)
	}
}

func TestDecimalEqualityIsNumeric(t *testing.T) {
	if !decimalEqual("100", "100.00") || decimalEqual("100", "100.01") {
		t.Fatal("decimal compare")
	}
}

func TestDecodeRefusesIncompleteRows(t *testing.T) {
	if _, err := DecodeJSONL([]byte(`{"symbol":"005930"}`)); err == nil {
		t.Fatal("row without times accepted")
	}
}

func TestLabelDifferenceBlocks(t *testing.T) {
	fw := load(t, "testdata/fillwire.jsonl")
	relabelled := make([]Row, len(fw))
	copy(relabelled, fw)
	relabelled[0].SessionSegment = "UNKNOWN"
	got := Compare(fw, relabelled)
	if got.Verdict != Block || got.OHLCVMismatch != 1 || got.Sessions[0].Mismatches[0].Fields[0] != "session_segment" {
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
	got := Compare(repeated, fw)
	if got.Verdict != Pass || got.FillwireDuplicates != 29*len(fw) || got.FillwireLatency.Count != len(fw) || got.FillwireLatency.Max != 11 || got.Sessions[0].FillwireRows != 6 {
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
	got := Compare(fw, other)
	if got.OHLCVMismatch != 1 || got.ValueMismatch != 1 || len(got.Sessions[0].Mismatches[0].Fields) != 2 {
		t.Fatalf("%+v", got)
	}
}
