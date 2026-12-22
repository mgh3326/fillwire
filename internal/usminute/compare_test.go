package usminute

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func cmpRow(venue, symbol string, minute int, close, value string, receivedAfter time.Duration, batch string) Row {
	at := start.Add(time.Duration(minute) * time.Minute)
	var v *string
	if value != "" {
		v = &value
	}
	source := "KIS"
	if venue == VenueTossIntegrated {
		source = "TOSS"
	}
	return Row{
		TimeUTC: at, SessionDate: SessionDate(at), Symbol: symbol, Venue: venue, SessionSegment: SegmentRegular, Source: source,
		Open: "10", High: "11", Low: "9", Close: close, Volume: "5", Value: v,
		RetrievedAt: at.Add(time.Minute + receivedAfter), BatchID: batch,
	}
}

func TestCompareFindsMismatchesGapsAndLatency(t *testing.T) {
	ours := []Row{
		cmpRow("NASD", "NVDA", 0, "10.50", "100", 20*time.Second, "fillwire-minutes-us-a"),
		cmpRow("NASD", "NVDA", 1, "10.6", "100", 20*time.Second, "fillwire-minutes-us-a"),
		cmpRow("NASD", "NVDA", 2, "10.7", "100", 20*time.Second, "fillwire-minutes-us-a"), // Python lacks it
		cmpRow("NASD", "NVDA", 4, "10.8", "100", 20*time.Second, "fillwire-minutes-us-a"), // minute 3 is missing inside the span
		// A later duplicate receipt of minute 0: the earlier one is what the table keeps.
		cmpRow("NASD", "NVDA", 0, "99", "100", 300*time.Second, "fillwire-minutes-us-b"),
	}
	python := []Row{
		cmpRow("NASD", "NVDA", 0, "10.5", "100.0", 200*time.Second, "session-minutes-us-x"), // equal by value
		cmpRow("NASD", "NVDA", 1, "10.6", "101", 200*time.Second, "session-minutes-us-x"),   // value differs
		cmpRow("NASD", "NVDA", 4, "10.8", "100", 200*time.Second, "session-minutes-us-x"),
		cmpRow("NASD", "NVDA", 5, "10.9", "100", 200*time.Second, "session-minutes-us-x"), // outside the fillwire span
		cmpRow("NASD", "IBM", 1, "1", "1", 0, "session-minutes-us-x"),                     // a symbol fillwire did not poll
	}
	report := Compare(ours, python, CompareOptions{})
	if report.OK || len(report.Venues) != 1 {
		t.Fatalf("report = %+v", report)
	}
	venue := report.Venues[0]
	if venue.Fillwire != 4 || venue.Python != 3 || venue.Matched != 3 || venue.Equal != 2 || venue.Mismatched != 1 ||
		venue.OnlyFillwire != 1 || venue.OnlyPython != 0 || venue.FillwireFirst != 3 {
		t.Fatalf("venue = %+v", venue)
	}
	if venue.Mismatches[0].Fields[0] != "value" || len(venue.Mismatches[0].Fields) != 1 {
		t.Fatalf("mismatch = %+v", venue.Mismatches)
	}
	if venue.LatencyFillwire.P50 != 20 || venue.LatencyPython.Max != 200 {
		t.Fatalf("latency = %+v / %+v", venue.LatencyFillwire, venue.LatencyPython)
	}
	if len(report.Gaps) != 2 || report.Gaps[0].Writer != "fillwire" || report.Gaps[0].Missing != 1 ||
		report.Gaps[1].Writer != "python" || report.Gaps[1].Missing != 2 {
		t.Fatalf("gaps = %+v", report.Gaps)
	}
}

func TestCompareReportsDayMarketAcrossSources(t *testing.T) {
	dayRows := func(rows []Row) []Row {
		for index := range rows {
			rows[index].SessionSegment = SegmentDay
		}
		return rows
	}
	ours := dayRows([]Row{
		cmpRow(VenueKISDay, "NVDA", 0, "10.5", "100", 0, "fillwire-minutes-us-a"),
		cmpRow(VenueKISDay, "NVDA", 1, "10.6", "100", 0, "fillwire-minutes-us-a"),
		cmpRow(VenueKISDay, "NVDA", 2, "10.7", "100", 0, "fillwire-minutes-us-a"),
	})
	python := dayRows([]Row{
		cmpRow(VenueTossIntegrated, "NVDA", 0, "10.5", "", 0, "session-minutes-us-x"),
		cmpRow(VenueTossIntegrated, "NVDA", 1, "10.65", "", 0, "session-minutes-us-x"),
		cmpRow(VenueTossIntegrated, "NVDA", 3, "10.8", "", 0, "session-minutes-us-x"),
	})
	report := Compare(ours, python, CompareOptions{To: start.Add(10 * time.Minute)})
	cross := report.CrossSource
	if cross.KISDayRows != 3 || cross.TossRows != 3 || cross.SameMinute != 2 || cross.CloseEqual != 1 || cross.OHLCEqual != 1 ||
		cross.OnlyKISDay != 1 || cross.OnlyToss != 1 || cross.MaxCloseDiff != "0.050000" {
		t.Fatalf("cross = %+v", cross)
	}
	// Different feeds are not compared for equality. With no regular venue
	// overlap, the overall report is inconclusive; Toss is not a venue row.
	if report.OK || !report.Inconclusive || len(report.Venues) != 1 || report.Venues[0].Venue != VenueKISDay || report.Venues[0].OnlyFillwire != 3 {
		t.Fatalf("venues = %+v", report.Venues)
	}
}

func TestBatchPrefixes(t *testing.T) {
	for id, want := range map[string][2]bool{
		"fillwire-minutes-us-20261130T000000Z-abcd1234": {true, false},
		"session-minutes-us-20261130T000000Z-abcd1234":  {false, true},
		"minutes-ingest-us-20261130T000000Z-abcd1234":   {false, true},
		"session-minutes-kr-20261130T000000Z-abcd1234":  {false, false},
	} {
		if IsFillwireBatch(id) != want[0] || IsPythonBatch(id) != want[1] {
			t.Errorf("%s", id)
		}
	}
}

// Toss writes pre/regular/post windows too, and a KIS_DAY bar outside the
// window is UNKNOWN: neither is day-market data.
func TestCrossSourceCountsOnlyDayMarketBars(t *testing.T) {
	day := func(row Row, segment string) Row { row.SessionSegment = segment; return row }
	ours := []Row{
		day(cmpRow(VenueKISDay, "NVDA", 0, "10.5", "100", 0, "fillwire-minutes-us-a"), SegmentDay),
		day(cmpRow(VenueKISDay, "NVDA", 1, "10.5", "100", 0, "fillwire-minutes-us-a"), SegmentUnknown),
	}
	python := []Row{
		day(cmpRow(VenueTossIntegrated, "NVDA", 0, "10.5", "", 0, "session-minutes-us-x"), SegmentDay),
		day(cmpRow(VenueTossIntegrated, "NVDA", 1, "10.5", "", 0, "session-minutes-us-x"), SegmentRegular),
		day(cmpRow(VenueTossIntegrated, "NVDA", 2, "10.5", "", 0, "session-minutes-us-x"), SegmentPre),
	}
	cross := Compare(ours, python, CompareOptions{To: start.Add(10 * time.Minute)}).CrossSource
	if cross.KISDayRows != 1 || cross.TossRows != 1 || cross.SameMinute != 1 || cross.OnlyKISDay != 0 || cross.OnlyToss != 0 {
		t.Fatalf("cross = %+v", cross)
	}
}

func TestEmptyWindowIsNeverAMatch(t *testing.T) {
	rows := []Row{cmpRow("NASD", "NVDA", 0, "1", "1", 0, "fillwire-minutes-us-a")}
	for _, window := range [][2]time.Time{{start.Add(time.Hour), start}, {start, start}} {
		if _, _, err := Window(rows, window[0], window[1]); err == nil {
			t.Fatalf("window %v accepted", window)
		}
		if report := Compare(rows, rows, CompareOptions{From: window[0], To: window[1]}); report.OK || len(report.Venues) != 0 {
			t.Fatalf("empty window reported %+v", report)
		}
	}
	from, to, err := Window(rows, time.Time{}, time.Time{})
	if err != nil || !from.Equal(start) || !to.Equal(start.Add(time.Minute)) {
		t.Fatalf("implicit window %v %v %v", from, to, err)
	}
}

func TestCompareWithoutRegularOverlapIsInconclusive(t *testing.T) {
	fillwire := []Row{cmpRow("NASD", "NVDA", 0, "1", "1", 0, "fillwire-minutes-us-a")}
	for name, python := range map[string][]Row{
		"empty":      nil,
		"other side": {cmpRow("NYSE", "NVDA", 0, "1", "1", 0, "session-minutes-us-x")},
	} {
		t.Run(name, func(t *testing.T) {
			report := Compare(fillwire, python, CompareOptions{To: start.Add(time.Minute)})
			if report.OK || !report.Inconclusive {
				t.Fatalf("report = %+v, want ok=false inconclusive=true", report)
			}
			encoded, err := json.Marshal(report)
			if err != nil || !strings.Contains(string(encoded), `"inconclusive":true`) {
				t.Fatalf("inconclusive JSON = %s err=%v", encoded, err)
			}
		})
	}
}

func TestCompareMatchingPairIsConclusive(t *testing.T) {
	rows := []Row{cmpRow("NASD", "NVDA", 0, "1", "1", 0, "fillwire-minutes-us-a")}
	report := Compare(rows, rows, CompareOptions{To: start.Add(time.Minute)})
	if !report.OK || report.Inconclusive {
		t.Fatalf("report = %+v, want ok=true inconclusive=false", report)
	}
	encoded, err := json.Marshal(report)
	if err != nil || strings.Contains(string(encoded), `"inconclusive"`) {
		t.Fatalf("conclusive JSON = %s err=%v", encoded, err)
	}
}

func TestCompareWindowWithoutRowsIsInconclusive(t *testing.T) {
	rows := []Row{cmpRow("NASD", "NVDA", 0, "1", "1", 0, "fillwire-minutes-us-a")}
	report := Compare(rows, nil, CompareOptions{From: start.Add(time.Hour), To: start.Add(2 * time.Hour)})
	if report.OK || !report.Inconclusive || len(report.Venues) != 0 {
		t.Fatalf("empty comparison window = %+v", report)
	}
}
