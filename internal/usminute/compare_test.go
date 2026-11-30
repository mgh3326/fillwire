package usminute

import (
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
	ours := []Row{
		cmpRow(VenueKISDay, "NVDA", 0, "10.5", "100", 0, "fillwire-minutes-us-a"),
		cmpRow(VenueKISDay, "NVDA", 1, "10.6", "100", 0, "fillwire-minutes-us-a"),
		cmpRow(VenueKISDay, "NVDA", 2, "10.7", "100", 0, "fillwire-minutes-us-a"),
	}
	python := []Row{
		cmpRow(VenueTossIntegrated, "NVDA", 0, "10.5", "", 0, "session-minutes-us-x"),
		cmpRow(VenueTossIntegrated, "NVDA", 1, "10.65", "", 0, "session-minutes-us-x"),
		cmpRow(VenueTossIntegrated, "NVDA", 3, "10.8", "", 0, "session-minutes-us-x"),
	}
	report := Compare(ours, python, CompareOptions{To: start.Add(10 * time.Minute)})
	cross := report.CrossSource
	if cross.KISDayRows != 3 || cross.TossRows != 3 || cross.SameMinute != 2 || cross.CloseEqual != 1 || cross.OHLCEqual != 1 ||
		cross.OnlyKISDay != 1 || cross.OnlyToss != 1 || cross.MaxCloseDiff != "0.050000" {
		t.Fatalf("cross = %+v", cross)
	}
	// Different feeds never fail the same-key check, and Toss is never a venue row of its own.
	if !report.OK || len(report.Venues) != 1 || report.Venues[0].Venue != VenueKISDay || report.Venues[0].OnlyFillwire != 3 {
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
