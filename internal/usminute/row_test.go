package usminute

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/marketminute"
)

func usBar(venue, segment string, start time.Time) marketminute.Bar {
	value := "1000"
	local := start.In(marketminute.Eastern)
	date := time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, time.UTC)
	if local.Hour() >= 20 {
		date = date.AddDate(0, 0, 1)
	}
	return marketminute.Bar{
		TimeUTC: start, SessionDate: date, Symbol: "BRK.B", Venue: venue, SessionSegment: segment,
		Source: "KIS", Open: "10.5", High: "11", Low: "10", Close: "10.75", Volume: "100", Value: &value,
	}
}

var start = time.Date(2026, 11, 24, 15, 0, 0, 0, time.UTC) // 10:00 ET

func TestFromBarMapsVenues(t *testing.T) {
	received := start.Add(closeGrace)
	for venue, want := range map[string]string{"NASD": "NASD", "NYSE": "NYSE", "AMEX": "AMEX", "BAQ": "KIS_DAY", "BAY": "KIS_DAY", "BAA": "KIS_DAY"} {
		segment := SegmentRegular
		if want == VenueKISDay {
			segment = SegmentDay
		}
		row, err := FromBar(usBar(venue, segment, start), received, "b")
		if err != nil || row.Venue != want || row.Source != "KIS" || row.SessionDate != "2026-11-24" || *row.Value != "1000" || !row.RetrievedAt.Equal(received) {
			t.Fatalf("%s: row=%+v err=%v", venue, row, err)
		}
	}
}

func TestFromBarKeepsMarketsApart(t *testing.T) {
	for _, venue := range []string{"KRX", "NTX"} {
		if _, err := FromBar(usBar(venue, "KRX_REGULAR", start), start.Add(time.Hour), "b"); !errors.Is(err, ErrNotUS) {
			t.Fatalf("%s: err = %v", venue, err)
		}
	}
}

func TestFromBarRefusals(t *testing.T) {
	closed := start.Add(closeGrace)
	cases := map[string]struct {
		bar      marketminute.Bar
		received time.Time
	}{
		"forming at receipt":        {usBar("NASD", SegmentRegular, start), closed.Add(-time.Second)},
		"no receipt":                {usBar("NASD", SegmentRegular, start), time.Time{}},
		"regular venue US_DAY":      {usBar("NASD", SegmentDay, start), closed},
		"day venue regular segment": {usBar("BAQ", SegmentRegular, start), closed},
		"unknown venue":             {usBar("TOSS_INTEGRATED", SegmentDay, start), closed},
		"unknown segment":           {usBar("NASD", "KRX_REGULAR", start), closed},
		"source":                    {func() marketminute.Bar { b := usBar("NASD", SegmentRegular, start); b.Source = "TOSS"; return b }(), closed},
		"value":                     {func() marketminute.Bar { b := usBar("NASD", SegmentRegular, start); b.Value = nil; return b }(), closed},
		"session date": {func() marketminute.Bar {
			b := usBar("NASD", SegmentRegular, start)
			b.SessionDate = b.SessionDate.AddDate(0, 0, 1)
			return b
		}(), closed},
		"not a minute": {func() marketminute.Bar {
			b := usBar("NASD", SegmentRegular, start.Add(time.Second))
			return b
		}(), closed.Add(time.Minute)},
	}
	for name, item := range cases {
		if _, err := FromBar(item.bar, item.received, "b"); !errors.Is(err, ErrRefused) {
			t.Errorf("%s: err = %v, want ErrRefused", name, err)
		}
	}
	// Exactly start + 1 min + 10 s is closed, as is_closed.
	if _, err := FromBar(usBar("NASD", SegmentRegular, start), closed, "b"); err != nil {
		t.Fatalf("closed at the margin: %v", err)
	}
}

// us_session_date: 20:00 ET rolls to the next day, in EST and in EDT.
func TestSessionDateRollsAtEightPMEastern(t *testing.T) {
	cases := map[string]string{
		"2026-11-30T00:59:00Z": "2026-11-29", // 19:59 EST
		"2026-11-30T01:00:00Z": "2026-11-30", // 20:00 EST
		"2026-07-15T23:59:00Z": "2026-07-15", // 19:59 EDT
		"2026-07-16T00:00:00Z": "2026-07-16", // 20:00 EDT
		"2026-07-16T03:59:00Z": "2026-07-16", // 23:59 EDT
	}
	for raw, want := range cases {
		at, _ := time.Parse(time.RFC3339, raw)
		if got := SessionDate(at); got != want {
			t.Errorf("%s: %s, want %s", raw, got, want)
		}
	}
}

func TestRowJSONRoundTripsAndKeepsColumnOrder(t *testing.T) {
	value := "12.5"
	row := Row{
		TimeUTC: start, SessionDate: "2026-11-24", Symbol: "NVDA", Venue: "NASD", SessionSegment: SegmentRegular,
		Source: "KIS", Open: "1", High: "2", Low: "0.5", Close: "1.5", Volume: "7", Value: &value,
		RetrievedAt: start.Add(71*time.Second + 123456*time.Microsecond), BatchID: "fillwire-minutes-us-x",
	}
	data, err := json.Marshal(row)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"time_utc":"2026-11-24T15:00:00Z","session_date":"2026-11-24","symbol":"NVDA","venue":"NASD","session_segment":"US_REGULAR","source":"KIS","open":"1","high":"2","low":"0.5","close":"1.5","volume":"7","value":"12.5","retrieved_at":"2026-11-24T15:01:11.123456Z","batch_id":"fillwire-minutes-us-x"}`
	if string(data) != want {
		t.Fatalf("json =\n%s\nwant\n%s", data, want)
	}
	keys := make([]string, 0, len(Columns))
	for _, part := range strings.Split(strings.Trim(string(data), "{}"), ",\"") {
		keys = append(keys, strings.Trim(strings.SplitN(part, ":", 2)[0], `"`))
	}
	// The shadow format keeps time_utc and venue where the public table's
	// columns are time and exchange; every other key is the column, in order.
	want = strings.NewReplacer("time,", "time_utc,", ",exchange,", ",venue,").Replace(strings.Join(Columns, ","))
	if strings.Join(keys, ",") != want {
		t.Fatalf("keys %v, want %s", keys, want)
	}
	var back Row
	if err := json.Unmarshal(data, &back); err != nil {
		t.Fatal(err)
	}
	if back.Key() != row.Key() || !back.RetrievedAt.Equal(row.RetrievedAt) || *back.Value != value || back.BatchID != row.BatchID {
		t.Fatalf("round trip = %+v", back)
	}
}

func TestNewBatchIDFitsTheIngestPattern(t *testing.T) {
	id := NewBatchID(time.Date(2026, 11, 30, 4, 15, 0, 0, time.UTC))
	if !strings.HasPrefix(id, "fillwire-minutes-us-20261130T041500Z-") || len(id) != len("fillwire-minutes-us-20261130T041500Z-")+8 || !IsFillwireBatch(id) || IsPythonBatch(id) {
		t.Fatalf("batch id %q", id)
	}
}

// decide_bar's _check_ohlcv and value rule for KIS_DAY: a bad first row
// would be kept for good: a first receipt is never replaced.
func TestKISDayBarFailsTheIngestOHLCVChecks(t *testing.T) {
	received := start.Add(closeGrace)
	mutate := map[string]func(*marketminute.Bar){
		"zero open":         func(b *marketminute.Bar) { b.Open = "0" },
		"negative low":      func(b *marketminute.Bar) { b.Low = "-1" },
		"close above high":  func(b *marketminute.Bar) { b.Close = "11.5" },
		"low above close":   func(b *marketminute.Bar) { b.Low = "10.8" },
		"high below open":   func(b *marketminute.Bar) { b.High = "10.4"; b.Close = "10.3" },
		"negative volume":   func(b *marketminute.Bar) { b.Volume = "-1" },
		"negative value":    func(b *marketminute.Bar) { v := "-5"; b.Value = &v },
		"unparseable price": func(b *marketminute.Bar) { b.High = "NaN" },
	}
	for name, change := range mutate {
		bar := usBar("BAQ", SegmentDay, start)
		change(&bar)
		if _, err := FromBar(bar, received, "b"); !errors.Is(err, ErrRefused) {
			t.Errorf("%s: err = %v, want ErrRefused", name, err)
		}
	}
	// Zero volume and value are allowed, as in decide_bar.
	bar := usBar("BAQ", SegmentDay, start)
	bar.Volume, bar.Value = "0", new("0")
	if _, err := FromBar(bar, received, "b"); err != nil {
		t.Fatalf("zero volume: %v", err)
	}
	// The regular collector path has no such check; parity keeps it that way.
	regular := usBar("NASD", SegmentRegular, start)
	regular.Open = "0"
	if _, err := FromBar(regular, received, "b"); err != nil {
		t.Fatalf("regular bar: %v", err)
	}
}

// Every target source writes the DB dot form, the key auto_trader reads.
func TestFromBarWritesTheDBSymbol(t *testing.T) {
	for _, raw := range []string{"BRK/B", "brk-b", " BRK.B "} {
		bar := usBar("NYSE", SegmentRegular, start)
		bar.Symbol = raw
		row, err := FromBar(bar, start.Add(closeGrace), "b")
		if err != nil || row.Symbol != "BRK.B" {
			t.Fatalf("%q: row %q err %v", raw, row.Symbol, err)
		}
	}
	old := usBar("NASD", SegmentRegular, time.Date(1999, 12, 31, 15, 0, 0, 0, time.UTC))
	if _, err := FromBar(old, old.TimeUTC.Add(closeGrace), "b"); !errors.Is(err, ErrRefused) {
		t.Fatalf("pre-2000 start: %v", err)
	}
}
