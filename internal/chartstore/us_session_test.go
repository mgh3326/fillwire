package chartstore

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi"
)

var (
	preSeries  = chartapi.Series{Market: "us", Venue: "NYSE", Symbol: "AAPL", Interval: chartapi.Interval1m, Session: chartapi.SessionPre}
	postSeries = chartapi.Series{Market: "us", Venue: "NYSE", Symbol: "AAPL", Interval: chartapi.Interval1m, Session: chartapi.SessionPost}

	// 04:00 ET and 16:00 ET on Friday 2026-12-11; the writer clock is past both.
	preT0   = time.Date(2026, 12, 11, 9, 0, 0, 0, time.UTC)
	postT0  = time.Date(2026, 12, 11, 21, 0, 0, 0, time.UTC)
	extNow  = time.Date(2026, 12, 12, 2, 0, 0, 0, time.UTC)
	extWork = func(t *testing.T, db *fakeDB) DBWriter {
		w := usWriter(t, db)
		w.Now = func() time.Time { return extNow }
		return w
	}
)

func TestWriteUSPreAndPostMinutesAreLabelledWithTheListingVenueAndSegment(t *testing.T) {
	for _, tc := range []struct {
		series  chartapi.Series
		start   time.Time
		segment string
	}{{preSeries, preT0, "US_PRE"}, {postSeries, postT0, "US_POST"}} {
		db := &fakeDB{t: t}
		acceptInserts(db, "INSERT INTO public.us_candles_1m")
		bars := []chartapi.Bar{usBar(tc.start, "KIS", tc.start.Add(80*time.Second)), usBar(tc.start.Add(time.Minute), "KIS", tc.start.Add(140*time.Second))}
		n, err := extWork(t, db).Write(context.Background(), tc.series, bars)
		if err != nil || n != 2 {
			t.Fatalf("%s: inserted %d, %v", tc.series.Session, n, err)
		}
		c := lastCall(t, db, "INSERT INTO public.us_candles_1m")
		for i := range bars {
			if got := c.args[3].([]string)[i]; got != "NYSE" {
				t.Errorf("%s row %d exchange = %q, want the listing venue NYSE", tc.series.Session, i, got)
			}
			if got := c.args[4].([]string)[i]; got != tc.segment {
				t.Errorf("%s row %d session_segment = %q, want %s", tc.series.Session, i, got, tc.segment)
			}
			if got := c.args[5].([]string)[i]; got != "KIS" {
				t.Errorf("%s row %d source = %q", tc.series.Session, i, got)
			}
			if c.args[12].([]*time.Time)[i] == nil || !strings.HasPrefix(c.args[13].([]string)[i], ChartBatchPrefix) {
				t.Errorf("%s row %d: a page receipt must stay first-receipt evidence", tc.series.Session, i)
			}
		}
		if !strings.Contains(c.sql, "ON CONFLICT (time, symbol, exchange) DO NOTHING") {
			t.Fatalf("an extended-hours fill must be DO NOTHING:\n%s", c.sql)
		}
	}
}

func TestWriteUSPreAndPostRefuseABarOutsideTheirSegmentOrFromAnotherSource(t *testing.T) {
	regularStart := usT0 // 09:30 ET: US_REGULAR
	cases := map[string]struct {
		series chartapi.Series
		bar    chartapi.Bar
	}{
		"regular minute in a pre series":     {preSeries, usBar(regularStart, "KIS", regularStart.Add(80*time.Second))},
		"regular minute in a post series":    {postSeries, usBar(regularStart, "KIS", regularStart.Add(80*time.Second))},
		"pre minute in a post series":        {postSeries, usBar(preT0, "KIS", preT0.Add(80*time.Second))},
		"post minute in a pre series":        {preSeries, usBar(postT0, "KIS", postT0.Add(80*time.Second))},
		"closed-market minute (03:59 ET)":    {preSeries, usBar(preT0.Add(-time.Minute), "KIS", preT0.Add(20*time.Second).Add(60*time.Second))},
		"TOSS bar in a pre series":           {preSeries, usBar(preT0, "TOSS", preT0.Add(80*time.Second))},
		"TOSS bar without receipt in a post": {postSeries, usBar(postT0, "TOSS", time.Time{})},
	}
	for name, tc := range cases {
		db := &fakeDB{t: t}
		acceptInserts(db, "INSERT INTO public.us_candles_1m")
		if _, err := extWork(t, db).Write(context.Background(), tc.series, []chartapi.Bar{tc.bar}); !errors.Is(err, ErrUSBar) {
			t.Errorf("%s: err = %v, want ErrUSBar", name, err)
		}
		for _, c := range db.calls {
			if strings.Contains(c.sql, "INSERT") {
				t.Errorf("%s: a refused bar reached the insert", name)
			}
		}
	}
	// Extended hours exist only for the listing venues.
	day := chartapi.Series{Market: "us", Venue: "BAQ", Symbol: "AAPL", Interval: chartapi.Interval1m, Session: chartapi.SessionPre}
	if _, err := extWork(t, &fakeDB{t: t}).Write(context.Background(), day, []chartapi.Bar{usBar(preT0, "KIS", preT0.Add(80*time.Second))}); err == nil {
		t.Error("a pre series on a day-market venue was written")
	}
}

func TestReadUSPreAndPostFilterBySessionSegmentAndRegularReadsStayUnchanged(t *testing.T) {
	for _, tc := range []struct {
		series  chartapi.Series
		segment string
	}{{preSeries, "US_PRE"}, {postSeries, "US_POST"}} {
		db := &fakeDB{t: t}
		var args []any
		db.on("FROM public.us_candles_1m", func(a []any, _ int) ([][]any, error) {
			args = a
			return [][]any{{preT0, "1", "1", "1", "1", "5", "5", "KIS", preT0.Add(80 * time.Second)}}, nil
		})
		got, err := NewPG(db, nil).Read(context.Background(), tc.series, chartapi.Range{From: preT0, Until: preT0.Add(time.Minute)})
		if err != nil || len(got.Bars) != 1 {
			t.Fatalf("%s read: %+v, %v", tc.series.Session, got, err)
		}
		if len(args) != 5 || args[1] != "NYSE" || args[4] != tc.segment {
			t.Errorf("%s read args %v, want the venue NYSE and segment %s", tc.series.Session, args, tc.segment)
		}
		if !strings.Contains(db.calls[0].sql, "session_segment = $5") {
			t.Errorf("%s read does not filter by session_segment:\n%s", tc.series.Session, db.calls[0].sql)
		}
	}
	// The regular read is the statement it always was: no segment filter.
	db := &fakeDB{t: t}
	db.on("FROM public.us_candles_1m", func(a []any, _ int) ([][]any, error) {
		if len(a) != 4 {
			t.Errorf("regular read args %v, want the four it always had", a)
		}
		return nil, nil
	})
	if _, err := NewPG(db, nil).Read(context.Background(), nasdMinutes, chartapi.Range{From: usT0, Until: usT0.Add(time.Minute)}); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(db.calls[0].sql, "session_segment") {
		t.Errorf("the regular read gained a segment filter:\n%s", db.calls[0].sql)
	}
}

func TestShadowRowsAndAttemptsCarryTheSession(t *testing.T) {
	path := t.TempDir() + "/shadow.jsonl"
	w, err := OpenShadow(path, func() time.Time { return extNow })
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(context.Background(), preSeries, []chartapi.Bar{usBar(preT0, "KIS", preT0.Add(80*time.Second))}); err != nil {
		t.Fatal(err)
	}
	if err := w.RecordAttempt(context.Background(), preSeries, []time.Time{preT0}); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(context.Background(), nasdMinutes, []chartapi.Bar{usBar(usT0, "KIS", usT0.Add(80*time.Second))}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	rows, err := ReadShadow(f)
	if err != nil {
		t.Fatal(err)
	}
	groups, err := GroupShadow(rows)
	if err != nil {
		t.Fatal(err)
	}
	if len(groups) != 2 || groups[preSeries] == nil || groups[nasdMinutes] == nil {
		t.Fatalf("shadow groups %v: want one pre series and one regular series", groups)
	}
	if len(groups[preSeries].Bars) != 1 || len(groups[preSeries].Attempted) != 1 || len(groups[nasdMinutes].Bars) != 1 {
		t.Fatalf("pre %+v, regular %+v", groups[preSeries], groups[nasdMinutes])
	}
}
