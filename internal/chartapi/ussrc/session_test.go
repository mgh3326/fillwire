package ussrc_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi"
	"github.com/mgh3326/fillwire/internal/chartapi/ussrc"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/ratebudget"
	"github.com/mgh3326/fillwire/internal/sourcepool"
)

// etFrame returns KIS frame rows for the ET minutes [from, to) of date, one per
// minute, newest first as KIS sends them.
func etFrame(date string, from, to int) []marketminute.FrameRow {
	var rows []marketminute.FrameRow
	for minute := to - 1; minute >= from; minute-- {
		rows = append(rows, marketminute.FrameRow{
			DateTime: fmt.Sprintf("%s %02d:%02d", date, minute/60, minute%60),
			Open:     ptr("100.10"), High: ptr("100.20"), Low: ptr("100.00"), Close: ptr("100.15"), Volume: ptr("10"), Value: ptr("1001.5"),
		})
	}
	return rows
}

func ptr(s string) *string { return &s }

func hm(h, m int) int { return h*60 + m }

func sessionQuery(venue, session, from, to string, t *testing.T) chartapi.Query {
	return chartapi.Query{Market: "us", Venue: venue, Symbol: "AAPL", Interval: chartapi.Interval1m, Session: session,
		From: at(t, from), To: at(t, to)}
}

func TestPremarketSeriesAsksOnlyItsWindowAndNeverMixesSessions(t *testing.T) {
	now := at(t, "2026-12-11T14:20:30Z") // 09:20:30 ET: the 09:19 minute is final
	r := newRig(t, now, ratebudget.Limit{})
	// A page holding premarket minutes 08:00-09:19 plus two regular-session
	// minutes the source can label: the regular ones must not be this series'.
	frame := etFrame("2026-12-11", hm(8, 0), hm(9, 20))
	r.reader.frames["NASD"] = append(etFrame("2026-12-11", hm(9, 30), hm(9, 32)), frame...)

	resp, err := r.service.Bars(context.Background(), sessionQuery("NASD", "pre", "2026-12-11T09:00:00Z", "2026-12-11T15:00:00Z", t))
	if err != nil {
		t.Fatal(err)
	}
	if resp.Series.Session != chartapi.SessionPre {
		t.Fatalf("response series session = %q, want pre", resp.Series.Session)
	}
	// 04:00 ET through 09:20 ET: the schedule clips to the minutes that started.
	if len(resp.Bars) != 5*60+21 || !resp.Bars[0].Time.Equal(at(t, "2026-12-11T09:00:00Z")) || !resp.Bars[len(resp.Bars)-1].Time.Equal(at(t, "2026-12-11T14:20:00Z")) {
		t.Fatalf("%d slots %v..%v, want 04:00-09:20 ET", len(resp.Bars), resp.Bars[0].Time, resp.Bars[len(resp.Bars)-1].Time)
	}
	if resp.Fill.State != chartapi.FillOK || count(resp, chartapi.StatusConfirmed) != 80 {
		t.Fatalf("fill %+v, %d confirmed, want ok and the 80 minutes the page held", resp.Fill, count(resp, chartapi.StatusConfirmed))
	}
	if count(resp, chartapi.StatusNoTrade) != 0 || count(resp, chartapi.StatusNotCollected) != 240 {
		t.Fatalf("no_trade %d, not_collected %d: minutes the source did not send are not_collected, never invented",
			count(resp, chartapi.StatusNoTrade), count(resp, chartapi.StatusNotCollected))
	}
	if len(r.store.written) != 80 {
		t.Fatalf("written %d bars, want 80", len(r.store.written))
	}
	for _, bar := range r.store.written {
		if bar.Time.Before(at(t, "2026-12-11T13:00:00Z")) || !bar.Time.Before(at(t, "2026-12-11T14:20:00Z")) || bar.Source != "KIS" {
			t.Fatalf("written bar %v %s is not a premarket KIS minute", bar.Time, bar.Source)
		}
	}
	if len(r.reader.asked) != 1 || r.reader.asked[0] != (marketminute.Target{Market: "us", Symbol: "AAPL", Venue: "NASD"}) {
		t.Fatalf("source asked %+v, want one NASD read", r.reader.asked)
	}

	// The regular series of the same venue and symbol does not read those rows.
	regularSeries := chartapi.Series{Market: "us", Venue: "NASD", Symbol: "AAPL", Interval: chartapi.Interval1m}
	held, err := r.store.Read(context.Background(), regularSeries, chartapi.Range{From: at(t, "2026-12-11T09:00:00Z"), Until: at(t, "2026-12-11T15:00:00Z")})
	if err != nil {
		t.Fatal(err)
	}
	if len(held.Bars) != 0 {
		t.Fatalf("the regular series read %d premarket rows", len(held.Bars))
	}
	pre := regularSeries
	pre.Session = chartapi.SessionPre
	held, err = r.store.Read(context.Background(), pre, chartapi.Range{From: at(t, "2026-12-11T09:00:00Z"), Until: at(t, "2026-12-11T15:00:00Z")})
	if err != nil || len(held.Bars) != 80 {
		t.Fatalf("the premarket series reads %d rows, %v; want its 80", len(held.Bars), err)
	}
}

func TestAftermarketSeriesStartsAtTheCloseAndEndsAtTwentyOrSeventeenOnAnEarlyClose(t *testing.T) {
	calendar := mustCalendar(t)
	post := ussrc.MinuteSchedule{Calendar: calendar, Session: chartapi.SessionPost}
	pre := ussrc.MinuteSchedule{Calendar: calendar, Session: chartapi.SessionPre}
	count := func(s ussrc.MinuteSchedule, from, until string) (n int, first, last time.Time) {
		slots, ok := s.Slots(chartapi.Range{From: at(t, from), Until: at(t, until)}, 5000)
		if !ok {
			t.Fatalf("Slots(%s, %s) refused", from, until)
		}
		if len(slots) == 0 {
			return 0, time.Time{}, time.Time{}
		}
		return len(slots), slots[0], slots[len(slots)-1]
	}
	cases := []struct {
		name        string
		schedule    ussrc.MinuteSchedule
		from, until string
		n           int
		first, last string
	}{
		{"post, ordinary Friday 16:00-20:00 ET", post, "2026-12-11T12:00:00Z", "2026-12-12T12:00:00Z", 240, "2026-12-11T21:00:00Z", "2026-12-12T00:59:00Z"},
		{"post, early close 13:00-17:00 ET", post, "2026-12-24T12:00:00Z", "2026-12-25T12:00:00Z", 240, "2026-12-24T18:00:00Z", "2026-12-24T21:59:00Z"},
		{"post, Christmas closed", post, "2026-12-25T12:00:00Z", "2026-12-26T12:00:00Z", 0, "", ""},
		{"post, Saturday", post, "2026-12-12T12:00:00Z", "2026-12-13T12:00:00Z", 0, "", ""},
		{"pre, ordinary Friday 04:00-09:30 ET", pre, "2026-12-11T00:00:00Z", "2026-12-12T00:00:00Z", 330, "2026-12-11T09:00:00Z", "2026-12-11T14:29:00Z"},
		{"pre, early-close day still opens at 04:00", pre, "2026-12-24T00:00:00Z", "2026-12-25T00:00:00Z", 330, "2026-12-24T09:00:00Z", "2026-12-24T14:29:00Z"},
		{"pre, Christmas closed", pre, "2026-12-25T00:00:00Z", "2026-12-26T00:00:00Z", 0, "", ""},
		{"pre, first day on EDT", pre, "2026-03-09T00:00:00Z", "2026-03-10T00:00:00Z", 330, "2026-03-09T08:00:00Z", "2026-03-09T13:29:00Z"},
		{"post, last day on EST", post, "2026-03-06T12:00:00Z", "2026-03-07T12:00:00Z", 240, "2026-03-06T21:00:00Z", "2026-03-07T00:59:00Z"},
	}
	for _, tc := range cases {
		n, first, last := count(tc.schedule, tc.from, tc.until)
		if n != tc.n || (tc.n > 0 && (!first.Equal(at(t, tc.first)) || !last.Equal(at(t, tc.last)))) {
			t.Errorf("%s: %d slots %v..%v, want %d %s..%s", tc.name, n, first, last, tc.n, tc.first, tc.last)
		}
	}
	// Next hops from the last post minute of a day to the next trading day's
	// 04:00 ET premarket open, and over the closed Christmas.
	if got := pre.Next(at(t, "2026-12-11T14:29:30Z")); !got.Equal(at(t, "2026-12-14T09:00:00Z")) {
		t.Errorf("pre Next after the last premarket minute = %v, want Monday 04:00 ET", got)
	}
	if got := post.Next(at(t, "2026-12-24T21:59:30Z")); !got.Equal(at(t, "2026-12-28T21:00:00Z")) {
		t.Errorf("post Next after the early-close day = %v, want Monday 16:00 ET", got)
	}
}

func TestAftermarketOnAnEarlyCloseDayAsksAndStoresNothingAfterSeventeen(t *testing.T) {
	now := at(t, "2026-12-24T22:30:30Z") // 17:30:30 ET
	r := newRig(t, now, ratebudget.Limit{})
	// Page: 16:30-17:09 ET. The calendar labels 17:00-17:09 US_POST too, but
	// that is outside the early-close aftermarket window.
	r.reader.frames["NASD"] = etFrame("2026-12-24", hm(16, 30), hm(17, 10))
	resp, err := r.service.Bars(context.Background(), sessionQuery("NASD", "post", "2026-12-24T21:30:00Z", "2026-12-24T23:00:00Z", t))
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Bars) != 30 || !resp.Bars[0].Time.Equal(at(t, "2026-12-24T21:30:00Z")) || !resp.Bars[29].Time.Equal(at(t, "2026-12-24T21:59:00Z")) {
		t.Fatalf("%d slots, want 30 (16:30-16:59 ET): the window ends at 17:00 ET", len(resp.Bars))
	}
	if count(resp, chartapi.StatusConfirmed) != 30 || len(r.store.written) != 30 {
		t.Fatalf("%d confirmed, %d written, want 30 each", count(resp, chartapi.StatusConfirmed), len(r.store.written))
	}
	for _, bar := range r.store.written {
		if !bar.Time.Before(at(t, "2026-12-24T22:00:00Z")) {
			t.Fatalf("written %v: at or after 17:00 ET on an early-close day", bar.Time)
		}
	}
}

func TestAftermarketOnAnOrdinaryDayKeepsTheMinutesUpToTwenty(t *testing.T) {
	now := at(t, "2026-12-11T23:30:30Z") // 18:30:30 ET
	r := newRig(t, now, ratebudget.Limit{})
	r.reader.frames["NASD"] = etFrame("2026-12-11", hm(15, 55), hm(18, 29))
	resp, err := r.service.Bars(context.Background(), sessionQuery("NASD", "post", "2026-12-11T20:55:00Z", "2026-12-12T02:00:00Z", t))
	if err != nil {
		t.Fatal(err)
	}
	// The slots run 16:00-18:30 ET (clipped to the started minutes); the page
	// held 16:00-18:28 (15:55-15:59 are regular minutes, dropped by segment).
	if len(resp.Bars) != 151 || resp.Bars[0].Time.Before(at(t, "2026-12-11T21:00:00Z")) {
		t.Fatalf("%d slots from %v, want 151 from 16:00 ET", len(resp.Bars), resp.Bars[0].Time)
	}
	if count(resp, chartapi.StatusConfirmed) != 149 || len(r.store.written) != 149 {
		t.Fatalf("%d confirmed, %d written, want 149 (16:00-18:28 ET)", count(resp, chartapi.StatusConfirmed), len(r.store.written))
	}
	for _, bar := range r.store.written {
		if bar.Time.Before(at(t, "2026-12-11T21:00:00Z")) {
			t.Fatalf("written %v: a regular-session minute entered the aftermarket series", bar.Time)
		}
	}
}

func TestPreAndPostSeriesDoNotCoalesceAndRouteToTheirOwnPools(t *testing.T) {
	pre := chartapi.Series{Market: "us", Venue: "NASD", Symbol: "AAPL", Interval: chartapi.Interval1m, Session: chartapi.SessionPre}
	post := pre
	post.Session = chartapi.SessionPost
	regular := pre
	regular.Session = ""
	keys := map[string]bool{pre.Key(): true, post.Key(): true, regular.Key(): true}
	if len(keys) != 3 {
		t.Fatalf("series keys collide: %v", keys)
	}
	if regular.Key() != "us|NASD|AAPL|1m" {
		t.Fatalf("regular series key = %q, want the key it had before sessions existed", regular.Key())
	}
	for _, tc := range []struct {
		venue, session string
		want           sourcepool.Pool
		ok             bool
	}{
		{"NASD", "", sourcepool.PoolUSRegular, true},
		{"NYSE", chartapi.SessionPre, sourcepool.PoolUSPre, true},
		{"AMEX", chartapi.SessionPost, sourcepool.PoolUSPost, true},
		{"BAQ", "", sourcepool.PoolUSDay, true},
		{"BAQ", chartapi.SessionPre, "", false},
		{"NASD", "overnight", "", false},
	} {
		if got, ok := ussrc.PoolOf(tc.venue, tc.session); got != tc.want || ok != tc.ok {
			t.Errorf("PoolOf(%s, %q) = %q, %v; want %q, %v", tc.venue, tc.session, got, ok, tc.want, tc.ok)
		}
	}
	// The fetcher refuses a day venue with a session and any session on 1d.
	minutes := &ussrc.Minutes{Calendar: mustCalendar(t)}
	bad := chartapi.Series{Market: "us", Venue: "BAQ", Symbol: "AAPL", Interval: chartapi.Interval1m, Session: chartapi.SessionPre}
	now := at(t, "2026-12-11T14:50:30Z")
	if _, err := minutes.Fetch(context.Background(), bad, chartapi.Range{From: now.Add(-time.Hour), Until: now}); !errors.Is(err, ussrc.ErrSeries) {
		t.Errorf("minute fetcher accepted %s: %v", bad.Key(), err)
	}
}

func TestSessionOnADayVenueOrAnUnknownValueIsRefused(t *testing.T) {
	r := newRig(t, at(t, "2026-12-11T14:50:30Z"), ratebudget.Limit{})
	for _, q := range []chartapi.Query{
		sessionQuery("BAQ", "pre", "2026-12-11T01:00:00Z", "2026-12-11T01:10:00Z", t),
		sessionQuery("BAQ", "regular", "2026-12-11T01:00:00Z", "2026-12-11T01:10:00Z", t),
	} {
		if _, err := r.service.Bars(context.Background(), q); !errors.Is(err, chartapi.ErrUnsupported) {
			t.Errorf("%s session=%s: err = %v, want unsupported", q.Venue, q.Session, err)
		}
	}
	q := sessionQuery("NASD", "overnight", "2026-12-11T14:30:00Z", "2026-12-11T14:40:00Z", t)
	if _, err := r.service.Bars(context.Background(), q); !errors.Is(err, chartapi.ErrInvalid) {
		t.Errorf("session=overnight: err = %v, want invalid", err)
	}
	q = sessionQuery("NASD", "pre", "2026-12-11T14:30:00Z", "2026-12-11T14:40:00Z", t)
	q.Interval = chartapi.Interval1d
	if _, err := r.service.Bars(context.Background(), q); !errors.Is(err, chartapi.ErrInvalid) {
		t.Errorf("session=pre on 1d: err = %v, want invalid", err)
	}
	if r.reader.calls.Load() != 0 {
		t.Fatal("a refused request reached a source")
	}
}
