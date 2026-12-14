package ussrc

import (
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi"
	"github.com/mgh3326/fillwire/internal/marketminute"
)

// maxSpan bounds how far a schedule walks: a range wider than this is refused
// (ok=false) instead of walked.
const maxSpan = 366 * 24 * time.Hour

// searchAhead is how far Next looks for the next session open.
const searchAhead = 16 * 24 * time.Hour

func ceilMinute(t time.Time) time.Time {
	floor := t.UTC().Truncate(time.Minute)
	if floor.Before(t) {
		return floor.Add(time.Minute)
	}
	return floor
}

func laterOf(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

func earlierOf(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

// MinuteSchedule is the 1m schedule of one session kind: the regular session
// (XNYS open to close of each trading day), the premarket or aftermarket of a
// trading day, or the calendar's day-market windows. A slot outside every
// window is not expected.
type MinuteSchedule struct {
	Calendar *marketminute.Calendar
	// Day selects the day-market windows instead of the regular session.
	Day bool
	// Session selects the premarket (chartapi.SessionPre) or the aftermarket
	// (chartapi.SessionPost) of each XNYS trading day; empty is the regular
	// session. It is ignored when Day is set.
	Session string
}

// Extended-hours bounds in ET: the premarket opens at 04:00; the aftermarket
// ends at 20:00, or at 17:00 on an early-close day.
const (
	premarketOpenHour    = 4
	aftermarketEndHour   = 20
	earlyAftermarketEnd  = 17
	regularCloseHourET   = 16
	regularCloseMinuteET = 0
)

// extendedWindow is the premarket or aftermarket window of the trading day
// whose regular bounds are open and closeAt, [start, end) in UTC.
func (s MinuteSchedule) extendedWindow(open, closeAt time.Time) (start, end time.Time) {
	local := open.In(marketminute.Eastern)
	date := func(hour, minute int) time.Time {
		return time.Date(local.Year(), local.Month(), local.Day(), hour, minute, 0, 0, marketminute.Eastern).UTC()
	}
	if s.Session == chartapi.SessionPre {
		return date(premarketOpenHour, 0), open.UTC()
	}
	endHour := aftermarketEndHour
	if early := closeAt.In(marketminute.Eastern); early.Hour() != regularCloseHourET || early.Minute() != regularCloseMinuteET {
		endHour = earlyAftermarketEnd
	}
	return closeAt.UTC(), date(endHour, 0)
}

// Windows returns the session windows that overlap [from, until), ascending,
// each [open, close).
func (s MinuteSchedule) Windows(from, until time.Time) [][2]time.Time {
	if s.Day {
		return s.Calendar.USDayWindows(from, until)
	}
	var out [][2]time.Time
	eastern := from.In(marketminute.Eastern)
	// Walk ET dates at noon, so a DST change never skips or repeats a date.
	day := time.Date(eastern.Year(), eastern.Month(), eastern.Day(), 12, 0, 0, 0, marketminute.Eastern)
	for ; day.Before(until.Add(24 * time.Hour)); day = day.AddDate(0, 0, 1) {
		open, closeAt, ok := s.Calendar.USRegularBounds(day)
		if !ok {
			continue
		}
		start, end := open.UTC(), closeAt.UTC()
		if s.Session != "" {
			start, end = s.extendedWindow(open, closeAt)
		}
		if start.Before(until) && from.Before(end) {
			out = append(out, [2]time.Time{start, end})
		}
	}
	return out
}

// Slots lists the minute starts inside a session window in r.
func (s MinuteSchedule) Slots(r chartapi.Range, max int) ([]time.Time, bool) {
	if r.Empty() {
		return nil, true
	}
	if r.Until.Sub(r.From) > maxSpan {
		return nil, false
	}
	var out []time.Time
	for _, window := range s.Windows(r.From, r.Until) {
		start := ceilMinute(laterOf(window[0], r.From))
		end := earlierOf(window[1], r.Until)
		for t := start; t.Before(end); t = t.Add(time.Minute) {
			if len(out) >= max {
				return nil, false
			}
			out = append(out, t)
		}
	}
	return out, true
}

// FinalAt is the minute's start plus the writer contract's 70 seconds.
func (s MinuteSchedule) FinalAt(open time.Time) time.Time {
	return open.Add(MinuteFinalAfterOpen)
}

// Next is the first slot start after the slot holding t: the next minute when
// it is inside a session, else the next session's first minute. When the
// calendar lists no later window it is the next minute (a range ending there
// holds no slot past the last window).
func (s MinuteSchedule) Next(t time.Time) time.Time {
	next := t.UTC().Truncate(time.Minute).Add(time.Minute)
	windows := s.Windows(next, next.Add(searchAhead))
	if len(windows) == 0 {
		return next
	}
	return ceilMinute(laterOf(windows[0][0], next))
}

// DaySchedule is the 1d schedule: one bar per XNYS trading day, dated at 00:00
// UTC, final at that day's regular close (the writer contract requires a
// proven XNYS close, early closes included).
type DaySchedule struct {
	Calendar *marketminute.Calendar
}

func (s DaySchedule) closeOf(day time.Time) (time.Time, bool) {
	return s.Calendar.USRegularClose(day.UTC().Format("2006-01-02"))
}

// Slots lists the trading-day bar times in r.
func (s DaySchedule) Slots(r chartapi.Range, max int) ([]time.Time, bool) {
	if r.Empty() {
		return nil, true
	}
	if r.Until.Sub(r.From) > 20*maxSpan {
		return nil, false
	}
	var out []time.Time
	day := r.From.UTC().Truncate(24 * time.Hour)
	if day.Before(r.From) {
		day = day.AddDate(0, 0, 1)
	}
	for ; day.Before(r.Until); day = day.AddDate(0, 0, 1) {
		if _, ok := s.closeOf(day); !ok {
			continue
		}
		if len(out) >= max {
			return nil, false
		}
		out = append(out, day)
	}
	return out, true
}

// FinalAt is the regular close of the bar's trading date.
func (s DaySchedule) FinalAt(open time.Time) time.Time {
	if closeAt, ok := s.closeOf(open); ok {
		return closeAt.UTC()
	}
	return open.Add(24 * time.Hour)
}

// dateOf is the trading date t belongs to: a bar open time (00:00 UTC) is its
// own date, any other instant (the service's "now") is dated by the ET day it
// falls in.
func dateOf(t time.Time) time.Time {
	utc := t.UTC()
	if utc.Equal(utc.Truncate(24 * time.Hour)) {
		return utc
	}
	eastern := t.In(marketminute.Eastern)
	return time.Date(eastern.Year(), eastern.Month(), eastern.Day(), 0, 0, 0, 0, time.UTC)
}

// Next is the 00:00 UTC of the first trading date after the date of t.
func (s DaySchedule) Next(t time.Time) time.Time {
	day := dateOf(t)
	for i := 1; i <= 16; i++ {
		candidate := day.AddDate(0, 0, i)
		if _, ok := s.closeOf(candidate); ok {
			return candidate
		}
	}
	return day.AddDate(0, 0, 1)
}
