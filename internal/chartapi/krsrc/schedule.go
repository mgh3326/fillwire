package krsrc

import (
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi"
	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/sourcepool"
)

// FinalAfterOpen is the writer contract's margin for an equity minute: a bar
// is written once its start + 60 s + 10 s is over (marketminute.IsClosed).
const FinalAfterOpen = 70 * time.Second

// dayFinalAfterOpen: a daily bar is dated at 00:00 UTC, which is 09:00 KST;
// it is final when the KST date has moved on (dailycandle.DropNotYetFinal), so
// 15 hours after its open.
const dayFinalAfterOpen = 15 * time.Hour

// maxSpan bounds how far one Slots call walks. A request holds at most a few
// thousand slots (Adapter.MaxBars); a span past a year only comes from a
// caller error.
const maxSpan = 366 * 24 * time.Hour

// poolOf is the sourcepool pool of a KR venue: the series of one venue is read
// from one pool, so a KRX series never holds an NXT minute and the reverse.
func poolOf(venue string) (sourcepool.Pool, bool) {
	switch venue {
	case "KRX":
		return sourcepool.PoolKRXRegular, true
	case "NTX":
		return sourcepool.PoolNXT, true
	}
	return "", false
}

// MinuteSchedule is the 1m schedule of one KR venue. A minute is expected only
// inside the venue's served session on a KRX trading day:
//
//   - KRX: the regular session (KRX_REGULAR). The calendar's regular bounds
//     apply, so a late opening day (the first trading day of the year, an
//     exam day from kr_sessions) does not expect the minutes before it opens.
//     KRX_AFTER is not a pool (the source pool serves regular sessions), so
//     those minutes are never expected here.
//   - NTX: NXT_PRE, NXT_OVERLAP and NXT_POST, which are the pool's segments.
//
// A minute outside these windows, on a weekend or on a closed day is not a
// slot, so it is never reported not_collected.
type MinuteSchedule struct {
	Venue    string
	Calendar *marketminute.Calendar
}

// expected applies the same session limits when validating a fetched minute.
func (s MinuteSchedule) expected(t time.Time) bool {
	if s.Venue == "KRX" {
		open, closeAt, ok := s.Calendar.KRRegularBounds(t)
		return ok && !t.Before(open) && t.Before(closeAt)
	}
	pool, ok := poolOf(s.Venue)
	return ok && pool.AcceptsSegment(s.Calendar.Segment("kr", s.Venue, t))
}

// Slots returns the expected minute starts in r, ascending, and false when r
// holds more than max slots or spans more than a year.
func (s MinuteSchedule) Slots(r chartapi.Range, max int) ([]time.Time, bool) {
	if r.Empty() {
		return nil, true
	}
	if r.Until.Sub(r.From) > maxSpan {
		return nil, false
	}
	var out []time.Time
	first := r.From.UTC().Truncate(time.Minute)
	if first.Before(r.From) {
		first = first.Add(time.Minute)
	}
	pool, ok := poolOf(s.Venue)
	if !ok {
		return nil, true
	}
	// Walk KST days. KRX uses the calendar's full regular session, while
	// NTX uses the fixed day envelope and accepts only its own segments.
	local := first.In(kst.Zone)
	day := time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, kst.Zone)
	for ; day.Before(r.Until); day = day.AddDate(0, 0, 1) {
		from, until := day.Add(8*time.Hour), day.Add(20*time.Hour)
		if s.Venue == "KRX" {
			var open bool
			from, until, open = s.Calendar.KRRegularBounds(day)
			if !open {
				continue
			}
		} else if !s.Calendar.KRTradingDay(day) {
			continue
		}
		if from.Before(first) {
			from = first
		}
		for t := from; t.Before(until) && t.Before(r.Until); t = t.Add(time.Minute) {
			if s.Venue != "KRX" && !pool.AcceptsSegment(s.Calendar.Segment("kr", s.Venue, t)) {
				continue
			}
			if len(out) == max {
				return nil, false
			}
			out = append(out, t.UTC())
		}
	}
	return out, true
}

// Windows returns full trading segments intersecting the range. It uses the
// minute schedule's calendar and session rules, including late openings.
func (s MinuteSchedule) Windows(from, until time.Time) [][2]time.Time {
	local := from.In(kst.Zone)
	day := time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, kst.Zone)
	var out [][2]time.Time
	for ; day.Before(until); day = day.AddDate(0, 0, 1) {
		minutes, _ := s.Slots(chartapi.Range{From: day, Until: day.AddDate(0, 0, 1)}, 24*60)
		for len(minutes) > 0 {
			start := minutes[0]
			end := start.Add(time.Minute)
			i := 1
			for i < len(minutes) && minutes[i].Equal(end) {
				end = end.Add(time.Minute)
				i++
			}
			if start.Before(until) && from.Before(end) {
				out = append(out, [2]time.Time{start, end})
			}
			minutes = minutes[i:]
		}
	}
	return out
}

// FinalAt is the minute's start plus FinalAfterOpen.
func (MinuteSchedule) FinalAt(open time.Time) time.Time { return open.Add(FinalAfterOpen) }

// Next is the start of the minute after the one holding t.
func (MinuteSchedule) Next(t time.Time) time.Time {
	return t.UTC().Truncate(time.Minute).Add(time.Minute)
}

// DaySchedule is the 1d schedule: one bar per KRX trading day, dated 00:00 UTC
// of the KST date (the daily writer's key), expected on trading days only.
type DaySchedule struct {
	Calendar *marketminute.Calendar
}

// Slots returns the trading-day bar times in r, ascending.
func (s DaySchedule) Slots(r chartapi.Range, max int) ([]time.Time, bool) {
	if r.Empty() {
		return nil, true
	}
	if r.Until.Sub(r.From) > 20*maxSpan {
		return nil, false
	}
	first := r.From.UTC().Truncate(24 * time.Hour)
	if first.Before(r.From) {
		first = first.Add(24 * time.Hour)
	}
	var out []time.Time
	for t := first; t.Before(r.Until); t = t.Add(24 * time.Hour) {
		if !s.Calendar.KRTradingDay(t) {
			continue
		}
		if len(out) == max {
			return nil, false
		}
		out = append(out, t)
	}
	return out, true
}

// FinalAt is open plus 15 h: the KST date has moved on.
func (DaySchedule) FinalAt(open time.Time) time.Time { return open.Add(dayFinalAfterOpen) }

// Next is the next 00:00 UTC after t's day.
func (DaySchedule) Next(t time.Time) time.Time {
	return t.UTC().Truncate(24 * time.Hour).Add(24 * time.Hour)
}
