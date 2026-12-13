package ussrc

import "github.com/mgh3326/fillwire/internal/chartapi"

// MinuteAdapters returns the 1m adapters: one per regular venue (NASD, NYSE,
// AMEX) and one per day-market venue (BAQ, BAY, BAA).
func MinuteAdapters(m *Minutes) []chartapi.Adapter {
	var out []chartapi.Adapter
	for _, venue := range append(append([]string(nil), regularVenues...), dayVenues...) {
		out = append(out, chartapi.Adapter{
			Market: Market, Venue: venue, Interval: chartapi.Interval1m,
			Schedule: MinuteSchedule{Calendar: m.Calendar, Day: contains(dayVenues, venue)},
			Fetcher:  m, Symbol: Symbol, MaxBars: MaxMinuteBars,
		})
	}
	return out
}

// DailyAdapters returns the 1d adapters: one per listing exchange (NASD, NYSE,
// AMEX). The day market has no daily table.
func DailyAdapters(d *Daily) []chartapi.Adapter {
	var out []chartapi.Adapter
	for _, venue := range regularVenues {
		out = append(out, chartapi.Adapter{
			Market: Market, Venue: venue, Interval: chartapi.Interval1d,
			Schedule: DaySchedule{Calendar: d.Calendar},
			Fetcher:  d, Symbol: Symbol, MaxBars: MaxDayBars,
		})
	}
	return out
}
