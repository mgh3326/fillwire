package ussrc

import "github.com/mgh3326/fillwire/internal/chartapi"

// MinuteAdapters returns the 1m adapters: per regular venue (NASD, NYSE, AMEX)
// the regular session (which also answers session=regular), the premarket and
// the aftermarket, and one per day-market venue (BAQ, BAY, BAA).
func MinuteAdapters(m *Minutes) []chartapi.Adapter {
	var out []chartapi.Adapter
	for _, venue := range regularVenues {
		for _, session := range []string{"", chartapi.SessionPre, chartapi.SessionPost} {
			out = append(out, chartapi.Adapter{
				Market: Market, Venue: venue, Interval: chartapi.Interval1m,
				Session: session, SessionParam: session == "",
				Schedule: MinuteSchedule{Calendar: m.Calendar, Session: session},
				Fetcher:  m, Symbol: Symbol, MaxBars: MaxMinuteBars,
			})
		}
	}
	for _, venue := range dayVenues {
		out = append(out, chartapi.Adapter{
			Market: Market, Venue: venue, Interval: chartapi.Interval1m,
			Schedule: MinuteSchedule{Calendar: m.Calendar, Day: true},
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
