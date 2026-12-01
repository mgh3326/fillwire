package krdiscovery

import (
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
)

// TradingDay reports whether the KST date of at is a KRX trading day.
// marketminute.Calendar satisfies it.
type TradingDay interface {
	KRTradingDay(at time.Time) bool
}

// Window is what the discovery loop reads at one minute: a label for the
// records and the venues whose ranking is live.
type Window struct {
	Label  string
	Venues []Venue
}

// window is one KST clock range, start inclusive and end exclusive.
type window struct {
	start, end time.Duration
	venue      Venue
	label      string
}

// windows are the sessions the ranking is read in (KST):
//
//	08:00-08:50 NXT pre-market            NXT
//	09:00-15:30 KRX regular               KRX
//	09:00-15:20 NXT main market           NXT
//	15:40-20:00 NXT after-market          NXT
//	16:00-20:00 KRX after-market          KRX
//
// The KRX after-market bounds are marketminute's KRX_AFTER segment
// (calendar.go krSegment: 16:00-20:00), so a symbol the KR writer labels
// KRX_AFTER is also one discovery can find.
//
// NXT's main market opens 09:00:30; the 09:00 read finds the NXT ranking
// as it stands, which is harmless.
var windows = []window{
	{8 * time.Hour, 8*time.Hour + 50*time.Minute, VenueNXT, "nxt_pre"},
	{9 * time.Hour, 15*time.Hour + 30*time.Minute, VenueKRX, "regular"},
	{9 * time.Hour, 15*time.Hour + 20*time.Minute, VenueNXT, "regular"},
	{15*time.Hour + 40*time.Minute, 20 * time.Hour, VenueNXT, "after"},
	{16 * time.Hour, 20 * time.Hour, VenueKRX, "after"},
}

// WindowAt returns the venues to read at the given time. Outside every
// window, or on a day the calendar closes, it returns no venue and the label
// "closed".
func WindowAt(at time.Time, calendar TradingDay) Window {
	local := at.In(kst.Zone)
	if calendar != nil && !calendar.KRTradingDay(local) {
		return Window{Label: "closed"}
	}
	if wd := local.Weekday(); wd == time.Saturday || wd == time.Sunday {
		return Window{Label: "closed"}
	}
	clock := time.Duration(local.Hour())*time.Hour + time.Duration(local.Minute())*time.Minute + time.Duration(local.Second())*time.Second
	out := Window{Label: "closed"}
	for _, w := range windows {
		if w.start <= clock && clock < w.end {
			out.Label = w.label
			out.Venues = append(out.Venues, w.venue)
		}
	}
	return out
}

// Surfaces lists the reads of one window: per venue, rising then falling,
// each across the bands.
func Surfaces(w Window, bands []Band) []Surface {
	var out []Surface
	for _, venue := range w.Venues {
		for _, direction := range []Direction{Up, Down} {
			for _, band := range bands {
				out = append(out, Surface{Venue: venue, Direction: direction, Band: band})
			}
		}
	}
	return out
}

// sessionDay is the KST date the promoted set belongs to.
func sessionDay(at time.Time) string {
	return at.In(kst.Zone).Format("2006-01-02")
}
