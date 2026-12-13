package marketminute

import "time"

// USRegularBounds returns the XNYS regular-session open and close of the ET
// date of at (09:30 to 16:00 ET, or the us_early_close time), and false on a
// weekend or a us_closed day. It is the window Segment labels US_REGULAR; the
// chart API reads it to know which minutes a regular-venue series expects.
func (c *Calendar) USRegularBounds(at time.Time) (open, close time.Time, ok bool) {
	return c.usRegularBounds(at)
}

// USDayWindows returns the calendar's day-market windows that overlap
// [from, until), in start order, each as [start, end). The windows are the
// operator's listed ones: nothing is inferred outside them.
func (c *Calendar) USDayWindows(from, until time.Time) [][2]time.Time {
	var out [][2]time.Time
	for _, window := range c.usDayWindows {
		if window.start.Before(until) && from.Before(window.end) {
			out = append(out, [2]time.Time{window.start, window.end})
		}
	}
	return out
}
