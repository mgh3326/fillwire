package marketminute

import (
	"bytes"
	"errors"
	"fmt"
	"time"

	// The distroless image has no zoneinfo; embed it for America/New_York.
	_ "time/tzdata"

	"github.com/mgh3326/fillwire/internal/jsonx"
	"github.com/mgh3326/fillwire/internal/kst"
)

// Session labels written to the shadow rows. They are the vocabulary of
// auto_trader's session_segment_of; UNKNOWN is a value, not an error.
const (
	SegmentUnknown    = "UNKNOWN"
	SegmentKRXRegular = "KRX_REGULAR"
	SegmentKRXAfter   = "KRX_AFTER"
	SegmentNXTPre     = "NXT_PRE"
	SegmentNXTOverlap = "NXT_OVERLAP"
	SegmentNXTPost    = "NXT_POST"
	SegmentUSPre      = "US_PRE"
	SegmentUSRegular  = "US_REGULAR"
	SegmentUSPost     = "US_POST"
)

// ErrCalendar is wrapped by every calendar configuration the loader refuses.
var ErrCalendar = errors.New("marketminute: invalid calendar")

// Eastern is US Eastern time, for the US session windows.
var Eastern = mustLoadLocation("America/New_York")

func mustLoadLocation(name string) *time.Location {
	location, err := time.LoadLocation(name)
	if err != nil {
		panic("marketminute: embedded tzdata lacks " + name)
	}
	return location
}

// dayKey is the local calendar date of an instant in location.
func dayKey(at time.Time, location *time.Location) string {
	return at.In(location).Format("2006-01-02")
}

type calendarFile struct {
	KRClosed []string `json:"kr_closed"`
	// KRSessions overrides the KRX regular-session bounds of a trading day
	// (KST "HH:MM"), e.g. the college entrance exam day. Optional.
	KRSessions   map[string]krSessionFile `json:"kr_sessions"`
	USClosed     []string                 `json:"us_closed"`
	USEarlyClose map[string]string        `json:"us_early_close"`
	USDayMarket  []dayWindowFile          `json:"us_day_market"`
}

type clockTime struct {
	hour, minute int
}

type krSessionFile struct {
	Open  string `json:"open"`
	Close string `json:"close"`
}

func (c clockTime) on(day time.Time) time.Time {
	return day.Add(time.Duration(c.hour)*time.Hour + time.Duration(c.minute)*time.Minute)
}

// Calendar is the exchange calendar the shadow poller labels bars with.
//
// Go cannot reproduce auto_trader's exchange_calendars data, so the operator
// supplies the closed days and US early closes from that same calendar. The
// file carries closures, not an open-day list: weekends are closed, and every
// other weekday is open unless named in the file. A closed day missing from
// the file is therefore labelled as a session, so the operator must copy
// every holiday from auto_trader's calendar. LoadCalendar refuses any
// malformed entry.
type Calendar struct {
	krClosed     map[string]bool
	krSessions   map[string][2]clockTime
	usClosed     map[string]bool
	usEarlyClose map[string]clockTime
	// usDayWindows are the day-market windows. The closed days above do not
	// apply to them.
	usDayWindows []dayWindow
}

// LoadCalendar parses the calendar JSON. Unknown fields are refused so a
// misspelled key cannot silently open a closed day.
func LoadCalendar(data []byte) (*Calendar, error) {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nil, fmt.Errorf("%w: root must be a JSON object", ErrCalendar)
	}
	var file calendarFile
	if err := jsonx.DecodeStrict(data, &file); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCalendar, err)
	}
	calendar := &Calendar{
		krClosed:     make(map[string]bool, len(file.KRClosed)),
		krSessions:   make(map[string][2]clockTime, len(file.KRSessions)),
		usClosed:     make(map[string]bool, len(file.USClosed)),
		usEarlyClose: make(map[string]clockTime, len(file.USEarlyClose)),
	}
	for _, day := range file.KRClosed {
		key, err := parseCalendarDay(day)
		if err != nil {
			return nil, err
		}
		calendar.krClosed[key] = true
	}
	for day, session := range file.KRSessions {
		key, err := parseCalendarDay(day)
		if err != nil {
			return nil, err
		}
		open, err := parseClockTime(session.Open)
		if err != nil {
			return nil, err
		}
		close, err := parseClockTime(session.Close)
		if err != nil {
			return nil, err
		}
		if open.hour*60+open.minute >= close.hour*60+close.minute {
			return nil, fmt.Errorf("%w: kr_sessions %s opens at or after it closes", ErrCalendar, key)
		}
		calendar.krSessions[key] = [2]clockTime{open, close}
	}
	for _, day := range file.USClosed {
		key, err := parseCalendarDay(day)
		if err != nil {
			return nil, err
		}
		calendar.usClosed[key] = true
	}
	for day, raw := range file.USEarlyClose {
		key, err := parseCalendarDay(day)
		if err != nil {
			return nil, err
		}
		clock, err := parseClockTime(raw)
		if err != nil {
			return nil, err
		}
		calendar.usEarlyClose[key] = clock
	}
	windows, err := parseDayWindows(file.USDayMarket)
	if err != nil {
		return nil, err
	}
	calendar.usDayWindows = windows
	return calendar, nil
}

func parseCalendarDay(raw string) (string, error) {
	day, err := time.Parse("2006-01-02", raw)
	if err != nil {
		return "", fmt.Errorf("%w: closed day %q is not YYYY-MM-DD", ErrCalendar, raw)
	}
	return day.Format("2006-01-02"), nil
}

func parseClockTime(raw string) (clockTime, error) {
	parsed, err := time.Parse("15:04", raw)
	if err != nil {
		return clockTime{}, fmt.Errorf("%w: early close %q is not HH:MM", ErrCalendar, raw)
	}
	return clockTime{hour: parsed.Hour(), minute: parsed.Minute()}, nil
}

func weekday(day time.Time) bool {
	switch day.Weekday() {
	case time.Saturday, time.Sunday:
		return false
	default:
		return true
	}
}

func (c *Calendar) krTradingDay(day time.Time) bool {
	return weekday(day) && !c.krClosed[day.Format("2006-01-02")]
}

// KRTradingDay reports whether the KST date of at is a KRX trading day: a
// weekday not listed in kr_closed (the same test Segment uses).
func (c *Calendar) KRTradingDay(at time.Time) bool {
	return c.krTradingDay(at.In(kst.Zone))
}

// KRRegularBounds returns the XKRX regular-session open and close of the
// KST date of at, and false on a closed day. The bounds are 09:00-15:30
// KST, except that the first trading day of a year opens an hour late at
// 10:00 (the exchange's new-year rule, as auto_trader's XKRX calendar has
// it), and a kr_sessions entry overrides both.
func (c *Calendar) KRRegularBounds(at time.Time) (open, close time.Time, ok bool) {
	local := at.In(kst.Zone)
	day := time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, kst.Zone)
	if !c.krTradingDay(day) {
		return time.Time{}, time.Time{}, false
	}
	if session, ok := c.krSessions[day.Format("2006-01-02")]; ok {
		return session[0].on(day), session[1].on(day), true
	}
	open = day.Add(9 * time.Hour)
	first := time.Date(day.Year(), time.January, 1, 0, 0, 0, 0, kst.Zone)
	for !c.krTradingDay(first) {
		first = first.AddDate(0, 0, 1)
	}
	if first.Equal(day) {
		open = day.Add(10 * time.Hour)
	}
	return open, day.Add(15*time.Hour + 30*time.Minute), true
}

// usRegularBounds returns the XNYS regular-session bounds for the ET date of
// day. The close is 16:00 ET except on an early-close day.
func (c *Calendar) usRegularBounds(day time.Time) (time.Time, time.Time, bool) {
	local := day.In(Eastern)
	if !weekday(local) || c.usClosed[local.Format("2006-01-02")] {
		return time.Time{}, time.Time{}, false
	}
	open := time.Date(local.Year(), local.Month(), local.Day(), 9, 30, 0, 0, Eastern)
	closeHour, closeMinute := 16, 0
	if early, ok := c.usEarlyClose[local.Format("2006-01-02")]; ok {
		closeHour, closeMinute = early.hour, early.minute
	}
	closeAt := time.Date(local.Year(), local.Month(), local.Day(), closeHour, closeMinute, 0, 0, Eastern)
	return open, closeAt, true
}

// USRegularClose returns the XNYS regular close of date (YYYY-MM-DD): 16:00
// ET, or the us_early_close time. ok is false on a weekend, a us_closed day
// or an unreadable date.
func (c *Calendar) USRegularClose(date string) (time.Time, bool) {
	day, err := time.Parse("2006-01-02", date)
	if err != nil {
		return time.Time{}, false
	}
	noon := time.Date(day.Year(), day.Month(), day.Day(), 12, 0, 0, 0, Eastern)
	_, closeAt, ok := c.usRegularBounds(noon)
	return closeAt, ok
}

func within(clock, start, end int) bool { return start <= clock && clock < end }

// Segment is session_segment_of(market, venue, at): the session label of the
// one-minute bar that STARTS at at. Windows are start-inclusive and
// end-exclusive. Every unmodelled window, a non-trading day, an unknown venue
// and an unknown market are UNKNOWN.
func (c *Calendar) Segment(market, venue string, at time.Time) string {
	switch market {
	case "kr":
		return c.krSegment(venue, at)
	case "us":
		return c.usSegment(venue, at)
	default:
		return SegmentUnknown
	}
}

func (c *Calendar) krSegment(venue string, at time.Time) string {
	local := at.In(kst.Zone)
	if !c.krTradingDay(local) {
		return SegmentUnknown
	}
	clock := local.Hour()*60 + local.Minute()
	const (
		krxAfterOpen = 16 * 60
		krxAfterEnd  = 20 * 60
		nxtPreOpen   = 8 * 60
		nxtPreEnd    = 8*60 + 50
		nxtMainOpen  = 9 * 60
		nxtMainEnd   = 15*60 + 20
		nxtPostOpen  = 15*60 + 40
		nxtPostEnd   = 20 * 60
	)
	switch venue {
	case "KRX":
		open, closeAt, _ := c.KRRegularBounds(local)
		switch {
		case !at.Before(open) && at.Before(closeAt):
			return SegmentKRXRegular
		case !at.Before(closeAt) && within(clock, krxAfterOpen, krxAfterEnd):
			return SegmentKRXAfter
		}
	case "NTX":
		switch {
		case within(clock, nxtPreOpen, nxtPreEnd):
			return SegmentNXTPre
		case within(clock, nxtMainOpen, nxtMainEnd):
			return SegmentNXTOverlap
		case within(clock, nxtPostOpen, nxtPostEnd):
			return SegmentNXTPost
		}
	}
	return SegmentUnknown
}

func (c *Calendar) usSegment(venue string, at time.Time) string {
	switch venue {
	case "NASD", "NYSE", "AMEX":
	case VenueDayNASD, VenueDayNYSE, VenueDayAMEX:
		if c.inUSDayWindow(at, 0) {
			return SegmentUSDay
		}
		return SegmentUnknown
	default:
		return SegmentUnknown
	}
	local := at.In(Eastern)
	open, closeAt, ok := c.usRegularBounds(local)
	if !ok {
		return SegmentUnknown
	}
	utc := at.UTC()
	switch {
	case !utc.Before(open.UTC()) && utc.Before(closeAt.UTC()):
		return SegmentUSRegular
	}
	openLocal, closeLocal := open.In(Eastern), closeAt.In(Eastern)
	preOpen := time.Date(local.Year(), local.Month(), local.Day(), 4, 0, 0, 0, Eastern)
	afterClose := time.Date(local.Year(), local.Month(), local.Day(), 20, 0, 0, 0, Eastern)
	switch {
	case !local.Before(preOpen) && local.Before(openLocal):
		return SegmentUSPre
	case !local.Before(closeLocal) && local.Before(afterClose):
		return SegmentUSPost
	default:
		return SegmentUnknown
	}
}

// usSessionDate is the ET trading day of an instant: it rolls over at 20:00 ET,
// as auto_trader's session_segment.us_session_date does.
func usSessionDate(at time.Time) time.Time {
	local := at.In(Eastern)
	day := time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, Eastern)
	if local.Hour() >= 20 {
		day = day.AddDate(0, 0, 1)
	}
	return day
}
