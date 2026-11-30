package marketminute

import (
	"testing"
	"time"
)

func TestExportedSessionAccessors(t *testing.T) {
	calendar, err := LoadCalendar([]byte(`{"kr_closed":["2026-12-25"],"us_closed":["2026-11-26"],"us_early_close":{"2026-11-27":"13:00"}}`))
	if err != nil {
		t.Fatal(err)
	}
	for date, want := range map[string]bool{"2026-12-24": true, "2026-12-25": false, "2026-12-26": false, "bad": false} {
		if got := calendar.KRTradingDay(date); got != want {
			t.Errorf("KRTradingDay(%s) = %v, want %v", date, got, want)
		}
	}
	if closeAt, ok := calendar.USRegularClose("2026-11-27"); !ok || !closeAt.Equal(time.Date(2026, 11, 27, 18, 0, 0, 0, time.UTC)) {
		t.Errorf("early close = %s %v, want 13:00 ET", closeAt, ok)
	}
	if closeAt, ok := calendar.USRegularClose("2026-11-25"); !ok || !closeAt.Equal(time.Date(2026, 11, 25, 21, 0, 0, 0, time.UTC)) {
		t.Errorf("regular close = %s %v, want 16:00 EST", closeAt, ok)
	}
	for _, date := range []string{"2026-11-26", "2026-11-28", "nope"} {
		if _, ok := calendar.USRegularClose(date); ok {
			t.Errorf("USRegularClose(%s) is a session", date)
		}
	}
}
