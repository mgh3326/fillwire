package marketminute

import (
	"errors"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
)

// The XKRX bounds the auction writer uses (hk 7544): 09:00-15:30, a 10:00
// open on the first trading day of a year, and kr_sessions overrides.
func TestKRRegularBounds(t *testing.T) {
	calendar, err := LoadCalendar([]byte(`{"kr_closed":["2026-12-31","2027-01-01"],
		"kr_sessions":{"2026-11-19":{"open":"10:00","close":"16:30"}}}`))
	if err != nil {
		t.Fatal(err)
	}
	at := func(y int, m time.Month, d, h, min int) time.Time { return time.Date(y, m, d, h, min, 0, 0, kst.Zone) }
	for _, tc := range []struct {
		day         time.Time
		open, close time.Time
		ok          bool
	}{
		{at(2026, 11, 30, 12, 0), at(2026, 11, 30, 9, 0), at(2026, 11, 30, 15, 30), true},
		{at(2026, 11, 19, 7, 0), at(2026, 11, 19, 10, 0), at(2026, 11, 19, 16, 30), true},
		// 2027-01-01 is closed and 01-02/03 are a weekend: Monday 01-04 is
		// the year's first trading day.
		{at(2027, 1, 4, 0, 0), at(2027, 1, 4, 10, 0), at(2027, 1, 4, 15, 30), true},
		{at(2027, 1, 5, 0, 0), at(2027, 1, 5, 9, 0), at(2027, 1, 5, 15, 30), true},
		{at(2026, 12, 31, 9, 0), time.Time{}, time.Time{}, false},
		{at(2026, 11, 29, 9, 0), time.Time{}, time.Time{}, false},
	} {
		open, close, ok := calendar.KRRegularBounds(tc.day)
		if ok != tc.ok || !open.Equal(tc.open) || !close.Equal(tc.close) {
			t.Errorf("%v: %v-%v %v, want %v-%v %v", tc.day, open, close, ok, tc.open, tc.close, tc.ok)
		}
	}
	for _, bad := range []string{
		`null`,
		`{"kr_sessions":{"2026-11-19":{"open":"16:30","close":"10:00"}}}`,
		`{"kr_sessions":{"2026-11-19":{"open":"10","close":"16:30"}}}`,
		`{"kr_sessions":{"19-11-2026":{"open":"10:00","close":"16:30"}}}`,
		`{"kr_sessions":{"2026-11-19":{"open":"10:00","close":"16:30","x":"1"}}}`,
	} {
		if _, err := LoadCalendar([]byte(bad)); !errors.Is(err, ErrCalendar) {
			t.Errorf("%s accepted: %v", bad, err)
		}
	}
}
