package zoneplan

import (
	"testing"
	"time"
)

func TestTargetRead(t *testing.T) {
	hour := base.Add(2 * time.Hour)
	fill := hour.Add(20 * time.Minute) // H = hour
	record := func(asOf, touchOpen time.Time, t1 string) Record {
		return Record{AsOf: asOf, TouchOpen: touchOpen, T1: dec(t1)}
	}
	var none time.Time
	// before is the target from the admitted record, an hour before the fill.
	before := Target{}.Read(record(hour.Add(-time.Hour), none, "110"), none, false)

	cases := []struct {
		name      string
		start     Target
		record    Record
		firstFill time.Time
		marked    bool
		t1        string
		final     bool
	}{
		{"first record", Target{}, record(hour, none, "110"), none, false, "110", false},
		{"newer record before a fill", before, record(hour, none, "112"), none, false, "112", false},
		{"older record before a fill", before, record(hour.Add(-2*time.Hour), none, "108"), none, false, "110", false},
		{"record before H", before, record(hour.Add(-time.Hour), none, "115"), fill, false, "110", false},
		{"record before H with touch_open = H", before, record(hour.Add(-time.Hour), hour, "115"), fill, false, "110", false},
		{"record at H", before, record(hour, none, "112"), fill, false, "112", true},
		{"record after H with touch_open = H", before, record(hour.Add(time.Hour), hour, "111"), fill, false, "111", true},
		{"record after H with another touch_open", before, record(hour.Add(time.Hour), hour.Add(time.Hour), "113"), fill, false, "110", true},
		{"record after H without touch_open", before, record(hour.Add(time.Hour), none, "113"), fill, false, "110", true},
		{"record at H after the t1 mark", before, record(hour, none, "112"), fill, true, "110", false},
		{"record after H after the t1 mark", before, record(hour.Add(time.Hour), hour, "112"), fill, true, "110", false},
		{"record at H without t1", before, record(hour, none, "0"), fill, false, "110", false},
		{"record after H without t1", before, record(hour.Add(time.Hour), none, "0"), fill, false, "110", true},
		{"record after H with touch_open = H without t1", before, record(hour.Add(time.Hour), hour, "0"), fill, false, "110", true},
		{"record without t1 before a fill", before, record(hour, none, "0"), none, false, "110", false},
		// A fill on the hour belongs to the hour it starts.
		{"fill on the hour", before, record(hour, none, "112"), hour, false, "112", true},
	}
	for _, c := range cases {
		got := c.start.Read(c.record, c.firstFill, c.marked)
		wantDecimal(t, c.name+": t1", got.T1, c.t1)
		if got.Final != c.final {
			t.Errorf("%s: final = %v, want %v", c.name, got.Final, c.final)
		}
	}
}

func TestTargetFinalNeverChanges(t *testing.T) {
	hour := base.Add(2 * time.Hour)
	fill := hour.Add(59*time.Minute + 59*time.Second)
	got := Target{}.Read(Record{AsOf: hour, T1: dec("112")}, fill, false)
	for _, r := range []Record{
		{AsOf: hour, T1: dec("120")},
		{AsOf: hour.Add(time.Hour), TouchOpen: hour, T1: dec("121")},
		{AsOf: hour.Add(5 * time.Hour), T1: dec("122")},
	} {
		if next := got.Read(r, fill, false); next != got {
			t.Errorf("a final target changed to %+v on %+v", next, r)
		}
		if next := got.Read(r, time.Time{}, false); next != got {
			t.Errorf("a final target changed without a fill to %+v", next)
		}
	}
	wantDecimal(t, "t1", got.T1, "112")
}
