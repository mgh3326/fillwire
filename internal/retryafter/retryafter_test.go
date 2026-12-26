package retryafter

import (
	"net/http"
	"testing"
	"time"
)

func TestParse(t *testing.T) {
	now := time.Date(2026, 12, 26, 3, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		value string
		want  time.Duration
		ok    bool
	}{
		{"7", 7 * time.Second, true},
		{" 7 ", 7 * time.Second, true},
		{"0", 0, true},
		{"172800", 48 * time.Hour, true}, // a longest wait is the caller's rule
		{now.Add(90 * time.Second).Format(http.TimeFormat), 90 * time.Second, true},
		{" " + now.Add(90*time.Second).Format(http.TimeFormat) + " ", 90 * time.Second, true},
		{now.Add(-time.Hour).Format(http.TimeFormat), 0, true},
		{"", 0, false},
		{"-5", 0, false},
		{"1.5", 0, false},
		{"soon", 0, false},
		{"99999999999", 0, false}, // would overflow time.Duration
	} {
		got, ok := Parse(tc.value, now)
		if got != tc.want || ok != tc.ok {
			t.Errorf("Parse(%q) = %s, %t; want %s, %t", tc.value, got, ok, tc.want, tc.ok)
		}
		if wait := Wait(tc.value, now); wait != tc.want {
			t.Errorf("Wait(%q) = %s, want %s", tc.value, wait, tc.want)
		}
	}
}
