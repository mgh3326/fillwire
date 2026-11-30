package marketminute

import (
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
)

// The helpers below let another bar source (internal/sourcepool) apply the
// same closed-bar, session-date and decimal rules as the KIS poller. They do
// not change how this package builds or serialises its own rows.

// IsClosed reports whether a one-minute bar that starts at startUTC is over,
// with the poller's 10 s grace, at observedBefore. observedBefore must be read
// before the request goes out.
func IsClosed(startUTC, observedBefore time.Time) bool {
	return isClosed(startUTC, observedBefore)
}

// SessionDate is the session date BarsFromFrame stores for a bar start: the
// KST day for KR, the ET trading day (rolling at 20:00 ET) for US. The result
// is midnight UTC of that date, the shape Bar.SessionDate carries.
func SessionDate(market string, startUTC time.Time) time.Time {
	day := startUTC.In(kst.Zone)
	if market != "kr" {
		day = usSessionDate(startUTC)
	}
	return time.Date(day.Year(), day.Month(), day.Day(), 0, 0, 0, 0, time.UTC)
}

// CanonicalDecimal parses a plain decimal (optional sign, digits, at most one
// point) and renders it the way rows are written: no leading zeros, the
// source's own fractional scale kept.
func CanonicalDecimal(raw string) (string, error) {
	value, err := parseDecimal(raw)
	if err != nil {
		return "", err
	}
	return value.String(), nil
}

// DecimalEqual reports whether two plain decimals are the same number, so
// "70100" and "70100.0" are equal. A value that does not parse is an error.
func DecimalEqual(a, b string) (bool, error) {
	left, err := parseDecimal(a)
	if err != nil {
		return false, err
	}
	right, err := parseDecimal(b)
	if err != nil {
		return false, err
	}
	return left.cmp(right) == 0, nil
}
