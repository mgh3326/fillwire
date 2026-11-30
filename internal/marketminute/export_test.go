package marketminute

import (
	"testing"
	"time"
)

func TestExportedHelpersMatchThePollerRules(t *testing.T) {
	for _, pair := range [][2]string{{"70100", "70100.0"}, {"0.50", ".5"}, {"+3", "3"}} {
		if equal, err := DecimalEqual(pair[0], pair[1]); err != nil || !equal {
			t.Errorf("DecimalEqual(%q, %q) = %v, %v", pair[0], pair[1], equal, err)
		}
	}
	if equal, _ := DecimalEqual("70100", "70101"); equal {
		t.Error("different numbers compared equal")
	}
	if _, err := DecimalEqual("1e3", "1000"); err == nil {
		t.Error("an exponent parsed")
	}
	if got, _ := CanonicalDecimal("0070100.50"); got != "70100.50" {
		t.Errorf("CanonicalDecimal = %q", got)
	}
	start := time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
	if !IsClosed(start, start.Add(70*time.Second)) || IsClosed(start, start.Add(69*time.Second)) {
		t.Error("IsClosed does not apply the 10 s grace")
	}
	// 21:00 ET on 2026-11-30 belongs to the 2026-12-01 US session.
	late := time.Date(2026, 12, 1, 2, 0, 0, 0, time.UTC)
	if got := SessionDate("us", late); got.Format("2006-01-02") != "2026-12-01" {
		t.Errorf("US session date %s", got)
	}
	if got := SessionDate("kr", time.Date(2026, 11, 30, 15, 30, 0, 0, time.UTC)); got.Format("2006-01-02") != "2026-12-01" {
		t.Errorf("KR session date %s", got)
	}
}
