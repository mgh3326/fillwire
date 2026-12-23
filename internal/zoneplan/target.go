package zoneplan

import (
	"time"

	"github.com/mgh3326/fillwire/internal/binancespotdemo"
)

// Target is a zone's first target price, t1. The zero value is no target. The
// caller keeps it between readings and starts it from the admitted record.
type Target struct {
	T1    binancespotdemo.Decimal `json:"t1"`
	Final bool                    `json:"final"`
	AsOf  time.Time               `json:"as_of"` // of the record T1 came from
}

// Read returns the target after reading one record. firstFill is the time of
// the zone's first own fill, zero before one. marked reports that the zone has
// its t1 mark.
//
// A final target and a marked zone's target never change. Before any fill, t1
// is that of the newest record read. From the first fill on, H is the start of
// the UTC hour that holds it: a record with as_of = H sets t1 and makes it
// final, a record with a later as_of makes it final and sets t1 only when its
// touch_open is H, and a record with an earlier as_of changes nothing. A record
// without a t1 changes nothing.
func (t Target) Read(r Record, firstFill time.Time, marked bool) Target {
	if t.Final || marked || r.T1.Sign() == 0 {
		return t
	}
	if firstFill.IsZero() {
		if !r.AsOf.Before(t.AsOf) {
			t.T1, t.AsOf = r.T1, r.AsOf
		}
		return t
	}
	hour := firstFill.UTC().Truncate(time.Hour)
	if r.AsOf.Before(hour) {
		return t
	}
	t.Final = true
	if r.AsOf.Equal(hour) || r.TouchOpen.Equal(hour) {
		t.T1, t.AsOf = r.T1, r.AsOf
	}
	return t
}
