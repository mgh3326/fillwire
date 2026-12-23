package zoneplan

import (
	"time"

	"github.com/mgh3326/fillwire/internal/binancespotdemo"
)

// Target is a zone's first target price, t1. The zero value is no target. The
// caller starts it from the admitted record and stores it each time Read
// changes it.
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
// without a t1 never sets one, so one with as_of = H changes nothing.
func (t Target) Read(r Record, firstFill time.Time, marked bool) Target {
	if t.Final || marked {
		return t
	}
	set := func() {
		if r.T1.Sign() > 0 {
			t.T1, t.AsOf = r.T1, r.AsOf
		}
	}
	if firstFill.IsZero() {
		if !r.AsOf.Before(t.AsOf) {
			set()
		}
		return t
	}
	switch hour := firstFill.UTC().Truncate(time.Hour); {
	case r.AsOf.Equal(hour):
		set()
		t.Final = r.T1.Sign() > 0
	case r.AsOf.After(hour):
		if r.TouchOpen.Equal(hour) {
			set()
		}
		t.Final = true
	}
	return t
}
