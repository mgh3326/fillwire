package chartapi

import "time"

// Continuous is the schedule of a market that trades around the clock (crypto
// spot): every Step-aligned instant in UTC opens a bar, and no slot is outside
// a session. A slot with no trade is still expected; whether the upstream
// sends a bar for it is the adapter's OmitsNoTrade.
type Continuous struct {
	// Step is the bar width; slots are Step-aligned from the Unix epoch, so a
	// 24h step opens bars at 00:00 UTC (Upbit day bars, KST 09:00).
	Step time.Duration
	// FinalAfterOpen is how long after its open a bar may be written: the
	// width plus the writer contract's settle margin (Upbit 1m: 62s from open,
	// the Python collector's CANDLE_FINALIZATION_DELAY).
	FinalAfterOpen time.Duration
}

func (c Continuous) align(t time.Time) time.Time {
	return t.UTC().Truncate(c.Step)
}

// Slots returns the Step-aligned open times in r.
func (c Continuous) Slots(r Range, max int) ([]time.Time, bool) {
	if r.Empty() {
		return nil, true
	}
	first := c.align(r.From)
	if first.Before(r.From) {
		first = first.Add(c.Step)
	}
	if !first.Before(r.Until) {
		return nil, true
	}
	n := int64(r.Until.Sub(first)-1)/int64(c.Step) + 1
	if n > int64(max) {
		return nil, false
	}
	out := make([]time.Time, 0, n)
	for t := first; t.Before(r.Until); t = t.Add(c.Step) {
		out = append(out, t)
	}
	return out, true
}

// FinalAt is open plus FinalAfterOpen.
func (c Continuous) FinalAt(open time.Time) time.Time { return open.Add(c.FinalAfterOpen) }

// Next is the open of the slot after the one holding t.
func (c Continuous) Next(t time.Time) time.Time { return c.align(t).Add(c.Step) }
