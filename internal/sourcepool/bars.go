package sourcepool

import (
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/mgh3326/fillwire/internal/marketminute"
)

// Label says which edge of the minute a broker's timestamp names.
type Label int

const (
	// LabelStart: the timestamp is the bar's first instant (KIS).
	LabelStart Label = iota
	// LabelEnd: the timestamp is the bar's end (Toss: "timestamp is the
	// provider bar END time", auto_trader dto.TossMinuteCandle).
	LabelEnd
)

// Row is one parsed broker minute row before the closed-bar and window rules.
// At is the broker's own timestamp, already in UTC; prices and volume are the
// broker's text with any direction sign or padding removed by the adapter.
type Row struct {
	At     time.Time
	Open   string
	High   string
	Low    string
	Close  string
	Volume string
	// ReceivedAt is the receipt time of the page that carried this row.
	ReceivedAt time.Time
}

// StampPageReceipt records when the broker page containing rows was received.
func StampPageReceipt(rows []Row, receivedAt time.Time) {
	for i := range rows {
		rows[i].ReceivedAt = receivedAt
	}
}

// ErrMalformed reports a broker row this package cannot read. It never
// carries the broker's message or a credential.
var ErrMalformed = errors.New("sourcepool: broker response is malformed")

// BuildBars turns parsed rows into closed bars inside item's window, oldest
// first, with the same rules as the KIS poller: a bar starting at s is kept
// only when s + 1 min + 10 s <= observedBefore (read before the request), the
// session date and segment come from marketminute, and Value is nil because
// no non-KIS source proves a per-minute traded value. Two rows for one
// minute with different values are malformed; identical repeats keep the first receipt.
func BuildBars(rows []Row, label Label, item Item, source string, observedBefore time.Time, calendar *marketminute.Calendar) ([]marketminute.Bar, error) {
	if calendar == nil {
		return nil, fmt.Errorf("%w: calendar is required", ErrConfig)
	}
	byStart := make(map[int64]marketminute.Bar, len(rows))
	for _, row := range rows {
		start := row.At.UTC().Truncate(time.Minute)
		if label == LabelEnd {
			start = start.Add(-time.Minute)
		}
		bar := marketminute.Bar{
			TimeUTC:        start,
			SessionDate:    marketminute.SessionDate(item.Pool.Market(), start),
			Symbol:         item.Symbol,
			Venue:          item.Venue,
			SessionSegment: calendar.Segment(item.Pool.Market(), item.Venue, start),
			Source:         source,
			ReceivedAt:     row.ReceivedAt.UTC(),
		}
		fields := []struct {
			raw string
			out *string
		}{{row.Open, &bar.Open}, {row.High, &bar.High}, {row.Low, &bar.Low}, {row.Close, &bar.Close}, {row.Volume, &bar.Volume}}
		for _, field := range fields {
			value, err := marketminute.CanonicalDecimal(field.raw)
			if err != nil || value[0] == '-' {
				return nil, ErrMalformed
			}
			*field.out = value
		}
		if previous, seen := byStart[start.UnixNano()]; seen {
			if !SameOHLCV(previous, bar) {
				return nil, ErrMalformed
			}
			continue
		}
		byStart[start.UnixNano()] = bar
	}
	bars := make([]marketminute.Bar, 0, len(byStart))
	for _, bar := range byStart {
		if bar.TimeUTC.Before(item.From) || !bar.TimeUTC.Before(item.To) {
			continue
		}
		if !marketminute.IsClosed(bar.TimeUTC, observedBefore) {
			continue
		}
		bars = append(bars, bar)
	}
	sort.Slice(bars, func(i, j int) bool { return bars[i].TimeUTC.Before(bars[j].TimeUTC) })
	return bars, nil
}

// SameOHLCV reports whether two bars carry the same open, high, low, close and
// volume as numbers ("70100" equals "70100.0"). It is the equivalence
// tolerance: volume exact, every price the exact same tick. A value that does
// not parse is never equal.
func SameOHLCV(a, b marketminute.Bar) bool {
	return len(DifferingFields(a, b)) == 0
}

// DifferingFields names the OHLCV fields where a and b differ.
func DifferingFields(a, b marketminute.Bar) []string {
	pairs := []struct {
		name        string
		left, right string
	}{{"open", a.Open, b.Open}, {"high", a.High, b.High}, {"low", a.Low, b.Low}, {"close", a.Close, b.Close}, {"volume", a.Volume, b.Volume}}
	var differ []string
	for _, pair := range pairs {
		equal, err := marketminute.DecimalEqual(pair.left, pair.right)
		if err != nil || !equal {
			differ = append(differ, pair.name)
		}
	}
	return differ
}
