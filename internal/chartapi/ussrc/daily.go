package ussrc

import (
	"context"
	"fmt"
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi"
	"github.com/mgh3326/fillwire/internal/dailycandle"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/ratebudget"
)

// DailyReader is the existing daily source: dailycandle.KISClient.USDaily, the
// call the daily writer (hk 7495) makes for a US symbol.
type DailyReader interface {
	USDaily(ctx context.Context, target dailycandle.Target, n int) ([]dailycandle.Bar, error)
}

// Daily is the 1d Fetcher.
type Daily struct {
	Reader   DailyReader
	Calendar *marketminute.Calendar
	// Budget and Key, when set, take one shared rate-budget slot per read
	// and report its outcome; a refusal past the request's wait bound is
	// rate_limited. Nil does not pace here (the reader's own limiter does).
	Budget *chartapi.Budget
	Key    ratebudget.Key
	Now    func() time.Time
}

var _ chartapi.Fetcher = (*Daily)(nil)

// Source names the upstream in responses and logs.
func (d *Daily) Source() string { return "kis-daily" }

func (d *Daily) now() time.Time {
	if d.Now != nil {
		return d.Now().UTC()
	}
	return time.Now().UTC()
}

// Fetch implements chartapi.Fetcher: one daily read for the symbol, asking for
// the rows back to the start of the span, keeping those inside it.
func (d *Daily) Fetch(ctx context.Context, s chartapi.Series, r chartapi.Range) (chartapi.Fetched, error) {
	if err := checkSeries(s, chartapi.Interval1d, regularVenues); err != nil {
		return chartapi.Fetched{}, err
	}
	asOf := d.now()
	fetched := chartapi.Fetched{AsOf: asOf}
	target := dailycandle.Target{Market: dailycandle.MarketUS, Symbol: s.Symbol, Partition: s.Venue}
	if err := target.Validate(); err != nil {
		return fetched, fmt.Errorf("%w: %v", ErrSeries, err)
	}
	if d.Budget != nil {
		if err := d.Budget.Wait(ctx, d.Key); err != nil {
			return fetched, err
		}
	}
	days := int(asOf.Sub(r.From)/(24*time.Hour)) + 3
	n := min(max(days, 1), MaxDayBars)
	rows, err := d.Reader.USDaily(ctx, target, n)
	if d.Budget != nil {
		if err != nil {
			d.Budget.Observe(d.Key, ratebudget.Outcome{Err: err})
		} else {
			d.Budget.Observe(d.Key, ratebudget.Outcome{StatusCode: 200})
		}
	}
	if err != nil {
		return fetched, err
	}
	received := d.now()
	schedule := DaySchedule{Calendar: d.Calendar}
	oldest := time.Time{}
	for _, row := range rows {
		at := row.Time()
		if oldest.IsZero() || at.Before(oldest) {
			oldest = at
		}
		if !r.Contains(at) {
			continue
		}
		fetched.Bars = append(fetched.Bars, chartapi.Bar{
			Time: at, Open: row.Open, High: row.High, Low: row.Low, Close: row.Close,
			Volume: row.Volume, Value: row.Value, Source: row.Source,
			FirstReceivedAt: received, Closed: !schedule.FinalAt(at).After(asOf),
		})
	}
	// The read covers the span when its oldest row reaches the span start, or
	// when it came back short (the source had nothing older).
	switch {
	case len(rows) == 0:
	case !oldest.After(r.From.UTC().Truncate(24*time.Hour)) || len(rows) < n:
		fetched.Covered = []chartapi.Range{r}
	default:
		fetched.Covered = []chartapi.Range{{From: oldest, Until: r.Until}}
	}
	return fetched, nil
}
