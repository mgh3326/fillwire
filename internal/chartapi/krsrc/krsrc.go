// Package krsrc is the chart API's KR equity source (hk 8840,
// decision/2026-11-30/at-market-data-to-fillwire §7-§8).
//
// It serves market=kr, one venue per series: KRX and NTX (the DB spelling of
// NXT) at 1m, KRX at 1d. The series of one venue is one session set and one
// source pool, so a KRX series never holds an NXT bar and the reverse.
//
//   - 1m reads go through internal/sourcepool: the pool's KIS reference plus
//     the sources the equivalence gate admits for the pool. Fillwire alone owns
//     the rate limits: the pool runner waits for a source's budget, or moves
//     the rest of its shard to another source, and a fill whose shard no
//     source can serve leaves those minutes not_collected. A reader can
//     report a request-budget refusal for the unfinished fill.
//   - 1d reads go through the existing KIS daily reader (dailycandle).
//
// Expected bars follow the venue's session calendar (MinuteSchedule): a minute
// outside the session is not a slot. The sources omit no-trade minutes without
// documenting it, so a final minute no source returned is not_collected, never
// no_trade and never synthesised.
//
// The package reads market data only and imports no order, account or ledger
// code. Rows are written by chartstore under the writer contract.
package krsrc

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi"
	"github.com/mgh3326/fillwire/internal/dailycandle"
	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/sourcepool"
)

// Market is the series market this source serves.
const Market = "kr"

// Series bounds per request.
const (
	MaxMinuteBars = 2000
	MaxDayBars    = 400
)

// ErrWrongSeries marks a series this fetcher does not serve: another market,
// another venue or another interval. A fetcher never reads a series it was not
// built for, so venues and sessions cannot mix in one series.
var ErrWrongSeries = errors.New("krsrc: series is not served by this source")

var krSymbol = regexp.MustCompile(`^[0-9A-Z]{6}$`)

// normalizeSymbol canonicalises a KR code: six ASCII letters or digits, upper
// case (the writer's normalize_symbol("kr", ...) on a normal symbol).
func normalizeSymbol(raw string) (string, error) {
	symbol := strings.ToUpper(strings.TrimSpace(raw))
	if !krSymbol.MatchString(symbol) {
		return "", fmt.Errorf("symbol %q must be a six-character KR code", raw)
	}
	return symbol, nil
}

// MinuteRead is what one pool pass returned.
type MinuteRead struct {
	// Bars are closed minutes from the sources that served them, each
	// carrying its source label.
	Bars []marketminute.Bar
	// Unserved are the item keys (sourcepool.Item.Key) no source could serve
	// in this pass.
	Unserved []string
	// Exhausted are the Unserved keys every source was asked about and
	// answered without being able to serve them.
	Exhausted []string
	// RateLimit describes an incomplete pass refused by the shared budget.
	RateLimit error
}

// MinuteReader reads minute items of one pool through the source pool.
type MinuteReader interface {
	ReadMinutes(ctx context.Context, pool sourcepool.Pool, items []sourcepool.Item) (MinuteRead, error)
}

// DailyReader reads KR daily bars; *dailycandle.KISClient implements it.
type DailyReader interface {
	KRDaily(ctx context.Context, target dailycandle.Target, n int, runDate time.Time) ([]dailycandle.Bar, error)
}

// Client builds the KR adapters.
type Client struct {
	Calendar *marketminute.Calendar
	// Minutes serves 1m; nil leaves the 1m adapters read-only (stored bars
	// only, fill unavailable).
	Minutes MinuteReader
	// Daily serves 1d; nil leaves the 1d adapter read-only.
	Daily DailyReader
	// Now is the clock; nil is time.Now.
	Now func() time.Time
}

func (c *Client) now() time.Time {
	if c.Now != nil {
		return c.Now().UTC()
	}
	return time.Now().UTC()
}

// Adapters returns KRX 1m, NTX 1m and KRX 1d.
func (c *Client) Adapters() []chartapi.Adapter {
	var out []chartapi.Adapter
	for _, venue := range []string{"KRX", "NTX"} {
		pool, _ := poolOf(venue)
		schedule := MinuteSchedule{Venue: venue, Calendar: c.Calendar}
		adapter := chartapi.Adapter{
			Market:   Market,
			Venue:    venue,
			Interval: chartapi.Interval1m,
			Schedule: schedule,
			Symbol:   normalizeSymbol,
			MaxBars:  MaxMinuteBars,
		}
		if c.Minutes != nil {
			adapter.Fetcher = &MinuteFetcher{Venue: venue, Pool: pool, Schedule: schedule, Reader: c.Minutes, Now: c.Now}
		}
		out = append(out, adapter)
	}
	day := chartapi.Adapter{
		Market:   Market,
		Venue:    "KRX",
		Interval: chartapi.Interval1d,
		Schedule: DaySchedule{Calendar: c.Calendar},
		Symbol:   normalizeSymbol,
		MaxBars:  MaxDayBars,
	}
	if c.Daily != nil {
		day.Fetcher = &DayFetcher{Reader: c.Daily, Schedule: DaySchedule{Calendar: c.Calendar}, Now: c.Now}
	}
	return append(out, day)
}

// MinuteFetcher reads the 1m series of one venue through its source pool.
type MinuteFetcher struct {
	Venue    string
	Pool     sourcepool.Pool
	Schedule MinuteSchedule
	Reader   MinuteReader
	Now      func() time.Time
}

// Source names the upstream in responses and logs.
func (f *MinuteFetcher) Source() string { return "sourcepool:" + string(f.Pool) }

func (f *MinuteFetcher) now() time.Time {
	if f.Now != nil {
		return f.Now().UTC()
	}
	return time.Now().UTC()
}

// Fetch reads the slots of r. One pool item per KST day holds that day's slots
// of the range, so a broker is asked for the window it must serve and the
// runner shards days across sources.
func (f *MinuteFetcher) Fetch(ctx context.Context, s chartapi.Series, r chartapi.Range) (chartapi.Fetched, error) {
	if s.Market != Market || s.Venue != f.Venue || s.Interval != chartapi.Interval1m {
		return chartapi.Fetched{}, fmt.Errorf("%w: %s on the %s %s source", ErrWrongSeries, s.Key(), Market, f.Venue)
	}
	asOf := f.now()
	slots, ok := f.Schedule.Slots(r, MaxMinuteBars)
	if !ok {
		return chartapi.Fetched{AsOf: asOf}, fmt.Errorf("krsrc: range holds more than %d minutes", MaxMinuteBars)
	}
	if len(slots) == 0 {
		return chartapi.Fetched{AsOf: asOf, Covered: []chartapi.Range{r}}, nil
	}
	items := dayItems(f.Pool, f.Venue, s.Symbol, slots)
	read, err := f.Reader.ReadMinutes(ctx, f.Pool, items)
	if err != nil {
		return chartapi.Fetched{AsOf: asOf}, err
	}
	out := chartapi.Fetched{AsOf: asOf, Covered: covered(r, slots, items, read.Unserved), Unserved: exhausted(items, read.Exhausted)}
	for _, bar := range read.Bars {
		if bar.Symbol != s.Symbol || bar.Venue != f.Venue {
			return chartapi.Fetched{AsOf: asOf}, fmt.Errorf("%w: the pool answered %s/%s for %s/%s", ErrWrongSeries, bar.Venue, bar.Symbol, f.Venue, s.Symbol)
		}
		if !f.Schedule.expected(bar.TimeUTC) || !r.Contains(bar.TimeUTC) {
			continue
		}
		out.Bars = append(out.Bars, chartapi.Bar{
			Time:            bar.TimeUTC.UTC(),
			Open:            bar.Open,
			High:            bar.High,
			Low:             bar.Low,
			Close:           bar.Close,
			Volume:          bar.Volume,
			Value:           deref(bar.Value),
			Source:          bar.Source,
			FirstReceivedAt: bar.ReceivedAt.UTC(),
			Closed:          true,
		})
	}
	return out, read.RateLimit
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

// dayItems makes one item per KST day from the sorted slots: the window runs
// from the day's first slot to the minute after its last slot.
func dayItems(pool sourcepool.Pool, venue, symbol string, slots []time.Time) []sourcepool.Item {
	var items []sourcepool.Item
	for _, slot := range slots {
		day := slot.In(kst.Zone).Format("2006-01-02")
		if n := len(items); n > 0 && items[n-1].From.In(kst.Zone).Format("2006-01-02") == day {
			items[n-1].To = slot.Add(time.Minute)
			continue
		}
		items = append(items, sourcepool.Item{Pool: pool, Symbol: symbol, Venue: venue, From: slot, To: slot.Add(time.Minute)})
	}
	return items
}

// covered returns the ranges the pool answered completely. A served item
// covers its slots and the non-slot minutes next to them, up to the neighbour
// slot of an unserved item, so a request over several days is "ok" when every
// day was served, and "partial" when some day was not.
func covered(r chartapi.Range, slots []time.Time, items []sourcepool.Item, unserved []string) []chartapi.Range {
	lost := make(map[string]bool, len(unserved))
	for _, key := range unserved {
		lost[key] = true
	}
	var out []chartapi.Range
	next := 0
	for _, item := range items {
		first := next
		for next < len(slots) && slots[next].Before(item.To) {
			next++
		}
		if lost[item.Key()] {
			continue
		}
		from, until := r.From, r.Until
		if first > 0 {
			from = slots[first-1].Add(time.Minute)
		}
		if next < len(slots) {
			until = slots[next]
		}
		out = append(out, chartapi.Range{From: from, Until: until})
	}
	return out
}

// exhausted returns the windows of the items no source could serve.
func exhausted(items []sourcepool.Item, keys []string) []chartapi.Range {
	var out []chartapi.Range
	for _, item := range items {
		if slices.Contains(keys, item.Key()) {
			out = append(out, chartapi.Range{From: item.From, Until: item.To})
		}
	}
	return out
}

// DayFetcher reads the KRX 1d series through the KIS daily reader.
type DayFetcher struct {
	Reader   DailyReader
	Schedule DaySchedule
	Now      func() time.Time
}

// Source names the upstream.
func (f *DayFetcher) Source() string { return "kis-daily" }

// Fetch reads the trading days of r. KRDaily returns the newest n bars up to
// the run date, so n is the number of trading days from the range start to
// today: the walk stops there, or earlier at the symbol's first bar.
func (f *DayFetcher) Fetch(ctx context.Context, s chartapi.Series, r chartapi.Range) (chartapi.Fetched, error) {
	if s.Market != Market || s.Venue != "KRX" || s.Interval != chartapi.Interval1d {
		return chartapi.Fetched{}, fmt.Errorf("%w: %s on the %s KRX daily source", ErrWrongSeries, s.Key(), Market)
	}
	now := time.Now().UTC()
	if f.Now != nil {
		now = f.Now().UTC()
	}
	asOf := now
	upToNow, ok := f.Schedule.Slots(chartapi.Range{From: r.From, Until: f.Schedule.Next(now)}, MaxDayBars)
	if !ok || len(upToNow) == 0 {
		return chartapi.Fetched{AsOf: asOf}, fmt.Errorf("krsrc: range holds more than %d daily bars", MaxDayBars)
	}
	target := dailycandle.Target{Market: dailycandle.MarketKR, Symbol: s.Symbol, Partition: dailycandle.PartitionKRX}
	bars, err := f.Reader.KRDaily(ctx, target, len(upToNow), now.In(kst.Zone))
	if err != nil {
		return chartapi.Fetched{AsOf: asOf}, err
	}
	receivedAt := now
	if f.Now == nil {
		receivedAt = time.Now().UTC()
	}
	out := chartapi.Fetched{AsOf: asOf, Covered: []chartapi.Range{r}}
	for _, bar := range bars {
		at := bar.Time()
		if !r.Contains(at) || bar.Symbol != s.Symbol {
			continue
		}
		out.Bars = append(out.Bars, chartapi.Bar{
			Time: at, Open: bar.Open, High: bar.High, Low: bar.Low, Close: bar.Close,
			Volume: bar.Volume, Value: bar.Value, Source: bar.Source,
			FirstReceivedAt: receivedAt, Closed: !f.Schedule.FinalAt(at).After(asOf),
		})
	}
	return out, nil
}
