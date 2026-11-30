package sourcepool

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/ratebudget"
)

// day0 is 2026-11-30 09:00 KST, the KRX open.
var day0 = time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)

func testCalendar(t *testing.T) *marketminute.Calendar {
	t.Helper()
	calendar, err := marketminute.LoadCalendar([]byte(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	return calendar
}

// fakeSource serves bars from a function and records the items it was asked.
type fakeSource struct {
	name  string
	host  Host
	pools []Pool
	fetch func(context.Context, Item) Result

	mu    sync.Mutex
	asked []string
}

func (f *fakeSource) Name() string { return f.name }
func (f *fakeSource) Host() Host {
	if f.host == "" {
		return HostLive
	}
	return f.host
}
func (f *fakeSource) Pools() []Pool { return f.pools }
func (f *fakeSource) Budget() ratebudget.Provider {
	return ratebudget.Provider{Name: f.name, AccountRef: "test", Limit: ratebudget.Limit{Rate: 1000, Burst: 1000},
		Endpoints: []ratebudget.Endpoint{{Name: "CHART|/chart", Limit: ratebudget.Limit{Rate: 1000, Burst: 1000}}}}
}
func (f *fakeSource) Key(Item) (ratebudget.Key, error) {
	return ratebudget.Key{Provider: f.name, AccountRef: "test", Endpoint: "CHART|/chart"}, nil
}
func (f *fakeSource) Fetch(ctx context.Context, item Item) Result {
	f.mu.Lock()
	f.asked = append(f.asked, item.Symbol)
	f.mu.Unlock()
	return f.fetch(ctx, item)
}
func (f *fakeSource) askedSymbols() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.asked...)
}

// minuteBars builds n closed one-minute bars of one KRX symbol from start,
// with prices derived from the minute so two sources agree unless told not
// to.
func minuteBars(symbol, source string, start time.Time, n int) []marketminute.Bar {
	bars := make([]marketminute.Bar, n)
	for index := range bars {
		at := start.Add(time.Duration(index) * time.Minute)
		price := strconv.Itoa(70000 + index*100)
		bars[index] = marketminute.Bar{
			TimeUTC: at, SessionDate: marketminute.SessionDate("kr", at), Symbol: symbol, Venue: "KRX",
			SessionSegment: marketminute.SegmentKRXRegular, Source: source,
			Open: price, High: price, Low: price, Close: price, Volume: strconv.Itoa(1000 + index),
		}
	}
	return bars
}

// barsFor serves minuteBars for the item window.
func barsFor(source string) func(context.Context, Item) Result {
	return func(_ context.Context, item Item) Result {
		n := int(item.To.Sub(item.From) / time.Minute)
		return Result{StatusCode: 200, Bars: minuteBars(item.Symbol, source, item.From, n)}
	}
}

func krxItems(n int, from time.Time, minutes int) []Item {
	items := make([]Item, n)
	for index := range items {
		items[index] = Item{Pool: PoolKRXRegular, Symbol: fmt.Sprintf("%06d", index+1), Venue: "KRX", From: from, To: from.Add(time.Duration(minutes) * time.Minute)}
	}
	return items
}

func testLimiter(t *testing.T, sources ...Source) *ratebudget.Limiter {
	t.Helper()
	limiter, err := NewLimiter(sources, ratebudget.Config{ResearchShare: 1, Clock: offsetClock{}})
	if err != nil {
		t.Fatal(err)
	}
	return limiter
}

// passingReport is a report that backs a "passed" gate entry.
func passingReport(source string, host Host, pool Pool) Report {
	reference := minuteBars("005930", SourceKIS, day0, DefaultMinOverlap)
	candidate := minuteBars("005930", source, day0, DefaultMinOverlap)
	return Compare(source, host, pool, reference, candidate, DefaultMinOverlap)
}

func reportsFrom(reports map[string]Report) func(string) (Report, error) {
	return func(path string) (Report, error) {
		report, ok := reports[path]
		if !ok {
			return Report{}, fmt.Errorf("no report at %s", path)
		}
		return report, nil
	}
}

// memorySink collects bars.
type memorySink struct {
	mu   sync.Mutex
	bars []marketminute.Bar
}

func (s *memorySink) Write(_ context.Context, bar marketminute.Bar) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.bars = append(s.bars, bar)
	return nil
}

// sleptFor is how far noSleep has moved the limiters' clock.
var sleptFor atomic.Int64

// offsetClock is the wall clock plus every wait noSleep took, so a test that
// waits out a ratebudget refusal sees the window pass without sleeping.
type offsetClock struct{}

func (offsetClock) Now() time.Time { return time.Now().Add(time.Duration(sleptFor.Load())) }

func noSleep(_ context.Context, wait time.Duration) error {
	sleptFor.Add(int64(wait))
	return nil
}
