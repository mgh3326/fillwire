package ussrc_test

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi"
	"github.com/mgh3326/fillwire/internal/chartapi/ussrc"
	"github.com/mgh3326/fillwire/internal/ratebudget"
	"github.com/mgh3326/fillwire/internal/sourcepool"
	"github.com/mgh3326/fillwire/internal/sourcepool/kissource"
)

type scriptedSource struct {
	*kissource.Source
	result func(context.Context) sourcepool.Result
}

func (s scriptedSource) Fetch(ctx context.Context, _ sourcepool.Item) sourcepool.Result {
	return s.result(ctx)
}

type countingFetcher struct {
	chartapi.Fetcher
	runs atomic.Int64
}

func (f *countingFetcher) Fetch(ctx context.Context, s chartapi.Series, r chartapi.Range) (chartapi.Fetched, error) {
	f.runs.Add(1)
	return f.Fetcher.Fetch(ctx, s, r)
}

func TestOnlyAnItemEverySourceAnsweredIsUnserved(t *testing.T) {
	for _, tc := range []struct {
		name     string
		result   func(context.Context) sourcepool.Result
		unserved bool
	}{
		{"answered without serving", func(context.Context) sourcepool.Result {
			return sourcepool.Result{StatusCode: 200, Incomplete: true}
		}, true},
		{"budget", func(context.Context) sourcepool.Result {
			return sourcepool.Result{StatusCode: 429, RateLimited: true, Err: errors.New("limited")}
		}, false},
		{"timeout", func(ctx context.Context) sourcepool.Result {
			<-ctx.Done()
			return sourcepool.Result{Err: ctx.Err()}
		}, false},
		{"unknown cause", func(context.Context) sourcepool.Result {
			return sourcepool.Result{Err: errors.New("connection reset")}
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var clock atomic.Pointer[time.Time]
			start := at(t, "2026-12-11T14:50:30Z")
			clock.Store(&start)
			now := func() time.Time { return *clock.Load() }
			advance := func(d time.Duration) { next := start.Add(d); clock.Store(&next) }

			calendar := mustCalendar(t)
			source := scriptedSource{Source: &kissource.Source{Reader: &kisReader{}, Calendar: calendar, Clock: now}, result: tc.result}
			sources := []sourcepool.Source{source}
			limiter, err := sourcepool.NewLimiter(sources, ratebudget.Config{ResearchShare: 1})
			if err != nil {
				t.Fatal(err)
			}
			gate, err := sourcepool.NewGate(nil, sources, nil)
			if err != nil {
				t.Fatal(err)
			}
			minutes := &ussrc.Minutes{Calendar: calendar, Now: now, Runner: sourcepool.Runner{
				Gate: gate, Limiter: limiter, Sources: sources, SlowAfter: 20 * time.Millisecond, MaxWait: time.Millisecond}}
			counting := &countingFetcher{Fetcher: minutes}
			adapters := ussrc.MinuteAdapters(minutes)
			for i := range adapters {
				adapters[i].Fetcher = counting
			}
			registry, err := chartapi.NewRegistry(adapters...)
			if err != nil {
				t.Fatal(err)
			}
			svc, err := chartapi.New(chartapi.Config{Registry: registry, Now: now})
			if err != nil {
				t.Fatal(err)
			}
			defer svc.Close()

			// Two sessions make two pool items; the source is asked about the
			// first only.
			series := chartapi.Series{Market: "us", Venue: "NASD", Symbol: "AAPL", Interval: chartapi.Interval1m}
			fetched, _ := minutes.Fetch(context.Background(), series, chartapi.Range{From: at(t, "2026-12-10T20:58:00Z"), Until: at(t, "2026-12-11T14:32:00Z")})
			var want []chartapi.Range
			if tc.unserved {
				want = []chartapi.Range{{From: at(t, "2026-12-10T20:58:00Z"), Until: at(t, "2026-12-10T21:00:00Z")}}
			}
			if !slices.Equal(fetched.Unserved, want) || len(fetched.Covered) != 0 {
				t.Fatalf("unserved = %v covered = %v, want unserved %v", fetched.Unserved, fetched.Covered, want)
			}

			q := chartapi.Query{Market: "us", Venue: "NASD", Symbol: "MSFT", Interval: chartapi.Interval1m,
				From: at(t, "2026-12-11T14:30:00Z"), To: at(t, "2026-12-11T14:35:00Z")}
			ask := func() *chartapi.Response {
				t.Helper()
				resp, err := svc.Bars(context.Background(), q)
				if err != nil {
					t.Fatal(err)
				}
				return resp
			}
			ask()
			advance(10*time.Minute - time.Nanosecond)
			resp := ask()
			if tc.unserved {
				if counting.runs.Load() != 1 || resp.Fill.State != chartapi.FillPartial || resp.Fill.Continuing ||
					count(resp, chartapi.StatusNotCollected) != 5 {
					t.Fatalf("runs = %d fill = %+v bars = %+v", counting.runs.Load(), resp.Fill, resp.Bars)
				}
			} else if counting.runs.Load() != 2 {
				t.Fatalf("runs = %d, want another pass", counting.runs.Load())
			}
			runs := counting.runs.Load()
			advance(10 * time.Minute)
			ask()
			if counting.runs.Load() != runs+1 {
				t.Fatalf("after 10 minutes: runs %d -> %d", runs, counting.runs.Load())
			}
		})
	}
}
