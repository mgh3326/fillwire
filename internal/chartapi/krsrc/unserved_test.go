package krsrc

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi"
	"github.com/mgh3326/fillwire/internal/ratebudget"
	"github.com/mgh3326/fillwire/internal/sourcepool"
)

type scriptedKIS struct {
	*kisReplay
	result func(context.Context) sourcepool.Result
}

func (s scriptedKIS) Fetch(ctx context.Context, _ sourcepool.Item) sourcepool.Result {
	return s.result(ctx)
}

type countingReader struct {
	MinuteReader
	runs atomic.Int64
}

func (r *countingReader) ReadMinutes(ctx context.Context, pool sourcepool.Pool, items []sourcepool.Item) (MinuteRead, error) {
	r.runs.Add(1)
	return r.MinuteReader.ReadMinutes(ctx, pool, items)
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
			calendar := newCalendar(t, `{}`)
			clk := &clock{at: clockAfter}
			source := scriptedKIS{kisReplay: &kisReplay{calendar: calendar, clk: clk}, result: tc.result}
			sources := []sourcepool.Source{source}
			limiter, err := sourcepool.NewLimiter(sources, ratebudget.Config{ResearchShare: 1, Clock: clk})
			if err != nil {
				t.Fatal(err)
			}
			gate, err := sourcepool.NewGate(nil, sources, nil)
			if err != nil {
				t.Fatal(err)
			}
			runner := &sourcepool.Runner{Gate: gate, Limiter: limiter, Sources: sources,
				SlowAfter: 20 * time.Millisecond, MaxWait: time.Millisecond}
			reader := &countingReader{MinuteReader: PoolRunner{Runner: runner, ReportRateLimit: true}}
			registry, err := chartapi.NewRegistry((&Client{Calendar: calendar, Minutes: reader, Now: clk.Now}).Adapters()...)
			if err != nil {
				t.Fatal(err)
			}
			svc, err := chartapi.New(chartapi.Config{Registry: registry, Now: clk.Now})
			if err != nil {
				t.Fatal(err)
			}
			defer svc.Close()

			window := chartapi.Range{From: open0900, Until: open0900.Add(5 * time.Minute)}
			adapter, err := registry.Lookup(Market, "KRX", chartapi.Interval1m, "")
			if err != nil {
				t.Fatal(err)
			}
			fetched, _ := adapter.Fetcher.Fetch(context.Background(), chartapi.Series{Market: Market, Venue: "KRX", Symbol: "005930", Interval: chartapi.Interval1m}, window)
			var want []chartapi.Range
			if tc.unserved {
				want = []chartapi.Range{window}
			}
			if !slices.Equal(fetched.Unserved, want) || len(fetched.Covered) != 0 {
				t.Fatalf("unserved = %v covered = %v, want unserved %v", fetched.Unserved, fetched.Covered, want)
			}

			q := chartapi.Query{Market: Market, Venue: "KRX", Symbol: "005930", Interval: chartapi.Interval1m, From: window.From, To: window.Until}
			ask := func() *chartapi.Response {
				t.Helper()
				resp, err := svc.Bars(context.Background(), q)
				if err != nil {
					t.Fatal(err)
				}
				return resp
			}
			// A fresh endpoint for the service's own passes.
			clk.set(clockAfter.Add(time.Hour))
			ask()
			runs := reader.runs.Load()
			clk.set(clockAfter.Add(time.Hour + 10*time.Minute - time.Nanosecond))
			resp := ask()
			if tc.unserved {
				if reader.runs.Load() != runs || resp.Fill.State != chartapi.FillPartial || resp.Fill.Continuing {
					t.Fatalf("runs %d -> %d, fill %+v", runs, reader.runs.Load(), resp.Fill)
				}
				for _, bar := range resp.Bars {
					if bar.Status != chartapi.StatusNotCollected {
						t.Fatalf("bar %+v", bar)
					}
				}
			} else if reader.runs.Load() != runs+1 {
				t.Fatalf("runs %d -> %d, want another pass", runs, reader.runs.Load())
			}
			runs = reader.runs.Load()
			clk.set(clockAfter.Add(time.Hour + 20*time.Minute))
			ask()
			if reader.runs.Load() != runs+1 {
				t.Fatalf("after 10 minutes: runs %d -> %d", runs, reader.runs.Load())
			}
		})
	}
}
