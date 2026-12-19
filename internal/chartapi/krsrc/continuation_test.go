package krsrc

import (
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi"
	"github.com/mgh3326/fillwire/internal/ratebudget"
	"github.com/mgh3326/fillwire/internal/sourcepool"
)

func TestContinuationWaitsForKRCircuitCooldown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cal := newCalendar(t, "{}")
		clk := &clock{at: clockAfter}
		kis := &kisReplay{rows: loadFixture(t).Frame, calendar: cal, clk: clk}
		sources := []sourcepool.Source{kis}
		limiter, err := sourcepool.NewLimiter(sources, ratebudget.Config{ResearchShare: 1, Circuit: ratebudget.Circuit{OpenAfter: 1}})
		if err != nil {
			t.Fatal(err)
		}
		key, _ := kis.Key(sourcepool.Item{})
		limiter.Observe(key, ratebudget.Outcome{StatusCode: 503})
		gate, err := sourcepool.NewGate(nil, sources, nil)
		if err != nil {
			t.Fatal(err)
		}
		runner := &sourcepool.Runner{Gate: gate, Limiter: limiter, Sources: sources}
		client := &Client{Calendar: cal, Minutes: PoolRunner{Runner: runner, ReportRateLimit: true}, Now: clk.Now}
		registry, err := chartapi.NewRegistry(client.Adapters()...)
		if err != nil {
			t.Fatal(err)
		}
		db := &memDB{}
		svc, err := chartapi.New(chartapi.Config{Registry: registry, Store: db, Writer: db, Now: clk.Now})
		if err != nil {
			t.Fatal(err)
		}
		defer svc.Close()
		from, to := open0900, open0900.Add(time.Minute)
		series := chartapi.Series{Market: "kr", Venue: "KRX", Symbol: "005930", Interval: chartapi.Interval1m}
		adapter, err := registry.Lookup(series.Market, series.Venue, series.Interval, "")
		if err != nil {
			t.Fatal(err)
		}
		span := chartapi.Range{From: from, Until: to}
		_, err = adapter.Fetcher.Fetch(t.Context(), series, span)
		var refusal *ratebudget.Refusal
		if !errors.As(err, &refusal) || refusal.RetryAfter != 30*time.Second {
			t.Errorf("adapter refusal=%+v, error=%v, want a 30-second cooldown", refusal, err)
		}
		resp, err := svc.Bars(t.Context(), chartapi.Query{Market: series.Market, Venue: series.Venue,
			Symbol: series.Symbol, Interval: series.Interval, From: from, To: to})
		if err != nil || resp.Fill.State != chartapi.FillRateLimited || !resp.Fill.Continuing {
			t.Fatalf("response=%+v error=%v", resp, err)
		}
		time.Sleep(29 * time.Second)
		if got := kis.calls.Load(); got != 0 {
			t.Fatalf("source called %d times during cooldown", got)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		read, err := db.Read(t.Context(), series, span)
		if err != nil || len(read.Bars) != 1 || kis.calls.Load() != 1 {
			t.Fatalf("after cooldown: bars=%v calls=%d error=%v", read.Bars, kis.calls.Load(), err)
		}
	})
}
