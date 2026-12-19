package ussrc_test

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi"
	"github.com/mgh3326/fillwire/internal/chartapi/ussrc"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/ratebudget"
	"github.com/mgh3326/fillwire/internal/sourcepool"
	"github.com/mgh3326/fillwire/internal/sourcepool/kissource"
)

type slowSource struct {
	*kissource.Source
	calls atomic.Int64
}

func (s *slowSource) Fetch(ctx context.Context, item sourcepool.Item) sourcepool.Result {
	if s.calls.Add(1) <= 2 {
		<-ctx.Done()
		return sourcepool.Result{Err: ctx.Err()}
	}
	return s.Source.Fetch(ctx, item)
}

func TestContinuationRetriesUSPoolReadTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		now := func() time.Time { return at(t, "2026-12-11T14:50:30Z") }
		cal := mustCalendar(t)
		reader := &kisReader{frames: map[string][]marketminute.FrameRow{
			"NASD": loadFrame(t, "kis_nasd_aapl_20261211.json"),
		}}
		kis := &slowSource{Source: &kissource.Source{Reader: reader, Calendar: cal, Clock: now}}
		sources := []sourcepool.Source{kis}
		limiter, err := sourcepool.NewLimiter(sources, ratebudget.Config{ResearchShare: 1})
		if err != nil {
			t.Fatal(err)
		}
		gate, err := sourcepool.NewGate(nil, sources, nil)
		if err != nil {
			t.Fatal(err)
		}
		minutes := &ussrc.Minutes{Calendar: cal, Now: now,
			Runner: sourcepool.Runner{Gate: gate, Limiter: limiter, Sources: sources}}
		registry, err := chartapi.NewRegistry(ussrc.MinuteAdapters(minutes)...)
		if err != nil {
			t.Fatal(err)
		}
		store := newMem()
		svc, err := chartapi.New(chartapi.Config{Registry: registry, Writer: store, Store: store, Now: now,
			MaxWait: 50 * time.Millisecond, FillTimeout: 100 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		defer svc.Close()
		from, until := at(t, "2026-12-11T14:30:00Z"), at(t, "2026-12-11T14:31:00Z")
		resp, err := svc.Bars(t.Context(), chartapi.Query{Market: "us", Venue: "NASD", Symbol: "AAPL",
			Interval: chartapi.Interval1m, From: from, To: until})
		if err != nil || resp.Fill.State != chartapi.FillTimeout || !resp.Fill.Continuing {
			t.Fatalf("response=%+v error=%v", resp, err)
		}
		time.Sleep(3 * time.Second)
		synctest.Wait()
		read, err := store.Read(t.Context(), resp.Series, chartapi.Range{From: from, Until: until})
		if err != nil || len(read.Bars) != 1 || kis.calls.Load() != 3 {
			t.Fatalf("bars=%v calls=%d error=%v", read.Bars, kis.calls.Load(), err)
		}
	})
}
