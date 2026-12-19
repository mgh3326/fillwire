package chartapi

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mgh3326/fillwire/internal/ratebudget"
)

func TestCoolingContinuationLetsReadyJobRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		attempts := make(map[string]int)
		fetcher := fetchFunc(func(_ context.Context, series Series, span Range) (Fetched, error) {
			attempts[series.Symbol]++
			if series.Symbol == "cooling" {
				return Fetched{AsOf: minute(10)}, &ratebudget.Refusal{RetryAfter: time.Hour}
			}
			if attempts[series.Symbol] == 1 {
				return Fetched{AsOf: minute(10)}, &ratebudget.Refusal{RetryAfter: time.Second}
			}
			return Fetched{AsOf: minute(10), Covered: []Range{span},
				Bars: []Bar{bar(span.From, "1", "fixture")}}, nil
		})
		writer := &fakeWriter{mode: WriteShadow}
		svc := newService(t, Config{Writer: writer, Now: func() time.Time { return minute(10) }}, testAdapter(fetcher))
		defer svc.Close()
		for _, symbol := range []string{"cooling", "ready"} {
			q := query(minute(0), minute(1))
			q.Symbol = symbol
			resp, err := svc.Bars(t.Context(), q)
			if err != nil || !resp.Fill.Continuing {
				t.Fatalf("response=%+v error=%v", resp, err)
			}
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if attempts["cooling"] != 1 || attempts["ready"] != 2 || len(writer.bars()) != 1 {
			t.Fatalf("after %v: attempts=%v, writes=%v", time.Since(start), attempts, writer.bars())
		}
	})
}

type deadlineWriter struct {
	fakeWriter
	rejectFirst bool
}

func (w *deadlineWriter) Write(ctx context.Context, s Series, bars []Bar) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if w.rejectFirst {
		w.rejectFirst = false
		return 0, context.DeadlineExceeded
	}
	return w.fakeWriter.Write(ctx, s, bars)
}

func TestContinuationWritesPartialPagesAfterFetchDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var spans []Range
		fetcher := fetchFunc(func(ctx context.Context, _ Series, span Range) (Fetched, error) {
			spans = append(spans, span)
			if len(spans) == 1 {
				return Fetched{AsOf: minute(10)}, &ratebudget.Refusal{RetryAfter: time.Second}
			}
			fetched := Fetched{AsOf: minute(10), Bars: []Bar{bar(span.From, "1", "fixture")},
				Covered: []Range{{span.From, span.From.Add(time.Minute)}}}
			if len(spans) <= 3 {
				<-ctx.Done()
				return fetched, ctx.Err()
			}
			return fetched, nil
		})
		writer := &deadlineWriter{fakeWriter: fakeWriter{mode: WriteShadow}, rejectFirst: true}
		svc := newService(t, Config{Writer: writer, Now: func() time.Time { return minute(10) },
			MaxWait: 50 * time.Millisecond, FillTimeout: 100 * time.Millisecond}, testAdapter(fetcher))
		defer svc.Close()
		resp, err := svc.Bars(t.Context(), query(minute(0), minute(2)))
		if err != nil || !resp.Fill.Continuing {
			t.Fatalf("response=%+v error=%v", resp, err)
		}
		time.Sleep(4 * time.Second)
		synctest.Wait()
		if len(spans) != 4 || spans[1] != spans[2] || spans[3].From != minute(1) {
			t.Fatalf("retry spans=%v", spans)
		}
		if written := writer.bars(); len(written) != 2 || written[0].Time != minute(0) || written[1].Time != minute(1) {
			t.Fatalf("written=%v", written)
		}
	})
}

func TestContinuationDoesNotMatchFormerlyFormingMinute(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		now := func() time.Time { return minute(2).Add(time.Since(start)) }
		calls := 0
		fetcher := fetchFunc(func(_ context.Context, _ Series, span Range) (Fetched, error) {
			calls++
			if calls == 1 {
				return Fetched{AsOf: now()}, &ratebudget.Refusal{RetryAfter: time.Hour}
			}
			return Fetched{AsOf: now(), Covered: []Range{span},
				Bars: []Bar{bar(span.From, "1", "fixture")}}, nil
		})
		svc := newService(t, Config{Writer: &fakeWriter{mode: WriteShadow}, Now: now}, testAdapter(fetcher))
		defer svc.Close()
		first, err := svc.Bars(t.Context(), query(minute(0), minute(3)))
		if err != nil || !first.Fill.Continuing {
			t.Fatalf("response=%+v error=%v", first, err)
		}
		time.Sleep(2 * time.Minute)
		resp, err := svc.Bars(t.Context(), query(minute(2), minute(3)))
		if err != nil || resp.Fill.State != FillOK || resp.Fill.Continuing || calls != 2 {
			t.Fatalf("response=%+v error=%v calls=%d", resp, err, calls)
		}
		wantStatuses(t, resp.Bars, StatusConfirmed)
	})
}

func TestContinuationSurvivesSaturatedFillSlots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fetcher := fetchFunc(func(ctx context.Context, _ Series, span Range) (Fetched, error) {
			if bound, _ := ctx.Value(waitBoundKey{}).(time.Time); bound.After(time.Now()) {
				return Fetched{AsOf: minute(10)}, &ratebudget.Refusal{RetryAfter: time.Second}
			}
			return Fetched{AsOf: minute(10), Covered: []Range{span},
				Bars: []Bar{bar(span.From, "1", "fixture")}}, nil
		})
		writer := &fakeWriter{mode: WriteShadow}
		svc := newService(t, Config{Writer: writer, MaxConcurrentFills: 1,
			Now: func() time.Time { return minute(10) }}, testAdapter(fetcher))
		defer svc.Close()
		resp, err := svc.Bars(t.Context(), query(minute(0), minute(1)))
		if err != nil || !resp.Fill.Continuing {
			t.Fatalf("response=%+v error=%v", resp, err)
		}
		svc.fillSlots <- struct{}{}
		time.Sleep(10*time.Second + time.Millisecond)
		<-svc.fillSlots
		time.Sleep(time.Second)
		synctest.Wait()
		if written := writer.bars(); len(written) != 1 {
			t.Fatalf("writes after capacity freed: %v", written)
		}
	})
}

func TestKnownBudgetCooldownsDoNotExhaustProgressAllowance(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		fetcher := fetchFunc(func(_ context.Context, _ Series, span Range) (Fetched, error) {
			calls++
			if calls <= 10 {
				return Fetched{AsOf: minute(10)}, &ratebudget.Refusal{
					Code: ratebudget.CodeCircuitOpen, RetryAfter: time.Second,
				}
			}
			return Fetched{AsOf: minute(10), Covered: []Range{span},
				Bars: []Bar{bar(span.From, "1", "fixture")}}, nil
		})
		writer := &fakeWriter{mode: WriteShadow}
		svc := newService(t, Config{Writer: writer, Now: func() time.Time { return minute(10) }}, testAdapter(fetcher))
		defer svc.Close()
		resp, err := svc.Bars(t.Context(), query(minute(0), minute(1)))
		if err != nil || !resp.Fill.Continuing {
			t.Fatalf("response=%+v error=%v", resp, err)
		}
		time.Sleep(10 * time.Second)
		synctest.Wait()
		if len(writer.bars()) != 1 {
			t.Fatal("the continuation did not write after the known cooldowns")
		}
	})
}
