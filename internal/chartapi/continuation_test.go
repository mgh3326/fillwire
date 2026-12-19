package chartapi

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mgh3326/fillwire/internal/ratebudget"
)

type fetchFunc func(context.Context, Series, Range) (Fetched, error)

func (f fetchFunc) Source() string { return "fixture" }
func (f fetchFunc) Fetch(ctx context.Context, series Series, span Range) (Fetched, error) {
	return f(ctx, series, span)
}

func TestRateLimitedMinutesFinishInBackground(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		limiter, err := ratebudget.New(ratebudget.Config{ResearchShare: 1, Providers: []ratebudget.Provider{{
			Name: "p", AccountRef: "a", Limit: ratebudget.Limit{Rate: 1, Burst: 1},
			Endpoints: []ratebudget.Endpoint{{Name: "e|/x", Limit: ratebudget.Limit{Rate: 1, Burst: 1}}},
		}}})
		if err != nil {
			t.Fatal(err)
		}
		budget := Budget{Limiter: limiter}
		key := ratebudget.Key{Provider: "p", AccountRef: "a", Endpoint: "e|/x"}
		var mu sync.Mutex
		var upstreamAt []time.Duration
		var spans []Range
		fetcher := fetchFunc(func(ctx context.Context, _ Series, span Range) (Fetched, error) {
			mu.Lock()
			spans = append(spans, span)
			mu.Unlock()
			fetched := Fetched{AsOf: minute(10)}
			for at := span.From; span.Contains(at); at = at.Add(time.Minute) {
				if err := budget.Wait(ctx, key); err != nil {
					return fetched, err
				}
				mu.Lock()
				upstreamAt = append(upstreamAt, time.Since(start))
				mu.Unlock()
				fetched.Covered = append(fetched.Covered, Range{at, at.Add(time.Minute)})
				if !at.Equal(minute(2)) { // a covered minute with no trades
					fetched.Bars = append(fetched.Bars, bar(at, "1", "fixture"))
				}
			}
			return fetched, nil
		})
		store := &fakeStore{}
		writer := &fakeWriter{mode: WriteDB, store: store}
		svc := newService(t, Config{Store: store, Writer: writer, Now: func() time.Time { return minute(10) },
			MaxWait: 50 * time.Millisecond, FillTimeout: 3 * time.Second}, testAdapter(fetcher))
		defer svc.Close()
		q := query(minute(0), minute(3))
		resp, err := svc.Bars(t.Context(), q)
		if err != nil || resp.Fill.State != FillRateLimited || !encodeResponse(resp).Fill.Continuing {
			t.Fatalf("response=%+v error=%v", resp, err)
		}
		wantStatuses(t, resp.Bars, StatusConfirmed, StatusNotCollected, StatusNotCollected)
		time.Sleep(time.Second - time.Nanosecond)
		synctest.Wait()
		mu.Lock()
		beforeRefill := append([]time.Duration(nil), upstreamAt...)
		mu.Unlock()
		if len(beforeRefill) != 1 {
			t.Fatalf("upstream calls before refill: %v", beforeRefill)
		}
		time.Sleep(time.Second + time.Nanosecond)
		synctest.Wait()
		svc.fillMu.Lock()
		pending := svc.background != nil || len(svc.queue) > 0
		svc.fillMu.Unlock()
		if pending {
			t.Fatal("the covered no-trade minute kept the continuation active")
		}
		svc.Close()
		if len(spans) != 3 || spans[1] != (Range{minute(1), minute(3)}) || spans[2] != (Range{minute(2), minute(3)}) {
			t.Fatalf("fetched spans: %v", spans)
		}
		if len(upstreamAt) != 3 || upstreamAt[0] != 0 || upstreamAt[1] != time.Second || upstreamAt[2] != 2*time.Second {
			t.Fatalf("upstream calls: %v", upstreamAt)
		}
		stored, err := store.Read(t.Context(), resp.Series, Range{minute(0), minute(3)})
		if err != nil || len(stored.Bars) != 2 || !stored.Bars[1].Time.Equal(minute(1)) {
			t.Fatalf("stored=%+v error=%v", stored, err)
		}
	})
}

func TestTimedOutMinutesShareContinuation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started := make(chan struct{})
		resume := make(chan struct{})
		var calls int
		fetcher := fetchFunc(func(ctx context.Context, _ Series, span Range) (Fetched, error) {
			calls++
			if calls == 1 {
				time.Sleep(100 * time.Millisecond)
				at := span.Until.Add(-time.Minute)
				return Fetched{AsOf: minute(10), Bars: []Bar{bar(at, "1", "fixture")},
					Covered: []Range{{at, span.Until}}}, nil
			}
			if calls == 2 {
				close(started)
			}
			select {
			case <-resume:
			case <-ctx.Done():
				return Fetched{}, ctx.Err()
			}
			return Fetched{AsOf: minute(10), Bars: []Bar{bar(span.From, "1", "fixture")}, Covered: []Range{span}}, nil
		})
		store := &fakeStore{}
		svc := newService(t, Config{Store: store, Writer: &fakeWriter{mode: WriteDB, store: store},
			Now: func() time.Time { return minute(10) }, MaxWait: 50 * time.Millisecond}, testAdapter(fetcher))
		defer svc.Close()
		q := query(minute(0), minute(2))
		first, err := svc.Bars(t.Context(), q)
		if err != nil || first.Fill.State != FillTimeout || !first.Fill.Continuing {
			t.Fatalf("response=%+v error=%v", first, err)
		}
		wantStatuses(t, first.Bars, StatusNotCollected, StatusNotCollected)
		<-started
		type answer struct {
			resp *Response
			err  error
		}
		answers := make(chan answer, 4)
		for range cap(answers) {
			go func() {
				resp, err := svc.Bars(t.Context(), q)
				answers <- answer{resp, err}
			}()
		}
		for range cap(answers) {
			a := <-answers
			if a.err != nil || a.resp.Fill.State != FillPartial || !a.resp.Fill.Continuing {
				t.Fatalf("joined response=%+v error=%v", a.resp, a.err)
			}
			wantStatuses(t, a.resp.Bars, StatusNotCollected, StatusConfirmed)
		}
		close(resume)
		synctest.Wait()
		stored, err := store.Read(t.Context(), first.Series, Range{minute(0), minute(2)})
		if err != nil || len(stored.Bars) != 2 || calls != 2 {
			t.Fatalf("stored=%+v error=%v calls=%d", stored, err, calls)
		}
	})
}

func TestContinuationQueueCapsAndShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var log bytes.Buffer
		var backgroundCalls int
		fetcher := fetchFunc(func(ctx context.Context, _ Series, _ Range) (Fetched, error) {
			if bound, _ := ctx.Value(waitBoundKey{}).(time.Time); !bound.After(time.Now()) {
				backgroundCalls++
				<-ctx.Done()
				return Fetched{}, ctx.Err()
			}
			return Fetched{AsOf: minute(20)}, &ratebudget.Refusal{
				Code: ratebudget.CodeRateLimited, RetryAfter: time.Second,
			}
		})
		svc := newService(t, Config{Writer: &fakeWriter{mode: WriteShadow},
			Now: func() time.Time { return minute(20) }, MaxQueuedSpans: 2, MaxQueuedMinutes: 3,
			Logger: slog.New(slog.NewTextHandler(&log, nil))}, testAdapter(fetcher))
		defer svc.Close()
		request := func(from, until int) *Response {
			t.Helper()
			resp, err := svc.Bars(t.Context(), query(minute(from), minute(until)))
			if err != nil || resp.Fill.State != FillRateLimited {
				t.Fatalf("response=%+v error=%v", resp, err)
			}
			return resp
		}
		request(0, 1) // active
		time.Sleep(time.Second)
		synctest.Wait()
		request(2, 3)
		request(4, 5)
		request(6, 7) // span count evicts [2,3)
		svc.fillMu.Lock()
		keptNewest := len(svc.queue) == 2 && svc.queue[0].key.span.From.Equal(minute(4)) &&
			svc.queue[1].key.span.From.Equal(minute(6))
		svc.fillMu.Unlock()
		if !keptNewest {
			t.Fatal("span cap failed to evict the oldest waiting job")
		}
		request(8, 11) // minute count evicts [4,5) and [6,7)
		if resp := request(12, 16); resp.Fill.Continuing {
			t.Fatalf("oversized job says it is continuing: %+v", resp.Fill)
		}
		svc.fillMu.Lock()
		queuedSpans, queuedMinutes := len(svc.queue), svc.queuedMinutes
		from := svc.queue[0].key.span.From
		svc.fillMu.Unlock()
		if queuedSpans != 1 || queuedMinutes != 3 || !from.Equal(minute(8)) {
			t.Fatalf("queued spans=%d minutes=%d head=%v", queuedSpans, queuedMinutes, from)
		}
		if got := strings.Count(log.String(), "chart background fill dropped"); got != 4 {
			t.Fatalf("drop count=%d log=%s", got, &log)
		}
		at := time.Now()
		svc.Close()
		if backgroundCalls != 1 || !time.Now().Equal(at) || len(svc.queue) != 0 || svc.background != nil {
			t.Fatalf("shutdown: calls=%d elapsed=%s queue=%d active=%v",
				backgroundCalls, time.Since(at), len(svc.queue), svc.background != nil)
		}
	})
}
