package chartapi

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mgh3326/fillwire/internal/ratebudget"
)

type fakeClock struct {
	mu sync.Mutex
	at time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.at
}

func (c *fakeClock) set(at time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.at = at
}

// countingFetcher counts fetches and answers each as of the clock: answer
// shapes the reply, nil covers the whole span with no bar.
type countingFetcher struct {
	clock  *fakeClock
	mu     sync.Mutex
	spans  []Range
	answer func(span Range, asOf time.Time) (Fetched, error)
}

func (f *countingFetcher) Source() string { return "counting" }

func (f *countingFetcher) Fetch(_ context.Context, _ Series, span Range) (Fetched, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.spans = append(f.spans, span)
	asOf := f.clock.Now()
	if f.answer == nil {
		return Fetched{AsOf: asOf, Covered: []Range{span}}, nil
	}
	return f.answer(span, asOf)
}

func (f *countingFetcher) calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.spans)
}

func (f *countingFetcher) lastSpan() Range {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.spans[len(f.spans)-1]
}

func (f *countingFetcher) setAnswer(answer func(Range, time.Time) (Fetched, error)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.answer = answer
}

func unservedAnswer(span Range, asOf time.Time) (Fetched, error) {
	return Fetched{AsOf: asOf, Unserved: []Range{span}}, errors.New("no source could serve it")
}

// memoryRig is a dry service over one counting fetcher and an empty store.
type memoryRig struct {
	clock   *fakeClock
	fetcher *countingFetcher
	store   *fakeStore
	svc     *Service
}

func newMemoryRig(t *testing.T, now time.Time) *memoryRig {
	t.Helper()
	clock := &fakeClock{at: now}
	r := &memoryRig{clock: clock, fetcher: &countingFetcher{clock: clock}, store: &fakeStore{}}
	r.svc = newService(t, Config{Store: r.store, Now: clock.Now}, testAdapter(r.fetcher))
	t.Cleanup(r.svc.Close)
	return r
}

func ask(t *testing.T, svc *Service, q Query) *Response {
	t.Helper()
	resp, err := svc.Bars(context.Background(), q)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func (r *memoryRig) ask(t *testing.T, from, until int) *Response {
	t.Helper()
	return ask(t, r.svc, query(minute(from), minute(until)))
}

// askedAgain asserts whether repeating the request fetched.
func (r *memoryRig) askedAgain(t *testing.T, from, until int, want bool) *Response {
	t.Helper()
	before := r.fetcher.calls()
	resp := r.ask(t, from, until)
	if got := r.fetcher.calls() != before; got != want {
		t.Fatalf("at %s: fetched = %v, want %v", r.clock.Now().Format(time.TimeOnly), got, want)
	}
	return resp
}

func TestCoveredEmptySlotsAreNotAskedAgain(t *testing.T) {
	for _, tc := range []struct {
		name  string
		omits bool
		empty Status
	}{
		{"omits no-trade", true, StatusNoTrade},
		{"other adapter", false, StatusNotCollected},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := &fakeClock{at: minute(10)}
			fetcher := &countingFetcher{clock: clock}
			fetcher.answer = func(span Range, asOf time.Time) (Fetched, error) {
				return Fetched{AsOf: asOf, Bars: []Bar{bar(minute(1), "2", "up")}, Covered: []Range{span}}, nil
			}
			store := &fakeStore{}
			adapter := testAdapter(fetcher)
			adapter.OmitsNoTrade = tc.omits
			svc := newService(t, Config{Store: store, Writer: &fakeWriter{mode: WriteDB, store: store}, Now: clock.Now}, adapter)
			defer svc.Close()

			first := ask(t, svc, query(minute(0), minute(3)))
			wantStatuses(t, first.Bars, tc.empty, StatusConfirmed, tc.empty)
			second := ask(t, svc, query(minute(0), minute(3)))
			if fetcher.calls() != 1 {
				t.Fatalf("fetches = %d, want 1", fetcher.calls())
			}
			if !reflect.DeepEqual(first.Bars, second.Bars) {
				t.Fatalf("second bars = %+v, want %+v", second.Bars, first.Bars)
			}
			if second.Fill.State != FillNone || second.Fill.Span != nil || second.Fill.Continuing {
				t.Fatalf("second fill = %+v, want none", second.Fill)
			}
		})
	}
}

func TestBarThatComesBackIsNotRememberedAndRemovesTheEntry(t *testing.T) {
	r := newMemoryRig(t, minute(10))
	r.ask(t, 1, 2) // minute 1 is absent
	r.askedAgain(t, 1, 2, false)

	r.fetcher.setAnswer(func(span Range, asOf time.Time) (Fetched, error) {
		return Fetched{AsOf: asOf, Bars: []Bar{bar(minute(1), "2", "up")}, Covered: []Range{span}}, nil
	})
	// Minutes 0 and 2 are unknown, so the span holds the remembered minute 1.
	resp := r.askedAgain(t, 0, 3, true)
	wantStatuses(t, resp.Bars, StatusNoTrade, StatusConfirmed, StatusNoTrade)
	// The dry service stores nothing: with the entry gone, and the bar itself
	// never remembered, minute 1 is asked again, and again.
	r.askedAgain(t, 1, 2, true)
	r.askedAgain(t, 1, 2, true)
}

func TestSettledAbsentSlotIsKeptADay(t *testing.T) {
	// Minute 0 is final at 00:01:02 past t0; a day later it is just settled.
	now := minute(0).Add(62*time.Second + absentAge)
	r := newMemoryRig(t, now)
	r.ask(t, 0, 1)
	r.clock.set(now.Add(24*time.Hour - time.Nanosecond))
	r.askedAgain(t, 0, 1, false)
	r.clock.set(now.Add(24 * time.Hour))
	r.askedAgain(t, 0, 1, true)
}

func TestRecentlyFinalAbsentSlotIsKeptTenMinutes(t *testing.T) {
	for name, now := range map[string]time.Time{
		"just final":            minute(0).Add(62 * time.Second),
		"a nanosecond short of": minute(0).Add(62*time.Second + absentAge - time.Nanosecond),
	} {
		t.Run(name, func(t *testing.T) {
			r := newMemoryRig(t, now)
			r.ask(t, 0, 1)
			r.clock.set(now.Add(10*time.Minute - time.Nanosecond))
			r.askedAgain(t, 0, 1, false)
			r.clock.set(now.Add(10 * time.Minute))
			r.askedAgain(t, 0, 1, true)
		})
	}
}

func TestSlotNotFinalIsNotRemembered(t *testing.T) {
	for name, answer := range map[string]func(Range, time.Time) (Fetched, error){
		"covered":  nil,
		"unserved": unservedAnswer,
	} {
		t.Run(name, func(t *testing.T) {
			// Minute 0 is final a nanosecond from now.
			r := newMemoryRig(t, minute(0).Add(62*time.Second-time.Nanosecond))
			r.fetcher.answer = answer
			r.ask(t, 0, 1)
			r.askedAgain(t, 0, 1, true)
		})
	}
}

func TestUnservedSlotIsKeptTenMinutes(t *testing.T) {
	now := minute(10)
	r := newMemoryRig(t, now)
	r.fetcher.answer = unservedAnswer
	if resp := r.ask(t, 0, 2); resp.Fill.State != FillError {
		t.Fatalf("first fill = %+v", resp.Fill)
	}
	r.clock.set(now.Add(10*time.Minute - time.Nanosecond))
	resp := r.askedAgain(t, 0, 2, false)
	wantStatuses(t, resp.Bars, StatusNotCollected, StatusNotCollected)
	if !reflect.DeepEqual(resp.Fill, FillReport{State: FillPartial}) {
		t.Fatalf("remembered fill = %+v, want a bare partial", resp.Fill)
	}
	r.clock.set(now.Add(10 * time.Minute))
	r.askedAgain(t, 0, 2, true)
}

func TestUncoveredSlotIsAskedAgain(t *testing.T) {
	refusal := &ratebudget.Refusal{Code: ratebudget.CodeRateLimited, RetryAfter: time.Minute}
	for name, answer := range map[string]func(Range, time.Time) (Fetched, error){
		"budget refusal": func(_ Range, asOf time.Time) (Fetched, error) { return Fetched{AsOf: asOf}, refusal },
		"timeout":        func(_ Range, asOf time.Time) (Fetched, error) { return Fetched{AsOf: asOf}, context.DeadlineExceeded },
		"page cap": func(span Range, asOf time.Time) (Fetched, error) {
			return Fetched{AsOf: asOf, Covered: []Range{{From: span.From.Add(time.Minute), Until: span.Until}}}, nil
		},
		"transport error": func(_ Range, asOf time.Time) (Fetched, error) {
			return Fetched{AsOf: asOf}, errors.New("connection reset")
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := newMemoryRig(t, minute(10))
			r.fetcher.answer = answer
			r.ask(t, 0, 2)
			r.askedAgain(t, 0, 2, true)
			if got := r.fetcher.lastSpan().From; !got.Equal(minute(0)) {
				t.Fatalf("asked from %s, want the uncovered minute 0", got)
			}
		})
	}
}

// ussrc returns what it covered together with the error of the rest.
func TestCoveredPartOfAFailedFetchIsRemembered(t *testing.T) {
	r := newMemoryRig(t, minute(10))
	r.fetcher.answer = func(span Range, asOf time.Time) (Fetched, error) {
		return Fetched{AsOf: asOf, Covered: []Range{{From: span.From, Until: minute(1)}}}, errors.New("half")
	}
	r.ask(t, 0, 2)
	r.askedAgain(t, 0, 2, true)
	if got := r.fetcher.lastSpan(); got != (Range{From: minute(1), Until: minute(2)}) {
		t.Fatalf("asked %v, want only minute 1", got)
	}
}

func TestUnservedEntryMakesAnotherFetchPartial(t *testing.T) {
	for name, tc := range map[string]struct {
		err  error
		want FillState
	}{
		"ok becomes partial": {nil, FillPartial},
		"error stays":        {errors.New("boom"), FillError},
	} {
		t.Run(name, func(t *testing.T) {
			r := newMemoryRig(t, minute(10))
			r.fetcher.answer = unservedAnswer
			r.ask(t, 0, 1)
			r.fetcher.setAnswer(func(span Range, asOf time.Time) (Fetched, error) {
				return Fetched{AsOf: asOf, Covered: []Range{span}}, tc.err
			})
			resp := r.askedAgain(t, 0, 2, true)
			if resp.Fill.State != tc.want {
				t.Fatalf("fill = %+v, want %s", resp.Fill, tc.want)
			}
			if got := r.fetcher.lastSpan().From; !got.Equal(minute(1)) {
				t.Fatalf("asked from %s, want minute 1", got)
			}
			wantStatuses(t, resp.Bars, StatusNotCollected, StatusNoTrade)
		})
	}
}

func TestFillFinishingAfterItsRequestIsRemembered(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		fetcher := fetchFunc(func(_ context.Context, _ Series, span Range) (Fetched, error) {
			calls++
			time.Sleep(time.Second)
			return Fetched{AsOf: minute(10), Covered: []Range{span}}, nil
		})
		svc := newService(t, Config{Now: func() time.Time { return minute(10) }, MaxWait: 50 * time.Millisecond}, testAdapter(fetcher))
		defer svc.Close()
		resp, err := svc.Bars(t.Context(), query(minute(0), minute(2)))
		if err != nil || resp.Fill.State != FillTimeout {
			t.Fatalf("response=%+v error=%v", resp, err)
		}
		time.Sleep(2 * time.Second)
		synctest.Wait()
		resp, err = svc.Bars(t.Context(), query(minute(0), minute(2)))
		if err != nil || resp.Fill.State != FillNone || calls != 1 {
			t.Fatalf("response=%+v error=%v calls=%d", resp, err, calls)
		}
		wantStatuses(t, resp.Bars, StatusNoTrade, StatusNoTrade)
	})
}

func TestQueuedContinuationIsRemembered(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		fetcher := fetchFunc(func(_ context.Context, _ Series, span Range) (Fetched, error) {
			calls++
			if calls == 1 {
				return Fetched{AsOf: minute(10)}, &ratebudget.Refusal{Code: ratebudget.CodeRateLimited, RetryAfter: time.Second}
			}
			return Fetched{AsOf: minute(10), Covered: []Range{span}}, nil
		})
		svc := newService(t, Config{Writer: &fakeWriter{mode: WriteShadow}, Now: func() time.Time { return minute(10) },
			MaxWait: 50 * time.Millisecond}, testAdapter(fetcher))
		defer svc.Close()
		resp, err := svc.Bars(t.Context(), query(minute(0), minute(2)))
		if err != nil || resp.Fill.State != FillRateLimited || !resp.Fill.Continuing {
			t.Fatalf("response=%+v error=%v", resp, err)
		}
		time.Sleep(2 * time.Second)
		synctest.Wait()
		resp, err = svc.Bars(t.Context(), query(minute(0), minute(2)))
		if err != nil || resp.Fill.State != FillNone || resp.Fill.Continuing || calls != 2 {
			t.Fatalf("response=%+v error=%v calls=%d", resp, err, calls)
		}
	})
}

// A fill that outlived its request must not queue the minutes it just learned
// no source can serve.
func TestContinuationDoesNotReaskUnservedSlots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		fetcher := fetchFunc(func(_ context.Context, _ Series, span Range) (Fetched, error) {
			calls++
			time.Sleep(time.Second)
			return unservedAnswer(span, minute(10))
		})
		svc := newService(t, Config{Writer: &fakeWriter{mode: WriteShadow}, Now: func() time.Time { return minute(10) },
			MaxWait: 50 * time.Millisecond}, testAdapter(fetcher))
		defer svc.Close()
		resp, err := svc.Bars(t.Context(), query(minute(0), minute(2)))
		if err != nil || !resp.Fill.Continuing {
			t.Fatalf("response=%+v error=%v", resp, err)
		}
		time.Sleep(time.Minute)
		synctest.Wait()
		if calls != 1 {
			t.Fatalf("fetches = %d, want 1", calls)
		}
	})
}

// A fill that outlived its request still continues for the slots a narrower
// read may serve: here the newest minute came back and the older one did not.
func TestContinuationStillAsksANarrowerRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var spans []Range
		fetcher := fetchFunc(func(_ context.Context, _ Series, span Range) (Fetched, error) {
			spans = append(spans, span)
			if len(spans) > 1 {
				return Fetched{AsOf: minute(10), Covered: []Range{span}}, nil
			}
			time.Sleep(time.Second)
			fetched, err := unservedAnswer(span, minute(10))
			fetched.Bars = []Bar{bar(minute(1), "2", "up")}
			return fetched, err
		})
		svc := newService(t, Config{Writer: &fakeWriter{mode: WriteShadow}, Now: func() time.Time { return minute(10) },
			MaxWait: 50 * time.Millisecond}, testAdapter(fetcher))
		defer svc.Close()
		if _, err := svc.Bars(t.Context(), query(minute(0), minute(2))); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Minute)
		synctest.Wait()
		if len(spans) != 2 || spans[1] != (Range{From: minute(0), Until: minute(1)}) {
			t.Fatalf("fetched spans: %v", spans)
		}
	})
}

func TestRememberedSlotsShrinkTheAskedSpan(t *testing.T) {
	day := 24 * time.Hour
	yesterday := t0.Truncate(day).Add(-day)
	today := yesterday.Add(day)
	clock := &fakeClock{at: today.Add(3 * time.Hour)}
	fetcher := &countingFetcher{clock: clock}
	fetcher.answer = func(span Range, asOf time.Time) (Fetched, error) {
		return Fetched{AsOf: asOf, Bars: []Bar{bar(today, "5", "up")}, Covered: []Range{span}}, nil
	}
	adapter := testAdapter(fetcher)
	adapter.Interval = Interval1d
	adapter.Schedule = Continuous{Step: day, FinalAfterOpen: day}
	svc := newService(t, Config{Store: &fakeStore{}, Now: clock.Now}, adapter)
	defer svc.Close()
	q := Query{Market: "crypto", Venue: "test", Symbol: "X", Interval: Interval1d, From: yesterday}

	ask(t, svc, q)
	if got := fetcher.lastSpan(); got != (Range{From: yesterday, Until: today.Add(day)}) {
		t.Fatalf("first span = %v", got)
	}
	resp := ask(t, svc, q)
	if got := fetcher.lastSpan(); fetcher.calls() != 2 || got != (Range{From: today, Until: today.Add(day)}) {
		t.Fatalf("second span = %v after %d fetches, want today only", got, fetcher.calls())
	}
	wantStatuses(t, resp.Bars, StatusNoTrade, StatusForming)
}

func TestStoredAndHistoryBarsWinOverAnEntry(t *testing.T) {
	for _, tc := range []struct {
		name    string
		history bool
		answer  func(Range, time.Time) (Fetched, error)
	}{
		{"store over absent", false, nil},
		{"store over unserved", false, unservedAnswer},
		{"history over absent", true, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := &fakeClock{at: minute(10)}
			fetcher := &countingFetcher{clock: clock, answer: tc.answer}
			store, history := &fakeStore{}, &fakeStore{}
			svc := newService(t, Config{Store: store, History: history, Now: clock.Now}, testAdapter(fetcher))
			defer svc.Close()
			ask(t, svc, query(minute(0), minute(1)))

			target := store
			if tc.history {
				target = history
			}
			target.mu.Lock()
			target.read.Bars = []Bar{bar(minute(0), "7", "db")}
			target.mu.Unlock()
			resp := ask(t, svc, query(minute(0), minute(1)))
			wantStatuses(t, resp.Bars, StatusConfirmed)
			if b := resp.Bars[0]; !b.Stored || b.Bar.Close != "7" || resp.Fill.State != FillNone || fetcher.calls() != 1 {
				t.Fatalf("bar = %+v fill = %+v fetches = %d", b, resp.Fill, fetcher.calls())
			}
		})
	}
}

func TestNoFillDoesNotReadTheMemory(t *testing.T) {
	for name, answer := range map[string]func(Range, time.Time) (Fetched, error){
		"absent":   nil,
		"unserved": unservedAnswer,
	} {
		t.Run(name, func(t *testing.T) {
			r := newMemoryRig(t, minute(10))
			r.fetcher.answer = answer
			r.ask(t, 0, 1)
			q := query(minute(0), minute(1))
			q.NoFill = true
			resp := ask(t, r.svc, q)
			wantStatuses(t, resp.Bars, StatusNotCollected)
			if resp.Fill.State != FillSkipped || r.fetcher.calls() != 1 {
				t.Fatalf("fill = %+v fetches = %d", resp.Fill, r.fetcher.calls())
			}
		})
	}
}

func TestHourFoldOverRememberedMinutesIsUnchanged(t *testing.T) {
	for name, omits := range map[string]bool{"omits no-trade": true, "other adapter": false} {
		t.Run(name, func(t *testing.T) {
			clock := &fakeClock{at: minute(70)}
			fetcher := &countingFetcher{clock: clock}
			fetcher.answer = func(span Range, asOf time.Time) (Fetched, error) {
				return Fetched{AsOf: asOf, Bars: []Bar{bar(minute(3), "2", "up"), bar(minute(40), "4", "up")}, Covered: []Range{span}}, nil
			}
			store := &fakeStore{}
			adapter := testAdapter(fetcher)
			adapter.OmitsNoTrade = omits
			svc := newService(t, Config{Store: store, Writer: &fakeWriter{mode: WriteDB, store: store}, Now: clock.Now}, adapter)
			defer svc.Close()
			q := query(minute(0), minute(60))
			q.Interval = Interval1h

			first := ask(t, svc, q)
			second := ask(t, svc, q)
			if fetcher.calls() != 1 || second.Fill.State != FillNone {
				t.Fatalf("fetches = %d fill = %+v", fetcher.calls(), second.Fill)
			}
			if len(first.Bars) != 1 || first.Bars[0].MinutesPresent != 2 || first.Bars[0].MinutesExpected != 60 {
				t.Fatalf("first = %+v", first.Bars)
			}
			if !reflect.DeepEqual(first.Bars, second.Bars) {
				t.Fatalf("second = %+v, want %+v", second.Bars, first.Bars)
			}
		})
	}
}

func TestKlinePathRecordsNothing(t *testing.T) {
	clock := &fakeClock{at: minute(600)}
	fetcher := &countingFetcher{clock: clock}
	adapter := testAdapter(fetcher)
	adapter.Interval = Interval1h
	adapter.Schedule = Continuous{Step: time.Hour, FinalAfterOpen: time.Hour + 2*time.Second}
	svc := newService(t, Config{Store: &fakeStore{}, Now: clock.Now}, adapter)
	defer svc.Close()
	q := query(minute(0), minute(120))
	q.Interval = Interval1h
	ask(t, svc, q)
	ask(t, svc, q)
	if fetcher.calls() != 2 || svc.memory.count != 0 {
		t.Fatalf("fetches = %d remembered = %d", fetcher.calls(), svc.memory.count)
	}
}

func checkMemory(t *testing.T, m *slotMemory) {
	t.Helper()
	total := 0
	for _, entries := range m.series {
		total += len(entries.slots)
	}
	if total != m.count || m.count > m.limit {
		t.Fatalf("count = %d, held = %d, limit = %d", m.count, total, m.limit)
	}
}

func rememberedMinutes(m *slotMemory, symbol string) []int {
	var out []int
	if entries := m.series[Series{Symbol: symbol}]; entries != nil {
		for key := range entries.slots {
			out = append(out, int(time.Unix(0, key).Sub(t0)/time.Minute))
		}
	}
	slices.Sort(out)
	return out
}

func TestMemoryCapDropsExpiredThenOldestSeries(t *testing.T) {
	m := newSlotMemory(4)
	record := func(symbol string, expires time.Time, now time.Time, minutes ...int) {
		t.Helper()
		var add []slotRecord
		for _, i := range minutes {
			add = append(add, slotRecord{slot: minute(i), entry: rememberedSlot{expires: expires}})
		}
		m.record(Series{Symbol: symbol}, nil, add, now)
		checkMemory(t, m)
	}
	want := func(symbol string, minutes ...int) {
		t.Helper()
		if got := rememberedMinutes(m, symbol); !slices.Equal(got, minutes) {
			t.Fatalf("%s holds %v, want %v", symbol, got, minutes)
		}
	}
	later := t0.Add(time.Hour)
	record("a", later, t0, 0, 1) // the oldest series, still live
	record("b", t0.Add(time.Minute), t0, 0, 1)
	// b's entries have expired: they go, and the older live a stays.
	record("c", later, t0.Add(time.Minute), 0, 1)
	want("a", 0, 1)
	want("b")
	want("c", 0, 1)
	// Nothing is expired: a, the oldest last record, goes whole.
	record("d", later, t0, 0)
	want("a")
	want("c", 0, 1)
	want("d", 0)
	// A new record makes c newer than d, so d goes although c was first.
	record("c", later, t0, 1)
	record("e", later, t0, 0, 1)
	want("d")
	want("c", 0, 1)
	want("e", 0, 1)
	// Slots already held need no room.
	record("e", later, t0, 0, 1)
	want("c", 0, 1)
	// The last series left goes too when it alone is in the way.
	record("e", later, t0, 2, 3, 4)
	want("c")
	want("e", 2, 3, 4)
	// A batch larger than the memory keeps what fits.
	record("f", later, t0, 0, 1, 2, 3, 4, 5)
	want("e")
	want("f", 0, 1, 2, 3)
}

func TestServiceMemoryStaysUnderItsCap(t *testing.T) {
	r := newMemoryRig(t, minute(100))
	r.svc.memory.limit = 5
	for i := range 6 {
		r.ask(t, i*3, i*3+3)
		checkMemory(t, r.svc.memory)
	}
	if r.svc.memory.count == 0 {
		t.Fatal("nothing remembered")
	}
	r.askedAgain(t, 15, 18, false)
	r.askedAgain(t, 0, 3, true)
}

func TestConcurrentRequestsAndRecordings(t *testing.T) {
	fetcher := fetchFunc(func(_ context.Context, _ Series, span Range) (Fetched, error) {
		return Fetched{AsOf: minute(100), Bars: []Bar{bar(span.From, "1", "up")}, Covered: []Range{span}}, nil
	})
	svc := newService(t, Config{Store: &fakeStore{}, Now: func() time.Time { return minute(100) }}, testAdapter(fetcher))
	defer svc.Close()
	svc.memory.limit = 16
	var wg sync.WaitGroup
	for worker := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 25 {
				q := query(minute((worker+i)%20), minute((worker+i)%20+6))
				q.Symbol = []string{"X", "Y"}[i%2]
				if _, err := svc.Bars(context.Background(), q); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	svc.memory.mu.Lock()
	defer svc.memory.mu.Unlock()
	checkMemory(t, svc.memory)
}
