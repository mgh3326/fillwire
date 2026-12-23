package chartapi

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mgh3326/fillwire/internal/ratebudget"
)

var t0 = time.Date(2026, 11, 30, 3, 0, 0, 0, time.UTC)

func minute(i int) time.Time { return t0.Add(time.Duration(i) * time.Minute) }

func bar(at time.Time, close, source string) Bar {
	return Bar{Time: at, Open: close, High: close, Low: close, Close: close, Volume: "1", Value: close, Source: source, FirstReceivedAt: at.Add(70 * time.Second), Closed: true}
}

type fakeStore struct {
	mu      sync.Mutex
	read    StoredRead
	err     error
	reads   int
	written []Bar // bars a DB writer inserted; returned by later reads
}

func (f *fakeStore) Read(_ context.Context, _ Series, r Range) (StoredRead, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reads++
	if f.err != nil {
		return StoredRead{}, f.err
	}
	var out StoredRead
	for _, b := range append(append([]Bar(nil), f.read.Bars...), f.written...) {
		if r.Contains(b.Time) {
			out.Bars = append(out.Bars, b)
		}
	}
	out.NoTrade = f.read.NoTrade
	return out, nil
}

type fakeFetcher struct {
	calls   atomic.Int32
	gate    chan struct{} // when set, Fetch waits for it
	started chan struct{} // when set, closed on the first call
	once    sync.Once
	result  Fetched
	err     error
	ranges  []Range
	mu      sync.Mutex
}

func (f *fakeFetcher) Source() string { return "fake" }

func (f *fakeFetcher) Fetch(ctx context.Context, _ Series, r Range) (Fetched, error) {
	f.calls.Add(1)
	f.mu.Lock()
	f.ranges = append(f.ranges, r)
	f.mu.Unlock()
	if f.started != nil {
		f.once.Do(func() { close(f.started) })
	}
	if f.gate != nil {
		select {
		case <-f.gate:
		case <-ctx.Done():
			return Fetched{}, ctx.Err()
		}
	}
	out := Fetched{AsOf: f.result.AsOf, Covered: f.result.Covered}
	for _, b := range f.result.Bars {
		if r.Contains(b.Time) {
			out.Bars = append(out.Bars, b)
		}
	}
	return out, f.err
}

type fakeWriter struct {
	mode  WriteMode
	store *fakeStore // write mode inserts here (DO NOTHING on an existing time)
	mu    sync.Mutex
	got   []Bar
	done  chan struct{}
}

func (w *fakeWriter) Mode() WriteMode { return w.mode }

func (w *fakeWriter) Write(_ context.Context, _ Series, bars []Bar) (int, error) {
	w.mu.Lock()
	w.got = append(w.got, bars...)
	w.mu.Unlock()
	inserted := 0
	if w.mode == WriteDB && w.store != nil {
		w.store.mu.Lock()
		existing := map[int64]bool{}
		for _, b := range append(append([]Bar(nil), w.store.read.Bars...), w.store.written...) {
			existing[b.Time.UnixNano()] = true
		}
		for _, b := range bars {
			if !existing[b.Time.UnixNano()] {
				w.store.written = append(w.store.written, b)
				inserted++
			}
		}
		w.store.mu.Unlock()
	}
	if w.done != nil {
		close(w.done)
	}
	return inserted, nil
}

func (w *fakeWriter) bars() []Bar {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]Bar(nil), w.got...)
}

func testAdapter(f Fetcher) Adapter {
	return Adapter{
		Market: "crypto", Venue: "test", Interval: Interval1m,
		Schedule:     Continuous{Step: time.Minute, FinalAfterOpen: 62 * time.Second},
		Fetcher:      f,
		Symbol:       func(s string) (string, error) { return s, nil },
		OmitsNoTrade: true,
		MaxBars:      100,
	}
}

func newService(t *testing.T, cfg Config, adapters ...Adapter) *Service {
	t.Helper()
	reg, err := NewRegistry(adapters...)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Registry = reg
	svc, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return svc
}

func query(from, to time.Time) Query {
	return Query{Market: "crypto", Venue: "test", Symbol: "X", Interval: Interval1m, From: from, To: to}
}

func statuses(bars []BarStatus) []Status {
	out := make([]Status, len(bars))
	for i, b := range bars {
		out[i] = b.Status
	}
	return out
}

func wantStatuses(t *testing.T, got []BarStatus, want ...Status) {
	t.Helper()
	g := statuses(got)
	if len(g) != len(want) {
		t.Fatalf("statuses = %v, want %v", g, want)
	}
	for i := range want {
		if g[i] != want[i] {
			t.Fatalf("statuses = %v, want %v", g, want)
		}
	}
}

func TestStoredBarsAnswerWithoutFetching(t *testing.T) {
	store := &fakeStore{read: StoredRead{Bars: []Bar{bar(minute(0), "1", "db"), bar(minute(1), "2", "db"), bar(minute(2), "3", "db")}}}
	fetcher := &fakeFetcher{}
	now := minute(10)
	svc := newService(t, Config{Store: store, Now: func() time.Time { return now }}, testAdapter(fetcher))

	resp, err := svc.Bars(context.Background(), query(minute(0), minute(3)))
	if err != nil {
		t.Fatal(err)
	}
	wantStatuses(t, resp.Bars, StatusConfirmed, StatusConfirmed, StatusConfirmed)
	if resp.Fill.State != FillNone || fetcher.calls.Load() != 0 {
		t.Fatalf("fill = %+v, fetches = %d; stored bars need no fetch", resp.Fill, fetcher.calls.Load())
	}
	if !resp.Bars[1].Stored || resp.Bars[1].Bar.Close != "2" || resp.Bars[1].Bar.Source != "db" {
		t.Fatalf("bar 1 = %+v", resp.Bars[1])
	}
}

func TestStoredNoTradeRangeIsNotFetched(t *testing.T) {
	store := &fakeStore{read: StoredRead{
		Bars:    []Bar{bar(minute(0), "1", "db")},
		NoTrade: []Range{{From: minute(1), Until: minute(3)}},
	}}
	fetcher := &fakeFetcher{}
	svc := newService(t, Config{Store: store, Now: func() time.Time { return minute(10) }}, testAdapter(fetcher))
	resp, err := svc.Bars(context.Background(), query(minute(0), minute(3)))
	if err != nil {
		t.Fatal(err)
	}
	wantStatuses(t, resp.Bars, StatusConfirmed, StatusNoTrade, StatusNoTrade)
	if fetcher.calls.Load() != 0 {
		t.Fatal("a certified no-trade range was fetched")
	}
}

// The fill asks for the missing span only, writes the final missing bars, and
// labels every slot: fetched (confirmed), covered without a bar (no_trade),
// inside the settle margin (forming), and outside the coverage (not_collected).
func TestFillLabelsEverySlot(t *testing.T) {
	now := minute(9).Add(30 * time.Second)
	store := &fakeStore{read: StoredRead{Bars: []Bar{bar(minute(0), "1", "db"), bar(minute(5), "5", "db")}}}
	fetcher := &fakeFetcher{result: Fetched{
		AsOf: now,
		Bars: []Bar{
			bar(minute(3), "4", "up"),
			bar(minute(5), "6", "up"), // stored already, inside the span: the stored row wins
			bar(minute(8), "8", "up"), // final at 9:02, before now: confirmed
			bar(minute(9), "10", "up"),
		},
		Covered: []Range{{From: minute(3), Until: minute(10)}},
	}}
	writer := &fakeWriter{mode: WriteShadow}
	svc := newService(t, Config{Store: store, Writer: writer, Now: func() time.Time { return now }}, testAdapter(fetcher))

	resp, err := svc.Bars(context.Background(), query(minute(0), minute(20)))
	if err != nil {
		t.Fatal(err)
	}
	if !resp.To.Equal(minute(10)) {
		t.Fatalf("to = %s; bars that have not opened are not expected", resp.To)
	}
	wantStatuses(t, resp.Bars,
		StatusConfirmed,    // 0 stored
		StatusNotCollected, // 1 outside coverage
		StatusNotCollected, // 2 outside coverage
		StatusConfirmed,    // 3 fetched
		StatusNoTrade,      // 4 covered, no bar
		StatusConfirmed,    // 5 stored
		StatusNoTrade,      // 6
		StatusNoTrade,      // 7
		StatusConfirmed,    // 8 fetched
		StatusForming,      // 9 open
	)
	if resp.Fill.State != FillPartial || resp.Fill.Span == nil || !resp.Fill.Span.From.Equal(minute(1)) || !resp.Fill.Span.Until.Equal(minute(10)) {
		t.Fatalf("fill = %+v", resp.Fill)
	}
	if b := resp.Bars[5]; b.Bar.Close != "5" || !b.Stored {
		t.Fatalf("stored bar was replaced by the fetched one: %+v", b)
	}
	if b := resp.Bars[3]; b.Stored || b.Bar.Source != "up" {
		t.Fatalf("fetched bar = %+v", b)
	}
	if b := resp.Bars[9]; b.Bar == nil || b.Bar.Close != "10" {
		t.Fatalf("forming bar = %+v; it carries the upstream values", b)
	}
	written := writer.bars()
	if len(written) != 2 || !written[0].Time.Equal(minute(3)) || !written[1].Time.Equal(minute(8)) {
		t.Fatalf("written = %v; want the final missing bars 3 and 8 only", written)
	}
}

func TestFormingSlotWithoutUpstreamBar(t *testing.T) {
	now := minute(5).Add(10 * time.Second)
	fetcher := &fakeFetcher{result: Fetched{AsOf: now, Covered: []Range{{From: minute(4), Until: minute(6)}}}}
	svc := newService(t, Config{Store: &fakeStore{}, Now: func() time.Time { return now }}, testAdapter(fetcher))
	resp, err := svc.Bars(context.Background(), query(minute(4), time.Time{}))
	if err != nil {
		t.Fatal(err)
	}
	// minute 4 is final at 5:02, before now (5:10); minute 5 is open.
	wantStatuses(t, resp.Bars, StatusNoTrade, StatusForming)
	if resp.Bars[1].Bar != nil {
		t.Fatal("a forming slot with no upstream bar has no values")
	}
}

func TestIdenticalRequestsShareOneFill(t *testing.T) {
	now := minute(10)
	fetcher := &fakeFetcher{
		gate:    make(chan struct{}),
		started: make(chan struct{}),
		result:  Fetched{AsOf: now, Bars: []Bar{bar(minute(1), "2", "up")}, Covered: []Range{{From: minute(0), Until: minute(3)}}},
	}
	svc := newService(t, Config{Store: &fakeStore{}, Now: func() time.Time { return now }, MaxWait: 5 * time.Second}, testAdapter(fetcher))
	const n = 6
	var asked atomic.Int32
	allAsked := make(chan struct{})
	svc.onFillStart = func() {
		if asked.Add(1) == n {
			close(allAsked)
		}
	}

	var wg sync.WaitGroup
	results := make([]*Response, n)
	errs := make([]error, n)
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i], errs[i] = svc.Bars(context.Background(), query(minute(0), minute(3)))
		}()
	}
	<-fetcher.started
	<-allAsked
	// Every request has asked for the fill; give the last ones a moment to
	// join the in-flight call before it finishes.
	time.Sleep(50 * time.Millisecond)
	close(fetcher.gate)
	wg.Wait()
	if got := fetcher.calls.Load(); got != 1 {
		t.Fatalf("fetches = %d, want 1 for %d identical requests", got, n)
	}
	for i := range n {
		if errs[i] != nil {
			t.Fatal(errs[i])
		}
		wantStatuses(t, results[i].Bars, StatusNoTrade, StatusConfirmed, StatusNoTrade)
	}
}

// A fill slower than MaxWait answers with what exists and not_collected; the
// fill keeps running and writes, so the bars are there for the next request.
func TestSlowFillAnswersWithinBoundAndKeepsWriting(t *testing.T) {
	now := minute(10)
	store := &fakeStore{read: StoredRead{Bars: []Bar{bar(minute(0), "1", "db")}}}
	fetcher := &fakeFetcher{
		gate:   make(chan struct{}),
		result: Fetched{AsOf: now, Bars: []Bar{bar(minute(1), "2", "up"), bar(minute(2), "3", "up")}, Covered: []Range{{From: minute(1), Until: minute(3)}}},
	}
	writer := &fakeWriter{mode: WriteDB, store: store, done: make(chan struct{})}
	svc := newService(t, Config{Store: store, Writer: writer, Now: func() time.Time { return now }, MaxWait: 100 * time.Millisecond, FillTimeout: 5 * time.Second}, testAdapter(fetcher))

	start := time.Now()
	resp, err := svc.Bars(context.Background(), query(minute(0), minute(3)))
	if err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("request took %s; MaxWait is 100ms", elapsed)
	}
	if resp.Fill.State != FillTimeout {
		t.Fatalf("fill state = %s, want timeout", resp.Fill.State)
	}
	wantStatuses(t, resp.Bars, StatusConfirmed, StatusNotCollected, StatusNotCollected)

	close(fetcher.gate)
	select {
	case <-writer.done:
	case <-time.After(5 * time.Second):
		t.Fatal("the fill did not finish writing after the request stopped waiting")
	}
	resp, err = svc.Bars(context.Background(), query(minute(0), minute(3)))
	if err != nil {
		t.Fatal(err)
	}
	wantStatuses(t, resp.Bars, StatusConfirmed, StatusConfirmed, StatusConfirmed)
	if resp.Fill.State != FillNone || !resp.Bars[2].Stored {
		t.Fatalf("second request: fill %+v, bar %+v", resp.Fill, resp.Bars[2])
	}
}

func TestRateLimitedFill(t *testing.T) {
	fetcher := &fakeFetcher{err: &ratebudget.Refusal{Code: ratebudget.CodeRateLimited, RetryAfter: time.Minute}, result: Fetched{AsOf: minute(10)}}
	svc := newService(t, Config{Store: &fakeStore{}, Now: func() time.Time { return minute(10) }}, testAdapter(fetcher))
	resp, err := svc.Bars(context.Background(), query(minute(0), minute(2)))
	if err != nil {
		t.Fatal(err)
	}
	if resp.Fill.State != FillRateLimited {
		t.Fatalf("fill = %+v", resp.Fill)
	}
	wantStatuses(t, resp.Bars, StatusNotCollected, StatusNotCollected)
}

func TestUpstreamErrorKeepsPartialBars(t *testing.T) {
	now := minute(10)
	fetcher := &fakeFetcher{
		err:    errors.New("upbit: HTTP 500"),
		result: Fetched{AsOf: now, Bars: []Bar{bar(minute(2), "3", "up")}, Covered: []Range{{From: minute(2), Until: minute(3)}}},
	}
	writer := &fakeWriter{mode: WriteShadow}
	svc := newService(t, Config{Store: &fakeStore{}, Writer: writer, Now: func() time.Time { return now }}, testAdapter(fetcher))
	resp, err := svc.Bars(context.Background(), query(minute(0), minute(3)))
	if err != nil {
		t.Fatal(err)
	}
	if resp.Fill.State != FillError || resp.Fill.Error == "" {
		t.Fatalf("fill = %+v", resp.Fill)
	}
	wantStatuses(t, resp.Bars, StatusNotCollected, StatusNotCollected, StatusConfirmed)
	if len(writer.bars()) != 1 {
		t.Fatal("the bars read before the error were not written")
	}
}

func TestFillsOverTheCapAreBusy(t *testing.T) {
	now := minute(10)
	slow := &fakeFetcher{gate: make(chan struct{}), started: make(chan struct{}), result: Fetched{AsOf: now}}
	other := testAdapter(&fakeFetcher{result: Fetched{AsOf: now}})
	other.Venue = "other"
	svc := newService(t, Config{Store: &fakeStore{}, Now: func() time.Time { return now }, MaxConcurrentFills: 1, MaxWait: 2 * time.Second}, testAdapter(slow), other)

	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = svc.Bars(context.Background(), query(minute(0), minute(1)))
	}()
	<-slow.started
	q := query(minute(0), minute(1))
	q.Venue = "other"
	resp, err := svc.Bars(context.Background(), q)
	if err != nil {
		t.Fatal(err)
	}
	if resp.Fill.State != FillBusy {
		t.Fatalf("fill = %+v, want busy while the only fill slot is taken", resp.Fill)
	}
	close(slow.gate)
	<-done
}

// In write mode the answer comes from the database after the insert, so a bar
// another writer stored first (ON CONFLICT DO NOTHING kept it) is what the
// caller sees.
func TestWriteModeAnswersFromStore(t *testing.T) {
	now := minute(10)
	store := &fakeStore{}
	fetcher := &fakeFetcher{result: Fetched{AsOf: now, Bars: []Bar{bar(minute(0), "1", "up"), bar(minute(1), "2", "up")}, Covered: []Range{{From: minute(0), Until: minute(2)}}}}
	writer := &fakeWriter{mode: WriteDB, store: store}
	// Another writer lands minute 1 between our read and our insert.
	store.written = nil
	racing := &racingStore{fakeStore: store, inject: bar(minute(1), "2.5", "ws")}
	svc := newService(t, Config{Store: racing, Writer: writer, Now: func() time.Time { return now }}, testAdapter(fetcher))
	resp, err := svc.Bars(context.Background(), query(minute(0), minute(2)))
	if err != nil {
		t.Fatal(err)
	}
	wantStatuses(t, resp.Bars, StatusConfirmed, StatusConfirmed)
	if resp.Fill.Inserted != 1 {
		t.Fatalf("inserted = %d, want 1 (minute 1 was taken)", resp.Fill.Inserted)
	}
	if b := resp.Bars[1]; !b.Stored || b.Bar.Source != "ws" || b.Bar.Close != "2.5" {
		t.Fatalf("minute 1 = %+v; want the stored row of the other writer", b)
	}
	if b := resp.Bars[0]; !b.Stored || b.Bar.Source != "up" {
		t.Fatalf("minute 0 = %+v; want our inserted row", b)
	}
}

// racingStore inserts a row from another writer after the first read.
type racingStore struct {
	*fakeStore
	inject Bar
	once   sync.Once
}

func (r *racingStore) Read(ctx context.Context, s Series, rg Range) (StoredRead, error) {
	out, err := r.fakeStore.Read(ctx, s, rg)
	r.once.Do(func() {
		r.fakeStore.mu.Lock()
		r.fakeStore.written = append(r.fakeStore.written, r.inject)
		r.fakeStore.mu.Unlock()
	})
	return out, err
}

func TestRequestValidation(t *testing.T) {
	svc := newService(t, Config{Store: &fakeStore{}, Now: func() time.Time { return minute(500) }}, testAdapter(&fakeFetcher{}))
	ctx := context.Background()
	if _, err := svc.Bars(ctx, Query{Market: "crypto", Venue: "nope", Symbol: "X", Interval: Interval1m, From: minute(0)}); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("unknown venue: %v", err)
	}
	if _, err := svc.Bars(ctx, query(minute(0), minute(200))); !errors.Is(err, ErrInvalid) {
		t.Fatalf("200 bars over a 100 cap: %v", err)
	}
	if _, err := svc.Bars(ctx, query(minute(5), minute(5))); !errors.Is(err, ErrInvalid) {
		t.Fatalf("empty range: %v", err)
	}
	if _, err := svc.Bars(ctx, query(time.Time{}, minute(5))); !errors.Is(err, ErrInvalid) {
		t.Fatalf("missing from: %v", err)
	}
	resp, err := svc.Bars(ctx, query(minute(600), minute(700)))
	if err != nil || len(resp.Bars) != 0 {
		t.Fatalf("a range in the future: %v, %d bars", err, len(resp.Bars))
	}
}

func TestStoreErrorIsUnavailable(t *testing.T) {
	svc := newService(t, Config{Store: &fakeStore{err: errors.New("connection refused")}, Now: func() time.Time { return minute(10) }}, testAdapter(&fakeFetcher{}))
	if _, err := svc.Bars(context.Background(), query(minute(0), minute(2))); !errors.Is(err, ErrStore) {
		t.Fatalf("err = %v, want ErrStore", err)
	}
}

func TestContinuousSlots(t *testing.T) {
	day := Continuous{Step: 24 * time.Hour, FinalAfterOpen: 24 * time.Hour}
	from := time.Date(2026, 11, 27, 9, 0, 0, 0, time.UTC)
	slots, ok := day.Slots(Range{From: from, Until: from.Add(72 * time.Hour)}, 10)
	if !ok || len(slots) != 3 || !slots[0].Equal(time.Date(2026, 11, 28, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("day slots = %v %v; the first opens at the next 00:00 UTC", slots, ok)
	}
	if _, ok := day.Slots(Range{From: from, Until: from.Add(72 * time.Hour)}, 2); ok {
		t.Fatal("3 slots over a cap of 2 must refuse")
	}
	m := Continuous{Step: time.Minute, FinalAfterOpen: 62 * time.Second}
	if got := m.Next(minute(3).Add(59 * time.Second)); !got.Equal(minute(4)) {
		t.Fatalf("next = %s", got)
	}
	if got := m.FinalAt(minute(3)); !got.Equal(minute(4).Add(2 * time.Second)) {
		t.Fatalf("final at = %s", got)
	}
}

func TestCoversRange(t *testing.T) {
	want := Range{From: minute(0), Until: minute(10)}
	if !coversRange([]Range{{minute(5), minute(10)}, {minute(0), minute(5)}}, want) {
		t.Fatal("two adjacent ranges cover the span")
	}
	if coversRange([]Range{{minute(0), minute(4)}, {minute(5), minute(10)}}, want) {
		t.Fatal("a hole at minute 4 is not covered")
	}
}

// A series the Writes filter excludes stays dry in write mode: nothing is
// written and the response says dry.
func TestWritesFilterKeepsASeriesDry(t *testing.T) {
	now := minute(10)
	store := &fakeStore{}
	fetcher := &fakeFetcher{result: Fetched{AsOf: now, Bars: []Bar{bar(minute(0), "1", "up")}, Covered: []Range{{From: minute(0), Until: minute(1)}}}}
	writer := &fakeWriter{mode: WriteDB, store: store}
	svc := newService(t, Config{Store: store, Writer: writer, Writes: func(s Series) bool { return s.Interval != Interval1m }, Now: func() time.Time { return now }}, testAdapter(fetcher))
	resp, err := svc.Bars(context.Background(), query(minute(0), minute(1)))
	if err != nil {
		t.Fatal(err)
	}
	if len(writer.bars()) != 0 || resp.WriteMode != WriteDry || resp.Fill.Inserted != 0 {
		t.Fatalf("written %v, mode %s; a filtered series is dry", writer.bars(), resp.WriteMode)
	}
	if resp.Bars[0].Status != StatusConfirmed || resp.Bars[0].Stored {
		t.Fatalf("bar = %+v", resp.Bars[0])
	}
}

// waitingFetcher spends one budget token per call through a real limiter.
type waitingFetcher struct {
	budget *Budget
	key    ratebudget.Key
}

func (f *waitingFetcher) Source() string { return "budgeted" }
func (f *waitingFetcher) Fetch(ctx context.Context, _ Series, r Range) (Fetched, error) {
	if err := f.budget.Wait(ctx, f.key); err != nil {
		return Fetched{AsOf: minute(10)}, err
	}
	return Fetched{AsOf: minute(10), Covered: []Range{r}}, nil
}

// A cooldown longer than the response bound but inside the fill deadline is
// reported as rate_limited at once, not slept through into a timeout.
func TestCooldownPastTheResponseBoundIsRateLimited(t *testing.T) {
	limiter, err := ratebudget.New(ratebudget.Config{ResearchShare: 1, Providers: []ratebudget.Provider{{
		Name: "p", AccountRef: "a", Limit: ratebudget.Limit{Rate: 0.1, Burst: 1},
		Endpoints: []ratebudget.Endpoint{{Name: "e|/x", Limit: ratebudget.Limit{Rate: 0.1, Burst: 1}}},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	key := ratebudget.Key{Provider: "p", AccountRef: "a", Endpoint: "e|/x"}
	if err := limiter.Acquire(key); err != nil { // the only token; the next is 10s away
		t.Fatal(err)
	}
	fetcher := &waitingFetcher{budget: &Budget{Limiter: limiter}, key: key}
	svc := newService(t, Config{Store: &fakeStore{}, Now: func() time.Time { return minute(10) }, MaxWait: 300 * time.Millisecond, FillTimeout: 30 * time.Second}, testAdapter(fetcher))
	start := time.Now()
	resp, err := svc.Bars(context.Background(), query(minute(0), minute(2)))
	if err != nil {
		t.Fatal(err)
	}
	if resp.Fill.State != FillRateLimited || time.Since(start) > 250*time.Millisecond {
		t.Fatalf("fill = %+v after %s; want rate_limited without waiting", resp.Fill, time.Since(start))
	}
}

type upstreamLimit struct{}

func (upstreamLimit) Error() string     { return "upstream HTTP 429" }
func (upstreamLimit) RateLimited() bool { return true }

func TestUpstreamRateLimitAnswerIsRateLimited(t *testing.T) {
	fetcher := &fakeFetcher{err: fmt.Errorf("page: %w", upstreamLimit{}), result: Fetched{AsOf: minute(10)}}
	svc := newService(t, Config{Store: &fakeStore{}, Now: func() time.Time { return minute(10) }}, testAdapter(fetcher))
	resp, err := svc.Bars(context.Background(), query(minute(0), minute(2)))
	if err != nil {
		t.Fatal(err)
	}
	if resp.Fill.State != FillRateLimited {
		t.Fatalf("fill = %+v", resp.Fill)
	}
}

type recordingWriter struct {
	fakeWriter
	attempts []time.Time
}

func (w *recordingWriter) RecordAttempt(_ context.Context, _ Series, slots []time.Time) error {
	w.attempts = append(w.attempts, slots...)
	return nil
}

// The attempt record holds the final missing slots the upstream answered for
// certain: bars and covered no-trade slots, not stored, uncovered or forming
// ones.
func TestFillRecordsAttemptedSlots(t *testing.T) {
	now := minute(5).Add(30 * time.Second)
	store := &fakeStore{read: StoredRead{Bars: []Bar{bar(minute(2), "2", "db")}}}
	fetcher := &fakeFetcher{result: Fetched{
		AsOf:    now,
		Bars:    []Bar{bar(minute(1), "1", "up"), bar(minute(5), "5", "up")},
		Covered: []Range{{From: minute(1), Until: minute(6)}},
	}}
	w := &recordingWriter{fakeWriter: fakeWriter{mode: WriteShadow}}
	svc := newService(t, Config{Store: store, Writer: w, Now: func() time.Time { return now }}, testAdapter(fetcher))
	if _, err := svc.Bars(context.Background(), query(minute(0), minute(6))); err != nil {
		t.Fatal(err)
	}
	want := []time.Time{minute(1), minute(3), minute(4)} // 0 uncovered, 2 stored, 5 forming
	if len(w.attempts) != len(want) {
		t.Fatalf("attempts = %v, want %v", w.attempts, want)
	}
	for i := range want {
		if !w.attempts[i].Equal(want[i]) {
			t.Fatalf("attempts = %v, want %v", w.attempts, want)
		}
	}
}

func TestUSMinuteWaitKeepsNormalFillCapacityAndCachedBars(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		us := &fakeFetcher{started: make(chan struct{}), gate: make(chan struct{})}
		crypto := &fakeFetcher{result: Fetched{AsOf: minute(10), Covered: []Range{{From: minute(0), Until: minute(2)}}}}
		equity := testAdapter(us)
		equity.Market, equity.Venue = "us", "NASD"
		registry, err := NewRegistry(equity, testAdapter(crypto))
		if err != nil {
			t.Fatal(err)
		}
		store := &fakeStore{read: StoredRead{Bars: []Bar{bar(minute(0), "1", "stored")}}}
		service, err := New(Config{Registry: registry, Store: store, Now: func() time.Time { return minute(10) },
			MaxConcurrentFills: 1, MaxWait: 20 * time.Millisecond, FillTimeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		query := Query{Market: "us", Venue: "NASD", Symbol: "AAPL", Interval: Interval1m, From: minute(0), To: minute(2)}
		start := time.Now()
		response, err := service.Bars(t.Context(), query)
		if err != nil || response.Fill.State != FillTimeout || !response.Bars[0].Stored || time.Since(start) != 20*time.Millisecond {
			t.Fatalf("US response=%+v error=%v elapsed=%s", response, err, time.Since(start))
		}
		<-us.started
		query.Market, query.Venue, query.Symbol = "crypto", "test", "BTC"
		response, err = service.Bars(t.Context(), query)
		close(us.gate)
		if err != nil || response.Fill.State != FillOK || crypto.calls.Load() != 1 {
			t.Fatalf("normal fill response=%+v error=%v calls=%d", response, err, crypto.calls.Load())
		}
	})
}

// fill=none answers the stored bars, labels the gap not_collected and reports
// skipped: no fetch, no write, and no fill job left active or queued.
func TestNoFillAnswersStoredBarsWithoutFilling(t *testing.T) {
	store := &fakeStore{read: StoredRead{Bars: []Bar{bar(minute(0), "1", "db"), bar(minute(2), "3", "db")}}}
	fetcher := &fakeFetcher{result: Fetched{AsOf: minute(10), Bars: []Bar{bar(minute(1), "2", "up")}, Covered: []Range{{From: minute(0), Until: minute(3)}}}}
	writer := &fakeWriter{mode: WriteDB, store: store}
	svc := newService(t, Config{Store: store, Writer: writer, Now: func() time.Time { return minute(10) }}, testAdapter(fetcher))

	q := query(minute(0), minute(3))
	q.NoFill = true
	resp, err := svc.Bars(context.Background(), q)
	if err != nil {
		t.Fatal(err)
	}
	wantStatuses(t, resp.Bars, StatusConfirmed, StatusNotCollected, StatusConfirmed)
	if resp.Fill.State != FillSkipped || resp.Fill.Span != nil || resp.Fill.Source != "" || resp.Fill.Continuing {
		t.Fatalf("fill = %+v, want bare skipped", resp.Fill)
	}
	if n := fetcher.calls.Load(); n != 0 {
		t.Fatalf("fetches = %d, want 0", n)
	}
	if n := len(writer.bars()); n != 0 {
		t.Fatalf("writes = %d, want 0", n)
	}
	svc.fillMu.Lock()
	active := len(svc.foreground) + len(svc.queue)
	background := svc.background != nil
	svc.fillMu.Unlock()
	if active != 0 || background {
		t.Fatalf("fill jobs left: foreground+queued %d, background %v", active, background)
	}
}

// With nothing missing, fill=none is the same answer as before: state none.
func TestNoFillWithNothingMissingIsNone(t *testing.T) {
	store := &fakeStore{read: StoredRead{Bars: []Bar{bar(minute(0), "1", "db"), bar(minute(1), "2", "db")}}}
	svc := newService(t, Config{Store: store, Now: func() time.Time { return minute(10) }}, testAdapter(&fakeFetcher{}))
	q := query(minute(0), minute(2))
	q.NoFill = true
	resp, err := svc.Bars(context.Background(), q)
	if err != nil {
		t.Fatal(err)
	}
	if resp.Fill.State != FillNone {
		t.Fatalf("fill state = %s, want none", resp.Fill.State)
	}
}

// A fill=none request does not wait for a fill of the same span that another
// request started and that is still blocked upstream.
func TestNoFillDoesNotWaitForBlockedFill(t *testing.T) {
	fetcher := &fakeFetcher{gate: make(chan struct{}), started: make(chan struct{})}
	svc := newService(t, Config{Store: &fakeStore{}, MaxWait: 2 * time.Second, Now: func() time.Time { return minute(10) }}, testAdapter(fetcher))
	done := make(chan struct{})
	go func() {
		defer close(done)
		if _, err := svc.Bars(context.Background(), query(minute(0), minute(3))); err != nil {
			t.Error(err)
		}
	}()
	<-fetcher.started

	q := query(minute(0), minute(3))
	q.NoFill = true
	start := time.Now()
	resp, err := svc.Bars(context.Background(), q)
	if err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("fill=none took %s; it must not wait for the blocked fill", elapsed)
	}
	if resp.Fill.State != FillSkipped {
		t.Fatalf("fill state = %s, want skipped", resp.Fill.State)
	}
	if n := fetcher.calls.Load(); n != 1 {
		t.Fatalf("fetches = %d, want only the first request's 1", n)
	}
	close(fetcher.gate)
	<-done
}
