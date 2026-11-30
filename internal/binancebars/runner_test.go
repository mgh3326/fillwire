package binancebars

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// memSink records written bars; fail makes the next n writes fail.
type memSink struct {
	mu   sync.Mutex
	bars []Bar
	fail int
}

func (s *memSink) Write(_ context.Context, bars []Bar) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail > 0 {
		s.fail--
		return 0, errors.New("db down")
	}
	s.bars = append(s.bars, bars...)
	return len(bars), nil
}

func (s *memSink) snapshot() []Bar {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Bar(nil), s.bars...)
}

func keysOf(bars []Bar) map[Key]int {
	out := map[Key]int{}
	for _, b := range bars {
		out[b.Key()]++
	}
	return out
}

func TestRunOnceFillsFromTheNewestStoredBarAndKeepsVenuesApart(t *testing.T) {
	now := time.Date(2026, 11, 30, 4, 0, 30, 0, time.UTC)
	spotSrv, usdmSrv := &klineServer{}, &klineServer{}
	sink := &memSink{}
	stored := now.Add(-10 * time.Minute).Truncate(time.Minute) // 03:50
	r, err := NewRunner(Config{
		Symbols: map[Venue][]string{Spot: {"BTCUSDT"}, USDM: {"BTCUSDT"}},
		Sink:    sink,
		REST:    map[Venue]*RESTClient{Spot: newTestREST(t, Spot, spotSrv, fixedClock(now)), USDM: newTestREST(t, USDM, usdmSrv, fixedClock(now))},
		Stored: func(_ context.Context, v Venue, _ string, from, _ time.Time) ([]time.Time, error) {
			if v != Spot {
				return nil, nil // futures has no stored row yet
			}
			var out []time.Time // spot has every minute up to 03:50
			for m := from; !m.After(stored); m = m.Add(time.Minute) {
				out = append(out, m)
			}
			return out, nil
		},
		Backfill: 30 * time.Minute,
		Now:      fixedClock(now),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.RunOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	// Newest REST-closed open at 04:00:30 is 03:59 (03:59 + 62 s <= now).
	var spot, usdm int
	for _, b := range sink.snapshot() {
		switch b.Venue {
		case Spot:
			spot++
			if b.OpenTime.Before(stored.Add(time.Minute)) || b.Source != "binance_rest_1m" {
				t.Fatalf("spot bar %s %s", b.OpenTime, b.Source)
			}
		case USDM:
			usdm++
			if b.Source != "binance_usdm_rest_1m" {
				t.Fatalf("futures source %s", b.Source)
			}
		}
	}
	if spot != 9 || usdm != 30 { // 03:51..03:59 and 03:30..03:59
		t.Fatalf("spot %d usdm %d", spot, usdm)
	}
	if spotSrv.paths[0] != "/api/v3/klines" || usdmSrv.paths[0] != "/fapi/v1/klines" {
		t.Fatalf("paths %v %v", spotSrv.paths, usdmSrv.paths)
	}
}

func TestRunnerRefillsAfterAFailedWriteAndSkipsEmptyMinutes(t *testing.T) {
	now := time.Date(2026, 11, 30, 4, 0, 30, 0, time.UTC)
	clock := now
	var mu sync.Mutex
	nowFn := func() time.Time { mu.Lock(); defer mu.Unlock(); return clock }
	missing := now.Add(-5 * time.Minute).Truncate(time.Minute)
	srv := &klineServer{missing: map[int64]bool{missing.UnixMilli(): true}}
	sink := &memSink{fail: onceAttempts} // every -once pass fails to write
	r, err := NewRunner(Config{
		Symbols: map[Venue][]string{Spot: {"ETHUSDT"}}, Sink: sink,
		REST:     map[Venue]*RESTClient{Spot: newTestREST(t, Spot, srv, nowFn)},
		Backfill: 10 * time.Minute, Now: nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.RunOnce(t.Context()); !errors.Is(err, ErrIncompleteFill) ||
		!strings.Contains(err.Error(), "spot ETHUSDT 2026-11-30T03:50:00Z..2026-11-30T03:54:00Z; spot ETHUSDT 2026-11-30T03:56:00Z..2026-11-30T03:59:00Z") {
		// 03:55 is confirmed empty, so it splits the unresolved ranges.
		t.Fatalf("failed writes not reported with their range: %v", err)
	}
	// The failed batch was not marked written; the next fill reads it again.
	bars, err := r.fill(t.Context(), Spot, 0)
	if err != nil || len(bars) != 9 { // 03:50..03:59 less the empty 03:55
		t.Fatalf("refill %d %v", len(bars), err)
	}
	if err := r.write(t.Context(), bars); err != nil {
		t.Fatal(err)
	}
	// Writing the same bars again is a no-op, and the frontier has moved
	// past the minute REST had no kline for.
	if err := r.write(t.Context(), bars); err != nil || len(sink.snapshot()) != 9 || r.Stats().Duplicates != 9 {
		t.Fatalf("dedup: %d rows, %+v", len(sink.snapshot()), r.Stats())
	}
	r.mu.Lock()
	f := r.advance(series{Spot, "ETHUSDT"})
	r.mu.Unlock()
	if !f.Equal(now.Add(-62 * time.Second).Truncate(time.Minute).Add(time.Minute)) {
		t.Fatalf("frontier %s", f)
	}
	if keysOf(sink.snapshot())[Key{Spot, "ETHUSDT", missing}] != 0 {
		t.Fatal("empty minute written")
	}
}

// chanSocket replays frames and then blocks until its context ends.
type chanSocket struct{ frames [][]byte }

func (s *chanSocket) Read(ctx context.Context) (websocket.MessageType, []byte, error) {
	if len(s.frames) > 0 {
		f := s.frames[0]
		s.frames = s.frames[1:]
		return websocket.MessageText, f, nil
	}
	<-ctx.Done()
	return 0, nil, ctx.Err()
}

func (s *chanSocket) CloseNow() error { return nil }

func TestRunStreamsRecordedFramesOnceAndFillsOnConnect(t *testing.T) {
	spotFrames := fixtureLines(t, "ws_spot_kline.jsonl")
	usdmFrames := fixtureLines(t, "ws_usdm_kline.jsonl")
	// Clock just after the recorded spot close; REST covers the hour before.
	now := time.UnixMilli(1796012340500).UTC()
	sink := &memSink{}
	var dialMu sync.Mutex
	dialed := map[string]int{}
	r, err := NewRunner(Config{
		Symbols: map[Venue][]string{Spot: {"BTCUSDT", "ETHUSDT"}, USDM: {"BTCUSDT", "ETHUSDT"}},
		Sink:    sink,
		REST: map[Venue]*RESTClient{
			Spot: newTestREST(t, Spot, &klineServer{}, fixedClock(now)),
			USDM: newTestREST(t, USDM, &klineServer{}, fixedClock(now)),
		},
		Dial: func(_ context.Context, url string) (Socket, error) {
			dialMu.Lock()
			defer dialMu.Unlock()
			dialed[url]++
			if url == USDM.StreamURL([]string{"BTCUSDT", "ETHUSDT"}) {
				return &chanSocket{frames: usdmFrames}, nil
			}
			// Replay a duplicate closed frame and an unrelated frame too.
			frames := append(append([][]byte{}, spotFrames...), spotFrames[len(spotFrames)-1], []byte(`{"stream":"x"}`))
			return &chanSocket{frames: frames}, nil
		},
		Backfill: 5 * time.Minute, Sweep: time.Hour, Now: fixedClock(now),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error)
	go func() { done <- r.Run(ctx) }()
	// 2 spot + 2 futures stream bars, plus REST fill of the minutes before
	// (spot 04:13..04:16 is filled for both symbols on each venue).
	deadline := time.After(5 * time.Second)
	for {
		s := r.Stats()
		if s.WSBars >= 4 && s.RESTBars >= 8 && s.Malformed >= 1 {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("stats %+v", r.Stats())
		case <-time.After(5 * time.Millisecond):
		}
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	for k, n := range keysOf(sink.snapshot()) {
		if n != 1 {
			t.Fatalf("%+v written %d times", k, n)
		}
	}
	got := keysOf(sink.snapshot())
	for _, v := range Venues {
		for _, s := range []string{"BTCUSDT", "ETHUSDT"} {
			if got[Key{v, s, time.UnixMilli(1796012280000).UTC()}] != 1 && v == Spot {
				t.Fatalf("spot %s stream bar missing", s)
			}
			if got[Key{v, s, time.UnixMilli(1796012580000).UTC()}] != 1 && v == USDM {
				t.Fatalf("futures %s stream bar missing", s)
			}
		}
	}
	if len(dialed) != 2 {
		t.Fatalf("dialed %v", dialed)
	}
}

// A restart must repair a hole behind the newest stored minute: the 12:00
// write failed, 12:01 committed, then the process restarted.
func TestRestartFillsAHoleBehindTheNewestStoredMinute(t *testing.T) {
	now := time.Date(2026, 11, 30, 12, 5, 30, 0, time.UTC)
	hole := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	sink := &memSink{}
	r, err := NewRunner(Config{
		Symbols: map[Venue][]string{Spot: {"BTCUSDT"}}, Sink: sink,
		REST: map[Venue]*RESTClient{Spot: newTestREST(t, Spot, &klineServer{}, fixedClock(now))},
		Stored: func(_ context.Context, _ Venue, _ string, from, to time.Time) ([]time.Time, error) {
			var out []time.Time
			for m := from; m.Before(to); m = m.Add(time.Minute) {
				if !m.Equal(hole) {
					out = append(out, m)
				}
			}
			return out, nil
		},
		Backfill: 10 * time.Minute, Now: fixedClock(now),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.RunOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	got := sink.snapshot()
	if len(got) != 1 || !got[0].OpenTime.Equal(hole) {
		t.Fatalf("written %d bars, first %v; want only the 12:00 hole", len(got), got)
	}
}

// After an outage longer than -backfill, a fill starts at the moving floor,
// not at the pre-outage frontier.
func TestFillHonoursTheBackfillFloorAfterAnOutage(t *testing.T) {
	var mu sync.Mutex
	clock := time.Date(2026, 11, 30, 4, 0, 30, 0, time.UTC)
	now := func() time.Time { mu.Lock(); defer mu.Unlock(); return clock }
	sink := &memSink{}
	r, err := NewRunner(Config{
		Symbols: map[Venue][]string{USDM: {"BTCUSDT"}}, Sink: sink,
		REST:     map[Venue]*RESTClient{USDM: newTestREST(t, USDM, &klineServer{}, now)},
		Backfill: time.Hour, Now: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.init(t.Context()); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	clock = clock.Add(6 * time.Hour) // nothing filled for six hours
	mu.Unlock()
	bars, err := r.fill(t.Context(), USDM, 0)
	if err != nil || len(bars) != 60 || !bars[0].OpenTime.Equal(now().Add(-time.Hour).Truncate(time.Minute)) {
		t.Fatalf("%d bars from %v err %v; want the last hour only", len(bars), bars[0].OpenTime, err)
	}
}

// -once covers the whole window even past one Klines call's page cap.
func TestRunOnceCoversTheWindowPastThePageCap(t *testing.T) {
	now := time.Date(2026, 11, 30, 4, 0, 30, 0, time.UTC)
	sink := &memSink{}
	r, err := NewRunner(Config{
		Symbols: map[Venue][]string{Spot: {"BTCUSDT"}}, Sink: sink,
		REST:     map[Venue]*RESTClient{Spot: newTestREST(t, Spot, &klineServer{}, fixedClock(now))},
		Backfill: 168 * time.Hour, Now: fixedClock(now),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.RunOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	got := sink.snapshot()
	if len(got) != 168*60 || !got[len(got)-1].OpenTime.Equal(time.Date(2026, 11, 30, 3, 59, 0, 0, time.UTC)) {
		t.Fatalf("%d bars, last %v", len(got), got[len(got)-1].OpenTime)
	}
}

type fatalSink struct{}

func (fatalSink) Write(context.Context, []Bar) (int, error) {
	return 0, ErrSinkFatal
}

func TestRunStopsOnAFatalSink(t *testing.T) {
	now := time.UnixMilli(1796012340500).UTC()
	r, err := NewRunner(Config{
		Symbols: map[Venue][]string{Spot: {"BTCUSDT", "ETHUSDT"}}, Sink: fatalSink{},
		REST: map[Venue]*RESTClient{Spot: newTestREST(t, Spot, &klineServer{}, fixedClock(now))},
		Dial: func(context.Context, string) (Socket, error) {
			return &chanSocket{frames: fixtureLines(t, "ws_spot_kline.jsonl")}, nil
		},
		Sweep: time.Hour, Now: fixedClock(now),
	})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- r.Run(t.Context()) }()
	select {
	case err := <-done:
		if !errors.Is(err, ErrSinkFatal) {
			t.Fatalf("err %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run kept going after a fatal sink error")
	}
}

// A malformed REST row is not an empty minute: the frontier stops there and
// the next sweep asks again, while later valid minutes are still written.
func TestMalformedRESTMinuteIsRetriedNotMarkedEmpty(t *testing.T) {
	now := time.Date(2026, 11, 30, 12, 5, 30, 0, time.UTC)
	bad := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	srv := &klineServer{invalid: map[int64]bool{bad.UnixMilli(): true}}
	sink := &memSink{}
	r, err := NewRunner(Config{
		Symbols: map[Venue][]string{Spot: {"BTCUSDT"}}, Sink: sink,
		REST:     map[Venue]*RESTClient{Spot: newTestREST(t, Spot, srv, fixedClock(now))},
		Backfill: 5*time.Minute + 30*time.Second, Now: fixedClock(now),
	})
	if err != nil {
		t.Fatal(err)
	}
	// -once retries the malformed minute, then reports it instead of nil.
	if err := r.RunOnce(t.Context()); !errors.Is(err, ErrIncompleteFill) {
		t.Fatalf("RunOnce err %v, want ErrIncompleteFill", err)
	}
	if n := len(sink.snapshot()); n != 4 { // 12:01..12:04
		t.Fatalf("first pass wrote %d", n)
	}
	srv.mu.Lock()
	srv.invalid = nil // Binance now serves a valid 12:00 row
	srv.mu.Unlock()
	bars, err := r.fill(t.Context(), Spot, 0)
	if err != nil || len(bars) == 0 || !bars[0].OpenTime.Equal(bad) {
		t.Fatalf("retry read %d bars from %v, err %v; want 12:00 again", len(bars), bars, err)
	}
}

// A shutdown drain that hits a fatal sink is reported, not swallowed.
func TestDrainReportsAFatalSink(t *testing.T) {
	spot, _ := recordedBars(t)
	r, err := NewRunner(Config{
		Symbols: map[Venue][]string{Spot: {"BTCUSDT"}}, Sink: fatalSink{},
		REST: map[Venue]*RESTClient{Spot: newTestREST(t, Spot, &klineServer{}, time.Now)},
	})
	if err != nil {
		t.Fatal(err)
	}
	ch := make(chan Bar, 2)
	ch <- spot[0]
	if err := r.drain(nil, ch); !errors.Is(err, ErrSinkFatal) {
		t.Fatalf("drain err %v", err)
	}
}

// A minute REST once answered without a row, and later returns as a
// malformed row, loses its stale "empty" mark so it is asked for again.
func TestRetriedMinuteClearsAStaleEmptyMark(t *testing.T) {
	now := time.Date(2026, 11, 30, 12, 5, 30, 0, time.UTC)
	m := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	srv := &klineServer{invalid: map[int64]bool{m.UnixMilli(): true}}
	r, err := NewRunner(Config{
		Symbols: map[Venue][]string{Spot: {"BTCUSDT"}}, Sink: &memSink{},
		// The window starts at 11:59, still unresolved, as in the finding.
		REST:     map[Venue]*RESTClient{Spot: newTestREST(t, Spot, srv, fixedClock(now))},
		Backfill: 6*time.Minute + 30*time.Second, Now: fixedClock(now),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.init(t.Context()); err != nil {
		t.Fatal(err)
	}
	r.state[Key{Spot, "BTCUSDT", m}] = stateEmpty // an earlier sweep saw no row
	if _, err := r.fill(t.Context(), Spot, 0); !errors.Is(err, ErrIncompleteFill) {
		t.Fatalf("fill err %v", err)
	}
	if st := r.state[Key{Spot, "BTCUSDT", m}]; st != 0 {
		t.Fatalf("12:00 state %d, want cleared for retry", st)
	}
}

// Any final-drain write error is returned, not only a fatal shadow sink.
func TestDrainReportsAnyWriteError(t *testing.T) {
	spot, _ := recordedBars(t)
	r, err := NewRunner(Config{
		Symbols: map[Venue][]string{Spot: {"BTCUSDT"}}, Sink: &memSink{fail: 1},
		REST: map[Venue]*RESTClient{Spot: newTestREST(t, Spot, &klineServer{}, time.Now)},
	})
	if err != nil {
		t.Fatal(err)
	}
	ch := make(chan Bar, 1)
	ch <- spot[0]
	if err := r.drain(nil, ch); err == nil {
		t.Fatal("drain swallowed a database write error")
	}
}

// A transient write failure is recovered within -once's pinned window.
func TestRunOnceRecoversATransientWriteFailure(t *testing.T) {
	now := time.Date(2026, 11, 30, 4, 0, 30, 0, time.UTC)
	sink := &memSink{fail: 1}
	r, err := NewRunner(Config{
		Symbols: map[Venue][]string{Spot: {"ETHUSDT"}}, Sink: sink,
		REST:     map[Venue]*RESTClient{Spot: newTestREST(t, Spot, &klineServer{}, fixedClock(now))},
		Backfill: 10 * time.Minute, Now: fixedClock(now),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.RunOnce(t.Context()); err != nil || len(sink.snapshot()) != 10 {
		t.Fatalf("err %v rows %d", err, len(sink.snapshot()))
	}
}

// The -once window is fixed at start: a retry pass that begins after the
// clock crossed a minute still rereads the first minute of the window
// (the two high findings on 400fd7c).
func TestRunOnceKeepsItsWindowAcrossRetries(t *testing.T) {
	var mu sync.Mutex
	clock := time.Date(2026, 11, 30, 12, 2, 59, 0, time.UTC)
	now := func() time.Time { mu.Lock(); defer mu.Unlock(); return clock }
	first := time.Date(2026, 11, 30, 11, 1, 0, 0, time.UTC) // floor of a 1h62s window
	srv := &klineServer{invalid: map[int64]bool{first.UnixMilli(): true}}
	sink := &memSink{}
	rest := newTestREST(t, Spot, srv, now)
	r, err := NewRunner(Config{
		Symbols: map[Venue][]string{Spot: {"BTCUSDT"}}, Sink: sink,
		REST:     map[Venue]*RESTClient{Spot: rest},
		Backfill: time.Hour + 2*time.Minute - time.Second, Now: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	// After the first page, the clock moves on: a floor recomputed from
	// 12:04:30 would start at 11:02 and never reread 11:01.
	srv.after = func() {
		mu.Lock()
		clock = time.Date(2026, 11, 30, 12, 4, 30, 0, time.UTC)
		mu.Unlock()
	}
	err = r.RunOnce(t.Context())
	if !errors.Is(err, ErrIncompleteFill) || !strings.Contains(err.Error(), "11:01:00Z..2026-11-30T11:01:00Z") {
		t.Fatalf("err %v; want the malformed 11:01 reported", err)
	}
	// Corrected on the exchange: a fresh -once over the same window succeeds.
	srv.mu.Lock()
	srv.invalid, srv.after = nil, nil
	srv.mu.Unlock()
	mu.Lock()
	clock = time.Date(2026, 11, 30, 12, 2, 59, 0, time.UTC)
	mu.Unlock()
	rest.mu.Lock() // the fake clock went back; drop the pacing deadline
	rest.next = time.Time{}
	rest.mu.Unlock()
	if err := r.RunOnce(t.Context()); err != nil {
		t.Fatalf("corrected run: %v", err)
	}
	if keysOf(sink.snapshot())[Key{Spot, "BTCUSDT", first}] != 1 {
		t.Fatal("11:01 never written")
	}
}

// An uncertain REST call withdraws an earlier "empty" answer in its span.
func TestUncertainCallClearsStaleEmptyMarks(t *testing.T) {
	now := time.Date(2026, 11, 30, 12, 5, 30, 0, time.UTC)
	m := time.Date(2026, 11, 30, 12, 2, 0, 0, time.UTC)
	srv := &klineServer{missing: map[int64]bool{m.UnixMilli(): true}, untimed: true}
	r, err := NewRunner(Config{
		Symbols: map[Venue][]string{Spot: {"BTCUSDT"}}, Sink: &memSink{},
		REST:     map[Venue]*RESTClient{Spot: newTestREST(t, Spot, srv, fixedClock(now))},
		Backfill: 5*time.Minute + 30*time.Second, Now: fixedClock(now),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.init(t.Context()); err != nil {
		t.Fatal(err)
	}
	r.state[Key{Spot, "BTCUSDT", m}] = stateEmpty
	if _, err := r.fill(t.Context(), Spot, 0); !errors.Is(err, ErrIncompleteFill) {
		t.Fatalf("fill err %v", err)
	}
	if st := r.state[Key{Spot, "BTCUSDT", m}]; st != 0 {
		t.Fatalf("12:02 state %d, want the stale empty mark withdrawn", st)
	}
}

// A batch interrupted by shutdown is written again by the drain.
type blockingSink struct {
	memSink
	entered chan struct{}
	first   bool
}

func (s *blockingSink) Write(ctx context.Context, bars []Bar) (int, error) {
	s.mu.Lock()
	first := !s.first
	s.first = true
	s.mu.Unlock()
	if first {
		close(s.entered)
		<-ctx.Done() // shutdown arrives while this write is in flight
		return 0, ctx.Err()
	}
	return s.memSink.Write(ctx, bars)
}

func TestShutdownDrainsTheInterruptedBatch(t *testing.T) {
	now := time.UnixMilli(1796012340500).UTC()
	sink := &blockingSink{entered: make(chan struct{})}
	r, err := NewRunner(Config{
		Symbols: map[Venue][]string{Spot: {"BTCUSDT", "ETHUSDT"}}, Sink: sink,
		REST: map[Venue]*RESTClient{Spot: newTestREST(t, Spot, &klineServer{fixed: []byte("[]")}, fixedClock(now))},
		Dial: func(context.Context, string) (Socket, error) {
			return &chanSocket{frames: fixtureLines(t, "ws_spot_kline.jsonl")}, nil
		},
		Sweep: time.Hour, Backfill: time.Minute, Now: fixedClock(now),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	<-sink.entered
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run: %v", err)
	}
	if n := len(sink.snapshot()); n == 0 {
		t.Fatal("the interrupted batch was dropped at shutdown")
	}
}

// A traded bar whose write failed is held, not dropped: a later REST answer
// that omits it (an empty array, or a top-level null) cannot resolve the
// minute. -once writes it on the next pass, or reports it if the sink keeps
// failing (the two high findings on 31ab2e9).
func TestFetchedBarIsHeldUntilTheSinkAcknowledgesIt(t *testing.T) {
	now := time.Date(2026, 11, 30, 12, 1, 30, 0, time.UTC)
	m := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name      string
		later     string // REST body after the first answer
		sinkFails int
		wantErr   bool
	}{
		{"omitted then written", "[]", 1, false},
		{"null then written", "null", 1, false},
		{"omitted, sink keeps failing", "[]", 99, true},
		{"null, sink keeps failing", "null", 99, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := &klineServer{}
			srv.after = func() { srv.fixed = []byte(tc.later) } // runs under srv.mu
			sink := &memSink{fail: tc.sinkFails}
			r, err := NewRunner(Config{
				Symbols: map[Venue][]string{Spot: {"BTCUSDT"}}, Sink: sink,
				REST:     map[Venue]*RESTClient{Spot: newTestREST(t, Spot, srv, fixedClock(now))},
				Backfill: 90 * time.Second, Now: fixedClock(now), // window = 12:00 only
			})
			if err != nil {
				t.Fatal(err)
			}
			err = r.RunOnce(t.Context())
			written := keysOf(sink.snapshot())[Key{Spot, "BTCUSDT", m}]
			if tc.wantErr {
				if !errors.Is(err, ErrIncompleteFill) || !strings.Contains(err.Error(), "spot BTCUSDT 2026-11-30T12:00:00Z..2026-11-30T12:00:00Z") || written != 0 {
					t.Fatalf("err %v written %d; want the held 12:00 reported", err, written)
				}
				return
			}
			if err != nil || written != 1 {
				t.Fatalf("err %v written %d; want 12:00 written from the held bar", err, written)
			}
		})
	}
}
