package binancebars

import (
	"context"
	"errors"
	"log/slog"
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

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for !cond() {
		select {
		case <-deadline:
			t.Fatalf("timed out waiting for %s", what)
		case <-time.After(5 * time.Millisecond):
		}
	}
}

func TestRunWritesEachRecordedClosedBarOnceAndKeepsVenuesApart(t *testing.T) {
	spotFrames := fixtureLines(t, "ws_spot_kline.jsonl")
	usdmFrames := fixtureLines(t, "ws_usdm_kline.jsonl")
	sink := &memSink{}
	var dialMu sync.Mutex
	dialed := map[string]int{}
	r, err := NewRunner(Config{
		Symbols: map[Venue][]string{Spot: {"BTCUSDT", "ETHUSDT"}, USDM: {"BTCUSDT", "ETHUSDT"}},
		Sink:    sink,
		Dial: func(_ context.Context, url string) (Socket, error) {
			dialMu.Lock()
			defer dialMu.Unlock()
			dialed[url]++
			if url == USDM.StreamURL([]string{"BTCUSDT", "ETHUSDT"}) {
				return &chanSocket{frames: usdmFrames}, nil
			}
			// A duplicate closed frame and an unrelated frame too.
			frames := append(append([][]byte{}, spotFrames...), spotFrames[len(spotFrames)-1], []byte(`{"stream":"x"}`))
			return &chanSocket{frames: frames}, nil
		},
		Retry: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	waitFor(t, "four closed bars", func() bool { return len(sink.snapshot()) >= 4 && r.Stats().Malformed >= 1 })
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	got := keysOf(sink.snapshot())
	for k, n := range got {
		if n != 1 {
			t.Fatalf("%+v written %d times", k, n)
		}
	}
	for _, s := range []string{"BTCUSDT", "ETHUSDT"} {
		if got[Key{Spot, s, time.UnixMilli(1796012280000).UTC()}] != 1 || got[Key{USDM, s, time.UnixMilli(1796012580000).UTC()}] != 1 {
			t.Fatalf("%s: written %v", s, got)
		}
	}
	for _, b := range sink.snapshot() {
		if b.Source != b.Venue.WSSource() {
			t.Fatalf("%s bar with source %s", b.Venue, b.Source)
		}
	}
	if len(dialed) != 2 || r.Stats().Duplicates != 1 {
		t.Fatalf("dialed %v stats %+v", dialed, r.Stats())
	}
}

// A bar whose write failed is held and written by the next retry, never
// dropped.
func TestFailedWriteIsHeldAndRetried(t *testing.T) {
	sink := &memSink{fail: 2}
	r, err := NewRunner(Config{
		Symbols: map[Venue][]string{Spot: {"BTCUSDT", "ETHUSDT"}}, Sink: sink,
		Dial: func(context.Context, string) (Socket, error) {
			return &chanSocket{frames: fixtureLines(t, "ws_spot_kline.jsonl")}, nil
		},
		Retry: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	waitFor(t, "held bars written", func() bool { return len(sink.snapshot()) == 2 && r.Stats().Held == 0 })
	cancel()
	if err := <-done; err != nil || r.Stats().WriteErrors < 1 {
		t.Fatalf("err %v stats %+v", err, r.Stats())
	}
}

type fatalSink struct{}

func (fatalSink) Write(context.Context, []Bar) (int, error) {
	return 0, ErrSinkFatal
}

func TestRunStopsOnAFatalSink(t *testing.T) {
	r, err := NewRunner(Config{
		Symbols: map[Venue][]string{Spot: {"BTCUSDT", "ETHUSDT"}}, Sink: fatalSink{},
		Dial: func(context.Context, string) (Socket, error) {
			return &chanSocket{frames: fixtureLines(t, "ws_spot_kline.jsonl")}, nil
		},
		Retry: time.Hour,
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

// blockingSink holds its first write until shutdown, then fails it.
type blockingSink struct {
	memSink
	entered chan struct{}
	first   bool
	always  bool // every write fails after shutdown too
}

func (s *blockingSink) Write(ctx context.Context, bars []Bar) (int, error) {
	s.mu.Lock()
	first := !s.first
	s.first = true
	s.mu.Unlock()
	if first {
		close(s.entered)
		<-ctx.Done()
		return 0, ctx.Err()
	}
	if s.always {
		return 0, errors.New("db down")
	}
	return s.memSink.Write(ctx, bars)
}

// A write cut short by shutdown is written again by the drain; if the drain
// cannot write it either, Run reports the failure instead of nil.
func TestShutdownDrainsTheInterruptedBatchOrReportsIt(t *testing.T) {
	for _, always := range []bool{false, true} {
		sink := &blockingSink{entered: make(chan struct{}), always: always}
		r, err := NewRunner(Config{
			Symbols: map[Venue][]string{Spot: {"BTCUSDT", "ETHUSDT"}}, Sink: sink,
			Dial: func(context.Context, string) (Socket, error) {
				return &chanSocket{frames: fixtureLines(t, "ws_spot_kline.jsonl")}, nil
			},
			Retry: time.Hour,
		})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- r.Run(ctx) }()
		<-sink.entered
		cancel()
		err = <-done
		if always {
			if err == nil {
				t.Fatal("a failed final write was reported as success")
			}
			continue
		}
		if err != nil || len(sink.snapshot()) == 0 {
			t.Fatalf("err %v rows %d: the interrupted batch was dropped", err, len(sink.snapshot()))
		}
	}
}

func TestPruneForgetsOldKeysOnly(t *testing.T) {
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	clock := now
	r, err := NewRunner(Config{Symbols: map[Venue][]string{Spot: {"BTCUSDT"}}, Sink: &memSink{}, Now: func() time.Time { return clock }})
	if err != nil {
		t.Fatal(err)
	}
	spot, _ := closedFrames(t, Spot, "ws_spot_kline.jsonl")
	if err := r.write(t.Context(), spot[:1]); err != nil {
		t.Fatal(err)
	}
	clock = now.Add(dedupWindow - time.Minute)
	r.prune()
	if err := r.write(t.Context(), spot[:1]); err != nil || r.Stats().Duplicates != 1 {
		t.Fatalf("recent key forgotten: %+v", r.Stats())
	}
	clock = now.Add(dedupWindow + time.Minute)
	r.prune()
	if len(r.written) != 0 {
		t.Fatalf("old key kept: %d", len(r.written))
	}
}

// spotBlockedSink fails every call that carries a spot bar, as a blocked
// spot key would.
type spotBlockedSink struct{ memSink }

func (s *spotBlockedSink) Write(ctx context.Context, bars []Bar) (int, error) {
	for _, b := range bars {
		if b.Venue == Spot {
			return 0, errors.New("lock timeout on a spot key")
		}
	}
	return s.memSink.Write(ctx, bars)
}

// One venue's failing write never holds back the other venue's rows.
func TestWriteIsPerVenue(t *testing.T) {
	spot, usdm := recordedBars(t)
	sink := &spotBlockedSink{}
	r, err := NewRunner(Config{Symbols: map[Venue][]string{Spot: {"BTCUSDT"}, USDM: {"BTCUSDT"}}, Sink: sink})
	if err != nil {
		t.Fatal(err)
	}
	err = r.write(t.Context(), append(append([]Bar{}, spot...), usdm...))
	if err == nil || len(sink.snapshot()) != len(usdm) || r.Stats().Held != int64(len(spot)) {
		t.Fatalf("err %v written %d held %d", err, len(sink.snapshot()), r.Stats().Held)
	}
	for _, b := range sink.snapshot() {
		if b.Venue != USDM {
			t.Fatalf("wrote %s", b.Venue)
		}
	}
}

// Bars held after an ordinary write failure are written by the shutdown
// drain even when no retry ran first; if that fails too, Run reports it.
func TestShutdownWritesHeldBarsOrReportsThem(t *testing.T) {
	for _, alwaysFail := range []bool{false, true} {
		fails := 1
		if alwaysFail {
			fails = 99
		}
		sink := &memSink{fail: fails}
		r, err := NewRunner(Config{
			Symbols: map[Venue][]string{Spot: {"BTCUSDT", "ETHUSDT"}}, Sink: sink,
			Dial: func(context.Context, string) (Socket, error) {
				return &chanSocket{frames: fixtureLines(t, "ws_spot_kline.jsonl")}, nil
			},
			Retry: time.Hour, // no retry before shutdown
		})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- r.Run(ctx) }()
		waitFor(t, "a held bar", func() bool { return r.Stats().Held > 0 })
		cancel()
		err = <-done
		if alwaysFail {
			if err == nil {
				t.Fatal("held bars lost at shutdown were reported as success")
			}
			continue
		}
		if err != nil || len(sink.snapshot()) != 2 {
			t.Fatalf("err %v rows %d; want the held bars written at shutdown", err, len(sink.snapshot()))
		}
	}
}

// spotStuckSink blocks every spot call until its context ends (a key held
// by an open transaction); USD-M calls succeed at once.
type spotStuckSink struct{ memSink }

func (s *spotStuckSink) Write(ctx context.Context, bars []Bar) (int, error) {
	if bars[0].Venue == Spot {
		<-ctx.Done()
		return 0, ctx.Err()
	}
	return s.memSink.Write(ctx, bars)
}

// A blocked spot key neither delays USD-M nor uses up its deadline, live or
// in the shutdown drain (the two high findings on 29edfda, first one).
func TestBlockedVenueDoesNotStallTheOther(t *testing.T) {
	spot, usdm := recordedBars(t)
	sink := &spotStuckSink{}
	r, err := NewRunner(Config{
		Symbols: map[Venue][]string{Spot: {"BTCUSDT"}, USDM: {"BTCUSDT"}}, Sink: sink,
		WriteTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- r.write(t.Context(), append(append([]Bar{}, spot...), usdm...)) }()
	// USD-M lands while the spot call is still blocked.
	waitFor(t, "USD-M rows", func() bool { return len(sink.snapshot()) == len(usdm) })
	select {
	case <-done:
		t.Fatal("write returned before the spot deadline; the USD-M check proved nothing")
	default:
	}
	if err := <-done; err == nil || r.Stats().Held != int64(len(spot)) {
		t.Fatalf("err %v held %d", err, r.Stats().Held)
	}

	// Shutdown drain: both venues held; spot still blocked; USD-M flushes.
	r2, _ := NewRunner(Config{Symbols: map[Venue][]string{Spot: {"BTCUSDT"}, USDM: {"BTCUSDT"}}, Sink: &spotStuckSink{}, WriteTimeout: 200 * time.Millisecond})
	for _, b := range append(append([]Bar{}, spot...), usdm...) {
		r2.hold(b)
	}
	sink2 := r2.cfg.Sink.(*spotStuckSink)
	if err := r2.drain(map[Venue]chan Bar{}); err == nil || len(sink2.snapshot()) != len(usdm) {
		t.Fatalf("drain err %v usdm rows %d", err, len(sink2.snapshot()))
	}
}

// A closed bar a stream parsed but could not hand off before shutdown is
// passed on as unsent, not dropped (the second high finding on 29edfda).
func TestStreamHandsOverAnUnsentBarAtShutdown(t *testing.T) {
	var mu sync.Mutex
	var unsent []Bar
	st := &stream{
		venue: Spot, symbols: []string{"BTCUSDT", "ETHUSDT"}, subscribed: both,
		dial: func(context.Context, string) (Socket, error) {
			return &chanSocket{frames: fixtureLines(t, "ws_spot_kline.jsonl")}, nil
		},
		now: time.Now, sleep: sleepContext, log: slogDiscard(),
		bars:      make(chan Bar), // nobody receives: the handoff cannot happen
		malformed: func() {}, noTrade: func() {},
		unsent: func(b Bar) { mu.Lock(); unsent = append(unsent, b); mu.Unlock() },
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { st.run(ctx); close(done) }()
	time.Sleep(50 * time.Millisecond) // the stream is now blocked on its first closed bar
	cancel()
	<-done
	mu.Lock()
	defer mu.Unlock()
	if len(unsent) != 1 || unsent[0].Symbol != "BTCUSDT" {
		t.Fatalf("unsent %v", unsent)
	}
}

func slogDiscard() *slog.Logger { return slog.New(slog.DiscardHandler) }

// gatedSocket replays its frames only after open is closed.
type gatedSocket struct {
	open   <-chan struct{}
	frames [][]byte
}

func (s *gatedSocket) Read(ctx context.Context) (websocket.MessageType, []byte, error) {
	select {
	case <-s.open:
	case <-ctx.Done():
		return 0, nil, ctx.Err()
	}
	if len(s.frames) > 0 {
		f := s.frames[0]
		s.frames = s.frames[1:]
		return websocket.MessageText, f, nil
	}
	<-ctx.Done()
	return 0, nil, ctx.Err()
}

func (s *gatedSocket) CloseNow() error { return nil }

// spotEnteredSink blocks spot writes until their deadline and signals when
// the first one has entered the sink.
type spotEnteredSink struct {
	memSink
	entered chan struct{}
	once    sync.Once
}

func (s *spotEnteredSink) Write(ctx context.Context, bars []Bar) (int, error) {
	if bars[0].Venue == Spot {
		s.once.Do(func() { close(s.entered) })
		<-ctx.Done()
		return 0, ctx.Err()
	}
	return s.memSink.Write(ctx, bars)
}

// A USD-M bar that arrives while a spot-only write is blocked in the sink is
// still written at once (the second high finding on 9d17532).
func TestRunKeepsVenuesIndependentAcrossBatches(t *testing.T) {
	sink := &spotEnteredSink{entered: make(chan struct{})}
	r, err := NewRunner(Config{
		Symbols: map[Venue][]string{Spot: {"BTCUSDT", "ETHUSDT"}, USDM: {"BTCUSDT", "ETHUSDT"}},
		Sink:    sink,
		Dial: func(_ context.Context, url string) (Socket, error) {
			if url == USDM.StreamURL([]string{"BTCUSDT", "ETHUSDT"}) {
				return &gatedSocket{open: sink.entered, frames: fixtureLines(t, "ws_usdm_kline.jsonl")}, nil
			}
			return &chanSocket{frames: fixtureLines(t, "ws_spot_kline.jsonl")}, nil
		},
		Retry: time.Hour, WriteTimeout: 3 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	<-sink.entered
	started := time.Now()
	waitFor(t, "USD-M rows", func() bool { return len(sink.snapshot()) == 2 })
	if waited := time.Since(started); waited > time.Second {
		t.Fatalf("USD-M waited %s behind the blocked spot write", waited)
	}
	cancel()
	if err := <-done; err == nil {
		t.Fatal("the blocked spot bars were lost without an error")
	}
}

// chunkSink commits each 500-row INSERT as it finishes, like PGSink, and
// each INSERT takes 60 ms.
type chunkSink struct {
	memSink
	calls int
}

func (s *chunkSink) Write(ctx context.Context, bars []Bar) (int, error) {
	s.mu.Lock()
	s.calls++
	s.mu.Unlock()
	n := 0
	for start := 0; start < len(bars); start += insertBatch {
		select {
		case <-ctx.Done():
			return n, ctx.Err()
		case <-time.After(60 * time.Millisecond):
		}
		chunk := bars[start:min(start+insertBatch, len(bars))]
		if _, err := s.memSink.Write(ctx, chunk); err != nil {
			return n, err
		}
		n += len(chunk)
	}
	return n, nil
}

// A backlog larger than one INSERT is sent in chunks under their own
// deadlines and acknowledged chunk by chunk (the first high finding on
// 9d17532): with a deadline that fits one INSERT but not two, all 1,000
// bars are written, each once.
func TestBacklogIsWrittenInAcknowledgedChunks(t *testing.T) {
	spot, _ := closedFrames(t, Spot, "ws_spot_kline.jsonl")
	var backlog []Bar
	for i := 0; i < 1000; i++ {
		b := spot[0]
		b.OpenTime = b.OpenTime.Add(time.Duration(i) * time.Minute)
		b.CloseTime = b.OpenTime.Add(time.Minute - time.Millisecond)
		backlog = append(backlog, b)
	}
	sink := &chunkSink{}
	r, err := NewRunner(Config{Symbols: map[Venue][]string{Spot: {"BTCUSDT"}}, Sink: sink, WriteTimeout: 100 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	for _, b := range backlog {
		r.hold(b)
	}
	if err := r.writeVenue(t.Context(), Spot, r.heldBars(Spot)); err != nil {
		t.Fatal(err)
	}
	got := keysOf(sink.snapshot())
	if len(got) != 1000 || r.Stats().Held != 0 || sink.calls != 2 {
		t.Fatalf("rows %d held %d calls %d", len(got), r.Stats().Held, sink.calls)
	}
	for k, n := range got {
		if n != 1 {
			t.Fatalf("%v written %d times", k, n)
		}
	}
}
