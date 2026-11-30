package binancebars

import (
	"context"
	"errors"
	"log/slog"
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

// failSecondCallSink fails its second call once.
type failSecondCallSink struct {
	memSink
	calls []int
}

func (s *failSecondCallSink) Write(ctx context.Context, bars []Bar) (int, error) {
	s.mu.Lock()
	s.calls = append(s.calls, len(bars))
	second := len(s.calls) == 2
	s.mu.Unlock()
	if second {
		return 0, errors.New("statement timeout")
	}
	return s.memSink.Write(ctx, bars)
}

// Held bars are written in chunks of at most 500 and each chunk leaves held
// as soon as it commits (the first high finding on 9d17532): when the second
// chunk of a 1,000-bar backlog fails, the retry resends only that chunk.
func TestHeldBacklogIsAcknowledgedChunkByChunk(t *testing.T) {
	spot, _ := closedFrames(t, Spot, "ws_spot_kline.jsonl")
	sink := &failSecondCallSink{}
	r, err := NewRunner(Config{Symbols: map[Venue][]string{Spot: {"BTCUSDT"}}, Sink: sink})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 1000; i++ {
		b := spot[0]
		b.OpenTime = b.OpenTime.Add(time.Duration(i) * time.Minute)
		b.CloseTime = b.OpenTime.Add(time.Minute - time.Millisecond)
		r.hold(b)
	}
	if err := r.write(t.Context(), r.heldBars()); err == nil || r.Stats().Held != 500 {
		t.Fatalf("first pass err %v held %d; want the committed chunk acknowledged", err, r.Stats().Held)
	}
	if err := r.write(t.Context(), r.heldBars()); err != nil || r.Stats().Held != 0 {
		t.Fatalf("retry err %v held %d", err, r.Stats().Held)
	}
	if len(sink.calls) != 3 || sink.calls[0] != 500 || sink.calls[1] != 500 || sink.calls[2] != 500 {
		t.Fatalf("calls %v; want 500, 500 (failed), 500 (retry of that chunk only)", sink.calls)
	}
	for k, n := range keysOf(sink.snapshot()) {
		if n != 1 {
			t.Fatalf("%v written %d times", k, n)
		}
	}
}

// lockedSink blocks every write until its context ends, as an INSERT does
// behind a transaction that never releases its lock.
type lockedSink struct {
	entered chan struct{}
	once    sync.Once
}

func (s *lockedSink) Write(ctx context.Context, _ []Bar) (int, error) {
	s.once.Do(func() { close(s.entered) })
	<-ctx.Done()
	return 0, ctx.Err()
}

// Shutdown never hangs on a blocked write: the drain stops at DrainTimeout
// and reports the unwritten bars (the two high findings on 098c2d9).
func TestShutdownDrainIsBounded(t *testing.T) {
	sink := &lockedSink{entered: make(chan struct{})}
	r, err := NewRunner(Config{
		Symbols: map[Venue][]string{Spot: {"BTCUSDT", "ETHUSDT"}}, Sink: sink,
		Dial: func(context.Context, string) (Socket, error) {
			return &chanSocket{frames: fixtureLines(t, "ws_spot_kline.jsonl")}, nil
		},
		Retry: time.Hour, DrainTimeout: 200 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	<-sink.entered
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, ErrIncompleteDrain) || !strings.Contains(err.Error(), "2 bar(s)") {
			t.Fatalf("err %v; want ErrIncompleteDrain for the 2 held bars", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("shutdown hung on a blocked write")
	}
}
