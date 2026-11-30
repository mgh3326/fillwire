package binancebars

import (
	"context"
	"errors"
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
		Start: func(_ context.Context, v Venue, _ string) (time.Time, bool, error) {
			return stored, v == Spot, nil // futures has no stored row yet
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
	sink := &memSink{fail: 1}
	r, err := NewRunner(Config{
		Symbols: map[Venue][]string{Spot: {"ETHUSDT"}}, Sink: sink,
		REST:     map[Venue]*RESTClient{Spot: newTestREST(t, Spot, srv, nowFn)},
		Backfill: 10 * time.Minute, Now: nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.RunOnce(t.Context()); err == nil {
		t.Fatal("failed write not reported")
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
