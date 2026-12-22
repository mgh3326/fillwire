package upbitminute

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

var fixtureMinute = time.Date(2026, 11, 30, 4, 19, 0, 0, time.UTC)

func tradeFrames(t *testing.T) [][]byte {
	t.Helper()
	file, err := os.Open("testdata/trades.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	var frames [][]byte
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		frames = append(frames, bytes.Clone(scanner.Bytes()))
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	if len(frames) == 0 {
		t.Fatal("empty recorded trade fixture")
	}
	return frames
}

func TestRecordedTradesProduceExactOHLCV(t *testing.T) {
	frames := tradeFrames(t)
	slices.Reverse(frames)
	frames = append(frames, frames[0])
	s := tradeStream{
		since:       fixtureMinute,
		confirmedAt: fixtureMinute.Add(time.Minute + closeMargin),
		buckets:     map[string]map[time.Time]*bucket{"KRW-XRP": {}, "KRW-BTC": {}},
	}
	for i, frame := range frames {
		trade, err := decodeTrade(frame, fixtureMinute.Add(45*time.Second+time.Duration(i)*time.Millisecond))
		if err != nil {
			t.Fatal(err)
		}
		if err := s.add(trade); err != nil {
			t.Fatal(err)
		}
	}
	before := time.Now().UTC()
	_, bar, ok, _ := s.snapshot("KRW-XRP", fixtureMinute, fixtureMinute.Add(time.Minute+closeMargin))
	want := Bar{
		Market: "KRW-XRP", Time: fixtureMinute, Open: "1273", High: "1273", Low: "1272",
		Close: "1272", BaseVolume: "5358.98854325", QuoteVolume: "6818708.08514731",
		ReceivedAt: bar.ReceivedAt, Source: SourceWS,
	}
	if !ok || bar != want || bar.ReceivedAt.Before(before) || bar.ReceivedAt.After(time.Now()) {
		t.Fatalf("recorded trades produced %+v, want %+v", bar, want)
	}
}

func TestReconnectRecoversPartialMinuteAndSkipsNoTrade(t *testing.T) {
	raw, err := os.ReadFile("testdata/candles.json")
	if err != nil {
		t.Fatal(err)
	}
	requestCount := 0
	web := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestCount++
		if r.URL.Path != "/v1/candles/minutes/1" || r.URL.Query().Get("market") != "KRW-BTC" {
			t.Errorf("unexpected request %s", r.URL)
		}
		if requestCount == 1 {
			if r.URL.Query().Get("to") != "2026-11-30T04:18:00Z" || r.URL.Query().Get("count") != "5" {
				t.Errorf("unexpected recovery window %s", r.URL)
			}
			w.Write(raw)
			return
		}
		if r.URL.Query().Get("to") != "2026-11-30T04:19:00Z" {
			t.Errorf("unexpected verification window %s", r.URL)
		}
		io.WriteString(w, "[]")
	}))
	defer web.Close()
	client := publicClient{base: web.URL, http: web.Client()}
	from := fixtureMinute.Add(-6 * time.Minute)
	until := fixtureMinute
	s := tradeStream{
		since:       fixtureMinute.Add(-2*time.Minute + 30*time.Second),
		confirmedAt: fixtureMinute.Add(closeMargin),
		buckets:     map[string]map[time.Time]*bucket{"KRW-BTC": {}},
	}
	// This local bucket is incomplete, so its volume must be discarded.
	s.add(tradeForRESTMinute(t, fixtureMinute.Add(-2*time.Minute)))
	var written []Bar
	sink := func(_ context.Context, b Bar) error { written = append(written, b); return nil }
	ctx := t.Context()
	state := marketProgress{next: from}
	sample := state.collect(&s, "KRW-BTC", until, until.Add(closeMargin))
	req, ok := nextRESTRequest(map[string]*marketProgress{"KRW-BTC": &state}, []string{"KRW-BTC"}, "", sample, false)
	if !ok || req.verify {
		t.Fatal("expected recovery before verification")
	}
	rows, err := client.candles(ctx, req.market, req.window.from, req.window.until)
	if err != nil {
		t.Fatal(err)
	}
	state.recovered(req.window, rows)
	if err := state.flush(ctx, "KRW-BTC", eachBar(sink)); err != nil || state.next != until || len(written) != 5 {
		t.Fatalf("recovery cursor=%s, rows=%d, err=%v", state.next, len(written), err)
	}
	for i, bar := range written {
		if bar.Time != from.Add(time.Duration(i)*time.Minute) ||
			bar.Source != SourceREST || bar.ReceivedAt.IsZero() || bar.PublishedAt.Before(bar.ReceivedAt) {
			t.Errorf("unexpected recovery bar %+v", bar)
		}
	}
	if written[4].Open != "81534000" || written[4].BaseVolume != "0.68327164" {
		t.Errorf("REST must replace the partial bucket: %+v", written[4])
	}
	if sample == nil || sample.hasTrades {
		t.Fatal("fully covered quiet minute should only generate a verification sample")
	}
	rows, err = client.candles(ctx, sample.market, sample.window.from, sample.window.until)
	if err != nil || len(rows) != 0 || requestCount != 2 || len(written) != 5 {
		t.Fatalf("quiet minute wrote a row, REST requests=%d, err=%v", requestCount, err)
	}
}

func tradeForRESTMinute(t *testing.T, at time.Time) trade {
	t.Helper()
	for _, frame := range tradeFrames(t) {
		r, err := decodeTrade(frame, at.Add(time.Second))
		if err != nil {
			t.Fatal(err)
		}
		if r.market == "KRW-BTC" {
			r.stamp = at.UnixMilli()
			return r
		}
	}
	t.Fatal("BTC trade fixture missing")
	return trade{}
}

func TestFailedWriteKeepsUncommittedCursor(t *testing.T) {
	from := fixtureMinute
	until := from.Add(time.Minute)
	s := tradeStream{since: from, confirmedAt: until.Add(closeMargin), buckets: map[string]map[time.Time]*bucket{"KRW-BTC": {}}}
	s.add(tradeForRESTMinute(t, from))
	failure := errors.New("sink unavailable")
	now := until.Add(closeMargin)
	state := marketProgress{next: from}
	state.collect(&s, "KRW-BTC", until, now)
	var receipt time.Time
	err := state.flush(t.Context(), "KRW-BTC", eachBar(func(_ context.Context, b Bar) error {
		receipt = b.ReceivedAt
		return failure
	}))
	if !errors.Is(err, failure) || len(state.pending) != 1 {
		t.Fatalf("failed write discarded pending row, error %v", err)
	}
	s.since = time.Time{} // Reconnecting cannot discard an already observed bar.
	state.collect(&s, "KRW-BTC", until, now)
	err = state.flush(t.Context(), "KRW-BTC", eachBar(func(_ context.Context, b Bar) error {
		if b.Source != SourceWS || b.Time != from || b.ReceivedAt != receipt {
			t.Errorf("unexpected retried bar %+v", b)
		}
		return nil
	}))
	if state.next != until || len(state.pending) != 0 || err != nil {
		t.Fatalf("retried write ended at %s, error %v", state.next, err)
	}
}

func TestRecordedFrameReadOverWebSocket(t *testing.T) {
	var wire map[string]json.RawMessage
	if err := json.Unmarshal(tradeFrames(t)[0], &wire); err != nil {
		t.Fatal(err)
	}
	wire["trade_timestamp"], _ = json.Marshal(time.Now().UnixMilli())
	frame, _ := json.Marshal(wire)
	received := make(chan []byte, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		_, subscription, err := conn.Read(r.Context())
		if err != nil {
			return
		}
		received <- subscription
		if err := conn.Write(r.Context(), websocket.MessageText, frame); err != nil {
			t.Error(err)
		}
		// The invalid frame should end the session and invalidate coverage.
		_ = conn.Write(r.Context(), websocket.MessageText, []byte(`{"error":{"name":"WRONG_FORMAT"}}`))
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	var s tradeStream
	if err := s.session(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), []string{"KRW-XRP"}); err == nil ||
		err.Error() != "invalid Upbit trade fields" {
		t.Fatalf("expected rejected frame to end session, got %v", err)
	}
	select {
	case sub := <-received:
		if !bytes.Contains(sub, []byte(`"codes":["KRW-XRP"],"is_only_realtime":true,"type":"trade"`)) {
			t.Errorf("unexpected subscription: %s", sub)
		}
	default:
		t.Fatal("server did not receive a subscription")
	}
	if !s.since.IsZero() {
		t.Fatal("disconnected stream still certifies complete coverage")
	}
}

func TestTargetsHoldingsFixedAndTurnover(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/market/all":
			io.WriteString(w, `[{"market":"KRW-BBB"},{"market":"KRW-AAA"},{"market":"KRW-HELD"},{"market":"BTC-AAA"}]`)
		case "/v1/ticker":
			io.WriteString(w, `[{"market":"KRW-BBB","acc_trade_price_24h":1e6},{"market":"KRW-AAA","acc_trade_price_24h":1000000.0},{"market":"KRW-HELD","acc_trade_price_24h":0.1}]`)
		default:
			t.Errorf("unexpected request %s", r.URL)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	client := publicClient{base: server.URL, http: server.Client()}
	got, err := client.targets(t.Context(), []string{"KRW-HELD", "KRW-DELISTED", "BTC-AAA"}, 1)
	want := []string{"KRW-AAA", "KRW-BTC", "KRW-ETH", "KRW-HELD", "KRW-XRP"}
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("targets %v, want %v, err %v", got, want, err)
	}
}

func TestCLIDefaultOffReadsNoEnvironment(t *testing.T) {
	var stdout, stderr bytes.Buffer
	status := RunCLI(nil, func(string) string { t.Fatal("off mode read environment"); return "" }, &stdout, &stderr)
	if status != 0 || stdout.String() != "upbit-minute: disabled\n" || stderr.Len() != 0 {
		t.Fatalf("off mode status %d, stdout %q, stderr %q", status, &stdout, &stderr)
	}
}

func TestUnconfirmedSocketMinuteUsesREST(t *testing.T) {
	from := fixtureMinute
	until := from.Add(time.Minute)
	eligible := until.Add(closeMargin)
	state := marketProgress{next: from}
	s := tradeStream{
		since: from, confirmedAt: from.Add(30 * time.Second),
		buckets: map[string]map[time.Time]*bucket{"KRW-BTC": {}},
	}
	s.add(tradeForRESTMinute(t, from))
	state.collect(&s, "KRW-BTC", until, eligible)
	if state.next != from || len(state.gaps) != 0 || len(state.pending) != 0 {
		t.Fatalf("minute finalized while awaiting socket proof: %+v", state)
	}
	state.collect(&s, "KRW-BTC", until, eligible.Add(2*time.Second))
	if state.next != until || len(state.pending) != 0 || !slices.Equal(state.gaps, []minuteWindow{{from, until}}) {
		t.Fatalf("unconfirmed minute was not scheduled for REST: %+v", state)
	}
}

func TestPostMarginTradeDoesNotSealQueue(t *testing.T) {
	from := fixtureMinute
	cutoff := from.Add(time.Minute + closeMargin)
	s := tradeStream{since: from, buckets: map[string]map[time.Time]*bucket{"KRW-BTC": {}}}
	queued := tradeForRESTMinute(t, from)
	queued.received = cutoff
	s.add(queued)
	if _, _, hasTrades, awaiting := s.snapshot("KRW-BTC", from, cutoff); hasTrades || !awaiting {
		t.Fatal("a post-margin trade alone sealed a minute while more trades could be queued")
	}
	queued.seq++
	s.add(queued)
	// The session calls this only after the read loop processes the pong.
	s.confirmProbe(cutoff)
	_, bar, hasTrades, awaiting := s.snapshot("KRW-BTC", from, cutoff)
	expected := new(big.Rat).Mul(queued.size, big.NewRat(2, 1))
	if !hasTrades || awaiting || bar.BaseVolume != decimal(expected) {
		t.Fatalf("expected both queued trades after the barrier, got %+v", bar)
	}
}

func TestClockSkewPreservesOpeningTrade(t *testing.T) {
	from := fixtureMinute
	proof := from.Add(time.Minute + closeMargin)
	s := tradeStream{
		since: from.Add(-time.Minute), confirmedAt: proof,
		buckets: map[string]map[time.Time]*bucket{"KRW-BTC": {}},
	}
	opening := tradeForRESTMinute(t, from)
	opening.stamp = from.Add(10 * time.Millisecond).UnixMilli()
	opening.received = from.Add(-10 * time.Millisecond)
	s.add(opening)
	_, bar, hasTrades, _ := s.snapshot("KRW-BTC", from, proof)
	if !hasTrades || bar.BaseVolume != decimal(opening.size) {
		t.Fatalf("opening trade dropped despite bounded clock skew: %+v", bar)
	}
	bad := opening
	bad.stamp = from.Add(2 * time.Minute).UnixMilli()
	s.add(bad)
	now := proof.Add(time.Second)
	recoverTo, _, hasTrades, _ := s.snapshot("KRW-BTC", from, now)
	if hasTrades || !recoverTo.After(from) {
		t.Fatal("implausible timestamp left websocket coverage valid")
	}
}

func TestWebsocketPublishesWhileRESTIsBlocked(t *testing.T) {
	from := fixtureMinute
	closed := from.Add(time.Minute)
	ready := make(chan struct{})
	requests, _, stop := startREST(t.Context(), func(ctx context.Context, _ string, _, _ time.Time) (map[time.Time]Bar, error) {
		close(ready)
		<-ctx.Done()
		return nil, ctx.Err()
	})
	defer stop()

	oldGap := minuteWindow{from.Add(-6 * time.Minute), from.Add(-5 * time.Minute)}
	state := marketProgress{next: from, gaps: []minuteWindow{oldGap}}
	requests <- restRequest{market: "KRW-BTC", window: oldGap}
	<-ready
	s := tradeStream{
		since: from, confirmedAt: closed.Add(closeMargin),
		buckets: map[string]map[time.Time]*bucket{"KRW-BTC": {}},
	}
	s.add(tradeForRESTMinute(t, from))
	state.collect(&s, "KRW-BTC", closed, closed.Add(closeMargin))
	wrote := false
	if err := state.flush(t.Context(), "KRW-BTC", eachBar(func(_ context.Context, b Bar) error {
		wrote = b.Source == SourceWS && b.Time == from
		return nil
	})); err != nil || !wrote || !slices.Equal(state.gaps, []minuteWindow{oldGap}) {
		t.Fatalf("in-flight REST blocked current websocket publication: wrote=%v, gaps=%v, error=%v", wrote, state.gaps, err)
	}
}

func TestRetiringMarketDrainsStagedAndBoundaryMinutes(t *testing.T) {
	from := fixtureMinute
	now := from.Add(time.Minute + time.Second)
	before, boundary := from.Add(time.Minute), from.Add(2*time.Minute)
	state := &marketProgress{next: before, pending: []Bar{{Time: from, Source: SourceWS}}}
	states := map[string]*marketProgress{"KRW-BTC": state}
	updateTargets(states, []string{"KRW-BTC"}, nil, now, 0)
	if states["KRW-BTC"] != state || state.stopAt != boundary || state.finished() {
		t.Fatalf("retirement lost pending work or boundary: %+v", state)
	}
	state.collect(&tradeStream{}, "KRW-BTC", before, now)
	if len(state.gaps) != 0 {
		t.Fatal("retirement requested a minute before its closing margin")
	}
	mature := boundary.Add(closeMargin)
	state.collect(&tradeStream{}, "KRW-BTC", boundary, mature)
	if !slices.Equal(state.gaps, []minuteWindow{{before, boundary}}) {
		t.Fatalf("missing retiring market boundary: %+v", state)
	}
	seen := 0
	deliver := func(_ context.Context, b Bar) error {
		seen++
		return nil
	}
	if err := state.flush(t.Context(), "KRW-BTC", eachBar(deliver)); err != nil || state.finished() {
		t.Fatalf("retired before boundary recovery: %v", err)
	}
	state.recovered(state.gaps[0], map[time.Time]Bar{before: {Time: before, Source: SourceREST}})
	if err := state.flush(t.Context(), "KRW-BTC", eachBar(deliver)); err != nil || !state.finished() || seen != 2 {
		t.Fatalf("retirement did not drain both staged and recovered bars: seen %d, err %v", seen, err)
	}
}

func TestSocketReceiptUsesMaterializationClock(t *testing.T) {
	from := fixtureMinute
	tick := from.Add(time.Minute + closeMargin)
	s := tradeStream{
		since: from, confirmedAt: tick.Add(time.Second),
		buckets: map[string]map[time.Time]*bucket{"KRW-BTC": {}},
	}
	s.add(tradeForRESTMinute(t, from))
	before := time.Now().UTC()
	_, first, hasTrades, _ := s.snapshot("KRW-BTC", from, tick)
	_, retry, _, _ := s.snapshot("KRW-BTC", from, tick.Add(time.Second))
	if !hasTrades || first.ReceivedAt.Before(before) || first.ReceivedAt.After(time.Now()) ||
		first.ReceivedAt != retry.ReceivedAt {
		t.Fatalf("receipt used stale tick or changed on retry: %s, %s", first.ReceivedAt, retry.ReceivedAt)
	}
}

func TestReconnectWithLaggingClockRecoversOpeningMinute(t *testing.T) {
	from := fixtureMinute
	s := tradeStream{buckets: map[string]map[time.Time]*bucket{"KRW-BTC": {}, "KRW-XRP": {}}}
	opening := tradeForRESTMinute(t, from)
	opening.stamp = from.Add(400 * time.Millisecond).UnixMilli()
	opening.received = from.Add(-600 * time.Millisecond)
	if err := s.add(opening); err != nil {
		t.Fatal(err)
	}
	proof := from.Add(time.Minute + closeMargin)
	s.confirmProbe(proof)
	for _, market := range []string{"KRW-BTC", "KRW-XRP"} {
		recoverTo, _, hasTrades, awaiting := s.snapshot(market, from, proof)
		if recoverTo != from.Add(time.Minute) || hasTrades || awaiting {
			t.Errorf("%s certified its reconnect minute: recover to %s, has trades %v, awaiting %v",
				market, recoverTo, hasTrades, awaiting)
		}
	}
	// The bound covers only the potentially partial minute.
	next := from.Add(time.Minute)
	proof = next.Add(time.Minute + closeMargin)
	s.confirmProbe(proof)
	recoverTo, _, hasTrades, awaiting := s.snapshot("KRW-XRP", next, proof)
	if recoverTo != next || hasTrades || awaiting {
		t.Fatalf("next quiet minute should be certified by the socket: %s, %v, %v", recoverTo, hasTrades, awaiting)
	}
}

func TestRESTSchedulerSamplesDespitePersistentRecoveryGap(t *testing.T) {
	from := fixtureMinute
	window := minuteWindow{from, from.Add(time.Minute)}
	states := map[string]*marketProgress{"KRW-BTC": {gaps: []minuteWindow{window}}}
	names := []string{"KRW-BTC"}
	sample := &restRequest{market: "KRW-ETH", window: window, verify: true}
	first, ok := nextRESTRequest(states, names, "", sample, false)
	if !ok || first.verify || first.market != "KRW-BTC" {
		t.Fatalf("expected first turn to recover the gap, got %+v", first)
	}
	// The gap failed, so its state and the waiting sample are unchanged.
	second, ok := nextRESTRequest(states, names, first.market, sample, !first.verify)
	if !ok || !second.verify || second.market != "KRW-ETH" {
		t.Fatalf("expected next turn to sample the healthy market, got %+v", second)
	}
	third, ok := nextRESTRequest(states, names, first.market, sample, !second.verify)
	if !ok || third.verify || third.market != "KRW-BTC" {
		t.Fatalf("verification should yield the next turn to recovery, got %+v", third)
	}
}

func TestFastLocalClockPongCannotSealOpenExchangeMinute(t *testing.T) {
	from := fixtureMinute
	until := from.Add(time.Minute)
	localClose := until.Add(closeMargin) // Exchange time is still :58.
	s := tradeStream{
		since:   from.Add(-time.Minute),
		buckets: map[string]map[time.Time]*bucket{"KRW-BTC": {}},
	}
	first := tradeForRESTMinute(t, from)
	first.stamp = until.Add(-3 * time.Second).UnixMilli()
	first.received = localClose.Add(-time.Second)
	if err := s.add(first); err != nil {
		t.Fatal(err)
	}

	// The next exchange timestamp is observed while the early probe is in
	// flight and must not upgrade that probe's close evidence.
	ping := func(context.Context) error {
		late := first
		late.stamp = until.Add(-time.Second).UnixMilli()
		late.received = localClose.Add(time.Second)
		late.seq++
		if err := s.add(late); err != nil {
			return err
		}
		next := late
		next.stamp = until.Add(closeMargin).UnixMilli()
		next.received = localClose.Add(4 * time.Second)
		next.seq++
		return s.add(next)
	}
	if err := s.probe(t.Context(), ping); err != nil {
		t.Fatal(err)
	}
	if _, _, hasTrades, _ := s.snapshot("KRW-BTC", from, localClose); hasTrades {
		t.Fatal("early pong sealed an exchange minute before the post-close timestamp was witnessed")
	}
	if err := s.probe(t.Context(), func(context.Context) error { return nil }); err != nil {
		t.Fatal(err)
	}
	_, bar, hasTrades, awaiting := s.snapshot("KRW-BTC", from, localClose.Add(4*time.Second))
	expected := new(big.Rat).Mul(first.size, big.NewRat(2, 1))
	if !hasTrades || awaiting || bar.BaseVolume != decimal(expected) {
		t.Fatalf("expected both prior-minute trades after a probe with exchange close evidence, got %+v", bar)
	}
}

func TestRESTDoesNotCertifyQuietMinuteBeforeExchangeClose(t *testing.T) {
	from := fixtureMinute
	until := from.Add(time.Minute)
	for _, tt := range []struct {
		name   string
		date   string
		mature bool
	}{
		{"exchange minute still open", until.Add(-2 * time.Second).Format(http.TimeFormat), false},
		{"close margin just reached at response", until.Add(closeMargin).Format(http.TimeFormat), false},
		{"invalid date", "invalid", false},
		{"exchange minute settled before request", until.Add(closeMargin + 10*time.Second).Format(http.TimeFormat), true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Date", tt.date)
				io.WriteString(w, "[]")
			}))
			defer server.Close()
			client := publicClient{base: server.URL, http: server.Client()}
			rows, err := client.candles(t.Context(), "KRW-BTC", from, until)
			if tt.mature {
				if err != nil || len(rows) != 0 {
					t.Fatalf("settled quiet window should succeed: %v, %v", rows, err)
				}
			} else if err == nil {
				t.Fatal("REST certified a quiet window without proof of exchange close at request time")
			}
		})
	}
}

func TestLateSocketProofSettlesGapBeforeREST(t *testing.T) {
	from := fixtureMinute
	until := from.Add(time.Minute)
	early := until.Add(closeMargin + 2*time.Second)
	older := from.Add(-time.Minute)
	stream := tradeStream{
		since: from, buckets: map[string]map[time.Time]*bucket{"KRW-BTC": {}},
	}
	if err := stream.add(tradeForRESTMinute(t, from)); err != nil {
		t.Fatal(err)
	}
	state := marketProgress{next: from, gaps: []minuteWindow{{older, from}}}
	state.collect(&stream, "KRW-BTC", until, early)
	request, ok := nextRESTRequest(map[string]*marketProgress{"KRW-BTC": &state}, []string{"KRW-BTC"}, "", nil, false)
	if !ok || request.window != (minuteWindow{older, until}) {
		t.Fatalf("expected a REST request for both unsettled minutes, got %+v", request)
	}

	// REST remains in flight while an exchange witness finally arrives.
	witness := tradeForRESTMinute(t, until)
	witness.stamp = until.Add(closeMargin).UnixMilli()
	witness.received = until.Add(closeMargin + 4*time.Second)
	if err := stream.add(witness); err != nil {
		t.Fatal(err)
	}
	if err := stream.probe(t.Context(), func(context.Context) error { return nil }); err != nil {
		t.Fatal(err)
	}
	state.collect(&stream, "KRW-BTC", until, witness.received)
	if len(state.pending) != 1 || state.pending[0].Source != SourceWS ||
		!slices.Equal(state.gaps, []minuteWindow{{older, from}}) {
		t.Fatalf("late exchange proof did not settle the websocket minute with REST pending: %+v", state)
	}

	// The same REST response must still recover the older minute exactly once.
	state.recovered(request.window, map[time.Time]Bar{
		older: {Time: older, Source: SourceREST},
		from:  {Time: from, Source: SourceREST},
	})
	if len(state.gaps) != 0 || len(state.pending) != 2 ||
		state.pending[0].Time != from || state.pending[1].Time != older {
		t.Fatalf("overlapping REST response settled the wrong minutes: %+v", state)
	}
}

func TestLateSocketProofDoesNotReplaceSuccessfulREST(t *testing.T) {
	from := fixtureMinute
	until := from.Add(time.Minute)
	state := marketProgress{next: from}
	s := tradeStream{since: from, buckets: map[string]map[time.Time]*bucket{"KRW-BTC": {}}}
	s.add(tradeForRESTMinute(t, from))
	state.collect(&s, "KRW-BTC", until, until.Add(closeMargin+2*time.Second))
	state.recovered(minuteWindow{from, until}, map[time.Time]Bar{from: {Time: from, Source: SourceREST}})
	s.confirmProbe(until.Add(closeMargin))
	state.collect(&s, "KRW-BTC", until, until.Add(closeMargin+3*time.Second))
	if len(state.pending) != 1 || state.pending[0].Source != SourceREST || len(state.gaps) != 0 {
		t.Fatalf("successful REST settlement was replaced: %+v", state)
	}
}

func TestRESTCooldownKeepsVerificationSampleForNextTurn(t *testing.T) {
	from := fixtureMinute
	window := minuteWindow{from, from.Add(time.Minute)}
	gapped := func() map[string]*marketProgress {
		return map[string]*marketProgress{"KRW-BTC": {gaps: []minuteWindow{window}}}
	}
	sample := func() *restRequest {
		return &restRequest{market: "KRW-ETH", window: window, verify: true}
	}
	const (
		btcRequest = "KRW-BTC 1 2026-11-30T04:20:00Z"
		ethRequest = "KRW-ETH 1 2026-11-30T04:20:00Z"
	)
	// turns drives REST turns the way run does: the restState picks each
	// request, the REST worker sends it through the real client, and the
	// result is settled. Only the transport is replaced, so every request the
	// client sends is recorded by server, in order.
	turns := func(t *testing.T, server *candleServer, rest *restState, states func() map[string]*marketProgress, names []string) func() (restRequest, bool, error) {
		t.Helper()
		client := publicClient{base: restBase, http: &http.Client{Transport: server}}
		sends, results, stop := startREST(t.Context(), client.candles)
		t.Cleanup(stop)
		return func() (restRequest, bool, error) {
			req, ok := rest.next(states(), names)
			if !ok {
				t.Fatal("no REST turn")
			}
			sends <- req
			rest.dispatched(req)
			result := <-results
			return result.request, rest.finished(result.request, result.err), result.err
		}
	}

	t.Run("one 429, cooldown, then the allowed turn", func(t *testing.T) {
		server := &candleServer{date: fixtureMinute.Add(24 * time.Hour), status: []int{http.StatusTooManyRequests}, retryAfter: "2"}
		rest := restState{verification: sample()}
		turn := turns(t, server, &rest, gapped, []string{"KRW-BTC"})

		recovery, verified, err := turn()
		var status *statusError
		if recovery.verify || recovery.market != "KRW-BTC" || verified || !errors.As(err, &status) || status.status != http.StatusTooManyRequests {
			t.Fatalf("first turn = %+v verified %v err %v, want the recovery request answered 429", recovery, verified, err)
		}

		second, verified, err := turn()
		if !second.verify || second.market != "KRW-ETH" || verified || !errors.Is(err, errRESTCooldown) {
			t.Fatalf("second turn = %+v verified %v err %v, want the sample refused by cooldown", second, verified, err)
		}
		if !slices.Equal(server.requests, []string{btcRequest}) {
			t.Fatalf("cooldown turn reached HTTP: %q", server.requests)
		}
		if rest.verification == nil || !rest.preferVerification {
			t.Fatal("cooldown dropped the verification sample")
		}

		// Retry-After is 2s. After 1.1s the client has less than its one-second
		// cooldown threshold left, so the kept sample is sent.
		time.Sleep(1100 * time.Millisecond)
		kept, verified, err := turn()
		if !kept.verify || kept.market != "KRW-ETH" || !verified || err != nil {
			t.Fatalf("allowed turn = %+v verified %v err %v, want the kept sample verified", kept, verified, err)
		}
		if want := []string{btcRequest, ethRequest}; !slices.Equal(server.requests, want) {
			t.Fatalf("HTTP requests %q, want %q", server.requests, want)
		}
		if rest.verification != nil {
			t.Fatal("a verified sample was not used up")
		}
	})

	t.Run("without cooldown the sample is verified in its own turn", func(t *testing.T) {
		server := &candleServer{date: fixtureMinute.Add(24 * time.Hour)}
		rest := restState{verification: sample()}
		turn := turns(t, server, &rest, gapped, []string{"KRW-BTC"})

		recovery, verified, err := turn()
		if recovery.verify || recovery.market != "KRW-BTC" || verified || err != nil {
			t.Fatalf("first turn = %+v verified %v err %v, want the recovery request", recovery, verified, err)
		}
		second, verified, err := turn()
		if !second.verify || second.market != "KRW-ETH" || !verified || err != nil {
			t.Fatalf("second turn = %+v verified %v err %v, want the sample verified", second, verified, err)
		}
		if want := []string{btcRequest, ethRequest}; !slices.Equal(server.requests, want) {
			t.Fatalf("HTTP requests %q, want %q", server.requests, want)
		}
	})

	t.Run("a verification that was sent and failed is not sent again", func(t *testing.T) {
		server := &candleServer{date: fixtureMinute.Add(24 * time.Hour), status: []int{http.StatusTooManyRequests}, retryAfter: "2"}
		rest := restState{verification: sample()}
		noGaps := func() map[string]*marketProgress { return nil }
		turn := turns(t, server, &rest, noGaps, nil)

		sent, verified, err := turn()
		var status *statusError
		if !sent.verify || sent.market != "KRW-ETH" || verified || !errors.As(err, &status) || status.status != http.StatusTooManyRequests {
			t.Fatalf("turn = %+v verified %v err %v, want the sample answered 429", sent, verified, err)
		}
		if rest.verification != nil {
			t.Fatal("a sent verification that failed was kept for another turn")
		}
		if next, ok := rest.next(gapped(), []string{"KRW-BTC"}); ok && next.verify {
			t.Fatalf("a sent verification that failed was queued again: %+v", next)
		}
		if want := []string{ethRequest}; !slices.Equal(server.requests, want) {
			t.Fatalf("HTTP requests %q, want %q", server.requests, want)
		}
	})
}

func TestRESTCooldownBeforeRequestMakesNoHTTPRequest(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.Header().Set("Retry-After", "10")
		http.Error(w, "rate limited", http.StatusTooManyRequests)
	}))
	defer server.Close()
	client := publicClient{base: server.URL, http: server.Client()}
	from := fixtureMinute
	client.next = time.Now().Add(10 * time.Second)
	if _, err := client.candles(t.Context(), "KRW-BTC", from, from.Add(time.Minute)); !errors.Is(err, errRESTCooldown) || requests.Load() != 0 {
		t.Fatalf("cooldown error=%v requests=%d, want errRESTCooldown and no HTTP request", err, requests.Load())
	}
	client.next = time.Time{}
	if _, err := client.candles(t.Context(), "KRW-BTC", from, from.Add(time.Minute)); err == nil || errors.Is(err, errRESTCooldown) || requests.Load() != 1 {
		t.Fatalf("sent request error=%v requests=%d, want a sent HTTP failure", err, requests.Load())
	}
}
