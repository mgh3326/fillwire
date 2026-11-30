package upbitminute

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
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
		trade, err := decodeTrade(frame, fixtureMinute.Add(time.Duration(i)*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		s.add(trade)
	}
	_, bar, ok, _ := s.snapshot("KRW-XRP", fixtureMinute, fixtureMinute.Add(time.Minute+closeMargin))
	want := Bar{
		Market: "KRW-XRP", Time: fixtureMinute, Open: "1273", High: "1273", Low: "1272",
		Close: "1272", BaseVolume: "5358.98854325", QuoteVolume: "6818708.08514731",
		ReceivedAt: fixtureMinute.Add(time.Minute + closeMargin), Source: SourceWS,
	}
	if !ok || bar != want {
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
	logger := slog.New(slog.DiscardHandler)
	ctx := t.Context()
	state := marketProgress{next: from}
	err = state.reconcile(ctx, &s, client.candles, sink, logger, "KRW-BTC", until, until.Add(closeMargin), true)
	if err != nil || state.next != fixtureMinute.Add(-time.Minute) || len(written) != 5 {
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
	err = state.reconcile(ctx, &s, client.candles, sink, logger, "KRW-BTC", until, until.Add(closeMargin), true)
	if err != nil || state.next != until || requestCount != 2 || len(written) != 5 {
		t.Fatalf("quiet minute cursor=%s, rows=%d, REST requests=%d, err=%v", state.next, len(written), requestCount, err)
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
	fetch := func(context.Context, string, time.Time, time.Time) (map[time.Time]Bar, error) {
		t.Fatal("complete websocket minute should use websocket aggregation")
		return nil, nil
	}
	failure := errors.New("sink unavailable")
	sink := func(context.Context, Bar) error { return failure }
	now := until.Add(closeMargin)
	logger := slog.New(slog.DiscardHandler)
	state := marketProgress{next: from}
	err := state.reconcile(t.Context(), &s, fetch, sink, logger, "KRW-BTC", until, now, false)
	if state.next != from || !errors.Is(err, failure) {
		t.Fatalf("failed write advanced cursor to %s, error %v", state.next, err)
	}
	s.since = time.Time{} // A reconnect cannot discard an already observed bar.
	err = state.reconcile(t.Context(), &s, fetch, func(_ context.Context, b Bar) error {
		if b.Source != SourceWS || b.Time != from {
			t.Errorf("unexpected retried bar %+v", b)
		}
		return nil
	}, logger, "KRW-BTC", until, now, false)
	if state.next != until || err != nil {
		t.Fatalf("retried write ended at %s, error %v", state.next, err)
	}
}

func TestRecordedFrameReadOverWebSocket(t *testing.T) {
	frame := tradeFrames(t)[0]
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
	requests := 0
	fetch := func(_ context.Context, market string, start, end time.Time) (map[time.Time]Bar, error) {
		requests++
		if market != "KRW-BTC" || start != from || end != until {
			t.Errorf("unexpected recovery window %s [%s, %s)", market, start, end)
		}
		return map[time.Time]Bar{start: {Source: SourceREST, BaseVolume: "123"}}, nil
	}
	writes := 0
	sink := func(_ context.Context, b Bar) error {
		writes++
		if b.Source != SourceREST || b.BaseVolume != "123" {
			t.Errorf("unconfirmed websocket bucket was used: %+v", b)
		}
		return nil
	}
	logger := slog.New(slog.DiscardHandler)
	if err := state.reconcile(t.Context(), &s, fetch, sink, logger, "KRW-BTC", until, eligible, false); err != nil ||
		state.next != from || requests != 0 || writes != 0 {
		t.Fatalf("minute finalized while awaiting socket proof: cursor %s, fetches %d, writes %d, error %v",
			state.next, requests, writes, err)
	}
	if err := state.reconcile(t.Context(), &s, fetch, sink, logger, "KRW-BTC", until, eligible.Add(2*time.Second), false); err != nil ||
		state.next != until || requests != 1 || writes != 1 {
		t.Fatalf("unconfirmed minute was not recovered: cursor %s, fetches %d, writes %d, error %v",
			state.next, requests, writes, err)
	}
}
