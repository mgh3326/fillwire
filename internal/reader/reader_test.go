package reader_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/mgh3326/fillwire/internal/decode"
	"github.com/mgh3326/fillwire/internal/gokis/kis/ws"
	fillreader "github.com/mgh3326/fillwire/internal/reader"
	"github.com/mgh3326/fillwire/internal/sink"
	"github.com/mgh3326/fillwire/internal/stream"
	"github.com/mgh3326/fillwire/internal/testutil"
	"github.com/redis/go-redis/v9"
)

const kisExecutionFrame = "0|H0STCNI0|1|HTS_EXAMPLE^00000000^A123456789^0000000000^02^0^00^0^005930^3^71200^093015^0^2^2^00000^5^^0^1^Y^^10^^EXAMPLE^71500"

type fakeApproval struct {
	approvalCalls atomic.Int32
	reissueCalls  atomic.Int32
}

type fixedClock struct{ now time.Time }

func (c fixedClock) Now() time.Time { return c.now }

func (c fixedClock) After(delay time.Duration) <-chan time.Time {
	result := make(chan time.Time, 1)
	result <- c.now.Add(delay)
	return result
}

type heldRetryClock struct{ fixedClock }

func (c heldRetryClock) After(delay time.Duration) <-chan time.Time {
	if delay >= 5*time.Second {
		return make(chan time.Time)
	}
	return c.fixedClock.After(delay)
}

func (p *fakeApproval) ApprovalKey(context.Context) (string, error) {
	p.approvalCalls.Add(1)
	return "fixture", nil
}

func (p *fakeApproval) Reissue(context.Context) (string, error) {
	p.reissueCalls.Add(1)
	return "fixture-reissued", nil
}

type fakeTransport struct {
	in         chan []byte
	closed     chan struct{}
	once       sync.Once
	writes     atomic.Int32
	onWrite    func(*fakeTransport, []byte)
	subscribed chan struct{}
}

func newFakeTransport(onWrite func(*fakeTransport, []byte)) *fakeTransport {
	return &fakeTransport{
		in:         make(chan []byte, 16),
		closed:     make(chan struct{}),
		onWrite:    onWrite,
		subscribed: make(chan struct{}),
	}
}

func (t *fakeTransport) Read(ctx context.Context) ([]byte, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-t.closed:
		return nil, io.EOF
	case frame := <-t.in:
		return frame, nil
	}
}

func (t *fakeTransport) Write(_ context.Context, frame []byte) error {
	t.writes.Add(1)
	if t.onWrite != nil {
		t.onWrite(t, frame)
	}
	return nil
}

func (t *fakeTransport) WriteControl(context.Context, int, []byte) error { return nil }

func (t *fakeTransport) Close() error {
	t.once.Do(func() { close(t.closed) })
	return nil
}

func (t *fakeTransport) drop() { _ = t.Close() }

func (t *fakeTransport) push(frame string) {
	select {
	case t.in <- []byte(frame):
	case <-t.closed:
	}
}

func successfulSubscribe(t *fakeTransport, raw []byte) {
	var request struct {
		Body struct {
			Input struct {
				TRID string `json:"tr_id"`
			} `json:"input"`
		} `json:"body"`
	}
	if json.Unmarshal(raw, &request) != nil {
		return
	}
	t.push(`{"header":{"tr_id":"` + request.Body.Input.TRID + `"},"body":{"rt_cd":"0","msg_cd":"MCA00000","msg1":"SUBSCRIBE SUCCESS","output":{}}}`)
	select {
	case <-t.subscribed:
	default:
		close(t.subscribed)
	}
}

func occupiedSubscribe(t *fakeTransport, raw []byte) {
	var request struct {
		Body struct {
			Input struct {
				TRID string `json:"tr_id"`
			} `json:"input"`
		} `json:"body"`
	}
	if json.Unmarshal(raw, &request) != nil {
		return
	}
	t.push(`{"header":{"tr_id":"` + request.Body.Input.TRID + `"},"body":{"rt_cd":"1","msg_cd":"OPSP8996","msg1":"session occupied","output":{}}}`)
}

func rejectedResubscribe(t *fakeTransport, raw []byte) {
	var request struct {
		Body struct {
			Input struct {
				TRID string `json:"tr_id"`
			} `json:"input"`
		} `json:"body"`
	}
	if json.Unmarshal(raw, &request) != nil {
		return
	}
	t.push(`{"header":{"tr_id":"` + request.Body.Input.TRID + `"},"body":{"rt_cd":"1","msg_cd":"MCA99999","msg1":"subscription rejected","output":{}}}`)
}

func readerConfig(transport *fakeTransport, approval ws.ApprovalKeyProvider) fillreader.Config {
	return fillreader.Config{
		Endpoint: "live",
		HTSID:    "HTS_EXAMPLE",
		Approval: approval,
		Dialer: ws.DialerFunc(func(context.Context, string) (ws.Transport, error) {
			return transport, nil
		}),
		EventBuffer: 1,
		Clock:       fixedClock{now: time.Date(2026, time.September, 7, 9, 30, 20, 0, time.FixedZone("KST", 9*60*60))},
	}
}

func TestT1NormalPipeline(t *testing.T) {
	_, redisClient := testutil.Redis(t)
	counters := decode.NewCounters()
	queue, err := stream.New(redisClient, stream.Config{
		Key:          "fills:kis",
		MaxLen:       100,
		Group:        "fillwire-ingest",
		Consumer:     "test-consumer",
		BatchSize:    200,
		Block:        time.Millisecond,
		ClaimMinIdle: 0,
		Counters:     counters,
	})
	if err != nil {
		t.Fatal(err)
	}

	requestSeen := make(chan struct{}, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodPost {
			t.Errorf("method = %s", request.Method)
		}
		if got := request.Header.Get("X-Execution-Ledger-Ingest-Token"); got != "test-token" {
			t.Errorf("X-Execution-Ledger-Ingest-Token = %q", got)
		}
		if got := request.Header.Get("Authorization"); got != "" {
			t.Errorf("authorization = %q, want none sent", got)
		}
		body, err := io.ReadAll(request.Body)
		if err != nil {
			t.Fatal(err)
		}
		const expected = `{"fills":[{"broker":"kis","account_mode":"live","venue":"krx","instrument_type":"equity_kr","symbol":"005930","raw_symbol":"005930","side":"buy","broker_order_id":"A123456789","fill_seq":187985523,"filled_qty":"3","filled_price":"71200","filled_notional":null,"fee_amount":null,"fee_currency":"KRW","filled_at":"2026-09-07T09:30:15+09:00","currency":"KRW","correlation_id":null,"raw_payload_json":{"tr":"H0STCNI0","fields":["HTS_EXAMPLE","00000000","A123456789","0000000000","02","0","00","0","005930","3","71200","093015","0","2","2","00000","5","","0","1","Y","","10","","EXAMPLE","71500"],"received_at":"2026-09-07T09:30:20+09:00"}}],"source":"fillwire","source_run_id":null}`
		assertJSONEqual(t, []byte(expected), body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"source":"fillwire","source_run_id":null,"received":1,"accepted":1,"rejected":0,"results":[{"status":"inserted","row_id":123,"reason":null}]}`))
		requestSeen <- struct{}{}
	}))
	defer server.Close()
	ingestClient, err := sink.NewClient(sink.HTTPConfig{URL: server.URL, Token: "test-token", Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	runner, err := sink.NewRunner(queue, ingestClient, sink.Config{RetryMin: time.Millisecond, RetryMax: 5 * time.Millisecond, Factor: 2, Counters: counters})
	if err != nil {
		t.Fatal(err)
	}

	transport := newFakeTransport(successfulSubscribe)
	approval := &fakeApproval{}
	events := make(chan ws.Event, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	readerDone := make(chan error, 1)
	go func() { readerDone <- fillreader.New(readerConfig(transport, approval)).Run(ctx, events) }()
	select {
	case <-transport.subscribed:
	case <-time.After(time.Second):
		t.Fatal("reader did not subscribe")
	}
	transport.push(kisExecutionFrame)
	var event ws.Event
	select {
	case event = <-events:
	case <-time.After(time.Second):
		t.Fatal("reader did not drain execution event")
	}
	decoder := decode.New(decode.Config{AccountMode: "live", Venue: "krx", DupTrackMax: 10, Counters: counters})
	record, ok := decoder.Decode(event)
	if !ok {
		t.Fatal("valid execution was dropped")
	}
	if _, err := queue.Enqueue(ctx, record); err != nil {
		t.Fatal(err)
	}

	runnerDone := make(chan error, 1)
	go func() { runnerDone <- runner.Run(ctx) }()
	select {
	case <-requestSeen:
	case <-time.After(time.Second):
		t.Fatal("ingest request not received")
	}
	waitPending(t, redisClient, "fills:kis", "fillwire-ingest", 0)
	if snapshot := counters.Snapshot(); snapshot.XAdded != 1 || snapshot.XAcked != 1 {
		t.Fatalf("counters = %+v, want one XADD and one XACK", snapshot)
	}
	cancel()
	if err := <-readerDone; err != nil {
		t.Fatalf("reader returned %v", err)
	}
	if err := <-runnerDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("runner returned %v, want context cancellation", err)
	}
}

func TestT7SessionOccupied(t *testing.T) {
	transport := newFakeTransport(occupiedSubscribe)
	logger, logs := readerJSONLogger()
	cfg := readerConfig(transport, &fakeApproval{})
	cfg.Logger = logger
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	err := fillreader.New(cfg).Run(ctx, make(chan ws.Event, 1))
	if !errors.Is(err, ws.ErrSessionOccupied) {
		t.Fatalf("error = %v, want ErrSessionOccupied", err)
	}
	if got := fillreader.ProcessExitCode(err); got != fillreader.ExitCodeSessionOccupied {
		t.Fatalf("exit code = %d, want %d", got, fillreader.ExitCodeSessionOccupied)
	}
	if got := transport.writes.Load(); got != 1 {
		t.Fatalf("subscribe writes = %d, want 1 (no retry)", got)
	}
	if got := readerLogMessageCount(t, logs.String(), "KIS websocket initial subscription active"); got != 0 {
		t.Fatalf("initial subscription events = %d, want 0 after failed subscription", got)
	}
}

func TestT18ReconnectSessionOccupiedStopsReader(t *testing.T) {
	first := newFakeTransport(successfulSubscribe)
	second := newFakeTransport(occupiedSubscribe)
	approval := &fakeApproval{}
	var dials atomic.Int32
	cfg := readerConfig(first, approval)
	cfg.Dialer = ws.DialerFunc(func(context.Context, string) (ws.Transport, error) {
		switch dials.Add(1) {
		case 1:
			return first, nil
		case 2:
			return second, nil
		default:
			return nil, errors.New("unexpected additional KIS dial")
		}
	})

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	events := make(chan ws.Event, 1)
	done := make(chan error, 1)
	go func() { done <- fillreader.New(cfg).Run(ctx, events) }()
	select {
	case <-first.subscribed:
	case <-time.After(time.Second):
		t.Fatal("initial KIS subscription did not complete")
	}
	first.push(kisExecutionFrame)
	select {
	case <-events:
	case <-time.After(time.Second):
		t.Fatal("initial execution was not delivered")
	}
	first.drop()

	select {
	case err := <-done:
		if !errors.Is(err, ws.ErrSessionOccupied) {
			t.Fatalf("Reader.Run error = %v, want reconnect ErrSessionOccupied", err)
		}
		if got := fillreader.ProcessExitCode(err); got != fillreader.ExitCodeSessionOccupied {
			t.Fatalf("exit code = %d, want %d", got, fillreader.ExitCodeSessionOccupied)
		}
	case <-time.After(time.Second):
		t.Fatal("Reader.Run stayed alive after reconnect OPSP8996")
	}
	if got := dials.Load(); got != 2 {
		t.Fatalf("KIS dials = %d, want initial plus one reconnect", got)
	}
	if got := second.writes.Load(); got != 1 {
		t.Fatalf("reconnect subscribe writes = %d, want 1", got)
	}
}

func TestT25WebsocketLifecycleObservations(t *testing.T) {
	first := newFakeTransport(successfulSubscribe)
	releaseSecond := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseSecond) }) }
	t.Cleanup(release)
	second := newFakeTransport(func(transport *fakeTransport, raw []byte) {
		<-releaseSecond
		successfulSubscribe(transport, raw)
	})
	approval := &fakeApproval{}
	logger, logs := readerJSONLogger()
	var dials atomic.Int32
	var subscribedCalls, reconnectedCalls atomic.Int32
	cfg := readerConfig(first, approval)
	cfg.Logger = logger
	cfg.OnSubscribed = func() { subscribedCalls.Add(1) }
	cfg.OnReconnected = func() { reconnectedCalls.Add(1) }
	cfg.Dialer = ws.DialerFunc(func(context.Context, string) (ws.Transport, error) {
		switch dials.Add(1) {
		case 1:
			return first, nil
		case 2:
			return second, nil
		default:
			return nil, errors.New("unexpected additional KIS dial")
		}
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- fillreader.New(cfg).Run(ctx, make(chan ws.Event, 1)) }()
	select {
	case <-first.subscribed:
	case <-time.After(time.Second):
		t.Fatal("initial KIS subscription did not complete")
	}
	waitReaderLogMessage(t, logs, "KIS websocket initial subscription active", 1)
	if got, re := subscribedCalls.Load(), reconnectedCalls.Load(); got != 1 || re != 0 {
		t.Fatalf("after initial subscription OnSubscribed=%d OnReconnected=%d, want 1 and 0", got, re)
	}
	first.drop()
	select {
	case <-second.subscribed:
		t.Fatal("reconnect subscription completed before its release")
	case <-time.After(time.Millisecond * 10):
	}
	waitReaderLogMessage(t, logs, "KIS websocket reconnect attempted", 1)
	if got := readerLogMessageCount(t, logs.String(), "KIS websocket reconnect callback observed"); got != 0 {
		t.Fatalf("reconnect success events before resubscribe = %d, want 0", got)
	}
	if got := reconnectedCalls.Load(); got != 0 {
		t.Fatalf("OnReconnected before resubscribe = %d, want 0", got)
	}
	release()
	select {
	case <-second.subscribed:
	case <-time.After(time.Second):
		t.Fatal("reconnect KIS subscription did not complete")
	}
	waitReaderLogMessage(t, logs, "KIS websocket reconnect callback observed", 1)
	if got, re := subscribedCalls.Load(), reconnectedCalls.Load(); got != 1 || re != 1 {
		t.Fatalf("after reconnect OnSubscribed=%d OnReconnected=%d, want 1 and 1", got, re)
	}

	if got := readerLogMessageCount(t, logs.String(), "KIS websocket initial subscription active"); got != 1 {
		t.Fatalf("initial subscription events = %d, want 1", got)
	}
	if got := readerLogMessageCount(t, logs.String(), "KIS websocket reconnect attempted"); got != 1 {
		t.Fatalf("reconnect attempt events = %d, want 1", got)
	}
	if got := readerLogMessageCount(t, logs.String(), "KIS websocket reconnect callback observed"); got != 1 {
		t.Fatalf("reconnect callback observation events = %d, want 1", got)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("reader returned %v", err)
	}
	if got := dials.Load(); got != 2 {
		t.Fatalf("KIS dials = %d, want initial plus one reconnect", got)
	}
}

func TestT26WebsocketReconnectAttemptObservedWhenDialFails(t *testing.T) {
	first := newFakeTransport(successfulSubscribe)
	approval := &fakeApproval{}
	logger, logs := readerJSONLogger()
	redialEntered := make(chan struct{}, 1)
	var dials atomic.Int32
	cfg := readerConfig(first, approval)
	cfg.Logger = logger
	cfg.Dialer = ws.DialerFunc(func(ctx context.Context, _ string) (ws.Transport, error) {
		switch dials.Add(1) {
		case 1:
			return first, nil
		case 2:
			redialEntered <- struct{}{}
			<-ctx.Done()
			return nil, ctx.Err()
		default:
			return nil, errors.New("unexpected additional KIS dial")
		}
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- fillreader.New(cfg).Run(ctx, make(chan ws.Event, 1)) }()
	select {
	case <-first.subscribed:
	case <-time.After(time.Second):
		t.Fatal("initial KIS subscription did not complete")
	}
	waitReaderLogMessage(t, logs, "KIS websocket initial subscription active", 1)
	first.drop()
	select {
	case <-redialEntered:
	case <-time.After(time.Second):
		t.Fatal("failed reconnect dial was not attempted")
	}
	waitReaderLogMessage(t, logs, "KIS websocket reconnect attempted", 1)
	if got := readerLogMessageCount(t, logs.String(), "KIS websocket reconnect callback observed"); got != 0 {
		t.Fatalf("reconnect callback observation events after failed dial = %d, want 0", got)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("reader returned %v", err)
	}
	if got := dials.Load(); got != 2 {
		t.Fatalf("KIS dials = %d, want initial plus failed reconnect", got)
	}
}

func TestT27WebsocketReconnectCallbackObservedAfterRejectedResubscribe(t *testing.T) {
	first := newFakeTransport(successfulSubscribe)
	rejectionSeen := make(chan struct{}, 1)
	second := newFakeTransport(func(transport *fakeTransport, raw []byte) {
		rejectedResubscribe(transport, raw)
		select {
		case rejectionSeen <- struct{}{}:
		default:
		}
	})
	approval := &fakeApproval{}
	logger, logs := readerJSONLogger()
	var dials atomic.Int32
	cfg := readerConfig(first, approval)
	cfg.Clock = heldRetryClock{cfg.Clock.(fixedClock)}
	cfg.Logger = logger
	cfg.Dialer = ws.DialerFunc(func(context.Context, string) (ws.Transport, error) {
		switch dials.Add(1) {
		case 1:
			return first, nil
		case 2:
			return second, nil
		default:
			return nil, errors.New("unexpected additional KIS dial")
		}
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- fillreader.New(cfg).Run(ctx, make(chan ws.Event, 1)) }()
	select {
	case <-first.subscribed:
	case <-time.After(time.Second):
		t.Fatal("initial KIS subscription did not complete")
	}
	waitReaderLogMessage(t, logs, "KIS websocket initial subscription active", 1)
	first.drop()
	waitReaderLogMessage(t, logs, "KIS websocket reconnect attempted", 1)
	waitReaderLogMessage(t, logs, "KIS websocket reconnect callback observed", 1)
	select {
	case <-rejectionSeen:
	case <-time.After(time.Second):
		t.Fatal("rejected resubscribe was not exercised")
	}

	if got := readerLogMessageCount(t, logs.String(), "KIS websocket reconnect attempted"); got != 1 {
		t.Fatalf("reconnect attempt events = %d, want 1", got)
	}
	if got := readerLogMessageCount(t, logs.String(), "KIS websocket reconnect callback observed"); got != 1 {
		t.Fatalf("reconnect callback observation events = %d, want 1", got)
	}
	if got := readerLogMessageCount(t, logs.String(), "KIS websocket reconnect succeeded"); got != 0 {
		t.Fatalf("legacy reconnect success events = %d, want 0", got)
	}
	if strings.Contains(logs.String(), "MCA99999") {
		t.Fatalf("rejection code leaked into lifecycle logs: %q", logs.String())
	}

	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "execution subscription restore failed") {
			t.Fatalf("reader returned %v, want the failed execution restore", err)
		}
	case <-time.After(time.Second):
		t.Fatal("failed execution restore did not reach the reader owner")
	}
	if got := dials.Load(); got != 2 {
		t.Fatalf("KIS dials = %d, want initial plus one reconnect", got)
	}
}

func TestT10Backpressure(t *testing.T) {
	transport := newFakeTransport(successfulSubscribe)
	out := make(chan ws.Event, 1)
	out <- ws.Event{TR: "already-buffered"}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- fillreader.New(readerConfig(transport, &fakeApproval{})).Run(ctx, out) }()
	select {
	case <-transport.subscribed:
	case <-time.After(time.Second):
		t.Fatal("reader did not subscribe")
	}
	transport.push(kisExecutionFrame)
	time.Sleep(25 * time.Millisecond)
	select {
	case err := <-done:
		t.Fatalf("reader returned while output was full: %v", err)
	default:
	}
	<-out // release the bounded channel rather than dropping the event
	select {
	case event := <-out:
		if !bytes.Equal(event.Raw, []byte(kisExecutionFrame)) {
			t.Fatalf("delivered raw event = %q", event.Raw)
		}
	case <-time.After(time.Second):
		t.Fatal("blocked event was not delivered after capacity was freed")
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("reader returned %v", err)
	}
}

func TestT11ApprovalProvider(t *testing.T) {
	mini, client := testutil.Redis(t)
	fallback := &fakeApproval{}
	provider, err := fillreader.NewApprovalProvider(client, fallback)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := client.Set(ctx, "kis:websocket:approval_key", "cached-fixture", 23*time.Hour).Err(); err != nil {
		t.Fatal(err)
	}
	key, err := provider.ApprovalKey(ctx)
	if err != nil || key != "cached-fixture" {
		t.Fatalf("cache hit = %q, %v", key, err)
	}
	if fallback.reissueCalls.Load() != 0 {
		t.Fatal("cache hit issued REST request")
	}
	mini.Del("kis:websocket:approval_key")
	key, err = provider.ApprovalKey(ctx)
	if err != nil || key != "fixture-reissued" {
		t.Fatalf("cache miss = %q, %v", key, err)
	}
	if fallback.reissueCalls.Load() != 1 {
		t.Fatalf("REST issue calls = %d, want 1", fallback.reissueCalls.Load())
	}
	if ttl := mini.TTL("kis:websocket:approval_key"); ttl != fillreader.ApprovalCacheTTL {
		t.Fatalf("cache TTL = %s, want 23h", ttl)
	}
}

func TestCacheOnlyApprovalHitInitialSubscription(t *testing.T) {
	mini, redisClient := testutil.Redis(t)
	fallback := &fakeApproval{}
	logger, logs := readerJSONLogger()
	provider, err := fillreader.NewApprovalProviderWithMode(redisClient, fallback, fillreader.ApprovalModeCacheOnly, logger)
	if err != nil {
		t.Fatal(err)
	}
	if err := mini.Set("kis:websocket:approval_key", "cached-synthetic-key"); err != nil {
		t.Fatal(err)
	}
	transport := newFakeTransport(successfulSubscribe)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	cfg := readerConfig(transport, provider)
	cfg.Logger = logger
	go func() { done <- fillreader.New(cfg).Run(ctx, make(chan ws.Event, 1)) }()
	select {
	case <-transport.subscribed:
	case <-time.After(time.Second):
		t.Fatal("cache-only reader did not complete its initial subscription")
	}
	waitReaderLogMessage(t, logs, "KIS websocket initial subscription active", 1)
	if got := fallback.approvalCalls.Load(); got != 0 {
		t.Fatalf("REST approval calls on cache hit = %d, want 0", got)
	}
	if got := fallback.reissueCalls.Load(); got != 0 {
		t.Fatalf("REST reissue calls on cache hit = %d, want 0", got)
	}
	if got, err := mini.Get("kis:websocket:approval_key"); err != nil || got != "cached-synthetic-key" {
		t.Fatalf("cached approval after subscription = %q, %v", got, err)
	}
	if strings.Contains(logs.String(), "cached-synthetic-key") {
		t.Fatalf("approval key leaked into lifecycle logs: %q", logs.String())
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("cache-only reader returned %v", err)
	}
}

func TestCacheOnlyApprovalProviderFailuresStayPermanent(t *testing.T) {
	tests := []struct {
		name  string
		setup func(*miniredis.Miniredis)
	}{
		{name: "miss", setup: func(*miniredis.Miniredis) {}},
		{name: "empty", setup: func(mini *miniredis.Miniredis) { mini.Set("kis:websocket:approval_key", "") }},
		{name: "redis error", setup: func(mini *miniredis.Miniredis) { mini.SetError("ERR synthetic redis failure") }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			mini := miniredis.RunT(t)
			test.setup(mini)
			redisClient := redis.NewClient(&redis.Options{Addr: mini.Addr()})
			t.Cleanup(func() { _ = redisClient.Close() })
			fallback := &fakeApproval{}
			provider, err := fillreader.NewApprovalProviderWithMode(redisClient, fallback, fillreader.ApprovalModeCacheOnly)
			if err != nil {
				t.Fatal(err)
			}
			want := fillreader.ErrCacheOnlyApprovalUnavailable
			if test.name == "redis error" {
				want = fillreader.ErrApprovalUnavailable
			}
			if key, err := provider.ApprovalKey(context.Background()); key != "" || !errors.Is(err, want) {
				t.Fatalf("cache-only %s ApprovalKey = %q, %v, want %v", test.name, key, err, want)
			}
			if key, err := provider.Reissue(context.Background()); key != "" || !errors.Is(err, fillreader.ErrCacheOnlyApprovalUnavailable) {
				t.Fatalf("cache-only %s Reissue = %q, %v, want named permanent failure", test.name, key, err)
			}
			if got := fallback.approvalCalls.Load(); got != 0 {
				t.Fatalf("cache-only %s REST approval calls = %d, want 0", test.name, got)
			}
			if got := fallback.reissueCalls.Load(); got != 0 {
				t.Fatalf("cache-only %s REST reissue calls = %d, want 0", test.name, got)
			}
		})
	}
}

type logCapture struct {
	mu   sync.Mutex
	data bytes.Buffer
}

func (c *logCapture) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.data.Write(p)
}

func (c *logCapture) String() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.data.String()
}

func readerJSONLogger() (*slog.Logger, *logCapture) {
	logs := &logCapture{}
	return slog.New(slog.NewJSONHandler(logs, nil)), logs
}

func readerLogRecords(t *testing.T, raw string) []map[string]any {
	t.Helper()
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	lines := strings.Split(strings.TrimSpace(raw), "\n")
	records := make([]map[string]any, 0, len(lines))
	for _, line := range lines {
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("invalid JSON log record %q: %v", line, err)
		}
		records = append(records, record)
	}
	return records
}

func readerLogMessageCount(t *testing.T, raw, message string) int {
	t.Helper()
	count := 0
	for _, record := range readerLogRecords(t, raw) {
		if record["msg"] == message {
			count++
		}
	}
	return count
}

func waitReaderLogMessage(t *testing.T, logs *logCapture, message string, want int) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if got := readerLogMessageCount(t, logs.String(), message); got >= want {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("log message %q count = %d, want at least %d; logs=%q", message, readerLogMessageCount(t, logs.String(), message), want, logs.String())
}

func assertJSONEqual(t *testing.T, want, got []byte) {
	t.Helper()
	var wantValue any
	var gotValue any
	if err := json.Unmarshal(want, &wantValue); err != nil {
		t.Fatalf("bad expected JSON: %v", err)
	}
	if err := json.Unmarshal(got, &gotValue); err != nil {
		t.Fatalf("bad actual JSON: %v", err)
	}
	if !reflect.DeepEqual(wantValue, gotValue) {
		t.Fatalf("request JSON mismatch\nwant: %s\n got: %s", want, got)
	}
}

func waitPending(t *testing.T, client *redis.Client, key, group string, want int64) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		pending, err := client.XPending(context.Background(), key, group).Result()
		if err == nil && pending.Count == want {
			return
		}
		time.Sleep(time.Millisecond)
	}
	pending, err := client.XPending(context.Background(), key, group).Result()
	t.Fatalf("pending = %+v, %v; want %d", pending, err, want)
}

func TestBookSubscriptionSharesExecutionSession(t *testing.T) {
	data, err := os.ReadFile("../exec/sim/testdata/sim.evidence.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	var frame struct {
		Raw string `json:"raw"`
	}
	if err := json.Unmarshal([]byte(strings.Split(string(data), "\n")[1]), &frame); err != nil {
		t.Fatal(err)
	}
	transport := newFakeTransport(func(tr *fakeTransport, raw []byte) {
		successfulSubscribe(tr, raw)
		if bytes.Contains(raw, []byte("H0STASP0")) {
			tr.push(frame.Raw)
			tr.push(kisExecutionFrame)
		}
	})
	cfg := readerConfig(transport, &fakeApproval{})
	cfg.BookSymbols = []string{"005930"}
	books := make(chan ws.Event, 1)
	cfg.OnBook = func(ev ws.Event) { books <- ev }
	var dials atomic.Int32
	cfg.Dialer = ws.DialerFunc(func(context.Context, string) (ws.Transport, error) { dials.Add(1); return transport, nil })
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	out := make(chan ws.Event, 2)
	done := make(chan error, 1)
	go func() { done <- fillreader.New(cfg).Run(ctx, out) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	select {
	case ev := <-books:
		if ev.TR != "H0STASP0" {
			t.Fatal("wrong book event")
		}
	case <-ctx.Done():
		t.Fatal("book not routed")
	}
	select {
	case ev := <-out:
		if ev.TR != ws.TRExecutionLive {
			t.Fatalf("book leaked to fills: %+v", ev)
		}
	case <-ctx.Done():
		t.Fatal("fills not delivered")
	}
	if dials.Load() != 1 || transport.writes.Load() != 2 {
		t.Fatalf("dials %d subscriptions %d", dials.Load(), transport.writes.Load())
	}
}

// Futures trade frames go to OnFutures on the fills connection and never to
// the fills channel.
func TestFuturesTradesNeverReachTheFillsChannel(t *testing.T) {
	transport := newFakeTransport(func(tr *fakeTransport, raw []byte) {
		successfulSubscribe(tr, raw)
		if bytes.Contains(raw, []byte(ws.TRExecutionLive)) {
			tr.push("0|H0IFCNT0|001|A01612^090005^0^0^0^400.10^0^0^0^1^1")
			tr.push("0|H0MFCNT0|001|A01612^180005^0^0^0^400.10^0^0^0^1^1")
			tr.push(kisExecutionFrame)
		}
	})
	cfg := readerConfig(transport, &fakeApproval{})
	futures := make(chan ws.Event, 2)
	cfg.OnFutures = func(ev ws.Event) { futures <- ev }
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	out := make(chan ws.Event, 3)
	done := make(chan error, 1)
	go func() { done <- fillreader.New(cfg).Run(ctx, out) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	select {
	case ev := <-out:
		if ev.TR != ws.TRExecutionLive {
			t.Fatalf("fills path received %q", ev.TR)
		}
	case <-ctx.Done():
		t.Fatal("fills not delivered")
	}
	// The socket is read in order: both futures frames were routed before the
	// fill arrived.
	if len(futures) != 2 || (<-futures).TR != "H0IFCNT0" || (<-futures).TR != "H0MFCNT0" {
		t.Fatal("futures frames not routed to OnFutures")
	}
}

// Auction and NXT book frames go to OnTape on the fills connection.
func TestTapeFramesNeverReachTheFillsChannel(t *testing.T) {
	transport := newFakeTransport(func(tr *fakeTransport, raw []byte) {
		successfulSubscribe(tr, raw)
		if bytes.Contains(raw, []byte(ws.TRExecutionLive)) {
			tr.push("0|H0STANC0|001|005930^085959^71000")
			tr.push("0|H0NXANC0|001|005930^085959^71000")
			tr.push("0|H0NXASP0|001|005930^084959^0")
			tr.push(kisExecutionFrame)
		}
	})
	cfg := readerConfig(transport, &fakeApproval{})
	tape := make(chan ws.Event, 3)
	cfg.OnTape = func(ev ws.Event) { tape <- ev }
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	out := make(chan ws.Event, 3)
	done := make(chan error, 1)
	go func() { done <- fillreader.New(cfg).Run(ctx, out) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	select {
	case ev := <-out:
		if ev.TR != ws.TRExecutionLive {
			t.Fatalf("fills path received %q", ev.TR)
		}
	case <-ctx.Done():
		t.Fatal("fills not delivered")
	}
	if len(tape) != 3 || (<-tape).TR != "H0STANC0" || (<-tape).TR != "H0NXANC0" || (<-tape).TR != "H0NXASP0" {
		t.Fatal("tape frames not routed to OnTape")
	}
}

// A promoted quote lane adds its subscriptions on the fills connection: one
// dial, and fills keep flowing to out while H0STCNT0 frames go to OnQuote.
func TestPromotedQuoteSubscriptionsShareExecutionSession(t *testing.T) {
	const tradeFrame = "0|H0STCNT0|001|005930^090005^71000^0^0^0^0^0^0^0^0^0^10^10^0^0^0^0^0^0^0^1^0^0^0^0^0^0^0^0^0^0^0^0^0^0^0^0^0^0^0^0^0^0^0^0^0\n"
	transport := newFakeTransport(func(tr *fakeTransport, raw []byte) {
		successfulSubscribe(tr, raw)
		if bytes.Contains(raw, []byte("H0STASP0")) {
			tr.push(tradeFrame)
			tr.push(kisExecutionFrame)
		}
	})
	var dials atomic.Int32
	cfg := readerConfig(transport, &fakeApproval{})
	cfg.Dialer = ws.DialerFunc(func(context.Context, string) (ws.Transport, error) {
		dials.Add(1)
		return transport, nil
	})
	var attach atomic.Int32
	cfg.OnSession = func(ctx context.Context, s fillreader.Session) {
		attach.Add(1)
		if err := s.Subscribe(ctx, ws.TRQuotePrice, "005930"); err != nil {
			t.Errorf("promoted trade subscribe: %v", err)
		}
		if err := s.Subscribe(ctx, ws.TRQuoteBook, "005930"); err != nil {
			t.Errorf("promoted book subscribe: %v", err)
		}
		// The promoted book frame arrives before the fills frame above.
		transport.push(tradeFrame)
	}
	quotes := make(chan ws.Event, 2)
	cfg.OnQuote = func(ev ws.Event) { quotes <- ev }

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	out := make(chan ws.Event, 2)
	done := make(chan error, 1)
	go func() { done <- fillreader.New(cfg).Run(ctx, out) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	select {
	case ev := <-quotes:
		if ev.TR != ws.TRQuotePrice {
			t.Fatalf("promoted event TR = %q", ev.TR)
		}
	case <-ctx.Done():
		t.Fatal("promoted tick not routed")
	}
	select {
	case ev := <-out:
		if ev.TR != ws.TRExecutionLive {
			t.Fatalf("fills path received %q", ev.TR)
		}
	case <-ctx.Done():
		t.Fatal("fills stopped flowing")
	}
	if dials.Load() != 1 {
		t.Fatalf("dials = %d, want exactly one connection", dials.Load())
	}
	if attach.Load() != 1 {
		t.Fatalf("OnSession calls = %d, want 1", attach.Load())
	}
	// fills 1 + promoted trade 1 + promoted book 1.
	if writes := transport.writes.Load(); writes != 3 {
		t.Fatalf("subscription frames = %d, want 3 on the one session", writes)
	}
}

// OnSession waits for server ACKs; a blocked one must not stop fills. On the
// previous head the hook ran in front of the drain loop, so no fill arrived
// until it returned.
func TestBlockedOnSessionDoesNotStallFills(t *testing.T) {
	transport := newFakeTransport(func(tr *fakeTransport, raw []byte) {
		successfulSubscribe(tr, raw)
		if bytes.Contains(raw, []byte(ws.TRExecutionLive)) {
			tr.push(kisExecutionFrame)
		}
	})
	cfg := readerConfig(transport, &fakeApproval{})
	release := make(chan struct{})
	attached := make(chan struct{})
	var attach atomic.Int32
	cfg.OnSession = func(context.Context, fillreader.Session) {
		attach.Add(1)
		close(attached)
		<-release
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	out := make(chan ws.Event, 1)
	done := make(chan error, 1)
	go func() { done <- fillreader.New(cfg).Run(ctx, out) }()
	defer func() {
		close(release)
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	select {
	case ev := <-out:
		if ev.TR != ws.TRExecutionLive {
			t.Fatalf("event TR = %q", ev.TR)
		}
	case <-ctx.Done():
		t.Fatal("fills stopped while OnSession was blocked")
	}
	select {
	case <-attached:
	case <-time.After(2 * time.Second):
		t.Fatal("OnSession never started")
	}
	if attach.Load() != 1 {
		t.Fatalf("OnSession calls = %d, want 1", attach.Load())
	}
}
