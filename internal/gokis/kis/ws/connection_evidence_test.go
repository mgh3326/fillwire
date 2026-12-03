package ws_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/mgh3326/fillwire/internal/gokis/kis/ws"
)

type evidenceClock struct {
	mu   sync.Mutex
	at   time.Time
	wake chan time.Time
}

func (c *evidenceClock) Now() time.Time                       { c.mu.Lock(); defer c.mu.Unlock(); return c.at }
func (c *evidenceClock) After(time.Duration) <-chan time.Time { return c.wake }
func (c *evidenceClock) advance(d time.Duration) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.at = c.at.Add(d)
	return c.at
}

func TestConnectionEvidenceTracksFramesAndSocketReplacement(t *testing.T) {
	clock := &evidenceClock{at: time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC), wake: make(chan time.Time, 1)}
	server := newServer()
	conn := dialTest(t, ws.Config{Approval: &staticProvider{key: "k"}, Dialer: server, Clock: clock})
	evidence, ok := any(conn).(interface{ ConnectionEvidence() (bool, time.Time) })
	if !ok {
		t.Fatal("socket does not expose connection and frame receipt evidence")
	}
	wait := func(connected bool, at time.Time) {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			gotConnected, gotAt := evidence.ConnectionEvidence()
			if gotConnected == connected && gotAt.Equal(at) {
				return
			}
			time.Sleep(time.Millisecond)
		}
		gotConnected, gotAt := evidence.ConnectionEvidence()
		t.Fatalf("evidence = (%v, %v), want (%v, %v)", gotConnected, gotAt, connected, at)
	}
	wait(true, time.Time{})
	socket := server.conn(t, 0)
	for _, frame := range []string{okAck(ws.TRQuotePrice, ""), fixture(t, "ws-pingpong.json"), "invalid", fixture(t, "ws-market-data.json")} {
		at := clock.advance(time.Second)
		socket.push(frame)
		wait(true, at)
	}
	last := clock.Now()
	socket.drop()
	wait(false, last)
	clock.wake <- clock.Now()
	server.conn(t, 1)
	wait(true, time.Time{})
	at := clock.advance(time.Second)
	server.conn(t, 1).push(fixture(t, "ws-pingpong.json"))
	wait(true, at)
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	wait(false, at)
}

func TestConnectionEvidenceIncludesWebSocketPing(t *testing.T) {
	clock := &evidenceClock{at: time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC), wake: make(chan time.Time, 1)}
	accepted := make(chan *websocket.Conn, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		socket, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
		if err != nil {
			return
		}
		defer socket.CloseNow()
		accepted <- socket
		for {
			if _, _, err := socket.Read(r.Context()); err != nil {
				return
			}
		}
	}))
	t.Cleanup(server.Close)
	redirected := ws.DialerFunc(func(ctx context.Context, _ string) (ws.Transport, error) {
		return ws.NewDialer().Dial(ctx, wsAddr(server))
	})
	conn := dialTest(t, ws.Config{Approval: &staticProvider{key: "k"}, Dialer: redirected, Clock: clock})
	evidence := any(conn).(interface{ ConnectionEvidence() (bool, time.Time) })
	socket := <-accepted
	at := clock.advance(time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- socket.Ping(ctx) }()
	if err := <-done; err != nil {
		t.Fatalf("websocket ping: %v", err)
	}
	if connected, got := evidence.ConnectionEvidence(); !connected || !got.Equal(at) {
		t.Fatalf("ping receipt evidence = (%v, %v), want (true, %v)", connected, got, at)
	}
	at = clock.advance(time.Second)
	closed := make(chan error, 1)
	go func() { closed <- socket.Close(websocket.StatusNormalClosure, "") }()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		connected, got := evidence.ConnectionEvidence()
		if !connected && got.Equal(at) {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if connected, got := evidence.ConnectionEvidence(); connected || !got.Equal(at) {
		t.Fatalf("close receipt evidence = (%v, %v), want (false, %v)", connected, got, at)
	}
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
}

type observedTransport struct {
	ws.Transport
	mu       sync.Mutex
	observer func(bool)
}

func (t *observedTransport) SetFrameObserver(observer func(bool)) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.observer = observer
}

func (t *observedTransport) report(closed bool) {
	t.mu.Lock()
	observer := t.observer
	t.mu.Unlock()
	observer(closed)
}

func TestConnectionEvidenceIgnoresOldSocketCallbacks(t *testing.T) {
	clock := &evidenceClock{at: time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC), wake: make(chan time.Time, 1)}
	server := newServer()
	sockets := make(chan *observedTransport, 2)
	dialer := ws.DialerFunc(func(ctx context.Context, endpoint string) (ws.Transport, error) {
		transport, err := server.Dial(ctx, endpoint)
		if err != nil {
			return nil, err
		}
		socket := &observedTransport{Transport: transport}
		sockets <- socket
		return socket, nil
	})
	conn := dialTest(t, ws.Config{Approval: &staticProvider{key: "k"}, Dialer: dialer, Clock: clock})
	first := <-sockets
	clock.advance(time.Second)
	first.report(false)
	server.conn(t, 0).drop()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if connected, _ := conn.ConnectionEvidence(); !connected {
			break
		}
		time.Sleep(time.Millisecond)
	}
	clock.wake <- clock.Now()
	second := <-sockets
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if connected, at := conn.ConnectionEvidence(); connected && at.IsZero() {
			break
		}
		time.Sleep(time.Millisecond)
	}
	clock.advance(time.Second)
	first.report(false)
	if connected, at := conn.ConnectionEvidence(); !connected || !at.IsZero() {
		t.Fatalf("old socket callback changed new socket evidence: connected=%v at=%v", connected, at)
	}
	second.report(false)
	if connected, at := conn.ConnectionEvidence(); !connected || !at.Equal(clock.Now()) {
		t.Fatalf("new socket callback evidence = (%v, %v)", connected, at)
	}
}

type steppingEvidenceClock struct {
	mu   sync.Mutex
	at   time.Time
	wake chan time.Time
}

func (c *steppingEvidenceClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.at = c.at.Add(time.Second)
	return c.at
}
func (c *steppingEvidenceClock) After(time.Duration) <-chan time.Time { return c.wake }

func TestConnectionEvidenceIncludesFragmentedFrames(t *testing.T) {
	start := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	clock := &steppingEvidenceClock{at: start, wake: make(chan time.Time, 1)}
	accepted := make(chan *websocket.Conn, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		socket, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
		if err != nil {
			return
		}
		defer socket.CloseNow()
		accepted <- socket
		for {
			if _, _, err := socket.Read(r.Context()); err != nil {
				return
			}
		}
	}))
	t.Cleanup(server.Close)
	redirected := ws.DialerFunc(func(ctx context.Context, _ string) (ws.Transport, error) {
		return ws.NewDialer().Dial(ctx, wsAddr(server))
	})
	conn := dialTest(t, ws.Config{Approval: &staticProvider{key: "k"}, Dialer: redirected, Clock: clock})
	evidence := any(conn).(interface{ ConnectionEvidence() (bool, time.Time) })
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	socket := <-accepted
	writer, err := socket.Writer(ctx, websocket.MessageText)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	for i, fragment := range []string{"first", "", "second"} {
		if _, err := writer.Write([]byte(fragment)); err != nil {
			t.Fatal(err)
		}
		// The ping flushes the server's buffered data fragment without ending
		// the message. The clock advances on each received frame.
		if err := socket.Ping(ctx); err != nil {
			t.Fatal(err)
		}
		want := start.Add(time.Duration((i+1)*2) * time.Second)
		if _, got := evidence.ConnectionEvidence(); !got.Equal(want) {
			t.Fatalf("fragment %q and ping evidence = %v, want %v before final message frame", fragment, got, want)
		}
	}
}

type delayedObservedTransport struct {
	*observedTransport
	observed chan struct{}
	release  <-chan struct{}
	once     sync.Once
}

func (t *delayedObservedTransport) Read(ctx context.Context) ([]byte, error) {
	frame, err := t.Transport.Read(ctx)
	if err != nil {
		return nil, err
	}
	t.report(false)
	t.once.Do(func() { close(t.observed) })
	select {
	case <-t.release:
		return frame, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestConnectionEvidenceUsesFrameReceiptNotDelayedDelivery(t *testing.T) {
	clock := &evidenceClock{at: time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC), wake: make(chan time.Time, 1)}
	server := newServer()
	observed, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	dialer := ws.DialerFunc(func(ctx context.Context, endpoint string) (ws.Transport, error) {
		underlying, err := server.Dial(ctx, endpoint)
		if err != nil {
			return nil, err
		}
		return &delayedObservedTransport{observedTransport: &observedTransport{Transport: underlying}, observed: observed, release: release}, nil
	})
	conn := dialTest(t, ws.Config{Approval: &staticProvider{key: "k"}, Dialer: dialer, Clock: clock})
	want := clock.advance(time.Second)
	done := make(chan error, 1)
	go func() { done <- conn.Subscribe(context.Background(), ws.TRQuotePrice, "005930") }()
	<-observed
	clock.advance(12 * time.Second)
	releaseOnce.Do(func() { close(release) })
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if connected, at := conn.ConnectionEvidence(); !connected || !at.Equal(want) {
		t.Fatalf("delayed frame receipt evidence = (%v, %v), want (true, %v)", connected, at, want)
	}
}
