package ws_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/gokis/kis/ws"
)

// gatedTransport wraps a fakeTransport so a test can fail its reads while the
// socket stays open, hold its Close, hold or slow its writes.
type gatedTransport struct {
	inner *fakeTransport

	readErr chan error

	mu          sync.Mutex
	closeGate   chan struct{} // when set, Close waits for it
	closeCalled chan struct{}
	closeOnce   sync.Once
	writeGate   func(wireRequest) chan struct{} // a non-nil result holds that write
	writeDelay  time.Duration
	writeCalled chan wireRequest
}

func newGated(inner *fakeTransport) *gatedTransport {
	return &gatedTransport{inner: inner, readErr: make(chan error, 1), closeCalled: make(chan struct{}), writeCalled: make(chan wireRequest, 64)}
}

func (g *gatedTransport) Read(ctx context.Context) ([]byte, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case err := <-g.readErr:
		return nil, err
	case <-g.inner.closed:
		return nil, io.EOF
	case data := <-g.inner.in:
		return data, nil
	}
}

func (g *gatedTransport) Write(ctx context.Context, data []byte) error {
	var request wireRequest
	_ = jsonUnmarshal(data, &request)
	g.mu.Lock()
	gateFor, delay := g.writeGate, g.writeDelay
	g.mu.Unlock()
	select {
	case g.writeCalled <- request:
	default:
	}
	if gateFor != nil {
		if gate := gateFor(request); gate != nil {
			<-gate
		}
	}
	if delay > 0 {
		time.Sleep(delay)
	}
	return g.inner.Write(ctx, data)
}

func (g *gatedTransport) WriteControl(ctx context.Context, kind int, data []byte) error {
	return g.inner.WriteControl(ctx, kind, data)
}

func (g *gatedTransport) Close() error {
	g.closeOnce.Do(func() { close(g.closeCalled) })
	g.mu.Lock()
	gate := g.closeGate
	g.mu.Unlock()
	if gate != nil {
		<-gate
	}
	return g.inner.Close()
}

func (g *gatedTransport) set(f func(*gatedTransport)) {
	g.mu.Lock()
	defer g.mu.Unlock()
	f(g)
}

// gatedDialer hands out gatedTransports over a scriptedServer.
type gatedDialer struct {
	server *scriptedServer
	mu     sync.Mutex
	dialed []*gatedTransport
}

func (d *gatedDialer) Dial(ctx context.Context, endpoint string) (ws.Transport, error) {
	inner, err := d.server.Dial(ctx, endpoint)
	if err != nil {
		return nil, err
	}
	gated := newGated(inner.(*fakeTransport))
	d.mu.Lock()
	d.dialed = append(d.dialed, gated)
	d.mu.Unlock()
	return gated, nil
}

func (d *gatedDialer) first() *gatedTransport {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.dialed[0]
}

// returned reports whether done closed within d.
func returned(done <-chan struct{}, d time.Duration) bool {
	select {
	case <-done:
		return true
	case <-time.After(d):
		return false
	}
}

// Review r4738944106: a request that times out after its frame was written
// keeps its place in the ACK queue, so the late ACK cannot answer a later
// request for the same pair.
func TestLateAckAfterTimeoutDoesNotAnswerNextRequest(t *testing.T) {
	const a = "005930"
	server := newServer()
	conn := dialTest(t, ws.Config{Approval: &staticProvider{key: "k"}, Dialer: server, Clock: &testClock{}})
	if err := conn.Subscribe(context.Background(), ws.TRQuotePrice, a); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	server.setReply(func(*fakeTransport, wireRequest, []byte) {}) // the unsubscribe ACK is late
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	err := conn.Unsubscribe(ctx, ws.TRQuotePrice, a)
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Unsubscribe = %v, want a deadline", err)
	}
	server.setReply(func(c *fakeTransport, request wireRequest, _ []byte) {
		// The unsubscribe's late success arrives first, then this subscribe's
		// own refusal.
		c.push(keyedAck(ws.TRQuotePrice, a, "0", "UNSUBSCRIBE SUCCESS"))
		c.push(keyedAck(ws.TRQuotePrice, a, "1", "REFUSED"))
	})
	var rejected *ws.SubscribeError
	if err := conn.Subscribe(context.Background(), ws.TRQuotePrice, a); !errors.As(err, &rejected) {
		t.Fatalf("Subscribe after a late ACK = %v, want its own refusal", err)
	}
}

// Review r4738943916: a read failure retires the socket before any waiter is
// told ErrNotConnected. The Unsubscribe waiting on that socket returns only
// after the socket's Close.
func TestReadFailureClosesSocketBeforeNotConnected(t *testing.T) {
	server := newServer()
	dialer := &gatedDialer{server: server}
	clock := newGatedClock()
	t.Cleanup(clock.release)
	conn := dialTest(t, ws.Config{Approval: &staticProvider{key: "k"}, Dialer: dialer, Clock: clock})
	if err := conn.Subscribe(context.Background(), ws.TRQuotePrice, "005930"); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	socket := dialer.first()
	gate := make(chan struct{})
	socket.set(func(g *gatedTransport) { g.closeGate = gate })
	server.setReply(func(*fakeTransport, wireRequest, []byte) {}) // no ACK
	done := make(chan struct{})
	var err error
	go func() {
		defer close(done)
		err = conn.Unsubscribe(context.Background(), ws.TRQuotePrice, "005930")
	}()
	eventually(t, func() bool { return len(server.conn(t, 0).written()) == 2 }, "the unsubscribe frame was never written")

	socket.readErr <- errors.New("read failed while the socket is still open")
	select {
	case <-socket.closeCalled:
	case <-done:
		t.Fatalf("Unsubscribe returned %v before the socket was closed", err)
	case <-time.After(3 * time.Second):
		t.Fatal("the socket was never closed")
	}
	if returned(done, 30*time.Millisecond) {
		t.Fatalf("Unsubscribe returned %v while the socket's Close was still running", err)
	}
	close(gate)
	if !returned(done, 3*time.Second) {
		t.Fatal("Unsubscribe never returned")
	}
	if !errors.Is(err, ws.ErrNotConnected) {
		t.Fatalf("Unsubscribe = %v, want ErrNotConnected", err)
	}
}

// Review r4738944116 and r4738943923: a refused restore is not counted as
// restored, and is reported as unrestored.
func TestRefusedRestoreIsNotCounted(t *testing.T) {
	server := newServer()
	hook := &reconnectRecorder{}
	conn := dialTest(t, ws.Config{Approval: &staticProvider{key: "k"}, Dialer: server, Clock: &testClock{}, OnReconnect: hook.record})
	if err := conn.Subscribe(context.Background(), ws.TRExecutionLive, "USERID01"); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	first := server.conn(t, 0)
	server.setReply(func(c *fakeTransport, request wireRequest, _ []byte) {
		in := request.Body.Input
		if c != first {
			c.push(keyedAck(in.TRID, in.TRKey, "1", "REFUSED"))
			return
		}
		c.push(keyedAck(in.TRID, in.TRKey, "0", "OK"))
	})
	first.drop()
	eventually(t, func() bool { return len(hook.snapshot()) == 1 }, "restore never finished")
	info := hook.snapshot()[0]
	if info.Subscriptions != 0 || info.Unrestored != 1 {
		t.Fatalf("OnReconnect = %+v, want Subscriptions 0 and Unrestored 1", info)
	}
}

// Review r4738943907: waiters are queued in wire order, so ACKs without
// tr_key, answered in the order the server saw the frames, reach the right
// callers even when many requests contend for the socket.
func TestKeylessAcksFollowWireOrder(t *testing.T) {
	server := newServer()
	dialer := &gatedDialer{server: server}
	conn := dialTest(t, ws.Config{Approval: &staticProvider{key: "k"}, Dialer: dialer, Clock: &testClock{}})
	// Server verdict by key, answered without tr_key in wire order.
	server.setReply(func(c *fakeTransport, request wireRequest, _ []byte) {
		in := request.Body.Input
		rt := "0"
		if in.TRKey[len(in.TRKey)-1]%2 == 1 {
			rt = "1"
		}
		c.push(`{"header":{"tr_id":"` + in.TRID + `"},"body":{"rt_cd":"` + rt + `","msg_cd":"MCA00000","msg1":"x","output":{}}}`)
	})
	if err := conn.Subscribe(context.Background(), ws.TRQuotePrice, "000000"); err != nil {
		t.Fatalf("warm-up Subscribe: %v", err)
	}
	dialer.first().set(func(g *gatedTransport) { g.writeDelay = 200 * time.Microsecond })
	for round := 0; round < 20; round++ {
		var wg sync.WaitGroup
		failures := make(chan string, 16)
		for i := 0; i < 8; i++ {
			key := fmt.Sprintf("00%03d%d", round, i)
			wg.Add(1)
			go func() {
				defer wg.Done()
				err := conn.Subscribe(context.Background(), ws.TRQuotePrice, key)
				wantRefused := key[len(key)-1]%2 == 1
				var rejected *ws.SubscribeError
				if gotRefused := errors.As(err, &rejected); gotRefused != wantRefused || (!wantRefused && err != nil) {
					failures <- fmt.Sprintf("Subscribe %s = %v, want refused=%v", key, err, wantRefused)
				}
			}()
		}
		wg.Wait()
		close(failures)
		for failure := range failures {
			t.Fatal(failure)
		}
	}
}

// Review r4738944095: while Close is still writing its unsubscribe frames on
// the open socket, a concurrent Unsubscribe does not report ErrNotConnected
// until the socket is closed.
func TestUnsubscribeDuringCloseWaitsForTheSocketToClose(t *testing.T) {
	server := newServer()
	dialer := &gatedDialer{server: server}
	conn, err := ws.Dial(context.Background(), ws.Config{Endpoint: ws.EndpointVTS, Approval: &staticProvider{key: "k"}, Dialer: dialer, Clock: &testClock{}, Backoff: testBackoff()})
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	for _, key := range []string{"005930", "000660"} {
		if err := conn.Subscribe(context.Background(), ws.TRQuotePrice, key); err != nil {
			t.Fatalf("Subscribe %s: %v", key, err)
		}
	}
	socket := dialer.first()
	gate := make(chan struct{})
	held := make(chan struct{})
	var once sync.Once
	socket.set(func(g *gatedTransport) {
		g.writeGate = func(request wireRequest) chan struct{} {
			if request.Header.TRType != "2" {
				return nil
			}
			once.Do(func() { close(held) })
			return gate
		}
	})
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		_ = conn.Close()
	}()
	<-held // Close is writing its first unsubscribe; the socket is open

	done := make(chan struct{})
	var uerr error
	go func() {
		defer close(done)
		uerr = conn.Unsubscribe(context.Background(), ws.TRQuotePrice, "000660")
	}()
	if returned(done, 30*time.Millisecond) {
		t.Fatalf("Unsubscribe returned %v while Close still had the socket open", uerr)
	}
	close(gate)
	if !returned(done, 3*time.Second) || !returned(closed, 3*time.Second) {
		t.Fatal("Close or Unsubscribe never returned")
	}
	select {
	case <-socket.closeCalled:
	default:
		t.Fatal("Unsubscribe returned before the socket was closed")
	}
	if !errors.Is(uerr, ws.ErrNotConnected) {
		t.Fatalf("Unsubscribe during Close = %v, want ErrNotConnected", uerr)
	}
}

func jsonUnmarshal(data []byte, v any) error { return json.Unmarshal(data, v) }
