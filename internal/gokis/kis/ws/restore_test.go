package ws_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/gokis/kis/ws"
)

// keyedAck builds an ACK that names its pair in header.tr_key, as KIS does.
func keyedAck(tr, key, rtCD, msg string) string {
	return `{"header":{"tr_id":"` + tr + `","tr_key":"` + key + `"},"body":{"rt_cd":"` + rtCD + `","msg_cd":"MCA00000","msg1":"` + msg + `","output":{}}}`
}

// gatedClock blocks every backoff until the test opens it, so a test can act
// while the connection has no socket.
type gatedClock struct {
	mu      sync.Mutex
	waiting int
	open    chan struct{}
}

func newGatedClock() *gatedClock { return &gatedClock{open: make(chan struct{})} }

func (c *gatedClock) Now() time.Time { return time.Now() }

func (c *gatedClock) After(time.Duration) <-chan time.Time {
	c.mu.Lock()
	c.waiting++
	c.mu.Unlock()
	fired := make(chan time.Time, 1)
	go func() {
		<-c.open
		fired <- time.Now()
	}()
	return fired
}

func (c *gatedClock) sleeping() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.waiting > 0
}

func (c *gatedClock) release() { close(c.open) }

// eventually waits up to three seconds for cond, failing with what.
func eventually(t *testing.T, cond func() bool, what string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal(what)
		}
		time.Sleep(time.Millisecond)
	}
}

func subscribeFrames(frames []wireRequest, key string) int {
	n := 0
	for _, frame := range frames {
		if frame.Header.TRType == "1" && frame.Body.Input.TRKey == key {
			n++
		}
	}
	return n
}

// A restore sends a pair only if it is still subscribed when its frame is
// written. Unsubscribe(B) lands while the restore is waiting on A's ACK: B
// must never be registered on the new socket, and it must stay out of every
// later restore, while A comes back each time.
func TestRestoreSkipsPairUnsubscribedMidRestore(t *testing.T) {
	const a, b = "005930", "000660"
	server := newServer()
	hook := &reconnectRecorder{}
	conn := dialTest(t, ws.Config{Approval: &staticProvider{key: "k"}, Dialer: server, Clock: &testClock{}, OnReconnect: hook.record})
	for _, key := range []string{a, b} {
		if err := conn.Subscribe(context.Background(), ws.TRQuotePrice, key); err != nil {
			t.Fatalf("Subscribe %s: %v", key, err)
		}
	}

	// On the second socket, hold the ACK for A's restore until released.
	first := server.conn(t, 0)
	restoringA := make(chan *fakeTransport, 1)
	var holdOnce sync.Once
	server.setReply(func(c *fakeTransport, request wireRequest, _ []byte) {
		in := request.Body.Input
		held := false
		if c != first && request.Header.TRType == "1" && in.TRKey == a {
			holdOnce.Do(func() { held = true })
		}
		if held {
			restoringA <- c
			return
		}
		c.push(keyedAck(in.TRID, in.TRKey, "0", "OK"))
	})
	first.drop()

	var restored *fakeTransport
	select {
	case restored = <-restoringA:
	case <-time.After(3 * time.Second):
		t.Fatal("restore never sent A")
	}
	if err := conn.Unsubscribe(context.Background(), ws.TRQuotePrice, b); err != nil {
		t.Fatalf("Unsubscribe %s during restore: %v", b, err)
	}
	restored.push(keyedAck(ws.TRQuotePrice, a, "0", "OK"))
	eventually(t, func() bool { return len(hook.snapshot()) == 1 }, "restore never finished")

	frames := restored.written()
	if got := subscribeFrames(frames, b); got != 0 {
		t.Fatalf("restore re-registered the unsubscribed pair %s: %+v", b, frames)
	}
	if got := subscribeFrames(frames, a); got != 1 {
		t.Fatalf("subscribe frames for %s = %d, want 1: %+v", a, got, frames)
	}
	if info := hook.snapshot()[0]; info.Subscriptions != 1 {
		t.Fatalf("OnReconnect.Subscriptions = %d, want 1 (only A restored)", info.Subscriptions)
	}

	// A later reconnect restores A only: B left the restore list for good.
	restored.drop()
	third := server.conn(t, 2)
	eventually(t, func() bool { return len(hook.snapshot()) == 2 }, "second restore never finished")
	frames = third.written()
	if len(frames) != 1 || frames[0].Body.Input.TRKey != a || frames[0].Header.TRType != "1" {
		t.Fatalf("second restore = %+v, want only %s", frames, a)
	}
}

// ACKs are matched by tr and tr_key. Two keys of one stream are in flight and
// the server answers out of order; each caller gets its own verdict.
func TestAckMatchedByTRKey(t *testing.T) {
	const a, b = "005930", "000660"
	server := newServer()
	var mu sync.Mutex
	var held []wireRequest
	server.setReply(func(c *fakeTransport, request wireRequest, _ []byte) {
		mu.Lock()
		held = append(held, request)
		ready := len(held) == 2
		mu.Unlock()
		if ready {
			// B first and accepted, then A refused: the reverse of send order.
			c.push(keyedAck(ws.TRQuotePrice, b, "0", "SUBSCRIBE SUCCESS"))
			c.push(keyedAck(ws.TRQuotePrice, a, "1", "REFUSED"))
		}
	})
	conn := dialTest(t, ws.Config{Approval: &staticProvider{key: "k"}, Dialer: server, Clock: &testClock{}})

	errs := make(map[string]error)
	var wg sync.WaitGroup
	var errMu sync.Mutex
	for _, key := range []string{a, b} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := conn.Subscribe(context.Background(), ws.TRQuotePrice, key)
			errMu.Lock()
			errs[key] = err
			errMu.Unlock()
		}()
		// Keep the send order fixed: A is the older waiter.
		eventually(t, func() bool { mu.Lock(); defer mu.Unlock(); return len(held) >= 1 }, "the first subscribe never reached the server")
	}
	wg.Wait()

	var rejected *ws.SubscribeError
	if !errors.As(errs[a], &rejected) {
		t.Fatalf("Subscribe %s = %v, want its own refusal", a, errs[a])
	}
	if errs[b] != nil {
		t.Fatalf("Subscribe %s = %v, want its own success", b, errs[b])
	}
}

// An Unsubscribe while the connection has no socket reports ErrNotConnected,
// and the reconnect that follows does not restore the pair; the pair still
// subscribed does come back.
func TestUnsubscribeWithoutSocketIsNotConnectedAndStaysRemoved(t *testing.T) {
	const a, b = "005930", "000660"
	server := newServer()
	clock := newGatedClock()
	hook := &reconnectRecorder{}
	conn := dialTest(t, ws.Config{Approval: &staticProvider{key: "k"}, Dialer: server, Clock: clock, OnReconnect: hook.record})
	for _, key := range []string{a, b} {
		if err := conn.Subscribe(context.Background(), ws.TRQuotePrice, key); err != nil {
			t.Fatalf("Subscribe %s: %v", key, err)
		}
	}
	server.conn(t, 0).drop()
	eventually(t, clock.sleeping, "reconnect never started its backoff")

	err := conn.Unsubscribe(context.Background(), ws.TRQuotePrice, b)
	if !errors.Is(err, ws.ErrNotConnected) {
		t.Fatalf("Unsubscribe without a socket = %v, want ErrNotConnected", err)
	}

	clock.release()
	restored := server.conn(t, 1)
	eventually(t, func() bool { return len(hook.snapshot()) == 1 }, "restore never finished")
	frames := restored.written()
	if len(frames) != 1 || frames[0].Body.Input.TRKey != a {
		t.Fatalf("restored = %+v, want only %s", frames, a)
	}
}

// An Unsubscribe whose socket dies before the ACK reports ErrNotConnected:
// its frame went to a socket that is now closed.
func TestUnsubscribeWhoseSocketDiesIsNotConnected(t *testing.T) {
	server := newServer()
	conn := dialTest(t, ws.Config{Approval: &staticProvider{key: "k"}, Dialer: server, Clock: newGatedClock()})
	if err := conn.Subscribe(context.Background(), ws.TRQuotePrice, "005930"); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	server.setReply(func(c *fakeTransport, request wireRequest, _ []byte) {
		if request.Header.TRType == "2" {
			c.drop()
		}
	})
	err := conn.Unsubscribe(context.Background(), ws.TRQuotePrice, "005930")
	if !errors.Is(err, ws.ErrNotConnected) {
		t.Fatalf("Unsubscribe whose socket died = %v, want ErrNotConnected", err)
	}
}

// A silent server leaves an Unsubscribe unconfirmed on a live socket: that is
// a deadline, not ErrNotConnected, because the socket may still hold the pair.
func TestUnsubscribeTimeoutOnLiveSocketIsNotNotConnected(t *testing.T) {
	server := newServer()
	conn := dialTest(t, ws.Config{Approval: &staticProvider{key: "k"}, Dialer: server, Clock: &testClock{}})
	if err := conn.Subscribe(context.Background(), ws.TRQuotePrice, "005930"); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	server.setReply(func(*fakeTransport, wireRequest, []byte) {})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	err := conn.Unsubscribe(ctx, ws.TRQuotePrice, "005930")
	if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ws.ErrNotConnected) {
		t.Fatalf("Unsubscribe on a silent live socket = %v, want a deadline and not ErrNotConnected", err)
	}
}

// uncomparableTransport has value receivers and a slice field, so two of its
// values cannot be compared with ==. Its writes fail on demand while the
// socket stays open.
type uncomparableTransport struct {
	inner *fakeTransport
	fail  *atomicFlag
	_     []byte
}

type atomicFlag struct {
	mu  sync.Mutex
	set bool
}

func (f *atomicFlag) on() { f.mu.Lock(); f.set = true; f.mu.Unlock() }
func (f *atomicFlag) get() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.set
}

var errWriteDeadline = errors.New("write deadline")

func (t uncomparableTransport) Read(ctx context.Context) ([]byte, error) { return t.inner.Read(ctx) }
func (t uncomparableTransport) Write(ctx context.Context, data []byte) error {
	if t.fail.get() {
		return errWriteDeadline
	}
	return t.inner.Write(ctx, data)
}
func (t uncomparableTransport) WriteControl(ctx context.Context, kind int, data []byte) error {
	return t.inner.WriteControl(ctx, kind, data)
}
func (t uncomparableTransport) Close() error { return t.inner.Close() }

type uncomparableDialer struct {
	server *scriptedServer
	fail   *atomicFlag
}

func (d uncomparableDialer) Dial(ctx context.Context, endpoint string) (ws.Transport, error) {
	inner, err := d.server.Dial(ctx, endpoint)
	if err != nil {
		return nil, err
	}
	return uncomparableTransport{inner: inner.(*fakeTransport), fail: d.fail}, nil
}

// A write that fails on the socket still in use is returned as is, even for
// an injected Transport whose values are not comparable (review r4738784221:
// comparing Transport values panicked).
func TestWriteFailureOnLiveUncomparableTransport(t *testing.T) {
	server := newServer()
	fail := &atomicFlag{}
	conn := dialTest(t, ws.Config{Approval: &staticProvider{key: "k"}, Dialer: uncomparableDialer{server: server, fail: fail}, Clock: &testClock{}})
	if err := conn.Subscribe(context.Background(), ws.TRQuotePrice, "005930"); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	fail.on()
	err := conn.Unsubscribe(context.Background(), ws.TRQuotePrice, "005930")
	if !errors.Is(err, errWriteDeadline) || errors.Is(err, ws.ErrNotConnected) {
		t.Fatalf("Unsubscribe on a live socket whose write failed = %v, want the write error and not ErrNotConnected", err)
	}
}
