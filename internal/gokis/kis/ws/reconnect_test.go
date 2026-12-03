package ws_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/gokis/kis/ws"
)

// reconnectRecorder collects OnReconnect callbacks.
type reconnectRecorder struct {
	mu   sync.Mutex
	seen []ws.ReconnectInfo
}

func (r *reconnectRecorder) record(info ws.ReconnectInfo) {
	r.mu.Lock()
	r.seen = append(r.seen, info)
	r.mu.Unlock()
}

func (r *reconnectRecorder) snapshot() []ws.ReconnectInfo {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]ws.ReconnectInfo(nil), r.seen...)
}

// Test 4: a dropped socket is redialled, every active subscription is restored
// in its original subscribe order, and only then is OnReconnect called.
func TestReconnectResubscribesInOrder(t *testing.T) {
	symbols := []string{"005930", "000660", "035720"}
	server := newServer()
	hook := &reconnectRecorder{}
	clock := &testClock{}
	conn := dialTest(t, ws.Config{
		Approval:    &staticProvider{key: "k"},
		Dialer:      server,
		OnReconnect: hook.record,
		Clock:       clock,
		Backoff:     ws.BackoffConfig{Min: 7 * time.Millisecond, Max: time.Second, Factor: 2, Jitter: -1},
	})
	for _, symbol := range symbols {
		if err := conn.Subscribe(context.Background(), ws.TRQuotePrice, symbol); err != nil {
			t.Fatalf("Subscribe %s: %v", symbol, err)
		}
	}

	server.conn(t, 0).drop()

	restored := server.conn(t, 1)
	waitFor(t, func() bool { return len(hook.snapshot()) > 0 })

	frames := restored.written()
	if len(frames) != len(symbols) {
		t.Fatalf("restored frames = %d, want %d: %+v", len(frames), len(symbols), frames)
	}
	for i, symbol := range symbols {
		if frames[i].Body.Input.TRKey != symbol {
			t.Fatalf("restored frame %d = %q, want %q (subscribe order was not preserved)", i, frames[i].Body.Input.TRKey, symbol)
		}
		if frames[i].Header.TRType != "1" {
			t.Fatalf("restored frame %d tr_type = %q, want \"1\"", i, frames[i].Header.TRType)
		}
	}

	seen := hook.snapshot()
	info := seen[len(seen)-1]
	if info.Stopped || info.Err != nil {
		t.Fatalf("OnReconnect = %+v, want a successful reconnect", info)
	}
	if info.Subscriptions != len(symbols) {
		t.Fatalf("OnReconnect.Subscriptions = %d, want %d", info.Subscriptions, len(symbols))
	}
	if info.Attempt != 1 {
		t.Fatalf("OnReconnect.Attempt = %d, want 1", info.Attempt)
	}
	if delays := clock.recorded(); len(delays) == 0 || delays[0] != 7*time.Millisecond {
		t.Fatalf("backoff delays = %v, want the configured minimum first", delays)
	}

	// The restored socket is live: a frame on it reaches the consumer.
	restored.push("0|H0STCNT0|001|005930^091000^71000^001")
	if event := waitEvent(t, conn); event.TR != ws.TRQuotePrice {
		t.Fatalf("event after reconnect = %+v", event)
	}
}

// Test 5: OPSP8996 means another session holds the app key. The loop stops
// without a single retry or reissue, the hook is told why, and Events closes.
func TestSessionOccupiedStopsWithoutRetryOrReissue(t *testing.T) {
	server := newServer()
	server.setReply(func(conn *fakeTransport, _ wireRequest, _ []byte) {
		conn.push(fixture(t, "ws-session-occupied.json"))
	})
	provider := &staticProvider{key: "k"}
	hook := &reconnectRecorder{}
	conn := dialTest(t, ws.Config{
		Approval:    provider,
		Dialer:      server,
		OnReconnect: hook.record,
		Clock:       &testClock{},
	})

	err := conn.Subscribe(context.Background(), ws.TRExecutionLive, "USERID01")
	if !errors.Is(err, ws.ErrSessionOccupied) {
		t.Fatalf("Subscribe err = %v, want ErrSessionOccupied", err)
	}

	select {
	case _, ok := <-conn.Events():
		if ok {
			t.Fatal("Events delivered an event after the session was refused")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Events was not closed after ErrSessionOccupied")
	}

	if dials := server.dialCount(); dials != 1 {
		t.Fatalf("dials = %d, want 1: ErrSessionOccupied must never be retried", dials)
	}
	if reissues := provider.reissueCount(); reissues != 0 {
		t.Fatalf("Reissue calls = %d, want 0: a new key cannot free an occupied session", reissues)
	}
	seen := hook.snapshot()
	if len(seen) != 1 {
		t.Fatalf("OnReconnect calls = %d, want exactly 1 stop notification: %+v", len(seen), seen)
	}
	if !seen[0].Stopped || !errors.Is(seen[0].Err, ws.ErrSessionOccupied) {
		t.Fatalf("stop notification = %+v, want Stopped with ErrSessionOccupied", seen[0])
	}
}

// Test 6: OPSP0011 is a reissuable rejection. The key is reissued exactly once
// and the connection retries with the new key.
func TestApprovalRejectedReissuesOnceThenRetries(t *testing.T) {
	server := newServer()
	var rejectOnce sync.Once
	server.setReply(func(conn *fakeTransport, request wireRequest, _ []byte) {
		rejected := false
		rejectOnce.Do(func() {
			rejected = true
			conn.push(fixture(t, "ws-approval-rejected.json"))
		})
		if !rejected {
			conn.push(okAck(request.Body.Input.TRID, ""))
		}
	})
	provider := &staticProvider{key: "stale-key", next: "reissued-key"}
	hook := &reconnectRecorder{}
	conn := dialTest(t, ws.Config{
		Approval:    provider,
		Dialer:      server,
		OnReconnect: hook.record,
		Clock:       &testClock{},
	})

	err := conn.Subscribe(context.Background(), ws.TRExecutionLive, "USERID01")
	if !errors.Is(err, ws.ErrApprovalRejected) {
		t.Fatalf("Subscribe err = %v, want ErrApprovalRejected", err)
	}

	waitFor(t, func() bool { return len(hook.snapshot()) > 0 })

	if reissues := provider.reissueCount(); reissues != 1 {
		t.Fatalf("Reissue calls = %d, want exactly 1", reissues)
	}
	if dials := server.dialCount(); dials != 2 {
		t.Fatalf("dials = %d, want 2: the rejection must be retried once on a fresh socket", dials)
	}
	frames := server.conn(t, 1).written()
	if len(frames) != 1 {
		t.Fatalf("retry frames = %+v, want the subscription restored once", frames)
	}
	if frames[0].Header.ApprovalKey != "reissued-key" {
		t.Fatalf("retry approval key = %q, want the reissued key", frames[0].Header.ApprovalKey)
	}
	if info := hook.snapshot()[0]; info.Stopped || info.Err != nil {
		t.Fatalf("OnReconnect = %+v, want a successful reconnect", info)
	}
}

// A server that keeps refusing with the same code must not make the client
// churn approval keys: the reissue happens once, then it is pure backoff.
func TestRepeatedApprovalRejectionDoesNotChurnKeys(t *testing.T) {
	server := newServer()
	server.setReply(func(conn *fakeTransport, _ wireRequest, _ []byte) {
		conn.push(fixture(t, "ws-approval-rejected.json"))
	})
	provider := &staticProvider{key: "stale-key"}
	conn := dialTest(t, ws.Config{Approval: provider, Dialer: server, Clock: &testClock{}})

	if err := conn.Subscribe(context.Background(), ws.TRExecutionLive, "USERID01"); !errors.Is(err, ws.ErrApprovalRejected) {
		t.Fatalf("Subscribe err = %v", err)
	}
	// Let several reconnect rounds run; the fake clock makes them immediate.
	waitFor(t, func() bool { return server.dialCount() >= 4 })

	if reissues := provider.reissueCount(); reissues != 1 {
		t.Fatalf("Reissue calls = %d after %d dials, want exactly 1", reissues, server.dialCount())
	}
}

func TestSubscriptionStatusTracksAcknowledgedRestores(t *testing.T) {
	server := newServer()
	hook := &reconnectRecorder{}
	conn := dialTest(t, ws.Config{
		Approval: &staticProvider{key: "k"}, Dialer: server,
		OnReconnect: hook.record, Clock: &testClock{},
	})
	for _, symbol := range []string{"005930", "000660"} {
		if err := conn.Subscribe(context.Background(), ws.TRQuotePrice, symbol); err != nil {
			t.Fatal(err)
		}
		acked, lost := conn.SubscriptionStatus(ws.TRQuotePrice, symbol)
		if !lost.IsZero() || acked.IsZero() {
			t.Fatalf("initial status for %s = %v, %v", symbol, lost, acked)
		}
	}
	// Hold the first restoration ACK until the test has observed socket
	// loss. A connected transport alone cannot make subscriptions active.
	server.setReply(func(socket *fakeTransport, request wireRequest, _ []byte) {
		if request.Body.Input.TRKey == "000660" {
			socket.push(`{"header":{"tr_id":"` + request.Body.Input.TRID + `"},"body":{"rt_cd":"1","msg_cd":"MCA00101"}}`)
		}
	})
	server.conn(t, 0).drop()
	restored := server.conn(t, 1)
	waitFor(t, func() bool { return len(restored.written()) == 1 })
	acked, lost := conn.SubscriptionStatus(ws.TRQuotePrice, "005930")
	if lost.IsZero() || !acked.IsZero() {
		t.Fatalf("status before restore ACK = %v, %v", lost, acked)
	}
	restored.push(okAck(ws.TRQuotePrice, ""))
	waitFor(t, func() bool { return len(hook.snapshot()) > 0 })
	for symbol, want := range map[string]bool{"005930": true, "000660": false} {
		if acked, lastLoss := conn.SubscriptionStatus(ws.TRQuotePrice, symbol); !lastLoss.Equal(lost) || (!acked.IsZero()) != want {
			t.Fatalf("restored status for %s = %v, %v; want %v, %v", symbol, lastLoss, !acked.IsZero(), lost, want)
		}
	}
}

func TestSubscriptionStatusRecoversAfterAbandonedACK(t *testing.T) {
	server := newServer()
	hook := &reconnectRecorder{}
	conn := dialTest(t, ws.Config{
		Approval: &staticProvider{key: "k"}, Dialer: server,
		OnReconnect: hook.record, Clock: &testClock{},
	})
	if err := conn.Subscribe(context.Background(), ws.TRQuotePrice, "005930"); err != nil {
		t.Fatal(err)
	}
	oldSocket := server.conn(t, 0)
	oldACK, _ := conn.SubscriptionStatus(ws.TRQuotePrice, "005930")
	if oldACK.IsZero() {
		t.Fatal("initial pair has no ACK proof")
	}
	// Cancel only the first request for the second pair. The old socket
	// never sends its ACK. The new socket acks every restoration.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	server.setReply(func(socket *fakeTransport, request wireRequest, _ []byte) {
		if socket == oldSocket && request.Body.Input.TRKey == "000660" {
			cancel()
			return
		}
		socket.push(okAck(request.Body.Input.TRID, ""))
	})
	if err := conn.Subscribe(ctx, ws.TRQuotePrice, "000660"); !errors.Is(err, context.Canceled) {
		t.Fatalf("request = %v, want cancellation while awaiting ACK", err)
	}
	select {
	case <-oldSocket.closed:
	default:
		t.Fatal("socket with an unassignable ACK was not retired")
	}
	waitFor(t, func() bool { return len(hook.snapshot()) > 0 })

	if err := conn.Subscribe(context.Background(), ws.TRQuotePrice, "035720"); err != nil {
		t.Fatal(err)
	}
	for _, symbol := range []string{"005930", "000660", "035720"} {
		if acked, _ := conn.SubscriptionStatus(ws.TRQuotePrice, symbol); !acked.After(oldACK) {
			t.Fatalf("pair %s has no fresh ACK proof: %v", symbol, acked)
		}
	}
}

func TestSubscriptionStatusRetainsFirstLossBeforeRestoreACK(t *testing.T) {
	server := newServer()
	conn := dialTest(t, ws.Config{Approval: &staticProvider{key: "k"}, Dialer: server, Clock: &testClock{}})
	if err := conn.Subscribe(context.Background(), ws.TRQuotePrice, "005930"); err != nil {
		t.Fatal(err)
	}
	server.setReply(func(_ *fakeTransport, _ wireRequest, _ []byte) {})
	server.conn(t, 0).drop()
	second := server.conn(t, 1)
	waitFor(t, func() bool { return len(second.written()) == 1 })
	acked, firstLoss := conn.SubscriptionStatus(ws.TRQuotePrice, "005930")
	if !acked.IsZero() || firstLoss.IsZero() {
		t.Fatalf("first loss status = %v, %v", acked, firstLoss)
	}
	second.drop()
	server.conn(t, 2)
	if acked, lost := conn.SubscriptionStatus(ws.TRQuotePrice, "005930"); !acked.IsZero() || !lost.Equal(firstLoss) {
		t.Fatalf("second loss status = %v, %v; want first loss %v", acked, lost, firstLoss)
	}
}

func TestReconnectDoesNotRestoreRemovedSubscription(t *testing.T) {
	server := newServer()
	hook := &reconnectRecorder{}
	conn := dialTest(t, ws.Config{
		Approval: &staticProvider{key: "k"}, Dialer: server,
		OnReconnect: hook.record, Clock: &testClock{},
	})
	const bookTR = "H0STASP0"
	for _, tr := range []string{ws.TRQuotePrice, bookTR} {
		if err := conn.Subscribe(t.Context(), tr, "005930"); err != nil {
			t.Fatal(err)
		}
	}
	server.setReply(func(socket *fakeTransport, request wireRequest, _ []byte) {
		if request.Body.Input.TRID != ws.TRQuotePrice {
			socket.push(okAck(request.Body.Input.TRID, ""))
		}
	})
	server.conn(t, 0).drop()
	restored := server.conn(t, 1)
	waitFor(t, func() bool { return len(restored.written()) == 1 })
	// The restore goroutine has taken its snapshot and is waiting for the
	// first ACK. Remove the second pair before allowing restore to advance.
	if err := conn.Unsubscribe(t.Context(), bookTR, "005930"); err != nil {
		t.Fatal(err)
	}
	restored.push(okAck(ws.TRQuotePrice, ""))
	waitFor(t, func() bool { return len(hook.snapshot()) > 0 })
	for _, request := range restored.written() {
		if request.Header.TRType == "1" && request.Body.Input.TRID == bookTR {
			t.Fatal("restored a subscription removed after the restore snapshot")
		}
	}
}

// gateClock holds the reconnect backoff until the test releases it.
type gateClock struct {
	started chan struct{}
	release chan time.Time
	once    sync.Once
}

func (c *gateClock) Now() time.Time { return time.Now() }
func (c *gateClock) After(time.Duration) <-chan time.Time {
	c.once.Do(func() { close(c.started) })
	return c.release
}

func abandonedStartup(t *testing.T) (*ws.Conn, *scriptedServer, *gateClock, *reconnectRecorder) {
	t.Helper()
	server := newServer()
	clock := &gateClock{started: make(chan struct{}), release: make(chan time.Time, 1)}
	hook := &reconnectRecorder{}
	conn := dialTest(t, ws.Config{Approval: &staticProvider{key: "k"}, Dialer: server, Clock: clock, OnReconnect: hook.record})
	if err := conn.Subscribe(t.Context(), ws.TRQuotePrice, "005930"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	server.setReply(func(socket *fakeTransport, req wireRequest, _ []byte) {
		if req.Body.Input.TRKey == "000660" {
			cancel()
			return
		}
		socket.push(okAck(req.Body.Input.TRID, ""))
	})
	if err := conn.Subscribe(ctx, ws.TRQuotePrice, "000660"); !errors.Is(err, context.Canceled) {
		t.Fatalf("silent subscription = %v, want cancellation", err)
	}
	select {
	case <-clock.started:
	case <-time.After(time.Second):
		t.Fatal("reconnect backoff did not start")
	}
	return conn, server, clock, hook
}

func TestUnsubscribeDuringReconnectCleansUpLocally(t *testing.T) {
	conn, server, clock, hook := abandonedStartup(t)
	if err := conn.Unsubscribe(t.Context(), ws.TRQuotePrice, "000660"); err != nil {
		t.Fatalf("rollback on retired socket = %v, want successful local removal", err)
	}
	clock.release <- time.Now()
	restored := server.conn(t, 1)
	waitFor(t, func() bool { return len(hook.snapshot()) > 0 })
	for _, request := range restored.written() {
		if request.Body.Input.TRKey == "000660" {
			t.Fatal("rolled-back subscription was restored")
		}
	}
}

func TestSubscribeDuringReconnectWaitsForReplacement(t *testing.T) {
	conn, server, clock, _ := abandonedStartup(t)
	_ = conn.Unsubscribe(t.Context(), ws.TRQuotePrice, "000660")
	done := make(chan error, 1)
	go func() { done <- conn.Subscribe(t.Context(), ws.TRQuotePrice, "035720") }()
	select {
	case err := <-done:
		t.Fatalf("subscribe returned during reconnect backoff: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	clock.release <- time.Now()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("subscribe on replacement socket: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("subscribe did not complete after reconnect")
	}
	restored := server.conn(t, 1)
	found := false
	for _, request := range restored.written() {
		if request.Body.Input.TRKey == "035720" && request.Header.TRType == "1" {
			found = true
		}
	}
	if !found {
		t.Fatal("new subscription was never sent on replacement socket")
	}
	if acked, _ := conn.SubscriptionStatus(ws.TRQuotePrice, "035720"); acked.IsZero() {
		t.Fatal("new subscription has no ACK proof")
	}
}

func TestSubscribeCanceledDuringReconnectIsNeverRestored(t *testing.T) {
	conn, server, clock, hook := abandonedStartup(t)
	_ = conn.Unsubscribe(t.Context(), ws.TRQuotePrice, "000660")
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- conn.Subscribe(ctx, ws.TRQuotePrice, "035720") }()
	select {
	case err := <-done:
		t.Fatalf("subscribe returned before cancellation: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) || !ws.SubscribeWaitInterrupted(err) {
		t.Fatalf("canceled wait = %v, want a never-sent cancellation", err)
	}
	clock.release <- time.Now()
	restored := server.conn(t, 1)
	waitFor(t, func() bool { return len(hook.snapshot()) > 0 })
	for _, request := range restored.written() {
		if request.Body.Input.TRKey == "035720" {
			t.Fatal("canceled, never-sent subscription was restored")
		}
	}
}

func TestCanceledUnsubscribeStillRemovesRestoreEntry(t *testing.T) {
	server := newServer()
	hook := &reconnectRecorder{}
	conn := dialTest(t, ws.Config{Approval: &staticProvider{key: "k"}, Dialer: server, OnReconnect: hook.record, Clock: &testClock{}})
	if err := conn.Subscribe(t.Context(), ws.TRQuotePrice, "005930"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := conn.Unsubscribe(ctx, ws.TRQuotePrice, "005930"); !errors.Is(err, context.Canceled) {
		t.Fatalf("unsubscribe = %v, want canceled", err)
	}
	server.conn(t, 0).drop()
	restored := server.conn(t, 1)
	waitFor(t, func() bool { return len(hook.snapshot()) > 0 })
	if writes := restored.written(); len(writes) != 0 {
		t.Fatalf("canceled unsubscribe was restored: %+v", writes)
	}
}

func TestRestoreACKCannotBeTakenByConcurrentSubscribe(t *testing.T) {
	for _, tc := range []struct {
		name, newTR, ackTR string
	}{
		{name: "same TR", newTR: ws.TRQuotePrice, ackTR: ws.TRQuotePrice},
		{name: "unkeyed ACK on another TR", newTR: "H0STASP0", ackTR: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := newServer()
			conn := dialTest(t, ws.Config{Approval: &staticProvider{key: "k"}, Dialer: server, Clock: &testClock{}})
			if err := conn.Subscribe(t.Context(), ws.TRQuotePrice, "005930"); err != nil {
				t.Fatal(err)
			}
			restoreSent, newSent := make(chan struct{}), make(chan struct{})
			var restoreOnce, newOnce sync.Once
			server.setReply(func(socket *fakeTransport, req wireRequest, _ []byte) {
				if req.Header.TRType != "1" {
					socket.push(okAck(req.Body.Input.TRID, ""))
					return
				}
				switch req.Body.Input.TRKey {
				case "005930":
					restoreOnce.Do(func() { close(restoreSent) })
				case "000660":
					newOnce.Do(func() { close(newSent) })
					socket.push(okAck(tc.ackTR, ""))
				}
			})
			server.conn(t, 0).drop()
			restored := server.conn(t, 1)
			select {
			case <-restoreSent:
			case <-time.After(time.Second):
				t.Fatal("restore was not sent")
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- conn.Subscribe(ctx, tc.newTR, "000660") }()
			select {
			case <-newSent:
				t.Fatal("new subscribe was sent before the indistinguishable restore ACK")
			case <-time.After(100 * time.Millisecond):
			}
			if acked, _ := conn.SubscriptionStatus(ws.TRQuotePrice, "005930"); !acked.IsZero() {
				t.Fatal("restore obtained proof without its own ACK")
			}
			restored.push(okAck(ws.TRQuotePrice, ""))
			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("new subscribe: %v", err)
				}
			case <-time.After(time.Second):
				t.Fatal("new subscribe did not proceed after the restore ACK")
			}
			for _, pair := range [][2]string{{ws.TRQuotePrice, "005930"}, {tc.newTR, "000660"}} {
				if acked, _ := conn.SubscriptionStatus(pair[0], pair[1]); acked.IsZero() {
					t.Fatalf("subscription %s %s has no ACK proof", pair[0], pair[1])
				}
			}
		})
	}
}

func TestDuplicateSubscribeKeepsOneWireRegistration(t *testing.T) {
	server := newServer()
	hook := &reconnectRecorder{}
	var mu sync.Mutex
	seen := make(map[*fakeTransport]int)
	server.setReply(func(socket *fakeTransport, req wireRequest, _ []byte) {
		if req.Header.TRType == "1" {
			mu.Lock()
			seen[socket]++
			n := seen[socket]
			mu.Unlock()
			if n > 1 {
				socket.push(`{"header":{"tr_id":"` + req.Body.Input.TRID + `"},"body":{"rt_cd":"1","msg_cd":"DUPLICATE"}}`)
				return
			}
		}
		socket.push(okAck(req.Body.Input.TRID, ""))
	})
	conn := dialTest(t, ws.Config{Approval: &staticProvider{key: "k"}, Dialer: server, Clock: &testClock{}, OnReconnect: hook.record})
	for range 2 {
		if err := conn.Subscribe(t.Context(), ws.TRQuotePrice, "000660"); err != nil {
			t.Fatalf("duplicate local subscribe = %v, want the existing ACK", err)
		}
	}
	first := server.conn(t, 0)
	if requests := first.written(); len(requests) != 1 {
		t.Fatalf("wire requests = %d, want one", len(requests))
	}
	first.drop()
	restored := server.conn(t, 1)
	waitFor(t, func() bool { return len(hook.snapshot()) > 0 })
	if requests := restored.written(); len(requests) != 1 || requests[0].Body.Input.TRKey != "000660" {
		t.Fatalf("restored requests = %+v, want the held pair once", requests)
	}
}
