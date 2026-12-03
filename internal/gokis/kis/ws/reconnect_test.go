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
