package reader

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/gokis/kis/ws"
	"github.com/mgh3326/fillwire/internal/testutil"
)

type reconnectFallback struct{ reissueCalls atomic.Int32 }

func (*reconnectFallback) ApprovalKey(context.Context) (string, error) {
	return "synthetic-rest-key", nil
}

func (p *reconnectFallback) Reissue(context.Context) (string, error) {
	p.reissueCalls.Add(1)
	return "synthetic-rest-reissue", nil
}

type observedCacheOnlyProvider struct {
	*ApprovalProvider
	reissueCalls atomic.Int32
}

func (p *observedCacheOnlyProvider) Reissue(ctx context.Context) (string, error) {
	p.reissueCalls.Add(1)
	return p.ApprovalProvider.Reissue(ctx)
}

type reconnectTransport struct {
	in         chan []byte
	closed     chan struct{}
	onWrite    func(*reconnectTransport, []byte)
	subscribed chan struct{}
	writes     atomic.Int32
	once       sync.Once
}

func newReconnectTransport(onWrite func(*reconnectTransport, []byte)) *reconnectTransport {
	return &reconnectTransport{
		in:         make(chan []byte, 8),
		closed:     make(chan struct{}),
		onWrite:    onWrite,
		subscribed: make(chan struct{}),
	}
}

func (t *reconnectTransport) Read(ctx context.Context) ([]byte, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-t.closed:
		// A frame queued before the drop is still delivered before EOF.
		select {
		case frame := <-t.in:
			return frame, nil
		default:
			return nil, io.EOF
		}
	case frame := <-t.in:
		return frame, nil
	}
}

func (t *reconnectTransport) Write(_ context.Context, frame []byte) error {
	t.writes.Add(1)
	if t.onWrite != nil {
		t.onWrite(t, frame)
	}
	return nil
}

func (*reconnectTransport) WriteControl(context.Context, int, []byte) error { return nil }

func (t *reconnectTransport) Close() error {
	t.once.Do(func() { close(t.closed) })
	return nil
}

func (t *reconnectTransport) drop() { _ = t.Close() }

func (t *reconnectTransport) push(frame string) {
	select {
	case t.in <- []byte(frame):
	case <-t.closed:
	}
}

func reconnectACK(t *reconnectTransport, raw []byte, msgCD, msg1 string) {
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
	if msgCD == "" {
		msgCD = "MCA00000"
	}
	t.push(`{"header":{"tr_id":"` + request.Body.Input.TRID + `"},"body":{"rt_cd":"0","msg_cd":"` + msgCD + `","msg1":"` + msg1 + `","output":{}}}`)
	if msgCD == "MCA00000" {
		select {
		case <-t.subscribed:
		default:
			close(t.subscribed)
		}
	}
}

// gatedClock holds every reconnect backoff until the test releases it, so the
// reader's own reaction decides the outcome, not the wall clock. Each backoff
// is announced on parked and fires only when the test sends on its channel.
type gatedClock struct {
	now    time.Time
	parked chan chan time.Time
}

func (c gatedClock) Now() time.Time { return c.now }

func (c gatedClock) After(time.Duration) <-chan time.Time {
	fire := make(chan time.Time, 1)
	c.parked <- fire
	return fire
}

func TestCacheOnlyReconnectOPSP0011TerminatesReader(t *testing.T) {
	mini, redisClient := testutil.Redis(t)
	if err := mini.Set(approvalCacheKey, "cached-synthetic-key"); err != nil {
		t.Fatal(err)
	}
	fallback := &reconnectFallback{}
	baseProvider, err := NewApprovalProviderWithMode(redisClient, fallback, ApprovalModeCacheOnly)
	if err != nil {
		t.Fatal(err)
	}
	provider := &observedCacheOnlyProvider{ApprovalProvider: baseProvider}
	first := newReconnectTransport(func(transport *reconnectTransport, raw []byte) {
		reconnectACK(transport, raw, "", "SUBSCRIBE SUCCESS")
	})
	rejectionSeen := make(chan struct{}, 1)
	second := newReconnectTransport(func(transport *reconnectTransport, raw []byte) {
		// Recorded before the ACK is delivered: the reader can only end on this
		// rejection after rejectionSeen is already set.
		select {
		case rejectionSeen <- struct{}{}:
		default:
		}
		reconnectACK(transport, raw, "OPSP0011", "approval rejected")
	})
	var dials atomic.Int32
	parked := make(chan chan time.Time, 4)
	cfg := Config{
		Endpoint:    "live",
		HTSID:       "HTS_EXAMPLE",
		Approval:    provider,
		EventBuffer: 1,
		Backoff:     ws.BackoffConfig{Min: 10 * time.Millisecond, Max: 10 * time.Millisecond, Factor: 1, Jitter: -1},
		Clock:       gatedClock{now: time.Date(2026, time.September, 9, 21, 0, 0, 0, time.FixedZone("KST", 9*60*60)), parked: parked},
		Dialer: ws.DialerFunc(func(context.Context, string) (ws.Transport, error) {
			switch dials.Add(1) {
			case 1:
				return first, nil
			case 2:
				return second, nil
			default:
				return nil, errors.New("bounded synthetic reconnect dial")
			}
		}),
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- New(cfg).Run(ctx, make(chan ws.Event, 1)) }()
	select {
	case <-first.subscribed:
	case err := <-done:
		t.Fatalf("Reader.Run returned before the initial subscription: %v", err)
	}
	first.drop()
	// The reader backs off once before its reconnect; release that backoff so
	// the second socket dials, and only then can it be rejected.
	select {
	case fire := <-parked:
		fire <- time.Time{}
	case err := <-done:
		t.Fatalf("Reader.Run returned before the reconnect backoff: %v", err)
	}
	// No backoff is released after the rejection, so the reader alone decides:
	// it must end with the cache-only failure, not dial again.
	select {
	case <-rejectionSeen:
		// The bound is a failure-only clock: a reader that ignores the terminal
		// signal parks and never returns, so it fails here by name. It is never
		// reached on the passing path, where done arrives at once.
		select {
		case err = <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("Reader.Run did not end within 10s after the synthetic OPSP0011 rejection; it ignored the terminal approval signal")
		}
	case err = <-done:
		select {
		case <-rejectionSeen:
		default:
			t.Fatalf("Reader.Run returned before the synthetic OPSP0011 ACK: %v", err)
		}
	}
	if !errors.Is(err, ErrCacheOnlyApprovalUnavailable) {
		t.Fatalf("Reader.Run error = %v, want named cache-only failure", err)
	}
	if got := ProcessExitCode(err); got != ExitCodeCacheOnlyApprovalUnavailable {
		t.Fatalf("process exit code = %d, want %d", got, ExitCodeCacheOnlyApprovalUnavailable)
	}
	if got := provider.reissueCalls.Load(); got != 1 {
		t.Fatalf("go-kis Reissue calls observed = %d, want 1", got)
	}
	if got := fallback.reissueCalls.Load(); got != 0 {
		t.Fatalf("REST reissue calls = %d, want 0", got)
	}
	if got := dials.Load(); got != 2 {
		t.Fatalf("KIS dials = %d, want initial plus one reconnect", got)
	}
	if got := second.writes.Load(); got < 1 {
		t.Fatalf("reconnect subscribe writes = %d, want at least 1", got)
	}
	if got, err := mini.Get(approvalCacheKey); err != nil || got != "cached-synthetic-key" {
		t.Fatalf("cached approval after reconnect failure = %q, %v", got, err)
	}
}
