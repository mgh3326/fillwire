package ws

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"sync"
	"testing"
	"time"
)

// Material arrives either literally or base64-encoded, and the literal reading
// wins when it already has an accepted length.
func TestDecodeMaterial(t *testing.T) {
	literal24 := "SAMPLEKEYSAMPLEKEYSAMPLE" // valid base64 text and a valid 24-byte key
	for _, testCase := range []struct {
		name string
		raw  string
		want []int
		out  string
		fail bool
	}{
		{name: "literal 16-byte iv", raw: "SAMPLE-IV-000000", want: ivLengths, out: "SAMPLE-IV-000000"},
		{name: "literal 32-byte key", raw: "AES-SAMPLE-AES-SAMPLE-AES-SAMPLE", want: keyLengths, out: "AES-SAMPLE-AES-SAMPLE-AES-SAMPLE"},
		{name: "literal 24-byte key beats its base64 reading", raw: literal24, want: keyLengths, out: literal24},
		{name: "base64 16-byte iv", raw: base64.StdEncoding.EncodeToString([]byte("SAMPLE-IV-000001")), want: ivLengths, out: "SAMPLE-IV-000001"},
		{name: "wrong length", raw: "too-short", want: ivLengths, fail: true},
		{name: "base64 of a wrong length", raw: base64.StdEncoding.EncodeToString([]byte("nine char")), want: ivLengths, fail: true},
		{name: "not base64 either", raw: "!!!!!!!!!!!!!!!!!", want: ivLengths, fail: true},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			got, err := decodeMaterial(testCase.raw, testCase.want)
			if testCase.fail {
				if !errors.Is(err, errBadMaterial) {
					t.Fatalf("err = %v, want errBadMaterial", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("err = %v", err)
			}
			if string(got) != testCase.out {
				t.Fatalf("got %q, want %q", got, testCase.out)
			}
		})
	}
}

// A frame is only a realtime frame when it has the documented shape.
func TestParseRealtime(t *testing.T) {
	for _, testCase := range []struct {
		name string
		raw  string
		ok   bool
		want realtimeFrame
	}{
		{
			name: "plaintext",
			raw:  "0|H0STCNT0|001|005930^091000^71000^001",
			ok:   true,
			want: realtimeFrame{Encrypted: false, TR: "H0STCNT0", Count: 1, Payload: "005930^091000^71000^001"},
		},
		{
			name: "encrypted",
			raw:  "1|H0STCNI0|001|Y2lwaGVy",
			ok:   true,
			want: realtimeFrame{Encrypted: true, TR: "H0STCNI0", Count: 1, Payload: "Y2lwaGVy"},
		},
		{
			name: "payload keeps its own pipes",
			raw:  "0|H0STASP0|002|a|b|c",
			ok:   true,
			want: realtimeFrame{TR: "H0STASP0", Count: 2, Payload: "a|b|c"},
		},
		{name: "system message", raw: `{"header":{"tr_id":"PINGPONG"}}`},
		{name: "too few segments", raw: "0|H0STCNT0|001"},
		{name: "unknown encryption flag", raw: "2|H0STCNT0|001|x"},
		{name: "non-numeric count", raw: "0|H0STCNT0|abc|x"},
		{name: "empty transaction", raw: "0||001|x"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			got, ok := parseRealtime([]byte(testCase.raw))
			if ok != testCase.ok {
				t.Fatalf("ok = %v, want %v", ok, testCase.ok)
			}
			if ok && got != testCase.want {
				t.Fatalf("got %+v, want %+v", got, testCase.want)
			}
		})
	}
}

// Fields split on '^' when present and on '|' otherwise, dropping the empty
// segments a pipe-separated payload leaves behind.
func TestSplitFields(t *testing.T) {
	if got := splitFields("a^b^^c"); !equal(got, []string{"a", "b", "", "c"}) {
		t.Fatalf("caret split = %v", got)
	}
	if got := splitFields("a|b||c"); !equal(got, []string{"a", "b", "c"}) {
		t.Fatalf("pipe split = %v", got)
	}
	if got := splitFields(""); len(got) != 0 {
		t.Fatalf("empty payload = %v", got)
	}
	if got := field([]string{"a"}, 5); got != "" {
		t.Fatalf("out-of-range field = %q, want \"\"", got)
	}
}

// A corrupt ciphertext is reported, never returned as plausible plaintext.
func TestDecryptRejectsBadInput(t *testing.T) {
	material, err := newMaterial("AES-SAMPLE-AES-SAMPLE-AES-SAMPLE", "SAMPLE-IV-000000")
	if err != nil {
		t.Fatalf("newMaterial: %v", err)
	}
	for _, testCase := range []struct{ name, payload string }{
		{"not base64", "!!!not-base64!!!"},
		{"not a block multiple", base64.StdEncoding.EncodeToString([]byte("short"))},
		{"bad padding", base64.StdEncoding.EncodeToString(make([]byte, 32))},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			if plain, err := material.decrypt(testCase.payload); err == nil {
				t.Fatalf("decrypt accepted %q -> %q", testCase.payload, plain)
			}
		})
	}
}

// Backoff grows, is capped, and never returns a delay below the minimum.
func TestBackoffBounded(t *testing.T) {
	backoff := BackoffConfig{Min: 10 * time.Millisecond, Max: 80 * time.Millisecond, Factor: 2, Jitter: -1}.normalized()
	want := []time.Duration{10, 20, 40, 80, 80, 80}
	for i, expected := range want {
		if got := backoff.delay(i + 1); got != expected*time.Millisecond {
			t.Fatalf("delay(%d) = %v, want %v", i+1, got, expected*time.Millisecond)
		}
	}
	if got := backoff.delay(1000); got != 80*time.Millisecond {
		t.Fatalf("delay(1000) = %v, want the cap", got)
	}

	defaults := BackoffConfig{}.normalized()
	if defaults.Max != defaultBackoffMax || defaults.Min != defaultBackoffMin {
		t.Fatalf("defaults = %+v", defaults)
	}
	jittered := BackoffConfig{Min: 100 * time.Millisecond, Max: time.Second, Factor: 2, Jitter: 0.5}
	for attempt := 1; attempt < 10; attempt++ {
		got := jittered.normalized().delay(attempt)
		if got < 100*time.Millisecond || got > time.Second {
			t.Fatalf("jittered delay(%d) = %v, outside [Min, Max]", attempt, got)
		}
	}
}

// OPSP8996 must never be reachable through the reissuable set: that is what
// keeps an occupied session from turning into an approval-key churn loop.
func TestSessionOccupiedIsNotReissuable(t *testing.T) {
	if reissuable(msgCodeSessionOccupied) {
		t.Fatalf("%s is in the reissuable set; an occupied session would churn approval keys", msgCodeSessionOccupied)
	}
	if !reissuable(msgCodeApprovalRejected) {
		t.Fatalf("%s should be reissuable", msgCodeApprovalRejected)
	}
	if got := classifyAck("H0STCNI0", "9", msgCodeSessionOccupied, "ALREADY IN USE"); !errors.Is(got, ErrSessionOccupied) {
		t.Fatalf("classifyAck(OPSP8996) = %v, want ErrSessionOccupied", got)
	}
	if got := classifyAck("H0STCNI0", "9", msgCodeApprovalRejected, ""); !errors.Is(got, ErrApprovalRejected) {
		t.Fatalf("classifyAck(OPSP0011) = %v, want ErrApprovalRejected", got)
	}
	if got := classifyAck("H0STCNI0", "0", "MCA00000", "OK"); got != nil {
		t.Fatalf("classifyAck(success) = %v, want nil", got)
	}
}

func equal(got, want []string) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

// restoreProbeTransport answers every pair except the deliberately silent one.
// It drives the same ACK handler as the reader without a network socket.
type restoreProbeTransport struct {
	conn   *Conn
	silent string
	writes chan subscription
	once   sync.Once
	closed chan struct{}
}

func (t *restoreProbeTransport) Read(ctx context.Context) ([]byte, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-t.closed:
		return nil, io.EOF
	}
}

func (t *restoreProbeTransport) Write(_ context.Context, data []byte) error {
	var request struct {
		Body struct {
			Input struct {
				TRID  string `json:"tr_id"`
				TRKey string `json:"tr_key"`
			} `json:"input"`
		} `json:"body"`
	}
	if err := json.Unmarshal(data, &request); err != nil {
		return err
	}
	pair := subscription{request.Body.Input.TRID, request.Body.Input.TRKey}
	t.writes <- pair
	if pair.key != t.silent {
		var ack ackMessage
		ack.Header.TRID, ack.Body.RTCD = pair.tr, "0"
		return t.conn.applyAck(ack)
	}
	return nil
}

func (t *restoreProbeTransport) WriteControl(context.Context, int, []byte) error { return nil }
func (t *restoreProbeTransport) Close() error {
	t.once.Do(func() { close(t.closed) })
	return nil
}

func TestReconnectSkipsSilentRestoreOnNextSocket(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	notices := make(chan ReconnectInfo, 2)
	bad := subscription{"H0STASP0", "000660"}
	good := subscription{"H0STCNT0", "005930"}
	c := &Conn{
		ctx: ctx, done: make(chan struct{}), stopped: make(chan struct{}),
		clock: systemClock{}, generation: 1, subs: []subscription{bad, good},
		proofs: map[subscription]subscriptionProof{}, material: map[string]aesMaterial{},
		onReconnect: func(info ReconnectInfo) { notices <- info },
	}
	first := &restoreProbeTransport{conn: c, silent: bad.key, writes: make(chan subscription, 4), closed: make(chan struct{})}
	c.transport = first
	finished := make(chan struct{})
	go func() { c.resubscribe(1, 1); close(finished) }()
	select {
	case got := <-first.writes:
		if got != bad {
			t.Fatalf("first restore = %+v, want silent %+v", got, bad)
		}
	case <-time.After(time.Second):
		t.Fatal("silent restore was not sent")
	}
	// Simulate the restore ACK deadline firing. abandonACK is exactly the
	// path request takes after its waiting context expires.
	c.mu.Lock()
	waiter := c.pending[0]
	c.mu.Unlock()
	c.abandonACK(waiter)
	select {
	case <-finished:
	case <-time.After(time.Second):
		t.Fatal("retired restore pass did not stop")
	}

	second := &restoreProbeTransport{conn: c, silent: bad.key, writes: make(chan subscription, 4), closed: make(chan struct{})}
	c.mu.Lock()
	c.transport, c.generation = second, 2
	c.mu.Unlock()
	go c.resubscribe(2, 2)
	select {
	case info := <-notices:
		if info.Subscriptions != 1 {
			t.Fatalf("restored subscriptions = %d, want 1", info.Subscriptions)
		}
		if len(info.FailedSubscriptions) != 1 || info.FailedSubscriptions[0] != (Subscription{TR: bad.tr, Key: bad.key}) {
			t.Fatalf("failed subscriptions = %+v, want the silent pair", info.FailedSubscriptions)
		}
	case <-time.After(time.Second):
		t.Fatal("healthy later subscription and reconnect notification were blocked by the silent pair")
	}
	if acked, _ := c.SubscriptionStatus(good.tr, good.key); acked.IsZero() {
		t.Fatal("healthy subscription has no ACK proof")
	}
	if acked, _ := c.SubscriptionStatus(bad.tr, bad.key); !acked.IsZero() {
		t.Fatal("silent subscription was reported as acknowledged")
	}
	// Once the failure was reported, a later independent reconnect retries it.
	c.dropTransport()
	third := &restoreProbeTransport{conn: c, writes: make(chan subscription, 4), closed: make(chan struct{})}
	c.mu.Lock()
	c.transport, c.generation = third, 3
	c.mu.Unlock()
	go c.resubscribe(3, 3)
	select {
	case info := <-notices:
		if info.Subscriptions != 2 || len(info.FailedSubscriptions) != 0 {
			t.Fatalf("subsequent restore = %+v, want both pairs", info)
		}
	case <-time.After(time.Second):
		t.Fatal("later reconnect did not retry the silent pair")
	}
}
