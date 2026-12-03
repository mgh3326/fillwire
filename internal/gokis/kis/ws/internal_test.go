package ws

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"slices"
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
	conn     *Conn
	silent   string
	reject   string
	writeErr error
	writes   chan subscription
	once     sync.Once
	closed   chan struct{}
}

type restoreRetryClock struct {
	waits  chan chan time.Time
	delays chan time.Duration
}

func (c *restoreRetryClock) Now() time.Time { return time.Now() }
func (c *restoreRetryClock) After(delay time.Duration) <-chan time.Time {
	fired := make(chan time.Time, 1)
	if c.delays != nil {
		c.delays <- delay
	}
	c.waits <- fired
	return fired
}

type observedContext struct {
	context.Context
	entered chan struct{}
	once    sync.Once
}

func (c *observedContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.entered) })
	return c.Context.Done()
}

func TestUnsubscribeAfterInFlightSubscribeClearsRestoreProof(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	c := &Conn{ctx: ctx, done: make(chan struct{}), stopped: make(chan struct{}),
		clock: systemClock{}, generation: 1, changed: make(chan struct{}), ackSlot: make(chan struct{}, 1),
		proofs: map[subscription]subscriptionProof{}, sent: map[subscription]bool{},
		failed: map[subscription]int{}, material: map[string]aesMaterial{}}
	socket := &restoreProbeTransport{conn: c, writes: make(chan subscription, 4), closed: make(chan struct{})}
	c.transport = socket
	c.writeMu.Lock()
	var unlock sync.Once
	defer unlock.Do(c.writeMu.Unlock)
	subDone, unsubDone := make(chan error, 1), make(chan error, 1)
	go func() { subDone <- c.Subscribe(ctx, "H0STASP0", "005930") }()
	deadline := time.Now().Add(time.Second)
	for len(c.ackSlot) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("subscribe did not acquire the ACK slot")
		}
		time.Sleep(time.Millisecond)
	}
	unsubCtx := &observedContext{Context: ctx, entered: make(chan struct{})}
	go func() { unsubDone <- c.Unsubscribe(unsubCtx, "H0STASP0", "005930") }()
	select {
	case <-unsubCtx.entered:
	case <-time.After(time.Second):
		t.Fatal("unsubscribe did not wait for the ACK slot")
	}
	unlock.Do(c.writeMu.Unlock)
	if err := <-subDone; err != nil {
		t.Fatalf("subscribe = %v", err)
	}
	if err := <-unsubDone; err != nil {
		t.Fatalf("unsubscribe = %v", err)
	}
	if acked, _ := c.SubscriptionStatus("H0STASP0", "005930"); !acked.IsZero() {
		t.Fatal("unsubscribe left an acknowledged restore proof behind")
	}
	c.mu.Lock()
	remaining := slices.Contains(c.subs, subscription{"H0STASP0", "005930"})
	c.mu.Unlock()
	if remaining {
		t.Fatal("unsubscribe left the pair in the restore list")
	}
}

func TestUnsentUnsubscribeKeepsBrokerRegistrationReusable(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	c := &Conn{ctx: ctx, done: make(chan struct{}), stopped: make(chan struct{}),
		clock: systemClock{}, generation: 1, changed: make(chan struct{}), ackSlot: make(chan struct{}, 1),
		proofs: map[subscription]subscriptionProof{}, sent: map[subscription]bool{},
		failed: map[subscription]int{}, material: map[string]aesMaterial{}}
	socket := &restoreProbeTransport{conn: c, silent: "000660", writes: make(chan subscription, 4), closed: make(chan struct{})}
	c.transport = socket
	if err := c.Subscribe(ctx, "H0STASP0", "005930"); err != nil {
		t.Fatal(err)
	}
	<-socket.writes
	blocked := make(chan error, 1)
	go func() { blocked <- c.Subscribe(ctx, "H0STCNT0", "000660") }()
	select {
	case <-socket.writes:
	case <-time.After(time.Second):
		t.Fatal("other subscription did not take the ACK slot")
	}
	canceled, stop := context.WithCancel(ctx)
	stop()
	if err := c.Unsubscribe(canceled, "H0STASP0", "005930"); !errors.Is(err, context.Canceled) {
		t.Fatalf("unsent unsubscribe = %v", err)
	}
	var ack ackMessage
	ack.Header.TRID, ack.Body.RTCD = "H0STCNT0", "0"
	if err := c.applyAck(ack); err != nil {
		t.Fatal(err)
	}
	if err := <-blocked; err != nil {
		t.Fatal(err)
	}
	if err := c.Subscribe(ctx, "H0STASP0", "005930"); err != nil {
		t.Fatalf("reuse of broker-held subscription = %v", err)
	}
	select {
	case pair := <-socket.writes:
		t.Fatalf("sent a duplicate subscription for broker-held pair %+v", pair)
	default:
	}
	if acked, _ := c.SubscriptionStatus("H0STASP0", "005930"); acked.IsZero() {
		t.Fatal("reused subscription has no acknowledged proof")
	}
}

func TestFailedRetryKeepsExistingRestoreEntry(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	pair := subscription{"H0STASP0", "005930"}
	c := &Conn{ctx: ctx, done: make(chan struct{}), stopped: make(chan struct{}),
		clock: systemClock{}, generation: 1, changed: make(chan struct{}), ackSlot: make(chan struct{}, 1),
		subs: []subscription{pair}, failed: map[subscription]int{pair: 1},
		proofs: map[subscription]subscriptionProof{}, sent: map[subscription]bool{}, material: map[string]aesMaterial{}}
	c.transport = &restoreProbeTransport{conn: c, reject: pair.key, writes: make(chan subscription, 2), closed: make(chan struct{})}
	if err := c.Subscribe(ctx, pair.tr, pair.key); !errors.Is(err, ErrSubscribeFailed) {
		t.Fatalf("retry = %v, want rejection", err)
	}
	c.mu.Lock()
	kept := slices.Contains(c.subs, pair) && c.failed[pair] != 0
	c.mu.Unlock()
	if !kept {
		t.Fatal("failed retry removed an existing owner's restore and recovery state")
	}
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
	if t.writeErr != nil {
		return t.writeErr
	}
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
	if pair.key == t.reject {
		var ack ackMessage
		ack.Header.TRID, ack.Body.RTCD = pair.tr, "1"
		return t.conn.applyAck(ack)
	}
	if pair.key != t.silent {
		var ack ackMessage
		ack.Header.TRID, ack.Body.RTCD = pair.tr, "0"
		return t.conn.applyAck(ack)
	}
	return nil
}

func TestUncertainWriteRetiresSocketBeforeNextACK(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	c := &Conn{ctx: ctx, done: make(chan struct{}), stopped: make(chan struct{}),
		clock: systemClock{}, generation: 1, ackSlot: make(chan struct{}, 1),
		proofs: map[subscription]subscriptionProof{}, sent: map[subscription]bool{},
		failed: map[subscription]int{}, material: map[string]aesMaterial{}}
	socket := &restoreProbeTransport{conn: c, writeErr: io.ErrUnexpectedEOF, writes: make(chan subscription, 1), closed: make(chan struct{})}
	c.transport = socket
	if err := c.Subscribe(ctx, "H0STASP0", "005930"); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("subscribe write = %v", err)
	}
	select {
	case <-socket.closed:
	default:
		t.Fatal("socket remained usable after a write with uncertain delivery")
	}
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
	failures := make(chan Subscription, 1)
	bad := subscription{TRExecutionLive, "HTS_EXAMPLE"}
	good := subscription{"H0STCNT0", "005930"}
	clock := &restoreRetryClock{waits: make(chan chan time.Time, 1)}
	c := &Conn{
		ctx: ctx, done: make(chan struct{}), stopped: make(chan struct{}),
		clock: clock, generation: 1, subs: []subscription{bad, good}, restore: []subscription{bad, good},
		ackSlot: make(chan struct{}, 1), sent: map[subscription]bool{},
		proofs: map[subscription]subscriptionProof{}, material: map[string]aesMaterial{},
		onReconnect:      func(info ReconnectInfo) { notices <- info },
		onRestoreFailure: func(pair Subscription) { failures <- pair },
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
	case failed := <-failures:
		if failed != (Subscription{TR: bad.tr, Key: bad.key}) {
			t.Fatalf("immediate restore failure = %+v", failed)
		}
	default:
		t.Fatal("execution restore failure was not reported before redial")
	}
	select {
	case <-finished:
	case <-time.After(time.Second):
		t.Fatal("retired restore pass did not stop")
	}

	second := &restoreProbeTransport{conn: c, silent: bad.key, writes: make(chan subscription, 4), closed: make(chan struct{})}
	c.mu.Lock()
	c.transport, c.generation, c.restore = second, 2, []subscription{good}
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
	if got := <-second.writes; got != good {
		t.Fatalf("first request on replacement socket = %+v, want %+v", got, good)
	}
	// A healthy socket must retry the skipped execution feed without waiting
	// for another unrelated disconnect.
	var tick chan time.Time
	select {
	case tick = <-clock.waits:
	case <-time.After(time.Second):
		t.Fatal("skipped execution feed was not scheduled for recovery")
	}
	second.silent = ""
	tick <- time.Now()
	select {
	case got := <-second.writes:
		if got != bad {
			t.Fatalf("retry sent %+v, want %+v", got, bad)
		}
	case <-time.After(time.Second):
		t.Fatal("healthy socket did not retry the silent execution pair")
	}
	deadline := time.Now().Add(time.Second)
	for {
		if acked, _ := c.SubscriptionStatus(bad.tr, bad.key); !acked.IsZero() {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("retried execution feed has no ACK proof")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestFailedRestoreRetryDoesNotRepeatReconnectNotification(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	bad := subscription{"H0STASP0", "000660"}
	good := subscription{"H0STCNT0", "005930"}
	clock := &restoreRetryClock{waits: make(chan chan time.Time, 1)}
	notices := make(chan ReconnectInfo, 2)
	c := &Conn{ctx: ctx, done: make(chan struct{}), stopped: make(chan struct{}), clock: clock,
		generation: 1, subs: []subscription{bad, good}, restore: []subscription{good},
		ackSlot: make(chan struct{}, 1), sent: map[subscription]bool{},
		failed: map[subscription]int{bad: 1}, proofs: map[subscription]subscriptionProof{},
		material: map[string]aesMaterial{}, onReconnect: func(info ReconnectInfo) { notices <- info }}
	c.transport = &restoreProbeTransport{conn: c, reject: bad.key, writes: make(chan subscription, 4), closed: make(chan struct{})}
	go c.resubscribe(1, 1)
	select {
	case <-notices:
	case <-time.After(time.Second):
		t.Fatal("partial reconnect was not reported")
	}
	var tick chan time.Time
	select {
	case tick = <-clock.waits:
	case <-time.After(time.Second):
		t.Fatal("failed pair was not scheduled")
	}
	tick <- time.Now()
	select {
	case <-clock.waits:
	case <-time.After(time.Second):
		t.Fatal("rejected retry was not rescheduled")
	}
	select {
	case info := <-notices:
		t.Fatalf("unchanged retry repeated reconnect notification: %+v", info)
	default:
	}
}

func TestRestoreRetriesGiveOtherFailedPairsATurn(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	bad := subscription{"H0STASP0", "000660"}
	other := subscription{"H0STASP0", "035720"}
	good := subscription{"H0STCNT0", "005930"}
	clock := &restoreRetryClock{waits: make(chan chan time.Time, 1), delays: make(chan time.Duration, 3)}
	notices := make(chan ReconnectInfo, 1)
	c := &Conn{ctx: ctx, done: make(chan struct{}), stopped: make(chan struct{}), clock: clock,
		generation: 1, subs: []subscription{bad, other, good}, restore: []subscription{good},
		ackSlot: make(chan struct{}, 1), sent: map[subscription]bool{},
		failed: map[subscription]int{bad: 1, other: 1}, proofs: map[subscription]subscriptionProof{},
		material: map[string]aesMaterial{}, onReconnect: func(info ReconnectInfo) { notices <- info }}
	socket := &restoreProbeTransport{conn: c, reject: bad.key, writes: make(chan subscription, 4), closed: make(chan struct{})}
	c.transport = socket
	go c.resubscribe(1, 1)
	select {
	case <-notices:
	case <-time.After(time.Second):
		t.Fatal("partial restore was not reported")
	}
	if got := <-socket.writes; got != good {
		t.Fatalf("first restore = %+v", got)
	}
	if delay := <-clock.delays; delay != 5*time.Second {
		t.Fatalf("initial retry delay = %v", delay)
	}
	(<-clock.waits) <- time.Now()
	if got := <-socket.writes; got != bad {
		t.Fatalf("first retry = %+v, want %+v", got, bad)
	}
	if delay := <-clock.delays; delay != 5*time.Second {
		t.Fatalf("other pair's retry delay = %v", delay)
	}
	(<-clock.waits) <- time.Now()
	if got := <-socket.writes; got != other {
		t.Fatalf("second retry = %+v, want %+v", got, other)
	}
	if delay := <-clock.delays; delay != 10*time.Second {
		t.Fatalf("repeated failure delay = %v, want 10s", delay)
	}
	if acked, _ := c.SubscriptionStatus(other.tr, other.key); acked.IsZero() {
		t.Fatal("other failed pair did not recover")
	}
}
