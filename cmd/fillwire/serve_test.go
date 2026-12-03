package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/gokis/kis/ws"
	"github.com/mgh3326/fillwire/internal/reader"
	"github.com/mgh3326/fillwire/internal/tossws"
)

func TestCommandHelp(t *testing.T) {
	for _, command := range []string{
		"fillwire", "run", "serve", "binance-demo", "upbit", "upbit-fills", "alpaca", "nhplug-ws", "coverage", "bookrec", "edge-canary",
		"execmock", "execsim", "execupbit", "gatewayd", "kis-mock-edge", "kis-mock-read", "market-tap", "chart-api", "daily-candles",
		"binance-bars", "kr-auction-compare", "kr-disclosures", "toss-flows",
	} {
		t.Run(command, func(t *testing.T) {
			child := exec.Command(os.Args[0], "-test.run=^TestDispatchProcess$", "--", command, "--help")
			output, err := child.CombinedOutput()
			if err != nil || !(strings.Contains(strings.ToLower(string(output)), "usage") || strings.Contains(string(output), "사용법")) {
				t.Fatalf("fillwire %s --help: %v\n%s", command, err, output)
			}
		})
	}
}

func TestRootHelpPreservesDeploySmokeContract(t *testing.T) {
	for _, option := range []string{"--help", "-help", "-h"} {
		t.Run(option, func(t *testing.T) {
			child := exec.Command(os.Args[0], "-test.run=^TestDispatchProcess$", "--", option)
			output, err := child.CombinedOutput()
			if err != nil {
				t.Fatalf("fillwire %s: %v\n%s", option, err, output)
			}
			for _, want := range []string{"Usage of", "-config string", "serve"} {
				if !strings.Contains(string(output), want) {
					t.Errorf("fillwire %s missing %q:\n%s", option, want, output)
				}
			}
		})
	}
}

func TestDispatchProcess(t *testing.T) {
	if args := os.Args[1:]; len(args) >= 3 && args[1] == "--" {
		os.Exit(dispatch(args[2:]))
	}
}

func TestServeRegistryIsOptInAndHasNoOrderModules(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	defaults, address, err := serveModules(nil, logger)
	if err != nil || address != "127.0.0.1:8792" {
		t.Fatalf("default serve config: address=%q, err=%v", address, err)
	}
	var sections []string
	for _, slot := range defaults {
		sections = append(sections, slot.name)
		if slot.Module != nil {
			t.Errorf("%s enabled by default", slot.name)
		}
	}
	want := []string{"alpaca", "binance_demo", "gatewayd", "kis_book_tape", "kis_fills", "kis_futures", "kis_quotes", "quotes", "toss_ws", "upbit", "upbit_fills"}
	if !reflect.DeepEqual(sections, want) {
		t.Fatalf("serve registered %v, want %v", sections, want)
	}
	for _, section := range []string{"alpaca", "binance_demo", "upbit_fills", "gatewayd", "kis_book_tape", "kis_fills", "kis_futures", "kis_quotes", "books", "quotes", "toss_ws", "upbit", "execmock", "execsim", "execupbit", "kis-mock-edge"} {
		t.Run(section, func(t *testing.T) {
			slots, _, err := serveModules([]byte("["+section+"]\nenabled = true"), logger)
			if err != nil {
				t.Fatal(err)
			}
			var active []string
			for _, slot := range slots {
				if slot.Module != nil {
					active = append(active, slot.Module.Name())
				}
			}
			var expected []string
			switch section {
			case "kis_fills", "kis_futures", "kis_quotes", "kis_book_tape":
				expected = []string{section, "kis_session"}
			case "books":
				expected = []string{"kis_quotes", "kis_session"}
			case "alpaca", "binance_demo", "upbit_fills", "gatewayd", "quotes", "toss_ws", "upbit":
				expected = []string{section}
			}
			if !reflect.DeepEqual(active, expected) {
				t.Fatalf("active modules = %v, want %v", active, expected)
			}
		})
	}
}

func TestSupervisorRestartsOnlyFailedModule(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	var stableStarts, flakyStarts atomic.Int32
	fail := make(chan struct{})
	firstStarted := make(chan struct{})
	secondStarted := make(chan struct{})
	stableStarted := make(chan struct{})
	s := newSupervisor([]*moduleSlot{
		{name: "stable", Module: &serviceModule{name: "stable", start: func(ctx context.Context, ready func()) error {
			stableStarts.Add(1)
			ready()
			close(stableStarted)
			<-ctx.Done()
			return ctx.Err()
		}}},
		{name: "flaky", Module: &serviceModule{name: "flaky", start: func(ctx context.Context, ready func()) error {
			ready()
			if flakyStarts.Add(1) == 1 {
				close(firstStarted)
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-fail:
					panic("fake crash")
				}
			}
			close(secondStarted)
			<-ctx.Done()
			return ctx.Err()
		}}},
		{name: "off"},
	}, logger)
	s.retryMin, s.retryMax = 25*time.Millisecond, 100*time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	done := make(chan struct{})
	go func() { defer close(done); s.run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })

	wait := func(started <-chan struct{}) {
		t.Helper()
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("module did not start")
		}
	}
	checkHealth := func(restarts uint64) {
		t.Helper()
		resp := httptest.NewRecorder()
		s.health(resp, httptest.NewRequest(http.MethodGet, "/healthz", nil))
		var body struct {
			Modules map[string]moduleStatus
		}
		if err := json.Unmarshal(resp.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		want := map[string]moduleStatus{
			"stable": {State: "running"},
			"flaky":  {State: "running", Restarts: restarts},
			"off":    {State: "disabled"},
		}
		if resp.Code != http.StatusOK || !reflect.DeepEqual(body.Modules, want) {
			t.Fatalf("health HTTP %d: %+v, want 200 and %+v", resp.Code, body.Modules, want)
		}
	}
	wait(stableStarted)
	wait(firstStarted)
	checkHealth(0)
	close(fail)
	wait(secondStarted)
	checkHealth(1)
	if stableStarts.Load() != 1 || flakyStarts.Load() != 2 {
		t.Fatalf("stable starts=%d, flaky starts=%d", stableStarts.Load(), flakyStarts.Load())
	}
}

type fakeKISSession struct {
	subscribed     chan string
	unsubscribed   chan string
	unsubscribeErr error
	subscribeErr   error
}

type unprovenKISSession struct{ fakeKISSession }

func (unprovenKISSession) SubscriptionStatus(string, string) (time.Time, time.Time) {
	return time.Time{}, time.Time{}
}

type provenKISSession struct{ fakeKISSession }

func (provenKISSession) SubscriptionStatus(string, string) (time.Time, time.Time) {
	return time.Now(), time.Time{}
}

func TestKISSessionDoesNotShareAnUnprovenRegistration(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	failure := errors.New("synthetic missing ACK")
	wire := unprovenKISSession{fakeKISSession{subscribeErr: failure}}
	key := regID{ws.TRExecutionVTS, "synthetic"}
	s := &kisSession{Session: wire, ctx: ctx, cancel: cancel, refs: map[regID]int{key: 1}}
	if err := s.Subscribe(ctx, key.tr, key.key); !errors.Is(err, failure) {
		t.Fatalf("shared unproven registration = %v, want the failed wire retry", err)
	}
	if got := s.refs[key]; got != 1 {
		t.Fatalf("references = %d, want the original holder only", got)
	}
}

func TestSharedKISReconnectWaitsForFillACK(t *testing.T) {
	var fillReconnects, tapeReconnects atomic.Int32
	s := &kisSession{
		Session: unprovenKISSession{},
		fills: &kisFillSubscription{tr: ws.TRExecutionVTS, key: "synthetic", failed: make(chan error, 1),
			reconnected: func() { fillReconnects.Add(1) }},
		tapeReconnect: func() { tapeReconnects.Add(1) },
	}
	s.onReconnect(ws.ReconnectInfo{})
	if fillReconnects.Load() != 0 {
		t.Fatal("fills received reconnect success before its ACK")
	}
	select {
	case err := <-s.fills.failed:
		t.Fatalf("an in-flight attach was reported as a restore failure: %v", err)
	default:
	}
	if tapeReconnects.Load() != 1 {
		t.Fatal("unproven fills blocked healthy tape reconnect notification")
	}
}

func TestSharedKISIgnoresStaleRestoreFailureAfterFillACK(t *testing.T) {
	var fillReconnects atomic.Int32
	s := &kisSession{
		Session: provenKISSession{},
		fills: &kisFillSubscription{tr: ws.TRExecutionVTS, key: "synthetic", failed: make(chan error, 1),
			reconnected: func() { fillReconnects.Add(1) }},
	}
	s.onReconnect(ws.ReconnectInfo{FailedSubscriptions: []ws.Subscription{{TR: ws.TRExecutionVTS, Key: "synthetic"}}})
	select {
	case err := <-s.fills.failed:
		t.Fatalf("already re-ACKed fills received stale failure: %v", err)
	default:
	}
	if fillReconnects.Load() != 1 {
		t.Fatal("recovered fills were not told to reconcile")
	}
}

func TestSharedKISIgnoresQueuedFailureAfterFillRecovery(t *testing.T) {
	h := newKISHub()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	s := &kisSession{Session: provenKISSession{}, ctx: ctx, cancel: cancel, finished: make(chan struct{})}
	h.publish(s)
	var cfg runtimeConfig
	cfg.KIS.Endpoint, cfg.KIS.HTSID = "mock", "synthetic"
	ready, recovered, done := make(chan struct{}), make(chan struct{}, 1), make(chan error, 1)
	fillsCtx, stop := context.WithCancel(ctx)
	defer stop()
	go func() {
		done <- h.fills(cfg, func() { close(ready) })(fillsCtx, make(chan ws.Event), nil, func() { recovered <- struct{}{} })
	}()
	select {
	case <-ready:
	case <-ctx.Done():
		t.Fatal("fills did not attach")
	}
	s.mu.RLock()
	s.fills.failed <- errKISExecutionRestore
	s.mu.RUnlock()
	select {
	case <-recovered:
	case err := <-done:
		t.Fatalf("already recovered fills stopped: %v", err)
	case <-ctx.Done():
		t.Fatal("recovered fills were not told to reconcile")
	}
	stop()
	<-done
}

func TestSharedKISExecutionRestoreFailureStopsOnlyFills(t *testing.T) {
	h := newKISHub()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	wire := fakeKISSession{subscribed: make(chan string, 1), unsubscribed: make(chan string, 1)}
	var tapeReconnects, fillReconnects atomic.Int32
	s := &kisSession{Session: wire, ctx: ctx, cancel: cancel, finished: make(chan struct{}),
		tapeReconnect: func() { tapeReconnects.Add(1) }}
	h.publish(s)
	var cfg runtimeConfig
	cfg.KIS.Endpoint, cfg.KIS.HTSID = "mock", "synthetic"
	ready, done := make(chan struct{}), make(chan error, 1)
	go func() {
		done <- h.fills(cfg, func() { close(ready) })(ctx, make(chan ws.Event), nil, func() { fillReconnects.Add(1) })
	}()
	select {
	case <-ready:
	case <-ctx.Done():
		t.Fatal("fills did not attach")
	}
	s.onReconnect(ws.ReconnectInfo{FailedSubscriptions: []ws.Subscription{{TR: ws.TRQuoteBook, Key: "005930"}}})
	if fillReconnects.Load() != 1 || tapeReconnects.Load() != 1 {
		t.Fatal("unrelated failure blocked healthy reconnect notifications")
	}
	s.onReconnect(ws.ReconnectInfo{FailedSubscriptions: []ws.Subscription{{TR: ws.TRExecutionVTS, Key: "synthetic"}}})
	select {
	case err := <-done:
		if !errors.Is(err, errKISExecutionRestore) {
			t.Fatalf("fills failure = %v", err)
		}
	case <-ctx.Done():
		t.Fatal("execution restore failure did not reach the fills owner")
	}
	if fillReconnects.Load() != 1 || tapeReconnects.Load() != 2 || ctx.Err() != nil {
		t.Fatal("execution failure reported fills healthy or stopped the shared session")
	}
}

func TestSharedKISRestoreFailureReachesFillsBeforeReconnect(t *testing.T) {
	h := newKISHub()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	var tapeReconnects atomic.Int32
	s := &kisSession{Session: fakeKISSession{}, ctx: ctx, cancel: cancel, finished: make(chan struct{}),
		tapeReconnect: func() { tapeReconnects.Add(1) }}
	h.publish(s)
	var cfg runtimeConfig
	cfg.KIS.Endpoint, cfg.KIS.HTSID = "mock", "synthetic"
	ready, done := make(chan struct{}), make(chan error, 1)
	go func() { done <- h.fills(cfg, func() { close(ready) })(ctx, make(chan ws.Event), nil, nil) }()
	select {
	case <-ready:
	case <-ctx.Done():
		t.Fatal("fills did not attach")
	}
	s.onRestoreFailure(ws.Subscription{TR: ws.TRExecutionVTS, Key: "synthetic"})
	select {
	case err := <-done:
		if !errors.Is(err, errKISExecutionRestore) {
			t.Fatalf("fills error = %v", err)
		}
	case <-ctx.Done():
		t.Fatal("fills owner was not notified before reconnect")
	}
	if tapeReconnects.Load() != 0 || ctx.Err() != nil {
		t.Fatal("restore failure signaled a reconnect or stopped the shared session")
	}
}

func (f fakeKISSession) Subscribe(_ context.Context, tr, key string) error {
	if f.subscribed != nil {
		f.subscribed <- tr + ":" + key
	}
	return f.subscribeErr
}

func (f fakeKISSession) Unsubscribe(_ context.Context, tr, key string) error {
	if f.unsubscribed != nil {
		f.unsubscribed <- tr + ":" + key
	}
	return f.unsubscribeErr
}

func TestSharedKISFillAttachmentLeavesQuoteAndFuturesAttached(t *testing.T) {
	h := newKISHub()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	wire := fakeKISSession{subscribed: make(chan string, 1), unsubscribed: make(chan string, 1)}
	var quotes, futures int
	s := &kisSession{Session: wire, ctx: ctx, cancel: cancel,
		quotes: func(ws.Event) { quotes++ }, futures: func(ws.Event) { futures++ }}
	h.publish(s)
	var cfg runtimeConfig
	cfg.KIS.Endpoint, cfg.KIS.HTSID = "mock", "synthetic"
	out := make(chan ws.Event)
	ready := make(chan struct{})
	fillsCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- h.fills(cfg, func() { close(ready) })(fillsCtx, out, nil, nil); close(out) }()
	select {
	case <-ready:
	case <-ctx.Done():
		t.Fatal("fill subscription never became ready")
	}
	if got := <-wire.subscribed; got != ws.TRExecutionVTS+":synthetic" {
		t.Fatalf("fill subscription = %q", got)
	}
	delivered := make(chan struct{})
	go func() { s.onFill(ctx, ws.Event{TR: ws.TRExecutionVTS}); close(delivered) }()
	select {
	case got := <-out:
		if got.TR != ws.TRExecutionVTS {
			t.Fatalf("delivered TR = %s", got.TR)
		}
	case <-ctx.Done():
		t.Fatal("fill was not delivered")
	}
	stop()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("fill subscription stop error = %v", err)
	}
	<-delivered
	if got := <-wire.unsubscribed; got != ws.TRExecutionVTS+":synthetic" {
		t.Fatalf("fill unsubscribe = %q", got)
	}
	s.onQuote(ws.Event{})
	s.onFutures(ws.Event{})
	if quotes != 1 || futures != 1 || ctx.Err() != nil {
		t.Fatalf("closing fills stopped shared socket or unrelated callbacks")
	}
}

func TestServeTossQuotesRejectsRemotePlaintextRedis(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	err := runTossQuoteFeed(context.Background(), []byte(`
[quotes]
enabled = true
[redis]
url = "redis://fixture:fixture@example.invalid:6379"
`), logger, func() { t.Fatal("unsafe module became ready") })
	if want := validateRedisURL("redis://fixture:fixture@example.invalid:6379"); err == nil || err.Error() != want.Error() {
		t.Fatalf("Toss quote startup returned %v, want %v", err, want)
	}
}

func TestSupervisorStopsKISTerminalErrors(t *testing.T) {
	for _, failure := range []error{ws.ErrSessionOccupied, reader.ErrApprovalConfig, reader.ErrCacheOnlyApprovalUnavailable} {
		t.Run(failure.Error(), func(t *testing.T) {
			logger := slog.New(slog.NewTextHandler(io.Discard, nil))
			var attempts atomic.Int32
			slot := &moduleSlot{name: "kis_session", Module: &serviceModule{name: "kis_session", start: func(context.Context, func()) error {
				attempts.Add(1)
				return failure
			}}}
			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()
			s := newSupervisor([]*moduleSlot{slot}, logger)
			s.retryMin, s.retryMax = time.Millisecond, 2*time.Millisecond
			s.run(ctx)
			if got := slot.snapshot(); got != (moduleStatus{State: "failed"}) || attempts.Load() != 1 {
				t.Fatalf("state=%+v attempts=%d", got, attempts.Load())
			}
		})
	}
}

func TestSupervisorDoesNotRestartTossWSForbidden(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	var attempts atomic.Int32
	slot := &moduleSlot{name: "toss_ws", Module: &serviceModule{name: "toss_ws", start: func(context.Context, func()) error {
		attempts.Add(1)
		return errors.Join(errModuleStopped, errors.Join(tossws.ErrForbidden, tossws.ErrRecord))
	}}}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	s := newSupervisor([]*moduleSlot{slot}, logger)
	s.retryMin, s.retryMax = time.Millisecond, 2*time.Millisecond
	s.run(ctx)
	if got := slot.snapshot(); got != (moduleStatus{State: "failed"}) || attempts.Load() != 1 {
		t.Fatalf("state=%+v attempts=%d", got, attempts.Load())
	}
}

func TestKISRemovalKeepsSharedSocketForAbsentOrBookRegistration(t *testing.T) {
	for _, tc := range []struct {
		tr  string
		err error
	}{
		{ws.TRExecutionVTS, &ws.SubscribeError{}},
		{ws.TRQuoteBook, context.DeadlineExceeded},
		{ws.TRExecutionVTS, io.ErrClosedPipe},
	} {
		ctx, cancel := context.WithCancel(context.Background())
		session := &kisSession{Session: fakeKISSession{unsubscribeErr: tc.err}, ctx: ctx, cancel: cancel}
		session.remove(tc.tr, "fixture")
		err := ctx.Err()
		cancel()
		if err != nil {
			t.Errorf("removal of %s after %v canceled shared socket", tc.tr, tc.err)
		}
	}
}

func TestKISSessionSharesOneWireRegistrationAcrossLanes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	wire := fakeKISSession{subscribed: make(chan string, 4), unsubscribed: make(chan string, 4)}
	s := &kisSession{Session: wire, ctx: ctx, cancel: cancel}
	tr, key := "H0STASP0", "005930"

	// Two lanes hold the same registration: one wire subscribe only.
	if err := s.Subscribe(ctx, tr, key); err != nil {
		t.Fatal(err)
	}
	if err := s.Subscribe(ctx, tr, key); err != nil {
		t.Fatal(err)
	}
	if err := s.Unsubscribe(ctx, tr, key); err != nil {
		t.Fatal(err)
	}
	if n := len(wire.subscribed) + len(wire.unsubscribed); n != 1 {
		t.Fatalf("shared unsubscribe reached the wire: %d calls", n)
	}
	if err := s.Unsubscribe(ctx, tr, key); err != nil {
		t.Fatal(err)
	}
	if len(wire.subscribed) != 1 || len(wire.unsubscribed) != 1 {
		t.Fatalf("wire calls = %d sub %d unsub, want 1/1", len(wire.subscribed), len(wire.unsubscribed))
	}
}

func TestKISSessionFailedUnsubscribeReleasesRef(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	wire := fakeKISSession{subscribed: make(chan string, 4), unsubscribed: make(chan string, 4),
		unsubscribeErr: errors.New("unsubscribe refused")}
	s := &kisSession{Session: wire, ctx: ctx, cancel: cancel}
	tr, key := "H0STASP0", "005930"
	if err := s.Subscribe(ctx, tr, key); err != nil {
		t.Fatal(err)
	}
	if err := s.Unsubscribe(ctx, tr, key); err == nil {
		t.Fatal("expected the wire failure to surface")
	}
	// go-kis already dropped the restore entry, so the reference went with
	// it: the next Subscribe must reach the wire instead of trusting the
	// stale count.
	if err := s.Subscribe(ctx, tr, key); err != nil {
		t.Fatal(err)
	}
	if n := len(wire.subscribed); n != 2 {
		t.Fatalf("wire subscribes = %d, want 2", n)
	}
}

func TestKISSessionUnsubscribeUnheldLeavesHeldFeed(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	wire := fakeKISSession{subscribed: make(chan string, 4), unsubscribed: make(chan string, 4)}
	s := &kisSession{Session: wire, ctx: ctx, cancel: cancel}
	tr, key := "H0STASP0", "005930"
	if err := s.Subscribe(ctx, tr, key); err != nil {
		t.Fatal(err)
	}
	// A rollback for a pair another lane holds must not reach the wire.
	if err := s.UnsubscribeUnheld(ctx, tr, key); err != nil {
		t.Fatal(err)
	}
	if n := len(wire.unsubscribed); n != 0 {
		t.Fatalf("rollback removed a held feed: %d wire unsubscribes", n)
	}
	if err := s.Unsubscribe(ctx, tr, key); err != nil {
		t.Fatal(err)
	}
	// Nothing holds the pair now: a rollback reaches the wire.
	if err := s.UnsubscribeUnheld(ctx, tr, key); err != nil {
		t.Fatal(err)
	}
	if n := len(wire.unsubscribed); n != 2 {
		t.Fatalf("wire unsubscribes = %d, want 2", n)
	}
}

func TestKISQuotesRunBesideADeadRecorderBudget(t *testing.T) {
	t.Setenv("SERVE_TEST_APP_KEY", "fixture-key")
	t.Setenv("SERVE_TEST_APP_SECRET", "fixture-secret")
	t.Setenv("SERVE_TEST_QUOTE_TOKEN", "fixture-token")
	contents := []byte(`
[kis]
endpoint = "live"
app_key_env = "SERVE_TEST_APP_KEY"
app_secret_env = "SERVE_TEST_APP_SECRET"
[redis]
url = "redis://127.0.0.1:1"
[kis_quotes]
enabled = true
symbols = ["005930"]
access_token_env = "SERVE_TEST_QUOTE_TOKEN"
[kis_book_tape]
enabled = true
registration_limit = 40
targets_file = "/nonexistent/kis-tape-targets.json"
directory = "/tmp"
`)
	budget := sharedSessionBudget(contents, true, false, false, "live")
	if budget == nil || budget.slotsOrNil() != nil {
		t.Fatal("fixture should build a dead recorder budget")
	}
	h := newKISHub()
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	wire := fakeKISSession{subscribed: make(chan string, 1), unsubscribed: make(chan string, 1)}
	h.publish(&kisSession{Session: wire, ctx: ctx, cancel: cancel})
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	done := make(chan error, 1)
	go func() { done <- runKISQuotes(ctx, contents, h, logger, false, budget, func() {}) }()
	select {
	case err := <-done:
		if errors.Is(err, reader.ErrApprovalConfig) {
			t.Fatalf("a dead recorder budget must not kill the quote lane: %v", err)
		}
	case <-ctx.Done():
	}
}

func TestKISOccupiedSubscribeCancelsGenerationAndKeepsReason(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := &kisSession{Session: fakeKISSession{subscribeErr: ws.ErrSessionOccupied}, ctx: ctx, cancel: cancel}
	err := s.add(context.Background(), ws.TRExecutionVTS, "fixture")
	if !errors.Is(err, ws.ErrSessionOccupied) || !s.occupied.Load() || ctx.Err() == nil {
		t.Fatalf("occupied subscription: err=%v recorded=%v context=%v", err, s.occupied.Load(), ctx.Err())
	}
}

func TestKISBooksAttachWhenPromotedQuotesAreInvalid(t *testing.T) {
	t.Setenv("SERVE_TEST_APP_KEY", "fixture-key")
	t.Setenv("SERVE_TEST_APP_SECRET", "fixture-secret")
	t.Setenv("SERVE_TEST_BOOK_TOKEN", "")
	contents := []byte(`
[kis]
endpoint = "live"
app_key_env = "SERVE_TEST_APP_KEY"
app_secret_env = "SERVE_TEST_APP_SECRET"
[redis]
url = "redis://127.0.0.1:1"
[kis_quotes]
enabled = true
[books]
enabled = true
symbol = "005930"
access_token_env = "SERVE_TEST_BOOK_TOKEN"
`)
	if resolveKisQuoteSettings(contents).err == nil {
		t.Fatal("fixture should reject promoted quotes")
	}
	h := newKISHub()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	wire := fakeKISSession{subscribed: make(chan string, 1), unsubscribed: make(chan string, 1)}
	h.publish(&kisSession{Session: wire, ctx: ctx, cancel: cancel})
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	done := make(chan error, 1)
	var ready atomic.Bool
	go func() { done <- runKISQuotes(ctx, contents, h, logger, false, nil, func() { ready.Store(true) }) }()
	select {
	case got := <-wire.subscribed:
		if got != ws.TRQuoteBook+":005930" {
			t.Errorf("book subscription = %q", got)
		}
	case err := <-done:
		t.Fatalf("fixed books stopped with invalid promoted quotes: %v", err)
	case <-ctx.Done():
		t.Error("fixed books did not attach")
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) || ready.Load() {
		t.Fatalf("result = %v, combined quote module ready = %v", err, ready.Load())
	}
}

func TestServeKISFailureAlerts(t *testing.T) {
	ctx := context.Background()
	fake := &failingAlerter{}
	for _, failure := range []error{reader.ErrApprovalConfig, errors.New("fixture transient"), ws.ErrSessionOccupied, errSharedKISStopped} {
		run := alertKISFailures("kis_session", func(context.Context, func()) error { return failure }, fake)
		if err := run(ctx, func() {}); !errors.Is(err, failure) {
			t.Fatalf("alert wrapper lost original failure: %v", err)
		}
	}
	for _, name := range []string{"kis_quotes", "kis_futures", "kis_fills"} {
		for _, failure := range []error{reader.ErrApprovalConfig, errors.New("fixture transient"), errSharedKISStopped} {
			run := alertKISFailures(name, func(context.Context, func()) error { return failure }, fake)
			if err := run(ctx, func() {}); !errors.Is(err, failure) {
				t.Fatalf("%s alert wrapper lost original failure: %v", name, err)
			}
		}
	}
	if want := []string{"configuration", "transient", "session-occupied",
		"kis_quotes-configuration", "kis_quotes-transient", "kis_futures-configuration", "kis_futures-transient",
		"configuration", "transient"}; !reflect.DeepEqual(fake.classes, want) {
		t.Fatalf("alerts = %v, want %v", fake.classes, want)
	}
}

func TestKISAuxiliaryInvalidSettingsArePermanent(t *testing.T) {
	hub := newKISHub()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	for _, tc := range []struct {
		name string
		run  func() error
	}{
		{"quotes", func() error {
			return runKISQuotes(ctx, []byte("[kis_quotes]\nenabled = true\n"), hub, logger, false, nil, func() {})
		}},
		{"futures", func() error {
			return runKISFutures(ctx, []byte("[kis_futures]\nenabled = true\n"), hub, logger, false, nil, func() {})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.run(); reader.ProcessExitCode(err) != reader.ExitCodeConfiguration {
				t.Fatalf("invalid settings should stop the module, got %v", err)
			}
		})
	}
}

func TestKISAuxiliarySharedGenerationExitRetriesWithoutAlert(t *testing.T) {
	ctx := context.Background()
	hub := newKISHub()
	session := &kisSession{ctx: ctx, finished: make(chan struct{})}
	hub.publish(session)
	hub.finish(session, errors.New("fixture transport failure"))
	for _, name := range []string{"kis_quotes", "kis_futures"} {
		fake := &failingAlerter{}
		run := alertKISFailures(name, func(ctx context.Context, _ func()) error {
			return session.wait(ctx)
		}, fake)
		err := run(ctx, func() {})
		if !errors.Is(err, reader.ErrEventsClosed) || errors.Is(err, errModuleStopped) {
			t.Fatalf("%s shared-generation exit must remain retryable: %v", name, err)
		}
		if len(fake.classes) != 0 {
			t.Errorf("%s emitted alerts for a shared-generation exit: %v", name, fake.classes)
		}
	}
}
