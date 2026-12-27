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
		"binance-bars", "kr-auction-compare", "kr-disclosures", "toss-flows", "toss-ws-compare",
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
	defaults, address, _, err := serveModules(nil, logger)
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
	want := []string{"alpaca", "binance_demo", "binance_fills", "gatewayd", "holdings_refresh", "kis_book_tape", "kis_fills", "kis_futures", "kis_quotes", "quotes", "toss_ws", "upbit", "upbit_fills"}
	if !reflect.DeepEqual(sections, want) {
		t.Fatalf("serve registered %v, want %v", sections, want)
	}
	for _, section := range []string{"alpaca", "binance_demo", "binance_fills", "upbit_fills", "gatewayd", "holdings_refresh", "kis_book_tape", "kis_fills", "kis_futures", "kis_quotes", "books", "quotes", "toss_ws", "upbit", "execmock", "execsim", "execupbit", "kis-mock-edge"} {
		t.Run(section, func(t *testing.T) {
			slots, _, _, err := serveModules([]byte("["+section+"]\nenabled = true"), logger)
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
			case "binance_fills":
				expected = []string{"binance-fills"}
			case "alpaca", "binance_demo", "upbit_fills", "gatewayd", "holdings_refresh", "quotes", "toss_ws", "upbit":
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

func TestServeReportsInvalidOrderRefreshSeparately(t *testing.T) {
	cfg := []byte("[binance_fills]\nenabled = true\nrefresh_holdings = true\ndirectory = 'fixture'\n")
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	slots, _, _, err := serveModules(cfg, logger)
	if err != nil {
		t.Fatal(err)
	}
	sup := newSupervisor(slots, logger)
	var refreshSlot *moduleSlot
	for _, slot := range slots {
		switch slot.name {
		case "binance_fills":
			// Model an already connected recorder without opening a broker socket.
			connected := func() bool { return true }
			slot.Module.(*streamModule).health.Store(&connected)
		case "order_refresh":
			refreshSlot = slot
		}
	}
	if refreshSlot == nil {
		t.Fatal("explicit order refresh has no independent health status")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	sup.watch(ctx, refreshSlot)
	w := httptest.NewRecorder()
	sup.health(w, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	var result struct {
		Modules map[string]moduleStatus `json:"modules"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if w.Code != http.StatusServiceUnavailable || result.Modules["order_refresh"].State != "failed" ||
		result.Modules["binance_fills"].State != "running" {
		t.Fatalf("refresh configuration failure was hidden or stopped recorder health: HTTP %d %s", w.Code, w.Body)
	}
}

func TestServeReportsMissingTossOrderBookingInOrderRefresh(t *testing.T) {
	cfg := []byte("[toss_ws]\nenabled = true\nbook_finished_orders = true\ndirectory = 'fixture'\naccount_seq = '3'\n")
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	slots, _, _, err := serveModules(cfg, logger)
	if err != nil {
		t.Fatal(err)
	}
	sup := newSupervisor(slots, logger)
	var orderRefresh *moduleSlot
	for _, slot := range slots {
		if slot.name == "toss_ws" {
			connected := func() bool { return true }
			slot.Module.(*streamModule).health.Store(&connected)
		}
		if slot.name == "order_refresh" {
			orderRefresh = slot
		}
	}
	if orderRefresh == nil {
		t.Fatal("booking setup has no independent order_refresh health status")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	sup.watch(ctx, orderRefresh)
	w := httptest.NewRecorder()
	sup.health(w, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	var result struct {
		Modules map[string]moduleStatus `json:"modules"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if w.Code != http.StatusServiceUnavailable || result.Modules["order_refresh"].State != "failed" || result.Modules["toss_ws"].State != "running" {
		t.Fatalf("booking setup failure was hidden or stopped recorder health: HTTP %d %s", w.Code, w.Body)
	}
}
