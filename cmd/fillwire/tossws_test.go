package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/mgh3326/fillwire/internal/quote"
	"github.com/mgh3326/fillwire/internal/tokenfetch"
	"github.com/mgh3326/fillwire/internal/tossws"
)

func TestTossWSConfigExplicitOptIn(t *testing.T) {
	for _, config := range []string{"", "[toss_ws]\nenabled = false"} {
		settings, err := resolveTossWSSettings([]byte(config), gatewaydSettings{})
		if err != nil || settings.Enabled {
			t.Fatalf("reader must default off, enabled = %v, error = %v", settings.Enabled, err)
		}
	}
	const on = "[toss_ws]\nenabled = true\naccount_seq = '3'\ndirectory = 'test-output'"
	const fakeCredential = "fake-gatewayd-test-credential"
	t.Setenv("FILLWIRE_TEST_TOSS_GATEWAYD", fakeCredential)
	symbolsFile := filepath.Join(t.TempDir(), "symbols.txt")
	if err := os.WriteFile(symbolsFile, []byte("kr 005930\nus AAPL\n"), 0600); err != nil {
		t.Fatal(err)
	}
	gateway := gatewaydSettings{URL: "http://127.0.0.1:8080", TokenEnv: "FILLWIRE_TEST_TOSS_GATEWAYD", TokenHeader: "Authorization"}
	withSymbols := on + "\nsymbols_file = '" + symbolsFile + "'"
	settings, err := resolveTossWSSettings([]byte(withSymbols), gateway)
	if err != nil || !settings.Enabled || settings.AccountSeq != "3" || settings.Directory != "test-output" || settings.credential != fakeCredential || len(settings.symbols) != 2 {
		t.Fatal("opt-in did not resolve the expected account, directory and gatewayd settings")
	}
	bookConfig := on + "\nbook_finished_orders = true"
	bookSettings, err := resolveTossWSSettings([]byte(bookConfig), gateway)
	if err != nil || !bookSettings.BookFinishedOrders || bookSettings.RefreshHoldings {
		t.Fatalf("independent booking option resolved as %+v, err = %v", bookSettings.tossWSFileConfig, err)
	}
	if _, err := resolveTossWSSettings([]byte(on+"\nunknown_key = true"), gateway); err == nil {
		t.Fatal("unknown toss_ws key was accepted")
	}
	for _, config := range []string{strings.Replace(on, "'3'", "'3/4'", 1), on + "\nendpoint = 'wss://elsewhere.invalid'", on + "\nsymbols_file = '/missing/symbols'"} {
		if _, err := resolveTossWSSettings([]byte(config), gateway); err == nil {
			t.Fatal("invalid configuration accepted")
		}
	}
	tooManySymbols := filepath.Join(t.TempDir(), "too-many-symbols.txt")
	var contents strings.Builder
	for index := 0; index < 50; index++ {
		fmt.Fprintf(&contents, "kr %06d\n", index+1)
	}
	if err := os.WriteFile(tooManySymbols, []byte(contents.String()), 0600); err != nil {
		t.Fatal(err)
	}
	tooMany := on + "\nsymbols_file = '" + tooManySymbols + "'"
	if _, err := resolveTossWSSettings([]byte(tooMany), gateway); err == nil {
		t.Fatal("configuration with 101 trade/orderbook subscriptions was accepted")
	}
	gateway.URL = "http://gateway.invalid"
	if _, err := resolveTossWSSettings([]byte(on), gateway); err == nil {
		t.Fatal("untrusted credential transport accepted")
	}
}

func TestTossWSModuleStop(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		stop bool
	}{
		{"record-only", tossws.ErrRecord, false},
		{"forbidden", tossws.ErrForbidden, true},
		{"account-not-found", tossws.ErrAccountNotFound, true},
		{"rejected", tossws.ErrRejected, true},
		{"ack", tossws.ErrAck, true},
		{"auth-revoked-stop", tossws.ErrAuthRevokedStop, true},
		{"auth-handshake-cause-stop", tossAuthStopError(t, "handshake", false), true},
		{"auth-revoked-frame-cause-stop", tossAuthStopError(t, "frame", false), true},
		{"auth-handshake-cause-stop-with-record", tossAuthStopError(t, "handshake", true), true},
		{"auth-revoked-frame-cause-stop-with-record", tossAuthStopError(t, "frame", true), true},
		{"forbidden-with-record", errors.Join(tossws.ErrForbidden, tossws.ErrRecord), true},
		{"account-not-found-with-record", errors.Join(tossws.ErrAccountNotFound, tossws.ErrRecord), true},
		{"rejected-with-record", errors.Join(tossws.ErrRejected, tossws.ErrRecord), true},
		{"ack-with-record", errors.Join(tossws.ErrAck, tossws.ErrRecord), true},
		{"auth-stop-with-record", errors.Join(tossws.ErrAuthRevokedStop, tossws.ErrRecord), true},
		{"generic", errors.New("dial failed"), true},
		{"generic-with-record", errors.Join(errors.New("dial failed"), tossws.ErrRecord), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tossWSModuleStop(tc.err); got != tc.stop {
				t.Fatalf("tossWSModuleStop(%v) = %v, want %v", tc.err, got, tc.stop)
			}
		})
	}
}

type tossRecoveryTokens struct{}

func (tossRecoveryTokens) Current(context.Context) (tokenfetch.Token, bool, error) {
	return tokenfetch.NewToken("toss-module-stop-first", time.Now().Add(time.Hour), "test"), false, nil
}

func (tossRecoveryTokens) Refresh(context.Context) (tokenfetch.Token, error) {
	return tokenfetch.NewToken("toss-module-stop-second", time.Now().Add(time.Hour), "test"), nil
}

func (tossRecoveryTokens) Reissue(context.Context, string) (tokenfetch.Token, error) {
	return tokenfetch.Token{}, errors.New("unexpected token replacement")
}

type tossImmediateClock struct{}

func (tossImmediateClock) Now() time.Time { return time.Now() }
func (tossImmediateClock) After(time.Duration) <-chan time.Time {
	ready := make(chan time.Time)
	close(ready)
	return ready
}

// tossAuthStopError returns the stop error from Reader.Run for one of the two
// second-rejection causes, with or without a failed stop record append.
func tossAuthStopError(t *testing.T, cause string, appendFails bool) error {
	t.Helper()
	var dials int
	reader, err := tossws.New(tossws.Config{
		AccountSeq: "3", Tokens: tossRecoveryTokens{},
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Clock:  tossImmediateClock{},
		Append: func(r tossws.Record) error {
			if appendFails && r.Kind == "auth_revoked_stop" {
				return errors.New("append failed")
			}
			return nil
		},
		Dial: func(context.Context, string, http.Header) (tossws.Socket, int, error) {
			dials++
			if dials > 2 {
				t.Fatalf("unexpected dial %d", dials)
			}
			if dials == 1 || cause == "handshake" {
				return nil, http.StatusUnauthorized, errors.New("rejected")
			}
			var id string
			firstRead := true
			return tossTestSocket{
				write: func(raw []byte) error {
					if string(raw) != "PING" {
						id = tossTestDeclarationID(t, raw)
					}
					return nil
				},
				read: func(context.Context) ([]byte, error) {
					if firstRead {
						firstRead = false
						return fmt.Appendf(nil, `{"type":"subscriptions","id":%q,"subscribed":["personal:order:3"],"rejected":[]}`, id), nil
					}
					return []byte(`{"type":"error","error":{"code":"auth-revoked","message":"rejected"}}`), nil
				},
			}, http.StatusSwitchingProtocols, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return reader.Run(ctx)
}

type tossTestTokens struct{}

func (tossTestTokens) Current(context.Context) (tokenfetch.Token, bool, error) {
	return tokenfetch.NewToken("test-token", time.Now().Add(time.Hour), "test"), false, nil
}

func (tossTestTokens) Refresh(context.Context) (tokenfetch.Token, error) {
	return tokenfetch.Token{}, errors.New("unexpected token refresh")
}

func (tossTestTokens) Reissue(context.Context, string) (tokenfetch.Token, error) {
	return tokenfetch.Token{}, errors.New("unexpected token replacement")
}

type tossTestSocket struct {
	write func([]byte) error
	read  func(context.Context) ([]byte, error)
}

func (s tossTestSocket) Read(ctx context.Context) (websocket.MessageType, []byte, error) {
	data, err := s.read(ctx)
	return websocket.MessageText, data, err
}

func (s tossTestSocket) Write(_ context.Context, _ websocket.MessageType, data []byte) error {
	return s.write(data)
}

func (tossTestSocket) CloseNow() error { return nil }

// tossTestDeclarationID returns the request id of a subscription declaration.
func tossTestDeclarationID(t *testing.T, raw []byte) string {
	t.Helper()
	var items []json.RawMessage
	if err := json.Unmarshal(raw, &items); err != nil || len(items) == 0 {
		t.Fatalf("declaration %q is not a JSON array", raw)
	}
	var head struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(items[0], &head); err != nil {
		t.Fatal(err)
	}
	return head.ID
}

// TestTossWSDegradedHealthSurvivesSupervisorRestart drives the supervisor's
// toss_ws module through runTossWS: a failed quote write restarts the Reader,
// and the new Reader must stay degraded until one of its own quote writes
// succeeds.
func TestTossWSDegradedHealthSurvivesSupervisorRestart(t *testing.T) {
	trade, err := os.ReadFile("../../internal/tossws/testdata/doc-trade-us-asyncapi-example.json")
	if err != nil {
		t.Fatal(err)
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	settings := tossWSSettings{
		tossWSFileConfig: tossWSFileConfig{Enabled: true, AccountSeq: "3", Directory: t.TempDir()},
		symbols:          []quote.Symbol{{Market: quote.MarketUS, Code: "AAPL"}},
	}
	quoteHealth := tossws.NewQuoteHealth()
	var failQuotes atomic.Bool
	failQuotes.Store(true)
	var dials atomic.Int32
	sessions := make(chan chan []byte, 2)
	acked := make(chan int32, 2)
	module := &streamModule{name: "toss_ws", start: func(ctx context.Context, observe func(func() bool)) error {
		return runTossWS(ctx, settings, logger, observe, tossWSDeps{
			quote:  quoteHealth,
			tokens: tossTestTokens{},
			appendQuote: func(tossws.Record) error {
				if failQuotes.Load() {
					return errors.New("disk full")
				}
				return nil
			},
			dial: func(context.Context, string, http.Header) (tossws.Socket, int, error) {
				session := dials.Add(1)
				frames := make(chan []byte, 4)
				sessions <- frames
				return tossTestSocket{
					write: func(raw []byte) error {
						if bytes.Equal(raw, []byte("PING")) {
							return nil
						}
						frames <- fmt.Appendf(nil, `{"type":"subscriptions","id":%q,"subscribed":["personal:order:3","trade:us:AAPL","orderbook:us:AAPL"],"rejected":[]}`, tossTestDeclarationID(t, raw))
						if session == 1 {
							frames <- trade
						}
						acked <- session
						return nil
					},
					read: func(ctx context.Context) ([]byte, error) {
						select {
						case frame := <-frames:
							return frame, nil
						case <-ctx.Done():
							return nil, ctx.Err()
						}
					},
				}, 0, nil
			},
		})
	}}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	slot := &moduleSlot{name: "toss_ws", Module: module}
	sup := newSupervisor([]*moduleSlot{slot}, logger)
	sup.retryMin, sup.retryMax = time.Millisecond, 10*time.Millisecond
	supDone := make(chan struct{})
	go func() {
		sup.run(ctx)
		close(supDone)
	}()

	// Session 1's trade frame fails the quote write, which ends the Reader
	// attempt; the supervisor then starts session 2.
	<-sessions
	secondFrames := <-sessions
	deadline := time.After(5 * time.Second)
	for session := int32(0); session != 2; {
		select {
		case session = <-acked:
		case <-deadline:
			t.Fatal("restarted Reader did not acknowledge its subscription")
		}
	}
	if slot.snapshot().Restarts == 0 {
		t.Fatal("supervisor did not restart toss_ws after the quote write failure")
	}
	if !quoteHealth.Degraded() {
		t.Fatal("quote write failure did not mark the shared quote health degraded")
	}
	// The new session is acknowledged and alive; it must not report healthy
	// while its quote writes have not succeeded.
	for end := time.Now().Add(100 * time.Millisecond); time.Now().Before(end); {
		if module.Health() {
			t.Fatal("restarted Reader reported healthy before any quote write succeeded")
		}
		time.Sleep(time.Millisecond)
	}

	failQuotes.Store(false)
	secondFrames <- trade
	recovered := time.Now().Add(5 * time.Second)
	for !module.Health() && time.Now().Before(recovered) {
		time.Sleep(time.Millisecond)
	}
	if !module.Health() {
		t.Fatal("restarted Reader did not recover after a quote write succeeded")
	}
	if quoteHealth.Degraded() {
		t.Fatal("successful quote write left the shared quote health degraded")
	}

	cancel()
	select {
	case <-supDone:
	case <-time.After(5 * time.Second):
		t.Fatal("supervisor did not stop after cancellation")
	}
}

func TestTossOrderBookingRunsAfterAppendWithoutBlockingReader(t *testing.T) {
	fixture, err := os.ReadFile("../../internal/tossws/testdata/doc-order.json")
	if err != nil {
		t.Fatal(err)
	}
	client := &fakeOrderDoneClient{entered: make(chan string, 2), block: make(chan struct{})}
	sender := newTossOrderDoneSender(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	frames := make(chan []byte, 8)
	ready := make(chan struct{})
	appended := make(chan tossws.Record, 2)
	ctx, cancel := context.WithCancel(context.Background())
	readerDone := make(chan error, 1)
	settings := tossWSSettings{tossWSFileConfig: tossWSFileConfig{Enabled: true, BookFinishedOrders: true, AccountSeq: "3", Directory: t.TempDir()}}
	go func() {
		readerDone <- runTossWS(ctx, settings, slog.New(slog.NewTextHandler(io.Discard, nil)), nil, tossWSDeps{
			orderDone: sender, tokens: tossTestTokens{},
			appendOrder: func(record tossws.Record) error { appended <- record; return nil },
			dial: func(context.Context, string, http.Header) (tossws.Socket, int, error) {
				return tossTestSocket{
					write: func(raw []byte) error {
						if !bytes.Equal(raw, []byte("PING")) {
							frames <- fmt.Appendf(nil, `{"type":"subscriptions","id":%q,"subscribed":["personal:order:3"],"rejected":[]}`, tossTestDeclarationID(t, raw))
							close(ready)
						}
						return nil
					},
					read: func(readCtx context.Context) ([]byte, error) {
						select {
						case frame := <-frames:
							return frame, nil
						case <-readCtx.Done():
							return nil, readCtx.Err()
						}
					},
				}, 0, nil
			},
		})
	}()
	select {
	case <-ready:
	case <-time.After(time.Second):
		t.Fatal("order subscription was not acknowledged")
	}
	frames <- fixture
	select {
	case <-client.entered:
	case <-time.After(time.Second):
		t.Fatal("first finished order did not start its request")
	}
	select {
	case <-appended:
	case <-time.After(time.Second):
		t.Fatal("first order was not appended")
	}
	frames <- fixture
	select {
	case <-appended:
	case <-time.After(time.Second):
		t.Fatal("reader did not append while earlier request was blocked")
	}
	if got := len(client.calls()); got != 1 {
		t.Fatalf("repeated active order requests = %d, want 1", got)
	}
	close(client.block)
	cancel()
	<-readerDone
	drainDone(t, sender)
}

func TestTossOrderBookingAppendFailureSendsNothing(t *testing.T) {
	fixture, err := os.ReadFile("../../internal/tossws/testdata/doc-order.json")
	if err != nil {
		t.Fatal(err)
	}
	client := &fakeOrderDoneClient{}
	sender := newTossOrderDoneSender(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	frames := make(chan []byte, 4)
	ready := make(chan struct{})
	appended := make(chan struct{}, 1)
	ctx, cancel := context.WithCancel(context.Background())
	readerDone := make(chan error, 1)
	settings := tossWSSettings{tossWSFileConfig: tossWSFileConfig{Enabled: true, BookFinishedOrders: true, AccountSeq: "3", Directory: t.TempDir()}}
	go func() {
		readerDone <- runTossWS(ctx, settings, slog.New(slog.NewTextHandler(io.Discard, nil)), nil, tossWSDeps{
			orderDone: sender, tokens: tossTestTokens{}, appendOrder: func(tossws.Record) error { appended <- struct{}{}; return errors.New("disk fixture") },
			dial: func(context.Context, string, http.Header) (tossws.Socket, int, error) {
				return tossTestSocket{write: func(raw []byte) error {
					if !bytes.Equal(raw, []byte("PING")) {
						frames <- fmt.Appendf(nil, `{"type":"subscriptions","id":%q,"subscribed":["personal:order:3"],"rejected":[]}`, tossTestDeclarationID(t, raw))
						close(ready)
					}
					return nil
				}, read: func(readCtx context.Context) ([]byte, error) {
					select {
					case frame := <-frames:
						return frame, nil
					case <-readCtx.Done():
						return nil, readCtx.Err()
					}
				}}, 0, nil
			},
		})
	}()
	select {
	case <-ready:
	case <-time.After(time.Second):
		t.Fatal("order subscription was not acknowledged")
	}
	frames <- fixture
	select {
	case <-appended:
	case <-time.After(time.Second):
		cancel()
		t.Fatal("failed order append was not attempted")
	}
	cancel()
	<-readerDone
	drainDone(t, sender)
	if got := len(client.calls()); got != 0 {
		t.Fatalf("append failure sent %d order-done requests", got)
	}
}
