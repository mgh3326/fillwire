package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/sink"
	"github.com/mgh3326/fillwire/internal/testutil"
	"github.com/mgh3326/fillwire/internal/tossws"
)

func TestServeDrainsPendingRefreshAfterModulesStop(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	requests := make(chan sink.HoldingsRefresh, 8)
	at := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var signal sink.HoldingsRefresh
		if err := json.NewDecoder(r.Body).Decode(&signal); err != nil {
			t.Error(err)
		}
		requests <- signal
		w.WriteHeader(http.StatusNoContent)
	}))
	defer at.Close()
	t.Setenv("SERVE_TEST_INGEST_TOKEN", "fixture-token")
	get, drain := serveHoldingsRefresh(fmt.Appendf(nil, "[ingest]\nurl = %s\ntoken_env = 'SERVE_TEST_INGEST_TOKEN'\n",
		strconv.Quote(at.URL+"/ingest")), logger)
	refresh, err := get()
	if err != nil {
		t.Fatal(err)
	}

	fixture, err := os.ReadFile("../../internal/tossws/testdata/doc-order.json")
	if err != nil {
		t.Fatal(err)
	}
	const originalID = "bAGzNvMOOTa5Uy0xVzYNbxDJ3Qpobwau4jDF3hyZZGWbpHm7wha8CFZc7aXVOWAl"
	frames := make(chan []byte, 8)
	reads := make(chan struct{}, 8)
	orderLane := &serviceModule{name: "toss_ws", start: func(ctx context.Context, ready func()) error {
		ready()
		settings := tossWSSettings{tossWSFileConfig: tossWSFileConfig{
			Enabled: true, RefreshHoldings: true, AccountSeq: "3", Directory: t.TempDir(),
		}}
		return runTossWS(ctx, settings, logger, nil, tossWSDeps{
			refresh: refresh,
			tokens:  tossTestTokens{},
			dial: func(context.Context, string, http.Header) (tossws.Socket, int, error) {
				return tossTestSocket{
					write: func(raw []byte) error {
						if !bytes.Equal(raw, []byte("PING")) {
							frames <- fmt.Appendf(nil, `{"type":"subscriptions","id":%q,"subscribed":["personal:order:3"],"rejected":[]}`, tossTestDeclarationID(t, raw))
						}
						return nil
					},
					read: func(ctx context.Context) ([]byte, error) {
						reads <- struct{}{}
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
	var slowStopped atomic.Bool
	slowLane := &serviceModule{name: "slow", start: func(ctx context.Context, ready func()) error {
		ready()
		<-ctx.Done()
		time.Sleep(100 * time.Millisecond)
		slowStopped.Store(true)
		return ctx.Err()
	}}
	sup := newSupervisor([]*moduleSlot{{name: "slow", Module: slowLane}, {name: "toss_ws", Module: orderLane}}, logger)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var drained atomic.Int32
	done := make(chan error, 1)
	go func() {
		done <- serve(ctx, listener, sup, func() {
			drained.Add(1)
			if !slowStopped.Load() {
				t.Error("drain started before the slow module stopped")
			}
			for _, slot := range sup.slots {
				if got := slot.snapshot().State; got != "stopped" {
					t.Errorf("drain started with %s %s", slot.name, got)
				}
			}
			drain()
		})
	}()

	nextRead := func() {
		t.Helper()
		select {
		case <-reads:
		case <-time.After(3 * time.Second):
			t.Fatal("reader stopped reading")
		}
	}
	nextRead() // Subscription acknowledgement.
	start := time.Now()
	for i := range 2 {
		frames <- bytes.Replace(fixture, []byte(originalID), fmt.Appendf(nil, "order-%d", i), 1)
	}
	if got := testutil.ReceiveHolding(t, requests); got.EventRef != "order-0:FILL" {
		t.Fatalf("leading signal: %+v", got)
	}
	nextRead() // First order frame.
	nextRead() // Second order frame.
	// The read after both frames means the second order is recorded and pending.
	nextRead()
	if len(requests) != 0 {
		t.Fatal("second signal was not held for its window")
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("serve did not return")
	}
	if took := time.Since(start); took >= 2*time.Second {
		t.Fatalf("serve returned after %v, when the window timer could have sent the signal", took)
	}
	select {
	case got := <-requests:
		if got.EventRef != "order-1:FILL" {
			t.Fatalf("pending signal: %+v", got)
		}
	default:
		t.Fatal("serve returned before the pending signal was sent")
	}
	if drained.Load() != 1 {
		t.Fatalf("drained %d times", drained.Load())
	}
}

func TestServeDrainNeedsNoRefreshSetup(t *testing.T) {
	// Recorder-only configurations have no ingest section or token.
	_, drain := serveHoldingsRefresh([]byte("[upbit]\nenabled = true\n"), slog.New(slog.NewTextHandler(failOnLog{t}, nil)))
	drain()
}

type failOnLog struct{ t *testing.T }

func (w failOnLog) Write(p []byte) (int, error) {
	w.t.Errorf("unexpected log: %s", p)
	return len(p), nil
}

func TestReadyzSkipsOnlyRefreshModules(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	running := func() *serviceModule {
		return &serviceModule{start: func(ctx context.Context, ready func()) error {
			ready()
			<-ctx.Done()
			return ctx.Err()
		}}
	}
	unset := func() *serviceModule {
		return &serviceModule{start: func(context.Context, func()) error {
			return errors.Join(errModuleStopped, errors.New("fixture: no refresh token"))
		}}
	}
	recorderDown := func() *serviceModule {
		return &serviceModule{start: func(context.Context, func()) error {
			return errors.Join(errModuleStopped, errors.New("fixture: recorder failure"))
		}}
	}
	for _, tc := range []struct {
		name     string
		recorder *serviceModule
		healthz  int
		readyz   int
	}{
		{"recorders run", running(), http.StatusServiceUnavailable, http.StatusOK},
		{"one recorder down", recorderDown(), http.StatusServiceUnavailable, http.StatusServiceUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sup := newSupervisor([]*moduleSlot{
				{name: "holdings_refresh", Module: unset()},
				{name: "order_refresh", Module: unset()},
				{name: "toss_ws", Module: running()},
				{name: "upbit", Module: tc.recorder},
				{name: "alpaca"},
			}, logger)
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan error, 1)
			go func() { done <- serve(ctx, listener, sup, func() {}) }()
			defer func() {
				cancel()
				<-done
			}()

			get := func(path string) (int, map[string]moduleStatus) {
				t.Helper()
				response, err := http.Get("http://" + listener.Addr().String() + path)
				if err != nil {
					t.Fatal(err)
				}
				defer response.Body.Close()
				var body struct {
					Modules map[string]moduleStatus `json:"modules"`
				}
				if err := json.NewDecoder(response.Body).Decode(&body); err != nil {
					t.Fatal(err)
				}
				return response.StatusCode, body.Modules
			}
			// Every module has left "starting" once it runs or fails.
			deadline := time.Now().Add(3 * time.Second)
			for {
				_, modules := get("/healthz")
				settled := true
				for _, status := range modules {
					settled = settled && status.State != "starting"
				}
				if settled {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("modules still starting: %+v", modules)
				}
				time.Sleep(10 * time.Millisecond)
			}
			healthCode, health := get("/healthz")
			readyCode, ready := get("/readyz")
			if healthCode != tc.healthz || readyCode != tc.readyz {
				t.Fatalf("healthz %d, readyz %d, want %d, %d: %+v", healthCode, readyCode, tc.healthz, tc.readyz, health)
			}
			if fmt.Sprint(health) != fmt.Sprint(ready) || ready["order_refresh"].State != "failed" || ready["holdings_refresh"].State != "failed" {
				t.Fatalf("readyz body %+v differs from healthz %+v", ready, health)
			}
		})
	}
}
