package reader

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/gokis/kis/ws"
)

type closedEventSession struct{ events chan ws.Event }

func (s *closedEventSession) Events() <-chan ws.Event { return s.events }

func (*closedEventSession) Subscribe(context.Context, string, string) error { return nil }

func (*closedEventSession) Close() error { return nil }

type recoveredEventSession struct{ closedEventSession }

func (*recoveredEventSession) SubscriptionStatus(string, string) (time.Time, time.Time) {
	return time.Now(), time.Time{}
}

type unprovenEventSession struct{ closedEventSession }

func (*unprovenEventSession) SubscriptionStatus(string, string) (time.Time, time.Time) {
	return time.Time{}, time.Time{}
}

func TestT19UnexpectedEventCloseReturnsGenericFailure(t *testing.T) {
	events := make(chan ws.Event)
	close(events)
	reader := New(Config{
		Endpoint: "live",
		HTSID:    "HTS_EXAMPLE",
		dial: func(context.Context, ws.Config) (session, error) {
			return &closedEventSession{events: events}, nil
		},
	})
	err := reader.Run(context.Background(), make(chan ws.Event, 1))
	if !errors.Is(err, ErrEventsClosed) {
		t.Fatalf("Reader.Run error = %v, want ErrEventsClosed", err)
	}
	if errors.Is(err, ws.ErrSessionOccupied) {
		t.Fatalf("unexpected close error = %v must not be ErrSessionOccupied", err)
	}
	if got := ProcessExitCode(err); got == 0 || got == ExitCodeSessionOccupied {
		t.Fatalf("exit code = %d, want generic non-zero non-%d", got, ExitCodeSessionOccupied)
	}
}

func TestReconnectReportsSkippedSubscriptions(t *testing.T) {
	var output bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&output, nil))
	events := make(chan ws.Event)
	reconnected := false
	ready := make(chan struct{})
	hook := make(chan func(ws.ReconnectInfo), 1)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	r := New(Config{
		Endpoint: "live", HTSID: "HTS_EXAMPLE", Logger: logger,
		OnSubscribed:  func() { close(ready) },
		OnReconnected: func() { reconnected = true },
		dial: func(_ context.Context, cfg ws.Config) (session, error) {
			hook <- cfg.OnReconnect
			return &closedEventSession{events: events}, nil
		},
	})
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx, make(chan ws.Event, 1)) }()
	var callback func(ws.ReconnectInfo)
	select {
	case callback = <-hook:
	case <-ctx.Done():
		t.Fatal("reader did not dial")
	}
	select {
	case <-ready:
	case <-ctx.Done():
		t.Fatal("reader did not subscribe")
	}
	callback(ws.ReconnectInfo{Subscriptions: 1, FailedSubscriptions: []ws.Subscription{{TR: "H0STASP0", Key: "000660"}}})
	if !reconnected {
		t.Fatal("partial restore did not notify the healthy reconnect")
	}
	if log := output.String(); !strings.Contains(log, `"tr":"H0STASP0"`) || !strings.Contains(log, `"key":"000660"`) {
		t.Fatalf("missing failed subscription in owner log: %s", log)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestExecutionRestoreFailureReachesFillOwner(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 250*time.Millisecond)
	defer cancel()
	reconnected := false
	r := New(Config{
		Endpoint: "live", HTSID: "HTS_EXAMPLE",
		OnReconnected: func() { reconnected = true },
		dial: func(_ context.Context, cfg ws.Config) (session, error) {
			cfg.OnReconnect(ws.ReconnectInfo{Subscriptions: 1, FailedSubscriptions: []ws.Subscription{{TR: ws.TRExecutionLive, Key: "HTS_EXAMPLE"}}})
			return &closedEventSession{events: make(chan ws.Event)}, nil
		},
	})
	err := r.Run(ctx, make(chan ws.Event, 1))
	if reconnected {
		t.Error("reported fills reconnected while its execution subscription was missing")
	}
	if err == nil {
		t.Fatal("fills owner was not told its execution restore failed")
	}
}

func TestExecutionRestoreTimeoutReachesOwnerBeforeReconnect(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	reconnected := false
	r := New(Config{
		Endpoint: "live", HTSID: "HTS_EXAMPLE",
		OnReconnected: func() { reconnected = true },
		dial: func(_ context.Context, cfg ws.Config) (session, error) {
			cfg.OnRestoreFailure(ws.Subscription{TR: ws.TRExecutionLive, Key: "HTS_EXAMPLE"})
			return &closedEventSession{events: make(chan ws.Event)}, nil
		},
	})
	if err := r.Run(ctx, make(chan ws.Event, 1)); !errors.Is(err, errExecutionRestore) {
		t.Fatalf("reader error = %v, want immediate execution restore failure", err)
	}
	if reconnected {
		t.Fatal("execution restore failure was announced as a reconnect")
	}
}

func TestExecutionOwnerIgnoresFailureAfterAcknowledgedRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	reconnected := false
	r := New(Config{
		Endpoint: "live", HTSID: "HTS_EXAMPLE",
		OnReconnected: func() { reconnected = true; cancel() },
		dial: func(_ context.Context, cfg ws.Config) (session, error) {
			cfg.OnRestoreFailure(ws.Subscription{TR: ws.TRExecutionLive, Key: "HTS_EXAMPLE"})
			return &recoveredEventSession{closedEventSession{events: make(chan ws.Event)}}, nil
		},
	})
	if err := r.Run(ctx, make(chan ws.Event, 1)); err != nil {
		t.Fatalf("already recovered execution returned %v", err)
	}
	if !reconnected {
		t.Fatal("recovered execution did not trigger reconciliation")
	}
}

func TestExecutionReconnectRequiresCurrentACK(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	ready := make(chan struct{})
	hook := make(chan func(ws.ReconnectInfo), 1)
	reconnected := false
	r := New(Config{
		Endpoint: "live", HTSID: "HTS_EXAMPLE",
		OnSubscribed:  func() { close(ready) },
		OnReconnected: func() { reconnected = true },
		dial: func(_ context.Context, cfg ws.Config) (session, error) {
			hook <- cfg.OnReconnect
			return &unprovenEventSession{closedEventSession{events: make(chan ws.Event)}}, nil
		},
	})
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx, make(chan ws.Event, 1)) }()
	var callback func(ws.ReconnectInfo)
	select {
	case callback = <-hook:
	case <-ctx.Done():
		t.Fatal("reader did not dial")
	}
	select {
	case <-ready:
	case <-ctx.Done():
		t.Fatal("reader did not subscribe")
	}
	callback(ws.ReconnectInfo{})
	if reconnected {
		t.Error("execution reconnect was reported without a current ACK")
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

type cancelSubscribeSession struct {
	cancel context.CancelFunc
	events chan ws.Event
}

func (s *cancelSubscribeSession) Events() <-chan ws.Event { return s.events }
func (s *cancelSubscribeSession) Subscribe(context.Context, string, string) error {
	s.cancel()
	return errors.New("synthetic subscribe transport error")
}
func (*cancelSubscribeSession) Close() error { return nil }
func TestSubscribeErrorAfterCancellationIsCleanShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := New(Config{Endpoint: "live", HTSID: "HTS_EXAMPLE", dial: func(context.Context, ws.Config) (session, error) {
		return &cancelSubscribeSession{cancel: cancel, events: make(chan ws.Event)}, nil
	}})
	if err := r.Run(ctx, make(chan ws.Event, 1)); err != nil {
		t.Fatalf("canceled subscribe error = %v, want nil", err)
	}
}
