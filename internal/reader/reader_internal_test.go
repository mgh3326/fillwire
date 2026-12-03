package reader

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/mgh3326/fillwire/internal/gokis/kis/ws"
)

type closedEventSession struct{ events chan ws.Event }

func (s *closedEventSession) Events() <-chan ws.Event { return s.events }

func (*closedEventSession) Subscribe(context.Context, string, string) error { return nil }

func (*closedEventSession) Close() error { return nil }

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
	close(events)
	reconnected := false
	r := New(Config{
		Endpoint: "live", HTSID: "HTS_EXAMPLE", Logger: logger,
		OnReconnected: func() { reconnected = true },
		dial: func(_ context.Context, cfg ws.Config) (session, error) {
			cfg.OnReconnect(ws.ReconnectInfo{Subscriptions: 1, FailedSubscriptions: []ws.Subscription{{TR: "H0STASP0", Key: "000660"}}})
			return &closedEventSession{events: events}, nil
		},
	})
	_ = r.Run(context.Background(), make(chan ws.Event, 1))
	if !reconnected {
		t.Fatal("partial restore did not notify the healthy reconnect")
	}
	if log := output.String(); !strings.Contains(log, `"tr":"H0STASP0"`) || !strings.Contains(log, `"key":"000660"`) {
		t.Fatalf("missing failed subscription in owner log: %s", log)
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
