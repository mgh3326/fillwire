package holdingsrefresh_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/holdingsrefresh"
	"github.com/mgh3326/fillwire/internal/sink"
	"github.com/mgh3326/fillwire/internal/testutil"
)

type lockedBuffer struct {
	mu     sync.Mutex
	buffer bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.String()
}

// heldAT reads each signal and then answers only when release is closed. A
// signal is delivered when its client is still connected at that point.
type heldAT struct {
	received  chan sink.HoldingsRefresh
	delivered chan sink.HoldingsRefresh
	release   chan struct{}
}

func newHeldAT(t *testing.T, logger *slog.Logger) (*holdingsrefresh.Sender, heldAT) {
	t.Helper()
	at := heldAT{make(chan sink.HoldingsRefresh, 8), make(chan sink.HoldingsRefresh, 8), make(chan struct{})}
	stop := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var signal sink.HoldingsRefresh
		if err := json.NewDecoder(r.Body).Decode(&signal); err != nil {
			t.Error(err)
			return
		}
		_, _ = io.Copy(io.Discard, r.Body)
		at.received <- signal
		select {
		case <-r.Context().Done():
			return
		case <-stop:
			return
		case <-at.release:
		}
		at.delivered <- signal
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)
	t.Cleanup(func() { close(stop) })
	client, err := sink.NewClient(sink.HTTPConfig{URL: server.URL + "/ingest", Token: "fixture-token", Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	return holdingsrefresh.New(client, logger), at
}

func drain(t *testing.T, sender *holdingsrefresh.Sender, limit time.Duration) time.Duration {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	start := time.Now()
	sender.Drain(ctx)
	return time.Since(start)
}

func TestOrderRequestInFlightOutlivesCallerContext(t *testing.T) {
	sender, at := newHeldAT(t, slog.New(slog.DiscardHandler))
	ctx, cancel := context.WithCancel(t.Context())
	sender.Order(ctx, "upbit", "crypto", "first", "done")
	testutil.ReceiveHolding(t, at.received)
	cancel()
	// Give a cancelled request time to drop its connection before AT answers.
	time.Sleep(100 * time.Millisecond)
	close(at.release)
	if got := testutil.ReceiveHolding(t, at.delivered); got.EventRef != "first:done" {
		t.Fatalf("delivered: %+v", got)
	}
}

func TestOrderAcceptsCancelledCallerContext(t *testing.T) {
	sender, requests := testutil.HoldingsAT(t, http.StatusNoContent, nil)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	sender.Order(ctx, "upbit", "crypto", "first", "done")
	if got := testutil.ReceiveHolding(t, requests); got.EventRef != "first:done" {
		t.Fatalf("leading signal: %+v", got)
	}
}

func TestDrainSendsPendingSignalAtOnce(t *testing.T) {
	sender, requests := testutil.HoldingsAT(t, http.StatusNoContent, nil)
	ctx, cancel := context.WithCancel(t.Context())
	start := time.Now()
	sender.Order(ctx, "upbit", "crypto", "first", "trade")
	sender.Order(ctx, "upbit", "crypto", "second", "done")
	cancel()
	if took := drain(t, sender, 3*time.Second); took >= time.Second {
		t.Fatalf("drain waited %v", took)
	}
	// Drain returns after both requests have ended, so AT already has them.
	got := map[string]bool{}
	for range 2 {
		select {
		case signal := <-requests:
			got[signal.EventRef] = true
		default:
			t.Fatalf("drain returned with signals outstanding: %v", got)
		}
	}
	if !got["first:trade"] || !got["second:done"] {
		t.Fatalf("signals: %v", got)
	}
	// The window timer of the flushed signal still fires and sends nothing.
	time.Sleep(time.Until(start.Add(2100 * time.Millisecond)))
	testutil.NoMoreHoldings(t, requests)
}

func TestDrainRefusesLaterEventsAndSendsOnce(t *testing.T) {
	sender, requests := testutil.HoldingsAT(t, http.StatusNoContent, nil)
	sender.Order(t.Context(), "upbit", "crypto", "first", "trade")
	sender.Order(t.Context(), "upbit", "crypto", "second", "done")
	drain(t, sender, 3*time.Second)
	testutil.ReceiveHolding(t, requests)
	testutil.ReceiveHolding(t, requests)
	sender.Order(t.Context(), "upbit", "crypto", "late", "done")
	// A key without a window would otherwise send immediately.
	sender.Order(t.Context(), "toss_live", "kr", "late", "FILL")
	drain(t, sender, 3*time.Second)
	testutil.NoMoreHoldings(t, requests)
}

func TestDrainStopsAtItsLimitAndWarnsOnce(t *testing.T) {
	logs := &lockedBuffer{}
	sender, at := newHeldAT(t, slog.New(slog.NewTextHandler(logs, nil)))
	sender.Order(t.Context(), "upbit", "crypto", "secret-order", "done")
	sender.Order(t.Context(), "toss_live", "kr", "secret-order", "FILL")
	testutil.ReceiveHolding(t, at.received)
	testutil.ReceiveHolding(t, at.received)
	if took := drain(t, sender, 200*time.Millisecond); took < 200*time.Millisecond || took >= time.Second {
		t.Fatalf("drain returned after %v, want its limit", took)
	}
	// Waits for the cancelled requests to end, so any late log line is in.
	drain(t, sender, 3*time.Second)
	lines := strings.Split(strings.TrimSpace(logs.String()), "\n")
	if len(lines) != 1 || !strings.Contains(lines[0], "level=WARN") || !strings.Contains(lines[0], "requests=2") {
		t.Fatalf("want one warning counting two requests, got %q", lines)
	}
	for _, identifier := range []string{"secret-order", "upbit", "toss_live"} {
		if strings.Contains(lines[0], identifier) {
			t.Fatalf("warning names %q: %s", identifier, lines[0])
		}
	}
}
