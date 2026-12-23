// Package holdingsrefresh sends asynchronous holdings refresh signals to AT.
package holdingsrefresh

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/mgh3326/fillwire/internal/sink"
)

const Timeout = 1500 * time.Millisecond
const orderWindowLength = 2 * time.Second

type Sender struct {
	client *sink.Client
	logger *slog.Logger

	// Order requests run on their own context, so that a module that stops
	// does not abort them. Only Drain cancels it.
	orderContext context.Context
	cancelOrders context.CancelFunc
	requests     sync.WaitGroup

	mu           sync.Mutex
	orders       map[holdingsKey]*orderWindow
	draining     bool
	inFlight     int // order requests not yet ended
	lastDisabled time.Time
}

func New(client *sink.Client, logger *slog.Logger) *Sender {
	ctx, cancel := context.WithCancel(context.Background())
	return &Sender{client: client, logger: logger, orderContext: ctx, cancelOrders: cancel,
		orders: make(map[holdingsKey]*orderWindow)}
}

type holdingsKey struct {
	accountMode string
	market      string
}

type orderWindow struct {
	last    time.Time
	pending *sink.HoldingsRefresh
}

// Order sends the first signal immediately and keeps the latest additional
// event for one trailing signal. Network I/O runs independently of the reader.
// An accepted signal does not follow the caller's context; see Drain.
func (h *Sender) Order(_ context.Context, accountMode, market, id, event string) {
	key := holdingsKey{accountMode, market}
	signal := sink.HoldingsRefresh{
		AccountMode: accountMode, Market: market, Reason: "order_event",
		EventRef: id + ":" + event,
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	if h.draining {
		return
	}
	window := h.orders[key]
	if window == nil {
		window = &orderWindow{}
		h.orders[key] = window
	}
	if window.pending != nil {
		*window.pending = signal
		return
	}
	if delay := orderWindowLength - time.Since(window.last); delay > 0 {
		window.pending = &signal
		time.AfterFunc(delay, func() { h.flushOrder(window) })
		return
	}
	h.startOrder(window, signal)
}

func (h *Sender) flushOrder(window *orderWindow) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.flushLocked(window)
}

// flushLocked sends a window's pending signal, if Drain or the window's timer
// has not already done so.
func (h *Sender) flushLocked(window *orderWindow) {
	if pending := window.pending; pending != nil {
		window.pending = nil
		h.startOrder(window, *pending)
	}
}

// startOrder is called with h.mu held, so no request starts once Drain waits.
func (h *Sender) startOrder(window *orderWindow, signal sink.HoldingsRefresh) {
	window.last = time.Now()
	h.inFlight++
	h.requests.Go(func() {
		h.send(h.orderContext, signal)
		h.mu.Lock()
		h.inFlight--
		h.mu.Unlock()
	})
}

// Drain refuses further order events, sends each pending signal at once and
// returns when every order request has ended. When ctx ends first, it cancels
// the remaining requests and warns with their number. Call it after the order
// event producers have stopped.
func (h *Sender) Drain(ctx context.Context) {
	h.mu.Lock()
	h.draining = true
	for _, window := range h.orders {
		h.flushLocked(window)
	}
	h.mu.Unlock()

	done := make(chan struct{})
	go func() {
		defer close(done)
		h.requests.Wait()
	}()
	select {
	case <-done:
		return
	case <-ctx.Done():
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.inFlight > 0 && h.orderContext.Err() == nil {
		h.cancelOrders()
		h.logger.Warn("종료 시한 안에 끝나지 않은 AT 보유 갱신 신호를 취소합니다", "requests", h.inFlight)
	}
}

// Send sends one signal in the background for as long as ctx lives.
func (h *Sender) Send(ctx context.Context, signal sink.HoldingsRefresh) {
	go h.send(ctx, signal)
}

func (h *Sender) send(ctx context.Context, signal sink.HoldingsRefresh) {
	ctx, cancel := context.WithTimeout(ctx, Timeout)
	defer cancel()
	err := h.client.RefreshHoldings(ctx, signal)
	if err == nil || ctx.Err() == context.Canceled {
		return
	}
	var status *sink.HTTPStatusError
	if errors.As(err, &status) && status.StatusCode == http.StatusNotFound {
		h.mu.Lock()
		now := time.Now()
		logDisabled := now.Sub(h.lastDisabled) >= time.Hour
		if logDisabled {
			h.lastDisabled = now
		}
		h.mu.Unlock()
		if logDisabled {
			h.logger.Warn("AT 보유 갱신 경로가 비활성화되었거나 아직 제공되지 않습니다", "status", status.StatusCode)
		}
		return
	}
	h.logger.Warn("AT 보유 갱신 신호 전송 실패", "account_mode", signal.AccountMode,
		"market", signal.Market, "reason", signal.Reason, "error", err)
}
