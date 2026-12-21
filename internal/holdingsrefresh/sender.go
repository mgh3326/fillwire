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

	mu           sync.Mutex
	orders       map[holdingsKey]*orderWindow
	lastDisabled time.Time
}

func New(client *sink.Client, logger *slog.Logger) *Sender {
	return &Sender{client: client, logger: logger, orders: make(map[holdingsKey]*orderWindow)}
}

type holdingsKey struct {
	accountMode string
	market      string
}

type orderWindow struct {
	last    time.Time
	pending *pendingOrder
}

type pendingOrder struct {
	ctx    context.Context
	signal sink.HoldingsRefresh
}

// Order sends the first signal immediately and keeps the latest additional
// event for one trailing signal. Network I/O runs independently of the reader.
func (h *Sender) Order(ctx context.Context, accountMode, market, id, event string) {
	if ctx.Err() != nil {
		return
	}
	key := holdingsKey{accountMode, market}
	signal := sink.HoldingsRefresh{
		AccountMode: accountMode, Market: market, Reason: "order_event",
		EventRef: id + ":" + event,
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	window := h.orders[key]
	if window == nil {
		window = &orderWindow{}
		h.orders[key] = window
	}
	if window.pending != nil {
		*window.pending = pendingOrder{ctx, signal}
		return
	}
	now := time.Now()
	if delay := orderWindowLength - now.Sub(window.last); delay > 0 {
		window.pending = &pendingOrder{ctx, signal}
		time.AfterFunc(delay, func() { h.flushOrder(window) })
		return
	}
	window.last = now
	h.Send(ctx, signal)
}

func (h *Sender) flushOrder(window *orderWindow) {
	h.mu.Lock()
	defer h.mu.Unlock()
	pending := window.pending
	window.pending = nil
	if pending.ctx.Err() == nil {
		window.last = time.Now()
		h.Send(pending.ctx, pending.signal)
	}
}

func (h *Sender) Send(ctx context.Context, signal sink.HoldingsRefresh) {
	go func() {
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
	}()
}
