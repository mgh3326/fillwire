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

type Sender struct {
	client *sink.Client
	logger *slog.Logger

	mu           sync.Mutex
	lastOrder    map[holdingsKey]time.Time
	lastDisabled time.Time
}

func New(client *sink.Client, logger *slog.Logger) *Sender {
	return &Sender{client: client, logger: logger, lastOrder: make(map[holdingsKey]time.Time)}
}

type holdingsKey struct {
	accountMode string
	market      string
}

// Order marks a key once per two seconds. The request runs independently of
// the reader. A skipped event is covered by the key-wide refresh signal.
func (h *Sender) Order(ctx context.Context, accountMode, market, id, event string) {
	key := holdingsKey{accountMode, market}
	h.mu.Lock()
	now := time.Now()
	if now.Sub(h.lastOrder[key]) < 2*time.Second {
		h.mu.Unlock()
		return
	}
	h.lastOrder[key] = now
	h.mu.Unlock()
	h.Send(ctx, sink.HoldingsRefresh{
		AccountMode: key.accountMode, Market: key.market, Reason: "order_event",
		EventRef: id + ":" + event,
	})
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
