package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"regexp"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mgh3326/fillwire/internal/holdingsrefresh"
	"github.com/mgh3326/fillwire/internal/sink"
	"github.com/mgh3326/fillwire/internal/tossws"
	"github.com/pelletier/go-toml/v2"
)

// holdingsDrainLimit bounds the wait for order refresh signals at shutdown.
const holdingsDrainLimit = 3 * time.Second

// drainHoldings sends what order events left pending. Call it once every order
// lane has stopped. A nil sender means that no refresh is configured.
func drainHoldings(refresh *holdingsrefresh.Sender) {
	if refresh == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), holdingsDrainLimit)
	defer cancel()
	refresh.Drain(ctx)
}

func drainOrderSignals(refresh *holdingsrefresh.Sender, orderDone *tossOrderDoneSender) {
	if refresh == nil && orderDone == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), holdingsDrainLimit)
	defer cancel()
	var wg sync.WaitGroup
	if refresh != nil {
		wg.Add(1)
		go func() { defer wg.Done(); refresh.Drain(ctx) }()
	}
	if orderDone != nil {
		wg.Add(1)
		go func() { defer wg.Done(); orderDone.Drain(ctx) }()
	}
	wg.Wait()
}

var krxOrderSymbol = regexp.MustCompile(`^[0-9][0-9A-Z]{5}$`)

func refreshTossOrder(ctx context.Context, h *holdingsrefresh.Sender, record tossws.Record) {
	order, ok := record.OrderObservation()
	if !ok || !(order.IsFill() || order.Event == "CANCELED" || order.Event == "REPLACED") {
		return
	}
	market := "us"
	if krxOrderSymbol.MatchString(order.Order.Symbol) {
		market = "kr"
	}
	h.Order(ctx, "toss_live", market, order.Order.ID, order.Event)
}

// Construct lazily so recorder-only serve configurations need no ingest token.
// All refresh producers share the rate gates across supervisor restarts.
// drain drains that sender, and does not construct one.
func serveHoldingsRefresh(contents []byte, logger *slog.Logger) (get func() (*holdingsrefresh.Sender, error), drain func(...*tossOrderDoneSender)) {
	var built atomic.Pointer[holdingsrefresh.Sender]
	get = sync.OnceValues(func() (*holdingsrefresh.Sender, error) {
		var input struct {
			Ingest struct {
				URL         string `toml:"url"`
				TokenEnv    string `toml:"token_env"`
				TokenHeader string `toml:"token_header"`
			} `toml:"ingest"`
		}
		if err := toml.Unmarshal(contents, &input); err != nil {
			return nil, errors.New("보유 갱신에는 올바른 [ingest] 설정이 필요합니다")
		}
		token, ok := os.LookupEnv(input.Ingest.TokenEnv)
		if !ok || token == "" {
			return nil, errors.New("보유 갱신용 [ingest] 인증 환경 변수가 설정되지 않았습니다")
		}
		client, err := sink.NewClient(sink.HTTPConfig{
			URL: input.Ingest.URL, TokenHeader: input.Ingest.TokenHeader,
			Token: token, Timeout: holdingsrefresh.Timeout,
		})
		if err != nil {
			return nil, err
		}
		sender := holdingsrefresh.New(client, logger)
		built.Store(sender)
		return sender, nil
	})
	return get, func(orderDone ...*tossOrderDoneSender) {
		var done *tossOrderDoneSender
		if len(orderDone) > 0 {
			done = orderDone[0]
		}
		drainOrderSignals(built.Load(), done)
	}
}

func orderRefreshIfEnabled(enabled bool, get func() (*holdingsrefresh.Sender, error), logger *slog.Logger) *holdingsrefresh.Sender {
	if !enabled {
		return nil
	}
	refresh, err := get()
	if err != nil {
		logger.Warn("주문 이벤트 보유 갱신 설정 오류", "reason", err)
	}
	return refresh
}

func serveTossOrderDone(contents []byte, logger *slog.Logger) (get func() (*tossOrderDoneSender, error)) {
	get = sync.OnceValues(func() (*tossOrderDoneSender, error) {
		var input struct {
			Ingest struct {
				URL         string `toml:"url"`
				TokenEnv    string `toml:"token_env"`
				TokenHeader string `toml:"token_header"`
			} `toml:"ingest"`
		}
		if err := toml.Unmarshal(contents, &input); err != nil || input.Ingest.URL == "" {
			return nil, errors.New("완료된 Toss 주문 부기에는 올바른 [ingest] 설정이 필요합니다")
		}
		token, ok := os.LookupEnv(input.Ingest.TokenEnv)
		if !ok || token == "" {
			return nil, errors.New("완료된 Toss 주문 부기용 [ingest] 인증 환경 변수가 설정되지 않았습니다")
		}
		client, err := sink.NewClient(sink.HTTPConfig{URL: input.Ingest.URL, TokenHeader: input.Ingest.TokenHeader,
			Token: token, Timeout: 5 * time.Second})
		if err != nil {
			return nil, err
		}
		sender := newTossOrderDoneSender(client, logger)
		return sender, nil
	})
	return get
}

func tossOrderDoneIfEnabled(enabled bool, get func() (*tossOrderDoneSender, error), logger *slog.Logger) *tossOrderDoneSender {
	if !enabled {
		return nil
	}
	sender, err := get()
	if err != nil {
		logger.Warn("완료된 Toss 주문 부기 설정 오류", "reason", err)
	}
	return sender
}
