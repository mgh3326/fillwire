package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"regexp"
	"sync"

	"github.com/mgh3326/fillwire/internal/holdingsrefresh"
	"github.com/mgh3326/fillwire/internal/sink"
	"github.com/mgh3326/fillwire/internal/tossws"
	"github.com/pelletier/go-toml/v2"
)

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
func serveHoldingsRefresh(contents []byte, logger *slog.Logger) func() (*holdingsrefresh.Sender, error) {
	return sync.OnceValues(func() (*holdingsrefresh.Sender, error) {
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
		return holdingsrefresh.New(client, logger), nil
	})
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
