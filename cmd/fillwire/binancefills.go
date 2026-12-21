package main

import (
	"context"
	"errors"
	"log/slog"
	"os"

	"github.com/mgh3326/fillwire/internal/binancefills"
	"github.com/mgh3326/fillwire/internal/holdingsrefresh"
)

func runBinanceFills(ctx context.Context, contents []byte, log *slog.Logger, observe func(func() bool), refresh func() (*holdingsrefresh.Sender, error)) error {
	var cfg struct {
		Enabled         bool   `toml:"enabled"`
		RefreshHoldings bool   `toml:"refresh_holdings"`
		Directory       string `toml:"directory"`
	}
	if _, err := strictTable(contents, "binance_fills", &cfg); err != nil {
		return err
	}
	var onOrder func(accountMode, market, orderID, event string)
	if sender := orderRefreshIfEnabled(cfg.RefreshHoldings, refresh, log); sender != nil {
		onOrder = func(accountMode, market, orderID, event string) {
			sender.Order(ctx, accountMode, market, orderID, event)
		}
	}
	recorder, err := binancefills.New(binancefills.Config{
		OnOrder:      onOrder,
		APIKey:       os.Getenv("BINANCE_FILLS_API_KEY"),
		SecretKey:    os.Getenv("BINANCE_FILLS_API_SECRET"),
		AccountAlias: os.Getenv("BINANCE_FILLS_ACCOUNT_ALIAS"),
		ATOrigin:     os.Getenv("BINANCE_FILLS_AT_ORIGIN"),
		IngestToken:  os.Getenv("BINANCE_FILLS_INGEST_TOKEN"),
		Directory:    cfg.Directory,
	}, log)
	if err != nil {
		return err
	}
	observe(recorder.Healthy)
	err = recorder.Run(ctx)
	if errors.Is(err, binancefills.ErrAccountFingerprint) {
		return errors.Join(errModuleStopped, err)
	}
	return err
}
