package main

import (
	"context"
	"errors"
	"log/slog"
	"os"

	"github.com/mgh3326/fillwire/internal/binancefills"
)

func runBinanceFills(ctx context.Context, contents []byte, log *slog.Logger, observe func(func() bool)) error {
	var cfg struct {
		Enabled   bool   `toml:"enabled"`
		Directory string `toml:"directory"`
	}
	if _, err := strictTable(contents, "binance_fills", &cfg); err != nil {
		return err
	}
	recorder, err := binancefills.New(binancefills.Config{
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
