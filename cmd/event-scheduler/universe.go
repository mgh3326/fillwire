package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/mgh3326/fillwire/internal/eventscheduler"
	"github.com/mgh3326/fillwire/internal/krmovers"
	"github.com/mgh3326/fillwire/internal/symboluniverse"
)

func configuredUniverses(cfg eventscheduler.RuntimeConfig, scheduler *eventscheduler.Scheduler) []symboluniverse.Market {
	var enabled []symboluniverse.Market
	for _, source := range []struct {
		market symboluniverse.Market
		cfg    eventscheduler.UniverseConfig
	}{
		{symboluniverse.KR, cfg.KRUniverse},
		{symboluniverse.US, cfg.USUniverse},
		{symboluniverse.Upbit, cfg.UpbitUniverse},
	} {
		if source.cfg.Enabled {
			enabled = append(enabled, source.market)
		}
		if scheduler != nil {
			scheduler.SetDisabled(string(source.market) + "_symbol_universe")
		}
	}
	return enabled
}

func buildUniverseSpecs(ctx context.Context, cfg eventscheduler.RuntimeConfig, markets []symboluniverse.Market, stderr io.Writer) ([]eventscheduler.Spec, func(), int) {
	if len(markets) == 0 {
		return nil, func() {}, exitOK
	}
	dsn := os.Getenv(cfg.WriterDSNEnv)
	if strings.TrimSpace(dsn) == "" {
		fmt.Fprintf(stderr, "event-scheduler: %s is required for the symbol universe writer\n", cfg.WriterDSNEnv)
		return nil, nil, exitConfiguration
	}
	if cfg.WriterRole != eventscheduler.DefaultWriterRole {
		fmt.Fprintln(stderr, "event-scheduler: symbol universes require at_marketdata_writer")
		return nil, nil, exitConfiguration
	}
	pool, err := krmovers.OpenPG(ctx, dsn, cfg.WriterRole)
	if err != nil {
		fmt.Fprintln(stderr, "event-scheduler: symbol universe writer connection failed")
		if errors.Is(err, krmovers.ErrDSN) || errors.Is(err, krmovers.ErrWrongRole) {
			return nil, nil, exitConfiguration
		}
		return nil, nil, exitFailed
	}
	fetch := symboluniverse.HTTPFetcher()
	store := symboluniverse.PGStore{Pool: pool}
	specs := make([]eventscheduler.Spec, 0, len(markets))
	for _, market := range markets {
		if err := store.CheckPrivileges(ctx, market); err != nil {
			pool.Close()
			fmt.Fprintln(stderr, err)
			return nil, nil, exitConfiguration
		}
		specs = append(specs, eventscheduler.Spec{
			Name:   string(market) + "_symbol_universe",
			Source: symboluniverse.Source{Market: market, Fetch: fetch, Store: store},
		})
	}
	return specs, pool.Close, exitOK
}
