package main

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/eventscheduler"
	"github.com/mgh3326/fillwire/internal/krmovers"
	"github.com/mgh3326/fillwire/internal/symboluniverse"
)

type universeConfig struct {
	market symboluniverse.Market
	cfg    eventscheduler.UniverseConfig
}

func configuredUniverses(cfg eventscheduler.RuntimeConfig, scheduler *eventscheduler.Scheduler) []universeConfig {
	var enabled []universeConfig
	for _, source := range []universeConfig{
		{symboluniverse.KR, cfg.KRUniverse},
		{symboluniverse.US, cfg.USUniverse},
		{symboluniverse.Upbit, cfg.UpbitUniverse},
	} {
		if source.cfg.Enabled {
			enabled = append(enabled, source)
		}
		if scheduler != nil {
			scheduler.SetDisabled(string(source.market) + "_symbol_universe")
		}
	}
	return enabled
}

func applyUniverseApproval(source *symboluniverse.Source, cfg eventscheduler.UniverseConfig) error {
	if cfg.ApprovedSlot == "" && cfg.ApprovedSnapshotSHA256 == "" {
		return nil
	}
	slot, err := time.Parse(time.RFC3339, cfg.ApprovedSlot)
	digest, digestErr := hex.DecodeString(cfg.ApprovedSnapshotSHA256)
	if err != nil || digestErr != nil || len(digest) != 32 ||
		cfg.ApprovedSnapshotSHA256 != strings.ToLower(cfg.ApprovedSnapshotSHA256) ||
		!source.NextPoll(slot.Add(-time.Nanosecond)).Equal(slot) {
		return fmt.Errorf("%s_symbol_universe: approval requires a scheduled RFC3339 slot and a lowercase SHA-256 digest", source.Market)
	}
	source.ApprovedSlot = slot
	source.ApprovedDigest = cfg.ApprovedSnapshotSHA256
	return nil
}

func buildUniverseSpecs(ctx context.Context, cfg eventscheduler.RuntimeConfig, markets []universeConfig, checkpoints *eventscheduler.PGStore, stderr io.Writer) ([]eventscheduler.Spec, func(), int) {
	if len(markets) == 0 {
		return nil, func() {}, exitOK
	}
	sources := make([]symboluniverse.Source, 0, len(markets))
	for _, option := range markets {
		source := symboluniverse.Source{Market: option.market}
		if err := applyUniverseApproval(&source, option.cfg); err != nil {
			fmt.Fprintln(stderr, err)
			return nil, nil, exitConfiguration
		}
		sources = append(sources, source)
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
	for _, source := range sources {
		if err := store.CheckPrivileges(ctx, source.Market); err != nil {
			pool.Close()
			fmt.Fprintln(stderr, err)
			return nil, nil, exitConfiguration
		}
		source.Fetch, source.Store = fetch, store
		source.SaveApproval = checkpoints.RecordApproval
		specs = append(specs, eventscheduler.Spec{
			Name:                   string(source.Market) + "_symbol_universe",
			Source:                 source,
			OrderedDailyCheckpoint: true,
		})
	}
	return specs, pool.Close, exitOK
}
