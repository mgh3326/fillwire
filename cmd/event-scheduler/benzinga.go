package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/eventscheduler"
	"github.com/mgh3326/fillwire/internal/krmovers"
	"github.com/mgh3326/fillwire/internal/marketevents"
)

const benzingaEnabledEnv = "BENZINGA_CALENDARS_ENABLED"
const benzingaWriteEnv = "BENZINGA_CALENDARS_WRITE"
const benzingaKeyEnv = "BENZINGA_API_KEY"

func newBenzingaSource(key string) (*marketevents.BenzingaSource, error) {
	key = strings.TrimSpace(key)
	if key == "" {
		return nil, errors.New("BENZINGA_API_KEY is required")
	}
	return &marketevents.BenzingaSource{Fetch: (marketevents.BenzingaClient{Key: key}).Fetch}, nil
}

type openBenzingaWriter func(context.Context, string, string) (marketevents.BenzingaStore, func(), error)

func connectBenzingaWriter(ctx context.Context, dsn, role string) (marketevents.BenzingaStore, func(), error) {
	if role != krmovers.DefaultRole {
		return nil, nil, errors.New("Benzinga writer requires at_marketdata_writer")
	}
	pool, err := krmovers.OpenPG(ctx, dsn, role)
	if err != nil {
		return nil, nil, err
	}
	writer := marketevents.PGStore{Pool: pool}
	if err := writer.CheckBenzingaWriter(ctx); err != nil {
		pool.Close()
		return nil, nil, err
	}
	return writer, pool.Close, nil
}

func buildBenzingaSpecs(ctx context.Context, cfg eventscheduler.RuntimeConfig, getenv func(string) string, open openBenzingaWriter) ([]eventscheduler.Spec, func(), error) {
	closeWriter := func() {}
	if getenv(benzingaEnabledEnv) != "true" {
		return nil, closeWriter, nil
	}
	source, err := newBenzingaSource(getenv(benzingaKeyEnv))
	if err != nil {
		return nil, closeWriter, err
	}
	if getenv(benzingaWriteEnv) == "true" {
		source.Writer, closeWriter, err = open(ctx, getenv(cfg.WriterDSNEnv), cfg.WriterRole)
		if err != nil {
			return nil, nil, err
		}
	}
	return []eventscheduler.Spec{{Name: marketevents.Benzinga, Interval: 30 * time.Minute, Source: source}}, closeWriter, nil
}

func runBenzinga(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("event-scheduler benzinga-calendars", flag.ContinueOnError)
	flags.SetOutput(stderr)
	slotRaw := flags.String("slot", "", "scheduled slot (RFC3339)")
	force := flags.Bool("force", false, "refetch succeeded partitions")
	categories := flags.String("category", "", "optional comma-separated category override")
	symbols := flags.String("symbols", "", "optional comma-separated symbol filter")
	refEnv := flags.String("python-dsn-env", "", "optional reference DSN environment name for succeeded partitions")
	role := flags.String("role", krmovers.DefaultRole, "reference database role")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitUsage
	}
	if os.Getenv(benzingaEnabledEnv) != "true" {
		fmt.Fprintln(stderr, "benzinga-calendars: BENZINGA_CALENDARS_ENABLED=true is required")
		return exitUsage
	}
	slot, err := time.Parse(time.RFC3339, *slotRaw)
	if err != nil || flags.NArg() != 0 {
		fmt.Fprintln(stderr, "benzinga-calendars: RFC3339 slot required")
		return exitUsage
	}
	source, err := newBenzingaSource(os.Getenv(benzingaKeyEnv))
	if err != nil {
		fmt.Fprintln(stderr, err)
		return exitConfiguration
	}
	if *refEnv != "" && !*force {
		pool, err := krmovers.OpenPG(ctx, os.Getenv(*refEnv), *role)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return exitConfiguration
		}
		defer pool.Close()
		source.Reference = marketevents.PGStore{Pool: pool}
	}
	capture, err := source.Collect(ctx, slot, marketevents.BenzingaOptions{Force: *force, Categories: *categories, Symbols: *symbols})
	encoder := json.NewEncoder(stdout)
	encoder.SetIndent("", "  ")
	if encoder.Encode(capture) != nil {
		return exitFailed
	}
	if err != nil {
		fmt.Fprintln(stderr, err)
		return exitFailed
	}
	return exitOK
}

func runCompareBenzinga(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("event-scheduler compare-benzinga-calendars", flag.ContinueOnError)
	flags.SetOutput(stderr)
	from := flags.String("from", "", "inclusive ET event date")
	to := flags.String("to", "", "inclusive ET event date")
	ref := flags.String("python-dsn-env", "", "AT reference DSN environment name")
	candidate := flags.String("go-dsn-env", "", "Fillwire candidate DSN environment name")
	role := flags.String("role", "", "read-only database role")
	timeout := flags.Duration("timeout", 2*time.Minute, "database read timeout")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitUsage
	}
	if os.Getenv(benzingaEnabledEnv) != "true" {
		fmt.Fprintln(stderr, "compare-benzinga-calendars: BENZINGA_CALENDARS_ENABLED=true is required")
		return exitUsage
	}
	f, errFrom := time.Parse(time.DateOnly, *from)
	t, errTo := time.Parse(time.DateOnly, *to)
	if errFrom != nil || errTo != nil || t.Before(f) || *ref == "" || *candidate == "" || *role == "" || *timeout <= 0 || flags.NArg() != 0 {
		fmt.Fprintln(stderr, "compare-benzinga-calendars: valid date window, DSN environment names and read-only role required")
		return exitUsage
	}
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	referencePool, err := krmovers.OpenPG(ctx, os.Getenv(*ref), *role)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return exitConfiguration
	}
	defer referencePool.Close()
	candidatePool, err := krmovers.OpenPG(ctx, os.Getenv(*candidate), *role)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return exitConfiguration
	}
	defer candidatePool.Close()
	report, err := marketevents.CompareBenzinga(ctx, referencePool, candidatePool, *from, *to)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return exitFailed
	}
	encoder := json.NewEncoder(stdout)
	encoder.SetIndent("", "  ")
	if encoder.Encode(report) != nil {
		return exitFailed
	}
	if !report.Parity {
		return exitDifference
	}
	return exitOK
}
