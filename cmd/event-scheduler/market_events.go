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
	"github.com/mgh3326/fillwire/internal/krdisclosure"
	"github.com/mgh3326/fillwire/internal/krmovers"
	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketevents"
	"github.com/mgh3326/fillwire/internal/marketminute"
)

func newMarketEventSource(name string, cfg eventscheduler.DailyMarketEventConfig) (*marketevents.Source, func(), error) {
	source := &marketevents.Source{Name: name}
	switch name {
	case marketevents.KISKSD:
		return newKSDSource()
	case marketevents.DART:
		key := strings.TrimSpace(os.Getenv("OPENDART_API_KEY"))
		if key == "" {
			return nil, nil, errors.New("OPENDART_API_KEY is required")
		}
		data, err := os.ReadFile(cfg.CalendarFile)
		if err != nil {
			return nil, nil, errors.New("DART calendar file unreadable")
		}
		calendar, err := marketminute.LoadCalendar(data)
		if err != nil {
			return nil, nil, errors.New("DART calendar file invalid")
		}
		source.Session = func(day time.Time) (bool, bool) {
			date := day.In(kst.Zone).Format(time.DateOnly)
			return calendar.KRTradingDay(day), date >= cfg.CalendarFrom && date <= cfg.CalendarTo
		}
		source.Dart = krdisclosure.NewBudgetedDailyClient(key, cfg.BudgetFile, cfg.DailyCalls)
	case marketevents.FinnhubEarnings:
		key := strings.TrimSpace(os.Getenv("FINNHUB_API_KEY"))
		if key == "" {
			return nil, nil, errors.New("FINNHUB_API_KEY is required")
		}
		source.Earnings = marketevents.Finnhub{Key: key}.Fetch
	default:
		return nil, nil, errors.New("unknown market events source")
	}
	return source, func() {}, nil
}

func buildMarketEventSpecs(ctx context.Context, cfg eventscheduler.RuntimeConfig) ([]eventscheduler.Spec, func(), error) {
	var specs []eventscheduler.Spec
	var closes []func()
	closeAll := func() {
		for _, closeStore := range closes {
			closeStore()
		}
	}
	for _, item := range []struct {
		name   string
		label  string
		config eventscheduler.DailyMarketEventConfig
	}{{marketevents.DART, "dart_daily", cfg.DARTDaily}, {marketevents.FinnhubEarnings, "finnhub_earnings", cfg.FinnhubEarnings}, {marketevents.KISKSD, marketevents.KISKSD, cfg.KISKSD}} {
		if !item.config.Enabled {
			continue
		}
		source, closeSource, err := newMarketEventSource(item.name, item.config)
		if err != nil {
			closeAll()
			return nil, nil, err
		}
		closes = append(closes, closeSource)
		if item.config.Write {
			if cfg.WriterRole != krmovers.DefaultRole {
				closeAll()
				return nil, nil, errors.New("market events writer requires at_marketdata_writer")
			}
			pool, err := krmovers.OpenPG(ctx, os.Getenv(cfg.WriterDSNEnv), cfg.WriterRole)
			if err != nil {
				closeAll()
				return nil, nil, err
			}
			closes = append(closes, pool.Close)
			writer := marketevents.PGStore{Pool: pool}
			check := writer.CheckWriter
			if item.name == marketevents.KISKSD {
				check = writer.CheckKSDWriter
			}
			if err := check(ctx); err != nil {
				closeAll()
				return nil, nil, err
			}
			source.Writer = writer
		}
		specs = append(specs, eventscheduler.Spec{Name: item.label, Interval: 24 * time.Hour, Source: source})
	}
	benzinga, closeBenzinga, err := buildBenzingaSpecs(ctx, cfg, os.Getenv, connectBenzingaWriter)
	if err != nil {
		closeAll()
		return nil, nil, err
	}
	closes = append(closes, closeBenzinga)
	return append(specs, benzinga...), closeAll, nil
}

func runMarketEvents(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("event-scheduler market-events", flag.ContinueOnError)
	flags.SetOutput(stderr)
	name := flags.String("source", "", "dart, finnhub_earnings, or kis_ksd")
	slotRaw := flags.String("slot", "", "scheduled slot (RFC3339)")
	configPath := flags.String("config", "event-scheduler.toml", "configuration file")
	dsnEnv := flags.String("python-dsn-env", "", "optional reference DSN environment variable for Finnhub succeeded partitions")
	role := flags.String("role", krmovers.DefaultRole, "reference database role")
	force := flags.Bool("force", false, "replay all Finnhub partitions")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitUsage
	}
	slot, err := time.Parse(time.RFC3339, *slotRaw)
	if err != nil || flags.NArg() != 0 || (*name != marketevents.DART && *name != marketevents.FinnhubEarnings && *name != marketevents.KISKSD) {
		fmt.Fprintln(stderr, "market-events: source and RFC3339 slot are required")
		return exitUsage
	}
	probe := marketevents.Source{Name: *name}
	if !probe.NextPoll(slot.Add(-time.Nanosecond)).Equal(slot) {
		fmt.Fprintln(stderr, "market-events: slot does not match the source schedule")
		return exitUsage
	}
	var cfg eventscheduler.DailyMarketEventConfig
	if *name == marketevents.DART || *name == marketevents.KISKSD {
		data, err := os.ReadFile(*configPath)
		if err != nil {
			fmt.Fprintln(stderr, "market-events: configuration file unreadable")
			return exitConfiguration
		}
		runtime, err := eventscheduler.ParseConfig(data)
		label := "dart_daily"
		cfg = runtime.DARTDaily
		if *name == marketevents.KISKSD {
			cfg, label = runtime.KISKSD, marketevents.KISKSD
		}
		if err != nil || !cfg.Enabled {
			fmt.Fprintf(stderr, "market-events: valid enabled %s configuration required\n", label)
			return exitConfiguration
		}
	}
	source, closeSource, err := newMarketEventSource(*name, cfg)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return exitConfiguration
	}
	defer closeSource()
	if *dsnEnv != "" && *name == marketevents.FinnhubEarnings && !*force {
		pool, err := krmovers.OpenPG(ctx, os.Getenv(*dsnEnv), *role)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return exitConfiguration
		}
		defer pool.Close()
		source.Reference = marketevents.PGStore{Pool: pool}
	}
	capture, err := source.Collect(ctx, slot, *force)
	encoder := json.NewEncoder(stdout)
	encoder.SetIndent("", "  ")
	if encodeErr := encoder.Encode(capture); encodeErr != nil {
		return exitFailed
	}
	if err != nil {
		fmt.Fprintln(stderr, err)
		return exitFailed
	}
	return exitOK
}

func runCompareMarketEvents(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("event-scheduler compare-market-events", flag.ContinueOnError)
	flags.SetOutput(stderr)
	file := flags.String("dry-run-file", "", "candidate dry-run JSON")
	dsnEnv := flags.String("python-dsn-env", "", "reference database DSN environment variable")
	role := flags.String("role", krmovers.DefaultRole, "reference database role")
	timeout := flags.Duration("timeout", 2*time.Minute, "reference read timeout")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitUsage
	}
	if *file == "" || *dsnEnv == "" || *timeout <= 0 || flags.NArg() != 0 {
		fmt.Fprintln(stderr, "compare-market-events: dry-run file and reference DSN environment name are required")
		return exitUsage
	}
	candidate, err := os.Open(*file)
	if err != nil {
		fmt.Fprintln(stderr, "compare-market-events: candidate file unreadable")
		return exitUsage
	}
	defer candidate.Close()
	var capture marketevents.Capture
	decoder := json.NewDecoder(candidate)
	decoder.DisallowUnknownFields()
	decoder.UseNumber()
	if err := decoder.Decode(&capture); err != nil || decoder.Decode(new(any)) != io.EOF {
		fmt.Fprintln(stderr, "compare-market-events: invalid candidate capture")
		return exitUsage
	}
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	pool, err := krmovers.OpenPG(ctx, os.Getenv(*dsnEnv), *role)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return exitConfiguration
	}
	defer pool.Close()
	report, err := (marketevents.PGStore{Pool: pool}).Compare(ctx, capture)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return exitFailed
	}
	encoder := json.NewEncoder(stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(report); err != nil {
		return exitFailed
	}
	if report.Parity {
		return exitOK
	}
	return exitDifference
}
