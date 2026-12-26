package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/mgh3326/fillwire/internal/eventscheduler"
	"github.com/mgh3326/fillwire/internal/exitcode"
	"github.com/mgh3326/fillwire/internal/krmarketdaily"
	"github.com/mgh3326/fillwire/internal/krmovers"
	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
)

func loadKRMarketCalendar(cfg eventscheduler.KRMarketDailyConfig) (krmarketdaily.Calendar, error) {
	data, err := os.ReadFile(cfg.CalendarFile)
	if err != nil {
		return krmarketdaily.Calendar{}, errors.New("KR market daily calendar file unreadable")
	}
	calendar, err := marketminute.LoadCalendar(data)
	if err != nil {
		return krmarketdaily.Calendar{}, errors.New("KR market daily calendar file invalid")
	}
	from, err := time.ParseInLocation(time.DateOnly, cfg.CalendarFrom, kst.Zone)
	if err != nil {
		return krmarketdaily.Calendar{}, err
	}
	to, err := time.ParseInLocation(time.DateOnly, cfg.CalendarTo, kst.Zone)
	if err != nil {
		return krmarketdaily.Calendar{}, err
	}
	return krmarketdaily.Calendar{Calendar: calendar, From: from, To: to}, nil
}

type krMarketDailyWriter interface {
	krmarketdaily.Writer
	CheckWriter(context.Context) error
	HasBreadthSlotGrant(context.Context) (bool, error)
}

func openKRMarketDailyWriter(ctx context.Context, cfg eventscheduler.RuntimeConfig) (krMarketDailyWriter, func(), error) {
	if cfg.WriterRole != krmovers.DefaultRole {
		return nil, nil, errors.New("KR market daily requires at_marketdata_writer")
	}
	pool, err := krmovers.OpenPG(ctx, os.Getenv(cfg.WriterDSNEnv), cfg.WriterRole)
	if err != nil {
		return nil, nil, err
	}
	return krmarketdaily.PGStore{Pool: pool}, pool.Close, nil
}

func buildKRMarketDailySpecs(ctx context.Context, runtime eventscheduler.RuntimeConfig, stderr io.Writer,
	openWriter func(context.Context, eventscheduler.RuntimeConfig) (krMarketDailyWriter, func(), error),
	setDisabled func(name, reason string),
) ([]eventscheduler.Spec, func(), error) {
	cfg := runtime.KRMarketDaily
	closeStore := func() {}
	if !cfg.Enabled {
		return nil, closeStore, nil
	}
	calendar, err := loadKRMarketCalendar(cfg)
	if err != nil {
		return nil, nil, err
	}
	var writer krMarketDailyWriter
	breadthAllowed := true
	if cfg.Write {
		writer, closeStore, err = openWriter(ctx, runtime)
		if err != nil {
			return nil, nil, err
		}
		if err := writer.CheckWriter(ctx); err != nil {
			closeStore()
			return nil, nil, err
		}
		breadthAllowed, err = writer.HasBreadthSlotGrant(ctx)
		if err != nil {
			closeStore()
			return nil, nil, errors.New("KR market daily: breadth slot grant check failed")
		}
		if !breadthAllowed {
			const reason = "kr_market_breadth SELECT 권한 없음 (hk 9652)"
			setDisabled("kr_market_daily_breadth", reason)
			fmt.Fprintln(stderr, "KR 시장 일일 breadth 수집 비활성:", reason)
		}
	}
	client := krmarketdaily.NewClient()
	var specs []eventscheduler.Spec
	for _, mode := range []string{krmarketdaily.Daily, krmarketdaily.Confirm, krmarketdaily.Intraday} {
		name := "kr_market_daily_" + mode
		skipBreadth := mode == krmarketdaily.Daily && !breadthAllowed
		if !cfg.Write {
			name += "_dry_run"
		} else if mode == krmarketdaily.Daily && breadthAllowed {
			// Only a run that collects breadth gets a new identity, so a slot
			// the base release completed without breadth stays open for
			// recovery. Runs without breadth keep the base release's key and
			// find its completions after an upgrade.
			name += "_with_breadth"
		}
		specs = append(specs, eventscheduler.Spec{
			Name: name, Interval: 24 * time.Hour,
			Source: &krmarketdaily.Source{Mode: mode, Enabled: true, Write: cfg.Write, Calendar: calendar, Provider: client, Writer: writer, SkipBreadth: skipBreadth},
		})
	}
	return specs, closeStore, nil
}

func runKRMarketDaily(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("event-scheduler kr-market-daily", flag.ContinueOnError)
	flags.SetOutput(stderr)
	mode := flags.String("mode", krmarketdaily.Daily, "daily, confirm or intraday")
	date := flags.String("date", "", "optional trade date (YYYY-MM-DD) for daily or confirm")
	config := flags.String("config", "event-scheduler.toml", "configuration file for calendar")
	slotRaw := flags.String("slot", "", "scheduled slot for a live dry-run capture (RFC3339)")
	flags.Bool("dry-run", false, "collect and print JSON without writing (default)")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitUsage
	}
	if flags.NArg() != 0 || (*mode != krmarketdaily.Daily && *mode != krmarketdaily.Confirm && *mode != krmarketdaily.Intraday) || (*mode == krmarketdaily.Intraday && *date != "") {
		fmt.Fprintln(stderr, "kr-market-daily: invalid mode or date")
		return exitUsage
	}
	var target time.Time
	if *date != "" {
		var err error
		target, err = time.ParseInLocation(time.DateOnly, *date, kst.Zone)
		if err != nil {
			fmt.Fprintln(stderr, "kr-market-daily: invalid date")
			return exitUsage
		}
	}
	data, err := os.ReadFile(*config)
	if err != nil {
		fmt.Fprintln(stderr, "kr-market-daily: configuration file unreadable")
		return exitConfiguration
	}
	runtime, err := eventscheduler.ParseConfig(data)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return exitConfiguration
	}
	calendar, err := loadKRMarketCalendar(runtime.KRMarketDaily)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return exitConfiguration
	}
	source := krmarketdaily.Source{Mode: *mode, Calendar: calendar, Provider: krmarketdaily.NewClient(), Enabled: true}
	now := time.Now().UTC()
	slot := now
	if *slotRaw != "" {
		var err error
		slot, err = time.Parse(time.RFC3339, *slotRaw)
		if err != nil || !source.NextPoll(slot.Add(-time.Nanosecond)).Equal(slot) ||
			now.Before(slot) || !now.Before(slot.Add(source.RecoveryWindow())) || *date != "" {
			fmt.Fprintln(stderr, "kr-market-daily: slot must be within its live scheduled window and cannot be used with --date")
			return exitUsage
		}
	}
	timeout := 5 * time.Minute
	if *mode == krmarketdaily.Intraday {
		timeout = 100 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var capture krmarketdaily.Capture
	if *slotRaw != "" {
		capture, err = source.CollectSlot(ctx, slot)
	} else {
		capture, err = source.Collect(ctx, slot, target)
	}
	if encodeErr := json.NewEncoder(stdout).Encode(capture); encodeErr != nil {
		fmt.Fprintln(stderr, encodeErr)
		return exitcode.Failure
	}
	if err != nil {
		fmt.Fprintln(stderr, err)
		return exitcode.Failure
	}
	return exitOK
}
