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
	"github.com/mgh3326/fillwire/internal/fnguide"
	"github.com/mgh3326/fillwire/internal/krmovers"
	"github.com/mgh3326/fillwire/internal/krnews"
)

const fnGuideConsensusDryRunUsage = `usage: event-scheduler fnguide-consensus-dry-run [-config FILE]`

// runFnGuideConsensusDryRun is the manual capture lever. It deliberately has
// no -write flag: the resident scheduler owns writes after the separate
// enabled/write opt-in, while this command proves parsing and summarizes what
// was seen without opening a write transaction.
func runFnGuideConsensusDryRun(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("event-scheduler fnguide-consensus-dry-run", flag.ContinueOnError)
	flags.SetOutput(stderr)
	configPath := flags.String("config", "event-scheduler.toml", "event-scheduler TOML configuration")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitUsage
	}
	if flags.NArg() != 0 {
		fmt.Fprintln(stderr, fnGuideConsensusDryRunUsage)
		return exitUsage
	}
	contents, err := os.ReadFile(*configPath)
	if err != nil {
		fmt.Fprintln(stderr, "event-scheduler: configuration file unreadable")
		return exitConfiguration
	}
	cfg, err := eventscheduler.ParseConfig(contents)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return exitConfiguration
	}
	dsn := os.Getenv(cfg.WriterDSNEnv)
	if strings.TrimSpace(dsn) == "" {
		fmt.Fprintf(stderr, "event-scheduler: %s is required for the FnGuide universe read\n", cfg.WriterDSNEnv)
		return exitConfiguration
	}
	store, err := fnguide.OpenPG(ctx, dsn, cfg.WriterRole)
	if err != nil {
		fmt.Fprintln(stderr, "event-scheduler: FnGuide universe read unavailable")
		if errors.Is(err, fnguide.ErrDSN) || errors.Is(err, fnguide.ErrWrongRole) || errors.Is(err, fnguide.ErrMissingPrivilege) {
			return exitConfiguration
		}
		return exitFailed
	}
	defer store.Close()
	now := time.Now().UTC()
	pollCtx := eventscheduler.WithScheduledSlot(ctx, now)
	source := &fnguide.Source{Store: store, Fetcher: fnguide.NewClient(), Write: false}
	_, summary, err := source.Poll(pollCtx, nil)
	if summary != nil {
		encoder := json.NewEncoder(stdout)
		encoder.SetIndent("", "  ")
		encoder.SetEscapeHTML(false)
		if encodeErr := encoder.Encode(summary); encodeErr != nil {
			return exitFailed
		}
	}
	if err != nil {
		fmt.Fprintln(stderr, err)
	}
	return fnGuideConsensusDryRunExit(summary, err)
}

func fnGuideConsensusDryRunExit(summary any, err error) int {
	if err != nil {
		return exitFailed
	}
	if value, ok := summary.(fnguide.Summary); ok && value.FailureCount > 0 {
		return exitDifference
	}
	return exitOK
}

const compareFnGuideConsensusUsage = `usage: event-scheduler compare-fnguide-consensus -from RFC3339 -to RFC3339 -python-dsn-env NAME -go-dsn-env NAME -role READ_ONLY_ROLE [-expected-universe FILE]`

// runCompareFnGuideConsensus compares two database snapshots. The role must
// be read-only and granted the comparison columns; unlike the writer path it
// never opens the market-data writer role.
func runCompareFnGuideConsensus(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("event-scheduler compare-fnguide-consensus", flag.ContinueOnError)
	flags.SetOutput(stderr)
	fromRaw := flags.String("from", "", "window start (RFC3339)")
	toRaw := flags.String("to", "", "window end (RFC3339)")
	pythonEnv := flags.String("python-dsn-env", "", "environment variable containing the auto_trader reference DSN")
	goEnv := flags.String("go-dsn-env", "", "environment variable containing the Go candidate DSN")
	role := flags.String("role", "", "AT read-only role")
	expectedPath := flags.String("expected-universe", "", "JSON mapping each KST collection date to expected symbols")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitUsage
	}
	fromDate, toDate, windowErr := investorFlowDateWindow(*fromRaw, *toRaw)
	if flags.NArg() != 0 || windowErr != nil || strings.TrimSpace(*pythonEnv) == "" || strings.TrimSpace(*goEnv) == "" || strings.TrimSpace(*role) == "" {
		fmt.Fprintln(stderr, compareFnGuideConsensusUsage)
		return exitUsage
	}
	window := fnguide.CompareWindow{FromDate: fromDate, ToDate: toDate}
	if *expectedPath != "" {
		data, err := os.ReadFile(*expectedPath)
		if err == nil {
			window.ExpectedSymbols, err = fnguide.ParseExpectedUniverse(data)
		}
		if err != nil {
			fmt.Fprintln(stderr, "event-scheduler compare-fnguide-consensus: invalid expected universe file")
			return exitConfiguration
		}
	}
	pythonDSN := os.Getenv(*pythonEnv)
	if strings.TrimSpace(pythonDSN) == "" {
		fmt.Fprintf(stderr, "event-scheduler compare-fnguide-consensus: %s is unset\n", *pythonEnv)
		return exitConfiguration
	}
	goDSN := os.Getenv(*goEnv)
	if strings.TrimSpace(goDSN) == "" {
		fmt.Fprintf(stderr, "event-scheduler compare-fnguide-consensus: %s is unset\n", *goEnv)
		return exitConfiguration
	}
	reference, err := krmovers.OpenPG(ctx, pythonDSN, *role)
	if err != nil {
		fmt.Fprintln(stderr, "event-scheduler compare-fnguide-consensus: reference database connection failed")
		return writerOpenExit(err)
	}
	defer reference.Close()
	candidate, err := krmovers.OpenPG(ctx, goDSN, *role)
	if err != nil {
		fmt.Fprintln(stderr, "event-scheduler compare-fnguide-consensus: candidate database connection failed")
		return writerOpenExit(err)
	}
	defer candidate.Close()
	if err := krnews.EnsureDistinctDatabases(ctx, reference, candidate); err != nil {
		fmt.Fprintln(stderr, err)
		return compareIdentityExit(err)
	}
	report, err := fnguide.CompareDBs(ctx, reference, candidate, window)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return exitFailed
	}
	encoder := json.NewEncoder(stdout)
	encoder.SetIndent("", "  ")
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(report); err != nil {
		return exitFailed
	}
	if report.Parity {
		return exitOK
	}
	return exitDifference
}
