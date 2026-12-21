// cmd/event-scheduler is the resident event-source poller and its offline
// parity compare command. See docs/event-scheduler.md.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/mgh3326/fillwire/internal/cryptonotices"
	"github.com/mgh3326/fillwire/internal/eventscheduler"
	"github.com/mgh3326/fillwire/internal/krmovers"
	"github.com/mgh3326/fillwire/internal/krnews"
	"github.com/mgh3326/fillwire/internal/krxofficialdaily"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/naverbudget"
	"github.com/mgh3326/fillwire/internal/usmovers"
)

const usage = `usage: event-scheduler [-config FILE]
       event-scheduler universe-replay -market kr|us|upbit -captures DIR -before FILE [options]
       event-scheduler compare -from RFC3339 -to RFC3339 -python-dsn-env NAME -go-dsn-env NAME [options]
       event-scheduler compare-news -from RFC3339 -to RFC3339 -python-dsn-env NAME -go-dsn-env NAME -role READ_ONLY_ROLE [options]
`

const (
	exitOK            = 0
	exitFailed        = 1
	exitUsage         = 2
	exitDifference    = 3
	exitConfiguration = 78
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) > 0 && args[0] == "universe-replay" {
		return runUniverseReplay(ctx, args[1:], stdout, stderr)
	}
	if len(args) > 0 && args[0] == "compare" {
		return runCompare(ctx, args[1:], stdout, stderr)
	}
	if len(args) > 0 && args[0] == "compare-news" {
		return runCompareNews(ctx, args[1:], stdout, stderr)
	}
	if len(args) > 0 && (args[0] == "-h" || args[0] == "-help" || args[0] == "--help" || args[0] == "help") {
		fmt.Fprint(stdout, usage)
		return exitOK
	}
	flags := flag.NewFlagSet("event-scheduler", flag.ContinueOnError)
	flags.SetOutput(stderr)
	configPath := flags.String("config", "event-scheduler.toml", "event-scheduler TOML configuration")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitUsage
	}
	if flags.NArg() != 0 {
		fmt.Fprint(stderr, usage)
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
	logger := slog.New(slog.NewJSONHandler(stderr, nil))
	scheduler, closeStores, code := buildScheduler(ctx, cfg, logger, stderr)
	if code != exitOK {
		return code
	}
	defer closeStores()

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	scheduler.SetDisabled("crypto_notices")
	scheduler.SetDisabled("us_movers")
	scheduler.SetDisabled("kr_news")
	scheduler.SetDisabled("krx_official_daily")
	configuredUniverses(cfg, scheduler.Scheduler)
	var specs []eventscheduler.Spec
	if cfg.CryptoNotices.Enabled {
		specs = append(specs, eventscheduler.Spec{
			Name:     "crypto_notices",
			Interval: cfg.CryptoNotices.Interval,
			Source:   scheduler.CryptoNotices,
		})
		// The disabled entry is replaced by register when Run starts.
	}
	if cfg.USMovers.Enabled {
		specs = append(specs, eventscheduler.Spec{Name: "us_movers", Interval: cfg.USMovers.Interval, Source: scheduler.USMovers})
	}
	if cfg.KRNews.Enabled {
		specs = append(specs, eventscheduler.Spec{Name: "kr_news", Interval: cfg.KRNews.Interval, Source: scheduler.KRNews})
	}
	if cfg.KRXOfficialDaily.Enabled {
		specs = append(specs, eventscheduler.Spec{Name: "krx_official_daily", Interval: 24 * time.Hour, Source: scheduler.KRXOfficialDaily})
	}
	specs = append(specs, scheduler.UniverseSpecs...)
	healthDone := make(chan error, 1)
	go func() { healthDone <- scheduler.Scheduler.ServeHealth(runCtx, cfg.HealthListen) }()
	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		scheduler.Scheduler.Run(runCtx, specs)
	}()
	select {
	case <-ctx.Done():
		cancel()
		<-runDone
		if err := <-healthDone; err != nil {
			fmt.Fprintln(stderr, err)
			return exitFailed
		}
		return exitOK
	case err := <-healthDone:
		cancel()
		<-runDone
		if err != nil {
			fmt.Fprintln(stderr, err)
			return exitFailed
		}
		return exitOK
	}
}

// wiredScheduler keeps the scheduler and the crypto source together.
type wiredScheduler struct {
	*eventscheduler.Scheduler
	CryptoNotices    eventscheduler.Source
	USMovers         eventscheduler.Source
	KRNews           eventscheduler.Source
	KRXOfficialDaily eventscheduler.Source
	UniverseSpecs    []eventscheduler.Spec
}

func buildScheduler(ctx context.Context, cfg eventscheduler.RuntimeConfig, logger *slog.Logger, stderr io.Writer) (*wiredScheduler, func(), int) {
	scheduler := eventscheduler.NewScheduler(nil, logger, nil)
	cleanup := func() {}
	universes := configuredUniverses(cfg, nil)
	if !cfg.CryptoNotices.Enabled && !cfg.USMovers.Enabled && !cfg.KRNews.Enabled && !cfg.KRXOfficialDaily.Enabled && len(universes) == 0 {
		return &wiredScheduler{Scheduler: scheduler}, cleanup, exitOK
	}
	checkpointDSN := os.Getenv(cfg.CheckpointDSNEnv)
	if strings.TrimSpace(checkpointDSN) == "" {
		fmt.Fprintf(stderr, "event-scheduler: %s is required for the checkpoint schema\n", cfg.CheckpointDSNEnv)
		return nil, nil, exitConfiguration
	}
	checkpointStore, err := eventscheduler.OpenCheckpointStore(ctx, checkpointDSN)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return nil, nil, exitConfiguration
	}
	var cleanupFns []func()
	cleanupFns = append(cleanupFns, checkpointStore.Close)
	var cryptoSource, usSource, newsSource, krxSource eventscheduler.Source
	naverGate := naverbudget.Default()
	if cfg.CryptoNotices.Enabled {
		writerDSN := os.Getenv(cfg.WriterDSNEnv)
		if strings.TrimSpace(writerDSN) == "" {
			cleanupFns[0]()
			fmt.Fprintf(stderr, "event-scheduler: %s is required for the market-data writer\n", cfg.WriterDSNEnv)
			return nil, nil, exitConfiguration
		}
		writer, err := cryptonotices.OpenPG(ctx, writerDSN, cfg.WriterRole)
		if err != nil {
			cleanupFns[0]()
			fmt.Fprintln(stderr, err)
			if errors.Is(err, cryptonotices.ErrDSN) || errors.Is(err, cryptonotices.ErrWrongRole) {
				return nil, nil, exitConfiguration
			}
			return nil, nil, exitFailed
		}
		client, err := cryptonotices.NewClient()
		if err != nil {
			writer.Close()
			cleanupFns[0]()
			fmt.Fprintln(stderr, "event-scheduler: provider rate budget configuration failed")
			return nil, nil, exitConfiguration
		}
		cryptoSource = cryptonotices.NewSource(client, writer, cfg.CryptoNotices.Pages, nil, logger)
		cleanupFns = append(cleanupFns, writer.Close)
	}
	if cfg.USMovers.Enabled {
		data, err := os.ReadFile(cfg.USMovers.CalendarFile)
		if err != nil {
			for _, fn := range cleanupFns {
				fn()
			}
			fmt.Fprintln(stderr, "event-scheduler: US movers calendar unreadable")
			return nil, nil, exitConfiguration
		}
		calendar, err := marketminute.LoadCalendar(data)
		if err != nil {
			for _, fn := range cleanupFns {
				fn()
			}
			fmt.Fprintln(stderr, "event-scheduler: US movers calendar invalid")
			return nil, nil, exitConfiguration
		}
		writerDSN := os.Getenv(cfg.WriterDSNEnv)
		if strings.TrimSpace(writerDSN) == "" {
			for _, fn := range cleanupFns {
				fn()
			}
			fmt.Fprintf(stderr, "event-scheduler: %s is required for the market-data writer\n", cfg.WriterDSNEnv)
			return nil, nil, exitConfiguration
		}
		writer, err := krmovers.OpenPG(ctx, writerDSN, cfg.WriterRole)
		if err != nil {
			for _, fn := range cleanupFns {
				fn()
			}
			fmt.Fprintln(stderr, err)
			return nil, nil, usMoversWriterExit(err)
		}
		usSource = &usmovers.Source{Calendar: calendar, DB: writer, Store: krmovers.NewStore(writer), RegularInterval: cfg.USMovers.Interval}
		cleanupFns = append(cleanupFns, writer.Close)
	}
	if cfg.KRNews.Enabled {
		if cfg.KRTargetsURL == "" {
			for _, fn := range cleanupFns {
				fn()
			}
			fmt.Fprintln(stderr, "event-scheduler: kr_targets_url is required for KR news source")
			return nil, nil, exitConfiguration
		}
		token := os.Getenv(cfg.KRTargetsTokenEnv)
		if strings.TrimSpace(token) == "" {
			for _, fn := range cleanupFns {
				fn()
			}
			fmt.Fprintf(stderr, "event-scheduler: %s is required for KR news targets\n", cfg.KRTargetsTokenEnv)
			return nil, nil, exitConfiguration
		}
		writerDSN := os.Getenv(cfg.WriterDSNEnv)
		pool, openErr := krmovers.OpenPG(ctx, writerDSN, cfg.WriterRole)
		if openErr != nil {
			for _, fn := range cleanupFns {
				fn()
			}
			fmt.Fprintln(stderr, openErr)
			return nil, nil, writerOpenExit(openErr)
		}
		store := krnews.NewPGStore(pool)
		targets := krnews.TargetAPI{URL: cfg.KRTargetsURL, Header: cfg.KRTargetsTokenHeader, Token: token}
		newsSource = &krnews.Source{Client: &krnews.HTTPClient{Gate: naverGate}, Store: store, Targets: targets}
		cleanupFns = append(cleanupFns, pool.Close)
	}
	if cfg.KRXOfficialDaily.Enabled {
		client, err := krxofficialdaily.NewClientFromEnv()
		if err != nil {
			for _, fn := range cleanupFns {
				fn()
			}
			fmt.Fprintln(stderr, "event-scheduler: KRX Open API auth key is required")
			return nil, nil, exitConfiguration
		}
		var writer *krxofficialdaily.PGStore
		if cfg.KRXOfficialDaily.Write {
			writerDSN := os.Getenv(cfg.WriterDSNEnv)
			writer, err = krxofficialdaily.OpenPG(ctx, writerDSN, cfg.WriterRole)
			if err != nil {
				for _, fn := range cleanupFns {
					fn()
				}
				fmt.Fprintln(stderr, "event-scheduler: KRX official daily writer unavailable")
				var coded interface{ Code() string }
				if errors.As(err, &coded) && (coded.Code() == "writer_dsn" || coded.Code() == "wrong_role") {
					return nil, nil, exitConfiguration
				}
				return nil, nil, exitFailed
			}
			cleanupFns = append(cleanupFns, writer.Close)
		}
		krxSource = &krxofficialdaily.Source{Fetcher: client, Store: writer, Write: cfg.KRXOfficialDaily.Write}
	}
	cleanup = func() {
		for _, fn := range cleanupFns {
			fn()
		}
	}
	universeSpecs, closeUniverse, code := buildUniverseSpecs(ctx, cfg, universes, stderr)
	if code != exitOK {
		cleanup()
		return nil, nil, code
	}
	cleanupFns = append(cleanupFns, closeUniverse)
	scheduler = eventscheduler.NewScheduler(checkpointStore, logger, nil)
	return &wiredScheduler{Scheduler: scheduler, CryptoNotices: cryptoSource, USMovers: usSource, KRNews: newsSource, KRXOfficialDaily: krxSource, UniverseSpecs: universeSpecs}, cleanup, exitOK
}

func usMoversWriterExit(err error) int {
	if errors.Is(err, krmovers.ErrDSN) || errors.Is(err, krmovers.ErrWrongRole) {
		return exitConfiguration
	}
	return exitFailed
}

func compareIdentityExit(err error) int {
	if errors.Is(err, krnews.ErrSameDatabase) {
		return exitConfiguration
	}
	return exitFailed
}

func writerOpenExit(err error) int {
	if errors.Is(err, krmovers.ErrDSN) || errors.Is(err, krmovers.ErrWrongRole) {
		return exitConfiguration
	}
	return exitFailed
}

func runCompareNews(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("event-scheduler compare-news", flag.ContinueOnError)
	flags.SetOutput(stderr)
	fromRaw := flags.String("from", "", "window start (RFC3339, inclusive)")
	toRaw := flags.String("to", "", "window end (RFC3339, exclusive)")
	pythonEnv := flags.String("python-dsn-env", "", "Python reference PostgreSQL DSN variable")
	goEnv := flags.String("go-dsn-env", "", "Go candidate PostgreSQL DSN variable")
	role := flags.String("role", "", "read-only role granted the comparison columns")
	timeout := flags.Duration("timeout", 2*time.Minute, "compare read timeout")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitUsage
	}
	if flags.NArg() != 0 || *fromRaw == "" || *toRaw == "" || *pythonEnv == "" || *goEnv == "" || *role == "" || *timeout <= 0 {
		fmt.Fprint(stderr, usage)
		return exitUsage
	}
	from, err := time.Parse(time.RFC3339Nano, *fromRaw)
	if err != nil {
		return exitUsage
	}
	to, err := time.Parse(time.RFC3339Nano, *toRaw)
	if err != nil || !to.After(from) {
		return exitUsage
	}
	pythonDSN, goDSN := os.Getenv(*pythonEnv), os.Getenv(*goEnv)
	if strings.TrimSpace(pythonDSN) == "" || strings.TrimSpace(goDSN) == "" {
		fmt.Fprintln(stderr, "event-scheduler compare-news: database DSN variable is unset")
		return exitConfiguration
	}
	readCtx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	reference, err := krmovers.OpenPG(readCtx, pythonDSN, *role)
	if err != nil {
		fmt.Fprintln(stderr, "event-scheduler compare-news: reference database connection failed")
		return writerOpenExit(err)
	}
	defer reference.Close()
	candidate, err := krmovers.OpenPG(readCtx, goDSN, *role)
	if err != nil {
		fmt.Fprintln(stderr, "event-scheduler compare-news: candidate database connection failed")
		return writerOpenExit(err)
	}
	defer candidate.Close()
	report, err := krnews.CompareDBs(readCtx, reference, candidate, krnews.CompareWindow{From: from.UTC(), To: to.UTC()})
	if err != nil {
		fmt.Fprintln(stderr, err)
		return compareIdentityExit(err)
	}
	encoded, err := krnews.EncodeCompareReport(report)
	if err != nil {
		return exitFailed
	}
	if _, err := stdout.Write(append(encoded, '\n')); err != nil {
		return exitFailed
	}
	if report.Parity {
		return exitOK
	}
	return exitDifference
}

func runCompare(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("event-scheduler compare", flag.ContinueOnError)
	flags.SetOutput(stderr)
	fromRaw := flags.String("from", "", "window start (RFC3339, inclusive)")
	toRaw := flags.String("to", "", "window end (RFC3339, exclusive)")
	pythonEnv := flags.String("python-dsn-env", "", "environment variable holding the Python-side PostgreSQL DSN")
	goEnv := flags.String("go-dsn-env", "", "environment variable holding the Go-side PostgreSQL DSN")
	role := flags.String("role", cryptonotices.DefaultRole, "database group role every connection runs as (SET ROLE)")
	sourcesRaw := flags.String("sources", cryptonotices.UpbitSource+","+cryptonotices.BithumbSource, "comma-separated notice sources")
	category := flags.String("category", cryptonotices.Category, "market_events category")
	market := flags.String("market", cryptonotices.Market, "market_events market")
	timeout := flags.Duration("timeout", 2*time.Minute, "compare read timeout")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitUsage
	}
	if flags.NArg() != 0 || *fromRaw == "" || *toRaw == "" || *pythonEnv == "" || *goEnv == "" || *timeout <= 0 {
		fmt.Fprint(stderr, usage)
		return exitUsage
	}
	from, err := time.Parse(time.RFC3339Nano, *fromRaw)
	if err != nil {
		fmt.Fprintln(stderr, "event-scheduler compare: -from must be RFC3339")
		return exitUsage
	}
	to, err := time.Parse(time.RFC3339Nano, *toRaw)
	if err != nil || !to.After(from) {
		fmt.Fprintln(stderr, "event-scheduler compare: -to must be RFC3339 after -from")
		return exitUsage
	}
	var sources []string
	seenSource := map[string]bool{}
	for _, raw := range strings.Split(*sourcesRaw, ",") {
		source := strings.TrimSpace(raw)
		if source != "" && !seenSource[source] {
			seenSource[source] = true
			sources = append(sources, source)
		}
	}
	if len(sources) == 0 || *category == "" || *market == "" {
		fmt.Fprint(stderr, usage)
		return exitUsage
	}
	pythonDSN := os.Getenv(*pythonEnv)
	if strings.TrimSpace(pythonDSN) == "" {
		fmt.Fprintf(stderr, "event-scheduler compare: %s is unset\n", *pythonEnv)
		return exitConfiguration
	}
	goDSN := os.Getenv(*goEnv)
	if strings.TrimSpace(goDSN) == "" {
		fmt.Fprintf(stderr, "event-scheduler compare: %s is unset\n", *goEnv)
		return exitConfiguration
	}
	readCtx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	pythonStore, err := cryptonotices.OpenPG(readCtx, pythonDSN, *role)
	if err != nil {
		fmt.Fprintln(stderr, "event-scheduler compare: python database connection failed")
		if errors.Is(err, cryptonotices.ErrDSN) || errors.Is(err, cryptonotices.ErrWrongRole) {
			return exitConfiguration
		}
		return exitFailed
	}
	defer pythonStore.Close()
	goStore, err := cryptonotices.OpenPG(readCtx, goDSN, *role)
	if err != nil {
		fmt.Fprintln(stderr, "event-scheduler compare: go database connection failed")
		if errors.Is(err, cryptonotices.ErrDSN) || errors.Is(err, cryptonotices.ErrWrongRole) {
			return exitConfiguration
		}
		return exitFailed
	}
	defer goStore.Close()
	if err := krnews.EnsureDistinctDatabases(readCtx, pythonStore.Pool(), goStore.Pool()); err != nil {
		fmt.Fprintln(stderr, err)
		return compareIdentityExit(err)
	}
	window := cryptonotices.Window{From: from.UTC(), To: to.UTC()}
	pythonConn, err := pythonStore.Pool().Acquire(readCtx)
	if err != nil {
		fmt.Fprintln(stderr, "event-scheduler compare: python database connection failed")
		return exitFailed
	}
	pythonReader, err := cryptonotices.OpenWindowReader(readCtx, pythonConn.Conn())
	if err != nil {
		pythonConn.Release()
		fmt.Fprintln(stderr, "event-scheduler compare: python database snapshot failed")
		return exitFailed
	}
	goConn, err := goStore.Pool().Acquire(readCtx)
	if err != nil {
		pythonReader.Close(readCtx)
		pythonConn.Release()
		fmt.Fprintln(stderr, "event-scheduler compare: go database connection failed")
		return exitFailed
	}
	if err := krnews.EnsureDistinctConnections(readCtx, pythonConn.Conn(), goConn.Conn()); err != nil {
		goConn.Release()
		pythonReader.Close(readCtx)
		pythonConn.Release()
		fmt.Fprintln(stderr, err)
		return compareIdentityExit(err)
	}
	goReader, err := cryptonotices.OpenWindowReader(readCtx, goConn.Conn())
	if err != nil {
		goConn.Release()
		pythonReader.Close(readCtx)
		pythonConn.Release()
		fmt.Fprintln(stderr, "event-scheduler compare: go database snapshot failed")
		return exitFailed
	}
	defer func() {
		pythonReader.Close(readCtx)
		goReader.Close(readCtx)
		goConn.Release()
		pythonConn.Release()
	}()
	pythonKeys, pythonCounts, err := pythonReader.EligibleKeys(readCtx, sources, *category, *market, window)
	if err != nil {
		fmt.Fprintln(stderr, "event-scheduler compare: python database read failed")
		return exitFailed
	}
	goKeys, goCounts, err := goReader.EligibleKeys(readCtx, sources, *category, *market, window)
	if err != nil {
		fmt.Fprintln(stderr, "event-scheduler compare: go database read failed")
		return exitFailed
	}
	seen := map[cryptonotices.RowKey]bool{}
	union := make([]cryptonotices.RowKey, 0, len(pythonKeys)+len(goKeys))
	for _, key := range append(pythonKeys, goKeys...) {
		if !seen[key] {
			seen[key] = true
			union = append(union, key)
		}
	}
	sort.Slice(union, func(i, j int) bool {
		a, b := union[i], union[j]
		if a.Source != b.Source {
			return a.Source < b.Source
		}
		if a.Category != b.Category {
			return a.Category < b.Category
		}
		if a.Market != b.Market {
			return a.Market < b.Market
		}
		return a.SourceEventID < b.SourceEventID
	})
	pythonRows, err := pythonReader.LoadKeys(readCtx, union)
	if err != nil {
		fmt.Fprintln(stderr, "event-scheduler compare: python database read failed")
		return exitFailed
	}
	goRows, err := goReader.LoadKeys(readCtx, union)
	if err != nil {
		fmt.Fprintln(stderr, "event-scheduler compare: go database read failed")
		return exitFailed
	}
	report := cryptonotices.Compare(pythonRows, goRows)
	report.Window = window
	report.Sources = sources
	cryptonotices.ApplyCoverage(&report, sources, pythonCounts, goCounts)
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
