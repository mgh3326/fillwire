// Package chartapicmd is the chart read-through API command (hk 7490).
//
//	chart-api serve -enabled -listen 127.0.0.1:8793 [-write-mode dry|shadow|write]
//	chart-api compare -shadow rows.jsonl
//
// serve is off by default: without -enabled it reads and writes nothing. It
// listens only on a loopback address, every chart request needs the bearer
// token from -token-env, and the database DSN comes from -dsn-env (role
// at_marketdata_writer). The default write mode is dry: filled bars are
// answered but not written. compare checks a shadow JSONL against the rows
// auto_trader's Python writers stored for the same bars.
package chartapicmd

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"syscall"
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi"
	"github.com/mgh3326/fillwire/internal/chartapi/binancesrc"
	"github.com/mgh3326/fillwire/internal/chartapi/upbitsrc"
	"github.com/mgh3326/fillwire/internal/chartstore"
	"github.com/mgh3326/fillwire/internal/exitcode"
	"github.com/mgh3326/fillwire/internal/netpolicy"
	"github.com/mgh3326/fillwire/internal/ratebudget"
)

const (
	usage = "usage: chart-api serve -enabled [options] | chart-api compare -shadow FILE [options]\n"
	// ExitConfiguration matches fillwire's configuration refusal.
	ExitConfiguration = exitcode.Config
	// ExitDifferences is compare's answer when shadow and reference differ.
	ExitDifferences = exitcode.Attention

	defaultTokenEnv = "FILLWIRE_CHART_API_TOKEN"
	defaultDSNEnv   = "FILLWIRE_MARKETDATA_DSN"
	minTokenLength  = 16
)

// Run dispatches the subcommand.
func Run(args []string, stdout, stderr io.Writer) int {
	return run(args, stdout, stderr, os.Getenv)
}

func run(args []string, stdout, stderr io.Writer, getenv func(string) string) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, usage)
		return exitcode.Usage
	}
	switch args[0] {
	case "serve":
		return serve(args[1:], stdout, stderr, getenv)
	case "compare":
		return compare(args[1:], stdout, stderr, getenv)
	case "-h", "-help", "--help":
		fmt.Fprint(stdout, usage)
		return 0
	}
	fmt.Fprint(stderr, usage)
	return exitcode.Usage
}

type serveOptions struct {
	enabled       bool
	listen        string
	tokenEnv      string
	dsnEnv        string
	historyDSNEnv string
	noDB          bool
	writeMode     string
	writeMinutes  bool
	shadowOut     string
	maxWait       time.Duration
	fillTimeout   time.Duration
	maxFills      int
	upbitBaseURL  string
	upbitRate     float64
	upbitBurst    int

	binanceBaseURL string
	binanceRate    float64
	binanceBurst   int
	equityOptions
}

func parseServe(args []string, stderr io.Writer) (*serveOptions, error) {
	o := &serveOptions{}
	fs := flag.NewFlagSet("chart-api serve", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.BoolVar(&o.enabled, "enabled", false, "serve the chart API (default off)")
	fs.StringVar(&o.listen, "listen", "127.0.0.1:8793", "loopback listen address")
	fs.StringVar(&o.tokenEnv, "token-env", defaultTokenEnv, "environment variable holding the bearer token")
	fs.StringVar(&o.dsnEnv, "dsn-env", defaultDSNEnv, "environment variable holding the market-data Postgres DSN (role at_marketdata_writer)")
	fs.StringVar(&o.historyDSNEnv, "history-dsn-env", "", "environment variable holding the read-only research Postgres DSN")
	fs.BoolVar(&o.noDB, "no-db", false, "skip the operational database (dry or shadow only)")
	fs.StringVar(&o.writeMode, "write-mode", string(chartapi.WriteDry), "dry, shadow (append -shadow-out JSONL) or write (insert)")
	fs.BoolVar(&o.writeMinutes, "write-minutes", false, "in write mode also insert Upbit 1m bars; only after auto_trader's Python Upbit 1m collector is stopped (its upbit_rest_1m checkpoint stalls behind rows another source holds)")
	fs.StringVar(&o.shadowOut, "shadow-out", "", "JSONL path for -write-mode shadow")
	fs.DurationVar(&o.maxWait, "max-wait", chartapi.DefaultMaxWait, "longest a request waits for a fill before answering not_collected")
	fs.DurationVar(&o.fillTimeout, "fill-timeout", chartapi.DefaultFillTimeout, "longest one fill runs (it keeps writing after the request stops waiting)")
	fs.IntVar(&o.maxFills, "max-fills", chartapi.DefaultMaxConcurrentFills, "fills in flight across all series")
	fs.StringVar(&o.upbitBaseURL, "upbit-base-url", upbitsrc.DefaultBaseURL, "Upbit REST base URL (https, or loopback http)")
	fs.Float64Var(&o.upbitRate, "upbit-rate", 4, "Upbit candle requests per second this process may spend (the per-IP group limit is 10/s)")
	fs.IntVar(&o.upbitBurst, "upbit-burst", 4, "Upbit bucket capacity")
	fs.StringVar(&o.binanceBaseURL, "binance-base-url", binancesrc.DefaultBaseURL, "Binance spot REST base URL (https, or loopback http)")
	fs.Float64Var(&o.binanceRate, "binance-rate", 2, "Binance klines requests per second this process may spend (a 1000-bar request weighs 5 of the 6000/min per-IP limit)")
	fs.IntVar(&o.binanceBurst, "binance-burst", 2, "Binance bucket capacity")
	o.equityOptions.flags(fs)
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if fs.NArg() > 0 {
		return nil, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	return o, nil
}

type configError struct{ msg string }

func (e configError) Error() string { return e.msg }

func configf(format string, args ...any) error { return configError{fmt.Sprintf(format, args...)} }

// validateListen accepts only a loopback host with a port.
func validateListen(addr string) error {
	host, port, err := net.SplitHostPort(addr)
	if err != nil || port == "" {
		return configf("listen address %q must be host:port", addr)
	}
	if !netpolicy.IsLoopbackHost(host) {
		return configf("listen address %q is not loopback; the chart API serves this host only", addr)
	}
	return nil
}

func serve(args []string, stdout, stderr io.Writer, getenv func(string) string) int {
	o, err := parseServe(args, stderr)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		fmt.Fprint(stderr, usage)
		return exitcode.Usage
	}
	if !o.enabled {
		fmt.Fprintln(stdout, "chart-api: disabled (default off); nothing served")
		return 0
	}
	logger := slog.New(slog.NewTextHandler(stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	srv, cleanup, err := build(ctx, o, getenv, logger)
	if err != nil {
		fmt.Fprintf(stderr, "chart-api: %v\n", err)
		var cfgErr configError
		if errors.As(err, &cfgErr) {
			return ExitConfiguration
		}
		return exitcode.Failure
	}
	defer cleanup()

	listener, err := net.Listen("tcp", o.listen)
	if err != nil {
		fmt.Fprintf(stderr, "chart-api: listen: %v\n", err)
		return exitcode.Failure
	}
	logger.Info("chart API serving", "listen", listener.Addr().String(), "write_mode", o.writeMode, "db", !o.noDB)
	errs := make(chan error, 1)
	go func() { errs <- srv.Serve(listener) }()
	select {
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdown)
		return 0
	case err := <-errs:
		if errors.Is(err, http.ErrServerClosed) {
			return 0
		}
		fmt.Fprintf(stderr, "chart-api: serve: %v\n", err)
		return exitcode.Failure
	}
}

// build validates the options and wires the service. Every refusal is a
// configError (exit 78) except a failed database connection.
func build(ctx context.Context, o *serveOptions, getenv func(string) string, logger *slog.Logger) (*http.Server, func(), error) {
	return buildWithClock(ctx, o, getenv, logger, time.Now)
}

func buildWithClock(ctx context.Context, o *serveOptions, getenv func(string) string, logger *slog.Logger, now func() time.Time) (*http.Server, func(), error) {
	if err := validateListen(o.listen); err != nil {
		return nil, nil, err
	}
	mode, err := chartapi.ParseWriteMode(o.writeMode)
	if err != nil {
		return nil, nil, configf("%v", err)
	}
	token := getenv(o.tokenEnv)
	if len(token) < minTokenLength {
		return nil, nil, configf("%s must hold a bearer token of at least %d characters", o.tokenEnv, minTokenLength)
	}
	if err := upbitsrc.ValidateBaseURL(o.upbitBaseURL); err != nil {
		return nil, nil, configf("%v", err)
	}
	if err := binancesrc.ValidateBaseURL(o.binanceBaseURL); err != nil {
		return nil, nil, configf("%v", err)
	}
	if mode == chartapi.WriteShadow && o.shadowOut == "" {
		return nil, nil, configf("-write-mode shadow needs -shadow-out")
	}
	if mode != chartapi.WriteShadow && o.shadowOut != "" {
		return nil, nil, configf("-shadow-out is only for -write-mode shadow")
	}
	if o.writeMinutes && mode != chartapi.WriteDB {
		return nil, nil, configf("-write-minutes is only for -write-mode write")
	}
	if o.noDB && mode == chartapi.WriteDB {
		return nil, nil, configf("-write-mode write needs the database; drop -no-db")
	}
	if o.maxWait <= 0 || o.fillTimeout < o.maxWait || o.maxFills <= 0 {
		return nil, nil, configf("need 0 < -max-wait <= -fill-timeout and -max-fills > 0")
	}

	var historyDSN string
	if o.historyDSNEnv != "" {
		historyDSN = getenv(o.historyDSNEnv)
		if historyDSN == "" {
			return nil, nil, configf("%s is empty: -history-dsn-env needs a research DSN", o.historyDSNEnv)
		}
	}

	limiter, err := ratebudget.New(ratebudget.Config{
		// This process holds its own fixed share through -upbit-rate; the
		// research-share scaling is for KIS, so it is not applied twice.
		ResearchShare: 1,
		Providers: []ratebudget.Provider{
			upbitsrc.ProviderConfig(o.upbitRate, o.upbitBurst),
			binancesrc.ProviderConfig(o.binanceRate, o.binanceBurst),
		},
	})
	if err != nil {
		return nil, nil, configf("%v", err)
	}
	upbit := &upbitsrc.Client{BaseURL: o.upbitBaseURL, HTTP: upbitsrc.NewHTTPClient(), Budget: &chartapi.Budget{Limiter: limiter}}
	budget := &chartapi.Budget{Limiter: limiter}
	binance := &binancesrc.Client{BaseURL: o.binanceBaseURL, HTTP: binancesrc.NewHTTPClient(), Budget: budget}
	adapters := append(upbit.Adapters(), binance.Adapters()...)
	equity, calendar, err := o.equityOptions.adapters(getenv, now, o.fillTimeout)
	if err != nil {
		return nil, nil, configf("%v", err)
	}
	registry, err := chartapi.NewRegistry(append(adapters, equity...)...)
	if err != nil {
		return nil, nil, err
	}

	var closers []func()
	cleanup := func() {
		for i := len(closers) - 1; i >= 0; i-- {
			closers[i]()
		}
	}
	cfg := chartapi.Config{
		Registry:           registry,
		Now:                now,
		MaxWait:            o.maxWait,
		FillTimeout:        o.fillTimeout,
		MaxConcurrentFills: o.maxFills,
		Logger:             logger,
	}
	if !o.noDB {
		dsn := getenv(o.dsnEnv)
		if dsn == "" {
			return nil, nil, configf("%s is empty: the chart API reads the database first (or pass -no-db for a dry smoke run)", o.dsnEnv)
		}
		pg, pool, err := chartstore.Open(ctx, dsn, logger)
		if err != nil {
			return nil, nil, err
		}
		closers = append(closers, pool.Close)
		pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err = pool.Ping(pingCtx)
		cancel()
		if err != nil {
			cleanup()
			return nil, nil, fmt.Errorf("chartstore: ping: %w", err)
		}
		cfg.Store = pg
		if mode == chartapi.WriteDB {
			cfg.Writer = chartstore.DBWriter{PG: pg, Calendar: calendar}
			cfg.Writes = dbWrites(o.writeMinutes)
		}
	}
	if historyDSN != "" {
		history, pool, err := chartstore.OpenHistory(ctx, historyDSN)
		if err != nil {
			cleanup()
			return nil, nil, err
		}
		closers = append(closers, pool.Close)
		pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err = pool.Ping(pingCtx)
		cancel()
		if err != nil {
			cleanup()
			return nil, nil, errors.New("chartstore: history database ping failed")
		}
		cfg.History = history
	}

	if mode == chartapi.WriteShadow {
		shadow, err := chartstore.OpenShadow(o.shadowOut, nil)
		if err != nil {
			cleanup()
			return nil, nil, configf("%v", err)
		}
		closers = append(closers, func() { _ = shadow.Close() })
		cfg.Writer = shadow
	}
	svc, err := chartapi.New(cfg)
	if err != nil {
		cleanup()
		return nil, nil, configf("%v", err)
	}
	closers = append(closers, svc.Close)
	srv := &http.Server{
		Handler:           chartapi.Handler(svc, token),
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      o.maxWait + 10*time.Second,
		IdleTimeout:       60 * time.Second,
	}
	return srv, cleanup, nil
}

// dbWrites is the write-mode route filter. Upbit 1m bars stay dry unless
// -write-minutes: auto_trader's Python collector resumes from MAX(time) of its
// own upbit_rest_1m rows and inserts ON CONFLICT DO NOTHING, so minutes this
// API stored first under another source never advance that checkpoint, and it
// can replay the same occupied window forever. Shadow mode writes no table, so
// it records every route.
func dbWrites(writeMinutes bool) func(chartapi.Series) bool {
	return func(s chartapi.Series) bool {
		if s.Market == "crypto" && s.Venue == "upbit" && s.Interval == chartapi.Interval1m {
			return writeMinutes
		}
		return true
	}
}

// steps maps an interval to the bar width compare measures latency from.
var steps = map[chartapi.Interval]time.Duration{
	chartapi.Interval1m: time.Minute,
	chartapi.Interval1d: 24 * time.Hour,
}

func compare(args []string, stdout, stderr io.Writer, getenv func(string) string) int {
	fs := flag.NewFlagSet("chart-api compare", flag.ContinueOnError)
	fs.SetOutput(stderr)
	shadowPath := fs.String("shadow", "", "shadow JSONL written by serve -write-mode shadow")
	dsnEnv := fs.String("dsn-env", defaultDSNEnv, "environment variable holding the market-data Postgres DSN")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return exitcode.Usage
	}
	if *shadowPath == "" || fs.NArg() > 0 {
		fmt.Fprint(stderr, usage)
		return exitcode.Usage
	}
	f, err := os.Open(*shadowPath)
	if err != nil {
		fmt.Fprintf(stderr, "chart-api compare: %v\n", err)
		return exitcode.Failure
	}
	rows, err := chartstore.ReadShadow(f)
	_ = f.Close()
	if err != nil {
		fmt.Fprintf(stderr, "chart-api compare: %v\n", err)
		return exitcode.Failure
	}
	dsn := getenv(*dsnEnv)
	if dsn == "" {
		fmt.Fprintf(stderr, "chart-api compare: %s is empty\n", *dsnEnv)
		return ExitConfiguration
	}
	ctx := context.Background()
	pg, pool, err := chartstore.Open(ctx, dsn, slog.New(slog.NewTextHandler(stderr, nil)))
	if err != nil {
		fmt.Fprintf(stderr, "chart-api compare: %v\n", err)
		return exitcode.Failure
	}
	defer pool.Close()
	reports, err := compareAll(ctx, pg, rows)
	if err != nil {
		fmt.Fprintf(stderr, "chart-api compare: %v\n", err)
		return exitcode.Failure
	}
	enc := json.NewEncoder(stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(reports); err != nil {
		return exitcode.Failure
	}
	for _, r := range reports {
		if !r.OK() {
			return ExitDifferences
		}
	}
	return 0
}

func compareAll(ctx context.Context, store chartapi.Store, rows []chartstore.ShadowRow) ([]chartstore.CompareReport, error) {
	grouped, err := chartstore.GroupShadow(rows)
	if err != nil {
		return nil, err
	}
	series := make([]chartapi.Series, 0, len(grouped))
	for s := range grouped {
		series = append(series, s)
	}
	sort.Slice(series, func(i, j int) bool { return series[i].Key() < series[j].Key() })
	reports := make([]chartstore.CompareReport, 0, len(series))
	for _, s := range series {
		step, ok := steps[s.Interval]
		if !ok {
			return nil, fmt.Errorf("shadow series %s has an unknown interval", s.Key())
		}
		group := grouped[s]
		span, ok := group.Span(step)
		if !ok {
			continue
		}
		stored, err := store.Read(ctx, s, span)
		if err != nil {
			return nil, err
		}
		reports = append(reports, chartstore.Compare(s, group, stored.Bars, step))
	}
	return reports, nil
}
