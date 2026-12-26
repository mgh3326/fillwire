// Package dailycandlecmd is `fillwire daily-candles` (hk 7495): the daily
// candle writer that replaces auto_trader's at-batch2-daily-candles-{kr,us,
// crypto} Dagu sync, and the compare tool for the parallel run.
//
//	fillwire daily-candles sync -market kr -mode shadow -out kr.jsonl
//	fillwire daily-candles sync -market kr -mode write
//	fillwire daily-candles compare -market kr -shadow kr.jsonl
//
// sync is off unless -mode is dry, shadow or write. With -out (a
// directory), each run publishes its own file <market>-<run_id>.jsonl: its
// bars, then its run record (attempted targets, failures, status). compare
// reads one such file and judges it against the exchange calendar. Exit codes follow
// scripts/sync_daily_candles.py: 0 every target synced, 3 partial (attention),
// 1 job failed; 78 refuses a configuration. compare prints a quality report
// and exits 0 when fillwire's run is complete (run ok, no failed target, every
// expected bar present), 3 when it is not, 1 when it could not compare.
// Differences from the Python-written rows are reported, not failures.
//
// The database DSN, KIS app key and secret and the gatewayd credential are
// read from environment variables named by flags; their values are never
// printed. The command links no order, ledger or token-issuance code.
package dailycandlecmd

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/mgh3326/fillwire/internal/dailycandle"
	"github.com/mgh3326/fillwire/internal/exitcode"
	"github.com/mgh3326/fillwire/internal/jsonx"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/netpolicy"
	"github.com/mgh3326/fillwire/internal/quote"
	"github.com/mgh3326/fillwire/internal/tokenfetch"
	"github.com/redis/go-redis/v9"
)

const (
	usage = `usage: fillwire daily-candles sync -market kr|us|crypto|binance-usdm -mode off|dry|shadow|write [options]
       fillwire daily-candles compare -market kr|us|crypto|binance-usdm -shadow FILE [options]
`
	// ExitConfiguration matches fillwire's configuration refusal.
	ExitConfiguration = exitcode.Config
	exitFailed        = exitcode.Failure
	exitAttention     = exitcode.Attention
	// DefaultDSNEnv names the at_marketdata_writer DSN.
	DefaultDSNEnv = "FILLWIRE_MARKETDATA_DSN"
)

// Run dispatches the subcommand.
func Run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, usage)
		return exitcode.Usage
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	switch args[0] {
	case "sync":
		return runSync(ctx, args[1:], stdout, stderr, openStore)
	case "compare":
		return runCompare(ctx, args[1:], stdout, stderr, openStore)
	case "-h", "-help", "--help":
		fmt.Fprint(stdout, usage)
		return 0
	}
	fmt.Fprint(stderr, usage)
	return exitcode.Usage
}

type storeOpener func(ctx context.Context, dsnEnv string) (dailycandle.Store, error)

func openStore(ctx context.Context, dsnEnv string) (dailycandle.Store, error) {
	dsn := os.Getenv(dsnEnv)
	if dsn == "" {
		return nil, fmt.Errorf("database DSN environment variable %s is unset", dsnEnv)
	}
	return dailycandle.OpenPG(ctx, dsn)
}

type syncOptions struct {
	market   string
	mode     string
	out      string
	dsnEnv   string
	universe string
	targets  string
	horizon  int
	kisHost  string
	kisRate  float64
	appKey   string
	appSec   string

	tossToken     string
	tossTokenKey  string
	tossRate      float64
	tossShare     float64
	redisURLEnv   string
	gatewaydURL   string
	gatewaydToken string
	upbitHost     string
	yahooHost     string
	usdmHost      string
	maxSymbols    int
}

func parseSync(args []string, stderr io.Writer) (*syncOptions, error) {
	opts := &syncOptions{}
	flags := flag.NewFlagSet("daily-candles sync", flag.ContinueOnError)
	flags.SetOutput(stderr)
	flags.StringVar(&opts.market, "market", "", "kr, us, crypto or binance-usdm (one market per run)")
	flags.StringVar(&opts.mode, "mode", string(dailycandle.ModeOff), "off (default), dry, shadow (JSONL) or write (database insert)")
	flags.StringVar(&opts.out, "out", "", "existing directory for this run's JSONL file <market>-<run_id>.jsonl (required for shadow; optional for write)")
	flags.StringVar(&opts.dsnEnv, "dsn-env", DefaultDSNEnv, "environment variable holding the at_marketdata_writer DSN")
	flags.StringVar(&opts.universe, "universe", "", "db (active rows of the market's universe table; default for kr, us, crypto), exchange (binance-usdm default: the -max-symbols largest trading USDT perpetuals by 24h quote volume) or none")
	flags.StringVar(&opts.targets, "targets", "", "JSON {\"targets\":[{market,symbol,partition}]} unioned with the universe (held symbols)")
	flags.IntVar(&opts.horizon, "horizon", 0, "bars per symbol (DAILY_CANDLE_SYNC_BARS_*; default 10, 1..400). binance-usdm: the klines limit, in-progress day included (default 100, 1..100)")
	flags.StringVar(&opts.kisHost, "kis-host", dailycandle.KISLiveHost, "KIS REST host")
	flags.Float64Var(&opts.kisRate, "kis-rate", 10, "KIS requests per second for this process")
	flags.StringVar(&opts.appKey, "app-key-env", "KIS_APP_KEY", "environment variable holding the KIS app key")
	flags.StringVar(&opts.appSec, "app-secret-env", "KIS_APP_SECRET", "environment variable holding the KIS app secret")
	flags.StringVar(&opts.tossToken, "toss-token-source", "none", "none (US Toss lane off), redis (cached token) or gatewayd-fetch")
	flags.StringVar(&opts.tossTokenKey, "toss-token-key", "", "Redis key toss:oauth:<16 hex>:access_token for -toss-token-source redis")
	flags.Float64Var(&opts.tossRate, "toss-rate", 5, "Toss MARKET_DATA_CHART group requests per second (ratebudget)")
	flags.Float64Var(&opts.tossShare, "toss-share", 1, "fixed share of the Toss group budget this process may use, (0,1]")
	flags.StringVar(&opts.redisURLEnv, "redis-url-env", "REDIS_URL", "environment variable holding the Redis URL of the token caches")
	flags.StringVar(&opts.gatewaydURL, "gatewayd-url", "", "gatewayd base URL for gatewayd-fetch token sources")
	flags.StringVar(&opts.gatewaydToken, "gatewayd-token-env", "", "environment variable holding the gatewayd credential")
	flags.StringVar(&opts.upbitHost, "upbit-host", dailycandle.UpbitHost, "Upbit REST host")
	flags.StringVar(&opts.yahooHost, "yahoo-host", dailycandle.YahooHost, "Yahoo chart API host")
	flags.StringVar(&opts.usdmHost, "usdm-host", dailycandle.USDMHost, "binance-usdm public data host; only "+dailycandle.USDMHost+" (or loopback http)")
	flags.IntVar(&opts.maxSymbols, "max-symbols", dailycandle.USDMDefaultMaxSymbols, "binance-usdm -universe exchange: how many of the largest USDT perpetuals")
	if err := flags.Parse(args); err != nil {
		return nil, err
	}
	return opts, nil
}

func runSync(ctx context.Context, args []string, stdout, stderr io.Writer, open storeOpener) int {
	opts, err := parseSync(args, stderr)
	if err != nil {
		return exitcode.Usage
	}
	mode := dailycandle.Mode(opts.mode)
	if mode == dailycandle.ModeOff {
		fmt.Fprintln(stdout, "daily-candles: disabled (default off); nothing fetched")
		return 0
	}
	refuse := func(format string, values ...any) int {
		fmt.Fprintf(stderr, "daily-candles: "+format+"\n", values...)
		return ExitConfiguration
	}
	market, err := dailycandle.ParseMarket(opts.market)
	if err != nil {
		return refuse("%v", err)
	}
	switch mode {
	case dailycandle.ModeDry, dailycandle.ModeShadow, dailycandle.ModeWrite:
	default:
		return refuse("mode must be off, dry, shadow or write")
	}
	if mode == dailycandle.ModeShadow && opts.out == "" {
		return refuse("shadow mode needs -out")
	}
	usdm := market == dailycandle.MarketBinanceUSDM
	if opts.horizon == 0 {
		opts.horizon = dailycandle.DefaultHorizon
		if usdm {
			opts.horizon = dailycandle.USDMDefaultLimit
		}
	}
	if usdm && (opts.horizon < 1 || opts.horizon > dailycandle.USDMMaxLimit) {
		return refuse("binance-usdm horizon must be 1..%d", dailycandle.USDMMaxLimit)
	}
	if opts.horizon < 1 || opts.horizon > 400 {
		return refuse("horizon must be 1..400")
	}
	if opts.universe == "" {
		opts.universe = "db"
		if usdm {
			opts.universe = "exchange"
		}
	}
	switch {
	case usdm && opts.universe != "exchange" && opts.universe != "none":
		return refuse("binance-usdm universe must be exchange or none")
	case !usdm && opts.universe != "db" && opts.universe != "none":
		return refuse("universe must be db or none")
	}
	if usdm && opts.maxSymbols <= 0 {
		return refuse("max-symbols must be positive")
	}
	if err := dailycandle.ValidateUSDMHost(opts.usdmHost); err != nil {
		return refuse("%v", err)
	}
	extra, err := loadTargets(opts.targets, market)
	if err != nil {
		return refuse("%v", err)
	}
	if opts.universe == "none" && len(extra) == 0 {
		return refuse("-universe none needs -targets")
	}
	for _, host := range []string{opts.kisHost, opts.upbitHost, opts.yahooHost} {
		if err := dailycandle.ValidateHost(host); err != nil {
			return refuse("%v", err)
		}
	}

	cfg := dailycandle.Config{Market: market, Mode: mode, Horizon: opts.horizon}
	var closers []func()
	defer func() {
		for index := len(closers) - 1; index >= 0; index-- {
			closers[index]()
		}
	}()
	if market == dailycandle.MarketKR || market == dailycandle.MarketUS {
		kis, closeKIS, err := newKIS(opts)
		if err != nil {
			return refuse("%v", err)
		}
		closers = append(closers, closeKIS)
		cfg.KIS = kis
		toss, closeToss, err := newToss(opts)
		if err != nil {
			return refuse("%v", err)
		}
		closers = append(closers, closeToss)
		if toss != nil {
			cfg.Toss = toss
		}
		cfg.Yahoo = &dailycandle.YahooClient{Host: opts.yahooHost}
	} else if !usdm {
		cfg.Upbit = &dailycandle.UpbitClient{Host: opts.upbitHost, Limiter: dailycandle.NewLimiter(dailycandle.UpbitPaceRate)}
	}

	// Every run has an id, printed in the summary, so a scheduled check can
	// compare exactly that run (-run-id). With -out, every exit after this
	// point closes the run with a record, a failed one included, so an
	// interrupted occurrence is never mistaken for the previous good run.
	runID := uuid.NewString()
	startedAt := time.Now().UTC()
	var usdmClient *dailycandle.USDMClient
	if usdm {
		// The closed-bar cutoff is the run's start, as the collector's now.
		usdmClient = &dailycandle.USDMClient{Host: opts.usdmHost, Cutoff: startedAt,
			Limiter: dailycandle.NewLimiter(dailycandle.USDMRate)}
		cfg.USDM = usdmClient
		cfg.USDMTradable = map[string]string{}
	}
	// -out names a directory. Each run writes its own file with O_EXCL,
	// <market>-<run_id>.jsonl.partial, and publishes it by fsync and rename
	// to .jsonl when the run record is written. No two runs share a file or
	// an offset, and a run that dies leaves only a .partial file, which
	// compare refuses.
	var (
		sink      *dailycandle.JSONLSink
		outFile   *os.File
		partial   string
		published string
	)
	if opts.out != "" {
		info, err := os.Stat(opts.out)
		if err != nil || !info.IsDir() {
			return refuse("-out must be an existing directory")
		}
		published = filepath.Join(opts.out, string(market)+"-"+runID+".jsonl")
		partial = published + ".partial"
		outFile, err = os.OpenFile(partial, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
		if err != nil {
			return refuse("JSONL output is not writable")
		}
		closers = append(closers, func() { outFile.Close() })
		sink = dailycandle.NewJSONLSink(outFile, runID)
		cfg.Sink = sink
	}
	publish := func(record dailycandle.RunRecord) error {
		if err := sink.WriteRun(record); err != nil {
			return err
		}
		if err := sink.Flush(); err != nil {
			return err
		}
		if err := outFile.Sync(); err != nil {
			return err
		}
		if err := outFile.Close(); err != nil {
			return err
		}
		return os.Rename(partial, published)
	}
	finish := func(summary dailycandle.Summary, targets []dailycandle.Target, runErr error) int {
		summary.RunID = runID
		if runErr != nil {
			summary.Status = "failed"
		}
		if sink != nil {
			// The run record lists every attempted target, so compare can
			// look up the stored side of a target that failed or produced no
			// bar.
			record := dailycandle.RunRecord{
				Market: market, Mode: mode, StartedAt: startedAt, FinishedAt: time.Now().UTC(),
				Status: summary.Status, Targets: targets, FailedSymbols: summary.FailedSymbols,
				RowsKept: summary.RowsKept,
			}
			if runErr != nil {
				record.JobError = dailycandle.ErrorClass(runErr)
			}
			if err := publish(record); err != nil {
				if runErr == nil {
					runErr = errors.New("JSONL output could not be published")
				}
				summary.Status = "failed"
			} else {
				summary.OutFile = published
			}
		}
		encoded, _ := json.Marshal(summary)
		fmt.Fprintln(stdout, string(encoded))
		if runErr != nil {
			fmt.Fprintf(stderr, "daily-candles: job failed: %s\n", dailycandle.ErrorClass(runErr))
			return exitFailed
		}
		return summary.ExitCode()
	}
	failed := func(err error) int {
		return finish(dailycandle.Summary{Market: market, Mode: mode, FailedSymbols: []dailycandle.Failure{}}, extra, err)
	}

	var store dailycandle.Store
	if opts.universe == "db" || mode == dailycandle.ModeWrite {
		store, err = open(ctx, opts.dsnEnv)
		if err != nil {
			fmt.Fprintf(stderr, "daily-candles: %v\n", err)
			return failed(dailycandle.ErrDatabaseUnavailable)
		}
		closers = append(closers, store.Close)
	}
	if mode == dailycandle.ModeWrite {
		cfg.Store = store
	}
	runner, err := dailycandle.NewRunner(cfg)
	if err != nil {
		return refuse("%v", err)
	}

	targets := extra
	if usdm {
		// exchangeInfo (and for -universe exchange the 24h ticker) decides
		// the universe and which requested symbols are tradable; a failed
		// read fails the job, as it does the collector.
		tradable, selected, err := dailycandle.ResolveUSDM(ctx, usdmClient, opts.universe == "exchange", opts.maxSymbols)
		if err != nil {
			fmt.Fprintf(stderr, "daily-candles: binance-usdm universe read failed: %s\n", dailycandle.ErrorClass(err))
			return failed(err)
		}
		// The runner holds this map from NewRunner on; fill it in place.
		maps.Copy(cfg.USDMTradable, tradable)
		targets = Union(selected, extra)
	}
	if opts.universe == "db" {
		universe, err := store.Universe(ctx, market)
		if err != nil {
			fmt.Fprintf(stderr, "daily-candles: universe read failed\n")
			return failed(dailycandle.ErrDatabaseUnavailable)
		}
		targets = Union(universe, extra)
	}
	summary, runErr := runner.Run(ctx, targets)
	return finish(summary, targets, runErr)
}

// Union adds extra targets the universe lacks, as the Python holdings union
// does: a symbol already in the universe keeps the universe's partition.
func Union(universe, extra []dailycandle.Target) []dailycandle.Target {
	seen := map[string]bool{}
	out := make([]dailycandle.Target, 0, len(universe)+len(extra))
	for _, target := range universe {
		if !seen[target.Symbol] {
			seen[target.Symbol] = true
			out = append(out, target)
		}
	}
	for _, target := range extra {
		if !seen[target.Symbol] {
			seen[target.Symbol] = true
			out = append(out, target)
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Symbol < out[j].Symbol })
	return out
}

type targetsFile struct {
	Targets []dailycandle.Target `json:"targets"`
}

func loadTargets(path string, market dailycandle.Market) ([]dailycandle.Target, error) {
	if path == "" {
		return nil, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, errors.New("target list unreadable")
	}
	var file targetsFile
	if err := jsonx.DecodeStrict(data, &file); err != nil {
		return nil, errors.New("target list is not valid JSON with a targets array")
	}
	for _, target := range file.Targets {
		if target.Market != market {
			return nil, errors.New("target list mixes markets; one market per run")
		}
		if err := target.Validate(); err != nil {
			return nil, fmt.Errorf("target %s: %v", target.Symbol, err)
		}
	}
	return file.Targets, nil
}

func redisClient(opts *syncOptions) (*redis.Client, error) {
	raw := os.Getenv(opts.redisURLEnv)
	if raw == "" {
		return nil, fmt.Errorf("Redis URL environment variable %s is unset", opts.redisURLEnv)
	}
	if err := netpolicy.ValidateRedisURL(raw); err != nil {
		return nil, err
	}
	parsed, err := redis.ParseURL(raw)
	if err != nil {
		return nil, errors.New("redis URL is invalid")
	}
	return redis.NewClient(parsed), nil
}

func gatewayd(opts *syncOptions) (*tokenfetch.Client, error) {
	if opts.gatewaydURL == "" || opts.gatewaydToken == "" {
		return nil, errors.New("gatewayd-fetch needs -gatewayd-url and -gatewayd-token-env")
	}
	credential := os.Getenv(opts.gatewaydToken)
	if credential == "" {
		return nil, errors.New("gatewayd credential environment variable is unset")
	}
	client, err := tokenfetch.NewClient(opts.gatewaydURL, credential)
	if err != nil {
		return nil, errors.New("gatewayd URL is invalid")
	}
	return client, nil
}

func newKIS(opts *syncOptions) (*dailycandle.KISClient, func(), error) {
	noop := func() {}
	client := &dailycandle.KISClient{
		AppKey: os.Getenv(opts.appKey), AppSecret: os.Getenv(opts.appSec),
		Host: opts.kisHost, Limiter: dailycandle.NewLimiter(opts.kisRate),
	}
	if client.AppKey == "" || client.AppSecret == "" {
		return nil, noop, errors.New("KIS app key and secret environment variables are unset")
	}
	// The KIS token comes from gatewayd only (hk 7495 round-7 scope cut):
	// gatewayd reissues a token KIS rejected (failed_token_sha256), so the
	// single retry never presents the rejected token again and fillwire never
	// waits on a cache key another process owns.
	fetcher, err := gatewayd(opts)
	if err != nil {
		return nil, noop, err
	}
	holder := tokenfetch.NewHolder(fetcher, "kis-live", time.Minute, false, time.Now)
	client.Token = func(ctx context.Context) (string, error) {
		token, _, err := holder.Current(ctx)
		if err != nil {
			return "", dailycandle.ErrTokenUnavailable
		}
		return token.Value(), nil
	}
	client.Reject = func(ctx context.Context, rejected string) error {
		_, err := holder.Reissue(ctx, rejected)
		return err
	}
	return client, noop, nil
}

func newToss(opts *syncOptions) (*dailycandle.TossClient, func(), error) {
	noop := func() {}
	if opts.tossToken == "none" {
		return nil, noop, nil
	}
	budget, err := dailycandle.NewTossBudget(opts.tossRate, opts.tossShare)
	if err != nil {
		return nil, noop, errors.New("toss-rate and toss-share must be positive (share at most 1)")
	}
	switch opts.tossToken {
	case "redis":
		rc, err := redisClient(opts)
		if err != nil {
			return nil, noop, err
		}
		cached, err := quote.NewCachedToken(rc, opts.tossTokenKey, nil)
		if err != nil {
			rc.Close()
			return nil, noop, err
		}
		return &dailycandle.TossClient{Budget: budget, Token: func(ctx context.Context) (string, error) {
			token, err := cached.Token(ctx)
			if err != nil {
				return "", dailycandle.ErrTokenUnavailable
			}
			return token, nil
		}}, func() { rc.Close() }, nil
	case "gatewayd-fetch":
		fetcher, err := gatewayd(opts)
		if err != nil {
			return nil, noop, err
		}
		source, err := quote.NewFetchedToken(fetcher, nil)
		if err != nil {
			return nil, noop, err
		}
		return &dailycandle.TossClient{Budget: budget, Token: func(ctx context.Context) (string, error) {
			token, err := source.Token(ctx)
			if err != nil {
				return "", dailycandle.ErrTokenUnavailable
			}
			return token, nil
		}}, noop, nil
	}
	return nil, noop, errors.New("toss-token-source must be none, redis or gatewayd-fetch")
}

func runCompare(ctx context.Context, args []string, stdout, stderr io.Writer, open storeOpener) int {
	flags := flag.NewFlagSet("daily-candles compare", flag.ContinueOnError)
	flags.SetOutput(stderr)
	marketFlag := flags.String("market", "", "kr, us or crypto")
	shadow := flags.String("shadow", "", "one run's published JSONL file (the sync summary's out_file)")
	runID := flags.String("run-id", "", "when given, must equal the file's run id")
	calendarPath := flags.String("calendar", "", "exchange calendar JSON (market-tap format: kr_closed, us_closed, us_early_close); required for kr and us")
	from := flags.String("from", "", "first bar date YYYY-MM-DD (default: the run's earliest bar)")
	to := flags.String("to", "", "last bar date YYYY-MM-DD (default: the later of the run's latest bar and the expected last closed session)")
	expectEmpty := flags.String("expect-empty", "", "comma-separated symbols expected to have no closed bar (exempt from coverage)")
	dsnEnv := flags.String("dsn-env", DefaultDSNEnv, "environment variable holding a DSN that can read the daily tables")
	if err := flags.Parse(args); err != nil {
		return exitcode.Usage
	}
	market, err := dailycandle.ParseMarket(*marketFlag)
	if err != nil || *shadow == "" {
		fmt.Fprint(stderr, usage)
		return exitcode.Usage
	}
	sessions := dailycandle.Sessions{Market: market}
	if *calendarPath != "" {
		data, err := os.ReadFile(*calendarPath)
		if err != nil {
			fmt.Fprintln(stderr, "daily-candles: calendar unreadable")
			return exitFailed
		}
		calendar, err := marketminute.LoadCalendar(data)
		if err != nil {
			fmt.Fprintf(stderr, "daily-candles: %v\n", err)
			return exitFailed
		}
		sessions.Calendar = calendar
	}
	if err := sessions.Validate(); err != nil {
		fmt.Fprintf(stderr, "daily-candles: %v (-calendar)\n", err)
		return exitFailed
	}
	if strings.HasSuffix(*shadow, ".partial") {
		fmt.Fprintln(stderr, "daily-candles: a .partial file is an unfinished run; it is never compared")
		return exitFailed
	}
	file, err := os.Open(*shadow)
	if err != nil {
		fmt.Fprintln(stderr, "daily-candles: shadow file unreadable")
		return exitFailed
	}
	run, bars, err := dailycandle.ReadRun(file)
	file.Close()
	if err != nil {
		fmt.Fprintf(stderr, "daily-candles: %v\n", err)
		return exitFailed
	}
	if run.Market != market {
		fmt.Fprintln(stderr, "daily-candles: the shadow file is another market's run")
		return exitFailed
	}
	if *runID != "" && run.RunID != *runID {
		fmt.Fprintln(stderr, "daily-candles: the shadow file is not run "+*runID)
		return exitFailed
	}
	// The end defaults to the session the run should have reached, derived
	// from its start time, not only from what it returned: a run that missed
	// the newest session must not hide it by ending the range early.
	first, last := *from, *to
	if *to == "" {
		last = sessions.ExpectedLastSession(run.StartedAt)
	}
	for _, bar := range bars {
		if *from == "" && (first == "" || bar.Date < first) {
			first = bar.Date
		}
		if *to == "" && bar.Date > last {
			last = bar.Date
		}
	}
	for _, date := range []string{first, last} {
		if _, err := time.Parse("2006-01-02", date); err != nil {
			fmt.Fprintln(stderr, "daily-candles: the run has no bars; give -from and -to as YYYY-MM-DD")
			return exitFailed
		}
	}
	if first > last {
		fmt.Fprintln(stderr, "daily-candles: -from is after -to")
		return exitFailed
	}
	symbolSet := map[string]bool{}
	for _, target := range run.Targets {
		symbolSet[target.Symbol] = true
	}
	for _, bar := range bars {
		symbolSet[bar.Symbol] = true
	}
	if len(symbolSet) == 0 {
		fmt.Fprintln(stderr, "daily-candles: the run attempted no target")
		return exitFailed
	}
	symbols := make([]string, 0, len(symbolSet))
	for symbol := range symbolSet {
		symbols = append(symbols, symbol)
	}
	sort.Strings(symbols)
	store, err := open(ctx, *dsnEnv)
	if err != nil {
		fmt.Fprintf(stderr, "daily-candles: %v\n", err)
		return exitFailed
	}
	defer store.Close()
	stored, err := store.Rows(ctx, market, symbols, first, last)
	if err != nil {
		fmt.Fprintln(stderr, "daily-candles: stored rows unreadable")
		return exitFailed
	}
	var exempt []string
	for _, symbol := range strings.Split(*expectEmpty, ",") {
		if symbol = strings.TrimSpace(symbol); symbol != "" {
			exempt = append(exempt, symbol)
		}
	}
	report := dailycandle.Compare(sessions, first, last, run, bars, stored, exempt)
	encoded, _ := json.MarshalIndent(report, "", "  ")
	fmt.Fprintln(stdout, string(encoded))
	if !report.QualityOK {
		return exitAttention
	}
	return 0
}
