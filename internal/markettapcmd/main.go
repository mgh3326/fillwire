// Command market-tap is the shadow KIS REST minute-chart poller (hk 6344).
//
// It reads only the domestic (FHKST03010200, KRX J / NTX NX) and overseas
// (HHDFS76950200) minute GET transactions, computes closed bars with
// auto_trader's rules, and writes them to JSONL and/or Redis. It never writes
// the research tables (ingest is off) and never issues a KIS token: the token
// comes from Redis or gatewayd's fetch endpoint, read-only.
//
//	market-tap -enabled -targets targets.json -calendar calendar.json -out bars.jsonl -once
//
// -us-day-market adds the KIS US day-market (주간거래) minute source, rows
// labelled US_DAY (hk 6347; see internal/marketminute/daymarket.go).
//
// -db-writer (hk 7493) adds the public.us_candles_1m writer for the US
// bars: dry, shadow (JSONL) or write (direct INSERT through the
// at_marketdata_writer DSN). -targets-url reads auto_trader's targets API
// (market=us) every poll instead of a static -targets file. "market-tap
// compare" compares the writer's rows to the Python collector's.
//
// The command and each of those sources are off by default. noorder_test.go fails if
// an order package, an order transaction or the go-kis broker client is linked
// in.
package markettapcmd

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
	"syscall"
	"time"

	"github.com/mgh3326/fillwire/internal/exitcode"
	"github.com/mgh3326/fillwire/internal/jsonx"
	"github.com/mgh3326/fillwire/internal/kisread"
	"github.com/mgh3326/fillwire/internal/krcandles"
	"github.com/mgh3326/fillwire/internal/krdiscovery"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/netpolicy"
	"github.com/mgh3326/fillwire/internal/ratebudget"
	"github.com/mgh3326/fillwire/internal/tokenfetch"
	"github.com/mgh3326/fillwire/internal/usminute"
	"github.com/redis/go-redis/v9"
)

const (
	usage = "usage: market-tap -enabled (-targets FILE | -targets-url URL | -kr-targets-url URL) -calendar FILE (-out FILE | -redis URL | -db-writer MODE | -kr-writer MODE) [options]\n       market-tap compare -shadow FILE [-db-dsn-env NAME] [-python FILE] [-from RFC3339 -to RFC3339]\n"
	// ExitConfiguration matches fillwire's configuration refusal.
	ExitConfiguration = exitcode.Config
)

type options struct {
	enabled    bool
	targets    string
	calendar   string
	out        string
	redisURL   string
	once       bool
	interval   time.Duration
	workers    int
	provider   string
	accountRef string
	host       string
	appKeyEnv  string
	appSecret  string
	usDay      bool

	// hk 7492 KR minute writer (default off; krwriter.go).
	krWriter             string
	krWriterOut          string
	krWriterDSNEnv       string
	krWriterRole         string
	krTargetsURL         string
	krTargetsTokenEnv    string
	krTargetsTokenHeader string

	// hk 7713 KR mover discovery (default off; discovery.go).
	krDiscovery          bool
	krDiscoveryDir       string
	krDiscoveryThreshold float64
	krDiscoveryQuiet     time.Duration
	krDiscoveryMax       int
	krDiscoveryBands     string

	tokenSource   string
	tokenKey      string
	tokenRedis    string
	gatewaydURL   string
	gatewaydToken string
	gatewaydName  string
	rate          float64
	burst         int
	endpointRate  float64
	endpointBurst int
	researchShare float64

	dbWriter     string
	dbShadowOut  string
	dbDSNEnv     string
	dbRole       string
	targetsURL   string
	targetsToken string
	targetsHdr   string
	usVenues     string
	usVenuesDB   bool
}

func parseFlags(args []string) (*options, error) {
	opts := &options{}
	flags := flag.NewFlagSet("market-tap", flag.ContinueOnError)
	flags.SetOutput(os.Stderr)
	flags.BoolVar(&opts.enabled, "enabled", false, "run the poller (default off)")
	flags.StringVar(&opts.targets, "targets", "", "target list JSON from auto_trader build_targets")
	flags.StringVar(&opts.calendar, "calendar", "", "exchange calendar JSON (closed days and US early closes)")
	flags.StringVar(&opts.out, "out", "", "append shadow rows to this JSONL file")
	flags.StringVar(&opts.redisURL, "redis", "", "write shadow rows to Redis Streams at this URL")
	flags.BoolVar(&opts.once, "once", false, "run one poll instead of the interval loop")
	flags.DurationVar(&opts.interval, "interval", 5*time.Minute, "delay between polls")
	flags.IntVar(&opts.workers, "workers", 4, "concurrent minute-chart reads")
	flags.BoolVar(&opts.usDay, "us-day-market", false, "also read the KIS US day-market minute chart (default off; needs us_day_market windows in -calendar)")
	flags.StringVar(&opts.provider, "provider", "kis", "ratebudget provider name")
	flags.StringVar(&opts.accountRef, "account-ref", "live", "the one ratebudget account_ref for this broker")
	flags.StringVar(&opts.host, "host", marketminute.DefaultHost, "KIS REST host")
	flags.StringVar(&opts.appKeyEnv, "app-key-env", "KIS_APP_KEY", "environment variable holding the KIS app key")
	flags.StringVar(&opts.appSecret, "app-secret-env", "KIS_APP_SECRET", "environment variable holding the KIS app secret")
	flags.StringVar(&opts.tokenSource, "token-source", "redis", "redis (read kis:access_token) or gatewayd-fetch")
	flags.StringVar(&opts.tokenKey, "token-key", kisread.AccessTokenLiveKey, "Redis key of the cached access token")
	flags.StringVar(&opts.tokenRedis, "token-redis", "", "Redis URL holding the cached token when -token-source redis and no -redis sink is wanted")
	flags.StringVar(&opts.gatewaydURL, "gatewayd-url", "", "gatewayd base URL for -token-source gatewayd-fetch")
	flags.StringVar(&opts.gatewaydToken, "gatewayd-token-env", "", "environment variable holding the gatewayd credential")
	flags.StringVar(&opts.gatewaydName, "gatewayd-provider", "kis-live", "gatewayd provider: kis-live or kis-mock")
	flags.Float64Var(&opts.rate, "rate", 20, "provider-wide requests per second (KIS real limit)")
	flags.IntVar(&opts.burst, "burst", 20, "provider-wide bucket capacity")
	flags.Float64Var(&opts.endpointRate, "endpoint-rate", 20, "per-endpoint requests per second")
	flags.IntVar(&opts.endpointBurst, "endpoint-burst", 20, "per-endpoint bucket capacity")
	flags.Float64Var(&opts.researchShare, "research-share", 0.25, "fixed share of the provider bucket this process may use")
	flags.StringVar(&opts.dbWriter, "db-writer", "off", "public.us_candles_1m writer: off, dry, shadow or write (default off)")
	flags.StringVar(&opts.dbShadowOut, "db-shadow-out", "", "JSONL file of the rows the writer would insert (required for shadow, optional for write)")
	flags.StringVar(&opts.dbDSNEnv, "db-dsn-env", "FILLWIRE_MARKETDATA_DSN", "environment variable holding the market-data writer DSN")
	flags.StringVar(&opts.dbRole, "db-role", usminute.DefaultRole, "database role the DSN must connect as")
	flags.StringVar(&opts.targetsURL, "targets-url", "", "auto_trader research-minutes targets URL, read with market=us every poll (instead of -targets)")
	flags.StringVar(&opts.targetsToken, "targets-token-env", "", "environment variable holding the research-minutes ingest token for -targets-url")
	flags.StringVar(&opts.targetsHdr, "targets-token-header", usminute.DefaultTargetsTokenHeader, "header carrying the -targets-url token")
	flags.StringVar(&opts.usVenues, "us-venues", "", "JSON {symbol: NASD|NYSE|AMEX} exported from us_symbol_universe, for -targets-url")
	flags.StringVar(&opts.krWriter, "kr-writer", "off", "public.kr_candles_1m writer: off, dry, shadow or write (default off)")
	flags.StringVar(&opts.krWriterOut, "kr-writer-out", "", "-kr-writer shadow: append the rows write mode would insert to this JSONL file")
	flags.StringVar(&opts.krWriterDSNEnv, "kr-writer-dsn-env", "", "environment variable holding the KR writer DSN (write mode; also the nxt_eligible lookup)")
	flags.StringVar(&opts.krWriterRole, "kr-writer-role", krcandles.DefaultRole, "database group role every KR writer connection runs as (SET ROLE)")
	flags.StringVar(&opts.krTargetsURL, "kr-targets-url", "", "auto_trader research-minutes targets URL, read with market=kr every poll (KR writer only)")
	flags.StringVar(&opts.krTargetsTokenEnv, "kr-targets-token-env", "", "environment variable holding the token for -kr-targets-url")
	flags.StringVar(&opts.krTargetsTokenHeader, "kr-targets-token-header", krcandles.DefaultTargetsTokenHeader, "header carrying the -kr-targets-url token")
	flags.BoolVar(&opts.krDiscovery, "kr-discovery", false, "KR writer: every minute read KIS's KRX/NXT fluctuation ranking and append movers past the threshold to the targets (default off)")
	flags.StringVar(&opts.krDiscoveryDir, "kr-discovery-dir", "", "-kr-discovery: existing directory for the promotion record; each start creates its own records-<UTC start>-<pid>.jsonl there (required)")
	flags.Float64Var(&opts.krDiscoveryThreshold, "kr-discovery-threshold", krdiscovery.DefaultThreshold, "-kr-discovery: absolute change in percent, vs previous close or session open, that promotes a symbol")
	flags.DurationVar(&opts.krDiscoveryQuiet, "kr-discovery-quiet", krdiscovery.DefaultQuietAfter, "-kr-discovery: demote a symbol that has not crossed for this long")
	flags.IntVar(&opts.krDiscoveryMax, "kr-discovery-max", krdiscovery.DefaultMax, "-kr-discovery: most symbols promoted at once")
	flags.StringVar(&opts.krDiscoveryBands, "kr-discovery-bands", "5000,20000,100000", "-kr-discovery: KRW price cut points splitting each ranking read (empty: one read per venue and direction)")
	flags.BoolVar(&opts.usVenuesDB, "us-venues-db", false, "resolve -targets-url venues from us_symbol_universe through the -db-dsn-env DSN")
	if err := flags.Parse(args); err != nil {
		return nil, err
	}
	return opts, nil
}

func Run(args []string, stdout, stderr io.Writer) int {
	if len(args) > 0 && args[0] == "compare" {
		return runCompare(args[1:], stdout, stderr)
	}
	opts, err := parseFlags(args)
	if err != nil {
		fmt.Fprint(stderr, usage)
		return exitcode.Usage
	}
	if !opts.enabled {
		fmt.Fprintln(stdout, "market-tap: disabled (default off); nothing polled")
		return 0
	}
	return runPoll(opts, stderr, time.Now)
}

func runPoll(opts *options, stderr io.Writer, clock func() time.Time) int {
	writerMode, err := usminute.ParseMode(opts.dbWriter)
	if err != nil {
		fmt.Fprintf(stderr, "market-tap: %v\n", err)
		return exitcode.Usage
	}
	krMode, err := krcandles.ParseMode(opts.krWriter)
	if err != nil {
		fmt.Fprint(stderr, usage)
		return exitcode.Usage
	}
	krOn := krMode != krcandles.ModeOff
	sources := 0
	for _, source := range []string{opts.targets, opts.targetsURL, opts.krTargetsURL} {
		if source != "" {
			sources++
		}
	}
	if sources != 1 || opts.calendar == "" ||
		(opts.out == "" && opts.redisURL == "" && writerMode == usminute.ModeOff && !krOn) {
		fmt.Fprint(stderr, usage)
		return exitcode.Usage
	}
	if opts.krTargetsURL != "" && !krOn {
		fmt.Fprintln(stderr, "market-tap: -kr-targets-url feeds the KR writer only; set -kr-writer")
		return exitcode.Usage
	}
	if krOn {
		// One market's writer per process: public.kr_candles_1m and
		// public.us_candles_1m never share a run.
		if writerMode != usminute.ModeOff || opts.targetsURL != "" || opts.usDay {
			fmt.Fprintln(stderr, "market-tap: the KR writer does not run with -db-writer, -targets-url or -us-day-market")
			return ExitConfiguration
		}
		if err := validateKRWriterOptions(opts, krMode); err != nil {
			fmt.Fprintf(stderr, "market-tap: %v\n", err)
			return ExitConfiguration
		}
	}
	bands, err := validateDiscoveryOptions(opts, krOn)
	if err != nil {
		fmt.Fprintf(stderr, "market-tap: %v\n", err)
		return ExitConfiguration
	}
	if code := checkWriterFlags(opts, writerMode, stderr); code != 0 {
		return code
	}
	if err := validateOutputPaths(opts); err != nil {
		fmt.Fprintf(stderr, "market-tap: %v\n", err)
		return ExitConfiguration
	}
	if opts.interval <= 0 || opts.workers <= 0 {
		fmt.Fprintln(stderr, "market-tap: interval and workers must be positive")
		return exitcode.Usage
	}

	for _, raw := range []string{opts.redisURL, opts.tokenRedis} {
		if raw == "" {
			continue
		}
		if err := netpolicy.ValidateRedisURL(raw); err != nil {
			fmt.Fprintf(stderr, "market-tap: %v\n", err)
			return ExitConfiguration
		}
	}
	if err := marketminute.ValidateHost(opts.host); err != nil {
		fmt.Fprintf(stderr, "market-tap: %v\n", err)
		return ExitConfiguration
	}

	var targets []marketminute.Target
	if opts.targets != "" {
		targets, err = loadTargets(opts.targets)
		if err != nil {
			fmt.Fprintf(stderr, "market-tap: %v\n", err)
			return ExitConfiguration
		}
	}
	if krOn {
		for _, target := range targets {
			// public.kr_candles_1m takes KR rows only: a US target in the
			// same run would never reach it, so the list is refused instead.
			if target.Market != "kr" {
				fmt.Fprintln(stderr, "market-tap: the KR writer takes KR targets only")
				return ExitConfiguration
			}
			// An NX read needs the nxt_eligible check, which reads the
			// symbol universe through the writer DSN.
			if target.Venue == "NTX" && opts.krWriterDSNEnv == "" {
				fmt.Fprintln(stderr, "market-tap: NTX targets in -targets need -kr-writer-dsn-env for the nxt_eligible check")
				return ExitConfiguration
			}
		}
	}
	calendarData, err := os.ReadFile(opts.calendar)
	if err != nil {
		fmt.Fprintf(stderr, "market-tap: calendar unreadable\n")
		return ExitConfiguration
	}
	calendar, err := marketminute.LoadCalendar(calendarData)
	if err != nil {
		fmt.Fprintf(stderr, "market-tap: %v\n", err)
		return ExitConfiguration
	}
	if opts.usDay && !calendar.HasUSDayMarket() {
		fmt.Fprintln(stderr, "market-tap: -us-day-market needs us_day_market windows in the calendar")
		return ExitConfiguration
	}
	limiter, err := newLimiter(opts)
	if err != nil {
		fmt.Fprintf(stderr, "market-tap: %v\n", err)
		return ExitConfiguration
	}
	tokens, reject, closeTokens, err := newTokenSource(opts)
	if err != nil {
		fmt.Fprintf(stderr, "market-tap: %v\n", err)
		return ExitConfiguration
	}
	defer closeTokens()

	client := &marketminute.Client{
		Token:     tokens,
		Reject:    reject,
		AppKey:    os.Getenv(opts.appKeyEnv),
		AppSecret: os.Getenv(opts.appSecret),
		Host:      opts.host,
		Now:       clock,
	}
	if client.AppKey == "" || client.AppSecret == "" {
		fmt.Fprintln(stderr, "market-tap: KIS app key and secret environment variables are unset")
		return ExitConfiguration
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	logger := slog.New(slog.NewTextHandler(stderr, nil))

	sink, flush, closeSink, err := newSink(opts)
	if err != nil {
		fmt.Fprintf(stderr, "market-tap: %v\n", err)
		return ExitConfiguration
	}
	defer closeSink()
	writer, closeWriter, err := newWriter(ctx, opts, writerMode, logger)
	if err != nil {
		fmt.Fprintf(stderr, "market-tap: %v\n", err)
		return ExitConfiguration
	}
	defer closeWriter()
	if writer.sink != nil {
		sink = append(sink, writer.sink)
	}
	var kr *krWriter
	var reads marketminute.ReadSink
	if krOn {
		built, code, err := newKRWriter(ctx, opts, krMode, calendar, logger)
		if err != nil {
			fmt.Fprintf(stderr, "market-tap: %v\n", err)
			return code
		}
		defer built.close()
		built.static = targets
		kr, reads = built, built.sink
	}
	var discovery *krdiscovery.Runner
	if opts.krDiscovery {
		built, closeRecords, err := newDiscovery(opts, bands, limiter, tokens, reject, calendar, client)
		if err != nil {
			fmt.Fprintf(stderr, "market-tap: %v\n", err)
			return ExitConfiguration
		}
		defer closeRecords()
		discovery = built
		kr.discovered = discovery.Active
		if !opts.once {
			discoveryDone := make(chan struct{})
			go func() {
				defer close(discoveryDone)
				discovery.Run(ctx, logDiscoveryPass(logger))
			}()
			defer func() {
				stop()
				<-discoveryDone
			}()
		}
	}
	poller, err := marketminute.NewPoller(marketminute.Config{
		Targets:    targets,
		Reader:     client,
		Limiter:    limiter,
		Sink:       sink,
		Reads:      reads,
		Calendar:   calendar,
		Provider:   opts.provider,
		AccountRef: opts.accountRef,
		Workers:    opts.workers,
		Clock:      clock,

		USDayMarket: opts.usDay,
		// A window's last bars need a poll after they close; two intervals
		// leave room for the poll's own duration.
		DayMarketTrail: max(marketminute.DefaultDayMarketTrail, 2*opts.interval),
	})
	if err != nil {
		fmt.Fprintf(stderr, "market-tap: %v\n", err)
		return ExitConfiguration
	}

	if discovery != nil && opts.once {
		// A one-shot run reads the movers once, before its one poll.
		pass, err := discovery.Pass(ctx)
		logDiscoveryPass(logger)(pass, err)
	}
	for {
		// Privileges are checked at the start of each poll while any is
		// missing; the writers run either way.
		var krMissing []string
		if kr != nil {
			krMissing = kr.privileges.Poll(ctx)
		}
		usMissing := writer.privileges.Poll(ctx)
		var krTargets *krTargetsReport
		if kr != nil {
			krTargets, err = kr.prepare(ctx, poller, time.Now())
			if err != nil {
				fmt.Fprintf(stderr, "market-tap: KR targets unavailable: %v\n", err)
				if opts.once {
					return exitcode.Failure
				}
				select {
				case <-ctx.Done():
					return 0
				case <-time.After(opts.interval):
				}
				continue
			}
		}
		refreshFailed, pending, refused, retryDropped := false, 0, 0, 0
		if opts.targetsURL != "" {
			if err := writer.refreshTargets(ctx, poller); err != nil {
				// The previous list stays; a first failure polls nothing.
				refreshFailed = true
				logger.Warn("market-tap targets refresh failed", "error", err.Error())
			}
		}
		report, err := poller.Run(ctx)
		if err != nil && !errors.Is(err, context.Canceled) {
			fmt.Fprintf(stderr, "market-tap: poll failed: %v\n", err)
			return exitcode.Failure
		}
		if err := flush(); err != nil {
			fmt.Fprintf(stderr, "market-tap: sink flush failed: %v\n", err)
			return exitcode.Failure
		}
		encoded, _ := json.Marshal(report)
		logger.Info("market-tap poll", "report", string(encoded))
		if kr != nil {
			if err := kr.flush(); err != nil {
				fmt.Fprintf(stderr, "market-tap: KR shadow write failed: %v\n", err)
				return exitcode.Failure
			}
			summary := kr.logReport(logger, krTargets, krMissing)
			// A one-shot run that did not write every read and bar must not
			// look successful; a continuous run retries on its next poll.
			if opts.once {
				reasons := onceKRFailures(summary)
				for _, reason := range reasons {
					fmt.Fprintf(stderr, "market-tap: %s\n", reason)
				}
				if len(reasons) > 0 {
					return exitcode.Failure
				}
			}
		}
		if writer.sink != nil {
			written, err := writer.sink.StartBatch(time.Now())
			if err != nil {
				fmt.Fprintf(stderr, "market-tap: %v\n", err)
				return exitcode.Failure
			}
			written.MissingPrivileges = usMissing
			encoded, _ := json.Marshal(written)
			logger.Info("market-tap us_candles_1m", "report", string(encoded))
			pending, refused, retryDropped = written.RetryPending, written.Refused, written.RetryDropped
		}
		if opts.once {
			code, usReasons := 0, []string(nil)
			if writer.sink != nil {
				code, usReasons = onceUSExit(report, retryDropped)
			}
			backfillReason := onceBackfillFailure(report)
			for _, reason := range usReasons {
				fmt.Fprintf(stderr, "market-tap: %s\n", reason)
			}
			if backfillReason != "" {
				fmt.Fprintf(stderr, "market-tap: %s\n", backfillReason)
			}
			if code != 0 || backfillReason != "" {
				return exitcode.Failure
			}
			if reason := onceRefusal(refused, usminute.Table); reason != "" {
				fmt.Fprintf(stderr, "market-tap: %s\n", reason)
				return exitcode.Failure
			}
			if reason := onceFailure(refreshFailed, pending); reason != "" {
				fmt.Fprintf(stderr, "market-tap: %s\n", reason)
				return exitcode.Failure
			}
		}
		// Keep regular KR polls running past the session ends so the
		// last empty bars can mature and be read again.
		if opts.once || errors.Is(err, context.Canceled) {
			return 0
		}
		select {
		case <-ctx.Done():
			return 0
		case <-time.After(opts.interval):
		}
	}
}

func onceBackfillFailure(report marketminute.Report) string {
	if report.BackfillIncomplete == 0 && report.BackfillWriteFailed == 0 {
		return ""
	}
	return fmt.Sprintf("백필 미완료 %d건, 쓰기 실패 %d건", report.BackfillIncomplete, report.BackfillWriteFailed)
}

type targetsFile struct {
	Targets []marketminute.Target `json:"targets"`
}

func loadTargets(path string) ([]marketminute.Target, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, errors.New("target list unreadable")
	}
	var file targetsFile
	if err := jsonx.DecodeStrict(data, &file); err != nil {
		return nil, errors.New("target list is not valid JSON with a targets array")
	}
	if len(file.Targets) == 0 {
		return nil, errors.New("target list is empty")
	}
	seenUS := make(map[marketminute.Target]bool, len(file.Targets))
	targets := make([]marketminute.Target, 0, len(file.Targets))
	for _, target := range file.Targets {
		if target.Market == "us" {
			if symbols := usminute.NormalizeSymbols([]string{target.Symbol}); len(symbols) == 1 {
				target.Symbol = symbols[0]
			}
			if seenUS[target] {
				continue
			}
			seenUS[target] = true
		}
		targets = append(targets, target)
	}
	return targets, nil
}

func newLimiter(opts *options) (*ratebudget.Limiter, error) {
	global := ratebudget.Limit{Rate: opts.rate, Burst: opts.burst}
	endpoint := ratebudget.Limit{Rate: opts.endpointRate, Burst: opts.endpointBurst}
	domestic, _ := marketminute.Endpoint("KRX")
	overseas, _ := marketminute.Endpoint("NASD")
	endpoints := []ratebudget.Endpoint{
		{Name: domestic, Limit: endpoint},
		{Name: overseas, Limit: endpoint},
	}
	if opts.usDay {
		endpoints = append(endpoints, ratebudget.Endpoint{Name: marketminute.DayMarketEndpoint, Limit: endpoint, Isolated: true})
	}
	if opts.krDiscovery {
		// Its own bucket and circuit, isolated so a ranking outage never
		// opens the provider circuit the minute reads share.
		endpoints = append(endpoints, ratebudget.Endpoint{Name: krdiscovery.RankEndpoint, Limit: endpoint, Isolated: true})
	}
	return ratebudget.New(ratebudget.Config{
		Providers: []ratebudget.Provider{{
			Name:       opts.provider,
			AccountRef: opts.accountRef,
			Limit:      global,
			Endpoints:  endpoints,
		}},
		ResearchShare: opts.researchShare,
	})
}

func newSink(opts *options) (marketminute.MultiSink, func() error, func(), error) {
	var sinks marketminute.MultiSink
	var jsonl *marketminute.JSONLSink
	var file *rotatingShadow
	var client *redis.Client
	if opts.out != "" {
		opened, err := openRotatingShadow(opts.out, time.Now)
		if err != nil {
			return nil, nil, nil, errors.New("JSONL output is not writable")
		}
		file = opened
		jsonl = marketminute.NewJSONLSink(file)
		sinks = append(sinks, jsonl)
	}
	if opts.redisURL != "" {
		if err := netpolicy.ValidateRedisURL(opts.redisURL); err != nil {
			return nil, nil, nil, err
		}
		parsed, err := redis.ParseURL(opts.redisURL)
		if err != nil {
			if file != nil {
				file.Close()
			}
			return nil, nil, nil, errors.New("redis URL is invalid")
		}
		client = redis.NewClient(parsed)
		sink, err := marketminute.NewRedisSink(client, marketminute.DefaultRedisMaxLen)
		if err != nil {
			if file != nil {
				file.Close()
			}
			return nil, nil, nil, err
		}
		sinks = append(sinks, sink)
	}
	flush := func() error {
		if jsonl != nil {
			return jsonl.Flush()
		}
		return nil
	}
	closeAll := func() {
		if client != nil {
			client.Close()
		}
		if file != nil {
			file.Close()
		}
	}
	return sinks, flush, closeAll, nil
}

func newTokenSource(opts *options) (marketminute.TokenSource, func(context.Context, string) error, func(), error) {
	noop := func() {}
	switch opts.tokenSource {
	case "redis":
		url := opts.tokenRedis
		if url == "" {
			url = opts.redisURL
		}
		if url == "" {
			return nil, nil, noop, errors.New("redis token source needs -token-redis (or -redis)")
		}
		if err := netpolicy.ValidateRedisURL(url); err != nil {
			return nil, nil, noop, err
		}
		parsed, err := redis.ParseURL(url)
		if err != nil {
			return nil, nil, noop, errors.New("redis URL is invalid")
		}
		client := redis.NewClient(parsed)
		cached, err := kisread.NewCachedToken(client, opts.tokenKey)
		if err != nil {
			client.Close()
			return nil, nil, noop, err
		}
		return func(ctx context.Context) (string, error) {
			token, err := cached.Token(ctx)
			if err != nil {
				return "", marketminute.ErrTokenUnavailable
			}
			return token, nil
		}, nil, func() { client.Close() }, nil
	case "gatewayd-fetch":
		if opts.gatewaydURL == "" {
			return nil, nil, noop, errors.New("gatewayd token source needs -gatewayd-url")
		}
		if opts.gatewaydToken == "" {
			return nil, nil, noop, errors.New("gatewayd token source needs -gatewayd-token-env")
		}
		credential := os.Getenv(opts.gatewaydToken)
		if credential == "" {
			return nil, nil, noop, errors.New("gatewayd credential environment variable is unset")
		}
		fetcher, err := tokenfetch.NewClient(opts.gatewaydURL, credential)
		if err != nil {
			return nil, nil, noop, errors.New("gatewayd URL is invalid")
		}
		if opts.gatewaydName != "kis-live" && opts.gatewaydName != "kis-mock" {
			return nil, nil, noop, errors.New("gatewayd provider must be kis-live or kis-mock")
		}
		holder := tokenfetch.NewHolder(fetcher, opts.gatewaydName, time.Minute, false, time.Now)
		return func(ctx context.Context) (string, error) {
				token, _, err := holder.Current(ctx)
				if err != nil {
					return "", marketminute.ErrTokenUnavailable
				}
				return token.Value(), nil
			}, func(ctx context.Context, rejected string) error {
				_, err := holder.Reissue(ctx, rejected)
				return err
			}, noop, nil
	default:
		return nil, nil, noop, errors.New("token source must be redis or gatewayd-fetch")
	}
}
