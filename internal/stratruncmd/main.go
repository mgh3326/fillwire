// Package stratruncmd runs pluggable strategies against existing market feeds.
package stratruncmd

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/exitcode"
)

const strategyName = "trend-breakout"

type options struct {
	strategy, market, mode, qty, redisURL                       string
	registry, fixture, registryTokenEnv, plansURL, plansFixture string
	gateway, gatewayTokenEnv, mandate, journal                  string
	strategyRegistry, strategyRegistryTokenEnv, strategyID      string
	plansSource, dsnEnv                                         string
	direct                                                      directAT
	gate                                                        *registryGate
	maxAge, plansRefresh                                        time.Duration
	alpacaKeyEnv, alpacaSecretEnv, usSymbols, usCalendar        string
	alpacaHTTP                                                  *http.Client
	accountLimit                                                int64
	allowLive, confirm, confirmAlpacaPaperE1                    bool
	clock                                                       func() time.Time // level_plan Redis clock; nil is wall time
}

func Run(ctx context.Context, args []string, input io.Reader, output, stderr io.Writer) int {
	var opts options
	fs := flag.NewFlagSet("stratrun", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&opts.strategy, "strategy", strategyName, "trend-breakout, level or level_plan")
	fs.StringVar(&opts.market, "market", levelPlansMarket, "level plans market: kr, upbit with -strategy level, us with -strategy level_plan, or binance with -strategy level or level_plan (mock needs -confirm)")
	fs.StringVar(&opts.alpacaKeyEnv, "alpaca-data-key-env", "", "Alpaca paper data key environment variable for IEX quotes")
	fs.StringVar(&opts.alpacaSecretEnv, "alpaca-data-secret-env", "", "Alpaca paper data secret environment variable for IEX quotes")
	fs.BoolVar(&opts.confirmAlpacaPaperE1, "confirm-alpaca-paper-e1", false, "confirm the loopback AT gateway has hk 8795 Alpaca paper issue and child routing deployed")
	fs.StringVar(&opts.usCalendar, "us-calendar", "", "exchange calendar JSON for US closed days and early closes")
	fs.StringVar(&opts.usSymbols, "us-symbols", "", "comma-separated US level plan symbols for an isolated mock canary")
	fs.StringVar(&opts.plansURL, "level-plans-url", "", "auto_trader /trading/api/level-plans/v2 endpoint (market=<-market> is added)")
	fs.StringVar(&opts.plansFixture, "level-plans-fixture", "", "local level plans fixture JSON (level-plans/v2 response)")
	fs.StringVar(&opts.plansSource, "plans-source", plansSourceHTTP, "AT read source for level plans and strategy registry config: http or db")
	fs.StringVar(&opts.dsnEnv, "dsn-env", defaultDSNEnv, "environment variable holding the Postgres DSN for -plans-source db (fillwire_marketdata_login / at_marketdata_writer)")
	fs.DurationVar(&opts.plansRefresh, "level-plans-refresh", 30*time.Second, "level plan re-read interval in mock/shadow; 0 disables (a version then never expires as current)")
	fs.Int64Var(&opts.accountLimit, "account-limit-krw", 0, "total entry notional in won across level plans; 0 means no limit")
	fs.StringVar(&opts.mode, "mode", "dry", "dry, mock, shadow or live")
	fs.BoolVar(&opts.confirm, "confirm", false, "enable level_plan E1 writes in mock or live mode")
	fs.BoolVar(&opts.allowLive, "allow-live", false, "explicit live opt-in (level_plan live also requires the strategy registry)")
	fs.StringVar(&opts.strategyRegistry, "strategy-registry-url", "", "auto_trader /trading/api/strategy-registry/config endpoint (market=<-market> is added); level and level_plan send only while it lists -strategy-id")
	fs.StringVar(&opts.strategyRegistryTokenEnv, "strategy-registry-token-env", "", "environment variable for the X-Strategy-Registry-Token value")
	fs.StringVar(&opts.strategyID, "strategy-id", "", "registry strategy_id this run executes")
	fs.StringVar(&opts.qty, "qty", "1", "desired quantity for the sample trend-breakout strategy")
	fs.StringVar(&opts.redisURL, "redis", "", "read KIS market-tap/bookfeed Redis Streams instead of JSONL stdin")
	fs.StringVar(&opts.registry, "registry-url", "", "provisional registry watchlist HTTP GET endpoint")
	fs.StringVar(&opts.fixture, "watchlist-fixture", "", "local registry fixture JSON")
	fs.StringVar(&opts.registryTokenEnv, "registry-token-env", "", "environment variable for the registry bearer token")
	fs.StringVar(&opts.gateway, "gateway-url", "", "E1 /execution-intents/children endpoint")
	fs.StringVar(&opts.gatewayTokenEnv, "gateway-token-env", "", "environment variable for the E1 token")
	fs.StringVar(&opts.mandate, "mandate", "", "approved E1 intent JSON, or level mandate bundle")
	fs.StringVar(&opts.journal, "journal-dir", "", "persistent directory shared by all instances using this mandate")
	fs.DurationVar(&opts.maxAge, "max-age", 6*time.Minute, "maximum event age (level defaults to 3s)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return exitcode.Usage
	}
	fail := func(err error) int {
		fmt.Fprintf(stderr, "stratrun: %v\n", err)
		return exitcode.Failure
	}
	if fs.NArg() != 0 || opts.maxAge <= 0 {
		fmt.Fprintln(stderr, "stratrun: unexpected arguments or nonpositive maximum age")
		return exitcode.Usage
	}
	if opts.market != levelPlansMarket && (opts.market != upbitMarket || opts.strategy != "level") &&
		(opts.market != usMarket || opts.strategy != "level_plan") &&
		(opts.market != binanceMarket || (opts.strategy != "level" && opts.strategy != "level_plan")) {
		return fail(errors.New("-market takes kr, upbit with -strategy level, us with -strategy level_plan, or binance with -strategy level or level_plan"))
	}
	usesRegistry := opts.strategyRegistry != "" || opts.strategyID != "" || opts.strategyRegistryTokenEnv != ""
	source := opts.planSource()
	if source != plansSourceHTTP && source != plansSourceDB {
		return fail(errors.New("-plans-source takes http or db"))
	}
	if source == plansSourceDB {
		if opts.strategy != "level" && opts.strategy != "level_plan" {
			return fail(errors.New("-plans-source db applies to level and level_plan only"))
		}
		if opts.plansURL != "" || opts.plansFixture != "" {
			return fail(errors.New("-plans-source db cannot be combined with -level-plans-url or -level-plans-fixture"))
		}
		if opts.strategyRegistry != "" || opts.strategyRegistryTokenEnv != "" {
			return fail(errors.New("-plans-source db cannot be combined with -strategy-registry-url or -strategy-registry-token-env"))
		}
		if opts.dsnEnv == "" {
			return fail(errors.New("-plans-source db requires -dsn-env"))
		}
		dsn := os.Getenv(opts.dsnEnv)
		if dsn == "" {
			return fail(errors.New(opts.dsnEnv + " is unset: -plans-source db needs the market-data Postgres DSN"))
		}
		db, closeDB, err := openDirectDB(ctx, dsn)
		if err != nil {
			return fail(err)
		}
		defer closeDB()
		opts.direct = db
	}
	bindRegistry := func() error {
		if !usesRegistry {
			return nil
		}
		if opts.mode == "dry" {
			return errors.New("the strategy registry gates shadow, mock and live modes")
		}
		var err error
		opts.gate, err = newRegistryGate(opts)
		return err
	}
	switch opts.strategy {
	case "level_plan":
		modeSet, maxAgeSet := false, false
		fs.Visit(func(f *flag.Flag) {
			modeSet = modeSet || f.Name == "mode"
			maxAgeSet = maxAgeSet || f.Name == "max-age"
		})
		if !modeSet {
			opts.mode = "shadow"
		}
		if !maxAgeSet {
			opts.maxAge = 3 * time.Second
		}
		if err := bindRegistry(); err != nil {
			return fail(err)
		}
		if err := runLevelPlan(ctx, opts, input, output, stderr); err != nil && !errors.Is(err, context.Canceled) {
			return fail(err)
		}
		return 0
	case "level":
		maxAgeSet := false
		fs.Visit(func(f *flag.Flag) { maxAgeSet = maxAgeSet || f.Name == "max-age" })
		if !maxAgeSet {
			opts.maxAge = 3 * time.Second
		}
		if !opts.hasPlanSource() || opts.registry != "" || opts.fixture != "" {
			fmt.Fprintln(stderr, "stratrun: level requires exactly one level plan source")
			return exitcode.Usage
		}
		if err := bindRegistry(); err != nil {
			return fail(err)
		}
		// Upbit level plans are AT v3 plans: their intents come from the AT issue
		// route, so they run on the v3 runner, without a mandate bundle.
		run := runLevel
		if opts.market == upbitMarket || opts.market == binanceMarket {
			run = runLevelPlan
		} else if opts.gate != nil {
			opts.accountLimit = opts.gate.accountLimit(ctx, opts.accountLimit)
		}
		if err := run(ctx, opts, input, output, stderr); err != nil && !errors.Is(err, context.Canceled) {
			return fail(err)
		}
		return 0
	case strategyName:
		if usesRegistry {
			return fail(errors.New("the strategy registry gates level and level_plan only"))
		}
	default:
		return fail(errors.New("unknown strategy"))
	}
	if positive(opts.qty) == nil || (opts.registry == "") == (opts.fixture == "") || opts.plansURL != "" || opts.plansFixture != "" {
		fmt.Fprintln(stderr, "stratrun: supply exactly one registry source and a positive quantity")
		return exitcode.Usage
	}
	var gateway *mockGateway
	switch opts.mode {
	case "dry":
	case "mock", "shadow":
		if opts.mandate == "" || opts.journal == "" || opts.gatewayTokenEnv == "" ||
			!strings.HasSuffix(opts.gateway, "/execution-intents/children") {
			return fail(errors.New("mock/shadow requires the E1 children URL, token env, approved mock mandate and journal directory"))
		}
		var err error
		gateway, err = newMockGateway(opts)
		if err != nil {
			return fail(err)
		}
	case "live":
		if !opts.allowLive {
			return fail(errors.New("live requires -allow-live"))
		}
		return fail(errors.New("live unavailable with the KIS mock E1 v1 contract"))
	default:
		return fail(errors.New("unknown mode"))
	}
	token := ""
	if opts.registry != "" && opts.registryTokenEnv != "" {
		token = os.Getenv(opts.registryTokenEnv)
		if token == "" {
			return fail(errors.New("registry token environment variable is unset"))
		}
	}
	watch, err := loadWatchlist(ctx, opts.registry, opts.fixture, token)
	if err != nil {
		return fail(err)
	}
	strategy := &breakout{previous: make(map[Instrument]Bar), qty: opts.qty}
	r := runner{
		strategy: strategy, watch: watch, forming: make(map[Instrument]*formingBar),
		lastBar: make(map[Instrument]time.Time), lastBook: make(map[Instrument]time.Time),
		skipThrough: make(map[Instrument]time.Time),
		reset:       func(i Instrument) { delete(strategy.previous, i) },
	}
	r.emit = func(i Instrument, at time.Time, d Desired, policy watchEntry) error {
		if gateway == nil {
			return json.NewEncoder(output).Encode(dryDecision{true, strategyName, i, at, d})
		}
		now := time.Now()
		if age := now.Sub(at); age < 0 || age > opts.maxAge {
			return nil
		}
		// Keep the subscription set fixed for this run, but recheck the
		// current remote policy before every possible send.
		if opts.registry != "" {
			current, err := loadWatchlist(ctx, opts.registry, "", token)
			if err != nil {
				return err
			}
			var ok bool
			policy = current[i]
			d, ok = policy.clamp(d)
			if !ok {
				return nil
			}
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		now = time.Now()
		if now.Sub(at) > opts.maxAge {
			return nil
		}
		return gateway.emit(i, d, policy, now, output)
	}
	if opts.redisURL != "" {
		err = readRedis(ctx, opts.redisURL, watch, r.handle)
	} else {
		err = readJSONL(ctx, opts.planMarket(), input, r.handle)
	}
	if err != nil && !errors.Is(err, context.Canceled) {
		return fail(err)
	}
	return 0
}

type dryDecision struct {
	DryRun   bool   `json:"dry_run"`
	Strategy string `json:"strategy"`
	Instrument
	At time.Time `json:"at"`
	Desired
}

type runner struct {
	strategy          Strategy
	watch             watchlist
	forming           map[Instrument]*formingBar
	lastBar, lastBook map[Instrument]time.Time
	skipThrough       map[Instrument]time.Time
	reset             func(Instrument)
	emit              func(Instrument, time.Time, Desired, watchEntry) error
}

func (r *runner) handle(event feedEvent) error {
	if event.reset != nil {
		i := event.reset.Instrument
		if _, ok := r.watch[i]; !ok {
			return nil
		}
		minute := event.reset.at.Truncate(time.Minute)
		if minute.After(r.skipThrough[i]) {
			r.skipThrough[i] = minute
		}
		delete(r.forming, i)
		r.reset(i)
		return nil
	}
	if event.trade != nil {
		i := event.trade.Instrument
		if _, ok := r.watch[i]; !ok || !event.trade.at.Truncate(time.Minute).After(r.skipThrough[i]) {
			return nil
		}
		if r.forming[i] == nil {
			r.forming[i] = &formingBar{}
		}
		event.bar = r.forming[i].add(*event.trade)
	}
	var i Instrument
	var at time.Time
	var wanted *Desired
	switch {
	case event.bar != nil:
		bar := *event.bar
		i, at = bar.Instrument, bar.At
		if _, ok := r.watch[i]; !ok || !at.After(r.lastBar[i]) {
			return nil
		}
		r.lastBar[i] = at
		wanted = r.strategy.OnBar(bar)
		at = at.Add(time.Minute)
	case event.book != nil:
		book := *event.book
		i, at = book.Instrument, book.At
		orderedAt := event.bookReceived
		if orderedAt.IsZero() {
			orderedAt = at
		}
		if _, ok := r.watch[i]; !ok || !orderedAt.After(r.lastBook[i]) {
			return nil
		}
		r.lastBook[i] = orderedAt
		wanted = r.strategy.OnBook(book)
	}
	if wanted == nil {
		return nil
	}
	policy := r.watch[i]
	if clamped, ok := policy.clamp(*wanted); ok {
		return r.emit(i, at, clamped, policy)
	}
	return nil
}

func readJSONL(ctx context.Context, market string, input io.Reader, handle func(feedEvent) error) error {
	scan := bufio.NewScanner(input)
	scan.Buffer(make([]byte, 64<<10), 1<<20)
	for line := 1; scan.Scan(); line++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if len(strings.TrimSpace(scan.Text())) == 0 {
			continue
		}
		event, err := decodeLineForMarket(scan.Bytes(), market)
		if err != nil {
			return fmt.Errorf("feed line %d: %w", line, err)
		}
		if err := handle(event); err != nil {
			return fmt.Errorf("feed line %d: %w", line, err)
		}
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return scan.Err()
}
