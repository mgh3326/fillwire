package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/mgh3326/fillwire/internal/alert"
	"github.com/mgh3326/fillwire/internal/exitcode"
	"github.com/mgh3326/fillwire/internal/gatewayd"
	"github.com/mgh3326/fillwire/internal/gokis/kis/ws"
	"github.com/mgh3326/fillwire/internal/reader"
	"github.com/mgh3326/fillwire/internal/tossws"

	"github.com/pelletier/go-toml/v2"
)

func runServeCLI(args []string) int {
	flags := flag.NewFlagSet("fillwire serve", flag.ContinueOnError)
	path := flags.String("config", "fillwire.toml", "fillwire TOML 설정 파일")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return exitcode.Usage
	}
	if flags.NArg() != 0 {
		flags.Usage()
		return exitcode.Usage
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	contents, err := os.ReadFile(*path)
	if err != nil {
		logger.Error("serve 설정 파일을 읽지 못했습니다")
		return exitcode.Failure
	}
	slots, healthAddr, drain, err := serveModules(contents, logger)
	if err != nil {
		logger.Error("serve 설정 오류", "reason", err)
		return exitcode.Failure
	}
	listener, err := net.Listen("tcp", healthAddr)
	if err != nil {
		logger.Error("serve 상태 포트를 열지 못했습니다", "reason", err)
		return exitcode.Failure
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	logger.Info("serve 상태 엔드포인트 시작", "listen", listener.Addr())
	if err := serve(ctx, listener, newSupervisor(slots, logger), drain); err != nil {
		logger.Error("serve 상태 서버 오류", "reason", err)
		return exitcode.Failure
	}
	return 0
}

// serve runs the modules until ctx ends. drain runs after all of them have
// stopped, so that no order event can follow it.
func serve(ctx context.Context, listener net.Listener, supervisor *supervisor, drain func()) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", supervisor.health)
	mux.HandleFunc("GET /readyz", supervisor.readiness)
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second}
	httpDone := make(chan error, 1)
	go func() { httpDone <- server.Serve(listener) }()
	modulesDone := make(chan struct{})
	go func() { defer close(modulesDone); supervisor.run(ctx) }()

	var err error
	select {
	case <-ctx.Done():
		_ = server.Close()
		err = <-httpDone
	case err = <-httpDone:
		_ = server.Close()
	}
	cancel()
	<-modulesDone
	drain()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// serveModules is the registry. A new feed only needs its config section
// and a module factory here. Shared transports are dependencies of feeds.
// The returned function is what serve drains once the modules have stopped.
func serveModules(contents []byte, logger *slog.Logger) ([]*moduleSlot, string, func(), error) {
	var settings struct {
		HealthAddress string `toml:"health_listen"`
	}
	if _, err := strictTable(contents, "serve", &settings); err != nil {
		return nil, "", nil, errors.New("잘못된 TOML 또는 [serve] 설정")
	}
	if settings.HealthAddress == "" {
		settings.HealthAddress = "127.0.0.1:8792"
	}
	var doc map[string]any
	if err := toml.Unmarshal(contents, &doc); err != nil {
		return nil, "", nil, errors.New("잘못된 TOML 설정")
	}
	enabled := func(section string) (bool, error) {
		raw, present := doc[section]
		if !present {
			return false, nil
		}
		table, ok := raw.(map[string]any)
		if !ok {
			return false, fmt.Errorf("[%s] 표가 아닙니다", section)
		}
		value, present := table["enabled"]
		if !present {
			return false, nil
		}
		on, ok := value.(bool)
		if !ok {
			return false, fmt.Errorf("[%s] enabled는 불리언이어야 합니다", section)
		}
		return on, nil
	}
	hub := newKISHub()
	books, booksErr := enabled("books")
	futures, _ := enabled("kis_futures")
	tape, _ := enabled("kis_book_tape")
	// When the recorder is enabled its registration_limit sizes one session
	// budget every KIS lane shares: the fixed consumers reserve first, then
	// promoted symbols and the recorder's lowest-priority registrations take
	// what is left.
	var kisDoc struct {
		Endpoint string `toml:"endpoint"`
	}
	kisTable, _ := doc["kis"].(map[string]any)
	if kisTable != nil {
		encoded, _ := toml.Marshal(kisTable)
		_ = toml.Unmarshal(encoded, &kisDoc)
	}
	budget := sharedSessionBudget(contents, tape, books, futures, kisDoc.Endpoint)
	// One quote health outlives every toss_ws attempt the supervisor starts.
	tossQuote := tossws.NewQuoteHealth()
	refresh, drainRefresh := serveHoldingsRefresh(contents, logger)
	orderDone := serveTossOrderDone(contents, logger)
	var builtOrderDone atomic.Pointer[tossOrderDoneSender]
	registry := map[string]func(context.Context, func()) error{
		holdingsRefreshModule: func(ctx context.Context, ready func()) error {
			periodic, err := resolveHoldingsPeriodic(contents)
			if err != nil {
				return err
			}
			sender, err := refresh()
			if err != nil {
				return err
			}
			ready()
			periodic.run(ctx, sender)
			return nil
		},
		"gatewayd": func(ctx context.Context, ready func()) error {
			return runGatewaydModule(ctx, contents, ready)
		},
		"kis_fills": func(ctx context.Context, ready func()) error {
			var settings struct {
				Enabled bool `toml:"enabled"`
			}
			if _, err := strictTable(contents, "kis_fills", &settings); err != nil {
				return err
			}
			// The fills configuration has no dependency on the independently
			// validated books settings, including their TOML field types.
			fillsDoc := make(map[string]any, len(doc))
			for key, value := range doc {
				if key != "books" {
					fillsDoc[key] = value
				}
			}
			fillsConfig, err := toml.Marshal(fillsDoc)
			if err != nil {
				return errors.New("잘못된 KIS 체결 설정")
			}
			return runKISFills(ctx, fillsConfig, hub, logger, ready)
		},
		"kis_quotes": func(ctx context.Context, ready func()) error {
			if booksErr != nil {
				return errors.Join(reader.ErrApprovalConfig, booksErr)
			}
			return runKISQuotes(ctx, contents, hub, logger, futures, budget, ready)
		},
		"kis_futures": func(ctx context.Context, ready func()) error {
			return runKISFutures(ctx, contents, hub, logger, books, budget, ready)
		},
		"kis_book_tape": func(ctx context.Context, ready func()) error {
			return runKISTape(ctx, contents, hub, logger, budget, ready)
		},
		"upbit": func(ctx context.Context, ready func()) error {
			settings, err := resolveUpbitSettings(contents)
			if err != nil {
				return err
			}
			return runUpbitRecorder(ctx, settings, logger, ready)
		},
		"quotes": func(ctx context.Context, ready func()) error {
			return runTossQuoteFeed(ctx, contents, logger, ready)
		},
	}
	modules := map[string]Module{
		"binance_fills": &streamModule{name: "binance-fills", start: func(ctx context.Context, observe func(func() bool)) error {
			return runBinanceFills(ctx, contents, logger, observe, refresh)
		}},
		"binance_demo": &streamModule{name: "binance_demo", start: func(ctx context.Context, observe func(func() bool)) error {
			settings, err := resolveBinanceDemoSettings(contents)
			if err != nil {
				return err
			}
			module, err := newBinanceDemo(settings, logger)
			if err != nil {
				return err
			}
			observe(func() bool { return module.Health().MarketConnected })
			return module.Run(ctx)
		}},
		"alpaca": &streamModule{name: "alpaca", start: func(ctx context.Context, observe func(func() bool)) error {
			settings, err := resolveAlpacaSettings(contents)
			if err != nil {
				return err
			}
			module, err := newAlpaca(settings, logger)
			if err != nil {
				return err
			}
			observe(module.Health)
			return module.Run(ctx)
		}},
		"upbit_fills": &streamModule{name: "upbit_fills", start: func(ctx context.Context, observe func(func() bool)) error {
			settings, err := resolveUpbitFillsSettings(contents)
			if err != nil {
				return err
			}
			return runUpbitFills(ctx, settings.Directory, observe,
				orderRefreshIfEnabled(settings.RefreshHoldings, refresh, logger.With("lane", "upbit_fills")))
		}},
		"toss_ws": &streamModule{name: "toss_ws", start: func(ctx context.Context, observe func(func() bool)) error {
			var input struct {
				KIS struct {
					Gatewayd gatewaydSettings `toml:"gatewayd"`
				} `toml:"kis"`
			}
			if err := toml.Unmarshal(contents, &input); err != nil {
				return errors.New("잘못된 Toss WS gatewayd 설정")
			}
			if err := validateGatewaydTableKeys(contents); err != nil {
				return err
			}
			settings, err := resolveTossWSSettings(contents, input.KIS.Gatewayd)
			if err != nil {
				return err
			}
			deps := tossWSDeps{quote: tossQuote,
				refresh: orderRefreshIfEnabled(settings.RefreshHoldings, refresh, logger.With("lane", "toss_ws"))}
			deps.orderDone = tossOrderDoneIfEnabled(settings.BookFinishedOrders, orderDone, logger.With("lane", "toss_ws"))
			if deps.orderDone != nil {
				builtOrderDone.Store(deps.orderDone)
			}
			return runTossWS(ctx, settings, logger, observe, deps)
		}},
	}
	for name, start := range registry {
		modules[name] = &serviceModule{name: name, start: start}
	}
	names := make([]string, 0, len(modules))
	for name := range modules {
		names = append(names, name)
	}
	sort.Strings(names)
	slots := make([]*moduleSlot, 0, len(names)+1)
	needsKIS, hasKISAuxiliary := false, false
	for _, name := range names {
		on, err := enabled(name)
		if name == "kis_quotes" {
			on = on || books || booksErr != nil
		}
		slot := &moduleSlot{name: name}
		switch {
		case err != nil:
			if name == "kis_quotes" || name == "kis_futures" || name == "kis_book_tape" {
				err = errors.Join(reader.ErrApprovalConfig, err)
			}
			slot.Module = &serviceModule{name: name, start: func(context.Context, func()) error { return err }}
		case on:
			slot.Module = modules[name]
			needsKIS = needsKIS || name == "kis_fills" || name == "kis_quotes" || name == "kis_futures" || name == "kis_book_tape"
		}
		slots = append(slots, slot)
		hasKISAuxiliary = hasKISAuxiliary || (slot.Module != nil && (name == "kis_quotes" || name == "kis_futures" || name == "kis_book_tape"))
	}
	// Validate opt-in signal configuration separately from the recorders so
	// a connected stream cannot hide a failed refresh setup.
	for _, section := range []string{"toss_ws", "upbit_fills", "binance_fills"} {
		table, _ := doc[section].(map[string]any)
		on, _ := table["enabled"].(bool)
		signals, _ := table["refresh_holdings"].(bool)
		bookDone, _ := table["book_finished_orders"].(bool)
		if on && (signals || (section == "toss_ws" && bookDone)) {
			slots = append(slots, &moduleSlot{name: orderRefreshModule, Module: &serviceModule{
				name: orderRefreshModule,
				start: func(ctx context.Context, ready func()) error {
					if _, err := refresh(); err != nil {
						return errors.Join(errModuleStopped, err)
					}
					ready()
					<-ctx.Done()
					return ctx.Err()
				},
			}})
			break
		}
	}
	if needsKIS || hasKISAuxiliary {
		interval, configErr := serveAlertInterval(contents)
		alerter := alert.FromEnv(logger, interval)
		for _, slot := range slots {
			switch slot.name {
			case "kis_fills", "kis_quotes", "kis_futures", "kis_book_tape":
				if module, ok := slot.Module.(*serviceModule); ok {
					module.start = alertKISFailures(slot.name, module.start, alerter)
				}
			}
		}
		if !needsKIS {
			return slots, settings.HealthAddress, func() { drainRefresh(builtOrderDone.Load()) }, nil
		}
		slots = append(slots, &moduleSlot{name: "kis_session", Module: &serviceModule{
			name: "kis_session",
			start: alertKISFailures("kis_session", func(ctx context.Context, ready func()) error {
				if configErr != nil {
					err := errors.Join(reader.ErrApprovalConfig, configErr)
					hub.finish(nil, err)
					return err
				}
				cfg, err := parseKISTransport(contents)
				if err != nil {
					err = errors.Join(reader.ErrApprovalConfig, err)
					hub.finish(nil, err)
					return err
				}
				return hub.run(ctx, cfg, logger, alerter, ready)
			}, alerter),
		}})
	}
	return slots, settings.HealthAddress, func() { drainRefresh(builtOrderDone.Load()) }, nil
}

func serveAlertInterval(contents []byte) (time.Duration, error) {
	var settings struct {
		Alerts struct {
			RateLimit string `toml:"rate_limit"`
		} `toml:"alerts"`
	}
	if err := toml.Unmarshal(contents, &settings); err != nil {
		return 0, errors.New("config: invalid alerts settings")
	}
	if settings.Alerts.RateLimit == "" {
		return alert.DefaultRateLimit, nil
	}
	interval, err := time.ParseDuration(settings.Alerts.RateLimit)
	if err != nil || interval <= 0 {
		return 0, errors.New("config: invalid alerts rate_limit")
	}
	return interval, nil
}

func alertKISFailures(name string, start func(context.Context, func()) error, alerter alert.Alerter) func(context.Context, func()) error {
	return func(ctx context.Context, ready func()) error {
		err := runAttempt(func() error { return start(ctx, ready) })
		if ctx.Err() == nil {
			if errors.Is(err, errSharedKISStopped) {
				return err // The shared session reports the original failure.
			}
			if errors.Is(err, ws.ErrSessionOccupied) {
				alerter.Alert(ctx, "session-occupied", "fillwire KIS session occupied; operator action required")
			} else if name == "kis_quotes" || name == "kis_futures" || name == "kis_book_tape" {
				switch reader.ProcessExitCode(err) {
				case reader.ExitCodeConfiguration:
					alerter.Alert(ctx, name+"-configuration", "fillwire "+name+" configuration failure; operator action required")
				case 1:
					alerter.Alert(ctx, name+"-transient", "fillwire "+name+" transient failure; retry or restart required")
				}
			} else {
				exitCodeWithAlert(err, alerter)
			}
		}
		return err
	}
}

func runGatewaydModule(ctx context.Context, contents []byte, ready func()) error {
	var settings struct {
		Enabled        bool   `toml:"enabled"`
		Providers      string `toml:"providers"`
		EnsureInterval string `toml:"ensure_interval"`
		ListenAddress  string `toml:"listen"`
	}
	if _, err := strictTable(contents, "gatewayd", &settings); err != nil {
		return err
	}
	var input struct {
		Redis redisSettings `toml:"redis"`
	}
	if err := toml.Unmarshal(contents, &input); err != nil {
		return errors.New("잘못된 gatewayd Redis 설정")
	}
	args := []string{"-ensure-interval", settings.EnsureInterval}
	if settings.Providers != "" {
		args = append(args, "-providers", settings.Providers)
	}
	lookup := func(name string) string {
		switch {
		case name == "GATEWAYD_LISTEN_ADDR" && settings.ListenAddress != "":
			return settings.ListenAddress
		case name == "REDIS_URL" && input.Redis.URL != "":
			return input.Redis.URL
		default:
			return os.Getenv(name)
		}
	}
	if gatewayd.RunModule(ctx, args, lookup, os.Stderr, ready) != 0 {
		return errors.New("gatewayd 실행 실패")
	}
	return nil
}

func runTossQuoteFeed(ctx context.Context, contents []byte, logger *slog.Logger, ready func()) error {
	var input struct {
		KIS struct {
			Gatewayd gatewaydSettings `toml:"gatewayd"`
		} `toml:"kis"`
		Redis  redisSettings `toml:"redis"`
		Stream struct {
			Key string `toml:"key"`
		} `toml:"stream"`
	}
	if err := toml.Unmarshal(contents, &input); err != nil {
		return errors.New("잘못된 Toss 해외 시세 설정")
	}
	var cfg runtimeConfig
	cfg.KIS.Gatewayd, cfg.Redis, cfg.Stream.Key = input.KIS.Gatewayd, input.Redis, input.Stream.Key
	if cfg.KIS.Gatewayd.TokenHeader == "" {
		cfg.KIS.Gatewayd.TokenHeader = "Authorization"
	}
	if err := validateRedisURL(cfg.Redis.URL); err != nil {
		return err
	}
	cfg.quotes = resolveQuoteSettings(contents, cfg)
	if cfg.quotes.err != nil {
		return cfg.quotes.err
	}
	var err error
	if cfg.recording, err = resolveRecordingSettings(contents); err != nil {
		return err
	}
	lane := startQuoteLane(cfg, logger, runDependencies{})
	if lane.done == nil {
		return errors.New("Toss 해외 시세 모듈을 초기화하지 못했습니다")
	}
	ready()
	select {
	case <-lane.done:
		return errors.New("Toss 해외 시세 모듈이 종료되었습니다")
	case <-ctx.Done():
		lane.halt()
		<-lane.done
		return ctx.Err()
	}
}
