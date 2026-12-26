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
	"github.com/mgh3326/fillwire/internal/exitcode"
	"github.com/mgh3326/fillwire/internal/fnguide"
	"github.com/mgh3326/fillwire/internal/investorflow"
	"github.com/mgh3326/fillwire/internal/krmovers"
	"github.com/mgh3326/fillwire/internal/krnews"
	"github.com/mgh3326/fillwire/internal/krtradingflags"
	"github.com/mgh3326/fillwire/internal/krxofficialdaily"
	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketevents"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/naverbudget"
	"github.com/mgh3326/fillwire/internal/naverdisclosures"
	"github.com/mgh3326/fillwire/internal/naverresearch"
	"github.com/mgh3326/fillwire/internal/quote"
	"github.com/mgh3326/fillwire/internal/ratebudget"
	"github.com/mgh3326/fillwire/internal/tokenfetch"
	"github.com/mgh3326/fillwire/internal/tossflows"
	"github.com/mgh3326/fillwire/internal/tosssymbolmaster"
	"github.com/mgh3326/fillwire/internal/usmovers"
)

const usage = `usage: event-scheduler [-config FILE]
       event-scheduler market-events -source dart|finnhub_earnings|kis_ksd -slot RFC3339 [-config FILE] [-python-dsn-env NAME]
       event-scheduler benzinga-calendars -slot RFC3339 [-force] [-category LIST] [-symbols LIST]
       event-scheduler compare-benzinga-calendars -from YYYY-MM-DD -to YYYY-MM-DD -python-dsn-env NAME -go-dsn-env NAME -role READ_ONLY_ROLE
       event-scheduler compare-market-events -dry-run-file FILE -python-dsn-env NAME [-role ROLE]
       event-scheduler universe-replay -market kr|us|upbit -captures DIR -before FILE [options]
       event-scheduler compare -from RFC3339 -to RFC3339 -python-dsn-env NAME -go-dsn-env NAME [options]
       event-scheduler compare-naver-disclosures -from RFC3339 -to RFC3339 -python-dsn-env NAME -go-dsn-env NAME -role READ_ONLY_ROLE
       event-scheduler compare-news -from RFC3339 -to RFC3339 -python-dsn-env NAME -go-dsn-env NAME -role READ_ONLY_ROLE [options]
       event-scheduler kr-market-daily [-mode daily|confirm|intraday] [-config FILE] [-date YYYY-MM-DD] [-slot RFC3339] [-dry-run]
       event-scheduler kr-trading-flags -source kis-master|naver-intraday [-write] [-config FILE] [-page-size N]
       event-scheduler naver-research-preview -out FILE [-config FILE]  # 읽기 전용 미리보기 캡처
       event-scheduler compare-research -from RFC3339 -to RFC3339 {-reference-file FILE | -at-dsn-env NAME} -candidate-file FILE [-config FILE]
       event-scheduler compare-flags -from RFC3339 -to RFC3339 -python-dsn-env NAME (-go-dsn-env NAME | -dry-run-file FILE) [-role ROLE] [-sources S1,S2] [-timeout 2m]
       event-scheduler kr-investor-flow-dry-run [-config FILE]
       event-scheduler compare-investor-flow -from RFC3339 -to RFC3339 -dry-run-file FILE -python-dsn-env NAME -role READ_ONLY_ROLE
       event-scheduler fnguide-consensus-dry-run [-config FILE]
       event-scheduler compare-fnguide-consensus -from RFC3339 -to RFC3339 -python-dsn-env NAME -go-dsn-env NAME -role READ_ONLY_ROLE
       event-scheduler migrate
`

const (
	exitOK            = exitcode.OK
	exitFailed        = exitcode.Failure
	exitUsage         = exitcode.Usage
	exitDifference    = exitcode.Attention
	exitConfiguration = exitcode.Config
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) > 0 {
		switch args[0] {
		case "migrate":
			return runCheckpointMigration(ctx, args[1:], stdout, stderr)
		case "kr-market-daily":
			return runKRMarketDaily(ctx, args[1:], stdout, stderr)
		case "market-events":
			return runMarketEvents(ctx, args[1:], stdout, stderr)
		case "benzinga-calendars":
			return runBenzinga(ctx, args[1:], stdout, stderr)
		case "compare-benzinga-calendars":
			return runCompareBenzinga(ctx, args[1:], stdout, stderr)
		case "compare-market-events":
			return runCompareMarketEvents(ctx, args[1:], stdout, stderr)
		case "kr-investor-flow-dry-run":
			return runInvestorFlowDryRun(ctx, args[1:], stdout, stderr)
		case "compare-investor-flow":
			return runCompareInvestorFlow(ctx, args[1:], stdout, stderr)
		case "fnguide-consensus-dry-run":
			return runFnGuideConsensusDryRun(ctx, args[1:], stdout, stderr)
		case "compare-fnguide-consensus":
			return runCompareFnGuideConsensus(ctx, args[1:], stdout, stderr)
		}
	}
	if len(args) > 0 && args[0] == "universe-replay" {
		return runUniverseReplay(ctx, args[1:], stdout, stderr)
	}
	if len(args) > 0 && (args[0] == "compare" || args[0] == "compare-naver-disclosures") {
		return runCompare(ctx, args[0] == "compare-naver-disclosures", args[1:], stdout, stderr)
	}
	if len(args) > 0 && args[0] == "compare-news" {
		return runCompareNews(ctx, args[1:], stdout, stderr)
	}
	if len(args) > 0 && args[0] == "kr-trading-flags" {
		return runKRTradingFlags(ctx, args[1:], stdout, stderr, nil)
	}
	if len(args) > 0 && args[0] == "compare-flags" {
		return runCompareFlags(ctx, args[1:], stdout, stderr)
	}
	if len(args) > 0 && args[0] == "naver-research-preview" {
		return runNaverResearchPreview(ctx, args[1:], stdout, stderr)
	}
	if len(args) > 0 && args[0] == "compare-research" {
		return runCompareResearch(ctx, args[1:], stdout, stderr)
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
	scheduler.SetDisabled(naverdisclosures.SourceName)
	scheduler.SetDisabled(naverresearch.SourceName)
	scheduler.SetDisabled(krtradingflags.SourceNameKISMaster)
	scheduler.SetDisabled(krtradingflags.SourceNameNaverIntraday)
	scheduler.SetDisabled("krx_official_daily")
	scheduler.SetDisabled(investorflow.CheckpointName(false))
	scheduler.SetDisabled(investorflow.CheckpointName(true))
	scheduler.SetDisabled(fnguide.CheckpointName(false))
	scheduler.SetDisabled(fnguide.CheckpointName(true))
	scheduler.SetDisabled(tosssymbolmaster.CheckpointName(false))
	scheduler.SetDisabled(tosssymbolmaster.CheckpointName(true))
	configuredUniverses(cfg, scheduler.Scheduler)
	scheduler.SetDisabled("dart_daily")
	scheduler.SetDisabled("finnhub_earnings")
	scheduler.SetDisabled(marketevents.KISKSD)
	scheduler.SetDisabled(marketevents.Benzinga)
	specs := append([]eventscheduler.Spec(nil), scheduler.MarketEventSpecs...)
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
	if cfg.NaverDisclosures.Enabled {
		specs = append(specs, eventscheduler.Spec{Name: naverdisclosures.SourceName, Interval: cfg.NaverDisclosures.Interval, Source: scheduler.NaverDisclosures})
	}
	if cfg.NaverResearch.Enabled {
		specs = append(specs, eventscheduler.Spec{Name: naverresearch.SourceName, Interval: cfg.NaverResearch.Interval, Source: scheduler.NaverResearch})
	}
	if cfg.KRTradingFlagsKISMaster.Enabled {
		specs = append(specs, eventscheduler.Spec{Name: krtradingflags.SourceNameKISMaster, Interval: cfg.KRTradingFlagsKISMaster.Interval, Source: scheduler.KRTradingFlagsKISMaster})
	}
	if cfg.KRTradingFlagsNaverIntraday.Enabled {
		specs = append(specs, eventscheduler.Spec{Name: krtradingflags.SourceNameNaverIntraday, Interval: cfg.KRTradingFlagsNaverIntraday.Interval, Source: scheduler.KRTradingFlagsNaverIntraday})
	}
	if cfg.KRXOfficialDaily.Enabled {
		specs = append(specs, eventscheduler.Spec{Name: "krx_official_daily", Interval: 24 * time.Hour, Source: scheduler.KRXOfficialDaily})
	}
	if cfg.KRInvestorFlow.Enabled {
		specs = append(specs, eventscheduler.Spec{Name: investorflow.CheckpointName(cfg.KRInvestorFlow.Write), Interval: 24 * time.Hour, Source: scheduler.KRInvestorFlow})
	}
	if cfg.FnGuideConsensus.Enabled {
		specs = append(specs, eventscheduler.Spec{Name: fnguide.CheckpointName(cfg.FnGuideConsensus.Write), Interval: 24 * time.Hour, Source: scheduler.FnGuideConsensus})
	}
	if cfg.TossSymbolMaster.Enabled && !scheduler.TossSymbolMasterDisabled {
		specs = append(specs, eventscheduler.Spec{Name: tosssymbolmaster.CheckpointName(cfg.TossSymbolMaster.Write), Interval: time.Minute, Source: scheduler.TossSymbolMaster})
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

func runCheckpointMigration(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) != 0 {
		fmt.Fprintln(stderr, "사용법: event-scheduler migrate")
		return exitUsage
	}
	dsn := os.Getenv("FILLWIRE_EVENT_SCHEDULER_DSN")
	if strings.TrimSpace(dsn) == "" {
		fmt.Fprintln(stderr, "event-scheduler migrate: FILLWIRE_EVENT_SCHEDULER_DSN이 필요합니다")
		return exitConfiguration
	}
	changed, err := eventscheduler.ApplyCheckpointMigration(ctx, dsn)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return exitFailed
	}
	if changed {
		fmt.Fprintln(stdout, "fillwire_scheduler 체크포인트 스키마 마이그레이션 적용 완료")
	} else {
		fmt.Fprintln(stdout, "fillwire_scheduler 체크포인트 스키마가 이미 적용되어 있습니다")
	}
	return exitOK
}

// wiredScheduler keeps the scheduler and its sources together.
type wiredScheduler struct {
	*eventscheduler.Scheduler
	CryptoNotices               eventscheduler.Source
	USMovers                    eventscheduler.Source
	NaverDisclosures            eventscheduler.Source
	KRNews                      eventscheduler.Source
	NaverResearch               eventscheduler.Source
	KRTradingFlagsKISMaster     eventscheduler.Source
	KRTradingFlagsNaverIntraday eventscheduler.Source
	KRXOfficialDaily            eventscheduler.Source
	KRInvestorFlow              eventscheduler.Source
	FnGuideConsensus            eventscheduler.Source
	TossSymbolMaster            eventscheduler.Source
	TossSymbolMasterDisabled    bool
	UniverseSpecs               []eventscheduler.Spec
	MarketEventSpecs            []eventscheduler.Spec
}

func buildScheduler(ctx context.Context, cfg eventscheduler.RuntimeConfig, logger *slog.Logger, stderr io.Writer) (*wiredScheduler, func(), int) {
	scheduler := eventscheduler.NewScheduler(nil, logger, nil)
	cleanup := func() {}
	universes := configuredUniverses(cfg, nil)
	if !cfg.CryptoNotices.Enabled && !cfg.USMovers.Enabled && !cfg.KRNews.Enabled && !cfg.NaverDisclosures.Enabled && !cfg.KRTradingFlagsKISMaster.Enabled && !cfg.KRTradingFlagsNaverIntraday.Enabled && !cfg.KRXOfficialDaily.Enabled && !cfg.KRInvestorFlow.Enabled && !cfg.FnGuideConsensus.Enabled && !cfg.TossSymbolMaster.Enabled && !cfg.DARTDaily.Enabled && !cfg.FinnhubEarnings.Enabled && !cfg.KISKSD.Enabled && !cfg.KRMarketDaily.Enabled && !cfg.NaverResearch.Enabled && len(universes) == 0 {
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
	var cryptoSource, usSource, newsSource, naverDisclosureSource, naverResearchSource, flagsKISSource, flagsNaverSource, krxSource, investorFlowSource, fnGuideSource, tossSymbolMasterSource eventscheduler.Source
	var tossSymbolMasterDisabled bool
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
	if cfg.KRNews.Enabled || cfg.NaverDisclosures.Enabled {
		collector := "KR news"
		if !cfg.KRNews.Enabled {
			collector = naverdisclosures.SourceName
		}
		if cfg.KRTargetsURL == "" {
			for _, fn := range cleanupFns {
				fn()
			}
			fmt.Fprintf(stderr, "event-scheduler: kr_targets_url is required for %s source\n", collector)
			return nil, nil, exitConfiguration
		}
		token := os.Getenv(cfg.KRTargetsTokenEnv)
		if strings.TrimSpace(token) == "" {
			for _, fn := range cleanupFns {
				fn()
			}
			fmt.Fprintf(stderr, "event-scheduler: %s is required for %s targets\n", cfg.KRTargetsTokenEnv, collector)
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
		if cfg.KRNews.Enabled {
			store := krnews.NewPGStore(pool)
			targets := krnews.TargetAPI{URL: cfg.KRTargetsURL, Header: cfg.KRTargetsTokenHeader, Token: token}
			newsSource = &krnews.Source{Client: &krnews.HTTPClient{Gate: naverGate}, Store: store, Targets: targets}
		}
		if cfg.NaverDisclosures.Enabled {
			naverDisclosureSource = &naverdisclosures.Source{
				Client:   &naverdisclosures.HTTPClient{Gate: naverGate},
				Store:    naverdisclosures.NewPGStore(pool),
				Targets:  naverdisclosures.TargetAPI{URL: cfg.KRTargetsURL, Header: cfg.KRTargetsTokenHeader, Token: token},
				Interval: cfg.NaverDisclosures.Interval,
				SaveBaseline: func(ctx context.Context, cursor json.RawMessage) error {
					return checkpointStore.SaveBaseline(ctx, naverdisclosures.SourceName, cursor)
				},
			}
		}
		cleanupFns = append(cleanupFns, pool.Close)
	}
	if cfg.KRTradingFlagsKISMaster.Enabled || cfg.KRTradingFlagsNaverIntraday.Enabled {
		writerDSN := os.Getenv(cfg.WriterDSNEnv)
		if strings.TrimSpace(writerDSN) == "" {
			for _, fn := range cleanupFns {
				fn()
			}
			fmt.Fprintf(stderr, "event-scheduler: %s is required for the market-data writer\n", cfg.WriterDSNEnv)
			return nil, nil, exitConfiguration
		}
		pool, err := krmovers.OpenPG(ctx, writerDSN, cfg.WriterRole)
		if err != nil {
			for _, fn := range cleanupFns {
				fn()
			}
			fmt.Fprintln(stderr, err)
			return nil, nil, writerOpenExit(err)
		}
		client, err := krtradingflags.NewHTTPClient()
		if err != nil {
			pool.Close()
			for _, fn := range cleanupFns {
				fn()
			}
			fmt.Fprintln(stderr, "event-scheduler: KR trading flags rate budget configuration failed")
			return nil, nil, exitConfiguration
		}
		cleanupFns = append(cleanupFns, pool.Close)
		store := krtradingflags.NewPGStore(pool)
		if cfg.KRTradingFlagsKISMaster.Enabled {
			flagsKISSource = krtradingflags.NewKISMasterSource(client, store, nil, logger)
		}
		if cfg.KRTradingFlagsNaverIntraday.Enabled {
			flagsNaverSource = krtradingflags.NewNaverIntradaySource(client, store, cfg.KRTradingFlagsNaverIntraday.PageSize, nil, logger)
		}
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
	if cfg.NaverResearch.Enabled {
		writerDSN := os.Getenv(cfg.WriterDSNEnv)
		writer, err := naverresearch.OpenPG(ctx, writerDSN, cfg.WriterRole)
		if err != nil {
			for _, fn := range cleanupFns {
				fn()
			}
			fmt.Fprintln(stderr, "event-scheduler: Naver research writer unavailable")
			if errors.Is(err, naverresearch.ErrDSN) || errors.Is(err, naverresearch.ErrWrongRole) || errors.Is(err, naverresearch.ErrMissingPrivilege) {
				return nil, nil, exitConfiguration
			}
			return nil, nil, exitFailed
		}
		cleanupFns = append(cleanupFns, writer.Close)
		naverResearchSource = &naverresearch.SourceCollector{Client: naverresearch.NewHTTPClient(), Store: writer, Logger: logger}
	}
	if cfg.KRInvestorFlow.Enabled {
		writerDSN := os.Getenv(cfg.WriterDSNEnv)
		if strings.TrimSpace(writerDSN) == "" {
			for _, fn := range cleanupFns {
				fn()
			}
			fmt.Fprintf(stderr, "event-scheduler: %s is required for the KR investor-flow source\n", cfg.WriterDSNEnv)
			return nil, nil, exitConfiguration
		}
		pool, err := krmovers.OpenPG(ctx, writerDSN, cfg.WriterRole)
		if err != nil {
			for _, fn := range cleanupFns {
				fn()
			}
			fmt.Fprintln(stderr, err)
			return nil, nil, writerOpenExit(err)
		}
		client := investorflow.NewClient()
		client.Gate = naverGate
		investorFlowSource = &investorflow.Source{Store: investorflow.NewPGStore(pool), Fetcher: client, Write: cfg.KRInvestorFlow.Write}
		cleanupFns = append(cleanupFns, pool.Close)
	}
	if cfg.FnGuideConsensus.Enabled {
		writerDSN := os.Getenv(cfg.WriterDSNEnv)
		if strings.TrimSpace(writerDSN) == "" {
			for _, fn := range cleanupFns {
				fn()
			}
			fmt.Fprintf(stderr, "event-scheduler: %s is required for the FnGuide source\n", cfg.WriterDSNEnv)
			return nil, nil, exitConfiguration
		}
		store, err := fnguide.OpenPG(ctx, writerDSN, cfg.WriterRole)
		if err != nil {
			for _, fn := range cleanupFns {
				fn()
			}
			fmt.Fprintln(stderr, "event-scheduler: FnGuide store unavailable")
			if errors.Is(err, fnguide.ErrDSN) || errors.Is(err, fnguide.ErrWrongRole) || errors.Is(err, fnguide.ErrMissingPrivilege) {
				return nil, nil, exitConfiguration
			}
			return nil, nil, exitFailed
		}
		if cfg.FnGuideConsensus.Write {
			if err := store.CheckWriter(ctx); err != nil {
				store.Close()
				for _, fn := range cleanupFns {
					fn()
				}
				fmt.Fprintln(stderr, "event-scheduler: FnGuide writer privileges unavailable")
				if errors.Is(err, fnguide.ErrMissingPrivilege) {
					return nil, nil, exitConfiguration
				}
				return nil, nil, exitFailed
			}
		}
		fnGuideSource = &fnguide.Source{Store: store, Fetcher: fnguide.NewClient(), Writer: store, Write: cfg.FnGuideConsensus.Write}
		cleanupFns = append(cleanupFns, store.Close)
	}
	if cfg.TossSymbolMaster.Enabled {
		writerDSN := os.Getenv(cfg.WriterDSNEnv)
		if strings.TrimSpace(writerDSN) == "" {
			fmt.Fprintf(stderr, "event-scheduler: Toss symbol master disabled: %s is unavailable\n", cfg.WriterDSNEnv)
			tossSymbolMasterDisabled = true
		} else {
			store, err := tosssymbolmaster.OpenPG(ctx, writerDSN, cfg.WriterRole, cfg.TossSymbolMaster.Write)
			if err != nil {
				fmt.Fprintln(stderr, err)
				if code := tossWriterOpenExit(err); code != exitOK {
					for _, fn := range cleanupFns {
						fn()
					}
					return nil, nil, code
				}
				fmt.Fprintln(stderr, "event-scheduler: Toss symbol master disabled; writer role or grants need configuration")
				tossSymbolMasterDisabled = true
			} else {
				credential := os.Getenv(cfg.TossSymbolMaster.GatewaydTokenEnv)
				fetcher, err := tokenfetch.NewClient(cfg.TossSymbolMaster.GatewaydURL, credential)
				if err != nil {
					fmt.Fprintln(stderr, "event-scheduler: Toss gatewayd token path unavailable")
					store.Close()
					tossSymbolMasterDisabled, _ = tossSourceSetupDisposition(err)
				} else if token, tokenErr := quote.NewFetchedToken(fetcher, nil); tokenErr != nil {
					fmt.Fprintln(stderr, "event-scheduler: Toss gatewayd token path unavailable")
					store.Close()
					tossSymbolMasterDisabled, _ = tossSourceSetupDisposition(tokenErr)
				} else if budget, budgetErr := tossSymbolMasterBudget(); budgetErr != nil {
					fmt.Fprintln(stderr, "event-scheduler: Toss rate budget configuration failed")
					store.Close()
					tossSymbolMasterDisabled, _ = tossSourceSetupDisposition(budgetErr)
				} else {
					cleanupFns = append(cleanupFns, store.Close)
					api := tossflows.NewSymbolMasterClient(tossTokenSource{token},
						tossGroupBudget{budget, ratebudget.Key{Provider: "toss", AccountRef: "live-readonly", Endpoint: "STOCK|/api/v1/stocks"}},
						tossGroupBudget{budget, ratebudget.Key{Provider: "toss", AccountRef: "live-readonly", Endpoint: "MARKET_DATA|/api/v1/prices"}})
					tossSymbolMasterSource = &tosssymbolmaster.Source{API: api, Store: store, Write: cfg.TossSymbolMaster.Write}
				}
			}
		}
	}
	cleanup = func() {
		for _, fn := range cleanupFns {
			fn()
		}
	}
	universeSpecs, closeUniverse, code := buildUniverseSpecs(ctx, cfg, universes, checkpointStore, stderr)
	if code != exitOK {
		cleanup()
		return nil, nil, code
	}
	cleanupFns = append(cleanupFns, closeUniverse)
	marketEventSpecs, closeMarketEvents, err := buildMarketEventSpecs(ctx, cfg)
	if err != nil {
		cleanup()
		fmt.Fprintln(stderr, err)
		return nil, nil, exitConfiguration
	}
	cleanupFns = append(cleanupFns, closeMarketEvents)
	scheduler = eventscheduler.NewScheduler(checkpointStore, logger, nil)
	krMarketSpecs, closeKRMarket, err := buildKRMarketDailySpecs(ctx, cfg, stderr, openKRMarketDailyWriter, scheduler.SetDisabledWithReason)
	if err != nil {
		cleanup()
		fmt.Fprintln(stderr, err)
		return nil, nil, exitConfiguration
	}
	cleanupFns = append(cleanupFns, closeKRMarket)
	marketEventSpecs = append(marketEventSpecs, krMarketSpecs...)

	return &wiredScheduler{Scheduler: scheduler, CryptoNotices: cryptoSource, USMovers: usSource, KRNews: newsSource, NaverDisclosures: naverDisclosureSource, NaverResearch: naverResearchSource, KRTradingFlagsKISMaster: flagsKISSource, KRTradingFlagsNaverIntraday: flagsNaverSource, KRXOfficialDaily: krxSource, KRInvestorFlow: investorFlowSource, FnGuideConsensus: fnGuideSource, TossSymbolMaster: tossSymbolMasterSource, TossSymbolMasterDisabled: tossSymbolMasterDisabled, UniverseSpecs: universeSpecs, MarketEventSpecs: marketEventSpecs}, cleanup, exitOK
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

func tossWriterOpenExit(err error) int {
	if errors.Is(err, tosssymbolmaster.ErrWriterConnection) {
		return exitFailed
	}
	return exitOK
}

func tossSourceSetupDisposition(err error) (bool, int) {
	return err != nil, exitOK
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

const krTradingFlagsUsage = `usage: event-scheduler kr-trading-flags -source kis-master|naver-intraday [-write] [-config FILE] [-page-size N]`

// cliNow is the clock the manual lever stamps observed_at with and gates KIS
// master writes on; tests replace it.
var cliNow = time.Now

// kisMasterWriteWindow reports whether at is inside the scheduled KIS master
// window (weekday 07:00-07:59 KST). A manual -write outside it is refused so a
// recovery command cannot stamp a morning baseline over the same day's Naver
// overlay.
func kisMasterWriteWindow(at time.Time) bool {
	local := at.In(kst.Zone)
	return local.Weekday() != time.Saturday && local.Weekday() != time.Sunday && local.Hour() == 7
}

// runKRTradingFlags is the manual lever mirroring auto_trader
// scripts/sync_kr_trading_flags.py. Without -write it is a dry run that prints
// the rows it would write and opens no database; with -write it writes through
// the guarded upsert as the configured writer role. A KIS master write is
// allowed only inside the weekday 07:00-07:59 KST window; the dry run stays
// available for capture and diagnostics at any time.
func runKRTradingFlags(ctx context.Context, args []string, stdout, stderr io.Writer, fetcher krtradingflags.Fetcher) int {
	flags := flag.NewFlagSet("event-scheduler kr-trading-flags", flag.ContinueOnError)
	flags.SetOutput(stderr)
	source := flags.String("source", "", "kis-master or naver-intraday")
	write := flags.Bool("write", false, "write the rows to public.kr_symbol_trading_flags (default: dry run)")
	configPath := flags.String("config", "event-scheduler.toml", "event-scheduler TOML configuration (writer_dsn_env, writer_role)")
	pageSize := flags.Int("page-size", krtradingflags.DefaultNaverPageSize, "naver-intraday only: pageSize sent to the status endpoint")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitUsage
	}
	if flags.NArg() != 0 || (*source != "kis-master" && *source != "naver-intraday") {
		fmt.Fprint(stderr, krTradingFlagsUsage)
		return exitUsage
	}
	if *source == "naver-intraday" && (*pageSize < 1 || *pageSize > krtradingflags.MaxNaverPageSize) {
		fmt.Fprintln(stderr, "event-scheduler kr-trading-flags: -page-size is out of range")
		return exitUsage
	}
	observedAt := cliNow().UTC()
	if *source == "kis-master" && *write && !kisMasterWriteWindow(observedAt) {
		fmt.Fprintln(stderr, "event-scheduler kr-trading-flags: KIS master -write is allowed only on weekdays 07:00-07:59 KST; use the dry run for diagnostics")
		return exitFailed
	}
	var writer krtradingflags.Writer
	cleanup := func() {}
	if *write {
		contents, err := os.ReadFile(*configPath)
		if err != nil {
			fmt.Fprintln(stderr, "event-scheduler kr-trading-flags: configuration file unreadable")
			return exitConfiguration
		}
		cfg, err := eventscheduler.ParseConfig(contents)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return exitConfiguration
		}
		writerDSN := os.Getenv(cfg.WriterDSNEnv)
		if strings.TrimSpace(writerDSN) == "" {
			fmt.Fprintf(stderr, "event-scheduler kr-trading-flags: %s is required for the market-data writer\n", cfg.WriterDSNEnv)
			return exitConfiguration
		}
		pool, err := krmovers.OpenPG(ctx, writerDSN, cfg.WriterRole)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return usMoversWriterExit(err)
		}
		writer = krtradingflags.NewPGStore(pool)
		cleanup = pool.Close
	}
	defer cleanup()
	if fetcher == nil {
		client, err := krtradingflags.NewHTTPClient()
		if err != nil {
			fmt.Fprintln(stderr, "event-scheduler kr-trading-flags: provider rate budget configuration failed")
			return exitConfiguration
		}
		fetcher = client
	}
	var summary krtradingflags.Summary
	var err error
	if *source == "kis-master" {
		summary, err = krtradingflags.SyncKISMaster(ctx, fetcher, writer, observedAt, !*write)
	} else {
		summary, err = krtradingflags.SyncNaverIntraday(ctx, fetcher, writer, observedAt, *pageSize, !*write)
	}
	if err != nil {
		fmt.Fprintln(stderr, err)
		return exitFailed
	}
	encoder := json.NewEncoder(stdout)
	encoder.SetIndent("", "  ")
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(summary); err != nil {
		return exitFailed
	}
	return exitOK
}

const compareFlagsUsage = `usage: event-scheduler compare-flags -from RFC3339 -to RFC3339 -python-dsn-env NAME (-go-dsn-env NAME | -dry-run-file FILE) [-role ROLE] [-sources S1,S2] [-timeout 2m]`

func parseFlagSources(raw string) ([]string, bool) {
	var sources []string
	seen := map[string]bool{}
	for _, item := range strings.Split(raw, ",") {
		source := strings.TrimSpace(item)
		if source == "" {
			continue
		}
		if !krtradingflags.ValidSource(source) {
			return nil, false
		}
		if !seen[source] {
			seen[source] = true
			sources = append(sources, source)
		}
	}
	return sources, true
}

func compareFlagsExit(err error) int {
	if errors.Is(err, krtradingflags.ErrSameDatabase) {
		return exitConfiguration
	}
	var flagErr *krtradingflags.Error
	if errors.As(err, &flagErr) {
		switch flagErr.Reason {
		case "bad_window", "bad_sources", "bad_dry_run_file", "invalid_row":
			return exitUsage
		}
	}
	return exitFailed
}

// warnOutsideWindow makes an out-of-window capture explicit on stderr: a
// dry-run file stamped outside [from, to) contributes zero candidate rows, and
// an empty capture outside the window is diagnosed from its envelope timestamp.
func warnOutsideWindow(stderr io.Writer, report krtradingflags.CompareReport) {
	window := "[" + report.Window.From.UTC().Format(time.RFC3339) + ", " + report.Window.To.UTC().Format(time.RFC3339) + ")"
	if report.CandidateOutsideWindow > 0 {
		fmt.Fprintf(stderr, "event-scheduler compare-flags: %d candidate rows are outside the compare window %s\n", report.CandidateOutsideWindow, window)
	}
	if report.CandidateCaptureOutsideWindow && report.CandidateOutsideWindow == 0 {
		at := "unknown time"
		if report.CandidateCaptureAt != nil {
			at = report.CandidateCaptureAt.UTC().Format(time.RFC3339)
		}
		fmt.Fprintf(stderr, "event-scheduler compare-flags: candidate capture at %s is outside the compare window %s\n", at, window)
	}
	if report.ReferenceOutsideWindow > 0 {
		fmt.Fprintf(stderr, "event-scheduler compare-flags: %d reference rows are outside the compare window %s\n", report.ReferenceOutsideWindow, window)
	}
}

// runCompareFlags compares public.kr_symbol_trading_flags over [from, to)
// between the auto_trader reference database and either a separate candidate
// database or the rows of an event-scheduler kr-trading-flags dry run.
func runCompareFlags(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("event-scheduler compare-flags", flag.ContinueOnError)
	flags.SetOutput(stderr)
	fromRaw := flags.String("from", "", "window start (RFC3339, inclusive)")
	toRaw := flags.String("to", "", "window end (RFC3339, exclusive)")
	pythonEnv := flags.String("python-dsn-env", "", "environment variable holding the auto_trader reference PostgreSQL DSN")
	goEnv := flags.String("go-dsn-env", "", "environment variable holding the Go candidate PostgreSQL DSN")
	dryRunFile := flags.String("dry-run-file", "", "event-scheduler kr-trading-flags dry-run output compared against the reference database")
	role := flags.String("role", krmovers.DefaultRole, "database group role every connection runs as (SET ROLE)")
	sourcesRaw := flags.String("sources", "", "comma-separated sources (default: all, or the dry-run rows' sources)")
	timeout := flags.Duration("timeout", 2*time.Minute, "compare read timeout")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitUsage
	}
	hasGo, hasDryRun := strings.TrimSpace(*goEnv) != "", strings.TrimSpace(*dryRunFile) != ""
	if flags.NArg() != 0 || *fromRaw == "" || *toRaw == "" || strings.TrimSpace(*pythonEnv) == "" || hasGo == hasDryRun || *timeout <= 0 {
		fmt.Fprint(stderr, compareFlagsUsage)
		return exitUsage
	}
	from, err := time.Parse(time.RFC3339Nano, *fromRaw)
	if err != nil {
		fmt.Fprintln(stderr, "event-scheduler compare-flags: -from must be RFC3339")
		return exitUsage
	}
	to, err := time.Parse(time.RFC3339Nano, *toRaw)
	if err != nil || !to.After(from) {
		fmt.Fprintln(stderr, "event-scheduler compare-flags: -to must be RFC3339 after -from")
		return exitUsage
	}
	sources, ok := parseFlagSources(*sourcesRaw)
	if !ok {
		fmt.Fprintln(stderr, "event-scheduler compare-flags: unknown source in -sources")
		return exitUsage
	}
	if len(sources) == 0 && !hasDryRun {
		sources = append([]string(nil), krtradingflags.Sources...)
	}
	pythonDSN := os.Getenv(*pythonEnv)
	if strings.TrimSpace(pythonDSN) == "" {
		fmt.Fprintf(stderr, "event-scheduler compare-flags: %s is unset\n", *pythonEnv)
		return exitConfiguration
	}
	var goDSN string
	if hasGo {
		goDSN = os.Getenv(*goEnv)
		if strings.TrimSpace(goDSN) == "" {
			fmt.Fprintf(stderr, "event-scheduler compare-flags: %s is unset\n", *goEnv)
			return exitConfiguration
		}
	}
	readCtx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	reference, err := krmovers.OpenPG(readCtx, pythonDSN, *role)
	if err != nil {
		fmt.Fprintln(stderr, "event-scheduler compare-flags: reference database connection failed")
		return usMoversWriterExit(err)
	}
	defer reference.Close()
	window := krtradingflags.CompareWindow{From: from.UTC(), To: to.UTC()}
	var report krtradingflags.CompareReport
	if hasDryRun {
		report, err = krtradingflags.CompareDryRun(readCtx, reference, *dryRunFile, window, sources)
	} else {
		candidate, openErr := krmovers.OpenPG(readCtx, goDSN, *role)
		if openErr != nil {
			fmt.Fprintln(stderr, "event-scheduler compare-flags: candidate database connection failed")
			return usMoversWriterExit(openErr)
		}
		defer candidate.Close()
		report, err = krtradingflags.CompareDBs(readCtx, reference, candidate, window, sources)
	}
	if err != nil {
		fmt.Fprintln(stderr, err)
		return compareFlagsExit(err)
	}
	warnOutsideWindow(stderr, report)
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

func runCompare(ctx context.Context, disclosures bool, args []string, stdout, stderr io.Writer) int {
	command, roleDefault := "compare", cryptonotices.DefaultRole
	sourcesRaw, category, market := cryptonotices.UpbitSource+","+cryptonotices.BithumbSource, cryptonotices.Category, cryptonotices.Market
	if disclosures {
		command, roleDefault = "compare-naver-disclosures", ""
		sourcesRaw, category, market = naverdisclosures.Provider, "disclosure", "kr"
	}
	flags := flag.NewFlagSet("event-scheduler "+command, flag.ContinueOnError)
	flags.SetOutput(stderr)
	fromRaw := flags.String("from", "", "window start (RFC3339, inclusive)")
	toRaw := flags.String("to", "", "window end (RFC3339, exclusive)")
	pythonEnv := flags.String("python-dsn-env", "", "environment variable holding the Python-side PostgreSQL DSN")
	goEnv := flags.String("go-dsn-env", "", "environment variable holding the Go-side PostgreSQL DSN")
	role := flags.String("role", roleDefault, "database group role every connection runs as (SET ROLE)")
	if !disclosures {
		flags.StringVar(&sourcesRaw, "sources", sourcesRaw, "comma-separated notice sources")
		flags.StringVar(&category, "category", category, "market_events category")
		flags.StringVar(&market, "market", market, "market_events market")
	}
	timeout := flags.Duration("timeout", 2*time.Minute, "compare read timeout")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		return exitUsage
	}
	if flags.NArg() != 0 || (disclosures && strings.TrimSpace(*role) == "") || *fromRaw == "" || *toRaw == "" || *pythonEnv == "" || *goEnv == "" || *timeout <= 0 {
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
	for _, raw := range strings.Split(sourcesRaw, ",") {
		source := strings.TrimSpace(raw)
		if source != "" && !seenSource[source] {
			seenSource[source] = true
			sources = append(sources, source)
		}
	}
	if len(sources) == 0 || category == "" || market == "" {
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
	pythonKeys, pythonCounts, err := pythonReader.EligibleKeys(readCtx, sources, category, market, window)
	if err != nil {
		fmt.Fprintln(stderr, "event-scheduler compare: python database read failed")
		return exitFailed
	}
	goKeys, goCounts, err := goReader.EligibleKeys(readCtx, sources, category, market, window)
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
