// Package eventscheduler is the resident poll framework for fillwire's
// event collectors. Each source has its own poll interval, provider rate
// budget, checkpoint row in fillwire_scheduler.checkpoints, and DB writer; see
// docs/event-scheduler.md.
package eventscheduler

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/pelletier/go-toml/v2"
)

// Config is one event-scheduler TOML file. Unknown keys are refused.
type Config struct {
	HealthListen         string        `toml:"health_listen"`
	WriterDSNEnv         string        `toml:"writer_dsn_env"`
	WriterRole           string        `toml:"writer_role"`
	CheckpointDSNEnv     string        `toml:"checkpoint_dsn_env"`
	KRTargetsURL         string        `toml:"kr_targets_url"`
	KRTargetsTokenEnv    string        `toml:"kr_targets_token_env"`
	KRTargetsTokenHeader string        `toml:"kr_targets_token_header"`
	Sources              SourcesConfig `toml:"sources"`
}

// SourcesConfig names every configurable source. A source is off unless its
// section sets enabled = true.
type SourcesConfig struct {
	KISKSD                      DailyMarketEventConfig            `toml:"kis_ksd"`
	KRMarketDaily               KRMarketDailyConfig               `toml:"kr_market_daily"`
	DARTDaily                   DailyMarketEventConfig            `toml:"dart_daily"`
	FinnhubEarnings             DailyMarketEventConfig            `toml:"finnhub_earnings"`
	CryptoNotices               CryptoNoticesConfig               `toml:"crypto_notices"`
	USMovers                    USMoversConfig                    `toml:"us_movers"`
	NaverDisclosures            EventSourceConfig                 `toml:"naver_disclosures"`
	KRNews                      EventSourceConfig                 `toml:"kr_news"`
	NaverResearch               EventSourceConfig                 `toml:"naver_research"`
	KRXOfficialDaily            KRXOfficialDailyConfig            `toml:"krx_official_daily"`
	KRUniverse                  UniverseConfig                    `toml:"kr_symbol_universe"`
	USUniverse                  UniverseConfig                    `toml:"us_symbol_universe"`
	UpbitUniverse               UniverseConfig                    `toml:"upbit_symbol_universe"`
	KRTradingFlagsKISMaster     KRTradingFlagsKISMasterConfig     `toml:"kr_trading_flags_kis_master"`
	KRTradingFlagsNaverIntraday KRTradingFlagsNaverIntradayConfig `toml:"kr_trading_flags_naver_intraday"`
	KRInvestorFlow              KRInvestorFlowConfig              `toml:"kr_investor_flow"`
	FnGuideConsensus            FnGuideConsensusConfig            `toml:"fnguide_consensus"`
	TossSymbolMaster            TossSymbolMasterConfig            `toml:"toss_symbol_master"`
}

type TossSymbolMasterConfig struct {
	Enabled          bool   `toml:"enabled"`
	Write            bool   `toml:"write"`
	GatewaydURL      string `toml:"gatewayd_url"`
	GatewaydTokenEnv string `toml:"gatewayd_token_env"`
}

// KRInvestorFlowConfig gates the daily investor-flow source and its writes.
type KRInvestorFlowConfig struct {
	Enabled bool `toml:"enabled"`
	Write   bool `toml:"write"`
}

// FnGuideConsensusConfig gates the weekday FnGuide collector and its writes.
type FnGuideConsensusConfig struct {
	Enabled bool `toml:"enabled"`
	Write   bool `toml:"write"`
}

type KRMarketDailyConfig struct {
	Enabled      bool   `toml:"enabled"`
	Write        bool   `toml:"write"`
	CalendarFile string `toml:"calendar_file"`
	CalendarFrom string `toml:"calendar_from"`
	CalendarTo   string `toml:"calendar_to"`
}

type DailyMarketEventConfig struct {
	Enabled      bool   `toml:"enabled"`
	Write        bool   `toml:"write"`
	CalendarFile string `toml:"calendar_file"`
	CalendarFrom string `toml:"calendar_from"`
	CalendarTo   string `toml:"calendar_to"`
	BudgetFile   string `toml:"budget_file"`
	DailyCalls   int    `toml:"daily_calls"`
}

// KRTradingFlagsKISMasterConfig enables the daily KIS master baseline.
type KRTradingFlagsKISMasterConfig struct {
	Enabled  bool   `toml:"enabled"`
	Interval string `toml:"interval"`
}

// KRTradingFlagsNaverIntradayConfig enables the Naver status-list overlay.
type KRTradingFlagsNaverIntradayConfig struct {
	Enabled  bool   `toml:"enabled"`
	Interval string `toml:"interval"`
	PageSize *int   `toml:"page_size"`
}

// EventSourceConfig configures an interval-based Naver source.
type EventSourceConfig struct {
	Enabled  bool   `toml:"enabled"`
	Interval string `toml:"interval"`
}

// KRXOfficialDailyConfig enables the two fixed KRX post-session collection slots.
type KRXOfficialDailyConfig struct {
	Enabled bool `toml:"enabled"`
	Write   bool `toml:"write"`
}

// CryptoNoticesConfig is the first source (Upbit and Bithumb notices).
type CryptoNoticesConfig struct {
	Enabled  bool   `toml:"enabled"`
	Interval string `toml:"interval"`
	Pages    *int   `toml:"pages"`
}

// USMoversConfig enables credential-backed Alpaca and Benzinga surfaces.
type USMoversConfig struct {
	Enabled      bool   `toml:"enabled"`
	Interval     string `toml:"interval"`
	CalendarFile string `toml:"calendar_file"`
}

type UniverseConfig struct {
	Enabled                bool   `toml:"enabled"`
	ApprovedSlot           string `toml:"approved_slot"`
	ApprovedSnapshotSHA256 string `toml:"approved_snapshot_sha256"`
}

// RuntimeConfig is the validated form.
type RuntimeConfig struct {
	KISKSD                      DailyMarketEventConfig
	KRMarketDaily               KRMarketDailyConfig
	DARTDaily                   DailyMarketEventConfig
	FinnhubEarnings             DailyMarketEventConfig
	HealthListen                string
	WriterDSNEnv                string
	WriterRole                  string
	CheckpointDSNEnv            string
	KRTargetsURL                string
	KRTargetsTokenEnv           string
	KRTargetsTokenHeader        string
	CryptoNotices               CryptoNoticesRuntime
	USMovers                    USMoversRuntime
	NaverDisclosures            EventSourceRuntime
	KRNews                      EventSourceRuntime
	NaverResearch               EventSourceRuntime
	KRXOfficialDaily            KRXOfficialDailyRuntime
	KRUniverse                  UniverseConfig
	USUniverse                  UniverseConfig
	UpbitUniverse               UniverseConfig
	KRTradingFlagsKISMaster     KRTradingFlagsKISMasterRuntime
	KRTradingFlagsNaverIntraday KRTradingFlagsNaverIntradayRuntime
	KRInvestorFlow              KRInvestorFlowRuntime
	FnGuideConsensus            FnGuideConsensusRuntime
	TossSymbolMaster            TossSymbolMasterRuntime
}

type TossSymbolMasterRuntime struct {
	Enabled, Write                bool
	GatewaydURL, GatewaydTokenEnv string
}

type KRInvestorFlowRuntime struct {
	Enabled bool
	Write   bool
}

type FnGuideConsensusRuntime struct {
	Enabled bool
	Write   bool
}

// KRTradingFlagsKISMasterRuntime holds the resolved KIS master settings.
type KRTradingFlagsKISMasterRuntime struct {
	Enabled  bool
	Interval time.Duration
}

// KRTradingFlagsNaverIntradayRuntime holds the resolved Naver overlay settings.
type KRTradingFlagsNaverIntradayRuntime struct {
	Enabled  bool
	Interval time.Duration
	PageSize int
}

type EventSourceRuntime struct {
	Enabled  bool
	Interval time.Duration
}

type KRXOfficialDailyRuntime struct {
	Enabled bool
	Write   bool
}

// CryptoNoticesRuntime holds the resolved crypto notices settings.
type CryptoNoticesRuntime struct {
	Enabled  bool
	Interval time.Duration
	Pages    int
}

type USMoversRuntime struct {
	Enabled      bool
	Interval     time.Duration
	CalendarFile string
}

const (
	DefaultHealthListen     = "127.0.0.1:8793"
	DefaultWriterDSNEnv     = "AT_MARKETDATA_WRITER_DSN"
	DefaultWriterRole       = "at_marketdata_writer"
	DefaultCheckpointDSNEnv = "FILLWIRE_EVENT_SCHEDULER_DSN"
	DefaultCryptoInterval   = 5 * time.Minute
	DefaultCryptoPages      = 5
	DefaultUSMoversInterval = 2 * time.Minute

	DefaultKRTradingFlagsKISMasterInterval     = 5 * time.Minute
	MaxKRTradingFlagsKISMasterInterval         = 5 * time.Minute
	DefaultKRTradingFlagsNaverIntradayInterval = 10 * time.Minute
	DefaultKRTradingFlagsNaverPageSize         = 500
	MaxKRTradingFlagsNaverPageSize             = 1000
	minInterval                                = 30 * time.Second
)

// ParseConfig parses and validates one TOML configuration. Defaults keep every
// source off.
func ParseConfig(contents []byte) (RuntimeConfig, error) {
	var cfg Config
	dec := toml.NewDecoder(bytes.NewReader(contents))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return RuntimeConfig{}, errors.New("event-scheduler: invalid TOML or unknown key")
	}
	if strings.TrimSpace(cfg.HealthListen) == "" {
		cfg.HealthListen = DefaultHealthListen
	}
	if strings.TrimSpace(cfg.WriterDSNEnv) == "" {
		cfg.WriterDSNEnv = DefaultWriterDSNEnv
	}
	if strings.TrimSpace(cfg.WriterRole) == "" {
		cfg.WriterRole = DefaultWriterRole
	}
	if strings.TrimSpace(cfg.CheckpointDSNEnv) == "" {
		cfg.CheckpointDSNEnv = DefaultCheckpointDSNEnv
	}
	if strings.TrimSpace(cfg.KRTargetsTokenEnv) == "" {
		cfg.KRTargetsTokenEnv = "RESEARCH_MINUTES_INGEST_TOKEN"
	}
	if strings.TrimSpace(cfg.KRTargetsTokenHeader) == "" {
		cfg.KRTargetsTokenHeader = "X-Research-Minutes-Ingest-Token"
	}
	out := RuntimeConfig{
		HealthListen:         cfg.HealthListen,
		WriterDSNEnv:         cfg.WriterDSNEnv,
		WriterRole:           cfg.WriterRole,
		CheckpointDSNEnv:     cfg.CheckpointDSNEnv,
		KRTargetsURL:         strings.TrimSpace(cfg.KRTargetsURL),
		KRTargetsTokenEnv:    cfg.KRTargetsTokenEnv,
		KRTargetsTokenHeader: cfg.KRTargetsTokenHeader,
		CryptoNotices: CryptoNoticesRuntime{
			Enabled:  cfg.Sources.CryptoNotices.Enabled,
			Interval: DefaultCryptoInterval,
			Pages:    DefaultCryptoPages,
		},
		KRMarketDaily:    cfg.Sources.KRMarketDaily,
		KISKSD:           cfg.Sources.KISKSD,
		DARTDaily:        cfg.Sources.DARTDaily,
		FinnhubEarnings:  cfg.Sources.FinnhubEarnings,
		KRUniverse:       cfg.Sources.KRUniverse,
		USUniverse:       cfg.Sources.USUniverse,
		UpbitUniverse:    cfg.Sources.UpbitUniverse,
		USMovers:         USMoversRuntime{Enabled: cfg.Sources.USMovers.Enabled, Interval: DefaultUSMoversInterval, CalendarFile: strings.TrimSpace(cfg.Sources.USMovers.CalendarFile)},
		NaverDisclosures: EventSourceRuntime{Enabled: cfg.Sources.NaverDisclosures.Enabled, Interval: DefaultCryptoInterval},
		KRNews:           EventSourceRuntime{Enabled: cfg.Sources.KRNews.Enabled, Interval: DefaultCryptoInterval},
		NaverResearch:    EventSourceRuntime{Enabled: cfg.Sources.NaverResearch.Enabled, Interval: 30 * time.Minute},
		KRXOfficialDaily: KRXOfficialDailyRuntime{Enabled: cfg.Sources.KRXOfficialDaily.Enabled, Write: cfg.Sources.KRXOfficialDaily.Write},
		KRTradingFlagsKISMaster: KRTradingFlagsKISMasterRuntime{
			Enabled:  cfg.Sources.KRTradingFlagsKISMaster.Enabled,
			Interval: DefaultKRTradingFlagsKISMasterInterval,
		},
		KRTradingFlagsNaverIntraday: KRTradingFlagsNaverIntradayRuntime{
			Enabled:  cfg.Sources.KRTradingFlagsNaverIntraday.Enabled,
			Interval: DefaultKRTradingFlagsNaverIntradayInterval,
			PageSize: DefaultKRTradingFlagsNaverPageSize,
		},
		KRInvestorFlow:   KRInvestorFlowRuntime{Enabled: cfg.Sources.KRInvestorFlow.Enabled, Write: cfg.Sources.KRInvestorFlow.Write},
		FnGuideConsensus: FnGuideConsensusRuntime{Enabled: cfg.Sources.FnGuideConsensus.Enabled, Write: cfg.Sources.FnGuideConsensus.Write},
		TossSymbolMaster: TossSymbolMasterRuntime{Enabled: cfg.Sources.TossSymbolMaster.Enabled, Write: cfg.Sources.TossSymbolMaster.Write, GatewaydURL: strings.TrimSpace(cfg.Sources.TossSymbolMaster.GatewaydURL), GatewaydTokenEnv: strings.TrimSpace(cfg.Sources.TossSymbolMaster.GatewaydTokenEnv)},
	}
	if out.TossSymbolMaster.Write && !out.TossSymbolMaster.Enabled {
		return RuntimeConfig{}, errors.New("event-scheduler: sources.toss_symbol_master.write requires enabled = true")
	}
	if out.TossSymbolMaster.Enabled && (out.TossSymbolMaster.GatewaydURL == "" || out.TossSymbolMaster.GatewaydTokenEnv == "") {
		return RuntimeConfig{}, errors.New("event-scheduler: sources.toss_symbol_master requires gatewayd_url and gatewayd_token_env")
	}
	if out.KRInvestorFlow.Write && !out.KRInvestorFlow.Enabled {
		return RuntimeConfig{}, errors.New("event-scheduler: sources.kr_investor_flow.write requires enabled = true")
	}
	if out.FnGuideConsensus.Write && !out.FnGuideConsensus.Enabled {
		return RuntimeConfig{}, errors.New("event-scheduler: sources.fnguide_consensus.write requires enabled = true")
	}
	for _, source := range []struct {
		name   string
		config DailyMarketEventConfig
	}{{"dart_daily", out.DARTDaily}, {"finnhub_earnings", out.FinnhubEarnings}, {"kis_ksd", out.KISKSD}} {
		if source.config.Write && !source.config.Enabled {
			return RuntimeConfig{}, fmt.Errorf("event-scheduler: sources.%s.write requires enabled = true", source.name)
		}
	}
	if market := &out.KRMarketDaily; market.Write && !market.Enabled {
		return RuntimeConfig{}, errors.New("event-scheduler: sources.kr_market_daily.write requires enabled = true")
	} else if market.Enabled {
		market.CalendarFile = strings.TrimSpace(market.CalendarFile)
		from, startErr := time.Parse(time.DateOnly, market.CalendarFrom)
		to, endErr := time.Parse(time.DateOnly, market.CalendarTo)
		if market.CalendarFile == "" || startErr != nil || endErr != nil || to.Before(from) {
			return RuntimeConfig{}, errors.New("event-scheduler: sources.kr_market_daily requires calendar_file and calendar coverage dates")
		}
	}

	if out.DARTDaily.Enabled {
		dart := &out.DARTDaily
		dart.BudgetFile = strings.TrimSpace(dart.BudgetFile)
		dart.CalendarFile = strings.TrimSpace(dart.CalendarFile)
		from, startErr := time.Parse(time.DateOnly, dart.CalendarFrom)
		to, endErr := time.Parse(time.DateOnly, dart.CalendarTo)
		if dart.BudgetFile == "" || dart.CalendarFile == "" || startErr != nil || endErr != nil || to.Before(from) {
			return RuntimeConfig{}, errors.New("event-scheduler: sources.dart_daily requires budget_file, calendar_file and calendar coverage dates")
		}
		if dart.DailyCalls == 0 {
			dart.DailyCalls = 3000
		}
		if dart.DailyCalls < 1 || dart.DailyCalls > 10000 {
			return RuntimeConfig{}, errors.New("event-scheduler: sources.dart_daily.daily_calls must be between 1 and 10000")
		}
	}

	if out.KRXOfficialDaily.Write && !out.KRXOfficialDaily.Enabled {
		return RuntimeConfig{}, errors.New("event-scheduler: sources.krx_official_daily.write requires enabled = true")
	}
	for name, pair := range map[string]struct {
		raw string
		out *EventSourceRuntime
	}{
		"kr_news":           {cfg.Sources.KRNews.Interval, &out.KRNews},
		"naver_disclosures": {cfg.Sources.NaverDisclosures.Interval, &out.NaverDisclosures},
		"naver_research":    {cfg.Sources.NaverResearch.Interval, &out.NaverResearch},
	} {
		if strings.TrimSpace(pair.raw) == "" {
			continue
		}
		d, err := time.ParseDuration(pair.raw)
		if err != nil || d < minInterval {
			return RuntimeConfig{}, fmt.Errorf("event-scheduler: sources.%s.interval must be a duration of at least %s", name, minInterval)
		}
		if name == "naver_research" && d != 30*time.Minute {
			return RuntimeConfig{}, errors.New("event-scheduler: sources.naver_research.interval must be 30m")
		}
		if name == "naver_disclosures" && d != DefaultCryptoInterval {
			return RuntimeConfig{}, errors.New("event-scheduler: sources.naver_disclosures.interval must be 5m")
		}
		pair.out.Interval = d
	}
	if raw := strings.TrimSpace(cfg.Sources.CryptoNotices.Interval); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < minInterval {
			return RuntimeConfig{}, fmt.Errorf("event-scheduler: sources.crypto_notices.interval must be a duration of at least %s", minInterval)
		}
		out.CryptoNotices.Interval = d
	}
	if cfg.Sources.CryptoNotices.Pages != nil {
		pages := *cfg.Sources.CryptoNotices.Pages
		if pages < 1 || pages > 20 {
			return RuntimeConfig{}, errors.New("event-scheduler: sources.crypto_notices.pages must be between 1 and 20")
		}
		out.CryptoNotices.Pages = pages
	}
	if raw := strings.TrimSpace(cfg.Sources.USMovers.Interval); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < minInterval {
			return RuntimeConfig{}, fmt.Errorf("event-scheduler: sources.us_movers.interval must be a duration of at least %s", minInterval)
		}
		out.USMovers.Interval = d
	}
	if out.USMovers.Enabled && out.USMovers.CalendarFile == "" {
		return RuntimeConfig{}, errors.New("event-scheduler: sources.us_movers.calendar_file is required when enabled")
	}
	if raw := strings.TrimSpace(cfg.Sources.KRTradingFlagsKISMaster.Interval); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < minInterval {
			return RuntimeConfig{}, fmt.Errorf("event-scheduler: sources.kr_trading_flags_kis_master.interval must be a duration of at least %s", minInterval)
		}
		// The baseline window is 07:00-07:59 KST: a longer cadence could not
		// retry a transient failure inside the window, so clamp the effective
		// interval (an existing interval = "1h" configuration still retries).
		if d > MaxKRTradingFlagsKISMasterInterval {
			d = MaxKRTradingFlagsKISMasterInterval
		}
		out.KRTradingFlagsKISMaster.Interval = d
	}
	if raw := strings.TrimSpace(cfg.Sources.KRTradingFlagsNaverIntraday.Interval); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < minInterval {
			return RuntimeConfig{}, fmt.Errorf("event-scheduler: sources.kr_trading_flags_naver_intraday.interval must be a duration of at least %s", minInterval)
		}
		out.KRTradingFlagsNaverIntraday.Interval = d
	}
	if cfg.Sources.KRTradingFlagsNaverIntraday.PageSize != nil {
		pageSize := *cfg.Sources.KRTradingFlagsNaverIntraday.PageSize
		if pageSize < 1 || pageSize > MaxKRTradingFlagsNaverPageSize {
			return RuntimeConfig{}, fmt.Errorf("event-scheduler: sources.kr_trading_flags_naver_intraday.page_size must be between 1 and %d", MaxKRTradingFlagsNaverPageSize)
		}
		out.KRTradingFlagsNaverIntraday.PageSize = pageSize
	}
	return out, nil
}
