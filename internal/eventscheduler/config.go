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
	HealthListen     string        `toml:"health_listen"`
	WriterDSNEnv     string        `toml:"writer_dsn_env"`
	WriterRole       string        `toml:"writer_role"`
	CheckpointDSNEnv string        `toml:"checkpoint_dsn_env"`
	Sources          SourcesConfig `toml:"sources"`
}

// SourcesConfig names every configurable source. A source is off unless its
// section sets enabled = true.
type SourcesConfig struct {
	CryptoNotices    CryptoNoticesConfig    `toml:"crypto_notices"`
	USMovers         USMoversConfig         `toml:"us_movers"`
	KRXOfficialDaily KRXOfficialDailyConfig `toml:"krx_official_daily"`
	KRUniverse       UniverseConfig         `toml:"kr_symbol_universe"`
	USUniverse       UniverseConfig         `toml:"us_symbol_universe"`
	UpbitUniverse    UniverseConfig         `toml:"upbit_symbol_universe"`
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

// KRXOfficialDailyConfig enables the two fixed KRX post-session collection slots.
type KRXOfficialDailyConfig struct {
	Enabled bool `toml:"enabled"`
	Write   bool `toml:"write"`
}

type UniverseConfig struct {
	Enabled                bool   `toml:"enabled"`
	ApprovedSlot           string `toml:"approved_slot"`
	ApprovedSnapshotSHA256 string `toml:"approved_snapshot_sha256"`
}

// RuntimeConfig is the validated form.
type RuntimeConfig struct {
	HealthListen     string
	WriterDSNEnv     string
	WriterRole       string
	CheckpointDSNEnv string
	CryptoNotices    CryptoNoticesRuntime
	USMovers         USMoversRuntime
	KRXOfficialDaily KRXOfficialDailyRuntime
	KRUniverse       UniverseConfig
	USUniverse       UniverseConfig
	UpbitUniverse    UniverseConfig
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

type KRXOfficialDailyRuntime struct {
	Enabled bool
	Write   bool
}

const (
	DefaultHealthListen     = "127.0.0.1:8793"
	DefaultWriterDSNEnv     = "AT_MARKETDATA_WRITER_DSN"
	DefaultWriterRole       = "at_marketdata_writer"
	DefaultCheckpointDSNEnv = "FILLWIRE_EVENT_SCHEDULER_DSN"
	DefaultCryptoInterval   = 5 * time.Minute
	DefaultCryptoPages      = 5
	DefaultUSMoversInterval = 2 * time.Minute
	minInterval             = 30 * time.Second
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
	out := RuntimeConfig{
		HealthListen:     cfg.HealthListen,
		WriterDSNEnv:     cfg.WriterDSNEnv,
		WriterRole:       cfg.WriterRole,
		CheckpointDSNEnv: cfg.CheckpointDSNEnv,
		CryptoNotices: CryptoNoticesRuntime{
			Enabled:  cfg.Sources.CryptoNotices.Enabled,
			Interval: DefaultCryptoInterval,
			Pages:    DefaultCryptoPages,
		},
		KRUniverse:       cfg.Sources.KRUniverse,
		USUniverse:       cfg.Sources.USUniverse,
		UpbitUniverse:    cfg.Sources.UpbitUniverse,
		USMovers:         USMoversRuntime{Enabled: cfg.Sources.USMovers.Enabled, Interval: DefaultUSMoversInterval, CalendarFile: strings.TrimSpace(cfg.Sources.USMovers.CalendarFile)},
		KRXOfficialDaily: KRXOfficialDailyRuntime{Enabled: cfg.Sources.KRXOfficialDaily.Enabled, Write: cfg.Sources.KRXOfficialDaily.Write},
	}
	if out.KRXOfficialDaily.Write && !out.KRXOfficialDaily.Enabled {
		return RuntimeConfig{}, errors.New("event-scheduler: sources.krx_official_daily.write requires enabled = true")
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
	return out, nil
}
