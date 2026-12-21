package main

import (
	"bytes"
	"errors"
	"os"
	"strings"

	"github.com/mgh3326/fillwire/internal/bracketplan"
	"github.com/mgh3326/fillwire/internal/kisread"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/pelletier/go-toml/v2"
)

type bracketConfig struct {
	Account        string `toml:"account"`
	SendEnabled    bool   `toml:"send_enabled"`
	Enabled        bool   `toml:"enabled"`
	FactortrailURL string `toml:"factortrail_url"`
	TokenFile      string `toml:"token_file"`
	TokenEnv       string `toml:"token_env"`
	CalendarFile   string `toml:"calendar_file"`
	// JournalDSNEnv names the environment variable with the journal DSN.
	// Empty, a dry run records nothing.
	JournalDSNEnv string `toml:"journal_dsn_env"`
}

func loadConfig(path string) (bracketConfig, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return bracketConfig{}, errors.New("설정 파일을 읽을 수 없습니다")
	}
	var root struct {
		Bracket map[string]any `toml:"bracket"`
	}
	if err := toml.Unmarshal(raw, &root); err != nil || root.Bracket == nil {
		return bracketConfig{}, errors.New("TOML [bracket] 설정을 읽을 수 없습니다")
	}
	table, err := toml.Marshal(root.Bracket)
	if err != nil {
		return bracketConfig{}, errors.New("TOML [bracket] 설정이 올바르지 않습니다")
	}
	var cfg bracketConfig
	decoder := toml.NewDecoder(bytes.NewReader(table))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&cfg); err != nil {
		return bracketConfig{}, errors.New("TOML [bracket]에 잘못된 키 또는 값이 있습니다")
	}
	if cfg.Account != bracketplan.MockAccount {
		return bracketConfig{}, errors.New("[bracket] account는 kis_mock이어야 합니다")
	}
	return cfg, nil
}

func (cfg bracketConfig) client() (*bracketplan.Client, error) {
	if !cfg.Enabled {
		return nil, errors.New("Factortrail 조회에는 [bracket] enabled = true가 필요합니다")
	}
	file, env := strings.TrimSpace(cfg.TokenFile), strings.TrimSpace(cfg.TokenEnv)
	if (file == "") == (env == "") {
		return nil, errors.New("[bracket] token_file과 token_env 중 하나를 설정해야 합니다")
	}
	var token string
	if file != "" {
		data, err := os.ReadFile(file)
		if err != nil {
			return nil, errors.New("Factortrail 토큰 파일을 읽을 수 없습니다")
		}
		token = string(data)
	} else {
		token = os.Getenv(env)
	}
	return bracketplan.NewClient(cfg.FactortrailURL, token)
}

func (cfg bracketConfig) quoteSource(lookup func(string) string) (quoteReader, *marketminute.Calendar, error) {
	if cfg.CalendarFile == "" {
		return nil, nil, nil
	}
	calendar, err := cfg.calendar()
	if err != nil {
		return nil, nil, err
	}
	client, err := kisread.NewMockOrderbookClient(lookup("KIS_MOCK_APP_KEY"), lookup("KIS_MOCK_APP_SECRET"), lookup("REDIS_URL"))
	if err != nil {
		return nil, nil, errors.New("KIS 모의 호가 설정이 없거나 올바르지 않습니다")
	}
	return client.MockOrderbook, calendar, nil
}

func (cfg bracketConfig) calendar() (*marketminute.Calendar, error) {
	raw, err := os.ReadFile(cfg.CalendarFile)
	if err != nil {
		return nil, errors.New("KRX 휴장일 파일을 읽을 수 없습니다")
	}
	calendar, err := marketminute.LoadCalendar(raw)
	if err != nil {
		return nil, errors.New("KRX 휴장일 파일이 올바르지 않습니다")
	}
	return calendar, nil
}
