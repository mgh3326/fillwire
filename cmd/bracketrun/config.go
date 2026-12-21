package main

import (
	"bytes"
	"errors"
	"os"
	"strings"

	"github.com/mgh3326/fillwire/internal/bracketplan"
	"github.com/pelletier/go-toml/v2"
)

type bracketConfig struct {
	Account        string `toml:"account"`
	Enabled        bool   `toml:"enabled"`
	FactortrailURL string `toml:"factortrail_url"`
	TokenFile      string `toml:"token_file"`
	TokenEnv       string `toml:"token_env"`
	// AutoStop lets -send place stop orders. Off, a stop condition is only
	// recorded and logged.
	AutoStop      bool   `toml:"auto_stop"`
	CalendarFile  string `toml:"calendar_file"`
	HTSID         string `toml:"hts_id"`
	JournalDSNEnv string `toml:"journal_dsn_env"`
	// BookSession is the kis_book_tape session, "live" or "mock", whose KRX
	// books -send judges on.
	BookSession string `toml:"book_session"`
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
