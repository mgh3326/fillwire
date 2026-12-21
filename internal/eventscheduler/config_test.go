package eventscheduler

import (
	"strings"
	"testing"
	"time"
)

func TestParseConfigDefaultsEverySourceOff(t *testing.T) {
	cfg, err := ParseConfig(nil)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.HealthListen != DefaultHealthListen || cfg.WriterDSNEnv != DefaultWriterDSNEnv ||
		cfg.WriterRole != DefaultWriterRole || cfg.CheckpointDSNEnv != DefaultCheckpointDSNEnv {
		t.Fatalf("defaults %+v", cfg)
	}
	if cfg.CryptoNotices.Enabled || cfg.CryptoNotices.Interval != DefaultCryptoInterval || cfg.CryptoNotices.Pages != DefaultCryptoPages {
		t.Fatalf("source defaults %+v", cfg.CryptoNotices)
	}
	if cfg.USMovers.Enabled || cfg.USMovers.Interval != DefaultUSMoversInterval || cfg.USMovers.CalendarFile != "" {
		t.Fatalf("US movers defaults %+v", cfg.USMovers)
	}
	if cfg.KRNews.Enabled || cfg.KRNews.Interval != DefaultCryptoInterval {
		t.Fatalf("KR news source defaults: %+v", cfg.KRNews)
	}
	if cfg.KRXOfficialDaily.Enabled || cfg.KRXOfficialDaily.Write {
		t.Fatalf("KRX official daily defaults: %+v", cfg.KRXOfficialDaily)
	}
}

func TestParseConfigReadsSourceSettings(t *testing.T) {
	cfg, err := ParseConfig([]byte(`
health_listen = "127.0.0.1:9999"
writer_dsn_env = "W_DSN"
writer_role = "writer"
checkpoint_dsn_env = "C_DSN"
kr_targets_url = "https://at.example/trading/api/research-minutes/targets"

[sources.crypto_notices]
enabled = true
interval = "2m"
pages = 3

[sources.us_movers]
enabled = true
interval = "2m"
calendar_file = "calendar.json"

[sources.kr_news]
enabled = true
interval = "3m"

[sources.krx_official_daily]
enabled = true
write = true

`))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.HealthListen != "127.0.0.1:9999" || cfg.WriterDSNEnv != "W_DSN" || cfg.WriterRole != "writer" || cfg.CheckpointDSNEnv != "C_DSN" {
		t.Fatalf("cfg %+v", cfg)
	}
	if !cfg.CryptoNotices.Enabled || cfg.CryptoNotices.Interval != 2*time.Minute || cfg.CryptoNotices.Pages != 3 {
		t.Fatalf("source %+v", cfg.CryptoNotices)
	}
	if !cfg.USMovers.Enabled || cfg.USMovers.Interval != 2*time.Minute || cfg.USMovers.CalendarFile != "calendar.json" {
		t.Fatalf("US movers %+v", cfg.USMovers)
	}
	if cfg.KRTargetsURL != "https://at.example/trading/api/research-minutes/targets" || cfg.KRTargetsTokenEnv != "RESEARCH_MINUTES_INGEST_TOKEN" || cfg.KRTargetsTokenHeader != "X-Research-Minutes-Ingest-Token" {
		t.Fatalf("target API config %+v", cfg)
	}
	if !cfg.KRNews.Enabled || cfg.KRNews.Interval != 3*time.Minute {
		t.Fatalf("KR news source=%+v", cfg.KRNews)
	}
	if !cfg.KRXOfficialDaily.Enabled || !cfg.KRXOfficialDaily.Write {
		t.Fatalf("KRX official daily=%+v", cfg.KRXOfficialDaily)
	}
}

func TestParseConfigRejectsUnknownKeysAndInvalidValues(t *testing.T) {
	cases := []string{
		`unknown = true`,
		`[sources.unknown]
enabled = true`,
		`[sources.crypto_notices]
interval = "29s"`,
		`[sources.crypto_notices]
interval = "soon"`,
		`[sources.crypto_notices]
pages = 21`,
		`[sources.crypto_notices]
pages = 0`,
		`[sources.crypto_notices]
pages = -1`,
		`[sources.crypto_notices]
enabled = "yes"`,
		`[sources.us_movers]
enabled = true`,
		`[sources.kr_news]
interval = "29s"`,
		`[sources.krx_official_daily]
write = true`,
		`[sources.us_movers]
interval = "29s"`,
	}
	for _, input := range cases {
		if _, err := ParseConfig([]byte(input)); err == nil {
			t.Errorf("accepted invalid config %q", strings.TrimSpace(input))
		}
	}
}
