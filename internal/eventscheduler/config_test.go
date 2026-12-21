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
}

func TestParseConfigReadsSourceSettings(t *testing.T) {
	cfg, err := ParseConfig([]byte(`
health_listen = "127.0.0.1:9999"
writer_dsn_env = "W_DSN"
writer_role = "writer"
checkpoint_dsn_env = "C_DSN"

[sources.crypto_notices]
enabled = true
interval = "2m"
pages = 3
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
	}
	for _, input := range cases {
		if _, err := ParseConfig([]byte(input)); err == nil {
			t.Errorf("accepted invalid config %q", strings.TrimSpace(input))
		}
	}
}
