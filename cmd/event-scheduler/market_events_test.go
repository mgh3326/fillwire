package main

import (
	"context"
	"testing"

	"github.com/mgh3326/fillwire/internal/eventscheduler"
	"github.com/mgh3326/fillwire/internal/marketevents"
)

func TestMarketEventWriterDefaultOff(t *testing.T) {
	t.Setenv("FINNHUB_API_KEY", "fixture")
	t.Setenv("OPENDART_API_KEY", "fixture")
	// An unusable DSN must never be consulted when either source is off or
	// when the Finnhub source is explicitly enabled for dry-run polling.
	t.Setenv("MARKET_EVENT_TEST_DSN", "invalid-dsn")
	for _, data := range []string{
		"writer_dsn_env='MARKET_EVENT_TEST_DSN'",
		"writer_dsn_env='MARKET_EVENT_TEST_DSN'\n[sources.finnhub_earnings]\nenabled=true",
	} {
		cfg, err := eventscheduler.ParseConfig([]byte(data))
		if err != nil {
			t.Fatal(err)
		}
		specs, closeStores, err := buildMarketEventSpecs(context.Background(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		closeStores()
		want := 0
		if cfg.FinnhubEarnings.Enabled {
			want = 1
		}
		if len(specs) != want {
			t.Fatalf("specs=%d want=%d", len(specs), want)
		}
		for _, spec := range specs {
			if spec.Source.(*marketevents.Source).Writer != nil {
				t.Fatal("writer enabled without explicit write flag")
			}
		}
	}
}

func TestMarketEventWriteRequiresEnable(t *testing.T) {
	for _, source := range []string{"dart_daily", "finnhub_earnings"} {
		if _, err := eventscheduler.ParseConfig([]byte("[sources." + source + "]\nwrite=true")); err == nil {
			t.Fatalf("accepted %s write without enabled", source)
		}
	}
}
