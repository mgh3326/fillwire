package main

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/mgh3326/fillwire/internal/eventscheduler"
	"github.com/mgh3326/fillwire/internal/krmarketdaily"
)

func TestKRMarketDailyRegistrationDefaultsOff(t *testing.T) {
	off, err := eventscheduler.ParseConfig([]byte(""))
	if err != nil {
		t.Fatal(err)
	}
	specs, closeStore, err := buildKRMarketDailySpecs(context.Background(), off)
	if err != nil || len(specs) != 0 {
		t.Fatalf("default registration: %v %v", specs, err)
	}
	closeStore()
	if _, err := eventscheduler.ParseConfig([]byte("[sources.kr_market_daily]\nwrite = true\n")); err == nil {
		t.Fatal("write without enable was accepted")
	}

	calendar := filepath.Join(t.TempDir(), "calendar.json")
	if err := os.WriteFile(calendar, []byte(`{"kr_closed":[]}`), 0600); err != nil {
		t.Fatal(err)
	}
	dry, err := eventscheduler.ParseConfig([]byte(
		"[sources.kr_market_daily]\nenabled = true\ncalendar_file = " + strconv.Quote(calendar) +
			"\ncalendar_from = '2026-01-01'\ncalendar_to = '2026-12-31'\n"))
	if err != nil {
		t.Fatal(err)
	}
	specs, closeStore, err = buildKRMarketDailySpecs(context.Background(), dry)
	if err != nil || len(specs) != 3 {
		t.Fatalf("dry registration: %v %v", specs, err)
	}
	defer closeStore()
	for _, spec := range specs {
		source := spec.Source.(*krmarketdaily.Source)
		if spec.Name != "kr_market_daily_"+source.Mode+"_dry_run" {
			t.Fatalf("dry spec shares writer checkpoint identity: %s", spec.Name)
		}
		if !source.Enabled || source.Write || source.Writer != nil {
			t.Fatalf("dry registration can write: %+v", source)
		}
	}
}
