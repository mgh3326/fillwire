package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/mgh3326/fillwire/internal/eventscheduler"
	"github.com/mgh3326/fillwire/internal/krmarketdaily"
)

func TestKRMarketDailyRegistrationDefaultsOff(t *testing.T) {
	scheduler := eventscheduler.NewScheduler(nil, nil, nil)
	off, err := eventscheduler.ParseConfig([]byte(""))
	if err != nil {
		t.Fatal(err)
	}
	specs, closeStore, err := buildKRMarketDailySpecs(context.Background(), off, io.Discard, openKRMarketDailyWriter, scheduler.SetDisabledWithReason)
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
	specs, closeStore, err = buildKRMarketDailySpecs(context.Background(), dry, io.Discard, openKRMarketDailyWriter, scheduler.SetDisabledWithReason)
	if err != nil || len(specs) != 3 {
		t.Fatalf("dry registration: %v %v", specs, err)
	}
	defer closeStore()
	for _, spec := range specs {
		source := spec.Source.(*krmarketdaily.Source)
		if spec.Name != "kr_market_daily_"+source.Mode+"_dry_run" {
			t.Fatalf("dry spec shares writer checkpoint identity: %s", spec.Name)
		}
		if !source.Enabled || source.Write || source.SkipBreadth || source.Writer != nil {
			t.Fatalf("dry registration can write: %+v", source)
		}
	}
}

type grantWriter struct {
	krmarketdaily.Writer
	breadthGrant bool
}

func (grantWriter) CheckWriter(context.Context) error                   { return nil }
func (w grantWriter) HasBreadthSlotGrant(context.Context) (bool, error) { return w.breadthGrant, nil }

func TestKRMarketDailyRegistrationWithBreadthGrant(t *testing.T) {
	calendar := filepath.Join(t.TempDir(), "calendar.json")
	if err := os.WriteFile(calendar, []byte(`{"kr_closed":[]}`), 0600); err != nil {
		t.Fatal(err)
	}
	cfg := eventscheduler.RuntimeConfig{KRMarketDaily: eventscheduler.KRMarketDailyConfig{
		Enabled: true, Write: true, CalendarFile: calendar, CalendarFrom: "2026-01-01", CalendarTo: "2026-12-31",
	}}
	for _, granted := range []bool{false, true} {
		opener := func(context.Context, eventscheduler.RuntimeConfig) (krMarketDailyWriter, func(), error) {
			return grantWriter{breadthGrant: granted}, func() {}, nil
		}
		scheduler := eventscheduler.NewScheduler(nil, nil, nil)
		var stderr bytes.Buffer
		specs, closeStore, err := buildKRMarketDailySpecs(context.Background(), cfg, &stderr, opener, scheduler.SetDisabledWithReason)
		if err != nil {
			t.Fatalf("grant=%v: startup failed: %v", granted, err)
		}
		closeStore()
		modes := map[string]bool{}
		for _, spec := range specs {
			source := spec.Source.(*krmarketdaily.Source)
			modes[source.Mode] = source.Write
			if source.SkipBreadth != (!granted && source.Mode == krmarketdaily.Daily) {
				t.Fatalf("grant=%v mode=%s: SkipBreadth=%v", granted, source.Mode, source.SkipBreadth)
			}
		}
		if len(specs) != 3 || !modes[krmarketdaily.Confirm] || !modes[krmarketdaily.Intraday] || !modes[krmarketdaily.Daily] ||
			strings.Contains(stderr.String(), "hk 9652") == granted {
			t.Fatalf("grant=%v: modes=%v startup notice=%q", granted, modes, stderr.String())
		}
		recorder := httptest.NewRecorder()
		scheduler.Health(recorder, httptest.NewRequest(http.MethodGet, "/healthz", nil))
		var health struct {
			Sources map[string]eventscheduler.SourceStatus `json:"sources"`
		}
		if err := json.Unmarshal(recorder.Body.Bytes(), &health); err != nil {
			t.Fatal(err)
		}
		status, exists := health.Sources["kr_market_daily_breadth"]
		if recorder.Code != http.StatusOK || exists == granted ||
			(exists && (status.Enabled || status.State != "disabled" ||
				!strings.Contains(status.DisabledReason, "kr_market_breadth SELECT") ||
				!strings.Contains(stderr.String(), status.DisabledReason))) {
			t.Fatalf("grant=%v: /healthz status=%d body=%s", granted, recorder.Code, recorder.Body)
		}
	}
}
