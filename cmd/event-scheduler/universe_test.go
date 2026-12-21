package main

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/eventscheduler"
	"github.com/mgh3326/fillwire/internal/symboluniverse"
)

func TestSymbolUniversesDefaultOff(t *testing.T) {
	// A checkpoint or writer connection must require these deliberately unset
	// variables. The default configuration must succeed without either.
	t.Setenv("TEST_UNIVERSE_CHECKPOINT_DSN", "")
	t.Setenv("TEST_UNIVERSE_WRITER_DSN", "")
	cfg, err := eventscheduler.ParseConfig([]byte(`
checkpoint_dsn_env = "TEST_UNIVERSE_CHECKPOINT_DSN"
writer_dsn_env = "TEST_UNIVERSE_WRITER_DSN"
[sources.kr_symbol_universe]
[sources.us_symbol_universe]
[sources.upbit_symbol_universe]
`))
	if err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	scheduler, closeStores, code := buildScheduler(t.Context(), cfg, slog.New(slog.DiscardHandler), &stderr)
	if code != exitOK {
		t.Fatalf("default config attempted DB wiring: %d %s", code, stderr.String())
	}
	defer closeStores()
	if len(scheduler.UniverseSpecs) != 0 {
		t.Fatalf("default config registered active collectors: %+v", scheduler.UniverseSpecs)
	}
	configuredUniverses(cfg, scheduler.Scheduler)
	response := httptest.NewRecorder()
	scheduler.Health(response, nil)
	var health struct {
		Sources map[string]eventscheduler.SourceStatus
	}
	if err := json.Unmarshal(response.Body.Bytes(), &health); err != nil || response.Code != http.StatusOK {
		t.Fatalf("health %d %s: %v", response.Code, response.Body, err)
	}
	for _, name := range []string{"kr_symbol_universe", "us_symbol_universe", "upbit_symbol_universe"} {
		if status := health.Sources[name]; status.Enabled || status.State != "disabled" {
			t.Errorf("%s: %+v", name, status)
		}
	}
}

func TestUniverseReplayCommand(t *testing.T) {
	captures := filepath.Join("..", "..", "internal", "symboluniverse", "testdata")
	before := filepath.Join(captures, "upbit-before.json")
	after := filepath.Join(captures, "upbit-after.json")
	args := []string{
		"universe-replay", "-market", "upbit", "-captures", captures, "-before", before,
		"-observed-at", "2026-12-21T06:15:01+09:00",
	}
	window := []string{"-from", "2026-12-21T00:00:00+09:00", "-to", "2026-12-22T00:00:00+09:00"}
	for _, test := range []struct {
		name  string
		extra []string
		code  int
	}{
		{"dry run", nil, exitOK},
		{"parity", append([]string{"-after", after}, window...), exitOK},
		{"mismatch", append([]string{"-after", before}, window...), exitDifference},
	} {
		t.Run(test.name, func(t *testing.T) {
			var out, stderr bytes.Buffer
			code := run(t.Context(), append(args, test.extra...), &out, &stderr)
			if code != test.code {
				t.Fatalf("exit %d, want %d: %s", code, test.code, stderr.String())
			}
			var result symboluniverse.ReplayResult
			if err := json.Unmarshal(out.Bytes(), &result); err != nil {
				t.Fatal(err)
			}
			if result.Counts != (symboluniverse.Counts{Total: 8, Inserted: 7, Updated: 1, Deactivated: 1}) {
				t.Fatalf("counts %+v", result.Counts)
			}
			switch test.name {
			case "dry run":
				if result.Comparison != nil || len(result.Changes.Insert) != 7 || len(result.Changes.Update) != 1 ||
					len(result.Changes.Deactivate) != 1 {
					t.Fatalf("dry run %+v", result)
				}
			case "parity":
				if result.Comparison == nil || len(result.Comparison.Mismatches) != 0 {
					t.Fatalf("parity %+v", result.Comparison)
				}
			case "mismatch":
				if result.Comparison == nil || len(result.Comparison.Mismatches) != 9 {
					t.Fatalf("comparison %+v", result.Comparison)
				}
			}
		})
	}
}

func TestReplayQuarantinesShortAndStaleSnapshots(t *testing.T) {
	captures := filepath.Join("..", "..", "internal", "symboluniverse", "testdata")
	observed, err := time.Parse(time.RFC3339, "2026-12-21T06:15:01+09:00")
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name, code string
		before     []symboluniverse.Row
	}{
		{"short valid Upbit response", "universe_coverage_drop", []symboluniverse.Row{
			{Market: "BTC-OLD", QuoteCurrency: "BTC", Active: true, ObservedAt: &observed},
		}},
		{"stale Upbit response after prior deactivation", "universe_stale_observation", []symboluniverse.Row{
			{Market: "KRW-OLD", QuoteCurrency: "KRW", Active: false, ObservedAt: new(observed.Add(time.Second))},
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			before := filepath.Join(t.TempDir(), "before.json")
			data, err := json.Marshal(test.before)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(before, data, 0o600); err != nil {
				t.Fatal(err)
			}
			var stdout, stderr bytes.Buffer
			got := run(t.Context(), []string{
				"universe-replay", "-market", "upbit", "-captures", captures,
				"-before", before, "-observed-at", observed.Format(time.RFC3339),
			}, &stdout, &stderr)
			if got != exitFailed || stdout.Len() != 0 || !strings.Contains(stderr.String(), test.code) {
				t.Fatalf("exit=%d stdout=%q stderr=%q", got, stdout.String(), stderr.String())
			}
		})
	}
}
