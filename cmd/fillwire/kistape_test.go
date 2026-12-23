package main

import (
	"bytes"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const tapeTestTargets = `{"targets":[{"market":"kr","symbol":"005930","venue":"KRX"}]}`

func tapeTestConfig(t *testing.T, targetsFile string) []byte {
	t.Helper()
	return []byte(`
[kis]
endpoint = "live"

[kis_book_tape]
enabled = true
registration_limit = 40
targets_file = "` + targetsFile + `"
directory = "` + t.TempDir() + `"
`)
}

func TestNXTCalendarErrorLogsOnceAcrossRetries(t *testing.T) {
	malformed := filepath.Join(t.TempDir(), "calendar.json")
	if err := os.WriteFile(malformed, []byte(`null`), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{filepath.Join(t.TempDir(), "missing.json"), malformed} {
		var output bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&output, nil))
		for range 3 {
			calendar, err := loadNXTCalendar(path)
			if calendar != nil || err == nil {
				t.Fatalf("loadNXTCalendar(%q) = %v, %v; want weekday fallback and error", path, calendar, err)
			}
			logNXTCalendarStatus(path, err, logger)
		}
		if got := strings.Count(output.String(), "NXT 기록 달력을 읽지 못해"); got != 1 {
			t.Fatalf("calendar error log count for %q = %d, logs: %s", path, got, output.String())
		}
	}
}

func TestSharedSessionBudgetNotInstalledWhenTargetsFileUnreadable(t *testing.T) {
	budget := sharedSessionBudget(tapeTestConfig(t, filepath.Join(t.TempDir(), "missing.json")),
		true, false, true, "live")
	if budget == nil || budget.slotsOrNil() != nil {
		t.Fatal("a tape config that cannot read targets must leave the other lanes unbudgeted")
	}
}

func TestSessionBudgetFailReleasesOtherLanes(t *testing.T) {
	targets := filepath.Join(t.TempDir(), "targets.json")
	if err := os.WriteFile(targets, []byte(tapeTestTargets), 0o600); err != nil {
		t.Fatal(err)
	}
	budget := sharedSessionBudget(tapeTestConfig(t, targets), true, false, false, "live")
	if budget == nil || budget.slotsOrNil() == nil {
		t.Fatal("expected a live shared budget")
	}
	budget.fail(errors.New("tape cannot start"))
	if budget.slotsOrNil() != nil {
		t.Fatal("a dead recorder must release the shared cap")
	}
}

func TestSharedSessionBudgetPreReservesLiveFutures(t *testing.T) {
	targets := filepath.Join(t.TempDir(), "targets.json")
	if err := os.WriteFile(targets, []byte(tapeTestTargets), 0o600); err != nil {
		t.Fatal(err)
	}
	budget := sharedSessionBudget(tapeTestConfig(t, targets), true, false, true, "live")
	if budget == nil || budget.slotsOrNil() == nil {
		t.Fatal("expected a live shared budget")
	}
	var futures int
	for _, h := range budget.slotsOrNil().Held() {
		if len(h.ID) >= 8 && h.ID[:8] == "futures-" {
			futures++
		}
	}
	if futures != 8 {
		t.Fatalf("futures reservations held = %d, want 8", futures)
	}
}

func TestTapeMirrorDisabledReturnsNilInterface(t *testing.T) {
	mirror, closeMirror, err := tapeMirror(false, "redis://127.0.0.1:1")
	if err != nil {
		t.Fatal(err)
	}
	defer closeMirror()
	if mirror != nil {
		t.Fatalf("disabled mirror = %#v (a typed nil would still be non-nil)", mirror)
	}
	if _, _, err := tapeMirror(true, "not-a-redis-url"); err == nil {
		t.Fatal("invalid Redis URL must reject")
	}
}

func TestTapeRefreshInterval(t *testing.T) {
	t.Setenv("FILLWIRE_TAPE_TEST_TOKEN", "test")
	config := `
[kis_book_tape]
enabled = true
registration_limit = 40
directory = "/tmp/tape"
targets_url = "http://127.0.0.1/targets"
token_env = "FILLWIRE_TAPE_TEST_TOKEN"
`
	for _, tc := range []struct {
		setting string
		want    time.Duration
	}{
		{"", 5 * time.Minute},
		{"refresh_interval = \"1m\"", time.Minute},
		{"refresh_interval = \"59s\"", 0},
		{"refresh_interval = \"\"", 0},
	} {
		got := resolveKisTapeSettings([]byte(config + tc.setting))
		if (got.refreshInterval != tc.want && tc.want != 0) || (got.err != nil) != (tc.want == 0) {
			t.Errorf("setting %q: interval = %v, error = %v", tc.setting, got.refreshInterval, got.err)
		}
	}
}

func TestNXTCalendarConfigFallback(t *testing.T) {
	valid := filepath.Join(t.TempDir(), "calendar.json")
	if err := os.WriteFile(valid, []byte(`{"kr_closed":["2026-12-25"]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	missing := filepath.Join(t.TempDir(), "missing.json")
	malformed := filepath.Join(t.TempDir(), "malformed.json")
	if err := os.WriteFile(malformed, []byte(`null`), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, path string
		calendar   bool
		err        bool
	}{
		{"absent", "", false, false},
		{"valid", valid, true, false},
		{"missing", missing, false, true},
		{"malformed", malformed, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := tapeTestConfig(t, filepath.Join(t.TempDir(), "targets.json"))
			text := strings.TrimSuffix(string(config), "\n")
			if tc.path != "" {
				text += "\nnxt_calendar = \"" + tc.path + "\"\n"
			}
			settings := resolveKisTapeSettings([]byte(text))
			if !settings.enabled || settings.err != nil || settings.limit != 40 || settings.directory == "" {
				t.Fatalf("recorder settings changed: %+v", settings)
			}
			calendar, err := loadNXTCalendar(settings.nxtCalendar)
			if (calendar != nil) != tc.calendar || (err != nil) != tc.err {
				t.Fatalf("calendar=%v error=%v, want calendar=%v error=%v", calendar != nil, err, tc.calendar, tc.err)
			}
		})
	}
}
