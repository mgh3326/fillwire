package main

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/kistape"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/ratebudget"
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
	path := filepath.Join(t.TempDir(), "calendar.json")
	var output bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&output, nil))
	status := &nxtCalendarStatus{}
	read := func() *marketminute.Calendar {
		calendar, err := loadNXTCalendar(path)
		status.log(path, err, logger)
		return calendar
	}
	if calendar := read(); calendar != nil {
		t.Fatalf("first missing-file start calendar = %v", calendar)
	}
	if calendar := read(); calendar != nil {
		t.Fatalf("second missing-file start calendar = %v", calendar)
	}
	if got := strings.Count(output.String(), "NXT 기록 달력을 읽지 못해"); got != 1 {
		t.Fatalf("same failure logged %d times: %s", got, output.String())
	}
	if err := os.WriteFile(path, []byte(`{"kr_closed":["2026-12-25"]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if calendar := read(); calendar == nil || !calendar.KRTradingDay(time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("valid calendar was not loaded on next start: %v", calendar)
	}
	if got := strings.Count(output.String(), "NXT 기록 달력을 사용합니다"); got != 1 {
		t.Fatalf("success logged %d times: %s", got, output.String())
	}
	if err := os.WriteFile(path, []byte(`null`), 0o600); err != nil {
		t.Fatal(err)
	}
	if calendar := read(); calendar != nil {
		t.Fatalf("malformed calendar = %v", calendar)
	}
	if got := strings.Count(output.String(), "NXT 기록 달력을 읽지 못해"); got != 2 {
		t.Fatalf("failure after success logged %d total times: %s", got, output.String())
	}
}

func TestNXTCalendarStatusLogsChangedFailuresAndUnsetOnce(t *testing.T) {
	var output bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&output, nil))
	status := &nxtCalendarStatus{}
	status.log("calendar.json", errors.New("first failure"), logger)
	status.log("calendar.json", errors.New("first failure"), logger)
	status.log("calendar.json", errors.New("second failure"), logger)
	status.log("", nil, logger)
	status.log("", nil, logger)
	if got := strings.Count(output.String(), "NXT 기록 달력을 읽지 못해"); got != 2 {
		t.Fatalf("changed failures logged %d times: %s", got, output.String())
	}
	if got := strings.Count(output.String(), "NXT 기록 달력이 설정되지 않아"); got != 1 {
		t.Fatalf("unset calendar logged %d times: %s", got, output.String())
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

func TestNXTCalendarStartupWiring(t *testing.T) {
	valid := filepath.Join(t.TempDir(), "valid.json")
	if err := os.WriteFile(valid, []byte(`{"kr_closed":["2026-12-25"]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	malformed := filepath.Join(t.TempDir(), "malformed.json")
	if err := os.WriteFile(malformed, []byte(`null`), 0o600); err != nil {
		t.Fatal(err)
	}
	targets := filepath.Join(t.TempDir(), "targets.json")
	if err := os.WriteFile(targets, []byte(tapeTestTargets), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		path string
		want bool
	}{
		{name: "missing", path: filepath.Join(t.TempDir(), "missing.json")},
		{name: "malformed", path: malformed},
		{name: "valid", path: valid, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var output bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&output, nil))
			// The lane's constructor is wrapped, not replaced: it records the
			// config runKISTape hands over and then runs the real kistape.New.
			var configs []kistape.Config
			previous := newKISTapeLane
			newKISTapeLane = func(cfg kistape.Config) (*kistape.Lane, error) {
				configs = append(configs, cfg)
				return previous(cfg)
			}
			t.Cleanup(func() { newKISTapeLane = previous })
			config := strings.TrimSuffix(string(tapeTestConfig(t, targets)), "\n") + "\nnxt_calendar = \"" + tc.path + "\"\n"
			slots, err := ratebudget.NewSlots(kisTapeLimitMax)
			if err != nil {
				t.Fatal(err)
			}
			budget := &sessionBudget{slots: slots, limit: kisTapeLimitMax}
			// A published session stands in for the KIS session. The recorder
			// attaches to it, and runKISTape reaches ready only after the real
			// constructor has accepted the config and the lane is running.
			hub := newKISHub()
			sessionCtx, cancelSession := context.WithCancel(context.Background())
			defer cancelSession()
			hub.publish(&kisSession{Session: fakeKISSession{}, ctx: sessionCtx, cancel: cancelSession})
			runCtx, cancelRun := context.WithCancel(context.Background())
			defer cancelRun()
			ready := make(chan struct{})
			done := make(chan error, 1)
			go func() {
				done <- runKISTape(runCtx, []byte(config), hub, logger, budget, func() { close(ready) })
			}()
			select {
			case <-ready:
			case err := <-done:
				t.Fatalf("runKISTape returned before the ready callback: %v", err)
			}
			cancelRun()
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Fatalf("runKISTape error after ready = %v, want the run's cancellation", err)
			}
			if len(configs) != 1 {
				t.Fatalf("recorder lanes built = %d, want 1", len(configs))
			}
			if (configs[0].Calendar != nil) != tc.want {
				t.Fatalf("calendar handed to kistape.New present=%v, want %v", configs[0].Calendar != nil, tc.want)
			}
			gotErrors := strings.Count(output.String(), "NXT 기록 달력을 읽지 못해")
			wantErrors := 0
			if !tc.want {
				wantErrors = 1
			}
			if gotErrors != wantErrors {
				t.Fatalf("calendar errors logged=%d, want %d: %s", gotErrors, wantErrors, output.String())
			}
		})
	}
}
