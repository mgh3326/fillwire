package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/kistape"
	"github.com/mgh3326/fillwire/internal/krcandles"
)

func minuteBarsConfig(t *testing.T, targetsFile, extra string) []byte {
	t.Helper()
	return append(tapeTestConfig(t, targetsFile), []byte(extra)...)
}

func TestMinuteBarsDefaultOff(t *testing.T) {
	settings := resolveKisTapeSettings(tapeTestConfig(t, "/tmp/targets.json"))
	if settings.err != nil || settings.minuteBars.mode != krcandles.ModeOff {
		t.Fatalf("settings %+v", settings)
	}
}

func TestMinuteBarsSettings(t *testing.T) {
	t.Setenv("FILLWIRE_TEST_MINUTE_DSN", "postgres://example.invalid/db")
	t.Setenv("FILLWIRE_TEST_EMPTY", "")
	cases := []struct {
		extra string
		want  string // "" = accepted
	}{
		{"minute_bars = \"shadow\"\nminute_bars_out = \"/x\"\nminute_bars_calendar = \"/c\"\n", ""},
		{"minute_bars = \"dry\"\nminute_bars_calendar = \"/c\"\n", ""},
		{"minute_bars = \"write\"\nminute_bars_dsn_env = \"FILLWIRE_TEST_MINUTE_DSN\"\nminute_bars_calendar = \"/c\"\n", ""},
		{"minute_bars = \"live\"\n", "minute_bars must be"},
		{"minute_bars = \"dry\"\n", "minute_bars_calendar"},
		{"minute_bars = \"shadow\"\nminute_bars_calendar = \"/c\"\n", "minute_bars_out"},
		{"minute_bars = \"dry\"\nminute_bars_out = \"/x\"\nminute_bars_calendar = \"/c\"\n", "minute_bars_out"},
		{"minute_bars = \"write\"\nminute_bars_calendar = \"/c\"\n", "minute_bars_dsn_env"},
		{"minute_bars = \"write\"\nminute_bars_dsn_env = \"FILLWIRE_TEST_EMPTY\"\nminute_bars_calendar = \"/c\"\n", "unset"},
		{"minute_bars_out = \"/x\"\n", "need minute_bars"},
		// Wrong types and unknown minute keys disable only the writer.
		{"minute_bars = true\n", "invalid or unknown minute_bars key"},
		{"minute_bars = \"dry\"\nminute_bars_calendar = 7\n", "invalid or unknown minute_bars key"},
		{"minute_bars_typo = \"x\"\n", "invalid or unknown minute_bars key"},
	}
	for _, tc := range cases {
		settings := resolveKisTapeSettings(minuteBarsConfig(t, "/tmp/targets.json", tc.extra))
		// A minute-writer error never rejects the recorder's own settings.
		if settings.err != nil || !settings.enabled || settings.limit != 40 {
			t.Fatalf("%q: tape settings rejected: %+v", tc.extra, settings)
		}
		switch {
		case tc.want == "" && settings.minuteBarsErr != nil:
			t.Fatalf("%q refused: %v", tc.extra, settings.minuteBarsErr)
		case tc.want != "" && (settings.minuteBarsErr == nil || !strings.Contains(settings.minuteBarsErr.Error(), tc.want)):
			t.Fatalf("%q: err %v, want %q", tc.extra, settings.minuteBarsErr, tc.want)
		case tc.want != "" && settings.minuteBars.mode != krcandles.ModeOff:
			t.Fatalf("%q: a rejected minute writer must stay off", tc.extra)
		}
	}
	// The shared budget is still built for a tape whose minute writer is
	// misconfigured.
	targets := filepath.Join(t.TempDir(), "targets.json")
	if err := os.WriteFile(targets, []byte(tapeTestTargets), 0o600); err != nil {
		t.Fatal(err)
	}
	budget := sharedSessionBudget(minuteBarsConfig(t, targets, "minute_bars = \"write\"\n"), true, false, false, "live")
	if budget == nil || budget.slotsOrNil() == nil {
		t.Fatal("a misconfigured minute writer must not drop the shared budget")
	}
}

// A shadow aggregator built for the tape's targets writes proven KRX bars of
// its KR targets only.
func TestMinuteBarsShadowFromTapeTargets(t *testing.T) {
	dir := t.TempDir()
	calendar := filepath.Join(dir, "calendar.json")
	if err := os.WriteFile(calendar, []byte(`{}`), 0o600); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(dir, "bars.jsonl")
	settings := minuteBarSettings{mode: krcandles.ModeShadow, out: out, calendar: calendar, role: krcandles.DefaultRole}
	targets := []kistape.Target{
		{Market: kistape.MarketKR, Symbol: "005930", Venue: "KRX"},
		{Market: kistape.MarketUS, Symbol: "000660", Venue: "NASD"}, // never a KR bar
	}
	bars, closeBars, err := newMinuteBars(context.Background(), settings, targets, nil)
	if err != nil {
		t.Fatal(err)
	}
	file, err := os.Open("../../internal/krminutews/testdata/trades.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 1<<20), 1<<20)
	for scanner.Scan() {
		var line struct {
			ReceivedAt time.Time `json:"received_at"`
			TR         string    `json:"tr"`
			Raw        string    `json:"raw"`
			Reconnect  bool      `json:"reconnect"`
		}
		if err := json.Unmarshal(scanner.Bytes(), &line); err != nil {
			t.Fatal(err)
		}
		if line.Reconnect {
			bars.Reconnected()
			continue
		}
		bars.Handle(line.TR, []byte(line.Raw), line.ReceivedAt)
	}
	file.Close()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { bars.Run(ctx); close(done) }()
	deadline := time.Now().Add(5 * time.Second)
	for bars.Stats().Result.WouldWrite < 4 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-done
	closeBars()
	data, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) != 4 {
		t.Fatalf("%d shadow rows, want the four proven 005930 bars:\n%s", len(lines), data)
	}
	for _, line := range lines {
		if !strings.Contains(line, `"symbol":"005930","venue":"KRX","session_segment":"KRX_REGULAR","source":"KIS"`) || !strings.Contains(line, `"batch_id":"fillwire-ws-kr-`) {
			t.Fatalf("row %s", line)
		}
	}
}

func TestMinuteBarsUnreadableCalendarIsConfiguration(t *testing.T) {
	_, _, err := newMinuteBars(context.Background(), minuteBarSettings{mode: krcandles.ModeDry, calendar: filepath.Join(t.TempDir(), "missing")}, nil, nil)
	var config minuteBarsConfigError
	if !errors.As(err, &config) {
		t.Fatalf("err %v", err)
	}
}
