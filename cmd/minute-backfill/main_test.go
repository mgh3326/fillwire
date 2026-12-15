package main

import (
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/minutebackfill"
)

func TestCommandRefusesDaytimeBeforeCredentialsOrDB(t *testing.T) {
	calendar := filepath.Join(t.TempDir(), "calendar.json")
	if err := os.WriteFile(calendar, []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	now := func() time.Time { return time.Date(2026, 12, 14, 8, 0, 0, 0, kst.Zone) }
	for _, command := range [][]string{
		{"run", "--symbols", "005930", "--from", "2026-11-30", "--to", "2026-11-30"},
		{"probe", "--days", "2026-11-30"},
	} {
		err := run(t.Context(), append(command, "--calendar", calendar), io.Discard, io.Discard, now)
		if !errors.Is(err, minutebackfill.ErrDaytime) {
			t.Fatalf("%s: wanted daytime refusal before dependencies, got %v", command[0], err)
		}
	}
}

func TestPlanDefaultsAndVerification(t *testing.T) {
	opts, err := parse("run", []string{"--calendar", "fixture.json", "--symbols", "005930",
		"--from", "2026-12-24", "--to", "2026-12-27",
		"--verified", "NH:NXT:2026-01-02=review-1"}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	names, evidence, err := selected("run", opts)
	if err != nil || !slices.Equal(names, []string{"KIS", "NH"}) ||
		evidence[minutebackfill.SourceVenue{Source: "NH", Scope: nxt}].OldestDay != "2026-01-02" ||
		*opts.rates["KIS"] != 4 {
		t.Fatalf("run sources: %v, %v, %v", names, evidence, err)
	}
	cal, err := marketminute.LoadCalendar([]byte(`{"kr_closed":["2026-12-25"]}`))
	if err != nil {
		t.Fatal(err)
	}
	jobs, err := jobsFor("run", opts, cal, time.Time{})
	if err != nil || len(jobs) != 2 || jobs[0].Day != "2026-12-24" || jobs[1].Day != "2026-12-24" {
		t.Fatalf("job calendar: %+v, %v", jobs, err)
	}
	opts.recheck = []string{"nh:NXT"}
	again, err := rechecks(opts, evidence)
	if err != nil || !slices.Equal(again, []minutebackfill.SourceVenue{{Source: "NH", Scope: nxt}}) {
		t.Fatalf("recheck: %v, %v", again, err)
	}
	for _, raw := range []string{"NH:KRX", "KIS:NXT", "NH", "KIWOOM:NXT", "NH:NXT:2026-01-02"} {
		opts.recheck = []string{raw}
		if _, err := rechecks(opts, evidence); err == nil {
			t.Fatalf("accepted --recheck %s", raw)
		}
	}
	flagged, err := parse("run", []string{"--calendar", "fixture.json", "--symbols", "005930",
		"--recheck", "KIWOOM:KRX", "--recheck", "NH:NXT"}, io.Discard)
	if err != nil || !slices.Equal(flagged.recheck, []string{"KIWOOM:KRX", "NH:NXT"}) {
		t.Fatalf("recheck flag: %v, %v", flagged.recheck, err)
	}
	opts.verified = []string{"TOSS:KRX:2026-01-02=review-1"}
	if _, _, err := selected("run", opts); err == nil {
		t.Fatal("accepted Toss for venue-pure KR")
	}

	probe, err := parse("probe", []string{"--calendar", "fixture.json", "--market", "us"}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	samples, err := jobsFor("probe", probe, cal, time.Date(2026, 12, 13, 21, 0, 0, 0, marketminute.Eastern))
	if err != nil || len(samples) != 4 || samples[0].Symbol != "AAPL" || samples[3].Day != "2026-01-13" {
		t.Fatalf("US probe samples: %+v / %v", samples, err)
	}
}

func TestSkipPresentInPiIsRunOnlyAndDefaultsOff(t *testing.T) {
	base := []string{"--calendar", "fixture.json", "--market", "crypto", "--symbols", "KRW-BTC",
		"--from", "2026-11-30", "--to", "2026-11-30"}
	defaults, err := parse("run", base, io.Discard)
	if err != nil || defaults.skipPresentPi {
		t.Fatalf("default run option: %+v, %v", defaults, err)
	}
	optIn, err := parse("run", append(base, "--skip-present-in-pi"), io.Discard)
	if err != nil || !optIn.skipPresentPi {
		t.Fatalf("opt-in run option: %+v, %v", optIn, err)
	}
	if _, err := parse("probe", append(base, "--skip-present-in-pi"), io.Discard); err == nil {
		t.Fatal("probe accepted --skip-present-in-pi")
	}
}

func TestBinaryLinksNoOrderOrSharedIssuerPackage(t *testing.T) {
	cmd := exec.CommandContext(t.Context(), "go", "list", "-deps", "-f", "{{.ImportPath}}", ".")
	output, err := cmd.Output()
	if err != nil {
		t.Fatal(err)
	}
	prefix := "github.com/mgh3326/fillwire/internal/"
	deps := strings.Fields(string(output))
	if !slices.Contains(deps, prefix+"minutebackfill") {
		t.Fatal("go list did not inspect the backfill dependencies")
	}
	for _, part := range []string{"exec", "gokis", "gatewayd", "kislive", "kismockedge", "reader", "tokenfetch", "upbitpriv", "tossapi"} {
		for _, dep := range deps {
			if dep == prefix+part || strings.HasPrefix(dep, prefix+part+"/") {
				t.Errorf("minute-backfill links %s", dep)
			}
		}
	}
}

func TestRunRejectsLiveNHBeforePlanningWrites(t *testing.T) {
	for _, tc := range []struct{ market, venue, symbol string }{
		{"us", "COMBINED", "AAPL"},
		{"kr", "KRX", "005930"},
	} {
		t.Run(tc.market, func(t *testing.T) {
			_, err := parse("run", []string{
				"--calendar", "fixture.json", "--market", tc.market, "--symbols", tc.symbol,
				"--from", "2026-11-30", "--to", "2026-11-30",
				"--verified", "NH:" + tc.venue + ":2026-11-30=fixture",
				"--nh-live", "--nh-minute-time-field", "fixture_time",
			}, io.Discard)
			if err == nil || !strings.Contains(err.Error(), "nh-live") {
				t.Fatalf("run with --nh-live: got %v, want flag rejection", err)
			}
		})
	}
}
