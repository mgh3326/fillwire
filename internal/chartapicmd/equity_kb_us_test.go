package chartapicmd

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/sourcepool"
)

// passingKBReport is a passing gate report for KB on pool, the only
// evidence a passed entry may cite (sourcepool.Report.backs).
func passingKBReport(pool sourcepool.Pool) sourcepool.Report {
	return sourcepool.Report{
		Version: sourcepool.ReportVersion, Source: sourcepool.SourceKB, Host: sourcepool.HostLive,
		Pool: pool, Reference: sourcepool.ReferenceSource, Verdict: sourcepool.VerdictPass,
		MinOverlap: sourcepool.DefaultMinOverlap, Overlap: sourcepool.DefaultMinOverlap, Matched: sourcepool.DefaultMinOverlap,
		Coverage: 1,
	}
}

// TestKBUSRegularIsAdmittedOnlyThroughAPassedEntry runs the chart API's own
// candidate path: candidates() reads the -equity-gate file, candidate() builds
// the real kbchart source, and NewGate admits it exactly as equityAdapters
// does. KB serves us_regular alongside krx_regular but never us_day: the
// KST day-market minutes are a different venue than KIS_DAY.
func TestKBUSRegularIsAdmittedOnlyThroughAPassedEntry(t *testing.T) {
	dir := t.TempDir()
	calendarPath := filepath.Join(dir, "calendar.json")
	if err := os.WriteFile(calendarPath, []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	usReport, krxReport := filepath.Join(dir, "us.json"), filepath.Join(dir, "krx.json")
	if err := sourcepool.WriteReport(usReport, passingKBReport(sourcepool.PoolUSRegular)); err != nil {
		t.Fatal(err)
	}
	if err := sourcepool.WriteReport(krxReport, passingKBReport(sourcepool.PoolKRXRegular)); err != nil {
		t.Fatal(err)
	}
	calendar, err := marketminute.LoadCalendar([]byte("{}"))
	if err != nil {
		t.Fatal(err)
	}
	now := func() time.Time { return time.Date(2026, 12, 14, 10, 0, 0, 0, kst.Zone) }
	getenv := func(name string) string {
		switch name {
		case "KB_ACCESS_TOKEN":
			return "fixture"
		case "KB_CHART_IP_ADDR":
			return "127.0.0.1"
		case "KB_CHART_MAC_ADDR":
			return "00-00-00-00-00-00"
		}
		return ""
	}
	kis := &failingEquitySource{name: sourcepool.SourceKIS, pool: sourcepool.PoolKRXRegular}
	writeGate := func(t *testing.T, entries []sourcepool.GateEntry) string {
		t.Helper()
		gatePath := filepath.Join(t.TempDir(), "gate.json")
		raw, err := json.Marshal(entries)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(gatePath, raw, 0600); err != nil {
			t.Fatal(err)
		}
		return gatePath
	}
	cases := []struct {
		name     string
		entries  []sourcepool.GateEntry
		admitted bool
	}{
		{"passed us_regular entry with a passing report", []sourcepool.GateEntry{
			{Source: sourcepool.SourceKB, Pool: sourcepool.PoolUSRegular, State: sourcepool.GatePassed, Report: usReport}}, true},
		{"no entry", []sourcepool.GateEntry{}, false},
		{"passed krx_regular entry only", []sourcepool.GateEntry{
			{Source: sourcepool.SourceKB, Pool: sourcepool.PoolKRXRegular, State: sourcepool.GatePassed, Report: krxReport}}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			o := equityOptions{kr: true, us: true, kbClass: "kospi", calendarPath: calendarPath, gatePath: writeGate(t, tc.entries)}
			entries, sources, err := o.candidates(calendar, nil, now, getenv)
			if err != nil {
				t.Fatal(err)
			}
			gate, err := sourcepool.NewGate(entries, append([]sourcepool.Source{kis}, sources...), nil)
			if err != nil {
				t.Fatal(err)
			}
			// The queried source is the one the production candidate path builds.
			kb, err := o.candidate(sourcepool.SourceKB, calendar, nil, now, getenv)
			if err != nil {
				t.Fatal(err)
			}
			if got := gate.Admitted(kb, sourcepool.PoolUSRegular); got != tc.admitted {
				t.Fatalf("Admitted(KB, us_regular) = %v, want %v", got, tc.admitted)
			}
			if gate.Admitted(kb, sourcepool.PoolUSDay) {
				t.Fatal("KB admitted on us_day, which it does not serve")
			}
		})
	}

	t.Run("unverified entry is refused before any source opens", func(t *testing.T) {
		o := equityOptions{kr: true, us: true, kbClass: "kospi", calendarPath: calendarPath,
			gatePath: writeGate(t, []sourcepool.GateEntry{
				{Source: sourcepool.SourceKB, Pool: sourcepool.PoolUSRegular, State: sourcepool.GateUnverified}})}
		if _, _, err := o.candidates(calendar, nil, now, getenv); err == nil || !strings.Contains(err.Error(), "passed entries") {
			t.Fatalf("unverified entry error = %v", err)
		}
	})

	t.Run("us_day entry names a pool KB does not serve", func(t *testing.T) {
		usDayReport := filepath.Join(dir, "us_day.json")
		if err := sourcepool.WriteReport(usDayReport, passingKBReport(sourcepool.PoolUSDay)); err != nil {
			t.Fatal(err)
		}
		o := equityOptions{kr: true, us: true, kbClass: "kospi", calendarPath: calendarPath,
			gatePath: writeGate(t, []sourcepool.GateEntry{
				{Source: sourcepool.SourceKB, Pool: sourcepool.PoolUSDay, State: sourcepool.GatePassed, Report: usDayReport}})}
		entries, sources, err := o.candidates(calendar, nil, now, getenv)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := sourcepool.NewGate(entries, append([]sourcepool.Source{kis}, sources...), nil); err == nil {
			t.Fatal("NewGate accepted a KB us_day entry")
		}
	})
}
