package chartapicmd

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/sourcepool"
)

// passingKiwoomReport is a passing gate report for KIWOOM on pool, the only
// evidence a passed entry may cite (sourcepool.Report.backs).
func passingKiwoomReport(pool sourcepool.Pool) sourcepool.Report {
	return sourcepool.Report{
		Version: sourcepool.ReportVersion, Source: sourcepool.SourceKiwoom, Host: sourcepool.HostLive,
		Pool: pool, Reference: sourcepool.ReferenceSource, Verdict: sourcepool.VerdictPass,
		MinOverlap: sourcepool.DefaultMinOverlap, Overlap: sourcepool.DefaultMinOverlap, Matched: sourcepool.DefaultMinOverlap,
		Coverage: 1,
	}
}

// TestKiwoomNXTIsAdmittedOnlyThroughAPassedEntry runs the chart API's own
// candidate path: candidates() reads the -equity-gate file, candidate() builds
// the real kiwoomchart source, and NewGate admits it exactly as equityAdapters
// does.
func TestKiwoomNXTIsAdmittedOnlyThroughAPassedEntry(t *testing.T) {
	dir := t.TempDir()
	calendarPath := filepath.Join(dir, "calendar.json")
	if err := os.WriteFile(calendarPath, []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	nxtReport, krxReport := filepath.Join(dir, "nxt.json"), filepath.Join(dir, "krx.json")
	if err := sourcepool.WriteReport(nxtReport, passingKiwoomReport(sourcepool.PoolNXT)); err != nil {
		t.Fatal(err)
	}
	if err := sourcepool.WriteReport(krxReport, passingKiwoomReport(sourcepool.PoolKRXRegular)); err != nil {
		t.Fatal(err)
	}
	calendar, err := marketminute.LoadCalendar([]byte("{}"))
	if err != nil {
		t.Fatal(err)
	}
	now := func() time.Time { return time.Date(2026, 12, 14, 10, 0, 0, 0, kst.Zone) }
	getenv := func(name string) string {
		if name == "KIWOOM_ACCESS_TOKEN" {
			return "fixture"
		}
		return ""
	}
	kis := &failingEquitySource{name: sourcepool.SourceKIS, pool: sourcepool.PoolKRXRegular}
	cases := []struct {
		name     string
		entries  []sourcepool.GateEntry
		admitted bool
	}{
		{"passed nxt entry with a passing report", []sourcepool.GateEntry{
			{Source: sourcepool.SourceKiwoom, Pool: sourcepool.PoolNXT, State: sourcepool.GatePassed, Report: nxtReport}}, true},
		{"no entry", []sourcepool.GateEntry{}, false},
		{"passed krx_regular entry only", []sourcepool.GateEntry{
			{Source: sourcepool.SourceKiwoom, Pool: sourcepool.PoolKRXRegular, State: sourcepool.GatePassed, Report: krxReport}}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gatePath := filepath.Join(t.TempDir(), "gate.json")
			raw, err := json.Marshal(tc.entries)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(gatePath, raw, 0600); err != nil {
				t.Fatal(err)
			}
			o := equityOptions{kr: true, calendarPath: calendarPath, gatePath: gatePath}
			entries, sources, err := o.candidates(calendar, nil, now, getenv)
			if err != nil {
				t.Fatal(err)
			}
			gate, err := sourcepool.NewGate(entries, append([]sourcepool.Source{kis}, sources...), nil)
			if err != nil {
				t.Fatal(err)
			}
			// The queried source is the one the production candidate path builds.
			kiwoom, err := o.candidate(sourcepool.SourceKiwoom, calendar, nil, now, getenv)
			if err != nil {
				t.Fatal(err)
			}
			if got := gate.Admitted(kiwoom, sourcepool.PoolNXT); got != tc.admitted {
				t.Fatalf("Admitted(KIWOOM, nxt) = %v, want %v", got, tc.admitted)
			}
		})
	}
}
