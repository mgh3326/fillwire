package sourcepool

import (
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestComparePassesOnlyOnExactOverlap(t *testing.T) {
	reference := minuteBars("005930", SourceKIS, day0, 90)
	candidate := minuteBars("005930", SourceKiwoom, day0, 90)
	// Same number, different scale: still the same tick.
	candidate[3].Close = candidate[3].Close + ".0"
	report := Compare(SourceKiwoom, HostLive, PoolKRXRegular, reference, candidate, 0)
	if report.Verdict != VerdictPass || report.Overlap != 90 || report.Matched != 90 {
		t.Fatalf("report = %+v, want a 90-minute pass", report)
	}
	if report.Tolerance != Tolerance || report.Reference != ReferenceSource {
		t.Fatalf("report does not state the tolerance and reference: %+v", report)
	}
}

func TestCompareFailsOnAnyDifference(t *testing.T) {
	reference := minuteBars("005930", SourceKIS, day0, 90)
	t.Run("one tick off", func(t *testing.T) {
		candidate := minuteBars("005930", SourceKB, day0, 90)
		candidate[10].High = "70905"
		report := Compare(SourceKB, HostLive, PoolKRXRegular, reference, candidate, 0)
		if report.Verdict != VerdictFail || report.MismatchCount != 1 || report.Mismatches[0].Fields[0] != "high" {
			t.Fatalf("report = %+v, want one high mismatch", report)
		}
	})
	t.Run("volume off by one", func(t *testing.T) {
		candidate := minuteBars("005930", SourceKB, day0, 90)
		candidate[0].Volume = "1001"
		if report := Compare(SourceKB, HostLive, PoolKRXRegular, reference, candidate, 0); report.Verdict != VerdictFail {
			t.Fatalf("a volume difference passed: %+v", report)
		}
	})
	t.Run("KIS minute missing at the candidate", func(t *testing.T) {
		candidate := minuteBars("005930", SourceKB, day0, 90)[:89]
		report := Compare(SourceKB, HostLive, PoolKRXRegular, reference, candidate, 0)
		if report.Verdict != VerdictFail || report.MissingAtCandidate != 1 {
			t.Fatalf("report = %+v, want a missing-minute failure", report)
		}
	})
	t.Run("overlap too small", func(t *testing.T) {
		short := minuteBars("005930", SourceKIS, day0, 10)
		report := Compare(SourceKB, HostLive, PoolKRXRegular, short, minuteBars("005930", SourceKB, day0, 10), 0)
		if report.Verdict != VerdictFail {
			t.Fatalf("a 10-minute overlap passed: %+v", report)
		}
	})
	t.Run("nothing at all", func(t *testing.T) {
		if report := Compare(SourceKB, HostLive, PoolKRXRegular, nil, nil, 0); report.Verdict != VerdictFail {
			t.Fatalf("an empty run passed: %+v", report)
		}
	})
}

func TestCompareHintsAtAOneMinuteLabelOffset(t *testing.T) {
	reference := minuteBars("005930", SourceKIS, day0, 90)
	// The candidate labels each bar by its end: every bar is one minute late.
	candidate := minuteBars("005930", SourceKB, day0.Add(time.Minute), 90)
	report := Compare(SourceKB, HostLive, PoolKRXRegular, reference, candidate, 0)
	if report.Verdict != VerdictFail || !strings.Contains(report.OffsetHint, "-1m0s") {
		t.Fatalf("report = %+v, want a failure with a -1m offset hint", report)
	}
}

func TestReportRoundTripsThroughAFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "kiwoom-krx_regular.json")
	report := passingReport(SourceKiwoom, HostLive, PoolKRXRegular)
	if err := WriteReport(path, report); err != nil {
		t.Fatal(err)
	}
	back, err := ReadReport(path)
	if err != nil {
		t.Fatal(err)
	}
	if back.Verdict != VerdictPass || back.Overlap != report.Overlap || back.Source != SourceKiwoom {
		t.Fatalf("read back %+v", back)
	}
	kiwoom := &fakeSource{name: SourceKiwoom, pools: []Pool{PoolKRXRegular}}
	gate, err := NewGate([]GateEntry{{Source: SourceKiwoom, Pool: PoolKRXRegular, State: GatePassed, Report: path}}, []Source{kiwoom}, nil)
	if err != nil {
		t.Fatalf("NewGate with the written report: %v", err)
	}
	if !gate.Admitted(kiwoom, PoolKRXRegular) {
		t.Fatal("a passed entry backed by a passing report was not admitted")
	}
}

func TestGateAdmitsOnlyConfiguredAndProvenSources(t *testing.T) {
	kis := &fakeSource{name: SourceKIS, pools: Pools()}
	kiwoom := &fakeSource{name: SourceKiwoom, pools: []Pool{PoolKRXRegular}}
	nh := &fakeSource{name: SourceNH, host: HostMock, pools: []Pool{PoolKRXRegular, PoolNXT}}
	sources := []Source{kis, kiwoom, nh}

	gate, err := NewGate(nil, sources, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !gate.Admitted(kis, PoolUSDay) {
		t.Fatal("the KIS reference is not admitted without an entry")
	}
	if gate.Admitted(kiwoom, PoolKRXRegular) || gate.Admitted(nh, PoolKRXRegular) {
		t.Fatal("a source without a gate entry was admitted")
	}

	reports := map[string]Report{
		"kiwoom.json":     passingReport(SourceKiwoom, HostLive, PoolKRXRegular),
		"nh-as-live.json": passingReport(SourceNH, HostLive, PoolKRXRegular),
		"nh-nxt.json":     passingReport(SourceNH, HostMock, PoolNXT),
		"failing.json": func() Report {
			r := passingReport(SourceKiwoom, HostLive, PoolKRXRegular)
			r.Verdict = VerdictFail
			return r
		}(),
		"tiny.json": Compare(SourceKiwoom, HostLive, PoolKRXRegular,
			minuteBars("005930", SourceKIS, day0, 5), minuteBars("005930", SourceKiwoom, day0, 5), 1),
	}
	refused := map[string][]GateEntry{
		"passed without a report":   {{Source: SourceKiwoom, Pool: PoolKRXRegular, State: GatePassed}},
		"missing report file":       {{Source: SourceKiwoom, Pool: PoolKRXRegular, State: GatePassed, Report: "absent.json"}},
		"failing report":            {{Source: SourceKiwoom, Pool: PoolKRXRegular, State: GatePassed, Report: "failing.json"}},
		"report for another pool":   {{Source: SourceNH, Pool: PoolKRXRegular, State: GatePassed, Report: "nh-nxt.json"}},
		"live report for mock host": {{Source: SourceNH, Pool: PoolKRXRegular, State: GatePassed, Report: "nh-as-live.json"}},
		"overlap below minimum":     {{Source: SourceKiwoom, Pool: PoolKRXRegular, State: GatePassed, Report: "tiny.json"}},
		"undeclared pool":           {{Source: SourceKiwoom, Pool: PoolNXT, State: GatePassed, Report: "kiwoom.json"}},
		"entry for the reference":   {{Source: SourceKIS, Pool: PoolKRXRegular, State: GatePassed, Report: "kiwoom.json"}},
		"unknown state":             {{Source: SourceKiwoom, Pool: PoolKRXRegular, State: "auto"}},
		"duplicate": {
			{Source: SourceKiwoom, Pool: PoolKRXRegular, State: GateUnverified},
			{Source: SourceKiwoom, Pool: PoolKRXRegular, State: GatePassed, Report: "kiwoom.json"},
		},
	}
	for name, entries := range refused {
		if _, err := NewGate(entries, sources, reportsFrom(reports)); !errors.Is(err, ErrConfig) {
			t.Errorf("%s: NewGate err = %v, want ErrConfig", name, err)
		}
	}

	gate, err = NewGate([]GateEntry{
		{Source: SourceKiwoom, Pool: PoolKRXRegular, State: GatePassed, Report: "kiwoom.json"},
		{Source: SourceNH, Pool: PoolNXT, State: GatePassed, Report: "nh-nxt.json"},
		{Source: SourceNH, Pool: PoolKRXRegular, State: GateUnverified},
	}, sources, reportsFrom(reports))
	if err != nil {
		t.Fatal(err)
	}
	if !gate.Admitted(kiwoom, PoolKRXRegular) || !gate.Admitted(nh, PoolNXT) {
		t.Fatal("proven sources were not admitted")
	}
	if gate.Admitted(nh, PoolKRXRegular) {
		t.Fatal("an unverified mock-host source was admitted")
	}

	gate.Demote(SourceKiwoom, PoolKRXRegular, "test")
	gate.Demote(SourceKiwoom, PoolKRXRegular, "second reason is ignored")
	if gate.Admitted(kiwoom, PoolKRXRegular) {
		t.Fatal("a demoted source is still admitted")
	}
	if reason := gate.Demoted()[SourceKiwoom+"|"+string(PoolKRXRegular)]; reason != "test" {
		t.Fatalf("demotion reason = %q", reason)
	}
}
