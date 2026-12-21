package symboluniverse

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestCoverageQuarantinesShrinkingExchangeOrNXTGroup(t *testing.T) {
	for _, market := range []Market{KR, US, Upbit} {
		t.Run(string(market), func(t *testing.T) {
			before, snapshot := map[string]Row{}, map[string]Row{}
			for i := range 50 {
				key := fmt.Sprintf("KEY%03d", i)
				row := Row{Symbol: key, Exchange: "KOSPI", Active: true, NXTEligible: true}
				if market == Upbit {
					row = Row{Market: key, QuoteCurrency: "KRW", Active: true, ObservedAt: new(time.Now())}
					if i > 0 {
						row.ObservedAt = before["KEY000"].ObservedAt
					}
				}
				before[key], snapshot[key] = row, row
			}
			for i := range 4 {
				key := fmt.Sprintf("KEY%03d", i)
				if market == KR {
					row := snapshot[key]
					row.NXTEligible = false
					snapshot[key] = row
				} else {
					delete(snapshot, key)
				}
			}
			if _, err := ValidateApprovedSnapshot(market, snapshot, before, ""); err != nil {
				t.Fatalf("ordinary reduction rejected: %v", err)
			}
			if market == KR {
				row := snapshot["KEY004"]
				row.NXTEligible = false
				snapshot["KEY004"] = row
			} else {
				delete(snapshot, "KEY004")
			}
			if _, err := ValidateApprovedSnapshot(market, snapshot, before, ""); err == nil || !strings.Contains(err.Error(), "universe_coverage_drop") {
				t.Fatalf("anomalous reduction error %v", err)
			}
		})
	}
}

type grantProbe struct {
	t       *testing.T
	missing []string
}

func (p grantProbe) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	p.t.Helper()
	if !strings.Contains(sql, "has_column_privilege") || args[0] != "public.us_symbol_universe" {
		p.t.Fatalf("unexpected query %q args %v", sql, args)
	}
	want := [][]string{
		{"symbol", "exchange", "name_kr", "name_en", "is_active", "is_common_stock"},
		{"symbol", "exchange", "name_kr", "name_en", "is_active"},
		{"exchange", "name_kr", "name_en", "is_active", "updated_at"},
	}
	for i, cols := range want {
		if !slices.Equal(args[i+1].([]string), cols) {
			p.t.Fatalf("privilege group %d: got %v want %v", i, args[i+1], cols)
		}
	}
	return grantResult(p.missing)
}

type grantResult []string

func (r grantResult) Scan(dest ...any) error {
	*dest[0].(*[]string) = r
	return nil
}

func TestUniverseGrantPreflightReportsMissingWriteColumn(t *testing.T) {
	if err := checkPrivileges(t.Context(), grantProbe{t: t}, US); err != nil {
		t.Fatal(err)
	}
	probe := grantProbe{t: t, missing: []string{"UPDATE updated_at"}}
	if err := checkPrivileges(t.Context(), probe, US); err == nil ||
		!strings.Contains(err.Error(), "public.us_symbol_universe: missing writer privileges: UPDATE updated_at") {
		t.Fatalf("missing-grant error = %v", err)
	}
}

func TestConfirmedRebalanceAcceptsOnlyExactSnapshot(t *testing.T) {
	// The published KOSDAQ rebalance removed 80 of 416 eligible securities
	// and admitted 75. Use synthetic keys with the same membership counts.
	before, snapshot := map[string]Row{}, map[string]Row{}
	for i := range 491 {
		key := fmt.Sprintf("%06d", i)
		before[key] = Row{Symbol: key, Exchange: "KOSDAQ", Name: key, Active: true, NXTEligible: i < 416}
		snapshot[key] = Row{Symbol: key, Exchange: "KOSDAQ", Name: key, Active: true, NXTEligible: i >= 80}
	}
	approved, err := ValidateApprovedSnapshot(KR, snapshot, before, "")
	var coverage *CoverageError
	if approved || !errors.As(err, &coverage) || coverage.Missing != 80 || coverage.Active != 416 {
		t.Fatalf("unapproved rebalance should quarantine, approved=%v err=%v", approved, err)
	}
	digest := coverage.Digest
	approved, err = ValidateApprovedSnapshot(KR, snapshot, before, digest)
	if !approved || err != nil || len(Plan(snapshot, before).Update) != 155 {
		t.Fatalf("confirmed rebalance rejected, approved=%v err=%v", approved, err)
	}
	delete(snapshot, "000490")
	if approved, err := ValidateApprovedSnapshot(KR, snapshot, before, digest); approved || err == nil {
		t.Fatalf("approval accepted mismatched snapshot, approved=%v err=%v", approved, err)
	}
}

func TestApprovalCannotBypassStaleObservation(t *testing.T) {
	now := time.Date(2026, 12, 21, 6, 15, 0, 0, time.UTC)
	before := map[string]Row{"KRW-X": {Market: "KRW-X", QuoteCurrency: "KRW", Active: true, ObservedAt: &now}}
	short := map[string]Row{"BTC-X": {Market: "BTC-X", QuoteCurrency: "BTC", Active: true, ObservedAt: new(now.Add(-time.Second))}}
	digest, err := snapshotDigest(Upbit, short)
	if err != nil {
		t.Fatal(err)
	}
	if approved, err := ValidateApprovedSnapshot(Upbit, short, before, digest); approved || !errors.Is(err, failure("universe_stale_observation")) {
		t.Fatalf("approval accepted stale evidence, approved=%v err=%v", approved, err)
	}
}
