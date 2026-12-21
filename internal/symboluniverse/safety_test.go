package symboluniverse

import (
	"context"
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
			if err := ValidateSnapshot(market, snapshot, before); err != nil {
				t.Fatalf("ordinary reduction rejected: %v", err)
			}
			if market == KR {
				row := snapshot["KEY004"]
				row.NXTEligible = false
				snapshot["KEY004"] = row
			} else {
				delete(snapshot, "KEY004")
			}
			if err := ValidateSnapshot(market, snapshot, before); err == nil || !strings.Contains(err.Error(), "universe_coverage_drop") {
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
