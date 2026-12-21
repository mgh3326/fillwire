package main

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/mgh3326/fillwire/internal/bracketplan"
	"github.com/mgh3326/fillwire/internal/kisread"
)

type claimedTx struct {
	recordingTx
	plan bracketplan.Plan
	sha  string
}

func (tx *claimedTx) Query(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
	if !strings.Contains(sql, "FROM fillwire_exec.plans_seen p") ||
		!strings.Contains(sql, "EXISTS (SELECT 1 FROM fillwire_exec.claims") ||
		strings.Contains(sql, "outcomes") || strings.Contains(sql, "payload") || strings.Contains(sql, "plan_snapshots") {
		return nil, errors.New("dry run attempted to read order evidence")
	}
	tx.steps = append(tx.steps, "read_claim_presence")
	return &claimedPlanRow{plan: tx.plan, sha: tx.sha}, nil
}

type claimedPlanRow struct {
	goneRows
	plan bracketplan.Plan
	sha  string
}

func (r *claimedPlanRow) Scan(dst ...any) error {
	*dst[0].(*string), *dst[1].(*int64), *dst[2].(*string) = r.plan.ID, r.plan.Version, r.sha
	*dst[4].(*bool) = true
	return nil
}

func TestDryRunRecordsClaimedVersionWithoutReadingOrderOrQuote(t *testing.T) {
	p, calendar := previewFixture(t, `{}`)
	sha, err := p.SHA256()
	if err != nil {
		t.Fatal(err)
	}
	readBook := func(context.Context, string, func() time.Time) (kisread.Orderbook, error) {
		t.Fatal("claimed version reached quote reader")
		return kisread.Orderbook{}, nil
	}
	changed := p
	changed.Entry.Price = "invalid"
	for _, tc := range []struct {
		name   string
		listed []bracketplan.Plan
		want   int
	}{
		{"listed", []bracketplan.Plan{p}, 1},
		{"duplicate listed", []bracketplan.Plan{p, p}, 1},
		{"changed body", []bracketplan.Plan{changed}, 1},
		{"absent", nil, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tx := &claimedTx{plan: p, sha: sha}
			list := func(context.Context) (bracketplan.Response, error) {
				return bracketplan.Response{Plans: tc.listed, PageReadAts: []string{fixtureTime().Format(time.RFC3339)}}, nil
			}
			decisions, ends, err := evaluateRecorded(t.Context(), tx, list, fixtureTime)
			if err != nil || !tx.committed || len(ends) != 0 {
				t.Fatalf("claimed-version gate: committed=%t ends=%+v, %v", tx.committed, ends, err)
			}
			if want := []string{"pg_advisory_xact_lock", "read_claim_presence"}; !slices.Equal(tx.steps, want) {
				t.Fatalf("journal steps %v, want %v", tx.steps, want)
			}
			previews, err := previewPlans(t.Context(), decisions, readBook, calendar, fixtureTime)
			if err != nil || len(previews) != tc.want {
				t.Fatalf("claimed-version observations %+v, %v", previews, err)
			}
			if tc.want == 1 {
				got := previews[0]
				if got.Kind != "wait" || got.Reason != "claimed_version_not_judged" || got.QuoteAt != nil ||
					got.Price != 0 || got.Quantity != 0 || got.TargetPrice != 0 || got.StopPrice != 0 || decisions[0].Refusal == nil {
					t.Fatalf("claimed version was judged: %+v", got)
				}
				var out bytes.Buffer
				printDecisions(&out, decisions, ends, previews)
				if strings.Count(out.String(), "reason=claimed_version_not_judged") != 1 {
					t.Fatalf("claimed reason output: %s", &out)
				}
			}
		})
	}
}
