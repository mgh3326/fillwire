package sourcepool

import (
	"context"
	"errors"
	"slices"
	"testing"
)

func TestExhaustedKeepsOnlyItemsTheReportProvesEverySourceAnswered(t *testing.T) {
	incomplete := map[string]string{"KIS": FailIncomplete}
	both := map[string]string{"KIS": FailIncomplete, "B": FailIncomplete}
	for name, tc := range map[string]struct {
		report RunReport
		want   []string
	}{
		"nothing unserved":          {RunReport{Items: 1}, nil},
		"one item, one source":      {RunReport{Items: 1, Unserved: []string{"a"}, Removed: incomplete}, []string{"a"}},
		"one item, two sources":     {RunReport{Items: 1, Unserved: []string{"a"}, Removed: both}, []string{"a"}},
		"one source, two items":     {RunReport{Items: 2, Unserved: []string{"a", "b"}, Removed: incomplete}, []string{"a"}},
		"two sources, two items":    {RunReport{Items: 2, Unserved: []string{"a", "b"}, Removed: both}, nil},
		"budget item":               {RunReport{Items: 1, Unserved: []string{"a"}, UnservedBudget: []string{"a"}, Removed: incomplete}, nil},
		"report-wide timeout mark":  {RunReport{Items: 1, Unserved: []string{"a"}, UnservedTimeout: true, Removed: incomplete}, nil},
		"no removal recorded":       {RunReport{Items: 1, Unserved: []string{"a"}}, nil},
		"fetch error":               {RunReport{Items: 1, Unserved: []string{"a"}, Removed: map[string]string{"KIS": FailIncomplete, "B": FailError}}, nil},
		"slow":                      {RunReport{Items: 1, Unserved: []string{"a"}, Removed: map[string]string{"KIS": FailSlow}}, nil},
		"circuit open":              {RunReport{Items: 1, Unserved: []string{"a"}, Removed: map[string]string{"KIS": FailCircuitOpen}}, nil},
		"budget wait":               {RunReport{Items: 1, Unserved: []string{"a"}, Removed: map[string]string{"KIS": FailBudget}}, nil},
		"bars of another item sent": {RunReport{Items: 1, Unserved: []string{"a"}, Removed: map[string]string{"KIS": FailWrongBars}}, nil},
	} {
		if got := tc.report.Exhausted(); !slices.Equal(got, tc.want) {
			t.Errorf("%s: Exhausted = %v, want %v", name, got, tc.want)
		}
	}
}

// The report Run builds, not a hand-written one: a removed source hands the
// rest of its shard back without having been asked about it.
func TestExhaustedOfARunLeavesOutItemsNeverAsked(t *testing.T) {
	incomplete := func(context.Context, Item) Result { return Result{StatusCode: 200, Incomplete: true} }
	broken := func(context.Context, Item) Result { return Result{Err: errors.New("connection reset")} }
	items := krxItems(2, day0, 5)
	run := func(items []Item, sources ...Source) RunReport {
		t.Helper()
		report, err := newRunner(t, admitAll(t, sources...), &memorySink{}, sources...).Run(context.Background(), PoolKRXRegular, items)
		if err != nil {
			t.Fatal(err)
		}
		return report
	}
	source := func(name string, fetch func(context.Context, Item) Result) *fakeSource {
		return &fakeSource{name: name, pools: []Pool{PoolKRXRegular}, fetch: fetch}
	}

	alone := source(SourceKIS, incomplete)
	report := run(items, alone)
	if got := report.Exhausted(); len(report.Unserved) != 2 || !slices.Equal(got, []string{items[0].Key()}) {
		t.Fatalf("unserved %v, exhausted %v", report.Unserved, got)
	}
	if asked := alone.askedSymbols(); !slices.Equal(asked, []string{items[0].Symbol}) {
		t.Fatalf("asked %v", asked)
	}
	report = run(items[:1], source(SourceKIS, incomplete), source(SourceKiwoom, incomplete))
	if got := report.Exhausted(); !slices.Equal(got, []string{items[0].Key()}) {
		t.Fatalf("two sources: unserved %v, exhausted %v", report.Unserved, got)
	}
	report = run(items[:1], source(SourceKIS, incomplete), source(SourceKiwoom, broken))
	if got := report.Exhausted(); len(report.Unserved) != 1 || got != nil {
		t.Fatalf("a transport error: unserved %v, exhausted %v", report.Unserved, got)
	}
}
