package sourcepool

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/marketminute"
)

func TestEquivalenceReferenceMajority(t *testing.T) {
	for _, tc := range []struct {
		name                                                         string
		kisDiff, kbDiff, candidateDiff                               int
		kisMissing, allMissing                                       int
		kisError, kbError                                            bool
		want                                                         Verdict
		majority, unresolved, kisDeviations, mismatches, fetchErrors int
		reason                                                       string
	}{
		{name: "all agree as decimals", want: VerdictPass, majority: 100},
		{name: "KIS deviates from Kiwoom and KB", kisDiff: 3, want: VerdictPass, majority: 100, kisDeviations: 3},
		{name: "candidate deviates from the majority", candidateDiff: 1, want: VerdictFail, majority: 100, mismatches: 1},
		{name: "five percent split is permitted", kisDiff: 5, kbDiff: 5, want: VerdictPass, majority: 95, unresolved: 5},
		{name: "more than five percent split fails", kisDiff: 6, kbDiff: 6, want: VerdictFail, majority: 94, unresolved: 6, reason: "unresolved minutes 6/100 exceed 5%"},
		{name: "two votes with a missing KIS bar", kisMissing: 3, want: VerdictPass, majority: 100},
		{name: "no references returned a bar", allMissing: 6, want: VerdictFail, majority: 94, unresolved: 6, reason: "unresolved minutes 6/100 exceed 5%"},
		{name: "KIS fetch error cannot vote against the majority", kisError: true, kisDiff: 3, want: VerdictPass, majority: 100, fetchErrors: 1},
		{name: "KB fetch error cannot turn a split into agreement", kisDiff: 6, kbError: true, want: VerdictFail, majority: 94, unresolved: 6, fetchErrors: 1, reason: "unresolved minutes 6/100 exceed 5%"},
		{name: "one readable source cannot pass", kisError: true, kbError: true, want: VerdictFail, unresolved: 100, fetchErrors: 2, reason: "only 1 reference sources were readable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			supply := func(source string, differences, missing int, volume string, failed bool) Source {
				return &fakeSource{name: source, pools: []Pool{PoolKRXRegular}, fetch: func(ctx context.Context, item Item) Result {
					result := barsFor(source)(ctx, item)
					for i := range differences {
						result.Bars[i].Volume = volume
					}
					if source == SourceKiwoom {
						for i := range result.Bars {
							result.Bars[i].Close += ".0"
						}
					}
					if source != SourceNH {
						result.Bars = result.Bars[max(missing, tc.allMissing):]
					}
					if failed {
						// Include partial data to ensure it cannot cast a vote.
						result.Partial = true
						result.Err = errors.New("fixture read failure")
					}
					return result
				}}
			}
			kis := supply(SourceKIS, tc.kisDiff, tc.kisMissing, "41", tc.kisError)
			kiwoom := supply(SourceKiwoom, 0, 0, "", false)
			kb := supply(SourceKB, tc.kbDiff, 0, "42", tc.kbError)
			candidate := supply(SourceNH, tc.candidateDiff, 0, "43", false)
			items := krxItems(1, day0, 100)
			run := &Equivalence{
				References: []Source{kis, kiwoom, kb},
				Candidate:  candidate, Limiter: testLimiter(t, kis, kiwoom, kb, candidate),
			}
			// Read the same window twice. Each venue/symbol/minute and each
			// source's vote must still count only once.
			report, err := run.Run(context.Background(), PoolKRXRegular, append(items, items...))
			if err != nil {
				t.Fatal(err)
			}
			if report.Verdict != tc.want || len(report.MajorityMinutes) != tc.majority ||
				len(report.UnresolvedMinutes) != tc.unresolved || len(report.KISDeviations) != tc.kisDeviations ||
				report.MismatchCount != tc.mismatches || len(report.FetchErrors) != 2*tc.fetchErrors ||
				report.ExtraAtCandidate != 0 {
				t.Fatalf("verdict=%s, majority=%d, unresolved=%d, KIS deviations=%d, mismatches=%d, fetch errors=%d, extra=%d, reasons=%v",
					report.Verdict, len(report.MajorityMinutes), len(report.UnresolvedMinutes), len(report.KISDeviations),
					report.MismatchCount, len(report.FetchErrors), report.ExtraAtCandidate, report.Reasons)
			}
			if tc.reason != "" && !strings.Contains(strings.Join(report.Reasons, "; "), tc.reason) {
				t.Fatalf("reasons %q do not include %q", report.Reasons, tc.reason)
			}
			if !slices.Equal(report.ReferenceSet, []string{SourceKIS, SourceKB, SourceKiwoom}) {
				t.Fatalf("reference set = %v", report.ReferenceSet)
			}
			if tc.kisDeviations != 0 {
				want := Minute{Symbol: items[0].Symbol, Venue: items[0].Venue, TimeUTC: day0.Format(time.RFC3339)}
				if report.KISDeviations[0] != want || report.MajorityMinutes[0].Volume != "1000" ||
					!slices.Equal(report.Deviations[SourceKIS], report.KISDeviations) {
					t.Fatalf("minute=%+v, deviations=%v", report.MajorityMinutes[0], report.Deviations)
				}
			}
			if tc.want == VerdictPass {
				gate, err := NewGate([]GateEntry{{Source: candidate.Name(), Pool: PoolKRXRegular, State: GatePassed, Report: "r"}},
					[]Source{candidate}, reportsFrom(map[string]Report{"r": report}))
				if err != nil || !gate.Admitted(candidate, PoolKRXRegular) {
					t.Fatalf("passing report could not back admission: %v", err)
				}
			}
		})
	}
}

func TestEquivalenceKISOnlyReferenceSetPreservesLegacyReport(t *testing.T) {
	for _, broken := range []bool{false, true} {
		kis := &fakeSource{name: SourceKIS, pools: Pools(), fetch: barsFor(SourceKIS)}
		candidate := &fakeSource{name: SourceKiwoom, pools: Pools(), fetch: func(ctx context.Context, item Item) Result {
			result := barsFor(SourceKiwoom)(ctx, item)
			if broken {
				result.Bars[0].Volume = "1"
			}
			return result
		}}
		items := krxItems(1, day0, 100)
		run := &Equivalence{Reference: kis, Candidate: candidate, Limiter: testLimiter(t, kis, candidate), Now: func() time.Time { return day0 }}
		legacy, err := run.Run(context.Background(), PoolKRXRegular, items)
		if err != nil {
			t.Fatal(err)
		}
		run.Reference = nil
		run.References = []Source{kis}
		report, err := run.Run(context.Background(), PoolKRXRegular, items)
		if err != nil {
			t.Fatal(err)
		}
		want := VerdictPass
		if broken {
			want = VerdictFail
		}
		if report.Verdict != want || !reflect.DeepEqual(report, legacy) || !slices.Equal(report.ReferenceSet, []string{SourceKIS}) {
			t.Fatalf("set report %+v differs from legacy %+v or expected verdict %s", report, legacy, want)
		}
	}
}

type reachableFakeSource struct {
	*fakeSource
	reach time.Duration
}

func (f *reachableFakeSource) Reach(pool Pool) time.Duration { return f.reach }

func TestEquivalenceHonorsCandidateReach(t *testing.T) {
	requestedAt := day0.Add(390 * time.Minute)
	items := krxItems(1, day0, 390)
	kis := &fakeSource{name: SourceKIS, pools: Pools(), fetch: barsFor(SourceKIS)}
	makeCandidate := func(source Source, mismatch bool) Source {
		base := &fakeSource{name: SourceKB, pools: []Pool{PoolKRXRegular}, fetch: func(_ context.Context, item Item) Result {
			bars := minuteBars(item.Symbol, SourceKB, item.From, 390)[30:]
			for i := range bars {
				bars[i].Venue = item.Venue
				if mismatch && i == 3 {
					bars[i].Close = "wrong"
				}
			}
			return Result{Bars: bars}
		}}
		if source == nil {
			return base
		}
		return &reachableFakeSource{fakeSource: base, reach: 360 * time.Minute}
	}
	run := func(candidate Source) Report {
		t.Helper()
		equivalence := &Equivalence{Reference: kis, Candidate: candidate, Limiter: testLimiter(t, kis, candidate),
			MinOverlap: 60, Now: func() time.Time { return requestedAt }}
		report, err := equivalence.Run(context.Background(), PoolKRXRegular, items)
		if err != nil {
			t.Fatal(err)
		}
		return report
	}
	t.Run("declared reach excludes earlier reference minutes", func(t *testing.T) {
		report := run(makeCandidate(&reachableFakeSource{}, false))
		if report.Verdict != VerdictPass || report.OutOfReach != 30 || report.ReferenceBars != 360 ||
			report.MissingAtCandidate != 0 || report.Matched != 360 || report.Overlap != 360 {
			t.Fatalf("report = %+v, want a pass over 360 minutes and 30 out of reach", report)
		}
	})
	t.Run("source without reach still fails on the same missing minutes", func(t *testing.T) {
		report := run(makeCandidate(nil, false))
		if report.Verdict != VerdictFail || report.OutOfReach != 0 || report.ReferenceBars != 390 || report.MissingAtCandidate != 30 {
			t.Fatalf("report = %+v, want a failure with 30 missing minutes", report)
		}
	})
	t.Run("mismatch inside reach still fails", func(t *testing.T) {
		report := run(makeCandidate(&reachableFakeSource{}, true))
		if report.Verdict != VerdictFail || report.OutOfReach != 30 || report.MismatchCount != 1 || report.Matched != 359 {
			t.Fatalf("report = %+v, want an in-reach mismatch and 30 out of reach", report)
		}
	})
}

func TestEquivalenceMajorityHonorsCandidateReach(t *testing.T) {
	requestedAt := day0.Add(390 * time.Minute)
	items := krxItems(1, day0, 390)
	ref := func(name string) *fakeSource {
		return &fakeSource{name: name, pools: []Pool{PoolKRXRegular}, fetch: func(_ context.Context, item Item) Result {
			return Result{Bars: minuteBars(item.Symbol, name, item.From, 390)}
		}}
	}
	kis, kiwoom := ref(SourceKIS), ref(SourceKiwoom)
	base := &fakeSource{name: SourceNH, pools: []Pool{PoolKRXRegular}, fetch: func(_ context.Context, item Item) Result {
		bars := minuteBars(item.Symbol, SourceNH, item.From, 390)[30:]
		return Result{Bars: bars}
	}}
	candidate := &reachableFakeSource{fakeSource: base, reach: 360 * time.Minute}
	run := &Equivalence{References: []Source{kis, kiwoom}, Candidate: candidate,
		Limiter: testLimiter(t, kis, kiwoom, candidate), Now: func() time.Time { return requestedAt }}
	report, err := run.Run(context.Background(), PoolKRXRegular, items)
	if err != nil {
		t.Fatal(err)
	}
	if report.Verdict != VerdictPass || report.OutOfReach != 30 || report.ReferenceBars != 360 ||
		report.MissingAtCandidate != 0 || report.Matched != 360 || len(report.MajorityMinutes) != 360 ||
		len(report.UnresolvedMinutes) != 0 {
		t.Fatalf("report = %+v, want a 360-minute majority pass and 30 out of reach", report)
	}
}

func TestEquivalenceUSKISAndKBShareOneVote(t *testing.T) {
	const pool = PoolUSRegular
	start := time.Date(2026, 12, 11, 14, 30, 0, 0, time.UTC)
	item := Item{Pool: pool, Symbol: "MSFT", Venue: "NASD", From: start, To: start.Add(100 * time.Minute)}
	source := func(name string, differs bool) *fakeSource {
		return &fakeSource{name: name, pools: []Pool{pool}, fetch: func(_ context.Context, item Item) Result {
			bars := minuteBars(item.Symbol, name, item.From, 100)
			for i := range bars {
				bars[i].Venue = item.Venue
				bars[i].SessionSegment = marketminute.SegmentUSRegular
				if differs {
					bars[i].Volume = "50000"
				}
			}
			return Result{Bars: bars}
		}}
	}
	kis, kb := source(SourceKIS, false), source(SourceKB, false)
	independent, candidate := source(SourceToss, true), source(SourceNH, false)
	run := &Equivalence{
		References: []Source{kis, kb, independent},
		Candidate:  candidate, Limiter: testLimiter(t, kis, kb, independent, candidate),
	}
	report, err := run.Run(t.Context(), pool, []Item{item})
	if err != nil {
		t.Fatal(err)
	}
	for _, ref := range []*fakeSource{kis, kb, independent} {
		if got := ref.askedSymbols(); !slices.Equal(got, []string{item.Symbol}) {
			t.Fatalf("reference %s read %v, want one read of %s", ref.Name(), got, item.Symbol)
		}
	}
	if report.Verdict != VerdictFail || len(report.MajorityMinutes) != 0 || len(report.UnresolvedMinutes) != 100 {
		t.Fatalf("verdict=%s, majority=%d, unresolved=%d; want a failed run with all 100 minutes unresolved",
			report.Verdict, len(report.MajorityMinutes), len(report.UnresolvedMinutes))
	}
}
