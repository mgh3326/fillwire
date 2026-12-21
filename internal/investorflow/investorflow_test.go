package investorflow

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/eventscheduler"
	"github.com/mgh3326/fillwire/internal/kst"
)

func TestProviderFixtureMatchesATCloseAndFields(t *testing.T) {
	body, err := os.ReadFile(filepath.Join("testdata", "005930_trend_2026-11-24_provider_close.json"))
	if err != nil {
		t.Fatal(err)
	}
	trends, skipped, err := Parse(body, 4)
	if err != nil {
		t.Fatal(err)
	}
	if len(trends) != 4 || len(skipped) != 0 {
		t.Fatalf("rows=%d skipped=%v", len(trends), skipped)
	}
	newest := trends[0]
	if newest.Date.Format("2006-01-02") != "2026-11-24" || newest.Close == nil || *newest.Close != 182900 {
		t.Fatalf("provider close/date mismatch: %+v", newest)
	}
	if newest.ForeignNet == nil || *newest.ForeignNet != 2348072 || newest.InstitutionNet == nil || *newest.InstitutionNet != 1176494 || newest.IndividualNet == nil || *newest.IndividualNet != -3400633 {
		t.Fatalf("flow mismatch: %+v", newest)
	}
	if newest.ChangeRate == nil || *newest.ChangeRate < 1.273 || *newest.ChangeRate > 1.274 {
		t.Fatalf("change rate=%v", newest.ChangeRate)
	}
	if trends[3].ChangeRate != nil {
		t.Fatalf("oldest window row change_rate=%v, want NULL", trends[3].ChangeRate)
	}
}

func TestATRecordedFixturesSkipMalformedRowsAndMapSynthesizedTrend(t *testing.T) {
	read := func(name string) []byte {
		t.Helper()
		body, err := os.ReadFile(filepath.Join("testdata", name))
		if err != nil {
			t.Fatal(err)
		}
		return body
	}
	synth, skipped, err := Parse(read("005930_trend_synthesized.json"), 4)
	if err != nil {
		t.Fatal(err)
	}
	if len(synth) != 4 || len(skipped) != 0 || synth[0].Close == nil || *synth[0].Close != 75500 || synth[0].ChangeRate == nil || *synth[0].ChangeRate < 0.666 || *synth[0].ChangeRate > 0.667 {
		t.Fatalf("synth rows=%+v skipped=%v", synth, skipped)
	}
	malformed, skipped, err := Parse(read("005930_trend_malformed.json"), 4)
	if err != nil {
		t.Fatal(err)
	}
	if len(malformed) == 0 || skipped["invalid date"] != 1 || skipped["invalid numeric field"] < 1 {
		t.Fatalf("malformed rows=%d skipped=%v", len(malformed), skipped)
	}
}

type fakeFetcher map[string][]Trend

func (f fakeFetcher) Fetch(_ context.Context, symbol string, _ int) ([]Trend, map[string]int, error) {
	rows, ok := f[symbol]
	if !ok {
		return nil, nil, context.DeadlineExceeded
	}
	return rows, nil, nil
}

func TestBuildReportsMissingSymbolsAndRanksStreaks(t *testing.T) {
	day := time.Date(2026, 5, 12, 0, 0, 0, 0, time.UTC)
	positive := int64(50)
	negative := int64(-100)
	inst := int64(20)
	fetch := fakeFetcher{"000001": {{Date: day, ForeignNet: &positive, InstitutionNet: &inst}, {Date: day.AddDate(0, 0, -1), ForeignNet: &positive, InstitutionNet: &inst}}, "000002": {{Date: day, ForeignNet: &negative, InstitutionNet: &inst}}}
	rows, warnings := Build(context.Background(), []string{"000001", "000002", "000003"}, fetch, 5, day, 2)
	if len(rows) != 3 || len(warnings) != 1 || !strings.Contains(warnings[0], "000003: fetch failed") {
		t.Fatalf("rows=%d warnings=%v", len(rows), warnings)
	}
	var newest Row
	for _, row := range rows {
		if row.Symbol == "000001" && row.SnapshotDate.Equal(day) {
			newest = row
		}
	}
	if newest.ForeignNetBuyRank == nil || *newest.ForeignNetBuyRank != 1 || newest.ForeignConsecutiveBuyDays == nil || *newest.ForeignConsecutiveBuyDays != 2 || !newest.DoubleBuy {
		t.Fatalf("derived fields=%+v", newest)
	}
}

type fakeStore struct{ writes int }

func (s *fakeStore) ActiveSymbols(context.Context) ([]string, error) { return []string{"000001"}, nil }
func (s *fakeStore) WriteRows(_ context.Context, rows []Row) error   { s.writes += len(rows); return nil }

func TestSourceDoesNotWriteWithoutWriteFlag(t *testing.T) {
	store := &fakeStore{}
	day := time.Date(2026, 12, 21, 18, 10, 0, 0, kst.Zone)
	fetch := fakeFetcher{"000001": {{Date: day, ForeignNet: new(int64), InstitutionNet: new(int64)}}}
	source := &Source{Store: store, Fetcher: fetch, Write: false}
	ctx := eventscheduler.WithScheduledSlot(context.Background(), day)
	_, summary, err := source.Poll(ctx, json.RawMessage(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	if store.writes != 0 {
		t.Fatalf("wrote %d rows with write disabled", store.writes)
	}
	if got := summary.(Summary); got.Written || got.Rows != 1 {
		t.Fatalf("summary=%+v", got)
	}
}

func TestNextPollIsWeekday1810KST(t *testing.T) {
	after := time.Date(2026, 12, 25, 18, 10, 0, 0, kst.Zone)
	if got := (&Source{}).NextPoll(after); got.Format("2006-01-02 15:04 MST") != "2026-12-28 18:10 KST" {
		t.Fatalf("next poll=%s", got)
	}
}

func TestUpsertUsesATConflictKeyAndUpdatesPayload(t *testing.T) {
	for _, part := range []string{"ON CONFLICT ON CONSTRAINT uq_investor_flow_snapshots_market_symbol_date_source", "collected_at=EXCLUDED.collected_at", "updated_at=now()", "close=COALESCE(EXCLUDED.close,public.investor_flow_snapshots.close)", "foreign_consecutive_buy_days=COALESCE(EXCLUDED.foreign_consecutive_buy_days,public.investor_flow_snapshots.foreign_consecutive_buy_days)"} {
		if !strings.Contains(upsertSQL, part) {
			t.Fatalf("upsert SQL missing %q", part)
		}
	}
}
