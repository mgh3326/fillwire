package investorflow

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/eventscheduler"
	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/naverbudget"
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

func TestParseAcceptsNativeJSONNumbersLikeAT(t *testing.T) {
	body := []byte(`[{"bizdate":"20260928","foreignerPureBuyQuant":4513767,"organPureBuyQuant":"+1,234,567","individualPureBuyQuant":-5748334,"closePrice":75500.0,"accumulatedTradingVolume":12345678,"foreignerHoldRatio":46.64},{"bizdate":"20260925","foreignerPureBuyQuant":"-500,000","organPureBuyQuant":-200000.0,"individualPureBuyQuant":"+700,000","closePrice":"75,000"}]`)
	rows, skipped, err := Parse(body, 5)
	if err != nil || len(rows) != 2 || len(skipped) != 0 {
		t.Fatalf("rows=%+v skipped=%v err=%v", rows, skipped, err)
	}
	if rows[0].ForeignNet == nil || *rows[0].ForeignNet != 4513767 || rows[0].Close == nil || *rows[0].Close != 75500 || rows[0].Volume == nil || *rows[0].Volume != 12345678 {
		t.Fatalf("native numeric fields lost: %+v", rows[0])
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

func TestPartialSessionBreaksStreakButIsNotEmitted(t *testing.T) {
	// 2026-09-24 has a negative foreign value but no institution value. It is
	// excluded from the rows, yet it sits between two foreign buy sessions, so
	// neither buy streak may bridge across it.
	body := []byte(`[
{"bizdate":"20260928","foreignerPureBuyQuant":100,"organPureBuyQuant":10,"individualPureBuyQuant":-110,"closePrice":1000},
{"bizdate":"20260924","foreignerPureBuyQuant":-50,"individualPureBuyQuant":-10,"closePrice":990},
{"bizdate":"20260922","foreignerPureBuyQuant":30,"organPureBuyQuant":5,"individualPureBuyQuant":-35,"closePrice":980},
{"bizdate":"20260921","foreignerPureBuyQuant":10,"organPureBuyQuant":1,"individualPureBuyQuant":-11,"closePrice":970}]`)
	trends, _, err := Parse(body, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(trends) != 3 || !trends[1].Partial || trends[0].Partial || trends[2].Partial {
		t.Fatalf("window must be the two newest complete sessions plus the partial between them: %+v", trends)
	}
	rows, _ := Build(context.Background(), []string{"000001"}, fakeFetcher{"000001": trends}, 2, time.Date(2026, 9, 28, 9, 0, 0, 0, time.UTC), 1)
	if len(rows) != 2 {
		t.Fatalf("emitted rows=%d, want the two complete sessions", len(rows))
	}
	for _, row := range rows {
		if row.SnapshotDate.Format("2006-01-02") == "2026-09-24" {
			t.Fatalf("partial session was emitted: %+v", row)
		}
		if row.ForeignConsecutiveBuyDays == nil || *row.ForeignConsecutiveBuyDays != 1 {
			t.Fatalf("%s foreign buy streak=%v, want 1 across the partial session", row.SnapshotDate.Format("2006-01-02"), row.ForeignConsecutiveBuyDays)
		}
	}
	for _, row := range rows {
		if row.SnapshotDate.Format("2006-01-02") == "2026-09-28" && (row.InstitutionConsecutiveBuyDays == nil || *row.InstitutionConsecutiveBuyDays != 1) {
			t.Fatalf("institution streak=%v, want 1 because the partial session has no institution value", row.InstitutionConsecutiveBuyDays)
		}
	}
}

func TestPartialSessionDoesNotDeriveIndividualValue(t *testing.T) {
	// The partial session has foreign +50 and institution +20 but no individual
	// value. Deriving -(foreign+institution) = -70 would extend the 09-28
	// individual sell streak to 2; the correct streak is 1.
	body := []byte(`[
{"bizdate":"20260928","foreignerPureBuyQuant":100,"organPureBuyQuant":10,"individualPureBuyQuant":-110},
{"bizdate":"20260924","foreignerPureBuyQuant":50,"organPureBuyQuant":20},
{"bizdate":"20260922","foreignerPureBuyQuant":30,"organPureBuyQuant":5,"individualPureBuyQuant":-35}]`)
	trends, _, err := Parse(body, 5)
	if err != nil {
		t.Fatal(err)
	}
	if trends[1].IndividualNet != nil || !trends[1].Partial {
		t.Fatalf("partial session kept individual value: %+v", trends[1])
	}
	rows, _ := Build(context.Background(), []string{"000001"}, fakeFetcher{"000001": trends}, 5, time.Date(2026, 9, 28, 9, 0, 0, 0, time.UTC), 1)
	for _, row := range rows {
		if row.SnapshotDate.Format("2006-01-02") == "2026-09-28" && (row.IndividualConsecutiveSellDays == nil || *row.IndividualConsecutiveSellDays != 1 || row.IndividualConsecutiveBuyDays != nil) {
			t.Fatalf("individual streak sell=%v buy=%v, want sell 1 with the partial session breaking it", row.IndividualConsecutiveSellDays, row.IndividualConsecutiveBuyDays)
		}
	}
}

func TestParseRejectsNonFiniteDecimalsAsMissingWithoutLosingRows(t *testing.T) {
	body := []byte(`[
{"bizdate":"20260928","foreignerPureBuyQuant":100,"organPureBuyQuant":10,"individualPureBuyQuant":-110,"closePrice":1000,"foreignerHoldRatio":"NaN"},
{"bizdate":"20260925","foreignerPureBuyQuant":20,"organPureBuyQuant":10,"individualPureBuyQuant":-30,"closePrice":990,"foreignerHoldRatio":"Inf"}]`)
	rows, _, err := Parse(body, 5)
	if err != nil || len(rows) != 2 {
		t.Fatalf("rows=%d err=%v", len(rows), err)
	}
	for _, row := range rows {
		if row.ForeignHoldingRate != nil || row.ForeignNet == nil {
			t.Fatalf("non-finite holding rate kept or row lost: %+v", row)
		}
	}
	if _, err := json.Marshal(rows); err != nil {
		t.Fatalf("capture no longer encodes: %v", err)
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

func TestBuildBatchesRanksWithinEachHundredSymbols(t *testing.T) {
	day := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	fetch := fakeFetcher{}
	for i := 1; i <= 101; i++ {
		amount := int64(1001 - i)
		if i == 101 {
			amount = 500
		}
		symbol := fmt.Sprintf("%06d", i)
		fetch[symbol] = []Trend{{Date: day, ForeignNet: &amount}}
	}
	rows, _ := BuildBatches(context.Background(), func() []string {
		symbols := make([]string, 101)
		for i := range symbols {
			symbols[i] = fmt.Sprintf("%06d", i+1)
		}
		return symbols
	}(), fetch, 5, day, 4, 100)
	for _, row := range rows {
		if row.Symbol == "000101" {
			if row.ForeignNetBuyRank == nil || *row.ForeignNetBuyRank != 1 {
				t.Fatalf("second batch rank=%v, want 1", row.ForeignNetBuyRank)
			}
			return
		}
	}
	t.Fatal("second-batch symbol missing")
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

func TestSourceZeroRowsReturnsErrorWithCoverageSummary(t *testing.T) {
	store := &fakeStore{}
	day := time.Date(2026, 12, 21, 18, 10, 0, 0, kst.Zone)
	source := &Source{Store: store, Fetcher: fakeFetcher{}, Write: true}
	_, summary, err := source.Poll(eventscheduler.WithScheduledSlot(context.Background(), day), json.RawMessage(`{}`))
	if err == nil {
		t.Fatal("zero-row write poll reported success")
	}
	if store.writes != 0 {
		t.Fatalf("wrote %d rows", store.writes)
	}
	if got := summary.(Summary); got.Rows != 0 || len(got.Missing) != 1 || got.Missing[0] != "000001" {
		t.Fatalf("summary=%+v", got)
	}
}

type fakeRoundTripper func(*http.Request) (*http.Response, error)

func (f fakeRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestClientUsesSharedNaverBudgetWithFakeTransport(t *testing.T) {
	gate := naverbudget.New(25 * time.Millisecond)
	var active, maxActive atomic.Int32
	starts := make(chan time.Time, 2)
	httpClient := &http.Client{Transport: fakeRoundTripper(func(*http.Request) (*http.Response, error) {
		now := time.Now()
		starts <- now
		current := active.Add(1)
		for seen := maxActive.Load(); current > seen && !maxActive.CompareAndSwap(seen, current); seen = maxActive.Load() {
		}
		time.Sleep(5 * time.Millisecond)
		active.Add(-1)
		body := io.NopCloser(strings.NewReader(`[]`))
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: body}, nil
	})}
	client := &Client{HTTP: httpClient, BaseURL: "https://m.stock.naver.com/api/stock", Gate: gate}
	done := make(chan error, 2)
	for _, symbol := range []string{"005930", "000660"} {
		go func(symbol string) { _, _, err := client.Fetch(context.Background(), symbol, 5); done <- err }(symbol)
	}
	first, second := <-starts, <-starts
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if second.Sub(first) < 20*time.Millisecond || maxActive.Load() != 1 {
		t.Fatalf("start spacing=%s max concurrency=%d", second.Sub(first), maxActive.Load())
	}
}

func TestNextPollIsWeekday1810KST(t *testing.T) {
	after := time.Date(2026, 12, 25, 18, 10, 0, 0, kst.Zone)
	if got := (&Source{}).NextPoll(after); got.Format("2006-01-02 15:04 MST") != "2026-12-28 18:10 KST" {
		t.Fatalf("next poll=%s", got)
	}
}

func TestDryRunAndWriteModesHaveDifferentCheckpointNames(t *testing.T) {
	if CheckpointName(false) == CheckpointName(true) {
		t.Fatal("dry-run and write mode share daily completion state")
	}
	if RecoveryWindow < 4*time.Hour {
		t.Fatalf("recovery window %s is shorter than a paced universe sweep", RecoveryWindow)
	}
}

func TestUpsertUsesATConflictKeyAndUpdatesPayload(t *testing.T) {
	for _, part := range []string{"ON CONFLICT ON CONSTRAINT uq_investor_flow_snapshots_market_symbol_date_source", "collected_at=EXCLUDED.collected_at", "updated_at=now()", "close=COALESCE(EXCLUDED.close,public.investor_flow_snapshots.close)", "foreign_consecutive_buy_days=COALESCE(EXCLUDED.foreign_consecutive_buy_days,public.investor_flow_snapshots.foreign_consecutive_buy_days)"} {
		if !strings.Contains(upsertSQL, part) {
			t.Fatalf("upsert SQL missing %q", part)
		}
	}
}
