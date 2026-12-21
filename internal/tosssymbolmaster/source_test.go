package tosssymbolmaster

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"testing"
	"time"
)

type fakeAPI struct {
	stocks, prices             int
	stockPayload, pricePayload json.RawMessage
}

func (f *fakeAPI) Stocks(context.Context, []string) (json.RawMessage, error) {
	f.stocks++
	return f.stockPayload, nil
}
func (f *fakeAPI) Prices(context.Context, []string) (json.RawMessage, error) {
	f.prices++
	return f.pricePayload, nil
}

type fakeStore struct {
	symbols map[string][]string
	updates []string
	writes  []string
	values  []Valuation
	skip    map[string]bool
	pruned  int64
}

func (f *fakeStore) ActiveSymbols(_ context.Context, market string) ([]string, error) {
	return append([]string(nil), f.symbols[market]...), nil
}
func (f *fakeStore) SymbolsWithOtherSource(_ context.Context, _ string, _ time.Time, _ []string) (map[string]bool, error) {
	return f.skip, nil
}
func (f *fakeStore) WriteMarket(_ context.Context, market string, stocks []Stock, _ time.Time, rows []Valuation) (int, int64, error) {
	f.writes = append(f.writes, market)
	for _, stock := range stocks {
		f.updates = append(f.updates, market+":"+stock.Symbol)
	}
	f.values = append(f.values, rows...)
	pruned := int64(0)
	if market == "kr" {
		pruned = f.pruned
	}
	return len(stocks), pruned, nil
}

func TestPollMatchesPythonParityFixture(t *testing.T) {
	api := &fakeAPI{
		stockPayload: json.RawMessage(`[{"symbol":"005930","name":"Samsung","englishName":"SamsungElec","market":"KOSPI","currency":"KRW","securityType":"STOCK","isCommonShare":true,"status":"ACTIVE","sharesOutstanding":"1000","isinCode":"KR7005930003"},{"symbol":"AAPL","name":"Apple","englishName":"APPLE INC","market":"NASDAQ","currency":"USD","isinCode":"US0378331005","securityType":"STOCK","isCommonShare":true,"status":"ACTIVE","sharesOutstanding":"3"}]`),
		pricePayload: json.RawMessage(`[{"symbol":"005930","timestamp":"2026-12-21T06:00:00Z","lastPrice":"70000.5","currency":"KRW"},{"symbol":"AAPL","timestamp":"2026-12-21T14:00:00Z","lastPrice":"12.25","currency":"USD"}]`),
	}
	store := &fakeStore{symbols: map[string][]string{"kr": {"005930"}, "us": {"AAPL"}}, skip: map[string]bool{"AAPL": true}, pruned: 1}
	clock := time.Date(2026, 12, 22, 7, 20, 0, 0, time.FixedZone("KST", 9*3600))
	source := &Source{API: api, Store: store, Write: true, Now: func() time.Time { return clock }}
	cursor, summary, err := source.Poll(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	fixture, err := os.ReadFile("testdata/python-parity.json")
	if err != nil {
		t.Fatal(err)
	}
	var expected struct {
		Summary    Summary             `json:"summary"`
		MarketCaps []map[string]string `json:"market_caps"`
	}
	if err := json.Unmarshal(fixture, &expected); err != nil {
		t.Fatal(err)
	}
	if got := summary.(Summary); got != expected.Summary {
		t.Fatalf("summary=%+v want %+v", got, expected.Summary)
	}
	if api.stocks != 2 || api.prices != 2 {
		t.Fatalf("request counts stocks=%d prices=%d", api.stocks, api.prices)
	}
	if got, want := store.updates, []string{"kr:005930", "us:AAPL"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("updates=%v want %v", got, want)
	}
	gotCaps := make([]map[string]string, len(store.values))
	for i, row := range store.values {
		gotCaps[i] = map[string]string{"market": row.Market, "symbol": row.Symbol, "snapshot_date": row.SnapshotDate.Format(time.DateOnly), "market_cap": row.MarketCap}
	}
	if !reflect.DeepEqual(gotCaps, expected.MarketCaps) {
		t.Fatalf("market caps=%+v want %+v", gotCaps, expected.MarketCaps)
	}
	t.Logf("fixture parity output: markets=%d symbols=%d stocks_matched=%d master_updated=%d market_cap=%s skipped_existing=%d pruned=%d", expected.Summary.Markets, expected.Summary.Symbols, expected.Summary.StocksMatched, expected.Summary.MasterUpdated, store.values[0].MarketCap, expected.Summary.ValuationSkipped, expected.Summary.Pruned)
	var saved checkpoint
	if err := json.Unmarshal(cursor, &saved); err != nil || saved.LastRunDate != "2026-12-22" {
		t.Fatalf("cursor=%s err=%v", cursor, err)
	}
	if _, summary, err := source.Poll(context.Background(), cursor); err != nil || summary.(Skip).SkipReason() != "already collected today" {
		t.Fatalf("repeat summary=%v err=%v", summary, err)
	}
}

func TestCheckpointNamesSeparateDryRunAndWriteMode(t *testing.T) {
	dryRun := CheckpointName(false)
	write := CheckpointName(true)
	if dryRun == write || dryRun != SourceName+"_dry_run" || write != SourceName+"_write" {
		t.Fatalf("checkpoint names dry=%q write=%q", dryRun, write)
	}
}

func TestCompletedMarketsResetOnNewDay(t *testing.T) {
	api := &fakeAPI{stockPayload: json.RawMessage(`[]`), pricePayload: json.RawMessage(`[]`)}
	store := &fakeStore{symbols: map[string][]string{"kr": {"005930"}, "us": {"AAPL"}}}
	clock := time.Date(2026, 12, 22, 7, 20, 0, 0, time.FixedZone("KST", 9*3600))
	source := &Source{API: api, Store: store, Write: true, Now: func() time.Time { return clock }}
	cursor, _, err := source.Poll(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	clock = time.Date(2026, 12, 23, 7, 20, 0, 0, time.FixedZone("KST", 9*3600))
	cursor, _, err = source.Poll(context.Background(), cursor)
	if err != nil {
		t.Fatal(err)
	}
	if api.stocks != 4 || !reflect.DeepEqual(store.writes, []string{"kr", "us", "kr", "us"}) {
		t.Fatalf("next-day collection did not rerun both markets: stock reads=%d writes=%v", api.stocks, store.writes)
	}
	var saved checkpoint
	if err := json.Unmarshal(cursor, &saved); err != nil || saved.LastRunDate != "2026-12-23" {
		t.Fatalf("next-day cursor=%s err=%v", cursor, err)
	}
}

func TestDryRunSummaryReportsZeroWrites(t *testing.T) {
	api := &fakeAPI{
		stockPayload: json.RawMessage(`[{"symbol":"SQQQ","name":"Inverse","englishName":"Inverse ETF","market":"NASDAQ","currency":"USD","securityType":"ETF","isCommonShare":false,"status":"ACTIVE","sharesOutstanding":"100","leverageFactor":"-1.0","isinCode":"US0000000000"}]`),
		pricePayload: json.RawMessage(`[{"symbol":"SQQQ","timestamp":"2026-12-22T06:20:00Z","lastPrice":"20","currency":"USD"}]`),
	}
	store := &fakeStore{symbols: map[string][]string{"kr": {"SQQQ"}, "us": {}}}
	clock := time.Date(2026, 12, 22, 7, 20, 0, 0, time.FixedZone("KST", 9*3600))
	source := &Source{API: api, Store: store, Now: func() time.Time { return clock }}
	_, rawSummary, err := source.Poll(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	summary := rawSummary.(Summary)
	if summary.MasterUpdated != 0 || summary.ValuationWritten != 0 {
		t.Fatalf("dry-run summary reports writes: %+v", summary)
	}
	if len(store.writes) != 0 {
		t.Fatalf("dry-run called WriteMarket for %v", store.writes)
	}
}

func TestPollSkipsBeforeWeekdaySlotWithoutRequestsOrWrites(t *testing.T) {
	api := &fakeAPI{}
	store := &fakeStore{}
	clock := time.Date(2026, 12, 22, 7, 19, 0, 0, time.FixedZone("KST", 9*3600))
	source := &Source{API: api, Store: store, Write: true, Now: func() time.Time { return clock }}
	_, summary, err := source.Poll(context.Background(), nil)
	if err != nil || summary.(Skip).SkipReason() == "" {
		t.Fatalf("summary=%v err=%v", summary, err)
	}
	if api.stocks != 0 || api.prices != 0 || len(store.updates) != 0 || len(store.values) != 0 {
		t.Fatalf("provider or write happened: api=%+v store=%+v", api, store)
	}
}

func TestPollDoesNotCatchUpAfterTheScheduledMinute(t *testing.T) {
	api := &fakeAPI{}
	store := &fakeStore{}
	clock := time.Date(2026, 12, 22, 7, 21, 0, 0, time.FixedZone("KST", 9*3600))
	source := &Source{API: api, Store: store, Write: true, Now: func() time.Time { return clock }}
	_, summary, err := source.Poll(context.Background(), nil)
	if err != nil || summary.(Skip).SkipReason() == "" {
		t.Fatalf("summary=%v err=%v", summary, err)
	}
	if api.stocks != 0 || api.prices != 0 || len(store.updates) != 0 || len(store.values) != 0 {
		t.Fatal("missed slot performed provider request or write")
	}
}

func TestMultiplyDecimalIsExact(t *testing.T) {
	for _, tc := range []struct{ a, b, want string }{{"5919637922", "70000.25", "414376134449480.5"}, {"3", "12.25", "36.75"}} {
		got, err := multiplyDecimal(tc.a, tc.b)
		if err != nil || got != tc.want {
			t.Errorf("multiplyDecimal(%s,%s)=%s,%v want %s", tc.a, tc.b, got, err, tc.want)
		}
	}
}

func TestValidateStockAcceptsNegativeLeverageFactor(t *testing.T) {
	negative := "-1.0"
	stock := Stock{Symbol: "SQQQ", Name: "Inverse", EnglishName: "Inverse ETF", Market: "NASDAQ", Currency: "USD", SecurityType: "ETF", IsCommonShare: ptrBool(false), Status: "ACTIVE", SharesOutstanding: ptrString("100"), LeverageFactor: &negative, ISIN: "US0000000000"}
	if err := validateStock(stock); err != nil {
		t.Fatalf("inverse ETF leverage rejected: %v", err)
	}
	if _, err := multiplyDecimal(*stock.SharesOutstanding, "1.25"); err != nil {
		t.Fatalf("market cap inputs no longer validate: %v", err)
	}
}

func TestPollRetriesSameDayAndAttemptsBothMarkets(t *testing.T) {
	api := &marketFailureAPI{stockPayload: json.RawMessage(`[]`), pricePayload: json.RawMessage(`[]`), failFirst: true}
	store := &fakeStore{symbols: map[string][]string{"kr": {"005930"}, "us": {"AAPL"}}}
	clock := time.Date(2026, 12, 22, 7, 20, 0, 0, time.FixedZone("KST", 9*3600))
	source := &Source{API: api, Store: store, Write: true, Now: func() time.Time { return clock }}
	partial, _, err := source.Poll(context.Background(), nil)
	if err == nil {
		t.Fatal("first market failure was hidden")
	}
	if api.calls != 2 {
		t.Fatalf("stock reads=%d, want failed KR plus US read", api.calls)
	}
	clock = clock.Add(time.Minute)
	if got := source.IntervalAfterPoll(); got != time.Minute {
		t.Fatalf("same-day retry interval=%s, want 1m", got)
	}
	retrySource := &Source{API: api, Store: store, Write: true, Now: func() time.Time { return clock }}
	cursor, _, err := retrySource.Poll(context.Background(), partial)
	if err != nil {
		t.Fatalf("same-day retry failed: %v", err)
	}
	var saved checkpoint
	if err := json.Unmarshal(cursor, &saved); err != nil || saved.LastRunDate != "2026-12-22" {
		t.Fatalf("retry cursor=%s err=%v", cursor, err)
	}
	if got := store.writes; !reflect.DeepEqual(got, []string{"us", "kr"}) {
		t.Fatalf("market writes=%v, want US once before retry and KR once on retry", got)
	}
	clock = time.Date(2026, 12, 22, 8, 0, 0, 0, time.FixedZone("KST", 9*3600))
	if got := source.IntervalAfterPoll(); got < 23*time.Hour {
		t.Fatalf("retry continued past 08:00 cutoff: %s", got)
	}
}

type marketFailureAPI struct {
	stockPayload, pricePayload json.RawMessage
	calls                      int
	failFirst                  bool
}

func (f *marketFailureAPI) Stocks(context.Context, []string) (json.RawMessage, error) {
	f.calls++
	if f.failFirst && f.calls == 1 {
		return nil, errors.New("fixture KR failure")
	}
	return f.stockPayload, nil
}
func (f *marketFailureAPI) Prices(context.Context, []string) (json.RawMessage, error) {
	return f.pricePayload, nil
}

func ptrBool(v bool) *bool       { return &v }
func ptrString(v string) *string { return &v }
