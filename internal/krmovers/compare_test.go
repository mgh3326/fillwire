package krmovers

import (
	"strings"
	"testing"
	"time"
)

func compareFixtureRow(price string) Row {
	at := time.Date(2026, 11, 24, 1, 0, 0, 0, time.UTC)
	receivedA := at.Add(time.Second)
	name := "삼성전자"
	return Row{
		SnapshotAt: at, TradingDate: "2026-11-24", Source: NaverSource,
		Surface: "domestic_market_stock_default", Market: "kr", TradeType: "KRX", MarketType: "ALL",
		OrderType: "up", Rank: 1, Symbol: "005930", Name: &name, Price: &price,
		FirstReceivedAt: &receivedA,
	}
}

func TestCompareRowsUsesExactDecimalsAndIgnoresIndependentReceiptTime(t *testing.T) {
	mine := compareFixtureRow("1.0")
	theirs := compareFixtureRow("1.00")
	later := mine.FirstReceivedAt.Add(time.Hour)
	theirs.FirstReceivedAt = &later
	report := CompareRows([]Row{mine}, []Row{theirs}, 5)
	if !report.OK || report.Equal != 1 || report.Mismatched != 0 {
		t.Fatalf("report = %+v", report)
	}
	theirsPrice := "1.01"
	theirs.Price = &theirsPrice
	report = CompareRows([]Row{mine}, []Row{theirs}, 5)
	if report.OK || report.Mismatched != 1 || len(report.MismatchSamples) != 1 || report.MismatchSamples[0].Fields[0] != "price" {
		t.Fatalf("mismatch report = %+v", report)
	}
	theirs.Price = mine.Price
	theirs.FirstReceivedAt = nil
	report = CompareRows([]Row{mine}, []Row{theirs}, 5)
	if report.OK || report.MismatchSamples[0].Fields[0] != "first_received_at" {
		t.Fatalf("first_received presence report = %+v", report)
	}
}

func TestCompareRowsReportsOneSidedRowsAsDifferences(t *testing.T) {
	row := compareFixtureRow("1")
	report := CompareRows([]Row{row}, nil, 5)
	if report.OK || report.OnlyFillwire != 1 || report.Matched != 0 {
		t.Fatalf("report = %+v", report)
	}
	report = CompareRows(nil, []Row{row}, 5)
	if report.OK || report.OnlyAutoTrader != 1 {
		t.Fatalf("report = %+v", report)
	}
}

func TestCompareSelectIsKRAndNumericTextOnly(t *testing.T) {
	if !strings.Contains(selectRowsSQL, "market = 'kr'") {
		t.Fatalf("compare reads non-KR rows: %s", selectRowsSQL)
	}
	for _, column := range []string{"price::text", "change_amount::text", "change_rate::text", "trade_value::text", "market_cap::text"} {
		if !strings.Contains(selectRowsSQL, column) {
			t.Errorf("compare does not select %s as exact text", column)
		}
	}
}

func TestShadowSnapshotTimesAreUniqueAndSorted(t *testing.T) {
	later := time.Date(2026, 11, 24, 2, 0, 0, 0, time.UTC)
	early := time.Date(2026, 11, 24, 1, 0, 0, 0, time.UTC)
	records := []ShadowRecord{{SnapshotAt: later}, {SnapshotAt: early}, {SnapshotAt: later}}
	got := SnapshotTimesFromShadow(records)
	if len(got) != 2 || !got[0].Equal(early) || !got[1].Equal(later) {
		t.Fatalf("times = %v", got)
	}
}

func TestCompareShadowCountsRequestedSnapshotTimesIncludingEmptySnapshots(t *testing.T) {
	early := time.Date(2026, 11, 24, 1, 0, 0, 0, time.UTC)
	later := early.Add(5 * time.Minute)
	row := compareFixtureRow("1")
	records := []ShadowRecord{
		{SnapshotAt: early, Rows: []Row{row}},
		{SnapshotAt: later, Rows: nil},
	}
	report := CompareShadow(records, []Row{row}, 5)
	if report.SnapshotTimes != 2 {
		t.Fatalf("snapshot_times = %d, want 2", report.SnapshotTimes)
	}
}
