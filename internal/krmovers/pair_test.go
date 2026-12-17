package krmovers

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

var pairT = time.Date(2026, 12, 15, 1, 0, 0, 0, time.UTC)

type pairSpec struct {
	symbol string
	rank   int
	rate   string
}

// pairRows builds regular-surface AT rows for OrderType "up" at one snapshot.
func pairRows(at time.Time, specs ...pairSpec) []Row {
	out := make([]Row, 0, len(specs))
	for _, spec := range specs {
		rate := spec.rate
		trade := "100"
		out = append(out, Row{
			SnapshotAt: at, Source: NaverSource, Surface: regularStoredSurface, Market: Market,
			TradeType: TradeTypeKRX, MarketType: MarketType, OrderType: "up", Rank: spec.rank,
			Symbol: spec.symbol, ChangeRate: &rate, TradeValue: &trade,
		})
	}
	return out
}

func pairRecord(at time.Time, orderType, status string, rows []Row) ShadowRecord {
	return ShadowRecord{
		RunID: "run-" + at.Format("150405"), SnapshotAt: at, Surface: SurfaceKey(orderType), Status: status,
		Session: "regular", Venue: TradeTypeKRX, OrderType: orderType, RowCount: len(rows), Rows: rows,
	}
}

// rowsOneToTwenty is the shadow side: 001..020 at ranks 1..20, change_rate "1".
func rowsOneToTwenty(at time.Time) []Row {
	specs := make([]pairSpec, 0, 20)
	for rank := 1; rank <= 20; rank++ {
		specs = append(specs, pairSpec{symbol: symbolName(rank), rank: rank, rate: "1"})
	}
	return pairRows(at, specs...)
}

func symbolName(n int) string {
	return string([]byte{'0' + byte(n/100), '0' + byte(n/10%10), '0' + byte(n%10)})
}

// consistentAT keeps all 20 symbols; 010 and 011 swap, so top-10 overlap is 9.
func consistentAT(at time.Time) []Row {
	return pairRows(at,
		pairSpec{"001", 1, "1"}, pairSpec{"002", 2, "1"}, pairSpec{"003", 3, "1"},
		pairSpec{"004", 4, "1"}, pairSpec{"005", 5, "1"}, pairSpec{"006", 6, "1"},
		pairSpec{"007", 7, "1"}, pairSpec{"008", 8, "1"}, pairSpec{"009", 9, "1"},
		pairSpec{"011", 10, "1"}, pairSpec{"010", 11, "1"}, pairSpec{"012", 12, "1"},
		pairSpec{"013", 13, "1"}, pairSpec{"014", 14, "1"}, pairSpec{"015", 15, "1"},
		pairSpec{"016", 16, "1"}, pairSpec{"017", 17, "1"}, pairSpec{"018", 18, "1"},
		pairSpec{"019", 19, "1"}, pairSpec{"020", 20, "1"},
	)
}

// top8AT keeps all 20 symbols but moves 009..012 so only 8 of the shadow top-10 remain.
func top8AT(at time.Time) []Row {
	return pairRows(at,
		pairSpec{"001", 1, "1"}, pairSpec{"002", 2, "1"}, pairSpec{"003", 3, "1"},
		pairSpec{"004", 4, "1"}, pairSpec{"005", 5, "1"}, pairSpec{"006", 6, "1"},
		pairSpec{"007", 7, "1"}, pairSpec{"008", 8, "1"}, pairSpec{"011", 9, "1"},
		pairSpec{"012", 10, "1"}, pairSpec{"009", 11, "1"}, pairSpec{"010", 12, "1"},
		pairSpec{"013", 13, "1"}, pairSpec{"014", 14, "1"}, pairSpec{"015", 15, "1"},
		pairSpec{"016", 16, "1"}, pairSpec{"017", 17, "1"}, pairSpec{"018", 18, "1"},
		pairSpec{"019", 19, "1"}, pairSpec{"020", 20, "1"},
	)
}

func TestPairSnapshotsPicksNearestWithinWindow(t *testing.T) {
	cases := []struct {
		name    string
		offsets []time.Duration
		window  time.Duration
		paired  bool
		at      time.Duration
		reason  string
	}{
		{"nearest wins over farther", []time.Duration{-100 * time.Second, 40 * time.Second}, 150 * time.Second, true, 40 * time.Second, ""},
		{"exact match beats near", []time.Duration{0, 30 * time.Second}, 150 * time.Second, true, 0, ""},
		{"boundary is inclusive", []time.Duration{150 * time.Second}, 150 * time.Second, true, 150 * time.Second, ""},
		{"outside window is unpaired", []time.Duration{151 * time.Second}, 150 * time.Second, false, 0, UnpairedNoATSnapshot},
		{"equally near is unpaired", []time.Duration{-60 * time.Second, 60 * time.Second}, 150 * time.Second, false, 0, UnpairedTie},
		{"no AT rows for the surface is unpaired", nil, 150 * time.Second, false, 0, UnpairedNoATSnapshot},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var atRows []Row
			for _, offset := range tc.offsets {
				atRows = append(atRows, pairRows(pairT.Add(offset), pairSpec{"001", 1, "1"})...)
			}
			records := []ShadowRecord{pairRecord(pairT, "up", StatusOK, pairRows(pairT, pairSpec{"001", 1, "1"}))}
			got := pairSnapshots(records, atRows, tc.window)[0]
			if got.paired != tc.paired {
				t.Fatalf("paired = %v, want %v (%+v)", got.paired, tc.paired, got)
			}
			if tc.paired && !got.at.Equal(pairT.Add(tc.at)) {
				t.Fatalf("paired at %v, want %v", got.at, pairT.Add(tc.at))
			}
			if !tc.paired && got.reason != tc.reason {
				t.Fatalf("reason = %q, want %q", got.reason, tc.reason)
			}
		})
	}
}

func TestPairSnapshotsIgnoresOtherSurfaces(t *testing.T) {
	atDown := pairRows(pairT, pairSpec{"001", 1, "1"})
	for index := range atDown {
		atDown[index].OrderType = "down"
	}
	records := []ShadowRecord{pairRecord(pairT, "up", StatusOK, pairRows(pairT, pairSpec{"001", 1, "1"}))}
	got := pairSnapshots(records, atDown, 150*time.Second)[0]
	if got.paired || got.reason != UnpairedNoATSnapshot {
		t.Fatalf("other-surface AT row paired: %+v", got)
	}
}

func TestPairSnapshotsLeavesSharedATSnapshotUnpaired(t *testing.T) {
	atRows := pairRows(pairT.Add(30*time.Second), pairSpec{"001", 1, "1"})
	records := []ShadowRecord{
		pairRecord(pairT, "up", StatusOK, pairRows(pairT, pairSpec{"001", 1, "1"})),
		pairRecord(pairT.Add(60*time.Second), "up", StatusOK, pairRows(pairT.Add(60*time.Second), pairSpec{"001", 1, "1"})),
	}
	for index, got := range pairSnapshots(records, atRows, 150*time.Second) {
		if got.paired || got.reason != UnpairedSharedATSnapshot {
			t.Fatalf("record %d = %+v, want shared_at_snapshot", index, got)
		}
	}
}

func TestComparePairedSurfaceMetrics(t *testing.T) {
	// Shadow: 001..011 at ranks 1..11, all change_rate "1.5", trade_value "100".
	// AT: 001..009 at ranks 1..9, 010 at rank 12, 012 at rank 10.
	// AT 001..005 change_rate "1.50" (decimal-equal), 006..010 "1.6".
	shadowSpecs := make([]pairSpec, 0, 11)
	for rank := 1; rank <= 11; rank++ {
		shadowSpecs = append(shadowSpecs, pairSpec{symbolName(rank), rank, "1.5"})
	}
	atSpecs := []pairSpec{
		{"001", 1, "1.50"}, {"002", 2, "1.50"}, {"003", 3, "1.50"}, {"004", 4, "1.50"}, {"005", 5, "1.50"},
		{"006", 6, "1.6"}, {"007", 7, "1.6"}, {"008", 8, "1.6"}, {"009", 9, "1.6"},
		{"010", 12, "1.6"}, {"012", 10, "1.6"},
	}
	record := pairRecord(pairT, "up", StatusOK, pairRows(pairT, shadowSpecs...))
	got := comparePairedSurface(record, pairT, pairRows(pairT, atSpecs...))

	if got.FillwireRows != 11 || got.AutoTraderRows != 11 {
		t.Fatalf("row counts = %d/%d", got.FillwireRows, got.AutoTraderRows)
	}
	if got.Common != 10 {
		t.Fatalf("common = %d, want 10", got.Common)
	}
	if got.Jaccard < 0.833 || got.Jaccard > 0.834 {
		t.Fatalf("jaccard = %v, want 10/12", got.Jaccard)
	}
	if got.Top10Overlap != 9 {
		t.Fatalf("top10 = %d, want 9", got.Top10Overlap)
	}
	if got.RankEqual != 9 || got.RankMaxDiff != 2 {
		t.Fatalf("rank equal=%d maxdiff=%d, want 9 and 2", got.RankEqual, got.RankMaxDiff)
	}
	if got.ChangeRateEqual != 5 || got.TradeValueEqual != 10 || got.MarketCapEqual != 10 {
		t.Fatalf("field equal change_rate=%d trade_value=%d market_cap=%d", got.ChangeRateEqual, got.TradeValueEqual, got.MarketCapEqual)
	}
	if !got.StatusEqual || !got.ReasonEqual {
		t.Fatalf("status_equal=%v reason_equal=%v", got.StatusEqual, got.ReasonEqual)
	}
	if got.Consistent {
		t.Fatalf("jaccard 0.833 must not be consistent")
	}
}

func TestBuildPairReportVerdicts(t *testing.T) {
	shadowOK := func() []ShadowRecord {
		return []ShadowRecord{pairRecord(pairT, "up", StatusOK, rowsOneToTwenty(pairT))}
	}
	cases := []struct {
		name       string
		records    []ShadowRecord
		atRows     []Row
		verdict    string
		unpaired   int
		ok         bool
		runsLength int
	}{
		{"consistent run is ok", shadowOK(), consistentAT(pairT), VerdictConsistent, 0, true, 1},
		{"top-10 overlap 8 differs", shadowOK(), top8AT(pairT), VerdictDiffers, 0, false, 1},
		{"status mismatch differs", []ShadowRecord{pairRecord(pairT, "up", StatusError, nil)}, consistentAT(pairT), VerdictDiffers, 0, false, 1},
		{"unpaired makes exit fail but paired verdict stays", append(shadowOK(), pairRecord(pairT, "down", StatusOK, nil)), consistentAT(pairT), VerdictConsistent, 1, false, 1},
		{"run with no paired surface differs", []ShadowRecord{pairRecord(pairT, "down", StatusOK, nil)}, consistentAT(pairT), VerdictDiffers, 1, false, 1},
		{"no records is not ok", nil, nil, "", 0, false, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			report := BuildPairReport(tc.records, tc.atRows, 150*time.Second, "shadow.jsonl")
			if report.OK != tc.ok || len(report.Runs) != tc.runsLength {
				t.Fatalf("ok=%v runs=%d, want ok=%v runs=%d (%+v)", report.OK, len(report.Runs), tc.ok, tc.runsLength, report)
			}
			if tc.runsLength == 0 {
				return
			}
			run := report.Runs[0]
			if run.Verdict != tc.verdict || run.Unpaired != tc.unpaired {
				t.Fatalf("verdict=%q unpaired=%d, want %q %d", run.Verdict, run.Unpaired, tc.verdict, tc.unpaired)
			}
		})
	}
}

func TestBuildPairReportConsistentMetricsOnSyntheticRuns(t *testing.T) {
	report := BuildPairReport([]ShadowRecord{pairRecord(pairT, "up", StatusOK, rowsOneToTwenty(pairT))}, consistentAT(pairT), 150*time.Second, "")
	surface := report.Runs[0].Surfaces[0]
	if !surface.Consistent || surface.Top10Overlap != 9 || surface.Common != 20 || surface.Jaccard != 1 {
		t.Fatalf("surface = %+v", surface)
	}
	if surface.DeltaMS != 0 || surface.ShadowSnapshotAt != surface.AutoTraderSnapshotAt {
		t.Fatalf("pair times = %s %s delta=%d", surface.ShadowSnapshotAt, surface.AutoTraderSnapshotAt, surface.DeltaMS)
	}
}

func TestBuildPairReportVerdictIsPerRun(t *testing.T) {
	second := pairT.Add(5 * time.Minute)
	records := []ShadowRecord{
		pairRecord(pairT, "up", StatusOK, rowsOneToTwenty(pairT)),
		pairRecord(second, "up", StatusOK, rowsOneToTwenty(second)),
	}
	atRows := append(consistentAT(pairT), top8AT(second)...)
	report := BuildPairReport(records, atRows, 150*time.Second, "")
	if len(report.Runs) != 2 || report.Runs[0].Verdict != VerdictConsistent || report.Runs[1].Verdict != VerdictDiffers || report.OK {
		t.Fatalf("runs = %+v", report.Runs)
	}
}

func TestAutoTraderWindowPadsShadowRange(t *testing.T) {
	records := []ShadowRecord{{SnapshotAt: pairT.Add(5 * time.Minute)}, {SnapshotAt: pairT}}
	from, to, ok := AutoTraderWindow(records, 150*time.Second)
	if !ok || !from.Equal(pairT.Add(-150*time.Second)) || !to.Equal(pairT.Add(5*time.Minute+150*time.Second)) {
		t.Fatalf("window = %v..%v ok=%v", from, to, ok)
	}
	if _, _, ok := AutoTraderWindow(nil, time.Second); ok {
		t.Fatalf("empty shadow must not read AT rows")
	}
}

func TestWindowedSelectReadsKRRangeAndExactSelectIsUnchanged(t *testing.T) {
	if !strings.HasSuffix(selectRowsSQL, "WHERE market = 'kr' AND snapshot_at = ANY($1::timestamptz[])") {
		t.Fatalf("exact-time select changed: %s", selectRowsSQL)
	}
	if !strings.Contains(selectRowsBetweenSQL, "market = 'kr' AND snapshot_at BETWEEN $1 AND $2") {
		t.Fatalf("windowed select is not a KR range: %s", selectRowsBetweenSQL)
	}
}

// TestCompareShadowExactTimeGoldenUnchanged pins the -pair-window 0 report.
func TestCompareShadowExactTimeGoldenUnchanged(t *testing.T) {
	records := []ShadowRecord{
		{SnapshotAt: pairT, Surface: SurfaceKey("up"), Status: StatusOK, Rows: pairRows(pairT, pairSpec{"001", 1, "1.5"}, pairSpec{"002", 2, "2.5"})},
		{SnapshotAt: pairT, Surface: SurfaceKey("down"), Status: StatusEmpty, Reason: reasonPtr(ReasonNoRows)},
	}
	atRows := pairRows(pairT, pairSpec{"001", 1, "1.5"}, pairSpec{"002", 2, "2.6"}, pairSpec{"003", 3, "3"})
	report := CompareShadow(records, atRows, 20)
	report.SnapshotTimes = len(SnapshotTimesFromShadow(records))
	encoded, err := json.Marshal(report)
	if err != nil {
		t.Fatal(err)
	}
	const want = `{"snapshot_times":1,"fillwire_rows":2,"auto_trader_rows":3,"matched":2,"equal":1,"mismatched":1,"only_fillwire":0,"only_auto_trader":1,"mismatch_examples":[{"key":{"snapshot_at":"2026-12-15T01:00:00Z","surface":"domestic_market_stock_default","trade_type":"KRX","order_type":"up","symbol":"002"},"fields":["change_rate"],"fillwire":"2.5","auto_trader":"2.6"}],"only_auto_trader_examples":[{"snapshot_at":"2026-12-15T01:00:00Z","surface":"domestic_market_stock_default","trade_type":"KRX","order_type":"up","symbol":"003"}],"ok":false}`
	if string(encoded) != want {
		t.Fatalf("exact-time report changed:\n got %s\nwant %s", encoded, want)
	}
}
