package krtradingflags

import (
	"reflect"
	"strings"
	"testing"
)

// The rows in these tests are built from the spec's full field-width tables,
// not from the parser's own offsets, on newline-stripped lines (what the
// downloader returns). A parser that slices one column too many reads every
// flag one column early and fails these tests. Ported from auto_trader
// tests/services/kr_trading_flags/test_kis_master.py.
var (
	kospiWidths = []int{
		2, 1, 4, 4, 4, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1,
		1, 1, 1, 1, 1, 1, 9, 5, 5, 1, 1, 1, 2, 1, 1, 1, 2, 2, 2, 3, 1, 3, 12, 12,
		8, 15, 21, 2, 7, 1, 1, 1, 1, 1, 9, 9, 9, 5, 9, 8, 9, 3, 1, 1, 1,
	}
	kosdaqWidths = []int{
		2, 1, 4, 4, 4, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1,
		1, 9, 5, 5, 1, 1, 1, 2, 1, 1, 1, 2, 2, 2, 3, 1, 3, 12, 12, 8, 15, 21, 2, 7,
		1, 1, 1, 1, 9, 9, 9, 5, 9, 8, 9, 3, 1, 1, 1,
	}
	kospiFieldIndex  = map[string]int{"trading_halt": 34, "delisting_trade": 35, "management": 36, "market_alert": 37}
	kosdaqFieldIndex = map[string]int{"trading_halt": 29, "delisting_trade": 30, "management": 31, "market_alert": 32}
)

func specOffsets(widths []int) []int {
	out := make([]int, len(widths))
	total := 0
	for i, width := range widths {
		out[i] = total
		total += width
	}
	return out
}

func buildMasterRow(symbol string, widths []int, index map[string]int, values map[string]string) []byte {
	head := symbol + strings.Repeat(" ", 9-len(symbol)) + "KR7" + strings.Repeat("0", 9) + "  " + "테스트종목"
	total := 0
	for _, width := range widths {
		total += width
	}
	tail := []byte(strings.Repeat(" ", total))
	starts := specOffsets(widths)
	for field, text := range values {
		start := starts[index[field]]
		width := widths[index[field]]
		for i := 0; i < width; i++ {
			ch := byte(' ')
			if i < len(text) {
				ch = text[i]
			}
			tail[start+i] = ch
		}
	}
	return append([]byte(head), tail...)
}

func statesOf(obs []Observation) map[string][2]string {
	out := map[string][2]string{}
	for _, o := range obs {
		out[o.Category] = [2]string{o.State, o.RawCode}
	}
	return out
}

func TestKISMasterTailLengthsAreTheSpecWidthSums(t *testing.T) {
	sum := func(widths []int) int {
		total := 0
		for _, w := range widths {
			total += w
		}
		return total
	}
	if got := sum(kospiWidths); got != 227 || KOSPITailLength != 227 {
		t.Fatalf("KOSPI width sum %d, tail length %d", got, KOSPITailLength)
	}
	if got := sum(kosdaqWidths); got != 221 || KOSDAQTailLength != 221 {
		t.Fatalf("KOSDAQ width sum %d, tail length %d", got, KOSDAQTailLength)
	}
}

func TestKISMasterKospiFullWidthRowMapsEveryFlag(t *testing.T) {
	line := buildMasterRow("224060", kospiWidths, kospiFieldIndex, map[string]string{
		"trading_halt": "N", "delisting_trade": "N", "management": "Y", "market_alert": "01",
	})
	obs, ok, err := ParseKISMasterLine(line, KOSPIExchange)
	if err != nil || !ok {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
	for _, o := range obs {
		if o.Symbol != "224060" || o.Source != SourceKISMaster {
			t.Fatalf("observation %+v", o)
		}
	}
	want := map[string][2]string{
		CategoryTradingHalt:    {"none", "N"},
		CategoryDelistingTrade: {"none", "N"},
		CategoryManagement:     {"designated", "Y"},
		CategoryMarketAlert:    {"caution", "01"},
	}
	if got := statesOf(obs); !reflect.DeepEqual(got, want) {
		t.Fatalf("states %v, want %v", got, want)
	}
}

func TestKISMasterKospiHaltedRowIsHaltedNotDelisting(t *testing.T) {
	line := buildMasterRow("031860", kospiWidths, kospiFieldIndex, map[string]string{
		"trading_halt": "Y", "delisting_trade": "N", "management": "N", "market_alert": "00",
	})
	obs, ok, err := ParseKISMasterLine(line, KOSPIExchange)
	if err != nil || !ok {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
	got := statesOf(obs)
	if got[CategoryTradingHalt] != [2]string{"halted", "Y"} ||
		got[CategoryDelistingTrade] != [2]string{"none", "N"} ||
		got[CategoryManagement] != [2]string{"none", "N"} ||
		got[CategoryMarketAlert] != [2]string{"none", "00"} {
		t.Fatalf("states %v", got)
	}
}

func TestKISMasterKosdaqFullWidthRowUsesKosdaqOffsets(t *testing.T) {
	line := buildMasterRow("068270", kosdaqWidths, kosdaqFieldIndex, map[string]string{
		"trading_halt": "N", "delisting_trade": "Y", "management": "N", "market_alert": "03",
	})
	obs, ok, err := ParseKISMasterLine(line, KOSDAQExchange)
	if err != nil || !ok {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
	want := map[string][2]string{
		CategoryTradingHalt:    {"none", "N"},
		CategoryDelistingTrade: {"in_progress", "Y"},
		CategoryManagement:     {"none", "N"},
		CategoryMarketAlert:    {"risk", "03"},
	}
	if got := statesOf(obs); !reflect.DeepEqual(got, want) {
		t.Fatalf("states %v, want %v", got, want)
	}
}

func TestKISMasterBlankOrUnexpectedValuesAreUnmappedNotFalse(t *testing.T) {
	line := buildMasterRow("005930", kospiWidths, kospiFieldIndex, map[string]string{
		"trading_halt": " ", "delisting_trade": "X", "management": "Y", "market_alert": "99",
	})
	obs, ok, err := ParseKISMasterLine(line, KOSPIExchange)
	if err != nil || !ok {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
	got := statesOf(obs)
	if got[CategoryTradingHalt] != [2]string{StateUnmapped, ""} ||
		got[CategoryDelistingTrade] != [2]string{StateUnmapped, "X"} ||
		got[CategoryMarketAlert] != [2]string{StateUnmapped, "99"} {
		t.Fatalf("states %v", got)
	}
}

func TestKISMasterShortOrInvalidRowsAreSkipped(t *testing.T) {
	if _, ok, err := ParseKISMasterLine([]byte("short"), KOSPIExchange); ok || err != nil {
		t.Fatalf("short line ok=%v err=%v", ok, err)
	}
	badSymbol := buildMasterRow("12", kospiWidths, kospiFieldIndex, map[string]string{})
	if _, ok, err := ParseKISMasterLine(badSymbol, KOSPIExchange); ok || err != nil {
		t.Fatalf("bad symbol ok=%v err=%v", ok, err)
	}
}

func TestKISMasterUnknownExchangeIsRejected(t *testing.T) {
	if _, _, err := ParseKISMasterLine([]byte(strings.Repeat("x", 300)), "NXT"); err == nil {
		t.Fatal("unknown exchange accepted")
	}
}

func TestKISMasterFixturesMatchAutoTraderGoldens(t *testing.T) {
	golden := loadGolden(t, "kis_master_golden.json")
	var all []Observation
	skipped := 0
	for _, exchange := range []string{KOSPIExchange, KOSDAQExchange} {
		zipName, _ := KISMasterZipName(exchange)
		obs, count, err := ParseKISMasterZip(exchange, zipName, readTestdata(t, zipName))
		if err != nil {
			t.Fatalf("%s: %v", zipName, err)
		}
		all = append(all, obs...)
		skipped += count
	}
	if skipped != golden.SkippedRows {
		t.Fatalf("skipped %d, golden %d", skipped, golden.SkippedRows)
	}
	got := toGolden(all)
	if !reflect.DeepEqual(got, golden.Observations) {
		t.Fatalf("observations differ from auto_trader golden:\ngot  %+v\nwant %+v", got, golden.Observations)
	}
}
