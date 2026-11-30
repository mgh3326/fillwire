package binancebars

import (
	"bufio"
	"bytes"
	"errors"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"
)

func fixtureLines(t *testing.T, name string) [][]byte {
	t.Helper()
	data, err := os.ReadFile("testdata/" + name)
	if err != nil {
		t.Fatal(err)
	}
	var out [][]byte
	s := bufio.NewScanner(bytes.NewReader(data))
	for s.Scan() {
		if len(s.Bytes()) > 0 {
			out = append(out, append([]byte(nil), s.Bytes()...))
		}
	}
	return out
}

func readFixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile("testdata/" + name)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

var both = map[string]bool{"BTCUSDT": true, "ETHUSDT": true}

// closedFrames parses a recorded websocket file and returns its closed bars.
func closedFrames(t *testing.T, venue Venue, name string) (bars []Bar, forming int) {
	t.Helper()
	at := time.Date(2026, 11, 30, 4, 30, 0, 0, time.UTC)
	for _, line := range fixtureLines(t, name) {
		bar, closed, err := ParseStreamFrame(venue, line, both, at)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if !closed {
			forming++
			continue
		}
		bars = append(bars, bar)
	}
	return bars, forming
}

func TestRecordedStreamFramesKeepOnlyClosedKlines(t *testing.T) {
	for _, tc := range []struct {
		venue  Venue
		file   string
		source string
		open   string
	}{
		{Spot, "ws_spot_kline.jsonl", "binance_sdk_ws", "60357.08000000"},
		{USDM, "ws_usdm_kline.jsonl", "binance_usdm_ws", "60280.70"},
	} {
		bars, forming := closedFrames(t, tc.venue, tc.file)
		if forming == 0 || len(bars) != 2 {
			t.Fatalf("%s: forming=%d closed=%d, want forming frames skipped and 2 closed", tc.venue, forming, len(bars))
		}
		btc := bars[0]
		if btc.Symbol != "BTCUSDT" || btc.Venue != tc.venue || btc.Source != tc.source || btc.Open != tc.open {
			t.Fatalf("%s: %+v", tc.venue, btc)
		}
		if btc.CloseTime.Sub(btc.OpenTime) != time.Minute-time.Millisecond {
			t.Fatalf("%s: close %s open %s", tc.venue, btc.CloseTime, btc.OpenTime)
		}
	}
}

// The recorded websocket close and the REST kline of the same minute must be
// the same row: the gap filler cannot write a different bar than the stream.
func TestRecordedStreamAndRESTAgreeOnTheSameMinute(t *testing.T) {
	for _, tc := range []struct {
		venue     Venue
		ws, rest  string
		restLabel string
	}{
		{Spot, "ws_spot_kline.jsonl", "rest_spot_btcusdt_ws_minute.json", "binance_rest_1m"},
		{USDM, "ws_usdm_kline.jsonl", "rest_usdm_btcusdt_ws_minute.json", "binance_usdm_rest_1m"},
	} {
		wsBars, _ := closedFrames(t, tc.venue, tc.ws)
		ws := wsBars[0]
		page, err := ParseRESTKlines(tc.venue, "BTCUSDT", readFixture(t, tc.rest), time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC))
		if err != nil || len(page.Bars) == 0 {
			t.Fatalf("%s rest: %v %d", tc.venue, err, len(page.Bars))
		}
		rest := page.Bars[0]
		if rest.Source != tc.restLabel {
			t.Fatalf("%s rest source %q", tc.venue, rest.Source)
		}
		rest.Source, rest.ReceivedAt = ws.Source, ws.ReceivedAt
		if rest != ws {
			t.Fatalf("%s: stream and REST differ\nws   %+v\nrest %+v", tc.venue, ws, rest)
		}
	}
}

func TestStreamFrameIdentityIsChecked(t *testing.T) {
	good := string(fixtureLines(t, "ws_spot_kline.jsonl")[len(fixtureLines(t, "ws_spot_kline.jsonl"))-1])
	at := time.Now()
	for name, frame := range map[string]string{
		"unsubscribed":    good,
		"stream mismatch": strings.Replace(good, `"stream":"ethusdt@kline_1m"`, `"stream":"btcusdt@kline_1m"`, 1),
		"interval":        strings.Replace(good, `"i":"1m"`, `"i":"5m"`, 1),
		"event":           strings.Replace(good, `"e":"kline"`, `"e":"aggTrade"`, 1),
		"not json":        "{",
	} {
		subscribed := both
		if name == "unsubscribed" {
			subscribed = map[string]bool{"BTCUSDT": true}
		}
		if _, _, err := ParseStreamFrame(Spot, []byte(frame), subscribed, at); !errors.Is(err, ErrFrame) {
			t.Errorf("%s: err = %v, want ErrFrame", name, err)
		}
	}
}

func TestRESTCloseMargin(t *testing.T) {
	raw := readFixture(t, "rest_spot_btcusdt_ws_minute.json")
	open := time.UnixMilli(1796012280000).UTC()
	// Three klines starting at open, open+1m, open+2m.
	for _, tc := range []struct {
		observed time.Duration
		closed   int
	}{
		{61 * time.Second, 0},
		{62 * time.Second, 1},
		{2*time.Minute + 62*time.Second, 3},
	} {
		page, err := ParseRESTKlines(Spot, "BTCUSDT", raw, open.Add(tc.observed))
		if err != nil || len(page.Bars) != tc.closed || page.Forming != 3-tc.closed || page.Rows != 3 {
			t.Fatalf("observed +%s: %+v %v", tc.observed, page, err)
		}
	}
}

func TestValidateMirrorsTableChecks(t *testing.T) {
	bars, _ := closedFrames(t, Spot, "ws_spot_kline.jsonl")
	base := bars[0]
	if err := base.Validate(); err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func(*Bar){
		"high below low":    func(b *Bar) { b.High, b.Low = "1", "2" },
		"low above close":   func(b *Bar) { b.Low = "99999999" },
		"negative volume":   func(b *Bar) { b.BaseVolume = "-1" },
		"exponent":          func(b *Bar) { b.Close = "6e4" },
		"unaligned":         func(b *Bar) { b.OpenTime = b.OpenTime.Add(time.Second) },
		"wrong close time":  func(b *Bar) { b.CloseTime = b.CloseTime.Add(time.Minute) },
		"non-USDT symbol":   func(b *Bar) { b.Symbol = "BTCBUSD" },
		"negative trades":   func(b *Bar) { b.TradeCount = -1 },
		"unknown venue":     func(b *Bar) { b.Venue = "coinm" },
		"missing source":    func(b *Bar) { b.Source = "" },
		"lowercase symbol":  func(b *Bar) { b.Symbol = "btcusdt" },
		"empty quote value": func(b *Bar) { b.QuoteVolume = "" },
	} {
		b := base
		mutate(&b)
		if err := b.Validate(); !errors.Is(err, ErrInvalidBar) {
			t.Errorf("%s: err = %v", name, err)
		}
	}
}

func TestShadowRowRoundTrip(t *testing.T) {
	for _, venue := range Venues {
		file := map[Venue]string{Spot: "ws_spot_kline.jsonl", USDM: "ws_usdm_kline.jsonl"}[venue]
		bars, _ := closedFrames(t, venue, file)
		var buf bytes.Buffer
		if _, err := NewJSONLSink(&buf).Write(t.Context(), bars); err != nil {
			t.Fatal(err)
		}
		back, err := ReadShadow(&buf)
		if err != nil || len(back) != len(bars) {
			t.Fatalf("%s: %v %d", venue, err, len(back))
		}
		for i := range bars {
			if back[i] != bars[i] {
				t.Fatalf("%s row %d:\n%+v\n%+v", venue, i, back[i], bars[i])
			}
		}
	}
	// A row whose product disagrees with its venue is refused.
	row := `{"venue":"spot","product":"usdm_futures","symbol":"BTCUSDT","time_utc":"2026-11-30T04:18:00Z","source_event_at":"2026-11-30T04:18:59.999Z","open":"1","high":"1","low":"1","close":"1","base_volume":"0","quote_volume":"0","trade_count":0,"source":"binance_sdk_ws","received_at":"2026-11-30T04:19:00.100Z"}`
	if _, err := ReadShadow(strings.NewReader(row)); !errors.Is(err, ErrInvalidBar) {
		t.Fatalf("mixed venue/product row: %v", err)
	}
}

func TestClosedStreamKlineWithoutTradesIsAbsent(t *testing.T) {
	lines := fixtureLines(t, "ws_spot_kline.jsonl")
	frame := string(lines[len(lines)-1])
	zero := regexp.MustCompile(`"([vqVQ])":"[0-9.]+"`).ReplaceAllString(frame, `"$1":"0.00000000"`)
	noTrade := strings.Replace(zero, `"n":`, `"n":0,"_n":`, 1)
	if _, ok, err := ParseStreamFrame(Spot, []byte(noTrade), both, time.Now()); ok || !errors.Is(err, ErrNoTrade) {
		t.Fatalf("no-trade: ok %v err %v", ok, err)
	}
	// Zero trades with volume, or no trade count at all, is malformed.
	for name, bad := range map[string]string{
		"zero trades with volume": strings.Replace(frame, `"n":`, `"n":0,"_n":`, 1),
		"null trade count":        strings.Replace(zero, `"n":`, `"n":null,"_n":`, 1),
	} {
		if _, ok, err := ParseStreamFrame(Spot, []byte(bad), both, time.Now()); ok || !errors.Is(err, ErrFrame) || errors.Is(err, ErrNoTrade) {
			t.Errorf("%s: ok %v err %v", name, ok, err)
		}
	}
}

// REST: a non-array member does not hide valid siblings; a null count or a
// zero count with volume stays unresolved; only zero count + zero volume is
// confirmed no-trade.
func TestRESTMembersAreClassifiedIndependently(t *testing.T) {
	raw := []byte(`["junk",{"a":1},` +
		`[1796012280000,"1","1","1","1","0",1796012339999,"0",0,"0","0","0"],` +
		`[1796012340000,"1","1","1","1","5",1796012399999,"5",0,"0","0","0"],` +
		`[1796012400000,"1","1","1","1","0",1796012459999,"0",null,"0","0","0"],` +
		`[1796012460000,"1","1","1","1","1",1796012519999,"1",1,"0","0","0"]]`)
	page, err := ParseRESTKlines(Spot, "BTCUSDT", raw, time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC))
	if err != nil || page.Untimed != 2 || page.NoTrade != 1 || len(page.InvalidAt) != 2 || len(page.Bars) != 1 {
		t.Fatalf("%+v %v", page, err)
	}
}

func TestRESTRowsWithoutAUsableTimeMakeThePageUncertain(t *testing.T) {
	raw := []byte(`[["x"],[1796012280000,"1","1","1","1","1",1796012339999,"1",1,"0","0","0"]]`)
	page, err := ParseRESTKlines(Spot, "BTCUSDT", raw, time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC))
	if err != nil || page.Untimed != 1 || len(page.Bars) != 1 || len(page.InvalidAt) != 0 {
		t.Fatalf("%+v %v", page, err)
	}
}

func TestRESTRowsWithNullZeroOrOffMinuteOpensAreUntimed(t *testing.T) {
	raw := []byte(`[[null,"1","1","1","1","1",59999,"1",1,"0","0","0"],` +
		`[0,"1","1","1","1","1",59999,"1",1,"0","0","0"],` +
		`[1796012280001,"1","1","1","1","1",1796012340000,"1",1,"0","0","0"]]`)
	page, err := ParseRESTKlines(Spot, "BTCUSDT", raw, time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC))
	if err != nil || page.Untimed != 3 || len(page.InvalidAt) != 0 || len(page.Bars) != 0 || !page.Next.IsZero() {
		t.Fatalf("%+v %v", page, err)
	}
}

func TestRESTTopLevelNullIsNotAnEmptyPage(t *testing.T) {
	for _, raw := range []string{"null", "{}", `"x"`} {
		if _, err := ParseRESTKlines(Spot, "BTCUSDT", []byte(raw), time.Now()); !errors.Is(err, ErrFrame) {
			t.Errorf("%s: err %v", raw, err)
		}
	}
	if page, err := ParseRESTKlines(Spot, "BTCUSDT", []byte("[]"), time.Now()); err != nil || page.Rows != 0 {
		t.Errorf("[]: %+v %v", page, err)
	}
}
