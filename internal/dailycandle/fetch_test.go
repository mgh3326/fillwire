package dailycandle

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"
)

type goldenRow struct {
	Date     string  `json:"date"`
	Time     string  `json:"time"`
	Open     string  `json:"open"`
	High     string  `json:"high"`
	Low      string  `json:"low"`
	Close    string  `json:"close"`
	AdjClose *string `json:"adj_close"`
	Volume   string  `json:"volume"`
	Value    string  `json:"value"`
	Source   string  `json:"source"`
}

func loadGoldens(t *testing.T) map[string]json.RawMessage {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", "goldens.json"))
	if err != nil {
		t.Fatal(err)
	}
	var goldens map[string]json.RawMessage
	if err := json.Unmarshal(data, &goldens); err != nil {
		t.Fatal(err)
	}
	return goldens
}

func golden(t *testing.T, name string) []goldenRow {
	t.Helper()
	var rows []goldenRow
	if err := json.Unmarshal(loadGoldens(t)[name], &rows); err != nil || rows == nil {
		t.Fatalf("golden %s: %v", name, err)
	}
	return rows
}

func fixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// assertGolden checks every bar against the Python row byte for byte: the
// stored time, each numeric text and the source.
func assertGolden(t *testing.T, name string, bars []Bar) {
	t.Helper()
	want := golden(t, name)
	if len(bars) != len(want) {
		t.Fatalf("%s: %d bars, Python wrote %d", name, len(bars), len(want))
	}
	for index, row := range want {
		bar := bars[index]
		wantTime, _ := time.Parse(time.RFC3339, row.Time)
		got := goldenRow{
			Date: bar.Date, Time: row.Time, Open: bar.Open, High: bar.High, Low: bar.Low, Close: bar.Close,
			AdjClose: bar.AdjClose, Volume: bar.Volume, Value: bar.Value, Source: bar.Source,
		}
		if !bar.Time().Equal(wantTime) {
			t.Errorf("%s[%d] time = %s, Python %s", name, index, bar.Time(), wantTime)
		}
		if (got.AdjClose == nil) != (row.AdjClose == nil) {
			t.Errorf("%s[%d] adj_close nil mismatch", name, index)
		}
		got.AdjClose, row.AdjClose = nil, nil
		if got != row {
			t.Errorf("%s[%d]\n got %+v\nwant %+v", name, index, got, row)
		}
	}
}

func TestPyReprMatchesPythonRepr(t *testing.T) {
	var cases []struct {
		Value string `json:"value"`
		Text  string `json:"text"`
	}
	if err := json.Unmarshal(loadGoldens(t)["repr"], &cases); err != nil || len(cases) == 0 {
		t.Fatalf("repr goldens: %v", err)
	}
	for _, c := range cases {
		value, err := strconv.ParseFloat(c.Value, 64)
		if err != nil {
			t.Fatalf("hex %s: %v", c.Value, err)
		}
		if got := pyRepr(value); got != c.Text {
			t.Errorf("pyRepr(%s) = %q, Python repr %q", c.Value, got, c.Text)
		}
	}
}

func TestParseNumberRefusesNonFinite(t *testing.T) {
	for _, raw := range []string{"", "nan", "inf", "-Infinity", "1,000", "12a"} {
		if _, err := parseNumber(raw); err == nil {
			t.Errorf("parseNumber(%q) accepted", raw)
		}
	}
	if value, err := parseNumber(" 71200 "); err != nil || value != 71200 {
		t.Fatalf("parseNumber = %v, %v", value, err)
	}
}

type recorded struct {
	mu       sync.Mutex
	requests []*http.Request
}

func (r *recorded) add(request *http.Request) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.requests = append(r.requests, request.Clone(context.Background()))
}

// serve answers each request with the next body; the last body repeats.
func serve(t *testing.T, bodies ...[]byte) (*httptest.Server, *recorded) {
	t.Helper()
	log := &recorded{}
	var next int
	var mu sync.Mutex
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		log.add(request)
		mu.Lock()
		body := bodies[min(next, len(bodies)-1)]
		next++
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	}))
	t.Cleanup(server.Close)
	return server, log
}

func staticToken(token string) TokenSource {
	return func(context.Context) (string, error) { return token, nil }
}

func kisClient(host string) *KISClient {
	return &KISClient{
		Token: staticToken("access"), AppKey: "app", AppSecret: "secret", Host: host,
		Sleep: func(context.Context, time.Duration) error { return nil },
	}
}

var runDate = time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)

func TestKISKRDailyMatchesPython(t *testing.T) {
	server, log := serve(t, fixture(t, "kis_kr_daily_005930.json"))
	target := Target{Market: MarketKR, Symbol: "005930", Partition: PartitionKRX}
	bars, err := kisClient(server.URL).KRDaily(context.Background(), target, 10, runDate)
	if err != nil {
		t.Fatal(err)
	}
	assertGolden(t, "kis_kr_fetched", bars)
	kept, dropped := DropNotYetFinal(bars, runDate)
	if dropped != 1 {
		t.Fatalf("dropped = %d, want the still-trading 2026-11-30 bar", dropped)
	}
	assertGolden(t, "kis_kr_kept", kept)

	request := log.requests[0]
	if request.URL.Path != kisDomesticPath || request.Header.Get("tr_id") != kisDomesticTR {
		t.Fatalf("request %s tr_id %s", request.URL.Path, request.Header.Get("tr_id"))
	}
	want := url.Values{
		"FID_COND_MRKT_DIV_CODE": {"J"}, "FID_INPUT_ISCD": {"005930"}, "FID_PERIOD_DIV_CODE": {"D"},
		"FID_ORG_ADJ_PRC": {"0"}, "FID_INPUT_DATE_1": {"20260703"}, "FID_INPUT_DATE_2": {"20261130"},
	}
	if request.URL.Query().Encode() != want.Encode() {
		t.Fatalf("query = %s, want %s", request.URL.RawQuery, want.Encode())
	}
	if request.Header.Get("authorization") != "Bearer access" || request.Header.Get("appkey") != "app" || request.Header.Get("custtype") != "P" {
		t.Fatal("KIS headers missing")
	}
	if len(log.requests) != 1 {
		t.Fatalf("%d requests, want one page for 10 bars", len(log.requests))
	}
}

func TestKISKRDailyWalksBackUntilEmpty(t *testing.T) {
	server, log := serve(t, fixture(t, "kis_kr_daily_005930.json"), fixture(t, "kis_kr_daily_empty.json"))
	target := Target{Market: MarketKR, Symbol: "005930", Partition: PartitionKRX}
	bars, err := kisClient(server.URL).KRDaily(context.Background(), target, 30, runDate)
	if err != nil {
		t.Fatal(err)
	}
	if len(bars) != 12 || len(log.requests) != 2 {
		t.Fatalf("bars %d requests %d", len(bars), len(log.requests))
	}
	if got := log.requests[1].URL.Query().Get("FID_INPUT_DATE_2"); got != "20261112" {
		t.Fatalf("second window ends %s, want the day before the oldest row", got)
	}
}

func TestKISRefusesRowsMissingARequiredField(t *testing.T) {
	body := []byte(`{"rt_cd":"0","output2":[{"stck_bsop_date":"20261127","stck_clpr":"1","stck_oprc":"1","stck_hgpr":"1","stck_lwpr":"1","acml_vol":"","acml_tr_pbmn":"1"}]}`)
	server, _ := serve(t, body)
	_, err := kisClient(server.URL).KRDaily(context.Background(), Target{Market: MarketKR, Symbol: "005930", Partition: PartitionKRX}, 10, runDate)
	if ErrorClass(err) != "malformed_response" {
		t.Fatalf("err = %v", err)
	}
}

func TestKISRetriesRateLimitThenGivesUp(t *testing.T) {
	server, log := serve(t, fixture(t, "kis_rate_limited.json"))
	_, err := kisClient(server.URL).USDaily(context.Background(), Target{Market: MarketUS, Symbol: "AAPL", Partition: "NASD"}, 10)
	if ErrorClass(err) != "rate_limited" || len(log.requests) != 1+len(kisThrottleBackoff) {
		t.Fatalf("err %v after %d requests", err, len(log.requests))
	}
}

func TestKISTokenExpiredAsksForReissueOnce(t *testing.T) {
	expired := []byte(`{"rt_cd":"1","msg_cd":"EGW00123","msg1":"expired"}`)
	server, log := serve(t, expired, fixture(t, "kis_us_daily_aapl.json"))
	client := kisClient(server.URL)
	var rejected []string
	client.Reject = func(_ context.Context, token string) error {
		rejected = append(rejected, token)
		return nil
	}
	bars, err := client.USDaily(context.Background(), Target{Market: MarketUS, Symbol: "AAPL", Partition: "NASD"}, 10)
	if err != nil || len(bars) != 10 || len(log.requests) != 2 || len(rejected) != 1 || rejected[0] != "access" {
		t.Fatalf("bars %d err %v requests %d rejected %v", len(bars), err, len(log.requests), rejected)
	}
}

func TestKISUSDailyMatchesPython(t *testing.T) {
	server, log := serve(t, fixture(t, "kis_us_daily_aapl.json"))
	bars, err := kisClient(server.URL).USDaily(context.Background(), Target{Market: MarketUS, Symbol: "AAPL", Partition: "NASD"}, 10)
	if err != nil {
		t.Fatal(err)
	}
	assertGolden(t, "kis_us", bars)
	query := log.requests[0].URL.Query()
	if log.requests[0].Header.Get("tr_id") != kisOverseasTR || query.Get("EXCD") != "NAS" || query.Get("SYMB") != "AAPL" ||
		query.Get("GUBN") != "0" || query.Get("MODP") != "1" || query.Get("BYMD") != "" {
		t.Fatalf("query = %s", log.requests[0].URL.RawQuery)
	}
}

func TestKISUSSymbolUsesSlash(t *testing.T) {
	server, log := serve(t, fixture(t, "kis_us_daily_aapl.json"))
	if _, err := kisClient(server.URL).USDaily(context.Background(), Target{Market: MarketUS, Symbol: "BRK.B", Partition: "NYSE"}, 5); err != nil {
		t.Fatal(err)
	}
	if query := log.requests[0].URL.Query(); query.Get("SYMB") != "BRK/B" || query.Get("EXCD") != "NYS" {
		t.Fatalf("query = %s", log.requests[0].URL.RawQuery)
	}
}

func TestTossKRDailyMatchesPython(t *testing.T) {
	server, log := serve(t, fixture(t, "toss_daily_005930_page1.json"), fixture(t, "toss_daily_005930_page2.json"))
	client := &TossClient{Token: staticToken("toss"), Host: server.URL}
	bars, err := client.Daily(context.Background(), Target{Market: MarketKR, Symbol: "005930", Partition: PartitionKRX}, 10, SourceToss)
	if err != nil {
		t.Fatal(err)
	}
	assertGolden(t, "toss_kr_fetched", bars)
	kept, _ := DropNotYetFinal(bars, runDate)
	assertGolden(t, "toss_kr_kept", kept)
	if len(log.requests) != 2 {
		t.Fatalf("%d requests", len(log.requests))
	}
	first, second := log.requests[0].URL.Query(), log.requests[1].URL.Query()
	if first.Get("interval") != "1d" || first.Get("adjusted") != "true" || first.Get("count") != "10" || first.Has("before") {
		t.Fatalf("first query %s", log.requests[0].URL.RawQuery)
	}
	if second.Get("count") != "6" || second.Get("before") != "2026-11-25T00:00:00.000+09:00" {
		t.Fatalf("second query %s", log.requests[1].URL.RawQuery)
	}
	if log.requests[0].Header.Get("Authorization") != "Bearer toss" || log.requests[0].URL.Path != tossCandles {
		t.Fatal("Toss request lacks the bearer token or path")
	}
}

func TestTossUSDailyMatchesPython(t *testing.T) {
	server, _ := serve(t, fixture(t, "toss_daily_aapl.json"))
	client := &TossClient{Token: staticToken("toss"), Host: server.URL}
	bars, err := client.Daily(context.Background(), Target{Market: MarketUS, Symbol: "AAPL", Partition: "NASD"}, 10, SourceTossFallback)
	if err != nil {
		t.Fatal(err)
	}
	assertGolden(t, "toss_us", bars)
}

func TestUpbitDailyMatchesPython(t *testing.T) {
	server, log := serve(t, fixture(t, "upbit_days_krw_btc.json"))
	client := &UpbitClient{Host: server.URL, Now: func() time.Time { return time.Date(2026, 11, 30, 3, 0, 0, 0, time.UTC) }}
	bars, err := client.Daily(context.Background(), Target{Market: MarketCrypto, Symbol: "KRW-BTC", Partition: PartitionUpbitKRW}, 10)
	if err != nil {
		t.Fatal(err)
	}
	assertGolden(t, "upbit", bars)
	if query := log.requests[0].URL.Query(); log.requests[0].URL.Path != "/v1/candles/days" || query.Get("market") != "KRW-BTC" || query.Get("count") != "10" {
		t.Fatalf("request %s", log.requests[0].URL)
	}
}

func TestLastClosedUpbitDay(t *testing.T) {
	for _, c := range []struct {
		now  time.Time
		want string
	}{
		{time.Date(2026, 11, 29, 23, 59, 0, 0, time.UTC), "2026-11-28"}, // 08:59 KST 11-30
		{time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC), "2026-11-29"},   // 09:00 KST 11-30
	} {
		if got := LastClosedUpbitDay(c.now); got != c.want {
			t.Errorf("LastClosedUpbitDay(%s) = %s, want %s", c.now, got, c.want)
		}
	}
}

func TestYahooDailyMatchesPython(t *testing.T) {
	for _, c := range []struct {
		golden string
		now    time.Time
	}{
		{"yahoo_open", time.Date(2026, 11, 30, 15, 0, 0, 0, time.UTC)},
		{"yahoo_closed", time.Date(2026, 11, 30, 22, 0, 0, 0, time.UTC)},
	} {
		server, log := serve(t, fixture(t, "yahoo_chart_brk_b.json"))
		client := &YahooClient{Host: server.URL, Now: func() time.Time { return c.now }}
		bars, err := client.Daily(context.Background(), Target{Market: MarketUS, Symbol: "BRK.B", Partition: "NYSE"}, 10)
		if err != nil {
			t.Fatal(err)
		}
		assertGolden(t, c.golden, bars)
		if log.requests[0].URL.Path != "/v8/finance/chart/BRK-B" || log.requests[0].URL.Query().Get("interval") != "1d" {
			t.Fatalf("request %s", log.requests[0].URL)
		}
	}
}

func TestValidateHostRefusesCleartextRemote(t *testing.T) {
	for _, raw := range []string{"http://example.com", "https://user:pw@example.com", "https://example.com?x=1", "ftp://example.com"} {
		if ValidateHost(raw) == nil {
			t.Errorf("ValidateHost(%q) accepted", raw)
		}
	}
	for _, raw := range []string{"https://openapi.koreainvestment.com:9443", "http://127.0.0.1:8080"} {
		if err := ValidateHost(raw); err != nil {
			t.Errorf("ValidateHost(%q) = %v", raw, err)
		}
	}
}
