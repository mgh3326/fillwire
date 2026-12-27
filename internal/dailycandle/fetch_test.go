package dailycandle

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/ratebudget"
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
	if request.URL.Path != KISDomesticDailyPath || request.Header.Get("tr_id") != kisDomesticTR {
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
	client := &TossClient{Token: staticToken("toss"), HTTP: toServer(server)}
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
	client := &TossClient{Token: staticToken("toss"), HTTP: toServer(server)}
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

// serveStatus answers each request with the next (status, body) pair; the
// last one repeats.
func serveStatus(t *testing.T, statuses []int, bodies ...[]byte) (*httptest.Server, *recorded) {
	t.Helper()
	log := &recorded{}
	var next int
	var mu sync.Mutex
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		log.add(request)
		mu.Lock()
		index := min(next, len(bodies)-1)
		next++
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(statuses[index])
		_, _ = w.Write(bodies[index])
	}))
	t.Cleanup(server.Close)
	return server, log
}

// KIS answers token expiry and throttling with a business envelope on HTTP
// 500 as well; the token retry and the throttle backoff must still run.
func TestKISBusinessErrorsOnHTTP500(t *testing.T) {
	expired := []byte(`{"rt_cd":"1","msg_cd":"EGW00123","msg1":"expired"}`)
	server, log := serveStatus(t, []int{500, 200}, expired, fixture(t, "kis_us_daily_aapl.json"))
	client := kisClient(server.URL)
	var rejected []string
	client.Reject = func(_ context.Context, token string) error {
		rejected = append(rejected, token)
		return nil
	}
	bars, err := client.USDaily(context.Background(), Target{Market: MarketUS, Symbol: "AAPL", Partition: "NASD"}, 10)
	if err != nil || len(bars) != 10 || len(rejected) != 1 || len(log.requests) != 2 {
		t.Fatalf("bars %d err %v rejected %v requests %d", len(bars), err, rejected, len(log.requests))
	}

	throttled, throttleLog := serveStatus(t, []int{500}, fixture(t, "kis_rate_limited.json"))
	_, err = kisClient(throttled.URL).USDaily(context.Background(), Target{Market: MarketUS, Symbol: "AAPL", Partition: "NASD"}, 10)
	if ErrorClass(err) != "rate_limited" || len(throttleLog.requests) != 1+len(kisThrottleBackoff) {
		t.Fatalf("err %v after %d requests", err, len(throttleLog.requests))
	}

	other, _ := serveStatus(t, []int{500}, []byte(`{"rt_cd":"1","msg_cd":"OPSQ0001","msg1":"x"}`))
	if _, err := kisClient(other.URL).USDaily(context.Background(), Target{Market: MarketUS, Symbol: "AAPL", Partition: "NASD"}, 10); ErrorClass(err) != "fetch_error" {
		t.Fatalf("other 500 refusal: %v", err)
	}
}

// A blank numeric field fails the lane like Python's float(""), instead of
// defaulting to the close or to zero volume.
func TestKISUSBlankFieldIsMalformed(t *testing.T) {
	for _, field := range []string{"tvol", "open", "high", "low"} {
		body := []byte(`{"rt_cd":"0","output2":[{"xymd":"20261127","clos":"237.33","open":"236.91","high":"238.64","low":"235.28","tvol":"45123456"}]}`)
		body = bytes.Replace(body, []byte(`"`+field+`":"`), []byte(`"`+field+`":"","x_`+field+`":"`), 1)
		server, _ := serve(t, body)
		_, err := kisClient(server.URL).USDaily(context.Background(), Target{Market: MarketUS, Symbol: "AAPL", Partition: "NASD"}, 10)
		if ErrorClass(err) != "malformed_response" {
			t.Errorf("blank %s: err %v", field, err)
		}
	}
	// An absent field still takes the frame_to_rows default.
	server, _ := serve(t, []byte(`{"rt_cd":"0","output2":[{"xymd":"20261127","clos":"237.33","tvol":"10"}]}`))
	bars, err := kisClient(server.URL).USDaily(context.Background(), Target{Market: MarketUS, Symbol: "AAPL", Partition: "NASD"}, 10)
	if err != nil || len(bars) != 1 || bars[0].Open != "237.33" {
		t.Fatalf("absent open: %+v %v", bars, err)
	}
}

// The closed-bucket cutoff is fixed before the request: a response that
// finishes after the 09:00 KST roll still drops the bucket that was open when
// the request was sent, and the request bounds itself with "to".
func TestUpbitCutoffIsFixedBeforeTheRequest(t *testing.T) {
	server, log := serve(t, fixture(t, "upbit_days_krw_btc.json"))
	clock := []time.Time{
		time.Date(2026, 11, 28, 23, 59, 59, 0, time.UTC), // 08:59:59 KST 11-29: bucket 11-28 is open
		time.Date(2026, 11, 29, 0, 0, 1, 0, time.UTC),    // 09:00:01 KST 11-29
	}
	calls := 0
	client := &UpbitClient{Host: server.URL, Now: func() time.Time {
		now := clock[min(calls, len(clock)-1)]
		calls++
		return now
	}}
	bars, err := client.Daily(context.Background(), Target{Market: MarketCrypto, Symbol: "KRW-BTC", Partition: PartitionUpbitKRW}, 10)
	if err != nil {
		t.Fatal(err)
	}
	for _, bar := range bars {
		if bar.Date >= "2026-11-28" {
			t.Fatalf("the bucket open at request time was kept: %s", bar.Date)
		}
	}
	if got := log.requests[0].URL.Query().Get("to"); got != "2026-11-28T00:00:00Z" {
		t.Fatalf("to = %q, want the open bucket's start", got)
	}
}

func upbitFixtureClient(server *httptest.Server, waits *[]time.Duration) *UpbitClient {
	return &UpbitClient{
		Host: server.URL,
		Now:  func() time.Time { return time.Date(2026, 11, 30, 3, 0, 0, 0, time.UTC) },
		Sleep: func(_ context.Context, d time.Duration) error {
			*waits = append(*waits, d)
			return nil
		},
	}
}

var upbitTarget = Target{Market: MarketCrypto, Symbol: "KRW-BTC", Partition: PartitionUpbitKRW}

// A 429 on the Upbit day-candle read waits and retries the same symbol: a
// jittered backoff window per retry when Upbit sends no Retry-After, then the
// read succeeds unchanged.
func TestUpbitDailyRetriesRateLimit(t *testing.T) {
	server, log := serveStatus(t,
		[]int{http.StatusTooManyRequests, http.StatusTooManyRequests, http.StatusOK},
		[]byte(`{"error":{"name":"too_many_requests"}}`),
		[]byte(`{"error":{"name":"too_many_requests"}}`),
		fixture(t, "upbit_days_krw_btc.json"))
	var waits []time.Duration
	bars, err := upbitFixtureClient(server, &waits).Daily(context.Background(), upbitTarget, 10)
	if err != nil {
		t.Fatal(err)
	}
	assertGolden(t, "upbit", bars)
	if len(log.requests) != 3 || len(waits) != 2 {
		t.Fatalf("requests %d waits %v, want 3 attempts and 2 backoff waits", len(log.requests), waits)
	}
	for index, wait := range waits {
		window := upbitThrottleBackoff[index]
		if wait < window[0] || wait > window[1] {
			t.Errorf("retry %d waited %s, outside the %s..%s window", index, wait, window[0], window[1])
		}
	}
}

// A 429's Retry-After is the wait before the retry, not a backoff window.
func TestUpbitDailyWaitsRetryAfter(t *testing.T) {
	log := &recorded{}
	var served int
	var mu sync.Mutex
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		log.add(request)
		mu.Lock()
		served++
		first := served == 1
		mu.Unlock()
		if first {
			w.Header().Set("Retry-After", "3")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(fixture(t, "upbit_days_krw_btc.json"))
	}))
	t.Cleanup(server.Close)
	var waits []time.Duration
	bars, err := upbitFixtureClient(server, &waits).Daily(context.Background(), upbitTarget, 10)
	if err != nil || len(bars) == 0 {
		t.Fatalf("bars %d err %v", len(bars), err)
	}
	if len(waits) != 1 || waits[0] != 3*time.Second || len(log.requests) != 2 {
		t.Fatalf("waits %v requests %d, want one 3s Retry-After wait and a second request", waits, len(log.requests))
	}
}

func TestUpbitRetryAfterSleepLimitAndSharedCooldown(t *testing.T) {
	var mu sync.Mutex
	now := time.Date(2026, 11, 30, 3, 0, 0, 0, time.UTC)
	clock := func() time.Time { mu.Lock(); defer mu.Unlock(); return now }
	advance := func(d time.Duration) { mu.Lock(); now = now.Add(d); mu.Unlock() }
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if requests.Add(1) == 1 {
			w.Header().Set("Retry-After", "31")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(fixture(t, "upbit_days_krw_btc.json"))
	}))
	t.Cleanup(server.Close)
	var waits []time.Duration
	client := &UpbitClient{Host: server.URL, Now: clock, Sleep: func(_ context.Context, d time.Duration) error {
		waits = append(waits, d)
		advance(d)
		return nil
	}}
	_, err := client.Daily(context.Background(), upbitTarget, 10)
	if !errors.Is(err, ErrRateLimited) || !strings.Contains(err.Error(), "31 seconds") {
		t.Fatalf("first read err = %v, want rate limited for 31 seconds", err)
	}
	if len(waits) != 0 || requests.Load() != 1 {
		t.Fatalf("waits %v requests %d, want no wait and one request", waits, requests.Load())
	}
	limiter := NewLimiter(8)
	client.Limiter = limiter
	_, err = client.Daily(context.Background(), Target{Market: MarketCrypto, Symbol: "KRW-ETH", Partition: PartitionUpbitKRW}, 10)
	if !errors.Is(err, ErrRateLimited) || requests.Load() != 1 {
		t.Fatalf("second symbol err = %v requests %d, want immediate rate limit without request", err, requests.Load())
	}
	if !limiter.next.IsZero() {
		t.Fatalf("blocked read consumed limiter slot: next = %s", limiter.next)
	}
	advance(32 * time.Second)
	if _, err := client.Daily(context.Background(), upbitTarget, 10); err != nil {
		t.Fatalf("read after cooldown: %v", err)
	}
	if requests.Load() != 2 {
		t.Fatalf("requests %d after cooldown, want 2", requests.Load())
	}
}

func TestUpbitRetryAfterAtSleepLimitIsRetried(t *testing.T) {
	var clockMu sync.Mutex
	now := time.Date(2026, 11, 30, 3, 0, 0, 0, time.UTC)
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if requests.Add(1) == 1 {
			w.Header().Set("Retry-After", "30")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(fixture(t, "upbit_days_krw_btc.json"))
	}))
	t.Cleanup(server.Close)
	var waits []time.Duration
	client := &UpbitClient{Host: server.URL, Now: func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}, Sleep: func(_ context.Context, d time.Duration) error {
		waits = append(waits, d)
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
		return nil
	}}
	if _, err := client.Daily(context.Background(), upbitTarget, 10); err != nil {
		t.Fatal(err)
	}
	if len(waits) != 1 || waits[0] != 30*time.Second || requests.Load() != 2 {
		t.Fatalf("waits %v requests %d, want one 30s wait and two requests", waits, requests.Load())
	}
}

func TestUpbitRetryAfterZeroUsesBackoff(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if requests.Add(1) == 1 {
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(fixture(t, "upbit_days_krw_btc.json"))
	}))
	t.Cleanup(server.Close)
	var waits []time.Duration
	if _, err := upbitFixtureClient(server, &waits).Daily(context.Background(), upbitTarget, 10); err != nil {
		t.Fatal(err)
	}
	if len(waits) != 1 || waits[0] < upbitThrottleBackoff[0][0] || waits[0] > upbitThrottleBackoff[0][1] || requests.Load() != 2 {
		t.Fatalf("waits %v requests %d, want first backoff window and two requests", waits, requests.Load())
	}
}

func TestUpbitRetryAfterDatePausesClient(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.Header().Set("Retry-After", time.Now().Add(3*time.Hour).UTC().Format(http.TimeFormat))
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	t.Cleanup(server.Close)
	var waits []time.Duration
	client := upbitFixtureClient(server, &waits)
	_, err := client.Daily(context.Background(), upbitTarget, 10)
	if !errors.Is(err, ErrRateLimited) || !strings.Contains(err.Error(), "seconds") {
		t.Fatalf("err = %v, want rate limited with a whole-second wait", err)
	}
	if len(waits) != 0 || requests.Load() != 1 {
		t.Fatalf("waits %v requests %d, want no wait and one request", waits, requests.Load())
	}
}

func TestUpbitCooldownOnlyMovesForwardAndIsConcurrent(t *testing.T) {
	started := make(chan int, 2)
	releaseLong := make(chan struct{})
	releaseShort := make(chan struct{})
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		call := int(requests.Add(1))
		started <- call
		if call == 1 {
			<-releaseLong
			w.Header().Set("Retry-After", "120")
		} else {
			<-releaseShort
			w.Header().Set("Retry-After", "31")
		}
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	t.Cleanup(server.Close)
	client := &UpbitClient{Host: server.URL, Now: func() time.Time {
		return time.Date(2026, 11, 30, 3, 0, 0, 0, time.UTC)
	}}
	results := make(chan error, 2)
	for range 2 {
		go func() {
			_, err := client.get(context.Background(), server.URL, http.Header{})
			results <- err
		}()
	}
	<-started
	<-started
	close(releaseLong)
	if err := <-results; !errors.Is(err, ErrRateLimited) {
		t.Fatalf("long Retry-After err = %v", err)
	}
	close(releaseShort)
	if err := <-results; !errors.Is(err, ErrRateLimited) {
		t.Fatalf("shorter Retry-After err = %v", err)
	}
	if got := client.rateLimitWait(); got != 120*time.Second {
		t.Fatalf("cooldown = %s, want 2m after the later shorter answer", got)
	}

	limiter := NewLimiter(8)
	client.Limiter = limiter
	const readers = 8
	for range readers {
		go func() {
			_, err := client.get(context.Background(), server.URL, http.Header{})
			results <- err
		}()
	}
	for range readers {
		if err := <-results; !errors.Is(err, ErrRateLimited) {
			t.Fatalf("concurrent blocked read err = %v", err)
		}
	}
	if got := requests.Load(); got != 2 {
		t.Fatalf("request count = %d, want only the two in-flight requests", got)
	}
	if !limiter.next.IsZero() {
		t.Fatalf("blocked reads consumed limiter slot: next = %s", limiter.next)
	}
}

func TestUpbitQueuedReaderRechecksCooldownAfterLimiter(t *testing.T) {
	firstEntered := make(chan struct{})
	release429 := make(chan struct{})
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if requests.Add(1) == 1 {
			close(firstEntered)
			<-release429
			w.Header().Set("Retry-After", "120")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)
	limiter := NewLimiter(10)
	client := &UpbitClient{Host: server.URL, Limiter: limiter}
	results := make(chan error, 2)
	go func() {
		_, err := client.get(context.Background(), server.URL, http.Header{})
		results <- err
	}()
	<-firstEntered
	limiter.mu.Lock()
	firstNext := limiter.next
	limiter.mu.Unlock()
	go func() {
		_, err := client.get(context.Background(), server.URL, http.Header{})
		results <- err
	}()
	deadline := time.Now().Add(time.Second)
	for {
		limiter.mu.Lock()
		queued := limiter.next.After(firstNext)
		limiter.mu.Unlock()
		if queued {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("second reader did not reserve a limiter slot")
		}
		time.Sleep(time.Millisecond)
	}
	close(release429)
	if err := <-results; !errors.Is(err, ErrRateLimited) {
		t.Fatalf("first reader err = %v, want rate limited", err)
	}
	if err := <-results; !errors.Is(err, ErrRateLimited) {
		t.Fatalf("queued reader err = %v, want rate limited after limiter wait", err)
	}
	if got := requests.Load(); got != 1 {
		t.Fatalf("request count = %d, want queued reader stopped before GET", got)
	}
}

type failingReadCloser struct{}

func (failingReadCloser) Read([]byte) (int, error) { return 0, errors.New("fixture body read failed") }
func (failingReadCloser) Close() error             { return nil }

func TestUpbitLongRetryAfterPausesOnBodyReadError(t *testing.T) {
	var requests atomic.Int32
	client := &UpbitClient{Host: "http://upbit.fixture", HTTP: &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
		requests.Add(1)
		header := make(http.Header)
		header.Set("Retry-After", "120")
		return &http.Response{StatusCode: http.StatusTooManyRequests, Header: header, Body: failingReadCloser{}}, nil
	})}}
	_, err := client.get(context.Background(), "http://upbit.fixture/candles", http.Header{})
	if !errors.Is(err, ErrRateLimited) {
		t.Fatalf("429 body read error = %v, want long rate limit", err)
	}
	_, err = client.get(context.Background(), "http://upbit.fixture/candles", http.Header{})
	if !errors.Is(err, ErrRateLimited) || requests.Load() != 1 {
		t.Fatalf("second read err = %v requests %d, want cooldown without another request", err, requests.Load())
	}
}

// A symbol still rate-limited after the bound stays a reported rate_limited
// failure; the run keeps it in failed_symbols (exit 3), never drops it.
func TestUpbitDailyRateLimitGivesUp(t *testing.T) {
	server, log := serveStatus(t, []int{http.StatusTooManyRequests}, []byte(`{"error":{"name":"too_many_requests"}}`))
	var waits []time.Duration
	_, err := upbitFixtureClient(server, &waits).Daily(context.Background(), upbitTarget, 10)
	if ErrorClass(err) != "rate_limited" {
		t.Fatalf("err %v", err)
	}
	if want := 1 + len(upbitThrottleBackoff); len(log.requests) != want || len(waits) != len(upbitThrottleBackoff) {
		t.Fatalf("requests %d waits %d, want %d attempts and %d retries", len(log.requests), len(waits), want, len(upbitThrottleBackoff))
	}
}

// Only a 429 retries: any other refusal fails the symbol on the first answer.
func TestUpbitDailyDoesNotRetryOtherErrors(t *testing.T) {
	server, log := serveStatus(t, []int{http.StatusInternalServerError}, []byte(`{"error":{"name":"internal"}}`))
	var waits []time.Duration
	_, err := upbitFixtureClient(server, &waits).Daily(context.Background(), upbitTarget, 10)
	if ErrorClass(err) != "fetch_error" || len(log.requests) != 1 || len(waits) != 0 {
		t.Fatalf("err %v requests %d waits %v", err, len(log.requests), waits)
	}
}

// Every attempt, retries included, takes a limiter slot: four paced attempts
// at 50 ms intervals cannot finish in under ~150 ms.
func TestUpbitDailyPacesEveryAttempt(t *testing.T) {
	server, _ := serveStatus(t, []int{http.StatusTooManyRequests}, []byte(`{}`))
	client := upbitFixtureClient(server, &[]time.Duration{})
	client.Limiter = NewLimiter(20)
	start := time.Now()
	_, err := client.Daily(context.Background(), upbitTarget, 10)
	if ErrorClass(err) != "rate_limited" {
		t.Fatalf("err %v", err)
	}
	if elapsed := time.Since(start); elapsed < 120*time.Millisecond {
		t.Fatalf("4 paced attempts took %s; the limiter did not space the retries", elapsed)
	}
}

// Toss pages take a ratebudget slot (decision/2026-11-30/fillwire-toss-rest-
// allowed): a refused slot waits its RetryAfter, and a 429 closes the
// endpoint for the next page.
func TestTossUsesTheRateBudget(t *testing.T) {
	server, log := serveStatus(t, []int{429, 200}, []byte(`{}`), fixture(t, "toss_daily_aapl.json"))
	budget, err := NewTossBudget(5, 1)
	if err != nil {
		t.Fatal(err)
	}
	var waits []time.Duration
	client := &TossClient{Token: staticToken("toss"), HTTP: toServer(server), Budget: budget,
		Sleep: func(_ context.Context, d time.Duration) error { waits = append(waits, d); time.Sleep(d); return nil }}
	target := Target{Market: MarketUS, Symbol: "AAPL", Partition: "NASD"}
	if _, err := client.Daily(context.Background(), target, 10, SourceTossFallback); ErrorClass(err) != "rate_limited" {
		t.Fatalf("429 page: %v", err)
	}
	// The endpoint is closed after the 429; the next page waits, then runs.
	bars, err := client.Daily(context.Background(), target, 10, SourceTossFallback)
	if err != nil || len(bars) != 10 || len(waits) == 0 || len(log.requests) != 2 {
		t.Fatalf("bars %d err %v waits %v requests %d", len(bars), err, waits, len(log.requests))
	}
	if _, err := NewTossBudget(5, 1.5); err == nil {
		t.Fatal("a share above 1 was accepted")
	}
}

// A 429's Retry-After reaches the budget: the endpoint stays closed for the
// 60 seconds Toss asked for, not the budget's one-second fallback.
func TestTossRetryAfterReachesTheBudget(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", "60")
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	t.Cleanup(server.Close)
	budget, err := NewTossBudget(5, 1)
	if err != nil {
		t.Fatal(err)
	}
	client := &TossClient{Token: staticToken("toss"), HTTP: toServer(server), Budget: budget}
	if _, err := client.Daily(context.Background(), Target{Market: MarketUS, Symbol: "AAPL", Partition: "NASD"}, 10, SourceTossFallback); ErrorClass(err) != "rate_limited" {
		t.Fatalf("429: %v", err)
	}
	var refusal *ratebudget.Refusal
	if err := budget.Acquire(TossBudgetKey); !errors.As(err, &refusal) || refusal.RetryAfter < 55*time.Second {
		t.Fatalf("endpoint after a Retry-After: 60 answer: %v", err)
	}
}

// toServer is the test transport: requests addressed to the pinned Toss
// origin are delivered to the fixture server, recording the origin asked for.
func toServer(server *httptest.Server) *http.Client {
	target, _ := url.Parse(server.URL)
	return &http.Client{Transport: roundTrip(func(request *http.Request) (*http.Response, error) {
		if request.URL.Scheme+"://"+request.URL.Host != TossHost {
			return nil, fmt.Errorf("request left the pinned Toss origin: %s", request.URL)
		}
		clone := request.Clone(request.Context())
		clone.URL.Scheme, clone.URL.Host, clone.Host = target.Scheme, target.Host, target.Host
		return http.DefaultTransport.RoundTrip(clone)
	})}
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(request *http.Request) (*http.Response, error) { return f(request) }

// The Toss client only ever addresses the pinned production origin: the
// bearer token never goes to a configured host.
func TestTossOriginIsPinned(t *testing.T) {
	var asked []string
	client := &TossClient{Token: staticToken("secret-bearer"), HTTP: &http.Client{Transport: roundTrip(func(request *http.Request) (*http.Response, error) {
		asked = append(asked, request.URL.Scheme+"://"+request.URL.Host+request.URL.Path)
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"result":{"candles":[]}}`)), Header: http.Header{}}, nil
	})}}
	if _, err := client.Daily(context.Background(), Target{Market: MarketUS, Symbol: "AAPL", Partition: "NASD"}, 10, SourceTossFallback); err != nil {
		t.Fatal(err)
	}
	if len(asked) != 1 || asked[0] != TossHost+tossCandles {
		t.Fatalf("requests %v, want only %s%s", asked, TossHost, tossCandles)
	}
}
