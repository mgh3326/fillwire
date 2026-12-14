package nhchart

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"regexp"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/sourcepool"
	"github.com/mgh3326/fillwire/internal/sourcepool/guard"
)

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(request *http.Request) (*http.Response, error) { return f(request) }

type tokens struct {
	reads       int
	invalidated []string
}

func (s *tokens) Token(context.Context) (string, error) { s.reads++; return "nh-token", nil }
func (s *tokens) Invalidate(token string)               { s.invalidated = append(s.invalidated, token) }

func at(hour, minute int) time.Time { return time.Date(2026, 11, 30, hour, minute, 0, 0, kst.Zone) }

func item(pool sourcepool.Pool, venue string) sourcepool.Item {
	return sourcepool.Item{Pool: pool, Symbol: "005930", Venue: venue, From: at(9, 0).UTC(), To: at(9, 30).UTC()}
}

func usItem() sourcepool.Item {
	from := time.Date(2026, 11, 30, 9, 30, 0, 0, marketminute.Eastern)
	return sourcepool.Item{Pool: sourcepool.PoolUSRegular, Symbol: "AAPL", Venue: "NASD", From: from.UTC(), To: from.Add(3 * time.Minute).UTC()}
}

func calendar(t *testing.T) *marketminute.Calendar {
	c, err := marketminute.LoadCalendar([]byte(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestNHDefaultsToMockAndStartsUnverified(t *testing.T) {
	source := &Source{}
	if source.Host() != sourcepool.HostMock {
		t.Fatal("NH must default to the mock host")
	}
	pools := source.Pools()
	if len(pools) != 2 || pools[0] != sourcepool.PoolKRXRegular || pools[1] != sourcepool.PoolNXT {
		t.Fatalf("default pools %v", pools)
	}
	kis := &stubKIS{}
	gate, err := sourcepool.NewGate(nil, []sourcepool.Source{kis, source}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, pool := range source.Pools() {
		if gate.Admitted(source, pool) {
			t.Fatalf("NH admitted to %s without a gate entry", pool)
		}
	}
	if MockHost != "moapi.nhplug.com:8443" || MockURL != "https://moapi.nhplug.com:8443" {
		t.Fatal("NH mock host pins changed")
	}
}

func TestLiveHostIsExplicitAndReadOnly(t *testing.T) {
	live := &Source{Live: true}
	if live.Host() != sourcepool.HostLive || live.Budget().AccountRef != "live-readonly" {
		t.Fatalf("live host/budget: %s %s", live.Host(), live.Budget().AccountRef)
	}
	pools := live.Pools()
	want := map[sourcepool.Pool]bool{sourcepool.PoolKRXRegular: true, sourcepool.PoolNXT: true, sourcepool.PoolUSRegular: true}
	if len(pools) != len(want) {
		t.Fatalf("live pools %v", pools)
	}
	for _, pool := range pools {
		if !want[pool] || pool == sourcepool.PoolUSDay {
			t.Fatalf("live pools %v", pools)
		}
	}
	if len(live.Budget().Endpoints) != 2 {
		t.Fatalf("live budget endpoints %+v", live.Budget().Endpoints)
	}
	if _, err := live.Key(sourcepool.Item{Pool: sourcepool.PoolUSDay}); !errors.Is(err, sourcepool.ErrConfig) {
		t.Fatalf("us_day key err %v", err)
	}
	raw, err := os.ReadFile("nhchart.go")
	if err != nil {
		t.Fatal(err)
	}
	forbidden := regexp.MustCompile(`(?i)/(krstock|gbstock)/(order|account|inquiry)|/n2/acctinfo|act_no`)
	if forbidden.Match(raw) {
		t.Fatal("nhchart names a non-read-only NH route")
	}
	if LiveHost != "api.nhplug.com:8443" || LiveURL != "https://api.nhplug.com:8443" {
		t.Fatal("NH live host pins changed")
	}
}

func TestMinuteReadsAreRefusedUntilTheTimeFieldIsNamed(t *testing.T) {
	toks := &tokens{}
	source := &Source{Enabled: true, Tokens: toks, Calendar: calendar(t), HTTP: &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
		t.Fatal("request sent")
		return nil, nil
	})}}
	if result := source.Fetch(context.Background(), item(sourcepool.PoolKRXRegular, "KRX")); !errors.Is(result.Err, ErrMinuteShapeUnverified) || !result.Local {
		t.Fatalf("Fetch = %+v, want a local ErrMinuteShapeUnverified", result)
	}
	liveUS := &Source{Enabled: true, Live: true, Tokens: toks, Calendar: calendar(t), HTTP: source.HTTP, MinuteTimeField: "test_time_field"}
	if result := liveUS.Fetch(context.Background(), usItem()); !errors.Is(result.Err, ErrMinuteShapeUnverified) || !result.Local {
		t.Fatalf("US Fetch = %+v, want a local ErrMinuteShapeUnverified", result)
	}
	source.Enabled = false
	source.MinuteTimeField = "test_time_field"
	if result := source.Fetch(context.Background(), item(sourcepool.PoolKRXRegular, "KRX")); !errors.Is(result.Err, ErrDisabled) {
		t.Fatalf("disabled: %+v", result)
	}
	if toks.reads != 0 {
		t.Fatal("a refused read took a token")
	}
}

func TestFetchPinsTheMockPeriodRoute(t *testing.T) {
	// The time field name is the test's own, not a claim about NH's shape:
	// the source reads whatever field the operator names.
	answer := []byte(`{"rsp_cd":"00000","Output_1": [
		{"bsop_date": "20261130", "test_time_field": "090100", "stck_oprc": "78900", "stck_hgpr": "79000", "stck_lwpr": "78800", "stck_prpr": "78850", "vol": "3105"},
		{"bsop_date": "20261130", "test_time_field": "090000", "stck_oprc": "79000", "stck_hgpr": "79100", "stck_lwpr": "78900", "stck_prpr": "78900", "vol": "45210"}
	]}`)
	var urls []string
	var inputs []map[string]string
	toks := &tokens{}
	calls := 0
	source := &Source{Enabled: true, Tokens: toks, Calendar: calendar(t), MinuteTimeField: "test_time_field", Clock: func() time.Time { return at(9, 5).Add(time.Duration(calls) * time.Second) },
		HTTP: &http.Client{Transport: roundTrip(func(request *http.Request) (*http.Response, error) {
			calls++
			raw, _ := io.ReadAll(request.Body)
			var body struct {
				Input map[string]string `json:"Input_0"`
			}
			_ = json.Unmarshal(raw, &body)
			urls, inputs = append(urls, request.URL.String()), append(inputs, body.Input)
			status := 200
			if calls == 1 {
				status = 401
			}
			return &http.Response{StatusCode: status, Body: io.NopCloser(bytes.NewReader(answer)), Request: request}, nil
		})}}
	result := source.Fetch(context.Background(), item(sourcepool.PoolNXT, "NTX"))
	if result.Err != nil {
		t.Fatal(result.Err)
	}
	if len(toks.invalidated) != 1 || len(urls) != 2 || urls[1] != MockURL+PeriodPath {
		t.Fatalf("invalidated %v, urls %v", toks.invalidated, urls)
	}
	if inputs[1]["market_cd"] != "NXT" || inputs[1]["gubun"] != "5" || inputs[1]["edate"] != "20261130" {
		t.Fatalf("input %v", inputs[1])
	}
	if _, liveOnly := inputs[1]["view_main_yn"]; liveOnly {
		t.Fatalf("the mock request changed shape: %v", inputs[1])
	}
	if len(result.Bars) != 2 || result.Bars[0].Source != sourcepool.SourceNH || result.Bars[0].Venue != "NTX" || result.Bars[1].Volume != "3105" || !result.Bars[0].ReceivedAt.Equal(at(9, 5).Add(2*time.Second)) {
		t.Fatalf("bars %+v", result.Bars)
	}
}

func TestLiveKRUsesThePinnedLivePeriodRoute(t *testing.T) {
	answer := []byte(`{"rsp_cd":"00000","Output_1": [
		{"bsop_date": "20261130", "test_time_field": "090000", "stck_oprc": 79000, "stck_hgpr": 79100, "stck_lwpr": 78900, "stck_prpr": 78900, "vol": 45210}
	]}`)
	var url string
	var input map[string]string
	source := &Source{Enabled: true, Live: true, Tokens: &tokens{}, Calendar: calendar(t), MinuteTimeField: "test_time_field", Clock: func() time.Time { return at(9, 5) },
		HTTP: &http.Client{Transport: roundTrip(func(request *http.Request) (*http.Response, error) {
			url = request.URL.String()
			var body struct {
				Input map[string]string `json:"Input_0"`
			}
			raw, _ := io.ReadAll(request.Body)
			_ = json.Unmarshal(raw, &body)
			input = body.Input
			return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(answer)), Request: request}, nil
		})}}
	result := source.Fetch(context.Background(), item(sourcepool.PoolKRXRegular, "KRX"))
	if result.Err != nil {
		t.Fatal(result.Err)
	}
	if url != LiveURL+KRPeriodPath {
		t.Fatalf("live url %s", url)
	}
	if input["market_cd"] != "KRX" || input["gubun"] != "5" || input["view_main_yn"] != "Y" {
		t.Fatalf("live input %v", input)
	}
	if len(result.Bars) != 1 || result.Bars[0].Open != "79000" || result.Bars[0].Volume != "45210" {
		t.Fatalf("bars %+v", result.Bars)
	}
}

func TestLiveUSUsesThePinnedMinuteRouteAndParsesRows(t *testing.T) {
	answer := []byte(`{"rsp_cd":"00000","Output_1": [
		{"trade_date": "20261130", "trade_time": "093100", "open_prc": 231.20, "high": 231.80, "low": 231.10, "close_prc": 231.50, "movolume": 81},
		{"trade_date": "20261130", "trade_time": "093000", "open_prc": 230.90, "high": 231.30, "low": 230.80, "close_prc": 231.10, "movolume": 120}
	]}`)
	var url string
	var input map[string]string
	clock := time.Date(2026, 11, 30, 9, 33, 0, 0, marketminute.Eastern)
	source := &Source{Enabled: true, Live: true, Tokens: &tokens{}, Calendar: calendar(t), USMinuteTimeField: "trade_time", Clock: func() time.Time { return clock },
		HTTP: &http.Client{Transport: roundTrip(func(request *http.Request) (*http.Response, error) {
			url = request.URL.String()
			var body struct {
				Input map[string]string `json:"Input_0"`
			}
			raw, _ := io.ReadAll(request.Body)
			_ = json.Unmarshal(raw, &body)
			input = body.Input
			return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(answer)), Request: request}, nil
		})}}
	result := source.Fetch(context.Background(), usItem())
	if result.Err != nil {
		t.Fatal(result.Err)
	}
	if url != LiveURL+USPeriodPath {
		t.Fatalf("live US url %s", url)
	}
	if input["iem_cd"] != "AAPL" || input["gubun"] != "2" || input["xtick"] != "0001" || input["market_cls"] != "1" || input["end_dt"] != "20261130" {
		t.Fatalf("live US input %v", input)
	}
	if len(result.Bars) != 2 {
		t.Fatalf("bars %+v", result.Bars)
	}
	firstStart := time.Date(2026, 11, 30, 14, 30, 0, 0, time.UTC)
	if !result.Bars[0].TimeUTC.Equal(firstStart) || result.Bars[0].Venue != "NASD" || result.Bars[0].Open != "230.9" || result.Bars[1].Close != "231.5" || result.Bars[1].Volume != "81" {
		t.Fatalf("bars %+v", result.Bars)
	}
}

func TestNonAllowedLivePathIsRefusedBeforeATokenOrRequest(t *testing.T) {
	toks := &tokens{}
	source := &Source{Enabled: true, Live: true, Tokens: toks, HTTP: &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
		t.Fatal("request sent")
		return nil, nil
	})}}
	_, result := source.post(context.Background(), map[string]string{}, "/gbstock/order/v1/buy")
	if !errors.Is(result.Err, guard.ErrRefused) || !result.Local {
		t.Fatalf("err %v local %v", result.Err, result.Local)
	}
	if toks.reads != 0 {
		t.Fatal("a path refusal read a token")
	}
}

func TestLiveRedirectIsRefused(t *testing.T) {
	calls := 0
	source := &Source{Enabled: true, Live: true, Tokens: &tokens{}, Calendar: calendar(t), MinuteTimeField: "test_time_field", Clock: func() time.Time { return at(9, 5) },
		HTTP: &http.Client{Transport: roundTrip(func(request *http.Request) (*http.Response, error) {
			calls++
			return &http.Response{StatusCode: http.StatusTemporaryRedirect, Header: http.Header{"Location": {"https://api.nhplug.com:8443/krstock/order/v1/cashBuy"}}, Body: io.NopCloser(bytes.NewReader(nil)), Request: request}, nil
		})}}
	result := source.Fetch(context.Background(), item(sourcepool.PoolKRXRegular, "KRX"))
	if !errors.Is(result.Err, guard.ErrRefused) || calls != 1 {
		t.Fatalf("redirect err %v after %d calls", result.Err, calls)
	}
}

// stubKIS is a reference that is never read.
type stubKIS struct{ sourcepool.Source }

func (stubKIS) Name() string             { return sourcepool.SourceKIS }
func (stubKIS) Pools() []sourcepool.Pool { return sourcepool.Pools() }
func (stubKIS) Host() sourcepool.Host    { return sourcepool.HostLive }
