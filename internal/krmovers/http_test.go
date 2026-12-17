package krmovers

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/gokis/kis"
)

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(request *http.Request) (*http.Response, error) { return f(request) }

func response(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body)), Header: make(http.Header)}
}

func TestNaverHTTPClientSendsATQueryAndClassifiesStatus(t *testing.T) {
	var seen *http.Request
	client := &NaverHTTPClient{Interval: -1, HTTP: &http.Client{Transport: roundTrip(func(request *http.Request) (*http.Response, error) {
		seen = request
		return response(200, `{"stocks":[{"itemcode":"005930"}]}`), nil
	})}}
	payload, err := client.FetchDomesticStockDefault(context.Background(), NaverRequest{TradeType: "NXT", MarketType: "ALL", OrderType: "up", StartIdx: 0, PageSize: 50})
	if err != nil {
		t.Fatal(err)
	}
	if payload == nil || seen.URL.Host != "stock.naver.com" || seen.URL.EscapedPath() != "/api/domestic/market/stock/default" {
		t.Fatalf("payload=%#v request=%v", payload, seen.URL)
	}
	query := seen.URL.Query()
	for key, want := range map[string]string{"tradeType": "NXT", "marketType": "ALL", "orderType": "up", "startIdx": "0", "pageSize": "50"} {
		if query.Get(key) != want {
			t.Errorf("%s = %q, want %q (query %s)", key, query.Get(key), want, seen.URL.RawQuery)
		}
	}
}

func TestNaverHTTPClientErrorsCarryStatusNotBodyOrURL(t *testing.T) {
	client := &NaverHTTPClient{Interval: -1, HTTP: &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
		return response(404, `{"secret":"body"}`), nil
	})}}
	_, err := client.FetchDomesticStockDefault(context.Background(), NaverRequest{TradeType: "NXT", MarketType: "ALL", OrderType: "up", PageSize: 50})
	var httpErr *HTTPError
	if !errors.As(err, &httpErr) || httpErr.StatusCode != 404 || strings.Contains(err.Error(), "secret") || strings.Contains(err.Error(), "stock.naver") {
		t.Fatalf("err = %#v", err)
	}
}

func kisTestClient(t *testing.T, transport http.RoundTripper) *KISRankingClient {
	t.Helper()
	client, err := kis.NewClient(kis.Config{
		Host: kis.HostLive, AppKey: "fixture-key", AppSecret: "fixture-secret", RequestTimeout: time.Second,
		HTTPClient:    &http.Client{Transport: transport},
		TokenProvider: kis.TokenProviderFunc(func(context.Context) (string, error) { return "fixture-token", nil }),
	})
	if err != nil {
		t.Fatal(err)
	}
	return NewKISRankingClient(client)
}

func TestKISFluctuationUsesReadOnlyTransactionParamsAndSortsExactly(t *testing.T) {
	var seen *http.Request
	rows := []map[string]string{
		{"stck_shrn_iscd": "000660", "prdy_ctrt": "1.25"},
		{"stck_shrn_iscd": "005930", "prdy_ctrt": "2.5"},
	}
	client := kisTestClient(t, roundTrip(func(request *http.Request) (*http.Response, error) {
		seen = request
		body, _ := json.Marshal(map[string]any{"rt_cd": "0", "output": rows})
		return response(200, string(body)), nil
	}))
	payload, err := client.FluctuationRank(context.Background(), "NX", "up", 50)
	if err != nil {
		t.Fatal(err)
	}
	if seen.Method != http.MethodGet || seen.URL.EscapedPath() != kisFluctuationPath || seen.Header.Get("tr_id") != kisFluctuationTR {
		t.Fatalf("request = %s %s tr=%s", seen.Method, seen.URL, seen.Header.Get("tr_id"))
	}
	query := seen.URL.Query()
	if query.Get("FID_COND_MRKT_DIV_CODE") != "NX" || query.Get("FID_RANK_SORT_CLS_CODE") != "0" || query.Get("FID_COND_SCR_DIV_CODE") != "20170" {
		t.Fatalf("query = %s", seen.URL.RawQuery)
	}
	parsed := ClassifyKISPayload(payload)
	if parsed.Status != StatusOK || parsed.Rows[0].Symbol != "005930" || parsed.Rows[1].Symbol != "000660" {
		t.Fatalf("payload=%#v parsed=%+v", payload, parsed)
	}
}

func TestKISDownFiltersNonNegativeAndVolumeUsesDocumentedTransaction(t *testing.T) {
	var paths []string
	client := kisTestClient(t, roundTrip(func(request *http.Request) (*http.Response, error) {
		paths = append(paths, request.URL.EscapedPath())
		var output any
		if strings.Contains(request.URL.EscapedPath(), "fluctuation") {
			output = []map[string]string{{"stck_shrn_iscd": "000001", "prdy_ctrt": "1.0"}, {"stck_shrn_iscd": "000002", "prdy_ctrt": "-2.0"}, {"stck_shrn_iscd": "000003", "prdy_ctrt": "-3.0"}, {"stck_shrn_iscd": "000004", "prdy_ctrt": "-0.0"}}
		} else {
			output = []map[string]string{{"stck_shrn_iscd": "005930"}}
		}
		body, _ := json.Marshal(map[string]any{"rt_cd": "0", "output": output})
		return response(200, string(body)), nil
	}))
	payload, err := client.FluctuationRank(context.Background(), "NX", "down", 50)
	if err != nil {
		t.Fatal(err)
	}
	parsed := ClassifyKISPayload(payload)
	if len(parsed.Rows) != 2 || parsed.Rows[0].Symbol != "000003" || parsed.Rows[1].Symbol != "000002" {
		t.Fatalf("down rows = %+v", parsed.Rows)
	}
	if _, err := client.VolumeRank(context.Background(), "NX", 50); err != nil {
		t.Fatal(err)
	}
	if paths[0] != kisFluctuationPath || paths[1] != kisVolumePath {
		t.Fatalf("paths = %v", paths)
	}
}

func TestKISErrorsMapToTheClosedReasonVocabulary(t *testing.T) {
	cases := []struct {
		err  error
		want string
	}{
		{&kis.APIError{Status: 429}, ReasonRateLimited},
		{&kis.APIError{Status: 503}, ReasonHTTP5xx},
		{&kis.APIError{Status: 401}, ReasonAuth},
		{&kis.APIError{Status: 200, Code: "UPSTREAM_REJECTED"}, ReasonUnexpected},
		{&kis.TransportError{Category: "timeout"}, ReasonTimeout},
		{&kis.TransportError{Category: "connection"}, ReasonTransport},
		{&kis.DecodeError{}, ReasonUnexpected},
		{errors.New("token unavailable"), ReasonUnexpected},
	}
	for _, tc := range cases {
		got := ClassifyError(kisError(tc.err))
		if got != tc.want {
			t.Errorf("kisError(%#v) reason = %q, want %q", tc.err, got, tc.want)
		}
	}
}

func TestNaverBodyDecodeTimeoutPreservesTimeoutReason(t *testing.T) {
	body := io.NopCloser(errorReader{err: context.DeadlineExceeded})
	client := &NaverHTTPClient{Interval: -1, HTTP: &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: body, Header: make(http.Header)}, nil
	})}}
	_, err := client.FetchDomesticStockDefault(context.Background(), NaverRequest{TradeType: "KRX", MarketType: "ALL", OrderType: "up", PageSize: 50})
	if !errors.Is(err, ErrTimeout) || ClassifyError(err) != ReasonTimeout {
		t.Fatalf("err = %v, reason = %q", err, ClassifyError(err))
	}
}

type errorReader struct{ err error }

func (r errorReader) Read([]byte) (int, error) { return 0, r.err }

func TestKISRankingRetriesTokenExpiryAndThrottle(t *testing.T) {
	t.Run("token expiry 200", func(t *testing.T) {
		attempts, reissues := 0, 0
		client := kisTestClient(t, roundTrip(func(*http.Request) (*http.Response, error) {
			attempts++
			if attempts == 1 {
				return response(200, `{"rt_cd":"1","msg_cd":"EGW00123","output":[]}`), nil
			}
			return response(200, `{"rt_cd":"0","output":[{"stck_shrn_iscd":"005930","prdy_ctrt":"1.0"}]}`), nil
		}))
		client.Reissue = func(context.Context) error { reissues++; return nil }
		client.Sleep = func(context.Context, time.Duration) error { return nil }
		payload, err := client.FluctuationRank(context.Background(), "NX", "up", 50)
		if err != nil || attempts != 2 || reissues != 1 {
			t.Fatalf("attempts=%d reissues=%d err=%v", attempts, reissues, err)
		}
		if parsed := ClassifyKISPayload(payload); parsed.Status != StatusOK || len(parsed.Rows) != 1 {
			t.Fatalf("parsed = %+v", parsed)
		}
	})
	t.Run("token expiry on HTTP 500", func(t *testing.T) {
		attempts, reissues := 0, 0
		client := kisTestClient(t, roundTrip(func(*http.Request) (*http.Response, error) {
			attempts++
			if attempts == 1 {
				return response(500, `{"rt_cd":"1","msg_cd":"EGW00121","output":[]}`), nil
			}
			return response(200, `{"rt_cd":"0","output":[{"stck_shrn_iscd":"005930","prdy_ctrt":"1.0"}]}`), nil
		}))
		client.Reissue = func(context.Context) error { reissues++; return nil }
		client.Sleep = func(context.Context, time.Duration) error { return nil }
		if _, err := client.VolumeRank(context.Background(), "NX", 50); err != nil || attempts != 2 || reissues != 1 {
			t.Fatalf("attempts=%d reissues=%d err=%v", attempts, reissues, err)
		}
	})
	t.Run("throttle twice then success", func(t *testing.T) {
		attempts := 0
		var waits []time.Duration
		client := kisTestClient(t, roundTrip(func(*http.Request) (*http.Response, error) {
			attempts++
			if attempts <= 2 {
				return response(200, `{"rt_cd":"1","msg_cd":"EGW00201","output":[]}`), nil
			}
			return response(200, `{"rt_cd":"0","output":[{"stck_shrn_iscd":"005930","prdy_ctrt":"1.0"}]}`), nil
		}))
		client.Sleep = func(_ context.Context, delay time.Duration) error { waits = append(waits, delay); return nil }
		if _, err := client.FluctuationRank(context.Background(), "NX", "up", 50); err != nil || attempts != 3 || len(waits) != 2 {
			t.Fatalf("attempts=%d waits=%v err=%v", attempts, waits, err)
		}
		if waits[0] < 200*time.Millisecond || waits[0] > 400*time.Millisecond || waits[1] < 400*time.Millisecond || waits[1] > 800*time.Millisecond {
			t.Fatalf("waits = %v", waits)
		}
	})
	t.Run("throttle exhaustion stays bounded", func(t *testing.T) {
		attempts := 0
		client := kisTestClient(t, roundTrip(func(*http.Request) (*http.Response, error) {
			attempts++
			return response(200, `{"rt_cd":"1","msg_cd":"EGW00201","output":[]}`), nil
		}))
		client.Sleep = func(context.Context, time.Duration) error { return nil }
		_, err := client.FluctuationRank(context.Background(), "NX", "up", 50)
		if err == nil || ClassifyError(err) != ReasonUnexpected || attempts != 3 {
			t.Fatalf("attempts=%d err=%v reason=%q", attempts, err, ClassifyError(err))
		}
	})
}

func TestKISHTTP500NonRetryableEnvelopeKeepsHTTPStatus(t *testing.T) {
	for _, body := range []string{
		`{"rt_cd":"1","msg_cd":"OTHER","output":[]}`,
		`{"rt_cd":"1","output":[]}`,
	} {
		client := kisTestClient(t, roundTrip(func(*http.Request) (*http.Response, error) {
			return response(500, body), nil
		}))
		_, err := client.FluctuationRank(context.Background(), "NX", "up", 50)
		if err == nil || ClassifyError(err) != ReasonHTTP5xx {
			t.Errorf("body=%s err=%v reason=%q", body, err, ClassifyError(err))
		}
	}
}
