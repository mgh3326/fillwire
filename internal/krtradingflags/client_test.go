package krtradingflags

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/ratebudget"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

type pacerObservation struct {
	key     ratebudget.Key
	outcome ratebudget.Outcome
}

type fakePacer struct {
	waits    []ratebudget.Key
	observed []pacerObservation
	waitErr  error
}

func (p *fakePacer) Wait(_ context.Context, key ratebudget.Key) error {
	p.waits = append(p.waits, key)
	return p.waitErr
}

func (p *fakePacer) Observe(key ratebudget.Key, outcome ratebudget.Outcome) {
	p.observed = append(p.observed, pacerObservation{key: key, outcome: outcome})
}

func httpResponse(status int, contentType, body string) *http.Response {
	header := http.Header{}
	if contentType != "" {
		header.Set("Content-Type", contentType)
	}
	return &http.Response{StatusCode: status, Header: header, Body: io.NopCloser(strings.NewReader(body))}
}

func testHTTPClient(handler roundTripFunc, pacer Pacer) *HTTPClient {
	return &HTTPClient{
		HTTP: &http.Client{
			Transport: handler,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		Pacer: pacer,
	}
}

func reasonOf(t *testing.T, err error) string {
	t.Helper()
	var flagErr *Error
	if !errors.As(err, &flagErr) {
		t.Fatalf("error %v is not a *Error", err)
	}
	return flagErr.Reason
}

func TestKISMasterClientRefusesZipOutsideAllowlist(t *testing.T) {
	called := false
	client := testHTTPClient(func(*http.Request) (*http.Response, error) {
		called = true
		return httpResponse(200, "", ""), nil
	}, nil)
	_, err := client.KISMasterZip(context.Background(), "nxt_kospi_code.mst.zip")
	if reasonOf(t, err) != "host_allowlist" || called {
		t.Fatalf("err=%v called=%v", err, called)
	}
}

func TestKISMasterClientRequestsMasterHostAndReturnsBody(t *testing.T) {
	var request *http.Request
	client := testHTTPClient(func(req *http.Request) (*http.Response, error) {
		request = req
		return httpResponse(200, "application/zip", "ZIPDATA"), nil
	}, nil)
	body, err := client.KISMasterZip(context.Background(), KOSPIZipName)
	if err != nil || string(body) != "ZIPDATA" {
		t.Fatalf("body=%q err=%v", body, err)
	}
	if request.URL.String() != "https://new.real.download.dws.co.kr/common/master/kospi_code.mst.zip" {
		t.Fatalf("url %s", request.URL)
	}
}

func TestKISMasterClientRefusesRedirectsAndHTTPErrors(t *testing.T) {
	cases := []struct {
		status int
		reason string
	}{
		{302, "redirect_refused"},
		{404, "http_4xx"},
		{503, "http_5xx"},
		{429, "quota"},
	}
	for _, tc := range cases {
		client := testHTTPClient(func(req *http.Request) (*http.Response, error) {
			return httpResponse(tc.status, "", ""), nil
		}, nil)
		_, err := client.KISMasterZip(context.Background(), KOSDAQZipName)
		if got := reasonOf(t, err); got != tc.reason {
			t.Errorf("status %d: reason %s, want %s", tc.status, got, tc.reason)
		}
	}
}

func TestNaverStatusClientSendsQueryHeadersAndPacer(t *testing.T) {
	pacer := &fakePacer{}
	var request *http.Request
	client := testHTTPClient(func(req *http.Request) (*http.Response, error) {
		request = req
		return httpResponse(200, "application/json; charset=utf-8", `[]`), nil
	}, pacer)
	body, err := client.NaverStatus(context.Background(), 500)
	if err != nil || string(body) != `[]` {
		t.Fatalf("body=%q err=%v", body, err)
	}
	if request.URL.Host != NaverStatusHost || request.URL.Path != "/api/domestic/market/stock/default" {
		t.Fatalf("url %s", request.URL)
	}
	query := request.URL.Query()
	if query.Get("tradeType") != "KRX" || query.Get("marketType") != "ALL" ||
		query.Get("orderType") != "statusTag" || query.Get("pageSize") != "500" {
		t.Fatalf("query %v", query)
	}
	if request.Header.Get("Accept") != "application/json" {
		t.Fatalf("accept %q", request.Header.Get("Accept"))
	}
	if len(pacer.waits) != 1 || pacer.waits[0] != naverStatusKey {
		t.Fatalf("waits %v", pacer.waits)
	}
	if len(pacer.observed) != 1 || pacer.observed[0].outcome.StatusCode != 200 {
		t.Fatalf("observed %v", pacer.observed)
	}
}

func TestNaverStatusClientRefusesRedirectsAndHTTPErrors(t *testing.T) {
	cases := []struct {
		status int
		reason string
	}{
		{301, "redirect_refused"},
		{400, "http_4xx"},
		{502, "http_5xx"},
		{429, "quota"},
	}
	for _, tc := range cases {
		pacer := &fakePacer{}
		client := testHTTPClient(func(req *http.Request) (*http.Response, error) {
			return httpResponse(tc.status, "", ""), nil
		}, pacer)
		_, err := client.NaverStatus(context.Background(), 500)
		if got := reasonOf(t, err); got != tc.reason {
			t.Errorf("status %d: reason %s, want %s", tc.status, got, tc.reason)
		}
		if len(pacer.observed) != 1 || pacer.observed[0].outcome.StatusCode != tc.status {
			t.Errorf("status %d: observed %v", tc.status, pacer.observed)
		}
	}
}

func TestNaverStatusClientRateLimitedWhenPacerRefuses(t *testing.T) {
	pacer := &fakePacer{waitErr: &ratebudget.Refusal{Code: ratebudget.CodeRateLimited, RetryAfter: time.Minute}}
	called := false
	client := testHTTPClient(func(req *http.Request) (*http.Response, error) {
		called = true
		return httpResponse(200, "", "[]"), nil
	}, pacer)
	_, err := client.NaverStatus(context.Background(), 500)
	if reasonOf(t, err) != "rate_limited" || called {
		t.Fatalf("err=%v called=%v", err, called)
	}
}

func TestNaverStatusClientTimeoutAndTransportErrors(t *testing.T) {
	timeoutClient := testHTTPClient(func(req *http.Request) (*http.Response, error) {
		return nil, context.DeadlineExceeded
	}, &fakePacer{})
	if _, err := timeoutClient.NaverStatus(context.Background(), 500); reasonOf(t, err) != "timeout" {
		t.Fatalf("timeout error %v", err)
	}
	transportClient := testHTTPClient(func(req *http.Request) (*http.Response, error) {
		return nil, errors.New("boom")
	}, &fakePacer{})
	if _, err := transportClient.NaverStatus(context.Background(), 500); reasonOf(t, err) != "transport" {
		t.Fatalf("transport error %v", err)
	}
}

func TestNaverStatusClientPageSizeOutOfRange(t *testing.T) {
	called := false
	client := testHTTPClient(func(req *http.Request) (*http.Response, error) {
		called = true
		return httpResponse(200, "", "[]"), nil
	}, &fakePacer{})
	for _, pageSize := range []int{0, -1, MaxNaverPageSize + 1} {
		if _, err := client.NaverStatus(context.Background(), pageSize); reasonOf(t, err) != "bad_request" {
			t.Fatalf("page size %d accepted", pageSize)
		}
	}
	if called {
		t.Fatal("request made for invalid page size")
	}
}

func TestNewHTTPClientBuildsNaverLimiter(t *testing.T) {
	client, err := NewHTTPClient()
	if err != nil {
		t.Fatal(err)
	}
	if client.HTTP == nil || client.Pacer == nil {
		t.Fatalf("client %+v", client)
	}
}
