package cryptonotices

import (
	"context"
	"encoding/json"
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

func response(status int, contentType, body string) *http.Response {
	header := http.Header{}
	if contentType != "" {
		header.Set("Content-Type", contentType)
	}
	return &http.Response{StatusCode: status, Header: header, Body: io.NopCloser(strings.NewReader(body))}
}

func testClient(handler roundTripFunc, pacer Pacer) *Client {
	return &Client{
		HTTP: &http.Client{
			Transport: handler,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		Pacer: pacer,
	}
}

func TestUpbitClientSendsCategoryAllRefererAndRefusesRedirects(t *testing.T) {
	pacer := &fakePacer{}
	var requests []*http.Request
	client := testClient(func(req *http.Request) (*http.Response, error) {
		requests = append(requests, req)
		return response(302, "application/json", "{}"), nil
	}, pacer)
	_, err := client.FetchUpbitPage(context.Background(), 1)
	var noticeErr *Error
	if !errors.As(err, &noticeErr) || noticeErr.Kind != KindHTTP || noticeErr.Reason != "redirect_refused" {
		t.Fatalf("error %v", err)
	}
	if len(requests) != 1 {
		t.Fatalf("requests %d", len(requests))
	}
	query := requests[0].URL.Query()
	if query.Get("category") != "all" || query.Get("os") != "web" || query.Get("page") != "1" || query.Get("per_page") != "20" {
		t.Fatalf("query %v", query)
	}
	if requests[0].Header.Get("Referer") != "https://upbit.com/" {
		t.Fatalf("referer %q", requests[0].Header.Get("Referer"))
	}
	if len(pacer.waits) != 1 || pacer.waits[0] != upbitKey {
		t.Fatalf("waits %v", pacer.waits)
	}
	if len(pacer.observed) != 1 || pacer.observed[0].outcome.StatusCode != 302 {
		t.Fatalf("observed %v", pacer.observed)
	}
}

func TestUpbitClientParsesRecordedPage(t *testing.T) {
	pacer := &fakePacer{}
	client := testClient(func(req *http.Request) (*http.Response, error) {
		return response(200, "application/json; charset=utf-8", string(readFixture(t, "upbit_page.json"))), nil
	}, pacer)
	page, err := client.FetchUpbitPage(context.Background(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if page.TotalPages != 1 || len(page.Notices) != 1 || string(page.Notices[0]["id"].(json.Number)) != "88001" {
		t.Fatalf("page %+v", page)
	}
	if len(page.Fixed) != 0 {
		t.Fatalf("fixed %v", page.Fixed)
	}
	if len(pacer.observed) != 1 || pacer.observed[0].outcome.StatusCode != 200 {
		t.Fatalf("observed %v", pacer.observed)
	}
}

func TestBithumbClientRequestsFeedHostAndParsesTickers(t *testing.T) {
	pacer := &fakePacer{}
	var urls []string
	client := testClient(func(req *http.Request) (*http.Response, error) {
		urls = append(urls, req.URL.String())
		switch req.URL.Host + req.URL.Path {
		case "api.bithumb.com/v1/market/all":
			return response(200, "application/json", `[{"market":"KRW-STABLE"}]`), nil
		case "feed-api.bithumb.com/v1/notices":
			if req.URL.Query().Get("count") != "20" {
				t.Errorf("count query %q", req.URL.RawQuery)
			}
			return response(200, "application/json", string(readFixture(t, "bithumb_notices.json"))), nil
		default:
			t.Fatalf("unexpected URL %s", req.URL.String())
			return nil, errors.New("unexpected")
		}
	}, pacer)
	notices, tickers, err := client.FetchBithumb(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(notices) != 1 || !tickers["STABLE"] {
		t.Fatalf("notices %d tickers %v", len(notices), tickers)
	}
	if len(urls) != 2 || !strings.HasPrefix(urls[0], "https://api.bithumb.com/v1/market/all") ||
		!strings.HasPrefix(urls[1], "https://feed-api.bithumb.com/v1/notices") {
		t.Fatalf("urls %v", urls)
	}
	if len(pacer.waits) != 2 || pacer.waits[0] != bithumbMarketsKey || pacer.waits[1] != bithumbNoticesKey {
		t.Fatalf("waits %v", pacer.waits)
	}
}

func TestRequestRefusesNonAllowlistedHostBadContentTypeAndInvalidJSON(t *testing.T) {
	pacer := &fakePacer{}
	client := testClient(func(req *http.Request) (*http.Response, error) {
		return response(200, "application/json", "{}"), nil
	}, pacer)
	_, err := client.requestJSON(context.Background(), "https://example.com/notices", "api.bithumb.com", nil, nil, upbitKey)
	var noticeErr *Error
	if !errors.As(err, &noticeErr) || noticeErr.Kind != KindContract || noticeErr.Reason != "host_allowlist" {
		t.Fatalf("host error %v", err)
	}
	if len(pacer.waits) != 0 {
		t.Fatal("host refusal touched the budget")
	}

	htmlClient := testClient(func(req *http.Request) (*http.Response, error) {
		return response(200, "text/html", "{}"), nil
	}, pacer)
	_, err = htmlClient.requestJSON(context.Background(), bithumbNoticesURL, "feed-api.bithumb.com", nil, nil, bithumbNoticesKey)
	if !errors.As(err, &noticeErr) || noticeErr.Kind != KindContract || noticeErr.Reason != "not_json" {
		t.Fatalf("content type error %v", err)
	}

	badJSON := testClient(func(req *http.Request) (*http.Response, error) {
		return response(200, "application/json", "{"), nil
	}, pacer)
	_, err = badJSON.requestJSON(context.Background(), bithumbNoticesURL, "feed-api.bithumb.com", nil, nil, bithumbNoticesKey)
	if !errors.As(err, &noticeErr) || noticeErr.Kind != KindContract || noticeErr.Reason != "invalid_json" {
		t.Fatalf("json error %v", err)
	}
}

func TestUpbitPageShapeValidation(t *testing.T) {
	cases := []string{
		`{"data":{"total_pages":true,"notices":[]}}`,
		`{"data":{"total_pages":1.0,"notices":[]}}`,
		`{"data":{"total_pages":1,"notices":{},"fixed_notices":[]}}`,
		`{"data":{"total_pages":1,"notices":[],"fixed_notices":{}}}`,
		`[]`,
	}
	for _, body := range cases {
		client := testClient(func(req *http.Request) (*http.Response, error) {
			return response(200, "application/json", body), nil
		}, &fakePacer{})
		_, err := client.FetchUpbitPage(context.Background(), 1)
		var noticeErr *Error
		if !errors.As(err, &noticeErr) || noticeErr.Kind != KindContract || noticeErr.Reason != "bad_response" {
			t.Errorf("%s: error %v", body, err)
		}
	}
}

func TestProviderHTTPStatusesMapToClosedReasons(t *testing.T) {
	for status, reason := range map[int]string{429: "quota", 503: "http_5xx", 404: "http_4xx"} {
		client := testClient(func(req *http.Request) (*http.Response, error) {
			return response(status, "application/json", "{}"), nil
		}, &fakePacer{})
		_, err := client.requestJSON(context.Background(), bithumbNoticesURL, "feed-api.bithumb.com", nil, nil, bithumbNoticesKey)
		var noticeErr *Error
		if !errors.As(err, &noticeErr) || noticeErr.Kind != KindHTTP || noticeErr.Reason != reason {
			t.Errorf("status %d: %v", status, err)
		}
	}
}

func TestTransportFailureIsSanitizedAndReported(t *testing.T) {
	pacer := &fakePacer{}
	client := testClient(func(req *http.Request) (*http.Response, error) {
		return nil, errors.New("dial tcp secret-host: connection refused")
	}, pacer)
	_, err := client.requestJSON(context.Background(), bithumbNoticesURL, "feed-api.bithumb.com", nil, nil, bithumbNoticesKey)
	var noticeErr *Error
	if !errors.As(err, &noticeErr) || noticeErr.Kind != KindTransport || strings.Contains(noticeErr.Message, "secret-host") {
		t.Fatalf("error %v", err)
	}
	if len(pacer.observed) != 1 || pacer.observed[0].outcome.Err == nil {
		t.Fatalf("observed %v", pacer.observed)
	}
}

func TestNewLimiterConfiguresProviderPHostBudgets(t *testing.T) {
	limiter, err := NewLimiter()
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []ratebudget.Key{upbitKey, bithumbMarketsKey, bithumbNoticesKey} {
		remaining, err := limiter.Remaining(key)
		if err != nil || remaining.Rate != 0.5 || remaining.Tokens < 1 {
			t.Errorf("%v: remaining %+v, err %v", key, remaining, err)
		}
		if err := limiter.Acquire(key); err != nil {
			t.Errorf("%v: acquire %v", key, err)
		}
		var refusal *ratebudget.Refusal
		if err := limiter.Acquire(key); !errors.As(err, &refusal) || refusal.RetryAfter < time.Second {
			t.Errorf("%v: second acquire %v", key, err)
		}
	}
}
