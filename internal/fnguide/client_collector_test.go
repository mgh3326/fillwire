package fnguide

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return fn(request)
}

func response(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body)), Header: make(http.Header)}
}

func TestBuildURLIsExactAllowlistedShape(t *testing.T) {
	raw, err := BuildURL("Consensus", "005930")
	if err != nil {
		t.Fatal(err)
	}
	if raw != "https://wcomp.fnguide.com/CompanyInfo/Consensus?cmp_cd=005930" {
		t.Fatalf("url %q", raw)
	}
	for _, pair := range [][2]string{{"Consensus", "05930"}, {"Unknown", "005930"}} {
		if _, err := BuildURL(pair[0], pair[1]); err == nil {
			t.Fatalf("accepted %v", pair)
		}
	}
}

func TestClientSendsAllowlistedRequestAndRefusesRedirect(t *testing.T) {
	var calls atomic.Int32
	client := NewClient()
	client.MinInterval = 0
	client.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
		calls.Add(1)
		if request.URL.Scheme != "https" || request.URL.Host != AllowedHost || request.URL.Path != "/CompanyInfo/Consensus" || request.URL.Query().Get("cmp_cd") != "005930" {
			t.Errorf("request URL %s", request.URL)
		}
		if request.Header.Get("User-Agent") != UserAgent {
			t.Errorf("user agent %q", request.Header.Get("User-Agent"))
		}
		return response(http.StatusFound, ""), nil
	})
	_, err := client.FetchPage(context.Background(), "Consensus", "005930")
	var fetchErr *FetchError
	if !errors.As(err, &fetchErr) || fetchErr.Kind != "redirect_refused" || fetchErr.Status != http.StatusFound {
		t.Fatalf("err %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("redirect retried or followed, calls=%d", calls.Load())
	}
}

func TestClientRetriesOnlyClosedTransientKinds(t *testing.T) {
	var calls atomic.Int32
	client := NewClient()
	client.MinInterval = 0
	client.Sleep = func(context.Context, time.Duration) error { return nil }
	client.Transport = roundTripFunc(func(*http.Request) (*http.Response, error) {
		call := calls.Add(1)
		if call < 3 {
			return response(http.StatusBadGateway, ""), nil
		}
		return response(http.StatusOK, "<html></html>"), nil
	})
	result, err := client.FetchPage(context.Background(), "Consensus", "005930")
	if err != nil {
		t.Fatal(err)
	}
	if result.Text != "<html></html>" || result.URL == "" || result.FetchedAt.IsZero() {
		t.Fatalf("result %#v", result)
	}
	if calls.Load() != 3 {
		t.Fatalf("calls=%d", calls.Load())
	}

	calls.Store(0)
	client.Transport = roundTripFunc(func(*http.Request) (*http.Response, error) {
		calls.Add(1)
		return response(http.StatusNotFound, ""), nil
	})
	_, err = client.FetchPage(context.Background(), "Consensus", "005930")
	var fetchErr *FetchError
	if !errors.As(err, &fetchErr) || fetchErr.Kind != "http_4xx" || calls.Load() != 1 {
		t.Fatalf("4xx err=%v calls=%d", err, calls.Load())
	}
}

func TestClientBoundsResponseAndClassifiesTransport(t *testing.T) {
	client := NewClient()
	client.MinInterval = 0
	client.Transport = roundTripFunc(func(*http.Request) (*http.Response, error) {
		return response(http.StatusOK, strings.Repeat("x", MaxResponseBytes+1)), nil
	})
	_, err := client.FetchPage(context.Background(), "Consensus", "005930")
	var fetchErr *FetchError
	if !errors.As(err, &fetchErr) || fetchErr.Kind != "too_large" {
		t.Fatalf("too large err=%v", err)
	}

	client.Transport = roundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, errors.New("dial failed")
	})
	_, err = client.FetchPage(context.Background(), "Consensus", "005930")
	if !errors.As(err, &fetchErr) || fetchErr.Kind != "transport" {
		t.Fatalf("transport err=%v", err)
	}
}

type fakeFetcher struct {
	body      string
	err       error
	calls     atomic.Int32
	sinkGates chan struct{}
}

func (f *fakeFetcher) FetchPage(_ context.Context, page, symbol string) (FetchResult, error) {
	f.calls.Add(1)
	if f.sinkGates != nil {
		<-f.sinkGates
	}
	if f.err != nil {
		return FetchResult{}, f.err
	}
	url, _ := BuildURL(page, symbol)
	return FetchResult{URL: url, Text: f.body, FetchedAt: testFetched}, nil
}

func TestCollectPagesParsesSinksAndValidatesPages(t *testing.T) {
	body := loadFixture(t, "005930_consensus.html")
	fetcher := &fakeFetcher{body: body}
	var written []string
	result, err := CollectPages(context.Background(), fetcher, []string{"724900"}, []string{"Consensus", "Consensus"}, testObserved, func(_ context.Context, parsed ParsedPage) error {
		written = append(written, parsed.Page+":"+parsed.Symbol)
		return nil
	}, time.Second, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Summaries) != 1 || len(written) != 1 || result.Aborted != "" || len(result.Failures) != 0 {
		t.Fatalf("result=%#v written=%v", result, written)
	}
	summary := result.Summaries[0]
	if summary.Status != "parsed" || summary.EstimateFacts != 15 || summary.ReportRows != 1 {
		t.Fatalf("summary %#v", summary)
	}
	if _, err := ValidatePages([]string{"Bad"}); err == nil {
		t.Fatal("accepted unsupported page")
	}
	if _, err := ValidatePages(nil); err == nil {
		t.Fatal("accepted empty pages")
	}
}

func TestCollectPagesReportsClosedFailures(t *testing.T) {
	fetcher := &fakeFetcher{err: &FetchError{Kind: "http_4xx", Status: 404}}
	result, err := CollectPages(context.Background(), fetcher, []string{"724900"}, []string{"Consensus"}, testObserved, nil, time.Second, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Failures) != 1 || result.Failures[0].Kind != "http_4xx" || result.Failures[0].HTTPStatus != 404 {
		t.Fatalf("failures %#v", result.Failures)
	}

	fetcher.err = nil
	fetcher.body = loadFixture(t, "005930_consensus.html")
	result, err = CollectPages(context.Background(), fetcher, []string{"724901"}, []string{"Consensus"}, testObserved, nil, time.Second, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Failures) != 1 || result.Failures[0].Kind != "code_mismatch" {
		t.Fatalf("rejection %#v", result.Failures)
	}
}

func TestCollectPagesAbortsAfterConsecutiveNetworkFailures(t *testing.T) {
	fetcher := &fakeFetcher{err: &FetchError{Kind: "transport"}}
	result, err := CollectPages(context.Background(), fetcher, []string{"724900", "724901", "724902"}, []string{"Consensus", "Invest"}, testObserved, nil, time.Second, 2)
	if err != nil {
		t.Fatal(err)
	}
	if result.Aborted != "consecutive_network_failures" || len(result.Failures) < MaxConsecutiveNetworkFailures {
		t.Fatalf("result aborted=%q failures=%d", result.Aborted, len(result.Failures))
	}
}

func TestCollectPagesAbortsWhenSinkAborts(t *testing.T) {
	body := loadFixture(t, "005930_consensus.html")
	fetcher := &fakeFetcher{body: body}
	result, err := CollectPages(context.Background(), fetcher, []string{"724900"}, []string{"Consensus"}, testObserved, func(context.Context, ParsedPage) error {
		return &SinkAborted{Reason: "consecutive_write_failures"}
	}, time.Second, 1)
	if err != nil {
		t.Fatal(err)
	}
	if result.Aborted != "consecutive_write_failures" {
		t.Fatalf("aborted=%q", result.Aborted)
	}
}

func TestCollectPagesClassifiesUnexpectedAndPageTimeoutAsClosedFailures(t *testing.T) {
	fetcher := &fakeFetcher{err: errors.New("boom with a body")}
	result, err := CollectPages(context.Background(), fetcher, []string{"724900"}, []string{"Consensus"}, testObserved, nil, time.Second, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Failures) != 1 || result.Failures[0].Kind != "unexpected" || strings.Contains(result.Failures[0].Kind, "boom") {
		t.Fatalf("unexpected failure %#v", result.Failures)
	}

	hanging := roundTripFunc(func(request *http.Request) (*http.Response, error) {
		select {
		case <-request.Context().Done():
			return nil, request.Context().Err()
		case <-time.After(time.Second):
			return response(http.StatusOK, ""), nil
		}
	})
	client := NewClient()
	client.MinInterval = 0
	client.Transport = hanging
	result, err = CollectPages(context.Background(), client, []string{"724900"}, []string{"Consensus"}, testObserved, nil, 20*time.Millisecond, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Failures) != 1 || result.Failures[0].Kind != "timeout" {
		t.Fatalf("timeout failure %#v", result.Failures)
	}
}

func TestTransportAndTimeoutFailuresShareOutageStreak(t *testing.T) {
	kinds := []string{"transport", "timeout", "transport", "timeout", "timeout"}
	var index atomic.Int32
	fetcher := fetcherFunc(func(context.Context, string, string) (FetchResult, error) {
		kind := kinds[int(index.Add(1))-1]
		return FetchResult{}, &FetchError{Kind: kind}
	})
	symbols := []string{"000001", "000002", "000003", "000004", "000005", "000006"}
	result, err := CollectPages(context.Background(), fetcher, symbols, []string{"Consensus"}, testObserved, nil, time.Second, 1)
	if err != nil {
		t.Fatal(err)
	}
	if result.Aborted != "consecutive_network_failures" || len(result.Failures) != MaxConsecutiveNetworkFailures {
		t.Fatalf("result %#v", result)
	}
	for position, failure := range result.Failures {
		if failure.Kind != kinds[position] {
			t.Fatalf("failure order %#v", result.Failures)
		}
	}
}

func TestClientPacesRequestStarts(t *testing.T) {
	client := NewClient()
	client.MinInterval = time.Second
	var sleeps []time.Duration
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	client.Now = func() time.Time { return now }
	client.Sleep = func(_ context.Context, delay time.Duration) error {
		sleeps = append(sleeps, delay)
		now = now.Add(delay)
		return nil
	}
	client.Transport = roundTripFunc(func(*http.Request) (*http.Response, error) {
		return response(http.StatusOK, "<html></html>"), nil
	})
	for _, page := range []string{"Consensus", "Invest", "Finance"} {
		if _, err := client.FetchPage(context.Background(), page, "724900"); err != nil {
			t.Fatal(err)
		}
	}
	if len(sleeps) != 2 || sleeps[0] != time.Second || sleeps[1] != time.Second {
		t.Fatalf("sleeps %v", sleeps)
	}
}

type fetcherFunc func(context.Context, string, string) (FetchResult, error)

func (fn fetcherFunc) FetchPage(ctx context.Context, page, symbol string) (FetchResult, error) {
	return fn(ctx, page, symbol)
}

func TestCollectPagesReturnsPromptlyWhenCallerContextIsCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan struct{})
	fetcher := fetcherFunc(func(fetchCtx context.Context, _ string, _ string) (FetchResult, error) {
		close(started)
		<-fetchCtx.Done()
		return FetchResult{}, fetchCtx.Err()
	})
	done := make(chan error, 1)
	go func() {
		_, err := CollectPages(ctx, fetcher, []string{"724900"}, []string{"Consensus"}, testObserved, nil, time.Second, 1)
		done <- err
	}()
	<-started
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err=%v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("collection did not stop after caller cancellation")
	}
}
