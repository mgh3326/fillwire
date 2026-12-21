package kisread

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/iotest"
	"time"

	"github.com/mgh3326/fillwire/internal/gokis/kis"
)

func TestKSDUsesLiveGETWithExactQueries(t *testing.T) {
	catalog := []struct {
		kind, suffix string
		tr           int
		extra        url.Values
	}{
		{"dividend", "dividend", 102, url.Values{"GB1": {"0"}, "HIGH_GB": {""}}},
		{"paidin_capin", "paidin-capin", 100, url.Values{"GB1": {"1"}}},
		{"bonus_issue", "bonus-issue", 101, nil},
		{"purreq", "purreq", 103, nil},
		{"merger_split", "merger-split", 104, nil},
		{"rev_split", "rev-split", 105, url.Values{"MARKET_GB": {"0"}}},
		{"cap_dcrs", "cap-dcrs", 106, nil},
		{"list_info", "list-info", 107, nil},
		{"pub_offer", "pub-offer", 108, nil},
		{"forfeit", "forfeit", 109, nil},
		{"mand_deposit", "mand-deposit", 110, nil},
		{"sharehld_meet", "sharehld-meet", 111, nil},
	}
	for _, item := range catalog {
		t.Run(item.kind, func(t *testing.T) {
			want := url.Values{"CTS": {""}, "F_DT": {"20261101"}, "T_DT": {"20261108"}, "SHT_CD": {""}}
			for k, v := range item.extra {
				want[k] = v
			}
			calls := 0
			client := Client{AppKey: "test-key", AppSecret: "test-secret", Token: func() string { return "test-token" }}
			client.HTTP = &http.Client{Transport: ksdRoundTripper(func(r *http.Request) (*http.Response, error) {
				calls++
				if r.Method != http.MethodGet || r.URL.Scheme+"://"+r.URL.Host != kis.HostLive ||
					r.URL.Path != "/uapi/domestic-stock/v1/ksdinfo/"+item.suffix || !reflect.DeepEqual(r.URL.Query(), want) ||
					r.Header.Get("tr_id") != fmt.Sprintf("HHKDB669%03dC0", item.tr) || r.Header.Get("tr_cont") != "" ||
					r.Header.Get("authorization") != "Bearer test-token" {
					t.Fatalf("unexpected %s request for %s", r.Method, item.kind)
				}
				return &http.Response{StatusCode: 200, Header: http.Header{"Tr_cont": {"M"}},
					Body: io.NopCloser(strings.NewReader(`{"rt_cd":"0","output1":[{"precise":9007199254740993}]}`))}, nil
			})}
			rows, err := client.KSD(context.Background(), item.kind, "20261101", "20261108")
			if err != nil || calls != 1 || len(rows) != 1 || rows[0]["precise"] != json.Number("9007199254740993") {
				t.Fatalf("calls=%d rows=%v err=%v", calls, rows, err)
			}
		})
	}
}

func TestKSDMockRefusesBeforeTokenOrTransport(t *testing.T) {
	client := Client{Mock: true,
		Token: func() string { t.Fatal("read a mock token"); return "" },
		HTTP: &http.Client{Transport: ksdRoundTripper(func(*http.Request) (*http.Response, error) {
			t.Fatal("sent a mock request")
			return nil, nil
		})},
	}
	for kind := range ksdEndpoints {
		if _, err := client.KSD(context.Background(), kind, "20261101", "20261108"); err == nil {
			t.Fatalf("accepted mock kind %s", kind)
		}
	}
}

func TestKSDLivePacingSpacesEveryCall(t *testing.T) {
	clock := newKSDFakeClock()
	var starts []time.Time
	client := ksdTestClient(clock, ksdRoundTripper(func(*http.Request) (*http.Response, error) {
		starts = append(starts, clock.Now())
		return ksdJSONResponse(`{"rt_cd":"0","output1":[]}`), nil
	}))
	for range 3 {
		if _, err := client.KSD(context.Background(), "dividend", "20261101", "20261108"); err != nil {
			t.Fatal(err)
		}
	}
	if len(starts) != 3 {
		t.Fatalf("calls=%d", len(starts))
	}
	for i := 1; i < len(starts); i++ {
		if gap := starts[i].Sub(starts[i-1]); gap != time.Second {
			t.Fatalf("call %d started after %s, want 1s", i+1, gap)
		}
	}
	if !slices.Equal(clock.Waits(), []time.Duration{time.Second, time.Second}) {
		t.Fatalf("waits=%v", clock.Waits())
	}
}

func TestKSDRetriesRateLimitAndTransportFailureWithinBound(t *testing.T) {
	for _, tc := range []struct {
		name           string
		failures       int
		transportError bool
		rateStatus     int
		wantCalls      int
		wantErr        bool
	}{
		{"HTTP 500 EGW00201 then success", 2, false, http.StatusInternalServerError, 3, false},
		{"transport failure then success", 1, true, 0, 2, false},
		{"persistent HTTP 200 EGW00201 stops at bound", 3, false, http.StatusOK, 3, true},
		{"HTTP 429 then success", 1, false, http.StatusTooManyRequests, 2, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := newKSDFakeClock()
			calls := 0
			var starts []time.Time
			client := ksdTestClient(clock, ksdRoundTripper(func(*http.Request) (*http.Response, error) {
				calls++
				starts = append(starts, clock.Now())
				clock.Advance(900 * time.Millisecond)
				if calls <= tc.failures {
					if tc.transportError {
						return nil, errors.New("slow network")
					}
					return ksdJSONResponseStatus(tc.rateStatus, `{"rt_cd":"1","msg_cd":"EGW00201","msg1":"throttled"}`), nil
				}
				return ksdJSONResponse(`{"rt_cd":"0","output1":[]}`), nil
			}))
			_, err := client.KSD(context.Background(), "dividend", "20261101", "20261108")
			if calls != tc.wantCalls || (err != nil) != tc.wantErr {
				t.Fatalf("calls=%d err=%v", calls, err)
			}
			requireKSDRetryWaits(t, clock, starts)
		})
	}
}

func TestKSDLivePacingHonorsCancellation(t *testing.T) {
	clock := newKSDFakeClock()
	calls := 0
	client := ksdTestClient(clock, ksdRoundTripper(func(*http.Request) (*http.Response, error) {
		calls++
		return ksdJSONResponse(`{"rt_cd":"0","output1":[]}`), nil
	}))
	client.ksdNext = clock.Now().Add(time.Hour)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := client.KSD(ctx, "dividend", "20261101", "20261108"); !errors.Is(err, context.Canceled) || calls != 0 {
		t.Fatalf("calls=%d err=%v", calls, err)
	}
}

func TestKSDRetryBackoffHonorsCancellation(t *testing.T) {
	clock := newKSDFakeClock()
	calls := 0
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	client := ksdTestClient(clock, ksdRoundTripper(func(*http.Request) (*http.Response, error) {
		calls++
		return ksdJSONResponse(`{"rt_cd":"1","msg_cd":"EGW00201","msg1":"throttled"}`), nil
	}))
	client.sleep = func(ctx context.Context, d time.Duration) error {
		cancel()
		return clock.Sleep(ctx, d)
	}
	if _, err := client.KSD(ctx, "dividend", "20261101", "20261108"); !errors.Is(err, context.Canceled) || calls != 1 {
		t.Fatalf("calls=%d err=%v", calls, err)
	}
}

func TestKSDRetriesSlowResponseBodyWithinDeadline(t *testing.T) {
	clock := newKSDFakeClock()
	calls := 0
	client := ksdTestClient(clock, ksdRoundTripper(func(r *http.Request) (*http.Response, error) {
		calls++
		return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: ksdBlockingBody{ctx: r.Context()}}, nil
	}))
	client.HTTP.Timeout = 20 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err := client.KSD(ctx, "dividend", "20261101", "20261108")
	if err == nil || calls != 3 {
		t.Fatalf("calls=%d err=%v", calls, err)
	}
}

// A response body that cannot be read must not strip the retry from a status
// that may be throttling: KIS reports EGW00201 with HTTP 500 as well as 429.
func TestKSDRetriesNon200WithUnreadableBodyWithinBound(t *testing.T) {
	bodies := []struct {
		name string
		body func(context.Context) io.ReadCloser
	}{
		{"slow", func(ctx context.Context) io.ReadCloser { return ksdBlockingBody{ctx: ctx} }},
		{"truncated", func(context.Context) io.ReadCloser {
			return io.NopCloser(io.MultiReader(strings.NewReader(`{"rt_cd":`), iotest.ErrReader(io.ErrUnexpectedEOF)))
		}},
		{"reset", func(context.Context) io.ReadCloser { return io.NopCloser(iotest.ErrReader(syscall.ECONNRESET)) }},
	}
	for _, status := range []int{http.StatusTooManyRequests, http.StatusInternalServerError} {
		want := errReadResponseUnreadable
		if status == http.StatusTooManyRequests {
			want = errReadRateLimited
		}
		for _, broken := range bodies {
			for _, tc := range []struct {
				name                string
				failures, wantCalls int
				wantErr             error
			}{
				{"then success", 1, 2, nil},
				{"persistent", 3, 3, want},
			} {
				t.Run(fmt.Sprintf("%d %s %s", status, broken.name, tc.name), func(t *testing.T) {
					clock := newKSDFakeClock()
					var starts []time.Time
					client := ksdTestClient(clock, ksdRoundTripper(func(r *http.Request) (*http.Response, error) {
						starts = append(starts, clock.Now())
						clock.Advance(900 * time.Millisecond)
						if len(starts) <= tc.failures {
							return &http.Response{StatusCode: status, Header: make(http.Header), Body: broken.body(r.Context())}, nil
						}
						return ksdJSONResponse(`{"rt_cd":"0","output1":[]}`), nil
					}))
					client.HTTP.Timeout = 20 * time.Millisecond
					_, err := client.KSD(context.Background(), "dividend", "20261101", "20261108")
					if len(starts) != tc.wantCalls || !errors.Is(err, tc.wantErr) {
						t.Fatalf("calls=%d err=%v, want calls=%d err=%v", len(starts), err, tc.wantCalls, tc.wantErr)
					}
					requireKSDRetryWaits(t, clock, starts)
				})
			}
		}
	}
}

func TestKSDDoesNotRetryReadableNon200WithoutThrottleCode(t *testing.T) {
	calls := 0
	client := ksdTestClient(newKSDFakeClock(), ksdRoundTripper(func(*http.Request) (*http.Response, error) {
		calls++
		return ksdJSONResponseStatus(http.StatusInternalServerError, `{"rt_cd":"1","msg_cd":"EGW00123"}`), nil
	}))
	if _, err := client.KSD(context.Background(), "dividend", "20261101", "20261108"); err == nil || calls != 1 {
		t.Fatalf("calls=%d err=%v", calls, err)
	}
}

func TestNewLiveCachedClientUsesFiveSecondRequestDeadline(t *testing.T) {
	client := NewLiveCachedClient("key", "secret", &CachedToken{})
	if client.HTTP == nil {
		t.Fatal("live KSD client has no HTTP client")
	}
	client.cachedToken = nil
	client.Token = func() string { return "test-token" }
	var ttl time.Duration
	client.HTTP.Transport = ksdRoundTripper(func(r *http.Request) (*http.Response, error) {
		deadline, ok := r.Context().Deadline()
		if !ok {
			t.Fatal("KSD request has no deadline")
		}
		ttl = time.Until(deadline)
		return ksdJSONResponse(`{"rt_cd":"0","output1":[]}`), nil
	})
	if _, err := client.KSD(context.Background(), "dividend", "20261101", "20261108"); err != nil {
		t.Fatal(err)
	}
	if ttl <= 4*time.Second || ttl > 5*time.Second {
		t.Fatalf("request deadline TTL=%s, want about 5s", ttl)
	}
}

func requireKSDRetryWaits(t *testing.T, clock *ksdFakeClock, starts []time.Time) {
	t.Helper()
	waits := clock.Waits()
	if len(waits) != len(starts)-1 {
		t.Fatalf("waits=%v starts=%v", waits, starts)
	}
	for attempt, backoff := range waits {
		window := ksdRetryBackoff[attempt]
		if backoff < window[0] || backoff > window[1] {
			t.Fatalf("backoff %d=%s outside [%s,%s]", attempt+1, backoff, window[0], window[1])
		}
		gap := starts[attempt+1].Sub(starts[attempt])
		wantMin := 900*time.Millisecond + window[0]
		wantMax := 900*time.Millisecond + window[1]
		if gap < wantMin || gap > wantMax {
			t.Fatalf("retry %d gap=%s outside [%s,%s]", attempt+1, gap, wantMin, wantMax)
		}
	}
}

func ksdTestClient(clock *ksdFakeClock, transport http.RoundTripper) *Client {
	return &Client{
		AppKey: "test-key", AppSecret: "test-secret", Token: func() string { return "test-token" },
		HTTP: &http.Client{Transport: transport}, now: clock.Now, sleep: clock.Sleep,
	}
}

func ksdJSONResponse(body string) *http.Response {
	return ksdJSONResponseStatus(http.StatusOK, body)
}

func ksdJSONResponseStatus(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}
}

type ksdBlockingBody struct{ ctx context.Context }

func (b ksdBlockingBody) Read([]byte) (int, error) {
	<-b.ctx.Done()
	return 0, b.ctx.Err()
}

func (b ksdBlockingBody) Close() error { return nil }

type ksdFakeClock struct {
	mu    sync.Mutex
	now   time.Time
	waits []time.Duration
}

func newKSDFakeClock() *ksdFakeClock {
	return &ksdFakeClock{now: time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)}
}

func (c *ksdFakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *ksdFakeClock) Sleep(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	c.waits = append(c.waits, d)
	c.now = c.now.Add(d)
	c.mu.Unlock()
	return nil
}

func (c *ksdFakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func (c *ksdFakeClock) Waits() []time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.waits)
}

type ksdRoundTripper func(*http.Request) (*http.Response, error)

func (f ksdRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
