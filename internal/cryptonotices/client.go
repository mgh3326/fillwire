package cryptonotices

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/ratebudget"
)

const (
	upbitURL          = "https://api-manager.upbit.com/api/v1/announcements"
	bithumbMarketsURL = "https://api.bithumb.com/v1/market/all"
	// api.bithumb.com/v1/notices answers 302 to feed-api.bithumb.com; redirects
	// are refused, so the feed host is called directly (hk 7193).
	bithumbNoticesURL = "https://feed-api.bithumb.com/v1/notices"
)

var (
	upbitKey = ratebudget.Key{
		Provider: "upbit_notice", AccountRef: "public", Endpoint: "ANN|/api/v1/announcements",
	}
	bithumbMarketsKey = ratebudget.Key{
		Provider: "bithumb_market", AccountRef: "public", Endpoint: "MARKET|/v1/market/all",
	}
	bithumbNoticesKey = ratebudget.Key{
		Provider: "bithumb_notice", AccountRef: "public", Endpoint: "NOTICE|/v1/notices",
	}
)

// MaxPacingWait bounds how long one HTTP request may wait for its provider's
// ratebudget token. Normal provider P pacing is two seconds; a longer cooldown
// (for example a 429 with a long Retry-After) defers that provider with
// rate_limited so the other exchange still gets its cycle while the limiter
// keeps the cooldown.
const MaxPacingWait = 10 * time.Second

func newLimiter(clock ratebudget.Clock) (*ratebudget.Limiter, error) {
	limit := ratebudget.Limit{Rate: 0.5, Burst: 1}
	return ratebudget.New(ratebudget.Config{
		Clock:         clock,
		ResearchShare: 1,
		Providers: []ratebudget.Provider{
			{Name: "upbit_notice", AccountRef: "public", Limit: limit,
				Endpoints: []ratebudget.Endpoint{{Name: "ANN|/api/v1/announcements", Limit: limit}}},
			{Name: "bithumb_market", AccountRef: "public", Limit: limit,
				Endpoints: []ratebudget.Endpoint{{Name: "MARKET|/v1/market/all", Limit: limit}}},
			{Name: "bithumb_notice", AccountRef: "public", Limit: limit,
				Endpoints: []ratebudget.Endpoint{{Name: "NOTICE|/v1/notices", Limit: limit}}},
		},
	})
}

// NewLimiter configures the provider P budgets from
// docs/collector-consolidation.md: one request per host every two seconds,
// concurrency one. ResearchShare is 1 because the host budget is entirely this
// process's; the ratebudget buckets pace every page and retry.
func NewLimiter() (*ratebudget.Limiter, error) {
	return newLimiter(nil)
}

// Pacer is the ratebudget surface the HTTP client uses.
type Pacer interface {
	Wait(ctx context.Context, key ratebudget.Key) error
	Observe(key ratebudget.Key, outcome ratebudget.Outcome)
}

// BudgetPacer waits for a ratebudget slot and reports the request outcome.
type BudgetPacer struct {
	Limiter *ratebudget.Limiter
	Sleep   func(ctx context.Context, d time.Duration) error
}

// Wait takes one slot, sleeping through refusals until the context deadline.
func (b *BudgetPacer) Wait(ctx context.Context, key ratebudget.Key) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := b.Limiter.Acquire(key)
		if err == nil {
			return nil
		}
		var refusal *ratebudget.Refusal
		if !errors.As(err, &refusal) {
			return err
		}
		wait := refusal.RetryAfter
		if wait <= 0 {
			wait = 10 * time.Millisecond
		}
		if wait > MaxPacingWait {
			return err
		}
		if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) < wait {
			return err
		}
		if err := b.sleep(ctx, wait); err != nil {
			return err
		}
	}
}

func (b *BudgetPacer) sleep(ctx context.Context, d time.Duration) error {
	if b.Sleep != nil {
		return b.Sleep(ctx, d)
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// Observe reports the HTTP outcome to the shared limiter.
func (b *BudgetPacer) Observe(key ratebudget.Key, outcome ratebudget.Outcome) {
	b.Limiter.Observe(key, outcome)
}

// UpbitPage is one decoded Upbit announcements response.
type UpbitPage struct {
	Notices    []map[string]any
	Fixed      []map[string]any
	TotalPages int
}

// Fetcher is the provider read interface the collector consumes.
type Fetcher interface {
	FetchUpbitPage(ctx context.Context, page int) (UpbitPage, error)
	FetchBithumb(ctx context.Context) ([]map[string]any, map[string]bool, error)
}

// Client fetches the allowlisted Upbit and Bithumb JSON surfaces with no
// redirects and the provider P rate budget.
type Client struct {
	HTTP  *http.Client
	Pacer Pacer
}

// NewClient builds the production client.
func NewClient() (*Client, error) {
	limiter, err := NewLimiter()
	if err != nil {
		return nil, err
	}
	return &Client{
		HTTP: &http.Client{
			Timeout: 15 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		Pacer: &BudgetPacer{Limiter: limiter},
	}, nil
}

func (c *Client) requestJSON(ctx context.Context, rawURL, expectedHost string, params url.Values, headers map[string]string, key ratebudget.Key) (any, error) {
	parsed, err := url.Parse(rawURL)
	if err != nil || strings.ToLower(parsed.Scheme) != "https" || parsed.Hostname() != expectedHost {
		return nil, contractError("host_allowlist", "provider URL is outside the host allowlist")
	}
	if len(params) > 0 {
		parsed.RawQuery = params.Encode()
	}
	if c.Pacer != nil {
		if err := c.Pacer.Wait(ctx, key); err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, transportError("rate_limited", "provider request was rate limited")
		}
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, parsed.String(), nil)
	if err != nil {
		return nil, transportError("transport", "provider request failed")
	}
	for name, value := range headers {
		request.Header.Set(name, value)
	}
	httpClient := c.HTTP
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 15 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	}
	response, err := httpClient.Do(request)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var netErr net.Error
		reason := "transport"
		if errors.Is(err, context.DeadlineExceeded) || errors.As(err, &netErr) && netErr.Timeout() {
			reason = "timeout"
		}
		if c.Pacer != nil {
			c.Pacer.Observe(key, ratebudget.Outcome{Err: err})
		}
		return nil, transportError(reason, "provider request failed")
	}
	defer response.Body.Close()
	if c.Pacer != nil {
		retryAfter := parseRetryAfter(response.Header.Get("Retry-After"))
		c.Pacer.Observe(key, ratebudget.Outcome{StatusCode: response.StatusCode, RetryAfter: retryAfter})
	}
	if response.StatusCode >= 300 && response.StatusCode < 400 {
		return nil, httpError("redirect_refused", "provider redirect refused")
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		reason := "http_4xx"
		if response.StatusCode >= 500 {
			reason = "http_5xx"
		} else if response.StatusCode == http.StatusTooManyRequests {
			reason = "quota"
		}
		return nil, httpError(reason, "provider returned HTTP "+strconv.Itoa(response.StatusCode))
	}
	contentType := strings.ToLower(strings.TrimSpace(strings.Split(response.Header.Get("Content-Type"), ";")[0]))
	if contentType != "application/json" {
		return nil, contractError("not_json", "provider response is not JSON")
	}
	body, err := io.ReadAll(response.Body)
	if err != nil {
		return nil, transportError("transport", "provider response read failed")
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	var payload any
	if err := decoder.Decode(&payload); err != nil {
		return nil, contractError("invalid_json", "provider response contains invalid JSON")
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return nil, contractError("invalid_json", "provider response contains invalid JSON")
	}
	return payload, nil
}

func parseRetryAfter(raw string) time.Duration {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0
	}
	if seconds, err := strconv.Atoi(raw); err == nil && seconds > 0 {
		return time.Duration(seconds) * time.Second
	}
	if t, err := http.ParseTime(raw); err == nil {
		if wait := time.Until(t); wait > 0 {
			return wait
		}
	}
	return 0
}

func jsonMap(value any) (map[string]any, bool) {
	m, ok := value.(map[string]any)
	return m, ok
}

func mapRows(value any) ([]map[string]any, bool) {
	list, ok := value.([]any)
	if !ok {
		return nil, false
	}
	out := make([]map[string]any, 0, len(list))
	for _, item := range list {
		row, ok := item.(map[string]any)
		if !ok {
			return nil, false
		}
		out = append(out, row)
	}
	return out, true
}

func jsonInt(value any) (int, bool) {
	number, ok := value.(json.Number)
	if !ok {
		return 0, false
	}
	raw := string(number)
	if strings.ContainsAny(raw, ".eE") {
		return 0, false
	}
	parsed, err := strconv.Atoi(raw)
	if err != nil {
		return 0, false
	}
	return parsed, true
}

// FetchUpbitPage reads one announcements page with category=all and the
// Upbit web Referer.
func (c *Client) FetchUpbitPage(ctx context.Context, page int) (UpbitPage, error) {
	params := url.Values{}
	params.Set("os", "web")
	params.Set("page", strconv.Itoa(page))
	params.Set("per_page", "20")
	params.Set("category", "all")
	payload, err := c.requestJSON(ctx, upbitURL, "api-manager.upbit.com", params,
		map[string]string{"Referer": "https://upbit.com/"}, upbitKey)
	if err != nil {
		return UpbitPage{}, err
	}
	root, ok := jsonMap(payload)
	if !ok {
		return UpbitPage{}, contractError("bad_response", "invalid Upbit notices response")
	}
	data, ok := jsonMap(root["data"])
	if !ok {
		return UpbitPage{}, contractError("bad_response", "invalid Upbit notices response")
	}
	notices, ok := mapRows(data["notices"])
	if !ok {
		return UpbitPage{}, contractError("bad_response", "invalid Upbit notices response")
	}
	var fixed []map[string]any
	if raw, present := data["fixed_notices"]; present {
		fixed, ok = mapRows(raw)
		if !ok {
			return UpbitPage{}, contractError("bad_response", "invalid Upbit notices response")
		}
	}
	pages, ok := jsonInt(data["total_pages"])
	if !ok || pages < 0 {
		return UpbitPage{}, contractError("bad_response", "invalid Upbit notices response")
	}
	return UpbitPage{Notices: notices, Fixed: fixed, TotalPages: pages}, nil
}

// FetchBithumb reads the public market list (api.bithumb.com) and one count=20
// notice window (feed-api.bithumb.com).
func (c *Client) FetchBithumb(ctx context.Context) ([]map[string]any, map[string]bool, error) {
	marketsPayload, err := c.requestJSON(ctx, bithumbMarketsURL, "api.bithumb.com", nil, nil, bithumbMarketsKey)
	if err != nil {
		return nil, nil, err
	}
	noticesParams := url.Values{}
	noticesParams.Set("count", "20")
	noticesPayload, err := c.requestJSON(ctx, bithumbNoticesURL, "feed-api.bithumb.com", noticesParams, nil, bithumbNoticesKey)
	if err != nil {
		return nil, nil, err
	}
	marketsList, marketsOK := marketsPayload.([]any)
	notices, noticesOK := mapRows(noticesPayload)
	if !marketsOK || !noticesOK {
		return nil, nil, contractError("bad_response", "invalid Bithumb response shape")
	}
	tickers := map[string]bool{}
	for _, item := range marketsList {
		row, ok := item.(map[string]any)
		if !ok {
			return nil, nil, contractError("bad_response", "invalid Bithumb market row")
		}
		market, ok := row["market"].(string)
		if !ok {
			return nil, nil, contractError("bad_response", "invalid Bithumb market row")
		}
		if strings.Contains(market, "-") {
			idx := strings.LastIndex(market, "-")
			tickers[market[idx+1:]] = true
		}
	}
	return notices, tickers, nil
}
