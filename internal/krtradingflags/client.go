package krtradingflags

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/naverbudget"
	"github.com/mgh3326/fillwire/internal/ratebudget"
)

const (
	KISMasterBaseURL = "https://new.real.download.dws.co.kr/common/master"
	KISMasterHost    = "new.real.download.dws.co.kr"

	// MaxPacingWait bounds how long one Naver request may wait for its
	// ratebudget token. A longer cooldown (for example a 429 with a long
	// Retry-After) is reported as rate_limited for this cycle; the limiter
	// keeps the cooldown for the next one.
	MaxPacingWait = 10 * time.Second

	kisMasterTimeout = 30 * time.Second
	naverTimeout     = 15 * time.Second
)

var naverStatusKey = ratebudget.Key{
	Provider: "naver_finance", AccountRef: "public", Endpoint: "STATUS|/api/domestic/market/stock/default",
}

// NewLimiter configures the Naver Finance request budget from
// docs/collector-consolidation.md (N · Naver Finance): one request per host
// every two seconds, concurrency one. ResearchShare is 1 because the host
// budget is entirely this process's.
func NewLimiter() (*ratebudget.Limiter, error) {
	limit := ratebudget.Limit{Rate: 0.5, Burst: 1}
	return ratebudget.New(ratebudget.Config{
		ResearchShare: 1,
		Providers: []ratebudget.Provider{
			{Name: "naver_finance", AccountRef: "public", Limit: limit,
				Endpoints: []ratebudget.Endpoint{{Name: "STATUS|/api/domestic/market/stock/default", Limit: limit}}},
		},
	})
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

// Fetcher is the provider read interface the sync functions and sources use.
type Fetcher interface {
	KISMasterZip(ctx context.Context, zipName string) ([]byte, error)
	NaverStatus(ctx context.Context, pageSize int) ([]byte, error)
}

// HTTPClient fetches the allowlisted KIS master archives and the Naver status
// list with no redirects and the Naver Finance rate budget.
type HTTPClient struct {
	HTTP  *http.Client
	Pacer Pacer
	Gate  interface {
		Acquire(context.Context) (func(), error)
	}
}

// NewHTTPClient builds the production client.
func NewHTTPClient() (*HTTPClient, error) {
	limiter, err := NewLimiter()
	if err != nil {
		return nil, err
	}
	return &HTTPClient{
		HTTP: &http.Client{
			Timeout: kisMasterTimeout,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		Pacer: &BudgetPacer{Limiter: limiter},
		Gate:  naverbudget.Default(),
	}, nil
}

func (c *HTTPClient) httpClient() *http.Client {
	if c.HTTP != nil {
		return c.HTTP
	}
	return &http.Client{
		Timeout: kisMasterTimeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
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

func statusError(status int) *Error {
	if status >= 300 && status < 400 {
		return httpError("redirect_refused", "provider redirect refused")
	}
	reason := "http_4xx"
	if status >= 500 {
		reason = "http_5xx"
	} else if status == http.StatusTooManyRequests {
		reason = "quota"
	}
	return httpError(reason, "provider returned HTTP "+strconv.Itoa(status))
}

// KISMasterZip downloads one KIS master archive (kospi_code.mst.zip or
// kosdaq_code.mst.zip). It needs no credential and uses no rate budget: at
// most two downloads per day.
func (c *HTTPClient) KISMasterZip(ctx context.Context, zipName string) ([]byte, error) {
	if zipName != KOSPIZipName && zipName != KOSDAQZipName {
		return nil, contractError("host_allowlist", "KIS master zip name is outside the allowlist")
	}
	rawURL := KISMasterBaseURL + "/" + zipName
	parsed, err := url.Parse(rawURL)
	if err != nil || strings.ToLower(parsed.Scheme) != "https" || parsed.Hostname() != KISMasterHost {
		return nil, contractError("host_allowlist", "KIS master URL is outside the host allowlist")
	}
	requestCtx, cancel := context.WithTimeout(ctx, kisMasterTimeout)
	defer cancel()
	request, err := http.NewRequestWithContext(requestCtx, http.MethodGet, parsed.String(), nil)
	if err != nil {
		return nil, transportError("transport", "KIS master request failed")
	}
	response, err := c.httpClient().Do(request)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var netErr net.Error
		if errors.Is(err, context.DeadlineExceeded) || errors.As(err, &netErr) && netErr.Timeout() {
			return nil, transportError("timeout", "KIS master request timed out")
		}
		return nil, transportError("transport", "KIS master request failed")
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return nil, statusError(response.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, maxKISMasterBytes+1))
	if err != nil {
		return nil, transportError("transport", "KIS master response read failed")
	}
	if len(body) > maxKISMasterBytes {
		return nil, contractError("bad_response", "KIS master archive is too large")
	}
	return body, nil
}

// NaverStatus GETs the status list. Redirects are not followed; a non-2xx
// answers an HTTP error. The JSON parse and shape check are the parser's.
func (c *HTTPClient) NaverStatus(ctx context.Context, pageSize int) ([]byte, error) {
	if pageSize < 1 || pageSize > MaxNaverPageSize {
		return nil, contractError("bad_request", "Naver status page size is out of range")
	}
	parsed, err := url.Parse(NaverStatusURL)
	if err != nil || strings.ToLower(parsed.Scheme) != "https" || parsed.Hostname() != NaverStatusHost {
		return nil, contractError("host_allowlist", "Naver status URL is outside the host allowlist")
	}
	params := parsed.Query()
	params.Set("tradeType", "KRX")
	params.Set("marketType", "ALL")
	params.Set("orderType", "statusTag")
	params.Set("pageSize", strconv.Itoa(pageSize))
	parsed.RawQuery = params.Encode()

	if c.Pacer != nil {
		if err := c.Pacer.Wait(ctx, naverStatusKey); err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, transportError("rate_limited", "Naver status request was rate limited")
		}
	}
	if c.Gate != nil {
		release, err := c.Gate.Acquire(ctx)
		if err != nil {
			return nil, transportError("rate_limited", "Naver status request was rate limited")
		}
		defer release()
	}
	requestCtx, cancel := context.WithTimeout(ctx, naverTimeout)
	defer cancel()
	request, err := http.NewRequestWithContext(requestCtx, http.MethodGet, parsed.String(), nil)
	if err != nil {
		return nil, transportError("transport", "Naver status request failed")
	}
	request.Header.Set("Accept", "application/json")
	request.Header.Set("User-Agent", "fillwire-kr-trading-flags/1.0")
	response, err := c.httpClient().Do(request)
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
			c.Pacer.Observe(naverStatusKey, ratebudget.Outcome{Err: err})
		}
		return nil, transportError(reason, "Naver status request failed")
	}
	defer response.Body.Close()
	if c.Pacer != nil {
		retryAfter := parseRetryAfter(response.Header.Get("Retry-After"))
		c.Pacer.Observe(naverStatusKey, ratebudget.Outcome{StatusCode: response.StatusCode, RetryAfter: retryAfter})
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return nil, statusError(response.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, maxNaverBodyBytes+1))
	if err != nil {
		return nil, transportError("transport", "Naver status response read failed")
	}
	if len(body) > maxNaverBodyBytes {
		return nil, contractError("bad_response", "Naver status response is too large")
	}
	return body, nil
}
