package fnguide

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"
)

const (
	AllowedHost = "wcomp.fnguide.com"
	UserAgent   = "at-research-collector/1.0"
)

var sixDigitPattern = regexp.MustCompile(`^[0-9]{6}$`)

var fetchKinds = map[string]bool{
	"timeout": true, "transport": true, "http_4xx": true, "http_5xx": true,
	"redirect_refused": true, "host_refused": true, "too_large": true,
}

type FetchError struct {
	Kind   string
	Status int
}

func (e *FetchError) Error() string { return e.Kind }

func newFetchError(kind string, status int) error {
	if !fetchKinds[kind] {
		return fmt.Errorf("unknown fetch error kind: %s", kind)
	}
	return &FetchError{Kind: kind, Status: status}
}

type FetchResult struct {
	URL       string
	Text      string
	FetchedAt time.Time
}

func BuildURL(page, code string) (string, error) {
	if !validPage(page) {
		return "", errors.New("unsupported page")
	}
	if !sixDigitPattern.MatchString(code) {
		return "", errors.New("symbol must be six digits")
	}
	return "https://" + AllowedHost + "/CompanyInfo/" + page + "?cmp_cd=" + code, nil
}

type Client struct {
	Transport   http.RoundTripper
	Concurrency int
	MinInterval time.Duration
	Retries     int
	Timeout     time.Duration
	OnSend      func()
	Sleep       func(context.Context, time.Duration) error
	Now         func() time.Time

	sem       chan struct{}
	once      sync.Once
	paceMu    sync.Mutex
	nextStart time.Time
}

func NewClient() *Client {
	return &Client{
		Transport:   http.DefaultTransport,
		Concurrency: MaxConcurrency,
		MinInterval: time.Second,
		Retries:     2,
		Timeout:     20 * time.Second,
		Now:         time.Now,
	}
}

func (c *Client) validate() error {
	if c.Concurrency < 1 || c.Concurrency > MaxConcurrency {
		return fmt.Errorf("concurrency must be between 1 and %d", MaxConcurrency)
	}
	if c.MinInterval < 0 {
		return errors.New("min_interval must be >= 0")
	}
	if c.Retries < 0 {
		return errors.New("retries must be >= 0")
	}
	return nil
}

func (c *Client) init() {
	c.once.Do(func() {
		if c.Transport == nil {
			c.Transport = http.DefaultTransport
		}
		if c.Concurrency == 0 {
			c.Concurrency = MaxConcurrency
		}
		if c.Timeout == 0 {
			c.Timeout = 20 * time.Second
		}
		if c.Now == nil {
			c.Now = time.Now
		}
		if c.Sleep == nil {
			c.Sleep = sleepContext
		}
		if c.sem == nil {
			c.sem = make(chan struct{}, c.Concurrency)
		}
	})
}

func sleepContext(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (c *Client) pace(ctx context.Context) error {
	c.paceMu.Lock()
	now := c.Now()
	start := now
	if c.nextStart.After(now) {
		start = c.nextStart
	}
	c.nextStart = start.Add(c.MinInterval)
	delay := start.Sub(now)
	c.paceMu.Unlock()
	if delay <= 0 {
		return nil
	}
	return c.Sleep(ctx, delay)
}

func (c *Client) FetchPage(ctx context.Context, page, code string) (FetchResult, error) {
	c.init()
	if err := c.validate(); err != nil {
		return FetchResult{}, err
	}
	rawURL, err := BuildURL(page, code)
	if err != nil {
		return FetchResult{}, err
	}
	select {
	case c.sem <- struct{}{}:
		defer func() { <-c.sem }()
	case <-ctx.Done():
		return FetchResult{}, ctx.Err()
	}
	for attempt := 1; ; attempt++ {
		result, err := c.getOnce(ctx, rawURL)
		if err == nil {
			return result, nil
		}
		var fetchErr *FetchError
		retryable := errors.As(err, &fetchErr) && (fetchErr.Kind == "timeout" || fetchErr.Kind == "transport" || fetchErr.Kind == "http_5xx")
		if !retryable || attempt > c.Retries {
			return FetchResult{}, err
		}
		backoff := time.Duration(500*float64(attempt)) * time.Millisecond
		if backoff > 2*time.Second {
			backoff = 2 * time.Second
		}
		if sleepErr := c.Sleep(ctx, backoff); sleepErr != nil {
			return FetchResult{}, sleepErr
		}
	}
}

func (c *Client) getOnce(ctx context.Context, rawURL string) (FetchResult, error) {
	parsed, err := url.Parse(rawURL)
	if err != nil || parsed.Scheme != "https" || parsed.Hostname() != AllowedHost || (parsed.Port() != "" && parsed.Port() != "443") {
		return FetchResult{}, newFetchError("host_refused", 0)
	}
	if err := c.pace(ctx); err != nil {
		return FetchResult{}, classifyRequestError(err)
	}
	if c.OnSend != nil {
		c.OnSend()
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return FetchResult{}, newFetchError("host_refused", 0)
	}
	request.Header.Set("User-Agent", UserAgent)
	request.Header.Set("Accept-Language", "ko,en;q=0.9")
	client := &http.Client{
		Transport: c.Transport,
		Timeout:   c.Timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	response, err := client.Do(request)
	if err != nil {
		return FetchResult{}, classifyRequestError(err)
	}
	defer response.Body.Close()
	status := response.StatusCode
	if status >= 500 {
		return FetchResult{}, newFetchError("http_5xx", status)
	}
	if status >= 400 {
		return FetchResult{}, newFetchError("http_4xx", status)
	}
	if status >= 300 {
		return FetchResult{}, newFetchError("redirect_refused", status)
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, MaxResponseBytes+1))
	if err != nil {
		return FetchResult{}, classifyRequestError(err)
	}
	if len(body) > MaxResponseBytes {
		return FetchResult{}, newFetchError("too_large", status)
	}
	return FetchResult{URL: rawURL, Text: strings.ToValidUTF8(string(body), "�"), FetchedAt: time.Now().UTC()}, nil
}

func classifyRequestError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return newFetchError("timeout", 0)
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return newFetchError("timeout", 0)
	}
	return newFetchError("transport", 0)
}
