package binancebars

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"
)

// RESTPageLimit is the klines page size (the endpoint maximum).
const RESTPageLimit = 1000

// RESTMaxPages caps one fill call, as auto_trader's RestBackfiller caps a
// backfill at BINANCE_KLINE_BACKFILL_MAX_REQUESTS = 10. A longer gap is
// finished by later sweeps, because the sweep advances past what was filled.
const RESTMaxPages = 10

// RateLimitedError is a 429 or 418 answer. The client never retries it; the
// caller waits RetryAfter before the next request to that venue.
type RateLimitedError struct {
	Status     int
	RetryAfter time.Duration
}

func (e *RateLimitedError) Error() string {
	return fmt.Sprintf("binancebars: REST rate limited (%d), retry after %s", e.Status, e.RetryAfter)
}

// RESTClient reads public klines of one venue. It sends no credentials and
// follows no redirects; requests are spaced by the venue's request weight so
// a fill stays well under the per-minute weight limit.
type RESTClient struct {
	venue   Venue
	base    string
	client  *http.Client
	spacing time.Duration
	now     func() time.Time
	sleep   func(context.Context, time.Duration) error

	mu   sync.Mutex
	next time.Time
}

// NewRESTClient validates base against the venue's REST host.
func NewRESTClient(venue Venue, base string, allowLoopback bool) (*RESTClient, error) {
	if err := venue.ValidateRESTBase(base, allowLoopback); err != nil {
		return nil, err
	}
	u, _ := url.Parse(base)
	u.Path = ""
	return &RESTClient{
		venue: venue,
		base:  u.String(),
		client: &http.Client{
			Timeout:       10 * time.Second,
			Transport:     &http.Transport{Proxy: nil, MaxIdleConnsPerHost: 2},
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		// Spot weight 2 → 100 ms (≤1200 weight/min of 6000); USD-M weight
		// 10 → 500 ms (≤1200 weight/min of 2400).
		spacing: time.Duration(venue.spec().restWeight) * 50 * time.Millisecond,
		now:     time.Now,
		sleep:   sleepContext,
	}, nil
}

func (c *RESTClient) wait(ctx context.Context) error {
	c.mu.Lock()
	now := c.now()
	at := c.next
	if at.Before(now) {
		at = now
	}
	c.next = at.Add(c.spacing)
	c.mu.Unlock()
	return c.sleep(ctx, at.Sub(now))
}

func (c *RESTClient) backoff(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if until := c.now().Add(d); until.After(c.next) {
		c.next = until
	}
}

// Klines returns the closed bars of symbol whose open lies in [from, to),
// paging forward up to RESTMaxPages. reached is the open time after which
// nothing has been read yet: to when the range was covered, earlier when the
// page cap or a forming bar stopped the fill.
func (c *RESTClient) Klines(ctx context.Context, symbol string, from, to time.Time) (bars []Bar, reached time.Time, err error) {
	if !ValidSymbol(symbol) {
		return nil, from, errors.New("binancebars: invalid symbol")
	}
	cursor := from.UTC().Truncate(time.Minute)
	for page := 0; page < RESTMaxPages && cursor.Before(to); page++ {
		if err := c.wait(ctx); err != nil {
			return bars, cursor, err
		}
		observed := c.now()
		raw, err := c.get(ctx, symbol, cursor, to)
		if err != nil {
			return bars, cursor, err
		}
		got, forming, err := ParseRESTKlines(c.venue, symbol, raw, observed)
		if err != nil {
			return bars, cursor, err
		}
		received := c.now().UTC()
		for i := range got {
			got[i].ReceivedAt = received
		}
		bars = append(bars, got...)
		if forming > 0 {
			// The rest of the range is not closed yet; resume from the
			// first forming bar next time.
			if len(got) > 0 {
				return bars, got[len(got)-1].OpenTime.Add(time.Minute), nil
			}
			return bars, cursor, nil
		}
		if len(got) < RESTPageLimit {
			return bars, to, nil
		}
		cursor = got[len(got)-1].OpenTime.Add(time.Minute)
	}
	if cursor.After(to) {
		cursor = to
	}
	return bars, cursor, nil
}

func (c *RESTClient) get(ctx context.Context, symbol string, from, to time.Time) ([]byte, error) {
	q := url.Values{}
	q.Set("symbol", symbol)
	q.Set("interval", "1m")
	q.Set("startTime", strconv.FormatInt(from.UnixMilli(), 10))
	q.Set("endTime", strconv.FormatInt(to.UnixMilli()-1, 10))
	q.Set("limit", strconv.Itoa(RESTPageLimit))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+c.venue.spec().restPath+"?"+q.Encode(), nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("binancebars: %s klines request failed", c.venue)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusTeapot {
		retry := time.Minute
		if s, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil && s > 0 {
			retry = time.Duration(s) * time.Second
		}
		c.backoff(retry)
		return nil, &RateLimitedError{Status: resp.StatusCode, RetryAfter: retry}
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("binancebars: %s klines status %d", c.venue, resp.StatusCode)
	}
	return io.ReadAll(io.LimitReader(resp.Body, 4<<20))
}

func sleepContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
