// Package upbitsrc is the Upbit adapter of the chart read-through API: KRW
// one-minute, one-hour and four-hour bars and KRW/USDT day bars from Upbit's
// public quotation REST (no credential). The 1m and 1d adapters mirror
// auto_trader's Python writers:
//
//   - 1m (app/services/minute_candles/upbit_collector.py): a bar is final 62s
//     after its open (CANDLE_FINALIZATION_DELAY); pages of 200 walk backward
//     with a strictly-earlier "to" cursor, at most 8 pages per fill
//     (MAX_PAGES_PER_MARKET); a page that reaches the range start or comes back
//     short certifies the walked range; Upbit sends no bar for a minute
//     without trades; first receipt is the page's receipt time
//     (source_event_at); KRW- markets only.
//   - 1d (app/services/daily_candles/sync_service.py, upbit client
//     get_last_closed_bucket_kst): a day bar opens at 00:00 UTC (KST 09:00) and
//     is final 24h later; KRW-/USDT- markets (upbit_daily_candle_partition);
//     source "upbit".
//
// The 1h and 4h adapters read Upbit's own 60- and 240-minute candles, which
// open on the UTC grid. They share the 1m page walk and rate budget, a bar is
// final 2s after its close, and nothing is stored: there is no table for them.
//
// The 1m source is SourceMinute, not the Python collector's "upbit_rest_1m":
// that collector resumes from max(time) of its own source, so a fill written
// under its name while it still runs would move its checkpoint past gaps it has
// not walked. See SourceMinute.
package upbitsrc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi"
	"github.com/mgh3326/fillwire/internal/netpolicy"
	"github.com/mgh3326/fillwire/internal/ratebudget"
)

const (
	// DefaultBaseURL is Upbit's public REST host.
	DefaultBaseURL = "https://api.upbit.com"
	// Provider and AccountRef key the rate budget. Upbit limits quotation
	// calls per IP and group, so one provider bucket covers both endpoints.
	Provider   = "upbit"
	AccountRef = "public-ip"
	// EndpointMinutes and EndpointDays are the ratebudget endpoint names.
	EndpointMinutes = "candles|/v1/candles/minutes/1"
	EndpointDays    = "candles|/v1/candles/days"

	// PageSize is Upbit's maximum candle count per request.
	PageSize = 200
	// DefaultMaxPages matches the Python collector's MAX_PAGES_PER_MARKET.
	DefaultMaxPages = 8

	// SourceMinute marks 1m bars this API filled from REST. It is the REST
	// recovery source of the fillwire Upbit 1m writer (hk 7489), so every
	// fillwire-written Upbit REST minute carries one name, and it stays apart
	// from the Python collector's "upbit_rest_1m" checkpoint (see package doc).
	SourceMinute = "upbit_rest_recovery_1m"
	// SourceDay is the Python daily sync's Upbit source.
	SourceDay = "upbit"
	// SourceHour and SourceFourHour mark 1h and 4h bars read from Upbit's
	// 60- and 240-minute candles. They are answered, never stored.
	SourceHour     = "upbit_rest_1h"
	SourceFourHour = "upbit_rest_4h"

	// MinuteFinalAfterOpen is the Python collector's CANDLE_FINALIZATION_DELAY.
	MinuteFinalAfterOpen = 62 * time.Second
	// MaxMinuteBars caps one 1m request at one day; 8 pages hold 1600.
	MaxMinuteBars = 1440
	// MaxDayBars caps one 1d request.
	MaxDayBars = 1000
	// MaxHourBars caps one 1h or 4h request; DefaultMaxPages holds 1600 rows,
	// enough for them and the forming bar.
	MaxHourBars = 1000

	userAgent = "fillwire-chart-api/1 (public data)"
)

var (
	krwMarket     = regexp.MustCompile(`^KRW-[A-Z0-9]+$`)
	krwUSDTMarket = regexp.MustCompile(`^(KRW|USDT)-[A-Z0-9]+$`)
)

// ProviderConfig is the rate budget for Upbit. ratePerSecond is the requests
// per second this process may spend of the per-IP candle group limit (10/s,
// shared with the other Upbit readers on the host).
func ProviderConfig(ratePerSecond float64, burst int) ratebudget.Provider {
	limit := ratebudget.Limit{Rate: ratePerSecond, Burst: burst}
	return ratebudget.Provider{
		Name:       Provider,
		AccountRef: AccountRef,
		Limit:      limit,
		Endpoints: []ratebudget.Endpoint{
			{Name: EndpointMinutes, Limit: limit},
			{Name: EndpointDays, Limit: limit},
		},
	}
}

// Client reads Upbit candles.
type Client struct {
	BaseURL  string
	HTTP     *http.Client
	Budget   *chartapi.Budget
	Now      func() time.Time
	MaxPages int
}

// ValidateBaseURL accepts https URLs and loopback http (tests).
func ValidateBaseURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" {
		return fmt.Errorf("upbit base URL %q is invalid", raw)
	}
	if u.Scheme == "https" || (u.Scheme == "http" && netpolicy.IsLoopbackHost(u.Hostname())) {
		return nil
	}
	return fmt.Errorf("upbit base URL %q must be https (or loopback http)", raw)
}

// NewHTTPClient is the default transport: bounded, and never following a
// redirect off the quotation host.
func NewHTTPClient() *http.Client {
	return &http.Client{
		Timeout: 10 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

// Adapters returns the 1m, 1h, 4h and 1d adapters served by c.
func (c *Client) Adapters() []chartapi.Adapter {
	return []chartapi.Adapter{
		{
			Market:       "crypto",
			Venue:        "upbit",
			Interval:     chartapi.Interval1m,
			Schedule:     chartapi.Continuous{Step: time.Minute, FinalAfterOpen: MinuteFinalAfterOpen},
			Fetcher:      &fetcher{client: c, kind: minuteKind},
			Symbol:       symbolRule(krwMarket, "1m bars serve KRW- markets only"),
			OmitsNoTrade: true,
			MaxBars:      MaxMinuteBars,
		},
		c.hourAdapter(chartapi.Interval1h, hourKind),
		c.hourAdapter(chartapi.Interval4h, fourHourKind),
		{
			Market:       "crypto",
			Venue:        "upbit",
			Interval:     chartapi.Interval1d,
			Schedule:     chartapi.Continuous{Step: 24 * time.Hour, FinalAfterOpen: 24 * time.Hour},
			Fetcher:      &fetcher{client: c, kind: dayKind},
			Symbol:       symbolRule(krwUSDTMarket, "1d bars serve KRW- and USDT- markets only"),
			OmitsNoTrade: true,
			MaxBars:      MaxDayBars,
		},
	}
}

// hourAdapter serves 1h or 4h from the exchange's own candle of that width.
func (c *Client) hourAdapter(interval chartapi.Interval, k kind) chartapi.Adapter {
	return chartapi.Adapter{
		Market:       "crypto",
		Venue:        "upbit",
		Interval:     interval,
		Schedule:     chartapi.Continuous{Step: k.step, FinalAfterOpen: k.step + 2*time.Second},
		Fetcher:      &fetcher{client: c, kind: k},
		Symbol:       symbolRule(krwMarket, "1h and 4h bars serve KRW- markets only"),
		OmitsNoTrade: true,
		MaxBars:      MaxHourBars,
	}
}

func symbolRule(pattern *regexp.Regexp, rule string) func(string) (string, error) {
	return func(raw string) (string, error) {
		symbol := strings.ToUpper(strings.TrimSpace(raw))
		if !pattern.MatchString(symbol) {
			return "", fmt.Errorf("symbol %q: %s", raw, rule)
		}
		return symbol, nil
	}
}

type kind struct {
	path     string
	endpoint string
	step     time.Duration
	source   string
	unit     string // the "unit" minute candles carry; empty for day candles
}

var (
	minuteKind = kind{path: "/v1/candles/minutes/1", endpoint: EndpointMinutes, step: time.Minute, source: SourceMinute, unit: "1"}
	// The hour candles are minute candles of a wider unit and draw from the
	// same request budget as 1m.
	hourKind     = kind{path: "/v1/candles/minutes/60", endpoint: EndpointMinutes, step: time.Hour, source: SourceHour, unit: "60"}
	fourHourKind = kind{path: "/v1/candles/minutes/240", endpoint: EndpointMinutes, step: 4 * time.Hour, source: SourceFourHour, unit: "240"}
	dayKind      = kind{path: "/v1/candles/days", endpoint: EndpointDays, step: 24 * time.Hour, source: SourceDay}
)

type fetcher struct {
	client *Client
	kind   kind
}

func (f *fetcher) Source() string { return Provider }

// HTTPError is a non-200 Upbit answer.
type HTTPError struct {
	Status int
	Path   string
}

// RateLimited reports Upbit's rate-limit answers: 429, and 418 (the
// temporary IP block after repeated 429s).
func (e *HTTPError) RateLimited() bool {
	return e.Status == http.StatusTooManyRequests || e.Status == http.StatusTeapot
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf("upbit %s: HTTP %d", e.Path, e.Status)
}

// MinutePage reads one page of at most PageSize 1m candles strictly before
// the given time, with the page's receipt time. With a nil Budget the caller
// paces and observes the request itself.
func (c *Client) MinutePage(ctx context.Context, market string, before time.Time) ([]chartapi.Bar, time.Time, error) {
	return (&fetcher{client: c, kind: minuteKind}).page(ctx, market, before)
}

// Fetch walks pages backward from r.Until until it reaches r.From, a short page
// ends the history, or the page cap is hit. It returns the bars read so far
// with any error.
func (f *fetcher) Fetch(ctx context.Context, s chartapi.Series, r chartapi.Range) (chartapi.Fetched, error) {
	out := chartapi.Fetched{AsOf: f.now()}
	maxPages := f.client.MaxPages
	if maxPages <= 0 {
		maxPages = DefaultMaxPages
	}
	cursor := r.Until
	coveredFrom := r.Until
	seen := make(map[int64]bool)
	var walkErr error
	for page := 0; page < maxPages; page++ {
		candles, received, err := f.page(ctx, s.Symbol, cursor)
		if err != nil {
			walkErr = err
			break
		}
		if len(candles) == 0 {
			coveredFrom = r.From
			break
		}
		oldest, newest := candles[0].Time, candles[0].Time
		for _, c := range candles {
			if c.Time.Before(oldest) {
				oldest = c.Time
			}
			if c.Time.After(newest) {
				newest = c.Time
			}
		}
		if !newest.Before(cursor) {
			walkErr = fmt.Errorf("upbit %s: page is not strictly before its to cursor", f.kind.path)
			break
		}
		for _, c := range candles {
			if !r.Contains(c.Time) || seen[c.Time.UnixNano()] {
				continue
			}
			seen[c.Time.UnixNano()] = true
			c.FirstReceivedAt = received
			out.Bars = append(out.Bars, c)
		}
		if !oldest.After(r.From) || len(candles) < PageSize {
			coveredFrom = r.From
			break
		}
		coveredFrom, cursor = oldest, oldest
	}
	if coveredFrom.Before(r.Until) {
		out.Covered = []chartapi.Range{{From: coveredFrom, Until: r.Until}}
	}
	sort.Slice(out.Bars, func(i, j int) bool { return out.Bars[i].Time.Before(out.Bars[j].Time) })
	return out, walkErr
}

func (f *fetcher) now() time.Time {
	if f.client.Now != nil {
		return f.client.Now().UTC()
	}
	return time.Now().UTC()
}

type candleWire struct {
	Market string      `json:"market"`
	UTC    string      `json:"candle_date_time_utc"`
	Unit   json.Number `json:"unit"`
	Open   json.Number `json:"opening_price"`
	High   json.Number `json:"high_price"`
	Low    json.Number `json:"low_price"`
	Close  json.Number `json:"trade_price"`
	Volume json.Number `json:"candle_acc_trade_volume"`
	Value  json.Number `json:"candle_acc_trade_price"`
}

func (f *fetcher) page(ctx context.Context, market string, before time.Time) ([]chartapi.Bar, time.Time, error) {
	key := ratebudget.Key{Provider: Provider, AccountRef: AccountRef, Endpoint: f.kind.endpoint}
	if f.client.Budget != nil {
		if err := f.client.Budget.Wait(ctx, key); err != nil {
			return nil, time.Time{}, err
		}
	}
	observe := func(outcome ratebudget.Outcome) {
		if f.client.Budget != nil {
			f.client.Budget.Observe(key, outcome)
		}
	}
	base := f.client.BaseURL
	if base == "" {
		base = DefaultBaseURL
	}
	query := url.Values{
		"market": {market},
		"count":  {strconv.Itoa(PageSize)},
		"to":     {before.UTC().Format("2006-01-02T15:04:05Z")},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimSuffix(base, "/")+f.kind.path+"?"+query.Encode(), nil)
	if err != nil {
		return nil, time.Time{}, err
	}
	req.Header.Set("User-Agent", userAgent)
	req.Header.Set("Accept", "application/json")
	httpClient := f.client.HTTP
	if httpClient == nil {
		httpClient = NewHTTPClient()
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		observe(ratebudget.Outcome{Err: err})
		return nil, time.Time{}, fmt.Errorf("upbit %s: %w", f.kind.path, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	received := f.now()
	if err != nil {
		observe(ratebudget.Outcome{Err: err})
		return nil, time.Time{}, fmt.Errorf("upbit %s: %w", f.kind.path, err)
	}
	observe(ratebudget.Outcome{
		StatusCode: resp.StatusCode,
		RetryAfter: retryAfter(resp.Header.Get("Retry-After")),
		// 418 is Upbit's temporary IP block after repeated 429s.
		RateLimited: resp.StatusCode == http.StatusTeapot,
	})
	if resp.StatusCode != http.StatusOK {
		return nil, time.Time{}, &HTTPError{Status: resp.StatusCode, Path: f.kind.path}
	}
	bars, err := f.decode(market, body)
	if err != nil {
		return nil, time.Time{}, err
	}
	return bars, received, nil
}

func retryAfter(raw string) time.Duration {
	seconds, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || seconds <= 0 {
		return 0
	}
	return time.Duration(seconds) * time.Second
}

func (f *fetcher) decode(market string, body []byte) ([]chartapi.Bar, error) {
	// Exactly one top-level JSON array: null or trailing data is malformed, not
	// an empty page (an empty page certifies the rest of the range as no-trade).
	// Trim JSON whitespace only: bytes.TrimSpace also strips \f, \v, NEL and NBSP,
	// which JSON refuses, so "\f[]" would read as an empty page.
	trimmed := bytes.Trim(body, " \t\r\n")
	if len(trimmed) == 0 || trimmed[0] != '[' {
		return nil, fmt.Errorf("upbit %s: candles response must be a JSON list", f.kind.path)
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	var rows []candleWire
	if err := dec.Decode(&rows); err != nil {
		return nil, fmt.Errorf("upbit %s: candles response must be a JSON list", f.kind.path)
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, fmt.Errorf("upbit %s: candles response has data after the list", f.kind.path)
	}
	bars := make([]chartapi.Bar, 0, len(rows))
	for _, row := range rows {
		if row.Market != market || (f.kind.unit != "" && row.Unit.String() != f.kind.unit) {
			return nil, fmt.Errorf("upbit %s: malformed candle for %s", f.kind.path, market)
		}
		stamp, err := time.Parse("2006-01-02T15:04:05", row.UTC)
		if err != nil || !stamp.Equal(stamp.Truncate(f.kind.step)) {
			return nil, fmt.Errorf("upbit %s: candle time %q is not on a bar boundary", f.kind.path, row.UTC)
		}
		bar := chartapi.Bar{
			Time:   stamp.UTC(),
			Open:   row.Open.String(),
			High:   row.High.String(),
			Low:    row.Low.String(),
			Close:  row.Close.String(),
			Volume: row.Volume.String(),
			Value:  row.Value.String(),
			Source: f.kind.source,
			Closed: true,
		}
		for _, v := range []string{bar.Open, bar.High, bar.Low, bar.Close, bar.Volume, bar.Value} {
			if !chartapi.ValidDecimal(v) {
				return nil, fmt.Errorf("upbit %s: candle %s has a non-decimal value", f.kind.path, row.UTC)
			}
		}
		bars = append(bars, bar)
	}
	return bars, nil
}

// IsNotFound reports an Upbit 404 (unknown market).
func IsNotFound(err error) bool {
	var h *HTTPError
	return errors.As(err, &h) && h.Status == http.StatusNotFound
}
