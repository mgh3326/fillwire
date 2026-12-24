// Package binancesrc is the Binance adapter of the chart read-through API:
// spot <BASE>USDT one-minute, one-hour, four-hour and one-day bars from
// Binance's public market data REST (GET /api/v3/klines, no key, no
// credential).
//
// It follows the writer contract's Binance spot rows (auto_trader
// docs/contracts/market-data-writer.md):
//
//   - the kline open time is the bar time, taken from the API row;
//   - 1m bars are final 62s after their open (the REST margin), 1d bars at
//     the next UTC midnight (the crypto daily repository's settle time);
//   - a bar the exchange has not closed yet (kline close time not before the
//     page receipt) is not closed, whatever the schedule says, and is never
//     written;
//   - first receipt is the page's receipt time, as for Upbit.
//
// Binance sends a bar for every slot that traded and none for a slot without
// trades, but this adapter does not treat a missing bar as no_trade: the
// service answers a missing final bar not_collected (OmitsNoTrade is false).
//
// The adapter is GET only against one fixed host, follows no redirect, and
// pages forward with startTime. A 429 or 418 ends the fetch at once: the
// bars it did not reach stay not_collected, and the endpoint stays closed for
// the Retry-After the exchange sent.
package binancesrc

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
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi"
	"github.com/mgh3326/fillwire/internal/netpolicy"
	"github.com/mgh3326/fillwire/internal/ratebudget"
)

const (
	// DefaultBaseURL is Binance's public spot REST host.
	DefaultBaseURL = "https://api.binance.com"
	// Provider and AccountRef key the rate budget. Binance's public weight
	// limit is per IP, so one provider bucket covers the endpoint.
	Provider   = "binance"
	AccountRef = "public-ip"
	// EndpointKlines is the ratebudget endpoint name.
	EndpointKlines = "klines|/api/v3/klines"
	klinesPath     = "/api/v3/klines"

	// PageSize is Binance's maximum klines per request (request weight 5).
	PageSize = 1000
	// DefaultMaxPages bounds one fill: two pages hold the 1440 bars of the
	// largest 1m request.
	DefaultMaxPages = 3

	// SourceMinute is the writer contract's Binance spot REST recovery tag.
	SourceMinute = "binance_rest_1m"
	// SourceHour marks Binance spot hour bars answered straight from klines.
	SourceHour = "binance_rest_1h"
	// SourceFourHour marks Binance spot four-hour bars answered straight from
	// klines.
	SourceFourHour = "binance_rest_4h"
	// SourceDay marks Binance spot day bars. The contract lists no Binance
	// daily tag yet; the name follows SourceMinute.
	SourceDay = "binance_rest_1d"

	// MinuteFinalAfterOpen is the writer contract's REST margin: a minute is
	// written once its start plus 62s has passed.
	MinuteFinalAfterOpen = 62 * time.Second
	// MaxMinuteBars caps one 1m request at one day.
	MaxMinuteBars = 1440
	// MaxDayBars caps one 1d request.
	MaxDayBars = 1000
	// MaxKlineBars caps one 1h or 4h request: one Binance klines page.
	MaxKlineBars = 1000

	// floorRetryAfter closes the endpoint when Binance answers 429 or 418
	// without a Retry-After header.
	floorRetryAfter = time.Minute

	userAgent = "fillwire-chart-api/1 (public data)"
)

// spotSymbol is a <BASE>USDT spot symbol.
var spotSymbol = regexp.MustCompile(`^[A-Z0-9]{1,20}USDT$`)

// ProviderConfig is the rate budget for Binance. A klines request of
// PageSize rows weighs 5 of the 6000 per minute per-IP limit, so ratePerSecond
// requests spend 5*ratePerSecond*60 of it.
func ProviderConfig(ratePerSecond float64, burst int) ratebudget.Provider {
	limit := ratebudget.Limit{Rate: ratePerSecond, Burst: burst}
	return ratebudget.Provider{
		Name:       Provider,
		AccountRef: AccountRef,
		Limit:      limit,
		Endpoints:  []ratebudget.Endpoint{{Name: EndpointKlines, Limit: limit}},
	}
}

// Client reads Binance klines.
type Client struct {
	BaseURL string
	HTTP    *http.Client
	Budget  *chartapi.Budget
	Now     func() time.Time
	// MaxPages caps the pages of one fill; zero is DefaultMaxPages.
	MaxPages int
	// PageSize is the klines per request; zero or more than PageSize is
	// PageSize. Tests use a small page to walk several pages on a short
	// fixture.
	PageSize int
}

// ValidateBaseURL accepts https URLs and loopback http (tests).
func ValidateBaseURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" {
		return fmt.Errorf("binance base URL %q is invalid", raw)
	}
	if u.Scheme == "https" || (u.Scheme == "http" && netpolicy.IsLoopbackHost(u.Hostname())) {
		return nil
	}
	return fmt.Errorf("binance base URL %q must be https (or loopback http)", raw)
}

// NewHTTPClient is the default transport: bounded, and never following a
// redirect off the market data host.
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
			Market:   "crypto",
			Venue:    "binance",
			Interval: chartapi.Interval1m,
			Schedule: chartapi.Continuous{Step: time.Minute, FinalAfterOpen: MinuteFinalAfterOpen},
			Fetcher:  &fetcher{client: c, kind: minuteKind},
			Symbol:   normalizeSymbol,
			MaxBars:  MaxMinuteBars,
		},
		{
			Market:   "crypto",
			Venue:    "binance",
			Interval: chartapi.Interval1h,
			Schedule: chartapi.Continuous{Step: time.Hour, FinalAfterOpen: time.Hour + 2*time.Second},
			Fetcher:  &fetcher{client: c, kind: hourKind},
			Symbol:   normalizeSymbol,
			MaxBars:  MaxKlineBars,
		},
		{
			Market:   "crypto",
			Venue:    "binance",
			Interval: chartapi.Interval4h,
			Schedule: chartapi.Continuous{Step: 4 * time.Hour, FinalAfterOpen: 4*time.Hour + 2*time.Second},
			Fetcher:  &fetcher{client: c, kind: fourHourKind},
			Symbol:   normalizeSymbol,
			MaxBars:  MaxKlineBars,
		},
		{
			Market:   "crypto",
			Venue:    "binance",
			Interval: chartapi.Interval1d,
			Schedule: chartapi.Continuous{Step: 24 * time.Hour, FinalAfterOpen: 24 * time.Hour},
			Fetcher:  &fetcher{client: c, kind: dayKind},
			Symbol:   normalizeSymbol,
			MaxBars:  MaxDayBars,
		},
	}
}

func normalizeSymbol(raw string) (string, error) {
	symbol := strings.ToUpper(strings.TrimSpace(raw))
	if !spotSymbol.MatchString(symbol) {
		return "", fmt.Errorf("symbol %q: binance spot bars serve <BASE>USDT symbols only", raw)
	}
	return symbol, nil
}

type kind struct {
	interval string // Binance's interval name
	step     time.Duration
	source   string
}

var (
	minuteKind   = kind{interval: "1m", step: time.Minute, source: SourceMinute}
	hourKind     = kind{interval: "1h", step: time.Hour, source: SourceHour}
	fourHourKind = kind{interval: "4h", step: 4 * time.Hour, source: SourceFourHour}
	dayKind      = kind{interval: "1d", step: 24 * time.Hour, source: SourceDay}
)

type fetcher struct {
	client *Client
	kind   kind
}

func (f *fetcher) Source() string { return Provider }

// HTTPError is a non-200 Binance answer.
type HTTPError struct {
	Status int
	Path   string
	// Code is the JSON error code of the body (-1121 invalid symbol), 0 when
	// the body carried none.
	Code int
}

// RateLimited reports Binance's rate-limit answers: 429, and 418 (the
// temporary IP ban after repeated 429s).
func (e *HTTPError) RateLimited() bool {
	return e.Status == http.StatusTooManyRequests || e.Status == http.StatusTeapot
}

func (e *HTTPError) Error() string {
	if e.Code != 0 {
		return fmt.Sprintf("binance %s: HTTP %d (code %d)", e.Path, e.Status, e.Code)
	}
	return fmt.Sprintf("binance %s: HTTP %d", e.Path, e.Status)
}

// IsInvalidSymbol reports Binance's 400 with code -1121 (no such symbol).
func IsInvalidSymbol(err error) bool {
	var h *HTTPError
	return errors.As(err, &h) && h.Status == http.StatusBadRequest && h.Code == -1121
}

func (f *fetcher) pageSize() int {
	if n := f.client.PageSize; n > 0 && n < PageSize {
		return n
	}
	return PageSize
}

func (f *fetcher) now() time.Time {
	if f.client.Now != nil {
		return f.client.Now().UTC()
	}
	return time.Now().UTC()
}

// Fetch walks pages forward from r.From. A short page ends the history of the
// range; the page cap or an error ends the walk with the range read so far.
// It returns the bars read so far with any error.
func (f *fetcher) Fetch(ctx context.Context, s chartapi.Series, r chartapi.Range) (chartapi.Fetched, error) {
	out := chartapi.Fetched{AsOf: f.now()}
	maxPages := f.client.MaxPages
	if maxPages <= 0 {
		maxPages = DefaultMaxPages
	}
	size := f.pageSize()
	cursor := r.From
	var walkErr error
	for page := 0; page < maxPages && cursor.Before(r.Until); page++ {
		bars, err := f.page(ctx, s.Symbol, chartapi.Range{From: cursor, Until: r.Until}, size)
		if err != nil {
			walkErr = err
			break
		}
		out.Bars = append(out.Bars, bars...)
		if len(bars) < size {
			// The exchange answered everything up to Until.
			cursor = r.Until
			break
		}
		cursor = bars[len(bars)-1].Time.Add(f.kind.step)
	}
	if cursor.After(r.From) {
		out.Covered = []chartapi.Range{{From: r.From, Until: cursor}}
	}
	return out, walkErr
}

func (f *fetcher) page(ctx context.Context, symbol string, window chartapi.Range, size int) ([]chartapi.Bar, error) {
	key := ratebudget.Key{Provider: Provider, AccountRef: AccountRef, Endpoint: EndpointKlines}
	if err := f.client.Budget.Wait(ctx, key); err != nil {
		return nil, err
	}
	base := f.client.BaseURL
	if base == "" {
		base = DefaultBaseURL
	}
	query := url.Values{
		"symbol":    {symbol},
		"interval":  {f.kind.interval},
		"startTime": {strconv.FormatInt(window.From.UnixMilli(), 10)},
		// endTime is inclusive: the last millisecond before Until.
		"endTime": {strconv.FormatInt(window.Until.UnixMilli()-1, 10)},
		"limit":   {strconv.Itoa(size)},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimSuffix(base, "/")+klinesPath+"?"+query.Encode(), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", userAgent)
	req.Header.Set("Accept", "application/json")
	httpClient := f.client.HTTP
	if httpClient == nil {
		httpClient = NewHTTPClient()
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		f.client.Budget.Observe(key, ratebudget.Outcome{Err: err})
		return nil, fmt.Errorf("binance %s: %w", klinesPath, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	received := f.now()
	if err != nil {
		f.client.Budget.Observe(key, ratebudget.Outcome{Err: err})
		return nil, fmt.Errorf("binance %s: %w", klinesPath, err)
	}
	limited := resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusTeapot
	wait := retryAfter(resp.Header.Get("Retry-After"))
	if limited && wait <= 0 {
		wait = floorRetryAfter
	}
	f.client.Budget.Observe(key, ratebudget.Outcome{StatusCode: resp.StatusCode, RetryAfter: wait, RateLimited: limited})
	if resp.StatusCode != http.StatusOK {
		return nil, &HTTPError{Status: resp.StatusCode, Path: klinesPath, Code: errorCode(body)}
	}
	bars, err := f.decode(body, window, size, received)
	if err != nil {
		return nil, err
	}
	return bars, nil
}

func retryAfter(raw string) time.Duration {
	seconds, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || seconds <= 0 {
		return 0
	}
	return time.Duration(seconds) * time.Second
}

// errorCode reads the {"code":-1121,"msg":"..."} body of a refused request.
func errorCode(body []byte) int {
	var e struct {
		Code int `json:"code"`
	}
	if json.Unmarshal(body, &e) != nil {
		return 0
	}
	return e.Code
}

// decode reads one klines page: a JSON list of rows
// [openTime, open, high, low, close, volume, closeTime, quoteVolume, ...].
// Rows must lie in the window, strictly ascending, on a bar boundary, with the
// close time one millisecond before the next bar; otherwise the whole page is
// refused (a malformed page must not certify the range).
func (f *fetcher) decode(body []byte, window chartapi.Range, size int, received time.Time) ([]chartapi.Bar, error) {
	// Trim JSON whitespace only: bytes.TrimSpace also strips \f, \v, NEL and NBSP,
	// which JSON refuses, so "\f[]" would read as an empty page.
	trimmed := bytes.Trim(body, " \t\r\n")
	if len(trimmed) == 0 || trimmed[0] != '[' {
		return nil, fmt.Errorf("binance %s: klines response must be a JSON list", klinesPath)
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	var rows [][]json.RawMessage
	if err := dec.Decode(&rows); err != nil {
		return nil, fmt.Errorf("binance %s: klines response must be a JSON list of rows", klinesPath)
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, fmt.Errorf("binance %s: klines response has data after the list", klinesPath)
	}
	if len(rows) > size {
		return nil, fmt.Errorf("binance %s: %d rows for limit %d", klinesPath, len(rows), size)
	}
	bars := make([]chartapi.Bar, 0, len(rows))
	var prev time.Time
	for _, row := range rows {
		bar, err := f.decodeRow(row, received)
		if err != nil {
			return nil, err
		}
		if !window.Contains(bar.Time) || (!prev.IsZero() && !bar.Time.After(prev)) {
			return nil, fmt.Errorf("binance %s: kline %s is outside the window or out of order", klinesPath, bar.Time.Format(time.RFC3339))
		}
		prev = bar.Time
		bars = append(bars, bar)
	}
	return bars, nil
}

func (f *fetcher) decodeRow(row []json.RawMessage, received time.Time) (chartapi.Bar, error) {
	bad := func(what string) (chartapi.Bar, error) {
		return chartapi.Bar{}, fmt.Errorf("binance %s: malformed kline (%s)", klinesPath, what)
	}
	if len(row) < 8 {
		return bad("too few fields")
	}
	openMS, ok := millis(row[0])
	if !ok {
		return bad("open time")
	}
	closeMS, ok := millis(row[6])
	if !ok {
		return bad("close time")
	}
	open := time.UnixMilli(openMS).UTC()
	if !open.Equal(open.Truncate(f.kind.step)) || closeMS != openMS+f.kind.step.Milliseconds()-1 {
		return bad("open or close time is not on a bar boundary")
	}
	var text [6]string
	for i, idx := range []int{1, 2, 3, 4, 5, 7} {
		if err := json.Unmarshal(row[idx], &text[i]); err != nil || !chartapi.ValidDecimal(text[i]) {
			return bad("price or volume is not a decimal string")
		}
	}
	return chartapi.Bar{
		Time:   open,
		Open:   text[0],
		High:   text[1],
		Low:    text[2],
		Close:  text[3],
		Volume: text[4],
		Value:  text[5],
		Source: f.kind.source,
		// Closed is the exchange's own finality: the kline's close time has
		// passed. The schedule's margin on top of it is the service's check.
		Closed:          time.UnixMilli(closeMS).UTC().Before(received),
		FirstReceivedAt: received,
	}, nil
}

// millis reads a JSON integer millisecond timestamp.
func millis(raw json.RawMessage) (int64, bool) {
	n, err := strconv.ParseInt(string(bytes.TrimSpace(raw)), 10, 64)
	return n, err == nil && n > 0
}
