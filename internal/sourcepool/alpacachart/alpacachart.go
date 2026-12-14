// Package alpacachart is the Alpaca Market Data minute source of the source
// pool, a comparison-only reader. It reads GET /v2/stocks/{symbol}/bars with
// timeframe=1Min, feed=sip and adjustment=raw on the pinned Host, following
// next_page_token. Each bar's "t" is the bar START in RFC 3339, so the bar
// label is LabelStart.
//
// The source exists so minute-backfill probe and gate can compare brokers
// with a second independent SIP feed. It is registered nowhere a writer
// reads: run and chart-api refuse it, and no path here writes to a database.
//
// Only bars that ended at least SafetyDelay (15 minutes) before the request
// are returned. The cut is applied to the request window and again on the
// built bars, and BuildBars' existing closed-minute rule (a 10 s settle
// margin) is applied on top of it.
//
// The adapter reads its key id and secret from the caller (the environment,
// read by the command). Neither is logged or placed in an error string.
package alpacachart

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

	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/ratebudget"
	"github.com/mgh3326/fillwire/internal/sourcepool"
	"github.com/mgh3326/fillwire/internal/sourcepool/guard"
)

// Pinned destination and request shape. The path carries the symbol, so the
// guard target is built per symbol from a validated symbol only.
const (
	Host       = "data.alpaca.markets"
	BaseURL    = "https://" + Host
	barsPrefix = "/v2/stocks/"
	barsSuffix = "/bars"
	// UpstreamID is the TR label minute-backfill gives the adapter (its
	// Source.TR). The gate's reference-set majority keys on the source name
	// (ALPACA) through referenceUpstream, not on this id.
	UpstreamID = "alpaca_sip"
	Timeframe  = "1Min"
	Feed       = "sip"
	Adjustment = "raw"
	// SafetyDelay is how long before the request a bar must have ended to be
	// returned. Later bars are not yet settled on the SIP feed.
	SafetyDelay = 15 * time.Minute
	pageLimit   = 1000
	maxBody     = 8 << 20
	keyHeader   = "APCA-API-KEY-ID"
	secretHdr   = "APCA-API-SECRET-KEY"
)

const endpointName = "ALPACA_BARS|/v2/stocks/bars"

// symbolPattern is the Alpaca stock symbol shape (BRK.B, BF-B). It excludes
// every character that could change the path or query.
var symbolPattern = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9.\-]{0,15}$`)

var (
	ErrDisabled       = errors.New("alpacachart: Alpaca bars are disabled")
	ErrPool           = errors.New("alpacachart: Alpaca serves the US regular, premarket and aftermarket pools only")
	ErrSymbol         = errors.New("alpacachart: symbol is not an Alpaca stock symbol")
	ErrCredentials    = errors.New("alpacachart: Alpaca credentials are unavailable")
	ErrRefused        = errors.New("alpacachart: Alpaca refused the read")
	ErrRateLimited    = errors.New("alpacachart: Alpaca rate limited the read")
	ErrComparisonOnly = errors.New("alpacachart: ALPACA is comparison-only; run and chart-api never write its bars")
)

// Default budget: Alpaca's published free data limit is 200 requests a
// minute (about 3.3 a second); 3 a second keeps a margin. Unverified here.
var (
	DefaultLimit         = ratebudget.Limit{Rate: 3, Burst: 3}
	DefaultEndpointLimit = ratebudget.Limit{Rate: 3, Burst: 3}
)

// Source reads Alpaca SIP minute bars for comparison.
type Source struct {
	Enabled bool
	// KeyID and Secret are the paper data credentials, read by the caller.
	KeyID  string
	Secret string
	HTTP   *http.Client
	// Calendar labels each bar's session segment.
	Calendar *marketminute.Calendar
	Clock    func() time.Time
	// MaxPages bounds the next_page_token pages of one read. Zero takes 20.
	MaxPages      int
	Limit         ratebudget.Limit
	EndpointLimit ratebudget.Limit
}

var _ sourcepool.Source = (*Source)(nil)

// New refuses any pool outside US regular, premarket and aftermarket.
func New(source Source, pools ...sourcepool.Pool) (*Source, error) {
	for _, pool := range pools {
		if !supported(pool) {
			return nil, fmt.Errorf("%w: %s", ErrPool, pool)
		}
	}
	return &source, nil
}

func supported(pool sourcepool.Pool) bool {
	switch pool {
	case sourcepool.PoolUSRegular, sourcepool.PoolUSPre, sourcepool.PoolUSPost:
		return true
	}
	return false
}

// Name implements sourcepool.Source.
func (s *Source) Name() string { return sourcepool.SourceAlpaca }

// Host implements sourcepool.Source. The data host serves real SIP data for
// both paper and live keys, so the source reads a live host.
func (s *Source) Host() sourcepool.Host { return sourcepool.HostLive }

// Pools implements sourcepool.Source.
func (s *Source) Pools() []sourcepool.Pool {
	return []sourcepool.Pool{sourcepool.PoolUSRegular, sourcepool.PoolUSPre, sourcepool.PoolUSPost}
}

// Budget implements sourcepool.Source.
func (s *Source) Budget() ratebudget.Provider {
	limit, endpoint := s.Limit, s.EndpointLimit
	if limit == (ratebudget.Limit{}) {
		limit = DefaultLimit
	}
	if endpoint == (ratebudget.Limit{}) {
		endpoint = DefaultEndpointLimit
	}
	return ratebudget.Provider{Name: "alpaca", AccountRef: "data-readonly", Limit: limit,
		Endpoints: []ratebudget.Endpoint{{Name: endpointName, Limit: endpoint}}}
}

// Key implements sourcepool.Source.
func (s *Source) Key(sourcepool.Item) (ratebudget.Key, error) {
	return ratebudget.Key{Provider: "alpaca", AccountRef: "data-readonly", Endpoint: endpointName}, nil
}

// cutoff is the latest end a returned bar may have.
func cutoff(now time.Time) time.Time { return now.Add(-SafetyDelay) }

// Fetch implements sourcepool.Source. Bars are closed minutes of the item's
// window that ended at or before now-15m, oldest first, labelled with the
// bar start.
func (s *Source) Fetch(ctx context.Context, item sourcepool.Item) sourcepool.Result {
	if !supported(item.Pool) {
		return sourcepool.Result{Err: ErrPool, Local: true}
	}
	if !s.Enabled {
		return sourcepool.Result{Err: ErrDisabled, Local: true}
	}
	if !symbolPattern.MatchString(item.Symbol) {
		return sourcepool.Result{Err: ErrSymbol, Local: true}
	}
	if !credentialOK(s.KeyID) || !credentialOK(s.Secret) {
		return sourcepool.Result{Err: ErrCredentials, Local: true}
	}
	clock := s.Clock
	if clock == nil {
		clock = time.Now
	}
	// One clock read fixes the cut for every page of the read.
	ready := cutoff(clock())
	end := item.To.UTC()
	if !end.Before(ready) {
		end = ready
	}
	if !item.From.UTC().Before(end) {
		// Nothing in the window has settled yet; send no request. Local keeps
		// the budget from recording a status-0 observation for a request
		// that was never sent.
		return sourcepool.Result{Local: true}
	}
	maxPages := s.MaxPages
	if maxPages <= 0 {
		maxPages = 20
	}
	var rows []sourcepool.Row
	var last sourcepool.Result
	pageToken := ""
	complete := false
	for page := 0; page < maxPages; page++ {
		pageRows, next, result := s.get(ctx, item, end, pageToken)
		last = result
		if result.Err != nil {
			return result
		}
		sourcepool.StampPageReceipt(pageRows, clock())
		rows = append(rows, pageRows...)
		if next == "" {
			complete = true
			break
		}
		pageToken = next
	}
	last.Incomplete = !complete
	bars, err := sourcepool.BuildBars(rows, sourcepool.LabelStart, sourcepool.Item{
		Pool: item.Pool, Symbol: item.Symbol, Venue: item.Venue, Class: item.Class, From: item.From.UTC(), To: end,
	}, s.Name(), ready, s.Calendar)
	if err != nil {
		return sourcepool.Result{StatusCode: last.StatusCode, Err: err}
	}
	last.Bars = bars
	return last
}

func credentialOK(value string) bool {
	return value != "" && !strings.ContainsAny(value, "\r\n")
}

// get sends one bars request under its own ratebudget slot.
func (s *Source) get(ctx context.Context, item sourcepool.Item, end time.Time, pageToken string) ([]sourcepool.Row, string, sourcepool.Result) {
	if err := sourcepool.AcquireRequest(ctx); err != nil {
		return nil, "", sourcepool.Result{Err: err, Local: true}
	}
	rows, next, result := s.send(ctx, item, end, pageToken)
	sourcepool.ObserveRequest(ctx, result)
	return rows, next, result
}

func (s *Source) send(ctx context.Context, item sourcepool.Item, end time.Time, pageToken string) ([]sourcepool.Row, string, sourcepool.Result) {
	path := barsPrefix + item.Symbol + barsSuffix
	target := guard.Target{Host: Host, Methods: map[string]string{path: http.MethodGet}, AllowQuery: true}
	query := url.Values{
		"timeframe":  {Timeframe},
		"start":      {item.From.UTC().Format(time.RFC3339)},
		"end":        {end.Format(time.RFC3339)},
		"limit":      {strconv.Itoa(pageLimit)},
		"adjustment": {Adjustment},
		"feed":       {Feed},
	}
	if pageToken != "" {
		query.Set("page_token", pageToken)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, BaseURL+path+"?"+query.Encode(), nil)
	if err != nil {
		return nil, "", sourcepool.Result{Err: sourcepool.ErrMalformed, Local: true}
	}
	request.Header.Set(keyHeader, s.KeyID)
	request.Header.Set(secretHdr, s.Secret)
	request.Header.Set("Accept", "application/json")
	response, err := guard.Do(s.HTTP, request, target)
	if err != nil {
		if errors.Is(err, guard.ErrRefused) {
			return nil, "", sourcepool.Result{Err: err, Local: true}
		}
		if ctx.Err() != nil {
			return nil, "", sourcepool.Result{Err: ctx.Err(), Local: true}
		}
		// The transport error text may echo the URL; it is not kept.
		return nil, "", sourcepool.Result{Err: ErrRefused}
	}
	defer response.Body.Close()
	result := sourcepool.Result{StatusCode: response.StatusCode}
	switch {
	case response.StatusCode == http.StatusTooManyRequests:
		result.RateLimited, result.Err = true, ErrRateLimited
		if seconds, err := strconv.Atoi(strings.TrimSpace(response.Header.Get("Retry-After"))); err == nil && seconds > 0 {
			result.RetryAfter = time.Duration(seconds) * time.Second
		}
		return nil, "", result
	case response.StatusCode == http.StatusUnauthorized || response.StatusCode == http.StatusForbidden:
		result.Err, result.Local = ErrCredentials, true
		return nil, "", result
	case response.StatusCode != http.StatusOK:
		result.Err = ErrRefused
		return nil, "", result
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, maxBody))
	if err != nil {
		result.Err = sourcepool.ErrMalformed
		return nil, "", result
	}
	rows, next, err := parseBars(data)
	if err != nil {
		result.Err = sourcepool.ErrMalformed
		return nil, "", result
	}
	return rows, next, result
}

// parseBars reads one bars page. An absent or null "bars" is an empty page;
// a row whose time is not a whole minute is malformed.
func parseBars(data []byte) ([]sourcepool.Row, string, error) {
	var envelope struct {
		Bars []struct {
			T string          `json:"t"`
			O json.RawMessage `json:"o"`
			H json.RawMessage `json:"h"`
			L json.RawMessage `json:"l"`
			C json.RawMessage `json:"c"`
			V json.RawMessage `json:"v"`
		} `json:"bars"`
		NextPageToken *string `json:"next_page_token"`
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	if err := dec.Decode(&envelope); err != nil {
		return nil, "", err
	}
	rows := make([]sourcepool.Row, 0, len(envelope.Bars))
	for _, bar := range envelope.Bars {
		at, err := time.Parse(time.RFC3339, bar.T)
		if err != nil || at.Second() != 0 || at.Nanosecond() != 0 {
			return nil, "", errors.New("bad bar time")
		}
		rows = append(rows, sourcepool.Row{At: at.UTC(), Open: number(bar.O), High: number(bar.H), Low: number(bar.L), Close: number(bar.C), Volume: number(bar.V)})
	}
	next := ""
	if envelope.NextPageToken != nil {
		next = *envelope.NextPageToken
	}
	return rows, next, nil
}

// number keeps a JSON number's exact text, or a JSON string's content, so a
// price is never rounded through float64.
func number(raw json.RawMessage) string {
	text := strings.TrimSpace(string(raw))
	if unquoted, err := strconv.Unquote(text); err == nil {
		return strings.TrimSpace(unquoted)
	}
	return text
}
