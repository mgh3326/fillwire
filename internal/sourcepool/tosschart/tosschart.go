// Package tosschart is the Toss Securities candle source of the source pool,
// for the US regular pool only. It reads GET
// /api/v1/candles?interval=1m on the pinned Host (rate group
// MARKET_DATA_CHART), the route and shape auto_trader's
// app/services/brokers/toss/client.py minute_candles and dto.py
// parse_minute_candle_page use: result.candles rows with timestamp,
// openPrice, highPrice, lowPrice, closePrice, volume and currency, newest
// first, paged backwards by nextBefore. A Toss 1m timestamp is the bar END
// (dto.TossMinuteCandle), so the bar start is one minute earlier.
//
// Toss is not declared for the KR pools (the operator's rule: Toss serves US
// only) nor for the US day pool: whether its candles separate the day-market
// venue is not established.
// Prices are read with adjusted=false.
package tosschart

import (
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

// Pinned destination. This file is one of internal/quote's tossRESTFiles
// (auto_trader decision/2026-11-30/fillwire-toss-rest-allowed): GET market
// data only, the token from the token manager, nothing that issues a token or
// reaches an account or order.
const (
	Host        = "openapi.tossinvest.com"
	BaseURL     = "https://" + Host
	CandlesPath = "/api/v1/candles"
	maxCount    = 200
)

var candlesTarget = guard.Target{Host: Host, Methods: map[string]string{CandlesPath: http.MethodGet}, AllowQuery: true}

// symbolPattern is auto_trader's Toss symbol charset; an all-dot or
// all-hyphen value is refused too.
var symbolPattern = regexp.MustCompile(`^[A-Za-z0-9.\-]{1,32}$`)

// Default budget: the MARKET_DATA_CHART group limit is reported by Toss in
// response headers and not published as a number; two per second.
var (
	DefaultLimit         = ratebudget.Limit{Rate: 2, Burst: 2}
	DefaultEndpointLimit = ratebudget.Limit{Rate: 2, Burst: 2}
)

var (
	ErrDisabled         = errors.New("tosschart: Toss candles are disabled")
	ErrPool             = errors.New("tosschart: Toss serves the US regular pool only")
	ErrSymbol           = errors.New("tosschart: symbol is not a Toss symbol")
	ErrTokenUnavailable = errors.New("tosschart: access token unavailable")
	ErrRefused          = errors.New("tosschart: Toss refused the read")
	ErrRateLimited      = errors.New("tosschart: Toss rate limited the read")
)

// TokenSource returns a Toss access token (gatewayd fetch or a Redis read).
type TokenSource func(context.Context) (string, error)

// Source reads Toss one-minute candles.
type Source struct {
	Enabled  bool
	Token    TokenSource
	HTTP     *http.Client
	Calendar *marketminute.Calendar
	Clock    func() time.Time
	// MaxPages bounds the nextBefore pages of one read. Zero takes 3.
	MaxPages      int
	Limit         ratebudget.Limit
	EndpointLimit ratebudget.Limit
}

var _ sourcepool.Source = (*Source)(nil)

// New refuses any pool but US regular, so a Toss source can never be built
// for a KR pool.
func New(source Source, pools ...sourcepool.Pool) (*Source, error) {
	for _, pool := range pools {
		if pool != sourcepool.PoolUSRegular {
			return nil, fmt.Errorf("%w: %s", ErrPool, pool)
		}
	}
	return &source, nil
}

// Name implements sourcepool.Source.
func (s *Source) Name() string { return sourcepool.SourceToss }

// Host implements sourcepool.Source.
func (s *Source) Host() sourcepool.Host { return sourcepool.HostLive }

// Pools implements sourcepool.Source.
func (s *Source) Pools() []sourcepool.Pool { return []sourcepool.Pool{sourcepool.PoolUSRegular} }

const endpointName = "MARKET_DATA_CHART|" + CandlesPath

// Budget implements sourcepool.Source.
func (s *Source) Budget() ratebudget.Provider {
	limit, endpoint := s.Limit, s.EndpointLimit
	if limit == (ratebudget.Limit{}) {
		limit = DefaultLimit
	}
	if endpoint == (ratebudget.Limit{}) {
		endpoint = DefaultEndpointLimit
	}
	return ratebudget.Provider{Name: "toss", AccountRef: "live-readonly", Limit: limit, Endpoints: []ratebudget.Endpoint{{Name: endpointName, Limit: endpoint}}}
}

// Key implements sourcepool.Source.
func (s *Source) Key(sourcepool.Item) (ratebudget.Key, error) {
	return ratebudget.Key{Provider: "toss", AccountRef: "live-readonly", Endpoint: endpointName}, nil
}

// Fetch implements sourcepool.Source.
func (s *Source) Fetch(ctx context.Context, item sourcepool.Item) sourcepool.Result {
	if item.Pool != sourcepool.PoolUSRegular {
		return sourcepool.Result{Err: ErrPool, Local: true}
	}
	if !s.Enabled {
		return sourcepool.Result{Err: ErrDisabled, Local: true}
	}
	if !symbolPattern.MatchString(item.Symbol) || strings.Trim(item.Symbol, ".-") == "" {
		return sourcepool.Result{Err: ErrSymbol, Local: true}
	}
	if s.Token == nil {
		return sourcepool.Result{Err: ErrTokenUnavailable, Local: true}
	}
	clock := s.Clock
	if clock == nil {
		clock = time.Now
	}
	observedBefore := clock()
	maxPages := s.MaxPages
	if maxPages <= 0 {
		maxPages = 3
	}
	// before is inclusive and names a bar END. A bar starting before To
	// ends at most at To rounded up to the minute, so a To inside a minute
	// still reaches that minute's bar; BuildBars then filters the starts
	// against the original window.
	end := item.To.UTC()
	if rounded := end.Truncate(time.Minute); !rounded.Equal(end) {
		end = rounded.Add(time.Minute)
	}
	before := end.Format(time.RFC3339)
	var rows []sourcepool.Row
	var last sourcepool.Result
	covered := false
	for page := 0; page < maxPages && !covered; page++ {
		pageRows, next, result := s.get(ctx, item.Symbol, before)
		last = result
		if result.Err != nil {
			return result
		}
		sourcepool.StampPageReceipt(pageRows, clock())
		sourcepool.RecordHistoryPage(ctx, pageRows, sourcepool.LabelEnd, item)
		rows = append(rows, pageRows...)
		// Rows are newest first; the last one ends earliest. A bar ending at
		// or before From+1m starts at or before From.
		covered = len(pageRows) == 0 || next == "" || !pageRows[len(pageRows)-1].At.After(item.From.Add(time.Minute))
		before = next
	}
	last.Incomplete = !covered
	bars, err := sourcepool.BuildBars(rows, sourcepool.LabelEnd, item, s.Name(), observedBefore, s.Calendar)
	if err != nil {
		return sourcepool.Result{StatusCode: last.StatusCode, Err: err}
	}
	last.Bars = bars
	return last
}

// get sends one candles request under its own ratebudget slot: every page
// of a read is paced and observed on its own.
func (s *Source) get(ctx context.Context, symbol, before string) ([]sourcepool.Row, string, sourcepool.Result) {
	if err := sourcepool.AcquireRequest(ctx); err != nil {
		return nil, "", sourcepool.Result{Err: err, Local: true}
	}
	rows, next, result := s.send(ctx, symbol, before)
	sourcepool.ObserveRequest(ctx, result)
	return rows, next, result
}

func (s *Source) send(ctx context.Context, symbol, before string) ([]sourcepool.Row, string, sourcepool.Result) {
	token, err := s.Token(ctx)
	if err != nil || token == "" || strings.ContainsAny(token, "\r\n") {
		return nil, "", sourcepool.Result{Err: ErrTokenUnavailable, Local: true}
	}
	query := url.Values{"symbol": {symbol}, "interval": {"1m"}, "count": {strconv.Itoa(maxCount)}, "adjusted": {"false"}, "before": {before}}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, BaseURL+CandlesPath+"?"+query.Encode(), nil)
	if err != nil {
		return nil, "", sourcepool.Result{Err: sourcepool.ErrMalformed, Local: true}
	}
	request.Header.Set("Authorization", "Bearer "+token)
	response, err := guard.Do(s.HTTP, request, candlesTarget)
	if err != nil {
		if errors.Is(err, guard.ErrRefused) {
			return nil, "", sourcepool.Result{Err: err, Local: true}
		}
		if ctx.Err() != nil {
			return nil, "", sourcepool.Result{Err: ctx.Err(), Local: true}
		}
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
	case response.StatusCode == http.StatusUnauthorized:
		result.Err, result.Local = ErrTokenUnavailable, true
		return nil, "", result
	case response.StatusCode != http.StatusOK:
		result.Err = ErrRefused
		return nil, "", result
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, 4<<20))
	if err != nil {
		result.Err = sourcepool.ErrMalformed
		return nil, "", result
	}
	var envelope struct {
		Result *struct {
			Candles []struct {
				Timestamp  string          `json:"timestamp"`
				OpenPrice  json.RawMessage `json:"openPrice"`
				HighPrice  json.RawMessage `json:"highPrice"`
				LowPrice   json.RawMessage `json:"lowPrice"`
				ClosePrice json.RawMessage `json:"closePrice"`
				Volume     json.RawMessage `json:"volume"`
			} `json:"candles"`
			NextBefore *string `json:"nextBefore"`
		} `json:"result"`
	}
	if json.Unmarshal(data, &envelope) != nil || envelope.Result == nil {
		result.Err = sourcepool.ErrMalformed
		return nil, "", result
	}
	rows := make([]sourcepool.Row, 0, len(envelope.Result.Candles))
	for _, candle := range envelope.Result.Candles {
		at, err := time.Parse(time.RFC3339, candle.Timestamp)
		if err != nil || at.Second() != 0 || at.Nanosecond() != 0 {
			result.Err = sourcepool.ErrMalformed
			return nil, "", result
		}
		rows = append(rows, sourcepool.Row{At: at.UTC(), Open: number(candle.OpenPrice), High: number(candle.HighPrice), Low: number(candle.LowPrice), Close: number(candle.ClosePrice), Volume: number(candle.Volume)})
	}
	next := ""
	if envelope.Result.NextBefore != nil {
		next = *envelope.Result.NextBefore
	}
	return rows, next, result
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
