// Package kiwoomchart is the Kiwoom live read-only chart source of the source
// pool. It mirrors auto_trader's "Kiwoom Live Read-Only Market Data (Stage 1)"
// contract (docs/agent-contracts/broker-and-ledger-contracts.md and
// app/services/brokers/kiwoom/live_market_data.py) in Go:
//
//   - Default disabled: Source.Enabled is false unless the operator sets it,
//     and it is checked when a request is dispatched, not when the source is
//     built, so a source built directly cannot send while it is off.
//   - api-id allowlist: ka10080 (주식분봉차트조회) and ka10081 (주식일봉차트조회)
//     only, checked before any token or network work. This port is narrower
//     than the Python allowlist, which also admits the weekly and monthly
//     charts.
//   - Host and path pinned: https://api.kiwoom.com, POST /api/dostk/chart
//     (and /oauth2/token for the token issuer only), checked again on the
//     built request immediately before it is sent.
//   - Redirects are never followed, for the token request and the chart
//     request alike: this host also serves orders.
//   - No account number: no field, setting or environment name of this
//     package carries one. A static test fails the build if one appears.
//
// Prices are read unadjusted (upd_stkpc_tp=0), because an adjusted Kiwoom
// price does not match KIS to the tick (auto_trader 2026-08-03 measurement:
// rounding differences in the adjusted-price back-calculation). Kiwoom prefixes
// prices with a direction sign that is not a negation; the magnitude is used.
//
// The minute label (cntr_tm) is taken as the bar START, like KIS. That is
// not established by Kiwoom's documentation; the equivalence report's offset
// hint is what proves or refutes it.
package kiwoomchart

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/ratebudget"
	"github.com/mgh3326/fillwire/internal/sourcepool"
	"github.com/mgh3326/fillwire/internal/sourcepool/guard"
)

// Pinned destination and the two chart transactions.
const (
	Host      = "api.kiwoom.com"
	BaseURL   = "https://" + Host
	ChartPath = "/api/dostk/chart"
	TokenPath = "/oauth2/token"
	APIMinute = "ka10080"
	APIDaily  = "ka10081"

	minuteListKey = "stk_min_pole_chart_qry"
	dailyListKey  = "stk_dt_pole_chart_qry"
	// authRejectCode is Kiwoom's stale-token answer; the request is retried
	// once with a reissued token (auto_trader _AUTH_REJECT_RETURN_CODE).
	authRejectCode = 8005
)

var allowedAPIIDs = map[string]bool{APIMinute: true, APIDaily: true}

var chartTarget = guard.Target{Host: Host, Methods: map[string]string{ChartPath: http.MethodPost}}
var tokenTarget = guard.Target{Host: Host, Methods: map[string]string{TokenPath: http.MethodPost}}

// Default budget. Kiwoom's portal lists 5 requests per second per live TR
// (https://openapi.kiwoom.com/intro, checked by auto_trader 2026-11-10);
// the read-only contract keeps an operating pace of one request per 2 s, and
// the per-TR default matches it.
var (
	DefaultLimit         = ratebudget.Limit{Rate: 1, Burst: 1}
	DefaultEndpointLimit = ratebudget.Limit{Rate: 0.5, Burst: 1}
)

var (
	// ErrDisabled reports a dispatch while the source is off.
	ErrDisabled = errors.New("kiwoomchart: Kiwoom live market data is disabled")
	// ErrAPIID reports an api-id outside the chart allowlist.
	ErrAPIID = errors.New("kiwoomchart: api-id is not a read-only chart transaction")
	// ErrTokenUnavailable reports that no access token could be obtained.
	ErrTokenUnavailable = errors.New("kiwoomchart: access token unavailable")
	// ErrRefused reports a non-success answer.
	ErrRefused = errors.New("kiwoomchart: Kiwoom refused the read")
	// ErrRateLimited reports HTTP 429.
	ErrRateLimited = errors.New("kiwoomchart: Kiwoom rate limited the read")
)

// TokenSource returns a live access token. Reject, when set, is told which
// token Kiwoom refused so the next call reissues.
type TokenSource interface {
	Token(context.Context) (string, error)
	Reject(context.Context, string)
}

// Source reads Kiwoom live charts for the KRX regular pool.
type Source struct {
	// Enabled is the dispatch-time gate. False (the default) refuses every
	// request before a token is read.
	Enabled  bool
	Tokens   TokenSource
	HTTP     *http.Client
	Calendar *marketminute.Calendar
	Clock    func() time.Time
	// MaxPages bounds the cont-yn/next-key pages of one minute read. Zero
	// takes 3.
	MaxPages      int
	Limit         ratebudget.Limit
	EndpointLimit ratebudget.Limit
}

var _ sourcepool.Source = (*Source)(nil)

// Name implements sourcepool.Source.
func (s *Source) Name() string { return sourcepool.SourceKiwoom }

// Host implements sourcepool.Source.
func (s *Source) Host() sourcepool.Host { return sourcepool.HostLive }

// Pools implements sourcepool.Source. NXT is not declared: how ka10080
// addresses an NXT symbol is not established, and it is not part of the
// read-only contract.
func (s *Source) Pools() []sourcepool.Pool { return []sourcepool.Pool{sourcepool.PoolKRXRegular} }

// Budget implements sourcepool.Source.
func (s *Source) Budget() ratebudget.Provider {
	limit, endpoint := s.Limit, s.EndpointLimit
	if limit == (ratebudget.Limit{}) {
		limit = DefaultLimit
	}
	if endpoint == (ratebudget.Limit{}) {
		endpoint = DefaultEndpointLimit
	}
	return ratebudget.Provider{Name: "kiwoom", AccountRef: "live-readonly", Limit: limit, Endpoints: []ratebudget.Endpoint{
		{Name: APIMinute + "|" + ChartPath, Limit: endpoint},
		{Name: APIDaily + "|" + ChartPath, Limit: endpoint},
	}}
}

// Key implements sourcepool.Source.
func (s *Source) Key(sourcepool.Item) (ratebudget.Key, error) {
	return ratebudget.Key{Provider: "kiwoom", AccountRef: "live-readonly", Endpoint: APIMinute + "|" + ChartPath}, nil
}

// Fetch implements sourcepool.Source with ka10080, tic_scope 1, unadjusted.
func (s *Source) Fetch(ctx context.Context, item sourcepool.Item) sourcepool.Result {
	if !sourcepool.Serves(s, item.Pool) {
		return sourcepool.Result{Err: fmt.Errorf("%w: Kiwoom does not serve %s", sourcepool.ErrConfig, item.Pool), Local: true}
	}
	clock := s.Clock
	if clock == nil {
		clock = time.Now
	}
	observedBefore := clock()
	baseDate := item.To.Add(-time.Nanosecond).In(kst.Zone).Format("20060102")
	body := map[string]string{"stk_cd": item.Symbol, "tic_scope": "1", "upd_stkpc_tp": "0", "base_dt": baseDate}
	maxPages := s.MaxPages
	if maxPages <= 0 {
		maxPages = 3
	}
	var rows []sourcepool.Row
	contYN, nextKey := "", ""
	var last sourcepool.Result
	covered := false
	for page := 0; page < maxPages && !covered; page++ {
		payload, cont, next, result := s.post(ctx, APIMinute, body, contYN, nextKey)
		last = result
		if result.Err != nil {
			return result
		}
		pageRows, oldest, err := minuteRows(payload)
		if err != nil {
			return sourcepool.Result{StatusCode: result.StatusCode, Err: err}
		}
		rows = append(rows, pageRows...)
		covered = len(pageRows) == 0 || !oldest.After(item.From) || cont != "Y" || next == ""
		contYN, nextKey = "Y", next
	}
	// Stopping at MaxPages with more pages to read leaves the window's start
	// unread.
	last.Incomplete = !covered
	bars, err := sourcepool.BuildBars(rows, sourcepool.LabelStart, item, s.Name(), observedBefore, s.Calendar)
	if err != nil {
		return sourcepool.Result{StatusCode: last.StatusCode, Err: err}
	}
	last.Bars = bars
	return last
}

// DailyRow is one ka10081 row, unadjusted, with the direction sign removed.
type DailyRow struct {
	Date   string `json:"date"`
	Open   string `json:"open"`
	High   string `json:"high"`
	Low    string `json:"low"`
	Close  string `json:"close"`
	Volume string `json:"volume"`
}

// Daily reads one ka10081 page ending at baseDate (YYYYMMDD), newest first as
// Kiwoom returns it. It is for the chart API's daily fill (hk 7490).
func (s *Source) Daily(ctx context.Context, symbol, baseDate string) ([]DailyRow, sourcepool.Result) {
	payload, _, _, result := s.post(ctx, APIDaily, map[string]string{"stk_cd": symbol, "base_dt": baseDate, "upd_stkpc_tp": "0"}, "", "")
	if result.Err != nil {
		return nil, result
	}
	raw, ok := payload[dailyListKey].([]any)
	if !ok {
		return nil, sourcepool.Result{StatusCode: result.StatusCode, Err: sourcepool.ErrMalformed}
	}
	out := make([]DailyRow, 0, len(raw))
	for _, entry := range raw {
		row, ok := entry.(map[string]any)
		if !ok {
			return nil, sourcepool.Result{StatusCode: result.StatusCode, Err: sourcepool.ErrMalformed}
		}
		if blankRow(row) {
			continue
		}
		daily := DailyRow{Date: text(row["dt"]), Open: magnitude(row["open_pric"]), High: magnitude(row["high_pric"]), Low: magnitude(row["low_pric"]), Close: magnitude(row["cur_prc"]), Volume: magnitude(row["trde_qty"])}
		if len(daily.Date) != 8 {
			return nil, sourcepool.Result{StatusCode: result.StatusCode, Err: sourcepool.ErrMalformed}
		}
		out = append(out, daily)
	}
	return out, result
}

// post sends one chart request after every guard. It returns the decoded
// payload and the continuation headers.
func (s *Source) post(ctx context.Context, apiID string, body map[string]string, contYN, nextKey string) (map[string]any, string, string, sourcepool.Result) {
	if !s.Enabled {
		return nil, "", "", sourcepool.Result{Err: ErrDisabled, Local: true}
	}
	if !allowedAPIIDs[apiID] {
		return nil, "", "", sourcepool.Result{Err: ErrAPIID, Local: true}
	}
	if s.Tokens == nil {
		return nil, "", "", sourcepool.Result{Err: ErrTokenUnavailable, Local: true}
	}
	encoded, err := json.Marshal(body)
	if err != nil {
		return nil, "", "", sourcepool.Result{Err: sourcepool.ErrMalformed, Local: true}
	}
	for attempt := range 2 {
		token, err := s.Tokens.Token(ctx)
		if err != nil || token == "" || strings.ContainsAny(token, "\r\n") {
			return nil, "", "", sourcepool.Result{Err: ErrTokenUnavailable, Local: true}
		}
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, BaseURL+ChartPath, bytes.NewReader(encoded))
		if err != nil {
			return nil, "", "", sourcepool.Result{Err: sourcepool.ErrMalformed, Local: true}
		}
		request.Header.Set("authorization", "Bearer "+token)
		request.Header.Set("api-id", apiID)
		request.Header.Set("Content-Type", "application/json;charset=UTF-8")
		if contYN != "" {
			request.Header.Set("cont-yn", contYN)
		}
		if nextKey != "" {
			request.Header.Set("next-key", nextKey)
		}
		// Every chart request, a continuation page or a token retry
		// included, takes its own ratebudget slot.
		if err := sourcepool.AcquireRequest(ctx); err != nil {
			return nil, "", "", sourcepool.Result{Err: err, Local: true}
		}
		response, err := guard.Do(s.HTTP, request, chartTarget)
		if err != nil {
			failed := sourcepool.Result{Err: ErrRefused}
			switch {
			case errors.Is(err, guard.ErrRefused):
				failed = sourcepool.Result{Err: err, Local: true}
			case ctx.Err() != nil:
				failed = sourcepool.Result{Err: ctx.Err(), Local: true}
			}
			sourcepool.ObserveRequest(ctx, failed)
			return nil, "", "", failed
		}
		payload, result := decode(response)
		sourcepool.ObserveRequest(ctx, result)
		cont, next := response.Header.Get("cont-yn"), response.Header.Get("next-key")
		if result.Err != nil {
			return nil, "", "", result
		}
		code, ok := returnCode(payload)
		if !ok {
			return nil, "", "", sourcepool.Result{StatusCode: result.StatusCode, Err: sourcepool.ErrMalformed}
		}
		if code == authRejectCode {
			s.Tokens.Reject(ctx, token)
			if attempt == 0 {
				continue
			}
			return nil, "", "", sourcepool.Result{StatusCode: result.StatusCode, Err: ErrTokenUnavailable, Local: true}
		}
		if code != 0 {
			return nil, "", "", sourcepool.Result{StatusCode: result.StatusCode, Err: ErrRefused}
		}
		return payload, cont, next, result
	}
	return nil, "", "", sourcepool.Result{Err: ErrTokenUnavailable, Local: true}
}

func decode(response *http.Response) (map[string]any, sourcepool.Result) {
	defer response.Body.Close()
	result := sourcepool.Result{StatusCode: response.StatusCode}
	if response.StatusCode == http.StatusTooManyRequests {
		result.RateLimited = true
		result.Err = ErrRateLimited
		if seconds, err := strconv.Atoi(strings.TrimSpace(response.Header.Get("Retry-After"))); err == nil && seconds > 0 {
			result.RetryAfter = time.Duration(seconds) * time.Second
		}
		return nil, result
	}
	if response.StatusCode != http.StatusOK {
		result.Err = ErrRefused
		return nil, result
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, 4<<20))
	if err != nil {
		result.Err = sourcepool.ErrMalformed
		return nil, result
	}
	var payload map[string]any
	if json.Unmarshal(data, &payload) != nil || payload == nil {
		result.Err = sourcepool.ErrMalformed
		return nil, result
	}
	return payload, result
}

func returnCode(payload map[string]any) (int, bool) {
	switch value := payload["return_code"].(type) {
	case nil:
		return 0, true
	case float64:
		return int(value), true
	case string:
		code, err := strconv.Atoi(strings.TrimSpace(value))
		return code, err == nil
	default:
		return 0, false
	}
}

// minuteRows parses one ka10080 page and returns the oldest row's time.
func minuteRows(payload map[string]any) ([]sourcepool.Row, time.Time, error) {
	raw, ok := payload[minuteListKey].([]any)
	if !ok {
		return nil, time.Time{}, sourcepool.ErrMalformed
	}
	rows := make([]sourcepool.Row, 0, len(raw))
	var oldest time.Time
	for _, entry := range raw {
		row, ok := entry.(map[string]any)
		if !ok {
			return nil, time.Time{}, sourcepool.ErrMalformed
		}
		if blankRow(row) {
			continue // Kiwoom answers an empty chart with one blank row
		}
		label := text(row["cntr_tm"])
		at, err := time.ParseInLocation("200601021504", firstN(label, 12), kst.Zone)
		if err != nil || len(label) < 12 {
			return nil, time.Time{}, sourcepool.ErrMalformed
		}
		at = at.UTC()
		rows = append(rows, sourcepool.Row{At: at, Open: magnitude(row["open_pric"]), High: magnitude(row["high_pric"]), Low: magnitude(row["low_pric"]), Close: magnitude(row["cur_prc"]), Volume: magnitude(row["trde_qty"])})
		if oldest.IsZero() || at.Before(oldest) {
			oldest = at
		}
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].At.Before(rows[j].At) })
	return rows, oldest, nil
}

func blankRow(row map[string]any) bool {
	for _, value := range row {
		if strings.TrimSpace(text(value)) != "" {
			return false
		}
	}
	return true
}

func firstN(raw string, n int) string {
	if len(raw) < n {
		return raw
	}
	return raw[:n]
}

func text(value any) string {
	switch typed := value.(type) {
	case string:
		return strings.TrimSpace(typed)
	case float64:
		return strconv.FormatFloat(typed, 'f', -1, 64)
	default:
		return ""
	}
}

// magnitude drops Kiwoom's direction sign: "-78800" is a price of 78800
// that fell, not a negative price (auto_trader chart_compare).
func magnitude(value any) string {
	raw := text(value)
	return strings.TrimLeft(raw, "+-")
}

// Credentials are the live app key and secret, and nothing else.
type Credentials struct {
	AppKey    string
	AppSecret string
}

// Issuer issues and caches a live access token through au10001. It keeps the
// token in memory only and never puts a credential or token in an error.
type Issuer struct {
	Credentials Credentials
	HTTP        *http.Client
	Now         func() time.Time

	mu      sync.Mutex
	token   string
	expires time.Time
}

// Token returns the cached token or issues one.
func (i *Issuer) Token(ctx context.Context) (string, error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	now := time.Now
	if i.Now != nil {
		now = i.Now
	}
	if i.token != "" && now().Add(30*time.Second).Before(i.expires) {
		return i.token, nil
	}
	if strings.TrimSpace(i.Credentials.AppKey) == "" || strings.TrimSpace(i.Credentials.AppSecret) == "" {
		return "", ErrTokenUnavailable
	}
	body, _ := json.Marshal(map[string]string{"grant_type": "client_credentials", "appkey": i.Credentials.AppKey, "secretkey": i.Credentials.AppSecret})
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, BaseURL+TokenPath, bytes.NewReader(body))
	if err != nil {
		return "", ErrTokenUnavailable
	}
	request.Header.Set("Content-Type", "application/json;charset=UTF-8")
	response, err := guard.Do(i.HTTP, request, tokenTarget)
	if err != nil {
		return "", ErrTokenUnavailable
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return "", ErrTokenUnavailable
	}
	var parsed struct {
		Token      string `json:"token"`
		ExpiresDT  string `json:"expires_dt"`
		ReturnCode *int   `json:"return_code"`
	}
	if json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(&parsed) != nil || strings.TrimSpace(parsed.Token) == "" || (parsed.ReturnCode != nil && *parsed.ReturnCode != 0) {
		return "", ErrTokenUnavailable
	}
	expires, err := time.ParseInLocation("20060102150405", parsed.ExpiresDT, kst.Zone)
	if err != nil {
		expires = now().Add(time.Hour)
	}
	i.token, i.expires = parsed.Token, expires
	return i.token, nil
}

// Reject drops the cached token when it is the one Kiwoom refused.
func (i *Issuer) Reject(_ context.Context, token string) {
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.token == token {
		i.token = ""
	}
}
