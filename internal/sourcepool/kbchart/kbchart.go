// Package kbchart is the KB Securities chart source of the source pool:
// read-only market data, no account or order endpoint.
//
// Sources (KB증권 Open API portal, read 2026-11-30):
//
//   - Developer guide, https://openapi.kbsec.com/guide_b2c: the service URL
//     is https://developer.kbsec.com:32484 (운영 환경); requests and answers
//     are JSON; a token comes from POST /oauth2/token with appKey, appSecret
//     and grantType=client_credentials and answers access_token, token_type
//     and expires_in; API calls are POST /api/v1/<tr> with
//     "Authorization: Bearer <token>" and a {"dataHeader", "dataBody"} body.
//   - API catalog, https://openapi.kbsec.com/apidoc_b2c, 국내주식 > 기본시세 >
//     통합차트 (IVS11560): catalog access URL /api/v1/ivs11560. Request body
//     info_ccd (1 원주가, 2 수정주가), mkt_clsf (0 KOSPI, 1 KOSDAQ),
//     chrt_clsf (D 일, W 주, M 월, Y 년, B 분봉, T 틱), minute_tck_indx (분·틱·
//     일 주기), is_cd (종목코드), inq_clsf (1 날짜로 조회, 2 데이터수로 조회),
//     strt_dy (시작일), inq_cnt (조회건수, 4 digits). Answer dataHeader
//     resultCode (200 성공, 9999 실패) and processFlag (A 성공, B 실패);
//     dataBody.out2 rows dt (일자), tm (시간), opn_prc_p2, hgh_prc_p2,
//     lw_prc_p2, cls_prc_p2 (시가·고가·저가·종가, space padded), vlm (거래량),
//     dl_tw_amt (거래대금). The catalog page does not state the HTTP method;
//     POST is taken from the guide's call convention.
//
// What the documents do not settle, and this adapter therefore treats as
// unverified until an equivalence run against KIS proves it: whether tm is
// the bar's start or end (taken as start), the request rate limit (a
// conservative default below), and how many rows one minute request returns.
// The chart does not distinguish NXT, so KB declares the KRX regular pool
// only. Prices are read unadjusted (info_ccd=1).
package kbchart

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

// Pinned destination.
const (
	Host      = "developer.kbsec.com:32484"
	BaseURL   = "https://" + Host
	TokenPath = "/oauth2/token"
	ChartPath = "/api/v1/ivs11560"
	ChartTR   = "IVS11560"

	// Credential environment names. Values are read only by
	// CredentialsFromEnv and never logged.
	AppKeyEnv    = "KB_APP_KEY"
	AppSecretEnv = "KB_APP_SECRET"
)

var chartTarget = guard.Target{Host: Host, Methods: map[string]string{ChartPath: http.MethodPost}}
var tokenTarget = guard.Target{Host: Host, Methods: map[string]string{TokenPath: http.MethodPost}}

// Default budget. KB publishes no rate for IVS11560; one request per second
// is a guess kept deliberately low.
var (
	DefaultLimit         = ratebudget.Limit{Rate: 1, Burst: 1}
	DefaultEndpointLimit = ratebudget.Limit{Rate: 1, Burst: 1}
)

var (
	ErrDisabled         = errors.New("kbchart: KB market data is disabled")
	ErrTokenUnavailable = errors.New("kbchart: access token unavailable")
	ErrRefused          = errors.New("kbchart: KB refused the read")
	ErrRateLimited      = errors.New("kbchart: KB rate limited the read")
	ErrClass            = errors.New("kbchart: item class must be kospi or kosdaq")
)

// Credentials are the KB app key and secret.
type Credentials struct {
	AppKey    string
	AppSecret string
}

// CredentialsFromEnv reads KB_APP_KEY and KB_APP_SECRET through getenv. A
// missing value is an error naming the variable, never its value.
func CredentialsFromEnv(getenv func(string) string) (Credentials, error) {
	credentials := Credentials{AppKey: strings.TrimSpace(getenv(AppKeyEnv)), AppSecret: strings.TrimSpace(getenv(AppSecretEnv))}
	var missing []string
	if credentials.AppKey == "" {
		missing = append(missing, AppKeyEnv)
	}
	if credentials.AppSecret == "" {
		missing = append(missing, AppSecretEnv)
	}
	if len(missing) > 0 {
		return Credentials{}, fmt.Errorf("kbchart: %s not set", strings.Join(missing, " and "))
	}
	return credentials, nil
}

// TokenSource returns a KB access token; Reject drops a refused one.
type TokenSource interface {
	Token(context.Context) (string, error)
	Reject(context.Context, string)
}

// Source reads KB minute charts for the KRX regular pool.
type Source struct {
	// Enabled is the dispatch-time gate, false by default.
	Enabled  bool
	Tokens   TokenSource
	HTTP     *http.Client
	Calendar *marketminute.Calendar
	Clock    func() time.Time
	// IPAddr and MACAddr fill the dataHeader the guide's sample carries.
	IPAddr  string
	MACAddr string
	// Count is inq_cnt for one request. Zero takes 400.
	Count         int
	Limit         ratebudget.Limit
	EndpointLimit ratebudget.Limit
}

var _ sourcepool.Source = (*Source)(nil)

// Name implements sourcepool.Source.
func (s *Source) Name() string { return sourcepool.SourceKB }

// Host implements sourcepool.Source.
func (s *Source) Host() sourcepool.Host { return sourcepool.HostLive }

// Pools implements sourcepool.Source.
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
	return ratebudget.Provider{Name: "kb", AccountRef: "live-readonly", Limit: limit, Endpoints: []ratebudget.Endpoint{{Name: ChartTR + "|" + ChartPath, Limit: endpoint}}}
}

// Key implements sourcepool.Source.
func (s *Source) Key(sourcepool.Item) (ratebudget.Key, error) {
	return ratebudget.Key{Provider: "kb", AccountRef: "live-readonly", Endpoint: ChartTR + "|" + ChartPath}, nil
}

func marketClass(class string) (string, error) {
	switch class {
	case "kospi":
		return "0", nil
	case "kosdaq":
		return "1", nil
	default:
		return "", ErrClass
	}
}

// Fetch implements sourcepool.Source: one IVS11560 minute request
// (chrt_clsf B, one-minute period, unadjusted) from the window's KST date.
func (s *Source) Fetch(ctx context.Context, item sourcepool.Item) sourcepool.Result {
	if !sourcepool.Serves(s, item.Pool) {
		return sourcepool.Result{Err: fmt.Errorf("%w: KB does not serve %s", sourcepool.ErrConfig, item.Pool), Local: true}
	}
	class, err := marketClass(item.Class)
	if err != nil {
		return sourcepool.Result{Err: err, Local: true}
	}
	clock := s.Clock
	if clock == nil {
		clock = time.Now
	}
	observedBefore := clock()
	count := s.Count
	if count <= 0 {
		count = 400
	}
	body := map[string]string{
		"info_ccd": "1", "mkt_clsf": class, "chrt_clsf": "B", "minute_tck_indx": "1",
		"is_cd": item.Symbol, "inq_clsf": "1", "strt_dy": item.From.In(kst.Zone).Format("20060102"),
		"inq_cnt": fmt.Sprintf("%04d", min(count, 9999)),
	}
	out2, result := s.post(ctx, body)
	if result.Err != nil {
		return result
	}
	rows := make([]sourcepool.Row, 0, len(out2))
	for _, raw := range out2 {
		date, clockText := text(raw["dt"]), text(raw["tm"])
		if len(date) != 8 || len(clockText) < 4 {
			return sourcepool.Result{StatusCode: result.StatusCode, Err: sourcepool.ErrMalformed}
		}
		at, err := time.ParseInLocation("200601021504", date+clockText[:4], kst.Zone)
		if err != nil {
			return sourcepool.Result{StatusCode: result.StatusCode, Err: sourcepool.ErrMalformed}
		}
		rows = append(rows, sourcepool.Row{At: at.UTC(), Open: text(raw["opn_prc_p2"]), High: text(raw["hgh_prc_p2"]), Low: text(raw["lw_prc_p2"]), Close: text(raw["cls_prc_p2"]), Volume: text(raw["vlm"])})
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].At.Before(rows[j].At) })
	// A full page whose oldest row starts after From may have been cut short.
	result.Incomplete = len(rows) >= min(count, 9999) && len(rows) > 0 && rows[0].At.After(item.From)
	bars, err := sourcepool.BuildBars(rows, sourcepool.LabelStart, item, s.Name(), observedBefore, s.Calendar)
	if err != nil {
		return sourcepool.Result{StatusCode: result.StatusCode, Err: err}
	}
	result.Bars = bars
	return result
}

// DailyRow is one IVS11560 daily row, unadjusted.
type DailyRow struct {
	Date   string `json:"date"`
	Open   string `json:"open"`
	High   string `json:"high"`
	Low    string `json:"low"`
	Close  string `json:"close"`
	Volume string `json:"volume"`
}

// Daily reads daily rows (chrt_clsf D) from startDate (YYYYMMDD), for the
// chart API's daily fill (hk 7490). class is "kospi" or "kosdaq".
func (s *Source) Daily(ctx context.Context, symbol, class, startDate string, count int) ([]DailyRow, sourcepool.Result) {
	code, err := marketClass(class)
	if err != nil {
		return nil, sourcepool.Result{Err: err, Local: true}
	}
	if count <= 0 || count > 9999 {
		count = 100
	}
	out2, result := s.post(ctx, map[string]string{
		"info_ccd": "1", "mkt_clsf": code, "chrt_clsf": "D", "minute_tck_indx": "1",
		"is_cd": symbol, "inq_clsf": "1", "strt_dy": startDate, "inq_cnt": fmt.Sprintf("%04d", count),
	})
	if result.Err != nil {
		return nil, result
	}
	out := make([]DailyRow, 0, len(out2))
	for _, raw := range out2 {
		row := DailyRow{Date: text(raw["dt"]), Open: text(raw["opn_prc_p2"]), High: text(raw["hgh_prc_p2"]), Low: text(raw["lw_prc_p2"]), Close: text(raw["cls_prc_p2"]), Volume: text(raw["vlm"])}
		if len(row.Date) != 8 {
			return nil, sourcepool.Result{StatusCode: result.StatusCode, Err: sourcepool.ErrMalformed}
		}
		out = append(out, row)
	}
	return out, result
}

// post sends one IVS11560 request after every guard and returns out2.
func (s *Source) post(ctx context.Context, body map[string]string) ([]map[string]any, sourcepool.Result) {
	if !s.Enabled {
		return nil, sourcepool.Result{Err: ErrDisabled, Local: true}
	}
	if s.Tokens == nil {
		return nil, sourcepool.Result{Err: ErrTokenUnavailable, Local: true}
	}
	encoded, err := json.Marshal(map[string]any{
		"dataHeader": map[string]string{"ipAddr": s.IPAddr, "macAddr": s.MACAddr},
		"dataBody":   body,
	})
	if err != nil {
		return nil, sourcepool.Result{Err: sourcepool.ErrMalformed, Local: true}
	}
	for attempt := range 2 {
		token, err := s.Tokens.Token(ctx)
		if err != nil || token == "" || strings.ContainsAny(token, "\r\n") {
			return nil, sourcepool.Result{Err: ErrTokenUnavailable, Local: true}
		}
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, BaseURL+ChartPath, bytes.NewReader(encoded))
		if err != nil {
			return nil, sourcepool.Result{Err: sourcepool.ErrMalformed, Local: true}
		}
		request.Header.Set("Authorization", "Bearer "+token)
		request.Header.Set("Content-Type", "application/json")
		// Every request, a token retry included, takes its own slot.
		if err := sourcepool.AcquireRequest(ctx); err != nil {
			return nil, sourcepool.Result{Err: err, Local: true}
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
			return nil, failed
		}
		if response.StatusCode == http.StatusUnauthorized && attempt == 0 {
			response.Body.Close()
			sourcepool.ObserveRequest(ctx, sourcepool.Result{StatusCode: response.StatusCode, Local: true})
			s.Tokens.Reject(ctx, token)
			continue
		}
		rows, result := decode(response)
		sourcepool.ObserveRequest(ctx, result)
		return rows, result
	}
	return nil, sourcepool.Result{Err: ErrTokenUnavailable, Local: true}
}

func decode(response *http.Response) ([]map[string]any, sourcepool.Result) {
	defer response.Body.Close()
	result := sourcepool.Result{StatusCode: response.StatusCode}
	switch {
	case response.StatusCode == http.StatusTooManyRequests:
		result.RateLimited, result.Err = true, ErrRateLimited
		if seconds, err := strconv.Atoi(strings.TrimSpace(response.Header.Get("Retry-After"))); err == nil && seconds > 0 {
			result.RetryAfter = time.Duration(seconds) * time.Second
		}
		return nil, result
	case response.StatusCode != http.StatusOK:
		result.Err = ErrRefused
		return nil, result
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, 4<<20))
	if err != nil {
		result.Err = sourcepool.ErrMalformed
		return nil, result
	}
	var envelope struct {
		DataHeader struct {
			ResultCode  string `json:"resultCode"`
			ProcessFlag string `json:"processFlag"`
		} `json:"dataHeader"`
		DataBody struct {
			Out2 []map[string]any `json:"out2"`
		} `json:"dataBody"`
	}
	if json.Unmarshal(data, &envelope) != nil {
		result.Err = sourcepool.ErrMalformed
		return nil, result
	}
	if envelope.DataHeader.ResultCode != "200" || envelope.DataHeader.ProcessFlag != "A" {
		result.Err = ErrRefused
		return nil, result
	}
	return envelope.DataBody.Out2, result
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

// Issuer issues and caches a KB access token (POST /oauth2/token). The token
// and credentials stay in memory and never reach an error.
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
	if i.token != "" && now().Add(time.Minute).Before(i.expires) {
		return i.token, nil
	}
	if i.Credentials.AppKey == "" || i.Credentials.AppSecret == "" {
		return "", ErrTokenUnavailable
	}
	body, _ := json.Marshal(map[string]string{"appKey": i.Credentials.AppKey, "appSecret": i.Credentials.AppSecret, "grantType": "client_credentials"})
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, BaseURL+TokenPath, bytes.NewReader(body))
	if err != nil {
		return "", ErrTokenUnavailable
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := guard.Do(i.HTTP, request, tokenTarget)
	if err != nil {
		return "", ErrTokenUnavailable
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return "", ErrTokenUnavailable
	}
	var parsed struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int    `json:"expires_in"`
	}
	if json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(&parsed) != nil || strings.TrimSpace(parsed.AccessToken) == "" || parsed.ExpiresIn <= 0 {
		return "", ErrTokenUnavailable
	}
	i.token, i.expires = parsed.AccessToken, now().Add(time.Duration(parsed.ExpiresIn)*time.Second)
	return i.token, nil
}

// Reject drops the cached token when it is the one KB refused.
func (i *Issuer) Reject(_ context.Context, token string) {
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.token == token {
		i.token = ""
	}
}
