// Package kbchart is the KB Securities chart source of the source pool:
// read-only market data, no account or order endpoint.
//
// Sources (KB증권 Open API portal, read 2026-11-30):
//
//   - Developer guide, https://openapi.kbsec.com/guide_b2c: the service URL
//     is https://developer.kbsec.com:32484 (운영 환경); requests and answers
//     are JSON; an access token is issued from appKey and appSecret by the
//     guide's token endpoint; API calls are POST /api/v1/<tr> with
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
//   - GSC10060 통합차트 (operator-supplied spec, hk 9011): POST
//     /api/v1/gsc10060, the overseas chart. dataBody krx_cd (exchange code),
//     is_cd, chrt_clsf (2 분), bndl, mdfy_stk_prc_use_f (0 미수정), rcrd_c
//     (max 5000), srch_strt_dy (과거일자 검색용), clsf. Answer dataHeader
//     processCode 0024 ok / 2149 no data; dataBody.mrkt_prc_clsf "15분지연";
//     out2 rows newest first with dt (YYYYMMDD) and tm (HHMMSS) in
//     America/New_York and opn/hgh/lw/cls_prc_p4, vlm, dl_tw_amt.
//
// What the documents do not settle, and this adapter therefore treats as
// unverified until an equivalence run against KIS proves it: how many rows
// one minute request returns, and the exact paging direction of
// srch_strt_dy (taken as "rows on or before the date, newest first", so a
// page anchored on the oldest row's date re-reads that date and continues
// older; identical repeats are deduplicated and a page that does not reach
// further back ends the read as Incomplete). The 2026-12-14 live probe
// matched KIS NASD minutes on 390/390 closes with no time shift, so US tm
// is taken as the bar start like the KR one. GSC10060's krx_cd is verified
// for NASD→NAS only; NYSE→NYS and AMEX→AMS are refused until a run proves
// them, and the KST day-market minutes the chart also carries are a
// different venue than KIS_DAY, so us_day is never declared. The KR chart
// has no NXT market code, so the KR side declares the KRX regular pool
// only. Prices are read unadjusted (info_ccd=1, mdfy_stk_prc_use_f=0).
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
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/ratebudget"
	"github.com/mgh3326/fillwire/internal/sourcepool"
	"github.com/mgh3326/fillwire/internal/sourcepool/guard"
)

// Pinned destinations.
const (
	Host      = "developer.kbsec.com:32484"
	BaseURL   = "https://" + Host
	ChartPath = "/api/v1/ivs11560"
	ChartTR   = "IVS11560"
	// USChartPath is GSC10060 통합차트, the overseas minute chart.
	USChartPath = "/api/v1/gsc10060"
	USChartTR   = "GSC10060"
	// usMaxRecords is GSC10060's rcrd_c ceiling.
	usMaxRecords = 5000
	// usFeedDelay is the feed's stated delay (dataBody.mrkt_prc_clsf
	// "15분지연"): a US bar is returned only once it closed at least this
	// long before the request.
	usFeedDelay = 15 * time.Minute

	// Credential environment names. This package never reads them: the
	// token issuer (a gatewayd "kb" provider, follow-up) does, and the
	// adapter only receives the resulting token.
	AppKeyEnv    = "KB_APP_KEY"
	AppSecretEnv = "KB_APP_SECRET"
)

var chartTarget = guard.Target{Host: Host, Methods: map[string]string{ChartPath: http.MethodPost, USChartPath: http.MethodPost}}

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
	ErrUSVenue          = errors.New("kbchart: item venue has no verified GSC10060 exchange code")
)

const (
	StageInputValidation    = "input_validation"
	StageTokenAcquisition   = "token_acquisition"
	StageChartRequest       = "chart_request"
	StageChartResponse      = "chart_response"
	ClassMissingInput       = "missing_required_input"
	ClassTokenUnavailable   = "token_unavailable"
	ClassTransportError     = "transport_error"
	ClassRequestRefused     = "request_refused"
	ClassMalformedResponse  = "malformed_response"
	ClassResponseRejected   = "response_rejected"
	ClassRequestBudget      = "request_budget"
	ClassIncompleteResponse = "incomplete_response"
)

// Failure is a safe diagnostic for operators; it never includes a request,
// response body, credential, token, or underlying transport error.
type Failure struct {
	Stage, ErrorClass string
	cause             error
}

func (e Failure) Error() string {
	return fmt.Sprintf("stage=%s error_class=%s", e.Stage, e.ErrorClass)
}

func (e Failure) DiagnosticStage() string { return e.Stage }
func (e Failure) DiagnosticClass() string { return e.ErrorClass }
func (e Failure) Unwrap() error           { return e.cause }

// ValidateHeaders checks the required values carried in the KB dataHeader.
func ValidateHeaders(ipAddr, macAddr string) error {
	if strings.TrimSpace(ipAddr) == "" || strings.TrimSpace(macAddr) == "" {
		return fmt.Errorf("KB 필수 입력이 없습니다. KB_CHART_IP_ADDR 및 KB_CHART_MAC_ADDR 환경 변수를 설정하세요: %w", Failure{Stage: StageInputValidation, ErrorClass: ClassMissingInput})
	}
	return nil
}

// TokenSource returns a KB access token from a read-only source (gatewayd
// fetch); Reject reports a token KB refused.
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
	// Count is inq_cnt for one IVS11560 request. Zero takes 400.
	Count int
	// USCount is rcrd_c for one GSC10060 request. Zero takes 5000, the
	// documented maximum.
	USCount int
	// MaxPages bounds the srch_strt_dy pages of one US read. Zero takes 10.
	MaxPages      int
	Limit         ratebudget.Limit
	EndpointLimit ratebudget.Limit
}

var _ sourcepool.Source = (*Source)(nil)

// Reach reports the IVS11560 KR chart's observed 360-minute lookback. The US
// GSC10060 chart keeps the source's existing unbounded reach.
func (s *Source) Reach(pool sourcepool.Pool) time.Duration {
	if pool == sourcepool.PoolKRXRegular {
		return 360 * time.Minute
	}
	return 0
}

// Name implements sourcepool.Source.
func (s *Source) Name() string { return sourcepool.SourceKB }

// Host implements sourcepool.Source.
func (s *Source) Host() sourcepool.Host { return sourcepool.HostLive }

// Pools implements sourcepool.Source. GSC10060 also carries the KST
// day-market minutes, a different venue than KIS_DAY, so us_day is not
// declared; us_pre and us_post are not declared either.
func (s *Source) Pools() []sourcepool.Pool {
	return []sourcepool.Pool{sourcepool.PoolKRXRegular, sourcepool.PoolUSRegular}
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
	return ratebudget.Provider{Name: "kb", AccountRef: "live-readonly", Limit: limit, Endpoints: []ratebudget.Endpoint{
		{Name: ChartTR + "|" + ChartPath, Limit: endpoint},
		{Name: USChartTR + "|" + USChartPath, Limit: endpoint},
	}}
}

// Key implements sourcepool.Source.
func (s *Source) Key(item sourcepool.Item) (ratebudget.Key, error) {
	var endpoint string
	switch item.Pool {
	case sourcepool.PoolKRXRegular:
		endpoint = ChartTR + "|" + ChartPath
	case sourcepool.PoolUSRegular:
		endpoint = USChartTR + "|" + USChartPath
	default:
		return ratebudget.Key{}, fmt.Errorf("%w: KB does not serve pool %s", sourcepool.ErrConfig, item.Pool)
	}
	return ratebudget.Key{Provider: "kb", AccountRef: "live-readonly", Endpoint: endpoint}, nil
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

// FeedDelay implements sourcepool.DelayedSource: the US feed is delayed, the
// Korean one is not.
func (s *Source) FeedDelay(pool sourcepool.Pool) time.Duration {
	if pool == sourcepool.PoolUSRegular {
		return usFeedDelay
	}
	return 0
}

// Fetch implements sourcepool.Source: one IVS11560 minute request
// (chrt_clsf B, one-minute period, unadjusted) from the window's KST date,
// or GSC10060 pages for a US regular item.
func (s *Source) Fetch(ctx context.Context, item sourcepool.Item) sourcepool.Result {
	if !sourcepool.Serves(s, item.Pool) {
		return sourcepool.Result{Err: Failure{Stage: StageInputValidation, ErrorClass: "unsupported_pool", cause: sourcepool.ErrConfig}, Local: true}
	}
	if item.Pool == sourcepool.PoolUSRegular {
		return s.fetchUS(ctx, item)
	}
	class, err := marketClass(item.Class)
	if err != nil {
		return sourcepool.Result{Err: Failure{Stage: StageInputValidation, ErrorClass: "invalid_input", cause: err}, Local: true}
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
	receivedAt := clock()
	rows := make([]sourcepool.Row, 0, len(out2))
	for _, raw := range out2 {
		date, clockText := text(raw["dt"]), text(raw["tm"])
		if len(date) != 8 || len(clockText) == 0 || len(clockText) > 6 {
			return sourcepool.Result{StatusCode: result.StatusCode, Err: Failure{Stage: StageChartResponse, ErrorClass: ClassMalformedResponse, cause: sourcepool.ErrMalformed}}
		}
		for _, digit := range clockText {
			if digit < '0' || digit > '9' {
				return sourcepool.Result{StatusCode: result.StatusCode, Err: Failure{Stage: StageChartResponse, ErrorClass: ClassMalformedResponse, cause: sourcepool.ErrMalformed}}
			}
		}
		clockText = strings.Repeat("0", 6-len(clockText)) + clockText
		at, err := time.ParseInLocation("200601021504", date+clockText[:4], kst.Zone)
		if err != nil {
			return sourcepool.Result{StatusCode: result.StatusCode, Err: Failure{Stage: StageChartResponse, ErrorClass: ClassMalformedResponse, cause: sourcepool.ErrMalformed}}
		}
		rows = append(rows, sourcepool.Row{At: at.UTC(), Open: text(raw["opn_prc_p2"]), High: text(raw["hgh_prc_p2"]), Low: text(raw["lw_prc_p2"]), Close: text(raw["cls_prc_p2"]), Volume: text(raw["vlm"])})
	}
	sourcepool.StampPageReceipt(rows, receivedAt)
	sourcepool.RecordHistoryPage(ctx, rows, sourcepool.LabelStart, item)
	sort.Slice(rows, func(i, j int) bool { return rows[i].At.Before(rows[j].At) })
	// A full page whose oldest row starts after From may have been cut short.
	result.Incomplete = len(rows) >= min(count, 9999) && len(rows) > 0 && rows[0].At.After(item.From)
	bars, err := sourcepool.BuildBars(rows, sourcepool.LabelStart, item, s.Name(), observedBefore, s.Calendar)
	if err != nil {
		return sourcepool.Result{StatusCode: result.StatusCode, Err: Failure{Stage: StageChartResponse, ErrorClass: ClassMalformedResponse, cause: err}}
	}
	result.Bars = bars
	return result
}

// usExchange maps an item venue to GSC10060's krx_cd. The 2026-12-14 live
// probe and the operator's sample prove NASD→NAS only; NYSE→NYS and
// AMEX→AMS stay refused until an equivalence run proves them.
func usExchange(venue string) (string, error) {
	switch venue {
	case "NASD":
		return "NAS", nil
	default:
		return "", fmt.Errorf("%w: %s", ErrUSVenue, venue)
	}
}

// fetchUS reads US minutes through GSC10060 (chrt_clsf 2, unadjusted). out2
// is newest first; when the window starts before the returned range the read
// pages backwards with srch_strt_dy anchored on the oldest row's ET date.
// Only bars closed usFeedDelay before the request are kept: the feed is
// stated to lag 15 minutes, so anything newer may still be forming.
func (s *Source) fetchUS(ctx context.Context, item sourcepool.Item) sourcepool.Result {
	code, err := usExchange(item.Venue)
	if err != nil {
		return sourcepool.Result{Err: Failure{Stage: StageInputValidation, ErrorClass: "invalid_input", cause: err}, Local: true}
	}
	clock := s.Clock
	if clock == nil {
		clock = time.Now
	}
	observedBefore := clock()
	count := s.USCount
	if count <= 0 {
		count = usMaxRecords
	}
	count = min(count, usMaxRecords)
	maxPages := s.MaxPages
	if maxPages <= 0 {
		maxPages = 10
	}
	var rows []sourcepool.Row
	var last sourcepool.Result
	var oldest, previous time.Time
	covered, startDate := false, ""
	for page := 0; page < maxPages && !covered; page++ {
		out2, result := s.postUS(ctx, map[string]string{
			"krx_cd": code, "is_cd": item.Symbol, "chrt_clsf": "2", "bndl": "1",
			"mdfy_stk_prc_use_f": "0", "rcrd_c": fmt.Sprintf("%04d", count),
			"srch_strt_dy": startDate, "clsf": "",
		})
		if result.Err != nil {
			return result
		}
		last = result
		receivedAt := clock()
		pageRows := make([]sourcepool.Row, 0, len(out2))
		for _, raw := range out2 {
			date, clockText := text(raw["dt"]), text(raw["tm"])
			if len(date) != 8 || len(clockText) < 4 {
				return sourcepool.Result{StatusCode: result.StatusCode, Err: Failure{Stage: StageChartResponse, ErrorClass: ClassMalformedResponse, cause: sourcepool.ErrMalformed}}
			}
			at, err := time.ParseInLocation("200601021504", date+clockText[:4], marketminute.Eastern)
			if err != nil {
				return sourcepool.Result{StatusCode: result.StatusCode, Err: Failure{Stage: StageChartResponse, ErrorClass: ClassMalformedResponse, cause: sourcepool.ErrMalformed}}
			}
			pageRows = append(pageRows, sourcepool.Row{At: at.UTC(), Open: text(raw["opn_prc_p4"]), High: text(raw["hgh_prc_p4"]), Low: text(raw["lw_prc_p4"]), Close: text(raw["cls_prc_p4"]), Volume: text(raw["vlm"])})
		}
		sourcepool.StampPageReceipt(pageRows, receivedAt)
		sourcepool.RecordHistoryPage(ctx, pageRows, sourcepool.LabelStart, item)
		rows = append(rows, pageRows...)
		if len(pageRows) == 0 {
			break
		}
		pageOldest := pageRows[0].At
		for _, row := range pageRows[1:] {
			if row.At.Before(pageOldest) {
				pageOldest = row.At
			}
		}
		if oldest.IsZero() || pageOldest.Before(oldest) {
			oldest = pageOldest
		}
		if !oldest.After(item.From) {
			covered = true
			break
		}
		// A page that reaches no further back than the last one means the
		// anchor is not moving the window; stop rather than spend pages.
		if !previous.IsZero() && !pageOldest.Before(previous) {
			break
		}
		next := pageOldest.In(marketminute.Eastern).Format("20060102")
		if next == startDate {
			break
		}
		previous, startDate = pageOldest, next
	}
	last.Incomplete = !covered
	sort.Slice(rows, func(i, j int) bool { return rows[i].At.Before(rows[j].At) })
	bars, err := sourcepool.BuildBars(rows, sourcepool.LabelStart, item, s.Name(), observedBefore.Add(-usFeedDelay), s.Calendar)
	if err != nil {
		return sourcepool.Result{StatusCode: last.StatusCode, Err: Failure{Stage: StageChartResponse, ErrorClass: ClassMalformedResponse, cause: err}}
	}
	last.Bars = bars
	return last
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
	return s.postTR(ctx, ChartPath, body, decode)
}

// postUS sends one GSC10060 request after every guard and returns out2.
func (s *Source) postUS(ctx context.Context, body map[string]string) ([]map[string]any, sourcepool.Result) {
	return s.postTR(ctx, USChartPath, body, decodeUS)
}

// postTR sends one chart request after every guard and returns out2 through
// the TR's own decoder.
func (s *Source) postTR(ctx context.Context, path string, body map[string]string, decodeFn func(*http.Response) ([]map[string]any, sourcepool.Result)) ([]map[string]any, sourcepool.Result) {
	if !s.Enabled {
		return nil, sourcepool.Result{Err: ErrDisabled, Local: true}
	}
	if s.Tokens == nil {
		return nil, sourcepool.Result{Err: Failure{Stage: StageTokenAcquisition, ErrorClass: ClassTokenUnavailable, cause: ErrTokenUnavailable}, Local: true}
	}
	if err := ValidateHeaders(s.IPAddr, s.MACAddr); err != nil {
		return nil, sourcepool.Result{Err: err, Local: true}
	}
	dataHeader := map[string]string{"ipAddr": s.IPAddr, "macAddr": s.MACAddr}
	encoded, err := json.Marshal(map[string]any{
		"dataHeader": dataHeader,
		"dataBody":   body,
	})
	if err != nil {
		return nil, sourcepool.Result{Err: sourcepool.ErrMalformed, Local: true}
	}
	for attempt := range 2 {
		token, err := s.Tokens.Token(ctx)
		if err != nil || token == "" || strings.ContainsAny(token, "\r\n") {
			return nil, sourcepool.Result{Err: Failure{Stage: StageTokenAcquisition, ErrorClass: ClassTokenUnavailable, cause: ErrTokenUnavailable}, Local: true}
		}
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, BaseURL+path, bytes.NewReader(encoded))
		if err != nil {
			return nil, sourcepool.Result{Err: Failure{Stage: StageChartRequest, ErrorClass: ClassRequestRefused, cause: sourcepool.ErrMalformed}, Local: true}
		}
		request.Header.Set("Authorization", "Bearer "+token)
		request.Header.Set("Content-Type", "application/json")
		// Every request, a token retry included, takes its own slot.
		if err := sourcepool.AcquireRequest(ctx); err != nil {
			return nil, sourcepool.Result{Err: Failure{Stage: StageChartRequest, ErrorClass: ClassRequestBudget, cause: err}, Local: true}
		}
		response, err := guard.Do(s.HTTP, request, chartTarget)
		if err != nil {
			failed := sourcepool.Result{Err: Failure{Stage: StageChartRequest, ErrorClass: ClassTransportError, cause: ErrRefused}}
			switch {
			case errors.Is(err, guard.ErrRefused):
				failed = sourcepool.Result{Err: Failure{Stage: StageChartRequest, ErrorClass: ClassRequestRefused, cause: err}, Local: true}
			case ctx.Err() != nil:
				failed = sourcepool.Result{Err: Failure{Stage: StageChartRequest, ErrorClass: ClassRequestRefused, cause: ctx.Err()}, Local: true}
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
		rows, result := decodeFn(response)
		if result.Err != nil {
			class := ClassResponseRejected
			if result.Err == sourcepool.ErrMalformed {
				class = ClassMalformedResponse
			}
			if result.RateLimited {
				class = "rate_limited"
			}
			result.Err = Failure{Stage: StageChartResponse, ErrorClass: class, cause: result.Err}
		}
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

// decodeUS reads a GSC10060 answer. processCode 2149 is KB's "no data": an
// empty answer, not a refusal, checked before the flag so a no-data answer
// is never mistaken for a failed read.
func decodeUS(response *http.Response) ([]map[string]any, sourcepool.Result) {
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
			ProcessCode string `json:"processCode"`
		} `json:"dataHeader"`
		DataBody struct {
			Out2 []map[string]any `json:"out2"`
		} `json:"dataBody"`
	}
	if json.Unmarshal(data, &envelope) != nil {
		result.Err = sourcepool.ErrMalformed
		return nil, result
	}
	if envelope.DataHeader.ProcessCode == "2149" {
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
