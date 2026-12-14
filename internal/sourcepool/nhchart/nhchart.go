// Package nhchart is the NH PLUG period-chart source of the source pool. It
// is pinned to the NH PLUG MOCK data host (https://moapi.nhplug.com:8443)
// unless Live explicitly selects the read-only live host
// (https://api.nhplug.com:8443). Mock-host data is not real market data: a
// mock source reports HostMock. Either host starts unverified and serves a
// pool only after an equivalence run against KIS passes and the operator
// records it in the gate.
//
// The KR route is POST /krstock/quote/v1/period with {"Input_0": {...}},
// the same body auto_trader's app/services/brokers/nhplug/live_quotes.py
// sends for daily rows (gubun=1). auto_trader docs/research/
// 7260-broker-data-capability-matrix.md lists gubun=5 with xtick=1 as the
// one-minute form and notes the operation is documented for the live host
// only. The NH OpenAPI text generated from specification 261015 also marks
// view_main_yn required on the live KR route; the live source sends it,
// while the mock request keeps its established shape.
//
// The live US route is POST /gbstock/quote/v1/period. The same NH OpenAPI
// text documents gubun=2 as minutes, xtick as a four-digit minute unit, and
// market_cls 0/1 as all/regular sessions. It documents no broker day-market
// scope, so the source declares us_regular but not us_day.
//
// Rather than guess a minute row's time field, the source refuses to read
// minutes until the route's configured time field names the field an operator
// saw in a response. KR date and price fields follow the daily answer:
// bsop_date, stck_oprc, stck_hgpr, stck_lwpr, stck_prpr, vol in Output_1.
// The US fields are the documented trade_date, open_prc, high, low,
// close_prc and movolume.
package nhchart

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
	MockHost     = "moapi.nhplug.com:8443"
	MockURL      = "https://" + MockHost
	LiveHost     = "api.nhplug.com:8443"
	LiveURL      = "https://" + LiveHost
	KRPeriodPath = "/krstock/quote/v1/period"
	// PeriodPath is the KR path's compatibility name.
	PeriodPath   = KRPeriodPath
	USPeriodPath = "/gbstock/quote/v1/period"
)

var (
	mockPeriodTarget = guard.Target{Host: MockHost, Methods: map[string]string{KRPeriodPath: http.MethodPost}}
	livePeriodTarget = guard.Target{Host: LiveHost, Methods: map[string]string{
		KRPeriodPath: http.MethodPost,
		USPeriodPath: http.MethodPost,
	}}
)

// Default budget: NH publishes no quota for this route; one request per
// second.
var (
	DefaultLimit         = ratebudget.Limit{Rate: 1, Burst: 1}
	DefaultEndpointLimit = ratebudget.Limit{Rate: 1, Burst: 1}
)

var (
	ErrDisabled = errors.New("nhchart: NH PLUG chart is disabled")
	// ErrMinuteShapeUnverified reports a minute read before the operator
	// named the minute time field.
	ErrMinuteShapeUnverified = errors.New("nhchart: the NH minute row's time field is unverified; configure the route's time field from an observed response")
	ErrTokenUnavailable      = errors.New("nhchart: access token unavailable")
	ErrRefused               = errors.New("nhchart: NH refused the read")
	ErrRateLimited           = errors.New("nhchart: NH rate limited the read")
)

// TokenSource returns an NH PLUG token. nhplugws.OAuthTokenSource fits it.
type TokenSource interface {
	Token(context.Context) (string, error)
	Invalidate(string)
}

// Source reads NH PLUG minute charts. Live is the explicit opt-in to the
// live host; false keeps the established mock host.
type Source struct {
	Enabled  bool
	Live     bool
	Tokens   TokenSource
	HTTP     *http.Client
	Calendar *marketminute.Calendar
	Clock    func() time.Time
	// MinuteTimeField is the KR Output_1 field holding the bar's HHMMSS.
	// Empty (the default) refuses every KR minute read.
	MinuteTimeField string
	// USMinuteTimeField is the US Output_1 field holding the bar's HHMMSS.
	// Empty (the default) refuses every US minute read.
	USMinuteTimeField string
	// Count is array_cnt/count. Zero takes 400.
	Count         int
	Limit         ratebudget.Limit
	EndpointLimit ratebudget.Limit
}

var _ sourcepool.Source = (*Source)(nil)

// Name implements sourcepool.Source.
func (s *Source) Name() string { return sourcepool.SourceNH }

// Host implements sourcepool.Source.
func (s *Source) Host() sourcepool.Host {
	if s.Live {
		return sourcepool.HostLive
	}
	return sourcepool.HostMock
}

// Pools implements sourcepool.Source. The live gbstock route documents
// minute bars for regular or all US sessions; because it documents no broker
// day-market scope, PoolUSDay is deliberately absent.
func (s *Source) Pools() []sourcepool.Pool {
	if s.Live {
		return []sourcepool.Pool{sourcepool.PoolKRXRegular, sourcepool.PoolNXT, sourcepool.PoolUSRegular}
	}
	return []sourcepool.Pool{sourcepool.PoolKRXRegular, sourcepool.PoolNXT}
}

func endpointName(path string) string { return "PERIOD_1M|" + path }

func (s *Source) accountRef() string {
	if s.Live {
		return "live-readonly"
	}
	return "mock-readonly"
}

func (s *Source) target() guard.Target {
	if s.Live {
		return livePeriodTarget
	}
	return mockPeriodTarget
}

func (s *Source) baseURL() string {
	if s.Live {
		return LiveURL
	}
	return MockURL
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
	endpoints := []ratebudget.Endpoint{{Name: endpointName(KRPeriodPath), Limit: endpoint}}
	if s.Live {
		endpoints = append(endpoints, ratebudget.Endpoint{Name: endpointName(USPeriodPath), Limit: endpoint})
	}
	return ratebudget.Provider{Name: "nhplug", AccountRef: s.accountRef(), Limit: limit, Endpoints: endpoints}
}

// Key implements sourcepool.Source.
func (s *Source) Key(item sourcepool.Item) (ratebudget.Key, error) {
	if !sourcepool.Serves(s, item.Pool) {
		return ratebudget.Key{}, fmt.Errorf("%w: NH does not serve %s", sourcepool.ErrConfig, item.Pool)
	}
	return ratebudget.Key{Provider: "nhplug", AccountRef: s.accountRef(), Endpoint: endpointName(periodPath(item.Pool))}, nil
}

func periodPath(pool sourcepool.Pool) string {
	if pool.Market() == "us" {
		return USPeriodPath
	}
	return KRPeriodPath
}

// Fetch implements sourcepool.Source.
func (s *Source) Fetch(ctx context.Context, item sourcepool.Item) sourcepool.Result {
	if !sourcepool.Serves(s, item.Pool) {
		return sourcepool.Result{Err: fmt.Errorf("%w: NH does not serve %s", sourcepool.ErrConfig, item.Pool), Local: true}
	}
	if !s.Enabled {
		return sourcepool.Result{Err: ErrDisabled, Local: true}
	}
	if s.Tokens == nil {
		return sourcepool.Result{Err: ErrTokenUnavailable, Local: true}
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
	path := periodPath(item.Pool)
	var input map[string]string
	timeField, dateField := s.MinuteTimeField, "bsop_date"
	zone := kst.Zone
	openField, highField, lowField, closeField, volumeField := "stck_oprc", "stck_hgpr", "stck_lwpr", "stck_prpr", "vol"
	if item.Pool.Market() == "us" {
		if s.USMinuteTimeField == "" {
			return sourcepool.Result{Err: ErrMinuteShapeUnverified, Local: true}
		}
		timeField, dateField = s.USMinuteTimeField, "trade_date"
		zone = marketminute.Eastern
		openField, highField, lowField, closeField, volumeField = "open_prc", "high", "low", "close_prc", "movolume"
		input = map[string]string{
			"iem_cd": item.Symbol,
			"end_dt": item.To.Add(-time.Nanosecond).In(zone).Format("20060102"),
			"count":  fmt.Sprintf("%04d", min(count, 9999)), "maxavg": "000",
			"gubun": "2", "xtick": "0001", "today_cls": "0", "market_cls": "0",
		}
	} else {
		if s.MinuteTimeField == "" {
			return sourcepool.Result{Err: ErrMinuteShapeUnverified, Local: true}
		}
		market := "KRX"
		if item.Pool == sourcepool.PoolNXT {
			market = "NXT"
		}
		input = map[string]string{
			"market_cd": market, "iem_cd": item.Symbol, "mrkt_div_cls_code": "1",
			"edate":     item.To.Add(-time.Nanosecond).In(zone).Format("20060102"),
			"array_cnt": fmt.Sprintf("%04d", min(count, 9999)), "maxavg": "000",
			"gubun": "5", "xtick": "001", "today_cls_code": "0", "fake_tick": "1",
			"sur_flag": "0", "sur_gb_day_cnt": "00", "sur_bf_end_time": "000000",
			"out1_scale_change": "0", "out2_scale_change": "0",
		}
		if s.Live {
			// The live KR route documents view_main_yn as required. Keep the
			// established mock request unchanged.
			if item.Pool == sourcepool.PoolKRXRegular {
				input["view_main_yn"] = "Y"
			} else {
				input["view_main_yn"] = "N"
			}
		}
	}
	output, result := s.post(ctx, input, path)
	if result.Err != nil {
		return result
	}
	receivedAt := clock()
	rows := make([]sourcepool.Row, 0, len(output))
	for _, raw := range output {
		at, err := minuteAt(text(raw[dateField]), text(raw[timeField]), zone)
		if err != nil {
			return sourcepool.Result{StatusCode: result.StatusCode, Err: sourcepool.ErrMalformed}
		}
		rows = append(rows, sourcepool.Row{At: at.UTC(), Open: text(raw[openField]), High: text(raw[highField]), Low: text(raw[lowField]), Close: text(raw[closeField]), Volume: text(raw[volumeField])})
	}
	sourcepool.StampPageReceipt(rows, receivedAt)
	sourcepool.RecordHistoryPage(ctx, rows, sourcepool.LabelStart, item)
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

func minuteAt(dateText, clockText string, zone *time.Location) (time.Time, error) {
	if len(dateText) != 8 || len(clockText) < 4 {
		return time.Time{}, errors.New("invalid minute timestamp")
	}
	day, err := time.ParseInLocation("20060102", dateText, zone)
	if err != nil {
		return time.Time{}, err
	}
	hour, hourErr := strconv.Atoi(clockText[:2])
	minute, minuteErr := strconv.Atoi(clockText[2:4])
	// NH documents US extended-session clocks up to 27:59, where 24:00 means
	// the next civil day while the row carries the prior trade date.
	if hourErr != nil || minuteErr != nil || hour < 0 || hour > 27 || minute < 0 || minute > 59 {
		return time.Time{}, errors.New("invalid minute timestamp")
	}
	return day.Add(time.Duration(hour)*time.Hour + time.Duration(minute)*time.Minute), nil
}

func (s *Source) post(ctx context.Context, input map[string]string, path string) ([]map[string]any, sourcepool.Result) {
	target := s.target()
	if target.Methods[path] != http.MethodPost {
		return nil, sourcepool.Result{Err: guard.ErrRefused, Local: true}
	}
	encoded, err := json.Marshal(map[string]any{"Input_0": input})
	if err != nil {
		return nil, sourcepool.Result{Err: sourcepool.ErrMalformed, Local: true}
	}
	for attempt := range 2 {
		token, err := s.Tokens.Token(ctx)
		if err != nil || token == "" || strings.ContainsAny(token, "\r\n") {
			return nil, sourcepool.Result{Err: ErrTokenUnavailable, Local: true}
		}
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, s.baseURL()+path, bytes.NewReader(encoded))
		if err != nil {
			return nil, sourcepool.Result{Err: sourcepool.ErrMalformed, Local: true}
		}
		request.Header.Set("Authorization", "Bearer "+token)
		request.Header.Set("Content-Type", "application/json; charset=UTF-8")
		// Every request, a token retry included, takes its own slot.
		if err := sourcepool.AcquireRequest(ctx); err != nil {
			return nil, sourcepool.Result{Err: err, Local: true}
		}
		response, err := guard.Do(s.HTTP, request, target)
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
			// NH documents 401 as the one case for reissuing a token.
			response.Body.Close()
			sourcepool.ObserveRequest(ctx, sourcepool.Result{StatusCode: response.StatusCode, Local: true})
			s.Tokens.Invalidate(token)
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
		Code    string           `json:"rsp_cd"`
		Message string           `json:"rsp_msg"`
		Details any              `json:"message"`
		Output1 []map[string]any `json:"Output_1"`
	}
	if json.Unmarshal(data, &envelope) != nil {
		result.Err = sourcepool.ErrMalformed
		return nil, result
	}
	// Match auto_trader's NH PLUG client success codes and its period
	// reader's explicit no-data evidence for an omitted response block.
	switch envelope.Code {
	case "00000", "00166", "00221", "13578":
	default:
		result.Err = ErrRefused
		return nil, result
	}
	if envelope.Output1 == nil {
		message := strings.ToLower(envelope.Message)
		details, _ := envelope.Details.(map[string]any)
		for _, detail := range details {
			if value, ok := detail.(string); ok {
				message += " " + strings.ToLower(value)
			}
		}
		if containsMarker(message, "error", "fail", "invalid", "오류", "실패", "입력") {
			result.Err = ErrRefused
		} else if !containsMarker(message, "no data", "no result", "0건", "없음", "없습니다") {
			result.Err = sourcepool.ErrMalformed
		}
	}
	return envelope.Output1, result
}

func containsMarker(message string, markers ...string) bool {
	for _, marker := range markers {
		if strings.Contains(message, marker) {
			return true
		}
	}
	return false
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
