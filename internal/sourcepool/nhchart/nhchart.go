// Package nhchart is the NH PLUG period-chart source of the source pool,
// pinned to the NH PLUG MOCK data host (https://moapi.nhplug.com:8443). It is
// the only NH host this repository may read, and mock-host data is not real
// market data: the source reports HostMock, starts unverified, and serves a
// pool only after an equivalence run against KIS passes and the operator
// records it in the gate. There is no live-host constant in this package.
//
// The route is POST /krstock/quote/v1/period with {"Input_0": {...}}, the
// same body auto_trader's app/services/brokers/nhplug/live_quotes.py sends
// for daily rows (gubun=1). auto_trader docs/research/
// 7260-broker-data-capability-matrix.md lists gubun=5 with xtick=1 as the
// one-minute form and notes the operation is documented for the live host
// only; whether the mock host serves it is part of what the gate run checks.
//
// The minute row's time field is not documented anywhere this repository
// has read. Rather than guess, the source refuses to read minutes until
// MinuteTimeField names the field an operator saw in a mock response. Date
// and price fields follow the daily answer: bsop_date, stck_oprc, stck_hgpr,
// stck_lwpr, stck_prpr, vol in Output_1.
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

// Pinned mock destination.
const (
	MockHost   = "moapi.nhplug.com:8443"
	MockURL    = "https://" + MockHost
	PeriodPath = "/krstock/quote/v1/period"
)

var periodTarget = guard.Target{Host: MockHost, Methods: map[string]string{PeriodPath: http.MethodPost}}

// Default budget: NH publishes no quota for this route; one request per
// second.
var (
	DefaultLimit         = ratebudget.Limit{Rate: 1, Burst: 1}
	DefaultEndpointLimit = ratebudget.Limit{Rate: 1, Burst: 1}
)

var (
	ErrDisabled = errors.New("nhchart: NH PLUG mock chart is disabled")
	// ErrMinuteShapeUnverified reports a minute read before the operator
	// named the minute time field.
	ErrMinuteShapeUnverified = errors.New("nhchart: the NH minute row's time field is unverified; set MinuteTimeField from a mock response")
	ErrTokenUnavailable      = errors.New("nhchart: access token unavailable")
	ErrRefused               = errors.New("nhchart: NH refused the read")
	ErrRateLimited           = errors.New("nhchart: NH rate limited the read")
)

// TokenSource returns an NH PLUG token. nhplugws.OAuthTokenSource fits it.
type TokenSource interface {
	Token(context.Context) (string, error)
	Invalidate(string)
}

// Source reads NH PLUG mock minute charts for the KRX regular and NXT pools.
type Source struct {
	Enabled  bool
	Tokens   TokenSource
	HTTP     *http.Client
	Calendar *marketminute.Calendar
	Clock    func() time.Time
	// MinuteTimeField is the Output_1 field holding the bar's HHMMSS. Empty
	// (the default) refuses every minute read.
	MinuteTimeField string
	// Count is array_cnt. Zero takes 400.
	Count         int
	Limit         ratebudget.Limit
	EndpointLimit ratebudget.Limit
}

var _ sourcepool.Source = (*Source)(nil)

// Name implements sourcepool.Source.
func (s *Source) Name() string { return sourcepool.SourceNH }

// Host implements sourcepool.Source: always the mock host.
func (s *Source) Host() sourcepool.Host { return sourcepool.HostMock }

// Pools implements sourcepool.Source.
func (s *Source) Pools() []sourcepool.Pool {
	return []sourcepool.Pool{sourcepool.PoolKRXRegular, sourcepool.PoolNXT}
}

const endpointName = "PERIOD_1M|" + PeriodPath

// Budget implements sourcepool.Source.
func (s *Source) Budget() ratebudget.Provider {
	limit, endpoint := s.Limit, s.EndpointLimit
	if limit == (ratebudget.Limit{}) {
		limit = DefaultLimit
	}
	if endpoint == (ratebudget.Limit{}) {
		endpoint = DefaultEndpointLimit
	}
	return ratebudget.Provider{Name: "nhplug", AccountRef: "mock-readonly", Limit: limit, Endpoints: []ratebudget.Endpoint{{Name: endpointName, Limit: endpoint}}}
}

// Key implements sourcepool.Source.
func (s *Source) Key(sourcepool.Item) (ratebudget.Key, error) {
	return ratebudget.Key{Provider: "nhplug", AccountRef: "mock-readonly", Endpoint: endpointName}, nil
}

// Fetch implements sourcepool.Source.
func (s *Source) Fetch(ctx context.Context, item sourcepool.Item) sourcepool.Result {
	if !sourcepool.Serves(s, item.Pool) {
		return sourcepool.Result{Err: fmt.Errorf("%w: NH does not serve %s", sourcepool.ErrConfig, item.Pool), Local: true}
	}
	if !s.Enabled {
		return sourcepool.Result{Err: ErrDisabled, Local: true}
	}
	if s.MinuteTimeField == "" {
		return sourcepool.Result{Err: ErrMinuteShapeUnverified, Local: true}
	}
	if s.Tokens == nil {
		return sourcepool.Result{Err: ErrTokenUnavailable, Local: true}
	}
	clock := s.Clock
	if clock == nil {
		clock = time.Now
	}
	observedBefore := clock()
	market := "KRX"
	if item.Pool == sourcepool.PoolNXT {
		market = "NXT"
	}
	count := s.Count
	if count <= 0 {
		count = 400
	}
	input := map[string]string{
		"market_cd": market, "iem_cd": item.Symbol, "mrkt_div_cls_code": "1",
		"edate":     item.To.Add(-time.Nanosecond).In(kst.Zone).Format("20060102"),
		"array_cnt": fmt.Sprintf("%04d", min(count, 9999)), "maxavg": "000",
		"gubun": "5", "xtick": "001", "today_cls_code": "0", "fake_tick": "1",
		"sur_flag": "0", "sur_gb_day_cnt": "00", "sur_bf_end_time": "000000",
		"out1_scale_change": "0", "out2_scale_change": "0",
	}
	output, result := s.post(ctx, input)
	if result.Err != nil {
		return result
	}
	receivedAt := clock()
	rows := make([]sourcepool.Row, 0, len(output))
	for _, raw := range output {
		date, clockText := text(raw["bsop_date"]), text(raw[s.MinuteTimeField])
		if len(date) != 8 || len(clockText) < 4 {
			return sourcepool.Result{StatusCode: result.StatusCode, Err: sourcepool.ErrMalformed}
		}
		at, err := time.ParseInLocation("200601021504", date+clockText[:4], kst.Zone)
		if err != nil {
			return sourcepool.Result{StatusCode: result.StatusCode, Err: sourcepool.ErrMalformed}
		}
		rows = append(rows, sourcepool.Row{At: at.UTC(), Open: text(raw["stck_oprc"]), High: text(raw["stck_hgpr"]), Low: text(raw["stck_lwpr"]), Close: text(raw["stck_prpr"]), Volume: text(raw["vol"])})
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

func (s *Source) post(ctx context.Context, input map[string]string) ([]map[string]any, sourcepool.Result) {
	encoded, err := json.Marshal(map[string]any{"Input_0": input})
	if err != nil {
		return nil, sourcepool.Result{Err: sourcepool.ErrMalformed, Local: true}
	}
	for attempt := range 2 {
		token, err := s.Tokens.Token(ctx)
		if err != nil || token == "" || strings.ContainsAny(token, "\r\n") {
			return nil, sourcepool.Result{Err: ErrTokenUnavailable, Local: true}
		}
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, MockURL+PeriodPath, bytes.NewReader(encoded))
		if err != nil {
			return nil, sourcepool.Result{Err: sourcepool.ErrMalformed, Local: true}
		}
		request.Header.Set("Authorization", "Bearer "+token)
		request.Header.Set("Content-Type", "application/json; charset=UTF-8")
		// Every request, a token retry included, takes its own slot.
		if err := sourcepool.AcquireRequest(ctx); err != nil {
			return nil, sourcepool.Result{Err: err, Local: true}
		}
		response, err := guard.Do(s.HTTP, request, periodTarget)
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
