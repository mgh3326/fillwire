package krdiscovery

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/marketminute"
)

// The one KIS transaction this package reads: 국내주식 등락률 순위
// [v1_국내주식-088]. Official sample (koreainvestment/open-trading-api@f098dc7,
// examples_llm/domestic_stock/fluctuation/fluctuation.py) names the path, the
// TR and the output columns; the query values follow auto_trader's
// production KISClient.fluctuation_rank (app/services/brokers/kis/
// domestic_market_data.py), which reads the same TR every minute.
const (
	RankPath = "/uapi/domestic-stock/v1/ranking/fluctuation"
	RankTR   = "FHPST01700000"
	// RankEndpoint is the ratebudget endpoint name, in the TR|path form
	// marketminute uses.
	RankEndpoint = RankTR + "|" + RankPath
)

// Venue is the ranking's market division. KRX is FID_COND_MRKT_DIV_CODE J;
// NXT is NX. The official sample's docstring lists "J:KRX, NX:NXT" while its
// argument check admits only J/W/Q, so an NX answer is [unverified] until a
// live pass records it; the pass line reports each surface's status.
type Venue string

const (
	VenueKRX Venue = "KRX"
	VenueNXT Venue = "NXT"
)

func (v Venue) marketCode() string {
	if v == VenueNXT {
		return "NX"
	}
	return "J"
}

// Direction is the ranking order: rising (FID_RANK_SORT_CLS_CODE 0) or
// falling (3), as auto_trader reads it.
type Direction string

const (
	Up   Direction = "up"
	Down Direction = "down"
)

// Band is a price range [Low, High] in KRW passed as FID_INPUT_PRICE_1/2.
// Zero means open. One ranking answer is one page (30 rows in auto_trader's
// use), so the default bands split the market to reach movers below the top
// page; whether KIS applies the bound inclusively is [unverified], and a
// row in two bands is counted once.
type Band struct {
	Low, High int64
}

// DefaultBands split the market into four price ranges.
var DefaultBands = []Band{{0, 5000}, {5000, 20000}, {20000, 100000}, {100000, 0}}

// Surface is one ranking read.
type Surface struct {
	Venue     Venue
	Direction Direction
	Band      Band
}

// String is the surface name used in records: "NXT:up:5000-20000".
func (s Surface) String() string {
	high := "max"
	if s.Band.High > 0 {
		high = strconv.FormatInt(s.Band.High, 10)
	}
	return fmt.Sprintf("%s:%s:%d-%s", s.Venue, s.Direction, s.Band.Low, high)
}

func (s Surface) query() url.Values {
	sort := "0"
	if s.Direction == Down {
		sort = "3"
	}
	price := func(v int64) string {
		if v <= 0 {
			return ""
		}
		return strconv.FormatInt(v, 10)
	}
	q := url.Values{}
	q.Set("FID_COND_MRKT_DIV_CODE", s.Venue.marketCode())
	q.Set("FID_COND_SCR_DIV_CODE", "20170")
	q.Set("FID_INPUT_ISCD", "0000")
	q.Set("FID_DIV_CLS_CODE", "0")
	q.Set("FID_RANK_SORT_CLS_CODE", sort)
	q.Set("FID_INPUT_CNT_1", "0")
	q.Set("FID_PRC_CLS_CODE", "0")
	q.Set("FID_INPUT_PRICE_1", price(s.Band.Low))
	q.Set("FID_INPUT_PRICE_2", price(s.Band.High))
	q.Set("FID_VOL_CNT", "")
	q.Set("FID_TRGT_CLS_CODE", "0")
	q.Set("FID_TRGT_EXLS_CLS_CODE", "0")
	q.Set("FID_RSFL_RATE1", "")
	q.Set("FID_RSFL_RATE2", "")
	return q
}

// RankResult is one ranking GET. Err is a closed class; StatusCode,
// RetryAfter and RateLimited are what the limiter records.
type RankResult struct {
	Rows []map[string]any
	// More reports a continuation page: the answer's tr_cont header was M
	// (or F). The official sample then sends the same query with request
	// tr_cont N (fluctuation.py, "tr_cont == 'M'").
	More        bool
	StatusCode  int
	RetryAfter  time.Duration
	RateLimited bool
	Err         error
}

var errTokenExpired = errors.New("krdiscovery: cached token expired")

// tokenExpiredCodes and rateLimitMsgCode are KIS's message codes, as
// marketminute reads them.
var tokenExpiredCodes = map[string]bool{"EGW00123": true, "EGW00121": true}

const rateLimitMsgCode = "EGW00201"

// RankClient reads the fluctuation ranking. It sends exactly one path and one
// transaction, GET only, follows no redirect, and reads its token from a
// read-only source (Redis or gatewayd fetch), never issuing one.
type RankClient struct {
	Token     marketminute.TokenSource
	Reject    func(context.Context, string) error
	AppKey    string
	AppSecret string
	Host      string
	HTTP      *http.Client
}

// Fetch reads one page of a surface, retrying once after a token-expired
// answer. next asks for the continuation page (request tr_cont N).
func (c *RankClient) Fetch(ctx context.Context, s Surface, next bool) RankResult {
	host := c.Host
	if host == "" {
		host = marketminute.DefaultHost
	}
	if err := marketminute.ValidateHost(host); err != nil {
		return RankResult{Err: err}
	}
	for attempt := range 2 {
		result, presented := c.fetchOnce(ctx, host, s, next)
		if attempt == 0 && errors.Is(result.Err, errTokenExpired) {
			if c.Reject != nil {
				if err := c.Reject(ctx, presented); err != nil {
					return RankResult{Err: marketminute.ErrTokenUnavailable}
				}
			}
			continue
		}
		if errors.Is(result.Err, errTokenExpired) {
			result.Err = marketminute.ErrTokenUnavailable
		}
		return result
	}
	return RankResult{Err: marketminute.ErrTokenUnavailable}
}

func (c *RankClient) fetchOnce(ctx context.Context, host string, s Surface, next bool) (RankResult, string) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(host, "/")+RankPath+"?"+s.query().Encode(), nil)
	if err != nil {
		return RankResult{Err: marketminute.ErrMalformedResponse}, ""
	}
	if c.Token == nil {
		return RankResult{Err: marketminute.ErrTokenUnavailable}, ""
	}
	token, err := c.Token(ctx)
	if err != nil || token == "" || strings.ContainsAny(token, "\r\n") ||
		c.AppKey == "" || c.AppSecret == "" || strings.ContainsAny(c.AppKey+c.AppSecret, "\r\n") {
		return RankResult{Err: marketminute.ErrTokenUnavailable}, ""
	}
	request.Header.Set("authorization", "Bearer "+token)
	request.Header.Set("appkey", c.AppKey)
	request.Header.Set("appsecret", c.AppSecret)
	request.Header.Set("tr_id", RankTR)
	request.Header.Set("custtype", "P")
	if next {
		request.Header.Set("tr_cont", "N")
	}
	client := http.Client{Timeout: 10 * time.Second}
	if c.HTTP != nil {
		client = *c.HTTP
	}
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	if client.Timeout <= 0 {
		client.Timeout = 10 * time.Second
	}
	response, err := client.Do(request)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return RankResult{Err: ctxErr}, token
		}
		return RankResult{Err: marketminute.ErrResponseRefused}, token
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		result := RankResult{StatusCode: response.StatusCode, Err: marketminute.ErrResponseRefused}
		if seconds, err := strconv.Atoi(strings.TrimSpace(response.Header.Get("Retry-After"))); err == nil && seconds > 0 {
			result.RetryAfter = time.Duration(seconds) * time.Second
		}
		if response.StatusCode == http.StatusTooManyRequests {
			result.RateLimited, result.Err = true, marketminute.ErrRateLimited
		}
		return result, token
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		return RankResult{StatusCode: response.StatusCode, Err: marketminute.ErrMalformedResponse}, token
	}
	var envelope struct {
		RTCD   string           `json:"rt_cd"`
		MsgCD  string           `json:"msg_cd"`
		Output []map[string]any `json:"output"`
	}
	if json.Unmarshal(body, &envelope) != nil {
		return RankResult{StatusCode: response.StatusCode, Err: marketminute.ErrMalformedResponse}, token
	}
	if envelope.RTCD != "0" {
		result := RankResult{StatusCode: response.StatusCode, Err: marketminute.ErrResponseRefused}
		switch {
		case envelope.MsgCD == rateLimitMsgCode:
			result.RateLimited, result.Err = true, marketminute.ErrRateLimited
		case tokenExpiredCodes[envelope.MsgCD]:
			result.Err = errTokenExpired
		}
		return result, token
	}
	more := strings.TrimSpace(response.Header.Get("tr_cont"))
	return RankResult{StatusCode: response.StatusCode, Rows: envelope.Output, More: more == "M" || more == "F"}, token
}

// Mover is one ranking row with its changes computed. Prices are KRW.
type Mover struct {
	Symbol string
	Name   string
	Venue  Venue
	// Surface and Rank say where the row was read (rank is 1-based).
	Surface string
	Rank    int
	Price   float64
	// PrevClose is Price minus KIS's 전일 대비 (prdy_vrss, oriented by
	// prdy_vrss_sign). For an NX row KIS computes 전일 대비 from NXT's base
	// price; Nextrade takes the KRX previous close as its base price, which
	// makes both venues' changes relative to the previous KRX close
	// [unverified against a live NX answer].
	PrevClose float64
	// ChangePrev and ChangeOpen are exact percentages: the threshold is
	// compared against them, and records round them for display only.
	ChangePrev float64
	// HasOpen is false when the row carries no 시가 대비; Open is then zero.
	HasOpen    bool
	Open       float64
	ChangeOpen float64
	// KISRate is prdy_ctrt as KIS sent it, kept for cross-checking.
	KISRate string
}

// ParseRows turns one ranking answer into movers in rank order. A row
// without a 6-character code, a price or a previous close is skipped and
// counted.
func ParseRows(s Surface, rows []map[string]any) (movers []Mover, skipped int) {
	for index, row := range rows {
		mover, ok := parseRow(s, index+1, row)
		if !ok {
			skipped++
			continue
		}
		movers = append(movers, mover)
	}
	return movers, skipped
}

func parseRow(s Surface, rank int, row map[string]any) (Mover, bool) {
	code := text(row["stck_shrn_iscd"])
	if code == "" {
		// auto_trader reads the same fallback key (hk 7092).
		code = text(row["mksc_shrn_iscd"])
	}
	symbol, ok := shortCode(code)
	if !ok {
		return Mover{}, false
	}
	price, ok := number(row["stck_prpr"])
	if !ok || price <= 0 {
		return Mover{}, false
	}
	change, ok := signed(row["prdy_vrss"], row["prdy_vrss_sign"])
	if !ok {
		return Mover{}, false
	}
	prev := price - change
	if prev <= 0 {
		return Mover{}, false
	}
	m := Mover{
		Symbol: symbol, Name: strings.TrimSpace(text(row["hts_kor_isnm"])), Venue: s.Venue,
		Surface: s.String(), Rank: rank, Price: price, PrevClose: prev,
		ChangePrev: percent(price, prev), KISRate: strings.TrimSpace(text(row["prdy_ctrt"])),
	}
	if fromOpen, ok := signed(row["oprc_vrss_prpr"], row["oprc_vrss_prpr_sign"]); ok {
		if open := price - fromOpen; open > 0 {
			m.HasOpen, m.Open, m.ChangeOpen = true, open, percent(price, open)
		}
	}
	return m, true
}

func percent(price, base float64) float64 {
	return (price - base) / base * 100
}

// round2 rounds a percentage or price for records.
func round2(v float64) float64 { return math.Round(v*100) / 100 }

// signed reads a KIS difference with its sign code: 1 상한, 2 상승 are
// positive, 3 보합 is zero, 4 하한, 5 하락 are negative. Without a sign code
// the value's own sign is used.
func signed(value, sign any) (float64, bool) {
	amount, ok := number(value)
	if !ok {
		return 0, false
	}
	switch strings.TrimSpace(text(sign)) {
	case "1", "2":
		return math.Abs(amount), true
	case "3":
		return 0, true
	case "4", "5":
		return -math.Abs(amount), true
	case "":
		return amount, true
	default:
		return 0, false
	}
}

func text(value any) string {
	switch v := value.(type) {
	case string:
		return v
	case json.Number:
		return v.String()
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64)
	default:
		return ""
	}
}

func number(value any) (float64, bool) {
	raw := strings.ReplaceAll(strings.TrimSpace(text(value)), ",", "")
	if raw == "" {
		return 0, false
	}
	parsed, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(parsed) || math.IsInf(parsed, 0) {
		return 0, false
	}
	return parsed, true
}

// shortCode accepts a KRX short code: six ASCII letters or digits, upper-cased.
func shortCode(raw string) (string, bool) {
	code := strings.TrimSpace(raw)
	if len(code) != 6 {
		return "", false
	}
	for _, c := range code {
		if !(c >= '0' && c <= '9') && !(c >= 'A' && c <= 'Z') && !(c >= 'a' && c <= 'z') {
			return "", false
		}
	}
	return strings.ToUpper(code), true
}
