package krmovers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/mgh3326/fillwire/internal/gokis/kis"
)

const naverHost = "https://stock.naver.com"

// NaverHTTPClient is the read-only client for AT's domestic ranking endpoint.
type NaverHTTPClient struct {
	HTTP     *http.Client
	Interval time.Duration
	mu       sync.Mutex
	next     time.Time
}

func (c *NaverHTTPClient) FetchDomesticStockDefault(ctx context.Context, request NaverRequest) (any, error) {
	if request.PageSize <= 0 || request.PageSize > 100 || request.StartIdx < 0 {
		return nil, ErrBadPayload
	}
	if err := c.wait(ctx); err != nil {
		return nil, err
	}
	query := url.Values{}
	query.Set("tradeType", request.TradeType)
	query.Set("marketType", request.MarketType)
	query.Set("orderType", request.OrderType)
	query.Set("startIdx", fmt.Sprint(request.StartIdx))
	query.Set("pageSize", fmt.Sprint(request.PageSize))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, naverHost+"/api/domestic/market/stock/default?"+query.Encode(), nil)
	if err != nil {
		return nil, ErrTransport
	}
	req.Header.Set("User-Agent", "auto_trader ROB-222 read-model dry-run/1.0")
	req.Header.Set("Accept", "application/json")
	client := http.Client{Timeout: 10 * time.Second}
	if c.HTTP != nil {
		client = *c.HTTP
	}
	if client.Timeout <= 0 {
		client.Timeout = 10 * time.Second
	}
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	response, err := client.Do(req)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return nil, ErrTimeout
		}
		var netError net.Error
		if errors.As(err, &netError) && netError.Timeout() {
			return nil, ErrTimeout
		}
		return nil, ErrTransport
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return nil, &HTTPError{StatusCode: response.StatusCode}
	}
	decoder := json.NewDecoder(io.LimitReader(response.Body, 2<<20))
	decoder.UseNumber()
	var payload any
	if err := decoder.Decode(&payload); err != nil {
		return nil, ErrBadPayload
	}
	return payload, nil
}

func (c *NaverHTTPClient) wait(ctx context.Context) error {
	interval := c.Interval
	if interval == 0 {
		interval = 2 * time.Second
	}
	if interval < 0 {
		return nil
	}
	c.mu.Lock()
	now := time.Now()
	deadline := c.next
	if deadline.Before(now) {
		deadline = now
	}
	c.next = deadline.Add(interval)
	c.mu.Unlock()
	wait := deadline.Sub(now)
	if wait <= 0 {
		return nil
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ErrTimeout
	case <-timer.C:
		return nil
	}
}

const (
	kisFluctuationPath = "/uapi/domestic-stock/v1/ranking/fluctuation"
	kisVolumePath      = "/uapi/domestic-stock/v1/quotations/volume-rank"
	kisFluctuationTR   = "FHPST01700000"
	kisVolumeTR        = "FHPST01710000"
)

// KISRankingClient adapts the pinned read-only gokis transport to the two
// ranking reads used by the documented NXT fallback.
type KISRankingClient struct {
	Client *kis.Client
}

func NewKISRankingClient(client *kis.Client) *KISRankingClient {
	return &KISRankingClient{Client: client}
}

func kisError(err error) error {
	var apiError *kis.APIError
	if errors.As(err, &apiError) {
		if apiError.Status == 401 || apiError.Status == 403 || apiError.Status == 429 || apiError.Status >= 400 {
			return &HTTPError{StatusCode: apiError.Status}
		}
		return ErrBadPayload
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return ErrTimeout
	}
	var netError net.Error
	if errors.As(err, &netError) && netError.Timeout() {
		return ErrTimeout
	}
	return ErrTransport
}

func (c *KISRankingClient) read(ctx context.Context, path, tr string, query map[string]string) (any, error) {
	if c == nil || c.Client == nil {
		return nil, errorOutcomeError(ReasonSourceUnavailable)
	}
	var raw json.RawMessage
	if err := c.Client.Read(ctx, path, tr, query, &raw); err != nil {
		return nil, kisError(err)
	}
	decoder := json.NewDecoder(strings.NewReader(string(raw)))
	decoder.UseNumber()
	var payload struct {
		Output any `json:"output"`
	}
	if err := decoder.Decode(&payload); err != nil {
		return nil, ErrBadPayload
	}
	if payload.Output == nil {
		return nil, ErrBadPayload
	}
	return payload.Output, nil
}

type staticError string

func (e staticError) Error() string { return string(e) }

func errorOutcomeError(reason string) error { return staticError("krmovers: " + reason) }

func (c *KISRankingClient) FluctuationRank(ctx context.Context, market, direction string, limit int) (any, error) {
	rankSort := "0"
	if direction == "down" {
		rankSort = "3"
	}
	payload, err := c.read(ctx, kisFluctuationPath, kisFluctuationTR, map[string]string{
		"FID_COND_MRKT_DIV_CODE": market,
		"FID_COND_SCR_DIV_CODE":  "20170",
		"FID_INPUT_ISCD":         "0000",
		"FID_DIV_CLS_CODE":       "0",
		"FID_RANK_SORT_CLS_CODE": rankSort,
		"FID_INPUT_CNT_1":        "0",
		"FID_PRC_CLS_CODE":       "0",
		"FID_INPUT_PRICE_1":      "",
		"FID_INPUT_PRICE_2":      "",
		"FID_VOL_CNT":            "",
		"FID_TRGT_CLS_CODE":      "0",
		"FID_TRGT_EXLS_CLS_CODE": "0",
		"FID_RSFL_RATE1":         "",
		"FID_RSFL_RATE2":         "",
	})
	if err != nil {
		return nil, err
	}
	rows, ok := asRows(payload)
	if !ok {
		return nil, ErrBadPayload
	}
	rows = sortFluctuationRows(rows, direction)
	if len(rows) > limit {
		rows = rows[:limit]
	}
	return rows, nil
}

func sortFluctuationRows(rows []map[string]any, direction string) []map[string]any {
	out := append([]map[string]any(nil), rows...)
	if direction == "down" {
		negative := out[:0]
		for _, row := range out {
			if raw, ok := scalarString(first(row, "prdy_ctrt")); ok {
				if strings.HasPrefix(strings.TrimSpace(raw), "-") {
					negative = append(negative, row)
				}
			}
		}
		out = negative
	}
	rate := func(row map[string]any) string {
		value, _ := scalarString(first(row, "prdy_ctrt"))
		return strings.ReplaceAll(value, ",", "")
	}
	sort.SliceStable(out, func(i, j int) bool {
		left, okL := parseDecimal(rate(out[i]))
		right, okR := parseDecimal(rate(out[j]))
		if !okL || !okR {
			return false
		}
		return decimalLess(left, right, direction == "up")
	})
	return out
}

// decimalLess compares exact decimal text. descending=true is AT's up ordering;
// false is its down ordering. Equal values keep provider order, as Python sort does.
func decimalLess(left, right string, descending bool) bool {
	l, okL := new(big.Rat).SetString(left)
	r, okR := new(big.Rat).SetString(right)
	if !okL || !okR {
		return false
	}
	cmp := l.Cmp(r)
	if descending {
		return cmp > 0
	}
	return cmp < 0
}

func (c *KISRankingClient) VolumeRank(ctx context.Context, market string, limit int) (any, error) {
	payload, err := c.read(ctx, kisVolumePath, kisVolumeTR, map[string]string{
		"FID_COND_MRKT_DIV_CODE": market,
		"FID_COND_SCR_DIV_CODE":  "20171",
		"FID_INPUT_ISCD":         "0000",
		"FID_DIV_CLS_CODE":       "0",
		"FID_BLNG_CLS_CODE":      "1",
		"FID_TRGT_CLS_CODE":      "11111111",
		"FID_TRGT_EXLS_CLS_CODE": "0000001100",
		"FID_INPUT_PRICE_1":      "0",
		"FID_INPUT_PRICE_2":      "1000000",
		"FID_VOL_CNT":            "100000",
		"FID_INPUT_DATE_1":       "",
	})
	if err != nil {
		return nil, err
	}
	rows, ok := asRows(payload)
	if !ok {
		return nil, ErrBadPayload
	}
	if len(rows) > limit {
		rows = rows[:limit]
	}
	return rows, nil
}
