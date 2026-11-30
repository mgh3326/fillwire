package dailycandle

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/ratebudget"
)

// TossHost is the Toss Securities open API.
const (
	TossHost       = "https://openapi.tossinvest.com"
	tossCandles    = "/api/v1/candles"
	tossPageMax    = 200
	tossDailyPages = 50
)

// TossClient reads GET /api/v1/candles?interval=1d&adjusted=true, the call
// fetch_daily_toss_unclamped makes for both KR and US symbols. The token is
// read from the shared cache; Toss allows one live token per client, so this
// client never issues or refreshes one.
//
// The origin is pinned to TossHost: the client carries the shared Toss bearer
// token auto_trader orders with, so no configuration can point it elsewhere.
// Tests reach fixtures through the HTTP client's transport, never by host.
type TossClient struct {
	Token TokenSource
	HTTP  *http.Client
	// Budget is fillwire's ratebudget for the Toss MARKET_DATA_CHART group
	// (decision/2026-11-30/fillwire-toss-rest-allowed); one slot per page.
	// Nil means no budget (tests only).
	Budget *ratebudget.Limiter
	Sleep  func(context.Context, time.Duration) error
}

type tossCandle struct {
	timestamp string
	date      string
	open      string
	high      string
	low       string
	close     string
	volume    string
}

// Daily is fetch_kr_daily_toss(symbol, n, max_pages=50): pages of at most 200
// walked back through nextBefore, de-duplicated by timestamp, the newest n.
// The bar date is the timestamp's own calendar date (pandas Timestamp.date()),
// and value is close*volume.
func (c *TossClient) Daily(ctx context.Context, target Target, n int, source string) ([]Bar, error) {
	if n < 1 {
		return nil, ErrMalformed
	}
	started := time.Now()
	remaining := n
	before := ""
	var candles []tossCandle
	for range tossDailyPages {
		page, next, err := c.page(ctx, target.Symbol, min(remaining, tossPageMax), before)
		if err != nil {
			return nil, err
		}
		candles = append(candles, page...)
		remaining -= len(page)
		if remaining <= 0 || next == "" {
			break
		}
		before = next
	}
	// drop_duplicates(subset=["datetime"]) keeps the first; then sort by
	// datetime and tail(n).
	seen := map[string]bool{}
	unique := candles[:0:0]
	for _, candle := range candles {
		instant, _ := time.Parse(time.RFC3339Nano, candle.timestamp)
		key := instant.UTC().Format(time.RFC3339Nano)
		if seen[key] {
			continue
		}
		seen[key] = true
		unique = append(unique, candle)
	}
	sort.SliceStable(unique, func(i, j int) bool {
		left, _ := time.Parse(time.RFC3339Nano, unique[i].timestamp)
		right, _ := time.Parse(time.RFC3339Nano, unique[j].timestamp)
		return left.Before(right)
	})
	if len(unique) > n {
		unique = unique[len(unique)-n:]
	}
	// _to_daily_frame then sorts by date (stable) before conversion.
	sort.SliceStable(unique, func(i, j int) bool { return unique[i].date < unique[j].date })
	rows := make([]rawBar, 0, len(unique))
	for _, candle := range unique {
		candle := candle
		rows = append(rows, rawBar{
			date: candle.date, open: &candle.open, high: &candle.high, low: &candle.low,
			close: candle.close, volume: &candle.volume,
		})
	}
	return convert(rows, target, source, started)
}

func (c *TossClient) page(ctx context.Context, symbol string, count int, before string) ([]tossCandle, string, error) {
	if c.Token == nil {
		return nil, "", ErrTokenUnavailable
	}
	if err := c.acquire(ctx); err != nil {
		return nil, "", err
	}
	token, err := c.Token(ctx)
	if err != nil || token == "" || strings.ContainsAny(token, "\r\n") {
		return nil, "", ErrTokenUnavailable
	}
	query := url.Values{}
	query.Set("symbol", symbol)
	query.Set("interval", "1d")
	query.Set("count", strconv.Itoa(count))
	if before != "" {
		query.Set("before", before)
	}
	query.Set("adjusted", "true")
	header := http.Header{}
	header.Set("Authorization", "Bearer "+token)
	header.Set("Accept", "application/json")
	body, status, retryAfter, err := getJSONRetry(ctx, c.HTTP, TossHost+tossCandles+"?"+query.Encode(), header)
	if c.Budget != nil {
		// A 429's Retry-After keeps the endpoint closed for as long as Toss
		// asked; without one the budget's own backoff applies.
		c.Budget.Observe(TossBudgetKey, ratebudget.Outcome{StatusCode: status, Err: transportErr(status, err), RetryAfter: retryAfter})
	}
	if err != nil {
		return nil, "", err
	}
	var payload map[string]any
	if err := decodeJSON(body, &payload); err != nil {
		return nil, "", err
	}
	// parse_toss_response unwraps a "result" envelope.
	if result, ok := payload["result"]; ok {
		inner, ok := result.(map[string]any)
		if !ok {
			return nil, "", ErrMalformed
		}
		payload = inner
	}
	list, ok := payload["candles"].([]any)
	if !ok {
		return nil, "", ErrMalformed
	}
	candles := make([]tossCandle, 0, len(list))
	for _, item := range list {
		row, ok := item.(map[string]any)
		if !ok {
			return nil, "", ErrMalformed
		}
		var candle tossCandle
		fields := []struct {
			key  string
			into *string
		}{
			{"timestamp", &candle.timestamp}, {"openPrice", &candle.open}, {"highPrice", &candle.high},
			{"lowPrice", &candle.low}, {"closePrice", &candle.close}, {"volume", &candle.volume},
		}
		for _, field := range fields {
			text, err := requiredText(row, field.key)
			if err != nil {
				return nil, "", err
			}
			*field.into = text
		}
		instant, err := time.Parse(time.RFC3339Nano, candle.timestamp)
		if err != nil {
			return nil, "", ErrMalformed
		}
		candle.date = instant.Format("2006-01-02")
		candles = append(candles, candle)
	}
	next := ""
	if raw, ok := payload["nextBefore"]; ok && raw != nil {
		text, ok := raw.(string)
		if !ok {
			return nil, "", ErrMalformed
		}
		next = text
	}
	return candles, next, nil
}

// TossBudgetKey is the ratebudget key of the Toss candle read: provider
// "toss", the one account_ref fillwire uses, and the MARKET_DATA_CHART group
// with the path.
var TossBudgetKey = ratebudget.Key{Provider: "toss", AccountRef: "live", Endpoint: "MARKET_DATA_CHART|" + tossCandles}

// NewTossBudget is the Toss provider budget: rate requests per second for the
// MARKET_DATA_CHART group, of which share is this process's fixed part.
func NewTossBudget(rate float64, share float64) (*ratebudget.Limiter, error) {
	burst := max(int(rate), 1)
	return ratebudget.New(ratebudget.Config{
		Providers: []ratebudget.Provider{{
			Name: TossBudgetKey.Provider, AccountRef: TossBudgetKey.AccountRef,
			Limit:     ratebudget.Limit{Rate: rate, Burst: burst},
			Endpoints: []ratebudget.Endpoint{{Name: TossBudgetKey.Endpoint, Limit: ratebudget.Limit{Rate: rate, Burst: burst}}},
		}},
		ResearchShare: share,
	})
}

// acquire waits for a budget slot. A rate refusal waits its RetryAfter; an
// open circuit (repeated failures) fails the page so the lane moves on.
func (c *TossClient) acquire(ctx context.Context) error {
	if c.Budget == nil {
		return ctx.Err()
	}
	for {
		err := c.Budget.Acquire(TossBudgetKey)
		if err == nil {
			return nil
		}
		var refusal *ratebudget.Refusal
		if !errors.As(err, &refusal) || refusal.Code != ratebudget.CodeRateLimited {
			return fmt.Errorf("%w: %v", ErrRateLimited, err)
		}
		wait := max(refusal.RetryAfter, 20*time.Millisecond)
		if sleepErr := sleepCtx(ctx, c.Sleep, wait); sleepErr != nil {
			return sleepErr
		}
	}
}

// transportErr is the ratebudget view of a request: a transport failure (no
// status) counts as a circuit failure; HTTP statuses speak for themselves.
func transportErr(status int, err error) error {
	if err != nil && status == 0 {
		return err
	}
	return nil
}

func sleepCtx(ctx context.Context, sleep func(context.Context, time.Duration) error, delay time.Duration) error {
	if sleep != nil {
		return sleep(ctx, delay)
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
