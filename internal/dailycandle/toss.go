package dailycandle

import (
	"context"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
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
type TossClient struct {
	Token TokenSource
	Host  string
	HTTP  *http.Client
	// Limiter is the MARKET_DATA_CHART budget (auto_trader: 5/s), per page.
	Limiter *Limiter
}

func (c *TossClient) host() string {
	if c.Host == "" {
		return TossHost
	}
	return strings.TrimRight(c.Host, "/")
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
	if err := ValidateHost(c.host()); err != nil {
		return nil, err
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
	if err := c.Limiter.Wait(ctx); err != nil {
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
	body, _, err := getJSON(ctx, c.HTTP, c.host()+tossCandles+"?"+query.Encode(), header)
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
