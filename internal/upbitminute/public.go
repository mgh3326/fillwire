package upbitminute

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	restBase = "https://api.upbit.com"
	pageSize = 200
)

// errRESTCooldown reports that the shared client's cooldown still has more
// than a second left, so no HTTP request was sent.
var errRESTCooldown = errors.New("Upbit REST rate-limit cooldown")

type publicClient struct {
	base string
	http *http.Client
	// Used by the single reconciliation loop. Apply one conservative budget
	// across quotation groups, leaving headroom for the parallel Python writer.
	next time.Time
}

func (p *publicClient) get(ctx context.Context, path string, query url.Values, out any, closedAt time.Time) (time.Time, error) {
	if wait := time.Until(p.next); wait > time.Second {
		return time.Time{}, errRESTCooldown
	} else if wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return time.Time{}, ctx.Err()
		case <-timer.C:
		}
	}
	p.next = time.Now().Add(200 * time.Millisecond)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.base+path+"?"+query.Encode(), nil)
	if err != nil {
		return time.Time{}, err
	}
	requestStarted := time.Now()
	resp, err := p.http.Do(req)
	roundTrip := time.Since(requestStarted)
	if err != nil {
		return time.Time{}, err
	}
	defer resp.Body.Close()
	exhausted := false
	for _, part := range strings.Split(resp.Header.Get("Remaining-Req"), ";") {
		exhausted = exhausted || strings.TrimSpace(part) == "sec=0"
	}
	switch resp.StatusCode {
	case http.StatusTeapot, http.StatusTooManyRequests:
		delay := time.Second
		if resp.StatusCode == http.StatusTeapot {
			delay = time.Minute
		}
		header := resp.Header.Get("Retry-After")
		if seconds, err := strconv.Atoi(header); err == nil && seconds > 0 && seconds <= 86400 {
			delay = max(delay, time.Duration(seconds)*time.Second)
		} else if until, err := http.ParseTime(header); err == nil {
			delay = max(delay, time.Until(until))
		}
		p.next = time.Now().Add(delay)
	default:
		if exhausted {
			p.next = time.Now().Add(time.Second)
		}
	}
	if resp.StatusCode != http.StatusOK {
		return time.Time{}, &statusError{path, resp.StatusCode}
	}
	if !closedAt.IsZero() && !ServerPast(resp.Header, roundTrip, closedAt) {
		return time.Time{}, errors.New("Upbit REST request did not establish a closed candle window")
	}
	const maxBody = 4 << 20
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	receivedAt := time.Now().UTC()
	if err != nil {
		return time.Time{}, err
	}
	if len(raw) > maxBody || len(raw) == 0 || strings.TrimSpace(string(raw)) == "null" {
		return time.Time{}, fmt.Errorf("Upbit %s: invalid response body", path)
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return time.Time{}, fmt.Errorf("Upbit %s: decode: %w", path, err)
	}
	return receivedAt, nil
}

type statusError struct {
	path   string
	status int
}

func (e *statusError) Error() string { return fmt.Sprintf("Upbit %s: HTTP %d", e.path, e.status) }

// Always collected, and the only markets whose collection coverage is recorded.
var fixedMarkets = []string{"KRW-BTC", "KRW-ETH", "KRW-XRP"}

// ServerPast reports whether a response proves that Upbit's clock had reached
// at when the request was sent. Upbit's authenticated HTTPS Date is in whole
// seconds. Subtracting the measured header round trip bounds the server time
// at the start of the request, including when the response was delayed.
func ServerPast(header http.Header, roundTrip time.Duration, at time.Time) bool {
	serverDate, err := http.ParseTime(header.Get("Date"))
	return err == nil && !serverDate.Add(-roundTrip).Before(at)
}

// TopMarkets returns up to n KRW markets from the current public market list,
// largest 24h trade value first.
func TopMarkets(ctx context.Context, client *http.Client, n int) ([]string, error) {
	p := &publicClient{base: restBase, http: client}
	markets, err := p.krwMarkets(ctx)
	if err != nil {
		return nil, err
	}
	return p.topMarkets(ctx, markets, n)
}

func (p *publicClient) krwMarkets(ctx context.Context) ([]string, error) {
	var pairs []struct {
		Market string `json:"market"`
	}
	if _, err := p.get(ctx, "/v1/market/all", nil, &pairs, time.Time{}); err != nil {
		return nil, err
	}
	available := make(map[string]bool)
	var markets []string
	for _, pair := range pairs {
		if validMarket(pair.Market) && !available[pair.Market] {
			available[pair.Market] = true
			markets = append(markets, pair.Market)
		}
	}
	if len(markets) == 0 {
		return nil, errors.New("Upbit market list has no KRW pairs")
	}
	return markets, nil
}

func (p *publicClient) targets(ctx context.Context, held []string, topN int) ([]string, error) {
	markets, err := p.krwMarkets(ctx)
	if err != nil {
		return nil, err
	}
	available := make(map[string]bool)
	for _, m := range markets {
		available[m] = true
	}
	selected := make(map[string]bool)
	for _, m := range fixedMarkets {
		selected[m] = true
	}
	for _, m := range held {
		if available[m] {
			selected[m] = true
		}
	}
	if topN > 0 {
		top, err := p.topMarkets(ctx, markets, topN)
		if err != nil {
			return nil, err
		}
		for _, m := range top {
			selected[m] = true
		}
	}
	targets := make([]string, 0, len(selected))
	for m := range selected {
		targets = append(targets, m)
	}
	slices.Sort(targets)
	return targets, nil
}

func (p *publicClient) topMarkets(ctx context.Context, markets []string, n int) ([]string, error) {
	type rank struct {
		market   string
		turnover *big.Rat
	}
	var ranked []rank
	for batch := range slices.Chunk(markets, 100) {
		var rows []struct {
			Market   string      `json:"market"`
			Turnover json.Number `json:"acc_trade_price_24h"`
		}
		if _, err := p.get(ctx, "/v1/ticker", url.Values{"markets": {strings.Join(batch, ",")}}, &rows, time.Time{}); err != nil {
			return nil, err
		}
		seen := make(map[string]bool)
		for _, row := range rows {
			value, ok := number(row.Turnover)
			if !ok || value.Sign() < 0 || !slices.Contains(batch, row.Market) || seen[row.Market] {
				return nil, errors.New("invalid Upbit ticker row")
			}
			seen[row.Market] = true
			ranked = append(ranked, rank{row.Market, value})
		}
		if len(seen) != len(batch) {
			return nil, errors.New("Upbit ticker response omitted markets")
		}
	}
	sort.Slice(ranked, func(i, j int) bool {
		cmp := ranked[i].turnover.Cmp(ranked[j].turnover)
		return cmp > 0 || cmp == 0 && ranked[i].market < ranked[j].market
	})
	var top []string
	for _, row := range ranked[:min(n, len(ranked))] {
		top = append(top, row.market)
	}
	return top, nil
}

type candleWire struct {
	Market string      `json:"market"`
	UTC    string      `json:"candle_date_time_utc"`
	Unit   int         `json:"unit"`
	Open   json.Number `json:"opening_price"`
	High   json.Number `json:"high_price"`
	Low    json.Number `json:"low_price"`
	Close  json.Number `json:"trade_price"`
	Base   json.Number `json:"candle_acc_trade_volume"`
	Quote  json.Number `json:"candle_acc_trade_price"`
}

// candles reads [from, until) where the span contains at most 200 calendar
// minutes. One response covers the entire span even for illiquid markets.
func (p *publicClient) candles(ctx context.Context, market string, from, until time.Time) (map[time.Time]Bar, error) {
	bars, _, err := p.candlePage(ctx, market, from, until)
	return bars, err
}

// candlePage is candles plus whether the page itself shows that it reached
// from: it is full, or it holds a candle older than from. A short page with
// neither is the start of the market's history or a truncated answer.
func (p *publicClient) candlePage(ctx context.Context, market string, from, until time.Time) (map[time.Time]Bar, bool, error) {
	count := int(until.Sub(from) / time.Minute)
	if count < 1 || count > pageSize {
		return nil, false, errors.New("invalid Upbit candle window")
	}
	query := url.Values{"market": {market}, "count": {strconv.Itoa(count)}, "to": {until.Format(time.RFC3339)}}
	var rows []candleWire
	received, err := p.get(ctx, "/v1/candles/minutes/1", query, &rows, until.Add(closeMargin))
	if err != nil {
		return nil, false, err
	}
	if len(rows) > count {
		return nil, false, errors.New("Upbit candle response exceeds count")
	}
	reached := len(rows) == count
	bars := make(map[time.Time]Bar)
	last := until
	for _, row := range rows {
		at, err := time.Parse("2006-01-02T15:04:05", row.UTC)
		if err != nil || at != at.Truncate(time.Minute) || !at.Before(last) || row.Unit != 1 || row.Market != market {
			return nil, false, errors.New("invalid or unordered Upbit candle row")
		}
		last = at
		if at.Before(from) {
			reached = true
			continue
		}
		var values [6]string
		for i, raw := range []json.Number{row.Open, row.High, row.Low, row.Close, row.Base, row.Quote} {
			v, ok := number(raw)
			if !ok || v.Sign() <= 0 {
				return nil, false, errors.New("invalid Upbit candle numeric field")
			}
			values[i] = decimal(v)
		}
		bars[at] = Bar{
			Market: market, Time: at, ReceivedAt: received, Source: SourceREST,
			Open: values[0], High: values[1], Low: values[2], Close: values[3],
			BaseVolume: values[4], QuoteVolume: values[5],
		}
	}
	return bars, reached, nil
}
