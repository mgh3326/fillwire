package dailycandle

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/netpolicy"
)

// Binance USD-M daily bars (hk 7644). This lane writes the rows auto_trader's
// scripts/collect_binance_usdm_daily.py writes (hk 7584; auto_trader
// 1794ede52, app/services/brokers/binance/usdm_daily_klines.py and
// app/services/candidate_scoring/usdm_daily.py):
//
//   - Unsigned GETs on the Futures Demo public data host only, the host the
//     collector pins: unsigned, no key, no account or order path.
//   - Universe: the trading USDT-margined perpetuals of exchangeInfo, the
//     largest by 24h quote volume (a symbol without a figure last, then by
//     name), 200 by default; or the given symbols, each checked against
//     exchangeInfo.
//   - Closed bars only: Binance returns the in-progress day too; a row whose
//     close time is after the run's start is dropped before its numbers are
//     read. Open times must be aligned to 00:00 UTC.
//   - Numbers are float(Decimal(text)) bound as repr(float): non-finite and
//     negative values fail the symbol.
//   - The bar is open..close, base volume (index 5) and quote volume (index 7),
//     source binance_usdm_demo_klines, is_closed TRUE.

// USDMHost is the Futures Demo public data host the hk 7584 collector reads.
// It is the only non-loopback host this lane accepts.
const USDMHost = "https://demo-fapi.binance.com"

// The public market-data paths this lane calls; every request is a GET.
const (
	usdmExchangeInfoPath = "/fapi/v1/exchangeInfo"
	usdmTickerPath       = "/fapi/v1/ticker/24hr"
	usdmKlinesPath       = "/fapi/v1/klines"
)

const (
	// USDMMaxLimit is the collector's kline count bound (1..100, weight 1).
	USDMMaxLimit = 100
	// USDMDefaultLimit is the collector's --limit default.
	USDMDefaultLimit = 100
	// USDMDefaultMaxSymbols is the collector's --max-symbols default.
	USDMDefaultMaxSymbols = 200
	// USDMRate is the collector's kline spacing (0.1 s between symbols).
	USDMRate = 10

	usdmQuoteAsset = "USDT"
	dayMillis      = int64(24 * time.Hour / time.Millisecond)
)

// ErrNotTradable is a requested symbol that is not a trading USDT perpetual.
var ErrNotTradable = errors.New("dailycandle: not a trading USDT perpetual")

// ErrUSDMHost refuses any host but the Futures Demo data host (or loopback
// http for tests).
var ErrUSDMHost = errors.New("dailycandle: binance-usdm host must be " + USDMHost)

// ValidateUSDMHost is the exact host allowlist: https://demo-fapi.binance.com
// with no port, path, user info, query or fragment; or http to a loopback
// address (tests and local smoke).
func ValidateUSDMHost(raw string) error {
	parsed, err := url.Parse(raw)
	if err != nil || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" ||
		(parsed.Path != "" && parsed.Path != "/") {
		return ErrUSDMHost
	}
	switch parsed.Scheme {
	case "https":
		if parsed.Host == "demo-fapi.binance.com" {
			return nil
		}
	case "http":
		if parsed.Hostname() != "" && netpolicy.IsLoopbackHost(parsed.Hostname()) {
			return nil
		}
	}
	return ErrUSDMHost
}

// USDMClient reads the Futures Demo public market data.
type USDMClient struct {
	Host string
	HTTP *http.Client
	// Cutoff is the closed-bar cutoff: the collector takes it once, when the
	// run starts. Zero means the time of each request.
	Cutoff time.Time
	// Limiter spaces kline requests (the collector sleeps 0.1 s between
	// symbols).
	Limiter *Limiter
}

func (c *USDMClient) host() string {
	if c.Host == "" {
		return USDMHost
	}
	return strings.TrimRight(c.Host, "/")
}

func (c *USDMClient) get(ctx context.Context, path string, query url.Values, target any) error {
	if err := ValidateUSDMHost(c.host()); err != nil {
		return err
	}
	address := c.host() + path
	if len(query) > 0 {
		address += "?" + query.Encode()
	}
	header := http.Header{}
	header.Set("Accept", "application/json")
	body, _, err := getJSON(ctx, c.HTTP, address, header)
	if err != nil {
		return err
	}
	return decodeJSON(body, target)
}

// Tradable is usdm_tradable_symbols(GET /fapi/v1/exchangeInfo): the trading
// USDT-margined perpetuals as symbol -> baseAsset.
func (c *USDMClient) Tradable(ctx context.Context) (map[string]string, error) {
	var payload any
	if err := c.get(ctx, usdmExchangeInfoPath, nil, &payload); err != nil {
		return nil, err
	}
	return USDMTradableSymbols(payload)
}

// USDMTradableSymbols is usdm_tradable_symbols on a decoded payload.
func USDMTradableSymbols(payload any) (map[string]string, error) {
	object, ok := payload.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("%w: exchangeInfo", ErrMalformed)
	}
	symbols, ok := object["symbols"].([]any)
	if !ok {
		return nil, fmt.Errorf("%w: exchangeInfo symbols", ErrMalformed)
	}
	tradable := map[string]string{}
	for _, raw := range symbols {
		item, ok := raw.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("%w: exchangeInfo symbol", ErrMalformed)
		}
		symbol, symbolOK := item["symbol"].(string)
		base, baseOK := item["baseAsset"].(string)
		if item["status"] == "TRADING" && item["contractType"] == "PERPETUAL" &&
			item["quoteAsset"] == usdmQuoteAsset && symbolOK && baseOK {
			tradable[symbol] = base
		}
	}
	return tradable, nil
}

// QuoteVolumes reads GET /fapi/v1/ticker/24hr: the 24h quote volume of each
// tradable symbol, as an exact decimal. A figure that is not a finite,
// non-negative number is left out, as the collector does.
func (c *USDMClient) QuoteVolumes(ctx context.Context, tradable map[string]string) (map[string]*big.Rat, error) {
	var payload any
	if err := c.get(ctx, usdmTickerPath, nil, &payload); err != nil {
		return nil, err
	}
	return USDMQuoteVolumes(payload, tradable)
}

// USDMQuoteVolumes is the collector's ticker loop on a decoded payload.
func USDMQuoteVolumes(payload any, tradable map[string]string) (map[string]*big.Rat, error) {
	items, ok := payload.([]any)
	if !ok {
		return nil, fmt.Errorf("%w: ticker/24hr", ErrMalformed)
	}
	volumes := map[string]*big.Rat{}
	for _, raw := range items {
		item, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		symbol, ok := item["symbol"].(string)
		if !ok {
			continue
		}
		if _, ok := tradable[symbol]; !ok {
			continue
		}
		volume, err := exactDecimal(item["quoteVolume"])
		if err != nil {
			continue
		}
		volumes[symbol] = volume
	}
	return volumes, nil
}

// SelectUSDMSymbols is select_usdm_symbols: the largest maxSymbols tradable
// symbols by 24h quote volume; a symbol without a figure ranks last, then by
// name, so the choice is deterministic. Volumes compare exactly (Decimal),
// never as floats.
func SelectUSDMSymbols(tradable map[string]string, volumes map[string]*big.Rat, maxSymbols int) ([]string, error) {
	if maxSymbols <= 0 {
		return nil, errors.New("dailycandle: max symbols must be positive")
	}
	ordered := make([]string, 0, len(tradable))
	for symbol := range tradable {
		ordered = append(ordered, symbol)
	}
	sort.Slice(ordered, func(i, j int) bool {
		left, leftOK := volumes[ordered[i]]
		right, rightOK := volumes[ordered[j]]
		if leftOK != rightOK {
			return leftOK
		}
		if leftOK {
			if cmp := left.Cmp(right); cmp != 0 {
				return cmp > 0
			}
		}
		return ordered[i] < ordered[j]
	})
	if len(ordered) > maxSymbols {
		ordered = ordered[:maxSymbols]
	}
	return ordered, nil
}

// ResolveUSDM reads exchangeInfo and, for the exchange universe, the 24h
// ticker. It returns the tradable map (symbol -> baseAsset, which the runner
// needs to refuse a non-tradable target and to seed the instrument) and the
// selected targets (none unless exchangeUniverse).
func ResolveUSDM(ctx context.Context, client *USDMClient, exchangeUniverse bool, maxSymbols int) (map[string]string, []Target, error) {
	tradable, err := client.Tradable(ctx)
	if err != nil {
		return nil, nil, err
	}
	if !exchangeUniverse {
		return tradable, nil, nil
	}
	volumes, err := client.QuoteVolumes(ctx, tradable)
	if err != nil {
		return nil, nil, err
	}
	selected, err := SelectUSDMSymbols(tradable, volumes, maxSymbols)
	if err != nil {
		return nil, nil, err
	}
	targets := make([]Target, len(selected))
	for index, symbol := range selected {
		targets[index] = Target{Market: MarketBinanceUSDM, Symbol: symbol, Partition: PartitionBinance}
	}
	return tradable, targets, nil
}

// Daily is one GET /fapi/v1/klines?symbol=..&interval=1d&limit=n, closed bars
// only. n is the request count (1..100), as the collector's --limit: the
// in-progress day is part of it and then dropped.
func (c *USDMClient) Daily(ctx context.Context, target Target, n int) ([]Bar, error) {
	if n < 1 || n > USDMMaxLimit {
		return nil, fmt.Errorf("dailycandle: binance-usdm limit must be 1..%d", USDMMaxLimit)
	}
	if err := c.Limiter.Wait(ctx); err != nil {
		return nil, err
	}
	cutoff := c.Cutoff
	if cutoff.IsZero() {
		cutoff = time.Now()
	}
	started := time.Now()
	query := url.Values{}
	query.Set("symbol", target.Symbol)
	query.Set("interval", "1d")
	query.Set("limit", strconv.Itoa(n))
	var payload any
	if err := c.get(ctx, usdmKlinesPath, query, &payload); err != nil {
		return nil, err
	}
	return ParseUSDMKlines(target, payload, cutoff, started)
}

// ParseUSDMKlines is parse_usdm_daily_klines: closed daily bars from one
// klines payload. A malformed row fails the whole symbol instead of storing
// a short series; the in-progress row is dropped before its numbers are
// read, as the collector does.
func ParseUSDMKlines(target Target, payload any, cutoff, started time.Time) ([]Bar, error) {
	rows, ok := payload.([]any)
	if !ok {
		return nil, fmt.Errorf("%w: klines payload", ErrMalformed)
	}
	bars := make([]Bar, 0, len(rows))
	for _, raw := range rows {
		row, ok := raw.([]any)
		if !ok || len(row) < 8 {
			return nil, fmt.Errorf("%w: kline row", ErrMalformed)
		}
		openMillis, openErr := klineMillis(row[0])
		closeMillis, closeErr := klineMillis(row[6])
		if openErr != nil || closeErr != nil {
			return nil, fmt.Errorf("%w: kline time", ErrMalformed)
		}
		if openMillis%dayMillis != 0 || closeMillis < openMillis {
			return nil, fmt.Errorf("%w: unaligned kline", ErrMalformed)
		}
		// close_time > now: still in progress.
		if time.UnixMilli(closeMillis).After(cutoff) {
			continue
		}
		bar := Bar{
			Market: target.Market, Symbol: target.Symbol, Partition: target.Partition,
			Date:   time.UnixMilli(openMillis).UTC().Format("2006-01-02"),
			Source: SourceBinanceUSDMDemoKlines, FetchStartedAt: started.UTC(),
		}
		fields := []struct {
			into  *string
			index int
		}{{&bar.Open, 1}, {&bar.High, 2}, {&bar.Low, 3}, {&bar.Close, 4}, {&bar.Volume, 5}, {&bar.Value, 7}}
		for _, field := range fields {
			text, err := usdmNumber(row[field.index])
			if err != nil {
				return nil, fmt.Errorf("%w: kline number", ErrMalformed)
			}
			*field.into = text
		}
		bars = append(bars, bar)
	}
	return bars, nil
}

// klineMillis is Python int() of a kline time: a JSON integer, a float
// (truncated) or a decimal integer string.
func klineMillis(value any) (int64, error) {
	switch typed := value.(type) {
	case json.Number:
		if whole, err := typed.Int64(); err == nil {
			return whole, nil
		}
		fraction, err := typed.Float64()
		if err != nil || fraction != fraction || fraction > 9e18 || fraction < -9e18 {
			return 0, errNumber
		}
		return int64(fraction), nil
	case string:
		return strconv.ParseInt(strings.TrimSpace(typed), 10, 64)
	}
	return 0, errNumber
}

// scalarText is Python's str(value) of a kline or ticker number as Decimal
// reads it: a string as sent, a JSON number as its literal. Anything else
// (null, bool, object) is not a number.
func scalarText(value any) (string, bool) {
	switch typed := value.(type) {
	case string:
		return typed, true
	case json.Number:
		return typed.String(), true
	}
	return "", false
}

// usdmNumber is _decimal then float then numeric_bind: a finite,
// non-negative number rendered as repr(float). Decimal("-0") is not
// negative, and float of it is -0.0, which repr writes as "-0.0".
func usdmNumber(value any) (string, error) {
	raw, ok := scalarText(value)
	if !ok {
		return "", errNumber
	}
	text, parsed, err := numberText(raw)
	if err != nil || parsed < 0 {
		return "", errNumber
	}
	return text, nil
}

// exactDecimal is _decimal for ranking: the exact value of a finite,
// non-negative decimal. Absurdly long or large texts are refused rather than
// expanded.
func exactDecimal(value any) (*big.Rat, error) {
	raw, ok := scalarText(value)
	if !ok {
		return nil, errNumber
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || len(trimmed) > 100 {
		return nil, errNumber
	}
	for _, r := range trimmed {
		switch {
		case r >= '0' && r <= '9', r == '.', r == '+', r == '-', r == 'e', r == 'E':
		default:
			return nil, errNumber
		}
	}
	if mantissa, exponent, found := strings.Cut(strings.ToLower(trimmed), "e"); found {
		power, err := strconv.Atoi(exponent)
		if err != nil || power > 400 || power < -400 || mantissa == "" {
			return nil, errNumber
		}
	}
	parsed, ok := new(big.Rat).SetString(trimmed)
	if !ok || parsed.Sign() < 0 {
		return nil, errNumber
	}
	return parsed, nil
}
