// Package usmovers implements the credential-backed US movers sources for the
// event scheduler. It writes the existing AT-owned insert-only snapshot rows.
package usmovers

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
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mgh3326/fillwire/internal/krmovers"
	"github.com/mgh3326/fillwire/internal/marketminute"
)

const (
	SourceAlpaca   = "alpaca_screener"
	SourceBenzinga = "benzinga_market_movers"
	alpacaHost     = "https://data.alpaca.markets"
	benzingaHost   = "https://api.benzinga.com"
	moversPath     = "/v1beta1/screener/stocks/movers"
	activePath     = "/v1beta1/screener/stocks/most-actives"
	benzingaPath   = "/api/v1/market/movers"
)

var runNamespace = uuid.MustParse("6510c0de-0000-4000-8000-0000006510aa")

// RunIDFor matches auto_trader hk 6510 uuid5(namespace, UTC isoformat).
func RunIDFor(snapshotAt time.Time) uuid.UUID {
	return uuid.NewSHA1(runNamespace, []byte(snapshotAt.UTC().Truncate(time.Second).Format("2006-01-02T15:04:05+00:00")))
}

type row struct {
	Symbol     string            `json:"symbol"`
	Rank       int               `json:"rank"`
	Name       *string           `json:"name,omitempty"`
	Price      *string           `json:"price,omitempty"`
	Change     *string           `json:"change,omitempty"`
	Rate       *string           `json:"rate,omitempty"`
	Volume     *int64            `json:"volume,omitempty"`
	TradeValue *string           `json:"trade_value,omitempty"`
	Reasons    map[string]string `json:"field_reasons,omitempty"`
	Basis      string            `json:"trade_value_basis,omitempty"`
}
type outcome struct {
	Status     string    `json:"status"`
	Reason     string    `json:"reason,omitempty"`
	Rows       []row     `json:"rows,omitempty"`
	ReceivedAt time.Time `json:"received_at,omitempty"`
}
type summary struct {
	Session     string             `json:"session,omitempty"`
	TradingDate string             `json:"trading_date,omitempty"`
	Surfaces    map[string]outcome `json:"surfaces,omitempty"`
}

type Source struct {
	HTTP             *http.Client
	Calendar         *marketminute.Calendar
	DB               *pgxpool.Pool
	Store            surfaceWriter
	Now              func() time.Time
	RegularInterval  time.Duration
	ExtendedInterval time.Duration
	nextInterval     time.Duration
}

type surfaceWriter interface {
	WriteSurface(context.Context, uuid.UUID, time.Time, string, krmovers.SurfaceReport) (int, bool, error)
}

func (s *Source) IntervalAfterPoll() time.Duration { return s.nextInterval }

func (s *Source) Poll(ctx context.Context, previous json.RawMessage) (json.RawMessage, any, error) {
	if s.Calendar == nil {
		return nil, nil, errors.New("usmovers: source is not configured")
	}
	now := time.Now
	if s.Now != nil {
		now = s.Now
	}
	at := now().UTC().Truncate(time.Second)
	local := at.In(marketminute.Eastern)
	if s.ExtendedInterval > 0 {
		s.nextInterval = s.ExtendedInterval
	} else {
		s.nextInterval = 5 * time.Minute
	}
	tradingDate := local.Format("2006-01-02")
	openAt, closeAt, open := s.Calendar.USRegularBounds(at)
	if !open || local.Before(time.Date(local.Year(), local.Month(), local.Day(), 4, 0, 0, 0, marketminute.Eastern)) || !local.Before(time.Date(local.Year(), local.Month(), local.Day(), 20, 0, 0, 0, marketminute.Eastern)) {
		return previous, summary{TradingDate: tradingDate}, nil
	}
	session := "us_regular"
	if local.Before(openAt) {
		session = "us_pre"
	} else if !local.Before(closeAt) {
		session = "us_post"
	}
	if session == "us_regular" {
		if s.RegularInterval > 0 {
			s.nextInterval = s.RegularInterval
		} else {
			s.nextInterval = 2 * time.Minute
		}
	}
	if s.Store == nil {
		return nil, nil, errors.New("usmovers: source is not configured")
	}
	cred, alpacaOK := AlpacaCredentialsFromEnv()
	benzingaKey := strings.TrimSpace(getenv("BENZINGA_API_KEY"))
	client := s.HTTP
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	}
	result := summary{Session: session, TradingDate: tradingDate, Surfaces: map[string]outcome{}}
	if !alpacaOK {
		for _, side := range []string{"up", "down", "active"} {
			result.Surfaces[surface(SourceAlpaca, session, side)] = outcome{Status: "error", Reason: "source_unavailable", ReceivedAt: at}
		}
	} else {
		payload, err := getJSON(ctx, client, alpacaHost+moversPath, map[string]string{"top": "20"}, cred.Key, cred.Secret, false)
		if err != nil {
			putError(result.Surfaces, SourceAlpaca, session, []string{"up", "down"}, classify(err), at)
		} else {
			for _, side := range []string{"up", "down"} {
				parsed := parseAlpaca(payload, side)
				parsed.ReceivedAt = now().UTC()
				result.Surfaces[surface(SourceAlpaca, session, side)] = parsed
			}
		}
		if err := pace(ctx); err != nil {
			result.Surfaces[surface(SourceAlpaca, session, "active")] = outcome{Status: "error", Reason: "timeout", ReceivedAt: now().UTC()}
		} else if payload, err := getJSON(ctx, client, alpacaHost+activePath, map[string]string{"top": "50"}, cred.Key, cred.Secret, false); err != nil {
			result.Surfaces[surface(SourceAlpaca, session, "active")] = outcome{Status: "error", Reason: classify(err), ReceivedAt: now().UTC()}
		} else {
			parsed := parseActives(payload)
			parsed.ReceivedAt = now().UTC()
			result.Surfaces[surface(SourceAlpaca, session, "active")] = parsed
		}
	}
	if benzingaKey == "" {
		for _, side := range []string{"up", "down"} {
			result.Surfaces[surface(SourceBenzinga, session, side)] = outcome{Status: "error", Reason: "source_unavailable", ReceivedAt: at}
		}
	} else {
		if err := pace(ctx); err != nil {
			putError(result.Surfaces, SourceBenzinga, session, []string{"up", "down"}, "timeout", now().UTC())
		} else if payload, err := getJSON(ctx, client, benzingaHost+benzingaPath, map[string]string{"token": benzingaKey}, "", "", true); err != nil {
			putError(result.Surfaces, SourceBenzinga, session, []string{"up", "down"}, classify(err), now().UTC())
		} else {
			for _, side := range []string{"up", "down"} {
				parsed := parseBenzinga(payload, side)
				parsed.ReceivedAt = now().UTC()
				result.Surfaces[surface(SourceBenzinga, session, side)] = parsed
			}
		}
	}
	if err := s.persist(ctx, at, tradingDate, result); err != nil {
		return previous, result, err
	}
	cursor, _ := json.Marshal(map[string]string{"last_snapshot_at": at.Format(time.RFC3339)})
	return cursor, result, nil
}

type credentials struct{ Key, Secret string }

var getenv = func(k string) string { return strings.TrimSpace(os.Getenv(k)) }

func AlpacaCredentialsFromEnv() (credentials, bool) {
	key, secret := getenv("ALPACA_DATA_API_KEY_ID"), getenv("ALPACA_DATA_API_SECRET_KEY")
	if key != "" || secret != "" {
		if key == "" || secret == "" {
			return credentials{}, false
		}
		return credentials{key, secret}, true
	}
	key, secret = getenv("ALPACA_PAPER_API_KEY"), getenv("ALPACA_PAPER_API_SECRET")
	return credentials{key, secret}, key != "" && secret != ""
}
func surface(source, session, side string) string { return "us:" + source + ":" + session + ":" + side }
func putError(dst map[string]outcome, source, session string, sides []string, reason string, at time.Time) {
	for _, side := range sides {
		dst[surface(source, session, side)] = outcome{Status: "error", Reason: reason, ReceivedAt: at}
	}
}
func pace(ctx context.Context) error {
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
func getJSON(ctx context.Context, c *http.Client, endpoint string, q map[string]string, key, secret string, token bool) (map[string]any, error) {
	u, _ := url.Parse(endpoint)
	values := u.Query()
	for k, v := range q {
		values.Set(k, v)
	}
	u.RawQuery = values.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	if key != "" {
		req.Header.Set("APCA-API-KEY-ID", key)
		req.Header.Set("APCA-API-SECRET-KEY", secret)
	}
	resp, err := c.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		return nil, errors.New("redirect")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("http %d", resp.StatusCode)
	}
	media := strings.TrimSpace(strings.Split(resp.Header.Get("Content-Type"), ";")[0])
	if media != "application/json" {
		return nil, errors.New("bad response")
	}
	var out map[string]any
	dec := json.NewDecoder(io.LimitReader(resp.Body, 2<<20))
	dec.UseNumber()
	if err := dec.Decode(&out); err != nil || out == nil {
		return nil, errors.New("bad response")
	}
	return out, nil
}
func classify(err error) string {
	if err == nil {
		return ""
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	var n net.Error
	if errors.As(err, &n) {
		if n.Timeout() {
			return "timeout"
		}
		return "transport"
	}
	if strings.Contains(err.Error(), "http 401") || strings.Contains(err.Error(), "http 403") {
		return "auth"
	}
	if strings.Contains(err.Error(), "http 429") {
		return "rate_limited"
	}
	if strings.Contains(err.Error(), "http 5") {
		return "http_5xx"
	}
	if strings.Contains(err.Error(), "http ") {
		return "http_4xx"
	}
	return "bad_response"
}
func parseAlpaca(p map[string]any, side string) outcome {
	key := "gainers"
	if side == "down" {
		key = "losers"
	}
	return parseList(p[key], 20, func(m map[string]any, rank int) (row, bool) {
		s := symbol(m["symbol"])
		if s == "" {
			return row{}, false
		}
		item := row{Symbol: s, Rank: rank, Price: decimal(m["price"]), Change: decimal(m["change"]), Rate: decimal(m["percent_change"])}
		item.Reasons = missingReasons(map[string]any{"price": item.Price, "change_amount": item.Change, "change_rate": item.Rate, "volume": nil, "trade_value": nil}, map[string]bool{"volume": true, "trade_value": true})
		return item, true
	})
}
func parseActives(p map[string]any) outcome {
	return parseList(p["most_actives"], 50, func(m map[string]any, rank int) (row, bool) {
		s := symbol(m["symbol"])
		if s == "" {
			return row{}, false
		}
		item := row{Symbol: s, Rank: rank, Volume: integer(m["volume"])}
		item.Reasons = missingReasons(map[string]any{"price": nil, "change_amount": nil, "change_rate": nil, "volume": item.Volume, "trade_value": nil}, map[string]bool{"price": true, "change_amount": true, "change_rate": true, "trade_value": true})
		return item, true
	})
}

func missingReasons(values map[string]any, notProvided map[string]bool) map[string]string {
	reasons := map[string]string{}
	for field, value := range values {
		missing := value == nil
		switch v := value.(type) {
		case *string:
			missing = v == nil
		case *int64:
			missing = v == nil
		}
		if missing {
			if notProvided[field] {
				reasons[field] = "not_in_payload"
			} else {
				reasons[field] = "unavailable"
			}
		}
	}
	return reasons
}
func parseBenzinga(p map[string]any, side string) outcome {
	result, _ := p["result"].(map[string]any)
	key := "gainers"
	if side == "down" {
		key = "losers"
	}
	return parseList(result[key], 50, func(m map[string]any, rank int) (row, bool) {
		s := symbol(first(m, "symbol", "ticker"))
		if s == "" {
			return row{}, false
		}
		price := decimal(first(m, "price", "last", "lastPrice"))
		volume := integer(first(m, "volume", "sharesTraded", "tradingVolume"))
		amount := decimal(first(m, "tradeValue", "tradingAmount", "dollarVolume"))
		basis := ""
		if amount != nil {
			basis = "provider"
		} else if price != nil && volume != nil {
			amount = multiply(*price, *volume)
			basis = "price_times_volume"
		}
		r := row{Symbol: s, Rank: rank, Name: text(first(m, "name", "companyName")), Price: price, Change: decimal(first(m, "change", "changeAmount", "change_amount")), Rate: decimal(first(m, "changePercent", "change_percentage", "percent_change", "changeRate")), Volume: volume, TradeValue: amount, Basis: basis, Reasons: map[string]string{}}
		for k, v := range map[string]any{"price": r.Price, "change_amount": r.Change, "change_rate": r.Rate, "volume": r.Volume, "trade_value": r.TradeValue} {
			if v == nil {
				r.Reasons[k] = "unavailable"
			}
		}
		if r.Name == nil {
			r.Reasons["name"] = "not_in_payload"
		}
		if r.TradeValue == nil {
			r.Reasons["trade_value"] = "not_in_payload"
		}
		return r, true
	})
}
func parseList(raw any, limit int, build func(map[string]any, int) (row, bool)) outcome {
	items, ok := raw.([]any)
	if !ok {
		return outcome{Status: "error", Reason: "unparseable"}
	}
	rows := []row{}
	seen := map[string]bool{}
	for i, item := range items {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		r, ok := build(m, i+1)
		if !ok || seen[r.Symbol] {
			continue
		}
		seen[r.Symbol] = true
		rows = append(rows, r)
		if len(rows) == limit {
			break
		}
	}
	if len(rows) > 0 {
		return outcome{Status: "ok", Rows: rows}
	}
	if len(items) == 0 {
		return outcome{Status: "empty", Reason: "no_rows"}
	}
	return outcome{Status: "error", Reason: "unparseable"}
}
func symbol(raw any) string {
	s, _ := raw.(string)
	s = strings.ToUpper(strings.TrimSpace(s))
	s = strings.NewReplacer("-", ".", "/", ".").Replace(s)
	if s == "" || len(s) > 20 {
		return ""
	}
	for _, r := range s {
		if !(r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '.' || r == '-') {
			return ""
		}
	}
	return s
}
func text(raw any) *string {
	s, ok := raw.(string)
	if !ok || strings.TrimSpace(s) == "" {
		return nil
	}
	s = strings.TrimSpace(s)
	return &s
}
func first(m map[string]any, keys ...string) any {
	for _, k := range keys {
		if v := m[k]; v != nil && v != "" {
			return v
		}
	}
	return nil
}
func decimal(raw any) *string {
	if raw == nil {
		return nil
	}
	s := fmt.Sprint(raw)
	s = strings.ReplaceAll(strings.TrimSpace(s), ",", "")
	if _, ok := new(big.Rat).SetString(s); !ok {
		return nil
	}
	return &s
}
func integer(raw any) *int64 {
	d := decimal(raw)
	if d == nil {
		return nil
	}
	n, ok := new(big.Rat).SetString(*d)
	if !ok || !n.IsInt() || !n.Num().IsInt64() {
		return nil
	}
	v := n.Num().Int64()
	return &v
}
func multiply(price string, volume int64) *string {
	n, ok := new(big.Rat).SetString(price)
	if !ok {
		return nil
	}
	n.Mul(n, new(big.Rat).SetInt64(volume))
	scale := decimalScale(price)
	s := n.FloatString(scale)
	if strings.Contains(s, ".") {
		s = strings.TrimRight(strings.TrimRight(s, "0"), ".")
	}
	return &s
}

func decimalScale(raw string) int {
	mantissa, exponentText, hasExponent := strings.Cut(strings.ToLower(raw), "e")
	exponent := 0
	if hasExponent {
		parsed, err := strconv.Atoi(exponentText)
		if err == nil {
			exponent = parsed
		}
	}
	fraction := 0
	if dot := strings.IndexByte(mantissa, '.'); dot >= 0 {
		fraction = len(mantissa) - dot - 1
	}
	if fraction-exponent > 0 {
		return fraction - exponent
	}
	return 0
}

func (s *Source) persist(ctx context.Context, at time.Time, tradingDate string, report summary) error {
	keys := make([]string, 0, len(report.Surfaces))
	for surfaceKey := range report.Surfaces {
		keys = append(keys, surfaceKey)
	}
	sort.Strings(keys)
	var failures []error
	for _, surfaceKey := range keys {
		result := report.Surfaces[surfaceKey]
		source, session, side := parts(surfaceKey)
		received := result.ReceivedAt
		if received.IsZero() {
			received = at
		}
		surface := krmovers.SurfaceReport{Surface: surfaceKey, Status: result.Status, Source: source, Venue: "US", Session: session, OrderType: side, FirstReceivedAt: received, RowCount: len(result.Rows)}
		if result.Reason != "" {
			reason := result.Reason
			surface.Reason = &reason
		}
		for _, item := range result.Rows {
			asset, assetReason := "unknown", "unavailable"
			if s.DB != nil {
				var err error
				asset, assetReason, err = assetType(ctx, s.DB, item.Symbol)
				if err != nil {
					asset = "unknown"
					assetReason = "unavailable"
				}
			}
			if asset == "" {
				asset = "unknown"
			}
			if assetReason == "" && asset == "unknown" {
				assetReason = "unavailable"
			}
			if assetReason == "unavailable" {
				asset = "unknown"
			}
			reasons := map[string]string{}
			for k, v := range item.Reasons {
				reasons[k] = v
			}
			if assetReason != "" {
				reasons["asset_type"] = assetReason
			}
			receivedAt := received.UTC()
			row := krmovers.Row{SnapshotAt: at, TradingDate: tradingDate, Source: source, Surface: surfaceKey, Market: "us", TradeType: "US", MarketType: "US", OrderType: side, Rank: item.Rank, Symbol: item.Symbol, Name: item.Name, Price: item.Price, ChangeAmount: item.Change, ChangeRate: item.Rate, Volume: item.Volume, TradeValue: item.TradeValue, AssetType: &asset, FirstReceivedAt: &receivedAt, FieldReasons: reasons}
			if item.Basis != "" {
				row.RawPayload = map[string]string{"trade_value_basis": item.Basis}
			}
			surface.Rows = append(surface.Rows, row)
		}
		if _, _, err := s.Store.WriteSurface(ctx, RunIDFor(at), at, tradingDate, surface); err != nil {
			failures = append(failures, fmt.Errorf("usmovers: surface %s write failed", surfaceKey))
		}
	}
	return errors.Join(failures...)
}

func parts(key string) (source, session, side string) {
	p := strings.Split(key, ":")
	if len(p) == 4 {
		return p[1], p[2], p[3]
	}
	return "", "", ""
}
func assetType(ctx context.Context, p *pgxpool.Pool, symbol string) (string, string, error) {
	var security *string
	var leverage *string
	var common *bool
	var name *string
	err := p.QueryRow(ctx, `SELECT security_type, leverage_factor::text, is_common_stock, name_en FROM public.us_symbol_universe WHERE symbol=$1`, symbol).Scan(&security, &leverage, &common, &name)
	if errors.Is(err, pgx.ErrNoRows) {
		return "unknown", "not_in_symbol_universe", nil
	}
	if err != nil {
		return "unknown", "unavailable", err
	}
	sec := ""
	if security != nil {
		sec = strings.ToUpper(strings.TrimSpace(*security))
	}
	if sec == "STOCK_WARRANTS" {
		return "right_or_warrant", "", nil
	}
	if sec == "ETF" || sec == "FOREIGN_ETF" || sec == "ETN" || sec == "INFRASTRUCTURE_FUND" {
		if leveraged(leverage, name) {
			return "leveraged_etf", "", nil
		}
		return "etf", "", nil
	}
	if sec == "STOCK" || sec == "FOREIGN_STOCK" || sec == "DEPOSITARY_RECEIPT" || sec == "REIT" || common != nil && *common {
		return "common_stock", "", nil
	}
	if common != nil && !*common {
		if hasToken(name, []string{"warrant", "right", "unit", "preferred", "depositary"}) {
			return "right_or_warrant", "", nil
		}
		if leveraged(leverage, name) {
			return "leveraged_etf", "", nil
		}
		return "unknown", "unavailable", nil
	}
	if leveraged(leverage, name) {
		return "leveraged_etf", "", nil
	}
	return "unknown", "unavailable", nil
}
func hasToken(value *string, tokens []string) bool {
	if value == nil {
		return false
	}
	v := strings.ToLower(*value)
	for _, t := range tokens {
		if strings.Contains(v, t) {
			return true
		}
	}
	return false
}
func leveraged(factor, name *string) bool {
	if factor != nil && strings.TrimSpace(*factor) != "" {
		if f, ok := new(big.Rat).SetString(strings.TrimSpace(*factor)); ok && f.Cmp(big.NewRat(1, 1)) != 0 {
			return true
		}
	}
	return hasToken(name, []string{"2x", "3x", "4x", "ultra", "inverse", "leveraged", "bull", "bear", "-1x", "-2x", "-3x"})
}
