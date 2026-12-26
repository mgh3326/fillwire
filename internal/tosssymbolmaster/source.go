// Package tosssymbolmaster mirrors the AT Toss symbol-master and valuation
// gap-fill job for the existing KR and US symbol universes.
package tosssymbolmaster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"sort"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
)

const (
	SourceName      = "toss_symbol_master"
	ValuationSource = "toss_openapi"
	BatchSize       = 200
)

func CheckpointName(write bool) string {
	if write {
		return SourceName + "_write"
	}
	return SourceName + "_dry_run"
}

type Stock struct {
	Symbol             string  `json:"symbol"`
	Name               string  `json:"name"`
	EnglishName        string  `json:"englishName"`
	Market             string  `json:"market"`
	Currency           string  `json:"currency"`
	SecurityType       string  `json:"securityType"`
	IsCommonShare      *bool   `json:"isCommonShare"`
	Status             string  `json:"status"`
	ListDate           *string `json:"listDate"`
	DelistDate         *string `json:"delistDate"`
	SharesOutstanding  *string `json:"sharesOutstanding"`
	LeverageFactor     *string `json:"leverageFactor"`
	ISIN               string  `json:"isinCode"`
	KoreanMarketDetail *struct {
		KRXTradingSuspended *bool `json:"krxTradingSuspended"`
		NXTTradingSuspended *bool `json:"nxtTradingSuspended"`
	} `json:"koreanMarketDetail"`
}

type Price struct {
	Symbol    string `json:"symbol"`
	Timestamp string `json:"timestamp"`
	LastPrice string `json:"lastPrice"`
	Currency  string `json:"currency"`
}

type API interface {
	Stocks(context.Context, []string) (json.RawMessage, error)
	Prices(context.Context, []string) (json.RawMessage, error)
}

type Store interface {
	ActiveSymbols(context.Context, string) ([]string, error)
	SymbolsWithOtherSource(context.Context, string, time.Time, []string) (map[string]bool, error)
	WriteMarket(context.Context, string, []Stock, time.Time, []Valuation) (int, int64, error)
}

type Valuation struct {
	Market       string
	Symbol       string
	SnapshotDate time.Time
	MarketCap    string
	RawPayload   json.RawMessage
}

type Source struct {
	API       API
	Store     Store
	Write     bool
	Now       func() time.Time
	retryDate string
}

type checkpoint struct {
	LastRunDate      string          `json:"last_run_date"`
	AttemptDate      string          `json:"attempt_date,omitempty"`
	CompletedMarkets map[string]bool `json:"completed_markets,omitempty"`
}

type Summary struct {
	Markets          int   `json:"markets"`
	Symbols          int   `json:"symbols"`
	StocksMatched    int   `json:"stocks_matched"`
	StocksMissing    int   `json:"stocks_missing"`
	MasterUpdated    int   `json:"master_updated"`
	ValuationWritten int   `json:"valuation_written"`
	ValuationSkipped int   `json:"valuation_skipped_existing"`
	Pruned           int64 `json:"pruned"`
}

type Skip struct {
	Reason string `json:"skip_reason"`
}

func (s Skip) SkipReason() string { return s.Reason }

func (s *Source) Poll(ctx context.Context, previous json.RawMessage) (cursor json.RawMessage, result any, pollErr error) {
	now := time.Now()
	if s.Now != nil {
		now = s.Now()
	}
	local := now.In(kst.Zone)
	today := local.Format(time.DateOnly)
	var cp checkpoint
	_ = json.Unmarshal(previous, &cp)
	if cp.LastRunDate == today {
		return previous, Skip{"already collected today"}, nil
	}
	if local.Weekday() == time.Saturday || local.Weekday() == time.Sunday || local.Hour() != 7 || (local.Minute() != 20 && !(cp.AttemptDate == today && local.Minute() > 20)) {
		return previous, Skip{"outside weekday 07:20 KST collection time"}, nil
	}
	defer func() {
		if pollErr != nil {
			s.retryDate = today
		} else {
			s.retryDate = ""
		}
	}()
	if s.API == nil || s.Store == nil {
		return nil, nil, errors.New("toss symbol master dependencies unavailable")
	}
	if cp.AttemptDate != today {
		cp.CompletedMarkets = nil
	}
	if cp.CompletedMarkets == nil {
		cp.CompletedMarkets = map[string]bool{}
	}
	cp.AttemptDate = today
	date := now.UTC().Truncate(24 * time.Hour)
	masterAt := now.UTC()
	summary := Summary{}
	var marketErrors []error
	for _, market := range []string{"kr", "us"} {
		if cp.CompletedMarkets[market] {
			continue
		}
		part, err := s.collectMarket(ctx, market, date, masterAt)
		if err != nil {
			marketErrors = append(marketErrors, err)
			continue
		}
		cp.CompletedMarkets[market] = true
		summary.Markets++
		summary.Symbols += part.Symbols
		summary.StocksMatched += part.StocksMatched
		summary.StocksMissing += part.StocksMissing
		summary.MasterUpdated += part.MasterUpdated
		summary.ValuationWritten += part.ValuationWritten
		summary.ValuationSkipped += part.ValuationSkipped
		summary.Pruned += part.Pruned
	}
	if len(marketErrors) > 0 {
		encoded, _ := json.Marshal(cp)
		return encoded, summary, errors.Join(marketErrors...)
	}
	cp.LastRunDate = today
	encoded, _ := json.Marshal(cp)
	return encoded, summary, nil
}

func (s *Source) IntervalAfterPoll() time.Duration {
	now := time.Now()
	if s.Now != nil {
		now = s.Now()
	}
	local := now.In(kst.Zone)
	if s.retryDate == local.Format(time.DateOnly) && local.Hour() == 7 && local.Minute() < 59 {
		return time.Minute
	}
	next := time.Date(local.Year(), local.Month(), local.Day(), 7, 20, 0, 0, local.Location())
	if !next.After(local) {
		next = next.AddDate(0, 0, 1)
	}
	for next.Weekday() == time.Saturday || next.Weekday() == time.Sunday {
		next = next.AddDate(0, 0, 1)
	}
	return max(time.Second, next.Sub(local))
}

type marketSummary struct {
	Symbols, StocksMatched, StocksMissing, MasterUpdated, ValuationWritten, ValuationSkipped int
	Pruned                                                                                   int64
}

func (s *Source) collectMarket(ctx context.Context, market string, date, masterAt time.Time) (marketSummary, error) {
	symbols, err := s.Store.ActiveSymbols(ctx, market)
	if err != nil {
		return marketSummary{}, fmt.Errorf("%s active symbols: %w", market, err)
	}
	sort.Strings(symbols)
	stocks := map[string]Stock{}
	prices := map[string]Price{}
	for start := 0; start < len(symbols); start += BatchSize {
		batch := symbols[start:min(start+BatchSize, len(symbols))]
		raw, err := s.API.Stocks(ctx, batch)
		if err != nil {
			return marketSummary{}, fmt.Errorf("%s stock details: %w", market, err)
		}
		rows, err := parseResult[Stock](raw)
		if err != nil {
			return marketSummary{}, fmt.Errorf("%s stock details: %w", market, err)
		}
		for _, row := range rows {
			if err := validateStock(row); err != nil {
				return marketSummary{}, fmt.Errorf("%s stock details: %w", market, err)
			}
			row.Symbol = strings.ToUpper(strings.TrimSpace(row.Symbol))
			stocks[row.Symbol] = row
		}
		raw, err = s.API.Prices(ctx, batch)
		if err != nil {
			return marketSummary{}, fmt.Errorf("%s prices: %w", market, err)
		}
		priceRows, err := parseResult[Price](raw)
		if err != nil {
			return marketSummary{}, fmt.Errorf("%s prices: %w", market, err)
		}
		for _, row := range priceRows {
			if strings.TrimSpace(row.Symbol) == "" || strings.TrimSpace(row.Currency) == "" || row.LastPrice == "" {
				return marketSummary{}, fmt.Errorf("%s prices: required field missing", market)
			}
			if _, err := multiplyDecimal(row.LastPrice, "1"); err != nil {
				return marketSummary{}, fmt.Errorf("%s prices: invalid lastPrice", market)
			}
			row.Symbol = strings.ToUpper(strings.TrimSpace(row.Symbol))
			prices[row.Symbol] = row
		}
	}
	matched := make([]string, 0, len(stocks))
	for symbol := range stocks {
		if !containsSorted(symbols, symbol) {
			continue
		}
		matched = append(matched, symbol)
	}
	sort.Strings(matched)
	skip := map[string]bool{}
	if len(matched) > 0 {
		skip, err = s.Store.SymbolsWithOtherSource(ctx, market, date, matched)
		if err != nil {
			return marketSummary{}, fmt.Errorf("%s valuation gap check: %w", market, err)
		}
	}
	values := make([]Valuation, 0, len(matched))
	skipped := 0
	for _, symbol := range matched {
		if skip[symbol] {
			skipped++
			continue
		}
		stock, price := stocks[symbol], prices[symbol]
		if stock.SharesOutstanding == nil || price.LastPrice == "" {
			continue
		}
		cap, err := multiplyDecimal(*stock.SharesOutstanding, price.LastPrice)
		if err != nil {
			return marketSummary{}, fmt.Errorf("%s market cap for %s: %w", market, symbol, err)
		}
		raw, _ := json.Marshal(map[string]string{"source": ValuationSource, "sharesOutstanding": *stock.SharesOutstanding, "lastPrice": price.LastPrice, "priceTimestamp": price.Timestamp, "currency": price.Currency})
		values = append(values, Valuation{Market: market, Symbol: symbol, SnapshotDate: date, MarketCap: cap, RawPayload: raw})
	}
	masterUpdated, valuationWritten, pruned := 0, 0, int64(0)
	if s.Write {
		matchedStocks := make([]Stock, len(matched))
		for i, symbol := range matched {
			matchedStocks[i] = stocks[symbol]
		}
		masterUpdated, pruned, err = s.Store.WriteMarket(ctx, market, matchedStocks, masterAt, values)
		if err != nil {
			return marketSummary{}, fmt.Errorf("%s market write: %w", market, err)
		}
		valuationWritten = len(values)
	}
	return marketSummary{Symbols: len(symbols), StocksMatched: len(matched), StocksMissing: len(symbols) - len(matched), MasterUpdated: masterUpdated, ValuationWritten: valuationWritten, ValuationSkipped: skipped, Pruned: pruned}, nil
}

func validateStock(stock Stock) error {
	if strings.TrimSpace(stock.Symbol) == "" || strings.TrimSpace(stock.Name) == "" || strings.TrimSpace(stock.EnglishName) == "" || strings.TrimSpace(stock.ISIN) == "" || strings.TrimSpace(stock.Market) == "" || strings.TrimSpace(stock.SecurityType) == "" || stock.IsCommonShare == nil || strings.TrimSpace(stock.Status) == "" || strings.TrimSpace(stock.Currency) == "" || stock.SharesOutstanding == nil {
		return errors.New("Toss stock row is missing a required field")
	}
	if _, err := multiplyDecimal(*stock.SharesOutstanding, "1"); err != nil {
		return errors.New("Toss stock row has invalid sharesOutstanding")
	}
	if stock.LeverageFactor != nil {
		if !validSignedDecimal(*stock.LeverageFactor) {
			return errors.New("Toss stock row has invalid leverageFactor")
		}
	}
	for _, field := range []*string{stock.ListDate, stock.DelistDate} {
		if field != nil {
			if len(*field) < 10 {
				return errors.New("Toss stock row has invalid listing date")
			}
			if _, err := time.Parse(time.DateOnly, (*field)[:10]); err != nil {
				return errors.New("Toss stock row has invalid listing date")
			}
		}
	}
	return nil
}

func validSignedDecimal(text string) bool {
	text = strings.TrimSpace(text)
	if strings.HasPrefix(text, "-") || strings.HasPrefix(text, "+") {
		text = text[1:]
	}
	if text == "" {
		return false
	}
	parts := strings.Split(text, ".")
	if len(parts) > 2 || parts[0] == "" {
		return false
	}
	for _, part := range parts {
		for _, r := range part {
			if r < '0' || r > '9' {
				return false
			}
		}
	}
	return true
}

func parseResult[T any](raw []byte) ([]T, error) {
	var rows []T
	result := json.RawMessage(raw)
	if len(raw) > 0 && raw[0] == '{' {
		var envelope struct {
			Result json.RawMessage `json:"result"`
		}
		if err := json.Unmarshal(raw, &envelope); err != nil || len(envelope.Result) == 0 {
			return nil, errors.New("invalid Toss response")
		}
		result = envelope.Result
	}
	if string(result) == "null" {
		return nil, errors.New("Toss result is missing")
	}
	if err := json.Unmarshal(result, &rows); err != nil {
		return nil, errors.New("invalid Toss result rows")
	}
	return rows, nil
}

func containsSorted(sorted []string, value string) bool {
	i := sort.SearchStrings(sorted, value)
	return i < len(sorted) && sorted[i] == value
}

func multiplyDecimal(a, b string) (string, error) {
	parse := func(text string) (*big.Int, int, error) {
		text = strings.TrimSpace(text)
		if text == "" || strings.HasPrefix(text, "-") {
			return nil, 0, errors.New("invalid non-negative decimal")
		}
		parts := strings.Split(text, ".")
		if len(parts) > 2 {
			return nil, 0, errors.New("invalid decimal")
		}
		scale := 0
		if len(parts) == 2 {
			scale = len(parts[1])
			text = parts[0] + parts[1]
		}
		n, ok := new(big.Int).SetString(text, 10)
		if !ok {
			return nil, 0, errors.New("invalid decimal")
		}
		return n, scale, nil
	}
	x, xs, err := parse(a)
	if err != nil {
		return "", err
	}
	y, ys, err := parse(b)
	if err != nil {
		return "", err
	}
	n := new(big.Int).Mul(x, y)
	scale := xs + ys
	if scale == 0 {
		return n.String(), nil
	}
	text := n.String()
	if len(text) <= scale {
		text = strings.Repeat("0", scale-len(text)+1) + text
	}
	cut := len(text) - scale
	text = text[:cut] + "." + text[cut:]
	text = strings.TrimRight(strings.TrimRight(text, "0"), ".")
	return text, nil
}
