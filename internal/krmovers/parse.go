package krmovers

import (
	"fmt"
	"strings"
	"unicode"
)

var listKeys = []string{"stocks", "items", "itemList", "list", "result", "data", "contents"}

func asRows(payload any) ([]map[string]any, bool) {
	switch value := payload.(type) {
	case []map[string]any:
		return value, true
	case []any:
		rows := make([]map[string]any, 0, len(value))
		for _, item := range value {
			row, ok := item.(map[string]any)
			if !ok {
				return nil, false
			}
			rows = append(rows, row)
		}
		return rows, true
	default:
		return nil, false
	}
}

func looseRows(payload any) ([]map[string]any, bool) {
	var items []any
	switch value := payload.(type) {
	case []any:
		items = value
	case []map[string]any:
		return append([]map[string]any(nil), value...), true
	default:
		return nil, false
	}
	rows := make([]map[string]any, 0, len(items))
	for _, item := range items {
		if row, ok := item.(map[string]any); ok {
			rows = append(rows, row)
		}
	}
	return rows, true
}

func findRows(payload any) []map[string]any {
	if rows, ok := looseRows(payload); ok {
		return rows
	}
	object, ok := payload.(map[string]any)
	if !ok {
		return nil
	}
	searched := make(map[string]bool, len(listKeys))
	for _, key := range listKeys {
		value, exists := object[key]
		if !exists {
			continue
		}
		if rows, ok := looseRows(value); ok {
			return rows
		}
		if child, ok := value.(map[string]any); ok {
			searched[key] = true
			if nested := findRows(child); len(nested) > 0 {
				return nested
			}
		}
	}
	for key, value := range object {
		if searched[key] {
			continue
		}
		// AT only descends into nested mappings in the fallback; an array
		// under an arbitrary non-list key is not a ranking list.
		if child, ok := value.(map[string]any); ok {
			if nested := findRows(child); len(nested) > 0 {
				return nested
			}
		}
	}
	return nil
}

func firstValue(row map[string]any, keys ...string) (any, bool) {
	for _, key := range keys {
		value, exists := row[key]
		if !exists || value == nil {
			continue
		}
		if text, ok := value.(string); ok && text == "" {
			continue
		}
		return value, true
	}
	return nil, false
}

func stringPtrValue(row map[string]any, keys ...string) *string {
	value, ok := firstValue(row, keys...)
	if !ok {
		return nil
	}
	var text string
	switch v := value.(type) {
	case string:
		text = strings.TrimSpace(v)
	case jsonNumber:
		text = v.String()
	case int, int64, float64, bool:
		text = fmt.Sprint(v)
	default:
		return nil
	}
	if text == "" {
		return nil
	}
	return &text
}

func naverSymbol(row map[string]any) string {
	text := stringPtrValue(row, "itemCode", "itemcode", "stockCode", "symbol", "code", "reutersCode")
	if text == nil {
		return ""
	}
	value := *text
	var digits strings.Builder
	for _, ch := range value {
		if unicode.IsDigit(ch) {
			digits.WriteRune(ch)
		}
	}
	if digits.Len() > 0 && digits.Len() <= 6 {
		return strings.Repeat("0", 6-digits.Len()) + digits.String()
	}
	return strings.ToUpper(value)
}

func parseNaverStockRows(payload any) []RankingRow {
	found := findRows(payload)
	parsed := make([]RankingRow, 0, len(found))
	for index, row := range found {
		symbol := naverSymbol(row)
		if symbol == "" {
			continue
		}
		rank := integerTruncPtr(rowRankValue(row))
		rankValue := index + 1
		if rank != nil && *rank != 0 {
			rankValue = int(*rank)
		}
		parsed = append(parsed, RankingRow{
			Symbol:       symbol,
			Name:         stringPtrValue(row, "stockName", "itemName", "itemname", "name", "nm"),
			Rank:         rankValue,
			Price:        decimalPtr(first(row, "closePrice", "nowPrice", "nowVal", "price", "tradePrice"), false),
			ChangeAmount: decimalPtr(first(row, "compareToPreviousClosePrice", "changeAmount", "changeVal", "prevChange"), false),
			ChangeRate:   decimalPtr(first(row, "fluctuationsRatio", "prevChangeRate", "changeRate", "rate", "diffRate"), false),
			Volume:       integerTruncPtr(first(row, "accumulatedTradingVolume", "tradeVolume", "quant", "volume")),
			TradeValue:   decimalPtr(first(row, "accumulatedTradingValue", "tradeAmount", "tradingValue", "tradeValue"), false),
			MarketCap:    decimalPtr(first(row, "marketValue", "marketSum", "marketCap"), false),
		})
	}
	return parsed
}

func rowRankValue(row map[string]any) any {
	return first(row, "rank", "rn", "no", "ranking")
}

func first(row map[string]any, keys ...string) any {
	value, _ := firstValue(row, keys...)
	return value
}

func explicitEmpty(payload any) bool {
	if rows, ok := payload.([]any); ok {
		return len(rows) == 0
	}
	if rows, ok := payload.([]map[string]any); ok {
		return len(rows) == 0
	}
	object, ok := payload.(map[string]any)
	if !ok {
		return false
	}
	lists := 0
	empty := 0
	for _, value := range object {
		switch v := value.(type) {
		case []any:
			lists++
			if len(v) == 0 {
				empty++
			}
		case []map[string]any:
			lists++
			if len(v) == 0 {
				empty++
			}
		}
	}
	if lists > 0 {
		return empty == lists
	}
	for _, value := range object {
		if explicitEmpty(value) {
			return true
		}
	}
	return false
}

// ClassifyNaverPayload implements AT's payload classification: distinct
// symbols in provider rank order, an explicit empty list is empty/no_rows, and
// a payload with no usable rows is unparseable.
func ClassifyNaverPayload(payload any) SurfaceOutcome {
	if payload == nil {
		return errorOutcome(ReasonBadResponse, NaverSource)
	}
	switch payload.(type) {
	case []any, []map[string]any, map[string]any:
	default:
		return errorOutcome(ReasonBadResponse, NaverSource)
	}
	parsed := parseNaverStockRows(payload)
	seen := map[string]bool{}
	rows := make([]RankingRow, 0, len(parsed))
	for _, row := range parsed {
		if seen[row.Symbol] {
			continue
		}
		seen[row.Symbol] = true
		rows = append(rows, row)
	}
	if len(rows) > 0 {
		return SurfaceOutcome{Status: StatusOK, Rows: rows, Source: NaverSource}
	}
	if explicitEmpty(payload) {
		return errorOutcome(ReasonNoRows, NaverSource, withStatus(StatusEmpty))
	}
	return errorOutcome(ReasonUnparseable, NaverSource)
}

type outcomeOption func(*SurfaceOutcome)

func withStatus(status string) outcomeOption {
	return func(outcome *SurfaceOutcome) { outcome.Status = status }
}

func errorOutcome(reason, source string, options ...outcomeOption) SurfaceOutcome {
	outcome := SurfaceOutcome{Status: StatusError, Reason: reasonPtr(reason), Source: source}
	for _, option := range options {
		option(&outcome)
	}
	return outcome
}

func asciiAlphanumericUpper(raw string) (string, bool) {
	if len(raw) != 6 {
		return "", false
	}
	for _, ch := range raw {
		if ch > unicode.MaxASCII || !unicode.IsDigit(ch) && !(ch >= 'A' && ch <= 'Z') && !(ch >= 'a' && ch <= 'z') {
			return "", false
		}
	}
	return strings.ToUpper(raw), true
}

func kisString(value any) (string, bool) {
	v, ok := value.(string)
	if !ok {
		return "", false
	}
	return strings.TrimSpace(v), strings.TrimSpace(v) != ""
}

const htsAvlsUnitKRW = 100_000_000

// ClassifyKISPayload normalizes the recorded KIS ranking rows. hts_avls is in
// 100-million-KRW units and is multiplied exactly before storage.
func ClassifyKISPayload(payload any) SurfaceOutcome {
	rows, ok := asRows(payload)
	if !ok {
		return errorOutcome(ReasonBadResponse, KISSource)
	}
	if len(rows) == 0 {
		return errorOutcome(ReasonNoRows, KISSource, withStatus(StatusEmpty))
	}
	seen := map[string]bool{}
	parsed := make([]RankingRow, 0, len(rows))
	for index, raw := range rows {
		var code string
		if value, ok := firstValue(raw, "stck_shrn_iscd"); ok {
			if text, ok := kisString(value); ok {
				code, _ = asciiAlphanumericUpper(text)
			}
		}
		if code == "" {
			if value, ok := firstValue(raw, "mksc_shrn_iscd"); ok {
				if text, ok := kisString(value); ok {
					code, _ = asciiAlphanumericUpper(text)
				}
			}
		}
		if code == "" || seen[code] {
			continue
		}
		seen[code] = true
		var marketCap *string
		if avls, ok := parseKISDecimal(first(raw, "hts_avls")); ok {
			if multiplied, ok := multiplyDecimal(avls, htsAvlsUnitKRW); ok {
				marketCap = &multiplied
			}
		}
		parsed = append(parsed, RankingRow{
			Symbol:       code,
			Name:         stringPtrValue(raw, "hts_kor_isnm"),
			Rank:         index + 1,
			Price:        decimalPtr(first(raw, "stck_prpr"), true),
			ChangeAmount: decimalPtr(first(raw, "prdy_vrss"), true),
			ChangeRate:   decimalPtr(first(raw, "prdy_ctrt"), true),
			Volume:       integerPtr(first(raw, "acml_vol"), true),
			TradeValue:   decimalPtr(first(raw, "acml_tr_pbmn"), true),
			MarketCap:    marketCap,
		})
	}
	if len(parsed) > 0 {
		return SurfaceOutcome{Status: StatusOK, Rows: parsed, Source: KISSource}
	}
	return errorOutcome(ReasonUnparseable, KISSource)
}
