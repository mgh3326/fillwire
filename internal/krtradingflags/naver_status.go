package krtradingflags

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"
)

// Naver 관리·거래정지·경보 status list (intraday overlay), mirrored from
// auto_trader app/services/kr_trading_flags/naver_status.py (hk 6503).
//
// Endpoint (public, read-only):
//
//	GET https://stock.naver.com/api/domestic/market/stock/default
//	    ?tradeType=KRX&marketType=ALL&orderType=statusTag&pageSize=N
//
// Fields used:
//
//	manageStatusGb / managementDate / managementReasonCode -> management
//	tradeStopYn / tradingHaltDate / tradingHaltReasonCode   -> trading_halt
//	marketAlertType                                         -> market_alert
//
// A list item with no field for a category yields no observation for that
// category, so the stored state stays as it was (unknown when never observed).
// The endpoint lists only symbols that carry a status: a symbol missing from
// the list is NOT evidence that the flag is clear, so nothing is written for
// it and nothing is deleted.
const (
	NaverStatusURL       = "https://stock.naver.com/api/domestic/market/stock/default"
	NaverStatusHost      = "stock.naver.com"
	DefaultNaverPageSize = 500
	// MaxNaverPageSize is the upper bound of page_size the config and client accept.
	MaxNaverPageSize  = 1000
	maxNaverBodyBytes = 8 << 20
)

// ParseNaverStatusPayload parses one status-list response. It accepts a JSON
// array of items or an object with a "stocks" array (auto_trader accepts both).
// It returns the observations and the number of skipped entries (entries that
// are not objects or have no valid 6-character itemcode). A payload that is
// not the list shape at all is a shape error and nothing may be written.
func ParseNaverStatusPayload(payload []byte) ([]Observation, int, error) {
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.UseNumber()
	var root any
	if err := decoder.Decode(&root); err != nil {
		return nil, 0, contractError("invalid_json", "Naver status payload is not valid JSON")
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return nil, 0, contractError("invalid_json", "Naver status payload has trailing data")
	}
	var items []any
	switch value := root.(type) {
	case []any:
		items = value
	case map[string]any:
		stocks, ok := value["stocks"].([]any)
		if !ok {
			return nil, 0, contractError("shape", "Naver status payload is not a list of items")
		}
		items = stocks
	default:
		return nil, 0, contractError("shape", "Naver status payload is not a list of items")
	}

	var observations []Observation
	skipped := 0
	for _, raw := range items {
		item, isObject := raw.(map[string]any)
		symbol := ""
		if isObject {
			symbol = strings.ToUpper(strings.TrimSpace(textValue(item["itemcode"])))
		}
		if !isObject || !validSymbol(symbol) {
			skipped++
			continue
		}

		if value, present := item["manageStatusGb"]; present && value != nil {
			state, rawCode := MapNaverManagementStatus(textValue(value))
			observations = append(observations, Observation{
				Symbol:        symbol,
				Category:      CategoryManagement,
				State:         state,
				Source:        SourceNaverIntraday,
				RawCode:       rawCode,
				ReasonCode:    textOrNil(item["managementReasonCode"]),
				EffectiveDate: parseYYYYMMDD(item["managementDate"]),
			})
		}
		if value, present := item["tradeStopYn"]; present && value != nil {
			state, rawCode := MapTradingHaltYN(textValue(value))
			observations = append(observations, Observation{
				Symbol:        symbol,
				Category:      CategoryTradingHalt,
				State:         state,
				Source:        SourceNaverIntraday,
				RawCode:       rawCode,
				ReasonCode:    textOrNil(item["tradingHaltReasonCode"]),
				EffectiveDate: parseYYYYMMDD(item["tradingHaltDate"]),
			})
		}
		if value, present := item["marketAlertType"]; present && value != nil {
			state, rawCode := MapMarketAlertCode(textValue(value))
			observations = append(observations, Observation{
				Symbol:   symbol,
				Category: CategoryMarketAlert,
				State:    state,
				Source:   SourceNaverIntraday,
				RawCode:  rawCode,
			})
		}
	}
	return observations, skipped, nil
}

// textValue mirrors Python str(value) for the JSON scalar types.
func textValue(value any) string {
	switch v := value.(type) {
	case nil:
		return ""
	case string:
		return v
	case json.Number:
		return v.String()
	case bool:
		if v {
			return "True"
		}
		return "False"
	case float64:
		return strconv.FormatFloat(v, 'g', -1, 64)
	default:
		return fmt.Sprint(v)
	}
}

func textOrNil(value any) *string {
	if value == nil {
		return nil
	}
	text := strings.TrimSpace(textValue(value))
	if text == "" {
		return nil
	}
	return &text
}

func parseYYYYMMDD(value any) *string {
	text := strings.TrimSpace(textValue(value))
	if len(text) != 8 {
		return nil
	}
	for _, r := range text {
		if r < '0' || r > '9' {
			return nil
		}
	}
	parsed, err := time.Parse("20060102", text)
	if err != nil {
		return nil
	}
	formatted := parsed.Format("2006-01-02")
	return &formatted
}
