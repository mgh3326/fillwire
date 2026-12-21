package krtradingflags

import (
	"regexp"
	"strings"
)

// Closed vocabulary of public.kr_symbol_trading_flags, mirrored from
// auto_trader app/services/kr_trading_flags/vocabulary.py (hk 6503).
const (
	CategoryManagement     = "management"      // 관리종목
	CategoryMarketAlert    = "market_alert"    // 투자주의·투자경고·투자위험
	CategoryDelistingTrade = "delisting_trade" // 정리매매
	CategoryTradingHalt    = "trading_halt"    // 거래정지

	StateUnmapped = "unmapped"

	SourceKISMaster     = "kis_master"
	SourceNaverIntraday = "naver_intraday"
)

// Categories lists every category in the closed set, in DB CHECK order.
var Categories = []string{
	CategoryManagement,
	CategoryMarketAlert,
	CategoryDelistingTrade,
	CategoryTradingHalt,
}

// Sources lists every source in the closed set.
var Sources = []string{SourceKISMaster, SourceNaverIntraday}

var statesByCategory = map[string]map[string]bool{
	CategoryManagement:     {"designated": true, "none": true, StateUnmapped: true},
	CategoryMarketAlert:    {"none": true, "caution": true, "warning": true, "risk": true, StateUnmapped: true},
	CategoryDelistingTrade: {"in_progress": true, "none": true, StateUnmapped: true},
	CategoryTradingHalt:    {"halted": true, "none": true, StateUnmapped: true},
}

// marketAlertCodes maps the two-digit 시장경고 code to a state. "00" is no
// alert; "01" 투자주의; "02"/"03" 투자경고/투자위험 by KRX convention, not
// confirmed by a sample ([unverified], as in auto_trader).
var marketAlertCodes = map[string]string{
	"00": "none",
	"01": "caution",
	"02": "warning",
	"03": "risk",
}

var symbolPattern = regexp.MustCompile(`^[0-9A-Z]{6}$`)

// Observation is one source's reading of one category for one symbol.
// RawCode is the source value after the mapping's trim (and upper-case for
// Y/N fields), kept for mapped and unmapped readings alike. ReasonCode and
// EffectiveDate are source-provided only; they are never derived.
type Observation struct {
	Symbol        string
	Category      string
	State         string
	Source        string
	RawCode       string
	ReasonCode    *string
	EffectiveDate *string // YYYY-MM-DD, nil when the source has no date
}

// ValidCategory reports whether category is in the closed set.
func ValidCategory(category string) bool {
	_, ok := statesByCategory[category]
	return ok
}

// ValidState reports whether state is allowed for category.
func ValidState(category, state string) bool {
	return statesByCategory[category][state]
}

// ValidSource reports whether source is in the closed set.
func ValidSource(source string) bool {
	for _, known := range Sources {
		if source == known {
			return true
		}
	}
	return false
}

func validSymbol(symbol string) bool {
	return symbolPattern.MatchString(symbol)
}

func mapYN(raw, yes, no string) (string, string) {
	text := strings.ToUpper(strings.TrimSpace(raw))
	switch text {
	case "Y":
		return yes, text
	case "N":
		return no, text
	}
	return StateUnmapped, text
}

// MapManagementFlagYN maps the KIS management flag Y/N to designated / none.
func MapManagementFlagYN(raw string) (string, string) {
	return mapYN(raw, "designated", "none")
}

// MapTradingHaltYN maps 거래정지 여부 Y/N (KIS and Naver tradeStopYn) to
// halted / none.
func MapTradingHaltYN(raw string) (string, string) {
	return mapYN(raw, "halted", "none")
}

// MapDelistingTradeYN maps KIS 정리매매 여부 Y/N to in_progress / none.
func MapDelistingTradeYN(raw string) (string, string) {
	return mapYN(raw, "in_progress", "none")
}

// MapMarketAlertCode maps the 시장경고 two-digit code to none / caution /
// warning / risk / unmapped.
func MapMarketAlertCode(raw string) (string, string) {
	text := strings.TrimSpace(raw)
	state, ok := marketAlertCodes[text]
	if !ok {
		return StateUnmapped, text
	}
	return state, text
}

// MapNaverManagementStatus maps Naver manageStatusGb. Only "1" is mapped
// (fixture 224060); other values stay raw as unmapped.
func MapNaverManagementStatus(raw string) (string, string) {
	text := strings.TrimSpace(raw)
	if text == "1" {
		return "designated", text
	}
	return StateUnmapped, text
}
