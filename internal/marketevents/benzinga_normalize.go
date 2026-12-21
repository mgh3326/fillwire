package marketevents

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"net/mail"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	_ "time/tzdata"
	"unicode/utf16"
)

var benzingaET = func() *time.Location {
	zone, err := time.LoadLocation("America/New_York")
	if err != nil {
		panic(err)
	}
	return zone
}()

type BenzingaEvent struct {
	Category      string          `json:"category"`
	SourceEventID string          `json:"source_event_id"`
	Date          string          `json:"event_date"`
	Symbol        *string         `json:"symbol"`
	Symbols       []string        `json:"symbols,omitempty"`
	Company       *string         `json:"company_name"`
	Title         string          `json:"title"`
	Currency      *string         `json:"currency"`
	URL           *string         `json:"source_url"`
	Status        string          `json:"status"`
	TimeHint      string          `json:"time_hint"`
	Importance    *int            `json:"importance"`
	Year          *int            `json:"fiscal_year"`
	Quarter       *int            `json:"fiscal_quarter"`
	Created       *time.Time      `json:"provider_created_at"`
	Updated       *time.Time      `json:"provider_updated_at"`
	CreatedRaw    *string         `json:"provider_created_raw"`
	UpdatedRaw    *string         `json:"provider_updated_raw"`
	PublishedDate *string         `json:"published_date,omitempty"`
	Observed      time.Time       `json:"observed_at"`
	Payload       map[string]any  `json:"raw_payload_json"`
	Hash          string          `json:"content_hash"`
	Values        []BenzingaValue `json:"values"`
}

type BenzingaValue struct {
	Value
	Previous    *string `json:"previous"`
	Surprise    *string `json:"surprise"`
	SurprisePct *string `json:"surprise_pct"`
}

func bzText(v any) string        { s, _ := v.(string); return strings.TrimSpace(s) }
func bzObj(v any) map[string]any { obj, _ := v.(map[string]any); return obj }
func bzList(v any) []any         { list, _ := v.([]any); return list }
func bzOr(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}
func bzJoin(sep string, values ...string) string {
	return strings.Join(slices.DeleteFunc(values, func(v string) bool { return v == "" }), sep)
}
func bzPtr(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}
func bzScalar(v any) string {
	switch v := v.(type) {
	case string:
		return strings.TrimSpace(v)
	case json.Number:
		return string(v)
	}
	return ""
}
func bzInt(v any) *int {
	i, err := strconv.Atoi(bzScalar(v))
	if err != nil {
		return nil
	}
	return &i
}

var bzSymbolSeparators = strings.NewReplacer("-", ".", "/", ".")

func bzSymbol(s string) string {
	return strings.ToUpper(bzSymbolSeparators.Replace(s))
}
func bzDate(v any) string {
	s := bzText(v)
	for _, layout := range []string{time.DateOnly, "20060102", time.RFC3339, "2006-01-02T15:04:05", "2006-01-02 15:04:05Z07:00", "2006-01-02 15:04:05"} {
		if d, err := time.Parse(layout, s); err == nil {
			return d.Format(time.DateOnly)
		}
	}
	return ""
}

var benzingaDecimal = regexp.MustCompile(`^[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?$`)
var benzingaAmount = regexp.MustCompile(`[0-9][0-9,]*(?:\.[0-9]+)?`)

func bzDecimal(v any) *string {
	s := bzScalar(v)
	if !benzingaDecimal.MatchString(s) {
		return nil
	}
	// Numeric columns and the AT oracle accept decimal strings without rounding.
	return &s
}

func bzMultiply(a, b string) *string {
	// Parse coefficient and scale separately to preserve decimal precision.
	parse := func(s string) (*big.Int, int, error) {
		parts := strings.SplitN(strings.ToLower(s), "e", 2)
		exp := 0
		if len(parts) == 2 {
			var err error
			exp, err = strconv.Atoi(parts[1])
			if err != nil || exp < -10000 || exp > 10000 {
				return nil, 0, fmt.Errorf("decimal exponent out of range")
			}
		}
		whole, frac, _ := strings.Cut(parts[0], ".")
		n, ok := new(big.Int).SetString(whole+frac, 10)
		if !ok {
			return nil, 0, fmt.Errorf("invalid decimal coefficient")
		}
		return n, exp - len(frac), nil
	}
	x, e, err := parse(a)
	if err != nil {
		return nil
	}
	y, f, err := parse(b)
	if err != nil {
		return nil
	}
	return bzPtr(x.Mul(x, y).String() + "e" + strconv.Itoa(e+f))
}

func (e *BenzingaEvent) number(metric string, amount any, unit string, period *string) {
	if n := bzDecimal(amount); n != nil {
		e.Values = append(e.Values, BenzingaValue{Value: Value{Metric: metric, Actual: n, Unit: unit, Period: period}})
	}
}

func (e *BenzingaEvent) detail(metric, value string, period *string) {
	if value != "" {
		e.Values = append(e.Values, BenzingaValue{Value: Value{Metric: metric, Period: period, Details: map[string]*string{"value": &value}}})
	}
}

func bzProviderTime(s string) *time.Time {
	t, err := mail.ParseDate(s)
	if err != nil {
		return nil
	}
	t = t.UTC()
	return &t
}

func bzBound(v any) any {
	switch v := v.(type) {
	case string:
		r := []rune(v)
		if len(r) > 2000 {
			return string(r[:2000]) + "…(truncated)"
		}
	case map[string]any:
		out := make(map[string]any, len(v))
		for k, item := range v {
			out[k] = bzBound(item)
		}
		return out
	case []any:
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = bzBound(item)
		}
		return out
	case json.Number:
		if strings.ContainsAny(string(v), ".eE") {
			f, err := strconv.ParseFloat(string(v), 64)
			if math.IsInf(f, 0) {
				return nil
			}
			if err == nil || f == 0 {
				form := byte('f')
				if math.Abs(f) >= 1e16 || (f != 0 && math.Abs(f) < 1e-4) {
					form = 'e'
				}
				n := strconv.FormatFloat(f, form, -1, 64)
				if !strings.ContainsAny(n, ".e") {
					n += ".0"
				}
				return json.Number(n)
			}
		}
		if v == "-0" {
			return json.Number("0")
		}
	}
	return v
}

// Match AT's sorted, ASCII-only JSON so a cutover does not create revisions
// for unchanged provider records already stored by Python.
func bzHash(payload map[string]any) string {
	var raw bytes.Buffer
	enc := json.NewEncoder(&raw)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(payload); err != nil {
		panic(err)
	}
	var ascii strings.Builder
	for _, r := range strings.TrimSuffix(raw.String(), "\n") {
		if r >= 127 {
			for _, unit := range utf16.Encode([]rune{r}) {
				fmt.Fprintf(&ascii, "\\u%04x", unit)
			}
		} else {
			ascii.WriteRune(r)
		}
	}
	return fmt.Sprintf("%x", sha256.Sum256([]byte(ascii.String())))
}

func normalizeBenzinga(category string, row map[string]any, observed time.Time) *BenzingaEvent {
	if _, ok := benzingaEndpoints[category]; !ok {
		return nil
	}
	raw := bzBound(row).(map[string]any)
	row = redact(row).(map[string]any)
	e := &BenzingaEvent{Category: category, Date: bzDate(row["date"]), Status: "released", TimeHint: "unknown",
		CreatedRaw: bzPtr(bzText(row["created"])), UpdatedRaw: bzPtr(bzText(row["updated"])),
		Observed: observed.UTC(), Payload: redact(raw).(map[string]any), Hash: bzHash(raw), Values: []BenzingaValue{}}
	symbol := bzSymbol(bzText(row["ticker"]))
	company := bzText(row["name"])
	currency := bzOr(bzText(row["currency"]), "USD")
	fallback := ""
	amount := func(metric, key, unit string) { e.number(metric, row[key], unit, nil) }
	switch category {
	case "earnings", "analyst_rating", "guidance", "dividend", "conference", "split", "offering", "ipo", "option_activity":
		if symbol == "" {
			return nil
		}
	}
	switch category {
	case "earnings", "guidance":
		if category == "guidance" {
			e.Title = symbol + " guidance"
		} else {
			e.Title = symbol + " earnings release"
		}
		e.Currency = &currency
		e.Importance = bzInt(row["importance"])
		e.Year = bzInt(row["period_year"])
		period := strings.ToUpper(bzText(row["period"]))
		if len(period) == 2 && period[0] == 'Q' && period[1] >= '1' && period[1] <= '4' {
			q := int(period[1] - '0')
			e.Quarter = &q
		}
		if e.Year != nil && period != "" {
			period += "-" + strconv.Itoa(*e.Year)
		}
		for _, metric := range []string{"eps", "revenue"} {
			if category == "earnings" {
				a, f, p := bzDecimal(row[metric]), bzDecimal(row[metric+"_est"]), bzDecimal(row[metric+"_prior"])
				if a != nil || f != nil || p != nil {
					e.Values = append(e.Values, BenzingaValue{Value: Value{Metric: metric, Period: bzPtr(period), Actual: a, Forecast: f, Unit: currency}, Previous: p,
						Surprise: bzDecimal(row[metric+"_surprise"]), SurprisePct: bzDecimal(row[metric+"_surprise_percent"])})
				}
				continue
			}
			metric += "_guidance"
			if bzDecimal(row[metric+"_min"]) == nil && bzDecimal(row[metric+"_max"]) == nil && bzDecimal(row[metric+"_est"]) == nil {
				continue
			}
			for _, suffix := range []string{"min", "max", "est"} {
				v := BenzingaValue{Value: Value{Metric: metric + "_" + suffix, Period: bzPtr(period), Forecast: bzDecimal(row[metric+"_"+suffix]), Unit: currency}}
				if suffix != "est" {
					v.Previous = bzDecimal(row[metric+"_prior_"+suffix])
				}
				e.Values = append(e.Values, v)
			}
		}
		if category == "earnings" {
			switch strings.ToLower(bzText(row["time"])) {
			case "bmo":
				e.TimeHint = "before_open"
			case "amc":
				e.TimeHint = "after_close"
			case "dmh", "dmt":
				e.TimeHint = "during_market"
			}
			if bzDecimal(row["eps"]) == nil && bzDecimal(row["revenue"]) == nil {
				e.Status = "scheduled"
				if confirmed := bzInt(row["date_confirmed"]); confirmed != nil && *confirmed == 0 {
					e.Status = "tentative"
				}
			}
		}
	case "analyst_rating":
		e.Title = symbol + " " + bzOr(bzJoin(" ", bzText(row["analyst"]), bzText(row["action_company"]), bzText(row["rating_current"])), "rating")
		e.Currency = &currency
		e.Importance = bzInt(row["importance"])
		e.URL = bzPtr(bzText(row["url"]))
		a, p := bzDecimal(row["pt_current"]), bzDecimal(row["pt_prior"])
		if a != nil || p != nil {
			e.Values = append(e.Values, BenzingaValue{Value: Value{Metric: "price_target", Actual: a, Unit: currency}, Previous: p, SurprisePct: bzDecimal(row["pt_pct_change"])})
		}
	case "dividend":
		e.Title = symbol + " dividend"
		if kind := bzText(row["dividend_type"]); kind != "" {
			e.Title += " (" + kind + ")"
		}
		e.Currency = &currency
		e.Importance = bzInt(row["importance"])
		if row["confirmed"] != true {
			e.Status = "scheduled"
		}
		if f := bzDecimal(row["dividend"]); f != nil {
			e.Values = append(e.Values, BenzingaValue{Value: Value{Metric: "dividend", Period: bzPtr(bzText(row["period"])), Forecast: f, Unit: currency}, Previous: bzDecimal(row["dividend_prior"])})
		}
	case "economic":
		if !slices.Contains([]string{"USA", "US", "UNITED STATES"}, strings.ToUpper(bzText(row["country"]))) {
			return nil
		}
		symbol, company = "", ""
		e.Title = bzText(row["event_name"])
		if e.Title == "" {
			return nil
		}
		fallback = e.Title
		e.Importance = bzInt(row["importance"])
		a, f, p := bzDecimal(row["actual"]), bzDecimal(row["consensus"]), bzDecimal(row["prior"])
		if a == nil {
			e.Status = "scheduled"
		}
		if a != nil || f != nil || p != nil {
			e.Values = append(e.Values, BenzingaValue{Value: Value{Metric: "actual", Actual: a, Forecast: f, Period: bzPtr(bzOr(bzText(row["event_period"]), e.Date)),
				Unit: bzOr(bzText(row["actual_t"]), bzText(row["consensus_t"]), bzText(row["prior_t"]))}, Previous: p})
		}
	case "conference":
		e.Title = symbol + " conference call"
		e.Status = "scheduled"
		e.Importance = bzInt(row["importance"])
		e.URL = bzPtr(bzText(row["webcast_url"]))
	case "wiim":
		symbol, company = "", ""
		e.Created = bzProviderTime(bzText(row["created"]))
		e.Updated = bzProviderTime(bzText(row["updated"]))
		clock := e.Created
		if clock == nil {
			clock = e.Updated
		}
		if clock == nil {
			return nil
		}
		e.Date = clock.In(benzingaET).Format(time.DateOnly)
		e.Title = bzText(row["title"])
		if e.Title == "" {
			return nil
		}
		title := []rune(e.Title)
		fallback = string(title[:min(40, len(title))])
		e.URL = bzPtr(bzText(row["url"]))
		for _, stock := range bzList(row["stocks"]) {
			name := bzOr(bzText(stock), bzText(bzObj(stock)["name"]))
			if name != "" {
				e.Symbols = append(e.Symbols, bzSymbol(name))
			}
		}
		slices.Sort(e.Symbols)
		e.Symbols = slices.Compact(e.Symbols)
		if len(e.Symbols) > 0 {
			symbol = e.Symbols[0]
		}
	case "split":
		e.Date = bzDate(row["date_announced"])
		e.Title = symbol + " stock split"
		e.Importance = bzInt(row["importance"])
		if a, b, ok := strings.Cut(bzText(row["ratio"]), ":"); ok {
			e.number("split_ratio_numerator", a, "shares", nil)
			e.number("split_ratio_denominator", b, "shares", nil)
		}
	case "merger_acquisition":
		symbol = bzSymbol(bzOr(bzText(row["acquirer_ticker"]), bzText(row["target_ticker"])))
		company = bzOr(bzText(row["acquirer_name"]), bzText(row["target_name"]))
		e.Title = bzOr(bzJoin(" / ", bzText(row["acquirer_name"]), bzText(row["target_name"]), bzText(row["deal_type"])), "Merger or acquisition")
		fallback = e.Title
		e.Currency = &currency
		e.Importance = bzInt(row["importance"])
		amount("deal_size", "deal_size", currency)
	case "offering":
		e.Title = symbol + " offering"
		e.Currency = &currency
		e.Importance = bzInt(row["importance"])
		e.URL = bzPtr(bzText(row["url"]))
		amount("dollar_shares", "dollar_shares", currency)
		amount("number_shares", "number_shares", "shares")
		amount("offering_price", "price", currency)
		amount("offering_proceeds", "proceeds", currency)
	case "fda":
		symbol, company = "", ""
		for _, entry := range bzList(row["companies"]) {
			obj := bzObj(entry)
			company = bzOr(company, bzText(obj["name"]))
			for _, s := range bzList(obj["securities"]) {
				symbol = bzSymbol(bzText(bzObj(s)["symbol"]))
				if symbol != "" {
					break
				}
			}
			if symbol != "" {
				break
			}
		}
		fallback = bzOr(symbol, company, "None")
		e.Title = bzOr(bzJoin(" ", company, bzText(bzObj(row["drug"])["name"]), bzText(row["event_type"])), "FDA event")
		e.URL = bzPtr(bzText(row["source_link"]))
	case "ipo":
		e.Date = bzOr(e.Date, bzDate(row["pricing_date"]))
		e.Title = symbol + " IPO"
		e.Currency = &currency
		switch strings.ToLower(bzText(row["deal_status"])) {
		case "priced":
		case "withdrawn":
			e.Status = "cancelled"
		case "postponed":
			e.Status = "tentative"
		default:
			e.Status = "scheduled"
		}
		amount("offering_shares", "offering_shares", "shares")
		for _, key := range []string{"offering_value", "price_public_offering", "market_cap_at_offer"} {
			amount(key, key, currency)
		}
	case "option_activity":
		company = ""
		e.Title = bzOr(bzText(row["description"]), symbol+" unusual options activity")
		e.Currency = bzPtr("USD")
		for _, metric := range [][3]string{
			{"option_price", "price", "USD/contract"}, {"option_bid", "bid", "USD/contract"}, {"option_ask", "ask", "USD/contract"},
			{"option_cost_basis", "cost_basis", "USD"}, {"option_size", "size", "contracts"}, {"option_open_interest", "open_interest", "contracts"},
			{"option_strike", "strike_price", "USD/share"}, {"underlying_price", "underlying_price", "USD/share"},
			{"option_volume", "volume", "contracts"}, {"aggressor_indicator", "aggressor_ind", "ratio"},
		} {
			amount(metric[0], metric[1], metric[2])
		}
	case "insider_trade":
		e.Date = bzDate(row["filing_date"])
		symbol = bzSymbol(bzText(row["company_symbol"]))
		company = bzText(row["company_name"])
		fallback = bzOr(symbol, company, "None")
		e.Title = bzOr(symbol, company, "Company") + " insider filing: " + bzOr(bzText(bzObj(row["owner"])["insider_name"]), "insider")
		e.URL = bzPtr(bzText(row["html_url"]))
		for i, item := range bzList(row["transactions"]) {
			tx := bzObj(item)
			prefix := fmt.Sprintf("transaction_%d_", i+1)
			period := bzPtr(bzText(tx["date_transaction"]))
			e.number(prefix+"shares", tx["shares"], "shares", period)
			e.number(prefix+"price", tx["price_per_share"], "USD/share", period)
			shares, price := bzDecimal(tx["shares"]), bzDecimal(tx["price_per_share"])
			if shares != nil && price != nil {
				if total := bzMultiply(*shares, *price); total != nil {
					e.number(prefix+"value", *total, "USD", period)
				}
			}
			e.detail(prefix+"code", bzText(tx["transaction_code"]), period)
			e.detail(prefix+"acquired_or_disposed", bzText(tx["acquired_or_disposed"]), period)
		}
	case "congress_trade":
		e.Date = bzDate(row["report_date"])
		security, filer := bzObj(row["security"]), bzObj(row["filer_info"])
		symbol = bzSymbol(bzText(security["ticker"]))
		company = bzText(security["name"])
		member := bzOr(bzText(filer["display_name"]), bzText(filer["member_name"]))
		fallback = bzOr(member, "None")
		e.Title = bzJoin(" ", "Congress trade: "+bzOr(member, "member"), symbol)
		e.URL = bzPtr(bzText(row["disclosure_url"]))
		e.Currency = bzPtr("USD")
		for i, n := range benzingaAmount.FindAllString(bzText(row["amount"]), 2) {
			e.number([]string{"trade_amount_min", "trade_amount_max"}[i], strings.ReplaceAll(n, ",", ""), "USD", bzPtr(bzText(row["transaction_date"])))
		}
	case "analyst_insight":
		if bzText(row["analyst_insights"]) == "" {
			return nil
		}
		security := bzObj(row["security"])
		symbol = bzSymbol(bzText(security["symbol"]))
		company = bzText(security["name"])
		fallback = bzOr(symbol, "None")
		e.Title = bzOr(bzJoin(" ", symbol, bzText(row["firm"]), bzText(row["action"])), "Analyst insight")
		e.Currency = bzPtr("USD")
		for _, key := range []string{"action", "rating", "rating_prior"} {
			e.detail(key, bzText(row[key]), nil)
		}
		amount("price_target", "pt", "USD/share")
		amount("price_target_prior", "pt_prior", "USD/share")
	case "short_interest":
		e.Date = bzDate(row["recordDate"])
		period := bzDate(row["settlementDate"])
		symbol = bzSymbol(bzText(row["symbol"]))
		if period == "" || symbol == "" {
			return nil
		}
		company = bzText(row["company"])
		e.Title = symbol + " short interest (settlement " + period + ")"
		e.SourceEventID = "benzinga:short_interest:" + symbol + ":" + period
		e.PublishedDate = bzPtr(e.Date)
		for _, metric := range [][3]string{{"short_interest", "totalShortInterest", "shares"}, {"days_to_cover", "daysToCover", "days"},
			{"short_percent_of_float", "shortPercentOfFloat", "%"}, {"short_interest_change_pct_mom", "percentChangeMoMo", "%"},
			{"shares_float", "sharesFloat", "shares"}, {"average_daily_volume", "averageDailyVolume", "shares"}, {"shares_outstanding", "sharesOutstanding", "shares"}} {
			e.number(metric[0], row[metric[1]], metric[2], &period)
		}
		if n := bzDecimal(row["shortPriorMo"]); n != nil {
			e.Values = append(e.Values, BenzingaValue{Value: Value{Metric: "short_interest_prior_month", Period: &period, Unit: "shares"}, Previous: n})
		}
	}
	if e.Date == "" {
		return nil
	}
	if category != "wiim" {
		raw := bzScalar(row["updated"])
		if n, err := strconv.ParseInt(raw, 10, 64); err == nil && n > 0 && n <= 253402300799 {
			t := time.Unix(n, 0).UTC()
			e.Updated = &t
			e.UpdatedRaw = bzPtr(raw)
		}
	}
	e.Symbol, e.Company = bzPtr(symbol), bzPtr(company)
	if e.SourceEventID == "" {
		e.SourceEventID = "benzinga:" + category + ":" + bzOr(bzScalar(row["id"]), bzOr(fallback, symbol)+":"+e.Date)
	}
	return e
}
