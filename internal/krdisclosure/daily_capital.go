package krdisclosure

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"html"
	"io"
	"math/big"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

type CapitalValue struct {
	Metric string
	Unit   string
	Actual *string
	Reason string
}

var receiptID = regexp.MustCompile(`^[0-9]{14}$`)
var monthCode = regexp.MustCompile(`^(0[1-9]|1[0-2])$`)
var dividendLabel = regexp.MustCompile(`^(?:[0-9]+\.)?배당기준일$`)
var genericLabel = regexp.MustCompile(`^(?:[0-9]+\.)?기준일$`)
var capitalNumber = regexp.MustCompile(`^([+-]?)([0-9]*)(?:\.([0-9]*))?(?:[eE]([+-]?[0-9]+))?$`)

func capitalCorp(row map[string]any, event Event, registry Registry) string {
	if explicit, _ := row["corp_code"].(string); eightDigits.MatchString(explicit) {
		return explicit
	}
	candidate := ""
	for _, entry := range registry[corpNameKey(event.CompanyName)] {
		if !eightDigits.MatchString(entry.Code) || event.Symbol != nil && entry.Symbol != *event.Symbol {
			continue
		}
		if candidate != "" && candidate != entry.Code {
			return ""
		}
		candidate = entry.Code
	}
	return candidate
}

func (c *DailyClient) Capital(ctx context.Context, endpoint string, row map[string]any, event *Event, registry Registry, months map[string]string) ([]CapitalValue, error) {
	receipt := event.SourceEventID
	if !receiptID.MatchString(receipt) {
		return nil, nil
	}
	day, err := time.Parse("20060102", receipt[:8])
	if err != nil {
		return nil, nil
	}
	code := capitalCorp(row, *event, registry)
	if code == "" && registry == nil && event.CompanyName != "" {
		return nil, failure(codeBadResponse, "OpenDART registry unavailable")
	}
	if endpoint == "document" {
		return c.dividend(ctx, *event, code, months)
	}
	if code == "" {
		return nil, nil
	}
	params := url.Values{"corp_code": {code}}
	if endpoint != "majorstock" && endpoint != "elestock" {
		from := day.AddDate(0, 0, -365)
		floor := time.Date(2015, 1, 1, 0, 0, 0, 0, time.UTC)
		if from.Before(floor) {
			from = floor
		}
		params.Set("bgn_de", from.Format("20060102"))
		params.Set("end_de", receipt[:8])
	}
	body, err := c.request(ctx, endpoint+".json", params)
	if err != nil || body == nil {
		return nil, err
	}
	var data struct {
		List []map[string]any `json:"list"`
	}
	if json.Unmarshal(body, &data) != nil || data.List == nil {
		return nil, failure(codeBadResponse, "invalid OpenDART detail list")
	}
	var detail map[string]any
	for _, item := range data.List {
		if item == nil {
			return nil, failure(codeBadResponse, "invalid OpenDART detail row")
		}
		if item["rcept_no"] == receipt && item["corp_code"] == code {
			if detail != nil {
				return nil, failure(codeBadResponse, "duplicate OpenDART detail receipt")
			}
			detail = item
		}
	}
	if detail == nil {
		return nil, nil
	}
	if endpoint == "elestock" {
		event.EventDate = max(event.EventDate, day.Format(time.DateOnly), parseCapitalDate(field(detail, "rcept_dt")))
	}
	if endpoint == "cvbdIsDecsn" || endpoint == "bdwtIsDecsn" {
		if basis, ok := detail["act_mktprcfl_cvprc_lwtrsprc_bs"].(string); ok && strings.TrimSpace(basis) != "" && strings.TrimSpace(basis) != "-" {
			event.RawPayload["dart_reset_floor_basis"] = basis
		}
	}
	return normalizeCapital(endpoint, detail), nil
}

func parseCapitalDate(raw string) string {
	for _, layout := range []string{"2006-1-2", "20060102"} {
		if day, err := time.Parse(layout, raw); err == nil && day.Year() > 0 {
			return day.Format(time.DateOnly)
		}
	}
	return ""
}

type dividendCell struct {
	XMLName xml.Name
	Text    string `xml:",innerxml"`
}

type dividendRow struct {
	Cells []dividendCell `xml:",any"`
}

func (c *DailyClient) dividend(ctx context.Context, event Event, code string, months map[string]string) ([]CapitalValue, error) {
	body, err := c.request(ctx, "document.xml", url.Values{"rcept_no": {event.SourceEventID}})
	if err != nil || body == nil {
		return nil, err
	}
	document, err := zipEntry(body, event.SourceEventID+".xml", maxPageBytes)
	if err != nil {
		return nil, failure(codeBadResponse, "invalid DART document archive")
	}
	if document == nil {
		return nil, nil
	}
	title := removeSpace(*event.Title)
	generic := strings.Contains(title, "배당기준일") || strings.Contains(title, "배당을위한주주명부폐쇄")
	day, err := dividendDate(document, generic)
	if day == "" || err != nil {
		return nil, err
	}
	date := strings.ReplaceAll(day, "-", "")
	values := []CapitalValue{{Metric: "dividend_record_date", Unit: "YYYYMMDD", Actual: &date}}
	if code == "" {
		return values, nil
	}
	month, known := months[code]
	if !known {
		profile, err := c.request(ctx, "company.json", url.Values{"corp_code": {code}})
		if err != nil {
			return nil, err
		}
		var data struct {
			Month string `json:"acc_mt"`
		}
		if json.Unmarshal(profile, &data) == nil && monthCode.MatchString(data.Month) {
			month = strings.TrimPrefix(data.Month, "0")
		}
		months[code] = month
	}
	if month != "" {
		values = append(values, CapitalValue{Metric: "fiscal_year_end_month", Unit: "month", Actual: &month})
	}
	return values, nil
}

func isDividendCell(cell dividendCell) bool {
	name := cell.XMLName.Local
	return strings.EqualFold(name, "TD") || strings.EqualFold(name, "TH") || strings.EqualFold(name, "TU")
}

var utf8BOM = []byte("\xEF\xBB\xBF")

// isHTMLDocument reports whether document, after an optional UTF-8 byte-order
// mark, white space and leading comments, starts with an HTML tag.
func isHTMLDocument(document []byte) bool {
	rest := bytes.TrimPrefix(document, utf8BOM)
	for {
		rest = bytes.TrimLeft(rest, " \t\r\n")
		if !bytes.HasPrefix(rest, []byte("<!--")) {
			break
		}
		end := bytes.Index(rest[4:], []byte("-->"))
		if end < 0 {
			return false
		}
		rest = rest[4+end+3:]
	}
	return hasFoldPrefix(rest, "<html") || hasFoldPrefix(rest, "<!doctype html")
}

func hasFoldPrefix(b []byte, prefix string) bool {
	return len(b) >= len(prefix) && strings.EqualFold(string(b[:len(prefix)]), prefix)
}

func dividendDate(document []byte, generic bool) (string, error) {
	var decoder *xml.Decoder
	isHTML := isHTMLDocument(document)
	if isHTML {
		document = bytes.TrimPrefix(document, utf8BOM)
		if !utf8.Valid(document) {
			return "", failure(codeBadResponse, "invalid DART filing HTML encoding")
		}
		decoder = xml.NewDecoder(bytes.NewReader(document))
		decoder.Strict = false
		decoder.AutoClose = xml.HTMLAutoClose
		decoder.Entity = xml.HTMLEntity
	} else {
		decoder = xml.NewDecoder(strings.NewReader(string(document)))
	}
	dates := map[string]bool{}
	tables := 0
	for {
		token, err := decoder.Token()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			if isHTML {
				return "", failure(codeBadResponse, "invalid DART filing HTML")
			}
			return "", failure(codeBadResponse, "invalid DART filing XML")
		}
		start, ok := token.(xml.StartElement)
		if !ok {
			continue
		}
		if strings.EqualFold(start.Name.Local, "TABLE") {
			tables++
		}
		if !strings.EqualFold(start.Name.Local, "TR") {
			continue
		}
		var row dividendRow
		if decoder.DecodeElement(&row, &start) != nil {
			return "", failure(codeBadResponse, "invalid DART filing table")
		}
		for i, cell := range row.Cells {
			if i+1 == len(row.Cells) {
				break
			}
			if !isDividendCell(cell) || !isDividendCell(row.Cells[i+1]) {
				continue
			}
			label := removeSpace(html.UnescapeString(tagRE.ReplaceAllString(cell.Text, "")))
			if dividendLabel.MatchString(label) || generic && genericLabel.MatchString(label) {
				value := removeSpace(html.UnescapeString(tagRE.ReplaceAllString(row.Cells[i+1].Text, "")))
				value = strings.NewReplacer("년", "-", "월", "-", "일", "").Replace(value)
				if date := parseCapitalDate(value); date != "" {
					dates[date] = true
				}
			}
		}
	}
	if isHTML && tables == 0 {
		return "", failure(codeBadResponse, "DART filing HTML without table")
	}
	if len(dates) == 1 {
		for date := range dates {
			return date, nil
		}
	}
	return "", nil
}

func parseCapitalNumber(raw any) *string {
	text, ok := raw.(string)
	if !ok {
		return nil
	}
	text = strings.TrimSuffix(strings.TrimSpace(strings.ReplaceAll(text, ",", "")), "%")
	m := capitalNumber.FindStringSubmatch(text)
	if m == nil || m[2]+m[3] == "" || len(strings.TrimLeft(m[2]+m[3], "0")) > 40 {
		return nil
	}
	exponent := 0
	if m[4] != "" {
		var err error
		exponent, err = strconv.Atoi(m[4])
		if err != nil {
			return nil
		}
	}
	scale := exponent - len(m[3])
	if scale < -28 || scale > 20 {
		return nil
	}
	digits := strings.TrimLeft(m[2]+m[3], "0")
	if len(digits)+scale > 20 {
		return nil
	}
	var plain string
	switch {
	case scale >= 0:
		plain = digits + strings.Repeat("0", scale)
	case len(digits)+scale <= 0:
		plain = "0." + strings.Repeat("0", -scale-len(digits)) + digits
	default:
		i := len(digits) + scale
		plain = digits[:i] + "." + digits[i:]
	}
	if digits == "" && scale >= 0 {
		plain = "0"
	}
	if m[1] == "-" {
		plain = "-" + plain
	}
	return &plain
}

func normalizeCapital(endpoint string, detail map[string]any) []CapitalValue {
	read := func(field string) *string { return parseCapitalNumber(detail[field]) }
	var values []CapitalValue
	add := func(metric, unit string, actual *string) {
		values = append(values, CapitalValue{Metric: metric, Unit: unit, Actual: actual})
	}
	switch endpoint {
	case "majorstock", "elestock":
		after, change := read("stkrt"), read("stkrt_irds")
		if endpoint == "elestock" {
			after, change = read("sp_stock_lmp_rate"), read("sp_stock_lmp_irds_rate")
		}
		add("holder_ratio_after", "%", after)
		add("holder_ratio_change", "percentage_point", change)
		var before *string
		if after != nil && change != nil {
			a, _ := new(big.Rat).SetString(*after)
			b, _ := new(big.Rat).SetString(*change)
			scale := func(value string) int {
				_, fraction, _ := strings.Cut(value, ".")
				return len(fraction)
			}
			text := a.Sub(a, b).FloatString(max(scale(*after), scale(*change)))
			before = &text
		}
		add("holder_ratio_before", "%", before)
	case "piicDecsn", "fricDecsn", "crDecsn", "tsstkAqDecsn", "tsstkDpDecsn":
		for _, class := range []struct{ suffix, name string }{{"ostk", "common"}, {"estk", "preferred"}} {
			switch endpoint {
			case "piicDecsn", "fricDecsn":
				add("new_shares_"+class.name, "shares", read("nstk_"+class.suffix+"_cnt"))
				add("shares_before_"+class.name, "shares", read("bfic_tisstk_"+class.suffix))
			case "crDecsn":
				add("reduced_shares_"+class.name, "shares", read("crstk_"+class.suffix+"_cnt"))
				add("shares_before_"+class.name, "shares", read("bfcr_tisstk_"+class.suffix))
			default:
				prefix, metric := "aq", "buyback"
				if endpoint == "tsstkDpDecsn" {
					prefix, metric = "dp", "treasury_sale"
				}
				add(metric+"_shares_"+class.name, "shares", read(prefix+"pln_stk_"+class.suffix))
				add(metric+"_amount_"+class.name, "KRW", read(prefix+"pln_prc_"+class.suffix))
			}
		}
	case "cvbdIsDecsn", "bdwtIsDecsn", "exbdIsDecsn":
		face := read("bd_fta")
		add("bond_face_amount", "KRW", face)
		if endpoint == "exbdIsDecsn" {
			add("exchange_price", "KRW/share", read("ex_prc"))
			add("exchange_shares", "shares", read("extg_stkcnt"))
			break
		}
		price, shares, ratio := read("cv_prc"), read("cvisstk_cnt"), read("cvisstk_tisstk_vs")
		if endpoint == "bdwtIsDecsn" {
			price, shares, ratio = read("ex_prc"), read("nstk_isstk_cnt"), read("nstk_isstk_tisstk_vs")
		}
		floor := read("act_mktprcfl_cvprc_lwtrsprc")
		add("conversion_price", "KRW/share", price)
		add("conversion_shares", "shares", shares)
		add("conversion_reset_floor", "KRW/share", floor)
		add("filed_dilution", "%", ratio)
		positive := func(value *string) *big.Rat {
			if value == nil {
				return nil
			}
			r, _ := new(big.Rat).SetString(*value)
			if r.Sign() <= 0 {
				return nil
			}
			return r
		}
		var outstanding *capitalDecimal
		if s, r := positive(shares), positive(ratio); s != nil && r != nil {
			outstanding = quotient(capitalDecimal{s, decimalScale(shares)}, capitalDecimal{r, decimalScale(ratio)}, 100)
		}
		add("implied_shares_outstanding", "shares", capitalRatio(outstanding))
		var dilution *capitalDecimal
		reason := ""
		switch a, b := positive(face), positive(floor); {
		case a == nil:
			reason = "missing_or_invalid_face_amount"
		case b == nil:
			reason = "missing_or_invalid_reset_floor"
		case outstanding == nil:
			reason = "missing_or_invalid_shares_outstanding"
		default:
			perShare := quotient(capitalDecimal{a, decimalScale(face)}, capitalDecimal{b, decimalScale(floor)}, 1)
			unscaled := quotient(*perShare, *outstanding, 1)
			dilution = quotient(*unscaled, capitalDecimal{value: big.NewRat(1, 1)}, 100)
		}
		values = append(values, CapitalValue{Metric: "worst_case_dilution", Unit: "%", Actual: capitalRatio(dilution), Reason: reason})
	}
	return values
}

type capitalDecimal struct {
	value *big.Rat
	scale int
}

func decimalScale(value *string) int {
	_, fraction, _ := strings.Cut(*value, ".")
	return len(fraction)
}

// quotient follows Decimal's preferred scale for exact results and rounds
// repeating results to the 40-digit context used by the AT capital parser.
func quotient(a, b capitalDecimal, multiplier int64) *capitalDecimal {
	result := new(big.Rat).Quo(a.value, b.value)
	result.Mul(result, big.NewRat(multiplier, 1))
	scale := a.scale - b.scale
	denominator := new(big.Int).Set(result.Denom())
	var places [2]int
	for i, divisor := range []int64{2, 5} {
		factor := big.NewInt(divisor)
		remainder := new(big.Int)
		for remainder.Mod(denominator, factor).Sign() == 0 {
			denominator.Quo(denominator, factor)
			places[i]++
		}
	}
	digits := len(result.Num().String()) - len(result.Denom().String())
	threshold := new(big.Rat).SetInt(new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(max(digits, -digits))), nil))
	if digits < 0 {
		threshold.Inv(threshold)
	}
	if result.Cmp(threshold) < 0 {
		digits--
	}
	maxScale := 39 - digits
	if denominator.Cmp(big.NewInt(1)) == 0 {
		minimum := max(places[0], places[1])
		if minimum == 0 {
			digits := result.Num().String()
			minimum = len(strings.TrimRight(digits, "0")) - len(digits)
		}
		scale = max(scale, minimum)
	} else {
		scale = maxScale
	}
	scale = min(scale, maxScale)
	rounded := roundCapital(result, scale)
	return &capitalDecimal{rounded, scale}
}

func roundCapital(value *big.Rat, scale int) *big.Rat {
	factor := new(big.Rat).SetInt(new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(max(scale, -scale))), nil))
	if scale < 0 {
		factor.Inv(factor)
	}
	scaled := new(big.Rat).Mul(value, factor)
	integer, remainder := new(big.Int), new(big.Int)
	integer.QuoRem(scaled.Num(), scaled.Denom(), remainder)
	half := remainder.Lsh(remainder, 1).Cmp(scaled.Denom())
	if half > 0 || half == 0 && integer.Bit(0) == 1 {
		integer.Add(integer, big.NewInt(1))
	}
	return new(big.Rat).Quo(new(big.Rat).SetInt(integer), factor)
}

func capitalRatio(value *capitalDecimal) *string {
	if value == nil {
		return nil
	}
	text := value.value.FloatString(max(0, value.scale))
	return &text
}
