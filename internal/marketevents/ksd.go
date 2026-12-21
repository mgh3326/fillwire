package marketevents

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"
)

const KISKSD = "kis_ksd"
const ksdCap = 100
const ksdMalformedThreshold = 5

type KSDFetch func(ctx context.Context, kind, from, to string) ([]map[string]any, error)

type KSDEvent struct {
	Category        string         `json:"category"`
	Symbol          string         `json:"symbol"`
	CompanyName     *string        `json:"company_name"`
	Title           string         `json:"title"`
	EventDate       string         `json:"event_date"`
	SourceEventID   string         `json:"source_event_id"`
	FirstReceivedAt time.Time      `json:"first_received_at"`
	Payload         map[string]any `json:"raw_payload_json"`
	Values          []Value        `json:"values"`
}

type KSDWindow struct {
	From string `json:"from"`
	To   string `json:"to"`
}

type KSDKindResult struct {
	Kind        string      `json:"kind"`
	Rows        int         `json:"rows"`
	Malformed   int         `json:"malformed"`
	Unscheduled int         `json:"skipped_unscheduled"`
	Truncated   []KSDWindow `json:"truncated_windows,omitempty"`
}

func (s *Source) collectKSD(ctx context.Context, capture Capture, from, to time.Time) (Capture, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Minute)
	defer cancel()
	p := Partition{Date: capture.To, Status: "succeeded", Started: true}
	clock := s.Clock
	if clock == nil {
		clock = time.Now
	}
	malformed := 0
	for _, spec := range ksdSpecs {
		result := KSDKindResult{Kind: spec.kind}
		err := visitKSDWindows(ctx, s.KSD, spec.kind, from, to, func(rows []map[string]any, truncated *KSDWindow) {
			result.Rows += len(rows)
			if truncated != nil {
				result.Truncated = append(result.Truncated, *truncated)
			}
			for _, row := range rows {
				event, err := normalizeKSD(spec, row, clock().UTC())
				switch {
				case errors.Is(err, errKSDUnscheduled):
					result.Unscheduled++
				case err != nil:
					result.Malformed++
				default:
					p.KSDEvents = append(p.KSDEvents, event)
				}
			}
		})
		capture.KSDResults = append(capture.KSDResults, result)
		if err != nil {
			return capture, fmt.Errorf("KSD %s fetch: %w", spec.kind, err)
		}
		malformed += result.Malformed
	}
	var runErr error
	if malformed > ksdMalformedThreshold {
		p.Status, p.Error = "failed", "malformed_threshold"
		runErr = fmt.Errorf("KSD malformed rows %d exceed threshold %d", malformed, ksdMalformedThreshold)
	}
	capture.Partitions = append(capture.Partitions, p)
	if s.Writer != nil {
		if err := s.Writer.Save(ctx, KISKSD, p, false); err != nil {
			return capture, err
		}
	}
	return capture, runErr
}

func visitKSDWindows(ctx context.Context, fetch KSDFetch, kind string, from, to time.Time, accept func([]map[string]any, *KSDWindow)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	rows, err := fetch(ctx, kind, from.Format("20060102"), to.Format("20060102"))
	if err != nil {
		return err
	}
	if len(rows) < ksdCap {
		accept(rows, nil)
		return nil
	}
	if from.Equal(to) {
		accept(rows, &KSDWindow{From: from.Format(dateLayout), To: to.Format(dateLayout)})
		return nil
	}
	mid := from.AddDate(0, 0, int(to.Sub(from)/(24*time.Hour))/2)
	if err := visitKSDWindows(ctx, fetch, kind, from, mid, accept); err != nil {
		return err
	}
	return visitKSDWindows(ctx, fetch, kind, mid.AddDate(0, 0, 1), to, accept)
}

var (
	errKSDUnscheduled = errors.New("KSD row has no listing date")
	errKSDMalformed   = errors.New("KSD row is malformed")
	ksdSymbol         = regexp.MustCompile(`^[A-Za-z0-9]{6}$`)
	ksdDecimal        = regexp.MustCompile(`^[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?$`)
	ksdDepositRange   = regexp.MustCompile(`^[0-9]{4}/[0-9]{2}/[0-9]{2} ~ [0-9]{4}/[0-9]{2}/[0-9]{2}$`)
)

func ksdDate(value any) string {
	s, ok := value.(string)
	if !ok {
		return ""
	}
	for _, layout := range []string{"20060102", "2006/01/02", dateLayout} {
		if date, err := time.Parse(layout, s); err == nil && date.Year() > 0 && date.Format(layout) == s {
			return date.Format(dateLayout)
		}
	}
	return ""
}

// ksdAmountText retains precision and scale, including the Decimal string
// form used by AT in the dividend payload.
func ksdAmountText(value any) (*string, error) {
	if value == nil || value == "" {
		return nil, nil
	}
	raw := strings.TrimSpace(fmt.Sprint(value))
	if !ksdDecimal.MatchString(raw) {
		return nil, errKSDMalformed
	}
	mantissa, exp, _ := strings.Cut(strings.ToLower(raw), "e")
	exponent := 0
	if exp != "" {
		var err error
		exponent, err = strconv.Atoi(exp)
		// PostgreSQL numeric cannot store exponents outside these bounds.
		if err != nil || exponent > 131071 || exponent < -16383 {
			return nil, errKSDMalformed
		}
	}
	sign := ""
	if strings.HasPrefix(mantissa, "-") {
		sign = "-"
	}
	whole, fractional, _ := strings.Cut(strings.TrimLeft(mantissa, "+-"), ".")
	scale := exponent - len(fractional)
	digits := strings.TrimLeft(whole+fractional, "0")
	if digits == "" {
		digits = "0"
	}
	adjusted := scale + len(digits) - 1
	var amount string
	switch {
	case scale == 0:
		amount = sign + digits
	case scale < 0 && adjusted >= -6:
		point := len(digits) + scale
		if point <= 0 {
			amount = sign + "0." + strings.Repeat("0", -point) + digits
		} else {
			amount = sign + digits[:point] + "." + digits[point:]
		}
	default:
		coefficient := digits[:1]
		if len(digits) > 1 {
			coefficient += "." + digits[1:]
		}
		amount = fmt.Sprintf("%s%sE%+d", sign, coefficient, adjusted)
	}
	return &amount, nil
}

func ksdString(value any) string {
	switch value {
	case nil, false:
		return ""
	case true:
		return "True"
	}
	if n, ok := value.(json.Number); ok {
		if r, valid := decimalRat(n.String()); valid && r.Sign() == 0 {
			return ""
		}
	}
	return strings.TrimSpace(fmt.Sprint(value))
}

func normalizeKSD(spec ksdSpec, row map[string]any, received time.Time) (KSDEvent, error) {
	rawDate := row[spec.dateField]
	if spec.kind == "list_info" && (rawDate == nil || rawDate == "") {
		return KSDEvent{}, errKSDUnscheduled
	}
	date := ksdDate(rawDate)
	depositEnd := ""
	if spec.kind == "mand_deposit" {
		if raw, ok := rawDate.(string); ok && ksdDepositRange.MatchString(raw) {
			date, depositEnd = ksdDate(raw[:10]), ksdDate(raw[13:])
			if depositEnd == "" || depositEnd < date {
				return KSDEvent{}, errKSDMalformed
			}
		}
	}
	symbol := ksdString(row["sht_cd"])
	if date == "" || !ksdSymbol.MatchString(symbol) {
		return KSDEvent{}, errKSDMalformed
	}
	event := KSDEvent{Category: "corporate_event", Symbol: symbol, EventDate: date,
		FirstReceivedAt: received, Payload: clonePayload(row), Values: []Value{}}
	event.Payload[spec.dateField] = date
	if spec.kind == "dividend" {
		if err := normalizeKSDDividend(&event, row); err != nil {
			return KSDEvent{}, err
		}
	} else if err := normalizeKSDCorporate(&event, spec, row, depositEnd); err != nil {
		return KSDEvent{}, err
	}
	event.Payload = redact(event.Payload).(map[string]any)
	return event, nil
}

func normalizeKSDDividend(event *KSDEvent, row map[string]any) error {
	paymentKey := "unknown"
	event.Payload["payment_date"] = nil
	if raw := row["divi_pay_dt"]; raw != nil && raw != "" {
		payment := ksdDate(raw)
		if payment == "" {
			return errKSDMalformed
		}
		event.Payload["payment_date"] = payment
		paymentKey = strings.ReplaceAll(payment, "-", "")
	}
	amount, err := ksdAmountText(row["per_sto_divi_amt"])
	if err != nil {
		return err
	}
	event.Payload["dps"] = amount
	if amount != nil {
		event.Values = append(event.Values, Value{Metric: "dps", Actual: amount, Unit: "KRW"})
	}
	event.Category = "dividend"
	event.SourceEventID = strings.Join([]string{event.Symbol, strings.ReplaceAll(event.EventDate, "-", ""), paymentKey, ksdString(row["divi_kind"])}, ":")
	event.Title = event.Symbol + " 배당 기준일"
	if company := ksdString(row["isin_name"]); company != "" {
		event.CompanyName = &company
	}
	return nil
}

func normalizeKSDCorporate(event *KSDEvent, spec ksdSpec, row map[string]any, depositEnd string) error {
	name := event.Symbol
	for _, field := range []string{"isin_name", "cust_nm", "opp_cust_nm"} {
		raw := row[field]
		if raw != nil && raw != "" {
			if company := ksdString(raw); company != "" {
				event.CompanyName, name = &company, company
			}
			break
		}
	}
	event.Title = name + " " + spec.label
	event.Payload["kind"] = spec.kind
	if depositEnd != "" {
		rangeText := event.EventDate + " ~ " + depositEnd
		event.Values = append(event.Values, Value{Metric: spec.dateField, Details: map[string]*string{
			"source_field": &spec.dateField, "date_or_range": &rangeText, "deposit_start": &event.EventDate, "deposit_end": &depositEnd,
		}})
		event.Payload["deposit_end"] = depositEnd
	}
	excluded := map[string]bool{spec.dateField: true, "isin_name": true, "cust_nm": true, "opp_cust_nm": true}
	for _, field := range spec.dateFields {
		excluded[field] = true
		raw := row[field]
		if raw == nil || raw == "" {
			continue
		}
		date := ksdDate(raw)
		if date == "" {
			date = strings.TrimSpace(fmt.Sprint(raw))
		} else {
			event.Payload[field] = date
		}
		event.Values = append(event.Values, Value{Metric: field, Details: map[string]*string{
			"source_field": &field, "date_or_range": &date,
		}})
	}
	for _, metric := range spec.amounts {
		raw := row[metric.field]
		if number, ok := raw.(json.Number); ok && strings.ContainsAny(number.String(), ".eE") {
			return errKSDMalformed
		}
		amount, err := ksdAmountText(raw)
		if err != nil {
			return err
		}
		if amount != nil {
			event.Values = append(event.Values, Value{Metric: metric.field, Actual: amount, Unit: metric.unit})
		}
	}
	identity := map[string]map[string]string{"selected": {}, "provider": {}}
	for _, field := range spec.identityFields {
		identity["selected"][field] = ksdString(row[field])
	}
	for field, value := range row {
		if !excluded[field] {
			identity["provider"][field] = ksdString(value)
		}
	}
	var encoded bytes.Buffer
	encoder := json.NewEncoder(&encoded)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(identity); err != nil {
		return err
	}
	// Match Python json.dumps(sort_keys=True, separators=(",", ":"), ensure_ascii=True).
	var ascii strings.Builder
	for _, r := range strings.TrimSuffix(encoded.String(), "\n") {
		switch {
		case r < 0x7f:
			ascii.WriteRune(r)
		case r <= 0xffff:
			fmt.Fprintf(&ascii, "\\u%04x", r)
		default:
			high, low := utf16.EncodeRune(r)
			fmt.Fprintf(&ascii, "\\u%04x\\u%04x", high, low)
		}
	}
	hash := sha256.Sum256([]byte(ascii.String()))
	event.SourceEventID = fmt.Sprintf("%s:%s:%s:%x", spec.kind, event.Symbol, strings.ReplaceAll(event.EventDate, "-", ""), hash[:10])
	return nil
}
