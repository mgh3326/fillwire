package krdisclosure

import (
	"errors"
	"regexp"
	"strings"
	"time"
	"unicode"
)

// Event is one public.market_events row as auto_trader's
// normalize_dart_disclosure_row builds it (origin/main 128fbad,
// app/services/market_events/normalizers.py), plus first_received_at. Its JSON
// form is the shadow line and names the insert columns. Columns not here take
// their database default or NULL, as in the Python insert.
type Event struct {
	Category           string         `json:"category"`
	Market             string         `json:"market"`
	Country            string         `json:"country"`
	Symbol             *string        `json:"symbol"`
	CompanyName        string         `json:"company_name"`
	Title              *string        `json:"title"`
	EventDate          string         `json:"event_date"`
	PublishedDate      *string        `json:"published_date"`
	PublishedPrecision *string        `json:"published_precision"`
	GroupKey           *string        `json:"group_key"`
	SourceTimezone     string         `json:"source_timezone"`
	TimeHint           string         `json:"time_hint"`
	Status             string         `json:"status"`
	Source             string         `json:"source"`
	SourceEventID      string         `json:"source_event_id"`
	SourceURL          string         `json:"source_url"`
	RawPayload         map[string]any `json:"raw_payload_json"`
	FirstReceivedAt    time.Time      `json:"first_received_at"`
}

// earningsKeywords is auto_trader _DART_EARNINGS_KEYWORDS, in order.
var earningsKeywords = []string{
	"분기보고서", "반기보고서", "사업보고서", "영업실적", "잠정실적",
	"매출액또는손익구조", "영업손실", "영업이익", "실적", "전망",
}

// classifyCategory is auto_trader classify_dart_category.
func classifyCategory(reportName string) string {
	for _, kw := range earningsKeywords {
		if strings.Contains(reportName, kw) {
			return "earnings"
		}
	}
	return "disclosure"
}

// correctionTags is auto_trader _DART_CORRECTION_TAGS.
var correctionTags = []string{
	"기재정정", "첨부정정", "첨부추가", "변경등록", "연장결정", "발행조건확정", "정정명령부과", "정정제출요구",
}

func removeSpace(s string) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsSpace(r) {
			return -1
		}
		return r
	}, s)
}

// baseReportName is auto_trader dart_base_report_name: leading correction
// tags removed, then every whitespace character.
func baseReportName(reportName string) string {
	rest := reportName
	stripped := false
	for {
		trimmed := strings.TrimLeftFunc(rest, unicode.IsSpace)
		matched := false
		for _, tag := range correctionTags {
			if p := "[" + tag + "]"; strings.HasPrefix(trimmed, p) {
				rest, matched, stripped = trimmed[len(p):], true, true
				break
			}
		}
		if !matched {
			break
		}
	}
	if !stripped {
		rest = reportName
	}
	return removeSpace(rest)
}

// groupKey is auto_trader dart_group_key.
func groupKey(corpCode string, symbol *string, corpName, reportName string) *string {
	base := baseReportName(reportName)
	issuer := strings.TrimSpace(corpCode)
	if issuer == "" && symbol != nil {
		issuer = *symbol
	}
	if issuer == "" {
		issuer = strings.Join(strings.Fields(corpName), " ")
	}
	if base == "" || issuer == "" {
		return nil
	}
	key := "dart:" + issuer + ":" + base
	return &key
}

var (
	krShortCode = regexp.MustCompile(`^[0-9A-Z]{6}$`)
	timeOfDayRE = regexp.MustCompile(`[T ]([0-9]{2}):([0-9]{2})(?::([0-9]{2}))?`)
	eightDigits = regexp.MustCompile(`^[0-9]{8}`)
)

func field(row map[string]any, keys ...string) string {
	for _, k := range keys {
		if s, ok := row[k].(string); ok {
			if s = strings.TrimSpace(s); s != "" {
				return s
			}
		}
	}
	return ""
}

// joinReceiptTime is auto_trader join_receipt_times for one row: the scraped
// HH:MM of day is applied only when day equals the row's own official receipt
// date. The time is kept in rcept_dt as "YYYY-MM-DD HH:MM:00".
func joinReceiptTime(row map[string]any, day time.Time, hhmm string) (map[string]any, bool) {
	out := make(map[string]any, len(row))
	for k, v := range row {
		out[k] = v
	}
	official := field(row, "rcept_dt")
	if hhmm == "" || len(official) < 8 || official[:8] != day.Format("20060102") {
		return out, false
	}
	out["rcept_dt"] = day.Format("2006-01-02") + " " + hhmm + ":00"
	return out, true
}

// normalize builds the market_events row for one official list.json row whose
// receipt time (if any) has been joined into rcept_dt. A row without a
// stock_code keeps symbol NULL: auto_trader resolves unlisted filers through
// the corpCode registry on its daily run, and a NULL symbol never clears one
// that run stores. Note: a field() value is whitespace-trimmed; auto_trader
// strips the same fields.
func normalize(row map[string]any, receivedAt time.Time) (Event, error) {
	receipt := field(row, "rcept_no", "rcp_no")
	receiptDate := field(row, "rcept_dt", "date")
	if receipt == "" || receiptDate == "" {
		return Event{}, errors.New("row missing rcept_no or rcept_dt")
	}
	var eventDate time.Time
	var err error
	if eightDigits.MatchString(receiptDate) {
		eventDate, err = time.Parse("20060102", receiptDate[:8])
	} else if len(receiptDate) >= 10 {
		eventDate, err = time.Parse("2006-01-02", receiptDate[:10])
	} else {
		err = errors.New("short rcept_dt")
	}
	if err != nil {
		return Event{}, errors.New("row has an unreadable rcept_dt")
	}
	corpName := field(row, "corp_name")
	reportName := field(row, "report_nm")
	var symbol *string
	payload := row
	if code := field(row, "stock_code", "corp_cls_stock_code"); code == "" {
		// resolve_dart_symbol_by_name with no registry: fillwire does not read
		// corpCode.xml, so the reason is the one auto_trader records when its
		// registry is unavailable.
		reason := "registry_unavailable"
		if strings.Join(strings.Fields(corpName), " ") == "" {
			reason = "no_registry_match"
		}
		payload = make(map[string]any, len(row)+1)
		for k, v := range row {
			payload[k] = v
		}
		payload["symbol_resolution_reason"] = reason
	} else if krShortCode.MatchString(code) {
		symbol = &code
	}
	ev := Event{
		Category:        classifyCategory(reportName),
		Market:          "kr",
		Country:         "KR",
		Symbol:          symbol,
		CompanyName:     corpName,
		EventDate:       eventDate.Format("2006-01-02"),
		GroupKey:        groupKey(field(row, "corp_code"), symbol, corpName, reportName),
		SourceTimezone:  "Asia/Seoul",
		TimeHint:        "unknown",
		Status:          "released",
		Source:          "dart",
		SourceEventID:   receipt,
		SourceURL:       "https://dart.fss.or.kr/dsaf001/main.do?rcpNo=" + receipt,
		RawPayload:      payload,
		FirstReceivedAt: receivedAt.UTC(),
	}
	if reportName != "" {
		ev.Title = &reportName
	}
	// _dart_publication: a timed receipt writes no publication columns (the
	// reader takes minute precision from raw rcept_dt, basis dart_receipt_time);
	// a date-only receipt is date precision.
	if !timeOfDayRE.MatchString(receiptDate) {
		day, precision := ev.EventDate, "date"
		ev.PublishedDate, ev.PublishedPrecision = &day, &precision
	}
	return ev, nil
}

// Timed reports whether the row carries a minute receipt time.
func (e Event) Timed() bool { return e.PublishedPrecision == nil }
