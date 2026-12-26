package cryptonotices

import (
	"encoding/json"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
)

const (
	UpbitSource   = "upbit_notice"
	BithumbSource = "bithumb_notice"
	Category      = "crypto_exchange_notice"
	Market        = "crypto"
	SourceTZ      = "Asia/Seoul"
	TimeHint      = "unknown"
	Status        = "released"
)

// Notice is one normalized public.market_events row for crypto notices plus
// the raw provider payload and content hash auto_trader records.
type Notice struct {
	Category           string
	Market             string
	Symbol             *string
	Title              string
	EventDate          string // YYYY-MM-DD (KST date of provider creation)
	ReleaseTimeUTC     time.Time
	ReleaseTimeLocal   time.Time // KST wall clock labelled UTC for timestamp without time zone
	SourceTimezone     string
	TimeHint           string
	Status             string
	Source             string
	SourceEventID      string
	SourceURL          string
	ProviderCreatedAt  time.Time
	ProviderCreatedRaw string
	ProviderUpdatedAt  *time.Time
	ProviderUpdatedRaw *string
	FirstReceivedAt    time.Time
	FetchedAt          time.Time
	RawPayload         map[string]any
	ContentHash        string
}

var (
	tickerRE    = regexp.MustCompile(`\(([A-Z0-9][A-Z0-9]{0,14})\)`)
	bithumbIDRE = regexp.MustCompile(`/(\d+)(?:[/?#]|$)`)
)

var noticeKindRules = []struct {
	kind    string
	phrases []string
}{
	{"delisting", []string{"거래지원 종료", "상장폐지", "거래 종료", "delisting", "delist"}},
	{"warning_release", []string{"유의종목 지정 해제", "유의종목 해제", "거래유의 종목 해제", "warning release"}},
	{"warning_designation", []string{"유의종목 지정", "거래유의 종목 지정", "거래 유의 종목 지정", "warning designation"}},
	{"deposit_withdrawal_suspend", []string{"입출금 일시 중단", "출금 일시 중단", "입출금 일시 중지", "입출금 중단", "입금 및 출금 중단", "deposit and withdrawal suspension"}},
	{"deposit_withdrawal_resume", []string{"입출금 재개", "입금 및 출금 재개", "deposit and withdrawal resume"}},
	{"listing", []string{"신규 거래지원", "거래지원 개시", "신규 상장", "원화 마켓 추가", "BTC 마켓 추가", "마켓 디지털 자산 추가", "listing", "listed"}},
}

// ClassifyNoticeKind applies only the exact known phrases, in auto_trader's
// order; an unknown notice is "other".
func ClassifyNoticeKind(title string, categories []string) string {
	text := title + " " + strings.Join(categories, " ")
	for _, rule := range noticeKindRules {
		for _, phrase := range rule.phrases {
			if strings.Contains(text, phrase) {
				return rule.kind
			}
		}
	}
	for _, category := range categories {
		if strings.TrimSpace(category) == "마켓추가" {
			return "listing"
		}
	}
	return "other"
}

// ExtractTicker returns a parenthesized upper-case ticker only when the title
// carries exactly one distinct one and it is in the known set.
func ExtractTicker(title string, known map[string]bool) *string {
	matches := tickerRE.FindAllStringSubmatch(title, -1)
	distinct := map[string]bool{}
	for _, match := range matches {
		distinct[match[1]] = true
	}
	if len(distinct) != 1 {
		return nil
	}
	for ticker := range distinct {
		if known[ticker] {
			return new(ticker)
		}
	}
	return nil
}

// noticeSymbolShouldClear reports whether a revised title disproves an old
// attribution: no parenthesized ticker, or more than one distinct ticker.
func noticeSymbolShouldClear(title string) bool {
	distinct := map[string]bool{}
	for _, match := range tickerRE.FindAllStringSubmatch(title, -1) {
		distinct[match[1]] = true
	}
	return len(distinct) != 1
}

func categoriesFrom(value any) ([]string, error) {
	switch v := value.(type) {
	case string:
		return []string{v}, nil
	case []any:
		out := make([]string, 0, len(v))
		for _, item := range v {
			s, ok := item.(string)
			if !ok {
				return nil, contractError("bad_response", "invalid categories")
			}
			out = append(out, s)
		}
		return out, nil
	default:
		return nil, contractError("bad_response", "invalid categories")
	}
}

func parseAwareTime(value any, field string) (time.Time, string, error) {
	raw, ok := value.(string)
	if !ok || strings.TrimSpace(raw) == "" {
		return time.Time{}, "", contractError("bad_response", "missing "+field)
	}
	text := strings.ReplaceAll(strings.TrimSpace(raw), "Z", "+00:00")
	layouts := []string{
		"2006-01-02T15:04:05.999999999Z07:00",
		"2006-01-02 15:04:05.999999999Z07:00",
		"2006-01-02T15:04:05.999999999Z0700",
		"2006-01-02 15:04:05.999999999Z0700",
	}
	for _, layout := range layouts {
		if parsed, err := time.Parse(layout, text); err == nil {
			return parsed.UTC(), raw, nil
		}
	}
	return time.Time{}, "", contractError("bad_response", "invalid "+field)
}

func parseBithumbTime(value any, field string) (time.Time, string, error) {
	raw, ok := value.(string)
	if !ok {
		return time.Time{}, "", contractError("bad_response", "missing "+field)
	}
	parsed, err := time.Parse("2006-01-02 15:04:05", raw)
	if err != nil {
		return time.Time{}, "", contractError("bad_response", "invalid "+field)
	}
	local := time.Date(parsed.Year(), parsed.Month(), parsed.Day(), parsed.Hour(), parsed.Minute(), parsed.Second(), parsed.Nanosecond(), kst.Zone)
	return local.UTC(), raw, nil
}

func kstDate(t time.Time) string { return t.In(kst.Zone).Format("2006-01-02") }

// kstWall turns an instant into its KST wall-clock time labelled UTC. pgx
// ignores the location of a timestamp without time zone and keeps the wall
// clock fields.
func kstWall(t time.Time) time.Time {
	k := t.In(kst.Zone)
	return time.Date(k.Year(), k.Month(), k.Day(), k.Hour(), k.Minute(), k.Second(), k.Nanosecond(), time.UTC)
}

func cloneRow(row map[string]any) map[string]any {
	out := make(map[string]any, len(row)+2)
	for k, v := range row {
		out[k] = v
	}
	return out
}

// upbitNoticeID returns str(row.get("id")) the way auto_trader validates it:
// an integer JSON number or a non-empty string.
func upbitNoticeID(value any) (string, error) {
	switch v := value.(type) {
	case string:
		if v == "" {
			return "", contractError("bad_response", "invalid Upbit notice id")
		}
		return v, nil
	case json.Number:
		raw := string(v)
		if strings.ContainsAny(raw, ".eE") {
			return "", contractError("bad_response", "invalid Upbit notice id")
		}
		if _, err := strconv.Atoi(raw); err != nil {
			return "", contractError("bad_response", "invalid Upbit notice id")
		}
		return raw, nil
	default:
		return "", contractError("bad_response", "invalid Upbit notice id")
	}
}

// lookupIDString approximates Python str(row.get("id")) for the known-id stop
// marker check. Valid provider rows always carry string/int IDs.
func lookupIDString(value any) string {
	switch v := value.(type) {
	case nil:
		return "None"
	case string:
		return v
	case json.Number:
		return string(v)
	case bool:
		if v {
			return "True"
		}
		return "False"
	default:
		return ""
	}
}

func requiredTitle(row map[string]any, source string) (string, error) {
	title, ok := row["title"].(string)
	if !ok || strings.TrimSpace(title) == "" {
		return "", contractError("bad_response", "invalid "+source+" title")
	}
	return strings.TrimSpace(title), nil
}

// NormalizeUpbitNotice builds the AT row for one Upbit announcement row.
func NormalizeUpbitNotice(row map[string]any, knownTickers map[string]bool, receivedAt time.Time) (Notice, error) {
	id, err := upbitNoticeID(row["id"])
	if err != nil {
		return Notice{}, err
	}
	title, err := requiredTitle(row, "Upbit")
	if err != nil {
		return Notice{}, err
	}
	categories, err := categoriesFrom(row["category"])
	if err != nil {
		return Notice{}, err
	}
	created, createdRaw, err := parseAwareTime(row["first_listed_at"], "first_listed_at")
	if err != nil {
		return Notice{}, err
	}
	listed, listedRaw, err := parseAwareTime(row["listed_at"], "listed_at")
	if err != nil {
		return Notice{}, err
	}
	kind := ClassifyNoticeKind(title, categories)
	rawPayload := cloneRow(row)
	rawPayload["categories"] = categories
	rawPayload["notice_kind"] = kind
	hash, err := contentHash(row)
	if err != nil {
		return Notice{}, err
	}
	notice := Notice{
		Category:           Category,
		Market:             Market,
		Symbol:             ExtractTicker(title, knownTickers),
		Title:              title,
		EventDate:          kstDate(created),
		ReleaseTimeUTC:     created,
		ReleaseTimeLocal:   kstWall(created),
		SourceTimezone:     SourceTZ,
		TimeHint:           TimeHint,
		Status:             Status,
		Source:             UpbitSource,
		SourceEventID:      id,
		SourceURL:          "https://upbit.com/service_center/notice?id=" + id,
		ProviderCreatedAt:  created,
		ProviderCreatedRaw: createdRaw,
		FirstReceivedAt:    receivedAt.UTC(),
		FetchedAt:          receivedAt.UTC(),
		RawPayload:         rawPayload,
		ContentHash:        hash,
	}
	if !listed.Equal(created) {
		notice.ProviderUpdatedAt = new(listed)
		notice.ProviderUpdatedRaw = new(listedRaw)
	}
	return notice, nil
}

func bithumbNoticeID(value any) (string, error) {
	pcURL, ok := value.(string)
	if !ok {
		return "", contractError("bad_response", "missing pc_url")
	}
	parsed, err := url.Parse(pcURL)
	if err != nil {
		return "", contractError("bad_response", "invalid pc_url host")
	}
	if strings.ToLower(parsed.Scheme) != "https" {
		return "", contractError("bad_response", "invalid pc_url host")
	}
	host := strings.ToLower(parsed.Hostname())
	if host != "api.bithumb.com" && host != "feed.bithumb.com" && host != "www.bithumb.com" {
		return "", contractError("bad_response", "invalid pc_url host")
	}
	match := bithumbIDRE.FindStringSubmatch(parsed.Path)
	if match == nil {
		return "", contractError("bad_response", "missing notice number")
	}
	return match[1], nil
}

// NormalizeBithumbNotice builds the AT row for one Bithumb notice row.
func NormalizeBithumbNotice(row map[string]any, knownTickers map[string]bool, receivedAt time.Time) (Notice, error) {
	title, err := requiredTitle(row, "Bithumb")
	if err != nil {
		return Notice{}, err
	}
	categories, err := categoriesFrom(row["categories"])
	if err != nil {
		return Notice{}, err
	}
	created, createdRaw, err := parseBithumbTime(row["published_at"], "published_at")
	if err != nil {
		return Notice{}, err
	}
	var updated *time.Time
	var updatedRaw *string
	if raw, present := row["modified_at"]; present && raw != nil {
		parsed, rawText, err := parseBithumbTime(raw, "modified_at")
		if err != nil {
			return Notice{}, err
		}
		updated = new(parsed)
		updatedRaw = new(rawText)
	}
	id, err := bithumbNoticeID(row["pc_url"])
	if err != nil {
		return Notice{}, err
	}
	kind := ClassifyNoticeKind(title, categories)
	rawPayload := cloneRow(row)
	rawPayload["notice_kind"] = kind
	hash, err := contentHash(row)
	if err != nil {
		return Notice{}, err
	}
	return Notice{
		Category:           Category,
		Market:             Market,
		Symbol:             ExtractTicker(title, knownTickers),
		Title:              title,
		EventDate:          kstDate(created),
		ReleaseTimeUTC:     created,
		ReleaseTimeLocal:   kstWall(created),
		SourceTimezone:     SourceTZ,
		TimeHint:           TimeHint,
		Status:             Status,
		Source:             BithumbSource,
		SourceEventID:      id,
		SourceURL:          row["pc_url"].(string),
		ProviderCreatedAt:  created,
		ProviderCreatedRaw: createdRaw,
		ProviderUpdatedAt:  updated,
		ProviderUpdatedRaw: updatedRaw,
		FirstReceivedAt:    receivedAt.UTC(),
		FetchedAt:          receivedAt.UTC(),
		RawPayload:         rawPayload,
		ContentHash:        hash,
	}, nil
}
