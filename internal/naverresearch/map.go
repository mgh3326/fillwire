package naverresearch

import (
	"encoding/json"
	"errors"
	"html"
	"math/big"
	"regexp"
	"strings"
	"time"
)

var dateOnly = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}$`)
var plainDecimal = regexp.MustCompile(`^[0-9]+(?:\.[0-9]+)?$`)
var symbolCode = regexp.MustCompile(`^[0-9A-Z]{6}$`)
var htmlTag = regexp.MustCompile(`<[^>]*>`)

func MapReport(category string, item Item, detail Detail) (Report, error) {
	if !validCategory(category) || item.NID == "" || detail.NID != item.NID {
		return Report{}, errors.New("detail_nid_mismatch")
	}
	item.Title = cleanText(item.Title)
	item.Content = cleanText(item.Content)
	item.BrokerName = cleanText(item.BrokerName)
	item.BrokerCode = cleanText(item.BrokerCode)
	item.ItemName = cleanText(item.ItemName)
	item.ItemCode = cleanText(item.ItemCode)
	item.WriteDate = cleanText(item.WriteDate)
	item.GoalPrice = cleanText(item.GoalPrice)
	item.OpinionText = cleanText(item.OpinionText)
	item.OpinionType = cleanText(item.OpinionType)
	detail.AttachURL = cleanText(detail.AttachURL)
	detail.AttachName = cleanText(detail.AttachName)
	detail.GoalPrice = cleanText(detail.GoalPrice)
	detail.OpinionText = cleanText(detail.OpinionText)
	detail.OpinionType = cleanText(detail.OpinionType)
	var publishedText, publishedDate *string
	if item.WriteDate != "" {
		publishedText = stringPtr(item.WriteDate)
		if dateOnly.MatchString(item.WriteDate) {
			if parsed, err := time.Parse("2006-01-02", item.WriteDate); err == nil && parsed.Year() > 0 {
				publishedDate = stringPtr(item.WriteDate)
			}
		}
	}
	target := detail.GoalPrice
	if target == "" {
		target = item.GoalPrice
	}
	price, reason, err := decimalText(target)
	if err != nil {
		return Report{}, err
	}
	content := stripHTML(item.Content)
	if len([]rune(content)) > 1000 {
		content = string([]rune(content)[:1000])
	}
	excerpt := content
	if len([]rune(excerpt)) > 500 {
		excerpt = string([]rune(excerpt)[:500])
	}
	opinion := detail.OpinionText
	if opinion == "" {
		opinion = item.OpinionText
	}
	opinionType := detail.OpinionType
	if opinionType == "" {
		opinionType = item.OpinionType
	}
	var pdfURL *string
	if detail.AttachURL != "" {
		if strings.HasPrefix(detail.AttachURL, "https://") {
			pdfURL = stringPtr(detail.AttachURL)
		} else {
			// Keep malformed optional references in detail subtitle below.
		}
	}
	var candidates json.RawMessage
	if symbolCode.MatchString(item.ItemCode) {
		candidate := map[string]any{"symbol": item.ItemCode, "market": "kr", "source": Source, "name": nil, "broker_code": nil, "goal_price": price, "goal_price_reason": nullable(reason), "opinion": nullable(opinion), "opinion_type": nullable(opinionType)}
		if item.ItemName != "" {
			candidate["name"] = item.ItemName
		}
		if item.BrokerCode != "" {
			candidate["broker_code"] = item.BrokerCode
		}
		candidates, _ = json.Marshal([]any{candidate})
	}
	note := make([]string, 0, 5)
	if opinion != "" {
		note = append(note, "opinion="+opinion)
	}
	if opinionType != "" {
		note = append(note, "opinion_type="+opinionType)
	}
	if price != nil {
		note = append(note, "goal_price="+*price)
	} else {
		note = append(note, "goal_price_reason="+reason)
	}
	if item.ItemCode == "" && item.ItemName != "" {
		note = append(note, "item_name="+item.ItemName)
	}
	if item.ItemCode != "" && !symbolCode.MatchString(item.ItemCode) {
		note = append(note, "item_code="+bounded(item.ItemCode, 64))
	}
	if detail.AttachURL != "" && pdfURL == nil {
		note = append(note, "attach_url="+bounded(detail.AttachURL, 64))
	}
	if target != "" && price == nil {
		note = append(note, "goal_price_raw="+bounded(target, 64))
	}
	var subtitle *string
	if len(note) > 0 {
		subtitle = stringPtr(strings.Join(note, "; "))
	}
	return Report{DedupKey: Source + ":" + category + ":" + item.NID, ReportType: "equity_research", Source: Source, SourceReportID: item.NID, Title: item.Title, Category: category, Analyst: stringPointerOrNil(item.BrokerName), PublishedAtText: publishedText, PublishedDate: publishedDate, SummaryText: content, DetailTitle: stringPointerOrNil(opinion), DetailSubtitle: subtitle, DetailExcerpt: excerpt, PDFURL: pdfURL, PDFFilename: stringPointerOrNil(detail.AttachName), SymbolCandidates: candidates, RawTextPolicy: "metadata_only; naver content truncated to summary/excerpt limits", AttributionPublisher: stringPointerOrNil(item.BrokerName), AttributionCopyrightNotice: "Naver research report; metadata and short excerpt only"}, nil
}

func stripHTML(s string) string {
	return strings.Join(strings.Fields(cleanText(html.UnescapeString(htmlTag.ReplaceAllString(s, " ")))), " ")
}
func stripTags(s string) string {
	return htmlTag.ReplaceAllString(s, " ")
}
func decimalText(s string) (*string, string, error) {
	if strings.TrimSpace(s) == "" {
		return nil, "not_provided", nil
	}
	if len(s) > 64 || !plainDecimal.MatchString(s) {
		return nil, "unparsed", nil
	}
	n, ok := new(big.Rat).SetString(s)
	if !ok || n.Sign() <= 0 {
		return nil, "unparsed", nil
	}
	return stringPtr(s), "", nil
}
func cleanText(s string) string { return strings.ReplaceAll(s, "\x00", "") }
func bounded(s string, n int) string {
	runes := []rune(s)
	if len(runes) > n {
		return string(runes[:n])
	}
	return s
}
func nullable(s string) any {
	if s == "" {
		return nil
	}
	return s
}
func stringPointerOrNil(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}
func stringPtr(s string) *string { return &s }
