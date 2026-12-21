package naverresearch

import (
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"math/big"
	"regexp"
	"strings"
	"time"
)

var dateOnly = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}$`)

func MapReport(category string, item Item, detail Detail) (Report, error) {
	if !validCategory(category) || item.NID == "" || detail.NID != item.NID {
		return Report{}, errors.New("detail_nid_mismatch")
	}
	var published *string
	if item.WriteDate != "" {
		if !dateOnly.MatchString(item.WriteDate) {
			return Report{}, errors.New("invalid_write_date")
		}
		if _, err := time.Parse("2006-01-02", item.WriteDate); err != nil {
			return Report{}, errors.New("invalid_write_date")
		}
		published = stringPtr(item.WriteDate)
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
	var analyst *string
	if item.BrokerName != "" {
		analyst = stringPtr(item.BrokerName)
	}
	var publisher *string
	if item.BrokerName != "" {
		publisher = stringPtr(item.BrokerName)
	}
	var pdfURL, pdfName *string
	if detail.AttachURL != "" {
		if !strings.HasPrefix(detail.AttachURL, "https://") {
			return Report{}, errors.New("invalid_pdf_reference")
		}
		pdfURL = stringPtr(detail.AttachURL)
	}
	if detail.AttachName != "" {
		pdfName = stringPtr(detail.AttachName)
	}
	var candidates json.RawMessage
	if item.ItemCode != "" {
		if !regexp.MustCompile(`^[0-9]{6}$`).MatchString(item.ItemCode) {
			return Report{}, errors.New("invalid_item_code")
		}
		candidate := map[string]any{"symbol": item.ItemCode, "market": "kr", "source": Source, "name": nil, "broker_code": nil, "goal_price": price, "goal_price_reason": reason, "opinion": nullable(opinion), "opinion_type": nullable(opinionType)}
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
	var subtitle *string
	if len(note) > 0 {
		subtitle = stringPtr(strings.Join(note, "; "))
	}
	return Report{DedupKey: Source + ":" + category + ":" + item.NID, ReportType: "equity_research", Source: Source, SourceReportID: item.NID, Title: item.Title, Category: category, Analyst: analyst, PublishedAtText: published, PublishedDate: published, SummaryText: content, DetailTitle: stringPointerOrNil(opinion), DetailSubtitle: subtitle, DetailExcerpt: excerpt, PDFURL: pdfURL, PDFFilename: pdfName, SymbolCandidates: candidates, RawTextPolicy: "metadata_only; naver content truncated to summary/excerpt limits", AttributionPublisher: publisher, AttributionCopyrightNotice: "Naver research report; metadata and short excerpt only"}, nil
}

func stripHTML(s string) string {
	return strings.Join(strings.Fields(html.UnescapeString(stripTags(s))), " ")
}
func stripTags(s string) string {
	out := make([]rune, 0, len(s))
	in := false
	for _, r := range s {
		if r == '<' {
			out = append(out, ' ')
			in = true
			continue
		}
		if r == '>' {
			in = false
			continue
		}
		if !in {
			out = append(out, r)
		}
	}
	return string(out)
}
func decimalText(s string) (*string, string, error) {
	if strings.TrimSpace(s) == "" {
		return nil, "not_provided", nil
	}
	if len(s) > 64 {
		return nil, "", errors.New("invalid_goal_price")
	}
	n, ok := new(big.Rat).SetString(s)
	if !ok || n.Sign() <= 0 {
		return nil, "", errors.New("invalid_goal_price")
	} // Preserve decimal spelling exactly while validating its numeric form.
	if strings.ContainsAny(s, "eE/") {
		return nil, "", errors.New("invalid_goal_price")
	}
	return stringPtr(s), "", nil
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

var _ = fmt.Sprintf
