package krdisclosure

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

type DailyClient struct {
	list       *listClient
	receipts   *receiptReader
	registry   Registry
	registryAt time.Time
}

func NewDailyClient(key string, spend func() error) *DailyClient {
	reader := newReceiptReader()
	reader.countOccurrences = true
	return &DailyClient{list: newListClient(key, spend), receipts: reader}
}

func (c *DailyClient) List(ctx context.Context, day time.Time) ([]map[string]any, error) {
	var result []map[string]any
	seen := make(map[string]bool)
	for page := 1; page <= listMaxPages; page++ {
		rows, total, err := c.list.request(ctx, dayParams(day, page))
		if err != nil {
			return nil, err
		}
		if total > listMaxPages || page > 1 && total == 0 || page < total && len(rows) == 0 {
			return nil, failure(codeBadResponse, "incomplete OpenDART filing list")
		}
		for _, row := range rows {
			if row == nil {
				return nil, failure(codeBadResponse, "invalid OpenDART filing row")
			}
			receipt := field(row, "rcept_no")
			if receipt != "" && seen[receipt] {
				continue
			}
			seen[receipt] = true
			result = append(result, row)
		}
		if page >= total {
			return result, nil
		}
	}
	return nil, failure(codeBadResponse, "OpenDART page limit")
}

// Times joins the public receipt list's HH:MM times to the official rows. It
// returns every time found and counts the official receipts the public list
// does not show: required when the row has a stock_code and its receipt number
// is dated the collected day, other otherwise. An error means the public list
// could not be read. Untimed and ambiguous receipts count as present.
func (c *DailyClient) Times(ctx context.Context, day time.Time, official []map[string]any) (times map[string]string, required, other int, err error) {
	times = map[string]string{}
	if len(official) == 0 {
		return times, 0, 0, nil
	}
	receipts, err := c.receipts.readNewest(ctx, day, func(string) bool { return false })
	if err != nil {
		return nil, 0, 0, err
	}
	present := map[string]bool{}
	for _, receipt := range receiptTimes(receipts) {
		present[receipt.No] = true
		if receipt.Time != "" {
			times[receipt.No] = receipt.Time
		}
	}
	collected := day.Format("20060102")
	for _, row := range official {
		receipt := field(row, "rcept_no")
		if receipt == "" || present[receipt] {
			continue
		}
		if field(row, "stock_code") != "" && len(receipt) >= 8 && receipt[:8] == collected {
			required++
		} else {
			other++
		}
	}
	return times, required, other, nil
}

type Corp struct {
	Code   string `xml:"corp_code"`
	Name   string `xml:"corp_name"`
	Symbol string `xml:"stock_code"`
}

type Registry map[string][]Corp

func (c *DailyClient) Registry(ctx context.Context) (Registry, error) {
	if c.registry != nil && c.list.now().Sub(c.registryAt) < 7*24*time.Hour {
		return c.registry, nil
	}
	body, err := c.request(ctx, "corpCode.xml", nil)
	if err != nil || body == nil {
		return nil, err
	}
	data, err := zipEntry(body, "CORPCODE.xml", 64<<20)
	if err != nil || data == nil {
		return nil, failure(codeBadResponse, "invalid corpCode archive")
	}
	var root struct {
		Corps []Corp `xml:"list"`
	}
	if xml.Unmarshal(data, &root) != nil || len(root.Corps) == 0 {
		return nil, failure(codeBadResponse, "invalid corpCode registry")
	}
	registry := Registry{}
	for _, corp := range root.Corps {
		name := corpNameKey(corp.Name)
		corp.Code = strings.TrimSpace(corp.Code)
		corp.Symbol = strings.TrimSpace(corp.Symbol)
		registry[name] = append(registry[name], corp)
	}
	c.registry, c.registryAt = registry, c.list.now()
	return registry, nil
}

func corpNameKey(name string) string {
	switch name {
	case "nan", "<NA>", "NaT":
		return ""
	}
	return strings.Join(strings.Fields(name), " ")
}

func NormalizeDaily(row map[string]any, day time.Time, hhmm string, received time.Time, registry Registry) (Event, error) {
	timed, _ := joinReceiptTime(row, day, hhmm)
	event, err := normalize(timed, received)
	if err != nil || field(row, "stock_code", "corp_cls_stock_code") != "" {
		return event, err
	}
	name, code := corpNameKey(event.CompanyName), field(row, "corp_code")
	if registry == nil || name == "" {
		return event, nil
	}
	matched := false
	listed := map[string]string{}
	for i, entry := range registry[name] {
		if code != "" && entry.Code != code {
			continue
		}
		matched = true
		if krShortCode.MatchString(entry.Symbol) {
			identity := entry.Code
			if identity == "" {
				identity = "row:" + strconv.Itoa(i)
			}
			listed[identity] = entry.Symbol
		}
	}
	switch {
	case !matched:
		event.RawPayload["symbol_resolution_reason"] = "no_registry_match"
	case len(listed) == 0:
		event.RawPayload["symbol_resolution_reason"] = "unlisted"
	case len(listed) > 1:
		event.RawPayload["symbol_resolution_reason"] = "ambiguous_corp_name"
	default:
		for _, symbol := range listed {
			event.Symbol = &symbol
		}
		delete(event.RawPayload, "symbol_resolution_reason")
		event.GroupKey = groupKey(code, event.Symbol, event.CompanyName, field(row, "report_nm"))
	}
	return event, nil
}

var capitalTitleNoise = regexp.MustCompile(`\[[^\]]*\]`)

var capitalEndpoints = map[string]string{
	"유상증자결정": "piicDecsn", "무상증자결정": "fricDecsn", "감자결정": "crDecsn",
	"전환사채권발행결정": "cvbdIsDecsn", "신주인수권부사채권발행결정": "bdwtIsDecsn", "교환사채권발행결정": "exbdIsDecsn",
	"자기주식취득결정": "tsstkAqDecsn", "자기주식처분결정": "tsstkDpDecsn",
	"주식등의대량보유상황보고서": "majorstock", "임원ㆍ주요주주특정증권등소유상황보고서": "elestock", "임원주요주주특정증권등소유상황보고서": "elestock",
	"현금ㆍ현물배당결정": "document", "현금배당결정": "document", "배당기준일결정": "document", "현금ㆍ현물배당을위한주주명부폐쇄": "document",
}

func CapitalEndpoint(title string) string {
	clean := strings.NewReplacer("·", "ㆍ", "･", "ㆍ").Replace(removeSpace(capitalTitleNoise.ReplaceAllString(title, "")))
	clean = strings.TrimPrefix(clean, "주요사항보고서(")
	if strings.Contains(clean, "자회사의주요경영사항") || strings.Contains(clean, "종속회사의주요경영사항") {
		return ""
	}
	for prefix, endpoint := range capitalEndpoints {
		if strings.HasPrefix(clean, prefix) {
			return endpoint
		}
	}
	return ""
}

func (c *DailyClient) request(ctx context.Context, endpoint string, params url.Values) ([]byte, error) {
	if params == nil {
		params = url.Values{}
	}
	params.Set("crtfc_key", c.list.key)
	for attempt := 0; attempt < 3; attempt++ {
		if wait := listPause - c.list.now().Sub(c.list.last); !c.list.last.IsZero() && wait > 0 {
			if err := c.list.sleep(ctx, wait); err != nil {
				return nil, err
			}
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimSuffix(c.list.base, "list.json")+endpoint+"?"+params.Encode(), nil)
		if err != nil {
			return nil, failure(codeBadResponse, "OpenDART request construction failed")
		}
		req.Header.Set("User-Agent", "auto-trader-opendart/1.0")
		req.Header.Set("Accept", "application/json, application/zip, */*")
		if err := c.list.spend(); err != nil {
			return nil, err
		}
		resp, err := c.list.http.Do(req)
		c.list.last = c.list.now()
		if err != nil {
			return nil, failure(transportCode(err), "OpenDART request failed")
		}
		limit := int64(maxPageBytes)
		if endpoint == "corpCode.xml" {
			limit = 32 << 20
		}
		body, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return nil, failure(httpCode(resp.StatusCode), "OpenDART HTTP failure")
		}
		if err != nil {
			return nil, failure(transportCode(err), "OpenDART read failed")
		}
		if int64(len(body)) > limit {
			return nil, failure(codeBadResponse, "OpenDART response too large")
		}
		var envelope struct {
			Status string `json:"status" xml:"status"`
		}
		if strings.HasSuffix(endpoint, ".xml") {
			if bytes.HasPrefix(body, []byte("PK\x03\x04")) {
				return body, nil
			}
			err = xml.Unmarshal(body, &envelope)
		} else {
			err = json.Unmarshal(body, &envelope)
		}
		if err != nil {
			return nil, failure(codeBadResponse, "invalid OpenDART envelope")
		}
		switch envelope.Status {
		case "000":
			return body, nil
		case "013", "014":
			return nil, nil
		case "020":
			if attempt < 2 {
				if err := c.list.sleep(ctx, time.Duration(1<<attempt)*time.Second); err != nil {
					return nil, err
				}
				continue
			}
		}
		return nil, &Failure{Code: statusCode(envelope.Status), Message: "OpenDART provider refusal", Credential: credentialStatus(envelope.Status)}
	}
	return nil, failure(codeQuota, "OpenDART quota")
}

func credentialStatus(status string) bool {
	return status == "010" || status == "011" || status == "012" || status == "901"
}

func zipEntry(body []byte, name string, limit int64) ([]byte, error) {
	z, err := zip.NewReader(bytes.NewReader(body), int64(len(body)))
	if err != nil {
		return nil, err
	}
	for _, file := range z.File {
		if file.Name != name {
			continue
		}
		if file.UncompressedSize64 > uint64(limit) {
			return nil, failure(codeBadResponse, "OpenDART archive entry too large")
		}
		r, err := file.Open()
		if err != nil {
			return nil, err
		}
		defer r.Close()
		out, err := io.ReadAll(io.LimitReader(r, limit+1))
		if int64(len(out)) > limit {
			return nil, failure(codeBadResponse, "OpenDART archive entry too large")
		}
		return out, err
	}
	return nil, nil
}

// NewBudgetedDailyClient shares the daily keyed request allowance with the
// minute collector when both use the same budget file.
func NewBudgetedDailyClient(key, path string, limit int) *DailyClient {
	budget := newFileBudget(path, key, limit)
	return NewDailyClient(key, func() error {
		if _, err := budget.reserve(); err != nil {
			return failure(codeQuota, "OpenDART request budget unavailable")
		}
		return nil
	})
}

func DailyIdentityLock(receipt string) int64 { return identityLock(receipt) }
