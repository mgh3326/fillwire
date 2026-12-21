// Package krnews collects the AT-compatible Naver Korean news feeds.
package krnews

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"io"
	"mime"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/eventscheduler"
	"github.com/mgh3326/fillwire/internal/krcandles"
	"github.com/mgh3326/fillwire/internal/naverbudget"
)

const (
	AggregateURL        = "https://m.stock.naver.com/api/news/list"
	SymbolNewsURL       = "https://m.stock.naver.com/api/news/stock"
	AggregateFeedSource = "http_naver_mstock_mainnews"
	ItemFeedSource      = "naver_item_news"
	TargetTokenHeader   = krcandles.DefaultTargetsTokenHeader
)

var canonicalPath = regexp.MustCompile(`^/(?:mnews/)?article/([0-9]+)/([0-9]+)/?$`)

// Article is a normalized news_articles row and optional symbol link.
type Article struct {
	URL, Title                      string
	Source, Summary                 *string
	PublishedAt                     *time.Time
	PublishedRaw, Precision, Reason *string
	ProviderArticleID, FeedSource   string
	Symbol                          *string
	RelatedName, MatchedTerm        string
	ReceivedAt                      time.Time
}

// Client fetches Naver aggregate and per-symbol items.
type Client interface {
	Aggregate(context.Context) ([]map[string]any, error)
	SymbolNews(context.Context, string) ([]map[string]any, error)
}

// Store applies symbol_news_store-compatible article and relevance semantics.
type Store interface {
	Universe(context.Context) ([]UniverseSymbol, error)
	Upsert(context.Context, []Article) (int, int, error)
}

type UniverseSymbol struct{ Symbol, Name string }

// TargetSource supplies AT's selected KR target set.
type TargetSource interface {
	Symbols(context.Context) ([]string, error)
}

type Source struct {
	Client  Client
	Store   Store
	Targets TargetSource
	Now     func() time.Time
}

func (s *Source) Poll(ctx context.Context, _ json.RawMessage) (json.RawMessage, any, error) {
	if s.Client == nil || s.Store == nil || s.Targets == nil {
		return nil, nil, errors.New("kr_news: dependency unavailable")
	}
	now := time.Now
	if s.Now != nil {
		now = s.Now
	}
	report := map[string]any{"aggregate": map[string]any{}, "symbols": []any{}}
	items, err := s.Client.Aggregate(ctx)
	cycleFailed := err != nil
	aggregateReceived := now().UTC()
	aggregate := make([]Article, 0, len(items))
	if err == nil {
		universe, universeErr := s.Store.Universe(ctx)
		if universeErr != nil {
			err = universeErr
			cycleFailed = true
		}
		for _, item := range items {
			if a, ok := Parse(item, AggregateFeedSource, nil, aggregateReceived); ok && err == nil {
				text := a.Title
				if a.Summary != nil {
					text += "\n" + *a.Summary
				}
				matches := matchUniverse(text, universe)
				if len(matches) == 0 {
					aggregate = append(aggregate, a)
					continue
				}
				for _, match := range matches {
					copy := a
					copy.Symbol = &match.Symbol
					copy.RelatedName, copy.MatchedTerm = match.Name, match.MatchedTerm
					aggregate = append(aggregate, copy)
				}
			}
		}
	}
	newArticles, newLinks := 0, 0
	if err == nil {
		newArticles, newLinks, err = s.Store.Upsert(ctx, aggregate)
		if err != nil {
			cycleFailed = true
		}
	}
	aggregateReport := map[string]any{"fetched": len(items), "valid": len(aggregate), "new": newArticles, "links": newLinks}
	if err != nil {
		aggregateReport["error"] = "source"
	}
	report["aggregate"] = aggregateReport
	symbols, err := s.Targets.Symbols(ctx)
	if err != nil {
		return nil, report, err
	}
	if len(symbols) > 30 {
		symbols = symbols[:30]
	}
	results := make([]any, 0, len(symbols))
	for _, symbol := range symbols {
		rows, fetchErr := s.Client.SymbolNews(ctx, symbol)
		if fetchErr != nil {
			cycleFailed = true
			results = append(results, map[string]any{"symbol": symbol, "error": "fetch"})
			continue
		}
		code := symbol
		received := now().UTC()
		batch := make([]Article, 0, len(rows))
		for _, row := range rows {
			if a, ok := Parse(row, ItemFeedSource, &code, received); ok {
				batch = append(batch, a)
			}
		}
		added, links, writeErr := s.Store.Upsert(ctx, batch)
		if writeErr != nil {
			cycleFailed = true
			results = append(results, map[string]any{"symbol": symbol, "error": "store"})
			continue
		}
		results = append(results, map[string]any{"symbol": symbol, "fetched": len(rows), "valid": len(batch), "new": added, "links": links})
	}
	report["symbols"] = results
	if cycleFailed {
		return nil, report, errors.New("kr_news: one or more provider and store operations failed")
	}
	return json.RawMessage(`{}`), report, nil
}

func text(row map[string]any, keys ...string) string {
	for _, k := range keys {
		if s, ok := row[k].(string); ok && strings.TrimSpace(s) != "" {
			return strings.TrimSpace(s)
		}
	}
	return ""
}

// Parse maps the recorded provider row to the shared news row contract.
func Parse(row map[string]any, feed string, symbol *string, received time.Time) (Article, bool) {
	u := ""
	title := ""
	if feed == AggregateFeedSource {
		title = text(row, "tit")
		title = html.UnescapeString(title)
		officeID, articleID := idText(row["oid"]), idText(row["aid"])
		if officeID == "" || articleID == "" || title == "" {
			return Article{}, false
		}
		u = "https://n.news.naver.com/mnews/article/" + officeID + "/" + articleID
	} else {
		u = text(row, "mobileNewsUrl", "url")
		title = text(row, "title", "titleFull")
		title = html.UnescapeString(title)
	}
	if u == "" || title == "" || len([]rune(u)) > 2048 {
		return Article{}, false
	}
	parsed, err := url.Parse(u)
	if err != nil || parsed.Host == "" || parsed.Scheme != "https" || !(parsed.Host == "n.news.naver.com" || parsed.Host == "news.naver.com" || parsed.Host == "stock.naver.com" || parsed.Host == "m.stock.naver.com") {
		return Article{}, false
	}
	var pubRaw string
	var hasPubRaw bool
	if feed == AggregateFeedSource {
		pubRaw, hasPubRaw = firstRawString(row, "dt")
	} else {
		pubRaw, hasPubRaw = firstRawString(row, "datetime_raw", "datetime")
	}
	a := Article{URL: u, Title: title, FeedSource: feed, Symbol: symbol, ReceivedAt: received.UTC()}
	sourceKeys := []string{"officeName", "source"}
	if feed == AggregateFeedSource {
		sourceKeys = []string{"ohnm"}
	}
	if source := text(row, sourceKeys...); source != "" {
		a.Source = &source
	}
	if feed == AggregateFeedSource {
		if summary := text(row, "subcontent"); summary != "" {
			a.Summary = &summary
		}
	}
	if id := text(row, "provider_article_id"); feed == ItemFeedSource && id != "" {
		a.ProviderArticleID = id
	} else if feed == ItemFeedSource {
		if officeID, articleID := firstID(row, "officeId"), firstID(row, "articleId"); officeID != "" && articleID != "" {
			a.ProviderArticleID = officeID + ":" + articleID
		}
	} else {
		officeID, articleID := idText(row["oid"]), idText(row["aid"])
		if officeID != "" && articleID != "" {
			a.ProviderArticleID = officeID + ":" + articleID
		}
	}
	if hasPubRaw {
		a.PublishedRaw = &pubRaw
		at, precision, reason := ParsePublishTime(pubRaw)
		a.PublishedAt, a.Precision, a.Reason = at, precision, reason
		if feed == ItemFeedSource && (at == nil || precision == nil) {
			return Article{}, false
		}
	} else {
		reason := "missing_or_non_string"
		a.Reason = &reason
		if feed == ItemFeedSource {
			return Article{}, false
		}
	}
	return a, true
}

func firstRawString(row map[string]any, keys ...string) (string, bool) {
	for _, key := range keys {
		value, ok := row[key].(string)
		if ok && value != "" {
			return value, true
		}
	}
	return "", false
}

func firstID(row map[string]any, keys ...string) string {
	for _, key := range keys {
		if value := idText(row[key]); value != "" {
			return value
		}
	}
	return ""
}

func idText(value any) string {
	switch v := value.(type) {
	case string:
		return strings.TrimSpace(v)
	case json.Number:
		return v.String()
	case float64:
		return strconv.FormatInt(int64(v), 10)
	case int:
		return strconv.Itoa(v)
	case int64:
		return strconv.FormatInt(v, 10)
	default:
		return ""
	}
}

// CanonicalURL matches AT's Naver identity, ignoring sid/tracking query fields.
func CanonicalURL(raw string) (string, []string, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Hostname() == "" || (u.Scheme != "https" && u.Scheme != "http") {
		return "", nil, errors.New("kr_news: invalid article URL")
	}
	host, path := strings.ToLower(u.Hostname()), u.EscapedPath()
	if host == "n.news.naver.com" {
		if match := canonicalPath.FindStringSubmatch(path); len(match) == 3 {
			canonical := "https://n.news.naver.com/article/" + match[1] + "/" + match[2]
			return canonical, []string{raw, canonical, "https://n.news.naver.com/mnews/article/" + match[1] + "/" + match[2]}, nil
		}
	}
	q := u.Query()
	for key := range q {
		low := strings.ToLower(key)
		if low == "sid" || low == "from" || low == "trackingcode" || strings.HasPrefix(low, "utm_") {
			q.Del(key)
		}
	}
	u.Scheme = strings.ToLower(u.Scheme)
	u.RawQuery = q.Encode()
	u.Fragment = ""
	canonical := u.String()
	return canonical, []string{raw, canonical}, nil
}

// ParsePublishTime keeps Naver's original value and assigns zone-less times to KST.
func ParsePublishTime(raw string) (*time.Time, *string, *string) {
	if raw == "" {
		reason := "empty"
		return nil, nil, &reason
	}
	text := strings.TrimSpace(raw)
	var parsed time.Time
	var precision string
	formats := []struct{ layout, precision string }{{"20060102150405", "second"}, {"200601021504", "minute"}, {"20060102", "date"}, {"2006-01-02 15:04:05", "second"}, {"2006-01-02 15:04", "minute"}, {"2006-01-02T15:04:05", "second"}, {"2006-01-02T15:04", "minute"}, {"2006-01-02", "date"}, {time.RFC3339Nano, "second"}}
	for _, f := range formats {
		var err error
		if strings.Contains(f.layout, "Z07") {
			parsed, err = time.Parse(f.layout, text)
		} else {
			parsed, err = time.ParseInLocation(f.layout, text, time.FixedZone("Asia/Seoul", 9*60*60))
		}
		if err == nil {
			precision = f.precision
			p := parsed.UTC()
			return &p, &precision, nil
		}
	}
	reason := "unparseable"
	return nil, nil, &reason
}

// HTTPClient uses only fixed Naver hosts and refuses redirects.
type HTTPClient struct {
	HTTP *http.Client
	Gate *naverbudget.Gate
}

func (c *HTTPClient) get(ctx context.Context, endpoint string, q url.Values) (any, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "https" || (u.Host != "stock.naver.com" && u.Host != "m.stock.naver.com") {
		return nil, errors.New("kr_news: endpoint refused")
	}
	u.RawQuery = q.Encode()
	client := c.HTTP
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	clone := *client
	clone.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, errors.New("kr_news: request refused")
	}
	req.Header.Set("Accept", "application/json")
	gate := c.Gate
	if gate == nil {
		gate = naverbudget.Default()
	}
	release, err := gate.Acquire(ctx)
	if err != nil {
		return nil, errors.New("kr_news: rate wait canceled")
	}
	defer release()
	resp, err := clone.Do(req)
	if err != nil {
		return nil, errors.New("kr_news: request failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("kr_news: HTTP %d", resp.StatusCode)
	}
	mediaType, _, mediaErr := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if mediaErr != nil || mediaType != "application/json" {
		return nil, errors.New("kr_news: non-JSON response")
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, (1<<20)+1))
	if err != nil || len(data) > 1<<20 {
		return nil, errors.New("kr_news: response too large")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var payload any
	if err := decoder.Decode(&payload); err != nil {
		return nil, errors.New("kr_news: invalid JSON")
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return nil, errors.New("kr_news: invalid JSON")
	}
	return payload, nil
}
func rowsFrom(v any) []map[string]any {
	a, ok := v.([]any)
	if !ok {
		return nil
	}
	out := make([]map[string]any, 0, len(a))
	for _, x := range a {
		if row, ok := x.(map[string]any); ok {
			out = append(out, row)
		}
	}
	return out
}
func (c *HTTPClient) Aggregate(ctx context.Context) ([]map[string]any, error) {
	q := url.Values{"category": {"mainnews"}, "page": {"1"}, "pageSize": {"50"}}
	v, err := c.get(ctx, AggregateURL, q)
	if err != nil {
		return nil, err
	}
	rows, ok := v.([]any)
	if !ok {
		return nil, errors.New("kr_news: aggregate response shape")
	}
	out := []map[string]any{}
	seen := map[string]bool{}
	for _, raw := range rows {
		row, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		id := idText(row["oid"]) + ":" + idText(row["aid"])
		if id != ":" && !seen[id] {
			seen[id] = true
			out = append(out, row)
		}
	}
	return out, nil
}
func (c *HTTPClient) SymbolNews(ctx context.Context, symbol string) ([]map[string]any, error) {
	if len(symbol) != 6 {
		return nil, errors.New("kr_news: invalid symbol")
	}
	q := url.Values{"page": {"1"}, "pageSize": {"20"}}
	v, err := c.get(ctx, SymbolNewsURL+"/"+symbol, q)
	if err != nil {
		return nil, err
	}
	groups, ok := v.([]any)
	if !ok {
		if _, single := v.(map[string]any); single {
			groups = []any{v}
		} else {
			return nil, errors.New("kr_news: symbol response shape")
		}
	}
	out := []map[string]any{}
	for _, rawGroup := range groups {
		group, ok := rawGroup.(map[string]any)
		if !ok {
			return nil, errors.New("kr_news: symbol response group")
		}
		rows, ok := group["items"].([]any)
		if !ok {
			return nil, errors.New("kr_news: symbol response items")
		}
		for _, raw := range rows {
			if row, ok := raw.(map[string]any); ok {
				officeID, articleID := firstID(row, "officeId"), firstID(row, "articleId")
				if officeID != "" && articleID != "" {
					row["provider_article_id"] = officeID + ":" + articleID
				}
				out = append(out, row)
			}
		}
	}
	return out, nil
}

// TargetAPI fetches the selected target list with AT's ingest token.
type TargetAPI struct {
	Client             *http.Client
	URL, Header, Token string
}

func (t TargetAPI) Symbols(ctx context.Context) ([]string, error) {
	set, err := krcandles.FetchTargets(ctx, t.Client, t.URL, t.Header, t.Token)
	if err != nil {
		return nil, err
	}
	if len(set.Symbols) > 30 {
		set.Symbols = set.Symbols[:30]
	}
	return set.Symbols, nil
}

var _ eventscheduler.Source = (*Source)(nil)
