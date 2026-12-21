package krnews

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type fakeClient struct {
	aggregate    []map[string]any
	bySymbol     map[string][]map[string]any
	fail         string
	aggregateErr error
}

func (f fakeClient) Aggregate(context.Context) ([]map[string]any, error) {
	return f.aggregate, f.aggregateErr
}
func (f fakeClient) SymbolNews(_ context.Context, s string) ([]map[string]any, error) {
	if s == f.fail {
		return nil, errors.New("fixture")
	}
	return f.bySymbol[s], nil
}

type fakeTargets []string

func (f fakeTargets) Symbols(context.Context) ([]string, error) { return []string(f), nil }

type fakeStore struct {
	batches  [][]Article
	universe []UniverseSymbol
	fail     bool
}

func (f *fakeStore) Universe(context.Context) ([]UniverseSymbol, error) { return f.universe, nil }

func (f *fakeStore) Upsert(_ context.Context, a []Article) (int, int, error) {
	if f.fail {
		return 0, 0, errors.New("fixture store failure")
	}
	f.batches = append(f.batches, a)
	return len(a), len(a), nil
}

func TestParsePublishTimeKeepsKSTPrecision(t *testing.T) {
	at, p, reason := ParsePublishTime("2026-12-21 09:41")
	if at == nil || p == nil || *p != "minute" || reason != nil || at.Format(time.RFC3339) != "2026-12-21T00:41:00Z" {
		t.Fatalf("got %v %v %v", at, p, reason)
	}
}
func TestParseRejectsUntrustedURLAndRetainsProviderFields(t *testing.T) {
	received := time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC)
	row := map[string]any{"url": "https://n.news.naver.com/mnews/article/001/0001234?sid=1", "title": "기사", "datetime": "202612210941", "press": "언론", "officeId": "001", "articleId": "0001234"}
	a, ok := Parse(row, ItemFeedSource, ptr("005930"), received)
	if !ok || a.ProviderArticleID != "001:0001234" || a.PublishedAt == nil || a.PublishedRaw == nil || *a.PublishedRaw != "202612210941" {
		t.Fatalf("article=%+v ok=%v", a, ok)
	}
	if _, ok := Parse(map[string]any{"url": "https://example.com/a", "title": "x"}, ItemFeedSource, nil, received); ok {
		t.Fatal("accepted external URL")
	}
}

func TestMainnewsUsesATProviderIdentityAndLabels(t *testing.T) {
	a, ok := Parse(map[string]any{"oid": "001", "aid": "0001234", "tit": "  삼성전자 기사  ", "ohnm": "언론", "subcontent": "요약", "dt": "202612210941"}, AggregateFeedSource, nil, time.Now())
	if !ok || a.URL != "https://n.news.naver.com/mnews/article/001/0001234" || a.Title != "삼성전자 기사" || a.ProviderArticleID != "001:0001234" || a.FeedSource != AggregateFeedSource || a.Summary == nil || *a.Summary != "요약" {
		t.Fatalf("article=%+v ok=%v", a, ok)
	}
}

func TestMainnewsUnescapesProviderTitle(t *testing.T) {
	a, ok := Parse(map[string]any{"oid": "001", "aid": "7", "tit": "A &amp; B"}, AggregateFeedSource, nil, time.Now())
	if !ok || a.Title != "A & B" {
		t.Fatalf("article=%+v ok=%v", a, ok)
	}
}

func TestItemArticleIdentityRequiresBothProviderParts(t *testing.T) {
	a, ok := Parse(map[string]any{"url": "https://n.news.naver.com/article/001/3", "title": "기사", "officeId": "001"}, ItemFeedSource, ptr("005930"), time.Now())
	if !ok || a.ProviderArticleID != "" {
		t.Fatalf("article=%+v ok=%v", a, ok)
	}
}

func TestRecordedNaverItemNewsFixture(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("testdata", "naver_item_news.json"))
	if err != nil {
		t.Fatal(err)
	}
	var row map[string]any
	if err := json.Unmarshal(data, &row); err != nil {
		t.Fatal(err)
	}
	a, ok := Parse(row, ItemFeedSource, ptr("005930"), time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC))
	if !ok || a.ProviderArticleID != "001:0001234" || a.PublishedAt == nil || a.PublishedAt.Format(time.RFC3339) != "2026-12-21T00:41:00Z" {
		t.Fatalf("%+v", a)
	}
}

func TestCanonicalNewsIdentityDropsNaverSid(t *testing.T) {
	canonical, variants, err := CanonicalURL("https://n.news.naver.com/mnews/article/001/0001234?sid=101")
	if err != nil {
		t.Fatal(err)
	}
	if canonical != "https://n.news.naver.com/article/001/0001234" || len(variants) != 3 {
		t.Fatalf("canonical=%q variants=%v", canonical, variants)
	}
}

func TestRelevanceHintsFollowATTermRules(t *testing.T) {
	hints := relevanceHints("005930", "삼전전자와 반도체 코스피 기사", nil)
	if len(hints["alias_match"]) != 1 || hints["alias_match"][0] != "삼전" || len(hints["invest_keywords"]) != 1 || hints["invest_keywords"][0] != "반도체" || len(hints["market_terms"]) != 1 || hints["market_terms"][0] != "코스피" {
		t.Fatalf("hints=%v", hints)
	}
	if got := relevanceHints("005930", "Tether 뉴스", nil); got["alias_match"] != nil {
		t.Fatalf("ASCII alias matched substring: %v", got)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestHTTPClientUsesFixedNaverAggregateRequestAndJSON(t *testing.T) {
	var seen *http.Request
	client := &HTTPClient{HTTP: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		seen = r
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(`[]`)), Request: r}, nil
	})}}
	if _, err := client.Aggregate(context.Background()); err != nil {
		t.Fatal(err)
	}
	if seen.URL.Host != "m.stock.naver.com" || seen.URL.Path != "/api/news/list" || seen.URL.Query().Get("category") != "mainnews" || seen.URL.Query().Get("pageSize") != "50" {
		t.Fatalf("request=%v", seen.URL)
	}
}
func TestSourceKeepsAggregateAndContinuesAfterOneSymbolFailure(t *testing.T) {
	store := &fakeStore{}
	src := Source{Client: fakeClient{aggregate: []map[string]any{{"oid": "001", "aid": "1", "tit": "집계"}}, bySymbol: map[string][]map[string]any{"000660": {{"url": "https://n.news.naver.com/article/001/2", "title": "종목"}}}, fail: "005930"}, Targets: fakeTargets{"005930", "000660"}, Store: store, Now: func() time.Time { return time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC) }}
	_, summary, err := src.Poll(context.Background(), json.RawMessage(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	if len(store.batches) != 2 || len(store.batches[0]) != 1 || len(store.batches[1]) != 1 {
		t.Fatalf("batches=%+v", store.batches)
	}
	got := summary.(map[string]any)["symbols"].([]any)
	if len(got) != 2 || got[0].(map[string]any)["error"] != "fetch" {
		t.Fatalf("summary=%+v", summary)
	}
}

func TestSourceReportsFailureWhenEveryFeedAndWriteFails(t *testing.T) {
	store := &fakeStore{fail: true}
	src := Source{Client: fakeClient{aggregateErr: errors.New("provider outage"), fail: "005930"}, Targets: fakeTargets{"005930"}, Store: store}
	_, _, err := src.Poll(context.Background(), json.RawMessage(`{}`))
	if err == nil {
		t.Fatal("all failed source operations recorded success")
	}
}

func TestAggregateNamesUseLongestActiveSymbolMatch(t *testing.T) {
	store := &fakeStore{universe: []UniverseSymbol{{Symbol: "000880", Name: "한화"}, {Symbol: "042660", Name: "한화오션"}}}
	src := Source{Client: fakeClient{aggregate: []map[string]any{{"oid": "001", "aid": "2", "tit": "한화오션 수주"}}}, Targets: fakeTargets{}, Store: store}
	if _, _, err := src.Poll(context.Background(), json.RawMessage(`{}`)); err != nil {
		t.Fatal(err)
	}
	if len(store.batches) != 1 || len(store.batches[0]) != 1 || store.batches[0][0].Symbol == nil || *store.batches[0][0].Symbol != "042660" {
		t.Fatalf("batches=%+v", store.batches)
	}
}

func TestUniverseMatchCarriesRelatedSymbolEvidence(t *testing.T) {
	matches := matchUniverse("한화오션 수주", []UniverseSymbol{{Symbol: "000880", Name: "한화"}, {Symbol: "042660", Name: "한화오션"}})
	if len(matches) != 1 || matches[0].Symbol != "042660" || matches[0].Name != "한화오션" || matches[0].MatchedTerm != "한화오션" {
		t.Fatalf("matches=%+v", matches)
	}
}

func TestCanonicalMatchingRejectsArticleIDPrefixCollision(t *testing.T) {
	wanted, _, err := CanonicalURL("https://n.news.naver.com/article/001/123")
	if err != nil {
		t.Fatal(err)
	}
	if canonicalMatches("https://n.news.naver.com/article/001/1234", wanted) {
		t.Fatal("matched a different article ID")
	}
	if !canonicalMatches("https://n.news.naver.com/mnews/article/001/123?sid=101", wanted) {
		t.Fatal("missed supported canonical variant")
	}
}

func TestCanonicalLookupCandidatesCoverTrackedHostVariants(t *testing.T) {
	prefixes := canonicalLookupPrefixes("https://n.news.naver.com/article/001/123")
	if len(prefixes) != 2 || prefixes[0] != "https://n.news.naver.com/article/001/123" || prefixes[1] != "https://n.news.naver.com/mnews/article/001/123" {
		t.Fatalf("prefixes=%q", prefixes)
	}
	if got, ok := prefixUpperBound(prefixes[0]); !ok || got <= prefixes[0] {
		t.Fatalf("invalid C collation prefix range upper bound: %q", got)
	}
}

func TestUniverseMatchClaimsEveryLongNameOccurrenceDeterministically(t *testing.T) {
	universe := []UniverseSymbol{{Symbol: "042660", Name: "한화오션"}, {Symbol: "000880", Name: "한화"}}
	for i := 0; i < 10; i++ {
		matches := matchUniverse("한화오션 한화오션", universe)
		if len(matches) != 2 || matches[0].Symbol != "000880" || matches[1].Symbol != "042660" {
			t.Fatalf("repeated longer name matches=%+v", matches)
		}
		matches = matchUniverse("한화오션 한화", universe)
		if len(matches) != 2 || matches[0].Symbol != "000880" || matches[1].Symbol != "042660" {
			t.Fatalf("standalone shorter name was lost: %+v", matches)
		}
	}
	tied := []UniverseSymbol{{Symbol: "000880", Name: "한화"}, {Symbol: "000881", Name: " 한화 "}}
	if matches := matchUniverse("한화 실적", tied); len(matches) != 1 || matches[0].Symbol != "000880" {
		t.Fatalf("same-name tie was not deterministic: %+v", matches)
	}
}

func TestStoreTitleClipUsesProviderCharacterLimit(t *testing.T) {
	title := clipRunes(strings.Repeat("가", 501), 500)
	if len([]rune(title)) != 500 {
		t.Fatalf("runes=%d", len([]rune(title)))
	}
}

func TestATRecordedNewsGoldens(t *testing.T) {
	data, err := os.ReadFile("testdata/at_goldens.json")
	if err != nil {
		t.Fatal(err)
	}
	var golden struct {
		Mainnews struct {
			URL, Title string
			Published  struct{ Reason *string }
		} `json:"mainnews"`
		ItemNews struct{ URL, Title string } `json:"item_news"`
	}
	if err := json.Unmarshal(data, &golden); err != nil {
		t.Fatal(err)
	}
	main, ok := Parse(map[string]any{"oid": "001", "aid": "100", "tit": "&quot;삼성전자 실적&quot;", "leadtext": "분기 요약", "officeHname": "연합뉴스"}, AggregateFeedSource, nil, time.Now())
	if !ok || main.URL != golden.Mainnews.URL || main.Title != golden.Mainnews.Title || main.Reason == nil || *main.Reason != *golden.Mainnews.Published.Reason {
		t.Fatalf("mainnews differs from AT golden: %+v", main)
	}
	item, ok := Parse(map[string]any{"url": golden.ItemNews.URL, "title": "삼성전자 &quot;사업&quot;", "time": "20261221100203"}, ItemFeedSource, ptr("005930"), time.Now())
	if !ok || item.URL != golden.ItemNews.URL || item.Title != golden.ItemNews.Title {
		t.Fatalf("item news differs from AT golden: %+v", item)
	}
}

func TestRelevanceInsertUsesGrantedColumnsAndSchemaDefaultStatus(t *testing.T) {
	for _, column := range []string{"article_id", "market", "symbol", "feed_source", "first_seen_at", "hints", "created_at", "updated_at"} {
		if !strings.Contains(relevanceInsertSQL, column) {
			t.Fatalf("missing granted column %q", column)
		}
	}
	if strings.Contains(relevanceInsertSQL, "status") {
		t.Fatal("insert overrides server-default status outside the grant")
	}
}

func TestAggregateRelationInsertPersistsMatchEvidence(t *testing.T) {
	for _, field := range []string{"display_name", "matched_term", "relation_evidence", "relation_type", "raw"} {
		if !strings.Contains(relatedSymbolInsertSQL, field) {
			t.Fatalf("related symbol insert missing %q", field)
		}
	}
	if !strings.Contains(relatedSymbolInsertSQL, "'kr_symbol_universe_name'") || !strings.Contains(relatedSymbolInsertSQL, "'direct'") {
		t.Fatalf("insert=%s", relatedSymbolInsertSQL)
	}
}

func TestRevisionUpdateIsNullSafeAndChangeGuarded(t *testing.T) {
	for _, guard := range []string{precisionUpgradeGuard, precisionUpgradeNoPromotionGuard, fillMissingGuard} {
		if !strings.Contains(guard, "title IS DISTINCT FROM") || !strings.Contains(guard, "published_at_raw IS DISTINCT FROM") || strings.Contains(guard, "provider_article_id") || strings.Contains(guard, "feed_source") {
			t.Fatalf("incomplete revision guard: %s", guard)
		}
	}
	for _, query := range []string{precisionUpgradeGuard, precisionUpgradeNoPromotionGuard, fillMissingGuard} {
		if strings.Contains(query, "article_published_at") || strings.Contains(query, "published_at_reason") {
			t.Fatalf("existing article update changes protected publication fields: %s", query)
		}
	}
}

func TestCanonicalLookupUsesCColationRangesAndNoLike(t *testing.T) {
	query := canonicalRangePredicate(2) + ` ORDER BY id`
	if strings.Contains(strings.ToLower(query), "like") || strings.Contains(strings.ToLower(query), "lower(") || !strings.Contains(query, `COLLATE "C"`) {
		t.Fatalf("lookup query is not index bounded: %s", query)
	}
}
func ptr(s string) *string { return &s }
