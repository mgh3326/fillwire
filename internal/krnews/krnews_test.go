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
	aggregate []map[string]any
	bySymbol  map[string][]map[string]any
	fail      string
}

func (f fakeClient) Aggregate(context.Context) ([]map[string]any, error) { return f.aggregate, nil }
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
}

func (f *fakeStore) Universe(context.Context) ([]UniverseSymbol, error) { return f.universe, nil }

func (f *fakeStore) Upsert(_ context.Context, a []Article) (int, int, error) {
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
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"flashNews":[],"mainNews":[],"rankingNews":[],"newsFocus":[]}`)), Request: r}, nil
	})}}
	if _, err := client.Aggregate(context.Background()); err != nil {
		t.Fatal(err)
	}
	if seen.URL.Host != "stock.naver.com" || seen.URL.Path != "/api/domestic/news/aggregate/home" || seen.URL.Query().Get("mainNewsSize") != "100" {
		t.Fatalf("request=%v", seen.URL)
	}
}
func TestSourceKeepsAggregateAndContinuesAfterOneSymbolFailure(t *testing.T) {
	store := &fakeStore{}
	src := Source{Client: fakeClient{aggregate: []map[string]any{{"url": "https://n.news.naver.com/a", "title": "집계"}}, bySymbol: map[string][]map[string]any{"000660": {{"url": "https://n.news.naver.com/b", "title": "종목"}}}, fail: "005930"}, Targets: fakeTargets{"005930", "000660"}, Store: store, Now: func() time.Time { return time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC) }}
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

func TestAggregateNamesUseLongestActiveSymbolMatch(t *testing.T) {
	store := &fakeStore{universe: []UniverseSymbol{{Symbol: "000880", Name: "한화"}, {Symbol: "042660", Name: "한화오션"}}}
	src := Source{Client: fakeClient{aggregate: []map[string]any{{"url": "https://n.news.naver.com/a", "title": "한화오션 수주"}}}, Targets: fakeTargets{}, Store: store}
	if _, _, err := src.Poll(context.Background(), json.RawMessage(`{}`)); err != nil {
		t.Fatal(err)
	}
	if len(store.batches) != 1 || len(store.batches[0]) != 1 || store.batches[0][0].Symbol == nil || *store.batches[0][0].Symbol != "042660" {
		t.Fatalf("batches=%+v", store.batches)
	}
}
func ptr(s string) *string { return &s }
