package krnews

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/naverdisclosures"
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
	batches      [][]Article
	universe     []UniverseSymbol
	fail         bool
	failNonEmpty bool
}

func (f *fakeStore) Universe(context.Context) ([]UniverseSymbol, error) { return f.universe, nil }

func (f *fakeStore) Upsert(_ context.Context, a []Article) (int, int, error) {
	if f.fail || f.failNonEmpty && len(a) > 0 {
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
	a, ok := Parse(map[string]any{"url": "https://n.news.naver.com/article/001/3", "title": "기사", "datetime": "202612210941", "officeId": "001"}, ItemFeedSource, ptr("005930"), time.Now())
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
	src := Source{Client: fakeClient{aggregate: []map[string]any{{"oid": "001", "aid": "1", "tit": "집계"}}, bySymbol: map[string][]map[string]any{"000660": {{"url": "https://n.news.naver.com/article/001/2", "title": "종목", "datetime": "202612210941"}}}, fail: "005930"}, Targets: fakeTargets{"005930", "000660"}, Store: store, Now: func() time.Time { return time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC) }}
	_, summary, err := src.Poll(context.Background(), json.RawMessage(`{}`))
	if err == nil {
		t.Fatal("partial provider failure was reported as a successful cycle")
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

func TestSourceReportsAggregateFailureWhenAnEmptySymbolBatchSucceeds(t *testing.T) {
	store := &fakeStore{failNonEmpty: true}
	src := Source{
		Client:  fakeClient{aggregate: []map[string]any{{"oid": "001", "aid": "1", "tit": "집계"}}},
		Targets: fakeTargets{"005930"},
		Store:   store,
	}
	_, summary, err := src.Poll(context.Background(), json.RawMessage(`{}`))
	if err == nil {
		t.Fatal("an empty symbol batch concealed the aggregate store failure")
	}
	results := summary.(map[string]any)["symbols"].([]any)
	if len(results) != 1 || results[0].(map[string]any)["error"] != nil {
		t.Fatalf("symbol batch should have succeeded: %+v", summary)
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
	var sections map[string]json.RawMessage
	if err := json.Unmarshal(data, &sections); err != nil {
		t.Fatal(err)
	}
	wantSections := []string{"disclosure", "existing_article_update", "hints", "item_news", "mainnews", "matcher", "publish_times"}
	gotSections := make([]string, 0, len(sections))
	for name := range sections {
		gotSections = append(gotSections, name)
	}
	sort.Strings(gotSections)
	if !reflect.DeepEqual(gotSections, wantSections) {
		t.Fatalf("golden sections=%v, want every AT golden %v", gotSections, wantSections)
	}
	type publishedGolden struct {
		Precision *string    `json:"precision"`
		Raw       *string    `json:"raw"`
		Reason    *string    `json:"reason"`
		Value     *time.Time `json:"value"`
	}
	type mainGolden struct {
		URL               string            `json:"url"`
		DedupeURL         string            `json:"dedupe_url"`
		Title             string            `json:"title"`
		Source            *string           `json:"source"`
		Summary           *string           `json:"summary"`
		ProviderArticleID string            `json:"provider_article_id"`
		ProviderRawIDs    map[string]string `json:"provider_raw_ids"`
		Published         publishedGolden   `json:"published"`
	}
	type itemGolden struct {
		URL       string          `json:"url"`
		DedupeURL string          `json:"dedupe_url"`
		Title     string          `json:"title"`
		Source    *string         `json:"source"`
		Published publishedGolden `json:"published"`
	}
	var mainWant mainGolden
	if err := json.Unmarshal(sections["mainnews"], &mainWant); err != nil {
		t.Fatal(err)
	}
	mainRow := map[string]any{
		"oid": "001", "aid": "100", "tit": "&quot;삼성전자 실적&quot;",
		"ohnm": "연합뉴스", "subcontent": "분기 요약", "dt": nil,
		// These keys are deliberately present to prove mainnews ignores the
		// broader fallback fields accepted by the previous parser.
		"officeHname": "다른 언론", "leadtext": "다른 요약", "time": "202612211002",
	}
	main, ok := Parse(mainRow, AggregateFeedSource, nil, time.Now())
	canonical, _, canonicalErr := CanonicalURL(main.URL)
	if !ok || canonicalErr != nil || canonical != mainWant.DedupeURL || main.Title != mainWant.Title || !sameNullableString(main.Source, mainWant.Source) || !sameNullableString(main.Summary, mainWant.Summary) || main.ProviderArticleID != mainWant.ProviderArticleID || !reflect.DeepEqual(map[string]string{"oid": "001", "aid": "100"}, mainWant.ProviderRawIDs) || !sameNullableString(main.PublishedRaw, mainWant.Published.Raw) || !sameNullableString(main.Precision, mainWant.Published.Precision) || !sameNullableString(main.Reason, mainWant.Published.Reason) || !sameTime(main.PublishedAt, mainWant.Published.Value) {
		t.Fatalf("mainnews differs from AT golden: got=%+v want=%+v", main, mainWant)
	}
	if main.URL != mainWant.URL {
		t.Fatalf("mainnews URL=%q, want %q", main.URL, mainWant.URL)
	}

	var itemWant itemGolden
	if err := json.Unmarshal(sections["item_news"], &itemWant); err != nil {
		t.Fatal(err)
	}
	itemSource := ""
	if itemWant.Source != nil {
		itemSource = *itemWant.Source
	}
	item, ok := Parse(map[string]any{
		"url": itemWant.URL, "title": "삼성전자 &quot;사업&quot;", "source": itemSource,
		"datetime_raw": "20261221100203", "summary": "ignored by AT",
	}, ItemFeedSource, ptr("005930"), time.Now())
	itemCanonical, _, itemCanonicalErr := CanonicalURL(item.URL)
	if !ok || itemCanonicalErr != nil || itemCanonical != itemWant.DedupeURL || item.Title != itemWant.Title || !sameNullableString(item.Source, itemWant.Source) || !sameNullableString(item.PublishedRaw, itemWant.Published.Raw) || !sameNullableString(item.Precision, itemWant.Published.Precision) || !sameNullableString(item.Reason, itemWant.Published.Reason) || !sameTime(item.PublishedAt, itemWant.Published.Value) || item.Summary != nil {
		t.Fatalf("item news differs from AT golden: got=%+v want=%+v", item, itemWant)
	}
	if invalid, accepted := Parse(map[string]any{"url": itemWant.URL, "title": "제목", "datetime": "invalid"}, ItemFeedSource, ptr("005930"), time.Now()); accepted {
		t.Fatalf("item-news parser retained invalid datetime: %+v", invalid)
	}

	var publishTimes map[string]publishedGolden
	if err := json.Unmarshal(sections["publish_times"], &publishTimes); err != nil {
		t.Fatal(err)
	}
	for label, raw := range map[string]string{"empty": "", "minute": "202612211002", "unparseable": "soon"} {
		at, precision, reason := ParsePublishTime(raw)
		want := publishTimes[label]
		if !sameTime(at, want.Value) || !sameNullableString(precision, want.Precision) || !sameNullableString(reason, want.Reason) {
			t.Errorf("publish time %s got (%v,%v,%v), want %+v", label, at, precision, reason, want)
		}
		if want.Raw != nil && *want.Raw != raw {
			t.Errorf("golden raw %s=%q, test input %q", label, *want.Raw, raw)
		}
	}
	missing, ok := Parse(map[string]any{"oid": "001", "aid": "100", "tit": "제목"}, AggregateFeedSource, nil, time.Now())
	if !ok || missing.PublishedRaw != nil || !sameNullableString(missing.Reason, publishTimes["missing"].Reason) {
		t.Fatalf("missing publish time differs from AT golden: %+v", missing)
	}

	var matcherWant []struct {
		Symbol        string `json:"symbol"`
		CanonicalName string `json:"canonical_name"`
		MatchedTerm   string `json:"matched_term"`
	}
	if err := json.Unmarshal(sections["matcher"], &matcherWant); err != nil {
		t.Fatal(err)
	}
	matcherGot := matchUniverse("한화오션 한화오션", []UniverseSymbol{{Symbol: "042660", Name: "한화오션"}, {Symbol: "000880", Name: "한화"}})
	if len(matcherGot) != len(matcherWant) {
		t.Fatalf("matcher got=%+v want=%+v", matcherGot, matcherWant)
	}
	for i, got := range matcherGot {
		want := matcherWant[i]
		if got.Symbol != want.Symbol || got.Name != want.CanonicalName || got.MatchedTerm != want.MatchedTerm {
			t.Fatalf("matcher got=%+v want=%+v", matcherGot, matcherWant)
		}
	}

	var hintsWant map[string][]string
	if err := json.Unmarshal(sections["hints"], &hintsWant); err != nil {
		t.Fatal(err)
	}
	if hintsGot := relevanceHints("005930", "삼성전자 반도체 실적", ptr("한화오션")); !reflect.DeepEqual(hintsGot, hintsWant) {
		t.Fatalf("hints got=%v want=%v", hintsGot, hintsWant)
	}

	var updateWant struct {
		ChangedColumns []string `json:"changed_columns"`
	}
	if err := json.Unmarshal(sections["existing_article_update"], &updateWant); err != nil {
		t.Fatal(err)
	}
	oldPublished := time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)
	newPublished := time.Date(2026, 12, 21, 1, 2, 3, 0, time.UTC)
	stored := storedArticle{
		URL: "https://n.news.naver.com/mnews/article/001/100", Title: "기존 제목",
		Source: ptr("기존 언론"), PublishedAtRaw: ptr("2026-12-20"), PublishedAt: &oldPublished,
		PublishedPrecision: ptr("date"), FeedSource: ptr(ItemFeedSource),
	}
	incoming := articleFromObservation(Article{
		URL: stored.URL, Title: "개선된 제목", Source: ptr("새 언론"), Summary: ptr("요약"),
		PublishedRaw: ptr("2026-12-21T10:02:03+09:00"), PublishedAt: &newPublished,
		Precision: ptr("second"), ProviderArticleID: "001:100", FeedSource: AggregateFeedSource,
	})
	update := relateArticle(stored, incoming, relationMerge)
	changedColumns := make([]string, 0, len(update.changes)+1)
	for _, change := range update.changes {
		changedColumns = append(changedColumns, change.column)
	}
	if update.revisionChanged {
		changedColumns = append(changedColumns, "revised_at")
	}
	sort.Strings(changedColumns)
	if !reflect.DeepEqual(changedColumns, updateWant.ChangedColumns) {
		t.Fatalf("existing article update columns got=%v want=%v", changedColumns, updateWant.ChangedColumns)
	}
	gotValues := map[string]any{}
	for _, change := range update.changes {
		gotValues[change.column] = change.value
	}
	if gotValues["title"] != incoming.Title || *gotValues["source"].(*string) != *incoming.Source || *gotValues["summary"].(*string) != *incoming.Summary || *gotValues["published_at_raw"].(*string) != *incoming.PublishedAtRaw || !sameTime(gotValues["published_at"].(*time.Time), incoming.PublishedAt) || *gotValues["published_precision"].(*string) != *incoming.PublishedPrecision || *gotValues["provider_article_id"].(*string) != *incoming.ProviderArticleID || *gotValues["feed_source"].(*string) != *incoming.FeedSource {
		t.Fatalf("existing article update values=%+v incoming=%+v", gotValues, incoming)
	}

	var disclosureWant struct {
		Stats struct {
			Inserted int `json:"inserted"`
			Observed int `json:"observed"`
			Pages    int `json:"pages"`
		} `json:"stats"`
		Event struct {
			Symbol             string         `json:"symbol"`
			SourceEventID      string         `json:"source_event_id"`
			Title              string         `json:"title"`
			EventDate          string         `json:"event_date"`
			ProviderCreatedRaw string         `json:"provider_created_raw"`
			ProviderCreatedAt  time.Time      `json:"provider_created_at"`
			RawPayloadJSON     map[string]any `json:"raw_payload_json"`
		} `json:"event"`
	}
	if err := json.Unmarshal(sections["disclosure"], &disclosureWant); err != nil {
		t.Fatal(err)
	}
	disclosure, err := naverdisclosures.Parse(disclosureWant.Event.Symbol, disclosureWant.Event.RawPayloadJSON)
	if err != nil || disclosure.ID != disclosureWant.Event.SourceEventID || disclosure.Title != disclosureWant.Event.Title || disclosure.EventDate() != disclosureWant.Event.EventDate || disclosure.RawTime != disclosureWant.Event.ProviderCreatedRaw || !disclosure.ProviderAt.Equal(disclosureWant.Event.ProviderCreatedAt) {
		t.Fatalf("disclosure got=%+v err=%v want=%+v", disclosure, err, disclosureWant.Event)
	}
	if disclosureWant.Stats.Inserted != 1 || disclosureWant.Stats.Observed != 1 || disclosureWant.Stats.Pages != 2 {
		t.Fatalf("disclosure stats golden changed: %+v", disclosureWant.Stats)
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

func TestZoneLessNewsTimesAreWrittenInUTC(t *testing.T) {
	for _, query := range []string{articleInsertSQL, relevanceInsertSQL, relatedSymbolInsertSQL} {
		if !strings.Contains(query, "now() AT TIME ZONE 'UTC'") {
			t.Fatalf("zone-less insert timestamp is session-local: %s", query)
		}
	}
	query, _ := articleUpdateSQL(1, articleRelation{matches: true, changes: []articleChange{{column: "title", value: "x"}}, revisionChanged: true})
	if !strings.Contains(query, "revised_at=now()") || !strings.Contains(query, "updated_at=now() AT TIME ZONE 'UTC'") {
		t.Fatalf("timestamps do not distinguish zoned revisions from zone-less updates: %s", query)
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

func TestArticleRelationOwnsLookupMergeAndCompare(t *testing.T) {
	minute := time.Date(2026, 12, 21, 1, 2, 0, 0, time.UTC)
	second := minute.Add(3 * time.Second)
	stored := storedArticle{
		ID: 7, URL: "https://n.news.naver.com/article/001/123", Title: "제목",
		Source: ptr("연합뉴스"), PublishedAt: &minute, PublishedAtRaw: ptr("202612211002"),
		PublishedPrecision: ptr("minute"), FeedSource: ptr(ItemFeedSource),
	}

	lookup := relateArticle(stored, storedArticle{URL: "https://n.news.naver.com/mnews/article/001/123?sid=101"}, relationLookup)
	if !lookup.matches {
		t.Fatal("lookup did not recognize a canonical URL variant")
	}
	if collision := relateArticle(stored, storedArticle{URL: "https://n.news.naver.com/article/001/1234"}, relationLookup); collision.matches {
		t.Fatal("lookup matched a different article ID")
	}

	repoll := articleFromObservation(Article{
		URL: "https://n.news.naver.com/mnews/article/001/123?sid=101", Title: "제목",
		Source: ptr("연합뉴스"), PublishedAt: &minute, PublishedRaw: ptr("202612211002"),
		Precision: ptr("minute"), FeedSource: ItemFeedSource,
	})
	relation := relateArticle(stored, repoll, relationMerge)
	if !relation.matches || len(relation.changes) != 0 || relation.revisionChanged {
		t.Fatalf("identical repoll relation=%+v", relation)
	}

	repoll.Title = "고친 제목"
	repoll.ProviderArticleID = ptr("001:123")
	relation = relateArticle(stored, repoll, relationMerge)
	if !relation.matches || !relation.revisionChanged || len(relation.changes) != 2 || relation.changes[0].column != "title" || relation.changes[1].column != "provider_article_id" {
		t.Fatalf("content and provider changes relation=%+v", relation)
	}
	if relation.changes[0].value != "고친 제목" || relation.changes[1].value.(*string) == nil || *relation.changes[1].value.(*string) != "001:123" {
		t.Fatalf("content and provider values=%+v", relation.changes)
	}
	query, args := articleUpdateSQL(stored.ID, relation)
	if query == "" || len(args) != 3 || !strings.Contains(query, "title=$2") || !strings.Contains(query, "provider_article_id=$3") || !strings.Contains(query, "revised_at=now()") {
		t.Fatalf("query=%q args=%v", query, args)
	}

	compare := relateArticle(stored, storedArticle{
		URL: "https://n.news.naver.com/article/001/123", Title: "고친 제목",
		Source: ptr("연합뉴스"), PublishedAt: &minute, PublishedAtRaw: ptr("202612211002"),
		PublishedPrecision: ptr("minute"), FeedSource: ptr(ItemFeedSource),
	}, relationCompare)
	if !compare.matches || len(compare.differences) != 1 || compare.differences[0] != "title" {
		t.Fatalf("comparison relation=%+v", compare)
	}

	promotedAt := second
	promoted := articleFromObservation(Article{
		URL: stored.URL, Title: stored.Title, Source: stored.Source,
		PublishedAt: &promotedAt, PublishedRaw: ptr("20261221100203"), Precision: ptr("second"),
		FeedSource: AggregateFeedSource,
	})
	promotion := relateArticle(stored, promoted, relationMerge)
	if !promotion.matches || !promotion.revisionChanged || len(promotion.changes) != 4 {
		t.Fatalf("precision promotion relation=%+v", promotion)
	}
	if promotion.changes[3].column != "feed_source" || !promotion.revisionChanged {
		t.Fatalf("precision promotion changes=%+v", promotion.changes)
	}
	secondStored := stored
	secondStored.PublishedAt = &second
	secondStored.PublishedAtRaw = ptr("20261221100203")
	secondStored.PublishedPrecision = ptr("second")
	lowerPrecision := articleFromObservation(Article{
		URL: stored.URL, Title: stored.Title, PublishedAt: &minute,
		PublishedRaw: ptr("202612211002"), Precision: ptr("minute"), FeedSource: ItemFeedSource,
	})
	lowerRelation := relateArticle(secondStored, lowerPrecision, relationMerge)
	if !lowerRelation.matches || len(lowerRelation.changes) != 0 || lowerRelation.revisionChanged {
		t.Fatalf("lower precision observation overwrote a better timestamp: %+v", lowerRelation)
	}
	equalPrecisionMissingFields := stored
	equalPrecisionMissingFields.PublishedAt = nil
	equalPrecisionMissingFields.PublishedAtRaw = nil
	equalIncoming := repoll
	equalIncoming.Title = stored.Title
	equalIncoming.ProviderArticleID = nil
	equalRelation := relateArticle(equalPrecisionMissingFields, equalIncoming, relationMerge)
	if !equalRelation.matches || !equalRelation.revisionChanged || len(equalRelation.changes) != 2 || equalRelation.changes[0].column != "published_at_raw" || equalRelation.changes[1].column != "published_at" {
		t.Fatalf("equal precision did not fill missing publication values: %+v", equalRelation)
	}

	providerOnly := articleFromObservation(Article{URL: stored.URL, Title: stored.Title, ProviderArticleID: "001:123", FeedSource: ItemFeedSource})
	metadata := relateArticle(stored, providerOnly, relationMerge)
	if !metadata.matches || metadata.revisionChanged || len(metadata.changes) != 1 || metadata.changes[0].column != "provider_article_id" {
		t.Fatalf("provider-only change relation=%+v", metadata)
	}
}

func TestCanonicalLookupUsesCColationRangesAndNoLike(t *testing.T) {
	query := canonicalRangePredicate(2) + ` ORDER BY id`
	if strings.Contains(strings.ToLower(query), "like") || strings.Contains(strings.ToLower(query), "lower(") || !strings.Contains(query, `COLLATE "C"`) {
		t.Fatalf("lookup query is not index bounded: %s", query)
	}
}
func ptr(s string) *string { return &s }
