package krnews

import (
	"strings"
	"testing"
)

func TestCompareRequiresNaverMainAndItemEvidence(t *testing.T) {
	if feedsComplete(map[string]bool{"mainnews": true}) || feedsComplete(map[string]bool{"item_news": true}) {
		t.Fatal("one feed incorrectly certified full coverage")
	}
	if !feedsComplete(map[string]bool{"mainnews": true, "item_news": true}) {
		t.Fatal("both Naver feeds should certify coverage")
	}
}

func TestCompareDetectsReceiptPresenceAndNullableFeedSource(t *testing.T) {
	ref := NewsSnapshot{URL: "https://n.news.naver.com/article/001/1", FeedSource: strPtr("http_naver_stock_aggregate"), Received: true}
	candidate := NewsSnapshot{URL: "https://n.news.naver.com/article/001/1", FeedSource: strPtr("http_naver_mstock_mainnews"), Received: false}
	fields := snapshotDifferences(ref, candidate)
	if len(fields) != 1 || fields[0] != "first_received_at" {
		t.Fatalf("fields=%v", fields)
	}
	ref.FeedSource, candidate.FeedSource = nil, strPtr("http_naver_mstock_mainnews")
	if got := snapshotDifferences(ref, candidate); len(got) != 2 || got[0] != "feed_source" || got[1] != "first_received_at" {
		t.Fatalf("nullable feed fields=%v", got)
	}
}

func TestCompareDatabaseIdentityUsesStableValues(t *testing.T) {
	if !sameDatabaseIdentity("app|16384|2026-12-21 01:00:00+00", "app|16384|2026-12-21 01:00:00+00") {
		t.Fatal("same database connection paths were not recognized")
	}
	if sameDatabaseIdentity("", "") || sameDatabaseIdentity("a", "b") {
		t.Fatal("different or missing identities were treated as the same database")
	}
}

func TestCompareSQLScopesCoverageToKRNaverFeeds(t *testing.T) {
	for _, fragment := range []string{"a.market='kr'", "http_naver_mstock_mainnews", "r.feed_source='naver_item_news'", "r.first_seen_at", "rs.created_at"} {
		if !strings.Contains(eligibleKeysSQL, fragment) {
			t.Fatalf("eligible query missing %q", fragment)
		}
	}
	if strings.Contains(eligibleKeysSQL, "US news") {
		t.Fatal("unexpected cross-market scope")
	}
}

func TestCompareCoverageUsesFeedSpecificUTCWindowEvidence(t *testing.T) {
	parts := strings.Split(eligibleKeysSQL, " UNION ")
	if len(parts) != 2 {
		t.Fatalf("expected separate mainnews and item-news branches: %s", eligibleKeysSQL)
	}
	mainnews, itemNews := parts[0], parts[1]
	if strings.Contains(mainnews, "revised_at") || strings.Contains(itemNews, "revised_at") {
		t.Fatal("a content revision can incorrectly certify either feed")
	}
	if !strings.Contains(mainnews, "a.first_received_at >= $1") || !strings.Contains(mainnews, "rs.created_at >= ($1 AT TIME ZONE 'UTC')") {
		t.Fatalf("mainnews evidence is missing or has session-dependent timezone handling: %s", mainnews)
	}
	if !strings.Contains(itemNews, "r.first_seen_at >= ($1 AT TIME ZONE 'UTC')") || strings.Contains(itemNews, "a.first_received_at") {
		t.Fatalf("item-news evidence is not feed-specific UTC evidence: %s", itemNews)
	}
}

func TestCompareCanonicalizesOnlyNNewsAndReportsDuplicates(t *testing.T) {
	main := "https://n.news.naver.com/article/001/123"
	mobile := "https://n.news.naver.com/mnews/article/001/123?sid=101"
	if comparisonIdentity(main) != comparisonIdentity(mobile) {
		t.Fatalf("canonical Naver variants did not pair: %q != %q", comparisonIdentity(main), comparisonIdentity(mobile))
	}
	for _, pair := range [][2]string{
		{"https://stock.naver.com/news/item/100?from=feed", "https://stock.naver.com/news/item/100"},
		{"https://news.naver.com/article/001/123?sid=101", "https://news.naver.com/article/001/123"},
	} {
		if comparisonIdentity(pair[0]) == comparisonIdentity(pair[1]) {
			t.Fatalf("comparison widened canonical matching to deferred host variant: %q", pair[0])
		}
	}
	if comparisonIdentity("https://n.news.naver.com/article/001/1234") == comparisonIdentity(main) {
		t.Fatal("different Naver article IDs were grouped")
	}

	rows := map[string]NewsSnapshot{
		main:   {URL: main, Title: "first"},
		mobile: {URL: mobile, Title: "duplicate"},
	}
	grouped, duplicates := groupSnapshots(rows, "reference")
	identity := comparisonIdentity(main)
	if len(grouped) != 1 || len(duplicates) != 1 || duplicates[0].Identity != identity || duplicates[0].Side != "reference" || len(duplicates[0].URLs) != 2 {
		t.Fatalf("grouped=%v duplicates=%+v", grouped, duplicates)
	}
}

func TestSnapshotURLPredicateLoadsCanonicalNNewsVariants(t *testing.T) {
	predicate, args := snapshotURLPredicate([]string{"https://n.news.naver.com/article/001/123"})
	if strings.Contains(predicate, "OR OR") || strings.Count(predicate, " OR ") != 2 || len(args) != 5 {
		t.Fatalf("predicate=%q args=%v", predicate, args)
	}
	if !strings.Contains(predicate, `COLLATE "C" >= $2`) || !strings.Contains(predicate, `COLLATE "C" >= $4`) {
		t.Fatalf("canonical variants are not bounded range candidates: %q", predicate)
	}
}

func TestCompareIdentityQueryDoesNotFormatConnectionPointers(t *testing.T) {
	if !strings.Contains(databaseIdentitySQL, "extract(epoch FROM pg_postmaster_start_time())") || !strings.Contains(databaseIdentitySQL, "pg_database") || strings.Contains(databaseIdentitySQL, "inet_server_addr") || strings.Contains(databaseIdentitySQL, "pg_postmaster_start_time()::text") {
		t.Fatalf("unstable identity query: %s", databaseIdentitySQL)
	}
}

func TestCompareChecksRelatedSymbolEvidence(t *testing.T) {
	ref := NewsSnapshot{URL: "https://n.news.naver.com/article/001/1", RelatedSymbols: []RelatedSnapshot{{Symbol: "005930", MatchedTerm: "삼성전자"}}}
	candidate := NewsSnapshot{URL: "https://n.news.naver.com/article/001/1"}
	fields := snapshotDifferences(ref, candidate)
	if len(fields) != 1 || fields[0] != "news_article_related_symbols" {
		t.Fatalf("fields=%v", fields)
	}
}

func strPtr(value string) *string { return &value }
