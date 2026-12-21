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
