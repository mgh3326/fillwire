package krnews

import (
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"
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
	at := time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC)
	later := at.Add(time.Minute)
	ref := NewsSnapshot{URL: "https://n.news.naver.com/article/001/1", FeedSource: strPtr("http_naver_stock_aggregate"), Received: &at}
	candidate := NewsSnapshot{URL: "https://n.news.naver.com/article/001/1", FeedSource: strPtr("http_naver_mstock_mainnews"), Received: nil}
	fields := snapshotDifferences(ref, candidate)
	if len(fields) != 1 || fields[0] != "first_received_at" {
		t.Fatalf("fields=%v", fields)
	}
	ref.FeedSource, candidate.FeedSource = nil, strPtr("http_naver_mstock_mainnews")
	candidate.Received = &later
	if got := snapshotDifferences(ref, candidate); !reflect.DeepEqual(got, []string{"feed_source"}) {
		t.Fatalf("nullable feed fields=%v", got)
	}
}

func TestCompareLinkStatusRules(t *testing.T) {
	for _, tt := range []struct {
		name       string
		reference  string
		candidate  string
		wantDiff   bool
		wantJudged int
	}{
		{name: "equal", reference: "confirmed", candidate: "confirmed"},
		{name: "confirmed judged only in reference", reference: "confirmed", candidate: "pending", wantJudged: 1},
		{name: "excluded judged only in reference", reference: "excluded", candidate: "pending", wantJudged: 1},
		{name: "candidate confirmed", reference: "pending", candidate: "confirmed", wantDiff: true},
		{name: "confirmed versus excluded", reference: "confirmed", candidate: "excluded", wantDiff: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			x := NewsSnapshot{URL: "https://n.news.naver.com/article/001/1", Links: []LinkSnapshot{{Symbol: "005930", FeedSource: "naver_item_news", Status: tt.reference}}}
			y := NewsSnapshot{URL: x.URL, Links: []LinkSnapshot{{Symbol: "005930", FeedSource: "naver_item_news", Status: tt.candidate}}}
			report := CompareReport{}
			fields := recordPairedSnapshotComparison(&report, x, y)
			if got := len(fields) > 0; got != tt.wantDiff || report.LinksJudgedOnlyInReference != tt.wantJudged {
				t.Fatalf("fields=%v judged=%d", fields, report.LinksJudgedOnlyInReference)
			}
		})
	}
}

func TestCompareReceiptLagUsesNearestRankAndPreservesMissingDifference(t *testing.T) {
	base := time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC)
	deltas := []int{5, 1, 4, 2, 3}
	report := CompareReport{}
	for i, delta := range deltas {
		x := NewsSnapshot{URL: "https://n.news.naver.com/article/001/" + string(rune('1'+i)), Received: timePtr(base), Links: []LinkSnapshot{{Symbol: "005930", FeedSource: "naver_item_news", FirstSeen: timePtr(base)}}}
		y := NewsSnapshot{URL: x.URL, Received: timePtr(base.Add(time.Duration(delta) * time.Second)), Links: []LinkSnapshot{{Symbol: "005930", FeedSource: "naver_item_news", FirstSeen: timePtr(base.Add(time.Duration(delta*2) * time.Second))}}}
		addSnapshotLags(&report, x, y)
		if fields := snapshotDifferences(x, y); len(fields) != 0 {
			t.Fatalf("receipt times caused parity difference: %v", fields)
		}
	}
	if !reflect.DeepEqual(report.FirstReceivedAtLag.samples, []float64{5, 1, 4, 2, 3}) || report.FirstReceivedAtLag.Count != 0 {
		t.Fatalf("lag samples finalized during collection: %+v", report.FirstReceivedAtLag)
	}
	finalizeReceiptLags(&report)
	wantReceived := &ReceiptLag{Count: 5, MinSeconds: 1, P50Seconds: 3, P95Seconds: 5, MaxSeconds: 5}
	wantSeen := &ReceiptLag{Count: 5, MinSeconds: 2, P50Seconds: 6, P95Seconds: 10, MaxSeconds: 10}
	if !sameReceiptLag(report.FirstReceivedAtLag, wantReceived) || !sameReceiptLag(report.FirstSeenAtLag, wantSeen) {
		t.Fatalf("received lag=%+v seen lag=%+v", report.FirstReceivedAtLag, report.FirstSeenAtLag)
	}

	x := NewsSnapshot{URL: "https://n.news.naver.com/article/001/1", Received: timePtr(base)}
	y := NewsSnapshot{URL: x.URL}
	fields := snapshotDifferences(x, y)
	if !reflect.DeepEqual(fields, []string{"first_received_at"}) {
		t.Fatalf("missing receipt difference=%v", fields)
	}
	x.Received, y.Received = nil, nil
	x.Links = []LinkSnapshot{{Symbol: "005930", FeedSource: "naver_item_news", FirstSeen: timePtr(base)}}
	y.Links = []LinkSnapshot{{Symbol: "005930", FeedSource: "naver_item_news"}}
	fields = snapshotDifferences(x, y)
	if !reflect.DeepEqual(fields, []string{"symbol_news_relevance"}) {
		t.Fatalf("missing link receipt difference=%v", fields)
	}
}

func TestCompareFiltersLoadedRowsToSelectedURLsAndIdentities(t *testing.T) {
	selected := "https://n.news.naver.com/article/001/123"
	variant := "https://n.news.naver.com/mnews/article/001/123?sid=101"
	longer := "https://n.news.naver.com/article/001/1234"
	rows := map[string]NewsSnapshot{
		selected: {URL: selected}, variant: {URL: variant}, longer: {URL: longer},
	}
	retainSelectedSnapshots(rows, []string{selected})
	if len(rows) != 2 || rows[selected].URL == "" || rows[variant].URL == "" {
		t.Fatalf("retained rows=%v", rows)
	}
}

func TestCompareSharedIdentityErrorsAreSourceNeutral(t *testing.T) {
	cause := errors.New("connection failed database=kr_news")
	wrapped := compareIdentityError(cause)
	if wrapped.Error() != "compare: database identity failed" || !errors.Is(wrapped, cause) {
		t.Fatalf("public error=%q cause preserved=%v", wrapped, errors.Is(wrapped, cause))
	}
	for _, err := range []error{ErrSameDatabase, wrapped} {
		if strings.Contains(err.Error(), "kr_news") || !strings.HasPrefix(err.Error(), "compare:") {
			t.Fatalf("error is not source-neutral: %v", err)
		}
	}
}

func TestEnsureDistinctDatabaseIdentityReturnsSameDatabaseSentinel(t *testing.T) {
	err := ensureDistinctDatabaseIdentity("app|16384|server", "app|16384|server")
	if !errors.Is(err, ErrSameDatabase) {
		t.Fatalf("same-database identity was lost: %v", err)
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
	fields := recordPairedSnapshotComparison(&CompareReport{}, ref, candidate)
	if len(fields) != 1 || fields[0] != "news_article_related_symbols" {
		t.Fatalf("fields=%v", fields)
	}
}

func strPtr(value string) *string { return &value }

func timePtr(value time.Time) *time.Time { return &value }

func sameReceiptLag(a, b *ReceiptLag) bool {
	return a != nil && b != nil && a.Count == b.Count && a.MinSeconds == b.MinSeconds && a.P50Seconds == b.P50Seconds && a.P95Seconds == b.P95Seconds && a.MaxSeconds == b.MaxSeconds
}
