package krnews

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/url"
	"reflect"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

type CompareWindow struct{ From, To time.Time }

var ErrSameDatabase = errors.New("compare: comparison databases are identical")

type NewsSnapshot struct {
	URL                string            `json:"url"`
	Title              string            `json:"title"`
	Source             *string           `json:"source"`
	Summary            *string           `json:"summary"`
	Market             string            `json:"market"`
	ArticlePublishedAt *time.Time        `json:"article_published_at"`
	PublishedAtRaw     *string           `json:"published_at_raw"`
	PublishedAt        *time.Time        `json:"published_at"`
	Precision          *string           `json:"published_precision"`
	Reason             *string           `json:"published_at_reason"`
	ProviderArticleID  *string           `json:"provider_article_id"`
	FeedSource         *string           `json:"feed_source"`
	Received           *time.Time        `json:"first_received_at"`
	Links              []LinkSnapshot    `json:"links"`
	RelatedSymbols     []RelatedSnapshot `json:"related_symbols"`
}
type LinkSnapshot struct {
	Symbol     string              `json:"symbol"`
	FeedSource string              `json:"feed_source"`
	Status     string              `json:"status"`
	FirstSeen  *time.Time          `json:"first_seen_at"`
	Hints      map[string][]string `json:"hints"`
}
type ReceiptLag struct {
	Count      int       `json:"count"`
	MinSeconds float64   `json:"min_seconds"`
	P50Seconds float64   `json:"p50_seconds"`
	P95Seconds float64   `json:"p95_seconds"`
	MaxSeconds float64   `json:"max_seconds"`
	samples    []float64 `json:"-"`
}
type RelatedSnapshot struct {
	Symbol       string          `json:"symbol"`
	DisplayName  string          `json:"display_name"`
	Source       string          `json:"source"`
	MatchedTerm  string          `json:"matched_term"`
	RelationType string          `json:"relation_type"`
	Score        *float64        `json:"score"`
	Rank         *int32          `json:"rank"`
	Raw          json.RawMessage `json:"raw"`
	Evidence     json.RawMessage `json:"relation_evidence"`
}
type RowDifference struct {
	URL    string   `json:"url"`
	Fields []string `json:"fields"`
}
type CanonicalDuplicate struct {
	Identity string   `json:"identity"`
	Side     string   `json:"side"`
	URLs     []string `json:"urls"`
}
type CompareReport struct {
	Window                     CompareWindow        `json:"window"`
	ReferenceRows              int                  `json:"reference_rows"`
	CandidateRows              int                  `json:"candidate_rows"`
	ReferenceObserved          int                  `json:"reference_observed_in_window"`
	CandidateObserved          int                  `json:"candidate_observed_in_window"`
	PythonOnly                 []string             `json:"python_only"`
	GoOnly                     []string             `json:"go_only"`
	Differences                []RowDifference      `json:"differences"`
	CanonicalDuplicates        []CanonicalDuplicate `json:"canonical_duplicates"`
	CoverageComplete           bool                 `json:"coverage_complete"`
	Inconclusive               bool                 `json:"inconclusive"`
	Parity                     bool                 `json:"parity"`
	ReferenceFeeds             []string             `json:"reference_feeds"`
	CandidateFeeds             []string             `json:"candidate_feeds"`
	LinksJudgedOnlyInReference int                  `json:"links_judged_only_in_reference"`
	FirstReceivedAtLag         *ReceiptLag          `json:"first_received_at_lag,omitempty"`
	FirstSeenAtLag             *ReceiptLag          `json:"first_seen_at_lag,omitempty"`
}

// CompareDBs selects keys observed during [from,to), then compares their rows
// and symbol links from separate repeatable-read snapshots.
func CompareDBs(ctx context.Context, reference, candidate *pgxpool.Pool, window CompareWindow) (CompareReport, error) {
	if !window.To.After(window.From) {
		return CompareReport{}, errors.New("kr_news: invalid compare window")
	}
	refTx, err := reference.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return CompareReport{}, errors.New("kr_news: compare reference snapshot failed")
	}
	defer refTx.Rollback(ctx)
	candidateTx, err := candidate.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return CompareReport{}, errors.New("kr_news: compare candidate snapshot failed")
	}
	defer candidateTx.Rollback(ctx)
	refIdentity, err := databaseIdentity(ctx, refTx)
	if err != nil {
		return CompareReport{}, err
	}
	candidateIdentity, err := databaseIdentity(ctx, candidateTx)
	if err != nil {
		return CompareReport{}, err
	}
	if err := ensureDistinctDatabaseIdentity(refIdentity, candidateIdentity); err != nil {
		return CompareReport{}, err
	}
	refKeys, refFeeds, err := eligibleKeys(ctx, refTx, window)
	if err != nil {
		return CompareReport{}, err
	}
	candidateKeys, candidateFeeds, err := eligibleKeys(ctx, candidateTx, window)
	if err != nil {
		return CompareReport{}, err
	}
	unionSet := map[string]bool{}
	for key := range refKeys {
		unionSet[key] = true
	}
	for key := range candidateKeys {
		unionSet[key] = true
	}
	union := make([]string, 0, len(unionSet))
	for key := range unionSet {
		union = append(union, key)
	}
	sort.Strings(union)
	a, err := loadSnapshot(ctx, refTx, union)
	if err != nil {
		return CompareReport{}, err
	}
	b, err := loadSnapshot(ctx, candidateTx, union)
	if err != nil {
		return CompareReport{}, err
	}
	if err := refTx.Commit(ctx); err != nil {
		return CompareReport{}, errors.New("kr_news: compare reference snapshot failed")
	}
	if err := candidateTx.Commit(ctx); err != nil {
		return CompareReport{}, errors.New("kr_news: compare candidate snapshot failed")
	}
	aByIdentity, aDuplicates := groupSnapshots(a, "reference")
	bByIdentity, bDuplicates := groupSnapshots(b, "candidate")
	report := CompareReport{Window: window, ReferenceRows: len(a), CandidateRows: len(b), ReferenceObserved: len(refKeys), CandidateObserved: len(candidateKeys), PythonOnly: []string{}, GoOnly: []string{}, Differences: []RowDifference{}, CanonicalDuplicates: append(aDuplicates, bDuplicates...), ReferenceFeeds: sortedFeedNames(refFeeds), CandidateFeeds: sortedFeedNames(candidateFeeds)}
	keys := map[string]bool{}
	for key := range aByIdentity {
		keys[key] = true
	}
	for key := range bByIdentity {
		keys[key] = true
	}
	ordered := make([]string, 0, len(keys))
	for key := range keys {
		ordered = append(ordered, key)
	}
	sort.Strings(ordered)
	for _, key := range ordered {
		x, xok := aByIdentity[key]
		y, yok := bByIdentity[key]
		if !xok {
			report.GoOnly = append(report.GoOnly, key)
			continue
		}
		if !yok {
			report.PythonOnly = append(report.PythonOnly, key)
			continue
		}
		fields := recordPairedSnapshotComparison(&report, x, y)
		if len(fields) > 0 {
			report.Differences = append(report.Differences, RowDifference{URL: key, Fields: fields})
		}
	}
	report.CoverageComplete = feedsComplete(refFeeds) && feedsComplete(candidateFeeds)
	report.Inconclusive = !report.CoverageComplete
	report.Parity = report.CoverageComplete && len(report.PythonOnly) == 0 && len(report.GoOnly) == 0 && len(report.Differences) == 0 && len(report.CanonicalDuplicates) == 0
	finalizeReceiptLags(&report)
	return report, nil
}

func comparisonIdentity(raw string) string {
	parsed, err := url.Parse(raw)
	if err != nil || !strings.EqualFold(parsed.Hostname(), "n.news.naver.com") {
		return raw
	}
	canonical, _, err := CanonicalURL(raw)
	if err != nil {
		return raw
	}
	return canonical
}

func groupSnapshots(rows map[string]NewsSnapshot, side string) (map[string]NewsSnapshot, []CanonicalDuplicate) {
	keys := make([]string, 0, len(rows))
	for raw := range rows {
		keys = append(keys, raw)
	}
	sort.Strings(keys)
	groups := make(map[string][]NewsSnapshot, len(rows))
	for _, raw := range keys {
		identity := comparisonIdentity(raw)
		groups[identity] = append(groups[identity], rows[raw])
	}
	identities := make([]string, 0, len(groups))
	for identity := range groups {
		identities = append(identities, identity)
	}
	sort.Strings(identities)
	out := make(map[string]NewsSnapshot, len(groups))
	duplicates := []CanonicalDuplicate{}
	for _, identity := range identities {
		group := groups[identity]
		out[identity] = group[0]
		if len(group) < 2 {
			continue
		}
		urls := make([]string, len(group))
		for i, row := range group {
			urls[i] = row.URL
		}
		duplicates = append(duplicates, CanonicalDuplicate{Identity: identity, Side: side, URLs: urls})
	}
	return out, duplicates
}

func snapshotDifferences(x, y NewsSnapshot) []string {
	fields, _ := snapshotComparison(x, y)
	return fields
}

func recordPairedSnapshotComparison(report *CompareReport, reference, candidate NewsSnapshot) []string {
	addSnapshotLags(report, reference, candidate)
	fields, judgedOnly := snapshotComparison(reference, candidate)
	report.LinksJudgedOnlyInReference += judgedOnly
	return fields
}

func snapshotComparison(x, y NewsSnapshot) ([]string, int) {
	relation := relateArticle(articleFromSnapshot(x), articleFromSnapshot(y), relationCompare)
	fields := append([]string{}, relation.differences...)
	if !relation.matches {
		fields = append(fields, "url")
	}
	if x.Market != y.Market {
		fields = append(fields, "market")
	}
	if !sameTime(x.ArticlePublishedAt, y.ArticlePublishedAt) {
		fields = append(fields, "article_published_at")
	}
	if (x.Received == nil) != (y.Received == nil) {
		fields = append(fields, "first_received_at")
	}
	linkDifference, judged := compareLinkSnapshots(x.Links, y.Links)
	if linkDifference {
		fields = append(fields, "symbol_news_relevance")
	}
	if !reflect.DeepEqual(x.RelatedSymbols, y.RelatedSymbols) {
		fields = append(fields, "news_article_related_symbols")
	}
	return fields, judged
}

func compareLinkSnapshots(reference, candidate []LinkSnapshot) (bool, int) {
	refByKey := make(map[string]LinkSnapshot, len(reference))
	candidateByKey := make(map[string]LinkSnapshot, len(candidate))
	for _, link := range reference {
		refByKey[link.Symbol+"\x00"+link.FeedSource] = link
	}
	for _, link := range candidate {
		candidateByKey[link.Symbol+"\x00"+link.FeedSource] = link
	}
	judgedOnly := 0
	different := len(refByKey) != len(candidateByKey)
	for key, ref := range refByKey {
		candidateLink, ok := candidateByKey[key]
		if !ok {
			different = true
			continue
		}
		if (ref.FirstSeen == nil) != (candidateLink.FirstSeen == nil) || !reflect.DeepEqual(ref.Hints, candidateLink.Hints) {
			different = true
		}
		if ref.Status != candidateLink.Status {
			if (ref.Status == "confirmed" || ref.Status == "excluded") && candidateLink.Status == "pending" {
				judgedOnly++
				continue
			}
			different = true
		}
	}
	return different, judgedOnly
}

func addSnapshotLags(report *CompareReport, reference, candidate NewsSnapshot) {
	if reference.Received != nil && candidate.Received != nil {
		if report.FirstReceivedAtLag == nil {
			report.FirstReceivedAtLag = &ReceiptLag{}
		}
		report.FirstReceivedAtLag.add(candidate.Received.Sub(*reference.Received).Seconds())
	}
	refLinks := make(map[string]LinkSnapshot, len(reference.Links))
	for _, link := range reference.Links {
		refLinks[link.Symbol+"\x00"+link.FeedSource] = link
	}
	for _, link := range candidate.Links {
		ref, ok := refLinks[link.Symbol+"\x00"+link.FeedSource]
		if !ok || ref.FirstSeen == nil || link.FirstSeen == nil {
			continue
		}
		if report.FirstSeenAtLag == nil {
			report.FirstSeenAtLag = &ReceiptLag{}
		}
		report.FirstSeenAtLag.add(link.FirstSeen.Sub(*ref.FirstSeen).Seconds())
	}
}

func (lag *ReceiptLag) add(seconds float64) {
	lag.samples = append(lag.samples, seconds)
}

func (lag *ReceiptLag) finalize() {
	if len(lag.samples) == 0 {
		return
	}
	sort.Float64s(lag.samples)
	lag.Count = len(lag.samples)
	lag.MinSeconds, lag.MaxSeconds = lag.samples[0], lag.samples[len(lag.samples)-1]
	lag.P50Seconds = lag.nearestRank(.50)
	lag.P95Seconds = lag.nearestRank(.95)
}

func finalizeReceiptLags(report *CompareReport) {
	if report.FirstReceivedAtLag != nil {
		report.FirstReceivedAtLag.finalize()
	}
	if report.FirstSeenAtLag != nil {
		report.FirstSeenAtLag.finalize()
	}
}

func (lag *ReceiptLag) nearestRank(percentile float64) float64 {
	rank := int(math.Ceil(float64(len(lag.samples)) * percentile))
	return lag.samples[rank-1]
}

func articleFromSnapshot(row NewsSnapshot) storedArticle {
	return storedArticle{
		URL: row.URL, Title: row.Title, Source: row.Source, Summary: row.Summary,
		PublishedAtRaw: row.PublishedAtRaw, PublishedAt: row.PublishedAt,
		PublishedPrecision: row.Precision, PublishedAtReason: row.Reason,
		ProviderArticleID: row.ProviderArticleID, FeedSource: row.FeedSource,
	}
}

func databaseIdentity(ctx context.Context, tx pgx.Tx) (string, error) {
	var identity string
	if err := tx.QueryRow(ctx, databaseIdentitySQL).Scan(&identity); err != nil {
		return "", compareIdentityError(err)
	}
	return identity, nil
}

func compareIdentityError(err error) error {
	return compareIdentityFailure{cause: err}
}

type compareIdentityFailure struct{ cause error }

func (e compareIdentityFailure) Error() string { return "compare: database identity failed" }
func (e compareIdentityFailure) Unwrap() error { return e.cause }

const databaseIdentitySQL = "SELECT concat_ws('|', current_database(), (SELECT oid::text FROM pg_database WHERE datname=current_database()), extract(epoch FROM pg_postmaster_start_time())::text)"

func eligibleKeys(ctx context.Context, tx pgx.Tx, w CompareWindow) (map[string]bool, map[string]bool, error) {
	var err error
	rows, err := tx.Query(ctx, eligibleKeysSQL, w.From.UTC(), w.To.UTC())
	if err != nil {
		return nil, nil, errors.New("kr_news: compare key read failed")
	}
	defer rows.Close()
	keys := map[string]bool{}
	feeds := map[string]bool{}
	for rows.Next() {
		var key string
		var feed string
		if err := rows.Scan(&key, &feed); err != nil {
			return nil, nil, errors.New("kr_news: compare key read failed")
		}
		keys[key] = true
		feeds[feed] = true
	}
	if err := rows.Err(); err != nil {
		return nil, nil, errors.New("kr_news: compare key read failed")
	}
	return keys, feeds, nil
}

const eligibleKeysSQL = `SELECT a.url,'mainnews' FROM public.news_articles a WHERE a.market='kr' AND a.feed_source IN ('http_naver_mstock_mainnews','http_naver_stock_aggregate') AND ((a.first_received_at >= $1 AND a.first_received_at < $2) OR EXISTS (SELECT 1 FROM public.news_article_related_symbols rs WHERE rs.article_id=a.id AND rs.market='kr' AND rs.created_at >= ($1 AT TIME ZONE 'UTC') AND rs.created_at < ($2 AT TIME ZONE 'UTC'))) UNION SELECT a.url,'item_news' FROM public.news_articles a JOIN public.symbol_news_relevance r ON r.article_id=a.id AND r.market='kr' WHERE a.market='kr' AND r.feed_source='naver_item_news' AND r.first_seen_at >= ($1 AT TIME ZONE 'UTC') AND r.first_seen_at < ($2 AT TIME ZONE 'UTC')`

func loadSnapshot(ctx context.Context, tx pgx.Tx, keys []string) (map[string]NewsSnapshot, error) {
	if len(keys) == 0 {
		return map[string]NewsSnapshot{}, nil
	}
	predicate, args := snapshotURLPredicate(keys)
	query := `SELECT a.url,a.title,a.source,a.summary,a.market,a.article_published_at,a.published_at_raw,a.published_at,a.published_precision,a.published_at_reason,a.provider_article_id,a.feed_source,a.first_received_at,COALESCE(jsonb_agg(jsonb_build_object('symbol',r.symbol,'feed_source',r.feed_source,'status',r.status,'first_seen_at',CASE WHEN r.first_seen_at IS NULL THEN NULL ELSE to_char(r.first_seen_at,'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') END,'hints',r.hints) ORDER BY r.symbol) FILTER (WHERE r.symbol IS NOT NULL),'[]'::jsonb)::text FROM public.news_articles a LEFT JOIN public.symbol_news_relevance r ON r.article_id=a.id AND r.market='kr' WHERE ` + predicate + ` AND a.market='kr' GROUP BY a.id`
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return nil, errors.New("kr_news: compare read failed")
	}
	defer rows.Close()
	out := map[string]NewsSnapshot{}
	for rows.Next() {
		var row NewsSnapshot
		var linksJSON string
		var articlePublished pgtype.Timestamp
		var published pgtype.Timestamptz
		var received pgtype.Timestamptz
		if err := rows.Scan(&row.URL, &row.Title, &row.Source, &row.Summary, &row.Market, &articlePublished, &row.PublishedAtRaw, &published, &row.Precision, &row.Reason, &row.ProviderArticleID, &row.FeedSource, &received, &linksJSON); err != nil {
			return nil, errors.New("kr_news: compare decode failed")
		}
		if received.Valid {
			v := received.Time.UTC()
			row.Received = &v
		}
		if err := json.Unmarshal([]byte(linksJSON), &row.Links); err != nil {
			return nil, errors.New("kr_news: compare links decode failed")
		}
		if articlePublished.Valid {
			v := articlePublished.Time
			row.ArticlePublishedAt = &v
		}
		if published.Valid {
			v := published.Time.UTC()
			row.PublishedAt = &v
		}
		out[row.URL] = row
	}
	if err := rows.Err(); err != nil {
		return nil, errors.New("kr_news: compare read failed")
	}
	retainSelectedSnapshots(out, keys)
	if len(out) > 0 {
		snapshotURLs := make([]string, 0, len(out))
		for raw := range out {
			snapshotURLs = append(snapshotURLs, raw)
		}
		sort.Strings(snapshotURLs)
		related, err := tx.Query(ctx, `SELECT a.url,r.symbol,COALESCE(r.display_name,''),r.source,COALESCE(r.matched_term,''),COALESCE(r.relation_type,''),r.score,r.rank,COALESCE(r.raw,'null'::jsonb)::text,COALESCE(r.relation_evidence,'null'::jsonb)::text FROM public.news_article_related_symbols r JOIN public.news_articles a ON a.id=r.article_id WHERE a.url=ANY($1) AND r.market='kr' ORDER BY a.url,r.symbol,r.source`, snapshotURLs)
		if err != nil {
			return nil, errors.New("kr_news: compare related symbols read failed")
		}
		defer related.Close()
		for related.Next() {
			var key string
			var item RelatedSnapshot
			var raw, evidence string
			var score pgtype.Float8
			var rank pgtype.Int4
			if err := related.Scan(&key, &item.Symbol, &item.DisplayName, &item.Source, &item.MatchedTerm, &item.RelationType, &score, &rank, &raw, &evidence); err != nil {
				return nil, errors.New("kr_news: compare related symbols decode failed")
			}
			item.Raw, item.Evidence = json.RawMessage(raw), json.RawMessage(evidence)
			if score.Valid {
				item.Score = &score.Float64
			}
			if rank.Valid {
				item.Rank = &rank.Int32
			}
			row := out[key]
			row.RelatedSymbols = append(row.RelatedSymbols, item)
			out[key] = row
		}
		if err := related.Err(); err != nil {
			return nil, errors.New("kr_news: compare related symbols read failed")
		}
	}
	return out, nil
}

func retainSelectedSnapshots(rows map[string]NewsSnapshot, keys []string) {
	selectedURLs := make(map[string]bool, len(keys))
	selectedIdentities := make(map[string]bool, len(keys))
	for _, key := range keys {
		selectedURLs[key] = true
		selectedIdentities[comparisonIdentity(key)] = true
	}
	for raw := range rows {
		if !selectedURLs[raw] && !selectedIdentities[comparisonIdentity(raw)] {
			delete(rows, raw)
		}
	}
}

func snapshotURLPredicate(keys []string) (string, []any) {
	args := []any{keys}
	predicates := []string{"a.url=ANY($1)"}
	seenPrefixes := map[string]bool{}
	for _, key := range keys {
		canonical, _, canonErr := CanonicalURL(key)
		if canonErr != nil {
			continue
		}
		for _, prefix := range canonicalLookupPrefixes(canonical) {
			if seenPrefixes[prefix] {
				continue
			}
			upper, ok := prefixUpperBound(prefix)
			if !ok {
				continue
			}
			args = append(args, prefix, upper)
			predicate := strings.TrimPrefix(canonicalRangePredicate(len(args)-1), " OR ")
			predicates = append(predicates, predicate)
			seenPrefixes[prefix] = true
		}
	}
	return "(" + strings.Join(predicates, " OR ") + ")", args
}

func feedsComplete(feeds map[string]bool) bool { return feeds["mainnews"] && feeds["item_news"] }
func sameDatabaseIdentity(a, b string) bool    { return a != "" && a == b }
func sortedFeedNames(feeds map[string]bool) []string {
	out := []string{}
	for name := range feeds {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}
func sameFeedSource(a, b *string) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	mapName := func(v string) string {
		if v == "http_naver_stock_aggregate" {
			return "http_naver_mstock_mainnews"
		}
		return v
	}
	return mapName(*a) == mapName(*b)
}

// EnsureDistinctDatabases rejects comparing snapshots from the same PostgreSQL server/database.
func EnsureDistinctDatabases(ctx context.Context, a, b *pgxpool.Pool) error {
	check := func(pool *pgxpool.Pool) (string, error) {
		conn, err := pool.Acquire(ctx)
		if err != nil {
			return "", compareIdentityError(err)
		}
		defer conn.Release()
		var identity string
		err = conn.QueryRow(ctx, databaseIdentitySQL).Scan(&identity)
		if err != nil {
			return "", compareIdentityError(err)
		}
		return identity, nil
	}
	x, err := check(a)
	if err != nil {
		return err
	}
	y, err := check(b)
	if err != nil {
		return err
	}
	return ensureDistinctDatabaseIdentity(x, y)
}

// EnsureDistinctConnections verifies the server/database identity on the exact connections used for snapshots.
func EnsureDistinctConnections(ctx context.Context, a, b *pgx.Conn) error {
	var x, y string
	if err := a.QueryRow(ctx, databaseIdentitySQL).Scan(&x); err != nil {
		return compareIdentityError(err)
	}
	if err := b.QueryRow(ctx, databaseIdentitySQL).Scan(&y); err != nil {
		return compareIdentityError(err)
	}
	return ensureDistinctDatabaseIdentity(x, y)
}

func ensureDistinctDatabaseIdentity(a, b string) error {
	if sameDatabaseIdentity(a, b) {
		return ErrSameDatabase
	}
	return nil
}

func sameTime(a, b *time.Time) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.UTC().Equal(b.UTC())
}

// EncodeCompareReport returns stable, indented JSON for event-scheduler.
func EncodeCompareReport(report CompareReport) ([]byte, error) {
	return json.MarshalIndent(report, "", "  ")
}
