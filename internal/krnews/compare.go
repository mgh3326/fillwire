package krnews

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

type CompareWindow struct{ From, To time.Time }

var ErrSameDatabase = errors.New("kr_news: comparison databases are identical")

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
	Received           bool              `json:"first_received"`
	Links              []LinkSnapshot    `json:"links"`
	RelatedSymbols     []RelatedSnapshot `json:"related_symbols"`
}
type LinkSnapshot struct {
	Symbol     string              `json:"symbol"`
	FeedSource string              `json:"feed_source"`
	Status     string              `json:"status"`
	FirstSeen  bool                `json:"first_seen"`
	Hints      map[string][]string `json:"hints"`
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
type CompareReport struct {
	Window            CompareWindow   `json:"window"`
	ReferenceRows     int             `json:"reference_rows"`
	CandidateRows     int             `json:"candidate_rows"`
	ReferenceObserved int             `json:"reference_observed_in_window"`
	CandidateObserved int             `json:"candidate_observed_in_window"`
	PythonOnly        []string        `json:"python_only"`
	GoOnly            []string        `json:"go_only"`
	Differences       []RowDifference `json:"differences"`
	CoverageComplete  bool            `json:"coverage_complete"`
	Inconclusive      bool            `json:"inconclusive"`
	Parity            bool            `json:"parity"`
	ReferenceFeeds    []string        `json:"reference_feeds"`
	CandidateFeeds    []string        `json:"candidate_feeds"`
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
	if sameDatabaseIdentity(refIdentity, candidateIdentity) {
		return CompareReport{}, ErrSameDatabase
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
	report := CompareReport{Window: window, ReferenceRows: len(a), CandidateRows: len(b), ReferenceObserved: len(refKeys), CandidateObserved: len(candidateKeys), PythonOnly: []string{}, GoOnly: []string{}, Differences: []RowDifference{}, ReferenceFeeds: sortedFeedNames(refFeeds), CandidateFeeds: sortedFeedNames(candidateFeeds)}
	keys := map[string]bool{}
	for key := range a {
		keys[key] = true
	}
	for key := range b {
		keys[key] = true
	}
	ordered := make([]string, 0, len(keys))
	for key := range keys {
		ordered = append(ordered, key)
	}
	sort.Strings(ordered)
	for _, key := range ordered {
		x, xok := a[key]
		y, yok := b[key]
		if !xok {
			report.GoOnly = append(report.GoOnly, key)
			continue
		}
		if !yok {
			report.PythonOnly = append(report.PythonOnly, key)
			continue
		}
		fields := snapshotDifferences(x, y)
		if len(fields) > 0 {
			report.Differences = append(report.Differences, RowDifference{URL: key, Fields: fields})
		}
	}
	report.CoverageComplete = feedsComplete(refFeeds) && feedsComplete(candidateFeeds)
	report.Inconclusive = !report.CoverageComplete
	report.Parity = report.CoverageComplete && len(report.PythonOnly) == 0 && len(report.GoOnly) == 0 && len(report.Differences) == 0
	return report, nil
}

func snapshotDifferences(x, y NewsSnapshot) []string {
	fields := []string{}
	if x.Title != y.Title {
		fields = append(fields, "title")
	}
	if !reflect.DeepEqual(x.Source, y.Source) {
		fields = append(fields, "source")
	}
	if !reflect.DeepEqual(x.Summary, y.Summary) {
		fields = append(fields, "summary")
	}
	if x.Market != y.Market {
		fields = append(fields, "market")
	}
	if !sameTime(x.ArticlePublishedAt, y.ArticlePublishedAt) {
		fields = append(fields, "article_published_at")
	}
	if !reflect.DeepEqual(x.PublishedAtRaw, y.PublishedAtRaw) {
		fields = append(fields, "published_at_raw")
	}
	if !sameTime(x.PublishedAt, y.PublishedAt) {
		fields = append(fields, "published_at")
	}
	if !reflect.DeepEqual(x.Precision, y.Precision) {
		fields = append(fields, "published_precision")
	}
	if !reflect.DeepEqual(x.Reason, y.Reason) {
		fields = append(fields, "published_at_reason")
	}
	if !reflect.DeepEqual(x.ProviderArticleID, y.ProviderArticleID) {
		fields = append(fields, "provider_article_id")
	}
	if !sameFeedSource(x.FeedSource, y.FeedSource) {
		fields = append(fields, "feed_source")
	}
	if x.Received != y.Received {
		fields = append(fields, "first_received_at")
	}
	if !reflect.DeepEqual(x.Links, y.Links) {
		fields = append(fields, "symbol_news_relevance")
	}
	if !reflect.DeepEqual(x.RelatedSymbols, y.RelatedSymbols) {
		fields = append(fields, "news_article_related_symbols")
	}
	return fields
}

func databaseIdentity(ctx context.Context, tx pgx.Tx) (string, error) {
	var identity string
	if err := tx.QueryRow(ctx, databaseIdentitySQL).Scan(&identity); err != nil {
		return "", errors.New("kr_news: compare database identity failed")
	}
	return identity, nil
}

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

const eligibleKeysSQL = `SELECT a.url,'mainnews' FROM public.news_articles a WHERE a.market='kr' AND a.feed_source IN ('http_naver_mstock_mainnews','http_naver_stock_aggregate') AND ((a.first_received_at >= $1 AND a.first_received_at < $2) OR (a.revised_at >= $1 AND a.revised_at < $2) OR EXISTS (SELECT 1 FROM public.news_article_related_symbols rs WHERE rs.article_id=a.id AND rs.market='kr' AND rs.created_at >= $1 AND rs.created_at < $2)) UNION SELECT a.url,'item_news' FROM public.news_articles a JOIN public.symbol_news_relevance r ON r.article_id=a.id AND r.market='kr' WHERE a.market='kr' AND r.feed_source='naver_item_news' AND ((a.first_received_at >= $1 AND a.first_received_at < $2) OR (a.revised_at >= $1 AND a.revised_at < $2) OR (r.first_seen_at >= $1 AND r.first_seen_at < $2))`

func loadSnapshot(ctx context.Context, tx pgx.Tx, keys []string) (map[string]NewsSnapshot, error) {
	if len(keys) == 0 {
		return map[string]NewsSnapshot{}, nil
	}
	rows, err := tx.Query(ctx, `SELECT a.url,a.title,a.source,a.summary,a.market,a.article_published_at,a.published_at_raw,a.published_at,a.published_precision,a.published_at_reason,a.provider_article_id,a.feed_source,(a.first_received_at IS NOT NULL),COALESCE(jsonb_agg(jsonb_build_object('symbol',r.symbol,'feed_source',r.feed_source,'status',r.status,'first_seen',r.first_seen_at IS NOT NULL,'hints',r.hints) ORDER BY r.symbol) FILTER (WHERE r.symbol IS NOT NULL),'[]'::jsonb)::text FROM public.news_articles a LEFT JOIN public.symbol_news_relevance r ON r.article_id=a.id AND r.market='kr' WHERE a.url=ANY($1) AND a.market='kr' GROUP BY a.id`, keys)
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
		if err := rows.Scan(&row.URL, &row.Title, &row.Source, &row.Summary, &row.Market, &articlePublished, &row.PublishedAtRaw, &published, &row.Precision, &row.Reason, &row.ProviderArticleID, &row.FeedSource, &row.Received, &linksJSON); err != nil {
			return nil, errors.New("kr_news: compare decode failed")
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
	if len(out) > 0 {
		related, err := tx.Query(ctx, `SELECT a.url,r.symbol,COALESCE(r.display_name,''),r.source,COALESCE(r.matched_term,''),COALESCE(r.relation_type,''),r.score,r.rank,COALESCE(r.raw,'null'::jsonb)::text,COALESCE(r.relation_evidence,'null'::jsonb)::text FROM public.news_article_related_symbols r JOIN public.news_articles a ON a.id=r.article_id WHERE a.url=ANY($1) AND r.market='kr' ORDER BY a.url,r.symbol,r.source`, keys)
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
			return "", err
		}
		defer conn.Release()
		var identity string
		err = conn.QueryRow(ctx, databaseIdentitySQL).Scan(&identity)
		return identity, err
	}
	x, err := check(a)
	if err != nil {
		return errors.New("kr_news: compare database identity failed")
	}
	y, err := check(b)
	if err != nil {
		return errors.New("kr_news: compare database identity failed")
	}
	if sameDatabaseIdentity(x, y) {
		return errors.New("kr_news: reference and candidate must be separate databases")
	}
	return nil
}

// EnsureDistinctConnections verifies the server/database identity on the exact connections used for snapshots.
func EnsureDistinctConnections(ctx context.Context, a, b *pgx.Conn) error {
	var x, y string
	if err := a.QueryRow(ctx, databaseIdentitySQL).Scan(&x); err != nil {
		return errors.New("kr_news: compare database identity failed")
	}
	if err := b.QueryRow(ctx, databaseIdentitySQL).Scan(&y); err != nil {
		return errors.New("kr_news: compare database identity failed")
	}
	if sameDatabaseIdentity(x, y) {
		return errors.New("kr_news: reference and candidate must be separate databases")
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
