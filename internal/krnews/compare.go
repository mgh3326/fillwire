package krnews

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

type CompareWindow struct{ From, To time.Time }
type NewsSnapshot struct {
	URL                string         `json:"url"`
	Title              string         `json:"title"`
	Source             *string        `json:"source"`
	Summary            *string        `json:"summary"`
	Market             string         `json:"market"`
	ArticlePublishedAt *time.Time     `json:"article_published_at"`
	PublishedAtRaw     *string        `json:"published_at_raw"`
	PublishedAt        *time.Time     `json:"published_at"`
	Precision          *string        `json:"published_precision"`
	Reason             *string        `json:"published_at_reason"`
	ProviderArticleID  *string        `json:"provider_article_id"`
	FeedSource         string         `json:"feed_source"`
	Received           bool           `json:"first_received"`
	Links              []LinkSnapshot `json:"links"`
}
type LinkSnapshot struct {
	Symbol     string              `json:"symbol"`
	FeedSource string              `json:"feed_source"`
	Status     string              `json:"status"`
	FirstSeen  bool                `json:"first_seen"`
	Hints      map[string][]string `json:"hints"`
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
}

// CompareDBs selects keys observed during [from,to), then compares their rows
// and symbol links from separate repeatable-read snapshots.
func CompareDBs(ctx context.Context, reference, candidate *pgxpool.Pool, window CompareWindow) (CompareReport, error) {
	if !window.To.After(window.From) {
		return CompareReport{}, errors.New("kr_news: invalid compare window")
	}
	refIdentity, err := databaseIdentity(ctx, reference)
	if err != nil {
		return CompareReport{}, err
	}
	candidateIdentity, err := databaseIdentity(ctx, candidate)
	if err != nil {
		return CompareReport{}, err
	}
	if refIdentity == candidateIdentity {
		return CompareReport{}, errors.New("kr_news: reference and candidate must be separate databases")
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
	refKeys, err := eligibleKeys(ctx, refTx, window)
	if err != nil {
		return CompareReport{}, err
	}
	candidateKeys, err := eligibleKeys(ctx, candidateTx, window)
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
	report := CompareReport{Window: window, ReferenceRows: len(a), CandidateRows: len(b), ReferenceObserved: len(refKeys), CandidateObserved: len(candidateKeys), PythonOnly: []string{}, GoOnly: []string{}, Differences: []RowDifference{}}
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
		if x.FeedSource != y.FeedSource {
			fields = append(fields, "feed_source")
		}
		if !reflect.DeepEqual(x.Links, y.Links) {
			fields = append(fields, "symbol_news_relevance")
		}
		if len(fields) > 0 {
			report.Differences = append(report.Differences, RowDifference{URL: key, Fields: fields})
		}
	}
	report.CoverageComplete = len(refKeys) > 0 && len(candidateKeys) > 0
	report.Inconclusive = !report.CoverageComplete
	report.Parity = report.CoverageComplete && len(report.PythonOnly) == 0 && len(report.GoOnly) == 0 && len(report.Differences) == 0
	return report, nil
}

func databaseIdentity(ctx context.Context, pool *pgxpool.Pool) (string, error) {
	var name string
	var addr *string
	var port *int32
	if err := pool.QueryRow(ctx, "SELECT current_database(), inet_server_addr()::text, inet_server_port()").Scan(&name, &addr, &port); err != nil {
		return "", errors.New("kr_news: compare database identity failed")
	}
	return fmt.Sprintf("%s|%v|%v", name, addr, port), nil
}

func eligibleKeys(ctx context.Context, tx pgx.Tx, w CompareWindow) (map[string]bool, error) {
	var err error
	rows, err := tx.Query(ctx, `SELECT url FROM public.news_articles WHERE (first_received_at >= $1 AND first_received_at < $2) OR (revised_at >= $1 AND revised_at < $2)`, w.From.UTC(), w.To.UTC())
	if err != nil {
		return nil, errors.New("kr_news: compare key read failed")
	}
	defer rows.Close()
	keys := map[string]bool{}
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return nil, errors.New("kr_news: compare key read failed")
		}
		keys[key] = true
	}
	if err := rows.Err(); err != nil {
		return nil, errors.New("kr_news: compare key read failed")
	}
	return keys, nil
}

func loadSnapshot(ctx context.Context, tx pgx.Tx, keys []string) (map[string]NewsSnapshot, error) {
	if len(keys) == 0 {
		return map[string]NewsSnapshot{}, nil
	}
	rows, err := tx.Query(ctx, `SELECT a.url,a.title,a.source,a.summary,a.market,a.article_published_at,a.published_at_raw,a.published_at,a.published_precision,a.published_at_reason,a.provider_article_id,a.feed_source,(a.first_received_at IS NOT NULL),COALESCE(jsonb_agg(jsonb_build_object('symbol',r.symbol,'feed_source',r.feed_source,'status',r.status,'first_seen',r.first_seen_at IS NOT NULL,'hints',r.hints) ORDER BY r.symbol) FILTER (WHERE r.symbol IS NOT NULL),'[]'::jsonb)::text FROM public.news_articles a LEFT JOIN public.symbol_news_relevance r ON r.article_id=a.id AND r.market='kr' WHERE a.url=ANY($1) GROUP BY a.id`, keys)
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
	return out, nil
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
