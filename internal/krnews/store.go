package krnews

import (
	"context"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PGStore writes only columns granted by AT hk 9626.
type PGStore struct{ pool *pgxpool.Pool }

func OpenPG(ctx context.Context, dsn, role string) (*PGStore, error) {
	if strings.TrimSpace(dsn) == "" {
		return nil, errors.New("kr_news: writer DSN is empty")
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, errors.New("kr_news: writer DSN refused")
	}
	cfg.MaxConns = 2
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		if _, err := conn.Exec(ctx, "SET ROLE "+pgx.Identifier{role}.Sanitize()); err != nil {
			return errors.New("kr_news: writer role refused")
		}
		var current string
		if err := conn.QueryRow(ctx, "SELECT current_user").Scan(&current); err != nil || current != role {
			return errors.New("kr_news: writer role refused")
		}
		return nil
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, errors.New("kr_news: writer connection failed")
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, errors.New("kr_news: writer connection failed")
	}
	return &PGStore{pool}, nil
}
func (s *PGStore) Close() { s.pool.Close() }

// Pool exposes the read/write pool for the offline comparison command.
func (s *PGStore) Pool() *pgxpool.Pool { return s.pool }

// Universe reads only the three AT-granted columns used by aggregate matching.
func (s *PGStore) Universe(ctx context.Context) ([]UniverseSymbol, error) {
	rows, err := s.pool.Query(ctx, `SELECT symbol,name FROM public.kr_symbol_universe WHERE is_active=true`)
	if err != nil {
		return nil, errors.New("kr_news: KR symbol universe read failed")
	}
	defer rows.Close()
	out := []UniverseSymbol{}
	for rows.Next() {
		var row UniverseSymbol
		if err := rows.Scan(&row.Symbol, &row.Name); err != nil {
			return nil, errors.New("kr_news: KR symbol universe read failed")
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, errors.New("kr_news: KR symbol universe read failed")
	}
	return out, nil
}

func (s *PGStore) Upsert(ctx context.Context, articles []Article) (int, int, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, 0, errors.New("kr_news: transaction failed")
	}
	defer tx.Rollback(ctx)
	added, links := 0, 0
	for _, a := range articles {
		var id int64
		canonical, candidates, canonErr := CanonicalURL(a.URL)
		if canonErr != nil {
			return 0, 0, canonErr
		}
		mobilePrefix := strings.Replace(canonical, "/article/", "/mnews/article/", 1)
		var priorPrecision *string
		findSQL := `SELECT id,published_precision FROM public.news_articles WHERE url=ANY($1) OR url LIKE $2 || '%' OR url LIKE $3 || '%' ORDER BY CASE WHEN url=$4 THEN 0 ELSE 1 END LIMIT 1`
		err := tx.QueryRow(ctx, findSQL, candidates, canonical, mobilePrefix, a.URL).Scan(&id, &priorPrecision)
		found := err == nil
		if errors.Is(err, pgx.ErrNoRows) {
			err = tx.QueryRow(ctx, `INSERT INTO public.news_articles
(url, title, source, summary, market, article_published_at, published_at_raw, published_at, published_precision, published_at_reason, provider_article_id, feed_source, first_received_at, scraped_at, created_at, updated_at)
VALUES ($1,$2,$3,$4,'kr',$5::timestamptz AT TIME ZONE 'Asia/Seoul',$6,$5,$7,$8,$9,$10,$11,now(),now(),now())
		ON CONFLICT (url) DO NOTHING RETURNING id`, a.URL, a.Title, a.Source, a.Summary, a.PublishedAt, a.PublishedRaw, a.Precision, a.Reason, nullString(a.ProviderArticleID), a.FeedSource, a.ReceivedAt).Scan(&id)
			if errors.Is(err, pgx.ErrNoRows) {
				err = tx.QueryRow(ctx, findSQL, candidates, canonical, mobilePrefix, a.URL).Scan(&id, &priorPrecision)
				found = err == nil
			} else if err == nil {
				added++
			}
		} else if err != nil {
			return 0, 0, dbErr(err)
		}
		if err != nil {
			return 0, 0, dbErr(err)
		}
		if found {
			if precisionRank(a.Precision) > precisionRank(priorPrecision) {
				_, err = tx.Exec(ctx, `UPDATE public.news_articles SET title=$2, source=COALESCE($3,source), summary=COALESCE($4,summary), article_published_at=COALESCE($5::timestamptz AT TIME ZONE 'Asia/Seoul',article_published_at), published_at_raw=COALESCE($6,published_at_raw), published_at=COALESCE($5,published_at), published_precision=COALESCE($7,published_precision), published_at_reason=$8, provider_article_id=COALESCE($9,provider_article_id), feed_source=$10, revised_at=now(), updated_at=now() WHERE id=$1`, id, a.Title, a.Source, a.Summary, a.PublishedAt, a.PublishedRaw, a.Precision, a.Reason, nullString(a.ProviderArticleID), a.FeedSource)
			} else {
				_, err = tx.Exec(ctx, `UPDATE public.news_articles SET title=$2, source=COALESCE($3,source), summary=COALESCE($4,summary), article_published_at=COALESCE(article_published_at,$5::timestamptz AT TIME ZONE 'Asia/Seoul'), published_at_raw=COALESCE(published_at_raw,$6), published_at=COALESCE(published_at,$5), published_precision=COALESCE(published_precision,$7), published_at_reason=COALESCE(published_at_reason,$8), provider_article_id=COALESCE(provider_article_id,$9), revised_at=now(), updated_at=now() WHERE id=$1`, id, a.Title, a.Source, a.Summary, a.PublishedAt, a.PublishedRaw, a.Precision, a.Reason, nullString(a.ProviderArticleID))
			}
			if err != nil {
				return 0, 0, dbErr(err)
			}
		}
		if a.Symbol != nil {
			if commandTagCount, err := tx.Exec(ctx, `INSERT INTO public.symbol_news_relevance (article_id, market, symbol, feed_source, first_seen_at, status, hints, created_at, updated_at) VALUES ($1,'kr',$2,$3,now(),'pending',$4,now(),now()) ON CONFLICT (article_id,market,symbol) DO NOTHING`, id, *a.Symbol, a.FeedSource, relevanceHints(*a.Symbol, a.Title, a.Summary)); err != nil {
				return 0, 0, dbErr(err)
			} else {
				links += int(commandTagCount.RowsAffected())
			}
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, 0, dbErr(err)
	}
	return added, links, nil
}

func precisionRank(v *string) int {
	if v == nil {
		return 0
	}
	switch *v {
	case "second":
		return 3
	case "minute":
		return 2
	case "date":
		return 1
	}
	return 0
}

func nullString(v string) any {
	if v == "" {
		return nil
	}
	return v
}
func dbErr(err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return errors.New("kr_news: store SQLSTATE " + pgErr.Code)
	}
	return errors.New("kr_news: store failed")
}
