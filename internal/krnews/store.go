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

func (s *PGStore) Upsert(ctx context.Context, articles []Article) (int, int, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, 0, errors.New("kr_news: transaction failed")
	}
	defer tx.Rollback(ctx)
	added, links := 0, 0
	for _, a := range articles {
		var id int64
		err := tx.QueryRow(ctx, `INSERT INTO public.news_articles
(url, title, source, summary, article_published_at, published_at_raw, published_at, published_precision, published_at_reason, provider_article_id, feed_source, first_received_at)
VALUES ($1,$2,$3,$4,$5::timestamptz AT TIME ZONE 'Asia/Seoul',$6,$5,$7,$8,$9,$10,$11)
ON CONFLICT (url) DO NOTHING RETURNING id`, a.URL, a.Title, a.Source, a.Summary, a.PublishedAt, a.PublishedRaw, a.Precision, a.Reason, nullString(a.ProviderArticleID), a.FeedSource, a.ReceivedAt).Scan(&id)
		if errors.Is(err, pgx.ErrNoRows) {
			err = tx.QueryRow(ctx, `SELECT id FROM public.news_articles WHERE url=$1`, a.URL).Scan(&id)
			if err == nil {
				_, err = tx.Exec(ctx, `UPDATE public.news_articles SET title=$2, source=$3, summary=$4, article_published_at=$5::timestamptz AT TIME ZONE 'Asia/Seoul', published_at_raw=$6, published_at=$5, published_precision=$7, published_at_reason=$8, provider_article_id=$9, feed_source=CASE WHEN $10=$11 THEN $10 ELSE feed_source END, revised_at=now(), updated_at=now() WHERE id=$1`, id, a.Title, a.Source, a.Summary, a.PublishedAt, a.PublishedRaw, a.Precision, a.Reason, nullString(a.ProviderArticleID), a.FeedSource, AggregateFeedSource)
			}
		} else if err == nil {
			added++
		}
		if err != nil {
			return 0, 0, dbErr(err)
		}
		if a.Symbol != nil {
			if commandTagCount, err := tx.Exec(ctx, `INSERT INTO public.symbol_news_relevance (article_id, market, symbol) VALUES ($1,'kr',$2) ON CONFLICT DO NOTHING`, id, *a.Symbol); err != nil {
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

func nullString(v string) any {
	if v == "" {
		return nil
	}
	return v
}
func nullStringPtr(v *string) any {
	if v == nil {
		return nil
	}
	return *v
}
func dbErr(err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return errors.New("kr_news: store SQLSTATE " + pgErr.Code)
	}
	return errors.New("kr_news: store failed")
}
