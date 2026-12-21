package krnews

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PGStore writes only columns granted by AT hk 9626.
type PGStore struct{ pool *pgxpool.Pool }

const relevanceInsertSQL = `INSERT INTO public.symbol_news_relevance (article_id, market, symbol, feed_source, first_seen_at, hints, created_at, updated_at) VALUES ($1,'kr',$2,$3,now(),$4,now(),now()) ON CONFLICT (article_id,market,symbol) DO NOTHING`
const relatedSymbolInsertSQL = `INSERT INTO public.news_article_related_symbols (article_id, market, symbol, display_name, source, matched_term, score, rank, raw, relation_type, relation_evidence, created_at) VALUES ($1,'kr',$2,$3,'kr_symbol_universe_name',$4,NULL,NULL,$5::jsonb,'direct',$6::jsonb,now()) ON CONFLICT (article_id,market,symbol,source) DO NOTHING`
const precisionUpgradeGuard = `title IS DISTINCT FROM $2 OR source IS DISTINCT FROM COALESCE($3,source) OR summary IS DISTINCT FROM COALESCE($4,summary) OR article_published_at IS DISTINCT FROM COALESCE($5::timestamptz AT TIME ZONE 'Asia/Seoul',article_published_at) OR published_at_raw IS DISTINCT FROM COALESCE($6,published_at_raw) OR published_at IS DISTINCT FROM COALESCE($5,published_at) OR published_precision IS DISTINCT FROM COALESCE($7,published_precision) OR published_at_reason IS DISTINCT FROM $8 OR provider_article_id IS DISTINCT FROM COALESCE($9,provider_article_id) OR feed_source IS DISTINCT FROM $10`
const precisionUpgradeNoPromotionGuard = `title IS DISTINCT FROM $2 OR source IS DISTINCT FROM COALESCE($3,source) OR summary IS DISTINCT FROM COALESCE($4,summary) OR article_published_at IS DISTINCT FROM COALESCE($5::timestamptz AT TIME ZONE 'Asia/Seoul',article_published_at) OR published_at_raw IS DISTINCT FROM COALESCE($6,published_at_raw) OR published_at IS DISTINCT FROM COALESCE($5,published_at) OR published_precision IS DISTINCT FROM COALESCE($7,published_precision) OR published_at_reason IS DISTINCT FROM $8 OR provider_article_id IS DISTINCT FROM COALESCE($9,provider_article_id)`
const fillMissingGuard = `title IS DISTINCT FROM $2 OR source IS DISTINCT FROM COALESCE($3,source) OR summary IS DISTINCT FROM COALESCE($4,summary) OR article_published_at IS DISTINCT FROM COALESCE(article_published_at,$5::timestamptz AT TIME ZONE 'Asia/Seoul') OR published_at_raw IS DISTINCT FROM COALESCE(published_at_raw,$6) OR published_at IS DISTINCT FROM COALESCE(published_at,$5) OR published_precision IS DISTINCT FROM COALESCE(published_precision,$7) OR published_at_reason IS DISTINCT FROM COALESCE(published_at_reason,$8) OR provider_article_id IS DISTINCT FROM COALESCE(provider_article_id,$9)`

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
		if len([]rune(a.URL)) > 2048 {
			return 0, 0, errors.New("kr_news: article URL exceeds storage limit")
		}
		canonical, candidates, canonErr := CanonicalURL(a.URL)
		if canonErr != nil {
			return 0, 0, canonErr
		}
		title := clipRunes(a.Title, 500)
		source := a.Source
		if source != nil {
			clipped := clipRunes(*source, 100)
			source = &clipped
		}
		id, priorPrecision, found, err := findCanonical(ctx, tx, canonical, candidates)
		if err != nil {
			return 0, 0, dbErr(err)
		}
		if !found {
			err = tx.QueryRow(ctx, `INSERT INTO public.news_articles
(url, title, source, summary, market, article_published_at, published_at_raw, published_at, published_precision, published_at_reason, provider_article_id, feed_source, first_received_at, scraped_at, created_at, updated_at)
VALUES ($1,$2,$3,$4,'kr',$5::timestamptz AT TIME ZONE 'Asia/Seoul',$6,$5,$7,$8,$9,$10,$11,now(),now(),now())
				ON CONFLICT (url) DO NOTHING RETURNING id`, canonical, title, source, a.Summary, a.PublishedAt, a.PublishedRaw, a.Precision, a.Reason, nullString(a.ProviderArticleID), a.FeedSource, a.ReceivedAt).Scan(&id)
			if errors.Is(err, pgx.ErrNoRows) {
				id, priorPrecision, found, err = findCanonical(ctx, tx, canonical, candidates)
				if err == nil && !found {
					return 0, 0, errors.New("kr_news: canonical article conflict could not be resolved")
				}
			} else if err == nil {
				added++
			}
		}
		if err != nil {
			return 0, 0, dbErr(err)
		}
		if found {
			if precisionRank(a.Precision) > precisionRank(priorPrecision) {
				if a.FeedSource == AggregateFeedSource {
					query := `UPDATE public.news_articles SET title=$2, source=COALESCE($3,source), summary=COALESCE($4,summary), article_published_at=COALESCE($5::timestamptz AT TIME ZONE 'Asia/Seoul',article_published_at), published_at_raw=COALESCE($6,published_at_raw), published_at=COALESCE($5,published_at), published_precision=COALESCE($7,published_precision), published_at_reason=$8, provider_article_id=COALESCE($9,provider_article_id), feed_source=$10, revised_at=now(), updated_at=now() WHERE id=$1 AND (` + precisionUpgradeGuard + `)`
					_, err = tx.Exec(ctx, query, id, title, source, a.Summary, a.PublishedAt, a.PublishedRaw, a.Precision, a.Reason, nullString(a.ProviderArticleID), a.FeedSource)
				} else {
					query := `UPDATE public.news_articles SET title=$2, source=COALESCE($3,source), summary=COALESCE($4,summary), article_published_at=COALESCE($5::timestamptz AT TIME ZONE 'Asia/Seoul',article_published_at), published_at_raw=COALESCE($6,published_at_raw), published_at=COALESCE($5,published_at), published_precision=COALESCE($7,published_precision), published_at_reason=$8, provider_article_id=COALESCE($9,provider_article_id), revised_at=now(), updated_at=now() WHERE id=$1 AND (` + precisionUpgradeNoPromotionGuard + `)`
					_, err = tx.Exec(ctx, query, id, title, source, a.Summary, a.PublishedAt, a.PublishedRaw, a.Precision, a.Reason, nullString(a.ProviderArticleID))
				}
			} else {
				query := `UPDATE public.news_articles SET title=$2, source=COALESCE($3,source), summary=COALESCE($4,summary), article_published_at=COALESCE(article_published_at,$5::timestamptz AT TIME ZONE 'Asia/Seoul'), published_at_raw=COALESCE(published_at_raw,$6), published_at=COALESCE(published_at,$5), published_precision=COALESCE(published_precision,$7), published_at_reason=COALESCE(published_at_reason,$8), provider_article_id=COALESCE(provider_article_id,$9), revised_at=now(), updated_at=now() WHERE id=$1 AND (` + fillMissingGuard + `)`
				_, err = tx.Exec(ctx, query, id, title, source, a.Summary, a.PublishedAt, a.PublishedRaw, a.Precision, a.Reason, nullString(a.ProviderArticleID))
			}
			if err != nil {
				return 0, 0, dbErr(err)
			}
		}
		if a.Symbol != nil {
			if commandTagCount, err := tx.Exec(ctx, relevanceInsertSQL, id, *a.Symbol, a.FeedSource, relevanceHints(*a.Symbol, title, a.Summary)); err != nil {
				return 0, 0, dbErr(err)
			} else {
				links += int(commandTagCount.RowsAffected())
			}
			if a.RelatedName != "" && a.MatchedTerm != "" {
				raw, _ := json.Marshal(map[string]string{"matcher": "kr_symbol_universe_name"})
				evidence, _ := json.Marshal(map[string]string{"kind": "title_or_summary_name_match", "matched_term": clipRunes(a.MatchedTerm, 120)})
				_, err := tx.Exec(ctx, relatedSymbolInsertSQL, id, *a.Symbol, clipRunes(a.RelatedName, 120), clipRunes(a.MatchedTerm, 120), string(raw), string(evidence))
				if err != nil {
					return 0, 0, dbErr(err)
				}
			}
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, 0, dbErr(err)
	}
	return added, links, nil
}

func findCanonical(ctx context.Context, tx pgx.Tx, canonical string, candidates []string) (int64, *string, bool, error) {
	args := []any{candidates}
	query := `SELECT id,url,published_precision FROM public.news_articles WHERE url=ANY($1)`
	for _, prefix := range canonicalLookupPrefixes(canonical, candidates) {
		args = append(args, likePrefix(prefix))
		query += canonicalLookupPredicate(len(args))
	}
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return 0, nil, false, err
	}
	defer rows.Close()
	for rows.Next() {
		var foundID int64
		var storedURL string
		var precision *string
		if err := rows.Scan(&foundID, &storedURL, &precision); err != nil {
			return 0, nil, false, err
		}
		if canonicalMatches(storedURL, canonical) {
			return foundID, precision, true, nil
		}
	}
	if err := rows.Err(); err != nil {
		return 0, nil, false, err
	}
	return 0, nil, false, nil
}

func canonicalLookupPredicate(param int) string {
	return ` OR url LIKE $` + strconv.Itoa(param) + ` ESCAPE '\'`
}

func canonicalLookupPrefixes(canonical string, candidates []string) []string {
	prefixes := []string{}
	seen := map[string]bool{}
	add := func(prefix string) {
		if prefix != "" && !seen[prefix] {
			seen[prefix] = true
			prefixes = append(prefixes, prefix)
		}
	}
	values := append(append([]string(nil), candidates...), canonical)
	for _, value := range values {
		u, err := url.Parse(value)
		if err != nil || u.Scheme == "" || u.Host == "" {
			continue
		}
		path := u.EscapedPath()
		add(u.Scheme + "://" + u.Host + path)
		add(strings.ToUpper(u.Scheme) + "://" + strings.ToUpper(u.Host) + path)
	}
	for _, base := range append([]string(nil), prefixes...) {
		if strings.HasPrefix(base, "https://n.news.naver.com/article/") || strings.HasPrefix(base, "HTTPS://N.NEWS.NAVER.COM/ARTICLE/") {
			add(strings.Replace(base, "/article/", "/mnews/article/", 1))
			add(strings.Replace(base, "/ARTICLE/", "/MNEWS/ARTICLE/", 1))
		}
	}
	return prefixes
}

func likePrefix(value string) string {
	value = strings.ReplaceAll(value, `\`, `\\`)
	value = strings.ReplaceAll(value, `%`, `\%`)
	value = strings.ReplaceAll(value, `_`, `\_`)
	return value + "%"
}

func canonicalMatches(storedURL, wanted string) bool {
	canonical, _, err := CanonicalURL(storedURL)
	return err == nil && canonical == wanted
}

func clipRunes(value string, limit int) string {
	runes := []rune(value)
	if len(runes) > limit {
		return string(runes[:limit])
	}
	return value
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
