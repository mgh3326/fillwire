package krnews

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"strconv"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PGStore writes only columns granted by AT hk 9626.
type PGStore struct{ pool *pgxpool.Pool }

func NewPGStore(pool *pgxpool.Pool) *PGStore { return &PGStore{pool: pool} }

const relevanceInsertSQL = `INSERT INTO public.symbol_news_relevance (article_id, market, symbol, feed_source, first_seen_at, hints, created_at, updated_at) VALUES ($1,'kr',$2,$3,now(),$4,now(),now()) ON CONFLICT (article_id,market,symbol) DO NOTHING`
const relatedSymbolInsertSQL = `INSERT INTO public.news_article_related_symbols (article_id, market, symbol, display_name, source, matched_term, score, rank, raw, relation_type, relation_evidence, created_at) VALUES ($1,'kr',$2,$3,'kr_symbol_universe_name',$4,NULL,NULL,$5::jsonb,'direct',$6::jsonb,now()) ON CONFLICT (article_id,market,symbol,source) DO NOTHING`
const precisionUpgradeGuard = `title IS DISTINCT FROM $2 OR source IS DISTINCT FROM COALESCE($3,source) OR summary IS DISTINCT FROM COALESCE($4,summary) OR published_at_raw IS DISTINCT FROM COALESCE($6,published_at_raw) OR published_at IS DISTINCT FROM COALESCE($5,published_at) OR published_precision IS DISTINCT FROM COALESCE($7,published_precision)`
const precisionUpgradeNoPromotionGuard = precisionUpgradeGuard
const fillMissingGuard = `title IS DISTINCT FROM $2 OR source IS DISTINCT FROM COALESCE($3,source) OR summary IS DISTINCT FROM COALESCE($4,summary) OR published_at_raw IS DISTINCT FROM COALESCE(published_at_raw,$6) OR published_at IS DISTINCT FROM COALESCE(published_at,$5) OR published_precision IS DISTINCT FROM COALESCE(published_precision,$7)`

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
	articleIDs := map[string]int64{}
	precisionByCanonical := map[string]*string{}
	for _, a := range articles {
		var id int64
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
		id, priorPrecision, found := articleIDs[canonical], precisionByCanonical[canonical], false
		cached := id != 0
		if id != 0 {
			found = true
		} else {
			id, priorPrecision, found, err = findCanonical(ctx, tx, canonical, candidates)
			if err != nil {
				return 0, 0, dbErr(err)
			}
		}
		if !found {
			err = tx.QueryRow(ctx, `INSERT INTO public.news_articles
(url, title, source, summary, market, article_published_at, published_at_raw, published_at, published_precision, published_at_reason, provider_article_id, feed_source, first_received_at, scraped_at, created_at, updated_at)
VALUES ($1,$2,$3,$4,'kr',$5::timestamptz AT TIME ZONE 'Asia/Seoul',$6,$5,$7,$8,$9,$10,$11,now(),now(),now())
				ON CONFLICT (url) DO NOTHING RETURNING id`, a.URL, title, source, a.Summary, a.PublishedAt, a.PublishedRaw, a.Precision, a.Reason, nullString(a.ProviderArticleID), a.FeedSource, a.ReceivedAt).Scan(&id)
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
		if found && !cached && a.ProviderArticleID != "" {
			if _, err := tx.Exec(ctx, `UPDATE public.news_articles SET provider_article_id=$2, updated_at=now() WHERE id=$1 AND provider_article_id IS DISTINCT FROM $2`, id, a.ProviderArticleID); err != nil {
				return 0, 0, dbErr(err)
			}
		}
		articleIDs[canonical] = id
		precisionByCanonical[canonical] = priorPrecision
		if found && !cached {
			if precisionRank(a.Precision) > precisionRank(priorPrecision) {
				if a.FeedSource == AggregateFeedSource && a.Precision != nil && *a.Precision == "second" && a.PublishedAt != nil {
					query := `UPDATE public.news_articles SET title=$2, source=COALESCE($3,source), summary=COALESCE($4,summary), published_at_raw=COALESCE($6,published_at_raw), published_at=COALESCE($5,published_at), published_precision=COALESCE($7,published_precision), feed_source=$10, revised_at=now(), updated_at=now() WHERE id=$1 AND (` + precisionUpgradeGuard + `)`
					_, err = tx.Exec(ctx, query, id, title, source, a.Summary, a.PublishedAt, a.PublishedRaw, a.Precision, a.Reason, nullString(a.ProviderArticleID), a.FeedSource)
				} else {
					query := `UPDATE public.news_articles SET title=$2, source=COALESCE($3,source), summary=COALESCE($4,summary), published_at_raw=COALESCE($6,published_at_raw), published_at=COALESCE($5,published_at), published_precision=COALESCE($7,published_precision), revised_at=now(), updated_at=now() WHERE id=$1 AND (` + precisionUpgradeNoPromotionGuard + `)`
					_, err = tx.Exec(ctx, query, id, title, source, a.Summary, a.PublishedAt, a.PublishedRaw, a.Precision, a.Reason, nullString(a.ProviderArticleID))
				}
			} else {
				query := `UPDATE public.news_articles SET title=$2, source=COALESCE($3,source), summary=COALESCE($4,summary), published_at_raw=COALESCE(published_at_raw,$6), published_at=COALESCE(published_at,$5), published_precision=COALESCE(published_precision,$7), revised_at=now(), updated_at=now() WHERE id=$1 AND (` + fillMissingGuard + `)`
				_, err = tx.Exec(ctx, query, id, title, source, a.Summary, a.PublishedAt, a.PublishedRaw, a.Precision, a.Reason, nullString(a.ProviderArticleID))
			}
			if err != nil {
				return 0, 0, dbErr(err)
			}
		}
		if a.Symbol != nil {
			if commandTagCount, err := tx.Exec(ctx, relevanceInsertSQL, id, *a.Symbol, a.FeedSource, relevanceHints(*a.Symbol, title, nil)); err != nil {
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
	for _, prefix := range canonicalLookupPrefixes(canonical) {
		upper, ok := prefixUpperBound(prefix)
		if !ok {
			continue
		}
		args = append(args, prefix, upper)
		query += canonicalRangePredicate(len(args) - 1)
	}
	query += ` ORDER BY id`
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

func canonicalRangePredicate(lowerParam int) string {
	return ` OR (url COLLATE "C" >= $` + strconv.Itoa(lowerParam) + ` AND url COLLATE "C" < $` + strconv.Itoa(lowerParam+1) + `)`
}

func canonicalLookupPrefixes(canonical string) []string {
	u, err := url.Parse(canonical)
	if err != nil || u.Hostname() != "n.news.naver.com" {
		return nil
	}
	match := canonicalPath.FindStringSubmatch(u.EscapedPath())
	if len(match) != 3 {
		return nil
	}
	base := "https://n.news.naver.com/article/" + match[1] + "/" + match[2]
	return []string{base, "https://n.news.naver.com/mnews/article/" + match[1] + "/" + match[2]}
}

func prefixUpperBound(prefix string) (string, bool) {
	bytes := []byte(prefix)
	for i := len(bytes) - 1; i >= 0; i-- {
		if bytes[i] < 0xff {
			bytes[i]++
			return string(bytes[:i+1]), true
		}
	}
	return "", false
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
