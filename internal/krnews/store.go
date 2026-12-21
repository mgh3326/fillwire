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
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PGStore writes only columns granted by AT hk 9626.
type PGStore struct{ pool *pgxpool.Pool }

func NewPGStore(pool *pgxpool.Pool) *PGStore { return &PGStore{pool: pool} }

const relevanceInsertSQL = `INSERT INTO public.symbol_news_relevance (article_id, market, symbol, feed_source, first_seen_at, hints, created_at, updated_at) VALUES ($1,'kr',$2,$3,now() AT TIME ZONE 'UTC',$4,now() AT TIME ZONE 'UTC',now() AT TIME ZONE 'UTC') ON CONFLICT (article_id,market,symbol) DO NOTHING`
const relatedSymbolInsertSQL = `INSERT INTO public.news_article_related_symbols (article_id, market, symbol, display_name, source, matched_term, score, rank, raw, relation_type, relation_evidence, created_at) VALUES ($1,'kr',$2,$3,'kr_symbol_universe_name',$4,NULL,NULL,$5::jsonb,'direct',$6::jsonb,now() AT TIME ZONE 'UTC') ON CONFLICT (article_id,market,symbol,source) DO NOTHING`
const articleInsertSQL = `INSERT INTO public.news_articles
(url, title, source, summary, market, article_published_at, published_at_raw, published_at, published_precision, published_at_reason, provider_article_id, feed_source, first_received_at, scraped_at, created_at, updated_at)
VALUES ($1,$2,$3,$4,'kr',$5::timestamptz AT TIME ZONE 'Asia/Seoul',$6,$5,$7,$8,$9,$10,$11,now() AT TIME ZONE 'UTC',now() AT TIME ZONE 'UTC',now() AT TIME ZONE 'UTC')
ON CONFLICT (url) DO NOTHING RETURNING id`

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
	storedByCanonical := map[string]storedArticle{}
	for _, a := range articles {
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
		incoming := articleFromObservation(a)
		incoming.Title, incoming.Source = title, source
		stored, found := storedByCanonical[canonical]
		inserted := false
		if !found {
			stored, found, err = findCanonical(ctx, tx, canonical, candidates)
			if err != nil {
				return 0, 0, dbErr(err)
			}
		}
		if !found {
			err = tx.QueryRow(ctx, articleInsertSQL, a.URL, title, source, a.Summary, a.PublishedAt, a.PublishedRaw, a.Precision, a.Reason, nullString(a.ProviderArticleID), a.FeedSource, a.ReceivedAt).Scan(&stored.ID)
			if errors.Is(err, pgx.ErrNoRows) {
				stored, found, err = findCanonical(ctx, tx, canonical, candidates)
				if err == nil && !found {
					return 0, 0, errors.New("kr_news: canonical article conflict could not be resolved")
				}
			} else if err == nil {
				added++
				inserted = true
				id := stored.ID
				stored = incoming
				stored.ID = id
			}
		}
		if err != nil {
			return 0, 0, dbErr(err)
		}
		if !inserted {
			relation := relateArticle(stored, incoming, relationMerge)
			if !relation.matches {
				return 0, 0, errors.New("kr_news: canonical article relation changed during upsert")
			}
			query, args := articleUpdateSQL(stored.ID, relation)
			if query != "" {
				if _, err := tx.Exec(ctx, query, args...); err != nil {
					return 0, 0, dbErr(err)
				}
				applyArticleChanges(&stored, relation.changes)
			}
		}
		storedByCanonical[canonical] = stored
		if a.Symbol != nil {
			if commandTagCount, err := tx.Exec(ctx, relevanceInsertSQL, stored.ID, *a.Symbol, a.FeedSource, relevanceHints(*a.Symbol, title, nil)); err != nil {
				return 0, 0, dbErr(err)
			} else {
				links += int(commandTagCount.RowsAffected())
			}
			if a.RelatedName != "" && a.MatchedTerm != "" {
				raw, _ := json.Marshal(map[string]string{"matcher": "kr_symbol_universe_name"})
				evidence, _ := json.Marshal(map[string]string{"kind": "title_or_summary_name_match", "matched_term": clipRunes(a.MatchedTerm, 120)})
				_, err := tx.Exec(ctx, relatedSymbolInsertSQL, stored.ID, *a.Symbol, clipRunes(a.RelatedName, 120), clipRunes(a.MatchedTerm, 120), string(raw), string(evidence))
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

func findCanonical(ctx context.Context, tx pgx.Tx, canonical string, candidates []string) (storedArticle, bool, error) {
	args := []any{candidates}
	query := `SELECT id,url,title,source,summary,published_at_raw,published_at,published_precision,published_at_reason,provider_article_id,feed_source FROM public.news_articles WHERE url=ANY($1)`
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
		return storedArticle{}, false, err
	}
	defer rows.Close()
	for rows.Next() {
		var found storedArticle
		var published pgtype.Timestamptz
		if err := rows.Scan(&found.ID, &found.URL, &found.Title, &found.Source, &found.Summary, &found.PublishedAtRaw, &published, &found.PublishedPrecision, &found.PublishedAtReason, &found.ProviderArticleID, &found.FeedSource); err != nil {
			return storedArticle{}, false, err
		}
		if published.Valid {
			at := published.Time.UTC()
			found.PublishedAt = &at
		}
		if relation := relateArticle(found, storedArticle{URL: canonical}, relationLookup); relation.matches {
			return found, true, nil
		}
	}
	if err := rows.Err(); err != nil {
		return storedArticle{}, false, err
	}
	return storedArticle{}, false, nil
}

func articleUpdateSQL(id int64, relation articleRelation) (string, []any) {
	if !relation.matches || len(relation.changes) == 0 {
		return "", nil
	}
	args := []any{id}
	sets := make([]string, 0, len(relation.changes)+2)
	for _, change := range relation.changes {
		args = append(args, change.value)
		sets = append(sets, change.column+"=$"+strconv.Itoa(len(args)))
	}
	if relation.revisionChanged {
		sets = append(sets, "revised_at=now()")
	}
	sets = append(sets, "updated_at=now() AT TIME ZONE 'UTC'")
	return "UPDATE public.news_articles SET " + strings.Join(sets, ", ") + " WHERE id=$1", args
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
	return relateArticle(storedArticle{URL: storedURL}, storedArticle{URL: wanted}, relationLookup).matches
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
