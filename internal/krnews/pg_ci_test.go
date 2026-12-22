package krnews

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func newsScratchDSN(t *testing.T, dsn, database string) string {
	t.Helper()
	u, err := url.Parse(dsn)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") {
		t.Fatal("the CI DSNs must be postgres:// URLs")
	}
	q := u.Query()
	q.Del("dbname")
	q.Del("database")
	u.RawQuery = q.Encode()
	u.Path = "/" + database
	return u.String()
}

type newsQueryRower interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func onlyNewsDatabase(ctx context.Context, t *testing.T, conn newsQueryRower, want string) {
	t.Helper()
	var current string
	if err := conn.QueryRow(ctx, "SELECT current_database()").Scan(&current); err != nil || current != want {
		t.Fatalf("fixture connection is in database %q, not the scratch database %q (err %v)", current, want, err)
	}
}

// Runs only against the CI job's throwaway PostgreSQL service. It creates a
// scratch database, mirrors the AT hk 9626 writer grants and KR-only guards,
// then exercises PGStore with the non-superuser writer login.
func TestPostgresUpsertAgainstAutoTraderNews(t *testing.T) {
	adminDSN, writerDSN := os.Getenv("KR_NEWS_CI_ADMIN_DSN"), os.Getenv("KR_NEWS_CI_WRITER_DSN")
	if adminDSN == "" || writerDSN == "" {
		t.Skip("requires the isolated PostgreSQL CI service")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	server, err := pgx.Connect(ctx, adminDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close(context.Background())
	database := fmt.Sprintf("kr_news_ci_%d", time.Now().UnixNano())
	quotedDatabase := (pgx.Identifier{database}).Sanitize()
	if _, err := server.Exec(ctx, "CREATE DATABASE "+quotedDatabase); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_, _ = server.Exec(context.Background(), "DROP DATABASE IF EXISTS "+quotedDatabase+" WITH (FORCE)")
	}()

	admin, err := pgx.Connect(ctx, newsScratchDSN(t, adminDSN, database))
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(context.Background())
	onlyNewsDatabase(ctx, t, admin, database)
	var member bool
	if err := admin.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='fillwire_ci')
		AND EXISTS (SELECT 1 FROM pg_roles WHERE rolname='at_marketdata_writer')
		AND pg_has_role('fillwire_ci','at_marketdata_writer','MEMBER')`).Scan(&member); err != nil || !member {
		t.Fatalf("CI must provision fillwire_ci as an at_marketdata_writer member (err %v)", err)
	}

	statements := []string{
		`CREATE TABLE public.news_articles (
			id bigserial PRIMARY KEY,
			url varchar(2048) NOT NULL UNIQUE,
			title varchar(500) NOT NULL,
			source varchar(100), summary text, market varchar(20) NOT NULL DEFAULT 'kr',
			article_published_at timestamp, published_at_raw text, published_offset varchar(6),
			published_at timestamptz, published_precision varchar(10), published_at_reason varchar(40),
			first_received_at timestamptz, revised_at timestamptz, provider_article_id text,
			feed_source varchar(50), scraped_at timestamp NOT NULL, created_at timestamp NOT NULL,
			updated_at timestamp
		)`,
		`CREATE TABLE public.symbol_news_relevance (
			id bigserial PRIMARY KEY, article_id bigint NOT NULL REFERENCES public.news_articles(id),
			market varchar(20) NOT NULL, symbol varchar(20) NOT NULL, feed_source varchar(50),
			status varchar(20) NOT NULL DEFAULT 'pending', first_seen_at timestamp NOT NULL,
			hints jsonb, created_at timestamp NOT NULL, updated_at timestamp NOT NULL,
			UNIQUE (article_id,market,symbol)
		)`,
		`CREATE TABLE public.news_article_related_symbols (
			id bigserial PRIMARY KEY, article_id bigint NOT NULL REFERENCES public.news_articles(id),
			market varchar(20) NOT NULL, symbol varchar(20) NOT NULL, display_name varchar(120) NOT NULL,
			source varchar(50) NOT NULL, matched_term varchar(120) NOT NULL, score double precision,
			rank integer, raw jsonb, relation_type varchar(30), relation_evidence jsonb,
			created_at timestamp NOT NULL, UNIQUE (article_id,market,symbol,source)
		)`,
		`CREATE OR REPLACE FUNCTION public.guard_marketdata_writer_kr_news_article() RETURNS trigger
		LANGUAGE plpgsql AS $$ BEGIN
			IF pg_has_role(current_user, 'at_marketdata_writer', 'MEMBER') AND NEW.market IS DISTINCT FROM 'kr' THEN
				RAISE EXCEPTION 'writer may write only KR news rows';
			END IF;
			RETURN NEW;
		END; $$`,
		`CREATE TRIGGER trg_marketdata_writer_kr_news_article_guard BEFORE INSERT OR UPDATE
		ON public.news_articles FOR EACH ROW EXECUTE FUNCTION public.guard_marketdata_writer_kr_news_article()`,
		`CREATE OR REPLACE FUNCTION public.guard_marketdata_writer_kr_news_link() RETURNS trigger
		LANGUAGE plpgsql AS $$ DECLARE article_market text; BEGIN
			IF pg_has_role(current_user, 'at_marketdata_writer', 'MEMBER') THEN
				SELECT market INTO article_market FROM public.news_articles WHERE id=NEW.article_id;
				IF NEW.market IS DISTINCT FROM 'kr' OR article_market IS DISTINCT FROM NEW.market THEN
					RAISE EXCEPTION 'writer may insert only KR links for KR articles';
				END IF;
			END IF;
			RETURN NEW;
		END; $$`,
		`CREATE TRIGGER trg_marketdata_writer_kr_symbol_news_relevance_guard BEFORE INSERT
		ON public.symbol_news_relevance FOR EACH ROW EXECUTE FUNCTION public.guard_marketdata_writer_kr_news_link()`,
		`CREATE TRIGGER trg_marketdata_writer_kr_related_symbol_guard BEFORE INSERT
		ON public.news_article_related_symbols FOR EACH ROW EXECUTE FUNCTION public.guard_marketdata_writer_kr_news_link()`,
		`GRANT USAGE ON SCHEMA public TO at_marketdata_writer`,
		`GRANT SELECT, INSERT ON public.news_articles TO at_marketdata_writer`,
		`GRANT UPDATE (title,source,summary,article_published_at,published_at_raw,published_offset,published_at,published_precision,published_at_reason,provider_article_id,feed_source,revised_at,updated_at) ON public.news_articles TO at_marketdata_writer`,
		`GRANT SELECT (article_id,market,symbol) ON public.symbol_news_relevance TO at_marketdata_writer`,
		`GRANT INSERT (article_id,market,symbol,feed_source,first_seen_at,hints,created_at,updated_at) ON public.symbol_news_relevance TO at_marketdata_writer`,
		`GRANT SELECT (article_id,market,symbol,source) ON public.news_article_related_symbols TO at_marketdata_writer`,
		`GRANT INSERT (article_id,market,symbol,display_name,source,matched_term,score,rank,raw,relation_type,relation_evidence,created_at) ON public.news_article_related_symbols TO at_marketdata_writer`,
		`GRANT USAGE, SELECT ON SEQUENCE public.news_articles_id_seq TO at_marketdata_writer`,
		`GRANT USAGE ON SEQUENCE public.symbol_news_relevance_id_seq TO at_marketdata_writer`,
		`GRANT USAGE ON SEQUENCE public.news_article_related_symbols_id_seq TO at_marketdata_writer`,
	}
	for _, statement := range statements {
		if _, err := admin.Exec(ctx, statement); err != nil {
			t.Fatalf("fixture %.70q: %v", statement, err)
		}
	}

	writerConfig, err := pgxpool.ParseConfig(newsScratchDSN(t, writerDSN, database))
	if err != nil {
		t.Fatal(err)
	}
	writerConfig.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, "SET TIME ZONE 'Asia/Seoul'")
		return err
	}
	pool, err := pgxpool.NewWithConfig(ctx, writerConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	onlyNewsDatabase(ctx, t, pool, database)
	store := NewPGStore(pool)

	firstReceived := time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC)
	minute := time.Date(2026, 12, 21, 1, 2, 0, 0, time.UTC)
	first := Article{
		URL: "https://n.news.naver.com/mnews/article/001/123?sid=101", Title: "원문 제목",
		Source: strPtr("연합뉴스"), PublishedAt: &minute, PublishedRaw: strPtr("202612211002"),
		Precision: strPtr("minute"), ProviderArticleID: "001:123", FeedSource: ItemFeedSource,
		Symbol: strPtr("005930"), ReceivedAt: firstReceived,
	}
	if added, links, err := store.Upsert(ctx, []Article{first}); err != nil || added != 1 || links != 1 {
		t.Fatalf("first insert added=%d links=%d err=%v", added, links, err)
	}

	// Re-receiving an existing article and inserting a new one share one batch.
	// The old UPDATE argument mismatch rolled both observations back here.
	repoll := first
	repoll.URL = "https://n.news.naver.com/article/001/123?utm_source=feed"
	repoll.ReceivedAt = firstReceived.Add(time.Hour)
	newArticle := Article{URL: "https://n.news.naver.com/article/001/900", Title: "새 기사", FeedSource: AggregateFeedSource, ReceivedAt: firstReceived}
	if added, _, err := store.Upsert(ctx, []Article{repoll, newArticle}); err != nil || added != 1 {
		t.Fatalf("identical repoll plus new article added=%d err=%v", added, err)
	}
	var noOpRevision *time.Time
	if err := admin.QueryRow(ctx, "SELECT revised_at FROM public.news_articles WHERE url=$1", first.URL).Scan(&noOpRevision); err != nil || noOpRevision != nil {
		t.Fatalf("identical repoll revised_at=%v err=%v", noOpRevision, err)
	}

	changed := repoll
	changed.Title = "수정된 제목"
	changed.ProviderArticleID = "001:123-revised"
	if _, _, err := store.Upsert(ctx, []Article{changed}); err != nil {
		t.Fatalf("title update: %v", err)
	}

	second := minute.Add(3 * time.Second)
	promoted := changed
	promoted.URL = "https://n.news.naver.com/article/001/123"
	promoted.PublishedAt = &second
	promoted.PublishedRaw = strPtr("20261221100203")
	promoted.Precision = strPtr("second")
	promoted.FeedSource = AggregateFeedSource
	if _, _, err := store.Upsert(ctx, []Article{promoted}); err != nil {
		t.Fatalf("precision promotion: %v", err)
	}

	var title, precision, feed string
	var provider *string
	var firstAt, published time.Time
	var articlePublished string
	var revised *time.Time
	if err := admin.QueryRow(ctx, `SELECT title,published_precision,feed_source,provider_article_id,
		first_received_at,published_at,article_published_at::text,revised_at FROM public.news_articles
		WHERE url=$1`, first.URL).Scan(&title, &precision, &feed, &provider, &firstAt, &published, &articlePublished, &revised); err != nil {
		t.Fatal(err)
	}
	if title != "수정된 제목" || precision != "second" || feed != AggregateFeedSource || provider == nil || *provider != "001:123-revised" ||
		!firstAt.Equal(firstReceived) || !published.Equal(second) || articlePublished != "2026-12-21 10:02:00" || revised == nil {
		t.Fatalf("stored title=%q precision=%q feed=%q provider=%v first=%v published=%v article_published=%v revised=%v", title, precision, feed, provider, firstAt, published, articlePublished, revised)
	}

	// A prefix candidate with a longer article ID must remain a separate row.
	longer := Article{URL: "https://n.news.naver.com/article/001/3210", Title: "긴 ID", FeedSource: ItemFeedSource, ReceivedAt: firstReceived}
	shorter := Article{URL: "https://n.news.naver.com/article/001/321", Title: "짧은 ID", FeedSource: ItemFeedSource, ReceivedAt: firstReceived}
	if _, _, err := store.Upsert(ctx, []Article{longer, shorter}); err != nil {
		t.Fatalf("article-ID prefix variants: %v", err)
	}
	var collisionRows int
	if err := admin.QueryRow(ctx, `SELECT count(*) FROM public.news_articles WHERE url IN ($1,$2)`, longer.URL, shorter.URL).Scan(&collisionRows); err != nil || collisionRows != 2 {
		t.Fatalf("article-ID prefix variants rows=%d err=%v", collisionRows, err)
	}

	// Aggregate fan-out stores one article and both relevance links.
	fanoutA := Article{URL: "https://n.news.naver.com/article/001/777", Title: "공통 기사", FeedSource: AggregateFeedSource, Symbol: strPtr("005930"), ReceivedAt: firstReceived}
	fanoutB := fanoutA
	fanoutB.Symbol = strPtr("000660")
	if added, links, err := store.Upsert(ctx, []Article{fanoutA, fanoutB}); err != nil || added != 1 || links != 2 {
		t.Fatalf("two-symbol fan-out added=%d links=%d err=%v", added, links, err)
	}

	clipped := Article{URL: "https://n.news.naver.com/article/001/778", Title: strings.Repeat("가", 501), FeedSource: AggregateFeedSource, ReceivedAt: firstReceived}
	if _, _, err := store.Upsert(ctx, []Article{clipped}); err != nil {
		t.Fatalf("501-character title: %v", err)
	}
	var titleRunes int
	if err := admin.QueryRow(ctx, "SELECT char_length(title) FROM public.news_articles WHERE url=$1", clipped.URL).Scan(&titleRunes); err != nil || titleRunes != 500 {
		t.Fatalf("stored title length=%d err=%v", titleRunes, err)
	}
}

func TestPostgresCompareLoadsStatusAndUTCReceiptTimes(t *testing.T) {
	adminDSN := os.Getenv("KR_NEWS_CI_ADMIN_DSN")
	if adminDSN == "" {
		t.Skip("requires the isolated PostgreSQL CI service")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	server, err := pgx.Connect(ctx, adminDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close(context.Background())
	database := fmt.Sprintf("kr_news_compare_ci_%d", time.Now().UnixNano())
	quotedDatabase := (pgx.Identifier{database}).Sanitize()
	if _, err := server.Exec(ctx, "CREATE DATABASE "+quotedDatabase); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_, _ = server.Exec(context.Background(), "DROP DATABASE IF EXISTS "+quotedDatabase+" WITH (FORCE)")
	}()

	config, err := pgxpool.ParseConfig(newsScratchDSN(t, adminDSN, database))
	if err != nil {
		t.Fatal(err)
	}
	config.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, "SET TIME ZONE 'Asia/Seoul'")
		return err
	}
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	statements := []string{
		`CREATE TABLE public.news_articles (
			id bigserial PRIMARY KEY, url text NOT NULL UNIQUE, title text NOT NULL,
			source text, summary text, market text NOT NULL, article_published_at timestamp,
			published_at_raw text, published_at timestamptz, published_precision text,
			published_at_reason text, provider_article_id text, feed_source text,
			first_received_at timestamptz
		)`,
		`CREATE TABLE public.symbol_news_relevance (
			id bigserial PRIMARY KEY, article_id bigint NOT NULL, market text NOT NULL,
			symbol text NOT NULL, feed_source text, status text NOT NULL,
			first_seen_at timestamp NOT NULL, hints jsonb
		)`,
		`CREATE TABLE public.news_article_related_symbols (
			id bigserial PRIMARY KEY, article_id bigint NOT NULL, market text NOT NULL,
			symbol text NOT NULL, display_name text, source text NOT NULL,
			matched_term text, relation_type text, score double precision, rank integer,
			raw jsonb, relation_evidence jsonb
		)`,
	}
	for _, statement := range statements {
		if _, err := pool.Exec(ctx, statement); err != nil {
			t.Fatalf("fixture %.70q: %v", statement, err)
		}
	}
	articleURL := "https://n.news.naver.com/article/001/123"
	firstReceived := time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC)
	firstSeen := time.Date(2026, 12, 21, 1, 2, 3, 456000000, time.UTC)
	firstSeenUTCWall := "2026-12-21 01:02:03.456"
	if _, err := pool.Exec(ctx, `INSERT INTO public.news_articles
		(url,title,market,feed_source,first_received_at) VALUES ($1,'기사','kr','naver_item_news',$2)`, articleURL, firstReceived); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO public.symbol_news_relevance
		(article_id,market,symbol,feed_source,status,first_seen_at,hints)
		SELECT id,'kr','005930','naver_item_news','confirmed',$2::timestamp,'{}'::jsonb
		FROM public.news_articles WHERE url=$1`, articleURL, firstSeenUTCWall); err != nil {
		t.Fatal(err)
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	rows, err := loadSnapshot(ctx, tx, []string{articleURL})
	if err != nil {
		t.Fatalf("load snapshot with UTC wall timestamps: %v", err)
	}
	row, ok := rows[articleURL]
	if !ok || row.Received == nil || !row.Received.Equal(firstReceived) || len(row.Links) != 1 || row.Links[0].Status != "confirmed" || row.Links[0].FirstSeen == nil || !row.Links[0].FirstSeen.Equal(firstSeen) {
		t.Fatalf("snapshot received=%v links=%+v", row.Received, row.Links)
	}

	otherPool, err := pgxpool.New(ctx, newsScratchDSN(t, adminDSN, database))
	if err != nil {
		t.Fatal(err)
	}
	defer otherPool.Close()
	if err := EnsureDistinctDatabases(ctx, pool, otherPool); !errors.Is(err, ErrSameDatabase) {
		t.Fatalf("same database pool check error=%v", err)
	}
	connA, err := pgx.Connect(ctx, newsScratchDSN(t, adminDSN, database))
	if err != nil {
		t.Fatal(err)
	}
	defer connA.Close(context.Background())
	connB, err := pgx.Connect(ctx, newsScratchDSN(t, adminDSN, database))
	if err != nil {
		t.Fatal(err)
	}
	defer connB.Close(context.Background())
	if err := EnsureDistinctConnections(ctx, connA, connB); !errors.Is(err, ErrSameDatabase) {
		t.Fatalf("same database connection check error=%v", err)
	}
}
