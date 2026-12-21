package cryptonotices

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func pgScratchDSN(t *testing.T, dsn, database string) string {
	t.Helper()
	u, err := url.Parse(dsn)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") {
		t.Fatal("CRYPTO_NOTICES_CI_ADMIN_DSN must be a postgres:// URL")
	}
	q := u.Query()
	q.Del("dbname")
	q.Del("database")
	u.RawQuery = q.Encode()
	u.Path = "/" + database
	return u.String()
}

func setupMarketEventScratch(t *testing.T, ctx context.Context, admin *pgx.Conn, grantsOnlyInsert bool) (string, string, func()) {
	t.Helper()
	database := fmt.Sprintf("crypto_notices_ci_%d", time.Now().UnixNano())
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+database); err != nil {
		t.Fatal(err)
	}
	cleanup := func() {
		_, _ = admin.Exec(context.Background(), "DROP DATABASE IF EXISTS "+database+" WITH (FORCE)")
	}
	dsn := pgScratchDSN(t, os.Getenv("CRYPTO_NOTICES_CI_ADMIN_DSN"), database)
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		cleanup()
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	for _, file := range []string{"market_events.sql", "market_event_revisions.sql"} {
		if _, err := conn.Exec(ctx, string(readFixture(t, file))); err != nil {
			cleanup()
			t.Fatalf("%s: %v", file, err)
		}
	}
	statements := []string{
		`CREATE TABLE public.upbit_symbol_universe (base_currency text NOT NULL, is_active boolean NOT NULL DEFAULT true)`,
		`INSERT INTO public.upbit_symbol_universe (base_currency) VALUES ('STABLE')`,
		`GRANT USAGE ON SCHEMA public TO at_marketdata_writer`,
		`GRANT SELECT, INSERT ON public.market_events TO at_marketdata_writer`,
		`GRANT USAGE ON SEQUENCE public.market_events_id_seq TO at_marketdata_writer`,
		`GRANT SELECT ON public.upbit_symbol_universe TO at_marketdata_writer`,
	}
	if !grantsOnlyInsert {
		statements = append(statements,
			`GRANT UPDATE (title, event_date, symbol, release_time_utc, release_time_local, source_timezone, time_hint, status, source_url, raw_payload_json, fetched_at, provider_created_at, provider_created_raw, provider_updated_at, provider_updated_raw, updated_at) ON public.market_events TO at_marketdata_writer`,
			`GRANT SELECT, INSERT ON public.market_event_revisions TO at_marketdata_writer`,
			`GRANT USAGE ON SEQUENCE public.market_event_revisions_id_seq TO at_marketdata_writer`,
		)
	}
	for _, statement := range statements {
		if _, err := conn.Exec(ctx, statement); err != nil {
			cleanup()
			t.Fatalf("%s: %v", statement, err)
		}
	}
	return dsn, database, cleanup
}

func TestPostgresCryptoNoticesAgainstAutoTraderTables(t *testing.T) {
	adminDSN, writerDSN := os.Getenv("CRYPTO_NOTICES_CI_ADMIN_DSN"), os.Getenv("CRYPTO_NOTICES_CI_WRITER_DSN")
	if adminDSN == "" || writerDSN == "" {
		t.Skip("requires the isolated PostgreSQL CI service")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	admin, err := pgx.Connect(ctx, adminDSN)
	if err != nil {
		t.Fatal("could not connect to CI Postgres")
	}
	defer admin.Close(ctx)
	scratchDSN, database, cleanup := setupMarketEventScratch(t, ctx, admin, false)
	defer cleanup()
	adminScratch, err := pgx.Connect(ctx, scratchDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer adminScratch.Close(ctx)
	writerScratchDSN := pgScratchDSN(t, writerDSN, database)

	store, err := OpenPG(ctx, writerScratchDSN, DefaultRole)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	upbitRow := upbitFixtureRow(t)
	bithumbRow := bithumbFixtureRow(t)
	fetcher := func(upbit map[string]any, bithumb map[string]any) *fakeFetcher {
		return &fakeFetcher{
			upbitPages:  map[int]UpbitPage{1: {Notices: []map[string]any{upbit}, TotalPages: 1}},
			bithumbRows: []map[string]any{bithumb}, bithumbTickers: map[string]bool{"STABLE": true},
		}
	}
	src := NewSource(fetcher(upbitRow, bithumbRow), store, 1, fixedClock(received), nil)
	_, summary, err := src.Poll(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	reports := providerReports(t, summary)
	if reports[UpbitSource].Inserted != 1 || reports[BithumbSource].Inserted != 1 {
		t.Fatalf("first report %+v", reports)
	}

	var title, eventDate, localText, sourceURL, createdRaw, updatedRaw, kind, categoryRaw string
	var symbol string
	var created, updated, first time.Time
	err = adminScratch.QueryRow(ctx, `
SELECT title, symbol, event_date::text, release_time_local::text, source_url,
       provider_created_at, provider_created_raw, provider_updated_at, provider_updated_raw,
       first_received_at, raw_payload_json->>'notice_kind', raw_payload_json#>>'{categories,0}'
FROM public.market_events
WHERE source = 'upbit_notice' AND source_event_id = '88001' AND category = 'crypto_exchange_notice' AND market = 'crypto'`).
		Scan(&title, &symbol, &eventDate, &localText, &sourceURL, &created, &createdRaw, &updated, &updatedRaw, &first, &kind, &categoryRaw)
	if err != nil {
		t.Fatal(err)
	}
	if title != "스테이블(STABLE) 신규 거래지원 안내" || symbol != "STABLE" || eventDate != "2026-11-26" ||
		localText != "2026-11-26 10:00:00" || sourceURL != "https://upbit.com/service_center/notice?id=88001" ||
		createdRaw != "2026-11-26T10:00:00+09:00" || updatedRaw != "2026-11-26T10:05:00+09:00" ||
		!created.Equal(time.Date(2026, 11, 26, 1, 0, 0, 0, time.UTC)) ||
		!updated.Equal(time.Date(2026, 11, 26, 1, 5, 0, 0, time.UTC)) ||
		!first.Equal(received) || kind != "listing" || categoryRaw != "거래" {
		t.Fatalf("stored upbit row %q %q %q %q %q %q %q %v %v %q %q", title, symbol, eventDate, localText,
			sourceURL, createdRaw, updatedRaw, created, updated, kind, categoryRaw)
	}
	var revSeq int
	var hash string
	err = adminScratch.QueryRow(ctx, `
SELECT revision_seq, content_hash FROM public.market_event_revisions
WHERE source = 'upbit_notice' AND source_event_id = '88001' ORDER BY revision_seq DESC LIMIT 1`).Scan(&revSeq, &hash)
	if err != nil || revSeq != 1 || hash != "5ff1d6d1f3efc5f3cbe3b60e4cd2a77ce63eed872156989f11dbe2d5ff17f982" {
		t.Fatalf("revision %d %s %v", revSeq, hash, err)
	}

	// Unchanged rerun at a later receipt clock appends nothing and preserves first_received_at.
	later := received.Add(time.Hour)
	rerun := NewSource(fetcher(upbitRow, bithumbRow), store, 1, fixedClock(later), nil)
	_, summary, err = rerun.Poll(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if reports = providerReports(t, summary); reports[UpbitSource].Inserted != 0 || reports[UpbitSource].Revised != 0 {
		t.Fatalf("rerun report %+v", reports)
	}
	var count int
	if err := adminScratch.QueryRow(ctx, `SELECT count(*) FROM public.market_event_revisions WHERE source = 'upbit_notice'`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("rerun revisions %d %v", count, err)
	}
	if err := adminScratch.QueryRow(ctx, `SELECT first_received_at FROM public.market_events WHERE source = 'upbit_notice' AND source_event_id = '88001'`).Scan(&first); err != nil || !first.Equal(received) {
		t.Fatalf("first_received_at changed: %v %v", first, err)
	}

	// Modified provider record appends revision 2 and updates the current row.
	modified := cloneRow(bithumbRow)
	modified["modified_at"] = "2026-11-26 10:10:00"
	revisedSrc := NewSource(fetcher(upbitRow, modified), store, 1, fixedClock(later), nil)
	_, summary, err = revisedSrc.Poll(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if reports = providerReports(t, summary); reports[BithumbSource].Revised != 1 {
		t.Fatalf("revised report %+v", reports)
	}
	if err := adminScratch.QueryRow(ctx, `SELECT count(*) FROM public.market_event_revisions WHERE source = 'bithumb_notice' AND source_event_id = '23001'`).Scan(&count); err != nil || count != 2 {
		t.Fatalf("bithumb revisions %d %v", count, err)
	}
	if err := adminScratch.QueryRow(ctx, `SELECT provider_updated_raw, first_received_at FROM public.market_events WHERE source = 'bithumb_notice' AND source_event_id = '23001'`).Scan(&updatedRaw, &first); err != nil ||
		updatedRaw != "2026-11-26 10:10:00" || !first.Equal(received) {
		t.Fatalf("updated event %q %v %v", updatedRaw, first, err)
	}

	// An older observation cannot overwrite the newer revision.
	staleRow := cloneRow(bithumbRow)
	staleRow["modified_at"] = "2026-11-26 10:20:00"
	staleSrc := NewSource(fetcher(upbitRow, staleRow), store, 1, fixedClock(received.Add(-time.Minute)), nil)
	_, summary, err = staleSrc.Poll(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if reports = providerReports(t, summary); reports[BithumbSource].StaleObservations != 1 {
		t.Fatalf("stale report %+v", reports)
	}
	if err := adminScratch.QueryRow(ctx, `SELECT count(*) FROM public.market_event_revisions WHERE source = 'bithumb_notice' AND source_event_id = '23001'`).Scan(&count); err != nil || count != 2 {
		t.Fatalf("stale appended revision %d %v", count, err)
	}

	// A revised title with an unresolved ticker keeps the stored symbol.
	keepRow := cloneRow(bithumbRow)
	keepRow["title"] = "안내 (MISSING) 거래소 공지"
	keepRow["modified_at"] = "2026-11-26 10:30:00"
	keepSrc := NewSource(fetcher(upbitRow, keepRow), store, 1, fixedClock(received.Add(2*time.Hour)), nil)
	if _, _, err := keepSrc.Poll(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	if err := adminScratch.QueryRow(ctx, `SELECT symbol FROM public.market_events WHERE source = 'bithumb_notice' AND source_event_id = '23001'`).Scan(&symbol); err != nil || symbol != "STABLE" {
		t.Fatalf("unresolved ticker cleared symbol: %q %v", symbol, err)
	}

	// A revised title with no ticker clears the stored symbol.
	clearRow := cloneRow(bithumbRow)
	clearRow["title"] = "거래소 안내문 수정"
	clearRow["modified_at"] = "2026-11-26 10:40:00"
	clearSrc := NewSource(fetcher(upbitRow, clearRow), store, 1, fixedClock(received.Add(3*time.Hour)), nil)
	if _, _, err := clearSrc.Poll(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	if err := adminScratch.QueryRow(ctx, `SELECT COALESCE(symbol, '<NULL>') FROM public.market_events WHERE source = 'bithumb_notice' AND source_event_id = '23001'`).Scan(&symbol); err != nil || symbol != "<NULL>" {
		t.Fatalf("symbol not cleared: %q %v", symbol, err)
	}

	// The compare loader reads both rows and their revisions and reports parity.
	acquired, err := store.Pool().Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer acquired.Release()
	rows, err := LoadWindow(ctx, acquired.Conn(), []string{UpbitSource, BithumbSource}, Category, Market,
		Window{From: received.Add(-time.Hour), To: received.Add(24 * time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 {
		t.Fatalf("loaded rows %d", len(rows))
	}
	if report := Compare(rows, rows); !report.Parity {
		t.Fatalf("self compare not parity: %+v", report)
	}
	if report := Compare(rows, nil); report.Parity || len(report.PythonOnly) != 2 {
		t.Fatalf("empty candidate compare: %+v", report)
	}
}

func TestPostgresCryptoNoticesMissingWriterGrantsFailClosed(t *testing.T) {
	adminDSN, writerDSN := os.Getenv("CRYPTO_NOTICES_CI_ADMIN_DSN"), os.Getenv("CRYPTO_NOTICES_CI_WRITER_DSN")
	if adminDSN == "" || writerDSN == "" {
		t.Skip("requires the isolated PostgreSQL CI service")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	admin, err := pgx.Connect(ctx, adminDSN)
	if err != nil {
		t.Fatal("could not connect to CI Postgres")
	}
	defer admin.Close(ctx)
	scratchDSN, database, cleanup := setupMarketEventScratch(t, ctx, admin, true)
	defer cleanup()
	adminScratch, err := pgx.Connect(ctx, scratchDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer adminScratch.Close(ctx)
	writerScratchDSN := pgScratchDSN(t, writerDSN, database)
	store, err := OpenPG(ctx, writerScratchDSN, DefaultRole)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	fetcher := &fakeFetcher{
		upbitPages:  map[int]UpbitPage{1: {Notices: []map[string]any{upbitFixtureRow(t)}, TotalPages: 1}},
		bithumbRows: []map[string]any{bithumbFixtureRow(t)}, bithumbTickers: map[string]bool{"STABLE": true},
	}
	src := NewSource(fetcher, store, 1, fixedClock(received), nil)
	_, summary, err := src.Poll(context.Background(), nil)
	if err == nil {
		t.Fatal("write succeeded without revisions/UPDATE grants")
	}
	reports := providerReports(t, summary)
	if reports[UpbitSource].Error == nil || *reports[UpbitSource].Error != KindStore || reports[UpbitSource].Inserted != 0 {
		t.Fatalf("upbit report %+v", reports[UpbitSource])
	}
	var events, revisions int
	if err := adminScratch.QueryRow(ctx, `SELECT count(*) FROM public.market_events`).Scan(&events); err != nil {
		t.Fatal(err)
	}
	if err := adminScratch.QueryRow(ctx, `SELECT count(*) FROM public.market_event_revisions`).Scan(&revisions); err != nil {
		t.Fatal(err)
	}
	if events != 0 || revisions != 0 {
		t.Fatalf("partial rows written without grants: events=%d revisions=%d", events, revisions)
	}
}
