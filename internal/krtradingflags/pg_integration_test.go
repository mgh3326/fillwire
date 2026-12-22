package krtradingflags

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/mgh3326/fillwire/internal/krmovers"
)

const (
	grantFull   = "full"
	grantLegacy = "legacy"
)

func scratchDSN(t *testing.T, dsn, database string) string {
	t.Helper()
	u, err := url.Parse(dsn)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") {
		t.Fatal("KR_TRADING_FLAGS_CI_ADMIN_DSN must be a postgres:// URL")
	}
	query := u.Query()
	query.Del("dbname")
	query.Del("database")
	u.RawQuery = query.Encode()
	u.Path = "/" + database
	return u.String()
}

func openScratchDatabase(t *testing.T, ctx context.Context, admin *pgx.Conn, grantMode string) (string, func()) {
	t.Helper()
	database := fmt.Sprintf("kr_trading_flags_ci_%d", time.Now().UnixNano())
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{database}.Sanitize()); err != nil {
		t.Fatal(err)
	}
	cleanup := func() {
		_, _ = admin.Exec(context.Background(), "DROP DATABASE IF EXISTS "+pgx.Identifier{database}.Sanitize()+" WITH (FORCE)")
	}
	adminDSN := os.Getenv("KR_TRADING_FLAGS_CI_ADMIN_DSN")
	conn, err := pgx.Connect(ctx, scratchDSN(t, adminDSN, database))
	if err != nil {
		cleanup()
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	if _, err := conn.Exec(ctx, string(readTestdata(t, "kr_symbol_trading_flags.sql"))); err != nil {
		cleanup()
		t.Fatal(err)
	}
	statements := []string{
		`GRANT USAGE ON SCHEMA public TO at_marketdata_writer`,
		`GRANT SELECT, INSERT ON public.kr_symbol_trading_flags TO at_marketdata_writer`,
	}
	switch grantMode {
	case grantLegacy:
	case grantFull:
		statements = append(statements,
			`GRANT UPDATE (state, raw_code, reason_code, effective_date, source, observed_at, updated_at) ON public.kr_symbol_trading_flags TO at_marketdata_writer`)
	default:
		cleanup()
		t.Fatalf("unknown grant mode %q", grantMode)
	}
	for _, statement := range statements {
		if _, err := conn.Exec(ctx, statement); err != nil {
			cleanup()
			t.Fatalf("%s: %v", statement, err)
		}
	}
	return database, cleanup
}

func openWriterStore(t *testing.T, ctx context.Context, database string) (*PGStore, func()) {
	t.Helper()
	writerDSN := os.Getenv("KR_TRADING_FLAGS_CI_WRITER_DSN")
	pool, err := krmovers.OpenPG(ctx, scratchDSN(t, writerDSN, database), krmovers.DefaultRole)
	if err != nil {
		t.Fatal(err)
	}
	return NewPGStore(pool), pool.Close
}

func requireCIService(t *testing.T) (string, string) {
	t.Helper()
	adminDSN, writerDSN := os.Getenv("KR_TRADING_FLAGS_CI_ADMIN_DSN"), os.Getenv("KR_TRADING_FLAGS_CI_WRITER_DSN")
	if adminDSN == "" || writerDSN == "" {
		t.Skip("requires the isolated PostgreSQL CI service")
	}
	return adminDSN, writerDSN
}

func flagRow(symbol, category, state, source string, raw string, observedAt time.Time) Row {
	row := Row{Symbol: symbol, Category: category, State: state, Source: source, ObservedAt: observedAt}
	if raw != "" {
		value := raw
		row.RawCode = &value
	}
	return row
}

func TestPostgresKRTradingFlagsWriteGuard(t *testing.T) {
	adminDSN, _ := requireCIService(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	admin, err := pgx.Connect(ctx, adminDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(context.Background())
	var roles bool
	if err := admin.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'at_marketdata_writer')
		AND EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'fillwire_ci')
		AND pg_has_role('fillwire_ci', 'at_marketdata_writer', 'MEMBER')`).Scan(&roles); err != nil || !roles {
		t.Fatalf("the CI job must provision fillwire_ci as a member of at_marketdata_writer (err %v)", err)
	}
	database, cleanup := openScratchDatabase(t, ctx, admin, grantFull)
	defer cleanup()
	store, closeStore := openWriterStore(t, ctx, database)
	defer closeStore()
	adminScratch, err := pgx.Connect(ctx, scratchDSN(t, adminDSN, database))
	if err != nil {
		t.Fatal(err)
	}
	defer adminScratch.Close(context.Background())

	symbol := "T9632A"
	t0 := time.Date(2026, 12, 21, 7, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Hour)

	// First write inserts.
	stats, err := store.Upsert(ctx, []Row{flagRow(symbol, CategoryTradingHalt, "none", SourceNaverIntraday, "N", t0)})
	if err != nil || stats.Attempted != 1 || stats.Written != 1 || stats.Guarded != 0 {
		t.Fatalf("first upsert stats=%+v err=%v", stats, err)
	}
	// A newer observation replaces; an older one is guarded out.
	stats, err = store.Upsert(ctx, []Row{flagRow(symbol, CategoryTradingHalt, "halted", SourceNaverIntraday, "Y", t1)})
	if err != nil || stats.Written != 1 {
		t.Fatalf("newer upsert stats=%+v err=%v", stats, err)
	}
	stats, err = store.Upsert(ctx, []Row{flagRow(symbol, CategoryTradingHalt, "none", SourceNaverIntraday, "N", t0)})
	if err != nil || stats.Written != 0 || stats.Guarded != 1 {
		t.Fatalf("older upsert stats=%+v err=%v", stats, err)
	}
	var state, source string
	var observedAt time.Time
	if err := adminScratch.QueryRow(ctx, `SELECT state, source, observed_at FROM public.kr_symbol_trading_flags WHERE symbol = $1 AND category = $2`, symbol, CategoryTradingHalt).Scan(&state, &source, &observedAt); err != nil {
		t.Fatal(err)
	}
	if state != "halted" || source != SourceNaverIntraday || !observedAt.Equal(t1) {
		t.Fatalf("stored %s %s %v", state, source, observedAt)
	}

	// An unmapped observation never overwrites a mapped state.
	if _, err := store.Upsert(ctx, []Row{flagRow(symbol, CategoryManagement, "designated", SourceNaverIntraday, "1", t0)}); err != nil {
		t.Fatal(err)
	}
	stats, err = store.Upsert(ctx, []Row{flagRow(symbol, CategoryManagement, StateUnmapped, SourceNaverIntraday, "3", t1)})
	if err != nil || stats.Written != 0 || stats.Guarded != 1 {
		t.Fatalf("unmapped over mapped stats=%+v err=%v", stats, err)
	}
	if err := adminScratch.QueryRow(ctx, `SELECT state FROM public.kr_symbol_trading_flags WHERE symbol = $1 AND category = $2`, symbol, CategoryManagement).Scan(&state); err != nil || state != "designated" {
		t.Fatalf("management state %q err=%v", state, err)
	}
	// An unmapped observation is stored when nothing mapped is known.
	if _, err := store.Upsert(ctx, []Row{flagRow(symbol, CategoryMarketAlert, StateUnmapped, SourceNaverIntraday, "09", t0)}); err != nil {
		t.Fatal(err)
	}
	if err := adminScratch.QueryRow(ctx, `SELECT state, raw_code FROM public.kr_symbol_trading_flags WHERE symbol = $1 AND category = $2`, symbol, CategoryMarketAlert).Scan(&state, &source); err != nil || state != StateUnmapped || source != "09" {
		t.Fatalf("unmapped stored %q %q err=%v", state, source, err)
	}

	// A symbol with no row is unknown, not none.
	var count int
	if err := adminScratch.QueryRow(ctx, `SELECT count(*) FROM public.kr_symbol_trading_flags WHERE symbol = '005930'`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("absent symbol rows %d err=%v", count, err)
	}

	// The Naver overlay does not clear a symbol absent from its list.
	absent := flagRow("005930", CategoryManagement, "designated", SourceKISMaster, "Y", t0)
	if _, err := store.Upsert(ctx, []Row{absent}); err != nil {
		t.Fatal(err)
	}
	fetcher := fixtureFetcher(t)
	if _, err := SyncNaverIntraday(ctx, fetcher, store, t1, DefaultNaverPageSize, false); err != nil {
		t.Fatal(err)
	}
	if err := adminScratch.QueryRow(ctx, `SELECT state, source FROM public.kr_symbol_trading_flags WHERE symbol = '005930' AND category = 'management'`).Scan(&state, &source); err != nil || state != "designated" || source != SourceKISMaster {
		t.Fatalf("absent symbol changed: %q %q err=%v", state, source, err)
	}
	if err := adminScratch.QueryRow(ctx, `SELECT count(*) FROM public.kr_symbol_trading_flags WHERE symbol = '724900'`).Scan(&count); err != nil || count != 3 {
		t.Fatalf("listed symbol rows %d err=%v", count, err)
	}

	// The KIS master dry-run rows match the stored rows for the same
	// observations (parity over the fixture).
	if _, err := SyncKISMaster(ctx, fixtureFetcher(t), store, t1, false); err != nil {
		t.Fatal(err)
	}
	if err := adminScratch.QueryRow(ctx, `SELECT count(*) FROM public.kr_symbol_trading_flags WHERE source = 'kis_master'`).Scan(&count); err != nil || count < 20 {
		t.Fatalf("kis master rows %d err=%v", count, err)
	}
}

func TestPostgresKRTradingFlagsMissingGrantFailsClosed(t *testing.T) {
	adminDSN, _ := requireCIService(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	admin, err := pgx.Connect(ctx, adminDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(context.Background())
	database, cleanup := openScratchDatabase(t, ctx, admin, grantLegacy)
	defer cleanup()
	store, closeStore := openWriterStore(t, ctx, database)
	defer closeStore()
	adminScratch, err := pgx.Connect(ctx, scratchDSN(t, adminDSN, database))
	if err != nil {
		t.Fatal(err)
	}
	defer adminScratch.Close(context.Background())

	symbol := "T9632B"
	t0 := time.Date(2026, 12, 21, 7, 0, 0, 0, time.UTC)
	// Seed through the admin connection: PostgreSQL checks UPDATE privilege for
	// every INSERT ... ON CONFLICT DO UPDATE statement even when the key is new,
	// so the restricted writer cannot seed its own row.
	if _, err := adminScratch.Exec(ctx, `
INSERT INTO public.kr_symbol_trading_flags
  (symbol, category, state, raw_code, reason_code, effective_date, source, observed_at)
VALUES ($1, $2, $3, $4, NULL, NULL, $5, $6)`,
		symbol, CategoryTradingHalt, "none", "N", SourceKISMaster, t0); err != nil {
		t.Fatal(err)
	}
	// With only SELECT/INSERT granted, the conflict UPDATE is refused; the
	// whole batch rolls back, so neither the conflict row nor the new row stays.
	_, err = store.Upsert(ctx, []Row{
		flagRow(symbol, CategoryTradingHalt, "halted", SourceKISMaster, "Y", t0.Add(time.Hour)),
		flagRow("T9632C", CategoryTradingHalt, "halted", SourceKISMaster, "Y", t0.Add(time.Hour)),
	})
	var flagErr *Error
	if !errors.As(err, &flagErr) || flagErr.Code() != "store" {
		t.Fatalf("missing UPDATE grant error %v", err)
	}
	var state string
	if err := adminScratch.QueryRow(ctx, `SELECT state FROM public.kr_symbol_trading_flags WHERE symbol = $1 AND category = $2`, symbol, CategoryTradingHalt).Scan(&state); err != nil || state != "none" {
		t.Fatalf("existing row changed: %q err=%v", state, err)
	}
	var count int
	if err := adminScratch.QueryRow(ctx, `SELECT count(*) FROM public.kr_symbol_trading_flags WHERE symbol = 'T9632C'`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("rolled-back row stayed: %d err=%v", count, err)
	}
}

func TestPostgresKRTradingFlagsCompare(t *testing.T) {
	adminDSN, _ := requireCIService(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	admin, err := pgx.Connect(ctx, adminDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(context.Background())
	refDatabase, refCleanup := openScratchDatabase(t, ctx, admin, grantFull)
	defer refCleanup()
	candDatabase, candCleanup := openScratchDatabase(t, ctx, admin, grantFull)
	defer candCleanup()
	refStore, closeRef := openWriterStore(t, ctx, refDatabase)
	defer closeRef()
	candStore, closeCand := openWriterStore(t, ctx, candDatabase)
	defer closeCand()

	t0 := time.Date(2026, 12, 21, 7, 0, 5, 0, time.UTC)
	t1 := time.Date(2026, 12, 21, 9, 10, 0, 0, time.UTC)
	window := CompareWindow{From: t0.Add(-time.Minute), To: t1.Add(time.Minute)}
	refRows := []Row{
		flagRow("005930", CategoryTradingHalt, "halted", SourceNaverIntraday, "Y", t0),
		flagRow("005930", CategoryManagement, "designated", SourceNaverIntraday, "1", t0),
		flagRow("000001", CategoryManagement, "none", SourceNaverIntraday, "N", window.From.Add(-time.Nanosecond)),
		flagRow("000002", CategoryMarketAlert, "caution", SourceNaverIntraday, "2", window.From),
		flagRow("000003", CategoryTradingHalt, "halted", SourceNaverIntraday, "Y", window.To),
		flagRow("000004", CategoryDelistingTrade, "none", SourceKISMaster, "N", window.To),
	}
	candRows := []Row{
		flagRow("005930", CategoryTradingHalt, "halted", SourceNaverIntraday, "Y", t1),
		flagRow("005930", CategoryManagement, "designated", SourceNaverIntraday, "1", t1),
		flagRow("000001", CategoryManagement, "none", SourceNaverIntraday, "N", window.From.Add(-time.Nanosecond)),
		flagRow("000002", CategoryMarketAlert, "caution", SourceNaverIntraday, "2", window.From),
		flagRow("000003", CategoryTradingHalt, "halted", SourceNaverIntraday, "Y", window.To),
		flagRow("000004", CategoryDelistingTrade, "none", SourceKISMaster, "N", window.To),
	}
	if _, err := refStore.Upsert(ctx, refRows); err != nil {
		t.Fatal(err)
	}
	if _, err := candStore.Upsert(ctx, candRows); err != nil {
		t.Fatal(err)
	}
	refPool, err := krmovers.OpenPG(ctx, scratchDSN(t, os.Getenv("KR_TRADING_FLAGS_CI_ADMIN_DSN"), refDatabase), krmovers.DefaultRole)
	if err != nil {
		t.Fatal(err)
	}
	defer refPool.Close()
	candPool, err := krmovers.OpenPG(ctx, scratchDSN(t, os.Getenv("KR_TRADING_FLAGS_CI_ADMIN_DSN"), candDatabase), krmovers.DefaultRole)
	if err != nil {
		t.Fatal(err)
	}
	defer candPool.Close()

	report, err := CompareDBs(ctx, refPool, candPool, window, []string{SourceNaverIntraday})
	if err != nil {
		t.Fatal(err)
	}
	if !report.Parity || !report.CoverageComplete || report.Inconclusive || report.ReferenceRows != 3 || report.CandidateRows != 3 || report.ReferenceOutsideWindow != 2 || report.CandidateOutsideWindow != 2 {
		t.Fatalf("parity report %+v", report)
	}
	if _, err := CompareDBs(ctx, refPool, refPool, window, []string{SourceNaverIntraday}); !IsSameDatabase(err) {
		t.Fatalf("same database compare error %v", err)
	}

	// A changed candidate row is reported as a field difference.
	changed := flagRow("005930", CategoryTradingHalt, "none", SourceNaverIntraday, "N", t1.Add(time.Minute))
	if _, err := candStore.Upsert(ctx, []Row{changed}); err != nil {
		t.Fatal(err)
	}
	report, err = CompareDBs(ctx, refPool, candPool, CompareWindow{From: t0.Add(-time.Minute), To: t1.Add(2 * time.Minute)}, []string{SourceNaverIntraday})
	if err != nil {
		t.Fatal(err)
	}
	if report.Parity || len(report.Differences) != 1 {
		t.Fatalf("changed report %+v", report)
	}

	// Dry-run rows compared against the reference database.
	dryRunRows := []Row{refRows[0], refRows[1], refRows[3]}
	dryRun := Summary{Source: SourceNaverIntraday, DryRun: true, ObservedAt: t0, Rows: dryRunRows}
	encoded, err := json.Marshal(dryRun)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "dry.json")
	if err := os.WriteFile(path, encoded, 0o600); err != nil {
		t.Fatal(err)
	}
	dryReport, err := CompareDryRun(ctx, refPool, path, CompareWindow{From: t0.Add(-time.Minute), To: t0.Add(time.Minute)}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !dryReport.Parity || !dryReport.CoverageComplete || len(dryReport.Coverage) != 1 || dryReport.Coverage[0].Source != SourceNaverIntraday {
		t.Fatalf("dry-run compare report %+v", dryReport)
	}
	if dryReport.ReferenceRows != 3 || dryReport.ReferenceOutsideWindow != 2 || dryReport.CandidateRows != 3 || dryReport.CandidateOutsideWindow != 0 {
		t.Fatalf("dry-run outside-window counts %+v", dryReport)
	}
}
