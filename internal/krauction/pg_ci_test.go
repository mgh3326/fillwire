package krauction

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/mgh3326/fillwire/internal/krcandles"
)

// migrationChecks are the CHECK constraints of auto_trader alembic
// 20261130_hk7543_auction_obs (commit 72c1072); the snapshot carries only
// columns and keys. The reason checks are built from OPTIONAL_FIELDS the same
// way the migration builds them.
func migrationChecks() []string {
	checks := []string{
		`CHECK (symbol ~ '^[0-9A-Z]{6}$')`,
		`CHECK (phase IN ('open_auction', 'close_auction', 'other'))`,
		`CHECK (venue IN ('KRX', 'NXT'))`,
		`CHECK (source = 'KIS')`,
		`CHECK (frame_sha256 ~ '^[0-9a-f]{64}$')`,
		`CHECK (batch_id ~ '^[A-Za-z0-9._:-]{1,100}$')`,
		`CHECK (jsonb_typeof(field_reasons) = 'object')`,
		`CHECK ((tr_id = 'H0STANC0' AND venue = 'KRX') OR (tr_id = 'H0NXANC0' AND venue = 'NXT'))`,
		`CHECK (provider_time_utc IS NULL OR provider_time_raw IS NOT NULL)`,
	}
	for _, field := range OptionalColumns {
		checks = append(checks, fmt.Sprintf(
			`CHECK (%s IS NOT NULL OR COALESCE(jsonb_typeof(field_reasons->'%s') = 'string' AND field_reasons->>'%s' <> '', false))`,
			field, field, field))
	}
	return checks
}

// inDatabase points a postgres:// URL DSN at another database. pgx applies
// a dbname or database query parameter after the path, so both are removed;
// every connection still checks current_database() (onlyIn) before use.
func inDatabase(t *testing.T, dsn, database string) string {
	t.Helper()
	u, err := url.Parse(dsn)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") {
		t.Fatal("the CI DSNs must be postgres:// URLs")
	}
	query := u.Query()
	query.Del("dbname")
	query.Del("database")
	u.RawQuery = query.Encode()
	u.Path = "/" + database
	return u.String()
}

type queryRower interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// onlyIn fails the test unless conn is connected to database.
func onlyIn(ctx context.Context, t *testing.T, conn queryRower, database string) {
	t.Helper()
	var current string
	if err := conn.QueryRow(ctx, "SELECT current_database()").Scan(&current); err != nil || current != database {
		t.Fatalf("fixture connection is in database %q, not the scratch database %q (err %v)", current, database, err)
	}
}

// The fixture runs only in the CI job with a fresh PostgreSQL service (see
// .github/workflows/ci.yml); no database is needed for local tests. Every
// object it creates lives in a database the test creates under a unique
// name and drops at the end, and every connection checks it is in that
// database, so the fixture never touches an existing relation; it also
// refuses to run if either relation exists. It changes no cluster-wide
// state: the CI job provisions the writer role and the fixture login in the
// throwaway service before this test, and the test only checks them.
func TestPostgresInsertAgainstAutoTraderSnapshot(t *testing.T) {
	adminDSN, writerDSN := os.Getenv("KR_AUCTION_CI_ADMIN_DSN"), os.Getenv("KR_AUCTION_CI_WRITER_DSN")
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
	database := fmt.Sprintf("kr_auction_ci_%d", time.Now().UnixNano())
	if _, err := server.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{database}.Sanitize()); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_, _ = server.Exec(context.Background(), "DROP DATABASE IF EXISTS "+pgx.Identifier{database}.Sanitize()+" WITH (FORCE)")
	}()
	adminDSN, writerDSN = inDatabase(t, adminDSN, database), inDatabase(t, writerDSN, database)
	admin, err := pgx.Connect(ctx, adminDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(context.Background())
	onlyIn(ctx, t, admin, database)
	var member bool
	if err := admin.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'fillwire_ci')
		AND EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'at_marketdata_writer')
		AND pg_has_role('fillwire_ci', 'at_marketdata_writer', 'MEMBER')`).Scan(&member); err != nil || !member {
		t.Fatalf("the CI job must provision fillwire_ci as a member of at_marketdata_writer (err %v)", err)
	}
	var existing int
	if err := admin.QueryRow(ctx, `SELECT count(*) FROM (VALUES (to_regclass('research.kr_auction_observations')),
		(to_regclass('public.kr_symbol_universe'))) AS r(oid) WHERE oid IS NOT NULL`).Scan(&existing); err != nil || existing != 0 {
		t.Fatalf("refusing to build fixtures: %d fixture relations already exist (err %v)", existing, err)
	}
	table := auctionSnapshot(t)
	definitions := make([]string, 0, len(Columns))
	for _, name := range Columns {
		column := table.Columns[name]
		definition := fmt.Sprintf("%q %s", name, column.Type)
		if !column.Nullable {
			definition += " NOT NULL"
		}
		definitions = append(definitions, definition)
	}
	for _, key := range table.Keys {
		if key.Kind != "primary_key" {
			t.Fatalf("unexpected key %q", key.Kind)
		}
		definitions = append(definitions, "PRIMARY KEY ("+strings.Join(key.Columns, ",")+")")
	}
	definitions = append(definitions, migrationChecks()...)
	for _, stmt := range []string{
		"CREATE SCHEMA IF NOT EXISTS research",
		"CREATE TABLE research.kr_auction_observations (" + strings.Join(definitions, ",") + ")",
		`CREATE OR REPLACE FUNCTION research.kr_auction_observations_reject_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION '% is insert-only', TG_TABLE_NAME USING ERRCODE = 'restrict_violation'; END; $$`,
		`CREATE TRIGGER trg_kr_auction_observations_insert_only BEFORE UPDATE OR DELETE OR TRUNCATE
		ON research.kr_auction_observations FOR EACH STATEMENT EXECUTE FUNCTION research.kr_auction_observations_reject_mutation()`,
		"GRANT USAGE ON SCHEMA research TO at_marketdata_writer",
		"GRANT SELECT, INSERT ON research.kr_auction_observations TO at_marketdata_writer",
		"CREATE TABLE public.kr_symbol_universe (symbol varchar(6) PRIMARY KEY, name varchar(100) NOT NULL, exchange varchar(10) NOT NULL, nxt_eligible boolean NOT NULL DEFAULT false, is_active boolean NOT NULL DEFAULT true)",
		`INSERT INTO public.kr_symbol_universe VALUES
			('005930', '삼성전자', 'KOSPI', true, true), ('005935', '삼성전자우', 'KOSPI', false, true),
			('005380', '현대차', 'KOSPI', true, true), ('005385', '현대차우', 'KOSPI', false, true),
			('005387', '현대차2우B', 'KOSPI', false, true), ('005389', '현대차3우B', 'KOSPI', false, false)`,
		"GRANT USAGE ON SCHEMA public TO at_marketdata_writer",
		"GRANT SELECT ON public.kr_symbol_universe TO at_marketdata_writer",
	} {
		if _, err := admin.Exec(ctx, stmt); err != nil {
			t.Fatalf("fixture %.60q: %v", stmt, err)
		}
	}

	pool, err := krcandles.OpenPool(ctx, writerDSN, krcandles.DefaultRole)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	onlyIn(ctx, t, pool.Raw(), database)
	rows, err := PoolUniverse{Pool: pool}.Lookup(ctx, Prefixes([]string{"005930", "005380"}))
	if err != nil {
		t.Fatal(err)
	}
	plan := Plan([]string{"005930", "005380"}, rows, true, 40)
	var planned []string
	for _, reg := range plan.Registrations {
		planned = append(planned, reg.TR+":"+reg.Symbol)
	}
	want := []string{"H0STANC0:005930", "H0STANC0:005935", "H0STANC0:005380", "H0STANC0:005385", "H0STANC0:005387",
		"H0NXANC0:005930", "H0NXANC0:005380"}
	if !slices.Equal(planned, want) {
		t.Fatalf("plan %v, want %v", planned, want)
	}

	writer, err := NewPGWriter(pool)
	if err != nil {
		t.Fatal(err)
	}
	first := observations(t, kstAt(8, 59, 58, 0), testBatch)
	result, err := writer.Write(ctx, first)
	if err != nil || result.Inserted != len(first) {
		t.Fatalf("insert %+v err %v", result, err)
	}
	replay := observations(t, kstAt(8, 59, 59, 0), "fillwire-auction-kr-20261129T2330Z-ffffffff")
	result, err = writer.Write(ctx, replay)
	if err != nil || result.Inserted != 0 || result.AlreadyPresent != len(replay) {
		t.Fatalf("replay %+v err %v", result, err)
	}
	var price, reasons, batch string
	var received time.Time
	var qty, providerUTC *string
	if err := admin.QueryRow(ctx, `SELECT expected_price::text, expected_qty::text, provider_time_utc::text,
		field_reasons::text, batch_id, first_received_at FROM research.kr_auction_observations
		WHERE symbol = '005935' AND tr_id = 'H0STANC0'`).Scan(&price, &qty, &providerUTC, &reasons, &batch, &received); err != nil {
		t.Fatal(err)
	}
	if price != "58900" || qty != nil || providerUTC == nil || batch != testBatch ||
		!received.Equal(kstAt(8, 59, 58, 0)) || !strings.Contains(reasons, `"expected_qty": "unverified_semantics"`) {
		t.Fatalf("stored price %s qty %v provider %v reasons %s batch %s received %v", price, qty, providerUTC, reasons, batch, received)
	}
	// The writer role cannot mutate what it wrote.
	conn, err := pgx.Connect(ctx, writerDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	onlyIn(ctx, t, conn, database)
	if _, err := conn.Exec(ctx, "SET ROLE at_marketdata_writer"); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, "UPDATE research.kr_auction_observations SET batch_id = 'x'"); sqlState(err) != "42501" {
		t.Fatalf("writer UPDATE: %v, want insufficient_privilege (42501)", err)
	}
	// The insert-only trigger refuses every mutation, even the owner's.
	for _, stmt := range []string{
		"UPDATE research.kr_auction_observations SET batch_id = 'x'",
		"DELETE FROM research.kr_auction_observations",
		"TRUNCATE research.kr_auction_observations",
	} {
		if _, err := admin.Exec(ctx, stmt); sqlState(err) != "23001" {
			t.Fatalf("owner %q: %v, want the insert-only trigger's restrict_violation (23001)", stmt, err)
		}
	}
	var count int
	if err := admin.QueryRow(ctx, "SELECT count(*) FROM research.kr_auction_observations").Scan(&count); err != nil || count != len(first) {
		t.Fatalf("rows after refused mutations = %d (err %v), want %d", count, err, len(first))
	}
}

// sqlState returns the SQLSTATE of a Postgres error, or "" for anything else.
func sqlState(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code
	}
	return ""
}
