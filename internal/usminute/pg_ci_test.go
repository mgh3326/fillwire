package usminute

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
)

func scratchDSN(t *testing.T, dsn, database string) string {
	t.Helper()
	u, err := url.Parse(dsn)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") {
		t.Fatal("the CI DSN must be a postgres:// URL")
	}
	u.Path = "/" + database
	return u.String()
}

// TestPostgresMinuteUSWriter runs against the CI PostgreSQL service only, in
// its own scratch database. The writer role gets exactly WriteNeeds, so a
// statement that needs more than the check asks about fails here.
func TestPostgresMinuteUSWriter(t *testing.T) {
	adminDSN, writerDSN := os.Getenv("MINUTE_WRITERS_CI_ADMIN_DSN"), os.Getenv("MINUTE_WRITERS_CI_WRITER_DSN")
	if adminDSN == "" || writerDSN == "" {
		t.Skip("requires the isolated PostgreSQL CI service")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	admin, err := pgx.Connect(ctx, adminDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(context.Background())
	database := fmt.Sprintf("minute_writers_ci_us_%d", time.Now().UnixNano())
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+database); err != nil {
		t.Fatal(err)
	}
	defer admin.Exec(context.Background(), "DROP DATABASE IF EXISTS "+database+" WITH (FORCE)")
	scratch, err := pgx.Connect(ctx, scratchDSN(t, adminDSN, database))
	if err != nil {
		t.Fatal(err)
	}
	defer scratch.Close(context.Background())
	run := func(sql string) {
		t.Helper()
		if _, err := scratch.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	schema, err := os.ReadFile("testdata/schema.sql")
	if err != nil {
		t.Fatal(err)
	}
	run(string(schema))
	run(`ALTER TABLE public.us_candles_1m ADD CONSTRAINT ck_ci_high CHECK (high < 1000000)`)
	run(`REVOKE ALL ON SCHEMA public FROM PUBLIC`)
	var updateGrant string
	for _, need := range WriteNeeds() {
		columns := ""
		if len(need.Columns) != 0 {
			columns = " (" + strings.Join(need.Columns, ", ") + ")"
		}
		grant := "GRANT " + need.Privilege + columns + " ON " + need.Table + " TO at_marketdata_writer"
		if need.Privilege == "UPDATE" {
			updateGrant = grant
			continue
		}
		run(grant)
	}

	store, pool, err := OpenPGStore(ctx, scratchDSN(t, writerDSN, database), DefaultRole)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	row := func(minute int, high string) Row {
		value := "10"
		return Row{TimeUTC: start.Add(time.Duration(minute) * time.Minute), SessionDate: "2026-11-24", Symbol: "NVDA", Venue: VenueNASD,
			SessionSegment: SegmentRegular, Source: SourceKIS, Open: "1", High: high, Low: "1", Close: "1", Volume: "3", Value: &value,
			RetrievedAt: start.Add(time.Hour), BatchID: "fillwire-minutes-us-ci"}
	}

	// Without USAGE on the schema the check still answers, and names it.
	missing, err := MissingPrivileges(ctx, pool)
	if err != nil || !slices.Equal(missing, []string{"schema public USAGE"}) {
		t.Fatalf("without USAGE: %q %v", missing, err)
	}
	run(`GRANT USAGE ON SCHEMA public TO at_marketdata_writer`)

	// Without column UPDATE the role is reported and every insert is refused
	// as a whole, which is not a row refusal.
	missing, err = MissingPrivileges(ctx, pool)
	want := []string{"public.us_candles_1m UPDATE(session_date, session_segment, source, retrieved_at, batch_id, receipt_ohlcv)"}
	if err != nil || !slices.Equal(missing, want) {
		t.Fatalf("missing %q %v, want %q", missing, err, want)
	}
	var pgError *pgconn.PgError
	if n, err := store.Insert(ctx, []Row{row(0, "2")}); n != 0 || !errors.As(err, &pgError) || pgError.Code != "42501" {
		t.Fatalf("without UPDATE: %d %v", n, err)
	}
	run(updateGrant)
	if missing, err := MissingPrivileges(ctx, pool); err != nil || len(missing) != 0 {
		t.Fatalf("after the grant: %q %v", missing, err)
	}

	// A real CHECK violation between good rows drops that row alone, on the
	// upsert and on the DO NOTHING backfill, first time and on a re-read.
	rows := []Row{row(0, "2"), row(1, "2000000"), row(2, "2")}
	var refusedError *RefusedError
	for attempt, wantInserted := range []int{2, 0} {
		n, err := store.Insert(ctx, rows)
		if n != wantInserted || !errors.As(err, &refusedError) || len(refusedError.Rows) != 1 ||
			refusedError.Rows[0].Class != "check_violation" || !refusedError.Rows[0].Minute.Equal(rows[1].TimeUTC) {
			t.Fatalf("attempt %d: %d %v %+v", attempt, n, err, refusedError)
		}
	}
	if n, err := store.InsertBackfill(ctx, []Row{row(3, "2"), row(4, "2000000")}); n != 1 || !errors.As(err, &refusedError) || len(refusedError.Rows) != 1 {
		t.Fatalf("backfill: %d %v", n, err)
	}
	var stored int
	if err := scratch.QueryRow(ctx, `SELECT count(*) FROM public.us_candles_1m`).Scan(&stored); err != nil || stored != 3 {
		t.Fatalf("stored %d %v", stored, err)
	}

	// A later copy of a refused key is stored.
	bad, corrected := row(5, "2000000"), row(5, "2")
	corrected.RetrievedAt = bad.RetrievedAt.Add(time.Minute)
	if n, err := store.Insert(ctx, []Row{bad, corrected}); n != 1 || !errors.As(err, &refusedError) || len(refusedError.Rows) != 1 {
		t.Fatalf("correction: %d %v", n, err)
	}
	var received time.Time
	if err := scratch.QueryRow(ctx, `SELECT retrieved_at FROM public.us_candles_1m WHERE time = $1`, corrected.TimeUTC).Scan(&received); err != nil || !received.Equal(corrected.RetrievedAt) {
		t.Fatalf("corrected row retrieved_at %v %v", received, err)
	}

	// The DO UPDATE branch itself (a legacy row takes its receipt) runs with
	// the checked columns.
	run(`INSERT INTO public.us_candles_1m (time, symbol, exchange, open, high, low, close, volume)
		VALUES ('2026-11-30T00:00:00Z', 'NVDA', 'NASD', 1, 2, 1, 1, 3)`)
	legacy := row(0, "2")
	legacy.TimeUTC = time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
	if n, err := store.Insert(ctx, []Row{legacy}); n != 1 || err != nil {
		t.Fatalf("legacy attach: %d %v", n, err)
	}
}
