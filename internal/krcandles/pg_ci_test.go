package krcandles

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
	"github.com/mgh3326/fillwire/internal/marketminute"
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

// TestPostgresMinuteKRWriter runs against the CI PostgreSQL service only, in
// its own scratch database. The writer role gets exactly WriteNeeds, so a
// statement that needs more than the check asks about fails here.
func TestPostgresMinuteKRWriter(t *testing.T) {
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
	database := fmt.Sprintf("minute_writers_ci_kr_%d", time.Now().UnixNano())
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
	run(`ALTER TABLE public.kr_candles_1m ADD CONSTRAINT ck_ci_high CHECK (high < 1000000)`)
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

	pool, err := OpenPool(ctx, scratchDSN(t, writerDSN, database), DefaultRole)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	observed := kstAt(t, "2026-11-30 15:40:00")
	w, err := NewPGWriter(pool, calendar(t), clockAt(observed))
	if err != nil {
		t.Fatal(err)
	}
	regular := func(start string) marketminute.Bar {
		return bar(t, VenueKRX, start, marketminute.SegmentKRXRegular, "5")
	}
	good, bad, after := regular("2026-11-30 10:00:00"), regular("2026-11-30 10:01:00"), regular("2026-11-30 10:02:00")
	bad.High = "2000000"
	read := Read{ObservedBefore: observed, Bars: []marketminute.Bar{good, bad, after}}

	// Without USAGE on the schema the check still answers, and names it.
	missing, err := pool.MissingPrivileges(ctx)
	if err != nil || !slices.Equal(missing, []string{"schema public USAGE"}) {
		t.Fatalf("without USAGE: %q %v", missing, err)
	}
	run(`GRANT USAGE ON SCHEMA public TO at_marketdata_writer`)

	// Without column UPDATE the role is reported and the read fails as a
	// whole, which is not a row refusal.
	missing, err = pool.MissingPrivileges(ctx)
	want := []string{"public.kr_candles_1m UPDATE(session_date_kst, session_segment, source, retrieved_at, batch_id, receipt_ohlcv)"}
	if err != nil || !slices.Equal(missing, want) {
		t.Fatalf("missing %q %v, want %q", missing, err, want)
	}
	var pgError *pgconn.PgError
	if result, err := w.WriteRead(ctx, read, "fillwire-minutes-kr-ci"); result.Inserted != 0 || !errors.As(err, &pgError) || pgError.Code != "42501" {
		t.Fatalf("without UPDATE: %+v %v", result, err)
	}
	run(updateGrant)
	if missing, err := pool.MissingPrivileges(ctx); err != nil || len(missing) != 0 {
		t.Fatalf("after the grant: %q %v", missing, err)
	}

	// A real CHECK violation between good bars drops that bar alone, first
	// time and on a re-read.
	for attempt, wantResult := range []Result{{Inserted: 2, Refused: 1}, {AlreadyPresent: 2, Refused: 1}} {
		result, err := w.WriteRead(ctx, read, "fillwire-minutes-kr-ci")
		if err != nil || result.Inserted != wantResult.Inserted || result.AlreadyPresent != wantResult.AlreadyPresent ||
			result.Refused != 1 || result.Refusals[0].Class != "check_violation" || !result.Refusals[0].Minute.Equal(bad.TimeUTC) {
			t.Fatalf("attempt %d: %+v %v", attempt, result, err)
		}
	}
	var stored int
	if err := scratch.QueryRow(ctx, `SELECT count(*) FROM public.kr_candles_1m`).Scan(&stored); err != nil || stored != 2 {
		t.Fatalf("stored %d %v", stored, err)
	}

	// The auction revision, the DO UPDATE branch (a legacy row takes its
	// receipt) and the backfill statement run with the checked columns.
	auction := bar(t, VenueKRX, "2026-11-30 15:30:00", marketminute.SegmentUnknown, "5")
	w.clock = clockAt(observed.Add(-5 * time.Minute))
	if result, err := w.WriteRead(ctx, Read{Bars: []marketminute.Bar{auction}}, "fillwire-minutes-kr-ci"); err != nil || result.Inserted != 1 {
		t.Fatalf("auction first receipt: %+v %v", result, err)
	}
	w.clock = clockAt(observed)
	if result, err := w.WriteRead(ctx, Read{ObservedBefore: observed, Bars: []marketminute.Bar{auction}, Revise: true}, "fillwire-minutes-kr-ci2"); err != nil || result.RevisionsInserted != 1 {
		t.Fatalf("revision: %+v %v", result, err)
	}
	legacy := regular("2026-11-30 10:03:00")
	run(`INSERT INTO public.kr_candles_1m (time, symbol, venue, open, high, low, close, volume)
		VALUES ('2026-11-30T01:03:00Z', '005930', 'KRX', 100, 101, 99, 100, 5)`)
	if result, err := w.WriteRead(ctx, Read{Bars: []marketminute.Bar{legacy}}, "fillwire-minutes-kr-ci"); err != nil || result.Inserted != 1 {
		t.Fatalf("legacy attach: %+v %v", result, err)
	}
	seed := regular("2026-11-30 10:04:00")
	seed.Value = nil
	proven := regular("2026-11-30 10:04:00")
	if result, err := w.WriteRead(ctx, Read{Bars: []marketminute.Bar{seed}, Backfill: true}, "backfill-seed-fillwire-minutes-kr-ci"); err != nil || result.Inserted != 1 {
		t.Fatalf("seed: %+v %v", result, err)
	}
	if result, err := w.WriteRead(ctx, Read{Bars: []marketminute.Bar{proven, bad}, Backfill: true}, "backfill-fillwire-minutes-kr-ci"); err != nil || result.Inserted != 1 || result.Refused != 1 {
		t.Fatalf("backfill: %+v %v", result, err)
	}
}
