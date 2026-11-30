package krcandles

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mgh3326/fillwire/internal/marketminute"
)

// TestPostgresStatements runs the real INSERT and revision statements against
// a scratch Postgres the caller provides. It is skipped unless
// FILLWIRE_KRCANDLES_TEST_DSN names a disposable database: the test creates a
// throwaway schema from testdata/schema.sql under a unique search_path-free
// name, and drops it afterwards. No local database is started by the test.
func TestPostgresStatements(t *testing.T) {
	dsn := os.Getenv("FILLWIRE_KRCANDLES_TEST_DSN")
	if dsn == "" {
		t.Skip("FILLWIRE_KRCANDLES_TEST_DSN unset; statement test needs a scratch Postgres")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	var exists bool
	if err := pool.QueryRow(ctx, "SELECT to_regclass('research.kr_candles_1m') IS NOT NULL").Scan(&exists); err != nil {
		t.Fatal(err)
	}
	if exists {
		t.Skip("research.kr_candles_1m already exists: refusing to touch a non-scratch database")
	}
	schema, err := os.ReadFile("testdata/schema.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, string(schema)); err != nil {
		t.Fatal(err)
	}
	defer pool.Exec(context.WithoutCancel(ctx), "DROP TABLE research.kr_auction_minute_revisions, research.kr_candles_1m")

	observed := kstAt(t, "2026-11-30 15:40:00")
	w, _ := NewPGWriter(&Pool{pool: pool}, calendar(t), clockAt(observed.Add(-10*time.Minute)))
	auction := bar(t, VenueKRX, "2026-11-30 15:30:00", marketminute.SegmentUnknown, "5")
	nullValue := bar(t, VenueKRX, "2026-11-30 15:29:00", marketminute.SegmentKRXRegular, "5")
	nullValue.Value = nil
	got, err := w.WriteRead(ctx, Read{ObservedBefore: observed.Add(-10 * time.Minute), Bars: []marketminute.Bar{nullValue, auction}, Revise: true}, "fillwire-minutes-kr-it")
	if err != nil || got.Inserted != 2 {
		t.Fatalf("first insert %+v %v", got, err)
	}
	w.clock = clockAt(observed)
	revised := auction
	revised.Volume, revised.Close = "9", "101"
	got, err = w.WriteRead(ctx, Read{ObservedBefore: observed, Bars: []marketminute.Bar{revised}, Revise: true}, "fillwire-minutes-kr-it2")
	if err != nil || got.AlreadyPresent != 1 || got.RevisionsInserted != 1 {
		t.Fatalf("revision %+v %v", got, err)
	}
	var close, volume, batch string
	if err := pool.QueryRow(ctx, "SELECT close::text, volume::text, batch_id FROM research.kr_candles_1m WHERE symbol='005930' AND time_utc=$1", auction.TimeUTC).Scan(&close, &volume, &batch); err != nil {
		t.Fatal(err)
	}
	if close != "100.5" || volume != "5" || batch != "fillwire-minutes-kr-it" {
		t.Fatalf("first receipt changed: %s %s %s", close, volume, batch)
	}
	if err := pool.QueryRow(ctx, "SELECT volume::text FROM research.kr_auction_minute_revisions WHERE symbol='005930'").Scan(&volume); err != nil || volume != "9" {
		t.Fatalf("revision row %q %v", volume, err)
	}
	var nulls int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM research.kr_candles_1m WHERE value IS NULL").Scan(&nulls); err != nil || nulls != 1 {
		t.Fatalf("null value rows %d %v", nulls, err)
	}
	after := auction
	after.TimeUTC = kstAt(t, "2026-11-30 16:00:00")
	after.SessionSegment = marketminute.SegmentKRXAfter
	if _, err := w.WriteRead(ctx, Read{Bars: []marketminute.Bar{after}}, "fillwire-minutes-kr-it3"); err != nil {
		t.Fatalf("KRX_AFTER must be accepted by the snapshot CHECK: %v", err)
	}
}
