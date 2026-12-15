package chartstore

import (
	"os"
	"regexp"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/mgh3326/fillwire/internal/chartapi"
)

// Uses the throwaway CI Postgres service. Only the published table DDL is
// needed here, since the chart SELECTs do not depend on Timescale extensions.
func TestHistoryReadAgainstResearchSnapshots(t *testing.T) {
	dsn := os.Getenv("CHART_HISTORY_CI_DSN")
	if dsn == "" {
		t.Skip("CHART_HISTORY_CI_DSN is set only for the CI PostgreSQL fixture")
	}
	ctx := t.Context()
	db, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(ctx)
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, "SET LOCAL search_path TO public"); err != nil {
		t.Fatal(err)
	}

	history := &History{db: tx}
	start := time.Date(2025, 12, 3, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		table, snapshot, market, venue, symbol, source, insert string
	}{
		{"kr_minute_bars", "schema.sql", "kr", "NTX", "005930", "KIS",
			`INSERT INTO kr_minute_bars (venue,symbol,time_utc,session_date,open,high,low,close,volume,session_segment,source,batch_id,fetched_at)
VALUES ('NXT','005930',$1,'2025-12-03',1,2,1,2,5,'NXT_POST','KIS','fixture-backfill',$1)`},
		{"us_minute_bars", "schema.sql", "us", "NASD", "AAPL", "ALPACA",
			`INSERT INTO us_minute_bars (venue,symbol,time_utc,session_date,open,high,low,close,volume,session_segment,source,batch_id,fetched_at)
VALUES ('SIP','AAPL',$1,'2025-12-03',1,2,1,2,5,'US_REGULAR','ALPACA','fixture-backfill',$1)`},
		{"crypto_minute_bars", "crypto_schema.sql", "crypto", "upbit", "KRW-BTC", "UPBIT_REST",
			`INSERT INTO crypto_minute_bars (venue,market,symbol,time_utc,open,high,low,close,volume,quote_volume,source,fetched_at)
VALUES ('UPBIT','KRW','KRW-BTC',$1,1,2,1,2,5,10,'UPBIT_REST',$1)`},
	} {
		snapshot, err := os.ReadFile("../minutebackfill/testdata/" + tc.snapshot)
		if err != nil {
			t.Fatal(err)
		}
		ddl := regexp.MustCompile(`(?s)CREATE TABLE (?:IF NOT EXISTS )?` + tc.table + ` \(.*?\n\);`).Find(snapshot)
		if len(ddl) == 0 {
			t.Fatalf("table %s missing from %s", tc.table, tc.snapshot)
		}
		if _, err := tx.Exec(ctx, string(ddl)); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(ctx, tc.insert, start); err != nil {
			t.Fatal(err)
		}
		series := chartapi.Series{Market: tc.market, Venue: tc.venue, Symbol: tc.symbol, Interval: chartapi.Interval1m}
		got, err := history.Read(ctx, series, chartapi.Range{From: start, Until: start.Add(time.Minute)})
		if err != nil || len(got.Bars) != 1 || got.Bars[0].Source != tc.source || !got.Bars[0].Closed {
			t.Fatalf("%s: got %+v, %v", tc.table, got, err)
		}
	}
}
