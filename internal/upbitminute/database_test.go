package upbitminute

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/dbconn"
)

type tableShape struct {
	Columns map[string]struct {
		Type     string
		Nullable bool
	}
	Keys []struct {
		Columns    []string
		Kind       string
		References struct {
			Table   string
			Columns []string
		}
	}
}

func candleTable(t *testing.T) tableShape {
	t.Helper()
	b, err := os.ReadFile("../../contracts/market-data/v1/tables.json")
	if err != nil {
		t.Fatal(err)
	}
	var tables map[string]tableShape
	if err := json.Unmarshal(b, &tables); err != nil {
		t.Fatal(err)
	}
	table, ok := tables["public.crypto_candles_1m"]
	if !ok {
		t.Fatal("crypto minute table missing from the Auto Trader snapshot")
	}
	return table
}

func TestAutoTraderCandleSchema(t *testing.T) {
	table := candleTable(t)
	for field, pgType := range map[string]string{
		"instrument_id": "bigint", "time": "timestamp with time zone",
		"open": "numeric", "high": "numeric", "low": "numeric", "close": "numeric",
		"base_volume": "numeric", "quote_volume": "numeric", "is_closed": "boolean",
		"source": "text", "source_event_at": "timestamp with time zone",
		"ingested_at": "timestamp with time zone",
	} {
		if got := table.Columns[field].Type; got != pgType {
			t.Errorf("column %s has type %q, want %q", field, got, pgType)
		}
	}
	pk, fk := false, false
	for _, key := range table.Keys {
		pk = pk || key.Kind == "primary_key" && slices.Equal(key.Columns, []string{"instrument_id", "time"})
		fk = fk || key.Kind == "foreign_key" && slices.Equal(key.Columns, []string{"instrument_id"}) &&
			key.References.Table == "public.crypto_instruments" && slices.Equal(key.References.Columns, []string{"id"})
	}
	if !pk || !fk {
		t.Fatal("Auto Trader snapshot changed candle identity")
	}
}

// The fixture creates only the lookup and chart objects used by this writer.
// CI uses a fresh PostgreSQL container. No database is needed for local tests.
func TestPostgresInsertAgainstAutoTraderSnapshot(t *testing.T) {
	adminDSN, writerDSN := os.Getenv("UPBIT_MINUTE_CI_ADMIN_DSN"), os.Getenv("UPBIT_MINUTE_CI_WRITER_DSN")
	if adminDSN == "" || writerDSN == "" {
		t.Skip("requires the isolated PostgreSQL CI service")
	}
	ctx := t.Context()
	admin, err := dbconn.OpenSQL(adminDSN, dbconn.AllowPlaintext)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	table := candleTable(t)
	var definitions []string
	for name, col := range table.Columns {
		definition := fmt.Sprintf("%q %s", name, col.Type)
		if !col.Nullable {
			definition += " NOT NULL"
		}
		if name == "ingested_at" {
			definition += " DEFAULT now()"
		}
		definitions = append(definitions, definition)
	}
	for _, key := range table.Keys {
		switch key.Kind {
		case "primary_key":
			definitions = append(definitions, "PRIMARY KEY ("+strings.Join(key.Columns, ",")+")")
		case "foreign_key":
			definitions = append(definitions,
				"FOREIGN KEY ("+strings.Join(key.Columns, ",")+") REFERENCES "+
					key.References.Table+"("+strings.Join(key.References.Columns, ",")+")")
		default:
			t.Fatalf("unexpected chart key %q", key.Kind)
		}
	}
	for _, stmt := range []string{
		"CREATE ROLE at_marketdata_writer NOLOGIN",
		"CREATE ROLE fillwire_ci LOGIN PASSWORD 'fillwire-ci'",
		"GRANT at_marketdata_writer TO fillwire_ci",
		"CREATE TABLE public.crypto_instruments (id bigint PRIMARY KEY, venue text, product text, venue_symbol text)",
		"INSERT INTO public.crypto_instruments VALUES (1, 'upbit', 'spot', 'KRW-BTC')",
		"CREATE TABLE public.crypto_candles_1m (" + strings.Join(definitions, ",") + ")",
		"GRANT USAGE ON SCHEMA public TO at_marketdata_writer",
		"GRANT SELECT ON public.crypto_instruments TO at_marketdata_writer",
		"GRANT SELECT, INSERT ON public.crypto_candles_1m TO at_marketdata_writer",
		// Auto Trader hk 7266 DDL, without the writer grant (hk 8998).
		`CREATE TABLE public.upbit_minute_collection_coverage (
			market TEXT NOT NULL CHECK (market IN ('KRW-BTC', 'KRW-ETH', 'KRW-XRP')),
			covered_from TIMESTAMPTZ NOT NULL,
			covered_until TIMESTAMPTZ NOT NULL,
			completed_at TIMESTAMPTZ NOT NULL,
			PRIMARY KEY (market, covered_from, covered_until),
			CHECK (covered_from < covered_until AND covered_until <= completed_at),
			CHECK (covered_from = date_trunc('minute', covered_from, 'UTC')
			   AND covered_until = date_trunc('minute', covered_until, 'UTC')))`,
	} {
		if _, err := admin.ExecContext(ctx, stmt); err != nil {
			t.Fatal(dbconn.OpError("create CI test objects", err))
		}
	}
	writer, err := dbconn.OpenSQL(writerDSN, dbconn.AllowPlaintext)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	if err := dbconn.CheckInheritsRole(ctx, writer, writerRole); err != nil {
		t.Fatal(err)
	}
	if err := dbconn.CheckInheritsRole(ctx, admin, writerRole); err == nil {
		t.Fatal("superuser accepted as the writer role")
	}
	sink := postgresSink(writer, slog.New(slog.DiscardHandler))
	write := func(ctx context.Context, b Bar, spans ...minuteWindow) error {
		_, err := sink(ctx, b.Market, []Bar{b}, spans)
		return err
	}
	at := fixtureMinute
	receipt := at.Add(time.Minute + closeMargin)
	bar := Bar{
		Market: "KRW-BTC", Time: at, Open: "81514000", High: "81514000", Low: "81514000", Close: "81514000",
		BaseVolume: "0.002453560123456789", QuoteVolume: "199999.489840",
		Source: SourceWS, ReceivedAt: receipt,
	}
	// Without the coverage grant the candle must still commit.
	span := minuteWindow{at, at.Add(2 * time.Minute)}
	if err := write(ctx, bar, span); err != nil {
		t.Fatal(err)
	}
	spanCount := func() (n int) {
		t.Helper()
		if err := admin.QueryRowContext(ctx, `SELECT count(*) FROM public.upbit_minute_collection_coverage
			WHERE market='KRW-BTC' AND covered_from=$1 AND covered_until=$2`, span.from, span.until).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if n := spanCount(); n != 0 {
		t.Fatalf("coverage written without a grant: %d", n)
	}
	if _, err := admin.ExecContext(ctx, "GRANT SELECT, INSERT ON public.upbit_minute_collection_coverage TO at_marketdata_writer"); err != nil {
		t.Fatal(dbconn.OpError("grant CI coverage", err))
	}
	// A quiet flush has no bars; repeating it adds nothing.
	for range 2 {
		if _, err := sink(ctx, "KRW-BTC", nil, []minuteWindow{span}); err != nil {
			t.Fatal(err)
		}
	}
	if n := spanCount(); n != 1 {
		t.Fatalf("stored coverage rows %d", n)
	}
	conflict := bar
	conflict.Source, conflict.ReceivedAt, conflict.BaseVolume = SourceREST, receipt.Add(time.Minute), "123"
	if err := write(ctx, conflict); err != nil {
		t.Fatal(err)
	}
	conflict.Market = "KRW-UNKNOWN"
	if err := write(ctx, conflict); err != nil {
		t.Fatal(err)
	}
	var base, source string
	var gotReceive time.Time
	var closed bool
	if err := writer.QueryRowContext(ctx, `SELECT base_volume::text, source, source_event_at, is_closed
		FROM public.crypto_candles_1m WHERE instrument_id=1 AND time=$1`, at).Scan(&base, &source, &gotReceive, &closed); err != nil {
		t.Fatal(err)
	}
	if base != bar.BaseVolume || source != bar.Source || !gotReceive.Equal(receipt) || !closed {
		t.Fatalf("stored candle volume %q source %q received %s closed %v", base, source, gotReceive, closed)
	}
	var count int
	if err := writer.QueryRowContext(ctx, "SELECT count(*) FROM public.crypto_candles_1m").Scan(&count); err != nil || count != 1 {
		t.Fatalf("stored candle count %d, error %v", count, err)
	}

	// One flush with several candles and spans, one candle already stored.
	second, third := bar, bar
	second.Time, third.Time = at.Add(time.Minute), at.Add(2*time.Minute)
	if _, err := sink(ctx, "KRW-BTC", []Bar{bar, second, third}, []minuteWindow{
		{second.Time, third.Time}, {third.Time, third.Time.Add(time.Minute)},
	}); err != nil {
		t.Fatal(err)
	}
	if err := writer.QueryRowContext(ctx, `SELECT count(*) FROM public.crypto_candles_1m
		WHERE base_volume::text = $1`, bar.BaseVolume).Scan(&count); err != nil || count != 3 {
		t.Fatalf("stored candle count after a multi-row flush %d, error %v", count, err)
	}
	if err := writer.QueryRowContext(ctx, "SELECT count(*) FROM public.upbit_minute_collection_coverage").Scan(&count); err != nil || count != 3 {
		t.Fatalf("stored coverage rows after a multi-row flush %d, error %v", count, err)
	}
	checkBackfillAgainstPostgres(t, admin, writer)
}
