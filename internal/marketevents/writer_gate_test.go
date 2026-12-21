package marketevents

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mgh3326/fillwire/internal/krdisclosure"
)

const noticeGuard = `IF current_user='at_marketdata_writer' AND
 (OLD.source NOT IN ('upbit_notice','bithumb_notice') OR NEW.source IS DISTINCT FROM OLD.source)
 THEN RAISE EXCEPTION 'writer source refused'; END IF;`

// atGuard is the deployed function body from auto_trader
// 20261221_hk9607_notice_grants.
const atGuard = `
        DECLARE
            writer_member boolean;
        BEGIN
            SELECT pg_catalog.pg_has_role(current_user, oid, 'member')
              INTO writer_member
              FROM pg_catalog.pg_roles
             WHERE rolname = 'at_marketdata_writer';

            IF COALESCE(writer_member, false)
               AND (
                   OLD.source NOT IN ('upbit_notice', 'bithumb_notice')
                   OR NEW.source IS DISTINCT FROM OLD.source
               ) THEN
                RAISE EXCEPTION 'at_marketdata_writer may update only crypto notice rows';
            END IF;
            RETURN NEW;
        END;
        `

func TestDailyWriterGuardCompatibility(t *testing.T) {
	const notices = `'upbit_notice', 'bithumb_notice'`
	const all = notices + `, 'dart', 'finnhub'`
	list := func(body string) string { return strings.Replace(atGuard, notices, body, 1) }
	for name, body := range map[string]string{
		"widened":                       list(all),
		"widened with comments":         list("'upbit_notice', 'bithumb_notice', -- notices\n'dart', /* a /* nested */ note */ 'finnhub'"),
		"widened plus column rule":      strings.Replace(list(all), "RETURN NEW;", "IF OLD.source IN ('dart', 'finnhub') AND NEW.id <> OLD.id THEN RAISE EXCEPTION 'id'; END IF; RETURN NEW;", 1),
		"widened plus dollar quoted":    strings.Replace(list(all), "RETURN NEW;", "PERFORM $q$ OLD.source NOT IN ( $q$; RETURN NEW;", 1),
		"widened short fixture variant": dailyGuard(),
	} {
		if !guardSupportsDailyEvents(body) {
			t.Errorf("%s: rejected", name)
		}
	}
	for name, body := range map[string]string{
		"notices only":           atGuard,
		"short notices only":     noticeGuard,
		"trailing comment":       noticeGuard + " -- planned: 'dart','finnhub'",
		"line comment in list":   list(notices + " -- 'dart', 'finnhub'\n"),
		"block comment in list":  list(notices + " /* , 'dart', 'finnhub' */"),
		"nested comment in list": list(notices + " /* /* */ , 'dart', 'finnhub' */"),
		"commented out gate":     "/* " + list(all) + " */" + atGuard,
		"string mention":         strings.Replace(atGuard, "crypto notice rows", "OLD.source NOT IN (''dart'',''finnhub'')", 1),
		"one literal names both": list(notices + `, 'dart'', ''finnhub'`),
		"dart only":              list(notices + `, 'dart'`),
		"finnhub only":           list(notices + `, 'finnhub'`),
		"notices missing":        list(`'dart', 'finnhub'`),
		"second source list":     strings.Replace(list(all), "RETURN NEW;", "IF OLD.source NOT IN ('upbit_notice') THEN RAISE EXCEPTION 'x'; END IF; RETURN NEW;", 1),
		"notice gate plus a widened gate": strings.Replace(atGuard, "RETURN NEW;", "IF TG_OP = 'UPDATE' AND (OLD.source NOT IN ("+all+
			") OR NEW.source IS DISTINCT FROM OLD.source) THEN RAISE EXCEPTION 'x'; END IF; RETURN NEW;", 1),
		"inverted gate":        strings.Replace(list(all), "OLD.source NOT IN", "NOT OLD.source NOT IN", 1),
		"other second operand": strings.Replace(list(all), "OR NEW.source IS DISTINCT FROM OLD.source", "OR OLD.source = 'dart'", 1),
		"unterminated comment": list(all) + " /*",
		"unterminated string":  list(all) + " '",
		"empty":                "",
	} {
		if guardSupportsDailyEvents(body) {
			t.Errorf("%s: accepted", name)
		}
	}
}

func dailyGuard() string {
	return strings.Replace(noticeGuard, "'bithumb_notice'", "'bithumb_notice','dart','finnhub'", 1)
}

// Uses only the disposable PostgreSQL service provisioned by the CI lane.
func TestPostgresDailyMarketEventWriterACL(t *testing.T) {
	adminDSN, writerDSN := os.Getenv("KR_DISCLOSURES_CI_ADMIN_DSN"), os.Getenv("KR_DISCLOSURES_CI_WRITER_DSN")
	if adminDSN == "" || writerDSN == "" {
		t.Skip("requires isolated PostgreSQL CI service")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	config, err := pgx.ParseConfig(adminDSN)
	if err != nil {
		t.Fatal("invalid CI admin DSN")
	}
	server, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		t.Fatal("CI admin connection failed")
	}
	defer server.Close(context.Background())
	database := fmt.Sprintf("daily_events_ci_%d", time.Now().UnixNano())
	if _, err := server.Exec(ctx, "CREATE DATABASE "+database); err != nil {
		t.Fatal(err)
	}
	defer server.Exec(context.Background(), "DROP DATABASE "+database+" WITH (FORCE)")
	config.Database = database
	admin, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		t.Fatal("CI fixture connection failed")
	}
	defer admin.Close(context.Background())
	exec := func(sql string) {
		t.Helper()
		if _, err := admin.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	schema, err := os.ReadFile("../krdisclosure/testdata/market_events.sql")
	if err != nil {
		t.Fatal(err)
	}
	exec(string(schema))
	exec(`CREATE TABLE public.market_event_values (
id bigserial PRIMARY KEY,event_id bigint NOT NULL REFERENCES public.market_events(id),metric_name text NOT NULL,period text,
actual numeric(28,8),forecast numeric(28,8),unit text,value_details jsonb,updated_at timestamptz DEFAULT now());
CREATE UNIQUE INDEX value_identity ON public.market_event_values(event_id,metric_name,coalesce(period,''));
CREATE TABLE public.market_event_ingestion_partitions (
id bigserial PRIMARY KEY,source text NOT NULL,category text NOT NULL,market text NOT NULL,partition_date date NOT NULL,
status text NOT NULL DEFAULT 'pending',started_at timestamptz,finished_at timestamptz,last_error text,
event_count integer NOT NULL DEFAULT 0,retry_count integer NOT NULL DEFAULT 0,updated_at timestamptz DEFAULT now(),
UNIQUE(source,category,market,partition_date));`)
	setGuard := func(body string) {
		exec("CREATE OR REPLACE FUNCTION public.daily_guard() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN " + body + " RETURN NEW; END; $$")
	}
	setGuard(noticeGuard)
	exec(`CREATE TRIGGER trg_market_events_writer_notice_source_guard BEFORE UPDATE ON public.market_events
FOR EACH ROW EXECUTE FUNCTION public.daily_guard()`)
	exec("GRANT SELECT, INSERT ON public.market_events TO at_marketdata_writer")
	exec("GRANT USAGE ON public.market_events_id_seq TO at_marketdata_writer")
	writerConfig, err := pgxpool.ParseConfig(writerDSN)
	if err != nil {
		t.Fatal("invalid CI writer DSN")
	}
	writerConfig.ConnConfig.Database = database
	writerConfig.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, "SET ROLE at_marketdata_writer")
		return err
	}
	pool, err := pgxpool.NewWithConfig(ctx, writerConfig)
	if err != nil {
		t.Fatal("CI writer connection failed")
	}
	defer pool.Close()
	store := PGStore{Pool: pool}
	if err := store.CheckWriter(ctx); !errors.Is(err, errWriterNotReady) {
		t.Fatalf("legacy privileges accepted: %v", err)
	}
	exec(`GRANT UPDATE (category,market,country,symbol,company_name,title,event_date,published_date,published_precision,published_at,
published_offset,group_key,release_time_utc,release_time_local,source_timezone,time_hint,importance,status,source_url,raw_payload_json,updated_at)
ON public.market_events TO at_marketdata_writer;
GRANT INSERT (event_id,metric_name,period,actual,forecast,unit,value_details),
UPDATE (actual,forecast,unit,value_details,updated_at), SELECT (event_id,metric_name,period,actual,forecast,unit,value_details)
ON public.market_event_values TO at_marketdata_writer;
GRANT INSERT (source,category,market,partition_date),
UPDATE (status,started_at,finished_at,event_count,last_error,retry_count,updated_at),
SELECT (id,source,category,market,partition_date,status,started_at,finished_at,event_count,retry_count)
ON public.market_event_ingestion_partitions TO at_marketdata_writer;
GRANT USAGE ON public.market_event_values_id_seq,public.market_event_ingestion_partitions_id_seq TO at_marketdata_writer;`)
	if err := store.CheckWriter(ctx); !errors.Is(err, errWriterNotReady) {
		t.Fatalf("notice-only trigger accepted after column grants: %v", err)
	}
	setGuard(strings.Replace(noticeGuard, "'bithumb_notice'", "'bithumb_notice' /* , 'dart', 'finnhub' */", 1))
	if err := store.CheckWriter(ctx); !errors.Is(err, errWriterNotReady) {
		t.Fatalf("comment-only trigger accepted: %v", err)
	}
	setGuard(dailyGuard())
	if err := store.CheckWriter(ctx); err != nil {
		t.Fatalf("extended ACL rejected: %v", err)
	}
	const day = "2026-11-24"
	received := time.Date(2026, 11, 24, 0, 0, 0, 0, time.UTC)
	precision := "date"
	actual := "10"
	dart := Partition{Date: day, Status: "succeeded", Started: true, Filings: []Filing{{
		Event: krdisclosure.Event{Category: "disclosure", Market: "kr", Country: "KR", EventDate: day, Source: DART,
			SourceEventID: "20261124000001", FirstReceivedAt: received, PublishedPrecision: &precision, PublishedDate: ptrDay(day),
			RawPayload: map[string]any{"rcept_dt": "20261124", "dart_reset_floor_basis": "stored"}},
		Values: []Value{{Metric: "conversion_price", Unit: "KRW/share", Details: map[string]*string{"actual": &actual}}},
	}}}
	finnhub := Partition{Date: day, Status: "succeeded", Started: true, Earnings: []Earnings{{
		Symbol: "AAPL", Date: day, Status: "scheduled", Values: []Value{{Metric: "eps", Unit: "USD", Forecast: &actual}},
	}}}
	save := func() {
		t.Helper()
		if err := store.Save(ctx, DART, dart, false); err != nil {
			t.Fatal(err)
		}
		if err := store.Save(ctx, FinnhubEarnings, finnhub, false); err != nil {
			t.Fatal(err)
		}
	}
	save()
	exec(`UPDATE public.market_events SET raw_payload_json=raw_payload_json ||
'{"exact":9007199254740993,"nested":{"ratio":0.1000000000000000000001}}'::jsonb WHERE source='dart'`)
	storedPayload := func() (raw string) {
		t.Helper()
		if err := admin.QueryRow(ctx, `SELECT raw_payload_json::text FROM public.market_events WHERE source='dart'`).Scan(&raw); err != nil {
			t.Fatal(err)
		}
		return raw
	}
	before := storedPayload()
	event := &dart.Filings[0].Event
	event.Category = "earnings"
	event.FirstReceivedAt = received.Add(time.Hour)
	event.RawPayload = map[string]any{"rcept_dt": "20261124"}
	dart.Filings[0].PreserveDetail = true
	dart.Filings[0].Values = nil
	finnhub.Earnings[0].Status = "released"
	save()
	if got := storedPayload(); got != before {
		t.Fatalf("untimed replay changed the payload: %s, want %s", got, before)
	}
	event.PublishedDate, event.PublishedPrecision = nil, nil
	event.RawPayload = map[string]any{"rcept_dt": "2026-11-24 09:15:00"}
	save()
	if got, want := storedPayload(), strings.Replace(before, `"20261124"`, `"2026-11-24 09:15:00"`, 1); got != want || got == before {
		t.Fatalf("timed replay payload: %s, want %s", got, want)
	}
	var receipt, basis, category string
	var first time.Time
	var published *string
	if err := admin.QueryRow(ctx, `SELECT raw_payload_json->>'rcept_dt',raw_payload_json->>'dart_reset_floor_basis',category,first_received_at,published_precision
FROM public.market_events WHERE source='dart'`).Scan(&receipt, &basis, &category, &first, &published); err != nil {
		t.Fatal(err)
	}
	if receipt != "2026-11-24 09:15:00" || basis != "stored" || category != "earnings" || !first.Equal(received) || published != nil {
		t.Fatalf("incorrect DART replay: %s %s %s %v %v", receipt, basis, category, first, published)
	}
	var status string
	if err := admin.QueryRow(ctx, `SELECT status FROM public.market_events WHERE source='finnhub'`).Scan(&status); err != nil || status != "released" {
		t.Fatalf("incorrect Finnhub replay: %q %v", status, err)
	}

	exec(`GRANT UPDATE (currency,fetched_at) ON public.market_events TO at_marketdata_writer;
GRANT DELETE ON public.market_event_values TO at_marketdata_writer;`)
	if err := store.CheckKSDWriter(ctx); !errors.Is(err, errKSDWriterNotReady) {
		t.Fatalf("KSD accepted by guard without kis_ksd: %v", err)
	}
	setGuard(strings.Replace(dailyGuard(), "'finnhub'", "'finnhub','kis_ksd'", 1))
	if err := store.CheckKSDWriter(ctx); !errors.Is(err, errKSDWriterNotReady) {
		t.Fatalf("KSD accepted without the value-delete guard: %v", err)
	}
	exec(`CREATE FUNCTION public.ksd_value_delete_guard() RETURNS trigger LANGUAGE plpgsql AS $guard$
BEGIN
    IF current_user='at_marketdata_writer' AND NOT EXISTS (
        SELECT 1 FROM public.market_events AS event
         WHERE event.id = OLD.event_id AND event.source = 'kis_ksd') THEN
        RAISE EXCEPTION 'at_marketdata_writer may delete only KIS KSD event values';
    END IF;
    RETURN OLD;
END;
$guard$;
CREATE TRIGGER trg_market_event_values_writer_ksd_delete_guard BEFORE DELETE ON public.market_event_values
FOR EACH ROW EXECUTE FUNCTION public.ksd_value_delete_guard();`)
	if err := store.CheckKSDWriter(ctx); err != nil {
		t.Fatalf("KSD rejected with the value-delete guard: %v", err)
	}
	exec(`ALTER TABLE public.market_event_values DISABLE TRIGGER trg_market_event_values_writer_ksd_delete_guard`)
	if err := store.CheckKSDWriter(ctx); !errors.Is(err, errKSDWriterNotReady) {
		t.Fatalf("KSD accepted with a disabled value-delete guard: %v", err)
	}
	exec(`ALTER TABLE public.market_event_values ENABLE TRIGGER trg_market_event_values_writer_ksd_delete_guard`)
	if err := store.CheckKSDWriter(ctx); err != nil {
		t.Fatal(err)
	}
	row := map[string]any{"record_date": "20261124", "sht_cd": "005930", "per_sto_divi_amt": "361.2500"}
	initial, err := normalizeKSD(ksdSpecs[0], row, received)
	if err != nil {
		t.Fatal(err)
	}
	p := Partition{KSDEvents: []KSDEvent{initial}}
	if err := store.Save(ctx, KISKSD, p, false); err != nil {
		t.Fatal(err)
	}
	delete(row, "per_sto_divi_amt")
	replayed, err := normalizeKSD(ksdSpecs[0], row, received.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	p.KSDEvents[0] = replayed
	if err := store.Save(ctx, KISKSD, p, false); err != nil {
		t.Fatal(err)
	}
	var firstSeen, fetched time.Time
	var values int
	err = admin.QueryRow(ctx, `SELECT first_received_at, fetched_at,
(SELECT count(*) FROM public.market_event_values v WHERE v.event_id=e.id)
FROM public.market_events e WHERE source='kis_ksd' AND source_event_id=$1`, initial.SourceEventID).Scan(&firstSeen, &fetched, &values)
	if err != nil || values != 0 || !firstSeen.Equal(received) || !fetched.Equal(replayed.FirstReceivedAt) {
		t.Fatalf("KSD replay first=%v fetched=%v values=%d err=%v", firstSeen, fetched, values, err)
	}

}

func ptrDay(date string) *string { return &date }
