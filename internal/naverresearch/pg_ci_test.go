package naverresearch

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// naverFixtureStatements mirror the research_reports and
// research_report_ingestion_runs columns that Ingest and the privilege
// preflight use, with the writer grants listed in requiredColumnPrivileges.
var naverFixtureStatements = []string{
	`CREATE TABLE public.research_report_ingestion_runs (
		id bigserial PRIMARY KEY,
		run_uuid text NOT NULL UNIQUE,
		payload_version text NOT NULL,
		source text NOT NULL,
		started_at timestamptz NOT NULL,
		finished_at timestamptz,
		report_count integer NOT NULL,
		inserted_count integer,
		skipped_count integer,
		errors jsonb,
		flags jsonb,
		copyright_notice text NOT NULL
	)`,
	`CREATE TABLE public.research_reports (
		id bigserial PRIMARY KEY,
		dedup_key text NOT NULL UNIQUE,
		report_type text NOT NULL,
		source text NOT NULL,
		source_report_id text,
		title text NOT NULL,
		category text NOT NULL,
		analyst text,
		published_at_text text,
		published_date date,
		published_at timestamptz,
		first_received_at timestamptz,
		summary_text text NOT NULL,
		detail_title text,
		detail_subtitle text,
		detail_excerpt text NOT NULL,
		pdf_url text,
		pdf_filename text,
		symbol_candidates jsonb,
		raw_text_policy text NOT NULL,
		attribution_publisher text,
		attribution_copyright_notice text NOT NULL,
		attribution_full_text_exported boolean NOT NULL,
		attribution_pdf_body_exported boolean NOT NULL,
		ingestion_run_id bigint REFERENCES public.research_report_ingestion_runs(id),
		created_at timestamptz NOT NULL DEFAULT now()
	)`,
	`GRANT INSERT (run_uuid,payload_version,source,started_at,report_count,errors,flags,copyright_notice), UPDATE (finished_at,inserted_count,skipped_count), SELECT (id,source,started_at,flags,errors) ON public.research_report_ingestion_runs TO at_marketdata_writer`,
	`GRANT INSERT (dedup_key,report_type,source,source_report_id,title,category,analyst,published_at_text,published_date,published_at,first_received_at,summary_text,detail_title,detail_subtitle,detail_excerpt,pdf_url,pdf_filename,symbol_candidates,raw_text_policy,attribution_publisher,attribution_copyright_notice,attribution_full_text_exported,attribution_pdf_body_exported,ingestion_run_id), SELECT (source,category,source_report_id,first_received_at,created_at,dedup_key,report_type,title,analyst,published_at_text,published_date,summary_text,detail_title,detail_subtitle,detail_excerpt,pdf_url,pdf_filename,symbol_candidates,raw_text_policy,attribution_publisher,attribution_copyright_notice) ON public.research_reports TO at_marketdata_writer`,
	`GRANT USAGE ON SEQUENCE public.research_reports_id_seq, public.research_report_ingestion_runs_id_seq TO at_marketdata_writer`,
}

// naverScratchDSN points a CI DSN at a scratch database of the same service.
func naverScratchDSN(t *testing.T, dsn, database string) string {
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

func naverFixtureReport(id int) Report {
	sid := fmt.Sprint(id)
	return Report{
		DedupKey:                   "naver_research:market:" + sid,
		ReportType:                 "research",
		Source:                     Source,
		SourceReportID:             sid,
		Title:                      "fixture " + sid,
		Category:                   "market",
		SummaryText:                "fixture summary",
		DetailExcerpt:              "fixture excerpt",
		RawTextPolicy:              "metadata_only",
		AttributionCopyrightNotice: "Naver research metadata only; no full text or PDF body",
	}
}

func naverFixtureRun(runUUID string, startedAt time.Time, reportCount int) IngestionRun {
	return IngestionRun{
		RunUUID:         runUUID,
		PayloadVersion:  "research-reports.v1",
		Source:          Source,
		StartedAt:       startedAt,
		ReportCount:     reportCount,
		Flags:           json.RawMessage(`{"category_counts":{"market":3}}`),
		CopyrightNotice: "Naver research metadata only; no full text or PDF body",
	}
}

// TestPostgresIngestRecordsRunCounts runs only in the CI job's throwaway
// PostgreSQL service (see the matching step in .github/workflows/ci.yml). It
// creates a scratch database with the AT-side grants, then calls Ingest twice
// through PGStore as the writer role: the second call repeats the first three
// reports and adds one.
func TestPostgresIngestRecordsRunCounts(t *testing.T) {
	adminDSN, writerDSN := os.Getenv("NAVER_RESEARCH_CI_ADMIN_DSN"), os.Getenv("NAVER_RESEARCH_CI_WRITER_DSN")
	if adminDSN == "" || writerDSN == "" {
		if os.Getenv("NAVER_RESEARCH_CI_REQUIRED") == "1" {
			t.Fatal("NAVER_RESEARCH_CI_ADMIN_DSN and NAVER_RESEARCH_CI_WRITER_DSN must be set in CI")
		}
		t.Skip("requires the isolated PostgreSQL CI service")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	server, err := pgx.Connect(ctx, adminDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close(context.Background())
	database := fmt.Sprintf("naver_research_ci_%d", time.Now().UnixNano())
	quotedDatabase := (pgx.Identifier{database}).Sanitize()
	if _, err := server.Exec(ctx, "CREATE DATABASE "+quotedDatabase); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_, _ = server.Exec(context.Background(), "DROP DATABASE IF EXISTS "+quotedDatabase+" WITH (FORCE)")
	}()

	admin, err := pgx.Connect(ctx, naverScratchDSN(t, adminDSN, database))
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(context.Background())
	for _, statement := range naverFixtureStatements {
		if _, err := admin.Exec(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}

	store, err := OpenPG(ctx, naverScratchDSN(t, writerDSN, database), "at_marketdata_writer")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	startedAt := time.Date(2026, 12, 23, 1, 0, 0, 0, time.UTC)
	first := []Report{naverFixtureReport(1), naverFixtureReport(2), naverFixtureReport(3)}
	if got, err := store.Ingest(ctx, naverFixtureRun("00000000-0000-4000-8000-000000000001", startedAt, len(first)), first); err != nil || got != 3 {
		t.Fatalf("first Ingest inserted=%d err=%v, want 3 and no error", got, err)
	}
	second := append(append([]Report(nil), first...), naverFixtureReport(4))
	if got, err := store.Ingest(ctx, naverFixtureRun("00000000-0000-4000-8000-000000000002", startedAt.Add(time.Minute), len(second)), second); err != nil || got != 1 {
		t.Fatalf("second Ingest inserted=%d err=%v, want 1 and no error", got, err)
	}

	rows, err := admin.Query(ctx, `SELECT inserted_count, skipped_count, finished_at IS NOT NULL FROM public.research_report_ingestion_runs ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	type runCounts struct {
		inserted, skipped int
		finished          bool
	}
	var got []runCounts
	for rows.Next() {
		var c runCounts
		if err := rows.Scan(&c.inserted, &c.skipped, &c.finished); err != nil {
			t.Fatal(err)
		}
		got = append(got, c)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	want := []runCounts{{inserted: 3, skipped: 0, finished: true}, {inserted: 1, skipped: 3, finished: true}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("run rows=%+v, want %+v", got, want)
	}
}
