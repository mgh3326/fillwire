package naverresearch

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

var ErrDSN = errors.New("writer_dsn")
var ErrWrongRole = errors.New("wrong_role")

type PGStore struct {
	pool *pgxpool.Pool
	role string
}

func OpenPG(ctx context.Context, dsn, role string) (*PGStore, error) {
	if strings.TrimSpace(dsn) == "" || strings.TrimSpace(role) == "" {
		return nil, ErrDSN
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, ErrDSN
	}
	cfg.AfterConnect = func(ctx context.Context, c *pgx.Conn) error {
		if _, err := c.Exec(ctx, "SET ROLE "+pgx.Identifier{role}.Sanitize()); err != nil {
			return ErrWrongRole
		}
		var current string
		if err := c.QueryRow(ctx, "SELECT current_user").Scan(&current); err != nil || current != role {
			return ErrWrongRole
		}
		return nil
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, ErrDSN
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, ErrDSN
	}
	return &PGStore{pool: pool, role: role}, nil
}
func (s *PGStore) Close() {
	if s != nil && s.pool != nil {
		s.pool.Close()
	}
}
func (s *PGStore) KnownIDs(ctx context.Context, category string) (map[string]struct{}, error) {
	rows, err := s.pool.Query(ctx, `SELECT source_report_id FROM public.research_reports WHERE source=$1 AND category=$2 AND source_report_id IS NOT NULL`, Source, category)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]struct{}{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out[id] = struct{}{}
	}
	return out, rows.Err()
}

// ReferenceCapture reads AT's first-receipt rows in [from,to) for offline
// parity comparison. It performs SELECTs only.
func (s *PGStore) ReferenceCapture(ctx context.Context, from, to time.Time) (Capture, error) {
	rows, err := s.pool.Query(ctx, `SELECT created_at,dedup_key,report_type,source,source_report_id,title,category,analyst,published_at_text,summary_text,detail_title,detail_subtitle,detail_excerpt,pdf_url,pdf_filename,symbol_candidates,raw_text_policy,attribution_publisher,attribution_copyright_notice FROM public.research_reports WHERE source=$1 AND created_at >= $2 AND created_at < $3 ORDER BY created_at,dedup_key`, Source, from, to)
	if err != nil {
		return Capture{}, err
	}
	defer rows.Close()
	capture := Capture{Rows: []CapturedRow{}}
	for rows.Next() {
		var observed time.Time
		var row Report
		var analyst, published, detailTitle, subtitle, pdfURL, pdfName, publisher pgtype.Text
		var candidates []byte
		if err := rows.Scan(&observed, &row.DedupKey, &row.ReportType, &row.Source, &row.SourceReportID, &row.Title, &row.Category, &analyst, &published, &row.SummaryText, &detailTitle, &subtitle, &row.DetailExcerpt, &pdfURL, &pdfName, &candidates, &row.RawTextPolicy, &publisher, &row.AttributionCopyrightNotice); err != nil {
			return Capture{}, err
		}
		row.Analyst = textPointer(analyst)
		row.PublishedAtText = textPointer(published)
		row.DetailTitle = textPointer(detailTitle)
		row.DetailSubtitle = textPointer(subtitle)
		row.PDFURL = textPointer(pdfURL)
		row.PDFFilename = textPointer(pdfName)
		row.AttributionPublisher = textPointer(publisher)
		row.SymbolCandidates = append([]byte(nil), candidates...)
		capture.Rows = append(capture.Rows, CapturedRow{ReceivedAt: observed, Report: row})
	}
	return capture, rows.Err()
}

func textPointer(value pgtype.Text) *string {
	if !value.Valid {
		return nil
	}
	v := value.String
	return &v
}
func (s *PGStore) Ingest(ctx context.Context, run IngestionRun, reports []Report) (int, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)
	var runID int64
	err = tx.QueryRow(ctx, `INSERT INTO public.research_report_ingestion_runs (run_uuid,payload_version,source,started_at,report_count,errors,flags,copyright_notice) VALUES ($1,$2,$3,$4,$5,$6,$7,$8) RETURNING id`, run.RunUUID, run.PayloadVersion, run.Source, run.StartedAt, run.ReportCount, nullJSON(run.Errors), nullJSON(run.Flags), run.CopyrightNotice).Scan(&runID)
	if err != nil {
		return 0, err
	}
	inserted := 0
	for _, r := range reports {
		tag, err := tx.Exec(ctx, `INSERT INTO public.research_reports (dedup_key,report_type,source,source_report_id,title,category,analyst,published_at_text,published_at,summary_text,detail_title,detail_subtitle,detail_excerpt,pdf_url,pdf_filename,symbol_candidates,raw_text_policy,attribution_publisher,attribution_copyright_notice,attribution_full_text_exported,attribution_pdf_body_exported,ingestion_run_id) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,NULL,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,false,false,$19) ON CONFLICT (dedup_key) DO NOTHING`, r.DedupKey, r.ReportType, r.Source, r.SourceReportID, r.Title, r.Category, r.Analyst, r.PublishedAtText, r.SummaryText, r.DetailTitle, r.DetailSubtitle, r.DetailExcerpt, r.PDFURL, r.PDFFilename, nullJSON(r.SymbolCandidates), r.RawTextPolicy, r.AttributionPublisher, r.AttributionCopyrightNotice, runID)
		if err != nil {
			return 0, err
		}
		inserted += int(tag.RowsAffected())
	}
	if _, err := tx.Exec(ctx, `UPDATE public.research_report_ingestion_runs SET inserted_count=$2, skipped_count=GREATEST($3-$2,0), finished_at=now() WHERE id=$1`, runID, inserted, len(reports)); err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return inserted, nil
}
func nullJSON(v []byte) any {
	if len(v) == 0 {
		return nil
	}
	return v
}
