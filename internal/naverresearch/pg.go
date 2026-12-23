package naverresearch

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mgh3326/fillwire/internal/netpolicy"
)

var ErrDSN = errors.New("writer_dsn")
var ErrWrongRole = errors.New("wrong_role")
var ErrConnection = errors.New("writer_connection")
var ErrMissingPrivilege = errors.New("writer_privilege")

const researchReportInsertSQL = `INSERT INTO public.research_reports (dedup_key,report_type,source,source_report_id,title,category,analyst,published_at_text,published_date,published_at,first_received_at,summary_text,detail_title,detail_subtitle,detail_excerpt,pdf_url,pdf_filename,symbol_candidates,raw_text_policy,attribution_publisher,attribution_copyright_notice,attribution_full_text_exported,attribution_pdf_body_exported,ingestion_run_id) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,NULL,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,false,false,$21) ON CONFLICT (dedup_key) DO NOTHING`

var requiredColumnPrivileges = map[string][]string{
	"research_reports":               {"INSERT:dedup_key,report_type,source,source_report_id,title,category,analyst,published_at_text,published_date,published_at,first_received_at,summary_text,detail_title,detail_subtitle,detail_excerpt,pdf_url,pdf_filename,symbol_candidates,raw_text_policy,attribution_publisher,attribution_copyright_notice,attribution_full_text_exported,attribution_pdf_body_exported,ingestion_run_id", "SELECT:source,category,source_report_id,first_received_at,created_at,dedup_key,report_type,title,analyst,published_at_text,published_date,summary_text,detail_title,detail_subtitle,detail_excerpt,pdf_url,pdf_filename,symbol_candidates,raw_text_policy,attribution_publisher,attribution_copyright_notice"},
	"research_report_ingestion_runs": {"INSERT:run_uuid,payload_version,source,started_at,report_count,errors,flags,copyright_notice", "UPDATE:finished_at,inserted_count,skipped_count", "SELECT:id,source,started_at,flags,errors"},
}

func RequiredColumnPrivileges() map[string][]string {
	out := map[string][]string{}
	for t, entries := range requiredColumnPrivileges {
		out[t] = append([]string(nil), entries...)
	}
	return out
}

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
	if err := validateTLSConfig(cfg.ConnConfig); err != nil {
		return nil, err
	}
	cfg.AfterConnect = func(ctx context.Context, c *pgx.Conn) error {
		if _, err := c.Exec(ctx, "SET ROLE "+pgx.Identifier{role}.Sanitize()); err != nil {
			return classifyRoleSetupError(err)
		}
		var current string
		if err := c.QueryRow(ctx, "SELECT current_user").Scan(&current); err != nil {
			return ErrConnection
		}
		if current != role {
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
		if errors.Is(err, ErrWrongRole) {
			return nil, ErrWrongRole
		}
		return nil, ErrConnection
	}
	if err := checkRequiredPrivileges(ctx, pool); err != nil {
		pool.Close()
		return nil, err
	}
	return &PGStore{pool: pool, role: role}, nil
}

func validateTLSConfig(conn *pgx.ConnConfig) error {
	attempts := append([]*pgconn.FallbackConfig{{Host: conn.Host, Port: conn.Port, TLSConfig: conn.TLSConfig}}, conn.Fallbacks...)
	for _, attempt := range attempts {
		if attempt == nil {
			continue
		}
		if strings.HasPrefix(attempt.Host, "/") || netpolicy.IsLoopbackHost(attempt.Host) {
			continue
		}
		if attempt.TLSConfig == nil {
			return ErrDSN
		}
	}
	return nil
}

func classifyRoleSetupError(err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return ErrWrongRole
	}
	return ErrConnection
}

func checkRequiredPrivileges(ctx context.Context, pool *pgxpool.Pool) error {
	return validateRequiredPrivileges(func(table, column, privilege string) (bool, error) {
		var allowed bool
		if err := pool.QueryRow(ctx, `SELECT has_column_privilege(current_user, $1, $2, $3)`, "public."+table, column, privilege).Scan(&allowed); err != nil {
			return false, err
		}
		return allowed, nil
	}, func(sequence string) (bool, error) {
		var allowed bool
		if err := pool.QueryRow(ctx, `SELECT has_sequence_privilege(current_user, $1, 'USAGE')`, sequence).Scan(&allowed); err != nil {
			return false, err
		}
		return allowed, nil
	})
}

func validateRequiredPrivileges(columnCheck func(string, string, string) (bool, error), sequenceCheck func(string) (bool, error)) error {
	for table, entries := range requiredColumnPrivileges {
		for _, entry := range entries {
			parts := strings.SplitN(entry, ":", 2)
			privilege := parts[0]
			for _, column := range strings.Split(parts[1], ",") {
				allowed, err := columnCheck(table, column, privilege)
				if err != nil {
					return ErrConnection
				}
				if !allowed {
					return ErrMissingPrivilege
				}
			}
		}
	}
	for _, seq := range []string{"public.research_reports_id_seq", "public.research_report_ingestion_runs_id_seq"} {
		allowed, err := sequenceCheck(seq)
		if err != nil {
			return ErrConnection
		}
		if !allowed {
			return ErrMissingPrivilege
		}
	}
	return nil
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

func (s *PGStore) KnownIDsBefore(ctx context.Context, category string, before time.Time) (map[string]struct{}, error) {
	rows, err := s.pool.Query(ctx, `SELECT source_report_id FROM public.research_reports WHERE source=$1 AND category=$2 AND source_report_id IS NOT NULL AND COALESCE(first_received_at,created_at) < $3`, Source, category, before)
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
	rows, err := s.pool.Query(ctx, `SELECT COALESCE(first_received_at,created_at),first_received_at IS NULL,dedup_key,report_type,source,source_report_id,title,category,analyst,published_at_text,published_date,summary_text,detail_title,detail_subtitle,detail_excerpt,pdf_url,pdf_filename,symbol_candidates,raw_text_policy,attribution_publisher,attribution_copyright_notice FROM public.research_reports WHERE source=$1 AND COALESCE(first_received_at,created_at) >= $2 AND COALESCE(first_received_at,created_at) < $3 ORDER BY COALESCE(first_received_at,created_at),dedup_key`, Source, from, to)
	if err != nil {
		return Capture{}, err
	}
	defer rows.Close()
	capture := Capture{Rows: []CapturedRow{}}
	for rows.Next() {
		var observed time.Time
		var legacy bool
		var row Report
		var analyst, published, detailTitle, subtitle, pdfURL, pdfName, publisher pgtype.Text
		var publishedDate pgtype.Date
		var candidates []byte
		if err := rows.Scan(&observed, &legacy, &row.DedupKey, &row.ReportType, &row.Source, &row.SourceReportID, &row.Title, &row.Category, &analyst, &published, &publishedDate, &row.SummaryText, &detailTitle, &subtitle, &row.DetailExcerpt, &pdfURL, &pdfName, &candidates, &row.RawTextPolicy, &publisher, &row.AttributionCopyrightNotice); err != nil {
			return Capture{}, err
		}
		row.Analyst = textPointer(analyst)
		row.PublishedAtText = textPointer(published)
		row.PublishedDate = datePointer(publishedDate)
		row.DetailTitle = textPointer(detailTitle)
		row.DetailSubtitle = textPointer(subtitle)
		row.PDFURL = textPointer(pdfURL)
		row.PDFFilename = textPointer(pdfName)
		row.AttributionPublisher = textPointer(publisher)
		row.SymbolCandidates = append([]byte(nil), candidates...)
		capture.Rows = append(capture.Rows, CapturedRow{ReceivedAt: observed, Report: row})
		capture.LegacyReceipt = capture.LegacyReceipt || legacy
	}
	if err := rows.Err(); err != nil {
		return Capture{}, err
	}
	runs, err := s.pool.Query(ctx, `SELECT started_at,flags,errors FROM public.research_report_ingestion_runs WHERE source=$1 AND started_at >= $2 AND started_at < $3 ORDER BY started_at`, Source, from, to)
	if err != nil {
		return Capture{}, err
	}
	defer runs.Close()
	for runs.Next() {
		var at time.Time
		var flagsRaw, errorsRaw []byte
		if err := runs.Scan(&at, &flagsRaw, &errorsRaw); err != nil {
			return Capture{}, err
		}
		observed := runCategoryCoverage(flagsRaw, errorsRaw)
		capture.Observations = append(capture.Observations, Observation{At: at, Categories: observed})
	}
	return capture, runs.Err()
}

func runCategoryCoverage(flagsRaw, errorsRaw []byte) map[string]bool {
	var flags struct {
		CategoryCounts map[string]int `json:"category_counts"`
	}
	flagsValid := json.Unmarshal(flagsRaw, &flags) == nil && flags.CategoryCounts != nil
	var failures map[string]string
	errorsValid := len(errorsRaw) == 0 || string(errorsRaw) == "null"
	if len(errorsRaw) > 0 && string(errorsRaw) != "null" {
		if err := json.Unmarshal(errorsRaw, &failures); err == nil && failures != nil {
			errorsValid = true
		}
	}
	covered := map[string]bool{}
	for _, category := range Categories {
		_, present := flags.CategoryCounts[category]
		failed := false
		for key := range failures {
			if key == category || strings.HasPrefix(key, category+":") {
				failed = true
				break
			}
		}
		covered[category] = flagsValid && errorsValid && present && !failed
	}
	return covered
}

// sqlState returns the SQLSTATE of a server error, or "" for any other failure.
func sqlState(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code
	}
	return ""
}

func textPointer(value pgtype.Text) *string {
	if !value.Valid {
		return nil
	}
	v := value.String
	return &v
}
func datePointer(value pgtype.Date) *string {
	if !value.Valid {
		return nil
	}
	formatted := value.Time.Format("2006-01-02")
	return &formatted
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
		tag, err := tx.Exec(ctx, researchReportInsertSQL, r.DedupKey, r.ReportType, r.Source, r.SourceReportID, r.Title, r.Category, r.Analyst, r.PublishedAtText, r.PublishedDate, run.StartedAt, r.SummaryText, r.DetailTitle, r.DetailSubtitle, r.DetailExcerpt, r.PDFURL, r.PDFFilename, nullJSON(r.SymbolCandidates), r.RawTextPolicy, r.AttributionPublisher, r.AttributionCopyrightNotice, runID)
		if err != nil {
			return 0, err
		}
		inserted += int(tag.RowsAffected())
	}
	// Computed in Go: an untyped $3-$2 in SQL fails with "operator is not unique".
	skipped := len(reports) - inserted
	if skipped < 0 {
		skipped = 0
	}
	if _, err := tx.Exec(ctx, `UPDATE public.research_report_ingestion_runs SET inserted_count=$2, skipped_count=$3, finished_at=now() WHERE id=$1`, runID, inserted, skipped); err != nil {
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
