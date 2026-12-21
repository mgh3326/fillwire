package krtradingflags

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

// CompareWindow is the half-open observation window [From, To).
type CompareWindow struct {
	From time.Time `json:"from"`
	To   time.Time `json:"to"`
}

// RowKey is the table's primary key.
type RowKey struct {
	Symbol   string `json:"symbol"`
	Category string `json:"category"`
}

// FieldDifference is one mismatched column between reference and candidate.
type FieldDifference struct {
	Field     string `json:"field"`
	Reference any    `json:"reference"`
	Candidate any    `json:"candidate"`
}

// RowDifference lists the mismatched columns of one common key.
type RowDifference struct {
	Symbol   string            `json:"symbol"`
	Category string            `json:"category"`
	Fields   []FieldDifference `json:"fields"`
}

// SourceCoverage is the cutover coverage gate for one requested source.
type SourceCoverage struct {
	Source        string `json:"source"`
	ReferenceRows int    `json:"reference_rows"`
	CandidateRows int    `json:"candidate_rows"`
	Complete      bool   `json:"complete"`
}

// CompareReport is the parity report between the auto_trader reference rows
// and the Go candidate rows (a candidate database or a dry-run file) over one
// window. observed_at is our own receipt clock and differs between the two
// paths, so it is not compared by value; the window selects the rows.
type CompareReport struct {
	Window           CompareWindow    `json:"window"`
	Sources          []string         `json:"sources"`
	ReferenceRows    int              `json:"reference_rows"`
	CandidateRows    int              `json:"candidate_rows"`
	PythonOnly       []RowKey         `json:"python_only"`
	GoOnly           []RowKey         `json:"go_only"`
	Differences      []RowDifference  `json:"differences"`
	Coverage         []SourceCoverage `json:"coverage"`
	CoverageComplete bool             `json:"coverage_complete"`
	Inconclusive     bool             `json:"inconclusive"`
	Parity           bool             `json:"parity"`
}

func rowKey(row Row) RowKey {
	return RowKey{Symbol: row.Symbol, Category: row.Category}
}

func inWindow(row Row, window CompareWindow) bool {
	return !row.ObservedAt.Before(window.From) && row.ObservedAt.Before(window.To)
}

func stringValue(value *string) any {
	if value == nil {
		return nil
	}
	return *value
}

func sameNullable(a, b *string) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

func rowDifferences(reference, candidate Row) []FieldDifference {
	var fields []FieldDifference
	add := func(name string, ref, cand any, equal bool) {
		if !equal {
			fields = append(fields, FieldDifference{Field: name, Reference: ref, Candidate: cand})
		}
	}
	add("state", reference.State, candidate.State, reference.State == candidate.State)
	add("raw_code", stringValue(reference.RawCode), stringValue(candidate.RawCode), sameNullable(reference.RawCode, candidate.RawCode))
	add("reason_code", stringValue(reference.ReasonCode), stringValue(candidate.ReasonCode), sameNullable(reference.ReasonCode, candidate.ReasonCode))
	add("effective_date", stringValue(reference.EffectiveDate), stringValue(candidate.EffectiveDate), sameNullable(reference.EffectiveDate, candidate.EffectiveDate))
	add("source", reference.Source, candidate.Source, reference.Source == candidate.Source)
	return fields
}

// CompareRows compares the in-window rows of both sides keyed by
// (symbol, category). Coverage requires at least one in-window row of every
// requested source on both sides; with no differences but incomplete coverage
// the report is inconclusive and not parity (the cryptonotices compare rule).
func CompareRows(reference, candidate []Row, window CompareWindow, sources []string) CompareReport {
	report := CompareReport{
		Window:      window,
		Sources:     append([]string(nil), sources...),
		PythonOnly:  []RowKey{},
		GoOnly:      []RowKey{},
		Differences: []RowDifference{},
		Coverage:    []SourceCoverage{},
	}
	refMap := map[RowKey]Row{}
	for _, row := range reference {
		if !inWindow(row, window) {
			continue
		}
		refMap[rowKey(row)] = row
		report.ReferenceRows++
	}
	candMap := map[RowKey]Row{}
	for _, row := range candidate {
		if !inWindow(row, window) {
			continue
		}
		candMap[rowKey(row)] = row
		report.CandidateRows++
	}

	seen := map[RowKey]bool{}
	keys := make([]RowKey, 0, len(refMap)+len(candMap))
	for key := range refMap {
		seen[key] = true
		keys = append(keys, key)
	}
	for key := range candMap {
		if !seen[key] {
			seen[key] = true
			keys = append(keys, key)
		}
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].Symbol != keys[j].Symbol {
			return keys[i].Symbol < keys[j].Symbol
		}
		return keys[i].Category < keys[j].Category
	})
	for _, key := range keys {
		ref, inRef := refMap[key]
		cand, inCand := candMap[key]
		switch {
		case inRef && !inCand:
			report.PythonOnly = append(report.PythonOnly, key)
		case inCand && !inRef:
			report.GoOnly = append(report.GoOnly, key)
		default:
			if fields := rowDifferences(ref, cand); len(fields) > 0 {
				report.Differences = append(report.Differences, RowDifference{Symbol: key.Symbol, Category: key.Category, Fields: fields})
			}
		}
	}

	complete := true
	for _, source := range sources {
		refCount, candCount := 0, 0
		for _, row := range refMap {
			if row.Source == source {
				refCount++
			}
		}
		for _, row := range candMap {
			if row.Source == source {
				candCount++
			}
		}
		ok := refCount > 0 && candCount > 0
		if !ok {
			complete = false
		}
		report.Coverage = append(report.Coverage, SourceCoverage{
			Source:        source,
			ReferenceRows: refCount,
			CandidateRows: candCount,
			Complete:      ok,
		})
	}
	noDiffs := len(report.PythonOnly) == 0 && len(report.GoOnly) == 0 && len(report.Differences) == 0
	report.CoverageComplete = complete && len(sources) > 0
	report.Inconclusive = noDiffs && !report.CoverageComplete
	report.Parity = noDiffs && report.CoverageComplete
	return report
}

// RowSources returns the distinct sources present in rows, sorted.
func RowSources(rows []Row) []string {
	seen := map[string]bool{}
	for _, row := range rows {
		if ValidSource(row.Source) {
			seen[row.Source] = true
		}
	}
	out := make([]string, 0, len(seen))
	for source := range seen {
		out = append(out, source)
	}
	sort.Strings(out)
	return out
}

const databaseIdentitySQL = "SELECT concat_ws('|', current_database(), (SELECT oid::text FROM pg_database WHERE datname=current_database()), extract(epoch FROM pg_postmaster_start_time())::text)"

func databaseIdentity(ctx context.Context, tx pgx.Tx) (string, error) {
	var identity string
	if err := tx.QueryRow(ctx, databaseIdentitySQL).Scan(&identity); err != nil {
		return "", contractError("compare_read", "compare database identity failed")
	}
	return identity, nil
}

const loadWindowRowsSQL = `SELECT symbol, category, state, raw_code, reason_code, to_char(effective_date, 'YYYY-MM-DD'), source, observed_at
FROM public.kr_symbol_trading_flags
WHERE observed_at >= $1 AND observed_at < $2
ORDER BY symbol, category`

func loadWindowRows(ctx context.Context, tx pgx.Tx, window CompareWindow) ([]Row, error) {
	rows, err := tx.Query(ctx, loadWindowRowsSQL, window.From.UTC(), window.To.UTC())
	if err != nil {
		return nil, contractError("compare_read", "compare row read failed")
	}
	defer rows.Close()
	var out []Row
	for rows.Next() {
		var row Row
		var rawCode, reasonCode, effectiveDate pgtype.Text
		var observedAt pgtype.Timestamptz
		if err := rows.Scan(&row.Symbol, &row.Category, &row.State, &rawCode, &reasonCode, &effectiveDate, &row.Source, &observedAt); err != nil {
			return nil, contractError("compare_read", "compare row decode failed")
		}
		if rawCode.Valid {
			value := rawCode.String
			row.RawCode = &value
		}
		if reasonCode.Valid {
			value := reasonCode.String
			row.ReasonCode = &value
		}
		if effectiveDate.Valid {
			value := effectiveDate.String
			row.EffectiveDate = &value
		}
		if !observedAt.Valid {
			return nil, contractError("compare_read", "compare row has no observed_at")
		}
		row.ObservedAt = observedAt.Time.UTC()
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, contractError("compare_read", "compare row read failed")
	}
	return out, nil
}

func validateWindowAndSources(window CompareWindow, sources []string) error {
	if !window.To.After(window.From) {
		return contractError("bad_window", "compare window end must be after its start")
	}
	if len(sources) == 0 {
		return contractError("bad_sources", "compare needs at least one source")
	}
	for _, source := range sources {
		if !ValidSource(source) {
			return contractError("bad_sources", "unknown compare source")
		}
	}
	return nil
}

// CompareDBs compares the rows observed in [From, To) in two separate
// databases, each read under one READ ONLY REPEATABLE READ snapshot. Giving
// both sides the same database is refused: a self-compare is not parity.
func CompareDBs(ctx context.Context, reference, candidate *pgxpool.Pool, window CompareWindow, sources []string) (CompareReport, error) {
	if err := validateWindowAndSources(window, sources); err != nil {
		return CompareReport{}, err
	}
	if reference == nil || candidate == nil {
		return CompareReport{}, contractError("compare_read", "compare needs both databases")
	}
	refTx, err := reference.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return CompareReport{}, contractError("compare_read", "compare reference snapshot failed")
	}
	defer refTx.Rollback(ctx)
	candTx, err := candidate.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return CompareReport{}, contractError("compare_read", "compare candidate snapshot failed")
	}
	defer candTx.Rollback(ctx)
	refIdentity, err := databaseIdentity(ctx, refTx)
	if err != nil {
		return CompareReport{}, err
	}
	candIdentity, err := databaseIdentity(ctx, candTx)
	if err != nil {
		return CompareReport{}, err
	}
	if refIdentity != "" && refIdentity == candIdentity {
		return CompareReport{}, ErrSameDatabase
	}
	refRows, err := loadWindowRows(ctx, refTx, window)
	if err != nil {
		return CompareReport{}, err
	}
	candRows, err := loadWindowRows(ctx, candTx, window)
	if err != nil {
		return CompareReport{}, err
	}
	if err := refTx.Commit(ctx); err != nil {
		return CompareReport{}, contractError("compare_read", "compare reference snapshot failed")
	}
	if err := candTx.Commit(ctx); err != nil {
		return CompareReport{}, contractError("compare_read", "compare candidate snapshot failed")
	}
	return CompareRows(refRows, candRows, window, sources), nil
}

// LoadDryRunRows reads the rows of an event-scheduler kr-trading-flags dry-run
// output file.
func LoadDryRunRows(path string) ([]Row, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, contractError("bad_dry_run_file", "dry-run file is unreadable")
	}
	var file struct {
		DryRun bool  `json:"dry_run"`
		Rows   []Row `json:"rows"`
	}
	if err := json.Unmarshal(data, &file); err != nil {
		return nil, contractError("bad_dry_run_file", "dry-run file is not valid JSON")
	}
	if !file.DryRun {
		return nil, contractError("bad_dry_run_file", "file is not a dry-run output")
	}
	if file.Rows == nil {
		return nil, contractError("bad_dry_run_file", "dry-run output has no rows")
	}
	if err := ValidateRows(file.Rows); err != nil {
		return nil, err
	}
	return file.Rows, nil
}

// CompareDryRun compares the rows a dry run would write against the rows
// stored in the auto_trader reference database in [From, To). When sources is
// empty it is derived from the dry-run rows.
func CompareDryRun(ctx context.Context, reference *pgxpool.Pool, dryRunPath string, window CompareWindow, sources []string) (CompareReport, error) {
	candidateRows, err := LoadDryRunRows(dryRunPath)
	if err != nil {
		return CompareReport{}, err
	}
	if len(sources) == 0 {
		sources = RowSources(candidateRows)
	}
	if err := validateWindowAndSources(window, sources); err != nil {
		return CompareReport{}, err
	}
	if reference == nil {
		return CompareReport{}, contractError("compare_read", "compare needs the reference database")
	}
	refTx, err := reference.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return CompareReport{}, contractError("compare_read", "compare reference snapshot failed")
	}
	defer refTx.Rollback(ctx)
	refRows, err := loadWindowRows(ctx, refTx, window)
	if err != nil {
		return CompareReport{}, err
	}
	if err := refTx.Commit(ctx); err != nil {
		return CompareReport{}, contractError("compare_read", "compare reference snapshot failed")
	}
	return CompareRows(refRows, candidateRows, window, sources), nil
}

// IsSameDatabase reports whether err is the same-database refusal.
func IsSameDatabase(err error) bool {
	return errors.Is(err, ErrSameDatabase)
}
