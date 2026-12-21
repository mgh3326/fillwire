package fnguide

import (
	"context"
	"errors"
	"io"
	"math/big"
	"net"
	"sort"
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

var requiredUniverseColumns = []string{"symbol", "exchange", "security_type", "is_active"}

var requiredWriterPrivileges = map[string][]string{
	"financial_statement_values": {
		"INSERT:source,market,symbol,category,account_code,account_name,account_group,qualifier,period_end,period_scope,period_label,value,value_reason,unit,digit,line_level,parent_account_code,line_seq,revision_seq,observed_date,first_received_at",
		"SELECT:id,source,symbol,category,account_code,account_name,account_group,qualifier,period_end,period_scope,revision_seq,value,value_reason,unit",
	},
	"financial_statement_confirmations": {
		"INSERT:observation_id,value_id",
		"SELECT:id,observation_id,value_id",
	},
	"collection_observations": {
		"INSERT:source,dataset,page,symbol,observed_date,fetched_at,source_url,company_name,status,reason,row_count",
		"SELECT:id,source,dataset,page,symbol,observed_date",
	},
	"consensus_estimates": {
		"INSERT:source,market,symbol,metric,lookback,source_label,value,value_reason,unit,digit,revision_seq,observed_date,first_received_at",
		"SELECT:source,symbol,metric,lookback,observed_date,revision_seq",
	},
	"analyst_reports": {
		"INSERT:source,symbol,report_hash,report_date,broker,analyst,title,source_report_id,first_received_at",
		"SELECT:source,symbol,report_hash",
	},
}

var requiredSequences = []string{
	"public.financial_statement_values_id_seq",
	"public.financial_statement_confirmations_id_seq",
	"public.collection_observations_id_seq",
	"public.consensus_estimates_id_seq",
	"public.analyst_reports_id_seq",
}

func RequiredWriterPrivileges() map[string][]string {
	out := map[string][]string{}
	for table, entries := range requiredWriterPrivileges {
		out[table] = append([]string(nil), entries...)
	}
	return out
}

func RequiredUniverseColumns() []string {
	return append([]string(nil), requiredUniverseColumns...)
}

func RequiredSequences() []string {
	return append([]string(nil), requiredSequences...)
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
	store := &PGStore{pool: pool, role: role}
	if err := store.CheckUniverse(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return store, nil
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

func (s *PGStore) Close() {
	if s != nil && s.pool != nil {
		s.pool.Close()
	}
}

func (s *PGStore) CheckUniverse(ctx context.Context) error {
	for _, column := range requiredUniverseColumns {
		allowed, err := s.hasColumnPrivilege(ctx, "kr_symbol_universe", column, "SELECT")
		if err != nil {
			return ErrConnection
		}
		if !allowed {
			return ErrMissingPrivilege
		}
	}
	return nil
}

func (s *PGStore) CheckWriter(ctx context.Context) error {
	for table, entries := range requiredWriterPrivileges {
		for _, entry := range entries {
			parts := strings.SplitN(entry, ":", 2)
			for _, column := range strings.Split(parts[1], ",") {
				allowed, err := s.hasColumnPrivilege(ctx, table, column, parts[0])
				if err != nil {
					return ErrConnection
				}
				if !allowed {
					return ErrMissingPrivilege
				}
			}
		}
	}
	for _, sequence := range requiredSequences {
		var allowed bool
		if err := s.pool.QueryRow(ctx, `SELECT has_sequence_privilege(current_user, $1, 'USAGE')`, sequence).Scan(&allowed); err != nil {
			return ErrConnection
		}
		if !allowed {
			return ErrMissingPrivilege
		}
	}
	return nil
}

func (s *PGStore) hasColumnPrivilege(ctx context.Context, table, column, privilege string) (bool, error) {
	var allowed bool
	err := s.pool.QueryRow(ctx, `SELECT has_column_privilege(current_user, $1, $2, $3)`, "public."+table, column, privilege).Scan(&allowed)
	return allowed, err
}

const universeSQL = `SELECT symbol FROM public.kr_symbol_universe
WHERE is_active IS TRUE AND exchange IN ('KOSPI','KOSDAQ') AND security_type='STOCK' AND symbol ~ '^[0-9]{6}$'
ORDER BY symbol`

const universeExcludedSQL = `SELECT count(*) FROM public.kr_symbol_universe
WHERE is_active IS TRUE AND exchange IN ('KOSPI','KOSDAQ') AND security_type='STOCK' AND symbol !~ '^[0-9]{6}$'`

func (s *PGStore) LoadUniverse(ctx context.Context, limit int) ([]string, int, error) {
	if s == nil || s.pool == nil {
		return nil, 0, errors.New("fnguide: database unavailable")
	}
	query := universeSQL
	args := []any{}
	if limit > 0 {
		query += " LIMIT $1"
		args = append(args, limit)
	}
	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	var symbols []string
	for rows.Next() {
		var symbol string
		if err := rows.Scan(&symbol); err != nil {
			return nil, 0, err
		}
		symbols = append(symbols, symbol)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	var excluded int
	if err := s.pool.QueryRow(ctx, universeExcludedSQL).Scan(&excluded); err != nil {
		return nil, 0, err
	}
	return symbols, excluded, nil
}

const completedPagesSQL = `SELECT symbol,page,dataset FROM public.collection_observations
WHERE source=$1 AND observed_date=$2`

func (s *PGStore) LoadCompletedPages(ctx context.Context, observed time.Time) (map[PageKey]struct{}, error) {
	rows, err := s.pool.Query(ctx, completedPagesSQL, StorageSource, dateOnly(observed))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	completed := map[PageKey]struct{}{}
	for rows.Next() {
		var key PageKey
		var dataset string
		if err := rows.Scan(&key.Symbol, &key.Page, &dataset); err != nil {
			return nil, err
		}
		if dataset == DatasetOf(key.Page) {
			completed[key] = struct{}{}
		}
	}
	return completed, rows.Err()
}

type WriteOutcome struct {
	Symbol              string `json:"symbol"`
	Page                string `json:"page"`
	ObservedDate        string `json:"observed_date"`
	Inserted            bool   `json:"inserted"`
	StatementRows       int    `json:"statement_rows_written"`
	StatementsUnchanged int    `json:"statements_unchanged"`
	EstimateRows        int    `json:"estimate_rows_written"`
	ReportRows          int    `json:"report_rows_written"`
	ConfirmationRows    int    `json:"confirmation_rows"`
}

const observationInsertSQL = `INSERT INTO public.collection_observations
(source,dataset,page,symbol,observed_date,fetched_at,source_url,company_name,status,reason,row_count)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
ON CONFLICT ON CONSTRAINT uq_collection_observations_page_day DO NOTHING
RETURNING id`

const revisionInsertSQL = `INSERT INTO public.financial_statement_values
(source,market,symbol,category,account_code,account_name,account_group,qualifier,period_end,period_scope,period_label,value,value_reason,unit,digit,line_level,parent_account_code,line_seq,revision_seq,observed_date,first_received_at)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21)
RETURNING id`

const confirmationInsertSQL = `INSERT INTO public.financial_statement_confirmations (observation_id,value_id) VALUES ($1,$2)`

const estimateInsertSQL = `INSERT INTO public.consensus_estimates
(source,market,symbol,metric,lookback,source_label,value,value_reason,unit,digit,revision_seq,observed_date,first_received_at)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
ON CONFLICT ON CONSTRAINT uq_consensus_estimates_observation_revision DO NOTHING`

const reportInsertSQL = `INSERT INTO public.analyst_reports
(source,symbol,report_hash,report_date,broker,analyst,title,source_report_id,first_received_at)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
ON CONFLICT ON CONSTRAINT uq_analyst_reports_natural DO NOTHING`

const revisionHistorySQL = `SELECT v.category,v.account_code,v.account_name,v.account_group,v.qualifier,v.period_end,v.period_scope,
o.observed_date,v.revision_seq,v.id,v.value::text,v.value_reason,c.id,v.unit
FROM public.financial_statement_values v
JOIN public.financial_statement_confirmations c ON c.value_id=v.id
JOIN public.collection_observations o ON o.id=c.observation_id
WHERE v.source=$1 AND v.symbol=$2 AND v.category=ANY($3)`

func insertRowsAffected(tag pgconn.CommandTag) int {
	return int(tag.RowsAffected())
}

func (s *PGStore) WritePage(ctx context.Context, parsed ParsedPage) (WriteOutcome, error) {
	if s == nil || s.pool == nil {
		return WriteOutcome{}, errors.New("fnguide: database unavailable")
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return WriteOutcome{}, err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	outcome, err := writePageTx(ctx, tx, parsed)
	if err != nil {
		return WriteOutcome{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return WriteOutcome{}, err
	}
	return outcome, nil
}

func writePageTx(ctx context.Context, tx pgx.Tx, parsed ParsedPage) (WriteOutcome, error) {
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`, "financial_data:"+parsed.Symbol); err != nil {
		return WriteOutcome{}, err
	}
	var observationID int64
	err := tx.QueryRow(ctx, observationInsertSQL,
		StorageSource, DatasetOf(parsed.Page), parsed.Page, parsed.Symbol, dateOnly(parsed.ObservedDate), parsed.FetchedAt, parsed.SourceURL,
		parsed.CompanyName, parsed.Status, parsed.Reason, parsed.ValueCount(),
	).Scan(&observationID)
	outcome := WriteOutcome{Symbol: parsed.Symbol, Page: parsed.Page, ObservedDate: dateOnly(parsed.ObservedDate).Format(time.DateOnly)}
	if errors.Is(err, pgx.ErrNoRows) {
		return outcome, nil
	}
	if err != nil {
		return WriteOutcome{}, err
	}
	outcome.Inserted = true
	statementRows, unchanged, confirmations, err := writeStatementsTx(ctx, tx, parsed, observationID)
	if err != nil {
		return WriteOutcome{}, err
	}
	outcome.StatementRows = statementRows
	outcome.StatementsUnchanged = unchanged
	outcome.ConfirmationRows = confirmations
	for _, estimate := range parsed.Estimates {
		tag, err := tx.Exec(ctx, estimateInsertSQL,
			StorageSource, "kr", parsed.Symbol, estimate.Metric, estimate.Lookback, estimate.SourceLabel,
			numericArg(estimate.Value), estimate.ValueReason, estimate.Unit, estimate.Digit, 1, dateOnly(parsed.ObservedDate), parsed.FetchedAt,
		)
		if err != nil {
			return WriteOutcome{}, err
		}
		outcome.EstimateRows += insertRowsAffected(tag)
	}
	for _, report := range parsed.Reports {
		tag, err := tx.Exec(ctx, reportInsertSQL,
			StorageSource, parsed.Symbol, report.ReportHash, report.ReportDate, report.Broker, report.Analyst, report.Title, report.SourceReportID, parsed.FetchedAt,
		)
		if err != nil {
			return WriteOutcome{}, err
		}
		outcome.ReportRows += insertRowsAffected(tag)
	}
	return outcome, nil
}

type confirmedRevision struct {
	ObservedDate   time.Time
	RevisionSeq    int
	ValueID        int64
	Value          *string
	ValueReason    *string
	Unit           *string
	ConfirmationID int64
}

type statementWritePlan struct {
	Fact          StatementFact
	NewRevision   bool
	RevisionSeq   int
	ValueID       int64
	ExistingValue bool
}

func readRevisionHistory(ctx context.Context, tx pgx.Tx, symbol string, categories []string) (map[FactKey][]confirmedRevision, error) {
	rows, err := tx.Query(ctx, revisionHistorySQL, StorageSource, symbol, categories)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	history := map[FactKey][]confirmedRevision{}
	for rows.Next() {
		var key FactKey
		var record confirmedRevision
		if err := rows.Scan(&key.Category, &key.AccountCode, &key.AccountName, &key.AccountGroup, &key.Qualifier, &key.PeriodEnd, &key.PeriodScope,
			&record.ObservedDate, &record.RevisionSeq, &record.ValueID, &record.Value, &record.ValueReason, &record.ConfirmationID, &record.Unit); err != nil {
			return nil, err
		}
		key.PeriodEnd = dateOnly(key.PeriodEnd)
		record.ObservedDate = dateOnly(record.ObservedDate)
		history[key] = append(history[key], record)
	}
	return history, rows.Err()
}

func writeStatementsTx(ctx context.Context, tx pgx.Tx, parsed ParsedPage, observationID int64) (int, int, int, error) {
	if len(parsed.Statements) == 0 {
		return 0, 0, 0, nil
	}
	categorySet := map[string]bool{}
	for _, fact := range parsed.Statements {
		categorySet[fact.Category] = true
	}
	categories := make([]string, 0, len(categorySet))
	for category := range categorySet {
		categories = append(categories, category)
	}
	sort.Strings(categories)
	history, err := readRevisionHistory(ctx, tx, parsed.Symbol, categories)
	if err != nil {
		return 0, 0, 0, err
	}
	plans := planStatementWrites(parsed.Statements, history, dateOnly(parsed.ObservedDate))
	confirmed := map[FactKey]int64{}
	revisions := 0
	unchanged := 0
	for _, plan := range plans {
		if !plan.NewRevision {
			confirmed[plan.Fact.Key()] = plan.ValueID
			unchanged++
			continue
		}
		fact := plan.Fact
		var valueID int64
		if err := tx.QueryRow(ctx, revisionInsertSQL,
			StorageSource, "kr", parsed.Symbol, fact.Category, fact.AccountCode, fact.AccountName, fact.AccountGroup, fact.Qualifier,
			dateOnly(fact.PeriodEnd), fact.PeriodScope, fact.PeriodLabel, numericArg(fact.Value), fact.ValueReason, fact.Unit, fact.Digit,
			fact.LineLevel, fact.ParentAccountCode, fact.LineSeq, plan.RevisionSeq, dateOnly(parsed.ObservedDate), parsed.FetchedAt,
		).Scan(&valueID); err != nil {
			return 0, 0, 0, err
		}
		confirmed[fact.Key()] = valueID
		revisions++
	}
	if len(confirmed) != len(parsed.Statements) {
		return 0, 0, 0, errors.New("a page fact has no revision to confirm")
	}
	confirmations := 0
	for _, fact := range parsed.Statements {
		if _, err := tx.Exec(ctx, confirmationInsertSQL, observationID, confirmed[fact.Key()]); err != nil {
			return 0, 0, 0, err
		}
		confirmations++
	}
	return revisions, unchanged, confirmations, nil
}

func planStatementWrites(facts []StatementFact, history map[FactKey][]confirmedRevision, observedDate time.Time) []statementWritePlan {
	plans := make([]statementWritePlan, 0, len(facts))
	observedDate = dateOnly(observedDate)
	for _, fact := range facts {
		revisions := history[fact.Key()]
		var previous *confirmedRevision
		maxRevision := 0
		for index := range revisions {
			record := &revisions[index]
			if record.RevisionSeq > maxRevision {
				maxRevision = record.RevisionSeq
			}
			if dateOnly(record.ObservedDate).After(observedDate) {
				continue
			}
			if previous == nil || dateOnly(record.ObservedDate).After(dateOnly(previous.ObservedDate)) ||
				(dateOnly(record.ObservedDate).Equal(dateOnly(previous.ObservedDate)) && record.ConfirmationID > previous.ConfirmationID) {
				previous = record
			}
		}
		if previous != nil && statementStateEqual(previous.Value, previous.ValueReason, fact.Value, fact.ValueReason) {
			plans = append(plans, statementWritePlan{Fact: fact, ValueID: previous.ValueID, ExistingValue: true})
			continue
		}
		plans = append(plans, statementWritePlan{Fact: fact, NewRevision: true, RevisionSeq: maxRevision + 1})
	}
	return plans
}

func statementStateEqual(previousValue, previousReason, value, reason *string) bool {
	if (previousReason == nil) != (reason == nil) {
		return false
	}
	if previousReason != nil && *previousReason != *reason {
		return false
	}
	return decimalEqual(previousValue, value)
}

func decimalEqual(a, b *string) bool {
	if (a == nil) != (b == nil) {
		return false
	}
	if a == nil {
		return true
	}
	left, leftOK := new(big.Rat).SetString(*a)
	right, rightOK := new(big.Rat).SetString(*b)
	if !leftOK || !rightOK {
		return *a == *b
	}
	return left.Cmp(right) == 0
}

func numericArg(value *string) any {
	if value == nil {
		return nil
	}
	text := *value
	negative := strings.HasPrefix(text, "-")
	unsigned := strings.TrimPrefix(text, "-")
	parts := strings.SplitN(unsigned, ".", 2)
	digits := parts[0]
	exponent := 0
	if len(parts) == 2 {
		digits += parts[1]
		exponent = -len(parts[1])
	}
	integer, ok := new(big.Int).SetString(digits, 10)
	if !ok {
		return nil
	}
	if negative {
		integer.Neg(integer)
	}
	return pgtype.Numeric{Int: integer, Exp: int32(exponent), Valid: true}
}

func IsTransientWriteError(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code == "40001" || pgErr.Code == "40P01"
	}
	if pgconn.SafeToRetry(err) {
		return true
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr)
}
