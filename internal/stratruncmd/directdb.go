package stratruncmd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mgh3326/fillwire/internal/dbconn"
	"github.com/mgh3326/fillwire/internal/kst"
)

// The direct Postgres source reads the same AT tables the read APIs serve:
// level plans from public.level_plan_batches + public.level_plans, and strategy
// registry config from public.operator_watchlist_current +
// public.strategy_stage_events. Every read runs in one REPEATABLE READ, READ
// ONLY transaction with a statement timeout, through the read-only
// fillwire_marketdata_login (at_marketdata_writer) grants.
const (
	plansSourceHTTP = "http"
	plansSourceDB   = "db"

	defaultDSNEnv          = "FILLWIRE_MARKETDATA_DSN"
	directReadTimeout      = 5 * time.Second
	directMaxConns         = 2
	directStatementTimeout = "5000ms"
)

// directAT is the selected database read source. Tests inject a fake pool; Run
// wires the pgx implementation.
type directAT interface {
	levelPlans(ctx context.Context, market string) (plansResponseV2, error)
	registryConfig(ctx context.Context, market string) (registrySnapshot, error)
}

func (o options) planSource() string {
	if o.plansSource == "" {
		return plansSourceHTTP
	}
	return o.plansSource
}

func (o options) hasConfirmedPlanSource() bool {
	if o.planSource() == plansSourceDB {
		return o.direct != nil && o.plansURL == "" && o.plansFixture == ""
	}
	return o.plansURL != "" && o.plansFixture == ""
}

func (o options) hasPlanSource() bool {
	if o.planSource() == plansSourceDB {
		return o.direct != nil && o.plansURL == "" && o.plansFixture == ""
	}
	return (o.plansURL == "") != (o.plansFixture == "")
}

type directRows interface {
	Next() bool
	Scan(dest ...any) error
	Err() error
	Close()
}

type directTx interface {
	Query(ctx context.Context, sql string, args ...any) (directRows, error)
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Rollback(ctx context.Context) error
}

type directPool interface {
	BeginTx(ctx context.Context, opts pgx.TxOptions) (directTx, error)
}

type pgxDirectPool struct{ *pgxpool.Pool }

func (p pgxDirectPool) BeginTx(ctx context.Context, opts pgx.TxOptions) (directTx, error) {
	tx, err := p.Pool.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return pgxDirectTx{tx}, nil
}

type pgxDirectTx struct{ pgx.Tx }

func (t pgxDirectTx) Query(ctx context.Context, sql string, args ...any) (directRows, error) {
	return t.Tx.Query(ctx, sql, args...)
}

func (t pgxDirectTx) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	return t.Tx.Exec(ctx, sql, args...)
}

type pgDirectDB struct {
	pool    directPool
	timeout time.Duration
}

func directPoolConfig(dsn string) (*pgxpool.Config, error) {
	cfg, err := dbconn.ParsePool(dsn, dbconn.AllowPlaintext)
	if err != nil {
		return nil, errors.New("stratrun: direct database DSN does not parse")
	}
	cfg.MaxConns = directMaxConns
	cfg.ConnConfig.ConnectTimeout = directReadTimeout
	cfg.ConnConfig.RuntimeParams["application_name"] = "fillwire-stratrun"
	cfg.ConnConfig.RuntimeParams["default_transaction_read_only"] = "on"
	cfg.ConnConfig.RuntimeParams["statement_timeout"] = fmt.Sprint(directReadTimeout.Milliseconds())
	return cfg, nil
}

func openDirectDB(ctx context.Context, dsn string) (*pgDirectDB, func(), error) {
	cfg, err := directPoolConfig(dsn)
	if err != nil {
		return nil, nil, err
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, nil, errors.New("stratrun: direct database pool failed")
	}
	pingCtx, cancelPing := context.WithTimeout(ctx, directReadTimeout)
	defer cancelPing()
	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()
		return nil, nil, errors.New("stratrun: direct database connection failed")
	}
	return newPGDirectDB(pgxDirectPool{pool}, directReadTimeout), pool.Close, nil
}

func newPGDirectDB(pool directPool, timeout time.Duration) *pgDirectDB {
	if timeout <= 0 {
		timeout = directReadTimeout
	}
	return &pgDirectDB{pool: pool, timeout: timeout}
}

func (d *pgDirectDB) withReadTx(ctx context.Context, fn func(context.Context, directTx) error) error {
	readCtx, cancel := context.WithTimeout(ctx, d.timeout)
	defer cancel()
	tx, err := d.pool.BeginTx(readCtx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return errors.New("stratrun: direct database read failed")
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 2*time.Second)
		defer stop()
		_ = tx.Rollback(cleanup)
	}()
	if _, err := tx.Exec(readCtx, "SET LOCAL statement_timeout = '"+directStatementTimeout+"'"); err != nil {
		return errors.New("stratrun: direct database read failed")
	}
	if err := fn(readCtx, tx); err != nil {
		return err
	}
	return nil
}

func queryRows(ctx context.Context, tx directTx, sql string, columns int, args ...any) ([][]any, error) {
	rows, err := tx.Query(ctx, sql, args...)
	if err != nil {
		return nil, errors.New("stratrun: direct database read failed")
	}
	defer rows.Close()
	var out [][]any
	for rows.Next() {
		row := make([]any, columns)
		dest := make([]any, columns)
		for i := range dest {
			dest[i] = &row[i]
		}
		if err := rows.Scan(dest...); err != nil {
			return nil, errors.New("stratrun: direct database read failed")
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, errors.New("stratrun: direct database read failed")
	}
	return out, nil
}

// levelPlanBatchSQL mirrors auto_trader app/services/level_plans/service.py
// _BATCH: newest batch for the market, excluding the krx_mock account batch
// stored under the same market (live_batch_predicate).
const levelPlanBatchSQL = `
SELECT id, market, observed_at, cutoff_at, session_date, rules_version,
       COALESCE(params::text, '{}'), watchlist_state, warnings, plan_count
  FROM public.level_plan_batches
 WHERE market = $1 AND params ->> 'account' IS DISTINCT FROM 'kis_mock'
 ORDER BY observed_at DESC, id DESC
 LIMIT 1`

// levelPlanRowsSQL mirrors auto_trader _V2_PLAN_COLUMNS over _ROWS_V2: every
// row of the selected batch, ordered by symbol. Numerics are cast to text and
// normalized in Go exactly as v2.plain does; timestamps stay timestamptz.
const levelPlanRowsSQL = `
SELECT
  level_plans.id,
  level_plans.batch_id,
  level_plans.symbol,
  level_plans.plan_version,
  level_plans.state,
  level_plans.reason_code,
  level_plans.rationale_codes,
  level_plans.quote_currency,
  CAST(level_plans.quantity AS text),
  CAST(level_plans.notional AS text),
  CAST(level_plans.sell_target_price AS text),
  CAST(level_plans.stop_price AS text),
  CAST(level_plans.invalidation_price AS text),
  level_plans.valid_until,
  CAST(level_plans.budget AS text),
  level_plans.budget_source,
  level_plans.data_cutoff,
  level_plans.last_bar_at,
  level_plans.mock_only,
  CAST(level_plans.atr AS text),
  CAST(level_plans.support_price AS text),
  CAST(level_plans.resistance_price AS text),
  level_plans.reason_detail,
  level_plans.input_sha256,
  CAST(level_plans.buy_limit_price AS text),
  CAST(level_plans.buy_max_price AS text),
  COALESCE(CAST(level_plans.scoring_run_id AS text), level_plans.inputs ->> 'scoring_run_id'),
  level_plans.session,
  level_plans.venue,
  level_plans.account_type,
  level_plans.side,
  level_plans.rule_version,
  level_plans.horizon,
  level_plans.trigger_kind,
  COALESCE(level_plans.trigger_params::text, 'null'),
  level_plans.price_method,
  CAST(level_plans.price_lower AS text),
  CAST(level_plans.price_upper AS text),
  COALESCE(level_plans.price_params::text, 'null'),
  level_plans.judgement,
  level_plans.thesis_state,
  level_plans.next_review_date,
  level_plans.inputs ->> 'scoring_board',
  CAST(level_plans.inputs ->> 'scoring_rank' AS integer),
  level_plans.inputs ->> 'scoring_score',
  COALESCE((level_plans.inputs -> 'held')::text, 'null')
FROM public.level_plans
WHERE level_plans.batch_id = $1
ORDER BY level_plans.symbol`

const (
	dbPlanID = iota
	dbPlanBatchID
	dbPlanSymbol
	dbPlanVersion
	dbPlanState
	dbPlanReasonCode
	dbPlanRationaleCodes
	dbPlanQuoteCurrency
	dbPlanQuantity
	dbPlanNotional
	dbPlanSellTargetPrice
	dbPlanStopPrice
	dbPlanInvalidationPrice
	dbPlanValidUntil
	dbPlanBudget
	dbPlanBudgetSource
	dbPlanDataCutoff
	dbPlanLastBarAt
	dbPlanMockOnly
	dbPlanAtr
	dbPlanSupportPrice
	dbPlanResistancePrice
	dbPlanReasonDetail
	dbPlanInputSHA256
	dbPlanBuyLimitPrice
	dbPlanBuyMaxPrice
	dbPlanScoringRunID
	dbPlanSession
	dbPlanVenue
	dbPlanAccountType
	dbPlanSide
	dbPlanRuleVersion
	dbPlanHorizon
	dbPlanTriggerKind
	dbPlanTriggerParams
	dbPlanPriceMethod
	dbPlanPriceLower
	dbPlanPriceUpper
	dbPlanPriceParams
	dbPlanJudgement
	dbPlanThesisState
	dbPlanNextReviewDate
	dbPlanScoringBoard
	dbPlanScoringRank
	dbPlanScoringScore
	dbPlanHeld
	dbPlanCols
)

type planBatchDB struct {
	ID             int64
	Market         string
	ObservedAt     time.Time
	CutoffAt       time.Time
	SessionDate    string
	RulesVersion   string
	Params         json.RawMessage
	WatchlistState string
	Warnings       []string
	PlanCount      int
}

func planRowError(field string) error {
	return errors.New("stratrun: level plans database row: invalid " + field)
}

func asInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case int64:
		return n, true
	case int32:
		return int64(n), true
	case int:
		return int64(n), true
	case int16:
		return int64(n), true
	case int8:
		return int64(n), true
	}
	return 0, false
}

func dbFieldAt(raw []any, i int, field string) (any, error) {
	if i < 0 || i >= len(raw) {
		return nil, planRowError(field)
	}
	return raw[i], nil
}

func dbString(raw []any, i int, field string) (string, error) {
	v, err := dbFieldAt(raw, i, field)
	if err != nil {
		return "", err
	}
	s, ok := v.(string)
	if !ok {
		return "", planRowError(field)
	}
	return s, nil
}

func dbOptString(raw []any, i int, field string) (*string, error) {
	v, err := dbFieldAt(raw, i, field)
	if err != nil {
		return nil, err
	}
	if v == nil {
		return nil, nil
	}
	s, ok := v.(string)
	if !ok {
		return nil, planRowError(field)
	}
	return &s, nil
}

func dbInt64(raw []any, i int, field string) (int64, error) {
	v, err := dbFieldAt(raw, i, field)
	if err != nil {
		return 0, err
	}
	n, ok := asInt64(v)
	if !ok {
		return 0, planRowError(field)
	}
	return n, nil
}

func dbOptInt64(raw []any, i int, field string) (*int64, error) {
	v, err := dbFieldAt(raw, i, field)
	if err != nil {
		return nil, err
	}
	if v == nil {
		return nil, nil
	}
	n, ok := asInt64(v)
	if !ok {
		return nil, planRowError(field)
	}
	return &n, nil
}

func dbInt(raw []any, i int, field string) (int, error) {
	n, err := dbInt64(raw, i, field)
	return int(n), err
}

func dbBool(raw []any, i int, field string) (bool, error) {
	v, err := dbFieldAt(raw, i, field)
	if err != nil {
		return false, err
	}
	b, ok := v.(bool)
	if !ok {
		return false, planRowError(field)
	}
	return b, nil
}

func dbTime(raw []any, i int, field string) (time.Time, error) {
	v, err := dbFieldAt(raw, i, field)
	if err != nil {
		return time.Time{}, err
	}
	t, ok := v.(time.Time)
	if !ok {
		return time.Time{}, planRowError(field)
	}
	return t, nil
}

func dbOptTime(raw []any, i int, field string) (*time.Time, error) {
	v, err := dbFieldAt(raw, i, field)
	if err != nil {
		return nil, err
	}
	if v == nil {
		return nil, nil
	}
	t, ok := v.(time.Time)
	if !ok {
		return nil, planRowError(field)
	}
	return &t, nil
}

func dbDate(raw []any, i int, field string) (string, error) {
	v, err := dbFieldAt(raw, i, field)
	if err != nil {
		return "", err
	}
	t, ok := v.(time.Time)
	if !ok {
		return "", planRowError(field)
	}
	return t.Format("2006-01-02"), nil
}

func dbOptDate(raw []any, i int, field string) (*string, error) {
	v, err := dbFieldAt(raw, i, field)
	if err != nil {
		return nil, err
	}
	if v == nil {
		return nil, nil
	}
	t, ok := v.(time.Time)
	if !ok {
		return nil, planRowError(field)
	}
	s := t.Format("2006-01-02")
	return &s, nil
}

func dbStrings(raw []any, i int, field string) ([]string, error) {
	v, err := dbFieldAt(raw, i, field)
	if err != nil {
		return nil, err
	}
	if v == nil {
		return []string{}, nil
	}
	switch s := v.(type) {
	case []string:
		out := append([]string{}, s...)
		return out, nil
	case []any:
		out := make([]string, 0, len(s))
		for _, e := range s {
			str, ok := e.(string)
			if !ok {
				return nil, planRowError(field)
			}
			out = append(out, str)
		}
		return out, nil
	}
	return nil, planRowError(field)
}

// dbFieldReader reads one scanned row left to right, keeping the first error.
type dbFieldReader struct {
	raw []any
	err error
}

func (r *dbFieldReader) str(i int, field string) string {
	if r.err != nil {
		return ""
	}
	s, err := dbString(r.raw, i, field)
	if err != nil {
		r.err = err
	}
	return s
}

func (r *dbFieldReader) needStr(i int, field string) string {
	if r.err != nil {
		return ""
	}
	p, err := dbOptString(r.raw, i, field)
	if err != nil {
		r.err = err
		return ""
	}
	if p == nil {
		r.err = planRowError(field)
		return ""
	}
	return *p
}

func (r *dbFieldReader) optStr(i int, field string) *string {
	if r.err != nil {
		return nil
	}
	p, err := dbOptString(r.raw, i, field)
	if err != nil {
		r.err = err
		return nil
	}
	return p
}

func (r *dbFieldReader) int64(i int, field string) int64 {
	if r.err != nil {
		return 0
	}
	n, err := dbInt64(r.raw, i, field)
	if err != nil {
		r.err = err
	}
	return n
}

func (r *dbFieldReader) optInt64(i int, field string) *int64 {
	if r.err != nil {
		return nil
	}
	n, err := dbOptInt64(r.raw, i, field)
	if err != nil {
		r.err = err
		return nil
	}
	return n
}

func (r *dbFieldReader) boolean(i int, field string) bool {
	if r.err != nil {
		return false
	}
	b, err := dbBool(r.raw, i, field)
	if err != nil {
		r.err = err
	}
	return b
}

func (r *dbFieldReader) timestamp(i int, field string) time.Time {
	if r.err != nil {
		return time.Time{}
	}
	t, err := dbTime(r.raw, i, field)
	if err != nil {
		r.err = err
	}
	return t
}

func (r *dbFieldReader) optTimestamp(i int, field string) *time.Time {
	if r.err != nil {
		return nil
	}
	t, err := dbOptTime(r.raw, i, field)
	if err != nil {
		r.err = err
		return nil
	}
	return t
}

func (r *dbFieldReader) optDate(i int, field string) *string {
	if r.err != nil {
		return nil
	}
	d, err := dbOptDate(r.raw, i, field)
	if err != nil {
		r.err = err
		return nil
	}
	return d
}

func (r *dbFieldReader) strings(i int, field string) []string {
	if r.err != nil {
		return nil
	}
	out, err := dbStrings(r.raw, i, field)
	if err != nil {
		r.err = err
		return nil
	}
	return out
}

func parseLevelPlanBatch(raw []any) (planBatchDB, error) {
	if len(raw) != 10 {
		return planBatchDB{}, planRowError("batch shape")
	}
	id, err := dbInt64(raw, 0, "batch id")
	if err != nil {
		return planBatchDB{}, err
	}
	market, err := dbString(raw, 1, "batch market")
	if err != nil {
		return planBatchDB{}, err
	}
	observedAt, err := dbTime(raw, 2, "batch observed_at")
	if err != nil {
		return planBatchDB{}, err
	}
	cutoffAt, err := dbTime(raw, 3, "batch cutoff_at")
	if err != nil {
		return planBatchDB{}, err
	}
	sessionDate, err := dbDate(raw, 4, "batch session_date")
	if err != nil {
		return planBatchDB{}, err
	}
	rulesVersion, err := dbString(raw, 5, "batch rules_version")
	if err != nil {
		return planBatchDB{}, err
	}
	paramsText, err := dbString(raw, 6, "batch params")
	if err != nil {
		return planBatchDB{}, err
	}
	watchlistState, err := dbString(raw, 7, "batch watchlist_state")
	if err != nil {
		return planBatchDB{}, err
	}
	warnings, err := dbStrings(raw, 8, "batch warnings")
	if err != nil {
		return planBatchDB{}, err
	}
	planCount, err := dbInt(raw, 9, "batch plan_count")
	if err != nil {
		return planBatchDB{}, err
	}
	trimmed := strings.TrimSpace(paramsText)
	if trimmed == "" || trimmed == "null" {
		trimmed = "{}"
	}
	var params map[string]any
	dec := json.NewDecoder(bytes.NewReader([]byte(trimmed)))
	dec.UseNumber()
	if err := dec.Decode(&params); err != nil || params == nil {
		return planBatchDB{}, planRowError("batch params")
	}
	canonical, err := json.Marshal(params)
	if err != nil {
		return planBatchDB{}, planRowError("batch params")
	}
	return planBatchDB{
		ID: id, Market: market, ObservedAt: observedAt, CutoffAt: cutoffAt,
		SessionDate: sessionDate, RulesVersion: rulesVersion, Params: canonical,
		WatchlistState: watchlistState, Warnings: warnings, PlanCount: planCount,
	}, nil
}

func (d *pgDirectDB) levelPlans(ctx context.Context, market string) (plansResponseV2, error) {
	var resp plansResponseV2
	err := d.withReadTx(ctx, func(ctx context.Context, tx directTx) error {
		batchRows, err := queryRows(ctx, tx, levelPlanBatchSQL, 10, market)
		if err != nil {
			return err
		}
		if len(batchRows) == 0 {
			resp = plansResponseV2{Success: false, Error: "no_batch", Market: market}
			normalizeLevelPlansResponse(&resp)
			return nil
		}
		batch, err := parseLevelPlanBatch(batchRows[0])
		if err != nil {
			return err
		}
		planRows, err := queryRows(ctx, tx, levelPlanRowsSQL, dbPlanCols, batch.ID)
		if err != nil {
			return err
		}
		resp, err = buildLevelPlansResponse(batch, planRows)
		if err != nil {
			return err
		}
		return nil
	})
	return resp, err
}

func buildLevelPlansResponse(batch planBatchDB, rawRows [][]any) (plansResponseV2, error) {
	var params map[string]json.RawMessage
	if err := json.Unmarshal(batch.Params, &params); err != nil {
		return plansResponseV2{}, planRowError("batch params")
	}
	var scoringRun *string
	if raw, ok := params["scoring_run_id"]; ok && !bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return plansResponseV2{}, planRowError("params.scoring_run_id")
		}
		scoringRun = &s
	}
	rows := make([]planRowV2, 0, len(rawRows))
	for _, raw := range rawRows {
		row, err := planRowFromDB(raw, batch)
		if err != nil {
			return plansResponseV2{}, err
		}
		rows = append(rows, row)
	}
	resp := plansResponseV2{
		Success: true, SchemaVersion: levelPlansSchema, Market: batch.Market,
		BatchID: batch.ID, ScoringRunID: scoringRun,
		GeneratedAt: batch.ObservedAt, CutoffAt: batch.CutoffAt,
		SessionDate: batch.SessionDate, RulesVersion: batch.RulesVersion,
		Params: batch.Params, WatchlistState: batch.WatchlistState,
		Warnings: batch.Warnings, PlanCount: batch.PlanCount, Plans: rows,
	}
	normalizeLevelPlansResponse(&resp)
	return resp, nil
}

const decimalContextPrecision = 28

func plainDecimalText(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return s
	}
	sign := ""
	if strings.HasPrefix(s, "+") {
		s = s[1:]
	} else if strings.HasPrefix(s, "-") {
		sign = "-"
		s = s[1:]
	}
	if strings.ContainsAny(s, "eE") {
		// numeric::text from PostgreSQL never uses exponent form.
		return sign + s
	}
	intPart, frac, _ := strings.Cut(s, ".")
	digits := intPart + frac
	pointPos := len(intPart)
	lead := 0
	for lead < len(digits) && digits[lead] == '0' {
		lead++
	}
	digits = digits[lead:]
	pointPos -= lead
	if digits == "" {
		return sign + "0"
	}
	if len(digits) > decimalContextPrecision {
		kept := digits[:decimalContextPrecision]
		dropped := digits[decimalContextPrecision:]
		roundUp := dropped[0] > '5' ||
			(dropped[0] == '5' && (strings.Trim(dropped[1:], "0") != "" || (kept[len(kept)-1]-'0')%2 == 1))
		if roundUp {
			b := []byte(kept)
			i := len(b) - 1
			for i >= 0 && b[i] == '9' {
				b[i] = '0'
				i--
			}
			if i < 0 {
				kept = "1" + string(b)
			} else {
				b[i]++
				kept = string(b)
			}
		}
		digits = kept
		pointPos -= decimalContextPrecision
	} else {
		pointPos -= len(digits)
	}
	var out strings.Builder
	out.WriteString(sign)
	if pointPos >= 0 {
		out.WriteString(digits)
		out.WriteString(strings.Repeat("0", pointPos))
		return out.String()
	}
	pos := len(digits) + pointPos
	if pos > 0 {
		out.WriteString(digits[:pos])
		frac := strings.TrimRight(digits[pos:], "0")
		if frac != "" {
			out.WriteString(".")
			out.WriteString(frac)
		}
		return out.String()
	}
	out.WriteString("0.")
	out.WriteString(strings.Repeat("0", -pos))
	out.WriteString(strings.TrimRight(digits, "0"))
	return out.String()
}

func plainDecimalOpt(s *string) *string {
	if s == nil {
		return nil
	}
	v := plainDecimalText(*s)
	return &v
}

func accountTypeForPlan(market string, mockOnly bool) string {
	if !mockOnly {
		return "live"
	}
	if market == "binance" {
		return "demo"
	}
	return "mock"
}

func derivedScope(market string, cutoffAt time.Time) (string, string, error) {
	switch market {
	case "kr":
		return "krx_regular", "KRX", nil
	case "kr_nxt":
		local := cutoffAt.In(kst.Zone)
		if local.Hour()*60+local.Minute() < 8*60+50 {
			return "nxt_pre", "NXT", nil
		}
		return "nxt_after", "NXT", nil
	case "us":
		return "us_regular", "US", nil
	case "us_day":
		return "us_day", "US_DAY", nil
	case "upbit":
		return "crypto_24h", "UPBIT", nil
	case "binance":
		return "crypto_24h", "BINANCE", nil
	}
	return "", "", planRowError("market")
}

var (
	validPlanSessions = map[string]bool{
		"krx_regular": true, "nxt_pre": true, "nxt_after": true, "us_pre": true,
		"us_regular": true, "us_post": true, "us_day": true, "crypto_24h": true,
	}
	validPlanVenues = map[string]bool{
		"KRX": true, "NXT": true, "US": true, "US_DAY": true, "UPBIT": true, "BINANCE": true,
	}
	validAccountTypes    = map[string]bool{"live": true, "mock": true, "demo": true, "shadow": true}
	validPlanSides       = map[string]bool{"buy": true, "reduce": true}
	validPlanHorizons    = map[string]bool{"short": true, "long": true}
	validBudgetSource    = map[string]bool{"default": true, "watchlist": true}
	validQuoteCurrencies = map[string]bool{"KRW": true, "USD": true, "USDT": true}
	validTriggerKinds    = map[string]bool{
		"price_at_or_below": true, "price_at_or_above": true,
		"ask_at_or_below": true, "bid_target_or_stop": true,
	}
	validPriceMethods = map[string]bool{
		"limit_zone": true, "limit_at_plan": true, "limit_at_bid": true,
	}
	validJudgements = map[string]bool{"hold": true, "reduce": true, "exit": true}
	thesisStates    = map[string]bool{"intact": true, "weakened": true, "broken": true, "unreviewed": true}
)

func dbStringMap(raw, field string) (map[string]string, error) {
	trim := strings.TrimSpace(raw)
	if trim == "" || trim == "null" {
		return nil, nil
	}
	var m map[string]string
	if err := json.Unmarshal([]byte(trim), &m); err != nil {
		return nil, planRowError(field)
	}
	if m == nil {
		m = map[string]string{}
	}
	return m, nil
}

func validSHA256Hex(s string) bool {
	if len(s) != 64 {
		return false
	}
	for _, c := range s {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func planRowFromDB(raw []any, batch planBatchDB) (planRowV2, error) {
	if len(raw) != dbPlanCols {
		return planRowV2{}, planRowError("shape")
	}
	r := &dbFieldReader{raw: raw}
	planID := r.int64(dbPlanID, "plan_id")
	batchID := r.int64(dbPlanBatchID, "batch_id")
	symbol := r.str(dbPlanSymbol, "symbol")
	planVersion := r.int64(dbPlanVersion, "plan_version")
	state := r.str(dbPlanState, "state")
	if state != "active" && state != "watch" {
		if r.err == nil {
			r.err = planRowError("state")
		}
	}
	reasonCode := r.optStr(dbPlanReasonCode, "reason_code")
	rationaleCodes := r.strings(dbPlanRationaleCodes, "rationale_codes")
	if len(rationaleCodes) == 0 && r.err == nil {
		r.err = planRowError("rationale_codes")
	}
	quoteCurrency := r.str(dbPlanQuoteCurrency, "quote_currency")
	if !validQuoteCurrencies[quoteCurrency] && r.err == nil {
		r.err = planRowError("quote_currency")
	}
	quantity := r.optStr(dbPlanQuantity, "quantity")
	notional := r.optStr(dbPlanNotional, "notional")
	sellTarget := r.optStr(dbPlanSellTargetPrice, "sell_target_price")
	stopPrice := r.optStr(dbPlanStopPrice, "stop_price")
	invalidation := r.optStr(dbPlanInvalidationPrice, "invalidation_price")
	validUntil := r.optTimestamp(dbPlanValidUntil, "valid_until")
	budget := r.needStr(dbPlanBudget, "budget")
	budgetSource := r.str(dbPlanBudgetSource, "budget_source")
	if !validBudgetSource[budgetSource] && r.err == nil {
		r.err = planRowError("budget_source")
	}
	dataCutoff := r.timestamp(dbPlanDataCutoff, "data_cutoff")
	lastBarAt := r.optTimestamp(dbPlanLastBarAt, "last_bar_at")
	mockOnly := r.boolean(dbPlanMockOnly, "mock_only")
	atr := r.optStr(dbPlanAtr, "atr")
	supportPrice := r.optStr(dbPlanSupportPrice, "support_price")
	resistancePrice := r.optStr(dbPlanResistancePrice, "resistance_price")
	reasonDetail := r.optStr(dbPlanReasonDetail, "reason_detail")
	inputSHA := r.str(dbPlanInputSHA256, "input_sha256")
	if !validSHA256Hex(inputSHA) && r.err == nil {
		r.err = planRowError("input_sha256")
	}
	buyLimit := r.optStr(dbPlanBuyLimitPrice, "buy_limit_price")
	buyMax := r.optStr(dbPlanBuyMaxPrice, "buy_max_price")
	scoringRunID := r.optStr(dbPlanScoringRunID, "scoring_run_id")
	sessionPtr := r.optStr(dbPlanSession, "session")
	venuePtr := r.optStr(dbPlanVenue, "venue")
	accountTypePtr := r.optStr(dbPlanAccountType, "account_type")
	sidePtr := r.optStr(dbPlanSide, "side")
	ruleVersionPtr := r.optStr(dbPlanRuleVersion, "rule_version")
	horizonPtr := r.optStr(dbPlanHorizon, "horizon")
	triggerKindPtr := r.optStr(dbPlanTriggerKind, "trigger_kind")
	triggerParamsRaw := r.str(dbPlanTriggerParams, "trigger_params")
	priceMethodPtr := r.optStr(dbPlanPriceMethod, "price_method")
	priceLower := r.optStr(dbPlanPriceLower, "price_lower")
	priceUpper := r.optStr(dbPlanPriceUpper, "price_upper")
	priceParamsRaw := r.str(dbPlanPriceParams, "price_params")
	judgement := r.optStr(dbPlanJudgement, "judgement")
	thesisState := r.optStr(dbPlanThesisState, "thesis_state")
	nextReview := r.optDate(dbPlanNextReviewDate, "next_review_date")
	scoringBoard := r.optStr(dbPlanScoringBoard, "scoring_board")
	if scoringBoard != nil && *scoringBoard != "buy" && *scoringBoard != "sell" && r.err == nil {
		r.err = planRowError("scoring_board")
	}
	scoringRank := r.optInt64(dbPlanScoringRank, "scoring_rank")
	scoringScore := r.optStr(dbPlanScoringScore, "scoring_score")
	heldRaw := r.str(dbPlanHeld, "held")
	if r.err != nil {
		return planRowV2{}, r.err
	}

	row := planRowV2{
		PlanID: planID, BatchID: batchID, PlanVersion: planVersion,
		ScoringRunID: scoringRunID, ScoringBoard: scoringBoard, ScoringRank: scoringRank,
		ScoringScore: scoringScore, Symbol: symbol, State: state, ReasonCode: reasonCode,
		RationaleCodes: rationaleCodes, QuoteCurrency: quoteCurrency,
		Quantity: plainDecimalOpt(quantity), Notional: plainDecimalOpt(notional),
		Expiry:            validUntil,
		InvalidationPrice: plainDecimalOpt(invalidation),
		StopPrice:         plainDecimalOpt(stopPrice),
		SellTargetPrice:   plainDecimalOpt(sellTarget),
		MockOnly:          mockOnly, Budget: plainDecimalText(budget),
		BudgetSource: budgetSource,
		DataCutoff:   dataCutoff, LastBarAt: lastBarAt,
		Atr: plainDecimalOpt(atr), SupportPrice: plainDecimalOpt(supportPrice),
		ResistancePrice: plainDecimalOpt(resistancePrice), ReasonDetail: reasonDetail,
		InputSHA256: inputSHA,
	}
	if sidePtr == nil {
		row.V2Source = "derived"
		session, venue, scopeErr := derivedScope(batch.Market, batch.CutoffAt)
		if scopeErr != nil {
			return planRowV2{}, scopeErr
		}
		row.Session, row.Venue = session, venue
		row.AccountType = accountTypeForPlan(batch.Market, mockOnly)
		row.Side = "buy"
		row.RuleVersion = batch.RulesVersion
		row.Horizon = "short"
		if state == "active" {
			if buyLimit == nil || buyMax == nil {
				return planRowV2{}, planRowError("buy_limit_price")
			}
			lower, upper := plainDecimalText(*buyLimit), plainDecimalText(*buyMax)
			row.Trigger = &struct {
				Kind   string            `json:"kind"`
				Params map[string]string `json:"params"`
			}{Kind: "price_at_or_below", Params: map[string]string{"price": lower}}
			row.OrderPrice = &struct {
				Method     string            `json:"method"`
				LowerBound string            `json:"lower_bound"`
				UpperBound string            `json:"upper_bound"`
				Params     map[string]string `json:"params"`
			}{Method: "limit_zone", LowerBound: lower, UpperBound: upper}
		}
	} else {
		row.V2Source = "stored"
		if sessionPtr == nil || venuePtr == nil || accountTypePtr == nil ||
			ruleVersionPtr == nil || horizonPtr == nil {
			return planRowV2{}, planRowError("v2 group")
		}
		if !validPlanSessions[*sessionPtr] {
			return planRowV2{}, planRowError("session")
		}
		if !validPlanVenues[*venuePtr] {
			return planRowV2{}, planRowError("venue")
		}
		if !validAccountTypes[*accountTypePtr] {
			return planRowV2{}, planRowError("account_type")
		}
		if (*accountTypePtr == "live") == mockOnly {
			return planRowV2{}, planRowError("account_type")
		}
		if !validPlanSides[*sidePtr] {
			return planRowV2{}, planRowError("side")
		}
		if !validPlanHorizons[*horizonPtr] {
			return planRowV2{}, planRowError("horizon")
		}
		row.Session = *sessionPtr
		row.Venue = *venuePtr
		row.AccountType = *accountTypePtr
		row.Side = *sidePtr
		row.RuleVersion = *ruleVersionPtr
		row.Horizon = *horizonPtr
		if triggerKindPtr != nil {
			if !validTriggerKinds[*triggerKindPtr] {
				return planRowV2{}, planRowError("trigger_kind")
			}
			params, mapErr := dbStringMap(triggerParamsRaw, "trigger_params")
			if mapErr != nil {
				return planRowV2{}, mapErr
			}
			if params == nil {
				return planRowV2{}, planRowError("trigger_params")
			}
			row.Trigger = &struct {
				Kind   string            `json:"kind"`
				Params map[string]string `json:"params"`
			}{Kind: *triggerKindPtr, Params: params}
		}
		if priceMethodPtr != nil {
			if !validPriceMethods[*priceMethodPtr] {
				return planRowV2{}, planRowError("price_method")
			}
			if priceLower == nil || priceUpper == nil {
				return planRowV2{}, planRowError("price_lower")
			}
			params, mapErr := dbStringMap(priceParamsRaw, "price_params")
			if mapErr != nil {
				return planRowV2{}, mapErr
			}
			row.OrderPrice = &struct {
				Method     string            `json:"method"`
				LowerBound string            `json:"lower_bound"`
				UpperBound string            `json:"upper_bound"`
				Params     map[string]string `json:"params"`
			}{Method: *priceMethodPtr, LowerBound: plainDecimalText(*priceLower),
				UpperBound: plainDecimalText(*priceUpper), Params: params}
		}
		if *horizonPtr == "long" {
			if thesisState == nil || nextReview == nil {
				return planRowV2{}, planRowError("long_horizon")
			}
			if !thesisStates[*thesisState] {
				return planRowV2{}, planRowError("thesis_state")
			}
			if judgement != nil && !validJudgements[*judgement] {
				return planRowV2{}, planRowError("judgement")
			}
			rawLH, marshalErr := json.Marshal(struct {
				Judgement      *string `json:"judgement"`
				ThesisState    string  `json:"thesis_state"`
				NextReviewDate string  `json:"next_review_date"`
			}{judgement, *thesisState, *nextReview})
			if marshalErr != nil {
				return planRowV2{}, planRowError("long_horizon")
			}
			row.LongHorizon = json.RawMessage(rawLH)
		}
	}
	trimHeld := strings.TrimSpace(heldRaw)
	if trimHeld != "" && trimHeld != "null" {
		if !json.Valid([]byte(trimHeld)) {
			return planRowV2{}, planRowError("held")
		}
		row.Held = json.RawMessage(trimHeld)
	}
	return row, nil
}

const registryBudgetSQL = `
SELECT CAST(COALESCE(SUM(budget_krw), 0) AS text)
  FROM public.operator_watchlist_current
 WHERE market = $1`

// registryStrategiesSQL matches the strategy-registry config query over the
// strategy_registry_current view (latest event per strategy, then the market
// membership and approved-stage filter) from the granted base table.
const registryStrategiesSQL = `
SELECT current.strategy_id, current.code_sha, current.markets, current.stage
  FROM (
      SELECT DISTINCT ON (strategy_id)
             strategy_id, code_sha, markets, stage, version
        FROM public.strategy_stage_events
       ORDER BY strategy_id, version DESC
  ) AS current
 WHERE $1 = ANY (current.markets)
   AND current.stage IN ('live', 'mock_running')
 ORDER BY current.strategy_id`

func (d *pgDirectDB) registryConfig(ctx context.Context, market string) (registrySnapshot, error) {
	var snap registrySnapshot
	err := d.withReadTx(ctx, func(ctx context.Context, tx directTx) error {
		budgetRows, err := queryRows(ctx, tx, registryBudgetSQL, 1, market)
		if err != nil {
			return err
		}
		if len(budgetRows) != 1 {
			return errors.New("stratrun: strategy registry database read failed")
		}
		budget, err := dbString(budgetRows[0], 0, "market_budget_krw")
		if err != nil {
			return err
		}
		strategyRows, err := queryRows(ctx, tx, registryStrategiesSQL, 4, market)
		if err != nil {
			return err
		}
		strategies := make([]registryStrategy, 0, len(strategyRows))
		for _, raw := range strategyRows {
			id, err := dbString(raw, 0, "strategy_id")
			if err != nil {
				return err
			}
			sha, err := dbString(raw, 1, "code_sha")
			if err != nil {
				return err
			}
			markets, err := dbStrings(raw, 2, "markets")
			if err != nil {
				return err
			}
			stage, err := dbString(raw, 3, "stage")
			if err != nil {
				return err
			}
			strategies = append(strategies, registryStrategy{ID: id, SHA: sha, Markets: markets, Stage: stage})
		}
		snap = normalizeRegistrySnapshot(registrySnapshot{Market: market, BudgetKRW: budget, Strategies: strategies})
		return nil
	})
	return snap, err
}

func normalizeRegistrySnapshot(snap registrySnapshot) registrySnapshot {
	if snap.Strategies == nil {
		snap.Strategies = []registryStrategy{}
	}
	for i := range snap.Strategies {
		if snap.Strategies[i].Markets == nil {
			snap.Strategies[i].Markets = []string{}
		}
	}
	return snap
}
