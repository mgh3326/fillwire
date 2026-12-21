package tosssymbolmaster

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mgh3326/fillwire/internal/krmovers"
)

var (
	ErrWriterConfig     = errors.New("toss symbol master writer configuration refused")
	ErrWriterRole       = errors.New("toss symbol master writer role refused")
	ErrWriterConnection = errors.New("toss symbol master writer connection unavailable")
	ErrWriterGrant      = errors.New("toss symbol master writer grants refused")
)

type PGStore struct {
	Pool *pgxpool.Pool
	role string
}

func grantCheckError(table string, err error) error {
	var serverErr *pgconn.PgError
	if errors.As(err, &serverErr) && strings.HasPrefix(serverErr.Code, "42") {
		return fmt.Errorf("%w: schema or privilege check for %s failed", ErrWriterGrant, table)
	}
	return fmt.Errorf("%w: grant check for %s failed", ErrWriterConnection, table)
}

func writerRoleMatches(current, expected string) bool { return current == expected }

type writerCheck struct {
	table, selectCols, updateCols, insertCols string
	tableDelete                               bool
}

func writerChecks() []writerCheck {
	return []writerCheck{
		{"public.kr_symbol_universe", "symbol,is_active", "security_type,is_common_share,listing_status,list_date,delist_date,shares_outstanding,leverage_factor,krx_trading_suspended,nxt_trading_suspended,isin,toss_master_updated_at,updated_at", "", false},
		{"public.us_symbol_universe", "symbol,is_active,is_common_stock", "security_type,is_common_share,listing_status,list_date,delist_date,shares_outstanding,leverage_factor,isin,toss_master_updated_at,updated_at,is_common_stock", "", false},
		{"public.market_valuation_snapshots", "id,market,symbol,snapshot_date,source,market_cap,raw_payload", "market_cap,raw_payload,computed_at,updated_at", "market,symbol,snapshot_date,source,market_cap,raw_payload", true},
	}
}

func OpenPG(ctx context.Context, dsn, role string, write bool) (*PGStore, error) {
	role = strings.TrimSpace(role)
	if strings.TrimSpace(dsn) == "" || strings.TrimSpace(role) == "" {
		return nil, ErrWriterConfig
	}
	cfg, err := krmovers.ParseDSN(dsn)
	if err != nil {
		return nil, fmt.Errorf("%w: DSN invalid", ErrWriterConfig)
	}
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		if _, err := conn.Exec(ctx, "SET ROLE "+pgx.Identifier{role}.Sanitize()); err != nil {
			return ErrWriterRole
		}
		var current string
		if err := conn.QueryRow(ctx, "SELECT current_user").Scan(&current); err != nil || current != role {
			return ErrWriterRole
		}
		return nil
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("%w: pool setup", ErrWriterConnection)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		if errors.Is(err, ErrWriterRole) {
			return nil, err
		}
		return nil, fmt.Errorf("%w: ping", ErrWriterConnection)
	}
	store := &PGStore{Pool: pool, role: role}
	var checkErr error
	if write {
		checkErr = store.CheckWriter(ctx)
	} else {
		checkErr = store.CheckReader(ctx)
	}
	if checkErr != nil {
		pool.Close()
		return nil, checkErr
	}
	return store, nil
}

func (p *PGStore) Close() { p.Pool.Close() }

func (p *PGStore) CheckReader(ctx context.Context) error {
	var current string
	var schemaOK bool
	if err := p.Pool.QueryRow(ctx, `SELECT current_user,has_schema_privilege('public','USAGE')`).Scan(&current, &schemaOK); err != nil {
		return grantCheckError("public schema", err)
	} else if !writerRoleMatches(current, p.role) || !schemaOK {
		return fmt.Errorf("%w: role or schema access refused", ErrWriterRole)
	}
	for _, c := range []struct{ table, columns string }{
		{"public.kr_symbol_universe", "symbol,is_active"},
		{"public.us_symbol_universe", "symbol,is_active"},
		{"public.market_valuation_snapshots", "market,symbol,snapshot_date,source"},
	} {
		var allowed bool
		if err := p.Pool.QueryRow(ctx, `SELECT NOT EXISTS (SELECT 1 FROM unnest(string_to_array($2,',')) c WHERE NOT has_column_privilege($1,c,'SELECT'))`, c.table, c.columns).Scan(&allowed); err != nil {
			return grantCheckError(c.table, err)
		} else if !allowed {
			return fmt.Errorf("%w: reader grants for %s", ErrWriterGrant, c.table)
		}
	}
	return nil
}

// CheckWriter refuses startup before any Toss request if AT's writer grants
// do not cover the source's exact SELECT/UPDATE/INSERT/DELETE column sets.
func (p *PGStore) CheckWriter(ctx context.Context) error {
	if err := p.CheckReader(ctx); err != nil {
		return err
	}
	for _, c := range writerChecks() {
		var ok bool
		err := p.Pool.QueryRow(ctx, `SELECT
NOT EXISTS (SELECT 1 FROM unnest(string_to_array($2,',')) c WHERE NOT has_column_privilege($1,c,'SELECT'))
AND NOT EXISTS (SELECT 1 FROM unnest(string_to_array(NULLIF($3,''),',')) c WHERE NOT has_column_privilege($1,c,'UPDATE'))
AND NOT EXISTS (SELECT 1 FROM unnest(string_to_array(NULLIF($4,''),',')) c WHERE NOT (has_table_privilege($1,'INSERT') OR has_column_privilege($1,c,'INSERT')))
AND (NOT $5 OR has_table_privilege($1,'DELETE'))`, c.table, c.selectCols, c.updateCols, c.insertCols, c.tableDelete).Scan(&ok)
		if err != nil {
			return grantCheckError(c.table, err)
		} else if !ok {
			return fmt.Errorf("%w: writer grants for %s", ErrWriterGrant, c.table)
		}
	}
	var sequenceOK bool
	if err := p.Pool.QueryRow(ctx, `SELECT coalesce(has_sequence_privilege(pg_get_serial_sequence('public.market_valuation_snapshots','id'),'USAGE'),false)`).Scan(&sequenceOK); err != nil {
		return grantCheckError("market_valuation_snapshots id sequence", err)
	} else if !sequenceOK {
		return fmt.Errorf("%w: sequence grant refused", ErrWriterGrant)
	}
	return nil
}

func (p *PGStore) ActiveSymbols(ctx context.Context, market string) ([]string, error) {
	table, err := universeTable(market)
	if err != nil {
		return nil, err
	}
	rows, err := p.Pool.Query(ctx, "SELECT symbol FROM "+table+" WHERE is_active=true ORDER BY symbol")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var symbols []string
	for rows.Next() {
		var symbol string
		if err := rows.Scan(&symbol); err != nil {
			return nil, err
		}
		symbols = append(symbols, symbol)
	}
	return symbols, rows.Err()
}

func updateMaster(ctx context.Context, tx pgx.Tx, market string, stock Stock, at time.Time) (bool, error) {
	if market == "kr" {
		command, err := tx.Exec(ctx, `UPDATE public.kr_symbol_universe SET security_type=$2,is_common_share=$3,listing_status=$4,list_date=$5::date,delist_date=$6::date,shares_outstanding=$7::numeric,leverage_factor=$8::numeric,krx_trading_suspended=$9,nxt_trading_suspended=$10,isin=$11,toss_master_updated_at=$12,updated_at=now() WHERE symbol=$1 AND is_active=true`, stock.Symbol, stock.SecurityType, nullableBool(stock.IsCommonShare), stock.Status, nullableString(stock.ListDate), nullableString(stock.DelistDate), nullableString(stock.SharesOutstanding), nullableString(stock.LeverageFactor), koreanBool(stock, true), koreanBool(stock, false), stock.ISIN, at)
		return command.RowsAffected() > 0, err
	}
	command, err := tx.Exec(ctx, `UPDATE public.us_symbol_universe SET security_type=$2,is_common_share=$3,listing_status=$4,list_date=$5::date,delist_date=$6::date,shares_outstanding=$7::numeric,leverage_factor=$8::numeric,isin=$9,toss_master_updated_at=$10,updated_at=now(),is_common_stock=CASE WHEN is_common_stock IS NULL THEN $3 ELSE is_common_stock END WHERE symbol=$1 AND is_active=true`, stock.Symbol, stock.SecurityType, nullableBool(stock.IsCommonShare), stock.Status, nullableString(stock.ListDate), nullableString(stock.DelistDate), nullableString(stock.SharesOutstanding), nullableString(stock.LeverageFactor), stock.ISIN, at)
	return command.RowsAffected() > 0, err
}

func nullableBool(v *bool) any {
	if v == nil {
		return nil
	}
	return *v
}
func nullableString(v *string) any {
	if v == nil {
		return nil
	}
	return *v
}
func koreanBool(s Stock, krx bool) any {
	if s.KoreanMarketDetail == nil {
		return nil
	}
	if krx {
		return nullableBool(s.KoreanMarketDetail.KRXTradingSuspended)
	}
	return nullableBool(s.KoreanMarketDetail.NXTTradingSuspended)
}

func (p *PGStore) SymbolsWithOtherSource(ctx context.Context, market string, date time.Time, symbols []string) (map[string]bool, error) {
	rows, err := p.Pool.Query(ctx, `SELECT DISTINCT symbol FROM public.market_valuation_snapshots WHERE market=$1 AND snapshot_date=$2::date AND symbol=ANY($3::text[]) AND source<>$4`, market, date, symbols, ValuationSource)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]bool{}
	for rows.Next() {
		var symbol string
		if err := rows.Scan(&symbol); err != nil {
			return nil, err
		}
		out[symbol] = true
	}
	return out, rows.Err()
}

func (p *PGStore) WriteMarket(ctx context.Context, market string, stocks []Stock, at time.Time, values []Valuation) (int, int64, error) {
	tx, err := p.Pool.Begin(ctx)
	if err != nil {
		return 0, 0, err
	}
	defer tx.Rollback(ctx)
	updated := 0
	for _, stock := range stocks {
		changed, err := updateMaster(ctx, tx, market, stock, at)
		if err != nil {
			return 0, 0, err
		}
		if changed {
			updated++
		}
	}
	for _, row := range values {
		if _, err := tx.Exec(ctx, `INSERT INTO public.market_valuation_snapshots (market,symbol,snapshot_date,source,market_cap,raw_payload) VALUES ($1,$2,$3::date,$4,$5::numeric,$6::jsonb) ON CONFLICT ON CONSTRAINT uq_market_valuation_snapshots_market_symbol_date_source DO UPDATE SET market_cap=excluded.market_cap,raw_payload=excluded.raw_payload,computed_at=now(),updated_at=now()`, row.Market, row.Symbol, row.SnapshotDate, ValuationSource, row.MarketCap, row.RawPayload); err != nil {
			return 0, 0, err
		}
	}
	if len(values) == 0 {
		return updated, 0, tx.Commit(ctx)
	}
	symbols := make([]string, len(values))
	for i := range values {
		symbols[i] = values[i].Symbol
	}
	command, err := tx.Exec(ctx, `DELETE FROM public.market_valuation_snapshots AS old WHERE old.market=$1 AND old.source=$2 AND old.symbol=ANY($3::text[]) AND EXISTS (SELECT 1 FROM public.market_valuation_snapshots AS newer WHERE newer.market=old.market AND newer.symbol=old.symbol AND newer.source=old.source AND (newer.snapshot_date>old.snapshot_date OR (newer.snapshot_date=old.snapshot_date AND newer.id>old.id)))`, market, ValuationSource, symbols)
	if err != nil {
		return 0, 0, err
	}
	return updated, command.RowsAffected(), tx.Commit(ctx)
}

func universeTable(market string) (string, error) {
	switch market {
	case "kr":
		return "public.kr_symbol_universe", nil
	case "us":
		return "public.us_symbol_universe", nil
	default:
		return "", errors.New("unsupported market")
	}
}
