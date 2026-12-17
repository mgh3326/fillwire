package krmovers

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mgh3326/fillwire/internal/netpolicy"
)

const (
	SnapshotsTable = "public.invest_momentum_event_snapshots"
	RunsTable      = "public.invest_momentum_event_runs"
	DefaultRole    = "at_marketdata_writer"
	// CleanupTimeout bounds a rollback on a fresh deadline after cancellation.
	CleanupTimeout = 5 * time.Second
)

const insertRunSQL = `INSERT INTO public.invest_momentum_event_runs
    (run_id, snapshot_at, trading_date, surface, status, reason, row_count)
VALUES ($1::uuid, $2::timestamptz, $3::date, $4, $5, $6, $7)
ON CONFLICT ON CONSTRAINT uq_invest_momentum_event_runs_run_surface DO NOTHING`

var snapshotColumns = []string{
	"snapshot_at", "trading_date", "source", "surface", "market",
	"trade_type", "market_type", "order_type", "rank", "symbol", "name",
	"price", "change_amount", "change_rate", "volume", "trade_value", "market_cap",
	"asset_type", "first_received_at", "field_reasons", "raw_payload",
}

var snapshotColumnTypes = []string{
	"timestamptz", "date", "text", "text", "text",
	"text", "text", "text", "integer", "text", "text",
	"numeric", "numeric", "numeric", "bigint", "numeric", "numeric",
	"text", "timestamptz", "jsonb", "jsonb",
}

// InsertRowsSQL is the one multi-row INSERT for a surface. Rows never travel
// one by one: 50 provider rows become 50 VALUES tuples in this single statement.
func InsertRowsSQL(count int) string {
	var values strings.Builder
	arg := 1
	for row := 0; row < count; row++ {
		if row > 0 {
			values.WriteString(", ")
		}
		values.WriteString("(")
		for column := range snapshotColumns {
			if column > 0 {
				values.WriteString(", ")
			}
			fmt.Fprintf(&values, "$%d::%s", arg, snapshotColumnTypes[column])
			arg++
		}
		values.WriteString(")")
	}
	return `INSERT INTO public.invest_momentum_event_snapshots
    (` + strings.Join(snapshotColumns, ", ") + `)
VALUES ` + values.String() + `
ON CONFLICT ON CONSTRAINT uq_invest_momentum_event_snapshots_surface_params_symbol_at DO NOTHING`
}

func nullableString(value *string) any {
	if value == nil {
		return nil
	}
	return *value
}

func nullableTime(value *time.Time) any {
	if value == nil {
		return nil
	}
	return value.UTC()
}

func nullableJSON(value map[string]string) any {
	if len(value) == 0 {
		return nil
	}
	return value
}

func insertRowArgs(row Row) []any {
	return []any{
		row.SnapshotAt.UTC(), row.TradingDate, row.Source, row.Surface, row.Market,
		row.TradeType, row.MarketType, row.OrderType, row.Rank, row.Symbol, row.Name,
		nullableString(row.Price), nullableString(row.ChangeAmount), nullableString(row.ChangeRate),
		row.Volume, nullableString(row.TradeValue), nullableString(row.MarketCap),
		row.AssetType, nullableTime(row.FirstReceivedAt), nullableJSON(row.FieldReasons), nullableJSON(row.RawPayload),
	}
}

func insertRowsArgs(rows []Row) []any {
	args := make([]any, 0, len(rows)*len(snapshotColumns))
	for _, row := range rows {
		args = append(args, insertRowArgs(row)...)
	}
	return args
}

type execer interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
}

type tx interface {
	execer
	Commit(ctx context.Context) error
	Rollback(ctx context.Context) error
}

type beginner interface {
	Begin(ctx context.Context) (pgx.Tx, error)
}

// Store writes one surface per transaction.
type Store struct{ db beginner }

func NewStore(db beginner) *Store { return &Store{db: db} }

// WriteSurface inserts the status row first. When that key already exists the
// transaction is rolled back and no ranking row is offered. Otherwise all rows
// are inserted by one batched ON CONFLICT DO NOTHING statement and committed.
func (s *Store) WriteSurface(ctx context.Context, runID uuid.UUID, snapshotAt time.Time, tradingDate string, surface SurfaceReport) (inserted int, already bool, err error) {
	if s == nil || s.db == nil {
		return 0, false, errors.New("krmovers: write mode needs a database")
	}
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return 0, false, err
	}
	committed := false
	defer func() {
		if !committed {
			cleanup, cancelCleanup := context.WithTimeout(context.WithoutCancel(ctx), CleanupTimeout)
			_ = tx.Rollback(cleanup)
			cancelCleanup()
		}
	}()
	tag, err := tx.Exec(ctx, insertRunSQL, runID.String(), snapshotAt.UTC(), tradingDate, surface.Surface, surface.Status, nullableString(surface.Reason), surface.RowCount)
	if err != nil {
		return 0, false, err
	}
	if tag.RowsAffected() == 0 {
		return 0, true, nil
	}
	if len(surface.Rows) > 0 {
		tag, err = tx.Exec(ctx, InsertRowsSQL(len(surface.Rows)), insertRowsArgs(surface.Rows)...)
		if err != nil {
			return 0, false, err
		}
		inserted = int(tag.RowsAffected())
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, false, err
	}
	committed = true
	return inserted, false, nil
}

var ErrDSN = errors.New("krmovers: database DSN refused")

func ParseDSN(dsn string) (*pgxpool.Config, error) {
	if strings.TrimSpace(dsn) == "" {
		return nil, fmt.Errorf("%w: empty", ErrDSN)
	}
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("%w: not a valid DSN", ErrDSN)
	}
	conn := config.ConnConfig
	attempts := []*pgconn.FallbackConfig{{Host: conn.Host, Port: conn.Port, TLSConfig: conn.TLSConfig}}
	attempts = append(attempts, conn.Fallbacks...)
	for _, attempt := range attempts {
		if strings.HasPrefix(attempt.Host, "/") || netpolicy.IsLoopbackHost(attempt.Host) {
			continue
		}
		if attempt.TLSConfig == nil {
			return nil, fmt.Errorf("%w: a remote host needs sslmode=require, verify-ca or verify-full", ErrDSN)
		}
	}
	config.MaxConns = 2
	return config, nil
}

var ErrWrongRole = errors.New("krmovers: database session cannot act as the market-data writer group")

type roleSession interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func assumeRole(ctx context.Context, session roleSession, role string) error {
	if role == "" {
		return nil
	}
	if _, err := session.Exec(ctx, "SET ROLE "+pgx.Identifier{role}.Sanitize()); err != nil {
		return fmt.Errorf("%w: SET ROLE refused", ErrWrongRole)
	}
	var current string
	if err := session.QueryRow(ctx, "SELECT current_user").Scan(&current); err != nil {
		return fmt.Errorf("%w: role check failed", ErrWrongRole)
	}
	if current != role {
		return fmt.Errorf("%w: wrong role", ErrWrongRole)
	}
	return nil
}

// OpenPG connects a write-capable pool and assumes the market-data writer role
// on every physical connection. The DSN itself never appears in errors.
func OpenPG(ctx context.Context, dsn, role string) (*pgxpool.Pool, error) {
	config, err := ParseDSN(dsn)
	if err != nil {
		return nil, err
	}
	config.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		return assumeRole(ctx, conn, role)
	}
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, errors.New("krmovers: database connect failed")
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		if errors.Is(err, ErrWrongRole) {
			return nil, err
		}
		return nil, errors.New("krmovers: database connect failed")
	}
	return pool, nil
}
