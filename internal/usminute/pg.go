package usminute

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mgh3326/fillwire/internal/netpolicy"
)

// DefaultRole is the auto_trader market-data writer role (decision §3): SELECT
// and INSERT on the market-data tables only.
const DefaultRole = "at_marketdata_writer"

// insertSQL is the Python collector's _US_INSERT as one statement per group:
// the rows travel as parallel text arrays so every decimal stays the exact
// string KIS sent, and ON CONFLICT keeps the first receipt.
var insertSQL = `INSERT INTO ` + Table + ` (` + strings.Join(Columns, ", ") + `)
SELECT u.time_utc, u.session_date::date, u.symbol, u.venue, u.session_segment, u.source,
       u.open::numeric, u.high::numeric, u.low::numeric, u.close::numeric,
       u.volume::numeric, u.value::numeric, u.retrieved_at, u.batch_id
FROM unnest($1::timestamptz[], $2::text[], $3::text[], $4::text[], $5::text[], $6::text[],
            $7::text[], $8::text[], $9::text[], $10::text[], $11::text[], $12::text[],
            $13::timestamptz[], $14::text[])
     AS u(` + strings.Join(Columns, ", ") + `)
ON CONFLICT (` + strings.Join(ConflictKey, ", ") + `) DO NOTHING`

// insertArgs builds the fourteen array parameters of insertSQL.
func insertArgs(rows []Row) []any {
	times := make([]time.Time, len(rows))
	retrieved := make([]time.Time, len(rows))
	text := make([][]string, 11)
	for column := range text {
		text[column] = make([]string, len(rows))
	}
	values := make([]*string, len(rows))
	for index, row := range rows {
		times[index] = row.TimeUTC.UTC()
		retrieved[index] = row.RetrievedAt.UTC()
		for column, field := range []string{row.SessionDate, row.Symbol, row.Venue, row.SessionSegment, row.Source,
			row.Open, row.High, row.Low, row.Close, row.Volume, row.BatchID} {
			text[column][index] = field
		}
		values[index] = row.Value
	}
	return []any{times, text[0], text[1], text[2], text[3], text[4],
		text[5], text[6], text[7], text[8], text[9], values, retrieved, text[10]}
}

// execer is the part of a pgx transaction the store uses.
type execer interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
}

// beginner opens a transaction.
type beginner interface {
	Begin(ctx context.Context) (pgx.Tx, error)
}

// PGStore inserts through a pgx pool.
type PGStore struct {
	db beginner
}

// Insert implements Store: one transaction per group, committed or rolled
// back as a whole, like SqlMinuteWriter.insert.
func (s *PGStore) Insert(ctx context.Context, rows []Row) (int, error) {
	if len(rows) == 0 {
		return 0, nil
	}
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return 0, err
	}
	inserted, err := insertGroup(ctx, tx, rows)
	if err != nil {
		_ = tx.Rollback(ctx)
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return inserted, nil
}

func insertGroup(ctx context.Context, db execer, rows []Row) (int, error) {
	tag, err := db.Exec(ctx, insertSQL, insertArgs(rows)...)
	if err != nil {
		return 0, err
	}
	return int(tag.RowsAffected()), nil
}

// ErrDSN marks a DSN the writer refuses before connecting.
var ErrDSN = errors.New("usminute: database DSN refused")

// ParseDSN parses a libpq DSN or URL and refuses one that would send the
// password in cleartext to a remote host: off loopback, TLS is required
// (sslmode require, verify-ca or verify-full). The DSN text never appears in
// an error.
func ParseDSN(dsn string) (*pgxpool.Config, error) {
	if strings.TrimSpace(dsn) == "" {
		return nil, fmt.Errorf("%w: empty", ErrDSN)
	}
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("%w: not a valid DSN", ErrDSN)
	}
	// pgx expresses sslmode as the primary config plus fallbacks: disable has
	// no TLS, and prefer/allow (prefer is the default) add a plaintext
	// fallback. Every attempt to a remote host must carry TLS.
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

// ErrWrongRole reports a connection that is not the expected writer role.
var ErrWrongRole = errors.New("usminute: database role is not the market-data writer")

// OpenPGStore connects, checks that the session runs as role (so a broader
// application credential is never used to write), and returns the store and
// its pool.
func OpenPGStore(ctx context.Context, dsn, role string) (*PGStore, *pgxpool.Pool, error) {
	config, err := ParseDSN(dsn)
	if err != nil {
		return nil, nil, err
	}
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, nil, fmt.Errorf("usminute: database connect failed (%s)", ErrorClass(err))
	}
	var current string
	if err := pool.QueryRow(ctx, "SELECT current_user").Scan(&current); err != nil {
		pool.Close()
		return nil, nil, fmt.Errorf("usminute: database connect failed (%s)", ErrorClass(err))
	}
	if role != "" && current != role {
		pool.Close()
		return nil, nil, fmt.Errorf("%w: connected as %q, want %q", ErrWrongRole, current, role)
	}
	return &PGStore{db: pool}, pool, nil
}

// ErrorClass maps a database error to a closed word. The SQLSTATE class is
// kept (it names the rule, never a value); everything else is "db_error".
func ErrorClass(err error) string {
	var pgError *pgconn.PgError
	switch {
	case err == nil:
		return ""
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return "timeout"
	case errors.As(err, &pgError):
		switch pgError.Code {
		case "23514":
			return "check_violation"
		case "42501":
			return "insufficient_privilege"
		case "23502":
			return "not_null_violation"
		default:
			return "sqlstate_" + pgError.Code
		}
	default:
		return "db_error"
	}
}
