package usminute

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mgh3326/fillwire/internal/minutepg"
	"github.com/mgh3326/fillwire/internal/netpolicy"
)

// DefaultRole is the auto_trader market-data writer role (decision §3): SELECT
// and INSERT on the market-data tables, and UPDATE only on the public minute
// tables' receipt columns (hk 8857).
const DefaultRole = "at_marketdata_writer"

// insertSQL is the Python collector's _US_INSERT as one statement per group:
// the rows travel as parallel text arrays so every decimal stays the exact
// string KIS sent. The conflict clause is the SET list and WHERE of
// auto_trader's hk 8715 bridge: a key holding a legacy, backfill or promotion
// row takes this receipt once, and a genuine first receipt is never replaced.
// PostgreSQL refuses the whole statement without column UPDATE on the SET list.
var insertPrefix = `INSERT INTO ` + Table + ` (` + strings.Join(Columns, ", ") + `)
SELECT u.time, u.session_date::date, u.symbol, u.exchange, u.session_segment, u.source,
       u.open::numeric, u.high::numeric, u.low::numeric, u.close::numeric,
       u.volume::numeric, u.value::numeric, u.retrieved_at, u.batch_id
FROM unnest($1::timestamptz[], $2::text[], $3::text[], $4::text[], $5::text[], $6::text[],
            $7::text[], $8::text[], $9::text[], $10::text[], $11::text[], $12::text[],
            $13::timestamptz[], $14::text[])
     AS u(` + strings.Join(Columns, ", ") + `)
ON CONFLICT (` + strings.Join(ConflictKey, ", ") + `)`

var insertSQL = insertPrefix + ` DO UPDATE SET
    session_date = EXCLUDED.session_date, session_segment = EXCLUDED.session_segment,
    source = EXCLUDED.source, retrieved_at = EXCLUDED.retrieved_at,
    batch_id = EXCLUDED.batch_id,
    receipt_ohlcv = jsonb_build_array(
        EXCLUDED.open, EXCLUDED.high, EXCLUDED.low,
        EXCLUDED.close, EXCLUDED.volume, EXCLUDED.value
    )
WHERE us_candles_1m.batch_id IS NULL
   OR ((us_candles_1m.batch_id ILIKE '%backfill%' OR us_candles_1m.batch_id ILIKE 'promote-%')
       AND EXCLUDED.batch_id NOT ILIKE '%backfill%'
       AND EXCLUDED.batch_id NOT ILIKE 'promote-%')`

// onePerKey keeps one row per key, the earliest receipt, in first-seen order.
// A DO UPDATE statement may not propose a key twice: PostgreSQL would refuse
// the whole group, and the retry queue would offer the same group again.
func onePerKey(rows []Row) []Row {
	out := make([]Row, 0, len(rows))
	for _, copies := range copiesPerKey(rows) {
		out = append(out, copies[0])
	}
	return out
}

// copiesPerKey groups the rows by key, keys in first-seen order and each key's
// copies in receipt order.
func copiesPerKey(rows []Row) [][]Row {
	index := make(map[Key]int, len(rows))
	var keys [][]Row
	for _, row := range rows {
		position, seen := index[row.Key()]
		if !seen {
			position = len(keys)
			index[row.Key()] = position
			keys = append(keys, nil)
		}
		keys[position] = append(keys[position], row)
	}
	for _, copies := range keys {
		slices.SortStableFunc(copies, func(a, b Row) int { return a.RetrievedAt.Compare(b.RetrievedAt) })
	}
	return keys
}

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

// The privileges the statements above need (keep in step with them). INSERT is
// the target column list, which a table grant also satisfies. UPDATE is
// the SET list of insertSQL. SELECT is every column PostgreSQL reads: the
// conflict WHERE (batch_id), and also the conflict target and the EXCLUDED
// columns, for which the INSERT documentation requires SELECT too.
var (
	upsertUpdateColumns = []string{"session_date", "session_segment", "source", "retrieved_at", "batch_id", "receipt_ohlcv"}
	upsertSelectColumns = []string{"time", "symbol", "exchange", "session_date", "session_segment", "source",
		"open", "high", "low", "close", "volume", "value", "retrieved_at", "batch_id"}
)

// WriteNeeds is what the writer's role must hold.
func WriteNeeds() []minutepg.Need {
	return []minutepg.Need{
		{Table: Table, Privilege: "INSERT", Columns: Columns},
		{Table: Table, Privilege: "UPDATE", Columns: upsertUpdateColumns},
		{Table: Table, Privilege: "SELECT", Columns: upsertSelectColumns},
	}
}

// MissingPrivileges names what db's role lacks of WriteNeeds.
func MissingPrivileges(ctx context.Context, db minutepg.Querier) ([]string, error) {
	return minutepg.Missing(ctx, db, WriteNeeds())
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

// RefusedError reports rows the table refused alone. The transaction
// committed: every other key of the group is stored, the named rows are not,
// and offering them again would be refused again. A key with a later copy that
// the table took is stored and still has its refused copy named.
type RefusedError struct{ Rows []minutepg.Refusal }

func (e *RefusedError) Error() string {
	return fmt.Sprintf("usminute: the table refused %d rows", len(e.Rows))
}

// Insert implements Store: one transaction per group, like
// SqlMinuteWriter.insert. The group goes as one statement; only when the table
// refuses a row (minutepg.RowRefusal) is it run again one row per statement,
// each in its own savepoint; a key whose row is refused is offered its next
// copy, and the refused rows come back in a *RefusedError. Any other failure
// stores nothing.
func (s *PGStore) Insert(ctx context.Context, rows []Row) (int, error) {
	return s.insert(ctx, rows, insertSQL)
}

// InsertBackfill adds missing keys without replacing any existing row.
func (s *PGStore) InsertBackfill(ctx context.Context, rows []Row) (int, error) {
	return s.insert(ctx, rows, insertPrefix+" DO NOTHING")
}

func (s *PGStore) insert(ctx context.Context, rows []Row, statement string) (int, error) {
	if len(rows) == 0 {
		return 0, nil
	}
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return 0, err
	}
	inserted, err := execInsert(ctx, tx, rows, statement)
	if err != nil {
		_ = tx.Rollback(ctx)
		if _, refused := minutepg.RowRefusal(err); refused {
			return s.insertByRow(ctx, rows, statement)
		}
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return inserted, nil
}

const (
	savepointSQL = "SAVEPOINT fillwire_row"
	rollbackSQL  = "ROLLBACK TO SAVEPOINT fillwire_row"
	releaseSQL   = "RELEASE SAVEPOINT fillwire_row"
)

// insertByRow is the second attempt at a group with a refused row. A failure
// that is not about one row rolls all of it back.
func (s *PGStore) insertByRow(ctx context.Context, rows []Row, statement string) (int, error) {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return 0, err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback(ctx)
		}
	}()
	inserted := 0
	var refused []minutepg.Refusal
	for _, copies := range copiesPerKey(rows) {
		// The earliest receipt first, as onePerKey; a later copy (a
		// correction) only when the table refused the one before it.
		for _, row := range copies {
			added, class, err := insertOne(ctx, tx, row, statement)
			if err != nil {
				return 0, err
			}
			if class == "" {
				inserted += added
				break
			}
			refused = append(refused, minutepg.Refusal{Symbol: row.Symbol, Venue: row.Venue, Minute: row.TimeUTC.UTC(), Class: class})
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	committed = true
	if len(refused) != 0 {
		return inserted, &RefusedError{Rows: refused}
	}
	return inserted, nil
}

// insertOne writes one row inside its own savepoint. A row the table refuses
// is rolled back and named by its class, and the transaction stays usable.
func insertOne(ctx context.Context, db execer, row Row, statement string) (int, string, error) {
	if _, err := db.Exec(ctx, savepointSQL); err != nil {
		return 0, "", err
	}
	added, err := execInsert(ctx, db, []Row{row}, statement)
	class, refused := minutepg.RowRefusal(err)
	if refused {
		if _, err := db.Exec(ctx, rollbackSQL); err != nil {
			return 0, "", err
		}
	} else if err != nil {
		return 0, "", err
	}
	if _, err := db.Exec(ctx, releaseSQL); err != nil {
		return 0, "", err
	}
	return added, class, nil
}

func insertGroup(ctx context.Context, db execer, rows []Row) (int, error) {
	return execInsert(ctx, db, rows, insertSQL)
}

func execInsert(ctx context.Context, db execer, rows []Row, statement string) (int, error) {
	tag, err := db.Exec(ctx, statement, insertArgs(onePerKey(rows))...)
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

// ErrWrongRole reports a connection that cannot act as the writer group.
var ErrWrongRole = errors.New("usminute: database session cannot act as the market-data writer group")

// roleSession is the part of a pgx connection assumeRole uses.
type roleSession interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// assumeRole makes the connection act as role and proves it. auto_trader's
// writer contract (hk 7488) provisions a dedicated LOGIN that inherits the
// NOLOGIN group at_marketdata_writer, so current_user is the login until the
// session sets the group. SET ROLE succeeds only for a member of the group,
// and afterwards the session holds exactly the group's privileges, not
// anything else the login could reach. An empty role skips both steps.
func assumeRole(ctx context.Context, session roleSession, role string) error {
	if role == "" {
		return nil
	}
	if _, err := session.Exec(ctx, "SET ROLE "+pgx.Identifier{role}.Sanitize()); err != nil {
		return fmt.Errorf("%w: SET ROLE %s refused (%s)", ErrWrongRole, role, ErrorClass(err))
	}
	var current string
	if err := session.QueryRow(ctx, "SELECT current_user").Scan(&current); err != nil {
		return fmt.Errorf("%w: role check failed (%s)", ErrWrongRole, ErrorClass(err))
	}
	if current != role {
		return fmt.Errorf("%w: session acts as %q, want %q", ErrWrongRole, current, role)
	}
	return nil
}

// OpenPGStore connects through a login that is a member of role (normally
// the dedicated writer login), assumes role on every physical connection of
// the pool, and returns the store and its pool. The first connection is made
// here so a refused role fails at start-up, not at the first insert.
func OpenPGStore(ctx context.Context, dsn, role string) (*PGStore, *pgxpool.Pool, error) {
	config, err := ParseDSN(dsn)
	if err != nil {
		return nil, nil, err
	}
	config.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		return assumeRole(ctx, conn, role)
	}
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, nil, fmt.Errorf("usminute: database connect failed (%s)", ErrorClass(err))
	}
	var current string
	if err := pool.QueryRow(ctx, "SELECT current_user").Scan(&current); err != nil {
		pool.Close()
		if errors.Is(err, ErrWrongRole) {
			return nil, nil, err
		}
		return nil, nil, fmt.Errorf("usminute: database connect failed (%s)", ErrorClass(err))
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
