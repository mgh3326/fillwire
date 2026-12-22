package krcandles

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/minutepg"
)

// insertSQL is auto_trader _KR_INSERT with positional parameters. Explicit
// casts pin the parameter types the server would otherwise infer from the
// target columns. The conflict clause is the SET list and WHERE of auto_trader's
// hk 8715 bridge (20261211_hk8715_public_minutes): a key holding a legacy,
// backfill or promotion row takes this receipt once (receipt_ohlcv; the guard
// trigger decides the chart prices), and a genuine first receipt is never
// replaced. The writer role needs column UPDATE on the SET list (auto_trader
// hk 8857); without it PostgreSQL refuses the whole statement, conflict or not.
const insertPrefix = `INSERT INTO public.kr_candles_1m
    (time, session_date_kst, symbol, venue, session_segment, source,
     open, high, low, close, volume, value, retrieved_at, batch_id)
VALUES
    ($1::timestamptz, $2::date, $3::text, $4::text, $5::text, $6::text,
     $7::numeric, $8::numeric, $9::numeric, $10::numeric, $11::numeric, $12::numeric,
     $13::timestamptz, $14::text)
ON CONFLICT (time, symbol, venue)`

const insertSQL = insertPrefix + ` DO UPDATE SET
    session_date_kst = EXCLUDED.session_date_kst, session_segment = EXCLUDED.session_segment,
    source = EXCLUDED.source, retrieved_at = EXCLUDED.retrieved_at,
    batch_id = EXCLUDED.batch_id,
    receipt_ohlcv = jsonb_build_array(
        EXCLUDED.open, EXCLUDED.high, EXCLUDED.low,
        EXCLUDED.close, EXCLUDED.volume, EXCLUDED.value
    )
WHERE kr_candles_1m.batch_id IS NULL
   OR ((kr_candles_1m.batch_id ILIKE '%backfill%' OR kr_candles_1m.batch_id ILIKE 'promote-%')
       AND EXCLUDED.batch_id NOT ILIKE '%backfill%'
       AND EXCLUDED.batch_id NOT ILIKE 'promote-%')`

// Only a provisional live seed can take proven turnover from a recovery.
// The bridge trigger accepts its transition to the original REST batch and
// projects receipt_ohlcv to the recent chart bar. RetrievedAt stays intact.
const backfillInsertSQL = insertPrefix + ` DO UPDATE SET
    batch_id = substr(kr_candles_1m.batch_id, length('backfill-seed-') + 1),
    receipt_ohlcv = jsonb_build_array(
        kr_candles_1m.open, kr_candles_1m.high, kr_candles_1m.low,
        kr_candles_1m.close, kr_candles_1m.volume, EXCLUDED.value
    )
WHERE left(kr_candles_1m.batch_id, length('backfill-seed-')) = 'backfill-seed-'
  AND kr_candles_1m.retrieved_at IS NOT NULL
  AND kr_candles_1m.value IS NULL
  AND EXCLUDED.value IS NOT NULL
  AND (kr_candles_1m.open, kr_candles_1m.high, kr_candles_1m.low,
       kr_candles_1m.close, kr_candles_1m.volume) IS NOT DISTINCT FROM
      (EXCLUDED.open, EXCLUDED.high, EXCLUDED.low, EXCLUDED.close, EXCLUDED.volume)`

// revisionSQL is auto_trader _KR_AUCTION_REVISION: a revision is added only
// while the stored first receipt predates the observation and does not come
// from a backfill or promotion batch, and only once per key.
const revisionSQL = `INSERT INTO public.kr_auction_minute_revisions
    (time_utc, symbol, venue, open, high, low, close, volume, value, revised_at)
SELECT time, symbol, venue,
       $4::numeric, $5::numeric, $6::numeric, $7::numeric, $8::numeric, $9::numeric,
       $10::timestamptz
FROM public.kr_candles_1m
WHERE (time, symbol, venue) = ($1::timestamptz, $2::text, $3::text)
  AND retrieved_at < $11::timestamptz
  AND batch_id NOT ILIKE '%backfill%' AND batch_id NOT ILIKE 'promote-%'
ON CONFLICT (time_utc, symbol, venue) DO NOTHING`

// The privileges the statements above need (keep in step with them). INSERT is
// the target column lists, which a table grant also satisfies. UPDATE is
// the SET list of the two upserts. SELECT is every column PostgreSQL reads:
// the conflict WHERE, and also the conflict target and the EXCLUDED columns,
// for which the INSERT documentation requires SELECT too.
var (
	insertColumns = []string{"time", "session_date_kst", "symbol", "venue", "session_segment", "source",
		"open", "high", "low", "close", "volume", "value", "retrieved_at", "batch_id"}
	revisionInsertColumns = []string{"time_utc", "symbol", "venue", "open", "high", "low", "close", "volume", "value", "revised_at"}
	upsertUpdateColumns   = []string{"session_date_kst", "session_segment", "source", "retrieved_at", "batch_id", "receipt_ohlcv"}
	upsertSelectColumns   = []string{"time", "symbol", "venue", "session_date_kst", "session_segment", "source",
		"open", "high", "low", "close", "volume", "value", "retrieved_at", "batch_id"}
	// revisionSQL reads these of Table; its own conflict target is
	// revisionKeyColumns of RevisionTable.
	revisionReadColumns = []string{"time", "symbol", "venue", "retrieved_at", "batch_id"}
	revisionKeyColumns  = []string{"time_utc", "symbol", "venue"}
)

// WriteNeeds is what the writer's role must hold.
func WriteNeeds() []minutepg.Need {
	selected := slices.Clone(upsertSelectColumns)
	for _, column := range revisionReadColumns {
		if !slices.Contains(selected, column) {
			selected = append(selected, column)
		}
	}
	return []minutepg.Need{
		{Table: Table, Privilege: "INSERT", Columns: insertColumns},
		{Table: Table, Privilege: "UPDATE", Columns: upsertUpdateColumns},
		{Table: Table, Privilege: "SELECT", Columns: selected},
		{Table: RevisionTable, Privilege: "INSERT", Columns: revisionInsertColumns},
		{Table: RevisionTable, Privilege: "SELECT", Columns: revisionKeyColumns},
	}
}

// Tx is the transaction surface PGWriter uses.
type Tx interface {
	// Exec runs one statement and returns the affected row count.
	Exec(ctx context.Context, sql string, args ...any) (int64, error)
	Commit(ctx context.Context) error
	Rollback(ctx context.Context) error
}

// DB begins transactions.
type DB interface {
	Begin(ctx context.Context) (Tx, error)
}

// PGWriter inserts each read in its own transaction, the way auto_trader's
// SqlMinuteWriter.insert commits once per symbol x venue.
type PGWriter struct {
	db       DB
	calendar *marketminute.Calendar
	clock    func() time.Time
	timeout  time.Duration
}

// Client-side deadlines. statement_timeout runs on the server and cannot
// bound a connection that stops answering, so every database call carries
// its own deadline: a stuck connection fails the read (or the lookup) and
// the caller reports it and goes on, instead of holding the poll pass or
// the websocket writer's queue.
const (
	// DefaultWriteTimeout bounds one read's whole transaction.
	DefaultWriteTimeout = 20 * time.Second
	// CleanupTimeout bounds the rollback, on a fresh deadline so a write
	// that already ran out of time still releases its connection.
	CleanupTimeout = 5 * time.Second
	// ConnectTimeout bounds the start-up connection and role check.
	ConnectTimeout = 15 * time.Second
	// LookupTimeout bounds the nxt_eligible read.
	LookupTimeout = 10 * time.Second
)

// NewPGWriter wires a writer. calendar decides the auction trading day; clock
// nil takes time.Now.
func NewPGWriter(db DB, calendar *marketminute.Calendar, clock func() time.Time) (*PGWriter, error) {
	if db == nil {
		return nil, errors.New("krcandles: write mode needs a database")
	}
	if calendar == nil {
		return nil, errors.New("krcandles: write mode needs the exchange calendar")
	}
	if clock == nil {
		clock = time.Now
	}
	return &PGWriter{db: db, calendar: calendar, clock: clock, timeout: DefaultWriteTimeout}, nil
}

// readWrite is what both attempts at one read share.
type readWrite struct {
	read      Read
	bars      []marketminute.Bar // the bars the guard kept
	batchID   string
	statement string
	retrieved time.Time
	window    AuctionWindow
	revise    bool
}

// WriteRead implements Writer. retrieved_at is read once per read, after the
// request returned, as auto_trader passes retrieved_at=clock() to insert.
//
// The read is one transaction of plain statements. Only when the table refuses
// a row (minutepg.RowRefusal) is it rolled back and run again with each bar in
// its own savepoint, so the refused bar is dropped alone. Both attempts share
// one deadline.
func (w *PGWriter) WriteRead(ctx context.Context, read Read, batchID string) (Result, error) {
	bars, guarded, err := screenRead(read.Bars)
	if err != nil {
		return Result{}, err
	}
	if len(bars) == 0 {
		var result Result
		result.refuse(guarded...)
		return result, nil
	}
	job := readWrite{read: read, bars: bars, batchID: batchID, statement: insertSQL}
	if read.Backfill {
		job.statement = backfillInsertSQL
	}
	if read.Revise && bars[0].Venue == VenueKRX {
		job.window, job.revise = AuctionWindowAt(read.ObservedBefore, w.calendar)
	}
	job.retrieved = w.clock().UTC()
	parent := ctx
	ctx, cancel := context.WithTimeout(ctx, w.timeout)
	defer cancel()
	result, rowRefused, err := w.attempt(ctx, parent, job, false)
	if rowRefused {
		result, _, err = w.attempt(ctx, parent, job, true)
	}
	if err != nil {
		return Result{}, err
	}
	result.refuse(guarded...)
	return result, nil
}

const (
	savepointSQL = "SAVEPOINT fillwire_bar"
	rollbackSQL  = "ROLLBACK TO SAVEPOINT fillwire_bar"
	releaseSQL   = "RELEASE SAVEPOINT fillwire_bar"
)

// attempt runs one transaction. Without byRow it stops at the first failure
// and says whether that failure was a statement refusing a row; a commit
// failure never is one. With byRow a row refusal drops its bar (the insert and
// its revision) and the rest go on. An error leaves nothing stored and an
// empty result.
func (w *PGWriter) attempt(ctx, parent context.Context, job readWrite, byRow bool) (result Result, rowRefused bool, err error) {
	tx, err := w.db.Begin(ctx)
	if err != nil {
		return Result{}, false, fmt.Errorf("krcandles: begin: %w", err)
	}
	defer func() {
		if err != nil {
			result = Result{}
			cleanup, cancelCleanup := context.WithTimeout(context.WithoutCancel(parent), CleanupTimeout)
			_ = tx.Rollback(cleanup)
			cancelCleanup()
		}
	}()
	for _, bar := range job.bars {
		if byRow {
			if _, err := tx.Exec(ctx, savepointSQL); err != nil {
				return result, false, fmt.Errorf("krcandles: savepoint: %w", err)
			}
		}
		one, err := writeBar(ctx, tx, job, bar)
		class, refused := minutepg.RowRefusal(err)
		switch {
		case err == nil:
			result.Add(one)
		case refused && byRow:
			if _, err := tx.Exec(ctx, rollbackSQL); err != nil {
				return result, false, fmt.Errorf("krcandles: rollback to savepoint: %w", err)
			}
			result.refuse(refusal(bar, class))
		default:
			return result, refused, err
		}
		if byRow {
			if _, err := tx.Exec(ctx, releaseSQL); err != nil {
				return result, false, fmt.Errorf("krcandles: release savepoint: %w", err)
			}
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return result, false, fmt.Errorf("krcandles: commit: %w", err)
	}
	return result, false, nil
}

// writeBar inserts one bar and, for a stored auction key, offers its revision.
func writeBar(ctx context.Context, tx Tx, job readWrite, bar marketminute.Bar) (Result, error) {
	receipt := job.retrieved
	if job.read.Backfill && !bar.ReceivedAt.IsZero() {
		receipt = bar.ReceivedAt.UTC()
	}
	created, err := tx.Exec(ctx, job.statement, insertArgs(bar, receipt, job.batchID)...)
	if err != nil {
		return Result{}, fmt.Errorf("krcandles: insert: %w", err)
	}
	if created > 0 {
		return Result{Inserted: 1}, nil
	}
	result := Result{AlreadyPresent: 1}
	if !job.revise || !revisionCandidate(bar, job.read.ObservedBefore, job.window) {
		return result, nil
	}
	added, err := tx.Exec(ctx, revisionSQL, revisionArgs(bar, job.read.ObservedBefore, job.retrieved)...)
	if err != nil {
		return Result{}, fmt.Errorf("krcandles: auction revision: %w", err)
	}
	result.RevisionsOffered = 1
	if added > 0 {
		result.RevisionsInserted = 1
	}
	return result, nil
}

func nullable(value *string) any {
	if value == nil {
		return nil
	}
	return *value
}

func insertArgs(bar marketminute.Bar, retrieved time.Time, batchID string) []any {
	return []any{
		bar.TimeUTC.UTC(), bar.SessionDate.Format("2006-01-02"), bar.Symbol, bar.Venue,
		bar.SessionSegment, bar.Source,
		bar.Open, bar.High, bar.Low, bar.Close, bar.Volume, nullable(bar.Value),
		retrieved, batchID,
	}
}

func revisionArgs(bar marketminute.Bar, observedBefore, revised time.Time) []any {
	return []any{
		bar.TimeUTC.UTC(), bar.Symbol, bar.Venue,
		bar.Open, bar.High, bar.Low, bar.Close, bar.Volume, nullable(bar.Value),
		revised, observedBefore.UTC(),
	}
}

// DefaultRole is the market-data writer group auto_trader creates (hk 7488,
// NOLOGIN): SELECT and INSERT on market-data tables, no DELETE, and UPDATE only
// on the public minute tables' receipt columns (hk 8857). The DSN's login must
// be a member; every connection runs SET ROLE to it.
const DefaultRole = "at_marketdata_writer"

// ErrRole marks a connection that cannot run as the expected writer role
// (not a member, or still another role after SET ROLE): a configuration
// error, not a transient failure.
var ErrRole = errors.New("krcandles: wrong database role")

// Pool is a pgx pool behind the DB interface.
type Pool struct{ pool *pgxpool.Pool }

// roleConn is the part of *pgx.Conn assumeRole uses.
type roleConn interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// assumeRole switches one physical connection to role and proves it. The hk
// 7488 contract provisions a dedicated login that inherits the NOLOGIN group
// at_marketdata_writer; current_user is that login until SET ROLE. After SET
// ROLE the session holds only the group's privileges, so a login that also
// carries other grants cannot use them here. A login that is not a member
// fails SET ROLE: ErrRole.
func assumeRole(ctx context.Context, conn roleConn, role string) error {
	if _, err := conn.Exec(ctx, "SET ROLE "+pgx.Identifier{role}.Sanitize()); err != nil {
		return fmt.Errorf("%w: SET ROLE %q refused", ErrRole, role)
	}
	var current string
	if err := conn.QueryRow(ctx, "SELECT current_user").Scan(&current); err != nil {
		return errors.New("krcandles: database connection failed")
	}
	if current != role {
		return fmt.Errorf("%w: session runs as role %q, want %q", ErrRole, current, role)
	}
	return nil
}

// OpenPool connects with dsn and runs every physical connection as role (see
// assumeRole), so a broad application role can never be used by mistake. The
// DSN is never echoed: a parse or connect error is reported by class only.
func OpenPool(ctx context.Context, dsn, role string) (*Pool, error) {
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, errors.New("krcandles: database DSN is invalid")
	}
	config.MaxConns = 4 // one per default poller worker: reads are written as they return
	config.ConnConfig.ConnectTimeout = 10 * time.Second
	config.ConnConfig.RuntimeParams["application_name"] = "fillwire-kr-minutes"
	config.ConnConfig.RuntimeParams["statement_timeout"] = "8000"
	config.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		return assumeRole(ctx, conn, role)
	}
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, errors.New("krcandles: database pool could not be built")
	}
	// Open one connection now so a wrong role or an unreachable database is
	// reported at start, not at the first write.
	pingCtx, cancelPing := context.WithTimeout(ctx, ConnectTimeout)
	defer cancelPing()
	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()
		if errors.Is(err, ErrRole) {
			return nil, err
		}
		return nil, errors.New("krcandles: database connection failed")
	}
	return &Pool{pool: pool}, nil
}

// Close releases the pool.
func (p *Pool) Close() { p.pool.Close() }

// Begin implements DB.
func (p *Pool) Begin(ctx context.Context) (Tx, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return pgxTx{tx}, nil
}

// QueryStrings runs a one-column text query (NXT eligibility, compare reads).
func (p *Pool) QueryStrings(ctx context.Context, sql string, args ...any) ([]string, error) {
	rows, err := p.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// MissingPrivileges names what the pool's role lacks of WriteNeeds.
func (p *Pool) MissingPrivileges(ctx context.Context) ([]string, error) {
	return minutepg.Missing(ctx, p.pool, WriteNeeds())
}

// Raw exposes the pool to the compare reader in this repository.
func (p *Pool) Raw() *pgxpool.Pool { return p.pool }

type pgxTx struct{ tx pgx.Tx }

func (t pgxTx) Exec(ctx context.Context, sql string, args ...any) (int64, error) {
	tag, err := t.tx.Exec(ctx, sql, args...)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

func (t pgxTx) Commit(ctx context.Context) error   { return t.tx.Commit(ctx) }
func (t pgxTx) Rollback(ctx context.Context) error { return t.tx.Rollback(ctx) }

// NXTEligibleSQL mirrors auto_trader load_nxt_eligible.
const NXTEligibleSQL = `SELECT symbol FROM public.kr_symbol_universe WHERE symbol = ANY($1::text[]) AND nxt_eligible IS TRUE`

// NXTEligible returns the subset of symbols marked nxt_eligible.
func (p *Pool) NXTEligible(ctx context.Context, symbols []string) (map[string]bool, error) {
	out := make(map[string]bool, len(symbols))
	if len(symbols) == 0 {
		return out, nil
	}
	lookupCtx, cancel := context.WithTimeout(ctx, LookupTimeout)
	defer cancel()
	found, err := p.QueryStrings(lookupCtx, NXTEligibleSQL, symbols)
	if err != nil {
		return nil, errors.New("krcandles: nxt_eligible read failed")
	}
	for _, symbol := range found {
		out[symbol] = true
	}
	return out, nil
}
