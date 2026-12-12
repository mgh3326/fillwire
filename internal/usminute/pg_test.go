package usminute

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type recordExec struct {
	sql  string
	args []any
	tag  pgconn.CommandTag
	err  error
}

func (r *recordExec) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	r.sql, r.args = sql, args
	return r.tag, r.err
}

// bridgeConflict is the US conflict clause of auto_trader's hk 8715 bridge
// (alembic/versions/20261211_hk8715_public_minutes.py at 407635618), copied
// with its {name}, {venue} and {day} placeholders filled in.
const bridgeConflict = `ON CONFLICT (time, symbol, exchange) DO UPDATE SET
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

func squash(sql string) string { return strings.Join(strings.Fields(sql), " ") }

// The statement writes the public store with its column names and ends with the
// bridge's conflict clause: a genuine first receipt is never replaced, and no
// chart price or DELETE is ever written.
func TestInsertStatementTargetsThePublicStore(t *testing.T) {
	got := squash(insertSQL)
	for _, want := range []string{
		"INSERT INTO public.us_candles_1m (time, session_date, symbol, exchange, session_segment, source, open, high, low, close, volume, value, retrieved_at, batch_id)",
		"SELECT u.time, u.session_date::date, u.symbol, u.exchange,",
		"FROM unnest($1::timestamptz[]",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("insert SQL lacks %q:\n%s", want, insertSQL)
		}
	}
	if !strings.HasSuffix(got, squash(bridgeConflict)) {
		t.Fatalf("conflict clause differs from the hk 8715 bridge:\n%s", insertSQL)
	}
	for _, forbidden := range []string{"research.", "DELETE", "time_utc"} {
		if strings.Contains(got, forbidden) {
			t.Fatalf("insert SQL contains %s", forbidden)
		}
	}
	if strings.Count(insertSQL, "$") != len(Columns) {
		t.Fatalf("placeholders %d, columns %d", strings.Count(insertSQL, "$"), len(Columns))
	}
}

// One DO UPDATE statement may not propose a key twice (PostgreSQL refuses the
// whole statement), so the earliest receipt of a repeated key is the one sent.
func TestInsertSendsEachKeyOnceWithItsFirstReceipt(t *testing.T) {
	row := func(minute int, received time.Duration, closeAt string) Row {
		return Row{TimeUTC: start.Add(time.Duration(minute) * time.Minute), SessionDate: "2026-11-24", Symbol: "NVDA", Venue: VenueKISDay,
			SessionSegment: SegmentDay, Source: SourceKIS, Open: "1", High: "2", Low: "1", Close: closeAt, Volume: "3",
			RetrievedAt: start.Add(received), BatchID: "b1"}
	}
	exec := &recordExec{tag: pgconn.NewCommandTag("INSERT 0 2")}
	rows := []Row{row(0, 2*time.Hour, "1.9"), row(1, time.Hour, "1.5"), row(0, time.Hour, "1.1"), row(0, 3*time.Hour, "1.3")}
	if _, err := insertGroup(context.Background(), exec, rows); err != nil {
		t.Fatal(err)
	}
	times, closes, retrieved := exec.args[0].([]time.Time), exec.args[9].([]string), exec.args[12].([]time.Time)
	if len(times) != 2 || !times[0].Equal(start) || !times[1].Equal(start.Add(time.Minute)) {
		t.Fatalf("keys sent = %v", times)
	}
	if closes[0] != "1.1" || !retrieved[0].Equal(start.Add(time.Hour)) {
		t.Fatalf("row kept = close %s at %s, want the earliest receipt", closes[0], retrieved[0])
	}
}

func TestInsertArgsAreColumnAligned(t *testing.T) {
	value := "9.5"
	rows := []Row{
		{TimeUTC: start, SessionDate: "2026-11-24", Symbol: "NVDA", Venue: "NASD", SessionSegment: "US_REGULAR", Source: "KIS",
			Open: "1.10", High: "2", Low: "1", Close: "1.5", Volume: "3", Value: &value, RetrievedAt: start.Add(time.Hour), BatchID: "b1"},
		{TimeUTC: start.Add(time.Minute), SessionDate: "2026-11-24", Symbol: "NVDA", Venue: "NASD", SessionSegment: "US_REGULAR", Source: "TOSS",
			Open: "1", High: "2", Low: "1", Close: "1.5", Volume: "4", Value: nil, RetrievedAt: start.Add(2 * time.Hour), BatchID: "b1"},
	}
	exec := &recordExec{tag: pgconn.NewCommandTag("INSERT 0 1")}
	inserted, err := insertGroup(context.Background(), exec, rows)
	if err != nil || inserted != 1 {
		t.Fatalf("inserted %d err %v", inserted, err)
	}
	args := exec.args
	if len(args) != len(Columns) {
		t.Fatalf("%d args", len(args))
	}
	byColumn := map[string]any{}
	for index, column := range Columns {
		byColumn[column] = args[index]
	}
	if got := byColumn["time"].([]time.Time); !got[1].Equal(start.Add(time.Minute)) {
		t.Fatalf("time %v", got)
	}
	if got := byColumn["open"].([]string); got[0] != "1.10" {
		t.Fatalf("open %v: the decimal string must pass unchanged", got)
	}
	if got := byColumn["source"].([]string); got[1] != "TOSS" {
		t.Fatalf("source %v", got)
	}
	if got := byColumn["volume"].([]string); got[1] != "4" {
		t.Fatalf("volume %v", got)
	}
	if got := byColumn["value"].([]*string); *got[0] != "9.5" || got[1] != nil {
		t.Fatalf("value %v", got)
	}
	if got := byColumn["retrieved_at"].([]time.Time); !got[1].Equal(start.Add(2 * time.Hour)) {
		t.Fatalf("retrieved_at %v", got)
	}
	if got := byColumn["batch_id"].([]string); got[0] != "b1" {
		t.Fatalf("batch_id %v", got)
	}
	if got := byColumn["session_date"].([]string); got[0] != "2026-11-24" {
		t.Fatalf("session_date %v", got)
	}
}

func TestParseDSNRefusesCleartextToARemoteHost(t *testing.T) {
	refused := []string{
		"",
		"postgres://w:secret@db.example.invalid:5432/at",
		"postgres://w:secret@db.example.invalid:5432/at?sslmode=disable",
		"postgres://w:secret@db.example.invalid:5432/at?sslmode=prefer",
		"host=db.example.invalid user=w password=secret dbname=at sslmode=allow",
		"not a dsn ::::",
	}
	for _, dsn := range refused {
		_, err := ParseDSN(dsn)
		if !errors.Is(err, ErrDSN) {
			t.Errorf("%q accepted (err %v)", dsn, err)
		}
		if err != nil && strings.Contains(err.Error(), "secret") {
			t.Errorf("error leaks the DSN: %v", err)
		}
	}
	allowed := []string{
		"postgres://w:secret@db.example.invalid:5432/at?sslmode=require",
		"postgres://w:secret@db.example.invalid:5432/at?sslmode=verify-full",
		"postgres://w:secret@127.0.0.1:5432/at?sslmode=disable",
		"postgres://w:secret@localhost:5432/at",
		"host=/var/run/postgresql user=w dbname=at",
	}
	for _, dsn := range allowed {
		if _, err := ParseDSN(dsn); err != nil {
			t.Errorf("%q refused: %v", dsn, err)
		}
	}
}

func TestErrorClassNeverCarriesTheMessage(t *testing.T) {
	cases := map[error]string{
		&pgconn.PgError{Code: "23514", Message: "value 'BAQ'"}:   "check_violation",
		&pgconn.PgError{Code: "42501", Message: "x"}:             "insufficient_privilege",
		&pgconn.PgError{Code: "57014", Message: "x"}:             "sqlstate_57014",
		context.DeadlineExceeded:                                 "timeout",
		errors.New("dial tcp 10.0.0.1: password=secret refused"): "db_error",
	}
	for err, want := range cases {
		if got := ErrorClass(err); got != want {
			t.Errorf("%v: %s, want %s", err, got, want)
		}
	}
}

type fakeRoleSession struct {
	execs   []string
	execErr error
	current string
}

func (s *fakeRoleSession) Exec(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
	s.execs = append(s.execs, sql)
	if s.execErr != nil {
		return pgconn.CommandTag{}, s.execErr
	}
	return pgconn.NewCommandTag("SET"), nil
}

func (s *fakeRoleSession) QueryRow(context.Context, string, ...any) pgx.Row {
	return fakeRow{s.current}
}

type fakeRow struct{ value string }

func (r fakeRow) Scan(dest ...any) error {
	*dest[0].(*string) = r.value
	return nil
}

// hk 7488 provisions a LOGIN that inherits the NOLOGIN group, so the session
// must SET ROLE to the group and prove it acts as the group.
func TestAssumeRoleSetsAndVerifiesTheWriterGroup(t *testing.T) {
	session := &fakeRoleSession{current: DefaultRole}
	if err := assumeRole(context.Background(), session, DefaultRole); err != nil {
		t.Fatal(err)
	}
	if len(session.execs) != 1 || session.execs[0] != `SET ROLE "at_marketdata_writer"` {
		t.Fatalf("execs = %q", session.execs)
	}
	// Not a member: SET ROLE is refused.
	refused := &fakeRoleSession{execErr: &pgconn.PgError{Code: "42501", Message: "permission denied to set role"}}
	if err := assumeRole(context.Background(), refused, DefaultRole); !errors.Is(err, ErrWrongRole) || strings.Contains(err.Error(), "permission denied") {
		t.Fatalf("err = %v", err)
	}
	// The session does not act as the group afterwards.
	other := &fakeRoleSession{current: "fillwire_login"}
	if err := assumeRole(context.Background(), other, DefaultRole); !errors.Is(err, ErrWrongRole) {
		t.Fatalf("err = %v", err)
	}
	// A quoted identifier, never string-built SQL.
	odd := &fakeRoleSession{current: `we"ird`}
	if err := assumeRole(context.Background(), odd, `we"ird`); err != nil || odd.execs[0] != `SET ROLE "we""ird"` {
		t.Fatalf("execs = %q err = %v", odd.execs, err)
	}
	// An empty role (compare against any DSN) skips the step.
	none := &fakeRoleSession{}
	if err := assumeRole(context.Background(), none, ""); err != nil || len(none.execs) != 0 {
		t.Fatalf("execs = %q err = %v", none.execs, err)
	}
}
