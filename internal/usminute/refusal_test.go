package usminute

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/minutepg"
)

// scriptDB is a fake table behind PGStore whose statements fail the way
// PostgreSQL's do: after a failed statement the transaction takes nothing but
// ROLLBACK TO SAVEPOINT.
type scriptDB struct {
	rows map[Key]bool
	// fail is the error of any insert statement proposing that minute of the
	// symbol.
	fail      map[string]error
	commitErr error
	log       []string
	rollbacks int
	commits   int
}

func newScriptDB() *scriptDB { return &scriptDB{rows: map[Key]bool{}, fail: map[string]error{}} }

func failKey(symbol string, minute int) string { return symbol + "/" + strconv.Itoa(minute) }

func (d *scriptDB) Begin(context.Context) (pgx.Tx, error) {
	d.log = append(d.log, "begin")
	return &scriptTx{db: d, pending: map[Key]bool{}}, nil
}

type scriptTx struct {
	pgx.Tx // the store uses Exec, Commit and Rollback only
	db     *scriptDB
	// pending rows of this transaction and its copy at the savepoint.
	pending, saved map[Key]bool
	aborted        bool
}

func (tx *scriptTx) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	if sql == rollbackSQL {
		tx.db.log = append(tx.db.log, "rollback to")
		tx.pending, tx.aborted = maps.Clone(tx.saved), false
		return pgconn.CommandTag{}, nil
	}
	if tx.aborted {
		return pgconn.CommandTag{}, &pgconn.PgError{Code: "25P02"}
	}
	switch sql {
	case savepointSQL:
		tx.db.log = append(tx.db.log, "savepoint")
		tx.saved = maps.Clone(tx.pending)
		return pgconn.CommandTag{}, nil
	case releaseSQL:
		tx.db.log = append(tx.db.log, "release")
		return pgconn.CommandTag{}, nil
	}
	times, symbols, venues := args[0].([]time.Time), args[2].([]string), args[3].([]string)
	tx.db.log = append(tx.db.log, fmt.Sprintf("insert %d", len(times)))
	added := 0
	for i := range times {
		if err := tx.db.fail[failKey(symbols[i], int(times[i].Sub(start)/time.Minute))]; err != nil {
			tx.aborted = true
			return pgconn.CommandTag{}, err
		}
		if key := (Key{TimeUTC: times[i], Symbol: symbols[i], Venue: venues[i]}); !tx.db.rows[key] && !tx.pending[key] {
			tx.pending[key] = true
			added++
		}
	}
	return pgconn.NewCommandTag("INSERT 0 " + strconv.Itoa(added)), nil
}

func (tx *scriptTx) Commit(context.Context) error {
	if tx.db.commitErr != nil {
		return tx.db.commitErr
	}
	maps.Copy(tx.db.rows, tx.pending)
	tx.db.commits++
	return nil
}

func (tx *scriptTx) Rollback(context.Context) error {
	tx.db.rollbacks++
	return nil
}

func scriptSink(t *testing.T, db *scriptDB, logs *[]string) *Sink {
	t.Helper()
	sink, err := NewSink(Config{Mode: ModeWrite, Store: &PGStore{db: db}, Logf: func(format string, args ...any) {
		if logs != nil {
			*logs = append(*logs, fmt.Sprintf(format, args...))
		}
	}})
	if err != nil {
		t.Fatal(err)
	}
	return sink
}

func flush(t *testing.T, sink *Sink) {
	t.Helper()
	if err := sink.Flush(); err != nil {
		t.Fatal(err)
	}
}

func refused(code string) error {
	return &pgconn.PgError{Code: code, Message: "secret value 12345", Detail: "Failing row contains (12345)"}
}

var threeNVDA = []spec{{"NVDA", "NASD", 0}, {"NVDA", "NASD", 1}, {"NVDA", "NASD", 2}}

func TestCleanGroupIsOneStatement(t *testing.T) {
	db := newScriptDB()
	sink := scriptSink(t, db, nil)
	writeBars(t, sink, threeNVDA...)
	flush(t, sink)
	if !slices.Equal(db.log, []string{"begin", "insert 3"}) || db.commits != 1 || sink.Snapshot().Inserted != 3 {
		t.Fatalf("statements %v report %+v", db.log, sink.Snapshot())
	}
}

func TestRefusedRowIsDroppedAloneAndNeverRetried(t *testing.T) {
	db := newScriptDB()
	db.fail[failKey("NVDA", 1)] = refused("23514")
	var logs []string
	sink := scriptSink(t, db, &logs)
	writeBars(t, sink, threeNVDA...)
	flush(t, sink)
	report := sink.Snapshot()
	want := []minutepg.Refusal{{Symbol: "NVDA", Venue: "NASD", Minute: start.Add(time.Minute), Class: "check_violation"}}
	if report.Inserted != 2 || report.Refused != 1 || report.AlreadyPresent != 0 || !reflect.DeepEqual(report.Refusals, want) {
		t.Fatalf("report %+v", report)
	}
	if len(report.WriteErrors) != 0 || report.RetryPending != 0 || len(sink.retry) != 0 {
		t.Fatalf("a refused row is not a failed group: %+v retry %v", report, sink.retry)
	}
	wantLog := []string{"begin", "insert 3", "begin",
		"savepoint", "insert 1", "release", "savepoint", "insert 1", "rollback to", "release", "savepoint", "insert 1", "release"}
	if !slices.Equal(db.log, wantLog) || db.rollbacks != 1 || db.commits != 1 {
		t.Fatalf("statements %v", db.log)
	}
	if len(logs) != 1 || !strings.Contains(logs[0], "class=check_violation") || strings.Contains(logs[0], "12345") {
		t.Fatalf("logs %q", logs)
	}
	// A later flush of the same group stores new rows, in one statement.
	db.log = nil
	writeBars(t, sink, spec{"NVDA", "NASD", 3})
	flush(t, sink)
	if !slices.Equal(db.log, []string{"begin", "insert 1"}) || sink.Snapshot().Inserted != 3 || sink.Snapshot().Refused != 1 {
		t.Fatalf("statements %v report %+v", db.log, sink.Snapshot())
	}
}

func TestWhichFailuresRefuseARow(t *testing.T) {
	for _, tc := range []struct {
		name  string
		err   error
		class string // "" is a whole failure
	}{
		{"numeric out of range", refused("22003"), "sqlstate_22003"},
		{"check violation", refused("23514"), "check_violation"},
		{"not null violation", refused("23502"), "not_null_violation"},
		{"insufficient privilege", refused("42501"), ""},
		{"serialization failure", refused("40001"), ""},
		{"too many connections", refused("53300"), ""},
		{"statement timeout", refused("57014"), ""},
		{"client timeout", context.DeadlineExceeded, ""},
		{"connection lost", errors.New("conn closed"), ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := newScriptDB()
			db.fail[failKey("NVDA", 1)] = tc.err
			sink := scriptSink(t, db, nil)
			writeBars(t, sink, threeNVDA...)
			flush(t, sink)
			report := sink.Snapshot()
			if tc.class != "" {
				if report.Inserted != 2 || report.Refused != 1 || report.Refusals[0].Class != tc.class || report.RetryPending != 0 {
					t.Fatalf("report %+v", report)
				}
				return
			}
			assertWholeFailure(t, sink, 3)
			if db.commits != 0 || db.rollbacks != 1 || !slices.Equal(db.log, []string{"begin", "insert 3"}) {
				t.Fatalf("commits %d rollbacks %d statements %v", db.commits, db.rollbacks, db.log)
			}
		})
	}
}

// assertWholeFailure: nothing stored, nothing counted, every row queued.
func assertWholeFailure(t *testing.T, sink *Sink, rows int) {
	t.Helper()
	report := sink.Snapshot()
	if report.Inserted != 0 || report.AlreadyPresent != 0 || report.Refused != 0 || report.Refusals != nil ||
		len(report.WriteErrors) != 1 || report.RetryPending != rows || len(sink.retry) != rows {
		t.Fatalf("report %+v retry %d", report, len(sink.retry))
	}
}

func TestCommitFailureIsAWholeFailure(t *testing.T) {
	for _, byRow := range []bool{false, true} {
		db := newScriptDB()
		db.commitErr = refused("23503")
		if byRow {
			db.fail[failKey("NVDA", 0)] = refused("23514")
		}
		sink := scriptSink(t, db, nil)
		writeBars(t, sink, threeNVDA...)
		flush(t, sink)
		assertWholeFailure(t, sink, 3)
		if len(db.rows) != 0 {
			t.Fatalf("byRow=%v: %v", byRow, db.rows)
		}
	}
}

func TestWholeFailureDuringTheSecondAttemptQueuesTheGroup(t *testing.T) {
	db := newScriptDB()
	db.fail[failKey("NVDA", 1)] = refused("23514")
	db.fail[failKey("NVDA", 2)] = refused("57014") // reached row by row only
	sink := scriptSink(t, db, nil)
	writeBars(t, sink, spec{"NVDA", "NASD", 0}, spec{"NVDA", "NASD", 1}, spec{"NVDA", "NASD", 2})
	// The first statement proposes every row and meets the refusal first.
	flush(t, sink)
	assertWholeFailure(t, sink, 3)
	if len(db.rows) != 0 || db.commits != 0 || db.rollbacks != 2 {
		t.Fatalf("rows %v commits %d rollbacks %d", db.rows, db.commits, db.rollbacks)
	}
	// The retry runs once the failure is gone, and drops the refused row.
	delete(db.fail, failKey("NVDA", 2))
	flush(t, sink)
	if report := sink.Snapshot(); report.Inserted != 2 || report.Refused != 1 || report.RetryPending != 0 || len(sink.retry) != 0 {
		t.Fatalf("after retry %+v", report)
	}
}

func TestEveryRowRefusedQueuesNothing(t *testing.T) {
	db := newScriptDB()
	for minute := range 3 {
		db.fail[failKey("NVDA", minute)] = refused("23514")
	}
	sink := scriptSink(t, db, nil)
	writeBars(t, sink, threeNVDA...)
	flush(t, sink)
	report := sink.Snapshot()
	if report.Refused != 3 || report.Inserted != 0 || report.AlreadyPresent != 0 || report.RetryPending != 0 || len(report.WriteErrors) != 0 || db.commits != 1 {
		t.Fatalf("report %+v commits %d", report, db.commits)
	}
}

// Neither a refused key nor a second copy of it counts as already present.
func TestAlreadyPresentNeverCountsARefusedBar(t *testing.T) {
	db := newScriptDB()
	db.fail[failKey("NVDA", 1)] = refused("23514")
	db.rows[Key{TimeUTC: start, Symbol: "NVDA", Venue: "NASD"}] = true
	sink := scriptSink(t, db, nil)
	writeBars(t, sink, spec{"NVDA", "NASD", 0}, spec{"NVDA", "NASD", 1}, spec{"NVDA", "NASD", 1})
	flush(t, sink)
	if report := sink.Snapshot(); report.Refused != 1 || report.AlreadyPresent != 1 || report.Inserted != 0 {
		t.Fatalf("report %+v", report)
	}
}

func TestBackfillWithARefusedRowIsAcknowledged(t *testing.T) {
	db := newScriptDB()
	db.fail[failKey("NVDA", 0)] = refused("23514")
	sink := scriptSink(t, db, nil)
	var bars []marketminute.Bar
	for minute := range 2 {
		bar := usBar("NASD", SegmentRegular, start.Add(time.Duration(minute)*time.Minute))
		bar.Symbol, bar.ReceivedAt = "NVDA", start.Add(time.Hour)
		bars = append(bars, bar)
	}
	if err := sink.WriteBackfill(context.Background(), bars, nil); err != nil {
		t.Fatal(err)
	}
	if report := sink.Snapshot(); report.Refused != 1 || report.Inserted != 1 || len(sink.retry) != 0 {
		t.Fatalf("report %+v", report)
	}
}

// A bar the writer's own rules refuse is reported as "guard", and a batch
// names and logs at most minutepg.MaxRefusals of its refused bars.
func TestGuardRefusalsAreNamedAndCapped(t *testing.T) {
	var logs []string
	sink := scriptSink(t, newScriptDB(), &logs)
	for minute := range minutepg.MaxRefusals + 5 {
		bar := usBar("NASD", SegmentDay, start.Add(time.Duration(minute)*time.Minute))
		bar.ReceivedAt = start.Add(2 * time.Hour)
		if err := sink.Write(context.Background(), bar); err != nil {
			t.Fatal(err)
		}
	}
	report := sink.Snapshot()
	if report.Refused != minutepg.MaxRefusals+5 || len(report.Refusals) != minutepg.MaxRefusals || len(logs) != minutepg.MaxRefusals {
		t.Fatalf("refused %d named %d logged %d", report.Refused, len(report.Refusals), len(logs))
	}
	if first := report.Refusals[0]; first.Class != minutepg.ClassGuard || first.Venue != "NASD" || !first.Minute.Equal(start) {
		t.Fatalf("first %+v", first)
	}
}

// Keep the column lists of the privilege check in step with the SQL.
func TestWriteNeedsFollowTheStatement(t *testing.T) {
	_, set, _ := strings.Cut(insertSQL, "DO UPDATE SET")
	set, where, _ := strings.Cut(set, "\nWHERE ")
	var assigned []string
	for _, match := range regexp.MustCompile(`(?:^|,)\s*(\w+) = `).FindAllStringSubmatch(set, -1) {
		assigned = append(assigned, match[1])
	}
	if !slices.Equal(assigned, upsertUpdateColumns) {
		t.Fatalf("insertSQL sets %v, checked %v", assigned, upsertUpdateColumns)
	}
	for _, match := range regexp.MustCompile(`us_candles_1m\.(\w+)`).FindAllStringSubmatch(where, -1) {
		if !slices.Contains(upsertSelectColumns, match[1]) {
			t.Fatalf("the conflict clause reads %s, which is not checked", match[1])
		}
	}
	// PostgreSQL requires SELECT on every column read through EXCLUDED.
	for _, match := range regexp.MustCompile(`EXCLUDED\.(\w+)`).FindAllStringSubmatch(insertSQL, -1) {
		if !slices.Contains(upsertSelectColumns, match[1]) {
			t.Fatalf("the statement reads EXCLUDED.%s, which is not checked", match[1])
		}
	}
	for _, column := range ConflictKey {
		if !slices.Contains(upsertSelectColumns, column) {
			t.Fatalf("conflict target %s is not checked", column)
		}
	}
}
