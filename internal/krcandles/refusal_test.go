package krcandles

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/minutepg"
)

// scriptDB is fakeTable with statements that fail the way PostgreSQL's do:
// after a failed statement the transaction takes nothing but ROLLBACK TO
// SAVEPOINT.
type scriptDB struct {
	*fakeTable
	// fail is the error of the insert of the bar starting at that instant.
	fail map[time.Time]error
	// failRevision is the error of every revision statement.
	failRevision error
	commitErr    error
	// log names every statement, attempts separated by "begin".
	log       []string
	inserted  []time.Time // bar start of every insert statement sent
	receipts  []time.Time // retrieved_at of every insert statement sent
	deadlines []time.Time
}

func newScriptDB() *scriptDB {
	return &scriptDB{fakeTable: newFakeTable(), fail: map[time.Time]error{}}
}

func (d *scriptDB) Begin(ctx context.Context) (Tx, error) {
	tx, err := d.fakeTable.Begin(ctx)
	if err != nil {
		return nil, err
	}
	d.log = append(d.log, "begin")
	return &scriptTx{db: d, fakeTx: tx.(*fakeTx)}, nil
}

type scriptTx struct {
	db      *scriptDB
	aborted bool
	saved   map[string]storedRow
	revs    map[string][]any
	*fakeTx
}

func (tx *scriptTx) Exec(ctx context.Context, sql string, args ...any) (int64, error) {
	deadline, _ := ctx.Deadline()
	tx.db.deadlines = append(tx.db.deadlines, deadline)
	if sql == rollbackSQL {
		tx.db.log = append(tx.db.log, "rollback to")
		tx.pendingRows, tx.pendingRevs, tx.aborted = maps.Clone(tx.saved), maps.Clone(tx.revs), false
		return 0, nil
	}
	if tx.aborted {
		return 0, &pgconn.PgError{Code: "25P02"}
	}
	switch sql {
	case savepointSQL:
		tx.db.log = append(tx.db.log, "savepoint")
		tx.saved, tx.revs = maps.Clone(tx.pendingRows), maps.Clone(tx.pendingRevs)
		return 0, nil
	case releaseSQL:
		tx.db.log = append(tx.db.log, "release")
		return 0, nil
	case revisionSQL:
		tx.db.log = append(tx.db.log, "revision")
		if tx.db.failRevision != nil {
			tx.aborted = true
			return 0, tx.db.failRevision
		}
	default:
		tx.db.log = append(tx.db.log, "insert")
		at := args[0].(time.Time)
		tx.db.inserted = append(tx.db.inserted, at)
		tx.db.receipts = append(tx.db.receipts, args[12].(time.Time))
		if err := tx.db.fail[at]; err != nil {
			tx.aborted = true
			return 0, err
		}
	}
	return tx.fakeTx.Exec(ctx, sql, args...)
}

func (tx *scriptTx) Commit(ctx context.Context) error {
	if tx.db.commitErr != nil {
		return tx.db.commitErr
	}
	return tx.fakeTx.Commit(ctx)
}

func refused(code string) error {
	return &pgconn.PgError{Code: code, Message: "secret value 12345", Detail: "Failing row contains (12345)"}
}

func threeBars(t *testing.T) []marketminute.Bar {
	t.Helper()
	return []marketminute.Bar{
		bar(t, VenueKRX, "2026-11-30 10:00:00", marketminute.SegmentKRXRegular, "1"),
		bar(t, VenueKRX, "2026-11-30 10:01:00", marketminute.SegmentKRXRegular, "1"),
		bar(t, VenueKRX, "2026-11-30 10:02:00", marketminute.SegmentKRXRegular, "1"),
	}
}

var krxTarget = marketminute.Target{Market: "kr", Symbol: "005930", Venue: VenueKRX}

func storedMinutes(db *scriptDB, bars []marketminute.Bar) []bool {
	var out []bool
	for _, b := range bars {
		_, ok := db.rows[key(b.TimeUTC, b.Symbol, b.Venue)]
		out = append(out, ok)
	}
	return out
}

func TestRefusedRowIsDroppedAloneAndOfferedAgain(t *testing.T) {
	db := newScriptDB()
	bars := threeBars(t)
	db.fail[bars[1].TimeUTC] = refused("23514")
	w, _ := NewPGWriter(db, calendar(t), clockAt(bars[2].TimeUTC.Add(2*time.Minute)))
	sink := NewPollerSink(w)
	sink.StartBatch(bars[2].TimeUTC)
	if err := sink.WriteRead(context.Background(), krxTarget, bars[2].TimeUTC, bars); err != nil {
		t.Fatal(err)
	}
	if got := storedMinutes(db, bars); !slices.Equal(got, []bool{true, false, true}) {
		t.Fatalf("stored %v", got)
	}
	want := Result{Inserted: 2, Refused: 1, Refusals: []minutepg.Refusal{
		{Symbol: "005930", Venue: VenueKRX, Minute: bars[1].TimeUTC, Class: "check_violation"}}}
	if got := sink.Result(); !reflect.DeepEqual(got, want) || sink.Failures() != 0 {
		t.Fatalf("result %+v failures %d, want %+v", got, sink.Failures(), want)
	}
	wantLog := []string{"begin", "insert", "insert", // the plain attempt stops at the refusal
		"begin", "savepoint", "insert", "release", "savepoint", "insert", "rollback to", "release", "savepoint", "insert", "release"}
	if !slices.Equal(db.log, wantLog) || db.rollbacks != 1 || db.commits != 1 {
		t.Fatalf("statements %v rollbacks %d commits %d", db.log, db.rollbacks, db.commits)
	}

	// The same page again: only the refused bar reaches the writer.
	db.inserted = nil
	sink.StartBatch(bars[2].TimeUTC.Add(time.Minute))
	if err := sink.WriteRead(context.Background(), krxTarget, bars[2].TimeUTC, bars); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(db.inserted, []time.Time{bars[1].TimeUTC, bars[1].TimeUTC}) { // plain attempt, then by bar
		t.Fatalf("re-read offered %v, want only %v", db.inserted, bars[1].TimeUTC)
	}
	if got := sink.Result(); got.Refused != 1 || got.Inserted != 0 || got.AlreadyPresent != 0 {
		t.Fatalf("re-read result %+v", got)
	}

	// Once the table takes it, it is stored and no longer offered.
	delete(db.fail, bars[1].TimeUTC)
	for range 2 {
		db.inserted = nil
		if err := sink.WriteRead(context.Background(), krxTarget, bars[2].TimeUTC, bars); err != nil {
			t.Fatal(err)
		}
	}
	if len(db.inserted) != 0 || !slices.Equal(storedMinutes(db, bars), []bool{true, true, true}) {
		t.Fatalf("after it was taken: offered %v stored %v", db.inserted, storedMinutes(db, bars))
	}
}

func TestCleanReadUsesNoSavepoint(t *testing.T) {
	db := newScriptDB()
	bars := threeBars(t)
	w, _ := NewPGWriter(db, calendar(t), nil)
	result, err := w.WriteRead(context.Background(), Read{Bars: bars}, "b")
	if err != nil || !reflect.DeepEqual(result, Result{Inserted: 3}) {
		t.Fatalf("result %+v %v", result, err)
	}
	if !slices.Equal(db.log, []string{"begin", "insert", "insert", "insert"}) || db.commits != 1 {
		t.Fatalf("statements %v", db.log)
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
			bars := threeBars(t)
			db.fail[bars[1].TimeUTC] = tc.err
			w, _ := NewPGWriter(db, calendar(t), nil)
			result, err := w.WriteRead(context.Background(), Read{Bars: bars}, "b")
			if tc.class != "" {
				if err != nil || result.Inserted != 2 || result.Refused != 1 || result.Refusals[0].Class != tc.class {
					t.Fatalf("result %+v %v", result, err)
				}
				return
			}
			if !errors.Is(err, tc.err) || !reflect.DeepEqual(result, Result{}) {
				t.Fatalf("whole failure: result %+v err %v", result, err)
			}
			if db.began != 1 || db.commits != 0 || db.rollbacks != 1 || len(db.rows) != 0 {
				t.Fatalf("began %d commits %d rollbacks %d rows %d", db.began, db.commits, db.rollbacks, len(db.rows))
			}
		})
	}
}

// A commit failure is never a row refusal, whatever its SQLSTATE.
func TestCommitFailureIsAWholeFailure(t *testing.T) {
	for _, byRow := range []bool{false, true} {
		db := newScriptDB()
		bars := threeBars(t)
		db.commitErr = refused("23503")
		if byRow {
			db.fail[bars[0].TimeUTC] = refused("23514")
		}
		w, _ := NewPGWriter(db, calendar(t), nil)
		result, err := w.WriteRead(context.Background(), Read{Bars: bars}, "b")
		if !errors.Is(err, db.commitErr) || !reflect.DeepEqual(result, Result{}) || len(db.rows) != 0 {
			t.Fatalf("byRow=%v: result %+v err %v rows %d", byRow, result, err, len(db.rows))
		}
		attempts := 1
		if byRow {
			attempts = 2
		}
		if db.began != attempts || db.rollbacks != attempts {
			t.Fatalf("byRow=%v: began %d rollbacks %d", byRow, db.began, db.rollbacks)
		}
	}
}

func TestWholeFailureDuringTheSecondAttemptStoresAndReportsNothing(t *testing.T) {
	db := newScriptDB()
	bars := threeBars(t)
	db.fail[bars[1].TimeUTC] = refused("23514")
	db.fail[bars[2].TimeUTC] = refused("57014") // reached by the second attempt only
	guarded := bars[0]
	guarded.TimeUTC, guarded.Low = guarded.TimeUTC.Add(10*time.Minute), "0"
	w, _ := NewPGWriter(db, calendar(t), nil)
	sink := NewPollerSink(w)
	err := sink.WriteRead(context.Background(), krxTarget, bars[2].TimeUTC, append(slices.Clone(bars), guarded))
	var classed interface{ Class() string }
	if !errors.As(err, &classed) || classed.Class() != ClassWriteFailed {
		t.Fatalf("err %v", err)
	}
	if !reflect.DeepEqual(sink.Result(), Result{}) || len(db.rows) != 0 || db.began != 2 || db.rollbacks != 2 || db.commits != 0 {
		t.Fatalf("result %+v rows %d began %d rollbacks %d", sink.Result(), len(db.rows), db.began, db.rollbacks)
	}
	// Nothing was marked written: the next read offers every bar again.
	db.fail, db.inserted = map[time.Time]error{}, nil
	if err := sink.WriteRead(context.Background(), krxTarget, bars[2].TimeUTC, bars); err != nil || len(db.inserted) != 3 {
		t.Fatalf("offered %v %v", db.inserted, err)
	}
}

func TestEveryBarRefusedIsAnEmptyCommittedRead(t *testing.T) {
	db := newScriptDB()
	bars := threeBars(t)
	for _, b := range bars {
		db.fail[b.TimeUTC] = refused("23514")
	}
	w, _ := NewPGWriter(db, calendar(t), nil)
	result, err := w.WriteRead(context.Background(), Read{Bars: bars}, "b")
	if err != nil || result.Refused != 3 || result.Inserted != 0 || result.AlreadyPresent != 0 || db.commits != 1 || len(db.rows) != 0 {
		t.Fatalf("result %+v err %v commits %d", result, err, db.commits)
	}
}

// The insert and its auction revision are one bar: a refused revision refuses
// the bar, which is then neither "already present" nor an offered revision.
func TestRefusedRevisionRefusesItsBar(t *testing.T) {
	db := newScriptDB()
	auction := bar(t, VenueKRX, "2026-11-30 15:30:00", marketminute.SegmentUnknown, "5")
	fresh := bar(t, VenueKRX, "2026-11-30 15:31:00", marketminute.SegmentUnknown, "5")
	observed := kstAt(t, "2026-11-30 15:40:00")
	db.rows[key(auction.TimeUTC, auction.Symbol, auction.Venue)] = storedRow{retrieved: observed.Add(-time.Hour), batch: "x"}
	db.failRevision = refused("22003")
	w, _ := NewPGWriter(db, calendar(t), clockAt(observed))
	result, err := w.WriteRead(context.Background(), Read{ObservedBefore: observed, Bars: []marketminute.Bar{auction, fresh}, Revise: true}, "b")
	if err != nil {
		t.Fatal(err)
	}
	if result.Inserted != 1 || result.AlreadyPresent != 0 || result.RevisionsOffered != 0 || result.Refused != 1 || !result.Refusals[0].Minute.Equal(auction.TimeUTC) {
		t.Fatalf("result %+v", result)
	}
	if len(db.revisions) != 0 {
		t.Fatalf("revisions %v", db.revisions)
	}
}

func TestBothAttemptsShareTheReceiptAndTheDeadline(t *testing.T) {
	db := newScriptDB()
	bars := threeBars(t)
	db.fail[bars[2].TimeUTC] = refused("23514")
	ticks := 0
	w, _ := NewPGWriter(db, calendar(t), func() time.Time {
		ticks++
		return bars[2].TimeUTC.Add(time.Duration(ticks) * time.Hour)
	})
	if _, err := w.WriteRead(context.Background(), Read{Bars: bars}, "b"); err != nil {
		t.Fatal(err)
	}
	if ticks != 1 || len(db.receipts) != 6 {
		t.Fatalf("clock read %d times for %d inserts", ticks, len(db.receipts))
	}
	for _, receipt := range db.receipts {
		if !receipt.Equal(db.receipts[0]) {
			t.Fatalf("receipts %v", db.receipts)
		}
	}
	for _, deadline := range db.deadlines {
		if deadline.IsZero() || !deadline.Equal(db.deadlines[0]) {
			t.Fatalf("deadlines %v", db.deadlines)
		}
	}
}

// A report names at most minutepg.MaxRefusals bars, and the sink still leaves
// every refused one unmarked.
func TestRefusalsPastTheReportCapAreStillOfferedAgain(t *testing.T) {
	db := newScriptDB()
	var bars []marketminute.Bar
	start := kstAt(t, "2026-11-30 10:00:00")
	for i := range minutepg.MaxRefusals + 5 {
		b := bar(t, VenueKRX, "2026-11-30 10:00:00", marketminute.SegmentKRXRegular, "1")
		b.TimeUTC = start.Add(time.Duration(i) * time.Minute)
		bars = append(bars, b)
		db.fail[b.TimeUTC] = refused("23514")
	}
	w, _ := NewPGWriter(db, calendar(t), nil)
	sink := NewPollerSink(w)
	if err := sink.WriteRead(context.Background(), krxTarget, start, bars); err != nil {
		t.Fatal(err)
	}
	if got := sink.Result(); got.Refused != len(bars) || len(got.Refusals) != minutepg.MaxRefusals {
		t.Fatalf("refused %d named %d", got.Refused, len(got.Refusals))
	}
	db.fail, db.inserted = map[time.Time]error{}, nil
	if err := sink.WriteRead(context.Background(), krxTarget, start, bars); err != nil || len(db.inserted) != len(bars) {
		t.Fatalf("offered %d of %d: %v", len(db.inserted), len(bars), err)
	}
}

func TestGuardRefusesOneBarInEveryMode(t *testing.T) {
	bars := threeBars(t)
	bars[1].Low = "0"
	writers := map[string]func() (Writer, func() int){
		"dry": func() (Writer, func() int) { return DryWriter{}, nil },
		"shadow": func() (Writer, func() int) {
			var out bytes.Buffer
			return NewShadowWriter(&out, nil), func() int { return strings.Count(out.String(), "\n") }
		},
		"write": func() (Writer, func() int) {
			db := newScriptDB()
			w, _ := NewPGWriter(db, calendar(t), nil)
			return w, func() int { return len(db.rows) }
		},
	}
	want := []minutepg.Refusal{{Symbol: "005930", Venue: VenueKRX, Minute: bars[1].TimeUTC, Class: minutepg.ClassGuard}}
	for name, build := range writers {
		t.Run(name, func(t *testing.T) {
			writer, kept := build()
			result, err := writer.WriteRead(context.Background(), Read{Bars: bars}, "b")
			if err != nil || result.Refused != 1 || !reflect.DeepEqual(result.Refusals, want) {
				t.Fatalf("result %+v %v", result, err)
			}
			if result.Inserted+result.WouldWrite != 2 || (kept != nil && kept() != 2) {
				t.Fatalf("result %+v", result)
			}
			badSymbol, unknownVenue, mixed := bars[0], bars[0], bars[2]
			badSymbol.Symbol, unknownVenue.Venue, mixed.Symbol = "5930", "NASD", "000660"
			for read, refusedRead := range map[string][]marketminute.Bar{
				"bad symbol": {badSymbol}, "unknown venue": {unknownVenue}, "mixed": {bars[0], mixed},
			} {
				result, err := writer.WriteRead(context.Background(), Read{Bars: refusedRead}, "b")
				if !errors.Is(err, ErrRefused) || !reflect.DeepEqual(result, Result{}) {
					t.Fatalf("%s: result %+v err %v", read, result, err)
				}
			}
		})
	}
}

func TestBackfillReadWithARefusedBarIsAcknowledged(t *testing.T) {
	db := newScriptDB()
	bars := threeBars(t)
	db.fail[bars[0].TimeUTC] = refused("23514")
	w, _ := NewPGWriter(db, calendar(t), nil)
	sink := NewPollerSink(w)
	if err := sink.WriteBackfillRead(context.Background(), krxTarget, bars[2].TimeUTC, bars); err != nil {
		t.Fatal(err)
	}
	if got := sink.Result(); got.Refused != 1 || got.Inserted != 2 || sink.Failures() != 0 {
		t.Fatalf("result %+v failures %d", got, sink.Failures())
	}
}

var (
	assignment  = regexp.MustCompile(`(?:^|,)\s*(\w+) = `)
	tableColumn = regexp.MustCompile(`kr_candles_1m\.(\w+)`)
	// excludedColumn matches a column of the proposed row.
	excludedColumn = regexp.MustCompile(`EXCLUDED\.(\w+)`)
)

// Keep the column lists of the privilege check in step with the SQL.
func TestWriteNeedsFollowTheStatements(t *testing.T) {
	assigned := func(sql string) []string {
		_, set, _ := strings.Cut(sql, "DO UPDATE SET")
		set, _, _ = strings.Cut(set, "\nWHERE ")
		var columns []string
		for _, match := range assignment.FindAllStringSubmatch(set, -1) {
			columns = append(columns, match[1])
		}
		return columns
	}
	if got := assigned(insertSQL); !slices.Equal(got, upsertUpdateColumns) {
		t.Fatalf("insertSQL sets %v, checked %v", got, upsertUpdateColumns)
	}
	for _, column := range assigned(backfillInsertSQL) {
		if !slices.Contains(upsertUpdateColumns, column) {
			t.Fatalf("backfillInsertSQL sets %s, which is not checked", column)
		}
	}
	// INSERT is asked for the columns each statement names, not the table.
	targets := map[string][]string{}
	for _, need := range WriteNeeds() {
		if need.Privilege == "INSERT" {
			targets[need.Table] = need.Columns
		}
	}
	for table, sql := range map[string]string{Table: insertSQL, RevisionTable: revisionSQL} {
		_, target, _ := strings.Cut(sql, "INSERT INTO "+table)
		_, target, _ = strings.Cut(target, "(")
		target, _, _ = strings.Cut(target, ")")
		named := strings.FieldsFunc(target, func(r rune) bool { return r == ',' || r == ' ' || r == '\n' })
		if !slices.Equal(targets[table], named) {
			t.Fatalf("the statement inserts %v into %s, checked %v", named, table, targets[table])
		}
	}
	// PostgreSQL requires SELECT on every column read through EXCLUDED.
	for _, sql := range []string{insertSQL, backfillInsertSQL} {
		for _, match := range excludedColumn.FindAllStringSubmatch(sql, -1) {
			if !slices.Contains(upsertSelectColumns, match[1]) {
				t.Fatalf("the statement reads EXCLUDED.%s, which is not checked", match[1])
			}
		}
		_, where, _ := strings.Cut(sql, "\nWHERE ")
		for _, match := range tableColumn.FindAllStringSubmatch(where, -1) {
			if !slices.Contains(upsertSelectColumns, match[1]) {
				t.Fatalf("the conflict clause reads %s, which is not checked", match[1])
			}
		}
	}
}
