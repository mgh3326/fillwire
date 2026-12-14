package krauction

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/krcandles"
)

type snapshotTable struct {
	Columns map[string]struct {
		Type     string `json:"type"`
		Nullable bool   `json:"nullable"`
	} `json:"columns"`
	Keys []struct {
		Kind    string   `json:"kind"`
		Columns []string `json:"columns"`
	} `json:"keys"`
}

func auctionSnapshot(t *testing.T) snapshotTable {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "..", "contracts", "market-data", "v1", "tables.json"))
	if err != nil {
		t.Fatal(err)
	}
	var tables map[string]snapshotTable
	if err := json.Unmarshal(data, &tables); err != nil {
		t.Fatal(err)
	}
	table, ok := tables["public.kr_auction_observations"]
	if !ok {
		t.Fatal("public.kr_auction_observations missing from the Auto Trader snapshot")
	}
	return table
}

// The writer's columns, types, nullability and conflict target are the
// Auto Trader snapshot's (contracts/market-data/v1/tables.json, hk 7543).
func TestContractMatchesAutoTraderSnapshot(t *testing.T) {
	table := auctionSnapshot(t)
	var snapshotColumns []string
	for name := range table.Columns {
		snapshotColumns = append(snapshotColumns, name)
	}
	ours := slices.Clone(Columns)
	sort.Strings(snapshotColumns)
	sort.Strings(ours)
	if !slices.Equal(ours, snapshotColumns) {
		t.Fatalf("columns %v, snapshot %v", ours, snapshotColumns)
	}
	for name, column := range table.Columns {
		if want := slices.Contains(OptionalColumns, name); column.Nullable != want {
			t.Errorf("%s nullable %v in the snapshot, writer treats it as %v", name, column.Nullable, want)
		}
	}
	var primary []string
	for _, key := range table.Keys {
		if key.Kind == "primary_key" {
			primary = key.Columns
		}
	}
	if !slices.Equal(primary, KeyColumns) {
		t.Fatalf("primary key %v, writer conflict key %v", primary, KeyColumns)
	}

	// InsertSQL names every column once, in Columns order, casts each
	// parameter to the snapshot's type, and conflicts on the primary key.
	match := regexp.MustCompile(`(?s)INSERT INTO public\.kr_auction_observations\s*\(([^)]*)\)\s*VALUES\s*\((.*)\)\s*ON CONFLICT \(([^)]*)\) DO NOTHING$`).FindStringSubmatch(InsertSQL)
	if match == nil {
		t.Fatal("InsertSQL is not an INSERT ... ON CONFLICT (...) DO NOTHING")
	}
	split := func(list string) []string {
		var out []string
		for _, part := range strings.Split(list, ",") {
			out = append(out, strings.TrimSpace(part))
		}
		return out
	}
	if names := split(match[1]); !slices.Equal(names, Columns) {
		t.Fatalf("insert columns %v", names)
	}
	if conflict := split(match[3]); !slices.Equal(conflict, KeyColumns) {
		t.Fatalf("conflict target %v", conflict)
	}
	pgType := map[string]string{
		"text": "text", "date": "date", "timestamptz": "timestamp with time zone",
		"numeric": "numeric", "jsonb": "jsonb",
	}
	for i, param := range split(match[2]) {
		cast := strings.SplitN(param, "::", 2)
		if len(cast) != 2 || cast[0] != "$"+strconv.Itoa(i+1) {
			t.Fatalf("parameter %q", param)
		}
		if got, want := pgType[cast[1]], table.Columns[Columns[i]].Type; got != want {
			t.Errorf("%s cast to %s (%s), snapshot type %s", Columns[i], cast[1], got, want)
		}
	}
	row, err := BuildRow(records(t, "h0stanc0_one.txt")[0], kstAt(8, 59, 58, 0), testCalendar(t), testBatch)
	if err != nil {
		t.Fatal(err)
	}
	args, err := InsertArgs(row)
	if err != nil || len(args) != len(Columns) {
		t.Fatalf("%d args for %d columns: %v", len(args), len(Columns), err)
	}
}

// fakeDB is a table keyed by the primary key that keeps the first row.
type fakeDB struct {
	rows      map[string][]any
	sql       []string
	commits   int
	rollbacks int
	failOn    int // fail the n-th Exec (1-based); 0 never
	execs     int
}

func (db *fakeDB) Begin(context.Context) (krcandles.Tx, error) { return &fakeTx{db: db}, nil }

type fakeTx struct {
	db      *fakeDB
	pending map[string][]any
}

func (tx *fakeTx) Exec(_ context.Context, sql string, args ...any) (int64, error) {
	tx.db.execs++
	tx.db.sql = append(tx.db.sql, sql)
	if tx.db.execs == tx.db.failOn {
		return 0, errors.New("boom")
	}
	key := strings.Join([]string{args[0].(string), args[1].(string), args[2].(string), args[3].(string), args[5].(string), args[6].(string)}, "|")
	if tx.pending == nil {
		tx.pending = map[string][]any{}
	}
	if _, ok := tx.db.rows[key]; ok {
		return 0, nil
	}
	if _, ok := tx.pending[key]; ok {
		return 0, nil
	}
	tx.pending[key] = args
	return 1, nil
}

func (tx *fakeTx) Commit(context.Context) error {
	for k, v := range tx.pending {
		tx.db.rows[k] = v
	}
	tx.db.commits++
	return nil
}

func (tx *fakeTx) Rollback(context.Context) error { tx.db.rollbacks++; return nil }

func observations(t *testing.T, received time.Time, batch string) []Observation {
	t.Helper()
	var out []Observation
	for _, name := range []string{"h0stanc0_two.txt", "h0stanc0_unmatched.txt", "h0nxanc0_one.txt"} {
		for _, rec := range records(t, name) {
			row, err := BuildRow(rec, received, testCalendar(t), batch)
			if err != nil {
				t.Fatal(err)
			}
			out = append(out, Observation{Row: row, Record: rec.Raw})
		}
	}
	return out
}

// Write mode only inserts: a replayed record adds nothing and the first
// commit's receipt, batch and values stay.
func TestPGWriterIsInsertOnly(t *testing.T) {
	db := &fakeDB{rows: map[string][]any{}}
	writer, err := NewPGWriter(db)
	if err != nil {
		t.Fatal(err)
	}
	first := observations(t, kstAt(8, 59, 58, 0), testBatch)
	result, err := writer.Write(context.Background(), first)
	if err != nil || result.Inserted != len(first) || result.AlreadyPresent != 0 {
		t.Fatalf("first write %+v err %v", result, err)
	}
	stored := map[string][]any{}
	for k, v := range db.rows {
		stored[k] = v
	}
	replay := observations(t, kstAt(8, 59, 59, 0), "fillwire-auction-kr-20261129T2330Z-ffffffff")
	result, err = writer.Write(context.Background(), replay)
	if err != nil || result.Inserted != 0 || result.AlreadyPresent != len(replay) {
		t.Fatalf("replay %+v err %v", result, err)
	}
	for k, v := range stored {
		if !slices.Equal(db.rows[k], v) {
			t.Fatalf("row %s changed on replay", k)
		}
	}
	for _, sql := range db.sql {
		if sql != InsertSQL {
			t.Fatalf("ran a statement other than InsertSQL: %s", sql)
		}
	}
	for _, word := range []string{"UPDATE", "DELETE", "TRUNCATE", "DO UPDATE"} {
		if strings.Contains(strings.ToUpper(InsertSQL), word) {
			t.Fatalf("InsertSQL contains %s", word)
		}
	}

	// A failed insert rolls the whole batch back.
	db = &fakeDB{rows: map[string][]any{}, failOn: 2}
	writer, _ = NewPGWriter(db)
	if _, err := writer.Write(context.Background(), first); err == nil || db.commits != 0 || db.rollbacks != 1 || len(db.rows) != 0 {
		t.Fatalf("failed batch: err %v commits %d rollbacks %d rows %d", err, db.commits, db.rollbacks, len(db.rows))
	}

	// A row that breaks a table CHECK never reaches the database.
	bad := observations(t, kstAt(8, 59, 58, 0), testBatch)
	delete(bad[0].FieldReasons, "expected_qty")
	db = &fakeDB{rows: map[string][]any{}}
	writer, _ = NewPGWriter(db)
	if _, err := writer.Write(context.Background(), bad); !errors.Is(err, ErrRecord) || db.execs != 0 {
		t.Fatalf("invalid batch: err %v execs %d", err, db.execs)
	}
}

// No source file in the package names a mutating statement.
func TestNoMutatingSQLInPackage(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	mutation := regexp.MustCompile(`(?i)\b(UPDATE\s+(?:research|public)\.kr_auction_observations|DELETE\s+FROM|TRUNCATE\s|DO\s+UPDATE)`)
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		data, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		if loc := mutation.FindIndex(data); loc != nil {
			t.Fatalf("%s: %q", name, data[loc[0]:loc[1]])
		}
	}
}

// Shadow mode appends exactly the rows write mode would insert: every column
// under its name, NULLs as null with their reasons, plus the raw record.
func TestShadowWriterLines(t *testing.T) {
	var out bytes.Buffer
	shadow := NewShadowWriter(&out)
	batch := observations(t, kstAt(8, 59, 58, 0), testBatch)
	result, err := shadow.Write(context.Background(), batch)
	if err != nil || result.WouldWrite != len(batch) {
		t.Fatalf("result %+v err %v", result, err)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != len(batch) {
		t.Fatalf("%d lines for %d rows", len(lines), len(batch))
	}
	for i, line := range lines {
		var fields map[string]json.RawMessage
		if err := json.Unmarshal([]byte(line), &fields); err != nil {
			t.Fatal(err)
		}
		for _, column := range Columns {
			if _, ok := fields[column]; !ok {
				t.Fatalf("line %d lacks %s", i, column)
			}
		}
		if len(fields) != len(Columns)+1 || string(fields["record"]) != mustJSON(t, batch[i].Record) {
			t.Fatalf("line %d keys %d record %s", i, len(fields), fields["record"])
		}
		var row Row
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			t.Fatal(err)
		}
		if err := ValidateRow(row); err != nil {
			t.Fatalf("line %d does not round-trip into a valid row: %v", i, err)
		}
		args, _ := InsertArgs(row)
		want, _ := InsertArgs(batch[i].Row)
		if mustJSON(t, args) != mustJSON(t, want) {
			t.Fatalf("line %d inserts %v, write mode would insert %v", i, args, want)
		}
	}
	unmatched := lines[2]
	for _, fragment := range []string{`"expected_price":null`, `"provider_time_utc":null`, `"expected_qty":null`,
		`"field_reasons":{"best_ask_price":"zero_unverified"`, `"first_received_at":"2026-11-29T23:59:58Z"`} {
		if !strings.Contains(unmatched, fragment) {
			t.Fatalf("unmatched line lacks %s: %s", fragment, unmatched)
		}
	}
	if strings.Contains(lines[0], `"expected_price":71500`) || !strings.Contains(lines[0], `"expected_price":"71500"`) {
		t.Fatalf("decimals must stay exact text: %s", lines[0])
	}
}

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// Review r4736933911: a row with every optional column populated has no
// reasons; its field_reasons must still be a JSON object, never null.
func TestFullyPopulatedRowReasonsAreAnObject(t *testing.T) {
	row, err := BuildRow(records(t, "h0stanc0_one.txt")[0], kstAt(8, 59, 58, 0), testCalendar(t), testBatch)
	if err != nil {
		t.Fatal(err)
	}
	qty := "152340"
	row.ExpectedQty = &qty
	delete(row.FieldReasons, "expected_qty")
	args, err := InsertArgs(row)
	if err != nil || ValidateRow(row) != nil || args[len(args)-1] != "{}" {
		t.Fatalf("populated row: args %v err %v valid %v", args[len(args)-1], err, ValidateRow(row))
	}
	row.FieldReasons = nil
	batch := []Observation{{Row: row}}
	var out bytes.Buffer
	for name, writer := range map[string]Writer{"dry": DryWriter{}, "shadow": NewShadowWriter(&out), "write": mustPG(t)} {
		if _, err := writer.Write(context.Background(), batch); !errors.Is(err, ErrRecord) {
			t.Errorf("%s accepted a nil field_reasons: %v", name, err)
		}
	}
	if out.Len() != 0 {
		t.Fatalf("shadow wrote %q", out.String())
	}
}

func mustPG(t *testing.T) *PGWriter {
	t.Helper()
	w, err := NewPGWriter(&fakeDB{rows: map[string][]any{}})
	if err != nil {
		t.Fatal(err)
	}
	return w
}

// flakyFile writes part of the first write and fails it (a full disk), then
// accepts every later write.
type flakyFile struct {
	bytes.Buffer
	failed bool
}

func (f *flakyFile) Write(p []byte) (int, error) {
	if !f.failed {
		f.failed = true
		n, _ := f.Buffer.Write(p[:10])
		return n, errors.New("no space left on device")
	}
	return f.Buffer.Write(p)
}

// Review r4736933901: a failed shadow write costs that batch only. Later
// batches are written, each on whole lines, and the compare tool skips the
// torn line instead of failing; a restart after a torn line also starts on
// a new line.
func TestShadowWriterRecoversFromAFailedWrite(t *testing.T) {
	file := &flakyFile{}
	shadow := NewShadowWriter(file)
	first := observations(t, kstAt(8, 59, 58, 0), testBatch)
	if _, err := shadow.Write(context.Background(), first[:2]); err == nil {
		t.Fatal("the failed write was reported as written")
	}
	result, err := shadow.Write(context.Background(), first[2:])
	if err != nil || result.WouldWrite != len(first)-2 {
		t.Fatalf("write after the failure: %+v %v", result, err)
	}
	path := filepath.Join(t.TempDir(), "auction.jsonl")
	if err := os.WriteFile(path, file.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	// A process that stopped mid-line, then a restart that appends.
	appendFile, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := appendFile.WriteString(`{"symbol":"0059`); err != nil {
		t.Fatal(err)
	}
	torn, err := EndsTorn(path)
	if err != nil || !torn {
		t.Fatalf("EndsTorn %v %v", torn, err)
	}
	restarted := NewShadowWriter(appendFile)
	restarted.StartOnNewLine()
	if _, err := restarted.Write(context.Background(), first[:1]); err != nil {
		t.Fatal(err)
	}
	appendFile.Close()
	if torn, _ := EndsTorn(path); torn {
		t.Fatal("the file still ends torn")
	}
	var out, errOut bytes.Buffer
	if code := RunCompare([]string{"-from", "2026-11-30", "-shadow", path}, &out, &errOut); code != ExitReported {
		t.Fatalf("exit %d: %s", code, errOut.String())
	}
	var report CompareReport
	if err := json.Unmarshal(out.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	// Whole lines: the two after the failure and the one after the restart.
	if got := report.Sources["shadow"]; got.Rows != 3 || got.MalformedLines != 2 {
		t.Fatalf("shadow source %+v", got)
	}
}
