package minutebackfill

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/mgh3326/fillwire/internal/marketminute"
)

type fakeDB struct {
	postgres
	tx *fakeTx
}

func (d fakeDB) Begin(context.Context) (pgx.Tx, error) { return d.tx, nil }

type execution struct {
	query string
	args  []any
}
type fakeTx struct {
	pgx.Tx
	executions                                []execution
	done, committed, rolledBack, failManifest bool
}

type doneRow bool

func (r doneRow) Scan(dest ...any) error {
	*dest[0].(*bool) = bool(r)
	return nil
}

func (tx *fakeTx) QueryRow(_ context.Context, query string, _ ...any) pgx.Row {
	if query != doneSQL {
		panic("unexpected status query")
	}
	return doneRow(tx.done)
}
func (tx *fakeTx) Exec(_ context.Context, query string, args ...any) (pgconn.CommandTag, error) {
	tx.executions = append(tx.executions, execution{query, args})
	if tx.failManifest && strings.Contains(query, "INSERT INTO backfill_manifest") {
		return pgconn.CommandTag{}, errors.New("hidden DB error")
	}
	return pgconn.NewCommandTag("INSERT 0 1"), nil
}
func (tx *fakeTx) Commit(context.Context) error   { tx.committed = true; return nil }
func (tx *fakeTx) Rollback(context.Context) error { tx.rolledBack = !tx.committed; return nil }

func TestPostgresManifestAndAtomicWrites(t *testing.T) {
	job := Job{Scope{"kr", "NXT"}, "005930", "2026-11-30"}
	bar := fixtureBar(job, "KIS")
	bar.Venue = "NXT"
	m := Manifest{Job: job, Source: "KIS", TR: "FHKST03010230", Adjustment: "AS_RETURNED_UNSPECIFIED",
		Batch: "fixture-backfill", Status: "ok", Calls: 2, FetchedAt: time.Unix(1800000000, 0),
		History: History{Pages: 2, Raw: 3, OtherDate: 1, Oldest: "2026-11-27", End: "previous_date"}}
	m.Bars = append(m.Bars, bar)
	for _, tc := range []struct {
		status                  string
		executed                int
		done, reject, committed bool
	}{
		{"ok", 3, false, false, true}, {"empty", 2, false, false, true},
		{"error", 2, false, false, true}, {"ok", 1, true, false, false}, {"ok", 3, false, true, false},
	} {
		t.Run(tc.status, func(t *testing.T) {
			m.Status = tc.status
			m.Bars = nil
			if tc.status == "ok" {
				m.Bars = append(m.Bars, bar)
			}
			tx := &fakeTx{done: tc.done, failManifest: tc.reject}
			store := &Postgres{fakeDB{tx: tx}}
			err := store.Save(t.Context(), m)
			if (err != nil) != tc.reject || tx.committed != tc.committed || len(tx.executions) != tc.executed ||
				tx.rolledBack == tc.committed {
				t.Fatalf("write status=%s error=%v committed=%v rollback=%v statements=%d", m.Status, err, tx.committed, tx.rolledBack, len(tx.executions))
			}
			if tc.done {
				return
			}
			last := tx.executions[len(tx.executions)-1]
			row := toMap(manifestInsert.columns, last.args)
			inserted := int64(0)
			if tc.status == "ok" {
				inserted = 1
				sql := tx.executions[1]
				values := toMap(krInsert.columns, sql.args)
				if !strings.Contains(sql.query, "ON CONFLICT (venue, symbol, time_utc, source) DO NOTHING") ||
					values["venue"] != "NXT" || values["value"] != nil || values["value_reason"] != "cumulative_chain_unproven" {
					t.Fatalf("bad KR values: %s %v", sql.query, values)
				}
				if row["sha256"] != "f149cc4ad1018b38ee881ee7735f1c3ab9fd54ca1030a3fafbb72f28610687b6" {
					t.Fatalf("unexpected canonical digest: %v", row["sha256"])
				}
			}
			if row["status"] != tc.status || row["rows_inserted"] != inserted || row["calls"] != 2 ||
				row["end_reason"] != "previous_date" || (tc.status == "error") != (row["sha256"] == nil) {
				t.Fatalf("manifest: %v", row)
			}
			var params map[string]string
			if err := json.Unmarshal(row["params"].([]byte), &params); err != nil || params["market"] != "kr" {
				t.Fatalf("manifest params: %v, %v", params, err)
			}
		})
	}
}

func TestPostgresPersistsPiSkipEvenWhenResearchDayIsAlreadyDone(t *testing.T) {
	job := Job{Scope{"kr", "KRX"}, "005930", "2026-11-30"}
	tx := &fakeTx{done: true}
	manifest := Manifest{Job: job, Source: "PI", TR: "READ_ONLY", Adjustment: "UNKNOWN", Batch: "fixture-backfill",
		Status: "skipped", Reason: "present_in_pi", FetchedAt: time.Unix(1800000000, 0)}
	if err := (&Postgres{fakeDB{tx: tx}}).Save(t.Context(), manifest); err != nil || !tx.committed || len(tx.executions) != 2 {
		t.Fatalf("save pi skip despite completed research day: %v, committed=%t statements=%d", err, tx.committed, len(tx.executions))
	}
	row := toMap(manifestInsert.columns, tx.executions[1].args)
	if row["status"] != "skipped" || row["reason"] != "present_in_pi" || row["rows_inserted"] != int64(0) {
		t.Fatalf("pi skip manifest row: %v", row)
	}
}

type recordRows struct {
	pgx.Rows
	records [][4]any
	next    int
}

func (r *recordRows) Next() bool { r.next++; return r.next <= len(r.records) }
func (r *recordRows) Err() error { return nil }
func (r *recordRows) Close()     {}
func (r *recordRows) Scan(dest ...any) error {
	record := r.records[r.next-1]
	*dest[0].(*string), *dest[1].(*string), *dest[2].(*string), *dest[3].(*bool) =
		record[0].(string), record[1].(string), record[2].(string), record[3].(bool)
	return nil
}

type recordDB struct {
	postgres
	records [][4]any
	query   *string
}

type timeRows struct {
	pgx.Rows
	times []time.Time
	index int
}

func (r *timeRows) Next() bool {
	if r.index == len(r.times) {
		return false
	}
	r.index++
	return true
}
func (r *timeRows) Err() error { return nil }
func (r *timeRows) Close()     {}
func (r *timeRows) Scan(dest ...any) error {
	*dest[0].(*time.Time) = r.times[r.index-1]
	return nil
}

type piRecordDB struct {
	piQueryer
	query string
	args  []any
	rows  []time.Time
}

func (d *piRecordDB) Query(_ context.Context, query string, args ...any) (pgx.Rows, error) {
	d.query, d.args = query, args
	return &timeRows{times: d.rows}, nil
}

func TestPiPostgresReadsMarketSpecificCoverage(t *testing.T) {
	for _, tc := range []struct {
		job       Job
		fragments []string
		args      int
	}{
		{Job{Scope{"kr", "NXT"}, "005930", "2026-11-30"}, []string{"public.kr_candles_1m", "venue=$4"}, 4},
		{Job{Scope{"us", "COMBINED"}, "AAPL", "2026-11-30"}, []string{"public.us_candles_1m", "symbol=$1"}, 3},
		{Job{Scope{"crypto", "UPBIT"}, "KRW-BTC", "2026-11-30"}, []string{"public.crypto_candles_1m", "public.crypto_instruments", "venue_symbol=$1"}, 3},
	} {
		t.Run(tc.job.Market, func(t *testing.T) {
			want := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
			db := &piRecordDB{rows: []time.Time{want}}
			got, err := (&PiPostgres{db: db}).Times(t.Context(), tc.job)
			if err != nil || len(got) != 1 || !got[0].Equal(want) || len(db.args) != tc.args {
				t.Fatalf("pi times: %v / %v, query=%s args=%v", got, err, db.query, db.args)
			}
			for _, fragment := range tc.fragments {
				if !strings.Contains(db.query, fragment) {
					t.Errorf("query lacks %q: %s", fragment, db.query)
				}
			}
			if strings.Contains(strings.ToUpper(db.query), "INSERT ") || strings.Contains(strings.ToUpper(db.query), "UPDATE ") || strings.Contains(strings.ToUpper(db.query), "DELETE ") {
				t.Fatalf("pi query can write: %s", db.query)
			}
		})
	}
}

func (d recordDB) Query(_ context.Context, query string, _ ...any) (pgx.Rows, error) {
	*d.query = query
	return &recordRows{records: d.records}, nil
}

func TestPostgresCrossCheckRecords(t *testing.T) {
	var query string
	store := &Postgres{recordDB{query: &query, records: [][4]any{
		{"KIWOOM", "kr", "KRX", false}, {"NH", "kr", "KRX", true}, {"KIWOOM", "kr", "KRX", true}, {"NH", "kr", "KRX", false},
	}}}
	checked, err := store.CrossChecks(t.Context())
	krx := Scope{"kr", "KRX"}
	if err != nil || len(checked) != 2 || !checked[SourceVenue{"KIWOOM", krx}] || checked[SourceVenue{"NH", krx}] ||
		!strings.Contains(query, "ORDER BY id") {
		t.Fatalf("latest record decides: %v, %v", checked, err)
	}

	// A pass is recorded even for a completed job, and stores no bars.
	job := Job{krx, "005930", "2026-11-30"}
	tx := &fakeTx{done: true}
	m := Manifest{Job: job, Source: "KIWOOM", Status: "error", Reason: "cross_check_passed", CrossCheckedWith: "KIS",
		History: History{Bars: []marketminute.Bar{fixtureBar(job, "KIWOOM")}}}
	if err := (&Postgres{fakeDB{tx: tx}}).Save(t.Context(), m); err != nil || !tx.committed || len(tx.executions) != 2 ||
		!strings.Contains(tx.executions[1].query, "INSERT INTO backfill_manifest") {
		t.Fatalf("pass record: %v, %d statements", err, len(tx.executions))
	}
	row := toMap(manifestInsert.columns, tx.executions[1].args)
	var params map[string]string
	if err := json.Unmarshal(row["params"].([]byte), &params); err != nil || params["cross_checked_with"] != "KIS" ||
		params["compared_with"] != "" || row["status"] != "error" || row["rows_inserted"] != int64(0) {
		t.Fatalf("pass record row: %v, %v", row, err)
	}
}

func toMap(columns []string, args []any) map[string]any {
	out := make(map[string]any)
	for i, col := range columns {
		out[col] = args[i]
	}
	return out
}

func TestResearchSchemaCompatibility(t *testing.T) {
	// AT #3109 schema snapshot with this PR's additive skipped-status migration applied.
	schema, err := os.ReadFile("testdata/schema.sql")
	if err != nil {
		t.Fatal(err)
	}
	statusConstraint := "CHECK (status IN ('ok', 'empty', 'error', 'skipped'))"
	if !strings.Contains(string(schema), statusConstraint) {
		t.Fatalf("research fixture does not admit skipped manifests: missing %q", statusConstraint)
	}
	migration, err := os.ReadFile("migrations/20261215000100_backfill_manifest_skipped_status.sql")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(migration), "-- +goose Up") || !strings.Contains(string(migration), statusConstraint) ||
		!strings.Contains(string(migration), "-- +goose Down") {
		t.Fatal("goose migration does not widen and reverse the manifest status constraint")
	}
	job := Job{Scope{"kr", "KRX"}, "005930", "2026-11-30"}
	m := Manifest{Job: job, Source: "KIS", TR: "fixture", Adjustment: "as_returned", Batch: "fixture-backfill",
		Status: "ok", FetchedAt: time.Now(), History: History{End: "empty_page"}}
	m.Bars = append(m.Bars, fixtureBar(job, m.Source))
	kr, err := barValues(m, m.Bars[0])
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := manifestValues(m, 1)
	if err != nil {
		t.Fatal(err)
	}
	m.Job = Job{Scope{"us", "COMBINED"}, "AAPL", "2026-11-30"}
	m.Source = "TOSS"
	us, err := barValues(m, fixtureBar(m.Job, m.Source))
	if err != nil {
		t.Fatal(err)
	}
	types := map[string]uint32{"text": pgtype.TextOID, "date": pgtype.DateOID, "timestamptz": pgtype.TimestamptzOID,
		"double precision": pgtype.Float8OID, "boolean": pgtype.BoolOID, "integer": pgtype.Int4OID,
		"bigint": pgtype.Int8OID, "jsonb": pgtype.JSONBOID}
	codec := pgtype.NewMap()
	for _, tc := range []struct {
		spec insert
		args []any
	}{{krInsert, kr}, {usInsert, us}, {manifestInsert, manifest}} {
		spec := tc.spec
		t.Run(spec.table, func(t *testing.T) {
			pattern := regexp.MustCompile(`(?s)CREATE TABLE IF NOT EXISTS ` + spec.table + ` \(\n(.*?)\n\);`)
			match := pattern.FindSubmatch(schema)
			if len(match) != 2 || len(tc.args) != len(spec.columns) {
				t.Fatalf("missing schema table or argument count mismatch: columns=%d args=%d", len(spec.columns), len(tc.args))
			}
			if spec.conflict != "" {
				unique := strings.TrimSuffix(strings.TrimSpace(spec.conflict), " DO NOTHING")
				if !strings.Contains(string(match[1]), "UNIQUE "+unique) {
					t.Fatalf("conflict target is missing from fixture: %s", spec.conflict)
				}
			}
			declarations := make(map[string]string)
			for line := range strings.SplitSeq(string(match[1]), "\n") {
				fields := strings.Fields(line)
				if len(fields) < 2 || fields[0] == "UNIQUE" {
					continue
				}
				col := fields[0]
				declarations[col] = strings.TrimSpace(line)
				if strings.Contains(line, "NOT NULL") && !strings.Contains(line, "DEFAULT") && !slices.Contains(spec.columns, col) {
					t.Fatalf("required column %s missing from insert", col)
				}
			}
			for i, col := range spec.columns {
				line := declarations[col]
				if line == "" {
					t.Fatalf("insert references unknown column %s", col)
				}
				typ := strings.Fields(line)[1]
				if typ == "double" {
					typ = "double precision"
				}
				oid := types[strings.TrimSuffix(typ, ",")]
				if oid == 0 {
					t.Fatalf("unknown test codec for %s", typ)
				}
				if _, err := codec.Encode(oid, pgtype.BinaryFormatCode, tc.args[i], nil); err != nil {
					t.Fatalf("%s argument cannot encode for schema type %s: %v", col, typ, err)
				}
			}
		})
	}
}

func TestResearchDSNRefusesOtherDestinations(t *testing.T) {
	for _, dsn := range []string{
		"postgres://user:fixture-secret@127.0.0.1:5432/research",
		"postgres://user:fixture-secret@example.invalid:35432/research",
		"postgres://user:fixture-secret@127.0.0.1:35432/postgres",
		"postgres://user:fixture-secret@127.0.0.1,example.invalid:35432/research",
	} {
		if _, _, err := OpenPostgres(t.Context(), dsn); err == nil || strings.Contains(err.Error(), "fixture-secret") {
			t.Fatalf("missing or unsafe refusal: %v", err)
		}
	}
}
