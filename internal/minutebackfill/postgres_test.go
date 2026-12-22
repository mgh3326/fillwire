package minutebackfill

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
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
	conflictAt                                time.Time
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

type insertedTimes struct {
	pgx.Rows
	times []time.Time
	at    time.Time
}

func (r *insertedTimes) Next() bool {
	if len(r.times) == 0 {
		return false
	}
	r.at, r.times = r.times[0], r.times[1:]
	return true
}

func (r *insertedTimes) Scan(dest ...any) error {
	*dest[0].(*time.Time) = r.at
	return nil
}
func (*insertedTimes) Close()     {}
func (*insertedTimes) Err() error { return nil }

func (tx *fakeTx) Query(_ context.Context, query string, args ...any) (pgx.Rows, error) {
	tx.executions = append(tx.executions, execution{query, args})
	if !strings.HasSuffix(query, " RETURNING time_utc") {
		panic("unexpected insert query")
	}
	rows := &insertedTimes{}
	for i := 2; i < len(args); i += len(krInsert.columns) {
		at := args[i].(time.Time)
		if !at.Equal(tx.conflictAt) {
			rows.times = append(rows.times, at)
		}
	}
	return rows, nil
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
	records [][5]any
	next    int
}

func (r *recordRows) Next() bool { r.next++; return r.next <= len(r.records) }
func (r *recordRows) Err() error { return nil }
func (r *recordRows) Close()     {}
func (r *recordRows) Scan(dest ...any) error {
	record := r.records[r.next-1]
	*dest[0].(*string), *dest[1].(*string), *dest[2].(*string), *dest[3].(*bool) =
		record[0].(string), record[1].(string), record[2].(string), record[3].(bool)
	*dest[4].(*string) = record[4].(string)
	return nil
}

type recordDB struct {
	postgres
	records [][5]any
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

type timeRangeRows struct {
	pgx.Rows
	ranges [][2]time.Time
	index  int
}

func (r *timeRangeRows) Next() bool {
	if r.index == len(r.ranges) {
		return false
	}
	r.index++
	return true
}
func (r *timeRangeRows) Err() error { return nil }
func (r *timeRangeRows) Close()     {}
func (r *timeRangeRows) Scan(dest ...any) error {
	*dest[0].(*time.Time), *dest[1].(*time.Time) = r.ranges[r.index-1][0], r.ranges[r.index-1][1]
	return nil
}

type piRecordDB struct {
	piQueryer
	query string
	args  []any
	rows  []time.Time
	calls []string
}

func (d *piRecordDB) Query(_ context.Context, query string, args ...any) (pgx.Rows, error) {
	d.calls = append(d.calls, query)
	if !strings.Contains(query, "upbit_minute_collection_coverage") {
		d.query, d.args = query, args
	}
	if strings.Contains(query, "upbit_minute_collection_coverage") {
		return &timeRangeRows{}, nil
	}
	return &timeRows{times: d.rows}, nil
}

func TestPiPostgresReadsMarketSpecificCoverage(t *testing.T) {
	for _, tc := range []struct {
		job       Job
		fragments []string
		forbidden []string
		args      int
	}{
		{Job{Scope{"kr", "NXT"}, "005930", "2026-11-30"}, []string{"public.kr_candles_1m", "venue=$4"}, nil, 4},
		{Job{Scope{"us", "COMBINED"}, "AAPL", "2026-11-30"}, []string{"public.us_candles_1m", "symbol=$1", "exchange='TOSS_INTEGRATED'"}, []string{"is_closed"}, 3},
		{Job{Scope{"crypto", "UPBIT"}, "KRW-BTC", "2026-11-30"}, []string{"public.crypto_candles_1m", "public.crypto_instruments", "venue_symbol=$1", "is_closed IS TRUE"}, nil, 3},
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
			for _, fragment := range tc.forbidden {
				if strings.Contains(db.query, fragment) {
					t.Errorf("query uses unavailable column %q: %s", fragment, db.query)
				}
			}
			for _, query := range db.calls {
				if strings.Contains(strings.ToUpper(query), "INSERT ") || strings.Contains(strings.ToUpper(query), "UPDATE ") || strings.Contains(strings.ToUpper(query), "DELETE ") {
					t.Fatalf("pi query can write: %s", query)
				}
			}
		})
	}
}

func TestParsePiDSNRequiresTLSForEveryRemoteFallback(t *testing.T) {
	for _, dsn := range []string{
		"postgres://reader:fixture-secret@pi.example/research?sslmode=disable",
		"postgres://reader:fixture-secret@pi.example/research?sslmode=prefer",
		"postgres://reader:fixture-secret@pi.example/research?sslmode=require",
		"postgres://reader:fixture-secret@pi.example/research?sslmode=verify-ca",
	} {
		if _, err := parsePiDSN(dsn); err == nil || strings.Contains(err.Error(), "fixture-secret") {
			t.Fatalf("accepted unsafe or leaked PI_READ_DSN: %v", err)
		}
	}
	for _, dsn := range []string{
		"postgres://reader:fixture-secret@pi.example/research?sslmode=verify-full",
		"postgres://reader:fixture-secret@127.0.0.1/research?sslmode=disable",
	} {
		config, err := parsePiDSN(dsn)
		if err != nil || config.ConnConfig.RuntimeParams["default_transaction_read_only"] != "on" {
			t.Fatalf("refused safe read DSN or missed read-only setting: %v", err)
		}
	}
}

type piFixtureCandle struct {
	time   time.Time
	symbol string
	venue  string
	closed bool
}

type piFixtureDB struct {
	piQueryer
	candles []piFixtureCandle
	ranges  [][2]time.Time
}

func (d piFixtureDB) Query(_ context.Context, query string, args ...any) (pgx.Rows, error) {
	if strings.Contains(query, "upbit_minute_collection_coverage") {
		return &timeRangeRows{ranges: d.ranges}, nil
	}
	start, end := args[1].(time.Time), args[2].(time.Time)
	symbol := args[0].(string)
	var times []time.Time
	for _, candle := range d.candles {
		if candle.symbol != symbol || candle.time.Before(start) || !candle.time.Before(end) {
			continue
		}
		if strings.Contains(query, "exchange='TOSS_INTEGRATED'") && candle.venue != "TOSS_INTEGRATED" {
			continue
		}
		if strings.Contains(query, "is_closed IS TRUE") && !candle.closed {
			continue
		}
		times = append(times, candle.time)
	}
	return &timeRows{times: times}, nil
}

func TestPiCryptoCoverageCompletesCertifiedQuietMinutes(t *testing.T) {
	job := Job{Scope{"crypto", "UPBIT"}, "KRW-BTC", "2026-11-30"}
	want, err := expectedSessionMinutes(testCalendar(t), job)
	if err != nil || len(want) != 24*60 {
		t.Fatalf("expected crypto UTC day: %d minutes, %v", len(want), err)
	}
	coverageEnd := want[len(want)-1].Add(time.Minute)
	db := piFixtureDB{
		candles: []piFixtureCandle{{time: want[0], symbol: job.Symbol, venue: "upbit", closed: true}},
		ranges:  [][2]time.Time{{want[0], coverageEnd}},
	}
	pi := &PiPostgres{db: db}
	complete, err := completeInPi(t.Context(), testCalendar(t), pi, job)
	if err != nil || !complete {
		t.Fatalf("certified quiet minutes did not complete crypto day: complete=%t err=%v", complete, err)
	}
	db.ranges[0][1] = coverageEnd.Add(-time.Minute)
	pi.db = db
	complete, err = completeInPi(t.Context(), testCalendar(t), pi, job)
	if err != nil || complete {
		t.Fatalf("uncovered final minute completed crypto day: complete=%t err=%v", complete, err)
	}
}

func TestPiDoesNotMergeOtherUSVenuesIntoCombinedCoverage(t *testing.T) {
	job := Job{Scope{"us", "COMBINED"}, "AAPL", "2026-11-30"}
	want, err := expectedSessionMinutes(testCalendar(t), job)
	if err != nil || len(want) != 960 {
		t.Fatalf("expected US session: %d minutes, %v", len(want), err)
	}
	missing := want[len(want)-1]
	candles := make([]piFixtureCandle, 0, len(want)+2)
	for _, at := range want[:len(want)-1] {
		candles = append(candles, piFixtureCandle{time: at, symbol: job.Symbol, venue: "TOSS_INTEGRATED", closed: true})
	}
	// Listing-exchange and day-market rows at the last timestamp must not
	// complete the integrated Toss series.
	candles = append(candles,
		piFixtureCandle{time: missing, symbol: job.Symbol, venue: "NASD", closed: true},
		piFixtureCandle{time: missing, symbol: job.Symbol, venue: "KIS_DAY", closed: true})
	pi := &PiPostgres{db: piFixtureDB{candles: candles}}
	complete, err := completeInPi(t.Context(), testCalendar(t), pi, job)
	if err != nil || complete {
		t.Fatalf("other venue completed COMBINED day: complete=%t err=%v", complete, err)
	}
}

func TestPiDoesNotCountFormingLastMinuteAsComplete(t *testing.T) {
	for _, job := range []Job{{Scope{"crypto", "UPBIT"}, "KRW-BTC", "2026-11-30"}} {
		t.Run(job.Market, func(t *testing.T) {
			want, err := expectedSessionMinutes(testCalendar(t), job)
			if err != nil || len(want) == 0 {
				t.Fatalf("expected session minutes: %d, %v", len(want), err)
			}
			venue := "TOSS_INTEGRATED"
			if job.Market == "crypto" {
				venue = "upbit"
			}
			candles := make([]piFixtureCandle, 0, len(want))
			for _, at := range want {
				candles = append(candles, piFixtureCandle{time: at, symbol: job.Symbol, venue: venue, closed: true})
			}
			candles[len(candles)-1].closed = false
			pi := &PiPostgres{db: piFixtureDB{candles: candles}}
			complete, err := completeInPi(t.Context(), testCalendar(t), pi, job)
			if err != nil || complete {
				t.Fatalf("forming last minute completed %s day: complete=%t err=%v", job.Market, complete, err)
			}
		})
	}
}

func (d recordDB) Query(_ context.Context, query string, _ ...any) (pgx.Rows, error) {
	*d.query = query
	if strings.Contains(query, "upbit_minute_collection_coverage") {
		return &timeRangeRows{}, nil
	}
	return &recordRows{records: d.records}, nil
}

func TestPostgresCrossCheckRecords(t *testing.T) {
	var query string
	store := &Postgres{recordDB{query: &query, records: [][5]any{
		{"KIWOOM", "kr", "KRX", false, ""}, {"NH", "kr", "KRX", true, "krx_after_either_side"},
		{"KIWOOM", "kr", "KRX", true, "krx_after_either_side"}, {"NH", "kr", "KRX", false, ""},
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
		params["compared_with"] != "" || params["comparison_policy"] != "krx_after_either_side" || row["status"] != "error" || row["rows_inserted"] != int64(0) {
		t.Fatalf("pass record row: %v, %v", row, err)
	}
}

func TestPostgresIgnoresLegacyKRXPassForAdmission(t *testing.T) {
	var query string
	store := &Postgres{recordDB{query: &query, records: [][5]any{
		{"KIWOOM", "kr", "KRX", true, ""},
		{"KIWOOM", "kr", "NXT", true, ""},
		{"NH", "kr", "KRX", false, ""},
		{"KB", "kr", "KRX", true, "krx_after_either_side"},
		{"OLD", "kr", "KRX", true, "krx_after_either_side"},
		{"OLD", "kr", "KRX", true, ""},
	}}}
	got, err := store.CrossChecks(t.Context())
	krx, nxt := Scope{"kr", "KRX"}, Scope{"kr", "NXT"}
	want := map[SourceVenue]bool{
		{"KIWOOM", nxt}: true,
		{"NH", krx}:     false,
		{"KB", krx}:     true,
		{"OLD", krx}:    true,
	}
	if err != nil || !maps.Equal(got, want) {
		t.Fatalf("admission records = %v, err = %v, want %v", got, err, want)
	}
}

func TestPostgresLegacyKRXPassKeepsEarlierState(t *testing.T) {
	var (
		mismatch = [5]any{"KIWOOM", "kr", "KRX", false, ""}
		oldPass  = [5]any{"KIWOOM", "kr", "KRX", true, ""}
		newPass  = [5]any{"KIWOOM", "kr", "KRX", true, "krx_after_either_side"}
	)
	for _, tc := range []struct {
		name    string
		records [][5]any
		want    map[SourceVenue]bool
	}{
		{"mismatch then old pass", [][5]any{mismatch, oldPass}, map[SourceVenue]bool{kiwoomKRX: false}},
		{"old pass only", [][5]any{oldPass}, map[SourceVenue]bool{}},
		{"new pass then old pass", [][5]any{newPass, oldPass}, map[SourceVenue]bool{kiwoomKRX: true}},
		{"mismatch then new pass", [][5]any{mismatch, newPass}, map[SourceVenue]bool{kiwoomKRX: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var query string
			got, err := (&Postgres{recordDB{query: &query, records: tc.records}}).CrossChecks(t.Context())
			if err != nil || !maps.Equal(got, tc.want) {
				t.Fatalf("replay = %v, err = %v, want %v", got, err, tc.want)
			}
		})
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
	down := string(migration[strings.Index(string(migration), "-- +goose Down"):])
	conversion := strings.Index(down, "UPDATE backfill_manifest\nSET status = 'error'\nWHERE status = 'skipped'")
	constraint := strings.Index(down, "CHECK (status IN ('ok', 'empty', 'error'))")
	if conversion < 0 || constraint < 0 || conversion > constraint {
		t.Fatal("goose downgrade must convert skipped audit rows before restoring the old status constraint")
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

func TestKRManifestOnlyDescribesInsertedRows(t *testing.T) {
	job := Job{Scope{"kr", "KRX"}, "005930", "2026-11-30"}
	existing := fixtureBar(job, "KIS")
	inserted := existing
	inserted.TimeUTC = inserted.TimeUTC.Add(time.Minute)
	m := Manifest{Job: job, Source: "KIS", Status: "ok", History: History{Bars: []marketminute.Bar{existing, inserted}}}
	tx := &fakeTx{conflictAt: existing.TimeUTC}
	store := &Postgres{fakeDB{tx: tx}}
	if err := store.Save(t.Context(), m); err != nil {
		t.Fatal(err)
	}
	m.Bars = []marketminute.Bar{inserted}
	hash, bytes, err := m.checksum()
	if err != nil {
		t.Fatal(err)
	}
	row := toMap(manifestInsert.columns, tx.executions[2].args)
	if row["rows"] != 1 || row["rows_inserted"] != int64(1) ||
		row["sha256"] != hash || row["bytes"] != bytes ||
		row["first_bar"] != inserted.TimeUTC || row["last_bar"] != inserted.TimeUTC {
		t.Fatalf("manifest includes the conflicting row: %v", row)
	}
}
