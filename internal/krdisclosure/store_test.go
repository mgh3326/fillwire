package krdisclosure

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/dbconn"
)

// Values from auto_trader's own expression:
// int.from_bytes(hashlib.blake2b(b"dart-identity\x00" + receipt, digest_size=8).digest(), "big", signed=True)
func TestIdentityLockMatchesAutoTrader(t *testing.T) {
	for receipt, want := range map[string]int64{
		"20261201800134": -4043830724247112057,
		"20261201000057": -1163915796494665948,
	} {
		if got := identityLock(receipt); got != want {
			t.Errorf("%s: %d, want %d", receipt, got, want)
		}
	}
}

// Columns, InsertSQL, the Event JSON names (the shadow line) and insertArgs agree.
func TestInsertNamesEveryEventColumnOnce(t *testing.T) {
	m := regexp.MustCompile(`(?s)^INSERT INTO public\.market_events \(([^)]*)\)\s*VALUES \((.*)\)\s*ON CONFLICT \(source, category, market, source_event_id\) WHERE source_event_id IS NOT NULL DO NOTHING$`).FindStringSubmatch(InsertSQL)
	if m == nil {
		t.Fatal("InsertSQL is not an insert-only statement on the provider key")
	}
	var names []string
	for _, n := range strings.Split(m[1], ",") {
		names = append(names, strings.TrimSpace(n))
	}
	if !slices.Equal(names, Columns) {
		t.Fatalf("insert columns %v, Columns %v", names, Columns)
	}
	for i, v := range strings.Split(m[2], ",") {
		if p := strings.Fields(strings.TrimSpace(v))[0]; !strings.HasPrefix(p, fmt.Sprintf("$%d", i+1)) {
			t.Fatalf("value %d is %q", i+1, v)
		}
	}
	var tags []string
	typ := reflect.TypeOf(Event{})
	for i := 0; i < typ.NumField(); i++ {
		tags = append(tags, typ.Field(i).Tag.Get("json"))
	}
	if !slices.Equal(tags, Columns) {
		t.Fatalf("Event JSON %v, Columns %v", tags, Columns)
	}
	ev, err := normalize(listRows(t, "list_day_20261201_p1.json")["20261201800134"], received)
	if err != nil {
		t.Fatal(err)
	}
	args, err := insertArgs(ev)
	if err != nil || len(args) != len(Columns) {
		t.Fatalf("%d args, err %v", len(args), err)
	}
	if strings.Contains(strings.ToUpper(InsertSQL), "UPDATE") {
		t.Fatal("the writer must not update")
	}
}

type snapshotColumn struct {
	Type     string `json:"type"`
	Nullable bool   `json:"nullable"`
}

var fixtureColumnRE = regexp.MustCompile(`(?m)^  ([a-z_]+) ([a-z ]+(?:\[\])?)`)

// Columns exist in the fixture table, and once the hk 7488 export carries
// public.market_events (hk 7715), the fixture and the writer match it.
func TestColumnsMatchSnapshotWhenExported(t *testing.T) {
	fixture := map[string]bool{}
	for _, m := range fixtureColumnRE.FindAllStringSubmatch(string(readFixture(t, "market_events.sql")), -1) {
		fixture[m[1]] = true
	}
	for _, c := range Columns {
		if !fixture[c] {
			t.Fatalf("%s not in the fixture table", c)
		}
	}
	raw, err := os.ReadFile("../../contracts/market-data/v1/tables.json")
	if err != nil {
		t.Fatal(err)
	}
	var snapshot map[string]struct {
		Columns map[string]snapshotColumn `json:"columns"`
	}
	if err := json.Unmarshal(raw, &snapshot); err != nil {
		t.Fatal(err)
	}
	table, ok := snapshot["public.market_events"]
	if !ok {
		t.Log("public.market_events is not in the schema snapshot yet (hk 7715)")
		return
	}
	for name := range table.Columns {
		if !fixture[name] {
			t.Errorf("snapshot column %s missing from testdata/market_events.sql", name)
		}
	}
	for _, c := range Columns {
		col, ok := table.Columns[c]
		if !ok {
			t.Errorf("writer column %s not in the snapshot", c)
		}
		if !col.Nullable && slices.Contains([]string{"symbol", "title", "published_date", "published_precision", "group_key"}, c) {
			t.Errorf("%s is NOT NULL in the snapshot but the writer may send NULL", c)
		}
	}
}

func scratchDSN(t *testing.T, dsn, database string) string {
	t.Helper()
	u, err := url.Parse(dsn)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") {
		t.Fatal("the CI DSNs must be postgres:// URLs")
	}
	q := u.Query()
	q.Del("dbname")
	q.Del("database")
	u.RawQuery = q.Encode()
	u.Path = "/" + database
	return u.String()
}

func mustCurrentDB(t *testing.T, db *sql.DB, want string) {
	t.Helper()
	var got string
	if err := db.QueryRow("SELECT current_database()").Scan(&got); err != nil || got != want {
		t.Fatalf("connected to %q, not the scratch database %q (err %v)", got, want, err)
	}
}

// Runs only in the CI job's throwaway PostgreSQL service (.github/workflows/ci.yml),
// in a scratch database it creates and drops. The CI job provisions the
// at_marketdata_writer group and the fillwire_ci login; the test grants only
// what the hk 7715 migration is to grant (SELECT, INSERT, sequence USAGE).
func TestPostgresInsertAgainstAutoTraderMarketEvents(t *testing.T) {
	adminDSN, writerDSN := os.Getenv("KR_DISCLOSURES_CI_ADMIN_DSN"), os.Getenv("KR_DISCLOSURES_CI_WRITER_DSN")
	if adminDSN == "" || writerDSN == "" {
		t.Skip("requires the isolated PostgreSQL CI service")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	server, err := dbconn.OpenSQL(adminDSN, dbconn.AllowPlaintext)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	database := fmt.Sprintf("kr_disclosures_ci_%d", time.Now().UnixNano())
	if _, err := server.ExecContext(ctx, "CREATE DATABASE "+database); err != nil {
		t.Fatal(err)
	}
	defer server.ExecContext(context.Background(), "DROP DATABASE IF EXISTS "+database+" WITH (FORCE)")
	admin, err := dbconn.OpenSQL(scratchDSN(t, adminDSN, database), dbconn.AllowPlaintext)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	mustCurrentDB(t, admin, database)
	for _, stmt := range []string{
		string(readFixture(t, "market_events.sql")),
		"GRANT SELECT, INSERT ON public.market_events TO at_marketdata_writer",
		"GRANT USAGE ON SEQUENCE public.market_events_id_seq TO at_marketdata_writer",
	} {
		if _, err := admin.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("%v\n%s", err, stmt)
		}
	}
	writer, err := dbconn.OpenSQL(scratchDSN(t, writerDSN, database), dbconn.AllowPlaintext)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	mustCurrentDB(t, writer, database)
	if err := dbconn.CheckInheritsRole(ctx, writer, writerRole); err != nil {
		t.Fatal(err)
	}
	s := pgSink{db: writer}
	rows := listRows(t, "list_day_20261201_p1.json")

	timedRow, _ := joinReceiptTime(rows["20261201800134"], day20261201, "08:42")
	timed, _ := normalize(timedRow, received)
	if ok, err := s.write(ctx, timed); err != nil || !ok {
		t.Fatalf("first insert: %v %v", ok, err)
	}
	// A second observation (later clock, no time) never rewrites the row.
	again, _ := normalize(rows["20261201800134"], received.Add(time.Hour))
	if ok, err := s.write(ctx, again); err != nil || ok {
		t.Fatalf("second insert: %v %v", ok, err)
	}
	var rcept, symbol string
	var first time.Time
	var precision sql.NullString
	if err := admin.QueryRowContext(ctx, `SELECT raw_payload_json->>'rcept_dt', symbol, first_received_at, published_precision
		FROM public.market_events WHERE source = 'dart' AND source_event_id = '20261201800134'`).Scan(&rcept, &symbol, &first, &precision); err != nil {
		t.Fatal(err)
	}
	if rcept != "2026-12-01 08:42:00" || symbol != "439260" || !first.Equal(received) || precision.Valid {
		t.Fatalf("stored %q %q %v %v", rcept, symbol, first, precision)
	}

	// Receipt-number identity: a stored row of another category blocks the insert.
	if _, err := admin.ExecContext(ctx, `INSERT INTO public.market_events (category, market, event_date, source, source_event_id)
		VALUES ('earnings', 'kr', '2026-12-01', 'dart', '20261201000057')`); err != nil {
		t.Fatal(err)
	}
	other, _ := normalize(rows["20261201000057"], received)
	if ok, err := s.write(ctx, other); err != nil || ok {
		t.Fatalf("identity: %v %v", ok, err)
	}
	stored, err := s.existing(ctx, []string{"20261201000057", "20261201800134", "20261201000055"})
	if err != nil || len(stored) != 2 || !stored["20261201000057"] || !stored["20261201800134"] {
		t.Fatalf("existing %v %v", stored, err)
	}

	// Date-only and unlisted rows satisfy the publication check.
	dateOnly, _ := normalize(rows["20261201000044"], received)
	if ok, err := s.write(ctx, dateOnly); err != nil || !ok {
		t.Fatalf("date-only insert: %v %v", ok, err)
	}
	var n int
	if err := admin.QueryRowContext(ctx, "SELECT count(*) FROM public.market_events").Scan(&n); err != nil || n != 3 {
		t.Fatalf("rows %d %v", n, err)
	}
}
