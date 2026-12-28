package dailycandle

import (
	"encoding/json"
	"errors"
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

var updateSQL = flag.Bool("update-sql", false, "rewrite testdata/insert_*.sql from the write plans")

type snapshotColumn struct {
	Type     string `json:"type"`
	Nullable bool   `json:"nullable"`
	Default  string `json:"default"`
}

type snapshotTable struct {
	Columns map[string]snapshotColumn `json:"columns"`
	Keys    []struct {
		Kind    string   `json:"kind"`
		Columns []string `json:"columns"`
	} `json:"keys"`
}

// loadSnapshot reads auto_trader's market-data schema contract (hk 7488),
// the snapshot fillwire CI checks every writer against.
func loadSnapshot(t *testing.T) map[string]snapshotTable {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "..", "contracts", "market-data", "v1", "tables.json"))
	if err != nil {
		t.Fatal(err)
	}
	var tables map[string]snapshotTable
	if err := json.Unmarshal(data, &tables); err != nil || len(tables) == 0 {
		t.Fatalf("schema contract unreadable: %v", err)
	}
	return tables
}

var sqlTypes = map[string]string{
	"timestamptz": "timestamp with time zone",
	"text":        "text",
	"numeric":     "numeric",
	"bigint":      "bigint",
	"boolean":     "boolean",
}

// TestWritePlansMatchSchemaSnapshot is the fillwire-side AT schema check
// (decision §3): every written column exists with the cast type, the
// conflict target is the table's key, and every NOT NULL column without a
// default is written.
func TestWritePlansMatchSchemaSnapshot(t *testing.T) {
	tables := loadSnapshot(t)
	for market, plan := range writePlans {
		table, ok := tables["public."+plan.table]
		if !ok {
			t.Fatalf("%s: table %s missing from the snapshot", market, plan.table)
		}
		written := map[string]bool{"ingested_at": true, "first_received_at": true}
		for _, column := range plan.columns() {
			spec, ok := table.Columns[column.name]
			if !ok {
				t.Errorf("%s: column %s is not in the snapshot", plan.table, column.name)
				continue
			}
			if sqlTypes[column.kind] != spec.Type {
				t.Errorf("%s.%s: cast %s, snapshot type %s", plan.table, column.name, column.kind, spec.Type)
			}
			written[column.name] = true
		}
		for name, spec := range table.Columns {
			if !spec.Nullable && spec.Default == "" && !written[name] {
				t.Errorf("%s: NOT NULL column %s without a default is not written", plan.table, name)
			}
		}
		keyNames := make([]string, len(plan.keys))
		for index, key := range plan.keys {
			keyNames[index] = key.name
		}
		matched := false
		for _, key := range table.Keys {
			if strings.Join(key.Columns, ",") == strings.Join(keyNames, ",") {
				matched = true
			}
		}
		if !matched {
			t.Errorf("%s: conflict target %v is not a key of the table", plan.table, keyNames)
		}
	}
}

// TestInsertSQLIsPinned keeps the statement reviewable: it is insert-only
// (no UPDATE or DELETE anywhere), stamps both receipt columns with the
// statement time, and is byte-pinned to testdata/insert_<market>.sql.
func TestInsertSQLIsPinned(t *testing.T) {
	for market, plan := range writePlans {
		statement := plan.insertSQL() + ";\n\n-- conflicts only: classify against the stored row\n" + plan.classifySQL()
		upper := strings.ToUpper(statement)
		for _, forbidden := range []string{"UPDATE ", "DELETE ", "DO UPDATE", "TRUNCATE"} {
			if strings.Contains(upper, forbidden) {
				t.Errorf("%s statement contains %q", market, forbidden)
			}
		}
		if strings.Contains(upper, "WITH ") {
			t.Errorf("%s statement uses a CTE; the hypertable insert stays a plain INSERT", market)
		}
		if !strings.Contains(statement, "ingested_at, first_received_at)") ||
			!strings.Contains(statement, "statement_timestamp(), statement_timestamp()") ||
			!strings.Contains(statement, "DO NOTHING") {
			t.Errorf("%s statement lost the receipt or conflict rule", market)
		}
		path := filepath.Join("testdata", "insert_"+string(market)+".sql")
		if *updateSQL {
			if err := os.WriteFile(path, []byte(statement+"\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			continue
		}
		pinned, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("%v (run go test -run TestInsertSQLIsPinned -update-sql)", err)
		}
		if string(pinned) != statement+"\n" {
			t.Errorf("%s statement changed; review and run with -update-sql\n%s", market, statement)
		}
	}
}

// The Upbit seed writes chartstore's row for a KRW spot market, inserts only
// (no UPDATE grant, no change to an existing row), and reads the id back by
// the same key.
func TestUpbitSeedSQLIsInsertOnlyAndKeyed(t *testing.T) {
	for _, want := range []string{
		"INSERT INTO public.crypto_instruments",
		"(venue, product, venue_symbol, base_asset, quote_asset, status)",
		"VALUES ('upbit', 'spot', $1, $2, 'KRW', 'active')",
		"ON CONFLICT (venue, product, venue_symbol) DO NOTHING",
	} {
		if !strings.Contains(upbitSeedSQL, want) {
			t.Errorf("upbitSeedSQL lacks %q:\n%s", want, upbitSeedSQL)
		}
	}
	for _, forbidden := range []string{"UPDATE", "DELETE", "DO UPDATE", "WITH "} {
		if strings.Contains(strings.ToUpper(upbitSeedSQL), forbidden) {
			t.Errorf("upbitSeedSQL contains %q", forbidden)
		}
	}
	if !strings.Contains(upbitInstrumentSQL, "WHERE venue = 'upbit' AND product = 'spot' AND venue_symbol = $1") {
		t.Errorf("upbitInstrumentSQL is not keyed by the seed's identity:\n%s", upbitInstrumentSQL)
	}
}

func TestInsertArgsAreOneTextArrayPerColumn(t *testing.T) {
	bar := Bar{Market: MarketCrypto, Symbol: "KRW-BTC", Partition: PartitionUpbitKRW, Date: "2026-11-29",
		Open: "1.0", High: "2.0", Low: "0.5", Close: "1.5", Volume: "3.0", Value: "4.5", Source: SourceUpbit}
	plan := writePlans[MarketCrypto]
	if _, err := plan.args([]Bar{bar}, map[string]int64{}); !errors.Is(err, ErrNotSeeded) {
		t.Fatalf("an unseeded instrument must not be written: %v", err)
	}
	args, err := plan.args([]Bar{bar}, map[string]int64{"KRW-BTC": 42})
	if err != nil {
		t.Fatal(err)
	}
	columns := plan.columns()
	if len(args) != len(columns) {
		t.Fatalf("%d args for %d columns", len(args), len(columns))
	}
	got := map[string]string{}
	for index, column := range columns {
		values := args[index].([]*string)
		if len(values) != 1 || values[0] == nil {
			t.Fatalf("column %s: %v", column.name, values)
		}
		got[column.name] = *values[0]
	}
	want := map[string]string{
		"instrument_id": "42", "time": "2026-11-29T00:00:00Z", "open": "1.0", "high": "2.0", "low": "0.5",
		"close": "1.5", "base_volume": "3.0", "quote_volume": "4.5", "is_closed": "true", "source": "upbit",
	}
	for name, value := range want {
		if got[name] != value {
			t.Errorf("%s = %q, want %q", name, got[name], value)
		}
	}

	us := writePlans[MarketUS]
	args, err = us.args([]Bar{{Market: MarketUS, Symbol: "AAPL", Partition: "NASD", Date: "2026-11-27",
		Open: "1.0", High: "1.0", Low: "1.0", Close: "1.0", Volume: "0.0", Value: "0.0", Source: SourceKIS}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for index, column := range us.columns() {
		if column.name == "adj_close" && args[index].([]*string)[0] != nil {
			t.Fatal("adj_close must be written as NULL")
		}
	}
}

func TestJobWideDBFailureClassification(t *testing.T) {
	cases := []struct {
		err  error
		want bool
	}{
		{&pgconn.PgError{Code: "23514"}, false}, // check violation: one symbol
		{&pgconn.PgError{Code: "42501"}, false}, // permission denied on one statement
		{&pgconn.PgError{Code: "08006"}, true},  // connection failure
		{&pgconn.PgError{Code: "57P01"}, true},  // admin shutdown
		{errors.New("conn closed"), true},
		{ErrNotSeeded, false},
	}
	for _, c := range cases {
		if got := IsJobWideDBFailure(c.err); got != c.want {
			t.Errorf("IsJobWideDBFailure(%v) = %v, want %v", c.err, got, c.want)
		}
	}
}

// The compare read returns open crypto rows too, with is_closed, so compare
// can report a key an open row blocks; KR and US rows are always closed.
func TestCompareReadCarriesIsClosed(t *testing.T) {
	crypto := writePlans[MarketCrypto].readSQL()
	if strings.Contains(crypto, "is_closed = TRUE") || !strings.Contains(crypto, "t.first_received_at, t.is_closed") {
		t.Fatalf("crypto compare read:\n%s", crypto)
	}
	for _, market := range []Market{MarketKR, MarketUS} {
		if sql := writePlans[market].readSQL(); !strings.Contains(sql, "t.first_received_at, TRUE") {
			t.Fatalf("%s compare read:\n%s", market, sql)
		}
	}
}
