package usminute

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"
)

// The writer's table contract fits the auto_trader public table snapshot in
// testdata (contracts/market-data/v1/tables.json and the hk 8715 migration).
func TestContractMatchesTheATSchemaSnapshot(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("testdata", "at_schema_us_candles_1m.json"))
	if err != nil {
		t.Fatal(err)
	}
	var snapshot struct {
		Table   string `json:"table"`
		Columns []struct {
			Name     string `json:"name"`
			Type     string `json:"type"`
			Nullable bool   `json:"nullable"`
		} `json:"columns"`
		UniqueKey     []string            `json:"unique_key"`
		UpdateColumns []string            `json:"update_columns"`
		Checks        map[string][]string `json:"checks"`
	}
	if err := json.Unmarshal(data, &snapshot); err != nil {
		t.Fatal(err)
	}
	if snapshot.Table != Table {
		t.Fatalf("table %s, want %s", Table, snapshot.Table)
	}
	// Every column the writer names exists, and every NOT NULL column of the
	// table is written. The metadata columns are NULL only on legacy rows.
	nullable := map[string]bool{}
	for _, column := range snapshot.Columns {
		nullable[column.Name] = column.Nullable
	}
	for _, column := range Columns {
		if _, ok := nullable[column]; !ok {
			t.Fatalf("writer column %s is not in the table", column)
		}
	}
	for name, isNullable := range nullable {
		if !isNullable && !contains(Columns, name) {
			t.Fatalf("NOT NULL column %s is not written", name)
		}
	}
	if !reflect.DeepEqual(snapshot.UniqueKey, ConflictKey) {
		t.Fatalf("conflict key %v, want %v", ConflictKey, snapshot.UniqueKey)
	}
	// The DO UPDATE assigns exactly the columns the writer role may update.
	_, after, found := strings.Cut(insertSQL, "DO UPDATE SET")
	assigned, _, bounded := strings.Cut(after, "\nWHERE ")
	if !found || !bounded {
		t.Fatalf("no bounded DO UPDATE clause:\n%s", insertSQL)
	}
	var updated []string
	for _, match := range regexp.MustCompile(`(?m)(?:^|, )\s*([a-z_]+) = `).FindAllStringSubmatch(assigned, -1) {
		updated = append(updated, match[1])
	}
	if !reflect.DeepEqual(updated, snapshot.UpdateColumns) {
		t.Fatalf("updated columns %v, granted %v", updated, snapshot.UpdateColumns)
	}
	for name, want := range map[string][]string{"exchange": TableVenues, "session_segment": TableSegments, "source": TableSources} {
		if !reflect.DeepEqual(snapshot.Checks[name], want) {
			t.Fatalf("%s CHECK %v, writer vocabulary %v", name, snapshot.Checks[name], want)
		}
	}
	// Every value the writer can produce is admitted by the CHECKs.
	for _, venue := range append(append([]string{}, RegularVenues...), VenueKISDay) {
		if !contains(snapshot.Checks["exchange"], venue) {
			t.Fatalf("writer venue %s not admitted", venue)
		}
	}
	if !contains(snapshot.Checks["source"], SourceKIS) {
		t.Fatal("source KIS not admitted")
	}
}
