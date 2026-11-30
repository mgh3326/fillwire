package usminute

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// The writer's table contract equals the auto_trader schema snapshot in
// testdata (hand-copied from the migrations until hk 7488 ships its own).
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
		PrimaryKey []string            `json:"primary_key"`
		OnConflict string              `json:"on_conflict"`
		Checks     map[string][]string `json:"checks"`
	}
	if err := json.Unmarshal(data, &snapshot); err != nil {
		t.Fatal(err)
	}
	if snapshot.Table != Table {
		t.Fatalf("table %s, want %s", Table, snapshot.Table)
	}
	var names []string
	for _, column := range snapshot.Columns {
		names = append(names, column.Name)
		// Only value may be NULL, and the writer only sends NULL there.
		if column.Nullable != (column.Name == "value") {
			t.Fatalf("snapshot nullability changed for %s; revisit Row", column.Name)
		}
	}
	if !reflect.DeepEqual(names, Columns) {
		t.Fatalf("columns %v, want %v", Columns, names)
	}
	if !reflect.DeepEqual(snapshot.PrimaryKey, ConflictKey) {
		t.Fatalf("conflict key %v, want %v", ConflictKey, snapshot.PrimaryKey)
	}
	if !strings.Contains(insertSQL, "DO NOTHING") || snapshot.OnConflict != "DO NOTHING" {
		t.Fatal("insert-only rule changed")
	}
	for name, want := range map[string][]string{"venue": TableVenues, "session_segment": TableSegments, "source": TableSources} {
		if !reflect.DeepEqual(snapshot.Checks[name], want) {
			t.Fatalf("%s CHECK %v, writer vocabulary %v", name, snapshot.Checks[name], want)
		}
	}
	// Every value the writer can produce is admitted by the CHECKs.
	for _, venue := range append(append([]string{}, RegularVenues...), VenueKISDay) {
		if !contains(snapshot.Checks["venue"], venue) {
			t.Fatalf("writer venue %s not admitted", venue)
		}
	}
	if !contains(snapshot.Checks["source"], SourceKIS) {
		t.Fatal("source KIS not admitted")
	}
}
