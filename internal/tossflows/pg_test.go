package tossflows

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

type schemaColumn struct {
	Type     string `json:"type"`
	Nullable bool   `json:"nullable"`
}

type schemaReference struct {
	Table   string   `json:"table"`
	Columns []string `json:"columns"`
}

type schemaKey struct {
	Kind       string          `json:"kind"`
	Columns    []string        `json:"columns"`
	References schemaReference `json:"references"`
}

type schemaTable struct {
	Columns map[string]schemaColumn `json:"columns"`
	Keys    []schemaKey             `json:"keys"`
}

func loadTossFlowSnapshot(t *testing.T) map[string]schemaTable {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "..", "contracts", "market-data", "v1", "toss-flows.json"))
	if err != nil {
		t.Fatal(err)
	}
	var tables map[string]schemaTable
	if err := json.Unmarshal(data, &tables); err != nil || len(tables) == 0 {
		t.Fatalf("Toss flow schema contract unreadable: %v", err)
	}
	return tables
}

var insertColumnsRE = regexp.MustCompile(`(?s)INSERT INTO (research\.toss_\w+)\s*\(([^)]*)\)`)

func insertColumns(t *testing.T, sql string) (string, []string) {
	t.Helper()
	match := insertColumnsRE.FindStringSubmatch(sql)
	if match == nil {
		t.Fatalf("insert SQL has no table column list: %s", sql)
	}
	var columns []string
	for _, column := range strings.Split(match[2], ",") {
		columns = append(columns, strings.TrimSpace(column))
	}
	return match[1], columns
}

func keyID(key schemaKey) string {
	return key.Kind + "|" + strings.Join(key.Columns, ",") + "|" +
		key.References.Table + "|" + strings.Join(key.References.Columns, ",")
}

func sameKeys(got []schemaKey, want []schemaKey) bool {
	if len(got) != len(want) {
		return false
	}
	seen := make(map[string]int, len(got))
	for _, key := range got {
		seen[keyID(key)]++
	}
	for _, key := range want {
		id := keyID(key)
		if seen[id] == 0 {
			return false
		}
		seen[id]--
	}
	return true
}

func TestWriterInsertsMatchTossFlowSchema(t *testing.T) {
	tables := loadTossFlowSnapshot(t)
	inserts := map[string]string{
		"research.toss_investor_ranking_snapshots": investorSnapshotsInsertSQL,
		"research.toss_investor_ranking_rows":      investorRowsInsertSQL,
		"research.toss_sector_tree_versions":       sectorTreeVersionsInsertSQL,
		"research.toss_sectors":                    sectorsInsertSQL,
		"research.toss_sector_members":             sectorMembersInsertSQL,
		"research.toss_sector_ranking_snapshots":   sectorRankingSnapshotsInsertSQL,
		"research.toss_sector_ranking_rows":        sectorRankingRowsInsertSQL,
	}
	if len(inserts) != len(writerTables) {
		t.Fatalf("writer insert map has %d tables, writerTables has %d", len(inserts), len(writerTables))
	}
	parsed := make(map[string][]string, len(inserts))
	for table, sql := range inserts {
		gotTable, columns := insertColumns(t, sql)
		if gotTable != table {
			t.Fatalf("insert for %s targets %s", table, gotTable)
		}
		parsed[table] = columns
	}
	for _, table := range writerTables {
		if _, ok := inserts[table]; !ok {
			t.Fatalf("writerTables entry %s has no insert SQL", table)
		}
		spec, ok := tables[table]
		if !ok {
			t.Fatalf("writer table %s missing from the Toss flow schema", table)
		}
		inserted := make(map[string]bool, len(parsed[table]))
		for _, column := range parsed[table] {
			if inserted[column] {
				t.Errorf("%s insert names %s twice", table, column)
			}
			inserted[column] = true
			if _, ok := spec.Columns[column]; !ok {
				t.Errorf("%s insert column %s is not in the schema", table, column)
			}
		}
		for column := range spec.Columns {
			if column != "id" && !inserted[column] {
				t.Errorf("%s schema column %s is not inserted", table, column)
			}
		}
	}
	for table := range tables {
		if _, ok := inserts[table]; !ok {
			t.Errorf("schema table %s has no writer insert", table)
		}
	}
}

func TestTossFlowSchemaColumnsAndKeys(t *testing.T) {
	tables := loadTossFlowSnapshot(t)
	wantColumns := map[string]map[string]schemaColumn{
		"research.toss_investor_ranking_snapshots": {
			"id":                {Type: "bigint", Nullable: false},
			"market":            {Type: "text", Nullable: false},
			"investor":          {Type: "text", Nullable: false},
			"side":              {Type: "text", Nullable: false},
			"ranked_at":         {Type: "timestamp with time zone", Nullable: false},
			"first_received_at": {Type: "timestamp with time zone", Nullable: false},
			"provisional":       {Type: "boolean", Nullable: false},
			"row_count":         {Type: "integer", Nullable: false},
			"source":            {Type: "text", Nullable: false},
		},
		"research.toss_investor_ranking_rows": {
			"snapshot_id": {Type: "bigint", Nullable: false},
			"rank":        {Type: "integer", Nullable: false},
			"symbol":      {Type: "text", Nullable: false},
			"amount_krw":  {Type: "numeric", Nullable: false},
			"currency":    {Type: "text", Nullable: false},
		},
		"research.toss_sector_tree_versions": {
			"id":             {Type: "bigint", Nullable: false},
			"fetched_at":     {Type: "timestamp with time zone", Nullable: false},
			"content_sha256": {Type: "text", Nullable: false},
		},
		"research.toss_sectors": {
			"version_id": {Type: "bigint", Nullable: false},
			"sector_id":  {Type: "text", Nullable: false},
			"name":       {Type: "text", Nullable: false},
			"parent_id":  {Type: "text", Nullable: true},
			"level":      {Type: "smallint", Nullable: false},
		},
		"research.toss_sector_members": {
			"version_id": {Type: "bigint", Nullable: false},
			"sector_id":  {Type: "text", Nullable: false},
			"symbol":     {Type: "text", Nullable: false},
		},
		"research.toss_sector_ranking_snapshots": {
			"id":                   {Type: "bigint", Nullable: false},
			"market":               {Type: "text", Nullable: false},
			"ranking_type":         {Type: "text", Nullable: false},
			"duration":             {Type: "text", Nullable: false},
			"provider_time":        {Type: "timestamp with time zone", Nullable: true},
			"provider_time_reason": {Type: "text", Nullable: true},
			"first_received_at":    {Type: "timestamp with time zone", Nullable: false},
			"content_sha256":       {Type: "text", Nullable: false},
			"source":               {Type: "text", Nullable: false},
		},
		"research.toss_sector_ranking_rows": {
			"snapshot_id":    {Type: "bigint", Nullable: false},
			"rank":           {Type: "integer", Nullable: false},
			"sector_id":      {Type: "text", Nullable: false},
			"name":           {Type: "text", Nullable: false},
			"change_rate":    {Type: "numeric", Nullable: true},
			"trading_amount": {Type: "numeric", Nullable: true},
			"market_cap":     {Type: "numeric", Nullable: true},
			"currency":       {Type: "text", Nullable: false},
		},
	}
	wantKeys := map[string][]schemaKey{
		"research.toss_investor_ranking_snapshots": {
			{Kind: "primary_key", Columns: []string{"id"}},
			{Kind: "unique", Columns: []string{"investor", "side", "ranked_at"}},
		},
		"research.toss_investor_ranking_rows": {
			{Kind: "primary_key", Columns: []string{"snapshot_id", "rank"}},
			{Kind: "foreign_key", Columns: []string{"snapshot_id"}, References: schemaReference{
				Table: "research.toss_investor_ranking_snapshots", Columns: []string{"id"}}},
		},
		"research.toss_sector_tree_versions": {
			{Kind: "primary_key", Columns: []string{"id"}},
			{Kind: "unique", Columns: []string{"content_sha256"}},
		},
		"research.toss_sectors": {
			{Kind: "primary_key", Columns: []string{"version_id", "sector_id"}},
			{Kind: "foreign_key", Columns: []string{"version_id"}, References: schemaReference{
				Table: "research.toss_sector_tree_versions", Columns: []string{"id"}}},
			{Kind: "foreign_key", Columns: []string{"version_id", "parent_id"}, References: schemaReference{
				Table: "research.toss_sectors", Columns: []string{"version_id", "sector_id"}}},
		},
		"research.toss_sector_members": {
			{Kind: "primary_key", Columns: []string{"version_id", "sector_id", "symbol"}},
			{Kind: "foreign_key", Columns: []string{"version_id", "sector_id"}, References: schemaReference{
				Table: "research.toss_sectors", Columns: []string{"version_id", "sector_id"}}},
		},
		"research.toss_sector_ranking_snapshots": {
			{Kind: "primary_key", Columns: []string{"id"}},
		},
		"research.toss_sector_ranking_rows": {
			{Kind: "primary_key", Columns: []string{"snapshot_id", "rank"}},
			{Kind: "foreign_key", Columns: []string{"snapshot_id"}, References: schemaReference{
				Table: "research.toss_sector_ranking_snapshots", Columns: []string{"id"}}},
		},
	}
	for table, want := range wantColumns {
		spec, ok := tables[table]
		if !ok {
			t.Fatalf("schema table %s missing", table)
		}
		if len(spec.Columns) != len(want) {
			t.Errorf("%s has %d columns, want %d", table, len(spec.Columns), len(want))
		}
		for name, wantColumn := range want {
			got, ok := spec.Columns[name]
			if !ok {
				t.Errorf("%s column %s missing", table, name)
				continue
			}
			if got != wantColumn {
				t.Errorf("%s.%s = %+v, want %+v", table, name, got, wantColumn)
			}
		}
		for name := range spec.Columns {
			if _, ok := want[name]; !ok {
				t.Errorf("%s has unexpected column %s", table, name)
			}
		}
		if !sameKeys(spec.Keys, wantKeys[table]) {
			t.Errorf("%s keys = %+v, want %+v", table, spec.Keys, wantKeys[table])
		}
	}
}

func TestOpenWriterReachesDSNHandling(t *testing.T) {
	_, err := openWriter(t.Context(), "not a dsn")
	if err == nil || !strings.Contains(err.Error(), "invalid writer DSN") {
		t.Fatalf("openWriter error = %v, want DSN handling failure", err)
	}
}
