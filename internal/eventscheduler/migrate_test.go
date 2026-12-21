package eventscheduler

import (
	"strings"
	"testing"
)

func TestEmbeddedCheckpointMigrationIsUpOnlyAndSchemaScoped(t *testing.T) {
	up, err := migrationUp(checkpointMigrationSQL)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(up, "-- +goose Down") || strings.Contains(up, "DROP SCHEMA") {
		t.Fatalf("migration up contains down SQL: %q", up)
	}
	if !strings.Contains(up, "CREATE TABLE IF NOT EXISTS fillwire_scheduler.checkpoints") {
		t.Fatalf("checkpoint table is not idempotent: %q", up)
	}
	for _, statement := range strings.Split(up, ";") {
		statement = strings.TrimSpace(statement)
		if statement != "" && !strings.Contains(statement, "fillwire_scheduler.") {
			t.Fatalf("migration touches an unowned object: %q", statement)
		}
	}
}
