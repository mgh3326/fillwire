package eventscheduler

import (
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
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

func TestCheckpointTLSPolicyCoversRemoteHostsAndFallbacks(t *testing.T) {
	local, err := pgx.ParseConfig("postgres://test:test@127.0.0.1/test?sslmode=disable")
	if err != nil {
		t.Fatal("parse local test DSN")
	}
	if err := validateCheckpointTLS(local); err != nil {
		t.Fatalf("loopback without TLS was rejected: %v", err)
	}
	remotePlaintext, err := pgx.ParseConfig("postgres://test:test@db.example/test?sslmode=disable")
	if err != nil {
		t.Fatal("parse remote plaintext test DSN")
	}
	if err := validateCheckpointTLS(remotePlaintext); err == nil {
		t.Fatal("remote plaintext connection was accepted")
	}
	remoteTLS, err := pgx.ParseConfig("postgres://test:test@db.example/test?sslmode=require")
	if err != nil {
		t.Fatal("parse remote TLS test DSN")
	}
	if err := validateCheckpointTLS(remoteTLS); err != nil {
		t.Fatalf("remote TLS connection was rejected: %v", err)
	}
	remoteTLS.Fallbacks = append(remoteTLS.Fallbacks, &pgconn.FallbackConfig{Host: "fallback.example"})
	if err := validateCheckpointTLS(remoteTLS); err == nil {
		t.Fatal("remote plaintext fallback was accepted")
	}
}
