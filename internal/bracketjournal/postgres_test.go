package bracketjournal

import (
	"encoding/json"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestJournalMigrationAgainstPostgres(t *testing.T) {
	dsn := os.Getenv("FILLWIRE_BRACKET_CI_DSN")
	if dsn == "" {
		t.Skip("FILLWIRE_BRACKET_CI_DSN is set only for the CI PostgreSQL fixture")
	}
	ctx := t.Context()
	db, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal("could not connect to CI Postgres")
	}
	defer db.Close(ctx)
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)

	raw, err := os.ReadFile("migrations/20261221000100_bracket_journal.sql")
	if err != nil {
		t.Fatal(err)
	}
	up, down, ok := strings.Cut(string(raw), "-- +goose Down")
	if !ok || !strings.HasPrefix(up, "-- +goose Up") {
		t.Fatal("missing goose migration sections")
	}
	if _, err := tx.Exec(ctx, up); err != nil {
		t.Fatal(err)
	}
	store := NewStore(tx)
	hash := strings.Repeat("a", 64)
	if err := store.RecordPlan(ctx, testPlan, hash); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordPlan(ctx, testPlan, strings.Repeat("b", 64)); !errors.Is(err, ErrPlanSeen) {
		t.Fatalf("plan version must never be overwritten: %v", err)
	}
	key := ClaimKey{Plan: testPlan, Leg: Entry, Sequence: 0}
	payload := json.RawMessage(`{"fixture":true}`)
	claim, err := store.InsertClaim(ctx, key, payload)
	if err != nil {
		t.Fatal(err)
	}
	if duplicate, err := store.InsertClaim(ctx, key, payload); !errors.Is(err, ErrDuplicateClaim) || duplicate != (Claim{}) {
		t.Fatalf("duplicate claim: %+v, %v", duplicate, err)
	}
	order, qty, price := "broker-1", "2", "71000.01"
	now := time.Now().UTC().Truncate(time.Microsecond).Add(time.Second)
	if err := store.AppendOutcome(ctx, Outcome{
		ClaimID: claim.ID, Kind: Filled, BrokerOrderID: &order, FilledQty: &qty, AvgPrice: &price,
		Evidence: json.RawMessage(`{"reason":"fixture fill"}`), ObservedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	exit, err := store.InsertClaim(ctx, ClaimKey{Plan: testPlan, Leg: Target, Sequence: 0}, payload)
	if err != nil {
		t.Fatal(err)
	}
	exitOrder := "broker-2"
	if err := store.AppendOutcome(ctx, Outcome{
		ClaimID: exit.ID, Kind: Accepted, BrokerOrderID: &exitOrder,
		Evidence: json.RawMessage(`{}`), ObservedAt: now.Add(time.Second),
	}); err != nil {
		t.Fatal(err)
	}

	var gotHash, state, gotQty string
	var priceMatches bool
	var exits []byte
	var lastEvent time.Time
	err = tx.QueryRow(ctx, `
SELECT sha256, state, filled_qty::text, avg_price = 71000.01, exit_orders, last_event_at
FROM fillwire_exec.plan_execution_report WHERE plan_id = $1 AND version = $2`, testPlan.ID, testPlan.Version).
		Scan(&gotHash, &state, &gotQty, &priceMatches, &exits, &lastEvent)
	if err != nil || gotHash != hash || state != "exits_armed" || gotQty != qty || !priceMatches ||
		!strings.Contains(string(exits), exitOrder) || !lastEvent.Equal(now.Add(time.Second)) {
		t.Fatalf("report sha=%s state=%s qty=%s price matches=%t exits=%s event=%v: %v",
			gotHash, state, gotQty, priceMatches, exits, lastEvent, err)
	}

	for _, table := range []string{"plans_seen", "claims", "outcomes"} {
		relation := "fillwire_exec." + table
		column := "plan_id"
		if table != "plans_seen" {
			column = "claim_id"
		}
		for _, statement := range []string{
			"UPDATE " + relation + " SET " + column + " = " + column,
			"DELETE FROM " + relation,
			"TRUNCATE " + relation + " CASCADE",
		} {
			sp, err := tx.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			_, err = sp.Exec(ctx, statement)
			var postgresErr *pgconn.PgError
			if !errors.As(err, &postgresErr) || postgresErr.Code != "55000" {
				t.Fatalf("%s: want append-only trigger error, got %v", statement, err)
			}
			if err := sp.Rollback(ctx); err != nil {
				t.Fatal(err)
			}
		}
	}

	rows, err := tx.Query(ctx, "SELECT tgenabled::text FROM pg_trigger WHERE tgname LIKE '%_append_only' AND tgrelid IN ('fillwire_exec.plans_seen'::regclass, 'fillwire_exec.claims'::regclass, 'fillwire_exec.outcomes'::regclass)")
	if err != nil {
		t.Fatal(err)
	}
	modes, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil || !slices.Equal(modes, []string{"A", "A", "A"}) {
		t.Fatalf("expected three ALWAYS triggers: %v, %v", modes, err)
	}
	if _, err := tx.Exec(ctx, down); err != nil {
		t.Fatal(err)
	}
}
