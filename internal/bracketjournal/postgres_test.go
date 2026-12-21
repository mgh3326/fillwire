package bracketjournal

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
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

	up, down := journalMigration(t)
	if _, err := tx.Exec(ctx, up); err != nil {
		t.Fatal(err)
	}
	empty, err := tx.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := empty.Exec(ctx, down); err != nil {
		t.Fatalf("empty journal downgrade failed: %v", err)
	}
	if err := empty.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	limited, err := tx.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := LimitTransaction(ctx, limited); err != nil {
		t.Fatal(err)
	}
	var idle, statement string
	if err := limited.QueryRow(ctx, "SELECT current_setting('idle_in_transaction_session_timeout'), current_setting('statement_timeout')").
		Scan(&idle, &statement); err != nil || idle != "1min" || statement != "30s" {
		t.Fatalf("transaction limits %q, %q: %v", idle, statement, err)
	}
	if err := limited.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	store := NewStore(tx)
	hash := strings.Repeat("a", 64)
	if err := store.RecordPlan(ctx, testPlan, hash, testDeadline); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordPlan(ctx, testPlan, strings.Repeat("b", 64), testDeadline); !errors.Is(err, ErrPlanSeen) {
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

	t.Run("DryRunObservationsPreserveExecutionState", func(t *testing.T) {
		previews := []Preview{
			{PlanID: testPlan.ID, Version: testPlan.Version, At: now, Kind: "wait", Reason: "quote_stale"},
			{PlanID: testPlan.ID, Version: testPlan.Version, At: now.Add(time.Second),
				Kind: "would_stop", Reason: "stop_ready", QuoteAt: &now, Bid: 68900, Ask: 69000, Quantity: 2, Price: 68900},
		}
		if err := store.RecordPreviews(t.Context(), previews); err != nil {
			t.Fatal(err)
		}
		var count int
		if err := tx.QueryRow(t.Context(), `
SELECT count(*) FROM fillwire_exec.dry_run_decisions WHERE plan_id = $1 AND version = $2`,
			testPlan.ID, testPlan.Version).Scan(&count); err != nil || count != 2 {
			t.Fatalf("preview count %d: %v", count, err)
		}
		assertReport(t, tx, testPlan, "exits_armed", "2", &price)
		orders, err := OrdersForPreview(t.Context(), tx, testPlan)
		if err != nil || len(orders) != 2 || orders[0].Leg != Entry || orders[0].Status != Filled || orders[0].Filled != qty {
			t.Fatalf("recorded orders %+v: %v", orders, err)
		}
		expectPostgresError(t, tx, "23514", func(sp pgx.Tx) error {
			invalid := previews[0]
			invalid.Reason = "unknown_reason"
			return NewStore(sp).RecordPreviews(t.Context(), []Preview{invalid})
		})
	})

	for _, table := range []string{"plans_seen", "claims", "outcomes", "plan_events", "dry_run_decisions", "plan_snapshots"} {
		relation := "fillwire_exec." + table
		column := "plan_id"
		if table == "claims" || table == "outcomes" {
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

	rows, err := tx.Query(ctx, "SELECT tgenabled::text FROM pg_trigger WHERE tgname LIKE '%_append_only' AND tgrelid IN ('fillwire_exec.plans_seen'::regclass, 'fillwire_exec.claims'::regclass, 'fillwire_exec.outcomes'::regclass, 'fillwire_exec.plan_events'::regclass, 'fillwire_exec.dry_run_decisions'::regclass, 'fillwire_exec.plan_snapshots'::regclass)")
	if err != nil {
		t.Fatal(err)
	}
	modes, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil || !slices.Equal(modes, []string{"A", "A", "A", "A", "A", "A"}) {
		t.Fatalf("expected six ALWAYS triggers: %v, %v", modes, err)
	}

	expectPostgresError(t, tx, "55000", func(sp pgx.Tx) error {
		_, err := sp.Exec(ctx, down)
		return err
	})
	var claims int
	if err := tx.QueryRow(ctx, "SELECT count(*) FROM fillwire_exec.claims").Scan(&claims); err != nil || claims != 2 {
		t.Fatalf("populated downgrade changed the claims: %d, %v", claims, err)
	}

	t.Run("PlanWithoutAnOrderEnds", func(t *testing.T) {
		for version, want := range map[int64]struct {
			kind  EventKind
			state string
		}{11: {EntryCancelled, "cancelled"}, 12: {EntrySuperseded, "cancelled"}, 13: {EntryExpired, "expired"}} {
			plan := PlanKey{ID: testPlan.ID, Version: version}
			if err := store.RecordPlan(t.Context(), plan, hash, testDeadline); err != nil {
				t.Fatal(err)
			}
			assertReport(t, tx, plan, "armed", "0", nil)
			if err := store.RecordEvent(t.Context(), plan, want.kind); err != nil {
				t.Fatal(err)
			}
			if err := store.RecordEvent(t.Context(), plan, EntryCancelled); err != nil { // the first end stays
				t.Fatal(err)
			}
			assertReport(t, tx, plan, want.state, "0", nil)
		}
		plans, err := Plans(t.Context(), tx)
		if err != nil || len(plans) != 4 || plans[0] != (PlanRecord{Key: testPlan, SHA256: hash, ValidUntil: testDeadline, Claimed: true}) {
			t.Fatalf("recorded plans %+v: %v", plans, err)
		}
		for _, record := range plans[1:] {
			if !record.Ended || record.Claimed || record.SHA256 != hash || record.ValidUntil != testDeadline {
				t.Fatalf("ended plan %+v", record)
			}
		}
	})

	t.Run("CancelledEntryCarriesFirstFill", func(t *testing.T) {
		ctx := t.Context()
		plan := PlanKey{ID: testPlan.ID, Version: 2}
		if err := store.RecordPlan(ctx, plan, hash, testDeadline); err != nil {
			t.Fatal(err)
		}
		entry, err := store.InsertClaim(ctx, ClaimKey{Plan: plan, Leg: Entry}, payload)
		if err != nil {
			t.Fatal(err)
		}
		outcome := Outcome{ClaimID: entry.ID, Kind: Cancelled, FilledQty: &qty, AvgPrice: &price,
			Evidence: json.RawMessage(`{}`), ObservedAt: now}
		expectPostgresError(t, tx, "23514", func(sp pgx.Tx) error {
			return NewStore(sp).AppendOutcome(ctx, outcome)
		})
		outcome.BrokerOrderID = &order
		outcome.Evidence = json.RawMessage(`{"receipt":"cancelled after two filled shares"}`)
		if err := store.AppendOutcome(ctx, outcome); err != nil {
			t.Fatal(err)
		}
		if err := store.AppendOutcome(ctx, Outcome{ClaimID: entry.ID, Kind: Cancelled,
			Evidence: json.RawMessage(`{}`), ObservedAt: now.Add(time.Second)}); err != nil {
			t.Fatal(err)
		}
		assertReport(t, tx, plan, "cancelled", "2", &price)
	})

	t.Run("ConfirmedCancelClosesOnlyItsLinkedOrder", func(t *testing.T) {
		ctx := t.Context()
		plan := PlanKey{ID: testPlan.ID, Version: 3}
		if err := store.RecordPlan(ctx, plan, hash, testDeadline); err != nil {
			t.Fatal(err)
		}
		entry, err := store.InsertClaim(ctx, ClaimKey{Plan: plan, Leg: Entry}, payload)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.AppendOutcome(ctx, Outcome{ClaimID: entry.ID, Kind: Accepted, BrokerOrderID: &order,
			Evidence: json.RawMessage(`{}`), ObservedAt: now}); err != nil {
			t.Fatal(err)
		}
		assertReport(t, tx, plan, "entry_working", "0", nil)

		cancel, err := store.InsertCancelClaim(ctx, plan, 0, entry.ID, payload)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.AppendOutcome(ctx, Outcome{ClaimID: cancel.ID, Kind: Cancelled, BrokerOrderID: &order,
			FilledQty: &qty, AvgPrice: &price, Evidence: json.RawMessage(`{"receipt":"confirmed cancellation"}`),
			ObservedAt: now.Add(time.Second)}); err != nil {
			t.Fatal(err)
		}
		assertReport(t, tx, plan, "cancelled", "2", &price)
		evidence, err := OrdersForPreview(ctx, tx, plan)
		if err != nil || len(evidence) != 2 {
			t.Fatalf("cancel evidence rows: %+v, %v", evidence, err)
		}
		for _, row := range evidence {
			if row.Leg == Cancel && (row.Status != Cancelled || row.CancelOf == nil || *row.CancelOf != entry.ID ||
				row.Filled != qty || row.FillAt == nil || row.FillObservationID == nil) {
				t.Fatalf("cancel evidence: %+v", row)
			}
		}
		if err := store.RecordPlanSnapshot(ctx, plan, []byte(`{"symbol":"005930"}`)); err != nil {
			t.Fatal(err)
		}
		if err := store.RecordPlanSnapshot(ctx, plan, []byte(`{"symbol":"000660"}`)); err != nil {
			t.Fatal(err)
		}
		plans, err := Plans(ctx, tx)
		if err != nil {
			t.Fatal(err)
		}
		index := slices.IndexFunc(plans, func(r PlanRecord) bool { return r.Key == plan })
		if index < 0 || !strings.Contains(plans[index].Snapshot, "005930") {
			t.Fatalf("original snapshot not retained: %+v", plans)
		}

		target, err := store.InsertClaim(ctx, ClaimKey{Plan: plan, Leg: Target}, payload)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.AppendOutcome(ctx, Outcome{ClaimID: target.ID, Kind: Accepted, BrokerOrderID: &exitOrder,
			Evidence: json.RawMessage(`{}`), ObservedAt: now.Add(2 * time.Second)}); err != nil {
			t.Fatal(err)
		}
		assertReport(t, tx, plan, "exits_armed", "2", &price)
	})
}

func assertReport(t *testing.T, tx pgx.Tx, plan PlanKey, state, qty string, price *string) {
	t.Helper()
	var gotState, gotQty string
	var priceMatches bool
	err := tx.QueryRow(t.Context(), `
SELECT state, filled_qty::text, avg_price IS NOT DISTINCT FROM $3::text::numeric
FROM fillwire_exec.plan_execution_report WHERE plan_id = $1 AND version = $2`, plan.ID, plan.Version, price).
		Scan(&gotState, &gotQty, &priceMatches)
	if err != nil || gotState != state || gotQty != qty || !priceMatches {
		t.Fatalf("state=%s qty=%s price matches=%t: %v", gotState, gotQty, priceMatches, err)
	}
}

func expectPostgresError(t *testing.T, tx pgx.Tx, code string, run func(pgx.Tx) error) {
	t.Helper()
	ctx := t.Context()
	sp, err := tx.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sp.Rollback(ctx)
	var pgErr *pgconn.PgError
	if err := run(sp); !errors.As(err, &pgErr) || pgErr.Code != code {
		t.Fatalf("expected SQLSTATE %s, got %v", code, err)
	}
}

// journalMigration returns every Up in order and every Down in reverse.
func journalMigration(t *testing.T) (string, string) {
	t.Helper()
	files, err := filepath.Glob("migrations/*.sql")
	if err != nil || len(files) == 0 {
		t.Fatalf("journal migrations: %v, %v", files, err)
	}
	slices.Sort(files)
	var ups, downs string
	for _, file := range files {
		raw, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		up, down, ok := strings.Cut(string(raw), "-- +goose Down")
		if !ok || !strings.HasPrefix(up, "-- +goose Up") {
			t.Fatalf("%s: missing goose migration sections", file)
		}
		ups += up
		downs = down + "\n" + downs
	}
	return ups, downs
}

func TestConcurrentDuplicateClaimAgainstPostgres(t *testing.T) {
	dsn := os.Getenv("FILLWIRE_BRACKET_CI_DSN")
	if dsn == "" {
		t.Skip("FILLWIRE_BRACKET_CI_DSN is set only for the CI PostgreSQL fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	first, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal("could not connect to CI Postgres")
	}
	defer first.Close(context.Background())
	up, _ := journalMigration(t)
	if _, err := first.Exec(ctx, up); err != nil {
		t.Fatal(err)
	}
	defer func() {
		// The CI service is disposable. Production never uses this cleanup.
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if _, err := first.Exec(cleanup, "DROP SCHEMA fillwire_exec CASCADE"); err != nil {
			t.Errorf("could not clean up CI journal: %v", err)
		}
	}()
	second, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal("could not open second CI Postgres connection")
	}
	defer second.Close(context.Background())
	tx, err := first.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	store := NewStore(tx)
	if err := store.RecordPlan(ctx, testPlan, strings.Repeat("a", 64), testDeadline); err != nil {
		t.Fatal(err)
	}
	key := ClaimKey{Plan: testPlan, Leg: Entry}
	payload := json.RawMessage(`{}`)
	if _, err := store.InsertClaim(ctx, key, payload); err != nil {
		t.Fatal(err)
	}
	secondTx, err := second.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer secondTx.Rollback(context.Background())
	secondPID := second.PgConn().PID()
	type result struct {
		claim Claim
		err   error
	}
	done := make(chan result, 1)
	duplicateCtx, cancelDuplicate := context.WithCancel(ctx)
	joined := false
	defer func() {
		cancelDuplicate()
		if !joined {
			<-done
		}
	}()
	go func() {
		claim, err := NewStore(secondTx).InsertClaim(duplicateCtx, key, payload)
		done <- result{claim, err}
	}()

	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		var blocked bool
		if err := tx.QueryRow(ctx, "SELECT pg_backend_pid() = ANY(pg_blocking_pids($1))", int32(secondPID)).Scan(&blocked); err != nil {
			t.Fatal(err)
		}
		if blocked {
			break
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal("duplicate connection did not wait for the first claim")
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	var duplicate result
	select {
	case duplicate = <-done:
		joined = true
	case <-ctx.Done():
		t.Fatal("duplicate did not complete after the first commit")
	}
	if duplicate.claim != (Claim{}) || !errors.Is(duplicate.err, ErrDuplicateClaim) {
		t.Fatalf("duplicate claim returned %+v, %v", duplicate.claim, duplicate.err)
	}
	var count int
	if err := secondTx.QueryRow(ctx, "SELECT count(*) FROM fillwire_exec.claims").Scan(&count); err != nil || count != 1 {
		t.Fatalf("duplicate invalidated transaction or changed claims: %d, %v", count, err)
	}
}
