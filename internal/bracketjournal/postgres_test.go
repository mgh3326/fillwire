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

	"github.com/google/uuid"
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
	up, down := journalMigration(t)

	cycle, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cycle.Exec(ctx, up); err != nil {
		t.Fatal(err)
	}
	reportColumns := func(tx pgx.Tx) [][2]string {
		t.Helper()
		rows, err := tx.Query(ctx, `
SELECT attname, format_type(atttypid, atttypmod)
FROM pg_attribute
WHERE attrelid = 'fillwire_exec.plan_execution_report'::regclass
  AND attnum > 0 AND NOT attisdropped
ORDER BY attnum`)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var columns [][2]string
		for rows.Next() {
			var name, typ string
			if err := rows.Scan(&name, &typ); err != nil {
				t.Fatal(err)
			}
			columns = append(columns, [2]string{name, typ})
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		return columns
	}
	selects := func(tx pgx.Tx) {
		t.Helper()
		for _, relation := range []string{"fillwire_exec.plan_order_report", "fillwire_exec.plan_execution_report"} {
			rows, err := tx.Query(ctx, "SELECT * FROM "+relation+" LIMIT 0")
			if err != nil {
				t.Fatalf("%s select: %v", relation, err)
			}
			rows.Close()
			if err := rows.Err(); err != nil {
				t.Fatalf("%s select: %v", relation, err)
			}
		}
	}
	before := reportColumns(cycle)
	raw, err := os.ReadFile(filepath.Join("migrations", "20261223000100_bracket_report_cancel_evidence.sql"))
	if err != nil {
		t.Fatal(err)
	}
	newUp, newDown, ok := strings.Cut(string(raw), "-- +goose Down")
	if !ok || !strings.HasPrefix(newUp, "-- +goose Up") {
		t.Fatal("new migration missing goose sections")
	}
	if _, err := cycle.Exec(ctx, newDown); err != nil {
		t.Fatalf("new migration down failed: %v", err)
	}
	selects(cycle)
	if _, err := cycle.Exec(ctx, newUp); err != nil {
		t.Fatalf("new migration re-up failed: %v", err)
	}
	selects(cycle)
	if after := reportColumns(cycle); !slices.Equal(before, after) {
		t.Fatalf("plan_execution_report columns changed: before %v, after %v", before, after)
	}
	if err := cycle.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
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
	t.Run("BindOnlyOneBrokerAccount", func(t *testing.T) {
		sp, err := tx.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer sp.Rollback(ctx)
		j := NewJournal(sp)
		a, b := strings.Repeat("a", 64), strings.Repeat("b", 64)
		for _, digest := range []string{a, a} {
			if err := j.BindAccount(ctx, digest); err != nil {
				t.Fatal(err)
			}
		}
		if err := j.BindAccount(ctx, b); !errors.Is(err, ErrAccountMismatch) {
			t.Fatalf("different account: %v", err)
		}
	})
	t.Run("StartupCheckLeavesEmptyJournalUnbound", func(t *testing.T) {
		first, correct := strings.Repeat("c", 64), strings.Repeat("d", 64)
		j := NewJournal(tx)
		if err := j.CheckAccount(ctx, first); err != nil {
			t.Fatal(err)
		}
		if err := j.CheckAccount(ctx, correct); err != nil {
			t.Fatalf("empty journal when configuration is corrected: %v", err)
		}
		sp, err := tx.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := NewJournal(sp).BindAccount(ctx, first); err != nil {
			t.Fatal(err)
		}
		if err := sp.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
		if err := j.CheckAccount(ctx, correct); err != nil {
			t.Fatalf("failed first claim left an account binding: %v", err)
		}
	})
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
		ctx := t.Context()
		sp, err := tx.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer sp.Rollback(ctx)
		writer := NewStore(sp)
		armed := PlanKey{ID: testPlan.ID, Version: 41}
		if err := writer.RecordPlan(ctx, armed, hash, testDeadline); err != nil {
			t.Fatal(err)
		}
		skipped := Preview{PlanID: testPlan.ID, Version: testPlan.Version, At: now, Kind: "wait", Reason: "claimed_version_not_judged"}
		entry := Preview{PlanID: armed.ID, Version: armed.Version, At: now, Kind: "would_enter", Reason: "entry_ready",
			QuoteAt: &now, Bid: 70900, Ask: 71000, Quantity: 1, Price: 71000, TargetPrice: 75000, StopPrice: 69000}
		if err := writer.RecordPreviews(ctx, []Preview{skipped, entry}); err != nil {
			t.Fatal(err)
		}
		skipped.At = now.Add(time.Second)
		entry.At = skipped.At
		if err := writer.RecordPreviews(ctx, []Preview{skipped, entry}); err != nil {
			t.Fatal(err)
		}
		var claimedCount, entryCount int
		if err := sp.QueryRow(ctx, `
SELECT count(*) FILTER (WHERE reason = 'claimed_version_not_judged'),
       count(*) FILTER (WHERE kind = 'would_enter' AND target_price = 75000 AND stop_price = 69000)
FROM fillwire_exec.dry_run_decisions WHERE plan_id = $1`, armed.ID).Scan(&claimedCount, &entryCount); err != nil ||
			claimedCount != 1 || entryCount != 2 {
			t.Fatalf("claimed observations %d, entry observations %d: %v", claimedCount, entryCount, err)
		}
		assertReport(t, sp, testPlan, "exits_armed", "2", &price)
		assertReport(t, sp, armed, "armed", "0", nil)
		expectPostgresError(t, sp, "23514", func(rejected pgx.Tx) error {
			bad := entry
			bad.Reason = "unknown_reason"
			return NewStore(rejected).RecordPreviews(ctx, []Preview{bad})
		})
		expectPostgresError(t, sp, "55000", func(rejected pgx.Tx) error {
			_, err := rejected.Exec(ctx, down)
			return err
		})
	})

	for _, table := range []string{"plans_seen", "claims", "outcomes", "plan_events", "dry_run_decisions", "journal_account", "stop_events"} {
		relation := "fillwire_exec." + table
		column := "plan_id"
		if table == "claims" || table == "outcomes" {
			column = "claim_id"
		} else if table == "journal_account" {
			column = "account_sha256"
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

	rows, err := tx.Query(ctx, "SELECT tgenabled::text FROM pg_trigger WHERE tgname LIKE '%_append_only' AND tgrelid IN ('fillwire_exec.plans_seen'::regclass, 'fillwire_exec.claims'::regclass, 'fillwire_exec.outcomes'::regclass, 'fillwire_exec.plan_events'::regclass, 'fillwire_exec.dry_run_decisions'::regclass, 'fillwire_exec.journal_account'::regclass, 'fillwire_exec.stop_events'::regclass)")
	if err != nil {
		t.Fatal(err)
	}
	modes, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil || !slices.Equal(modes, []string{"A", "A", "A", "A", "A", "A", "A"}) {
		t.Fatalf("expected seven ALWAYS triggers: %v, %v", modes, err)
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

	t.Run("ClaimGuardAndStopProjection", func(t *testing.T) {
		plan := PlanKey{ID: uuid.New(), Version: 1}
		deadline := time.Now().Add(time.Hour)
		if err := store.RecordPlan(ctx, plan, hash, deadline); err != nil {
			t.Fatal(err)
		}
		key := ClaimKey{Plan: plan, Leg: Entry}
		check := func(sha string, until time.Time, want bool) {
			t.Helper()
			if got, err := MayClaim(ctx, tx, key, sha, until); got != want || err != nil {
				t.Fatalf("MayClaim = %t, %v, want %t", got, err, want)
			}
		}
		check(strings.Repeat("b", 64), deadline, false)
		check(hash, time.Now().Add(-time.Minute), false)
		check(hash, deadline, true)
		sp, err := tx.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := NewStore(sp).RecordEvent(ctx, plan, EntryCancelled); err != nil {
			t.Fatal(err)
		}
		if got, err := MayClaim(ctx, sp, key, hash, deadline); got || err != nil {
			t.Fatalf("terminal version claimable: %t, %v", got, err)
		}
		if err := sp.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
		c, err := store.InsertClaim(ctx, key, payload)
		if err != nil {
			t.Fatal(err)
		}
		check(hash, deadline, false)
		if err := store.AppendOutcome(ctx, Outcome{ClaimID: c.ID, Kind: Filled, BrokerOrderID: &order,
			FilledQty: &qty, AvgPrice: &price, Evidence: json.RawMessage(`{"source":"order_readback"}`),
			ObservedAt: now}); err != nil {
			t.Fatal(err)
		}
		if err := store.RecordStop(ctx, StopEvent{Plan: plan, Kind: StopLatched, QuoteAt: now, Bid: 69_000,
			StopPrice: 69_000, Position: 2}); err != nil {
			t.Fatal(err)
		}
		assertReport(t, tx, plan, "stop_triggered", "2", &price)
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

	recordPlan := func(t *testing.T, version int64) PlanKey {
		t.Helper()
		plan := PlanKey{ID: uuid.New(), Version: version}
		if err := store.RecordPlan(t.Context(), plan, hash, testDeadline); err != nil {
			t.Fatal(err)
		}
		return plan
	}

	t.Run("UncountedCancelConfirmationLeavesTarget", func(t *testing.T) {
		ctx := t.Context()
		check := func(t *testing.T, broker *string, evidence json.RawMessage, qty, avg *string) {
			plan := recordPlan(t, 1)
			entry, err := store.InsertClaim(ctx, ClaimKey{Plan: plan, Leg: Entry}, payload)
			if err != nil {
				t.Fatal(err)
			}
			if err := store.AppendOutcome(ctx, Outcome{ClaimID: entry.ID, Kind: Accepted, BrokerOrderID: &order,
				Evidence: json.RawMessage(`{}`), ObservedAt: now}); err != nil {
				t.Fatal(err)
			}
			cancel, err := store.InsertCancelClaim(ctx, plan, 0, entry.ID, payload)
			if err != nil {
				t.Fatal(err)
			}
			if err := store.AppendOutcome(ctx, Outcome{ClaimID: cancel.ID, Kind: Cancelled, BrokerOrderID: broker,
				FilledQty: qty, AvgPrice: avg, Evidence: evidence, ObservedAt: now.Add(time.Second)}); err != nil {
				t.Fatal(err)
			}
			assertReport(t, tx, plan, "entry_working", "0", nil)
		}
		other := "broker-9"
		check(t, &other, json.RawMessage(`{"receipt":"confirmed"}`), &qty, &price)
		check(t, nil, json.RawMessage(`{"receipt":"confirmed"}`), nil, nil)
		check(t, &order, json.RawMessage(`{}`), nil, nil)
	})

	t.Run("CountedCancelConfirmationClosesAndFills", func(t *testing.T) {
		ctx := t.Context()
		counted := func(t *testing.T, ownID, confirmationID string) {
			plan := recordPlan(t, 1)
			entry, err := store.InsertClaim(ctx, ClaimKey{Plan: plan, Leg: Entry}, payload)
			if err != nil {
				t.Fatal(err)
			}
			if err := store.AppendOutcome(ctx, Outcome{ClaimID: entry.ID, Kind: Accepted, BrokerOrderID: &ownID,
				Evidence: json.RawMessage(`{}`), ObservedAt: now}); err != nil {
				t.Fatal(err)
			}
			cancel, err := store.InsertCancelClaim(ctx, plan, 0, entry.ID, payload)
			if err != nil {
				t.Fatal(err)
			}
			if err := store.AppendOutcome(ctx, Outcome{ClaimID: cancel.ID, Kind: Cancelled,
				BrokerOrderID: &confirmationID, FilledQty: &qty, AvgPrice: &price,
				Evidence: json.RawMessage(`{"receipt":"confirmed"}`), ObservedAt: now.Add(time.Second)}); err != nil {
				t.Fatal(err)
			}
			assertReport(t, tx, plan, "cancelled", "2", &price)
		}
		counted(t, "broker-1", "broker-1")
		counted(t, "1234", "0001234")
	})

	t.Run("ExpiredTargetStaysExpiredAfterCountedCancel", func(t *testing.T) {
		ctx := t.Context()
		plan := recordPlan(t, 1)
		entry, err := store.InsertClaim(ctx, ClaimKey{Plan: plan, Leg: Entry}, payload)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.AppendOutcome(ctx, Outcome{ClaimID: entry.ID, Kind: Expired, BrokerOrderID: &order,
			Evidence: json.RawMessage(`{"reason":"expired"}`), ObservedAt: now}); err != nil {
			t.Fatal(err)
		}
		cancel, err := store.InsertCancelClaim(ctx, plan, 0, entry.ID, payload)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.AppendOutcome(ctx, Outcome{ClaimID: cancel.ID, Kind: Cancelled, BrokerOrderID: &order,
			Evidence: json.RawMessage(`{"receipt":"confirmed"}`), ObservedAt: now.Add(time.Second)}); err != nil {
			t.Fatal(err)
		}
		assertReport(t, tx, plan, "expired", "0", nil)
	})

	t.Run("ZeroQuantityIsRejectedAndFillSurvivesCancel", func(t *testing.T) {
		ctx := t.Context()
		plan := recordPlan(t, 1)
		entry, err := store.InsertClaim(ctx, ClaimKey{Plan: plan, Leg: Entry}, payload)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.AppendOutcome(ctx, Outcome{ClaimID: entry.ID, Kind: Filled, BrokerOrderID: &order,
			FilledQty: &qty, AvgPrice: &price, Evidence: json.RawMessage(`{"receipt":"filled"}`),
			ObservedAt: now}); err != nil {
			t.Fatal(err)
		}
		cancel, err := store.InsertCancelClaim(ctx, plan, 0, entry.ID, payload)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.AppendOutcome(ctx, Outcome{ClaimID: cancel.ID, Kind: Cancelled, BrokerOrderID: &order,
			Evidence: json.RawMessage(`{"receipt":"confirmed"}`), ObservedAt: now.Add(time.Second)}); err != nil {
			t.Fatal(err)
		}
		assertReport(t, tx, plan, "entry_filled", "2", &price)

		zero := "0"
		expectPostgresError(t, tx, "23514", func(sp pgx.Tx) error {
			return NewStore(sp).AppendOutcome(ctx, Outcome{ClaimID: entry.ID, Kind: Cancelled,
				BrokerOrderID: &order, FilledQty: &zero, AvgPrice: &price,
				Evidence: json.RawMessage(`{"receipt":"bad"}`), ObservedAt: now.Add(2 * time.Second)})
		})
		expectPostgresError(t, tx, "23514", func(sp pgx.Tx) error {
			return NewStore(sp).AppendOutcome(ctx, Outcome{ClaimID: entry.ID, Kind: Cancelled,
				BrokerOrderID: &order, FilledQty: &zero, AvgPrice: nil,
				Evidence: json.RawMessage(`{"receipt":"bad"}`), ObservedAt: now.Add(2 * time.Second)})
		})
		assertReport(t, tx, plan, "entry_filled", "2", &price)
	})

	t.Run("ExitOrdersShowConfirmationIDOnlyWithoutOwnID", func(t *testing.T) {
		ctx := t.Context()
		type exitOrder struct {
			Leg           string  `json:"leg"`
			BrokerOrderID *string `json:"broker_order_id"`
			Outcome       string  `json:"outcome"`
			FilledQty     *string `json:"filled_qty"`
			AvgPrice      *string `json:"avg_price"`
		}
		readExit := func(t *testing.T, plan PlanKey) []exitOrder {
			t.Helper()
			var raw []byte
			if err := tx.QueryRow(ctx, `
SELECT exit_orders FROM fillwire_exec.plan_order_report WHERE plan_id = $1 AND version = $2`,
				plan.ID, plan.Version).Scan(&raw); err != nil {
				t.Fatal(err)
			}
			var exits []exitOrder
			if err := json.Unmarshal(raw, &exits); err != nil {
				t.Fatal(err)
			}
			return exits
		}

		plan := recordPlan(t, 1)
		target, err := store.InsertClaim(ctx, ClaimKey{Plan: plan, Leg: Target}, payload)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.AppendOutcome(ctx, Outcome{ClaimID: target.ID, Kind: Accepted,
			Evidence: json.RawMessage(`{"reason":"accepted without id"}`), ObservedAt: now}); err != nil {
			t.Fatal(err)
		}
		confirmID, confirmQty, confirmPrice := "broker-7", "1", "72000.01"
		cancel, err := store.InsertCancelClaim(ctx, plan, 0, target.ID, payload)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.AppendOutcome(ctx, Outcome{ClaimID: cancel.ID, Kind: Cancelled,
			BrokerOrderID: &confirmID, FilledQty: &confirmQty, AvgPrice: &confirmPrice,
			Evidence: json.RawMessage(`{"receipt":"confirmed"}`), ObservedAt: now.Add(time.Second)}); err != nil {
			t.Fatal(err)
		}
		exits := readExit(t, plan)
		if len(exits) != 1 || exits[0].BrokerOrderID == nil || *exits[0].BrokerOrderID != confirmID ||
			exits[0].FilledQty == nil || *exits[0].FilledQty != confirmQty ||
			exits[0].AvgPrice == nil || *exits[0].AvgPrice != confirmPrice || exits[0].Outcome != "cancelled" {
			t.Fatalf("exit orders without own ID: %+v", exits)
		}

		planWithOwnID := recordPlan(t, 1)
		ownTarget, err := store.InsertClaim(ctx, ClaimKey{Plan: planWithOwnID, Leg: Target}, payload)
		if err != nil {
			t.Fatal(err)
		}
		ownID, otherID := "broker-own", "broker-other"
		if err := store.AppendOutcome(ctx, Outcome{ClaimID: ownTarget.ID, Kind: Accepted, BrokerOrderID: &ownID,
			Evidence: json.RawMessage(`{"reason":"accepted with id"}`), ObservedAt: now}); err != nil {
			t.Fatal(err)
		}
		otherCancel, err := store.InsertCancelClaim(ctx, planWithOwnID, 0, ownTarget.ID, payload)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.AppendOutcome(ctx, Outcome{ClaimID: otherCancel.ID, Kind: Cancelled,
			BrokerOrderID: &otherID, FilledQty: &confirmQty, AvgPrice: &confirmPrice,
			Evidence: json.RawMessage(`{"receipt":"other"}`), ObservedAt: now.Add(time.Second)}); err != nil {
			t.Fatal(err)
		}
		exits = readExit(t, planWithOwnID)
		if len(exits) != 1 || exits[0].BrokerOrderID == nil || *exits[0].BrokerOrderID != ownID ||
			exits[0].FilledQty != nil || exits[0].AvgPrice != nil || exits[0].Outcome != "accepted" {
			t.Fatalf("exit orders with own ID: %+v", exits)
		}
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
